//! `start_from_trigger`: a task whose trigger starts it is deferred by the scheduler instead of
//! being queued to a worker.
//!
//! Sources: `models/dagrun.py:2719-2760` (`schedule_tis` skips a TI that `defer_task` handled)
//! and `models/taskinstance.py:2687-2764` (`start_trigger_args`, `defer_task`). The triggerer
//! side already exists (`crates/airflow-triggerer`); this module only creates the trigger row
//! and moves the TI to `deferred`, inside the scheduling transaction and under the same
//! read-state check as the ordinary schedule write.

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};

use crate::state::TaskFacts;

/// One serialized `StartTriggerArgs` (`airflow.triggers.base.StartTriggerArgs`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StartTriggerArgs {
    pub trigger_cls: Option<String>,
    pub trigger_kwargs: Value,
    pub next_method: Option<String>,
    pub next_kwargs: Value,
    /// `timeout` (a timedelta) in seconds.
    pub timeout_secs: Option<f64>,
}

impl StartTriggerArgs {
    /// Decode the stored `START_TRIGGER_ARGS` value of a serialized task.
    pub fn from_serialized(value: &Value) -> Result<Option<Self>, String> {
        if value.is_null() {
            return Ok(None);
        }
        if !value.is_object() {
            return Err("start_trigger_args must be an object".to_string());
        }
        // `_decode_start_trigger_args` reads every key with `var[...]` (`serialized_objects.py:289`).
        for key in [
            "trigger_cls",
            "trigger_kwargs",
            "next_method",
            "next_kwargs",
            "timeout",
        ] {
            if value.get(key).is_none() {
                return Err(format!("start_trigger_args lacks {key}"));
            }
        }
        Ok(Some(Self {
            trigger_cls: value
                .get("trigger_cls")
                .and_then(Value::as_str)
                .map(str::to_string),
            trigger_kwargs: value.get("trigger_kwargs").cloned().unwrap_or(Value::Null),
            next_method: value
                .get("next_method")
                .and_then(Value::as_str)
                .map(str::to_string),
            next_kwargs: value.get("next_kwargs").cloned().unwrap_or(Value::Null),
            timeout_secs: seconds(&value["timeout"])?,
        }))
    }
}

/// A duration field in seconds: a bare number, or the `timedelta` envelope. A zero timeout
/// never leaves the serializer (`serialized_objects.py:280,291`), so it is dropped here too.
/// Present non-null invalid values are rejected (never silently treated as "no timeout").
fn seconds(value: &Value) -> Result<Option<f64>, String> {
    match value {
        Value::Null => Ok(None),
        Value::Number(number) => {
            if number.is_i64() || number.is_u64() || number.is_f64() {
                Ok(number.as_f64().filter(|value| *value > 0.0))
            } else {
                Err("timeout must be a number".to_string())
            }
        }
        Value::Bool(_) => Err("timeout must be a number".to_string()),
        Value::String(_) => Err("timeout must be a number".to_string()),
        Value::Object(map) => {
            if let Some(var) = map.get("__var") {
                return seconds(var);
            }
            Err("timeout must be a number or timedelta".to_string())
        }
        _ => Err("timeout must be a number".to_string()),
    }
}

/// The plain JSON of a value stored in the `BaseSerialization` envelope as it is: the reference
/// keeps the envelope (`_decode_start_trigger_args` does not deserialize it) and only turns
/// null into `{}` (`taskinstance.py:2713,2748`).
fn stored_kwargs(value: &Value) -> Value {
    match value {
        Value::Null => json!({}),
        other => other.clone(),
    }
}

/// `DagModel.get_team_name` (`models/dag.py:900-908`): the team of the Dag's bundle, only when
/// multi-team is on. The Dag itself has no team column; the bundle carries it.
pub async fn dag_team(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
) -> Result<Option<String>, sqlx::Error> {
    if !airflow_config::multi_team() {
        return Ok(None);
    }
    sqlx::query_scalar(
        "select bt.team_name
           from dag d
           join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
          where d.dag_id = $1
          limit 1",
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await
    .map(Option::flatten)
}

/// What `defer` did with the TI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The trigger row was created and the TI moved to `deferred`.
    Deferred,
    /// The task has no usable `start_trigger_args`: schedule it to a worker as before.
    NoArgs,
    /// `start_trigger_args` is there but cannot be read: nothing was written, the caller warns
    /// and does not start the task.
    Unreadable,
    /// The TI row changed between the read and the write: nothing was written and the orphan
    /// trigger was removed. The ready item is stale, so it is not scheduled either.
    Superseded,
}

/// `TaskInstance.defer_task` (`taskinstance.py:2700-2764`): create the trigger and move the TI to
/// `deferred`.
///
/// The TI write only lands while the row still has the state the scheduler read, and an orphan
/// trigger is removed again. `team` is read once per Dag by the caller.
pub async fn defer(
    tx: &mut Transaction<'_, Postgres>,
    ti_id: &str,
    old_state: Option<&str>,
    team: Option<&str>,
    task: &TaskFacts,
) -> Result<Outcome, sqlx::Error> {
    if task.start_trigger_args_error.is_some() {
        return Ok(Outcome::Unreadable);
    }
    let Some(args) = &task.start_trigger_args else {
        return Ok(Outcome::NoArgs);
    };
    // A present start_trigger_args means the task defers (3.4.1 defer_task), even when the
    // classpath is missing/empty: original still attempts deferral rather than scheduling.
    let classpath = args.trigger_cls.as_deref().unwrap_or("");
    let now: DateTime<Utc> = Utc::now();
    let mut trigger_timeout = args.timeout_secs.map(|secs| now + duration(secs));
    if let Some(execution) = task.execution_timeout_secs {
        let deadline = now + duration(execution);
        trigger_timeout = Some(trigger_timeout.map_or(deadline, |timeout| timeout.min(deadline)));
    }
    let kwargs = stored_kwargs(&args.trigger_kwargs);
    let encoded_kwargs = encode_kwargs(
        &kwargs,
        airflow_config::get("core", "fernet_key")
            .as_deref()
            .filter(|keys| !keys.trim().is_empty()),
    )
    .map_err(sqlx::Error::Protocol)?;
    let trigger_id: i32 = sqlx::query_scalar(
        "insert into trigger (classpath, kwargs, team_name, created_date)
         values ($1, $2, $3, $4) returning id",
    )
    .bind(classpath)
    .bind(&encoded_kwargs)
    .bind(team)
    .bind(now)
    .fetch_one(&mut **tx)
    .await?;
    let next_kwargs = stored_kwargs(&args.next_kwargs);
    let affected = sqlx::query(
        r#"
        update task_instance
           set state = 'deferred',
               trigger_id = $2,
               next_method = $3,
               next_kwargs = $4,
               start_date = $5,
               trigger_timeout = $6,
               retry_reason = null,
               retry_delay_override = null,
               retry_at = null,
               try_number = greatest(try_number, 1),
               updated_at = $5
         where id = $1::uuid and state is not distinct from $7
        "#,
    )
    .bind(ti_id)
    .bind(trigger_id)
    .bind(args.next_method.as_deref())
    .bind(next_kwargs)
    .bind(now)
    .bind(trigger_timeout)
    .bind(old_state)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    if affected == 0 {
        // The TI changed between the read and the write: keep no trigger nobody references.
        sqlx::query("delete from trigger where id = $1")
            .bind(trigger_id)
            .execute(&mut **tx)
            .await?;
        return Ok(Outcome::Superseded);
    }
    Ok(Outcome::Deferred)
}

fn duration(secs: f64) -> Duration {
    Duration::milliseconds((secs * 1000.0) as i64)
}

/// Encode trigger kwargs for storage: Fernet-encrypted JSON when a key is configured,
/// plain JSON when not. An invalid key is an error (never silent plaintext).
fn encode_kwargs(kwargs: &Value, fernet_key: Option<&str>) -> Result<String, String> {
    let plaintext = kwargs.to_string();
    match fernet_key {
        Some(keys) => airflow_fernet::encrypt_new(plaintext.as_bytes(), keys)
            .map_err(|err| format!("cannot encrypt trigger kwargs: {err:?}")),
        None => Ok(plaintext),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_trigger_args_decode_the_stored_shape() {
        let value = json!({
            "__type": "START_TRIGGER_ARGS",
            "trigger_cls": "a.b.Trigger",
            "trigger_kwargs": {"__type": "dict", "__var": {"value": "v"}},
            "next_method": "execute_complete",
            "next_kwargs": null,
            "timeout": 12.5,
        });
        let args = StartTriggerArgs::from_serialized(&value)
            .unwrap()
            .expect("args");
        assert_eq!(args.trigger_cls.as_deref(), Some("a.b.Trigger"));
        assert_eq!(args.trigger_kwargs["__var"]["value"], "v");
        assert_eq!(args.next_method.as_deref(), Some("execute_complete"));
        assert_eq!(args.next_kwargs, Value::Null);
        assert_eq!(args.timeout_secs, Some(12.5));
        assert_eq!(
            StartTriggerArgs::from_serialized(&Value::Null).unwrap(),
            None
        );
    }

    #[test]
    fn durations_read_numbers_and_timedelta_envelopes() {
        assert_eq!(seconds(&json!(30)).unwrap(), Some(30.0));
        assert_eq!(
            seconds(&json!({"__type": "timedelta", "__var": 1.5})).unwrap(),
            Some(1.5)
        );
        assert_eq!(seconds(&json!(null)).unwrap(), None);
        assert_eq!(seconds(&json!(0)).unwrap(), None);
        assert_eq!(
            seconds(&json!({"__type": "timedelta", "__var": 0})).unwrap(),
            None
        );
    }

    #[test]
    fn invalid_timeout_values_are_rejected() {
        assert!(seconds(&json!("60")).is_err());
        assert!(seconds(&json!(true)).is_err());
        assert!(seconds(&json!({"bad": 1})).is_err());
    }

    #[test]
    fn non_object_start_trigger_args_are_rejected() {
        assert!(StartTriggerArgs::from_serialized(&json!("oops")).is_err());
        assert!(StartTriggerArgs::from_serialized(&json!(["x"])).is_err());
        assert!(StartTriggerArgs::from_serialized(&json!(42)).is_err());
        // One key short of the five the reference reads.
        let short = json!({"trigger_cls": "a.b.T", "trigger_kwargs": null,
            "next_method": "run", "next_kwargs": null});
        assert!(StartTriggerArgs::from_serialized(&short).is_err());
    }

    #[test]
    fn stored_kwargs_keep_the_envelope_and_turn_null_into_empty() {
        // The reference stores the serialized envelope undecoded (`serialized_objects.py:284`).
        assert_eq!(
            stored_kwargs(&json!({"__type": "dict", "__var": {"a": 1}})),
            json!({"__type": "dict", "__var": {"a": 1}})
        );
        assert_eq!(stored_kwargs(&json!(null)), json!({}));
        assert_eq!(stored_kwargs(&json!({"a": 1})), json!({"a": 1}));
    }

    #[test]
    fn trigger_kwargs_encrypted_when_key_configured() {
        let key = "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA=";
        let kwargs = json!({"__type": "dict", "__var": {"x": 1}});
        let encoded = encode_kwargs(&kwargs, Some(key)).expect("encoded");
        assert_ne!(encoded, kwargs.to_string());
        assert!(!encoded.starts_with('{'));
        let decrypted = airflow_fernet::decrypt(&encoded, key).expect("decrypt");
        assert_eq!(decrypted, kwargs.to_string().into_bytes());
    }

    #[test]
    fn trigger_kwargs_plain_when_no_key() {
        let kwargs = json!({"__type": "dict", "__var": {"x": 1}});
        let encoded = encode_kwargs(&kwargs, None).expect("encoded");
        assert_eq!(encoded, kwargs.to_string());
    }

    #[test]
    fn trigger_kwargs_invalid_key_is_error() {
        let kwargs = json!({"__type": "dict", "__var": {"x": 1}});
        let err = encode_kwargs(&kwargs, Some("not-a-valid-fernet-key")).unwrap_err();
        assert!(err.contains("cannot encrypt trigger kwargs"));
    }
}
