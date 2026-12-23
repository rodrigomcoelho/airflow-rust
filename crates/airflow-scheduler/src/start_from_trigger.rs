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
    pub fn from_serialized(value: &Value) -> Option<Self> {
        if value.is_null() {
            return None;
        }
        Some(Self {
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
            timeout_secs: seconds(value.get("timeout").unwrap_or(&Value::Null)),
        })
    }
}

/// A duration field in seconds: a bare number, or the `timedelta` envelope.
fn seconds(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64().filter(|value| *value > 0.0),
        Value::Object(map) => seconds(map.get("__var").unwrap_or(&Value::Null)),
        _ => None,
    }
}

/// The plain JSON of a value stored in the `BaseSerialization` `dict` envelope (the SDK reads
/// both): the reference stores the deserialized kwargs, not the envelope.
fn unwrap_dict(value: &Value) -> Value {
    match value {
        Value::Object(map)
            if map.get("__type").and_then(Value::as_str) == Some("dict")
                && map.contains_key("__var") =>
        {
            map.get("__var").cloned().unwrap_or_else(|| json!({}))
        }
        Value::Null => json!({}),
        other => other.clone(),
    }
}

/// `DagModel.get_team_name`: the team of the Dag, only when multi-team is on.
async fn team_name(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
) -> Result<Option<String>, sqlx::Error> {
    if !airflow_config::get("core", "multi_team")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    {
        return Ok(None);
    }
    sqlx::query_scalar("select team_name from dag where dag_id = $1")
        .bind(dag_id)
        .fetch_optional(&mut **tx)
        .await
        .map(Option::flatten)
}

/// `TaskInstance.defer_task`: create the trigger and move the TI to `deferred`.
///
/// Returns false when the task has no usable `start_trigger_args`; the caller then schedules the
/// TI to a worker as before. The TI write only lands while the row still has the state the
/// scheduler read, and an orphan trigger is removed again.
pub async fn defer(
    tx: &mut Transaction<'_, Postgres>,
    ti_id: &str,
    old_state: Option<&str>,
    dag_id: &str,
    task: &TaskFacts,
) -> Result<bool, sqlx::Error> {
    let Some(args) = &task.start_trigger_args else {
        return Ok(false);
    };
    let Some(classpath) = args.trigger_cls.as_deref().filter(|path| !path.is_empty()) else {
        return Ok(false);
    };
    let now: DateTime<Utc> = Utc::now();
    let mut trigger_timeout = args.timeout_secs.map(|secs| now + duration(secs));
    if let Some(execution) = task.execution_timeout_secs {
        let deadline = now + duration(execution);
        trigger_timeout = Some(trigger_timeout.map_or(deadline, |timeout| timeout.min(deadline)));
    }
    let kwargs = unwrap_dict(&args.trigger_kwargs);
    let stored =
        match airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty()) {
            Some(keys) => airflow_fernet::encrypt_new(kwargs.to_string().as_bytes(), &keys)
                .map_err(|err| sqlx::Error::Protocol(format!("{err:?}")))?,
            None => kwargs.to_string(),
        };
    let team = team_name(tx, dag_id).await?;
    let trigger_id: i32 = sqlx::query_scalar(
        "insert into trigger (classpath, kwargs, team_name, created_date)
         values ($1, $2, $3, now()) returning id",
    )
    .bind(classpath)
    .bind(&stored)
    .bind(team)
    .fetch_one(&mut **tx)
    .await?;
    let next_kwargs = unwrap_dict(&args.next_kwargs);
    let affected = sqlx::query(
        r#"
        update task_instance
           set state = 'deferred',
               trigger_id = $2,
               next_method = $3,
               next_kwargs = $4,
               start_date = now(),
               trigger_timeout = $5,
               retry_reason = null,
               retry_delay_override = null,
               retry_at = null,
               try_number = greatest(try_number, 1)
         where id = $1::uuid and state is not distinct from $6
        "#,
    )
    .bind(ti_id)
    .bind(trigger_id)
    .bind(args.next_method.as_deref())
    .bind(next_kwargs)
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
        return Ok(false);
    }
    Ok(true)
}

fn duration(secs: f64) -> Duration {
    Duration::milliseconds((secs * 1000.0) as i64)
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
        let args = StartTriggerArgs::from_serialized(&value).expect("args");
        assert_eq!(args.trigger_cls.as_deref(), Some("a.b.Trigger"));
        assert_eq!(args.trigger_kwargs["__var"]["value"], "v");
        assert_eq!(args.next_method.as_deref(), Some("execute_complete"));
        assert_eq!(args.next_kwargs, Value::Null);
        assert_eq!(args.timeout_secs, Some(12.5));
        assert_eq!(StartTriggerArgs::from_serialized(&Value::Null), None);
    }

    #[test]
    fn durations_read_numbers_and_timedelta_envelopes() {
        assert_eq!(seconds(&json!(30)), Some(30.0));
        assert_eq!(
            seconds(&json!({"__type": "timedelta", "__var": 1.5})),
            Some(1.5)
        );
        assert_eq!(seconds(&json!(null)), None);
        assert_eq!(seconds(&json!(0)), None);
        assert_eq!(seconds(&json!({"__type": "timedelta", "__var": 0})), None);
    }

    #[test]
    fn stored_kwargs_unwrap_the_dict_envelope() {
        assert_eq!(
            unwrap_dict(&json!({"__type": "dict", "__var": {"a": 1}})),
            json!({"a": 1})
        );
        assert_eq!(unwrap_dict(&json!(null)), json!({}));
        assert_eq!(unwrap_dict(&json!({"a": 1})), json!({"a": 1}));
    }

    fn facts(extra: Value) -> TaskFacts {
        let mut task = json!({"task_type": "BaseOperator"});
        if let (Some(task), Some(extra)) = (task.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                task.insert(key.clone(), value.clone());
            }
        }
        TaskFacts::from_effective("t", &task, None).expect("facts")
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_SCHEDULER_DSN"]
    async fn a_start_from_trigger_task_is_deferred_with_its_trigger() {
        let dsn = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let pool = sqlx::PgPool::connect(&dsn).await.expect("connect");
        let mut tx = pool.begin().await.expect("transaction");
        sqlx::raw_sql(
            r#"
            create temp table trigger (
                id serial primary key, classpath text not null, kwargs text not null,
                queue text, team_name text, created_date timestamptz not null default now(),
                triggerer_id integer) on commit drop;
            create temp table dag (dag_id text primary key, team_name text) on commit drop;
            create temp table task_instance (
                id uuid primary key, state varchar(20), trigger_id integer,
                next_method varchar(100), next_kwargs jsonb, start_date timestamptz,
                trigger_timeout timestamptz, retry_reason varchar(100),
                retry_delay_override integer, retry_at timestamptz,
                try_number integer not null default 0) on commit drop;
            insert into dag values ('d', null);
            insert into task_instance (id, state, try_number, retry_reason, retry_at)
                values ('00000000-0000-0000-0000-000000000031', null, 0, 'reason', now()),
                       ('00000000-0000-0000-0000-000000000032', 'up_for_retry', 3, null, null);
            "#,
        )
        .execute(&mut *tx)
        .await
        .expect("fixture");
        let task = facts(json!({
            "start_from_trigger": true,
            "start_trigger_args": {
                "__type": "START_TRIGGER_ARGS",
                "trigger_cls": "a.b.Trigger",
                "trigger_kwargs": {"__type": "dict", "__var": {"value": "v"}},
                "next_method": "execute_complete",
                "next_kwargs": {"__type": "dict", "__var": {"k": 1}},
                "timeout": 60.0,
            },
            "execution_timeout": {"__type": "timedelta", "__var": 30.0},
        }));
        assert!(
            defer(
                &mut tx,
                "00000000-0000-0000-0000-000000000031",
                None,
                "d",
                &task
            )
            .await
            .expect("defer")
        );
        #[allow(clippy::type_complexity)]
        let (
            state,
            trigger,
            method,
            next,
            timed_out,
            retry_reason,
            retry_override,
            retry_null,
            tries,
        ): (
            Option<String>,
            Option<i32>,
            Option<String>,
            Value,
            bool,
            Option<String>,
            Option<i32>,
            bool,
            i32,
        ) = sqlx::query_as(
            "select state, trigger_id, next_method, next_kwargs,
                    trigger_timeout between now() + interval '25 seconds'
                                        and now() + interval '35 seconds',
                    retry_reason, retry_delay_override, retry_at is null, try_number
               from task_instance where id = '00000000-0000-0000-0000-000000000031'",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("task instance");
        assert_eq!(state.as_deref(), Some("deferred"));
        assert!(trigger.is_some());
        assert_eq!(method.as_deref(), Some("execute_complete"));
        assert_eq!(next, json!({"k": 1}));
        assert!(
            timed_out,
            "the shorter execution_timeout caps trigger_timeout"
        );
        assert_eq!(
            (retry_reason, retry_override, retry_null),
            (None, None, true)
        );
        assert_eq!(tries, 1);
        let (classpath, kwargs): (String, String) =
            sqlx::query_as("select classpath, kwargs from trigger")
                .fetch_one(&mut *tx)
                .await
                .expect("trigger");
        assert_eq!(classpath, "a.b.Trigger");
        let plain = match airflow_config::get("core", "fernet_key")
            .filter(|keys| !keys.trim().is_empty())
        {
            Some(keys) => {
                String::from_utf8(airflow_fernet::decrypt(&kwargs, &keys).expect("decrypt"))
                    .expect("utf-8")
            }
            None => kwargs,
        };
        assert_eq!(
            serde_json::from_str::<Value>(&plain).unwrap(),
            json!({"value": "v"})
        );

        // The state moved between the read and the write: no trigger is left behind.
        assert!(
            !defer(
                &mut tx,
                "00000000-0000-0000-0000-000000000032",
                Some("failed"),
                "d",
                &task
            )
            .await
            .expect("defer")
        );
        let triggers: i64 = sqlx::query_scalar("select count(*) from trigger")
            .fetch_one(&mut *tx)
            .await
            .expect("count");
        assert_eq!(triggers, 1);
        tx.rollback().await.expect("rollback");
    }
}
