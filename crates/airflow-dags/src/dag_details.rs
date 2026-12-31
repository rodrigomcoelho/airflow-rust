//! `GET /api/v2/dags/{dag_id}/details`.
//!
//! Source: `core_api/routes/public/dags.py:238-300` (the route copies the deserialized Dag's
//! attributes onto the ORM row, adds favorite/run counters/latest version, then serializes) and
//! `core_api/datamodels/dags.py:197-238` (field order and the two aliases).
//!
//! The extra fields come from the serialized Dag (`serialized_dag.data->'dag'`), except
//! `is_favorite`, `active_runs_count`, `latest_dag_version` and `concurrency`, which are queries
//! or a computed property (`max_active_tasks`).

use chrono::DateTime;
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};

use crate::dag_list::get as get_dag;
use crate::dag_versions::DagVersion;

/// Serialized Dags store datetimes as epoch seconds and `timedelta` as seconds.
pub(crate) fn epoch_to_iso(value: &Value) -> Option<String> {
    let dt = DateTime::from_timestamp_micros(micros(value.as_f64()?))?;
    crate::dag_list::isoformat_z(Some(dt))
}

fn micros(seconds: f64) -> i64 {
    (seconds * 1e6).round() as i64
}

/// Pydantic's ISO 8601 duration: years of 365 days, then days, e.g. 90000.5 -> "P1DT1H0.5S".
fn duration_to_iso(seconds: f64) -> String {
    let total = micros(seconds);
    let (secs, fraction) = (
        total.unsigned_abs() / 1_000_000,
        total.unsigned_abs() % 1_000_000,
    );
    let (days, rest) = (secs / 86_400, secs % 86_400);
    let part = |amount: u64, unit: &str| match amount {
        0 => String::new(),
        _ => format!("{amount}{unit}"),
    };
    let date = part(days / 365, "Y") + &part(days % 365, "D");
    let mut time = part(rest / 3600, "H") + &part(rest % 3600 / 60, "M");
    if fraction > 0 {
        let fraction = format!("{fraction:06}");
        time += &format!("{}.{}S", rest % 60, fraction.trim_end_matches('0'));
    } else {
        time += &part(rest % 60, "S");
    }
    if date.is_empty() && time.is_empty() {
        time = "0S".into();
    }
    let sign = if total < 0 { "-" } else { "" };
    let separator = if time.is_empty() { "" } else { "T" };
    format!("{sign}P{date}{separator}{time}")
}

/// `BaseSerialization.deserialize` followed by the JSON the API gives each value.
/// shortcut: a type the reference cannot render (asset, timezone, relativedelta: it answers 500)
/// keeps its stored form; match the 500 if a client ever depends on it.
fn decode(value: &Value) -> Value {
    if let Value::Array(items) = value {
        return items.iter().map(decode).collect();
    }
    let (Some(kind), Some(var)) = (
        value.get("__type").and_then(Value::as_str),
        value.get("__var"),
    ) else {
        return value.clone();
    };
    let decoded = match (kind, var) {
        ("dict", Value::Object(map)) => Some(
            map.iter()
                .map(|(key, value)| (key.clone(), decode(value)))
                .collect(),
        ),
        ("set" | "tuple", Value::Array(_)) => Some(decode(var)),
        ("datetime", _) => epoch_to_iso(var).map(Value::String),
        ("timedelta", _) => var.as_f64().map(|seconds| json!(duration_to_iso(seconds))),
        _ => None,
    };
    decoded.unwrap_or_else(|| value.clone())
}

/// `DAGDetailsResponse.get_default_args`: a Kubernetes pod override is named, not rendered.
/// shortcut: only a `V1Pod` is named; extend if another object is ever used as a pod override.
fn default_args(serialized: &Value) -> Value {
    let mut args = decode(serialized);
    if let Some(pod) = args.pointer_mut("/executor_config/pod_override")
        && pod.get("__type").and_then(Value::as_str) == Some("k8s.V1Pod")
    {
        *pod = json!("kubernetes.client.models.v1_pod.V1Pod");
    }
    args
}

/// `inspect.cleandoc`, applied by the Dag's `doc_md` property: expand tabs, drop the common
/// margin from every line but the first, then strip leading/trailing blank lines.
fn cleandoc(doc: &str) -> String {
    let expanded: String = doc
        .chars()
        .flat_map(|c| {
            if c == '\t' {
                "        ".chars().collect::<Vec<_>>()
            } else {
                vec![c]
            }
        })
        .collect();
    let mut lines: Vec<String> = expanded.split('\n').map(str::to_string).collect();
    let mut margin = usize::MAX;
    for line in lines.iter().skip(1) {
        let content = line.trim_start().len();
        if content != 0 {
            margin = margin.min(line.len() - content);
        }
    }
    if let Some(first) = lines.first_mut() {
        *first = first.trim_start().to_string();
    }
    if margin != usize::MAX {
        for line in lines.iter_mut().skip(1) {
            *line = line.get(margin..).unwrap_or("").to_string();
        }
    }
    while lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    while lines.first().is_some_and(|line| line.is_empty()) {
        lines.remove(0);
    }
    lines.join("\n")
}

/// A serialized Param becomes `{"value", "schema", "description", "source"}`.
pub(crate) fn params_to_json(serialized: Option<&Value>) -> Value {
    let Some(Value::Array(items)) = serialized else {
        return json!({});
    };
    let mut map = Map::new();
    for item in items {
        let Some(pair) = item.as_array() else {
            continue;
        };
        let (Some(name), Some(param)) = (pair.first().and_then(Value::as_str), pair.get(1)) else {
            continue;
        };
        let schema = param
            .get("schema")
            .and_then(|schema| schema.get("__var"))
            .cloned()
            .unwrap_or_else(|| json!({}));
        map.insert(
            name.to_string(),
            json!({
                "value": param.get("default").cloned().unwrap_or(Value::Null),
                "schema": schema,
                "description": param.get("description").cloned().unwrap_or(Value::Null),
                "source": param.get("source").cloned().unwrap_or(Value::Null),
            }),
        );
    }
    Value::Object(map)
}

async fn latest_version(pool: &PgPool, dag_id: &str) -> Result<Option<DagVersion>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select v.id::text as id, v.version_number, v.dag_id, v.bundle_name, v.bundle_version,
               v.created_at, coalesce(d.dag_display_name, d.dag_id) as dag_display_name
        from dag_version v
        join dag d on d.dag_id = v.dag_id
        where v.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let mut version = DagVersion {
        id: row.try_get("id")?,
        version_number: row.try_get("version_number")?,
        dag_id: row.try_get("dag_id")?,
        bundle_name: row.try_get("bundle_name")?,
        bundle_version: row.try_get("bundle_version")?,
        created_at: crate::dag_list::isoformat_z(row.try_get("created_at")?),
        dag_display_name: row.try_get("dag_display_name")?,
        bundle_url: None,
    };
    crate::bundle_links::fill(pool, std::slice::from_mut(&mut version)).await?;
    Ok(Some(version))
}

/// Latest serialized Dag root (`data`, including `client_defaults`) for a Dag.
pub(crate) async fn latest_serialized_dag(
    db: impl sqlx::PgExecutor<'_>,
    dag_id: &str,
) -> Result<Option<Value>, sqlx::Error> {
    let row = sqlx::query(
        "select sd.data, sd.data_compressed from serialized_dag sd \
         join dag_version v on v.id = sd.dag_version_id \
         where sd.dag_id = $1 \
         order by v.version_number desc, sd.created_at desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(db)
    .await?;
    match row {
        Some(row) => airflow_db::serialized_row_data(&row),
        None => Ok(None),
    }
}

/// Whether `dag_id` has a serialized Dag (`DBDagBag.get_latest_version_of_dag`).
pub async fn has_serialized_dag(dag_id: &str) -> Result<bool, sqlx::Error> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| sqlx::Error::Protocol("database unavailable".to_string()))?;
    sqlx::query_scalar("select exists(select 1 from serialized_dag where dag_id = $1)")
        .bind(dag_id)
        .fetch_one(pool)
        .await
}

pub async fn details(
    pool: &PgPool,
    dag_id: &str,
    user_id: Option<&str>,
) -> Result<Option<String>, sqlx::Error> {
    let Some(dag) = get_dag(pool, dag_id).await? else {
        return Ok(None);
    };
    let mut fields = match serde_json::to_value(&dag)
        .map_err(|err| sqlx::Error::Decode(Box::new(std::io::Error::other(err.to_string()))))?
    {
        Value::Object(map) => map,
        other => return Ok(Some(other.to_string())),
    };

    let serialized = latest_serialized_dag(pool, dag_id)
        .await?
        .and_then(|data| data.get("dag").cloned());
    // Pydantic serialises computed fields after the subclass fields, so the two base computed
    // ones are moved to the end (after the extras) and `concurrency` follows them.
    let is_backfillable = fields
        .shift_remove("is_backfillable")
        .unwrap_or(json!(false));
    let file_token = fields.shift_remove("file_token").unwrap_or(Value::Null);

    let dag_json = serialized.unwrap_or(Value::Null);
    let get = |key: &str| dag_json.get(key).cloned().unwrap_or(Value::Null);

    fields.insert("catchup".into(), get("catchup"));
    fields.insert(
        "dag_run_timeout".into(),
        dag_json
            .get("dagrun_timeout")
            .and_then(Value::as_f64)
            .map_or(Value::Null, |seconds| json!(duration_to_iso(seconds))),
    );
    fields.insert("asset_expression".into(), get("asset_expression"));
    fields.insert(
        "doc_md".into(),
        match get("doc_md") {
            Value::String(doc) => Value::String(cleandoc(&doc)),
            other => other,
        },
    );
    fields.insert(
        "start_date".into(),
        epoch_to_iso(&get("start_date")).map_or(Value::Null, Value::String),
    );
    fields.insert(
        "end_date".into(),
        epoch_to_iso(&get("end_date")).map_or(Value::Null, Value::String),
    );
    fields.insert(
        "is_paused_upon_creation".into(),
        get("is_paused_upon_creation"),
    );
    fields.insert("params".into(), params_to_json(dag_json.get("params")));
    fields.insert(
        "render_template_as_native_obj".into(),
        dag_json
            .get("render_template_as_native_obj")
            .cloned()
            .unwrap_or(json!(false)),
    );
    fields.insert("template_search_path".into(), get("template_searchpath"));
    fields.insert("timezone".into(), get("timezone"));
    fields.insert(
        "last_parsed".into(),
        fields
            .get("last_parsed_time")
            .cloned()
            .unwrap_or(Value::Null),
    );
    fields.insert(
        "default_args".into(),
        dag_json
            .get("default_args")
            .map_or_else(|| json!({}), default_args),
    );
    fields.insert("rerun_with_latest_version".into(), Value::Null);
    fields.insert(
        "owner_links".into(),
        dag_json
            .get("owner_links")
            .cloned()
            .unwrap_or_else(|| json!({})),
    );

    let is_favorite: bool = match user_id {
        Some(user) => sqlx::query_scalar::<_, i32>(
            "select 1 from dag_favorite where dag_id = $1 and user_id = $2 limit 1",
        )
        .bind(dag_id)
        .bind(user)
        .fetch_optional(pool)
        .await?
        .is_some(),
        None => false,
    };
    fields.insert("is_favorite".into(), json!(is_favorite));

    let active_runs: i64 =
        sqlx::query_scalar("select count(*) from dag_run where dag_id = $1 and state = 'running'")
            .bind(dag_id)
            .fetch_one(pool)
            .await?;
    fields.insert("active_runs_count".into(), json!(active_runs));
    let team_name: Option<String> = if airflow_config::multi_team() {
        sqlx::query_scalar(
            "select bt.team_name from dag d
               left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
              where d.dag_id = $1",
        )
        .bind(dag_id)
        .fetch_optional(pool)
        .await?
        .flatten()
    } else {
        None
    };
    fields.insert(
        "team_name".into(),
        team_name.map_or(Value::Null, Value::String),
    );
    fields.insert(
        "latest_dag_version".into(),
        latest_version(pool, dag_id)
            .await?
            .map_or(Value::Null, |version| {
                serde_json::to_value(version).unwrap_or(Value::Null)
            }),
    );
    fields.insert("is_backfillable".into(), is_backfillable);
    fields.insert("file_token".into(), file_token);
    // `concurrency` is a computed property returning `max_active_tasks` (`datamodels/dags.py:290`).
    let concurrency = fields
        .get("max_active_tasks")
        .cloned()
        .unwrap_or(Value::Null);
    fields.insert("concurrency".into(), concurrency);

    Ok(Some(Value::Object(fields).to_string()))
}

pub async fn dag_details(dag_id: &str, user_id: Option<&str>) -> Result<Option<String>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    details(pool, dag_id, user_id)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_render_like_python() {
        assert_eq!(duration_to_iso(3600.0), "PT1H");
        assert_eq!(duration_to_iso(90.0), "PT1M30S");
        assert_eq!(duration_to_iso(0.0), "PT0S");
        assert_eq!(duration_to_iso(86400.0), "P1D");
        assert_eq!(duration_to_iso(63072001.25), "P2YT1.25S");
        assert_eq!(duration_to_iso(-90000.25), "-P1DT1H0.25S");
        assert_eq!(duration_to_iso(0.000001), "PT0.000001S");
    }

    #[test]
    fn default_args_are_decoded() {
        let stored = json!({"__type": "dict", "__var": {
            "owner": "a",
            "pair": {"__type": "tuple", "__var": [1, {"__type": "timedelta", "__var": 300.0}]},
            "start_date": {"__type": "datetime", "__var": 1767323045.678},
            "executor_config": {"__type": "dict", "__var": {
                "pod_override": {"__type": "k8s.V1Pod", "__var": {"metadata": {}}}
            }},
            "tz": {"__type": "timezone", "__var": "UTC"},
        }});
        assert_eq!(
            default_args(&stored),
            json!({
                "owner": "a",
                "pair": [1, "PT5M"],
                "start_date": "2026-01-02T03:04:05.678000Z",
                "executor_config": {"pod_override": "kubernetes.client.models.v1_pod.V1Pod"},
                "tz": {"__type": "timezone", "__var": "UTC"},
            })
        );
    }

    #[test]
    fn params_follow_the_api_shape() {
        let serialized = json!([[
            "example_key",
            {
                "schema": {"__var": {}, "__type": "dict"},
                "source": null,
                "__class": "airflow.sdk.definitions.param.Param",
                "default": "example_value",
                "description": null
            }
        ]]);
        assert_eq!(
            params_to_json(Some(&serialized)).to_string(),
            r#"{"example_key":{"value":"example_value","schema":{},"description":null,"source":null}}"#
        );
        assert_eq!(params_to_json(None).to_string(), "{}");
    }

    #[test]
    fn doc_md_is_dedented_like_python() {
        assert_eq!(
            cleandoc("\n    ### Title\n\n    body\n    "),
            "### Title\n\nbody"
        );
        assert_eq!(cleandoc("no indent"), "no indent");
    }

    #[test]
    fn epochs_render_as_utc_z() {
        assert_eq!(
            epoch_to_iso(&json!(1609459200.0)).as_deref(),
            Some("2021-01-01T00:00:00Z")
        );
    }
}
