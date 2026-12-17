//! `GET /api/v2/dags/{dag_id}/details`.
//!
//! Source: `core_api/routes/public/dags.py:238-300` (the route copies the deserialized Dag's
//! attributes onto the ORM row, adds favorite/run counters/latest version, then serializes) and
//! `core_api/datamodels/dags.py:197-238` (field order and the two aliases).
//!
//! The extra fields come from the serialized Dag (`serialized_dag.data->'dag'`), except
//! `is_favorite`, `active_runs_count`, `latest_dag_version` and `concurrency`, which are queries
//! or a computed property (`max_active_tasks`).

use chrono::{TimeZone, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};

use crate::dag_list::get as get_dag;
use crate::dag_versions::DagVersion;

/// Serialized Dags store datetimes as epoch seconds and `timedelta` as seconds.
pub(crate) fn epoch_to_iso(value: &Value) -> Option<String> {
    let seconds = value.as_f64()?;
    let dt = Utc.timestamp_opt(seconds as i64, 0).single()?;
    crate::dag_list::isoformat_z(Some(dt))
}

/// `timedelta` renders as an ISO 8601 duration, e.g. 3600 -> "PT1H".
fn duration_to_iso(seconds: f64) -> String {
    let total = seconds as i64;
    let (hours, rest) = (total / 3600, total % 3600);
    let (minutes, secs) = (rest / 60, rest % 60);
    let mut out = String::from("PT");
    if hours > 0 {
        out.push_str(&format!("{hours}H"));
    }
    if minutes > 0 {
        out.push_str(&format!("{minutes}M"));
    }
    if secs > 0 || out == "PT" {
        out.push_str(&format!("{secs}S"));
    }
    out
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
    Ok(Some(DagVersion {
        id: row.try_get("id")?,
        version_number: row.try_get("version_number")?,
        dag_id: row.try_get("dag_id")?,
        bundle_name: row.try_get("bundle_name")?,
        bundle_version: row.try_get("bundle_version")?,
        created_at: crate::dag_list::isoformat_z(row.try_get("created_at")?),
        dag_display_name: row.try_get("dag_display_name")?,
        bundle_url: None,
    }))
}

/// Latest serialized Dag root (`data`, including `client_defaults`) for a Dag.
pub(crate) async fn latest_serialized_dag(
    pool: &PgPool,
    dag_id: &str,
) -> Result<Option<Value>, sqlx::Error> {
    sqlx::query_scalar(
        "select sd.data from serialized_dag sd \
         join dag_version v on v.id = sd.dag_version_id \
         where sd.dag_id = $1 \
         order by v.version_number desc, sd.created_at desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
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
            .cloned()
            .unwrap_or_else(|| json!({})),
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
    fields.insert("team_name".into(), Value::Null);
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
