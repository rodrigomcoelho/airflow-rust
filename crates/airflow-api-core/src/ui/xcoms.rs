//! `GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries`: the global XCom list (RT-30).
//!
//! Sources: `core_api/routes/public/xcom.py:180-305` (the `~` scope, the search and range filters,
//! the `order_by` allow-list and the response) and `datamodels/xcom.py:22-38` (`XComResponse`).
//! The task-instance shape of the same route is `ui::task_instance::xcom_entries`; this read is
//! the global page's `~`/`~`/`~` scope, which additionally carries the Dag/run/task search filters
//! and the ordering the task-instance tab does not send. `readable_dags` is the
//! `ReadableXcomFilter` scope the caller resolves from FAB; `teams` filters through the Dag's
//! bundle association and `team_name` is only populated when `core.multi_team` is on.
//!
//! The response is `airflow_dags::xcoms::XcomCollection`, the wire shape of the native REST route,
//! so the BFF and `/api/v2` answer identical rows.

use chrono::{DateTime, Utc};
use sqlx::Row;

use std::collections::HashSet;

use airflow_dags::xcoms::{XcomCollection, XcomEntry};

use crate::error::ApiError;

const LOOP_XCOM_PREFIX: &str = "_airflow_loop_";
/// `[api] fallback_page_limit` and `maximum_page_limit` (`config_templates/config.yml:1946-1963`).
const FALLBACK_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 100;

/// A WHERE bind; the readable-Dag scope is one `text[]`, the other filters are scalars.
#[derive(Debug, PartialEq)]
enum Bind {
    Text(String),
    Int(i32),
    Texts(Vec<String>),
}

/// `build_xcom_read_query`: the public map index and the Dag/task display names.
const XCOM_SELECT: &str = r#"
    select x.key, x."timestamp", dr.logical_date, t.region_index as map_index,
           t.task_id, t.dag_id, t.run_id,
           coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
           coalesce(
               (select task->'__var'->>'task_display_name'
                from serialized_dag sd, jsonb_array_elements(sd.data->'dag'->'tasks') as task
                where sd.dag_id = t.dag_id
                  and task->'__var'->>'task_id' = t.task_id
                order by sd.created_at desc
                limit 1),
               t.task_id
           ) as task_display_name,
           dr.run_after, bt.team_name as team_name
    from xcom_v2 x
    join task_instance t on t.id = x.task_instance_id
    join dag_run dr on dr.dag_id = t.dag_id and dr.run_id = t.run_id
    join dag d on d.dag_id = t.dag_id
    left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
"#;

const XCOM_JOINS: &str = " from xcom_v2 x \
     join task_instance t on t.id = x.task_instance_id \
     join dag_run dr on dr.dag_id = t.dag_id and dr.run_id = t.run_id \
     join dag d on d.dag_id = t.dag_id";

/// The reference's `order_by` allow-list (`xcom.py:210-218`), mapped to the joined columns.
fn order_column(name: &str) -> Option<&'static str> {
    match name {
        "key" => Some("x.key"),
        "timestamp" => Some("x.\"timestamp\""),
        "dag_id" => Some("t.dag_id"),
        "run_id" => Some("t.run_id"),
        "task_id" => Some("t.task_id"),
        "run_after" => Some("dr.run_after"),
        "map_index" => Some("t.region_index"),
        _ => None,
    }
}

/// The reference's `datetime.isoformat()` with the `Z` suffix (`airflow-dags` keeps its copy
/// private to the REST serializers).
fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|dt| {
        let base = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
        let micros = dt.timestamp_subsec_micros();
        if micros == 0 {
            format!("{base}Z")
        } else {
            format!("{base}.{micros:06}Z")
        }
    })
}

fn pairs(query: &str) -> Vec<(String, String)> {
    form_urlencoded::parse(query.as_bytes())
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect()
}

fn last(pairs: &[(String, String)], name: &str) -> Option<String> {
    pairs
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}

fn int(name: &str, value: &str) -> Result<i64, ApiError> {
    value.parse::<i64>().map_err(|_| ApiError::Invalid {
        field: name.to_string(),
        input: value.to_string(),
        message: "Input should be a valid integer, unable to parse string as an integer"
            .to_string(),
        kind: "int_parsing",
    })
}

fn non_negative(name: &str, value: &str) -> Result<i64, ApiError> {
    let parsed = int(name, value)?;
    if parsed < 0 {
        return Err(ApiError::Invalid {
            field: name.to_string(),
            input: value.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        });
    }
    Ok(parsed)
}

fn bool(name: &str, value: &str) -> Result<bool, ApiError> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" | "y" | "t" => Ok(true),
        "false" | "0" | "off" | "no" | "n" | "f" => Ok(false),
        _ => Err(ApiError::Invalid {
            field: name.to_string(),
            input: value.to_string(),
            message: "Input should be a valid boolean, unable to interpret input".to_string(),
            kind: "bool_parsing",
        }),
    }
}

fn datetime(name: &str, value: &str) -> Result<String, ApiError> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.to_utc().to_rfc3339())
        .map_err(|_| ApiError::Invalid {
            field: name.to_string(),
            input: value.to_string(),
            message: "Input should be a valid datetime".to_string(),
            kind: "datetime_parsing",
        })
}

/// The `GET …/xcomEntries` filters of `XComFilters.tsx` (`xcom.py:230-260`).
#[derive(Debug)]
struct XcomFilters {
    map_index: Option<i32>,
    exclude_internal_keys: bool,
    key_pattern: Option<String>,
    key_prefix_pattern: Option<String>,
    dag_display_name_pattern: Option<String>,
    dag_display_name_prefix_pattern: Option<String>,
    run_id_pattern: Option<String>,
    run_id_prefix_pattern: Option<String>,
    task_id_pattern: Option<String>,
    task_id_prefix_pattern: Option<String>,
    logical_date_gte: Option<String>,
    logical_date_lte: Option<String>,
    run_after_gte: Option<String>,
    run_after_lte: Option<String>,
    teams: Vec<String>,
}

impl XcomFilters {
    fn parse(query: &str) -> Result<Self, ApiError> {
        let pairs = pairs(query);
        let text = |name: &str| last(&pairs, name).filter(|value| !value.is_empty());
        Ok(Self {
            map_index: last(&pairs, "map_index")
                .map(|value| int("map_index", &value).map(|index| index as i32))
                .transpose()?,
            exclude_internal_keys: last(&pairs, "exclude_internal_keys")
                .map(|value| bool("exclude_internal_keys", &value))
                .transpose()?
                .unwrap_or(false),
            key_pattern: text("xcom_key_pattern").map(|value| format!("%{value}%")),
            key_prefix_pattern: text("xcom_key_prefix_pattern").map(|value| format!("{value}%")),
            dag_display_name_pattern: text("dag_display_name_pattern")
                .map(|value| format!("%{value}%")),
            dag_display_name_prefix_pattern: text("dag_display_name_prefix_pattern")
                .map(|value| format!("{value}%")),
            run_id_pattern: text("run_id_pattern").map(|value| format!("%{value}%")),
            run_id_prefix_pattern: text("run_id_prefix_pattern").map(|value| format!("{value}%")),
            task_id_pattern: text("task_id_pattern").map(|value| format!("%{value}%")),
            task_id_prefix_pattern: text("task_id_prefix_pattern").map(|value| format!("{value}%")),
            logical_date_gte: text("logical_date_gte")
                .map(|value| datetime("logical_date_gte", &value))
                .transpose()?,
            logical_date_lte: text("logical_date_lte")
                .map(|value| datetime("logical_date_lte", &value))
                .transpose()?,
            run_after_gte: text("run_after_gte")
                .map(|value| datetime("run_after_gte", &value))
                .transpose()?,
            run_after_lte: text("run_after_lte")
                .map(|value| datetime("run_after_lte", &value))
                .transpose()?,
            teams: pairs
                .iter()
                .filter(|(key, _)| key == "teams")
                .map(|(_, value)| value.clone())
                .collect(),
        })
    }

    /// `(where, binds)` with the table aliases of [`XCOM_SELECT`]. `readable` is `None` when the
    /// caller may read every Dag; otherwise it scopes the list like `ReadableXcomFilter`.
    ///
    /// shortcut: the `*_pattern` filters are plain ILIKE and the `*_prefix_pattern` ones plain
    /// LIKE; the reference's range scan, `|` OR groups and `~` match-all are not ported, add them
    /// when a page needs those semantics.
    ///
    /// shortcut: region coordinates are not modelled (ADR-072); `map_index` is the sentinel
    /// region's `region_index`, like the task-instance tab. Add region_id/region_index when the
    /// loop/region family lands.
    fn where_clause(&self, readable: Option<&HashSet<String>>) -> (String, Vec<Bind>) {
        let mut clauses = Vec::new();
        let mut binds: Vec<Bind> = Vec::new();
        fn push(clauses: &mut Vec<String>, binds: &mut Vec<Bind>, clause: &str, value: String) {
            binds.push(Bind::Text(value));
            clauses.push(format!("{clause}${}", binds.len()));
        }
        if let Some(index) = self.map_index {
            binds.push(Bind::Int(index));
            clauses.push(format!("t.region_index = ${}", binds.len()));
        }
        if self.exclude_internal_keys {
            clauses.push(format!(
                "left(x.key, {}) <> '{LOOP_XCOM_PREFIX}'",
                LOOP_XCOM_PREFIX.len()
            ));
        }
        for (clause, value) in [
            ("x.key ilike ", &self.key_pattern),
            ("x.key like ", &self.key_prefix_pattern),
            ("d.dag_display_name ilike ", &self.dag_display_name_pattern),
            (
                "d.dag_display_name like ",
                &self.dag_display_name_prefix_pattern,
            ),
            ("t.run_id ilike ", &self.run_id_pattern),
            ("t.run_id like ", &self.run_id_prefix_pattern),
            ("t.task_id ilike ", &self.task_id_pattern),
            ("t.task_id like ", &self.task_id_prefix_pattern),
        ] {
            if let Some(value) = value {
                push(&mut clauses, &mut binds, clause, value.clone());
            }
        }
        for (clause, value) in [
            ("dr.logical_date >= ", &self.logical_date_gte),
            ("dr.logical_date <= ", &self.logical_date_lte),
            ("dr.run_after >= ", &self.run_after_gte),
            ("dr.run_after <= ", &self.run_after_lte),
        ] {
            if let Some(value) = value {
                binds.push(Bind::Text(value.clone()));
                clauses.push(format!("{clause}${}::timestamptz", binds.len()));
            }
        }
        if !self.teams.is_empty() {
            binds.push(Bind::Texts(self.teams.clone()));
            clauses.push(format!(
                "t.dag_id in (select d.dag_id from dag d \
                 join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
                 where bt.team_name = any(${}))",
                binds.len()
            ));
        }
        if let Some(readable) = readable {
            binds.push(Bind::Texts(readable.iter().cloned().collect()));
            clauses.push(format!("t.dag_id = any(${})", binds.len()));
        }
        if clauses.is_empty() {
            (String::new(), binds)
        } else {
            (format!(" where {}", clauses.join(" and ")), binds)
        }
    }
}

/// The `order_by` term of the list: `-` prefix for descending, the page's column ids mapped to the
/// reference allow-list.
fn order_by(query: &str) -> Result<Option<(String, bool)>, ApiError> {
    let pairs = pairs(query);
    let Some(value) = last(&pairs, "order_by") else {
        return Ok(None);
    };
    let descending = value.starts_with('-');
    let name = value.trim_start_matches('-');
    let Some(column) = order_column(name) else {
        return Err(ApiError::BadRequest(format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        )));
    };
    Ok(Some((column.to_string(), descending)))
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}

/// `GET /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries` with the page's filters, ordering
/// and pagination. `readable_dags` is `None` when the caller may read every Dag; otherwise the
/// list is scoped to those ids like `ReadableXcomFilter`.
pub async fn entries(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    let pairs = pairs(query);
    let limit = last(&pairs, "limit")
        .map(|value| non_negative("limit", &value))
        .transpose()?
        .unwrap_or(FALLBACK_LIMIT)
        .min(MAX_LIMIT);
    let offset = last(&pairs, "offset")
        .map(|value| non_negative("offset", &value))
        .transpose()?
        .unwrap_or(0);
    let order = order_by(query)?;
    let filters = XcomFilters::parse(query)?;
    let (where_sql, binds) = filters.where_clause(readable_dags);
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;

    let count_sql = format!("select count(*){XCOM_JOINS}{where_sql}");
    let mut count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql));
    for value in &binds {
        count = match value {
            Bind::Text(text) => count.bind(text.as_str()),
            Bind::Int(value) => count.bind(*value),
            Bind::Texts(values) => count.bind(values.as_slice()),
        };
    }
    let total_entries = count.fetch_one(pool).await?;

    let order_sql = match order {
        Some((column, descending)) => {
            let direction = if descending { "desc" } else { "asc" };
            format!(" order by {column} {direction}")
        }
        None => " order by t.dag_id, t.task_id, t.run_id, t.region_id, t.region_index, x.key"
            .to_string(),
    };
    let limit_at = binds.len() + 1;
    let offset_at = limit_at + 1;
    let sql = format!("{XCOM_SELECT}{where_sql}{order_sql} limit ${limit_at} offset ${offset_at}");
    let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql));
    for value in &binds {
        rows = match value {
            Bind::Text(text) => rows.bind(text.as_str()),
            Bind::Int(value) => rows.bind(*value),
            Bind::Texts(values) => rows.bind(values.as_slice()),
        };
    }
    let rows = rows.bind(limit).bind(offset).fetch_all(pool).await?;
    let mut xcom_entries = Vec::with_capacity(rows.len());
    for row in &rows {
        xcom_entries.push(XcomEntry {
            key: row.try_get("key")?,
            timestamp: isoformat_z(row.try_get("timestamp")?),
            logical_date: isoformat_z(row.try_get("logical_date")?),
            map_index: row.try_get("map_index")?,
            region_id: None,
            region_index: None,
            task_id: row.try_get("task_id")?,
            dag_id: row.try_get("dag_id")?,
            run_id: row.try_get("run_id")?,
            dag_display_name: row.try_get("dag_display_name")?,
            task_display_name: row.try_get("task_display_name")?,
            run_after: isoformat_z(row.try_get("run_after")?),
            team_name: if airflow_config::multi_team() {
                row.try_get("team_name")?
            } else {
                None
            },
        });
    }
    Ok(XcomCollection {
        xcom_entries,
        total_entries,
    }
    .to_json())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_global_query_keeps_the_reference_filters() {
        let filters = XcomFilters::parse(
            "map_index=2&exclude_internal_keys=true&xcom_key_pattern=return\
             &dag_display_name_prefix_pattern=UI&run_id_pattern=manual\
             &task_id_prefix_pattern=extract&logical_date_gte=2026-01-15T00%3A00%3A00Z\
             &run_after_lte=2026-01-16T00%3A00%3A00Z",
        )
        .unwrap();
        let (where_sql, binds) = filters.where_clause(None);
        assert!(where_sql.contains("t.region_index = $1"));
        assert!(where_sql.contains("left(x.key, 14) <> '_airflow_loop_'"));
        assert!(where_sql.contains("x.key ilike $2"));
        assert!(where_sql.contains("d.dag_display_name like $3"));
        assert!(where_sql.contains("t.run_id ilike $4"));
        assert!(where_sql.contains("t.task_id like $5"));
        assert!(where_sql.contains("dr.logical_date >= $6::timestamptz"));
        assert!(where_sql.contains("dr.run_after <= $7::timestamptz"));
        assert_eq!(
            binds,
            [
                Bind::Int(2),
                Bind::Text("%return%".into()),
                Bind::Text("UI%".into()),
                Bind::Text("%manual%".into()),
                Bind::Text("extract%".into()),
                Bind::Text("2026-01-15T00:00:00+00:00".into()),
                Bind::Text("2026-01-16T00:00:00+00:00".into()),
            ]
        );
    }

    #[test]
    fn the_teams_filter_and_readable_scope_combine() {
        let readable = HashSet::from(["dag_a".to_string()]);
        let (sql, binds) = XcomFilters::parse("teams=team_a")
            .unwrap()
            .where_clause(Some(&readable));
        assert!(sql.contains("dag_bundle_team"));
        assert!(sql.contains("t.dag_id = any($2)"));
        assert!(matches!(&binds[0], Bind::Texts(teams) if teams == &["team_a".to_string()]));
        assert!(matches!(&binds[1], Bind::Texts(ids) if ids == &["dag_a".to_string()]));
    }

    #[test]
    fn the_readable_scope_is_one_dag_id_array() {
        let readable: HashSet<String> =
            ["dag_a", "dag_b"].iter().map(|id| id.to_string()).collect();
        let (where_sql, binds) = XcomFilters::parse("")
            .unwrap()
            .where_clause(Some(&readable));
        assert_eq!(where_sql, " where t.dag_id = any($1)");
        let [Bind::Texts(ids)] = binds.as_slice() else {
            panic!("expected one text[] bind, got {binds:?}");
        };
        let mut ids = ids.clone();
        ids.sort();
        assert_eq!(ids, ["dag_a", "dag_b"]);
    }

    #[test]
    fn the_scope_starts_empty_for_the_global_read() {
        let (where_sql, binds) = XcomFilters::parse("exclude_internal_keys=true")
            .unwrap()
            .where_clause(None);
        assert_eq!(
            where_sql,
            format!(" where left(x.key, 14) <> '{LOOP_XCOM_PREFIX}'")
        );
        assert!(binds.is_empty());
    }

    #[test]
    fn the_order_allow_list_maps_the_page_columns() {
        assert_eq!(
            order_by("order_by=-run_after").unwrap(),
            Some(("dr.run_after".into(), true))
        );
        assert_eq!(
            order_by("order_by=map_index").unwrap(),
            Some(("t.region_index".into(), false))
        );
        assert_eq!(order_by("limit=50").unwrap(), None);
        let error = order_by("order_by=team_name").unwrap_err();
        assert_eq!(error.status(), 400);
    }

    #[test]
    fn an_unparsable_map_index_is_a_422() {
        let error = XcomFilters::parse("map_index=nope").unwrap_err();
        assert_eq!(error.status(), 422);
    }
}
