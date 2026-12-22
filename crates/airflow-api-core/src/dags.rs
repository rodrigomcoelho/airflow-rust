//! Shared Dag list reads used by `/api/v2/dags`.
//!
//! Source: `core_api/routes/public/dags.py:98-160`, `common/db/dags.py:42-100` and the
//! `common/parameters` filters. The query parsing reuses the UI contract types and the SQL
//! filter builder in [`crate::ui::dags`], adding the REST-only validation semantics: every
//! invalid query parameter is collected in declaration order, scalars keep the last occurrence
//! and only after validation does `SortParam` check the ordering.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde_json::json;
use sqlx::{PgPool, Row};

use airflow_dags::dag_list::{
    DAG_SELECT_ALIASED, DagCollection, ListError, MAX_ORDER_BY, build_dag, signing_secret,
    tags_for, validation_error,
};
use airflow_dags::query::{self, QueryParamError};
use airflow_ui_api::query::QueryParams;

use crate::ui::dags::{
    DateRange, TagMatchMode, UiDagFilters, UiDagQuery, bind_all, bind_all_scalar, max_page_size,
    resolve_order, where_clause,
};

/// A failed REST Dag list request: the query validation envelope or a hidden 500.
#[derive(Debug)]
pub enum DagListError {
    List(ListError),
    Internal(String),
}

impl From<ListError> for DagListError {
    fn from(error: ListError) -> Self {
        Self::List(error)
    }
}

impl DagListError {
    pub fn status(&self) -> u16 {
        match self {
            Self::List(error) => error.status(),
            Self::Internal(_) => 500,
        }
    }

    pub fn body(&self) -> String {
        match self {
            Self::List(error) => error.body(),
            Self::Internal(message) => {
                eprintln!("airflow: internal error: {message}");
                r#"{"detail":"Internal Server Error"}"#.to_string()
            }
        }
    }
}

fn internal(error: impl std::fmt::Display) -> DagListError {
    DagListError::Internal(error.to_string())
}

fn parse_bool_param(name: &str, raw: &str, errors: &mut Vec<QueryParamError>) -> Option<bool> {
    match airflow_ui_api::query::parse_bool(raw) {
        Some(value) => Some(value),
        None => {
            errors.push(query::bool_parsing(name, raw));
            None
        }
    }
}

fn parse_datetime_param(raw: &str) -> Result<DateTime<Utc>, bool> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(raw) {
        return Ok(parsed.with_timezone(&Utc));
    }
    if NaiveDate::parse_from_str(raw, "%Y-%m-%d").is_ok()
        || ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
            .iter()
            .any(|format| NaiveDateTime::parse_from_str(raw, format).is_ok())
    {
        // Pydantic accepts a naive datetime; `UtcDateTime` then rejects it at bind time (500).
        return Err(true);
    }
    Err(false)
}

fn parse_bound(
    name: &'static str,
    raw: Option<&str>,
    errors: &mut Vec<QueryParamError>,
    naive: &mut bool,
) -> Option<DateTime<Utc>> {
    let raw = raw?;
    match parse_datetime_param(raw) {
        Ok(value) => Some(value),
        Err(true) => {
            *naive = true;
            None
        }
        Err(false) => {
            errors.push(query::datetime_from_date_parsing(name, raw));
            None
        }
    }
}

/// Parse `GET /api/v2/dags` exactly as the FastAPI route does.
pub fn parse_list_query(query: &str) -> Result<UiDagQuery, DagListError> {
    let params = QueryParams::parse(query);
    let last = |name: &str| {
        params
            .get_all_raw(name)
            .into_iter()
            .last()
            .map(str::to_string)
    };
    let all = |name: &str| {
        params
            .get_all_raw(name)
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };

    // The `dag_run_state` transform raises an HTTPException before pydantic reports other errors.
    let dag_run_states = all("dag_run_state");
    let latest_dag_run_state = if dag_run_states.is_empty() {
        Vec::new()
    } else {
        let mut values = Vec::with_capacity(dag_run_states.len());
        for state in dag_run_states {
            if state == "none" {
                values.push(None);
            } else if matches!(state.as_str(), "queued" | "running" | "success" | "failed") {
                values.push(Some(state));
            } else {
                return Err(ListError::Message(
                    "Invalid value for state. Valid values are queued, running, success, failed"
                        .to_string(),
                )
                .into());
            }
        }
        values
    };

    let raw_limit = last("limit");
    let raw_offset = last("offset");
    let raw_tags_match_mode = last("tags_match_mode");
    let raw_exclude_stale = last("exclude_stale");
    let raw_paused = last("paused");
    let raw_has_import_errors = last("has_import_errors");
    let raw_last_dag_run_state = last("last_dag_run_state");
    let raw_has_asset_schedule = last("has_asset_schedule");
    let raw_is_favorite = last("is_favorite");
    let raw_is_scheduled = last("is_scheduled");

    let mut errors = Vec::new();
    let mut limit = 50;
    if let Some(raw) = &raw_limit {
        match query::parse_non_negative("limit", raw) {
            Ok(value) => limit = value.min(max_page_size()),
            Err(error) => errors.push(error),
        }
    }
    let mut offset = 0;
    if let Some(raw) = &raw_offset {
        match query::parse_non_negative("offset", raw) {
            Ok(value) => offset = value,
            Err(error) => errors.push(error),
        }
    }
    let mut tags_match_mode = TagMatchMode::Any;
    if let Some(raw) = &raw_tags_match_mode {
        match raw.as_str() {
            "any" => tags_match_mode = TagMatchMode::Any,
            "all" => tags_match_mode = TagMatchMode::All,
            _ => errors.push(
                QueryParamError::new(
                    "tags_match_mode",
                    raw.clone(),
                    "Input should be 'any' or 'all'",
                    "literal_error",
                )
                .with_ctx(json!({ "expected": "'any' or 'all'" })),
            ),
        }
    }
    let mut exclude_stale = true;
    if let Some(raw) = &raw_exclude_stale
        && let Some(value) = parse_bool_param("exclude_stale", raw, &mut errors)
    {
        exclude_stale = value;
    }
    let paused = raw_paused
        .as_deref()
        .and_then(|raw| parse_bool_param("paused", raw, &mut errors));
    let has_import_errors = raw_has_import_errors
        .as_deref()
        .and_then(|raw| parse_bool_param("has_import_errors", raw, &mut errors));
    let mut last_dag_run_state = None;
    if let Some(raw) = &raw_last_dag_run_state {
        if matches!(raw.as_str(), "queued" | "running" | "success" | "failed") {
            last_dag_run_state = Some(raw.clone());
        } else {
            let expected = "'queued', 'running', 'success' or 'failed'";
            errors.push(
                QueryParamError::new(
                    "last_dag_run_state",
                    raw.clone(),
                    format!("Input should be {expected}"),
                    "enum",
                )
                .with_ctx(json!({ "expected": expected })),
            );
        }
    }
    let has_asset_schedule = raw_has_asset_schedule
        .as_deref()
        .and_then(|raw| parse_bool_param("has_asset_schedule", raw, &mut errors));

    let mut naive_datetime = false;
    let dag_run_start_date = DateRange {
        gte: parse_bound(
            "dag_run_start_date_gte",
            last("dag_run_start_date_gte").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
        gt: parse_bound(
            "dag_run_start_date_gt",
            last("dag_run_start_date_gt").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
        lte: parse_bound(
            "dag_run_start_date_lte",
            last("dag_run_start_date_lte").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
        lt: parse_bound(
            "dag_run_start_date_lt",
            last("dag_run_start_date_lt").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
    };
    let dag_run_end_date = DateRange {
        gte: parse_bound(
            "dag_run_end_date_gte",
            last("dag_run_end_date_gte").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
        gt: parse_bound(
            "dag_run_end_date_gt",
            last("dag_run_end_date_gt").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
        lte: parse_bound(
            "dag_run_end_date_lte",
            last("dag_run_end_date_lte").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
        lt: parse_bound(
            "dag_run_end_date_lt",
            last("dag_run_end_date_lt").as_deref(),
            &mut errors,
            &mut naive_datetime,
        ),
    };
    let is_favorite = raw_is_favorite
        .as_deref()
        .and_then(|raw| parse_bool_param("is_favorite", raw, &mut errors));
    let is_scheduled = raw_is_scheduled
        .as_deref()
        .and_then(|raw| parse_bool_param("is_scheduled", raw, &mut errors));

    if !errors.is_empty() {
        return Err(validation_error(errors).into());
    }
    if naive_datetime {
        return Err(internal("naive datetime is disallowed"));
    }

    let raw_orders = all("order_by");
    let mut order = Vec::new();
    if raw_orders.is_empty() {
        order.push(("dag_id".to_string(), false));
    } else {
        if raw_orders.len() > MAX_ORDER_BY {
            return Err(ListError::TooMany(raw_orders).into());
        }
        for raw in &raw_orders {
            let name = raw.trim_start_matches('-');
            if !matches!(
                name,
                "dag_id"
                    | "dag_display_name"
                    | "next_dagrun"
                    | "last_run_state"
                    | "last_run_start_date"
            ) {
                return Err(ListError::Disallowed(name.to_string()).into());
            }
            order.push((name.to_string(), raw.starts_with('-')));
        }
    }

    let filters = UiDagFilters {
        tags: all("tags"),
        tags_match_mode,
        owners: all("owners"),
        dag_id_pattern: last("dag_id_pattern"),
        dag_id_prefix_pattern: last("dag_id_prefix_pattern"),
        dag_display_name_pattern: last("dag_display_name_pattern"),
        dag_display_name_prefix_pattern: last("dag_display_name_prefix_pattern"),
        exclude_stale,
        paused,
        has_import_errors,
        last_dag_run_state,
        bundle_name: last("bundle_name").filter(|value| !value.is_empty()),
        bundle_version: last("bundle_version").filter(|value| !value.is_empty()),
        has_asset_schedule,
        asset_dependency: last("asset_dependency"),
        latest_dag_run_state,
        dag_run_start_date,
        dag_run_end_date,
        is_favorite,
        timetable_type: all("timetable_type"),
        is_scheduled,
        ..Default::default()
    };

    Ok(UiDagQuery {
        limit,
        offset,
        order,
        dag_runs_limit: 10,
        filters,
    })
}

/// Run a parsed `GET /api/v2/dags` query, scoped to `readable_dags` (`None` = every Dag).
pub async fn list_query(
    parsed: &UiDagQuery,
    user_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagCollection, DagListError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| internal("database unavailable"))?;
    run_list(pool, parsed, user_id, readable_dags).await
}

async fn run_list(
    pool: &PgPool,
    parsed: &UiDagQuery,
    user_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagCollection, DagListError> {
    let (where_sql, binds) = where_clause(&parsed.filters, user_id, readable_dags);
    let joins = if parsed.needs_latest_run_join() {
        " left join (select dag_id, max(id) as max_id from dag_run group by dag_id) mr \
            on mr.dag_id = d.dag_id \
          left join dag_run lr on lr.id = mr.max_id"
    } else {
        ""
    };
    let total_sql = format!("select count(*) from dag d{joins} {where_sql}");
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(total_sql)), &binds)
            .fetch_one(pool)
            .await
            .map_err(internal)?;
    let order_sql = parsed
        .resolved_order()
        .iter()
        .map(|(name, descending)| {
            format!(
                "{} {}",
                resolve_order(name),
                if *descending { "desc" } else { "asc" }
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let page_sql = format!(
        "{DAG_SELECT_ALIASED}{joins} {where_sql} order by {order_sql} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(page_sql)), &binds)
        .bind(parsed.limit)
        .bind(parsed.offset)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
    let mut tags = tags_for(pool, &rows).await.map_err(internal)?;
    let secret = signing_secret().map_err(internal)?;
    let mut dags = Vec::with_capacity(rows.len());
    for row in &rows {
        let dag_id: String = row.try_get("dag_id").map_err(internal)?;
        let dag_tags = tags.remove(&dag_id).unwrap_or_default();
        dags.push(build_dag(row, dag_tags, &secret).map_err(internal)?);
    }
    Ok(DagCollection {
        dags,
        total_entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_follow_the_route_signature() {
        let parsed = parse_list_query("").expect("defaults");
        assert_eq!(parsed.limit, 50);
        assert_eq!(parsed.offset, 0);
        assert_eq!(parsed.order, vec![("dag_id".to_string(), false)]);
        assert!(parsed.filters.exclude_stale);
        assert_eq!(parsed.filters.tags_match_mode, TagMatchMode::Any);
    }

    #[test]
    fn validation_errors_keep_the_declaration_order() {
        let err = parse_list_query(
            "limit=-1&offset=x&paused=maybe&tags_match_mode=x&last_dag_run_state=x&is_scheduled=x&exclude_stale=x&has_import_errors=x",
        )
        .unwrap_err();
        assert_eq!(err.status(), 422);
        let body: serde_json::Value = serde_json::from_str(&err.body()).unwrap();
        let names: Vec<String> = body["detail"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["loc"][1].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            names,
            [
                "limit",
                "offset",
                "tags_match_mode",
                "exclude_stale",
                "paused",
                "has_import_errors",
                "last_dag_run_state",
                "is_scheduled"
            ]
        );
    }

    #[test]
    fn state_transform_wins_over_validation_errors() {
        let err = parse_list_query("dag_run_state=nope&limit=-1").unwrap_err();
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":"Invalid value for state. Valid values are queued, running, success, failed"}"#
        );
    }

    #[test]
    fn unknown_keys_are_ignored_and_scalars_keep_the_last_value() {
        let parsed = parse_list_query("foo=bar&paused=maybe&paused=true&limit=-1&limit=5").unwrap();
        assert_eq!(parsed.limit, 5);
        assert_eq!(parsed.filters.paused, Some(true));
        assert_eq!(
            parse_list_query("limit=1_0&offset=%2B2")
                .expect("pydantic ints")
                .limit,
            10
        );
    }

    #[test]
    fn ordering_validation_follows_query_validation() {
        let err = parse_list_query("order_by=nope&limit=-1").unwrap_err();
        assert_eq!(err.status(), 422);
        let err = parse_list_query("order_by=last_run_run_after").unwrap_err();
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'last_run_run_after' is disallowed or the attribute does not exist on the model"}"#
        );
        let parsed =
            parse_list_query("order_by=-dag_display_name&order_by=last_run_state").unwrap();
        assert_eq!(
            parsed.resolved_order(),
            vec![
                ("dag_display_name".to_string(), true),
                ("last_run_state".to_string(), false),
                ("dag_id".to_string(), true),
            ]
        );
    }

    #[test]
    fn date_and_boolean_validation_match_pydantic() {
        let err =
            parse_list_query("dag_run_start_date_gte=2026-13-99&is_favorite=y&is_scheduled=x")
                .unwrap_err();
        assert_eq!(err.status(), 422);
        let body: serde_json::Value = serde_json::from_str(&err.body()).unwrap();
        assert_eq!(
            body["detail"][0]["ctx"]["error"],
            "month value is outside expected range of 1-12"
        );
        assert_eq!(body["detail"][1]["loc"], json!(["query", "is_scheduled"]));
        let err = parse_list_query("dag_run_state=none&dag_run_state=failed").unwrap();
        assert_eq!(err.filters.latest_dag_run_state.len(), 2);
        assert_eq!(err.filters.latest_dag_run_state[0], None);
    }
}
