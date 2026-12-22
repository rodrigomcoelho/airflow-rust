//! `GET /ui/dags`, `/ui/dags/folders` and `/ui/dags/timetable_types` served natively.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/dags.py:98-382` and the
//! parameter/filter implementations it depends on (`common/parameters/{dag,dag_run,search}.py`,
//! `common/db/dags.py`, `common/db/common.py`).
//!
//! Faithfulness notes:
//! - `total_entries` counts the filtered Dag rows before pagination.
//! - `latest_dag_runs` uses `row_number()` over `(run_after desc, id desc)` and keeps
//!   `dag_runs_limit` rows per Dag, then returns them globally ordered by `run_after desc`.
//! - `latest_dag_runs`' `duration` is the computed pydantic field, in seconds.
//! - The response applies `response_model_exclude_none=True`: the [`UiDag`] DTOs omit nulls.
//! - `readable_dags`/`readable_assets` are caller-supplied permission scopes. `None` means
//!   unrestricted (the reference's root user); the server function must pass the real sets.
//! - `has_pending_actions` is rejected until the HITL family lands (ADR-11); `teams` filters
//!   through the Dag bundle association like the reference `_TeamsFilter`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use airflow_dags::dag_list::{DAG_SELECT_ALIASED, Dag, build_dag, signing_secret};
use airflow_ui_api::dto::dags::{
    DagFolder, DagFolderCollection, DagRecentTaskStateCounts, DagRecentTaskStateCountsCollection,
    DagRunLight, DagRunStateCounts, DagRunStateCountsCollection, DagRunStateCountsResponse,
    DagTag as UiDagTag, DagTimetableTypeCollection, UiDag, UiDagCollection,
};
use airflow_ui_api::query::{QueryKey, QueryParams, parse_bool};
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::{PgArguments, Postgres};
use sqlx::{PgPool, Row};

use crate::error::ApiError;

/// `[api] fallback_page_limit` default (`parameters/base.py:47`).
pub const DEFAULT_PAGE_SIZE: i64 = 50;
/// `[api] maximum_page_limit` default (`parameters/base.py:116-117`).
pub const MAX_PAGE_SIZE: i64 = 100;
/// `_MAX_DAG_RUN_STATE_WINDOW_HOURS` (`parameters/dag_run.py:53`).
pub const MAX_DAG_RUN_STATE_WINDOW_HOURS: i64 = 24 * 366 * 100;
/// `SortParam.MAX_SORT_PARAMS` (`parameters/sort.py:43`).
pub const MAX_SORT_PARAMS: usize = 10;

/// `tags_match_mode` (`_TagsFilter`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TagMatchMode {
    #[default]
    Any,
    All,
}

/// One `RangeFilter` (`parameters/range.py`): independent lower and upper bounds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DateRange {
    pub gte: Option<DateTime<Utc>>,
    pub gt: Option<DateTime<Utc>>,
    pub lte: Option<DateTime<Utc>>,
    pub lt: Option<DateTime<Utc>>,
}

impl DateRange {
    pub fn is_active(&self) -> bool {
        self.gte.is_some() || self.gt.is_some() || self.lte.is_some() || self.lt.is_some()
    }
}

/// Every filter the native BFF applies. Absent values keep the upstream default.
#[derive(Debug, Clone, PartialEq)]
pub struct UiDagFilters {
    pub dag_ids: Vec<String>,
    pub tags: Vec<String>,
    pub tags_match_mode: TagMatchMode,
    pub owners: Vec<String>,
    pub dag_id_pattern: Option<String>,
    pub dag_id_prefix_pattern: Option<String>,
    pub dag_display_name_pattern: Option<String>,
    pub dag_display_name_prefix_pattern: Option<String>,
    pub exclude_stale: bool,
    pub paused: Option<bool>,
    pub scheduling_state: Option<String>,
    pub has_import_errors: Option<bool>,
    pub last_dag_run_state: Option<String>,
    pub dag_run_state: Option<String>,
    pub dag_run_state_within_hours: Option<i64>,
    pub bundle_name: Option<String>,
    pub bundle_version: Option<String>,
    pub relative_fileloc_prefix: Option<String>,
    pub timetable_type: Vec<String>,
    pub is_favorite: Option<bool>,
    pub teams: Vec<String>,
    /// REST `/api/v2/dags` filters (left at their defaults by the UI BFF).
    pub has_asset_schedule: Option<bool>,
    pub asset_dependency: Option<String>,
    pub latest_dag_run_state: Vec<Option<String>>,
    pub dag_run_start_date: DateRange,
    pub dag_run_end_date: DateRange,
    pub is_scheduled: Option<bool>,
}

impl Default for UiDagFilters {
    fn default() -> Self {
        Self {
            dag_ids: Vec::new(),
            tags: Vec::new(),
            tags_match_mode: TagMatchMode::Any,
            owners: Vec::new(),
            dag_id_pattern: None,
            dag_id_prefix_pattern: None,
            dag_display_name_pattern: None,
            dag_display_name_prefix_pattern: None,
            // `_ExcludeStaleFilter.depends` defaults to true.
            exclude_stale: true,
            paused: None,
            scheduling_state: None,
            has_import_errors: None,
            last_dag_run_state: None,
            dag_run_state: None,
            dag_run_state_within_hours: None,
            bundle_name: None,
            bundle_version: None,
            relative_fileloc_prefix: None,
            timetable_type: Vec::new(),
            is_favorite: None,
            teams: Vec::new(),
            has_asset_schedule: None,
            asset_dependency: None,
            latest_dag_run_state: Vec::new(),
            dag_run_start_date: DateRange::default(),
            dag_run_end_date: DateRange::default(),
            is_scheduled: None,
        }
    }
}

/// A parsed `/ui/dags` request.
#[derive(Debug, Clone, PartialEq)]
pub struct UiDagQuery {
    pub limit: i64,
    pub offset: i64,
    /// Resolved sort keys with their direction; the primary key is appended by [`Self::resolved_order`].
    pub order: Vec<(String, bool)>,
    pub dag_runs_limit: i64,
    pub filters: UiDagFilters,
}

impl Default for UiDagQuery {
    fn default() -> Self {
        Self {
            limit: DEFAULT_PAGE_SIZE,
            offset: 0,
            order: Vec::new(),
            dag_runs_limit: 10,
            filters: UiDagFilters::default(),
        }
    }
}

impl UiDagQuery {
    /// Parse the route query, rejecting contract keys the BFF does not apply.
    ///
    /// Unknown keys (anything outside the 129-key contract) are ignored, like FastAPI does.
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let mut parsed = Self::default();
        let mut order = Vec::new();

        for (key, value) in params.iter() {
            match key {
                "limit" => {
                    parsed.limit = parse_non_negative("limit", value)?;
                    parsed.limit = parsed.limit.min(max_page_size());
                }
                "offset" => {
                    parsed.offset = parse_non_negative("offset", value)?;
                }
                "order_by" => {
                    for requested in value.split(',') {
                        let requested = requested.trim();
                        let (name, descending) = match requested.strip_prefix('-') {
                            Some(rest) => (rest, true),
                            None => (requested, false),
                        };
                        if !ORDER_FIELDS.contains(&name) {
                            return Err(ApiError::BadRequest(format!(
                                "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                            )));
                        }
                        order.push((name.to_string(), descending));
                    }
                }
                "dag_runs_limit" => {
                    parsed.dag_runs_limit = parse_integer("dag_runs_limit", value)?;
                }
                "dag_ids" => parsed.filters.dag_ids.push(value.to_string()),
                "tags" => parsed.filters.tags.push(value.to_string()),
                "tags_match_mode" => {
                    parsed.filters.tags_match_mode = match value {
                        "any" => TagMatchMode::Any,
                        "all" => TagMatchMode::All,
                        _ => {
                            return Err(enum_error("tags_match_mode", value, "'any' or 'all'"));
                        }
                    };
                }
                "owners" => parsed.filters.owners.push(value.to_string()),
                "dag_id_pattern" => parsed.filters.dag_id_pattern = Some(value.to_string()),
                "dag_id_prefix_pattern" => {
                    parsed.filters.dag_id_prefix_pattern = Some(value.to_string())
                }
                "dag_display_name_pattern" => {
                    parsed.filters.dag_display_name_pattern = Some(value.to_string())
                }
                "dag_display_name_prefix_pattern" => {
                    parsed.filters.dag_display_name_prefix_pattern = Some(value.to_string())
                }
                "exclude_stale" => {
                    parsed.filters.exclude_stale = parse_boolean("exclude_stale", value)?
                }
                "paused" => parsed.filters.paused = Some(parse_boolean("paused", value)?),
                "scheduling_state" => {
                    parsed.filters.scheduling_state = Some(match value {
                        "active" | "draining" | "paused" => value.to_string(),
                        _ => {
                            return Err(enum_error(
                                "scheduling_state",
                                value,
                                "'active', 'draining' or 'paused'",
                            ));
                        }
                    });
                }
                "has_import_errors" => {
                    parsed.filters.has_import_errors =
                        Some(parse_boolean("has_import_errors", value)?)
                }
                "last_dag_run_state" => {
                    parsed.filters.last_dag_run_state =
                        Some(dag_run_state("last_dag_run_state", value)?)
                }
                "dag_run_state" => {
                    parsed.filters.dag_run_state = Some(dag_run_state("dag_run_state", value)?)
                }
                "dag_run_state_within_hours" => {
                    let hours = parse_integer("dag_run_state_within_hours", value)?;
                    if hours <= 0 {
                        return Err(ApiError::Invalid {
                            field: "dag_run_state_within_hours".into(),
                            input: value.into(),
                            message: "Input should be greater than 0".into(),
                            kind: "greater_than",
                        });
                    }
                    if hours > MAX_DAG_RUN_STATE_WINDOW_HOURS {
                        return Err(ApiError::Invalid {
                            field: "dag_run_state_within_hours".into(),
                            input: value.into(),
                            message: format!(
                                "Input should be less than or equal to {MAX_DAG_RUN_STATE_WINDOW_HOURS}"
                            ),
                            kind: "less_than_equal",
                        });
                    }
                    parsed.filters.dag_run_state_within_hours = Some(hours);
                }
                "bundle_name" => parsed.filters.bundle_name = Some(value.to_string()),
                "bundle_version" => parsed.filters.bundle_version = Some(value.to_string()),
                "relative_fileloc_prefix" => {
                    parsed.filters.relative_fileloc_prefix = Some(value.to_string())
                }
                "timetable_type" => parsed.filters.timetable_type.push(value.to_string()),
                "is_favorite" => {
                    parsed.filters.is_favorite = Some(parse_boolean("is_favorite", value)?)
                }
                "teams" => parsed.filters.teams.push(value.to_string()),
                // Contract keys with no native implementation yet: fail loudly instead of
                // silently dropping a filter the user selected.
                "has_pending_actions"
                | "has_asset_schedule"
                | "asset_dependency"
                | "dag_folder"
                | "view"
                | "gantt"
                | "sort"
                | "cursor" => return Err(ApiError::Unsupported(key.to_string())),
                other => {
                    if QueryKey::parse(other).is_some() {
                        return Err(ApiError::Unsupported(other.to_string()));
                    }
                    // Outside the UI contract: FastAPI ignores it, so do we.
                }
            }
        }

        if order.len() > MAX_SORT_PARAMS {
            return Err(ApiError::BadRequest(format!(
                "Ordering with more than {MAX_SORT_PARAMS} parameters is not allowed. Provided: {}",
                python_list(
                    &order
                        .iter()
                        .map(|(name, descending)| {
                            format!("{}{name}", if *descending { "-" } else { "" })
                        })
                        .collect::<Vec<_>>()
                )
            )));
        }
        if order.is_empty() {
            order.push(("dag_id".to_string(), false));
        }
        parsed.order = order;
        Ok(parsed)
    }

    /// The resolved `ORDER BY` keys; `SortParam` appends the primary key when absent, with the
    /// direction of the first requested key (`parameters/sort.py:117-121`).
    pub fn resolved_order(&self) -> Vec<(String, bool)> {
        let mut order = self.order.clone();
        if !order.iter().any(|(name, _)| name == "dag_id") {
            let descending = order
                .first()
                .map(|(_, descending)| *descending)
                .unwrap_or(false);
            order.push(("dag_id".to_string(), descending));
        }
        order
    }

    pub(crate) fn needs_latest_run_join(&self) -> bool {
        self.filters.last_dag_run_state.is_some()
            || !self.filters.latest_dag_run_state.is_empty()
            || self.filters.dag_run_start_date.is_active()
            || self.filters.dag_run_end_date.is_active()
            || self
                .order
                .iter()
                .any(|(name, _)| name.starts_with("last_run_"))
    }
}

const ORDER_FIELDS: &[&str] = &[
    "dag_id",
    "dag_display_name",
    "next_dagrun",
    "last_run_state",
    "last_run_start_date",
    "last_run_run_after",
];

pub(crate) fn resolve_order(name: &str) -> &'static str {
    match name {
        "dag_id" => "d.dag_id",
        "dag_display_name" => "coalesce(d.dag_display_name, d.dag_id)",
        "next_dagrun" => "d.next_dagrun",
        "last_run_state" => "lr.state",
        "last_run_start_date" => "lr.start_date",
        "last_run_run_after" => "lr.run_after",
        _ => "d.dag_id",
    }
}

pub(crate) fn max_page_size() -> i64 {
    airflow_config::get("api", "maximum_page_limit")
        .and_then(|value| value.parse().ok())
        .unwrap_or(MAX_PAGE_SIZE)
}

fn python_list(items: &[String]) -> String {
    let quoted: Vec<String> = items
        .iter()
        .map(|item| format!("'{}'", item.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", quoted.join(", "))
}

fn enum_error(field: &str, input: &str, expected: &str) -> ApiError {
    ApiError::Invalid {
        field: field.into(),
        input: input.into(),
        message: format!("Input should be {expected}"),
        kind: "enum",
    }
}

fn dag_run_state(field: &str, value: &str) -> Result<String, ApiError> {
    match value {
        "queued" | "running" | "success" | "failed" => Ok(value.to_string()),
        _ => Err(enum_error(
            field,
            value,
            "'queued', 'running', 'success' or 'failed'",
        )),
    }
}

fn parse_boolean(field: &str, value: &str) -> Result<bool, ApiError> {
    parse_bool(value).ok_or_else(|| ApiError::Invalid {
        field: field.into(),
        input: value.into(),
        message: "Input should be a valid boolean, unable to interpret input".into(),
        kind: "bool_parsing",
    })
}

fn query_param_error(error: airflow_dags::query::QueryParamError) -> ApiError {
    ApiError::Invalid {
        field: error.field().to_string(),
        input: error.input,
        message: error.message,
        kind: error.kind,
    }
}

/// Python integers have no width: values beyond `i64::MAX` saturate, negative values fail `ge=0`.
fn parse_non_negative(field: &'static str, value: &str) -> Result<i64, ApiError> {
    airflow_dags::query::parse_non_negative(field, value).map_err(query_param_error)
}

fn parse_integer(field: &str, value: &str) -> Result<i64, ApiError> {
    airflow_dags::query::parse_integer(field, value).map_err(query_param_error)
}

/// Run the native list.
pub async fn list(
    pool: &PgPool,
    query: &str,
    user_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
    readable_assets: Option<&HashSet<i64>>,
) -> Result<UiDagCollection, ApiError> {
    let parsed = UiDagQuery::parse(query)?;
    list_query(pool, &parsed, user_id, readable_dags, readable_assets).await
}

/// Run an already parsed request (the server function may cache or forward it).
pub async fn list_query(
    pool: &PgPool,
    query: &UiDagQuery,
    user_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
    readable_assets: Option<&HashSet<i64>>,
) -> Result<UiDagCollection, ApiError> {
    let (where_sql, binds) = where_clause(&query.filters, user_id, readable_dags);
    let joins = if query.needs_latest_run_join() {
        " left join (select dag_id, max(id) as max_id from dag_run group by dag_id) mr on mr.dag_id = d.dag_id \
          left join dag_run lr on lr.id = mr.max_id"
    } else {
        ""
    };

    let total_sql = format!("select count(*) from dag d{joins} {where_sql}");
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(total_sql)), &binds)
            .fetch_one(pool)
            .await?;

    let order_sql = query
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
        .bind(query.limit)
        .bind(query.offset)
        .fetch_all(pool)
        .await?;

    let mut tags = tags_for(pool, &rows).await?;
    let secret = signing_secret().map_err(|err| ApiError::Internal(err.to_string()))?;
    let mut dags = Vec::with_capacity(rows.len());
    for row in &rows {
        let dag_id: String = row.try_get("dag_id")?;
        let dag_tags = tags.remove(&dag_id).unwrap_or_default();
        dags.push(build_dag(row, dag_tags, &secret)?);
    }

    let ids: Vec<String> = dags.iter().map(|dag| dag.dag_id.clone()).collect();
    let favorites = favorites(pool, user_id, &ids).await?;
    let unfinished = unfinished_dags(pool, &ids).await?;
    let latest = latest_runs(pool, &ids, query.dag_runs_limit).await?;
    let asset_expressions = asset_expressions(pool, &ids).await?;
    let teams = team_names(pool, &ids).await?;

    Ok(assemble(
        dags,
        total_entries,
        &favorites,
        &unfinished,
        latest,
        asset_expressions,
        &teams,
        readable_assets,
    ))
}

/// The filtered `WHERE` fragment and its binds.
pub(crate) fn where_clause(
    filters: &UiDagFilters,
    user_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> (String, Vec<Bind>) {
    let mut sql = String::from("where true");
    let mut binds = Vec::new();

    let mut push = |clause: String, clause_binds: Vec<Bind>| {
        sql.push_str(" and (");
        let mut piece = clause;
        for bind in clause_binds {
            piece = piece.replacen('?', &format!("${}", binds.len() + 1), 1);
            binds.push(bind);
        }
        sql.push_str(&piece);
        sql.push(')');
    };

    if filters.exclude_stale {
        push("d.is_stale = false".to_string(), vec![]);
    }
    if let Some(dag_ids) = readable_dags {
        push(
            "d.dag_id = any(?)".to_string(),
            vec![Bind::Texts(dag_ids.iter().cloned().collect())],
        );
    }
    if !filters.dag_ids.is_empty() {
        push(
            "d.dag_id = any(?)".to_string(),
            vec![Bind::Texts(filters.dag_ids.clone())],
        );
    }
    if let Some(paused) = filters.paused {
        push("d.is_paused = ?".to_string(), vec![Bind::Bool(paused)]);
    }
    match filters.scheduling_state.as_deref() {
        Some("active") => push(
            "d.is_paused = false and d.is_draining = false".to_string(),
            vec![],
        ),
        Some("draining") => push(
            "d.is_paused = false and d.is_draining = true".to_string(),
            vec![],
        ),
        Some("paused") => push(
            "d.is_paused = true and d.is_draining = false".to_string(),
            vec![],
        ),
        _ => {}
    }
    if let Some(has_import_errors) = filters.has_import_errors {
        push(
            "d.has_import_errors = ?".to_string(),
            vec![Bind::Bool(has_import_errors)],
        );
    }
    if let Some(bundle_name) = &filters.bundle_name {
        push(
            "d.bundle_name = ?".to_string(),
            vec![Bind::Text(bundle_name.clone())],
        );
    }
    if let Some(bundle_version) = &filters.bundle_version {
        push(
            "d.bundle_version = ?".to_string(),
            vec![Bind::Text(bundle_version.clone())],
        );
    }
    if !filters.timetable_type.is_empty() {
        push(
            "d.timetable_type = any(?)".to_string(),
            vec![Bind::Texts(filters.timetable_type.clone())],
        );
    }
    if let Some(prefix) = &filters.relative_fileloc_prefix
        && !prefix.is_empty()
    {
        let directory = prefix.trim_end_matches('/');
        push(
            r#"d.relative_fileloc like ? escape '\'"#.to_string(),
            vec![Bind::Text(format!("{}/%", escape_like(directory)))],
        );
    }
    if !filters.tags.is_empty() {
        match filters.tags_match_mode {
            TagMatchMode::All => {
                for tag in &filters.tags {
                    push(
                        "exists (select 1 from dag_tag t where t.dag_id = d.dag_id and t.name = ?)"
                            .to_string(),
                        vec![Bind::Text(tag.clone())],
                    );
                }
            }
            TagMatchMode::Any => push(
                "exists (select 1 from dag_tag t where t.dag_id = d.dag_id and t.name = any(?))"
                    .to_string(),
                vec![Bind::Texts(filters.tags.clone())],
            ),
        }
    }
    if !filters.owners.is_empty() {
        let clauses = vec![r#"d.owners ilike ? escape '\'"#; filters.owners.len()].join(" or ");
        let binds = filters
            .owners
            .iter()
            .map(|owner| Bind::Text(format!("%{}%", escape_like(owner))))
            .collect();
        push(format!("({clauses})"), binds);
    }
    if !filters.teams.is_empty() {
        push(
            "d.bundle_name in (select t.dag_bundle_name from dag_bundle_team t where t.team_name = any(?))"
                .to_string(),
            vec![Bind::Texts(filters.teams.clone())],
        );
    }
    if let Some(pattern) = &filters.dag_id_pattern {
        push(search_clause("d.dag_id", pattern), bind_pattern(pattern));
    }
    if let Some(pattern) = &filters.dag_id_prefix_pattern {
        let (clause, closure_binds) = prefix_clause("d.dag_id", pattern);
        push(clause, closure_binds);
    }
    if let Some(pattern) = &filters.dag_display_name_pattern {
        push(
            search_clause("coalesce(d.dag_display_name, d.dag_id)", pattern),
            bind_pattern(pattern),
        );
    }
    if let Some(pattern) = &filters.dag_display_name_prefix_pattern {
        let (clause, closure_binds) =
            prefix_clause("coalesce(d.dag_display_name, d.dag_id)", pattern);
        push(clause, closure_binds);
    }
    if let Some(state) = &filters.last_dag_run_state {
        push("lr.state = ?".to_string(), vec![Bind::Text(state.clone())]);
    }
    if let Some(state) = &filters.dag_run_state {
        match filters.dag_run_state_within_hours {
            Some(hours) => push(
                "exists (select 1 from dag_run ar where ar.dag_id = d.dag_id and ar.state = ? and ar.run_after >= now() - make_interval(hours => ?))".to_string(),
                vec![Bind::Text(state.clone()), Bind::Int(hours)],
            ),
            None => push(
                "exists (select 1 from dag_run ar where ar.dag_id = d.dag_id and ar.state = ?)"
                    .to_string(),
                vec![Bind::Text(state.clone())],
            ),
        }
    }
    if let Some(favorite) = filters.is_favorite {
        let user = user_id.unwrap_or_default();
        if favorite {
            push(
                "exists (select 1 from dag_favorite f where f.dag_id = d.dag_id and f.user_id = ?)"
                    .to_string(),
                vec![Bind::Text(user.to_string())],
            );
        } else {
            push(
                "not exists (select 1 from dag_favorite f where f.dag_id = d.dag_id and f.user_id = ?)"
                    .to_string(),
                vec![Bind::Text(user.to_string())],
            );
        }
    }
    if let Some(has_asset_schedule) = filters.has_asset_schedule {
        let clause = if has_asset_schedule {
            "exists (select 1 from dag_schedule_asset_reference r where r.dag_id = d.dag_id)"
        } else {
            "not exists (select 1 from dag_schedule_asset_reference r where r.dag_id = d.dag_id)"
        };
        push(clause.to_string(), vec![]);
    }
    if let Some(asset_dependency) = &filters.asset_dependency {
        let pattern = format!("%{}%", escape_like(asset_dependency));
        push(
            "d.dag_id in (select r.dag_id from dag_schedule_asset_reference r \
                          join asset a on a.id = r.asset_id \
                          where a.name ilike ? escape '\\' or a.uri ilike ? escape '\\')"
                .to_string(),
            vec![Bind::Text(pattern.clone()), Bind::Text(pattern)],
        );
    }
    if !filters.latest_dag_run_state.is_empty() {
        let mut has_null = false;
        let mut values = Vec::new();
        for state in &filters.latest_dag_run_state {
            match state {
                Some(state) => values.push(state.clone()),
                None => has_null = true,
            }
        }
        match (has_null, values.is_empty()) {
            (true, true) => push("lr.state is null".to_string(), vec![]),
            (true, false) => push(
                "(lr.state is null or lr.state = any(?))".to_string(),
                vec![Bind::Texts(values)],
            ),
            (false, _) => push("lr.state = any(?)".to_string(), vec![Bind::Texts(values)]),
        }
    }
    for (column, range) in [
        ("lr.start_date", &filters.dag_run_start_date),
        ("lr.end_date", &filters.dag_run_end_date),
    ] {
        if let Some(value) = range.gte {
            push(format!("{column} >= ?"), vec![Bind::Timestamp(value)]);
        }
        if let Some(value) = range.gt {
            push(format!("{column} > ?"), vec![Bind::Timestamp(value)]);
        }
        if let Some(value) = range.lte {
            push(format!("{column} <= ?"), vec![Bind::Timestamp(value)]);
        }
        if let Some(value) = range.lt {
            push(format!("{column} < ?"), vec![Bind::Timestamp(value)]);
        }
    }
    if let Some(is_scheduled) = filters.is_scheduled {
        let clause = if is_scheduled {
            "d.timetable_type not in ('NullTimetable', 'PartitionedAtRuntime')"
        } else {
            "d.timetable_type in ('NullTimetable', 'PartitionedAtRuntime')"
        };
        push(clause.to_string(), vec![]);
    }

    (sql, binds)
}

fn search_clause(column: &str, pattern: &str) -> String {
    if pattern.contains('|') {
        let terms: Vec<&str> = pattern
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            let clauses: Vec<String> = terms.iter().map(|_| format!("{column} ilike ?")).collect();
            return format!("({})", clauses.join(" or "));
        }
    }
    format!("{column} ilike ?")
}

fn bind_pattern(pattern: &str) -> Vec<Bind> {
    let value = if pattern == "~" { "%" } else { pattern };
    if value.contains('|') {
        let terms: Vec<&str> = value
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            return terms
                .into_iter()
                .map(|term| Bind::Text(format!("%{term}%")))
                .collect();
        }
    }
    vec![Bind::Text(format!("%{value}%"))]
}

/// `_PrefixPatternParam`: pipe = OR, `~` = match all, trailing punctuation stripped, range
/// bounds plus a `substr` equality to keep the predicate index-friendly
/// (`parameters/search.py:44-145`).
fn prefix_clause(column: &str, pattern: &str) -> (String, Vec<Bind>) {
    if pattern.contains('|') {
        let terms: Vec<&str> = pattern
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            let mut clauses = Vec::new();
            let mut binds = Vec::new();
            for term in terms {
                let (clause, term_binds) = single_prefix_clause(column, term);
                clauses.push(format!("({clause})"));
                binds.extend(term_binds);
            }
            return (format!("({})", clauses.join(" or ")), binds);
        }
    }
    single_prefix_clause(column, pattern)
}

fn single_prefix_clause(column: &str, raw: &str) -> (String, Vec<Bind>) {
    let term = if raw == "~" { "" } else { raw };
    let lower = prefix_lower_bound(term);
    if lower.is_empty() {
        return (format!("{column} is not null"), Vec::new());
    }
    let upper = prefix_range_upper(term);
    let mut sql = format!("{column} >= ?");
    let mut binds = vec![Bind::Text(lower.clone())];
    if let Some(upper) = upper {
        sql.push_str(&format!(" and {column} < ?"));
        binds.push(Bind::Text(upper));
    }
    sql.push_str(&format!(" and substr({column}, 1, ?) = ?"));
    binds.push(Bind::Int32(lower.chars().count() as i32));
    binds.push(Bind::Text(lower));
    (sql, binds)
}

fn prefix_lower_bound(term: &str) -> String {
    let trimmed = term.trim_end_matches(|c: char| !c.is_alphanumeric());
    trimmed.to_string()
}

fn prefix_range_upper(term: &str) -> Option<String> {
    let trimmed = term.trim_end_matches(|c: char| !c.is_alphanumeric());
    let mut chars: Vec<char> = trimmed.chars().collect();
    while let Some(last) = chars.pop() {
        let Some(bumped) = char::from_u32(last as u32 + 1) else {
            continue;
        };
        if !bumped.is_alphanumeric() {
            continue;
        }
        chars.push(bumped);
        return Some(chars.into_iter().collect());
    }
    None
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

async fn tags_for(
    pool: &PgPool,
    rows: &[sqlx::postgres::PgRow],
) -> Result<HashMap<String, Vec<airflow_dags::dag_list::DagTag>>, sqlx::Error> {
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.try_get::<String, _>("dag_id").ok())
        .collect();
    let mut tags: HashMap<String, Vec<airflow_dags::dag_list::DagTag>> = HashMap::new();
    if ids.is_empty() {
        return Ok(tags);
    }
    let tag_rows = sqlx::query("select dag_id, name from dag_tag where dag_id = any($1)")
        .bind(&ids)
        .fetch_all(pool)
        .await?;
    for row in &tag_rows {
        let dag_id: String = row.try_get("dag_id")?;
        tags.entry(dag_id)
            .or_default()
            .push(airflow_dags::dag_list::DagTag {
                name: row.try_get("name")?,
                dag_id: row.try_get("dag_id")?,
                dag_display_name: String::new(),
            });
    }
    for group in tags.values_mut() {
        group.sort_by(|a, b| a.name.cmp(&b.name));
    }
    Ok(tags)
}

async fn favorites(
    pool: &PgPool,
    user_id: Option<&str>,
    ids: &[String],
) -> Result<HashSet<String>, sqlx::Error> {
    let Some(user_id) = user_id else {
        return Ok(HashSet::new());
    };
    let rows: Vec<String> = sqlx::query_scalar(
        "select dag_id from dag_favorite where user_id = $1 and dag_id = any($2)",
    )
    .bind(user_id)
    .bind(ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// `State.unfinished_dr_states` = queued + running (`utils/state.py:149`).
async fn unfinished_dags(pool: &PgPool, ids: &[String]) -> Result<HashSet<String>, sqlx::Error> {
    let rows: Vec<String> = sqlx::query_scalar(
        "select distinct dag_id from dag_run where dag_id = any($1) and state in ('queued', 'running')",
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// The `row_number()` query from `routes/ui/dags.py:258-290`.
async fn latest_runs(
    pool: &PgPool,
    ids: &[String],
    dag_runs_limit: i64,
) -> Result<Vec<DagRunLight>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        r#"
        with ranked as (
            select id, dag_id, run_id, end_date, logical_date, run_after, start_date, state,
                   row_number() over (
                       partition by dag_id
                       order by run_after desc, id desc
                   ) as rn
            from dag_run
            where dag_id = any($1)
        )
        select id, dag_id, run_id, end_date, logical_date, run_after, start_date, state
        from ranked
        where rn <= $2
        order by run_after desc
        "#,
    )
    .bind(ids)
    .bind(dag_runs_limit)
    .fetch_all(pool)
    .await?;

    let mut runs = Vec::with_capacity(rows.len());
    for row in &rows {
        let start: Option<DateTime<Utc>> = row.try_get("start_date")?;
        let end: Option<DateTime<Utc>> = row.try_get("end_date")?;
        let duration = match (start, end) {
            (Some(start), Some(end)) => {
                Some((end - start).num_microseconds().unwrap_or(0) as f64 / 1_000_000.0)
            }
            _ => None,
        };
        runs.push(DagRunLight {
            id: i64::from(row.try_get::<i32, _>("id")?),
            dag_id: row.try_get("dag_id")?,
            run_id: row.try_get("run_id")?,
            logical_date: isoformat_z(row.try_get("logical_date")?),
            run_after: isoformat_z(Some(row.try_get("run_after")?)).unwrap_or_default(),
            start_date: isoformat_z(start),
            end_date: isoformat_z(end),
            state: row.try_get("state")?,
            duration,
        });
    }
    Ok(runs)
}

async fn asset_expressions(
    pool: &PgPool,
    ids: &[String],
) -> Result<HashMap<String, Value>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query("select dag_id, asset_expression from dag where dag_id = any($1)")
        .bind(ids)
        .fetch_all(pool)
        .await?;
    let mut expressions = HashMap::new();
    for row in &rows {
        if let Some(expression) = row.try_get::<Option<Value>, _>("asset_expression")? {
            expressions.insert(row.try_get("dag_id")?, expression);
        }
    }
    Ok(expressions)
}

async fn team_names(pool: &PgPool, ids: &[String]) -> Result<HashMap<String, String>, sqlx::Error> {
    if !airflow_config::multi_team() || ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        "select d.dag_id, bt.team_name from dag d \
         join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
         where d.dag_id = any($1)",
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    let mut names = HashMap::new();
    for row in &rows {
        names.insert(row.try_get("dag_id")?, row.try_get("team_name")?);
    }
    Ok(names)
}

/// Build the response from already fetched rows. Kept separate so the golden test can exercise
/// the exact serialization order without a database.
#[allow(clippy::too_many_arguments)]
fn assemble(
    dags: Vec<Dag>,
    total_entries: i64,
    favorites: &HashSet<String>,
    unfinished: &HashSet<String>,
    latest: Vec<DagRunLight>,
    mut asset_expressions: HashMap<String, Value>,
    teams: &HashMap<String, String>,
    readable_assets: Option<&HashSet<i64>>,
) -> UiDagCollection {
    let mut runs_by_dag: HashMap<String, Vec<DagRunLight>> = HashMap::new();
    for run in latest {
        runs_by_dag.entry(run.dag_id.clone()).or_default().push(run);
    }

    let rows = dags
        .into_iter()
        .map(|dag| {
            let asset_expression =
                asset_expressions
                    .remove(&dag.dag_id)
                    .map(|expression| match readable_assets {
                        Some(readable) => redact_asset_expression(&expression, readable),
                        None => expression,
                    });
            let latest_dag_runs = runs_by_dag.remove(&dag.dag_id).unwrap_or_default();
            UiDag {
                dag_id: dag.dag_id.clone(),
                dag_display_name: dag.dag_display_name.clone(),
                is_paused: dag.is_paused,
                scheduling_state: dag.scheduling_state,
                is_stale: dag.is_stale,
                last_parsed_time: dag.last_parsed_time,
                last_parse_duration: dag.last_parse_duration,
                last_expired: dag.last_expired,
                bundle_name: dag.bundle_name,
                bundle_version: dag.bundle_version,
                relative_fileloc: dag.relative_fileloc,
                fileloc: dag.fileloc,
                description: dag.description,
                timetable_summary: dag.timetable_summary,
                timetable_description: dag.timetable_description,
                timetable_partitioned: dag.timetable_partitioned,
                timetable_periodic: dag.timetable_periodic,
                tags: dag
                    .tags
                    .into_iter()
                    .map(|tag| UiDagTag {
                        name: tag.name,
                        dag_id: tag.dag_id,
                        dag_display_name: tag.dag_display_name,
                    })
                    .collect(),
                max_active_tasks: i64::from(dag.max_active_tasks),
                max_active_runs: dag.max_active_runs.map(i64::from),
                max_consecutive_failed_dag_runs: i64::from(dag.max_consecutive_failed_dag_runs),
                has_task_concurrency_limits: dag.has_task_concurrency_limits,
                has_import_errors: dag.has_import_errors,
                next_dagrun_logical_date: dag.next_dagrun_logical_date,
                next_dagrun_data_interval_start: dag.next_dagrun_data_interval_start,
                next_dagrun_data_interval_end: dag.next_dagrun_data_interval_end,
                next_dagrun_run_after: dag.next_dagrun_run_after,
                allowed_run_types: dag
                    .allowed_run_types
                    .and_then(|value| serde_json::from_value::<Vec<String>>(value).ok()),
                owners: dag.owners,
                asset_expression,
                latest_dag_runs,
                has_unfinished_runs: unfinished.contains(&dag.dag_id),
                pending_actions: Vec::new(),
                is_favorite: favorites.contains(&dag.dag_id),
                team_name: teams.get(&dag.dag_id).cloned(),
                is_backfillable: dag.is_backfillable,
                file_token: dag.file_token,
            }
        })
        .collect();

    UiDagCollection {
        total_entries,
        dags: rows,
    }
}

/// `redact_asset_expression` (`common/asset_expression.py:24-70`): an unreadable `asset` leaf
/// keeps its place but loses its identity; `alias`/`asset_ref` leaves are unchanged.
fn redact_asset_expression(expression: &Value, readable: &HashSet<i64>) -> Value {
    redact_node(expression, readable)
}

fn redact_node(node: &Value, readable: &HashSet<i64>) -> Value {
    let Some(object) = node.as_object() else {
        return node.clone();
    };
    if let Some(asset) = object.get("asset") {
        let Some(asset) = asset.as_object() else {
            return node.clone();
        };
        let readable_asset = asset
            .get("id")
            .and_then(Value::as_i64)
            .is_some_and(|id| readable.contains(&id));
        if readable_asset {
            return serde_json::json!({ "asset": asset });
        }
        return serde_json::json!({
            "asset": {
                "uri": null,
                "name": null,
                "group": asset.get("group").cloned().unwrap_or(Value::Null),
                "id": null,
                "hidden": true,
            }
        });
    }
    for key in ["all", "any"] {
        if let Some(children) = object.get(key).and_then(Value::as_array) {
            let children: Vec<Value> = children
                .iter()
                .map(|child| redact_node(child, readable))
                .collect();
            return serde_json::json!({ key: children });
        }
    }
    node.clone()
}

/// `PurePosixPath(relative_fileloc).parent != "."`, scoped to the bundle.
pub async fn folders(
    pool: &PgPool,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagFolderCollection, ApiError> {
    let mut sql = String::from(
        "select distinct bundle_name, relative_fileloc from dag \
         where relative_fileloc is not null and is_stale = false",
    );
    let mut binds = Vec::new();
    if let Some(readable) = readable_dags {
        sql.push_str(" and dag_id = any($1)");
        binds.push(Bind::Texts(readable.iter().cloned().collect()));
    }
    let rows = bind_all(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .fetch_all(pool)
        .await?;
    let mut folders = BTreeSet::new();
    for row in &rows {
        let bundle_name: String = row.try_get("bundle_name")?;
        let relative_fileloc: String = row.try_get("relative_fileloc")?;
        let parent = posix_parent(&relative_fileloc).unwrap_or_default();
        folders.insert((bundle_name, parent));
    }
    let folders: Vec<DagFolder> = folders
        .into_iter()
        .map(|(bundle_name, folder)| DagFolder {
            bundle_name,
            folder,
        })
        .collect();
    Ok(DagFolderCollection {
        total_entries: folders.len() as i64,
        folders,
    })
}

/// `GET /ui/dags/timetable_types` (`routes/ui/dags.py:382-420`): distinct, non-stale, non-empty
/// timetable types with offset/limit and the case-sensitive prefix pattern.
pub async fn timetable_types(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagTimetableTypeCollection, ApiError> {
    let (limit, offset, prefix) = parse_timetable_query(query)?;

    let mut where_sql = String::from("where dag.is_stale = false and dag.timetable_type <> ''");
    let mut binds = Vec::new();
    if let Some(readable) = readable_dags {
        where_sql.push_str(&format!(" and dag.dag_id = any(${})", binds.len() + 1));
        binds.push(Bind::Texts(readable.iter().cloned().collect()));
    }
    if let Some(prefix) = &prefix {
        let (clause, prefix_binds) = prefix_clause("dag.timetable_type", prefix);
        let mut piece = clause;
        for bind in prefix_binds {
            piece = piece.replacen('?', &format!("${}", binds.len() + 1), 1);
            binds.push(bind);
        }
        where_sql.push_str(&format!(" and ({piece})"));
    }

    let count_sql = format!("select count(distinct dag.timetable_type) from dag {where_sql}");
    let total_entries: i64 =
        bind_all_scalar(sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql)), &binds)
            .fetch_one(pool)
            .await?;

    let list_sql = format!(
        "select dag.timetable_type from dag {where_sql} \
         group by dag.timetable_type order by dag.timetable_type limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let mut statement = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(list_sql));
    for bind in &binds {
        statement = match bind.clone() {
            Bind::Text(value) => statement.bind(value),
            Bind::Texts(values) => statement.bind(values),
            Bind::Int(value) => statement.bind(value),
            Bind::Int32(value) => statement.bind(value),
            Bind::Bool(value) => statement.bind(value),
            Bind::Timestamp(value) => statement.bind(value),
        };
    }
    let rows: Vec<String> = statement.bind(limit).bind(offset).fetch_all(pool).await?;

    Ok(DagTimetableTypeCollection {
        total_entries,
        timetable_types: rows,
    })
}

/// `GET /ui/dags/run_state_counts` (`routes/ui/dags.py:468-516`).
///
/// One capped count per requested Dag and run state. The cap keeps a Dag with a very long
/// history from scanning its whole run table; the UI renders `N+` once a count reaches it.
pub async fn run_state_counts(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagRunStateCountsCollection, ApiError> {
    let params = QueryParams::parse(query);
    let requested: Vec<String> = params
        .get_all_raw(DagQueryKey::DagIds.as_str())
        .into_iter()
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    if requested.is_empty() {
        return Err(ApiError::Invalid {
            field: "dag_ids".into(),
            input: String::new(),
            message: "List should have at least 1 item after validation, not 0".into(),
            kind: "too_short",
        });
    }
    let requested: Vec<String> = requested
        .into_iter()
        .filter(|dag_id| readable_dags.is_none_or(|readable| readable.contains(dag_id)))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let mut dags = Vec::new();
    if !requested.is_empty() {
        let rows = sqlx::query(
            "select d.dag_id, \
                least(count(dr.id) filter (where dr.state = 'queued'), $2::bigint) as queued, \
                least(count(dr.id) filter (where dr.state = 'running'), $2::bigint) as running, \
                least(count(dr.id) filter (where dr.state = 'success'), $2::bigint) as success, \
                least(count(dr.id) filter (where dr.state = 'failed'), $2::bigint) as failed \
             from dag d left join dag_run dr on dr.dag_id = d.dag_id \
             where d.dag_id = any($1) group by d.dag_id order by d.dag_id",
        )
        .bind(&requested)
        .bind(STATE_COUNT_CAP)
        .fetch_all(pool)
        .await?;
        for row in rows {
            dags.push(DagRunStateCountsResponse {
                dag_id: row.try_get("dag_id")?,
                state_counts: DagRunStateCounts {
                    queued: row.try_get("queued")?,
                    running: row.try_get("running")?,
                    success: row.try_get("success")?,
                    failed: row.try_get("failed")?,
                },
            });
        }
    }

    Ok(DagRunStateCountsCollection {
        dags,
        state_count_limit: STATE_COUNT_CAP,
    })
}

/// `GET /ui/dags/recent_task_instance_state_counts` (`routes/ui/dags.py:519-620`).
///
/// The counts cover every running run of the requested Dags, or the latest requested run when a
/// Dag has none. Runs the caller may not read are dropped, like the Python route.
pub async fn recent_task_state_counts(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DagRecentTaskStateCountsCollection, ApiError> {
    let params = QueryParams::parse(query);
    let run_ids: Vec<i64> = params
        .get_all_raw(DagQueryKey::DagRunIds.as_str())
        .into_iter()
        .filter_map(|value| value.parse().ok())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if run_ids.is_empty() {
        return Err(ApiError::Invalid {
            field: "dag_run_ids".into(),
            input: String::new(),
            message: "List should have at least 1 item after validation, not 0".into(),
            kind: "too_short",
        });
    }

    let rows = sqlx::query(
        "select id, dag_id, run_id, run_after from dag_run where id = any($1) order by run_after",
    )
    .bind(&run_ids)
    .fetch_all(pool)
    .await?;
    let mut latest: BTreeMap<String, (i64, String)> = BTreeMap::new();
    let mut requested_dags = Vec::new();
    for row in rows {
        let dag_id: String = row.try_get("dag_id")?;
        if readable_dags.is_some_and(|readable| !readable.contains(&dag_id)) {
            continue;
        }
        let id: i32 = row.try_get("id")?;
        let run_id: String = row.try_get("run_id")?;
        // `order by run_after` asc means the last row per Dag is the latest requested run.
        latest.insert(dag_id.clone(), (i64::from(id), run_id));
        requested_dags.push(dag_id);
    }
    requested_dags.sort();
    requested_dags.dedup();

    let mut dags = Vec::new();
    if !requested_dags.is_empty() {
        let running_rows = sqlx::query(
            "select dag_id, run_id, run_after from dag_run \
             where state = 'running' and dag_id = any($1) order by run_after, run_id",
        )
        .bind(&requested_dags)
        .fetch_all(pool)
        .await?;
        let mut counted: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in running_rows {
            counted
                .entry(row.try_get("dag_id")?)
                .or_default()
                .push(row.try_get("run_id")?);
        }
        for dag_id in &requested_dags {
            counted.entry(dag_id.clone()).or_insert_with(|| {
                let (_, run_id) = latest
                    .get(dag_id)
                    .cloned()
                    .expect("every requested Dag has a latest run");
                vec![run_id]
            });
        }

        let counted_dags: Vec<String> = counted.keys().cloned().collect();
        let counted_run_ids: Vec<String> = counted
            .values()
            .flatten()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let count_rows = sqlx::query(
            "select dag_id, run_id, state, count(id) as cnt from task_instance \
             where dag_id = any($1) and run_id = any($2) \
             group by dag_id, run_id, state",
        )
        .bind(&counted_dags)
        .bind(&counted_run_ids)
        .fetch_all(pool)
        .await?;

        let mut state_counts: BTreeMap<String, BTreeMap<String, i64>> = BTreeMap::new();
        let mut counted_pairs: HashSet<(String, String)> = HashSet::new();
        for (dag_id, runs) in &counted {
            for run_id in runs {
                counted_pairs.insert((dag_id.clone(), run_id.clone()));
            }
        }
        for row in count_rows {
            let dag_id: String = row.try_get("dag_id")?;
            let run_id: String = row.try_get("run_id")?;
            if !counted_pairs.contains(&(dag_id.clone(), run_id)) {
                continue;
            }
            let count: i64 = row.try_get("cnt")?;
            if count == 0 {
                continue;
            }
            let state: Option<String> = row.try_get("state")?;
            let key = state.unwrap_or_else(|| "no_status".to_string());
            *state_counts
                .entry(dag_id)
                .or_default()
                .entry(key)
                .or_default() += count;
        }

        for dag_id in requested_dags {
            let run_ids = counted.remove(&dag_id).unwrap_or_default();
            dags.push(DagRecentTaskStateCounts {
                state_counts: state_counts.remove(&dag_id).unwrap_or_default(),
                dag_id,
                run_ids,
            });
        }
    }

    Ok(DagRecentTaskStateCountsCollection { dags })
}

/// The query keys of the two count endpoints. They are not part of the public URL contract enum
/// because upstream reads them as `list[str]`/`list[int]` query parameters, not as SearchParams.
#[derive(Clone, Copy)]
enum DagQueryKey {
    DagIds,
    DagRunIds,
}

impl DagQueryKey {
    const fn as_str(self) -> &'static str {
        match self {
            Self::DagIds => "dag_ids",
            Self::DagRunIds => "dag_run_ids",
        }
    }
}

/// `STATE_COUNT_CAP` (`routes/ui/dags.py:100`).
pub const STATE_COUNT_CAP: i64 = 1000;

fn parse_timetable_query(query: &str) -> Result<(i64, i64, Option<String>), ApiError> {
    let params = QueryParams::parse(query);
    let mut limit = DEFAULT_PAGE_SIZE;
    let mut offset = 0;
    let mut prefix = None;
    for (key, value) in params.iter() {
        match key {
            "limit" => limit = parse_non_negative("limit", value)?.min(max_page_size()),
            "offset" => offset = parse_non_negative("offset", value)?,
            "timetable_type_prefix_pattern" => prefix = Some(value.to_string()),
            other if QueryKey::parse(other).is_some() => {
                return Err(ApiError::Unsupported(other.to_string()));
            }
            _ => {}
        }
    }
    Ok((limit, offset, prefix))
}

/// `PurePosixPath(path).parent`; root-level files map to `""` so root-only bundles appear in the
/// folder collection (`routes/ui/dags.py:415-419`).
fn posix_parent(path: &str) -> Option<String> {
    let mut parts: Vec<&str> = path
        .split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .collect();
    parts.pop()?;
    Some(parts.join("/"))
}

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

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Bind {
    Text(String),
    Texts(Vec<String>),
    Int(i64),
    Int32(i32),
    Bool(bool),
    Timestamp(DateTime<Utc>),
}

pub(crate) fn bind_one<'q>(
    query: sqlx::query::Query<'q, Postgres, PgArguments>,
    bind: Bind,
) -> sqlx::query::Query<'q, Postgres, PgArguments> {
    match bind {
        Bind::Text(value) => query.bind(value),
        Bind::Texts(values) => query.bind(values),
        Bind::Int(value) => query.bind(value),
        Bind::Int32(value) => query.bind(value),
        Bind::Bool(value) => query.bind(value),
        Bind::Timestamp(value) => query.bind(value),
    }
}

pub(crate) fn bind_all<'q>(
    mut query: sqlx::query::Query<'q, Postgres, PgArguments>,
    binds: &[Bind],
) -> sqlx::query::Query<'q, Postgres, PgArguments> {
    for bind in binds {
        query = bind_one(query, bind.clone());
    }
    query
}

pub(crate) fn bind_all_scalar<'q>(
    mut query: sqlx::query::QueryScalar<'q, Postgres, i64, PgArguments>,
    binds: &[Bind],
) -> sqlx::query::QueryScalar<'q, Postgres, i64, PgArguments> {
    for bind in binds {
        query = match bind.clone() {
            Bind::Text(value) => query.bind(value),
            Bind::Texts(values) => query.bind(values),
            Bind::Int(value) => query.bind(value),
            Bind::Int32(value) => query.bind(value),
            Bind::Bool(value) => query.bind(value),
            Bind::Timestamp(value) => query.bind(value),
        };
    }
    query
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_route_signature() {
        let query = UiDagQuery::parse("").unwrap();
        assert_eq!(query.limit, 50);
        assert_eq!(query.offset, 0);
        assert_eq!(query.dag_runs_limit, 10);
        assert!(query.filters.exclude_stale);
        assert_eq!(query.order, vec![("dag_id".to_string(), false)]);
    }

    #[test]
    fn pagination_is_clamped_and_validated() {
        let query = UiDagQuery::parse("limit=1000&offset=7").unwrap();
        assert_eq!(query.limit, 100);
        assert_eq!(query.offset, 7);
        let error = UiDagQuery::parse("limit=-1").unwrap_err();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("greater_than_equal"));
        assert!(UiDagQuery::parse("limit=abc").is_err());
    }

    #[test]
    fn repeated_filters_are_collected() {
        let query =
            UiDagQuery::parse("tags=a&tags=b&owners=x&owners=y&timetable_type=t&dag_ids=d1")
                .unwrap();
        assert_eq!(query.filters.tags, ["a", "b"]);
        assert_eq!(query.filters.owners, ["x", "y"]);
        assert_eq!(query.filters.timetable_type, ["t"]);
        assert_eq!(query.filters.dag_ids, ["d1"]);
    }

    #[test]
    fn unknown_contract_keys_are_rejected() {
        let error = UiDagQuery::parse("has_pending_actions=true").unwrap_err();
        assert_eq!(error.status(), 400);
        assert!(error.body().contains("has_pending_actions"));
        // Outside the 129-key contract FastAPI ignores the key.
        assert!(UiDagQuery::parse("utm_source=mail").is_ok());
    }

    #[test]
    fn order_allow_list_and_primary_key_append() {
        let query =
            UiDagQuery::parse("order_by=-dag_display_name&order_by=last_run_state").unwrap();
        assert_eq!(
            query.resolved_order(),
            vec![
                ("dag_display_name".to_string(), true),
                ("last_run_state".to_string(), false),
                ("dag_id".to_string(), true),
            ]
        );
        assert!(UiDagQuery::parse("order_by=nope").is_err());
        let too_many = (0..=MAX_SORT_PARAMS)
            .map(|_| "order_by=dag_id")
            .collect::<Vec<_>>()
            .join("&");
        let error = UiDagQuery::parse(&too_many).unwrap_err();
        assert!(error.body().contains("more than 10 parameters"));
    }

    #[test]
    fn invalid_values_match_pydantic_messages() {
        let error = UiDagQuery::parse("paused=maybe").unwrap_err();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("bool_parsing"));
        let error = UiDagQuery::parse("scheduling_state=sleeping").unwrap_err();
        assert!(error.body().contains("enum"));
        let error = UiDagQuery::parse("dag_run_state_within_hours=0").unwrap_err();
        assert!(error.body().contains("greater_than"));
        let error = UiDagQuery::parse("dag_run_state_within_hours=878401").unwrap_err();
        assert!(error.body().contains("less_than_equal"));
    }

    #[test]
    fn prefix_bounds_skip_punctuation_and_carry_to_the_previous_character() {
        assert_eq!(prefix_range_upper("abc"), Some("abd".to_string()));
        assert_eq!(prefix_range_upper("a9"), Some("b".to_string()));
        assert_eq!(prefix_range_upper("z"), None);
        assert_eq!(prefix_range_upper("test_"), Some("tesu".to_string()));
        assert_eq!(prefix_range_upper("_"), None);
        assert_eq!(prefix_lower_bound("test_"), "test");
        assert_eq!(prefix_lower_bound("_"), "");
    }

    #[test]
    fn filters_build_sql_with_binds_in_order() {
        let filters = UiDagFilters {
            tags: vec!["a".into(), "b".into()],
            tags_match_mode: TagMatchMode::All,
            owners: vec!["ops".into()],
            paused: Some(true),
            exclude_stale: true,
            ..Default::default()
        };
        let (sql, binds) = where_clause(&filters, Some("7"), None);
        assert!(sql.contains("d.is_stale = false"));
        assert!(sql.contains("d.is_paused = $1"));
        assert!(sql.contains("t.name = $2"));
        assert!(sql.contains("t.name = $3"));
        assert!(sql.contains("escape '\\'"));
        assert_eq!(
            binds,
            vec![
                Bind::Bool(true),
                Bind::Text("a".into()),
                Bind::Text("b".into()),
                Bind::Text("%ops%".into()),
            ]
        );
    }

    #[test]
    fn search_and_prefix_filters_use_pipe_as_or() {
        let filters = UiDagFilters {
            dag_id_pattern: Some("a|b".into()),
            dag_id_prefix_pattern: Some("x|y_".into()),
            ..Default::default()
        };
        let (sql, binds) = where_clause(&filters, None, None);
        assert_eq!(sql.matches("d.dag_id ilike").count(), 2);
        assert!(sql.contains("d.dag_id >= $3"));
        assert!(sql.contains("substr(d.dag_id, 1, $5) = $6"));
        assert_eq!(
            binds,
            vec![
                Bind::Text("%a%".into()),
                Bind::Text("%b%".into()),
                Bind::Text("x".into()),
                Bind::Text("y".into()),
                Bind::Int32(1),
                Bind::Text("x".into()),
                Bind::Text("y".into()),
                Bind::Text("z".into()),
                Bind::Int32(1),
                Bind::Text("y".into()),
            ]
        );
    }

    #[test]
    fn teams_filter_uses_the_bundle_association() {
        let query = UiDagQuery::parse("teams=team_a&teams=team_b").unwrap();
        assert_eq!(query.filters.teams, ["team_a", "team_b"]);
        let (sql, binds) = where_clause(&query.filters, None, None);
        assert!(sql.contains("from dag_bundle_team t where t.team_name = any($1)"));
        assert_eq!(
            binds,
            vec![Bind::Texts(vec!["team_a".into(), "team_b".into()])]
        );
    }

    #[test]
    fn readable_scope_is_an_in_filter() {
        let readable: HashSet<String> = ["a".to_string(), "b".to_string()].into_iter().collect();
        let (sql, binds) = where_clause(&UiDagFilters::default(), None, Some(&readable));
        assert!(sql.contains("d.dag_id = any($1)"));
        let Bind::Texts(values) = &binds[0] else {
            panic!("expected texts");
        };
        let mut values = values.clone();
        values.sort();
        assert_eq!(values, ["a", "b"]);
    }

    #[test]
    fn asset_expression_redaction_keeps_the_tree_shape() {
        let expression = serde_json::json!({
            "any": [
                {"asset": {"id": 1, "name": "one", "uri": "s3://one", "group": "g"}},
                {"asset": {"id": 2, "name": "two", "uri": "s3://two", "group": "g"}},
                {"asset_ref": {"name": "ref", "uri": null}},
            ]
        });
        let readable: HashSet<i64> = [1].into_iter().collect();
        let redacted = redact_asset_expression(&expression, &readable);
        assert_eq!(
            serde_json::to_string(&redacted).unwrap(),
            r#"{"any":[{"asset":{"id":1,"name":"one","uri":"s3://one","group":"g"}},{"asset":{"uri":null,"name":null,"group":"g","id":null,"hidden":true}},{"asset_ref":{"name":"ref","uri":null}}]}"#
        );
    }

    fn fixture_dag() -> Dag {
        Dag {
            dag_id: "canary".into(),
            dag_display_name: "Canary".into(),
            is_paused: false,
            scheduling_state: "active".into(),
            is_stale: false,
            last_parsed_time: Some("2026-01-01T00:00:00Z".into()),
            last_parse_duration: Some(0.5),
            last_expired: None,
            bundle_name: Some("dags-folder".into()),
            bundle_version: Some("v1".into()),
            relative_fileloc: Some("canary.py".into()),
            fileloc: Some("/opt/airflow/dags/canary.py".into()),
            description: None,
            timetable_summary: Some("0 0 * * *".into()),
            timetable_description: Some("At 00:00".into()),
            timetable_partitioned: false,
            timetable_periodic: true,
            tags: vec![airflow_dags::dag_list::DagTag {
                name: "tag-a".into(),
                dag_id: "canary".into(),
                dag_display_name: "Canary".into(),
            }],
            max_active_tasks: 16,
            max_active_runs: Some(16),
            max_consecutive_failed_dag_runs: 0,
            has_task_concurrency_limits: false,
            has_import_errors: false,
            next_dagrun_logical_date: None,
            next_dagrun_data_interval_start: None,
            next_dagrun_data_interval_end: None,
            next_dagrun_run_after: None,
            allowed_run_types: Some(serde_json::json!(["scheduled", "manual"])),
            owners: vec!["airflow".into()],
            is_backfillable: true,
            file_token: "token".into(),
        }
    }

    #[test]
    fn timetable_query_validates_pagination() {
        assert_eq!(
            parse_timetable_query("limit=1000&offset=2&timetable_type_prefix_pattern=a%7Cb")
                .unwrap(),
            (100, 2, Some("a|b".into()))
        );
        assert!(parse_timetable_query("limit=-1").is_err());
        assert!(parse_timetable_query("teams=x").is_err());
        assert!(parse_timetable_query("utm=x").is_ok());
    }

    #[test]
    fn posix_parent_matches_pure_posix_path() {
        assert_eq!(posix_parent("a/b/c.py"), Some("a/b".into()));
        assert_eq!(posix_parent("c.py"), Some("".into()));
        assert_eq!(posix_parent("a//b.py"), Some("a".into()));
        assert_eq!(posix_parent("./a/b.py"), Some("a".into()));
        assert_eq!(posix_parent("a/b/../c.py"), Some("a/b/..".into()));
    }

    #[test]
    fn assembled_response_is_the_golden_ui_body() {
        let latest = vec![DagRunLight {
            id: 7,
            dag_id: "canary".into(),
            run_id: "scheduled__2026-01-01".into(),
            logical_date: Some("2026-01-01T00:00:00Z".into()),
            run_after: "2026-01-01T00:00:00Z".into(),
            start_date: Some("2026-01-01T00:00:01Z".into()),
            end_date: Some("2026-01-01T00:00:03.500000Z".into()),
            state: "success".into(),
            duration: Some(2.5),
        }];
        let favorites: HashSet<String> = ["canary".to_string()].into_iter().collect();
        let collection = assemble(
            vec![fixture_dag()],
            1,
            &favorites,
            &HashSet::new(),
            latest,
            HashMap::new(),
            &HashMap::new(),
            None,
        );
        assert_eq!(
            serde_json::to_string(&collection).unwrap(),
            r#"{"total_entries":1,"dags":[{"dag_id":"canary","dag_display_name":"Canary","is_paused":false,"scheduling_state":"active","is_stale":false,"last_parsed_time":"2026-01-01T00:00:00Z","last_parse_duration":0.5,"bundle_name":"dags-folder","bundle_version":"v1","relative_fileloc":"canary.py","fileloc":"/opt/airflow/dags/canary.py","timetable_summary":"0 0 * * *","timetable_description":"At 00:00","timetable_partitioned":false,"timetable_periodic":true,"tags":[{"name":"tag-a","dag_id":"canary","dag_display_name":"Canary"}],"max_active_tasks":16,"max_active_runs":16,"max_consecutive_failed_dag_runs":0,"has_task_concurrency_limits":false,"has_import_errors":false,"allowed_run_types":["scheduled","manual"],"owners":["airflow"],"latest_dag_runs":[{"id":7,"dag_id":"canary","run_id":"scheduled__2026-01-01","logical_date":"2026-01-01T00:00:00Z","run_after":"2026-01-01T00:00:00Z","start_date":"2026-01-01T00:00:01Z","end_date":"2026-01-01T00:00:03.500000Z","state":"success","duration":2.5}],"has_unfinished_runs":false,"pending_actions":[],"is_favorite":true,"is_backfillable":true,"file_token":"token"}]}"#
        );
    }
}
