//! `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails`, the per-task-instance detail and
//! its try history.
//!
//! Sources: `core_api/routes/public/hitl.py:296-372` (single and try: `working_set` for the first,
//! all attempts for the second, the two 404s), `:373-470` (collection: filters, `SortParam`'s
//! allow-list and primary-key tiebreaker, `total_entries`) and
//! `core_api/datamodels/hitl.py:80-136` (field order, `params` wrapping, `response_received`).
//!
//! Filters keep the reference's semantics: a search term is a case-insensitive substring where
//! `|` means OR and `~` means match-all; a prefix pattern is a case-sensitive range scan; repeated
//! `state`/`responded_by_*` values are `ANY_EQUAL`. Explicit `region_id`/`region_index` coordinates
//! address one row. Region resolution is the known gap: without them a `map_index` addresses a row
//! by `region_index` (sentinel-only for `-1`) instead of resolving a dynamic region. `teams`
//! filters through the Dag's bundle association and `team_name` follows `core.multi_team`.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_list::{
    Bind, Clause, bind_all, bind_all_scalar, clause as new_clause, isoformat_z, render,
};
use crate::query::{self, QueryParamError};
use crate::task_instance_history::TaskInstanceHistory;
use crate::task_instances::TaskInstance;

/// `SortParam(allowed_attrs=[...])` plus the `to_replace` keys (`hitl.py:413-428`).
const ORDER_FIELDS: [&str; 13] = [
    "ti_id",
    "subject",
    "responded_at",
    "created_at",
    "responded_by_user_id",
    "responded_by_user_name",
    "dag_id",
    "run_id",
    "task_display_name",
    "run_after",
    "rendered_map_index",
    "task_instance_operator",
    "task_instance_state",
];

pub(crate) const STATE_VALUES: [&str; 13] = [
    "removed",
    "scheduled",
    "queued",
    "running",
    "success",
    "restarting",
    "failed",
    "up_for_retry",
    "up_for_reschedule",
    "upstream_failed",
    "skipped",
    "deferred",
    "awaiting_input",
];

/// `public_map_index_expression` (`models/task_coordinates.py:106-112`).
pub(crate) const PUBLIC_MAP_INDEX: &str = "(case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
     or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
     then ti.region_index else -1 end)";

/// `TaskInstance.rendered_map_index`'s expression (`models/taskinstance.py:1445-1453`).
pub(crate) const RENDERED_MAP_INDEX: &str = "(case when ti.rendered_map_index is not null \
     then ti.rendered_map_index \
     when (case when ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
          or exists (select 1 from dynamic_region r where r.id = ti.region_id and r.node_id = ti.task_id) \
          then ti.region_index else -1 end) >= 0 \
     then ti.region_index::text else null end)";

#[derive(Debug, Serialize)]
pub struct HitlUser {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Serialize)]
pub struct BaseDetail {
    pub options: Value,
    pub subject: String,
    pub body: Option<String>,
    pub defaults: Option<Value>,
    pub multiple: bool,
    pub params: Value,
    pub assigned_users: Vec<HitlUser>,
    pub created_at: Option<String>,
    pub responded_by_user: Option<HitlUser>,
    pub responded_at: Option<String>,
    pub chosen_options: Option<Value>,
    pub params_input: Value,
    pub response_received: bool,
}

#[derive(Debug, Serialize)]
pub struct Detail<T> {
    #[serde(flatten)]
    pub base: BaseDetail,
    pub task_instance: T,
}

#[derive(Debug, Serialize)]
pub struct Collection<T> {
    pub hitl_details: Vec<Detail<T>>,
    pub total_entries: i64,
}

impl<T: Serialize> Collection<T> {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("HitlDetailCollection always serialises")
    }
}

impl<T: Serialize> Detail<T> {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("HitlDetail always serialises")
    }
}

/// The two 404s of `_get_task_instance_with_hitl_detail` (`hitl.py:120-159`).
pub enum Lookup<T> {
    Found(T),
    NoTaskInstance,
    NoDetail(String),
}

#[derive(Debug)]
pub struct ParamError {
    status: u16,
    body: String,
}

impl ParamError {
    pub fn status(&self) -> u16 {
        self.status
    }

    pub fn body(&self) -> String {
        self.body.clone()
    }

    fn validation(errors: &[QueryParamError]) -> Self {
        ParamError {
            status: 422,
            body: query::invalid_body(errors),
        }
    }

    fn disallowed(name: &str) -> Self {
        ParamError {
            status: 400,
            body: json!({
                "detail": format!(
                    "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                )
            })
            .to_string(),
        }
    }

    fn state() -> Self {
        ParamError {
            status: 422,
            body: json!({
                "detail": format!(
                    "Invalid value for state. Valid values are {}",
                    STATE_VALUES.join(", ")
                )
            })
            .to_string(),
        }
    }

    fn region() -> Self {
        ParamError {
            status: 400,
            body: json!({ "detail": "region_index requires region_id" }).to_string(),
        }
    }
}

/// The row a single-detail route addresses; no `region_id` means any region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Address {
    region_id: Option<Uuid>,
    region_index: i32,
}

impl Address {
    /// The region and the index inside it.
    pub fn parts(self) -> (Option<Uuid>, i32) {
        (self.region_id, self.region_index)
    }
}

/// `resolve_task_scope` (`services/public/task_coordinates.py:104-166`) for the path's `map_index`
/// and the query's region pair. Unlike the collection, `region_index` has no lower bound here.
pub fn address(map_index: i32, query: &str) -> Result<Address, ParamError> {
    let pairs = query::pairs(query);
    let mut errors = Vec::new();
    let region_id = match query::last(&pairs, "region_id") {
        Some(value) => match uuid_value("region_id", value) {
            Ok(id) => Some(id),
            Err(error) => {
                errors.push(error);
                None
            }
        },
        None => None,
    };
    let region_index = match query::last(&pairs, "region_index") {
        Some(value) => match int_value("region_index", value) {
            Ok(index) => Some(index),
            Err(error) => {
                errors.push(error);
                None
            }
        },
        None => None,
    };
    if !errors.is_empty() {
        return Err(ParamError::validation(&errors));
    }
    match (region_id, region_index) {
        (None, Some(_)) => Err(ParamError::region()),
        (Some(_), Some(index)) if map_index != -1 && map_index != index => Err(ParamError {
            status: 400,
            body: json!({ "detail": "map_index conflicts with region_index" }).to_string(),
        }),
        (Some(_), index) => Ok(Address {
            region_id,
            region_index: index.unwrap_or(map_index),
        }),
        (None, None) => Ok(Address {
            region_id: (map_index == -1).then(Uuid::nil),
            region_index: map_index,
        }),
    }
}

#[derive(Debug)]
pub struct ListParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(String, bool)>,
    filters: Vec<Clause>,
}

impl Default for ListParams {
    fn default() -> Self {
        Self {
            limit: 50,
            offset: 0,
            order: vec![("ti_id".to_string(), false)],
            filters: Vec::new(),
        }
    }
}

fn push(filters: &mut Vec<Clause>, sql: impl Into<String>, binds: Vec<Bind>) {
    filters.push(new_clause(sql, binds));
}

/// Python's `str.isalnum()` on one char (letters and digits, no underscore).
fn alnum(c: char) -> bool {
    c.is_alphanumeric()
}

fn strip_trailing_non_alnum(term: &str) -> &str {
    term.trim_end_matches(|c: char| !alnum(c))
}

/// `_PrefixPatternParam._prefix_range_upper` (`common/parameters/search.py:50-70`).
fn prefix_upper(term: &str) -> Option<String> {
    let mut term = term;
    loop {
        let stripped = strip_trailing_non_alnum(term);
        let mut chars = stripped.chars();
        let last = chars.next_back()?;
        let bumped = char::from_u32(u32::from(last) + 1)?;
        if alnum(bumped) {
            return Some(format!("{}{bumped}", chars.as_str()));
        }
        term = chars.as_str();
    }
}

/// One prefix term: `column >= lower and column < upper and substr(column, 1, len) = lower`.
fn prefix_clause(column: &str, term: &str) -> Clause {
    let lower = strip_trailing_non_alnum(term);
    if lower.is_empty() {
        return Clause {
            sql: format!("{column} is not null"),
            binds: Vec::new(),
        };
    }
    let mut binds = vec![Bind::Text(lower.to_string())];
    let mut sql = format!("{column} >= ?");
    if let Some(upper) = prefix_upper(term) {
        sql.push_str(&format!(" and {column} < ?"));
        binds.push(Bind::Text(upper));
    }
    sql.push_str(&format!(" and substr({column}, 1, ?) = ?"));
    binds.push(Bind::Int(lower.chars().count() as i32));
    binds.push(Bind::Text(lower.to_string()));
    Clause { sql, binds }
}

/// `_PrefixSearchParam.to_orm` (`search.py:106-140`): `|` is OR, a bare `~` matches every non-null.
fn prefix_search(column: &str, value: &str) -> Clause {
    let value = if value == "~" { "" } else { value };
    if value.contains('|') {
        let terms: Vec<&str> = value
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            let mut sql = Vec::with_capacity(terms.len());
            let mut binds = Vec::new();
            for term in terms {
                let clause = prefix_clause(column, term);
                sql.push(clause.sql);
                binds.extend(clause.binds);
            }
            return Clause {
                sql: format!("({})", sql.join(" or ")),
                binds,
            };
        }
    }
    prefix_clause(column, value)
}

/// `_SearchParam.to_orm` (`search.py:59-104`): `ILIKE '%term%'`, `|` is OR, `~` matches all.
fn search(column: &str, value: &str) -> Clause {
    let value = if value == "~" { "%" } else { value };
    if value.contains('|') {
        let terms: Vec<&str> = value
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            let mut clauses = Vec::with_capacity(terms.len());
            let mut binds = Vec::with_capacity(terms.len());
            for term in terms {
                clauses.push(format!("{column} ilike ?"));
                binds.push(Bind::Text(format!("%{term}%")));
            }
            return Clause {
                sql: format!("({})", clauses.join(" or ")),
                binds,
            };
        }
    }
    Clause {
        sql: format!("{column} ilike ?"),
        binds: vec![Bind::Text(format!("%{value}%"))],
    }
}

fn bool_value(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" | "y" | "t" => Some(true),
        "false" | "0" | "off" | "no" | "n" | "f" => Some(false),
        _ => None,
    }
}

pub fn int_value(name: &'static str, value: &str) -> Result<i32, QueryParamError> {
    value
        .parse::<i32>()
        .map_err(|_| query::int_parsing(name, value))
}

/// `pydantic_core`'s UUID parser, message for message (`urn:uuid:` and `{...}` accepted).
pub fn uuid_value(name: &'static str, value: &str) -> Result<Uuid, QueryParamError> {
    crate::dag_list::parse_uuid(value).map_err(|error| {
        QueryParamError::new(
            name,
            value,
            format!("Input should be a valid UUID, {error}"),
            "uuid_parsing",
        )
        .with_ctx(json!({ "error": error }))
    })
}

fn non_negative(name: &'static str, value: &str) -> Result<i64, QueryParamError> {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    match value.strip_prefix('-') {
        Some(rest) if digits(rest) => Err(query::greater_than_equal(name, value, 0)),
        Some(_) => Err(query::int_parsing(name, value)),
        None if digits(value) => Ok(value
            .parse::<i128>()
            .unwrap_or(i128::MAX)
            .min(i64::MAX as i128) as i64),
        None => Err(query::int_parsing(name, value)),
    }
}

pub fn parse_params(query: &str) -> Result<ListParams, ParamError> {
    let pairs = query::pairs(query);
    let mut params = ListParams {
        order: Vec::new(),
        ..ListParams::default()
    };
    let mut states: Vec<String> = Vec::new();
    let mut responded_ids: Vec<String> = Vec::new();
    let mut responded_names: Vec<String> = Vec::new();
    let mut teams: Vec<String> = Vec::new();
    // `state`'s transform raises inside its dependency, before pydantic reports query errors.
    for (key, value) in &pairs {
        if key == "state" {
            if !STATE_VALUES.contains(&value.as_str())
                && !matches!(value.as_str(), "none" | "no_status")
            {
                return Err(ParamError::state());
            }
            states.push(value.clone());
        }
        if key == "responded_by_user_id" {
            responded_ids.push(value.clone());
        }
        if key == "responded_by_user_name" {
            responded_names.push(value.clone());
        }
        if key == "teams" {
            teams.push(value.clone());
        }
    }
    let last = |name: &str| query::last(&pairs, name);
    let mut errors = Vec::new();

    if let Some(value) = last("limit") {
        match non_negative("limit", value) {
            Ok(parsed) => params.limit = parsed.min(100),
            Err(error) => errors.push(error),
        }
    }
    if let Some(value) = last("offset") {
        match non_negative("offset", value) {
            Ok(parsed) => params.offset = parsed,
            Err(error) => errors.push(error),
        }
    }
    let order_values: Vec<String> = pairs
        .iter()
        .filter(|(key, _)| key == "order_by")
        .map(|(_, value)| value.clone())
        .collect();
    params.order = if order_values.is_empty() {
        vec![("ti_id".to_string(), false)]
    } else {
        order_values
            .iter()
            .map(|value| {
                (
                    value.strip_prefix('-').unwrap_or(value).to_string(),
                    value.starts_with('-'),
                )
            })
            .collect()
    };

    let map_index = match last("map_index") {
        Some(value) => match int_value("map_index", value) {
            Ok(index) => Some(index),
            Err(error) => {
                errors.push(error);
                None
            }
        },
        None => None,
    };
    let response_received = match last("response_received") {
        Some(value) => match bool_value(value) {
            Some(received) => Some(received),
            None => {
                errors.push(query::bool_parsing("response_received", value));
                None
            }
        },
        None => None,
    };
    let mut created_bounds: Vec<(&'static str, DateTime<Utc>)> = Vec::new();
    for (key, comparison) in [
        ("created_at_gte", ">="),
        ("created_at_gt", ">"),
        ("created_at_lte", "<="),
        ("created_at_lt", "<"),
    ] {
        if let Some(value) = last(key) {
            match crate::dag_list::parse_datetime(value) {
                Some(parsed) => created_bounds.push((comparison, parsed)),
                None => errors.push(query::datetime_from_date_parsing(key, value)),
            }
        }
    }
    let region_id = match last("region_id") {
        Some(value) => match uuid_value("region_id", value) {
            Ok(id) => Some(id),
            Err(error) => {
                errors.push(error);
                None
            }
        },
        None => None,
    };
    let region_index = match last("region_index") {
        Some(value) => match int_value("region_index", value) {
            Ok(index) if index >= -1 => Some(index),
            Ok(_) => {
                errors.push(query::greater_than_equal("region_index", value, -1));
                None
            }
            Err(error) => {
                errors.push(error);
                None
            }
        },
        None => None,
    };
    if !errors.is_empty() {
        return Err(ParamError::validation(&errors));
    }
    if region_index.is_some() && region_id.is_none() {
        return Err(ParamError::region());
    }

    if let Some(value) = last("dag_id_pattern") {
        let clause = search("ti.dag_id", value);
        push(&mut params.filters, clause.sql, clause.binds);
    }
    if let Some(value) = last("dag_id_prefix_pattern") {
        let clause = prefix_search("ti.dag_id", value);
        push(&mut params.filters, clause.sql, clause.binds);
    }
    if let Some(value) = last("task_id").filter(|value| !value.is_empty()) {
        push(
            &mut params.filters,
            "ti.task_id = ?".to_string(),
            vec![Bind::Text(value.to_string())],
        );
    }
    if let Some(value) = last("task_id_pattern") {
        let clause = search("ti.task_id", value);
        push(&mut params.filters, clause.sql, clause.binds);
    }
    if let Some(value) = last("task_id_prefix_pattern") {
        let clause = prefix_search("ti.task_id", value);
        push(&mut params.filters, clause.sql, clause.binds);
    }
    if !states.is_empty() {
        let null = states
            .iter()
            .any(|state| matches!(state.as_str(), "none" | "no_status"));
        let values: Vec<String> = states
            .iter()
            .filter(|state| !matches!(state.as_str(), "none" | "no_status"))
            .cloned()
            .collect();
        let sql = match (null, values.is_empty()) {
            (true, true) => "ti.state is null".to_string(),
            (true, false) => "(ti.state is null or ti.state = any(?))".to_string(),
            (false, _) => "ti.state = any(?)".to_string(),
        };
        let binds = if values.is_empty() {
            Vec::new()
        } else {
            vec![Bind::Texts(values)]
        };
        push(&mut params.filters, sql, binds);
    }
    if let Some(index) = map_index {
        push(
            &mut params.filters,
            format!("{PUBLIC_MAP_INDEX} = ?"),
            vec![Bind::Int(index)],
        );
    }
    if let Some(received) = response_received {
        let sql = if received {
            "h.responded_at is not null"
        } else {
            "h.responded_at is null"
        };
        push(&mut params.filters, sql.to_string(), Vec::new());
    }
    if !responded_ids.is_empty() {
        push(
            &mut params.filters,
            "json_extract_path_text(h.responded_by, 'id') = any(?)".to_string(),
            vec![Bind::Texts(responded_ids)],
        );
    }
    if !responded_names.is_empty() {
        push(
            &mut params.filters,
            "json_extract_path_text(h.responded_by, 'name') = any(?)".to_string(),
            vec![Bind::Texts(responded_names)],
        );
    }
    if let Some(value) = last("subject_search") {
        let clause = search("h.subject", value);
        push(&mut params.filters, clause.sql, clause.binds);
    }
    if let Some(value) = last("body_search") {
        let clause = search("h.body", value);
        push(&mut params.filters, clause.sql, clause.binds);
    }
    for (comparison, parsed) in created_bounds {
        push(
            &mut params.filters,
            format!("h.created_at {comparison} ?"),
            vec![Bind::Timestamp(parsed)],
        );
    }
    if let Some(id) = region_id {
        push(
            &mut params.filters,
            "ti.region_id = ?::uuid".to_string(),
            vec![Bind::Text(id.to_string())],
        );
    }
    if let Some(index) = region_index {
        push(
            &mut params.filters,
            "ti.region_index = ?".to_string(),
            vec![Bind::Int(index)],
        );
    }
    if !teams.is_empty() {
        push(
            &mut params.filters,
            "ti.dag_id in (select d.dag_id from dag d \
             join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
             where bt.team_name = any(?))"
                .to_string(),
            vec![Bind::Texts(teams)],
        );
    }

    if params.order.len() > 10 {
        let provided = params
            .order
            .iter()
            .map(|(name, descending)| {
                if *descending {
                    format!("'-{name}'")
                } else {
                    format!("'{name}'")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Err(ParamError {
            status: 400,
            body: json!({
                "detail": format!(
                    "Ordering with more than 10 parameters is not allowed. Provided: [{provided}]"
                )
            })
            .to_string(),
        });
    }
    for (name, _) in &params.order {
        if !ORDER_FIELDS.contains(&name.as_str()) {
            return Err(ParamError::disallowed(name));
        }
    }
    Ok(params)
}

fn order_column(name: &str) -> &'static str {
    match name {
        "ti_id" => "h.ti_id",
        "subject" => "h.subject",
        "responded_at" => "h.responded_at",
        "created_at" => "h.created_at",
        "responded_by_user_id" => "json_extract_path_text(h.responded_by, 'id')",
        "responded_by_user_name" => "json_extract_path_text(h.responded_by, 'name')",
        "dag_id" => "ti.dag_id",
        "run_id" => "ti.run_id",
        "task_display_name" => "ti.task_display_name",
        "run_after" => "dr.run_after",
        "rendered_map_index" => RENDERED_MAP_INDEX,
        "task_instance_operator" => "ti.operator",
        "task_instance_state" => "ti.state",
        _ => "h.ti_id",
    }
}

fn order_clause(params: &ListParams) -> String {
    let mut clauses: Vec<String> = params
        .order
        .iter()
        .map(|(name, descending)| {
            format!(
                "{} {}",
                order_column(name),
                if *descending { "desc" } else { "asc" }
            )
        })
        .collect();
    if !params.order.iter().any(|(name, _)| name == "ti_id") {
        let descending = params
            .order
            .first()
            .is_some_and(|(_, descending)| *descending);
        clauses.push(format!(
            "h.ti_id {}",
            if descending { "desc" } else { "asc" }
        ));
    }
    clauses.join(", ")
}

const FROM: &str = " from hitl_detail h \
     join task_instance ti on ti.id = h.ti_id \
     join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id";

fn where_clause(
    dag_id: &str,
    run_id: &str,
    params: &ListParams,
    readable_dags: Option<&HashSet<String>>,
) -> (String, Vec<Bind>) {
    let mut filters: Vec<Clause> = Vec::new();
    if let Some(ids) = readable_dags {
        push(
            &mut filters,
            "ti.dag_id = any(?)".to_string(),
            vec![Bind::Texts(ids.iter().cloned().collect())],
        );
    }
    if dag_id != "~" {
        push(
            &mut filters,
            "ti.dag_id = ?".to_string(),
            vec![Bind::Text(dag_id.to_string())],
        );
    }
    if run_id != "~" {
        push(
            &mut filters,
            "ti.run_id = ?".to_string(),
            vec![Bind::Text(run_id.to_string())],
        );
    }
    for clause in &params.filters {
        filters.push(Clause {
            sql: clause.sql.clone(),
            binds: clause.binds.clone(),
        });
    }
    push(&mut filters, "ti.working_set".to_string(), Vec::new());
    render(filters)
}

async fn hitl_row(
    pool: &PgPool,
    ti_id: &str,
) -> Result<Option<sqlx::postgres::PgRow>, sqlx::Error> {
    sqlx::query(
        r#"
        select options, subject, body, defaults, multiple, params, assignees, created_at,
               responded_at, responded_by, chosen_options, params_input
          from hitl_detail where ti_id = $1::uuid
        "#,
    )
    .bind(ti_id)
    .fetch_optional(pool)
    .await
}

fn users(raw: Option<Value>) -> Vec<HitlUser> {
    raw.and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .map(|user| HitlUser {
            id: user
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            name: user
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        })
        .collect()
}

/// `BaseHITLDetail.get_params` (`datamodels/hitl.py:106-126`): a bare value becomes
/// `{value, description, schema}`, an already shaped one is kept.
fn params(raw: Value) -> Value {
    let Value::Object(map) = raw else {
        return raw;
    };
    let shaped = map
        .into_iter()
        .map(|(key, value)| {
            let is_param = value.as_object().is_some_and(|object| {
                ["description", "schema", "value"]
                    .iter()
                    .all(|field| object.contains_key(*field))
            });
            if is_param {
                (key, value)
            } else {
                (
                    key,
                    json!({ "value": value, "description": null, "schema": {} }),
                )
            }
        })
        .collect();
    Value::Object(shaped)
}

fn base_from(row: &sqlx::postgres::PgRow) -> Result<BaseDetail, sqlx::Error> {
    let responded_at: Option<DateTime<Utc>> = row.try_get("responded_at")?;
    let responded_by: Option<Value> = row.try_get("responded_by")?;
    let responded_by_user = responded_by.and_then(|user| {
        Some(HitlUser {
            id: user.get("id")?.as_str()?.to_string(),
            name: user.get("name")?.as_str()?.to_string(),
        })
    });
    Ok(BaseDetail {
        options: row.try_get::<Value, _>("options")?,
        subject: row.try_get("subject")?,
        body: row.try_get("body")?,
        defaults: row.try_get("defaults")?,
        multiple: row.try_get::<Option<bool>, _>("multiple")?.unwrap_or(false),
        params: params(row.try_get("params")?),
        assigned_users: users(row.try_get("assignees")?),
        created_at: isoformat_z(row.try_get("created_at")?),
        responded_by_user,
        responded_at: isoformat_z(responded_at),
        chosen_options: row.try_get("chosen_options")?,
        params_input: row.try_get("params_input")?,
        response_received: responded_at.is_some(),
    })
}

async fn load_detail(
    pool: &PgPool,
    ti_id: &str,
) -> Result<Option<Detail<TaskInstance>>, sqlx::Error> {
    let Some(row) = hitl_row(pool, ti_id).await? else {
        return Ok(None);
    };
    let Some(task_instance) = crate::task_instances::by_id(pool, ti_id).await? else {
        return Ok(None);
    };
    Ok(Some(Detail {
        base: base_from(&row)?,
        task_instance,
    }))
}

async fn load_history(
    pool: &PgPool,
    ti_id: &str,
) -> Result<Option<Detail<TaskInstanceHistory>>, sqlx::Error> {
    let Some(row) = hitl_row(pool, ti_id).await? else {
        return Ok(None);
    };
    let Some(task_instance) = crate::task_instance_history::by_id(pool, ti_id).await? else {
        return Ok(None);
    };
    Ok(Some(Detail {
        base: base_from(&row)?,
        task_instance,
    }))
}

/// The TI of a detail; `try_number` switches the query to all attempts (`hitl.py:120-140`).
async fn task_instance_id(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    address: Address,
    try_number: Option<i32>,
) -> Result<Option<String>, sqlx::Error> {
    let mut sql = String::from(
        "select ti.id::text from task_instance ti \
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.region_index = $4 \
         and ($5::uuid is null or ti.region_id = $5::uuid)",
    );
    if try_number.is_some() {
        sql.push_str(" and ti.try_number = $6");
    } else {
        sql.push_str(" and ti.working_set");
    }
    sql.push_str(" order by ti.id limit 1");
    let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(address.region_index)
        .bind(address.region_id.map(|id| id.to_string()));
    if let Some(try_number) = try_number {
        query = query.bind(try_number);
    }
    query.fetch_optional(pool).await
}

pub async fn detail(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    address: Address,
) -> Result<Lookup<Detail<TaskInstance>>, sqlx::Error> {
    let Some(ti_id) = task_instance_id(pool, dag_id, run_id, task_id, address, None).await? else {
        return Ok(Lookup::NoTaskInstance);
    };
    match load_detail(pool, &ti_id).await? {
        Some(detail) => Ok(Lookup::Found(detail)),
        None => Ok(Lookup::NoDetail(ti_id)),
    }
}

pub async fn detail_try(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    address: Address,
    try_number: i32,
) -> Result<Lookup<Detail<TaskInstanceHistory>>, sqlx::Error> {
    let Some(ti_id) =
        task_instance_id(pool, dag_id, run_id, task_id, address, Some(try_number)).await?
    else {
        return Ok(Lookup::NoTaskInstance);
    };
    match load_history(pool, &ti_id).await? {
        Some(detail) => Ok(Lookup::Found(detail)),
        None => Ok(Lookup::NoDetail(ti_id)),
    }
}

/// `readable_dags` narrows the rows and the total; `None` is the global `DAGs` read.
pub async fn details(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    params: &ListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Collection<TaskInstance>, sqlx::Error> {
    let (where_sql, binds) = where_clause(dag_id, run_id, params, readable_dags);
    let count_sql = format!("select count(*){FROM}{where_sql}");
    let count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql));
    let total_entries = bind_all_scalar(count, &binds).fetch_one(pool).await?;

    let order = order_clause(params);
    let page_sql = format!(
        "select h.ti_id::text as ti_id{FROM}{where_sql} order by {order} limit {} offset {}",
        params.limit, params.offset
    );
    let page = sqlx::query(sqlx::AssertSqlSafe(page_sql));
    let rows = bind_all(page, &binds).fetch_all(pool).await?;
    let mut hitl_details = Vec::with_capacity(rows.len());
    for row in &rows {
        let ti_id: String = row.try_get("ti_id")?;
        if let Some(detail) = load_detail(pool, &ti_id).await? {
            hitl_details.push(detail);
        }
    }
    Ok(Collection {
        hitl_details,
        total_entries,
    })
}

pub async fn hitl_details(
    dag_id: &str,
    run_id: &str,
    params: &ListParams,
) -> Result<Collection<TaskInstance>, String> {
    hitl_details_scoped(dag_id, run_id, params, None).await
}

pub async fn hitl_details_scoped(
    dag_id: &str,
    run_id: &str,
    params: &ListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Collection<TaskInstance>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    details(pool, dag_id, run_id, params, readable_dags)
        .await
        .map_err(|err| err.to_string())
}

pub async fn one(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    address: Address,
) -> Result<Lookup<Detail<TaskInstance>>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    detail(pool, dag_id, run_id, task_id, address)
        .await
        .map_err(|err| err.to_string())
}

pub async fn one_try(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    address: Address,
    try_number: i32,
) -> Result<Lookup<Detail<TaskInstanceHistory>>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    detail_try(pool, dag_id, run_id, task_id, address, try_number)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_upper_bumps_or_drops() {
        assert_eq!(prefix_upper("abc"), Some("abd".to_string()));
        assert_eq!(prefix_upper("ab_"), Some("ac".to_string()));
        assert_eq!(prefix_upper("z"), None);
        assert_eq!(prefix_upper("_"), None);
    }

    #[test]
    fn a_pipe_search_is_an_or_of_substrings() {
        let clause = search("ti.dag_id", "a|b");
        assert!(clause.sql.starts_with('('));
        assert_eq!(clause.binds.len(), 2);
        assert!(matches!(&clause.binds[0], Bind::Text(term) if term == "%a%"));
    }

    #[test]
    fn a_bare_tilde_matches_everything_non_null() {
        let clause = prefix_search("ti.dag_id", "~");
        assert_eq!(clause.sql, "ti.dag_id is not null");
        assert!(clause.binds.is_empty());
        let clause = search("h.subject", "~");
        assert!(matches!(&clause.binds[0], Bind::Text(term) if term == "%%%"));
    }

    #[test]
    fn region_coordinates_address_one_row() {
        const REGION: &str = "11111111-1111-4111-8111-111111111111";
        let at = |region_id, region_index| Address {
            region_id,
            region_index,
        };
        let region = Some(Uuid::parse_str(REGION).unwrap());
        assert_eq!(address(-1, "").unwrap(), at(Some(Uuid::nil()), -1));
        assert_eq!(address(2, "").unwrap(), at(None, 2));
        let pair = format!("region_id={REGION}&region_index=3");
        assert_eq!(address(-1, &pair).unwrap(), at(region, 3));
        assert_eq!(address(3, &pair).unwrap(), at(region, 3));
        assert_eq!(
            address(2, &format!("region_id={REGION}")).unwrap(),
            at(region, 2)
        );
        // Only the collection bounds `region_index`.
        assert!(address(-1, &format!("region_id={REGION}&region_index=-2")).is_ok());
    }

    #[test]
    fn invalid_region_coordinates_keep_the_reference_status() {
        const REGION: &str = "11111111-1111-4111-8111-111111111111";
        let conflict = address(2, &format!("region_id={REGION}&region_index=3")).unwrap_err();
        assert_eq!(conflict.status(), 400);
        assert_eq!(
            conflict.body(),
            r#"{"detail":"map_index conflicts with region_index"}"#
        );
        let missing = address(2, "region_index=2").unwrap_err();
        assert_eq!(missing.status(), 400);
        assert_eq!(
            missing.body(),
            r#"{"detail":"region_index requires region_id"}"#
        );
        assert_eq!(address(2, "region_id=nope").unwrap_err().status(), 422);
        let text = format!("region_id={REGION}&region_index=x");
        assert_eq!(address(2, &text).unwrap_err().status(), 422);
        let below = format!("region_id={REGION}&region_index=-2");
        assert_eq!(parse_params(&below).unwrap_err().status(), 422);
    }

    #[test]
    fn invalid_query_parameters_are_all_listed_in_declaration_order() {
        let err = parse_params(
            "limit=-1&offset=x&map_index=y&response_received=maybe&created_at_gte=nope\
             &region_id=nope&region_index=x",
        )
        .expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: Value = serde_json::from_str(&err.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        let locs: Vec<&Value> = detail.iter().map(|error| &error["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &json!("limit"),
                &json!("offset"),
                &json!("map_index"),
                &json!("response_received"),
                &json!("created_at_gte"),
                &json!("region_id"),
                &json!("region_index"),
            ]
        );
        assert_eq!(detail[4]["ctx"]["error"], "input is too short");
        assert_eq!(detail[5]["type"], "uuid_parsing");
        assert_eq!(detail[6]["type"], "int_parsing");
    }

    #[test]
    fn state_transform_error_beats_validation_and_order_errors() {
        let err = parse_params("limit=-1&state=bogus&order_by=nope").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            format!(
                r#"{{"detail":"Invalid value for state. Valid values are {}"}}"#,
                STATE_VALUES.join(", ")
            )
        );
    }

    #[test]
    fn region_requires_id_precedes_disallowed_order() {
        let err = parse_params("order_by=nope&region_index=0").expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert!(err.body().contains("region_index requires region_id"));

        let err = parse_params("order_by=nope&region_index=x").expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: Value = serde_json::from_str(&err.body()).expect("valid JSON");
        assert_eq!(body["detail"][0]["loc"], json!(["query", "region_index"]));
    }

    #[test]
    fn address_lists_both_invalid_region_parameters() {
        let err = address(-1, "region_id=nope&region_index=x").expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: Value = serde_json::from_str(&err.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 2);
        assert_eq!(detail[0]["loc"], json!(["query", "region_id"]));
        assert_eq!(detail[0]["type"], "uuid_parsing");
        assert_eq!(detail[1]["loc"], json!(["query", "region_index"]));
        assert_eq!(detail[1]["type"], "int_parsing");

        let err = address(-1, "region_index=x").expect_err("invalid");
        assert_eq!(err.status(), 422);
    }

    #[test]
    fn params_are_wrapped_unless_already_shaped() {
        let wrapped = params(json!({
            "ticket": "TEST-1",
            "note": {"value": "x", "description": "why", "schema": {}},
        }));
        assert_eq!(
            wrapped["ticket"],
            json!({"value": "TEST-1", "description": null, "schema": {}})
        );
        assert_eq!(
            wrapped["note"],
            json!({"value": "x", "description": "why", "schema": {}})
        );
    }

    #[test]
    fn the_default_order_is_the_primary_key_without_a_tiebreaker() {
        let params = parse_params("").expect("valid");
        assert_eq!(params.order, vec![("ti_id".to_string(), false)]);
        assert_eq!(order_clause(&params), "h.ti_id asc");
    }

    #[test]
    fn a_disallowed_order_field_is_a_400_and_nine_fields_are_fine() {
        let err = parse_params("order_by=nope").unwrap_err();
        assert_eq!(err.status(), 400);
        assert!(parse_params("order_by=subject&order_by=-created_at").is_ok());
    }

    #[test]
    fn state_none_maps_to_the_null_state() {
        let params = parse_params("state=none").expect("valid");
        let (sql, binds) = render(params.filters);
        assert!(sql.contains("ti.state is null"));
        assert!(binds.is_empty());
        let params = parse_params("state=deferred&state=none").expect("valid");
        let (sql, _) = render(params.filters);
        assert!(sql.contains("ti.state is null or ti.state = any($1)"));
    }

    #[test]
    fn repeated_scalar_filters_take_the_last_value() {
        let params = parse_params("task_id=bash&task_id=consume").expect("valid");
        let (sql, binds) = render(params.filters);
        assert_eq!(sql, " where true and (ti.task_id = $1)");
        assert!(matches!(&binds[0], Bind::Text(value) if value == "consume"));
    }

    #[test]
    fn teams_filter_uses_the_bundle_association() {
        let params = parse_params("teams=team_a&teams=team_b").expect("valid");
        let (sql, binds) = render(params.filters);
        assert!(sql.contains("dag_bundle_team"));
        assert!(matches!(
            binds.as_slice(),
            [Bind::Texts(teams)] if teams == &["team_a".to_string(), "team_b".to_string()]
        ));
    }
}
