//! `GET /api/v2/dags`: the Dag list with pagination, ordering and tags.
//!
//! Sources: `core_api/routes/public/dags.py:98-160` (params and order allow-list),
//! `core_api/datamodels/dags.py:60-160` (field list, `file_token`, `is_backfillable`),
//! `models/dag.py:500-506` (`scheduling_state`).
//!
//! `file_token` is a `URLSafeSerializer` from itsdangerous: base64url of the compact JSON plus a
//! base64url HMAC-SHA1 whose key is `sha1(b"itsdangerous" + b"signer" + secret)`. Itsdangerous
//! compresses when dumping, but decompressing is optional, so an uncompressed token is accepted by
//! the original and needs no zlib here.

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use serde::Serialize;
use sha1::{Digest, Sha1};
use sqlx::postgres::Postgres;
use sqlx::{PgPool, Row};

use crate::api_error::ApiError;
pub(crate) use crate::query::percent_decode;
use crate::query::{self, QueryErrors, QueryParamError, last, pairs};

/// The Dag row projection shared by the public list and the `/ui/dags` BFF.
pub const DAG_SELECT: &str = r#"
        select dag_id, coalesce(dag_display_name, dag_id) as dag_display_name, is_paused, is_draining, is_stale, last_parsed_time,
               last_parse_duration, last_expired, bundle_name, bundle_version, relative_fileloc,
               fileloc, description, timetable_summary, timetable_description,
               timetable_partitioned, timetable_periodic, max_active_tasks, max_active_runs,
               max_consecutive_failed_dag_runs, has_task_concurrency_limits, has_import_errors,
               next_dagrun, next_dagrun_data_interval_start, next_dagrun_data_interval_end,
               next_dagrun_create_after, allowed_run_types, owners
        from dag
"#;

/// [`DAG_SELECT`] with every `dag` column qualified, for queries that join `dag_run`.
pub const DAG_SELECT_ALIASED: &str = r#"
        select d.dag_id, coalesce(d.dag_display_name, d.dag_id) as dag_display_name, d.is_paused, d.is_draining, d.is_stale, d.last_parsed_time,
               d.last_parse_duration, d.last_expired, d.bundle_name, d.bundle_version, d.relative_fileloc,
               d.fileloc, d.description, d.timetable_summary, d.timetable_description,
               d.timetable_partitioned, d.timetable_periodic, d.max_active_tasks, d.max_active_runs,
               d.max_consecutive_failed_dag_runs, d.has_task_concurrency_limits, d.has_import_errors,
               d.next_dagrun, d.next_dagrun_data_interval_start, d.next_dagrun_data_interval_end,
               d.next_dagrun_create_after, d.allowed_run_types, d.owners
        from dag d
"#;

const FILE_TOKEN_SALT: &[u8] = b"itsdangerous";
const ORDER_FIELDS: [&str; 3] = ["dag_id", "dag_display_name", "next_dagrun"];
/// `config_templates/config.yml` ships this placeholder and `airflow db init` replaces it with a
/// generated key; a value still holding it is an unset secret, not a signing key.
const SECRET_KEY_PLACEHOLDER: &str = "{SECRET_KEY}";

/// The configured secret, or `None` for empty and placeholder values: `get_mandatory_value`
/// (`api_fastapi/core_api/datamodels/dags.py:64`) never signs with the shipped placeholder.
pub(crate) fn configured_secret(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty() && *value != SECRET_KEY_PLACEHOLDER)
        .map(str::to_string)
}

/// The `[api] secret_key`; an unconfigured value is the route's own error, never an empty key.
pub fn signing_secret() -> Result<String, sqlx::Error> {
    configured_secret(airflow_config::get("api", "secret_key").as_deref())
        .ok_or_else(|| sqlx::Error::Protocol("the [api] secret_key is not configured".to_string()))
}

#[derive(Debug, Clone, Serialize)]
pub struct DagTag {
    pub name: String,
    pub dag_id: String,
    pub dag_display_name: String,
}

#[derive(Debug, Serialize)]
pub struct Dag {
    pub dag_id: String,
    pub dag_display_name: String,
    pub is_paused: bool,
    pub scheduling_state: String,
    pub is_stale: bool,
    pub last_parsed_time: Option<String>,
    pub last_parse_duration: Option<f64>,
    pub last_expired: Option<String>,
    pub bundle_name: Option<String>,
    pub bundle_version: Option<String>,
    pub relative_fileloc: Option<String>,
    pub fileloc: Option<String>,
    pub description: Option<String>,
    pub timetable_summary: Option<String>,
    pub timetable_description: Option<String>,
    pub timetable_partitioned: bool,
    pub timetable_periodic: bool,
    pub tags: Vec<DagTag>,
    pub max_active_tasks: i32,
    pub max_active_runs: Option<i32>,
    pub max_consecutive_failed_dag_runs: i32,
    pub has_task_concurrency_limits: bool,
    pub has_import_errors: bool,
    pub next_dagrun_logical_date: Option<String>,
    pub next_dagrun_data_interval_start: Option<String>,
    pub next_dagrun_data_interval_end: Option<String>,
    pub next_dagrun_run_after: Option<String>,
    pub allowed_run_types: Option<serde_json::Value>,
    pub owners: Vec<String>,
    pub is_backfillable: bool,
    pub file_token: String,
}

#[derive(Debug, Serialize)]
pub struct DagCollection {
    pub dags: Vec<Dag>,
    pub total_entries: i64,
}

impl Dag {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("Dag always serialises")
    }
}

impl DagCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagCollection always serialises")
    }
}

#[derive(Debug, PartialEq)]
pub enum ListError {
    /// 400: the ordering field is not in the allow-list.
    Disallowed(String),
    /// 400: more than 10 `order_by` terms.
    TooMany(Vec<String>),
    /// 422 in the pydantic shape (one plain query-field error).
    Invalid {
        field: String,
        input: String,
        message: String,
        kind: &'static str,
    },
    /// 422 in the pydantic shape: every invalid query parameter, in declaration order.
    InvalidMany(Vec<QueryParamError>),
    /// 422 with a route's own `detail` string, as the enum transforms answer it.
    Message(String),
    /// A query key this native route does not apply: the request must go to the reference
    /// api-server instead of being answered with the filter dropped.
    Unsupported(String),
}

impl ListError {
    pub fn body(&self) -> String {
        match self {
            ListError::Disallowed(name) => serde_json::json!({
                "detail": format!(
                    "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                ),
            })
            .to_string(),
            ListError::TooMany(values) => serde_json::json!({
                "detail": ordering_too_many_detail(values),
            })
            .to_string(),
            ListError::Invalid {
                field,
                input,
                message,
                kind,
            } => {
                let mut error = serde_json::json!({
                    "type": kind,
                    "loc": ["query", field],
                    "msg": message,
                    "input": input,
                });
                if *kind == "greater_than_equal" {
                    error["ctx"] = serde_json::json!({ "ge": 0 });
                }
                serde_json::json!({ "detail": [error] }).to_string()
            }
            ListError::InvalidMany(errors) => query::invalid_body(errors),
            ListError::Message(message) => {
                serde_json::json!({ "detail": message }).to_string()
            }
            ListError::Unsupported(key) => serde_json::json!({
                "detail": format!("the native list does not apply the query parameter '{key}'"),
            })
            .to_string(),
        }
    }

    pub fn status(&self) -> u16 {
        match self {
            ListError::Disallowed(_) | ListError::TooMany(_) | ListError::Unsupported(_) => 400,
            ListError::Invalid { .. } | ListError::InvalidMany(_) | ListError::Message(_) => 422,
        }
    }
}

/// `SortParam.MAX_SORT_PARAMS` (`common/parameters/sort.py:41`).
pub const MAX_ORDER_BY: usize = 10;

/// `SortParam._resolve` (`sort.py:68-72`): the Python list repr of the raw `order_by` values.
pub fn ordering_too_many_detail(values: &[String]) -> String {
    let items: Vec<serde_json::Value> = values
        .iter()
        .cloned()
        .map(serde_json::Value::String)
        .collect();
    format!(
        "Ordering with more than {MAX_ORDER_BY} parameters is not allowed. Provided: {}",
        crate::stringify::python_repr(&serde_json::Value::Array(items))
    )
}

/// One validation error keeps the legacy `Invalid` shape only when its body is byte-identical;
/// extra locations, other `ctx` values and multiple errors use `InvalidMany`.
pub fn validation_error(errors: Vec<QueryParamError>) -> ListError {
    if errors.len() == 1 {
        let error = &errors[0];
        let legacy = error.at_plain_field()
            && match error.kind {
                "greater_than_equal" => {
                    error.ctx.as_deref() == Some(&serde_json::json!({ "ge": 0 }))
                }
                _ => error.ctx.is_none(),
            };
        if legacy {
            let error = errors.into_iter().next().expect("one error");
            return ListError::Invalid {
                field: error.field().to_string(),
                input: error.input,
                message: error.message,
                kind: error.kind,
            };
        }
    }
    ListError::InvalidMany(errors)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(String, bool)>,
    /// Keyset page token (`cursor` query parameter); `Some("")` is the first cursor page and
    /// `None` keeps offset pagination.
    pub cursor: Option<String>,
    /// The route's own filter values as sent, one entry per occurrence; `parse_params_with` only
    /// accepts the keys the route names, so nothing here is dropped by the SQL builder.
    pub filters: Vec<(String, String)>,
}

impl Default for ListParams {
    fn default() -> Self {
        Self {
            limit: 50,
            offset: 0,
            order: Vec::new(),
            cursor: None,
            filters: Vec::new(),
        }
    }
}

/// Query parsing that matches FastAPI: `limit` is clamped to 100, negatives are 422, and
/// `order_by` accepts repeated values with a `-` for descending.
pub fn parse_params(query: &str) -> Result<ListParams, ListError> {
    parse_params_with(query, &ORDER_FIELDS, &[])
}

/// Same parsing with a route's own ordering and filter allow-lists. A key outside both lists is
/// not dropped: it is `Unsupported`, and the front door answers with the reference api-server.
pub fn parse_params_allowing(query: &str, order_fields: &[&str]) -> Result<ListParams, ListError> {
    parse_params_with(query, order_fields, &[])
}

pub(crate) struct ParsedParams {
    pub params: ListParams,
    pub validation: Vec<QueryParamError>,
    pub order_error: Option<String>,
    pub order_values: Vec<String>,
}

/// The order checks `_resolve` performs when `to_orm` runs: the term count first, then the
/// allow-list.
pub(crate) fn check_order(
    order_error: Option<String>,
    order_values: &[String],
) -> Result<(), ListError> {
    if order_values.len() > MAX_ORDER_BY {
        return Err(ListError::TooMany(order_values.to_vec()));
    }
    if let Some(name) = order_error {
        return Err(ListError::Disallowed(name));
    }
    Ok(())
}

pub(crate) fn parse_params_query(
    query: &str,
    order_fields: &[&str],
    filter_keys: &[&str],
) -> Result<ParsedParams, ListError> {
    parse_params_query_inner(query, order_fields, filter_keys, false)
}

/// Like [`parse_params_query`], but unknown query keys are ignored the way FastAPI ignores
/// parameters a route does not declare. Routes with a native `needs_reference` guard stay strict.
pub(crate) fn parse_params_query_lenient(
    query: &str,
    order_fields: &[&str],
    filter_keys: &[&str],
) -> Result<ParsedParams, ListError> {
    parse_params_query_inner(query, order_fields, filter_keys, true)
}

fn parse_params_query_inner(
    query: &str,
    order_fields: &[&str],
    filter_keys: &[&str],
    ignore_unknown: bool,
) -> Result<ParsedParams, ListError> {
    let pairs = pairs(query);
    let mut params = ListParams::default();
    let mut order_error = None;
    let mut order_values = Vec::new();
    for (raw_key, raw_value) in &pairs {
        match raw_key.as_str() {
            "limit" | "offset" => {}
            "order_by" => {
                order_values.push(raw_value.clone());
                let descending = raw_value.starts_with('-');
                let name = raw_value.trim_start_matches('-');
                if !order_fields.contains(&name) {
                    if order_error.is_none() {
                        order_error = Some(name.to_string());
                    }
                    continue;
                }
                params.order.push((name.to_string(), descending));
            }
            "cursor" if filter_keys.contains(&"cursor") => {
                params.cursor = Some(raw_value.clone());
            }
            key if filter_keys.contains(&key) => {
                params.filters.push((raw_key.clone(), raw_value.clone()));
            }
            key if ignore_unknown => {
                let _ = key;
            }
            key => return Err(ListError::Unsupported(key.to_string())),
        }
    }
    let mut errors = QueryErrors::new();
    if let Some(value) = last(&pairs, "limit") {
        match parse_non_negative("limit", value) {
            Ok(parsed) => params.limit = parsed.min(100) as i64,
            Err(error) => errors.push(error),
        }
    }
    if let Some(value) = last(&pairs, "offset") {
        match parse_non_negative("offset", value) {
            Ok(parsed) => params.offset = parsed.min(i64::MAX as i128) as i64,
            Err(error) => errors.push(error),
        }
    }
    Ok(ParsedParams {
        params,
        validation: errors.into_vec(),
        order_error,
        order_values,
    })
}

pub fn parse_params_with(
    query: &str,
    order_fields: &[&str],
    filter_keys: &[&str],
) -> Result<ListParams, ListError> {
    let parsed = parse_params_query(query, order_fields, filter_keys)?;
    if !parsed.validation.is_empty() {
        return Err(validation_error(parsed.validation));
    }
    check_order(parsed.order_error, &parsed.order_values)?;
    Ok(parsed.params)
}

/// The query keys each native list answer actually applies. A request naming anything else is not
/// answered natively: it goes back to the reference api-server, so no filter is silently dropped.
pub fn needs_reference(route: &str, query: &str) -> bool {
    let keys: &[&str] = match route {
        "GET /api/v2/dags/{dag_id}/dagVersions" => &["limit", "offset", "order_by"],
        // The XCom list applies `limit`, `offset`, `map_index`, `exclude_internal_keys` and the
        // team filter; ordering and other filters still defer to the reference.
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries" => {
            crate::xcoms::APPLIED_KEYS
        }
        _ => return false,
    };
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .any(|pair| {
            let key = percent_decode(pair.split_once('=').map_or(pair, |(key, _)| key));
            !keys.contains(&key.as_str())
        })
}

/// One SQL fragment with `?` placeholders and the values to bind, in order.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Clause {
    pub sql: String,
    pub binds: Vec<Bind>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Bind {
    Text(String),
    Texts(Vec<String>),
    Int(i32),
    Ints(Vec<i32>),
    Timestamp(DateTime<Utc>),
    Float(f64),
}

pub(crate) fn clause(sql: impl Into<String>, binds: Vec<Bind>) -> Clause {
    Clause {
        sql: sql.into(),
        binds,
    }
}

/// Maps the `SortParam` errors `to_orm` raises in a route body to the API error.
pub(crate) fn order_api_error(error: ListError) -> ApiError {
    match error {
        ListError::Disallowed(name) => ApiError::BadRequest(format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        )),
        ListError::TooMany(values) => ApiError::BadRequest(ordering_too_many_detail(&values)),
        other => ApiError::BadRequest(other.body()),
    }
}

/// Joins clauses with `and`, numbering each `?` from the running bind position.
pub(crate) fn render(filters: Vec<Clause>) -> (String, Vec<Bind>) {
    let mut sql = String::from(" where true");
    let mut binds = Vec::new();
    for clause in filters {
        sql.push_str(" and (");
        let mut piece = clause.sql;
        for bind in clause.binds {
            piece = piece.replacen('?', &format!("${}", binds.len() + 1), 1);
            binds.push(bind);
        }
        sql.push_str(&piece);
        sql.push(')');
    }
    (sql, binds)
}

pub(crate) fn bound<'q>(
    mut query: sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments>,
    bind: Bind,
) -> sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments> {
    match bind {
        Bind::Text(value) => {
            query = query.bind(value);
        }
        Bind::Texts(values) => {
            query = query.bind(values);
        }
        Bind::Int(value) => {
            query = query.bind(value);
        }
        Bind::Ints(values) => {
            query = query.bind(values);
        }
        Bind::Timestamp(value) => {
            query = query.bind(value);
        }
        Bind::Float(value) => {
            query = query.bind(value);
        }
    }
    query
}

pub(crate) fn bind_all<'q>(
    mut query: sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments>,
    binds: &[Bind],
) -> sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments> {
    for bind in binds {
        query = bound(query, bind.clone());
    }
    query
}

pub(crate) fn bind_all_scalar<'q>(
    mut query: sqlx::query::QueryScalar<'q, Postgres, i64, sqlx::postgres::PgArguments>,
    binds: &[Bind],
) -> sqlx::query::QueryScalar<'q, Postgres, i64, sqlx::postgres::PgArguments> {
    for bind in binds {
        query = match bind.clone() {
            Bind::Text(value) => query.bind(value),
            Bind::Texts(values) => query.bind(values),
            Bind::Int(value) => query.bind(value),
            Bind::Ints(values) => query.bind(values),
            Bind::Timestamp(value) => query.bind(value),
            Bind::Float(value) => query.bind(value),
        };
    }
    query
}

/// Python integers have no width: `limit=18446744073709551616` is parsed and clamped to 100, while
/// `limit=-9223372036854775808` is a valid integer that fails `ge=0`.
fn parse_non_negative(field: &'static str, value: &str) -> Result<i128, QueryParamError> {
    query::parse_non_negative(field, value).map(i128::from)
}

/// `AwareDatetime` parsing: RFC 3339, a bare date (midnight UTC) or a naive timestamp (UTC).
pub fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return date.and_hms_opt(0, 0, 0).map(|naive| naive.and_utc());
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            return Some(naive.and_utc());
        }
    }
    None
}

/// `pydantic_core`'s UUID parser, returning its error text (`urn:uuid:` and `{...}` accepted).
pub(crate) fn parse_uuid(value: &str) -> Result<uuid::Uuid, String> {
    let mut text = value;
    if let Some(rest) = text.strip_prefix("urn:uuid:") {
        text = rest;
    }
    if text.len() >= 2 && text.starts_with('{') && text.ends_with('}') {
        text = &text[1..text.len() - 1];
    }
    if let Some((index, character)) = text
        .char_indices()
        .find(|(_, character)| !(character.is_ascii_hexdigit() || *character == '-'))
    {
        return Err(format!("invalid character: found `{character}` at {index}"));
    }
    let groups: Vec<&str> = text.split('-').collect();
    if groups.len() == 1 {
        if text.len() != 32 {
            return Err(format!("invalid length: found {}", text.len()));
        }
    } else {
        if groups.len() != 5 {
            return Err(format!(
                "invalid group count: expected 5, found {}",
                groups.len()
            ));
        }
        for (index, (group, expected)) in groups.iter().zip([8, 4, 4, 4, 12]).enumerate() {
            if group.len() != expected {
                return Err(format!(
                    "invalid group length in group {index}: expected {expected}, found {}",
                    group.len()
                ));
            }
        }
    }
    uuid::Uuid::parse_str(text).map_err(|err| err.to_string())
}

/// The pydantic `UUID` query-param validation error.
pub(crate) fn uuid_value(name: &'static str, value: &str) -> Result<uuid::Uuid, QueryParamError> {
    parse_uuid(value).map_err(|error| {
        QueryParamError::new(
            name,
            value,
            format!("Input should be a valid UUID, {error}"),
            "uuid_parsing",
        )
        .with_ctx(serde_json::json!({ "error": error }))
    })
}

/// A pydantic integer query parameter with an optional lower bound (`ge`).
pub(crate) fn int_param(
    name: &'static str,
    value: &str,
    minimum: Option<i64>,
) -> Result<i64, QueryParamError> {
    let parsed = query::parse_integer(name, value)?;
    if let Some(minimum) = minimum
        && parsed < minimum
    {
        return Err(query::greater_than_equal(name, value, minimum));
    }
    Ok(parsed)
}

/// Pydantic validates a repeated `list[int]` item by item, with its occurrence index in `loc`.
pub(crate) fn int_list_values(
    filters: &[(String, String)],
    errors: &mut Vec<QueryParamError>,
    name: &'static str,
) -> Vec<i32> {
    let mut values = Vec::new();
    for (index, (_, raw)) in filters.iter().filter(|(key, _)| key == name).enumerate() {
        match query::parse_integer(name, raw) {
            Ok(value) => values.push(i32::try_from(value).unwrap_or(if value < 0 {
                i32::MIN
            } else {
                i32::MAX
            })),
            Err(error) => errors.push(error.at_index(index)),
        }
    }
    values
}

/// `datetime_range_filter_factory` + `NullableDatetimeRangeFilter` for one filter family.
pub(crate) fn push_datetime_ranges(
    filters: &[(String, String)],
    errors: &mut Vec<QueryParamError>,
    name: &str,
    column: &str,
    nullable: bool,
    end_date_column: Option<&str>,
    clauses: &mut Vec<Clause>,
) {
    for (suffix, comparison) in [("gte", ">="), ("gt", ">"), ("lte", "<="), ("lt", "<")] {
        let key = format!("{name}_{suffix}");
        let Some(raw) = query::last(filters, &key) else {
            continue;
        };
        let Some(value) = parse_datetime(raw) else {
            errors.push(query::datetime_from_date_parsing(&key, raw));
            continue;
        };
        let open_run = end_date_column
            .map(|end| format!(" and {end} is null"))
            .unwrap_or_default();
        let sql = match (nullable, suffix) {
            (false, _) => format!("{column} {comparison} ?"),
            (true, "gte" | "gt") => {
                format!("({column} {comparison} ? or ({column} is null{open_run}))")
            }
            (true, _) => {
                format!("({column} {comparison} ? or ({column} is null and now() {comparison} ?))")
            }
        };
        let mut binds = vec![Bind::Timestamp(value)];
        if nullable && matches!(suffix, "lte" | "lt") {
            binds.push(Bind::Timestamp(value));
        }
        clauses.push(clause(sql, binds));
    }
}

/// `float_range_filter_factory` for one filter family. Python truthiness drops a zero bound.
pub(crate) fn push_float_ranges(
    filters: &[(String, String)],
    errors: &mut Vec<QueryParamError>,
    name: &str,
    column: &str,
    clauses: &mut Vec<Clause>,
) {
    for (suffix, comparison) in [("gte", ">="), ("gt", ">"), ("lte", "<="), ("lt", "<")] {
        let key = format!("{name}_{suffix}");
        let Some(raw) = query::last(filters, &key) else {
            continue;
        };
        let Ok(value) = raw.parse::<f64>() else {
            errors.push(query::float_parsing(&key, raw));
            continue;
        };
        if value == 0.0 {
            continue;
        }
        clauses.push(clause(
            format!("{column} {comparison} ?"),
            vec![Bind::Float(value)],
        ));
    }
}

fn alnum(c: char) -> bool {
    c.is_alphanumeric()
}

pub(crate) fn strip_trailing_non_alnum(term: &str) -> &str {
    term.trim_end_matches(|c: char| !alnum(c))
}

/// `_PrefixPatternParam._prefix_range_upper`.
pub(crate) fn prefix_upper(term: &str) -> Option<String> {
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
fn single_prefix_clause(column: &str, term: &str) -> Clause {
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

/// `_PrefixSearchParam.to_orm`: `|` is OR when `pipe_as_or`, `~` matches every non-null.
pub(crate) fn prefix_clause(column: &str, value: &str, pipe_as_or: bool) -> Clause {
    let value = if value == "~" { "" } else { value };
    if pipe_as_or && value.contains('|') {
        let terms: Vec<&str> = value
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .collect();
        if !terms.is_empty() {
            let mut sql = Vec::with_capacity(terms.len());
            let mut binds = Vec::new();
            for term in terms {
                let clause = single_prefix_clause(column, term);
                sql.push(clause.sql);
                binds.extend(clause.binds);
            }
            return Clause {
                sql: format!("({})", sql.join(" or ")),
                binds,
            };
        }
    }
    single_prefix_clause(column, value)
}

/// `_SearchParam.to_orm`: `ILIKE '%term%'`, `|` is OR when `pipe_as_or`, `~` matches all.
pub(crate) fn search_clause(column: &str, value: &str, pipe_as_or: bool) -> Clause {
    let value = if value == "~" { "%" } else { value };
    if pipe_as_or && value.contains('|') {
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

/// Escape literal `LIKE` metacharacters (`_escape_like_pattern`).
pub(crate) fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

pub(crate) fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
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

fn base64_url(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data)
}

/// itsdangerous `URLSafeSerializer(secret).dumps({"bundle_name", "relative_fileloc"})`.
pub fn file_token(secret: &str, bundle_name: &str, relative_fileloc: &str) -> String {
    #[derive(Serialize)]
    struct Payload<'a> {
        bundle_name: &'a str,
        relative_fileloc: &'a str,
    }
    let payload = serde_json::to_string(&Payload {
        bundle_name,
        relative_fileloc,
    })
    .expect("Payload always serialises");
    url_safe_dumps(secret, &payload)
}

/// itsdangerous `URLSafeSerializer.dumps` of an already compact payload: zlib compression (level 6)
/// when it saves more than one byte, flagged by the leading `.` (`URLSafeSerializerMixin`), then
/// base64url and the HMAC-SHA1 signature.
pub(crate) fn url_safe_dumps(secret: &str, payload: &str) -> String {
    use std::io::Write;

    let raw = payload.as_bytes();
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    let compressed = encoder
        .write_all(raw)
        .and_then(|()| encoder.finish())
        .unwrap_or_default();
    let data = if compressed.len() + 1 < raw.len() {
        format!(".{}", base64_url(&compressed))
    } else {
        base64_url(raw)
    };

    let mut salt_hasher = Sha1::new();
    salt_hasher.update(FILE_TOKEN_SALT);
    salt_hasher.update(b"signer");
    salt_hasher.update(secret.as_bytes());
    let key = salt_hasher.finalize();

    let mut mac = Hmac::<Sha1>::new_from_slice(&key).expect("HMAC accepts any key length");
    mac.update(data.as_bytes());
    let signature = mac.finalize().into_bytes();

    format!("{data}.{}", base64_url(&signature))
}

/// Why `URLSafeSerializer(secret).loads` rejected a token: itsdangerous raises `BadSignature`
/// when the signature or container is invalid and `BadPayload` when a validly signed payload is
/// not decodable JSON.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LoadError {
    BadSignature,
    BadPayload,
}

fn url_safe_payload<'a>(secret: &str, token: &'a str) -> Result<&'a str, LoadError> {
    use base64::Engine;
    let (payload, signature) = token.rsplit_once('.').ok_or(LoadError::BadSignature)?;
    let signature = match base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(signature) {
        Ok(bytes) => bytes,
        Err(_) => base64::engine::general_purpose::URL_SAFE
            .decode(signature)
            .map_err(|_| LoadError::BadSignature)?,
    };
    let mut salt_hasher = Sha1::new();
    salt_hasher.update(FILE_TOKEN_SALT);
    salt_hasher.update(b"signer");
    salt_hasher.update(secret.as_bytes());
    let key = salt_hasher.finalize();
    let mut mac = Hmac::<Sha1>::new_from_slice(&key).map_err(|_| LoadError::BadSignature)?;
    mac.update(payload.as_bytes());
    mac.verify_slice(&signature)
        .map_err(|_| LoadError::BadSignature)?;
    Ok(payload)
}

/// `URLSafeSerializer(secret).loads`: itsdangerous signs and loads both the uncompressed and the
/// `.`-flagged zlib-compressed payload its `URLSafeSerializerMixin` produces.
pub(crate) fn url_safe_loads(secret: &str, token: &str) -> Result<serde_json::Value, LoadError> {
    use base64::Engine;
    use std::io::Read;

    let payload = url_safe_payload(secret, token)?;
    let (compressed, encoded) = match payload.strip_prefix('.') {
        Some(rest) => (true, rest),
        None => (false, payload),
    };
    let bytes = match base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(encoded) {
        Ok(bytes) => bytes,
        Err(_) => base64::engine::general_purpose::URL_SAFE
            .decode(encoded)
            .map_err(|_| LoadError::BadPayload)?,
    };
    let bytes = if compressed {
        let mut out = Vec::new();
        flate2::read::ZlibDecoder::new(bytes.as_slice())
            .read_to_end(&mut out)
            .map_err(|_| LoadError::BadPayload)?;
        out
    } else {
        bytes
    };
    serde_json::from_slice(&bytes).map_err(|_| LoadError::BadPayload)
}

/// `file_token_loads` for the Dag parse token, using the itsdangerous verification above.
pub(crate) fn file_token_loads(secret: &str, token: &str) -> Option<(Option<String>, String)> {
    let json = url_safe_loads(secret, token).ok()?;
    let bundle_name = json
        .get("bundle_name")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let relative_fileloc = json
        .get("relative_fileloc")
        .and_then(serde_json::Value::as_str)?
        .to_string();
    Some((bundle_name, relative_fileloc))
}

fn scheduling_state(is_paused: bool, is_draining: bool) -> &'static str {
    if is_paused {
        "paused"
    } else if is_draining {
        "draining"
    } else {
        "active"
    }
}

fn is_backfillable(
    timetable_periodic: bool,
    allowed_run_types: &Option<serde_json::Value>,
) -> bool {
    if !timetable_periodic {
        return false;
    }
    match allowed_run_types {
        None => true,
        Some(serde_json::Value::Array(types)) => {
            types.iter().any(|value| value.as_str() == Some("backfill"))
        }
        Some(_) => true,
    }
}

/// Convenience wrapper: resolve the shared pool, then list.
pub async fn list_dags(params: &ListParams) -> Result<DagCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    list(pool, params).await.map_err(|err| err.to_string())
}

/// `GET /api/v2/dags` for a caller with `readable_dags` (`None` = every Dag).
pub async fn list_dags_scoped(
    params: &ListParams,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<DagCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    list_scoped(pool, params, readable_dags)
        .await
        .map_err(|err| err.to_string())
}

pub async fn list(pool: &PgPool, params: &ListParams) -> Result<DagCollection, sqlx::Error> {
    list_scoped(pool, params, None).await
}

pub async fn list_scoped(
    pool: &PgPool,
    params: &ListParams,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<DagCollection, sqlx::Error> {
    let scope: Option<Vec<String>> = readable_dags.map(|ids| ids.iter().cloned().collect());
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from dag where ($1::text[] is null or dag_id = any($1))",
    )
    .bind(&scope)
    .fetch_one(pool)
    .await?;

    // Without `order_by` the original still returns Dag id order: its query joins the latest Dag
    // run and paginates in that order. Ordering by dag_id reproduces the recorded sequence.
    let order = if params.order.is_empty() {
        "order by dag_id".to_string()
    } else {
        let clauses: Vec<String> = params
            .order
            .iter()
            .map(|(name, descending)| {
                format!("{name} {}", if *descending { "desc" } else { "asc" })
            })
            .collect();
        format!("order by {}", clauses.join(", "))
    };

    let sql = format!(
        "{DAG_SELECT} where ($1::text[] is null or dag_id = any($1)) {order} limit $2 offset $3"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&scope)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut tags = tags_for(pool, &rows).await?;
    let secret = signing_secret()?;
    let mut dags = Vec::with_capacity(rows.len());
    for row in &rows {
        let dag_id: String = row.try_get("dag_id")?;
        let tags = tags.remove(&dag_id).unwrap_or_default();
        dags.push(build_dag(row, tags, &secret)?);
    }

    Ok(DagCollection {
        dags,
        total_entries,
    })
}

/// Tags for the given Dag rows, grouped by Dag id and ordered byte-wise (the API's order).
pub async fn tags_for(
    pool: &PgPool,
    rows: &[sqlx::postgres::PgRow],
) -> Result<std::collections::HashMap<String, Vec<DagTag>>, sqlx::Error> {
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.try_get::<String, _>("dag_id").ok())
        .collect();
    let mut tags: std::collections::HashMap<String, Vec<DagTag>> = std::collections::HashMap::new();
    if ids.is_empty() {
        return Ok(tags);
    }
    let tag_rows = sqlx::query("select dag_id, name from dag_tag where dag_id = any($1)")
        .bind(&ids)
        .fetch_all(pool)
        .await?;
    for row in &tag_rows {
        let dag_id: String = row.try_get("dag_id")?;
        tags.entry(dag_id).or_default().push(DagTag {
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

pub fn build_dag(
    row: &sqlx::postgres::PgRow,
    tags: Vec<DagTag>,
    secret: &str,
) -> Result<Dag, sqlx::Error> {
    let dag_id: String = row.try_get("dag_id")?;
    let dag_display_name: String = row.try_get("dag_display_name")?;
    let mut tags = tags;
    for tag in &mut tags {
        tag.dag_display_name = dag_display_name.clone();
    }
    let bundle_name: Option<String> = row.try_get("bundle_name")?;
    let relative_fileloc: Option<String> = row.try_get("relative_fileloc")?;
    let owners: Option<String> = row.try_get("owners")?;
    let allowed_run_types: Option<serde_json::Value> = row.try_get("allowed_run_types")?;
    let timetable_periodic: bool = row.try_get("timetable_periodic")?;
    let is_paused: bool = row.try_get("is_paused")?;
    let is_draining: bool = row.try_get("is_draining")?;

    Ok(Dag {
        dag_display_name,
        is_paused,
        scheduling_state: scheduling_state(is_paused, is_draining).to_string(),
        is_stale: row.try_get("is_stale")?,
        last_parsed_time: isoformat_z(row.try_get("last_parsed_time")?),
        last_parse_duration: row.try_get("last_parse_duration")?,
        last_expired: isoformat_z(row.try_get("last_expired")?),
        bundle_name: bundle_name.clone(),
        bundle_version: row.try_get("bundle_version")?,
        relative_fileloc: relative_fileloc.clone(),
        fileloc: row.try_get("fileloc")?,
        description: row.try_get("description")?,
        // The datamodel rejects the literal "None" the Dag record stores for schedules
        // without a summary (`datamodels/dags.py:133-139`).
        timetable_summary: row
            .try_get::<Option<String>, _>("timetable_summary")?
            .filter(|summary| summary != "None"),
        timetable_description: row.try_get("timetable_description")?,
        timetable_partitioned: row.try_get("timetable_partitioned")?,
        timetable_periodic,
        tags,
        max_active_tasks: row.try_get("max_active_tasks")?,
        max_active_runs: row.try_get("max_active_runs")?,
        max_consecutive_failed_dag_runs: row.try_get("max_consecutive_failed_dag_runs")?,
        has_task_concurrency_limits: row.try_get("has_task_concurrency_limits")?,
        has_import_errors: row
            .try_get::<Option<bool>, _>("has_import_errors")?
            .unwrap_or(false),
        next_dagrun_logical_date: isoformat_z(row.try_get("next_dagrun")?),
        next_dagrun_data_interval_start: isoformat_z(
            row.try_get("next_dagrun_data_interval_start")?,
        ),
        next_dagrun_data_interval_end: isoformat_z(row.try_get("next_dagrun_data_interval_end")?),
        next_dagrun_run_after: isoformat_z(row.try_get("next_dagrun_create_after")?),
        allowed_run_types: allowed_run_types.clone(),
        owners: owners
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|owner| !owner.is_empty())
            .map(str::to_owned)
            .collect(),
        is_backfillable: is_backfillable(timetable_periodic, &allowed_run_types),
        file_token: file_token(
            secret,
            bundle_name.as_deref().unwrap_or(""),
            relative_fileloc.as_deref().unwrap_or(""),
        ),
        dag_id,
    })
}

/// One Dag by id, or `None` (the route answers 404).
pub async fn get(pool: &PgPool, dag_id: &str) -> Result<Option<Dag>, sqlx::Error> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{DAG_SELECT} where dag_id = $1"
    )))
    .bind(dag_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let tag_rows = sqlx::query(
        "select dag_id, name from dag_tag where dag_id = $1 order by name collate \"C\"",
    )
    .bind(dag_id)
    .fetch_all(pool)
    .await?;
    let mut tags = Vec::with_capacity(tag_rows.len());
    for tag in &tag_rows {
        tags.push(DagTag {
            name: tag.try_get("name")?,
            dag_id: tag.try_get("dag_id")?,
            dag_display_name: row.try_get("dag_display_name")?,
        });
    }
    let secret = signing_secret()?;
    Ok(Some(build_dag(&row, tags, &secret)?))
}

pub async fn get_dag(dag_id: &str) -> Result<Option<Dag>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    get(pool, dag_id).await.map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn params_follow_fastapi_defaults() {
        let params = parse_params("").expect("defaults");
        assert_eq!(params, ListParams::default());
        assert_eq!(params.limit, 50);

        let params = parse_params("limit=500&offset=3&order_by=-dag_id").expect("clamped");
        assert_eq!(params.limit, 100);
        assert_eq!(params.offset, 3);
        assert_eq!(params.order, vec![("dag_id".to_string(), true)]);
    }

    #[test]
    fn negative_limit_is_a_pydantic_422() {
        let err = parse_params("limit=-1").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"greater_than_equal","loc":["query","limit"],"msg":"Input should be greater than or equal to 0","input":"-1","ctx":{"ge":0}}]}"#
        );
    }

    #[test]
    fn several_invalid_query_parameters_are_listed_in_order() {
        let err = parse_params("offset=x&limit=-1").expect_err("invalid");
        assert_eq!(err.status(), 422);
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 2);
        assert_eq!(detail[0]["loc"], serde_json::json!(["query", "limit"]));
        assert_eq!(detail[0]["type"], "greater_than_equal");
        assert_eq!(detail[1]["loc"], serde_json::json!(["query", "offset"]));
        assert_eq!(detail[1]["type"], "int_parsing");
    }

    #[test]
    fn validation_errors_precede_disallowed_order_and_scalars_keep_the_last_value() {
        let err = parse_params("order_by=nope&limit=-1").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            parse_params("limit=-1&limit=5")
                .expect("the last value wins")
                .limit,
            5
        );
        let err = parse_params("limit=5&limit=-1").expect_err("invalid");
        let body: serde_json::Value =
            serde_json::from_str(&err.body()).expect("the error body is valid JSON");
        assert_eq!(body["detail"].as_array().expect("detail").len(), 1);
        assert_eq!(body["detail"][0]["input"], "-1");
    }

    #[test]
    fn huge_limit_is_clamped_not_rejected() {
        assert_eq!(
            parse_params("limit=18446744073709551616")
                .expect("ok")
                .limit,
            100
        );
        assert_eq!(
            parse_params("limit=-9223372036854775808")
                .expect_err("neg")
                .status(),
            422
        );
    }

    #[test]
    fn unknown_order_field_is_a_400() {
        let err = parse_params("order_by=nope").expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'nope' is disallowed or the attribute does not exist on the model"}"#
        );
    }

    #[test]
    fn a_quoted_query_value_cannot_break_the_error_json() {
        for query in [r#"limit=1""#, r#"order_by=dag_id""#] {
            let err = parse_params(query).expect_err("invalid");
            let body: serde_json::Value =
                serde_json::from_str(&err.body()).expect("the error body is valid JSON");
            assert!(body.get("detail").is_some(), "{body}");
        }
        let err = parse_params(r#"limit=1""#).expect_err("invalid");
        let body: serde_json::Value = serde_json::from_str(&err.body()).expect("valid JSON");
        assert_eq!(body["detail"][0]["input"], "1\"");
    }

    #[test]
    fn empty_order_field_is_a_400() {
        let err = parse_params("order_by=").expect_err("invalid");
        assert_eq!(err.status(), 400);
    }

    #[test]
    fn order_by_is_repeatable_and_too_many_is_a_400() {
        let params = parse_params("order_by=dag_id&order_by=-dag_id").expect("repeatable");
        assert_eq!(
            params.order,
            vec![("dag_id".to_string(), false), ("dag_id".to_string(), true)]
        );

        let err = parse_params("order_by=dag_id,-dag_id").expect_err("comma is not a list");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'dag_id,-dag_id' is disallowed or the attribute does not exist on the model"}"#
        );

        let query = (0..=MAX_ORDER_BY)
            .map(|_| "order_by=dag_id")
            .collect::<Vec<_>>()
            .join("&");
        let err = parse_params(&query).expect_err("too many");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with more than 10 parameters is not allowed. Provided: ['dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id', 'dag_id']"}"#
        );
    }

    #[test]
    fn unknown_parameters_are_unsupported_not_ignored() {
        let err = parse_params("dag_id=example_bash_operator&limit=1").expect_err("unsupported");
        assert_eq!(err, ListError::Unsupported("dag_id".to_string()));
        assert_eq!(err.status(), 400);
    }

    #[test]
    fn the_guard_defers_only_list_routes_with_unapplied_keys() {
        // The Dag, DagRun, task-instance and listMapped families are fully native.
        assert!(!needs_reference("GET /api/v2/dags", "tags=canary"));
        assert!(!needs_reference(
            "GET /api/v2/dagTags",
            "limit=10&offset=0&order_by=name&tag_name_pattern=alp&tag_name_prefix_pattern=alp"
        ));
        assert!(!needs_reference("GET /api/v2/dagTags", "bundle_name=x"));
        assert!(!needs_reference("GET /api/v2/dagStats", "limit=1"));
        assert!(!needs_reference(
            "GET /api/v2/dagStats",
            "dag_ids=a&dag_ids=b"
        ));
        assert!(!needs_reference("GET /api/v2/dagWarnings", "unknown=1"));
        assert!(!needs_reference(
            "GET /api/v2/dags/{dag_id}/dagRuns",
            "state=failed&dag_version=1&tags=canary&partition_key_pattern=a%7Cb"
        ));
        assert!(!needs_reference(
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
            "task_display_name_pattern=x&version_number=1&loop_id=l&iteration=2&region_id=00000000-0000-0000-0000-000000000000&region_index=0"
        ));
        assert!(!needs_reference(
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
            "state=failed&state=upstream_failed&limit=1"
        ));
        assert!(!needs_reference(
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
            "state=failed&map_index=1&region_index=0&version_number=2&unknown=1"
        ));
        assert!(needs_reference(
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
            "order_by=key"
        ));
        assert!(!needs_reference(
            "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
            "limit=10&offset=0&map_index=-1&exclude_internal_keys=true"
        ));
        // A non-list route keeps its existing behaviour.
        assert!(!needs_reference("GET /api/v2/dags/{dag_id}", "anything=1"));
    }

    #[test]
    fn file_token_is_ursafe_and_stable() {
        let token = file_token("secret", "example_dags", "example_asset_partition.py");
        assert_eq!(
            file_token_loads("secret", &token),
            Some((
                Some("example_dags".to_string()),
                "example_asset_partition.py".to_string()
            ))
        );
        assert_eq!(file_token_loads("other", &token), None);
        assert_eq!(file_token_loads("secret", "abc.def"), None);
        assert_eq!(
            token,
            ".eJyrVkoqzUvJSY3PS8xNVbJSSq1IzC0AclMS04uVdJSKUnMSSzLLUuPTMnNSc_KTkVQkFhenlsQXJBaVZJZk5ufpFVQq1QIAdKAdYQ.LZ3sozydvyWAvzezqdocIlssXqg"
        );
        let long = file_token(
            "secret",
            "ui_parity",
            "ui_parity_fixture_with_a_long_enough_payload_name.py",
        );
        assert!(long.starts_with('.'));
        assert_eq!(
            file_token_loads("secret", &long),
            Some((
                Some("ui_parity".to_string()),
                "ui_parity_fixture_with_a_long_enough_payload_name.py".to_string()
            ))
        );
        // Reference itsdangerous output for `ui_parity`/`ui_parity_healthy.py`.
        assert_eq!(
            file_token_loads(
                "teams-writes-harness",
                ".eJyrVkoqzUvJSY3PS8xNVbJSKs2ML0gsyiypVNJRKkrNSSzJLEuNT8vMSc3JT0aWjs9ITcwpyajUK6hUqgUAe54ZzQ.nIggnLkvPGGacYzUHaUoKg_bPDE"
            ),
            Some((
                Some("ui_parity".to_string()),
                "ui_parity_healthy.py".to_string()
            ))
        );
    }

    #[test]
    fn a_placeholder_secret_is_not_a_signing_key() {
        assert_eq!(configured_secret(Some("{SECRET_KEY}")), None);
        assert_eq!(configured_secret(Some(" ")), None);
        assert_eq!(configured_secret(None), None);
        assert_eq!(
            configured_secret(Some(" generated-secret ")),
            Some("generated-secret".to_string())
        );
    }

    #[test]
    fn scheduling_state_follows_the_model() {
        assert_eq!(scheduling_state(true, false), "paused");
        assert_eq!(scheduling_state(false, true), "draining");
        assert_eq!(scheduling_state(false, false), "active");
    }
}
