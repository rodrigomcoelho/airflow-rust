//! `GET /api/v2/assets`, `GET /api/v2/assets/{id}`, `GET /api/v2/assets/{id}/queuedEvents`,
//! `GET /api/v2/assets/aliases`, `GET /api/v2/assets/aliases/{id}`, the UI list `GET /ui/assets`
//! and the manual event write `POST /api/v2/assets/events`.
//!
//! Sources: `core_api/routes/public/assets.py:141-290,391-433,540-624` (params, ordering
//! allow-lists, the last-event lateral join), `core_api/routes/ui/assets.py:53-128` (group/event
//! filters and the last-event default order), `core_api/datamodels/assets.py:48-271` (field order,
//! the nested shapes and the create body), `assets/manager.py:218-455`
//! (`register_asset_change`), `common/parameters/search.py:160-219` (`|` OR, `~` alias, ILIKE and
//! the prefix range), `common/parameters/asset.py:63-87` (`dag_ids` over the three reference
//! tables), `common/parameters/filter.py:112-149` (`uri` ANY_EQUAL), `common/parameters/sort.py:184-207`
//! (default order is the primary key for the public list; the UI list defaults to the last event)
//! and `common/parameters/range.py:64-79,259` (`before`).
//!
//! The nested reference lists keep the order their tables return: the reference issues no
//! ORDER BY for `scheduled_dags`, `producing_tasks`, `consuming_tasks`, `aliases` or `watchers`.
//! `team_name` comes from the Dag's bundle team only when `core.multi_team` is on
//! (`models/asset.py:621-627,688-693`).
//!
//! `GET /assets/{asset_id}` shares the list's select and hydration, so its body is the matching
//! entry of the list. Where two events hold the same highest timestamp it takes the higher id; the
//! reference's `.one_or_none()` would raise instead (`routes/public/assets.py:594-599`).
//!
//! `queuedEvents` answers no ORDER BY, LIMIT or OFFSET because the reference passes all three as
//! `None` to `paginated_select` (`common/db/common.py:180-199`): rows come in table order. Its
//! `dag_display_name` is the Dag hybrid, `coalesce(dag_display_name, dag_id)` (`models/dag.py:649`).
//!
//! `GET /assets/events` is not ported: it needs `extra_filter` (JSON containment), the
//! `partition_key_regexp_pattern` runtime timeout, the timestamp range, the name patterns joined to
//! `asset`, and the `created_dagruns` list with its `triggering` window function
//! (`core_api/services/public/assets.py`). [`asset_events_not_ported`] carries the refusal.
//!
//! Not ported, by decision: the readable-asset/readable-Dag filters (admin sees everything) and
//! the secrets-masker redaction of `extra` (the seeded `extra` values carry no secret).

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, TimeZone, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};

/// `[api] fallback_page_limit` and `maximum_page_limit` (`config_templates/config.yml:1946-1963`),
/// applied as `min(limit, maximum)` by `LimitFilter.depends` (`common/parameters/base.py:106-117`).
const FALLBACK_PAGE_LIMIT: i64 = 50;
const MAX_PAGE_LIMIT: i64 = 100;
/// `SortParam.MAX_SORT_PARAMS` (`common/parameters/sort.py:41`).
const MAX_ORDER_BY: usize = 10;

/// Ordering allow-list of `GET /assets` (`routes/public/assets.py:159-162`).
const ASSET_ORDER: &[(&str, &str)] = &[
    ("id", "a.id"),
    ("name", "a.name"),
    ("uri", "a.uri"),
    ("created_at", "a.created_at"),
    ("updated_at", "a.updated_at"),
];
/// `GET /ui/assets` adds `group` and the last-event timestamp
/// (`routes/ui/assets.py:88-108`).
const ASSET_UI_ORDER: &[(&str, &str)] = &[
    ("id", "a.id"),
    ("name", "a.name"),
    ("uri", "a.uri"),
    ("group", "a.\"group\""),
    ("created_at", "a.created_at"),
    ("updated_at", "a.updated_at"),
    ("last_asset_event_timestamp", "last_event.\"timestamp\""),
];
/// `SortParam(... ).dynamic_depends(default="-last_asset_event_timestamp")` on the UI route.
const ASSET_UI_DEFAULT_ORDER: &str = "-last_asset_event_timestamp";
const ASSET_PK: &str = "a.id";

/// Ordering allow-list of `GET /assets/aliases` (`routes/public/assets.py:255-258`).
const ALIAS_ORDER: &[(&str, &str)] = &[("id", "id"), ("name", "name")];
const ALIAS_PK: &str = "id";

/// `DagScheduleAssetReference` (`datamodels/assets.py:48-54`).
#[derive(Debug, Serialize)]
pub struct DagScheduleAssetReference {
    pub dag_id: String,
    pub created_at: String,
    pub updated_at: String,
    pub team_name: Option<String>,
}

/// `TaskOutletAssetReference` (`datamodels/assets.py:66-73`).
#[derive(Debug, Serialize)]
pub struct TaskOutletAssetReference {
    pub dag_id: String,
    pub task_id: String,
    pub created_at: String,
    pub updated_at: String,
    pub team_name: Option<String>,
}

/// `TaskInletAssetReference` (`datamodels/assets.py:57-64`).
#[derive(Debug, Serialize)]
pub struct TaskInletAssetReference {
    pub dag_id: String,
    pub task_id: String,
    pub created_at: String,
    pub updated_at: String,
}

/// `AssetAliasResponse` (`datamodels/assets.py:166-171`).
#[derive(Debug, Serialize)]
pub struct AssetAlias {
    pub id: i32,
    pub name: String,
    pub group: String,
}

/// `AssetWatcherResponse` (`datamodels/assets.py:83-88`).
#[derive(Debug, Serialize)]
pub struct AssetWatcher {
    pub name: String,
    pub trigger_id: i32,
    pub created_date: String,
}

/// `LastAssetEventResponse` (`datamodels/assets.py:76-80`). Always an object: `from_asset_row`
/// passes `{"id": None, "timestamp": None}` when the asset has no event (`assets.py:151-154`).
#[derive(Debug, Serialize)]
pub struct LastAssetEvent {
    pub id: Option<i32>,
    pub timestamp: Option<String>,
}

/// `AssetResponse` (`datamodels/assets.py:91-106`), fields in declaration order.
#[derive(Debug, Serialize)]
pub struct Asset {
    pub id: i32,
    pub name: String,
    pub uri: String,
    pub group: String,
    pub extra: serde_json::Value,
    pub created_at: String,
    pub updated_at: String,
    pub scheduled_dags: Vec<DagScheduleAssetReference>,
    pub producing_tasks: Vec<TaskOutletAssetReference>,
    pub consuming_tasks: Vec<TaskInletAssetReference>,
    pub aliases: Vec<AssetAlias>,
    pub watchers: Vec<AssetWatcher>,
    pub last_asset_event: LastAssetEvent,
}

#[derive(Debug, Serialize)]
pub struct AssetCollection {
    pub assets: Vec<Asset>,
    pub total_entries: i64,
}

#[derive(Debug, Serialize)]
pub struct AssetAliasCollection {
    pub asset_aliases: Vec<AssetAlias>,
    pub total_entries: i64,
}

/// `QueuedEventResponse` (`datamodels/assets.py:233-239`), fields in declaration order.
#[derive(Debug, Serialize)]
pub struct QueuedEvent {
    pub dag_id: String,
    pub asset_id: i32,
    pub created_at: String,
    pub dag_display_name: String,
}

impl QueuedEvent {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("QueuedEvent always serialises")
    }
}

/// `QueuedEventCollectionResponse` (`datamodels/assets.py:242-246`).
#[derive(Debug, Serialize)]
pub struct QueuedEventCollection {
    pub queued_events: Vec<QueuedEvent>,
    pub total_entries: i64,
}

impl AssetCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("AssetCollection always serialises")
    }
}

impl AssetAliasCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("AssetAliasCollection always serialises")
    }
}

impl QueuedEventCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("QueuedEventCollection always serialises")
    }
}

/// Query errors, with the bodies the original answers (`common/parameters/sort.py:68-106`, pydantic
/// 422 for `limit`/`offset`/`only_active`, the 400 of `common/parameters/range.py:76-79`).
#[derive(Debug, PartialEq, Eq)]
pub enum QueryError {
    /// 400: the ordering field is not in the allow-list, or a datetime the validator rejects.
    Disallowed(String),
    /// 400: more than 10 `order_by` terms.
    TooMany(Vec<String>),
    /// 422 in the pydantic shape.
    Invalid {
        field: &'static str,
        input: String,
        message: String,
        kind: &'static str,
        /// Serialized `ctx` object body, e.g. `"ge":0`, when pydantic emits one.
        ctx: Option<String>,
    },
    /// 400: a hand-raised `HTTPException`, e.g. the `before` datetime.
    BadRequest(String),
    /// 501: the route exists upstream but is not ported here.
    NotPorted(String),
}

impl QueryError {
    pub fn body(&self) -> String {
        match self {
            QueryError::Disallowed(name) => detail(&format!(
                "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
            )),
            QueryError::TooMany(values) => detail(&format!(
                "Ordering with more than {MAX_ORDER_BY} parameters is not allowed. Provided: {}",
                python_list(values)
            )),
            QueryError::BadRequest(message) | QueryError::NotPorted(message) => detail(message),
            QueryError::Invalid {
                field,
                input,
                message,
                kind,
                ctx,
            } => {
                let ctx = match ctx {
                    Some(ctx) => format!(r#","ctx":{{{ctx}}}"#),
                    None => String::new(),
                };
                format!(
                    r#"{{"detail":[{{"type":"{kind}","loc":["query","{field}"],"msg":"{message}","input":{}{ctx}}}]}}"#,
                    json_string(input)
                )
            }
        }
    }

    pub fn status(&self) -> u16 {
        match self {
            QueryError::Disallowed(_) | QueryError::TooMany(_) | QueryError::BadRequest(_) => 400,
            QueryError::Invalid { .. } => 422,
            QueryError::NotPorted(_) => 501,
        }
    }
}

/// `GET /assets/aliases` parameters: pagination and ordering plus the two name patterns
/// (`routes/public/assets.py:250-260`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(&'static str, bool)>,
    pub name_pattern: Option<Vec<String>>,
    pub name_prefix_pattern: Option<Vec<String>>,
}

/// `limit`/`offset` plus the resolved ordering, primary key last (`common/parameters/sort.py:112-117`).
struct Paging {
    limit: i64,
    offset: i64,
    order: Vec<(&'static str, bool)>,
}

/// `GET /assets` parameters. Pattern values arrive already split on `|` and with the `~` alias
/// applied; the filters follow the route's `filters=[...]` order (`routes/public/assets.py:200-216`).
///
/// The `group` filters and the event filters are only declared by `GET /ui/assets`
/// (`routes/ui/assets.py:53-108`); [`parse_asset_params`] leaves them empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(&'static str, bool)>,
    /// `uri` is ANY_EQUAL and repeatable: `?uri=a&uri=b` (`common/parameters/filter.py:134-135`).
    pub uri: Vec<String>,
    pub name_pattern: Option<Vec<String>>,
    pub name_prefix_pattern: Option<Vec<String>>,
    pub uri_pattern: Option<Vec<String>>,
    pub uri_prefix_pattern: Option<Vec<String>>,
    pub group_pattern: Option<Vec<String>>,
    pub group_prefix_pattern: Option<Vec<String>>,
    /// `dag_ids=a,b` or repeated; a single value containing a comma is split
    /// (`common/parameters/asset.py:69-74`).
    pub dag_ids: Option<Vec<String>>,
    /// `only_active` defaults to true (`routes/public/assets.py:136-138`).
    pub only_active: bool,
    /// `has_events` (`_HasEventsFilter`, `common/parameters/asset.py:113-136`).
    pub has_events: Option<bool>,
    /// `last_asset_event_timestamp_range` bounds (`datetime_range_filter_factory`).
    pub last_asset_event_timestamp_gte: Option<DateTime<Utc>>,
    pub last_asset_event_timestamp_gt: Option<DateTime<Utc>>,
    pub last_asset_event_timestamp_lte: Option<DateTime<Utc>>,
    pub last_asset_event_timestamp_lt: Option<DateTime<Utc>>,
}

pub fn parse_asset_params(query: &str) -> Result<AssetParams, QueryError> {
    parse_asset_params_with(query, ASSET_ORDER, None)
}

/// `GET /ui/assets` (`routes/ui/assets.py:53-108`): the public filters plus the group filters,
/// `has_events`, the last-event range and the extra sortable attributes. The default order is
/// `-last_asset_event_timestamp` instead of the primary key.
pub fn parse_ui_asset_params(query: &str) -> Result<AssetParams, QueryError> {
    parse_asset_params_with(query, ASSET_UI_ORDER, Some(ASSET_UI_DEFAULT_ORDER))
}

fn parse_asset_params_with(
    query: &str,
    order_allow_list: &[(&str, &'static str)],
    default_order: Option<&'static str>,
) -> Result<AssetParams, QueryError> {
    let mut uri = Vec::new();
    let mut name_pattern = None;
    let mut name_prefix_pattern = None;
    let mut uri_pattern = None;
    let mut uri_prefix_pattern = None;
    let mut group_pattern = None;
    let mut group_prefix_pattern = None;
    let mut dag_id_values = Vec::new();
    let mut only_active = true;
    let mut has_events = None;
    let mut last_gte = None;
    let mut last_gt = None;
    let mut last_lte = None;
    let mut last_lt = None;

    let params = parse(
        query,
        order_allow_list,
        ASSET_PK,
        default_order,
        |key, value| {
            match key {
                "uri" => uri.push(value.to_string()),
                "name_pattern" => name_pattern = Some(search_terms(value)),
                "name_prefix_pattern" => name_prefix_pattern = Some(prefix_terms(value)),
                "uri_pattern" => uri_pattern = Some(search_terms(value)),
                "uri_prefix_pattern" => uri_prefix_pattern = Some(prefix_terms(value)),
                "group_pattern" => group_pattern = Some(search_terms(value)),
                "group_prefix_pattern" => group_prefix_pattern = Some(prefix_terms(value)),
                "dag_ids" => dag_id_values.push(value.to_string()),
                "only_active" => only_active = parse_bool("only_active", value)?,
                "has_events" => has_events = Some(parse_bool("has_events", value)?),
                "last_asset_event_timestamp_gte" => last_gte = parse_range(value)?,
                "last_asset_event_timestamp_gt" => last_gt = parse_range(value)?,
                "last_asset_event_timestamp_lte" => last_lte = parse_range(value)?,
                "last_asset_event_timestamp_lt" => last_lt = parse_range(value)?,
                // FastAPI ignores query parameters the route does not declare.
                _ => {}
            }
            Ok(())
        },
    )?;

    let dag_ids = if dag_id_values.is_empty() {
        None
    } else if dag_id_values.len() == 1 && dag_id_values[0].contains(',') {
        Some(dag_id_values[0].split(',').map(str::to_string).collect())
    } else {
        Some(dag_id_values)
    };

    Ok(AssetParams {
        limit: params.limit,
        offset: params.offset,
        order: params.order,
        uri,
        name_pattern,
        name_prefix_pattern,
        uri_pattern,
        uri_prefix_pattern,
        group_pattern,
        group_prefix_pattern,
        dag_ids,
        only_active,
        has_events,
        last_asset_event_timestamp_gte: last_gte,
        last_asset_event_timestamp_gt: last_gt,
        last_asset_event_timestamp_lte: last_lte,
        last_asset_event_timestamp_lt: last_lt,
    })
}

/// A single datetime query parameter, in the ISO subset the range factory accepts. Pydantic's
/// validator message is used verbatim for a value it cannot parse.
fn parse_range(value: &str) -> Result<Option<DateTime<Utc>>, QueryError> {
    if value.is_empty() {
        return Ok(None);
    }
    parse_datetime(value)
        .map(Some)
        .ok_or_else(|| QueryError::Invalid {
            field: "last_asset_event_timestamp_range",
            input: value.to_string(),
            message: "Input should be a valid datetime or date".to_string(),
            kind: "datetime_parsing",
            ctx: None,
        })
}

/// `GET /assets/aliases`: `limit`/`offset`/`order_by` and the two name patterns
/// (`routes/public/assets.py:245-274`).
pub fn parse_alias_params(query: &str) -> Result<ListParams, QueryError> {
    let mut name_pattern = None;
    let mut name_prefix_pattern = None;
    let paging = parse(query, ALIAS_ORDER, ALIAS_PK, None, |key, value| {
        match key {
            "name_pattern" => name_pattern = Some(search_terms(value)),
            "name_prefix_pattern" => name_prefix_pattern = Some(prefix_terms(value)),
            _ => {}
        }
        Ok(())
    })?;
    Ok(ListParams {
        limit: paging.limit,
        offset: paging.offset,
        order: paging.order,
        name_pattern,
        name_prefix_pattern,
    })
}

/// The `before` parameter of the two queued-events readers (`common/parameters/range.py:259`): the
/// raw string is handed to `timezone.parse(value, strict=True)`, so a bad value is a hand-raised
/// 400 whose detail embeds its Python repr. A repeated parameter keeps the last value, like
/// Starlette's `QueryParams.get`.
pub fn parse_before(query: &str) -> Result<Option<DateTime<Utc>>, QueryError> {
    let mut raw = None;
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if percent_decode(key) == "before" {
            raw = Some(percent_decode(value));
        }
    }
    let Some(raw) = raw else {
        return Ok(None);
    };
    parse_datetime(&raw).map(Some).ok_or_else(|| {
        QueryError::BadRequest(format!(
            "Invalid datetime: {}. Please check the date parameter have this value.",
            python_str(&raw)
        ))
    })
}

/// The strict-ISO subset of pendulum's parser the metadata API clients send: RFC 3339, a bare
/// `YYYY-MM-DD[ T]HH:MM:SS[.f]` or a date. A naive value is UTC, like the default timezone.
fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return Some(Utc.from_utc_datetime(&naive));
        }
    }
    chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|naive| Utc.from_utc_datetime(&naive))
}

/// FastAPI query parsing: unknown parameters are ignored, `limit` is clamped to 100, negatives are
/// 422 and `order_by` is a repeatable parameter (`?order_by=a&order_by=-b`), never comma-separated.
fn parse(
    query: &str,
    allowed: &[(&str, &'static str)],
    pk: &'static str,
    default_order: Option<&'static str>,
    mut extra: impl FnMut(&str, &str) -> Result<(), QueryError>,
) -> Result<Paging, QueryError> {
    let mut limit = FALLBACK_PAGE_LIMIT;
    let mut offset = 0;
    let mut requested: Vec<String> = Vec::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode(raw_key);
        let value = percent_decode(raw_value);
        match key.as_str() {
            "limit" => {
                limit = parse_non_negative("limit", &value)?.min(MAX_PAGE_LIMIT as i128) as i64
            }
            "offset" => offset = parse_non_negative("offset", &value)?.min(i64::MAX as i128) as i64,
            "order_by" => requested.push(value),
            _ => extra(&key, &value)?,
        }
    }

    if requested.is_empty()
        && let Some(default) = default_order
    {
        requested.push(default.to_string());
    }
    // The length check runs before any attribute is resolved (`sort.py:68-72`).
    if requested.len() > MAX_ORDER_BY {
        return Err(QueryError::TooMany(requested));
    }
    let mut order = Vec::with_capacity(requested.len() + 1);
    for raw in &requested {
        let name = raw.trim_start_matches('-');
        let column = allowed
            .iter()
            .find(|(alias, _)| *alias == name)
            .map(|(_, column)| *column)
            .ok_or_else(|| QueryError::Disallowed(name.to_string()))?;
        order.push((column, raw.starts_with('-')));
    }
    if !order.iter().any(|(column, _)| *column == pk) {
        let descending = requested.first().is_some_and(|raw| raw.starts_with('-'));
        order.push((pk, descending));
    }

    Ok(Paging {
        limit,
        offset,
        order,
    })
}

/// Python integers have no width: `limit=18446744073709551616` is parsed and clamped to 100, while
/// `limit=-9223372036854775808` is a valid integer that fails `ge=0`.
pub(crate) fn parse_non_negative(field: &'static str, value: &str) -> Result<i128, QueryError> {
    let parsed = parse_int(field, value)?;
    if parsed < 0 {
        return Err(QueryError::Invalid {
            field,
            input: value.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
            ctx: Some(r#""ge":0"#.to_string()),
        });
    }
    Ok(parsed)
}

/// pydantic's lax `int`: surrounding whitespace, one optional sign, any width. Values beyond `i128`
/// saturate, which is enough because no column holds them.
fn parse_int(field: &'static str, value: &str) -> Result<i128, QueryError> {
    let text = value.trim();
    let digits = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Ok(text.parse::<i128>().unwrap_or(if text.starts_with('-') {
            i128::MIN
        } else {
            i128::MAX
        }));
    }
    Err(QueryError::Invalid {
        field,
        input: value.to_string(),
        message: "Input should be a valid integer, unable to parse string as an integer"
            .to_string(),
        kind: "int_parsing",
        ctx: None,
    })
}

/// pydantic `bool` (`routes/public/assets.py:137`).
fn parse_bool(field: &'static str, value: &str) -> Result<bool, QueryError> {
    match value.to_lowercase().as_str() {
        "1" | "on" | "t" | "true" | "y" | "yes" => Ok(true),
        "0" | "off" | "f" | "false" | "n" | "no" => Ok(false),
        _ => Err(QueryError::Invalid {
            field,
            input: value.to_string(),
            message: "Input should be a valid boolean, unable to interpret input".to_string(),
            kind: "bool_parsing",
            ctx: None,
        }),
    }
}

/// `~` is the match-all alias, spelled `%` for substring and empty for prefix
/// (`common/parameters/search.py:129-132,189-192`).
fn search_terms(value: &str) -> Vec<String> {
    split_terms(if value == "~" { "%" } else { value })
}

fn prefix_terms(value: &str) -> Vec<String> {
    split_terms(if value == "~" { "" } else { value })
}

/// `|` joins alternatives; an all-empty split falls back to the whole value as one term
/// (`common/parameters/search.py:121-127`).
fn split_terms(value: &str) -> Vec<String> {
    if value.contains('|') {
        let terms: Vec<String> = value
            .split('|')
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .map(str::to_string)
            .collect();
        if !terms.is_empty() {
            return terms;
        }
    }
    vec![value.to_string()]
}

/// A `where` fragment with placeholders numbered from `$1`, plus the values they stand for.
#[derive(Default)]
struct Where {
    clauses: Vec<String>,
    binds: Vec<Bind>,
}

impl Where {
    fn bind(&mut self, bind: Bind) -> String {
        self.binds.push(bind);
        format!("${}", self.binds.len())
    }

    fn clause(&mut self, clause: String) {
        self.clauses.push(clause);
    }

    /// `_SearchParam`: `ILIKE '%term%'`, one predicate per term, OR-joined.
    fn search(&mut self, column: &str, terms: &[String]) {
        let mut clauses = Vec::with_capacity(terms.len());
        for term in terms {
            let placeholder = self.bind(Bind::Text(format!("%{term}%")));
            clauses.push(format!("{column} ilike {placeholder}"));
        }
        self.clause(or_group(clauses));
    }

    /// `_PrefixSearchParam`: case-sensitive range plus the prefix equality.
    fn prefix(&mut self, column: &str, terms: &[String]) {
        let clauses = terms
            .iter()
            .map(|term| prefix_clause(self, column, term))
            .collect();
        self.clause(or_group(clauses));
    }

    fn finish(mut self) -> (String, Vec<Bind>) {
        if self.clauses.is_empty() {
            return ("true".to_string(), Vec::new());
        }
        let sql = self
            .clauses
            .drain(..)
            .map(|clause| format!(" and {clause}"))
            .collect::<String>();
        (format!("true{sql}"), self.binds)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Bind {
    Text(String),
    Texts(Vec<String>),
    Timestamp(DateTime<Utc>),
}

/// The route's filters, in `filters=[...]` order (`routes/public/assets.py:200-216`).
fn asset_where(params: &AssetParams) -> (String, Vec<Bind>) {
    let mut out = Where::default();
    if params.only_active {
        // `AssetModel.active.has()` (`routes/public/assets.py:128-138`); the relationship joins on
        // the (name, uri) pair (`models/asset.py:328,386-389`).
        out.clause(
            "exists (select 1 from asset_active aa where aa.name = a.name and aa.uri = a.uri)"
                .to_string(),
        );
    }
    if let Some(terms) = &params.name_pattern {
        out.search("a.name", terms);
    }
    if let Some(terms) = &params.name_prefix_pattern {
        out.prefix("a.name", terms);
    }
    if !params.uri.is_empty() {
        // ANY_EQUAL is an OR of equalities; `= any` keeps one placeholder for the list.
        let placeholder = out.bind(Bind::Texts(params.uri.clone()));
        out.clause(format!("a.uri = any({placeholder})"));
    }
    if let Some(terms) = &params.uri_pattern {
        out.search("a.uri", terms);
    }
    if let Some(terms) = &params.uri_prefix_pattern {
        out.prefix("a.uri", terms);
    }
    if let Some(terms) = &params.group_pattern {
        out.search("a.\"group\"", terms);
    }
    if let Some(terms) = &params.group_prefix_pattern {
        out.prefix("a.\"group\"", terms);
    }
    if let Some(has_events) = params.has_events {
        out.clause(
            if has_events {
                "exists (select 1 from asset_event e where e.asset_id = a.id)"
            } else {
                "not exists (select 1 from asset_event e where e.asset_id = a.id)"
            }
            .to_string(),
        );
    }
    // `RangeFilter` over `AssetEvent.timestamp` on the outer-joined last event: a left join
    // narrowed by a WHERE on the right table drops the assets without an event, like upstream.
    for (bound, value) in [
        (">=", params.last_asset_event_timestamp_gte),
        (">", params.last_asset_event_timestamp_gt),
        ("<=", params.last_asset_event_timestamp_lte),
        ("<", params.last_asset_event_timestamp_lt),
    ] {
        if let Some(value) = value {
            let placeholder = out.bind(Bind::Timestamp(value));
            out.clause(format!("last_event.\"timestamp\" {bound} {placeholder}"));
        }
    }
    if let Some(dag_ids) = &params.dag_ids {
        // `_DagIdAssetReferenceFilter` (`common/parameters/asset.py:76-86`).
        let placeholder = out.bind(Bind::Texts(dag_ids.clone()));
        out.clause(format!(
            "(exists (select 1 from dag_schedule_asset_reference s \
             where s.asset_id = a.id and s.dag_id = any({placeholder})) \
             or exists (select 1 from task_outlet_asset_reference o \
             where o.asset_id = a.id and o.dag_id = any({placeholder})) \
             or exists (select 1 from task_inlet_asset_reference i \
             where i.asset_id = a.id and i.dag_id = any({placeholder})))"
        ));
    }
    out.finish()
}

/// The two name filters of `GET /assets/aliases` (`routes/public/assets.py:253-254`).
fn alias_where(params: &ListParams) -> (String, Vec<Bind>) {
    let mut out = Where::default();
    if let Some(terms) = &params.name_pattern {
        out.search("name", terms);
    }
    if let Some(terms) = &params.name_prefix_pattern {
        out.prefix("name", terms);
    }
    out.finish()
}

fn or_group(clauses: Vec<String>) -> String {
    match clauses.len() {
        0 => "true".to_string(),
        1 => clauses.concat(),
        _ => format!("({})", clauses.join(" or ")),
    }
}

/// `_PrefixSearchParam._prefix_clause` (`common/parameters/search.py:214-219`): an index-friendly
/// range whose bounds stop at the last alphanumeric character, narrowed by an equality on the prefix.
fn prefix_clause(out: &mut Where, column: &str, term: &str) -> String {
    let lower = prefix_lower(term);
    if lower.is_empty() {
        return format!("{column} is not null");
    }
    let mut clauses = Vec::with_capacity(3);
    let placeholder = out.bind(Bind::Text(lower.clone()));
    clauses.push(format!("{column} >= {placeholder}"));
    if let Some(upper) = prefix_upper(term) {
        let placeholder = out.bind(Bind::Text(upper));
        clauses.push(format!("{column} < {placeholder}"));
    }
    let placeholder = out.bind(Bind::Text(lower.clone()));
    clauses.push(format!(
        "left({column}, {}) = {placeholder}",
        lower.chars().count()
    ));
    clauses.join(" and ")
}

/// `_prefix_lower_bound`: trailing non-alphanumeric characters never reach the range bound.
fn prefix_lower(term: &str) -> String {
    term.trim_end_matches(|ch: char| !ch.is_alphanumeric())
        .to_string()
}

/// `_prefix_range_upper`: bump the last alphanumeric character, dropping it when the bump leaves the
/// alphanumeric range; `None` means the range has no upper bound.
fn prefix_upper(term: &str) -> Option<String> {
    let mut text = term;
    loop {
        let stripped = text.trim_end_matches(|ch: char| !ch.is_alphanumeric());
        let last = stripped.chars().last()?;
        let head = &stripped[..stripped.len() - last.len_utf8()];
        if let Some(bumped) = char::from_u32(u32::from(last) + 1).filter(|ch| ch.is_alphanumeric())
        {
            return Some(format!("{head}{bumped}"));
        }
        text = head;
    }
}

fn apply_binds<'q>(
    mut query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    binds: &[Bind],
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    for bind in binds {
        query = match bind {
            Bind::Text(value) => query.bind(value.clone()),
            Bind::Texts(values) => query.bind(values.clone()),
            Bind::Timestamp(value) => query.bind(*value),
        };
    }
    query
}

pub(crate) fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn order_clause(order: &[(&'static str, bool)]) -> String {
    order
        .iter()
        .map(|(column, descending)| {
            format!("{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn detail(message: &str) -> String {
    format!(r#"{{"detail":{}}}"#, json_string(message))
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

/// `f"Provided: {order_by_values}"` prints the Python list repr (`sort.py:71`).
fn python_list(values: &[String]) -> String {
    let items: Vec<String> = values.iter().map(|value| python_str(value)).collect();
    format!("[{}]", items.join(", "))
}

/// Python `repr()` of a `str`: single quotes unless the value holds a `'` and no `"`.
fn python_str(value: &str) -> String {
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::with_capacity(value.len() + 2);
    out.push(quote);
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            // shortcut: other control characters pass through; Python would escape them as \xNN.
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// pydantic emits `Z` for UTC and a six-digit fraction only when the microseconds are non-zero.
fn isoformat_z(value: DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}Z")
    } else {
        format!("{base}.{micros:06}Z")
    }
}

pub(crate) fn isoformat_z_opt(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(isoformat_z)
}

/// Whether the caller may see a Dag id; `None` is the global `DAGs` read.
pub(crate) fn is_readable(readable_dags: Option<&HashSet<String>>, dag_id: &str) -> bool {
    readable_dags.is_none_or(|ids| ids.contains(dag_id))
}

impl AssetParams {
    /// Drops the `dag_ids` the caller cannot read, so the filter cannot probe for hidden Dags. The
    /// reference does not narrow it.
    pub fn keep_readable_dag_ids(&mut self, readable_dags: Option<&HashSet<String>>) {
        if let Some(dag_ids) = &mut self.dag_ids {
            dag_ids.retain(|dag_id| is_readable(readable_dags, dag_id));
        }
    }
}

/// The asset page. `readable_dags` narrows the nested Dag and task references; every asset stays
/// listed because FAB has no per-asset grant.
pub async fn assets(
    pool: &PgPool,
    params: &AssetParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<AssetCollection, sqlx::Error> {
    let (where_sql, binds) = asset_where(params);

    // The count keeps the last-event lateral because the timestamp range filters on it.
    let count_sql = format!("select count(*) {ASSET_FROM} where {where_sql}");
    let total_entries: i64 = apply_binds(sqlx::query(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?
        .try_get(0)?;

    // Latest event = the highest id among the rows holding the highest timestamp
    // (`routes/public/assets.py:169-198`); the reference OUTER JOINs it, here a lateral.
    let sql = format!(
        "select {ASSET_COLUMNS} {ASSET_FROM} where {where_sql} order by {} limit ${} offset ${}",
        order_clause(&params.order),
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = apply_binds(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    Ok(AssetCollection {
        assets: hydrate(pool, &rows, readable_dags).await?,
        total_entries,
    })
}

/// The last-event lateral shared by the list, its count and the detail
/// (`routes/public/assets.py:169-198,590-599`).
const ASSET_FROM: &str = r#"
    from asset a
    left join lateral (
        select e.id, e."timestamp"
        from asset_event e
        where e.asset_id = a.id
        order by e."timestamp" desc, e.id desc
        limit 1
    ) last_event on true"#;

/// The asset columns and the last event, shared by the list and the detail.
const ASSET_COLUMNS: &str = r#"
    a.id, a.name, a.uri, a."group" as "group", a.extra, a.created_at, a.updated_at,
    last_event.id as last_asset_event_id,
    last_event."timestamp" as last_asset_event_timestamp"#;

/// `AssetResponse.from_asset_row` (`datamodels/assets.py:113-156`): the nested lists are fetched in
/// one query each for the whole page, then attached per row.
async fn hydrate(
    pool: &PgPool,
    rows: &[PgRow],
    readable_dags: Option<&HashSet<String>>,
) -> Result<Vec<Asset>, sqlx::Error> {
    let mut ids = Vec::with_capacity(rows.len());
    for row in rows {
        ids.push(row.try_get::<i32, _>("id")?);
    }
    let mut scheduled = references_scheduled(pool, &ids).await?;
    let mut producing = references_producing(pool, &ids).await?;
    let mut consuming = references_consuming(pool, &ids).await?;
    let mut aliases_by_asset = aliases_by_asset(pool, &ids).await?;
    let mut watchers_by_asset = watchers_by_asset(pool, &ids).await?;

    let mut assets = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i32 = row.try_get("id")?;
        let mut scheduled_dags = scheduled.remove(&id).unwrap_or_default();
        scheduled_dags.retain(|reference| is_readable(readable_dags, &reference.dag_id));
        let mut producing_tasks = producing.remove(&id).unwrap_or_default();
        producing_tasks.retain(|reference| is_readable(readable_dags, &reference.dag_id));
        let mut consuming_tasks = consuming.remove(&id).unwrap_or_default();
        consuming_tasks.retain(|reference| is_readable(readable_dags, &reference.dag_id));
        assets.push(Asset {
            id,
            name: row.try_get("name")?,
            uri: row.try_get("uri")?,
            group: row.try_get("group")?,
            extra: row.try_get("extra")?,
            created_at: isoformat_z(row.try_get("created_at")?),
            updated_at: isoformat_z(row.try_get("updated_at")?),
            scheduled_dags,
            producing_tasks,
            consuming_tasks,
            aliases: aliases_by_asset.remove(&id).unwrap_or_default(),
            watchers: watchers_by_asset.remove(&id).unwrap_or_default(),
            last_asset_event: LastAssetEvent {
                id: row.try_get("last_asset_event_id")?,
                timestamp: isoformat_z_opt(row.try_get("last_asset_event_timestamp")?),
            },
        });
    }
    Ok(assets)
}

/// `GET /assets/{asset_id}` (`routes/public/assets.py:583-624`); `None` means the 404.
pub async fn asset(
    pool: &PgPool,
    id: i32,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Option<Asset>, sqlx::Error> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select {ASSET_COLUMNS} {ASSET_FROM} where a.id = $1"
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(hydrate(pool, std::slice::from_ref(&row), readable_dags)
        .await?
        .into_iter()
        .next())
}

/// 404 body of `GET /assets/{asset_id}` (`routes/public/assets.py:616`).
pub fn asset_not_found(asset_id: i32) -> String {
    detail(&format!("The Asset with ID: `{asset_id}` was not found"))
}

/// `GET /assets/{asset_id}/queuedEvents` (`routes/public/assets.py:544-572`). No ORDER BY, LIMIT or
/// OFFSET: the reference passes none to `paginated_select` (`common/db/common.py:180-199`).
/// `readable_dags` (`None` is the global `DAGs` read) narrows the rows and the total.
pub async fn queued_events(
    pool: &PgPool,
    asset_id: i32,
    before: Option<DateTime<Utc>>,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<QueuedEventCollection, sqlx::Error> {
    let filter = "and ($2::timestamptz is null or q.created_at < $2) \
                  and ($3::text[] is null or q.target_dag_id = any($3))";
    let readable: Option<Vec<&str>> =
        readable_dags.map(|ids| ids.iter().map(String::as_str).collect());
    let count_sql =
        format!("select count(*) from asset_dag_run_queue q where q.asset_id = $1 {filter}");
    let total_entries: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql))
        .bind(asset_id)
        .bind(before)
        .bind(&readable)
        .fetch_one(pool)
        .await?;

    let sql = format!(
        r#"select q.target_dag_id as dag_id, q.asset_id, q.created_at,
                  coalesce(d.dag_display_name, d.dag_id) as dag_display_name
           from asset_dag_run_queue q
           join dag d on d.dag_id = q.target_dag_id
           where q.asset_id = $1 {filter}"#
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(asset_id)
        .bind(before)
        .bind(&readable)
        .fetch_all(pool)
        .await?;

    let mut queued_events = Vec::with_capacity(rows.len());
    for row in &rows {
        queued_events.push(QueuedEvent {
            dag_id: row.try_get("dag_id")?,
            asset_id: row.try_get("asset_id")?,
            created_at: isoformat_z(row.try_get("created_at")?),
            dag_display_name: row.try_get("dag_display_name")?,
        });
    }
    Ok(QueuedEventCollection {
        queued_events,
        total_entries,
    })
}

/// `GET /dags/{dag_id}/assets/queuedEvents` (`routes/public/assets.py:628-660`).
pub async fn queued_events_for_dag(
    pool: &PgPool,
    dag_id: &str,
    before: Option<DateTime<Utc>>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<QueuedEventCollection, sqlx::Error> {
    let filter = "and ($2::timestamptz is null or q.created_at < $2) \
                  and ($3::text[] is null or q.target_dag_id = any($3))";
    let readable: Option<Vec<&str>> =
        readable_dags.map(|ids| ids.iter().map(String::as_str).collect());
    let count_sql =
        format!("select count(*) from asset_dag_run_queue q where q.target_dag_id = $1 {filter}");
    let total_entries: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql))
        .bind(dag_id)
        .bind(before)
        .bind(&readable)
        .fetch_one(pool)
        .await?;

    let sql = format!(
        r#"select q.target_dag_id as dag_id, q.asset_id, q.created_at,
                  coalesce(d.dag_display_name, d.dag_id) as dag_display_name
           from asset_dag_run_queue q
           join dag d on d.dag_id = q.target_dag_id
           where q.target_dag_id = $1 {filter}"#
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(before)
        .bind(&readable)
        .fetch_all(pool)
        .await?;

    let mut queued_events = Vec::with_capacity(rows.len());
    for row in &rows {
        queued_events.push(QueuedEvent {
            dag_id: row.try_get("dag_id")?,
            asset_id: row.try_get("asset_id")?,
            created_at: isoformat_z(row.try_get("created_at")?),
            dag_display_name: row.try_get("dag_display_name")?,
        });
    }
    Ok(QueuedEventCollection {
        queued_events,
        total_entries,
    })
}

/// `GET /dags/{dag_id}/assets/{asset_id}/queuedEvents` (`routes/public/assets.py:663-692`).
pub async fn dag_asset_queued_event(
    pool: &PgPool,
    dag_id: &str,
    asset_id: i32,
    before: Option<DateTime<Utc>>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Option<QueuedEvent>, sqlx::Error> {
    let readable: Option<Vec<&str>> =
        readable_dags.map(|ids| ids.iter().map(String::as_str).collect());
    let row = sqlx::query(
        r#"select q.target_dag_id as dag_id, q.asset_id, q.created_at,
                  coalesce(d.dag_display_name, d.dag_id) as dag_display_name
           from asset_dag_run_queue q
           join dag d on d.dag_id = q.target_dag_id
           where q.target_dag_id = $1 and q.asset_id = $2
             and ($3::timestamptz is null or q.created_at < $3)
             and ($4::text[] is null or q.target_dag_id = any($4))"#,
    )
    .bind(dag_id)
    .bind(asset_id)
    .bind(before)
    .bind(&readable)
    .fetch_optional(pool)
    .await?;
    row.as_ref()
        .map(|row| {
            Ok(QueuedEvent {
                dag_id: row.try_get("dag_id")?,
                asset_id: row.try_get("asset_id")?,
                created_at: isoformat_z(row.try_get("created_at")?),
                dag_display_name: row.try_get("dag_display_name")?,
            })
        })
        .transpose()
}

/// The DELETE queued-events routes (`routes/public/assets.py:694-788`): filter by the optional
/// asset/Dag path parameters, `before`, and the caller's readable/editable Dag set.
pub async fn delete_queued_events(
    pool: &PgPool,
    asset_id: Option<i32>,
    dag_id: Option<&str>,
    before: Option<DateTime<Utc>>,
    permitted_dags: Option<&HashSet<String>>,
) -> Result<u64, sqlx::Error> {
    let permitted: Option<Vec<&str>> =
        permitted_dags.map(|ids| ids.iter().map(String::as_str).collect());
    let result = sqlx::query(
        r#"delete from asset_dag_run_queue q
           where ($1::int is null or q.asset_id = $1)
             and ($2::text is null or q.target_dag_id = $2)
             and ($3::timestamptz is null or q.created_at < $3)
             and ($4::text[] is null or q.target_dag_id = any($4))"#,
    )
    .bind(asset_id)
    .bind(dag_id)
    .bind(before)
    .bind(&permitted)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// `GET /assets/events` is not ported (see the module docs); this is the 501 it answers.
pub fn asset_events_not_ported() -> QueryError {
    QueryError::NotPorted(
        "GET /api/v2/assets/events is not ported: extra_filter, partition_key_regexp_pattern, \
         the timestamp range, the asset name filters and the created_dagruns triggering flag are \
         not implemented"
            .to_string(),
    )
}

async fn references_scheduled(
    pool: &PgPool,
    ids: &[i32],
) -> Result<std::collections::HashMap<i32, Vec<DagScheduleAssetReference>>, sqlx::Error> {
    let mut out: std::collections::HashMap<i32, Vec<DagScheduleAssetReference>> =
        Default::default();
    if ids.is_empty() {
        return Ok(out);
    }
    // No ORDER BY, like the reference's subqueryload: rows keep the table's own order.
    let multi_team = airflow_config::multi_team();
    let rows = sqlx::query(
        r#"select r.asset_id, r.dag_id, r.created_at, r.updated_at, bt.team_name as team_name
           from dag_schedule_asset_reference r
           left join dag d on d.dag_id = r.dag_id
           left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
           where r.asset_id = any($1)"#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    for row in &rows {
        out.entry(row.try_get("asset_id")?)
            .or_default()
            .push(DagScheduleAssetReference {
                dag_id: row.try_get("dag_id")?,
                created_at: isoformat_z(row.try_get("created_at")?),
                updated_at: isoformat_z(row.try_get("updated_at")?),
                team_name: if multi_team {
                    row.try_get("team_name")?
                } else {
                    None
                },
            });
    }
    Ok(out)
}

async fn references_producing(
    pool: &PgPool,
    ids: &[i32],
) -> Result<std::collections::HashMap<i32, Vec<TaskOutletAssetReference>>, sqlx::Error> {
    let mut out: std::collections::HashMap<i32, Vec<TaskOutletAssetReference>> = Default::default();
    if ids.is_empty() {
        return Ok(out);
    }
    // No ORDER BY, like the reference's subqueryload: rows keep the table's own order.
    let multi_team = airflow_config::multi_team();
    let rows = sqlx::query(
        r#"select r.asset_id, r.dag_id, r.task_id, r.created_at, r.updated_at,
                  bt.team_name as team_name
           from task_outlet_asset_reference r
           left join dag d on d.dag_id = r.dag_id
           left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
           where r.asset_id = any($1)"#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    for row in &rows {
        out.entry(row.try_get("asset_id")?)
            .or_default()
            .push(TaskOutletAssetReference {
                dag_id: row.try_get("dag_id")?,
                task_id: row.try_get("task_id")?,
                created_at: isoformat_z(row.try_get("created_at")?),
                updated_at: isoformat_z(row.try_get("updated_at")?),
                team_name: if multi_team {
                    row.try_get("team_name")?
                } else {
                    None
                },
            });
    }
    Ok(out)
}

async fn references_consuming(
    pool: &PgPool,
    ids: &[i32],
) -> Result<std::collections::HashMap<i32, Vec<TaskInletAssetReference>>, sqlx::Error> {
    let mut out: std::collections::HashMap<i32, Vec<TaskInletAssetReference>> = Default::default();
    if ids.is_empty() {
        return Ok(out);
    }
    let rows = sqlx::query(
        r#"select asset_id, dag_id, task_id, created_at, updated_at
           from task_inlet_asset_reference where asset_id = any($1)"#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    for row in &rows {
        out.entry(row.try_get("asset_id")?)
            .or_default()
            .push(TaskInletAssetReference {
                dag_id: row.try_get("dag_id")?,
                task_id: row.try_get("task_id")?,
                created_at: isoformat_z(row.try_get("created_at")?),
                updated_at: isoformat_z(row.try_get("updated_at")?),
            });
    }
    Ok(out)
}

async fn aliases_by_asset(
    pool: &PgPool,
    ids: &[i32],
) -> Result<std::collections::HashMap<i32, Vec<AssetAlias>>, sqlx::Error> {
    let mut out: std::collections::HashMap<i32, Vec<AssetAlias>> = Default::default();
    if ids.is_empty() {
        return Ok(out);
    }
    let rows = sqlx::query(
        r#"select aa.asset_id, al.id, al.name, al."group" as "group"
           from asset_alias_asset aa
           join asset_alias al on al.id = aa.alias_id
           where aa.asset_id = any($1)"#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    for row in &rows {
        out.entry(row.try_get("asset_id")?)
            .or_default()
            .push(AssetAlias {
                id: row.try_get("id")?,
                name: row.try_get("name")?,
                group: row.try_get("group")?,
            });
    }
    Ok(out)
}

async fn watchers_by_asset(
    pool: &PgPool,
    ids: &[i32],
) -> Result<std::collections::HashMap<i32, Vec<AssetWatcher>>, sqlx::Error> {
    let mut out: std::collections::HashMap<i32, Vec<AssetWatcher>> = Default::default();
    if ids.is_empty() {
        return Ok(out);
    }
    let rows = sqlx::query(
        r#"select w.asset_id, w.name, w.trigger_id, t.created_date
           from asset_watcher w
           join trigger t on t.id = w.trigger_id
           where w.asset_id = any($1)"#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;
    for row in &rows {
        out.entry(row.try_get("asset_id")?)
            .or_default()
            .push(AssetWatcher {
                name: row.try_get("name")?,
                trigger_id: row.try_get("trigger_id")?,
                created_date: isoformat_z(row.try_get("created_date")?),
            });
    }
    Ok(out)
}

pub async fn aliases(
    pool: &PgPool,
    params: &ListParams,
) -> Result<AssetAliasCollection, sqlx::Error> {
    let (where_sql, binds) = alias_where(params);

    let count_sql = format!("select count(*) from asset_alias where {where_sql}");
    let total_entries: i64 = apply_binds(sqlx::query(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?
        .try_get(0)?;

    let sql = format!(
        r#"select id, name, "group" as "group" from asset_alias
           where {where_sql}
           order by {} limit ${} offset ${}"#,
        order_clause(&params.order),
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = apply_binds(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut asset_aliases = Vec::with_capacity(rows.len());
    for row in &rows {
        asset_aliases.push(AssetAlias {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            group: row.try_get("group")?,
        });
    }
    Ok(AssetAliasCollection {
        asset_aliases,
        total_entries,
    })
}

pub async fn alias(pool: &PgPool, id: i32) -> Result<Option<AssetAlias>, sqlx::Error> {
    let row = sqlx::query(r#"select id, name, "group" as "group" from asset_alias where id = $1"#)
        .bind(id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(row) => Ok(Some(AssetAlias {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            group: row.try_get("group")?,
        })),
        None => Ok(None),
    }
}

/// A manually created asset event (`POST /api/v2/assets/events`,
/// `routes/public/assets.py:391-433` + `AssetManager.register_asset_change`).
#[derive(Debug)]
pub struct CreatedAssetEvent {
    pub id: i32,
    pub asset_id: i32,
    pub name: String,
    pub uri: String,
    pub group: String,
    pub extra: serde_json::Value,
    pub timestamp: String,
    pub partition_key: Option<String>,
}

/// Why a manual event could not be created.
#[derive(Debug)]
pub enum CreateEventError {
    /// An `asset_event` write failed.
    Db(sqlx::Error),
    /// A partitioned consumer needs the partition mapper, which has no native implementation.
    PartitionedUnsupported,
}

impl From<sqlx::Error> for CreateEventError {
    fn from(error: sqlx::Error) -> Self {
        Self::Db(error)
    }
}

/// The multi-team consumer filtering of an API asset event (`AssetManager._filter_dags_by_team`).
#[derive(Debug, Clone, Default)]
pub struct CreateEventTeams {
    /// `get_authorized_teams(user)`: teams of the API caller (empty = teamless).
    pub source_teams: HashSet<String>,
    /// `CreateAssetEventsBody.access_control.consumer_teams`.
    pub allow_consumer_teams: Option<Vec<String>>,
    /// `CreateAssetEventsBody.access_control.allow_global`.
    pub allow_global_consumers: bool,
}

/// `register_asset_change(source_is_api=True)`: insert the event and queue the non-partitioned
/// consumers whose Dag rows listen to it by id, name or uri.
///
/// `None` means the asset id does not exist. With a partition key, upstream queues only the
/// partitioned Dags, through the partition mapper; that path is refused instead of silently
/// dropping the event from those Dags.
pub async fn create_asset_event(
    pool: &PgPool,
    asset_id: i32,
    extra: &serde_json::Value,
    partition_key: Option<&str>,
    teams: Option<&CreateEventTeams>,
) -> Result<Option<CreatedAssetEvent>, CreateEventError> {
    let mut tx = pool.begin().await?;
    let asset_row: Option<(String, String, String)> =
        sqlx::query_as("select name, uri, \"group\" from asset where id = $1")
            .bind(asset_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((asset_name, asset_uri, asset_group)) = asset_row else {
        return Ok(None);
    };

    // The consumers narrow by the paused/draining flags; partitioning decides whether the event
    // queues them (`AssetManager.register_asset_change`:305-423).
    let consumers = r#"
        from dag d, asset a
        where a.id = $1
          and not d.is_paused and not d.is_draining
          and (
            exists (select 1 from dag_schedule_asset_reference r
                    where r.dag_id = d.dag_id and r.asset_id = a.id)
            or exists (select 1 from dag_schedule_asset_name_reference n
                       where n.dag_id = d.dag_id and n.name = a.name)
            or exists (select 1 from dag_schedule_asset_uri_reference u
                       where u.dag_id = d.dag_id and u.uri = a.uri)
          )"#;
    if partition_key.is_some() {
        let partitioned: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select count(*) {consumers} and d.timetable_partitioned"
        )))
        .bind(asset_id)
        .fetch_one(&mut *tx)
        .await?;
        if partitioned > 0 {
            return Err(CreateEventError::PartitionedUnsupported);
        }
    }

    let row = sqlx::query(
        r#"insert into asset_event (asset_id, extra, partition_key, "timestamp")
           values ($1, $2, $3, now())
           returning id, "timestamp""#,
    )
    .bind(asset_id)
    .bind(extra)
    .bind(partition_key)
    .fetch_one(&mut *tx)
    .await?;
    let id: i32 = row.try_get("id")?;
    let timestamp: DateTime<Utc> = row.try_get("timestamp")?;

    if partition_key.is_none() {
        let dags: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select d.dag_id {consumers} and not d.timetable_partitioned"
        )))
        .bind(asset_id)
        .fetch_all(&mut *tx)
        .await?;
        let dags = match teams {
            Some(teams) if !dags.is_empty() => {
                let mut dag_teams: HashMap<String, Option<String>> = HashMap::new();
                let rows = sqlx::query(
                    "select d.dag_id, bt.team_name from dag d \
                     left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
                     where d.dag_id = any($1::varchar[])",
                )
                .bind(&dags)
                .fetch_all(&mut *tx)
                .await?;
                for row in rows {
                    let dag_id: String = row.try_get("dag_id")?;
                    dag_teams.insert(dag_id, row.try_get("team_name")?);
                }
                let mut allow_producer_teams: HashMap<String, Vec<String>> = HashMap::new();
                let rows = sqlx::query(
                    "select dag_id, allow_producer_teams \
                     from dag_schedule_asset_reference where asset_id = $1",
                )
                .bind(asset_id)
                .fetch_all(&mut *tx)
                .await?;
                for row in rows {
                    let dag_id: String = row.try_get("dag_id")?;
                    let producers: Option<Value> = row.try_get("allow_producer_teams")?;
                    allow_producer_teams.insert(
                        dag_id.clone(),
                        producers
                            .and_then(|value| serde_json::from_value::<Vec<String>>(value).ok())
                            .unwrap_or_default(),
                    );
                }
                let is_teamless_source = teams.source_teams.is_empty();
                let has_consumer_team_filter =
                    teams.allow_consumer_teams.is_some() || !teams.allow_global_consumers;
                let mut filtered = Vec::new();
                for dag_id in dags {
                    let consumer_team = dag_teams.get(&dag_id).cloned().flatten();
                    let producer_pass = match &consumer_team {
                        None => true,
                        Some(_) if is_teamless_source => false,
                        Some(team) if teams.source_teams.contains(team) => true,
                        Some(_) => allow_producer_teams.get(&dag_id).is_some_and(|allowed| {
                            allowed.iter().any(|team| teams.source_teams.contains(team))
                        }),
                    };
                    if !producer_pass {
                        continue;
                    }
                    if has_consumer_team_filter {
                        match &consumer_team {
                            None => {
                                if !teams.allow_global_consumers {
                                    continue;
                                }
                            }
                            Some(team) if !teams.source_teams.contains(team) => {
                                if let Some(allowed) = &teams.allow_consumer_teams
                                    && !allowed.iter().any(|item| item == team)
                                {
                                    continue;
                                }
                            }
                            Some(_) => {}
                        }
                    }
                    filtered.push(dag_id);
                }
                filtered.sort();
                filtered
            }
            _ => dags,
        };
        if !dags.is_empty() {
            sqlx::query(
                r#"insert into asset_dag_run_queue (target_dag_id, asset_event_id, asset_id, created_at)
                   select unnest($1::varchar[]), $2, $3, now()
                   on conflict (target_dag_id, asset_event_id) do nothing"#,
            )
            .bind(&dags)
            .bind(id)
            .bind(asset_id)
            .execute(&mut *tx)
            .await?;
        }
    }

    tx.commit().await?;
    Ok(Some(CreatedAssetEvent {
        id,
        asset_id,
        name: asset_name,
        uri: asset_uri,
        group: asset_group,
        extra: extra.clone(),
        timestamp: isoformat_z(timestamp),
        partition_key: partition_key.map(str::to_string),
    }))
}

async fn pool() -> Result<&'static PgPool, String> {
    airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())
}

pub async fn asset_list(params: &AssetParams) -> Result<AssetCollection, String> {
    asset_list_scoped(params, None).await
}

pub async fn asset_list_scoped(
    params: &AssetParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<AssetCollection, String> {
    let pool = pool().await?;
    assets(pool, params, readable_dags)
        .await
        .map_err(|err| err.to_string())
}

pub async fn asset_by_id(id: i32) -> Result<Option<Asset>, String> {
    let pool = pool().await?;
    asset(pool, id, None).await.map_err(|err| err.to_string())
}

pub async fn alias_list(params: &ListParams) -> Result<AssetAliasCollection, String> {
    let pool = pool().await?;
    aliases(pool, params).await.map_err(|err| err.to_string())
}

pub async fn alias_by_id(id: i32) -> Result<Option<AssetAlias>, String> {
    let pool = pool().await?;
    alias(pool, id).await.map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_route() {
        let params = parse_asset_params("").expect("defaults");
        assert_eq!(params.limit, 50);
        assert_eq!(params.offset, 0);
        assert_eq!(params.order, vec![(ASSET_PK, false)]);
        assert!(params.only_active);
        assert!(params.uri.is_empty());
        assert!(params.name_pattern.is_none());
        assert!(params.dag_ids.is_none());
    }

    #[test]
    fn limit_is_clamped_and_negatives_are_a_pydantic_422() {
        assert_eq!(
            parse_asset_params("limit=500&offset=3")
                .expect("clamped")
                .limit,
            100
        );
        assert_eq!(
            parse_asset_params("limit=18446744073709551616")
                .expect("clamped")
                .limit,
            100
        );
        assert_eq!(parse_asset_params("limit=0").expect("ok").limit, 0);

        let err = parse_asset_params("offset=-1").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"greater_than_equal","loc":["query","offset"],"msg":"Input should be greater than or equal to 0","input":"-1","ctx":{"ge":0}}]}"#
        );
        let err = parse_asset_params("limit=abc").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"int_parsing","loc":["query","limit"],"msg":"Input should be a valid integer, unable to parse string as an integer","input":"abc"}]}"#
        );
    }

    #[test]
    fn ordering_follows_the_allow_list_and_appends_the_primary_key() {
        assert_eq!(
            parse_asset_params("order_by=-name").expect("ok").order,
            vec![("a.name", true), ("a.id", true)]
        );
        assert_eq!(
            parse_asset_params("order_by=updated_at&order_by=name")
                .expect("ok")
                .order,
            vec![("a.updated_at", false), ("a.name", false), ("a.id", false)]
        );
        // The primary key is already present: no duplicate.
        assert_eq!(
            parse_asset_params("order_by=id&order_by=-name")
                .expect("ok")
                .order,
            vec![("a.id", false), ("a.name", true)]
        );

        let err = parse_asset_params("order_by=group").expect_err("disallowed");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'group' is disallowed or the attribute does not exist on the model"}"#
        );
    }

    #[test]
    fn too_many_ordering_terms_is_a_400_with_the_python_repr() {
        let query = (0..MAX_ORDER_BY + 1)
            .map(|_| "order_by=id")
            .collect::<Vec<_>>()
            .join("&");
        let err = parse_asset_params(&query).expect_err("too many");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with more than 10 parameters is not allowed. Provided: ['id', 'id', 'id', 'id', 'id', 'id', 'id', 'id', 'id', 'id', 'id']"}"#
        );
    }

    #[test]
    fn uri_is_exact_and_repeatable() {
        let params = parse_asset_params("uri=s3://a&uri=s3://b").expect("ok");
        assert_eq!(params.uri, vec!["s3://a".to_string(), "s3://b".to_string()]);
        assert_eq!(
            parse_asset_params("uri=s3%3A%2F%2Fa%20b").expect("ok").uri,
            vec!["s3://a b".to_string()]
        );
        // An empty value is still an equality (`FilterParam` skips only an empty list).
        assert_eq!(
            parse_asset_params("uri=").expect("ok").uri,
            vec!["".to_string()]
        );
    }

    #[test]
    fn patterns_split_on_pipe_and_alias_tilde() {
        let params = parse_asset_params("name_pattern=a|b").expect("ok");
        assert_eq!(
            params.name_pattern,
            Some(vec!["a".to_string(), "b".to_string()])
        );

        let params = parse_asset_params("name_pattern=~&uri_pattern=~").expect("ok");
        assert_eq!(params.name_pattern, Some(vec!["%".to_string()]));
        assert_eq!(params.uri_pattern, Some(vec!["%".to_string()]));

        let params = parse_asset_params("name_pattern=&uri_pattern=").expect("ok");
        assert_eq!(params.name_pattern, Some(vec!["".to_string()]));

        let params =
            parse_asset_params("name_prefix_pattern=~&uri_prefix_pattern=test_").expect("ok");
        assert_eq!(params.name_prefix_pattern, Some(vec!["".to_string()]));
        assert_eq!(params.uri_prefix_pattern, Some(vec!["test_".to_string()]));

        // `|` with only empty alternatives falls back to the whole value as one term.
        let params = parse_asset_params("name_pattern=%7C").expect("ok");
        assert_eq!(params.name_pattern, Some(vec!["|".to_string()]));
    }

    #[test]
    fn unreadable_dag_ids_leave_the_filter_but_never_lift_it() {
        let parse = || parse_asset_params("dag_ids=a,hidden").expect("parses");
        let readable = HashSet::from(["a".to_string()]);

        let mut params = parse();
        params.keep_readable_dag_ids(Some(&readable));
        assert_eq!(params.dag_ids, Some(vec!["a".to_string()]));

        // Only hidden ids: the filter stays and matches nothing.
        let mut params = parse();
        params.keep_readable_dag_ids(Some(&HashSet::new()));
        assert_eq!(params.dag_ids, Some(Vec::new()));

        let mut params = parse();
        params.keep_readable_dag_ids(None);
        assert_eq!(params.dag_ids.map(|ids| ids.len()), Some(2));
    }

    #[test]
    fn dag_ids_accept_comma_and_repetition() {
        assert_eq!(
            parse_asset_params("dag_ids=a,b").expect("ok").dag_ids,
            Some(vec!["a".to_string(), "b".to_string()])
        );
        assert_eq!(
            parse_asset_params("dag_ids=a&dag_ids=b")
                .expect("ok")
                .dag_ids,
            Some(vec!["a".to_string(), "b".to_string()])
        );
        // A single value without a comma stays one element, spaces included.
        assert_eq!(
            parse_asset_params("dag_ids=a,%20b").expect("ok").dag_ids,
            Some(vec!["a".to_string(), " b".to_string()])
        );
        assert_eq!(
            parse_asset_params("dag_ids=").expect("ok").dag_ids,
            Some(vec!["".to_string()])
        );
    }

    #[test]
    fn only_active_defaults_true_and_accepts_pydantic_booleans() {
        assert!(
            parse_asset_params("only_active=true")
                .expect("ok")
                .only_active
        );
        assert!(!parse_asset_params("only_active=0").expect("ok").only_active);
        assert!(
            !parse_asset_params("only_active=OFF")
                .expect("ok")
                .only_active
        );

        let err = parse_asset_params("only_active=nope").expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"bool_parsing","loc":["query","only_active"],"msg":"Input should be a valid boolean, unable to interpret input","input":"nope"}]}"#
        );
    }

    #[test]
    fn alias_params_have_their_own_allow_list() {
        let params = parse_alias_params("").expect("defaults");
        assert_eq!(params.limit, 50);
        assert_eq!(params.offset, 0);
        assert_eq!(params.order, vec![(ALIAS_PK, false)]);

        assert_eq!(
            parse_alias_params("order_by=-name&limit=2")
                .expect("ok")
                .order,
            vec![("name", true), ("id", true)]
        );
        let err = parse_alias_params("order_by=group").expect_err("disallowed");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with 'group' is disallowed or the attribute does not exist on the model"}"#
        );
    }

    #[test]
    fn where_clause_renders_the_filters_in_route_order() {
        let params = parse_asset_params(
            "only_active=false&name_pattern=a|b&name_prefix_pattern=test_&uri=s3://x\
             &uri_pattern=c&uri_prefix_pattern=d&dag_ids=one,two",
        )
        .expect("ok");
        let (sql, binds) = asset_where(&params);
        assert_eq!(
            sql,
            "true and (a.name ilike $1 or a.name ilike $2) \
             and a.name >= $3 and a.name < $4 and left(a.name, 4) = $5 \
             and a.uri = any($6) \
             and a.uri ilike $7 \
             and a.uri >= $8 and a.uri < $9 and left(a.uri, 1) = $10 \
             and (exists (select 1 from dag_schedule_asset_reference s \
             where s.asset_id = a.id and s.dag_id = any($11)) \
             or exists (select 1 from task_outlet_asset_reference o \
             where o.asset_id = a.id and o.dag_id = any($11)) \
             or exists (select 1 from task_inlet_asset_reference i \
             where i.asset_id = a.id and i.dag_id = any($11)))"
        );
        assert_eq!(
            binds,
            vec![
                Bind::Text("%a%".to_string()),
                Bind::Text("%b%".to_string()),
                Bind::Text("test".to_string()),
                Bind::Text("tesu".to_string()),
                Bind::Text("test".to_string()),
                Bind::Texts(vec!["s3://x".to_string()]),
                Bind::Text("%c%".to_string()),
                Bind::Text("d".to_string()),
                Bind::Text("e".to_string()),
                Bind::Text("d".to_string()),
                Bind::Texts(vec!["one".to_string(), "two".to_string()]),
            ]
        );
    }

    #[test]
    fn only_active_uses_asset_active_and_prefix_tilde_matches_everything() {
        let (sql, binds) = asset_where(&parse_asset_params("").expect("ok"));
        assert_eq!(
            sql,
            "true and exists (select 1 from asset_active aa where aa.name = a.name and aa.uri = a.uri)"
        );
        assert!(binds.is_empty());

        let (sql, binds) = asset_where(&parse_asset_params("only_active=false").expect("ok"));
        assert_eq!(sql, "true");
        assert!(binds.is_empty());

        let (sql, binds) = asset_where(
            &parse_asset_params("only_active=false&name_prefix_pattern=~").expect("ok"),
        );
        assert_eq!(sql, "true and a.name is not null");
        assert!(binds.is_empty());
    }

    #[test]
    fn empty_collections_keep_the_envelope_order() {
        assert_eq!(
            AssetCollection {
                assets: Vec::new(),
                total_entries: 0,
            }
            .to_json(),
            r#"{"assets":[],"total_entries":0}"#
        );
        assert_eq!(
            AssetAliasCollection {
                asset_aliases: Vec::new(),
                total_entries: 0,
            }
            .to_json(),
            r#"{"asset_aliases":[],"total_entries":0}"#
        );
        assert_eq!(
            QueuedEventCollection {
                queued_events: Vec::new(),
                total_entries: 0,
            }
            .to_json(),
            r#"{"queued_events":[],"total_entries":0}"#
        );
    }

    #[test]
    fn queued_event_fields_follow_the_datamodel() {
        let event = QueuedEvent {
            dag_id: "d".to_string(),
            asset_id: 1,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            dag_display_name: "D".to_string(),
        };
        assert_eq!(
            serde_json::to_string(&event).expect("serialises"),
            r#"{"dag_id":"d","asset_id":1,"created_at":"2026-01-01T00:00:00Z","dag_display_name":"D"}"#
        );
    }

    #[test]
    fn asset_not_found_is_the_routes_404_detail() {
        assert_eq!(
            asset_not_found(7),
            r#"{"detail":"The Asset with ID: `7` was not found"}"#
        );
    }

    #[test]
    fn before_is_optional_and_parsed_like_the_strict_timezone_parser() {
        assert_eq!(parse_before("").expect("absent"), None);
        assert_eq!(parse_before("limit=2&order_by=id").expect("absent"), None);
        assert_eq!(
            parse_before("before=2026-11-19T17%3A16%3A21Z")
                .expect("rfc 3339")
                .map(isoformat_z),
            Some("2026-11-19T17:16:21Z".to_string())
        );
        assert_eq!(
            parse_before("before=2026-11-19T17:16:21.277462%2B00:00")
                .expect("offset")
                .map(isoformat_z),
            Some("2026-11-19T17:16:21.277462Z".to_string())
        );
        assert_eq!(
            parse_before("before=2026-11-19%2017:16:21")
                .expect("naive")
                .map(isoformat_z),
            Some("2026-11-19T17:16:21Z".to_string())
        );
        assert_eq!(
            parse_before("before=2026-11-19")
                .expect("date")
                .map(isoformat_z),
            Some("2026-11-19T00:00:00Z".to_string())
        );

        let err = parse_before("before=nope").expect_err("invalid");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Invalid datetime: 'nope'. Please check the date parameter have this value."}"#
        );
        let err = parse_before("before=").expect_err("empty is not absent");
        assert_eq!(
            err.body(),
            r#"{"detail":"Invalid datetime: ''. Please check the date parameter have this value."}"#
        );
    }

    #[test]
    fn asset_events_is_refused_with_a_501() {
        let err = asset_events_not_ported();
        assert_eq!(err.status(), 501);
        assert!(
            err.body()
                .starts_with(r#"{"detail":"GET /api/v2/assets/events is not ported"#)
        );
    }

    #[test]
    fn asset_field_and_nested_order_matches_the_datamodel() {
        let asset = Asset {
            id: 1,
            name: "n".to_string(),
            uri: "u".to_string(),
            group: "asset".to_string(),
            extra: serde_json::json!({"hi": "bye"}),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
            scheduled_dags: vec![DagScheduleAssetReference {
                dag_id: "d".to_string(),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
                team_name: None,
            }],
            producing_tasks: vec![TaskOutletAssetReference {
                dag_id: "d".to_string(),
                task_id: "t".to_string(),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
                team_name: None,
            }],
            consuming_tasks: vec![TaskInletAssetReference {
                dag_id: "d".to_string(),
                task_id: "t".to_string(),
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
            }],
            aliases: vec![AssetAlias {
                id: 2,
                name: "a".to_string(),
                group: "asset".to_string(),
            }],
            watchers: vec![AssetWatcher {
                name: "w".to_string(),
                trigger_id: 3,
                created_date: "2026-01-01T00:00:00Z".to_string(),
            }],
            last_asset_event: LastAssetEvent {
                id: None,
                timestamp: None,
            },
        };
        assert_eq!(
            serde_json::to_string(&asset).expect("serialises"),
            concat!(
                r#"{"id":1,"name":"n","uri":"u","group":"asset","extra":{"hi":"bye"},"#,
                r#""created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z","#,
                r#""scheduled_dags":[{"dag_id":"d","created_at":"2026-01-01T00:00:00Z","#,
                r#""updated_at":"2026-01-01T00:00:00Z","team_name":null}],"#,
                r#""producing_tasks":[{"dag_id":"d","task_id":"t","created_at":"2026-01-01T00:00:00Z","#,
                r#""updated_at":"2026-01-01T00:00:00Z","team_name":null}],"#,
                r#""consuming_tasks":[{"dag_id":"d","task_id":"t","created_at":"2026-01-01T00:00:00Z","#,
                r#""updated_at":"2026-01-01T00:00:00Z"}],"#,
                r#""aliases":[{"id":2,"name":"a","group":"asset"}],"#,
                r#""watchers":[{"name":"w","trigger_id":3,"created_date":"2026-01-01T00:00:00Z"}],"#,
                r#""last_asset_event":{"id":null,"timestamp":null}}"#
            )
        );
    }

    #[test]
    fn ui_sorting_allows_group_and_the_last_event_and_defaults_to_it() {
        assert_eq!(
            parse_ui_asset_params("").expect("defaults").order,
            vec![("last_event.\"timestamp\"", true), ("a.id", true)]
        );
        assert_eq!(
            parse_ui_asset_params("order_by=group&order_by=name")
                .expect("ok")
                .order,
            vec![("a.\"group\"", false), ("a.name", false), ("a.id", false)]
        );
        assert_eq!(
            parse_ui_asset_params("order_by=last_asset_event_timestamp")
                .expect("ok")
                .order,
            vec![("last_event.\"timestamp\"", false), ("a.id", false)]
        );
        // The public route keeps its primary-key default and rejects `group`.
        assert!(parse_asset_params("order_by=group").is_err());
    }

    #[test]
    fn ui_filters_parse_group_events_and_the_last_event_range() {
        let params = parse_ui_asset_params(
            "group_pattern=ui|other&group_prefix_pattern=u&has_events=false\
             &last_asset_event_timestamp_gte=2026-01-15T06%3A00%3A00Z\
             &last_asset_event_timestamp_lte=2026-01-15T07%3A00%3A00Z",
        )
        .expect("ok");
        assert_eq!(
            params.group_pattern,
            Some(vec!["ui".to_string(), "other".to_string()])
        );
        assert_eq!(params.group_prefix_pattern, Some(vec!["u".to_string()]));
        assert_eq!(params.has_events, Some(false));
        assert_eq!(
            params.last_asset_event_timestamp_gte,
            Some(
                DateTime::parse_from_rfc3339("2026-01-15T06:00:00Z")
                    .unwrap()
                    .to_utc()
            )
        );
        assert!(params.last_asset_event_timestamp_lte.is_some());
        assert!(parse_ui_asset_params("has_events=maybe").is_err());
        assert!(parse_ui_asset_params("last_asset_event_timestamp_gte=not-a-date").is_err());
    }

    #[test]
    fn ui_where_clauses_filter_group_events_and_the_last_event() {
        let params = parse_ui_asset_params(
            "group_pattern=ui&has_events=true&last_asset_event_timestamp_gte=2026-01-15T06%3A00%3A00Z",
        )
        .expect("ok");
        let (sql, binds) = asset_where(&params);
        assert!(sql.contains("a.\"group\" ilike $1"));
        assert!(sql.contains("exists (select 1 from asset_event e where e.asset_id = a.id)"));
        assert!(sql.contains("last_event.\"timestamp\" >= $2"));
        assert!(matches!(&binds[0], Bind::Text(value) if value == "%ui%"));
        assert!(matches!(
            &binds[1],
            Bind::Timestamp(value) if *value == DateTime::parse_from_rfc3339("2026-01-15T06:00:00Z").unwrap().to_utc()
        ));

        let (sql, _) = asset_where(&parse_ui_asset_params("has_events=false").expect("ok"));
        assert!(sql.contains("not exists (select 1 from asset_event e where e.asset_id = a.id)"));
    }

    #[test]
    fn timestamps_use_pydantics_utc_shape() {
        let at = DateTime::parse_from_rfc3339("2026-11-19T17:16:21.277462Z")
            .expect("timestamp")
            .to_utc();
        assert_eq!(isoformat_z(at), "2026-11-19T17:16:21.277462Z");
        let at = DateTime::parse_from_rfc3339("2026-11-19T17:16:21Z")
            .expect("timestamp")
            .to_utc();
        assert_eq!(isoformat_z(at), "2026-11-19T17:16:21Z");
    }
}
