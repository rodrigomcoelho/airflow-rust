//! REST bulk writes: the shared `BulkBody` envelope, the Dag families' services and their
//! FastAPI/pydantic-shaped errors (`core_api/datamodels/common.py:244-377`,
//! `services/public/{common,dags,dag_run,task_instances}.py`, `core_api/security.py:900-1220`).

use crate::dag_list::{prefix_upper, strip_trailing_non_alnum};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};

use crate::api_error::{
    ApiError, as_bool, bool_error, extra_errors, field_error, missing_field, model_error,
    parse_body, string_too_long, unprocessable,
};

// ---------------------------------------------------------------------------------------------
// Response DTOs (`datamodels/common.py:339-377`)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkActionError {
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
}

impl BulkActionError {
    pub fn new(error: impl Into<String>, status_code: u16) -> Self {
        Self {
            error: error.into(),
            status_code: Some(status_code),
        }
    }

    pub fn without_status(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            status_code: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkActionResult {
    pub success: Vec<String>,
    pub errors: Vec<BulkActionError>,
}

/// `BulkResponse`: every action field is serialized, absent ones as `null`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BulkEnvelope {
    pub create: Option<BulkActionResult>,
    pub update: Option<BulkActionResult>,
    pub delete: Option<BulkActionResult>,
}

impl BulkEnvelope {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("BulkEnvelope always serialises")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    Create,
    Update,
    Delete,
}

impl ActionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ActionKind::Create => "create",
            ActionKind::Update => "update",
            ActionKind::Delete => "delete",
        }
    }

    fn result_mut(self, envelope: &mut BulkEnvelope) -> &mut BulkActionResult {
        let slot = match self {
            ActionKind::Create => &mut envelope.create,
            ActionKind::Update => &mut envelope.update,
            ActionKind::Delete => &mut envelope.delete,
        };
        slot.get_or_insert_with(BulkActionResult::default)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnExistence {
    #[default]
    Fail,
    Skip,
    Overwrite,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnNonExistence {
    #[default]
    Fail,
    Skip,
}

/// One validated action of `BulkBody`, entities still raw for the route's entity parser.
#[derive(Debug, Clone)]
pub struct RawBulkAction {
    pub index: usize,
    pub action: ActionKind,
    pub action_on_existence: OnExistence,
    pub action_on_non_existence: OnNonExistence,
    pub update_mask: Option<Vec<String>>,
    pub entities: Option<Vec<Value>>,
    pub entities_error: Option<Value>,
    pub tail_errors: Vec<Value>,
}

impl RawBulkAction {
    pub fn entity_prefix(&self, entity_index: usize) -> Vec<Value> {
        vec![
            json!("actions"),
            json!(self.index),
            json!(self.action.as_str()),
            json!("entities"),
            json!(entity_index),
        ]
    }
}

#[derive(Debug, Clone)]
pub enum RawBulkItem {
    Invalid { error: Value },
    Action(RawBulkAction),
}

#[derive(Debug, Clone, Default)]
pub struct BulkBodyParts {
    pub top_errors: Vec<Value>,
    pub actions: Vec<RawBulkItem>,
}

// ---------------------------------------------------------------------------------------------
// Python repr helpers used in error details
// ---------------------------------------------------------------------------------------------

fn python_escape(text: &str, single: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\'' if single => out.push_str("\\'"),
            '"' if !single => out.push_str("\\\""),
            other => out.push(other),
        }
    }
    out
}

pub fn python_str(text: &str) -> String {
    let single = !(text.contains('\'') && !text.contains('"'));
    let quote = if single { '\'' } else { '"' };
    format!("{quote}{}{quote}", python_escape(text, single))
}

pub fn python_set(items: &BTreeSet<String>) -> String {
    let entries: Vec<String> = items.iter().map(|item| python_str(item)).collect();
    format!("{{{}}}", entries.join(", "))
}

fn python_list_strings(items: &BTreeSet<String>) -> String {
    let entries: Vec<String> = items.iter().map(|item| python_str(item)).collect();
    format!("[{}]", entries.join(", "))
}

fn python_tuple(key: &(String, String)) -> String {
    format!("({}, {})", python_str(&key.0), python_str(&key.1))
}

fn python_list_tuples(keys: &BTreeSet<(String, String)>) -> String {
    let entries: Vec<String> = keys.iter().map(python_tuple).collect();
    format!("[{}]", entries.join(", "))
}

fn error_msg(error: &ApiError) -> String {
    match error {
        ApiError::BadRequest(detail)
        | ApiError::NotFound(detail)
        | ApiError::UnsupportedMedia(detail)
        | ApiError::NotPorted(detail)
        | ApiError::Internal(detail) => detail.clone(),
        ApiError::NotFoundValue(value) => python_value_str(value),
        ApiError::Unprocessable(value) | ApiError::Conflict(value) => python_value_str(value),
    }
}

/// Python `str()` for the small JSON shapes FastAPI puts in `detail` (strings, lists/tuples).
fn python_value_str(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Array(items) => {
            let entries: Vec<String> = items.iter().map(python_value_repr).collect();
            if entries.len() == 1 {
                format!("({},)", entries[0])
            } else {
                format!("[{}]", entries.join(", "))
            }
        }
        other => python_value_repr(other),
    }
}

fn python_value_repr(value: &Value) -> String {
    match value {
        Value::String(text) => python_str(text),
        Value::Array(items) => {
            let entries: Vec<String> = items.iter().map(python_value_repr).collect();
            format!("[{}]", entries.join(", "))
        }
        Value::Object(map) => {
            let entries: Vec<String> = map
                .iter()
                .map(|(key, value)| format!("{}: {}", python_str(key), python_value_repr(value)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        }
        other => other.to_string(),
    }
}

// ---------------------------------------------------------------------------------------------
// BulkBody envelope parsing
// ---------------------------------------------------------------------------------------------

pub fn shift_locs(errors: &mut [Value], prefix: &[Value]) {
    for error in errors {
        if let Some(loc) = error.get_mut("loc").and_then(Value::as_array_mut) {
            let mut next = vec![json!("body")];
            next.extend(prefix.iter().cloned());
            if loc.len() > 1 {
                next.extend(loc.iter().skip(1).cloned());
            }
            *loc = next;
        }
    }
}

/// Parse the `BulkBody` envelope without aborting on action/entity errors, so callers can merge
/// entity errors in pydantic's field order (entities before `update_mask` / `action_on_*`).
pub fn parse_bulk_body(bytes: &[u8]) -> Result<BulkBodyParts, ApiError> {
    let body = parse_body(bytes)?;
    let mut top_errors = Vec::new();
    let actions = match body.get("actions") {
        None => {
            top_errors.push(missing_field("actions", &body));
            None
        }
        Some(Value::Array(items)) => Some(items.clone()),
        Some(value) => {
            top_errors.push(field_error(
                "list_type",
                "actions",
                "Input should be a valid list",
                value,
            ));
            None
        }
    };
    top_errors.extend(extra_errors(&body, &["actions"]));
    let mut parsed = Vec::new();
    if let Some(items) = actions {
        for (index, item) in items.iter().enumerate() {
            let action = match item
                .as_object()
                .and_then(|map| map.get("action"))
                .and_then(Value::as_str)
            {
                Some("create") => ActionKind::Create,
                Some("update") => ActionKind::Update,
                Some("delete") => ActionKind::Delete,
                _ => {
                    parsed.push(RawBulkItem::Invalid {
                        error: json!({
                            "type": "bulk_action_invalid",
                            "loc": ["body", "actions", index],
                            "msg": "Each entry needs an 'action' of 'create', 'delete', 'update'",
                            "input": item,
                        }),
                    });
                    continue;
                }
            };
            let map = item.as_object().expect("action is an object");
            let known: &[&str] = match action {
                ActionKind::Create => &["action", "entities", "action_on_existence"],
                ActionKind::Update => &[
                    "action",
                    "entities",
                    "update_mask",
                    "action_on_non_existence",
                ],
                ActionKind::Delete => &["action", "entities", "action_on_non_existence"],
            };
            let mut tail_errors = Vec::new();
            let (entities, entities_error) = match map.get("entities") {
                None => (None, Some(missing_field("entities", map))),
                Some(Value::Array(items)) => (Some(items.clone()), None),
                Some(value) => (
                    None,
                    Some(field_error(
                        "list_type",
                        "entities",
                        "Input should be a valid list",
                        value,
                    )),
                ),
            };
            let update_mask = if action == ActionKind::Update {
                match map.get("update_mask") {
                    None | Some(Value::Null) => None,
                    Some(Value::Array(items)) => {
                        let mut mask = Vec::new();
                        for (entry_index, entry) in items.iter().enumerate() {
                            match entry.as_str() {
                                Some(text) => mask.push(text.to_string()),
                                None => tail_errors.push(json!({
                                    "type": "string_type",
                                    "loc": ["body", "update_mask", entry_index],
                                    "msg": "Input should be a valid string",
                                    "input": entry,
                                })),
                            }
                        }
                        Some(mask)
                    }
                    Some(value) => {
                        tail_errors.push(field_error(
                            "list_type",
                            "update_mask",
                            "Input should be a valid list",
                            value,
                        ));
                        None
                    }
                }
            } else {
                None
            };
            let action_on_existence = if action == ActionKind::Create {
                match enum_value(
                    map.get("action_on_existence"),
                    "action_on_existence",
                    &["fail", "skip", "overwrite"],
                    &mut tail_errors,
                ) {
                    "skip" => OnExistence::Skip,
                    "overwrite" => OnExistence::Overwrite,
                    _ => OnExistence::Fail,
                }
            } else {
                OnExistence::Fail
            };
            let action_on_non_existence = if action != ActionKind::Create {
                match enum_value(
                    map.get("action_on_non_existence"),
                    "action_on_non_existence",
                    &["fail", "skip"],
                    &mut tail_errors,
                ) {
                    "skip" => OnNonExistence::Skip,
                    _ => OnNonExistence::Fail,
                }
            } else {
                OnNonExistence::Fail
            };
            tail_errors.extend(extra_errors(map, known));
            let prefix = vec![json!("actions"), json!(index), json!(action.as_str())];
            shift_locs(&mut tail_errors, &prefix);
            let entities_error = entities_error.map(|error| {
                let mut one = [error];
                shift_locs(&mut one, &prefix);
                one[0].clone()
            });
            parsed.push(RawBulkItem::Action(RawBulkAction {
                index,
                action,
                action_on_existence,
                action_on_non_existence,
                update_mask,
                entities,
                entities_error,
                tail_errors,
            }));
        }
    }
    Ok(BulkBodyParts {
        top_errors,
        actions: parsed,
    })
}

fn duplicated(mut errors: Vec<Value>) -> ApiError {
    let copy = errors.clone();
    errors.extend(copy);
    unprocessable(errors)
}

fn enum_expected(allowed: &[&str]) -> String {
    if allowed.len() == 1 {
        format!("'{}'", allowed[0])
    } else {
        let head = allowed[..allowed.len() - 1]
            .iter()
            .map(|item| format!("'{item}'"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{head} or '{}'", allowed[allowed.len() - 1])
    }
}

fn enum_error(name: &str, allowed: &[&str], input: &Value) -> Value {
    let expected = enum_expected(allowed);
    let mut error = field_error("enum", name, &format!("Input should be {expected}"), input);
    error["ctx"] = json!({ "expected": expected });
    error
}

fn enum_value<'a>(
    value: Option<&'a Value>,
    name: &str,
    allowed: &[&'a str],
    errors: &mut Vec<Value>,
) -> &'a str {
    match value {
        None => allowed[0],
        Some(Value::String(text)) => match allowed.iter().copied().find(|item| item == text) {
            Some(found) => found,
            None => {
                errors.push(enum_error(name, allowed, value.unwrap_or(&Value::Null)));
                allowed[0]
            }
        },
        Some(other) => {
            errors.push(enum_error(name, allowed, other));
            allowed[0]
        }
    }
}

fn pydantic_enum<'a>(
    value: Option<&'a Value>,
    name: &str,
    allowed: &[&'a str],
    errors: &mut Vec<Value>,
) -> Option<&'a str> {
    match value {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => match allowed.iter().copied().find(|item| item == text) {
            Some(found) => Some(found),
            None => {
                errors.push(enum_error(name, allowed, value.unwrap_or(&Value::Null)));
                None
            }
        },
        Some(other) => {
            errors.push(enum_error(name, allowed, other));
            None
        }
    }
}

fn text_field(
    map: &Map<String, Value>,
    name: &str,
    required: bool,
    max_len: Option<usize>,
    errors: &mut Vec<Value>,
) -> Option<String> {
    match map.get(name) {
        None if required => {
            errors.push(missing_field(name, map));
            None
        }
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => {
            if max_len.is_some_and(|max| text.chars().count() > max) {
                errors.push(string_too_long(name, text, max_len.unwrap_or_default()));
                None
            } else {
                Some(text.clone())
            }
        }
        Some(other) => {
            errors.push(field_error(
                "string_type",
                name,
                "Input should be a valid string",
                other,
            ));
            None
        }
    }
}

fn bool_field(map: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> bool {
    match map.get(name) {
        None => false,
        Some(Value::Null) => {
            errors.push(field_error(
                "bool_type",
                name,
                "Input should be a valid boolean",
                &Value::Null,
            ));
            false
        }
        Some(value) => match as_bool(value) {
            Some(flag) => flag,
            None => {
                errors.push(bool_error(name, value));
                false
            }
        },
    }
}

// ---------------------------------------------------------------------------------------------
// PATCH /api/v2/dags/bulk (`BulkDagService`)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct DagBulkEntity {
    pub dag_id: String,
    pub scheduling_state: String,
}

#[derive(Debug, Clone)]
pub struct DagBulkAction {
    pub action: ActionKind,
    pub action_on_existence: OnExistence,
    pub action_on_non_existence: OnNonExistence,
    pub entities: Vec<DagBulkEntity>,
}

fn parse_bulk_dag_entity(value: &Value, errors: &mut Vec<Value>) -> Option<DagBulkEntity> {
    let Value::Object(map) = value else {
        errors.push(json!({
            "type": "model_attributes_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary or object to extract fields from",
            "input": value,
        }));
        return None;
    };
    let mut entity_errors = Vec::new();
    let is_paused = match map.get("is_paused") {
        None | Some(Value::Null) => None,
        Some(value) => match as_bool(value) {
            Some(flag) => Some(flag),
            None => {
                entity_errors.push(bool_error("is_paused", value));
                None
            }
        },
    };
    let scheduling_state = match map.get("scheduling_state") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if ["active", "draining", "paused"].contains(&text.as_str()) => {
            Some(text.clone())
        }
        Some(other) => {
            entity_errors.push(enum_error(
                "scheduling_state",
                &["active", "draining", "paused"],
                other,
            ));
            None
        }
    };
    let dag_id = text_field(map, "dag_id", true, None, &mut entity_errors);
    entity_errors.extend(extra_errors(
        map,
        &["dag_id", "is_paused", "scheduling_state"],
    ));
    let provided = usize::from(is_paused.is_some()) + usize::from(scheduling_state.is_some());
    if entity_errors.is_empty() && provided != 1 {
        entity_errors.push(model_error(
            "Exactly one of `is_paused` or `scheduling_state` must be provided",
            value,
            false,
        ));
    }
    if !entity_errors.is_empty() {
        errors.extend(entity_errors);
        return None;
    }
    let state = if let Some(state) = scheduling_state {
        state
    } else if is_paused == Some(true) {
        "paused".to_string()
    } else {
        "active".to_string()
    };
    Some(DagBulkEntity {
        dag_id: dag_id?,
        scheduling_state: state,
    })
}

fn parse_dag_id_or_entity(value: &Value, errors: &mut Vec<Value>) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        _ => parse_bulk_dag_entity(value, errors).map(|entity| entity.dag_id),
    }
}

pub fn parse_bulk_dags(bytes: &[u8]) -> Result<Vec<DagBulkAction>, ApiError> {
    let parts = parse_bulk_body(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (index, entity) in list.iter().enumerate() {
                let mut entity_errors = Vec::new();
                if action == ActionKind::Delete {
                    if let Some(id) = parse_dag_id_or_entity(entity, &mut entity_errors) {
                        entities.push(DagBulkEntity {
                            dag_id: id,
                            scheduling_state: "active".to_string(),
                        });
                    }
                } else if let Some(parsed) = parse_bulk_dag_entity(entity, &mut entity_errors) {
                    entities.push(parsed);
                }
                let prefix = raw.entity_prefix(index);
                shift_locs(&mut entity_errors, &prefix);
                action_errors.extend(entity_errors);
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(DagBulkAction {
            action,
            action_on_existence: raw.action_on_existence,
            action_on_non_existence: raw.action_on_non_existence,
            entities,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        return Err(duplicated(errors));
    }
    Ok(actions)
}

pub async fn execute_bulk_dags(
    pool: &PgPool,
    actions: &[DagBulkAction],
) -> Result<BulkEnvelope, ApiError> {
    let mut envelope = BulkEnvelope::default();
    // One transaction for the request, as the reference's session: a database error writes nothing.
    let mut tx = pool.begin().await?;
    for action in actions {
        match action.action {
            ActionKind::Create => {
                action
                    .action
                    .result_mut(&mut envelope)
                    .errors
                    .push(BulkActionError::new(
                        "Dags bulk create is not supported.",
                        405,
                    ));
            }
            ActionKind::Delete => {
                action
                    .action
                    .result_mut(&mut envelope)
                    .errors
                    .push(BulkActionError::new(
                        "Dags bulk delete is not supported. Use the delete Dag endpoint instead.",
                        405,
                    ));
            }
            ActionKind::Update => {
                let mut order: Vec<String> = Vec::new();
                let mut by_id: HashMap<String, &DagBulkEntity> = HashMap::new();
                for entity in &action.entities {
                    if !by_id.contains_key(&entity.dag_id) {
                        order.push(entity.dag_id.clone());
                    }
                    by_id.insert(entity.dag_id.clone(), entity);
                }
                if by_id.is_empty() {
                    continue;
                }
                let mut found: BTreeMap<String, String> = BTreeMap::new();
                let ids: Vec<String> = by_id.keys().cloned().collect();
                let rows = sqlx::query(
                    "select dag_id, is_paused, is_draining from dag where dag_id = any($1)",
                )
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await
                .map_err(|err| ApiError::Internal(err.to_string()))?;
                for row in &rows {
                    let dag_id: String = row
                        .try_get("dag_id")
                        .map_err(|err| ApiError::Internal(err.to_string()))?;
                    let is_paused: bool = row.try_get("is_paused").unwrap_or(false);
                    let is_draining: bool = row.try_get("is_draining").unwrap_or(false);
                    let state = if is_paused {
                        "paused"
                    } else if is_draining {
                        "draining"
                    } else {
                        "active"
                    };
                    found.insert(dag_id, state.to_string());
                }
                let not_found: BTreeSet<String> = by_id
                    .keys()
                    .filter(|id| !found.contains_key(*id))
                    .cloned()
                    .collect();
                let result = action.action.result_mut(&mut envelope);
                if action.action_on_non_existence == OnNonExistence::Fail && !not_found.is_empty() {
                    result.errors.push(BulkActionError::new(
                        format!(
                            "The Dags with these ids: {} were not found",
                            python_list_strings(&not_found)
                        ),
                        404,
                    ));
                    continue;
                }
                for dag_id in &order {
                    if action.action_on_non_existence == OnNonExistence::Skip
                        && !found.contains_key(dag_id)
                    {
                        continue;
                    }
                    let Some(entity) = by_id.get(dag_id) else {
                        continue;
                    };
                    if !found.contains_key(dag_id) {
                        continue;
                    }
                    let is_paused = entity.scheduling_state == "paused";
                    let is_draining = entity.scheduling_state == "draining";
                    sqlx::query(
                        "update dag set is_paused = $2, is_draining = $3 where dag_id = $1",
                    )
                    .bind(dag_id)
                    .bind(is_paused)
                    .bind(is_draining)
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| ApiError::Internal(err.to_string()))?;
                    result.success.push(dag_id.clone());
                }
            }
        }
    }
    tx.commit().await?;
    Ok(envelope)
}

// ---------------------------------------------------------------------------------------------
// PATCH /api/v2/dags (patch multiple by filters)
// ---------------------------------------------------------------------------------------------

pub struct PatchDagsQuery {
    pub update_mask: Option<Vec<String>>,
    pub limit: i64,
    pub offset: i64,
    pub tags: Vec<String>,
    pub tags_match_mode: Option<String>,
    pub owners: Vec<String>,
    pub dag_id_pattern: Option<String>,
    pub dag_id_prefix_pattern: Option<String>,
    pub exclude_stale: bool,
    pub paused: Option<bool>,
}

pub fn parse_patch_dags_query(query: &str) -> Result<PatchDagsQuery, ApiError> {
    let pairs = crate::query::pairs(query);
    let mut errors = Vec::new();
    let mut update_mask = Vec::new();
    for (key, value) in &pairs {
        if key == "update_mask" {
            update_mask.push(value.clone());
        }
    }
    let mut limit = 50_i64;
    if let Some(raw) = crate::query::last(&pairs, "limit") {
        match raw.parse::<i64>() {
            Ok(value) if value >= 0 => limit = value.min(100),
            Ok(_) => errors.push(crate::query::greater_than_equal("limit", raw, 0)),
            Err(_) => errors.push(crate::query::int_parsing("limit", raw)),
        }
    }
    let mut offset = 0_i64;
    if let Some(raw) = crate::query::last(&pairs, "offset") {
        match raw.parse::<i64>() {
            Ok(value) if value >= 0 => offset = value,
            Ok(_) => errors.push(crate::query::greater_than_equal("offset", raw, 0)),
            Err(_) => errors.push(crate::query::int_parsing("offset", raw)),
        }
    }
    let mut tags = Vec::new();
    let mut tags_match_mode = None;
    let mut owners = Vec::new();
    let mut dag_id_pattern = None;
    let mut dag_id_prefix_pattern = None;
    let mut exclude_stale = true;
    let mut paused = None;
    for (key, value) in &pairs {
        match key.as_str() {
            "tags" => tags.push(value.clone()),
            "tags_match_mode" => {
                if value == "any" || value == "all" {
                    tags_match_mode = Some(value.clone());
                } else {
                    errors.push(crate::query::QueryParamError::new(
                        "tags_match_mode",
                        value.clone(),
                        "Input should be 'any' or 'all'",
                        "literal_error",
                    ));
                }
            }
            "owners" => owners.push(value.clone()),
            "dag_id_pattern" => dag_id_pattern = Some(value.clone()),
            "dag_id_prefix_pattern" => dag_id_prefix_pattern = Some(value.clone()),
            "exclude_stale" => match crate::query::bool_value(value) {
                Some(flag) => exclude_stale = flag,
                None => errors.push(crate::query::bool_parsing("exclude_stale", value)),
            },
            "paused" => match crate::query::bool_value(value) {
                Some(flag) => paused = Some(flag),
                None => errors.push(crate::query::bool_parsing("paused", value)),
            },
            "limit" | "offset" | "update_mask" => {}
            _ => {}
        }
    }
    if !errors.is_empty() {
        return Err(ApiError::Unprocessable(
            errors.iter().map(|error| error.to_json()).collect(),
        ));
    }
    Ok(PatchDagsQuery {
        update_mask: (!update_mask.is_empty()).then_some(update_mask),
        limit,
        offset,
        tags,
        tags_match_mode,
        owners,
        dag_id_pattern,
        dag_id_prefix_pattern,
        exclude_stale,
        paused,
    })
}

pub async fn execute_patch_dags(
    pool: &PgPool,
    bytes: &[u8],
    query: &PatchDagsQuery,
    editable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<String, ApiError> {
    let body = crate::dags_write::parse_patch(bytes)?;
    // `DAGPatchBody` validates the complete body before the handler's update_mask check.
    crate::dags_write::single_state(&body, Value::Object(body.raw.clone()), false)?;
    let state = match &query.update_mask {
        Some(mask) => {
            if mask.len() != 1 || !crate::dags_write::PATCH_FIELDS.contains(&mask[0].as_str()) {
                return Err(ApiError::BadRequest(
                    "Only one of `is_paused` or `scheduling_state` can be updated through the REST API"
                        .to_string(),
                ));
            }
            let filtered = crate::dags_write::filtered(&body, mask);
            let partial = crate::dags_write::PatchBody {
                is_paused: filtered.get("is_paused").and_then(as_bool),
                scheduling_state: filtered
                    .get("scheduling_state")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                present: filtered.keys().cloned().collect(),
                raw: filtered,
            };
            crate::dags_write::single_state(&partial, Value::Object(partial.raw.clone()), true)?
        }
        None => crate::dags_write::single_state(&body, Value::Object(body.raw.clone()), false)?,
    };
    let mut clauses: Vec<String> = Vec::new();
    let mut binds: Vec<Value> = Vec::new();
    if query.exclude_stale {
        clauses.push("is_stale != true".to_string());
    }
    if let Some(paused) = query.paused {
        binds.push(Value::Bool(paused));
        clauses.push(format!("is_paused = ${}", binds.len()));
    }
    match &query.dag_id_pattern {
        None => {
            // `_SearchParam(skip_none=False)` stringifies None and matches `%None%`.
            clauses.push("dag_id ilike '%None%'".to_string());
        }
        Some(pattern) => {
            let transformed = if pattern == "~" {
                "%"
            } else {
                pattern.as_str()
            };
            if transformed.contains('|') {
                let terms: Vec<String> = transformed
                    .split('|')
                    .map(str::trim)
                    .filter(|term| !term.is_empty())
                    .map(|term| format!("%{term}%"))
                    .collect();
                if !terms.is_empty() {
                    let mut parts = Vec::new();
                    for term in terms {
                        binds.push(Value::String(term));
                        parts.push(format!("dag_id ilike ${}", binds.len()));
                    }
                    clauses.push(format!("({})", parts.join(" or ")));
                }
            } else {
                binds.push(Value::String(format!("%{transformed}%")));
                clauses.push(format!("dag_id ilike ${}", binds.len()));
            }
        }
    }
    if let Some(prefix) = &query.dag_id_prefix_pattern {
        let transformed = if prefix == "~" { "" } else { prefix.as_str() };
        if transformed.is_empty() {
            clauses.push("dag_id is not null".to_string());
        } else if transformed.contains('|') {
            let terms: Vec<String> = transformed
                .split('|')
                .map(str::trim)
                .filter(|term| !term.is_empty())
                .map(str::to_string)
                .collect();
            if !terms.is_empty() {
                let mut parts = Vec::new();
                for term in terms {
                    let lower = strip_trailing_non_alnum(&term);
                    let upper = prefix_upper(&term);
                    add_prefix_clause(&mut parts, &mut binds, lower, upper.as_deref());
                }
                clauses.push(format!("({})", parts.join(" or ")));
            }
        } else {
            let lower = strip_trailing_non_alnum(transformed);
            let upper = prefix_upper(transformed);
            if lower.is_empty() {
                clauses.push("dag_id is not null".to_string());
            } else {
                let mut parts = Vec::new();
                add_prefix_clause(&mut parts, &mut binds, lower, upper.as_deref());
                clauses.push(parts.join(" and "));
            }
        }
    }
    if !query.tags.is_empty() {
        let operator = if query.tags_match_mode.as_deref() == Some("all") {
            " and "
        } else {
            " or "
        };
        let mut parts = Vec::new();
        for tag in &query.tags {
            binds.push(Value::String(tag.clone()));
            let param = binds.len();
            parts.push(format!(
                "exists (select 1 from dag_tag dt where dt.dag_id = dag.dag_id and dt.name = ${param})"
            ));
        }
        clauses.push(format!("({})", parts.join(operator)));
    }
    if !query.owners.is_empty() {
        let mut parts = Vec::new();
        for owner in &query.owners {
            let escaped = escape_like(owner);
            binds.push(Value::String(format!("%{escaped}%")));
            parts.push(format!("owners ilike ${} escape '\\'", binds.len()));
        }
        clauses.push(format!("({})", parts.join(" or ")));
    }
    if let Some(editable) = editable_dags {
        let ids: Vec<String> = editable.iter().cloned().collect();
        binds.push(Value::Array(ids.into_iter().map(Value::String).collect()));
        clauses.push(format!("dag_id = any(${})", binds.len()));
    }
    let where_clause = if clauses.is_empty() {
        String::new()
    } else {
        format!(" where {}", clauses.join(" and "))
    };
    let count_sql = format!("select count(*) from dag{where_clause}");
    let mut count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql));
    for bind in &binds {
        count = match bind {
            Value::String(text) => count.bind(text),
            Value::Bool(flag) => count.bind(*flag),
            Value::Array(items) => count.bind(
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>(),
            ),
            _ => count,
        };
    }
    let total_entries: i64 = count
        .fetch_one(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    let update_ids_sql = format!("select dag_id from dag{where_clause}");
    let mut select_ids = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(update_ids_sql));
    for bind in &binds {
        select_ids = match bind {
            Value::String(text) => select_ids.bind(text),
            Value::Bool(flag) => select_ids.bind(*flag),
            Value::Array(items) => select_ids.bind(
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>(),
            ),
            _ => select_ids,
        };
    }
    let update_ids: Vec<String> = select_ids
        .fetch_all(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    // The reference reads the page before the update: a `paused` filter may not match after it.
    let page_query = format!(
        "{} {where_clause} limit ${} offset ${}",
        crate::dag_list::DAG_SELECT,
        binds.len() + 1,
        binds.len() + 2
    );
    let mut page = sqlx::query(sqlx::AssertSqlSafe(page_query));
    for bind in &binds {
        page = match bind {
            Value::String(text) => page.bind(text),
            Value::Bool(flag) => page.bind(*flag),
            Value::Array(items) => page.bind(
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>(),
            ),
            _ => page,
        };
    }
    let page_ids = page
        .bind(query.limit)
        .bind(query.offset)
        .fetch_all(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?
        .iter()
        .map(|row| row.try_get::<String, _>("dag_id"))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    sqlx::query("update dag set is_paused = $2, is_draining = $3 where dag_id = any($1)")
        .bind(&update_ids)
        .bind(state == "paused")
        .bind(state == "draining")
        .execute(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    let rows_query = format!(
        "{} where dag_id = any($1) order by array_position($1, dag_id::text)",
        crate::dag_list::DAG_SELECT
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(rows_query))
        .bind(&page_ids)
        .fetch_all(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    let mut tags = HashMap::new();
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.try_get::<String, _>("dag_id").ok())
        .collect();
    if !ids.is_empty() {
        let tag_rows = sqlx::query("select dag_id, name from dag_tag where dag_id = any($1)")
            .bind(&ids)
            .fetch_all(pool)
            .await
            .map_err(|err| ApiError::Internal(err.to_string()))?;
        for row in &tag_rows {
            let dag_id: String = row
                .try_get("dag_id")
                .map_err(|err| ApiError::Internal(err.to_string()))?;
            tags.entry(dag_id)
                .or_insert_with(Vec::new)
                .push(crate::dag_list::DagTag {
                    name: row
                        .try_get("name")
                        .map_err(|err| ApiError::Internal(err.to_string()))?,
                    dag_id: row
                        .try_get("dag_id")
                        .map_err(|err| ApiError::Internal(err.to_string()))?,
                    dag_display_name: String::new(),
                });
        }
        for group in tags.values_mut() {
            group.sort_by(|a: &crate::dag_list::DagTag, b| a.name.cmp(&b.name));
        }
    }
    let secret =
        crate::dag_list::signing_secret().map_err(|err| ApiError::Internal(err.to_string()))?;
    let mut dags = Vec::with_capacity(rows.len());
    for row in &rows {
        let dag_id: String = row
            .try_get("dag_id")
            .map_err(|err| ApiError::Internal(err.to_string()))?;
        let dag_tags = tags.remove(&dag_id).unwrap_or_default();
        dags.push(
            crate::dag_list::build_dag(row, dag_tags, &secret)
                .map_err(|err| ApiError::Internal(err.to_string()))?,
        );
    }
    let collection = crate::dag_list::DagCollection {
        dags,
        total_entries,
    };
    Ok(collection.to_json())
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn add_prefix_clause(
    parts: &mut Vec<String>,
    binds: &mut Vec<Value>,
    lower: &str,
    upper: Option<&str>,
) {
    if lower.is_empty() {
        parts.push("dag_id is not null".to_string());
        return;
    }
    binds.push(Value::String(lower.to_string()));
    let lower_index = binds.len();
    parts.push(format!("dag_id >= ${lower_index}"));
    if let Some(upper) = upper {
        binds.push(Value::String(upper.to_string()));
        parts.push(format!("dag_id < ${}", binds.len()));
    }
    parts.push(format!(
        "substr(dag_id, 1, {}) = ${lower_index}",
        lower.chars().count(),
    ));
}

// ---------------------------------------------------------------------------------------------
// PATCH /api/v2/dags/{dag_id}/dagRuns (`BulkDagRunService`)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct DagRunBulkEntity {
    pub dag_run_id: String,
    pub dag_id: Option<String>,
    pub state: Option<String>,
    pub note: Option<String>,
    pub is_string: bool,
}

#[derive(Debug, Clone)]
pub struct DagRunBulkAction {
    pub action: ActionKind,
    pub action_on_existence: OnExistence,
    pub action_on_non_existence: OnNonExistence,
    pub entities: Vec<DagRunBulkEntity>,
}

fn parse_bulk_dag_run_entity(value: &Value, errors: &mut Vec<Value>) -> Option<DagRunBulkEntity> {
    let Value::Object(map) = value else {
        errors.push(json!({
            "type": "model_attributes_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary or object to extract fields from",
            "input": value,
        }));
        return None;
    };
    let mut entity_errors = Vec::new();
    let dag_run_id = text_field(map, "dag_run_id", true, None, &mut entity_errors);
    let dag_id = text_field(map, "dag_id", false, None, &mut entity_errors);
    let state = pydantic_enum(
        map.get("state"),
        "state",
        &["queued", "success", "failed"],
        &mut entity_errors,
    )
    .map(str::to_string);
    let note = text_field(map, "note", false, Some(1000), &mut entity_errors);
    entity_errors.extend(extra_errors(
        map,
        &["dag_run_id", "dag_id", "state", "note"],
    ));
    if !entity_errors.is_empty() {
        errors.extend(entity_errors);
        return None;
    }
    Some(DagRunBulkEntity {
        dag_run_id: dag_run_id?,
        dag_id,
        state,
        note,
        is_string: false,
    })
}

pub fn parse_bulk_dag_runs(bytes: &[u8]) -> Result<Vec<DagRunBulkAction>, ApiError> {
    let parts = parse_bulk_body(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (index, entity) in list.iter().enumerate() {
                let mut entity_errors = Vec::new();
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        entities.push(DagRunBulkEntity {
                            dag_run_id: text.to_string(),
                            dag_id: None,
                            state: None,
                            note: None,
                            is_string: true,
                        });
                    } else if let Some(parsed) =
                        parse_bulk_dag_run_entity(entity, &mut entity_errors)
                    {
                        entities.push(parsed);
                    }
                } else if let Some(parsed) = parse_bulk_dag_run_entity(entity, &mut entity_errors) {
                    entities.push(parsed);
                }
                let prefix = raw.entity_prefix(index);
                shift_locs(&mut entity_errors, &prefix);
                action_errors.extend(entity_errors);
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(DagRunBulkAction {
            action,
            action_on_existence: raw.action_on_existence,
            action_on_non_existence: raw.action_on_non_existence,
            entities,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        return Err(duplicated(errors));
    }
    Ok(actions)
}

fn resolved_dag_run_key(
    path_dag_id: &str,
    entity: &DagRunBulkEntity,
) -> Result<(String, String), String> {
    let dag_id = entity
        .dag_id
        .clone()
        .filter(|dag_id| !dag_id.is_empty())
        .unwrap_or_else(|| path_dag_id.to_string());
    if dag_id == "~" || entity.dag_run_id == "~" {
        let message = if entity.is_string {
            format!(
                "When using wildcard in path, dag_id must be specified in BulkDAGRunBody object, not as string for dag_run_id: {}",
                entity.dag_run_id
            )
        } else {
            format!(
                "When using wildcard in path, dag_id must be specified in request body for dag_run_id: {}",
                entity.dag_run_id
            )
        };
        return Err(message);
    }
    Ok((dag_id, entity.dag_run_id.clone()))
}

pub async fn execute_bulk_dag_runs(
    pool: &PgPool,
    path_dag_id: &str,
    actions: &[DagRunBulkAction],
    user_id: Option<&str>,
) -> Result<BulkEnvelope, ApiError> {
    let mut envelope = BulkEnvelope::default();
    // One transaction for the request, as the reference's session: a database error writes nothing.
    let mut tx = pool.begin().await?;
    let mut hooks = Vec::new();
    for action in actions {
        match action.action {
            ActionKind::Create => {
                action.action.result_mut(&mut envelope).errors.push(
                    BulkActionError::new(
                        "Dag Runs bulk create is not supported. Use the trigger Dag Run endpoint instead.",
                        405,
                    ),
                );
            }
            ActionKind::Update => {
                let result = action.action.result_mut(&mut envelope);
                let mut order: Vec<(String, String)> = Vec::new();
                let mut by_key: HashMap<(String, String), &DagRunBulkEntity> = HashMap::new();
                for entity in &action.entities {
                    if entity.is_string {
                        result.errors.push(BulkActionError::new(
                            format!(
                                "Bulk update requires a BulkDAGRunBody object, not a string for dag_run_id: {}",
                                entity.dag_run_id
                            ),
                            400,
                        ));
                        continue;
                    }
                    match resolved_dag_run_key(path_dag_id, entity) {
                        Ok(key) => {
                            if !by_key.contains_key(&key) {
                                order.push(key.clone());
                            }
                            by_key.insert(key, entity);
                        }
                        Err(message) => {
                            result.errors.push(BulkActionError::new(message, 400));
                        }
                    }
                }
                if by_key.is_empty() {
                    continue;
                }
                let mut existing: BTreeSet<(String, String)> = BTreeSet::new();
                for (dag_id, run_id) in &order {
                    let exists: bool = sqlx::query_scalar(
                        "select exists(select 1 from dag_run where dag_id = $1 and run_id = $2)",
                    )
                    .bind(dag_id)
                    .bind(run_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|err| ApiError::Internal(err.to_string()))?;
                    if exists {
                        existing.insert((dag_id.clone(), run_id.clone()));
                    }
                }
                let not_found: BTreeSet<(String, String)> = order
                    .iter()
                    .filter(|key| !existing.contains(*key))
                    .cloned()
                    .collect();
                if action.action_on_non_existence == OnNonExistence::Fail && !not_found.is_empty() {
                    result.errors.push(BulkActionError::new(
                        format!(
                            "The DagRuns with these identifiers: {} were not found",
                            python_list_tuples(&not_found)
                        ),
                        404,
                    ));
                    continue;
                }
                for key in &order {
                    if action.action_on_non_existence == OnNonExistence::Skip
                        && !existing.contains(key)
                    {
                        continue;
                    }
                    if !existing.contains(key) {
                        continue;
                    }
                    let Some(entity) = by_key.get(key) else {
                        continue;
                    };
                    let mut body = Map::new();
                    if let Some(state) = &entity.state {
                        body.insert("state".into(), json!(state));
                    }
                    if let Some(note) = &entity.note {
                        body.insert("note".into(), json!(note));
                    }
                    if !body.is_empty() {
                        let encoded = Value::Object(body).to_string();
                        match crate::dag_run_patch::write(
                            pool,
                            &mut tx,
                            &key.0,
                            &key.1,
                            encoded.as_bytes(),
                            None,
                            user_id,
                        )
                        .await
                        {
                            Ok(written) => hooks.extend(written),
                            Err(error @ ApiError::Internal(_)) => return Err(error),
                            Err(error) => {
                                let status = error.status();
                                result
                                    .errors
                                    .push(BulkActionError::new(error_msg(&error), status));
                                break;
                            }
                        }
                    }
                    result.success.push(format!("{}.{}", key.0, key.1));
                }
            }
            ActionKind::Delete => {
                let result = action.action.result_mut(&mut envelope);
                let mut keys: BTreeSet<(String, String)> = BTreeSet::new();
                for entity in &action.entities {
                    match resolved_dag_run_key(path_dag_id, entity) {
                        Ok(key) => {
                            keys.insert(key);
                        }
                        Err(message) => {
                            result.errors.push(BulkActionError::new(message, 400));
                        }
                    }
                }
                if keys.is_empty() {
                    continue;
                }
                let mut existing: BTreeSet<(String, String)> = BTreeSet::new();
                for key in &keys {
                    let exists: bool = sqlx::query_scalar(
                        "select exists(select 1 from dag_run where dag_id = $1 and run_id = $2)",
                    )
                    .bind(&key.0)
                    .bind(&key.1)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|err| ApiError::Internal(err.to_string()))?;
                    if exists {
                        existing.insert(key.clone());
                    }
                }
                let not_found: BTreeSet<(String, String)> = keys
                    .iter()
                    .filter(|key| !existing.contains(*key))
                    .cloned()
                    .collect();
                if action.action_on_non_existence == OnNonExistence::Fail && !not_found.is_empty() {
                    result.errors.push(BulkActionError::new(
                        format!(
                            "The DagRuns with these identifiers: {} were not found",
                            python_list_tuples(&not_found)
                        ),
                        404,
                    ));
                    continue;
                }
                let delete_keys: BTreeSet<(String, String)> =
                    if action.action_on_non_existence == OnNonExistence::Skip {
                        existing
                    } else {
                        keys
                    };
                for key in &delete_keys {
                    let state: Option<Option<String>> = sqlx::query_scalar(
                        "select state from dag_run where dag_id = $1 and run_id = $2",
                    )
                    .bind(&key.0)
                    .bind(&key.1)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|err| ApiError::Internal(err.to_string()))?;
                    let Some(stored_state) = state else {
                        continue;
                    };
                    let state_text = stored_state.clone().unwrap_or_else(|| "None".to_string());
                    if !matches!(
                        stored_state.as_deref(),
                        Some("queued" | "success" | "failed")
                    ) {
                        result.errors.push(BulkActionError::new(
                            format!(
                                "The DagRun with dag_id: `{}` and run_id: `{}` cannot be deleted in {} state",
                                key.0, key.1, state_text
                            ),
                            409,
                        ));
                        continue;
                    }
                    sqlx::query("delete from dag_run where dag_id = $1 and run_id = $2")
                        .bind(&key.0)
                        .bind(&key.1)
                        .execute(&mut *tx)
                        .await
                        .map_err(|err| ApiError::Internal(err.to_string()))?;
                    result.success.push(format!("{}.{}", key.0, key.1));
                }
            }
        }
    }
    tx.commit().await?;
    for hooks in hooks {
        hooks.fire().await;
    }
    Ok(envelope)
}

// ---------------------------------------------------------------------------------------------
// PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances (`BulkTaskInstanceService`)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct TaskInstanceBulkEntity {
    pub task_id: String,
    pub map_index: Option<i32>,
    pub dag_id: Option<String>,
    pub dag_run_id: Option<String>,
    pub new_state: Option<String>,
    pub region_id: Option<String>,
    pub region_index: Option<i32>,
    pub note: Option<String>,
    pub include_upstream: bool,
    pub include_downstream: bool,
    pub include_future: bool,
    pub include_past: bool,
    pub is_string: bool,
}

#[derive(Debug, Clone)]
pub struct TaskInstanceBulkAction {
    pub action: ActionKind,
    pub action_on_existence: OnExistence,
    pub action_on_non_existence: OnNonExistence,
    pub update_mask: Option<Vec<String>>,
    pub entities: Vec<TaskInstanceBulkEntity>,
}

fn parse_bulk_ti_entity(value: &Value, errors: &mut Vec<Value>) -> Option<TaskInstanceBulkEntity> {
    let Value::Object(map) = value else {
        errors.push(json!({
            "type": "model_attributes_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary or object to extract fields from",
            "input": value,
        }));
        return None;
    };
    let mut entity_errors = Vec::new();
    let new_state = match map.get("new_state") {
        None => None,
        Some(Value::Null) => {
            entity_errors.push(json!({
                "type": "value_error",
                "loc": ["body", "new_state"],
                "msg": "Value error, 'new_state' should not be empty",
                "input": null,
                "ctx": { "error": {} },
            }));
            None
        }
        Some(Value::String(text)) => {
            let lower = text.to_lowercase();
            if ["success", "failed", "skipped"].contains(&lower.as_str()) {
                Some(lower)
            } else {
                entity_errors.push(json!({
                    "type": "value_error",
                    "loc": ["body", "new_state"],
                    "msg": format!("Value error, '{lower}' is not one of ['success', 'failed', 'skipped']"),
                    "input": text,
                    "ctx": { "error": {} },
                }));
                None
            }
        }
        Some(other) => {
            entity_errors.push(crate::api_error::field_error(
                "string_type",
                "new_state",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let region_id = match map.get("region_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => match uuid::Uuid::parse_str(text) {
            Ok(id) => Some(id.to_string()),
            Err(_) => {
                entity_errors.push(crate::task_instance_patch::uuid_error(
                    "body",
                    "region_id",
                    text,
                ));
                None
            }
        },
        Some(other) => {
            entity_errors.push(field_error(
                "uuid_type",
                "region_id",
                "Input should be a valid UUID",
                other,
            ));
            None
        }
    };
    let region_index = match map.get("region_index") {
        None | Some(Value::Null) => None,
        Some(value) => crate::api_error::parse_int_value(value)
            .map(Some)
            .unwrap_or_else(|| {
                entity_errors.push(crate::api_error::int_value_error("region_index", value));
                None
            }),
    };
    let note = text_field(map, "note", false, Some(1000), &mut entity_errors);
    let include_upstream = bool_field(map, "include_upstream", &mut entity_errors);
    let include_downstream = bool_field(map, "include_downstream", &mut entity_errors);
    let include_future = bool_field(map, "include_future", &mut entity_errors);
    let include_past = bool_field(map, "include_past", &mut entity_errors);
    let task_id = text_field(map, "task_id", true, None, &mut entity_errors);
    let map_index = match map.get("map_index") {
        None | Some(Value::Null) => None,
        Some(value) => crate::api_error::parse_int_value(value)
            .map(Some)
            .unwrap_or_else(|| {
                entity_errors.push(crate::api_error::int_value_error("map_index", value));
                None
            }),
    };
    let dag_id = text_field(map, "dag_id", false, None, &mut entity_errors);
    let dag_run_id = text_field(map, "dag_run_id", false, None, &mut entity_errors);
    entity_errors.extend(extra_errors(
        map,
        &[
            "task_id",
            "map_index",
            "dag_id",
            "dag_run_id",
            "new_state",
            "region_id",
            "region_index",
            "note",
            "include_upstream",
            "include_downstream",
            "include_future",
            "include_past",
        ],
    ));
    if !entity_errors.is_empty() {
        errors.extend(entity_errors);
        return None;
    }
    Some(TaskInstanceBulkEntity {
        task_id: task_id?,
        map_index,
        dag_id,
        dag_run_id,
        new_state,
        region_id,
        region_index,
        note,
        include_upstream,
        include_downstream,
        include_future,
        include_past,
        is_string: false,
    })
}

pub fn parse_bulk_task_instances(bytes: &[u8]) -> Result<Vec<TaskInstanceBulkAction>, ApiError> {
    let parts = parse_bulk_body(bytes)?;
    let mut actions = Vec::new();
    let mut errors = Vec::new();
    for item in parts.actions {
        let raw = match item {
            RawBulkItem::Invalid { error } => {
                errors.push(error);
                continue;
            }
            RawBulkItem::Action(raw) => raw,
        };
        let action = raw.action;
        let mut entities = Vec::new();
        let mut action_errors = Vec::new();
        if let Some(error) = &raw.entities_error {
            action_errors.push(error.clone());
        }
        if let Some(list) = &raw.entities {
            for (index, entity) in list.iter().enumerate() {
                let mut entity_errors = Vec::new();
                if action == ActionKind::Delete {
                    if let Some(text) = entity.as_str() {
                        entities.push(TaskInstanceBulkEntity {
                            task_id: text.to_string(),
                            is_string: true,
                            ..TaskInstanceBulkEntity::default()
                        });
                    } else if let Some(parsed) = parse_bulk_ti_entity(entity, &mut entity_errors) {
                        entities.push(parsed);
                    }
                } else if let Some(parsed) = parse_bulk_ti_entity(entity, &mut entity_errors) {
                    entities.push(parsed);
                }
                let prefix = raw.entity_prefix(index);
                shift_locs(&mut entity_errors, &prefix);
                action_errors.extend(entity_errors);
            }
        }
        action_errors.extend(raw.tail_errors);
        errors.extend(action_errors);
        actions.push(TaskInstanceBulkAction {
            action,
            action_on_existence: raw.action_on_existence,
            action_on_non_existence: raw.action_on_non_existence,
            update_mask: raw.update_mask,
            entities,
        });
    }
    errors.extend(parts.top_errors);
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    Ok(actions)
}

fn ti_identifiers(
    path_dag_id: &str,
    path_run_id: &str,
    entity: &TaskInstanceBulkEntity,
) -> (String, String, String, Option<i32>) {
    if entity.is_string {
        return (
            path_dag_id.to_string(),
            path_run_id.to_string(),
            entity.task_id.clone(),
            None,
        );
    }
    let dag_id = entity
        .dag_id
        .clone()
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| path_dag_id.to_string());
    let run_id = entity
        .dag_run_id
        .clone()
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| path_run_id.to_string());
    (dag_id, run_id, entity.task_id.clone(), entity.map_index)
}

const SENTINEL_REGION: &str = "00000000-0000-0000-0000-000000000000";

/// `_reject_unscoped_loop_tasks`' 409 if a `(dag_id, task_id, version)` row is inside a loop group.
async fn loop_refusal(
    pool: &PgPool,
    rows: BTreeSet<(&str, &str, Option<&str>)>,
) -> Result<Option<BulkActionError>, ApiError> {
    for (dag_id, task_id, version) in rows {
        let dag = match version {
            Some(id) => crate::dependencies::serialized_by_version(pool, id)
                .await
                .map_err(ApiError::Internal)?,
            None => None,
        };
        // Without the Dag a loop cannot be ruled out, so nothing is written.
        let Some(dag) = dag else {
            return Err(ApiError::Internal(format!(
                "Serialized Dag data for '{dag_id}' is unavailable"
            )));
        };
        if crate::task_coordinates::in_loop(&dag, task_id) {
            return Ok(Some(loop_error()));
        }
    }
    Ok(None)
}

fn loop_error() -> BulkActionError {
    BulkActionError::new("Select region coordinates for loop task instances", 409)
}

/// The "all map indexes" batch of the reference: live rows of every requested Dag x run x task,
/// a wider set than the requested keys. One loop row there refuses all of them.
async fn reject_loop_batch(
    pool: &PgPool,
    conn: &mut PgConnection,
    keys: &BTreeSet<TiKey>,
) -> Result<Option<BulkActionError>, ApiError> {
    let (mut dags, mut runs, mut tasks) = (Vec::new(), Vec::new(), Vec::new());
    for key in keys {
        if let TiKey::All(dag_id, run_id, task_id) = key {
            dags.push(dag_id.as_str());
            runs.push(run_id.as_str());
            tasks.push(task_id.as_str());
        }
    }
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "select distinct ti.dag_id, ti.task_id, \
             coalesce(ti.dag_version_id, dr.created_dag_version_id)::text \
         from task_instance ti join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
         where ti.dag_id = any($1) and ti.run_id = any($2) and ti.task_id = any($3) \
           and ti.working_set and ti.region_id <> $4::uuid",
    )
    .bind(dags)
    .bind(runs)
    .bind(tasks)
    .bind(SENTINEL_REGION)
    .fetch_all(conn)
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?;
    let rows = rows
        .iter()
        .map(|(dag, task, version)| (dag.as_str(), task.as_str(), version.as_deref()))
        .collect();
    loop_refusal(pool, rows).await
}

/// The indexes of the live rows the public `map_index` names (`None`: all rows of the task, after
/// `reject_loop_batch`), as `_categorize_task_instances` reads them. The inner error is the 409 for
/// loop rows.
async fn live_rows(
    pool: &PgPool,
    conn: &mut PgConnection,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: Option<i32>,
) -> Result<Result<Vec<i32>, BulkActionError>, ApiError> {
    let internal = |error: sqlx::Error| ApiError::Internal(error.to_string());
    let public = crate::hitl::PUBLIC_MAP_INDEX;
    let rows: Vec<(i32, bool, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select ti.region_index, ti.region_id <> $5::uuid, \
             coalesce(ti.dag_version_id, dr.created_dag_version_id)::text \
         from task_instance ti join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
           and ($4::int is null or {public} = $4) \
         order by ti.region_index, ti.id"
    )))
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(map_index)
    .bind(SENTINEL_REGION)
    .fetch_all(conn)
    .await
    .map_err(internal)?;
    if map_index.is_some() {
        if rows.len() > 1 {
            return Ok(Err(loop_error()));
        }
        let regional = rows
            .iter()
            .filter(|(_, regional, _)| *regional)
            .map(|(_, _, version)| (dag_id, task_id, version.as_deref()))
            .collect();
        if let Some(error) = loop_refusal(pool, regional).await? {
            return Ok(Err(error));
        }
    }
    Ok(Ok(rows.into_iter().map(|(index, ..)| index).collect()))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum TiKey {
    All(String, String, String),
    Specific(String, String, String, i32),
}

pub async fn execute_bulk_task_instances(
    pool: &PgPool,
    path_dag_id: &str,
    path_run_id: &str,
    actions: &[TaskInstanceBulkAction],
    user_id: Option<&str>,
    authorized: &HashMap<(String, String), bool>,
) -> Result<BulkEnvelope, ApiError> {
    let mut envelope = BulkEnvelope::default();
    // One transaction for the request, as the reference's session: a database error writes nothing.
    let mut tx = pool.begin().await?;
    let mut hooks = Vec::new();
    for action in actions {
        if action.action == ActionKind::Create {
            action
                .action
                .result_mut(&mut envelope)
                .errors
                .push(BulkActionError::new(
                    "Task instances bulk create is not supported",
                    405,
                ));
            continue;
        }
        let method = if action.action == ActionKind::Delete {
            "DELETE"
        } else {
            "PUT"
        };
        let action_name = action.action.as_str();
        let result_errors_prefix = action.action;
        let mut specific_keys: BTreeSet<TiKey> = BTreeSet::new();
        let mut all_keys: BTreeSet<TiKey> = BTreeSet::new();
        let mut specific_entity_map: HashMap<TiKey, &TaskInstanceBulkEntity> = HashMap::new();
        let mut all_entity_map: HashMap<TiKey, &TaskInstanceBulkEntity> = HashMap::new();
        {
            let result = result_errors_prefix.result_mut(&mut envelope);
            for entity in &action.entities {
                let (dag_id, run_id, task_id, map_index) =
                    ti_identifiers(path_dag_id, path_run_id, entity);
                if dag_id == "~" || run_id == "~" {
                    let message = if entity.is_string {
                        format!(
                            "When using wildcard in path, dag_id and dag_run_id must be specified in BulkTaskInstanceBody object, not as string for task_id: {}",
                            entity.task_id
                        )
                    } else {
                        format!(
                            "When using wildcard in path, dag_id and dag_run_id must be specified in request body for task_id: {}",
                            entity.task_id
                        )
                    };
                    result.errors.push(BulkActionError::new(message, 400));
                    continue;
                }
                if !authorized
                    .get(&(dag_id.clone(), method.to_string()))
                    .copied()
                    .unwrap_or(false)
                {
                    result.errors.push(BulkActionError::new(
                        format!(
                            "User is not authorized to {action_name} task instances for DAG '{dag_id}'"
                        ),
                        403,
                    ));
                    continue;
                }
                match map_index {
                    Some(index) => {
                        let key = TiKey::Specific(dag_id, run_id, task_id, index);
                        specific_keys.insert(key.clone());
                        specific_entity_map.insert(key, entity);
                    }
                    None => {
                        let key = TiKey::All(dag_id, run_id, task_id);
                        all_keys.insert(key.clone());
                        all_entity_map.insert(key, entity);
                    }
                }
            }
        }
        let deleted = action.action == ActionKind::Delete;
        // Regional entities are outside the non-loop subset this port covers.
        if action
            .entities
            .iter()
            .any(|entity| entity.region_id.is_some() || entity.region_index.is_some())
        {
            action
                .action
                .result_mut(&mut envelope)
                .errors
                .push(BulkActionError::new(
                    "regional task instance bulk selection is not ported",
                    501,
                ));
            continue;
        }
        if !deleted {
            // Specific map indexes.
            if !specific_keys.is_empty() {
                let mut matched: BTreeSet<TiKey> = BTreeSet::new();
                let mut missing: Vec<(String, String, String, i32)> = Vec::new();
                let mut refused = None;
                for key in &specific_keys {
                    let TiKey::Specific(dag_id, run_id, task_id, index) = key else {
                        continue;
                    };
                    let rows = match live_rows(pool, &mut tx, dag_id, run_id, task_id, Some(*index))
                        .await?
                    {
                        Ok(rows) => rows,
                        Err(error) => {
                            refused = Some(error);
                            break;
                        }
                    };
                    if rows.is_empty() {
                        missing.push((dag_id.clone(), run_id.clone(), task_id.clone(), *index));
                    } else {
                        matched.insert(key.clone());
                    }
                }
                if let Some(error) = refused {
                    action.action.result_mut(&mut envelope).errors.push(error);
                    continue;
                }
                if action.action_on_non_existence == OnNonExistence::Fail && !missing.is_empty() {
                    missing.sort();
                    let entries: Vec<String> = missing
                        .iter()
                        .map(|key| {
                            format!(
                                "{{'dag_id': {}, 'dag_run_id': {}, 'task_id': {}, 'map_index': {}}}",
                                python_str(&key.0),
                                python_str(&key.1),
                                python_str(&key.2),
                                key.3
                            )
                        })
                        .collect();
                    action
                        .action
                        .result_mut(&mut envelope)
                        .errors
                        .push(BulkActionError::new(
                            format!(
                                "The task instances with these identifiers: [{}] were not found",
                                entries.join(", ")
                            ),
                            404,
                        ));
                    continue;
                }
                let mut abort = false;
                for key in &matched {
                    let TiKey::Specific(dag_id, run_id, task_id, index) = key else {
                        continue;
                    };
                    let Some(entity) = specific_entity_map.get(key) else {
                        continue;
                    };
                    match perform_ti_update(
                        pool,
                        &mut tx,
                        dag_id,
                        run_id,
                        task_id,
                        *index,
                        entity,
                        action.update_mask.as_deref(),
                        user_id,
                    )
                    .await
                    {
                        Ok(written) => hooks.push(written),
                        Err(error @ ApiError::Internal(_)) => return Err(error),
                        Err(error) => {
                            let status = error.status();
                            action
                                .action
                                .result_mut(&mut envelope)
                                .errors
                                .push(BulkActionError::new(error_msg(&error), status));
                            abort = true;
                            break;
                        }
                    }
                    action
                        .action
                        .result_mut(&mut envelope)
                        .success
                        .push(format!("{dag_id}.{run_id}.{task_id}[{index}]"));
                }
                if abort {
                    continue;
                }
            }
            // All map indexes.
            if !all_keys.is_empty() {
                if let Some(error) = reject_loop_batch(pool, &mut tx, &all_keys).await? {
                    action.action.result_mut(&mut envelope).errors.push(error);
                    continue;
                }
                let mut failures = Vec::new();
                for key in &all_keys {
                    let TiKey::All(dag_id, run_id, task_id) = key else {
                        continue;
                    };
                    let rows = match live_rows(pool, &mut tx, dag_id, run_id, task_id, None).await?
                    {
                        Ok(rows) => rows,
                        Err(error) => {
                            action.action.result_mut(&mut envelope).errors.push(error);
                            failures.push(());
                            break;
                        }
                    };
                    if rows.is_empty() && action.action_on_non_existence == OnNonExistence::Fail {
                        action
                            .action
                            .result_mut(&mut envelope)
                            .errors
                            .push(BulkActionError::new(
                                format!(
                                    "No task instances found for dag_id: {dag_id}, run_id: {run_id}, task_id: {task_id}"
                                ),
                                404,
                            ));
                        failures.push(());
                        break;
                    }
                    let Some(entity) = all_entity_map.get(key) else {
                        continue;
                    };
                    let mut abort = false;
                    for &index in &rows {
                        match perform_ti_update(
                            pool,
                            &mut tx,
                            dag_id,
                            run_id,
                            task_id,
                            index,
                            entity,
                            action.update_mask.as_deref(),
                            user_id,
                        )
                        .await
                        {
                            Ok(written) => hooks.push(written),
                            Err(error @ ApiError::Internal(_)) => return Err(error),
                            Err(error) => {
                                let status = error.status();
                                action
                                    .action
                                    .result_mut(&mut envelope)
                                    .errors
                                    .push(BulkActionError::new(error_msg(&error), status));
                                abort = true;
                                break;
                            }
                        }
                        action
                            .action
                            .result_mut(&mut envelope)
                            .success
                            .push(format!("{dag_id}.{run_id}.{task_id}[{index}]"));
                    }
                    if abort {
                        failures.push(());
                        break;
                    }
                }
                if !failures.is_empty() {
                    continue;
                }
            }
        } else {
            // Delete specific map indexes.
            if !specific_keys.is_empty() {
                let mut matched: BTreeSet<TiKey> = BTreeSet::new();
                let mut missing: Vec<(String, String, String, i32)> = Vec::new();
                let mut refused = None;
                for key in &specific_keys {
                    let TiKey::Specific(dag_id, run_id, task_id, index) = key else {
                        continue;
                    };
                    let rows = match live_rows(pool, &mut tx, dag_id, run_id, task_id, Some(*index))
                        .await?
                    {
                        Ok(rows) => rows,
                        Err(error) => {
                            refused = Some(error);
                            break;
                        }
                    };
                    if rows.is_empty() {
                        missing.push((dag_id.clone(), run_id.clone(), task_id.clone(), *index));
                    } else {
                        matched.insert(key.clone());
                    }
                }
                if let Some(error) = refused {
                    action.action.result_mut(&mut envelope).errors.push(error);
                    continue;
                }
                if action.action_on_non_existence == OnNonExistence::Fail && !missing.is_empty() {
                    missing.sort();
                    let entries: Vec<String> = missing
                        .iter()
                        .map(|key| {
                            format!(
                                "{{'dag_id': {}, 'dag_run_id': {}, 'task_id': {}, 'map_index': {}}}",
                                python_str(&key.0),
                                python_str(&key.1),
                                python_str(&key.2),
                                key.3
                            )
                        })
                        .collect();
                    action
                        .action
                        .result_mut(&mut envelope)
                        .errors
                        .push(BulkActionError::new(
                            format!(
                                "The task instances with these identifiers: [{}] were not found",
                                entries.join(", ")
                            ),
                            404,
                        ));
                    continue;
                }
                for key in &matched {
                    let TiKey::Specific(dag_id, run_id, task_id, index) = key else {
                        continue;
                    };
                    sqlx::query(
                        "delete from task_instance \
                         where dag_id = $1 and run_id = $2 and task_id = $3 and region_index = $4",
                    )
                    .bind(dag_id)
                    .bind(run_id)
                    .bind(task_id)
                    .bind(index)
                    .execute(&mut *tx)
                    .await
                    .map_err(|err| ApiError::Internal(err.to_string()))?;
                    action
                        .action
                        .result_mut(&mut envelope)
                        .success
                        .push(format!("{dag_id}.{run_id}.{task_id}[{index}]"));
                }
            }
            // Delete all map indexes.
            if !all_keys.is_empty() {
                if let Some(error) = reject_loop_batch(pool, &mut tx, &all_keys).await? {
                    action.action.result_mut(&mut envelope).errors.push(error);
                    continue;
                }
                for key in &all_keys {
                    let TiKey::All(dag_id, run_id, task_id) = key else {
                        continue;
                    };
                    let rows = match live_rows(pool, &mut tx, dag_id, run_id, task_id, None).await?
                    {
                        Ok(rows) => rows,
                        Err(error) => {
                            action.action.result_mut(&mut envelope).errors.push(error);
                            break;
                        }
                    };
                    if rows.is_empty() && action.action_on_non_existence == OnNonExistence::Fail {
                        action
                            .action
                            .result_mut(&mut envelope)
                            .errors
                            .push(BulkActionError::new(
                                format!(
                                    "No task instances found for dag_id: {dag_id}, run_id: {run_id}, task_id: {task_id}"
                                ),
                                404,
                            ));
                        break;
                    }
                    if !rows.is_empty() {
                        sqlx::query(
                            "delete from task_instance where dag_id = $1 and run_id = $2 and task_id = $3",
                        )
                        .bind(dag_id)
                        .bind(run_id)
                        .bind(task_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(|err| ApiError::Internal(err.to_string()))?;
                    }
                    for &index in &rows {
                        action
                            .action
                            .result_mut(&mut envelope)
                            .success
                            .push(format!("{dag_id}.{run_id}.{task_id}[{index}]"));
                    }
                }
            }
        }
    }
    tx.commit().await?;
    for written in hooks {
        written.fire().await;
    }
    Ok(envelope)
}

#[allow(clippy::too_many_arguments)]
async fn perform_ti_update(
    pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    entity: &TaskInstanceBulkEntity,
    update_mask: Option<&[String]>,
    user_id: Option<&str>,
) -> Result<crate::task_instance_patch::Written, ApiError> {
    let mut body = Map::new();
    if let Some(state) = &entity.new_state {
        body.insert("new_state".into(), json!(state));
    }
    if let Some(note) = &entity.note {
        body.insert("note".into(), json!(note));
    }
    for (flag, key) in [
        (entity.include_upstream, "include_upstream"),
        (entity.include_downstream, "include_downstream"),
        (entity.include_future, "include_future"),
        (entity.include_past, "include_past"),
    ] {
        if flag {
            body.insert(key.into(), json!(true));
        }
    }
    let encoded = Value::Object(body).to_string();
    crate::task_instance_patch::write(
        pool,
        tx,
        dag_id,
        run_id,
        task_id,
        encoded.as_bytes(),
        update_mask.map(|mask| mask.to_vec()),
        Some(map_index),
        None,
        None,
        user_id,
    )
    .await
}
