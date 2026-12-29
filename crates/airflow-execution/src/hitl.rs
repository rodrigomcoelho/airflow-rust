//! `POST|GET|PATCH /execution/hitlDetails/{task_instance_id}` — the Human-in-the-loop request and
//! response the supervisor and task read.
//!
//! Sources: `execution_api/routes/hitl.py:46-179` (upsert, get, respond; error shapes and the
//! 409 on a second response), `datamodels/hitl.py:30-84` (request/response models), and
//! `models/hitl.py:60-190` (columns and `response_received`/`assigned_users` properties).

use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `HITLDetailRequest` (`datamodels/hitl.py:37-47`), `extra="forbid"`.
/// The reference model is a plain `BaseModel`, so extra keys (the SDK's `type` discriminator) are
/// ignored instead of rejected.
#[derive(Debug)]
pub struct CreateBody {
    pub ti_id: uuid::Uuid,
    pub options: Vec<String>,
    pub subject: String,
    pub body: Option<String>,
    pub defaults: Option<Vec<String>>,
    pub multiple: bool,
    pub params: Value,
    pub assigned_users: Vec<HitlUser>,
}

/// `HITLUser` (`datamodels/hitl.py:31-35`).
#[derive(Debug)]
pub struct HitlUser {
    pub id: String,
    pub name: String,
}

fn validation_error(mut errors: Vec<Value>) -> ExecutionError {
    // FastAPI prefixes the body source to every location (`loc=["body", ...]`).
    for error in &mut errors {
        let Some(object) = error.as_object_mut() else {
            continue;
        };
        let location = object.get("loc").cloned().unwrap_or(json!([]));
        let mut prefixed = vec![json!("body")];
        if let Some(items) = location.as_array() {
            prefixed.extend(items.iter().cloned());
        }
        object.insert("loc".to_string(), Value::Array(prefixed));
    }
    ExecutionError::InvalidPayload(Value::Array(errors))
}

fn missing(field: &str, input: &Value) -> Value {
    json!({"type": "missing", "loc": [field], "msg": "Field required", "input": input})
}

fn string_type(field: &str, input: &Value) -> Value {
    json!({"type": "string_type", "loc": [field], "msg": "Input should be a valid string", "input": input})
}

impl CreateBody {
    /// `HITLDetailRequest` validation in pydantic's field order and error shapes
    /// (`datamodels/hitl.py:37-47`): every field is checked and all errors are returned at once.
    pub fn parse(body: &Value) -> Result<Self, ExecutionError> {
        let Some(object) = body.as_object() else {
            return Err(validation_error(vec![json!({
                "type": "model_attributes_type",
                "loc": [],
                "msg": "Input should be a valid dictionary or object to extract fields from",
                "input": body,
            })]));
        };
        let mut errors = Vec::new();

        let ti_id = match object.get("ti_id") {
            None => {
                errors.push(missing("ti_id", body));
                uuid::Uuid::nil()
            }
            Some(Value::String(text)) => match parse_uuid(text) {
                Ok(id) => id,
                Err(reason) => {
                    errors.push(json!({
                        "type": "uuid_parsing",
                        "loc": ["ti_id"],
                        "msg": format!("Input should be a valid UUID, {reason}"),
                        "input": text,
                        "ctx": {"error": reason},
                    }));
                    uuid::Uuid::nil()
                }
            },
            Some(other) => {
                errors.push(json!({
                    "type": "uuid_type",
                    "loc": ["ti_id"],
                    "msg": "UUID input should be a string, bytes or UUID object",
                    "input": other,
                }));
                uuid::Uuid::nil()
            }
        };

        let mut options = Vec::new();
        match object.get("options") {
            None => errors.push(missing("options", body)),
            Some(Value::Array(items)) => {
                let mut valid = true;
                for (index, item) in items.iter().enumerate() {
                    match item.as_str() {
                        Some(text) => options.push(text.to_string()),
                        None => {
                            valid = false;
                            errors.push(json!({
                                "type": "string_type",
                                "loc": ["options", index],
                                "msg": "Input should be a valid string",
                                "input": item,
                            }));
                        }
                    }
                }
                if valid && items.is_empty() {
                    errors.push(json!({
                        "type": "too_short",
                        "loc": ["options"],
                        "msg": "List should have at least 1 item after validation, not 0",
                        "input": items,
                        "ctx": {"field_type": "List", "min_length": 1, "actual_length": 0},
                    }));
                }
            }
            Some(other) => errors.push(json!({
                "type": "list_type",
                "loc": ["options"],
                "msg": "Input should be a valid list",
                "input": other,
            })),
        }

        let subject = match object.get("subject") {
            None => {
                errors.push(missing("subject", body));
                String::new()
            }
            Some(Value::String(text)) => text.clone(),
            Some(other) => {
                errors.push(string_type("subject", other));
                String::new()
            }
        };

        let body_text = match object.get("body") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) => Some(text.clone()),
            Some(other) => {
                errors.push(string_type("body", other));
                None
            }
        };

        let defaults = match object.get("defaults") {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) => {
                let mut values = Vec::new();
                for (index, item) in items.iter().enumerate() {
                    match item.as_str() {
                        Some(text) => values.push(text.to_string()),
                        None => errors.push(json!({
                            "type": "string_type",
                            "loc": ["defaults", index],
                            "msg": "Input should be a valid string",
                            "input": item,
                        })),
                    }
                }
                Some(values)
            }
            Some(other) => {
                errors.push(json!({
                    "type": "list_type",
                    "loc": ["defaults"],
                    "msg": "Input should be a valid list",
                    "input": other,
                }));
                None
            }
        };

        let multiple = match object.get("multiple") {
            None => false,
            Some(value) => match lax_bool(value) {
                Ok(flag) => flag,
                Err(kind) => {
                    let msg = if kind == "bool_parsing" {
                        "Input should be a valid boolean, unable to interpret input"
                    } else {
                        "Input should be a valid boolean"
                    };
                    errors.push(json!({
                        "type": kind,
                        "loc": ["multiple"],
                        "msg": msg,
                        "input": value,
                    }));
                    false
                }
            },
        };

        let params = match object.get("params") {
            None => json!({}),
            Some(value @ Value::Object(_)) => value.clone(),
            Some(other) => {
                errors.push(json!({
                    "type": "dict_type",
                    "loc": ["params"],
                    "msg": "Input should be a valid dictionary",
                    "input": other,
                }));
                json!({})
            }
        };

        let mut assigned_users = Vec::new();
        match object.get("assigned_users") {
            None => {}
            Some(Value::Array(items)) => {
                for (index, item) in items.iter().enumerate() {
                    let Some(user) = item.as_object() else {
                        errors.push(json!({
                            "type": "model_attributes_type",
                            "loc": ["assigned_users", index],
                            "msg": "Input should be a valid dictionary or object to extract fields from",
                            "input": item,
                        }));
                        continue;
                    };
                    let id = match user.get("id") {
                        None => {
                            errors.push(missing_member("id", index, item));
                            String::new()
                        }
                        Some(Value::String(text)) => text.clone(),
                        Some(other) => {
                            errors.push(json!({
                                "type": "string_type",
                                "loc": ["assigned_users", index, "id"],
                                "msg": "Input should be a valid string",
                                "input": other,
                            }));
                            String::new()
                        }
                    };
                    let name = match user.get("name") {
                        None => {
                            errors.push(missing_member("name", index, item));
                            String::new()
                        }
                        Some(Value::String(text)) => text.clone(),
                        Some(other) => {
                            errors.push(json!({
                                "type": "string_type",
                                "loc": ["assigned_users", index, "name"],
                                "msg": "Input should be a valid string",
                                "input": other,
                            }));
                            String::new()
                        }
                    };
                    assigned_users.push(HitlUser { id, name });
                }
            }
            Some(other) => errors.push(json!({
                "type": "list_type",
                "loc": ["assigned_users"],
                "msg": "Input should be a valid list",
                "input": other,
            })),
        }

        if !errors.is_empty() {
            return Err(validation_error(errors));
        }
        Ok(Self {
            ti_id,
            options,
            subject,
            body: body_text,
            defaults,
            multiple,
            params,
            assigned_users,
        })
    }
}

fn missing_member(field: &str, index: usize, input: &Value) -> Value {
    json!({
        "type": "missing",
        "loc": ["assigned_users", index, field],
        "msg": "Field required",
        "input": input,
    })
}

/// Pydantic's lax bool: real booleans, 0/1 integers and the usual words. The error kind is
/// `bool_parsing` for a value of an accepted shape that cannot be read, `bool_type` otherwise.
pub(crate) fn lax_bool(value: &Value) -> Result<bool, &'static str> {
    match value {
        Value::Bool(flag) => Ok(*flag),
        Value::Number(number) => match number.as_i64() {
            Some(0) => Ok(false),
            Some(1) => Ok(true),
            _ => Err("bool_parsing"),
        },
        Value::String(text) => match text.to_ascii_lowercase().as_str() {
            "0" | "off" | "f" | "false" | "n" | "no" => Ok(false),
            "1" | "on" | "t" | "true" | "y" | "yes" => Ok(true),
            _ => Err("bool_parsing"),
        },
        _ => Err("bool_type"),
    }
}

/// Pydantic's UUID parsing message for the common failures.
fn parse_uuid(text: &str) -> Result<uuid::Uuid, String> {
    if let Some((index, character)) = text
        .char_indices()
        .find(|(_, character)| !character.is_ascii_hexdigit() && *character != '-')
    {
        return Err(format!("invalid character: found `{character}` at {index}"));
    }
    let groups: Vec<&str> = text.split('-').collect();
    if groups.len() > 1 {
        const EXPECTED: [usize; 5] = [8, 4, 4, 4, 12];
        if groups.len() != EXPECTED.len() {
            return Err(format!(
                "invalid group count: expected {}, found {}",
                EXPECTED.len(),
                groups.len()
            ));
        }
        for (index, (group, expected)) in groups.iter().zip(EXPECTED).enumerate() {
            if group.len() != expected {
                return Err(format!(
                    "invalid group length in group {index}: expected {expected}, found {}",
                    group.len()
                ));
            }
        }
    }
    uuid::Uuid::parse_str(text).map_err(|_| format!("invalid length: found {}", text.len()))
}

fn detail_not_found() -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": "HITLDetail not found. This happens most likely due to clearing task instance before receiving response.",
    }))
}

fn request_json(row: &sqlx::postgres::PgRow) -> Result<Value, sqlx::Error> {
    let assignees: Option<Value> = row.try_get("assignees")?;
    Ok(json!({
        "ti_id": row.try_get::<uuid::Uuid, _>("ti_id")?.to_string(),
        "options": row.try_get::<Value, _>("options")?,
        "subject": row.try_get::<String, _>("subject")?,
        "body": row.try_get::<Option<String>, _>("body")?,
        "defaults": row.try_get::<Option<Value>, _>("defaults")?,
        "multiple": row.try_get::<Option<bool>, _>("multiple")?.unwrap_or(false),
        "params": row.try_get::<Option<Value>, _>("params")?.unwrap_or_else(|| json!({})),
        "assigned_users": assignees.unwrap_or_else(|| json!([])),
    }))
}

fn response_json(row: &sqlx::postgres::PgRow) -> Result<Value, sqlx::Error> {
    let responded_by: Option<Value> = row.try_get("responded_by")?;
    Ok(json!({
        "response_received": row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("responded_at")?.is_some(),
        "responded_by_user": responded_by,
        "responded_at": crate::port::isoformat_utc(row.try_get("responded_at")?),
        "chosen_options": row.try_get::<Option<Value>, _>("chosen_options")?.unwrap_or_else(|| json!([])),
        "params_input": row.try_get::<Option<Value>, _>("params_input")?.unwrap_or_else(|| json!({})),
    }))
}

/// `upsert_hitl_detail` (`routes/hitl.py:53-108`): refresh the request part; a previous response is
/// dropped because a retry re-runs the operator.
pub async fn create(
    pool: &PgPool,
    ti_id: &str,
    body: &CreateBody,
) -> Result<Value, ExecutionError> {
    let id = uuid::Uuid::parse_str(ti_id).map_err(|_| detail_not_found())?;
    if body.options.is_empty() {
        return Err(ExecutionError::Unprocessable(
            "options must not be empty".to_string(),
        ));
    }
    let assignees = Value::Array(
        body.assigned_users
            .iter()
            .map(|user| json!({"id": user.id, "name": user.name}))
            .collect(),
    );
    let mut tx = pool.begin().await?;
    // Same lock order as the park transition and the Core API response path (TaskInstance, then
    // hitl_detail), so a response landing between the read and the write cannot survive the
    // rewrite (`routes/hitl.py:97-101`).
    sqlx::query("select id from task_instance where id = $1 for update")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("select ti_id from hitl_detail where ti_id = $1 for update")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        r#"
        insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params,
                                 assignees, created_at, params_input)
        values ($1, $2, $3, $4, $5, $6, $7, $8, now(), '{}'::json)
        on conflict (ti_id) do update
           set options = excluded.options, subject = excluded.subject, body = excluded.body,
               defaults = excluded.defaults, multiple = excluded.multiple,
               params = excluded.params, assignees = excluded.assignees,
               created_at = excluded.created_at,
               responded_by = null, responded_at = null, chosen_options = null,
               params_input = '{}'::json
        "#,
    )
    .bind(id)
    .bind(json!(body.options))
    .bind(&body.subject)
    .bind(&body.body)
    .bind(body.defaults.as_ref().map(|defaults| json!(defaults)))
    .bind(body.multiple)
    .bind(&body.params)
    .bind(&assignees)
    .execute(&mut *tx)
    .await?;
    let row = sqlx::query(
        "select ti_id, options, subject, body, defaults, multiple, params, assignees from hitl_detail where ti_id = $1",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(request_json(&row)?)
}

/// `get_hitl_detail` (`routes/hitl.py:163-179`): the response part.
pub async fn get(pool: &PgPool, ti_id: &str) -> Result<Value, ExecutionError> {
    let Ok(id) = uuid::Uuid::parse_str(ti_id) else {
        return Err(detail_not_found());
    };
    let row = sqlx::query(
        "select responded_at, responded_by, chosen_options, params_input from hitl_detail where ti_id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(detail_not_found)?;
    Ok(response_json(&row)?)
}

/// The locked response columns the `awaiting_input` park reads (`routes/task_instances.py:1012-1042`).
pub(crate) struct LockedResponse {
    pub(crate) responded_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) chosen_options: Option<Value>,
    pub(crate) params_input: Option<Value>,
    pub(crate) responded_by: Option<Value>,
}

/// Locks the detail row after the task instance, the reference's fixed order. `of=hitl_detail`
/// is required: the model eager-joins the task instance, and Postgres rejects `FOR UPDATE` on the
/// nullable side of an outer join.
pub(crate) async fn lock_response(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ti_id: uuid::Uuid,
) -> Result<Option<LockedResponse>, sqlx::Error> {
    let Some(row) = sqlx::query(
        r#"
        select responded_at, chosen_options, params_input, responded_by
          from hitl_detail
         where ti_id = $1
           for update of hitl_detail
        "#,
    )
    .bind(ti_id)
    .fetch_optional(&mut **transaction)
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(LockedResponse {
        responded_at: row.try_get("responded_at")?,
        chosen_options: row.try_get("chosen_options")?,
        params_input: row.try_get("params_input")?,
        responded_by: row.try_get("responded_by")?,
    }))
}

/// `HITLDetail.as_resume_event_payload` (`models/hitl.py:181-199`) in the SDK serde form the
/// scheduler's HITL sweep already stores.
pub(crate) fn resume_event(response: &LockedResponse) -> Value {
    let defaulted = |value: Option<Value>, default: Value| match value {
        Some(Value::Null) | None => default,
        Some(value) => value,
    };
    json!({
        "chosen_options": defaulted(response.chosen_options.clone(), json!([])),
        "params_input": defaulted(response.params_input.clone(), json!({})),
        "responded_at": serde_datetime(response.responded_at.unwrap_or_else(chrono::Utc::now)),
        "responded_by_user": response.responded_by,
        "timedout": false,
    })
}

/// The SDK serde form of an aware UTC datetime (`serde/serializers/datetime.py:51-60`), as in
/// `airflow-scheduler`'s HITL sweep, so the worker's `deserialize` reads a `datetime` back.
fn serde_datetime(at: chrono::DateTime<chrono::Utc>) -> Value {
    let timestamp = at.timestamp() as f64 + f64::from(at.timestamp_subsec_micros()) / 1_000_000.0;
    json!({
        "__classname__": "datetime.datetime",
        "__version__": 2,
        "__data__": {
            "timestamp": timestamp,
            "tz": {
                "__classname__": "builtins.tuple",
                "__version__": 1,
                "__data__": ["UTC", "pendulum.tz.timezone.FixedTimezone", 1, true],
            },
        },
    })
}

/// `update_hitl_detail` (`routes/hitl.py:123-160`): one response per detail; a second is a 409.
pub async fn respond(
    pool: &PgPool,
    ti_id: &str,
    chosen_options: &[String],
    params_input: &Value,
) -> Result<Value, ExecutionError> {
    let Ok(id) = uuid::Uuid::parse_str(ti_id) else {
        return Err(detail_not_found());
    };
    if chosen_options.is_empty() {
        return Err(ExecutionError::Unprocessable(
            "chosen_options must not be empty".to_string(),
        ));
    }
    let updated = sqlx::query(
        r#"
        update hitl_detail
           set responded_by = null, responded_at = now(), chosen_options = $2,
               params_input = $3
         where ti_id = $1 and responded_at is null
        "#,
    )
    .bind(id)
    .bind(json!(chosen_options))
    .bind(params_input)
    .execute(pool)
    .await?
    .rows_affected();
    if updated == 0 {
        let exists: bool =
            sqlx::query_scalar("select exists(select 1 from hitl_detail where ti_id = $1)")
                .bind(id)
                .fetch_one(pool)
                .await?;
        if !exists {
            return Err(detail_not_found());
        }
        return Err(ExecutionError::Conflict(json!(format!(
            "Human-in-the-loop detail for Task Instance with id {id} already exists."
        ))));
    }
    let row = sqlx::query(
        "select responded_at, responded_by, chosen_options, params_input from hitl_detail where ti_id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(response_json(&row)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_request_body_is_validated_like_the_reference() {
        let err = CreateBody::parse(&json!({
            "ti_id": "not-a-uuid",
            "options": [],
            "subject": 1,
            "params": [],
            "assigned_users": [{"id": 1}],
        }))
        .expect_err("invalid");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            concat!(
                r#"{"detail":[{"type":"uuid_parsing","loc":["body","ti_id"],"msg":"Input should be a valid UUID, invalid character: found `n` at 0","input":"not-a-uuid","ctx":{"error":"invalid character: found `n` at 0"}},"#,
                r#"{"type":"too_short","loc":["body","options"],"msg":"List should have at least 1 item after validation, not 0","input":[],"ctx":{"field_type":"List","min_length":1,"actual_length":0}},"#,
                r#"{"type":"string_type","loc":["body","subject"],"msg":"Input should be a valid string","input":1},"#,
                r#"{"type":"dict_type","loc":["body","params"],"msg":"Input should be a valid dictionary","input":[]},"#,
                r#"{"type":"string_type","loc":["body","assigned_users",0,"id"],"msg":"Input should be a valid string","input":1},"#,
                r#"{"type":"missing","loc":["body","assigned_users",0,"name"],"msg":"Field required","input":{"id":1}}"#,
                r#"]}"#,
            )
        );
    }

    #[test]
    fn a_valid_request_body_keeps_its_fields() {
        let body = CreateBody::parse(&json!({
            "ti_id": "0199c1f0-0000-7000-8000-000000000001",
            "options": ["approve", "reject"],
            "subject": "Review",
            "multiple": true,
            "params": {"limit": 2},
            "assigned_users": [{"id": "u1", "name": "User One"}],
        }))
        .expect("valid");
        assert_eq!(body.options.len(), 2);
        assert!(body.multiple);
        assert_eq!(body.params, json!({"limit": 2}));
        assert_eq!(body.assigned_users[0].name, "User One");
    }

    #[test]
    fn uuid_errors_name_the_character_the_length_or_the_group() {
        assert_eq!(
            parse_uuid("not-a-uuid").expect_err("invalid"),
            "invalid character: found `n` at 0"
        );
        assert_eq!(
            parse_uuid("abc").expect_err("short"),
            "invalid length: found 3"
        );
        assert_eq!(
            parse_uuid("0199c1f0-0000-7000-8000-0000").expect_err("group"),
            "invalid group length in group 4: expected 12, found 4"
        );
        assert_eq!(
            parse_uuid("0199c1f00000-7000-8000-000000000001").expect_err("count"),
            "invalid group count: expected 5, found 4"
        );
        assert!(parse_uuid("0199c1f0-0000-7000-8000-000000000001").is_ok());
    }

    #[test]
    fn a_lax_bool_takes_words_and_numbers() {
        for (value, expected) in [
            (json!(true), true),
            (json!("true"), true),
            (json!("YES"), true),
            (json!(1), true),
            (json!(0), false),
            (json!("off"), false),
        ] {
            assert_eq!(lax_bool(&value).expect("bool"), expected, "{value}");
        }
        assert_eq!(lax_bool(&json!("maybe")), Err("bool_parsing"));
        assert_eq!(lax_bool(&json!(2)), Err("bool_parsing"));
        assert_eq!(lax_bool(&json!([])), Err("bool_type"));
    }
}
