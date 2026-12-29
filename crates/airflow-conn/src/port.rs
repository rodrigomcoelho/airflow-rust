//! `GET /api/v2/pools`, `GET /api/v2/variables` and `GET /api/v2/connections`.
//!
//! Sources, under `reference/airflow/`: `airflow-core/src/airflow/api_fastapi/core_api/routes/public/
//! {pools,variables,connections}.py`, the sibling `core_api/datamodels/{pools,variables,connections}.py`,
//! `airflow-core/src/airflow/models/{pool,variable,connection,crypto}.py` and
//! `shared/secrets_masker/src/airflow_shared/secrets_masker/secrets_masker.py`. Citations below use the
//! short form of those paths.
//!
//! The pages are offset-paginated and `total_entries` is the unclamped count before the page
//! (`parameters/base.py:47,116-117`, `common/db/common.py:143`). `/api/v2/pools` and
//! `/api/v2/variables` accept repeated `order_by` and two name patterns, so `PoolListParams` and
//! `VariableListParams` bind the query exactly like FastAPI (`parameters/sort.py:64-117`);
//! connections still return the first `[api] fallback_page_limit` rows of
//! `order by <primary key>`.

use serde::Serialize;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};

pub(crate) const MASK: &str = "***";

#[derive(Debug, Serialize)]
pub struct PoolResponse {
    /// Column `pool`; the wire name comes from `serialization_alias="name"` (`datamodels/pools.py:47`).
    pub name: String,
    pub slots: i64,
    pub description: Option<String>,
    pub include_deferred: bool,
    pub occupied_slots: i64,
    pub running_slots: i64,
    pub queued_slots: i64,
    pub scheduled_slots: i64,
    pub open_slots: i64,
    pub deferred_slots: i64,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PoolCollection {
    pub pools: Vec<PoolResponse>,
    pub total_entries: i64,
}

#[derive(Debug, Serialize)]
pub struct VariableResponse {
    pub key: String,
    /// Wire name `value`: the model field `val` carries `alias="value"` (`datamodels/variables.py:37`).
    pub value: Option<String>,
    pub description: Option<String>,
    pub is_encrypted: bool,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct VariableCollection {
    pub variables: Vec<VariableResponse>,
    pub total_entries: i64,
}

#[derive(Debug, Serialize)]
pub struct ConnectionResponse {
    /// Column `conn_id` (`datamodels/connections.py:80`).
    pub connection_id: String,
    pub conn_type: String,
    pub description: Option<String>,
    pub host: Option<String>,
    pub login: Option<String>,
    /// Column `schema` (`datamodels/connections.py:85`).
    pub schema: Option<String>,
    pub port: Option<i64>,
    pub password: Option<String>,
    /// JSON text, already redacted and re-dumped (`datamodels/connections.py:112-128`).
    pub extra: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ConnectionCollection {
    pub connections: Vec<ConnectionResponse>,
    pub total_entries: i64,
}

impl PoolCollection {
    pub fn to_json(&self) -> String {
        // INFALLIBLE: strings, integers and nulls always serialise.
        serde_json::to_string(self).expect("PoolCollection always serialises")
    }
}

impl VariableCollection {
    pub fn to_json(&self) -> String {
        // INFALLIBLE: strings, integers and nulls always serialise.
        serde_json::to_string(self).expect("VariableCollection always serialises")
    }
}

impl ConnectionCollection {
    pub fn to_json(&self) -> String {
        // INFALLIBLE: strings, integers and nulls always serialise.
        serde_json::to_string(self).expect("ConnectionCollection always serialises")
    }
}

/// `[api] fallback_page_limit` clamped by `[api] maximum_page_limit` — the page a request without
/// `limit` gets (`parameters/base.py:47,116-117`).
fn api_conf(key: &str, default: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn maximum_page_limit() -> i64 {
    api_conf("AIRFLOW__API__MAXIMUM_PAGE_LIMIT", 100)
}

fn page_limit() -> i64 {
    api_conf("AIRFLOW__API__FALLBACK_PAGE_LIMIT", 50).min(maximum_page_limit())
}

fn database_error(err: sqlx::Error) -> String {
    err.to_string()
}

/// The `GET /api/v2/pools` list parameters (`routes/public/pools.py`, `parameters/base.py`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolListParams {
    /// `limit`; `None` keeps `[api] fallback_page_limit` (clamped by `[api] maximum_page_limit`).
    pub limit: Option<i64>,
    pub offset: i64,
    /// Repeated `order_by` terms; `-` is descending. Defaults to `name` ascending.
    pub order_by: Vec<String>,
    /// `pool_name_pattern`: case-insensitive substring match on the name.
    pub pool_name_pattern: Option<String>,
    /// `pool_name_prefix_pattern`: case-insensitive prefix match on the name.
    pub pool_name_prefix_pattern: Option<String>,
}

/// Python `repr()` of a list of strings, used in `SortParam`'s 400 body.
fn python_list(values: &[String]) -> String {
    let items: Vec<String> = values
        .iter()
        .map(|value| format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", items.join(", "))
}

fn too_many_order_by(order_by: &[String]) -> Option<String> {
    (order_by.len() > 10).then(|| {
        format!(
            "Ordering with more than 10 parameters is not allowed. Provided: {}",
            python_list(order_by)
        )
    })
}

/// Why a pool list query is rejected, shaped like the FastAPI answer (`ApiError` mirrors it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolListError {
    /// 400: an unknown attribute in `order_by` (`parameters/sort.py:101-106`).
    Disallowed(String),
    /// 422: a single query parameter failed validation.
    Invalid {
        field: String,
        input: String,
        message: String,
        kind: &'static str,
    },
    /// 400: both name filters at once, or a key this route does not apply.
    BadRequest(String),
}

impl PoolListError {
    pub fn status(&self) -> u16 {
        match self {
            Self::BadRequest(_) | Self::Disallowed(_) => 400,
            Self::Invalid { .. } => 422,
        }
    }

    pub fn body(&self) -> String {
        match self {
            Self::Disallowed(name) => serde_json::json!({
                "detail": format!(
                    "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                ),
            })
            .to_string(),
            Self::Invalid {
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
            Self::BadRequest(message) => serde_json::json!({ "detail": message }).to_string(),
        }
    }
}

/// The attributes the pool list accepts in `order_by` (`routes/public/pools.py:104-108`); `name`
/// is the `to_replace` alias of the `pool` column.
const POOL_ORDER_FIELDS: [&str; 3] = ["id", "pool", "name"];

impl PoolListParams {
    /// Parses the raw query string the way FastAPI binds it.
    pub fn parse(query: &str) -> Result<Self, PoolListError> {
        let mut params = Self::default();
        for pair in query
            .trim_start_matches('?')
            .split('&')
            .filter(|p| !p.is_empty())
        {
            let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(raw_key);
            let value = percent_decode(raw_value);
            match key.as_str() {
                "limit" => {
                    params.limit = Some(parse_non_negative("limit", &value)?);
                }
                "offset" => {
                    params.offset = parse_non_negative("offset", &value)?;
                }
                "order_by" => params.order_by.push(value),
                "pool_name_pattern" => params.pool_name_pattern = Some(value),
                "pool_name_prefix_pattern" => params.pool_name_prefix_pattern = Some(value),
                other => {
                    return Err(PoolListError::BadRequest(format!(
                        "the native BFF does not apply the query parameter '{other}'"
                    )));
                }
            }
        }
        if let Some(message) = too_many_order_by(&params.order_by) {
            return Err(PoolListError::BadRequest(message));
        }
        for value in &params.order_by {
            let (name, _) = split_order(value);
            if !POOL_ORDER_FIELDS.contains(&name) {
                return Err(PoolListError::Disallowed(name.to_string()));
            }
        }
        if params.pool_name_pattern.is_some() && params.pool_name_prefix_pattern.is_some() {
            return Err(PoolListError::BadRequest(
                "Cannot specify both pool_name_pattern and pool_name_prefix_pattern".to_string(),
            ));
        }
        Ok(params)
    }
}

fn parse_non_negative(field: &str, input: &str) -> Result<i64, PoolListError> {
    match input.parse::<i64>() {
        Ok(value) if value >= 0 => Ok(value),
        _ => Err(PoolListError::Invalid {
            field: field.to_string(),
            input: input.to_string(),
            message: "Input should be a valid integer greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        }),
    }
}

fn split_order(value: &str) -> (&str, bool) {
    match value.strip_prefix('-') {
        Some(rest) => (rest, true),
        None => (value, false),
    }
}

fn percent_decode(value: &str) -> String {
    percent_encoding::percent_decode_str(&value.replace('+', " "))
        .decode_utf8_lossy()
        .into_owned()
}

/// The `GET /api/v2/variables` list parameters (`routes/public/variables.py:102-139`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VariableListParams {
    /// `limit`; `None` keeps `[api] fallback_page_limit` (clamped by `[api] maximum_page_limit`).
    pub limit: Option<i64>,
    pub offset: i64,
    /// Repeated `order_by` terms; `-` is descending. Empty keeps the primary key (`id`).
    pub order_by: Vec<String>,
    /// `variable_key_pattern`: case-insensitive substring match on the key.
    pub variable_key_pattern: Option<String>,
    /// `variable_key_prefix_pattern`: case-insensitive prefix match on the key.
    pub variable_key_prefix_pattern: Option<String>,
}

/// Why a variable list query is rejected, shaped like the FastAPI answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VariableListError {
    /// 400: an unknown attribute in `order_by` (`parameters/sort.py:101-106`).
    Disallowed(String),
    /// 422: a single query parameter failed validation.
    Invalid {
        field: String,
        input: String,
        message: String,
        kind: &'static str,
    },
    /// 400: both key filters at once, or a key this route does not apply.
    BadRequest(String),
}

impl VariableListError {
    pub fn status(&self) -> u16 {
        match self {
            Self::BadRequest(_) | Self::Disallowed(_) => 400,
            Self::Invalid { .. } => 422,
        }
    }

    pub fn body(&self) -> String {
        match self {
            Self::Disallowed(name) => serde_json::json!({
                "detail": format!(
                    "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                ),
            })
            .to_string(),
            Self::Invalid {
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
            Self::BadRequest(message) => serde_json::json!({ "detail": message }).to_string(),
        }
    }
}

/// The attributes the variable list accepts in `order_by` (`variables.py:110`).
const VARIABLE_ORDER_FIELDS: [&str; 6] = [
    "key",
    "id",
    "_val",
    "description",
    "is_encrypted",
    "team_name",
];

impl VariableListParams {
    /// Parses the raw query string the way FastAPI binds it.
    pub fn parse(query: &str) -> Result<Self, VariableListError> {
        let mut params = Self::default();
        for pair in query
            .trim_start_matches('?')
            .split('&')
            .filter(|p| !p.is_empty())
        {
            let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(raw_key);
            let value = percent_decode(raw_value);
            match key.as_str() {
                "limit" => {
                    params.limit = Some(parse_variable_non_negative("limit", &value)?);
                }
                "offset" => {
                    params.offset = parse_variable_non_negative("offset", &value)?;
                }
                "order_by" => params.order_by.push(value),
                "variable_key_pattern" => params.variable_key_pattern = Some(value),
                "variable_key_prefix_pattern" => params.variable_key_prefix_pattern = Some(value),
                other => {
                    return Err(VariableListError::BadRequest(format!(
                        "the native BFF does not apply the query parameter '{other}'"
                    )));
                }
            }
        }
        if let Some(message) = too_many_order_by(&params.order_by) {
            return Err(VariableListError::BadRequest(message));
        }
        for value in &params.order_by {
            let (name, _) = split_order(value);
            if !VARIABLE_ORDER_FIELDS.contains(&name) {
                return Err(VariableListError::Disallowed(name.to_string()));
            }
        }
        if params.variable_key_pattern.is_some() && params.variable_key_prefix_pattern.is_some() {
            return Err(VariableListError::BadRequest(
                "Cannot specify both variable_key_pattern and variable_key_prefix_pattern"
                    .to_string(),
            ));
        }
        Ok(params)
    }
}

fn parse_variable_non_negative(field: &str, input: &str) -> Result<i64, VariableListError> {
    match input.parse::<i64>() {
        Ok(value) if value >= 0 => Ok(value),
        _ => Err(VariableListError::Invalid {
            field: field.to_string(),
            input: input.to_string(),
            message: "Input should be a valid integer greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        }),
    }
}

/// `GET /api/v2/variables` with the page's filter, sort and pagination parameters.
pub async fn variables_page(params: &VariableListParams) -> Result<VariableCollection, String> {
    variables_page_scoped(params, None).await
}

/// [`variables_page`] with the team scope of a multi-team caller; `None` sees every team.
pub async fn variables_page_scoped(
    params: &VariableListParams,
    teams: Option<&[String]>,
) -> Result<VariableCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    variable_collection_page(pool, params, teams)
        .await
        .map_err(database_error)
}

/// The `GET /api/v2/connections` list parameters (`routes/public/connections.py:212-240`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectionListParams {
    /// `limit`; `None` keeps `[api] fallback_page_limit` (clamped by `[api] maximum_page_limit`).
    pub limit: Option<i64>,
    pub offset: i64,
    /// Repeated `order_by` terms; `-` is descending. Defaults to the primary key (`id`).
    pub order_by: Vec<String>,
    /// `connection_id_pattern`: case-insensitive substring match on the id.
    pub connection_id_pattern: Option<String>,
    /// `connection_id_prefix_pattern`: case-insensitive prefix match on the id.
    pub connection_id_prefix_pattern: Option<String>,
}

/// The attributes the connection list accepts in `order_by`; `connection_id` is the UI name of the
/// `conn_id` column (`routes/public/connections.py:220`, alias `{"connection_id": "conn_id"}`).
const CONNECTION_ORDER_FIELDS: [&str; 8] = [
    "connection_id",
    "conn_id",
    "conn_type",
    "description",
    "host",
    "port",
    "id",
    "team_name",
];

impl ConnectionListParams {
    /// Parses the raw query string the way FastAPI binds it.
    pub fn parse(query: &str) -> Result<Self, PoolListError> {
        let mut params = Self::default();
        for pair in query
            .trim_start_matches('?')
            .split('&')
            .filter(|p| !p.is_empty())
        {
            let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(raw_key);
            let value = percent_decode(raw_value);
            match key.as_str() {
                "limit" => {
                    params.limit = Some(parse_non_negative("limit", &value)?);
                }
                "offset" => {
                    params.offset = parse_non_negative("offset", &value)?;
                }
                "order_by" => params.order_by.push(value),
                "connection_id_pattern" => params.connection_id_pattern = Some(value),
                "connection_id_prefix_pattern" => params.connection_id_prefix_pattern = Some(value),
                other => {
                    return Err(PoolListError::BadRequest(format!(
                        "the native BFF does not apply the query parameter '{other}'"
                    )));
                }
            }
        }
        if let Some(message) = too_many_order_by(&params.order_by) {
            return Err(PoolListError::BadRequest(message));
        }
        for value in &params.order_by {
            let (name, _) = split_order(value);
            if !CONNECTION_ORDER_FIELDS.contains(&name) {
                return Err(PoolListError::Disallowed(name.to_string()));
            }
        }
        Ok(params)
    }
}

/// `GET /api/v2/pools` with the page's filter, sort and pagination parameters.
pub async fn pools_page(params: &PoolListParams) -> Result<PoolCollection, String> {
    pools_page_scoped(params, None).await
}

/// [`pools_page`] with the team scope of a multi-team caller; `None` sees every team.
pub async fn pools_page_scoped(
    params: &PoolListParams,
    teams: Option<&[String]>,
) -> Result<PoolCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    pool_collection(pool, params, teams)
        .await
        .map_err(database_error)
}

pub async fn pools() -> Result<PoolCollection, String> {
    pools_page(&PoolListParams::default()).await
}

pub async fn variables() -> Result<VariableCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    variable_collection(pool).await.map_err(database_error)
}

/// `GET /api/v2/variables/{variable_key}` (`routes/public/variables.py:81-98`), redacted.
pub async fn variable(key: &str) -> Result<Option<VariableResponse>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{VARIABLE_SELECT} where key = $1"
    )))
    .bind(key)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?;
    row.as_ref()
        .map(variable_response)
        .transpose()
        .map_err(database_error)
}

pub async fn variable_exists(key: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select exists(select 1 from variable where key = $1)")
        .bind(key)
        .fetch_one(pool)
        .await
        .map_err(database_error)
}

/// `Variable.set` (`models/variable.py:230-283`) and its Fernet encoding (`:111-121`).
pub(crate) fn stored_value(value: &str) -> Result<(String, bool), String> {
    match airflow_config::get("core", "fernet_key").filter(|key| !key.trim().is_empty()) {
        Some(keys) => airflow_fernet::encrypt_new(value.as_bytes(), &keys)
            .map(|token| (token, true))
            .map_err(|err| format!("{err:?}")),
        None => Ok((value.to_string(), false)),
    }
}

/// `post_variable` (`routes/public/variables.py:171-189`): the value is encrypted at rest.
pub async fn insert_variable(
    key: &str,
    value: &str,
    description: Option<&str>,
    team_name: Option<&str>,
) -> Result<VariableResponse, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let (stored, is_encrypted) = stored_value(value)?;
    sqlx::query(
        "insert into variable (key, val, description, is_encrypted, team_name)
         values ($1, $2, $3, $4, $5)",
    )
    .bind(key)
    .bind(&stored)
    .bind(description)
    .bind(is_encrypted)
    .bind(team_name)
    .execute(pool)
    .await
    .map_err(database_error)?;
    Ok(VariableResponse {
        key: key.to_string(),
        value: variable_value(key, &stored, is_encrypted),
        description: description.map(str::to_string),
        is_encrypted,
        team_name: team_name.map(str::to_string),
    })
}

/// `Variable.set` for the REST bulk create/overwrite (`services/public/variables.py:72-103`):
/// the upsert updates only value, description and the encryption flag; a new row is team-less and
/// an existing row keeps its `team_name`.
pub async fn upsert_variable_bulk(
    key: &str,
    value: &str,
    description: Option<&str>,
) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let (stored, is_encrypted) = stored_value(value)?;
    sqlx::query(
        r#"
        insert into variable (key, val, description, is_encrypted, team_name)
        values ($1, $2, $3, $4, null)
        on conflict (key) do update
           set val = excluded.val,
               description = excluded.description,
               is_encrypted = excluded.is_encrypted
        "#,
    )
    .bind(key)
    .bind(&stored)
    .bind(description)
    .bind(is_encrypted)
    .execute(pool)
    .await
    .map_err(database_error)?;
    Ok(())
}

/// One `ConnectionBody` of a REST bulk action, with `model_fields_set` preserved.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConnectionBulkBody {
    pub connection_id: String,
    pub conn_type: String,
    pub description: Option<Option<String>>,
    pub host: Option<Option<String>>,
    pub login: Option<Option<String>>,
    pub schema: Option<Option<String>>,
    pub port: Option<Option<i32>>,
    pub password: Option<Option<String>>,
    pub extra: Option<Option<String>>,
    pub team_name: Option<Option<String>>,
}

fn decrypt_required(value: &str) -> Result<String, String> {
    decrypt_to_string(value).ok_or_else(|| {
        "Can't decrypt encrypted value, FERNET_KEY configuration is missing or invalid".to_string()
    })
}

/// The stored, decrypted password of a connection (`FernetFieldsMixin.get_password`). An encrypted
/// value whose key is missing or invalid fails like the reference getter instead of becoming NULL.
async fn stored_password_plain(name: &str, pool: &PgPool) -> Result<Option<String>, String> {
    let row = sqlx::query("select password, is_encrypted from connection where conn_id = $1")
        .bind(name)
        .fetch_optional(pool)
        .await
        .map_err(database_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let stored: Option<String> = row.try_get("password").map_err(database_error)?;
    let encrypted: bool = row.try_get("is_encrypted").map_err(database_error)?;
    Ok(match (stored, encrypted) {
        (Some(value), true) => Some(decrypt_required(&value)?),
        (value, false) => value,
        (None, true) => None,
    })
}

fn connection_bulk_text(value: &Option<Option<String>>) -> Option<&str> {
    value.as_ref().and_then(|value| value.as_deref())
}

/// `Connection(**connection.model_dump())` for a bulk create row (the parser already normalized
/// `extra` and validated every field).
pub async fn insert_connection_bulk(body: &ConnectionBulkBody) -> Result<(), String> {
    let text = connection_bulk_text;
    insert_connection(
        &body.connection_id,
        &body.conn_type,
        text(&body.description),
        text(&body.host),
        text(&body.login),
        text(&body.password),
        text(&body.schema),
        body.port.flatten(),
        text(&body.extra),
        text(&body.team_name),
    )
    .await
    .map(|_| ())
}

/// `setattr(existed_connection, key, val)` for a bulk create+overwrite
/// (`services/public/connections.py:132-135`): only fields present in the request change, and the
/// `password`/`extra` setters store the submitted values as-is (no mask merge).
pub async fn overwrite_connection_bulk(
    name: &str,
    body: &ConnectionBulkBody,
) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let password = match &body.password {
        Some(Some(value)) if !value.is_empty() => Some(encrypt_stored(value)?),
        _ => None,
    };
    let extra: Option<(Option<String>, bool)> = match &body.extra {
        Some(Some(value)) if !value.is_empty() => Some(encrypt_stored(value)?),
        Some(_) => Some((None, false)),
        None => None,
    };
    sqlx::query(
        r#"
        update connection
           set conn_type = $2,
               description = case when $3::bool then $4::text else description end,
               host = case when $5::bool then $6::text else host end,
               login = case when $7::bool then $8::text else login end,
               schema = case when $9::bool then $10::text else schema end,
               port = case when $11::bool then $12::int else port end,
               password = case when $13::bool then $14::text else password end,
               is_encrypted = case when $13::bool then $15::bool else is_encrypted end,
               extra = case when $16::bool then $17::text else extra end,
               is_extra_encrypted = case when $16::bool then $18::bool else is_extra_encrypted end,
               team_name = case when $19::bool then $20::text else team_name end
         where conn_id = $1
        "#,
    )
    .bind(name)
    .bind(&body.conn_type)
    .bind(body.description.is_some())
    .bind(body.description.as_ref().and_then(|value| value.as_deref()))
    .bind(body.host.is_some())
    .bind(body.host.as_ref().and_then(|value| value.as_deref()))
    .bind(body.login.is_some())
    .bind(body.login.as_ref().and_then(|value| value.as_deref()))
    .bind(body.schema.is_some())
    .bind(body.schema.as_ref().and_then(|value| value.as_deref()))
    .bind(body.port.is_some())
    .bind(body.port.flatten())
    .bind(password.is_some())
    .bind(password.as_ref().and_then(|(text, _)| text.as_deref()))
    .bind(password.as_ref().is_some_and(|(_, encrypted)| *encrypted))
    .bind(extra.is_some())
    .bind(extra.as_ref().and_then(|(text, _)| text.as_deref()))
    .bind(extra.as_ref().is_some_and(|(_, encrypted)| *encrypted))
    .bind(body.team_name.is_some())
    .bind(body.team_name.as_ref().and_then(|value| value.as_deref()))
    .execute(pool)
    .await
    .map_err(database_error)?;
    Ok(())
}

/// `update_orm_from_pydantic` for a bulk update (`services/public/connections.py:139-146`): the
/// bulk service passes no `update_mask`, so the fields present in the body win, `password` restores
/// a `***` mask and `extra` merges the redacted JSON with the stored value.
pub async fn update_connection_bulk(name: &str, body: &ConnectionBulkBody) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let password = match &body.password {
        Some(Some(value)) if !value.is_empty() => {
            let merged = if value == MASK {
                stored_password_plain(name, pool).await?.unwrap_or_default()
            } else {
                value.clone()
            };
            if merged.is_empty() {
                None
            } else {
                Some(encrypt_stored(&merged)?)
            }
        }
        _ => None,
    };
    let merged_extra = match &body.extra {
        Some(Some(value)) if !value.is_empty() => {
            let stored = stored_extra_plain(name, pool).await?;
            Some(Some(merge_masked_extra(value, stored.as_deref())?))
        }
        other => other.clone(),
    };
    let extra: Option<(Option<String>, bool)> = match &merged_extra {
        Some(Some(value)) if !value.is_empty() => Some(encrypt_stored(value)?),
        Some(_) => Some((None, false)),
        None => None,
    };
    sqlx::query(
        r#"
        update connection
           set conn_type = $2,
               description = case when $3::bool then $4::text else description end,
               host = case when $5::bool then $6::text else host end,
               login = case when $7::bool then $8::text else login end,
               schema = case when $9::bool then $10::text else schema end,
               port = case when $11::bool then $12::int else port end,
               password = case when $13::bool then $14::text else password end,
               is_encrypted = case when $13::bool then $15::bool else is_encrypted end,
               extra = case when $16::bool then $17::text else extra end,
               is_extra_encrypted = case when $16::bool then $18::bool else is_extra_encrypted end,
               team_name = case when $19::bool then $20::text else team_name end
         where conn_id = $1
        "#,
    )
    .bind(name)
    .bind(&body.conn_type)
    .bind(body.description.is_some())
    .bind(body.description.as_ref().and_then(|value| value.as_deref()))
    .bind(body.host.is_some())
    .bind(body.host.as_ref().and_then(|value| value.as_deref()))
    .bind(body.login.is_some())
    .bind(body.login.as_ref().and_then(|value| value.as_deref()))
    .bind(body.schema.is_some())
    .bind(body.schema.as_ref().and_then(|value| value.as_deref()))
    .bind(body.port.is_some())
    .bind(body.port.flatten())
    .bind(password.is_some())
    .bind(password.as_ref().and_then(|(text, _)| text.as_deref()))
    .bind(password.as_ref().is_some_and(|(_, encrypted)| *encrypted))
    .bind(extra.is_some())
    .bind(extra.as_ref().and_then(|(text, _)| text.as_deref()))
    .bind(extra.as_ref().is_some_and(|(_, encrypted)| *encrypted))
    .bind(body.team_name.is_some())
    .bind(body.team_name.as_ref().and_then(|value| value.as_deref()))
    .execute(pool)
    .await
    .map_err(database_error)?;
    Ok(())
}

/// `patch_variable` (`routes/public/variables.py:145-169`) without `update_mask`; `None` keeps the
/// description untouched (`model_fields_set`).
pub async fn update_variable(
    key: &str,
    value: &str,
    description: Option<Option<&str>>,
) -> Result<VariableResponse, String> {
    update_variable_masked(key, Some(value), description, None)
        .await?
        .ok_or_else(|| "the variable disappeared after the update".to_string())
}

/// One `connection_test_request` row (`models/connection_test.py`).
#[derive(Debug)]
pub struct ConnectionTest {
    pub connection_id: String,
    pub team_name: Option<String>,
    pub state: String,
    pub result_message: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

pub async fn connection_test_by_token(token: &str) -> Result<Option<ConnectionTest>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query(
        "select connection_id, team_name, state, result_message, created_at
         from connection_test_request where token = $1",
    )
    .bind(token)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?;
    row.map(|row| {
        Ok(ConnectionTest {
            connection_id: row.try_get("connection_id").map_err(database_error)?,
            team_name: row.try_get("team_name").map_err(database_error)?,
            state: row.try_get("state").map_err(database_error)?,
            result_message: row.try_get("result_message").map_err(database_error)?,
            created_at: row.try_get("created_at").map_err(database_error)?,
        })
    })
    .transpose()
}

/// The team of a stored connection: `None` when there is no such connection, `Some(None)` when it
/// has no team.
pub async fn stored_connection_team(conn_id: &str) -> Result<Option<Option<String>>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select team_name from connection where conn_id = $1")
        .bind(conn_id)
        .fetch_optional(pool)
        .await
        .map_err(database_error)
}

#[derive(Debug)]
pub struct NewConnectionTest<'a> {
    pub id: &'a str,
    pub token: &'a str,
    pub connection_id: &'a str,
    pub conn_type: &'a str,
    pub host: Option<&'a str>,
    pub login: Option<&'a str>,
    pub password: Option<&'a str>,
    pub schema: Option<&'a str>,
    pub port: Option<i32>,
    pub extra: Option<&'a str>,
    pub commit_on_success: bool,
    pub commit_allows_update: bool,
    pub executor: Option<&'a str>,
    pub queue: Option<&'a str>,
    pub team_name: Option<&'a str>,
}

/// Inserts a `pending` test; secrets are encrypted at rest. `active_connection_id` is unique, so a
/// second active test of one connection fails with a unique violation.
pub async fn insert_connection_test(test: NewConnectionTest<'_>) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    // The model setters ignore a falsy password or extra.
    let secret = |value: Option<&str>| match value.filter(|value| !value.is_empty()) {
        Some(value) => encrypt_stored(value),
        None => Ok((None, false)),
    };
    let (password, is_encrypted) = secret(test.password)?;
    let (extra, is_extra_encrypted) = secret(test.extra)?;
    sqlx::query(
        "insert into connection_test_request
             (id, token, connection_id, active_connection_id, state, created_at, updated_at,
              conn_type, host, login, password, \"schema\", port, extra, is_encrypted,
              is_extra_encrypted, commit_on_success, commit_allows_update, executor, queue,
              team_name)
         values ($1::uuid, $2, $3, $3, 'pending', now(), now(), $4, $5, $6, $7, $8, $9, $10,
                 $11, $12, $13, $14, $15, $16, $17)",
    )
    .bind(test.id)
    .bind(test.token)
    .bind(test.connection_id)
    .bind(test.conn_type)
    .bind(test.host)
    .bind(test.login)
    .bind(password)
    .bind(test.schema)
    .bind(test.port)
    .bind(extra)
    .bind(is_encrypted)
    .bind(is_extra_encrypted)
    .bind(test.commit_on_success)
    .bind(test.commit_allows_update)
    .bind(test.executor)
    .bind(test.queue)
    .bind(test.team_name)
    .execute(pool)
    .await
    .map_err(database_error)?;
    Ok(())
}

/// `patch_variable` with `update_mask`: `value` `None` keeps the stored (possibly encrypted) value,
/// `description` `Some(None)` clears the column; `team_name` `Some(None)` clears the team. A masked
/// `value` restores the stored secret (`services/public/variables.py:67-88`).
pub async fn update_variable_masked(
    key: &str,
    value: Option<&str>,
    description: Option<Option<&str>>,
    team_name: Option<Option<&str>>,
) -> Result<Option<VariableResponse>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let stored = match value {
        Some(value) => {
            let old = stored_variable_plain(key, pool).await?;
            let merged = restore_redacted_variable_value(key, value, old.as_deref());
            Some(stored_value(&merged)?)
        }
        None => None,
    };
    sqlx::query(
        "update variable
            set val = case when $4 then $2 else val end,
                is_encrypted = case when $4 then $3 else is_encrypted end,
                description = case when $5 then $6 else description end,
                team_name = case when $7 then $8 else team_name end
          where key = $1",
    )
    .bind(key)
    .bind(stored.as_ref().map(|(stored, _)| stored.as_str()))
    .bind(stored.as_ref().map(|(_, encrypted)| *encrypted))
    .bind(stored.is_some())
    .bind(description.is_some())
    .bind(description.flatten())
    .bind(team_name.is_some())
    .bind(team_name.flatten())
    .execute(pool)
    .await
    .map_err(database_error)?;
    variable(key).await
}

/// The stored variable value decrypted like `Variable.val`; `None` when the row is missing or the
/// ciphertext cannot be decrypted with the configured keys.
async fn stored_variable_plain(key: &str, pool: &PgPool) -> Result<Option<String>, String> {
    let row = sqlx::query("select val, is_encrypted from variable where key = $1")
        .bind(key)
        .fetch_optional(pool)
        .await
        .map_err(database_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let stored: Option<String> = row.try_get("val").map_err(database_error)?;
    let encrypted: bool = row.try_get("is_encrypted").map_err(database_error)?;
    Ok(match (stored, encrypted) {
        (Some(value), true) => decrypt_to_string(&value),
        (value, false) => value,
        (None, true) => None,
    })
}

/// `update_orm_from_pydantic` (`services/public/variables.py:67-88`): a `***` left by the redacted
/// response restores the stored secret at any depth; a changed JSON value is re-dumped with
/// `indent=2`, while an unchanged one keeps the caller's exact layout.
pub(crate) fn restore_redacted_variable_value(
    key: &str,
    new_value: &str,
    old_value: Option<&str>,
) -> String {
    let Some(old_value) = old_value else {
        return new_value.to_string();
    };
    let (Ok(new_obj), Ok(old_obj)) = (
        serde_json::from_str::<Value>(new_value),
        serde_json::from_str::<Value>(old_value),
    ) else {
        if should_hide_value_for_key(key) && new_value == MASK {
            return old_value.to_string();
        }
        return new_value.to_string();
    };
    let merged = merge_masked(&new_obj, &old_obj, should_hide_value_for_key(key));
    if merged == new_obj {
        new_value.to_string()
    } else {
        py_json_pretty(&merged)
    }
}

/// `Connection.get_team_name` (`models/connection.py:633-635`): the stored row's team, metadata
/// only (no secrets backend).
pub async fn connection_team(name: &str) -> Result<Option<String>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let team: Option<String> =
        sqlx::query_scalar("select team_name from connection where conn_id = $1")
            .bind(name)
            .fetch_optional(pool)
            .await
            .map_err(database_error)?
            .flatten();
    Ok(team)
}

/// Whether a multi-team request names an existing team (`security.py:_collect_teams_to_check`).
pub async fn team_exists(name: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select exists(select 1 from team where name = $1)")
        .bind(name)
        .fetch_one(pool)
        .await
        .map_err(database_error)
}

/// `delete_variable` (`routes/public/variables.py:61-78`); `false` means the key was not there.
pub async fn delete_variable_row(key: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let deleted = sqlx::query("delete from variable where key = $1")
        .bind(key)
        .execute(pool)
        .await
        .map_err(database_error)?
        .rows_affected();
    Ok(deleted > 0)
}

/// `GET /api/v2/connections/{connection_id}` (`routes/public/connections.py:205-223`).
pub async fn connection(name: &str) -> Result<Option<ConnectionResponse>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CONNECTION_SELECT} where conn_id = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?;
    row.as_ref().map(connection_from_row).transpose()
}

pub async fn connection_exists(name: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select exists(select 1 from connection where conn_id = $1)")
        .bind(name)
        .fetch_one(pool)
        .await
        .map_err(database_error)
}

/// `post_connection` (`routes/public/connections.py:269-280`) with `FernetFieldsMixin`
/// (`models/crypto.py:116-150`): a falsy password leaves the column NULL; a non-null `extra` is
/// encrypted (the validator already turned `""` into `"{}"`).
#[expect(clippy::too_many_arguments)]
pub async fn insert_connection(
    name: &str,
    conn_type: &str,
    description: Option<&str>,
    host: Option<&str>,
    login: Option<&str>,
    password: Option<&str>,
    schema: Option<&str>,
    port: Option<i32>,
    extra: Option<&str>,
    team_name: Option<&str>,
) -> Result<ConnectionResponse, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let (stored_password, is_encrypted) = match password.filter(|value| !value.is_empty()) {
        Some(value) => encrypt_stored(value)?,
        None => (None, false),
    };
    let (stored_extra, is_extra_encrypted) = match extra.filter(|value| !value.is_empty()) {
        Some(value) => encrypt_stored(value)?,
        None => (extra.map(str::to_string), false),
    };
    sqlx::query(
        r#"
        insert into connection (conn_id, conn_type, description, host, login, schema, port,
                                password, is_encrypted, extra, is_extra_encrypted, team_name)
        values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        "#,
    )
    .bind(name)
    .bind(conn_type)
    .bind(description)
    .bind(host)
    .bind(login)
    .bind(schema)
    .bind(port)
    .bind(&stored_password)
    .bind(is_encrypted)
    .bind(&stored_extra)
    .bind(is_extra_encrypted)
    .bind(team_name)
    .execute(pool)
    .await
    .map_err(database_error)?;
    connection(name)
        .await?
        .ok_or_else(|| "the connection disappeared after the insert".to_string())
}

/// `create_default_connections` (`utils/db.py`): adds the missing ones, keeps the rest untouched.
/// The data is `get_default_connections()` of 3.4.1 as the model stores it without a Fernet key.
pub async fn create_default_connections() -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    for mut row in default_connections()? {
        // `os.path.join(gettempdir(), ...)`
        if row.conn_id == "sqlite_default" {
            let path = std::env::temp_dir().join("sqlite_default.db");
            row.host = Some(path.to_string_lossy().into_owned());
        }
        let (password, is_encrypted) = match row.password.as_deref() {
            Some(value) => encrypt_stored(value)?,
            None => (None, false),
        };
        let (extra, is_extra_encrypted) = match row.extra.as_deref() {
            Some(value) => encrypt_stored(value)?,
            None => (None, false),
        };
        sqlx::query(
            "insert into connection (conn_id, conn_type, host, login, schema, port, password, \
             is_encrypted, extra, is_extra_encrypted) \
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) on conflict (conn_id) do nothing",
        )
        .bind(&row.conn_id)
        .bind(&row.conn_type)
        .bind(&row.host)
        .bind(&row.login)
        .bind(&row.schema)
        .bind(row.port)
        .bind(&password)
        .bind(is_encrypted)
        .bind(&extra)
        .bind(is_extra_encrypted)
        .execute(pool)
        .await
        .map_err(database_error)?;
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct DefaultConnection {
    conn_id: String,
    conn_type: String,
    host: Option<String>,
    login: Option<String>,
    password: Option<String>,
    schema: Option<String>,
    port: Option<i32>,
    extra: Option<String>,
}

fn default_connections() -> Result<Vec<DefaultConnection>, String> {
    serde_json::from_str(include_str!("default_connections.json")).map_err(|err| err.to_string())
}

pub(crate) fn encrypt_stored(value: &str) -> Result<(Option<String>, bool), String> {
    match airflow_config::get("core", "fernet_key").filter(|key| !key.trim().is_empty()) {
        Some(keys) => airflow_fernet::encrypt_new(value.as_bytes(), &keys)
            .map(|token| (Some(token), true))
            .map_err(|err| format!("{err:?}")),
        None => Ok((Some(value.to_string()), false)),
    }
}

/// `patch_connection` (`routes/public/connections.py:300-334`) without `update_mask`. The password
/// setter ignores a falsy value (`models/crypto.py:116-121`), so an absent/empty password keeps the
/// stored one; an explicit null `extra` clears it and `""` arrives here as `"{}"`.
///
/// The UI sends the response's redacted values back unchanged: `***` means "keep the stored
/// secret" (`services/public/connections.py:60-88`), so this merges the mask with the decrypted
/// stored extra before writing.
#[expect(clippy::too_many_arguments)]
pub async fn update_connection(
    name: &str,
    conn_type: &str,
    description: Option<Option<&str>>,
    host: Option<Option<&str>>,
    login: Option<Option<&str>>,
    password: Option<&str>,
    schema: Option<Option<&str>>,
    port: Option<Option<i32>>,
    extra: Option<Option<&str>>,
    team_name: Option<Option<&str>>,
) -> Result<ConnectionResponse, String> {
    update_connection_masked(
        name,
        Some(conn_type),
        description,
        host,
        login,
        password,
        schema,
        port,
        extra,
        team_name,
    )
    .await
}

/// [`update_connection`] with the route's `update_mask`: `conn_type` `None` keeps the stored
/// value (`services/public/connections.py:40-68`).
#[expect(clippy::too_many_arguments)]
pub async fn update_connection_masked(
    name: &str,
    conn_type: Option<&str>,
    description: Option<Option<&str>>,
    host: Option<Option<&str>>,
    login: Option<Option<&str>>,
    password: Option<&str>,
    schema: Option<Option<&str>>,
    port: Option<Option<i32>>,
    extra: Option<Option<&str>>,
    team_name: Option<Option<&str>>,
) -> Result<ConnectionResponse, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let (stored_password, is_encrypted) = match password {
        Some(value) => {
            // `update_orm_from_pydantic` reads `orm_conn.password` for any non-null body
            // password (including `***` and `""`), so an unreadable encrypted row fails.
            let old = stored_password_plain(name, pool).await?;
            if value.is_empty() {
                (None, None)
            } else if value == MASK {
                match old.filter(|old| !old.is_empty()) {
                    Some(old) => {
                        let (token, encrypted) = encrypt_stored(&old)?;
                        (token, Some(encrypted))
                    }
                    None => (None, None),
                }
            } else {
                let (token, encrypted) = encrypt_stored(value)?;
                (token, Some(encrypted))
            }
        }
        None => (None, None),
    };
    let merged_extra = match extra {
        Some(Some(value)) if !value.is_empty() => {
            let stored = stored_extra_plain(name, pool).await?;
            Some(Some(merge_masked_extra(value, stored.as_deref())?))
        }
        other => other.map(|value| value.map(str::to_string)),
    };
    let extra = merged_extra.as_ref().map(|value| value.as_deref());
    let (stored_extra, is_extra_encrypted) = match extra {
        Some(Some(value)) if !value.is_empty() => {
            let (token, encrypted) = encrypt_stored(value)?;
            (Some(token), Some(encrypted))
        }
        Some(_) => (None, Some(false)),
        None => (None, None),
    };
    sqlx::query(
        r#"
        update connection
           set conn_type = coalesce($2, conn_type),
               description = case when $3::bool then $4::text else description end,
               host = case when $5::bool then $6::text else host end,
               login = case when $7::bool then $8::text else login end,
               schema = case when $9::bool then $10::text else schema end,
               port = case when $11::bool then $12::int else port end,
               password = coalesce($13::text, password),
               is_encrypted = coalesce($14::bool, is_encrypted),
               extra = case when $15::bool then $16::text else extra end,
               is_extra_encrypted = coalesce($17::bool, is_extra_encrypted),
               team_name = case when $18::bool then $19::text else team_name end
         where conn_id = $1
        "#,
    )
    .bind(name)
    .bind(conn_type)
    .bind(description.is_some())
    .bind(description.flatten())
    .bind(host.is_some())
    .bind(host.flatten())
    .bind(login.is_some())
    .bind(login.flatten())
    .bind(schema.is_some())
    .bind(schema.flatten())
    .bind(port.is_some())
    .bind(port.flatten())
    .bind(&stored_password)
    .bind(is_encrypted)
    .bind(extra.is_some())
    .bind(&stored_extra)
    .bind(is_extra_encrypted)
    .bind(team_name.is_some())
    .bind(team_name.flatten())
    .execute(pool)
    .await
    .map_err(database_error)?;
    connection(name)
        .await?
        .ok_or_else(|| "the connection disappeared after the update".to_string())
}

/// The stored, decrypted `extra` of a connection, for merging the response's redacted values.
async fn stored_extra_plain(name: &str, pool: &PgPool) -> Result<Option<String>, String> {
    let row = sqlx::query("select extra, is_extra_encrypted from connection where conn_id = $1")
        .bind(name)
        .fetch_optional(pool)
        .await
        .map_err(database_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let stored: Option<String> = row.try_get("extra").map_err(database_error)?;
    let encrypted: bool = row.try_get("is_extra_encrypted").map_err(database_error)?;
    Ok(match (stored, encrypted) {
        (Some(value), true) => Some(decrypt_required(&value)?),
        (value, false) => value,
        (None, true) => None,
    })
}

/// `merge(json.loads(new), json.loads(old))` (`services/public/connections.py:79-87`).
pub(crate) fn merge_masked_extra(new: &str, old: Option<&str>) -> Result<String, String> {
    let new: Value =
        serde_json::from_str(new).map_err(|err| format!("connection extra is not JSON: {err}"))?;
    let Some(old) = old.and_then(|old| serde_json::from_str::<Value>(old).ok()) else {
        return Ok(new.to_string());
    };
    Ok(merge_masked(&new, &old, false).to_string())
}

/// `SecretsMasker.merge`: a `***` under a sensitive key restores the stored value.
fn merge_masked(new: &Value, old: &Value, sensitive: bool) -> Value {
    match (new, old) {
        (Value::String(text), _) if sensitive && text == MASK => old.clone(),
        (Value::Object(new), Value::Object(old)) => {
            let mut merged = serde_json::Map::new();
            for (key, value) in new {
                let child_sensitive = sensitive || should_hide_value_for_key(key);
                let value = old.get(key).map_or_else(
                    || value.clone(),
                    |old| merge_masked(value, old, child_sensitive),
                );
                merged.insert(key.clone(), value);
            }
            Value::Object(merged)
        }
        (Value::Array(new), Value::Array(old)) => Value::Array(
            new.iter()
                .enumerate()
                .map(|(index, value)| {
                    old.get(index)
                        .map_or_else(|| value.clone(), |old| merge_masked(value, old, sensitive))
                })
                .collect(),
        ),
        _ => new.clone(),
    }
}

/// Bulk delete with the default `action_on_non_existence=fail`: all requested rows are deleted in
/// one transaction, or nothing is (`services/public/connections.py:112-144`). `false` means at
/// least one row disappeared before the delete.
pub async fn delete_connections(connection_ids: &[String]) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let mut transaction = pool.begin().await.map_err(database_error)?;
    for connection_id in connection_ids {
        let deleted = sqlx::query("delete from connection where conn_id = $1")
            .bind(connection_id)
            .execute(&mut *transaction)
            .await
            .map_err(database_error)?
            .rows_affected();
        if deleted == 0 {
            transaction.rollback().await.map_err(database_error)?;
            return Ok(false);
        }
    }
    transaction.commit().await.map_err(database_error)?;
    Ok(true)
}

/// `delete_connection` (`routes/public/connections.py:148-165`); `false` means it was not there.
pub async fn delete_connection_row(name: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let deleted = sqlx::query("delete from connection where conn_id = $1")
        .bind(name)
        .execute(pool)
        .await
        .map_err(database_error)?
        .rows_affected();
    Ok(deleted > 0)
}

/// `airflow variables list` without `--show-values`: distinct keys, no ordering
/// (`cli/commands/variable_command.py:95-102`).
/// `GET /api/v2/pools/{pool_name}` (`routes/public/pools.py:84-98`).
pub async fn pool(name: &str) -> Result<Option<PoolResponse>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{POOL_SELECT} where p.pool = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?;
    row.as_ref()
        .map(pool_response)
        .transpose()
        .map_err(database_error)
}

/// Whether the name is taken (`post_pool` relies on the unique constraint, 409 through the global
/// handler). The caller declines to the reference so the constraint message stays its own.
pub async fn pool_exists(name: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select exists(select 1 from slot_pool where pool = $1)")
        .bind(name)
        .fetch_one(pool)
        .await
        .map_err(database_error)
}

/// `post_pool` (`routes/public/pools.py:173-181`): a fresh pool has no occupied slots.
pub async fn insert_pool(
    name: &str,
    slots: i64,
    description: Option<&str>,
    include_deferred: bool,
    team_name: Option<&str>,
) -> Result<PoolResponse, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query(
        "insert into slot_pool (pool, slots, description, include_deferred, team_name)
         values ($1, $2, $3, $4, $5)",
    )
    .bind(name)
    .bind(slots as i32)
    .bind(description)
    .bind(include_deferred)
    .bind(team_name)
    .execute(pool)
    .await
    .map_err(database_error)?;
    Ok(PoolResponse {
        name: name.to_string(),
        slots,
        description: description.map(str::to_string),
        include_deferred,
        occupied_slots: 0,
        running_slots: 0,
        queued_slots: 0,
        scheduled_slots: 0,
        open_slots: open_slots(slots, 0),
        deferred_slots: 0,
        team_name: team_name.map(str::to_string),
    })
}

/// `patch_pool` (`routes/public/pools.py:140-171`) without `update_mask`: only the fields the body
/// carried are written (`model_fields_set`).
pub async fn update_pool(
    name: &str,
    slots: Option<i64>,
    description: Option<Option<&str>>,
    include_deferred: Option<bool>,
    team_name: Option<Option<&str>>,
) -> Result<PoolResponse, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query(
        r#"
        update slot_pool
           set slots = coalesce($2::int, slots),
               description = case when $3::bool then $4::text else description end,
               include_deferred = coalesce($5::bool, include_deferred),
               team_name = case when $6::bool then $7::text else team_name end
         where pool = $1
        "#,
    )
    .bind(name)
    .bind(slots.map(|value| value as i32))
    .bind(description.is_some())
    .bind(description.flatten())
    .bind(include_deferred)
    .bind(team_name.is_some())
    .bind(team_name.flatten())
    .execute(pool)
    .await
    .map_err(database_error)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{POOL_SELECT} where p.pool = $1"
    )))
    .bind(name)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?;
    row.as_ref()
        .map(pool_response)
        .transpose()
        .map_err(database_error)?
        .ok_or_else(|| "the pool disappeared after the update".to_string())
}

/// `delete_pool` (`routes/public/pools.py:65-81`); `false` means the row was not there.
pub async fn delete_pool(name: &str) -> Result<bool, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let deleted = sqlx::query("delete from slot_pool where pool = $1")
        .bind(name)
        .execute(pool)
        .await
        .map_err(database_error)?
        .rows_affected();
    Ok(deleted > 0)
}

pub async fn variable_keys() -> Result<Vec<String>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select distinct key from variable")
        .fetch_all(pool)
        .await
        .map_err(database_error)
}

pub async fn connections() -> Result<ConnectionCollection, String> {
    connections_page(&ConnectionListParams::default()).await
}

/// `GET /api/v2/connections` with the page's filter, sort and pagination parameters.
pub async fn connections_page(
    params: &ConnectionListParams,
) -> Result<ConnectionCollection, String> {
    connections_page_scoped(params, None).await
}

/// [`connections_page`] with the team scope of a multi-team caller; `None` sees every team.
pub async fn connections_page_scoped(
    params: &ConnectionListParams,
    teams: Option<&[String]>,
) -> Result<ConnectionCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    connection_collection(pool, params, teams).await
}

/// Occupied slots: running + queued, plus deferred when the pool opts in
/// (`models/pool.py:283-298`).
fn occupied_slots(running: i64, queued: i64, deferred: i64, include_deferred: bool) -> i64 {
    running + queued + if include_deferred { deferred } else { 0 }
}

/// `slots == -1` means unlimited: `open_slots` is `inf`, which `PoolResponse` sanitises to `-1`
/// (`models/pool.py:385-387`, `datamodels/pools.py:53-56,66`).
fn open_slots(slots: i64, occupied: i64) -> i64 {
    if slots == -1 { -1 } else { slots - occupied }
}

/// One snapshot of the four slot counters per pool, instead of the six queries the ORM runs per
/// row (`models/pool.py:272-387`).
const POOL_SELECT: &str = r#"
    select p.pool, p.slots, p.description, p.include_deferred, p.team_name,
           coalesce(t.running, 0) as running_slots,
           coalesce(t.queued, 0) as queued_slots,
           coalesce(t.scheduled, 0) as scheduled_slots,
           coalesce(t.deferred, 0) as deferred_slots
    from slot_pool p
    left join (
        select pool,
               sum(pool_slots) filter (where state = 'running') as running,
               sum(pool_slots) filter (where state = 'queued') as queued,
               sum(pool_slots) filter (where state = 'scheduled') as scheduled,
               sum(pool_slots) filter (where state = 'deferred') as deferred
        from task_instance
        where state in ('running', 'queued', 'scheduled', 'deferred')
        group by pool
    ) t on t.pool = p.pool
"#;

fn pool_response(row: &PgRow) -> Result<PoolResponse, sqlx::Error> {
    let slots = i64::from(row.try_get::<i32, _>("slots")?);
    let include_deferred: bool = row.try_get("include_deferred")?;
    let running = row.try_get::<i64, _>("running_slots")?;
    let queued = row.try_get::<i64, _>("queued_slots")?;
    let scheduled = row.try_get::<i64, _>("scheduled_slots")?;
    let deferred = row.try_get::<i64, _>("deferred_slots")?;
    let occupied = occupied_slots(running, queued, deferred, include_deferred);
    Ok(PoolResponse {
        name: row.try_get("pool")?,
        slots,
        description: row.try_get("description")?,
        include_deferred,
        occupied_slots: occupied,
        running_slots: running,
        queued_slots: queued,
        scheduled_slots: scheduled,
        open_slots: open_slots(slots, occupied),
        deferred_slots: deferred,
        team_name: row.try_get("team_name")?,
    })
}

async fn pool_collection(
    pool: &PgPool,
    params: &PoolListParams,
    teams: Option<&[String]>,
) -> Result<PoolCollection, sqlx::Error> {
    let name_pattern = params.pool_name_pattern.as_deref();
    let prefix_pattern = params.pool_name_prefix_pattern.as_deref();
    let teams = teams.map(<[String]>::to_vec);
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from slot_pool p
          where ($1::text is null or p.pool ilike '%' || $1 || '%')
            and ($2::text is null or p.pool ilike $2 || '%')
            and ($3::text[] is null or p.team_name is null or p.team_name = '' or p.team_name = any($3))",
    )
    .bind(name_pattern)
    .bind(prefix_pattern)
    .bind(&teams)
    .fetch_one(pool)
    .await?;

    let order = pool_order(params);
    let limit = params
        .limit
        .unwrap_or_else(page_limit)
        .clamp(0, maximum_page_limit());
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{POOL_SELECT}
          where ($1::text is null or p.pool ilike '%' || $1 || '%')
            and ($2::text is null or p.pool ilike $2 || '%')
            and ($3::text[] is null or p.team_name is null or p.team_name = '' or p.team_name = any($3))
          order by {order} limit $4 offset $5"
    )))
    .bind(name_pattern)
    .bind(prefix_pattern)
    .bind(&teams)
    .bind(limit)
    .bind(params.offset)
    .fetch_all(pool)
    .await?;
    let mut pools = Vec::with_capacity(rows.len());
    for row in &rows {
        pools.push(pool_response(row)?);
    }
    Ok(PoolCollection {
        pools,
        total_entries,
    })
}

/// `apply_sorting` (`parameters/sort.py:112-117`): the requested terms, then the primary key so
/// offset pages stay stable.
fn pool_order(params: &PoolListParams) -> String {
    let column = |name: &str| match name {
        "id" => "p.id",
        _ => "p.pool",
    };
    let mut terms: Vec<String> = params
        .order_by
        .iter()
        .map(|value| {
            let (name, descending) = split_order(value);
            format!(
                "{} {}",
                column(name),
                if descending { "desc" } else { "asc" }
            )
        })
        .collect();
    if terms.is_empty() {
        return "p.id asc".to_string();
    }
    let pk_desc = params
        .order_by
        .first()
        .is_some_and(|value| value.starts_with('-'));
    if !params
        .order_by
        .iter()
        .any(|value| split_order(value).0 == "id")
    {
        terms.push(format!("p.id {}", if pk_desc { "desc" } else { "asc" }));
    }
    terms.join(", ")
}

fn variable_response(row: &PgRow) -> Result<VariableResponse, sqlx::Error> {
    let key: String = row.try_get("key")?;
    let stored: String = row.try_get("val")?;
    let is_encrypted: bool = row.try_get("is_encrypted")?;
    Ok(VariableResponse {
        value: variable_value(&key, &stored, is_encrypted),
        key,
        description: row.try_get("description")?,
        is_encrypted,
        team_name: row.try_get("team_name")?,
    })
}

const VARIABLE_SELECT: &str = "select key, val, description, is_encrypted, team_name from variable";

async fn variable_collection(pool: &PgPool) -> Result<VariableCollection, sqlx::Error> {
    let total_entries: i64 = sqlx::query_scalar("select count(*) from variable")
        .fetch_one(pool)
        .await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{VARIABLE_SELECT} order by id limit $1"
    )))
    .bind(page_limit())
    .fetch_all(pool)
    .await?;
    let mut variables = Vec::with_capacity(rows.len());
    for row in &rows {
        variables.push(variable_response(row)?);
    }
    Ok(VariableCollection {
        variables,
        total_entries,
    })
}

async fn variable_collection_page(
    pool: &PgPool,
    params: &VariableListParams,
    teams: Option<&[String]>,
) -> Result<VariableCollection, sqlx::Error> {
    let key_pattern = params.variable_key_pattern.as_deref();
    let prefix_pattern = params.variable_key_prefix_pattern.as_deref();
    let teams = teams.map(<[String]>::to_vec);
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from variable
          where ($1::text is null or key ilike '%' || $1 || '%')
            and ($2::text is null or key ilike $2 || '%')
            and ($3::text[] is null or team_name is null or team_name = '' or team_name = any($3))",
    )
    .bind(key_pattern)
    .bind(prefix_pattern)
    .bind(&teams)
    .fetch_one(pool)
    .await?;

    let order = variable_order(params);
    let limit = params
        .limit
        .unwrap_or_else(page_limit)
        .clamp(0, maximum_page_limit());
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{VARIABLE_SELECT}
          where ($1::text is null or key ilike '%' || $1 || '%')
            and ($2::text is null or key ilike $2 || '%')
            and ($3::text[] is null or team_name is null or team_name = '' or team_name = any($3))
          order by {order} limit $4 offset $5"
    )))
    .bind(key_pattern)
    .bind(prefix_pattern)
    .bind(&teams)
    .bind(limit)
    .bind(params.offset)
    .fetch_all(pool)
    .await?;
    let mut variables = Vec::with_capacity(rows.len());
    for row in &rows {
        variables.push(variable_response(row)?);
    }
    Ok(VariableCollection {
        variables,
        total_entries,
    })
}

/// `SortParam` for the variables list: the requested terms, then the primary key so offset pages
/// stay stable (`parameters/sort.py:112-119`).
fn variable_order(params: &VariableListParams) -> String {
    let column = |name: &str| match name {
        "key" => "key",
        "_val" => "val",
        "description" => "description",
        "is_encrypted" => "is_encrypted",
        "team_name" => "team_name",
        _ => "id",
    };
    let mut terms: Vec<String> = params
        .order_by
        .iter()
        .map(|value| {
            let (name, descending) = split_order(value);
            format!(
                "{} {}",
                column(name),
                if descending { "desc" } else { "asc" }
            )
        })
        .collect();
    let pk_desc = params
        .order_by
        .first()
        .is_some_and(|value| value.starts_with('-'));
    if !params
        .order_by
        .iter()
        .any(|value| split_order(value).0 == "id")
    {
        terms.push(format!("id {}", if pk_desc { "desc" } else { "asc" }));
    }
    terms.join(", ")
}

const CONNECTION_SELECT: &str = r#"
    select conn_id, conn_type, description, host, login, schema, port,
           password, extra, is_extra_encrypted, team_name
    from connection
"#;

async fn connection_collection(
    pool: &PgPool,
    params: &ConnectionListParams,
    teams: Option<&[String]>,
) -> Result<ConnectionCollection, String> {
    // shortcut: the upstream prefix/pattern params also treat `|` as OR and `~` as match-all
    // (`parameters/search.py:84-200`); the UI sends one plain term, so literal ILIKE is enough
    // until a shared list-filter helper owns the full grammar.
    let name_pattern = params.connection_id_pattern.as_deref();
    let prefix_pattern = params.connection_id_prefix_pattern.as_deref();
    let teams = teams.map(<[String]>::to_vec);
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from connection
          where ($1::text is null or conn_id ilike '%' || $1 || '%')
            and ($2::text is null or conn_id ilike $2 || '%')
            and ($3::text[] is null or team_name is null or team_name = '' or team_name = any($3))",
    )
    .bind(name_pattern)
    .bind(prefix_pattern)
    .bind(&teams)
    .fetch_one(pool)
    .await
    .map_err(database_error)?;

    let order = connection_order(params);
    let limit = params
        .limit
        .unwrap_or_else(page_limit)
        .clamp(0, maximum_page_limit());
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{CONNECTION_SELECT}
          where ($1::text is null or conn_id ilike '%' || $1 || '%')
            and ($2::text is null or conn_id ilike $2 || '%')
            and ($3::text[] is null or team_name is null or team_name = '' or team_name = any($3))
          order by {order} limit $4 offset $5"
    )))
    .bind(name_pattern)
    .bind(prefix_pattern)
    .bind(&teams)
    .bind(limit)
    .bind(params.offset)
    .fetch_all(pool)
    .await
    .map_err(database_error)?;

    let mut connections = Vec::with_capacity(rows.len());
    for row in &rows {
        connections.push(connection_from_row(row)?);
    }

    Ok(ConnectionCollection {
        connections,
        total_entries,
    })
}

/// `apply_sorting` (`parameters/sort.py:112-117`): the requested terms, then the primary key so
/// offset pages stay stable.
fn connection_order(params: &ConnectionListParams) -> String {
    let column = |name: &str| match name {
        "conn_type" => "conn_type",
        "description" => "description",
        "host" => "host",
        "port" => "port",
        "team_name" => "team_name",
        "id" => "id",
        _ => "conn_id",
    };
    let mut terms: Vec<String> = params
        .order_by
        .iter()
        .map(|value| {
            let (name, descending) = split_order(value);
            format!(
                "{} {}",
                column(name),
                if descending { "desc" } else { "asc" }
            )
        })
        .collect();
    let pk_desc = params
        .order_by
        .first()
        .is_some_and(|value| value.starts_with('-'));
    if !params
        .order_by
        .iter()
        .any(|value| split_order(value).0 == "id")
    {
        terms.push(format!("id {}", if pk_desc { "desc" } else { "asc" }));
    }
    terms.join(", ")
}

fn connection_from_row(row: &PgRow) -> Result<ConnectionResponse, String> {
    let password: Option<String> = row.try_get("password").map_err(database_error)?;
    let extra: Option<String> = row.try_get("extra").map_err(database_error)?;
    let is_extra_encrypted: bool = row.try_get("is_extra_encrypted").map_err(database_error)?;
    let port: Option<i32> = row.try_get("port").map_err(database_error)?;

    Ok(ConnectionResponse {
        connection_id: row.try_get("conn_id").map_err(database_error)?,
        conn_type: row.try_get("conn_type").map_err(database_error)?,
        description: row.try_get("description").map_err(database_error)?,
        host: row.try_get("host").map_err(database_error)?,
        login: row.try_get("login").map_err(database_error)?,
        schema: row.try_get("schema").map_err(database_error)?,
        port: port.map(i64::from),
        password: connection_password(password.as_deref()),
        extra: connection_extra(extra.as_deref(), is_extra_encrypted)?,
        team_name: row.try_get("team_name").map_err(database_error)?,
    })
}

/// Any non-null password is replaced by the mask; null stays null
/// (`datamodels/connections.py:91-96`).
fn connection_password(stored: Option<&str>) -> Option<String> {
    stored.map(|_| MASK.to_string())
}

/// `extra` is redacted and re-dumped with `json.dumps` (`datamodels/connections.py:112-128`); an
/// empty string is passed through unchanged (`:115-116`).
fn connection_extra(
    stored: Option<&str>,
    is_extra_encrypted: bool,
) -> Result<Option<String>, String> {
    let Some(stored) = stored else {
        return Ok(None);
    };
    if stored.is_empty() {
        return Ok(Some(String::new()));
    }
    // `models/crypto.py:128-135`: the stored `extra` is Fernet ciphertext when flagged.
    let stored = if is_extra_encrypted {
        match decrypt_to_string(stored) {
            Some(plain) => plain,
            None => return Ok(None),
        }
    } else {
        stored.to_string()
    };
    let stored = stored.as_str();
    let parsed: Value = serde_json::from_str(stored)
        .map_err(|err| format!("connection extra is not JSON: {err}"))?;
    Ok(Some(py_json_dumps(&redact(&parsed, None))))
}

/// The stored `val`, decrypted and redacted (`models/variable.py:94-109`,
/// `datamodels/variables.py:42-54`).
fn variable_value(key: &str, stored: &str, is_encrypted: bool) -> Option<String> {
    let owned;
    let stored = if is_encrypted {
        // `models/variable.py:98-107`: decrypt with the configured keys; null when it fails.
        owned = decrypt_to_string(stored)?;
        owned.as_str()
    } else {
        stored
    };
    match serde_json::from_str::<Value>(stored) {
        Ok(parsed) => Some(py_json_dumps(&redact(&parsed, Some(key)))),
        Err(_) => Some(redact_text(stored, key)),
    }
}

/// `[core] fernet_key` (comma separated, MultiFernet) and the decrypted text.
pub(crate) fn decrypt_to_string(token: &str) -> Option<String> {
    let keys = airflow_config::get("core", "fernet_key")?;
    if keys.is_empty() {
        return None;
    }
    let plain = airflow_fernet::decrypt(token, &keys).ok()?;
    String::from_utf8(plain).ok()
}

/// `str(redact(value, key))` for a value that is not JSON (`datamodels/variables.py:51-53`).
fn redact_text(text: &str, name: &str) -> String {
    if should_hide_value_for_key(name) {
        return MASK.to_string();
    }
    // shortcut: the process-wide masker patterns (secrets registered by the ORM while loading) are
    // not reproduced; only name-based masking applies.
    text.to_string()
}

/// Field names deemed sensitive (`shared/secrets_masker/.../secrets_masker.py:51-76`).
const SENSITIVE_FIELDS: [&str; 22] = [
    "access_key",
    "access_token",
    "api_key",
    "apikey",
    "auth_header",
    "authorization",
    "bearer",
    "connection_string",
    "dsn",
    "passphrase",
    "passwd",
    "password",
    "private_key",
    "proxy",
    "proxy_password",
    "proxies",
    "secret",
    "service_account",
    "service_key",
    "token",
    "keyfile_dict",
    "webhook_url",
];

/// Field names sensitive only as a whole name or with an `extra__<type>__` prefix
/// (`shared/secrets_masker/.../secrets_masker.py:79-100`).
const SENSITIVE_FIELD_NAMES: [&str; 9] = [
    "app_key",
    "certificate",
    "credential",
    "keytab",
    "kube_config",
    "oauth",
    "routing_key",
    "thumbprint",
    "write_key",
];

/// `SecretsMasker.should_hide_value_for_key` (`secrets_masker.py:608-623`): whole field names on
/// the separator-normalised and camelCase-split forms, then the substring match on the default
/// sensitive fields.
pub fn should_hide_value_for_key(name: &str) -> bool {
    let normalized = normalize_name(name, false);
    let split = normalize_name(name, true);
    let whole_name = |form: &str| {
        form.rsplit("__")
            .next()
            .is_some_and(|last| SENSITIVE_FIELD_NAMES.contains(&last))
    };
    if whole_name(&normalized) || whole_name(&split) {
        return true;
    }
    SENSITIVE_FIELDS
        .iter()
        .any(|field| normalized.contains(field) || split.contains(field))
}

/// Lowercase, non-word runs to `_`, and (when `split_camel`) `privateKey`/`APIKey` → `private_Key`
/// before lowercasing (`secrets_masker.py:85-87,596-598`).
fn normalize_name(name: &str, split_camel: bool) -> String {
    let chars: Vec<char> = name.trim().chars().collect();
    let mut out = String::with_capacity(chars.len() + 4);
    let mut after_non_word = false;
    for (index, &c) in chars.iter().enumerate() {
        if split_camel && c.is_ascii_uppercase() {
            let previous = index.checked_sub(1).map(|at| chars[at]);
            let next = chars.get(index + 1).copied();
            let boundary = match (previous, next) {
                (Some(p), _) if p.is_ascii_lowercase() || p.is_ascii_digit() => true,
                (Some(p), Some(n)) if p.is_ascii_uppercase() && n.is_ascii_lowercase() => true,
                _ => false,
            };
            if boundary {
                out.push('_');
                after_non_word = false;
            }
        }
        if c.is_alphanumeric() || c == '_' {
            out.extend(c.to_lowercase());
            after_non_word = false;
        } else if !after_non_word {
            out.push('_');
            after_non_word = true;
        }
    }
    out
}

/// `SecretsMasker.redact` over a JSON value for the shared audit-log masker.
pub fn redact_value(value: &Value, name: &str) -> Value {
    redact(value, Some(name))
}

/// `SecretsMasker._redact` (`secrets_masker.py:362-427`) over a JSON value.
fn redact(value: &Value, name: Option<&str>) -> Value {
    redact_at(value, name, 0)
}

fn redact_at(value: &Value, name: Option<&str>, depth: usize) -> Value {
    if name.is_some_and(should_hide_value_for_key) {
        return redact_all(value, depth);
    }
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, sub)| (key.clone(), redact_at(sub, Some(key), depth + 1)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|sub| redact_at(sub, None, depth + 1))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `SecretsMasker._redact_all` (`secrets_masker.py:336-360`): every string, and anything deeper than
/// the recursion limit, becomes the replacement; other scalars are kept.
fn redact_all(value: &Value, depth: usize) -> Value {
    if depth > 5 {
        return Value::String(MASK.to_string());
    }
    match value {
        Value::String(_) => Value::String(MASK.to_string()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, sub)| (key.clone(), redact_all(sub, depth + 1)))
                .collect(),
        ),
        Value::Array(items) => {
            Value::Array(items.iter().map(|sub| redact_all(sub, depth + 1)).collect())
        }
        other => other.clone(),
    }
}

/// Python `json.dumps(value)` with the defaults both datamodels use: `", "` / `": "` separators and
/// `ensure_ascii=True` (`variables.py:49`, `connections.py:109,120`).
fn py_json_dumps(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(inner) => inner.to_string(),
        // shortcut: serde_json renders floats where Python's repr pads the exponent (`1e20` vs
        // `1e+20`). Upgrade when a case carries a float in `extra` or in a JSON variable value.
        Value::Number(inner) => inner.to_string(),
        Value::String(inner) => py_json_string(inner),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(py_json_dumps).collect();
            format!("[{}]", parts.join(", "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(key, sub)| format!("{}: {}", py_json_string(key), py_json_dumps(sub)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
    }
}

/// Python `json.dumps(value, indent=2)`: insertion order, `": "` after keys and `ensure_ascii=True`
/// (`services/public/variables.py:84`).
fn py_json_pretty(value: &Value) -> String {
    let mut out = String::new();
    write_py_json_pretty(&mut out, value, 0);
    out
}

/// `json.dumps(value, indent=2)` as `VariableBody` stores non-string values.
pub fn python_json_pretty(value: &Value) -> String {
    py_json_pretty(value)
}

fn write_py_json_pretty(out: &mut String, value: &Value, depth: usize) {
    match value {
        Value::Array(items) if !items.is_empty() => {
            out.push_str("[\n");
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(",\n");
                }
                out.push_str(&"  ".repeat(depth + 1));
                write_py_json_pretty(out, item, depth + 1);
            }
            out.push('\n');
            out.push_str(&"  ".repeat(depth));
            out.push(']');
        }
        Value::Object(map) if !map.is_empty() => {
            out.push_str("{\n");
            for (index, (key, item)) in map.iter().enumerate() {
                if index > 0 {
                    out.push_str(",\n");
                }
                out.push_str(&"  ".repeat(depth + 1));
                out.push_str(&py_json_string(key));
                out.push_str(": ");
                write_py_json_pretty(out, item, depth + 1);
            }
            out.push('\n');
            out.push_str(&"  ".repeat(depth));
            out.push('}');
        }
        scalar => out.push_str(&py_json_dumps(scalar)),
    }
}

/// `json.dumps` escaping: short escapes for the common controls, `\uXXXX` below 0x20 and at or above
/// 0x80, everything else verbatim.
fn py_json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) >= 0x80 => push_unicode_escape(&mut out, c),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn push_unicode_escape(out: &mut String, c: char) {
    let code = c as u32;
    if code <= 0xFFFF {
        out.push_str(&format!("\\u{code:04x}"));
        return;
    }
    let code = code - 0x10000;
    let high = 0xD800 + (code >> 10);
    let low = 0xDC00 + (code & 0x3FF);
    out.push_str(&format!("\\u{high:04x}\\u{low:04x}"));
}

#[cfg(test)]
mod tests {
    #[test]
    fn default_connections_parse_with_distinct_ids() {
        let rows = super::default_connections().expect("valid data");
        let ids: std::collections::HashSet<&str> =
            rows.iter().map(|row| row.conn_id.as_str()).collect();
        assert_eq!((rows.len(), ids.len()), (62, 62));
    }

    #[test]
    fn percent_before_a_multibyte_character_stays_literal() {
        assert_eq!(super::percent_decode("%aé"), "%aé");
        assert_eq!(super::percent_decode("%é1"), "%é1");
        assert_eq!(super::percent_decode("%+f"), "% f");
        assert_eq!(super::percent_decode("%C3%A9%4"), "é%4");
    }

    use super::*;

    fn json(value: &str) -> Value {
        serde_json::from_str(value).expect("test fixture is JSON")
    }

    #[test]
    fn pool_json_key_order_matches_the_recorded_body() {
        // Same literal as harness/fixtures/rust/app-cases/http/input-025-get-api.body.
        let body = PoolCollection {
            pools: vec![PoolResponse {
                name: "default_pool".into(),
                slots: 128,
                description: Some("Default pool".into()),
                include_deferred: false,
                occupied_slots: 0,
                running_slots: 0,
                queued_slots: 0,
                scheduled_slots: 0,
                open_slots: 128,
                deferred_slots: 0,
                team_name: None,
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"pools":[{"name":"default_pool","slots":128,"description":"Default pool","include_deferred":false,"occupied_slots":0,"running_slots":0,"queued_slots":0,"scheduled_slots":0,"open_slots":128,"deferred_slots":0,"team_name":null}],"total_entries":1}"#
        );
    }

    #[test]
    fn variable_json_key_order_matches_the_datamodel() {
        let body = VariableCollection {
            variables: vec![VariableResponse {
                key: "k".into(),
                value: Some("v".into()),
                description: None,
                is_encrypted: false,
                team_name: None,
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"variables":[{"key":"k","value":"v","description":null,"is_encrypted":false,"team_name":null}],"total_entries":1}"#
        );
    }

    #[test]
    fn connection_json_key_order_matches_the_datamodel() {
        let body = ConnectionCollection {
            connections: vec![ConnectionResponse {
                connection_id: "c".into(),
                conn_type: "postgres".into(),
                description: None,
                host: Some("h".into()),
                login: None,
                schema: Some("s".into()),
                port: Some(5432),
                password: Some(MASK.into()),
                extra: Some("{}".into()),
                team_name: None,
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"connections":[{"connection_id":"c","conn_type":"postgres","description":null,"host":"h","login":null,"schema":"s","port":5432,"password":"***","extra":"{}","team_name":null}],"total_entries":1}"#
        );
    }

    #[test]
    fn empty_collections_match_the_recorded_bodies() {
        // Same literals as input-026-get-api.body and input-027-get-api.body.
        assert_eq!(
            VariableCollection {
                variables: vec![],
                total_entries: 0
            }
            .to_json(),
            r#"{"variables":[],"total_entries":0}"#
        );
        assert_eq!(
            ConnectionCollection {
                connections: vec![],
                total_entries: 0
            }
            .to_json(),
            r#"{"connections":[],"total_entries":0}"#
        );
    }

    #[test]
    fn slots_follow_the_pool_model() {
        assert_eq!(occupied_slots(2, 3, 4, false), 5);
        assert_eq!(occupied_slots(2, 3, 4, true), 9);
        assert_eq!(open_slots(128, 5), 123);
        assert_eq!(open_slots(-1, 5), -1);
    }

    #[test]
    fn sensitive_names_match_like_the_masker() {
        for name in [
            "password",
            "Password",
            "my_token",
            "privateKey",
            "APIKey",
            "proxy_url",
            // Whole-name fields added in 3.4.1, with camelCase and extra__ prefixes.
            "app_key",
            "APP_KEY",
            "certificate",
            "credential",
            "keytab",
            "kube_config",
            "KUBE_CONFIG",
            "oauth",
            "routing_key",
            "thumbprint",
            "write_key",
            "extra__kubernetes__kube_config",
            "kubeConfig",
            "routingKey",
            "extra__aws__appKey",
        ] {
            assert!(should_hide_value_for_key(name), "{name} should be hidden");
        }
        for name in [
            "host",
            "username",
            "monkey",
            "schema",
            "kube_config_path",
            "kubeConfigPath",
            "extra__kubernetes__kube_config_path",
            "credential_config_file",
            "certificate_path",
            "service_principal_oauth",
        ] {
            assert!(!should_hide_value_for_key(name), "{name} should be visible");
        }
    }

    #[test]
    fn whole_name_fields_mask_and_merge_in_connection_extra() {
        let extra = r#"{"kube_config":"secret","kube_config_path":"/k","routingKey":"rk","credential":"c","host":"h"}"#;
        assert_eq!(
            connection_extra(Some(extra), false),
            Ok(Some(
                r#"{"kube_config": "***", "kube_config_path": "/k", "routingKey": "***", "credential": "***", "host": "h"}"#
                    .to_string()
            ))
        );
        assert_eq!(
            merge_masked_extra(
                r#"{"kube_config":"***","kube_config_path":"/new","host":"new"}"#,
                Some(extra)
            )
            .unwrap(),
            r#"{"kube_config":"secret","kube_config_path":"/new","host":"new"}"#
        );
    }

    #[test]
    fn redacted_variable_patch_restores_secrets_and_keeps_edits() {
        let stored = r#"{"config":{"password":"secret","next":{"api_key":"k","next_again":{"token":"t"}}},"host":"old"}"#;
        let redacted = variable_value("conf", stored, false).unwrap();
        assert!(redacted.contains("***"));
        assert_eq!(
            serde_json::from_str::<Value>(&restore_redacted_variable_value(
                "conf",
                &redacted,
                Some(stored)
            ))
            .unwrap(),
            json(stored)
        );

        let edited = r#"{"config":{"password":"new","next":{"api_key":"***","next_again":{"token":"***"},"added":"x"}},"host":"old"}"#;
        let expected = r#"{"config":{"password":"new","next":{"api_key":"k","next_again":{"token":"t"},"added":"x"}},"host":"old"}"#;
        let restored = restore_redacted_variable_value("conf", edited, Some(stored));
        assert_eq!(
            serde_json::from_str::<Value>(&restored).unwrap(),
            json(expected)
        );
        assert!(restored.contains("\n  \"config\": {\n"));

        // Sensitive variable keys restore a top-level mask at any depth.
        assert_eq!(
            restore_redacted_variable_value("db_password", "***", Some("hunter2")),
            "hunter2"
        );
        assert_eq!(
            restore_redacted_variable_value("plain", "***", Some("old")),
            "***"
        );
        assert_eq!(
            restore_redacted_variable_value("plain", "new", Some("old")),
            "new"
        );
        let deep_old =
            r#"{"a":{"b":{"c":{"d":{"e":{"f":{"token":"some_token"}}}}}},"schedule":"0 7 * * *"}"#;
        let deep_redacted = variable_value("deep", deep_old, false).unwrap();
        assert!(deep_redacted.contains("***"));
        let deep_edited = deep_redacted.replace("0 7 * * *", "0 6 * * *");
        let deep_restored = restore_redacted_variable_value("deep", &deep_edited, Some(deep_old));
        let mut deep_expected = json(deep_old);
        deep_expected["schedule"] = serde_json::json!("0 6 * * *");
        assert_eq!(
            serde_json::from_str::<Value>(&deep_restored).unwrap(),
            deep_expected
        );

        // A deleted key stays deleted; a new key comes from the new value.
        assert_eq!(
            serde_json::from_str::<Value>(&restore_redacted_variable_value(
                "conf",
                r#"{"host":"new"}"#,
                Some(r#"{"host":"old","password":"s"}"#)
            ))
            .unwrap(),
            json(r#"{"host":"new"}"#)
        );
        assert_eq!(
            restore_redacted_variable_value("conf", r#"{"a":1}"#, None),
            r#"{"a":1}"#
        );
    }

    #[test]
    fn python_pretty_json_matches_json_dumps_indent_two() {
        let value = json(r#"{"a":1,"b":[1,"é",{"c":null}],"d":{}}"#);
        assert_eq!(
            py_json_pretty(&value),
            "{\n  \"a\": 1,\n  \"b\": [\n    1,\n    \"\\u00e9\",\n    {\n      \"c\": null\n    }\n  ],\n  \"d\": {}\n}"
        );
    }

    #[test]
    fn redaction_masks_sensitive_leaves_and_keeps_the_rest() {
        let value = json(
            r#"{"password": "hunter2", "host": "h", "nested": {"token": "x", "n": 7}, "list": ["a", {"password": "y"}]}"#,
        );
        assert_eq!(
            py_json_dumps(&redact(&value, None)),
            r#"{"password": "***", "host": "h", "nested": {"token": "***", "n": 7}, "list": ["a", {"password": "***"}]}"#
        );
        // A sensitive name passed for the whole value masks every string below it.
        assert_eq!(
            py_json_dumps(&redact(
                &json(r#"{"password": "x", "n": 2}"#),
                Some("db_password")
            )),
            r#"{"password": "***", "n": 2}"#
        );
    }

    #[test]
    fn json_dumps_matches_python() {
        // Expected strings produced by python3 -c 'import json; ...'.
        let value = json(r#"{"a": 1, "b": [1, 2.5, "x"], "c": null, "d": true}"#);
        assert_eq!(
            py_json_dumps(&value),
            r#"{"a": 1, "b": [1, 2.5, "x"], "c": null, "d": true}"#
        );
        let value = json(r#"{"é": "\u0001\t\"q\"", "n": -3, "g": 1.0}"#);
        assert_eq!(
            py_json_dumps(&value),
            r#"{"\u00e9": "\u0001\t\"q\"", "n": -3, "g": 1.0}"#
        );
        assert_eq!(py_json_dumps(&json("123")), "123");
        assert_eq!(py_json_dumps(&json(r#""plain""#)), r#""plain""#);
        assert_eq!(py_json_dumps(&json("{}")), "{}");
        assert_eq!(py_json_dumps(&json("[]")), "[]");
    }

    #[test]
    fn variable_value_redacts_and_redumps() {
        assert_eq!(
            variable_value("plain", "hello", false).as_deref(),
            Some("hello")
        );
        assert_eq!(
            variable_value("conf", r#"{"a": 1,"b": [2]}"#, false).as_deref(),
            Some(r#"{"a": 1, "b": [2]}"#)
        );
        assert_eq!(
            variable_value("conf", r#"{"password": "x", "host": "h"}"#, false).as_deref(),
            Some(r#"{"password": "***", "host": "h"}"#)
        );
        assert_eq!(
            variable_value("db_password", "hunter2", false).as_deref(),
            Some("***")
        );
        // Encrypted values are not decrypted (documented shortcut).
        assert_eq!(variable_value("enc", "gAAAAA", true), None);
    }

    #[test]
    fn connection_secrets_are_masked() {
        assert_eq!(connection_password(Some("hunter2")).as_deref(), Some("***"));
        assert_eq!(connection_password(None), None);
        assert_eq!(connection_extra(None, false), Ok(None));
        assert_eq!(connection_extra(Some(""), false), Ok(Some(String::new())));
        assert_eq!(
            connection_extra(Some(r#"{"password":"x","host":"h"}"#), false),
            Ok(Some(r#"{"password": "***", "host": "h"}"#.to_string()))
        );
        // Encrypted extras are not decrypted (documented shortcut).
        assert_eq!(connection_extra(Some(r#"{"a":1}"#), true), Ok(None));
        assert!(connection_extra(Some("not json"), false).is_err());
    }

    #[test]
    fn pool_list_query_parses_like_fastapi() {
        let params =
            PoolListParams::parse("limit=25&offset=2&order_by=-name&pool_name_pattern=ui_parity")
                .unwrap();
        assert_eq!(params.limit, Some(25));
        assert_eq!(params.offset, 2);
        assert_eq!(params.order_by, ["-name"]);
        assert_eq!(params.pool_name_pattern.as_deref(), Some("ui_parity"));
        assert!(params.pool_name_prefix_pattern.is_none());

        let prefix = PoolListParams::parse("pool_name_prefix_pattern=default%5Fpool").unwrap();
        assert_eq!(
            prefix.pool_name_prefix_pattern.as_deref(),
            Some("default_pool")
        );
        assert!(PoolListParams::parse("").unwrap().order_by.is_empty());
    }

    #[test]
    fn update_merges_redacted_passwords_and_sensitive_extra_keys() {
        assert_eq!(
            merge_masked_extra(
                r#"{"password":"***","host":"h","token":"***"}"#,
                Some(r#"{"password":"real","host":"old","token":"secret"}"#)
            )
            .unwrap(),
            r#"{"password":"real","host":"h","token":"secret"}"#
        );
        assert_eq!(
            merge_masked_extra(r#"{"password":"new"}"#, Some(r#"{"password":"old"}"#)).unwrap(),
            r#"{"password":"new"}"#
        );
        assert_eq!(
            merge_masked_extra(r#"{"a":1}"#, None).unwrap(),
            r#"{"a":1}"#
        );
        // Nested objects under a sensitive key are force-sensitive.
        assert_eq!(
            merge_masked_extra(
                r#"{"config":{"token":"***","url":"new"}}"#,
                Some(r#"{"config":{"token":"secret","url":"old"}}"#)
            )
            .unwrap(),
            r#"{"config":{"token":"secret","url":"new"}}"#
        );
    }

    #[test]
    fn connection_list_query_parses_like_fastapi() {
        let params = ConnectionListParams::parse(
            "limit=25&offset=2&order_by=-conn_type&connection_id_prefix_pattern=ui%5Fparity",
        )
        .unwrap();
        assert_eq!(params.limit, Some(25));
        assert_eq!(params.offset, 2);
        assert_eq!(params.order_by, ["-conn_type"]);
        assert_eq!(
            params.connection_id_prefix_pattern.as_deref(),
            Some("ui_parity")
        );
        assert!(params.connection_id_pattern.is_none());

        let advanced =
            ConnectionListParams::parse("connection_id_pattern=ui%7Chttp&order_by=connection_id")
                .unwrap();
        assert_eq!(advanced.connection_id_pattern.as_deref(), Some("ui|http"));
        assert_eq!(advanced.order_by, ["connection_id"]);
        assert!(matches!(
            ConnectionListParams::parse("order_by=password"),
            Err(PoolListError::Disallowed(name)) if name == "password"
        ));
        assert!(matches!(
            ConnectionListParams::parse("connection_id_pattern=x&unknown=1"),
            Err(PoolListError::BadRequest(message)) if message.contains("unknown")
        ));
    }

    #[test]
    fn connection_list_query_rejects_more_than_ten_order_terms() {
        let many = (0..10)
            .map(|_| "order_by=conn_id")
            .chain(["order_by=nope"])
            .collect::<Vec<_>>()
            .join("&");
        assert!(
            matches!(ConnectionListParams::parse(&many), Err(PoolListError::BadRequest(message)) if message.starts_with("Ordering with more than 10 parameters"))
        );
    }

    #[test]
    fn connection_order_maps_the_ui_names_and_appends_the_primary_key() {
        let mut params = ConnectionListParams::default();
        assert_eq!(connection_order(&params), "id asc");

        params.order_by = vec!["-connection_id".to_string(), "port".to_string()];
        assert_eq!(connection_order(&params), "conn_id desc, port asc, id desc");

        params.order_by = vec!["conn_id".to_string(), "-conn_type".to_string()];
        assert_eq!(
            connection_order(&params),
            "conn_id asc, conn_type desc, id asc"
        );
    }

    #[test]
    fn pool_list_query_rejects_bad_values() {
        assert!(matches!(
            PoolListParams::parse("order_by=occupied_slots"),
            Err(PoolListError::Disallowed(name)) if name == "occupied_slots"
        ));
        assert!(matches!(
            PoolListParams::parse("limit=-1"),
            Err(PoolListError::Invalid { field, .. }) if field == "limit"
        ));
        assert!(matches!(
            PoolListParams::parse("offset=nope"),
            Err(PoolListError::Invalid { field, .. }) if field == "offset"
        ));
        assert!(matches!(
            PoolListParams::parse("unknown=1"),
            Err(PoolListError::BadRequest(_))
        ));
        assert!(matches!(
            PoolListParams::parse(
                "pool_name_pattern=a&pool_name_prefix_pattern=b"
            ),
            Err(PoolListError::BadRequest(message)) if message.contains("Cannot specify both")
        ));
        let many = (0..10)
            .map(|_| "order_by=name")
            .chain(["order_by=nope"])
            .collect::<Vec<_>>()
            .join("&");
        assert!(
            matches!(PoolListParams::parse(&many), Err(PoolListError::BadRequest(message)) if message.starts_with("Ordering with more than 10 parameters"))
        );
    }

    #[test]
    fn pool_order_defaults_to_the_primary_key_and_follows_the_first_direction() {
        assert_eq!(pool_order(&PoolListParams::default()), "p.id asc");
        let descending = PoolListParams {
            order_by: vec!["-pool".to_string(), "name".to_string()],
            ..PoolListParams::default()
        };
        assert_eq!(
            pool_order(&descending),
            "p.pool desc, p.pool asc, p.id desc"
        );
    }

    #[test]
    fn pool_error_bodies_match_the_fastapi_shapes() {
        let disallowed = PoolListError::Disallowed("open_slots".to_string());
        assert_eq!(disallowed.status(), 400);
        assert_eq!(
            disallowed.body(),
            r#"{"detail":"Ordering with 'open_slots' is disallowed or the attribute does not exist on the model"}"#
        );
        let invalid = PoolListError::Invalid {
            field: "limit".to_string(),
            input: "-1".to_string(),
            message: "Input should be a valid integer greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        };
        assert_eq!(invalid.status(), 422);
        assert!(invalid.body().contains(r#""ctx":{"ge":0}"#));
    }

    #[test]
    fn variable_list_query_parses_like_fastapi() {
        let params = VariableListParams::parse(
            "limit=30&offset=60&order_by=-_val&variable_key_pattern=ui_parity",
        )
        .unwrap();
        assert_eq!(params.limit, Some(30));
        assert_eq!(params.offset, 60);
        assert_eq!(params.order_by, ["-_val"]);
        assert_eq!(params.variable_key_pattern.as_deref(), Some("ui_parity"));
        assert!(params.variable_key_prefix_pattern.is_none());

        let prefix = VariableListParams::parse("variable_key_prefix_pattern=ui%5F").unwrap();
        assert_eq!(prefix.variable_key_prefix_pattern.as_deref(), Some("ui_"));
        assert!(VariableListParams::parse("").unwrap().order_by.is_empty());
    }

    #[test]
    fn variable_list_query_rejects_bad_values() {
        assert!(matches!(
            VariableListParams::parse("order_by=val"),
            Err(VariableListError::Disallowed(name)) if name == "val"
        ));
        assert!(matches!(
            VariableListParams::parse("limit=-1"),
            Err(VariableListError::Invalid { field, .. }) if field == "limit"
        ));
        assert!(matches!(
            VariableListParams::parse("unknown=1"),
            Err(VariableListError::BadRequest(_))
        ));
        assert!(matches!(
            VariableListParams::parse(
                "variable_key_pattern=a&variable_key_prefix_pattern=b"
            ),
            Err(VariableListError::BadRequest(message)) if message.contains("Cannot specify both")
        ));
        let many = (0..10)
            .map(|_| "order_by=key")
            .chain(["order_by=nope"])
            .collect::<Vec<_>>()
            .join("&");
        assert!(
            matches!(VariableListParams::parse(&many), Err(VariableListError::BadRequest(message)) if message.starts_with("Ordering with more than 10 parameters"))
        );
    }

    #[test]
    fn variable_order_maps_the_model_aliases() {
        assert_eq!(variable_order(&VariableListParams::default()), "id asc");
        let ordered = VariableListParams {
            order_by: vec!["key".to_string(), "-_val".to_string()],
            ..VariableListParams::default()
        };
        assert_eq!(variable_order(&ordered), "key asc, val desc, id asc");
        let descending = VariableListParams {
            order_by: vec!["-key".to_string()],
            ..VariableListParams::default()
        };
        assert_eq!(variable_order(&descending), "key desc, id desc");
    }
}
