//! `GET /execution/variables/keys`, `GET|PUT|DELETE /execution/variables/{key}` and
//! `GET /execution/connections/{id}` — the lookups a task performs through its supervisor.
//!
//! Sources: `execution_api/routes/variables.py:74-190` and `connections.py:59-88` (routing and
//! error shapes), `execution_api/datamodels/variable.py:27-45` and `connection.py:35-51` (wire
//! models), `secrets/environment_variables.py:50-79` plus `secrets/metastore.py:38-88` (search
//! order and query filters), and `models/{variable,crypto}.py` (Fernet at rest).
//!
//! The reference consults every configured secrets backend, defaulting to environment variables
//! then the metastore (`secrets/base_secrets.py:36-39`). Variables honour that order; connections
//! only read the database (`shortcut` in [`connection`]).

use serde::Serialize;
use serde_json::json;
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `VariableKeysResponse` (`datamodels/variable.py:41-45`).
#[derive(Debug, Serialize)]
pub struct VariableKeys {
    pub keys: Vec<String>,
    pub total_entries: i64,
}

/// `VariableResponse` (`datamodels/variable.py:27-33`): the field is `val` but the alias is
/// `value`, and FastAPI serialises by alias.
#[derive(Debug, Serialize)]
pub struct Variable {
    pub key: String,
    pub value: Option<String>,
}

/// `ConnectionResponse` (`datamodels/connection.py:35-51`): eight fields, no `description` and no
/// `team_name`, and no redaction — the task needs the real secret.
#[derive(Debug, Serialize)]
pub struct Connection {
    pub conn_id: String,
    pub conn_type: String,
    pub host: Option<String>,
    pub schema: Option<String>,
    pub login: Option<String>,
    pub password: Option<String>,
    pub port: Option<i32>,
    pub extra: Option<String>,
}

/// `get_variable_keys` (`routes/variables.py:74-116`): ordered keys, prefix-filtered.
pub async fn variable_keys(
    pool: &PgPool,
    prefix: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<VariableKeys, ExecutionError> {
    let pattern = prefix.map(|prefix| format!("{}%", escape_like(prefix)));
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from variable where ($1::text is null or key like $1 escape '\\')",
    )
    .bind(&pattern)
    .fetch_one(pool)
    .await?;
    let rows = sqlx::query(
        r#"
        select key from variable
         where ($1::text is null or key like $1 escape '\')
         order by key
         limit $2 offset $3
        "#,
    )
    .bind(&pattern)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    let keys = rows
        .iter()
        .map(|row| row.try_get("key"))
        .collect::<Result<Vec<String>, _>>()?;
    Ok(VariableKeys {
        keys,
        total_entries,
    })
}

/// `get_variable` (`routes/variables.py:118-136`): environment first, then the metastore.
pub async fn get_variable(pool: &PgPool, key: &str) -> Result<Variable, ExecutionError> {
    if let Some(value) = environment_variable(key) {
        return Ok(Variable {
            key: key.to_string(),
            value: Some(value),
        });
    }
    let row = sqlx::query(
        "select val, is_encrypted from variable where key = $1 and team_name is null limit 1",
    )
    .bind(key)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(not_found_variable(key));
    };
    let stored: String = row.try_get("val")?;
    let is_encrypted: bool = row.try_get("is_encrypted")?;
    // `Variable.get` returns `None` when the ciphertext cannot be read, and the route turns that
    // `None` into the same 404 as a missing key (`models/variable.py:92-108,229-234`).
    let value = match is_encrypted {
        true => decrypt(&stored).ok_or_else(|| not_found_variable(key))?,
        false => stored,
    };
    Ok(Variable {
        key: key.to_string(),
        value: Some(value),
    })
}

/// `put_variable` (`routes/variables.py:139-160`): `Variable.set`, an upsert keyed by `key`.
pub async fn set_variable(
    pool: &PgPool,
    key: &str,
    value: Option<&str>,
    description: Option<&str>,
) -> Result<(), ExecutionError> {
    // `Variable.set(... serialize_json=False)` stores `str(value)`, so a null becomes "None"
    // (`models/variable.py:288-292`).
    let plain = value.unwrap_or("None");
    let (stored, is_encrypted) = match fernet_keys() {
        Some(keys) => (
            airflow_fernet::encrypt(plain.as_bytes(), &keys)
                .map_err(|err| ExecutionError::Internal(format!("{err:?}")))?,
            true,
        ),
        None => (plain.to_string(), false),
    };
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
    .bind(stored)
    .bind(description)
    .bind(is_encrypted)
    .execute(pool)
    .await?;
    Ok(())
}

/// `delete_variable` (`routes/variables.py:163-190`): deletes the unteamed row, no 404.
pub async fn delete_variable(pool: &PgPool, key: &str) -> Result<(), ExecutionError> {
    sqlx::query("delete from variable where key = $1 and team_name is null")
        .bind(key)
        .execute(pool)
        .await?;
    Ok(())
}

/// `get_connection` (`routes/connections.py:59-88`): the metastore row with its secrets decrypted.
pub async fn connection(pool: &PgPool, conn_id: &str) -> Result<Connection, ExecutionError> {
    // shortcut: env-var connections (`AIRFLOW_CONN_<ID>`, `secrets/environment_variables.py:50-60`)
    // are not consulted; the deployment defines none. Upgrade when one appears, because the URI
    // parser has dialect-specific host/path rules (`models/connection.py:236-271`).
    let row = sqlx::query(
        r#"
        select conn_id, conn_type, host, schema, login, port, password, extra,
               is_encrypted, is_extra_encrypted
          from connection
         where conn_id = $1 and team_name is null
         limit 1
        "#,
    )
    .bind(conn_id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("Connection with ID {conn_id} not found"),
        })));
    };
    let password: Option<String> = row.try_get("password")?;
    let is_encrypted: bool = row.try_get("is_encrypted")?;
    let extra: Option<String> = row.try_get("extra")?;
    let is_extra_encrypted: bool = row.try_get("is_extra_encrypted")?;
    Ok(Connection {
        conn_id: row.try_get("conn_id")?,
        conn_type: row.try_get("conn_type")?,
        host: row.try_get("host")?,
        schema: row.try_get("schema")?,
        login: row.try_get("login")?,
        password: secret(password, is_encrypted)?,
        port: row.try_get("port")?,
        extra: secret(extra, is_extra_encrypted)?,
    })
}

/// `FernetFieldsMixin.get_password`/`get_extra`: decrypt when flagged, raise otherwise
/// (`models/crypto.py:107-135`).
fn secret(value: Option<String>, encrypted: bool) -> Result<Option<String>, ExecutionError> {
    match (value, encrypted) {
        (Some(value), true) => decrypt(&value)
            .map(Some)
            .ok_or_else(|| ExecutionError::Internal("cannot decrypt a connection secret".into())),
        (value, _) => Ok(value),
    }
}

fn not_found_variable(key: &str) -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": format!("Variable with key '{key}' not found"),
    }))
}

/// `AIRFLOW_VAR_<KEY>` (`secrets/environment_variables.py:62-79`).
fn environment_variable(key: &str) -> Option<String> {
    std::env::var(format!("AIRFLOW_VAR_{}", key.to_uppercase())).ok()
}

/// `[core] fernet_key` as the comma-separated key list the reference accepts.
fn fernet_keys() -> Option<String> {
    airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty())
}

fn decrypt(token: &str) -> Option<String> {
    let keys = fernet_keys()?;
    let plain = airflow_fernet::decrypt(token, &keys).ok()?;
    String::from_utf8(plain).ok()
}

/// `LIKE prefix%` with `autoescape=True`: the wildcards and the escape char are escaped.
fn escape_like(prefix: &str) -> String {
    let mut escaped = String::with_capacity(prefix.len());
    for c in prefix.chars() {
        if matches!(c, '\\' | '%' | '_') {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::escape_like;

    #[test]
    fn like_prefix_escapes_wildcards() {
        assert_eq!(escape_like("a_b%c\\d"), "a\\_b\\%c\\\\d");
        assert_eq!(escape_like("plain"), "plain");
    }
}
