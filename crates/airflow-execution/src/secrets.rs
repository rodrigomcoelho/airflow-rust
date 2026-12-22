//! `GET /execution/variables/keys`, `GET|PUT|DELETE /execution/variables/{key}` and
//! `GET /execution/connections/{id}` — the lookups a task performs through its supervisor.
//!
//! Sources: `execution_api/routes/variables.py:74-190` and `connections.py:59-88` (routing and
//! error shapes), `execution_api/datamodels/variable.py:27-45` and `connection.py:35-51` (wire
//! models), `secrets/environment_variables.py:50-79` plus `secrets/metastore.py:38-88` (search
//! order and query filters), `models/{variable,connection}.py` (the backend chain and Fernet at
//! rest), and `execution_api/security.py:363-419` (`team_name` from the task or callback).
//!
//! The order is the reference's `ensure_secrets_loaded()`: a configured `[secrets] backend`
//! first, then the environment backend, then the metastore. A configured backend is Python code
//! and runs in the child from [`crate::secrets_child`]; the other two are implemented here.

use serde::Serialize;
use serde_json::json;
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;
use crate::secrets_child::{self, Lookup};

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

/// An authoritative backend deny. The route documents 403, but 3.4.1 has no handler for
/// `AirflowSecretsBackendAccessDenied` and its api-server answers 500 with the generic body; the
/// deny still stops the search instead of falling through to a less restrictive backend.
fn denied() -> ExecutionError {
    ExecutionError::UnhandledError
}

/// `get_variable_keys` (`routes/variables.py:74-116`): ordered keys, prefix-filtered and, in
/// multi-team, restricted to the caller's team (a team-less caller sees every key).
pub async fn variable_keys(
    pool: &PgPool,
    team: Option<&str>,
    prefix: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<VariableKeys, ExecutionError> {
    let pattern = prefix.map(|prefix| format!("{}%", escape_like(prefix)));
    let total_entries: i64 = sqlx::query_scalar(
        r#"
        select count(*) from variable
         where ($1::text is null or key like $1 escape '\')
           and ($2::text is null or team_name = $2)
        "#,
    )
    .bind(&pattern)
    .bind(team)
    .fetch_one(pool)
    .await?;
    let rows = sqlx::query(
        r#"
        select key from variable
         where ($1::text is null or key like $1 escape '\')
           and ($2::text is null or team_name = $2)
         order by key
         limit $3 offset $4
        "#,
    )
    .bind(&pattern)
    .bind(team)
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

/// `get_variable` (`routes/variables.py:118-136`): the backend chain, then the metastore.
pub async fn get_variable(
    pool: &PgPool,
    team: Option<&str>,
    key: &str,
) -> Result<Variable, ExecutionError> {
    match secrets_child::variable(key, team).await {
        Lookup::Found(value) => {
            return Ok(Variable {
                key: key.to_string(),
                value: Some(value),
            });
        }
        Lookup::Denied => return Err(denied()),
        Lookup::Failed => return Err(ExecutionError::UnhandledError),
        Lookup::NotFound => {}
    }
    if let Some(value) = environment_variable(key, team) {
        return Ok(Variable {
            key: key.to_string(),
            value: Some(value),
        });
    }
    let row = sqlx::query(
        r#"
        select val, is_encrypted from variable
         where key = $1 and (team_name = $2 or team_name is null)
         limit 1
        "#,
    )
    .bind(key)
    .bind(team)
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
    team: Option<&str>,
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
        values ($1, $2, $3, $4, $5)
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
    .bind(team)
    .execute(pool)
    .await?;
    Ok(())
}

/// `delete_variable` (`routes/variables.py:163-190`): deletes the caller's team row or the
/// team-less one, no 404.
pub async fn delete_variable(
    pool: &PgPool,
    team: Option<&str>,
    key: &str,
) -> Result<(), ExecutionError> {
    sqlx::query("delete from variable where key = $1 and (team_name = $2 or team_name is null)")
        .bind(key)
        .bind(team)
        .execute(pool)
        .await?;
    Ok(())
}

/// `get_connection` (`routes/connections.py:59-88`): the backend chain, then the metastore row
/// with its secrets decrypted.
pub async fn connection(
    pool: &PgPool,
    team: Option<&str>,
    conn_id: &str,
) -> Result<Connection, ExecutionError> {
    match secrets_child::connection(conn_id, team).await {
        Lookup::Found(value) => {
            return Ok(Connection {
                conn_id: value.conn_id,
                conn_type: value.conn_type.ok_or_else(|| {
                    ExecutionError::Internal("secrets backend returned no conn_type".into())
                })?,
                host: value.host,
                schema: value.schema,
                login: value.login,
                password: value.password,
                port: value.port,
                extra: value.extra,
            });
        }
        Lookup::Denied => return Err(denied()),
        Lookup::Failed => return Err(ExecutionError::UnhandledError),
        Lookup::NotFound => {}
    }
    if let Some(value) = environment_connection_value(conn_id, team) {
        // A malformed environment connection is an exception in the reference backend, which
        // the dispatcher logs and skips: fall through to the metastore.
        match airflow_conn::secret::parse_env_connection(conn_id, &value) {
            Ok(parsed) => {
                let conn_type = parsed.conn_type.ok_or_else(|| {
                    ExecutionError::Internal("environment connection has no conn_type".into())
                })?;
                return Ok(Connection {
                    conn_id: parsed.conn_id,
                    conn_type,
                    host: parsed.host,
                    schema: parsed.schema,
                    login: parsed.login,
                    password: parsed.password,
                    port: parsed.port,
                    extra: parsed.extra,
                });
            }
            Err(_) => {
                // The value is a secret: only the id is named.
                eprintln!(
                    "airflow-execution: AIRFLOW_CONN_{} is malformed",
                    conn_id.to_uppercase()
                );
            }
        }
    }
    let row = sqlx::query(
        r#"
        select conn_id, conn_type, host, schema, login, port, password, extra,
               is_encrypted, is_extra_encrypted
          from connection
         where conn_id = $1 and (team_name = $2 or team_name is null)
         limit 1
        "#,
    )
    .bind(conn_id)
    .bind(team)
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

/// `EnvironmentVariablesBackend.get_variable` (`secrets/environment_variables.py:62-79`): the team
/// form only when it is non-empty, then `AIRFLOW_VAR_<KEY>` (an empty global value is a value).
fn environment_variable(key: &str, team: Option<&str>) -> Option<String> {
    environment_variable_with(key, team, airflow_config::multi_team(), |name| {
        std::env::var(name).ok()
    })
}

fn environment_variable_with(
    key: &str,
    team: Option<&str>,
    multi_team: bool,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    if multi_team && key.contains("___") {
        return None;
    }
    if let Some(team) = team
        && let Some(value) = lookup(&format!(
            "AIRFLOW_VAR__{}___{}",
            team.to_uppercase(),
            key.to_uppercase()
        ))
        && !value.is_empty()
    {
        return Some(value);
    }
    lookup(&format!("AIRFLOW_VAR_{}", key.to_uppercase()))
}

/// `EnvironmentVariablesBackend.get_conn_value` (`secrets/environment_variables.py:50-60`).
fn environment_connection_value(conn_id: &str, team: Option<&str>) -> Option<String> {
    environment_connection_value_with(conn_id, team, airflow_config::multi_team(), |name| {
        std::env::var(name).ok()
    })
}

fn environment_connection_value_with(
    conn_id: &str,
    team: Option<&str>,
    multi_team: bool,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    if multi_team && conn_id.contains("___") {
        return None;
    }
    if let Some(team) = team
        && let Some(value) = lookup(&format!(
            "AIRFLOW_CONN__{}___{}",
            team.to_uppercase(),
            conn_id.to_uppercase()
        ))
        && !value.is_empty()
    {
        return Some(value);
    }
    lookup(&format!("AIRFLOW_CONN_{}", conn_id.to_uppercase())).filter(|value| !value.is_empty())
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
    use super::{environment_connection_value_with, environment_variable_with, escape_like};

    fn env<'a>(entries: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            entries
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    }

    #[test]
    fn like_prefix_escapes_wildcards() {
        assert_eq!(escape_like("a_b%c\\d"), "a\\_b\\%c\\\\d");
        assert_eq!(escape_like("plain"), "plain");
    }

    #[test]
    fn team_environment_forms_shadow_the_global_one() {
        let lookup = env(&[
            ("AIRFLOW_VAR__TEAM_A___KEY", "team"),
            ("AIRFLOW_VAR_KEY", "global"),
        ]);
        assert_eq!(
            environment_variable_with("key", Some("team_a"), true, &lookup),
            Some("team".to_string())
        );
        assert_eq!(
            environment_variable_with("key", None, true, &lookup),
            Some("global".to_string())
        );
        // Single-team mode never passes a team, and a team-namespaced id is not read at all.
        assert_eq!(
            environment_variable_with("key", None, false, &lookup),
            Some("global".to_string())
        );
        assert_eq!(
            environment_variable_with("x___y", Some("team_a"), true, &lookup),
            None
        );
    }

    #[test]
    fn empty_team_value_falls_through_but_an_empty_global_variable_is_a_value() {
        let lookup = env(&[
            ("AIRFLOW_VAR__TEAM_A___KEY", ""),
            ("AIRFLOW_VAR_KEY", ""),
            ("AIRFLOW_CONN_ID", ""),
        ]);
        assert_eq!(
            environment_variable_with("key", Some("team_a"), true, &lookup),
            Some(String::new())
        );
        assert_eq!(
            environment_connection_value_with("id", Some("team_a"), true, &lookup),
            None
        );
    }

    #[test]
    fn connection_team_form_wins_over_the_global_one() {
        let lookup = env(&[
            ("AIRFLOW_CONN__TEAM_A___ID", "team-uri"),
            ("AIRFLOW_CONN_ID", "global-uri"),
        ]);
        assert_eq!(
            environment_connection_value_with("id", Some("team_a"), true, &lookup),
            Some("team-uri".to_string())
        );
        assert_eq!(
            environment_connection_value_with("id", None, true, &lookup),
            Some("global-uri".to_string())
        );
    }
}
