//! `GET/PATCH /execution/connection-tests/*` (`routes/connection_tests.py`).

use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

#[derive(Debug, Serialize)]
pub struct ConnectionData {
    pub conn_id: String,
    pub conn_type: String,
    pub host: Option<String>,
    pub login: Option<String>,
    pub password: Option<String>,
    #[serde(rename = "schema")]
    pub schema: Option<String>,
    pub port: Option<i32>,
    pub extra: Option<String>,
}

fn fernet_keys() -> Option<String> {
    airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty())
}

fn decrypt_fernet(token: &str) -> Option<String> {
    let keys = fernet_keys()?;
    let plain = airflow_fernet::decrypt(token, &keys).ok()?;
    String::from_utf8(plain).ok()
}

fn decrypt(value: Option<String>, encrypted: bool) -> Result<Option<String>, ExecutionError> {
    match (value, encrypted) {
        (Some(value), true) => decrypt_fernet(&value)
            .map(Some)
            .ok_or_else(|| ExecutionError::Internal("cannot decrypt a connection secret".into())),
        (value, _) => Ok(value),
    }
}

pub async fn get_connection(pool: &PgPool, id: &str) -> Result<ConnectionData, ExecutionError> {
    let ct_id = uuid::Uuid::parse_str(id)
        .map_err(|_| ExecutionError::NotFound(serde_json::json!({ "reason": "not_found", "message": format!("Connection test {id} not found") })))?;

    let mut tx = pool.begin().await.map_err(ExecutionError::Database)?;
    let row = sqlx::query(
        "select connection_id, conn_type, host, login, password, \"schema\", port, extra, \
                is_encrypted, is_extra_encrypted, state \
           from connection_test_request where id = $1 for update",
    )
    .bind(ct_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(ExecutionError::Database)?;
    let Some(row) = row else {
        let _ = tx.rollback().await;
        return Err(ExecutionError::NotFound(serde_json::json!({
            "reason": "not_found",
            "message": format!("Connection test {id} not found"),
        })));
    };
    let state: String = row.try_get("state").map_err(ExecutionError::Database)?;
    if state != "pending" && state != "queued" {
        let _ = tx.rollback().await;
        return Err(ExecutionError::Conflict(serde_json::json!({
            "reason": "conflict",
            "message": format!(
                "Connection test {id} is in state {state}; credentials can only be fetched once while PENDING or QUEUED."
            ),
        })));
    }
    let conn_id: String = row
        .try_get("connection_id")
        .map_err(ExecutionError::Database)?;
    let conn_type: String = row.try_get("conn_type").map_err(ExecutionError::Database)?;
    let host: Option<String> = row.try_get("host").map_err(ExecutionError::Database)?;
    let login: Option<String> = row.try_get("login").map_err(ExecutionError::Database)?;
    let password: Option<String> = row.try_get("password").map_err(ExecutionError::Database)?;
    let is_encrypted: bool = row
        .try_get("is_encrypted")
        .map_err(ExecutionError::Database)?;
    let schema: Option<String> = row.try_get("schema").map_err(ExecutionError::Database)?;
    let port: Option<i32> = row.try_get("port").map_err(ExecutionError::Database)?;
    let extra: Option<String> = row.try_get("extra").map_err(ExecutionError::Database)?;
    let is_extra_encrypted: bool = row
        .try_get("is_extra_encrypted")
        .map_err(ExecutionError::Database)?;

    // decrypt before committing so a failure rolls back the RUNNING transition
    let password = decrypt(password, is_encrypted)?;
    let extra = decrypt(extra, is_extra_encrypted)?;

    sqlx::query(
        "update connection_test_request set state = 'running', updated_at = timezone('utc', now()) where id = $1",
    )
    .bind(ct_id)
    .execute(&mut *tx)
    .await
    .map_err(ExecutionError::Database)?;
    tx.commit().await.map_err(ExecutionError::Database)?;

    Ok(ConnectionData {
        conn_id,
        conn_type,
        host,
        login,
        password,
        schema,
        port,
        extra,
    })
}

pub async fn patch(
    pool: &PgPool,
    id: &str,
    state: &str,
    result_message: Option<&str>,
) -> Result<(), ExecutionError> {
    // validate terminal state handled by caller; here assume valid.
    let ct_id = uuid::Uuid::parse_str(id)
        .map_err(|_| ExecutionError::NotFound(serde_json::json!({ "reason": "not_found", "message": format!("Connection test {id} not found") })))?;

    let mut tx = pool.begin().await.map_err(ExecutionError::Database)?;
    // fetch needed fields for commit
    let row = sqlx::query(
        "select state, commit_on_success, commit_allows_update, connection_id, conn_type, host, login, \
                password, \"schema\", port, extra, is_encrypted, is_extra_encrypted, team_name \
           from connection_test_request where id = $1 for update",
    )
    .bind(ct_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(ExecutionError::Database)?;
    let Some(row) = row else {
        let _ = tx.rollback().await;
        return Err(ExecutionError::NotFound(serde_json::json!({
            "reason": "not_found",
            "message": format!("Connection test {id} not found"),
        })));
    };
    let current_state: String = row.try_get("state").map_err(ExecutionError::Database)?;
    let terminal_states = ["success", "failed"];
    if terminal_states.contains(&current_state.as_str()) {
        let _ = tx.rollback().await;
        return Err(ExecutionError::Conflict(serde_json::json!({
            "reason": "conflict",
            "message": format!("Connection test {id} is already in terminal state: {current_state}"),
        })));
    }
    let active_states = ["pending", "queued", "running"];
    if !active_states.contains(&current_state.as_str()) {
        let _ = tx.rollback().await;
        return Err(ExecutionError::Conflict(serde_json::json!({
            "reason": "conflict",
            "message": format!("Connection test {id} is not in an active state: {current_state}"),
        })));
    }

    let commit_on_success: bool = row
        .try_get("commit_on_success")
        .map_err(ExecutionError::Database)?;
    let commit_allows_update: bool = row
        .try_get("commit_allows_update")
        .map_err(ExecutionError::Database)?;

    // update state/result
    sqlx::query(
        "update connection_test_request \
            set state = $2, result_message = $3, active_connection_id = NULL, updated_at = timezone('utc', now()) \
          where id = $1",
    )
    .bind(ct_id)
    .bind(state)
    .bind(result_message)
    .execute(&mut *tx)
    .await
    .map_err(ExecutionError::Database)?;

    if state == "success" && commit_on_success {
        let connection_id: String = row
            .try_get("connection_id")
            .map_err(ExecutionError::Database)?;
        let conn_type: String = row.try_get("conn_type").map_err(ExecutionError::Database)?;
        let host: Option<String> = row.try_get("host").map_err(ExecutionError::Database)?;
        let login: Option<String> = row.try_get("login").map_err(ExecutionError::Database)?;
        let password: Option<String> = row.try_get("password").map_err(ExecutionError::Database)?;
        let is_encrypted: bool = row
            .try_get("is_encrypted")
            .map_err(ExecutionError::Database)?;
        let schema: Option<String> = row.try_get("schema").map_err(ExecutionError::Database)?;
        let port: Option<i32> = row.try_get("port").map_err(ExecutionError::Database)?;
        let extra: Option<String> = row.try_get("extra").map_err(ExecutionError::Database)?;
        let is_extra_encrypted: bool = row
            .try_get("is_extra_encrypted")
            .map_err(ExecutionError::Database)?;
        let team_name: Option<String> =
            row.try_get("team_name").map_err(ExecutionError::Database)?;

        let existing: Option<bool> =
            sqlx::query_scalar("select exists(select 1 from connection where conn_id = $1)")
                .bind(&connection_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(ExecutionError::Database)?;

        let mut committed = true;
        if !existing.unwrap_or(false) {
            sqlx::query(
                "insert into connection (conn_id, conn_type, host, login, password, \"schema\", port, extra, \
                                         is_encrypted, is_extra_encrypted, team_name) \
                 values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
            )
            .bind(&connection_id)
            .bind(&conn_type)
            .bind(&host)
            .bind(&login)
            .bind(&password)
            .bind(&schema)
            .bind(port)
            .bind(&extra)
            .bind(is_encrypted)
            .bind(is_extra_encrypted)
            .bind(&team_name)
            .execute(&mut *tx)
            .await
            .map_err(ExecutionError::Database)?;
        } else if commit_allows_update {
            // Match 3.4.1 ConnectionTestRequest.commit_to_connection_table(): only connection
            // fields are updated; team ownership is unchanged on an existing row.
            sqlx::query(
                "update connection set conn_type=$2, host=$3, login=$4, password=$5, \"schema\"=$6, \
                                    port=$7, extra=$8, is_encrypted=$9, is_extra_encrypted=$10 \
                 where conn_id=$1",
            )
            .bind(&connection_id)
            .bind(&conn_type)
            .bind(&host)
            .bind(&login)
            .bind(&password)
            .bind(&schema)
            .bind(port)
            .bind(&extra)
            .bind(is_encrypted)
            .bind(is_extra_encrypted)
            .execute(&mut *tx)
            .await
            .map_err(ExecutionError::Database)?;
        } else {
            committed = false;
        }

        if !committed {
            // revert state to failed with fixed message
            sqlx::query(
                "update connection_test_request \
                    set state = 'failed', result_message = $2, active_connection_id = NULL, updated_at = timezone('utc', now()) \
                  where id = $1",
            )
            .bind(ct_id)
            .bind(format!(
                "Connection test succeeded, but connection `{}` was created by another request after this test was queued, so the tested values were not saved.",
                connection_id
            ))
            .execute(&mut *tx)
            .await
            .map_err(ExecutionError::Database)?;
        }
    }

    tx.commit().await.map_err(ExecutionError::Database)?;
    Ok(())
}

// expose fernet helpers via secrets module re-exports
