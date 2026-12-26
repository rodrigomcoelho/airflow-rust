//! `PATCH /execution/callbacks/{callback_id}/run` (`routes/callbacks.py:43-85`): exchange a
//! single-use callback token for a short-lived execution token.

use sqlx::{PgPool, Row};

use crate::port::{ExecutionError, execution_token};

pub async fn run(
    pool: &PgPool,
    refresh: Option<&crate::port::Refresh>,
    id: &str,
) -> Result<String, ExecutionError> {
    let callback_id = uuid::Uuid::parse_str(id)
        .map_err(|_| ExecutionError::NotFound(serde_json::json!({ "reason": "not_found", "message": format!("Callback {id} not found") })))?;
    let canonical = callback_id.to_string();

    // mint the token before touching the row, so a mint failure does not burn the single-use exchange
    let refresh = refresh.ok_or_else(|| {
        ExecutionError::Internal("execution token refresh is not configured".into())
    })?;
    let now = crate::token_refresh::now();
    let token = execution_token(&canonical, refresh, now)
        .map_err(|err| ExecutionError::Internal(format!("cannot mint execution token: {err}")))?;

    let mut tx = pool.begin().await.map_err(ExecutionError::Database)?;
    let row = sqlx::query("select state from callback where id = $1 for update")
        .bind(callback_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(ExecutionError::Database)?;
    let Some(row) = row else {
        let _ = tx.rollback().await;
        return Err(ExecutionError::NotFound(serde_json::json!({
            "reason": "not_found",
            "message": format!("Callback {id} not found"),
        })));
    };
    let state: Option<String> = row.try_get("state").map_err(ExecutionError::Database)?;
    let state = state.unwrap_or_default();
    if state != "queued" {
        let _ = tx.rollback().await;
        return Err(ExecutionError::Conflict(serde_json::json!({
            "reason": "invalid_state",
            "message": format!(
                "Callback {id} is in state {state}; its token can only be exchanged once while QUEUED."
            ),
            "previous_state": state,
        })));
    }
    sqlx::query("update callback set state = 'running' where id = $1")
        .bind(callback_id)
        .execute(&mut *tx)
        .await
        .map_err(ExecutionError::Database)?;
    tx.commit().await.map_err(ExecutionError::Database)?;
    Ok(token)
}
