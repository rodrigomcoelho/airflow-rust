//! Native `/ui/teams` for a SimpleAuthManager multi-team deployment.
//!
//! Sources: `core_api/routes/ui/teams.py:46-70` and `core_api/security.py:920-941`.

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_auth::simple::{self, User};

use super::simple_auth;
use crate::original::{self, Original};

fn json(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn detail(message: &str) -> String {
    format!(
        r#"{{"detail":{}}}"#,
        serde_json::to_string(message).unwrap_or_default()
    )
}

pub async fn handle_teams(original: Original, req: Request) -> Response {
    if !simple::enabled() || !airflow_config::multi_team() {
        return original::proxy(State(original), req).await;
    }
    let claims = match crate::auth::claims(crate::auth::token(&req)).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let Some(user) = User::from_claims(&claims) else {
        return crate::auth::invalid_token();
    };
    let teams = match simple_auth::teams(&user).await {
        Ok(Some(teams)) => teams,
        Ok(None) => {
            return json(
                StatusCode::FORBIDDEN,
                detail("Multi-team mode is not configured in the Airflow environment"),
            );
        }
        Err(err) => {
            return json(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(&err));
        }
    };
    let query = req.uri().query().unwrap_or_default();
    match airflow_api_core::teams::list(query, &teams).await {
        Ok(body) => json(StatusCode::OK, body.to_json()),
        Err(err) => json(
            StatusCode::from_u16(err.status()).unwrap_or(StatusCode::BAD_REQUEST),
            err.body(),
        ),
    }
}
