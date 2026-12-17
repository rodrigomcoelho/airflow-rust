//! Query and mutation errors, and the two auth reactions the React client centralises.
//!
//! Sources:
//! - `airflow-core/src/airflow/ui/src/main.tsx:57-99`: the axios interceptors.
//! - `airflow-core/src/airflow/ui/src/queryClient.ts:31-64`: the retry predicate and the 403
//!   mutation toast.
//! - `airflow-core/src/airflow/ui/src/utils/errorHandling.ts:39-47`: `getErrorStatus`.
//!
//! The React client redirects to the login page on `401` (any detail) and on
//! `403 {"detail":"Invalid JWT token"}`. It blocks a URL after `403 {"detail":"Forbidden"}` only,
//! which is the permission failure; other 403s are auth failures and must keep reaching the
//! server so the redirect can happen.

use dioxus::prelude::ServerFnError;
use serde::{Deserialize, Serialize};

/// The broad class of a failed query, used by UI code and retry/polling decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryErrorKind {
    /// The URL is on the permission blocklist; no request was made.
    Blocked,
    /// Authentication is missing or invalid.
    Unauthorized,
    /// Authentication worked but the FAB permission check failed.
    Forbidden,
    /// The resource does not exist.
    NotFound,
    /// A bad request or a failed validation (400/422).
    Validation,
    /// Any other 4xx.
    Client,
    /// A 5xx.
    Server,
    /// The request never reached the server.
    Network,
    /// The response could not be decoded or a server function failed unexpectedly.
    Protocol,
}

/// A failed request with the status of the reference API when one is known.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryError {
    pub kind: QueryErrorKind,
    pub status: Option<u16>,
    pub message: String,
}

impl QueryError {
    pub fn new(kind: QueryErrorKind, status: Option<u16>, message: impl Into<String>) -> Self {
        Self {
            kind,
            status,
            message: message.into(),
        }
    }

    /// A fetch skipped because the URL is already blocked (`src/main.tsx:60-69`).
    pub fn blocked() -> Self {
        Self::new(
            QueryErrorKind::Blocked,
            Some(403),
            "the request was blocked after a previous 403 Forbidden",
        )
    }

    /// `getErrorStatus` (`utils/errorHandling.ts:39-47`) for a server function error.
    pub fn from_server_fn(error: ServerFnError) -> Self {
        match error {
            ServerFnError::ServerError { message, code, .. } => Self::from_status(code, message),
            ServerFnError::Request(error) => {
                Self::new(QueryErrorKind::Network, None, error.to_string())
            }
            other => Self::new(QueryErrorKind::Protocol, None, other.to_string()),
        }
    }

    /// The HTTP status mapping used for both REST-shaped and server-function errors.
    pub fn from_status(status: u16, message: impl Into<String>) -> Self {
        let kind = match status {
            400 | 422 => QueryErrorKind::Validation,
            401 => QueryErrorKind::Unauthorized,
            403 => QueryErrorKind::Forbidden,
            404 => QueryErrorKind::NotFound,
            500..=599 => QueryErrorKind::Server,
            400..=499 => QueryErrorKind::Client,
            _ => QueryErrorKind::Protocol,
        };
        Self::new(kind, Some(status), message)
    }

    /// The reference's retry predicate (`queryClient.ts:31-38`): retry network errors, 5xx and
    /// `429`; do not retry the other 4xx.
    pub fn should_retry(&self) -> bool {
        match self.status {
            None => true,
            Some(429) => true,
            Some(500..=599) => true,
            Some(_) => false,
        }
    }

    /// Polling is pointless for a blocked permission failure or a bad credential: the next
    /// request would be aborted by the request interceptor, or would redirect to the login page.
    pub fn stops_polling(&self) -> bool {
        self.kind == QueryErrorKind::Blocked || auth_reaction(self) != AuthReaction::None
    }

    /// Whether the auth manager says the credential itself is bad.
    pub fn triggers_login(&self) -> bool {
        auth_reaction(self) == AuthReaction::RedirectToLogin
    }

    /// Whether the permission check failed (`403 {"detail":"Forbidden"}`).
    pub fn blocks_url(&self) -> bool {
        auth_reaction(self) == AuthReaction::BlockUrl
    }
}

/// What the upstream axios response interceptor (`src/main.tsx:73-99`) does with a response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthReaction {
    None,
    RedirectToLogin,
    BlockUrl,
}

/// The interceptor's decision, isolated so it can be tested without a browser.
///
/// `detail` is the FastAPI `detail` field. Server functions carry the same string as their error
/// message, so the REST and server-function paths share this function.
pub fn auth_reaction(error: &QueryError) -> AuthReaction {
    match (error.status, error.message.trim()) {
        (Some(401), _) => AuthReaction::RedirectToLogin,
        (Some(403), "Invalid JWT token") => AuthReaction::RedirectToLogin,
        (Some(403), "Forbidden") => AuthReaction::BlockUrl,
        _ => AuthReaction::None,
    }
}

/// `getNextHref` (`utils/links.ts:78-84`) and `getRedirectPath("api/v2/auth/login")` for the
/// root-mounted Dioxus app (ADR-116): the login endpoint plus the current path, query and hash.
pub fn login_redirect_url(next: &str) -> String {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("next", next)
        .finish();
    airflow_ui_api::with_base(format!("/api/v2/auth/login?{query}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_errors_are_not_retried_but_429_and_5xx_are() {
        assert!(!QueryError::from_status(400, "bad").should_retry());
        assert!(!QueryError::from_status(403, "Forbidden").should_retry());
        assert!(!QueryError::from_status(404, "missing").should_retry());
        assert!(QueryError::from_status(429, "slow down").should_retry());
        assert!(QueryError::from_status(500, "boom").should_retry());
        assert!(QueryError::new(QueryErrorKind::Network, None, "offline").should_retry());
    }

    #[test]
    fn only_the_permission_403_blocks_a_url() {
        let forbidden = QueryError::from_status(403, "Forbidden");
        assert!(forbidden.blocks_url());
        assert!(!forbidden.triggers_login());
        assert_eq!(auth_reaction(&forbidden), AuthReaction::BlockUrl);

        let bad_jwt = QueryError::from_status(403, "Invalid JWT token");
        assert!(bad_jwt.triggers_login());
        assert!(!bad_jwt.blocks_url());

        assert_eq!(
            auth_reaction(&QueryError::from_status(403, "CSRF token missing")),
            AuthReaction::None
        );
    }

    #[test]
    fn any_401_redirects_to_login() {
        for message in ["Not authenticated", "Unauthorized", ""] {
            assert!(QueryError::from_status(401, message).triggers_login());
        }
    }

    #[test]
    fn server_function_errors_map_to_the_same_reactions() {
        let error = QueryError::from_server_fn(ServerFnError::ServerError {
            message: "Forbidden".into(),
            code: 403,
            details: None,
        });
        assert!(error.blocks_url());
        assert_eq!(error.kind, QueryErrorKind::Forbidden);

        let error = QueryError::from_server_fn(ServerFnError::ServerError {
            message: "Not authenticated".into(),
            code: 401,
            details: None,
        });
        assert!(error.triggers_login());
    }

    #[test]
    fn blocked_queries_stop_polling() {
        assert!(QueryError::blocked().stops_polling());
        assert!(QueryError::from_status(401, "Unauthorized").stops_polling());
        assert!(QueryError::from_status(403, "Invalid JWT token").stops_polling());
        // The permission 403 is the one that just entered the blocklist.
        assert!(QueryError::from_status(403, "Forbidden").stops_polling());
        // Other 403s keep polling, like the reference interceptor.
        assert!(!QueryError::from_status(403, "CSRF token missing").stops_polling());
        assert!(!QueryError::from_status(500, "boom").stops_polling());
    }

    #[test]
    fn statuses_map_to_the_reference_classes() {
        assert_eq!(
            QueryError::from_status(422, "bad").kind,
            QueryErrorKind::Validation
        );
        assert_eq!(
            QueryError::from_status(403, "Forbidden").kind,
            QueryErrorKind::Forbidden
        );
        assert_eq!(
            QueryError::from_status(503, "down").kind,
            QueryErrorKind::Server
        );
    }

    #[test]
    fn the_login_redirect_keeps_the_whole_next_target() {
        assert_eq!(
            login_redirect_url("/dags/a/runs/b?tab=grid#top"),
            "/api/v2/auth/login?next=%2Fdags%2Fa%2Fruns%2Fb%3Ftab%3Dgrid%23top"
        );
    }
}
