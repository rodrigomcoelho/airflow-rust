//! Helpers shared by the `/ui/api/*` server functions.

#[cfg(feature = "server")]
use dioxus::prelude::*;
#[cfg(feature = "server")]
use serde::Serialize;
#[cfg(feature = "server")]
use serde::de::DeserializeOwned;

#[cfg(feature = "server")]
use crate::data::auth::server_error;

/// The domain `PoolResponse` and the UI DTO are byte-identical (proved by
/// `airflow-api-core`'s round-trip test). Going through `serde_json` keeps one serializer instead
/// of a field-by-field copy; the server function's declared type must be the UI DTO because the
/// wasm client decodes it (`docs/research/ui-dioxus-fullstack.md` §3.4).
#[cfg(feature = "server")]
pub(crate) fn ui<T, U>(value: U) -> Result<T, ServerFnError>
where
    T: DeserializeOwned,
    U: Serialize,
{
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .map_err(|_| server_error(500, "Internal Server Error"))
}

#[cfg(feature = "server")]
pub(crate) fn api_error(error: airflow_api_core::ApiError) -> ServerFnError {
    use airflow_api_core::ApiError;
    let status = error.status();
    let message = match &error {
        ApiError::Internal(_) => "Internal Server Error".to_string(),
        ApiError::BadRequest(message) | ApiError::Unsupported(message) => message.clone(),
        ApiError::Invalid { .. } => error.to_string(),
        ApiError::Response { message, .. } => message.clone(),
    };
    server_error(status, message)
}

#[cfg(feature = "server")]
pub(crate) fn internal_error(error: String) -> ServerFnError {
    // The reference masks internal errors; the SQL text must not reach the browser.
    let _ = error;
    server_error(500, "Internal Server Error")
}

#[cfg(feature = "server")]
pub(crate) fn pool_list_error(error: airflow_conn::PoolListError) -> ServerFnError {
    let message = match &error {
        airflow_conn::PoolListError::Disallowed(name) => format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        ),
        airflow_conn::PoolListError::Invalid { message, .. } => message.clone(),
        airflow_conn::PoolListError::BadRequest(message) => message.clone(),
    };
    server_error(error.status(), message)
}

#[cfg(feature = "server")]
pub(crate) fn reject_team(team_name: &Option<String>) -> Result<(), ServerFnError> {
    if team_name.is_some() {
        return Err(server_error(
            400,
            "team_name is not supported by the Rust UI; multi-team deployments use the React UI",
        ));
    }
    Ok(())
}

/// Test helpers shared by the unit test modules; only `cfg(test)` builds link them.
#[cfg(all(test, feature = "server"))]
pub(crate) mod test_support {
    use dioxus::fullstack::FullstackContext;
    use dioxus::prelude::*;
    use dioxus::server::axum::http::Request;

    pub(crate) async fn unauthorized(
        future: impl std::future::Future<Output = Result<impl std::fmt::Debug, ServerFnError>>,
    ) -> ServerFnError {
        match future.await {
            Err(error) => error,
            Ok(value) => panic!("expected a 401, got {value:?}"),
        }
    }

    pub(crate) fn cross_site_request(method: &str) -> dioxus::fullstack::http::request::Parts {
        Request::builder()
            .method(method)
            .uri("/ui/api/pools")
            .header("sec-fetch-site", "cross-site")
            .body(())
            .unwrap()
            .into_parts()
            .0
    }

    pub(crate) fn assert_forbidden(error: ServerFnError) {
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 403),
            other => panic!("expected a 403, got {other:?}"),
        }
    }

    pub(crate) fn assert_unauthorized(error: ServerFnError) {
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
            other => panic!("expected a 401, got {other:?}"),
        }
    }

    pub(crate) fn request(uri: &str) -> FullstackContext {
        let parts = Request::builder().uri(uri).body(()).unwrap().into_parts().0;
        FullstackContext::new(parts)
    }
}
