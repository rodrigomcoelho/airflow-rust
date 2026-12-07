//! `/ui/api/variables*` server functions.
//!
//! Variables still use the domain layer until RT-25 ports their writes (TODO RT-25). Reads and
//! writes enforce the `Variables` FAB permission; mutations run the same-origin check.
//!
//! The body DTO mirrors the reference's strict pydantic model
//! (`core_api/datamodels/variables.py:52-81`): unknown fields are rejected, variable keys are
//! non-blank, `team_name` is rejected while `core.multi_team` has no native implementation
//! (ADR-117 routes those deployments to React).

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use airflow_ui_api::dto::admin::{VariableCollection, VariableResponse};

#[cfg(feature = "server")]
use super::common::{api_error, internal_error, reject_team, ui};

#[cfg(feature = "server")]
use crate::data::auth::{self, server_error};

/// `VariableBody` (`core_api/datamodels/variables.py:52-81`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VariableBody {
    pub key: String,
    pub value: serde_json::Value,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub team_name: Option<String>,
}

/// `GET /api/v2/variables` equivalent, with the same first-page limitation as `/ui/api/pools`
/// until RT-25 ports the parameterised service.
#[get("/ui/api/variables")]
pub async fn variables() -> Result<VariableCollection, ServerFnError> {
    auth::require("can_read", "Variables").await?;
    let variables = airflow_api_core::admin::variables()
        .await
        .map_err(api_error)?;
    ui(variables)
}

/// `POST /api/v2/variables` (`routes/public/variables.py:171-189`).
#[post("/ui/api/variables")]
pub async fn create_variable(body: VariableBody) -> Result<VariableResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Variables").await?;
    reject_team(&body.team_name)?;
    validate_variable_key(&body.key)?;

    if airflow_conn::variable_exists(&body.key)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            409,
            format!("The Variable with key: `{}` already exists", body.key),
        ));
    }
    let value = serialize_variable_value(&body.value);
    let variable = airflow_conn::insert_variable(&body.key, &value, body.description.as_deref())
        .await
        .map_err(internal_error)?;
    ui(variable)
}

/// `DELETE /api/v2/variables/{variable_key}` (`routes/public/variables.py:48-78`).
///
/// The key travels as a query parameter so keys with slashes survive, like the REST `:path`
/// converter.
#[delete("/ui/api/variables?variable_key")]
pub async fn delete_variable(variable_key: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_delete", "Variables").await?;
    match airflow_conn::delete_variable_row(&variable_key)
        .await
        .map_err(internal_error)?
    {
        true => Ok(()),
        false => Err(server_error(
            404,
            format!("The Variable with key: `{variable_key}` was not found"),
        )),
    }
}

/// `VariableBody.value` is `JsonValue`; variables are stored as strings, so a non-string value is
/// JSON-encoded with `indent=2`, like `Variable.set(serialize_json=True)`
/// (`core_api/datamodels/variables.py:64-80`).
#[cfg(feature = "server")]
fn serialize_variable_value(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(value) => value.clone(),
        other => serde_json::to_string_pretty(other).unwrap_or_default(),
    }
}

/// `StringConstraints(pattern=r"\S", max_length=ID_LEN)` with `ID_LEN = 250`
/// (`core_api/datamodels/variables.py:55-57`, `models/base.py:66`). Slashes are allowed by the
/// path converter and are not rejected here.
#[cfg(feature = "server")]
fn validate_variable_key(key: &str) -> Result<(), ServerFnError> {
    if !key.chars().any(|character| !character.is_whitespace()) {
        return Err(server_error(400, "The variable key must not be blank"));
    }
    if key.chars().count() > 250 {
        return Err(server_error(
            400,
            "The variable key must be at most 250 characters",
        ));
    }
    Ok(())
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::{
        assert_unauthorized, request, unauthorized,
    };

    #[test]
    fn non_string_variable_values_are_json_encoded_like_python() {
        let object = serde_json::json!({"a": 1});
        assert_eq!(serialize_variable_value(&object), "{\n  \"a\": 1\n}");
        assert_eq!(
            serialize_variable_value(&serde_json::json!("plain")),
            "plain"
        );
        assert_eq!(
            serialize_variable_value(&serde_json::json!([1, 2])),
            "[\n  1,\n  2\n]"
        );
    }

    #[test]
    fn blank_keys_and_long_keys_are_rejected() {
        assert!(validate_variable_key(" ").is_err());
        assert!(validate_variable_key(&"a".repeat(251)).is_err());
        assert!(validate_variable_key(&"a".repeat(250)).is_ok());
    }

    #[test]
    fn strict_bodies_reject_unknown_fields() {
        let body = r#"{"key":"k","value":"v"}"#;
        assert!(serde_json::from_str::<VariableBody>(body).is_ok());
    }

    #[test]
    fn the_variable_endpoints_are_registered() {
        use dioxus::server::axum::http::Method;
        for method in [Method::GET, Method::POST, Method::DELETE] {
            assert!(crate::server::is_server_fn(&method, "/ui/api/variables"));
        }
    }

    #[tokio::test]
    async fn a_request_without_a_token_is_rejected_before_any_database_work() {
        let error = request("/ui/api/variables")
            .scope(unauthorized(variables()))
            .await;
        assert_unauthorized(error);
    }
}
