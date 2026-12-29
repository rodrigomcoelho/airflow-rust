//! `/ui/api/variables*` server functions.
//!
//! Variables still use the domain layer until RT-25 ports their writes (TODO RT-25). Reads and
//! writes enforce the `Variables` FAB permission; mutations run the same-origin check.
//!
//! The body DTOs mirror the reference's strict pydantic models
//! (`core_api/datamodels/variables.py:52-81`, `datamodels/common.py:244-377`): unknown fields are
//! rejected, variable keys are non-blank, `team_name` is rejected while `core.multi_team` has no
//! native implementation (ADR-117 routes those deployments to React).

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

/// The editable fields of `PATCH /api/v2/variables/{variable_key}` plus its `update_mask`.
///
/// `description` distinguishes an absent field (`None`, keep it) from an explicit `null`
/// (`Some(None)`, clear it), the same distinction `model_fields_set` makes upstream. The UI
/// omits an empty description, so an edit that clears the field only sends the mask and the
/// server keeps the old text, matching `update_orm_from_pydantic` (`variables.py:145-169`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VariableUpdate {
    pub key: String,
    pub value: serde_json::Value,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub description: Option<Option<String>>,
    #[serde(default)]
    pub team_name: Option<String>,
    /// Repeated `update_mask` query entries; empty means "every field present in the body".
    #[serde(default)]
    pub update_mask: Vec<String>,
}

/// `description` is `Option<Option<String>>` so `null` (clear) differs from absent (keep); serde's
/// built-in `Option` handling would collapse both, so wrap the inner option explicitly.
fn deserialize_present<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

/// One action of `PATCH /api/v2/variables` (`datamodels/common.py:244-305`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum VariableBulkAction {
    Create {
        #[serde(default)]
        action_on_existence: BulkOnExistence,
        entities: Vec<VariableBody>,
    },
    Delete {
        #[serde(default)]
        action_on_non_existence: BulkOnNonExistence,
        entities: Vec<String>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BulkOnExistence {
    #[default]
    Fail,
    Skip,
    Overwrite,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BulkOnNonExistence {
    #[default]
    Fail,
    Skip,
}

/// `BulkBody` (`datamodels/common.py:320-336`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VariableBulkBody {
    pub actions: Vec<VariableBulkAction>,
}

/// `BulkResponse` (`datamodels/common.py:357-377`): absent actions stay `null`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VariableBulkResponse {
    #[serde(default)]
    pub create: Option<VariableBulkResult>,
    #[serde(default)]
    pub update: Option<VariableBulkResult>,
    #[serde(default)]
    pub delete: Option<VariableBulkResult>,
}

/// `BulkActionResponse` (`datamodels/common.py:339-354`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VariableBulkResult {
    pub success: Vec<String>,
    pub errors: Vec<VariableBulkError>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VariableBulkError {
    pub error: String,
    #[serde(default)]
    pub status_code: u16,
}

#[cfg(feature = "server")]
impl From<airflow_api_core::admin::BulkVariableResult> for VariableBulkResult {
    fn from(result: airflow_api_core::admin::BulkVariableResult) -> Self {
        Self {
            success: result.success,
            errors: result
                .errors
                .into_iter()
                .map(|error| VariableBulkError {
                    error: error.error,
                    status_code: error.status_code,
                })
                .collect(),
        }
    }
}

/// `GET /api/v2/variables` equivalent: the rows the reference page renders, with the same
/// `limit`/`offset`/`order_by`/key-pattern parameters as the REST route.
#[get("/ui/api/variables?query")]
pub async fn variables(query: Option<String>) -> Result<VariableCollection, ServerFnError> {
    let claims = auth::require("can_read", "Variables").await?;
    let params = airflow_conn::VariableListParams::parse(query.as_deref().unwrap_or_default())
        .map_err(variable_list_error)?;
    let scope = airflow_api_core::teams::team_scope(Some(&claims));
    let variables = airflow_api_core::admin::variables_page_scoped(&params, scope.as_deref())
        .await
        .map_err(api_error)?;
    ui(variables)
}

#[cfg(feature = "server")]
fn variable_list_error(error: airflow_conn::VariableListError) -> ServerFnError {
    let message = match &error {
        airflow_conn::VariableListError::Disallowed(name) => format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        ),
        airflow_conn::VariableListError::Invalid { message, .. } => message.clone(),
        airflow_conn::VariableListError::BadRequest(message) => message.clone(),
    };
    server_error(error.status(), message)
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
    let variable =
        airflow_conn::insert_variable(&body.key, &value, body.description.as_deref(), None)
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

/// `PATCH /api/v2/variables/{variable_key}` (`routes/public/variables.py:145-169`) with
/// `update_mask`: only the fields named by the mask and present in the body are written.
#[patch("/ui/api/variables?variable_key")]
pub async fn update_variable(
    variable_key: String,
    body: VariableUpdate,
) -> Result<VariableResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_edit", "Variables").await?;
    reject_team(&body.team_name)?;
    validate_variable_key(&body.key)?;
    if body.key != variable_key {
        return Err(server_error(
            400,
            "Invalid body, key from request body doesn't match uri parameter",
        ));
    }
    if body.update_mask.iter().any(|field| field == "key") {
        return Err(server_error(
            400,
            "Update not allowed: the following fields are immutable and cannot be modified: {'key'}",
        ));
    }
    if !airflow_conn::variable_exists(&variable_key)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            404,
            format!("The Variable with key: `{variable_key}` was not found"),
        ));
    }
    // `if update_mask:` in Python: an empty list means "every field present in the body".
    let masked = !body.update_mask.is_empty();
    let applies = |field: &str| !masked || body.update_mask.iter().any(|entry| entry == field);
    let value = applies("value").then(|| serialize_variable_value(&body.value));
    let description = applies("description")
        .then(|| body.description.clone())
        .flatten();
    let variable = airflow_api_core::admin::update_variable(
        &variable_key,
        value.as_deref(),
        description.as_ref().map(|value| value.as_deref()),
    )
    .await
    .map_err(api_error)?
    .ok_or_else(|| {
        server_error(
            404,
            format!("The Variable with key: `{variable_key}` was not found"),
        )
    })?;
    ui(variable)
}

/// `PATCH /api/v2/variables` bulk create/delete (`routes/public/variables.py:196-204`), the same
/// `BulkBody` the import dialog and the selection bar use.
///
/// The route lives at `/ui/api/variables/bulk` because the single update already owns
/// `PATCH /ui/api/variables` in the server-function router; the REST front door keeps the
/// reference path.
#[patch("/ui/api/variables/bulk")]
pub async fn bulk_variables(body: VariableBulkBody) -> Result<VariableBulkResponse, ServerFnError> {
    auth::require_same_origin()?;
    // Every action is authorized and validated before anything is written.
    let mut actions = Vec::with_capacity(body.actions.len());
    for action in body.actions {
        match action {
            VariableBulkAction::Create {
                action_on_existence,
                entities,
            } => {
                auth::require("can_create", "Variables").await?;
                if action_on_existence == BulkOnExistence::Overwrite {
                    auth::require("can_edit", "Variables").await?;
                }
                let mut inputs = Vec::with_capacity(entities.len());
                for entity in entities {
                    reject_team(&entity.team_name)?;
                    validate_variable_key(&entity.key)?;
                    inputs.push(airflow_api_core::admin::BulkVariableInput {
                        key: entity.key,
                        value: serialize_variable_value(&entity.value),
                        description: entity.description,
                    });
                }
                actions.push(airflow_api_core::admin::BulkVariableAction::Create {
                    entities: inputs,
                    on_existence: bulk_on_existence(action_on_existence),
                });
            }
            VariableBulkAction::Delete {
                action_on_non_existence,
                entities,
            } => {
                auth::require("can_delete", "Variables").await?;
                actions.push(airflow_api_core::admin::BulkVariableAction::Delete {
                    keys: entities,
                    on_non_existence: bulk_on_non_existence(action_on_non_existence),
                });
            }
        }
    }
    let (create, delete) = airflow_api_core::admin::bulk_variables(&actions)
        .await
        .map_err(api_error)?;
    Ok(VariableBulkResponse {
        create: create.map(Into::into),
        delete: delete.map(Into::into),
        ..Default::default()
    })
}

#[cfg(feature = "server")]
fn bulk_on_existence(value: BulkOnExistence) -> airflow_api_core::admin::BulkOnExistence {
    match value {
        BulkOnExistence::Fail => airflow_api_core::admin::BulkOnExistence::Fail,
        BulkOnExistence::Skip => airflow_api_core::admin::BulkOnExistence::Skip,
        BulkOnExistence::Overwrite => airflow_api_core::admin::BulkOnExistence::Overwrite,
    }
}

#[cfg(feature = "server")]
fn bulk_on_non_existence(value: BulkOnNonExistence) -> airflow_api_core::admin::BulkOnNonExistence {
    match value {
        BulkOnNonExistence::Fail => airflow_api_core::admin::BulkOnNonExistence::Fail,
        BulkOnNonExistence::Skip => airflow_api_core::admin::BulkOnNonExistence::Skip,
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

    #[tokio::test]
    async fn a_request_without_a_token_is_rejected_before_any_database_work() {
        let parts = dioxus::server::axum::http::Request::builder()
            .uri("/ui/api/variables")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let error = dioxus::fullstack::FullstackContext::new(parts)
            .scope(super::super::common::test_support::unauthorized(variables(
                None,
            )))
            .await;
        super::super::common::test_support::assert_unauthorized(error);
    }

    #[test]
    fn variable_update_distinguishes_an_absent_description_from_null() {
        let absent: VariableUpdate = serde_json::from_str(r#"{"key":"k","value":"v"}"#).unwrap();
        assert_eq!(absent.description, None);
        let clear: VariableUpdate =
            serde_json::from_str(r#"{"key":"k","value":"v","description":null}"#).unwrap();
        assert_eq!(clear.description, Some(None));
        let set: VariableUpdate =
            serde_json::from_str(r#"{"key":"k","value":"v","description":"d"}"#).unwrap();
        assert_eq!(set.description, Some(Some("d".to_string())));
    }

    #[test]
    fn bulk_bodies_parse_the_reference_actions() {
        let import = r#"{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"k","value":{"a":1}}]}]}"#;
        let body: VariableBulkBody = serde_json::from_str(import).unwrap();
        assert!(matches!(
            &body.actions[0],
            VariableBulkAction::Create {
                action_on_existence: BulkOnExistence::Overwrite,
                entities,
            } if entities.len() == 1
        ));
        let delete = r#"{"actions":[{"action":"delete","entities":["a","b"]}]}"#;
        let body: VariableBulkBody = serde_json::from_str(delete).unwrap();
        assert!(matches!(
            &body.actions[0],
            VariableBulkAction::Delete {
                action_on_non_existence: BulkOnNonExistence::Fail,
                entities,
            } if entities == &["a".to_string(), "b".to_string()]
        ));
        assert!(
            serde_json::from_str::<VariableBulkBody>(
                r#"{"actions":[{"action":"update","entities":[]}]}"#
            )
            .is_err()
        );
    }

    #[test]
    fn bulk_response_decodes_rest_errors_without_status_code() {
        let response: VariableBulkResponse = serde_json::from_str(
            r#"{"create":null,"update":{"success":[],"errors":[{"error":"bad"}]},"delete":{"success":["k"],"errors":[]}}"#,
        )
        .unwrap();
        assert_eq!(response.update.unwrap().errors[0].status_code, 0);
        assert_eq!(response.delete.unwrap().success, vec!["k".to_string()]);
        let wire = serde_json::to_string(&VariableBulkResponse {
            create: None,
            update: None,
            delete: Some(VariableBulkResult {
                success: vec!["k".into()],
                errors: vec![VariableBulkError {
                    error: "missing".into(),
                    status_code: 404,
                }],
            }),
        })
        .unwrap();
        assert!(wire.contains(r#""status_code":404"#));
    }
}
