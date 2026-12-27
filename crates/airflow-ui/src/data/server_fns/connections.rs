//! `/ui/api/connections*` server functions, backed by `airflow-api-core` (ADR-118).
//!
//! Auth: every function resolves the caller from the request cookie/Bearer and enforces the
//! `Connections` FAB permission; mutations also run the same-origin check.
//!
//! The body DTOs mirror the reference's strict pydantic models
//! (`core_api/datamodels/connections.py`): unknown fields are rejected, `team_name` is rejected
//! while `core.multi_team` has no native implementation (ADR-117 routes those deployments to
//! React).

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use airflow_ui_api::dto::admin::{
    ConnectionCollection, ConnectionResponse, ConnectionTestBody, ConnectionTestResponse,
};
use airflow_ui_kit::forms::ConnectionHookMetaData;

#[cfg(feature = "server")]
use super::common::{api_error, internal_error, pool_list_error, reject_team, ui};

#[cfg(feature = "server")]
use crate::data::auth::{self, server_error};

/// The connection form body (`Connections.tsx:60-71`), after the page converted the form's strings
/// to the API shape (`useAddConnection.ts:55-75`, `useEditConnection.tsx:93-115`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionBody {
    pub connection_id: String,
    pub conn_type: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub login: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub port: Option<i32>,
    #[serde(default)]
    pub extra: Option<String>,
    #[serde(default)]
    pub team_name: Option<String>,
}

/// An edit request: the body plus `useEditConnection`'s `update_mask`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionUpdateBody {
    pub connection: ConnectionBody,
    pub update_mask: Vec<String>,
}

/// The UI's bulk delete action shape (`useBulkDeleteConnections.tsx:56-60`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BulkDeleteBody {
    pub connection_ids: Vec<String>,
}

/// `BulkResponse.delete` (`datamodels/common.py:339-355`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkDeleteResult {
    pub success: Vec<String>,
    #[serde(default)]
    pub errors: Vec<BulkDeleteError>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BulkDeleteError {
    pub error: String,
    #[serde(default)]
    pub status_code: u16,
}

/// The UI server function's answer: the old flat `{success, errors}` for non-multi-team and the
/// REST `BulkResponse` (`{create, update, delete}`) under SimpleAuthManager multi-team.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BulkDeleteResponse {
    Flat(BulkDeleteResult),
    Bulk(BulkDeleteFields),
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkDeleteFields {
    #[serde(default)]
    pub create: Option<BulkDeleteResult>,
    #[serde(default)]
    pub update: Option<BulkDeleteResult>,
    #[serde(default)]
    pub delete: Option<BulkDeleteResult>,
}

impl BulkDeleteResponse {
    pub fn into_result(self) -> BulkDeleteResult {
        match self {
            BulkDeleteResponse::Flat(result) => result,
            BulkDeleteResponse::Bulk(fields) => fields.delete.unwrap_or_default(),
        }
    }
}

/// `GET /api/v2/connections` equivalent: the rows the reference page renders.
#[get("/ui/api/connections?query")]
pub async fn connections(query: Option<String>) -> Result<ConnectionCollection, ServerFnError> {
    let claims = auth::require("can_read", "Connections").await?;
    let params = airflow_conn::ConnectionListParams::parse(query.as_deref().unwrap_or_default())
        .map_err(pool_list_error)?;
    let scope = airflow_api_core::teams::team_scope(Some(&claims));
    let connections = airflow_api_core::admin::connections_page_scoped(&params, scope.as_deref())
        .await
        .map_err(api_error)?;
    ui(connections)
}

/// `GET /ui/connections/hook_meta` (`routes/ui/connections.py:28-36`).
#[get("/ui/api/connections/hook_meta")]
pub async fn connection_hook_meta() -> Result<Vec<ConnectionHookMetaData>, ServerFnError> {
    auth::require("can_read", "Connections").await?;
    let raw = airflow_api_core::admin::hook_meta()
        .await
        .map_err(api_error)?;
    serde_json::from_str(&raw).map_err(|_| server_error(500, "Internal Server Error"))
}

/// `POST /api/v2/connections` (`routes/public/connections.py:269-280`).
#[post("/ui/api/connections")]
pub async fn create_connection(body: ConnectionBody) -> Result<ConnectionResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Connections").await?;
    let write = connection_write(&body)?;
    if airflow_conn::connection_exists(&write.connection_id)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            409,
            format!(
                "The Connection with connection_id: `{}` already exists",
                write.connection_id
            ),
        ));
    }
    let connection = airflow_api_core::admin::create_connection(&write)
        .await
        .map_err(api_error)?;
    ui(connection)
}

/// `PATCH /api/v2/connections/{connection_id}` (`routes/public/connections.py:300-334`).
#[patch("/ui/api/connections?connection_id")]
pub async fn update_connection(
    connection_id: String,
    body: ConnectionUpdateBody,
) -> Result<ConnectionResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_edit", "Connections").await?;
    reject_team(&body.connection.team_name)?;
    if body.connection.connection_id != connection_id {
        return Err(server_error(
            400,
            "The connection_id in the request body does not match the URL parameter",
        ));
    }
    validate_connection_id(&connection_id)?;
    if !airflow_conn::connection_exists(&connection_id)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            404,
            format!("The Connection with connection_id: `{connection_id}` was not found"),
        ));
    }
    let update = connection_update(&body.connection, &body.update_mask)?;
    let connection = airflow_api_core::admin::update_connection(&connection_id, &update)
        .await
        .map_err(api_error)?;
    ui(connection)
}

/// `DELETE /api/v2/connections/{connection_id}` (`routes/public/connections.py:148-165`).
#[delete("/ui/api/connections?connection_id")]
pub async fn delete_connection(connection_id: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_delete", "Connections").await?;
    match airflow_api_core::admin::delete_connection(&connection_id)
        .await
        .map_err(api_error)?
    {
        true => Ok(()),
        false => Err(server_error(
            404,
            format!("The Connection with connection_id: `{connection_id}` was not found"),
        )),
    }
}

/// `PATCH /api/v2/connections` with the page's single bulk delete action.
#[post("/ui/api/connections/bulk_delete")]
pub async fn bulk_delete_connections(
    body: BulkDeleteBody,
) -> Result<BulkDeleteResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_delete", "Connections").await?;
    let result = airflow_api_core::admin::bulk_delete_connections(&body.connection_ids)
        .await
        .map_err(api_error)?;
    Ok(BulkDeleteResponse::Flat(BulkDeleteResult {
        success: result.success,
        errors: result
            .errors
            .into_iter()
            .map(|error| BulkDeleteError {
                error: error.error,
                status_code: error.status_code,
            })
            .collect(),
    }))
}

/// `POST /api/v2/connections/test` (`routes/public/connections.py:324-390`).
///
/// The body is either `{connection_id}` (plus an optional `team_name`) to test the stored
/// connection, or a complete connection to test as sent; the metadata child validates the
/// upstream `ConnectionTestBody` and runs the provider hook.
#[post("/ui/api/connections/test")]
pub async fn test_connection(
    body: ConnectionTestBody,
) -> Result<ConnectionTestResponse, ServerFnError> {
    auth::require_same_origin()?;
    let claims = auth::claims().await?;
    let permissions = airflow_api_core::admin::connection_test_permissions(&claims)
        .await
        .map_err(api_error)?;
    if !permissions.route_allowed {
        return Err(server_error(403, "Forbidden"));
    }
    let request =
        serde_json::to_value(&body).map_err(|_| server_error(500, "Internal Server Error"))?;
    airflow_api_core::admin::test_connection(request, &permissions.access)
        .await
        .map_err(|error| server_error(error.status, error.message))
}

/// The regression/word-character class of `ConnectionBody.connection_id`
/// (`core_api/datamodels/connections.py:222`: `^[\w.-]+$`, max 200).
#[cfg(feature = "server")]
fn validate_connection_id(connection_id: &str) -> Result<(), ServerFnError> {
    if connection_id.is_empty()
        || connection_id.chars().count() > 200
        || !connection_id
            .chars()
            .all(|character| character.is_alphanumeric() || matches!(character, '_' | '.' | '-'))
    {
        return Err(server_error(422, "Invalid connection_id"));
    }
    Ok(())
}

#[cfg(feature = "server")]
fn normalized_extra(extra: Option<String>) -> Result<Option<String>, ServerFnError> {
    let Some(extra) = extra.filter(|value| !value.trim().is_empty()) else {
        return Ok(None);
    };
    match serde_json::from_str::<serde_json::Value>(&extra) {
        Ok(serde_json::Value::Object(object)) if object.is_empty() => Ok(None),
        Ok(serde_json::Value::Object(_)) => Ok(Some(extra)),
        _ => Err(server_error(
            422,
            "The `extra` field must be a valid JSON object (e.g., {'key': 'value'})",
        )),
    }
}

/// For a masked `extra`, as in 3.4.1: an emptied textarea is stored as `{}`, and an omitted value
/// (the form omits a typed `{}`) as NULL.
#[cfg(feature = "server")]
fn update_extra(value: Option<String>) -> Result<Option<Option<String>>, ServerFnError> {
    match value {
        None => Ok(Some(None)),
        Some(text) if text.is_empty() => Ok(Some(Some("{}".to_string()))),
        Some(text) => match serde_json::from_str::<serde_json::Value>(&text) {
            Ok(serde_json::Value::Object(_)) => Ok(Some(Some(text))),
            _ => Err(server_error(
                422,
                "The `extra` field must be a valid JSON object (e.g., {'key': 'value'})",
            )),
        },
    }
}

#[cfg(feature = "server")]
fn connection_write(
    body: &ConnectionBody,
) -> Result<airflow_api_core::admin::ConnectionWrite, ServerFnError> {
    reject_team(&body.team_name)?;
    validate_connection_id(&body.connection_id)?;
    Ok(airflow_api_core::admin::ConnectionWrite {
        connection_id: body.connection_id.clone(),
        conn_type: body.conn_type.clone(),
        description: non_empty(&body.description),
        host: non_empty(&body.host),
        login: non_empty(&body.login),
        password: non_empty(&body.password),
        schema: non_empty(&body.schema),
        port: body.port,
        extra: normalized_extra(body.extra.clone())?,
    })
}

#[cfg(feature = "server")]
fn connection_update(
    body: &ConnectionBody,
    update_mask: &[String],
) -> Result<airflow_api_core::admin::ConnectionUpdate, ServerFnError> {
    let masked = |field: &str| update_mask.iter().any(|value| value == field);
    Ok(airflow_api_core::admin::ConnectionUpdate {
        conn_type: body.conn_type.clone(),
        description: masked("description").then(|| non_empty(&body.description)),
        host: masked("host").then(|| non_empty(&body.host)),
        login: masked("login").then(|| non_empty(&body.login)),
        password: masked("password")
            .then(|| non_empty(&body.password))
            .flatten(),
        schema: masked("schema").then(|| non_empty(&body.schema)),
        port: masked("port").then_some(body.port),
        extra: if masked("extra") {
            update_extra(body.extra.clone())?
        } else {
            None
        },
    })
}

#[cfg(feature = "server")]
fn non_empty(value: &Option<String>) -> Option<String> {
    value.clone().filter(|value| !value.is_empty())
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::{
        assert_forbidden, assert_unauthorized, cross_site_request, request, unauthorized,
    };
    use dioxus::fullstack::FullstackContext;

    #[test]
    fn strict_bodies_reject_unknown_fields() {
        let body = r#"{"connection_id":"c","conn_type":"http","unknown":1}"#;
        assert!(serde_json::from_str::<ConnectionBody>(body).is_err());
    }

    #[test]
    fn connection_ids_match_the_upstream_pattern() {
        assert!(validate_connection_id("http_default").is_ok());
        assert!(validate_connection_id("team.conn-1").is_ok());
        assert!(validate_connection_id("").is_err());
        assert!(validate_connection_id("bad id").is_err());
        assert!(validate_connection_id("bad/id").is_err());
        assert!(validate_connection_id(&"a".repeat(201)).is_err());
    }

    #[test]
    fn extra_objects_are_normalized_and_validated() {
        assert_eq!(normalized_extra(None).unwrap(), None);
        assert_eq!(normalized_extra(Some("  ".into())).unwrap(), None);
        assert_eq!(normalized_extra(Some("{}".into())).unwrap(), None);
        assert_eq!(
            normalized_extra(Some(r#"{"a": 1}"#.into())).unwrap(),
            Some(r#"{"a": 1}"#.to_string())
        );
        assert!(normalized_extra(Some("[]".into())).is_err());
        assert!(normalized_extra(Some("nope".into())).is_err());

        assert_eq!(
            update_extra(Some(String::new())).unwrap(),
            Some(Some("{}".to_string()))
        );
        assert!(update_extra(Some("  ".into())).is_err());
        // The form omits `{}`: with `extra` in the mask that clears it, as in 3.4.1.
        assert_eq!(update_extra(None).unwrap(), Some(None));
        assert!(update_extra(Some("nope".into())).is_err());
        assert_eq!(
            update_extra(Some(r#"{"a": 1}"#.into())).unwrap(),
            Some(Some(r#"{"a": 1}"#.to_string()))
        );
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_UI_DSN"]
    async fn a_cleared_extra_is_stored_like_the_reference() {
        let dsn = std::env::var("AIRFLOW_UI_DSN").expect("AIRFLOW_UI_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
        // Run alone: the pool reads the process environment once.
        unsafe { std::env::set_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", scratch.dsn()) };
        unsafe { std::env::set_var("AIRFLOW__CORE__FERNET_KEY", "") };
        for (name, extra) in [("c", Some(r#"{"a":1}"#)), ("n", None)] {
            airflow_api_core::admin::create_connection(&airflow_api_core::admin::ConnectionWrite {
                connection_id: name.into(),
                conn_type: "http".into(),
                description: None,
                host: None,
                login: None,
                password: None,
                schema: None,
                port: None,
                extra: extra.map(str::to_string),
            })
            .await
            .expect("seed");
        }

        // Emptied textarea (with and without a stored value), then a typed `{}` (omitted).
        for (name, sent, stored) in [
            ("c", Some(""), Some("{}")),
            ("n", Some(""), Some("{}")),
            ("c", None, None),
        ] {
            let body = ConnectionBody {
                connection_id: name.into(),
                conn_type: "http".into(),
                description: None,
                host: None,
                login: None,
                password: None,
                schema: None,
                port: None,
                extra: sent.map(str::to_string),
                team_name: None,
            };
            let update = connection_update(&body, &["extra".to_string()]).expect("valid");
            let row = airflow_api_core::admin::update_connection(name, &update)
                .await
                .expect("update");
            assert_eq!(row.extra.as_deref(), stored, "{name} {sent:?}");
        }
    }

    #[test]
    fn connection_updates_only_touch_masked_fields() {
        let body = ConnectionBody {
            connection_id: "c".into(),
            conn_type: "http".into(),
            description: Some("d".into()),
            host: Some("h".into()),
            login: None,
            password: Some("***".into()),
            schema: None,
            port: Some(0),
            extra: Some(r#"{"a": 1}"#.into()),
            team_name: None,
        };
        let update = connection_update(&body, &["host".to_string(), "password".to_string()])
            .expect("valid update");
        assert_eq!(update.host, Some(Some("h".into())));
        assert_eq!(update.password.as_deref(), Some("***"));
        assert_eq!(update.description, None);
        assert_eq!(update.port, None);
        assert_eq!(update.extra, None);

        let mut blank = body.clone();
        blank.description = None;
        let cleared = connection_update(&blank, &["description".to_string()]).unwrap();
        assert_eq!(cleared.description, Some(None));
    }

    #[tokio::test]
    async fn connection_routes_require_authentication_before_database_work() {
        let error = request("/ui/api/connections")
            .scope(unauthorized(connections(None)))
            .await;
        assert_unauthorized(error);

        let error = request("/ui/api/connections/hook_meta")
            .scope(unauthorized(connection_hook_meta()))
            .await;
        assert_unauthorized(error);
    }

    #[tokio::test]
    async fn cross_site_connection_writes_are_rejected_before_auth() {
        let body = || ConnectionBody {
            connection_id: "c".into(),
            conn_type: "http".into(),
            ..ConnectionBody::default()
        };
        let parts = cross_site_request("POST");
        let error = FullstackContext::new(parts)
            .scope(create_connection(body()))
            .await
            .expect_err("cross-site create");
        assert_forbidden(error);

        let parts = cross_site_request("PATCH");
        let error = FullstackContext::new(parts)
            .scope(update_connection(
                "c".into(),
                ConnectionUpdateBody {
                    connection: body(),
                    update_mask: Vec::new(),
                },
            ))
            .await
            .expect_err("cross-site update");
        assert_forbidden(error);

        let parts = cross_site_request("DELETE");
        let error = FullstackContext::new(parts)
            .scope(delete_connection("c".into()))
            .await
            .expect_err("cross-site delete");
        assert_forbidden(error);

        let parts = cross_site_request("POST");
        let error = FullstackContext::new(parts)
            .scope(bulk_delete_connections(BulkDeleteBody {
                connection_ids: vec!["c".into()],
            }))
            .await
            .expect_err("cross-site bulk delete");
        assert_forbidden(error);

        let parts = cross_site_request("POST");
        let error = FullstackContext::new(parts)
            .scope(test_connection(ConnectionTestBody::stored("c")))
            .await
            .expect_err("cross-site test");
        assert_forbidden(error);
    }

    #[test]
    fn bulk_delete_decode_accepts_the_flat_and_rest_shapes() {
        let flat = serde_json::json!({"success": ["c"], "errors": []});
        let response: BulkDeleteResponse = serde_json::from_value(flat).unwrap();
        assert!(matches!(response, BulkDeleteResponse::Flat(_)));
        assert_eq!(response.into_result().success, vec!["c".to_string()]);

        let rest = serde_json::json!({
            "create": null,
            "update": null,
            "delete": {"success": [], "errors": [{"error": "missing", "status_code": 404}]}
        });
        let response: BulkDeleteResponse = serde_json::from_value(rest).unwrap();
        let result = response.into_result();
        assert_eq!(result.errors[0].status_code, 404);

        let wire = serde_json::to_string(&BulkDeleteResponse::Flat(BulkDeleteResult {
            success: vec!["c".into()],
            errors: vec![],
        }))
        .unwrap();
        assert_eq!(wire, r#"{"success":["c"],"errors":[]}"#);
    }
}
