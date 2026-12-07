//! `/ui/api/*` server functions for the data layer, calling `airflow-api-core` in-process.
//!
//! ADR-118: server functions never call the Python fallback. Pool reads and writes go through the
//! shared application layer (`airflow_api_core::admin`, which owns the same SQL as `/api/v2`);
//! variables still use the domain layer until RT-25 ports their writes (TODO RT-25).
//!
//! Auth: every function resolves the caller from the request cookie/Bearer and enforces the same
//! FAB permission as the REST route: `Pools` for the pool family, `Variables` for the variable
//! family, and authentication only for `config` (`routes/ui/config.py:44-49`). Mutations also run
//! the same-origin check from `docs/research/ui-dioxus-fullstack.md` §2.4.
//!
//! Success responses are always HTTP 200 with the JSON entity; a non-2xx is carried by
//! `ServerFnError.code`, which the Dioxus client decodes into `QueryError`. That is a server
//! function contract, not the REST contract: the REST routes keep their exact 201/204 statuses.
//!
//! The body DTOs mirror the reference's strict pydantic models
//! (`core_api/datamodels/{pools,variables}.py`): unknown fields are rejected, pool names and
//! variable keys are non-blank, `team_name` is rejected while `core.multi_team` has no native
//! implementation (ADR-117 routes those deployments to React).

use dioxus::prelude::*;
#[cfg(feature = "server")]
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use airflow_ui_api::dto::admin::{
    ConnectionCollection, ConnectionResponse, ConnectionTestResponse, PoolCollection, PoolResponse,
    VariableCollection, VariableResponse,
};
use airflow_ui_api::dto::assets::{AssetCollection, AssetEventResponse, CreateAssetEventBody};
use airflow_ui_kit::forms::ConnectionHookMetaData;

use crate::data::config::UiConfig;
use crate::shell::model::ShellData;
#[cfg(feature = "server")]
use crate::shell::model::{CurrentUser, ExtraMenuItem, MENU_ITEMS};

#[cfg(feature = "server")]
use crate::data::auth::{self, server_error};

/// `PoolBody` (`core_api/datamodels/pools.py:98-114`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolBody {
    pub name: String,
    pub slots: i64,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub include_deferred: bool,
    #[serde(default)]
    pub team_name: Option<String>,
}

/// The editable fields of `PATCH /api/v2/pools/{pool_name}` plus the reference's `update_mask`:
/// `None` means "leave it alone", `clear_description` writes SQL NULL. The form only fills the
/// fields the user changed so two tabs editing different fields do not overwrite each other.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolUpdate {
    pub name: String,
    #[serde(default)]
    pub slots: Option<i64>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub clear_description: bool,
    #[serde(default)]
    pub include_deferred: Option<bool>,
    #[serde(default)]
    pub team_name: Option<String>,
}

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
    pub status_code: u16,
}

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
    #[serde(default)]
    pub success: Vec<String>,
    #[serde(default)]
    pub errors: Vec<BulkDeleteError>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BulkDeleteError {
    pub error: String,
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

/// `GET /ui/config` with the data-layer fields (`routes/ui/config.py:35-75`).
#[get("/ui/api/config")]
pub async fn config() -> Result<UiConfig, ServerFnError> {
    auth::authenticated().await?;
    Ok(UiConfig::from_config())
}

/// `/ui/auth/menus` + `/ui/auth/me` for the shell.
///
/// TODO(FND-04/FND-05): the shell unit will own the full contract (plugins, custom logo, version,
/// teams); this native subset is what the nav needs, filtered with the same FAB `menu_access`
/// permissions as `fab_auth_manager.filter_authorized_menu_items`. A failed lookup falls back to
/// the static admin menu so a transient DB error cannot blank the sidebar; page data still
/// enforces its own permissions.
#[get("/ui/api/shell")]
pub async fn shell() -> Result<ShellData, ServerFnError> {
    Ok(load_shell().await)
}

#[cfg(feature = "server")]
async fn load_shell() -> ShellData {
    let Ok(claims) = auth::claims().await else {
        return ShellData::default();
    };
    let Some(user_id) = claims.sub.clone() else {
        return ShellData::default();
    };
    let Ok(permissions) = airflow_fab::authorize::Permissions::load(&user_id).await else {
        return ShellData::default();
    };
    let current_user = airflow_fab::username(&user_id)
        .await
        .ok()
        .flatten()
        .map(|username| CurrentUser {
            id: user_id.parse().unwrap_or_default(),
            username,
            teams: None,
        });
    ShellData {
        authorized_menu_items: MENU_ITEMS
            .iter()
            .filter(|item| permissions.has("menu_access", menu_resource(item)))
            .map(|item| (*item).to_string())
            .collect(),
        extra_menu_items: SECURITY_MENU
            .iter()
            .filter(|(_, resource, _)| permissions.has("menu_access", resource))
            .map(|(text, _, href)| ExtraMenuItem {
                text: (*text).to_string(),
                href: (*href).to_string(),
            })
            .collect(),
        current_user,
        enable_swagger_ui: UiConfig::from_config().enable_swagger_ui,
        ..ShellData::default()
    }
}

/// `_MAP_MENU_ITEM_TO_FAB_RESOURCE_TYPE` (`fab_auth_manager.py:170-201`): the resource a menu
/// entry needs `menu_access` on.
#[cfg(feature = "server")]
fn menu_resource(item: &str) -> &'static str {
    match item {
        "Required Actions" => "HITL Detail",
        "Assets" => "Assets",
        "Audit Log" => "Audit Logs",
        "Config" => "Configurations",
        "Connections" => "Connections",
        "Dags" | "Dag Bundles" => "DAGs",
        "Deadlines" => "DAG Runs",
        "Docs" => "Documentation",
        "Jobs" => "Jobs",
        "Plugins" => "Plugins",
        "Pools" => "Pools",
        "Providers" => "Providers",
        "Variables" => "Variables",
        "XComs" => "XComs",
        _ => "",
    }
}

/// `get_extra_menu_items` (`fab_auth_manager.py:743-778`).
#[cfg(feature = "server")]
const SECURITY_MENU: &[(&str, &str, &str)] = &[
    ("Users", "List Users", "/auth/users/list/"),
    ("Roles", "List Roles", "/auth/roles/list/"),
    ("Actions", "Actions", "/auth/actions/list/"),
    ("Resources", "Resources", "/auth/resources/list/"),
    ("Permissions", "Permission Pairs", "/auth/permissions/list/"),
];

/// `GET /api/v2/pools` equivalent: the rows the reference page renders.
///
/// `query` is the same query string the REST route accepts (`limit`, `offset`, repeated
/// `order_by`, `pool_name_pattern`/`pool_name_prefix_pattern`), so the page and a bookmark
/// resolve through one parser and one SQL path.
#[get("/ui/api/pools?query")]
pub async fn pools(query: Option<String>) -> Result<PoolCollection, ServerFnError> {
    auth::require("can_read", "Pools").await?;
    let params = airflow_conn::PoolListParams::parse(query.as_deref().unwrap_or_default())
        .map_err(pool_list_error)?;
    let pools = airflow_api_core::admin::pools_page(&params)
        .await
        .map_err(api_error)?;
    ui(pools)
}

/// `PATCH /api/v2/pools/{pool_name}` (`routes/public/pools.py:140-171`).
///
/// `PoolUpdate` carries the reference `update_mask`: only the fields the edit dialog changed are
/// written. `default_pool` keeps its description, like the upstream form's disabled textarea
/// (`PoolForm.tsx:150`).
#[patch("/ui/api/pools?pool_name")]
pub async fn update_pool(
    pool_name: String,
    body: PoolUpdate,
) -> Result<PoolResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_edit", "Pools").await?;
    reject_team(&body.team_name)?;
    if body.name != pool_name {
        return Err(server_error(
            400,
            "The pool name in the request body does not match the URL parameter",
        ));
    }
    let description = if pool_name == "default_pool" {
        None
    } else if body.clear_description {
        Some(None)
    } else {
        body.description.as_deref().map(Some)
    };
    if !airflow_conn::pool_exists(&pool_name)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            404,
            format!("The Pool with name: `{pool_name}` was not found"),
        ));
    }
    let pool = airflow_api_core::admin::update_pool(
        &pool_name,
        body.slots,
        description,
        body.include_deferred,
    )
    .await
    .map_err(api_error)?;
    ui(pool)
}

#[cfg(feature = "server")]
fn pool_list_error(error: airflow_conn::PoolListError) -> ServerFnError {
    let message = match &error {
        airflow_conn::PoolListError::Disallowed(name) => format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        ),
        airflow_conn::PoolListError::Invalid { message, .. } => message.clone(),
        airflow_conn::PoolListError::BadRequest(message) => message.clone(),
    };
    server_error(error.status(), message)
}

/// `GET /api/v2/variables` equivalent: the rows the reference page renders, with the same
/// `limit`/`offset`/`order_by`/key-pattern parameters as the REST route.
#[get("/ui/api/variables?query")]
pub async fn variables(query: Option<String>) -> Result<VariableCollection, ServerFnError> {
    auth::require("can_read", "Variables").await?;
    let params = airflow_conn::VariableListParams::parse(query.as_deref().unwrap_or_default())
        .map_err(variable_list_error)?;
    let variables = airflow_api_core::admin::variables_page(&params)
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

/// `POST /api/v2/pools` (`routes/public/pools.py:173-181`).
#[post("/ui/api/pools")]
pub async fn create_pool(body: PoolBody) -> Result<PoolResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Pools").await?;
    reject_team(&body.team_name)?;
    validate_pool_name(&body.name)?;

    if airflow_conn::pool_exists(&body.name)
        .await
        .map_err(internal_error)?
    {
        return Err(server_error(
            409,
            format!("The Pool with name: `{}` already exists", body.name),
        ));
    }
    let pool = airflow_api_core::admin::create_pool(
        &body.name,
        body.slots,
        body.description.as_deref(),
        body.include_deferred,
    )
    .await
    .map_err(api_error)?;
    ui(pool)
}

/// `DELETE /api/v2/pools/{pool_name}` (`routes/public/pools.py:53-81`).
///
/// The name travels as a query parameter because the Dioxus server-function macro has no
/// `{param:path}` pattern; the REST route keeps its path contract.
#[delete("/ui/api/pools?pool_name")]
pub async fn delete_pool(pool_name: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_delete", "Pools").await?;
    if pool_name == "default_pool" {
        return Err(server_error(400, "Default Pool can't be deleted"));
    }
    match airflow_api_core::admin::delete_pool(&pool_name)
        .await
        .map_err(api_error)?
    {
        true => Ok(()),
        false => Err(server_error(
            404,
            format!("The Pool with name: `{pool_name}` was not found"),
        )),
    }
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
    let mut response = VariableBulkResponse::default();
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
                let result = airflow_api_core::admin::bulk_create_variables(
                    &inputs,
                    bulk_on_existence(action_on_existence),
                )
                .await
                .map_err(api_error)?;
                response.create = Some(result.into());
            }
            VariableBulkAction::Delete {
                action_on_non_existence,
                entities,
            } => {
                auth::require("can_delete", "Variables").await?;
                let result = airflow_api_core::admin::bulk_delete_variables(
                    &entities,
                    bulk_on_non_existence(action_on_non_existence),
                )
                .await
                .map_err(api_error)?;
                response.delete = Some(result.into());
            }
        }
    }
    Ok(response)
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
/// `GET /api/v2/connections` equivalent: the rows the reference page renders.
#[get("/ui/api/connections?query")]
pub async fn connections(query: Option<String>) -> Result<ConnectionCollection, ServerFnError> {
    auth::require("can_read", "Connections").await?;
    let params = airflow_conn::ConnectionListParams::parse(query.as_deref().unwrap_or_default())
        .map_err(pool_list_error)?;
    let connections = airflow_api_core::admin::connections_page(&params)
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
) -> Result<BulkDeleteResult, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_delete", "Connections").await?;
    let result = airflow_api_core::admin::bulk_delete_connections(&body.connection_ids)
        .await
        .map_err(api_error)?;
    Ok(BulkDeleteResult {
        success: result.success,
        errors: result
            .errors
            .into_iter()
            .map(|error| BulkDeleteError {
                error: error.error,
                status_code: error.status_code,
            })
            .collect(),
    })
}

/// `POST /api/v2/connections/test` (`routes/public/connections.py:337-435`).
#[post("/ui/api/connections/test")]
pub async fn test_connection(
    body: ConnectionBody,
) -> Result<ConnectionTestResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Connections").await?;
    auth::require("can_read", "Connections").await?;
    reject_team(&body.team_name)?;
    validate_connection_id(&body.connection_id)?;
    let extra = normalized_extra(body.extra.clone())?;
    let request = serde_json::json!({
        "connection_id": body.connection_id,
        "conn_type": body.conn_type,
        "description": body.description,
        "host": body.host,
        "login": body.login,
        "password": body.password,
        "schema": body.schema,
        "port": body.port,
        "extra": extra,
    });
    airflow_api_core::admin::test_connection(request)
        .await
        .map_err(|error| server_error(error.status, error.message))
}

/// `GET /ui/assets` equivalent: the rows the assets page renders, with the group, event and
/// last-event filters of the reference list route.
#[get("/ui/api/assets?query")]
pub async fn assets(query: Option<String>) -> Result<AssetCollection, ServerFnError> {
    // `GET /ui/assets` requires both resources because the rows embed their aliases
    // (`routes/ui/assets.py:66-72`).
    auth::require("can_read", "Assets").await?;
    auth::require("can_read", "Asset Aliases").await?;
    airflow_api_core::ui::assets::assets(query.as_deref().unwrap_or_default())
        .await
        .map_err(api_error)
}

/// `POST /api/v2/assets/events` (`routes/public/assets.py:391-433`), the dialog's manual event.
#[post("/ui/api/assets/events")]
pub async fn create_asset_event(
    body: CreateAssetEventBody,
) -> Result<AssetEventResponse, ServerFnError> {
    auth::require_same_origin()?;
    auth::require("can_create", "Assets").await?;
    airflow_api_core::ui::assets::create_asset_event(&body)
        .await
        .map_err(api_error)
}

/// `POST /api/v2/assets/{asset_id}/materialize` (`routes/public/assets.py:436-520`).
///
/// The dialog's trigger form is not part of this unit: the run is created with the reference
/// defaults (generated run id, logical date now, empty conf). The Dag-run grant is the same check
/// the REST route applies before starting the materialization.
#[post("/ui/api/assets/materialize?asset_id")]
pub async fn materialize_asset(asset_id: i32) -> Result<String, ServerFnError> {
    auth::require_same_origin()?;
    let claims = auth::require("can_create", "Assets").await?;
    let dag_id = airflow_api_core::ui::assets::materializing_dag(asset_id)
        .await
        .map_err(api_error)?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| server_error(401, "Not authenticated"))?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| server_error(500, "Internal Server Error"))?;
    if !airflow_fab::authorize::authorize_dag(
        &permissions,
        "POST",
        Some(&dag_id),
        airflow_fab::authorize::Entity::Run,
    ) {
        return Err(server_error(
            403,
            format!(
                "User is not authorized to trigger a run for Dag: {dag_id} that materializes this asset"
            ),
        ));
    }
    airflow_api_core::ui::assets::materialize(&dag_id, b"{}", Some(&user_id))
        .await
        .map_err(api_error)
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

/// On edit, an emptied textarea clears `extra`; `{}` is the page's "unchanged" value like
/// `useEditConnection.tsx:103` (`extra: "{}" ? undefined`).
#[cfg(feature = "server")]
fn update_extra(value: Option<String>) -> Result<Option<Option<String>>, ServerFnError> {
    match value {
        Some(text) if text.trim().is_empty() => Ok(Some(None)),
        Some(text) => match serde_json::from_str::<serde_json::Value>(&text) {
            Ok(serde_json::Value::Object(object)) if object.is_empty() => Ok(None),
            Ok(serde_json::Value::Object(_)) => Ok(Some(Some(text))),
            _ => Err(server_error(
                422,
                "The `extra` field must be a valid JSON object (e.g., {'key': 'value'})",
            )),
        },
        None => Ok(None),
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

/// The domain `PoolResponse` and the UI DTO are byte-identical (proved by
/// `airflow-api-core`'s round-trip test). Going through `serde_json` keeps one serializer instead
/// of a field-by-field copy; the server function's declared type must be the UI DTO because the
/// wasm client decodes it (`docs/research/ui-dioxus-fullstack.md` §3.4).
#[cfg(feature = "server")]
fn ui<T, U>(value: U) -> Result<T, ServerFnError>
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

#[cfg(feature = "server")]
fn reject_team(team_name: &Option<String>) -> Result<(), ServerFnError> {
    if team_name.is_some() {
        return Err(server_error(
            400,
            "team_name is not supported by the Rust UI; multi-team deployments use the React UI",
        ));
    }
    Ok(())
}

/// `StringConstraints(pattern=r"\S", max_length=256)` (`core_api/datamodels/pools.py:103`).
#[cfg(feature = "server")]
fn validate_pool_name(name: &str) -> Result<(), ServerFnError> {
    if !name.chars().any(|character| !character.is_whitespace()) {
        return Err(server_error(400, "The pool name must not be blank"));
    }
    if name.chars().count() > 256 {
        return Err(server_error(
            400,
            "The pool name must be at most 256 characters",
        ));
    }
    Ok(())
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
    use airflow_ui_api::dto::admin::PoolResponse as UiPoolResponse;
    use dioxus::fullstack::FullstackContext;
    use dioxus::server::axum::http::Request;

    #[test]
    fn the_ui_conversion_keeps_the_domain_bytes() {
        let domain = airflow_conn::PoolResponse {
            name: "default_pool".into(),
            slots: 128,
            description: None,
            include_deferred: false,
            occupied_slots: 1,
            running_slots: 1,
            queued_slots: 0,
            scheduled_slots: 0,
            open_slots: 127,
            deferred_slots: 0,
            team_name: None,
        };
        let convert: UiPoolResponse =
            ui(domain).expect("domain and UI DTOs are structurally equal");
        assert_eq!(convert.name, "default_pool");
        assert_eq!(convert.open_slots, 127);
    }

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
    fn blank_names_and_long_keys_are_rejected() {
        assert!(validate_pool_name("  ").is_err());
        assert!(validate_pool_name("default_pool").is_ok());
        assert!(validate_variable_key(" ").is_err());
        assert!(validate_variable_key(&"a".repeat(251)).is_err());
        assert!(validate_variable_key(&"a".repeat(250)).is_ok());
    }

    #[test]
    fn team_names_are_rejected_until_multi_team_is_native() {
        assert!(reject_team(&Some("team".into())).is_err());
        assert!(reject_team(&None).is_ok());
    }

    async fn unauthorized(
        future: impl std::future::Future<Output = Result<impl std::fmt::Debug, ServerFnError>>,
    ) -> ServerFnError {
        match future.await {
            Err(error) => error,
            Ok(value) => panic!("expected a 401, got {value:?}"),
        }
    }

    #[tokio::test]
    async fn a_request_without_a_token_is_rejected_before_any_database_work() {
        let parts = Request::builder()
            .uri("/ui/api/pools")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let error = FullstackContext::new(parts)
            .scope(unauthorized(pools(None)))
            .await;
        match error {
            ServerFnError::ServerError { code, message, .. } => {
                assert_eq!(code, 401);
                assert_eq!(message, "Not authenticated");
            }
            other => panic!("expected a 401, got {other:?}"),
        }

        let parts = Request::builder()
            .uri("/ui/api/variables")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let error = FullstackContext::new(parts)
            .scope(unauthorized(variables(None)))
            .await;
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
            other => panic!("expected a 401, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn the_config_endpoint_also_requires_authentication() {
        let parts = Request::builder()
            .uri("/ui/api/config")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let error = FullstackContext::new(parts)
            .scope(unauthorized(config()))
            .await;
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
            other => panic!("expected a 401, got {other:?}"),
        }
    }

    fn cross_site_request(method: &str) -> dioxus::fullstack::http::request::Parts {
        Request::builder()
            .method(method)
            .uri("/ui/api/pools")
            .header("sec-fetch-site", "cross-site")
            .body(())
            .unwrap()
            .into_parts()
            .0
    }

    fn body(name: &str) -> PoolBody {
        PoolBody {
            name: name.to_string(),
            slots: 1,
            description: None,
            include_deferred: false,
            team_name: None,
        }
    }

    #[tokio::test]
    async fn cross_site_writes_are_rejected_before_auth() {
        let parts = cross_site_request("POST");
        let error = FullstackContext::new(parts)
            .scope(create_pool(body("p")))
            .await
            .expect_err("cross-site create");
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 403),
            other => panic!("expected a 403, got {other:?}"),
        }

        let parts = cross_site_request("PATCH");
        let error = FullstackContext::new(parts)
            .scope(update_pool(
                "p".to_string(),
                PoolUpdate {
                    name: "p".to_string(),
                    slots: None,
                    description: None,
                    clear_description: false,
                    include_deferred: None,
                    team_name: None,
                },
            ))
            .await
            .expect_err("cross-site update");
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 403),
            other => panic!("expected a 403, got {other:?}"),
        }

        let parts = cross_site_request("DELETE");
        let error = FullstackContext::new(parts)
            .scope(delete_pool("p".to_string()))
            .await
            .expect_err("cross-site delete");
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 403),
            other => panic!("expected a 403, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn the_shell_falls_back_to_the_static_menu_without_a_token() {
        let parts = Request::builder()
            .uri("/ui/api/shell")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let shell = FullstackContext::new(parts)
            .scope(shell())
            .await
            .expect("shell data");
        assert_eq!(
            shell.authorized_menu_items,
            ShellData::default().authorized_menu_items
        );
        assert!(shell.extra_menu_items.is_empty());
        assert!(shell.current_user.is_none());
    }

    #[test]
    fn every_menu_item_maps_to_its_fab_resource() {
        assert_eq!(menu_resource("Required Actions"), "HITL Detail");
        assert_eq!(menu_resource("Dag Bundles"), "DAGs");
        assert_eq!(menu_resource("Deadlines"), "DAG Runs");
        assert_eq!(menu_resource("Config"), "Configurations");
        assert_eq!(menu_resource("Pools"), "Pools");
        assert_eq!(menu_resource("unknown"), "");
    }

    #[test]
    fn strict_bodies_reject_unknown_fields() {
        let body = r#"{"name":"p","slots":1,"include_deferred":false,"extra":1}"#;
        assert!(serde_json::from_str::<PoolBody>(body).is_err());
        let body = r#"{"key":"k","value":"v"}"#;
        assert!(serde_json::from_str::<VariableBody>(body).is_ok());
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

        assert_eq!(update_extra(Some("  ".into())).unwrap(), Some(None));
        assert_eq!(update_extra(Some("{}".into())).unwrap(), None);
        assert_eq!(
            update_extra(Some(r#"{"a": 1}"#.into())).unwrap(),
            Some(Some(r#"{"a": 1}"#.to_string()))
        );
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
        let parts = Request::builder()
            .uri("/ui/api/connections")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let error = FullstackContext::new(parts)
            .scope(unauthorized(connections(None)))
            .await;
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
            other => panic!("expected a 401, got {other:?}"),
        }

        let parts = Request::builder()
            .uri("/ui/api/connections/hook_meta")
            .body(())
            .unwrap()
            .into_parts()
            .0;
        let error = FullstackContext::new(parts)
            .scope(unauthorized(connection_hook_meta()))
            .await;
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 401),
            other => panic!("expected a 401, got {other:?}"),
        }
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
            .scope(test_connection(body()))
            .await
            .expect_err("cross-site test");
        assert_forbidden(error);
    }

    fn assert_forbidden(error: ServerFnError) {
        match error {
            ServerFnError::ServerError { code, .. } => assert_eq!(code, 403),
            other => panic!("expected a 403, got {other:?}"),
        }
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
}
