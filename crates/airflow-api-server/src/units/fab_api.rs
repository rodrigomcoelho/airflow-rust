//! `/auth/fab/v1` users, roles and permissions (the FAB provider's `api_fastapi` routes): request
//! validation as pydantic answers it, then `airflow_fab::manage`.
//!
//! Unknown paths and methods stay with the original, which answers its own 404 page.

use std::collections::HashMap;

use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

use airflow_fab::manage::{self, NewUser, Pair, UserPatch};

use super::airflow_conn::is_json_content_type;
use super::airflow_fab::{detail, json as reply};
use super::fab_login::{self, FabApiConfig};
use crate::original::{self, Original};

/// What a role's `update_mask` may name: `actions`, or any attribute of the reference's `RoleBody`
/// (`hasattr`, on pydantic 2.14 and Python 3.13). Only `name` and the pairs select anything.
const ROLE_MASK_NAMES: &str = "actions __abstractmethods__ __annotations__ __class__ __class_getitem__ __class_vars__ __copy__ __deepcopy__ __delattr__ __dict__ __dir__ __doc__ __eq__ __fields__ __fields_set__ __firstlineno__ __format__ __ge__ __get_pydantic_core_schema__ __get_pydantic_json_schema__ __getattr__ __getattribute__ __getstate__ __gt__ __hash__ __init__ __init_subclass__ __iter__ __le__ __lt__ __module__ __ne__ __new__ __pretty__ __private_attributes__ __pydantic_complete__ __pydantic_computed_fields__ __pydantic_core_schema__ __pydantic_custom_init__ __pydantic_decorators__ __pydantic_extra__ __pydantic_extra_info__ __pydantic_fields__ __pydantic_fields_set__ __pydantic_generic_metadata__ __pydantic_init_subclass__ __pydantic_on_complete__ __pydantic_parent_namespace__ __pydantic_post_init__ __pydantic_private__ __pydantic_root_model__ __pydantic_serializer__ __pydantic_setattr_handlers__ __pydantic_validator__ __reduce__ __reduce_ex__ __replace__ __repr__ __repr_args__ __repr_name__ __repr_recursion__ __repr_str__ __rich_repr__ __setattr__ __setstate__ __signature__ __sizeof__ __slots__ __static_attributes__ __str__ __subclasshook__ __weakref__ _abc_impl _calculate_keys _copy_and_set_values _get_value _iter _setattr_handler construct copy dict from_orm json model_computed_fields model_config model_construct model_copy model_dump model_dump_json model_extra model_fields model_fields_set model_json_schema model_parametrized_name model_post_init model_rebuild model_validate model_validate_json model_validate_strings name parse_file parse_obj parse_raw permissions schema schema_json update_forward_refs validate";

pub async fn handle(original: Original, req: Request) -> Response {
    let Some(config) = fab_login::api_config().await else {
        return original::proxy(State(original), req).await;
    };
    let path = req.uri().path().trim_start_matches("/auth/fab/v1/");
    let (family, name) = match path.split_once('/') {
        Some((family, name)) => (family.to_string(), Some(super::decode(name))),
        None => (path.to_string(), None),
    };
    // Starlette decodes before it routes, so `%2F` is a path separator there.
    if name.as_deref().is_some_and(|name| name.contains('/')) {
        return original::proxy(State(original), req).await;
    }
    let method = req.method().clone();
    // The last of repeated keys wins, as in Starlette.
    let query: HashMap<String, String> =
        form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let token = crate::auth::token(&req);
    let is_json = is_json_content_type(req.headers());
    let body = match method {
        Method::POST | Method::PATCH => {
            match axum::body::to_bytes(req.into_body(), crate::original::MAX_PROXY_BODY).await {
                Ok(body) => body,
                Err(_) => return reply(StatusCode::BAD_REQUEST, detail("Invalid request body")),
            }
        }
        _ => Default::default(),
    };
    // FastAPI reads the JSON before the route's dependencies, so a broken one is a 422 even
    // without a token.
    if is_json && !body.is_empty() && serde_json::from_slice::<Value>(&body).is_err() {
        return match ::airflow_dags::api_error::parse_body(&body) {
            Err(err) => reply(StatusCode::UNPROCESSABLE_ENTITY, err.body()),
            Ok(_) => reply(StatusCode::BAD_REQUEST, detail("Invalid request body")),
        };
    }
    let claims = match crate::auth::claims(token).await {
        Ok(claims) => claims,
        Err(response) => return response,
    };
    let permissions = match airflow_fab::authorize::Permissions::for_claims(&claims).await {
        Ok(permissions) => permissions,
        Err(err) => return server_error(&err),
    };
    let view = if family == "users" { "Users" } else { "Roles" };
    if !permissions.has(airflow_fab::authorize::action(method.as_str()), view) {
        return reply(StatusCode::FORBIDDEN, detail("Forbidden"));
    }
    let request = Call {
        query,
        is_json,
        body: &body,
        config,
    };
    match (method.as_str(), family.as_str(), name.as_deref()) {
        ("GET", "users", Some(name)) => request.run(manage::get_user(name)).await,
        ("GET", "users", None) => match request.page("id") {
            Ok((order, limit, offset)) => {
                request.run(manage::get_users(&order, limit, offset)).await
            }
            Err(response) => *response,
        },
        ("POST", "users", None) => request.create_user().await,
        ("PATCH", "users", Some(name)) => request.update_user(name).await,
        ("DELETE", "users", Some(name)) => match manage::delete_user(name).await {
            // FastAPI names the response class even without a body.
            Ok(()) => (
                StatusCode::NO_CONTENT,
                [(header::CONTENT_TYPE, "application/json")],
            )
                .into_response(),
            Err(err) => failed(err),
        },
        ("GET", "roles", Some(name)) => request.run(manage::get_role(name)).await,
        ("GET", "roles", None) => match request.page("name") {
            Ok((order, limit, offset)) => {
                request.run(manage::get_roles(&order, limit, offset)).await
            }
            Err(response) => *response,
        },
        ("POST", "roles", None) => request.create_role().await,
        ("PATCH", "roles", Some(name)) => request.patch_role(name).await,
        ("DELETE", "roles", Some(name)) => {
            let deleted = manage::delete_role(name);
            request
                .run(async { deleted.await.map(|()| Value::Null) })
                .await
        }
        ("GET", "permissions", None) => match request.page("id") {
            Ok((order, limit, offset)) => {
                request
                    .run(manage::get_permissions(&order, limit, offset))
                    .await
            }
            Err(response) => *response,
        },
        // `HEAD`, which axum routes with `GET`.
        _ => reply(StatusCode::METHOD_NOT_ALLOWED, detail("Method Not Allowed")),
    }
}

fn server_error(err: &str) -> Response {
    reply(StatusCode::INTERNAL_SERVER_ERROR, crate::error::body(err))
}

fn failed(err: manage::Error) -> Response {
    match err {
        manage::Error::Http(status, message) => reply(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            detail(&message),
        ),
        manage::Error::Database(err) => server_error(&err.to_string()),
        manage::Error::Other(err) => server_error(&err),
    }
}

fn invalid(errors: Vec<Value>) -> Box<Response> {
    let body = ::airflow_dags::api_error::unprocessable(errors).body();
    Box::new(
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response(),
    )
}

fn error(kind: &str, loc: &[Value], msg: &str, input: &Value) -> Value {
    json!({ "type": kind, "loc": loc, "msg": msg, "input": input })
}

fn under(loc: &[Value], key: impl Into<Value>) -> Vec<Value> {
    let mut loc = loc.to_vec();
    loc.push(key.into());
    loc
}

/// Collects the errors of one body, in pydantic's order.
#[derive(Default)]
struct Checks(Vec<Value>);

impl Checks {
    fn object<'a>(&mut self, loc: &[Value], value: &'a Value) -> Option<&'a Map<String, Value>> {
        let object = value.as_object();
        if object.is_none() {
            let msg = "Input should be a valid dictionary or object to extract fields from";
            self.0.push(error("model_attributes_type", loc, msg, value));
        }
        object
    }

    fn field<'a>(
        &mut self,
        loc: &[Value],
        object: &'a Map<String, Value>,
        name: &str,
    ) -> Option<&'a Value> {
        let value = object.get(name);
        if value.is_none() {
            let input = Value::Object(object.clone());
            self.0.push(error(
                "missing",
                &under(loc, name),
                "Field required",
                &input,
            ));
        }
        value
    }

    fn string(&mut self, loc: &[Value], value: &Value, min_length: usize) -> Option<String> {
        let Some(text) = value.as_str() else {
            let msg = "Input should be a valid string";
            self.0.push(error("string_type", loc, msg, value));
            return None;
        };
        if text.chars().count() < min_length {
            let msg = "String should have at least 1 character";
            let mut failed = error("string_too_short", loc, msg, value);
            failed["ctx"] = json!({ "min_length": min_length });
            self.0.push(failed);
            return None;
        }
        Some(text.to_string())
    }

    /// A required string of a top-level field.
    fn required(
        &mut self,
        body: &Map<String, Value>,
        name: &str,
        min_length: usize,
    ) -> Option<String> {
        let loc = [json!("body")];
        let value = self.field(&loc, body, name)?;
        self.string(&under(&loc, name), value, min_length)
    }

    /// `str | None` with `min_length=1`.
    fn optional(&mut self, body: &Map<String, Value>, name: &str) -> Option<String> {
        let value = body.get(name).filter(|value| !value.is_null())?;
        self.string(&[json!("body"), json!(name)], value, 1)
    }

    fn list<'a>(&mut self, loc: &[Value], value: &'a Value) -> &'a [Value] {
        match value.as_array() {
            Some(items) => items,
            None => {
                let msg = "Input should be a valid list";
                self.0.push(error("list_type", loc, msg, value));
                &[]
            }
        }
    }

    /// The `name` of a nested `{"name": str}` model, which ignores other keys.
    fn named(&mut self, loc: &[Value], value: &Value) -> Option<String> {
        let object = self.object(loc, value)?;
        let name = self.field(loc, object, "name")?;
        self.string(&under(loc, "name"), name, 0)
    }

    /// `list[Role] | None`
    fn roles(&mut self, body: &Map<String, Value>) -> Option<Vec<String>> {
        let value = body.get("roles").filter(|value| !value.is_null())?;
        let loc = [json!("body"), json!("roles")];
        Some(
            self.list(&loc, value)
                .iter()
                .enumerate()
                .filter_map(|(index, item)| self.named(&under(&loc, index), item))
                .collect(),
        )
    }

    /// `list[ActionResource]`, under the key it was sent as.
    fn pairs(&mut self, key: &str, value: &Value) -> Vec<Pair> {
        let loc = [json!("body"), json!(key)];
        let mut pairs = Vec::new();
        for (index, item) in self.list(&loc, value).iter().enumerate() {
            let loc = under(&loc, index);
            let Some(object) = self.object(&loc, item) else {
                continue;
            };
            let mut part = |name: &str| {
                let value = self.field(&loc, object, name)?;
                self.named(&under(&loc, name), value)
            };
            if let (Some(action), Some(resource)) = (part("action"), part("resource")) {
                pairs.push((action, resource));
            }
        }
        pairs
    }

    /// `extra="forbid"`, then the outcome.
    fn finish(mut self, body: &Map<String, Value>, known: &[&str]) -> Result<(), Box<Response>> {
        for (name, value) in body {
            if !known.contains(&name.as_str()) {
                self.0.push(error(
                    "extra_forbidden",
                    &[json!("body"), json!(name)],
                    "Extra inputs are not permitted",
                    value,
                ));
            }
        }
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(invalid(self.0))
        }
    }
}

struct Call<'a> {
    query: HashMap<String, String>,
    is_json: bool,
    body: &'a [u8],
    config: FabApiConfig,
}

impl Call<'_> {
    async fn run(&self, result: impl Future<Output = Result<Value, manage::Error>>) -> Response {
        match result.await {
            Ok(value) => reply(StatusCode::OK, value.to_string()),
            Err(err) => failed(err),
        }
    }

    /// `order_by`, `limit` (`get_effective_limit`) and `offset`.
    fn page(&self, default_order: &str) -> Result<(String, i64, i64), Box<Response>> {
        let mut errors = Vec::new();
        let mut number = |name: &str| {
            let text = self.query.get(name)?;
            let whole = match text.trim().split_once('.') {
                Some((whole, zeros)) if zeros.chars().all(|c| c == '0') => whole,
                _ => text.as_str(),
            };
            let input = json!(text);
            let loc = [json!("query"), json!(name)];
            let Some(number) = ::airflow_dags::api_error::normalize_int_text(whole) else {
                let msg = "Input should be a valid integer, unable to parse string as an integer";
                errors.push(error("int_parsing", &loc, msg, &input));
                return None;
            };
            if number.starts_with('-') {
                let msg = "Input should be greater than or equal to 0";
                let mut failed = error("greater_than_equal", &loc, msg, &input);
                failed["ctx"] = json!({ "ge": 0 });
                errors.push(failed);
                return None;
            }
            Some(number.parse().unwrap_or(i64::MAX))
        };
        let limit = number("limit");
        let offset = number("offset").unwrap_or(0);
        if !errors.is_empty() {
            return Err(invalid(errors));
        }
        let setting = |name: &str, default: i64| {
            airflow_config::get("api", name)
                .and_then(|value| value.trim().parse().ok())
                .unwrap_or(default)
        };
        let limit = match limit.unwrap_or(100) {
            0 => setting("fallback_page_limit", 50),
            limit => limit.min(setting("maximum_page_limit", 100)),
        };
        let order = self
            .query
            .get("order_by")
            .map_or(default_order, String::as_str);
        Ok((order.to_string(), limit, offset))
    }

    /// The body as the object a pydantic model is read from.
    fn object(&self) -> Result<Map<String, Value>, Box<Response>> {
        if !self.is_json && !self.body.is_empty() {
            let text = Value::from(String::from_utf8_lossy(self.body));
            let msg = "Input should be a valid dictionary or object to extract fields from";
            return Err(invalid(vec![error(
                "model_attributes_type",
                &[json!("body")],
                msg,
                &text,
            )]));
        }
        ::airflow_dags::api_error::parse_body(self.body)
            .map_err(|err| Box::new(reply(StatusCode::UNPROCESSABLE_ENTITY, err.body())))
    }

    async fn create_user(&self) -> Response {
        let new = match self.new_user() {
            Ok(new) => new,
            Err(response) => return *response,
        };
        let role = self.config.registration_role.as_deref();
        self.run(manage::create_user(new, role)).await
    }

    fn new_user(&self) -> Result<NewUser, Box<Response>> {
        let body = self.object()?;
        let mut checks = Checks::default();
        let username = checks.required(&body, "username", 1);
        let email = checks.required(&body, "email", 1);
        let first_name = checks.required(&body, "first_name", 1);
        let last_name = checks.required(&body, "last_name", 1);
        let roles = checks.roles(&body).unwrap_or_default();
        let password = checks.required(&body, "password", 0);
        checks.finish(
            &body,
            &[
                "username",
                "email",
                "first_name",
                "last_name",
                "roles",
                "password",
            ],
        )?;
        Ok(NewUser {
            username: username.unwrap_or_default(),
            email: email.unwrap_or_default(),
            first_name: first_name.unwrap_or_default(),
            last_name: last_name.unwrap_or_default(),
            roles,
            password: password.unwrap_or_default(),
        })
    }

    async fn update_user(&self, username: &str) -> Response {
        const FIELDS: [&str; 6] = [
            "username",
            "email",
            "first_name",
            "last_name",
            "roles",
            "password",
        ];
        let body = match self.object() {
            Ok(body) => body,
            Err(response) => return *response,
        };
        let mut checks = Checks::default();
        let mut patch = UserPatch {
            username: checks.optional(&body, "username"),
            email: checks.optional(&body, "email"),
            first_name: checks.optional(&body, "first_name"),
            last_name: checks.optional(&body, "last_name"),
            roles: checks.roles(&body),
            password: body
                .get("password")
                .filter(|value| !value.is_null())
                .and_then(|value| checks.string(&[json!("body"), json!("password")], value, 0)),
        };
        if let Err(response) = checks.finish(&body, &FIELDS) {
            return *response;
        }
        // A missing user is reported before a wrong mask.
        if let Err(err) = manage::get_user(username).await {
            return failed(err);
        }
        if let Some(mask) = self.query.get("update_mask") {
            let selected = mask_fields(mask);
            let unknown: Vec<String> = selected
                .iter()
                .filter(|field| !FIELDS.contains(field))
                .map(|field| manage::python_repr(field))
                .collect();
            if !unknown.is_empty() {
                let message = format!("Unknown update masks: {}", unknown.join(", "));
                return reply(StatusCode::BAD_REQUEST, detail(&message));
            }
            let keep = |field: &str| selected.contains(&field);
            patch.username = patch.username.filter(|_| keep("username"));
            patch.email = patch.email.filter(|_| keep("email"));
            patch.first_name = patch.first_name.filter(|_| keep("first_name"));
            patch.last_name = patch.last_name.filter(|_| keep("last_name"));
            patch.roles = patch.roles.filter(|_| keep("roles"));
            patch.password = patch.password.filter(|_| keep("password"));
        }
        let database_sessions = self.config.database_sessions;
        self.run(manage::update_user(username, patch, database_sessions))
            .await
    }

    /// `RoleBody`: the name, and the pairs when the request sent them. `actions` is the alias of
    /// `permissions`; both are read.
    fn role_body(&self) -> Result<(String, Option<Vec<Pair>>), Box<Response>> {
        let body = self.object()?;
        let mut checks = Checks::default();
        let name = checks.required(&body, "name", 1);
        let key = if body.contains_key("actions") {
            "actions"
        } else {
            "permissions"
        };
        let pairs = body.get(key).map(|value| checks.pairs(key, value));
        checks.finish(&body, &["name", key])?;
        Ok((name.unwrap_or_default(), pairs))
    }

    async fn create_role(&self) -> Response {
        match self.role_body() {
            Ok((name, pairs)) => {
                let pairs = pairs.unwrap_or_default();
                self.run(manage::create_role(&name, &pairs)).await
            }
            Err(response) => *response,
        }
    }

    async fn patch_role(&self, name: &str) -> Response {
        let (new_name, mut pairs) = match self.role_body() {
            Ok(body) => body,
            Err(response) => return *response,
        };
        if let Err(err) = manage::get_role(name).await {
            return failed(err);
        }
        let mut new_name = Some(new_name);
        if let Some(mask) = self
            .query
            .get("update_mask")
            .filter(|mask| !mask.is_empty())
        {
            let selected = mask_fields(mask);
            if let Some(field) = selected
                .iter()
                .find(|field| !ROLE_MASK_NAMES.split(' ').any(|name| name == **field))
            {
                let message = format!("'{field}' in update_mask is unknown");
                return reply(StatusCode::BAD_REQUEST, detail(&message));
            }
            new_name = new_name.filter(|_| selected.contains(&"name"));
            pairs = pairs
                .filter(|_| selected.contains(&"actions") || selected.contains(&"permissions"));
        }
        self.run(manage::patch_role(
            name,
            new_name.as_deref(),
            pairs.as_deref(),
        ))
        .await
    }
}

fn mask_fields(mask: &str) -> Vec<&str> {
    mask.split(',')
        .map(str::trim)
        .filter(|field| !field.is_empty())
        .collect()
}
