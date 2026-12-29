//! Celery `execute_workload` wire contract for the native scheduler.
//!
//! Sources, under `reference/airflow/`: `airflow-core/src/airflow/executors/workloads/task.py:39-140`
//! (executor-only `ti` fields, `ExecuteTask` defaults and its serialised order),
//! `.../workloads/base.py:93-146` (`BundleInfo`, `token_scope = "workload"`),
//! `airflow-core/src/airflow/executors/base_executor.py:234-251` (the workload signer takes its
//! audience from `[execution_api]`, unlike the REST `[api_auth]` one),
//! `airflow-core/src/airflow/api_fastapi/auth/tokens.py:468-498` (claim set, `kid`) and
//! `providers/celery/src/airflow/providers/celery/executors/celery_executor_utils.py:445-484`
//! (`external_executor_id` is the Celery task id). The envelope itself is pinned by
//! `harness/executor/reference-frame.json`.

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::Utc;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

/// Audience of workload tokens (`config_templates/config.yml:2457-2470`), distinct from the
/// REST default `apache-airflow` (`auth/managers/base_auth_manager.py:982-1012`).
pub const WORKLOAD_AUDIENCE: &str = "urn:airflow.apache.org:task";

const WORKLOAD_SCOPE: &str = "workload";
const EXECUTE_WORKLOAD: &str = "execute_workload";

/// The executor-only projection of a task instance. Field order is part of the payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TiRef {
    pub id: String,
    pub task_id: String,
    pub dag_id: String,
    pub run_id: String,
    pub try_number: i64,
    pub dag_version_id: String,
    pub map_index: i64,
    pub hostname: Option<String>,
    pub context_carrier: Option<Value>,
    pub queue: String,
    pub pool_slots: i64,
    pub priority_weight: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BundleInfo {
    pub name: String,
    pub version: Option<String>,
    pub version_data: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkloadType {
    ExecuteTask,
}

/// `ExecuteTask` payload; field order matches `workloads/task.py:68-74` plus its bases.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workload {
    pub token: String,
    pub dag_rel_path: String,
    pub bundle_info: BundleInfo,
    pub log_path: Option<String>,
    pub ti: TiRef,
    pub sentry_integration: String,
    #[serde(rename = "type")]
    pub type_: WorkloadType,
}

#[derive(Debug)]
pub enum TokenError {
    MissingSecret,
    MissingAudience,
    Encode(jsonwebtoken::errors::Error),
}

impl fmt::Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingSecret => write!(f, "JWT secret is not configured"),
            Self::MissingAudience => write!(f, "execution API JWT audience is not configured"),
            Self::Encode(err) => write!(f, "could not sign workload token: {err}"),
        }
    }
}

impl std::error::Error for TokenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Encode(err) => Some(err),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub struct PublishError(redis::RedisError);

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "could not publish workload: {}", self.0)
    }
}

impl std::error::Error for PublishError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

impl From<redis::RedisError> for PublishError {
    fn from(err: redis::RedisError) -> Self {
        Self(err)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CeleryStatus {
    Success,
    Failure,
    Revoked,
    Started,
    Pending,
    Retry,
    Unknown,
}

impl From<&str> for CeleryStatus {
    fn from(status: &str) -> Self {
        match status {
            "SUCCESS" => Self::Success,
            "FAILURE" => Self::Failure,
            "REVOKED" => Self::Revoked,
            "STARTED" => Self::Started,
            "PENDING" => Self::Pending,
            "RETRY" => Self::Retry,
            _ => Self::Unknown,
        }
    }
}

#[derive(Serialize)]
struct Claims<'a> {
    sub: &'a str,
    scope: &'a str,
    jti: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    iss: Option<&'a str>,
    aud: &'a str,
    nbf: i64,
    exp: i64,
    iat: i64,
}

/// Template placeholders of `config_templates/config.yml`: the reference mints a generated key
/// when it creates `airflow.cfg` (`write_default_airflow_configuration_if_needed`). A value still
/// holding one is unset.
const PLACEHOLDERS: [&str; 2] = ["{JWT_SECRET_KEY}", "{SECRET_KEY}"];

/// The configured secret, or `None` for empty and placeholder values. Signing with a placeholder
/// would mint tokens every deployment shares, so it must be treated as missing.
fn configured_secret(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && !PLACEHOLDERS.contains(&value.as_str()))
}

/// Mints an HS512 workload token with the configured secret, issuer and execution audience.
pub fn token(ti: &TiRef, ttl_secs: i64) -> Result<String, TokenError> {
    let secret = configured_secret(airflow_config::get("api_auth", "jwt_secret"))
        .ok_or(TokenError::MissingSecret)?;
    let audience = airflow_config::get("execution_api", "jwt_audience")
        .and_then(|value| value.split(',').next().map(str::trim).map(str::to_string))
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| WORKLOAD_AUDIENCE.to_string());
    let issuer = airflow_config::get("api_auth", "jwt_issuer").filter(|value| !value.is_empty());
    mint(
        ti,
        ttl_secs,
        &secret,
        issuer.as_deref(),
        &audience,
        Utc::now().timestamp(),
    )
}

fn mint(
    ti: &TiRef,
    ttl_secs: i64,
    secret: &str,
    issuer: Option<&str>,
    audience: &str,
    now: i64,
) -> Result<String, TokenError> {
    let claims = Claims {
        sub: &ti.id,
        scope: WORKLOAD_SCOPE,
        jti: Uuid::new_v4().simple().to_string(),
        iss: issuer,
        aud: audience,
        nbf: now,
        exp: now + ttl_secs,
        iat: now,
    };
    let mut header = Header::new(Algorithm::HS512);
    // A symmetric key has no thumbprint to derive a `kid` from (`tokens.py:404-410`).
    header.kid = Some("not-used".into());
    let key = EncodingKey::from_secret(secret.as_bytes()).map_err(TokenError::Encode)?;
    encode(&header, &claims, &key).map_err(TokenError::Encode)
}

/// Builds the kombu protocol v2 envelope for `ExecuteTask`.
pub fn frame(workload: &Workload, task_id: &str) -> Value {
    // These types are JSON-only, so serialising cannot fail; the publish path must not panic.
    let workload_json = serde_json::to_string(workload).unwrap_or_else(|_| "{}".to_string());
    let args = Value::String(workload_json.clone()).to_string();
    // Python `json.dumps` spacing of the task tuple, with the workload as a compact JSON string.
    let body = format!(
        "[[{}], {{}}, {{\"callbacks\": null, \"errbacks\": null, \"chain\": null, \"chord\": null}}]",
        args
    );

    object([
        ("body", Value::String(STANDARD.encode(body))),
        ("content-encoding", Value::from("utf-8")),
        ("content-type", Value::from("application/json")),
        (
            "headers",
            object([
                ("lang", Value::from("py")),
                ("task", Value::from(EXECUTE_WORKLOAD)),
                ("id", Value::from(task_id)),
                ("shadow", Value::Null),
                ("eta", Value::Null),
                ("expires", Value::Null),
                ("group", Value::Null),
                ("group_index", Value::Null),
                ("retries", Value::from(0_i64)),
                ("timelimit", Value::Array(vec![Value::Null, Value::Null])),
                ("root_id", Value::from(task_id)),
                ("parent_id", Value::Null),
                ("argsrepr", Value::String(argsrepr(&workload_json))),
                ("kwargsrepr", Value::from("{}")),
                ("origin", Value::String(origin())),
                ("ignore_result", Value::from(false)),
                ("replaced_task_nesting", Value::from(0_i64)),
                ("stamped_headers", Value::Null),
                ("stamps", Value::Object(Map::new())),
            ]),
        ),
        (
            "properties",
            object([
                ("correlation_id", Value::from(task_id)),
                ("reply_to", Value::String(Uuid::new_v4().to_string())),
                ("delivery_mode", Value::from(2_i64)),
                (
                    "delivery_info",
                    object([
                        ("exchange", Value::from("")),
                        ("routing_key", Value::from(workload.ti.queue.as_str())),
                    ]),
                ),
                ("priority", Value::from(0_i64)),
                ("body_encoding", Value::from("base64")),
                ("delivery_tag", Value::String(Uuid::new_v4().to_string())),
            ]),
        ),
    ])
}

fn object<const N: usize>(entries: [(&'static str, Value); N]) -> Value {
    Value::Object(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

/// Python `repr` of `(workload_json,)` as Celery's `saferepr(..., 1024)` renders it:
/// `('` spends two of the 1024 chars, `truncate` keeps 1023 and adds `...`, and the
/// exhausted budget then emits `, ...` instead of closing the tuple.
fn argsrepr(workload_json: &str) -> String {
    const BUDGET: usize = 1023;
    if workload_json.chars().count() >= BUDGET {
        let head: String = workload_json.chars().take(BUDGET).collect();
        format!("('{}...', ...", escape_single_quotes(&head))
    } else {
        format!("('{}',)", escape_single_quotes(workload_json))
    }
}

fn escape_single_quotes(value: &str) -> String {
    value.replace('\'', "\\'")
}

fn origin() -> String {
    // The worker already refuses to start on a broken callable; this is the producer identity.
    let hostname =
        airflow_config::hostname::get_hostname().unwrap_or_else(|_| "localhost".to_string());
    format!("gen{}@{}", std::process::id(), hostname)
}

/// One broker connection for a batch of messages, opened by the first one and again after a
/// publish that failed or was cancelled.
pub struct Publisher<'a> {
    url: &'a str,
    connection: Option<redis::aio::MultiplexedConnection>,
}

impl<'a> Publisher<'a> {
    pub fn new(url: &'a str) -> Self {
        Self {
            url,
            connection: None,
        }
    }

    /// `LPUSH`es the envelope onto the queue, exactly as the Redis transport of kombu does.
    pub async fn publish(&mut self, queue: &str, frame: &Value) -> Result<(), PublishError> {
        // Taken out until the push succeeds, so a broken connection is never reused.
        let mut connection = match self.connection.take() {
            Some(connection) => connection,
            None => {
                crate::RedisTls::broker_client(self.url)?
                    .get_multiplexed_async_connection()
                    .await?
            }
        };
        redis::cmd("LPUSH")
            .arg(crate::keys::prefixed(queue))
            .arg(frame.to_string())
            .query_async::<i64>(&mut connection)
            .await?;
        self.connection = Some(connection);
        Ok(())
    }
}

/// [`Publisher::publish`] on a connection of its own.
pub async fn publish(url: &str, queue: &str, frame: &Value) -> Result<(), PublishError> {
    Publisher::new(url).publish(queue, frame).await
}

/// `app.control.revoke(task_id)`: a kombu pidbox broadcast telling every live worker to discard
/// the task instead of running it. Running tasks are not terminated.
pub async fn revoke(url: &str, task_id: &str) -> Result<(), PublishError> {
    let client = crate::RedisTls::broker_client(url)?;
    let db = client.get_connection_info().redis_settings().db();
    let request = json!({
        "method": "revoke",
        "arguments": {"task_id": task_id, "terminate": false, "signal": "SIGTERM"},
        "destination": null,
        "pattern": null,
        "matcher": null,
    });
    let envelope = json!({
        "body": STANDARD.encode(request.to_string()),
        "content-encoding": "utf-8",
        "content-type": "application/json",
        "headers": {"clock": 1, "expires": 0},
        "properties": {
            "delivery_mode": 1,
            "delivery_info": {"exchange": "celery.pidbox", "routing_key": ""},
            "priority": 0,
            "body_encoding": "base64",
            "delivery_tag": uuid::Uuid::new_v4().to_string(),
        },
    });
    let mut connection = client.get_multiplexed_async_connection().await?;
    redis::cmd("PUBLISH")
        .arg(crate::keys::prefixed(&format!("/{db}.celery.pidbox")))
        .arg(envelope.to_string())
        .query_async::<i64>(&mut connection)
        .await?;
    Ok(())
}

/// Reads the Celery result for `task_id`; `None` means no row, which Celery reports as `PENDING`.
pub async fn poll(pool: &sqlx::PgPool, task_id: &str) -> Result<Option<CeleryStatus>, sqlx::Error> {
    let status: Option<Option<String>> =
        sqlx::query_scalar("select status from celery_taskmeta where task_id = $1")
            .bind(task_id)
            .fetch_optional(pool)
            .await?;
    Ok(status
        .flatten()
        .map(|status| CeleryStatus::from(status.as_str())))
}

/// One terminal result row, as the scheduler needs it. `result` is never read: Rust does not
/// unpickle Python objects, so the message uses the traceback column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalStatus {
    pub task_id: String,
    pub status: String,
    pub traceback: Option<String>,
}

/// Batch form of [`poll`]: one query for every live Celery task id, terminal states only
/// (`READY_STATES`). The `task_id` unique index serves the array.
pub async fn poll_many(
    pool: &sqlx::PgPool,
    task_ids: &[String],
) -> Result<Vec<TerminalStatus>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select task_id, status, traceback
          from celery_taskmeta
         where task_id = any($1) and status in ('SUCCESS', 'FAILURE', 'REVOKED')
         order by task_id
        "#,
    )
    .bind(task_ids)
    .fetch_all(pool)
    .await?;
    use sqlx::Row as _;
    Ok(rows
        .into_iter()
        .map(|row| TerminalStatus {
            task_id: row.get("task_id"),
            status: row.get("status"),
            traceback: row.get("traceback"),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use jsonwebtoken::{DecodingKey, Validation, decode, decode_header};

    const FIXTURE: &str = include_str!("../../../harness/executor/reference-frame.json");
    const SECRET: &str = "airflow_jwt_secret";
    const TASK_ID: &str = "0769a300-858b-4564-ad42-80f392e9152f";

    fn fixture() -> Value {
        serde_json::from_str(FIXTURE).unwrap()
    }

    fn fixture_workload() -> Workload {
        let fixture = fixture();
        serde_json::from_str(fixture["message"][0][0].as_str().unwrap()).unwrap()
    }

    /// Replaces the per-run values listed in `harness/executor/README.md`; the token covers
    /// `jti`/`iat`/`nbf`/`exp` and the signature, which cannot be reproduced byte for byte.
    fn normalize(mut frame: Value) -> Value {
        let body = STANDARD.decode(frame["body"].as_str().unwrap()).unwrap();
        let text = String::from_utf8(body).unwrap();
        let decoded: Value = serde_json::from_str(&text).unwrap();
        let workload: Value = serde_json::from_str(decoded[0][0].as_str().unwrap()).unwrap();
        let token = workload["token"].as_str().unwrap().to_string();

        frame["body"] = Value::String(STANDARD.encode(text.replace(&token, "<TOKEN>").as_bytes()));
        for key in ["id", "root_id"] {
            frame["headers"][key] = Value::from(format!("<{key}>"));
        }
        frame["headers"]["origin"] = Value::from("<origin>");
        frame["headers"]["argsrepr"] = Value::from(
            frame["headers"]["argsrepr"]
                .as_str()
                .unwrap()
                .replace(&token, "<TOKEN>"),
        );
        frame["properties"]["correlation_id"] = Value::from("<correlation_id>");
        frame["properties"]["reply_to"] = Value::from("<reply_to>");
        frame["properties"]["delivery_tag"] = Value::from("<delivery_tag>");
        frame
    }

    #[test]
    fn frame_routes_by_the_task_queue() {
        let mut workload = fixture_workload();
        workload.ti.queue = "queue_b".to_string();
        let routed = frame(&workload, "task-id");
        assert_eq!(
            routed["properties"]["delivery_info"]["routing_key"],
            "queue_b"
        );
    }

    #[test]
    fn frame_matches_the_captured_envelope() {
        let expected = normalize(fixture()["outer"].clone());
        let mut workload = fixture_workload();
        workload.token = mint(
            &workload.ti,
            600,
            SECRET,
            Some("airflow"),
            WORKLOAD_AUDIENCE,
            1_795_178_094,
        )
        .unwrap();

        let actual = frame(&workload, TASK_ID);
        assert_eq!(actual["headers"]["id"], TASK_ID);
        assert_eq!(actual["headers"]["root_id"], TASK_ID);
        assert_eq!(actual["properties"]["correlation_id"], TASK_ID);
        assert_eq!(
            actual["properties"]["delivery_info"]["routing_key"],
            "default"
        );

        let actual = normalize(actual);
        assert_eq!(actual, expected);
        // serde_json keeps insertion order with `preserve_order`, so the string form also
        // proves the field order of every object.
        assert_eq!(actual.to_string(), expected.to_string());
    }

    #[test]
    fn token_carries_the_workload_claims_and_header() {
        let workload = fixture_workload();
        let now = Utc::now().timestamp();
        let token = mint(
            &workload.ti,
            600,
            SECRET,
            Some("airflow"),
            WORKLOAD_AUDIENCE,
            now,
        )
        .unwrap();

        let header = decode_header(&token).unwrap();
        assert_eq!(header.alg, Algorithm::HS512);
        assert_eq!(header.kid.as_deref(), Some("not-used"));
        assert_eq!(header.typ.as_deref(), Some("JWT"));

        let mut validation = Validation::new(Algorithm::HS512);
        validation.set_audience(&[WORKLOAD_AUDIENCE]);
        validation.set_required_spec_claims(&["exp", "iat"]);
        let key = DecodingKey::from_secret(SECRET.as_bytes()).unwrap();
        let claims = decode::<Value>(&token, &key, &validation).unwrap().claims;
        assert_eq!(claims["sub"].as_str(), Some(workload.ti.id.as_str()));
        assert_eq!(claims["scope"].as_str(), Some("workload"));
        assert_eq!(claims["iss"].as_str(), Some("airflow"));
        assert_eq!(claims["aud"].as_str(), Some(WORKLOAD_AUDIENCE));
        assert_eq!(claims["iat"].as_i64(), Some(now));
        assert_eq!(claims["nbf"].as_i64(), Some(now));
        assert_eq!(claims["exp"].as_i64(), Some(now + 600));
        assert_eq!(claims["jti"].as_str().unwrap().len(), 32);

        let payload = token.split('.').nth(1).unwrap();
        let payload: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
        let keys: Vec<&str> = payload
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["sub", "scope", "jti", "iss", "aud", "nbf", "exp", "iat"]
        );
    }

    /// The config template's placeholders are not secrets: signing with them would publish a
    /// token every deployment can forge (`{JWT_SECRET_KEY}` is the shipped default).
    #[test]
    fn a_placeholder_jwt_secret_is_missing() {
        for placeholder in ["{JWT_SECRET_KEY}", "{SECRET_KEY}", " ", ""] {
            assert_eq!(configured_secret(Some(placeholder.to_string())), None);
        }
        assert_eq!(configured_secret(None), None);
        assert_eq!(
            configured_secret(Some(" airflow-real-secret ".to_string())),
            Some("airflow-real-secret".to_string())
        );
    }

    #[test]
    fn body_is_a_celery_v2_three_tuple() {
        let workload = fixture_workload();
        let frame = frame(&workload, TASK_ID);
        let body = STANDARD.decode(frame["body"].as_str().unwrap()).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();

        let tuple = body.as_array().unwrap();
        assert_eq!(tuple.len(), 3);
        assert_eq!(tuple[1], serde_json::json!({}));
        assert_eq!(
            tuple[2],
            serde_json::json!({"callbacks": null, "errbacks": null, "chain": null, "chord": null})
        );
        let args = tuple[0].as_array().unwrap();
        assert_eq!(args.len(), 1);
        let payload: Value = serde_json::from_str(args[0].as_str().unwrap()).unwrap();
        assert_eq!(payload["type"], "ExecuteTask");
        assert_eq!(payload["ti"]["dag_id"], "canary");
    }

    #[test]
    fn status_mapping_matches_the_celery_executor() {
        let cases = [
            ("SUCCESS", CeleryStatus::Success),
            ("FAILURE", CeleryStatus::Failure),
            ("REVOKED", CeleryStatus::Revoked),
            ("STARTED", CeleryStatus::Started),
            ("PENDING", CeleryStatus::Pending),
            ("RETRY", CeleryStatus::Retry),
            ("WAT", CeleryStatus::Unknown),
        ];
        for (raw, expected) in cases {
            assert_eq!(CeleryStatus::from(raw), expected, "{raw}");
        }
    }
}
