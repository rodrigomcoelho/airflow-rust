//! Bearer token verification for `/api/v2`.
//!
//! Sources: `api_fastapi/auth/tokens.py:270-300` (`JWTValidator`: required claims `exp`, `iat`,
//! `nbf`, issuer from `[api_auth] jwt_issuer`, audience from `[api_auth] jwt_audience`),
//! `api_fastapi/auth/managers/base_auth_manager.py:982-1006` (audience default
//! `apache-airflow`), and the FAB signer, which uses HS512 with `[api_auth] jwt_secret`.
//!
//! Only the secret (symmetric) path is ported. The stack does not configure
//! `jwt_private_key_path`, and no recorded case reaches the asymmetric path.

use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde::{Deserialize, Serialize};

pub const DEFAULT_AUDIENCE: &str = "apache-airflow";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Claims {
    pub sub: Option<String>,
    pub exp: i64,
    pub iat: i64,
    pub nbf: Option<i64>,
    pub iss: Option<String>,
    #[serde(default)]
    pub aud: Option<serde_json::Value>,
    #[serde(default)]
    pub jti: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// `SimpleAuthManager` tokens carry the user's role and teams; FAB ones do not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teams: Option<Vec<String>>,
    /// `FabAuthManager.serialize_user` (FAB 3.12); missing counts as generation 0.
    #[serde(
        default,
        deserialize_with = "token_generation_claim",
        skip_serializing_if = "Option::is_none"
    )]
    pub token_generation: Option<i64>,
}

/// FAB's `_get_token_generation`: only a JSON integer is valid; missing is handled by `default`.
fn token_generation_claim<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match serde_json::Value::deserialize(deserializer)? {
        serde_json::Value::Number(number) => number
            .as_i64()
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("invalid token_generation")),
        _ => Err(serde::de::Error::custom("invalid token_generation")),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum AuthError {
    MissingSecret,
    Expired,
    Invalid(String),
}

impl AuthError {
    pub fn message(&self) -> String {
        match self {
            AuthError::MissingSecret => "JWT secret is not configured".to_string(),
            AuthError::Expired => "token expired".to_string(),
            AuthError::Invalid(err) => err.clone(),
        }
    }

    /// The status and `detail` of `resolve_user_from_token` (`core_api/security.py:124-133`).
    pub fn rejection(&self) -> (u16, &'static str) {
        match self {
            AuthError::MissingSecret => (401, "Not authenticated"),
            AuthError::Expired => (401, "Token Expired"),
            AuthError::Invalid(_) => (403, "Invalid JWT token"),
        }
    }
}

/// The credential of an `Authorization: Bearer` header; the scheme ignores case and an empty
/// credential counts as none, like FastAPI's `HTTPBearer`.
pub fn bearer(header: &str) -> Option<&str> {
    let (scheme, credential) = header.split_once(' ')?;
    let credential = credential.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !credential.is_empty()).then_some(credential)
}

/// PyJWT's `nbf`/`iat` check (`auth/tokens.py:342`): a `nbf` (when present) or `iat` up to
/// `leeway` seconds in the future is accepted, which absorbs the scheduler-to-server clock skew.
fn validate_clock(claims: &Claims, now: i64, leeway: i64) -> Result<(), AuthError> {
    let allowed = now + leeway;
    if let Some(nbf) = claims.nbf
        && nbf > allowed
    {
        return Err(AuthError::Invalid("token is not valid yet".into()));
    }
    if claims.iat > allowed {
        return Err(AuthError::Invalid("token is not valid yet".into()));
    }
    Ok(())
}

/// Compares secrets without stopping at the first different byte.
pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

fn audience_matches(claim: &Option<serde_json::Value>, expected: &str) -> bool {
    match claim {
        Some(serde_json::Value::String(value)) => value == expected,
        Some(serde_json::Value::Array(values)) => {
            values.iter().any(|value| value.as_str() == Some(expected))
        }
        _ => false,
    }
}

pub const EXECUTION_AUDIENCE: &str = "urn:airflow.apache.org:task";

#[derive(Serialize)]
struct LoginClaims<'a> {
    sub: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    token_generation: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    teams: Option<&'a [String]>,
    jti: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    iss: Option<String>,
    aud: &'a str,
    nbf: i64,
    exp: i64,
    iat: i64,
}

fn configured_audience(default: &str) -> String {
    audiences("api_auth", default)
        .into_iter()
        .next()
        .unwrap_or_else(|| default.to_string())
}

/// A comma-separated audience setting as the list `conf.get_mandatory_list_value` returns
/// (`execution_api/app.py:78-93`): the validator accepts any of them, the generator mints the
/// first.
pub fn audiences(section: &str, default: &str) -> Vec<String> {
    let configured = airflow_config::get(section, "jwt_audience").filter(|value| !value.is_empty());
    let list: Vec<String> = configured
        .as_deref()
        .unwrap_or(default)
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    if list.is_empty() {
        vec![default.to_string()]
    } else {
        list
    }
}

/// `FabAuthManager.generate_jwt` (`base_auth_manager.py:189-200`): HS512 with
/// `[api_auth] jwt_secret`, `aud = apache-airflow`, a 32-hex `jti` and
/// `[api_auth] jwt_expiration_time` (24h by default).
pub fn login_token(sub: &str, token_generation: i64, now: i64) -> Result<String, AuthError> {
    let ttl = airflow_config::get("api_auth", "jwt_expiration_time")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(86_400);
    login_token_with_ttl(sub, token_generation, now, ttl)
}

/// `/ui/auth/token` picks the CLI TTL for `token_type=cli` (`routes/public/auth.py:80-95`).
pub fn login_token_with_ttl(
    sub: &str,
    token_generation: i64,
    now: i64,
    ttl: i64,
) -> Result<String, AuthError> {
    mint(sub, None, Some(token_generation), now, ttl)
}

pub(crate) fn mint(
    sub: &str,
    simple: Option<(&str, &[String])>,
    token_generation: Option<i64>,
    now: i64,
    ttl: i64,
) -> Result<String, AuthError> {
    let secret =
        airflow_config::secret("api_auth", "jwt_secret").ok_or(AuthError::MissingSecret)?;
    let audience = configured_audience(DEFAULT_AUDIENCE);
    let mut header = jsonwebtoken::Header::new(Algorithm::HS512);
    header.kid = Some("not-used".to_string());
    let claims = LoginClaims {
        sub,
        role: simple.map(|(role, _)| role),
        teams: simple.map(|(_, teams)| teams),
        token_generation,
        jti: uuid::Uuid::new_v4().simple().to_string(),
        iss: airflow_config::get("api_auth", "jwt_issuer").filter(|value| !value.is_empty()),
        aud: &audience,
        nbf: now,
        exp: now + ttl,
        iat: now,
    };
    let key = jsonwebtoken::EncodingKey::from_secret(secret.as_bytes())
        .map_err(|err| AuthError::Invalid(err.to_string()))?;
    jsonwebtoken::encode(&header, &claims, &key).map_err(|err| AuthError::Invalid(err.to_string()))
}

/// Verifies signature, required claims, expiry and audience; `iss` only when configured. `nbf` is
/// required, like `JWTValidator.required_claims` for the REST surface (`auth/tokens.py:277`).
///
/// A token without `sub` names no user: `deserialize_user` refuses it as invalid.
pub fn verify(token: &str) -> Result<Claims, AuthError> {
    let claims = verify_with(token, "api_auth", DEFAULT_AUDIENCE, true)?;
    if claims.sub.as_deref().unwrap_or_default().is_empty() {
        return Err(AuthError::Invalid("missing sub".into()));
    }
    Ok(claims)
}

/// The Execution API surface uses `[execution_api] jwt_audience`, not the REST one
/// (`execution_api/app.py:73`), and requires only `aud`/`exp`/`iat`.
pub fn verify_execution(token: &str) -> Result<Claims, AuthError> {
    verify_with(token, "execution_api", EXECUTION_AUDIENCE, false)
}

/// 3.4.1 can validate with `[api_auth] jwt_private_key_path` or `trusted_jwks_url`
/// (`auth/tokens.py:599-620`); this port only has the HS512 secret path. Say so at start instead
/// of failing every request as an invalid token.
pub fn warn_unsupported_key_config() {
    for key in ["jwt_private_key_path", "trusted_jwks_url"] {
        if airflow_config::get("api_auth", key).is_some_and(|value| !value.trim().is_empty()) {
            eprintln!(
                "airflow-auth: [api_auth] {key} is not supported by this build; \
                 execution tokens are validated with jwt_secret only"
            );
        }
    }
}

fn verify_with(
    token: &str,
    section: &str,
    default_audience: &str,
    require_nbf: bool,
) -> Result<Claims, AuthError> {
    let secret =
        airflow_config::secret("api_auth", "jwt_secret").ok_or(AuthError::MissingSecret)?;
    let audience = audiences(section, default_audience);

    // `[api_auth] jwt_leeway` (template default 10 s): PyJWT applies it to `exp`, `iat` and `nbf`
    // (`auth/tokens.py:288,342`), which is what lets the scheduler in a container mint a workload
    // token for a server whose clock is a second behind.
    let leeway = airflow_config::get("api_auth", "jwt_leeway")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(10);
    let issuer = airflow_config::get("api_auth", "jwt_issuer").filter(|v| !v.is_empty());
    let mut required = vec!["exp", "iat"];
    if require_nbf {
        required.push("nbf");
    }
    if issuer.is_some() {
        required.push("iss");
    }
    let mut validation = Validation::new(Algorithm::HS512);
    validation.set_required_spec_claims(&required);
    let expected: Vec<&str> = audience.iter().map(String::as_str).collect();
    validation.set_audience(&expected);
    validation.validate_exp = true;
    validation.leeway = leeway;
    if let Some(issuer) = issuer {
        validation.set_issuer(&[issuer]);
    }

    let key = DecodingKey::from_secret(secret.as_bytes())
        .map_err(|err| AuthError::Invalid(err.to_string()))?;
    let claims = decode::<Claims>(token, &key, &validation)
        .map_err(|err| match err.kind() {
            jsonwebtoken::errors::ErrorKind::ExpiredSignature => AuthError::Expired,
            _ => AuthError::Invalid(err.to_string()),
        })?
        .claims;

    validate_clock(
        &claims,
        jsonwebtoken::get_current_timestamp() as i64,
        leeway as i64,
    )?;
    if !audience
        .iter()
        .any(|expected| audience_matches(&claims.aud, expected))
    {
        return Err(AuthError::Invalid("invalid audience".into()));
    }

    Ok(claims)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The tests that configure the JWT through the environment must not interleave.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Holds the environment lock and restores every named variable on drop, so a test never
    /// leaks its configuration into another one (also when an assertion fails).
    struct EnvGuard {
        saved: Vec<(&'static str, Option<std::ffi::OsString>)>,
        // Declared last so the variables are restored while the lock is still held.
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    impl EnvGuard {
        fn new(names: &[&'static str]) -> Self {
            let lock = ENV_LOCK.lock().expect("env lock");
            let saved = names
                .iter()
                .map(|name| (*name, std::env::var_os(name)))
                .collect();
            Self { saved, _lock: lock }
        }

        fn set(&self, name: &str, value: &str) {
            // The tests hold ENV_LOCK, and the process has no other threads reading these.
            unsafe {
                std::env::set_var(name, value);
            }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (name, value) in &self.saved {
                unsafe {
                    match value {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
        }
    }

    fn claims(iat: i64, nbf: Option<i64>) -> Claims {
        Claims {
            sub: None,
            exp: 0,
            iat,
            nbf,
            iss: None,
            aud: None,
            jti: None,
            scope: None,
            token_generation: None,
            role: None,
            teams: None,
        }
    }

    #[test]
    fn leeway_covers_clock_skew() {
        let now = 1_000_000;
        assert!(validate_clock(&claims(now, Some(now + 5)), now, 10).is_ok());
        assert!(validate_clock(&claims(now, Some(now + 30)), now, 10).is_err());
        assert!(validate_clock(&claims(now + 5, None), now, 10).is_ok());
        assert!(validate_clock(&claims(now + 30, None), now, 10).is_err());
    }

    #[test]
    fn bearer_follows_the_http_scheme_rules() {
        assert_eq!(bearer("Bearer abc"), Some("abc"));
        assert_eq!(bearer("bearer  abc "), Some("abc"));
        for header in ["Bearer ", "Bearer", "Basic abc", "abc", ""] {
            assert_eq!(bearer(header), None, "{header:?}");
        }
    }

    #[test]
    fn a_placeholder_secret_is_missing() {
        let guard = EnvGuard::new(&["AIRFLOW__API_AUTH__JWT_SECRET"]);
        guard.set("AIRFLOW__API_AUTH__JWT_SECRET", "{JWT_SECRET_KEY}");
        assert_eq!(
            verify("not.a.token"),
            Err(AuthError::MissingSecret),
            "the config template's placeholder is not a secret"
        );
        assert_eq!(
            login_token_with_ttl("1", 0, 0, 600),
            Err(AuthError::MissingSecret)
        );
    }

    #[test]
    fn execution_accepts_every_configured_audience() {
        let guard = EnvGuard::new(&[
            "AIRFLOW__API_AUTH__JWT_SECRET",
            "AIRFLOW__EXECUTION_API__JWT_AUDIENCE",
        ]);
        guard.set("AIRFLOW__API_AUTH__JWT_SECRET", "unit-test-jwt-secret");
        guard.set(
            "AIRFLOW__EXECUTION_API__JWT_AUDIENCE",
            "first-audience, second-audience",
        );
        assert_eq!(
            audiences("execution_api", "default"),
            ["first-audience", "second-audience"]
        );
        let now = jsonwebtoken::get_current_timestamp() as i64;
        let header = jsonwebtoken::Header::new(Algorithm::HS512);
        let encode = |aud: &str| {
            jsonwebtoken::encode(
                &header,
                &serde_json::json!({
                    "sub": "1",
                    "exp": now + 600,
                    "iat": now,
                    "aud": aud,
                }),
                &jsonwebtoken::EncodingKey::from_secret(b"unit-test-jwt-secret").expect("key"),
            )
            .expect("encodes")
        };
        assert!(verify_execution(&encode("first-audience")).is_ok());
        assert!(verify_execution(&encode("second-audience")).is_ok());
        assert!(verify_execution(&encode("third-audience")).is_err());
    }

    #[test]
    fn rest_requires_nbf_and_mints_the_configured_audience() {
        // The environment is the only configuration input available to this crate's tests; the
        // other tests here do not read these options.
        let guard = EnvGuard::new(&[
            "AIRFLOW__API_AUTH__JWT_SECRET",
            "AIRFLOW__API_AUTH__JWT_AUDIENCE",
            "AIRFLOW__API_AUTH__JWT_ISSUER",
        ]);
        guard.set("AIRFLOW__API_AUTH__JWT_SECRET", "unit-test-jwt-secret");
        guard.set("AIRFLOW__API_AUTH__JWT_AUDIENCE", "unit-test-audience");
        guard.set("AIRFLOW__API_AUTH__JWT_ISSUER", "unit-test-issuer");
        let now = jsonwebtoken::get_current_timestamp() as i64;
        let minted = login_token_with_ttl("1", 0, now, 600).expect("mints");
        let decoded = jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(&minted)
            .expect("decodes")
            .claims;
        assert_eq!(decoded["aud"], "unit-test-audience");
        assert_eq!(decoded["token_generation"], 0);
        assert!(verify(&minted).is_ok());
        assert!(decoded.get("role").is_none() && decoded.get("teams").is_none());
        assert_eq!(
            crate::simple::User::from_claims(&verify(&minted).expect("verifies")),
            None,
            "a FAB token is not a Simple user"
        );

        for teams in [vec![], vec!["team_a".to_string()]] {
            let user = crate::simple::User {
                username: "viewer_a".into(),
                role: "viewer".into(),
                teams,
            };
            let claims = verify(&user.token(now, 600).expect("mints")).expect("verifies");
            assert_eq!(claims.teams.as_ref(), Some(&user.teams));
            assert_eq!(crate::simple::User::from_claims(&claims), Some(user));
        }

        let header = jsonwebtoken::Header::new(Algorithm::HS512);
        let encode = |claims: &serde_json::Value| {
            jsonwebtoken::encode(
                &header,
                claims,
                &jsonwebtoken::EncodingKey::from_secret(b"unit-test-jwt-secret").expect("key"),
            )
            .expect("encodes")
        };
        let without_nbf = serde_json::json!({
            "sub": "1",
            "exp": now + 600,
            "iat": now,
            "iss": "unit-test-issuer",
            "aud": "unit-test-audience",
        });
        assert!(
            verify(&encode(&without_nbf)).is_err(),
            "the REST surface requires nbf"
        );

        let without_sub = serde_json::json!({
            "exp": now + 600,
            "iat": now,
            "nbf": now,
            "iss": "unit-test-issuer",
            "aud": "unit-test-audience",
        });
        assert!(matches!(
            verify(&encode(&without_sub)),
            Err(AuthError::Invalid(_))
        ));

        let generated = serde_json::json!({
            "sub": "1",
            "exp": now + 600,
            "iat": now,
            "nbf": now,
            "iss": "unit-test-issuer",
            "aud": "unit-test-audience",
            "token_generation": 2,
        });
        assert_eq!(
            verify(&encode(&generated))
                .expect("verifies")
                .token_generation,
            Some(2)
        );
        let bad_generation = serde_json::json!({
            "sub": "1",
            "exp": now + 600,
            "iat": now,
            "nbf": now,
            "iss": "unit-test-issuer",
            "aud": "unit-test-audience",
            "token_generation": "2",
        });
        assert!(verify(&encode(&bad_generation)).is_err());

        let without_iss = serde_json::json!({
            "sub": "1",
            "exp": now + 600,
            "iat": now,
            "nbf": now,
            "aud": "unit-test-audience",
        });
        assert!(
            verify(&encode(&without_iss)).is_err(),
            "a configured issuer must be present"
        );

        let expired = login_token_with_ttl("1", 0, now - 1200, 600).expect("mints");
        assert_eq!(verify(&expired), Err(AuthError::Expired));
        assert_eq!(
            verify("not.a.token").expect_err("refused").rejection(),
            (403, "Invalid JWT token")
        );

        let execution = serde_json::json!({
            "sub": "1",
            "exp": now + 600,
            "iat": now,
            "iss": "unit-test-issuer",
            "aud": EXECUTION_AUDIENCE,
        });
        assert!(
            verify_execution(&encode(&execution)).is_ok(),
            "the execution surface does not require nbf"
        );
    }

    #[test]
    fn audience_accepts_string_and_list() {
        assert!(audience_matches(
            &Some(serde_json::Value::String("apache-airflow".into())),
            "apache-airflow"
        ));
        assert!(audience_matches(
            &Some(serde_json::json!(["other", "apache-airflow"])),
            "apache-airflow"
        ));
        assert!(!audience_matches(
            &Some(serde_json::Value::String("other".into())),
            "apache-airflow"
        ));
        assert!(!audience_matches(&None, "apache-airflow"));
    }
}
