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
    pub scope: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AuthError {
    MissingSecret,
    Invalid(String),
}

impl AuthError {
    pub fn message(&self) -> String {
        match self {
            AuthError::MissingSecret => "JWT secret is not configured".to_string(),
            AuthError::Invalid(err) => err.clone(),
        }
    }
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
    jti: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    iss: Option<String>,
    aud: &'static str,
    nbf: i64,
    exp: i64,
    iat: i64,
}

/// `FabAuthManager.generate_jwt` (`base_auth_manager.py:189-200`): HS512 with
/// `[api_auth] jwt_secret`, `aud = apache-airflow`, a 32-hex `jti` and
/// `[api_auth] jwt_expiration_time` (24h by default).
pub fn login_token(sub: &str, now: i64) -> Result<String, AuthError> {
    let ttl = airflow_config::get("api_auth", "jwt_expiration_time")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(86_400);
    login_token_with_ttl(sub, now, ttl)
}

/// `/ui/auth/token` picks the CLI TTL for `token_type=cli` (`routes/public/auth.py:80-95`).
pub fn login_token_with_ttl(sub: &str, now: i64, ttl: i64) -> Result<String, AuthError> {
    let secret = airflow_config::get("api_auth", "jwt_secret")
        .filter(|value| !value.is_empty())
        .ok_or(AuthError::MissingSecret)?;
    let mut header = jsonwebtoken::Header::new(Algorithm::HS512);
    header.kid = Some("not-used".to_string());
    let claims = LoginClaims {
        sub,
        jti: uuid::Uuid::new_v4().simple().to_string(),
        iss: airflow_config::get("api_auth", "jwt_issuer"),
        aud: DEFAULT_AUDIENCE,
        nbf: now,
        exp: now + ttl,
        iat: now,
    };
    jsonwebtoken::encode(
        &header,
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
    )
    .map_err(|err| AuthError::Invalid(err.to_string()))
}

/// Verifies signature, required claims, expiry and audience; `iss` only when configured.
pub fn verify(token: &str) -> Result<Claims, AuthError> {
    verify_with(token, "api_auth", DEFAULT_AUDIENCE)
}

/// The Execution API surface uses `[execution_api] jwt_audience`, not the REST one
/// (`execution_api/app.py:73`).
pub fn verify_execution(token: &str) -> Result<Claims, AuthError> {
    verify_with(token, "execution_api", EXECUTION_AUDIENCE)
}

fn verify_with(token: &str, section: &str, default_audience: &str) -> Result<Claims, AuthError> {
    let secret = airflow_config::get("api_auth", "jwt_secret")
        .filter(|value| !value.is_empty())
        .ok_or(AuthError::MissingSecret)?;
    let audience = airflow_config::get(section, "jwt_audience")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default_audience.into());

    // `[api_auth] jwt_leeway` (template default 10 s): PyJWT applies it to `exp`, `iat` and `nbf`
    // (`auth/tokens.py:288,342`), which is what lets the scheduler in a container mint a workload
    // token for a server whose clock is a second behind.
    let leeway = airflow_config::get("api_auth", "jwt_leeway")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(10);
    let mut validation = Validation::new(Algorithm::HS512);
    validation.set_required_spec_claims(&["exp", "iat"]);
    validation.set_audience(&[audience.as_str()]);
    validation.validate_exp = true;
    validation.leeway = leeway;
    if let Some(issuer) = airflow_config::get("api_auth", "jwt_issuer").filter(|v| !v.is_empty()) {
        validation.set_issuer(&[issuer]);
    }

    let claims = decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .map_err(|err| AuthError::Invalid(err.to_string()))?
    .claims;

    validate_clock(
        &claims,
        jsonwebtoken::get_current_timestamp() as i64,
        leeway as i64,
    )?;
    if !audience_matches(&claims.aud, &audience) {
        return Err(AuthError::Invalid("invalid audience".into()));
    }

    Ok(claims)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claims(iat: i64, nbf: Option<i64>) -> Claims {
        Claims {
            sub: None,
            exp: 0,
            iat,
            nbf,
            iss: None,
            aud: None,
            scope: None,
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
