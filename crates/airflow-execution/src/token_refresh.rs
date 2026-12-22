//! `JWTReissueMiddleware` (`execution_api/app.py:138-168`): an execution token that is close to
//! expiry is re-minted on the way out and returned as `Refreshed-API-Token`.
//!
//! The reference reads the token that `require_auth` already validated into the request scope.
//! This router authenticates per handler, so the middleware verifies the bearer token itself
//! before reissuing: an invalid, expired or revoked token is never renewed. Workload and callback
//! tokens are long-lived on purpose (they wait in the queue) and are left alone.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Request, State};
use axum::http::header;
use axum::middleware::Next;
use axum::response::Response;
use base64::Engine;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::{Map, Value, json};

use crate::port::Refresh;
use crate::router::App;

pub(crate) const REFRESH_HEADER: &str = "Refreshed-API-Token";

pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default()
}

/// The response layer over the whole execution router. Minting is best effort: any failure
/// leaves the response untouched (the middleware logs and continues in the reference too).
pub(crate) async fn reissue(
    State(app): State<std::sync::Arc<App>>,
    request: Request,
    next: Next,
) -> Response {
    let now = now();
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_string);
    // Verify on arrival, like JWTBearer: a token that is expired or invalid at the request is
    // never renewed, while one that expires while the handler runs still is. The reference
    // reissues from the claims JWTBearer cached, without validating a second time.
    let token = token.filter(|token| airflow_auth::verify_execution(token).is_ok());
    let mut response = next.run(request).await;
    let (Some(refresh), Some(token)) = (app.refresh.as_ref(), token) else {
        return response;
    };
    if let Some(renewed) = renew(&token, refresh, app.pool, now).await
        && let Ok(value) = renewed.parse()
    {
        response.headers_mut().insert(REFRESH_HEADER, value);
    }
    response
}

async fn renew(token: &str, refresh: &Refresh, pool: &sqlx::PgPool, now: i64) -> Option<String> {
    let claims = payload_claims(token)?;
    if !renewable_scope(&claims) || !should_reissue(&claims, now) {
        return None;
    }
    // A revoked token is dead even while its `exp` is still ahead.
    if let Some(jti) = claims.get("jti").and_then(Value::as_str) {
        let revoked: bool =
            sqlx::query_scalar("select exists(select 1 from revoked_token where jti = $1)")
                .bind(jti)
                .fetch_one(pool)
                .await
                .ok()?;
        if revoked {
            return None;
        }
    }
    reissue_token(&claims, refresh, now).ok()
}

/// The signed payload as raw JSON, so claims this crate does not model (`sub`, `scope`, custom
/// ones added by an auth manager) survive the reissue.
fn payload_claims(token: &str) -> Option<Map<String, Value>> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    match serde_json::from_slice(&bytes).ok()? {
        Value::Object(claims) => Some(claims),
        _ => None,
    }
}

/// `JWTReissueMiddleware` skips the long-lived workload and callback tokens
/// (`execution_api/app.py:146-148`); a token without a scope is an execution token, and an
/// unknown scope never reaches the middleware in the reference (`TIClaims` rejects it first).
pub(crate) fn renewable_scope(claims: &Map<String, Value>) -> bool {
    matches!(
        claims.get("scope").and_then(Value::as_str),
        None | Some("execution")
    )
}

/// `valid_left <= max(int(lifetime * 0.20), 30)` at the moment the request arrived. A negative
/// `valid_left` (a token inside the validator's leeway, or one that expired while the handler
/// ran) is renewed too: the guard against renewing an invalid token is the verification on
/// arrival, which the reference's `JWTBearer` already did before the middleware reads its claims.
pub(crate) fn should_reissue(claims: &Map<String, Value>, now: i64) -> bool {
    let (Some(exp), Some(iat)) = (number(claims.get("exp")), number(claims.get("iat"))) else {
        return false;
    };
    let refresh_when_less_than = (((exp - iat) as f64) * 0.20) as i64;
    exp - now <= refresh_when_less_than.max(30)
}

fn number(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(number) => number
            .as_i64()
            .or_else(|| number.as_f64().map(|f| f as i64)),
        _ => None,
    }
}

/// `JWTGenerator.generate(extras=claims)` (`auth/tokens.py:695-725`): the original claims are the
/// extras, so `extras | new_claims` keeps them all while `iat`/`exp`/`nbf`/`jti` are regenerated.
/// `iss`/`aud` come from the generator's own configuration, and a falsy `iss` is omitted.
pub(crate) fn reissue_token(
    claims: &Map<String, Value>,
    refresh: &Refresh,
    now: i64,
) -> Result<String, String> {
    let mut claims = claims.clone();
    claims.insert(
        "jti".to_string(),
        json!(uuid::Uuid::new_v4().simple().to_string()),
    );
    match refresh.issuer.as_deref() {
        Some(issuer) => {
            claims.insert("iss".to_string(), json!(issuer));
        }
        None => {
            claims.remove("iss");
        }
    }
    claims.insert("aud".to_string(), json!(refresh.audience));
    claims.insert("nbf".to_string(), json!(now));
    claims.insert("iat".to_string(), json!(now));
    claims.insert("exp".to_string(), json!(now + refresh.ttl_secs));
    let mut header = Header::new(Algorithm::HS512);
    header.kid = Some("not-used".to_string());
    let key = EncodingKey::from_secret(refresh.secret.as_bytes()).map_err(|err| err.to_string())?;
    encode(&header, &claims, &key).map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claims(pairs: &[(&str, Value)]) -> Map<String, Value> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect()
    }

    fn refresh() -> Refresh {
        Refresh {
            secret: "test-secret".to_string(),
            issuer: Some("airflow".to_string()),
            audience: airflow_auth::EXECUTION_AUDIENCE.to_string(),
            ttl_secs: 600,
        }
    }

    #[test]
    fn the_renewal_limit_is_twenty_percent_or_thirty_seconds() {
        let now = 10_000;
        let at = |lifetime: i64, valid_left: i64| {
            claims(&[
                ("iat", json!(now - (lifetime - valid_left))),
                ("exp", json!(now + valid_left)),
            ])
        };
        assert!(!should_reissue(&at(600, 121), now));
        assert!(should_reissue(&at(600, 120), now));
        assert!(should_reissue(&at(600, 5), now));
        // A lifetime under 150 s: 20 % is below the 30 s floor.
        assert!(!should_reissue(&at(40, 31), now));
        assert!(should_reissue(&at(40, 30), now));
        // The caller verified the token on arrival; a token that expires during the request
        // (or is inside the validator's leeway) is still renewed, as in the reference.
        assert!(should_reissue(&at(600, 0), now));
        assert!(should_reissue(&at(600, -5), now));
        // Missing claims cannot be measured.
        assert!(!should_reissue(&claims(&[("exp", json!(now + 5))]), now));
    }

    #[test]
    fn only_execution_tokens_are_renewed() {
        assert!(renewable_scope(&claims(&[])));
        assert!(renewable_scope(&claims(&[("scope", json!("execution"))])));
        assert!(!renewable_scope(&claims(&[("scope", json!("workload"))])));
        assert!(!renewable_scope(&claims(&[("scope", json!("callback"))])));
        assert!(!renewable_scope(&claims(&[("scope", json!("other"))])));
    }

    #[test]
    fn reissue_keeps_the_extra_claims_and_regenerates_the_standard_ones() {
        let original = claims(&[
            ("sub", json!("0199c1f0-0000-7000-8000-000000000001")),
            ("scope", json!("execution")),
            ("custom", json!({"kept": true})),
            ("iat", json!(100)),
            ("nbf", json!(100)),
            ("exp", json!(700)),
            ("jti", json!("old")),
            ("iss", json!("old-issuer")),
            ("aud", json!("old-audience")),
        ]);
        let token = reissue_token(&original, &refresh(), 1_000).expect("mint");
        let decoded = jsonwebtoken::decode::<Map<String, Value>>(
            &token,
            &jsonwebtoken::DecodingKey::from_secret(b"test-secret").expect("key"),
            &{
                let mut validation = jsonwebtoken::Validation::new(Algorithm::HS512);
                validation.validate_exp = false;
                validation.required_spec_claims.clear();
                validation.set_audience(&[airflow_auth::EXECUTION_AUDIENCE]);
                validation.set_issuer(&["airflow"]);
                validation
            },
        )
        .expect("verify")
        .claims;
        assert_eq!(decoded["sub"], original["sub"]);
        assert_eq!(decoded["scope"], json!("execution"));
        assert_eq!(decoded["custom"], json!({"kept": true}));
        assert_eq!(decoded["iat"], json!(1_000));
        assert_eq!(decoded["nbf"], json!(1_000));
        assert_eq!(decoded["exp"], json!(1_600));
        assert_eq!(decoded["iss"], json!("airflow"));
        assert_eq!(decoded["aud"], json!(airflow_auth::EXECUTION_AUDIENCE));
        assert_ne!(decoded["jti"], json!("old"));
    }

    #[test]
    fn reissue_omits_an_unconfigured_issuer() {
        let refresh = Refresh {
            issuer: None,
            ..refresh()
        };
        let original = claims(&[("iss", json!("old")), ("iat", json!(0)), ("exp", json!(1))]);
        let token = reissue_token(&original, &refresh, 10).expect("mint");
        let decoded = jsonwebtoken::decode::<Map<String, Value>>(
            &token,
            &jsonwebtoken::DecodingKey::from_secret(b"test-secret").expect("key"),
            &{
                let mut validation = jsonwebtoken::Validation::new(Algorithm::HS512);
                validation.validate_exp = false;
                validation.required_spec_claims.clear();
                validation.set_audience(&[airflow_auth::EXECUTION_AUDIENCE]);
                validation
            },
        )
        .expect("verify")
        .claims;
        assert!(!decoded.contains_key("iss"));
    }
}
