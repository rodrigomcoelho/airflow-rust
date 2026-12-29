//! Werkzeug password hashes (`werkzeug/security.py:36-146`) and FAB's DB login
//! (`providers/fab/auth_manager/security_manager/override.py:1641-1665,1740-1770`).

use std::sync::{Arc, LazyLock};

use airflow_auth::constant_time_eq;
use pbkdf2::pbkdf2_hmac;
use scrypt::{Params, scrypt};
use sha2::Sha256;
use sqlx::Row;
use tokio::sync::Semaphore;

/// A constant hash so a missing or inactive user costs the same scrypt work as a wrong password
/// (`override.py:2285-2292`). The plaintext is irrelevant; it is never accepted.
const FAKE_HASH: &str = "scrypt:32768:8:1$JrPXHRLsOBajn1lo$a70bb6c175be273710d92cb47767c1e8f378e45ec033080fa84c4f21a6873e174f198ccb923ddc911f5b9dc7b9e959348dc11805fbaaced27682c7f24dfaa49c";

/// `werkzeug.security.check_password_hash`: `method$salt$hex` with scrypt or pbkdf2.
pub fn verify_password(stored: &str, password: &str) -> bool {
    let mut fields = stored.splitn(3, '$');
    let (Some(method), Some(salt), Some(expected)) = (fields.next(), fields.next(), fields.next())
    else {
        return false;
    };
    let mut parts = method.split(':');
    let Some(name) = parts.next() else {
        return false;
    };
    let computed = match name {
        "scrypt" => {
            let n = parts
                .next()
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(1 << 15);
            let r = parts
                .next()
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(8);
            let p = parts
                .next()
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(1);
            // `Params::new` takes log2(n) and rejects a non-power-of-two n; `n = 0` has no log.
            let Some(log_n) = n.checked_ilog2() else {
                return false;
            };
            if n != 1u32 << log_n {
                return false;
            }
            let Ok(params) = Params::new(log_n as u8, r, p) else {
                return false;
            };
            let mut output = [0u8; 64];
            if scrypt(password.as_bytes(), salt.as_bytes(), &params, &mut output).is_err() {
                return false;
            }
            hex::encode(output)
        }
        "pbkdf2" => {
            // Werkzeug's default hash and digest size; the recorded users use scrypt.
            if parts.next().unwrap_or("sha256") != "sha256" {
                return false;
            }
            let iterations = parts
                .next()
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(600_000);
            let mut output = [0u8; 32];
            pbkdf2_hmac::<Sha256>(
                password.as_bytes(),
                salt.as_bytes(),
                iterations,
                &mut output,
            );
            hex::encode(output)
        }
        _ => return false,
    };
    constant_time_eq(computed.as_bytes(), expected.as_bytes())
}

/// [`verify_password`] on the blocking pool: a hash is tens of milliseconds of CPU and, for
/// scrypt, 32 MiB, so at most one per core runs at a time.
async fn check_password(stored: String, password: String) -> Result<bool, String> {
    static SLOTS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
        let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
        Arc::new(Semaphore::new(cores))
    });
    let slot = SLOTS
        .clone()
        .acquire_owned()
        .await
        .map_err(|err| err.to_string())?;
    // The slot goes with the work: a dropped request does not free it while the hash still runs.
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        verify_password(&stored, &password)
    })
    .await
    .map_err(|err| err.to_string())
}

/// The login form's CSRF token: `timestamp.hmac`, valid for an hour. The form is ours, so the
/// token only has to bind the browser's POST to a page this server rendered.
pub fn csrf_token(now: i64) -> Option<String> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    let secret = secret_key()?;
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(format!("login:{now}").as_bytes());
    Some(format!(
        "{now}.{}",
        hex::encode(mac.finalize().into_bytes())
    ))
}

pub fn verify_csrf(token: &str, now: i64) -> bool {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    let Some((timestamp, signature)) = token.split_once('.') else {
        return false;
    };
    let Ok(timestamp) = timestamp.parse::<i64>() else {
        return false;
    };
    if timestamp > now + 60 || now - timestamp > 3600 {
        return false;
    }
    let Some(secret) = secret_key() else {
        return false;
    };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(format!("login:{timestamp}").as_bytes());
    constant_time_eq(
        &hex::encode(mac.finalize().into_bytes()).into_bytes(),
        signature.as_bytes(),
    )
}

/// `[api] secret_key` is the API server's CSRF/session secret (`config.yml:1735-1740`).
pub fn secret_key() -> Option<String> {
    airflow_config::secret("api", "secret_key")
        .or_else(|| airflow_config::secret("webserver", "secret_key"))
        .or_else(|| airflow_config::secret("api_auth", "jwt_secret"))
}

/// `auth_user_db`: username (case-insensitive) first, then exact email; only an active user with a
/// password can log in, and both outcomes update the auth statistics. Returns the user id and the
/// `token_generation` its JWT records.
pub async fn authenticate(username: &str, password: &str) -> Result<Option<(i32, i64)>, String> {
    if username.is_empty() {
        return Ok(None);
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let mut row = sqlx::query(
        "select id, password, active, token_generation from ab_user \
         where lower(username) = lower($1) limit 1",
    )
    .bind(username)
    .fetch_optional(pool)
    .await
    .map_err(|err| err.to_string())?;
    if row.is_none() {
        row = sqlx::query(
            "select id, password, active, token_generation from ab_user where email = $1 limit 1",
        )
        .bind(username)
        .fetch_optional(pool)
        .await
        .map_err(|err| err.to_string())?;
    }
    let fake = || check_password(FAKE_HASH.to_string(), password.to_string());
    let Some(row) = row else {
        fake().await?;
        return Ok(None);
    };
    let id: i32 = row.try_get("id").map_err(|err| err.to_string())?;
    let active: Option<bool> = row.try_get("active").map_err(|err| err.to_string())?;
    let generation: i32 = row
        .try_get("token_generation")
        .map_err(|err| err.to_string())?;
    let stored: Option<String> = row.try_get("password").map_err(|err| err.to_string())?;
    let Some(stored) = stored else {
        fake().await?;
        return Ok(None);
    };
    if active != Some(true) {
        fake().await?;
        return Ok(None);
    }
    // FAB 3.12 `_verify_password`: an empty or NUL-only password never matches.
    if password.trim_matches('\0').is_empty() {
        check_password(FAKE_HASH.to_string(), "password".to_string()).await?;
        return Ok(None);
    }
    if check_password(stored, password.to_string()).await? {
        sqlx::query(
            "update ab_user
                set login_count = coalesce(login_count, 0) + 1, fail_login_count = 0,
                    last_login = now()
              where id = $1",
        )
        .bind(id)
        .execute(pool)
        .await
        .map_err(|err| err.to_string())?;
        crate::evictions::PENDING.add(id, false);
        Ok(Some((id, i64::from(generation))))
    } else {
        sqlx::query(
            "update ab_user set fail_login_count = coalesce(fail_login_count, 0) + 1 where id = $1",
        )
        .bind(id)
        .execute(pool)
        .await
        .map_err(|err| err.to_string())?;
        crate::evictions::PENDING.add(id, false);
        Ok(None)
    }
}

/// Werkzeug's salt alphabet (`security.py:9`) and default scrypt parameters.
const SALT_CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

/// `werkzeug.security.generate_password_hash(password)` with the default scrypt method. The salt
/// comes from the OS CSPRNG with rejection sampling, so every character is uniform.
pub fn hash_password(password: &str) -> Result<String, String> {
    let mut salt = String::with_capacity(16);
    while salt.len() < 16 {
        let mut byte = [0u8; 1];
        getrandom::fill(&mut byte).map_err(|_| "random source unavailable".to_string())?;
        // 248 = 62 * 4: reject the tail so the modulo has no bias.
        if byte[0] < 248 {
            salt.push(SALT_CHARS[(byte[0] % 62) as usize] as char);
        }
    }
    let params = Params::new(15, 8, 1).map_err(|err| err.to_string())?;
    let mut output = [0u8; 64];
    scrypt(password.as_bytes(), salt.as_bytes(), &params, &mut output)
        .map_err(|err| err.to_string())?;
    Ok(format!("scrypt:32768:8:1${salt}${}", hex::encode(output)))
}

#[derive(Debug, PartialEq, Eq)]
pub enum CreateUserOutcome {
    Created,
    Exists,
    InvalidRole(Vec<String>),
}

/// `airflow users create` (`fab/auth_manager/cli_commands/user_command.py:67-84`) and FAB's
/// `add_user`: the role must exist, the username is unique case-insensitively, and the user gets
/// one `ab_user_role` row. The sequences are explicit because the columns have no DB default.
pub async fn create_user(
    username: &str,
    firstname: &str,
    lastname: &str,
    email: &str,
    role: &str,
    password: &str,
) -> Result<CreateUserOutcome, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    // `airflow users create` initializes the FAB app, which syncs the built-in roles first.
    airflow_db::sync_fab_permissions(pool)
        .await
        .map_err(|err| format!("syncing FAB permissions: {err}"))?;
    let role_id: Option<i32> = sqlx::query_scalar("select id from ab_role where name = $1")
        .bind(role)
        .fetch_optional(pool)
        .await
        .map_err(|err| err.to_string())?;
    let Some(role_id) = role_id else {
        let roles: Vec<String> = sqlx::query_scalar("select name from ab_role order by id")
            .fetch_all(pool)
            .await
            .map_err(|err| err.to_string())?;
        return Ok(CreateUserOutcome::InvalidRole(roles));
    };
    let exists: bool = sqlx::query_scalar(
        "select exists(select 1 from ab_user where lower(username) = lower($1))",
    )
    .bind(username)
    .fetch_one(pool)
    .await
    .map_err(|err| err.to_string())?;
    if exists {
        return Ok(CreateUserOutcome::Exists);
    }
    let password = hash_password(password)?;
    // One transaction: a user left without its role would also block the retry ("exists").
    let mut tx = pool.begin().await.map_err(|err| err.to_string())?;
    let user_id: i32 = sqlx::query_scalar(
        r#"
        insert into ab_user (id, first_name, last_name, username, password, active, email,
                             login_count, fail_login_count, created_on, changed_on)
        values (nextval('ab_user_id_seq'), $1, $2, $3, $4, true, $5, 0, 0, now(), now())
        returning id
        "#,
    )
    .bind(firstname)
    .bind(lastname)
    .bind(username)
    .bind(&password)
    .bind(email)
    .fetch_one(&mut *tx)
    .await
    .map_err(|err| err.to_string())?;
    sqlx::query(
        "insert into ab_user_role (id, user_id, role_id)
         values (nextval('ab_user_role_id_seq'), $1, $2)",
    )
    .bind(user_id)
    .bind(role_id)
    .execute(&mut *tx)
    .await
    .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(CreateUserOutcome::Created)
}

/// The user behind a verified token's `sub`, for `/ui/auth/me`; inactive or missing is `None`.
/// `get_user_from_token` after the signature (`base_auth_manager.py:157-174`): a revoked `jti`, or
/// a user the auth manager cannot rebuild from the token (a FAB account that is gone or inactive,
/// a Simple token without a role), makes the token invalid.
///
/// shortcut: two lookups per check and no 30 s user cache like FAB's (`[fab] cache_ttl`), and the
/// front door layer and the route each check; add a cache if this shows in request latency.
pub async fn accept(claims: &airflow_auth::Claims) -> Result<(), (u16, &'static str)> {
    const INVALID: (u16, &str) = (403, "Invalid JWT token");
    if let Some(jti) = claims.jti.as_deref() {
        match airflow_db::revoked(jti).await {
            Ok(true) => return Err(INVALID),
            Ok(false) => {}
            // A database failure is transient, not proof the token was revoked.
            Err(_) => return Err((500, "Internal Server Error")),
        }
    }
    if airflow_auth::simple::enabled() {
        return airflow_auth::simple::User::from_claims(claims)
            .map(|_| ())
            .ok_or(INVALID);
    }
    let sub = claims.sub.as_deref().unwrap_or_default();
    if sub.parse::<i32>().is_err() {
        return Err(INVALID);
    }
    let generation = claims.token_generation.unwrap_or(0);
    match active_user(sub).await {
        Ok(Some((_, actual))) if i64::from(actual) == generation => Ok(()),
        Ok(_) => Err(INVALID),
        Err(_) => Err((500, "Internal Server Error")),
    }
}

async fn active_user(user_id: &str) -> Result<Option<(String, i32)>, String> {
    // A Simple username may be a number, which must not select the FAB account with that id.
    if airflow_auth::simple::enabled() {
        return Ok(None);
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query(
        "select username, token_generation from ab_user where id = $1::int and active limit 1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .map_err(|err| err.to_string())?;
    row.map(|row| {
        Ok((
            row.try_get("username").map_err(|err| err.to_string())?,
            row.try_get("token_generation")
                .map_err(|err| err.to_string())?,
        ))
    })
    .transpose()
}

pub async fn username(user_id: &str) -> Result<Option<String>, String> {
    Ok(active_user(user_id).await?.map(|(username, _)| username))
}

/// The active FAB user's `ab_user.token_generation`, recorded in JWTs FAB 3.12 mints.
pub async fn token_generation(user_id: &str) -> Result<Option<i64>, String> {
    Ok(active_user(user_id)
        .await?
        .map(|(_, generation)| i64::from(generation)))
}

/// `User.get_name()` + `User.get_display_name()` for `/ui/auth/me`: FAB reports the full name
/// (`first_name last_name`, `models/__init__.py:366-371`); SimpleAuth has no FAB row, so the
/// caller keeps its username for both.
pub async fn profile(user_id: &str) -> Result<Option<(String, String)>, String> {
    if airflow_auth::simple::enabled() {
        return Ok(None);
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let row = sqlx::query(
        "select username, coalesce(first_name, '') || ' ' || coalesce(last_name, '') as display_name \
         from ab_user where id = $1::int and active limit 1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .map_err(|err| err.to_string())?;
    row.map(|row| {
        Ok((
            row.try_get("username").map_err(|err| err.to_string())?,
            row.try_get("display_name").map_err(|err| err.to_string())?,
        ))
    })
    .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Werkzeug 3.1 `generate_password_hash("airflow")` (scrypt defaults 32768/8/1).
    const SCRYPT: &str = "scrypt:32768:8:1$97fLf9LeYNaQa4Pr$141d4623143731275bdeeec6b3d7bd5212fafe05fd66999babc09c79bca135b07e3a5e1ec471c26eb0ffea7012110b0c2b5b1d1171179517efb2f0192777a2a5";
    // Werkzeug 3.1 `generate_password_hash("airflow", method="pbkdf2:sha256:600000")`.
    const PBKDF2: &str = "pbkdf2:sha256:600000$X7eyPBdz3DA0fzAv$3376eb4d7f85f07a2fad6a0a73e97aa492bb34e8a5bbd7c554375f65de891c65";

    // `tokio::test` has one thread: the ticker only runs if the hash is not computed on it.
    #[tokio::test]
    async fn password_checks_leave_the_runtime_free() {
        let ticks = Arc::new(AtomicUsize::new(0));
        let counted = ticks.clone();
        tokio::spawn(async move {
            loop {
                counted.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        tokio::task::yield_now().await;
        let before = ticks.load(Ordering::Relaxed);
        let matched = check_password(SCRYPT.to_string(), "airflow".to_string()).await;
        assert_eq!(matched, Ok(true));
        assert!(ticks.load(Ordering::Relaxed) > before);
    }

    #[test]
    fn generated_hash_round_trips() {
        let hash = hash_password("secretpw").expect("hashes");
        assert!(hash.starts_with("scrypt:32768:8:1$"));
        assert!(verify_password(&hash, "secretpw"));
        assert!(!verify_password(&hash, "other"));
        assert_ne!(hash, hash_password("secretpw").expect("hashes"));
    }

    #[test]
    fn verifies_both_werkzeug_methods() {
        assert!(verify_password(SCRYPT, "airflow"));
        assert!(!verify_password(SCRYPT, "wrong"));
        assert!(verify_password(PBKDF2, "airflow"));
        assert!(!verify_password(PBKDF2, "wrong"));
    }

    #[test]
    fn rejects_malformed_and_unknown_hashes() {
        assert!(!verify_password("", "airflow"));
        assert!(!verify_password("scrypt$nope", "airflow"));
        assert!(!verify_password("plaintext$salt$hash", "airflow"));
        assert!(!verify_password("scrypt:32768:8:1$salt$zz", "airflow"));
        // A stored hash with n = 0 must not panic on ilog2.
        assert!(!verify_password("scrypt:0:8:1$salt$00", "airflow"));
    }
}
