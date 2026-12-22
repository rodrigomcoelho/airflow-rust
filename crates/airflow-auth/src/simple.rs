//! `SimpleAuthManager`: the users and passwords `[core]` configures, and the token they log in to.
//!
//! Source: `api_fastapi/auth/managers/simple/{simple_auth_manager,services/login,user}.py`. The
//! password file is only read here; the Python server generates it when it starts.

use std::collections::HashMap;

use crate::port::{AuthError, Claims, constant_time_eq, mint};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct User {
    pub username: String,
    pub role: String,
    pub teams: Vec<String>,
}

/// Whether `[core] auth_manager` is the Simple one; a subclass or another manager is not. An
/// unset option is 3.4.1's default, `SimpleAuthManager`.
pub fn enabled() -> bool {
    airflow_config::get("core", "auth_manager").is_none_or(|value| {
        value.trim()
            == "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
    })
}

/// `[core] simple_auth_manager_all_admins`; only a value the reference reads as true opens it.
pub fn all_admins() -> bool {
    airflow_config::get("core", "simple_auth_manager_all_admins")
        .and_then(|value| airflow_config::parse_bool(&value))
        == Some(true)
}

impl User {
    /// `_create_anonymous_admin_user`: who every caller is under `all_admins`.
    pub fn anonymous_admin() -> Self {
        User {
            username: "Anonymous".into(),
            role: "ADMIN".into(),
            teams: Vec::new(),
        }
    }

    /// `deserialize_user`: a token without a `role`, such as a FAB one, is not a Simple user.
    pub fn from_claims(claims: &Claims) -> Option<Self> {
        Some(User {
            username: claims.sub.clone()?,
            role: claims.role.clone()?,
            teams: claims.teams.clone().unwrap_or_default(),
        })
    }

    pub fn is_admin(&self) -> bool {
        self.role.eq_ignore_ascii_case("admin")
    }

    pub fn token(&self, now: i64, ttl: i64) -> Result<String, AuthError> {
        mint(
            &self.username,
            Some((self.role.as_str(), self.teams.as_slice())),
            None,
            now,
            ttl,
        )
    }
}

/// `get_users`: `name:role` or `name:role:team|team`, separated by commas. Only the whole item is
/// trimmed, and more than three parts name no team, as upstream.
fn parse_users(config: &str, multi_team: bool) -> Result<Vec<User>, String> {
    if config.is_empty() {
        return Ok(Vec::new());
    }
    config
        .split(',')
        .map(|item| {
            let parts: Vec<&str> = item.trim().split(':').collect();
            let [username, role, rest @ ..] = parts.as_slice() else {
                return Err("a [core] simple_auth_manager_users entry has no role".to_string());
            };
            let teams = match rest {
                [_] if !multi_team => {
                    return Err(format!(
                        "The user '{username}' is associated to at least one team and multi-team \
                         mode is not configured in the Airflow environment."
                    ));
                }
                [teams] => teams.split('|').map(str::to_string).collect(),
                _ => Vec::new(),
            };
            Ok(User {
                username: username.to_string(),
                role: role.to_string(),
                teams,
            })
        })
        .collect()
}

fn find(
    users: Vec<User>,
    passwords: &HashMap<String, String>,
    username: &str,
    password: &str,
) -> Option<User> {
    let expected = passwords.get(username).map_or("", String::as_str);
    let matches = constant_time_eq(expected.as_bytes(), password.as_bytes());
    users
        .into_iter()
        .find(|user| user.username == username)
        .filter(|_| matches && !password.is_empty())
}

/// `SimpleAuthManagerLogin.create_token`'s lookup: `None` is a wrong username or password.
pub fn authenticate(username: &str, password: &str) -> Result<Option<User>, String> {
    let config = airflow_config::get("core", "simple_auth_manager_users").unwrap_or_default();
    let users = parse_users(&config, airflow_config::multi_team())?;
    let path = airflow_config::get("core", "simple_auth_manager_passwords_file")
        .filter(|path| !path.is_empty())
        .unwrap_or_else(|| {
            format!(
                "{}/simple_auth_manager_passwords.json.generated",
                airflow_config::airflow_home()
            )
        });
    let content = std::fs::read_to_string(&path)
        .map_err(|err| format!("reading the Simple auth manager passwords: {err}"))?;
    let passwords = match content.trim() {
        "" => HashMap::new(),
        content => serde_json::from_str(content)
            .map_err(|_| "the Simple auth manager password file is not valid JSON".to_string())?,
    };
    Ok(find(users, &passwords, username, password))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(username: &str, role: &str, teams: &[&str]) -> User {
        User {
            username: username.into(),
            role: role.into(),
            teams: teams.iter().map(|team| team.to_string()).collect(),
        }
    }

    #[test]
    fn users_parse_like_the_reference() {
        assert_eq!(
            parse_users("root:admin, a:viewer:t1|t2,b:op:t1:x,c:", true),
            Ok(vec![
                user("root", "admin", &[]),
                user("a", "viewer", &["t1", "t2"]),
                user("b", "op", &[]),
                user("c", "", &[]),
            ])
        );
        assert_eq!(parse_users("", true), Ok(vec![]));
        assert!(parse_users("root", true).is_err());
        assert!(parse_users("root:admin,", true).is_err());
        assert!(parse_users("a:viewer:t1", false).is_err());
    }

    #[test]
    fn a_login_needs_a_configured_user_and_its_password() {
        let users = || vec![user("a", "viewer", &["t1"]), user("b", "op", &[])];
        let passwords = HashMap::from([
            ("a".to_string(), "pw".to_string()),
            ("gone".to_string(), "pw".to_string()),
            ("b".to_string(), String::new()),
        ]);
        assert_eq!(
            find(users(), &passwords, "a", "pw"),
            Some(user("a", "viewer", &["t1"]))
        );
        assert_eq!(find(users(), &passwords, "a", "PW"), None);
        assert_eq!(find(users(), &passwords, "gone", "pw"), None);
        assert_eq!(find(users(), &passwords, "b", ""), None);
        assert_eq!(find(users(), &HashMap::new(), "a", ""), None);
    }
}
