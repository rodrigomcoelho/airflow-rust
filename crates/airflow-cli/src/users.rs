//! `airflow users list` / `airflow users delete` over the FAB tables.

use serde_json::Value;
use sqlx::Row;

use crate::json::dumps;
use crate::{exit_message, table, write_stdout};

const FAB_AUTH_MANAGER: &str = "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager";

/// The reference only registers the `users` command group for the FAB auth manager; leave other
/// configured auth managers to the fallback.
fn fab_auth_manager() -> bool {
    is_fab_auth_manager(airflow_config::get("core", "auth_manager").as_deref())
}

fn is_fab_auth_manager(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim() == FAB_AUTH_MANAGER)
}

pub async fn dispatch(args: &[String]) -> Option<i32> {
    if !fab_auth_manager() {
        return None;
    }
    match args.first().map(String::as_str) {
        Some("list") => list(&args[1..]).await,
        Some("delete") => delete(&args[1..]).await,
        _ => None,
    }
}

fn split_flag(arg: &str) -> (&str, bool) {
    match arg.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (arg, false),
    }
}

fn take_value(args: &[String], index: &mut usize) -> Option<String> {
    let arg = &args[*index];
    if let Some((_, value)) = arg.split_once('=') {
        *index += 1;
        return Some(value.to_string());
    }
    let value = args.get(*index + 1)?.clone();
    *index += 2;
    Some(value)
}

fn is_flag(arg: &str) -> bool {
    arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
}

async fn list(args: &[String]) -> Option<i32> {
    let mut output = "table".to_string();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if !is_flag(arg) {
            return None;
        }
        match split_flag(arg).0 {
            "-o" | "--output" => output = take_value(args, &mut index)?,
            "-v" | "--verbose" => {
                if arg.contains('=') {
                    return None;
                }
                index += 1;
            }
            _ => return None,
        }
    }
    if !matches!(output.as_str(), "table" | "json") {
        return None;
    }
    let pool = airflow_db::pool().await?;
    let users =
        sqlx::query("select id, username, email, first_name, last_name from ab_user order by id")
            .fetch_all(pool)
            .await
            .ok()?;
    let mut rows = Vec::with_capacity(users.len());
    for user in users {
        let id: i32 = user.try_get("id").ok()?;
        let username: String = user.try_get("username").ok()?;
        let email: String = user.try_get("email").ok()?;
        let first_name: String = user.try_get("first_name").ok()?;
        let last_name: String = user.try_get("last_name").ok()?;
        let roles: Vec<String> = sqlx::query_scalar(
            "select r.name from ab_role r join ab_user_role ur on ur.role_id = r.id \
             where ur.user_id = $1 order by ur.id",
        )
        .bind(id)
        .fetch_all(pool)
        .await
        .ok()?;
        rows.push((id, username, email, first_name, last_name, roles));
    }
    if output == "json" {
        let items: Vec<Value> = rows
            .into_iter()
            .map(|(id, username, email, first_name, last_name, roles)| {
                let mut map = serde_json::Map::new();
                map.insert("id".to_string(), Value::String(id.to_string()));
                map.insert("username".to_string(), Value::String(username));
                map.insert("email".to_string(), Value::String(email));
                map.insert("first_name".to_string(), Value::String(first_name));
                map.insert("last_name".to_string(), Value::String(last_name));
                map.insert(
                    "roles".to_string(),
                    Value::Array(roles.into_iter().map(Value::String).collect()),
                );
                Value::Object(map)
            })
            .collect();
        write_stdout(&format!("{}\n", dumps(&Value::Array(items), None, false)));
        return Some(0);
    }
    if rows.is_empty() {
        write_stdout("No data found\n");
        return Some(0);
    }
    let table_rows: Vec<Vec<String>> = rows
        .into_iter()
        .map(|(id, username, email, first_name, last_name, roles)| {
            vec![
                id.to_string(),
                username,
                email,
                first_name,
                last_name,
                roles.join(","),
            ]
        })
        .collect();
    write_stdout(&table(
        &[
            "id",
            "username",
            "email",
            "first_name",
            "last_name",
            "roles",
        ],
        &table_rows,
    ));
    Some(0)
}

async fn delete(args: &[String]) -> Option<i32> {
    let mut username: Option<String> = None;
    let mut email: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if !is_flag(arg) {
            return None;
        }
        match split_flag(arg).0 {
            "-u" | "--username" => username = Some(take_value(args, &mut index)?),
            "-e" | "--email" => email = Some(take_value(args, &mut index)?),
            "-v" | "--verbose" => {
                if arg.contains('=') {
                    return None;
                }
                index += 1;
            }
            _ => return None,
        }
    }
    let username = username.filter(|value| !value.is_empty());
    let email = email.filter(|value| !value.is_empty());
    if username.is_none() && email.is_none() {
        return exit_message("Missing args: must supply one of --username or --email");
    }
    if username.is_some() && email.is_some() {
        return exit_message(
            "Conflicting args: must supply either --username or --email, but not both",
        );
    }
    let identifier = username.clone().or_else(|| email.clone())?;
    let pool = airflow_db::pool().await?;
    let rows = if let Some(username) = &username {
        sqlx::query("select id, username from ab_user where lower(username) = lower($1) limit 2")
            .bind(username)
            .fetch_all(pool)
            .await
            .ok()?
    } else {
        sqlx::query("select id, username from ab_user where email = $1 limit 2")
            .bind(email.as_deref().unwrap_or_default())
            .fetch_all(pool)
            .await
            .ok()?
    };
    // The reference's `find_user` uses `one_or_none()`: multiple matches delete nobody.
    if rows.len() > 1 {
        return exit_message(&format!("User \"{identifier}\" does not exist"));
    }
    let Some(row) = rows.into_iter().next() else {
        return exit_message(&format!("User \"{identifier}\" does not exist"));
    };
    let user_id: i32 = row.try_get("id").ok()?;
    let found: String = row.try_get("username").ok()?;
    let mut tx = pool.begin().await.ok()?;
    if sqlx::query("delete from ab_user_role where user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .is_err()
    {
        return exit_message("Failed to delete user");
    }
    // SQLAlchemy's `created`/`changed` backrefs null these FKs on user delete.
    if sqlx::query(
        "update ab_user \
         set created_by_fk = nullif(created_by_fk, $1), \
             changed_by_fk = nullif(changed_by_fk, $1) \
         where created_by_fk = $1 or changed_by_fk = $1",
    )
    .bind(user_id)
    .execute(&mut *tx)
    .await
    .is_err()
    {
        return exit_message("Failed to delete user");
    }
    if sqlx::query("delete from ab_user where id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .is_err()
        || tx.commit().await.is_err()
    {
        return exit_message("Failed to delete user");
    }
    println!("User \"{found}\" deleted");
    Some(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flag_helpers_split_inline_values() {
        let args = vec!["--username=x".to_string()];
        let mut index = 0;
        assert_eq!(split_flag(&args[0]).0, "--username");
        assert_eq!(take_value(&args, &mut index).as_deref(), Some("x"));
        assert_eq!(index, 1);
    }

    #[test]
    fn users_group_is_only_native_for_the_fab_auth_manager() {
        assert!(is_fab_auth_manager(Some(FAB_AUTH_MANAGER)));
        assert!(is_fab_auth_manager(Some(&format!(" {FAB_AUTH_MANAGER} "))));
        assert!(!is_fab_auth_manager(Some(
            "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
        )));
        assert!(!is_fab_auth_manager(None));
    }
}
