//! Users, roles and permissions for the FAB auth manager API (`api_fastapi/services/users.py`,
//! `roles.py` of the FAB provider 3.12.0 and the security-manager calls behind them).
//!
//! Each mutation is one transaction; the reference commits row by row.

use chrono::{Local, NaiveDateTime, Timelike, Utc};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, Row};

use crate::session::SessionMap;

/// `MAX_NUM_DATABASE_USER_SESSIONS`: above it the reference leaves the sessions alone.
const MAX_USER_SESSIONS: i64 = 50_000;

#[derive(Debug)]
pub enum Error {
    /// An `HTTPException` of the service layer: status and `detail`.
    Http(u16, String),
    Database(sqlx::Error),
    Other(String),
}

impl From<sqlx::Error> for Error {
    fn from(err: sqlx::Error) -> Self {
        Error::Database(err)
    }
}

type Result<T> = std::result::Result<T, Error>;

async fn pool() -> Result<&'static PgPool> {
    airflow_db::pool()
        .await
        .ok_or_else(|| Error::Other("database unavailable".to_string()))
}

fn not_found_user(username: &str) -> Error {
    Error::Http(
        404,
        format!("The User with username `{username}` was not found"),
    )
}

/// pydantic's rendering of a naive datetime: microseconds only when there are any.
fn datetime(value: Option<NaiveDateTime>) -> Value {
    value.map_or(Value::Null, |value| {
        let format = if value.nanosecond() == 0 {
            "%Y-%m-%dT%H:%M:%S"
        } else {
            "%Y-%m-%dT%H:%M:%S%.6f"
        };
        Value::String(value.format(format).to_string())
    })
}

/// The column of `order_by`, with its direction; `-` may be repeated (`lstrip`).
fn ordering(order_by: &str, allowed: &[(&str, &str)]) -> Result<String> {
    let key = order_by.trim_start_matches('-');
    let Some((_, column)) = allowed.iter().find(|(name, _)| *name == key) else {
        return Err(Error::Http(
            400,
            format!(
                "Ordering with '{order_by}' is disallowed or the attribute does not exist on the model"
            ),
        ));
    };
    let direction = if order_by.starts_with('-') {
        "desc"
    } else {
        "asc"
    };
    Ok(format!("{column} {direction}"))
}

async fn user_id(conn: &mut PgConnection, username: &str) -> Result<Option<i32>> {
    Ok(
        sqlx::query_scalar("select id from ab_user where lower(username) = lower($1) limit 1")
            .bind(username)
            .fetch_optional(conn)
            .await?,
    )
}

async fn email_id(conn: &mut PgConnection, email: &str) -> Result<Option<i32>> {
    Ok(
        sqlx::query_scalar("select id from ab_user where email = $1 limit 1")
            .bind(email)
            .fetch_optional(conn)
            .await?,
    )
}

async fn role_id(conn: &mut PgConnection, name: &str) -> Result<Option<i32>> {
    Ok(sqlx::query_scalar("select id from ab_role where name = $1")
        .bind(name)
        .fetch_optional(conn)
        .await?)
}

/// `UserResponse`.
async fn user(conn: &mut PgConnection, id: i32) -> Result<Value> {
    let row = sqlx::query(
        "select username, email, first_name, last_name, active, last_login, login_count,
                fail_login_count, created_on, changed_on
           from ab_user where id = $1",
    )
    .bind(id)
    .fetch_one(&mut *conn)
    .await?;
    let roles: Vec<String> = sqlx::query_scalar(
        "select r.name from ab_user_role ur join ab_role r on r.id = ur.role_id
          where ur.user_id = $1 order by ur.id",
    )
    .bind(id)
    .fetch_all(conn)
    .await?;
    Ok(json!({
        "username": row.try_get::<String, _>("username")?,
        "email": row.try_get::<String, _>("email")?,
        "first_name": row.try_get::<String, _>("first_name")?,
        "last_name": row.try_get::<String, _>("last_name")?,
        "roles": roles.iter().map(|name| json!({ "name": name })).collect::<Vec<_>>(),
        "active": row.try_get::<Option<bool>, _>("active")?,
        "last_login": datetime(row.try_get("last_login")?),
        "login_count": row.try_get::<Option<i32>, _>("login_count")?,
        "fail_login_count": row.try_get::<Option<i32>, _>("fail_login_count")?,
        "created_on": datetime(row.try_get("created_on")?),
        "changed_on": datetime(row.try_get("changed_on")?),
    }))
}

pub async fn get_user(username: &str) -> Result<Value> {
    let mut conn = pool().await?.acquire().await?;
    let id = user_id(&mut conn, username)
        .await?
        .ok_or_else(|| not_found_user(username))?;
    user(&mut conn, id).await
}

pub async fn get_users(order_by: &str, limit: i64, offset: i64) -> Result<Value> {
    let order = ordering(
        order_by,
        &[
            ("id", "id"),
            ("user_id", "id"),
            ("first_name", "first_name"),
            ("last_name", "last_name"),
            ("username", "username"),
            ("email", "email"),
            ("active", "active"),
        ],
    )?;
    let mut conn = pool().await?.acquire().await?;
    let total: i64 = sqlx::query_scalar("select count(id) from ab_user")
        .fetch_one(&mut *conn)
        .await?;
    let ids: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select id from ab_user order by {order} offset $1 limit $2"
    )))
    .bind(offset)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    // shortcut: two queries per user of the page; join them if large pages get slow.
    let mut users = Vec::with_capacity(ids.len());
    for id in ids {
        users.push(user(&mut conn, id).await?);
    }
    Ok(json!({ "users": users, "total_entries": total }))
}

/// `_resolve_roles`: the ids of the named roles, each once, and the names that do not exist.
async fn resolve_roles(conn: &mut PgConnection, names: &[String]) -> Result<Vec<i32>> {
    let mut seen = Vec::new();
    let mut ids = Vec::new();
    let mut missing = Vec::new();
    for name in names {
        if seen.contains(&name) {
            continue;
        }
        seen.push(name);
        match role_id(conn, name).await? {
            Some(id) => ids.push(id),
            None => missing.push(python_repr(name)),
        }
    }
    if !missing.is_empty() {
        return Err(Error::Http(
            400,
            format!("Unknown roles: {}", missing.join(", ")),
        ));
    }
    Ok(ids)
}

/// Python's `repr` of a string.
pub fn python_repr(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if ch == quote => {
                out.push('\\');
                out.push(ch);
            }
            ch if (ch as u32) < 0x20 || ch as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", ch as u32));
            }
            ch => out.push(ch),
        }
    }
    out.push(quote);
    out
}

async fn set_user_roles(conn: &mut PgConnection, user: i32, roles: &[i32]) -> Result<()> {
    sqlx::query("delete from ab_user_role where user_id = $1 and not (role_id = any($2))")
        .bind(user)
        .bind(roles)
        .execute(&mut *conn)
        .await?;
    for role in roles {
        sqlx::query(
            "insert into ab_user_role (id, user_id, role_id)
             select nextval('ab_user_role_id_seq'), $1, $2
              where not exists (select 1 from ab_user_role where user_id = $1 and role_id = $2)",
        )
        .bind(user)
        .bind(role)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// `is_empty_password`: no password column for it, otherwise the werkzeug scrypt hash.
async fn password_column(password: &str) -> Result<Option<String>> {
    if password.trim_matches('\0').is_empty() {
        return Ok(None);
    }
    let password = password.to_string();
    tokio::task::spawn_blocking(move || crate::hash_password(&password))
        .await
        .map_err(|err| Error::Other(err.to_string()))?
        .map(Some)
        .map_err(Error::Other)
}

pub struct NewUser {
    pub username: String,
    pub email: String,
    pub first_name: String,
    pub last_name: String,
    pub roles: Vec<String>,
    pub password: String,
}

/// `registration_role` is `AUTH_USER_REGISTRATION_ROLE`, for a body that names no role.
pub async fn create_user(new: NewUser, registration_role: Option<&str>) -> Result<Value> {
    let password = password_column(&new.password).await?;
    let mut tx = pool().await?.begin().await?;
    if user_id(&mut tx, &new.username).await?.is_some() {
        return Err(Error::Http(
            409,
            format!(
                "Username `{}` already exists. Use PATCH to update.",
                new.username
            ),
        ));
    }
    if email_id(&mut tx, &new.email).await?.is_some() {
        return Err(Error::Http(
            409,
            format!("The email `{}` is already taken.", new.email),
        ));
    }
    let mut roles = resolve_roles(&mut tx, &new.roles).await?;
    if roles.is_empty() {
        let role = match registration_role {
            Some(name) => role_id(&mut tx, name).await?,
            None => None,
        };
        roles.push(role.ok_or_else(|| {
            Error::Http(
                500,
                "Default registration role is not configured or not found.".to_string(),
            )
        })?);
    }
    let saved = async {
        let now = Local::now().naive_local();
        let id: i32 = sqlx::query_scalar(
            "insert into ab_user (id, first_name, last_name, username, password, active, email,
                                  created_on, changed_on)
             values (nextval('ab_user_id_seq'), $1, $2, $3, $4, true, $5, $6, $6)
             returning id",
        )
        .bind(&new.first_name)
        .bind(&new.last_name)
        .bind(&new.username)
        .bind(password)
        .bind(&new.email)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        set_user_roles(&mut tx, id, &roles).await?;
        Ok::<_, Error>(id)
    }
    .await;
    let Ok(id) = saved else {
        return Err(Error::Http(
            500,
            format!("Failed to add user `{}`", new.username),
        ));
    };
    let response = user(&mut tx, id).await?;
    tx.commit().await?;
    Ok(response)
}

/// The fields of a `PATCH` that are both sent with a value and selected by `update_mask`.
#[derive(Default)]
pub struct UserPatch {
    pub username: Option<String>,
    pub email: Option<String>,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub roles: Option<Vec<String>>,
    pub password: Option<String>,
}

/// `database_sessions` is `SESSION_BACKEND = database`: a new password ends those sessions.
pub async fn update_user(
    username: &str,
    patch: UserPatch,
    database_sessions: bool,
) -> Result<Value> {
    let password = match &patch.password {
        Some(password) => Some(password_column(password).await?),
        None => None,
    };
    let mut tx = pool().await?.begin().await?;
    let id = user_id(&mut tx, username)
        .await?
        .ok_or_else(|| not_found_user(username))?;
    // The lookups can return this user itself; only a different user is a conflict.
    if let Some(value) = &patch.username
        && user_id(&mut tx, value)
            .await?
            .is_some_and(|other| other != id)
    {
        return Err(Error::Http(
            409,
            format!("The username `{value}` already exists"),
        ));
    }
    if let Some(value) = &patch.email
        && email_id(&mut tx, value)
            .await?
            .is_some_and(|other| other != id)
    {
        return Err(Error::Http(
            409,
            format!("The email `{value}` already exists"),
        ));
    }
    let roles = match &patch.roles {
        Some(names) => Some(resolve_roles(&mut tx, names).await?),
        None => None,
    };
    let password_changed = password.is_some();
    let saved = async {
        if let Some(roles) = &roles {
            let mut before: Vec<i32> =
                sqlx::query_scalar("select role_id from ab_user_role where user_id = $1")
                    .bind(id)
                    .fetch_all(&mut *tx)
                    .await?;
            let mut after = roles.clone();
            before.sort_unstable();
            after.sort_unstable();
            if before != after {
                sqlx::query("update ab_user set changed_on = $2 where id = $1")
                    .bind(id)
                    .bind(Utc::now().naive_utc())
                    .execute(&mut *tx)
                    .await?;
                set_user_roles(&mut tx, id, roles).await?;
            }
        }
        if let Some(password) = password {
            sqlx::query(
                "update ab_user set password = $2, token_generation = token_generation + 1
                  where id = $1",
            )
            .bind(id)
            .bind(password)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "update ab_user set username = coalesce($2, username), email = coalesce($3, email),
                    first_name = coalesce($4, first_name), last_name = coalesce($5, last_name)
              where id = $1",
        )
        .bind(id)
        .bind(&patch.username)
        .bind(&patch.email)
        .bind(&patch.first_name)
        .bind(&patch.last_name)
        .execute(&mut *tx)
        .await?;
        Ok::<_, Error>(())
    }
    .await;
    if saved.is_err() {
        return Err(Error::Http(
            500,
            format!("Failed to update user `{username}`"),
        ));
    }
    let response = user(&mut tx, id).await?;
    tx.commit().await?;
    crate::evictions::PENDING.add(id, true);
    if password_changed && database_sessions {
        reset_user_sessions(id).await?;
    }
    Ok(response)
}

/// `reset_user_sessions` of the database session backend.
async fn reset_user_sessions(user: i32) -> Result<()> {
    let pool = pool().await?;
    let count: i64 = sqlx::query_scalar("select count(*) from session")
        .fetch_one(pool)
        .await?;
    if count > MAX_USER_SESSIONS {
        eprintln!(
            "airflow: the old sessions of user {user} are kept: {count} rows in the session table"
        );
        return Ok(());
    }
    let rows = sqlx::query("select id, data from session")
        .fetch_all(pool)
        .await?;
    let user_text = user.to_string();
    let mut stale = Vec::new();
    for row in rows {
        let data: Option<Vec<u8>> = row.try_get("data")?;
        let Some(session) = data.as_deref().and_then(SessionMap::from_msgpack) else {
            continue;
        };
        // Older sessions hold the id as a number.
        if session.get_str("_user_id") == Some(user_text.as_str())
            || session.get_i64("_user_id") == Some(i64::from(user))
        {
            stale.push(row.try_get::<i32, _>("id")?);
        }
    }
    sqlx::query("delete from session where id = any($1)")
        .bind(stale)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn delete_user(username: &str) -> Result<()> {
    let mut tx = pool().await?.begin().await?;
    let id = user_id(&mut tx, username)
        .await?
        .ok_or_else(|| not_found_user(username))?;
    for statement in [
        "delete from ab_user_role where user_id = $1",
        "delete from ab_user_group where user_id = $1",
        // The ORM unlinks the rows this user created or changed.
        "update ab_user set created_by_fk = null where created_by_fk = $1",
        "update ab_user set changed_by_fk = null where changed_by_fk = $1",
        "delete from ab_user where id = $1",
    ] {
        sqlx::query(statement).bind(id).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    crate::evictions::PENDING.add(id, true);
    Ok(())
}

/// An `(action, resource)` pair.
pub type Pair = (String, String);

fn pair_json((action, resource): &Pair) -> Value {
    json!({ "action": { "name": action }, "resource": { "name": resource } })
}

const PAIRS_OF_ROLE: &str = "
    select p.name, vm.name from ab_permission_view_role pvr
      join ab_permission_view pv on pv.id = pvr.permission_view_id
      join ab_permission p on p.id = pv.permission_id
      join ab_view_menu vm on vm.id = pv.view_menu_id
     where pvr.role_id = $1 order by pvr.id";

async fn role_pairs(conn: &mut PgConnection, role: i32) -> Result<Vec<Pair>> {
    Ok(sqlx::query_as(PAIRS_OF_ROLE)
        .bind(role)
        .fetch_all(conn)
        .await?)
}

/// `RoleResponse`.
fn role_json(name: &str, pairs: &[Pair]) -> Value {
    json!({ "name": name, "actions": pairs.iter().map(pair_json).collect::<Vec<_>>() })
}

fn not_found_role(name: &str) -> Error {
    Error::Http(
        404,
        format!("Role with name {} does not exist.", python_repr(name)),
    )
}

pub async fn get_role(name: &str) -> Result<Value> {
    let mut conn = pool().await?.acquire().await?;
    let id = role_id(&mut conn, name)
        .await?
        .ok_or_else(|| not_found_role(name))?;
    Ok(role_json(name, &role_pairs(&mut conn, id).await?))
}

pub async fn get_roles(order_by: &str, limit: i64, offset: i64) -> Result<Value> {
    let order = ordering(order_by, &[("name", "name"), ("role_id", "id")])?;
    let mut conn = pool().await?.acquire().await?;
    let total: i64 = sqlx::query_scalar("select count(id) from ab_role")
        .fetch_one(&mut *conn)
        .await?;
    let rows: Vec<(i32, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select id, name from ab_role order by {order} offset $1 limit $2"
    )))
    .bind(offset)
    .bind(limit)
    .fetch_all(&mut *conn)
    .await?;
    let mut roles = Vec::with_capacity(rows.len());
    for (id, name) in rows {
        roles.push(role_json(&name, &role_pairs(&mut conn, id).await?));
    }
    Ok(json!({ "roles": roles, "total_entries": total }))
}

pub async fn get_permissions(order_by: &str, limit: i64, offset: i64) -> Result<Value> {
    let order = ordering(
        order_by,
        &[
            ("id", "pv.id"),
            ("action_id", "pv.permission_id"),
            ("resource_id", "pv.view_menu_id"),
        ],
    )?;
    let pool = pool().await?;
    let total: i64 = sqlx::query_scalar("select count(id) from ab_permission_view")
        .fetch_one(pool)
        .await?;
    let pairs: Vec<Pair> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select p.name, vm.name from ab_permission_view pv
           join ab_permission p on p.id = pv.permission_id
           join ab_view_menu vm on vm.id = pv.view_menu_id
          order by {order} offset $1 limit $2"
    )))
    .bind(offset)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(json!({
        "actions": pairs.iter().map(pair_json).collect::<Vec<_>>(),
        "total_entries": total,
    }))
}

/// `_check_action_and_resource`.
async fn check_pairs(conn: &mut PgConnection, pairs: &[Pair]) -> Result<()> {
    for (action, resource) in pairs {
        for (kind, table, name) in [
            ("action", "ab_permission", action),
            ("resource", "ab_view_menu", resource),
        ] {
            let found: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "select exists(select 1 from {table} where name = $1)"
            )))
            .bind(name)
            .fetch_one(&mut *conn)
            .await?;
            if !found {
                return Err(Error::Http(
                    400,
                    format!("The specified {kind}: {} was not found", python_repr(name)),
                ));
            }
        }
    }
    Ok(())
}

/// Gives the role the pair, creating the permission row when no role had it yet.
async fn grant(conn: &mut PgConnection, role: i32, (action, resource): &Pair) -> Result<()> {
    sqlx::query(
        "insert into ab_permission_view (id, permission_id, view_menu_id)
         select nextval('ab_permission_view_id_seq'), p.id, vm.id
           from ab_permission p, ab_view_menu vm
          where p.name = $1 and vm.name = $2
         on conflict do nothing",
    )
    .bind(action)
    .bind(resource)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "insert into ab_permission_view_role (id, permission_view_id, role_id)
         select nextval('ab_permission_view_role_id_seq'), pv.id, $3
           from ab_permission_view pv
           join ab_permission p on p.id = pv.permission_id
           join ab_view_menu vm on vm.id = pv.view_menu_id
          where p.name = $1 and vm.name = $2
         on conflict do nothing",
    )
    .bind(action)
    .bind(resource)
    .bind(role)
    .execute(conn)
    .await?;
    Ok(())
}

fn distinct(pairs: &[Pair]) -> Vec<&Pair> {
    let mut seen: Vec<&Pair> = Vec::new();
    for pair in pairs {
        if !seen.contains(&pair) {
            seen.push(pair);
        }
    }
    seen
}

pub async fn create_role(name: &str, pairs: &[Pair]) -> Result<Value> {
    let mut tx = pool().await?.begin().await?;
    let exists = || {
        Error::Http(
            409,
            format!(
                "Role with name {} already exists; please update with the PATCH endpoint",
                python_repr(name)
            ),
        )
    };
    if role_id(&mut tx, name).await?.is_some() {
        return Err(exists());
    }
    check_pairs(&mut tx, pairs).await?;
    let id: Option<i32> = sqlx::query_scalar(
        "insert into ab_role (id, name) values (nextval('ab_role_id_seq'), $1)
         on conflict do nothing returning id",
    )
    .bind(name)
    .fetch_optional(&mut *tx)
    .await?;
    // A concurrent create won.
    let id = id.ok_or_else(exists)?;
    for pair in distinct(pairs) {
        grant(&mut tx, id, pair).await?;
    }
    let response = role_json(name, &role_pairs(&mut tx, id).await?);
    tx.commit().await?;
    Ok(response)
}

/// `new_name` and `pairs` are `Some` when the request updates that field.
pub async fn patch_role(
    name: &str,
    new_name: Option<&str>,
    pairs: Option<&[Pair]>,
) -> Result<Value> {
    let mut tx = pool().await?.begin().await?;
    let id = role_id(&mut tx, name)
        .await?
        .ok_or_else(|| not_found_role(name))?;
    let mut response_pairs = role_pairs(&mut tx, id).await?;
    if let Some(pairs) = pairs {
        check_pairs(&mut tx, pairs).await?;
    }
    let mut response_name = name;
    if let Some(new_name) = new_name.filter(|new_name| *new_name != name) {
        if role_id(&mut tx, new_name).await?.is_some() {
            return Err(Error::Http(
                409,
                format!("Role with name {} already exists", python_repr(new_name)),
            ));
        }
        sqlx::query("update ab_role set name = $2 where id = $1")
            .bind(id)
            .bind(new_name)
            .execute(&mut *tx)
            .await
            .map_err(|_| {
                Error::Http(
                    500,
                    "Role was not renamed due to an unexpected error.".to_string(),
                )
            })?;
        response_name = new_name;
    }
    if let Some(pairs) = pairs {
        for pair in distinct(pairs) {
            if !response_pairs.contains(pair) {
                grant(&mut tx, id, pair).await?;
            }
        }
        for pair in response_pairs.iter().filter(|pair| !pairs.contains(pair)) {
            sqlx::query(
                "delete from ab_permission_view_role pvr
                  using ab_permission_view pv, ab_permission p, ab_view_menu vm
                  where pvr.role_id = $1 and pv.id = pvr.permission_view_id
                    and p.id = pv.permission_id and vm.id = pv.view_menu_id
                    and p.name = $2 and vm.name = $3",
            )
            .bind(id)
            .bind(&pair.0)
            .bind(&pair.1)
            .execute(&mut *tx)
            .await?;
        }
        // The response repeats the request's list, duplicates included.
        response_pairs = pairs.to_vec();
    }
    let response = role_json(response_name, &response_pairs);
    tx.commit().await?;
    Ok(response)
}

pub async fn delete_role(name: &str) -> Result<()> {
    let mut tx = pool().await?.begin().await?;
    let id = role_id(&mut tx, name)
        .await?
        .ok_or_else(|| not_found_role(name))?;
    for statement in [
        "delete from ab_permission_view_role where role_id = $1",
        "delete from ab_user_role where role_id = $1",
        "delete from ab_group_role where role_id = $1",
        "delete from ab_role where id = $1",
    ] {
        sqlx::query(statement).bind(id).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repr_ordering_and_datetimes_follow_the_reference() {
        assert_eq!(python_repr("a"), "'a'");
        assert_eq!(python_repr("it's"), "\"it's\"");
        assert_eq!(python_repr("'\"\\\n"), "'\\'\"\\\\\\n'");
        let allowed = [("name", "name"), ("role_id", "id")];
        assert_eq!(ordering("--role_id", &allowed).unwrap(), "id desc");
        assert!(matches!(ordering("id", &allowed), Err(Error::Http(400, _))));
        let moment =
            NaiveDateTime::parse_from_str("2026-01-02 03:04:05", "%Y-%m-%d %H:%M:%S").unwrap();
        assert_eq!(datetime(Some(moment)), "2026-01-02T03:04:05");
        assert_eq!(
            datetime(moment.with_nanosecond(7_000)),
            "2026-01-02T03:04:05.000007"
        );
    }
}
