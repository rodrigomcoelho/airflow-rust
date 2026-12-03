//! `GET /execution/assets/by-name|by-uri|by-alias` — the asset lookups the task runtime performs.
//!
//! Sources: `execution_api/routes/assets.py:28-60` (routes, messages, alias expansion) and
//! `datamodels/asset.py:27-33` (`AssetResponse`: name, uri, group, extra). The asset must be
//! declared by a DAG (`asset_active`).

use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

fn response(row: &sqlx::postgres::PgRow) -> Result<Value, sqlx::Error> {
    Ok(json!({
        "name": row.try_get::<String, _>("name")?,
        "uri": row.try_get::<String, _>("uri")?,
        "group": row.try_get::<String, _>("group")?,
        "extra": row.try_get::<Option<Value>, _>("extra")?,
    }))
}

/// `get_asset_by_name` (`routes/assets.py:37-47`): only an active asset resolves.
pub async fn by_name(pool: &PgPool, name: &str) -> Result<Value, ExecutionError> {
    let row = sqlx::query(
        r#"
        select a.name, a.uri, a."group", a.extra
          from asset a
          join asset_active aa on aa.name = a.name and aa.uri = a.uri
         where a.name = $1
         limit 1
        "#,
    )
    .bind(name)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(row) => Ok(response(&row)?),
        None => Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("Asset with name {name} not found"),
        }))),
    }
}

/// `get_asset_by_uri` (`routes/assets.py:50-60`).
pub async fn by_uri(pool: &PgPool, uri: &str) -> Result<Value, ExecutionError> {
    let row = sqlx::query(
        r#"
        select a.name, a.uri, a."group", a.extra
          from asset a
          join asset_active aa on aa.name = a.name and aa.uri = a.uri
         where a.uri = $1
         limit 1
        "#,
    )
    .bind(uri)
    .fetch_optional(pool)
    .await?;
    match row {
        Some(row) => Ok(response(&row)?),
        None => Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("Asset with URI {uri} not found"),
        }))),
    }
}

/// `get_assets_by_alias` (`routes/assets.py:63-70`): an unknown alias expands to an empty list.
pub async fn by_alias(pool: &PgPool, alias_name: &str) -> Result<Value, ExecutionError> {
    let rows = sqlx::query(
        r#"
        select a.name, a.uri, a."group", a.extra
          from asset a
          join asset_alias_asset al on al.asset_id = a.id
          join asset_alias aa on aa.id = al.alias_id
         where aa.name = $1
         order by a.id
        "#,
    )
    .bind(alias_name)
    .fetch_all(pool)
    .await?;
    let mut assets = Vec::with_capacity(rows.len());
    for row in &rows {
        assets.push(response(row)?);
    }
    Ok(Value::Array(assets))
}
