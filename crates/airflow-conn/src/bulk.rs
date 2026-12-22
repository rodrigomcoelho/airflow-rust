//! REST bulk writes for Pools, Variables and Connections (`services/public/{pools,variables,connections}.py`).
//!
//! Each request opens one transaction ([`begin_bulk`]) so an unhandled validation or database error
//! rolls back every action while a caught per-action HTTP error keeps the successes already recorded
//! (`BulkService.handle_request`). The route unit owns HTTP auth, audit and pydantic error framing.

use std::collections::BTreeSet;

use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};

use crate::port::{self, ConnectionBulkBody};

const MASK: &str = "***";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkOnExistence {
    Fail,
    Skip,
    Overwrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkOnNonExistence {
    Fail,
    Skip,
}

/// One `VariableBody` of a REST bulk action, with `model_fields_set` preserved for update actions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestVariableEntity {
    pub key: String,
    pub value: String,
    pub description: Option<Option<String>>,
    pub team_name: Option<Option<String>>,
}

/// One `PoolBody` of a REST bulk action; `None` means the body omitted the field
/// (`exclude_unset`), while `Some(None)` is an explicit null.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestPoolEntity {
    pub name: String,
    pub slots: i64,
    pub description: Option<Option<String>>,
    pub include_deferred: Option<bool>,
    pub team_name: Option<Option<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpError {
    pub error: String,
    pub status_code: Option<u16>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpResult {
    pub success: Vec<String>,
    pub errors: Vec<OpError>,
}

impl OpResult {
    fn push_error(&mut self, error: String, status_code: u16) {
        self.errors.push(OpError {
            error,
            status_code: Some(status_code),
        });
    }
}

#[derive(Debug)]
pub enum BulkFailure {
    /// A unique constraint violation: the global handler maps it to 409.
    UniqueViolation,
    /// A `RequestValidationError` raised inside a service loop: 422 and rollback.
    Validation(Vec<Value>),
    /// Any other database or encryption error: 500 and rollback.
    Database(String),
}

fn db_error(err: sqlx::Error) -> BulkFailure {
    if let Some(db) = err.as_database_error()
        && db.code().as_deref() == Some("23505")
    {
        return BulkFailure::UniqueViolation;
    }
    BulkFailure::Database(err.to_string())
}

fn enc_error(err: String) -> BulkFailure {
    BulkFailure::Database(err)
}

fn bulk_text(value: &Option<Option<String>>) -> Option<&str> {
    value.as_ref().and_then(|v| v.as_deref())
}

fn python_set(set: &BTreeSet<String>) -> String {
    let entries: Vec<String> = set.iter().map(|key| format!("'{key}'")).collect();
    format!("{{{}}}", entries.join(", "))
}

/// One transaction for a whole bulk request.
pub struct BulkDb {
    tx: Transaction<'static, Postgres>,
}

pub async fn begin_bulk() -> Result<BulkDb, BulkFailure> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| BulkFailure::Database("database unavailable".to_string()))?;
    let tx = pool.begin().await.map_err(db_error)?;
    Ok(BulkDb { tx })
}

impl BulkDb {
    pub async fn commit(self) -> Result<(), BulkFailure> {
        self.tx.commit().await.map_err(db_error)
    }

    async fn variable_exists(&mut self, key: &str) -> Result<bool, BulkFailure> {
        sqlx::query_scalar("select exists(select 1 from variable where key = $1)")
            .bind(key)
            .fetch_one(&mut *self.tx)
            .await
            .map_err(db_error)
    }

    async fn variable_plain(&mut self, key: &str) -> Result<Option<String>, BulkFailure> {
        let row = sqlx::query("select val, is_encrypted from variable where key = $1")
            .bind(key)
            .fetch_optional(&mut *self.tx)
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let stored: Option<String> = row.try_get("val").map_err(db_error)?;
        let encrypted: bool = row.try_get("is_encrypted").map_err(db_error)?;
        Ok(match (stored, encrypted) {
            (Some(value), true) => port::decrypt_to_string(&value),
            (value, false) => value,
            (None, true) => None,
        })
    }

    async fn upsert_variable(
        &mut self,
        key: &str,
        value: &str,
        description: Option<&str>,
    ) -> Result<(), BulkFailure> {
        let (stored, is_encrypted) = port::stored_value(value).map_err(enc_error)?;
        sqlx::query(
            r#"
            insert into variable (key, val, description, is_encrypted, team_name)
            values ($1, $2, $3, $4, null)
            on conflict (key) do update
               set val = excluded.val,
                   description = excluded.description,
                   is_encrypted = excluded.is_encrypted
            "#,
        )
        .bind(key)
        .bind(&stored)
        .bind(description)
        .bind(is_encrypted)
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }

    async fn update_variable(
        &mut self,
        key: &str,
        value: Option<&str>,
        description: Option<Option<&str>>,
        team_name: Option<Option<&str>>,
    ) -> Result<bool, BulkFailure> {
        let stored = match value {
            Some(value) => {
                let old = self.variable_plain(key).await?;
                let merged = port::restore_redacted_variable_value(key, value, old.as_deref());
                Some(port::stored_value(&merged).map_err(enc_error)?)
            }
            None => None,
        };
        let result = sqlx::query(
            "update variable
                set val = case when $4 then $2 else val end,
                    is_encrypted = case when $4 then $3 else is_encrypted end,
                    description = case when $5 then $6 else description end,
                    team_name = case when $7 then $8 else team_name end
              where key = $1",
        )
        .bind(key)
        .bind(stored.as_ref().map(|(stored, _)| stored.as_str()))
        .bind(stored.as_ref().map(|(_, encrypted)| *encrypted))
        .bind(stored.is_some())
        .bind(description.is_some())
        .bind(description.flatten())
        .bind(team_name.is_some())
        .bind(team_name.flatten())
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(result.rows_affected() > 0)
    }

    async fn delete_variable(&mut self, key: &str) -> Result<bool, BulkFailure> {
        let deleted = sqlx::query("delete from variable where key = $1")
            .bind(key)
            .execute(&mut *self.tx)
            .await
            .map_err(db_error)?
            .rows_affected();
        Ok(deleted > 0)
    }

    async fn connection_exists(&mut self, name: &str) -> Result<bool, BulkFailure> {
        sqlx::query_scalar("select exists(select 1 from connection where conn_id = $1)")
            .bind(name)
            .fetch_one(&mut *self.tx)
            .await
            .map_err(db_error)
    }

    async fn stored_password_plain(&mut self, name: &str) -> Result<Option<String>, BulkFailure> {
        let row = sqlx::query("select password, is_encrypted from connection where conn_id = $1")
            .bind(name)
            .fetch_optional(&mut *self.tx)
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let stored: Option<String> = row.try_get("password").map_err(db_error)?;
        let encrypted: bool = row.try_get("is_encrypted").map_err(db_error)?;
        match (stored, encrypted) {
            (Some(value), true) => port::decrypt_to_string(&value)
                .map(Some)
                .ok_or_else(|| {
                    BulkFailure::Database(
                        "Can't decrypt encrypted password, FERNET_KEY configuration is missing or invalid".to_string(),
                    )
                }),
            (value, false) => Ok(value),
            (None, true) => Ok(None),
        }
    }

    async fn stored_extra_plain(&mut self, name: &str) -> Result<Option<String>, BulkFailure> {
        let row =
            sqlx::query("select extra, is_extra_encrypted from connection where conn_id = $1")
                .bind(name)
                .fetch_optional(&mut *self.tx)
                .await
                .map_err(db_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let stored: Option<String> = row.try_get("extra").map_err(db_error)?;
        let encrypted: bool = row.try_get("is_extra_encrypted").map_err(db_error)?;
        match (stored, encrypted) {
            (Some(value), true) => port::decrypt_to_string(&value).map(Some).ok_or_else(|| {
                BulkFailure::Database(
                    "Can't decrypt encrypted extra, FERNET_KEY configuration is missing or invalid"
                        .to_string(),
                )
            }),
            (value, false) => Ok(value),
            (None, true) => Ok(None),
        }
    }

    async fn insert_connection(&mut self, body: &ConnectionBulkBody) -> Result<(), BulkFailure> {
        let password = body
            .password
            .as_ref()
            .and_then(|value| value.as_deref())
            .filter(|value| !value.is_empty());
        let (stored_password, is_encrypted) = match password {
            Some(value) => port::encrypt_stored(value).map_err(enc_error)?,
            None => (None, false),
        };
        let extra = body.extra.as_ref().and_then(|value| value.as_deref());
        let (stored_extra, is_extra_encrypted) = match extra.filter(|value| !value.is_empty()) {
            Some(value) => port::encrypt_stored(value).map_err(enc_error)?,
            None => (extra.map(str::to_string), false),
        };
        let port = body.port.flatten();
        sqlx::query(
            r#"
            insert into connection (conn_id, conn_type, description, host, login, schema, port,
                                    password, is_encrypted, extra, is_extra_encrypted, team_name)
            values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(&body.connection_id)
        .bind(&body.conn_type)
        .bind(bulk_text(&body.description))
        .bind(bulk_text(&body.host))
        .bind(bulk_text(&body.login))
        .bind(bulk_text(&body.schema))
        .bind(port)
        .bind(&stored_password)
        .bind(is_encrypted)
        .bind(&stored_extra)
        .bind(is_extra_encrypted)
        .bind(bulk_text(&body.team_name))
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }

    async fn overwrite_connection(&mut self, body: &ConnectionBulkBody) -> Result<(), BulkFailure> {
        let password = match &body.password {
            Some(Some(value)) if !value.is_empty() => {
                Some(port::encrypt_stored(value).map_err(enc_error)?)
            }
            _ => None,
        };
        let extra: Option<(Option<String>, bool)> = match &body.extra {
            Some(Some(value)) if !value.is_empty() => {
                Some(port::encrypt_stored(value).map_err(enc_error)?)
            }
            Some(_) => Some((None, false)),
            None => None,
        };
        sqlx::query(
            r#"
            update connection
               set conn_type = $2,
                   description = case when $3::bool then $4::text else description end,
                   host = case when $5::bool then $6::text else host end,
                   login = case when $7::bool then $8::text else login end,
                   schema = case when $9::bool then $10::text else schema end,
                   port = case when $11::bool then $12::int else port end,
                   password = case when $13::bool then $14::text else password end,
                   is_encrypted = case when $13::bool then $15::bool else is_encrypted end,
                   extra = case when $16::bool then $17::text else extra end,
                   is_extra_encrypted = case when $16::bool then $18::bool else is_extra_encrypted end,
                   team_name = case when $19::bool then $20::text else team_name end
             where conn_id = $1
            "#,
        )
        .bind(&body.connection_id)
        .bind(&body.conn_type)
        .bind(body.description.is_some())
        .bind(body.description.as_ref().and_then(|value| value.as_deref()))
        .bind(body.host.is_some())
        .bind(body.host.as_ref().and_then(|value| value.as_deref()))
        .bind(body.login.is_some())
        .bind(body.login.as_ref().and_then(|value| value.as_deref()))
        .bind(body.schema.is_some())
        .bind(body.schema.as_ref().and_then(|value| value.as_deref()))
        .bind(body.port.is_some())
        .bind(body.port.flatten())
        .bind(password.is_some())
        .bind(password.as_ref().and_then(|(text, _)| text.as_deref()))
        .bind(password.as_ref().is_some_and(|(_, encrypted)| *encrypted))
        .bind(extra.is_some())
        .bind(extra.as_ref().and_then(|(text, _)| text.as_deref()))
        .bind(extra.as_ref().is_some_and(|(_, encrypted)| *encrypted))
        .bind(body.team_name.is_some())
        .bind(body.team_name.as_ref().and_then(|value| value.as_deref()))
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }

    async fn update_connection(&mut self, body: &ConnectionBulkBody) -> Result<(), BulkFailure> {
        let name = body.connection_id.as_str();
        let password = match &body.password {
            Some(Some(value)) => {
                // The reference reads `orm_conn.password` for any non-null body password.
                let old = self.stored_password_plain(name).await?;
                if value.is_empty() {
                    None
                } else if value == MASK {
                    let merged = old.unwrap_or_default();
                    if merged.is_empty() {
                        None
                    } else {
                        Some(port::encrypt_stored(&merged).map_err(enc_error)?)
                    }
                } else {
                    Some(port::encrypt_stored(value).map_err(enc_error)?)
                }
            }
            _ => None,
        };
        let merged_extra = match &body.extra {
            Some(Some(value)) if !value.is_empty() => {
                let stored = self.stored_extra_plain(name).await?;
                Some(Some(
                    port::merge_masked_extra(value, stored.as_deref()).map_err(enc_error)?,
                ))
            }
            other => other.clone(),
        };
        let extra: Option<(Option<String>, bool)> = match &merged_extra {
            Some(Some(value)) if !value.is_empty() => {
                Some(port::encrypt_stored(value).map_err(enc_error)?)
            }
            Some(_) => Some((None, false)),
            None => None,
        };
        sqlx::query(
            r#"
            update connection
               set conn_type = $2,
                   description = case when $3::bool then $4::text else description end,
                   host = case when $5::bool then $6::text else host end,
                   login = case when $7::bool then $8::text else login end,
                   schema = case when $9::bool then $10::text else schema end,
                   port = case when $11::bool then $12::int else port end,
                   password = case when $13::bool then $14::text else password end,
                   is_encrypted = case when $13::bool then $15::bool else is_encrypted end,
                   extra = case when $16::bool then $17::text else extra end,
                   is_extra_encrypted = case when $16::bool then $18::bool else is_extra_encrypted end,
                   team_name = case when $19::bool then $20::text else team_name end
             where conn_id = $1
            "#,
        )
        .bind(name)
        .bind(&body.conn_type)
        .bind(body.description.is_some())
        .bind(body.description.as_ref().and_then(|value| value.as_deref()))
        .bind(body.host.is_some())
        .bind(body.host.as_ref().and_then(|value| value.as_deref()))
        .bind(body.login.is_some())
        .bind(body.login.as_ref().and_then(|value| value.as_deref()))
        .bind(body.schema.is_some())
        .bind(body.schema.as_ref().and_then(|value| value.as_deref()))
        .bind(body.port.is_some())
        .bind(body.port.flatten())
        .bind(password.is_some())
        .bind(password.as_ref().and_then(|(text, _)| text.as_deref()))
        .bind(password.as_ref().is_some_and(|(_, encrypted)| *encrypted))
        .bind(extra.is_some())
        .bind(extra.as_ref().and_then(|(text, _)| text.as_deref()))
        .bind(extra.as_ref().is_some_and(|(_, encrypted)| *encrypted))
        .bind(body.team_name.is_some())
        .bind(body.team_name.as_ref().and_then(|value| value.as_deref()))
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }

    async fn delete_connection(&mut self, name: &str) -> Result<bool, BulkFailure> {
        let deleted = sqlx::query("delete from connection where conn_id = $1")
            .bind(name)
            .execute(&mut *self.tx)
            .await
            .map_err(db_error)?
            .rows_affected();
        Ok(deleted > 0)
    }

    async fn pool_exists(&mut self, name: &str) -> Result<bool, BulkFailure> {
        sqlx::query_scalar("select exists(select 1 from slot_pool where pool = $1)")
            .bind(name)
            .fetch_one(&mut *self.tx)
            .await
            .map_err(db_error)
    }

    async fn insert_pool(&mut self, entity: &RestPoolEntity) -> Result<(), BulkFailure> {
        let slots =
            i32::try_from(entity.slots).map_err(|err| BulkFailure::Database(err.to_string()))?;
        sqlx::query(
            "insert into slot_pool (pool, slots, description, include_deferred, team_name)
             values ($1, $2, $3, $4, $5)",
        )
        .bind(&entity.name)
        .bind(slots)
        .bind(entity.description.clone().flatten())
        .bind(entity.include_deferred.unwrap_or(false))
        .bind(entity.team_name.clone().flatten())
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_pool(
        &mut self,
        name: &str,
        slots: Option<i64>,
        description: Option<Option<&str>>,
        include_deferred: Option<bool>,
        team_name: Option<Option<&str>>,
    ) -> Result<(), BulkFailure> {
        let slots = match slots {
            Some(value) => {
                Some(i32::try_from(value).map_err(|err| BulkFailure::Database(err.to_string()))?)
            }
            None => None,
        };
        sqlx::query(
            r#"
            update slot_pool
               set slots = coalesce($2::int, slots),
                   description = case when $3::bool then $4::text else description end,
                   include_deferred = coalesce($5::bool, include_deferred),
                   team_name = case when $6::bool then $7::text else team_name end
             where pool = $1
            "#,
        )
        .bind(name)
        .bind(slots)
        .bind(description.is_some())
        .bind(description.flatten())
        .bind(include_deferred)
        .bind(team_name.is_some())
        .bind(team_name.flatten())
        .execute(&mut *self.tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }

    async fn delete_pool(&mut self, name: &str) -> Result<bool, BulkFailure> {
        let deleted = sqlx::query("delete from slot_pool where pool = $1")
            .bind(name)
            .execute(&mut *self.tx)
            .await
            .map_err(db_error)?
            .rows_affected();
        Ok(deleted > 0)
    }
}

pub async fn bulk_create_variables(
    db: &mut BulkDb,
    entities: &[RestVariableEntity],
    on_existence: BulkOnExistence,
) -> Result<OpResult, BulkFailure> {
    let to_create: BTreeSet<String> = entities.iter().map(|entity| entity.key.clone()).collect();
    let mut matched = BTreeSet::new();
    for key in &to_create {
        if db.variable_exists(key).await? {
            matched.insert(key.clone());
        }
    }
    let mut result = OpResult::default();
    if on_existence == BulkOnExistence::Fail && !matched.is_empty() {
        result.push_error(
            format!(
                "The variables with these keys: {} already exist.",
                python_set(&matched)
            ),
            409,
        );
        return Ok(result);
    }
    let create_keys: BTreeSet<String> = match on_existence {
        BulkOnExistence::Skip => to_create.difference(&matched).cloned().collect(),
        _ => to_create,
    };
    for entity in entities {
        if !create_keys.contains(&entity.key) {
            continue;
        }
        let description = entity
            .description
            .as_ref()
            .and_then(|value| value.as_deref());
        db.upsert_variable(&entity.key, &entity.value, description)
            .await?;
        result.success.push(entity.key.clone());
    }
    Ok(result)
}

pub async fn bulk_update_variables(
    db: &mut BulkDb,
    entities: &[RestVariableEntity],
    update_mask: Option<&[String]>,
    on_non_existence: BulkOnNonExistence,
) -> Result<OpResult, BulkFailure> {
    let to_update: BTreeSet<String> = entities.iter().map(|entity| entity.key.clone()).collect();
    let mut existing = BTreeSet::new();
    for key in &to_update {
        if db.variable_exists(key).await? {
            existing.insert(key.clone());
        }
    }
    let missing: BTreeSet<String> = to_update.difference(&existing).cloned().collect();
    let mut result = OpResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.push_error(
            format!(
                "The variables with these keys: {} were not found.",
                python_set(&missing)
            ),
            404,
        );
        return Ok(result);
    }
    let update_keys: BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => to_update.clone(),
    };
    let mask_truthy = update_mask.is_some_and(|mask| !mask.is_empty());
    let mask = update_mask.unwrap_or_default();
    let applies = |field: &str| !mask_truthy || mask.iter().any(|item| item == field);
    for entity in entities {
        if !update_keys.contains(&entity.key) {
            continue;
        }
        // `existing_variables_dict[variable.key]` raises KeyError (500) if the key vanished.
        if !existing.contains(&entity.key) {
            return Err(BulkFailure::Database(format!("KeyError: {}", entity.key)));
        }
        // `Variable.update_orm_from_pydantic` -> `apply_patch_with_update_mask`: immutable `key`
        // in a truthy mask raises HTTPException 400, caught per action after earlier entities.
        if mask_truthy && mask.iter().any(|field| field == "key") {
            result.push_error(
                "Update not allowed: the following fields are immutable and cannot be modified: {'key'}"
                    .to_string(),
                400,
            );
            break;
        }
        let value = applies("value").then_some(entity.value.as_str());
        let description = if applies("description") {
            entity.description.as_ref().map(|value| value.as_deref())
        } else {
            None
        };
        let team_name = if applies("team_name") {
            entity.team_name.as_ref().map(|value| value.as_deref())
        } else {
            None
        };
        if !db
            .update_variable(&entity.key, value, description, team_name)
            .await?
        {
            return Err(BulkFailure::Database(format!("KeyError: {}", entity.key)));
        }
        result.success.push(entity.key.clone());
    }
    Ok(result)
}

pub async fn bulk_delete_variables(
    db: &mut BulkDb,
    keys: &[String],
    on_non_existence: BulkOnNonExistence,
) -> Result<OpResult, BulkFailure> {
    let to_delete: BTreeSet<String> = keys.iter().cloned().collect();
    let mut existing = BTreeSet::new();
    for key in &to_delete {
        if db.variable_exists(key).await? {
            existing.insert(key.clone());
        }
    }
    let missing: BTreeSet<String> = to_delete.difference(&existing).cloned().collect();
    let mut result = OpResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.push_error(
            format!(
                "The variables with these keys: {} were not found.",
                python_set(&missing)
            ),
            404,
        );
        return Ok(result);
    }
    let delete_keys: BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => to_delete,
    };
    for key in &delete_keys {
        if existing.contains(key) {
            db.delete_variable(key).await?;
            result.success.push(key.clone());
        }
    }
    Ok(result)
}

pub async fn bulk_create_connections(
    db: &mut BulkDb,
    entities: &[ConnectionBulkBody],
    on_existence: BulkOnExistence,
) -> Result<OpResult, BulkFailure> {
    let ids: BTreeSet<String> = entities
        .iter()
        .map(|entity| entity.connection_id.clone())
        .collect();
    let mut matched = BTreeSet::new();
    for id in &ids {
        if db.connection_exists(id).await? {
            matched.insert(id.clone());
        }
    }
    let mut result = OpResult::default();
    if on_existence == BulkOnExistence::Fail && !matched.is_empty() {
        result.push_error(
            format!(
                "The connections with these connection_ids: {} already exist.",
                python_set(&matched)
            ),
            409,
        );
        return Ok(result);
    }
    let create_ids: BTreeSet<String> = match on_existence {
        BulkOnExistence::Skip => ids.difference(&matched).cloned().collect(),
        _ => ids,
    };
    for entity in entities {
        if !create_ids.contains(&entity.connection_id) {
            continue;
        }
        if matched.contains(&entity.connection_id) {
            db.overwrite_connection(entity).await?;
        } else {
            db.insert_connection(entity).await?;
        }
        result.success.push(entity.connection_id.clone());
    }
    Ok(result)
}

pub async fn bulk_update_connections(
    db: &mut BulkDb,
    entities: &[ConnectionBulkBody],
    on_non_existence: BulkOnNonExistence,
) -> Result<OpResult, BulkFailure> {
    let ids: BTreeSet<String> = entities
        .iter()
        .map(|entity| entity.connection_id.clone())
        .collect();
    let mut existing = BTreeSet::new();
    for id in &ids {
        if db.connection_exists(id).await? {
            existing.insert(id.clone());
        }
    }
    let missing: BTreeSet<String> = ids.difference(&existing).cloned().collect();
    let mut result = OpResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.push_error(
            format!(
                "The connections with these connection_ids: {} were not found.",
                python_set(&missing)
            ),
            404,
        );
        return Ok(result);
    }
    let update_ids: BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => ids,
    };
    for entity in entities {
        if !update_ids.contains(&entity.connection_id) {
            continue;
        }
        if !existing.contains(&entity.connection_id) {
            result.errors.push(OpError {
                error: format!(
                    "[{{'type': 'value_error', 'loc': [], 'msg': 'Value error, The Connection with connection_id: `{}` was not found', 'input': {{'connection_id': '{}'}}, 'ctx': {{'error': {{}}}}}}]",
                    entity.connection_id, entity.connection_id
                ),
                status_code: None,
            });
            continue;
        }
        db.update_connection(entity).await?;
        result.success.push(entity.connection_id.clone());
    }
    Ok(result)
}

pub async fn bulk_delete_connections(
    db: &mut BulkDb,
    keys: &[String],
    on_non_existence: BulkOnNonExistence,
) -> Result<OpResult, BulkFailure> {
    let to_delete: BTreeSet<String> = keys.iter().cloned().collect();
    let mut existing = BTreeSet::new();
    for id in &to_delete {
        if db.connection_exists(id).await? {
            existing.insert(id.clone());
        }
    }
    let missing: BTreeSet<String> = to_delete.difference(&existing).cloned().collect();
    let mut result = OpResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.push_error(
            format!(
                "The connections with these connection_ids: {} were not found.",
                python_set(&missing)
            ),
            404,
        );
        return Ok(result);
    }
    let delete_ids: BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => to_delete,
    };
    for id in &delete_ids {
        if existing.contains(id) {
            db.delete_connection(id).await?;
            result.success.push(id.clone());
        }
    }
    Ok(result)
}

enum PoolUpdateIssue {
    /// Caught `HTTPException` inside the action loop.
    Http { detail: String, status_code: u16 },
    /// A `RequestValidationError` escaping the action loop: whole request 422 and rollback.
    Validation(Vec<Value>),
}

fn pool_base_validation(
    entity: &RestPoolEntity,
    update_mask: Option<&[String]>,
) -> Result<(), PoolUpdateIssue> {
    if entity.name == "default_pool" {
        let allowed = update_mask.is_some_and(|mask| {
            !mask.is_empty()
                && mask
                    .iter()
                    .all(|field| matches!(field.trim(), "slots" | "include_deferred"))
        });
        if !allowed {
            return Err(PoolUpdateIssue::Http {
                detail: "Only slots and included_deferred can be modified on Default Pool"
                    .to_string(),
                status_code: 400,
            });
        }
        return Ok(());
    }
    // `BasePool.model_validate(body_dict)`: `PoolBody.model_dump(include=model_fields_set,
    // by_alias=True)` always carries pool + slots; `include_deferred` is required on BasePool.
    if entity.include_deferred.is_none() {
        // `model_dump(by_alias=True)` emits field order, then the service pops `name` and sets
        // `pool`, which appends it last.
        let mut input = serde_json::Map::new();
        input.insert("slots".to_string(), serde_json::json!(entity.slots));
        if let Some(description) = &entity.description {
            input.insert(
                "description".to_string(),
                description.clone().map_or(Value::Null, Value::String),
            );
        }
        if let Some(team_name) = &entity.team_name {
            input.insert(
                "team_name".to_string(),
                team_name.clone().map_or(Value::Null, Value::String),
            );
        }
        input.insert("pool".to_string(), Value::String(entity.name.clone()));
        return Err(PoolUpdateIssue::Validation(vec![serde_json::json!({
            "type": "missing",
            "loc": ["include_deferred"],
            "msg": "Field required",
            "input": Value::Object(input),
            "url": "https://errors.pydantic.dev/2.14/v/missing",
        })]));
    }
    Ok(())
}

pub async fn bulk_create_pools(
    db: &mut BulkDb,
    entities: &[RestPoolEntity],
    on_existence: BulkOnExistence,
) -> Result<OpResult, BulkFailure> {
    let names: BTreeSet<String> = entities.iter().map(|entity| entity.name.clone()).collect();
    let mut matched = BTreeSet::new();
    for name in &names {
        if db.pool_exists(name).await? {
            matched.insert(name.clone());
        }
    }
    let mut result = OpResult::default();
    if on_existence == BulkOnExistence::Fail && !matched.is_empty() {
        result.push_error(
            format!(
                "The pools with these pool names: {} already exist.",
                python_set(&matched)
            ),
            409,
        );
        return Ok(result);
    }
    let create_names: BTreeSet<String> = match on_existence {
        BulkOnExistence::Skip => names.difference(&matched).cloned().collect(),
        _ => names,
    };
    for entity in entities {
        if !create_names.contains(&entity.name) {
            continue;
        }
        if matched.contains(&entity.name) {
            // `model_dump(exclude_unset=True)`: only request-present fields overwrite.
            let description = entity.description.clone();
            let team_name = entity.team_name.clone();
            db.update_pool(
                &entity.name,
                Some(entity.slots),
                description.as_ref().map(|value| value.as_deref()),
                entity.include_deferred,
                team_name.as_ref().map(|value| value.as_deref()),
            )
            .await?;
        } else {
            db.insert_pool(entity).await?;
        }
        result.success.push(entity.name.clone());
    }
    Ok(result)
}

pub async fn bulk_update_pools(
    db: &mut BulkDb,
    entities: &[RestPoolEntity],
    update_mask: Option<&[String]>,
    on_non_existence: BulkOnNonExistence,
) -> Result<OpResult, BulkFailure> {
    let names: BTreeSet<String> = entities.iter().map(|entity| entity.name.clone()).collect();
    let mut existing = BTreeSet::new();
    for name in &names {
        if db.pool_exists(name).await? {
            existing.insert(name.clone());
        }
    }
    let missing: BTreeSet<String> = names.difference(&existing).cloned().collect();
    let mut result = OpResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.push_error(
            format!(
                "The pools with these pool names: {} were not found.",
                python_set(&missing)
            ),
            404,
        );
        return Ok(result);
    }
    let update_names: BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => names,
    };
    let mask_truthy = update_mask.is_some_and(|mask| !mask.is_empty());
    let mask = update_mask.unwrap_or_default();
    let applies = |field: &str| !mask_truthy || mask.iter().any(|item| item == field);
    for entity in entities {
        if !update_names.contains(&entity.name) {
            continue;
        }
        if !existing.contains(&entity.name) {
            return Err(BulkFailure::Database(format!("KeyError: {}", entity.name)));
        }
        match pool_base_validation(entity, update_mask) {
            Ok(()) => {}
            Err(PoolUpdateIssue::Http {
                detail,
                status_code,
            }) => {
                result.push_error(detail, status_code);
                break;
            }
            Err(PoolUpdateIssue::Validation(errors)) => {
                return Err(BulkFailure::Validation(errors));
            }
        }
        // `apply_patch_with_update_mask` intersects fields_set with a truthy mask.
        let fields = |field: &str| applies(field);
        let slots = fields("slots").then_some(entity.slots);
        let description = if fields("description") {
            entity.description.as_ref().map(|value| value.as_deref())
        } else {
            None
        };
        let include_deferred = if fields("include_deferred") {
            entity.include_deferred
        } else {
            None
        };
        let team_name = if fields("team_name") {
            entity.team_name.as_ref().map(|value| value.as_deref())
        } else {
            None
        };
        db.update_pool(
            &entity.name,
            slots,
            description,
            include_deferred,
            team_name,
        )
        .await?;
        result.success.push(entity.name.clone());
    }
    Ok(result)
}

pub async fn bulk_delete_pools(
    db: &mut BulkDb,
    keys: &[String],
    on_non_existence: BulkOnNonExistence,
) -> Result<OpResult, BulkFailure> {
    let to_delete: BTreeSet<String> = keys.iter().cloned().collect();
    let mut existing = BTreeSet::new();
    for name in &to_delete {
        if db.pool_exists(name).await? {
            existing.insert(name.clone());
        }
    }
    let missing: BTreeSet<String> = to_delete.difference(&existing).cloned().collect();
    let mut result = OpResult::default();
    if to_delete.contains("default_pool") {
        result.push_error("Default Pool can't be deleted".to_string(), 400);
        return Ok(result);
    }
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.push_error(
            format!(
                "The pools with these pool names: {} were not found.",
                python_set(&missing)
            ),
            404,
        );
        return Ok(result);
    }
    for name in &existing {
        db.delete_pool(name).await?;
        result.success.push(name.clone());
    }
    Ok(result)
}
