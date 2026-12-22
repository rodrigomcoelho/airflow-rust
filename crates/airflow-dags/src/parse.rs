//! `PUT /api/v2/parseDagFile/{file_token}`.
//!
//! Sources: `core_api/routes/public/dag_parsing.py:29-44` (token payload and the priority
//! request), `core_api/security.py:231-297` (`requires_access_dag_from_file_token`, including the
//! `REPARSE_ALL` and import-error branch) and `models/dagbag.py:292-320` (the deterministic
//! `md5(f"{bundle_name}:{relative_fileloc}")` id).

use md5::{Digest, Md5};
use sqlx::PgPool;

pub struct Payload {
    pub bundle_name: Option<String>,
    pub relative_fileloc: String,
}

/// `URLSafeSerializer(secret).loads`; a bad signature is the route's 404 "File not found".
pub fn decode(secret: &str, token: &str) -> Option<Payload> {
    let secret = crate::dag_list::configured_secret(Some(secret))?;
    let (bundle_name, relative_fileloc) = crate::dag_list::file_token_loads(&secret, token)?;
    Some(Payload {
        bundle_name,
        relative_fileloc,
    })
}

/// `DagModel.relative_fileloc == payload["relative_fileloc"]` and the same bundle.
pub async fn dag_ids(pool: &PgPool, payload: &Payload) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "select dag_id from dag \
         where bundle_name is not distinct from $1 and relative_fileloc = $2",
    )
    .bind(&payload.bundle_name)
    .bind(&payload.relative_fileloc)
    .fetch_all(pool)
    .await
}

/// `ParseImportError` for the same bundle/file, the no-Dag branch of the auth dependency.
pub async fn has_import_error(pool: &PgPool, payload: &Payload) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "select exists (select 1 from import_error \
         where bundle_name is not distinct from $1 and filename = $2)",
    )
    .bind(&payload.bundle_name)
    .bind(&payload.relative_fileloc)
    .fetch_one(pool)
    .await
}

/// `generate_md5_hash`: `md5(f"{bundle_name}:{relative_fileloc}")`, with Python's `None` spelling.
fn request_id(payload: &Payload) -> String {
    let bundle = payload.bundle_name.as_deref().unwrap_or("None");
    let digest = Md5::digest(format!("{bundle}:{}", payload.relative_fileloc));
    digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
}

pub async fn insert(pool: &PgPool, payload: &Payload) -> Result<(), sqlx::Error> {
    // `DagPriorityParsingRequest` insert plus a Postgres notification that wakes the dag-processor
    // loop early; the loop still polls the table, so the notification is only a wake hint.
    let mut transaction = pool.begin().await?;
    sqlx::query(
        "insert into dag_priority_parsing_request (id, bundle_name, relative_fileloc) \
         values ($1, $2, $3)",
    )
    .bind(request_id(payload))
    .bind(&payload.bundle_name)
    .bind(&payload.relative_fileloc)
    .execute(&mut *transaction)
    .await?;
    sqlx::query("select pg_notify('airflow_dagproc_priority', '')")
        .execute(&mut *transaction)
        .await?;
    transaction.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_request_id_is_the_python_md5() {
        let payload = Payload {
            bundle_name: Some("dags-folder".to_string()),
            relative_fileloc: "canary.py".to_string(),
        };
        assert_eq!(request_id(&payload), "81c9a91227029a68abc5ae6a1f665eac");
        let payload = Payload {
            bundle_name: None,
            relative_fileloc: "canary.py".to_string(),
        };
        assert_eq!(request_id(&payload), "0b358c6bbce3bd841b5726d796d5a492");
    }

    #[test]
    fn an_unconfigured_secret_never_verifies_a_file_token() {
        let token = crate::dag_list::file_token("real-secret", "dags-folder", "canary.py");
        assert!(decode("real-secret", &token).is_some());
        assert!(decode("", &token).is_none());
        assert!(decode("{SECRET_KEY}", &token).is_none());
    }
}
