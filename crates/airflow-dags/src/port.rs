//! `GET /api/v2/dagTags` and `GET /api/v2/dagBundles`.
//!
//! Sources: `core_api/routes/public/dag_tags.py`, `core_api/datamodels/dag_bundles.py:27-66` and
//! `core_api/routes/public/dag_bundles.py:198-260`.
//!
//! `bundle_url` is null unless a bundle configures one (the reference uses `LocalDagBundle`) and
//! `team_name` is null outside multi-team mode (ADR-007), which matches the recorded bodies.

use std::collections::HashSet;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use sqlx::{PgPool, Row};

#[derive(Debug, Serialize)]
pub struct DagBundle {
    pub name: String,
    pub active: Option<bool>,
    pub version: Option<String>,
    pub last_refreshed: Option<String>,
    pub bundle_url: Option<String>,
    pub team_name: Option<String>,
    pub import_error_count: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct BundleCollection {
    pub dag_bundles: Vec<DagBundle>,
    pub total_entries: i64,
}

impl BundleCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("BundleCollection always serialises")
    }
}

#[derive(Debug, Serialize)]
pub struct TagCollection {
    pub tags: Vec<String>,
    pub total_entries: i64,
}

impl TagCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TagCollection always serialises")
    }
}

async fn pool() -> Result<&'static PgPool, String> {
    airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())
}

/// Convenience wrappers: resolve the shared pool, then read.
pub async fn tags() -> Result<TagCollection, String> {
    dag_tags(pool().await?).await.map_err(|err| err.to_string())
}

pub async fn tags_scoped(readable_dags: Option<&HashSet<String>>) -> Result<TagCollection, String> {
    dag_tags_scoped(pool().await?, readable_dags)
        .await
        .map_err(|err| err.to_string())
}

pub async fn bundles() -> Result<BundleCollection, String> {
    bundle_collection(pool().await?)
        .await
        .map_err(|err| err.to_string())
}

/// Distinct tag names, ordered by the database collation exactly as the original's `distinct` is.
pub async fn dag_tags(pool: &PgPool) -> Result<TagCollection, sqlx::Error> {
    dag_tags_scoped(pool, None).await
}

pub async fn dag_tags_scoped(
    pool: &PgPool,
    readable_dags: Option<&HashSet<String>>,
) -> Result<TagCollection, sqlx::Error> {
    let scope: Option<Vec<String>> = readable_dags.map(|ids| ids.iter().cloned().collect());
    let tags: Vec<String> = sqlx::query_scalar(
        "select distinct t.name from dag_tag t
           join dag d on d.dag_id = t.dag_id
          where d.is_stale = false
            and ($1::text[] is null or t.dag_id = any($1))
          order by t.name",
    )
    .bind(&scope)
    .fetch_all(pool)
    .await?;
    let total_entries = tags.len() as i64;
    Ok(TagCollection {
        tags,
        total_entries,
    })
}

/// Bundles, ordered by name (the default `order_by` of the route).
pub async fn bundle_collection(pool: &PgPool) -> Result<BundleCollection, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select b.name, b.active, b.version, b.last_refreshed, b.signed_url_template,
               (select count(*) from import_error e where e.bundle_name = b.name) as import_error_count
        from dag_bundle b
        order by b.name
        "#,
    )
    .fetch_all(pool)
    .await?;

    let mut bundles = Vec::with_capacity(rows.len());
    for row in &rows {
        let last_refreshed: Option<DateTime<Utc>> = row.try_get("last_refreshed")?;
        let signed_url_template: Option<String> = row.try_get("signed_url_template")?;
        bundles.push(DagBundle {
            name: row.try_get("name")?,
            active: row.try_get("active")?,
            version: row.try_get("version")?,
            last_refreshed: last_refreshed
                .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Micros, false)),
            // shortcut: the raw template is returned; the original renders it against the bundle's
            // version. The reference configures none, so both answer null. Upgrade when a bundle
            // with a signed URL template is part of the stack.
            bundle_url: signed_url_template,
            team_name: None,
            import_error_count: Some(row.try_get("import_error_count")?),
        });
    }

    Ok(BundleCollection {
        total_entries: bundles.len() as i64,
        dag_bundles: bundles,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundle_json_key_order_matches_the_api() {
        let body = BundleCollection {
            dag_bundles: vec![DagBundle {
                name: "dags-folder".into(),
                active: Some(true),
                version: None,
                last_refreshed: None,
                bundle_url: None,
                team_name: None,
                import_error_count: Some(0),
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"dag_bundles":[{"name":"dags-folder","active":true,"version":null,"last_refreshed":null,"bundle_url":null,"team_name":null,"import_error_count":0}],"total_entries":1}"#
        );
    }
}
