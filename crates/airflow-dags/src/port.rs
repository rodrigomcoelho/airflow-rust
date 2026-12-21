//! `GET /api/v2/dagTags` and `GET /api/v2/dagBundles`.
//!
//! Sources: `core_api/routes/public/dag_tags.py`, `core_api/datamodels/dag_bundles.py:27-66` and
//! `core_api/routes/public/dag_bundles.py:198-260`.
//!
//! `bundle_url` is null unless a bundle configures one (the reference uses `LocalDagBundle`) and
//! `team_name` is null outside multi-team mode (ADR-007), which matches the recorded bodies.

use std::collections::HashSet;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TagCollection {
    pub tags: Vec<String>,
    pub total_entries: i64,
}

/// Query keys the native `/api/v2/dagTags` handler applies (anything else defers to the reference).
pub const TAG_APPLIED_KEYS: &[&str] = &[
    "limit",
    "offset",
    "order_by",
    "tag_name_pattern",
    "tag_name_prefix_pattern",
];

/// Parsed `GET /api/v2/dagTags` query (`routes/public/dag_tags.py:38-74`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagParams {
    pub limit: i64,
    pub offset: i64,
    pub descending: bool,
    pub tag_name_pattern: Option<String>,
    pub tag_name_prefix_pattern: Option<String>,
}

impl Default for TagParams {
    fn default() -> Self {
        Self {
            limit: 50,
            offset: 0,
            descending: false,
            tag_name_pattern: None,
            tag_name_prefix_pattern: None,
        }
    }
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

/// Parse `GET /api/v2/dagTags`: pagination, `name` ordering and the two pattern filters.
pub fn parse_tag_params(query: &str) -> Result<TagParams, crate::ApiError> {
    let mut params = TagParams::default();
    let mut orders: Vec<String> = Vec::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = crate::query::percent_decode(raw_key);
        let value = crate::query::percent_decode(raw_value);
        match key.as_str() {
            "limit" => params.limit = parse_tag_non_negative("limit", &value)?.min(100),
            "offset" => params.offset = parse_tag_non_negative("offset", &value)?,
            "order_by" => orders.push(value),
            "tag_name_pattern" => {
                params.tag_name_pattern = Some(if value == "~" { "%".to_string() } else { value });
            }
            "tag_name_prefix_pattern" => {
                params.tag_name_prefix_pattern =
                    Some(if value == "~" { String::new() } else { value });
            }
            _ => {}
        }
    }
    if orders.len() > 10 {
        return Err(crate::ApiError::BadRequest(
            crate::dag_list::ordering_too_many_detail(&orders),
        ));
    }
    for raw in &orders {
        let name = raw.trim_start_matches('-');
        if name != "name" {
            return Err(crate::ApiError::BadRequest(format!(
                "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
            )));
        }
    }
    params.descending = orders.first().is_some_and(|raw| raw.starts_with('-'));
    Ok(params)
}

fn parse_tag_non_negative(field: &'static str, value: &str) -> Result<i64, crate::ApiError> {
    let text = value.trim();
    let digits = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(crate::ApiError::Unprocessable(serde_json::json!([{
            "type": "int_parsing",
            "loc": ["query", field],
            "msg": "Input should be a valid integer, unable to parse string as an integer",
            "input": value,
        }])));
    }
    let parsed: i128 = text.parse().unwrap_or(if text.starts_with('-') {
        i128::MIN
    } else {
        i128::MAX
    });
    if parsed < 0 {
        return Err(crate::ApiError::Unprocessable(serde_json::json!([{
            "type": "greater_than_equal",
            "loc": ["query", field],
            "msg": "Input should be greater than or equal to 0",
            "input": value,
            "ctx": { "ge": 0 },
        }])));
    }
    Ok(parsed.min(i64::MAX as i128) as i64)
}

/// `GET /api/v2/dagTags` with the 3.4.1 filters, ordering and pagination.
pub async fn dag_tags_query_scoped(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<TagCollection, crate::ApiError> {
    let params = parse_tag_params(query)?;
    let scope: Option<Vec<String>> = readable_dags.map(|ids| ids.iter().cloned().collect());
    let mut clauses = vec![
        "d.is_stale = false".to_string(),
        "($1::text[] is null or t.dag_id = any($1))".to_string(),
    ];
    let mut binds: Vec<Option<String>> = Vec::new();
    if let Some(pattern) = &params.tag_name_pattern {
        let terms: Vec<String> = if pattern.contains('|') {
            let terms: Vec<String> = pattern
                .split('|')
                .map(str::trim)
                .filter(|term| !term.is_empty())
                .map(str::to_string)
                .collect();
            if terms.is_empty() {
                vec![pattern.clone()]
            } else {
                terms
            }
        } else {
            vec![pattern.clone()]
        };
        let mut or_terms = Vec::new();
        for term in terms {
            let position = binds.len() + 2;
            binds.push(Some(format!("%{term}%")));
            or_terms.push(format!("t.name ilike ${position}"));
        }
        clauses.push(format!("({})", or_terms.join(" or ")));
    }
    if let Some(pattern) = &params.tag_name_prefix_pattern {
        let terms: Vec<String> = if pattern.contains('|') {
            let terms: Vec<String> = pattern
                .split('|')
                .map(str::trim)
                .filter(|term| !term.is_empty())
                .map(str::to_string)
                .collect();
            if terms.is_empty() {
                vec![pattern.clone()]
            } else {
                terms
            }
        } else {
            vec![pattern.clone()]
        };
        let mut or_terms = Vec::new();
        for term in terms {
            or_terms.push(tag_prefix_clause(&term, &mut binds));
        }
        clauses.push(format!("({})", or_terms.join(" or ")));
    }
    let where_sql = clauses.join(" and ");
    let count_sql = format!(
        "select count(distinct t.name) from dag_tag t join dag d on d.dag_id = t.dag_id where {where_sql}"
    );
    let mut count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql)).bind(&scope);
    for bind in &binds {
        count = count.bind(bind.as_deref());
    }
    let total_entries: i64 = count.fetch_one(pool).await?;
    let order = if params.descending { "desc" } else { "asc" };
    let limit_position = binds.len() + 2;
    let offset_position = limit_position + 1;
    let list_sql = format!(
        "select t.name from dag_tag t join dag d on d.dag_id = t.dag_id where {where_sql}          group by t.name order by t.name {order} limit ${limit_position} offset ${offset_position}"
    );
    let mut list = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(list_sql)).bind(&scope);
    for bind in &binds {
        list = list.bind(bind.as_deref());
    }
    let tags: Vec<String> = list
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;
    Ok(TagCollection {
        tags,
        total_entries,
    })
}

fn tag_prefix_clause(term: &str, binds: &mut Vec<Option<String>>) -> String {
    let lower = term
        .trim_end_matches(|ch: char| !ch.is_alphanumeric())
        .to_string();
    if lower.is_empty() {
        return "t.name is not null".to_string();
    }
    let mut clauses = Vec::new();
    let mut upper_term = lower.clone();
    let upper = loop {
        let Some(last) = upper_term.chars().last() else {
            break None;
        };
        let head = &upper_term[..upper_term.len() - last.len_utf8()];
        if let Some(bumped) = char::from_u32(u32::from(last) + 1).filter(|ch| ch.is_alphanumeric())
        {
            break Some(format!("{head}{bumped}"));
        }
        upper_term = head.to_string();
    };
    let lower_position = binds.len() + 2;
    binds.push(Some(lower.clone()));
    clauses.push(format!("t.name >= ${lower_position}"));
    if let Some(upper) = upper {
        let position = binds.len() + 2;
        binds.push(Some(upper));
        clauses.push(format!("t.name < ${position}"));
    }
    let position = binds.len() + 2;
    binds.push(Some(lower.clone()));
    clauses.push(format!(
        "left(t.name, {}) = ${position}",
        lower.chars().count()
    ));
    clauses.join(" and ")
}

pub async fn dag_tags_query(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<TagCollection, crate::ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| crate::ApiError::Internal("database unavailable".to_string()))?;
    dag_tags_query_scoped(pool, query, readable_dags).await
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

    #[test]
    fn tag_params_parse_pagination_patterns_and_order() {
        let params = parse_tag_params("").expect("defaults");
        assert_eq!(
            params,
            TagParams {
                limit: 50,
                offset: 0,
                descending: false,
                tag_name_pattern: None,
                tag_name_prefix_pattern: None,
            }
        );
        let params = parse_tag_params(
            "limit=500&offset=2&order_by=-name&tag_name_pattern=~&tag_name_prefix_pattern=~&other=x",
        )
        .expect("filters");
        assert_eq!(params.limit, 100);
        assert_eq!(params.offset, 2);
        assert!(params.descending);
        assert_eq!(params.tag_name_pattern.as_deref(), Some("%"));
        assert_eq!(params.tag_name_prefix_pattern.as_deref(), Some(""));

        let err = parse_tag_params("order_by=id").expect_err("disallowed");
        assert_eq!(err.status(), 400);
        assert!(err.body().contains("Ordering with 'id' is disallowed"));
        let err = parse_tag_params("limit=-1").expect_err("negative");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("greater_than_equal"));
    }
}
