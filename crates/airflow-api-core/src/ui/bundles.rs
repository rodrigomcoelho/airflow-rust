//! `/ui/api/dag_bundles*`: the Dag bundles list, detail and file reads (RT-28).
//!
//! Sources: `core_api/routes/public/dag_bundles.py:186-441` (`GET /dagBundles`,
//! `GET /dagBundles/{bundle_name}`, `GET /dagBundles/{bundle_name}/files`) and
//! `core_api/datamodels/dag_bundles.py:29-113`.
//!
//! Visibility copies `PermittedDagBundleFilter` (`core_api/security.py:397-423`): a bundle is
//! listed when it holds a Dag the caller may read, and a bundle holding no Dag row at all only for
//! a caller with the admin-by-default `All Import Errors` view. Import-error counts use the same
//! two-part authorization as `GET /importErrors` and stay `null` for a caller without the
//! `ImportError` read.
//!
//! `team_name` comes from `dag_bundle_team` only when `core.multi_team` is on, as
//! `dag_bundles.py:219-223,292-300` does; the readable-Dag set already carries the team scope.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};

use airflow_ui_api::QueryParams;
use airflow_ui_api::dto::bundles::{
    DagBundleCollection, DagBundleDetail, DagBundleFileCollection, DagBundleFileResponse,
    DagBundleResponse,
};

use crate::error::ApiError;

/// The `order_by` attributes of `GET /dagBundles` (`dag_bundles.py:201-206`), mapped to SQL.
const ORDER_FIELDS: &[(&str, &str)] = &[
    ("name", "b.name"),
    ("version", "b.version"),
    ("last_refreshed", "b.last_refreshed"),
    ("active", "b.active"),
];
const PRIMARY_KEY: &str = "b.name";
const MAX_SORT_PARAMS: usize = 10;

/// The query string of `GET /dagBundles`: pagination plus the four sortable attributes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct BundleListParams {
    pub limit: Option<i64>,
    pub offset: i64,
    pub order_by: Vec<String>,
}

impl BundleListParams {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let mut parsed = Self {
            limit: params
                .get_raw("limit")
                .map(|value| parse_non_negative("limit", value))
                .transpose()?,
            offset: params
                .get_raw("offset")
                .map(|value| parse_non_negative("offset", value))
                .transpose()?
                .unwrap_or(0),
            ..Self::default()
        };
        for (key, value) in params.iter() {
            match key {
                "limit" | "offset" => {}
                "order_by" => {
                    let name = value.strip_prefix('-').unwrap_or(value);
                    if !ORDER_FIELDS.iter().any(|(alias, _)| *alias == name) {
                        return Err(ApiError::BadRequest(format!(
                            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                        )));
                    }
                    parsed.order_by.push(value.to_string());
                }
                other => return Err(ApiError::Unsupported(other.to_string())),
            }
        }
        if parsed.order_by.len() > MAX_SORT_PARAMS {
            return Err(ApiError::BadRequest(format!(
                "Ordering with more than {MAX_SORT_PARAMS} parameters is not allowed. Provided: {:?}",
                parsed.order_by
            )));
        }
        Ok(parsed)
    }

    /// `GET /dagBundles/{bundle_name}/files` declares only `limit` and `offset`; FastAPI ignores
    /// every other query key (`order_by`, unknown filters), so the file listing does too.
    pub fn parse_files(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        Ok(Self {
            limit: params
                .get_raw("limit")
                .map(|value| parse_non_negative("limit", value))
                .transpose()?,
            offset: params
                .get_raw("offset")
                .map(|value| parse_non_negative("offset", value))
                .transpose()?
                .unwrap_or(0),
            order_by: Vec::new(),
        })
    }

    /// `limit` clamped by `[api] maximum_page_limit`, defaulting to `fallback_page_limit`.
    fn page_size(&self) -> i64 {
        let maximum = config_int("api", "maximum_page_limit", 100);
        let fallback = config_int("api", "fallback_page_limit", 50).min(maximum);
        self.limit.unwrap_or(fallback).min(maximum)
    }
}

/// `GET /dagBundles` for the `/dag_bundles` table.
pub async fn bundles(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
    can_read_import_errors: bool,
    all_import_errors: bool,
) -> Result<DagBundleCollection, ApiError> {
    let params = BundleListParams::parse(query)?;
    let pool = pool().await?;

    let total_entries = {
        let mut count: QueryBuilder<Postgres> =
            QueryBuilder::new("select count(*) from dag_bundle b where ");
        push_visible(&mut count, readable_dags, all_import_errors);
        count
            .build_query_scalar()
            .fetch_one(pool)
            .await
            .map_err(ApiError::from)?
    };

    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(
        "select b.name, b.active, b.version, b.last_refreshed from dag_bundle b where ",
    );
    push_visible(&mut select, readable_dags, all_import_errors);
    select.push(" order by ");
    for (index, (column, descending)) in order_terms(&params.order_by).iter().enumerate() {
        if index > 0 {
            select.push(", ");
        }
        select.push(*column);
        select.push(if *descending { " desc" } else { " asc" });
    }
    select.push(" limit ").push_bind(params.page_size());
    select.push(" offset ").push_bind(params.offset);
    let rows = select
        .build()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;

    let names: Vec<String> = rows.iter().map(|row| row.get("name")).collect();
    let counts = import_error_counts(
        pool,
        &names,
        readable_dags,
        can_read_import_errors,
        all_import_errors,
    )
    .await?;
    let team_names = bundle_team_names(pool, &names).await?;
    let bundles = rows
        .iter()
        .map(|row| bundle_response(row, &counts, &team_names))
        .collect();
    Ok(DagBundleCollection {
        dag_bundles: bundles,
        total_entries,
    })
}

/// `GET /dagBundles/{bundle_name}`: 404 when the caller may not see the bundle.
pub async fn bundle(
    bundle_name: &str,
    readable_dags: Option<&HashSet<String>>,
    can_read_import_errors: bool,
    all_import_errors: bool,
) -> Result<DagBundleDetail, ApiError> {
    let pool = pool().await?;
    let row = readable_bundle(pool, bundle_name, readable_dags, all_import_errors)
        .await?
        .ok_or_else(|| not_found(bundle_name))?;

    let dag_count = live_dag_count(pool, bundle_name, readable_dags).await?;
    let names = [bundle_name.to_string()];
    let counts = import_error_counts(
        pool,
        &names,
        readable_dags,
        can_read_import_errors,
        all_import_errors,
    )
    .await?;
    let team_names = bundle_team_names(pool, &names).await?;
    let response = bundle_response(&row, &counts, &team_names);
    Ok(DagBundleDetail {
        name: response.name,
        active: response.active,
        version: response.version,
        last_refreshed: response.last_refreshed,
        bundle_url: response.bundle_url,
        team_name: response.team_name,
        import_error_count: response.import_error_count,
        dag_count,
    })
}

/// `GET /dagBundles/{bundle_name}/files`: the parsed files, ordered by path.
pub async fn files(
    query: &str,
    bundle_name: &str,
    readable_dags: Option<&HashSet<String>>,
    can_read_import_errors: bool,
    all_import_errors: bool,
) -> Result<DagBundleFileCollection, ApiError> {
    let params = BundleListParams::parse_files(query)?;
    let pool = pool().await?;
    // A bundle the caller cannot see answers 404 rather than an empty file list.
    if readable_bundle(pool, bundle_name, readable_dags, all_import_errors)
        .await?
        .is_none()
    {
        return Err(not_found(bundle_name));
    }

    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(
        "select d.relative_fileloc, \
         count(case when d.is_stale = false then d.dag_id end) as dag_count, \
         max(d.last_parsed_time) as last_parsed_time, \
         max(case when d.is_stale = false then d.last_parse_duration end) as last_parse_duration \
         from dag d where d.bundle_name = ",
    );
    select.push_bind(bundle_name.to_string());
    select.push(" and d.relative_fileloc is not null");
    push_readable_dags(&mut select, readable_dags);
    select.push(" group by d.relative_fileloc");
    let rows = select
        .build()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;

    let mut files: HashMap<String, DagBundleFileResponse> = HashMap::new();
    for row in &rows {
        let relative_fileloc: String = row.get("relative_fileloc");
        files.insert(
            relative_fileloc.clone(),
            DagBundleFileResponse {
                relative_fileloc,
                dag_count: row.get("dag_count"),
                last_parsed_time: timestamp(row.get("last_parsed_time")),
                last_parse_duration: row.get("last_parse_duration"),
                // Permission unknown until below; zero would read as "nothing wrong".
                import_error_count: None,
            },
        );
    }

    let mut error_filenames: HashSet<String> = HashSet::new();
    if can_read_import_errors {
        for file in files.values_mut() {
            file.import_error_count = Some(0);
        }
        error_filenames = sqlx::query_scalar::<_, String>(
            "select filename from import_error where bundle_name = $1",
        )
        .bind(bundle_name)
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?
        .into_iter()
        .collect();
        for filename in &error_filenames {
            if let Some(file) = files.get_mut(filename) {
                // `import_error` holds one row per file, so this is 0 or 1.
                file.import_error_count = Some(1);
            }
        }
        let unregistered: Vec<String> = error_filenames
            .iter()
            .filter(|filename| !files.contains_key(*filename))
            .cloned()
            .collect();
        if !unregistered.is_empty() && all_import_errors {
            let files_with_any_dags: Vec<String> = sqlx::query_scalar(
                "select distinct relative_fileloc from dag \
                 where bundle_name = $1 and relative_fileloc is not null",
            )
            .bind(bundle_name)
            .fetch_all(pool)
            .await
            .map_err(ApiError::from)?;
            for filename in unregistered {
                if files_with_any_dags.contains(&filename) {
                    continue;
                }
                files.insert(
                    filename.clone(),
                    DagBundleFileResponse {
                        relative_fileloc: filename,
                        dag_count: 0,
                        last_parsed_time: None,
                        last_parse_duration: None,
                        import_error_count: Some(1),
                    },
                );
            }
        }
    }

    // A file with no live Dag and no error the caller can see is one the bundle no longer has.
    let mut ordered: Vec<DagBundleFileResponse> = files
        .into_iter()
        .filter(|(path, file)| file.dag_count > 0 || error_filenames.contains(path))
        .map(|(_, file)| file)
        .collect();
    ordered.sort_by(|left, right| left.relative_fileloc.cmp(&right.relative_fileloc));

    let total_entries = ordered.len() as i64;
    let start = usize::try_from(params.offset).unwrap_or(usize::MAX);
    let page_size = usize::try_from(params.page_size()).unwrap_or(usize::MAX);
    let end = start.saturating_add(page_size);
    let dag_bundle_files = ordered
        .into_iter()
        .skip(start)
        .take(end.saturating_sub(start))
        .collect();
    Ok(DagBundleFileCollection {
        dag_bundle_files,
        total_entries,
    })
}

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".into()))
}

/// The visible bundle row, or `None` when the name does not exist or is not readable.
async fn readable_bundle(
    pool: &PgPool,
    bundle_name: &str,
    readable_dags: Option<&HashSet<String>>,
    all_import_errors: bool,
) -> Result<Option<PgRow>, ApiError> {
    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(
        "select b.name, b.active, b.version, b.last_refreshed from dag_bundle b where b.name = ",
    );
    select.push_bind(bundle_name.to_string());
    select.push(" and ");
    push_visible(&mut select, readable_dags, all_import_errors);
    select
        .build()
        .fetch_optional(pool)
        .await
        .map_err(ApiError::from)
}

fn not_found(bundle_name: &str) -> ApiError {
    ApiError::Response {
        status: 404,
        message: format!("Dag bundle with name `{bundle_name}` was not found"),
    }
}

fn config_int(section: &str, key: &str, default: i64) -> i64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn parse_non_negative(field: &str, input: &str) -> Result<i64, ApiError> {
    match input.parse::<i64>() {
        Ok(value) if value >= 0 => Ok(value),
        Ok(_) => Err(ApiError::Invalid {
            field: field.to_string(),
            input: input.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        }),
        Err(_) => Err(ApiError::Invalid {
            field: field.to_string(),
            input: input.to_string(),
            message: "Input should be a valid integer, unable to parse string as an integer"
                .to_string(),
            kind: "int_parsing",
        }),
    }
}

/// `SortParam`: the requested terms, then the primary key with the first term's direction.
fn order_terms(order_by: &[String]) -> Vec<(&str, bool)> {
    let requested: Vec<String> = if order_by.is_empty() {
        vec!["name".to_string()]
    } else {
        order_by.to_vec()
    };
    let mut terms: Vec<(&str, bool)> = requested
        .iter()
        .map(|value| {
            let (name, descending) = match value.strip_prefix('-') {
                Some(name) => (name, true),
                None => (value.as_str(), false),
            };
            let column = ORDER_FIELDS
                .iter()
                .find(|(alias, _)| *alias == name)
                .map(|(_, column)| *column)
                .unwrap_or(PRIMARY_KEY);
            (column, descending)
        })
        .collect();
    if !terms.iter().any(|(column, _)| *column == PRIMARY_KEY) {
        let descending = terms.first().is_some_and(|(_, descending)| *descending);
        terms.push((PRIMARY_KEY, descending));
    }
    terms
}

/// `PermittedDagBundleFilter.to_orm`: the bundle holds a readable Dag, or has no Dag at all and
/// the caller may read import errors for it. `b` is the `dag_bundle` alias.
fn push_visible(
    builder: &mut QueryBuilder<Postgres>,
    readable_dags: Option<&HashSet<String>>,
    all_import_errors: bool,
) {
    builder.push("(exists (select 1 from dag vd where vd.bundle_name = b.name");
    if let Some(ids) = readable_dags {
        builder
            .push(" and vd.dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push(")");
    }
    builder.push(")");
    if all_import_errors {
        builder.push(" or not exists (select 1 from dag vd2 where vd2.bundle_name = b.name)");
    }
    builder.push(")");
}

/// The readable-Dag scope of the `dag` rows, `d` being the alias. `None` is the global read.
fn push_readable_dags(
    builder: &mut QueryBuilder<Postgres>,
    readable_dags: Option<&HashSet<String>>,
) {
    if let Some(ids) = readable_dags {
        builder
            .push(" and d.dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push(")");
    }
}

async fn live_dag_count(
    pool: &PgPool,
    bundle_name: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<i64, ApiError> {
    match readable_dags {
        None => sqlx::query_scalar(
            "select count(*) from dag d where d.bundle_name = $1 and d.is_stale = false",
        )
        .bind(bundle_name)
        .fetch_one(pool)
        .await
        .map_err(ApiError::from),
        Some(ids) => sqlx::query_scalar(
            "select count(*) from dag d where d.bundle_name = $1 and d.is_stale = false \
             and d.dag_id = any($2)",
        )
        .bind(bundle_name)
        .bind(ids.iter().cloned().collect::<Vec<_>>())
        .fetch_one(pool)
        .await
        .map_err(ApiError::from),
    }
}

/// The two-part `_import_error_counts` (`dag_bundles.py:53-150`); `None` without the read.
async fn import_error_counts(
    pool: &PgPool,
    bundle_names: &[String],
    readable_dags: Option<&HashSet<String>>,
    can_read_import_errors: bool,
    all_import_errors: bool,
) -> Result<Option<HashMap<String, i64>>, ApiError> {
    if !can_read_import_errors {
        return Ok(None);
    }
    if bundle_names.is_empty() {
        return Ok(Some(HashMap::new()));
    }
    let names = bundle_names.to_vec();

    // Errors in files where the caller can read a Dag: the file set is distinct, so a file with
    // several Dags still counts its single error once.
    let mut readable_files = QueryBuilder::<Postgres>::new(
        "select e.bundle_name, count(*) from import_error e join (select distinct d.relative_fileloc, \
         d.bundle_name from dag d where d.bundle_name = any(",
    );
    readable_files.push_bind(names.clone());
    readable_files.push(")");
    if let Some(ids) = readable_dags {
        readable_files
            .push(" and d.dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push(")");
    }
    readable_files.push(
        ") rf on rf.relative_fileloc = e.filename and rf.bundle_name = e.bundle_name \
         where e.bundle_name = any(",
    );
    readable_files.push_bind(names.clone());
    readable_files.push(") group by e.bundle_name");
    let mut counts: HashMap<String, i64> = readable_files
        .build()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?
        .iter()
        .map(|row| {
            (
                row.get::<String, _>("bundle_name"),
                row.get::<i64, _>("count"),
            )
        })
        .collect();

    if all_import_errors {
        let unregistered = sqlx::query(
            "select e.bundle_name, count(*) as count from import_error e \
             where e.bundle_name = any($1) \
             and not exists (select 1 from dag d \
                 where d.relative_fileloc = e.filename and d.bundle_name = e.bundle_name) \
             group by e.bundle_name",
        )
        .bind(names)
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;
        for row in &unregistered {
            let name: Option<String> = row.get("bundle_name");
            let Some(name) = name else { continue };
            *counts.entry(name).or_default() += row.get::<i64, _>("count");
        }
    }
    Ok(Some(counts))
}

fn bundle_response(
    row: &PgRow,
    counts: &Option<HashMap<String, i64>>,
    team_names: &HashMap<String, String>,
) -> DagBundleResponse {
    let name: String = row.get("name");
    DagBundleResponse {
        // shortcut: the reference signs and renders `signed_url_template` with the bundle version;
        // no native stack configures one, so both answer null. Upgrade when the parity stack adds
        // a bundle with a view URL.
        bundle_url: None,
        import_error_count: counts
            .as_ref()
            .map(|counts| counts.get(&name).copied().unwrap_or(0)),
        team_name: team_names.get(&name).cloned(),
        last_refreshed: timestamp(row.get("last_refreshed")),
        active: row.get("active"),
        version: row.get("version"),
        name,
    }
}

/// `DagBundleModel.get_team_names` (`models/dagbundle.py:159-170`), only in multi-team mode.
async fn bundle_team_names(
    pool: &PgPool,
    names: &[String],
) -> Result<HashMap<String, String>, ApiError> {
    if !airflow_config::multi_team() || names.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        "select dag_bundle_name, team_name from dag_bundle_team where dag_bundle_name = any($1)",
    )
    .bind(names.to_vec())
    .fetch_all(pool)
    .await
    .map_err(ApiError::from)?;
    Ok(rows
        .iter()
        .map(|row| {
            (
                row.get::<String, _>("dag_bundle_name"),
                row.get::<String, _>("team_name"),
            )
        })
        .collect())
}

/// Pydantic's UTC form: `2026-01-15T12:00:00Z`, or six fractional digits with microseconds.
fn timestamp(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|value| {
        let format = if value.timestamp_subsec_nanos() == 0 {
            SecondsFormat::Secs
        } else {
            SecondsFormat::Micros
        };
        value.to_rfc3339_opts(format, true)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_page_query() {
        let params =
            BundleListParams::parse("limit=25&offset=50&order_by=-last_refreshed&order_by=name")
                .unwrap();
        assert_eq!(params.limit, Some(25));
        assert_eq!(params.offset, 50);
        assert_eq!(params.order_by, ["-last_refreshed", "name"]);
    }

    #[test]
    fn rejects_unknown_or_disallowed_parameters() {
        assert!(matches!(
            BundleListParams::parse("limit=-1"),
            Err(ApiError::Invalid { .. })
        ));
        assert!(matches!(
            BundleListParams::parse("order_by=not_a_column"),
            Err(ApiError::BadRequest(_))
        ));
        assert!(matches!(
            BundleListParams::parse("dag_id=canary"),
            Err(ApiError::Unsupported(_))
        ));
    }

    #[test]
    fn file_queries_parse_only_limit_and_offset_and_ignore_undeclared_keys() {
        let params =
            BundleListParams::parse_files("limit=25&offset=50&order_by=not_a_column&dag_id=canary")
                .unwrap();
        assert_eq!(params.limit, Some(25));
        assert_eq!(params.offset, 50);
        assert!(params.order_by.is_empty());
        let defaults = BundleListParams::parse_files("order_by=bogus").unwrap();
        assert_eq!(defaults.limit, None);
        assert_eq!(defaults.offset, 0);
        assert!(matches!(
            BundleListParams::parse_files("limit=-1"),
            Err(ApiError::Invalid { .. })
        ));
        assert!(matches!(
            BundleListParams::parse_files("offset=x"),
            Err(ApiError::Invalid { .. })
        ));
        assert_eq!(
            BundleListParams::parse_files("limit=0").unwrap().limit,
            Some(0)
        );
    }

    #[test]
    fn the_default_sort_is_name_and_a_custom_sort_appends_the_primary_key() {
        assert_eq!(order_terms(&[]), [("b.name", false)]);
        assert_eq!(
            order_terms(&["-last_refreshed".to_string()]),
            [("b.last_refreshed", true), ("b.name", true)]
        );
        assert_eq!(
            order_terms(&["name".to_string(), "version".to_string()]),
            [("b.name", false), ("b.version", false)]
        );
    }
}
