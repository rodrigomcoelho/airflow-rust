//! `/ui/api/dag_bundles*`: the Dag bundles list, detail and file reads (RT-28).
//!
//! Sources: `core_api/routes/public/dag_bundles.py:186-441` (`GET /dagBundles`,
//! `GET /dagBundles/{bundle_name}`, `GET /dagBundles/{bundle_name}/files`),
//! `core_api/routes/ui/dag_bundles.py` (`GET /ui/dagBundles/count`) and
//! `core_api/datamodels/dag_bundles.py:29-113` of Apache Airflow 3.4.1.
//!
//! Visibility copies `PermittedDagBundleFilter` (`core_api/security.py`): in multi-team mode a
//! Simple caller sees the bundles of its teams plus team-less bundles; outside multi-team mode
//! `requires_access_dag_bundles` decides the unitary view and no filter applies. A bundle is
//! authorized as a whole, so its files and counts cover every Dag and import error in it,
//! regardless of per-Dag readability or import-error permissions.
//!
//! `team_name` comes from `dag_bundle_team` only when `core.multi_team` is on, as
//! `dag_bundles.py:219-223,292-300` does.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};

use airflow_dags::bundle_links::BundleLinks;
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
    bundle_teams: Option<&HashSet<Option<String>>>,
) -> Result<DagBundleCollection, ApiError> {
    let params = BundleListParams::parse(query)?;
    let pool = pool().await?;

    let total_entries = {
        let mut count: QueryBuilder<Postgres> =
            QueryBuilder::new("select count(*) from dag_bundle b where ");
        push_visible(&mut count, bundle_teams);
        count
            .build_query_scalar()
            .fetch_one(pool)
            .await
            .map_err(ApiError::from)?
    };

    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(
        "select b.name, b.active, b.version, b.last_refreshed from dag_bundle b where ",
    );
    push_visible(&mut select, bundle_teams);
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
    let counts = import_error_counts(pool, &names).await?;
    let team_names = bundle_team_names(pool, &names).await?;
    let mut bundles: Vec<DagBundleResponse> = rows
        .iter()
        .map(|row| bundle_response(row, &counts, &team_names))
        .collect();
    let links = BundleLinks::load(pool, names.iter().map(String::as_str).collect())
        .await
        .map_err(ApiError::from)?;
    for bundle in &mut bundles {
        bundle.bundle_url = links
            .url(Some(&bundle.name), bundle.version.as_deref())
            .await
            .map_err(ApiError::from)?;
    }
    Ok(DagBundleCollection {
        dag_bundles: bundles,
        total_entries,
    })
}

/// `GET /dagBundles/{bundle_name}`: 404 when the bundle does not exist or is outside the caller's
/// team scope.
pub async fn bundle(
    bundle_name: &str,
    bundle_teams: Option<&HashSet<Option<String>>>,
) -> Result<DagBundleDetail, ApiError> {
    let pool = pool().await?;
    let row = readable_bundle(pool, bundle_name, bundle_teams)
        .await?
        .ok_or_else(|| not_found(bundle_name))?;

    let dag_count = live_dag_count(pool, bundle_name).await?;
    let names = [bundle_name.to_string()];
    let counts = import_error_counts(pool, &names).await?;
    let team_names = bundle_team_names(pool, &names).await?;
    let response = bundle_response(&row, &counts, &team_names);
    let links = BundleLinks::load(pool, vec![bundle_name])
        .await
        .map_err(ApiError::from)?;
    let bundle_url = links
        .url(Some(bundle_name), response.version.as_deref())
        .await
        .map_err(ApiError::from)?;
    Ok(DagBundleDetail {
        name: response.name,
        active: response.active,
        version: response.version,
        last_refreshed: response.last_refreshed,
        bundle_url,
        team_name: response.team_name,
        import_error_count: response.import_error_count,
        dag_count,
    })
}

/// `GET /dagBundles/{bundle_name}/files`: the parsed files, ordered by path.
pub async fn files(
    query: &str,
    bundle_name: &str,
    bundle_teams: Option<&HashSet<Option<String>>>,
) -> Result<DagBundleFileCollection, ApiError> {
    let params = BundleListParams::parse_files(query)?;
    let pool = pool().await?;
    // A bundle the caller cannot see answers 404 rather than an empty file list.
    if readable_bundle(pool, bundle_name, bundle_teams)
        .await?
        .is_none()
    {
        return Err(not_found(bundle_name));
    }

    let rows = sqlx::query(
        "select d.relative_fileloc, \
         count(case when d.is_stale = false then d.dag_id end) as dag_count, \
         max(d.last_parsed_time) as last_parsed_time, \
         max(case when d.is_stale = false then d.last_parse_duration end) as last_parse_duration \
         from dag d where d.bundle_name = $1 and d.relative_fileloc is not null \
         group by d.relative_fileloc",
    )
    .bind(bundle_name)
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
                import_error_count: 0,
            },
        );
    }

    let error_filenames: HashSet<String> = sqlx::query_scalar::<_, Option<String>>(
        "select filename from import_error where bundle_name = $1",
    )
    .bind(bundle_name)
    .fetch_all(pool)
    .await
    .map_err(ApiError::from)?
    .into_iter()
    .flatten()
    .collect();
    for filename in &error_filenames {
        match files.get_mut(filename) {
            Some(file) => file.import_error_count = 1,
            None => {
                files.insert(
                    filename.clone(),
                    DagBundleFileResponse {
                        relative_fileloc: filename.clone(),
                        dag_count: 0,
                        last_parsed_time: None,
                        last_parse_duration: None,
                        import_error_count: 1,
                    },
                );
            }
        }
    }

    // A file with no live Dag and no error is one the bundle no longer has.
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

/// `GET /ui/dagBundles/count` (`routes/ui/dag_bundles.py:39-80`): the number of bundles holding a
/// Dag or an import error the caller may read. `readable_dags` is already team-narrowed;
/// `all_import_errors` adds error-only bundles for holders of `IMPORT_ERRORS_ALL`.
pub async fn count(
    readable_dags: Option<&HashSet<String>>,
    all_import_errors: bool,
) -> Result<i64, ApiError> {
    let pool = pool().await?;
    let mut query: QueryBuilder<Postgres> =
        QueryBuilder::new("select distinct d.bundle_name from dag d where true");
    if let Some(ids) = readable_dags {
        query
            .push(" and d.dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push(")");
    }
    let mut names: HashSet<String> = query
        .build_query_scalar()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?
        .into_iter()
        .collect();
    if all_import_errors {
        let dagless: Vec<String> = sqlx::query_scalar(
            "select distinct e.bundle_name from import_error e \
             where e.bundle_name is not null \
               and not exists (select 1 from dag d \
                               where d.bundle_name = e.bundle_name \
                                 and d.relative_fileloc = e.filename)",
        )
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;
        names.extend(dagless);
    }
    Ok(names.len() as i64)
}

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".into()))
}

/// The visible bundle row, or `None` when the name does not exist or is outside the team scope.
async fn readable_bundle(
    pool: &PgPool,
    bundle_name: &str,
    bundle_teams: Option<&HashSet<Option<String>>>,
) -> Result<Option<PgRow>, ApiError> {
    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(
        "select b.name, b.active, b.version, b.last_refreshed from dag_bundle b where b.name = ",
    );
    select.push_bind(bundle_name.to_string());
    select.push(" and ");
    push_visible(&mut select, bundle_teams);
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

/// `PermittedDagBundleFilter.to_orm` (`security.py:404-424`): a team-restricted caller sees the
/// bundles of its allowed teams plus team-less bundles when the scope contains `None`. `None` is
/// the unfiltered admin/non-multi-team view. `b` is the `dag_bundle` alias.
fn push_visible(
    builder: &mut QueryBuilder<Postgres>,
    bundle_teams: Option<&HashSet<Option<String>>>,
) {
    let Some(teams) = bundle_teams else {
        builder.push("true");
        return;
    };
    builder.push("(");
    let named: Vec<String> = teams.iter().flatten().cloned().collect();
    let mut any = false;
    if !named.is_empty() {
        builder
            .push(
                "exists (select 1 from dag_bundle_team bt where bt.dag_bundle_name = b.name \
                   and bt.team_name = any(",
            )
            .push_bind(named)
            .push("))");
        any = true;
    }
    if teams.iter().any(Option::is_none) {
        if any {
            builder.push(" or ");
        }
        builder.push(
            "not exists (select 1 from dag_bundle_team bt where bt.dag_bundle_name = b.name)",
        );
        any = true;
    }
    if !any {
        builder.push("false");
    }
    builder.push(")");
}

async fn live_dag_count(pool: &PgPool, bundle_name: &str) -> Result<i64, ApiError> {
    sqlx::query_scalar("select count(*) from dag d where d.bundle_name = $1 and d.is_stale = false")
        .bind(bundle_name)
        .fetch_one(pool)
        .await
        .map_err(ApiError::from)
}

/// `_count_import_errors` (`dag_bundles.py:58-67`): every import error counted against the bundle,
/// not narrowed to the caller's readable Dags or import-error permission.
async fn import_error_counts(
    pool: &PgPool,
    bundle_names: &[String],
) -> Result<HashMap<String, i64>, ApiError> {
    if bundle_names.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        "select bundle_name, count(*) as count from import_error \
         where bundle_name = any($1) group by bundle_name",
    )
    .bind(bundle_names.to_vec())
    .fetch_all(pool)
    .await
    .map_err(ApiError::from)?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            row.get::<Option<String>, _>("bundle_name")
                .map(|name| (name, row.get::<i64, _>("count")))
        })
        .collect())
}

fn bundle_response(
    row: &PgRow,
    counts: &HashMap<String, i64>,
    team_names: &HashMap<String, String>,
) -> DagBundleResponse {
    let name: String = row.get("name");
    DagBundleResponse {
        // Set by the caller from the bundle's URL template.
        bundle_url: None,
        import_error_count: counts.get(&name).copied().unwrap_or(0),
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

    #[test]
    fn the_team_filter_covers_teams_and_teamless_or_is_unfiltered() {
        let unfiltered = {
            let mut builder = QueryBuilder::<Postgres>::new("where ");
            push_visible(&mut builder, None);
            builder.sql().as_str().to_string()
        };
        assert_eq!(unfiltered, "where true");

        let only_team = HashSet::from([Some("team_a".to_string())]);
        let filtered = {
            let mut builder = QueryBuilder::<Postgres>::new("where ");
            push_visible(&mut builder, Some(&only_team));
            builder.sql().as_str().to_string()
        };
        assert!(filtered.contains("exists (select 1 from dag_bundle_team bt"));
        assert!(!filtered.contains("not exists"));

        let teams = HashSet::from([Some("team_a".to_string()), None]);
        let with_teamless = {
            let mut builder = QueryBuilder::<Postgres>::new("where ");
            push_visible(&mut builder, Some(&teams));
            builder.sql().as_str().to_string()
        };
        assert!(with_teamless.contains("exists (select 1 from dag_bundle_team bt"));
        assert!(with_teamless.contains("not exists (select 1 from dag_bundle_team bt"));

        let empty = HashSet::new();
        let none = {
            let mut builder = QueryBuilder::<Postgres>::new("where ");
            push_visible(&mut builder, Some(&empty));
            builder.sql().as_str().to_string()
        };
        assert_eq!(none, "where (false)");
    }
}
