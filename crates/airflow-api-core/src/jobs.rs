//! `GET /api/v2/jobs` for the `/jobs` page.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/routes/public/job.py:58-130` and
//! `core_api/datamodels/job.py:26-50`.
//!
//! The reference sorts by the generated `SortParam` (default `id`, primary key appended), filters
//! by `job_state`, `job_type`, `hostname`, `executor_class` and the two date ranges, and returns
//! `total_entries` from the same WHERE clause. `team_names` comes from the `job_team` association;
//! the Rust UI only runs with `core.multi_team` off (ADR-117), where the list is empty.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use sqlx::postgres::PgRow;
use sqlx::types::Json;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};

use airflow_ui_api::QueryParams;
use airflow_ui_api::dto::admin::{JobCollection, JobResponse};

use crate::error::ApiError;

/// The `order_by` attributes the reference allows (`job.py:78-100`).
const ORDER_FIELDS: &[&str] = &[
    "id",
    "dag_id",
    "state",
    "job_type",
    "start_date",
    "end_date",
    "latest_heartbeat",
    "executor_class",
    "hostname",
    "unixname",
];
const MAX_SORT_PARAMS: usize = 10;

/// The query string `GET /api/v2/jobs` accepts for the `/jobs` page.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct JobListParams {
    pub limit: Option<i64>,
    pub offset: i64,
    pub order_by: Vec<String>,
    pub job_state: Option<String>,
    pub job_type: Option<String>,
    pub hostname: Option<String>,
    pub executor_class: Option<String>,
    pub start_date_gte: Option<DateTime<Utc>>,
    pub start_date_lte: Option<DateTime<Utc>>,
    pub end_date_gte: Option<DateTime<Utc>>,
    pub end_date_lte: Option<DateTime<Utc>>,
    pub teams: Vec<String>,
}

impl JobListParams {
    /// Parses the raw query string the way FastAPI binds it. Parameters the page cannot send are
    /// rejected loudly instead of being dropped.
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
                    if !ORDER_FIELDS.contains(&name) {
                        return Err(ApiError::BadRequest(format!(
                            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
                        )));
                    }
                    parsed.order_by.push(value.to_string());
                }
                "job_state" => parsed.job_state = Some(value.to_string()),
                "job_type" => parsed.job_type = Some(value.to_string()),
                "hostname" => parsed.hostname = Some(value.to_string()),
                "executor_class" => parsed.executor_class = Some(value.to_string()),
                "start_date_gte" => {
                    parsed.start_date_gte = Some(parse_date("start_date_gte", value)?)
                }
                "start_date_lte" => {
                    parsed.start_date_lte = Some(parse_date("start_date_lte", value)?)
                }
                "end_date_gte" => parsed.end_date_gte = Some(parse_date("end_date_gte", value)?),
                "end_date_lte" => parsed.end_date_lte = Some(parse_date("end_date_lte", value)?),
                "teams" => parsed.teams.push(value.to_string()),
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

    /// `limit` clamped by `[api] maximum_page_limit`, defaulting to `fallback_page_limit`.
    fn page_size(&self) -> i64 {
        let maximum = config_int("api", "maximum_page_limit", 1000);
        let fallback = config_int("api", "fallback_page_limit", 50).min(maximum);
        self.limit.unwrap_or(fallback).min(maximum)
    }
}

fn config_int(section: &str, key: &str, default: i64) -> i64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// The columns are `timestamptz`: a text bind has no `>=` against them. A value without a zone
/// is read as UTC.
fn parse_date(field: &str, input: &str) -> Result<DateTime<Utc>, ApiError> {
    if let Ok(value) = DateTime::parse_from_rfc3339(input) {
        return Ok(value.with_timezone(&Utc));
    }
    [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
    ]
    .iter()
    .find_map(|format| NaiveDateTime::parse_from_str(input, format).ok())
    .or_else(|| {
        NaiveDate::parse_from_str(input, "%Y-%m-%d")
            .ok()
            .and_then(|date| date.and_hms_opt(0, 0, 0))
    })
    .map(|value| value.and_utc())
    .ok_or_else(|| ApiError::Invalid {
        field: field.to_string(),
        input: input.to_string(),
        message: "Input should be a valid datetime or date".to_string(),
        kind: "datetime_from_date_parsing",
    })
}

fn parse_non_negative(field: &str, input: &str) -> Result<i64, ApiError> {
    match input.parse::<i64>() {
        Ok(value) if value >= 0 => Ok(value),
        _ => Err(ApiError::Invalid {
            field: field.to_string(),
            input: input.to_string(),
            message: "Input should be a valid integer greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        }),
    }
}

/// `(column, descending)` terms after the reference's `SortParam`: the requested terms in order,
/// then the primary key with the first term's direction when it is not already present.
fn order_terms(order_by: &[String]) -> Vec<(&str, bool)> {
    let requested: Vec<String> = if order_by.is_empty() {
        vec!["id".to_string()]
    } else {
        order_by.to_vec()
    };
    let mut terms: Vec<(&str, bool)> = requested
        .iter()
        .map(|value| {
            let (name, desc) = match value.strip_prefix('-') {
                Some(name) => (name, true),
                None => (value.as_str(), false),
            };
            let column = ORDER_FIELDS
                .iter()
                .find(|field| **field == name)
                .copied()
                .unwrap_or("id");
            (column, desc)
        })
        .collect();
    if !terms.iter().any(|(column, _)| *column == "id") {
        let desc = terms.first().is_some_and(|(_, desc)| *desc);
        terms.push(("id", desc));
    }
    terms
}

/// `GET /api/v2/jobs` with the page's filters, ordering and pagination.
///
/// `readable_dags` drops the jobs of other Dags from the rows and the total; the reference lists every
/// job to a `Jobs` reader. `None` is the global `DAGs` read.
pub async fn jobs(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<JobCollection, ApiError> {
    let params = JobListParams::parse(query)?;
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".into()))?;
    let collection = job_collection(pool, &params, readable_dags).await?;
    Ok(collection)
}

async fn job_collection(
    pool: &PgPool,
    params: &JobListParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<JobCollection, ApiError> {
    let total_entries: i64 = {
        let mut count: QueryBuilder<Postgres> = QueryBuilder::new("select count(*) from job j");
        push_filters(&mut count, params, readable_dags);
        count
            .build_query_scalar()
            .fetch_one(pool)
            .await
            .map_err(ApiError::from)?
    };

    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(
        "select j.id::bigint as id, j.dag_id, j.state, j.job_type, j.start_date, j.end_date, \
         j.latest_heartbeat, j.executor_class, j.hostname, j.unixname, j.bundle_names, \
         d.dag_display_name, \
         coalesce((select jsonb_agg(t.team_name order by t.team_name) from job_team t \
                   where t.job_id = j.id), '[]'::jsonb) as team_names \
         from job j left join dag d on d.dag_id = j.dag_id",
    );
    push_filters(&mut select, params, readable_dags);
    select.push(" order by ");
    for (index, (column, desc)) in order_terms(&params.order_by).iter().enumerate() {
        if index > 0 {
            select.push(", ");
        }
        select.push(*column);
        select.push(if *desc { " desc" } else { " asc" });
    }
    select.push(" limit ").push_bind(params.page_size());
    select.push(" offset ").push_bind(params.offset);

    let rows = select
        .build()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;
    Ok(JobCollection {
        jobs: rows.iter().map(job_response).collect(),
        total_entries,
    })
}

fn push_filters(
    builder: &mut QueryBuilder<Postgres>,
    params: &JobListParams,
    readable_dags: Option<&HashSet<String>>,
) {
    builder.push(" where true");
    if let Some(ids) = readable_dags {
        builder
            .push(" and (j.dag_id is null or j.dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push("))");
    }
    if !params.teams.is_empty() {
        builder
            .push(" and j.id in (select jt.job_id from job_team jt where jt.team_name = any(")
            .push_bind(params.teams.clone())
            .push("))");
    }
    for (column, value) in [
        ("j.state", &params.job_state),
        ("j.job_type", &params.job_type),
        ("j.hostname", &params.hostname),
        ("j.executor_class", &params.executor_class),
    ] {
        if let Some(value) = value {
            builder
                .push(format!(" and {column} = "))
                .push_bind(value.clone());
        }
    }
    for (column, value, operator) in [
        ("j.start_date", &params.start_date_gte, ">="),
        ("j.start_date", &params.start_date_lte, "<="),
        ("j.end_date", &params.end_date_gte, ">="),
        ("j.end_date", &params.end_date_lte, "<="),
    ] {
        if let Some(value) = value {
            builder
                .push(format!(" and {column} {operator} "))
                .push_bind(*value);
        }
    }
}

fn job_response(row: &PgRow) -> JobResponse {
    JobResponse {
        id: row.get("id"),
        dag_id: row.get("dag_id"),
        state: row.get("state"),
        job_type: row.get("job_type"),
        start_date: timestamp(row.get("start_date")),
        end_date: timestamp(row.get("end_date")),
        latest_heartbeat: timestamp(row.get("latest_heartbeat")),
        executor_class: row.get("executor_class"),
        hostname: row.get("hostname"),
        unixname: row.get("unixname"),
        team_names: row.get::<Json<Vec<String>>, _>("team_names").0,
        bundle_names: row
            .get::<Option<Json<Vec<String>>>, _>("bundle_names")
            .map(|bundle| bundle.0),
        dag_display_name: row.get("dag_display_name"),
    }
}

/// Pydantic's UTC form: `2026-01-15T12:00:00Z`, or six fractional digits when the row has
/// microseconds, like `datetime.isoformat()`.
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
        let params = JobListParams::parse(
            "limit=25&offset=50&order_by=-latest_heartbeat&job_state=running&job_type=SchedulerJob&hostname=host&executor_class=LocalExecutor&start_date_gte=2026-01-01T00%3A00%3A00Z&end_date_lte=2026-02-01T00%3A00%3A00Z",
        )
        .unwrap();
        assert_eq!(params.limit, Some(25));
        assert_eq!(params.offset, 50);
        assert_eq!(params.order_by, ["-latest_heartbeat"]);
        assert_eq!(params.job_state.as_deref(), Some("running"));
        assert_eq!(params.job_type.as_deref(), Some("SchedulerJob"));
        assert_eq!(params.hostname.as_deref(), Some("host"));
        assert_eq!(params.executor_class.as_deref(), Some("LocalExecutor"));
        assert_eq!(
            params.start_date_gte,
            Some("2026-01-01T00:00:00Z".parse().unwrap())
        );
        assert_eq!(
            params.end_date_lte,
            Some("2026-02-01T00:00:00Z".parse().unwrap())
        );
    }

    #[test]
    fn date_filters_read_a_day_as_utc_midnight_and_refuse_garbage() {
        let params = JobListParams::parse("start_date_lte=2026-01-02").unwrap();
        assert_eq!(
            params.start_date_lte,
            Some("2026-01-02T00:00:00Z".parse().unwrap())
        );
        assert!(matches!(
            JobListParams::parse("end_date_gte=soon"),
            Err(ApiError::Invalid { .. })
        ));
    }

    #[test]
    fn rejects_unknown_or_disallowed_parameters() {
        assert!(matches!(
            JobListParams::parse("limit=-1"),
            Err(ApiError::Invalid { .. })
        ));
        assert!(matches!(
            JobListParams::parse("order_by=not_a_column"),
            Err(ApiError::BadRequest(_))
        ));
        assert_eq!(
            JobListParams::parse("teams=team_a&teams=team_b")
                .unwrap()
                .teams,
            ["team_a", "team_b"]
        );
    }

    #[test]
    fn the_default_sort_is_id_and_a_custom_sort_appends_the_primary_key() {
        assert_eq!(order_terms(&[]), [("id", false)]);
        assert_eq!(
            order_terms(&["-latest_heartbeat".to_string()]),
            [("latest_heartbeat", true), ("id", true)]
        );
        assert_eq!(
            order_terms(&["state".to_string(), "id".to_string()]),
            [("state", false), ("id", false)]
        );
    }

    #[test]
    fn timestamps_use_pydantics_utc_form() {
        let value = DateTime::parse_from_rfc3339("2026-01-15T12:00:00.123456Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            timestamp(Some(value)).as_deref(),
            Some("2026-01-15T12:00:00.123456Z")
        );
        let value = DateTime::parse_from_rfc3339("2026-01-15T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            timestamp(Some(value)).as_deref(),
            Some("2026-01-15T12:00:00Z")
        );
        assert_eq!(timestamp(None), None);
    }
}
