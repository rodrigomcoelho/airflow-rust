//! `/ui/api/deadlines`: the global deadline list for the `/deadlines` page (RT-29).
//!
//! Sources: `core_api/routes/ui/deadlines.py:72-166` (`GET
//! /dags/{dag_id}/dagRuns/{dag_run_id}/deadlines`, with `~` as the match-all alias) and
//! `core_api/datamodels/ui/deadline.py:31-51` (`DeadlineResponse`).
//!
//! The page only reads the global list (`dag_id=~`, `dag_run_id=~`), but the dag/run filters are
//! kept so the same function serves the run page later. `team_name` and the `teams` filter are
//! only exposed when `core.multi_team` is on, like the reference serializer.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};

use airflow_ui_api::QueryParams;
use airflow_ui_api::dto::browse::{DeadlineCollection, DeadlineResponse};

use crate::error::ApiError;

/// The `order_by` attributes the reference allows (`deadlines.py:100-115`), mapped to the SQL
/// column after the joins. `~` never reaches this list: the route only replaces names.
const ORDER_FIELDS: &[(&str, &str)] = &[
    ("id", "d.id"),
    ("deadline_time", "d.deadline_time"),
    ("created_at", "d.created_at"),
    ("last_updated_at", "d.last_updated_at"),
    ("missed", "d.missed"),
    ("dag_id", "dr.dag_id"),
    ("dag_run_id", "dr.run_id"),
    ("alert_name", "a.name"),
    ("callback_state", "c.state"),
    ("callback_type", "c.type"),
];
const PRIMARY_KEY: &str = "d.id";
const MAX_SORT_PARAMS: usize = 10;

/// The query string the deadlines server function accepts. `dag_id`/`dag_run_id` are path
/// parameters upstream; the BFF receives them as plain filters because the page owns only one URL.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DeadlineListParams {
    pub limit: Option<i64>,
    pub offset: i64,
    pub order_by: Vec<String>,
    pub dag_id: Option<String>,
    pub dag_run_id: Option<String>,
    pub missed: Option<bool>,
    pub deadline_time_gte: Option<DateTime<Utc>>,
    pub deadline_time_lte: Option<DateTime<Utc>>,
    pub teams: Vec<String>,
}

impl DeadlineListParams {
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
                "dag_id" if !value.is_empty() => parsed.dag_id = Some(value.to_string()),
                "dag_run_id" if !value.is_empty() => parsed.dag_run_id = Some(value.to_string()),
                "missed" => {
                    parsed.missed = Some(
                        params.get_bool(airflow_ui_api::QueryKey::Missed).ok_or(
                            ApiError::Invalid {
                                field: "missed".to_string(),
                                input: value.to_string(),
                                message:
                                    "Input should be a valid boolean, unable to interpret input"
                                        .to_string(),
                                kind: "bool_parsing",
                            },
                        )?,
                    )
                }
                "deadline_time_gte" => {
                    parsed.deadline_time_gte = Some(parse_datetime("deadline_time_gte", value)?)
                }
                "deadline_time_lte" => {
                    parsed.deadline_time_lte = Some(parse_datetime("deadline_time_lte", value)?)
                }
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
        if parsed
            .dag_run_id
            .as_deref()
            .is_some_and(|value| value != "~")
            && parsed.dag_id.as_deref().is_none_or(|value| value == "~")
        {
            return Err(ApiError::BadRequest(
                "dag_id is required when dag_run_id is specified".to_string(),
            ));
        }
        Ok(parsed)
    }

    /// `limit` clamped by `[api] maximum_page_limit`, defaulting to `fallback_page_limit`.
    fn page_size(&self) -> i64 {
        let maximum = config_int("api", "maximum_page_limit", 100);
        let fallback = config_int("api", "fallback_page_limit", 50).min(maximum);
        self.limit.unwrap_or(fallback).min(maximum)
    }

    /// The `(dag_id, dag_run_id)` pair after resolving the `~` alias.
    fn dag_filter(&self) -> (Option<&str>, Option<&str>) {
        (
            self.dag_id.as_deref().filter(|value| *value != "~"),
            self.dag_run_id.as_deref().filter(|value| *value != "~"),
        )
    }
}

/// `use_missed` uses the query keys enum's spelling; this alias keeps the match arm readable.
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

/// pydantic lax `datetime`: RFC 3339, the space-separated forms and a bare date, read as UTC when
/// no offset is given (`common/parameters/filter.py:190-212`).
fn parse_datetime(field: &str, value: &str) -> Result<DateTime<Utc>, ApiError> {
    if let Ok(datetime) = DateTime::parse_from_rfc3339(value) {
        return Ok(datetime.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            return Ok(Utc.from_utc_datetime(&naive));
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        && let Some(naive) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(Utc.from_utc_datetime(&naive));
    }
    Err(ApiError::Invalid {
        field: field.to_string(),
        input: value.to_string(),
        message: "Input should be a valid datetime".to_string(),
        kind: "datetime_parsing",
    })
}

/// `(column, descending)` terms after the reference's `SortParam`: the requested terms in order,
/// then the primary key with the first term's direction when it is not already present.
fn order_terms(order_by: &[String]) -> Vec<(&str, bool)> {
    let requested: Vec<String> = if order_by.is_empty() {
        vec!["deadline_time".to_string()]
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
                .find(|(alias, _)| *alias == name)
                .map(|(_, column)| *column)
                .unwrap_or(PRIMARY_KEY);
            (column, desc)
        })
        .collect();
    if !terms.iter().any(|(column, _)| *column == PRIMARY_KEY) {
        let desc = terms.first().is_some_and(|(_, desc)| *desc);
        terms.push((PRIMARY_KEY, desc));
    }
    terms
}

const SELECT: &str = "select d.id::text as id, d.deadline_time, d.missed, d.created_at, \
     dr.dag_id, dr.run_id, d.deadline_alert_id::text as alert_id, a.name as alert_name, \
     bt.team_name as team_name, c.id::text as callback_id, c.type as callback_type, \
     c.state as callback_state, \
     coalesce(c.data #>> '{__var,path}', c.data #>> '{path}') as callback_path \
     from deadline d \
     join dag_run dr on dr.id = d.dagrun_id \
     join callback c on c.id = d.callback_id \
     left join deadline_alert a on a.id = d.deadline_alert_id \
     left join dag dg on dg.dag_id = dr.dag_id \
     left join dag_bundle_team bt on bt.dag_bundle_name = dg.bundle_name";

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/deadlines` with the page's filters, ordering and
/// pagination. `readable_dags` narrows the rows, the total and the run lookup, so a hidden Dag answers
/// like a missing one; `None` is the global `DAGs` read.
pub async fn deadlines(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DeadlineCollection, ApiError> {
    let params = DeadlineListParams::parse(query)?;
    let (dag_id, dag_run_id) = params.dag_filter();
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".into()))?;
    if let (Some(dag_id), Some(dag_run_id)) = (dag_id, dag_run_id) {
        let exists: Option<i32> =
            sqlx::query_scalar("select id from dag_run where dag_id = $1 and run_id = $2 limit 1")
                .bind(dag_id)
                .bind(dag_run_id)
                .fetch_optional(pool)
                .await?;
        if exists.is_none() || readable_dags.is_some_and(|ids| !ids.contains(dag_id)) {
            return Err(ApiError::Response {
                status: 404,
                message: format!(
                    "DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found"
                ),
            });
        }
    }
    deadline_collection(pool, &params, dag_id, dag_run_id, readable_dags).await
}

async fn deadline_collection(
    pool: &PgPool,
    params: &DeadlineListParams,
    dag_id: Option<&str>,
    dag_run_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) -> Result<DeadlineCollection, ApiError> {
    let total_entries: i64 = {
        let mut count: QueryBuilder<Postgres> = QueryBuilder::new(
            "select count(*) from deadline d \
             join dag_run dr on dr.id = d.dagrun_id \
             join callback c on c.id = d.callback_id \
             left join deadline_alert a on a.id = d.deadline_alert_id",
        );
        push_filters(&mut count, params, dag_id, dag_run_id, readable_dags);
        count
            .build_query_scalar()
            .fetch_one(pool)
            .await
            .map_err(ApiError::from)?
    };

    let mut select: QueryBuilder<Postgres> = QueryBuilder::new(SELECT);
    push_filters(&mut select, params, dag_id, dag_run_id, readable_dags);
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
    Ok(DeadlineCollection {
        deadlines: rows.iter().map(deadline_response).collect(),
        total_entries,
    })
}

fn push_filters(
    builder: &mut QueryBuilder<Postgres>,
    params: &DeadlineListParams,
    dag_id: Option<&str>,
    dag_run_id: Option<&str>,
    readable_dags: Option<&HashSet<String>>,
) {
    builder.push(" where true");
    if let Some(ids) = readable_dags {
        builder
            .push(" and dr.dag_id = any(")
            .push_bind(ids.iter().cloned().collect::<Vec<_>>())
            .push(")");
    }
    if let Some(dag_id) = dag_id {
        builder
            .push(" and dr.dag_id = ")
            .push_bind(dag_id.to_string());
    }
    if let Some(dag_run_id) = dag_run_id {
        builder
            .push(" and dr.run_id = ")
            .push_bind(dag_run_id.to_string());
    }
    if let Some(missed) = params.missed {
        builder.push(" and d.missed = ").push_bind(missed);
    }
    if let Some(gte) = params.deadline_time_gte {
        builder.push(" and d.deadline_time >= ").push_bind(gte);
    }
    if let Some(lte) = params.deadline_time_lte {
        builder.push(" and d.deadline_time <= ").push_bind(lte);
    }
    if !params.teams.is_empty() {
        builder
            .push(
                " and dr.dag_id in (select dg.dag_id from dag dg \
                 join dag_bundle_team bt on bt.dag_bundle_name = dg.bundle_name \
                 where bt.team_name = any(",
            )
            .push_bind(params.teams.clone())
            .push("))");
    }
}

fn deadline_response(row: &PgRow) -> DeadlineResponse {
    DeadlineResponse {
        id: row.get("id"),
        deadline_time: timestamp(row.get("deadline_time")),
        missed: row.get("missed"),
        created_at: timestamp(row.get("created_at")),
        dag_id: row.get("dag_id"),
        dag_run_id: row.get("run_id"),
        alert_id: row.get("alert_id"),
        alert_name: row.get("alert_name"),
        team_name: if airflow_config::multi_team() {
            row.get("team_name")
        } else {
            None
        },
        callback_id: row.get("callback_id"),
        callback_type: row.get("callback_type"),
        callback_state: row.get("callback_state"),
        callback_path: row.get("callback_path"),
    }
}

/// Pydantic's UTC form: `2026-01-15T12:00:00Z`, or six fractional digits when the row has
/// microseconds, like `datetime.isoformat()`.
fn timestamp(value: DateTime<Utc>) -> String {
    let format = if value.timestamp_subsec_nanos() == 0 {
        SecondsFormat::Secs
    } else {
        SecondsFormat::Micros
    };
    value.to_rfc3339_opts(format, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_page_query() {
        let params = DeadlineListParams::parse(
            "limit=25&offset=50&order_by=-deadline_time&missed=true&deadline_time_gte=2026-01-01T00%3A00%3A00Z&dag_id=canary",
        )
        .unwrap();
        assert_eq!(params.limit, Some(25));
        assert_eq!(params.offset, 50);
        assert_eq!(params.order_by, ["-deadline_time"]);
        assert_eq!(params.missed, Some(true));
        assert_eq!(params.dag_id.as_deref(), Some("canary"));
        assert!(params.deadline_time_gte.is_some());
    }

    #[test]
    fn rejects_unknown_or_disallowed_parameters() {
        assert!(matches!(
            DeadlineListParams::parse("limit=-1"),
            Err(ApiError::Invalid { .. })
        ));
        assert!(matches!(
            DeadlineListParams::parse("order_by=not_a_column"),
            Err(ApiError::BadRequest(_))
        ));
        assert!(matches!(
            DeadlineListParams::parse("unknown=team"),
            Err(ApiError::Unsupported(_))
        ));
        assert!(matches!(
            DeadlineListParams::parse("missed=maybe"),
            Err(ApiError::Invalid { .. })
        ));
    }

    #[test]
    fn teams_are_kept_for_the_team_filter() {
        let params = DeadlineListParams::parse("teams=team_a&teams=team_b").unwrap();
        assert_eq!(params.teams, ["team_a", "team_b"]);
    }

    #[test]
    fn the_dag_run_filter_requires_the_dag() {
        assert!(matches!(
            DeadlineListParams::parse("dag_run_id=manual__1"),
            Err(ApiError::BadRequest(_))
        ));
        let params = DeadlineListParams::parse("dag_id=canary&dag_run_id=manual__1").unwrap();
        assert_eq!(params.dag_filter(), (Some("canary"), Some("manual__1")));
        let params = DeadlineListParams::parse("dag_id=~&dag_run_id=~").unwrap();
        assert_eq!(params.dag_filter(), (None, None));
    }

    #[test]
    fn the_default_sort_is_deadline_time_and_a_custom_sort_appends_the_primary_key() {
        assert_eq!(
            order_terms(&[]),
            [("d.deadline_time", false), ("d.id", false)]
        );
        assert_eq!(
            order_terms(&["-missed".to_string()]),
            [("d.missed", true), ("d.id", true)]
        );
        assert_eq!(
            order_terms(&["dag_id".to_string(), "id".to_string()]),
            [("dr.dag_id", false), ("d.id", false)]
        );
    }

    #[test]
    fn timestamps_use_pydantics_utc_form() {
        let value = DateTime::parse_from_rfc3339("2026-01-15T12:00:00.123456Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(timestamp(value), "2026-01-15T12:00:00.123456Z");
        let value = DateTime::parse_from_rfc3339("2026-01-15T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(timestamp(value), "2026-01-15T12:00:00Z");
    }
}
