//! `/ui/calendar/{dag_id}` and `/ui/calendar/{dag_id}/deadlines` served natively (RT-08).
//!
//! Sources (Apache Airflow 3.4.0): `core_api/routes/ui/calendar.py` and
//! `core_api/services/ui/calendar.py`. The historical series groups `dag_run` rows by the
//! truncated `coalesce(partition_date, logical_date)` (hour or day), state and backfill flag; the
//! planned series expands the serialized Dag's timetable for the year of the last historical run
//! (`airflow_dags::planned_runs`); the deadlines series groups `deadline` rows by the truncated
//! `deadline_time` and `missed`.
//!
//! Faithfulness notes:
//! - `date_trunc` on the UTC value is the reference's PostgreSQL branch for both granularities.
//! - The range filter is a pydantic `RangeFilter`: `gte`/`gt`/`lte`/`lt`, and an active
//!   `partition_date` range takes precedence over `logical_date` (the reference's
//!   `is_partitioned` choice).
//! - Planned runs are omitted for partitioned timetables without a data interval and for
//!   custom/plugin timetables (which decode as `Unsupported` in `airflow-timetable`).

use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc};
use sqlx::postgres::Postgres;
use sqlx::{PgPool, QueryBuilder, Row};

use airflow_ui_api::dto::calendar::{
    CalendarDeadline, CalendarDeadlineCollection, CalendarRun, CalendarRunCollection,
};
use airflow_ui_api::query::QueryParams;

use crate::error::ApiError;

/// `granularity: Literal["hourly", "daily"]` with FastAPI's default of `daily`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Granularity {
    Daily,
    Hourly,
}

impl Granularity {
    fn parse(value: &str) -> Result<Self, ApiError> {
        match value {
            "daily" => Ok(Self::Daily),
            "hourly" => Ok(Self::Hourly),
            _ => Err(ApiError::Invalid {
                field: "granularity".to_string(),
                input: value.to_string(),
                message: "Input should be 'hourly' or 'daily'".to_string(),
                kind: "literal_error",
            }),
        }
    }

    fn bucket(self) -> &'static str {
        match self {
            Self::Daily => "day",
            Self::Hourly => "hour",
        }
    }
}

/// The pydantic `RangeFilter` shape of `datetime_range_filter_factory`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RangeFilter {
    pub gte: Option<DateTime<Utc>>,
    pub gt: Option<DateTime<Utc>>,
    pub lte: Option<DateTime<Utc>>,
    pub lt: Option<DateTime<Utc>>,
}

impl RangeFilter {
    /// `RangeFilter.is_active()`
    pub fn is_active(self) -> bool {
        self.gte.is_some() || self.gt.is_some() || self.lte.is_some() || self.lt.is_some()
    }

    /// `_is_date_in_range`: every configured bound is inclusive/exclusive like the operators.
    pub fn contains(self, value: DateTime<Utc>) -> bool {
        self.gte.is_none_or(|bound| value >= bound)
            && self.gt.is_none_or(|bound| value > bound)
            && self.lte.is_none_or(|bound| value <= bound)
            && self.lt.is_none_or(|bound| value < bound)
    }

    fn push(self, builder: &mut QueryBuilder<Postgres>, column: &str) {
        for (operator, bound) in [
            (">=", self.gte),
            (">", self.gt),
            ("<=", self.lte),
            ("<", self.lt),
        ] {
            if let Some(bound) = bound {
                builder
                    .push(" and ")
                    .push(column)
                    .push(format!(" {operator} "));
                builder.push_bind(bound);
            }
        }
    }
}

/// A parsed `/ui/calendar/{dag_id}` query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalendarQuery {
    pub granularity: Granularity,
    pub logical_date: RangeFilter,
    pub partition_date: RangeFilter,
}

impl CalendarQuery {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let mut parsed = Self {
            granularity: Granularity::Daily,
            logical_date: RangeFilter::default(),
            partition_date: RangeFilter::default(),
        };
        for (key, value) in params.iter() {
            match key {
                "granularity" => parsed.granularity = Granularity::parse(value)?,
                "logical_date_gte" => {
                    parsed.logical_date.gte = Some(parse_datetime("logical_date_gte", value)?)
                }
                "logical_date_gt" => {
                    parsed.logical_date.gt = Some(parse_datetime("logical_date_gt", value)?)
                }
                "logical_date_lte" => {
                    parsed.logical_date.lte = Some(parse_datetime("logical_date_lte", value)?)
                }
                "logical_date_lt" => {
                    parsed.logical_date.lt = Some(parse_datetime("logical_date_lt", value)?)
                }
                "partition_date_gte" => {
                    parsed.partition_date.gte = Some(parse_datetime("partition_date_gte", value)?)
                }
                "partition_date_gt" => {
                    parsed.partition_date.gt = Some(parse_datetime("partition_date_gt", value)?)
                }
                "partition_date_lte" => {
                    parsed.partition_date.lte = Some(parse_datetime("partition_date_lte", value)?)
                }
                "partition_date_lt" => {
                    parsed.partition_date.lt = Some(parse_datetime("partition_date_lt", value)?)
                }
                // FastAPI ignores query keys the route does not declare.
                _ => {}
            }
        }
        Ok(parsed)
    }

    /// The `(column, range)` the reference filters on: partition dates when that range is active.
    fn date_filter(self) -> (&'static str, RangeFilter) {
        if self.partition_date.is_active() {
            ("dr.partition_date", self.partition_date)
        } else {
            ("dr.logical_date", self.logical_date)
        }
    }
}

/// A parsed `/ui/calendar/{dag_id}/deadlines` query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadlineQuery {
    pub granularity: Granularity,
    pub deadline_time: RangeFilter,
}

impl DeadlineQuery {
    pub fn parse(query: &str) -> Result<Self, ApiError> {
        let params = QueryParams::parse(query);
        let mut parsed = Self {
            granularity: Granularity::Daily,
            deadline_time: RangeFilter::default(),
        };
        for (key, value) in params.iter() {
            match key {
                "granularity" => parsed.granularity = Granularity::parse(value)?,
                "deadline_time_gte" => {
                    parsed.deadline_time.gte = Some(parse_datetime("deadline_time_gte", value)?)
                }
                "deadline_time_gt" => {
                    parsed.deadline_time.gt = Some(parse_datetime("deadline_time_gt", value)?)
                }
                "deadline_time_lte" => {
                    parsed.deadline_time.lte = Some(parse_datetime("deadline_time_lte", value)?)
                }
                "deadline_time_lt" => {
                    parsed.deadline_time.lt = Some(parse_datetime("deadline_time_lt", value)?)
                }
                _ => {}
            }
        }
        Ok(parsed)
    }
}

/// `GET /ui/calendar/{dag_id}`: historical runs plus the planned runs of the current year.
pub async fn calendar(dag_id: &str, query: &str) -> Result<CalendarRunCollection, ApiError> {
    let params = CalendarQuery::parse(query)?;
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".into()))?;
    let serialized = latest_serialized_dag(pool, dag_id).await?;
    let (historical, last_interval) = historical_runs(pool, dag_id, params).await?;
    let planned = serialized
        .as_ref()
        .map(|dag| {
            airflow_dags::planned_runs(
                dag,
                last_interval,
                match params.granularity {
                    Granularity::Daily => airflow_dags::PlannedGranularity::Daily,
                    Granularity::Hourly => airflow_dags::PlannedGranularity::Hourly,
                },
            )
        })
        .unwrap_or_default();
    let mut dag_runs = historical;
    dag_runs.extend(
        planned
            .into_iter()
            .filter(|(date, _)| params.date_filter().1.contains(*date))
            .map(|(date, count)| CalendarRun {
                date: timestamp(date),
                state: "planned".to_string(),
                count,
                is_backfill: false,
            }),
    );
    Ok(CalendarRunCollection {
        total_entries: dag_runs.len() as i64,
        dag_runs,
    })
}

/// `GET /ui/calendar/{dag_id}/deadlines`: deadline counts per bucket and missed flag.
pub async fn calendar_deadlines(
    dag_id: &str,
    query: &str,
) -> Result<CalendarDeadlineCollection, ApiError> {
    let params = DeadlineQuery::parse(query)?;
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".into()))?;
    // The reference deadline route does not resolve the Dag: an unknown id answers an empty
    // collection, not a 404.
    let mut builder: QueryBuilder<Postgres> = QueryBuilder::new("select date_trunc('");
    builder.push(params.granularity.bucket());
    builder.push(
        "', d.deadline_time) as datetime, d.missed, count(*) as count \
         from deadline d join dag_run dr on dr.id = d.dagrun_id where dr.dag_id = ",
    );
    builder.push_bind(dag_id.to_string());
    params.deadline_time.push(&mut builder, "d.deadline_time");
    builder.push(" group by 1, 2 order by 1 asc, 2 asc");
    let rows = builder
        .build()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;
    let deadlines: Vec<CalendarDeadline> = rows
        .iter()
        .map(|row| CalendarDeadline {
            date: timestamp(row.get("datetime")),
            missed: row.get("missed"),
            count: row.get("count"),
        })
        .collect();
    Ok(CalendarDeadlineCollection {
        total_entries: deadlines.len() as i64,
        deadlines,
    })
}

/// The latest `serialized_dag.data->'dag'` of a Dag, or a 404 when the Dag does not exist.
async fn latest_serialized_dag(
    pool: &PgPool,
    dag_id: &str,
) -> Result<Option<serde_json::Value>, ApiError> {
    let row = sqlx::query(
        "select sd.data->'dag' as dag, sd.data_compressed from serialized_dag sd \
         join dag_version v on v.id = sd.dag_version_id \
         where sd.dag_id = $1 \
         order by v.version_number desc, sd.created_at desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(ApiError::from)?;
    match row {
        Some(row) => Ok(Some(
            airflow_db::serialized_row_dag(&row).map_err(ApiError::from)?,
        )),
        None => Err(not_found(dag_id)),
    }
}

fn not_found(dag_id: &str) -> ApiError {
    ApiError::Response {
        status: 404,
        message: format!("The Dag with ID: `{dag_id}` was not found"),
    }
}

/// The historical series and the last aggregated row's data interval (for planned expansion).
async fn historical_runs(
    pool: &PgPool,
    dag_id: &str,
    params: CalendarQuery,
) -> Result<(Vec<CalendarRun>, Option<(DateTime<Utc>, DateTime<Utc>)>), ApiError> {
    let mut builder: QueryBuilder<Postgres> = QueryBuilder::new("select date_trunc('");
    builder.push(params.granularity.bucket());
    builder.push(
        "', coalesce(dr.partition_date, dr.logical_date)) as datetime, dr.state, \
         (dr.run_type = 'backfill') as is_backfill, count(*) as count, \
         max(dr.data_interval_start) as data_interval_start, \
         max(dr.data_interval_end) as data_interval_end \
         from dag_run dr where dr.dag_id = ",
    );
    builder.push_bind(dag_id.to_string());
    let (column, range) = params.date_filter();
    range.push(&mut builder, column);
    builder.push(" group by 1, dr.state, 3 order by 1 asc");
    let rows = builder
        .build()
        .fetch_all(pool)
        .await
        .map_err(ApiError::from)?;
    // A run with neither date (or no state) fails the reference's response model: a 500.
    let dag_runs = rows
        .iter()
        .map(|row| {
            Ok(CalendarRun {
                date: timestamp(row.try_get("datetime")?),
                state: row.try_get("state")?,
                count: row.get("count"),
                is_backfill: row.get("is_backfill"),
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;
    // `_get_last_data_interval` reads the last aggregated row; the query orders by the bucket.
    let last_interval = rows.last().and_then(|row| {
        let start: Option<DateTime<Utc>> = row.get("data_interval_start");
        let end: Option<DateTime<Utc>> = row.get("data_interval_end");
        Some((start?, end?))
    });
    Ok((dag_runs, last_interval))
}

/// pydantic lax `datetime`: RFC 3339, the space-separated forms and a bare date, read as UTC when
/// no offset is given.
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

/// Pydantic's UTC form: `2026-01-15T06:00:00Z`, or six fractional digits when the value has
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
    fn granularity_defaults_to_daily_and_rejects_other_literals() {
        assert_eq!(
            CalendarQuery::parse("").unwrap().granularity,
            Granularity::Daily
        );
        assert_eq!(
            CalendarQuery::parse("granularity=hourly")
                .unwrap()
                .granularity,
            Granularity::Hourly
        );
        let error = CalendarQuery::parse("granularity=weekly").unwrap_err();
        assert_eq!(error.status(), 422);
    }

    #[test]
    fn the_partition_range_takes_precedence_over_the_logical_range() {
        let query = CalendarQuery::parse(
            "logical_date_gte=2026-01-01T00%3A00%3A00Z&partition_date_gte=2026-02-01",
        )
        .unwrap();
        assert_eq!(query.date_filter().0, "dr.partition_date");
        let query = CalendarQuery::parse("logical_date_gte=2026-01-01T00%3A00%3A00Z").unwrap();
        assert_eq!(query.date_filter().0, "dr.logical_date");
    }

    #[test]
    fn range_bounds_follow_their_operators() {
        let value = Utc.with_ymd_and_hms(2026, 1, 15, 12, 0, 0).unwrap();
        let filter = RangeFilter {
            gte: Some(value),
            ..RangeFilter::default()
        };
        assert!(filter.contains(value));
        let filter = RangeFilter {
            gt: Some(value),
            ..RangeFilter::default()
        };
        assert!(!filter.contains(value));
        assert!(
            RangeFilter {
                lte: Some(value),
                ..RangeFilter::default()
            }
            .contains(value)
        );
        assert!(
            !RangeFilter {
                lt: Some(value),
                ..RangeFilter::default()
            }
            .contains(value)
        );
    }

    #[test]
    fn timestamps_use_the_pydantic_utc_form() {
        let value = Utc.with_ymd_and_hms(2026, 1, 15, 6, 0, 0).unwrap();
        assert_eq!(timestamp(value), "2026-01-15T06:00:00Z");
        let with_micros = value + chrono::Duration::microseconds(123_456);
        assert_eq!(timestamp(with_micros), "2026-01-15T06:00:00.123456Z");
    }

    #[test]
    fn a_bare_date_and_a_space_separated_datetime_are_accepted() {
        assert_eq!(
            parse_datetime("x", "2026-01-15").unwrap(),
            Utc.with_ymd_and_hms(2026, 1, 15, 0, 0, 0).unwrap()
        );
        assert_eq!(
            parse_datetime("x", "2026-01-15 06:00:00").unwrap(),
            Utc.with_ymd_and_hms(2026, 1, 15, 6, 0, 0).unwrap()
        );
    }
}
