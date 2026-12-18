//! `GET /api/v2/jobs`.
//!
//! Source: `core_api/routes/public/job.py:51-135` (filters, `order_by` allow-list default `id`,
//! `latest_heartbeat` base order replaced by the sort param), `core_api/datamodels/job.py:24-45`
//! (field order, `dag_display_name` from the joined Dag) and
//! `core_api/common/parameters/misc.py:95-130` (`is_alive` per job type).

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::port::{QueryError, parse};

const ORDER: [(&str, &str); 10] = [
    ("id", "id"),
    ("dag_id", "dag_id"),
    ("state", "state"),
    ("job_type", "job_type"),
    ("start_date", "start_date"),
    ("end_date", "end_date"),
    ("latest_heartbeat", "latest_heartbeat"),
    ("executor_class", "executor_class"),
    ("hostname", "hostname"),
    ("unixname", "unixname"),
];

#[derive(Debug, Serialize)]
pub struct Job {
    pub id: i32,
    pub dag_id: Option<String>,
    pub state: Option<String>,
    pub job_type: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub latest_heartbeat: Option<String>,
    pub executor_class: Option<String>,
    pub hostname: Option<String>,
    pub unixname: Option<String>,
    pub team_names: Vec<String>,
    pub bundle_names: Option<Value>,
    pub dag_display_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct JobCollection {
    pub jobs: Vec<Job>,
    pub total_entries: i64,
}

impl JobCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("JobCollection always serialises")
    }
}

/// One `filters=[...]` entry of the route, in route order.
#[derive(Debug, Clone, PartialEq)]
pub enum JobFilter {
    Equal(&'static str, String),
    /// `start_date_gte|gt|lte|lt` on `start_date`.
    StartDate(&'static str, DateTime<Utc>),
    /// The same four bounds on `end_date`.
    EndDate(&'static str, DateTime<Utc>),
    Alive(bool),
    /// Jobs serving at least one of these teams (`QueryJobTeamsFilter`).
    Teams(Vec<String>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct JobParams {
    pub limit: i64,
    pub offset: i64,
    pub order: Vec<(&'static str, bool)>,
    pub filters: Vec<JobFilter>,
}

fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|dt| {
        let base = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
        let micros = dt.timestamp_subsec_micros();
        if micros == 0 {
            format!("{base}Z")
        } else {
            format!("{base}.{micros:06}Z")
        }
    })
}

fn parse_bool(field: &'static str, value: &str) -> Result<bool, QueryError> {
    match value.to_lowercase().as_str() {
        "1" | "on" | "t" | "true" | "y" | "yes" => Ok(true),
        "0" | "off" | "f" | "false" | "n" | "no" => Ok(false),
        _ => Err(QueryError::Invalid {
            field,
            input: value.to_string(),
            message: "Input should be a valid boolean, unable to interpret input".to_string(),
            kind: "bool_parsing",
            ctx: None,
        }),
    }
}

fn parse_datetime(field: &'static str, value: &str) -> Result<DateTime<Utc>, QueryError> {
    if let Ok(datetime) = DateTime::parse_from_rfc3339(value) {
        return Ok(datetime.with_timezone(&Utc));
    }
    Err(QueryError::Invalid {
        field,
        input: value.to_string(),
        message: if value.len() < 10 {
            "Input should be a valid datetime or date, input is too short".to_string()
        } else {
            "Input should be a valid datetime or date, invalid character in year".to_string()
        },
        kind: "datetime_from_date_parsing",
        ctx: Some(format!(
            r#""error":{}"#,
            if value.len() < 10 {
                "\"input is too short\""
            } else {
                "\"invalid character in year\""
            }
        )),
    })
}

pub fn parse_job_params(query: &str) -> Result<JobParams, QueryError> {
    let mut filters = Vec::new();
    let mut teams = Vec::new();
    let params = parse(query, &ORDER, "id", |key, value| {
        match key {
            "job_state" => filters.push(JobFilter::Equal("state", value.to_string())),
            "dag_id" => filters.push(JobFilter::Equal("dag_id", value.to_string())),
            "job_type" => filters.push(JobFilter::Equal("job_type", value.to_string())),
            "hostname" => filters.push(JobFilter::Equal("hostname", value.to_string())),
            "executor_class" => filters.push(JobFilter::Equal("executor_class", value.to_string())),
            "is_alive" => filters.push(JobFilter::Alive(parse_bool("is_alive", value)?)),
            "teams" => teams.push(value.to_string()),
            "start_date_gte" => filters.push(JobFilter::StartDate(
                "gte",
                parse_datetime("start_date_gte", value)?,
            )),
            "start_date_gt" => filters.push(JobFilter::StartDate(
                "gt",
                parse_datetime("start_date_gt", value)?,
            )),
            "start_date_lte" => filters.push(JobFilter::StartDate(
                "lte",
                parse_datetime("start_date_lte", value)?,
            )),
            "start_date_lt" => filters.push(JobFilter::StartDate(
                "lt",
                parse_datetime("start_date_lt", value)?,
            )),
            "end_date_gte" => filters.push(JobFilter::EndDate(
                "gte",
                parse_datetime("end_date_gte", value)?,
            )),
            "end_date_gt" => filters.push(JobFilter::EndDate(
                "gt",
                parse_datetime("end_date_gt", value)?,
            )),
            "end_date_lte" => filters.push(JobFilter::EndDate(
                "lte",
                parse_datetime("end_date_lte", value)?,
            )),
            "end_date_lt" => filters.push(JobFilter::EndDate(
                "lt",
                parse_datetime("end_date_lt", value)?,
            )),
            // FastAPI ignores query parameters the route does not declare.
            _ => {}
        }
        Ok(())
    })?;
    if !teams.is_empty() {
        filters.push(JobFilter::Teams(teams));
    }
    Ok(JobParams {
        limit: params.limit,
        offset: params.offset,
        order: params.order,
        filters,
    })
}

/// The once-off run's `total_entries` is computed under the same filters as the page.
fn where_clause(params: &JobParams, alive_thresholds: &AliveThresholds) -> (String, Vec<Bind>) {
    let mut clauses = vec!["true".to_string()];
    let mut binds = Vec::new();
    for (index, filter) in params.filters.iter().enumerate() {
        match filter {
            JobFilter::Equal(column, value) => {
                binds.push(Bind::Text(value.clone()));
                clauses.push(format!("j.{column} = ${}", index + 1));
            }
            JobFilter::StartDate(bound, value) | JobFilter::EndDate(bound, value) => {
                let column = if matches!(filter, JobFilter::StartDate(_, _)) {
                    "start_date"
                } else {
                    "end_date"
                };
                let operator = match *bound {
                    "gte" => ">=",
                    "gt" => ">",
                    "lte" => "<=",
                    _ => "<",
                };
                binds.push(Bind::Time(*value));
                clauses.push(format!("j.{column} {operator} ${}", index + 1));
            }
            JobFilter::Alive(alive) => {
                binds.push(Bind::Bool(*alive));
                let index = index + 1;
                clauses.push(format!(
                    r#"
                    (case when j.state = 'running' and j.latest_heartbeat is not null and (
                        (j.job_type = 'SchedulerJob' and j.latest_heartbeat > now() - make_interval(secs => {scheduler}))
                        or (j.job_type = 'TriggererJob' and j.latest_heartbeat > now() - make_interval(secs => {triggerer}))
                        or (j.job_type = 'DagProcessorJob' and j.latest_heartbeat > now() - make_interval(secs => {dag_processor}))
                    ) then true else false end) = ${index}
                    "#,
                    scheduler = alive_thresholds.scheduler,
                    triggerer = alive_thresholds.triggerer,
                    dag_processor = alive_thresholds.dag_processor,
                ));
            }
            JobFilter::Teams(teams) => {
                binds.push(Bind::Texts(teams.clone()));
                clauses.push(format!(
                    "j.id in (select jt.job_id from job_team jt where jt.team_name = any(${}))",
                    index + 1
                ));
            }
        }
    }
    (clauses.join(" and "), binds)
}

#[derive(Debug, Clone, Copy)]
pub struct AliveThresholds {
    pub scheduler: f64,
    pub triggerer: f64,
    pub dag_processor: f64,
}

#[derive(Debug, Clone)]
pub enum Bind {
    Text(String),
    Texts(Vec<String>),
    Time(DateTime<Utc>),
    Bool(bool),
}

fn alive_thresholds() -> AliveThresholds {
    let seconds = |section: &str, key: &str| {
        airflow_config::get(section, key)
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap_or(30.0)
    };
    AliveThresholds {
        scheduler: seconds("scheduler", "scheduler_health_check_threshold"),
        triggerer: seconds("triggerer", "triggerer_health_check_threshold"),
        dag_processor: seconds("dag_processor", "health_check_threshold"),
    }
}

fn bind<'a>(
    query: sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments>,
    binds: &'a [Bind],
) -> sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments> {
    let mut query = query;
    for value in binds {
        query = match value {
            Bind::Text(text) => query.bind(text.clone()),
            Bind::Texts(texts) => query.bind(texts.clone()),
            Bind::Time(time) => query.bind(*time),
            Bind::Bool(flag) => query.bind(*flag),
        };
    }
    query
}

pub async fn jobs(pool: &PgPool, params: &JobParams) -> Result<JobCollection, sqlx::Error> {
    let (where_clause, binds) = where_clause(params, &alive_thresholds());
    let count_sql = format!("select count(*) from job j where {where_clause}");
    let total_entries: i64 = bind(sqlx::query(sqlx::AssertSqlSafe(count_sql)), &binds)
        .fetch_one(pool)
        .await?
        .try_get(0)?;

    let order = params
        .order
        .iter()
        .map(|(column, descending)| {
            format!("j.{column} {}", if *descending { "desc" } else { "asc" })
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        r#"
        select j.id, j.dag_id, j.state, j.job_type, j.start_date, j.end_date,
               j.latest_heartbeat, j.executor_class, j.hostname, j.unixname, j.bundle_names,
               coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               coalesce((select array_agg(t.team_name order by t.team_name)
                           from job_team t where t.job_id = j.id), '{{}}'::text[]) as team_names
        from job j
        left join dag d on d.dag_id = j.dag_id
        where {where_clause}
        order by {order}
        limit ${} offset ${}
        "#,
        binds.len() + 1,
        binds.len() + 2
    );
    let rows = bind(sqlx::query(sqlx::AssertSqlSafe(sql)), &binds)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;

    let mut jobs = Vec::with_capacity(rows.len());
    for row in &rows {
        jobs.push(Job {
            id: row.try_get("id")?,
            dag_id: row.try_get("dag_id")?,
            state: row.try_get("state")?,
            job_type: row.try_get("job_type")?,
            start_date: isoformat_z(row.try_get("start_date")?),
            end_date: isoformat_z(row.try_get("end_date")?),
            latest_heartbeat: isoformat_z(row.try_get("latest_heartbeat")?),
            executor_class: row.try_get("executor_class")?,
            hostname: row.try_get("hostname")?,
            unixname: row.try_get("unixname")?,
            team_names: row.try_get("team_names")?,
            bundle_names: row.try_get("bundle_names")?,
            dag_display_name: row.try_get("dag_display_name")?,
        });
    }
    Ok(JobCollection {
        jobs,
        total_entries,
    })
}

/// `airflow jobs check`: running rows of `job_type` whose heartbeat is inside the type's threshold.
pub async fn alive_job_count(
    job_type: &str,
    hostname: Option<&str>,
    limit: i64,
) -> Result<i64, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let mut sql = String::from("select latest_heartbeat from job where state = 'running'");
    if !job_type.is_empty() {
        sql.push_str(" and job_type = $1");
    }
    if hostname.is_some() {
        sql.push_str(if job_type.is_empty() {
            " and hostname = $1"
        } else {
            " and hostname = $2"
        });
    }
    sql.push_str(" order by latest_heartbeat desc");
    if limit > 0 {
        sql.push_str(if job_type.is_empty() && hostname.is_none() {
            " limit $1"
        } else if job_type.is_empty() || hostname.is_none() {
            " limit $2"
        } else {
            " limit $3"
        });
    }
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    if !job_type.is_empty() {
        query = query.bind(job_type);
    }
    if let Some(hostname) = hostname {
        query = query.bind(hostname);
    }
    if limit > 0 {
        query = query.bind(limit);
    }
    let rows = query.fetch_all(pool).await.map_err(|err| err.to_string())?;
    let threshold = match job_type {
        "SchedulerJob" => alive_thresholds().scheduler,
        "TriggererJob" => alive_thresholds().triggerer,
        "DagProcessorJob" => alive_thresholds().dag_processor,
        _ => 30.0,
    };
    let cutoff = Utc::now() - chrono::Duration::microseconds((threshold * 1_000_000.0) as i64);
    Ok(rows
        .iter()
        .filter(|row| {
            row.try_get::<Option<DateTime<Utc>>, _>("latest_heartbeat")
                .ok()
                .flatten()
                .is_some_and(|heartbeat| heartbeat > cutoff)
        })
        .count() as i64)
}

pub async fn job_list(params: &JobParams) -> Result<JobCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    jobs(pool, params).await.map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_id_ascending() {
        let params = parse_job_params("").expect("valid");
        assert_eq!(params.limit, 50);
        assert_eq!(params.offset, 0);
        assert_eq!(params.order, vec![("id", false)]);
        assert!(params.filters.is_empty());
    }

    #[test]
    fn filters_follow_the_route() {
        let params = parse_job_params(
            "job_state=running&job_type=SchedulerJob&is_alive=true&start_date_gte=2026-01-01T00:00:00Z",
        )
        .expect("valid");
        assert_eq!(
            params.filters[0],
            JobFilter::Equal("state", "running".into())
        );
        assert_eq!(
            params.filters[1],
            JobFilter::Equal("job_type", "SchedulerJob".into())
        );
        assert!(matches!(params.filters[2], JobFilter::Alive(true)));
        assert!(matches!(params.filters[3], JobFilter::StartDate("gte", _)));
    }

    #[test]
    fn teams_stay_in_one_filter() {
        let params = parse_job_params("teams=team_a&teams=team_b").expect("valid");
        assert_eq!(
            params.filters,
            vec![JobFilter::Teams(vec![
                "team_a".to_string(),
                "team_b".to_string()
            ])]
        );
        let (clause, binds) = where_clause(
            &params,
            &AliveThresholds {
                scheduler: 30.0,
                triggerer: 30.0,
                dag_processor: 30.0,
            },
        );
        assert!(clause.contains("from job_team jt where jt.team_name = any($1)"));
        assert_eq!(binds.len(), 1);
    }

    #[test]
    fn bad_values_answer_pydantic_shapes() {
        assert_eq!(parse_job_params("limit=-1").unwrap_err().status(), 422);
        assert_eq!(
            parse_job_params("is_alive=maybe").unwrap_err().status(),
            422
        );
        assert_eq!(
            parse_job_params("start_date_gte=yesterday")
                .unwrap_err()
                .status(),
            422
        );
        assert_eq!(parse_job_params("order_by=nope").unwrap_err().status(), 400);
    }

    #[test]
    fn where_clause_numbers_placeholders() {
        let params = parse_job_params("job_state=running&is_alive=true").expect("valid");
        let (clause, binds) = where_clause(
            &params,
            &AliveThresholds {
                scheduler: 30.0,
                triggerer: 30.0,
                dag_processor: 30.0,
            },
        );
        assert!(clause.contains("j.state = $1"));
        assert!(clause.contains("= $2"));
        assert_eq!(binds.len(), 2);
    }
}
