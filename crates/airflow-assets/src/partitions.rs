//! `GET /ui/assets/{asset_id}/partitions`: partition keys of an asset with their status.
//!
//! Sources: `api_fastapi/core_api/routes/ui/assets.py:411-671`
//! (`_build_asset_partition_status_subquery`, `_build_partition_order`, `get_asset_partitions`) and
//! `api_fastapi/core_api/datamodels/ui/assets.py:67-105` (response shapes). The readable-Dag filter
//! runs before the ranking so hidden runs and events never reach counts or rows.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, QueryBuilder, Row};

use crate::port::{QueryError, isoformat_z_opt, parse_non_negative};
use crate::upstream_events::triggering_events;

const FALLBACK_PAGE_LIMIT: i64 = 50;
const MAX_PAGE_LIMIT: i64 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionStatus {
    Materialized,
    InProgress,
    Failed,
}

impl PartitionStatus {
    pub const ALL: [Self; 3] = [Self::Materialized, Self::InProgress, Self::Failed];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Materialized => "materialized",
            Self::InProgress => "in_progress",
            Self::Failed => "failed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionSort {
    PartitionKey,
    Status,
    LastEventTimestamp,
    LastProducerRun,
}

impl PartitionSort {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "partition_key" => Some(Self::PartitionKey),
            "status" => Some(Self::Status),
            "last_event_timestamp" => Some(Self::LastEventTimestamp),
            "last_producer_run" => Some(Self::LastProducerRun),
            _ => None,
        }
    }

    const fn column(self) -> &'static str {
        match self {
            Self::PartitionKey => "partition_key",
            Self::Status => "status",
            Self::LastEventTimestamp => "last_event_timestamp",
            Self::LastProducerRun => "run_start_date",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionsParams {
    pub asset_id: i32,
    pub limit: i64,
    pub offset: i64,
    pub sort: PartitionSort,
    pub descending: bool,
    pub partition_key_pattern: Option<String>,
    pub statuses: Vec<PartitionStatus>,
}

fn query_values(query: &str, name: &str) -> Vec<String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (crate::port::percent_decode(key) == name).then(|| crate::port::percent_decode(value))
        })
        .collect()
}

fn last_query_value(query: &str, name: &str) -> Option<String> {
    query_values(query, name).into_iter().next_back()
}

fn config_int(key: &str, default: i64) -> i64 {
    airflow_config::get("api", key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn invalid(field: &'static str, input: &str, message: &str, kind: &'static str) -> QueryError {
    QueryError::Invalid {
        field,
        input: input.to_string(),
        message: message.to_string(),
        kind,
        ctx: None,
    }
}

/// Parses the BFF query string. `asset_id` is folded into the query because a server function
/// cannot own the reference path; all other parameters match `get_asset_partitions`.
pub fn parse(query: &str) -> Result<PartitionsParams, QueryError> {
    let raw_asset = last_query_value(query, "asset_id").unwrap_or_default();
    let asset_id = raw_asset.parse::<i32>().map_err(|_| {
        invalid(
            "asset_id",
            &raw_asset,
            "Input should be a valid integer, unable to parse string as an integer",
            "int_parsing",
        )
    })?;

    let maximum = config_int("maximum_page_limit", MAX_PAGE_LIMIT);
    let fallback = config_int("fallback_page_limit", FALLBACK_PAGE_LIMIT).min(maximum);
    let limit = match last_query_value(query, "limit") {
        Some(raw) => parse_non_negative("limit", &raw)?.min(maximum as i128) as i64,
        None => fallback,
    };
    let offset = match last_query_value(query, "offset") {
        Some(raw) => parse_non_negative("offset", &raw)?.min(i64::MAX as i128) as i64,
        None => 0,
    };

    let raw_statuses = query_values(query, "status");
    let statuses = if raw_statuses.is_empty() {
        PartitionStatus::ALL.to_vec()
    } else {
        let mut selected = [false; 3];
        for raw in raw_statuses {
            let status = PartitionStatus::parse(&raw).ok_or_else(|| {
                invalid(
                    "status",
                    &raw,
                    "Input should be 'materialized', 'in_progress' or 'failed'",
                    "literal_error",
                )
            })?;
            selected[status as usize] = true;
        }
        PartitionStatus::ALL
            .into_iter()
            .filter(|status| selected[*status as usize])
            .collect()
    };

    let raw_order = last_query_value(query, "order_by").unwrap_or_else(|| "-partition_key".into());
    let (descending, sort_name) = match raw_order.strip_prefix('-') {
        Some(name) => (true, name),
        None => (false, raw_order.as_str()),
    };
    let sort =
        PartitionSort::parse(sort_name).ok_or_else(|| QueryError::Disallowed(raw_order.clone()))?;

    let partition_key_pattern =
        last_query_value(query, "partition_key_pattern").filter(|value| !value.is_empty());

    Ok(PartitionsParams {
        asset_id,
        limit,
        offset,
        sort,
        descending,
        partition_key_pattern,
        statuses,
    })
}

fn escape_like(value: &str) -> String {
    let mut escaped = value.replace('/', "//");
    escaped = escaped.replace('%', "/%").replace('_', "/_");
    escaped
}

fn order_clause(sort: PartitionSort, descending: bool) -> String {
    let column = sort.column();
    let direction = if descending { "desc" } else { "asc" };
    let key = format!("case when {column} is null then 1 else 0 end, {column} {direction}");
    if sort == PartitionSort::PartitionKey {
        key
    } else {
        format!("{key}, partition_key asc")
    }
}

fn build_sql(params: &PartitionsParams, has_readable: bool) -> String {
    let mut next = 2usize;
    let readable_placeholder = if has_readable {
        let placeholder = format!("${next}");
        next += 1;
        Some(placeholder)
    } else {
        None
    };
    let event_readable = readable_placeholder
        .as_ref()
        .map(|placeholder| {
            format!(" and (e.source_dag_id = any({placeholder}) or e.source_dag_id is null)")
        })
        .unwrap_or_default();
    let run_readable = readable_placeholder
        .as_ref()
        .map(|placeholder| format!(" and dr.dag_id = any({placeholder})"))
        .unwrap_or_default();
    let pattern_filter = match &params.partition_key_pattern {
        Some(_) => {
            let placeholder = format!("${next}");
            next += 1;
            format!(" and partition_key ilike ('%' || {placeholder} || '%') escape '/'")
        }
        None => String::new(),
    };
    let limit_placeholder = format!("${next}");
    let offset_placeholder = format!("${}", next + 1);
    let selected = params
        .statuses
        .iter()
        .map(|status| format!("'{}'", status.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let order = order_clause(params.sort, params.descending);

    format!(
        "with ranked_events as (\
            select e.partition_key as partition_key, e.id as event_id, \
                   e.\"timestamp\" as event_timestamp, \
                   row_number() over (\
                       partition by e.partition_key \
                       order by e.\"timestamp\" desc, e.id desc\
                   ) as position \
              from asset_event e \
             where e.asset_id = $1 and e.partition_key is not null{event_readable}\
        ), \
        last_events as (\
            select partition_key, event_id, event_timestamp \
              from ranked_events where position = 1\
        ), \
        key_overriding_runs as (\
            select e.source_dag_id as dag_id, e.source_run_id as run_id \
              from asset_event e \
              join dag_run sr on sr.dag_id = e.source_dag_id and sr.run_id = e.source_run_id \
             where e.asset_id = $1 and e.partition_key is not null \
             group by e.source_dag_id, e.source_run_id \
            having sum(case when e.partition_key = sr.partition_key then 1 else 0 end) = 0\
        ), \
        ranked_runs as (\
            select dr.partition_key as partition_key, dr.dag_id as run_dag_id, \
                   dr.run_id as run_id, dr.state as run_state, \
                   dr.start_date as run_start_date, dr.end_date as run_end_date, \
                   coalesce(dr.queued_at, dr.start_date, dr.run_after) as attempt_began_at, \
                   row_number() over (\
                       partition by dr.partition_key \
                       order by coalesce(dr.queued_at, dr.start_date, dr.run_after) desc, dr.id desc\
                   ) as position \
              from dag_run dr \
              left join key_overriding_runs kor \
                on kor.dag_id = dr.dag_id and kor.run_id = dr.run_id \
             where dr.dag_id in (\
                       select tor.dag_id from task_outlet_asset_reference tor \
                        where tor.asset_id = $1\
                   ) \
               and dr.partition_key is not null{run_readable} \
               and kor.run_id is null\
        ), \
        last_runs as (\
            select partition_key, run_dag_id, run_id, run_state, run_start_date, run_end_date, \
                   attempt_began_at \
              from ranked_runs where position = 1\
        ), \
        partition_keys as (\
            select partition_key from last_events \
            union \
            select partition_key from last_runs\
        ), \
        asset_partitions as (\
            select k.partition_key, \
                   case \
                     when lr.run_state in ('queued', 'running') \
                          and (le.event_id is null or le.event_timestamp < lr.attempt_began_at) \
                       then 'in_progress' \
                     when lr.run_state = 'failed' \
                          and (le.event_id is null or le.event_timestamp < lr.attempt_began_at) \
                       then 'failed' \
                     when le.event_id is not null then 'materialized' \
                     else null \
                   end as status, \
                   le.event_id as last_event_id, \
                   le.event_timestamp as last_event_timestamp, \
                   lr.run_dag_id, lr.run_id, lr.run_state, lr.run_start_date, lr.run_end_date \
              from partition_keys k \
              left join last_events le on le.partition_key = k.partition_key \
              left join last_runs lr on lr.partition_key = k.partition_key\
        ), \
        filtered_partitions as (\
            select partition_key, status, last_event_id, last_event_timestamp, \
                   run_dag_id, run_id, run_state, run_start_date, run_end_date \
              from asset_partitions \
             where status is not null{pattern_filter}\
        ), \
        partition_counts as (\
            select coalesce(sum(case when status = 'materialized' then 1 else 0 end), 0)::bigint as materialized_count, \
                   coalesce(sum(case when status = 'in_progress' then 1 else 0 end), 0)::bigint as in_progress_count, \
                   coalesce(sum(case when status = 'failed' then 1 else 0 end), 0)::bigint as failed_count \
              from filtered_partitions\
        ), \
        partition_page as (\
            select partition_key, status, last_event_id, last_event_timestamp, \
                   run_dag_id, run_id, run_state, run_start_date, run_end_date \
              from filtered_partitions \
             where status in ({selected}) \
             order by {order} \
             limit {limit_placeholder} offset {offset_placeholder}\
        ) \
        select partition_counts.materialized_count, partition_counts.in_progress_count, \
               partition_counts.failed_count, \
               partition_page.partition_key, partition_page.status, \
               partition_page.last_event_id, partition_page.last_event_timestamp, \
               partition_page.run_dag_id, partition_page.run_id, partition_page.run_state, \
               partition_page.run_start_date, partition_page.run_end_date \
          from partition_counts \
          left join partition_page on true \
         order by {order}"
    )
}

#[derive(Debug, Serialize)]
pub struct ProducerRun {
    pub dag_id: String,
    pub run_id: String,
    pub state: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ConsumerRun {
    pub run_id: String,
    pub dag_id: String,
    pub logical_date: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub state: String,
    pub data_interval_start: Option<String>,
    pub data_interval_end: Option<String>,
    pub partition_key: Option<String>,
    pub triggering: bool,
}

#[derive(Debug, Serialize)]
pub struct Partition {
    pub partition_key: String,
    pub status: String,
    pub last_event_id: Option<i32>,
    pub last_event_timestamp: Option<String>,
    pub last_producer_run: Option<ProducerRun>,
    pub consumer_runs: Vec<ConsumerRun>,
}

#[derive(Debug, Serialize)]
pub struct StatusCounts {
    pub materialized: i64,
    pub in_progress: i64,
    pub failed: i64,
}

impl StatusCounts {
    fn count(&self, status: PartitionStatus) -> i64 {
        match status {
            PartitionStatus::Materialized => self.materialized,
            PartitionStatus::InProgress => self.in_progress,
            PartitionStatus::Failed => self.failed,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Collection {
    pub partitions: Vec<Partition>,
    pub total_entries: i64,
    pub status_counts: StatusCounts,
}

impl Collection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("AssetPartitionCollection always serialises")
    }
}

pub async fn partitions(
    pool: &PgPool,
    params: &PartitionsParams,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Option<Collection>, sqlx::Error> {
    let exists: Option<i32> = sqlx::query_scalar("select id from asset where id = $1")
        .bind(params.asset_id)
        .fetch_optional(pool)
        .await?;
    if exists.is_none() {
        return Ok(None);
    }

    let sql = build_sql(params, readable_dags.is_some());
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(params.asset_id);
    if let Some(readable) = readable_dags {
        query = query.bind(readable.iter().cloned().collect::<Vec<_>>());
    }
    if params.partition_key_pattern.is_some() {
        query = query.bind(escape_like(
            params.partition_key_pattern.as_deref().unwrap_or_default(),
        ));
    }
    let rows = query
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await?;
    let first = rows.first().ok_or(sqlx::Error::RowNotFound)?;
    let status_counts = StatusCounts {
        materialized: first.try_get("materialized_count")?,
        in_progress: first.try_get("in_progress_count")?,
        failed: first.try_get("failed_count")?,
    };
    let total_entries = params
        .statuses
        .iter()
        .map(|status| status_counts.count(*status))
        .sum();

    let mut partitions = Vec::new();
    for row in &rows {
        let Some(partition_key) = row.try_get::<Option<String>, _>("partition_key")? else {
            continue;
        };
        let run_dag_id: Option<String> = row.try_get("run_dag_id")?;
        let last_producer_run = match run_dag_id {
            Some(dag_id) => Some(ProducerRun {
                dag_id,
                run_id: row
                    .try_get::<Option<String>, _>("run_id")?
                    .unwrap_or_default(),
                state: row
                    .try_get::<Option<String>, _>("run_state")?
                    .unwrap_or_default(),
                start_date: isoformat_z_opt(
                    row.try_get::<Option<DateTime<Utc>>, _>("run_start_date")?,
                ),
                end_date: isoformat_z_opt(row.try_get::<Option<DateTime<Utc>>, _>("run_end_date")?),
            }),
            None => None,
        };
        partitions.push(Partition {
            partition_key,
            status: row
                .try_get::<Option<String>, _>("status")?
                .unwrap_or_default(),
            last_event_id: row.try_get("last_event_id")?,
            last_event_timestamp: isoformat_z_opt(
                row.try_get::<Option<DateTime<Utc>>, _>("last_event_timestamp")?,
            ),
            last_producer_run,
            consumer_runs: Vec::new(),
        });
    }

    let event_ids: Vec<i32> = partitions
        .iter()
        .filter_map(|partition| partition.last_event_id)
        .collect();
    if !event_ids.is_empty() {
        let mut consumer_query = QueryBuilder::new(
            "select dae.event_id, dr.id as run_pk, dr.run_id, dr.dag_id, dr.logical_date, \
                    dr.start_date, dr.end_date, dr.state, dr.data_interval_start, \
                    dr.data_interval_end, dr.partition_key \
               from dagrun_asset_event dae \
               join dag_run dr on dr.id = dae.dag_run_id \
              where dae.event_id = any(",
        );
        consumer_query.push_bind(event_ids);
        consumer_query.push(")");
        if let Some(readable) = readable_dags {
            consumer_query.push(" and dr.dag_id = any(");
            consumer_query.push_bind(readable.iter().cloned().collect::<Vec<_>>());
            consumer_query.push(")");
        }
        consumer_query.push(" order by dr.id");
        let run_rows = consumer_query.build().fetch_all(pool).await?;
        let run_pks: Vec<i32> = run_rows
            .iter()
            .map(|row| row.try_get("run_pk"))
            .collect::<Result<_, _>>()?;
        let triggering = triggering_events(pool, &run_pks).await?;
        let mut consumer_runs: HashMap<i32, Vec<ConsumerRun>> = HashMap::new();
        for row in &run_rows {
            let event_id: i32 = row.try_get("event_id")?;
            let run_pk: i32 = row.try_get("run_pk")?;
            let state: String = row
                .try_get::<Option<String>, _>("state")?
                .unwrap_or_default();
            consumer_runs
                .entry(event_id)
                .or_default()
                .push(ConsumerRun {
                    run_id: row.try_get("run_id")?,
                    dag_id: row.try_get("dag_id")?,
                    logical_date: isoformat_z_opt(
                        row.try_get::<Option<DateTime<Utc>>, _>("logical_date")?,
                    ),
                    start_date: isoformat_z_opt(
                        row.try_get::<Option<DateTime<Utc>>, _>("start_date")?,
                    ),
                    end_date: isoformat_z_opt(row.try_get::<Option<DateTime<Utc>>, _>("end_date")?),
                    state,
                    data_interval_start: isoformat_z_opt(
                        row.try_get::<Option<DateTime<Utc>>, _>("data_interval_start")?,
                    ),
                    data_interval_end: isoformat_z_opt(
                        row.try_get::<Option<DateTime<Utc>>, _>("data_interval_end")?,
                    ),
                    partition_key: row.try_get("partition_key")?,
                    triggering: triggering.get(&run_pk) == Some(&event_id),
                });
        }
        for partition in &mut partitions {
            if let Some(event_id) = partition.last_event_id {
                partition.consumer_runs = consumer_runs.remove(&event_id).unwrap_or_default();
            }
        }
    }

    Ok(Some(Collection {
        partitions,
        total_entries,
        status_counts,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_route() {
        let params = parse("asset_id=7").expect("defaults");
        assert_eq!(params.asset_id, 7);
        assert_eq!(params.limit, 50);
        assert_eq!(params.offset, 0);
        assert_eq!(params.sort, PartitionSort::PartitionKey);
        assert!(params.descending);
        assert_eq!(params.partition_key_pattern, None);
        assert_eq!(params.statuses, PartitionStatus::ALL);
    }

    #[test]
    fn limits_are_clamped_and_negatives_are_a_pydantic_422() {
        let params = parse("asset_id=7&limit=500&offset=3").expect("clamped");
        assert_eq!(params.limit, 100);
        assert_eq!(params.offset, 3);
        assert_eq!(parse("asset_id=7&limit=0").expect("zero").limit, 0);
        let err = parse("asset_id=7&limit=-1").expect_err("negative");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains(r#""loc":["query","limit"]"#));
    }

    #[test]
    fn status_is_repeatable_literal_and_empty_pattern_is_ignored() {
        let params = parse("asset_id=7&status=failed&status=in_progress&partition_key_pattern=")
            .expect("selected");
        assert_eq!(
            params.statuses,
            vec![PartitionStatus::InProgress, PartitionStatus::Failed]
        );
        assert_eq!(params.partition_key_pattern, None);
        let err = parse("asset_id=7&status=missing").expect_err("invalid status");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("literal_error"));
    }

    #[test]
    fn invalid_order_keeps_the_raw_value_including_the_sign() {
        let err = parse("asset_id=7&order_by=-missing").expect_err("invalid order");
        assert_eq!(err.status(), 400);
        assert_eq!(
            err.body(),
            r#"{"detail":"Ordering with '-missing' is disallowed or the attribute does not exist on the model"}"#
        );
        assert!(parse("asset_id=7&order_by=").is_err());
        let params = parse("asset_id=7&order_by=last_producer_run").expect("valid");
        assert_eq!(params.sort, PartitionSort::LastProducerRun);
        assert!(!params.descending);
    }

    #[test]
    fn pattern_matching_escapes_sql_like_wildcards() {
        assert_eq!(escape_like("100%"), "100/%");
        assert_eq!(escape_like("a_b"), "a/_b");
        assert_eq!(escape_like("a/b"), "a//b");
        assert_eq!(escape_like("/%_"), "///%/_");
        let params = parse(
            "asset_id=7&order_by=status&status=failed&\
             partition_key_pattern=100%25&limit=10&offset=2",
        )
        .expect("query");
        let sql = build_sql(&params, true);
        assert!(sql.contains("e.source_dag_id = any($2)"));
        assert!(sql.contains("dr.dag_id = any($2)"));
        assert!(sql.contains("partition_key ilike ('%' || $3 || '%') escape '/'"));
        assert!(sql.contains("where status in ('failed')"));
        assert!(sql.contains("limit $4 offset $5"));
        assert!(sql.contains(
            "order by case when status is null then 1 else 0 end, status asc, partition_key asc"
        ));
        assert!(sql.contains("coalesce(dr.queued_at, dr.start_date, dr.run_after)"));
        assert!(sql.contains("left join partition_page on true"));
        assert!(!build_sql(&parse("asset_id=7").unwrap(), false).contains("escape '/'"));
    }
}
