//! `/ui/dags/{dag_id}/dagRuns/{dag_run_id}` reads for the Dag run detail page (RT-12).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `core_api/routes/public/dag_run.py:130-158` (`GET …/dagRuns/{dag_run_id}`, the 404 body);
//! - `core_api/routes/public/dag_run.py:275-320` (`GET …/upstreamAssetEvents`, joins the events
//!   through `dagrun_asset_event`, ordered by event id);
//! - `core_api/routes/ui/dag_runs.py:37-63` (`GET …/dagRuns/{dag_run_id}/stats`) and
//!   `core_api/services/ui/dag_run.py:26-61` (mean, mode over second-rounded durations, linear
//!   interpolated percentiles, the last 100 successful/failed runs).
//!
//! The run record itself reuses `airflow-dags`, which owns the SQL and the REST shape; this
//! module only adds the two UI-only reads the run page mounts.

use std::collections::{BTreeMap, HashSet};

use serde::Serialize;

use crate::error::ApiError;

/// `DagRunStatsResponse`: `duration` is `null` until the Dag has a completed run.
#[derive(Debug, Serialize)]
struct DagRunStats {
    duration: Option<DurationStats>,
}

/// `DurationStats` (`datamodels/ui/dag_runs.py:44-52`).
#[derive(Debug, PartialEq, Serialize)]
struct DurationStats {
    mean: f64,
    mode: Option<f64>,
    p50: f64,
    p90: f64,
    p95: f64,
    p99: f64,
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}`.
pub async fn dag_run(dag_id: &str, run_id: &str) -> Result<Option<String>, ApiError> {
    Ok(airflow_dags::dag_run(dag_id, run_id)
        .await
        .map_err(ApiError::Internal)?
        .map(|run| run.to_json()))
}

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/stats`.
pub async fn dag_run_stats(dag_id: &str, run_id: &str) -> Result<Option<String>, ApiError> {
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let exists: Option<i32> =
        sqlx::query_scalar("select 1 from dag_run where dag_id = $1 and run_id = $2 limit 1")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?;
    if exists.is_none() {
        return Ok(None);
    }
    let durations: Vec<f64> = sqlx::query_scalar(
        "select extract(epoch from (end_date - start_date))::float8 \
           from dag_run \
          where dag_id = $1 and state in ('success', 'failed') \
            and start_date is not null and end_date is not null \
          order by run_after desc limit 100",
    )
    .bind(dag_id)
    .fetch_all(pool)
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?;
    let stats = DagRunStats {
        duration: compute_duration_stats(&durations),
    };
    serde_json::to_string(&stats)
        .map(Some)
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents`.
pub async fn upstream_asset_events(
    dag_id: &str,
    run_id: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<Option<String>, ApiError> {
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    airflow_assets::upstream_events::upstream_events(pool, dag_id, run_id, readable_dags)
        .await
        .map(|collection| collection.map(|events| events.to_json()))
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs`.
///
/// The reference streams structured log lines from the triggerer/executor callback folder. This
/// native read returns the same file text line by line; the fixture stack has no callback log
/// files, so a missing path yields the reference's "No logs found." line.
pub async fn callback_logs(
    dag_id: &str,
    run_id: &str,
    callback_id: &str,
) -> Result<Option<Vec<String>>, ApiError> {
    for (name, value) in [
        ("dag_id", dag_id),
        ("dag_run_id", run_id),
        ("callback_id", callback_id),
    ] {
        if !safe_log_component(value) {
            return Err(ApiError::BadRequest(format!(
                "Invalid characters in {name}"
            )));
        }
    }
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let callback_type: Option<String> = sqlx::query_scalar(
        "select c.type from callback c \
           join deadline d on d.callback_id = c.id \
           join dag_run dr on dr.id = d.dagrun_id \
          where c.id::text = $1 and dr.dag_id = $2 and dr.run_id = $3 \
          limit 1",
    )
    .bind(callback_id)
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| ApiError::Internal(error.to_string()))?;
    let Some(callback_type) = callback_type else {
        return Ok(None);
    };
    let relative = if callback_type == "triggerer" {
        format!("triggerer_callbacks/{dag_id}/{run_id}/{callback_id}/callback.log")
    } else {
        format!("executor_callbacks/{dag_id}/{run_id}/{callback_id}")
    };
    Ok(Some(read_log_lines(&relative)))
}

/// `_SAFE_PATH_COMPONENT` (`utils/log/path_log_reader.py:41`).
fn safe_log_component(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value.chars().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '+' | '-' | '~' | '@')
        })
}

/// `FileTaskHandler._read_from_local`: a file, or every file in a folder, oldest name first.
fn read_log_lines(relative: &str) -> Vec<String> {
    let base = airflow_config::get("logging", "base_log_folder")
        .unwrap_or_else(|| "/opt/airflow/logs".to_string());
    let path = std::path::Path::new(&base).join(relative);
    let mut lines = Vec::new();
    if path.is_dir() {
        let mut files: Vec<_> = std::fs::read_dir(&path)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.path())
                    .collect()
            })
            .unwrap_or_default();
        files.sort();
        for file in files {
            append_lines(&file, &mut lines);
        }
    } else {
        append_lines(&path, &mut lines);
    }
    if lines.is_empty() {
        lines.push("No logs found.".to_string());
    }
    lines
}

fn append_lines(path: &std::path::Path, lines: &mut Vec<String>) {
    if let Ok(content) = std::fs::read_to_string(path) {
        lines.extend(content.lines().map(str::to_string));
    }
}

/// Python's `statistics.mode` over second-rounded durations: the smallest value when several tie./// The mode is `None` when every run has a unique duration.
fn compute_duration_stats(durations: &[f64]) -> Option<DurationStats> {
    if durations.is_empty() {
        return None;
    }
    let mut sorted = durations.to_vec();
    sorted.sort_by(f64::total_cmp);

    let mut counts: BTreeMap<i64, usize> = BTreeMap::new();
    for duration in &sorted {
        *counts.entry(duration.round_ties_even() as i64).or_default() += 1;
    }
    let max_count = counts.values().copied().max().unwrap_or(0);
    let mode = (max_count > 1).then(|| {
        counts
            .iter()
            .find(|(_, count)| **count == max_count)
            .map(|(value, _)| *value as f64)
            .unwrap_or_default()
    });

    let percentile = |p: f64| {
        let index = (sorted.len() as f64 - 1.0) * p / 100.0;
        let low = index.floor() as usize;
        let high = (low + 1).min(sorted.len() - 1);
        sorted[low] + (sorted[high] - sorted[low]) * (index - low as f64)
    };
    let mean = sorted.iter().sum::<f64>() / sorted.len() as f64;
    Some(DurationStats {
        mean: round3(mean),
        mode: mode.map(round3),
        p50: round3(percentile(50.0)),
        p90: round3(percentile(90.0)),
        p95: round3(percentile(95.0)),
        p99: round3(percentile(99.0)),
    })
}

fn round3(value: f64) -> f64 {
    (value * 1_000.0).round_ties_even() / 1_000.0
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_history_has_no_stats() {
        assert_eq!(compute_duration_stats(&[]), None);
    }

    #[test]
    fn one_run_has_its_duration_in_every_stat_and_no_mode() {
        let stats = compute_duration_stats(&[48.0]).expect("stats");
        assert_eq!(
            stats,
            DurationStats {
                mean: 48.0,
                mode: None,
                p50: 48.0,
                p90: 48.0,
                p95: 48.0,
                p99: 48.0,
            }
        );
    }

    #[test]
    fn percentiles_interpolate_and_the_mode_is_the_smallest_tie() {
        let stats = compute_duration_stats(&[48.0, 125.0, 48.0, 60.5]).expect("stats");
        assert_eq!(stats.mean, 70.375);
        assert_eq!(stats.mode, Some(48.0));
        // Sorted: 48, 48, 60.5, 125; idx = 3 * p / 100.
        assert_eq!(stats.p50, 54.25);
        assert_eq!(stats.p90, 105.65);
        assert_eq!(stats.p99, 123.065);
    }

    #[test]
    fn the_mode_rounds_like_python() {
        // Python's round() is round-half-even: 48.5 -> 48, 49.5 -> 50.
        let stats = compute_duration_stats(&[48.5, 48.5, 49.5, 49.5]).expect("stats");
        assert_eq!(stats.mode, Some(48.0));
    }
}
