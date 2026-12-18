//! `GET /api/v2/dagStats`.
//!
//! Source: `core_api/routes/public/dag_stats.py:60-95` and the `DagStats*` datamodels. The
//! response lists one entry per Dag that has Dag runs, each with one counter per `DagRunState` in
//! the enum's order (`queued`, `running`, `success`, `failed`), zero when absent. `dag_ids` is the
//! route's only filter; any other query key defers to the reference api-server.

use serde::Serialize;
use sqlx::{PgPool, Row};

use crate::dag_list::{ListError, percent_decode};

/// `DagRunState` order in `utils/state.py`; the API emits every state, including zeros.
const STATES: [&str; 4] = ["queued", "running", "success", "failed"];

#[derive(Debug, Serialize)]
pub struct DagStatsState {
    pub state: &'static str,
    pub count: i64,
}

#[derive(Debug, Serialize)]
pub struct DagStats {
    pub dag_id: String,
    pub dag_display_name: String,
    pub stats: Vec<DagStatsState>,
}

#[derive(Debug, Serialize)]
pub struct DagStatsCollection {
    pub dags: Vec<DagStats>,
    pub total_entries: i64,
}

impl DagStatsCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("DagStatsCollection always serialises")
    }
}

/// The `dag_ids` filter (`routes/public/dag_stats.py:62-69`): repeated values are the `IN` list.
/// `dagStats` has no pagination or ordering parameters, so any other key defers to the reference.
pub fn parse_stats_params(query: &str) -> Result<Option<Vec<String>>, ListError> {
    let mut ids = Vec::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode(raw_key);
        if key != "dag_ids" {
            return Err(ListError::Unsupported(key));
        }
        ids.push(percent_decode(raw_value));
    }
    Ok((!ids.is_empty()).then_some(ids))
}

pub async fn stats(
    pool: &PgPool,
    dag_ids: Option<&[String]>,
    readable: Option<&std::collections::HashSet<String>>,
) -> Result<DagStatsCollection, sqlx::Error> {
    let readable = readable.map(|ids| ids.iter().cloned().collect::<Vec<_>>());
    let rows = sqlx::query(
        r#"
        select dr.dag_id, dr.state, coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
               count(*) as count
        from dag_run dr
        join dag d on d.dag_id = dr.dag_id
        where ($1::text[] is null or dr.dag_id = any($1))
          and ($2::text[] is null or dr.dag_id = any($2))
        group by dr.dag_id, dr.state, d.dag_id, d.dag_display_name
        order by dr.dag_id
        "#,
    )
    .bind(dag_ids)
    .bind(&readable)
    .fetch_all(pool)
    .await?;

    // Keep the order the rows arrive in (Dag id) and fill every state per Dag.
    let mut order: Vec<String> = Vec::new();
    let mut display: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut counts: std::collections::HashMap<(String, String), i64> =
        std::collections::HashMap::new();
    for row in &rows {
        let dag_id: String = row.try_get("dag_id")?;
        let state: String = row.try_get("state")?;
        if !display.contains_key(&dag_id) {
            order.push(dag_id.clone());
        }
        display.insert(dag_id.clone(), row.try_get("dag_display_name")?);
        counts.insert((dag_id, state), row.try_get("count")?);
    }

    let dags: Vec<DagStats> = order
        .into_iter()
        .map(|dag_id| DagStats {
            stats: STATES
                .iter()
                .map(|state| DagStatsState {
                    state,
                    count: *counts
                        .get(&(dag_id.clone(), (*state).to_string()))
                        .unwrap_or(&0),
                })
                .collect(),
            dag_display_name: display.get(&dag_id).cloned().unwrap_or_default(),
            dag_id,
        })
        .collect();

    Ok(DagStatsCollection {
        total_entries: dags.len() as i64,
        dags,
    })
}

pub async fn dag_stats(
    dag_ids: Option<&[String]>,
    readable: Option<&std::collections::HashSet<String>>,
) -> Result<DagStatsCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    stats(pool, dag_ids, readable)
        .await
        .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_envelope_key_order() {
        let body = DagStatsCollection {
            dags: Vec::new(),
            total_entries: 0,
        }
        .to_json();
        assert_eq!(body, r#"{"dags":[],"total_entries":0}"#);
    }

    #[test]
    fn dag_ids_are_the_only_native_parameter() {
        assert_eq!(parse_stats_params("").expect("default"), None);
        assert_eq!(
            parse_stats_params("dag_ids=echo_diario&dag_ids=canary").expect("repeated"),
            Some(vec!["echo_diario".to_string(), "canary".to_string()])
        );
        assert_eq!(
            parse_stats_params("limit=1").expect_err("unsupported"),
            ListError::Unsupported("limit".to_string())
        );
    }

    #[test]
    fn states_follow_the_enum_order() {
        let body = DagStatsCollection {
            dags: vec![DagStats {
                dag_id: "canary".into(),
                dag_display_name: "canary".into(),
                stats: STATES
                    .iter()
                    .map(|state| DagStatsState { state, count: 0 })
                    .collect(),
            }],
            total_entries: 1,
        }
        .to_json();
        assert_eq!(
            body,
            r#"{"dags":[{"dag_id":"canary","dag_display_name":"canary","stats":[{"state":"queued","count":0},{"state":"running","count":0},{"state":"success","count":0},{"state":"failed","count":0}]}],"total_entries":1}"#
        );
    }
}
