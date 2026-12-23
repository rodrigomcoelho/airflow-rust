//! `DagRun._check_last_n_dagruns_failed` (`models/dagrun.py:1049-1093`): pause a Dag whose last
//! N runs all failed.
//!
//! 3.4.1 calls it from one place only, the task-failure branch of `DagRun.update_state`
//! (`dagrun.py:1400-1408`), after the run row is set to failed. The deadlock branch, the
//! `dagrun_timeout` path and an API-set run state do not call it, so neither do their ports.
//! The finishing run counts because its state is written before the query (the reference relies
//! on the SQLAlchemy autoflush; here the `update` is in the same transaction, earlier).

use sqlx::{Postgres, Transaction};

/// Pause the Dag when its last `limit` runs (by `run_after desc, id desc`) all failed.
///
/// Returns whether the Dag row was paused. `limit <= 0` turns the feature off and runs no query,
/// which is nearly every Dag. The limit comes from the serialized Dag, like 3.4.1, never from the
/// `dag` row (the row is written from the same value by the Dag processor).
pub(crate) async fn check_last_n_dagruns_failed(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    limit: i64,
) -> Result<bool, sqlx::Error> {
    if limit <= 0 {
        return Ok(false);
    }
    // Plain columns on purpose: `dag_id` and `run_after` are indexed separately, so the planner
    // can scan the Dag's runs or walk `run_after` backwards; no index is added because the schema
    // mirrors 3.4.1.
    let states: Vec<Option<String>> = sqlx::query_scalar(
        "select state from dag_run where dag_id = $1 order by run_after desc, id desc limit $2",
    )
    .bind(dag_id)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;
    if (states.len() as i64) < limit
        || !states
            .iter()
            .all(|state| state.as_deref() == Some("failed"))
    {
        return Ok(false);
    }
    // `DagModel` update: every run whose check passes writes it, even if the Dag is paused
    // already, so two runs finishing together write two log rows (as 3.4.1 does).
    sqlx::query("update dag set is_paused = true, is_draining = false where dag_id = $1")
        .bind(dag_id)
        .execute(&mut **tx)
        .await?;
    // The metric `dag.auto_paused` has no statsd pipeline in the native scheduler (metrics are
    // out of v1, see docs/FUNCTIONAL_GAPS_SCHEDULER.md).
    let extra = format!("[('dag_id', '{dag_id}'), ('is_paused', True)]");
    sqlx::query(
        r#"
        insert into log (dttm, event, dag_id, owner, owner_display_name, extra)
        values (now(), 'paused', $1, 'scheduler', 'Scheduler', $2)
        "#,
    )
    .bind(dag_id)
    .bind(extra)
    .execute(&mut **tx)
    .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use airflow_db::scratch::ScratchDatabase;
    use sqlx::{PgPool, Postgres, Transaction};

    use super::check_last_n_dagruns_failed;

    async fn dag(tx: &mut Transaction<'_, Postgres>, dag_id: &str, draining: bool) {
        sqlx::query(
            "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing",
        )
        .execute(&mut **tx)
        .await
        .expect("bundle");
        sqlx::query(
            r#"
            insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                             bundle_name, fileloc, timetable_type, partition_mapper_info,
                             max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, has_import_errors, fail_fast,
                             timetable_asset_gated)
            values ($1, false, $2, false, false, 'dags-folder', '/dags/' || $1 || '.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false,
                    false, false)
            "#,
        )
        .bind(dag_id)
        .bind(draining)
        .execute(&mut **tx)
        .await
        .expect("dag");
    }

    async fn run(
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
        id: i32,
        run_after: &str,
        state: Option<&str>,
    ) {
        sqlx::query(
            r#"
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
            values ($1, $2, $3, 'manual', $4::timestamptz, $5,
                    $4::timestamptz + make_interval(secs => $1::double precision))
            "#,
        )
        .bind(id)
        .bind(dag_id)
        .bind(format!("run-{id}"))
        .bind(run_after)
        .bind(state)
        .execute(&mut **tx)
        .await
        .expect("run");
    }

    async fn paused(tx: &mut Transaction<'_, Postgres>, dag_id: &str) -> (bool, bool) {
        sqlx::query_as("select is_paused, is_draining from dag where dag_id = $1")
            .bind(dag_id)
            .fetch_one(&mut **tx)
            .await
            .expect("dag row")
    }

    async fn pause_logs(
        tx: &mut Transaction<'_, Postgres>,
        dag_id: &str,
    ) -> Vec<(String, String, String, String)> {
        sqlx::query_as(
            "select event, owner, owner_display_name, extra from log where dag_id = $1 order by id",
        )
        .bind(dag_id)
        .fetch_all(&mut **tx)
        .await
        .expect("log rows")
    }

    /// Every statement of the check against the real schema: the last-N query (run_after and
    /// id ordering, fewer than N, a success in between, a null state, limit 0), the pause update
    /// and the log insert with the exact 3.4.1 text.
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn pauses_only_when_the_last_n_runs_all_failed() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = ScratchDatabase::migrated(&server).await;
        let pool: &PgPool = scratch.pool();
        let mut tx = pool.begin().await.expect("transaction");

        // A: two failed runs, the Dag draining: paused, draining cleared, one log row.
        dag(&mut tx, "auto_pause_a", true).await;
        run(
            &mut tx,
            "auto_pause_a",
            1,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        run(
            &mut tx,
            "auto_pause_a",
            2,
            "2026-01-02T00:00:00Z",
            Some("failed"),
        )
        .await;
        assert!(
            check_last_n_dagruns_failed(&mut tx, "auto_pause_a", 2)
                .await
                .expect("check a")
        );
        assert_eq!(paused(&mut tx, "auto_pause_a").await, (true, false));
        assert_eq!(
            pause_logs(&mut tx, "auto_pause_a").await,
            vec![(
                "paused".to_string(),
                "scheduler".to_string(),
                "Scheduler".to_string(),
                "[('dag_id', 'auto_pause_a'), ('is_paused', True)]".to_string()
            )]
        );

        // B: fewer than N runs in total: no pause.
        dag(&mut tx, "auto_pause_b", false).await;
        run(
            &mut tx,
            "auto_pause_b",
            10,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        assert!(
            !check_last_n_dagruns_failed(&mut tx, "auto_pause_b", 2)
                .await
                .expect("check b")
        );
        assert_eq!(paused(&mut tx, "auto_pause_b").await, (false, false));

        // C: ordered by run_after, not by id: the newest run by id is old by run_after.
        dag(&mut tx, "auto_pause_c", false).await;
        run(
            &mut tx,
            "auto_pause_c",
            101,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        run(
            &mut tx,
            "auto_pause_c",
            102,
            "2026-01-02T00:00:00Z",
            Some("failed"),
        )
        .await;
        run(
            &mut tx,
            "auto_pause_c",
            103,
            "2026-01-03T00:00:00Z",
            Some("success"),
        )
        .await;
        assert!(
            !check_last_n_dagruns_failed(&mut tx, "auto_pause_c", 2)
                .await
                .expect("check c")
        );
        assert_eq!(paused(&mut tx, "auto_pause_c").await, (false, false));

        // D: same run_after: the id desc tie-break picks the newer id (success) first.
        dag(&mut tx, "auto_pause_d", false).await;
        run(
            &mut tx,
            "auto_pause_d",
            111,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        run(
            &mut tx,
            "auto_pause_d",
            112,
            "2026-01-01T00:00:00Z",
            Some("success"),
        )
        .await;
        assert!(
            !check_last_n_dagruns_failed(&mut tx, "auto_pause_d", 1)
                .await
                .expect("check d")
        );
        assert_eq!(paused(&mut tx, "auto_pause_d").await, (false, false));

        // E: a null state is not failed.
        dag(&mut tx, "auto_pause_e", false).await;
        run(&mut tx, "auto_pause_e", 120, "2026-01-01T00:00:00Z", None).await;
        assert!(
            !check_last_n_dagruns_failed(&mut tx, "auto_pause_e", 1)
                .await
                .expect("check e")
        );
        assert_eq!(paused(&mut tx, "auto_pause_e").await, (false, false));

        // F: limit 0 (the default) is off: no pause and no log row.
        dag(&mut tx, "auto_pause_f", false).await;
        run(
            &mut tx,
            "auto_pause_f",
            130,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        assert!(
            !check_last_n_dagruns_failed(&mut tx, "auto_pause_f", 0)
                .await
                .expect("check f")
        );
        assert_eq!(paused(&mut tx, "auto_pause_f").await, (false, false));
        assert!(pause_logs(&mut tx, "auto_pause_f").await.is_empty());

        // G: two runs finishing together: each check writes its own log row, as 3.4.1 does.
        dag(&mut tx, "auto_pause_g", false).await;
        run(
            &mut tx,
            "auto_pause_g",
            140,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        run(
            &mut tx,
            "auto_pause_g",
            141,
            "2026-01-02T00:00:00Z",
            Some("failed"),
        )
        .await;
        assert!(
            check_last_n_dagruns_failed(&mut tx, "auto_pause_g", 2)
                .await
                .expect("g1")
        );
        assert!(
            check_last_n_dagruns_failed(&mut tx, "auto_pause_g", 2)
                .await
                .expect("g2")
        );
        assert_eq!(pause_logs(&mut tx, "auto_pause_g").await.len(), 2);

        tx.rollback().await.expect("rollback");
    }

    /// The finishing run counts: its state is written earlier in the same transaction (the
    /// reference relies on the session autoflush before the query).
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn the_uncommitted_finishing_run_counts() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = ScratchDatabase::migrated(&server).await;
        let pool: &PgPool = scratch.pool();
        let mut tx = pool.begin().await.expect("transaction");
        dag(&mut tx, "auto_pause_flush", false).await;
        run(
            &mut tx,
            "auto_pause_flush",
            1,
            "2026-01-01T00:00:00Z",
            Some("failed"),
        )
        .await;
        run(
            &mut tx,
            "auto_pause_flush",
            2,
            "2026-01-02T00:00:00Z",
            Some("running"),
        )
        .await;
        sqlx::query(
            "update dag_run set state = 'failed' where dag_id = 'auto_pause_flush' and id = 2",
        )
        .execute(&mut *tx)
        .await
        .expect("finish the run");
        assert!(
            check_last_n_dagruns_failed(&mut tx, "auto_pause_flush", 2)
                .await
                .expect("check")
        );
        tx.rollback().await.expect("rollback");
    }
}
