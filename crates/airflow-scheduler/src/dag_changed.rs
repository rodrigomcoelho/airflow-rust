//! `_verify_integrity_if_dag_changed` (`SJR:3441-3477`) for a running run whose Dag got a new
//! version, and `DBDagBag._version_from_dag_run` (`models/dagbag.py:186-207`).

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, Transaction};

use crate::SchedulerError;

/// The Dag version a run resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunVersion {
    /// A run created by a versioned bundle keeps the version it was created with.
    Pinned(String),
    /// Otherwise (and when the pinned version is gone) the latest version.
    Latest,
}

impl RunVersion {
    /// `_version_from_dag_run`: both `bundle_version` and `created_dag_version_id` must be set
    /// to pin; anything else resolves to the latest version.
    pub(crate) fn from_run(
        bundle_version: Option<&str>,
        created_dag_version_id: Option<&str>,
    ) -> Self {
        match (bundle_version, created_dag_version_id) {
            // 3.4.1 tests `not dag_run.bundle_version`: an empty string is no version.
            (Some(bundle), Some(version)) if !bundle.is_empty() => {
                Self::Pinned(version.to_string())
            }
            _ => Self::Latest,
        }
    }
}

/// `_verify_integrity_if_dag_changed`'s cheap decision (`check_version_id_exists_in_dr`,
/// `DR:634-642`), repeated under the run lock: the batch computed it before the lock, and a new
/// Dag version may have been written since. Same version: keep the batch answer, no query.
pub(crate) async fn needs_verify(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    version: &str,
    batch_version: Option<&str>,
    batch: bool,
) -> Result<bool, sqlx::Error> {
    if batch_version == Some(version) {
        return Ok(batch);
    }
    let exists: bool = sqlx::query_scalar(
        "select exists (select 1 from task_instance \
         where dag_id = $1 and run_id = $2 and dag_version_id = $3::uuid)",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(version)
    .fetch_one(&mut **tx)
    .await?;
    Ok(!exists)
}

/// `_verify_integrity_if_dag_changed` after `check_version_id_exists_in_dr`: the bulk move of
/// the run's unfinished instances to `version`, then `DagRun.verify_integrity` at that version.
/// `data` is the document of `version`; the caller holds the run row lock.
pub(crate) async fn verify_if_dag_changed(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    version: &str,
    data: &Value,
    logical_date: Option<DateTime<Utc>>,
    carrier: &Value,
) -> Result<(), SchedulerError> {
    airflow_dags::verify_integrity::move_unfinished_to_version(tx, dag_id, run_id, version).await?;
    match airflow_dags::verify_integrity::verify_integrity(
        tx,
        dag_id,
        run_id,
        version,
        data,
        logical_date,
        carrier,
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(airflow_dags::CreateTaskInstancesError::Database(err)) => Err(err.into()),
        Err(airflow_dags::CreateTaskInstancesError::ExecutorConfig(err)) => Err(
            super::dag_data_error(dag_id, Some(version), err.to_string()),
        ),
        // A hook that raised or timed out skips this Dag for the pass, as 3.4.1 logs it.
        Err(airflow_dags::CreateTaskInstancesError::Hook(message)) => {
            Err(super::dag_data_error(dag_id, Some(version), message))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;

    use airflow_db::scratch::ScratchDatabase;
    use sqlx::PgPool;

    use super::RunVersion;
    use crate::port::{Scheduler, SchedulerConfig};

    const V1: &str = "00000000-0000-4000-8000-000000000001";
    const V2: &str = "00000000-0000-4000-8000-000000000002";

    #[test]
    fn run_version_pins_only_with_both_fields() {
        assert_eq!(RunVersion::from_run(None, None), RunVersion::Latest);
        assert_eq!(
            RunVersion::from_run(Some("bundle"), None),
            RunVersion::Latest
        );
        assert_eq!(
            RunVersion::from_run(None, Some("version")),
            RunVersion::Latest
        );
        assert_eq!(
            RunVersion::from_run(Some("bundle"), Some("version")),
            RunVersion::Pinned("version".to_string())
        );
        // 3.4.1 tests `not dag_run.bundle_version`: an empty string is no version.
        assert_eq!(
            RunVersion::from_run(Some(""), Some("version")),
            RunVersion::Latest
        );
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn one_query_decides_verification_and_a_pinned_run_reads_its_version() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = ScratchDatabase::migrated(&server).await;
        let pool: &'static PgPool = Box::leak(Box::new(scratch.pool().clone()));
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}');
            insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                             bundle_name, fileloc, timetable_type, partition_mapper_info,
                             max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, has_import_errors, fail_fast,
                             timetable_asset_gated)
            values ('d', false, false, false, false, 'dags-folder', '/dags/d.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false,
                    false, false);
            insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
            values ('00000000-0000-4000-8000-000000000001'::uuid, 1, 'd', 'dags-folder', now(), now()),
                   ('00000000-0000-4000-8000-000000000002'::uuid, 2, 'd', 'dags-folder', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values (gen_random_uuid(), 'd',
                    '{"dag": {"tasks": [{"__var": {"task_id": "one"}}]}}', now(), now(), 'hash1',
                    '00000000-0000-4000-8000-000000000001'::uuid),
                   (gen_random_uuid(), 'd',
                    '{"dag": {"tasks": [{"__var": {"task_id": "one"}}, {"__var": {"task_id": "two"}}]}}',
                    now(), now(), 'hash2', '00000000-0000-4000-8000-000000000002'::uuid);
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, bundle_version, created_dag_version_id)
            values (nextval('dag_run_id_seq'), 'd', 'at-latest', 'manual', now() - interval '4 minutes', 'running', null, null),
                   (nextval('dag_run_id_seq'), 'd', 'behind', 'manual', now() - interval '3 minutes', 'running', null, null),
                   (nextval('dag_run_id_seq'), 'd', 'pinned', 'manual', now() - interval '2 minutes', 'running', 'bundle-v', '00000000-0000-4000-8000-000000000001'::uuid),
                   (nextval('dag_run_id_seq'), 'd', 'no-tis', 'manual', now() - interval '1 minute', 'running', null, null);
            insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state, dag_version_id)
            values ('00000000-0000-0000-0000-000000000001'::uuid, 'one', 'd', 'at-latest', 1, 'default_pool', 1, 'running',
                    '00000000-0000-4000-8000-000000000002'::uuid),
                   ('00000000-0000-0000-0000-000000000002'::uuid, 'one', 'd', 'behind', 1, 'default_pool', 1, 'running',
                    '00000000-0000-4000-8000-000000000001'::uuid);
            "#,
        )
        .execute(pool)
        .await
        .expect("seed");

        let mut config = SchedulerConfig::from_config().unwrap();
        config.redis_url = None;
        let scheduler = Scheduler {
            pool,
            job_id: 0,
            config,
            last_adoption: Mutex::new(None),
            last_drain: Mutex::new(None),
            last_heartbeat_check: Mutex::new(None),
            last_orphanage: Mutex::new(None),
            last_executor_events: Mutex::new(None),
            executor_events_down: Mutex::new(None),
            live_attempts: Default::default(),
            not_ported: Default::default(),
            result_source: crate::executor_events::ResultSource::Unsupported,
            warned_asset_timetables: Mutex::new(HashSet::new()),
            partition_unreachable_seen: Mutex::new(HashSet::new()),
            dag_cache: Mutex::new(crate::dag_cache::DagCache::new(4)),
            run_failures: Mutex::new(HashMap::new()),
            effective: Mutex::new(HashMap::new()),
            executors: Vec::new(),
            local_executor: None,
            callbacks: Default::default(),
            warned_pool_lines: Mutex::new(HashSet::new()),
            last_pool_warning: Mutex::new(None),
        };
        let runs = scheduler.running_runs().await.expect("running runs");
        assert_eq!(
            runs,
            [
                (
                    "d".to_string(),
                    "at-latest".to_string(),
                    false,
                    Some(V2.to_string())
                ),
                (
                    "d".to_string(),
                    "behind".to_string(),
                    true,
                    Some(V2.to_string())
                ),
                (
                    "d".to_string(),
                    "pinned".to_string(),
                    false,
                    Some(V2.to_string())
                ),
                (
                    "d".to_string(),
                    "no-tis".to_string(),
                    true,
                    Some(V2.to_string())
                ),
            ]
        );

        let mut tx = pool.begin().await.expect("transaction");
        let pinned = scheduler
            .dag_facts(&mut tx, "d", Some(V1))
            .await
            .expect("pinned read")
            .expect("pinned facts");
        assert_eq!(pinned.1, V1);
        assert_eq!(pinned.0.order, ["one"]);
        let latest = scheduler
            .dag_facts(&mut tx, "d", None)
            .await
            .expect("latest read")
            .expect("latest facts");
        assert_eq!(latest.1, V2);
        assert_eq!(latest.0.order, ["one", "two"]);
        // A pinned version that no longer exists resolves to nothing (the run is skipped).
        assert!(
            scheduler
                .dag_facts(&mut tx, "d", Some("00000000-0000-4000-8000-0000000000ff"))
                .await
                .expect("missing read")
                .is_none()
        );

        // The batch decision repeats under the lock only when the version moved: a run whose
        // instances are still at V1 needs the check once V2 exists.
        assert!(
            super::needs_verify(&mut tx, "d", "behind", V2, Some(V1), false)
                .await
                .expect("moved version")
        );
        sqlx::query(
            "insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state, dag_version_id)
             values ('00000000-0000-0000-0000-000000000003'::uuid, 'two', 'd', 'behind', 0, 'default_pool', 1, null,
                     '00000000-0000-4000-8000-000000000002'::uuid)",
        )
        .execute(&mut *tx)
        .await
        .expect("new version ti");
        assert!(
            !super::needs_verify(&mut tx, "d", "behind", V2, Some(V1), false)
                .await
                .expect("now at version")
        );
        // Same version as the batch: its answer stands, with no query.
        assert!(
            !super::needs_verify(&mut tx, "d", "behind", V1, Some(V1), false)
                .await
                .expect("same version")
        );
        assert!(
            super::needs_verify(&mut tx, "d", "behind", V1, Some(V1), true)
                .await
                .expect("same version keeps the batch answer")
        );
        tx.rollback().await.expect("rollback");
    }
}
