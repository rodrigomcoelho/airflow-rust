//! `DagRun.verify_integrity` (`models/dagrun.py:2044-2112`) after the run's Dag version changed,
//! and the bulk version move of `_verify_integrity_if_dag_changed` (`SJR:3462-3471`).
//!
//! The scheduler decides *whether* to verify (one batched query per pass) and calls these two
//! functions while it holds the run row lock. Only the run is locked, like the reference.
//!
//! Not ported here: the mapped-instance revision (`_return_unmapped_instance_to_sentinel`,
//! `_revise_map_indexes_if_mapped`) and the `task_instance_mutation_hook` call over each
//! *existing* instance (`DR:2210`); instances this creates go through
//! `create_missing_task_instances`, which is hooked.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};

use crate::dags_write::{CreateTaskInstancesError, create_missing_task_instances};
use crate::task_settings::DagTasks;

/// `_verify_integrity_if_dag_changed`'s bulk update: every unfinished instance of the run takes
/// the new version id, with `State.unfinished` plus NULL (`utils/state.py:208-222`). The ORM
/// restricts updates to current attempts (`taskinstance.py:3774-3792`; the move has no
/// `include_all_attempts`), so archived attempts keep their version.
pub async fn move_unfinished_to_version(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
) -> Result<u64, sqlx::Error> {
    let updated = sqlx::query(
        r#"
        update task_instance
           set dag_version_id = $3::uuid, updated_at = now()
         where dag_id = $1 and run_id = $2 and working_set
           and (state in ('scheduled', 'queued', 'running', 'restarting', 'up_for_retry',
                          'up_for_reschedule', 'deferred', 'awaiting_input')
                or state is null)
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(dag_version_id)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(updated)
}

/// The second half of `_verify_integrity_if_dag_changed` (`SJR:3475`): `verify_integrity` for a
/// running run, whose removed instances are restored (never marked removed: `DR:2217` only does
/// that when the run is not running) and whose new tasks get instances at `dag_version_id`.
///
/// `data` is the full `serialized_dag.data` root of the version.
#[allow(clippy::too_many_arguments)]
pub async fn verify_integrity(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
    data: &Value,
    logical_date: Option<DateTime<Utc>>,
    carrier: &Value,
) -> Result<(), CreateTaskInstancesError> {
    let tasks = DagTasks::from_data(data);
    let rows = sqlx::query(
        r#"
        select id::text as id, task_id, state, try_number, region_index
          from task_instance
         where dag_id = $1 and run_id = $2 and working_set
         order by task_id, region_index, try_number
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(&mut **tx)
    .await?;
    let mut existing_task_ids: HashSet<String> = HashSet::new();
    for row in &rows {
        let task_id: String = row.get("task_id");
        existing_task_ids.insert(task_id.clone());
        let state: Option<String> = row.get("state");
        if state.as_deref() != Some("removed") || tasks.effective(&task_id).is_none() {
            continue;
        }
        // Mapped instances follow `_revise_map_indexes_if_mapped` and the count checks
        // (`DR:2230-2280`), which belong to the mapped expansion (SC2): until then a removed
        // instance of a mapped task, or one inside a mapped region, is left alone.
        let region_index: i32 = row.get("region_index");
        if region_index >= 0 || tasks.needs_expansion(&task_id) {
            continue;
        }
        // `_check_for_removed_or_restored_tasks` (`DR:2272-2279`): the task came back.
        let id: String = row.get("id");
        let try_number: i32 = row.get("try_number");
        if try_number > 0 {
            // `prepare_db_for_next_try` (`taskinstance.py:1765-1801`): the attempt is archived
            // and its successor, at the same Dag version, becomes the live instance.
            let now = Utc::now();
            crate::clear_api::archive_ti(tx, &id, "retry", now).await?;
            crate::clear_api::insert_successor(tx, &id, now).await?;
        } else {
            sqlx::query(
                "update task_instance set state = null, updated_at = now() where id = $1::uuid",
            )
            .bind(&id)
            .execute(&mut **tx)
            .await?;
        }
    }
    create_missing_task_instances(
        tx,
        dag_id,
        run_id,
        dag_version_id,
        data,
        logical_date,
        carrier,
        &existing_task_ids,
    )
    .await
}

#[cfg(test)]
mod tests {
    use airflow_db::scratch::ScratchDatabase;
    use serde_json::{Value, json};
    use sqlx::{PgPool, Postgres, Transaction};

    use super::{move_unfinished_to_version, verify_integrity};

    const V1: &str = "00000000-0000-4000-8000-000000000001";
    const V2: &str = "00000000-0000-4000-8000-000000000002";

    fn document() -> Value {
        json!({"__version__": 3, "dag": {"dag_id": "vi", "tasks": [
            {"__type": "operator", "__var": {
                "task_id": "kept", "task_type": "BashOperator", "downstream_task_ids": []}},
            {"__type": "operator", "__var": {
                "task_id": "back", "task_type": "BashOperator", "downstream_task_ids": []}},
            {"__type": "operator", "__var": {
                "task_id": "back2", "task_type": "BashOperator", "downstream_task_ids": []}},
            {"__type": "operator", "__var": {
                "task_id": "mapped", "task_type": "BashOperator", "_is_mapped": true,
                "downstream_task_ids": []}},
            {"__type": "operator", "__var": {
                "task_id": "new", "task_type": "BashOperator", "downstream_task_ids": []}},
        ]}})
    }

    async fn seed(tx: &mut Transaction<'_, Postgres>) {
        sqlx::query(
            "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}')",
        )
        .execute(&mut **tx)
        .await
        .expect("bundle");
        sqlx::raw_sql(
            r#"
            insert into dag (dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill,
                             bundle_name, fileloc, timetable_type, partition_mapper_info,
                             max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, has_import_errors, fail_fast,
                             timetable_asset_gated)
            values ('vi', false, false, false, false, 'dags-folder', '/dags/vi.py',
                    'airflow.timetables.simple.NullTimetable', '[]', 16, 16, 0, false, false,
                    false, false);
            insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
            values ('00000000-0000-4000-8000-000000000001'::uuid, 1, 'vi', 'dags-folder', now(), now()),
                   ('00000000-0000-4000-8000-000000000002'::uuid, 2, 'vi', 'dags-folder', now(), now());
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state)
            values (nextval('dag_run_id_seq'), 'vi', 'run', 'manual', now(), 'running');
            "#,
        )
        .execute(&mut **tx)
        .await
        .expect("dag and run");
        sqlx::query(
            "insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, \
             dag_version_id) values (gen_random_uuid(), 'vi', $1, now(), now(), 'hash2', \
             '00000000-0000-4000-8000-000000000002'::uuid)",
        )
        .bind(document())
        .execute(&mut **tx)
        .await
        .expect("serialized");
    }

    #[allow(clippy::too_many_arguments)]
    async fn ti(
        tx: &mut Transaction<'_, Postgres>,
        id: &str,
        task_id: &str,
        state: Option<&str>,
        try_number: i32,
        version: &str,
        working_set: bool,
        region_index: i32,
    ) {
        sqlx::query(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                       state, working_set, dag_version_id, region_index)
            values ($1::uuid, $2, 'vi', 'run', $3, 'default_pool', 1, $4, $5, $6::uuid, $7)
            "#,
        )
        .bind(id)
        .bind(task_id)
        .bind(try_number)
        .bind(state)
        .bind(working_set)
        .bind(version)
        .bind(region_index)
        .execute(&mut **tx)
        .await
        .expect("ti");
    }

    /// Every statement of the version move and of `verify_integrity`: the working-set-only
    /// move (null included, archived attempts untouched), the removed TI restored in place, the
    /// removed TI with a past attempt archived into a successor, the removed TI whose task is
    /// still gone, the removed mapped instances left alone, and the new task created.
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_SCHEDULER_DSN"]
    async fn version_change_moves_restores_and_creates() {
        let server = std::env::var("AIRFLOW_SCHEDULER_DSN").expect("AIRFLOW_SCHEDULER_DSN");
        let scratch = ScratchDatabase::migrated(&server).await;
        let pool: &PgPool = scratch.pool();
        let mut tx = pool.begin().await.expect("transaction");
        seed(&mut tx).await;
        // kept: unfinished, moves to V2. pending: null state, moves too.
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000010",
            "kept",
            Some("running"),
            1,
            V1,
            true,
            -1,
        )
        .await;
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000011",
            "pending",
            None,
            0,
            V1,
            true,
            -1,
        )
        .await;
        // back: removed with no attempt, restored in place.
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000012",
            "back",
            Some("removed"),
            0,
            V1,
            true,
            -1,
        )
        .await;
        // back2: removed after one attempt, archived into a successor.
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000013",
            "back2",
            Some("removed"),
            1,
            V1,
            true,
            -1,
        )
        .await;
        sqlx::query(
            "insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
             values ('00000000-0000-0000-0000-000000000013'::uuid, 'u', 'note', now(), now())",
        )
        .execute(&mut *tx)
        .await
        .expect("note");
        // gone: removed and its task is still not in the Dag.
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000014",
            "gone",
            Some("removed"),
            0,
            V1,
            true,
            -1,
        )
        .await;
        // An archived attempt is not in the working set: the move leaves it at V1.
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000015",
            "archived",
            Some("running"),
            1,
            V1,
            false,
            -1,
        )
        .await;
        // A removed slot of a mapped region, and the removed placeholder of a mapped task.
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000016",
            "kept",
            Some("removed"),
            0,
            V1,
            true,
            2,
        )
        .await;
        ti(
            &mut tx,
            "00000000-0000-0000-0000-000000000017",
            "mapped",
            Some("removed"),
            0,
            V1,
            true,
            -1,
        )
        .await;

        assert_eq!(
            move_unfinished_to_version(&mut tx, "vi", "run", V2)
                .await
                .expect("move"),
            2
        );

        verify_integrity(&mut tx, "vi", "run", V2, &document(), None, &json!({}))
            .await
            .expect("verify");

        let working: Vec<(String, Option<String>, i32, String)> = sqlx::query_as(
            "select task_id, state, try_number, dag_version_id::text from task_instance \
             where dag_id = 'vi' and run_id = 'run' and working_set order by task_id, try_number",
        )
        .fetch_all(&mut *tx)
        .await
        .expect("read");
        assert_eq!(
            working,
            [
                ("back".to_string(), None, 0, V1.to_string()),
                ("back2".to_string(), None, 2, V1.to_string()),
                (
                    "gone".to_string(),
                    Some("removed".to_string()),
                    0,
                    V1.to_string()
                ),
                (
                    "kept".to_string(),
                    Some("removed".to_string()),
                    0,
                    V1.to_string()
                ),
                (
                    "kept".to_string(),
                    Some("running".to_string()),
                    1,
                    V2.to_string()
                ),
                (
                    "mapped".to_string(),
                    Some("removed".to_string()),
                    0,
                    V1.to_string()
                ),
                ("new".to_string(), None, 0, V2.to_string()),
                ("pending".to_string(), None, 0, V2.to_string()),
            ]
        );
        // The archived attempt left the working set with its reason.
        let archived: Option<String> = sqlx::query_scalar(
            "select archived_reason from task_instance where id = '00000000-0000-0000-0000-000000000013'",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("archived");
        assert_eq!(archived.as_deref(), Some("retry"));
        // The note followed the successor.
        let notes: i64 = sqlx::query_scalar(
            "select count(*) from task_instance_note where ti_id in \
             (select id from task_instance where task_id = 'back2' and try_number = 2)",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("notes");
        assert_eq!(notes, 1);
        // The move covered the working set only: the archived attempt kept its version.
        let archived_version: String = sqlx::query_scalar(
            "select dag_version_id::text from task_instance where id = '00000000-0000-0000-0000-000000000015'",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("archived version");
        assert_eq!(archived_version, V1);
        tx.rollback().await.expect("rollback");
    }
}
