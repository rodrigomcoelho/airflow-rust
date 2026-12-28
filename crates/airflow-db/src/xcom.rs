//! XCom rows of both stores, as `models/xcom.py` reads and writes them: `xcom_v2` keyed by attempt
//! and the pre-3.4 `xcom_v1`, owned through `legacy_task_data_owner`. A key in `xcom_v2` hides the
//! legacy one.

/// Stands where `xcom_v2` would in a `from`; legacy rows have a null `id`.
pub const ROWS: &str = "(select id, task_instance_id, key, value, \"timestamp\", dag_result, mapped_length \
      from xcom_v2 \
    union all \
    select null::uuid, o.task_instance_id, v.key, v.value, v.\"timestamp\", v.dag_result, v.mapped_length \
      from legacy_task_data_owner o \
      join xcom_v1 v on v.dag_id = o.dag_id and v.task_id = o.task_id \
       and v.run_id = o.run_id and v.map_index = o.map_index \
     where not exists (select 1 from xcom_v2 n \
                        where n.task_instance_id = o.task_instance_id and n.key = v.key))";

/// `set_for_attempt` of an existing key (`$1` attempt, `$2` value, `$3` key): a legacy key gets an
/// `xcom_v2` row that hides it. Affects no row when the key is in neither store.
pub fn update_sql() -> String {
    format!(
        "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result, mapped_length) \
         select gen_random_uuid(), x.task_instance_id, x.key, $2, now(), false, x.mapped_length \
           from {ROWS} x where x.task_instance_id = $1::uuid and x.key = $3 \
         on conflict (task_instance_id, key) do update \
            set value = excluded.value, \"timestamp\" = excluded.\"timestamp\", dag_result = false"
    )
}

/// `delete_for_attempts` of one key (`$1` attempt, `$2` key) in both stores; answers the row count.
pub const DELETE: &str = "with old as (delete from xcom_v1 v using legacy_task_data_owner o \
      where o.task_instance_id = $1::uuid and v.dag_id = o.dag_id and v.task_id = o.task_id \
        and v.run_id = o.run_id and v.map_index = o.map_index and v.key = $2 returning 1), \
    new as (delete from xcom_v2 where task_instance_id = $1::uuid and key = $2 returning 1) \
    select (select count(*) from old) + (select count(*) from new)";
