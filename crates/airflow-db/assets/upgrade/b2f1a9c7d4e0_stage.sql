-- Step 1 of 0128 (b2f1a9c7d4e0): expand the coalesced asset_dag_run_queue rows into one row per
-- asset event, exactly as the reference stages them online. $1 is floor_min, 1970-01-01 UTC.
CREATE TABLE _adrq_migration_staging AS
SELECT DISTINCT
    adrq.target_dag_id AS target_dag_id,
    adrq.asset_id      AS asset_id,
    ae.id              AS asset_event_id
FROM asset_dag_run_queue adrq
JOIN (
    SELECT t.target_dag_id,
           t.triggered_date,
           (
               SELECT MAX(dr.run_after)
               FROM dag_run dr
               WHERE dr.dag_id = t.target_dag_id
                 AND dr.run_type = 'asset_triggered'
                 AND dr.run_after < t.triggered_date
           ) AS floor_date
    FROM (
        SELECT target_dag_id, MAX(created_at) AS triggered_date
        FROM asset_dag_run_queue
        GROUP BY target_dag_id
    ) t
) td ON td.target_dag_id = adrq.target_dag_id
LEFT JOIN dag_schedule_asset_reference dsar
    ON dsar.dag_id = adrq.target_dag_id
   AND dsar.asset_id = adrq.asset_id
JOIN asset_event ae
    ON ae.asset_id = adrq.asset_id
   AND ae.timestamp <= td.triggered_date
   AND ae.timestamp > COALESCE(td.floor_date, dsar.created_at, $1)
