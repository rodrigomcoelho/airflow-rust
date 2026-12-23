-- Running upgrade 4bc4d934e2bc -> 937cbd173ca1

-- Running upgrade 937cbd173ca1 -> 788397e78828

ALTER TABLE task_instance ADD COLUMN custom_operator_name VARCHAR(1000);

-- Running upgrade 788397e78828 -> 405de8318b3a

ALTER TABLE slot_pool ADD COLUMN include_deferred BOOLEAN;

UPDATE slot_pool SET include_deferred = false;

ALTER TABLE slot_pool ALTER COLUMN include_deferred SET NOT NULL;

-- Running upgrade 405de8318b3a -> 375a816bbbf4

ALTER TABLE dag_run ADD COLUMN clear_number INTEGER DEFAULT '0' NOT NULL;

-- Running upgrade 375a816bbbf4 -> f7bf2a57d0a6

ALTER TABLE log ADD COLUMN owner_display_name VARCHAR(500);

-- Running upgrade f7bf2a57d0a6 -> bd5dfbe21f88

ALTER TABLE connection ALTER COLUMN login TYPE TEXT;

ALTER TABLE connection ALTER COLUMN password TYPE TEXT;

-- Running upgrade bd5dfbe21f88 -> 10b52ebd31f7

ALTER TABLE import_error ADD COLUMN processor_subdir VARCHAR(2000);

-- Running upgrade 10b52ebd31f7 -> 88344c1d9134

DROP INDEX IF EXISTS ti_state_incl_start_date;

-- Running upgrade 88344c1d9134 -> 1fd565369930

ALTER TABLE task_instance ADD COLUMN rendered_map_index VARCHAR(250);

-- Running upgrade 1fd565369930 -> d75389605139

ALTER TABLE log ADD COLUMN run_id VARCHAR(250);

ALTER TABLE log ALTER COLUMN event TYPE VARCHAR(60);

-- Running upgrade d75389605139 -> ab34f260b71c

ALTER TABLE dag ADD COLUMN dataset_expression JSON;

-- Running upgrade ab34f260b71c -> 8e1c784a4fc7

ALTER TABLE dag ADD COLUMN max_consecutive_failed_dag_runs INTEGER;

-- Running upgrade 8e1c784a4fc7 -> b4078ac230a1

-- Running upgrade b4078ac230a1 -> ee1467d4aa35

ALTER TABLE dag ADD COLUMN dag_display_name VARCHAR(2000);

ALTER TABLE task_instance ADD COLUMN task_display_name VARCHAR(2000);

-- Running upgrade ee1467d4aa35 -> 1949afb29106

ALTER TABLE trigger ALTER COLUMN kwargs TYPE TEXT;

-- Running upgrade 1949afb29106 -> bff083ad727d

DROP INDEX idx_last_scheduling_decision;

-- Running upgrade bff083ad727d -> 686269002441

ALTER TABLE connection DROP CONSTRAINT IF EXISTS unique_conn_id;

ALTER TABLE connection DROP CONSTRAINT IF EXISTS connection_conn_id_uq;

ALTER TABLE connection ADD CONSTRAINT connection_conn_id_uq UNIQUE (conn_id);

UPDATE dag SET max_consecutive_failed_dag_runs=0;

ALTER TABLE dag ALTER COLUMN max_consecutive_failed_dag_runs SET NOT NULL;

ALTER TABLE task_instance DROP CONSTRAINT task_instance_dag_run_fkey;

ALTER TABLE task_reschedule DROP CONSTRAINT task_reschedule_dr_fkey;

ALTER TABLE dag_run DROP CONSTRAINT IF EXISTS dag_run_dag_id_execution_date_uq;

ALTER TABLE dag_run DROP CONSTRAINT IF EXISTS dag_run_dag_id_run_id_uq;

ALTER TABLE dag_run DROP CONSTRAINT IF EXISTS dag_run_dag_id_execution_date_key;

ALTER TABLE dag_run DROP CONSTRAINT IF EXISTS dag_run_dag_id_run_id_key;

ALTER TABLE dag_run ADD CONSTRAINT dag_run_dag_id_execution_date_key UNIQUE (dag_id, execution_date);

ALTER TABLE dag_run ADD CONSTRAINT dag_run_dag_id_run_id_key UNIQUE (dag_id, run_id);

ALTER TABLE task_instance ADD CONSTRAINT task_instance_dag_run_fkey FOREIGN KEY(dag_id, run_id) REFERENCES dag_run (dag_id, run_id) ON DELETE CASCADE;

ALTER TABLE task_reschedule ADD CONSTRAINT task_reschedule_dr_fkey FOREIGN KEY(dag_id, run_id) REFERENCES dag_run (dag_id, run_id) ON DELETE CASCADE;

-- Running upgrade 686269002441 -> 0fd0c178cbe8

CREATE INDEX idx_dag_schedule_dataset_reference_dag_id ON dag_schedule_dataset_reference (dag_id);

CREATE INDEX idx_dag_tag_dag_id ON dag_tag (dag_id);

CREATE INDEX idx_dag_warning_dag_id ON dag_warning (dag_id);

CREATE INDEX idx_dataset_dag_run_queue_target_dag_id ON dataset_dag_run_queue (target_dag_id);

CREATE INDEX idx_task_outlet_dataset_reference_dag_id ON task_outlet_dataset_reference (dag_id);

-- Running upgrade 0fd0c178cbe8 -> 677fdbb7fc54

ALTER TABLE task_instance ADD COLUMN executor VARCHAR(1000);

-- Running upgrade 677fdbb7fc54 -> c4602ba06b4b

CREATE TABLE dag_priority_parsing_request (
    id VARCHAR(32) NOT NULL,
    fileloc VARCHAR(2000) NOT NULL,
    CONSTRAINT dag_priority_parsing_request_pkey PRIMARY KEY (id)
);

-- Running upgrade c4602ba06b4b -> d482b7261ff9

CREATE TABLE task_instance_history (
    id SERIAL NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    map_index INTEGER DEFAULT -1 NOT NULL,
    try_number INTEGER NOT NULL,
    start_date TIMESTAMP WITH TIME ZONE,
    end_date TIMESTAMP WITH TIME ZONE,
    duration FLOAT,
    state VARCHAR(20),
    max_tries INTEGER DEFAULT -1,
    hostname VARCHAR(1000),
    unixname VARCHAR(1000),
    job_id INTEGER,
    pool VARCHAR(256) NOT NULL,
    pool_slots INTEGER NOT NULL,
    queue VARCHAR(256),
    priority_weight INTEGER,
    operator VARCHAR(1000),
    custom_operator_name VARCHAR(1000),
    queued_dttm TIMESTAMP WITH TIME ZONE,
    queued_by_job_id INTEGER,
    pid INTEGER,
    executor VARCHAR(1000),
    executor_config BYTEA,
    updated_at TIMESTAMP WITH TIME ZONE,
    rendered_map_index VARCHAR(250),
    external_executor_id VARCHAR(250),
    trigger_id INTEGER,
    trigger_timeout TIMESTAMP WITHOUT TIME ZONE,
    next_method VARCHAR(1000),
    next_kwargs JSONB,
    task_display_name VARCHAR(2000),
    CONSTRAINT task_instance_history_pkey PRIMARY KEY (id),
    CONSTRAINT task_instance_history_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE ON UPDATE CASCADE,
    CONSTRAINT task_instance_history_dtrt_uq UNIQUE (dag_id, task_id, run_id, map_index, try_number)
);

-- Running upgrade d482b7261ff9 -> 05e19f3176be

CREATE TABLE dataset_alias (
    id SERIAL NOT NULL,
    name VARCHAR(3000) NOT NULL,
    CONSTRAINT dataset_alias_pkey PRIMARY KEY (id)
);

CREATE UNIQUE INDEX idx_name_unique ON dataset_alias (name);

-- Running upgrade 05e19f3176be -> ec3471c1e067

CREATE TABLE dataset_alias_dataset_event (
    alias_id INTEGER NOT NULL,
    event_id INTEGER NOT NULL,
    CONSTRAINT dataset_alias_dataset_event_pkey PRIMARY KEY (alias_id, event_id),
    CONSTRAINT dataset_alias_dataset_event_alias_id_fkey FOREIGN KEY(alias_id) REFERENCES dataset_alias (id) ON DELETE CASCADE,
    CONSTRAINT dataset_alias_dataset_event_event_id_fkey FOREIGN KEY(event_id) REFERENCES dataset_event (id) ON DELETE CASCADE
);

CREATE INDEX idx_dataset_alias_dataset_event_alias_id ON dataset_alias_dataset_event (alias_id);

CREATE INDEX idx_dataset_alias_dataset_event_event_id ON dataset_alias_dataset_event (event_id);

-- Running upgrade ec3471c1e067 -> 41b3bc7c0272

ALTER TABLE log ADD COLUMN try_number INTEGER;

CREATE INDEX idx_log_task_instance ON log (dag_id, task_id, run_id, map_index, try_number);

-- Running upgrade 41b3bc7c0272 -> 8684e37832e6

CREATE TABLE dataset_alias_dataset (
    alias_id INTEGER NOT NULL,
    dataset_id INTEGER NOT NULL,
    CONSTRAINT dataset_alias_dataset_pkey PRIMARY KEY (alias_id, dataset_id),
    CONSTRAINT dataset_alias_dataset_alias_id_fkey FOREIGN KEY(alias_id) REFERENCES dataset_alias (id) ON DELETE CASCADE,
    CONSTRAINT dataset_alias_dataset_dataset_id_fkey FOREIGN KEY(dataset_id) REFERENCES dataset (id) ON DELETE CASCADE
);

CREATE INDEX idx_dataset_alias_dataset_alias_dataset_id ON dataset_alias_dataset (dataset_id);

CREATE INDEX idx_dataset_alias_dataset_alias_id ON dataset_alias_dataset (alias_id);

-- Running upgrade 8684e37832e6 -> 22ed7efa9da2

CREATE TABLE dag_schedule_dataset_alias_reference (
    alias_id INTEGER NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT dsdar_pkey PRIMARY KEY (alias_id, dag_id),
    CONSTRAINT dsdar_dataset_fkey FOREIGN KEY(alias_id) REFERENCES dataset_alias (id) ON DELETE CASCADE,
    CONSTRAINT dsdar_dag_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE
);

CREATE INDEX idx_dag_schedule_dataset_alias_reference_dag_id ON dag_schedule_dataset_alias_reference (dag_id);

-- Running upgrade 22ed7efa9da2 -> 5f2621c13b39

ALTER TABLE dag_schedule_dataset_alias_reference DROP CONSTRAINT IF EXISTS dsdar_dataset_fkey;

ALTER TABLE dag_schedule_dataset_alias_reference DROP CONSTRAINT IF EXISTS dsdar_dag_fkey;

DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM information_schema.table_constraints
                WHERE constraint_type = 'FOREIGN KEY'
                  AND constraint_name = 'dsdar_dataset_alias_fkey'
            ) THEN
                ALTER TABLE dag_schedule_dataset_alias_reference
                ADD CONSTRAINT dsdar_dataset_alias_fkey
                FOREIGN KEY (alias_id)
                REFERENCES dataset_alias (id)
                ON DELETE CASCADE;
            END IF;
        END $$;;

DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM information_schema.table_constraints
                WHERE constraint_type = 'FOREIGN KEY'
                  AND constraint_name = 'dsdar_dag_id_fkey'
            ) THEN
                ALTER TABLE dag_schedule_dataset_alias_reference
                ADD CONSTRAINT dsdar_dag_id_fkey
                FOREIGN KEY (alias_id)
                REFERENCES dataset_alias (id)
                ON DELETE CASCADE;
            END IF;
        END $$;;

-- Running upgrade 5f2621c13b39 -> 044f740568ec

ALTER TABLE dag_run_note DROP CONSTRAINT dag_run_note_user_fkey;

ALTER TABLE task_instance_note DROP CONSTRAINT task_instance_note_user_fkey;

-- Running upgrade 044f740568ec -> d0f1c55954fa

ALTER TABLE dag DROP COLUMN is_subdag;

DROP INDEX idx_root_dag_id;

ALTER TABLE dag DROP COLUMN root_dag_id;

-- Running upgrade d0f1c55954fa -> 0bfc26bc256e

ALTER TABLE dag ALTER COLUMN schedule_interval TYPE TEXT;

ALTER TABLE dag ALTER COLUMN schedule_interval DROP NOT NULL;

ALTER TABLE dag RENAME schedule_interval TO timetable_summary;

-- Running upgrade 0bfc26bc256e -> a2c32e6c7729

ALTER TABLE dag_run ADD COLUMN triggered_by VARCHAR(50);

-- Running upgrade a2c32e6c7729 -> 1cdc775ca98f

ALTER TABLE dag_run ALTER COLUMN execution_date DROP NOT NULL;

ALTER TABLE dag_run RENAME execution_date TO logical_date;

ALTER TABLE dag_run DROP CONSTRAINT dag_run_dag_id_execution_date_key;

ALTER TABLE dag_run ADD CONSTRAINT dag_run_dag_id_logical_date_key UNIQUE (dag_id, logical_date);

ALTER TABLE log ALTER COLUMN execution_date DROP NOT NULL;

ALTER TABLE log RENAME execution_date TO logical_date;

-- Running upgrade 1cdc775ca98f -> 522625f6d606

CREATE TABLE backfill (
    id SERIAL NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    from_date TIMESTAMP WITH TIME ZONE NOT NULL,
    to_date TIMESTAMP WITH TIME ZONE NOT NULL,
    dag_run_conf JSON NOT NULL,
    is_paused BOOLEAN,
    max_active_runs INTEGER NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    completed_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT backfill_pkey PRIMARY KEY (id)
);

CREATE TABLE backfill_dag_run (
    id SERIAL NOT NULL,
    backfill_id INTEGER NOT NULL,
    dag_run_id INTEGER,
    sort_ordinal INTEGER NOT NULL,
    CONSTRAINT backfill_dag_run_pkey PRIMARY KEY (id),
    CONSTRAINT ix_bdr_backfill_id_dag_run_id UNIQUE (backfill_id, dag_run_id),
    CONSTRAINT bdr_backfill_fkey FOREIGN KEY(backfill_id) REFERENCES backfill (id) ON DELETE cascade,
    CONSTRAINT bdr_dag_run_fkey FOREIGN KEY(dag_run_id) REFERENCES dag_run (id) ON DELETE set null
);

-- Running upgrade 522625f6d606 -> 16cbcb1c8c36

DROP INDEX idx_log_dag;

-- Running upgrade 16cbcb1c8c36 -> 44eabb1904b4

ALTER TABLE dag_run_note ALTER COLUMN user_id TYPE VARCHAR(128);

ALTER TABLE task_instance_note ALTER COLUMN user_id TYPE VARCHAR(128);

-- Running upgrade 44eabb1904b4 -> 0d9e73a75ee4

DROP INDEX idx_name_unique;

CREATE UNIQUE INDEX idx_dataset_alias_name_unique ON dataset_alias (name);

ALTER TABLE dataset ADD COLUMN name VARCHAR(1500);

ALTER TABLE dataset ADD COLUMN "group" VARCHAR(1500);

UPDATE dataset SET name = uri, "group" = 'asset';

ALTER TABLE dataset ALTER COLUMN name SET NOT NULL;

ALTER TABLE dataset ALTER COLUMN uri TYPE VARCHAR(1500);

ALTER TABLE dataset ALTER COLUMN uri SET NOT NULL;

ALTER TABLE dataset ALTER COLUMN "group" TYPE VARCHAR(1500);

ALTER TABLE dataset ALTER COLUMN "group" SET NOT NULL;

DROP INDEX idx_uri_unique;

CREATE UNIQUE INDEX idx_dataset_name_uri_unique ON dataset (name, uri);

-- Running upgrade 0d9e73a75ee4 -> c3389cd7793f

ALTER TABLE dag_run ADD COLUMN backfill_id INTEGER;

ALTER TABLE dag_run ADD CONSTRAINT dag_run_backfill_id_fkey FOREIGN KEY(backfill_id) REFERENCES backfill (id);

-- Running upgrade c3389cd7793f -> 5a5d66100783

CREATE TABLE asset_active (
    name VARCHAR(1500) NOT NULL,
    uri VARCHAR(1500) NOT NULL,
    CONSTRAINT asset_active_pkey PRIMARY KEY (name, uri),
    CONSTRAINT asset_active_asset_name_uri_fkey FOREIGN KEY(name, uri) REFERENCES dataset (name, uri) ON DELETE CASCADE
);

CREATE UNIQUE INDEX idx_asset_active_uri_unique ON asset_active (uri);

CREATE UNIQUE INDEX idx_asset_active_name_unique ON asset_active (name);

insert into asset_active (name, uri) select name, uri from dataset where is_orphaned = false;

ALTER TABLE dataset DROP COLUMN is_orphaned;

-- Running upgrade 5a5d66100783 -> fb2d4922cd79

ALTER TABLE dataset_alias ALTER COLUMN name TYPE VARCHAR(1500);

ALTER TABLE dataset_alias ALTER COLUMN name SET NOT NULL;

ALTER TABLE dataset_alias ADD COLUMN "group" VARCHAR(1500);

UPDATE dataset_alias SET "group" = 'asset';

ALTER TABLE dataset_alias ALTER COLUMN "group" TYPE VARCHAR(1500);

ALTER TABLE dataset_alias ALTER COLUMN "group" SET NOT NULL;

-- Running upgrade fb2d4922cd79 -> 3a8972ecb8f9

ALTER TABLE backfill ADD COLUMN reprocess_behavior VARCHAR(250) NOT NULL;

ALTER TABLE backfill_dag_run ADD COLUMN exception_reason VARCHAR(250);

ALTER TABLE backfill_dag_run ADD COLUMN logical_date TIMESTAMP WITH TIME ZONE NOT NULL;

-- Running upgrade 3a8972ecb8f9 -> 05234396c6fc

ALTER TABLE dataset_alias_dataset DROP CONSTRAINT IF EXISTS dataset_alias_dataset_dataset_id_fkey;

ALTER TABLE dataset_alias_dataset DROP CONSTRAINT IF EXISTS dataset_alias_dataset_alias_id_fkey;

ALTER TABLE dataset_alias_dataset DROP CONSTRAINT IF EXISTS ds_dsa_alias_id;

ALTER TABLE dataset_alias_dataset DROP CONSTRAINT IF EXISTS ds_dsa_dataset_id;

ALTER TABLE dataset_alias_dataset_event DROP CONSTRAINT IF EXISTS dataset_alias_dataset_dataset_id_fkey;

ALTER TABLE dataset_alias_dataset_event DROP CONSTRAINT IF EXISTS dataset_alias_dataset_event_alias_id_fkey;

ALTER TABLE dataset_alias_dataset_event DROP CONSTRAINT IF EXISTS dataset_alias_dataset_event_event_id_fkey;

ALTER TABLE dataset_alias_dataset_event DROP CONSTRAINT IF EXISTS dss_de_alias_id;

ALTER TABLE dataset_alias_dataset_event DROP CONSTRAINT IF EXISTS dss_de_event_id;

ALTER TABLE dag_schedule_dataset_alias_reference DROP CONSTRAINT IF EXISTS dsdar_dag_id_fkey;

ALTER TABLE dag_schedule_dataset_alias_reference DROP CONSTRAINT IF EXISTS dsdar_dataset_alias_fkey;

ALTER TABLE dag_schedule_dataset_reference DROP CONSTRAINT IF EXISTS dsdr_dag_id_fkey;

ALTER TABLE dag_schedule_dataset_reference DROP CONSTRAINT IF EXISTS dsdr_dataset_fkey;

ALTER TABLE task_outlet_dataset_reference DROP CONSTRAINT IF EXISTS todr_dataset_fkey;

ALTER TABLE dataset_dag_run_queue DROP CONSTRAINT IF EXISTS ddrq_dag_fkey;

ALTER TABLE dataset_dag_run_queue DROP CONSTRAINT IF EXISTS ddrq_dataset_fkey;

ALTER TABLE dagrun_dataset_event DROP CONSTRAINT IF EXISTS dagrun_dataset_events_event_id_fkey;

ALTER TABLE dagrun_dataset_event DROP CONSTRAINT IF EXISTS dagrun_dataset_event_event_id_fkey;

ALTER TABLE dagrun_dataset_event DROP CONSTRAINT IF EXISTS dagrun_dataset_events_dag_run_id_fkey;

ALTER TABLE dagrun_dataset_event DROP CONSTRAINT IF EXISTS dagrun_dataset_event_dag_run_id_fkey;

ALTER TABLE dataset_alias_dataset RENAME TO asset_alias_asset;

ALTER TABLE dataset_alias_dataset_event RENAME TO asset_alias_asset_event;

ALTER TABLE dataset_alias RENAME TO asset_alias;

ALTER TABLE dataset RENAME TO asset;

ALTER TABLE dag_schedule_dataset_alias_reference RENAME TO dag_schedule_asset_alias_reference;

ALTER TABLE dag_schedule_dataset_reference RENAME TO dag_schedule_asset_reference;

ALTER TABLE task_outlet_dataset_reference RENAME TO task_outlet_asset_reference;

ALTER TABLE dataset_dag_run_queue RENAME TO asset_dag_run_queue;

ALTER TABLE dagrun_dataset_event RENAME TO dagrun_asset_event;

ALTER TABLE dataset_event RENAME TO asset_event;

ALTER TABLE asset_active DROP CONSTRAINT asset_active_asset_name_uri_fkey;

DROP INDEX idx_dataset_name_uri_unique;

CREATE UNIQUE INDEX idx_asset_name_uri_unique ON asset (name, uri);

ALTER TABLE asset_active ADD CONSTRAINT asset_active_asset_name_uri_fkey FOREIGN KEY(name, uri) REFERENCES asset (name, uri) ON DELETE CASCADE;

ALTER TABLE asset_alias_asset DROP CONSTRAINT IF EXISTS dataset_alias_dataset_pkey;

ALTER TABLE asset_alias_asset DROP CONSTRAINT IF EXISTS asset_alias_asset_pkey;

ALTER TABLE asset_alias_asset ALTER COLUMN dataset_id TYPE INTEGER;

ALTER TABLE asset_alias_asset ALTER COLUMN dataset_id SET NOT NULL;

ALTER TABLE asset_alias_asset RENAME dataset_id TO asset_id;

ALTER TABLE asset_alias_asset ADD CONSTRAINT asset_alias_asset_pkey PRIMARY KEY (alias_id, asset_id);

DROP INDEX idx_dataset_alias_dataset_alias_id;

CREATE INDEX idx_asset_alias_asset_alias_id ON asset_alias_asset (alias_id);

ALTER TABLE asset_alias_asset ADD CONSTRAINT asset_alias_asset_alias_id_fkey FOREIGN KEY(alias_id) REFERENCES asset_alias (id) ON DELETE CASCADE;

DROP INDEX idx_dataset_alias_dataset_alias_dataset_id;

CREATE INDEX idx_asset_alias_asset_asset_id ON asset_alias_asset (asset_id);

ALTER TABLE asset_alias_asset ADD CONSTRAINT asset_alias_asset_asset_id_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE;

DROP INDEX idx_dataset_alias_dataset_event_alias_id;

CREATE INDEX idx_asset_alias_asset_event_alias_id ON asset_alias_asset_event (alias_id);

ALTER TABLE asset_alias_asset_event ADD CONSTRAINT asset_alias_asset_event_alias_id_fkey FOREIGN KEY(alias_id) REFERENCES asset_alias (id) ON DELETE CASCADE;

DROP INDEX idx_dataset_alias_dataset_event_event_id;

CREATE INDEX idx_asset_alias_asset_event_event_id ON asset_alias_asset_event (event_id);

ALTER TABLE asset_alias_asset_event ADD CONSTRAINT asset_alias_asset_event_event_id_fkey FOREIGN KEY(event_id) REFERENCES asset_event (id) ON DELETE CASCADE;

ALTER TABLE dag_schedule_asset_alias_reference DROP CONSTRAINT dsdar_pkey;

ALTER TABLE dag_schedule_asset_alias_reference ADD CONSTRAINT dsaar_pkey PRIMARY KEY (alias_id, dag_id);

DROP INDEX idx_dag_schedule_dataset_alias_reference_dag_id;

CREATE INDEX idx_dag_schedule_asset_alias_reference_dag_id ON dag_schedule_asset_alias_reference (dag_id);

ALTER TABLE dag_schedule_asset_alias_reference ADD CONSTRAINT dsaar_asset_alias_fkey FOREIGN KEY(alias_id) REFERENCES asset_alias (id) ON DELETE CASCADE;

ALTER TABLE dag_schedule_asset_alias_reference ADD CONSTRAINT dsaar_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE;

ALTER TABLE dag_schedule_asset_reference ALTER COLUMN dataset_id TYPE INTEGER;

ALTER TABLE dag_schedule_asset_reference ALTER COLUMN dataset_id SET NOT NULL;

ALTER TABLE dag_schedule_asset_reference RENAME dataset_id TO asset_id;

ALTER TABLE dag_schedule_asset_reference DROP CONSTRAINT IF EXISTS dag_schedule_dataset_reference_pkey;

ALTER TABLE dag_schedule_asset_reference DROP CONSTRAINT IF EXISTS dsdr_pkey;

ALTER TABLE dag_schedule_asset_reference ADD CONSTRAINT dsar_pkey PRIMARY KEY (asset_id, dag_id);

DROP INDEX idx_dag_schedule_dataset_reference_dag_id;

CREATE INDEX idx_dag_schedule_asset_reference_dag_id ON dag_schedule_asset_reference (dag_id);

ALTER TABLE dag_schedule_asset_reference ADD CONSTRAINT dsar_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE;

ALTER TABLE dag_schedule_asset_reference ADD CONSTRAINT dsar_asset_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE;

ALTER TABLE task_outlet_asset_reference ALTER COLUMN dataset_id TYPE INTEGER;

ALTER TABLE task_outlet_asset_reference ALTER COLUMN dataset_id SET NOT NULL;

ALTER TABLE task_outlet_asset_reference RENAME dataset_id TO asset_id;

ALTER TABLE task_outlet_asset_reference DROP CONSTRAINT todr_dag_id_fkey;

ALTER TABLE task_outlet_asset_reference DROP CONSTRAINT IF EXISTS task_outlet_dataset_reference_pkey;

ALTER TABLE task_outlet_asset_reference DROP CONSTRAINT IF EXISTS todr_pkey;

ALTER TABLE task_outlet_asset_reference ADD CONSTRAINT toar_pkey PRIMARY KEY (asset_id, dag_id, task_id);

DROP INDEX idx_task_outlet_dataset_reference_dag_id;

CREATE INDEX idx_task_outlet_asset_reference_dag_id ON task_outlet_asset_reference (dag_id);

ALTER TABLE task_outlet_asset_reference ADD CONSTRAINT toar_asset_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE;

ALTER TABLE task_outlet_asset_reference ADD CONSTRAINT toar_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE;

ALTER TABLE asset_dag_run_queue ALTER COLUMN dataset_id TYPE INTEGER;

ALTER TABLE asset_dag_run_queue ALTER COLUMN dataset_id SET NOT NULL;

ALTER TABLE asset_dag_run_queue RENAME dataset_id TO asset_id;

ALTER TABLE asset_dag_run_queue DROP CONSTRAINT IF EXISTS dataset_dag_run_queue_pkey;

ALTER TABLE asset_dag_run_queue DROP CONSTRAINT IF EXISTS datasetdagrunqueue_pkey;

ALTER TABLE asset_dag_run_queue ADD CONSTRAINT assetdagrunqueue_pkey PRIMARY KEY (asset_id, target_dag_id);

DROP INDEX idx_dataset_dag_run_queue_target_dag_id;

CREATE INDEX idx_asset_dag_run_queue_target_dag_id ON asset_dag_run_queue (target_dag_id);

ALTER TABLE asset_dag_run_queue ADD CONSTRAINT adrq_asset_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE;

ALTER TABLE asset_dag_run_queue ADD CONSTRAINT adrq_dag_fkey FOREIGN KEY(target_dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE;

ALTER TABLE dagrun_asset_event DROP CONSTRAINT IF EXISTS dagrun_dataset_events_pkey;

ALTER TABLE dagrun_asset_event DROP CONSTRAINT IF EXISTS dagrun_dataset_event_pkey;

DROP INDEX idx_dagrun_dataset_events_dag_run_id;

CREATE INDEX idx_dagrun_asset_events_dag_run_id ON dagrun_asset_event (dag_run_id);

ALTER TABLE dagrun_asset_event ADD CONSTRAINT dagrun_asset_event_dag_run_id_fkey FOREIGN KEY(dag_run_id) REFERENCES dag_run (id) ON DELETE CASCADE;

DROP INDEX idx_dagrun_dataset_events_event_id;

CREATE INDEX idx_dagrun_asset_events_event_id ON dagrun_asset_event (event_id);

ALTER TABLE dagrun_asset_event ADD CONSTRAINT dagrun_asset_event_event_id_fkey FOREIGN KEY(event_id) REFERENCES asset_event (id) ON DELETE CASCADE;

ALTER TABLE dagrun_asset_event ADD CONSTRAINT dagrun_asset_event_pkey PRIMARY KEY (event_id, dag_run_id);

ALTER TABLE asset_event ALTER COLUMN dataset_id TYPE INTEGER;

ALTER TABLE asset_event ALTER COLUMN dataset_id SET NOT NULL;

ALTER TABLE asset_event RENAME dataset_id TO asset_id;

DROP INDEX idx_dataset_id_timestamp;

CREATE INDEX idx_asset_id_timestamp ON asset_event (asset_id, timestamp);

DROP INDEX idx_dataset_alias_name_unique;

CREATE UNIQUE INDEX idx_asset_alias_name_unique ON asset_alias (name);

ALTER TABLE dag ALTER COLUMN dataset_expression TYPE JSON;

ALTER TABLE dag RENAME dataset_expression TO asset_expression;

-- Running upgrade 05234396c6fc -> d59cbbef95eb

ALTER TABLE task_instance ADD COLUMN id UUID;

DO $$
DECLARE
    pgcrypto_installed BOOLEAN;
BEGIN
    -- Check if pgcrypto is already installed
    pgcrypto_installed := EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto');

    -- Attempt to create pgcrypto if it is not installed
    IF NOT pgcrypto_installed THEN
        BEGIN
            CREATE EXTENSION pgcrypto;
            pgcrypto_installed := TRUE;
            RAISE NOTICE 'pgcrypto extension successfully created.';
        EXCEPTION
            WHEN insufficient_privilege THEN
                RAISE NOTICE 'pgcrypto extension could not be installed due to insufficient privileges; using fallback';
                pgcrypto_installed := FALSE;
            WHEN OTHERS THEN
                RAISE NOTICE 'An unexpected error occurred while attempting to install pgcrypto; using fallback';
                pgcrypto_installed := FALSE;
        END;
    END IF;
END $$;

CREATE OR REPLACE FUNCTION uuid_generate_v7(p_timestamp timestamp with time zone)
RETURNS uuid
LANGUAGE plpgsql
PARALLEL SAFE
AS $$
DECLARE
    unix_time_ms CONSTANT bytea NOT NULL DEFAULT substring(int8send((extract(epoch FROM p_timestamp) * 1000)::bigint) from 3);
    buffer bytea;
    pgcrypto_installed BOOLEAN := EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto');
BEGIN
    -- Use pgcrypto if available, otherwise use the fallback
    -- fallback from https://brandur.org/fragments/secure-bytes-without-pgcrypto
    IF pgcrypto_installed THEN
        buffer := unix_time_ms || gen_random_bytes(10);
    ELSE
        buffer := unix_time_ms || substring(uuid_send(gen_random_uuid()) FROM 1 FOR 5) ||
                  substring(uuid_send(gen_random_uuid()) FROM 12 FOR 5);
    END IF;

    -- Set UUID version and variant bits
    buffer := set_byte(buffer, 6, (b'0111' || get_byte(buffer, 6)::bit(4))::bit(8)::int);
    buffer := set_byte(buffer, 8, (b'10'   || get_byte(buffer, 8)::bit(6))::bit(8)::int);
    RETURN encode(buffer, 'hex')::uuid;
END
$$;;

processing batch 1
WITH cte AS (
                        SELECT ctid
                        FROM task_instance
                        WHERE id IS NULL
                        LIMIT 10000
                    )
                    UPDATE task_instance
                    SET id = uuid_generate_v7(coalesce(queued_dttm, start_date, clock_timestamp()))
                    FROM cte
                    WHERE task_instance.ctid = cte.ctid;

DROP FUNCTION IF EXISTS uuid_generate_v7(timestamp with time zone);;

ALTER TABLE IF EXISTS task_instance DROP CONSTRAINT task_instance_pkey CASCADE;

ALTER TABLE task_instance ALTER COLUMN id TYPE UUID;

ALTER TABLE task_instance ALTER COLUMN id SET NOT NULL;

ALTER TABLE task_instance ADD CONSTRAINT task_instance_composite_key UNIQUE (dag_id, task_id, run_id, map_index);

ALTER TABLE task_instance ADD CONSTRAINT task_instance_pkey PRIMARY KEY (id);

ALTER TABLE rendered_task_instance_fields ADD CONSTRAINT rtif_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE;

ALTER TABLE task_fail ADD CONSTRAINT task_fail_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE;

ALTER TABLE task_instance_note ADD CONSTRAINT task_instance_note_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE;

ALTER TABLE task_reschedule ADD CONSTRAINT task_reschedule_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE;

ALTER TABLE xcom ADD CONSTRAINT xcom_task_instance_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE;

ALTER TABLE task_instance_history ADD CONSTRAINT task_instance_history_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE ON UPDATE CASCADE;

ALTER TABLE task_map ADD CONSTRAINT task_map_task_instance_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES task_instance (dag_id, task_id, run_id, map_index) ON DELETE CASCADE ON UPDATE CASCADE;

-- Running upgrade d59cbbef95eb -> 486ac7936b78

ALTER TABLE dag DROP COLUMN scheduler_lock;

-- Running upgrade 486ac7936b78 -> 5f57a45b8433

DROP TABLE task_fail;

-- Running upgrade 5f57a45b8433 -> d8cd3297971e

ALTER TABLE task_instance ADD COLUMN last_heartbeat_at TIMESTAMP WITH TIME ZONE;

DROP INDEX ti_job_id;

CREATE INDEX ti_heartbeat ON task_instance (last_heartbeat_at);

ALTER TABLE task_instance DROP COLUMN job_id;

ALTER TABLE task_instance_history DROP COLUMN job_id;

-- Running upgrade d8cd3297971e -> d03e4a635aa3

ALTER TABLE dag DROP COLUMN pickle_id;

ALTER TABLE dag DROP COLUMN last_pickled;

DROP TABLE dag_pickle;

-- Running upgrade d03e4a635aa3 -> 2b47dc6bc8df

delete from dag_code;;

delete from serialized_dag;;

CREATE TABLE dag_version (
    id UUID NOT NULL,
    version_number INTEGER NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    last_updated TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT dag_version_pkey PRIMARY KEY (id),
    CONSTRAINT dag_version_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE,
    CONSTRAINT dag_id_v_name_v_number_unique_constraint UNIQUE (dag_id, version_number)
);

ALTER TABLE dag_code DROP CONSTRAINT dag_code_pkey;

ALTER TABLE dag_code DROP COLUMN fileloc_hash;

ALTER TABLE dag_code ADD COLUMN id UUID NOT NULL;

ALTER TABLE dag_code ADD CONSTRAINT dag_code_pkey PRIMARY KEY (id);

ALTER TABLE dag_code ADD COLUMN dag_version_id UUID NOT NULL;

ALTER TABLE dag_code ADD COLUMN source_code_hash VARCHAR(32) NOT NULL;

ALTER TABLE dag_code ADD COLUMN dag_id VARCHAR(250) NOT NULL;

ALTER TABLE dag_code ADD COLUMN created_at TIMESTAMP WITH TIME ZONE NOT NULL;

ALTER TABLE dag_code ADD CONSTRAINT dag_code_dag_version_id_fkey FOREIGN KEY(dag_version_id) REFERENCES dag_version (id) ON DELETE CASCADE;

ALTER TABLE dag_code ADD CONSTRAINT dag_code_dag_version_id_uq UNIQUE (dag_version_id);

ALTER TABLE serialized_dag DROP CONSTRAINT serialized_dag_pkey;

DROP INDEX idx_fileloc_hash;

ALTER TABLE serialized_dag DROP COLUMN fileloc_hash;

ALTER TABLE serialized_dag DROP COLUMN fileloc;

ALTER TABLE serialized_dag ADD COLUMN id UUID NOT NULL;

ALTER TABLE serialized_dag ADD COLUMN dag_version_id UUID NOT NULL;

ALTER TABLE serialized_dag ADD COLUMN created_at TIMESTAMP WITH TIME ZONE NOT NULL;

ALTER TABLE serialized_dag ADD CONSTRAINT serialized_dag_pkey PRIMARY KEY (id);

ALTER TABLE serialized_dag ADD CONSTRAINT serialized_dag_dag_version_id_fkey FOREIGN KEY(dag_version_id) REFERENCES dag_version (id) ON DELETE CASCADE;

ALTER TABLE serialized_dag ADD CONSTRAINT serialized_dag_dag_version_id_uq UNIQUE (dag_version_id);

ALTER TABLE task_instance ADD COLUMN dag_version_id UUID;

ALTER TABLE task_instance ADD CONSTRAINT task_instance_dag_version_id_fkey FOREIGN KEY(dag_version_id) REFERENCES dag_version (id) ON DELETE CASCADE;

ALTER TABLE task_instance_history ADD COLUMN dag_version_id UUID;

ALTER TABLE dag_run DROP COLUMN dag_hash;

ALTER TABLE dag_run ADD COLUMN created_dag_version_id UUID;

ALTER TABLE dag_run ADD CONSTRAINT created_dag_version_id_fkey FOREIGN KEY(created_dag_version_id) REFERENCES dag_version (id) ON DELETE SET NULL;

-- Running upgrade 2b47dc6bc8df -> 9fc3fc5de720

CREATE TABLE asset_trigger (
    trigger_id INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
    CONSTRAINT asset_trigger_pkey PRIMARY KEY (trigger_id, asset_id),
    CONSTRAINT asset_trigger_trigger_id_fkey FOREIGN KEY(trigger_id) REFERENCES trigger (id) ON DELETE CASCADE,
    CONSTRAINT asset_trigger_asset_id_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE
);

CREATE INDEX idx_asset_trigger_asset_id ON asset_trigger (asset_id);

CREATE INDEX idx_asset_trigger_trigger_id ON asset_trigger (trigger_id);

-- Running upgrade 9fc3fc5de720 -> eed27faa34e3

CREATE TABLE IF NOT EXISTS _xcom_archive (
    dag_run_id INTEGER NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    map_index INTEGER DEFAULT -1 NOT NULL,
    key VARCHAR(512) NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    value BYTEA,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT _xcom_archive_pkey PRIMARY KEY (dag_run_id, task_id, map_index, key)
);

INSERT INTO _xcom_archive (dag_run_id, task_id, map_index, key, dag_id, run_id, value, timestamp)
            SELECT dag_run_id, task_id, map_index, key, dag_id, run_id, value, timestamp
            FROM xcom
            WHERE value IS NOT NULL AND get_byte(value, 0) = 128;

DELETE FROM xcom WHERE value IS NOT NULL AND get_byte(value, 0) = 128;

UPDATE xcom
                SET value = convert_to(
                    replace(
                        replace(
                            replace(convert_from(value, 'UTF8'), '\\', chr(1)),
                            '\u0000', ''
                        ),
                        chr(1), '\\'
                    ),
                    'UTF8'
                )
                WHERE value IS NOT NULL AND get_byte(value, 0) != 128
                    -- chr(1) never appears in the JSON text, json.dumps escapes control bytes.
                    -- The chain is an identity without the escape, so those rows are skipped
                    -- rather than rewritten.
                    AND position(convert_to('\u0000', 'UTF8') in value) > 0;

CREATE OR REPLACE FUNCTION pg_temp._airflow_xcom_needs_nan_fix(txt text)
                RETURNS boolean AS $$
                BEGIN
                    IF txt !~ '(NaN|Infinity)' THEN
                        RETURN false;
                    END IF;
                    PERFORM txt::jsonb;
                    RETURN false;
                EXCEPTION WHEN others THEN
                    RETURN true;
                END;
                $$ LANGUAGE plpgsql;

UPDATE xcom
                SET value = convert_to(
                    regexp_replace(
                        convert_from(value, 'UTF8'),
                        -- Group 1 is the preceding delimiter, or ^ for a bare scalar value. The
                        -- closing delimiter is a lookahead rather than a consuming group so that
                        -- consecutive tokens in an array ([NaN, Infinity]) each match. NaN and
                        -- Infinity share one pass to avoid a second table scan.
                        '([:,\[]\s*|^)(NaN|-?Infinity)(?=\s*[,}\]]|$)',
                        '\1null',
                        'g'
                    ),
                    'UTF8'
                )
                WHERE value IS NOT NULL AND get_byte(value, 0) != 128
                    AND pg_temp._airflow_xcom_needs_nan_fix(convert_from(value, 'UTF8'));

ALTER TABLE xcom
            ALTER COLUMN value TYPE JSONB
            USING CASE
                WHEN value IS NOT NULL THEN CAST(CONVERT_FROM(value, 'UTF8') AS JSONB)
                ELSE NULL
            END;

-- Running upgrade eed27faa34e3 -> e229247a6cb1

CREATE TABLE dag_bundle (
    name VARCHAR(250) NOT NULL,
    active BOOLEAN,
    version VARCHAR(200),
    last_refreshed TIMESTAMP WITH TIME ZONE,
    CONSTRAINT dag_bundle_pkey PRIMARY KEY (name)
);

ALTER TABLE dag ADD COLUMN bundle_name VARCHAR(250);

ALTER TABLE dag ADD COLUMN bundle_version VARCHAR(200);

ALTER TABLE dag ADD CONSTRAINT dag_bundle_name_fkey FOREIGN KEY(bundle_name) REFERENCES dag_bundle (name);

ALTER TABLE dag_run ADD COLUMN bundle_version VARCHAR(250);

ALTER TABLE import_error ADD COLUMN bundle_name VARCHAR(250);

ALTER TABLE dag_version ADD COLUMN bundle_name VARCHAR(250);

ALTER TABLE dag_version ADD COLUMN bundle_version VARCHAR(250);

-- Running upgrade e229247a6cb1 -> 038dc8bc6284

ALTER TABLE task_instance ALTER COLUMN trigger_timeout TYPE TIMESTAMP WITH TIME ZONE;

-- Running upgrade 038dc8bc6284 -> 237cef8dfea1

CREATE TABLE deadline (
    id UUID NOT NULL,
    dag_id VARCHAR(250),
    dagrun_id INTEGER,
    deadline TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    callback VARCHAR(500) NOT NULL,
    callback_kwargs JSON,
    CONSTRAINT deadline_pkey PRIMARY KEY (id),
    CONSTRAINT deadline_dagrun_id_fkey FOREIGN KEY(dagrun_id) REFERENCES dag_run (id) ON DELETE CASCADE,
    CONSTRAINT deadline_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE
);

CREATE INDEX deadline_idx ON deadline (deadline);

-- Running upgrade 237cef8dfea1 -> 5c9c0231baa2

ALTER TABLE callback_request DROP COLUMN processor_subdir;

ALTER TABLE dag DROP COLUMN processor_subdir;

ALTER TABLE import_error DROP COLUMN processor_subdir;

ALTER TABLE serialized_dag DROP COLUMN processor_subdir;

-- Running upgrade 5c9c0231baa2 -> 38770795785f

CREATE TABLE dag_schedule_asset_name_reference (
    name VARCHAR(1500) NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT dsanr_pkey PRIMARY KEY (name, dag_id),
    CONSTRAINT dsanr_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE
);

CREATE INDEX idx_dag_schedule_asset_name_reference_dag_id ON dag_schedule_asset_name_reference (dag_id);

CREATE TABLE dag_schedule_asset_uri_reference (
    uri VARCHAR(1500) NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT dsaur_pkey PRIMARY KEY (uri, dag_id),
    CONSTRAINT dsaur_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE
);

CREATE INDEX idx_dag_schedule_asset_uri_reference_dag_id ON dag_schedule_asset_uri_reference (dag_id);

-- Running upgrade 38770795785f -> e39a26ac59f6

ALTER TABLE dag_run ADD COLUMN conf_json JSONB;

------------
--  WARNING: Unable to migrate the data in the 'conf' column while in offline mode!
--  The 'conf' column will be set to NULL in offline mode.
--  Avoid using offline mode if you need to retain 'conf' values.
------------

ALTER TABLE dag_run DROP COLUMN conf;

ALTER TABLE dag_run RENAME conf_json TO conf;

-- Running upgrade e39a26ac59f6 -> 8ea135928435

ALTER TABLE dag ADD COLUMN relative_fileloc VARCHAR(2000);

-- Running upgrade 8ea135928435 -> 33b04e4bfa19

ALTER TABLE task_instance ADD COLUMN scheduled_dttm TIMESTAMP WITH TIME ZONE;

ALTER TABLE task_instance_history ADD COLUMN scheduled_dttm TIMESTAMP WITH TIME ZONE;

-- Running upgrade 33b04e4bfa19 -> 6a9e7a527a88

ALTER TABLE dag_run ADD COLUMN run_after TIMESTAMP WITH TIME ZONE;

update dag_run set run_after = coalesce(data_interval_end, logical_date);

ALTER TABLE dag_run ALTER COLUMN run_after SET NOT NULL;

CREATE INDEX idx_dag_run_run_after ON dag_run (run_after);

-- Running upgrade 6a9e7a527a88 -> e00344393f31

ALTER TABLE dag_run DROP COLUMN external_trigger;

-- Running upgrade e00344393f31 -> 7645189f3479

ALTER TABLE task_instance_history ADD COLUMN task_instance_id UUID;

ALTER TABLE task_instance_history ADD COLUMN try_id UUID;

SELECT id FROM task_instance_history WHERE try_id IS NULL;

UPDATE task_instance_history SET task_instance_id = task_instance.id
            FROM task_instance
            WHERE task_instance_history.task_id = task_instance.task_id
            AND task_instance_history.dag_id = task_instance.dag_id
            AND task_instance_history.run_id = task_instance.run_id
            AND task_instance_history.map_index = task_instance.map_index;

ALTER TABLE task_instance_history ALTER COLUMN try_id SET NOT NULL;

ALTER TABLE task_instance_history DROP COLUMN id;

ALTER TABLE task_instance_history ALTER COLUMN task_instance_id SET NOT NULL;

ALTER TABLE task_instance_history ADD CONSTRAINT task_instance_history_pkey PRIMARY KEY (try_id);

-- Running upgrade 7645189f3479 -> cf87489a35df

ALTER TABLE task_instance_note ADD COLUMN ti_id UUID;

UPDATE task_instance_note SET ti_id = task_instance.id
            FROM task_instance
            WHERE task_instance_note.task_id = task_instance.task_id
            AND task_instance_note.dag_id = task_instance.dag_id
            AND task_instance_note.run_id = task_instance.run_id
            AND task_instance_note.map_index = task_instance.map_index;

ALTER TABLE task_instance_note ALTER COLUMN ti_id SET NOT NULL;

ALTER TABLE task_instance_note DROP CONSTRAINT task_instance_note_ti_fkey;

ALTER TABLE task_instance_note DROP CONSTRAINT task_instance_note_pkey;

ALTER TABLE task_instance_note DROP COLUMN map_index;

ALTER TABLE task_instance_note DROP COLUMN dag_id;

ALTER TABLE task_instance_note DROP COLUMN task_id;

ALTER TABLE task_instance_note DROP COLUMN run_id;

ALTER TABLE task_instance_note ADD CONSTRAINT task_instance_note_pkey PRIMARY KEY (ti_id);

ALTER TABLE task_instance_note ADD CONSTRAINT task_instance_note_ti_fkey FOREIGN KEY(ti_id) REFERENCES task_instance (id) ON DELETE CASCADE;

-- Running upgrade cf87489a35df -> 16f7f5ee874e

ALTER TABLE dag DROP COLUMN default_view;

-- Running upgrade 16f7f5ee874e -> d469d27e2a64

ALTER TABLE task_reschedule ADD COLUMN ti_id UUID;

UPDATE task_reschedule SET ti_id = task_instance.id
            FROM task_instance
            WHERE task_reschedule.task_id = task_instance.task_id
            AND task_reschedule.dag_id = task_instance.dag_id
            AND task_reschedule.run_id = task_instance.run_id
            AND task_reschedule.map_index = task_instance.map_index;

ALTER TABLE task_reschedule ALTER COLUMN ti_id SET NOT NULL;

ALTER TABLE task_reschedule DROP CONSTRAINT task_reschedule_ti_fkey;

ALTER TABLE task_reschedule DROP CONSTRAINT task_reschedule_dr_fkey;

ALTER TABLE task_reschedule ADD CONSTRAINT task_reschedule_ti_fkey FOREIGN KEY(ti_id) REFERENCES task_instance (id) ON DELETE CASCADE;

DROP INDEX idx_task_reschedule_dag_run;

DROP INDEX idx_task_reschedule_dag_task_run;

ALTER TABLE task_reschedule DROP COLUMN map_index;

ALTER TABLE task_reschedule DROP COLUMN dag_id;

ALTER TABLE task_reschedule DROP COLUMN task_id;

ALTER TABLE task_reschedule DROP COLUMN run_id;

-- Running upgrade d469d27e2a64 -> be2cc2f742cf

DELETE FROM dag_priority_parsing_request;

ALTER TABLE dag_priority_parsing_request ADD COLUMN bundle_name VARCHAR(250) NOT NULL;

ALTER TABLE dag_priority_parsing_request ADD COLUMN relative_fileloc VARCHAR(2000) NOT NULL;

ALTER TABLE dag_priority_parsing_request DROP COLUMN fileloc;

-- Running upgrade be2cc2f742cf -> ec62e120484d

ALTER TABLE dag_run ADD COLUMN scheduled_by_job_id INTEGER;

ALTER TABLE dag_run ADD COLUMN context_carrier JSONB;

ALTER TABLE dag_run ADD COLUMN span_status VARCHAR(250) DEFAULT 'not_started' NOT NULL;

ALTER TABLE task_instance ADD COLUMN context_carrier JSONB;

ALTER TABLE task_instance ADD COLUMN span_status VARCHAR(250) DEFAULT 'not_started' NOT NULL;

ALTER TABLE task_instance_history ADD COLUMN context_carrier JSONB;

ALTER TABLE task_instance_history ADD COLUMN span_status VARCHAR(250) DEFAULT 'not_started' NOT NULL;

-- Running upgrade ec62e120484d -> 0e9519b56710

update dag_run set run_type = 'asset_triggered' where run_type = 'dataset_triggered';

-- Running upgrade 0e9519b56710 -> 959e216a3abb

ALTER TABLE dag ALTER COLUMN is_active TYPE BOOLEAN;

ALTER TABLE dag RENAME is_active TO is_stale;

UPDATE dag SET is_stale = NOT is_stale;

-- Running upgrade 959e216a3abb -> 29ce7909c52b

CREATE INDEX idx_tih_dag_run ON task_instance_history (dag_id, run_id);

ALTER TABLE task_instance_history DROP COLUMN task_instance_id;

ALTER TABLE task_instance_history RENAME try_id TO task_instance_id;

ALTER TABLE task_instance_note DROP CONSTRAINT task_instance_note_ti_fkey;

ALTER TABLE task_instance_note ADD CONSTRAINT task_instance_note_ti_fkey FOREIGN KEY(ti_id) REFERENCES task_instance (id) ON DELETE CASCADE ON UPDATE CASCADE;

ALTER TABLE task_reschedule DROP COLUMN try_number;

-- Running upgrade 29ce7909c52b -> fe199e1abd77

DELETE FROM import_error;

-- Running upgrade fe199e1abd77 -> dfee8bd5d574

ALTER TABLE dag ADD COLUMN deadline JSON;

-- Running upgrade dfee8bd5d574 -> 0242ac120002

DROP INDEX deadline_idx;

ALTER TABLE deadline ALTER COLUMN deadline TYPE TIMESTAMP WITH TIME ZONE;

ALTER TABLE deadline RENAME deadline TO deadline_time;

CREATE INDEX deadline_time_idx ON deadline (deadline_time);

-- Running upgrade 0242ac120002 -> 3ac9e5732b1f

ALTER TABLE task_instance DROP CONSTRAINT task_instance_dag_version_id_fkey;

ALTER TABLE task_instance ADD CONSTRAINT task_instance_dag_version_id_fkey FOREIGN KEY(dag_version_id) REFERENCES dag_version (id) ON DELETE RESTRICT;

-- Running upgrade 3ac9e5732b1f -> 583e80dfcef4

CREATE TABLE task_inlet_asset_reference (
    asset_id INTEGER NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT tiar_pkey PRIMARY KEY (asset_id, dag_id, task_id),
    CONSTRAINT tiar_asset_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE,
    CONSTRAINT tiar_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE
);

CREATE INDEX idx_task_inlet_asset_reference_dag_id ON task_inlet_asset_reference (dag_id);

-- Running upgrade 583e80dfcef4 -> 66a7743fe20e

ALTER TABLE backfill ADD COLUMN triggering_user_name VARCHAR(512);

ALTER TABLE dag_run ADD COLUMN triggering_user_name VARCHAR(512);

-- Running upgrade 66a7743fe20e -> ffdb0566c7c0

CREATE TABLE dag_favorite (
    user_id VARCHAR(250) NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    CONSTRAINT dag_favorite_pkey PRIMARY KEY (user_id, dag_id),
    CONSTRAINT dag_favorite_dag_id_fkey FOREIGN KEY(dag_id) REFERENCES dag (dag_id) ON DELETE CASCADE
);

-- Running upgrade ffdb0566c7c0 -> 40f7c30a228b

CREATE TABLE hitl_detail (
    ti_id UUID NOT NULL,
    options JSON NOT NULL,
    subject TEXT NOT NULL,
    body TEXT,
    defaults JSON,
    multiple BOOLEAN,
    params JSON NOT NULL,
    assignees JSON,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    responded_at TIMESTAMP WITH TIME ZONE,
    responded_by JSON,
    chosen_options JSON,
    params_input JSON NOT NULL,
    CONSTRAINT hitl_detail_pkey PRIMARY KEY (ti_id),
    CONSTRAINT hitl_detail_ti_fkey FOREIGN KEY(ti_id) REFERENCES task_instance (id) ON DELETE CASCADE ON UPDATE CASCADE
);

-- Running upgrade 40f7c30a228b -> 09fa89ba1710

ALTER TABLE deadline ADD COLUMN trigger_id INTEGER;

ALTER TABLE deadline ADD CONSTRAINT deadline_trigger_id_fkey FOREIGN KEY(trigger_id) REFERENCES trigger (id);

-- Running upgrade 09fa89ba1710 -> f56f68b9e02f

ALTER TABLE deadline ADD COLUMN callback_state VARCHAR(20);

DROP INDEX deadline_time_idx;

CREATE INDEX deadline_callback_state_time_idx ON deadline (callback_state, deadline_time);

-- Running upgrade f56f68b9e02f -> 3bda03debd04

ALTER TABLE dag_bundle ADD COLUMN signed_url_template VARCHAR(200);

ALTER TABLE dag_bundle ADD COLUMN template_params JSON;

-- Running upgrade 3bda03debd04 -> 808787349f22

------------
--  WARNING: Unable to migrate the data in the deadline table
--  while in offline mode!  All rows in the deadline table will
--  be deleted.
------------

DELETE FROM deadline;

ALTER TABLE deadline DROP COLUMN callback;

ALTER TABLE deadline DROP COLUMN callback_kwargs;

ALTER TABLE deadline ADD COLUMN callback JSON NOT NULL;

-- Running upgrade 808787349f22 -> a169942745c2

ALTER TABLE deadline DROP CONSTRAINT deadline_dag_id_fkey;

ALTER TABLE deadline DROP COLUMN dag_id;

-- Running upgrade a169942745c2 -> 7582ea3f3dd5

INSERT INTO dag_bundle (name) VALUES
                    ('example_dags'),
                    ('dags-folder')
                ON CONFLICT (name) DO NOTHING;;

UPDATE dag
                SET bundle_name =
                    CASE
                        WHEN fileloc LIKE '%%/airflow/example_dags/%%' THEN 'example_dags'
                        ELSE 'dags-folder'
                    END
                WHERE bundle_name IS NULL;

ALTER TABLE dag DROP CONSTRAINT dag_bundle_name_fkey;

ALTER TABLE dag ALTER COLUMN bundle_name SET NOT NULL;

ALTER TABLE dag_bundle ALTER COLUMN name SET NOT NULL;

ALTER TABLE dag ADD CONSTRAINT dag_bundle_name_fkey FOREIGN KEY(bundle_name) REFERENCES dag_bundle (name);

-- Running upgrade 7582ea3f3dd5 -> a3c7f2b18d4e

CREATE TABLE team (
    id UUID NOT NULL,
    name VARCHAR(50) NOT NULL,
    CONSTRAINT team_pkey PRIMARY KEY (id),
    CONSTRAINT team_name_uq UNIQUE (name)
);

CREATE TABLE dag_bundle_team (
    dag_bundle_name VARCHAR(250) NOT NULL,
    team_id UUID NOT NULL,
    CONSTRAINT dag_bundle_team_pkey PRIMARY KEY (dag_bundle_name, team_id),
    CONSTRAINT dag_bundle_team_dag_bundle_name_fkey FOREIGN KEY(dag_bundle_name) REFERENCES dag_bundle (name) ON DELETE CASCADE,
    CONSTRAINT dag_bundle_team_team_id_fkey FOREIGN KEY(team_id) REFERENCES team (id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX idx_dag_bundle_team_dag_bundle_name ON dag_bundle_team (dag_bundle_name);

CREATE INDEX idx_dag_bundle_team_team_id ON dag_bundle_team (team_id);

ALTER TABLE connection ADD COLUMN team_id UUID;

ALTER TABLE connection ADD CONSTRAINT connection_team_id_fkey FOREIGN KEY(team_id) REFERENCES team (id);

ALTER TABLE variable ADD COLUMN team_id UUID;

ALTER TABLE variable ADD CONSTRAINT variable_team_id_fkey FOREIGN KEY(team_id) REFERENCES team (id);

ALTER TABLE slot_pool ADD COLUMN team_id UUID;

ALTER TABLE slot_pool ADD CONSTRAINT slot_pool_team_id_fkey FOREIGN KEY(team_id) REFERENCES team (id);

-- Running upgrade a3c7f2b18d4e -> eaf332f43c7c

ALTER TABLE dag ADD COLUMN last_parse_duration FLOAT;

-- Running upgrade eaf332f43c7c -> cc92b33c6709

-- Running upgrade cc92b33c6709 -> 82dbd68e6171

CREATE INDEX idx_task_reschedule_ti_id_id_desc ON task_reschedule (ti_id, id DESC);

-- Running upgrade 82dbd68e6171 -> 509b94a1042d

ALTER TABLE dag_bundle ALTER COLUMN signed_url_template TYPE TEXT;

-- Running upgrade 509b94a1042d -> 15d84ca19038

DROP TABLE IF EXISTS asset_trigger;

CREATE TABLE asset_watcher (
    name VARCHAR(1500) NOT NULL,
    asset_id INTEGER NOT NULL,
    trigger_id INTEGER NOT NULL,
    CONSTRAINT asset_watcher_pkey PRIMARY KEY (asset_id, trigger_id),
    CONSTRAINT awm_asset_id_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE,
    CONSTRAINT awm_trigger_id_fkey FOREIGN KEY(trigger_id) REFERENCES trigger (id) ON DELETE CASCADE
);

CREATE INDEX idx_awm_trigger_id ON asset_watcher (trigger_id);

-- Running upgrade 15d84ca19038 -> ab6dc0c82d0e

------------
--  WARNING: Converting JSON to JSONB in offline mode!
--  This migration converts the 'data' column from JSON to JSONB type.
--  Verify the generated SQL is correct for your use case.
------------

ALTER TABLE serialized_dag
            ALTER COLUMN data TYPE JSONB
            USING data::JSONB;

-- Running upgrade ab6dc0c82d0e -> 1b2c3d4e5f6g

ALTER TABLE dag_bundle_team ALTER COLUMN dag_bundle_name TYPE VARCHAR(250);

-- Running upgrade 1b2c3d4e5f6g -> 5cc8117e9285

CREATE TABLE hitl_detail_history (
    ti_history_id UUID NOT NULL,
    options JSON NOT NULL,
    subject TEXT NOT NULL,
    body TEXT,
    defaults JSON,
    multiple BOOLEAN,
    params JSON NOT NULL,
    assignees JSON,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    responded_at TIMESTAMP WITH TIME ZONE,
    responded_by JSON,
    chosen_options JSON,
    params_input JSON NOT NULL,
    CONSTRAINT hitl_detail_history_pkey PRIMARY KEY (ti_history_id),
    CONSTRAINT hitl_detail_history_tih_fkey FOREIGN KEY(ti_history_id) REFERENCES task_instance_history (task_instance_id) ON DELETE CASCADE ON UPDATE CASCADE
);

-- Running upgrade 5cc8117e9285 -> 69ddce9a7247

ALTER TABLE dag ADD COLUMN fail_fast BOOLEAN DEFAULT '0' NOT NULL;

-- Running upgrade 69ddce9a7247 -> b87d2135fa50

DELETE FROM callback_request;

ALTER TABLE callback_request RENAME TO callback;

ALTER TABLE callback ADD COLUMN type VARCHAR(20) NOT NULL;

ALTER TABLE callback ADD COLUMN fetch_method VARCHAR(20) NOT NULL;

ALTER TABLE callback ADD COLUMN data JSONB NOT NULL;

ALTER TABLE callback ADD COLUMN state VARCHAR(10);

ALTER TABLE callback ADD COLUMN output TEXT;

ALTER TABLE callback ADD COLUMN trigger_id INTEGER;

ALTER TABLE callback ADD CONSTRAINT callback_trigger_id_fkey FOREIGN KEY(trigger_id) REFERENCES trigger (id);

ALTER TABLE callback DROP COLUMN id;

ALTER TABLE callback ADD COLUMN id UUID NOT NULL;

ALTER TABLE callback ADD CONSTRAINT callback_pkey PRIMARY KEY (id);

ALTER TABLE callback DROP COLUMN callback_data;

ALTER TABLE callback DROP COLUMN callback_type;

-- Running upgrade b87d2135fa50 -> e812941398f4

ALTER TABLE deadline ADD COLUMN missed BOOLEAN;

ALTER TABLE deadline ADD COLUMN callback_id UUID;

------------
--  WARNING: Unable to migrate the data in the deadline table while in offline mode!
--  All the rows in the deadline table will be deleted in this mode.
------------

DELETE FROM deadline;

ALTER TABLE deadline ALTER COLUMN missed SET NOT NULL;

ALTER TABLE deadline ALTER COLUMN callback_id SET NOT NULL;

CREATE INDEX deadline_missed_deadline_time_idx ON deadline (missed, deadline_time);

CREATE INDEX deadline_callback_id_idx ON deadline (callback_id);

DROP INDEX deadline_callback_state_time_idx;

ALTER TABLE deadline ADD CONSTRAINT deadline_callback_id_fkey FOREIGN KEY(callback_id) REFERENCES callback (id) ON DELETE CASCADE;

ALTER TABLE deadline DROP CONSTRAINT deadline_trigger_id_fkey;

ALTER TABLE deadline DROP COLUMN callback;

ALTER TABLE deadline DROP COLUMN trigger_id;

ALTER TABLE deadline DROP COLUMN callback_state;

-- Running upgrade e812941398f4 -> 665854ef0536

CREATE TABLE partitioned_asset_key_log (
    id SERIAL NOT NULL,
    asset_id INTEGER NOT NULL,
    asset_event_id INTEGER NOT NULL,
    asset_partition_dag_run_id INTEGER NOT NULL,
    source_partition_key VARCHAR(250) NOT NULL,
    target_dag_id VARCHAR(250) NOT NULL,
    target_partition_key VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT partitioned_asset_key_log_pkey PRIMARY KEY (id)
);

CREATE TABLE asset_partition_dag_run (
    id SERIAL NOT NULL,
    target_dag_id VARCHAR(250) NOT NULL,
    created_dag_run_id INTEGER,
    partition_key VARCHAR(250) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT asset_partition_dag_run_pkey PRIMARY KEY (id),
    CONSTRAINT apdr_created_dag_run_id_fkey FOREIGN KEY(created_dag_run_id) REFERENCES dag_run (id) ON DELETE CASCADE
);

ALTER TABLE asset_event ADD COLUMN partition_key VARCHAR(250);

ALTER TABLE dag_run ADD COLUMN partition_key VARCHAR(250);

-- Running upgrade 665854ef0536 -> b12d4f98a91e

ALTER TABLE connection DROP CONSTRAINT connection_team_id_fkey;

ALTER TABLE variable DROP CONSTRAINT variable_team_id_fkey;

ALTER TABLE slot_pool DROP CONSTRAINT slot_pool_team_id_fkey;

ALTER TABLE dag_bundle_team DROP CONSTRAINT dag_bundle_team_team_id_fkey;

DROP INDEX idx_dag_bundle_team_team_id;

ALTER TABLE connection ALTER COLUMN team_id TYPE VARCHAR(50);

ALTER TABLE connection ALTER COLUMN team_id DROP NOT NULL;

ALTER TABLE connection RENAME team_id TO team_name;

ALTER TABLE variable ALTER COLUMN team_id TYPE VARCHAR(50);

ALTER TABLE variable ALTER COLUMN team_id DROP NOT NULL;

ALTER TABLE variable RENAME team_id TO team_name;

ALTER TABLE slot_pool ALTER COLUMN team_id TYPE VARCHAR(50);

ALTER TABLE slot_pool ALTER COLUMN team_id DROP NOT NULL;

ALTER TABLE slot_pool RENAME team_id TO team_name;

ALTER TABLE dag_bundle_team ALTER COLUMN team_id TYPE VARCHAR(50);

ALTER TABLE dag_bundle_team ALTER COLUMN team_id SET NOT NULL;

ALTER TABLE dag_bundle_team RENAME team_id TO team_name;

ALTER TABLE team DROP CONSTRAINT team_pkey;

ALTER TABLE team DROP CONSTRAINT team_name_uq;

ALTER TABLE team DROP COLUMN id;

ALTER TABLE team ADD CONSTRAINT team_pkey PRIMARY KEY (name);

CREATE INDEX idx_dag_bundle_team_team_name ON dag_bundle_team (team_name);

ALTER TABLE dag_bundle_team ADD CONSTRAINT dag_bundle_team_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE CASCADE;

ALTER TABLE connection ADD CONSTRAINT connection_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE SET NULL;

ALTER TABLE variable ADD CONSTRAINT variable_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE SET NULL;

ALTER TABLE slot_pool ADD CONSTRAINT slot_pool_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE SET NULL;

-- Running upgrade b12d4f98a91e -> edc4f85a4619

UPDATE log SET event = '' WHERE event IS NULL;

UPDATE dag SET is_stale = false WHERE is_stale IS NULL;

ALTER TABLE log ALTER COLUMN event SET NOT NULL;

ALTER TABLE dag ALTER COLUMN is_stale SET NOT NULL;

-- Running upgrade edc4f85a4619 -> c47f2e1ab9d4

ALTER TABLE trigger ADD COLUMN queue VARCHAR(256);

-- Running upgrade c47f2e1ab9d4 -> 0b112f49112d

ALTER TABLE dag ADD COLUMN exceeds_max_non_backfill BOOLEAN DEFAULT '0' NOT NULL;

-- Running upgrade 0b112f49112d -> e79fc784f145

ALTER TABLE dag ADD COLUMN timetable_type VARCHAR(255);

UPDATE dag SET timetable_type = '' WHERE timetable_type IS NULL;

ALTER TABLE dag ALTER COLUMN timetable_type SET NOT NULL;

-- Running upgrade e79fc784f145 -> 55297ae24532

CREATE TABLE deadline_alert (
    id UUID NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    serialized_dag_id UUID NOT NULL,
    name VARCHAR(250),
    description TEXT,
    reference JSON NOT NULL,
    interval FLOAT NOT NULL,
    callback_def JSON NOT NULL,
    CONSTRAINT deadline_alert_pkey PRIMARY KEY (id)
);

ALTER TABLE deadline ADD COLUMN deadline_alert_id UUID;

ALTER TABLE deadline ADD COLUMN created_at TIMESTAMP WITH TIME ZONE;

ALTER TABLE deadline ADD COLUMN last_updated_at TIMESTAMP WITH TIME ZONE;

ALTER TABLE deadline ADD CONSTRAINT deadline_deadline_alert_id_fkey FOREIGN KEY(deadline_alert_id) REFERENCES deadline_alert (id) ON DELETE SET NULL;

UPDATE deadline
            SET created_at = NULL, last_updated_at = NULL
            WHERE created_at IS NULL OR last_updated_at IS NULL;

ALTER TABLE deadline ALTER COLUMN created_at SET NOT NULL;

ALTER TABLE deadline ALTER COLUMN last_updated_at SET NOT NULL;

ALTER TABLE deadline_alert ADD CONSTRAINT deadline_alert_serialized_dag_id_fkey FOREIGN KEY(serialized_dag_id) REFERENCES serialized_dag (id) ON DELETE CASCADE;

-- Running upgrade 55297ae24532 -> a5a3e5eb9b8d

ALTER TABLE task_instance ALTER COLUMN external_executor_id TYPE TEXT;

ALTER TABLE task_instance_history ALTER COLUMN external_executor_id TYPE TEXT;

-- Running upgrade a5a3e5eb9b8d -> 53ff648b8a26

CREATE TABLE revoked_token (
    jti VARCHAR(32) NOT NULL,
    exp TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT revoked_token_pkey PRIMARY KEY (jti)
);

CREATE INDEX idx_revoked_token_exp ON revoked_token (exp);

-- Running upgrade 53ff648b8a26 -> f8c9d7e6b5a4

-- Running upgrade f8c9d7e6b5a4 -> e42d9fcd10d9

ALTER TABLE dag ADD COLUMN allowed_run_types JSON;

-- Running upgrade e42d9fcd10d9 -> 134de42d3cb0

ALTER TABLE dag_run ADD COLUMN created_at TIMESTAMP WITH TIME ZONE;

ALTER TABLE backfill_dag_run ADD COLUMN partition_key VARCHAR(250);

ALTER TABLE backfill_dag_run ALTER COLUMN logical_date DROP NOT NULL;

-- Running upgrade 134de42d3cb0 -> 6222ce48e289

ALTER TABLE dag ADD COLUMN timetable_partitioned BOOLEAN DEFAULT '0' NOT NULL;

ALTER TABLE dag ADD COLUMN next_dagrun_partition_key VARCHAR(255);

ALTER TABLE dag ADD COLUMN next_dagrun_partition_date TIMESTAMP WITH TIME ZONE;

ALTER TABLE dag_run ADD COLUMN partition_date TIMESTAMP WITH TIME ZONE;

-- Running upgrade 6222ce48e289 -> 888b59e02a5b

UPDATE connection SET is_encrypted = FALSE WHERE is_encrypted IS NULL;

UPDATE connection SET is_extra_encrypted = FALSE WHERE is_extra_encrypted IS NULL;

UPDATE dag SET is_paused = FALSE WHERE is_paused IS NULL;

UPDATE slot_pool SET slots = 0 WHERE slots IS NULL;

UPDATE task_instance SET try_number = 0 WHERE try_number IS NULL;

UPDATE task_instance SET max_tries = -1 WHERE max_tries IS NULL;

UPDATE variable SET val = '' WHERE val IS NULL;

UPDATE variable SET is_encrypted = FALSE WHERE is_encrypted IS NULL;

UPDATE variable SET key = '__airflow_var_fix_888b59e02a5b_' || id WHERE key IS NULL;

ALTER TABLE connection ALTER COLUMN is_encrypted SET NOT NULL;

ALTER TABLE connection ALTER COLUMN is_extra_encrypted SET NOT NULL;

ALTER TABLE dag ALTER COLUMN is_paused SET NOT NULL;

ALTER TABLE slot_pool ALTER COLUMN slots SET NOT NULL;

ALTER TABLE task_instance ALTER COLUMN try_number SET NOT NULL;

ALTER TABLE task_instance ALTER COLUMN max_tries SET NOT NULL;

ALTER TABLE variable ALTER COLUMN key SET NOT NULL;

ALTER TABLE variable ALTER COLUMN val SET NOT NULL;

ALTER TABLE variable ALTER COLUMN is_encrypted SET NOT NULL;

-- Running upgrade 888b59e02a5b -> 1d6611b6ab7c

ALTER TABLE callback ADD COLUMN bundle_name VARCHAR(250);

            --  WARNING: Unable to backfill callback.bundle_name values while in offline mode!
            --  The bundle_name column will be added without migrating existing dag-processor callback rows.
            --  Run this migration in online mode if you need existing pending callbacks backfilled.

-- Running upgrade 1d6611b6ab7c -> a4c2d171ae18

ALTER TABLE xcom ADD COLUMN dag_result BOOLEAN;

-- Running upgrade a4c2d171ae18 -> 9fabad868fdb

ALTER TABLE dag ADD COLUMN timetable_periodic BOOLEAN DEFAULT '0' NOT NULL;

-- Running upgrade 9fabad868fdb -> fde9ed84d07b

CREATE TABLE asset_state_store (
    asset_id INTEGER NOT NULL,
    key VARCHAR(512) NOT NULL,
    value TEXT NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    last_updated_by_kind VARCHAR(16),
    last_updated_by_dag_id VARCHAR(250),
    last_updated_by_run_id VARCHAR(250),
    last_updated_by_task_id VARCHAR(250),
    last_updated_by_map_index INTEGER,
    CONSTRAINT asset_state_store_pkey PRIMARY KEY (asset_id, key),
    CONSTRAINT asset_state_store_asset_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE
);

CREATE TABLE task_state_store (
    id SERIAL NOT NULL,
    dag_run_id INTEGER NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    map_index INTEGER DEFAULT '-1' NOT NULL,
    key VARCHAR(512) NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    value TEXT NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE,
    CONSTRAINT task_state_store_pkey PRIMARY KEY (id),
    CONSTRAINT task_state_store_dag_run_fkey FOREIGN KEY(dag_run_id) REFERENCES dag_run (id) ON DELETE CASCADE,
    CONSTRAINT task_state_store_uq UNIQUE (dag_run_id, task_id, map_index, key)
);

CREATE INDEX idx_task_state_store_lookup ON task_state_store (dag_id, run_id, task_id, map_index);

CREATE INDEX idx_task_state_store_expires_at ON task_state_store (expires_at);

-- Running upgrade fde9ed84d07b -> b8f3e4a1d2c9

ALTER TABLE task_instance ADD COLUMN retry_delay_override FLOAT;

ALTER TABLE task_instance ADD COLUMN retry_reason VARCHAR(500);

ALTER TABLE task_instance_history ADD COLUMN retry_delay_override FLOAT;

ALTER TABLE task_instance_history ADD COLUMN retry_reason VARCHAR(500);

-- Running upgrade b8f3e4a1d2c9 -> a7f3b2c1d4e5

ALTER TABLE dag_schedule_asset_reference ADD COLUMN allow_producer_teams JSON;

ALTER TABLE dag_schedule_asset_reference ADD COLUMN allow_global_producers BOOLEAN DEFAULT true NOT NULL;

-- Running upgrade a7f3b2c1d4e5 -> a1b2c3d4e5f6

ALTER TABLE dag_version ADD COLUMN version_data JSON;

-- Running upgrade a1b2c3d4e5f6 -> acc215baed80

ALTER TABLE trigger ADD COLUMN team_name VARCHAR(50);

CREATE INDEX idx_trigger_team_name ON trigger (team_name);

ALTER TABLE trigger ADD CONSTRAINT trigger_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE SET NULL;

-- Running upgrade acc215baed80 -> 8812eb67b63c

            Manual conversion required:

            PostgreSQL:

            Step 1: Convert column type.
            ALTER TABLE deadline_alert
            ALTER COLUMN interval TYPE JSONB
            USING to_json(interval);

            Step 2: Convert values.
            UPDATE deadline_alert
            SET interval = json_build_object(
                '__classname__', 'datetime.timedelta',
                '__version__', 2,
                '__data__', (interval::text)::float
            )
            WHERE jsonb_typeof(interval::jsonb) = 'number';

            MySQL:

            Step 1: Convert column type. Keep NOT NULL — MODIFY COLUMN redefines the whole
            column, so omitting it would drop the constraint.
            ALTER TABLE deadline_alert MODIFY COLUMN `interval` JSON NOT NULL;

            Step 2: Convert values
            UPDATE deadline_alert
            SET `interval` = JSON_OBJECT(
                '__classname__', 'datetime.timedelta',
                '__version__', 2,
                '__data__', `interval`
            );

            SQLite:

            UPDATE deadline_alert
            SET interval =
                '{"__classname__":"datetime.timedelta","__version__":2,"__data__":'
                || CAST(interval AS TEXT) || '}';

-- Running upgrade 8812eb67b63c -> a7e6d4c3b2f1

CREATE TABLE connection_test_request (
    id UUID NOT NULL,
    token VARCHAR(64) NOT NULL,
    connection_id VARCHAR(250) NOT NULL,
    state VARCHAR(20) NOT NULL,
    result_message VARCHAR(2000),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    executor VARCHAR(256),
    queue VARCHAR(256),
    conn_type VARCHAR(500) NOT NULL,
    host VARCHAR(500),
    login TEXT,
    password TEXT,
    schema VARCHAR(500),
    port INTEGER,
    extra TEXT,
    is_encrypted BOOLEAN DEFAULT '0' NOT NULL,
    is_extra_encrypted BOOLEAN DEFAULT '0' NOT NULL,
    commit_on_success BOOLEAN DEFAULT '0' NOT NULL,
    active_connection_id VARCHAR(250),
    team_name VARCHAR(50),
    CONSTRAINT connection_test_request_pkey PRIMARY KEY (id),
    CONSTRAINT connection_test_request_token_uq UNIQUE (token),
    CONSTRAINT uq_connection_test_request_active_conn UNIQUE (active_connection_id)
);

CREATE INDEX idx_connection_test_request_state_created_at ON connection_test_request (state, created_at);

-- Running upgrade a7e6d4c3b2f1 -> c9d4e5f6a7b8

ALTER TABLE task_outlet_asset_reference ADD COLUMN allow_consumer_teams JSON;

ALTER TABLE task_outlet_asset_reference ADD COLUMN allow_global_consumers BOOLEAN DEFAULT true NOT NULL;

-- Running upgrade c9d4e5f6a7b8 -> c20871fbf23a

ALTER TABLE dag ADD COLUMN partition_mapper_info JSON;

UPDATE dag SET partition_mapper_info = '[]' WHERE partition_mapper_info IS NULL;

ALTER TABLE dag ALTER COLUMN partition_mapper_info SET NOT NULL;

-- Running upgrade c20871fbf23a -> dd5f3a8e2b91

ALTER TABLE asset_partition_dag_run ADD COLUMN rollup_fingerprint JSON;

CREATE INDEX idx_pakl_apdr_id ON partitioned_asset_key_log (asset_partition_dag_run_id);

-- Running upgrade dd5f3a8e2b91 -> 9ff64e1c35d3

CREATE INDEX idx_dag_run_created_dag_version_id ON dag_run (created_dag_version_id);

CREATE INDEX ti_dag_version_id ON task_instance (dag_version_id);

-- Running upgrade 9ff64e1c35d3 -> d2f4e1b3c5a7

ALTER TABLE asset_partition_dag_run ADD COLUMN partition_date TIMESTAMP WITH TIME ZONE;

-- Running upgrade d2f4e1b3c5a7 -> 5a5d3253e946

CREATE INDEX IF NOT EXISTS idx_asset_event_extra_gin ON asset_event USING GIN ((extra::jsonb) jsonb_ops);

-- Running upgrade 5a5d3253e946 -> 436dc127462c

ALTER TABLE dag_run DROP COLUMN span_status;

ALTER TABLE task_instance DROP COLUMN span_status;

ALTER TABLE task_instance_history DROP COLUMN span_status;

-- Running upgrade 436dc127462c -> c4e7a1f9b2d0

CREATE INDEX idx_asset_uri ON asset (uri);

-- Running upgrade c4e7a1f9b2d0 -> 7a98f1b7dbd3

CREATE INDEX idx_asset_event_asset_id_partition_key ON asset_event (asset_id, partition_key);

-- Running upgrade 7a98f1b7dbd3 -> b2f1a9c7d4e0

ALTER TABLE asset_dag_run_queue ADD COLUMN asset_event_id INTEGER;

------------
--  WARNING: asset_dag_run_queue cannot be rebuilt in offline mode;
--  any pending (unprocessed) queued asset events will be dropped.
------------

DELETE FROM asset_dag_run_queue;

ALTER TABLE asset_dag_run_queue ALTER COLUMN asset_event_id SET NOT NULL;

ALTER TABLE asset_dag_run_queue DROP CONSTRAINT adrq_asset_fkey;

ALTER TABLE asset_dag_run_queue DROP CONSTRAINT assetdagrunqueue_pkey;

ALTER TABLE asset_dag_run_queue ADD CONSTRAINT assetdagrunqueue_pkey PRIMARY KEY (target_dag_id, asset_event_id);

CREATE INDEX idx_adrq_asset_id ON asset_dag_run_queue (asset_id);

ALTER TABLE asset_dag_run_queue ADD CONSTRAINT adrq_asset_fkey FOREIGN KEY(asset_id) REFERENCES asset (id) ON DELETE CASCADE;

ALTER TABLE asset_dag_run_queue ADD CONSTRAINT adrq_asset_event_fkey FOREIGN KEY(asset_event_id) REFERENCES asset_event (id) ON DELETE CASCADE;

DROP INDEX idx_asset_dag_run_queue_target_dag_id;

-- Running upgrade b2f1a9c7d4e0 -> 3c525f44bea8

CREATE INDEX idx_dag_code_dag_id_last_updated ON dag_code (dag_id, last_updated);

CREATE INDEX idx_serialized_dag_dag_id_created_at ON serialized_dag (dag_id, created_at);

-- Running upgrade 3c525f44bea8 -> 76c46545c91e

CREATE INDEX idx_trigger_triggerer_queue_id ON trigger (triggerer_id, queue, id);

-- Running upgrade 76c46545c91e -> c7f0a5d2e9b4

INSERT INTO team (name) SELECT lower(team.name) AS lower_1
FROM team
WHERE team.name != lower(team.name);

UPDATE dag_bundle_team SET team_name=lower(dag_bundle_team.team_name) WHERE dag_bundle_team.team_name IS NOT NULL;

UPDATE connection SET team_name=lower(connection.team_name) WHERE connection.team_name IS NOT NULL;

UPDATE variable SET team_name=lower(variable.team_name) WHERE variable.team_name IS NOT NULL;

UPDATE slot_pool SET team_name=lower(slot_pool.team_name) WHERE slot_pool.team_name IS NOT NULL;

UPDATE trigger SET team_name=lower(trigger.team_name) WHERE trigger.team_name IS NOT NULL;

DELETE FROM team WHERE team.name != lower(team.name);

UPDATE team SET name=lower(team.name);

-- Running upgrade c7f0a5d2e9b4 -> 8d3f1a6b2c47

ALTER TABLE log ADD COLUMN team_name VARCHAR(50);

CREATE INDEX idx_log_team_name ON log (team_name);

-- Running upgrade 8d3f1a6b2c47 -> f8c2a1d94e03

ALTER TABLE job ADD COLUMN team_name VARCHAR(50);

ALTER TABLE job ADD COLUMN bundle_names JSONB;

ALTER TABLE job ADD CONSTRAINT job_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE SET NULL;

-- Running upgrade f8c2a1d94e03 -> b6a9c2e7d410

ALTER TABLE dag ADD COLUMN is_draining BOOLEAN DEFAULT '0' NOT NULL;

CREATE INDEX idx_dag_is_draining ON dag (is_draining);

ALTER TABLE dag ADD CONSTRAINT ck_dag_dag_pause_state_valid CHECK (NOT (is_paused AND is_draining));

CREATE INDEX idx_backfill_dag_id_completed_at ON backfill (dag_id, completed_at);

-- Running upgrade b6a9c2e7d410 -> 5182d0596ee2

ALTER TABLE revoked_token ALTER COLUMN jti TYPE VARCHAR(255);

-- Running upgrade 5182d0596ee2 -> 3b7a91c5df20

ALTER TABLE xcom ADD COLUMN mapped_length INTEGER;

UPDATE xcom SET mapped_length=(SELECT task_map.length
FROM task_map
WHERE task_map.dag_id = xcom.dag_id AND task_map.task_id = xcom.task_id AND task_map.run_id = xcom.run_id AND task_map.map_index = xcom.map_index) WHERE xcom.key = 'return_value' AND (EXISTS (SELECT 1 AS anon_1
FROM task_map
WHERE task_map.dag_id = xcom.dag_id AND task_map.task_id = xcom.task_id AND task_map.run_id = xcom.run_id AND task_map.map_index = xcom.map_index));

DROP TABLE task_map;

-- Running upgrade 3b7a91c5df20 -> c9f4b3e7a218

ALTER TABLE job DROP CONSTRAINT job_team_name_fkey;

ALTER TABLE job DROP COLUMN team_name;

CREATE TABLE job_team (
    job_id INTEGER NOT NULL,
    team_name VARCHAR(50) NOT NULL,
    CONSTRAINT job_team_pkey PRIMARY KEY (job_id, team_name),
    CONSTRAINT job_team_job_id_fkey FOREIGN KEY(job_id) REFERENCES job (id) ON DELETE CASCADE,
    CONSTRAINT job_team_team_name_fkey FOREIGN KEY(team_name) REFERENCES team (name) ON DELETE CASCADE
);

CREATE INDEX idx_job_team_team_name ON job_team (team_name);

-- Running upgrade c9f4b3e7a218 -> a61f0c9d2b47

CREATE TEMPORARY TABLE _airflow_retired_retry_ids (
    id UUID NOT NULL,
    CONSTRAINT _airflow_retired_retry_ids_pkey PRIMARY KEY (id)
)
 ON COMMIT DROP;

WITH archived AS
(INSERT INTO task_instance_history (task_instance_id, task_id, dag_id, run_id, map_index, try_number, start_date, end_date, duration, state, max_tries, hostname, unixname, pool, pool_slots, queue, priority_weight, operator, custom_operator_name, queued_dttm, scheduled_dttm, queued_by_job_id, pid, executor, executor_config, updated_at, rendered_map_index, context_carrier, external_executor_id, trigger_id, trigger_timeout, next_method, next_kwargs, task_display_name, dag_version_id, retry_delay_override, retry_reason) SELECT task_instance.id AS id, task_instance.task_id AS task_id, task_instance.dag_id AS dag_id, task_instance.run_id AS run_id, task_instance.map_index AS map_index, task_instance.try_number AS try_number, task_instance.start_date AS start_date, task_instance.end_date AS end_date, task_instance.duration AS duration, 'failed' AS anon_1, task_instance.max_tries AS max_tries, task_instance.hostname AS hostname, task_instance.unixname AS unixname, task_instance.pool AS pool, task_instance.pool_slots AS pool_slots, task_instance.queue AS queue, task_instance.priority_weight AS priority_weight, task_instance.operator AS operator, task_instance.custom_operator_name AS custom_operator_name, task_instance.queued_dttm AS queued_dttm, task_instance.scheduled_dttm AS scheduled_dttm, task_instance.queued_by_job_id AS queued_by_job_id, task_instance.pid AS pid, task_instance.executor AS executor, task_instance.executor_config AS executor_config, task_instance.updated_at AS updated_at, task_instance.rendered_map_index AS rendered_map_index, task_instance.context_carrier AS context_carrier, task_instance.external_executor_id AS external_executor_id, task_instance.trigger_id AS trigger_id, task_instance.trigger_timeout AS trigger_timeout, task_instance.next_method AS next_method, task_instance.next_kwargs AS next_kwargs, task_instance.task_display_name AS task_display_name, task_instance.dag_version_id AS dag_version_id, task_instance.retry_delay_override AS retry_delay_override, task_instance.retry_reason AS retry_reason
FROM task_instance LEFT OUTER JOIN task_instance_history ON task_instance.dag_id = task_instance_history.dag_id AND task_instance.task_id = task_instance_history.task_id AND task_instance.run_id = task_instance_history.run_id AND task_instance.map_index = task_instance_history.map_index AND task_instance.try_number = task_instance_history.try_number
WHERE task_instance.state = 'up_for_retry' AND task_instance_history.task_instance_id IS NULL RETURNING task_instance_history.task_instance_id)
 INSERT INTO _airflow_retired_retry_ids (id) SELECT archived.task_instance_id
FROM archived;

ANALYZE _airflow_retired_retry_ids;

INSERT INTO hitl_detail_history (ti_history_id, options, subject, body, defaults, multiple, params, assignees, created_at, responded_at, responded_by, chosen_options, params_input) SELECT hitl_detail.ti_id, hitl_detail.options, hitl_detail.subject, hitl_detail.body, hitl_detail.defaults, hitl_detail.multiple, hitl_detail.params, hitl_detail.assignees, hitl_detail.created_at, hitl_detail.responded_at, hitl_detail.responded_by, hitl_detail.chosen_options, hitl_detail.params_input
FROM hitl_detail
WHERE hitl_detail.ti_id IN (SELECT _airflow_retired_retry_ids.id
FROM _airflow_retired_retry_ids);

DELETE FROM task_reschedule WHERE task_reschedule.ti_id IN (SELECT _airflow_retired_retry_ids.id
FROM _airflow_retired_retry_ids);

UPDATE task_instance SET id=CASE WHEN (EXISTS (SELECT 1
FROM _airflow_retired_retry_ids
WHERE _airflow_retired_retry_ids.id = task_instance.id)) THEN (lpad(to_hex((extract(epoch from clock_timestamp()) * 1000)::bigint), 12, '0') || '7' || replace(substr(gen_random_uuid()::text, 16), '-', ''))::uuid ELSE task_instance.id END, try_number=(task_instance.try_number + 1) WHERE task_instance.state = 'up_for_retry' OR task_instance.state IS NULL AND task_instance.try_number > 0;

DROP TABLE _airflow_retired_retry_ids;

-- Running upgrade a61f0c9d2b47 -> ca8499dc1004

ALTER TABLE import_error ADD COLUMN source_reference VARCHAR(2000);

-- Running upgrade ca8499dc1004 -> e5a91c7f42b3

ALTER TABLE dag_code ADD COLUMN language VARCHAR(64) DEFAULT 'python' NOT NULL;

-- Running upgrade e5a91c7f42b3 -> 90e4d18ccadf

ALTER TABLE dag ADD COLUMN timetable_asset_gated BOOLEAN DEFAULT '0' NOT NULL;

-- Running upgrade 90e4d18ccadf -> e7c2a91bd540

CREATE TABLE legacy_task_data_owner (
    dag_id VARCHAR(250) NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    map_index INTEGER NOT NULL,
    task_instance_id UUID NOT NULL,
    CONSTRAINT legacy_task_data_owner_pkey PRIMARY KEY (dag_id, task_id, run_id, map_index),
    CONSTRAINT legacy_task_data_owner_ti_fkey FOREIGN KEY(task_instance_id) REFERENCES task_instance (id) ON DELETE CASCADE
);

CREATE INDEX idx_legacy_task_data_owner_ti ON legacy_task_data_owner (task_instance_id);

ALTER TABLE log ADD COLUMN task_instance_id UUID;

INSERT INTO legacy_task_data_owner (dag_id, task_id, run_id, map_index, task_instance_id) SELECT task_instance.dag_id, task_instance.task_id, task_instance.run_id, task_instance.map_index, task_instance.id
FROM task_instance;

ALTER TABLE xcom RENAME TO xcom_v1;

ALTER TABLE xcom_v1 DROP CONSTRAINT xcom_task_instance_fkey;

ALTER TABLE xcom_v1 ADD CONSTRAINT xcom_task_instance_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES legacy_task_data_owner (dag_id, task_id, run_id, map_index) ON DELETE CASCADE NOT VALID;

ALTER TABLE rendered_task_instance_fields RENAME TO rtif_v1;

ALTER TABLE rtif_v1 DROP CONSTRAINT rtif_ti_fkey;

ALTER TABLE rtif_v1 ADD CONSTRAINT rtif_ti_fkey FOREIGN KEY(dag_id, task_id, run_id, map_index) REFERENCES legacy_task_data_owner (dag_id, task_id, run_id, map_index) ON DELETE CASCADE NOT VALID;

UPDATE task_instance SET try_number=((SELECT max(task_instance_history.try_number) AS max_1
FROM task_instance_history
WHERE task_instance.dag_id = task_instance_history.dag_id AND task_instance.task_id = task_instance_history.task_id AND task_instance.run_id = task_instance_history.run_id AND task_instance.map_index = task_instance_history.map_index) + 1) WHERE task_instance.state IN ('success', 'failed', 'skipped', 'upstream_failed', 'removed', 'restarting') AND (EXISTS (SELECT *
FROM task_instance_history
WHERE task_instance.dag_id = task_instance_history.dag_id AND task_instance.task_id = task_instance_history.task_id AND task_instance.run_id = task_instance_history.run_id AND task_instance.map_index = task_instance_history.map_index AND task_instance_history.try_number = task_instance.try_number));

ALTER TABLE task_instance_history DROP CONSTRAINT task_instance_history_ti_fkey;

ALTER TABLE task_instance ADD COLUMN working_set BOOLEAN DEFAULT true;

ALTER TABLE task_instance ADD COLUMN archived_reason VARCHAR(50);

ALTER TABLE task_instance ADD COLUMN retry_at TIMESTAMP WITH TIME ZONE;

ALTER TABLE task_instance DROP CONSTRAINT task_instance_composite_key;

ALTER TABLE task_instance ADD CONSTRAINT task_instance_current_key UNIQUE (dag_id, task_id, run_id, map_index, working_set);

ALTER TABLE task_instance ADD CONSTRAINT task_instance_try_key UNIQUE (dag_id, task_id, run_id, map_index, try_number);

INSERT INTO task_instance (id, task_id, dag_id, run_id, map_index, try_number, start_date, end_date, duration, state, max_tries, hostname, unixname, pool, pool_slots, queue, priority_weight, operator, custom_operator_name, queued_dttm, scheduled_dttm, queued_by_job_id, pid, executor, executor_config, updated_at, rendered_map_index, context_carrier, external_executor_id, trigger_timeout, next_method, next_kwargs, task_display_name, retry_delay_override, retry_reason, working_set, archived_reason, dag_version_id) SELECT task_instance_history.task_instance_id, task_instance_history.task_id, task_instance_history.dag_id, task_instance_history.run_id, task_instance_history.map_index, task_instance_history.try_number, task_instance_history.start_date, task_instance_history.end_date, task_instance_history.duration, task_instance_history.state, coalesce(task_instance_history.max_tries, CASE WHEN (task_instance_history.try_number > 0) THEN task_instance_history.try_number - 1 ELSE 0 END) AS coalesce_1, task_instance_history.hostname, task_instance_history.unixname, task_instance_history.pool, task_instance_history.pool_slots, task_instance_history.queue, task_instance_history.priority_weight, task_instance_history.operator, task_instance_history.custom_operator_name, task_instance_history.queued_dttm, task_instance_history.scheduled_dttm, task_instance_history.queued_by_job_id, task_instance_history.pid, task_instance_history.executor, task_instance_history.executor_config, task_instance_history.updated_at, task_instance_history.rendered_map_index, task_instance_history.context_carrier, task_instance_history.external_executor_id, task_instance_history.trigger_timeout, task_instance_history.next_method, task_instance_history.next_kwargs, task_instance_history.task_display_name, task_instance_history.retry_delay_override, task_instance_history.retry_reason, NULL AS anon_1, 'legacy' AS anon_2, dag_version.id
FROM task_instance_history LEFT OUTER JOIN dag_version ON task_instance_history.dag_version_id = dag_version.id ON CONFLICT ON CONSTRAINT task_instance_try_key DO NOTHING;

INSERT INTO hitl_detail (ti_id, options, subject, body, defaults, multiple, params, assignees, created_at, responded_at, responded_by, chosen_options, params_input) SELECT hitl_detail_history.ti_history_id, hitl_detail_history.options, hitl_detail_history.subject, hitl_detail_history.body, hitl_detail_history.defaults, hitl_detail_history.multiple, hitl_detail_history.params, hitl_detail_history.assignees, hitl_detail_history.created_at, hitl_detail_history.responded_at, hitl_detail_history.responded_by, hitl_detail_history.chosen_options, hitl_detail_history.params_input
FROM hitl_detail_history JOIN task_instance ON task_instance.id = hitl_detail_history.ti_history_id AND task_instance.working_set IS NULL;

DROP TABLE hitl_detail_history;

DROP TABLE task_instance_history;

CREATE INDEX ti_current_state ON task_instance (working_set, state) WHERE working_set IS true;

CREATE INDEX ti_current_dag_run ON task_instance (working_set, dag_id, run_id, state) WHERE working_set IS true;

CREATE TABLE xcom_v2 (
    id UUID NOT NULL,
    task_instance_id UUID NOT NULL,
    key VARCHAR(512) NOT NULL,
    value JSONB,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    dag_result BOOLEAN,
    mapped_length INTEGER,
    CONSTRAINT xcom_v2_pkey PRIMARY KEY (id),
    CONSTRAINT xcom_v2_ti_key_uq UNIQUE (task_instance_id, key),
    CONSTRAINT xcom_v2_ti_fkey FOREIGN KEY(task_instance_id) REFERENCES task_instance (id) ON DELETE CASCADE,
    CONSTRAINT ck_xcom_v2_xcom_v2_mapped_length_not_negative CHECK (mapped_length >= 0)
);

CREATE TABLE rtif_v2 (
    id UUID NOT NULL,
    task_instance_id UUID NOT NULL,
    rendered_fields JSON NOT NULL,
    k8s_pod_yaml JSON,
    CONSTRAINT rtif_v2_pkey PRIMARY KEY (id),
    CONSTRAINT rtif_v2_ti_uq UNIQUE (task_instance_id),
    CONSTRAINT rtif_v2_ti_fkey FOREIGN KEY(task_instance_id) REFERENCES task_instance (id) ON DELETE CASCADE
);

-- Running upgrade e7c2a91bd540 -> 54a27b6f9d01

SET LOCAL statement_timeout = 0;

SELECT set_config('maintenance_work_mem', '256MB', true) WHERE (SELECT setting::bigint FROM pg_settings WHERE name = 'maintenance_work_mem') < 262144;

CREATE TABLE dynamic_region (
    id UUID NOT NULL,
    dag_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    node_id VARCHAR(250) NOT NULL,
    parent_region_id UUID,
    parent_region_index INTEGER,
    forked_from_region_id UUID,
    family_root_id UUID NOT NULL,
    path BYTEA NOT NULL,
    resumes_from_index INTEGER DEFAULT '0' NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT dynamic_region_pkey PRIMARY KEY (id),
    CONSTRAINT dynamic_region_dag_run_fkey FOREIGN KEY(dag_id, run_id) REFERENCES dag_run (dag_id, run_id) ON DELETE CASCADE,
    CONSTRAINT dynamic_region_parent_region_id_fkey FOREIGN KEY(parent_region_id) REFERENCES dynamic_region (id) ON DELETE CASCADE,
    CONSTRAINT dynamic_region_forked_from_region_id_uq UNIQUE (forked_from_region_id),
    CONSTRAINT ck_dynamic_region_parent_coordinates_paired CHECK ((parent_region_id IS NULL AND parent_region_index IS NULL) OR (parent_region_id IS NOT NULL AND parent_region_index IS NOT NULL)),
    CONSTRAINT ck_dynamic_region_resumes_from_index_nonnegative CHECK (resumes_from_index >= 0)
);

CREATE INDEX idx_dynamic_region_slot ON dynamic_region (dag_id, run_id, node_id, parent_region_id, parent_region_index);

CREATE INDEX idx_dynamic_region_parent_region_id ON dynamic_region (parent_region_id);

CREATE INDEX idx_dynamic_region_family_root_id ON dynamic_region (family_root_id);

CREATE INDEX idx_dynamic_region_path ON dynamic_region (path);

ALTER TABLE task_instance ADD COLUMN region_id UUID DEFAULT '00000000000000000000000000000000' NOT NULL;

ALTER TABLE task_state_store ADD COLUMN region_id UUID DEFAULT '00000000000000000000000000000000' NOT NULL;

ALTER TABLE task_instance
DROP CONSTRAINT task_instance_current_key,
ADD CONSTRAINT task_instance_current_key UNIQUE (dag_id, task_id, run_id, region_id, map_index, working_set);

ALTER TABLE task_instance
DROP CONSTRAINT task_instance_try_key,
ADD CONSTRAINT task_instance_try_key UNIQUE (dag_id, task_id, run_id, region_id, map_index, try_number);

ALTER TABLE task_state_store
DROP CONSTRAINT task_state_store_uq,
ADD CONSTRAINT task_state_store_uq UNIQUE (dag_run_id, task_id, region_id, map_index, key);

-- Running upgrade 54a27b6f9d01 -> 7f8c9a2d410e

ALTER TABLE task_instance RENAME map_index TO region_index;

ALTER TABLE task_state_store RENAME map_index TO region_index;

ALTER TABLE dynamic_region ADD COLUMN slot_key BYTEA;

ALTER TABLE dynamic_region ADD CONSTRAINT dynamic_region_slot_key_uq UNIQUE (slot_key);

-- Running upgrade 7f8c9a2d410e -> c3e7a9182f64

CREATE INDEX idx_log_task_instance_id ON log (task_instance_id);

ALTER TABLE asset_event ADD COLUMN source_task_instance_id UUID;

CREATE INDEX idx_asset_event_source_ti ON asset_event (source_task_instance_id);

-- Running upgrade c3e7a9182f64 -> a5d7b9c13e40

ALTER TABLE asset_state_store ADD COLUMN last_updated_by_task_instance_id UUID;

ALTER TABLE asset_state_store ADD COLUMN last_updated_by_region_id UUID;

ALTER TABLE asset_state_store ADD COLUMN last_updated_by_region_index INTEGER;

ALTER TABLE asset_state_store ADD COLUMN last_updated_by_try_number INTEGER;

-- Running upgrade a5d7b9c13e40 -> 9cffe90fa0c0

ALTER TABLE connection_test_request ADD COLUMN commit_allows_update BOOLEAN DEFAULT '0' NOT NULL;

-- Running upgrade 9cffe90fa0c0 -> ee86eed19e24

ALTER TABLE asset_partition_dag_run ADD COLUMN pending_partition_key VARCHAR(250);

UPDATE asset_partition_dag_run SET pending_partition_key = partition_key WHERE id IN (SELECT latest_id FROM (SELECT MAX(id) AS latest_id FROM asset_partition_dag_run WHERE created_dag_run_id IS NULL GROUP BY target_dag_id, partition_key) latest_pending);

ALTER TABLE asset_partition_dag_run ADD CONSTRAINT apdr_target_dag_id_pending_partition_key_uq UNIQUE (target_dag_id, pending_partition_key);

-- Running upgrade ee86eed19e24 -> b4f1a7d2c903

ALTER TABLE task_instance ADD COLUMN is_stub BOOLEAN;
