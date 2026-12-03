# The observable contract of `/api/v2` (Airflow 3.4.0)

Reference: `reference/airflow` @ 3.4.0 (`619a787a`). Live server: `http://localhost:8080` (`docker compose -p airflow-original`, FAB auth manager).
Auth for the captures: `POST /auth/token {"username":"airflow","password":"airflow"}` → 201 `{"access_token": "..."}` (JWT HS512, `kid: not-used`, claims `sub/jti/iss/aud/nbf/exp/iat`; `iss=airflow`, `aud=apache-airflow`).
Caveat: the stack mutates itself — example DAGs are loaded with `LOAD_EXAMPLES=true` and the scheduler creates runs. Byte counts below are from the stated capture time.

## 0. How to re-run every capture

```sh
TOK=$(curl -sS -X POST localhost:8080/auth/token -H 'Content-Type: application/json' \
      -d '{"username":"airflow","password":"airflow"}' | python3 -c 'import json,sys;print(json.load(sys.stdin)["access_token"])')
curl -sS -H "Authorization: Bearer $TOK" 'http://localhost:8080/api/v2/dags?limit=2'
curl -sS -i localhost:8080/api/v2/dags                      # 401 body + headers
# exact model serialization used by FastAPI (by_alias=True, exclude_unset=False):
docker compose -p airflow-original exec -T airflow-apiserver python -c \
  'from airflow.api_fastapi.core_api.datamodels.dag_run import DAGRunResponse; print(DAGRunResponse.model_json_schema()["required"])'
docker compose -p airflow-original exec -T airflow-apiserver sh -c \
  'grep -rho "/api/v2/[a-zA-Z0-9_{}./-]*" /home/airflow/.local/lib/python3.13/site-packages/airflow/ui/dist | sort -u'
```
Version pin check: `GET /api/v2/version` → `{"version":"3.4.0","git_version":".release:619a787ac81e8b7c8a9102fc78e3f0b00625d04e"}`.
Spec: `curl -sS localhost:8080/openapi.json` = the recorded 3.4.0 OpenAPI (94 paths / 134 operations, `openapi 3.1.0`, `info.version "2"`, no `servers`).

## 1. Response envelopes

Three shapes, and only three.

**Single object = bare model, no wrapper.** `GET /api/v2/dags/asset1_producer` → `{"dag_id": ...}` (1108 bytes, §4). Same for `/api/v2/version`, `/api/v2/pools/{name}`, a DagRun, a TaskInstance, an XCom.

**List = one named array plus `total_entries`, never `items`/`data`/`results`.** The array key is the plural of the family and differs per endpoint (`dags`, `dag_runs`, `task_instances`, `xcom_entries`, `pools`, `variables`, `connections`, `event_logs`, `import_errors`, `jobs`, `plugins`, `providers`, `assets`, `asset_aliases`, `asset_events`, `queued_events`, `backfills`, `backfill_dag_runs`, `dag_bundles`, `dag_bundle_files`, `dag_tags`, `dag_warnings`, `dag_versions`, `tasks`, `hitl_details`, `task_state_store`, `asset_state_store`, `dag_stats`…).
Declared per family, e.g. `DAGCollectionResponse(dags, total_entries)` at `airflow-core/src/airflow/api_fastapi/core_api/datamodels/dags.py:190-194`; `DAGRunCollectionResponse` at `.../datamodels/dag_run.py:191-224`; `XComCollectionResponse(xcom_entries, total_entries)` at `.../datamodels/xcom.py:85-89`.
The list-shaped models without `total_entries` are the degenerate ones: `TaskDependencyCollectionResponse(dependencies)` (`.../datamodels/task_instances.py:192-196`), `TaskInstancesLogResponse(content, continuation_token)`, `DagVersionDiffResponse(changes, …)`, and `HealthInfoResponse` (a nested object tree, `datamodels/monitor.py`, served with `response_model_exclude_unset=True` so unset branches are omitted rather than null).

**Error = `{"detail": <string | list | dict>}`**, i.e. FastAPI's stock handler. The repo does not override it: `init_error_handlers` only registers SQLAlchemy/DataError/IntegrityError/DeserializationError handlers (`airflow-core/src/airflow/api_fastapi/common/exceptions.py:190-200`). The documented error model is `HTTPExceptionResponse{detail: str | dict}` (`airflow-core/src/airflow/api_fastapi/core_api/openapi/exceptions.py:25-28`).
`detail` can be a **list** (pydantic 422) and a **dict** (DB errors: `{"reason","statement","orig_error","message"}`, `common/exceptions.py:94-102`). Captured, exact bytes:

```
GET /api/v2/dags                      (no auth)  401  {"detail":"Not authenticated"}
GET /api/v2/dags  Authorization: Bearer <expired, valid signature>   401  {"detail":"Token Expired"}
GET /api/v2/dags  Authorization: Bearer garbage                      403  {"detail":"Invalid JWT token"}
GET /api/v2/dags/nope                 (auth)     404  {"detail":"The Dag with ID: `nope` was not found"}
GET /api/v2/dags?order_by=bogus       (auth)     400  {"detail":"Ordering with 'bogus' is disallowed or the attribute does not exist on the model"}
GET /api/v2/dags?paused=notabool      (auth)     422  {"detail":[{"type":"bool_parsing","loc":["query","paused"],"msg":"Input should be a valid boolean, unable to interpret input","input":"notabool"}]}
GET /api/v2/dags/~/dagRuns?state=bogus(auth)     422  {"detail":"Invalid value for state. Valid values are queued, running, success, failed"}
GET /api/v2/config                    (auth)     403  {"detail":"Your Airflow administrator chose not to expose the configuration, most likely for security reasons."}
GET /api/v2/eventLogs/abc             (auth)     400  {"detail":"'event_log_id' must be an integer"}
```

Three 404s do **not** use `detail` — they are hand-written JSONResponses in the core app, all with `{"error": ...}`:
`core_api/app.py:200-210` (`/health`), `:212-219` (`/api/v1/*`), `:221-224` (`/api/{path}` catch-all). Captured: `/api/v2/dags/` → 404 `{"error":"API route not found"}`; `/api/v1/dags` → 404 `{"error":"/api/v1 has been removed in Airflow 3, please use its upgraded version /api/v2 instead."}`; `/health` → 404 ``{"error":"Moved in Airflow 3. Please change config to check `/api/v2/monitor/health`"}``.

Headers on every response: `content-type: application/json`, `content-length`, `date`, `server: uvicorn`. No `WWW-Authenticate` on 401s (verified). Gzip is installed with `minimum_size=1024` (`core_api/app.py:305-319`): `GET /api/v2/dags?limit=3` is 3684 bytes uncompressed and `content-length: 838`, `content-encoding: gzip`, `vary: Accept-Encoding` when gzip is accepted.

## 2. Pagination and filtering

**Offset pagination is the default on every list route**: `limit` (≥0, default `[api] fallback_page_limit` = 50) and `offset` (≥0, default 0). `LimitFilter.depends` clamps: `min(limit, conf.getint("api","maximum_page_limit"))` = 100 (`common/parameters/base.py:47,106-117`; defaults in `airflow-core/src/airflow/config_templates/config.yml:1946-1963`). `QueryLimit`/`QueryOffset` are `base.py:136-137`.
Captured: `limit=500` → 100 items; `limit=2&offset=1` → 2 items; `limit=0` → **0 items** (contradicts the config text "default when zero", because `min(0,100)=0`); `offset=100000` → `{"dags":[],"total_entries":121}` (200, not 404); `limit=-1` → 422 `greater_than_equal`.

**`total_entries` is the exact count of the filtered set, independent of `limit`/`offset`** — computed before applying order/limit (`common/db/common.py:126-150`, `get_query_count` at `:143`). Type is `int` for `DAGCollectionResponse` (`datamodels/dags.py:194`) and `int | None` for cursor-capable collections.

**Cursor pagination exists only on 2 families**: `GET /dags/{dag_id}/dagRuns` and `GET .../taskInstances` (`listMapped` has `limit`/`offset`/`order_by` but **no** `cursor` — `routes/public/task_instances.py:210-262`). Param `cursor` (empty string = first page, `offset` ignored) at `core_api/routes/public/dag_run.py:610-615`; invalid token → 400 `{"detail":"Invalid cursor token"}` (`common/cursors.py:109,152-187`). When `cursor` is present the envelope carries `total_entries_limit` (50000, `EXACT_COUNT_LIMIT` at `common/db/common.py:44`) and `next_cursor`/`previous_cursor` (`datamodels/dag_run.py:204-224`). Captured: `?cursor=` → `total_entries:2, total_entries_limit:50000, next_cursor:null`; offset mode → `total_entries_limit:null`.

**`order_by` is a repeatable query parameter**, not comma-separated: `?order_by=dag_id&order_by=-dag_display_name` works; `?order_by=dag_id,-dag_id` is treated as one bogus attribute and 400s with the whole string. Prefix `-` = descending (`common/parameters/sort.py:76,110,122-131`). Max 10 entries (`sort.py:41,68-72`; 11 → `400 Ordering with more than 10 parameters is not allowed. Provided: [...]`). Unknown attribute → 400 (`sort.py:101-106`). If the primary key is not among the resolved columns it is appended with the same direction as the first term (`sort.py:112-117`) — this is what makes cursor pagination stable, and it means the server can emit an `ORDER BY` you did not ask for.
Allowed fields (declaration sites):
- `/dags`: `dag_id, dag_display_name, next_dagrun` + aliases `last_run_state, last_run_start_date`; default = PK `dag_id` (`routes/public/dags.py:134-141`).
- `/dags/{id}/dagRuns`: `id, state, dag_id, run_id, logical_date, partition_date, run_after, start_date, end_date, updated_at, conf, duration` + alias `dag_run_id`; **default `id`**, not the PK (`routes/public/dag_run.py:546-568`).
- `.../taskInstances`: `id, state, duration, start_date, end_date, map_index, try_number, logical_date, run_after, data_interval_start, data_interval_end, …` (`routes/public/task_instances.py:248-262`; batch variant at `:919-922`).
- `.../xcomEntries`: `key, dag_id, run_id, task_id, map_index, region_id, region_index, timestamp`; default is a **6-column tuple** `(dag_id, task_id, run_id, region_id, region_index, key)` (`routes/public/xcom.py:210-219`).
- others: pools `id, pool` (`pools.py:105`), variables `key, id, _val, description, is_encrypted, team_name` (`variables.py:106-109`), connections `conn_id, conn_type, description, host, port, id, team_name` (`connections.py:232-235`), dagBundles `name, version, last_refreshed, active` (`dag_bundles.py:204`), backfills `id` (`backfills.py:102`), eventLogs `id, dttm, dag_id, …` (`event_logs.py:118-128`), importErrors `id, timestamp, filename, source_reference, bundle_name, stacktrace` (`import_error.py:146-155`), dagVersions `id, version_number, bundle_name, bundle_version` (`dag_versions.py:198`), assets `id, name, uri, created_at, updated_at` (`assets.py:161`), dagWarnings `dag_id, warning_type, message, timestamp` (`dag_warning.py:62`), jobs `id, dag_id, state, job_type, start_date, end_date, latest_heartbeat, executor_class, hostname, unixname` (`job.py:70`).

**Date/time filters are `<name>_gte|_gt|_lte|_lt`** (4 separate params, not ranges syntax): `range.py:183-209` with aliases built at `:191-194`. Families: `run_after_*`, `logical_date_*`, `start_date_*`, `end_date_*`, `updated_at_*`, `duration_*` (dagRuns `dag_run.py:521-533`; TIs `task_instances.py:566-575`; dags `dag_run_start_date_*`/`dag_run_end_date_*` `dags.py:115-120`). These are plain `datetime` query params, so a bad value is a pydantic **422** (captured), not the 400 produced by `_safe_parse_datetime_optional` (`range.py:64-79`, used only by `DateTimeQuery`, `:257-259`).

**Family-specific filters** (name → source):
- `tags` + `tags_match_mode=any|all` (`parameters/dag.py:99-126`); repeated param; also on dagRuns/TIs via `tags_filter_factory` (`dag.py:286-299`).
- `dag_id_pattern`, `dag_id_prefix_pattern` (`dag.py:360-366`), `dag_display_name_*`, `timetable_type_prefix_pattern`, `bundle_name`, `bundle_version` (`dag.py:382-390`), `exclude_stale` (default true, `dag.py:86-96`), `paused`, `has_import_errors`, `last_dag_run_state`, `dag_run_state` (multi, `none` means NULL, `parameters/dag_run.py:107-130`), `owners`, `teams`, `relative_fileloc_prefix`, `is_favorite`, `is_scheduled`, `scheduling_state`.
- dagRuns: `run_id_pattern`/`_prefix_pattern`, `state` (multi + `none`), `run_type`, `dag_version`, `bundle_version`, `conf_contains`, `partition_key_pattern` (`|` literal here), `partition_date_gte|lte`, `triggering_user_name_*`.
- TIs: `task_id`, `state`, `pool`, `queue`, `executor`, `try_number`, `operator`, `operator_name_pattern`, `map_index`, `task_group_id`, `region_id`, `region_index`, `loop_id`, `iteration`, `version_number`, `rendered_map_index_*`.
- XCom: `xcom_key`, `xcom_key_pattern`, `map_index`, `region_id`, `region_index`, `exclude_internal_keys`, `deserialize`, `stringify` (`routes/public/xcom.py:186-229`).
`*_pattern` = case-insensitive `ILIKE '%v%'`, `|` = OR, `~` = match-all; `*_prefix_pattern` = case-sensitive index-friendly prefix with trailing punctuation stripped (`parameters/search.py:43-108,160-196`). `filter_param_factory` also exposes `eq/ne/lt/le/gt/ge/in/not_in/any_eq/all_eq/is_none/contains` (`parameters/filter.py:95-110,181-210`). Unknown query params are silently ignored (`?fields=0` had no effect, 200).

## 3. Auth per route

Structure: `public_router = AirflowRouter(prefix="/api/v2")` (`core_api/routes/public/__init__.py:57`). Everything is mounted on `authenticated_router`, which has a **router-level `dependencies=[Depends(get_user)]`** and documents 401/403 globally (`:63-66`); only `monitor_router`, `version_router`, `auth_router` are outside it (`:104-106`).

Public (3 of 134 ops; verified against the recorded 3.4.0 OpenAPI, `security` absent):
- `GET /api/v2/version` → 200 `{"version":"3.4.0","git_version":".release:619a787a..."}`
- `GET /api/v2/monitor/health` → 200 (no auth; `routes/public/monitor.py:27-30`, `response_model_exclude_unset=True`)
- `GET /api/v2/auth/login` → 307 `location: /auth/login/` (`routes/public/auth.py:44-60`); `GET /api/v2/auth/logout` → 307 `location: /auth/logout` and `set-cookie: _token=""; … Max-Age=0; Path=/; HttpOnly; SameSite=lax` (verified — the core route delegates to `auth_manager.get_url_login()`; the FAB-specific handlers live at `/auth/login`, `/auth/logout`, `/auth/token`, `/auth/token/cli`, `/auth/fab/v1/users`, `/auth/fab/v1/roles`, mounted by `airflow-core/src/airflow/api_fastapi/app.py:55,212-213`, `providers/fab/.../routes/router.py:23-27`).
  Nuance: OpenAPI lists 3 operations without a `security` block, but `/auth/logout` also works unauthenticated (captured 307); it declares the schemes only to render `/docs`. It is *not* read-only: it revokes every presented token (`auth.py:77-80`, `collect_request_tokens` at `security.py:173-195`) into the `revoked_token` table (`auth/tokens.py:355-376`), so a port needs that table if it wants logout parity.
The JWT refresh middleware hard-codes the same anonymous set: `UNAUTHENTICATED_PATHS = frozenset(["/api/v2/monitor/health", "/api/v2/version"])` (`auth/middlewares/refresh_token.py:42`). Outside `/api/v2` and also unauthenticated: `/openapi.json` (200), `/docs` (only if `[api] enable_swagger_ui`), `/static/*`, `/ui/*`, and the `/auth/*` sub-app; `/execution/*` has its own JWT scheme (task identity, not user identity).

Authenticated = JWT in `Authorization: Bearer …` **or** cookie `_token` (`COOKIE_NAME_JWT_TOKEN`, `auth/managers/base_auth_manager.py:117`; resolution order at `core_api/security.py:148-170`, bearer wins over cookie). `/api/v2` never consults a Flask `session` cookie — the only two sources are the bearer header and `_token` (verified by reading `get_user`, `security.py:148-170`). Token errors: no credential → 401 `Not authenticated`; expired → 401 `Token Expired`; anything else → 403 `Invalid JWT token`; revoked `jti` → 403 (`security.py:124-133`, `base_auth_manager.py:158-174`). Login: `POST /auth/token` and `POST /auth/token/cli` → 201 `{"access_token": ...}` (`providers/fab/.../routes/login.py:70-95`); default TTL 86400 s (`config.yml:2304-2316`), `aud` default `apache-airflow` (`base_auth_manager.py:981-1010`), `alg` HS512 when `jwt_secret` is set (`auth/tokens.py:443-455`).

Authorization (beyond authentication) is a per-route `Depends(requires_access_*)` which raises **403 `{"detail":"Forbidden"}`** (`security.py:1361-1366`). Mapping to FAB resources (`providers/fab/.../auth_manager/fab_auth_manager.py:131-146`): DAG→`DAGs`, RUN→`DAG Runs`, TASK_INSTANCE→`DAG Runs`+`Task Instances`, TASK→`Task Instances`, TASK_LOGS→`Task Logs`, XCOM→`XComs`, VERSION→`DAG Versions`, WARNING→`DAG Warnings`, CODE→`DAG Code`, DEPENDENCIES→`DAG Dependencies`, AUDIT_LOG→`Audit Logs`, HITL_DETAIL→`HITL Detail` (names in `providers/fab/.../www/security/permissions.py:24-71`; per-DAG resources are `"DAG:<dag_id>"`, `permissions.py:100`). Method→action: GET→`can_read`, POST→`can_create`, PUT/PATCH→`can_edit`, DELETE→`can_delete` (`fab_auth_manager.py:786-805,807-830`); a Dag sub-entity GET requires READ on both the Dag and the entity, writes require EDIT on the Dag (`:456-514`). View-level routes use `AccessView` (Jobs, Plugins, Providers, Import Errors, All Import Errors, Audit Logs, …) via `requires_access_view` (`security.py:1273-1284`, `fab_auth_manager.py:559-569`).

Per-family requirement (from the decorators; `core_api/routes/public/*.py`):
| family | permission |
|---|---|
| `/dags*`, `/dagSources`, `/dagStats`, `/dagTags`, `/dagWarnings`, `/dagBundles`, `/dagVersions`, `/tasks*`, `/log`, `/extraLinks`, `/hitlDetails`, `/xcomEntries*`, `/parseDagFile` | `requires_access_dag` (entity RUN for runs/TIs/clear, TASK_INSTANCE for TIs/extraLinks, XCOM for xcom, TASK_LOGS for logs, HITL_DETAIL for HITL) |
| `/eventLogs*` | `requires_access_event_log` → Dag AUDIT_LOG (or `AUDIT_LOGS_ALL` for rows with no dag, `security.py:641-684`) |
| `/assets*` | `requires_access_asset` (+`_asset_alias` on aliases) |
| `/pools*`, `/variables*`, `/connections*` | `requires_access_pool` / `_variable` / `_connection` |
| `/config*` | `requires_access_configuration` (403 observed because `expose_config` is off, `services/public/config.py:84`) |
| `/importErrors*`, `/jobs`, `/plugins*`, `/providers` | `requires_access_view` (IMPORT_ERRORS_ALL, JOBS, PLUGINS, PROVIDERS) |
| `/backfills*` | `requires_access_backfill` → Dag RUN check; unknown id 404 before 403 to avoid cross-Dag probing (`security.py:565-584`) |
| `GET /connections/enqueue-test`, `POST /connections/enqueue-test` | authentication only at the dependency level; the permission check runs in the handler (`routes/public/connections.py:163-197,422-438`) |

Read masking is part of the contract: list endpoints splice the readable set into the SQL (`ReadableDagsFilterDep`, `PermittedDagFilter`, `security.py:384-460`), so unauthorized rows are also missing from `total_entries`, not just from the page.

## 4. Serialization details a serde port must match

`BaseModel` is only `ConfigDict(from_attributes=True, populate_by_name=True)` (`core_api/base.py:30-37`) — no `alias_generator`, no `exclude_none`. FastAPI serializes with `field.serialize(..., by_alias=True)` (default `by_alias=True` in installed `fastapi/routing.py:serialize_response`, fastapi 0.162.0 / pydantic 2.14.2 in the image).

- **Key order = declaration order**, then `@computed_field`s in definition order, inherited ones first. Live `DAGResponse` ends with `owners, is_backfillable, file_token` — the two computed fields are declared at `datamodels/dags.py:142-161`; `DAGDetailsResponse` ends with `…, is_backfillable, file_token, concurrency` (live), `concurrency` being a deprecated computed field of the subclass (`dags.py:288-293`).
- **Aliases change the wire name**: `DAGRunResponse.dag_run_id` is `Field(validation_alias="run_id")` (validation only, so it stays `dag_run_id`), but `TaskInstanceResponse.run_id = Field(alias="dag_run_id")` → wire key **`dag_run_id`**; `queued_dttm → queued_when`, `scheduled_dttm → scheduled_when`, `queued_by_job → triggerer_job` (`datamodels/task_instances.py:63-104`). Confirmed in the live TI payload.
- **Datetimes**: tz-aware UTC is emitted with `Z` and microseconds when non-zero (`2026-11-19T16:56:07.047160Z`); non-UTC keeps the offset (`+02:00`); naive stays naive (`no suffix`) — pydantic dump observed in-container. Airflow stores UTC, so API output is `…Z` in practice.
- **`null` vs omitted**: only `region_id`/`region_index` are omitted when absent (`common/region.py:44-54`, a `model_serializer(mode="wrap")` that pops both keys); every other unset field is `null`. `/monitor/health` also omits unset sub-fields because of `response_model_exclude_unset=True`.
- **Ids**: `dag_id`/`run_id`/`task_id` are strings (run_id embeds the original offset, e.g. `manual__2026-11-19T16:56:06.150213+00:00`, verbatim in the URL path — `+` is not `%2B`); `TaskInstanceResponse.id` and `DagVersion.id` are **UUID strings** (`01a1f4bc-a51b-7810-943a-3098d23de4dd`), asset ids and `event_log_id` are ints, `backfill_id` is int (`security.py:558`). No id is emitted as a number where the model says UUID.
- **Enums are lowercase string values**: `DagRunState{queued,running,success,failed}` (`utils/state.py:97-109`), `TaskInstanceState{…,running,success,failed,up_for_retry,up_for_reschedule,upstream_failed,skipped,deferred,awaiting_input,removed,restarting}` (`utils/state.py:65-91`), `DagRunType{backfill,scheduled,manual,operator_triggered,asset_triggered,asset_materialization}` (`utils/types.py:25-33`), `DagRunTriggeredByType{cli,operator,rest_api,ui,test,timetable,asset,backfill}` (`utils/types.py:55-65`), `DagSchedulingState{active,draining,paused}` (`utils/state.py:115-120`).
- **Ordering-dependent side effects**: `DAGResponse.tags` is sorted by name in a `field_serializer` (`datamodels/dags.py:115-118`) — a serde port that preserves DB order will differ. `XComResponseNative.value` recursively stringifies non-JSON values and coerces dict keys to `str` (`datamodels/xcom.py:49-72`); `XComResponseString.value` is `str(v)` (Python repr for dicts: `"{'followed': ['date_outside_range']}"`, captured with `?stringify=true`). `TaskInstanceResponse.executor_config` is a **string** (`Annotated[str, BeforeValidator(str)]`, `task_instances.py:94`), always `"{}"` when empty.
- Payload-embedded collections keep declaration order: `dag_versions: []` inside a DagRun is a list of full `DagVersionResponse` objects (live payload below), not ids.

### Real payloads (exact bytes, captured 2026-11-19 16:59–17:00 UTC)

`GET /api/v2/dags/asset1_producer` → 200, 1108 bytes:
```json
{"dag_id":"asset1_producer","dag_display_name":"asset1_producer","is_paused":true,"scheduling_state":"paused","is_stale":false,"last_parsed_time":"2026-11-19T16:59:34.363102Z","last_parse_duration":0.2717670790000284,"last_expired":null,"bundle_name":"example_dags","bundle_version":null,"relative_fileloc":"example_asset_decorator.py","fileloc":"/home/airflow/.local/lib/python3.13/site-packages/airflow/example_dags/example_asset_decorator.py","description":null,"timetable_summary":null,"timetable_description":"Never, external triggers only","timetable_partitioned":false,"timetable_periodic":false,"tags":[],"max_active_tasks":16,"max_active_runs":16,"max_consecutive_failed_dag_runs":0,"has_task_concurrency_limits":false,"has_import_errors":false,"next_dagrun_logical_date":null,"next_dagrun_data_interval_start":null,"next_dagrun_data_interval_end":null,"next_dagrun_run_after":null,"allowed_run_types":null,"owners":["airflow"],"is_backfillable":false,"file_token":".eJyrVkoqzUvJSY3PS8xNVbJSSq1IzC0AclMS04uVdJSKUnMSSzLLUuPTMnNSc_KTkVQkFhenlsSnpCbnFyWW5BfpFVQq1QIAc2AdSg.Uj5CbT4IQXio2eRENw1ZXUc-0Yc"}
```
`GET /api/v2/dags/example_branch_datetime_operator/dagRuns/manual__2026-11-19T16:56:06.150213+00:00` → 200:
```json
{"dag_run_id":"manual__2026-11-19T16:56:06.150213+00:00","dag_id":"example_branch_datetime_operator","logical_date":null,"queued_at":"2026-11-19T16:56:06.161016Z","start_date":"2026-11-19T16:56:06.975141Z","end_date":"2026-11-19T16:56:08.311697Z","duration":1.336556,"data_interval_start":null,"data_interval_end":null,"run_after":"2026-11-19T16:56:06.150213Z","last_scheduling_decision":"2026-11-19T16:56:08.310122Z","run_type":"manual","state":"success","triggered_by":"cli","triggering_user_name":"default","conf":{},"note":null,"dag_versions":[{"id":"01a1f4af-f943-7b58-8f3f-1f892248e622","version_number":1,"dag_id":"example_branch_datetime_operator","bundle_name":"apache-airflow-providers-standard-example-dags","bundle_version":null,"created_at":"2026-11-19T16:42:15.747967Z","dag_display_name":"example_branch_datetime_operator","bundle_url":null}],"bundle_version":null,"dag_display_name":"example_branch_datetime_operator","partition_key":null,"partition_date":null,"team_name":null}
```
`GET .../taskInstances?limit=2` → first element (envelope `{"task_instances":[...],"total_entries":N,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}`):
```json
{"id":"01a1f4bc-a51b-7810-943a-3098d23de4dd","task_id":"date_in_range","dag_id":"example_branch_datetime_operator","dag_run_id":"manual__2026-11-19T16:56:06.150213+00:00","map_index":-1,"in_loop":false,"loop_iteration":null,"logical_date":null,"run_after":"2026-11-19T16:56:06.150213Z","start_date":"2026-11-19T16:56:07.053849Z","end_date":"2026-11-19T16:56:07.053849Z","duration":null,"state":"skipped","try_number":0,"max_tries":0,"task_display_name":"date_in_range","dag_display_name":"example_branch_datetime_operator","hostname":"","unixname":"default","pool":"default_pool","pool_slots":1,"queue":"default","priority_weight":1,"operator":"EmptyOperator","operator_name":"EmptyOperator","queued_when":null,"scheduled_when":null,"pid":null,"executor":null,"executor_config":"{}","note":null,"rendered_map_index":null,"rendered_fields":{},"trigger":null,"triggerer_job":null,"dag_version":{"id":"01a1f4af-f943-7b58-8f3f-1f892248e622","version_number":1,"dag_id":"example_branch_datetime_operator","bundle_name":"apache-airflow-providers-standard-example-dags","bundle_version":null,"created_at":"2026-11-19T16:42:15.747967Z","dag_display_name":"example_branch_datetime_operator","bundle_url":null},"team_name":null,"state_reason":null,"retry_at":null}
```
`GET .../taskInstances/datetime_branch/xcomEntries/skipmixin_key` → 200 (no `region_id`/`region_index`):
```json
{"key":"skipmixin_key","timestamp":"2026-11-19T16:56:07.047160Z","logical_date":null,"map_index":-1,"task_id":"datetime_branch","dag_id":"example_branch_datetime_operator","run_id":"manual__2026-11-19T16:56:06.150213+00:00","dag_display_name":"example_branch_datetime_operator","task_display_name":"datetime_branch","run_after":"2026-11-19T16:56:06.150213Z","team_name":null,"value":{"followed":["date_outside_range"]}}
```
(`XComResponseNative` has no `run_id` alias — the key is `run_id`, unlike TI's `dag_run_id`.)

### Request side (what the server accepts)

- Bodies are JSON only; Pydantic models are `StrictBaseModel` (`extra="forbid"`, `core_api/base.py:40-49`) for writes, so an unknown key is a 422 rather than an ignored field. Read models are `BaseModel` (extra ignored).
- Bulk endpoints take one envelope: `{"actions":[{"action":"create|update|delete","entities":[...],"action_on_existence":"fail|skip|overwrite","action_on_non_existence":"fail|skip","update_mask":[...]}]}` and return `{"create"|"update"|"delete": {"success":[keys],"errors":[{...}]}}` with absent actions as `null` (`datamodels/common.py:244-377`). Bulk exists for dags, dagRuns, taskInstances, connections, pools, variables.
- Destructive-looking POSTs default to `dry_run: true` (`BaseDAGRunClear.dry_run`, `datamodels/dag_run.py:119-135`) and return the affected counts; `POST .../clearTaskInstances`, `POST .../dagRuns/{id}/clear`, `POST .../clearDagRuns`, `POST .../clearPartitions` and `PATCH .../taskGroupInstances/{group_id}` follow the same dry-run convention.
- State-store writes take a wrapper body, not a raw scalar: `PUT .../state-store/{key}` with `{"value": <any>}` → **204 No Content** (`routes/public/asset_state_store.py:178-197`, `task_state_store.py:269-289`); `{key:path}` is a path parameter, so keys may contain `/`.
- Auth on writes needs only the permission above; there is no CSRF token and no origin check on `/api/v2` (CORS is opt-in via `[api] access_control_allow_*`, `core_api/app.py:270-300`; a `*` origin is a startup error at `:278-290`).
- `POST /api/v2/dags/{dag_id}/dagRuns` accepts `logical_date`, `data_interval_start/end` (both or neither, `datamodels/dag_run.py:253-259`), `run_after` (defaults to now), `conf` (reserved serde keys rejected, `:248-251`), `note`, `partition_key`, `bundle_version`, `dag_run_id`, `drain_dag`.

## 5. API versioning

The core API uses **plain FastAPI, no Cadwyn, no header negotiation**. `create_app` builds `FastAPI(..., version="2", docs_url="/docs" if enable_swagger_ui, redoc_url=...)` (`airflow-core/src/airflow/api_fastapi/app.py:119-142`, `version="2"` at `:139`). That string only lands in `info.version` of the generated OpenAPI (captured: `openapi: 3.1.0`, `info.version: "2"`, 94 paths, 134 operations, no `servers`) — it drives client/spec generation, not routing. The URL prefix is the version: `public_router = AirflowRouter(prefix="/api/v2")` (`core_api/routes/public/__init__.py:57`), plus hard-coded legacy shims for `/api/v1` (`core_api/app.py:212-219`).
No `Airflow-API-Version` on core routes: grep across the tree finds the header only in the execution API and its tests (`execution_api/app.py:318 api_version_parameter_name="Airflow-API-Version"`; response header assertion at `airflow-core/tests/unit/api_fastapi/execution_api/test_app.py:118`; SDK sends `airflow-api-version` at `task-sdk/src/airflow/sdk/api/client.py:1296`). Sending `Airflow-API-Version: 2025-01-01` to `/api/v2/version` → 200, ignored (verified).
Cadwyn *is* used, but only for `/execution` (`execution_api/app.py:313-324`, `execution_api/versions/__init__.py:20-60`, 10 version bundles `v2025_04_28` … `v2026_10_30`). A Rust port of `/api/v2` needs no version machinery; it needs one more route table if it also serves `/execution`.

## 6. Routes the bundled UI actually calls

**Family inventory first** (from the recorded 3.4.0 OpenAPI: 73 GET, 21 PATCH, 20 POST, 14 DELETE, 6 PUT = 134 ops). Largest surface is `dags`: 68 of 134 operations, because DagRuns, TIs, XCom, logs, HITL, dagVersions, tasks, assets-of-a-dag, clear/trigger all hang under `/dags/{dag_id}`. Then `assets` 14, `connections` 10, `backfills` 8, `pools` 6, `variables` 6, `dagBundles` 3, and 2 each for `config`, `eventLogs`, `importErrors`, `plugins`, `auth`; single-op families: `dagSources`, `dagStats`, `dagWarnings`, `jobs`, `providers`, `parseDagFile`, `dagTags`, `monitor`, `version`. There is no `/api/v2/health`, no `/api/v2/dagRuns` (only the nested form), no `/api/v2/taskInstances`.

`docker compose -p airflow-original exec -T airflow-apiserver sh -c 'grep -rho "/api/v2/[a-zA-Z0-9_{}./-]*" /home/airflow/.local/lib/python3.13/site-packages/airflow/ui/dist | sort -u | wc -l'` → **91** distinct literals. They are exactly the OpenAPI families, in UI-shaped form (note the UI uses the nested TI/XCom paths, not the flat ones, and never `/api/v2/version` or the batch `POST .../list` endpoints in the static strings):
`/assets`, `/assets/aliases`, `/assets/aliases/{asset_alias_id}`, `/assets/events`, `/assets/{asset_id}`, `/assets/{asset_id}/materialize`, `/assets/{asset_id}/queuedEvents`, `/assets/{asset_id}/state-store[/{key}]`, `/backfills[/dry_run|/{backfill_id}|/{backfill_id}/cancel|/pause|/unpause|/dag_runs]`, `/config[/section/{section}/option/{option}]`, `/connections[/defaults|/enqueue-test|/test|/{connection_id}]`, `/dagBundles[/{bundle_name}[/files]]`, `/dagSources/{dag_id}`, `/dagTags`, `/dagWarnings`, `/dags[/bulk|/{dag_id}|…]`, `/dags/{dag_id}/assets/queuedEvents`, `/clearDagRuns`, `/clearPartitions`, `/clearTaskInstances`, `/dagRuns[/list|/{dag_run_id}[/clear]]`, `/dagRuns/{dag_run_id}/hitlDetails`, `/taskGroupInstances/{group_id}[/dry_run]`, `/taskInstances[/list|/{task_id}[/dependencies|/externalLogUrl/{try_number}|/links|/listMapped|/logs/{try_number}|/state-store|/tries|/xcomEntries]]`, `/upstreamAssetEvents`, `/wait`, `/dagVersions[/diff|/{version_number}]`, `/details`, `/favorite`, `/tasks[/{task_id}]`, `/unfavorite`, `/eventLogs[/{event_log_id}]`, `/importErrors[/{import_error_id}]`, `/jobs`, `/monitor/health`, `/parseDagFile/{file_token}`, `/plugins[/importErrors]`, `/pools[/{pool_name}]`, `/providers`, `/variables[/{variable_key}]`, `/version`.
Priority for a port: `/dags`, `/dags/{id}/dagRuns`, `.../taskInstances`, `.../xcomEntries`, `/dagVersions`, `/dagBundles`, `/eventLogs`, `/config`, `/monitor/health`, `/version`. Everything else the UI reads at feature level (assets, backfills, pools, variables, connections, HITL) but a broken shape there is still a blank page.

## 7. Status codes and edge cases (all captured live)

| case | result |
|---|---|
| missing dag | 404 ``{"detail":"The Dag with ID: `nope` was not found"}`` |
| missing dag run | 404 ``{"detail":"The DagRun with dag_id: `X` and run_id: `nope` was not found"}`` |
| missing xcom key | 404 ``{"detail":"XCom entry with key: `nope` not found"}`` |
| existing dag, no runs | 200 `{"dag_runs":[],"total_entries":0,"total_entries_limit":null,"next_cursor":null,"previous_cursor":null}` (empty ≠ 404) |
| `/dags/~/dagRuns` (wildcard) | 200, works without a real dag |
| pagination past the end | 200 `{"dags":[],"total_entries":121}` |
| invalid `order_by` | 400 `{"detail":"Ordering with 'X' is disallowed or the attribute does not exist on the model"}` |
| >10 `order_by` | 400 `{"detail":"Ordering with more than 10 parameters is not allowed. Provided: [...]"}` |
| invalid `cursor` | 400 `{"detail":"Invalid cursor token"}` |
| invalid enum (`state`) | 422 with a **string** detail |
| invalid bool/int query | 422 with a **list** detail, `loc: ["query","paused"]` |
| unauthenticated | 401 `{"detail":"Not authenticated"}`, no `WWW-Authenticate` |
| expired token | 401 `{"detail":"Token Expired"}` |
| bad signature | 403 `{"detail":"Invalid JWT token"}` |
| wrong method on a GET route | 405, `allow: GET`, `{"detail":"Method Not Allowed"}` |
| `PUT /api/v2/dags/{dag_id}` (GET+PATCH+DELETE exist) | 405, `allow: GET` only |
| `OPTIONS /api/v2/dags` | 405, `allow: GET` (no automatic OPTIONS) |
| `HEAD /api/v2/dags` | 405, `allow: GET` (HEAD is not implied by GET) |
| trailing slash `/api/v2/dags/` | **404** `{"error":"API route not found"}` — no 307 |
| `GET` on a POST-only path (`/dags/{id}/favorite`) | **404** `{"error":"API route not found"}` (catch-all shadows the 405) |
| `DELETE` on `/dags/{id}/favorite` | 405 `allow: POST` |
| unknown `/api/v2/...` | 404 `{"error":"API route not found"}`, `content-type: application/json` |

`Content-Type` is always `application/json` (no charset). `Allow` is a single method because Starlette 1.10 records only the **first** partial match (`starlette/routing.py`, `Router.app`, verified in the image: starlette 1.10.0). No `X-Request-Id`/`X-Process-Time` echo: the access-log middleware only reads `x-request-id` into logs (`common/http_access_log.py:73-138`).

## 8. Traps for a Rust/axum port

1. `detail` is polymorphic (`str | list | dict`); a `serde` enum with `#[serde(untagged)]` or `serde_json::Value` is required. Error responses from the three catch-alls use `error`, not `detail`.
2. The catch-all `GET /api/{_:path}` (`core_api/app.py:221-224`) turns trailing slashes and GET-on-POST-only paths into 404s. Axum's `Router` would answer 405/redirect instead; replicate deliberately or accept a visible diff.
3. `Allow` lists one method only (Starlette first-partial behavior). Do not "improve" it if byte-level parity matters.
4. `order_by` must be parsed as repeated query keys (`?a=1&a=2`), not a comma list, and `SortParam` silently appends the PK to every sort (`sort.py:112-117`). Defaults differ per family (`dagRuns` → `id`).
5. `limit=0` yields zero rows; `limit>100` is clamped, never rejected. `total_entries` is computed pre-limit — do not derive it from the page.
6. Cursor mode flips `total_entries_limit` from `null` to `50000` and adds `next_cursor`/`previous_cursor` to the same flat object; the token is opaque base64url with a query-shape hash (`common/cursors.py:152-187`) — reusing a cursor against a different filter set is a 400, so a port must reproduce the shape check or reject matching tokens.
7. Field names are aliased inconsistently: TI uses `dag_run_id/queued_when/scheduled_when/triggerer_job`; DagRun uses `dag_run_id` (validation alias only); XCom uses `run_id`. Copy from the OpenAPI, not from the Python attribute names.
8. `region_id`/`region_index` are **omitted** when absent (custom serializer), every other missing value is `null`. A naive `Option<T>` with `#[serde(skip_serializing_if)]` on all fields will pass on xcoms and break on TIs.
9. `tags` is sorted server-side; `executor_config` is a JSON-encoded **string**; `value` of an XCom may be `object | string` depending on `deserialize`/`stringify` (and `stringify` produces Python `repr`, not JSON).
10. Timestamps: pydantic emits `Z` for UTC and microseconds only when non-zero — a `chrono` serializer using `to_rfc3339()` gives `+00:00` and a fixed-width subsecond field; use `to_rfc3339_opts(SecondsFormat::AutoSi, true)` plus explicit zero-trimming. Normalize explicitly.
11. Enums are lowercase strings and several params accept the literal `none` to mean NULL (`dag_run.py:111`); unknown enum values on `state` produce a 422 with a *string* detail (custom `HTTPException`), unlike pydantic params.
12. Auth is dual-channel (Bearer or `_token` cookie) with three distinct 401/403 bodies, and the router-level `Depends(get_user)` means *every* `/api/v2` route except 3 requires a token — including routes you might mistake for static. Listing also filters by permission in SQL.
13. Gzip kicks in above 1024 bytes; tests that compare bytes must send `Accept-Encoding: identity`.
14. `run_id` contains `+00:00` and must survive as a raw path segment (no `%2B`). Axum's `Path<String>` decodes percent-escapes but leaves `+` alone, which matches.

## 9. Open questions

- Is byte-identical reproduction of the 405/404 catch-all quirks in scope, or is "same status for same input on the happy paths" enough? (Affects whether the axum router needs a `fallback` per prefix.)
- Do we need the cursor-token format to be *interoperable* (clients carrying a cursor across a Python→Rust cutover) or only self-consistent? Format is opaque but shape-checked.
- `total_entries` for offset pagination is an unclamped `COUNT(*)` (`airflow-core/src/airflow/utils/db.py:1801,1817`) — need to confirm the intended behaviour above 50k rows; not verified live (only 121 dags).
- FAB `/auth/fab/v1/users|roles` and `/auth/token/cli` are needed for the CLI and the admin pages; are they part of this port or out of scope?
- 500 responses (unhandled exception) and 204 responses (no `content-type`?) were **not verified** — both would require mutating the stack or crashing a handler.
- `GET /api/v2/dags/{dag_id}/details` emits the deprecated `concurrency` computed field; is that legacy surface required or can it be dropped in a v2-equivalent port? (UI may read it.)
- Whether `/ui/*` routes (unauthenticated at the router level, `ui_router` included before `public_router`, `core_api/app.py:167-168`) are in scope at all — they are documented as "subject to breaking change" in the API description.
