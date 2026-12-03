# Execution API — worker ↔ api-server contract (Airflow 3.4.0)

Sources: `reference/airflow` @ 3.4.0 (619a787). Live stack `airflow-original`, api-server `localhost:8080`.
`GET /execution/openapi.json` → **404** (observed), so everything below comes from code + live curl against
a real 3.4.0 server. `[observed]` = curl output captured during this research; `[derived]` = read from code only.

Mount: `app.mount("/execution", create_task_execution_api_app(dag_bag=...))` — `api_fastapi/app.py:147-148`.
Auth router: everything except health is wrapped in `VersionedAPIRouter(dependencies=[Security(require_auth)])`
— `execution_api/routes/__init__.py:41-42`, prefixes at `:46-72`.

## 1. Route table (all paths relative to `/execution`)

Response/request models live in `execution_api/datamodels/*`. Status codes are the route defaults unless noted.

### Health (unauthenticated)
| Method path | Response | Codes | Cite |
|---|---|---|---|
| `GET /health` | `{"status":"healthy"}` | 200 | `routes/health.py:28-30` |
| `GET /health/ping` | `{"ok":[...],"failing":{...}}` | 200 / 500 if a service ping fails | `routes/health.py:33-47` |

### DAGs / DAG runs
| Method path | Request → Response | Codes | Cite |
|---|---|---|---|
| `GET /dags/{dag_id}` | → `DagResponse{dag_id,is_paused,bundle_name,bundle_version,relative_fileloc,owners,tags,next_dagrun}` | 200, 404 | `routes/dags.py:29-58`, model `datamodels/dags.py:25-34` |
| `GET /dag-runs/{dag_id}/{run_id}` | → `DagRun` | 200, 404 | `routes/dag_runs.py:67-83` |
| `POST /dag-runs/{dag_id}/{run_id}` | `TriggerDAGRunPayload{logical_date,run_after,conf,reset_dag_run,partition_key,note}` → empty | 204, 400 (import errors / `denied_run_type` / partition), 404, 409 `already_exists`, 422 | `routes/dag_runs.py:85-175`, model `datamodels/dagrun.py:28-42` |
| `POST /dag-runs/{dag_id}/{run_id}/clear` | empty | 204, 400, 404 | `routes/dag_runs.py:176-220` |
| `GET /dag-runs/{dag_id}/{run_id}/state` | → `{"state": "<DagRunState>"}` | 200, 404 | `routes/dag_runs.py:222-247` |
| `GET /dag-runs/count?dag_id=&logical_dates=&run_ids=&states=` | → bare int | 200 | `routes/dag_runs.py:249-266` |
| `GET /dag-runs/previous?dag_id=&logical_date=&state=` | → `DagRun` **or `null`** | 200 | `routes/dag_runs.py:268-284` |
| `GET /dag-runs/{dag_id}/previous` | legacy shim, hidden from head version (`only_exists_in_older_versions`) | 200 | `routes/dag_runs.py:49-65` |

### Task instances (`routes/__init__.py:60`; `ti_id_router` at `routes/task_instances.py:121-131`, included at `:1928`)
All `/{task_instance_id}/...` routes enforce `ti:self` (`Security(require_auth, scopes=["ti:self"])`,
`task_instances.py:126-129`), i.e. JWT `sub` must equal the path UUID (`security.py:239-245`).

| Method path | Request → Response | Codes | Cite |
|---|---|---|---|
| `PATCH /task-instances/{id}/run` | `TIEnterRunningPayload{state:"running",hostname,unixname,pid,start_date}` → `TIRunContext` | 200; 404 `not_found`; 409 `running_elsewhere`/`invalid_state`; 422; 500 `invalid_arg_bindings` | `task_instances.py:135-152`, model `datamodels/taskinstance.py:60-76` |
| `PATCH /task-instances/{id}/state` | `TIStateUpdate` (discriminated union, see §5) → empty | 204; **200** duplicate same state; 404; 409 `invalid_state`; 410 archived; 422 | `task_instances.py:438-449` |
| `PATCH /task-instances/{id}/skip-downstream` | `{"tasks":["t1",["t2",2]]}` | 204, 400, 404, 409, 422 | `task_instances.py:1070-1081`, model `:256-259` |
| `PATCH /task-instances/{id}/dag-run-note` | `{"note": str|null}` (max 1000) | 204, 404 | `task_instances.py:1188-1197`, model `:78-82` |
| `PUT /task-instances/{id}/heartbeat` | `TIHeartbeatInfo{hostname,pid}` | 204; 404; 409 `running_elsewhere`/`not_running`; 410; 422 | `task_instances.py:1241-1258`, model `:305-309` |
| `PUT /task-instances/{id}/rtif` | `dict[str,str]` rendered fields | 201, 404 | `task_instances.py:1346-1367` |
| `PATCH /task-instances/{id}/rendered-map-index` | JSON string body | 204, 404, 422 (empty) | `task_instances.py:1389-1401` |
| `GET /task-instances/{id}/previous-successful-dagrun` | → `{data_interval_start,data_interval_end,start_date,end_date}` (all nullable) | 200 always (also for unknown TI) | `task_instances.py:1431-1439`, model `:571-578` |
| `GET /task-instances/count?dag_id=&map_index=&task_ids=&task_group_id=&logical_dates=&run_ids=&states=` | → int | 200, 404, 409 | `task_instances.py:1532-1542` |
| `GET /task-instances/previous/{dag_id}/{task_id}?logical_date=&map_index=&state=` | → `PreviousTIResponse` or `null` | 200, 409 | `task_instances.py:1599-1606`, model `:580-595` |
| `GET /task-instances/states?dag_id=&...` | → `{"task_states":{run_id:{task_id:state}}}` | 200, 404, 409 | `task_instances.py:1715-1725`, model `:597-601` |
| `GET /task-instances/breadcrumbs?dag_id=&run_id=` | → `{"breadcrumbs":[{"task_id","map_index","state","operator","duration"}]}` | 200 | `task_instances.py:1778-1779`, model `:603-607` |
| `GET /task-instances/{id}/validate-inlets-and-outlets` | → `InactiveAssetsResponse{inactive_assets:[AssetProfile]}` | 200, 404 | `task_instances.py:1858-1867`, model `:609-612` |

`GET /task-reschedules/{task_instance_id}/start_date?try_number=` → `UtcDateTime|null` (min of all
`TaskReschedule.start_date`) — `routes/task_reschedules.py:42-48`. Note the route **ignores `try_number`**.

### Variables / connections / assets / asset events
| Method path | Request → Response | Codes | Cite |
|---|---|---|---|
| `GET /variables/keys?prefix=&limit=1000&offset=0` | → `{keys:[...],total_entries:n}` (limit 1..10000) | 200 | `routes/variables.py:74-90`, model `datamodels/variable.py:39-43` |
| `GET /variables/{variable_key:path}` | → `{"key","value"}` | 200, 404 | `routes/variables.py:109-133`, model `:25-30` |
| `PUT /variables/{variable_key:path}` | `{"val": str|null, "description": str|null}` | 201, 404 | `routes/variables.py:137-152`, model `:32-37` |
| `DELETE /variables/{variable_key:path}` | — | 204, 404 | `routes/variables.py:158-172` |
| `GET /connections/{connection_id:path}` | → `ConnectionResponse{conn_id,conn_type,host,schema,login,password,port,extra}` | 200, 404 | `routes/connections.py:59-90`, model `datamodels/connection.py:25-34` |
| `GET /assets/by-name?name=` / `by-uri?uri=` | → `AssetResponse{name,uri,group,extra}` | 200, 404 | `routes/assets.py:37-58` |
| `GET /assets/by-alias?alias_name=` | → `list[AssetResponse]` | 200 | `routes/assets.py:61-67` |
| `GET /asset-events/by-asset?name=&uri=&after=&before=&ascending=&limit=&extra=` | → `AssetEventsResponse` | 200, 400 if neither name nor uri | `routes/asset_events.py:110-164`, model `datamodels/asset_event.py:42-57` |
| `GET /asset-events/by-asset-alias?name=` | → `AssetEventsResponse` | 200 | `routes/asset_events.py:166-199` |

### XComs (`routes/xcoms.py`; key is `{key:path}`, i.e. may contain `/`)
| Method path | Params → Response | Codes | Cite |
|---|---|---|---|
| `GET .../{dag_id}/{run_id}/{task_id}/{key:path}` | `map_index=-1, include_prior_dates=false, offset, previous_iteration` → `{"key","value"}` | 200, 400, 404, 409, 410 | `xcoms.py:553-563`, model `datamodels/xcom.py:25-30` |
| `HEAD .../{key:path}` | → empty body + `Content-Range: map_indexes <n>` | 200, 400 (map_index given), 409 | `xcoms.py:487-508` |
| `GET .../{key:path}/item/{offset}` | → bare JSON value | 200, 400, 404, 409 | `xcoms.py:323-333` |
| `GET .../{key:path}/slice?start=&stop=&step=&include_prior_dates=` | → JSON list | 200, 400, 409 | `xcoms.py:390-400` |
| `POST .../{key:path}` | body = the JSON value; `map_index=-1, dag_result=false, mapped_length` | 201 `{"message":"XCom successfully set"}`, 400, 404, 409 | `xcoms.py:655-692` |
| `DELETE .../{key:path}` | — | **200** `{"message":...}` (no `status_code=` on the decorator), 400, 404, 409 | `xcoms.py:786-822` |

### HITL, state stores, connection tests, callbacks
| Method path | Request → Response | Codes | Cite |
|---|---|---|---|
| `POST /hitlDetails/{task_instance_id}` | `HITLDetailRequest{ti_id,options[≥1],subject,body,defaults,multiple,params,assigned_users}` → same | 201 | `routes/hitl.py:49-104`, model `datamodels/hitl.py:37-48` |
| `PATCH /hitlDetails/{task_instance_id}` | `UpdateHITLDetailPayload{ti_id,chosen_options[≥1],params_input}` → `HITLDetailResponse` | 200, 404, 409 already responded | `routes/hitl.py:123-152` |
| `GET /hitlDetails/{task_instance_id}` | → `HITLDetailResponse` | 200, 404 | `routes/hitl.py:156-178`, model `:58-70` |
| `GET /store/ti/{task_instance_id}/{key:path}` | → `{"value": <json>}` | 200, 404 (`ti` or key) | `routes/task_state_store.py:67-85` |
| `PUT /store/ti/{task_instance_id}/{key:path}` | `{"value": <json>, "expires_at": ts|null}` | 204, 404, 422 (null/NaN) | `routes/task_state_store.py:87-96`, model `:34-48` |
| `DELETE /store/ti/{task_instance_id}/{key:path}` | — | 204, 404 | `:99-107` |
| `DELETE /store/ti/{task_instance_id}` | clear all keys | 204, 404 | `:110-117` |
| `GET /store/asset/by-name/value?name=&key=` / `by-uri/value?uri=&key=` | → `{"value":...}` | 200, 404 | `routes/asset_state_store.py:127-142`, `:221-236` |
| `PUT /store/asset/by-name/value` / `by-uri/value` | `{"value":...}` | 204, 404 | `:183-196`, `:238-251` |
| `DELETE /store/asset/by-name/value` / `by-uri/value` | — | 204, 404 | `:198-208`, `:253-263` |
| `DELETE /store/asset/by-name/clear` / `by-uri/clear` | — | 204, 404 | `:210-219`, `:265-274` |
| `GET /connection-tests/{connection_test_id}/connection` | → `ConnectionTestConnectionResponse` (atomically marks RUNNING) | 200, 404, 409 (not PENDING/QUEUED) | `routes/connection_tests.py:45-92` |
| `PATCH /connection-tests/{connection_test_id}` | `ConnectionTestResultBody{state ∈ {success,failed}, result_message ≤2000}` | 204, 404, 409 terminal/not active, 422 | `:95-139`, model `datamodels/connection_test.py:26-37` |
| `PATCH /callbacks/{callback_id}/run` | — → 204 **+ `Refreshed-API-Token` (execution scope)** | 204, 404, 409 (already exchanged) | `routes/callbacks.py:43-85`, `security.py:323-326` |

Token-type policies (from `ExecutionAPIRoute` precomputation, `security.py:329-361`): only
`task-instances/{id}/run` accepts `workload` (`task_instances.py:138`); `connection-tests/*` and
`callbacks/*` require `workload`/`callback` respectively (`connection_tests.py:37-42`, `callbacks.py:35-40`);
**every other route is `execution`-only** (default `frozenset({"execution"})`, `security.py:224`).
Observed: workload token on `GET /dags/x` → `403 {"detail":"Token type 'workload' not allowed for this endpoint. Allowed types: execution"}`.

## 2. Task lifecycle as the Task SDK performs it

Supervisor process owns the HTTP client; the task subprocess talks to it over a socket (`comms.py:43-45`,
`supervisor.py:1557-1580`). Order for a normal (non-deferred) task:

1. **Executor → worker**: workload JSON carries `token` (JWT, `scope=workload`) +
   `dag_rel_path` + `bundle_info` (`executors/workloads/base.py:107-126`;
   `executors/base_executor.py:905-915`). No HTTP call yet.
2. **`PATCH /task-instances/{id}/run`** with pid/hostname/unixname/start_date
   (`api/client.py:259-274` → `supervisor.py:1745`). Response `TIRunContext` gives `should_retry`,
   `max_tries`, `next_method/next_kwargs`, `xcom_keys_to_clear`, `start_date`
   (`supervisor.py:1745-1747`, `:1785-1793`). **Response header `Refreshed-API-Token` replaces the
   workload token with an execution token** (`task_instances.py:420-422`, swapped at `api/client.py:1305-1308`).
3. Startup details are handed to the subprocess; the task deletes `xcom_keys_to_clear`
   (`task_runner.py:1653-1662`).
4. **Heartbeat loop** `PUT /task-instances/{id}/heartbeat` every `min_heartbeat_interval` (5 s),
   `retry=False` (`supervisor.py:2035-2054`, `api/client.py:359-367`).
5. **DAG/task parsing** is local (bundle on disk); `GET /dags/{dag_id}` only when runtime code calls
   `ti.get_dag()` → supervisor `_handle_get_dag` (`supervisor.py:2312-2318`, `task_runner.py:951-956`).
6. **`GET /task-instances/{id}/previous-successful-dagrun`** lazily for template context
   (`request_handlers.py:248-256`, `supervisor.py:265-268`).
7. **XComs**: `POST /xcoms/{dag}/{run}/{task}/{key}` for return value / `do_xcom_push`
   (`request_handlers.py:183-195`, `task_runner.py:991-1005`); `GET`/`HEAD`/`DELETE` as the DAG pulls
   (`request_handlers.py:183-330`). `xcom_pull` maps 404 to `value=None` (`api/client.py:655-672`).
8. **Lazy** `GET /connections/{conn_id}` (remote logging pre-fetch, `supervisor.py:1510-1550`),
   `GET|PUT|DELETE /variables/...`, `GET /variables/keys`, HITL POST/PATCH/GET,
   `GET|PUT|DELETE /store/ti/...`, `GET /task-instances/{id}/validate-inlets-and-outlets`
   (supervisor handlers at `supervisor.py:2278-2340`).
9. **Terminal call**, one `PATCH /task-instances/{id}/state`:
   - success → `TISuccessStatePayload` (`api/client.py:320-338`)
   - failure/skipped/upstream_failed/server_terminated → `TITerminalStatePayload` (`:276-301`)
   - retry → `TIRetryStatePayload` (`:303-318`)
   - defer → `TIDeferredStatePayload` (`:340-345`)
   - reschedule → `TIRescheduleStatePayload` (`:352-357`)
   - awaiting input → `TIAwaitingInputStatePayload` (`:347-350`)
   Dispatch and 409 handling at `supervisor.py:1862-1905`; a 409 means "discard outcome, treat as
   server-terminated" (`:1903-1905`).
10. Optional during execution: `PATCH .../rendered-map-index` (`:391-394`), `PUT .../rtif`
    (`:383-389`), `PATCH .../skip-downstream` (`:368-371`), `PATCH .../dag-run-note` (`:373-380`),
    `POST /dag-runs/{dag}/{run}` + `/clear` for TriggerDagRunOperator (`api/client.py:983-1015`).
11. Logs are **not** part of this API: the worker writes to the logging backend / `log_path`
    (`supervisor.py:1929-1943`); the UI fetches logs from the api-server with a *separate* JWT
    (`aud="task-instance-logs"`, HS512 + `[api] secret_key`, `utils/log/file_task_handler.py:164-190`).

## 3. Auth

- **Minting.** `JWTGenerator.generate` claims: `jti`,`iss`,`aud`,`nbf`,`exp`,`iat` plus `extras`
  (`auth/tokens.py:468-497`); extras win over defaults (`:493`). `iss`/`aud` are *omitted* when falsy (`:486-492`).
  Executor-side generator: `valid_for=[execution_api] jwt_expiration_time` (default 600),
  `audience=[execution_api] jwt_audience[0]` (default `urn:airflow.apache.org:task`),
  `issuer=[api_auth] jwt_issuer` (`executors/base_executor.py:235-249`;
  `config.yml:2427-2434`, `:2457-2470`, `:2399-2411`).
  Task token: `{"sub": str(ti.id), "scope": "workload"}`, `valid_for=[scheduler] task_queued_timeout`
  (`executors/workloads/base.py:113-126`). Callback token: `scope="callback"` (`workloads/callback.py:86`).
- **Signing.** `get_signing_args(make_secret_key_if_needed=False)`: private key file if configured, else
  `HS512` with `[api_auth] jwt_secret`; **unset secret is a hard error for the API server and executors**
  (`auth/tokens.py:578-599`, `:520-560`). Validation likewise: `trusted_jwks_url` → JWKS, else the same
  secret (`:601-620`).
- **Enforcement.** `JWTBearer` (HTTPBearer, `auto_error=False`): no credentials → **401**
  `{"detail":"Missing auth token"}`; any decode/claim error → **403** `{"detail":"Invalid auth token"}`;
  then `claims.setdefault("scope","execution")` and Pydantic `TIClaims` (literal
  `execution|workload|callback`) → 403 with the validation text (`security.py:162-196`,
  `datamodels/token.py:27-41`). Validator requires `aud`,`exp`,`iat` (+`iss` when configured), audience from
  `[execution_api] jwt_audience` (comma list; first is minted, rest accepted), leeway
  `[api_auth] jwt_leeway` (10 s) (`execution_api/app.py:68-93`, `auth/tokens.py:314-352`,
  `config.yml:2413-2419`).
  `require_auth` then checks scope membership, `route.allowed_token_types`, `ti:self`/`ct:self`/`cb:self`,
  and (mutating, non-callback, non-exempt) **live-attempt admission**: TI must exist with
  `working_set` true else **410** if archived / **404** if absent (`security.py:200-320`).
- **Refresh.** `JWTReissueMiddleware` re-mints when `valid_left <= max(lifetime*0.20, 30)` and returns it
  in `Refreshed-API-Token`; it **skips `workload` and `callback` tokens** (`execution_api/app.py:138-168`).
  The client adopts the header automatically (`api/client.py:1305-1308`).
- **Observed**: expired / wrong `aud` / wrong `iss` tokens → `403 {"detail":"Invalid auth token"}`;
  `scope:"superuser"` → 403 with a `literal_error` message; missing token → 401; `sub` ≠ path id →
  `403 {"detail":"Token subject does not match task instance ID"}`.

## 4. CalVer versioning

- Header name `Airflow-API-Version`, default `bundle.versions[0].value` (`execution_api/app.py:318-319`),
  bundle = `HeadVersion()` first, then `2026-10-30`, `2026-06-30`, `2026-04-06`, `2025-11-05`,
  `2025-10-27`, `2025-09-23`, `2025-08-10`, `2025-05-20`, `2025-04-28`, `2025-04-11`
  (`execution_api/versions/__init__.py:73-121`).
- The 3.4.0 Task SDK **does send it**: `headers={"airflow-api-version": API_VERSION}`
  (`task-sdk/src/airflow/sdk/api/client.py:1290-1297`) with `API_VERSION = "2026-10-30"`
  (`task-sdk/src/airflow/sdk/api/datamodels/_generated.py:30`; SDK `__version__ = "1.4.0"`,
  `sdk/__init__.py:126`). So client and server heads match exactly.
- `[observed]` response echoes the negotiated version: no header → `airflow-api-version: 2026-10-30`;
  `2025-04-11` → same header, 200 on `/health`; `1999-01-01` → **404** `{"detail":"Not Found"}`;
  `garbage` → **422**. `GET /dags/x` with `Airflow-API-Version: 2025-04-11` → 404 (endpoint did not exist
  before `2026-04-06`, `versions/v2026_04_06.py:77-85`).
- **Recommendation:** with only 3.4.0 clients there is no mixed cluster, so a Rust server only has to
  implement the `2026-10-30` head contract; it must *accept and echo* the header, tolerate its absence
  (treat as head), and return 422/404 for unknown versions if it wants exact parity. Older versions need
  **not** be served (`Version(...)` bodies are pure downgrade migrations of responses:
  `versions/v2025_11_05.py:25-35`, `v2026_10_30.py:42-51`, etc.). Only if an older SDK (3.0–3.3) must
  talk to the Rust server do the per-version response patches become mandatory.

## 5. Semantics that matter

**`PATCH /run` (start).** Row taken `FOR UPDATE` (`task_instances.py:200-207`). Missing → 404
`{"reason":"not_found"}`. Same `(hostname,unixname,pid)` while already `running` → **200 idempotent**
(`:238-245`, observed). `restarting` with different identity → 409 `running_elsewhere` (`:228-236`).
Any other prior state → 409 `invalid_state` + `previous_state` (`:245-262`, observed with `success`).
Rejects unknown body fields (StrictBaseModel `extra="forbid"`, `core_api/base.py:40-49`) → 422 observed.
Response is `TIRunContext` with `response_model_exclude_unset=True` (`:150`), so unset optionals are
**absent**, not `null` (observed body in §6).

**`PATCH /state`.** Duplicate same-state → **200** (idempotent, `:605-618`, observed `failed`→`failed`).
Not currently `running` → 409 `invalid_state` (observed `failed`→`success`). Missing TI → 404; archived
attempt (`working_set` false) → 410 (`:600-603`, `:1167-1182`). `server_terminated` has its own path that
requires matching `(hostname,pid)` else 409 `running_elsewhere` (`:470-505`). Payload is a discriminated
union keyed on `state` (`datamodels/taskinstance.py:262-303`); a bogus state → 422 with a union error naming
one branch (observed).

**Heartbeat.** Fast path is a single `UPDATE ... WHERE state='running' AND hostname=? AND pid=?`; on miss it
diagnoses: 404/410 if TI absent/archived, 409 `running_elsewhere` (observed, includes `current_hostname`,
`current_pid`), 409 `not_running` (`task_instances.py:1277-1345`). Any 404/409/410 makes the supervisor kill
the task (`supervisor.py:2056-2072`). Worker cadence 5 s; gives up after 30 consecutive failures; server-side
timeout 300 s (`config.yml:2120`, `:2131`, `:2902`; `supervisor.py:291-294`).

**XCom writes.** Upsert on `(task_instance_id, key)` — `XComModel.set_for_attempt` uses
`build_upsert_stmt` (`models/xcom.py:151-184`); **duplicate key is not a conflict**, both writes return 201
and the second value wins (observed). 400 for empty/reserved-loop key, `mapped_length` on a non-`return_value`
key, or `mapped_length > [core] max_map_length` (1024) (`xcoms.py:700-745`, `config.yml:487-496`).
404 when the producing TI cannot be resolved; 409 when several live TIs match (`xcoms.py:828-862`).
401/403 vs. team scoping: `has_xcom_access` (`xcoms.py:74-139`).

**Variables / HITL / state store.** Variable `PUT` is an upsert returning **201** (observed);
`GET` 404 for missing. HITL POST is an upsert that also *resets* an existing response (`hitl.py:53-104`);
PATCH is 409 once `response_received` is true (`:136-149`). Task state store `PUT` upserts (204), `value:null`
is a 422 (`datamodels/task_state_store.py:34-48`), GET 404 on missing key or unknown TI (observed).

**Sizes.** No body-size limit anywhere in the Execution API (no `client_max_size`/middleware in
`execution_api/app.py:313-334`); the only limits are `max_map_length` (1024) and the *soft* 64 KiB
`max_value_storage_bytes` which "workers writing via the execution API are not blocked" (`config.yml:3606-3620`).
Consequence: axum's default 2 MiB `Json`/`Bytes` limit is a divergence (see §7).

**Deferral / reschedule.**
- Defer: `PATCH /state {state:"deferred", classpath, trigger_kwargs, trigger_timeout, queue, next_method,
  next_kwargs}` (`task_runner.py:1557-1590`, model `taskinstance.py:156-190`). The server stores the trigger;
  the *triggerer* later sets the TI back to `scheduled` with `next_method`/`next_kwargs` by writing the DB
  directly (`models/trigger.py:575-600`, `:669-676`) — **not** through the Execution API. On resume the
  worker calls `PATCH /run` again and the server keeps the original `start_date` and returns `next_method`
  (`task_instances.py:224-227`, `:411-414`).
- Reschedule: `PATCH /state {state:"up_for_reschedule", reschedule_date, end_date}`; server clears
  `next_method`/`next_kwargs` and the scheduler re-queues (`task_instances.py:1055-1067`,
  `task_runner.py:1724-1730`). `GET /task-reschedules/{id}/start_date` supports reschedule-timeout logic
  (`task_runner.py:756-772`).
- `awaiting_input` (HITL without trigger) parks the TI until a user responds (`taskinstance.py:209-234`).

**In-process hosting.** `InProcessExecutionAPI` builds the *same* FastAPI app and mounts it in-process,
registering a `None` `JWTValidator` and overriding `_jwt_bearer`, `has_connection_access`,
`has_variable_access`, `has_xcom_access` with an `always_allow` dependency that fabricates
`TIToken(id=<path ti_id | X-Airflow-In-Process-Attempt-Id header | ASSET_WATCHER_ID>, scope="execution")`
and sets `_IN_PROCESS_NON_TI_CALLER` when there is no task identity (`execution_api/in_process.py:48-90`).
Transport is `httpx2.WSGITransport` over `a2wsgi.ASGIMiddleware` on a private thread+event loop
(`:120-155`). Consumers: triggerer (`jobs/triggerer_job_runner.py:596-619`, sends
`Airflow-Trigger-Ti-Id` on every request), dag processor (`dag_processing/manager.py:297`), and the schema
generator. Implication for Rust: the triggerer/dag-processor do **not** need HTTP or JWTs — they need the
same handlers callable in-process (or a local HTTP server with auth disabled). The trigger identity check
(`xcoms.py:248-316`) is what replaces `ti:self` there: reads allowed for any live attempt, writes only for a
TI deferred on a trigger owned by the calling triggerer.

## 6. Wire examples

**a) `PATCH /execution/task-instances/{id}/run`** `[observed]` — request:
```json
{"state":"running","hostname":"rust-worker","unixname":"runner","pid":4242,"start_date":"2026-11-19T17:00:00Z"}
```
`200` + header `refreshed-api-token: <jwt with sub=<id>, scope="execution">`; body (optionals omitted):
```json
{"dag_run":{"dag_id":"example_branch_datetime_operator","run_id":"manual__2026-11-19T16:58:46.500091+00:00","logical_date":null,"data_interval_start":null,"data_interval_end":null,"run_after":"2026-11-19T16:58:46.500091Z","start_date":"2026-11-19T16:58:46.967831Z","end_date":null,"clear_number":0,"run_type":"manual","state":"running","conf":{},"triggering_user_name":"default","consumed_asset_events":[],"partition_key":null,"partition_date":null,"note":null,"team_name":null},"task_reschedule_count":0,"max_tries":0,"variables":[],"connections":[],"xcom_keys_to_clear":[],"should_retry":false,"multi_team":false}
```
Same host/pid again → `200` (idempotent). Wrong state → `409`:
`{"detail":{"reason":"invalid_state","message":"TI was not in a state where it could be marked as running","previous_state":"success"}}`.

**b) `PUT /task-instances/{id}/heartbeat`** `[observed]` request `{"hostname":"h","pid":1}` →
`204`; on mismatch → `409 {"detail":{"reason":"running_elsewhere","message":"TI is already running elsewhere","current_hostname":"...","current_pid":284}}`.
On a non-running TI → `409 {"reason":"not_running","message":"TI is no longer in the running state and task should terminate","current_state":"..."}` `[derived: task_instances.py:1324-1336]`.

**c) `POST /xcoms/{dag}/{run}/{task}/{key}`** `[observed]` body `{"followed":["date_outside_range"]}` →
`201 {"message":"XCom successfully set"}`. `GET` → `200 {"key":"skipmixin_key","value":{"followed":["date_outside_range"]}}`.
`HEAD` → `200`, `content-range: map_indexes 1`. Missing → `404 {"detail":{"reason":"not_found","message":"XCom with key='return_value' map_index=-1 not found for task 'datetime_branch' in DAG run '...' of '...'"}}`.

**d) `PATCH /task-instances/{id}/state`** `[observed]` `{"state":"failed","end_date":"2026-11-19T17:01:00Z"}` → `204`;
repeating it → `200` (empty); `{"state":"success",...}` from `failed` → `409 invalid_state`. `[derived]`
success body: `{"state":"success","end_date":...,"task_outlets":[],"outlet_events":[],"rendered_map_index":null,"loop_decision":null}` (`taskinstance.py:126-147`).

**e) `GET /dags/{dag_id}`** `[observed]`:
```json
{"dag_id":"example_branch_datetime_operator","is_paused":false,"bundle_name":"apache-airflow-providers-standard-example-dags","bundle_version":null,"relative_fileloc":"example_branch_datetime_operator.py","owners":"airflow","tags":["example"],"next_dagrun":"2026-11-20T00:00:00Z"}
```

**f) `GET /dag-runs/{dag_id}/{run_id}`** `[observed]` — same shape as `TIRunContext.dag_run` above with
`"state":"success"`, plus `"end_date":"2026-11-19T16:56:08.311697Z"`. `GET .../state` → `{"state":"success"}`.
`GET /dag-runs/previous?...` → a single `DagRun` object (or `null`), **not** wrapped.

**g) Variables** `[observed]`: `PUT /variables/rust_probe {"val":"v1","description":"d"}` →
`201 {"message":"Variable successfully set"}`; `GET` → `{"key":"rust_probe","value":"v1"}`;
`GET /variables/keys?limit=5` → `{"keys":["rust_probe"],"total_entries":1}`; `DELETE` → 204.
Missing → `404 {"detail":{"reason":"not_found","message":"Variable with key 'nope' not found"}}`.

**h) Task state store** `[observed]`: `PUT /store/ti/{id}/mykey {"value":{"a":1}}` → 204;
`GET` → `{"value":{"a":1}}`; unknown TI → `404 {"detail":{"reason":"not_found","message":"Task instance <uuid> not found"}}`.

**i) Errors** `[observed]`: 401 `{"detail":"Missing auth token"}`; 403 `{"detail":"Invalid auth token"}`;
`ti:self` mismatch `403 {"detail":"Token subject does not match task instance ID"}`; 422
`{"detail":[{"type":"extra_forbidden","loc":["body","bogus"],"msg":"Extra inputs are not permitted","input":1}]}`.

**Not verified live:** HITL 201, defer/reschedule bodies, callback exchange 204, connection-test 409,
`POST /dag-runs/...` 409, asset/asset-event routes.

## 7. Traps for a Rust (axum/hyper) implementation

1. **`content-type` must be exactly `application/json`.** The SDK refuses to parse error details otherwise
   (`task-sdk/.../api/client.py:1449`); with `application/json; charset=utf-8` the 409
   `TaskAlreadyRunningError` path silently degrades (`client.py:262-273`). axum's `Json` emits
   `application/json` — keep it, don't add a charset layer.
2. **Error body must always be `{"detail": ...}`** where detail is a string, an object with
   `reason`/`message`, or a FastAPI-style validation list (`client.py:1441-1474`, `_ErrorBody`). Custom
   `{"error":...}` shapes break worker retry/clearing logic.
3. **Body limit.** axum's `Json`/`Bytes` default is 2 MiB; Airflow has none. XCom values (pickled/JSON
   blobs, `mapped_length` expansions) routinely exceed 2 MiB → disable `DefaultBodyLimit` on these routes.
4. **`response_model_exclude_unset`.** `TIRunContext` omits unset optionals (`task_instances.py:150`).
   With serde, use `skip_serializing_if = "Option::is_none"` on the same fields or clients see `null`s that
   the Python model treats as "unset" differently (`_prepare_ti_context` reads `ti_context.start_date`).
5. **`extra="forbid"` everywhere.** `StrictBaseModel` (`core_api/base.py:40-49`) means serde needs
   `deny_unknown_fields` on request DTOs, and the 422 body should mimic the validation list shape.
6. **Path params that swallow slashes.** `variables/{variable_key:path}`, `xcoms/.../{key:path}`,
   `store/ti/{key:path}`, `connections/{connection_id:path}`; axum `*key` cannot be empty, and static
   siblings (`/keys`, `/slice`, `/item/{offset}`, `/count`, `/states`, `/breadcrumbs`, `/previous/...`)
   must win over the catch-all. Declare static routes first / rely on matchit priority, and test
   `key="a/b"` and `key="slice"`.
7. **Proxy/URL escaping.** Run IDs contain `+` and `:` (observed `manual__2026-11-19T16:56:06.150213+00:00`);
   the SDK does **not** quote `run_id` in XCom paths (`client.py:630-700`), so the server must treat `+`
   literally in a path segment (no form decoding).
8. **`ti:self` before DB lookup.** Return 403 (`"Token subject does not match task instance ID"`) rather
   than 404 for a mismatched `sub`; the SDK relies on 404/409/410 only for liveness decisions
   (`supervisor.py:2056-2072`).
9. **JWT details.** HS512, header `kid` always present (`auth/tokens.py:495-497`), `aud` must equal
   `urn:airflow.apache.org:task`, `iss` = `airflow` here, leeway 10 s. Omitting `aud`/`iss` when unset is
   required by the generator (`:486-492`) — a Rust minter that always writes `aud` will be rejected by a
   deployment with an empty audience. Reissue threshold is `max(lifetime*0.20, 30)` s and must **not**
   apply to `workload`/`callback` tokens (`app.py:146-168`).
10. **JSON scalars as bodies.** XCom POST takes the bare JSON value as the request body (not an envelope),
    including `null` (observed `value: None` is legal) — `Json<serde_json::Value>` must accept top-level
    scalars (`xcoms.py:655-692`).
11. **Timestamps.** `UtcDateTime` = aware datetime normalized to UTC (`api_fastapi/common/types.py:39`);
    serialize `...Z` with microseconds as observed; accept any offset on input.
12. **`GET /task-instances/{id}/previous-successful-dagrun` returns 200 with all-null** for unknown TIs
    (observed) — do not 404.

**Open questions.**
- `state` route's `working_set`/archival logic depends on a TaskInstance-history table and Cadwyn
  side-effect flag `IdentifyArchivedTaskStateUpdates.is_applied` (`security.py:270-278`,
  `versions/v2026_10_30.py:76-85`); whether a single-version Rust port needs 410-Gone is unverified.
- Loop/region support (`LoopContext`, `region_id`, `region_index`, `_find_superseded_ids`) is deeply
  embedded in TI routes (`taskinstance.py:453-492`, `task_instances.py:1479-1530`); scope for a Rust v1
  is a product decision, but the wire DTOs must still accept the fields.
- Multi-team scoping (`[core] multi_team`) changes 403 behaviour on variables/connections/XComs
  (`security.py:363-392`, `xcoms.py:120-139`) and was disabled in this stack; not verified live.
- `queued_duration` metrics and `Log` rows (`task_instances.py:280-296`) are server-side only, but a Rust
  implementation must still emit the `Log` row or the UI timeline loses the RUNNING event.
