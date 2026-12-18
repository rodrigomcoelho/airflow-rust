# Runtime Python fallback audit

Audit of every place the Rust stack still hands a request or operation to Python at runtime, what
triggers it, how often it fires in a default deployment, and a small-PR plan to remove it.

- Base: `origin/main` at `4ca98d7b` (Airflow 3.4.0 target, ADR-113). No code changes.
- Scope: api-server, CLI, scheduler, executor, worker, triggerer, dag-processor, Execution API
  wiring, UI (React and Dioxus), and the Python child processes they spawn.
- Counting rule: `crates/` contains **150 explicit `original::proxy` call sites** (143 in
  `crates/airflow-api-server/src/units/mod.rs`, 6 in
  `crates/airflow-api-server/src/units/airflow_ui.rs`, 1 in
  `crates/airflow-api-server/src/units/simple_auth.rs`), **89 route-table
  `.fallback(original::proxy)` entries**, and **one router catch-all `.fallback(route_113)`**.
  Separately, `UI_API_PATTERNS` holds **34 `/ui/*` path patterns** that all funnel through the
  single `route_60` call site at `units/mod.rs:1093` (non-GET `/ui/*` methods use the route-table
  fallback). The commonly quoted **184 = 150 call sites + 34 patterns** mixes sites and patterns;
  it is not an additive count of independent proxy functions. The child processes in §3 do not go
  through `original::proxy` at all.
- Classification labels used in the tables:
  - **(a)**: reachable/hit in a default deployment (Celery or Local executor, FAB or Simple auth,
    local logs; when measured, `[rust_ui] mode` still defaulted to `react` — A9 flipped it to
    `rust` on 2026-12-18).
  - **(b)**: only with non-default config or optional feature (`multi_team`, `expose_config`,
    remote/custom logging, custom templates/serialized shapes, team fields, missing optional
    child/dist env, non-default auth manager).
  - **(c)**: safety net for malformed input, unsupported methods/queries/shapes, legacy data, or
    debug kill switches.

> **A9 update (2026-12-18).** `[rust_ui] mode` now defaults to `rust`; only `react` opts out
> (`AIRFLOW__RUST_UI__MODE=react`), empty/unknown values use `rust`, and an invalid value logs one
> startup warning. The measurements, counts and statements describing the pre-A9 `react` default
> in §§1–4 were captured before this flip and are kept as the pre-flip baseline. Under the new
> default, owned pages and `/ui/api/*` server functions are native; FAB HTML (`/auth/*`), dynamic
> `/static/i18n/*`, metadata/extra-links children and the React fallback for
> `multi_team`/unowned paths remain.

## 1. Measured behaviour

The server was built and run on an isolated fixture stack (PostgreSQL 16 +
Apache Airflow 3.4.0 reference api-server + parity fixture seed, FAB auth, local logs,
`[rust_ui] mode = react` unless noted) with `RUST_FALLBACK_LOG` set. `RUST_ORIGINAL_COMMAND`,
`RUST_API_CHILD` and `RUST_API_METADATA_CHILD` were functionally equivalent to the packaged image's
environment: a host-side port-forward proxy stood in for `RUST_ORIGINAL_COMMAND`, and `docker exec`
wrappers into the reference container stood in for the child commands, so the reference container's
`python3.13` served all Python children. This reproduces the packaged image's handoff paths, not the
in-container process namespace itself. The counts in this section were captured during the
audit. After the rebase onto `5d23c882`, the affected `simple-auth.sh` checks (`no-teams`,
`roles`, `roles-with-teams`, and `ui-roles`) were re-run and matched; `4ca98d7b` changes only log
serving.

`RUST_FALLBACK_LOG` records one `METHOD path` line per `original::proxy` call (`original.rs:250-252`)
and one line per `airflow` CLI fallback (`bin/airflow.rs:427`). It does **not** record child-process
spawns (`Original::start`, metadata, extra-links, dagproc, triggerer, worker bridge, scheduler
callback, init, Celery healthcheck); those are listed separately in §3 and verified by response
behaviour and code path. Two measurement-script accounting details matter when reading §1.2:

- Both `token.sh` and `simple-auth.sh` report `grep -vc /api/v2/version` fallback-log lines
  (`token.sh:191`, `simple-auth.sh:176`), i.e. lines not containing `/api/v2/version`, not
  per-request percentages. `simple-auth.sh` runs each probe in both directions (reference and front
  door), so its counts include log lines from both probe runs; `teams` therefore shows 38 fallback
  lines for 35 probe answers.
- `token.sh` runs its front door in `rust` UI mode (`AIRFLOW__RUST_UI__MODE=rust`,
  `token.sh:60`), including the 147 UI server-function refusal checks; the UI tour, probes and
  `dag-details.sh` use default `react` mode. `simple-auth.sh` runs its main differential cases in
  default `react` mode, then restarts the front door in `rust` mode for the `ui-roles` and
  `ui-anonymous` server-function checks. `RUST_FALLBACK_LOG` includes the `/api/v2/version` probes
  in its raw file; the script's reported count excludes those lines.

### 1.1 UI tour (94 unique paths: 92 distinct manifest paths + `/` + `/ui`, FAB login)

Each path was loaded once in a headless browser, authenticated with the real FAB login flow, and
the appended log lines were attributed to the page. The parity manifest has 93 entries in 40 JSON
files but 92 distinct paths (one path appears twice); the tour adds `/` and `/ui` for 94 unique
paths. Server-side log writes from concurrent requests can interleave method/target fragments; the
count below parses the logged targets.

| Run | Pages | Proxy calls logged | Breakdown |
|---|---:|---:|---|
| Default `react` mode, authenticated path tour | 94 | **1,101** | 93 page-navigation requests, 825 `/ui/*` BFF calls, 95 `/static/i18n/*`, 57 `/api/v2/*`, 31 `/auth/*` FAB iframe assets from `/security/users` |
| Default `react` mode, FAB login flow itself | 1 | **51** | `/`, `/auth/login/`, `/auth/static/*`, `/static/i18n/*`, `/ui/config` |
| Default `react` mode, unauthenticated `/` load | 1 | **42** | SPA bootstrap, `/ui/config`, FAB login page and assets, i18n bundles |
| `rust` mode (SSR only; no dx client assets in the host build) | 94 | **31** | all `/auth/*` from the login page and the `/security/users` FAB iframe; 0 page/API proxy calls |

The default React tour had zero route errors. Key observed facts:

- **All 34 `/ui/*` API patterns** in `UI_API_PATTERNS` are serviced by Python when reached (32
  through `route_60` → proxy; `/ui/auth/me` GET and `/ui/auth/token` POST have exact native
  handlers ahead of the catch-all, but other methods on those paths proxy). 22 of the 34 patterns
  were exercised by the parity manifest route set (the other 12 are plugin/partition/execution
  specific BFF endpoints). Every `/dags`, `/runs`, `/tasks`, `/assets`, `/pools`, `/connections`,
  `/variables`, `/configs`, `/plugins`, `/providers`, `/dag_bundles`, `/events`, `/deadlines`,
  `/xcoms`, `/required_actions`, `/settings`, `/security` page load also proxies its document
  shell in `react` mode.
- 57 `/api/v2/*` calls still proxied in the default React UI: 28 unmapped mapped-task-instance
  detail reads (`.../taskInstances/{task_id}/{map_index}`), 4 XCom detail reads with
  `deserialize=true`/`stringify=false`, 3 `/api/v2/plugins/importErrors`, 2
  `/api/v2/dagBundles/{name}` + `/files`, and 20 list queries carrying keys absent from the
  native allow-lists (`cursor`, `task_group_id`, `exclude_internal_keys`, etc.).
- In `react` mode, `/ui` (the shell route) and `/static/*` assets are served natively from
  `RUST_UI_DIST`; `/ui/dags` etc. are proxied. `/static/i18n/languages.json` and
  `/static/i18n/locales/*` are always proxied (`airflow_ui.rs:289-290`); 95 calls in the tour.

### 1.2 API harness scripts

The self-contained API harness scripts were run against the host build (each script creates its own
isolated network/containers on ports 189xx). Scripts that assume the shared `airflow-original`
compose project were not run concurrently with that active stack; their route shapes were covered
by these scripts and by the targeted probes in §1.3.

| Script | Result |
|---|---|
| `harness/api/token.sh` | 858 answers byte-identical, **251 fallback-log lines excluding `/api/v2/version`**; 147 of 147 UI server-function refusals identical (front door in `rust` UI mode) |
| `harness/api/simple-auth.sh` | `no-teams`: 35 answers, **13 fallback lines**; `roles`: 196, **14**; `roles-with-teams`: 196, **148**; `teams` (`multi_team=true`): 35, **38**; `all-admins`: 35, **13**; `all-admins-api`: 99, **2** (counts across both probe directions); `ui-roles` (`rust` front door): 116 of 116 server-function answers match 3.4.0's |
| `harness/api/dag-details.sh` | 2 answers identical, **0 fallbacks** on `/details` (script fails if the route proxies) |

The `roles-with-teams` (148) and `teams` (38) counts are the `without_team_rows` and
`without_native_data` middleware, respectively. The updated script also runs `ui-anonymous`
(anonymous-admin server-function parity in `rust` mode); it is separate from the fallback counts. The `token.sh` 251 fallbacks are mostly invalid or
expired credentials hitting routes whose `require_unfiltered`/`readable` precheck proxies before
the native auth check runs.

### 1.3 Targeted API probes on the default-mode front door

All 34 sequential probes and their log outcome (baseline 26 logged a proxy line; `/execution/health` is now native in the in-process router, leaving 25 in the current tree):

| # | Probe | Status | Logged? | Why |
|---:|---|---:|---|---|
| 1 | `GET /api/v2/version` | 200 | no | native |
| 2 | `POST /api/v2/version` | 405 | yes | method `.fallback(original::proxy)`; reference answers 405 |
| 3 | `GET /api/v2/no-such-route` | 404 | no | `original::api_catch_all` answers unknown GET `/api/*` natively |
| 4 | `GET /api/v2/plugins/importErrors` | 200 | yes | no route; catch-all `route_113` |
| 5 | `GET /api/v2/dagBundles/ui_parity` | 200 | yes | no route; catch-all `route_113` |
| 6 | `GET .../taskInstances/mapped_task/1` | 200 | yes | no route; catch-all `route_113` |
| 7 | `GET /execution/health` | 200 | no (baseline yes) | native in-process Execution API; baseline before A1 went through catch-all `route_113` |
| 8 | `GET /auth/users/list/` | 302 | yes | FAB page; catch-all `route_113` |
| 9 | `GET /some/unknown/page` | 200 | yes | catch-all `route_113` (React SPA) |
| 10 | `GET /dags` | 200 | yes | React page document; catch-all `route_113` |
| 11 | `GET /ui` | 200 | no | React dist shell served natively |
| 12 | `GET /ui/dags` | 200 | yes | `/ui/*` API pattern |
| 13 | `GET /ui/does/not/exist` | 200 | no | React SPA shell index from dist |
| 14 | `GET /static/i18n/languages.json` | 200 | yes | dynamic translation path |
| 15 | `GET /static/pin_32.png` | 200 | no | native static file |
| 16 | `GET .../logs/1?token=abc` | 400 | yes | `?token` in `logs::supported` |
| 17 | `GET .../logs/1?map_index=-1` | 200 | no | native log read with supported scope |
| 18 | `GET .../externalLogUrl/1?map_index=-1` | 400 | yes | scope param in `has_scope_param` |
| 19 | `GET .../mapped_task/1/dependencies` | 200 | no | native dependencies path |
| 20 | `GET .../extract/dependencies?map_index=-1` | 200 | yes | scope param in `dependencies::supported` |
| 21 | `GET .../taskInstances?cursor=&limit=50` | 200 | yes | `needs_reference` (`cursor` not in `APPLIED_KEYS`) |
| 22 | `GET .../xcomEntries/return_value?deserialize=true` | 200 | yes | SDK stringifier query |
| 23 | `POST .../clear` with `{"dry_run":true}` | 200 | yes | `clear_run_supported` declines dry-run |
| 24 | `POST .../clear` with `{"bogus":1}` | 422 | yes | malformed body safety net |
| 25 | `POST .../clearPartitions` with `{"bogus":1}` | 422 | yes | malformed/unsupported partition shape |
| 26 | `POST /api/v2/backfills` with `{"bogus":1}` | 422 | yes | malformed body safety net |
| 27 | `GET /api/v2/dagStats?limit=1` | 200 | yes | unknown query key |
| 28 | `GET /api/v2/dags?paused=true` | 200 | yes | unknown filter key |
| 29 | `GET /auth/token` under FAB | 404 | yes | `simple_auth_native()` false |
| 30 | `POST /api/v2/connections` with `"port":8080` | 201 | **yes** | `port` omitted from allowed key list, see §2.2 |
| 31 | `POST /api/v2/connections` without `port` | 201 | no | native write |
| 32 | `POST /api/v2/pools` with `slots=-2` | 422 | yes | validation decline |
| 33 | `POST /api/v2/pools` with `team_name` | 422 | yes | team field decline |
| 34 | `PATCH /api/v2/variables/...?update_mask=value` | 200 | yes | `update_mask` declined |

Count: **26 of 34 probes logged a proxy line**. Separately, native child-path checks `GET /api/v2/plugins` (200), `GET /api/v2/providers` (200), `GET /api/v2/config` (403 with default `expose_config=false`) and `GET .../links` (200) produced no proxy-log line because they answered natively (the first, second and links calls spawned the metadata/extra-links Python children; see §2.1).

`GET /api/v2/plugins`, `/providers`, and the links route returned their native responses while
spawning `metadata_child.py` / `extra_links_child.py`; those spawns do not appear in
`RUST_FALLBACK_LOG`.

## 2. Inventory: api-server front door

### 2.1 Process, proxy transport, middleware and helpers

| File:line | Component / route | Exact trigger | Why / reference | Class |
|---|---|---|---|---:|
| `crates/airflow-api-server/src/main.rs:18`; `original.rs:76-120` (spawn `83-93`) | `Original::start` at process startup | **Unconditional** at api-server startup; command from `RUST_ORIGINAL_COMMAND` (`docker-compose.yaml:39`: `python3.13 -m airflow api-server --port {port}`) or default `sh scripts/run-original-stack.sh {port}` (`original.rs:15,20-34`) | The fallback API server for every proxy route; a full Python api-server runs for the process lifetime even when zero requests proxy. Not recorded by `RUST_FALLBACK_LOG`; child inherits no fallback log (`original.rs:88`) | **(a)** |
| `original.rs:158-184` | `api_catch_all` inside `proxy` | GET `/api/v1` or `/api/v1/*` -> native 404 message; GET `/api/*` whose path is not in `api_routes::known` -> native 404 `API route not found`; never reaches Python | Reference catch-all compatibility (`core_api/app.py:211-224`); keeps unknown GET API probes off Python | safety net (no proxy) |
| `original.rs:236-304` (log `250-252`, body cap `188,253`) | `original::proxy` | Used by every call site below; logs `METHOD target` before forwarding; 16 MiB cap; loopback `Location` rewrites (`197-217`) | Single proxy transport; `RUST_FALLBACK_LOG` counts only calls into this function (+ CLI fallback) | transport |
| `units/mod.rs:33-36` | `sent_to_original` kill switches | Env `RUST_ORIGINAL_UNIT_<UNIT>=original`; 105 handler checks across `AIRFLOW_DAGS` (54), `AIRFLOW_CONN` (15), `AIRFLOW_OPS` (13), `AIRFLOW_ASSETS` (12), `AIRFLOW_FAB` (6), `AIRFLOW_CONFIG` (2), `AIRFLOW_VERSION` (1), `AIRFLOW_DB` (1), `AIRFLOW_METADATA` (1) | Developer debug valve used by harness replay; no production path sets it | **(c)** |
| `units/mod.rs:41-51` (`48`) | `dags_or_proxy` | `airflow_dags::needs_reference(route, query)` true: any query key outside the native allow-list for 8 routes (`dag_list.rs:314-340`): `/dags` (`limit,offset,order_by`), `/dagStats` (`dag_ids`), `/dagWarnings` (`limit,offset,order_by,dag_id,warning_type`), `/dags/{dag}/dagRuns` (`APPLIED_KEYS`, no `cursor`), `.../taskInstances` (`APPLIED_KEYS`, no `cursor`/`task_group_id`), `.../listMapped` (`limit,offset,order_by`), `.../dagVersions` (`limit,offset,order_by`), `.../xcomEntries` (`limit,offset` only) | Never silently drop a filter/index the native query cannot apply; default React UI uses `cursor`/`task_group_id`/`exclude_internal_keys`, so this fires on default UI pages | **(a)** for UI-used keys; **(b)** for other filters |
| `units/mod.rs:124-135` (`133`) | `without_team_rows` middleware | `multi_team=false`, `SimpleAuthManager` enabled, path starts `/api/v2/`, authenticated token is a Simple user, and `airflow_fab::authorize::team_restricted(&user)` true (non-admin while the `team` table has any row; `authorize.rs:285-298`; team-check DB error treated as restricted via `unwrap_or(true)` at `131`) | Native list queries have no team column filter; simple-auth team rows need reference filtering | **(b)** (Simple auth with teams; `roles-with-teams` measured 148) |
| `units/mod.rs:141-155` (`154`) | `without_native_data` middleware | `[core] multi_team=true`: everything except `/ui` (excluding `/ui/auth/*`) and `/static/*` goes to the proxy; in `rust` mode `/ui/api/*` returns native 404 instead of proxying (`147-149`) | Native auth is FAB without teams; ADR-117 update: deny-by-default covers new routes; FAB+multi_team is unsupported upstream (Simple/Keycloak only) | **(b)** (measured `teams` case 38; in-flight `ui-multi-team-native`) |
| `units/mod.rs:482-496` (`495`) | `require_all_dags` / `require_unfiltered` | Caller has no global `can_read Dags` permission (or lacks the extra view `All Import Errors` / `All Audit Logs`); includes missing/invalid/expired tokens because this precheck runs before handler auth | The reference `readable_*` filters and per-file Dag checks exist only for restricted callers; native answers would leak rows | **(a)** for restricted roles/invalid credentials; measured in `token.sh` (251/858) and Viewer probes |
| `units/mod.rs:482`; `1219-1221`; `airflow_ui.rs:434-505` (`505`) | router catch-all `route_113` -> `page_or_proxy` final proxy | Every unmatched path not handled as an owned `rust`-mode page: unknown `/execution/*` paths (known Execution API routes are mounted in-process; `multi_team` still guards all `/execution/*`), FAB HTML `/auth/*`, root page URLs in default `react` mode, rust-mode unowned paths, rust-mode owned pages when `supported` is false | Global fallback for anything not native; ADR-109 route families, ADR-115 default react mode, ADR-106 FAB login page | **(a)** default react pages + FAB pages; **(b)** multi_team / rust-mode unsupported; **(c)** unknown paths (including unknown `/execution/*`) |
| `units/mod.rs:159-384` | 89 `.fallback(original::proxy)` method fallbacks | Any HTTP method not registered on a route (e.g. `POST /api/v2/version`) -> proxy; also carries unported OpenAPI methods listed in §2.4 | Axum method fallback preserves reference method/validation answers; mostly safety net, but some valid OpenAPI methods are here | **(c)** generally; **(a)/(b)** for unported methods listed in §2.4 |
| `units/mod.rs:1092-1094` (`1093`) | `route_60` `/ui/{*path}` | `airflow_ui::api_path(&path)` true: one of 34 patterns in `airflow_ui.rs:153-188` | React UI BFF endpoints remain Python (ADR-118: each Rust UI page ports its own endpoints into `airflow-api-core` under `/ui/api/*`) | **(a)** in default react mode; measured 825 tour calls, 22 patterns hit |
| `airflow_ui.rs:153-188`; `190-201` | `UI_API_PATTERNS` matcher | 34 path patterns listed in §2.5 | Same as above | **(a)** |
| `airflow_ui.rs:206-228` (`241` in `ui_or_proxy_with`) | `ui_or_proxy` for `/ui` and non-API `/ui/*` | In `rust` mode, `!supported` (`multi_team=true`) -> proxy; otherwise renders Dioxus router or redirects login; in `react` mode delegates to `dist()` branch below | ADR-117 capability gate | **(b)** multi_team |
| `airflow_ui.rs:238-255` (`253`) | `ui_or_proxy_with` react branch | `mode=react` and `RUST_UI_DIST` unset/missing (`dist()` `None`, `airflow_ui.rs:29-34`) -> proxy `/ui` shell | Default image sets `RUST_UI_DIST=/opt/airflow/ui-dist` (`docker-compose.yaml:40`); only a broken/unpackaged deployment proxies | **(b)/(c)** config |
| `airflow_ui.rs:275-296` (`290`, `294`) | `/static/*` via `route_61` | `dynamic_translation_path`: `i18n/languages.json` or `i18n/locales/*` -> **always** proxy (`290`); otherwise `RUST_UI_DIST` missing -> proxy all static (`294`), present -> native `static_file` (404 if missing, no proxy) | Translation bundles merge plugin locales in Python (ADR-112/116); dist absence is a deployment config error | **(a)** for i18n paths (95 tour calls); **(b)** dist missing |
| `airflow_ui.rs:477-505` (`505`) | `page_or_proxy_with` final proxy | Reached for all non-owned/non-rust-mode page paths, FAB pages, unknown `/execution/*` paths, other unknown paths; in `rust` mode an owned GET with no user redirects login only when `supported` (`491-493`); with a user it renders only if `supported && capability_allowed && router` (`496-501`). `capability_allowed` requires mode `rust`, GET, `route_ownership::owned`, and `supported` (`448-451`) | Global SPA/FAB fallback; ADR-115 default react, ADR-117 capability fallback; SimpleAuth roles now authorize UI server functions natively | **(a)** default react pages + FAB; **(b)** multi_team / rust-mode unsupported; **(c)** unknown paths (including unknown `/execution/*`) |
| `airflow_ui.rs:508-522` (`520`) | `/ui/api/{*path}` via `route_111` (`any`) | In `react` mode, GET/HEAD -> `ui_or_proxy` SPA shell (`517-518`); any other method -> proxy (`520`); in `rust` mode known server fn renders, unknown native 404 (`511-515`) | Upstream has no `/ui/api` namespace in react mode; keeps the shell for GET and proxies odd methods | **(c)** safety net |
| `airflow_ui.rs:526-537` (`536`) | `/static/rust-ui/*` in react mode | Mode react calls `static_or_proxy` with `rust-ui/{path}`; with `RUST_UI_DIST` present this is a native 404 unless an odd file exists; missing dist falls to proxy (`294`) | Rust UI namespace absent in React mode | **(c)** / **(b)** dist missing |
| `units/simple_auth.rs:70-82` (`81`) | `POST /auth/token` and `/auth/token/cli` under SimpleAuth | `credentials(&headers,&body,cli)` returns `None` (non-JSON or wrong content type, missing/extra fields, non-string fields, malformed form) -> proxy with original body | Reference pydantic error text for malformed login bodies; valid SimpleAuth logins are native (`airflow_auth::simple`) | **(c)** safety net |
| `units/mod.rs:403-411` (`404`, `411`) | `GET /api/v2/config` and `/config/section/{s}/option/{o}` | `airflow_api_core::config::expose_config()` true (`[api] expose_config=true` or `non-sensitive-only`) or kill switch | Full config includes provider-installed options and Python masking; default false answers native 403 | **(b)** config; ADR map config note |
| `units/mod.rs:2041-2050` (`2042`, `2049`) | `GET /api/v2/plugins`, `/providers` (`route_104/105`) | kill switch or `!metadata_native()` (`RUST_API_METADATA_CHILD` unset) -> proxy; invalid `limit`/`offset` query (`metadata_params` returns `None`) -> proxy | Metadata child is optional in dev; invalid pydantic query handled by reference | **(b)** child unset; **(c)** invalid query |
| `airflow-dags/src/metadata.rs:33-69` (spawn `37-45`) | metadata child from `/api/v2/{plugins,providers}`, Dioxus server fns `/ui/api/plugins`, `/ui/api/admin/{configs,plugins,plugin-import-errors,providers}`, `/ui/api/connections/hook_meta`, `/ui/api/connections/test`, and dashboard plugin import errors (`airflow-api-core/src/ui/dashboard.rs:257-264`). React `/ui/connections/hook_meta` goes through `route_60` proxy instead when mode is `react` | `RUST_API_METADATA_CHILD` set (default compose: `python3.13 /opt/airflow/scripts/metadata_child.py`, `docker-compose.yaml:105`); one `sh -c` Python process per request | Plugin/provider/config/hook metadata is Python-defined (`plugins_manager`, `ProvidersManager`, `HookMetaService`, provider hooks); ADR-100. Measured `/api/v2/plugins` and `/providers` 200 via child with no proxy log | **(a)** Python child in default deployment; not in fallback log |
| `units/mod.rs:1826-1839` (`1828`); `airflow-dags/src/extra_links.rs:19-21,124-171` | `GET .../links`; also Dioxus extra-links server fn (`airflow-api-core/src/ui/detail.rs:324-349`) | Route proxies if kill switch or `!extra_links_native()` (`RUST_API_CHILD` unset); when set (compose line 104), handler spawns one Python child per request (`extra_links.rs:137-156`) | Operator `task.extra_links`/`get_extra_links` is Python operator code; ADR-095. Measured links request 200 via child with no proxy log | **(a)** child in default deployment; **(b)** child unset proxy; **(c)** invalid query |

### 2.2 Conditional API route fallbacks (non-kill-switch)

File paths below are `crates/airflow-api-server/src/units/mod.rs` unless stated otherwise. Every
handler also has the `sent_to_original` kill-switch check listed in §2.1 (category c).

| Route / handler (line) | Proxy line(s) | Exact non-kill-switch trigger | Why / reference | Class |
|---|---:|---|---|---:|
| `GET /api/v2/config` `route_2` (402-408) | 404 | `expose_config()` true | See §2.1 | **(b)** |
| `GET /api/v2/config/section/{section}/option/{option}` `route_3` (409-423) | 411 | `expose_config()` true | See §2.1 | **(b)** |
| `GET /api/v2/dagSources/{dag_id}` `route_4` (424-442) | 495 via `require_all_dags` | Caller lacks global `DAGs` read | Reference `readable_*` per-file Dag redaction | **(a)** restricted caller |
| `GET /api/v2/dags/{dag_id}/details` `route_7` (467-477) | 469 | Kill switch only | No restricted-caller precheck in this handler (contrast `route_4`/`route_21`) | **(c)** |
| `GET /api/v2/dagStats` `route_8` (498-508) | 495; 48 | Caller lacks global DAGs read; unsupported query key | Same; `needs_reference` | **(a)** restricted/UI; **(b)** other keys |
| `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` `route_9` (509-532) | 511; 522; 48 | kill switch; `dag_id == "~"` and caller lacks `reads_everything`; any key outside task-instance `APPLIED_KEYS` (e.g. `cursor`, `task_group_id`) | Readable-Dag wildcard filter; never drop a query key; default React `/task_instances` and TI lists use `cursor`/`task_group_id` | **(a)** default UI cursor/group queries; **(b)** other keys; restricted caller |
| `GET .../taskInstances/{task_id}/xcomEntries` `route_14` (593-614) | 595; 604; 48 | kill switch; `dag_id == "~"` and not `reads_everything`; query key outside `limit,offset` (React sends `exclude_internal_keys`) | Readable-Dag wildcard; XCom list has no native ordering/extra keys | **(a)** default React global XCom list; **(b)** other |
| `GET /api/v2/dags/{dag_id}/dagRuns` `route_15` (615-627) | 617; 623; 48 | kill switch; `dag_id == "~"` non-global; query key outside `dag_runs::APPLIED_KEYS` (React sends `cursor`) | Readable-Dag wildcard; filter preservation | **(a)** default React global Dag runs; **(b)** other keys |
| `GET /api/v2/dags/{dag_id}/dagVersions` `route_19` (670-688) | 672; 678; 48 | kill switch; `dag_id == "~"` non-global; query key outside `limit,offset,order_by` | Same | **(a)** restricted; **(b)** other keys |
| `GET /api/v2/dags` `route_21` (704-714) | 706; 495; 48 | kill switch; caller lacks global DAGs read; query key outside `limit,offset,order_by` | List readable filtering; filter preservation | **(a)** restricted / unsupported UI filters (`paused=true` etc.); **(b)** other |
| `GET /api/v2/dagTags` `route_25` (751-761) | 753; 495 | kill switch; caller lacks global DAGs read | Tag rows scoped to readable Dags | **(a)** restricted |
| `GET /api/v2/dagBundles` `route_26` (762-772) | 764; 495 (`All Import Errors`) | kill switch; caller lacks global DAGs read **or** extra `All Import Errors` view | Unfiltered bundle list needs both views | **(a)** restricted |
| `GET /api/v2/importErrors` `route_30` (794-804) | 796; 495 (`All Import Errors`) | kill switch; caller lacks global DAGs read or All Import Errors | Import-error rows without a readable Dag need the All view | **(a)** restricted |
| `GET /api/v2/eventLogs` `route_31` (805-815) | 807; 495 (`All Audit Logs`) | kill switch; caller lacks global DAGs read or All Audit Logs | Audit rows without readable Dag need All Audit Logs | **(a)** restricted |
| `GET /api/v2/assets` `route_33` (823-833) | 825; 495 | kill switch; caller lacks global DAGs read | Asset list can expose unreadable Dags | **(a)** restricted |
| `GET /api/v2/backfills` `route_38` (877-887) | 879; 495 | kill switch; caller lacks global DAGs read | Backfill list filtered by readable Dags | **(a)** restricted |
| `GET /api/v2/dagWarnings` `route_62` (1122-1132) | 1124; 495; 48 | kill switch; caller lacks global DAGs read; query key outside `limit,offset,order_by,dag_id,warning_type` | Readable-Dag filtering; filter preservation | **(a)** restricted; **(b)** other keys |
| `GET .../hitlDetails` `route_67` (1195-1222) | 1197; 1208 | kill switch; `dag_id == "~"` and not `reads_all_dags` | Reference readable-Dag HITL filter | **(a)** restricted wildcard list |
| `GET .../xcomEntries/{*xcom_key}` `route_66` (1165-1194) | 1167; 1181 | kill switch; query `deserialize` or `stringify` has Python-truthy value (`true/True/1/on/yes`) | SDK XCom serializer/stringifier not ported; default React XCom detail tab sends `deserialize=true&stringify=false` (4 tour calls). Invalid values stay on the native path | **(a)** default UI; **(b)** API option |
| `GET .../logs/{try_number}` `route_76` (1343-1373) | 1345; 1364 via `logs::supported` (`airflow-dags/src/logs.rs:340-396`; `config_supported` `295-303`) | `logs::supported` false when: query has `token`; `!config_supported()` (`remote_logging` truthy, `logging_config_class` set, `interleave_timestamp_parser` set, `task_log_reader` not `task`, invalid served-log config `served_logs::config_valid`, including invalid `worker_log_server_port` or `trigger_log_server_port`/deprecated `triggerer_log_server_port`); DB unavailable; state `running` with executor not Local/Celery (or `multi_team`); missing/unsupported log-template filename or template render failure | ADR-073: local finished logs, worker log server (#162) and triggerer log server (`4ca98d7b`) native (`served_logs.rs`; trigger `.trigger.<job>.log` suffix and missing triggerer-job fallback to worker in `logs.rs:791-829`); token input (native PR3b in flight), remote/custom logging configs and custom Jinja templates not native | **(b)** remote/custom logging/templates; **(a)** `?token` download/stream paths per in-flight PR3b; **(c)** DB outage |
| `GET .../externalLogUrl/{try_number}` `route_77` (1374-1393) | 1376; 1381 | kill switch; `!logs::external_supported()` (`remote_logging` truthy, `logs.rs:485-488`) **or** `logs::has_scope_param(query)` (`region_id`, `region_index`, `map_index` present, `logs.rs:333-337`) | Remote log handler owns external link; scoped mapped/regional coordinates need resolver (externalLogUrl in-flight PR4) | **(b)** remote logging / mapped-region query |
| `GET .../dependencies` `route_78` (1394-1423) | 1396; 1414 via `dependencies::supported` (`dependencies.rs:186-229`) | Supported false when: scope param present; DB unavailable; `info.region_id != SENTINEL` (dynamic region row); state scheduled with future logical date (reason string uses current clock); pool has `team_name`; serialized version missing; task absent or `dag_view` rejects `end_date`, `max_active_tis_per_dag*`, task/DAG `end_date`; serialized parse/unsupported shape | ADR-074: only basic scheduled deps ported; time/team/region/unmodeled fields delegated | **(b)** dynamic regions/team pools/future runs; **(c)** unmodeled serialized fields |
| `GET .../{map_index}/dependencies` `route_79` (1424-1458) | 1426; 1449 via `dependencies::supported` | Same with `map_index` from path (non-integer `map_index` stays native via `_ => true`) | Same | **(b)/ (c)** |
| `GET /api/v2/assets/events` `route_89` (1589-1601) | 1591; 1597 | kill switch; `!asset_events_supported(query)` (key outside 17 allowed or invalid UUID/date value, `airflow-assets/src/upstream_events.rs:392-431`) or caller lacks global DAGs read | Asset events readable-Dag scope and query validation | **(a)** restricted caller; **(c)** malformed/unknown query |
| `GET .../upstreamAssetEvents` `route_88` (1568-1588) | 1570; 1576 | kill switch; caller lacks `reads_all_dags` | Narrowing to readable Dags is reference-only | **(a)** restricted caller |
| `GET /api/v2/importErrors/{import_error_id}` `route_90` (1602-1617) | 1604; 1608 | kill switch; caller lacks global DAGs read | Per-file Dag readability | **(a)** restricted caller |
| `GET /api/v2/eventLogs/{event_log_id}` `route_91` (1618-1632) | 1620; via 495 All Audit Logs | kill switch; caller lacks global DAGs read or All Audit Logs | Same | **(a)** restricted caller |
| `POST .../dagRuns/{run}/clear` `route_92` (1647-1683) | 1649; 1674 via `clear_run_supported` (`clear.rs:1034-1096`) | Supported false when: body not object; keys outside `dry_run,only_failed,only_new,run_on_latest_version,note`; `dry_run` missing or not explicit `false` (`1048`); `only_failed`/`only_new` true/non-bool; `run_on_latest_version` true/non-bool; `note` non-string/non-null; DB pool unavailable (`1068-1070`); run's serialized Dag has a `_needs_expansion` task (`1085-1095`) | ADR-082: native common clear only; dry-run/flags/mapped clear deferred; malformed bodies reference pydantic | **(b)** valid flags/options/mapped; **(c)** malformed/unsupported shape |
| `POST /api/v2/dags/{dag_id}/clearDagRuns` `route_93` (1684-1715) | 1686; 1706 via `bulk_clear_supported` (`clear.rs:1192-...`) | Same family: body keys outside allowed, partition fields present, `dry_run` not false, flags not false/null, mapped expansion in addressed runs, DB unavailable | ADR-083 common bulk clear; mapped/partition shapes fallback | **(b)** valid options/mapped; **(c)** malformed |
| `POST /api/v2/dags/{dag_id}/clearPartitions` `route_99` (1776-1803) | 1778; 1794 via `clear_partitions_supported` (`clear.rs:1596-1643`) | Not exactly one of `run_id` / `partition_key` / date window (`partition_date_start|end` RFC3339), or unknown key, or invalid field types, or invalid date string | ADR-093 common partition clear only; invalid shapes keep reference 422 | **(c)** malformed/unsupported shape |
| `GET .../dagVersions/diff` `route_100` (1804-1824) | 1806; 1821 | query has two positive in-range version numbers and `unavailable_native(dag_id, base, target)` true (`dag_version_diff.rs:191-213`): a stored `serialized_dag` row exists with `data_compressed` set and `data` null (`Err(())`), or its parsed data has `__version == 1` or non-null `client_defaults` (`unsupported_shape`, `345-...`) | Native diff covers current serialized shapes; ADR-094/105 leave legacy v1/client_defaults and compressed rows to reference. Missing serialized rows yield native 404; canonicalization `Unsupported` yields native 501 (`airflow_dags.rs:922`), not proxy | **(c)** legacy/unsupported stored payload |
| `GET .../links` `route_101` (1826-1839) | 1828 | kill switch; `!extra_links_native()` (`RUST_API_CHILD` unset) | With child configured handler uses Python child (see §2.1); unset proxies full route | **(b)** child unset; **(a)** child spawn |
| `POST /api/v2/backfills` `route_102` (1860-1910) | 1862; 1880; 1890 | kill switch; `parse_create_backfill` rejects body (malformed/unknown fields/timetable shape); `create_backfill` returns `Unsupported` (timetable not representable, missing Dag data, unsupported serialized shape) | ADR-096 native common create; complex timetable/malformed shapes reference | **(c)** malformed/unsupported; **(b)** unsupported timetable shape |
| `POST /api/v2/backfills/dry_run` `route_103` (1913-1948) | 1915; 1932; 1940 | Same parse/Unsupported on dry-run path | Same | **(c)/(b)** |
| `POST /api/v2/pools` `route_40` (900-909) | 902; 906 (`handle_write` Err) | Kill switch; body >1MiB/unreadable -> proxy empty body; non-JSON/non-object; keys outside `name,slots,description,include_deferred,team_name`; missing/non-string/blank/>256 `name`; non-null `team_name`; missing/non-integer/<-1 `slots`; invalid `description`/`include_deferred`; existing pool; insert DB error | Writes declined to reference for validation/constraint/team shapes (`airflow_conn.rs:194-201,561-609`); valid non-team creates are native | **(b)** team_name; **(c)** malformed/validation/duplicate |
| `PATCH /api/v2/pools/{pool_name}` `route_49` (993-1003) | 995; 1000 | Kill switch; `update_mask` query present; pool name `default_pool`; keys outside `pool,slots,description,include_deferred,team_name`; missing/non-string `pool`; body `pool` mismatch -> **native 400** (not proxy); missing/invalid `slots`/`include_deferred`; invalid `description`; non-null `team_name`; DB update error | ADR/common write subset; masked PATCH/default pool/team field/validation deferred (`airflow_conn.rs:486-559`) | **(b)** update_mask/default_pool/team_name; **(c)** malformed |
| `DELETE /api/v2/pools/{pool_name}` `route_41` (910-920) | 912; 917 | Kill switch; `Err` branch is unreachable for DELETE because `handle_write` handles all DELETE cases before body parsing and returns native 400 default_pool / 404 / 204 (`airflow_conn.rs:160-192`) | Defensive arm only | **(c)** dormant |
| `POST /api/v2/variables` `route_43` (929-938) | 931; 935 | Kill switch; body size/parse; keys outside `key,value,description,team_name`; non-string `key`/`value`; key >250 or whitespace-only; non-null `team_name`; invalid `description`; DB existence/insert error (duplicate returns native 409) | Variable write validation/masking; non-string value stringification omitted (`airflow_conn.rs:404-484`) | **(b)** team_name; **(c)** validation/parse |
| `PATCH /api/v2/variables/{*variable_key}` `route_44` (939-949) | 941; 946 | Same validation as POST plus `?update_mask` present; mismatched body key returns native 400 | `update_mask` deferred; validation reference parity | **(b)** update_mask/team_name; **(c)** validation |
| `DELETE /api/v2/variables/{*variable_key}` `route_45` (950-961) | 952; 958 | Kill switch; `Err` branch unreachable for DELETE (native deletion branch `airflow_conn.rs:160-180`) | Defensive arm only | **(c)** dormant |
| `POST /api/v2/connections` `route_46` (962-971) | 964; 968 | Kill switch; body size/parse; **keys outside allow-list which omits `port`** (`airflow_conn.rs:311-326` while parser reads `port` at `354-360`); invalid `connection_id` length/charset; missing/non-string `conn_type`; invalid optional field types; non-object/non-empty `extra`; non-null `team_name`; connection already exists; DB errors | Connection write limited to no-port simple bodies; valid bodies with `port` fall back (measured: with `port` logged, without `port` native) | **(a)** valid write with `port` (default UI/API commonly sends port); **(b)** team_name; **(c)** malformed/duplicate |
| `PATCH /api/v2/connections/{*connection_id}` `route_50` (1004-1016) | 1006; 1013 | Kill switch; `?update_mask` present; **allow-list omits `port`** (`airflow_conn.rs:212-227` while parser reads it `261-268`); unknown keys; missing/non-string `connection_id`/`conn_type`; body id mismatch -> native 400; field/extra validation; non-null `team_name`; missing connection -> native 404; DB errors | Same as POST plus masked updates | **(a)** port; **(b)** update_mask/team_name; **(c)** malformed |
| `GET /api/v2/connections/{*connection_id}` `route_47` (972-979) | 974 | Kill switch only in this handler; **note the wildcard also captures the valid OpenAPI operation `GET /connections/enqueue-test`** (see §2.4). `/connections/defaults` and `/connections/test` are POST-only in OpenAPI | Native connection read; route precedence gap not a fallback | kill only (c); wildcard capture noted |
| `DELETE /api/v2/connections/{*connection_id}` `route_48` (980-992) | 982; 989 | Kill switch; `Err` branch unreachable for DELETE (native `151-159`) | Defensive arm only | **(c)** dormant |
| `POST /auth/token` `route_51` (1017-1031) | 1019 | Kill switch; simple auth delegates to `simple_auth::handle_token` which proxies malformed bodies (`simple_auth.rs:81`) | FAB login native; Simple malformed body parity | **(c)** |
| `POST /auth/token/cli` `route_115` (1039-1045) | 1041 | `!simple_auth_native()` = auth manager not Simple or `AIRFLOW_FAB` kill switch | These three routes belong to SimpleAuthManager; under FAB they proxy reference 404/behavior | **(b)** non-Simple auth; measured GET `/auth/token` 404 proxied |
| `GET /auth/token` `route_114` (1032-1038) | 1034 | Same `!simple_auth_native()` | Same | **(b)** |
| `GET /auth/token/login` `route_116` (1046-1052) | 1048 | Same `!simple_auth_native()` | Same | **(b)** |
| `GET /api/v2/auth/login` `route_52` (1053-1059), `/logout` `route_53` (1060-1066), `/ui/auth/me` `route_57` (1067-1073), `/ui/auth/token` `route_58` (1074-1080) | 1055, 1062, 1069, 1076 | Kill switches (`AIRFLOW_FAB`) only; handler is native for FAB and Simple | ADR-064/106 | **(c)** |
| `GET /api/v2/plugins` `route_104` (2070-2072), `/providers` `route_105` (2074-2076) | via `metadata_route` 2042/2049 | See metadata child rows | ADR-100 | **(a)** child; **(b)** child unset; **(c)** invalid query |
| `PUT /api/v2/parseDagFile/{file_token}` `route_85` (1528-1539) | 1530 | Kill switch only; handler validates token/permissions native (ADR-076) | — | c kill |
| `POST /api/v2/assets/{asset_id}/materialize` `route_86` (1540-1551) | 1542 | Kill switch only | ADR-077 | c kill |
| `GET .../listMapped` `route_87` (1552-1566) | 1554; 48 | Kill switch; query key outside `limit,offset,order_by` | `needs_reference` | **(b)** query keys |
| `GET .../wait` `route_108` (2078-2092) | 2080 | Kill switch only; native NDJSON wait | ADR-102 | c kill |
| `PATCH .../taskGroupInstances/{group_id}` `route_109` (2093-2106), `.../dry_run` `route_110` (2108-2121); `PATCH .../taskInstances/{task_id}/dry_run` `route_106` (1985-1998), `/{map_index}/dry_run` `route_107` (2000-2013) | 2095, 2110, 1987, 2002 | Kill switch only; dry-run patch handlers native (ADR-101) | — | c kill |
| All other API routes: `version` (390), `monitor/health` (397), `dags/{id}` GET/PATCH (717/729), `favorite`/`unfavorite` (1135/1143), `clearTaskInstances` (741), `dagRuns` POST (630), `dagRuns/{run}` GET/PATCH/DELETE (642/657/1151), `dagRuns/{run}/clear` has conditional above, `hitlDetails` map_index / tries (1225/1240), state store GET/DELETE/PUT/PATCH/key (1255,1270,1285,1300,1315,1330), assets aliases/detail/queuedEvents/events (825,836,843,855,867), asset state-store (1461,1473,1485,1500,1515), eventLogs/importErrors/jobs (807,818,796,1619), dagWarnings conditional above, `dagVersions/{n}` (691), `details` (469), tasks (445/457), `eventLogs/{id}` (1620 via helper), backfills by id (1718/1730/1742/1754/1766), pools/connections/variables reads (775,782,789,923,974,890) | Each handler's kill-switch line in §2.1 | `sent_to_original(unit)` only inside handler (plus route method fallback if wrong method) | Native handlers with only debug kill switches | **(c)** |

### 2.3 Route registration index

`crates/airflow-api-server/src/units/mod.rs:157-386` registers 90 route entries. Every entry except
`/ui/api/{*path}` has `.fallback(original::proxy)`, so any unregistered method on the entry lands on
Python. The appendix lists all 90 routes with handler(s), handler proxy line(s), and fallback line.

### 2.4 OpenAPI coverage gaps routed to Python or shadowed

Comparing the pinned 3.4.0 OpenAPI (94 paths / 134 operations) with the router:

- **No route at all** (hits `route_113` and proxies to Python):
  - `GET /api/v2/dagBundles/{bundle_name}` and `/files` (React `/dag_bundles/*` pages call them; 2
    tour calls)
  - `GET|DELETE /api/v2/dags/{dag_id}/assets/queuedEvents` and
    `/assets/{asset_id}/queuedEvents`
  - `GET|PATCH /api/v2/dags/{dag_id}/dagRuns/{run}/taskInstances/{task_id}/{map_index}` (React mapped
    task tabs call GET; 28 tour calls)
  - `GET .../{map_index}/tries` and `.../{map_index}/tries/{task_try_number}`
  - `GET /api/v2/plugins/importErrors` (React Dashboard/Plugins calls it; 3 tour calls)
- **No native method** (hits a `.fallback(original::proxy)` on the matching route; valid reference
  operations still proxy): `POST /assets/events`; `POST /connections/{defaults,enqueue-test,test}`;
  `PATCH /connections`; `PATCH /dags`; `DELETE /dags/{dag_id}`; `PATCH /dags/{dag}/dagRuns`;
  `PATCH /dags/{dag}/dagRuns/{run}/taskInstances`; `DELETE .../taskInstances/{task_id}`;
  `POST .../taskInstances/{task_id}/xcomEntries`; `DELETE|PATCH .../xcomEntries/{key}`;
  `PATCH .../taskInstances/{task_id}/{map_index}/hitlDetails`; `POST .../dagRuns/list`;
  `POST .../taskInstances/list`; `PATCH /pools`; `PATCH /variables`;
  `DELETE /assets/{asset_id}/queuedEvents`.
- **Wildcard shadowing for valid operations** (not a Python handoff, but a parity risk found while
  checking the same table): `PATCH /api/v2/dags/bulk` matches `/dags/{dag_id}` `route_23`;
  `GET /api/v2/connections/enqueue-test` matches `/connections/{*connection_id}` `route_47`.
  (`/dagRuns/list` and `/taskInstances/list` are POST-only in OpenAPI; their POSTs hit the wildcard
  route's method fallback and proxy, as listed above.) These need explicit routes/ordering in a
  follow-up parity PR.

### 2.5 `/ui/*` API patterns proxied by `route_60`

`crates/airflow-api-server/src/units/airflow_ui.rs:153-188` (all class **(a)** in default `react`
mode; proxy line `units/mod.rs:1093`):

`assets` (154), `next_run_assets/{dag_id}` (155), `auth/menus` (156), `auth/me` (157),
`auth/token` (158), `backfills` (159), `calendar/{dag_id}` (160),
`calendar/{dag_id}/deadlines` (161), `config` (162), `connections/hook_meta` (163), `dags` (164),
`dags/timetable_types` (165), `dags/folders` (166), `dags/run_state_counts` (167),
`dags/recent_task_instance_state_counts` (168), `dags/{dag_id}/latest_run` (169),
`dags/{dag_id}/dagRuns/{dag_run_id}/stats` (170),
`dags/{dag_id}/dagRuns/{dag_run_id}/deadlines` (171),
`dags/{dag_id}/dagRuns/{dag_run_id}/execution` (172),
`dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs` (173),
`dags/{dag_id}/deadlineAlerts` (174), `dashboard/historical_metrics_data` (175),
`dashboard/dag_stats` (176), `dependencies` (177), `gantt/{dag_id}/{run_id}` (178),
`grid/structure/{dag_id}` (179), `grid/runs/{dag_id}` (180), `grid/ti_summaries/{dag_id}` (181),
`grid/loop/{dag_id}/{run_id}/{group_id}` (182), `grid/loop-history/{dag_id}/{group_id}` (183),
`partitioned_dag_runs` (184), `pending_partitioned_dag_run/{dag_id}` (185),
`structure/structure_data` (186), `teams` (187).

Note: `/ui/auth/me` and `/ui/auth/token` are matched by earlier explicit native routes (`route_57`,
`route_58`) before `route_60`; the patterns remain in `UI_API_PATTERNS` for reference route shapes
but since `route_60` is only invoked when no exact route matches, they are not proxied via this
list in practice. 22 of the 34 patterns were hit by the parity manifest tour.

## 3. Component-level Python dependencies

Sources: `Dockerfile:57-94`, `docker-compose.yaml:1-233`, `compose.reference.yaml`,
`compose.build.yaml`, `scripts/run-rust-*.sh`, `scripts/quickstart*.sh`, and the crate `main.rs`.
Host-development adapters (not the packaged image) also hand off to Python: `scripts/run-original-stack.sh`
brings up the reference Docker stack for `RUST_ORIGINAL_COMMAND` when unset, and
`scripts/run-rust-server.sh` defaults `RUST_API_CHILD` to `.venv` Python and
`RUST_API_METADATA_CHILD` to `docker compose exec` in the reference container.

| Component | Default process/binary | Python still required? (default deployment) | Where / boundary |
|---|---|---|---|
| **api-server** (`airflow-apiserver`) | `run-original-stack` Rust front door (`main.rs`); starts Python child at startup | **Yes, always**: (1) full Python `api-server --port {port}` child spawned unconditionally by `Original::start` (`main.rs:18`, `original.rs:76-120`, env `docker-compose.yaml:39`); (2) per-request Python metadata child (`docker-compose.yaml:105`, `metadata.rs:33-69`) for plugins/providers/hook metadata/config child and Rust UI plugin catalog/admin pages; (3) per-request Python extra-links child (`docker-compose.yaml:104`, `extra_links.rs:124-171`) for task links; (4) default `react` mode proxies page documents and `/ui/*` `/static/i18n` to the Python child; (5) known `/execution/*` routes are served natively by the in-process Execution API merged into `run-original-stack` (see Execution API row; unknown paths and `multi_team` still fall back) | Debt/fallback: **(a)**; ADR-073/074/095/100/106/115/117/118 |
| **scheduler** (`airflow-scheduler`) | `airflow-scheduler` Rust binary (`airflow-scheduler/src/main.rs`); compose command `/usr/local/bin/airflow-scheduler` | **Only for user executor callbacks**: `run_executor_callback` spawns `RUST_SCHEDULER_PYTHON` (default `python3.13`) with `scripts/executor_callback_child.py` (`airflow-scheduler/src/deadlines.rs:233-295`), invoked by `process_executor_callbacks` (`port.rs:459`). No Python daemon; scheduler loop, job row, queuing and Celery publish are Rust | Allowed task/Dag/plugin-callback interpreter boundary (same class as user callbacks); no fallback debt when no callback rows |
| **executor** | `crates/airflow-executor` is a library (`Cargo.toml` no `[[bin]]`); publishes Celery workload frames to Redis | **No** | Pure Rust; consumed by worker (`airflow-worker`) |
| **worker** (`airflow-worker`) | `airflow-worker` Rust binary (`airflow-worker/src/bin/airflow-worker.rs`); BRPOP slots + pidbox ping | **Yes per task**: one Python bridge process per task (`RUST_WORKER_PYTHON=python3.13`, compose line 51; spawn `airflow-worker.rs:219-240`); bridge validates workload and calls `BaseExecutor.run_workload` / task supervisor (`scripts/worker_bridge.py`). Without env, host harness launches a one-off `docker compose -p airflow-original ... run` container (`BRIDGE_PREFIX`, lines 15-30, spawn 243-254). Also worker **healthcheck** runs Python `celery ... inspect ping` every 30 s (`docker-compose.yaml:160`) although the Rust worker answers the pidbox ping itself | Worker bridge is the task interpreter boundary (ADR-004/ADR-035/ADR-019); Python healthcheck is avoidable debt **(a)** |
| **triggerer** (`airflow-triggerer`) | `airflow-triggerer` Rust binary (`airflow-triggerer/src/main.rs`); job row/heartbeat/assign/clean/events in Rust | **Per active trigger**: one Python child per trigger (`scripts/triggerer_child.py`, `port.rs:350-355`) using `RUST_TRIGGERER_PYTHON` → `RUST_WORKER_PYTHON` → `python3` (compose line 52 sets `python3.13`); runs the user's trigger async generator. No Python when no triggers; healthcheck uses Rust `airflow jobs check` | User trigger code interpreter boundary (ADR-063/ADR-019); `CallbackTrigger` for deadlines runs the same way |
| **dag-processor** (`airflow-dag-processor`) | `airflow-dagproc` Rust binary (`airflow-dagproc/src/main.rs`) | **Yes**: calls Python child `RUST_DAGPROC_CHILD=python3.13 /opt/airflow/scripts/dagproc_child.py` (`docker-compose.yaml:53-55`, `airflow-dagproc/src/port.rs:40-55,681-704`) for: `--discover` file discovery each loop (391), `--bundles` bundle specs (430), manifest parse of user DAG files/import errors/warnings (451), `--next-runs` timetable next-slot computation (582), and `--callbacks` user/callback requests (373). No long-lived Python; child runs per round/batch with timeout | Parse/callbacks are the immutable Dag parser/user-code boundary (ADR-019/ADR-036); **discovery/bundles/next-runs are Airflow internals, not user task code** — the `airflow-timetable` crate already ports cron/delta/none and is a candidate for next-run elimination; `--callbacks` may import user/plugin code |
| **CLI** (`airflow`) | Rust `airflow` binary copied to `/home/airflow/.local/bin/airflow` shadowing Python console script (`Dockerfile:78`) | Native commands: `version`, `config list`, `config get-value`, `pools|variables|connections|dags list`, `scheduler`, `triggerer`, `dag-processor`, `celery worker` (only `-q/-n` flags), `users create` when all six args are passed, `db migrate` (`bin/airflow.rs:124-423`), and `jobs check` only for supported job types without `--local`, unknown flags or unparsable `--limit` (`bin/airflow.rs:27-123`). **Everything else** falls to `sh $ROOT/scripts/run-original-cli.sh` (`427-435`). In a host checkout `ROOT` is the repo, and `scripts/run-original-cli.sh` execs `docker compose -p airflow-original ... exec airflow` (Python CLI in the reference stack). **In the packaged image `ROOT` is the build-stage path `/build` and `scripts/run-original-cli.sh` is not copied into the image**, so unported commands (including `jobs check` edge flags and `users create` without full args) fail with exit 127 rather than falling back. Init uses one-shot `python3.13 -m airflow config list` (`docker-compose.yaml:197`) to seed `config/airflow.cfg`, then Rust `airflow db migrate` and `airflow users create` (198-201). `airflow-cli` debug profile = bash; `flower` profile = Python `celery flower` (216) | Default compose commands are Rust except init config seed; arbitrary admin commands (`airflow dags reserialize`, `tasks`, write subcommands) are affected **(a)/(b)**; packaged CLI fallback path is broken |
| **Execution API** (`airflow-execution`) | Shared router in `crates/airflow-execution/src/router.rs`; the library is linked into `run-original-stack` (standalone `airflow-execution` binary remains for E1–E17 harnesses) | **No for the registered Execution API routes in the default deployment**: the front door merges the native router before its middleware/fallback, so `/execution/health`, task-instance lifecycle/state, state/asset stores, HITL, assets/events, DAG runs, XComs, variables/connections and task reads answer in-process and never call `route_113`/`original::proxy`. Worker env `AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://airflow-apiserver:8080/execution/` (`docker-compose.yaml:27`) and `RUST_WORKER_EXECUTION_URL` (`:50`) reach them through `scripts/worker_bridge.py` and the Python task supervisor. Unknown paths still fall to Original; `multi_team=true` or `RUST_ORIGINAL_UNIT_AIRFLOW_EXECUTION=original` keep the proxy fallback | **Wired in this PR (ADR-004)**: no separate service/port; `harness/execution/run.sh` starts the front door on 18093, runs the canary, and asserts no `/execution/` lines in `RUST_FALLBACK_LOG`. `compose.execution.yaml` remains for standalone harnesses |
| **UI** (React + Dioxus) | React dist symlinked `/opt/airflow/ui-dist` (`Dockerfile:87-89`, `RUST_UI_DIST`); Dioxus client built in `ui` stage (`Dockerfile:24-50`) copied `/opt/airflow/ui-rust` (`82-83`, `DIOXUS_PUBLIC_PATH`) | Default `[rust_ui] mode` is `rust` since 2026-12-18 (`airflow_ui.rs`: only `react` opts out; empty/unknown uses `rust`; invalid logs one startup warning). In `rust` mode owned pages and `/ui/api/*` server functions are native, authorizing FAB or SimpleAuth roles; still proxies FAB login (`/auth/login/` etc, ADR-106), FAB security iframe pages (`/auth/users|roles|...`), unowned paths, and dynamic i18n (`/static/i18n/*`); Dioxus server functions call metadata/extra-links Python children (`plugins/catalog.rs:46-68`, `pages/admin_readonly/server.rs:33-130`, `data/server_fns/connections.rs:93-220`, `data/server_fns/task_instance.rs:452-476`, `airflow-api-core/src/ui/detail.rs:324-349`). In `react` mode Rust serves static files but proxies page documents, 34 `/ui/*` BFF endpoints and `/static/i18n/*`; FAB login/security pages proxy through `route_113` | The pre-A9 default React tour had 1,101 proxy calls; the `rust` default removes page/BFF proxies but not FAB HTML/security iframe, dynamic i18n, or metadata/extra-links children |
| **init / profiles** (`airflow-init`, `flower`, `airflow-cli`) | Init one-shot shell; debug/flower profiles optional | Default `airflow-init` runs `python3.13 -m airflow config list >/dev/null` once (`docker-compose.yaml:197`), then Rust commands; `flower` profile runs Python `celery flower` (`216`); `airflow-cli` debug profile is bash | Init Python is **(a)** one-shot; flower **(b)** optional profile |

## 4. Classification summary

| Class | What falls here | Examples / measured impact |
|---|---|---|
| **(a) Default deployment** | Unconditional Original child spawn (full Python api-server); default `react` mode page documents, 34 `/ui/*` BFF endpoints, `/static/i18n/*`, FAB login/security HTML pages; React UI's `/api/v2` calls to unmapped routes and unsupported query keys (`cursor`, `task_group_id`, `exclude_internal_keys`), XCom `deserialize`; metadata and extra-links children (when configured, which compose always does); Python worker healthcheck; init config seed; valid connection writes with `port`; `require_unfiltered` precheck for non-admin/invalid credentials; logs `?token` continuation paths per in-flight PR3b | Tour: 1,101 proxy calls (default react); 51 login; 42 unauthenticated; 95 i18n; 825 `/ui/*`; 57 `/api/v2`; `token.sh` 251/858; `simple-auth.sh` no-teams 13/35; default compose has at least one long-lived Python process (the Original api-server child) plus per-request/per-task Python children |
| **(b) Non-default config / feature** | `multi_team=true` (`without_native_data`, `environment_supported`); SimpleAuth+teams (`without_team_rows`); `expose_config=true`; remote logging, custom logging classes/templates/timestamp parser; team fields in writes; `update_mask`; missing `RUST_UI_DIST` / metadata or extra-links child env; non-Simple auth manager on Simple routes; valid `dry_run`/`only_failed`/mapped clear options; dynamic-region/team-pool dependencies; unsupported timetable/serialized-diff shapes | `simple-auth.sh`: teams 38/35, roles-with-teams 148/196; direct probes config/update_mask/externalLogUrl/mapped dependencies/clear dry-run; code gates in `logs::config_supported`, `dependencies::supported`, `clear_*_supported` |
| **(c) Safety net** | 89 method `.fallback(original::proxy)` entries (unregistered HTTP methods), 105 `RUST_ORIGINAL_UNIT_*` kill switches, SimpleAuth malformed login body (`simple_auth.rs:81`), invalid metadata query, malformed write bodies across pools/variables/connections/backfills, unsupported clear/partition shapes, invalid asset-event queries, legacy dag-version diff payloads, unknown paths; `api_catch_all` unknown GET `/api/*` is answered natively 404 | 89 fallback lines; direct probes returned 422/405/404 while proxying; kill switches used by harness replay |

**Note on children vs fallback debt**: worker bridge, triggerer child, dagproc parse/callback modes and
scheduler executor callback child execute user task/Dag/trigger/callback code and belong to the
CPython interpreter boundary (ADR-019/ADR-004/ADR-035/ADR-036/ADR-063). Even those children include
some Airflow Python library code (worker supervisor `BaseExecutor.run_workload`; dagproc
discovery/bundles/next-run; triggerer runner/task-end), so "only the task/Dag interpreter" should be
read as "the processes that execute user task/Dag/trigger code", not "zero Airflow Python imports".
The metadata child, extra-links child, api-server Original child, FAB HTML pages and default React
BFF are separate runtime dependencies not covered by that boundary.

## 5. Plan: small independent PRs (category (a) first)

Sizes: S ≈ ≤1 day, M ≈ 2-3 days, L ≈ 4-5 days, XL ≈ multi-PR umbrella. Each PR targets `main`
independently; dependencies are listed. In-flight items are marked **[in flight]** and are not
duplicated as new work.

### Category (a): default deployment

| # | PR title | Scope | Size | Depends |
|---|---|---|---|---:|
| A1 | `feat(api): serve /execution/* from the native Execution API` | Wire the `airflow-execution` router into `run-original-stack` (or ship `airflow-execution` as a compose service and point front door/worker at it); add it to Dockerfile build/COPY and `docker-compose.yaml`; remove reliance on `route_113` for `/execution`; add health/interop tests against worker bridge and canary. This is the largest runtime Python elimination because every task's `/execution/run|state|heartbeat|xcom|...` currently reaches Python | L | **done in this PR**: in-process router mount in `run-original-stack`, standalone binary kept for E1–E17; `harness/execution/run.sh` proves the front-door path against the worker bridge/canary |
| A2 | `feat(api): route mapped task-instance and try reads natively` | Register `GET|PATCH .../taskInstances/{task_id}/{map_index}`, `GET .../{map_index}/tries`, `GET .../{map_index}/tries/{task_try_number}` in `units/mod.rs` (28 default React tour calls); reuse `airflow-dags` scope/resolve code; parity harness mapped tabs | M | none |
| A3 | `feat(api): add native dagBundles detail/files and plugins importErrors routes` | Register `GET /api/v2/dagBundles/{bundle_name}`, `/files` (native `airflow-api-core::ui::bundles`/dags logic exists), `GET /api/v2/plugins/importErrors` (metadata child mode already exists), plus dag asset queuedEvents routes; stops `route_113` misses (5 tour calls + UI pages) | S/M | none; metadata child remains |
| A4 | `feat(api): apply cursor and task-group filters on list routes` | Extend native list query support/allow-lists for `cursor`, `task_group_id`, `exclude_internal_keys`, and other keys the React UI/API routinely sends; removes default `needs_reference` fallbacks (~20 tour calls) and `?cursor` fallbacks | M | A2/A3 not needed |
| A5 | `feat(api): add native xcom deserialize/stringify handling` | Port SDK serializer/stringifier or support `deserialize=true|false&stringify=false` shapes in `route_66`/`xcom_detail`; removes 4 default React XCom detail fallbacks and `/xcoms` API reads | M | none; in-flight logs PRs unrelated |
| A6 | `fix(conn): accept port in native connection writes` | Add `port` to the PATCH/POST allow-lists (and validation) in `airflow_conn.rs:212-227,311-326`; test with/without port; resolves valid connection create/patch falling back to Python | S | none |
| A7 | `fix(api): validate credentials before restricted-Dag proxy prechecks` | Move token/auth validation ahead of `require_unfiltered`/`reads_all_dags` in route glue so unauthenticated/expired tokens get native 401/403 instead of proxy; reduces `token.sh` 251/858 fallback hits and closes a Python-on-bad-token path | S | none |
| A8 | `feat(auth): serve FAB login, logout and security pages natively` | Port FAB HTML pages/assets `/auth/login/`, `/auth/logout`, `/auth/users|roles|...` (or replace security iframe with native security page) and remove `route_113` reliance; removes 51 login fallback calls + 31 `/auth/*` calls and is required before dropping Original child; ADR-106 open item | L (split login S + security M) | none |
| A9 | `feat(ui): default [rust_ui] mode to rust` | **done (2026-12-18)**: flip default `Mode::from_config`/compose docs; only `react` opts out, empty/unknown uses `rust` and invalid values log one startup warning; quickstart covers default Rust and the react escape hatch. All 82 router pages are owned; default page documents + 34 `/ui/*` BFF proxy traffic leave the path while FAB HTML, dynamic i18n and metadata/extra-links children fallback remain | S + validation | done (RT-19 mapped parity evidence in place) |
| A10 | `feat(api): retire React /ui/* BFF proxy per route family` | Port the 34 `UI_API_PATTERNS` endpoints into `airflow-api-core`/Dioxus server functions (ADR-118) as route families take ownership, or serve them from Rust when `rust` mode is default; split one PR per family (`dags`, `grid`, `calendar`, `backfills`, `assets`, `dashboard`, `structure`, `auth`, etc.). Only needed while React fallback remains reachable | XL umbrella, M each | A9; in-flight UI waves may cover parts |
| A11 | `feat(metadata): stop per-request Python metadata spawn for hot paths` | Cache/bound metadata child responses (plugins catalog, providers, hook_meta) or move plugin/provider registry into a Rust snapshot/service; prioritize `/ui/api/plugins` shell catalog fetched on every full Dioxus page load after hydration. Long-term, plugin/provider metadata is Python-defined extension code and needs an explicit boundary decision | M/L | A9/A8; decision on plugin boundary |
| A12 | `fix(compose): remove Python from worker healthcheck and init seed` | Replace `celery inspect ping` healthcheck with Rust pidbox `airflow-worker` command (or `airflow jobs check` extension); replace `python3.13 -m airflow config list` config seeding with native config-file write; drop Python from default processes except task/Dag children | S/M | none |
| A13 | `feat(cli): port remaining CLI subcommands and fix packaged fallback` | Port operator commands used by harness/admin (`dags reserialize`, tasks, write commands, `db reset/init`, etc.) or ship a working fallback wrapper; current image fallback path `/build/scripts/run-original-cli.sh` is absent (exit 127). Split per command family; goal is no Python CLI fallback | L (split S/M per family) | none |
| A14 | `feat(api): replace per-request extra-links child with bounded/on-demand execution` | Keep extra-links as user operator-code interpreter boundary but avoid spawning a fresh Python process per API request (or document/allowlist the boundary; cache if safe); route_101 currently calls child when env set; UI task details calls it | M | boundary decision |
| A16 | `test(api): cover default React/BFF fallback counts in CI` | Pin measured fallback routes/counts from §1 (route parity + RUST_FALLBACK_LOG guard) so regressions/new proxies fail CI | S | A1-A9 helpful |
| A17 | `feat(dagproc): move discovery, bundle specs and next-run computation into Rust` | Use `airflow-bundle`/`airflow-timetable` for dagproc `--discover`, `--bundles`, and `--next-runs` manifest work (default-deployment Airflow-internal Python, not user DAG/task code); retain `dagproc_child.py` for user DAG parsing and `--callbacks` only; size L split per operation if needed | L (split S/M) | none; parse/callback child remains allowed boundary |
| A18 | `feat(api): port remaining OpenAPI write methods before removing method fallback` | Add native routes/handlers for the valid operations currently hitting `.fallback(original::proxy)` or `route_113`: POST `/assets/events`, POST `/connections/{defaults,enqueue-test,test}`, PATCH/DELETE `/dags`, PATCH `dagRuns`, POST `dagRuns/list`, PATCH/DELETE task-instance routes, POST/DELETE/PATCH XCom routes, POST `taskInstances/list`, PATCH pools/variables, asset queuedEvents deletes; split by family | L (split S/M each) | none |

### Category (b): non-default config/features (some in flight)

| # | PR title | Scope | Size | Depends / status |
|---|---|---|---|---:|
| B1 | `feat(auth): native multi-team queries and authorization` | `teams-*` backend wave: add team principal/claims and team-scoped filtering/authorization to `airflow-fab`/`airflow-dags`/`airflow-api-core`; remove `without_native_data` (`units/mod.rs:141-155`) and `without_team_rows` (`124-135`) once native answer covers teams; includes team fields in connections/pools/variables writes | L/M split | **[in flight: `teams-*` waves]** |
| B2 | `feat(ui): native team UI surfaces` | `ui-teams-*` wave: team columns, filters, team fields in forms, team-scoped lists/403s in Dioxus UI; remove `environment_supported` (`airflow_ui.rs:427-429`) and rust-mode capability gate for teams | M/L split | **[in flight: `ui-teams-*`]** |
| B3 | `feat(ui): remove multi_team native fallback gate` | `ui-multi-team-native`: delete `without_native_data` deny-by-default middleware and `environment_supported` multi_team branch after B1/B2; add parity teams harness on Rust stack | S/M | **[in flight: `ui-multi-team-native`]**; lands after B1/B2 (or stacks them on its branch) |
| B4 | `feat(logs): finish native task log continuation and external links` | Native logs PR3b/PR4: `?token=` continuation input/NDJSON continuation header (`logs.rs:347-348`), `externalLogUrl` scope/remote handler (`route_77`, `logs.rs:333-337,485-488`); keep remote logging/custom templates explicit config docs. Triggerer log server already native in base (`4ca98d7b`) | M/L split | **[in flight: native logs PR3b/PR4]** |
| B5 | `feat(api): native config when expose_config is on` | Build `GET /api/v2/config` and section/option natively or via a bounded metadata snapshot when `expose_config=true`; avoid full proxy; remove `airflow_api_core::config::expose_config` proxy condition (`route_2/3`) | M | A11 boundary |
| B6 | `feat(api): native dependencies for edge shapes` | Future logical dates/current reason text, task-level concurrency/end_date, team pools, serialized version fallback, dynamic regions in `dependencies.rs`; remove the false cases from `supported` | M | B1 for team pools |
| B7 | `feat(api): native legacy dag-version diff payloads` | Handle stored compressed rows (`data_compressed` set with `data` null), schema `__version==1` and non-null `client_defaults` so `unavailable_native` no longer proxies in `route_100`; canonicalization `Unsupported` already answers native 501, missing rows native 404 | M | none |
| B8 | `feat(api): native clear and partition variants` | Port dry-run/only_failed/only_new/run_on_latest_version/mapped-task expansion for single/bulk clear and more partition shapes; remove `clear_*_supported` proxies | M/L split | none (part of A/B parity) |
| B9 | `chore(config): make optional-child fallbacks explicit` | When `RUST_API_CHILD`/`RUST_API_METADATA_CHILD`/`RUST_UI_DIST` unset, return a clear 503/config error instead of silently proxying in native/debug builds; keep explicit fallback env for harness | S | A11/A14; reduces accidental Python use |

### Category (c): safety nets and cleanup

| # | PR title | Scope | Size | Depends |
|---|---|---|---|---:|
| C1 | `feat(api): answer unsupported methods natively` | Replace 89 `.fallback(original::proxy)` with native 405 (`Allow`) matching reference; depends on A18 porting the valid unported OpenAPI methods in §2.4 so no valid operation is left method-proxied | M | A2/A3/A4/A5/A18 |
| C2 | `feat(conn): native validation/duplicate shapes for writes` | Port remaining decline paths in `airflow_conn.rs` per family: pools (POST/PATCH), variables (POST/PATCH), connections (POST/PATCH) so malformed/409/team cases answer natively without proxy; split pools/variables/connections into 3 small PRs | M total (S each) | C1; B1 for team |
| C3 | `feat(api): native validation for clear/backfill/asset-events/diff edge shapes` | Answer malformed body/key/date errors natively in `route_89`/`route_92`/`93`/`99`/`102`/`103`, `simple_auth.rs:81` malformed login bodies, `dependencies` unsupported serialized fields, metadata invalid query; remove proxy on 400/422 paths | M (split per route family) | B6/B7/B8 |
| C4 | `refactor(api): remove proxy transport and child env plumbing` | Final cleanup: delete 105 `RUST_ORIGINAL_UNIT` kill switches, `original.rs`/`Original::start`, `RUST_ORIGINAL_COMMAND`/`run-original-stack.sh` fallback wiring and `RUST_API_*_CHILD` child envs once all A/B/C fallbacks are gone (or gate replay behind an explicit dev feature); update compose/Dockerfile/README/harness replay | M | all A/B/C fallbacks |
| C5 | `fix(api): explicit routes for shadowed static OpenAPI paths` | Add explicit `PATCH /dags/bulk` and `GET /connections/enqueue-test` routes ahead of the wildcards from §2.4; add precedence tests (the POST `/dagRuns/list` and `/taskInstances/list` requests are covered by A18) | S | none |

## 6. Open decisions / risks

1. **Execution API wiring (resolved in A1)**: the shared `airflow-execution` router is now
   mounted in-process in `airflow-api-server`/`run-original-stack`, sharing the DB pool and JWT
   config without a separate compose service or port; `multi_team` and the
   `RUST_ORIGINAL_UNIT_AIRFLOW_EXECUTION=original` kill switch keep the Original proxy fallback.
   `compose.execution.yaml` remains only for standalone harnesses.
2. **Python-defined extension boundary**: plugins/providers/hook metadata (`metadata_child.py`) and
   operator extra links (`extra_links_child.py`) execute installed/user Python extension code.
   Eliminating those processes requires either moving the extension API to Rust (large) or an
   explicit decision that plugin/operator Python execution is part of the allowed interpreter
   boundary; meanwhile per-request spawns should be cached/bounded.
3. **Packaged CLI fallback is broken** rather than Python-backed: `ROOT` is compile-time
   `/build/crates/airflow-api-server/../..`, and `scripts/run-original-cli.sh` is not copied in the
   final image. Any unported `airflow <command>` in the image exits 127 instead of reaching Python.
4. **Measurement limitations**: `RUST_FALLBACK_LOG` logs only `original::proxy`/CLI fallbacks, not
   child spawns; concurrent proxy requests can interleave method/target fragments in the log
   (counts parsed from targets); `RUST_ORIGINAL_UNIT` kill switches and non-default configs (e.g.
   `multi_team`, `expose_config`) were measured per script/probe, not all combinations.
5. **Route precedence gaps** (§2.4) are parity bugs discovered during the router/OpenAPI comparison;
   they are not Python handoffs but must be fixed while adding routes so fixes do not get shadowed
   by wildcards.
6. **In-flight work to avoid duplicating**: multi-team waves (`teams-*`, `ui-teams-*`,
   `ui-multi-team-native`) remove B1–B3; native logs PR3b/PR4 covers token input, NDJSON
   continuation header, and `externalLogUrl` (B4); triggerer log server is native in the base
   (`4ca98d7b`). Branch state was checked at audit time; line numbers above are from `origin/main`
   `4ca98d7b`.

## Appendix A: route registration index and proxy line numbers

Generated from `crates/airflow-api-server/src/units/mod.rs:157-386` at `4ca98d7b`.
`fallback` is the line of `.fallback(original::proxy)` (or `route_113` for the router catch-all);
`handler proxy lines` are explicit `original::proxy` lines inside that handler. Route handlers
without conditions above are kill-switch-only. See §2.1–§2.4 for conditions and classes.

| Route | Methods -> handler (explicit proxy lines) | Method fallback line | Route table line |
|---|---|---:|---:|
| `/ui` | GET `route_59` | 159 | 159 |
| `/ui/{*path}` | GET `route_60` (1093) | 160 | 160 |
| `/ui/api/{*path}` | ANY `route_111` | — (route_113 at 385) | 161 |
| `/static/{*path}` | GET `route_61` | 162 | 162 |
| `/static/rust-ui/{*path}` | GET `route_112` | 163 | 163 |
| `/auth/token` | GET `route_114` (1034); POST `route_51` (1019) | 164 | 164 |
| `/auth/token/cli` | POST `route_115` (1041) | 165 | 165 |
| `/auth/token/login` | GET `route_116` (1048) | 166 | 166 |
| `/ui/auth/me` | GET `route_57` (1069) | 167 | 167 |
| `/ui/auth/token` | POST `route_58` (1076) | 168 | 168 |
| `/api/v2/auth/login` | GET `route_52` (1055) | 169 | 169 |
| `/api/v2/auth/logout` | GET `route_53` (1062) | 170 | 170 |
| `/api/v2/assets` | GET `route_33` (825) | 171 | 171 |
| `/api/v2/plugins` | GET `route_104` | 172 | 172 |
| `/api/v2/providers` | GET `route_105` | 173 | 173 |
| `/api/v2/backfills` | GET `route_38` (879); POST `route_102` (1862,1880,1890) | 176 | 174 |
| `/api/v2/backfills/dry_run` | POST `route_103` (1915,1932,1940) | 180 | 178 |
| `/api/v2/backfills/{backfill_id}` | GET `route_94` (1718) | 184 | 182 |
| `/api/v2/backfills/{backfill_id}/dag_runs` | GET `route_95` (1730) | 188 | 186 |
| `/api/v2/backfills/{backfill_id}/pause` | PUT `route_96` (1742) | 192 | 190 |
| `/api/v2/backfills/{backfill_id}/unpause` | PUT `route_97` (1754) | 196 | 194 |
| `/api/v2/backfills/{backfill_id}/cancel` | PUT `route_98` (1766) | 200 | 198 |
| `/api/v2/assets/aliases` | GET `route_34` (836) | 202 | 202 |
| `/api/v2/assets/aliases/{asset_alias_id}` | GET `route_35` (843) | 203 | 203 |
| `/api/v2/assets/{asset_id}` | GET `route_36` (855) | 204 | 204 |
| `/api/v2/assets/{asset_id}/queuedEvents` | GET `route_37` (867) | 205 | 205 |
| `/api/v2/assets/events` | GET `route_89` (1591,1597) | 208 | 206 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents` | GET `route_88` (1570,1576) | 212 | 210 |
| `/api/v2/assets/{asset_id}/materialize` | POST `route_86` (1542) | 216 | 214 |
| `/api/v2/assets/{asset_id}/state-store` | GET `route_80` (1461); DELETE `route_81` (1473) | 220 | 218 |
| `/api/v2/assets/{asset_id}/state-store/{*key}` | GET `route_82` (1485); PUT `route_83` (1500); DELETE `route_84` (1515) | 227 | 222 |
| `/api/v2/config` | GET `route_2` (404) | 229 | 229 |
| `/api/v2/config/section/{section}/option/{option}` | GET `route_3` (411) | 230 | 230 |
| `/api/v2/connections` | GET `route_29` (789); POST `route_46` (964,968) | 233 | 231 |
| `/api/v2/connections/{*connection_id}` | GET `route_47` (974); PATCH `route_50` (1006,1013); DELETE `route_48` (982,989) | 237 | 235 |
| `/api/v2/pools/{pool_name}` | GET `route_39` (890); PATCH `route_49` (995,1000); DELETE `route_41` (912,917) | 241 | 239 |
| `/api/v2/dagBundles` | GET `route_26` (764) | 243 | 243 |
| `/api/v2/dagSources/{dag_id}` | GET `route_4` (426) | 244 | 244 |
| `/api/v2/dagStats` | GET `route_8` (500) | 245 | 245 |
| `/api/v2/dagTags` | GET `route_25` (753) | 246 | 246 |
| `/api/v2/dagWarnings` | GET `route_62` (1124) | 247 | 247 |
| `/api/v2/dags` | GET `route_21` (706) | 248 | 248 |
| `/api/v2/dags/{dag_id}/favorite` | POST `route_63` (1135) | 251 | 249 |
| `/api/v2/dags/{dag_id}/unfavorite` | POST `route_64` (1143) | 255 | 253 |
| `/api/v2/dags/{dag_id}` | GET `route_22` (717); PATCH `route_23` (729) | 257 | 257 |
| `/api/v2/dags/{dag_id}/clearTaskInstances` | POST `route_24` (741) | 258 | 258 |
| `/api/v2/dags/{dag_id}/clearDagRuns` | POST `route_93` (1686,1706) | 261 | 259 |
| `/api/v2/dags/{dag_id}/clearPartitions` | POST `route_99` (1778,1794) | 265 | 263 |
| `/api/v2/dags/{dag_id}/dagRuns` | GET `route_15` (617,623); POST `route_16` (630) | 267 | 267 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` | GET `route_17` (642); PATCH `route_18` (657); DELETE `route_65` (1151) | 268 | 268 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait` | GET `route_108` (2080) | 271 | 269 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear` | POST `route_92` (1649,1674) | 275 | 273 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails` | GET `route_67` (1197,1208) | 279 | 277 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails` | GET `route_68` (1225) | 283 | 281 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}` | GET `route_69` (1240) | 287 | 285 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store` | GET `route_70` (1255); DELETE `route_71` (1270) | 291 | 289 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}` | GET `route_72` (1285); PUT `route_73` (1300); PATCH `route_74` (1315); DELETE `route_75` (1330) | 299 | 293 |
| `/api/v2/parseDagFile/{file_token}` | PUT `route_85` (1530) | 303 | 301 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped` | GET `route_87` (1554) | 307 | 305 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies` | GET `route_78` (1396,1414) | 311 | 309 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies` | GET `route_79` (1426,1449) | 315 | 313 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}` | GET `route_76` (1345,1364) | 319 | 317 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}` | GET `route_77` (1376,1381) | 323 | 321 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` | GET `route_9` (511,522) | 325 | 325 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}` | GET `route_10` (535); PATCH `route_13` (580) | 326 | 326 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}` | PATCH `route_109` (2095) | 329 | 327 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run` | PATCH `route_110` (2110) | 333 | 331 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run` | PATCH `route_106` (1987) | 337 | 335 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run` | PATCH `route_107` (2002) | 341 | 339 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries` | GET `route_11` (550) | 343 | 343 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}` | GET `route_12` (565) | 344 | 344 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries` | GET `route_14` (595,604) | 345 | 345 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}` | GET `route_66` (1167,1181) | 348 | 346 |
| `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links` | GET `route_101` (1828) | 352 | 350 |
| `/api/v2/dags/{dag_id}/dagVersions` | GET `route_19` (672,678) | 354 | 354 |
| `/api/v2/dags/{dag_id}/dagVersions/diff` | GET `route_100` (1806,1821) | 357 | 355 |
| `/api/v2/dags/{dag_id}/dagVersions/{version_number}` | GET `route_20` (691) | 359 | 359 |
| `/api/v2/dags/{dag_id}/details` | GET `route_7` (469) | 360 | 360 |
| `/api/v2/dags/{dag_id}/tasks` | GET `route_5` (445) | 361 | 361 |
| `/api/v2/dags/{dag_id}/tasks/{task_id}` | GET `route_6` (457) | 362 | 362 |
| `/api/v2/eventLogs` | GET `route_31` (807) | 363 | 363 |
| `/api/v2/importErrors` | GET `route_30` (796) | 364 | 364 |
| `/api/v2/importErrors/{import_error_id}` | GET `route_90` (1604,1608) | 367 | 365 |
| `/api/v2/eventLogs/{event_log_id}` | GET `route_91` (1620) | 371 | 369 |
| `/api/v2/jobs` | GET `route_32` (818) | 373 | 373 |
| `/api/v2/monitor/health` | GET `route_1` (397) | 374 | 374 |
| `/api/v2/pools` | GET `route_27` (775); POST `route_40` (902,906) | 375 | 375 |
| `/api/v2/variables` | GET `route_28` (782); POST `route_43` (931,935) | 378 | 376 |
| `/api/v2/variables/{*variable_key}` | GET `route_42` (923); PATCH `route_44` (941,946); DELETE `route_45` (952,958) | 382 | 380 |
| `/api/v2/version` | GET `route_0` (390) | 384 | 384 |

90 route entries; 89 `.fallback(original::proxy)` entries plus the `.fallback(route_113)` catch-all.
