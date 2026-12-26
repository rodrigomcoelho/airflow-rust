# Runtime Python boundary audit

Audit of every process, route and CLI path through which the Rust stack still runs Python at
runtime, split into **(U) user code that must stay Python** and **(I) Airflow internals that must
move to Rust**, followed by a scale-first plan of small independent ports.

- Base: `origin/main` at `66fcd88e` (v0.2.0). Behaviour target: Apache Airflow 3.4.1.
- Product boundary: end users keep writing Dags in Python unchanged. Inside the stack, Python is
  allowed to run **only user code**: the top-level import of a Dag file, operator
  `execute()`/callbacks, trigger `run()`, and user plugins/providers. Every Airflow-internal
  operation still executed in Python at runtime is a porting target, however many PRs it takes.
- This audit changes no code.
- Line references are from `origin/main` `66fcd88e`. Scripts are in `scripts/`; Rust callers are in
  `crates/`. `compose.reference.yaml` and `docs/research/{dag-processor,worker-triggerer}.md` are the
  reference descriptions used for the Airflow 3.4.1 internals cited below.

## 0. Summary

In the packaged `docker-compose.yaml` deployment (Rust UI mode, FAB auth, Celery executor, local
logs, `core.multi_team=false`, `expose_config=false`, metadata and extra-links children set, the
Python fallback api-server set), the Rust stack starts Python in these places:

| Python entry point | When | Default deployment? | Split |
|---|---|---|---:|
| Fallback Python api-server (`Original::start`) | Always at api-server startup, one long-lived process | **Yes, always** | I (U only if child env is unset) |
| dag-processor child (`dagproc_child.py`) | Every dagproc loop: bundles, discovery; plus parse, next-runs for plugin timetables only and callbacks when due | **Yes** (pre-D1 baseline: 5 fresh interpreters per idle loop on the seeded 4-bundle corpus; **D1 moved** to a warm pool: 0 new interpreters per steady idle loop; **D2 moved** discovery to a cached Rust walk and bundles into a `refresh_interval` cache, so the idle path calls no Python `--discover`; **D3/B moved** ZIP archives to the Rust walk and custom importer/bundle listings to fork-isolated requests; built-in importers spawn no Python for discovery; **D6 moved** per-file parse results from workdir JSON files to framed pool replies over one shared queue) | U import/plugin timetables/callbacks; rest I (built-in `next_dagrun*` moved to Rust, D4; `DagSerialization.to_dict` moved to Rust, D5, with `RUST_DAGPROC_SERIALIZER=python` kill switch; discovery/staleness/change detection moved to Rust, D2; ZIP discovery and configured-importer listing moved in D3/B; bundle specs remain until D3/A) |
| Worker task child (`worker_zygote.py` + task runner) | One shared warm zygote per worker (Airflow imported, no user code; Linux fork per task, idle shutdown), driven by the Rust supervisor | **Yes per worker** | U Dag import/operator/callback (task-runner child); Rust supervisor glue done (W2), task-runner internals I (W3-W4b) |
| Triggerer runner (`triggerer_runner.py`) | One long-lived runner per triggerer, many triggers per asyncio loop | **Yes, one interpreter per runner for many deferred triggers** | U trigger class/`run()`/`cleanup()`/`on_kill()`/callback; decrypt/event protocol/task-end/timeout/cancel reasons/assignment moved to Rust; minimal serde payload shim I |
| Metadata child (`metadata_child.py`) | One snapshot process at API-server startup, plus a short-lived hook child per connection test | **Yes** (one startup snapshot; hook child only for connection tests) | U plugin/provider code and hooks; DTO/validation/masking/pagination/cache moved to Rust (F2) |
| Extra-links child (`extra_links_child.py`) | A fresh links child only when a visible plugin link exists (or a custom `[core] xcom_backend` routes operator XCom links through it) | **Yes** when plugin links are requested; default operator XCom links are native (0 child spawns per request; plugin registry comes from the F2 startup snapshot) | U plugin `get_link` methods; TI/scope/version/task resolution, XCom link read/rendering, team lookup/filtering, sort/null/count/JSON moved to Rust (F3) |
| Scheduler executor callback child (`executor_callback_child.py`) | One fresh process per pending executor callback | **Yes per callback** | U callback/DAG-file module; outer envelope/context/timeout (C1), path/loader framing/signature predicates/result adaptation/error formatting (C2) moved to Rust; serde kwargs decode I |
| Init config seed | Native `airflow config list` in `airflow-init` (moved to Rust in F1) | **Yes, one-shot** | moved to Rust |
| `airflow` CLI fallback | Any invocation outside the native command shapes (§1.9) | **No** for default compose commands; runs the image Python CLI in the packaged image (P0) | Mixed U/I; see §1.9 |
| `flower` profile | Optional profile only | No | External monitoring tool |

Counts on current `origin/main`:

- **`original::proxy`: 284 occurrences** in `crates/`: **103 route-table method fallbacks**
  (`.fallback(original::proxy)`) across 104 registered routes (only `/ui/api/{*path}` has no
  fallback) plus **181 explicit call sites** — 168 in `units/mod.rs`, 6 in `units/airflow_ui.rs`,
  5 in `units/system.rs`, 1 in `units/simple_auth.rs`, 1 in `units/teams.rs`.
- Of the 181 explicit sites, **122 are written directly under `if sent_to_original(...)` guards**
  (14 of those OR the kill switch with a live condition); **46** are other condition-driven sites in
  `units/mod.rs`; **13** are condition-driven sites in the other files.
- **1 router catch-all** `.fallback(route_113)` (`units/mod.rs:988`) feeds `page_or_proxy`
  (`airflow_ui.rs:463-535`), whose final fallback is the proxy at `airflow_ui.rs:534`.
- **36 `UI_API_PATTERNS`** (`airflow_ui.rs:153-190`) still funnel into the single `route_60` proxy
  at `units/mod.rs:1871` (legacy `/ui/<pattern>` and React-mode paths; in the default `rust` UI
  mode the React BFF traffic is gone and `/ui/api/*` is native).
- **CLI**: native guards in `crates/airflow-api-server/src/bin/airflow.rs` plus the admin families
  in `crates/airflow-cli` (§1.9); one fallback edge at `airflow.rs:428-441`, which runs the image
  Python CLI when the host script is absent (P0).
- **Default deployment proxy hits**: the fallback api-server process always; FAB `/auth/*` security
  pages (login/logout/static moved in F5); SimpleAuth-only `/auth/token*` routes under FAB; restricted-reader
  prechecks; query keys outside the native allow-lists on 9 list routes; write/route families that
  are currently gated on `SimpleAuthManager` + `multi_team`; clear/dry-run and other valid shapes
  listed in §2.3; and the valid OpenAPI operations that still have no native method. One-shot Python
  children (metadata, extra links, dagproc, worker, triggerer, callbacks, seed) are default hits
  outside `original::proxy`; the worker healthcheck moved to native Rust (C3).

---

## 1. Python process inventory with (U)/(I) split

### 1.1 Fallback api-server — `Original::start` and `original::proxy`

**Spawn and lifetime.** `crates/airflow-api-server/src/main.rs:23` calls `Original::start()`
unconditionally at startup. `crates/airflow-api-server/src/original.rs:76-121` binds a loopback
port, spawns the command at lines 83-93, waits up to 60 s for it to listen (`94-107`), and stops it
at shutdown (`134-141`). The command is `RUST_ORIGINAL_COMMAND`
(`docker-compose.yaml:39`: `python3.13 -m airflow api-server --port {port}`) or, when unset,
`sh scripts/run-original-stack.sh {port}` (`original.rs:15,20-34`). The host script brings up the
full reference compose stack and port-forwards to it; the packaged image sets
`RUST_ORIGINAL_COMMAND` so only a full Python api-server child runs. The child inherits no
`RUST_FALLBACK_LOG` (`original.rs:88`), so its own request handling is not counted by that log.
`original::proxy` is the transport (`original.rs:236-304`; 16 MiB body cap at line 188; fallback
log at lines 250-252; `api_catch_all` native handling of unknown GET `/api/*` and `/api/v1` at
lines 158-184).

**What it does.** Runs a complete Airflow Python api-server (FastAPI/FAB/plugins/providers) for the
process lifetime and answers every request that reaches `original::proxy`, including all of FAB's
HTML and static assets, UI translation bundles, auth-manager routes, validation/legacy shapes, and
the routes listed in §2.

**What it starts / serves, line-referenced.**

- Spawn: `original.rs:76-121`; proxy transport: `original.rs:236-304`.
- Startup wiring: `main.rs:14-65`.
- Default-compose command: `docker-compose.yaml:39`; host adapter: `scripts/run-original-stack.sh`
  (`docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml up -d`,
  health wait, and `.venv/bin/python scripts/port-forward.py` for a non-8080 port).

**(U) User code.** None in the default deployment when `RUST_API_CHILD` and
`RUST_API_METADATA_CHILD` are set (`docker-compose.yaml:104-105`): those two children own the
Python extension endpoints. If either child env is unset, the original serves plugin/provider
metadata, hook metadata, connection tests and operator extra links in-process — those are (U)
plugin/provider/operator code and must stay behind the boundary (via a child/snapshot), not behind
the full api-server fallback.

**(I) Airflow internals.** Everything else the original serves: FAB security HTML and assets
(login/logout/static moved in F5), dynamic i18n bundles, `auth/token` SimpleAuth routes under FAB,
restricted-Dag readable
filtering, query/body validation, legacy serialized payloads, clear/dry-run/backfill shapes,
unregistered methods, unknown/unowned paths, and any React-mode page/BFF fallback.

**F4 moved (2026-12-21).** `/static/i18n/languages.json` and `/static/i18n/locales/*` are served
natively by `crates/airflow-api-server/src/units/ui_i18n.rs`: embedded 3.4.1 bundles, plugin
`ui_translations` read from the F2 startup metadata snapshot, Python-exact merged JSON, ETag/304 on
locale files and `Cache-Control: no-cache` on the language list. `dynamic_translation_path` and its proxy are gone; neither route reaches
`original::proxy`.

**F10b moved (2026-12-22).** `POST …/dagRuns/{run}/clear`, `POST /dags/{dag}/clearDagRuns`,
`POST /dags/{dag}/clearPartitions` and `POST /dags/{dag}/clearTaskInstances` are native in
`crates/airflow-dags/src/clear_api.rs`/`clear.rs`: strict 3.4.1 pydantic-equivalent body
parsing and 422 ordering, dry-run lists (full `TaskInstanceResponse` rows with `only_failed`,
sorted `NewTaskResponse` for `only_new`), `only_failed`/`only_new`/`run_on_latest_version`/`note`
clears in one transaction, mapped-task expansion (legacy sentinel rows archived `superseded`
with a `dynamic_region` placeholder, current region rows archived/retried with successors),
mapped `partial_kwargs` + `client_defaults.tasks` field folds, same-version `executor_config`
preservation, `only_new` with no created/serialized version clearing nothing, queued-at
deadline recalculation, run-conf-derived trace carriers with TIs derived from the run carrier,
bulk dedupe/400s/404/partition selectors, partition clear date-window localization/
`clear_task_instances` counts, and fallible proxy predicates answering 5xx on DB errors. The
old `clear_run_supported`/`bulk_clear_supported`/`clear_partitions_supported` proxy declines
are gone. Remaining proxy shapes: internal loop-aware clear (**F10b-loops**), custom/plugin
timetable date-window clears (U provider code), and version-changing clears on mapped Dags or
tasks with `executor_config` (**F10b-version-edges**, where `verify_integrity` is incomplete
or a Python pickle is required).

### 1.2 dag-processor child — `scripts/dagproc_child.py`

**Spawn and frequency.** `crates/airflow-dagproc/src/port.rs:40-58` reads `RUST_DAGPROC_CHILD`
(default `python scripts/dagproc_child.py`, compose line 53:
`python3.13 /opt/airflow/scripts/dagproc_child.py`; shared workdir env at lines 49-57).
`run_child` spawns one process per call with `RUST_DAGPROC_CHILD` arguments, stdin null, stdout/
stderr captured, and a timeout (`dag_file_processor_timeout`, default 50 s) at lines 679-715.
Calls in one loop (`run_once`, lines 292-427):

| Mode | Rust call site | Frequency | Script |
|---|---|---|---|
| `--bundles` | `bundles()` lines 429-435, called at 297 | **Every loop** | `bundles()` `dagproc_child.py:128-149` |
| `--discover <bundle path>` | line 391, one per bundle | **Every loop, per bundle** | `discover()` `dagproc_child.py:152-167` |
| manifest parse (`--manifest` no extra flag) | `parse_files()` 437-460 and `manifest_round()` 596-637 | Each loop with due or priority files | `parse()` 32-91, `fork_batch()` 200-223 |
| `--next-runs` manifest | `write_next_runs()` 552-594 (plugin-only since D4) | After each parse batch, only live plugin-timetable Dags | minimal `next_run()` 94-125 |
| `--callbacks` manifest | lines 336-385 and `manifest_round()` | Each loop with claimed callbacks | `fork_callbacks()` 226-266 |

The loop sleeps `dag_processor.refresh_interval` (default 5 s, `port.rs:663-665`). The seeded
corpus has 4 bundles (`docs/research/dag-processor.md`), so **5 fresh `python3.13` processes import
Airflow every idle loop (every ~5 s)** before any file is parsed. Parse batches import Airflow once
in `fork_batch` and fork sequentially per file (lines 200-223); priority parse requests
(`port.rs:301-325`) use the same cold spawn path.

**D1 update (2026-12-21) — moved to a warm pool.** `crates/airflow-dagproc` now keeps one
long-lived `dagproc_child.py --pool` worker per `parsing_processes` slot (lazy start, recycled after
`RUST_DAGPROC_POOL_RECYCLE` requests, default 1000). Bundles, discovery, priority/parse, next-runs
and callbacks are line-delimited JSON requests to those warm workers instead of fresh `run_child`
spawns; the workdir manifest/result-file protocol is unchanged. Worker parents import only Airflow
internals; user Dag/callback/timetable code still runs in a per-file `fork()` child (PDEATHSIG on
Linux; per-file `dag_file_processor_timeout` kills only the hung child and records an import
error, with a larger batch-level guard as safety net). Crashed/timed-out slots are killed and
respawned on the next request. A steady idle loop spawns **zero** new interpreters. The spawn
table and line references in this section describe the pre-D1 baseline.

**D5 update (2026-12-21) — serialized document moved to Rust.** In the default path
(`RUST_DAGPROC_SERIALIZER=rust`) the forked parse child returns a neutral IR (`dag_ir()`: reflected
object state plus the results of user/plugin hooks such as custom timetable/mapper/window/wait
policy `serialize()`, custom deadline `serialize_reference()`, trigger `serialize()`, and the
template-field rendering helper that calls user `serialize()`/`__str__`/callable hooks and masks
secrets) instead of calling `DagSerialization.to_dict`. `crates/airflow-serialized/src/serialize.rs`
builds the 3.4.1 document from that IR using the embedded 3.4.1 `schema.json` defaults/const/
optional fields, the Dag/operator/mapped/sensor field lists, the exclusion rules, and the
timetable/asset/param/deadline/callback/XComArg/StartTriggerArgs/partition-mapper/window/wait-policy
encoders, task group, dependencies and params. `RUST_DAGPROC_SERIALIZER=python` keeps the old
`DagSerialization.to_dict` child path as the A/B kill switch. An IR construct the Rust serializer
does not know falls back to the Python serializer for that Dag only (logged); the corpus fallback
count is 0. The `parse()` line references below describe the pre-D5 baseline (`DagSerialization`
import/call is now inside the python kill-switch branch).

**D2 update (2026-12-21) — moved discovery and change pickup.** `airflow-bundle::Discovery` walks
bundle roots in Rust with cached stat/sniff metadata (`mtime`/`ctime`/`size`/`inode`), `.pyc`
pairing, safe-mode marker sniff, and `.airflowignore` glob/regexp rules. `airflow-dagproc` keeps a
per-file snapshot (stat plus MD5 hash, confirmed while the timestamp is in the racy window), sends
new/changed/priority files immediately, and still runs the reference periodic unchanged-file
reparse at `min_file_process_interval` in bounded chunks so a world pass cannot block changed or
priority files. `RUST_DAGPROC_INCREMENTAL=0` restores the pre-D2 path (Python `--discover` plus
interval-only rescan) for A/B; host harnesses map container bundle roots with
`RUST_DAGPROC_BUNDLE_ROOT_MAP`. File-level stale marking runs on inventory changes and the
`stale_dag_threshold`/`parsing_cleanup_interval` scan runs after parses. `PUT /parseDagFile` emits
`pg_notify('airflow_dagproc_priority')` and the manager wakes its 1 s poll loop through a
`PgListener` (a missed notification still drains through the poll). The child `--discover` mode is
kept for the fallback, the discovery A/B and a non-default `[core] might_contain_dag_callable`
(user code: candidate classification stays in the Python child while Rust keeps stat/hash change
detection; the default heuristic config still runs no Python discovery), and `bundles()` specs
are cached for `refresh_interval`. A bundle listing error (unreadable subdirectory, symlink loop,
permission failure) is logged throttled and keeps that bundle's previous live files, parsed state
and Dags without stale marking while other bundles continue; an unreadable file stays a candidate
and its snapshot/hash read error affects only that file, matching 3.4.1's `DagImportError`
inclusion. Pool workers preload the parse modules once. The spawn table and line
references above describe the pre-D1 baseline.

**D3/B update (2026-12-22) — moved ZIP archives and configured Dag importers.** `airflow-bundle::Discovery` now applies the 3.4.1 `ZipImporter` rules to `.zip` archives: archive `.airflowignore`/stat/hash change detection, member traversal/`__MACOSX`/`__pycache__` filtering, `.py`/`.pyc` pairing, safe-mode sniff capped at 4 MiB per member (a member reaching the cap is kept for the parse child's full safe-mode check), and member definition locations kept live so their Dags are not marked stale. A corrupt directory, unsupported compression method or encrypted member keeps the archive listed and the parse child records one import error for that file (never a bundle/process failure); an archive that cannot be opened or whose directory cannot be read keeps the definitions from its previous cached listing, so a ZIP caught mid-copy does not stale member Dags or drop their asset references. `dagproc_child.py` `parse()` now returns `parsed_definitions` plus per-Dag `source_code`/`language`; Rust persists each Dag's own `fileloc`/`relative_fileloc`, `dag_code.language`/source and per-filename `import_error` rows. Its 2 s Docker bind-mount open retry only retries transient errors (`ENOENT`/`ESTALE`/`EIO`), not permission or directory errors. Bundles whose `[dag_processor] dag_importer_configs`, per-bundle `importers` (or `[sdk] coordinators`) can differ from the built-in importers are listed by Python through `DagImporterRegistry.from_config` in a fork-isolated timeout-bounded pool request (precedence: defaults → coordinators → global configs → bundle `importers`), while Rust stats the listed files and keeps change detection; the listing is cached for `refresh_interval` and a listing error, timeout or downed pool keeps that bundle's previous inventory and Dags without stale marking. Custom `might_contain_dag_callable` also uses that registry listing so archive members honour it; the default built-in-importer path spawns no Python for discovery. Remaining in D3/A: native bundle specs (`bundles()`), example roots, and removing the child `--bundles`/`--discover` default paths.

**D6 update (2026-12-22) — streaming parse over one shared queue.** The parse path no longer
writes per-file result JSON into the work directory and reads it back: a `parse`/`priority`
request in `dagproc_child.py --pool` names ONE file, the parent forwards the forked child's
payload byte-for-byte from a pipe (no second JSON parse), and the Rust manager reads that framed
reply, serializes and persists the file while the other slots keep parsing. One queue feeds
every `parsing_processes` slot, so a free slot takes the next file and a slow file only occupies
its own slot instead of a fixed shard; a priority request that arrives mid-batch is claimed from
its NOTIFY and goes in front of that queue. A worker-level failure restarts the slot and retries
its file once (only a second failure leaves an import error, and a worker that cannot start
writes nothing), while one file's write error is logged and never stops the others. Next runs are
computed when the file is written (the document is then dropped, so memory follows the slots, and
a duplicate dag_id keeps the next run of the file written last) and written in one set-based
statement with the rows locked in `dag_id` order. A file's tags, import errors and DAG warnings
are written inside that same transaction with set-based statements (`sync_tags_many`,
`import_errors`, `replace_warnings`) instead of two implicit transactions per DAG on the pool
after the commit. A failure in those side writes is a known difference from 3.4.1: the reference
runs `_update_import_errors` and `_update_dag_warnings` after its retry block, each with its own
try/except and a log line, so the file keeps its Dags when only the warnings fail; here the whole
file is rolled back, logged as `writing <file> failed`, and parsed again in the next round. Each file still runs in its own `fork()` child with its own
`dag_file_processor_timeout` (a timed-out child is killed and its file keeps the reference
`DagBag import timeout` import error), one transaction per file, warm-pool recycling, and the
manifest `--out-dir` mode remains for standalone callers.

**What it does, line-referenced.**

- `parse()` 32-91: imports Airflow (`34-38`), sets `_AIRFLOW_PROCESS_CONTEXT=client` (`41`), runs
  `check_dag_file_stability` (`43-45`), builds `BundleDagBag(load_op_links=False)` (`47-53`),
  iterates Dags: `check_xcom_backend_supports_loops` (`58-59`), `DagSerialization.to_dict(dag)`
  (`60`), import-error traceback with configured depth (`61-63`); reads source (`65-68`); returns
  `fileloc`, relative path, bundle name, source code, dags, import errors, warnings and duration
  (`69-90`); stability warnings and Bag warnings are assembled at `76-88`.
- `next_run()` 94-125: plugin-timetable-only minimal child (D4): decodes the timetable class,
  builds `TimeRestriction` from the Rust-passed bounds, parses reference-run datetimes, calls
  `next_dagrun_info_v2` and formats the six fields. Built-in timetables are computed natively in
  Rust (`crates/airflow-dagproc/src/next_run.rs` + `airflow-timetable`); neither
  `LazyDeserializedDAG` deserialization nor reference pendulum parsing runs for built-ins.
- `bundles()` 128-149: `DagBundlesManager()` loads configured bundles and, with
  `load_examples`, the core and provider example bundles; emits name/classpath/kwargs/path.
- `discover()` 152-167: `conf`, `find_file_dag_definitions(root, [".py", ".pyc"])` and
  `might_contain_dag(..., safe_mode=[core] dag_discovery_safe_mode, conf=conf)` decide the file
  list. A non-default `[core] might_contain_dag_callable` is user Python code and runs here (the
  native manager sends that bundle's candidate decision through this child while Rust still owns
  stat/hash reparse).
- `fork_next_runs()` 176-197, `fork_batch()` 200-223, `fork_callbacks()` 226-266; `main()` dispatch
  269-300.

**(U) User code.**

- Import of the user Dag file and execution of its top-level code, Dag/operator/task construction
  (`BundleDagBag`, lines 47-53 and 200-223).
- Custom/plugin timetable methods invoked during `run_info_from_dag_run` / `next_dagrun_info`
  (lines 113-114). Built-in timetables are (I); a plugin timetable class is user/provider code.
- User Dag/task callbacks (and callback classes that execute user callbacks) run by
  `_execute_callbacks` (`261`); the callback modules themselves are imported from the user's code.
  Built-in `EmailRequest` email delivery is (I).
- Any plugin/operator/provider Python imported while loading the user Dag.
- A non-default `[core] might_contain_dag_callable` candidate-predicate callable (user code),
  executed in the Python `--discover` child; the default heuristic stays native Rust.

**(I) Airflow internals.**

- `DagSerialization.to_dict(dag)` (line 60) and its serialized schema/versioning; **moved to Rust
  in D5**: the child now returns neutral IR and `crates/airflow-serialized/src/serialize.rs` builds
  the 3.4.1 document; `RUST_DAGPROC_SERIALIZER=python` keeps the old child path as kill switch,
  with a per-Dag Python fallback for unknown IR constructs.
- `check_dag_file_stability` / inflation checker (43-45), `check_xcom_backend_supports_loops`
  (58-59), xcom-backend loop guard result, warnings collection/formatting (62-63, 76-88),
  import-error traceback formatting (61-63), source read / relative path / duration (65-73, 90).
- `bundles()`: bundle config parsing, `load_examples` injection, core/provider example-bundle
  discovery and classpath/kwargs extraction (128-149).
- `discover()`: suffix pairing, `.airflowignore`, `__pycache__`/`.pyc` rules, safe-mode marker
  sniffing (152-167). **D2 moved** the manager's discovery path to the cached Rust walk; the child
  mode remains for the fallback, the discovery A/B and non-default
  `[core] might_contain_dag_callable` callables. Unreadable files stay candidates (the parse child
  records their import error); bundle listing errors keep the previous inventory/Dags.
- `next_run()`: built-in core timetables moved to Rust in D4 (`airflow-timetable` +
  `crates/airflow-dagproc/src/next_run.rs`: reference-run mapping/`get_run_data_interval`,
  time restriction, partitioning fields, `isoformat`/field mapping, `reference_run` query).
  Plugin/custom timetables stay (U) in the minimal Python child.
- Batch/fork protocol and file plumbing: JSON manifest read/write, `os.fork` loops, result-file
  enumeration, `traceback.format_exc` envelopes (`170-223`, `245-266`, `269-300`), repeated
  `import airflow` warm-up per spawned process (`178-179`, `202-204`, `233-235`), and child
  startup cost per loop/mode (D1 moved the spawn/import warm-up into the pool; the fork/file
  plumbing and serialization above remain).

### 1.3 Worker task child — `scripts/worker_bridge.py` + supervisor/task-runner

**W1 moved (2026-12-21).** The fresh per-task interpreter is gone. `crates/airflow-worker/src/bridge.rs`
keeps one long-lived `worker_bridge.py` per worker slot (local `RUST_WORKER_PYTHON` or a long-lived
container fallback), one workload at a time over 4-byte big-endian length-prefixed JSON frames on
stdin/stdout. It is recycled after `RUST_WORKER_BRIDGE_MAX_TASKS` workloads (default 100) and
replaced on crash, timeout, malformed/rejected reply or a non-zero workload exit. The bridge
imports only Airflow; `run_workload` forks/spawns the task runner that loads the user Dag, so user
modules stay out of the long-lived interpreter (`harness/worker/bridge.sh` proves the same-slot
isolation and recycle).

**W2 moved (2026-12-22).** The supervisor protocol glue is Rust now
(`crates/airflow-worker/src/supervisor.rs`, `protocol.rs`, `api.rs`, `msgpack.rs`, `log.rs`,
`mask.rs`). The Rust worker owns `/run` registration (with the child pid), the heartbeat loop and
its timeout/failure kills, the single terminal `/state` update with retry/defer/await-input/
reschedule/failure decisions, `Refreshed-API-Token` rotation, execution timeout and
`task_success_overtime` enforcement, process-group signal escalation, log path creation and
local log shipping (structured fd3 lines plus stdout/stderr wrapped as task events with secret
masking from `GetConnection`/`GetVariable`/`MaskSecret`, including exceptions and multiline
output), and every `ToSupervisor` request over the task-runner's length-prefixed msgpack socket
(variables/connections/keys, XCom, state stores, assets/events, DAG/DagRun reads, RTIF,
rendered-map-index, HITL, skip-downstream, reschedule start date, MaskSecret). The Python task
runner is unchanged and still loads the user Dag and runs operator code.

One shared warm Python zygote per worker (`scripts/worker_zygote.py`) imports Airflow's task
runner/supervisor once and never user Dag code; on Linux it forks one child per task (copy-on-write
via Airflow's `_fork_main`), while macOS uses `posix_spawn`+exec like Airflow because bare fork is
unsafe there. It exits after `RUST_WORKER_ZYGOTE_IDLE_SECS` (default 60) idle seconds and recycles
after `RUST_WORKER_BRIDGE_MAX_TASKS * worker_concurrency` forks, so idle Python memory is one
process regardless of slot count. On stdin EOF it kills active child process groups (and in the
container fallback the zygote delivers kills in the container PID namespace), so a crashed worker
leaves no orphan task running.

Zygote health is generation-scoped: a fork write error, error reply, timeout or dead zygote retires
that generation without closing its stdin or signalling its running children; new slots fork from a
new generation while the retired one keeps draining exits. Tasks remember their generation and use
an independent end check (pidfd opened at fork ack, or `kill(pid,0)` plus channel EOF; a subreaper
and reaper thread collect orphaned task exits with `waitpid`) when their generation is retired or
dead, so a dead zygote cannot leave a task "running" forever or busy-spin the monitor. Retired
generations stop when their last task finishes, repeated generation failures back off and log the
retired count, and a busy generation that reaches the fork cap is retired as planned recycling
without failure backoff. Signals follow Celery's table: the first SIGTERM/SIGINT is a warm
shutdown (slots stop taking messages, running tasks finish and report, then the worker exits 0);
a second signal or SIGQUIT is the cold shutdown, where the self-pipe handler SIGTERMs every active
task process group across all generations (including groups whose zygote is already dead), waits
up to `[core] killed_task_cleanup_time` (default 60s) for tasks to finish `on_kill`, then SIGKILLs
survivors and stops all zygotes in parallel. Every fork attempt gets a fresh
task socket directory removed before retry, so a late fork from a retired/stopped zygote cannot run
a task twice (its child cannot connect and exits before user code).

Supervisor hardening: `PR_SET_DUMPABLE=0` is set in the Rust worker and in the zygote before the
first task; the child subreaper/reaper thread is enabled only in the native supervisor (not in the
legacy bridge), and stale reaper early-exit entries older than the fork/spawn request are ignored;
task channels live under an unpredictable `0700` directory with `0600` Unix sockets and
validate `SO_PEERCRED`/`LOCAL_PEERPID` against the forked pid (TCP channels are only for host
harnesses, bound to loopback on macOS or the docker bridge on Linux, and rejected inside the
packaged container). HTTPS is supported with `[api] ssl_cert`, `ssl_ca_file`,
`client_use_public_certs`, `client_ssl_cert`/`client_ssl_key` (rustls, no certificate verification
bypass), and an empty `[core] execution_api_server_url` derives `{api.base_url}/execution/` like
the SDK, prefixing relative `base_url` with `http://localhost:{api.port}`. The zygote ready message
returns Airflow's `get_hostname()` (honouring `[core] hostname_callable`) and `getuser()`, which
`/run`, heartbeats and `server_terminated` use. `ResendLoggingFD` sends a new structured log socket
with SCM_RIGHTS for `run_as_user`/`default_impersonation`. Request frames accept the full 4-byte
length range and grow with received data rather than preallocating the announced length.

The old per-slot `worker_bridge.py` path is decided once at worker startup and logged; it remains
behind `RUST_WORKER_SUPERVISOR=python|legacy` for A/B and rollback, and is also selected for the
following Python-only configuration features not implemented by the native supervisor:
`[logging] remote_logging` / `logging_config_class` (provider Python upload),
`[logging] secret_mask_adapter` (custom masking callable), `[sdk] coordinators` and
`[sdk] queue_to_coordinator` (language-SDK coordinator routing),
`[core] execute_tasks_new_python_interpreter=true` (exec path exists only for macOS in the zygote;
the Linux config toggle is not wired) and `[traces] otel_on=true` (OpenTelemetry traces).
Task-runner internals (template rendering, XCom serialization, context/Dag loading) still run in
Python (W3-W4b); the remaining Python in this path is the user-code task-runner child plus those
internal steps.

**W2b moved (2026-12-22).** `server_terminated` for a `restarting` attempt is ported in
`crates/airflow-execution/src/port.rs` (`acknowledge_server_terminated`, `restart_successor`): the
DagRun row is locked before the attempt, the payload end date sets the attempt's
`end_date`/`duration`, the attempt is archived (`failed`, `archived_reason=retry`,
`working_set=null`) and the successor is inserted through the shared retry helper (per-attempt
columns empty, note carried) with the run's Dag version, `state=null`, cleared next-method args
and `max_tries = try + task.retries` (or `max(max_tries, try)` without the task). A second
acknowledgement of the archived attempt is a 204 no-op; regional attempts stay 501.

**Spawn and frequency.** `crates/airflow-worker/src/bin/airflow-worker.rs` consumes a Redis frame
per task (`handle_frame`). Every popped frame is tracked in kombu's `unacked` hash/index before it
runs and acked after it ends (`crates/airflow-worker/src/broker.rs`): a worker crash, a workload
that fails before starting or a broker redelivery restores the message instead of losing it, and
`[celery_broker_transport_options] visibility_timeout` (Airflow's 86400 s default) bounds the
restore. A redelivery for a running or finished attempt is discarded like Celery's `Ignore`.
Like kombu, a crash between `BRPOP` and the unacked write still loses the message from Redis;
the scheduler's queued timeout recovers the task instance. In the native W2 path (`WorkerRuntime`), a slot creates its per-task
Unix/TCP channel directory and asks the current zygote generation to fork; generations are created
lazily and retired/replaced as described above. In the legacy bridge path (`Bridge`, still used for
the fallback configurations listed above), each slot lazily starts one `worker_bridge.py`:
with `RUST_WORKER_PYTHON` set (compose line 51: `python3.13`) it runs `python -c
<worker_bridge.py>` in the worker's namespace (`bridge.rs:48-61`); without it, a long-lived
`docker compose -p airflow-original ... run ... airflow-worker -c <worker_bridge.py>` container
(`bridge.rs:22-37,62-84`) for host harnesses.

**What it does, line-referenced.**

- `scripts/worker_bridge.py:1-90`: redirects logging/prints to stderr and frames replies on the
  duplicated stdout (`19-23`, `56-60`), imports `BaseExecutor`/`ExecutorWorkload` (`25-28`),
  validates each frame with pydantic `TypeAdapter(ExecutorWorkload)` (`72`), calls
  `BaseExecutor.run_workload(workload)` (`78`) and reports the exit code (`83-86`). Rust sends a
  workload frame, waits for the reply (optional `RUST_WORKER_BRIDGE_TIMEOUT_SECS`, default off;
  60 s startup/ready timeout), kills/reaps a failed bridge and starts a fresh one on its next
  task. Worker exit closes the pipe so an idle bridge exits on EOF.
- In Airflow 3.4.1, `BaseExecutor.run_workload` dispatches `ExecuteTask`
  (`executors/workloads/task.py:68-74`, mirroring `celery_executor_utils.py:239-275`) into the
  task supervisor (`task-sdk/.../execution_time/supervisor.py`, cited in
  `docs/research/worker-triggerer.md`): PATCH `/execution/.../run` before handing startup details,
  spawn/fork the task-runner process with socket pairs and process groups, heartbeat the run,
  collect the task runner's terminal decision, send one `PATCH /state` (`success`/`failed`/
  `up_for_retry`/`deferred`), push/pull XCom and logs through the Execution API, refresh secrets
  from the Execution API, and write the worker-side result bookkeeping. The task runner loads the
  Dag from its bundle, builds the task context, renders templates, executes the task and sends
  `SucceedTask`/`RetryTask`/`DeferTask` messages back to the supervisor.

**(U) User code.**

- Import of the user Dag file/bundle and construction of task/operator objects in the task-runner
  process (the Dag file is Python user code).
- Operator lifecycle methods: `pre_execute`, `execute()`, `post_execute()`, sensors, `@task`
  functions, `PythonOperator` callables, operator `next_method`/resume methods for deferred tasks.
- User callbacks (`on_success`, `on_failure`, retries/callbacks) and any user/provider hook or
  provider class invoked by the operator.
- User-provided Jinja filters/tests/macros/callables referenced by a template. The Airflow Jinja
  rendering engine itself is (I) below.

**(I) Airflow internals.**

- `worker_bridge.py` workload validation/dispatch (`72-78`), the `airflow.sdk`/`airflow` imports
  and the residual per-slot bridge startup (amortized across workloads; recycled after 100).
- Supervisor glue: Execution API client and `/run` registration, JWT refresh, process/group and
  signal supervision, startup details, heartbeat loop, state reporting `PATCH /state`, retry and
  defer decisions, XCom push/pull calls, variables/connections/secret fetches, log path setup and
  log shipping/streaming, RTIF/reschedule updates, and `celery_taskmeta` bookkeeping.
- Task-runner internals around user code: bundle/Dag-version loading and serialized-Dag
  deserialization, task-context construction, **template rendering** (Jinja engine,
  `render_template_fields`, template context/`templates_dict`/`task_instance_key_str` setup),
  XCom serializer (`airflow.serialization`/SDK serde) and XCom push encoding, logging handlers,
  result/exception/state mapping, and lifecycle invocation glue. Only the user hooks/methods called
  by that glue are (U).
- The supervisor-spawned task-runner Python process itself (a second Python process per task,
  spawned from the bridge) is part of the same porting target: keep user Dag/operator execution in
  a Python child, move the supervisor/task-runner protocol and internal glue to Rust.

### 1.4 Triggerer runner — `scripts/triggerer_runner.py`

**Spawn and frequency.** `crates/airflow-triggerer/src/port.rs` resolves the interpreter from
`RUST_TRIGGERER_PYTHON` -> `RUST_WORKER_PYTHON` -> `python3` (compose line 52 sets `python3.13`).
The triggerer keeps **one long-lived runner** hosting every trigger it owns on one asyncio loop;
the script is embedded with `include_str!`, and `spawn_runner()` runs `python -c <RUNNER>`. Commands
are JSON lines on the runner stdin (`start` with the job id and `on_kill_timeout`, `create` with the
decrypted kwargs, the `trigger_timeout` deadline, the `TaskInstance` model and, for a
`start_from_trigger` task, the serialized Dag/DagRun, `cancel` with reason `user`/`release`/
`timeout`/`shutdown`, `response` to an SDK request, `shutdown`); records are JSON lines on stdout
(`heartbeat`, `event` with the yielded MRO/payload/state, `callback`, `failed` with the traceback,
`finished`, `request` with an id and the SDK message body). `kwargs` is the
plaintext JSON object decrypted/JSON-decoded in Rust; the stored row never reaches the runner. No
Python process runs when there are no triggers. The runner exits on stdin EOF, is killed when its
loop goes silent past `[triggerer] runner_health_check_threshold`, and is recycled after
`RUST_TRIGGERER_RUNNER_MAX_TRIGGERS` trigger lifecycles (default 100) once idle, so interpreter
state and RSS stay bounded. On an unexpected runner exit the Rust process releases the job's
trigger rows (`triggerer_id = NULL`) so any triggerer, itself included, reassigns them.

**What it does.**

- **Moved in T1:** `Trigger._decrypt_kwargs`'s Fernet/JSON decrypt stage and the
  `airflow.models.trigger` import live in Rust (`decrypt_kwargs`/`assigned`).
- **Moved in T2:** `crates/airflow-triggerer/src/event.rs` owns the runner protocol
  (`parse_runner_frame`), classifies a yielded event as a task-end from its MRO
  (`airflow.triggers.base.BaseTaskEndEvent` -> state mapping in `task_end_state`), and owns the
  `CallbackTrigger` request/result/error mapping (`callback_command`, `callback_failure_message`,
  `callback_failure_body`); `port.rs` applies events and callback states natively
  (`callback_event`).
- **Moved in T3 (shared runner):** the runner hosts many triggers, keeps the async generator alive
  for every yielded event, and runs `cleanup()` in `finally` for every exit. A cancel runs
  `on_kill()` only for a user action, bounded by `[triggerer] on_kill_timeout`; a timeout cancel
  skips it, and `release`/`shutdown` drop the trigger silently. The Rust side owns assignment,
  `trigger_timeout` deadlines (proactive cancel), event/state writes, the runner health check and
  the job heartbeat.
- **Moved in TR2 (trigger context and SDK bridge):** the runner builds the runtime task instance
  from the `TaskInstance` model (and the serialized Dag/DagRun for `start_from_trigger`), renders
  the trigger's template fields from that context, and installs `SUPERVISOR_COMMS`. Each SDK call
  is an id-tagged `request` frame; `crates/airflow-triggerer/src/requests.rs` answers it from the
  metadata database in its own Tokio task (Variable/Connection through the execution secrets
  chain, XCom/task-state/dag-run through the execution port, asset state through the asset state
  store). Sync calls yield through greenback when they run on the loop, async calls await a
  future. `MaskSecret` is handled in the runner where logs are printed, and returned secrets are
  masked there too.
- **Moved in TR2 (event handling):** a `BaseTaskEndEvent` is routed in Rust: retry eligibility
  from the serialized task, the shared retry successor, one `TaskCallbackRequest` callback row,
  XCom push and `set_state` (start/end/duration) on the locked current attempt. A generic event
  keeps the stored `next_kwargs` encoding (serde or legacy `{"__type": "dict"}`), and an
  undecodable, encrypted or non-object payload fails the task through `__fail__` with a
  traceback instead of leaving it deferred. The runner only reports the event's state, XComs and
  legacy-encoded payload.

**(U) User code.**

- `import_string(classpath)` imports the user/provider trigger module class.
- Trigger instantiation and the entire `trigger.run()` async generator, including provider
  triggers and any events they produce; `cleanup()` and `on_kill()` are user overrides.
- For deadlines queued as `CallbackTrigger`, the callback invoked by the runner is user code (U).

**(I) Airflow internals.**

- SDK serde kwargs inflation and payload encoding remain a minimal Python payload shim in the
  runner; the runner interpreter remains the execution boundary for user `run()` / callback code.
- Airflow's trigger lifecycle glue (`on_kill` timeout, cleanup suppression, cancel reasons,
  timeout classification) and `CallbackTrigger` validation/messages live in the runner script and
  Rust, never in the triggerer parent.

### 1.5 Metadata child — `scripts/metadata_child.py`

**Spawn and frequency.** `crates/airflow-dags/src/metadata.rs` owns the boundary. With
`RUST_API_METADATA_CHILD` set, the API server spawns **one** snapshot child at startup
(`main.rs` -> `metadata::preload`): `{"mode":"snapshot"}` returns raw plugin info, import errors,
providers, config values + sensitivity flags, hook metadata and plugin `ui_translations` in one
process which then exits.
Rust caches that snapshot for the process lifetime; repeated `/plugins`, `/providers`,
`/configs` and `/ui/connections/hook_meta` requests run no Python child. Only a connection-test
provider hook spawns a short-lived child on demand (`mode: "connection_test"`), with the 60 s
timeout in `metadata.rs`. `RUST_API_METADATA_REFERENCE=1` keeps the previous per-request child
(`scripts/metadata_reference_child.py`) for A/B; an unset `RUST_API_METADATA_CHILD` still proxies
to the original API server. Compose line 105 / Dockerfile lines 86-87 set/copy both scripts.
Callers remain `metadata_route` (`units/mod.rs:2979-3041`), the Dioxus admin/plugin/dashboard
server functions (`airflow-ui/src/plugins/catalog.rs:58`,
`airflow-ui/src/pages/admin_readonly/server.rs:39,70,95,123`,
`airflow-api-core/src/ui/dashboard.rs:290-297`) and the connection route/UI
(`airflow-api-core/src/admin.rs`, `airflow-ui/src/data/server_fns/connections.rs:125`).

**What it does.**

- **Moved in F2:** `crates/airflow-dags/src/metadata.rs` caches the startup snapshot and shapes
  every response: config section/option assembly and masking (`< hidden >`, per-key
  secrets-backend prefixes), plugin sorting/team filtering/validation/pagination/JSON in the
  pydantic field order, import-error collection, provider RST stripping/sorting/pagination and
  hook metadata caching. `crates/airflow-api-core/src/admin.rs` validates
  `ConnectionTestBody` (field errors, `extra` JSON, multi-team `team_name`, complete-vs-stored
  missing fields, `conn_type`, masked `***` values, pydantic-shaped 422), checks the
  `[core] test_connection` 403 gate, resolves the stored connection team and authorization, and
  decides stored vs transient plus the transient connection id. The child receives only the
  validated hook request; `scripts/metadata_child.py` runs `Connection.get_connection_from_secrets`
  / `Connection.test_connection()` (and `Connection(**data)` for a transient connection) with the
  transient `AIRFLOW_CONN_*` environment variable.
- **`(U)` extension boundary kept in Python:** `plugins_manager.get_plugin_info()` /
  `get_import_errors()`, `ProvidersManager().providers`, `HookMetaService.hook_meta_data()`,
  `Connection.get_connection_from_secrets()` (custom secrets backends) and
  `Connection.test_connection()` (provider hook code). Config values include provider-installed
  keys/defaults from `conf.as_dict(display_source=False, display_sensitive=True)` with
  `conf.is_sensitive_option` flags; Rust masks and serializes them. Concurrent requests share the
  cached snapshot only; the snapshot is refreshed on API-server restart (or snapshot-child retry
  after a failed startup load), matching Airflow's process-lifetime plugin/provider load.

**(U) User code.**

- Installed plugin/provider Python: `plugins_manager.get_plugin_info()` and
  `get_import_errors()`, `ProvidersManager().providers`, provider
  `HookMetaService.hook_meta_data()`, provider hook `conn.test_connection()` and any configured
  custom secrets backend reached through `Connection.get_connection_from_secrets`.
- Provider-installed config options are also provider metadata.

**(I) Airflow internals.**

- **Moved in F2:** request routing, `fallback_page_limit`/`maximum_page_limit` handling, JSON
  framing, config response composition/masking, plugin/provider/import-error validation/
  sorting/team filtering/pagination/serialization, hook metadata caching, connection-test route
  validation/config gate/stored-vs-transient logic and the per-request spawn of internal modes.
- Only the startup snapshot child and the connection-test hook child remain Python; neither
  re-implements DTO/route logic.

### 1.6 Extra-links child — `scripts/extra_links_child.py`

**Moved in F3 (2026-12-21).** `crates/airflow-dags/src/extra_links.rs` now owns the route:
`parse_query` validation, `resolve_scope` (`TaskScopeDep`), the `TaskInstance` query with
`working_set` / `include_all_attempts` and `try_number` semantics, pinned/legacy Dag version and
task lookup with the exact 404s, `multi_team` Dag team lookup, link precedence/visibility
filtering, ordering, null coercion, count and JSON framing. Operator links serialized in
`_operator_extra_links` resolve natively from the dual `xcom_v2`/`xcom_v1` store (the 3.4.1
`XComModel.get_many` producer/try/region filters, `json.loads` + `stringify`). The plugin link
registry (names, matching operator classes, class team sets) is part of the F2 startup metadata
snapshot (`scripts/metadata_child.py` `extra_link_plugins`, read through `metadata.rs`); the
extra-links child only handles a `links` call, invoked when a visible plugin link exists or a
custom `[core] xcom_backend` delegates operator XCom links to Python, reconstructing the
serialized task with `load_op_links=True` and running `get_extra_links` for the Rust-selected
names. Default operator-XCom requests spawn no child. `RUST_API_CHILD` plus the metadata snapshot
child remain the native gate (`!native()` proxies when either is unset; compose line 104:
`python3.13 /opt/airflow/scripts/extra_links_child.py`); Rust callers are REST
`GET .../taskInstances/{task_id}/links` via `route_101` (`units/mod.rs:2757-2769`) and Dioxus
task-instance links (`airflow-api-core/src/ui/detail.rs:338-358`, server fn
`airflow-ui/src/data/server_fns/task_instance.rs:452-497`).

**(U) User code.**

- Plugin link methods (`BaseOperatorLink.get_link`), including plugin global/operator links and
  custom operator classes reached by plugin matching; plugin metadata discovery inside the child
  when plugin links are registered.

**(I) Airflow internals.**

- Everything else is Rust in `airflow-dags/src/extra_links.rs`: JSON/error framing, task scope,
  `TaskInstance` lookup, Dag version/task resolution, `multi_team` team lookup and visibility
  filtering, XCom operator-link read/render, sort/null/count and per-request spawn/timeout. The
  pre-F3 child's per-request `DBDagBag(load_op_links=True)`, `TaskCoordinateResolver`,
  `resolve_task_scope`, FastAPI/SQLAlchemy imports and full route logic are gone.

### 1.7 Scheduler executor callback child — `scripts/executor_callback_child.py`

**Spawn and frequency.** `crates/airflow-scheduler/src/deadlines.rs:395-450`
(`run_executor_callback`, `drive_with_timeout`, `drive_protocol`, `exchange`) reads
`RUST_SCHEDULER_PYTHON` (default `python3.13`), decodes the stored row with
`crates/airflow-scheduler/src/callback.rs:184-...` (`decode_row`) and resolves the call target with
`into_request` (`27-73`), spawns `python -c <EXECUTOR_CALLBACK_CHILD>` where the script is embedded
at line `452`, and drives one JSON-line RPC over the same pipe (marker-framed responses; user
stdout ignored) under `[callbacks] callback_execution_timeout` seconds (Airflow 3.4.1 default `0`
disables the timeout; a positive value kills the whole child mid-RPC and records `failed` with
`Callback execution timeout exceeded`), finally writing callback state/output to the DB.
`process_executor_callbacks()` (`455-489`) queues up to 10 pending executor callbacks per call;
the scheduler loop invokes both deadline and executor callback processing at
`crates/airflow-scheduler/src/port.rs:555-556`. Host adapter `scripts/run-rust-scheduler.sh` sets
`RUST_SCHEDULER_PYTHON`; the packaged compose does not set it, so the image default is
`python3.13`.

**What it does, line-referenced.**

- `crates/airflow-scheduler/src/callback.rs:184-...`: C1 decodes the row's ExtendedJSON `data`
  dict envelope, extracts `path`, validates `kwargs_encoding` with the 3.4.1 error
  (`Callback execution failed: ValueError: Unsupported callback kwargs encoding: <repr>`; missing
  or falsy means a legacy row), decodes current rows' kwargs envelope into serde-encoded values,
  removes `context` and frames it as the reference `CallbackDTO.model_dump_json` JSON (ISO-8601
  datetimes, ISO-8601 timedeltas, tuples/sets as arrays). `into_request` (`27-73`) now splits
  `path` into `module_path`/`attribute`, returns the 3.4.1 messages for missing path, missing
  split dot, missing Dag relative path and missing bundle path, computes the `unusual_prefix_`
  Dag-file path, and builds the child load request
  `{module_path, attribute, file?, kwargs_encoding, args|legacy_kwargs, context?}`.
- `crates/airflow-scheduler/src/callback.rs:91-181` owns error formatting
  (`callback_failure`, `loader_failure`) and the reference `accepts_context`/
  `accepts_keyword_args` predicates over the child's raw signature parameter list;
  `deadlines.rs:304-393` drives the RPC rounds (load, call, optional callable-result call) and
  chooses the call mode, recording the 3.4.1 output strings. `exchange` ignores ordinary user
  stdout and reads only marker-framed response lines.
- `scripts/executor_callback_child.py:19-111`: `emit` writes marker-framed JSON lines (`19-20`),
  `decode_kwargs` inflates serde kwargs (`airflow.sdk.serde.deserialize`) or legacy
  `BaseSerialization.deserialize` (`36-50`), `load` imports the module/attribute or executes the
  user Dag file from the Rust-supplied path and reports raw `inspect.signature` params or
  `spec_missing`/`loader_missing` (`52-70`), and the one `invoke` function runs the Rust-chosen
  mode (callback with/without context, factory keyword/no-arg/positional context) and reports
  whether the result is callable with its raw signature (`72-93`). Exceptions are reported as raw
  `{type, message}`; all error strings are formatted in Rust.

**(U) User code.**

- The callback callable body and its imports (`load` at `52-70`), the user Dag file executed for
  `unusual_prefix_` callbacks, the callback invocation and any callable result (`invoke` at
  `72-93`).
- Any user/provider module imported by the callback; user kwargs objects are reconstructed by the
  SDK serde helper.

**(I) Airflow internals.**

- **Moved in C1:** outer `BaseSerialization.deserialize` ExtendedJSON decoding, path extraction,
  `kwargs_encoding` validation, `context` framing and envelope plumbing live in
  `crates/airflow-scheduler/src/callback.rs`; the child wait timeout (`deadlines.rs:234-266`) now
  honors `[callbacks] callback_execution_timeout` (default `0` disabled) and kills hung children.
  The child no longer imports `BaseSerialization` on current rows.
- **Moved in C2 (2026-12-21):** path/module resolution and `unusual_prefix_` loader framing
  (`Callback path not found.`, `Dag relative path not found.`, `Bundle path not found.`,
  `Could not create module spec for ...`, `Module spec has no loader for ...`), the
  `accepts_context`/`accepts_keyword_args` predicates, callable-result adaptation and exception
  formatting (`Callback execution failed: <Type>: <message>`) moved to Rust. The child is a
  minimal marker-framed RPC shim: it loads the user module/callable, inflates kwargs, reports raw
  signature/exception metadata and invokes the Rust-chosen call mode in the same single child
  process.
- Remaining: serde kwargs decoding (`airflow.sdk.serde.deserialize`, kept in the child per the
  user-kwargs boundary) and the legacy-row `BaseSerialization` fallback, raw `inspect.signature`
  collection in the child, and cold import per callback.

### 1.8 Init/config seed, worker healthcheck and optional profiles

**F1 moved (2026-12-21).** The init seed no longer runs Python. `docker-compose.yaml:197` runs
`airflow config list >/dev/null` through the Rust CLI, which calls
`airflow_config::seed_default_config()` (`crates/airflow-config/src/port.rs`) on a missing
`AIRFLOW_CONFIG`: it writes the 3.4.1 defaults from the generated template asset
(`crates/airflow-config/assets/default_cfg.txt`, produced by `scripts/gen-config-assets.py`),
expands `AIRFLOW_HOME`, generates `fernet_key` only when `AIRFLOW__CORE__FERNET_KEY` is unset/empty,
mints `api.secret_key`/`api_auth.jwt_secret`, creates the file mode `0600` and leaves an existing
file (including `[rust_ui]`) untouched. The CLI seeds before dispatching every command except
`version`, `lazy_loaded` and help/usage errors, and exits non-zero with a clear error if the config
path is a directory or its missing parent is outside `AIRFLOW_HOME`.

- **Init config seed** — `docker-compose.yaml:189-203`: the one-shot `airflow-init` service runs
  `airflow config list >/dev/null` (`197`) to create/seed `/opt/airflow/config/airflow.cfg` (same
  purpose as the reference entrypoint `compose.reference.yaml:269-271`), then Rust
  `airflow db migrate` (`198`) and Rust `airflow users create` with all six arguments (`199-201`),
  then `chown` (`202`). **U:** none. **I:** moved to `airflow-config` (F1); the writer reproduces
  the reference default file byte-for-byte apart from the generated secrets.
- **Worker healthcheck (moved by C3)** — `docker-compose.yaml:159-164`: before C3, every 30 s ran
  the Python Celery/Kombu CLI `celery ... inspect ping -d "celery@$HOSTNAME"` (with a second
  provider app fallback) to prove the worker answered a pidbox ping. It now runs the native Rust
  command `airflow-worker --healthcheck` (`crates/airflow-worker/src/pidbox.rs`), which sends a
  directed pidbox `ping` over the same Redis fanout topic and waits for the matching pong reply;
  the 30 s interval, 10 s timeout, 5 retries and 30 s start period are unchanged. **U:** none.
  **I:** moved to Rust; external `celery inspect ping` still works against the Rust worker
  (`harness/worker/pidbox.sh`).
- **`flower` profile** — `docker-compose.yaml:214-218`: optional profile-only
  `command: celery flower` (`216`), a Python Celery monitoring process. **U:** none. **I:**
  external monitoring tool; out of the default deployment and not on the critical path.
- **`airflow-cli` debug profile** — `docker-compose.yaml:205-212`: `/bin/bash`, not Python.
- **Build time** — `Dockerfile:88` uses `python3.13 -c` once while building the image to resolve
  the bundled UI dist symlink; it is not a runtime process.

### 1.9 `airflow` CLI fallback

**Entry point.** `crates/airflow-api-server/src/bin/airflow.rs` is copied to
`/home/airflow/.local/bin/airflow` (`Dockerfile:78`), which shadows the image's Python console
script because `/home/airflow/.local/bin` comes first in `PATH` (`Dockerfile:76-78`). It handles
14 command shapes natively:

| Native shape | Lines |
|---|---:|
| `airflow jobs check` (all three job types, `--local`, `--hostname`, `--limit`, `--allow-multiple`) | `crates/airflow-cli/src/jobs.rs` (guards: `airflow.rs:26-110`) |
| `airflow version` | `125-127` |
| `airflow config list` | `129-133` |
| `airflow pools list` | `134-177` |
| `airflow variables list` | `178-190` |
| `airflow connections list` | `191-215` |
| `airflow dags list` | `216-227` |
| `airflow scheduler ...` | `228-265` |
| `airflow celery worker` (`-q`/`--queues`, `-n`/`--hostname`; other flags exit 2) | `266-325` |
| `airflow users create` with all six arguments and a valid role | `326-351` |
| `airflow triggerer ...` | `352-385` |
| `airflow dag-processor ...` | `386-402` |
| `airflow db migrate` | `403-416` |
| `airflow config get-value <section> <key>` | `417-424` |

**Admin families (F12, continuation, 2026-12-22).** `crates/airflow-cli` (dispatched from
`airflow.rs` before the fallback) handles `pools get/set/delete/import/export`, `variables
get/set/delete/import/export`, `connections get/add/delete/import/export`, and the `variables
list`/`connections list` `--show-values`/`--hide-sensitive`/`--output table` shapes natively, with
JSON and `.env` import/export, `AIRFLOW_VAR_*`/`AIRFLOW_CONN_*` precedence, hidden-source warnings,
and the existing rich table renderer. The continuation adds `connections create-default-connections`
(the 62 built-in 3.4.1 default rows, inserted only when the `conn_id` is absent), `db check` and
`db check-migrations` (migrated-database success paths), `db reset --yes` (drops only the bundled
Airflow core + FAB tables, both Alembic version tables, `_airflow_moved*` tables and the schema's
own sequences in one transaction under the migrations advisory lock, so user tables/sequences and
existing Celery result tables survive and a mid-way failure rolls back; recreates the fresh 3.4.1
schema, stamps both Alembic heads and seeds the default pool and log templates when not
`--skip-init`; external DB managers other than FAB, non-empty `[database] sql_alchemy_schema` and
non-public `current_schema()`/search_path stay on the fallback), `db shell` (PostgreSQL `psql`
with the URL's `PG*` environment), `jobs check` edge flags including `--local`, and `users list`
(table and `--output json`) / `users delete` when the configured auth manager is FAB (other auth
managers stay on the fallback; ambiguous case-insensitive username matches delete nobody like the
reference, and deleting a user nulls `created_by_fk`/`changed_by_fk` on other users like the
SQLAlchemy backrefs). YAML import/export, `connections test` (provider hook),
database cleanup/downgrade commands (`db clean`, `export-archived`, `drop-archived`, `downgrade`),
`db reset` prompts, `db reset` with non-FAB `[database] external_db_managers` or a non-public
schema, `db check` failure/retry paths, `db check-migrations` timeout traces, `db shell` on
non-PostgreSQL drivers, `config lint/update`, `info`, `tasks` admin operations, `users create`
argparse/invalid-role errors, `users list/delete` under non-FAB auth managers, `jobs list`, and
argparse/help/uncaught-traceback shapes stay on the fallback.

Everything else reaches the single fallback edge (`airflow.rs:428-441`): it logs
`args.join(" ")` to `RUST_FALLBACK_LOG`, then runs `sh $ROOT/scripts/run-original-cli.sh <args>`
when that host script exists, or `python3.13 -m airflow <args>` (overridable with `AIRFLOW_PYTHON`)
when it does not, as in the packaged image (`ROOT` is the compile-time
`concat!(env!("CARGO_MANIFEST_DIR"), "/../..")`, `airflow.rs:8`; a spawn failure reports the command
and exits 127). That includes `plugins list`, `providers list`, `tasks *`, the `dags`
write/test/reserialize subcommands, the unported shapes listed above, `api-server`, and edge
invocations of the native guards (unknown job type, `users create` with missing args or an invalid
role).

**What it runs.**

- Host checkout: `scripts/run-original-cli.sh` executes
  `docker compose -p airflow-original exec -T airflow-apiserver airflow "$@"` (the Python CLI in
  the reference stack).
- Packaged image (moved by P0): `ROOT` resolves to `/build`; the final Dockerfile stage copies only
  `scripts/dagproc_child.py`, `scripts/extra_links_child.py` and `scripts/metadata_child.py` to
  `/opt/airflow/scripts` (`Dockerfile:84-86`). `/build/scripts/run-original-cli.sh` does not exist,
  so the fallback runs the image's own `python3.13 -m airflow <args>` with the container
  environment.

**Packaged fallback (moved by P0).** Before P0 the fallback always ran
`sh /build/scripts/run-original-cli.sh`, which does not exist in the final image, so every
non-native command (`airflow providers list`, `airflow plugins list`,
`airflow users create --username x`, `airflow jobs list`, ...) exited 127 without reaching Python.
P0 runs the image Python CLI instead; `harness/cli/fallback.sh` asserts one `RUST_FALLBACK_LOG`
line per invocation and `harness/stack/rust.sh` compares the packaged path with the image's own
`python3.13 -m airflow` output and exit code.

**(U) User code in the fallback.** Commands that execute or import user Python: `dags test`,
`tasks test`, `dags reserialize` (imports user Dag files), `plugins list` and `providers list`
(read installed plugins/providers). These must keep a Python path only for the user-code part.

**(I) Airflow internals in the fallback.** All other commands: `db clean`/`downgrade`/archived-table
cleanup, `config lint`/`update`, the unported `pools`/`variables`/`connections` shapes, `users create`
edge shapes, `jobs list`, `info`, `api-server`, CLI argument parsing/error/help formatting, and
service commands. These must move to Rust (or be answered natively); none of them should depend on
`run-original-cli.sh`.

### 1.10 Host-only adapters and non-product scripts

These are not packaged-image runtime paths but are used by the host harnesses and must not be
confused with the product boundary:

- `scripts/run-original-stack.sh` (default `RUST_ORIGINAL_COMMAND` when unset) starts the entire
  reference compose stack and uses `.venv/bin/python scripts/port-forward.py`; host only.
- `scripts/run-rust-server.sh` defaults `RUST_API_CHILD` to `.venv/bin/python` running
  `scripts/extra_links_child.py` and `RUST_API_METADATA_CHILD` to a `docker compose exec` of the
  reference api-server running base64-encoded `metadata_child.py`; host only.
- `scripts/run-rust-scheduler.sh` sets `RUST_SCHEDULER_PYTHON` to `.venv/bin/python`;
  `scripts/run-rust-triggerer.sh` sets `RUST_TRIGGERER_PYTHON`; host only.
- `airflow-worker` falls back to a one-off `docker compose -p airflow-original ... run` container
  when `RUST_WORKER_PYTHON` is unset (`airflow-worker.rs:15-30,243-260`); host only.
- `scripts/deadline_*_probe.py`, `scripts/executor_callback_probe.py` and other harness probes are
  test tooling, not product runtime.

---

## 2. Remaining `original::proxy` routes, CLI fallback counts and default hits

### 2.1 Counting rule

Reproduce with:

```sh
grep -rn 'original::proxy' crates | wc -l                    # 284
grep -rn '\.fallback(original::proxy)' crates | wc -l        # 103
sed -n '648,988p' crates/airflow-api-server/src/units/mod.rs | grep -c '\.route('  # 104 route entries
```

- **284 total** = **103 route-table method fallbacks** + **181 explicit call sites**.
- Route table: `crates/airflow-api-server/src/units/mod.rs:648-988` registers 104 routes; 103
  have `.fallback(original::proxy)`; the exception is `/ui/api/{*path}` (`route_111`). Line 988
  also has the router catch-all `.fallback(route_113)` -> `airflow_ui::page_or_proxy`; its final
  proxy is `airflow_ui.rs:534`.
- Explicit sites: 168 in `mod.rs`, 6 in `airflow_ui.rs`, 5 in `system.rs`, 1 in `simple_auth.rs`,
  1 in `teams.rs`. In `mod.rs`, 122 are written directly under `if sent_to_original(...)` guards
  (some OR-combined with a real condition), 46 are other condition-driven sites; outside `mod.rs`
  all 13 are condition-driven.
- `UI_API_PATTERNS` has 36 patterns (`airflow_ui.rs:153-190`), all served by the one `route_60`
  proxy (`mod.rs:1871`) when reached, plus the 103 route-table fallbacks. The commonly quoted
  additive numbers mix call sites and patterns; they are not independent proxy functions.
- CLI: native guards in `airflow.rs` plus the admin families in `crates/airflow-cli` (§1.9); 1
  fallback edge at `airflow.rs:428-441` reached by every other invocation.

### 2.2 Explicit conditions and route families

Paths below are `crates/airflow-api-server/src/units/mod.rs` unless stated. Every handler also has
its `sent_to_original("AIRFLOW_*")` debug kill switch (`RUST_ORIGINAL_UNIT_*`, lines 38-40), which
is a safety valve and not a production trigger.

| Family | Lines | Exact trigger | Default deployment? |
|---|---|---|---:|
| `dags_or_proxy` query allow-list | `41-55`; `airflow-dags/src/dag_list.rs:355-383` | Any query key outside the native allow-list on 9 routes: `/dags`, `/dagTags`, `/dagStats`, `/dagWarnings`, `/dags/{id}/dagRuns`, `.../taskInstances`, `.../listMapped`, `.../dagVersions`, `.../xcomEntries` | **Yes** for valid filters not in the allow-list (e.g. `/dags?paused=true`, `/dagStats?limit=1`); safety net for unknown keys |
| `without_team_rows` | `173-191` (proxy `186`) | `multi_team=false`, `SimpleAuthManager`, `/api/v2/`, Simple user is team-restricted (`team` table has rows) | No: Simple auth + team rows |
| `without_native_data` | `193-211` (proxy `210`) | `[core] multi_team=true` with a non-Simple auth manager (FAB): every path except shell/static/team-native allowlist proxies | No: FAB + `multi_team` (unsupported combination) |
| `custom_auth_data` (single gate) | `custom_auth_data`/`custom_auth_native` in `units/mod.rs`, layered in `build_app_with_auth` | `[core] auth_manager` is neither exactly `SimpleAuthManager` nor exactly `FabAuthManager` (a subclass of either counts as custom), or the option is set to an unknown class. Every path proxies except `/execution/*` (its own `[execution_api]` JWT), the public `/api/v2/version` and `/api/v2/monitor/health`, `/static/*`, and the React UI shell (`/ui` page paths, never `/ui/api/*`, `/ui/auth/*` or a `/ui` BFF path). The Rust UI is forced to React mode for the same manager and logs one startup line. No native `!native_auth_manager()` checks remain in the handlers. | **Yes** for custom managers; Simple, FAB and an unset option (3.4.1 default `SimpleAuthManager`) stay native |
| `simple_team_data` | `214-243` (proxy `243`) | `[core] multi_team=true` + `SimpleAuthManager`: allowlisted native team routes are native; every other REST/UI API path proxies | No: Simple + `multi_team` (non-default) |
| `require_unfiltered` / restricted reader | `1092-1102` (`1099`), callers `routes` 8, 30, 31, 33, 88, 89, 90, 91, and wildcard checks `route_9` `1135`, `route_14` `1222`, `route_15` `1246`, `route_67` `2127` | Non-global reader (`reads_everything` false, including Viewer/per-Dag grants) on dagStats, importErrors, eventLogs, assets, asset events, import error/event log detail, upstream asset events, or `dag_id=~` taskInstance/XCom/DagRun/HITL wildcard lists (unless `simple_team` native team path applies) | **Yes** for restricted FAB roles; native 401/403 for missing/invalid credentials since credentials are validated first (`1084-1100`) |
| Write declines (`handle_write`) | `airflow_conn::handle_write` (**F9b moved**: no proxy declines for Simple/FAB; body/enum/constraint validation, `update_mask`, duplicate 409 and DB 5xx are native) | None for Simple/FAB pool/variable/connection writes: malformed JSON 422, pydantic 422, unique 409 and DB 500 are native; custom auth managers proxy at the route gate | No: F9b removed the declines; only custom auth managers proxy |
| Custom auth manager | every auth-dependent route through `custom_auth_data` | Auth manager is neither exactly `SimpleAuthManager` nor exactly `FabAuthManager`; the whole request proxies before its handler runs, so pools/variables/connections writes are included. `/execution/*`, public health/version, `/static/*` and the React UI shell stay native. | **Yes** for custom auth managers; Simple and FAB stay native |
| Names gated on `SimpleAuthManager + core.multi_team` | `1892,1899,1906,1913,1930,1940,1952,1967,2045,2063,2081,2096`; `system.rs:157,254`; `teams.rs:27` | Bulk `PATCH /dags`, `/dags/bulk`, bulk DagRun/TI PATCH, `DELETE /dags/{id}`, `DELETE .../taskInstances/{task}`, HITL PATCH, `POST /assets/events`, XCom POST/PATCH/DELETE (also proxies if legacy `xcom_v1` rows exist, `xcom_write.rs:323-331`), legacy `/ui/dashboard/dag_stats`, `/ui/dashboard/historical_metrics_data`, `/ui/teams`; **F9b removed** bulk variable/connection PATCH and native `PATCH /api/v2/pools` gates | **Yes** for FAB/non-multi-team deployments when those remaining valid write endpoints are called; non-default optimization gate is the reason |
| SimpleAuth-only routes | `1733` (`GET /auth/token`), `1740` (`POST /auth/token/cli`), `1747` (`GET /auth/token/login`) | Auth manager is not Simple (`simple_auth_native()` false) | **Yes config** (FAB default); hit only when those SimpleAuth routes are requested |
| Logs / external-log-url | `route_76` `2262-2291` (proxy `2283`), `route_77` `2293-2309` (proxy `2298`), `airflow-dags/src/logs.rs:411-527,615-618` | Logs proxy if remote logging/custom `logging_config_class`/`interleave_timestamp_parser`/non-`task` log reader/invalid served-log config; DB unavailable; running try on an executor that serves logs or `multi_team`; unsupported log filename template/render failure; malformed signed token shape (`token_supported` false); externalLogUrl proxies when remote logging is on | No: local-log default is native, including continuation tokens and worker/triggerer log servers; config/custom-logging deployments proxy |
| Dependencies | `route_78` `2303-2318`, `route_79` `2319-2334`; `dependencies.rs:549+` | None (native): scope/regions resolve natively, compressed/missing serialized rows and absent tasks answer empty deps, dates/concurrency/team pools/future clock reasons and `working_set` counts are included; a pool belonging to a team with `core.multi_team=false` raises the reference 500 | **No proxy** (native for all F10c shapes; kill switch only) |
| Clear endpoints | `route_92` `2578-2613` (`2605`), `route_93` `2615-2645` (`2637`), `route_99` `2707-2735` (`2725`); `clear.rs`/`clear_api.rs` | **Moved in F10b (2026-12-22):** body validation/422s, dry-run lists, flags, notes, `run_on_latest_version`, mapped expansion, bulk partition selectors and partition clears are native (`clear_api.rs`). Remaining proxy shape: internal loop-aware clear (`clear_run_needs_proxy`/`bulk_clear_needs_proxy`/`clear_partitions_needs_proxy` detect loop task groups/`LoopGateOperator`, follow-up F10b-loops); version-changing clears on mapped Dags or tasks with `executor_config` proxy (F10b-version-edges), while same-version `executor_config` preserves the stored bytes; custom/plugin timetable date-window partition clears remain Python (U) | No for default clear/dry-run/flag/mapped/partition shapes; loop-aware, version-changing mapped/executor_config and custom/plugin timetables proxy |
| Backfill create/dry-run | `route_102` `2766-2824`, `route_103` `2838-2876`; `backfill_create.rs:373,1476,1881` | Full `BackfillPostBody` validation/400-422 bodies, compressed DAG payloads, built-in timetables (including `CronPartitionTimetable` and `Asset*Schedule` with built-in inner) via `airflow-timetable`, `dag_run_conf`, `drain_dag`, `run_on_latest_version`, partition/custom rows + dry-run. Dry-run is native for every shape (`_do_dry_run` never inspects clear shape). Create is native for new/skipped runs and for reprocessing a finished run only where the shared clear engine handles it exactly, evaluated on effective tasks (`serialized_tasks` folds `client_defaults.tasks`/config defaults through `tasks.rs::effective_task`, including relatives' `priority_weight`) with `definition_version`, task/run carriers from `task_carrier.rs` and queued-at deadline recalculation inside `touch_run`: `run_on_latest_version=false`, no mapped/loop or unported selection, matching uncompressed run version, and every task in the run's Dag has `is_stub` absent/false, `_operator_name` absent/equal to `task_type`, `weight_rule` absent or one of `absolute`/`downstream`/`upstream` (null included in proxy), integer `retries`, and (for non-running rows) a non-empty `executor_config` only when stored bytes exist and the TI version equals `definition_version` (same-version bytes are preserved; version change/missing stored value proxies). Other reprocess-of-existing-finished-run shapes proxy to the reference after an explicit rollback (follow-up: clear-engine parity, do not depend on #234): `run_on_latest_version=true`, mapped/loop/unported rows, `is_stub=true`, differing `_operator_name` (engine stores `task_type`), non-built-in/null `weight_rule` (null is `absolute` in 3.4.1), non-integer `retries`, `executor_config` on a different definition version or with no stored bytes, differing/compressed/missing run version, or task rows absent from the serialized Dag. Custom/plugin timetable methods run in bounded `scripts/backfill_timetable_child.py` (one spawn per request, zero built-ins; unset `RUST_API_BACKFILL_CHILD` proxies). Concurrency: per-Dag advisory lock, savepoint for scheduler run races, 55P03→reference 503 | **Partial:** create/new/skip, every dry-run and exact shared-clear reprocess shapes native; other finished-run reprocess shapes above proxy (follow-up) |
| DagVersions diff | `route_100` `2680-2687`; `dag_version_diff.rs:115+` | None (native): compressed/string rows through the shared `airflow_db::decode_compressed_payload` (`serialized_dag_decode_failed` when it cannot decode), schema `__version==1` conversion (dataset→asset and `schedule_interval` compat timetables), v2→v3 bump, and `client_defaults` folding into outer and mapped `partial_kwargs`; invalid payloads answer native unavailable/canonicalization reasons | **No proxy** (native; kill switch only) |
| Extra links | `route_101` `2757-2769` (`2758` combined kill switch + `!extra_links_native()`) | `RUST_API_CHILD` or `RUST_API_METADATA_CHILD` unset (`extra_links.rs:19-21`) | **No proxy in default** (native resolution; child only for plugin links or custom XCom backend); proxy when either child env is missing |
| Metadata routes | `metadata_route` `2979-3041` (`2986` kill switch + `!metadata_native()`, `2996` invalid `limit`/`offset`, `3012`/`3015` non-Simple claims on team plugins) | `RUST_API_METADATA_CHILD` unset, invalid query params, multi-team non-Simple claim fallback | **No proxy in default** (child spawns instead); proxy in dev without env / invalid query |
| Config | `route_2` `1005-1010`, `route_3` `1012-1027` | Kill switch or `expose_config()` true/non-sensitive-only (`airflow_api_core::config::expose_config`) | No: default expose_config=false answers native 403; expose_config=true proxies |
| FAB/UI pages | `airflow_ui.rs:255,296,534,549` | `ui_or_proxy_with`: rust+unsupported or react+no dist; `static_or_proxy`: no dist otherwise (i18n native in F4); `page_or_proxy_with` final fallback; `ui_api_or_react` react non-GET | **No** for FAB login/logout/static in F5 (native unless LDAP/OAuth/REMOTE_USER/custom manager/config fallback); **Yes** for FAB security pages via `page_or_proxy_with` final proxy (`534`); React mode opt-in |
| Simple login bodies | `simple_auth.rs:85` | SimpleAuthManager token body is not exactly two strings / wrong content type / malformed form | No: non-default SimpleAuth + malformed body safety net |
| Dag bundles / dashboard / teams handlers | `system.rs:73,96,120` (`ApiError::Unsupported` query shape), `system.rs:157,254` (not Simple + multi_team), `teams.rs:27` (not Simple + multi_team) | Bundle detail/list query unsupported; legacy dashboard/teams routes called outside Simple+multi_team | Bundle shape safety net; legacy routes default-config proxies only if called |
| UI `/ui/*` API patterns | `route_60` `1863-1874` (proxy `1871`); patterns `airflow_ui.rs:153-190` | `airflow_ui::api_path` matches one of 36 patterns | **No in default `rust` mode** for normal `/dags` pages and `/ui/api/*` (server fns native); legacy `/ui/<pattern>` and all React-mode BFF calls proxy (React mode is opt-in) |
| Route-table method fallbacks | 103 `.fallback(original::proxy)` entries; router `648-988` | Any unregistered HTTP method on a route (wrong method, OPTIONS/HEAD probes, etc.) and valid OpenAPI operations without a native method (list in §2.3) | **Yes** for wrong-method probes and missing native operations; unknown GET `/api/*` is native 404 in `api_catch_all` (`original.rs:158-184`), not Python |
| Router catch-all `route_113` | `988` -> `1981-1983` -> `page_or_proxy` `airflow_ui.rs:463-535` (proxy `534`) | Every unmatched non-owned path, including FAB security `/auth/*` pages (login/logout/static native in F5), unknown pages, unowned routes in react/unsupported mode, unknown `/execution/*` (except `/api/*` GET handled natively before proxy) | **Yes** for FAB security `/auth/*` pages and unknown/unowned paths; non-owned page only when caller/deployment falls through |

### 2.3 Valid operations still going through method or feature fallbacks

- **No native route/method (route-table method fallback, even for default FAB admin):**
  `POST /api/v2/connections/defaults`, `POST /api/v2/connections/enqueue-test`,
  `POST /api/v2/dags/{dag_id}/dagRuns/list`,
  `POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list`.
- **Native handler exists but is gated to `SimpleAuthManager + core.multi_team`**, so default FAB
  or non-multi-team deployments proxy them: bulk Dag/run/TI writes (`PATCH /api/v2/dags`,
  `/dags/bulk`, `/dags/{id}/dagRuns`, `/dags/{id}/dagRuns/{run}/taskInstances`),
  `DELETE /api/v2/dags/{id}`, `DELETE .../taskInstances/{task_id}`, HITL `PATCH`,
  `POST /api/v2/assets/events`, and XCom `POST`/`PATCH`/`DELETE` (XCom writes also proxy if any
  `xcom_v1` legacy rows exist). **F9b moved** bulk variables/connections and bulk pools natively
  for FAB and non-multi-team; default FAB deployments still send the remaining valid writes above
  to the Python api-server. An auth manager that is neither exactly `SimpleAuthManager` nor
  exactly `FabAuthManager` (a subclass counts as custom) is not authorized natively at all: the
  single `custom_auth_data` gate proxies every auth-dependent route, so its own rules answer for
  single and bulk writes as much as for reads, and the Rust UI is not served (`[rust_ui] mode`
  becomes React with one startup log line).
- **Shape/query fallbacks that a default deployment can hit with valid requests:** loop-aware clear
  requests (Dags with loop task groups/`LoopGateOperator`; internal follow-up F10b-loops),
  version-changing clear requests on Dags with mapped tasks or tasks carrying `executor_config`
  (internal follow-up F10b-version-edges), reprocessing an existing finished run through
  `/api/v2/backfills` when the shape is outside the shared clear engine (F10c follow-up; exact
  list in the backfill row above), and custom/plugin timetable date-window partition clears (U
  provider timetable), list filters outside the allow-list (`dags?paused=true`,
  `dagStats?limit=1`, `dagRuns?run_type=...` where not in `APPLIED_KEYS`, etc.), and remote/custom
  logging configs.
- **Known non-proxy route-precedence caveat:** `GET /api/v2/connections/enqueue-test` is captured by
  the `/connections/{*connection_id}` wildcard (`route_47`) and can answer as a connection lookup
  instead of the dedicated OpenAPI operation; it is listed here so the missing-operation fixes
  above are not shadowed by wildcard routes.

### 2.4 Default deployment summary

With the packaged `docker-compose.yaml` defaults (Rust UI, FAB auth, local logs, Celery,
single-team, metadata/extra-links env set, `RUST_ORIGINAL_COMMAND` set):

- **Always Python:** one full fallback Python api-server process (`main.rs:23`), plus the dagproc
  child loop (pre-D1 baseline: one `--bundles` + one `--discover` per bundle per 5 s loop = 5 fresh
  interpreters per idle loop on the seeded 4-bundle corpus; **D1 moved** these onto a warm pool of
  `parsing_processes` `dagproc_child.py --pool` workers, 0 new spawns per steady idle loop, though
  user Dag parsing/timetables/callbacks remain Python; **D2 moved** discovery to a cached Rust walk
  and change detection to Rust stat/hash snapshots, so the idle path calls no `--discover` and
  bundles are cached for `refresh_interval`, except a non-default
  `[core] might_contain_dag_callable` which keeps candidate classification in the Python child
  while Rust still owns stat/hash reparse), worker bridge per task, triggerer child per trigger,
  executor callback child per callback, init config seed once. The worker healthcheck is native
  Rust (`airflow-worker --healthcheck`, C3). The metadata child is one startup snapshot (then
  exits, including the plugin extra-link registry) plus a short-lived hook child only for
  connection tests; the extra-links child runs only for visible plugin links or a custom
  `[core] xcom_backend` (operator XCom links are native, F3).
- **`original::proxy` hits in normal default use:** FAB security `/auth/*` pages such as
  `/auth/users/*` and `/auth/roles/*` (login/logout/static moved to Rust in F5), restricted-reader
  prechecks for non-global FAB roles, list query keys outside allow-lists, loop-aware clear shapes
  (F10b-loops), mapped/`executor_config` version-changing clear shapes (F10b-version-edges) and
  custom/plugin timetable date-window clears (U), FAB-default proxies for the remaining
  multi-team-gated valid writes above (Dag/run/TI, HITL, assets, XCom; F9b's
  pool/variable/connection single and bulk writes, including `update_mask`, are native), the
  missing OpenAPI operations above, wrong-method/unknown-path safety net, and the three
  SimpleAuth-only auth routes under FAB if called.
- **CLI:** default compose commands reach **zero** CLI fallback edges: init uses the direct
  `python3.13 -m airflow config list` seed (a Python process, not the CLI fallback), Rust
  `airflow db migrate` and `airflow users create` with all flags, native `airflow config list`,
  scheduler/dagproc/triggerer healthchecks use native `airflow jobs check`, and the worker
  healthcheck uses native `airflow-worker --healthcheck` (C3). F12 also serves the default
  pools/variables/connections mutations, `connections create-default-connections`, `db check`,
  `db check-migrations`, `db reset --yes`, `db shell`, `users list/delete` and `jobs check --local`
  natively. Any other admin CLI command in the packaged image runs the image's Python CLI through
  the fallback
  (P0, §1.9).
- **React mode opt-out (`AIRFLOW__RUST_UI__MODE=react`)** is non-default and brings back all 36
  `UI_API_PATTERNS`, page-document proxies, React static fallbacks and `/ui/api` odd-method
  proxies; keep it documented as an escape hatch only.

---

## 3. Runtime Python children: what stays Python versus what moves

| Process | (U) must stay Python | (I) porting targets |
|---|---|---|
| Fallback api-server (`original.rs`) | Only user plugins/providers/operator links when `RUST_API_CHILD`/`RUST_API_METADATA_CHILD` are unset | FAB security HTML (login/logout/static moved to Rust in F5), auth-manager routes, readable filters, validation, legacy shapes, method/route fallbacks, full Python api-server process (i18n bundles moved to Rust in F4) |
| dagproc child (`dagproc_child.py`) | Importing the user Dag file; constructing Dag/operator objects; plugin timetable methods; user Dag/task callbacks; plugin/operator Python imports; user hooks run during serialization (custom timetable/mapper/window/wait-policy `serialize()`, custom deadline `serialize_reference()`, trigger `serialize()`, template-field rendering); non-default `[core] might_contain_dag_callable` candidate predicate; configured custom importers (listing/import/source) and custom bundle classes | `DagSerialization.to_dict` (**moved to Rust in D5** over the neutral IR; kill switch `RUST_DAGPROC_SERIALIZER=python`), stability/xcom-loop guards, warnings/import-error formatting, source read; `bundles()` (still Python until D3/A); `discover()`/inventory/staleness/change detection (moved to Rust in D2; ZIP archives and configured-importer listing moved in D3/B, except the custom-callable decision); built-in `next_run()`/timetable math (moved to Rust in D4; plugin timetables keep the minimal child); fork/manifest protocol, cold imports |
| Worker bridge (`worker_bridge.py`) + supervisor/task-runner | User Dag import/task objects, operator lifecycle/`execute()`, hooks, user callbacks, user Jinja filters/macros/callables, `next_method` resume | Workload validation/dispatch, supervisor `/run`/heartbeat/`/state`, XCom push/pull & serialization, variable/connection/secret fetch, log path/shipping, retries/defer, template rendering engine, Dag bundle loading/context, lifecycle glue, fresh interpreter/process protocol |
| Triggerer runner (`triggerer_runner.py`) | Trigger class import/instantiation, `trigger.run()` and event production, `cleanup()`/`on_kill()` overrides, user callback callable | Trigger kwargs decrypt + event protocol/task-end classification/state mapping + `CallbackTrigger` mechanics + timeout/cancel-reason/health-check lifecycle (moved to Rust in T1/T2/T3); runner keeps SDK serde payload inflation/encoding and legacy fallback as minimal shim |
| Metadata child (`metadata_child.py`) | Installed plugin/provider metadata and code, provider hook metadata, `Connection.test_connection()` hook, custom secrets backend provider hook | **Moved in F2:** config assembly/masking/DTOs, plugin/provider/import-error validation/filtering/pagination/JSON, connection-test validation/config gate/stored-transient logic, snapshot cache; only one startup snapshot child and per-connection-test hook child remain |
| Extra-links child (`extra_links_child.py`) | Plugin `get_link`/`get_extra_links` methods (and user plugin/provider imports); operator link values are serialized to XCom (`_link_<Class>`) by task execution | Moved to Rust in F3: JSON/error framing, DBDagBag/DB session load, TI query/scope/task resolution, XCom operator-link read/render, team lookup/filter, sort/null/count, per-request spawn (plugin registry from the F2 snapshot; child only for visible plugin links or custom `[core] xcom_backend`) |
| Executor callback child (`executor_callback_child.py`) | Callback callable body/import and Dag-file callback module; user kwargs objects needed by the callback | JSON protocol, outer ExtendedJSON decode/context framing/timeout (moved to Rust in C1), path/module resolution/`unusual_prefix_` loader framing/signature predicates/callable-result adaptation/error formatting (moved to Rust in C2), serde kwargs/legacy BaseSerialization decode, raw signature reporting, DB/process plumbing |
| Init seed / healthcheck | None | Config seed file generation (`config list`); worker pidbox healthcheck (moved to Rust in C3) |
| `airflow` CLI fallback | Commands that execute/import user code (`dags test`, `tasks test`, `dags reserialize`, `plugins/providers` listing) | All admin/service commands, argument parsing/help/errors, CLI fallback script wiring (and the packaged-image 127 bug) |

**Partition mapper subclasses (U).** A Dag's custom `PartitionMapper` class is user code and stays Python. The native event path runs every built-in mapper (`crates/airflow-assets/src/mappers.rs`); a custom class, or a `strftime`/`strptime` directive it does not implement, is never guessed: the asset event is recorded, the other consumers are queued, and that Dag gets one `unsupported partition mapper` log row (`crates/airflow-assets/src/events.rs`; gap row EX-27 in `docs/FUNCTIONAL_GAPS.md`).

---

## 4. Prioritized porting plan

Ordering is by impact on scale: **Dag parse throughput and change-pickup latency first**, then the
**worker/triggerer/callback execution path**, then **removing the fallback api-server and Python
defaults from the image**. Every row is **one independent PR** against `origin/main`, green alone;
no row depends on another open PR (it may rely on earlier rows already merged into `origin/main`).
Large areas are already separated into distinct rows below; do not bundle rows into one PR. Proof
is the smallest existing harness/A-B suite that proves the boundary moved without parity loss; add
a targeted A/B or latency measurement when the harness does not cover the new path.

### 4.0 First: fix the broken packaged CLI fallback

| ID | PR / scope | Proof | Risk |
|---|---|---|---|
| **P0** — **moved** | `fix(cli): make the packaged airflow fallback execute the image Python CLI` — `airflow.rs:428-441`: before P0 it always ran `sh $ROOT/scripts/run-original-cli.sh`, which does not exist in the final image (`ROOT=/build`, only three `/opt/airflow/scripts/*.py` copied at `Dockerfile:84-86`), causing exit 127 for every non-native command (§1.9). Now, when the host script is absent, it executes `python3.13 -m airflow <args>` (overridable with `AIRFLOW_PYTHON`; preserving env/stdout/stderr/exit code) and keeps the host script path for checkouts; a spawn failure reports the command and exits 127. This is a temporary parity fix; it does not make Python CLI internals the boundary target. | Recorded CLI replay cases for `users create --username x` and `jobs list` (`providers list`/`plugins list` already present) plus `harness/cli/fallback.sh` fallback-log assertions; `harness/stack/rust.sh` compares the packaged fallback commands with the image's own `python3.13 -m airflow` output/exit and asserts one fallback-log line each (F12 moved `jobs check --local` to native). | Done: keeps a Python admin path until the CLI ports land; later replaced/removed by F12/F12b and F13. |

### Phase 1 — Dag parse throughput and change-pickup latency (dagproc)

Change latency is the main scale pain: current idle loops spawn five interpreters every ~5 s, and
every changed/priority file goes through cold imports or full scans. Do these first.

| ID | PR / scope | Proof | Risk |
|---|---|---|---|
| **D1 — moved (2026-12-21)** | `feat(dagproc): persistent warm parse pool per parsing slot` — **moved:** `port.rs` keeps one long-lived `dagproc_child.py --pool` worker per `parsing_processes` slot (lazy start, `RUST_DAGPROC_POOL_RECYCLE` request cap, restart on crash/timeout) and sends bundles, discover, priority/parse, next-runs and callbacks as JSON requests instead of cold spawns; per-file `fork()` isolation and the manifest workdir protocol stay, and a steady idle loop spawns no new interpreters. Original scope: replace the cold `manifest_round`/parse spawn (`port.rs:437-460,596-637,681-715`) with a long-lived warm Python pool (one process per parsing slot, imports Airflow once, forks per file like `fork_batch` `dagproc_child.py:200-223`); keep per-file fork isolation, timeout kill and manifest protocol; support priority, parse, next-runs and callbacks modes; restart worker on crash/timeout. | `harness/dagproc/parse.sh` (122/122 documents), `daemon.sh` (hashes/versions), `priority.sh`, `callbacks.sh`, `errors.sh`, `pool.sh` (warm reuse + module-state isolation); A/B latency before/after for a cold-start parse batch and a priority reparse (p50/p95, Python spawn count), idle spawn rate and RSS. | Medium: process pool lifecycle, orphans, fork safety, memory growth, timeout kill semantics, workdir permissions, harness workdir mounts. |
| **D2 — moved (2026-12-21)** | `feat(dagproc): incremental mtime/hash reparse and fast change pickup` — **moved:** `airflow-bundle::Discovery` caches per-bundle inventory plus stat/sniff metadata in Rust and matches the Python walk (suffix, `.pyc`/`__pycache__`, safe-mode sniff, `.airflowignore` glob/regexp rules); `airflow-dagproc` reparses only new/changed files (mtime/ctime/size/inode, MD5 fallback in the racy timestamp window) and priority files immediately, detects additions/removals/renames from the walk, keeps the reference periodic unchanged-file reparse at `min_file_process_interval` in bounded chunks, honors `min_serialized_dag_update_interval`, and runs file-level stale marking plus the `stale_dag_threshold`/`parsing_cleanup_interval` scan. `PUT /parseDagFile` sends `pg_notify` and the manager wakes its 1 s poll loop through a `PgListener`; the old Python `--discover` + interval-only path stays behind `RUST_DAGPROC_INCREMENTAL=0` for A/B. A bundle listing error keeps that bundle's previous live files, parsed state and Dags (throttled log, retry next pass) while other bundles continue; an unreadable file stays a candidate and its snapshot/hash read error affects only that file (3.4.1 `DagImportError` inclusion); a non-default `[core] might_contain_dag_callable` takes the candidate decision from the Python `--discover` child while Rust keeps stat/hash reparse, with the default heuristic still spawning no Python discovery. Original scope: stop rescanning/re-importing the world every loop; cache per-bundle inventory/stat metadata; detect added/removed/renamed files cheaply; wake the loop on priority requests; replace `--discover` on the idle path with cached/Rust walk. | `harness/dagproc/incremental.sh` (edit/add/atomic same-mtime-size/delete/priority wake + poll fallback + per-bundle scan failure/recovery + custom-callable discovery with request-mode log), `discovery.sh` (A/B against Python `--discover` on corpus + ignore/safe-mode/pyc fixtures), `daemon.sh`, `priority.sh`, `errors.sh`, `write.sh`, `bundles.sh`, `pool.sh`; scale benchmark before/after edit/add/delete latency. | Done: `bundles()` specs and the child `--discover` fallback remain until D3; symlink parity and provider example-dag discovery stay D3 risks. |
| **D3 — partially moved (2026-12-22)** | **D3/B moved:** `feat(dagproc): discover ZIP archives and configured Dag importers` — `airflow-bundle::Discovery` lists `.zip` archives with the 3.4.1 `ZipImporter` rules (archive ignore/change detection, member traversal/`__MACOSX`/`__pycache__` filtering, `.pyc` pairing, capped safe-mode sniff, member definition locations kept live; corrupt/unsupported/encrypted archives stay listed and the parse child records one import error); `dagproc_child.py` `parse()` returns `parsed_definitions` and per-Dag source/language; Rust persists per-Dag `fileloc`/`relative_fileloc`/`dag_code`/per-filename import errors; configured `[dag_processor] dag_importer_configs` and per-bundle `importers` (and `[sdk] coordinators`) are listed by Python through `DagImporterRegistry.from_config` in fork-isolated timeout-bounded requests with reference precedence, while Rust keeps stat/hash change detection and never stales a bundle on listing error/timeout/pool down. Remaining D3/A: port `bundles()` (`dagproc_child.py:128-149`: config bundles, `load_examples` core/provider example bundles, classpath/kwargs/path, team/version fields) into `airflow-bundle`/dagproc; provider example-dag roots from a metadata snapshot or one-time provider query; custom/provider bundle classes refreshed only in Python per bundle; remove `--bundles`/`--discover` from the child and prove zero Python children on a default idle loop. | D3/B: `harness/dagproc/discovery_gap.sh` (A/B DB `dag`/`dag_code`/`serialized_dag`/`import_error` for add/edit/pyc-only-edit/member-removal/archive-removal over mixed `.py`+`.zip` and custom-importer bundles, corrupt/unsupported/encrypted archives, incremental archive change detection, listing error/timeout/pool-down no-stale, built-in importer spawn counter); `harness/dagproc/bundles.sh`, `discovery.sh`, `daemon.sh`, `errors.sh`, `incremental.sh`. Remaining D3/A: `bundles.sh` specs/rows, idle spawn counter and idle loop time. | Medium: marker/safe-mode heuristics and `.airflowignore`/`.pyc` parity; provider example-dag discovery depends on installed providers (snapshot freshness); symlink/encoding edge cases. |
| **D4** (moved) | `feat(dagproc): compute built-in next_dagrun in Rust, keep Python only for plugin timetables` — port `next_run()` (`dagproc_child.py:94-125`) for built-in core timetables using `airflow-timetable` (reference-run mapping, field formatting, partition fields); detect custom/plugin timetable classpath and route only those Dags to a minimal Python timetable child; remove `LazyDeserializedDAG` deserialization/reference pendulum parsing for built-ins. | `harness/dagproc/next-run.sh` (29 exact, 9 within a period, 84 null) plus `daemon.sh`, `harness/timetable` fixtures, and a plugin-timetable Dag fallback case proving only it invokes the child. | Medium: timezone/DST/calendar/partition edge cases, `run_info_from_dag_run` kwargs contract, plugin timetable detection/fallback, reference_run changes. |
| **D5 — moved (2026-12-21)** | `feat(dagproc): port DagSerialization.to_dict to Rust over a neutral Dag IR` — **moved:** the forked parse child returns a neutral IR (`dag_ir()`: reflected Dag/operator/task-group object state plus opaque results of user hooks — custom timetable/mapper/window/wait-policy `serialize()`, custom deadline `serialize_reference()`, trigger `serialize()`, and template-field rendering which may call user `serialize()`/`__str__`/callable hooks and masks secrets); no `DagSerialization` schema or `__type`/`__var` encoding in Python on the default path. `crates/airflow-serialized/src/serialize.rs` builds the 3.4.1 `serialized_dag.data` document from the IR with the embedded 3.4.1 `schema.json` defaults/const/optional fields, Dag/operator/mapped/sensor field lists and exclusion rules, decorated fields, `weight_rule`, timetable/asset/param/deadline/callback/XComArg/StartTriggerArgs/partition-mapper/window/wait-policy encoders, template fields, task group, dependencies and params. `RUST_DAGPROC_SERIALIZER=python` keeps the old child `DagSerialization.to_dict` path as A/B kill switch; unknown IR constructs fall back to the Python serializer for that Dag only (logged; 0 on the corpus). Original scope: define the minimal neutral IR the Python parse child returns after importing the user Dag/constructing objects (no Airflow serialized schema in Python); implement the 3.4.1 serialized document in Rust (`airflow-serialized` already owns canonical hash/write) with a kill switch for A/B; one PR with the full corpus comparison before removing the Python serializer. | `harness/dagproc/serializer.sh` (124/124 new-vs-old byte-identical and both vs reference `serialized_dag.data` on the full corpus), `parse.sh` (124/124 `serialized_dag.data` byte-identical), `daemon.sh` (hashes/versions/rows in default Rust mode), `serialized.sh`, `write.sh`; parse-batch time and child RSS before/after in the PR body. | Done: provider overrides of `get_serialized_fields` and unknown IR constructs keep the per-Dag Python fallback (0 corpus hits); the old child path remains behind `RUST_DAGPROC_SERIALIZER=python`; not coupled to D3/D4. |
| **D6** | `feat(dagproc): move parse post-processing out of Python` — port `check_dag_file_stability`/inflation warnings (`dagproc_child.py:43-45`), xcom-backend loop guard (`58-59`), warning assembly/import-error traceback formatting (`61-63,76-88`), and source read/relative path/duration (`65-73,90`) to Rust; child returns only imported definitions and raw exceptions/IR. | `harness/dagproc/errors.sh` (import error + 3 warnings), `daemon.sh`, `parse.sh`, plus targeted stability/warning cases. | Medium: exact warning text/traceback depth/config keys, source decoding, stability-check semantics; keep parity snapshots. |

### Phase 2 — Worker, triggerer and callback execution path

| ID | PR / scope | Proof | Risk |
|---|---|---|---|
| **W1** | **Moved (2026-12-21):** `feat(worker): reuse one Python bridge per worker slot` — replaced the fresh per-task `python -c worker_bridge.py` spawn with one long-lived bridge per worker slot (`crates/airflow-worker/src/bridge.rs`, `scripts/worker_bridge.py`), workload frames over a 4-byte length-prefixed stdin/stdout protocol; restarts on crash, timeout, dirty exit or non-zero workload, recycles after `RUST_WORKER_BRIDGE_MAX_TASKS` (default 100), keeps `BaseExecutor.run_workload` semantics and cleans up slots on exit/EOF. | `harness/worker/run.sh`, `local.sh`, `concurrency.sh`, `pidbox.sh`, `bridge.sh` (same-slot Dag side-effect isolation + recycle), `harness/canary/all-native.sh` / `run.sh`; A/B per-task latency and process count (warm vs cold bridge). | Medium: long-lived interpreter state/leaks, fork safety in a reused interpreter, crash recovery, signal forwarding, slot concurrency isolation. |
| **W2** | **Moved (2026-12-22):** `feat(worker): move supervisor heartbeat, state reporting and log shipping to Rust` — the Rust worker drives each forked task-runner child: `/run` registration, heartbeats and timeout/failure kills, one terminal `/state` (retry/defer/await-input/reschedule/failure/skipped/removed/server-terminated), token refresh, execution timeout/overtime and process-group signals, log path creation + local JSON log shipping with secret masking, and the full `ToSupervisor` msgpack request protocol over the Execution API (variables/connections/keys, XCom, state stores, assets, DAG/DagRun reads, RTIF, HITL, etc.). Shares one active warm zygote generation per worker (`scripts/worker_zygote.py`, Linux fork COW, macOS exec, idle shutdown, fork-cap recycle, generation retirement/reaping on failure), with nondumpable worker/zygote, private `0700`/`0600` sockets + peer pid check, HTTPS/TLS `[api]` settings and `base_url` fallback, zygote-provided hostname/user, SCM_RIGHTS `ResendLoggingFD` and full 4-byte msgpack frame support. Old per-slot bridge is selected once/logged for `RUST_WORKER_SUPERVISOR=python|legacy`, remote logging/`logging_config_class`, `secret_mask_adapter`, `[sdk] coordinators`/`queue_to_coordinator`, `execute_tasks_new_python_interpreter` and `[traces] otel_on`; task-runner internals remain Python for W3-W4b. | `harness/execution/run.sh`, `routes.sh`, `reschedules.sh`, `hitl.sh`, `secrets.sh`, `state-store.sh`, `supervisor-states.sh`; `harness/worker/run.sh`, `local.sh`, `concurrency.sh`, `bridge.sh`, `secrets.sh`, `hardening.sh`; `harness/canary/run.sh` (retry/deferrable); A/B execution API request trace, task latency, idle/busy worker-tree RSS (16 slots) and `bench_wide` throughput/drain before/after. | High: SDK process/signal contract, token refresh, process groups, exactly-one-terminal-state, log path parity, RetryTask/DeferTask semantics; old supervisor kept behind env/config fallbacks for A/B/rollback. |
| **W2b** | **Moved (2026-12-22):** `fix(execution): archive restarting attempts on server termination` — `server_terminated` for a `restarting` attempt archives it and creates its successor in one transaction with the DagRun and attempt rows locked, reusing the shared successor helper (per-attempt columns empty, note carried), resolving the run's Dag version and the task's retry budget; the response is idempotent (204 when the attempt is already archived). | `harness/execution/supervisor-states.sh` (restarting attempt family compared against 3.4.1, repeated acknowledgement). | Done: regional/loop-superseded restarting attempts are still not ported (501). |
| **W3** | `feat(worker): render Airflow template fields in Rust` — port the Airflow template rendering engine for built-in filters/tests/macros and context assembly (`render_template_fields`, `templates_dict`, rendered fields/RTIF) to Rust; keep a Python helper only for custom user/plugin Jinja callables (user code boundary). | Templated-Dag A/B corpus (rendered fields / RTIF values, Jinja built-ins, dates, macros), `harness/canary/run.sh`, `harness/worker/run.sh`; targeted custom-filter fallback case. | High: Jinja semantics/edge cases, built-in filters/macros, custom filters/extensions fallback, context fidelity; scope strictly to Airflow-internal rendering, do not try to port user filters. |
| **W4** | `feat(worker): encode and push XCom and terminal result state natively` — move XCom serialization/push and `SucceedTask`/`RetryTask`/`DeferTask` result/state mapping out of the Python task-runner/supervisor path into Rust, preserving the Execution API and XCom contracts; the Python child returns a minimal result/interrupt message. | `harness/execution/run.sh`, `state-store.sh`, `version-kwargs.sh`, `harness/worker/run.sh`, `concurrency.sh`, `harness/canary/run.sh` (retry/deferrable/XCom); A/B XCom values and state transitions. | High: SDK task-runner result protocol, XCom serializer/stringifier parity, defer/retry/state edge cases, provider task objects. |
| **W4b** | `feat(worker): thin task-runner child to user Dag/operator execution` — move Dag bundle/version loading, serialized-Dag-to-task context construction and lifecycle invocation glue to Rust; the Python child only imports the user Dag, constructs user task objects, calls operator hooks/`execute()`/callbacks and returns the user result; keep any custom Jinja helper boundary from W3. | `harness/worker/run.sh`, `concurrency.sh`, `local.sh`, `harness/canary/run.sh` (Bash/Python/templated/retry/deferrable), `harness/execution/routes.sh`; A/B Dag bundle/version loading and operator lifecycle across the canary corpus. | High: task-runner SDK protocol, Dag version loading/serialized inputs, operator/provider lifecycle semantics, deferred resume/next_method, user callback timing. |
| **W5** | **Moved (2026-12-22):** `feat(worker): warm shutdown on SIGTERM` — the worker follows Celery's signal table: the first SIGTERM/SIGINT stops taking work and lets running tasks finish (warm shutdown, exit 0); a second signal or SIGQUIT keeps the previous cold path (signal task groups, `on_kill`, `[core] killed_task_cleanup_time`, SIGKILL, exit 128+signal). The zygote runs in its own process group and the bridge ignores SIGINT, so a terminal Ctrl-C reaches only the worker's handler, and `docker-compose.yaml` sets the worker `stop_grace_period: 5m` (raise it above the longest task). | `harness/worker/warm_shutdown.sh` (idle, group SIGINT with a running task, in-flight drain, second-signal cold, SIGQUIT cold), `harness/worker/hardening.sh` (`on_kill` cleanup window after SIGQUIT). | Done: Celery's `worker_soft_shutdown_timeout` (default 0) is not implemented; the warm drain has no time limit, like Celery. A task that ends during the warm drain still acks and reports its final state; that combined check waits for the late-ack PR to reach main. |
| **T1** (moved) | `feat(triggerer): decrypt trigger kwargs in Rust` — **moved to Rust:** `crates/airflow-triggerer/src/port.rs` decrypts legacy plaintext/Fernet-stored kwargs (MultiFernet key list, JSON parse) in `decrypt_kwargs` and sends the plaintext JSON object to the child; `scripts/triggerer_child.py` drops the `airflow.models.trigger` import and `Trigger._decrypt_kwargs` call, keeping only serde/legacy `BaseSerialization` kwargs inflation. Legacy plaintext/serde/Fernet formats and encryption-at-rest behavior (`triggerer/port.rs` assigned/encrypt paths) are preserved. | `harness/triggerer/run.sh`, `harness/execution/trigger.sh`, `harness/execution/version-kwargs.sh`; targeted encrypted/legacy/plaintext kwargs parity tests. | Medium: Fernet key rotation/format, legacy plaintext invalid JSON handling, kwargs serde envelope fidelity. |
| **T2** (moved) | `feat(triggerer): move trigger event serde/task-end protocol to Rust` — **moved to Rust/minimal payload shim:** `crates/airflow-triggerer/src/event.rs` classifies yielded events by MRO (`BaseTaskEndEvent` task-end state mapping), parses the callback result/error records and builds `CallbackTrigger` commands/messages; `port.rs` owns the child protocol framing, infers `done`/`error` from exit status plus captured stderr, and runs `CallbackTrigger` states natively (`running`/`success`/`failed`). `scripts/triggerer_child.py` keeps only a local `import_string`, SDK serde payload inflation/encoding (plus legacy `BaseSerialization` fallback) and runs user `run()`/callback code; Airflow trigger-model/callback imports are gone. `RUST_TRIGGERER_REFERENCE=1` selects `scripts/triggerer_reference_child.py` for A/B. | `harness/triggerer/run.sh` (deferrable success/try=1), `harness/execution/trigger.sh`, `harness/execution/hitl.sh`, `scripts/deadline_trigger_probe.sh` (CallbackTrigger), `harness/scheduler/deadlines.sh`; A/B event payloads and task-end states; Rust unit tests for MRO classification/state mapping/callback errors. | High: SDK serde envelope for arbitrary event payloads, BaseTaskEndEvent subclasses, callback trigger behavior and deadline resumption; keep reference fallback via env until parity. |
| **T3** | `feat(triggerer): share one long-lived runner across triggers` — the triggerer keeps one asyncio runner process hosting many triggers: cached trigger classes, multi-event async generators, `cleanup()` on every exit, `on_kill()` only for a user cancel and bounded by `[triggerer] on_kill_timeout`, timeout cancels without `on_kill`, graceful shutdown on SIGTERM (cleanup, no `on_kill`) and on stdin EOF (SIGKILL of the parent), recycle after `RUST_TRIGGERER_RUNNER_MAX_TRIGGERS`, and a silence kill at `[triggerer] runner_health_check_threshold` that releases the job's trigger rows for reassignment. Rust owns the framed protocol, the assignment diff, `trigger_timeout` deadlines and event/state writes; `RUST_TRIGGERER_REFERENCE` and `scripts/triggerer_child.py`/`triggerer_reference_child.py` are gone. | `harness/triggerer/run.sh` + `semantics.sh` (multi-event, timeout, user cancel and SIGTERM A/B against the reference triggerer), the runner self-check (multi-event, timeout, on_kill, cleanup, release, immediate cancel, shutdown), canary unchanged. | Medium: long-lived interpreter state/leaks, blocking triggers, exactly-once event application, kill/reassign races. |
| **C1** (moved) | `feat(callback): decode executor callback payloads in Rust` — **moved to Rust:** `crates/airflow-scheduler/src/callback.rs` decodes the stored ExtendedJSON row into the `path`/`args`/`context` envelope (context framed as `CallbackDTO.model_dump_json` JSON with ISO-8601 datetimes), validates `kwargs_encoding` with the 3.4.1 error and keeps legacy rows' raw kwargs for the child; `deadlines.rs` adds the `[callbacks] callback_execution_timeout` wait/kill (default `0` disabled). `scripts/executor_callback_child.py` keeps `airflow.sdk.serde.deserialize` for kwargs and `BaseSerialization.deserialize` only on legacy rows, dropping the outer `BaseSerialization` decode. | `harness/scheduler/deadlines.sh`, `callbacks.sh`, `task-callbacks.sh`; A/B callback outputs/states and failure messages. | Medium: ExtendedJSON polymorphism/encoded kwargs compatibility, legacy payload shapes, timeout behavior. |
| **C2** (moved) | `feat(callback): slim executor callback child to user callable invocation` — **moved to Rust/minimal child (2026-12-21):** `callback.rs` resolves path/module and `unusual_prefix_` Dag-file framing, formats all 3.4.1 errors, and computes `accepts_context`/`accepts_keyword_args` and callable-result adaptation from raw signature metadata; `deadlines.rs` drives the marker-framed JSON-line RPC in one child process under the C1 timeout; `scripts/executor_callback_child.py` keeps only module/callable loading (including the user Dag file), serde/legacy kwargs inflation, raw signature/error metadata and one small invoke function. | `harness/scheduler/deadlines.sh`, `callbacks.sh`, `task-callbacks.sh`; `scripts/executor_trigger_probe.sh` edge rows for context parameter, callable return factory variants, `unusual_prefix_` success/import failure, missing path and exception message. | Medium: Python signature/callable semantics, Dag-file callback loading (user code), error strings. |
| **C3** (moved) | `fix(compose): replace Python worker healthcheck with native Rust check` — **moved to Rust:** `docker-compose.yaml:160` now runs `airflow-worker --healthcheck` (same binary already in the image) instead of `celery ... inspect ping`; `crates/airflow-worker/src/pidbox.rs` builds the same pidbox `ping` envelope, publishes it on the Redis fanout topic, waits up to 1 s for the matching pong from the named node, and always removes its temporary reply list and `_kombu.binding.reply.celery.pidbox` binding (including on timeout). Interval, timeout, retries and start period are unchanged; external `celery inspect ping` compatibility is preserved. | `harness/worker/pidbox.sh` (external `celery inspect ping` proof, native healthcheck success for the matching node, failure for another node, and no leftover reply queue/binding on the no-worker timeout path), `harness/stack/rust.sh` (all 7 healthchecks), canary after compose up. | Low: healthcheck command availability in image, pidbox compatibility with external `celery inspect ping`. |
| **CZ — moved (2026-12-22)** | `fix(compressed-serialized-dags): rewrite Airflow-compressed serialized Dags to data` — **moved:** Airflow with `[core] compress_serialized_dags=True` stores a Dag as `zlib(json)` in `serialized_dag.data_compressed` and leaves `data` JSON `null`; every Rust reader (`data->'dag'`, scheduler, run creation, clear, details, grid, Execution API) previously saw NULL and `write_dag` returned `Unchanged`, stranding migrated rows. `crates/airflow-db/src/compressed.rs` owns the single decoder (`decode_compressed_payload`: zlib stream, 256 MiB decompressed cap, NUL rejection because jsonb cannot store `\u0000`) and `decompress_serialized_dags`: one cheap existence query, keyset batches over all `dag_version`s, one blob in memory at a time, update only `set data = ..., data_compressed = null where id AND data_compressed = original_blob` so it is idempotent, concurrent-start safe and preserves `id`/`dag_hash`/`created_at`/`last_updated` and the `dag_version` row. It runs in `airflow_db::migrate` (fresh and existing paths) and inside `airflow_db::pool()` before the pool is published (unmigrated DB silent; connection error logged and pool not cached). `write_dag` decodes the stored compressed row for deadline-UUID reuse, bypasses the update throttle for compressed rows, rewrites the compressed latest row in place on hash match (same or moved bundle version; no new `dag_version`, no deadline-row changes) and decompresses a pinned old row when creating a new version; Rust keeps writing uncompressed. `dag_version_diff` decodes valid compressed rows through the same decoder. `clear_api.rs` (`latest_serialized`/`dag_for_version`) returns a Null Dag for rows that stay compressed, proxies them in `clear_run_needs_proxy`/`bulk_clear_needs_proxy`/`clear_partitions_needs_proxy`, and errors inside the transaction instead of letting `verify_integrity` mark every task removed; the scheduler skips such a Dag with one log line instead of failing its loop. **Known limits:** corrupt, NUL-bearing or >256 MiB payloads are logged (`dag_id` + version) and left compressed (never deleted; NUL is the `\u0000`/jsonb limit the reference itself hits when compression is off); an Airflow component still writing compressed rows while Rust runs is picked up only at the next component start or the next Rust `write_dag` (no polling loop). | `harness/api/compressed-dags.sh` A/B on a database seeded by real 3.4.1 with the setting on (3 Dags, two mapped versions, a scheduled Dag: scheduler run, trigger, clear old/new runs on both versions, Dag details, grid, metadata unchanged, 0 fallback lines) and `--scale` (1000 compressed rows through `airflow db migrate`: elapsed + peak RSS, plus `EXPLAIN` of the no-row startup existence query); ignored Postgres tests `crates/airflow-serialized/tests/compressed.rs`, `crates/airflow-dags/tests/compressed_clear.rs`, `crates/airflow-scheduler/tests/compressed.rs`; unit tests for decoder/corrupt/NUL/bomb cap; CI fmt/clippy/tests. | Done: rows that cannot be represented in jsonb stay compressed and route through the existing compressed/legacy fallbacks; mixed Airflow writers need a restart or Rust write. |

### Phase 3 — Remove default Python odds and the fallback api-server from the image

Each row below is an independent PR; all are green alone. Do not start the final delete PR (F14)
until its blocking conditions in this phase have landed.

| ID | PR / scope | Proof | Risk |
|---|---|---|---|
| **F1** (moved) | `fix(compose): seed airflow.cfg with the Rust config writer` — **moved to Rust (2026-12-21):** `airflow-init` (`docker-compose.yaml:197`) runs native `airflow config list >/dev/null`; `airflow_config::seed_default_config()` writes the 3.4.1 default `airflow.cfg` from the generated `default_cfg.txt` template, honoring `AIRFLOW_HOME`/`AIRFLOW_CONFIG` expansion, env→cfg→default precedence for the fernet-key decision, generated sensitive keys, mode `0600`, missing-parent rules and existing-file/`[rust_ui]` preservation; `db migrate`/`users create` stay native. | `harness/stack/rust.sh` fresh volume init; `docs/research/config-precedence` config cases; A/B of generated `airflow.cfg` bytes vs reference (including env overrides, sensitive keys, `[rust_ui]` behavior). | Low/Medium: exact INI formatting/precedence/default file content; volume ownership/chown; init rerun idempotency. |
| **F2** (moved) | `feat(metadata): cache plugin/provider metadata and shape responses in Rust` — **moved to Rust/bounded snapshot:** `crates/airflow-dags/src/metadata.rs` spawns one startup snapshot child (`scripts/metadata_child.py`, `mode: "snapshot"`) returning raw plugins/import errors/providers/config+sensitivity/hook metadata/`ui_translations` and caches it in Rust; shapes config masking, plugin/provider/import-error validation/team filtering/pagination/JSON and cached hook metadata in Rust. `crates/airflow-api-core/src/admin.rs` validates `ConnectionTestBody` and owns the `[core] test_connection` gate, stored-connection authorization/team and stored-vs-transient logic; the child only runs the provider/secret hooks (`Connection.get_connection_from_secrets`, `Connection.test_connection`, `HookMetaService.hook_meta_data`) in short-lived children. `RUST_API_METADATA_REFERENCE=1` selects the previous per-request child (`scripts/metadata_reference_child.py`) for A/B; `RUST_API_METADATA_CHILD` unset still proxies. | `harness/api/plugins.sh`, `connection-test.sh`, `teams-system.sh`, UI parity admin pages; `harness/api/metadata.sh` (freshness after plugin/provider install + restart, A/B latency and spawn counts for repeated `/plugins`, `/providers`, `/ui/connections/hook_meta` and stored connection-test); Rust unit tests for masking/validation/DTO shape. | Medium/High: snapshot invalidation/freshness, provider-installed config keys, team filtering, plugin validation/error ordering, hook metadata shape; keep fallback env for A/B. |
| **F3** (moved) | `feat(extra-links): resolve TaskInstance and task scope in Rust, run only user link methods in Python` — **moved to Rust (2026-12-21):** `crates/airflow-dags/src/extra_links.rs` resolves scope, `TaskInstance` (region/try/archived-attempt semantics), pinned/legacy Dag version and task existence, `multi_team` team lookup, link precedence/visibility, ordering/null coercion/count and JSON/error framing; operator `_operator_extra_links` values read natively from the `xcom_v2`/`xcom_v1` dual store with 3.4.1 `get_many`/`stringify` parity. The plugin link registry comes from the F2 startup metadata snapshot (`extra_link_plugins`); `scripts/extra_links_child.py` only runs a links call for visible plugin links (or custom `[core] xcom_backend`, which routes operator XCom links through the child), reconstructing the serialized task and calling `get_extra_links` only for Rust-selected names. | `harness/api/extra-links.sh` (original vs `--rust`, plus a plugin-link fixture), `list-mapped.sh` (region/loop coordinates), UI task-instance links parity; A/B request latency and child spawn count (default operator links: 0 child spawns per request; plugin registry from the startup snapshot). | Medium/High: plugin link precedence/team visibility, mapped/looped/regional tasks and pinned Dag versions, custom XCom backend boundary; keep child boundary for user plugin code. |
| **F4** (moved) | `feat(ui): serve i18n languages and locale bundles natively` — **moved to Rust (2026-12-21):** `units/ui_i18n.rs` serves `/static/i18n/languages.json` and `/static/i18n/locales/*` from the embedded 3.4.1 bundles plus a plugin `ui_translations` read from the F2 startup snapshot deep-merged with Python `json.dumps` bytes, ETag/304 on locale files and `Cache-Control: no-cache` on the language list; `dynamic_translation_path` and its proxy are removed. | `harness/api/ui.sh`, `harness/ui-parity` English/RTL/locale cases, `harness/api/plugins.sh` plugin locale case; A/B language JSON and locale bundles bytes; assert no `/static/i18n` fallback lines. | Medium: plugin locale merge, exact JSON/bundle parity, cache headers, locale list completeness. |
| **F5** (moved) | `feat(auth): serve FAB login/logout HTML and static assets natively` — **moved to Rust (2026-12-22):** `crates/airflow-api-server/src/units/fab_login.rs` serves `/auth/login[/]`, `/auth/logout[/]`, `/auth/` and `/auth/static/*` natively (embedded 3.4.1 FAB static tree with Flask headers/ETag/304/Range), with Flask-WTF CSRF tokens/400s, Flask-Session `database`/`securecookie` sessions on the shared `session` table and `[api] secret_key` (rotation, `HttpOnly`/`Secure`/`SameSite`, lifetime/max lifetime), exact 3.4.1 login/flash/form-error HTML, FAB `get_safe_url` redirect validation, multipart login forms, `_token` cookie (Secure on HTTPS or `[api] ssl_cert`), `[fab] auth_rate_limit` throttling with periodic expired-window eviction, `WTF_CSRF_SSL_STRICT` Referer checks on effective HTTPS, and logout invalidation. Uvicorn `--proxy-headers` trusts `FORWARDED_ALLOW_IPS` peers for scheme/client (`/auth/login` absolute Location, rate-limit buckets, Flask-Login `_id`), rewrites effective forwarded headers for the fallback child, and forwards the public Host; `[fab] enable_proxy_fix` and any webserver_config.py key outside the conservative safe allowlist (changed `SECRET_KEY`/`WTF_CSRF_SECRET_KEY`, `RATELIMIT_*` storage/keys/limits, `SESSION_COOKIE_DOMAIN`/`PARTITIONED`, custom views/templates, hooks or app mutators) stay on the reference fallback, as do LDAP/OAuth/REMOTE_USER/custom manager/theme/non-English locale; token login fails closed to the fallback when its rate-limit snapshot is absent. `/auth/users/*` and `/auth/roles/*` remain for F5b. | `harness/api/auth.sh`, `session.sh` (login HTML bytes, CSRF/form errors/flash, cookies/redirects, logout chain, static assets, multipart, proxy headers trusted/untrusted, spoofed-X-Forwarded-For rate limiting, HTTPS Referer strictness, enable_proxy_fix, changed SECRET_KEY, metadata gate cases, empty fallback log), `token.sh`, `harness/api/ui.sh`, `harness/ui-parity` login routes; A/B login flow bytes/cookies/redirects; fallback log empty for the native login tour. | Medium/High: FAB HTML/asset fidelity, cookies/redirects/CSRF/session behavior, third-party assets, login/logout edge cases, proxy-header trust boundaries and webserver_config.py drift. |
| **F5b** | `feat(auth): serve FAB security pages/iframe natively` — replace proxied FAB security pages/assets (`/auth/users/*`, `/auth/roles/*`, ... iframe entries) with a native security surface or native pages per ADR-106; remove the remaining `/auth/*` proxy hits after F5. | `harness/api/permissions.sh`, `simple-auth.sh` ui-roles, `harness/ui-parity` security/RT-32 routes; A/B security page content and deep links; fallback log empty for the security tour. | Medium/High: FAB security page/iframe fidelity, browser assets/deep links, permission rendering, legacy security URLs. |
| **F6** (moved) | `feat(api): native readable-Dag filtering for restricted readers` — **moved to Rust (2026-12-22):** routes 8, 14, 30, 31, 33, 67, 88, 89, 90, 91 serve SimpleAuthManager and FAB natively with the 3.4.1 readable filters applied in SQL before count, ordering and pagination: `dagStats` (`ReadableDagRunsFilter`), `xcomEntries` (`ReadableXComFilter`), `hitlDetails` (`ReadableTIFilter`), `importErrors` list/item (per-file readable Dags matched on `relative_fileloc` + `bundle_name`, `All Import Errors` for rows with no registered Dag including NULL bundle, stacktrace redaction against the complete file Dag set and 404-before-403 item order), `eventLogs` list/item (`PermittedEventLogFilter`, `All Audit Logs` for NULL-dag rows, row-based item authorization with 400/403/404 ordering and query `dag_id`), `assets` (all assets stay visible, nested Dag/task references narrowed, `Assets` + `Asset Aliases`), `assets/events` and `upstreamAssetEvents` (`PermittedAssetEventFilter` + by-asset, created runs narrowed, NULL-source and deleted-asset events kept). `GET /api/v2/assets` and `upstreamAssetEvents` join the Simple multi-team allowlist; the `require_unfiltered`/`global_reader` prechecks are removed, and an auth manager that is neither Simple nor FAB stays proxied. | `harness/api/permissions.sh` (FAB one-Dag/empty-Dag/all-views/admin leak fixtures for every route), `token.sh` (0 fallback lines), `simple-auth.sh` roles, `teams-browse.sh`/`teams-graphs.sh`/`teams-system.sh`, Viewer probes; A/B row totals/redaction for restricted users. | High: data disclosure if filter misses a join/row; permission semantics per route, `All Import Errors`/`All Audit Logs`, wildcard `~`, 403/404 ordering. |
| **F7** (moved) | `feat(api): native list filters for Dag lists and stats` — **moved to Rust (2026-12-21):** `/api/v2/dags` parses every 3.4.1 query key natively (limit/offset, tags + tags_match_mode, owners, dag_id/display-name pattern and prefix, exclude_stale, paused, has_import_errors, last_dag_run_state, bundle_name/version, has_asset_schedule, asset_dependency, dag_run start/end date ranges, dag_run_state, order_by with aliases and PK tie-break, is_favorite scoped to the caller id, timetable_type, is_scheduled) with pydantic 400/422 bodies and latest-run join semantics; `/dagTags`, `/dagStats` and `/dagWarnings` validate and apply all keys natively, accepting importer `namespace:name` warning types and ignoring unknown keys like FastAPI. `dags_or_proxy`/`needs_reference` no longer cover the family; F6 restricted-reader prechecks/scopes stay unchanged. | `harness/api/list-filters.sh` (A/B for every allow-listed `/dags` filter, pattern escaping and invalid 400/422 bodies plus dagTags/dagStats), `list-cursor.sh`, `dag-warnings.sh`, `dag-details.sh`, `permissions.sh`; fallback log empty for the family. | Medium: SQL/order/filter semantics, pydantic validation 400/422 bodies, cursor/sort edge cases, restricted-reader composition with F6. |
| **F8** (moved) | `feat(api): native list filters for DagRun and task-instance lists` — **moved to Rust (2026-12-22):** `.../dagRuns` parses every 3.4.1 query key natively (state/run_type transforms, run_after/logical_date/start_date/end_date/duration/updated_at ranges, conf_contains, dag_version, bundle_version, teams, tags + tags_match_mode, run_id/triggering_user_name/dag_id patterns and prefixes, partition_key patterns with literal `|`, consuming_asset_pattern and partition_date_gte/lte from the serialized timetable window; unknown keys ignored, pydantic 400/422 bodies, cursor/order semantics); `.../taskInstances` applies all 3.4.1 keys (updated_at/duration ranges, task_display_name/dag_id/run_id/pool/queue/operator/rendered_map_index patterns and prefixes, version_number, try_number, operator, task_group_id, teams, map_index, region_id/region_index with pairing 400, loop_id/iteration dynamic-region filter, wildcard `~` scopes, cursor); `.../listMapped` applies its full filter set (no cursor/teams/task_group_id), includes `working_set` and region coordinates in its pre-filter 404 check and returns filtered `total_entries`. `needs_reference` no longer covers these routes, and the restricted-reader wildcard proxies on routes 9 and 15 are gone, with native readable-Dag scoping verified against 3.4.1 for FAB per-Dag, Simple and multi-team readers; F6 prechecks/scopes on the other routes stay unchanged. | `harness/api/list-filters.sh` (all new filters, pattern/escape/pydantic 400/422 bodies, wildcard scopes and fallback log empty), `list-cursor.sh`, `list-mapped.sh` (listMapped filters, region/loop coordinates, validation), `permissions.sh` (FAB role limited to one Dag), `teams-browse.sh` + `teams-*` lists (Simple/multi-team restricted readers), `task-group-patch.sh`; A/B filters/order/cursors. | Medium: filter matrix, region/loop/map-index coordinates, cursor shape hashes, sort tie-breakers, total_entries semantics. |
| **F8b** | `feat(api): native filters for DagVersions and XCom lists` — finish query key support on `.../dagVersions` and `.../xcomEntries` (including nested wildcard variants and `deserialize`/`stringify` combinations already ported) and remove their `needs_reference` fallbacks. | `harness/api/list-filters.sh`, `xcom.sh`, `list-mapped.sh`, `dag-version-diff.sh`; A/B filters/order/pagination; fallback log empty. | Medium: XCom query/projection semantics, ordering/exclusions, DagVersion pagination. |
| **F9** | `feat(api): native bulk Dag/DagRun/TI writes and deletes for all auth managers` — remove the `SimpleAuthManager + multi_team` gate so native handlers serve FAB/non-multi-team too for bulk Dag/run/TI writes (`PATCH /dags`, `/dags/bulk`, `/dags/{id}/dagRuns`, `.../taskInstances`) and deletes (`DELETE /dags/{id}`, delete TI). | `harness/api/writes.sh`, `run-delete.sh`, `bulk-clear.sh`, `teams-writes.sh`, `teams-writes-bulk.sh`, `harness/api/teams-writes-ui.sh`; A/B for FAB and Simple roles; fallback log empty. | High: authorization/team scoping for all managers, audit logging, 409/422 ordering, run/TI bulk semantics. |
| **F9b** (moved) | `feat(api): native bulk pool/variable/connection writes for all auth managers` — **moved to Rust (2026-12-22):** `crates/airflow-conn/src/bulk.rs` owns the pool/variable/connection bulk services (one transaction per request; caught HTTP/Validation errors per action keep earlier results, unhandled validation/IntegrityError rolls back all, unique violations map to the 409 body), Fernet encryption/key-list on single and bulk writes, reference action_on_existence/non_existence and partial-success/error-list semantics; `crates/airflow-api-core/src/admin_write.rs` owns pydantic/FastAPI validation for single and bulk bodies (`update_mask`, defaults, `team_name` multi-team validator, duplicate error lists); `units/airflow_conn.rs` is HTTP glue with unified FAB/Simple/non-multi-team permission checks per action/entity (existing-row team lookup and body destination team, prefix `SimpleAuthManager + multi_team` gate removed), reference auth/audit ordering and masking, and the new native `PATCH /api/v2/pools` route (added to the team-native allowlist). Simple and FAB (multi-team or not) serve every pool/variable/connection write shape natively; an auth manager that is neither Simple nor FAB stays proxied by the route gate. | `harness/api/writes.sh` (default FAB admin + restricted FAB role A/B single/bulk pools, variables and connections with DB row and audit-log dumps, fallback log empty), `harness/api/teams-admin.sh`, `harness/api/teams-writes-admin.sh`, `harness/api/teams-writes-bulk.sh` (Simple multi-team bulk pools/variables/connections + mixed-team denials + non-multi-team native assertions), `harness/api/teams-writes-ui.sh`; fallback log empty. | High: authorization/team scoping, validation/constraint/409 bodies, bulk action semantics, transaction rollback scope, secret encryption/masking. |
| **F9c** | `feat(api): native XCom, HITL and asset-event writes for all auth managers` — remove the multi-team gates from XCom POST/PATCH/DELETE, HITL PATCH and `POST /assets/events`; decide and implement the legacy `xcom_v1` row policy natively instead of proxying when legacy rows exist (`xcom_write.rs:323-331`). | `harness/api/xcom.sh`, `hitl-details.sh`, `writes.sh`, `teams-writes-admin.sh`, `teams-writes-ui.sh`; A/B legacy and native XCom/HITL/asset-event writes; fallback log empty. | High: XCom encoding/legacy shapes, HITL authorization/validation, asset-event semantics, team scoping. |
| **F9d** | `feat(api): provider-sensitive connection extra parity` — connection `extra` fields that a provider declares sensitive (`conn-fields` with `format: password`) are masked in 3.4.1 responses (`redact_provider_sensitive_extra`) and restored on update (`restore_provider_sensitive_extra`, only when `conn_type` did not change). Rust currently masks and restores only the fixed list of secret names (`should_hide_value_for_key`); with the providers of the 3.4.1 image every declared key is already on that list, so today only third-party providers are affected. | New provider-boundary A/B harness with a third-party provider declaring a non-standard sensitive key: redacted GET response and masked update restoring the stored value when `conn_type` is unchanged, versus masked value handling when `conn_type` changes; fallback log empty. | Medium: provider metadata discovery and sensitive-field masking/merge semantics. |
| **F10** | `feat(api): native missing OpenAPI operations` — add native handlers/methods for `POST /api/v2/connections/defaults`, `POST /api/v2/connections/enqueue-test` (and fix `GET /connections/enqueue-test` wildcard precedence), `POST /dagRuns/list`, `POST /taskInstances/list`; remove those route-table method fallbacks. | New route A/B probes against the recorded 3.4.1 contract plus `harness/api/connection-test.sh`, `list-cursor.sh`, `list-filters.sh`, `harness/api/list-mapped.sh`; assert no fallback log lines. | Medium: pydantic 422/400 bodies, connection test/defaults behavior, batch-list semantics, wildcard route precedence. |
| **F10b — moved (2026-12-22)** | `feat(api): native clear variants and dry-run shapes` — **moved:** `crates/airflow-dags/src/clear_api.rs` owns 3.4.1 pydantic-equivalent validation/422 ordering for `DAGRunClearBody`/`BulkDAGRunClearBody`/`ClearPartitionsBody`, dry-run collections (full rows/sorted `NewTaskResponse`), real single/bulk clear (`only_failed`/`only_new`/`run_on_latest_version`/`note`, one transaction with rollback, `verify_integrity` for new versions), mapped expansion (legacy superseded rows + `dynamic_region`, region-row successors), bulk partition selectors/dedupe/400-404 ordering, and partition clear selectors/date-window localization/`clear_task_instances` counts; old `*_supported` proxy declines removed. Loop-aware clear remains proxied as internal follow-up **F10b-loops**; custom/plugin timetable date-window clears stay Python (U provider code). | `harness/api/clear-run.sh`, `bulk-clear.sh`, `clear-partitions.sh` (A/B body + DB dumps for dry-run/flag/only_new/run_on_latest/note/mapped/partition cases, fallback log empty), `harness/dags/manual-interval.sh`, `harness/scheduler/backfills.sh`; CI fmt/clippy/tests. | Done: mapped/loop expansion edge shapes covered for mapped runs; loop gate/fork semantics and mapped-in-loop expansion remain for F10b-loops. |
| **F10b-loops** | `feat(api): native loop-aware clear shapes` — port the remaining internal clear proxy: `clear_task_instances_for_runs` loop-gate splitting, `select_loop_clear_scope`/`DynamicRegion.fork_family` later-iteration superseding, and loop-tied mapped expansion for single/bulk clear and `clearPartitions` `clear_task_instances`; remove the loop checks in `clear_run_needs_proxy`/`bulk_clear_needs_proxy`/`clear_partitions_needs_proxy`. | `harness/api/clear-run.sh`, `bulk-clear.sh`, `clear-partitions.sh` plus loop fixtures from `harness/api/list-mapped.sh`; A/B calls + DB dumps (`task_instance`, `dag_run`, `dynamic_region`, `log`) for cleared loop runs; fallback log empty. | High: loop pass ownership/fork lineage, later-iteration archive semantics, mapped tasks inside loops. |
| **F10b-version-edges** | `feat(api): native mapped/executor_config version-changing clears` — port `_check_for_removed_or_restored_tasks` (`NotMapped` sentinel return, `_is_first_slot_of_untouched_region`, literal count bounds, `NotFullyPopulated` `get_mapped_ti_count`) and Python pickling of task `executor_config` (or a provider-boundary serializer) so version-changing clears on mapped Dags or tasks with `executor_config` no longer proxy; remove those checks from `clear_run_needs_proxy`/`bulk_clear_needs_proxy`/`clear_partitions_needs_proxy`/`clear_task_instances_needs_proxy`. | `harness/api/clear-run.sh` mapped more/fewer/mapped->plain/plain->mapped and executor_config same/new-version cases; A/B DB dumps of TI fields, regions and executor_config bytes; fallback log empty. | High: mapped-region semantics and Python pickle/k8s object fidelity. |
| **F10b-mutation-hook — part 1, run creation (2026-12-23)** | `feat(dags): call task_instance_mutation_hook on run creation` — **moved to Rust:** `crates/airflow-dags/src/ti_mutation.rs` detects `airflow_local_settings` and `airflow.policy` entry points once per process through one probe child (it imports airflow only when a candidate exists, and a failed probe is fatal, never "no hook"); when a hook is registered, one long-lived child holds the user code (`scripts/ti_mutation_child.py`, the parent never imports it) and runs the hook over batches with rebuilt `TaskInstance`/`DagRun`/task objects and the same number of calls 3.4.1 makes at each place, under one 30 s deadline per call and recycled on idle, batch count and failure. `create_task_instances` merges the changed columns over the inserted row and writes them with one `jsonb_populate_record` update per batch. No hook: no Python per run or per task, same SQL as before. Wired for run creation from the API, scheduled and asset runs, backfills, operator triggers and the missing-task reconcile. Remaining: clear/restore and the per-existing-instance calls of `verify_integrity` (PR 3), mapped expansion (`_add_and_prime_mapped_ti`, `_revise_map_indexes_if_mapped`, PR 4 after #277). Retry refresh at scheduling (`schedule_tis`) is now handled by this PR. | `harness/api/mutation-hook.sh` (new `api/mutation-hook` step of `harness/all.sh`): fixture `airflow_local_settings.py` rewriting queue, pool and priority_weight from try_number and operator plus an in-place executor_config change; A/B of `task_instance` rows for API, scheduled and backfill run creation, six Dag versions in one child and a raising hook (500, no run); `crates/airflow-dags/tests/ti_mutation_db.rs` for the batch update; fake-child unit tests for restart after idle/batch limit, a dropped call, the four-Dag LRU and an answer id mismatch. | High: user code boundary, the hook may rewrite arbitrary TI columns, and the transaction stays open while Python runs (as in 3.4.1). |
| **F10b-executor-config** | `feat(api): preserve executor_config on run creation` — `dags_write.rs:568` writes an empty pickled `{}` for every task's `executor_config` on run creation, so a KubernetesExecutor task with `pod_override` loses its pod spec before it is ever cleared; serialize the task's `executor_config` (same Python pickle/provider boundary) or proxy before writing. | Run-creation A/B fixture with a task `executor_config` (`pod_override`/dict) dumping stored bytes; fallback log empty or explicitly proxied shape documented. | High: Python pickle of `k8s.V1Pod`/arbitrary configs. |
| **F10c** (moved 2026-12-22) | `feat(api): native remaining edge shapes for backfills, dag-version diff and dependencies` — **moved to Rust (2026-12-22):** `crates/airflow-ops/src/backfill_create.rs` owns full `BackfillPostBody` validation/errors (including reserved `dag_run_conf` keys), compressed Dag payloads, built-in timetable planning via `airflow-timetable` (including `CronPartitionTimetable` and `Asset*Schedule` with built-in inner), `dag_run_conf`, `drain_dag`, `run_on_latest_version`, partition rows/dry-run and one transaction (`backfill` + `backfill_dag_run` + `dag_run`/TIs), with a per-Dag advisory lock, savepoint handling for scheduler-inserted runs, 55P03→503, and shared `airflow-dags::clear` engine reuse (`clear_selected`) for exact finished-run reprocess shapes evaluated on effective tasks (`serialized_tasks` folds `client_defaults.tasks`/config defaults through `tasks.rs::effective_task`, including relatives' `priority_weight`) with `definition_version`, task/run carriers from `task_carrier.rs`, preserved same-version `executor_config` bytes and `recalculate_queued_at_deadlines` inside `touch_run`; dry-run reprocess is always native, and unsupported create reprocess proxies after explicit rollback. Proxied create-reprocess shapes: `run_on_latest_version=true`; mapped/loop/unported selection; `is_stub=true`; `_operator_name` different from `task_type`; `weight_rule` outside `absolute`/`downstream`/`upstream` or null; non-integer `retries`; non-empty `executor_config` on a different definition version or with no stored bytes; differing/compressed/missing run version; task rows absent from the serialized Dag. Unset `RUST_API_BACKFILL_CHILD` proxies custom timetables (one bounded child spawn otherwise, zero built-ins). `crates/airflow-dags/src/dag_version_diff.rs` decodes compressed/string rows through the shared `airflow_db::decode_compressed_payload`, converts `__version` 1 (dataset→asset, `schedule_interval` compat timetables), bumps 2→3 and folds `client_defaults` (outer + mapped `partial_kwargs`); route precheck/`unavailable_native` removed. `crates/airflow-dags/src/dependencies.rs` resolves scope/regions natively, decodes compressed serialized rows through the shared decoder, returns empty deps for missing version/task, and computes date/future/task-concurrency/team-pool/working-set reasons. | `harness/api/backfills-create.sh` (40 calls + 19 dump blocks incl. per-task reprocess fields/version, version change with non-default weights/retries, config-default parse with `AIRFLOW__CORE__DEFAULT_TASK_RETRIES`/`AIRFLOW__OPERATORS__DEFAULT_QUEUE`, plain-dict `executor_config` unpickled compare, native reprocess dry-run, mapped proxy, parallel 200/409, savepoint race, Asset*Schedule custom child, built-in spawns=0/custom=1/request; fallback log only the 2 intentional reprocess proxies and no dry-run line), `dag-version-diff.sh` (28 calls), `dependencies.sh` (21 reads), `harness/scheduler/backfills.sh`, `clear-run.sh`, `bulk-clear.sh`; A/B identical; Rust unit tests for v1/client_defaults/partition/dependency/wrapper-child/lock bodies and reprocess effective-task shape checks a–e. | High: serialized legacy decoding, timetable/backfill semantics, future-time reason strings, region/team dependency resolution; clear-engine exactness remains follow-up. |
| **F10d** | `feat(api): native validation and config/metadata edge responses` — port the remaining validation/safety-net responses instead of proxying: config expose/masking (`route_2`/`3`, `metadata_child` config mode), invalid metadata query params, plugin/provider/non-Simple claims fallbacks, `dagBundles` `Unsupported` query shapes (`system.rs:73,96,120`), SimpleAuth malformed login body error text (`simple_auth.rs:85`), and remaining metadata simple-auth/team decline paths. | `harness/api/simple-auth.sh`, `plugins.sh`, `dag-bundles.sh`, `token.sh`, `permissions.sh` plus targeted config-expose/malformed-body A/B; fallback log empty for those routes. | Medium: exact pydantic/FastAPI error bodies/status ordering, config masking, plugin/provider validation parity. |
| **F10e** | `feat(logs): route remote/custom logging handlers through the provider boundary` — replace the `logs`/`externalLogUrl` proxy for remote logging, custom logging config classes/readers/timestamp parsers and custom templates with a bounded provider hook invocation (custom log handlers are user/provider Python code) while keeping local log reads, continuation tokens, worker/triggerer log servers and URL formatting native; remove `logs.rs:411-527,615-618` proxy conditions where native. | `harness/api/logs.sh`, `harness/api/dag-details.sh`, `harness/api/task-instance-dry-run.sh`, custom-logging fixture parity; A/B local vs remote/custom handler cases; fallback log empty. | High: provider hook API surface (read/serve/external URL), custom Jinja log templates, timestamp parser behavior, signatures/streaming headers. |
| **F11** | `feat(api): retire method fallbacks and route `route_60`/`route_113` ownership` — after F5-F10e, replace the 103 `.fallback(original::proxy)` entries with native 405/`Allow` parity (keeping only deliberate unknown-GET `api_catch_all`), remove the 36-pattern `UI_API_PATTERNS` proxy path (`route_60:1871`) and `page_or_proxy` final proxy (`airflow_ui.rs:534`); ensure the React escape hatch is explicitly documented as out of packaged default or removed. | `harness/api` full corpus (including 405/404/`Allow` probes), `ui.sh`, `harness/ui-parity`, `token.sh`, `simple-auth.sh`; assert `RUST_FALLBACK_LOG` has zero lines for targeted routes and a new guard checks method parity. | Medium: 405/Allow/404 byte quirks, route shadowing, unowned paths, React mode expectations; lands alone after the behavior PRs above are already on `origin/main`. |
| **F12** (partial, moved 2026-12-22; continuation) | `feat(cli): port core internal airflow CLI admin commands` — **moved to Rust in `crates/airflow-cli` (called from `airflow.rs` before the fallback):** `pools get/set/delete/import/export`, `variables get/set/delete/import/export`, `connections get/add/delete/import/export`, `variables list`/`connections list` `--show-values`/`--hide-sensitive` and `--output table`, JSON and `.env` import/export, `AIRFLOW_VAR_*`/`AIRFLOW_CONN_*` precedence, hidden-source warnings and Python-compatible rich tables. The continuation adds `connections create-default-connections` (62 built-in default rows, skip existing), `db check`, `db check-migrations` (already migrated), `db reset --yes` (drops only the bundled Airflow core + FAB tables, both version tables, `_airflow_moved*` tables and the schema's sequences in one transaction under the migrations advisory lock, preserving user objects and existing Celery result tables; recreates the fresh 3.4.1 schema, both Alembic heads, default pool and log templates; `--skip-init` drops only; non-empty `sql_alchemy_schema` or non-public `current_schema()` falls back before writing/printing), `db shell` (PostgreSQL), `jobs check` `--local` and edge flags, `users list` (table/JSON) and `users delete` (FAB auth manager only; ambiguous case-insensitive matches delete nobody, deleting a user nulls `created_by_fk`/`changed_by_fk`). **Remaining on the P0 fallback:** database cleanup family `db clean`/`export-archived`/`drop-archived`/`downgrade` (own follow-up PR; scale work), YAML import/export (no YAML crate in `Cargo.lock`), `connections test` (provider hook), `config lint`/`update`, `info`, `tasks` admin operations, `users create` argparse/invalid-role shapes, `db reset` without `--yes`, with non-FAB `[database] external_db_managers`, or in a non-public schema, `db check` failure/retry, `db check-migrations` timeout, `db shell` non-PostgreSQL drivers, `users list`/`delete` under non-FAB auth managers, and argparse help/error plus uncaught-traceback shapes. | `harness/cli/admin.sh` A/B on an isolated database (original vs rust stdout/stderr/exit/rows, zero `RUST_FALLBACK_LOG` lines for ported shapes, schema dump + Alembic heads + seed parity of `db reset` against a fresh reference init, plus `db reset --yes`/`--skip-init` A/B with user tables/rows, user sequence, user FK to an Airflow table, existing Celery tables and moved-prefix tables, ambiguous Bob/bob delete leaving both users, creator delete nulling `created_by_fk`/`changed_by_fk`, non-public-schema reset via `sql_alchemy_schema` and DSN `search_path` preserving public.connection rows, and non-FAB auth manager fallback), `harness/cli/db-shell.sh` A/B (fake `psql` environment under a pty), `harness/cli/fallback.sh`, `harness/stack/rust.sh`, `cargo test -p airflow-cli`; `harness/api/users.sh` unchanged. | Medium: byte-identical rich table/help/error/exit codes, config/env precedence, masking; keep P0 fallback for the listed unported commands. |
| **F12b** | `feat(cli): port metadata listing and keep Python only for CLI user-code commands` — port `plugins list`/`providers list` via the F2 snapshot; route CLI user-code commands (`dags test`, `tasks test`, `dags reserialize`, plugin/provider user code) through the slim user-code helper; remove the `run-original-cli.sh` fallback and the P0 Python CLI fallback for internal commands. | CLI replay corpus for metadata and user-code commands, `harness/stack/rust.sh`, packaged-image smoke (no exit 127), `harness/api/plugins.sh`; `RUST_FALLBACK_LOG` no CLI fallback lines. | Medium: CLI output tables/errors, parser/reserialize helper parity, user-code CLI commands still need Python runtime. |
| **F13** | `refactor(api): remove the fallback Python api-server child and proxy transport` — delete `Original::start` and `original::proxy` (`original.rs`), `RUST_ORIGINAL_COMMAND`, `RUST_ORIGINAL_UNIT_*` kill switches, `.fallback(original::proxy)` entries, `route_113` proxy fallback, `scripts/run-original-stack.sh`, `scripts/run-original-cli.sh`, compose fallback env lines, and the fallback api-server wiring from `docker-compose.yaml`/Dockerfile; keep the Airflow 3.4.1 Python runtime in the image for (U) user Dag/operator/trigger/plugin execution. Update `docs/MAP.md` only if its rows change scope. | Full `harness/all.sh` + `harness/stack/rust.sh` (7 healthchecks + canary) + `harness/ui-parity` + API/CLI/team suites with a new assertion that `RUST_FALLBACK_LOG` is absent/empty and no `python3.13 -m airflow api-server` process exists; `cargo test` for API server; grep proves zero `original::proxy` occurrences. | High: any missed route returns 404/500 instead of delegating; airtight coverage check required; do only after F1-F12b and Phase 2 blockers are merged and fallback log is zero across suites. |

### Task-instance effective settings (TC)

| ID | PR / scope | Proof | Risk |
|---|---|---|---|
| **TC — moved (2026-12-22)** | `fix(dags): apply effective task settings to task instances` — **moved to Rust:** `crates/airflow-dags/src/task_settings.rs` shares the `effective_task` fold (`client_defaults.tasks` < `partial_kwargs` < outer payload, mapped `task_display_name`/`_task_display_name`, `_operator_name`, `is_stub`, numeric `retries` int/float, `pool`, `pool_slots`, `queue`, `priority_weight`, `weight_rule` incl. `null -> absolute`, `executor`, `executor_config`, dates and retry fields) across `create_task_instances`, `task_instance_patch`, `schedule_ready` and the Dag task read; `DagTasks` builds all effective tasks once and computes priority weights over effective relatives with one adjacency build and bit-set transitive closures (no per-task rescan), summing in `i128` and clamping each input and total to the `task_instance.priority_weight` integer range (`db_safe_priority`, `INT4`) so large sums cannot overflow the column. `create_task_instances` takes the full `serialized_dag.data` root; API, operator trigger, backfill and scheduler callers pass it; every task keeps the single placeholder row (`region_index` -1) as on main, with its effective mapped settings, while per-row mapped expansion is row SC2; `schedule_ready` caches effective tasks per `dag_version_id` + `dag_hash` (a version row can be rewritten in place) and drops entries of Dags without active runs, resolves the previous run for `depends_on_past`/`wait_for_downstream` like `PrevDagrunDep`, and computes `retry_deadline` (retry override, exponential backoff, `max_retry_delay`, previous-attempt end date) with the effective fields. `executor_config` is decoded from `BaseSerialization` and pickled natively as protocol 5: plain values, nested dicts, tuples, sets, `datetime`, `timedelta`, `timezone`, and a top-level `pod_override` envelope; unsupported encodings — every other `DagAttributeTypes` kind (`dag`, `operator`, `asset_event_accessors`, `asset_event_accessor`, `taskgroup`, `edgeinfo`, `param`, `xcomref`, `asset`, `asset_alias`, `asset_any`, `asset_all`, `asset_ref`, `asset_unique_key`, `asset_alias_unique_key`, `connection`, `arg_not_set`, `task_callback_request`, `dag_callback_request`, `task_instance_key`, `deadline_alert`, `mapped_argument`, `relativedelta`, `airflow_exc_ser`, `base_exc_ser`), plus `k8s.V1Pod` outside the top-level `pod_override` key and non-dict configs — make the REST trigger proxy before any write and log a scheduler error naming `dag_id`/`task_id`/type. The Rust task-instance reader strictly decodes plain-value pickles for `str(value)` and keeps the previous `"{}"` for object pickles (datetime/timezone/old raw `V1Pod`) and for a serialized `pod_override` envelope that the reference result processor turns into a `V1Pod`. Custom `PriorityWeightStrategy` values warn and fall back to downstream (TCc); `task_instance_mutation_hook` stays uncalled and is tracked by the existing `F10b-mutation-hook` row; the already-merged clear paths call the shared `tasks::effective_task` and `priority_weight` wrapper without editing `clear.rs`/`clear_api.rs` here. | `harness/api/task-instance-settings.sh original` vs `--rust`: fixture Dag with plain, decorated, stub, mapped and date-filtered tasks setting each field, versioned with a real 3.4.1-generated `client_defaults.tasks` variant, triggered by API and by schedule for both variants; compares every task-instance settings column including unpickled executor_config values/types; scheduler A/B for mapped `trigger_rule=all_done` and `depends_on_past` from `partial_kwargs` and for retry deadlines from explicit fields, `partial_kwargs` and `client_defaults` (with and without defaults); a plain executor_config API read matches `str(dict)` and object/pod rows keep the `"{}"` fallback; an unsupported executor_config Dag proxies the API trigger before writing (fallback log) while the scheduler logs `dag_id`/`task_id`/type and writes no run; proves an unmapped `retries=2` task retries to `try_number=3` and succeeds on the native stack; unit tests for the effective fold, weight graph/clamp, retry deadline vectors, numeric coercion and pickle roundtrip. Run-creation time for a 1000-task Dag before/after is recorded in the PR body. | Done: existing rows in user databases are not migrated; exact `k8s.V1Pod` API/UI string, custom weight rules and mutation hook remain follow-up rows; unsupported executor_config types still need the reference fallback. Known gap: a literal mapped task gets one placeholder row here versus N expanded rows in the reference (row-count difference, same settings), tracked by SC2. |
| **TCb** | `feat(api): render k8s.V1Pod executor_config strings without Python` — the task-instance API/UI renders `str(task_instance.executor_config)`; rows whose pickled dict holds an object pickle (datetime, timezone, old raw `V1Pod`) or a serialized `pod_override` envelope that the reference result processor turns into a `V1Pod` keep today's `"{}"` fallback in the strict reader. Reproduce the reference `str(V1Pod)`/object repr (value and types) without resolving Python globals. | A/B task-instance and try reads over reference-written pickled configs (plain dict, `pod_override` V1Pod, `datetime`, `timedelta`, `timezone`) against 3.4.1; strict-reader bounds/opcode tests; `harness/api/task-instance-settings.sh`. | Medium: k8s model field defaults/version drift; never resolve arbitrary global names. |
| **TCc** | `feat(scheduler): run custom PriorityWeightStrategy plugins for effective task weights` — `weight_rule` can name a user/plugin `PriorityWeightStrategy` class; today it warns and uses downstream. Port plugin resolution at the boundary (Python child or bounded hook) while built-in `absolute`/`upstream`/`downstream` stay native, and keep the warning until then. | Plugin strategy fixture A/B against 3.4.1 for `priority_weight` on plain and mapped tasks with client defaults; warning log assertion; scheduler readiness/canary unchanged. | Medium: user code boundary, plugin registration snapshot and serialized strategy names. |

### Suggested ordering of the first PRs

1. **P0** (broken packaged CLI fallback — small, unblocks parity testing of subsequent CLI work).
2. **D1** (warm parse pool) and **D2** (incremental change detection) first among the scale work;
   these are independent of each other and each is green alone, but land them before D3-D6 so every
   later parse change benefits from cheaper spawns and faster change pickup.
3. **D3** (Rust bundles/discovery), **D4** (built-in next_dagrun), **D5** (DagSerialization), **D6**
   (parse post-processing) as separate PRs.
4. **W1-W4b, W5**, **T1-T2**, **C1-C3** in worker/triggerer/callback order; do not wait for D5/D6.
5. **F1-F12b** in the listed family order, then **F13** last.

---

## 5. Open decisions and risks

1. **Plugins/providers are allowed Python (U), but not as per-request interpreters.** The metadata
   and extra-links children currently pay a cold Airflow import per request. Replace the process
   model with a cached snapshot/warm hook runner while keeping user/provider code in Python; the
   HTTP/API schema, validation, masking and pagination stay Rust (I). Provider hooks and secrets
   backends remain an explicit extension boundary with freshness/restart semantics documented.
   **Moved in F2/F3:** one startup snapshot child cached in Rust (fresh on restart, also carrying
   the plugin extra-link registry), short-lived hook children only for connection tests, and the
   extra-links child only for visible plugin links or a custom `[core] xcom_backend`; default
   operator XCom links resolve natively.
2. **Serialized schema ownership (D5).** **Moved to Rust (2026-12-21):** `airflow-serialized`
   builds the 3.4.1 document from the child's neutral IR; the old child path stays behind
   `RUST_DAGPROC_SERIALIZER=python` for A/B. Unknown IR constructs (for example a provider class
   overriding `get_serialized_fields`) fall back to `DagSerialization.to_dict` for that Dag only
   (logged; 0 on the corpus), so schema drift stays contained to the fallback path. Keep
   `harness/dagproc/serializer.sh` and `daemon.sh` green on any Airflow upgrade before removing the
   Python serializer.
3. **Plugin timetables, custom Jinja callables, custom logging handlers and provider hooks remain
   Python (U).** Built-in timetables/template engine/log reading/log shipping stay (I) and move to
   Rust. The boundary rule is user/plugin/provider code, not "any Python import named airflow".
4. **Legacy XCom rows / compressed or v1 serialized payloads.** XCom writes currently proxy when
   any `xcom_v1` row exists (`xcom_write.rs:323-331`); row CZ rewrites valid Airflow-compressed
   `serialized_dag` rows to `data` at startup/migrate and `dag_version_diff` decodes valid
   compressed rows via the shared decoder, while corrupt/`\u0000`/oversized compressed rows (the
   jsonb NUL limit) and v1/`client_defaults` rows still proxy. Decide whether to port legacy
   decoding natively or keep a bounded migration/fallback; do not let it block default-path writes.
5. **React UI escape hatch.** `AIRFLOW__RUST_UI__MODE=react` is non-default but keeps all 36
   `UI_API_PATTERNS` and page proxies alive. Either document it as unsupported after F11 or keep a
   separate compatibility mode; do not let the default rust path's correctness depend on it.
6. **Packaged CLI fallback was broken before P0.** §1.9's exit-127 repro was fixed by P0, which
   runs the image Python CLI through `python3.13 -m airflow` for temporary feature parity; F12/F12b
   and F13 must then remove that fallback and keep only user-code CLI commands (`dags test`,
   `tasks test`, user plugin/provider listing) on Python.
7. **Measurement limitations.** `RUST_FALLBACK_LOG` records `original::proxy` calls and CLI
   fallbacks (`original.rs:250-252`, `airflow.rs:428`), not child spawns; child process counts in
   this audit come from code paths, not a single counter. Add a child-spawn counter/log to the
   harness when proving D1/D3/F2/F3 so "no Python child when idle" is asserted, not inferred.
8. **Execution API and worker compatibility.** The native Execution API router is already mounted
   in-process (`main.rs:24-28`, `units/mod.rs:118-137`); keeping `/execution/*` native while
   shrinking the worker supervisor must preserve the worker/parent JWT, version negotiation,
   reschedule/HITL/state-store semantics and canary behavior proved by `harness/execution/*.sh`.

## SC1: scheduler core state (2026-12-22)

| Item | Today |
|---|---|
| `DagRun.update_state` com folhas efetivas, deadlock e `dagrun_timeout` | Rust (`crates/airflow-scheduler/src/{schedule,state}.rs`) |
| `PrevDagrunDep` / `NotPreviouslySkippedDep` / setup constraint / teardown scope | Rust, uma query por run para os estados do run anterior e para os XComs de skip |
| `start_from_trigger` | Rust parcial: a task fica no worker e um aviso é gravado; ver `docs/FUNCTIONAL_GAPS_SCHEDULER.md#start_from_trigger` |
| `fail_fast` / `max_consecutive_failed_dag_runs` | `max_consecutive` em Rust (pausa o Dag depois de N runs falhos); `fail_fast` pendente (PR3) |
| `DagRun.verify_integrity` após mudança de versão (move TIs não terminadas, restaura `removed`, cria tasks novas) | Rust (`crates/airflow-dags/src/verify_integrity.rs`, `crates/airflow-scheduler/src/dag_changed.rs`); mapped fica para o SC2 (#277) |
| Run preso à própria versão do Dag (`bundle_version`/`created_dag_version_id`) | Rust: `get_dag_for_run` resolve `created_dag_version_id`; run preso não roda a verificação de integridade |
| Expansão de mapped tasks, `_revise_map_indexes_if_mapped` | pendente (SC2+); instâncias já expandidas são lidas |
| `_set_exceeds_max_active_runs` no timeout | pendente; o run falha e as TIs não terminadas viram `skipped` |

## EXS: Execution API task state store (2026-12-23)

| Item | Today |
|---|---|
| `[state_store] clear_on_success` with a custom `[state_store] backend` | The custom backend is user code (U) and owns its storage: the Rust `PATCH /state` does not delete `task_state_store` rows for it and logs one warning. The default metastore backend clears the attempt's rows. |
| `[state_store] clear_on_success` with the metastore backend | Rust: the delete runs in the state update's transaction (`routes/task_instances.py:763-784`) |
