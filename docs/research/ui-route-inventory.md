# Airflow 3.4.0 UI — route inventory and Dioxus migration units

> Historical note: the relative links are rooted elsewhere (see Source pin) and do not resolve here.

**Status:** research only, 2026-12-04. No repository changes, no commit, no push.
**Scope:** Apache Airflow 3.4.0 React UI as served by `github.com/rodrigomcoelho/airflow-rust` under `/ui` and `/static`; inventory of router routes, pages, tabs, API calls, mutations, heavy widgets, work packages, and a Dioxus fullstack layout that minimizes file conflicts.
**Source pin:** upstream checkout at `apache/airflow@3.4.0:airflow-core/src/airflow/ui` (Airflow `3.4.0`). All upstream links below are relative to that directory; Rust-repo links are relative to the repository root.

**Versions checked (2026-12-04):**
- Airflow UI dependencies are pinned in [`package.json`](package.json): React `^19.3.1`, Chakra UI `~3.37.0`, React Router `^7.18.5`, TanStack Query `^5.105.0`, TanStack Table `^9.3.1`, TanStack Virtual `^3.14.24`, ELK `^0.12.1`, Monaco `^0.57.0`, Chart.js `^4.6.1`, i18next `^26.5.12`.
- Dioxus latest stable is **0.7.10** (crates.io, updated 2026-11-27); `0.8.0-alpha.4` exists but is not stable. Source: <https://crates.io/crates/dioxus> and <https://docs.rs/dioxus/0.7.10/dioxus/>.
- Pure-Rust ELK port candidate: `elk-layout` **0.12.4** (2026-12-02), described as an “elkjs-compatible JSON layout API”. Source: <https://crates.io/crates/elk-layout>.
- Query-cache candidate: `dioxus-query` **0.9.2** (2025-12-17), built for Dioxus 0.7. Source: <https://crates.io/crates/dioxus-query>.

---

## 1. Executive summary

1. **The router is larger than it looks.** [`src/router.tsx`](src/router.tsx) contains **67 path entries** (56 literal path strings, 10 `TaskInstanceTab` enum paths, and one `path: undefined` index entry), expanded through four task-instance route families and several index/alias routes. The UI has **26 root route entries plus 7 nested entity families** (Dag, Run, Task Instance, mapped TI, group TI, Task, Asset), **8 nested layout shells** (`DagsLayout`, `Asset`, `Dag`, `Run`, `TaskInstance`, `MappedTaskInstance`, `GroupTaskInstance`, `Task`), and **26 end-to-end spec files** under [`tests/e2e/specs`](tests/e2e/specs).
2. **The code base is ~79.7k non-test TS/TSX LOC.** `src/pages` is **28,705 LOC**; shared components, layouts, hooks, queries, utils and contexts are **~51k LOC**. Tests add **40,098 LOC**. LOC is a relative sizing signal, not a Rust-effort estimate.
3. **Most detail pages share one very heavy shell.** `Dag`, `Run`, `TaskInstance`, `MappedTaskInstance`, `GroupTaskInstance` and `Task` all render [`DetailsLayout`](src/layouts/Details/DetailsLayout.tsx#L76-L460), which always mounts the run **Grid** (or **Gantt**/**Graph**) on the left, plus breadcrumbs, run switcher, version indicator, pause/trigger controls, and tabs. **The Grid is a hard gate for every Dag/Run/Task Instance/Task detail route**, and the Graph is also required for the Asset detail page. Neither is an optional widget. Wave 1 should therefore be list/admin pages; detail routes start only after the detail shell is usable.
4. **Four widgets dominate the migration:** DataTable (1,202 LOC), FilterBar/SearchBar/preset filters (3,234 LOC), Grid (1,962 LOC under `layouts/Details/Grid`), and Graph (1,931 LOC under `components/Graph` + 716 under `layouts/Details/Graph`). Logs (2,026 LOC) and Calendar (1,901 LOC) are the other XL widgets.
5. **The URL is the state store.** [`src/constants/searchParams.ts`](src/constants/searchParams.ts) defines **129 query-parameter keys**, including repeated values (`tags`, `teams`, `owners`, `advanced_search`), and table pagination/sorting is written back to the URL. [`src/constants/localStorage.ts`](src/constants/localStorage.ts) defines **22 global keys** plus page-scoped keys. Bookmark and settings compatibility require reproducing this contract exactly.
6. **The plugin contract forces a React island.** [`src/main.tsx`](src/main.tsx#L48-L55) publishes `React`, `ReactDOM`, `ReactJSXRuntime`, `ReactRouterDOM`, `ChakraUI`, and `EmotionReact` on `globalThis` so dynamically imported plugin bundles use the host copies. [`ReactPlugin.tsx`](src/pages/ReactPlugin.tsx#L55-L90) then imports a plugin bundle and reads `globalThis.AirflowPlugin` or `globalThis[pluginName]`. A pure-Rust shell cannot execute those components; plugin compatibility is a **permanent, isolated React/Chakra runtime island**, not a temporary one.
7. **The Rust server does not yet own the UI data API.** Every `/ui/*` data path (`/ui/dags`, `/ui/config`, `/ui/grid/ti_summaries/...`, `/ui/dashboard/...`) is currently recognized and proxied to the Python fallback by [`airflow_ui.rs`](crates/airflow-api-server/src/units/airflow_ui.rs#L140-L191); only the SPA shell and the two auth handlers (`/ui/auth/me`, `/ui/auth/token`) are served locally. Porting the React routes does **not** remove the Python dependency until these UI-only endpoints are ported. The proxy table has 34 patterns; 32 are data endpoints still proxied.
8. **The Grid stream is NDJSON, not a normal query.** [`useGridTISummaries.ts`](src/queries/useGridTISummaries.ts#L49-L150) fetches `/ui/grid/ti_summaries/{dag_id}?run_ids=...` and parses one JSON object per line. Dioxus must either keep this as a raw axum streaming route (recommended during migration) or use Dioxus 0.7’s `Streaming<T>`/SSE support; a plain `#[get] -> Result<Json<...>>` server function will not preserve the progressive behavior.
9. **Recommended migration order:** Wave 0 (contract + shell + kit) → Wave 1 (Dashboard, Dags list, Dag Runs list, Task Instances list, Assets list, admin CRUD, read-only admin, bundles, deadlines/events, XComs, Required Actions, Settings/Security) → Wave 2 (Dag family, Run family, Task Instance family, Task/Group/Mapped, Asset detail) after the detail shell + Grid/Graph/Gantt are working.
10. **Recommended code shape:** one Dioxus app crate with a **frozen route enum** and one module directory per MAP unit; separate `api`, `kit`, `widgets`, `i18n`, and `plugins` crates. This avoids the biggest conflict surfaces (`routes.rs`, `Cargo.toml`, shared components) while keeping compile units manageable. Section crates with `#[child]` routers are a fallback only after a dynamic-parameter smoke test.

---

## 2. How to read this document

- **E-codes** (`G1`, `D8`, `T5`, `M14`, …) are defined once in §4 and referenced in the MAP tables. `M` codes are mutations/user actions.
- **Size:** `S` ≤ ~300 LOC, `M` ~300–800, `L` ~800–2,000, `XL` > 2,000 or a bespoke heavy widget. Sizes are relative; a small page that depends on an XL shared widget is still gated by that widget.
- **LOC** is non-test `.ts/.tsx` LOC of the route components, rounded. Shared pages (e.g. `DagRuns`, `TaskInstances`, `XCom`) are counted in their owning unit; a tab that reuses them says so.
- **Lane** is a parallelization lane (§7). Units in different lanes do not touch the same files once Wave 0 is frozen.
- **“Wave 1”** means the route can ship without the detail shell/Grid/Graph. **“Wave 2”** means it needs `DetailsLayout` and therefore the Grid/Graph.

---

## 3. Complete route map

### 3.1 Root routes (`BaseLayout`)

`BaseLayout` loads `/ui/config` in the router loader before any page ([`router.tsx:318-328`](src/router.tsx#L318-L328)); it also renders the nav, keyboard shortcuts, base React plugins, and the locale/document-title providers ([`BaseLayout.tsx`](src/layouts/BaseLayout.tsx#L46-L113)).

| # | URL pattern | Page component | Sub-views / notes |
|---|---|---|---|
| 1 | `/` | `LandingPage` | Renders `Dashboard`, or redirects to `/dags` when the localStorage setting `default_landing_page` is `dags` ([`LandingPage.tsx`](src/pages/LandingPage.tsx#L23-L31)). |
| 2 | `/home` | `Dashboard` | Alerts, Stats, Favorite Dags, Health, Pool summary, time-range selector, Deadlines, Historical metrics, plugin slots. |
| 3 | `/required_actions` | `HITLTaskInstances` (`enableHITLReviewDrawer`) | HITL list + review drawer. |
| 4 | `/dags` | `DagsList` | Card/table toggle, folder tree, filters, bulk pause/drain/unpause, row actions. |
| 5 | `/dag_runs` | `DagsLayout > DagRuns` | Global Dag Runs (`dagId = "~"`). |
| 6 | `/task_instances` | `DagsLayout > TaskInstances` | Global Task Instances (`dagId = dagRunId = "~"`). |
| 7 | `/assets` | `AssetsList` | Asset list. |
| 8 | `/configs` | `Configs` | Read-only config table. |
| 9 | `/settings` | `Settings` | Browser-local settings only; no server API. |
| 10 | `/assets/:assetId` | `Asset` > `AssetEvents` (index) | Left: dependency graph; right: header + tabs. |
| 11 | `/assets/:assetId/asset-state-store` | `AssetStateStore` | Asset state-store table + CRUD dialogs. |
| 12 | `/assets/:assetId/plugin/:page/*` | `ExternalView` | Plugin tab for asset context. |
| 13 | `/dag_bundles` | `DagBundles` | Bundle list. |
| 14 | `/dag_bundles/:bundleName` | `DagBundle` | Header + file list + import-error drill-down. |
| 15 | `/deadlines` | `Deadlines` | Global deadlines list. |
| 16 | `/events` | `Events` | Global audit log. |
| 17 | `/xcoms` | `XCom` | Global XCom list; route params default to `"~"`. |
| 18 | `/variables` | `Variables` | List, create/edit/delete, bulk delete, JSON import. |
| 19 | `/pools` | `Pools` | Cards with slot bars, CRUD. |
| 20 | `/providers` | `Providers` | Read-only provider list. |
| 21 | `/plugins` | `Plugins` | Read-only plugin list + plugin import errors. |
| 22 | `/security/:page/*` | `Security` | Auth-manager iframe; page key maps to an auth menu item. |
| 23 | `/connections` | `Connections` | CRUD, duplicate, test, bulk delete. |
| 24 | `/jobs` | `Jobs` | Read-only job list. |
| 25 | `/plugin/:page/*` | `ExternalView` | Nav-level plugin route. |
| 26 | `*` | `ErrorPage` | Catch-all, also the `errorElement` inside `BaseLayout`. |

### 3.2 Dag family — `/dags/:dagId`

Shell: [`Dag.tsx`](src/pages/Dag/Dag.tsx#L44-L139) loads the Dag details + latest run, discovers plugin tabs for destination `dag`, and renders `DetailsLayout`. The **Grid/Graph panel is always present**; tabs live in the right panel ([`DetailsLayout.tsx`](src/layouts/Details/DetailsLayout.tsx#L245-L430)).

| URL | Page component | Tabs/sub-views | Notes |
|---|---|---|---|
| `/dags/:dagId` | `Dag > Overview` | Overview | Default tab. |
| `/dags/:dagId/runs` | `DagRuns` | Runs | Reuses the global Dag Runs page with `dagId` from the route. |
| `/dags/:dagId/tasks` | `Tasks` | Tasks | Operator/retry/mapped/trigger-rule filters are applied **client-side** after fetching the full task list ([`Tasks.tsx:80-L120`](src/pages/Dag/Tasks/Tasks.tsx#L80-L120)). |
| `/dags/:dagId/calendar` | `Calendar` | Calendar | Hourly/daily, failed/total mode, deadlines overlay. |
| `/dags/:dagId/required_actions` | `Overview` | alias | Kept for old deep links; the route sync opens the required-actions modal. |
| `/dags/:dagId/backfills` | `Backfills` | Backfills | List + filters + pause/unpause/cancel. |
| `/dags/:dagId/backfills/:backfillId` | `Backfills` | Backfills | Opens the backfill Dag-runs modal. |
| `/dags/:dagId/events` | `Events` | Audit Log | Scoped to the Dag. |
| `/dags/:dagId/code` | `Code` | Code | Source + version compare + diff. |
| `/dags/:dagId/versions` | `Versions` | Versions | Version compare + diff limit. |
| `/dags/:dagId/details` | `DagDetails` | Details | Dag metadata table. |
| `/dags/:dagId/plugin/:page/*` | `ExternalView` | plugin tab | Destination `dag`. |

The Backfills tab is hidden when `timetable_summary === null` ([`Dag.tsx:124-L131`](src/pages/Dag/Dag.tsx#L124-L131)). Header actions: deadline alerts, needs-review modal, Markdown docs, favorite, **parse/reparse** (`file_token`), delete, plugin actions ([`Dag/Header.tsx:140-L190`](src/pages/Dag/Header.tsx#L140-L190)); pause/drain and trigger are in `DetailsLayout`.

### 3.3 Dag Run family — `/dags/:dagId/runs/:runId`

Shell: [`Run.tsx`](src/pages/Run/Run.tsx#L36-L86) loads the run, checks whether any deadlines exist, and only then shows the **Callbacks** tab.

| URL | Page component | Tabs/sub-views | Notes |
|---|---|---|---|
| `/dags/:dagId/runs/:runId` | `Run > TaskInstances` | Task Instances | Default tab. |
| `.../required_actions` | `TaskInstances` | alias | Old deep link; opens the required-actions modal. |
| `.../events` | `Events` | Audit Log | Scoped to the run. |
| `.../code` | `Code` | Code | Dag source at the run's version context. |
| `.../details` | `DagRunDetails` | Details | Run metadata + stats. |
| `.../asset_events` | `DagRunAssetEvents` | Asset Events | Upstream asset events. |
| `.../callbacks` | `Callbacks` | Callbacks | Conditional tab; deadline callbacks + logs. |
| `.../plugin/:page/*` | `ExternalView` | plugin tab | Destination `dag_run`. |

Run header actions: needs-review, clear, mark as, delete, plugin actions, note ([`Run/Header.tsx:60-L95`](src/pages/Run/Header.tsx#L60-L95)).

### 3.4 Task Instance family — `/dags/:dagId/runs/:runId/tasks/:taskId` and `.../mapped/:mapIndex`

The same 12 route entries (index, 10 tabs, plugin) are registered for both the normal task-instance path and the mapped-index path ([`router.tsx:88-L101`](src/router.tsx#L88-L101), [`:260-L295`](src/router.tsx#L260-L295)). The index route renders the user's default tab, which is `logs` by default but can be another tab via localStorage ([`TaskInstance.tsx:75-L115`](src/pages/TaskInstance/TaskInstance.tsx#L75-L115), [`DefaultTab.tsx`](src/pages/TaskInstance/DefaultTab.tsx)).

| Tab | Page component | Notes |
|---|---|---|
| index | `TaskInstanceDefaultTab` | Redirects to the stored default tab (`logs` default). |
| `logs` | `Logs` | Virtualized log viewer, ANSI, structured logs, search, download/copy, external log link. |
| `required_actions` | `HITLResponse` | HITL response form; only shown when available. |
| `rendered_templates` | `RenderedTemplates` | Rendered template fields from the mapped task instance. |
| `xcom` | `XCom` | Same component as the global `/xcoms` page, scoped by route params. |
| `task-state-store` | `TaskStateStore` | List + add/edit/delete/clear. |
| `asset_events` | `TaskInstanceAssetEvents` | Asset events produced by this TI. |
| `events` | `Events` | Audit log scoped to the TI. |
| `code` | `Code` | Dag source. |
| `details` | `TaskInstanceDetails` | Try metadata + JSON fields. |
| `task_instances` | `TaskInstances` | Mapped children; only when `map_index > -1`. |
| `plugin/:page/*` | `ExternalView` | Destination `task_instance`. |

The same table applies to the mapped-index base `/dags/:dagId/runs/:runId/tasks/:taskId/mapped/:mapIndex` (router lines 291–295). Historical try view (`?try_number=...&region_id=...&region_index=...`) restricts tabs to Details/Logs/Required Actions ([`TaskInstance.tsx:125-L155`](src/pages/TaskInstance/TaskInstance.tsx#L125-L155)). The TI identity is **path + query**: `region_id`/`region_index` are read from search params on every TI route ([`useTaskInstanceCoordinates.ts:24-L35`](src/hooks/useTaskInstanceCoordinates.ts#L24-L35)), and `try_number` selects a historical try. A route-only key will show the wrong instance for looped/regional tasks.

### 3.5 Mapped, Group and Task pages

| URL | Page component | Sub-views | Notes |
|---|---|---|---|
| `/dags/:dagId/runs/:runId/tasks/:taskId/mapped` | `MappedTaskInstance` | Task Instances (index), Details | Aggregated mapped TI view. |
| `.../mapped/details` | `MappedTaskInstanceDetails` | Details | Task metadata. |
| `/dags/:dagId/runs/:runId/tasks/group/:groupId` | `GroupTaskInstance` | Task Instances (index), Iterations (loop groups only) | Uses the grid TI summaries stream for the header. |
| `/dags/:dagId/runs/:runId/tasks/group/:groupId/iterations` | `LoopIterations` | Iterations | Loop summary/history. |
| `/dags/:dagId/tasks/group/:groupId` | `Task` | Overview (index), Task Instances, Required Actions, plugin tabs | Group task; Events tab is filtered out. |
| `/dags/:dagId/tasks/:taskId` | `Task` | Overview (index), Task Instances, Required Actions, Events, plugin tabs | Task; route is matched after the static `group` segment. |
| `/dags/:dagId/tasks/:taskId/plugin/:page/*` | `ExternalView` | plugin tab | Destination `task`. |

**Route-matching trap:** `/dags/:dagId/tasks/group/:groupId` and `/dags/:dagId/tasks/:taskId` overlap. Dioxus matches static segments before dynamic ones, so `group` should win, but the route enum order and any catch-all must be tested. React Router’s ranking does this automatically; Dioxus documents “static → dynamic → catch-all” matching ([Dioxus routes docs](https://dioxuslabs.com/learn/0.7/essentials/router/routes)).

---

## 4. API endpoint legend

All endpoint paths and service methods are taken from the generated client [`openapi-gen/requests/services.gen.ts`](openapi-gen/requests/services.gen.ts) and the generated hooks [`openapi-gen/queries/queries.ts`](openapi-gen/queries/queries.ts). The client contains **171 service methods**; **62** are mutations. “UI API” means the endpoint is served by upstream’s `ui_router` and is listed in the Rust server’s `UI_API_PATTERNS` proxy list ([`airflow_ui.rs:143-L178`](crates/airflow-api-server/src/units/airflow_ui.rs#L143-L178)); it is **not** a `/api/v2` endpoint.

### 4.1 Global/context endpoints

| Code | Method + path | Service method | Notes |
|---|---|---|---|
| G1 | `GET /ui/config` | `ConfigService.getConfigs` | Loaded by the router before every page ([`router.tsx:318-L328`](src/router.tsx#L318-L328)); UI API. |
| G2 | `GET /api/v2/plugins` | `PluginService.getPlugins` | Plugin manifests, React apps, actions, external views. |
| G3 | `GET /ui/auth/menus` | `AuthLinksService.getAuthMenus` | Authorized nav items + security menu; UI API. |
| G4 | `GET /api/v2/version` | `VersionService.getVersion` | Nav/docs/version cache-buster. |
| G5 | `GET /ui/teams` | `TeamsService.listTeams` | Team filter options when `multi_team`; UI API. |
| G6 | `GET /ui/structure/structure_data` | `StructureService.structureData` | Group topology for `GroupsProvider`; UI API. |

### 4.2 Dags, runs, tasks, grid, calendar, versions

| Code | Method + path | Service method | Notes |
|---|---|---|---|
| D1 | `GET /ui/dags` | `DagService.getDagsUi` | List rows with latest runs + counts; **not** the same shape as `/api/v2/dags`; UI API ([`services.gen.ts:2285-L2288`](openapi-gen/requests/services.gen.ts#L2285-L2288)). |
| D2 | `GET /ui/dags/folders` | `DagService.getDagFolders` | Folder tree; UI API. |
| D3 | `GET /ui/dags/run_state_counts` | `DagService.getDagRunStateCountsUi` | Batch counts; UI API. |
| D4 | `GET /ui/dags/recent_task_instance_state_counts` | `DagService.getRecentTaskInstanceStateCountsUi` | Recent task state counts; UI API. |
| D5 | `GET /ui/partitioned_dag_runs` | `PartitionedDagRunService.getPartitionedDagRuns` | Partition schedule modal; UI API. |
| D6 | `GET /ui/next_run_assets/{dag_id}` | `AssetService.nextRunAssets` | Asset schedule popover; UI API. |
| D7 | `GET /api/v2/dags/{dag_id}/assets/queuedEvents` | `AssetService.getDagAssetQueuedEvents` | Asset schedule popover. |
| D8 | `GET /api/v2/dags/{dag_id}/details` | `DagService.getDagDetails` | Dag header/details. |
| D9 | `GET /api/v2/dags/{dag_id}` | `DagService.getDag` | Base Dag record; used by `DetailsLayout`. |
| D10 | `GET /ui/dags/{dag_id}/latest_run` | `DagService.getLatestRunInfo` | UI API. |
| D11 | `GET /api/v2/dags/{dag_id}/dagRuns` | `DagRunService.getDagRuns` | Accepts `~` for “all Dags” ([`services.gen.ts:1154-L1167`](openapi-gen/requests/services.gen.ts#L1154-L1167)). |
| D12 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` | `DagRunService.getDagRun` | Run record. |
| D13 | `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/stats` | `DagRunService.getDagRunStats` | UI API. |
| D14 | `GET /api/v2/dags/{dag_id}/tasks` | `TaskService.getTasks` | Full task list; client-side filters. |
| D15 | `GET /api/v2/dags/{dag_id}/tasks/{task_id}` | `TaskService.getTask` | Task metadata. |
| D16 | `GET /ui/grid/runs/{dag_id}` | `GridService.getGridRuns` | Grid columns; UI API. |
| D17 | `GET /ui/grid/structure/{dag_id}` | `GridService.getDagStructure` | Grid rows; UI API. |
| D18 | `GET /ui/grid/ti_summaries/{dag_id}` | `GridService.getGridTiSummariesStream` | **NDJSON stream**, one JSON object per line; UI API ([`services.gen.ts:5762-L5765`](openapi-gen/requests/services.gen.ts#L5762-L5765)). |
| D19 | `GET /ui/gantt/{dag_id}/{run_id}` | `GanttService.getGanttData` | Gantt bars; UI API. |
| D20 | `GET /ui/calendar/{dag_id}` | `CalendarService.getCalendar` | Calendar cells; UI API. |
| D21 | `GET /ui/calendar/{dag_id}/deadlines` | `CalendarService.getCalendarDeadlines` | Calendar deadline overlay; UI API. |
| D22 | `GET /api/v2/dagSources/{dag_id}` | `DagSourceService.getDagSource` | Dag source at a version. |
| D23 | `GET /api/v2/dags/{dag_id}/dagVersions` | `DagVersionService.getDagVersions` | Version list. |
| D24 | `GET /api/v2/dags/{dag_id}/dagVersions/{version_number}` | `DagVersionService.getDagVersion` | Version metadata. |
| D25 | `GET /api/v2/dags/{dag_id}/dagVersions/diff` | `DagVersionService.getDagVersionDiff` | Version diff. |
| D26 | `GET /ui/dags/timetable_types` | `DagService.getDagTimetableTypesUi` | Timetable-type filter options; UI API. |
| D27 | `GET /ui/pending_partitioned_dag_run/{dag_id}` | `PartitionedDagRunService.getPendingPartitionedDagRun` | Asset progress in the partition modal; UI API. |

### 4.3 Task instances, dependencies, logs, deadlines, HITL

| Code | Method + path | Service method | Notes |
|---|---|---|---|
| T1 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` | `TaskInstanceService.getTaskInstances` | Accepts `~` for dag and run ([`services.gen.ts:3118-L3122`](openapi-gen/requests/services.gen.ts#L3118-L3122)). |
| T2 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}` | `TaskInstanceService.getMappedTaskInstance` | Main TI record; `map_index = -1` for non-mapped. |
| T3 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}` | `TaskInstanceService.getTaskInstanceTryDetails` | Historical try. |
| T4 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies` | `TaskInstanceService.getTaskInstanceDependencies` | Blocking dependencies. |
| T5 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}` | `TaskInstanceService.getLog` | Accepts text/NDJSON. |
| T6 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}` | `TaskInstanceService.getExternalLogUrl` | External log redirect metadata. |
| T7 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links` | `TaskInstanceService.getExtraLinks` | Extra links. |
| T8 | `GET /ui/grid/loop/{dag_id}/{run_id}/{group_id}` | `GridService.getLoopSummary` | Loop summary; UI API. |
| T9 | `GET /ui/grid/loop-history/{dag_id}/{group_id}` | `GridService.getLoopHistory` | Loop history; UI API. |
| T10 | `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/deadlines` | `DeadlinesService.getDeadlines` | Global list uses `~`/`~`; UI API. |
| T11 | `GET /ui/dags/{dag_id}/deadlineAlerts` | `DeadlinesService.getDagDeadlineAlerts` | Header chip; UI API. |
| T12 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails` | `TaskInstanceService.getHitlDetails` | Global list uses `~`; HITL list. |
| T13 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}` | `TaskInstanceService.getHitlDetailTryDetail` | HITL response tab. |
| T14 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/upstreamAssetEvents` | `DagRunService.getUpstreamAssetEvents` | Run asset events. |
| T15 | `GET /ui/dags/{dag_id}/dagRuns/{dag_run_id}/callbacks/{callback_id}/logs` | `DeadlinesService.getCallbackLogs` | Callback logs; UI API. |
| T16 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries` | `XcomService.getXcomEntries` | Global XCom list uses `~`/`~`/`~`; accepts `~` ([`services.gen.ts:4752-L4755`](openapi-gen/requests/services.gen.ts#L4752-L4755)). |
| T17 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key}` | `XcomService.getXcomEntry` | Single XCom value (expand/serialize/stringify). |
| T18 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store` | `TaskStateStoreService.listTaskStateStore` | Task state-store list. |
| T19 | `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}` | `TaskStateStoreService.getTaskStateStore` | Single state-store value. |

### 4.4 Assets

| Code | Method + path | Service method | Notes |
|---|---|---|---|
| A1 | `GET /ui/assets` | `AssetService.getAssetsUi` | Asset list rows; UI API. |
| A2 | `GET /api/v2/assets/{asset_id}` | `AssetService.getAsset` | Asset record. |
| A3 | `GET /api/v2/assets/events` | `AssetService.getAssetEvents` | Asset events (filters include source Dag/task/time). |
| A4 | `GET /api/v2/assets/{asset_id}/state-store` | `AssetStateStoreService.listAssetStateStore` | Asset state store. |
| A5 | `GET /api/v2/assets/{asset_id}/state-store/{key}` | `AssetStateStoreService.getAssetStateStore` | Single key. |
| A6 | `GET /ui/dependencies` | `DependenciesService.getDependencies` | Asset/graph dependency expansion; UI API. |

### 4.5 Admin/browse/dashboard

| Code | Method + path | Service method | Notes |
|---|---|---|---|
| B1 | `GET /api/v2/connections` | `ConnectionService.getConnections` | Connection list. |
| B2 | `GET /ui/connections/hook_meta` | `ConnectionService.hookMetaData` | Dynamic connection form metadata; UI API. |
| B3 | `GET /api/v2/variables` | `VariableService.getVariables` | Variable list. |
| B4 | `GET /api/v2/pools` | `PoolService.getPools` | Pool list. |
| B5 | `GET /api/v2/jobs` | `JobService.getJobs` | Job list. |
| B6 | `GET /api/v2/providers` | `ProviderService.getProviders` | Provider list. |
| B7 | `GET /api/v2/config` | `ConfigService.getConfig` | Config page (sections/options). |
| B8 | `GET /api/v2/dagBundles` | `DagBundleService.getDagBundles` | Bundle list. |
| B9 | `GET /api/v2/dagBundles/{bundle_name}` | `DagBundleService.getDagBundle` | Bundle header. |
| B10 | `GET /api/v2/dagBundles/{bundle_name}/files` | `DagBundleService.getDagBundleFiles` | Bundle files. |
| B11 | `GET /api/v2/importErrors` | `ImportErrorService.getImportErrors` | Dag import errors. |
| B12 | `GET /api/v2/plugins/importErrors` | `PluginService.importErrors` | Plugin import errors. |
| B13 | `GET /ui/backfills` | `BackfillService.listBackfillsUi` | Backfill list; UI API. |
| B14 | `GET /api/v2/backfills/{backfill_id}` | `BackfillService.getBackfill` | Backfill detail. |
| B15 | `GET /api/v2/backfills/{backfill_id}/dag_runs` | `BackfillService.listBackfillDagRuns` | Backfill Dag runs. |
| B16 | `GET /api/v2/eventLogs` | `EventLogService.getEventLogs` | Audit log. |
| B17 | `GET /api/v2/monitor/health` | `MonitorService.getHealth` | Dashboard health. |
| B18 | `GET /ui/dashboard/dag_stats` | `DashboardService.dagStats` | Dashboard stats; UI API. |
| B19 | `GET /ui/dashboard/historical_metrics_data` | `DashboardService.historicalMetrics` | Dashboard historical metrics; UI API. |

### 4.6 Mutations

| Code | Method + path / operation | Generated/hook source | Notes |
|---|---|---|---|
| M1 | `PATCH /api/v2/dags/{dag_id}` | `useDagServicePatchDag` | Pause/unpause/drain via `scheduling_state`. |
| M2 | `PATCH /api/v2/dags/bulk` | `useDagServiceBulkDags` | Bulk pause/unpause. |
| M3 | `POST /api/v2/dags/{dag_id}/favorite` | `useDagServiceFavoriteDag` | Favorite. |
| M4 | `POST /api/v2/dags/{dag_id}/unfavorite` | `useDagServiceUnfavoriteDag` | Unfavorite. |
| M5 | `DELETE /api/v2/dags/{dag_id}` | `useDagServiceDeleteDag` | Delete Dag. |
| M6 | `POST /api/v2/dags/{dag_id}/dagRuns` | `useDagRunServiceTriggerDagRun` | Trigger run, with optional conf/logical date/backfill flow. |
| M7 | `POST /api/v2/backfills` (+ `POST /api/v2/backfills/dry_run`) | `useBackfillServiceCreateBackfill`, `...DryRun` | Backfill preview/create. |
| M8 | `PUT /api/v2/parseDagFile/{file_token}` | `useDagParsingServiceReparseDagFile` | Reparse Dag file. |
| M9 | `POST /api/v2/dags/{dag_id}/clearDagRuns` | `useDagRunServiceClearDagRuns` | Bulk clear runs. |
| M10 | `PATCH /api/v2/dags/{dag_id}/dagRuns` | `useDagRunServiceBulkDagRuns` | Bulk mark/delete. |
| M11 | `DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` | `useDagRunServiceDeleteDagRun` | Delete run. |
| M12 | `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` | `useDagRunServicePatchDagRun` | Run note + state changes. |
| M13 | `POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear` | `useDagRunServiceClearDagRun` | Clear run (dry-run supported by the dialog). |
| M14 | `POST /api/v2/dags/{dag_id}/clearTaskInstances` | `useTaskInstanceServicePostClearTaskInstances` | Clear TIs; the dialog calls dry-run first. |
| M15 | `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances` | `useTaskInstanceServiceBulkTaskInstances` | Bulk mark/delete. |
| M16 | `DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}` | `useTaskInstanceServiceDeleteTaskInstance` | Delete TI. |
| M17 | `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}` | `useTaskInstanceServicePatchTaskInstance` | Note/state. |
| M18 | `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails` | `useTaskInstanceServiceUpdateHitlDetail` | HITL response. |
| M19 | `POST /api/v2/assets/events` | `useAssetServiceCreateAssetEvent` | Create asset event. |
| M20 | `POST /api/v2/assets/{asset_id}/materialize` | `useAssetServiceMaterializeAsset` | Materialize asset. |
| M21 | `PUT/DELETE /api/v2/assets/{asset_id}/state-store[/{key}]` | `useAssetStateStoreServiceSet/Delete/Clear...` | Asset state-store CRUD. |
| M22 | Connections CRUD/bulk/test | `useConnectionServicePost/Patch/Delete/Bulk/Test...` | Add/edit/duplicate/delete/bulk delete/test. |
| M23 | Variables CRUD/bulk | `useVariableServicePost/Patch/Delete/Bulk...` | Add/edit/delete/bulk delete/import. |
| M24 | Pools CRUD | `usePoolServicePost/Patch/DeletePool` | Add/edit/delete. |
| M25 | XCom CRUD | `useXcomServiceCreate/Update/DeleteXcomEntry` | Add/edit/delete. |
| M26 | Task state-store CRUD | `useTaskStateStoreServiceSet/Patch/Delete/Clear...` | Add/edit/delete/clear. |
| M27 | `PUT /api/v2/backfills/{backfill_id}/{pause\|unpause\|cancel}` | `useBackfillServicePause/Unpause/CancelBackfill` | Backfill controls. |
| M28 | `POST /ui/auth/token`, `GET /api/v2/auth/logout` | `AuthLinksService.generateToken`, `LoginService.logout` | Nav token/logout. |

---

## 5. MAP units

### 5.1 Foundation units (build first; they are shared by all route units)

| ID | Unit | Depends on | Size | Scope / widgets | Endpoints |
|---|---|---|---|---|---|
| FND-01 | `api` — typed client + models + endpoint wrappers | — | XL | Generate Rust types/client from the 3.4.0 OpenAPI (`/api/v2` and `/ui`), query-key model, error mapping, cookie/token forwarding; no UI. | all |
| FND-02 | `theme` — Chakra token parity + CSS layer | — | XL | Port `src/theme.ts` (529 LOC) to CSS custom properties: oklch palette, semantic tokens (`brand`, `danger`, `info`, `warning`, all task states), dark/light, RTL, typography, spacing, radii. | — |
| FND-03 | `i18n` — i18next-compatible loader + 21 locales | — | L | Parse upstream JSON (10 namespaces × 21 locales, 1.7 MB), plural categories, `$t()` refs, `{{var}}`/`{{count, number}}`, RTL, language detection. | G4 |
| FND-04 | `data` — query cache, polling, invalidation, SSR bootstrap | FND-01 | L | TanStack-Query-like cache keyed by endpoint+params, `refetchInterval` state machine, `placeholderData`, 403 blocklist, 401 redirect, server-future hydration. | G1–G6 |
| FND-05 | `shell` — BaseLayout, Nav, DagsLayout, Error | FND-02, FND-03, FND-04, FND-18 | L | Sidebar nav, language/timezone/token/logout modals, docs/version, base plugin slot, Dags sub-nav, error page. | G1–G4, M28 |
| FND-06 | `table` — DataTable | FND-02, FND-08 | L | Table/card modes, pagination (offset/cursor), sorting incl. multi-sort, column visibility persisted per `modelName`, row selection, expandable rows, skeletons, empty states. | — |
| FND-07 | `filters` — FilterBar + SearchBar + advanced search | FND-02, FND-04, FND-08 | XL | Text/select/multi-select/date-range/number/boolean/tags/run-state filters; preset filters; `*_pattern` vs `*_prefix_pattern`; URL sync. | G5, D26 |
| FND-08 | `cells` — badges, time, duration, links, action bar | FND-02 | M | `StateBadge`/`StateIcon`, `Time`, `DurationCell`, `RunTypeIcon`, `TeamName`, `TruncatedText`, `ActionBar`, `Toaster`, `ErrorAlert`, `ConfirmationModal`. | — |
| FND-09 | `detail-shell` — DetailsLayout + tabs + breadcrumbs | FND-04, FND-05, FND-06, FND-08, FND-10, FND-11, FND-12 | XL | Resizable left/right panels, Dag breadcrumb, Dag/run switchers, version indicator, grid/gantt/graph switch, pause/drain/trigger, plugin context. | G6, D9, D11, D16 |
| FND-10 | `grid` — run × task grid | FND-04, FND-08, FND-19 | XL | Sticky task names, virtualized runs, state cells, tooltips, pagination/ceiling logic, group expand/collapse, version flags, NDJSON summaries. | D16, D17, D18, T1 |
| FND-11 | `graph` — Dag/asset dependency graph | FND-04, FND-08 | XL | ELK-compatible layout, pan/zoom/minimap, edge types, group boxes, filters, selection sync, dark mode. | G6, D17, A6 |
| FND-12 | `gantt` — run Gantt timeline | FND-04, FND-08 | M | SVG/CSS timeline, task rows, try segments, time axis, shared scroll with grid, tooltips. | D19 |
| FND-13 | `logs` — virtualized log viewer | FND-02, FND-04, FND-08 | XL | Virtualizer, ANSI, structured JSON logs, log-level/source/time filters, search/highlight, grouping, copy/download, external log link, scroll-to. | T5, T6 |
| FND-14 | `code` — read-only source + diff viewer | FND-02 | M | Syntax highlighting, line numbers, wrap, fullscreen, version compare/diff. Upstream Monaco is read-only here. | D22, D24, D25 |
| FND-15 | `charts` — dashboard/overview charts | FND-02 | M | Duration bars (queued vs run), slowest-task bars, historical metrics, pool usage bars; tooltips/legends/annotations. | — |
| FND-16 | `markdown` — Markdown/Mermaid/KaTeX renderer | FND-02 | M | Dag docs, task docs, rendered templates, alert text; GFM, math, diagrams, code copy. | — |
| FND-17 | `forms` — dynamic/standard forms | FND-02, FND-08 | L | Text/password/number/bool/select/multi-select/datetime/duration/object/array fields, validation, dirty state, modal forms; connection `hook_meta` dynamic fields. | B2 |
| FND-18 | `plugin-host` — React/iframe island + plugin actions | FND-02, FND-04 | L | Publish React/ReactDOM/JSXRuntime/RouterDOM/ChakraUI/EmotionReact; load UMD/ESM bundles; `AirflowPlugin`/named global; iframe URL sync; plugin tabs/actions/`applies_to`. | G2 |
| FND-19 | `url-contract` — route/query/localStorage compatibility layer | — | M | 129 query keys, repeated values, defaults, URL write/read helpers, 22 localStorage keys, alias/redirect table, `"~"` sentinel helpers. | — |
| FND-20 | `fullstack` — Dioxus mount under `/ui`, SSR/hydration, fallback | FND-01, FND-05, FND-18 | L | Mount the Dioxus axum router at `/ui`, preserve `/ui/*` API precedence, route-ownership manifest, React fallback for unported paths, asset/static serving, auth/cookie forwarding, streaming route. | all |

### 5.2 Route units (MAP.md rows)

| ID | Route(s) | Page/module | Depends on | Size | Widgets | Endpoints | Lane | LOC |
|---|---|---|---|---|---|---|---|---|
| RT-01 | `/`, `/home` | `pages/dashboard` | FND-05, FND-08, FND-15, FND-18 | XL | charts, stat cards, health badges, pool bars, deadline list, alerts, plugin slot | G1–G3, D1, T10, A3, B4, B8, B11, B12, B17–B19, M8 | A | 2,419 |
| RT-02 | `/dags` | `pages/dags_list` | FND-05, FND-06, FND-07, FND-08, FND-18 | XL | DataTable/cards, folder tree, filters, bulk actions, row actions, plugin actions | G1, G2, G5, D1–D7, D26, D27, M1–M7 | B | 2,878 |
| RT-03 | `/dag_runs` | `pages/dag_runs` | FND-05, FND-06, FND-07, FND-08, FND-18 | L | DataTable, run-state/date/version filters, bulk clear/mark/delete, note/clear row actions | G1, G2, G5, D11, M9–M13 | C | 1,074 |
| RT-04 | `/task_instances` | `pages/task_instances` | FND-05, FND-06, FND-07, FND-08, FND-18 | L | DataTable, TI filters, bulk clear/mark/delete, note/clear row actions | G1, G2, G5, T1, M14–M17 | C | 1,182 |
| RT-05 | `/dags/:dagId` | `pages/dag` (shell/header) | FND-09, FND-08, FND-18 | M | detail shell, tabs, pause/drain, trigger, favorite, parse, delete, docs, plugin actions | D8–D10, G2, M1, M3–M8 | D | 493 |
| RT-06 | `/dags/:dagId` (index) | `pages/dag/overview` | RT-05, FND-10, FND-15 | L | grid runs chart, slowest-task chart, asset events, deadlines, failed logs, plugin slots | D11, D16, T1, T5, A3, T10, T11, G2, G6 | D | 706 |
| RT-07 | `/dags/:dagId/tasks` | `pages/dag/tasks` | RT-05, FND-06, FND-07 | M | table, client-side task filters | D14 | D | 370 |
| RT-08 | `/dags/:dagId/calendar` | `pages/dag/calendar` | RT-05 | XL | custom daily/hourly calendar, tooltips, deadline overlay, legend | D20, D21, D8 | E | 1,901 |
| RT-09 | `/dags/:dagId/backfills`, `.../backfills/:backfillId` | `pages/dag/backfills` | RT-05, FND-06, FND-07 | M | table, filters, pause/unpause/cancel, Dag-runs modal | B13–B15, G1, G5, M27 | F | 604 |
| RT-10 | `/dags/:dagId/code`, `.../versions` | `pages/dag/code`, `pages/dag/versions` | RT-05, FND-14 | L | source viewer, diff viewer, version compare, max-changes | D22–D25 | G | 1,230 |
| RT-11 | `/dags/:dagId/details` | `pages/dag/details` | RT-05, FND-08 | S | metadata table, copy buttons, markdown docs | D8 | D | 167 |
| RT-12 | `/dags/:dagId/runs/:runId` + `details`, `asset_events`, `callbacks` | `pages/run` | FND-09, FND-06, FND-08 | L | detail shell, run header, asset events table, callbacks + log modal, deadlines | D12, D13, T14, T10, T11, T15, M11–M13 | H | 1,274 |
| RT-13 | `/dags/.../tasks/:taskId` | `pages/task_instance` (shell/header) | FND-09, FND-08, FND-18 | M | detail shell, TI header, note/clear/mark-as, extra links, dependencies, plugin actions | T2, T3, T4, T7, D18, G2, M14, M17 | I | 655 |
| RT-14 | `.../tasks/:taskId/logs` | `pages/task_instance/logs` | RT-13, FND-13 | XL | log viewer, search, filters, copy/download, external log link | T5, T6, G1 | J | 2,026 |
| RT-15 | `.../tasks/:taskId/details` | `pages/task_instance/details` | RT-13, FND-08 | M | try metadata, JSON fields, copy | T2, T3 | I | 340 |
| RT-16 | `.../tasks/:taskId/xcom` and `/xcoms` | `pages/xcom` | RT-13, FND-06, FND-07, FND-17 | L | table, filters, JSON editor, add/edit/delete | T16, T17, G1, G5, M25 | K | 1,012 |
| RT-17 | `.../tasks/:taskId/task-state-store` | `pages/task_state_store` | RT-13, FND-06, FND-17 | M | table, value viewer, add/edit/delete/clear | T18, T19, G1, M26 | K | 713 |
| RT-18 | `.../rendered_templates`, `.../asset_events`, `.../required_actions` | `pages/task_instance/aux` | RT-13, FND-16, FND-17 | M | markdown/code render, asset events table, HITL response form | T2, A3, T13, M18 | K | 364 |
| RT-19 | `/dags/.../tasks/:taskId/mapped` + `details` | `pages/mapped_ti` | FND-09, FND-06, FND-10 | M | mapped TI header, TI table, details | D12, D18, T1, T2, D15 | L | 333 |
| RT-20 | `/dags/.../tasks/group/:groupId` + `iterations` | `pages/group_ti` | FND-09, FND-06, FND-10 | M | group header, TI table, iterations, loop summary | D12, D18, T8, T9, T1 | L | 642 |
| RT-21 | `/dags/:dagId/tasks/:taskId`, `/dags/:dagId/tasks/group/:groupId` | `pages/task` | FND-09, FND-06, FND-08, FND-16 | M | task/group header, overview, TI table, required actions, events | D15, D17, T9, T1, T12, B16, G2 | L | 530 |
| RT-22 | `/assets` | `pages/assets_list` | FND-05, FND-06, FND-07, FND-08 | M | DataTable, filters, dependency popover | A1, G1, G5 | M | 354 |
| RT-23 | `/assets/:assetId` + `asset-state-store` | `pages/asset` | FND-02, FND-04, FND-06, FND-07, FND-11, FND-17 | XL | asset graph, split panel, header, events table, state-store CRUD | A2–A6, D8, D1, G2, M19–M21 | M | 1,475 |
| RT-24 | `/connections` | `pages/connections` | FND-05, FND-06, FND-07, FND-17 | L | table, dynamic connection form, test/duplicate/bulk delete | B1, B2, G1, G4, M22 | N | 1,196 |
| RT-25 | `/variables` | `pages/variables` | FND-05, FND-06, FND-07, FND-17 | L | table, add/edit/delete, bulk delete, JSON file import | B3, G1, M23 | O | 1,047 |
| RT-26 | `/pools` | `pages/pools` | FND-05, FND-06, FND-07, FND-17 | M | cards/table, slot bars, CRUD | B4, G1, M24 | P | 626 |
| RT-27 | `/configs`, `/plugins`, `/providers`, `/jobs` | `pages/admin_readonly` | FND-05, FND-06, FND-07 | M | read-only tables, plugin import errors, job/team filters | B5–B7, B12, G2, G5 | Q | 470 |
| RT-28 | `/dag_bundles`, `/dag_bundles/:bundleName` | `pages/bundles` | FND-05, FND-06, FND-08 | M | bundle table, files table, import-error modal | B8–B11, G1, G5 | R | 568 |
| RT-29 | `/deadlines`, `/events` | `pages/browse_lists` | FND-05, FND-06, FND-07, FND-08 | M | deadline table, audit table, filters, expandable JSON | T10, B16, G1, G5 | S | 575 |
| RT-30 | `/xcoms` | `pages/xcom` (global) | RT-16 | L | global XCom table + JSON editor | T16, T17, G1, G5, M25 | K | (shared) |
| RT-31 | `/required_actions` | `pages/required_actions` | FND-05, FND-06, FND-07, FND-17 | M | HITL table, review drawer, response form | T12, G1, G5, M18 | S | 622 |
| RT-32 | `/settings`, `/security/:page/*` | `pages/settings`, `pages/security` | FND-02, FND-05 | M | setting rows/toggles/selects, auth iframe | G3 | T | 477 |
| RT-33 | `/plugin/:page/*` at every shell | `pages/external_view` | FND-18 | L | React/iframe plugin host, URL sync, context props | G2, A2, D8, D12, T2 | U | 351 + host |
| RT-34 | `*` | `pages/error` | FND-05 | S | error page | — | T | 89 |

Notes:
- `RT-23` uses the asset split-panel layout, not `DetailsLayout`; it still needs the graph widget.
- `RT-16` and `RT-30` are the same component; build once, register both routes.
- `RT-27` is four small pages; one PR can do all four.
- `RT-33` is not a page of its own: each section's router registers `plugin/:page/*` and delegates to the shared host. One shared host implementation, one-line per section.

---

## 6. Shared widget inventory

| Widget | Upstream files | LOC (non-test) | Used by | Migration note |
|---|---|---|---|---|
| DataTable | `src/components/DataTable/**` | 1,202 | nearly every list | TanStack Table v9 features: card/table, pagination offset/cursor, multi-sort, column visibility, row selection, sub-components, skeletons. No direct Dioxus equivalent; build a generic table state model. |
| FilterBar/SearchBar | `src/components/FilterBar/**`, `SearchBar`, `AdvancedSearchToggle`, `PresetFiltersMenu` | 3,234 | 15+ lists | 129 URL keys; text/prefix toggle; date ranges; tags; run states; preset filters persisted per page. |
| DetailsLayout | `src/layouts/Details/**` | 6,496 | all Dag/Run/TI/Task/Mapped/Group detail routes | Includes Grid, Gantt, Graph, breadcrumbs, run switchers, version indicator, panel buttons. Hard gate for Wave 2. |
| Grid | `src/layouts/Details/Grid/**` | 1,962 | Dag/Run/TI/Task detail left panel | Not a simple table: runs are columns, tasks rows; virtualized; over-fetch `limit+1`; selected-run ceiling logic; NDJSON stream. |
| Graph | `src/components/Graph/**` + `src/layouts/Details/Graph/**` | 2,647 | Dag overview, asset detail | React Flow + ELK worker. Pure-Rust option: `elk-layout` 0.12.4 (elkjs-compatible) + custom SVG pan/zoom. |
| Gantt | `src/layouts/Details/Gantt/**` | 1,102 | Dag/Run detail | SVG/CSS; shared scroll with Grid; per-try segments; timezone-aware axis. |
| Logs | `src/pages/TaskInstance/Logs/**` + `renderStructuredLog.tsx` | 2,026 + 400 | TI Logs, callback logs, Dag failed-log preview | Virtualized, ANSI, structured JSON, search, filters, copy/download. |
| Calendar | `src/pages/Dag/Calendar/**` | 1,901 | Dag Calendar | Custom daily/hourly views, tooltips, deadline overlay, legend; not a library calendar. |
| Code/diff | `src/pages/Dag/Code/**`, `src/components/MonacoEditor` | 526 + 312 | Dag Code, Run Code, TI Code, Versions | Upstream is read-only + diff; a Rust highlighter/diff view may replace Monaco. Editing is not required. |
| Charts | `DurationChart`, `SlowestTaskInstancesChart`, `HistoricalMetrics`, `PoolSummary` | ~1,000 | Dashboard, Dag overview | Chart.js bar charts; simple enough for hand-rolled SVG or a Rust chart crate. |
| Markdown | `ReactMarkdown.tsx`, `ReactMarkdownBlocks.tsx`, `renderStructuredLog` | ~1,100 | Dag docs, task docs, alert content, logs preamble | GFM + KaTeX + Mermaid. Pure-Rust options exist (`katex-rs`, `mermaid-rs-renderer`), but parity must be tested. |
| Forms | `src/components/FlexibleForm/**` | 1,504 | Connections, Variables, Pools | Schema-driven fields; connection form fed by `hook_meta`; validation and dirty state. |
| Plugin host | `ReactPlugin.tsx`, `ExternalView.tsx`, `Iframe.tsx`, `PluginActions/**` | 351 + 634 + host runtime | every layout, plugin tabs/actions | Permanent React island; see traps 11–13. |
| Nav | `src/layouts/Nav/**` | 1,777 | all pages | Sidebar, language/timezone/token/logout, docs/version, plugin menus, external links. |
| System components | `src/system-components/**` | 2,467 | all pages | Chakra wrapper layer (Button, Menu, Select, Modal, Tabs, Tooltip, Pagination, ActionBar, Toaster). Needs a Rust equivalent per primitive. |

Note: the `DetailsLayout/**` directory total includes Grid, Gantt and Graph, so those rows are not additive. The table is for relative sizing, not a sum.

### 6.1 Page-directory LOC (non-test)

These are the raw `src/pages` directory totals, useful for sizing a unit. They overlap when a tab is reused inside another family (e.g. `DagRuns`, `TaskInstances`, `XCom`); the MAP table in §5.2 assigns each shared page to one owner.

| Page directory / group | LOC |
|---|---|
| `Dag/**` (shell + all tabs) | 5,491 |
| `TaskInstance/**` (shell + tabs incl. Logs) | 3,438 |
| `DagsList/**` | 2,878 |
| `Dashboard/**` | 2,419 |
| `Asset/**` | 1,475 |
| `Run/**` | 1,294 |
| `Connections/**` | 1,196 |
| `TaskInstances/**` | 1,182 |
| `DagRuns/**` | 1,074 |
| `Variables/**` | 1,047 |
| `XCom/**` | 1,012 |
| `TaskStateStore/**` | 713 |
| `Pools/**` | 626 |
| `HITLTaskInstances/**` | 622 |
| `Task/**` | 530 |
| `GroupTaskInstance/**` | 462 |
| `DagBundle/**` | 396 |
| `Events/**` | 395 |
| `Settings/**` | 376 |
| `AssetsList/**` | 354 |
| `MappedTaskInstance/**` | 333 |
| `Deadlines/**` | 180 |
| `DagBundles/**` | 172 |
| `Configs/**` | 103 |
| top-level page files (`Plugins`, `ReactPlugin`, `LandingPage`, `Jobs`, `ExternalView`, `Error`, `Iframe`, `Security`, `Providers`) | 937 |
| **Total `src/pages`** | **28,705** |

---

## 7. Dependencies and parallelization

### 7.1 Dependency shape

```
FND-01 api ──> FND-04 data ──> FND-07 filters
                   │
FND-02 theme ──> FND-06 table ──┐
    │              FND-10 grid ──┼──> FND-09 detail shell ──> Wave 2 detail routes
    ├──> FND-08 cells ───────────┤
    │              FND-11 graph ─┤
    │              FND-12 gantt ─┘
    ├──> FND-05 shell ──> FND-20 fullstack
FND-03 i18n ──> FND-05 shell
FND-19 url-contract ──> FND-06, FND-10
FND-13 logs, FND-14 code, FND-15 charts, FND-16 markdown, FND-17 forms, FND-18 plugin host
```

### 7.2 Parallel lanes (after Wave 0 is frozen)

| Lane | Units | Why it can run independently |
|---|---|---|
| 0A | FND-01, FND-02, FND-03, FND-19 | No dependencies; separate crates/files. |
| 0B | FND-04, FND-06, FND-07, FND-08, FND-17 | Depend only on 0A; separate modules. |
| 0B2 | FND-05, FND-18 | Both need FND-04; shell and plugin host can then proceed together. |
| 0C1 | FND-10, FND-11, FND-12, FND-13, FND-14, FND-15, FND-16 | Heavy widgets; parallel after 0B. |
| 0C2 | FND-09 | Integration point after FND-10, FND-11, FND-12. |
| 0D | FND-20 | Integration after shell/data; one owner. |
| A | RT-01 Dashboard | Independent page module. |
| B | RT-02 Dags list | Independent page module; biggest Wave 1 page. |
| C | RT-03 + RT-04 (one PR) | Both are global list tables; shared patterns but separate dirs. |
| D | RT-05 + RT-06 + RT-07 + RT-11 | Same Dag module; one PR avoids route-enum/header conflicts. |
| E | RT-08 Calendar | Self-contained XL widget + page. |
| F | RT-09 Backfills | Self-contained table/dialog. |
| G | RT-10 Code + Versions | Shares code/diff widget. |
| H | RT-12 Run family | Self-contained detail family after FND-09. |
| I | RT-13 + RT-15 TI shell/details | Same module/header. |
| J | RT-14 TI Logs | Isolated widget/page. |
| K | RT-16 + RT-17 + RT-18 + RT-30 | XCom (TI + global)/state-store/aux tabs; one owner for the shared XCom module. |
| L | RT-19 + RT-20 + RT-21 | Task/Group/Mapped; shared task data and header patterns. |
| M | RT-22 + RT-23 Assets | List + detail; graph dependency. |
| N | RT-24 Connections | Isolated admin page. |
| O | RT-25 Variables | Isolated admin page. |
| P | RT-26 Pools | Isolated admin page. |
| Q | RT-27 read-only admin (4 pages) | Isolated, small. |
| R | RT-28 Bundles | Isolated. |
| S | RT-29 + RT-31 browse lists | Deadline/audit and HITL tables; separate modules. |
| T | RT-32 + RT-34 Settings/Security/Error | Small, no data tables. |
| U | RT-33 Plugin routes | Depends on FND-18; one host owner. |

**Conflict rule:** lane units may not edit shared kit files, `routes.rs`, `Cargo.toml`, locale JSON, generated API code, or global CSS. If a lane needs a new shared primitive, it opens a small PR to the kit owner (one function/component) rather than forking it. This is what makes the lane model real.

### 7.3 Suggested waves

- **Wave 0:** FND-01/02/03/19 in parallel; then FND-04/06/07/08/17; then FND-05/18; then FND-10/11/12/13/14/15/16; then FND-09; FND-20 alongside.
- **Wave 1 (no details shell):** RT-02, RT-03, RT-04, RT-22, RT-24, RT-25, RT-26, RT-27, RT-28, RT-29, RT-30, RT-31, RT-32, RT-34, RT-01 (if charts/plugin slot are ready). This covers most daily list/admin usage without touching Grid/Graph.
- **Wave 2:** RT-05…RT-21, RT-23, RT-33 once FND-09/10/11/12 are green.
- **Ship gate per route family:** a family is not “ported” until every tab that the family’s shell can navigate to is either ported or intentionally falls back with a full page load. Half-ported tab sets create a broken shell (see trap 6).

---

## 8. Proposed crate/module layout

### 8.1 Recommended: one app crate + four shared crates

```
crates/
  airflow-ui/                     # Dioxus fullstack app (bin + lib; features: web, server)
    Cargo.toml
    src/
      main.rs                     # dioxus::launch / dioxus::serve
      app.rs                      # Router + global providers (config, i18n, theme, data, plugins)
      routes.rs                   # FROZEN route enum; integrator-owned; no lane edits
      pages/
        dashboard/mod.rs          # RT-01
        dags_list/mod.rs          # RT-02
        dag_runs/mod.rs           # RT-03
        task_instances/mod.rs     # RT-04
        dag/{mod.rs,header.rs,overview.rs,tasks.rs,calendar/,backfills.rs,code.rs,versions.rs,details.rs}
        run/{mod.rs,header.rs,details.rs,asset_events.rs,callbacks.rs}
        task_instance/{mod.rs,header.rs,logs/,details.rs,xcom/,state_store/,rendered.rs,asset_events.rs,hitl.rs}
        task/{mod.rs,overview.rs}
        asset/{mod.rs,layout.rs,graph.rs,state_store/}
        admin/{connections/,variables/,pools/,configs.rs,plugins.rs,providers.rs,jobs.rs}
        browse/{bundles/,deadlines.rs,events.rs,xcoms.rs,required_actions.rs}
        misc/{settings.rs,security.rs,external_view.rs,error.rs}
      server/                     # #[get]/#[post] server fns, one module per endpoint group
      assets/                     # per-unit CSS, icons; no global stylesheet edits
  airflow-ui-api/                 # OpenAPI types + HTTP client + endpoint/query-key helpers
  airflow-ui-kit/                 # theme tokens, primitives, DataTable, FilterBar, cells, forms
  airflow-ui-widgets/             # grid, graph, gantt, logs, code, charts, markdown
  airflow-ui-i18n/                # locale JSON bundles + i18next-compatible runtime
  airflow-ui-plugins/             # React/Chakra/Emotion/Router island + iframe host
```

Why this shape:
- `routes.rs` is the only file that must list every route. **Freeze it at kickoff** from §3, with every variant and component name. Lanes then add/modify only their module directory. This is the cheapest way to get parallel lanes without route-enum merge conflicts.
- `airflow-ui-api`, `airflow-ui-kit`, `airflow-ui-widgets`, `airflow-ui-i18n`, `airflow-ui-plugins` are separate crates with single owners. A lane that needs a new shared widget files a small change against the owner; it does not edit the crate.
- Keep the app crate single until compile time hurts. Then split by URL subtree with `#[child]` routers (see 8.2). Do not start with 20 crates; cross-crate typed `Link` to the root `Route` breaks, and you end up passing string URLs anyway.
- **Route ownership is a first-class file.** Add `route_ownership.rs` (or a generated `route-ownership.toml`) listing every URL prefix owned by Dioxus. The axum integration checks `/ui/*` API patterns first, then the ownership table, then falls back to the React `index.html`. A family is marked owned only when all its navigable tabs are ported (or when the team accepts a full page reload for an unported tab). This is the only deterministic way to run two SPAs under one `/ui`.
- Per-lane build isolation: set `CARGO_TARGET_DIR=target/<lane>` or use `sccache`; otherwise parallel `cargo check` runs fight over the same target lock.

### 8.2 Optional: section crates with `#[child]` routers

Dioxus 0.7.10 supports a child `Routable` enum through the `#[child]` attribute; the macro test is [`packages/router/tests/via_ssr/child_outlet.rs`](https://github.com/DioxusLabs/dioxus/blob/main/packages/router/tests/via_ssr/child_outlet.rs) and the maintainer confirmed it in [issue #5046](https://github.com/DioxusLabs/dioxus/issues/5046) (comment 2025-12-02). It is **not documented in the 0.7 router guide**, so treat it as an optimization, not a foundation:

```
airflow-ui-dags/       # /dags, /dag_runs, /task_instances, /dags/**
airflow-ui-assets/     # /assets, /assets/:assetId/**
airflow-ui-admin/      # /connections, /variables, /pools, /configs, /plugins, /providers, /jobs, /settings, /security/**
airflow-ui-browse/     # /dag_bundles, /deadlines, /events, /xcoms, /required_actions
airflow-ui-dashboard/  # /, /home
```

Before committing to this, write a smoke test for **dynamic parent params across a `#[child]` boundary** (`/dags/:dagId` parent → child `/runs/:runId`). The macro test only covers a static child at `/`. If dynamic params fail, keep 8.1.

---

## 9. Semantic traps

These are the places where a “straight port” will silently diverge from 3.4.0. Each one needs an explicit test.

1. **`/ui` is both the SPA mount and the UI API prefix.** The Rust server treats `/ui/config`, `/ui/dags`, `/ui/grid/...`, `/ui/dashboard/...` as API paths and proxies them to Python before the SPA catch-all ([`units/mod.rs:947-L957`](crates/airflow-api-server/src/units/mod.rs#L947-L957), [`airflow_ui.rs:143-L191`](crates/airflow-api-server/src/units/airflow_ui.rs#L143-L191)). A Dioxus SSR router with a catch-all at `/ui` will shadow those endpoints unless the same precedence check runs first. Test every UI API path against the Dioxus router.
2. **There are aliases and conditional tabs, not a clean route tree.** `/dags/:dagId/required_actions` renders `Overview`, `/dags/:dagId/runs/:runId/required_actions` renders `TaskInstances`, and the task-instance index route renders a tab chosen from localStorage. The Callbacks tab exists only when the run has deadlines ([`Run.tsx:59-L72`](src/pages/Run/Run.tsx#L59-L72)); the mapped-TIs tab exists only when `map_index > -1`; the Iterations tab exists only for loop groups. A route table that ignores these will 404 or render an empty tab.
3. **`"~"` is an API sentinel, not a route param.** Global lists call `/api/v2/dags/~/dagRuns`, `/api/v2/dags/~/dagRuns/~/taskInstances`, `/api/v2/.../xcomEntries` with `dag_id`/`dag_run_id`/`task_id` = `~` ([`DagRuns.tsx:338`](src/pages/DagRuns/DagRuns.tsx#L338), [`TaskInstances.tsx:411`](src/pages/TaskInstances/TaskInstances.tsx#L411), [`XCom.tsx:183`](src/pages/XCom/XCom.tsx#L183-L190)). The API docs explicitly allow it ([`services.gen.ts:1154-L1157`](openapi-gen/requests/services.gen.ts#L1154-L1157), [`services.gen.ts:4752-L4755`](openapi-gen/requests/services.gen.ts#L4752-L4755)). Server functions must preserve the literal `"~"`, not treat it as “missing”.
4. **The URL carries 129 filter keys, including repeated values.** `SearchParamsKeys` includes `tags`, `teams`, `owners`, `advanced_search`, date ranges, durations, run states, version numbers, cursor, and page offsets ([`searchParams.ts`](src/constants/searchParams.ts)). `advanced_search` is a repeated param with per-searchbar on/off entries (`key` / `-key`) ([`useAdvancedSearch.ts:34-L70`](src/hooks/useAdvancedSearch.ts#L34-L70)). Dioxus typed query segments require declared fields; an arbitrary repeated map is not a natural fit. Prototype a `RawQuery(String)` route field (`#[route("/?:..query")]`) or read the raw query from the request/root props before committing. This is the single biggest route-migration risk.
5. **URL is the table state, and writes use `replace: true`.** `useTableURLState` writes pagination/sorting to the URL and persists sorting in localStorage keyed by pathname ([`useTableUrlState.ts`](src/components/DataTable/useTableUrlState.ts#L28-L60)); filters rewrite search params with `replace` so back does not step through every keystroke. Reverse-engineering this later causes bookmark and back-button regressions. Freeze the URL contract first (FND-19).
6. **Nested layouts make partial tab migration non-transparent.** A Dioxus `Dag` shell cannot host a React `Calendar` tab in the same right panel. If `/dags/:dagId` is ported but `/dags/:dagId/calendar` is not, the only clean fallback is a full page load into the React route (which renders its own nav/shell). Therefore a “route” unit for Wave 2 is a **family** (shell + all tabs), not an individual tab. Plan the ship gate accordingly.
7. **Every detail page pulls the Grid.** `DetailsLayout` always fetches Dag details, pending runs, grid runs, and renders the Grid/Graph/Gantt panel ([`DetailsLayout.tsx:90-L150`](src/layouts/Details/DetailsLayout.tsx#L90-L150), [`:245-L430`](src/layouts/Details/DetailsLayout.tsx#L245-L430)). This means RT-05/06/07/11/12/13/15/19/20/21 cannot ship before FND-09/10/11 are usable. It also means the Grid is on the critical path for ~10 route units, not one.
8. **The Grid is not a plain table.** It over-fetches `limit + 1` to detect pagination, keeps a `run_after_lte` ceiling when the selected run is not in the first page, fetches that run separately, stores version-indicator mode, expands task groups, and streams TI summaries as NDJSON ([`Grid.tsx`](src/layouts/Details/Grid/Grid.tsx#L90-L180), [`useGridTISummaries.ts:49-L150`](src/queries/useGridTISummaries.ts#L49-L150)). A naive “fetch runs, render table” will lose pagination, deep-link, and progressive-load behavior.
9. **Polling is state-dependent, not a fixed interval.** `useAutoRefresh` scales back to `interval × 10` when no runs are pending, stops when the Dag is paused, and only polls while the tab is focused ([`utils/query.ts:36-L76`](src/utils/query.ts#L36-L76), [`useDags.tsx:71-L110`](src/queries/useDags.tsx#L71-L110)). SSR must not start these timers; hydration must not reset them. Dioxus `use_future`/`use_resource` needs an equivalent visibility-aware scheduler, or the app will hammer the API.
10. **Settings, timezone and language are localStorage-only.** `TimezoneProvider` reads the `timezone` key and falls back to the system zone ([`TimezoneProvider.tsx:44`](src/context/timezone/TimezoneProvider.tsx#L44)); settings are all localStorage ([`useUserSettings.ts`](src/hooks/useUserSettings.ts)). SSR cannot read them, so the first server HTML can differ from the hydrated client (UTC vs local time, dashboard vs dags landing, logs default tab, etc.). Mirror the values into cookies for SSR, or render those surfaces client-only and accept a flash. This is a direct SSR/hydration trade-off the maintainer must choose.
11. **The plugin host must publish a whole React ecosystem.** Upstream sets `React`, `ReactDOM`, `ReactJSXRuntime`, `ReactRouterDOM`, `ChakraUI`, `EmotionReact` on `globalThis` ([`main.tsx:48-L55`](src/main.tsx#L48-L55)) and then imports plugin bundles that expect those globals ([`ReactPlugin.tsx:55-L90`](src/pages/ReactPlugin.tsx#L55-L90)). “Keep plugin compatibility” therefore means shipping React 19.3 + Chakra 3.37 + Emotion + React Router in the Rust UI as a permanent island. A pure-Rust shell with no React runtime cannot run existing `react_apps`.
12. **Plugin contributions are not only routes.** `react_apps` destinations include `base`, `dashboard`, `dag_overview`, `task_overview`, `nav`, `dag`, `dag_run`, `task`, `task_instance`, `asset` ([`types.gen.ts:2076-L2089`](openapi-gen/requests/types.gen.ts#L2076-L2089)). `base` renders above every page; `dashboard`/`dag_overview`/`task_overview` are slots inside pages. `ui_actions` destinations are only `dag`, `dag_run`, `task_instance` ([`types.gen.ts:1926-L1951`](openapi-gen/requests/types.gen.ts#L1926-L1951)). The route map must include these slots or plugins will silently disappear.
13. **Plugin route matching has two quirks.** `ExternalView` resolves `url_route ?? name.toLowerCase().replace(" ", "-")` — only the first space is replaced, so a plugin with a multi-word name and no `url_route` gets a route with a literal space in it ([`ExternalView.tsx#L38-L52`](src/pages/ExternalView.tsx#L38-L52)). `legacy-fab-views` is hardcoded to `/pluginsv2/` ([`ExternalView.tsx#L38-L52`](src/pages/ExternalView.tsx#L38-L52)). Preserve both, including the legacy iframe path.
14. **i18next semantics are not Fluent semantics.** The UI has 21 locales × 10 namespaces (1.7 MB) under [`public/i18n/locales`](public/i18n/locales), including plural categories `_zero/_one/_two/_few/_many/_other`, `$t(namespace:key)` references, `{{count, number}}` formatting, and RTL. `supportedLanguages` lists 21 codes ([`i18n/config.ts:32-L54`](src/i18n/config.ts#L32-L54)); `namespaces` preloads only 8, while `dag` and `tasks` load on demand ([`i18n/config.ts:56-L66`](src/i18n/config.ts#L56-L66)). Fluent/ICU message conversion would break exact strings. A small i18next-compatible JSON resolver is the safer pure-Rust path.
15. **Visual parity is a token problem more than a component problem.** The theme is Chakra v3 with `oklch` palettes and semantic tokens for every task state ([`theme.ts#L429-L478`](src/theme.ts#L429-L478)). Port those tokens mechanically to CSS custom properties; do not approximate colors with Tailwind defaults. Component anatomy (menu, dialog, tabs, select, tooltip, pagination) still needs a Rust primitive layer; there is no stable Chakra-equivalent crate. “Very, very close” is achievable on tokens, but component spacing/typography needs a visual regression suite.
16. **DataTable behavior is stateful in non-obvious ways.** Column visibility is persisted per `modelName`; sorting can be multi-column with shift-click; pagination is offset for most lists but **cursor** for Dag Runs; rows can expand into JSON; selection is cross-page only for bulk endpoints that accept the selected keys. Rebuilding “a table” without these breaks parity in ways tests will catch late. See [`DataTable.tsx`](src/components/DataTable/DataTable.tsx#L28-L130) and [`DagRuns.tsx`](src/pages/DagRuns/DagRuns.tsx#L332-L430).
17. **Run IDs can contain `:` and `+`, and tabs compare decoded paths.** `NavTabs` explicitly decodes `pathname` because a run ID carrying `:`/`+` can arrive percent-encoded, making the active tab look inactive ([`NavTabs.tsx:50-L60`](src/layouts/Details/NavTabs.tsx#L50-L60)). Dioxus path parsing/decoding must match, and route links must not double-encode.
18. **401/403 handling is global and sticky.** Axios redirects to `/api/v2/auth/login?next=...` on 401 (or 403 with `Invalid JWT token`), and remembers 403 URLs so future polling aborts them ([`main.tsx:57-L100`](src/main.tsx#L57-L100)). A Dioxus HTTP client must reproduce both behaviors; otherwise a permission-denied page will poll forever or show an empty table instead of the login page.
19. **`/ui` base path is computed at runtime from `<base href>`.** React Router uses the `<base>` pathname as `basename` ([`router.tsx:333-L336`](src/router.tsx#L333-L336)); the HTML template has `<base href="{{ backend_server_base_url }}">` ([`index.html`](index.html)). Dioxus has its own base-path mechanism (`DIOXUS_ASSET_ROOT` / `dioxus.toml` base path) ([`launch.rs`](https://github.com/DioxusLabs/dioxus/blob/main/packages/fullstack-server/src/launch.rs)). Test deep links, asset URLs, server-function URLs, and redirects behind `/ui` and behind a reverse-proxy subpath.
20. **UI-only endpoints keep Python on the critical path.** `/ui/dags`, `/ui/dags/folders`, `/ui/dags/run_state_counts`, `/ui/dags/recent_task_instance_state_counts`, `/ui/dashboard/*`, `/ui/grid/*`, `/ui/calendar/*`, `/ui/dependencies`, `/ui/teams`, `/ui/config`, `/ui/backfills`, `/ui/connections/hook_meta`, `/ui/dags/{dag}/latest_run`, `/ui/dags/{dag}/dagRuns/{run}/stats`, `/ui/dags/{dag}/deadlineAlerts`, `/ui/structure/structure_data`, `/ui/partitioned_dag_runs` and others are **not** in `/api/v2`. Porting the React route while calling the Python fallback is valid during migration but does not satisfy “pure Rust”. Plan a parallel backend track to port these endpoints (or accept a permanent Python sidecar).
21. **`/ui/dags` is not `/api/v2/dags`.** The UI endpoint returns enriched `DAGWithLatestDagRunsResponse` rows (latest runs, run-state counts, pending actions, favorite flag) in one page. Substituting the public API would recreate the N+1 problem the UI endpoint exists to solve. Same for `/ui/dags/run_state_counts` and `/ui/dags/recent_task_instance_state_counts`.
22. **Route matching around `group` is ambiguous.** `/dags/:dagId/tasks/group/:groupId` and `/dags/:dagId/tasks/:taskId` share a prefix. Dioxus matches static before dynamic, but the route enum order and any catch-all must be tested with a task literally named `group`. React Router’s ranking handles this; Dioxus’s documented matching order should, but verify.
23. **The test suite is an asset.** There are 185 unique `data-testid` values and 26 Playwright specs under [`tests/e2e/specs`](tests/e2e/specs) (233 `getByTestId`/`getByRole` calls). Preserving test IDs and running the upstream e2e suite against the Dioxus app is the cheapest parity gate. Do not rename test IDs during the port.
24. **Task instance identity is path + query.** `region_id`, `region_index` and `try_number` are query parameters, not route segments ([`useTaskInstanceCoordinates.ts`](src/hooks/useTaskInstanceCoordinates.ts), [`TaskInstance.tsx:54-L72`](src/pages/TaskInstance/TaskInstance.tsx#L54-L72)). A cache key or route enum variant that uses only `dagId/runId/taskId/mapIndex` will collide for looped/regional tasks or lose the historical try. Include the coordinates in every TI query key and server-function argument.
25. **License/NOTICE.** Upstream UI code and translations are Apache-2.0. A Rust port that copies component structure, translation JSON, or theme tokens is a derivative work; keep NOTICE/attribution and confirm the project’s licensing policy before shipping. This is not legal advice.

---

## 10. Sources

### Upstream code (primary)

- Router and route aliases: [`src/router.tsx`](src/router.tsx) (67 path entries; aliases at lines 218–226, 246–255; basename at 333–336).
- Base layout and nav: [`src/layouts/BaseLayout.tsx`](src/layouts/BaseLayout.tsx), [`src/layouts/Nav/Nav.tsx`](src/layouts/Nav/Nav.tsx), [`src/layouts/DagsLayout.tsx`](src/layouts/DagsLayout.tsx).
- Detail shell: [`src/layouts/Details/DetailsLayout.tsx`](src/layouts/Details/DetailsLayout.tsx), [`Grid.tsx`](src/layouts/Details/Grid/Grid.tsx), [`Gantt.tsx`](src/layouts/Details/Gantt/Gantt.tsx), [`Graph.tsx`](src/layouts/Details/Graph/Graph.tsx).
- Pages: [`src/pages`](src/pages) (all route components), especially [`Dag/Dag.tsx`](src/pages/Dag/Dag.tsx), [`Run/Run.tsx`](src/pages/Run/Run.tsx), [`TaskInstance/TaskInstance.tsx`](src/pages/TaskInstance/TaskInstance.tsx), [`DagsList/DagsList.tsx`](src/pages/DagsList/DagsList.tsx), [`Dashboard/Dashboard.tsx`](src/pages/Dashboard/Dashboard.tsx).
- Generated API client and types: [`openapi-gen/requests/services.gen.ts`](openapi-gen/requests/services.gen.ts) (171 methods), [`openapi-gen/requests/types.gen.ts`](openapi-gen/requests/types.gen.ts), [`openapi-gen/queries/queries.ts`](openapi-gen/queries/queries.ts) (62 mutations).
- API hooks/custom queries: [`src/queries`](src/queries), e.g. [`useDags.tsx`](src/queries/useDags.tsx), [`useGridTISummaries.ts`](src/queries/useGridTISummaries.ts), [`useTableUrlState.ts`](src/components/DataTable/useTableUrlState.ts).
- URL/localStorage contract: [`src/constants/searchParams.ts`](src/constants/searchParams.ts) (129 keys), [`src/constants/localStorage.ts`](src/constants/localStorage.ts) (22 global keys + scoped keys).
- i18n: [`src/i18n/config.ts`](src/i18n/config.ts), [`public/i18n/locales`](public/i18n/locales) (21 locales × 10 namespaces, 1.7 MB), [`src/i18n/locales.test.ts`](src/i18n/locales.test.ts).
- Theme: [`src/theme.ts`](src/theme.ts) (529 LOC; semantic tokens at 429–478).
- Plugins: [`src/main.tsx`](src/main.tsx#L48-L55), [`src/pages/ReactPlugin.tsx`](src/pages/ReactPlugin.tsx), [`src/pages/ExternalView.tsx`](src/pages/ExternalView.tsx), [`src/pages/Iframe.tsx`](src/pages/Iframe.tsx), [`src/components/PluginActions`](src/components/PluginActions), [`src/hooks/usePluginTabs.tsx`](src/hooks/usePluginTabs.tsx), [`src/hooks/usePluginActions.ts`](src/hooks/usePluginActions.ts), [`src/utils/pluginAppliesTo.ts`](src/utils/pluginAppliesTo.ts).
- HTTP/auth behavior: [`src/main.tsx:57-L100`](src/main.tsx#L57-L100).
- Tests: [`tests/e2e/specs`](tests/e2e/specs) (26 specs; 74 files under `tests`).

### Rust repo (primary)

- Static UI + `/ui/*` proxy behavior: [`crates/airflow-api-server/src/units/airflow_ui.rs`](crates/airflow-api-server/src/units/airflow_ui.rs#L133-L207), [`crates/airflow-api-server/src/units/mod.rs`](crates/airflow-api-server/src/units/mod.rs#L68-L76) and [`:947-L957`](crates/airflow-api-server/src/units/mod.rs#L947-L957).
- Recorded 3.4.0 API path list: [`crates/airflow-api-server/src/api_routes.rs`](crates/airflow-api-server/src/api_routes.rs#L1-L8).

### Dioxus / Rust ecosystem (primary docs)

- Dioxus 0.7.10 crate and features: <https://docs.rs/dioxus/0.7.10/dioxus/>.
- Fullstack overview (SSR, hydration, server functions, Axum): <https://dioxuslabs.com/learn/0.7/essentials/fullstack/>.
- SSR/hydration details, `use_server_future`: <https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr>.
- Server functions (Axum endpoints, streaming, errors): <https://dioxuslabs.com/learn/0.7/essentials/fullstack/server_functions>.
- Custom Axum router / `.serve_dioxus_application`: <https://dioxuslabs.com/learn/0.7/essentials/fullstack/axum>.
- Base-path handling: <https://github.com/DioxusLabs/dioxus/blob/main/packages/fullstack-server/src/launch.rs>.
- Router routes and matching order: <https://dioxuslabs.com/learn/0.7/essentials/router/routes>.
- Router layouts/outlets: <https://dioxuslabs.com/learn/0.7/essentials/router/layouts>.
- `#[child]` support test: <https://github.com/DioxusLabs/dioxus/blob/main/packages/router/tests/via_ssr/child_outlet.rs>; confirmation in <https://github.com/DioxusLabs/dioxus/issues/5046>.
- `FromQuery` / `#[route("/?:..query")]`: <https://docs.rs/dioxus-router/0.7.10/dioxus_router/routable/trait.FromQuery.html>.
- Dioxus 0.7 release notes (streaming, SSE, websockets, Axum integration): <https://dioxuslabs.com/blog/release-070>.
- `elk-layout` 0.12.4: <https://crates.io/crates/elk-layout> (repository: <https://github.com/openedges/elk-rs>).
- `dioxus-query` 0.9.2 (candidate query cache): <https://crates.io/crates/dioxus-query>.
- `dioxus-i18n` (Fluent-based, not used by this recommendation): <https://crates.io/crates/dioxus-i18n>.
- `katex-rs` 0.4.0 and `mermaid-rs-renderer` 0.3.1 (pure-Rust math/diagram candidates): <https://crates.io/crates/katex-rs>, <https://crates.io/crates/mermaid-rs-renderer>.

### Versions and dates

- Upstream `package.json` dependency versions: [`package.json`](package.json).
- Dioxus 0.7.10 and `elk-layout` 0.12.4 version/date checks were made against crates.io on **2026-12-04**. `dioxus 0.8.0-alpha.4` is a pre-release and is not recommended for this migration.
- Airflow UI source is the 3.4.0 checkout at the path above; no network copy was modified.

---

## 11.1 Appendix A — quick route counts

- **67** path entries in `router.tsx` (56 literal + 10 tab enum paths + 1 undefined index entry).
- **26** root route entries; **7** nested entity families; **8** nested layout shells.
- **129** query-parameter keys; **22** global localStorage keys.
- **171** generated service methods; **62** mutation hooks.
- **21** locales × **10** translation namespaces = **210** JSON files, ~**1.7 MB**.
- **185** unique `data-testid` values; **26** Playwright specs (74 files under `tests/`).
- **~79.7k** non-test TS/TSX LOC; **28.7k** under `src/pages`; **40.1k** test LOC.

## 11.2 Appendix B — route count reconciliation

`router.tsx` has 67 `path:` entries: 56 literal strings, 10 `TaskInstanceTab` values, and one `path: undefined` index entry. The literal count includes paths reused at different nests (e.g. `events`, `code`, `details`, `required_actions`) and several index routes; it does not include the task-instance route block registered twice, the six static `plugin/:page/*` registrations, or the root index. That is why the source has 67 path declarations but the expanded URL surface is larger than 67 and smaller than a naive “every tab × every entity” multiplication. The tables in §3 are the authoritative expanded inventory; the MAP units in §5.2 are the migration units.

---

## 12. Recommendation

**Freeze the contract, then build in two waves.**

1. **Freeze FND-19 and `routes.rs` first.** Write down the 129 query keys, 22 localStorage keys, `"~"` sentinel, alias routes, and the full route enum before any lane starts. This is the only way independent lanes can work without merge conflicts on the routing layer.
2. **Wave 1 is list/admin only.** Ship Dashboard, Dags list, Dag Runs, Task Instances, Assets list, Connections, Variables, Pools, read-only admin, Bundles, Deadlines/Events, XComs, Required Actions, Settings/Security. These pages exercise DataTable, FilterBar, forms, and the query layer, and they do not need Grid/Graph. They also deliver immediate user value and validate the Dioxus fullstack mount.
3. **Do not start detail routes until FND-09/10/11 are green.** The detail shell + Grid/Graph/Gantt is the real gate. Treat it as its own program with a dedicated owner; it is not a side quest inside the Dag page. If schedule pressure forces an early Dag page, ship a read-only subset behind a feature flag and say so, rather than a half-working shell.
4. **Use a single app crate with a frozen route enum and module-per-unit.** Add the `api`, `kit`, `widgets`, `i18n`, and `plugins` crates. Only split into section crates with `#[child]` after a dynamic-param smoke test.
5. **Use `elk-layout` for graph layout.** It is a pure-Rust, elkjs-compatible port (0.12.4) of the same ELK engine the React UI uses ([`useGraphLayout.ts`](src/components/Graph/useGraphLayout.ts#L20-L75)), which is the best chance at layout parity without a JS island. Rendering/interaction still needs a custom SVG layer; budget it as XL.
6. **Keep Monaco only if the read-only viewer is not enough.** The Code tab is read-only source + diff ([`Code.tsx`](src/pages/Dag/Code/Code.tsx#L64-L130)); a Rust highlighter/diff view can replace it. This removes a heavy JS dependency and is a better pure-Rust outcome than porting Monaco.
7. **Treat the plugin host as a permanent React island.** Do not plan to remove it “later”; the contract is React/Chakra/Emotion globals plus UMD bundles. Isolate it in `airflow-ui-plugins`, render it client-only (never SSR plugin content), and pass context as serialized props.
8. **Write a tiny i18next-compatible resolver; do not convert the JSON.** Reuse the 21×10 upstream files and preserve plural/`$t()`/number formatting. Use ICU4X plural rules and decimal formatting to match `Intl`.
9. **Port the UI-only endpoints in parallel.** Until `/ui/dags`, `/ui/config`, `/ui/grid/*`, `/ui/dashboard/*`, `/ui/calendar/*` are Rust, every Dioxus server function still depends on the Python fallback. Make this an explicit workstream with its own MAP units, or the “pure Rust” goal will be dead on arrival.
10. **Use the upstream Playwright suite as the acceptance gate.** Preserve `data-testid`s and route URLs; run the 26 specs against the Dioxus app route by route. This catches the URL/alias/conditional-tab traps better than unit tests.

---

## 13. Open questions for the maintainer

1. **SSR scope:** Should every route be SSR’d, or only the shell + first page of primary lists? SSR of Grid/Logs/plugin slots adds cost and hydration risk for little benefit in an internal tool. The choice changes FND-04/FND-20 and the auth model.
2. **Plugin support level:** Full React 19 + Chakra 3 + Emotion + React Router island (maximum compatibility, large JS payload), iframe-only external views (loses `react_apps`), or a configuration switch that disables React plugins in the Rust UI? This is the largest scope decision in the document.
3. **Migration unit:** Confirm that a Wave 2 unit is a whole route **family** (shell + all tabs) and that an unported tab may cause a full page reload into React. If that is unacceptable, the port must be per-family only and the order changes.
4. **Design system:** Port Chakra semantic tokens to Tailwind/CSS variables + custom primitives, or attempt a Chakra-like Rust component library? The former is faster; the latter is closer to upstream component behavior but much larger.
5. **i18n:** Is a small custom i18next-compatible resolver acceptable, or is converting to Fluent/ICU required by project policy? Also: can language/timezone be mirrored to cookies to avoid SSR flashes, while keeping localStorage for parity?
6. **UI API ownership:** Who ports the 32 proxied `/ui/*` data endpoints to Rust, and on what timeline? Is calling the Python fallback from Dioxus server functions acceptable during the migration, or is that a release blocker?
7. **Grid/Graph strategy:** Is a pure-Rust SVG graph with `elk-layout` acceptable if layout is close but interaction differs slightly, or is a temporary React Flow island preferred until the Rust graph is ready? Same question for Monaco vs a Rust code viewer.
8. **URL contract:** Must all 129 query keys and 22 localStorage keys be preserved exactly (bookmarks, shared links, saved settings), including known quirks like first-space plugin routes? Or may the Rust UI introduce a new, cleaned contract?
9. **Auth/transport:** How should server functions forward session cookies/JWT and enforce Airflow permissions? Should the 401/403 redirect + 403 polling blocklist be centralized in the Rust HTTP layer?
10. **Route ownership:** Should a single generated manifest decide “Dioxus vs React” per URL prefix, and what happens on an owned prefix with an unknown subpath (Dioxus 404 vs React fallback)? This must be deterministic before Wave 1 ships.
11. **Setup-time choice:** Is “original React UI vs Rust UI” a build-time feature, a runtime config flag, or a per-deployment environment variable? Does the unchosen UI still ship in the image (bundle size), and how are plugin bundles served in each mode?
12. **Testing:** Is running the upstream Playwright suite against the Dioxus app an accepted gate? If not, what is the visual/functional parity bar, and who owns the screenshot baseline?
13. **License:** Confirm the project’s policy for porting Apache-2.0 React components/theme tokens/translations into the Rust crate, including NOTICE updates.

---

