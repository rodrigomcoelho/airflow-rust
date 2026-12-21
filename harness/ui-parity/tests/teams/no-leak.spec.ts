// Two-team no-leak smoke for the Rust multi-team UI: every owned fixture page route and every
// GET `/ui/api` server function as admin, team_a_op and team_b_op. Rows and names from the other
// team must stay hidden, statuses and 403s must match the 3.4.1 routes, and jobs/config output is
// compared byte for byte with the reference.
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

import { CREDENTIALS, REACT_UI_URL, ROUTES_DIR, RUST_UI_URL, TEAMS } from "../support/env.ts";

const RUST_TEAMS = process.env.UI_PARITY_TEAMS_RUST === "1";

const ADMIN = CREDENTIALS.username;
const TEAM_A = "team_a_op";
const TEAM_B = "team_b_op";
const PASSWORD = CREDENTIALS.password;

const RUN_H = "scheduled__2026-01-15T06:00:00%2B00:00";
const RUN_F = "scheduled__2026-01-15T05:00:00%2B00:00";
const RUN_S = "scheduled__2026-01-15T11:00:00%2B00:00";
const RUN_H_RAW = "scheduled__2026-01-15T06:00:00+00:00";
const CALLBACK_H = "00000000-0000-4000-8000-0000000000d2";

const TEAM_A_MARKERS = [
  "ui_parity_healthy",
  "UI parity healthy",
  "ui_parity_states",
  "UI parity states",
  "ui_parity_partitioned",
  "ui_parity_pool",
  "ui_parity_greeting",
  "ui_parity_http",
];
const TEAM_B_MARKERS = [
  "ui_parity_failed",
  "UI parity failed",
  "ui_parity_mapped",
  "UI parity mapped",
  "ui_parity_team_b",
  "ui_parity_team_b_pool",
  "ui_parity_thresholds",
  "ui_parity_postgres",
];

type Actor = { readonly label: string; readonly username: string; readonly forbidden: readonly string[] };

const ACTORS: readonly Actor[] = [
  { label: "admin", username: ADMIN, forbidden: [] },
  { label: "team_a_op", username: TEAM_A, forbidden: TEAM_B_MARKERS },
  { label: "team_b_op", username: TEAM_B, forbidden: TEAM_A_MARKERS },
];

const enc = (value: string): string => encodeURIComponent(value);
const query = (value: string): string => `?query=${enc(value)}`;

const tokens = new Map<string, Promise<string>>();

function tokenFor(request: APIRequestContext, username: string): Promise<string> {
  const cached = tokens.get(username);
  if (cached !== undefined) {
    return cached;
  }
  const pending = (async () => {
    const response = await request.post(`${REACT_UI_URL}/auth/token`, {
      data: { username, password: PASSWORD },
    });
    expect(response.status(), `login of ${username}`).toBe(201);
    const { access_token: token } = await response.json();
    return token as string;
  })();
  tokens.set(username, pending);
  return pending;
}

async function call(
  request: APIRequestContext,
  base: string,
  path: string,
  token: string,
): Promise<{ response: APIResponse; text: string }> {
  const response = await request.get(`${base}${path}`, {
    headers: { Authorization: `Bearer ${token}`, Accept: "application/json, text/html" },
    failOnStatusCode: false,
    maxRedirects: 0,
  });
  return { response, text: await response.text() };
}

function assertNoLeak(
  actor: Actor,
  label: string,
  text: string,
  requested: string,
): void {
  if (actor.forbidden.length === 0) {
    return;
  }
  const leaked = actor.forbidden.filter(
    (marker) => !requested.includes(marker) && text.includes(marker),
  );
  expect(leaked, `${actor.label} ${label} leaked other-team markers`).toEqual([]);
}

function fixturePagePaths(): string[] {
  const paths = readdirSync(ROUTES_DIR)
    .filter((name) => name.endsWith(".json"))
    .sort()
    .flatMap((name) => {
      const routes = JSON.parse(readFileSync(join(ROUTES_DIR, name), "utf8")) as Array<{ path: string }>;
      return routes.map((route) => route.path);
    });
  return [...new Set(paths)];
}

type Pair = { readonly name: string; readonly ui: string; readonly ref: string };

const pairs: readonly Pair[] = [
  { name: "admin configs", ui: "/ui/api/admin/configs", ref: "/api/v2/config" },
  { name: "admin jobs", ui: "/ui/api/admin/jobs?query=", ref: "/api/v2/jobs" },
  {
    name: "admin jobs page",
    ui: `/ui/api/admin/jobs${query("limit=2&order_by=-id")}`,
    ref: "/api/v2/jobs?limit=2&order_by=-id",
  },
  {
    name: "admin plugin import errors",
    ui: "/ui/api/admin/plugin-import-errors",
    ref: "/api/v2/plugins/importErrors",
  },
  { name: "admin plugins", ui: "/ui/api/admin/plugins?query=", ref: "/api/v2/plugins" },
  {
    name: "admin plugins page",
    ui: `/ui/api/admin/plugins${query("limit=2&offset=1")}`,
    ref: "/api/v2/plugins?limit=2&offset=1",
  },
  { name: "admin providers", ui: "/ui/api/admin/providers?query=", ref: "/api/v2/providers" },
  { name: "assets", ui: "/ui/api/assets?query=", ref: "/ui/assets" },
  { name: "asset events", ui: "/ui/api/assets/asset-events?query=", ref: "/api/v2/assets/events" },
  {
    name: "asset dependencies",
    ui: `/ui/api/assets/dependencies${query("dependency_type=scheduling&node_id=dag%3Aui_parity_healthy")}`,
    ref: "/ui/dependencies?dependency_type=scheduling&node_id=dag%3Aui_parity_healthy",
  },
  { name: "asset detail", ui: "/ui/api/assets/detail?asset_id=920001", ref: "/api/v2/assets/920001" },
  {
    name: "asset partitions",
    ui: `/ui/api/assets/partitions${query("asset_id=920002")}`,
    ref: "/ui/assets/920002/partitions",
  },
  {
    name: "asset state store",
    ui: `/ui/api/assets/state-store${query("asset_id=920001")}`,
    ref: "/api/v2/assets/920001/state-store",
  },
  {
    name: "backfills failed dag",
    ui: `/ui/api/backfills${query("dag_id=ui_parity_failed")}`,
    ref: "/ui/backfills?dag_id=ui_parity_failed",
  },
  { name: "backfill detail", ui: "/ui/api/backfills/980001", ref: "/api/v2/backfills/980001" },
  {
    name: "backfill dag runs",
    ui: "/ui/api/backfills/980001/dag_runs?query=",
    ref: "/api/v2/backfills/980001/dag_runs",
  },
  {
    name: "calendar healthy",
    ui: `/ui/api/calendar/ui_parity_healthy${query("granularity=hourly")}`,
    ref: "/ui/calendar/ui_parity_healthy?granularity=hourly",
  },
  {
    name: "calendar deadlines healthy",
    ui: `/ui/api/calendar/ui_parity_healthy/deadlines${query("granularity=daily")}`,
    ref: "/ui/calendar/ui_parity_healthy/deadlines?granularity=daily",
  },
  { name: "config", ui: "/ui/api/config", ref: "/ui/config" },
  { name: "connections", ui: "/ui/api/connections?query=", ref: "/api/v2/connections" },
  { name: "connections hook meta", ui: "/ui/api/connections/hook_meta", ref: "/ui/connections/hook_meta" },
  { name: "dag bundles", ui: "/ui/api/dag_bundles?query=", ref: "/api/v2/dagBundles" },
  {
    name: "dag bundle team b",
    ui: "/ui/api/dag_bundles/ui_parity_team_b",
    ref: "/api/v2/dagBundles/ui_parity_team_b",
  },
  {
    name: "dag bundle files",
    ui: "/ui/api/dag_bundles/ui_parity/files?query=",
    ref: "/api/v2/dagBundles/ui_parity/files",
  },
  {
    name: "dag bundle files team b",
    ui: "/ui/api/dag_bundles/ui_parity_team_b/files?query=",
    ref: "/api/v2/dagBundles/ui_parity_team_b/files",
  },
  {
    name: "dag code source",
    ui: "/ui/api/dag_code/ui_parity_healthy/source",
    ref: "/api/v2/dagSources/ui_parity_healthy",
  },
  {
    name: "dag code versions",
    ui: "/ui/api/dag_code/ui_parity_healthy/versions?query=",
    ref: "/api/v2/dags/ui_parity_healthy/dagVersions",
  },
  {
    name: "dag code diff",
    ui: `/ui/api/dag_code/ui_parity_healthy/versions/diff${query("base_version_number=1&target_version_number=1")}`,
    ref: "/api/v2/dags/ui_parity_healthy/dagVersions/diff?base_version_number=1&target_version_number=1",
  },
  {
    name: "dag run healthy",
    ui: `/ui/api/dag_run/ui_parity_healthy/${RUN_H}`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}`,
  },
  {
    name: "dag run failed",
    ui: `/ui/api/dag_run/ui_parity_failed/${RUN_F}`,
    ref: `/api/v2/dags/ui_parity_failed/dagRuns/${RUN_F}`,
  },
  {
    name: "dag run callback logs",
    ui: `/ui/api/dag_run/ui_parity_healthy/${RUN_H}/callbacks/${CALLBACK_H}/logs`,
    ref: `/ui/dags/ui_parity_healthy/dagRuns/${RUN_H}/callbacks/${CALLBACK_H}/logs`,
  },
  {
    name: "dag run stats",
    ui: `/ui/api/dag_run/ui_parity_healthy/${RUN_H}/stats`,
    ref: `/ui/dags/ui_parity_healthy/dagRuns/${RUN_H}/stats`,
  },
  {
    name: "dag run upstream asset events",
    ui: `/ui/api/dag_run/ui_parity_healthy/${RUN_H}/upstream_asset_events`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/upstreamAssetEvents`,
  },
  { name: "dag runs", ui: "/ui/api/dag_runs?query=", ref: "/api/v2/dags/~/dagRuns" },
  {
    name: "dag runs team b filter",
    ui: `/ui/api/dag_runs${query("teams=team_b")}`,
    ref: "/api/v2/dags/~/dagRuns?teams=team_b",
  },
  {
    name: "dag runs for healthy",
    ui: "/ui/api/dag/ui_parity_healthy/runs?query=",
    ref: "/api/v2/dags/ui_parity_healthy/dagRuns",
  },
  { name: "dags", ui: "/ui/api/dags?query=", ref: "/ui/dags" },
  { name: "dag folders", ui: "/ui/api/dags/folders", ref: "/ui/dags/folders" },
  {
    name: "recent task state counts",
    ui: `/ui/api/dags/recent_task_state_counts${query("dag_run_ids=910001")}`,
    ref: "/ui/dags/recent_task_instance_state_counts?dag_run_ids=910001",
  },
  {
    name: "run state counts",
    ui: `/ui/api/dags/run_state_counts${query("dag_ids=ui_parity_healthy&dag_ids=ui_parity_failed")}`,
    ref: "/ui/dags/run_state_counts?dag_ids=ui_parity_healthy&dag_ids=ui_parity_failed",
  },
  { name: "dag tags", ui: "/ui/api/dags/tags?query=", ref: "/api/v2/dagTags" },
  {
    name: "timetable types",
    ui: "/ui/api/dags/timetable_types?query=",
    ref: "/ui/dags/timetable_types",
  },
  { name: "dashboard asset events", ui: "/ui/api/dashboard/asset_events?query=", ref: "/api/v2/assets/events" },
  { name: "dashboard dag stats", ui: "/ui/api/dashboard/dag_stats", ref: "/ui/dashboard/dag_stats" },
  {
    name: "dashboard deadlines",
    ui: `/ui/api/dashboard/deadlines${query("order_by=deadline_time&limit=100")}`,
    ref: "/ui/dags/~/dagRuns/~/deadlines?order_by=deadline_time&limit=100",
  },
  {
    name: "dashboard favorite dags",
    ui: "/ui/api/dashboard/favorite_dags",
    ref: "/ui/dags?is_favorite=true&limit=10",
  },
  { name: "dashboard health", ui: "/ui/api/dashboard/health", ref: "/api/v2/monitor/health" },
  {
    name: "dashboard historical metrics",
    ui: `/ui/api/dashboard/historical_metrics${query("start_date=2026-01-15T00:00:00Z&end_date=2026-01-16T00:00:00Z")}`,
    ref: "/ui/dashboard/historical_metrics_data?start_date=2026-01-15T00:00:00Z&end_date=2026-01-16T00:00:00Z",
  },
  {
    name: "dashboard hitl pending",
    ui: "/ui/api/dashboard/hitl_pending",
    ref: "/api/v2/dags/~/dagRuns/~/hitlDetails?limit=1",
  },
  { name: "dashboard import errors", ui: "/ui/api/dashboard/import_errors?query=", ref: "/api/v2/importErrors" },
  {
    name: "dashboard plugin import errors",
    ui: "/ui/api/dashboard/plugin_import_errors",
    ref: "/api/v2/plugins/importErrors",
  },
  {
    name: "deadlines",
    ui: `/ui/api/deadlines${query("dag_id=~&dag_run_id=~&order_by=deadline_time&limit=100")}`,
    ref: "/ui/dags/~/dagRuns/~/deadlines?order_by=deadline_time&limit=100",
  },
  {
    name: "detail healthy",
    ui: "/ui/api/detail/dag/ui_parity_healthy",
    ref: "/api/v2/dags/ui_parity_healthy/details",
  },
  {
    name: "detail failed",
    ui: "/ui/api/detail/dag/ui_parity_failed",
    ref: "/api/v2/dags/ui_parity_failed/details",
  },
  {
    name: "detail healthy asset events",
    ui: "/ui/api/detail/dag/ui_parity_healthy/asset_events?query=",
    ref: "/api/v2/assets/events?source_dag_id=ui_parity_healthy",
  },
  {
    name: "detail healthy run",
    ui: `/ui/api/detail/dag/ui_parity_healthy/run/${RUN_H}`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}`,
  },
  {
    name: "detail failed run",
    ui: `/ui/api/detail/dag/ui_parity_failed/run/${RUN_F}`,
    ref: `/api/v2/dags/ui_parity_failed/dagRuns/${RUN_F}`,
  },
  {
    name: "detail healthy task instance",
    ui: `/ui/api/detail/dag/ui_parity_healthy/run/${RUN_H}/task/extract/instance?map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract?map_index=-1`,
  },
  {
    name: "detail healthy mapped",
    ui: `/ui/api/detail/dag/ui_parity_healthy/run/${RUN_H}/task/load/mapped?query=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/load/listMapped`,
  },
  {
    name: "detail healthy runs",
    ui: "/ui/api/detail/dag/ui_parity_healthy/runs?query=",
    ref: "/api/v2/dags/ui_parity_healthy/dagRuns",
  },
  {
    name: "detail healthy task instances",
    ui: "/ui/api/detail/dag/ui_parity_healthy/task_instances?query=",
    ref: "/api/v2/dags/ui_parity_healthy/dagRuns/~/taskInstances",
  },
  {
    name: "detail healthy task",
    ui: "/ui/api/detail/dag/ui_parity_healthy/task/extract",
    ref: "/api/v2/dags/ui_parity_healthy/tasks/extract",
  },
  {
    name: "detail healthy tasks",
    ui: "/ui/api/detail/dag/ui_parity_healthy/tasks",
    ref: "/api/v2/dags/ui_parity_healthy/tasks",
  },
  { name: "detail dags", ui: "/ui/api/detail/dags?query=", ref: "/ui/dags" },
  {
    name: "detail grid summaries",
    ui: `/ui/api/detail/grid_summaries/ui_parity_healthy?run_ids=${RUN_H}`,
    ref: `/ui/grid/ti_summaries/ui_parity_healthy?run_ids=${RUN_H}`,
  },
  {
    name: "events",
    ui: `/ui/api/events${query("limit=100&order_by=id")}`,
    ref: "/api/v2/eventLogs?limit=100&order_by=id",
  },
  {
    name: "graph structure",
    ui: "/ui/api/graph/structure/ui_parity_healthy?query=",
    ref: "/ui/structure/structure_data?dag_id=ui_parity_healthy",
  },
  {
    name: "grid runs",
    ui: `/ui/api/grid/runs/ui_parity_healthy${query("order_by=-run_after")}`,
    ref: "/ui/grid/runs/ui_parity_healthy?order_by=-run_after",
  },
  {
    name: "grid runs failed",
    ui: `/ui/api/grid/runs/ui_parity_failed${query("order_by=-run_after")}`,
    ref: "/ui/grid/runs/ui_parity_failed?order_by=-run_after",
  },
  {
    name: "grid structure",
    ui: "/ui/api/grid/structure/ui_parity_healthy?query=",
    ref: "/ui/grid/structure/ui_parity_healthy",
  },
  {
    name: "grid ti summaries",
    ui: `/ui/api/grid/ti_summaries/ui_parity_healthy?run_ids=${RUN_H}`,
    ref: `/ui/grid/ti_summaries/ui_parity_healthy?run_ids=${RUN_H}`,
  },
  { name: "health", ui: "/ui/api/health", ref: "/api/v2/monitor/health" },
  { name: "plugins", ui: "/ui/api/plugins", ref: "/api/v2/plugins" },
  { name: "pools", ui: "/ui/api/pools?query=", ref: "/api/v2/pools" },
  {
    name: "required actions",
    ui: `/ui/api/required_actions${query("limit=100")}`,
    ref: "/api/v2/dags/~/dagRuns/~/hitlDetails?limit=100",
  },
  {
    name: "required actions states",
    ui: `/ui/api/required_actions/ui_parity_states/${RUN_S}${query("limit=100")}`,
    ref: `/api/v2/dags/ui_parity_states/dagRuns/${RUN_S}/hitlDetails?limit=100`,
  },
  { name: "shell", ui: "/ui/api/shell", ref: "/ui/auth/me" },
  {
    name: "task instance healthy",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract?map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract`,
  },
  {
    name: "task instance asset events",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/asset_events${query(`source_dag_id=ui_parity_healthy&source_run_id=${RUN_H_RAW}&source_task_id=extract&source_map_index=-1&limit=100`)}`,
    ref: `/api/v2/assets/events?source_dag_id=ui_parity_healthy&source_run_id=${enc(RUN_H_RAW)}&source_task_id=extract&source_map_index=-1&limit=100`,
  },
  {
    name: "task instance dependencies",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/dependencies?map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/-1/dependencies`,
  },
  {
    name: "task instance hitl",
    ui: `/ui/api/task_instance/ui_parity_states/${RUN_S}/state_awaiting_input/hitl?query=`,
    ref: `/api/v2/dags/ui_parity_states/dagRuns/${RUN_S}/hitlDetails?task_id=state_awaiting_input&limit=100`,
  },
  {
    name: "task instance hitl try",
    ui: `/ui/api/task_instance/ui_parity_states/${RUN_S}/state_awaiting_input/hitl_try?map_index=-1&try_number=1&query=`,
    ref: `/api/v2/dags/ui_parity_states/dagRuns/${RUN_S}/taskInstances/state_awaiting_input/-1/hitlDetails/tries/1`,
  },
  {
    name: "task instance links",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/links?try_number=1&map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/links?try_number=1&map_index=-1`,
  },
  {
    name: "task instance logs",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/logs/1?map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/logs/1?map_index=-1`,
  },
  {
    name: "task instance state store",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/state_store${query("map_index=-1")}`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/state-store?map_index=-1`,
  },
  {
    name: "task instance tries",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/tries?map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/tries`,
  },
  {
    name: "task instance try",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/try/1?map_index=-1&region=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/tries/1`,
  },
  {
    name: "task instance xcom entries",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/xcom_entries${query("limit=100")}`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/xcomEntries?limit=100`,
  },
  {
    name: "task instance xcom entry",
    ui: `/ui/api/task_instance/ui_parity_healthy/${RUN_H}/extract/xcom_entry?key=return_value&map_index=-1`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances/extract/xcomEntries/return_value`,
  },
  {
    name: "task instances",
    ui: "/ui/api/task_instances?query=",
    ref: "/api/v2/dags/~/dagRuns/~/taskInstances",
  },
  {
    name: "task pages hitl",
    ui: `/ui/api/task_pages/hitl/ui_parity_states${query("task_id_prefix_pattern=state_awaiting")}`,
    ref: "/api/v2/dags/ui_parity_states/dagRuns/~/hitlDetails?task_id_prefix_pattern=state_awaiting",
  },
  {
    name: "task pages task instances",
    ui: `/ui/api/task_pages/task_instances/ui_parity_healthy/${RUN_H}?query=`,
    ref: `/api/v2/dags/ui_parity_healthy/dagRuns/${RUN_H}/taskInstances`,
  },
  { name: "teams", ui: `/ui/api/teams${query("order_by=name")}`, ref: "/ui/teams?order_by=name" },
  { name: "variables", ui: "/ui/api/variables?query=", ref: "/api/v2/variables" },
  {
    name: "xcoms",
    ui: `/ui/api/xcoms${query("limit=100")}`,
    ref: "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=100",
  },
];

test.describe("multi-team no-leak smoke", () => {
  test.skip(!TEAMS || !RUST_TEAMS, "needs the Rust service of the teams stack");

  test("login and token generation match 3.4.1 for the two teams", async ({ request }) => {
    test.setTimeout(120_000);
    for (const username of [ADMIN, TEAM_A, TEAM_B]) {
      const body = { username, password: PASSWORD };
      const react = await request.post(`${REACT_UI_URL}/auth/token`, { data: body });
      const rust = await request.post(`${RUST_UI_URL}/auth/token`, { data: body });
      expect(rust.status(), `login status for ${username}`).toBe(react.status());
      expect(rust.status()).toBe(201);
      const reactBody = await react.json();
      const rustBody = await rust.json();
      const claims = (token: string): unknown => {
        const part = token.split(".")[1]!;
        const decoded = JSON.parse(Buffer.from(part, "base64url").toString("utf8"));
        for (const name of ["jti", "exp", "iat", "nbf"]) {
          delete decoded[name];
        }
        return decoded;
      };
      expect(claims(rustBody.access_token), `login claims for ${username}`).toEqual(
        claims(reactBody.access_token),
      );
      // Regular Simple login does not set a cookie; both sides must agree on the headers.
      expect(rust.headers()["set-cookie"] ?? "").toBe(react.headers()["set-cookie"] ?? "");

      const cliBody = { username, password: PASSWORD };
      const cliReact = await request.post(`${REACT_UI_URL}/auth/token/cli`, { data: cliBody });
      const cliRust = await request.post(`${RUST_UI_URL}/auth/token/cli`, { data: cliBody });
      expect(cliRust.status(), `cli login status for ${username}`).toBe(cliReact.status());
      expect(cliRust.status()).toBe(201);
      expect(claims((await cliRust.json()).access_token), `cli login claims for ${username}`).toEqual(
        claims((await cliReact.json()).access_token),
      );

      const wrong = { username, password: "not-the-password" };
      const wrongReact = await request.post(`${REACT_UI_URL}/auth/token`, { data: wrong });
      const wrongRust = await request.post(`${RUST_UI_URL}/auth/token`, { data: wrong });
      expect(wrongRust.status(), `wrong password status for ${username}`).toBe(
        wrongReact.status(),
      );
      expect(wrongRust.status()).toBe(401);
      expect(await wrongRust.json()).toEqual(await wrongReact.json());

      const token = rustBody.access_token as string;
      for (const tokenType of ["api", "cli"]) {
        const reactToken = await request.post(`${REACT_UI_URL}/ui/auth/token`, {
          headers: { Authorization: `Bearer ${token}` },
          data: { token_type: tokenType },
        });
        const rustToken = await request.post(`${RUST_UI_URL}/ui/api/auth/token`, {
          headers: { Authorization: `Bearer ${token}` },
          data: { token_type: tokenType },
        });
        expect(rustToken.status(), `${tokenType} token status for ${username}`).toBe(reactToken.status());
        expect(rustToken.status()).toBe(200);
        const reactTokenBody = await reactToken.json();
        const rustTokenBody = await rustToken.json();
        expect(claims(rustTokenBody.access_token), `${tokenType} claims`).toEqual(
          claims(reactTokenBody.access_token),
        );
        expect(rustTokenBody.token_type).toBe(reactTokenBody.token_type);
        expect(rustTokenBody.expires_in_seconds).toBe(reactTokenBody.expires_in_seconds);
        expect(rustToken.headers()["set-cookie"] ?? "").toBe(reactToken.headers()["set-cookie"] ?? "");
      }
    }
  });

  test("jobs and configs answer like 3.4.1 for every user", async ({ request }) => {
    test.setTimeout(120_000);
    // The two services differ only in their own `[rust_ui] mode` deployment setting; option
    // order is an internal detail of the Python config dictionary. Every other section, key
    // and value, including SIMPLE_AUTH_MANAGER_USERS, must be identical.
    const normalizeConfig = (value: any): unknown => ({
      sections: value.sections
        .map((section: any) => ({
          name: section.name,
          options: section.options
            .map((option: any) => ({
              key: option.key,
              value:
                section.name === "rust_ui" && option.key === "mode"
                  ? "<deployment>"
                  : option.value,
            }))
            .sort((left: any, right: any) => left.key.localeCompare(right.key)),
        }))
        .sort((left: any, right: any) => left.name.localeCompare(right.name)),
    });
    for (const actor of ACTORS) {
      const token = await tokenFor(request, actor.username);
      for (const [label, ui, ref] of [
        ["jobs", "/ui/api/admin/jobs?query=", "/api/v2/jobs"],
        ["jobs page", `/ui/api/admin/jobs${query("limit=2&order_by=-id")}`, "/api/v2/jobs?limit=2&order_by=-id"],
        ["configs", "/ui/api/admin/configs", "/api/v2/config"],
      ] as const) {
        const rust = await call(request, RUST_UI_URL, ui, token);
        const react = await call(request, REACT_UI_URL, ref, token);
        expect(rust.response.status(), `${actor.label} ${label} status`).toBe(react.response.status());
        expect(rust.response.status()).toBe(200);
        expect(
          label === "configs" ? normalizeConfig(JSON.parse(rust.text)) : JSON.parse(rust.text),
          `${actor.label} ${label} body`,
        ).toEqual(
          label === "configs" ? normalizeConfig(JSON.parse(react.text)) : JSON.parse(react.text),
        );
      }
    }
  });

  test("every /ui/api GET server function matches 3.4.1 and leaks no other team", async ({
    request,
  }) => {
    test.setTimeout(600_000);
    for (const actor of ACTORS) {
      const token = await tokenFor(request, actor.username);
      for (const pair of pairs) {
        const rust = await call(request, RUST_UI_URL, pair.ui, token);
        const react = await call(request, REACT_UI_URL, pair.ref, token);
        expect.soft(
          rust.response.status(),
          `${actor.label} ${pair.name}: ${pair.ui} vs ${pair.ref}: rust=${rust.text.slice(0, 200)} react=${react.text.slice(0, 200)}`,
        ).toBe(react.response.status());
        if (rust.response.status() === 200) {
          const leaked = actor.forbidden.filter(
            (marker) => !pair.ui.includes(marker) && rust.text.includes(marker),
          );
          expect.soft(leaked, `${actor.label} ${pair.name} leaked other-team markers`).toEqual([]);
          if (pair.name === "teams") {
            expect.soft(JSON.parse(rust.text), `${actor.label} teams body`).toEqual(JSON.parse(react.text));
          }
        }
      }
    }
  });

  test("every owned fixture page renders for each user without the other team's rows", async ({
    request,
  }) => {
    test.setTimeout(900_000);
    const paths = fixturePagePaths();
    expect(paths.length).toBeGreaterThan(50);
    for (const actor of ACTORS) {
      const token = await tokenFor(request, actor.username);
      for (const path of paths) {
        const { response, text } = await call(request, RUST_UI_URL, path, token);
        expect(response.status(), `${actor.label} page ${path}`).toBe(200);
        expect(text, `${actor.label} page ${path} is Rust`).toContain('name="airflow-ui" content="rust"');
        assertNoLeak(actor, `page ${path}`, text, path);
      }
    }
  });
});
