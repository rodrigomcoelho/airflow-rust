// The multi-team reference: what React 3.4.1 shows with SimpleAuthManager, `core.multi_team` and two
// teams (`fixtures/teams.sql`). Runs with `run.sh teams`; the Rust side joins when its gate falls.
import { execFileSync } from "node:child_process";

import { expect, test, type Locator, type Page } from "@playwright/test";

import { loginState } from "../support/auth.ts";
import { capture } from "../support/capture.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL, TEAMS } from "../support/env.ts";
import { compareText, formatTextDiff, normalizeText } from "../support/text.ts";

const ADMIN = CREDENTIALS.username;
const TEAM_A = "team_a_op";
const LIGHT = { theme: "light", locale: "en-US" } as const;

// `a` and `b` are the text of one row of each team.
const pages = [
  { id: "dags", path: "/dags", ready: '[data-testid="card-list"]', a: "UI parity healthy", b: "UI parity failed" },
  { id: "dag-runs", path: "/dag_runs", ready: '[data-testid="table-list"]', a: "UI parity healthy", b: "UI parity failed" },
  { id: "pools", path: "/pools", ready: '[data-testid="card-list"]', a: "ui_parity_pool", b: "ui_parity_team_b_pool" },
  { id: "connections", path: "/connections", ready: '[data-testid="table-list"]', a: "ui_parity_http", b: "ui_parity_postgres" },
  { id: "variables", path: "/variables", ready: "table", a: "ui_parity_greeting", b: "ui_parity_thresholds" },
  { id: "dag-bundles", path: "/dag_bundles", ready: '[data-testid="data-table-header"]', a: "ui_parity", b: "ui_parity_team_b" },
  { id: "events", path: "/events", ready: '[data-testid="data-table-header"]', a: "ui_parity_healthy", b: "ui_parity_failed" },
  { id: "jobs", path: "/jobs", ready: '[data-testid="data-table-header"]', a: "triggerer-a", b: "triggerer-b" },
];
// The 3.4.1 pages that show the team column, team field, team link or team filter.
const RUST_PAGES = [
  ...pages,
  { id: "task-instances", path: "/task_instances", ready: '[data-testid="table-list"]' },
  { id: "deadlines", path: "/deadlines", ready: '[data-testid="data-table-header"]' },
  { id: "xcoms", path: "/xcoms", ready: '[data-testid="data-table-header"]' },
  { id: "required-actions", path: "/required_actions", ready: '[data-testid="data-table-header"]' },
  { id: "run-header", path: "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00", ready: '[data-testid="header-card"]' },
  { id: "run-details", path: "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00/details", ready: '[data-testid="dag-run-state"]' },
  { id: "task-instance-header", path: "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00/tasks/extract", ready: '[data-testid="header-card"]' },
  { id: "task-instance-details", path: "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00/tasks/extract/details", ready: '[data-testid="header-card"]' },
  { id: "dag-bundle-detail", path: "/dag_bundles/ui_parity", ready: '[data-testid="header-card"]' },
  { id: "assets", path: "/assets", ready: '[data-testid="table-list"]' },
  { id: "asset-detail", path: "/assets/920001", ready: '[data-testid="header-card"]' },
];
// Team-b details are only visible to the admin.
const RUST_ADMIN_PAGES = [
  { id: "run-details-failed", path: "/dags/ui_parity_failed/runs/scheduled__2026-01-15T05:00:00+00:00/details", ready: '[data-testid="dag-run-state"]' },
  { id: "dag-bundle-detail-team-b", path: "/dag_bundles/ui_parity_team_b", ready: '[data-testid="header-card"]' },
];
const RUST_TEAMS = process.env.UI_PARITY_TEAMS_RUST === "1";

type FormKind = "pools" | "variables" | "connections";
type Actor = { readonly suffix: string; readonly teams: readonly string[]; readonly username: string };

const FORMS: Record<
  FormKind,
  { add: string; edit: string; path: string; ready: string }
> = {
  pools: { add: "Add Pool", edit: "Edit Pool", path: "/pools", ready: '[data-testid="card-list"]' },
  variables: { add: "Add Variable", edit: "Edit Variable", path: "/variables", ready: "table" },
  connections: {
    add: "Add Connection",
    edit: "Edit Connection",
    path: "/connections",
    ready: '[data-testid="table-list"]',
  },
};

const ACTORS: readonly Actor[] = [
  { suffix: "admin", teams: ["team_a", "team_b"], username: ADMIN },
  { suffix: "team_a", teams: ["team_a"], username: TEAM_A },
];

// The two-team stack keeps postgres private to the compose project; the form tests inspect the
// rows each UI write left there, not only what the list later renders.
function sql(sqlText: string): string {
  const project = process.env.UI_PARITY_PROJECT ?? "airflow-ui-parity-teams";
  return execFileSync(
    "docker",
    [
      "exec",
      "-i",
      `${project}-postgres-1`,
      "psql",
      "-U",
      "airflow",
      "-d",
      "airflow",
      "-X",
      "-q",
      "-A",
      "-t",
      "-F",
      "|",
      "-c",
      sqlText,
    ],
    { encoding: "utf8" },
  ).trim();
}

function resourceName(kind: FormKind, actor: Actor): string {
  return kind === "pools"
    ? `ui_forms_pool_${actor.suffix}`
    : kind === "variables"
      ? `ui_forms_var_${actor.suffix}`
      : `ui_forms_conn_${actor.suffix}`;
}

function cleanupRow(kind: FormKind, name: string): void {
  const statement =
    kind === "pools"
      ? `delete from slot_pool where pool = '${name}'`
      : kind === "variables"
        ? `delete from variable where key = '${name}'`
        : `delete from connection where conn_id = '${name}'`;
  sql(`${statement}; delete from log where extra::text like '%${name}%'`);
}

function readRow(kind: FormKind, name: string): string {
  if (kind === "pools") {
    return sql(
      `select pool || '|' || slots || '|' || coalesce(description, '<null>') || '|' || ` +
        `case when include_deferred then 'true' else 'false' end || '|' || ` +
        `coalesce(team_name, '<null>') from slot_pool where pool = '${name}'`,
    );
  }
  if (kind === "variables") {
    return sql(
      `select key || '|' || ` +
        `case when is_encrypted then 'encrypted' else coalesce(val, '<null>') end || '|' || ` +
        `coalesce(description, '<null>') || '|' || coalesce(team_name, '<null>') ` +
        `from variable where key = '${name}'`,
    );
  }
  return sql(
    `select conn_id || '|' || conn_type || '|' || coalesce(host, '<null>') || '|' || ` +
      `coalesce(team_name, '<null>') || '|' || ` +
      `case when password is not null then 'password' else 'no-password' end ` +
      `from connection where conn_id = '${name}'`,
  );
}

function teamOrNull(team: string): string {
  return team === "" ? "<null>" : team;
}

function teamControl(dialog: Locator, target: "react" | "rust"): Locator {
  return target === "react"
    ? dialog.getByRole("combobox", { name: "Team" })
    : dialog.getByTestId("team-selector");
}

async function selectedTeam(dialog: Locator, target: "react" | "rust"): Promise<string> {
  const control = teamControl(dialog, target);
  if (target === "rust") {
    return (await control.inputValue()).trim();
  }
  const text = await control.evaluate(
    (element) => element.parentElement?.parentElement?.innerText ?? "",
  );
  const value = text.trim();
  return value === "Select a team" ? "" : value;
}

async function chooseTeam(
  page: Page,
  dialog: Locator,
  target: "react" | "rust",
  teams: readonly string[],
  team: string,
): Promise<string[]> {
  const control = teamControl(dialog, target);
  await expect(control).toBeVisible();
  await expect(dialog).toContainText("Optional. Restrict usage to a specific team.");
  if (target === "react") {
    await expect(control).toBeEnabled();
    await control.click();
    const options = page.getByRole("option");
    await expect(options.first()).toBeVisible();
    const offered = (await options.allInnerTexts()).map((text) => text.trim());
    await page.getByRole("option", { name: team, exact: true }).click();
    return offered;
  }
  await expect(control.locator("option").first()).toHaveText("Select a team");
  await expect
    .poll(async () => (await control.locator("option").allInnerTexts()).slice(1).map((text) => text.trim()))
    .toEqual([...teams]);
  const offered = (await control.locator("option").allInnerTexts()).slice(1).map((text) => text.trim());
  await control.selectOption(team);
  return offered;
}

async function clearTeam(dialog: Locator, target: "react" | "rust"): Promise<void> {
  if (target === "rust") {
    await teamControl(dialog, target).selectOption("");
    return;
  }
  const clear = dialog.locator('button[aria-label="Clear selected options"]');
  await expect(clear).toHaveCount(1);
  await clear.click({ force: true });
  await expect.poll(() => selectedTeam(dialog, target)).toBe("");
}

async function dismissToasts(page: Page): Promise<void> {
  const close = page.locator(".airflow-toast-close");
  while ((await close.count()) > 0) {
    await close.first().click({ force: true });
  }
}

async function saveDialog(page: Page, dialog: Locator): Promise<void> {
  const save = dialog.getByRole("button", { name: "Save" });
  await expect(save).toBeEnabled();
  await save.click();
  await expect(page.getByRole("dialog")).toBeHidden({ timeout: 15_000 });
  await dismissToasts(page);
}

async function variableValue(page: Page, name: string): Promise<string> {
  const response = await page.request.get(`/api/v2/variables/${encodeURIComponent(name)}`);
  expect(response.ok(), `variable ${name} REST read`).toBe(true);
  return ((await response.json()) as { value: string }).value;
}

async function rowAction(page: Page, name: string, label: string): Promise<Locator> {
  const row = page.locator("tr").filter({ hasText: name });
  if ((await row.count()) > 0) {
    return row.first().getByRole("button", { name: label });
  }
  const buttons = page.getByRole("button", { name: label });
  const count = await buttons.count();
  let best: { index: number; length: number } | null = null;
  for (let index = 0; index < count; index += 1) {
    const length = await buttons.nth(index).evaluate((element, target) => {
      let node: HTMLElement | null = element.parentElement;
      let smallest: number | null = null;
      for (let depth = 0; node !== null && depth < 10; depth += 1, node = node.parentElement) {
        const text = node.innerText ?? "";
        if (text.includes(target)) {
          smallest = smallest === null ? text.length : Math.min(smallest, text.length);
        }
      }
      return smallest ?? -1;
    }, name);
    if (length >= 0 && (best === null || length < best.length)) {
      best = { index, length };
    }
  }
  if (best === null) {
    throw new Error(`no ${label} button for ${name}`);
  }
  return buttons.nth(best.index);
}

async function openForm(page: Page, kind: FormKind): Promise<void> {
  const spec = FORMS[kind];
  await page.goto(spec.path);
  await page.locator(spec.ready).first().waitFor({ state: "visible" });
  await page.waitForLoadState("networkidle");
}

async function openAdd(page: Page, kind: FormKind): Promise<Locator> {
  await page.getByRole("button", { name: FORMS[kind].add }).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  return dialog;
}

async function openEdit(page: Page, kind: FormKind, name: string): Promise<Locator> {
  await expect(page.getByText(name).first()).toBeVisible();
  await (await rowAction(page, name, FORMS[kind].edit)).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  return dialog;
}

async function runFormFlow(
  page: Page,
  kind: FormKind,
  target: "react" | "rust",
  actor: Actor,
): Promise<string[]> {
  const name = resourceName(kind, actor);
  const steps: string[] = [];
  const plan =
    actor.suffix === "admin"
      ? { create: "team_b", edits: ["team_a", ""] }
      : { create: "team_a", edits: ["", "team_a"] };
  const selectOrClear = async (dialog: Locator, team: string): Promise<string[]> => {
    if (team === "") {
      await clearTeam(dialog, target);
      return [];
    }
    return chooseTeam(page, dialog, target, actor.teams, team);
  };
  const editStep = async (
    stepIndex: number,
    currentTeam: string,
    nextTeam: string,
    editOther: (dialog: Locator) => Promise<void>,
  ): Promise<void> => {
    const dialog = await openEdit(page, kind, name);
    await expect
      .poll(() => selectedTeam(dialog, target), { message: `${target} ${kind} edit initial team` })
      .toBe(currentTeam);
    await editOther(dialog);
    const offered = await selectOrClear(dialog, nextTeam);
    if (offered.length > 0) {
      expect(offered, `${target} ${kind} edit options`).toEqual([...actor.teams]);
    }
    await expect
      .poll(() => selectedTeam(dialog, target), { message: `${target} ${kind} edit selected team` })
      .toBe(nextTeam);
    await saveDialog(page, dialog);
    await expect(page.getByText(name).first()).toBeVisible();
    const expected =
      kind === "pools"
        ? `${name}|7|edited pool|false|${teamOrNull(nextTeam)}`
        : kind === "variables"
          ? `${name}|encrypted|created variable|${teamOrNull(nextTeam)}`
          : `${name}|http|edited.example|${teamOrNull(nextTeam)}|no-password`;
    expect(readRow(kind, name), `${target} ${kind} edit ${stepIndex + 1} row`).toBe(expected);
    if (kind === "variables") {
      expect(await variableValue(page, name), `${target} ${kind} edit value`).toBe("edited");
    }
    steps.push(`edit${stepIndex + 1}:${readRow(kind, name)}`);
  };

  await openForm(page, kind);
  let dialog = await openAdd(page, kind);
  if (kind === "pools") {
    await dialog.getByLabel(/^Name/).fill(name);
    await dialog.getByLabel(/^Slots/).fill("7");
    await dialog.getByLabel(/^Description/).fill("created pool");
  } else if (kind === "variables") {
    await dialog.getByLabel(/^Key/).fill(name);
    await dialog.getByLabel(/^Value/).fill("initial");
    await dialog.getByLabel(/^Description/).fill("created variable");
  } else {
    await dialog.getByLabel(/^Connection ID/).fill(name);
    if (target === "react") {
      await dialog.getByRole("combobox").first().click();
      await page.getByRole("option", { name: "HTTP", exact: true }).click();
    } else {
      await dialog.locator("#conn_type").selectOption("http");
    }
    await dialog.getByLabel(/^Host/).fill("created.example");
  }
  await expect
    .poll(() => selectedTeam(dialog, target), { message: `${target} ${kind} create default team` })
    .toBe("");
  const offered = await chooseTeam(page, dialog, target, actor.teams, plan.create);
  expect(offered, `${target} ${kind} create options`).toEqual([...actor.teams]);
  await expect
    .poll(() => selectedTeam(dialog, target), { message: `${target} ${kind} create selected team` })
    .toBe(plan.create);
  await saveDialog(page, dialog);
  await expect(page.getByText(name).first()).toBeVisible();
  const expectedCreate =
    kind === "pools"
      ? `${name}|7|created pool|false|${plan.create}`
      : kind === "variables"
        ? `${name}|encrypted|created variable|${plan.create}`
        : `${name}|http|created.example|${plan.create}|no-password`;
  expect(readRow(kind, name), `${target} ${kind} create row`).toBe(expectedCreate);
  if (kind === "variables") {
    expect(await variableValue(page, name), `${target} ${kind} create value`).toBe("initial");
  }
  steps.push(`create:${readRow(kind, name)}`);

  await editStep(0, plan.create, plan.edits[0]!, async (editDialog) => {
    if (kind === "pools") {
      await editDialog.getByLabel(/^Description/).fill("edited pool");
    } else if (kind === "variables") {
      await editDialog.getByLabel(/^Value/).fill("edited");
    } else {
      await editDialog.getByLabel(/^Host/).fill("edited.example");
    }
  });
  await editStep(1, plan.edits[0]!, plan.edits[1]!, async () => {});
  return steps;
}

test.describe("multi-team reference", () => {
  test.skip(!TEAMS, "needs the stack of `run.sh teams`");

  for (const { id, path, ready, a, b } of pages) {
    test(`${path} shows both teams to an admin`, async ({ browser }) => {
      const page = await capture(browser, "react", { id: `teams-admin-${id}`, path, ready }, LIGHT, ADMIN);
      expect(page.pageErrors).toEqual([]);
      expect(page.httpProblems).toEqual([]);
      expect(page.text).toContain(a);
      expect(page.text).toContain(b);
      expect(page.text).toMatch(/\bteam_a\b/);
      expect(page.text).toMatch(/\bteam_b\b/);
    });

    // 3.4.1 does not scope the job list to the caller's teams (`routes/public/job.py`).
    if (id !== "jobs") {
      test(`${path} hides team_b from a team_a user`, async ({ browser }) => {
        const page = await capture(browser, "react", { id: `teams-op-${id}`, path, ready }, LIGHT, TEAM_A);
        expect(page.pageErrors).toEqual([]);
        expect(page.httpProblems).toEqual([]);
        expect(page.text).toContain(a);
        expect(page.text).not.toContain(b);
        expect(page.text).not.toContain("team_b");
      });
    }
  }

  test("the team list only offers the caller's teams", async ({ request }) => {
    for (const [username, teams] of [[ADMIN, ["team_a", "team_b"]], [TEAM_A, ["team_a"]]] as const) {
      const login = await request.post(`${REACT_UI_URL}/auth/token`, {
        data: { username, password: CREDENTIALS.password },
      });
      const { access_token: token } = await login.json();
      const response = await request.get(`${REACT_UI_URL}/ui/teams?order_by=name`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      expect(response.status()).toBe(200);
      expect(await response.json()).toEqual({
        teams: teams.map((name) => ({ name })),
        total_entries: teams.length,
      });
    }
  });

  test("the team filter narrows the Dag list", async ({ browser }) => {
    const route = { id: "teams-filter-dags", path: "/dags?teams=team_a", ready: '[data-testid="card-list"]' };
    const page = await capture(browser, "react", route, LIGHT, ADMIN);
    expect(page.pageErrors).toEqual([]);
    expect(page.httpProblems).toEqual([]);
    expect(page.text).toContain("UI parity healthy");
    expect(page.text).not.toContain("UI parity failed");
  });

  test.describe("Rust multi-team parity", () => {
    test.skip(!RUST_TEAMS, "needs the Rust service of the teams stack");

    for (const { id, path, ready } of RUST_PAGES) {
      for (const [username, label] of [[ADMIN, "admin"], [TEAM_A, "team_a"]] as const) {
        test(`${path} matches React for ${label}`, async ({ browser }) => {
          const react = await capture(
            browser,
            "react",
            { id: `teams-react-${id}-${label}`, path, ready },
            LIGHT,
            username,
          );
          const rust = await capture(
            browser,
            "rust",
            { id: `teams-rust-${id}-${label}`, path, ready },
            LIGHT,
            username,
          );
          expect(react.pageErrors, `React page errors on ${path}`).toEqual([]);
          expect(rust.pageErrors, `Rust page errors on ${path}`).toEqual([]);
          expect(react.httpProblems, `React HTTP errors on ${path}`).toEqual([]);
          expect(rust.httpProblems, `Rust HTTP errors on ${path}`).toEqual([]);
          expect(rust.title).toBe(react.title);
          const diff = compareText(react.text, rust.text);
          expect(diff, diff ? formatTextDiff(diff) : "").toBeNull();
        });
      }
    }

    for (const { id, path, ready } of RUST_ADMIN_PAGES) {
      test(`${path} matches React for the team_b admin`, async ({ browser }) => {
        const react = await capture(browser, "react", { id: `teams-react-${id}-admin`, path, ready }, LIGHT, ADMIN);
        const rust = await capture(browser, "rust", { id: `teams-rust-${id}-admin`, path, ready }, LIGHT, ADMIN);
        expect(react.pageErrors, `React page errors on ${path}`).toEqual([]);
        expect(rust.pageErrors, `Rust page errors on ${path}`).toEqual([]);
        expect(react.httpProblems, `React HTTP errors on ${path}`).toEqual([]);
        expect(rust.httpProblems, `Rust HTTP errors on ${path}`).toEqual([]);
        expect(rust.title).toBe(react.title);
        const diff = compareText(react.text, rust.text);
        expect(diff, diff ? formatTextDiff(diff) : "").toBeNull();
      });
    }

    test("Dag details header and team row match React", async ({ browser }) => {
      const routes = [
        { dag: "ui_parity_healthy", team: "team_a", users: [ADMIN, TEAM_A] },
        { dag: "ui_parity_failed", team: "team_b", users: [ADMIN] },
      ];
      for (const { dag, team, users } of routes) {
        for (const username of users) {
          const texts: Array<[string, string]> = [];
          for (const target of ["react", "rust"] as const) {
            const baseURL = target === "react" ? REACT_UI_URL : RUST_UI_URL;
            const context = await browser.newContext({
              baseURL,
              storageState: await loginState(browser, baseURL, username),
            });
            try {
              const page = await context.newPage();
              await page.goto(`/dags/${dag}/details`);
              await page.locator('[data-testid="dag-details-table"]').waitFor({ state: "visible" });
              await page.waitForLoadState("networkidle");
              texts.push([
                flattenText(await page.locator('[data-testid="header-card"]').innerText()),
                flattenText(await page.locator('[data-testid="team-row"]').innerText()),
              ]);
            } finally {
              await context.close();
            }
          }
          expect(texts[0][1], `${targetLabel(username)} ${dag} team row`).toContain(`Team ${team}`);
          expect(texts[1], `${targetLabel(username)} ${dag}`).toEqual(texts[0]);
        }
      }
    });

    for (const path of ["/dags?teams=team_a", "/events?teams=team_b"]) {
      const ready = path.startsWith("/dags")
        ? '[data-testid="card-list"]'
        : '[data-testid="data-table-header"]';
      test(`${path} matches React for admin`, async ({ browser }) => {
        const id = path.replaceAll(/[^a-z0-9]+/gi, "-");
        const react = await capture(
          browser,
          "react",
          { id: `teams-react-filter-${id}`, path, ready },
          LIGHT,
          ADMIN,
        );
        const rust = await capture(
          browser,
          "rust",
          { id: `teams-rust-filter-${id}`, path, ready },
          LIGHT,
          ADMIN,
        );
        expect(react.pageErrors).toEqual([]);
        expect(rust.pageErrors).toEqual([]);
        expect(react.httpProblems).toEqual([]);
        expect(rust.httpProblems).toEqual([]);
        expect(rust.text).toContain("team");
        // The collapsed pill keeps label and value in one flex row; React's innerText puts the
        // flex items on separate lines while Rust keeps the inline span, so compare the text
        // with all whitespace runs collapsed for these filtered URLs.
        expect(flattenText(rust.text)).toBe(flattenText(react.text));
      });
    }

    test("the Rust team filter offers only the caller's teams", async ({ browser }) => {
      for (const [username, teams] of [[ADMIN, ["team_a", "team_b"]], [TEAM_A, ["team_a"]]] as const) {
        const context = await browser.newContext({
          baseURL: RUST_UI_URL,
          storageState: await loginState(browser, RUST_UI_URL, username),
        });
        try {
          const page = await context.newPage();
          await page.goto("/dags");
          await page.locator('[data-testid="card-list"]').first().waitFor({ state: "visible" });
          await page.waitForLoadState("networkidle");
          await page.locator('[data-testid="add-filter-button"]').click();
          await page.locator('[data-testid="add-filter-teams"]').click();
          await expect(page.locator('[data-testid^="teams-filter-"]')).toHaveCount(teams.length);
          for (const team of teams) {
            await expect(page.locator(`[data-testid="teams-filter-${team}"]`)).toHaveCount(1);
          }
        } finally {
          await context.close();
        }
      }
    });

    test("asset dependency popovers show the team the same way", async ({ browser }) => {
      const places = [
        {
          path: "/assets",
          ready: '[data-testid="table-list"]',
          button: (page: Page) => page.locator("tr").filter({ hasText: "ui_parity_raw_orders" }).getByRole("button", { name: "1 Task" }),
        },
        {
          path: "/assets/920001",
          ready: '[data-testid="header-card"]',
          button: (page: Page) => page.getByRole("button", { name: "1 Task" }),
        },
      ];
      for (const username of [ADMIN, TEAM_A]) {
        for (const { path, ready, button } of places) {
          const texts: string[] = [];
          for (const target of ["react", "rust"] as const) {
            const baseURL = target === "react" ? REACT_UI_URL : RUST_UI_URL;
            const context = await browser.newContext({
              baseURL,
              storageState: await loginState(browser, baseURL, username),
            });
            try {
              const page = await context.newPage();
              await page.goto(path);
              await page.locator(ready).waitFor({ state: "visible" });
              await page.waitForLoadState("networkidle");
              const trigger = button(page);
              await trigger.click();
              const dialog = page.locator('[role="dialog"]:not([data-state="closed"])');
              await expect(dialog).toBeVisible();
              texts.push(flattenText(await dialog.innerText()));
            } finally {
              await context.close();
            }
          }
          expect(texts[0], `${targetLabel(username)} ${path}`).toContain("team_a");
          expect(texts[1], `${targetLabel(username)} ${path}`).toBe(texts[0]);
        }
      }
    });

    test("the user menu lists the caller's teams in both UIs", async ({ browser }) => {
      for (const [username, teams] of [[ADMIN, ["team_a", "team_b"]], [TEAM_A, ["team_a"]]] as const) {
        for (const target of ["react", "rust"] as const) {
          const baseURL = target === "react" ? REACT_UI_URL : RUST_UI_URL;
          const context = await browser.newContext({
            baseURL,
            storageState: await loginState(browser, baseURL, username),
          });
          try {
            const page = await context.newPage();
            await page.goto("/home");
            await page.locator('[data-testid="stats-card"]').first().waitFor({ state: "visible" });
            await page.waitForLoadState("networkidle");
            const trigger = page.getByRole("button", { name: "User" });
            const box = await trigger.boundingBox();
            expect(box).not.toBeNull();
            // A raw pointer move opens the menu on hover; clicking a trigger whose backdrop is
            // already open (Rust) or whose hover dwell fires mid-click (React) would be racy.
            await page.mouse.move(box!.x + box!.width / 2, box!.y + box!.height / 2);
            const menu = page.getByRole("menu");
            await expect(menu).toBeVisible();
            await expect(menu).toContainText("Teams");
            for (const team of teams) {
              await expect(menu).toContainText(team);
            }
            if (username === TEAM_A) {
              await expect(menu).not.toContainText("team_b");
            }
          } finally {
            await context.close();
          }
        }
      }
    });

    for (const kind of ["pools", "variables", "connections"] as const) {
      for (const actor of ACTORS) {
        test(`${kind} team selector create/edit flows match React for ${actor.suffix}`, async ({
          browser,
        }) => {
          const name = resourceName(kind, actor);
          const flows: Record<"react" | "rust", string[]> = { react: [], rust: [] };
          for (const target of ["react", "rust"] as const) {
            const baseURL = target === "react" ? REACT_UI_URL : RUST_UI_URL;
            cleanupRow(kind, name);
            const context = await browser.newContext({
              baseURL,
              storageState: await loginState(browser, baseURL, actor.username),
            });
            try {
              const page = await context.newPage();
              const pageErrors: string[] = [];
              page.on("pageerror", (error) => pageErrors.push(error.message));
              flows[target] = await runFormFlow(page, kind, target, actor);
              expect(pageErrors, `${target} ${kind} page errors`).toEqual([]);
            } finally {
              await context.close();
              cleanupRow(kind, name);
            }
          }
          expect(flows.rust, `${kind} ${actor.suffix} flow`).toEqual(flows.react);
        });
      }
    }
  });

  function flattenText(text: string): string {
    return normalizeText(text)
      .replace(/\s+/g, " ")
      .replace(/\s*:\s*/g, ": ")
      .trim();
  }

  function targetLabel(username: string): string {
    return username === ADMIN ? "admin" : "team_a_op";
  }

  const forms = [
    { path: "/pools", button: "Add Pool" },
    { path: "/connections", button: "Add Connection" },
    { path: "/variables", button: "Add Variable" },
  ];
  for (const { path, button } of forms) {
    for (const [username, teams] of [[ADMIN, ["team_a", "team_b"]], [TEAM_A, ["team_a"]]] as const) {
      test(`${button} offers ${teams.join(" and ")} to ${username}`, async ({ browser }) => {
        const context = await browser.newContext({
          baseURL: REACT_UI_URL,
          storageState: await loginState(browser, REACT_UI_URL, username),
        });
        try {
          const page: Page = await context.newPage();
          await page.goto(path);
          await page.getByRole("button", { name: button }).click();
          await page.getByRole("dialog").getByRole("combobox", { name: "Team" }).click();
          await expect(page.getByRole("option")).toHaveText([...teams]);
        } finally {
          await context.close();
        }
      });
    }
  }

  test("another team's objects are forbidden", async ({ request }) => {
    const login = await request.post(`${REACT_UI_URL}/auth/token`, {
      data: { username: TEAM_A, password: CREDENTIALS.password },
    });
    const { access_token: token } = await login.json();
    const status = async (path: string) =>
      (await request.get(`${REACT_UI_URL}/api/v2/${path}`, { headers: { Authorization: `Bearer ${token}` } })).status();

    for (const [own, other] of [
      ["dags/ui_parity_healthy", "dags/ui_parity_failed"],
      ["pools/ui_parity_pool", "pools/ui_parity_team_b_pool"],
      ["variables/ui_parity_greeting", "variables/ui_parity_thresholds"],
      ["connections/ui_parity_http", "connections/ui_parity_postgres"],
    ] as const) {
      expect([await status(own), await status(other)], other).toEqual([200, 403]);
    }
  });

  test("the dashboard, bundle detail and plugins pages load for a team user", async ({ browser }) => {
    for (const route of [
      { id: "teams-dashboard", path: "/home", ready: '[data-testid="stats-card"]' },
      { id: "teams-bundle-detail", path: "/dag_bundles/ui_parity", ready: '[data-testid="header-card"]' },
      { id: "teams-plugins", path: "/plugins", ready: '[data-testid="data-table-header"]' },
    ]) {
      const page = await capture(browser, "react", route, LIGHT, TEAM_A);
      expect(page.pageErrors).toEqual([]);
      expect(page.httpProblems).toEqual([]);
    }
  });
});
