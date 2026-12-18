// The multi-team reference: what React 3.4.0 shows with SimpleAuthManager, `core.multi_team` and two
// teams (`fixtures/teams.sql`). Runs with `run.sh teams`; the Rust side joins when its gate falls.
import { expect, test, type Page } from "@playwright/test";

import { loginState } from "../support/auth.ts";
import { capture } from "../support/capture.ts";
import { CREDENTIALS, REACT_UI_URL, TEAMS } from "../support/env.ts";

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
// These lists have no team column in 3.4.0.
const NO_COLUMN = ["dag-runs", "events"];

test.describe("multi-team reference", () => {
  test.skip(!TEAMS, "needs the stack of `run.sh teams`");

  for (const { id, path, ready, a, b } of pages) {
    test(`${path} shows both teams to an admin`, async ({ browser }) => {
      const page = await capture(browser, "react", { id: `teams-admin-${id}`, path, ready }, LIGHT, ADMIN);
      expect(page.pageErrors).toEqual([]);
      expect(page.httpProblems).toEqual([]);
      expect(page.text).toContain(a);
      expect(page.text).toContain(b);
      if (!NO_COLUMN.includes(id)) {
        expect(page.text).toMatch(/\bteam_a\b/);
        expect(page.text).toMatch(/\bteam_b\b/);
      }
    });

    // 3.4.0 does not scope the job list to the caller's teams (`routes/public/job.py`).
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
