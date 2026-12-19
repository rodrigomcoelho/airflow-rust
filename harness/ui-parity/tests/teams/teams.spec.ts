// The multi-team reference: what React 3.4.1 shows with SimpleAuthManager, `core.multi_team` and two
// teams (`fixtures/teams.sql`). Runs with `run.sh teams`; the Rust side joins when its gate falls.
import { expect, test, type Page } from "@playwright/test";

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
