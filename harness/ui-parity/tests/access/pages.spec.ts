// The native pages, loaded in the browser by a user who reads `ui_parity_healthy` only.
import { expect, test } from "@playwright/test";

import { HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { loginState } from "../support/auth.ts";
import { capture } from "../support/capture.ts";
import { RUST_UI_URL } from "../support/env.ts";

const LIGHT = { theme: "light", locale: "en-US" } as const;
const run = "/dags/ui_parity_healthy/runs/scheduled__2026-01-15T06:00:00+00:00";
const pages = [
  { id: "home", path: "/home", ready: '[data-testid="stats-card"]' },
  { id: "dags", path: "/dags", ready: '[data-testid="card-list"]' },
  { id: "dag-runs", path: "/dag_runs", ready: '[data-testid="table-list"]' },
  { id: "task-instances", path: "/task_instances", ready: '[data-testid="table-list"]' },
  { id: "events", path: "/events", ready: '[data-testid="data-table-header"]' },
  { id: "assets", path: "/assets", ready: '[data-testid="table-list"]' },
  { id: "xcoms", path: "/xcoms", ready: '[data-testid="data-table-header"]' },
  { id: "jobs", path: "/jobs", ready: '[data-testid="data-table-header"]' },
  { id: "required-actions", path: "/required_actions", ready: '[data-testid="data-table-header"]' },
  { id: "dag", path: "/dags/ui_parity_healthy", ready: '[data-testid="header-card"]' },
  { id: "dag-runs-tab", path: "/dags/ui_parity_healthy/runs", ready: '[data-testid="table-list"]' },
  { id: "run", path: run, ready: '[data-testid="header-card"]' },
];

test.describe("native pages with one readable Dag", () => {
  withRestrictedUsers(
    [
      // `restricted-up.sql` already grants Audit Logs, ImportError and DAG Code.
      "DAG Runs", "Task Instances", "HITL Detail", "Assets", "Asset Aliases", "XComs", "Jobs", "Task Logs",
      "DAG Dependencies", "Pools", "DAG Warnings", "Plugins",
    ].map((resource) => ["can_read", resource]),
  );

  for (const route of pages) {
    test(`${route.path} is served natively and shows no hidden Dag`, async ({ browser }) => {
      const page = await capture(browser, "rust", { ...route, id: `access-${route.id}` }, LIGHT, ONE_DAG);
      // A 403 would mean the page rendered without its data, so the leak check below proves nothing.
      expect(page.httpProblems.filter(({ status, path }) => status === 403 && path.startsWith("/ui/api/"))).toEqual([]);
      expect(page.text).not.toMatch(HIDDEN);
    });
  }

  test("a hidden Dag's page shows none of its content", async ({ browser }) => {
    const context = await browser.newContext({
      baseURL: RUST_UI_URL,
      storageState: await loginState(browser, RUST_UI_URL, ONE_DAG),
    });
    try {
      const page = await context.newPage();
      const statuses: number[] = [];
      page.on("response", (response) => {
        if (new URL(response.url()).pathname.startsWith("/ui/api/")) statuses.push(response.status());
      });
      await page.goto("/dags/ui_parity_failed", { waitUntil: "networkidle" });
      expect(await page.locator('meta[name="airflow-ui"][content="rust"], html[data-airflow-ui="rust"]').count()).toBe(1);
      const text = await page.evaluate(() => document.body.innerText);
      // The task ids of the hidden Dag and the other hidden Dags.
      expect(text).not.toMatch(/failing_task|after_failure|ui_parity_(states|mapped|hidden|no_dag)/);
      expect(statuses).toContain(403);
    } finally {
      await context.close();
    }
  });
});
