// Pages that read the clock while rendering, loaded with the browser's real clock. The route
// captures freeze the browser at the fixture instant, the same one the server is pinned to, so a
// value the client recomputes from its own clock cannot differ from the server's there.
import { expect, test } from "@playwright/test";

import { loginState } from "./support/auth.ts";
import { RUST_UI_URL } from "./support/env.ts";

const pages = [
  { path: "/dags/ui_parity_healthy", ready: '[data-testid="header-card"]' },
  { path: "/dags/ui_parity_healthy/tasks/extract", ready: '[data-testid="header-card"]' },
];

for (const { path, ready } of pages) {
  test(`${path} hydrates without errors on the real clock`, async ({ browser }) => {
    const context = await browser.newContext({
      baseURL: RUST_UI_URL,
      storageState: await loginState(browser, RUST_UI_URL),
    });
    try {
      const page = await context.newPage();
      const errors: string[] = [];
      page.on("pageerror", (error) => errors.push(error.stack ?? error.message));
      await page.goto(path, { waitUntil: "networkidle" });
      await page.locator(ready).first().waitFor({ state: "visible" });
      // Opening the range menu needs the hydrated click handler; a page still serving the static
      // shell never shows the options and fails here instead of passing before hydration runs.
      await page.locator('[data-testid="filter-duration"] button').first().click();
      await page
        .locator('[data-testid="filter-duration"] [role="option"]')
        .first()
        .waitFor({ state: "visible" });
      expect(await page.locator('meta[name="airflow-ui"][content="rust"]').count()).toBe(1);
      expect(errors).toEqual([]);
    } finally {
      await context.close();
    }
  });
}
