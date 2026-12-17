// The Rust UI stays below the path of `[api] base_url`. The shards run these tests at the root and
// the base path job runs them under `UI_PARITY_BASE_PATH`.
import { expect, test } from "@playwright/test";

import { FIXTURE_NOW, RUST_UI_URL } from "./support/env.ts";
import { withTargetPage } from "./support/target-page.ts";

const { origin, pathname } = new URL(RUST_UI_URL);
const BASE = pathname.replace(/\/$/, "");

test.describe("@base-path", () => {
  test("an anonymous page or /ui request goes to login and comes back", async ({ request }) => {
    for (const path of ["/dags?limit=50", "/ui", "/ui/no-such-page"]) {
      const response = await request.get(`${RUST_UI_URL}${path}`, { maxRedirects: 0 });
      expect(response.status(), path).toBe(307);
      const location = new URL(response.headers()["location"] ?? "", origin);
      expect(location.pathname, path).toBe(`${BASE}/api/v2/auth/login`);
      expect(location.searchParams.get("next"), path).toBe(`${BASE}${path}`);
    }
  });

  test("a bad token is cleared at the deployment root", async ({ request }) => {
    const response = await request.get(`${RUST_UI_URL}/ui/api/detail/dags`, {
      headers: { cookie: "_token=bad" },
    });
    const paths = response
      .headersArray()
      .filter(({ name, value }) => name.toLowerCase() === "set-cookie" && value.startsWith("_token="))
      .map(({ value }) => /Path=([^;]*)/.exec(value)?.[1]);
    expect(paths).toEqual(BASE === "" ? ["/"] : [`${BASE}/`, "/"]);
  });

  test("pages, scripts and navigation stay below the path", async ({ browser }) => {
    test.setTimeout(180_000);
    await withTargetPage(browser, "rust", async (page) => {
      const outside: string[] = [];
      let documents = 0;
      page.on("request", (request) => {
        const url = new URL(request.url());
        // The browser asks for `/favicon.ico` on its own when a page names no icon.
        const ours = url.origin === origin && url.pathname !== "/favicon.ico";
        if (ours && !url.pathname.startsWith(`${BASE}/`)) {
          outside.push(url.pathname);
        }
        if (request.isNavigationRequest() && request.frame() === page.mainFrame()) {
          documents += 1;
        }
      });
      await page.clock.setFixedTime(new Date(FIXTURE_NOW));
      const open = async (path: string) => {
        await page.goto(`${RUST_UI_URL}${path}`);
        await page.waitForLoadState("networkidle");
        await expect(page.locator('meta[name="airflow-ui"][content="rust"]')).toHaveCount(1);
        const hrefs = await page
          .locator('a[href^="/"]')
          .evaluateAll((links) => links.map((link) => link.getAttribute("href") ?? ""));
        expect(hrefs.filter((href) => !href.startsWith(`${BASE}/`)), path).toEqual([]);
      };

      for (const path of ["/", "/dags", "/security/users", "/ui/no-such-page"]) {
        await open(path);
      }

      // The dialog loads its focus trap through `asset!()`, which knows no base path.
      await open("/pools");
      const focusTrap = page.waitForResponse((response) => response.url().includes("/focus-trap"));
      await page.getByRole("button", { name: /add pool/i }).click();
      expect((await focusTrap).status()).toBe(200);
      await expect(page.getByRole("dialog")).toBeVisible();

      // A router link changes the URL without loading a document.
      await open("/assets/920001");
      const loaded = documents;
      const link = page.locator("a.asset-node__link").first();
      const href = await link.getAttribute("href");
      await link.click();
      await expect(page).toHaveURL(`${origin}${href}`);
      await page.goBack();
      await expect(page).toHaveURL(`${RUST_UI_URL}/assets/920001`);
      expect(documents).toBe(loaded);

      expect(outside).toEqual([]);
    });
  });
});
