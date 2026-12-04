// One FAB login per target per worker; captures reuse the saved storage state.
import type { Browser, BrowserContextOptions } from "@playwright/test";

import { CREDENTIALS } from "./env.ts";

type StorageState = NonNullable<BrowserContextOptions["storageState"]>;

const cache = new Map<string, StorageState>();

export async function loginState(browser: Browser, baseURL: string): Promise<StorageState> {
  const cached = cache.get(baseURL);
  if (cached !== undefined) {
    return cached;
  }

  const context = await browser.newContext({ baseURL });
  try {
    const page = await context.newPage();
    await page.goto("/", { waitUntil: "domcontentloaded", timeout: 60_000 });

    // Unauthenticated `/` redirects to FAB's login page, but the redirect may not have completed
    // when `domcontentloaded` fires. Wait for either the login box or the React shell.
    await Promise.race([
      page.locator("#loginbox").waitFor({ state: "visible", timeout: 30_000 }).catch(() => undefined),
      page.locator("main").first().waitFor({ state: "visible", timeout: 30_000 }).catch(() => undefined),
    ]);

    if (await page.locator("#loginbox").isVisible().catch(() => false)) {
      await page.fill('form[name="login"] input[name="username"]', CREDENTIALS.username);
      await page.fill('form[name="login"] input[name="password"]', CREDENTIALS.password);
      await page.click('form[name="login"] input[type="submit"]');
      // The login page can share the `/` URL with the app, so a URL predicate can resolve before
      // the POST. The login box disappearing is the reliable signal.
      await page
        .locator("#loginbox")
        .waitFor({ state: "detached", timeout: 60_000 })
        .catch(() => undefined);
    }

    // The React shell mints its API token (`_token`) after login; the storage state must include
    // it or the next page load can land back on the login screen.
    let token = false;
    for (let attempt = 0; attempt < 120; attempt += 1) {
      const cookies = await context.cookies();
      if (cookies.some((cookie) => cookie.name === "_token")) {
        token = true;
        break;
      }
      await page.waitForTimeout(500);
    }
    if (!token) {
      throw new Error(`login on ${baseURL} did not mint the _token cookie (ended on ${page.url()})`);
    }

    // The React app boots after the redirect; let its first API calls settle before saving cookies.
    await page.waitForLoadState("networkidle", { timeout: 60_000 });
    const state = await context.storageState();
    cache.set(baseURL, state);
    return state;
  } finally {
    await context.close();
  }
}
