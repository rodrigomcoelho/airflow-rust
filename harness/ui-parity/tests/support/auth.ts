// One login per target and user per worker; captures reuse the saved storage state.
import type { Browser, BrowserContextOptions } from "@playwright/test";

import { CREDENTIALS, TEAMS } from "./env.ts";

type StorageState = NonNullable<BrowserContextOptions["storageState"]>;

const cache = new Map<string, StorageState>();

export async function loginState(
  browser: Browser,
  baseURL: string,
  username = CREDENTIALS.username,
): Promise<StorageState> {
  const key = `${username} ${baseURL}`;
  const cached = cache.get(key);
  if (cached !== undefined) {
    return cached;
  }

  const context = await browser.newContext({ baseURL });
  try {
    if (TEAMS) {
      // The Simple login page posts here and stores the token in the cookie itself (`Login.tsx`).
      const response = await context.request.post("/auth/token", {
        data: { username, password: CREDENTIALS.password },
      });
      if (response.status() !== 201) {
        throw new Error(`login of ${username} on ${baseURL} answered ${response.status()}`);
      }
      const { access_token: value } = await response.json();
      await context.addCookies([{ name: "_token", value, url: baseURL }]);
      const state = await context.storageState();
      cache.set(key, state);
      return state;
    }

    const page = await context.newPage();
    await page.goto(`${baseURL}/`, { waitUntil: "domcontentloaded", timeout: 60_000 });

    // Unauthenticated `/` redirects to FAB's login page, but the redirect may not have completed
    // when `domcontentloaded` fires. Wait for the login box; a target with auth disabled simply
    // times out here and proceeds to the token check.
    const needsLogin = await page
      .locator("#loginbox")
      .waitFor({ state: "visible", timeout: 30_000 })
      .then(() => true)
      .catch(() => false);

    if (needsLogin) {
      await page.fill('form[name="login"] input[name="username"]', username);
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
    cache.set(key, state);
    return state;
  } finally {
    await context.close();
  }
}
