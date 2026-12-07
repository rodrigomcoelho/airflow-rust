// Helpers for the adapted upstream specs: run the same assertions against both deployments.
import { test, type Browser, type Page } from "@playwright/test";

import { loginState } from "./auth.ts";
import { UI_TARGETS, type UiTarget, uiUrl } from "./env.ts";
import { type Manifest, routeOwned, type RouteSpec } from "./manifest.ts";

/** Resolve the manifest entry for a unit, or undefined while the route is still React-owned. */
export function owned(manifest: Manifest, id: string, pathPrefix: string): RouteSpec | undefined {
  const route = routeOwned(manifest, id);
  if (route !== undefined && !route.path.startsWith(pathPrefix)) {
    throw new Error(`${id} is ${route.path} in the route manifest, expected a path under ${pathPrefix}`);
  }
  return route;
}

export async function withTargetPage(
  browser: Browser,
  target: UiTarget,
  body: (page: Page) => Promise<void>,
): Promise<void> {
  const baseURL = uiUrl(target);
  const storageState = await loginState(browser, baseURL);
  const context = await browser.newContext({
    baseURL,
    storageState,
    viewport: { width: 1440, height: 900 },
    deviceScaleFactor: 1,
    locale: "en-US",
    timezoneId: "UTC",
    colorScheme: "light",
    reducedMotion: "reduce",
  });
  try {
    const page = await context.newPage();
    await body(page);
  } finally {
    await context.close();
  }
}

/** Run one adapted assertion suite against both deployments, labelled in the report. */
export async function forEachTarget(
  browser: Browser,
  body: (page: Page, target: UiTarget) => Promise<void>,
): Promise<void> {
  for (const target of UI_TARGETS) {
    await test.step(target, async () => {
      await withTargetPage(browser, target, (page) => body(page, target));
    });
  }
}
