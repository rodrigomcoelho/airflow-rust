// Proves the React baseline half of the harness works on this machine and on the CI arch: login,
// seed, theme, RTL and a real screenshot of every smoke route. The parity suite is a no-op while
// The route manifest can be empty, so this spec is the always-on check.
import { expect, test } from "@playwright/test";

import { capture } from "./support/capture.ts";
import { loadSmokeRoutes, routeVariants } from "./support/manifest.ts";

const routes = loadSmokeRoutes();

for (const route of routes) {
  for (const variant of routeVariants(route)) {
    test(`react baseline ${route.id} ${variant.theme} ${variant.locale}`, async ({ browser }) => {
      test.setTimeout(120_000);
      const captured = await capture(browser, "react", route, variant);

      expect(captured.pageErrors, `${route.path} raised an uncaught exception`).toEqual([]);
      expect(captured.httpProblems, `${route.path} returned HTTP errors`).toEqual([]);
      expect(captured.text.length).toBeGreaterThan(100);
      expect(captured.screenshot.byteLength).toBeGreaterThan(10_000);

      for (const expected of route.expectText) {
        expect(captured.text, `${route.path} did not render ${JSON.stringify(expected)}`).toContain(expected);
      }
    });
  }
}
