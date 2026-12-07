import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { expect, test } from "@playwright/test";

import { capture } from "./support/capture.ts";
import { ARTIFACTS_DIR, FIXTURE_NOW } from "./support/env.ts";
import { loadManifest, routeVariants } from "./support/manifest.ts";
import { comparePngs, formatPixelResult } from "./support/pixels.ts";
import { compareStyles, formatStyleMismatches } from "./support/styles.ts";
import { compareText, formatTextDiff } from "./support/text.ts";

const manifest = loadManifest();

test.describe("route parity", () => {
  test("the route manifest is valid and uses the fixture clock", () => {
    // Loading already validates every entry; this test exists so a run with no owned routes is a
    // green run instead of Playwright's "no tests found" error. The clock check keeps
    // `routes.json` and `fixtures/seed.sql` (2026-01-15T12:00:00Z) from drifting apart.
    expect(Date.parse(manifest.now)).toBe(Date.parse(FIXTURE_NOW));
  });

  for (const route of manifest.routes) {
    for (const variant of routeVariants(route)) {
      test(`${route.id} ${route.path} ${variant.theme} ${variant.locale}`, async ({ browser }) => {
        test.setTimeout(180_000);

        const react = await capture(browser, "react", route, variant);
        const rust = await capture(browser, "rust", route, variant);

        expect(react.pageErrors, `React page errors on ${route.path}`).toEqual([]);
        expect(rust.pageErrors, `Rust page errors on ${route.path}`).toEqual([]);
        expect(react.httpProblems, `React HTTP errors on ${route.path}`).toEqual([]);
        expect(rust.httpProblems, `Rust HTTP errors on ${route.path}`).toEqual([]);

        const reactLocation = new URL(react.finalUrl);
        const rustLocation = new URL(rust.finalUrl);
        expect(rustLocation.pathname + rustLocation.search).toBe(reactLocation.pathname + reactLocation.search);
        expect(rust.title).toBe(react.title);

        if (!route.skipText) {
          const textDiff = compareText(react.text, rust.text);
          expect(textDiff, textDiff ? formatTextDiff(textDiff) : "").toBeNull();
        }

        const styleMismatches = compareStyles(react.styles, rust.styles);
        expect(
          styleMismatches,
          styleMismatches.length > 0 ? formatStyleMismatches(styleMismatches) : "",
        ).toEqual([]);

        const pixels = comparePngs(react.screenshot, rust.screenshot, {
          maxDiffPixelRatio: route.maxDiffPixelRatio,
        });
        if (pixels.mismatch && pixels.diffPng) {
          const dir = join(ARTIFACTS_DIR, "diffs");
          mkdirSync(dir, { recursive: true });
          const stem = `${route.id}-${variant.theme}-${variant.locale.replaceAll("-", "_")}`;
          writeFileSync(join(dir, `${stem}.png`), pixels.diffPng);
        }
        expect(pixels.mismatch, formatPixelResult(pixels, route.maxDiffPixelRatio)).toBe(false);
      });
    }
  }
});
