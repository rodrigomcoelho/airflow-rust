import assert from "node:assert/strict";
import { test } from "node:test";

import { routeVariants, validateManifest, validateSmokeRoutes } from "../support/manifest.ts";

const base = {
  version: 1,
  now: "2026-01-15T12:00:00.000Z",
  routes: [{ id: "RT-26", path: "/pools", ready: "main" }],
};

test("manifest defaults to both themes and en-US/ar", () => {
  const manifest = validateManifest(base);
  const route = manifest.routes[0];
  assert.ok(route);
  assert.deepEqual(route.themes, ["light", "dark"]);
  assert.deepEqual(route.locales, ["en-US", "ar"]);
  assert.equal(route.maxDiffPixelRatio, 0.001);
  assert.deepEqual(route.mask, []);
  assert.equal(routeVariants(route).length, 4);
});

test("manifest accepts explicit variants", () => {
  const manifest = validateManifest({
    ...base,
    routes: [{ ...base.routes[0], themes: ["dark"], locales: ["de-DE"], maxDiffPixelRatio: 0.002 }],
  });
  const route = manifest.routes[0];
  assert.ok(route);
  assert.deepEqual(routeVariants(route), [{ theme: "dark", locale: "de-DE" }]);
});

test("manifest rejects duplicate ids and paths", () => {
  assert.throws(
    () => validateManifest({ ...base, routes: [base.routes[0], { ...base.routes[0], path: "/other" }] }),
    /duplicated/,
  );
  assert.throws(
    () => validateManifest({ ...base, routes: [base.routes[0], { ...base.routes[0], id: "RT-27" }] }),
    /duplicated/,
  );
});

test("manifest rejects unknown themes and bad paths", () => {
  assert.throws(
    () => validateManifest({ ...base, routes: [{ ...base.routes[0], themes: ["sepia"] }] }),
    /unknown theme/,
  );
  assert.throws(
    () => validateManifest({ ...base, routes: [{ ...base.routes[0], path: "pools" }] }),
    /must start with/,
  );
});

test("manifest rejects an unparseable clock", () => {
  assert.throws(() => validateManifest({ ...base, now: "yesterday" }), /ISO-8601/);
});

test("smoke routes require expected text", () => {
  const routes = validateSmokeRoutes([
    { id: "smoke-dags", path: "/dags", ready: "main", expectText: ["ui_parity_healthy"] },
  ]);
  assert.deepEqual(routes[0]?.expectText, ["ui_parity_healthy"]);
  assert.throws(
    () => validateSmokeRoutes([{ id: "smoke-dags", path: "/dags", ready: "main", expectText: [] }]),
    /non-empty array/,
  );
});
