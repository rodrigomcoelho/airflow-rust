import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { loadManifest, routeVariants, validateManifest, validateSmokeRoutes } from "../support/manifest.ts";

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

test("manifest allows the same path in disjoint variants", () => {
  const manifest = validateManifest({
    ...base,
    routes: [
      { id: "RT-26-de", path: "/pools", ready: "main", themes: ["light"], locales: ["de"] },
      { id: "RT-26-ar", path: "/pools", ready: "main", themes: ["light"], locales: ["ar"] },
    ],
  });
  assert.equal(manifest.routes.length, 2);
});

test("manifest rejects overlapping variants and duplicate locales", () => {
  assert.throws(
    () =>
      validateManifest({
        ...base,
        routes: [
          { id: "RT-26-de", path: "/pools", ready: "main", themes: ["light"], locales: ["de"] },
          { id: "RT-26-de-ar", path: "/pools", ready: "main", themes: ["light", "dark"], locales: ["de", "ar"] },
        ],
      }),
    /duplicated/,
  );
  assert.throws(
    () =>
      validateManifest({
        ...base,
        routes: [{ ...base.routes[0], locales: ["de", "de"] }],
      }),
    /duplicates/,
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

test("unit route files are merged in filename order", () => {
  const dir = mkdtempSync(join(tmpdir(), "ui-parity-routes-"));
  const manifestFile = join(dir, "routes.json");
  const unitDir = join(dir, "routes");
  writeFileSync(manifestFile, JSON.stringify({ version: 1, now: base.now, routes: [] }));
  // The directory has to exist; only JSON files are read, in sorted order.
  mkdirSync(unitDir);
  writeFileSync(join(unitDir, "rt-02-b.json"), JSON.stringify([{ id: "RT-02", path: "/b", ready: "main" }]));
  writeFileSync(join(unitDir, "rt-01-a.json"), JSON.stringify([{ id: "RT-01", path: "/a", ready: "main" }]));
  const manifest = loadManifest(manifestFile, unitDir);
  assert.deepEqual(
    manifest.routes.map((route) => route.id),
    ["RT-01", "RT-02"],
  );
  assert.throws(
    () => {
      writeFileSync(join(unitDir, "bad.json"), JSON.stringify({ id: "RT-03" }));
      loadManifest(manifestFile, unitDir);
    },
    /must be a JSON array/,
  );
});
