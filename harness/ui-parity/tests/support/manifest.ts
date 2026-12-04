// The parity route manifest. `routes.json` lists only routes whose Rust implementation is owned;
// the harness never compares a route that is still served by the React fallback.
import { readFileSync } from "node:fs";

import { MANIFEST_FILE, SMOKE_ROUTES_FILE } from "./env.ts";

export type Theme = "light" | "dark";

export interface RouteSpec {
  /** MAP unit id, e.g. `RT-26`; the upstream adapted specs use it to decide whether to run. */
  id: string;
  /** Path and optional query, starting with `/`. */
  path: string;
  /** CSS selector that proves the page rendered its data. */
  ready: string;
  themes?: Theme[];
  locales?: string[];
  /** Capture the whole scrollable page instead of the viewport. */
  fullPage?: boolean;
  /** Per-route pixel budget; the default is the 0.1% from the acceptance decision. */
  maxDiffPixelRatio?: number;
  /** Region selectors masked in both screenshots (charts, canvases, live clocks). */
  mask?: string[];
  /** Skip the body-text equality check when a route has a deliberately different copy. */
  skipText?: boolean;
}

export interface SmokeRoute extends RouteSpec {
  /** Text that must be visible on the React page; proves login, fixtures and rendering work. */
  expectText: string[];
}

export interface Manifest {
  version: 1;
  now: string;
  routes: RouteSpec[];
}

export interface RouteVariant {
  theme: Theme;
  locale: string;
}

const THEMES: Theme[] = ["light", "dark"];
const DEFAULT_THEMES: Theme[] = ["light", "dark"];
const DEFAULT_LOCALES = ["en-US", "ar"];
const ID = /^[A-Za-z][A-Za-z0-9_-]*$/;

function record(value: unknown, what: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`${what} must be an object`);
  }
  return value as Record<string, unknown>;
}

function string(value: unknown, what: string, pattern?: RegExp): string {
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`${what} must be a non-empty string`);
  }
  if (pattern && !pattern.test(value)) {
    throw new Error(`${what} has an invalid value: ${value}`);
  }
  return value;
}

function strings(value: unknown, what: string): string[] {
  if (!Array.isArray(value) || value.length === 0) {
    throw new Error(`${what} must be a non-empty array`);
  }
  return value.map((item, index) => string(item, `${what}[${index}]`));
}

function route(value: unknown, index: number): RouteSpec {
  const raw = record(value, `routes[${index}]`);
  const path = string(raw.path, `routes[${index}].path`);
  if (!path.startsWith("/")) {
    throw new Error(`routes[${index}].path must start with /`);
  }

  const themes = raw.themes === undefined ? DEFAULT_THEMES : (strings(raw.themes, `routes[${index}].themes`) as Theme[]);
  for (const theme of themes) {
    if (!THEMES.includes(theme)) {
      throw new Error(`routes[${index}].themes has an unknown theme: ${theme}`);
    }
  }
  if (new Set(themes).size !== themes.length) {
    throw new Error(`routes[${index}].themes has duplicates`);
  }

  const maxDiffPixelRatio = raw.maxDiffPixelRatio ?? 0.001;
  if (typeof maxDiffPixelRatio !== "number" || maxDiffPixelRatio < 0 || maxDiffPixelRatio > 1) {
    throw new Error(`routes[${index}].maxDiffPixelRatio must be between 0 and 1`);
  }

  return {
    id: string(raw.id, `routes[${index}].id`, ID),
    path,
    ready: string(raw.ready, `routes[${index}].ready`),
    themes,
    locales: raw.locales === undefined ? DEFAULT_LOCALES : strings(raw.locales, `routes[${index}].locales`),
    fullPage: raw.fullPage === true,
    maxDiffPixelRatio,
    mask: raw.mask === undefined ? [] : strings(raw.mask, `routes[${index}].mask`),
    skipText: raw.skipText === true,
  };
}

export function validateManifest(value: unknown): Manifest {
  const raw = record(value, "manifest");
  if (raw.version !== 1) {
    throw new Error("manifest.version must be 1");
  }
  const now = string(raw.now, "manifest.now");
  if (Number.isNaN(Date.parse(now))) {
    throw new Error("manifest.now must be an ISO-8601 timestamp");
  }
  if (!Array.isArray(raw.routes)) {
    throw new Error("manifest.routes must be an array");
  }

  const routes = raw.routes.map(route);
  const seenIds = new Set<string>();
  const seenPaths = new Set<string>();
  for (const entry of routes) {
    if (seenIds.has(entry.id)) {
      throw new Error(`manifest route id is duplicated: ${entry.id}`);
    }
    if (seenPaths.has(entry.path)) {
      throw new Error(`manifest route path is duplicated: ${entry.path}`);
    }
    seenIds.add(entry.id);
    seenPaths.add(entry.path);
  }
  return { version: 1, now, routes };
}

export function validateSmokeRoutes(value: unknown): SmokeRoute[] {
  if (!Array.isArray(value) || value.length === 0) {
    throw new Error("smoke routes must be a non-empty array");
  }
  return value.map((item, index) => {
    const base = route(item, index);
    const expectText = strings(record(item, `smoke[${index}]`).expectText, `smoke[${index}].expectText`);
    return { ...base, expectText };
  });
}

function readJson(path: string): unknown {
  return JSON.parse(readFileSync(path, "utf8"));
}

export function loadManifest(path = MANIFEST_FILE): Manifest {
  return validateManifest(readJson(path));
}

export function loadSmokeRoutes(path = SMOKE_ROUTES_FILE): SmokeRoute[] {
  return validateSmokeRoutes(readJson(path));
}

export function routeVariants(route: RouteSpec): RouteVariant[] {
  const themes = route.themes ?? DEFAULT_THEMES;
  const locales = route.locales ?? DEFAULT_LOCALES;
  return themes.flatMap((theme) => locales.map((locale) => ({ theme, locale })));
}

export function routeOwned(manifest: Manifest, id: string): RouteSpec | undefined {
  return manifest.routes.find((route) => route.id === id);
}
