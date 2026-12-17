// Shared constants and paths for the parity harness. Nothing here reads the fixtures: both UIs are
// expected to be running against the seed loaded by `scripts/seed.sh`.
import { join } from "node:path";
import { fileURLToPath } from "node:url";

export const HARNESS_DIR = fileURLToPath(new URL("../..", import.meta.url));
export const ARTIFACTS_DIR = join(HARNESS_DIR, "artifacts");
export const MANIFEST_FILE = process.env.UI_PARITY_ROUTES ?? join(HARNESS_DIR, "routes.json");
export const ROUTES_DIR = join(HARNESS_DIR, "routes");
export const SMOKE_ROUTES_FILE = join(HARNESS_DIR, "fixtures", "smoke-routes.json");

function url(name: string, fallback: string): string {
  return (process.env[name] ?? fallback).replace(/\/+$/, "");
}

export const REACT_UI_URL = url("UI_PARITY_REACT_URL", "http://localhost:8080");
export const RUST_UI_URL = url("UI_PARITY_RUST_URL", "http://localhost:8081");

export const CREDENTIALS = {
  username: process.env.UI_PARITY_USERNAME ?? "airflow",
  password: process.env.UI_PARITY_PASSWORD ?? "airflow",
};

/** `run.sh teams`: SimpleAuthManager and two teams instead of FAB. */
export const TEAMS = process.env.UI_PARITY_TEAMS === "1";

export const FIXTURE_NOW = process.env.UI_PARITY_NOW ?? "2026-01-15T12:00:00.000Z";

export const UI_TARGETS = ["react", "rust"] as const;
export type UiTarget = (typeof UI_TARGETS)[number];

export function uiUrl(target: UiTarget): string {
  return target === "react" ? REACT_UI_URL : RUST_UI_URL;
}
