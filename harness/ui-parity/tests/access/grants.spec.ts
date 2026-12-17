// Per-Dag grants: what `/ui/api` answers to users who cannot read every Dag.
//
// The expected rows come from the reference: the same user asks the React deployment's REST API,
// which proxies a restricted caller to Python. The captured pages are not involved.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";

import { expect, test, type APIRequestContext } from "@playwright/test";

import { CREDENTIALS, HARNESS_DIR, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

const HIDDEN = /ui_parity_(failed|states|mapped|hidden|no_dag)/;
const REDACTED = "REDACTED - you do not have read permission on all Dags in the file";

function sql(file: string): void {
  execFileSync("bash", ["-c", '. "$0/scripts/lib.sh"; ui_parity_psql -f -', HARNESS_DIR], {
    input: readFileSync(join(HARNESS_DIR, "fixtures", file)),
    stdio: ["pipe", "ignore", "inherit"],
  });
}

async function get(request: APIRequestContext, username: string, url: string) {
  const login = await request.post(`${new URL(url).origin}/auth/token`, {
    data: { username, password: CREDENTIALS.password },
  });
  expect(login.status(), `login of ${username}`).toBe(201);
  const { access_token: token } = await login.json();
  return request.get(url, {
    headers: { Authorization: `Bearer ${token}`, Accept: "application/json" },
  });
}

test.describe("per-Dag grants", () => {
  test.beforeAll(() => {
    sql("restricted-down.sql");
    sql("restricted-up.sql");
  });
  test.afterAll(() => sql("restricted-down.sql"));

  const lists = [
    { name: "audit log", native: "events", rest: "eventLogs", rows: "event_logs", id: "event_log_id" },
    {
      name: "import errors",
      native: "dashboard/import_errors",
      rest: "importErrors",
      rows: "import_errors",
      id: "import_error_id",
    },
  ];
  for (const list of lists) {
    test(`${list.name}: only the readable Dag's rows, like the reference`, async ({ request }) => {
      const query = "limit=100&order_by=id";
      const native = await get(
        request,
        "ui_parity_one_dag",
        `${RUST_UI_URL}/ui/api/${list.native}?query=${encodeURIComponent(query)}`,
      );
      const reference = await get(
        request,
        "ui_parity_one_dag",
        `${REACT_UI_URL}/api/v2/${list.rest}?${query}`,
      );
      expect([native.status(), reference.status()]).toEqual([200, 200]);

      const text = await native.text();
      expect(text).not.toMatch(HIDDEN);
      const body = JSON.parse(text);
      const expected = await reference.json();
      const ids = (rows: Record<string, unknown>[]) => rows.map((row) => row[list.id]);
      expect(ids(body[list.rows]).length).toBeGreaterThan(0);
      expect(ids(body[list.rows])).toEqual(ids(expected[list.rows]));
      expect(body.total_entries).toBe(expected.total_entries);
      if (list.name === "import errors") {
        expect(body.import_errors[0].stack_trace).toBe(REDACTED);
        expect(expected.import_errors[0].stack_trace).toBe(REDACTED);
      }
    });
  }

  test("audit log: naming an unreadable Dag is forbidden", async ({ request }) => {
    for (const dag of ["ui_parity_failed", "no_such_dag"]) {
      const query = encodeURIComponent(`dag_id=${dag}`);
      const response = await get(
        request,
        "ui_parity_one_dag",
        `${RUST_UI_URL}/ui/api/events?query=${query}`,
      );
      expect(response.status(), dag).toBe(403);
    }
  });

  test("Dag source: redacted while the file defines an unreadable Dag", async ({ request }) => {
    const source = (username: string, dag: string) =>
      get(request, username, `${RUST_UI_URL}/ui/api/dag_code/${dag}/source`);

    const own = await source("ui_parity_one_dag", "ui_parity_healthy");
    expect(own.status()).toBe(200);
    expect((await own.json()).content).toBe(REDACTED);
    const admin = await source(CREDENTIALS.username, "ui_parity_healthy");
    expect((await admin.json()).content).toContain("ui_parity_healthy");
    for (const dag of ["ui_parity_failed", "no_such_dag"]) {
      expect((await source("ui_parity_one_dag", dag)).status(), dag).toBe(403);
    }
  });

  test("the global Dag read does not stand in for a sub-resource", async ({ request }) => {
    for (const path of ["events", "dashboard/import_errors", "dag_code/ui_parity_healthy/source"]) {
      const response = await get(request, "ui_parity_bare", `${RUST_UI_URL}/ui/api/${path}`);
      expect(response.status(), path).toBe(403);
    }
  });
});
