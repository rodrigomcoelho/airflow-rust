// The Dag mutations of the native UI, for a user with per-Dag edit and delete grants.
import { expect, test, type APIRequestContext } from "@playwright/test";

import { callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, RUST_UI_URL } from "../support/env.ts";

const mine = "ui_parity_healthy";
const hidden = "ui_parity_failed";
/** Granted, but no such Dag: a 404 shows that the access check passed. */
const gone = "ui_parity_gone";

const call = (request: APIRequestContext, method: string, path: string, data?: unknown) =>
  callAs(request, ONE_DAG, `${RUST_UI_URL}/ui/api/${path}`, { method, data });

/** The status, after checking that the answer names no hidden Dag the caller did not name. */
async function status(...args: Parameters<typeof call>): Promise<number> {
  const response = await call(...args);
  if (response.status() === 403) expect(await response.text()).not.toMatch(HIDDEN);
  return response.status();
}

test.describe("mutations with per-Dag grants", () => {
  withRestrictedUsers(
    [
      ["can_edit", `DAG:${mine}`],
      ["can_edit", "DAG:ui_parity_states"],
      ["can_edit", `DAG:${gone}`],
      ["can_delete", `DAG:${gone}`],
      ["can_create", "DAG Runs"],
      ["can_edit", "DAG Runs"],
      ["can_edit", "Task Instances"],
    ],
    { up: "", down: "delete from dag_priority_parsing_request;\n" },
  );

  test("pause needs the edit grant on the Dag", async ({ request }) => {
    // The fixture Dag is already active, so the allowed calls change nothing.
    expect(await status(request, "PATCH", `dags?dag_id=${mine}`, { body: { is_paused: false } })).toBe(200);
    expect(await status(request, "PATCH", `dags?dag_id=${hidden}`, { body: { is_paused: false } })).toBe(403);
    const state = { body: { scheduling_state: "active" } };
    expect(await status(request, "PATCH", `detail/dag/${mine}`, state)).toBe(200);
    expect(await status(request, "PATCH", `detail/dag/${hidden}`, state)).toBe(403);
    expect(await status(request, "PATCH", "detail/dag/~", state)).toBe(403);
  });

  test("a trigger needs the run create and Dag edit grants", async ({ request }) => {
    // Without `logical_date` the allowed calls stop at the 422, so no run is created.
    for (const [dag, expected] of [[mine, 422], [hidden, 403]] as const) {
      for (const body of [{}, { drain_dag: true }]) {
        expect(await status(request, "POST", `dags/dag_runs?dag_id=${dag}`, { body })).toBe(expected);
        expect(await status(request, "POST", `detail/dag/${dag}/runs`, { body })).toBe(expected);
      }
    }
  });

  test("favorites need the read grant on the Dag", async ({ request }) => {
    expect(await status(request, "POST", `dags/favorite?dag_id=${mine}`)).toBe(200);
    expect(await status(request, "POST", `dags/unfavorite?dag_id=${mine}`)).toBe(200);
    expect(await status(request, "POST", `dags/favorite?dag_id=${hidden}`)).toBe(403);
    expect(await status(request, "POST", `dags/unfavorite?dag_id=${hidden}`)).toBe(403);
  });

  test("a delete needs the delete grant on the Dag", async ({ request }) => {
    expect(await status(request, "DELETE", `dags?dag_id=${gone}`)).toBe(404);
    expect(await status(request, "DELETE", `dags?dag_id=${mine}`)).toBe(403);
    expect(await status(request, "DELETE", `dags?dag_id=${hidden}`)).toBe(403);
  });

  test("clearing task instances needs the edit grant, not the create one", async ({ request }) => {
    const clear = (dag: string) =>
      status(request, "POST", "task_instances/clear", {
        request: {
          dry_run: true,
          task_instances: [
            {
              dag_id: dag,
              dag_run_id: "scheduled__2026-01-15T06:00:00+00:00",
              task_id: "load",
              map_index: -1,
            },
          ],
        },
      });
    expect(await clear(mine)).toBe(200);
    expect(await clear(hidden)).toBe(403);
  });

  test("a reparse needs the edit grant on every Dag of the file", async ({ request }) => {
    const parse = async (dag: string) => {
      const details = await callAs(
        request,
        CREDENTIALS.username,
        `${RUST_UI_URL}/ui/api/detail/dag/${dag}`,
      );
      const token = encodeURIComponent((await details.json()).file_token);
      // `dag_id` is what the route trusted before; it must not open another Dag's file.
      return status(request, "POST", `dags/parse?dag_id=${mine}&file_token=${token}`);
    };
    expect(await parse("ui_parity_states")).toBe(200);
    expect(await parse(hidden)).toBe(403);
    // `ui_parity_hidden` lives in the same file as the editable Dag.
    expect(await parse(mine)).toBe(403);
  });
});
