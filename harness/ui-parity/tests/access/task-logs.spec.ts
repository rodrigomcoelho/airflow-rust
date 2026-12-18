// The log of a try whose file is missing, empty or split, against the 3.4.1 answer.
import { expect, test, type APIRequestContext } from "@playwright/test";

import { callAs, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

const run = "scheduled__2026-01-15T06:00:00+00:00";
const states = [
  null, "scheduled", "queued", "running", "restarting", "success", "failed", "skipped",
  "upstream_failed", "removed", "up_for_retry", "up_for_reschedule", "deferred", "awaiting_input",
];
// `[task_id, state, hostname]`: copies of the `extract` instance, with a log only where named so.
const rows: [string, string | null, string | null][] = [
  ...states.map((state): [string, string | null, null] => [`missing_log_${state}`, state, null]),
  ["missing_log_worker", "success", "worker-ui-parity"],
  ["empty_log", "success", null],
  ["split_log", "success", null],
];
const up = rows
  .map(([task_id, state, hostname], index) => {
    const id = `20000000-0000-4000-8000-0000009900${String(index).padStart(2, "0")}`;
    const changes = JSON.stringify({
      id, task_id, task_display_name: task_id, state, hostname, executor: null,
    });
    return `insert into task_instance
select (jsonb_populate_record(ti, '${changes}')).* from task_instance ti
where ti.id = '20000000-0000-4000-8000-000000000001';`;
  })
  .join("\n");
const down = `delete from task_instance where id::text like '20000000-0000-4000-8000-0000009900%';`;

async function logs(request: APIRequestContext, taskId: string) {
  const id = encodeURIComponent(run);
  const native = await callAs(
    request,
    CREDENTIALS.username,
    `${RUST_UI_URL}/ui/api/task_instance/ui_parity_healthy/${id}/${taskId}/logs/1?map_index=-1&region=`,
  );
  const reference = await callAs(
    request,
    CREDENTIALS.username,
    `${REACT_UI_URL}/api/v2/dags/ui_parity_healthy/dagRuns/${id}/taskInstances/${taskId}/logs/1`,
  );
  expect([native.status(), reference.status()], await native.text()).toEqual([200, 200]);
  // The server function returns the log body as a JSON string.
  return [JSON.parse(await native.json()).content, (await reference.json()).content];
}

test.describe("task logs without a single local file", () => {
  withRestrictedUsers([], { up, down });

  for (const [taskId] of rows.filter(([, , hostname]) => hostname === null)) {
    test(`${taskId}: same content as the reference`, async ({ request }) => {
      const [native, reference] = await logs(request, taskId);
      expect(native).toEqual(reference);
    });
  }

  // 3.4.1 calls the worker and prints its connection error; the native page says it does not call.
  test("an unreachable worker: the reason is in the source group", async ({ request }) => {
    for (const content of await logs(request, "missing_log_worker")) {
      expect(content).toEqual([
        { event: "::group::Log message source details" },
        { event: expect.stringMatching(/^Could not read served logs: /) },
        { event: "::endgroup::" },
      ]);
    }
  });
});
