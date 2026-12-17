// Every native read about one Dag, for a user who reads `ui_parity_healthy` only.
import { expect, test } from "@playwright/test";

import { BARE, callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

const run = encodeURIComponent("scheduled__2026-01-15T06:00:00+00:00");
const region = "map_index=-1&region=";
const diff = "base_version_number=1&target_version_number=1";
const callback = "00000000-0000-4000-8000-00000000ffff";

/** `[native path, reference path]` for one Dag id. */
const reads = (dag: string): [string, string][] => {
  const ti = `/api/v2/dags/${dag}/dagRuns/${run}/taskInstances/load`;
  const native = `task_instance/${dag}/${run}/load`;
  return [
    [`detail/dag/${dag}/runs`, `/api/v2/dags/${dag}/dagRuns`],
    [`detail/dag/${dag}/run/${run}`, `/api/v2/dags/${dag}/dagRuns/${run}`],
    [`detail/dag/${dag}/task/load`, `/api/v2/dags/${dag}/tasks/load`],
    [`detail/dag/${dag}/tasks`, `/api/v2/dags/${dag}/tasks`],
    [`detail/dag/${dag}/task_instances?query=`, `/api/v2/dags/${dag}/dagRuns/~/taskInstances`],
    [`detail/dag/${dag}/run/${run}/task/load/instance?${region}`, ti],
    [`detail/dag/${dag}/run/${run}/task/load/mapped?query=`, `${ti}/listMapped`],
    [`detail/grid_summaries/${dag}?run_ids=${run}`, `/ui/grid/ti_summaries/${dag}?run_ids=${run}`],
    [`grid/ti_summaries/${dag}?run_ids=${run}`, `/ui/grid/ti_summaries/${dag}?run_ids=${run}`],
    [`grid/runs/${dag}?query=`, `/ui/grid/runs/${dag}`],
    [`grid/structure/${dag}?query=`, `/ui/grid/structure/${dag}`],
    [`graph/structure/${dag}?query=`, `/ui/structure/structure_data?dag_id=${dag}`],
    [`calendar/${dag}`, `/ui/calendar/${dag}`],
    [`calendar/${dag}/deadlines`, `/ui/calendar/${dag}/deadlines`],
    [`dag_run/${dag}/${run}`, `/api/v2/dags/${dag}/dagRuns/${run}`],
    [`dag_run/${dag}/${run}/stats`, `/ui/dags/${dag}/dagRuns/${run}/stats`],
    [
      `dag_run/${dag}/${run}/callbacks/${callback}/logs`,
      `/ui/dags/${dag}/dagRuns/${run}/callbacks/${callback}/logs`,
    ],
    [`${native}?${region}`, ti],
    [`${native}/tries?${region}`, `${ti}/tries`],
    [`${native}/try/1?${region}`, `${ti}/tries/1`],
    [`${native}/dependencies?${region}`, `${ti}/-1/dependencies`],
    [`${native}/links?try_number=1&${region}`, `${ti}/links`],
    [`${native}/logs/1?${region}`, `${ti}/logs/1`],
    [`${native}/state_store?query=`, `${ti}/state-store`],
    [`${native}/xcom_entries?query=`, `${ti}/xcomEntries`],
    [`${native}/xcom_entry?key=no_such_key&map_index=-1`, `${ti}/xcomEntries/no_such_key`],
    [`${native}/hitl?query=`, `/api/v2/dags/${dag}/dagRuns/${run}/hitlDetails?task_id=load`],
    [`${native}/hitl_try?map_index=-1&try_number=1&query=`, `${ti}/-1/hitlDetails/tries/1`],
    [`task_pages/task_instances/${dag}/${run}?query=`, `/api/v2/dags/${dag}/dagRuns/${run}/taskInstances`],
    [`task_pages/hitl/${dag}`, `/api/v2/dags/${dag}/dagRuns/~/hitlDetails`],
    [`dag_code/${dag}/versions?query=`, `/api/v2/dags/${dag}/dagVersions`],
    [`dag_code/${dag}/source`, `/api/v2/dagSources/${dag}`],
    [
      `dag_code/${dag}/versions/diff?query=${encodeURIComponent(diff)}`,
      `/api/v2/dags/${dag}/dagVersions/diff?${diff}`,
    ],
    [`required_actions/${dag}/${run}`, `/api/v2/dags/${dag}/dagRuns/${run}/hitlDetails`],
  ];
};
const name = ([path]: [string, string]) => path.split("?")[0].replace(run, "RUN");

test.describe("single Dag reads with one readable Dag", () => {
  withRestrictedUsers(
    ["DAG Runs", "DAG Versions", "Task Instances", "Task Logs", "XComs", "HITL Detail"].map((resource) => [
      "can_read",
      resource,
    ]),
  );

  const hidden = reads("ui_parity_failed");
  const all = reads("~");
  for (const [index, [path, rest]] of reads("ui_parity_healthy").entries()) {
    test(`${name([path, rest])}`, async ({ request }) => {
      const native = await callAs(request, ONE_DAG, `${RUST_UI_URL}/ui/api/${path}`);
      const reference = await callAs(request, ONE_DAG, `${REACT_UI_URL}${rest}`);
      const text = await native.text();
      if (path.includes("/logs/1")) {
        // The fixture has no log file on every stack; only the access decision counts here.
        expect([native.status(), reference.status()]).not.toContain(403);
      } else {
        expect(native.status(), text).toBe(reference.status());
        expect([200, 404]).toContain(native.status());
      }
      expect(text).not.toMatch(HIDDEN);

      // A hidden Dag, every Dag at once, and a reader without the sub-resource.
      for (const [user, url] of [
        [ONE_DAG, hidden[index][0]],
        [ONE_DAG, all[index][0]],
        [BARE, path],
      ]) {
        const refused = await callAs(request, user, `${RUST_UI_URL}/ui/api/${url}`);
        expect(refused.status(), `${user} ${url}`).toBe(403);
        expect(await refused.text()).not.toMatch(HIDDEN);
      }
    });
  }

  test("the Dag details need the Dag read only", async ({ request }) => {
    const ask = async (user: string, dag: string) =>
      (await callAs(request, user, `${RUST_UI_URL}/ui/api/detail/dag/${dag}`)).status();
    expect(await ask(ONE_DAG, "ui_parity_healthy")).toBe(200);
    expect(await ask(BARE, "ui_parity_failed")).toBe(200);
    // A hidden Dag and a missing one answer the same.
    expect(await ask(ONE_DAG, "ui_parity_failed")).toBe(403);
    expect(await ask(ONE_DAG, "no_such_dag")).toBe(403);
  });
});
