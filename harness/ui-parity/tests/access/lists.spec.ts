// The native lists that cross Dags, for a user who reads `ui_parity_healthy` only.
import { expect, test, type APIRequestContext } from "@playwright/test";

import { BARE, callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

const mine = "ui_parity_healthy";
const hidden = "ui_parity_failed";
const run = "scheduled__2026-01-15T05:00:00+00:00";

// The seed has deadlines, runs and XComs of both Dags; jobs and a readable HITL detail are added.
// The hidden Dag gets a folder and a timetable of its own; `restricted-down.sql` removes it.
const up = `
update dag set relative_fileloc = 'ui_parity_hidden/dag.py', timetable_type = 'ui_parity_hidden_timetable'
where dag_id = 'ui_parity_hidden';
insert into hitl_detail (ti_id, options, subject, defaults, multiple, params, assignees, created_at, params_input)
values ('20000000-0000-4000-8000-000000000001', '["Approve"]', 'Readable', null, false, '{}', '[]',
        '2026-01-15 06:00:20+00', '{}');
insert into job (id, dag_id, state, job_type, start_date, hostname) values
    (990001, '${mine}', 'success', 'ui_parity', '2026-01-15 06:00:00+00', 'readable'),
    (990002, '${hidden}', 'success', 'ui_parity', '2026-01-15 06:00:00+00', 'other'),
    (990003, null, 'success', 'ui_parity', '2026-01-15 06:00:00+00', 'no-dag');
`;
const down = `
delete from job where id between 990001 and 990003;
delete from hitl_detail where ti_id = '20000000-0000-4000-8000-000000000001';
`;

const ui = (path: string, query = "") =>
  `${RUST_UI_URL}/ui/api/${path}${query && `?query=${encodeURIComponent(query)}`}`;

async function read(request: APIRequestContext, user: string, url: string) {
  const response = await callAs(request, user, url);
  const text = await response.text();
  expect(response.status(), `${user} ${url}: ${text}`).toBe(200);
  return { text, body: JSON.parse(text) };
}

test.describe("lists with one readable Dag", () => {
  withRestrictedUsers(
    ["DAG Runs", "Task Instances", "HITL Detail", "XComs", "Jobs"].map((resource) => [
      "can_read",
      resource,
    ]),
    { up, down },
  );

  const dagIds = (body: any) => body.dags.map((dag: any) => dag.dag_id).sort();
  const hitlIds = (body: any) => body.hitl_details.map((row: any) => row.task_instance.dag_id).sort();
  const lists: [string, string, string | null, (body: any) => unknown][] = [
    ["Dags", ui("dags", "limit=50"), "/ui/dags?limit=50", dagIds],
    ["Dag switcher", ui("detail/dags", "limit=50"), "/ui/dags?limit=50", dagIds],
    ["folders", ui("dags/folders"), "/ui/dags/folders", (body) => body],
    ["timetable types", ui("dags/timetable_types"), "/ui/dags/timetable_types", (body) => body],
    [
      "run state counts",
      ui("dags/run_state_counts", `dag_ids=${mine}&dag_ids=${hidden}`),
      `/ui/dags/run_state_counts?dag_ids=${mine}&dag_ids=${hidden}`,
      dagIds,
    ],
    ["required actions", ui("required_actions"), "/api/v2/dags/~/dagRuns/~/hitlDetails", hitlIds],
    [
      "deadlines",
      ui("deadlines"),
      "/ui/dags/~/dagRuns/~/deadlines",
      (body) => body.deadlines.map((row: any) => row.dag_id),
    ],
    [
      "XComs",
      ui("xcoms"),
      "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries",
      (body) => body.xcom_entries.map((row: any) => row.dag_id),
    ],
  ];
  for (const [name, url, rest, rows] of lists) {
    test(`${name}: only the readable Dag, like the reference`, async ({ request }) => {
      const native = await read(request, ONE_DAG, url);
      const reference = await read(request, ONE_DAG, `${REACT_UI_URL}${rest}`);
      expect(native.text).not.toMatch(HIDDEN);
      expect(rows(native.body)).toEqual(rows(reference.body));
      expect(native.body.total_entries).toBe(reference.body.total_entries);
      // The global read still sees more than the one Dag.
      const admin = await read(request, CREDENTIALS.username, url);
      expect(admin.text.length).toBeGreaterThan(native.text.length);
    });
  }

  test("recent task counts ignore the run of a hidden Dag", async ({ request }) => {
    const url = ui("dags/recent_task_state_counts", "dag_run_ids=910001&dag_run_ids=910002");
    const { text } = await read(request, ONE_DAG, url);
    expect(text).toContain(mine);
    expect(text).not.toMatch(HIDDEN);
    expect((await read(request, CREDENTIALS.username, url)).text).toContain(hidden);
  });

  // 3.4.0 lists every job to a `Jobs` reader; the native list hides the Dags the user cannot read.
  test("jobs of hidden Dags leave the rows and the total", async ({ request }) => {
    const url = ui("admin/jobs", "job_type=ui_parity");
    const { text, body } = await read(request, ONE_DAG, url);
    expect(text).not.toMatch(HIDDEN);
    expect(body.jobs.map((job: any) => job.id)).toEqual([990001, 990003]);
    expect(body.total_entries).toBe(2);
    expect((await read(request, CREDENTIALS.username, url)).body.total_entries).toBe(3);
  });

  test("the deadlines of a hidden Dag do not confirm its run", async ({ request }) => {
    const ask = async (query: string) => (await callAs(request, ONE_DAG, ui("deadlines", query))).status();
    const id = encodeURIComponent(run);
    expect(await ask(`dag_id=${hidden}&dag_run_id=${id}`)).toBe(403);
    expect(await ask(`dag_id=no_such_dag&dag_run_id=${id}`)).toBe(403);
    // The check reads the first `dag_id`, the query the last one.
    expect(await ask(`dag_id=${mine}&dag_id=${hidden}&dag_run_id=${id}`)).toBe(404);
    expect(await ask(`dag_id=${mine}&dag_id=no_such_dag&dag_run_id=${id}`)).toBe(404);
  });

  test("the global Dag read does not stand in for a sub-resource", async ({ request }) => {
    for (const path of [
      "dags",
      "detail/dags",
      "dags/run_state_counts",
      "dags/recent_task_state_counts",
      "required_actions",
      "dashboard/hitl_pending",
      "deadlines",
      "xcoms",
      "admin/jobs",
    ]) {
      expect((await callAs(request, BARE, ui(path))).status(), path).toBe(403);
    }
    expect((await callAs(request, BARE, ui("dags/folders"))).status()).toBe(200);
  });
});
