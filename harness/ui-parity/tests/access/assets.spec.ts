// Assets and asset events for a user who reads `ui_parity_healthy` only.
import { expect, test } from "@playwright/test";

import { callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

// Asset 920001 gets a hidden producer, consumer and scheduled Dag; event 970001 of the readable Dag
// also created a hidden run; event 990001 comes from a hidden Dag and 990002 from no Dag. Asset
// 990001 only has a hidden producer.
const up = `
insert into asset (id, name, uri, "group", extra, created_at, updated_at) values
    (990001, 'ui_parity_probe', 's3://ui-parity/probe', 'asset', '{}', now(), now());
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', 'extract', now(), now()),
    (990001, 'ui_parity_failed', 'extract', now(), now());
insert into task_inlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', 'extract', now(), now());
insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', now(), now());
insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                         source_map_index, "timestamp") values
    (990001, 920001, '{}', 'extract', 'ui_parity_failed', 'scheduled__2026-01-15T05:00:00+00:00', -1,
     '2026-01-15 05:01:00+00'),
    (990002, 920001, '{}', null, null, null, -1, '2026-01-15 05:02:00+00');
insert into dagrun_asset_event (dag_run_id, event_id) values
    (910001, 990001), (910002, 970001);
insert into asset_state_store (asset_id, key, value, updated_at, last_updated_by_kind,
                               last_updated_by_dag_id, last_updated_by_run_id) values
    (920001, 'a_hidden', '1', now(), 'task', 'ui_parity_failed', 'r'),
    (920001, 'b_readable', '2', now(), 'task', 'ui_parity_healthy', 'r');
`;
const down = `
delete from asset_state_store where asset_id = 920001 and key in ('a_hidden', 'b_readable');
delete from dagrun_asset_event where event_id in (990001, 990002)
    or (dag_run_id = 910002 and event_id = 970001);
delete from asset_event where id in (990001, 990002);
delete from dag_schedule_asset_reference where dag_id = 'ui_parity_failed';
delete from task_inlet_asset_reference where dag_id = 'ui_parity_failed';
delete from task_outlet_asset_reference where dag_id = 'ui_parity_failed';
delete from asset_active where name = 'ui_parity_probe';
delete from asset where id = 990001;
`;

const ui = (path: string, query = "") =>
  `${RUST_UI_URL}/ui/api/${path}${query && `?query=${encodeURIComponent(query)}`}`;
const run = encodeURIComponent("scheduled__2026-01-15T06:00:00+00:00");
const healthy = "ui_parity_healthy";

test.describe("asset reads with one readable Dag", () => {
  withRestrictedUsers(
    [
      ["can_read", "Assets"],
      ["can_create", "Assets"],
      ["can_read", "Asset Aliases"],
      ["can_read", "DAG Runs"],
    ],
    { up, down },
  );

  const events = [
    { name: "dashboard", path: "dashboard/asset_events", query: "limit=50", rest: "assets/events" },
    { name: "asset", path: "assets/asset-events", query: "asset_id=920001", rest: "assets/events" },
    {
      name: "task instance",
      path: `task_instance/${healthy}/${run}/load/asset_events`,
      query: "limit=50",
      rest: "assets/events",
    },
    {
      name: "Dag",
      path: `detail/dag/${healthy}/asset_events`,
      query: `limit=50&source_dag_id=${healthy}`,
      rest: "assets/events",
    },
    {
      name: "upstream",
      path: `dag_run/${healthy}/${run}/upstream_asset_events`,
      query: "",
      rest: `dags/${healthy}/dagRuns/${run}/upstreamAssetEvents`,
    },
  ];
  for (const read of events) {
    test(`${read.name} events: rows, total and created runs match the reference`, async ({ request }) => {
      const native = await callAs(request, ONE_DAG, ui(read.path, read.query));
      const url = `${REACT_UI_URL}/api/v2/${read.rest}?${read.query}`;
      const reference = await callAs(request, ONE_DAG, url);
      expect([native.status(), reference.status()]).toEqual([200, 200]);
      const text = await native.text();
      expect(text).not.toMatch(HIDDEN);

      const summary = (body: { asset_events: any[]; total_entries: number }) => ({
        total: body.total_entries,
        events: body.asset_events.map((event) => ({
          id: event.id,
          runs: event.created_dagruns.map((created: any) => [created.dag_id, created.triggering]),
        })),
      });
      const body = summary(JSON.parse(text));
      expect(body.events.length).toBeGreaterThan(0);
      expect(body).toEqual(summary(await reference.json()));
    });
  }

  test("events of a hidden source Dag cannot be asked for", async ({ request }) => {
    const url = ui("dashboard/asset_events", "source_dag_id=ui_parity_failed");
    const response = await callAs(request, ONE_DAG, url);
    expect(await response.json()).toMatchObject({ asset_events: [], total_entries: 0 });
  });

  test("the list and the detail drop references to hidden Dags", async ({ request }) => {
    const references = (asset: any) =>
      [asset.scheduled_dags, asset.producing_tasks, asset.consuming_tasks].map((rows) =>
        rows.map((row: any) => row.dag_id),
      );
    for (const [path, rest] of [
      [`${RUST_UI_URL}/ui/api/assets/detail?asset_id=920001`, "assets/920001"],
      [ui("assets", "limit=50"), "assets?limit=50"],
    ] as const) {
      const native = await callAs(request, ONE_DAG, path);
      const reference = await callAs(request, ONE_DAG, `${REACT_UI_URL}/api/v2/${rest}`);
      const text = await native.text();
      expect(native.status(), text).toBe(200);
      expect(text).not.toMatch(HIDDEN);
      const find = (body: any) =>
        references(body.assets ? body.assets.find((asset: any) => asset.id === 920001) : body);
      expect(find(JSON.parse(text))).toEqual(find(await reference.json()));
    }

    const admin = await callAs(
      request,
      CREDENTIALS.username,
      `${RUST_UI_URL}/ui/api/assets/detail?asset_id=920001`,
    );
    expect(references(await admin.json()).flat()).toContain("ui_parity_failed");
  });

  test("the dag_ids filter does not confirm a hidden Dag", async ({ request }) => {
    const total = async (query: string) =>
      (await (await callAs(request, ONE_DAG, ui("assets", query))).json()).total_entries;
    expect(await total("dag_ids=ui_parity_failed")).toBe(0);
    expect(await total("dag_ids=no_such_dag")).toBe(0);
    expect(await total(`dag_ids=${healthy}`)).toBeGreaterThan(0);
  });

  test("the state store keeps the entry and drops a hidden writer", async ({ request }) => {
    const response = await callAs(request, ONE_DAG, ui("assets/state-store", "asset_id=920001"));
    const text = await response.text();
    expect(text).not.toMatch(HIDDEN);
    const writers = JSON.parse(text).asset_state_store.map((entry: any) => [
      entry.key,
      entry.last_updated_by?.dag_id ?? null,
    ]);
    expect(writers).toEqual([
      ["a_hidden", null],
      ["b_readable", healthy],
    ]);
  });

  test("materializing through a hidden Dag is a plain 403", async ({ request }) => {
    for (const asset of [990001, 920001]) {
      const response = await callAs(
        request,
        ONE_DAG,
        `${RUST_UI_URL}/ui/api/assets/materialize?asset_id=${asset}`,
        { method: "POST" },
      );
      expect(response.status()).toBe(403);
      expect(await response.text()).not.toMatch(HIDDEN);
    }
  });
});
