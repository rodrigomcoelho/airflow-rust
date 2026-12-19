// The asset partitions read for a user who reads `ui_parity_healthy` only.
import { expect, test, type APIRequestContext } from "@playwright/test";

import { BARE, callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

// Asset 920002 already has the parity fixture's partitioned runs and events. This spec adds a
// hidden producer Dag with failed and materialized keys, a readable failed run on the healthy Dag,
// and an API event consumed by both a hidden and a readable run.
const up = `
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (920002, 'ui_parity_failed', 'extract', now(), now());
insert into dag_run (id, dag_id, run_id, run_type, state, queued_at, logical_date, start_date,
                     end_date, run_after, partition_key, log_template_id) values
    (991101, 'ui_parity_failed', 'access_hidden_run', 'scheduled', 'failed',
     '2026-01-15 09:00:00+00', '2026-01-15 09:00:00+00', '2026-01-15 09:00:03+00',
     '2026-01-15 09:05:00+00', '2026-01-15 09:00:00+00', 'hidden-run', 2),
    (991102, 'ui_parity_healthy', 'access_visible_run', 'scheduled', 'failed',
     '2026-01-15 09:10:00+00', '2026-01-15 09:10:00+00', '2026-01-15 09:10:03+00',
     '2026-01-15 09:15:00+00', '2026-01-15 09:10:00+00', 'visible-run', 2),
    (991103, 'ui_parity_failed', 'access_hidden_event_run', 'scheduled', 'success',
     '2026-01-15 08:00:00+00', '2026-01-15 08:00:00+00', '2026-01-15 08:00:03+00',
     '2026-01-15 08:05:00+00', '2026-01-15 08:00:00+00', 'hidden-event', 2),
    (991104, 'ui_parity_healthy', 'access_consumer_run', 'scheduled', 'success',
     '2026-01-15 09:20:00+00', '2026-01-15 09:20:00+00', '2026-01-15 09:20:03+00',
     '2026-01-15 09:25:00+00', '2026-01-15 09:20:00+00', null, 2);
insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                         source_task_instance_id, source_map_index, "timestamp", partition_key) values
    (991101, 920002, '{}', 'extract', 'ui_parity_failed', 'access_hidden_event_run', null, -1,
     '2026-01-15 08:10:00+00', 'hidden-event'),
    (991102, 920002, '{}', null, null, null, null, -1, '2026-01-15 09:30:00+00', 'api-event');
insert into dagrun_asset_event (dag_run_id, event_id) values
    (991101, 991102), (991104, 991102);
`;
const down = `
delete from dagrun_asset_event where event_id in (991101, 991102);
delete from asset_event where id in (991101, 991102);
delete from dag_run where id in (991101, 991102, 991103, 991104);
delete from task_outlet_asset_reference where asset_id = 920002 and dag_id = 'ui_parity_failed';
`;

const ui = (query = "") =>
  `${RUST_UI_URL}/ui/api/assets/partitions${query ? `?query=${encodeURIComponent(`asset_id=920002${query ? `&${query}` : ""}`)}` : "?query=asset_id%3D920002"}`;
const referenceUrl = (query = "") =>
  `${REACT_UI_URL}/ui/assets/920002/partitions${query ? `?${query}` : ""}`;

async function body(request: APIRequestContext, user: string, url: string) {
  const response = await callAs(request, user, url);
  const text = await response.text();
  expect(response.status(), `${user} ${url}: ${text}`).toBe(200);
  return { text, json: JSON.parse(text) };
}

test.describe("asset partitions with one readable Dag", () => {
  withRestrictedUsers([["can_read", "Assets"]], { up, down });

  const queries = [
    "",
    "status=failed",
    "status=materialized&status=failed",
    "partition_key_pattern=2026",
    "order_by=status&limit=2&offset=1",
    "order_by=-last_event_timestamp",
    "order_by=last_producer_run",
  ];

  for (const user of [CREDENTIALS.username, ONE_DAG]) {
    for (const query of queries) {
      test(`${user === ONE_DAG ? "one-Dag" : "admin"} ${query || "default"} matches the reference`, async ({
        request,
      }) => {
        const native = await body(request, user, ui(query));
        const reference = await body(request, user, referenceUrl(query));
        expect(native.json).toEqual(reference.json);
        if (user === ONE_DAG) {
          expect(native.text).not.toMatch(HIDDEN);
          expect(native.text).not.toContain("hidden-run");
          expect(native.text).not.toContain("hidden-event");
        }
      });
    }
  }

  test("rows, counts and consumer runs are narrowed to the readable Dag", async ({ request }) => {
    const oneDag = (await body(request, ONE_DAG, ui())).json;
    expect(oneDag.partitions.map((row: any) => [row.partition_key, row.status])).toEqual([
      ["visible-run", "failed"],
      ["api-event", "materialized"],
      ["2026-01-12", "materialized"],
    ]);
    expect(oneDag.total_entries).toBe(3);
    expect(oneDag.status_counts).toEqual({ materialized: 2, in_progress: 0, failed: 1 });
    const apiEvent = oneDag.partitions.find((row: any) => row.partition_key === "api-event");
    expect(apiEvent.consumer_runs.map((run: any) => [run.dag_id, run.run_id, run.triggering])).toEqual([
      ["ui_parity_healthy", "access_consumer_run", true],
    ]);

    const admin = (await body(request, CREDENTIALS.username, ui())).json;
    expect(admin.total_entries).toBe(8);
    expect(admin.status_counts).toEqual({ materialized: 4, in_progress: 1, failed: 3 });
    const adminApiEvent = admin.partitions.find((row: any) => row.partition_key === "api-event");
    expect(adminApiEvent.consumer_runs.map((run: any) => run.dag_id)).toEqual([
      "ui_parity_failed",
      "ui_parity_healthy",
    ]);
  });

  test("counts ignore the status filter and follow the pattern", async ({ request }) => {
    const filtered = (await body(request, ONE_DAG, ui("status=failed"))).json;
    expect(filtered.partitions.map((row: any) => row.partition_key)).toEqual(["visible-run"]);
    expect(filtered.total_entries).toBe(1);
    expect(filtered.status_counts).toEqual({ materialized: 2, in_progress: 0, failed: 1 });

    const patterned = (await body(request, ONE_DAG, ui("partition_key_pattern=2026"))).json;
    expect(patterned.partitions.map((row: any) => row.partition_key)).toEqual(["2026-01-12"]);
    expect(patterned.total_entries).toBe(1);
    expect(patterned.status_counts).toEqual({ materialized: 1, in_progress: 0, failed: 0 });
  });

  test("errors and precedence match the reference", async ({ request }) => {
    const pairs: [string, string][] = [
      [ui("order_by=-missing"), referenceUrl("order_by=-missing")],
      [ui("status=missing"), referenceUrl("status=missing")],
      [ui("limit=-1"), referenceUrl("limit=-1")],
      [
        `${RUST_UI_URL}/ui/api/assets/partitions?query=asset_id%3D999999`,
        `${REACT_UI_URL}/ui/assets/999999/partitions`,
      ],
      [
        ui("order_by=-missing").replace("920002", "999999"),
        referenceUrl("order_by=-missing").replace("920002", "999999"),
      ],
    ];
    for (const [nativeUrl, refUrl] of pairs) {
      const native = await callAs(request, ONE_DAG, nativeUrl);
      const reference = await callAs(request, ONE_DAG, refUrl);
      expect(native.status(), nativeUrl).toBe(reference.status());
      expect(native.status()).toBeGreaterThanOrEqual(400);
    }
    expect((await callAs(request, BARE, ui())).status()).toBe(403);
  });
});
