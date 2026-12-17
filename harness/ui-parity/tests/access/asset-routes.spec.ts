// `GET /api/v2/assets/{asset_id}` and its queued events for a user who reads `ui_parity_healthy` only.
import { expect, test, type APIRequestContext } from "@playwright/test";

import { callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

// Asset 920001 gets a hidden producer, consumer and scheduled Dag, and one queued event of a readable
// and one of a hidden Dag.
const up = `
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', 'extract', now(), now());
insert into task_inlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', 'extract', now(), now());
insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', now(), now()), (920001, 'ui_parity_healthy', now(), now());
insert into asset_dag_run_queue (asset_id, target_dag_id, asset_event_id, created_at) values
    (920001, 'ui_parity_failed', 970001, '2026-01-15 05:00:00+00'),
    (920001, 'ui_parity_healthy', 970001, '2026-01-15 06:00:00+00');
`;
const down = `
delete from asset_dag_run_queue where asset_id = 920001
    and target_dag_id in ('ui_parity_failed', 'ui_parity_healthy');
delete from dag_schedule_asset_reference where asset_id = 920001
    and dag_id in ('ui_parity_failed', 'ui_parity_healthy');
delete from task_inlet_asset_reference where dag_id = 'ui_parity_failed';
delete from task_outlet_asset_reference where dag_id = 'ui_parity_failed';
`;
const healthy = "ui_parity_healthy";

async function read(request: APIRequestContext, user: string, base: string, path: string) {
  const response = await callAs(request, user, `${base}/api/v2/assets/920001${path}`);
  const text = await response.text();
  expect(response.status(), text).toBe(200);
  return { text, body: JSON.parse(text) };
}

test.describe("asset routes with one readable Dag", () => {
  withRestrictedUsers([["can_read", "Assets"], ["can_read", "Asset Aliases"]], { up, down });

  // Both servers must answer the same: the routes are native in every UI mode.
  for (const [name, base] of [["react", REACT_UI_URL], ["rust", RUST_UI_URL]] as const) {
    test(`${name}: the detail drops references to hidden Dags`, async ({ request }) => {
      const { text, body } = await read(request, ONE_DAG, base, "");
      expect(text).not.toMatch(HIDDEN);
      for (const rows of [body.scheduled_dags, body.producing_tasks]) {
        expect(rows.map((row: any) => row.dag_id)).toEqual([healthy]);
      }
      expect(body.consuming_tasks).toEqual([]);

      const admin = await read(request, CREDENTIALS.username, base, "");
      for (const rows of ["scheduled_dags", "producing_tasks", "consuming_tasks"]) {
        expect(admin.body[rows].map((row: any) => row.dag_id)).toContain("ui_parity_failed");
      }
    });

    test(`${name}: queued events drop hidden Dags from rows and total`, async ({ request }) => {
      const { text, body } = await read(request, ONE_DAG, base, "/queuedEvents");
      expect(text).not.toMatch(HIDDEN);
      expect(body.queued_events.map((row: any) => row.dag_id)).toEqual([healthy]);
      expect(body.total_entries).toBe(1);

      const early = "/queuedEvents?before=2026-01-15T05:30:00Z";
      expect((await read(request, ONE_DAG, base, early)).body).toEqual({
        queued_events: [],
        total_entries: 0,
      });
      const admin = await read(request, CREDENTIALS.username, base, early);
      expect(admin.body.queued_events.map((row: any) => row.dag_id)).toEqual(["ui_parity_failed"]);
    });
  }
});
