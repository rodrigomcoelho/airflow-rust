// The asset dependency graph for a user who reads `ui_parity_healthy` and `ui_parity_visible` only.
import { expect, test, type APIRequestContext } from "@playwright/test";

import { BARE, callAs, HIDDEN, ONE_DAG, withRestrictedUsers } from "../support/access.ts";
import { CREDENTIALS, REACT_UI_URL, RUST_UI_URL } from "../support/env.ts";

// `ui_parity_visible` is scheduled by asset 920001 and triggers one readable and one hidden Dag.
// `ui_parity_failed` (hidden) links asset 920001 to asset 990001, which no readable Dag touches.
const dependencies = JSON.stringify([
  {
    source: "asset",
    target: "ui_parity_visible",
    label: "ui_parity_raw_orders",
    dependency_type: "asset",
    dependency_id: JSON.stringify({ name: "ui_parity_raw_orders", uri: "s3://ui-parity/raw/orders" }),
  },
  ...["ui_parity_healthy", "ui_parity_failed"].map((target) => ({
    source: "ui_parity_visible",
    target,
    label: `trigger_${target === "ui_parity_healthy" ? "readable" : "other"}`,
    dependency_type: "trigger",
    dependency_id: "trigger",
  })),
]);
const version = "00000000-0000-4000-8000-0000000990a1";
const up = `
insert into asset (id, name, uri, "group", extra, created_at, updated_at) values
    (990001, 'ui_parity_probe', 's3://ui-parity/probe', 'asset', '{}', now(), now());
insert into dag select (jsonb_populate_record(d,
    '{"dag_id": "ui_parity_visible", "relative_fileloc": "ui_parity_visible.py"}')).*
from dag d where d.dag_id = 'ui_parity_healthy';
insert into dag_version select (jsonb_populate_record(v,
    '{"id": "${version}", "dag_id": "ui_parity_visible"}')).*
from dag_version v where v.dag_id = 'ui_parity_healthy';
insert into serialized_dag select (jsonb_populate_record(s, jsonb_build_object(
    'id', '${version}', 'dag_id', 'ui_parity_visible', 'dag_version_id', '${version}',
    'data', jsonb_set(s.data::jsonb, '{dag,dag_dependencies}', '${dependencies}')))).*
from serialized_dag s where s.dag_id = 'ui_parity_healthy';
insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at) values
    (920001, 'ui_parity_visible', now(), now());
insert into task_inlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (920001, 'ui_parity_failed', 'extract', now(), now());
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (990001, 'ui_parity_failed', 'extract', now(), now());
`;
const down = `
delete from dag_schedule_asset_reference where dag_id = 'ui_parity_visible';
delete from task_inlet_asset_reference where dag_id = 'ui_parity_failed';
delete from task_outlet_asset_reference where dag_id = 'ui_parity_failed';
delete from serialized_dag where dag_id = 'ui_parity_visible';
delete from dag_version where dag_id = 'ui_parity_visible';
delete from dag where dag_id = 'ui_parity_visible';
delete from asset_active where name = 'ui_parity_probe';
delete from asset where id = 990001;
`;

const native = (request: APIRequestContext, user: string, query: string) =>
  callAs(request, user, `${RUST_UI_URL}/ui/api/assets/dependencies?query=${encodeURIComponent(query)}`);

const graph = (body: any) => ({
  nodes: body.nodes
    .map((node: any) => [node.id, node.label, node.type, node.asset_condition_type].join())
    .sort(),
  edges: body.edges.map((edge: any) => [edge.source_id, edge.target_id].join()).sort(),
});

test.describe("dependency graph with two readable Dags", () => {
  withRestrictedUsers(
    [
      ["can_read", "DAG:ui_parity_visible"],
      ["can_read", "DAG Dependencies"],
      ["can_read", "Assets"],
    ],
    { up, down },
  );

  for (const query of [
    "dependency_type=scheduling",
    "dependency_type=scheduling&node_id=asset:920001",
    "dependency_type=data&node_id=asset:920001",
  ]) {
    test(`${query}: same graph as the reference`, async ({ request }) => {
      const response = await native(request, ONE_DAG, query);
      const reference = await callAs(request, ONE_DAG, `${REACT_UI_URL}/ui/dependencies?${query}`);
      expect([response.status(), reference.status()]).toEqual([200, 200]);
      const text = await response.text();
      expect(text).not.toMatch(HIDDEN);
      expect(text).toContain("ui_parity_visible");
      expect(graph(JSON.parse(text))).toEqual(graph(await reference.json()));

      const admin = await (await native(request, CREDENTIALS.username, query)).text();
      expect(admin).toContain("ui_parity_failed");
    });
  }

  test("an asset linked only to a hidden Dag answers like a missing one", async ({ request }) => {
    const ask = async (id: number) => {
      const response = await native(request, ONE_DAG, `dependency_type=data&node_id=asset:${id}`);
      return [response.status(), (await response.text()).replaceAll(String(id), "ID")];
    };
    const hidden = await ask(990001);
    expect(hidden[0]).toBe(404);
    expect(hidden).toEqual(await ask(999999));
  });

  test("the graph needs the DAG Dependencies read", async ({ request }) => {
    expect((await native(request, BARE, "dependency_type=scheduling")).status()).toBe(403);
  });
});
