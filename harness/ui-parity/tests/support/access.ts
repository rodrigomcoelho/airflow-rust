// Restricted users for `tests/access`: `fixtures/restricted-up.sql` plus the grants a spec asks for.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";

import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

import { CREDENTIALS, HARNESS_DIR } from "./env.ts";

/** Reads `ui_parity_healthy` only. */
export const ONE_DAG = "ui_parity_one_dag";
/** Has the global `DAGs` read and no sub-resource. */
export const BARE = "ui_parity_bare";
/** Every fixture id the one-Dag user must never see. */
export const HIDDEN = /ui_parity_(failed|states|mapped|hidden|no_dag)/;

function sql(input: string): void {
  execFileSync("bash", ["-c", '. "$0/scripts/lib.sh"; ui_parity_psql -f -', HARNESS_DIR], {
    input,
    stdio: ["pipe", "ignore", "inherit"],
  });
}

function fixture(file: string): string {
  return readFileSync(join(HARNESS_DIR, "fixtures", file), "utf8");
}

/** `[action, resource]` pairs for the one-Dag user, e.g. `["can_read", "Assets"]`. */
function grantSql(grants: [string, string][]): string {
  return grants
    .map(([action, resource], index) => {
      const id = 991_000 + index;
      return `
insert into ab_view_menu (id, name) values (${id}, '${resource}') on conflict (name) do nothing;
insert into ab_permission_view (id, permission_id, view_menu_id)
select ${id}, p.id, vm.id from ab_permission p, ab_view_menu vm
where p.name = '${action}' and vm.name = '${resource}'
on conflict (permission_id, view_menu_id) do nothing;
insert into ab_permission_view_role (id, permission_view_id, role_id)
select ${id}, pv.id, 990001 from ab_permission_view pv
join ab_permission p on p.id = pv.permission_id and p.name = '${action}'
join ab_view_menu vm on vm.id = pv.view_menu_id and vm.name = '${resource}';`;
    })
    .join("\n");
}

/** Creates the restricted users (and the spec's own rows) for a describe block, then removes them. */
export function withRestrictedUsers(
  grants: [string, string][] = [],
  rows: { up: string; down: string } = { up: "", down: "" },
): void {
  const down = () => sql(rows.down + fixture("restricted-down.sql"));
  test.beforeAll(() => {
    down();
    sql(fixture("restricted-up.sql") + grantSql(grants) + rows.up);
  });
  test.afterAll(down);
}

/** One authenticated call as `username`; every fixture user shares the harness password. */
export async function callAs(
  request: APIRequestContext,
  username: string,
  url: string,
  options: { method?: string; data?: unknown } = {},
): Promise<APIResponse> {
  const login = await request.post(`${new URL(url).origin}/auth/token`, {
    data: { username, password: CREDENTIALS.password },
  });
  expect(login.status(), `login of ${username}`).toBe(201);
  const { access_token: token } = await login.json();
  return request.fetch(url, {
    ...options,
    headers: { Authorization: `Bearer ${token}`, Accept: "application/json" },
  });
}
