/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
// Adapted from apache/airflow@3.4.0:airflow-core/src/airflow/ui/tests/e2e/specs/dags-list.spec.ts
// (list display and search). The mutation-driven trigger/HITL cases stay upstream.
import { expect, test } from "@playwright/test";

import { loadManifest } from "../support/manifest.ts";
import { forEachTarget, owned } from "../support/target-page.ts";

const route = owned(loadManifest(), "RT-02", "/dags");

test.describe("Dags list", () => {
  test.beforeEach(() => {
    test.skip(route === undefined, "RT-02 (/dags) is not owned yet");
  });

  test("lists every fixture DAG with a link", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/dags");
      await page.locator('a[href*="/dags/ui_parity_healthy"]').first().waitFor();
      await expect(page.locator('a[href*="/dags/ui_parity_failed"]').first()).toBeVisible();
      await expect(page.locator('a[href*="/dags/ui_parity_states"]').first()).toBeVisible();
    });
  });

  test("searches a DAG by name", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/dags");
      await page.locator('a[href*="/dags/ui_parity_healthy"]').first().waitFor();
      // The Dioxus page is hydrated after the SSR markup paints; wait for the WASM bootstrap so
      // the first keystroke is handled instead of racing hydration.
      await page.waitForLoadState("networkidle");

      const search = page.getByPlaceholder("Search Dags");
      await search.fill("UI parity healthy");

      await expect.poll(async () => new URL(page.url()).searchParams.get("name_pattern"), {
        timeout: 15_000,
      }).toBe("UI parity healthy");
      await expect
        .poll(async () => page.locator('a[href*="/dags/ui_parity_failed"]').count(), { timeout: 15_000 })
        .toBe(0);
      await expect(page.locator('a[href*="/dags/ui_parity_healthy"]').first()).toBeVisible();
    });
  });
});
