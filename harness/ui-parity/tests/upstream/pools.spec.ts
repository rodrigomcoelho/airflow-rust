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
// Adapted from apache/airflow@3.4.0:airflow-core/src/airflow/ui/tests/e2e/specs/pools.spec.ts
// (read-only display assertions; create/edit/delete stay upstream until the Rust form is ported).
import { expect, test } from "@playwright/test";

import { loadManifest } from "../support/manifest.ts";
import { forEachTarget, owned } from "../support/target-page.ts";

const route = owned(loadManifest(), "RT-26", "/pools");

test.describe("Pools page", () => {
  test.beforeEach(() => {
    test.skip(route === undefined, "RT-26 (/pools) is not owned yet");
  });

  test("displays the default and fixture pools", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/pools");
      await page.locator('[data-testid="card-list"], table').first().waitFor();
      await expect(page.getByText("default_pool").first()).toBeVisible();
      await expect(page.getByText("ui_parity_pool").first()).toBeVisible();
    });
  });

  test("shows the add-pool action", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/pools");
      await expect(page.getByRole("button", { name: "Add Pool" })).toBeVisible();
    });
  });
});
