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
// Adapted from apache/airflow@3.4.0:airflow-core/src/airflow/ui/tests/e2e/specs/connections.spec.ts
// (read-only list assertions; the CRUD suite stays upstream because the fixture stack is read-only).
import { expect, test } from "@playwright/test";

import { loadManifest } from "../support/manifest.ts";
import { forEachTarget, owned } from "../support/target-page.ts";

const route = owned(loadManifest(), "RT-24", "/connections");

test.describe("Connections page", () => {
  test.beforeEach(() => {
    test.skip(route === undefined, "RT-24 (/connections) is not owned yet");
  });

  test("displays the fixture connections and their columns", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/connections");
      await page.locator("table").first().waitFor();
      await expect(page.getByText("ui_parity_http").first()).toBeVisible();
      await expect(page.getByText("ui_parity_postgres").first()).toBeVisible();
      await expect(page.getByText("Connection ID").first()).toBeVisible();
      await expect(page.getByText("Connection Type").first()).toBeVisible();
    });
  });

  test("shows the add-connection action", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/connections");
      await expect(page.getByRole("button", { name: /add connection/i })).toBeVisible();
    });
  });
});
