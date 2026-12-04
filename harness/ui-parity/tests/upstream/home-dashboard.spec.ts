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
// Adapted from apache/airflow@3.4.0:airflow-core/src/airflow/ui/tests/e2e/specs/home-dashboard.spec.ts
// (stats and health display; the HITL modal case stays upstream).
import { expect, test } from "@playwright/test";

import { loadManifest } from "../support/manifest.ts";
import { forEachTarget, owned } from "../support/target-page.ts";

const route = owned(loadManifest(), "RT-01", "/home");

test.describe("Dashboard", () => {
  test.beforeEach(() => {
    test.skip(route === undefined, "RT-01 (/home) is not owned yet");
  });

  test("displays the stats cards and health badges", async ({ browser }) => {
    await forEachTarget(browser, async (page) => {
      await page.goto("/home");
      await expect(page.getByRole("heading", { name: "Stats" })).toBeVisible();
      await expect(page.getByRole("link", { name: /failed dags/i }).first()).toBeVisible();
      await expect(page.getByRole("link", { name: /queued dags/i }).first()).toBeVisible();
      await expect(page.getByRole("link", { name: /running dags/i }).first()).toBeVisible();
      await expect(page.getByRole("link", { name: /active dags/i }).first()).toBeVisible();
      await expect(page.getByText("MetaDatabase").first()).toBeVisible();
      await expect(page.getByText("Scheduler").first()).toBeVisible();
      await expect(page.getByText("Triggerer").first()).toBeVisible();
    });
  });
});
