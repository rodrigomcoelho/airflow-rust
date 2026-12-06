/*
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

/*
 * Parity fixture bundle for the Dioxus plugin host (ADR-110).
 *
 * It follows the official Airflow plugin-bundle contract: React, ReactJSXRuntime, ChakraUI and
 * EmotionReact are read from `globalThis` (the host island publishes them before importing), the
 * components are registered by their `react_apps`/`ui_actions` name, and the first component is
 * also left on `globalThis.AirflowPlugin` like a bootstrap UMD build.
 *
 * No build step on purpose: the fixture is meant to be readable and to exercise the island, not
 * to model a realistic bundle size. See README.md.
 */
(function () {
  "use strict";

  const React = globalThis.React;
  const { createElement: h, useState } = React;
  const Chakra = globalThis.ChakraUI;

  function panel(title, children) {
    return h(
      Chakra.Box,
      { borderWidth: "1px", borderColor: "border", borderRadius: "md", padding: "3", width: "100%" },
      h(Chakra.Heading, { size: "sm", marginBottom: "2" }, title),
      h(Chakra.Text, { fontSize: "sm", color: "fg.muted" }, children),
    );
  }

  function propsSummary(props) {
    return [
      props.dagId ? `dag=${props.dagId}` : null,
      props.runId ? `run=${props.runId}` : null,
      props.taskId ? `task=${props.taskId}` : null,
      props.mapIndex ? `map=${props.mapIndex}` : null,
      props.assetId ? `asset=${props.assetId}` : null,
    ]
      .filter(Boolean)
      .join(" ");
  }

  function FixtureBase(props) {
    // A base plugin sits above every page, so keep it to one line.
    return h(
      Chakra.Box,
      { paddingInline: "4", paddingBlock: "1", background: "brand.subtle", fontSize: "xs" },
      `Fixture base plugin · ${propsSummary(props) || "no route context"}`,
    );
  }

  function FixtureDashboard(props) {
    return panel("Fixture dashboard plugin", propsSummary(props) || "Mounted by the dashboard slot.");
  }

  function FixtureDagOverview(props) {
    return panel(
      "Fixture Dag overview plugin",
      `${propsSummary(props)} · applies_to matched dag.tags.name=fixture`,
    );
  }

  function FixtureTaskOverview(props) {
    return panel(
      "Fixture Task overview plugin",
      `${propsSummary(props)} · task instance record ${props.taskInstance ? "present" : "absent"}`,
    );
  }

  function FixtureReactPage(props) {
    const { useLocation } = globalThis.ReactRouterDOM;
    const location = useLocation();
    return panel(
      "Fixture React page",
      `Route-level React app at ${location.pathname}${location.search} · ${propsSummary(props)}`,
    );
  }

  function FixtureRunTab(props) {
    const { useLocation } = globalThis.ReactRouterDOM;
    const location = useLocation();
    return panel(
      "Fixture run tab",
      `React tab at ${location.pathname} · run ${props.runId || "unknown"}`,
    );
  }

  function HitlReview(props) {
    const [choice, setChoice] = useState(null);
    const task = props.taskInstance || {};
    return h(
      Chakra.Dialog.Root,
      {
        open: props.open === true,
        onOpenChange: (event) => {
          if (!event.open) {
            setChoice(null);
            props.onClose();
          }
        },
      },
      h(
        Chakra.Portal,
        null,
        h(Chakra.Dialog.Backdrop, null),
        h(
          Chakra.Dialog.Positioner,
          null,
          h(
            Chakra.Dialog.Content,
            { maxWidth: "xl" },
            h(
              Chakra.Dialog.Header,
              null,
              h(Chakra.Dialog.Title, null, "HITL Review"),
            ),
            h(
              Chakra.Dialog.Body,
              null,
              h(
                Chakra.Text,
                { fontSize: "sm", marginBottom: "3" },
                "Fixture review surface for the plugin action contract: open, onClose and triggerRef.",
              ),
              h(
                Chakra.Code,
                { display: "block", whiteSpace: "pre-wrap", fontSize: "xs" },
                JSON.stringify(
                  {
                    dagId: props.dagId,
                    runId: props.runId,
                    taskId: props.taskId,
                    mapIndex: props.mapIndex,
                    state: task.state,
                    tryNumber: task.try_number,
                  },
                  null,
                  2,
                ),
              ),
              choice
                ? h(
                    Chakra.Badge,
                    { marginTop: "3", colorPalette: choice === "approve" ? "green" : "red" },
                    `Selected: ${choice}`,
                  )
                : null,
            ),
            h(
              Chakra.Dialog.Footer,
              null,
              h(
                Chakra.Button,
                { variant: "outline", marginRight: "2", onClick: () => props.onClose() },
                "Cancel",
              ),
              h(
                Chakra.Button,
                { colorPalette: "red", marginRight: "2", onClick: () => setChoice("reject") },
                "Reject",
              ),
              h(Chakra.Button, { colorPalette: "green", onClick: () => setChoice("approve") }, "Approve"),
            ),
          ),
        ),
      ),
    );
  }

  const components = {
    "Fixture Base": FixtureBase,
    "Fixture Dashboard": FixtureDashboard,
    "Fixture Dag Overview": FixtureDagOverview,
    "Fixture Task Overview": FixtureTaskOverview,
    "Fixture React Page": FixtureReactPage,
    "Fixture Run Tab": FixtureRunTab,
    "HITL Review": HitlReview,
  };

  // The official loader checks `globalThis[name]` first and falls back to `AirflowPlugin`; every
  // fixture component gets its own name so one bundle can back all of them.
  for (const [name, component] of Object.entries(components)) {
    globalThis[name] = component;
  }
  globalThis.AirflowPlugin = FixtureBase;
})();
