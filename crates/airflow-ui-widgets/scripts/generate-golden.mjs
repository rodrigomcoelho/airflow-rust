#!/usr/bin/env node
// Generates the golden layouts in tests/golden/*.expected.json with elkjs 0.12.1.
//
// This script is intentionally outside the Cargo build: it documents how the
// expected positions were produced and is re-run only when a fixture changes or
// the upstream graph builder changes. The Rust golden test consumes the JSON.
//
// Usage:
//   cd crates/airflow-ui-widgets/scripts
//   npm install
//   node generate-golden.mjs
//
// Text measurement matches the Rust server fallback in `src/graph/elk.rs`
// (`max(200, codePointCount * 9)`), which is also the upstream fallback when a
// canvas is unavailable (`elkGraphUtils.ts:75-83`).

import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import ELK from "elkjs/lib/elk.bundled.js";

const scriptDir = dirname(fileURLToPath(import.meta.url));
const goldenDir = join(scriptDir, "..", "tests", "golden");
const elk = new ELK();

const CHAR_WIDTH = 9;
const MIN_WIDTH = 200;

const textWidth = (text) => Math.max(MIN_WIDTH, [...text].length * CHAR_WIDTH);

const formatEdge = (edge, parentNode) => ({
  id: `${edge.source_id}-${edge.target_id}`,
  isSetupTeardown: edge.is_setup_teardown ?? undefined,
  labels:
    edge.label === undefined || edge.label === null
      ? []
      : [
          {
            id: edge.label,
            text: edge.label,
            width: textWidth(edge.label),
            height: 16,
          },
        ],
  parentNode,
  sources: [edge.source_id],
  targets: [edge.target_id],
});

const hasUniformExternalConnectivity = (childIdSet, edges) => {
  const profileByChild = new Map();
  const getOrInitProfile = (childId) => {
    let profile = profileByChild.get(childId);
    if (profile === undefined) {
      profile = { sources: new Set(), targets: new Set() };
      profileByChild.set(childId, profile);
    }
    return profile;
  };

  for (const edge of edges) {
    const sourceIsChild = childIdSet.has(edge.source_id);
    const targetIsChild = childIdSet.has(edge.target_id);
    if (!sourceIsChild && targetIsChild) {
      getOrInitProfile(edge.target_id).sources.add(edge.source_id);
    }
    if (sourceIsChild && !targetIsChild) {
      getOrInitProfile(edge.source_id).targets.add(edge.target_id);
    }
  }

  if (profileByChild.size < 2) {
    return false;
  }

  const [reference, ...rest] = [...profileByChild.values()];
  const setsEqual = (left, right) =>
    left.size === right.size && [...left].every((value) => right.has(value));

  return rest.every(
    (profile) =>
      setsEqual(profile.sources, reference.sources) && setsEqual(profile.targets, reference.targets),
  );
};

const rewriteGroupEdges = ({ childIdSet, edges, groupId, preserveInternal = false }) => {
  const seen = new Set();
  return edges
    .filter(
      (edge) =>
        preserveInternal || !(childIdSet.has(edge.source_id) && childIdSet.has(edge.target_id)),
    )
    .map((edge) => {
      const sourceIsChild = childIdSet.has(edge.source_id);
      const targetIsChild = childIdSet.has(edge.target_id);
      if (preserveInternal && sourceIsChild && targetIsChild) {
        return edge;
      }
      return {
        ...edge,
        source_id: sourceIsChild ? groupId : edge.source_id,
        target_id: targetIsChild ? groupId : edge.target_id,
      };
    })
    .filter((edge) => {
      const key = `${edge.source_id}-${edge.target_id}`;
      if (seen.has(key)) {
        return false;
      }
      seen.add(key);
      return true;
    });
};

const nestedChildIds = (children) => {
  const ids = [];
  for (const child of children) {
    ids.push(child.id);
    if (Array.isArray(child.children)) {
      ids.push(...nestedChildIds(child.children));
    }
  }
  return ids;
};

const generateElkGraph = ({ structure, options }) => {
  const openGroupIds = options.open_group_ids ?? [];
  const direction = options.direction ?? "RIGHT";
  let filteredEdges = structure.edges;

  const formatNode = (node) => {
    const isOpen = openGroupIds.includes(node.id);
    const children = Array.isArray(node.children) ? node.children : undefined;
    const childCount = children?.filter((child) => child.type !== "join").length ?? 0;
    const childIds = children === undefined ? [] : nestedChildIds(children);

    if (isOpen && children !== undefined) {
      const childIdSet = new Set(childIds);
      const formattedChildren = children.map(formatNode);

      if (hasUniformExternalConnectivity(childIdSet, structure.edges)) {
        filteredEdges = rewriteGroupEdges({
          childIdSet,
          edges: filteredEdges,
          groupId: node.id,
          preserveInternal: true,
        });
      }

      const internalEdges = [];
      filteredEdges = filteredEdges.filter((edge) => {
        if (childIdSet.has(edge.source_id) && childIdSet.has(edge.target_id)) {
          internalEdges.push(formatEdge(edge, node.id));
          return false;
        }
        return true;
      });

      return {
        ...node,
        childCount,
        children: formattedChildren,
        edges: internalEdges,
        id: node.id,
        isGroup: true,
        isLoop: node.is_loop ?? undefined,
        isOpen: true,
        label: node.label,
        layoutOptions: {
          "elk.padding": "[top=80,left=15,bottom=15,right=15]",
          ...(direction === "RIGHT" ? { "elk.portConstraints": "FIXED_SIDE" } : {}),
        },
        loopMaxIterations: node.loop_max_iterations ?? undefined,
        uiColor: node.ui_color,
        uiFgcolor: node.ui_fgcolor,
      };
    }

    if (!isOpen && children !== undefined) {
      filteredEdges = rewriteGroupEdges({
        childIdSet: new Set(childIds),
        edges: filteredEdges,
        groupId: node.id,
      });
    }

    const label = `${node.label}${node.is_mapped ? "[1000]" : ""}${children ? ` + ${children.length} tasks` : ""}`;
    let width = textWidth(label) + 16;
    if (node.is_loop) {
      width += textWidth(` ${node.loop_max_iterations ?? ""}`) + 20;
    }
    const hasStateBar = Boolean(node.is_mapped) || Boolean(children);
    let height = hasStateBar ? 90 : 80;

    if (node.type === "join") {
      width = 10;
      height = 10;
    } else if (node.type === "asset-condition") {
      width = 30;
      height = 30;
    }

    return {
      assetCondition: node.asset_condition_type,
      childCount,
      height,
      id: node.id,
      isGroup: Boolean(children),
      isLoop: node.is_loop ?? undefined,
      isMapped: node.is_mapped ?? undefined,
      label: node.label,
      layoutOptions:
        direction === "RIGHT" ? { "elk.portConstraints": "FIXED_SIDE" } : undefined,
      loopMaxIterations: node.loop_max_iterations ?? undefined,
      operator: node.operator,
      setupTeardownType: node.setup_teardown_type,
      team: node.team,
      tooltip: node.tooltip,
      type: node.type,
      uiColor: node.ui_color,
      uiFgcolor: node.ui_fgcolor,
      width,
    };
  };

  const children = structure.nodes.map(formatNode);
  const edges = filteredEdges.map((edge) => formatEdge(edge));

  return {
    children,
    edges,
    id: "root",
    layoutOptions: {
      "elk.core.options.EdgeLabelPlacement": "CENTER",
      "elk.direction": direction,
      "elk.layered.nodePlacement.strategy": "SIMPLE",
      ...(filteredEdges.length > 100 ? { "elk.layered.thoroughness": "3" } : {}),
      ...(openGroupIds.length ? { hierarchyHandling: "INCLUDE_CHILDREN" } : {}),
      "spacing.edgeLabel": "10.0",
    },
  };
};

const flattenGraph = (children, level = 0, parent) => {
  const nodes = [];
  const edges = [];
  const parentNode = parent ? { parentNode: parent.id } : undefined;

  for (const node of children ?? []) {
    const x = (parent?.position.x ?? 0) + (node.x ?? 0);
    const y = (parent?.position.y ?? 0) + (node.y ?? 0);
    const newNode = {
      data: { ...node, depth: level },
      height: node.height,
      id: node.id,
      position: { x, y },
      type: node.type,
      width: node.width,
      ...parentNode,
    };
    nodes.push(newNode);

    for (const edge of node.edges ?? []) {
      edges.push({
        ...edge,
        labels: edge.labels?.map((label) => ({
          ...label,
          x: (label.x ?? 0) + x,
          y: (label.y ?? 0) + y,
        })),
        sections: edge.sections?.map((section) => ({
          ...section,
          bendPoints: section.bendPoints?.map((point) => ({ x: point.x + x, y: point.y + y })),
          endPoint: { x: section.endPoint.x + x, y: section.endPoint.y + y },
          startPoint: { x: section.startPoint.x + x, y: section.startPoint.y + y },
        })),
      });
    }

    if (Array.isArray(node.children)) {
      const child = flattenGraph(node.children, level + 1, newNode);
      nodes.push(...child.nodes);
      edges.push(...child.edges);
    }
  }

  return { edges, nodes };
};

const layoutFixture = async (fixture) => {
  const graph = generateElkGraph(fixture);
  const data = await elk.layout(graph);
  const flattened = flattenGraph(data.children ?? []);

  const seen = new Set();
  const edges = [...(data.edges ?? []), ...flattened.edges].filter((edge) => {
    if (seen.has(edge.id)) {
      return false;
    }
    seen.add(edge.id);
    return true;
  });

  return {
    width: data.width ?? Math.max(...flattened.nodes.map((node) => node.position.x + node.width), 0),
    height:
      data.height ?? Math.max(...flattened.nodes.map((node) => node.position.y + node.height), 0),
    nodes: flattened.nodes
      .map((node) => ({
        id: node.id,
        x: node.position.x,
        y: node.position.y,
        width: node.width,
        height: node.height,
        depth: node.data.depth,
        parent_node: node.parentNode ?? null,
      }))
      .sort((left, right) => left.id.localeCompare(right.id)),
    edges: edges
      .map((edge) => ({
        id: edge.id,
        source: edge.sources[0] ?? "",
        target: edge.targets[0] ?? "",
        sections: (edge.sections ?? []).map((section) => [
          section.startPoint,
          ...(section.bendPoints ?? []),
          section.endPoint,
        ]),
        labels: (edge.labels ?? []).map((label) => ({ x: label.x, y: label.y })),
      }))
      .sort((left, right) => left.id.localeCompare(right.id)),
  };
};

const fixtures = readdirSync(goldenDir).filter(
  (name) => name.endsWith(".json") && !name.endsWith(".expected.json"),
);

for (const name of fixtures) {
  const fixture = JSON.parse(readFileSync(join(goldenDir, name), "utf8"));
  const expected = await layoutFixture(fixture);
  const output = join(goldenDir, name.replace(/\.json$/, ".expected.json"));
  writeFileSync(output, `${JSON.stringify(expected, null, 2)}\n`);
  console.log(`wrote ${output}`);
}
