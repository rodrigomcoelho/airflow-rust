import assert from "node:assert/strict";
import { test } from "node:test";

import { compareStyles, type ElementStyle, type StyleSnapshot } from "../support/styles.ts";

function element(overrides: Partial<ElementStyle> = {}): ElementStyle {
  return {
    rect: { x: 10, y: 20, width: 100, height: 32 },
    styles: {
      color: "rgb(0, 0, 0)",
      width: "100px",
      paddingTop: "8px",
      fontSize: "14px",
    },
    ...overrides,
  };
}

function snapshot(overrides: Partial<ElementStyle> = {}): StyleSnapshot {
  return { '[data-testid="state-badge"]': [element(overrides)] };
}

test("identical snapshots have no mismatches", () => {
  const style = snapshot();
  assert.deepEqual(compareStyles(style, structuredClone(style)), []);
});

test("sub-pixel geometry noise is ignored", () => {
  const react = snapshot();
  const rust = snapshot({
    rect: { x: 10.25, y: 20.2, width: 100.4, height: 31.7 },
    styles: { ...element().styles, width: "100.4px" },
  });
  assert.deepEqual(compareStyles(react, rust), []);
});

test("a real color difference is reported", () => {
  const mismatches = compareStyles(snapshot(), snapshot({ styles: { ...element().styles, color: "rgb(255, 0, 0)" } }));
  assert.equal(mismatches.length, 1);
  assert.equal(mismatches[0]?.property, "color");
});

test("a missing element is reported with its selector", () => {
  const mismatches = compareStyles(snapshot(), {});
  assert.equal(mismatches[0]?.selector, '[data-testid="state-badge"]');
  assert.equal(mismatches[0]?.react, "1 elements");
  assert.equal(mismatches[0]?.rust, "<missing>");
});

test("element counts must match", () => {
  const react = snapshot();
  const rust: StyleSnapshot = { '[data-testid="state-badge"]': [element(), element()] };
  const mismatches = compareStyles(react, rust);
  assert.ok(mismatches.some((mismatch) => mismatch.property === "<count>"));
});
