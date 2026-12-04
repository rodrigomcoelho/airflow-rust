import assert from "node:assert/strict";
import { test } from "node:test";

import pngjs from "pngjs";

import { comparePngs } from "../support/pixels.ts";

const { PNG } = pngjs;

function image(width = 100, height = 100, paint?: (data: Buffer) => void): Buffer {
  const png = new PNG({ width, height });
  png.data = Buffer.alloc(width * height * 4, 255);
  paint?.(png.data);
  return PNG.sync.write(png);
}

test("identical images pass with zero diff", () => {
  const result = comparePngs(image(), image());
  assert.equal(result.mismatch, false);
  assert.equal(result.diffPixels, 0);
  assert.equal(result.ratio, 0);
});

test("a single differing pixel is inside the 0.1% budget", () => {
  const changed = image(100, 100, (data) => {
    data[0] = 0;
    data[1] = 0;
    data[2] = 0;
  });
  const result = comparePngs(image(), changed);
  assert.equal(result.mismatch, false);
  assert.equal(result.diffPixels, 1);
  assert.ok(result.diffPng);
});

test("a 0.2% diff fails the default budget", () => {
  const changed = image(100, 100, (data) => {
    for (let pixel = 0; pixel < 20; pixel += 1) {
      data[pixel * 4] = 0;
      data[pixel * 4 + 1] = 0;
      data[pixel * 4 + 2] = 0;
    }
  });
  const result = comparePngs(image(), changed);
  assert.equal(result.mismatch, true);
  assert.equal(result.diffPixels, 20);
});

test("different dimensions fail with a readable reason", () => {
  const result = comparePngs(image(100, 100), image(90, 100));
  assert.equal(result.mismatch, true);
  assert.match(result.reason ?? "", /image size differs/);
});

test("the per-route budget can raise or lower the gate", () => {
  const changed = image(100, 100, (data) => {
    for (let pixel = 0; pixel < 20; pixel += 1) {
      data[pixel * 4] = 0;
      data[pixel * 4 + 1] = 0;
      data[pixel * 4 + 2] = 0;
    }
  });
  assert.equal(comparePngs(image(), changed, { maxDiffPixelRatio: 0.002 }).mismatch, false);
  assert.equal(comparePngs(image(), changed, { maxDiffPixelRatio: 0 }).mismatch, true);
});
