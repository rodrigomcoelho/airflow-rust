import assert from "node:assert/strict";
import { test } from "node:test";

import { compareText, normalizeText } from "../support/text.ts";

test("normalizeText collapses runs of spaces and blank lines", () => {
  assert.equal(normalizeText("  a  b \n\n\n c\t\n"), " a b\n\n c");
});

test("normalizeText keeps meaningful wrapping", () => {
  assert.equal(normalizeText("first line\nsecond line"), "first line\nsecond line");
});

test("normalizeText handles NBSP and CRLF", () => {
  assert.equal(normalizeText("a\u00a0b\r\nc"), "a b\nc");
});

test("compareText accepts whitespace-only differences", () => {
  assert.equal(compareText("Success\nRun 42", "Success  \nRun   42\n"), null);
});

test("compareText reports the first real difference", () => {
  const diff = compareText("Success\nRun 42", "Success\nRun 43");
  assert.ok(diff);
  assert.equal(diff.line, 2);
  assert.equal(diff.react, "Run 42");
  assert.equal(diff.rust, "Run 43");
});

test("compareText reports missing lines", () => {
  const diff = compareText("a\nb", "a");
  assert.ok(diff);
  assert.equal(diff.line, 2);
  assert.equal(diff.rust, "<missing>");
});

test("compareText tolerates one hour on a day-granular tick", () => {
  assert.equal(compareText("342d 9h", "342d 10h"), null);
  // The renderer drops a zero hour, and rounds the hours up into the next day.
  assert.equal(compareText("342d", "342d 1h"), null);
  assert.equal(compareText("342d 23h", "343d"), null);
});

test("compareText keeps other duration differences", () => {
  const diff = compareText("342d 9h", "342d 11h");
  assert.ok(diff);
  assert.equal(diff.react, "342d 9h");
  // Only the hour band of a day tick is a clock rounding; minutes and seconds stay exact.
  assert.ok(compareText("5m 3s", "5m 4s"));
  assert.ok(compareText("2h 5m", "2h 6m"));
  assert.ok(compareText("342d", "343d"));
});

test("compareText does not tolerate other lines", () => {
  // Numbers embedded in a sentence are not duration ticks.
  assert.ok(compareText("Run 42", "Run 43"));
  assert.ok(compareText("342d 9h left", "342d 10h left"));
});
