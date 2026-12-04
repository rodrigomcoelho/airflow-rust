import { defineConfig, devices } from "@playwright/test";

const reactUrl = process.env.UI_PARITY_REACT_URL ?? "http://localhost:8080";

// Chromium only: rasterization differs by engine and a single golden set cannot mix them.
// `fullyParallel: false` and one worker keep two captures of the same fixture from competing for
// CPU, which would add layout noise to the pixel diff.
export default defineConfig({
  testDir: "./tests",
  testMatch: "**/*.spec.ts",
  fullyParallel: false,
  workers: 1,
  timeout: 120_000,
  expect: { timeout: 15_000 },
  reporter: [["list"], ["html", { outputFolder: "artifacts/html", open: "never" }]],
  outputDir: "artifacts/test-results",
  use: {
    ...devices["Desktop Chrome"],
    baseURL: reactUrl,
    viewport: { width: 1440, height: 900 },
    deviceScaleFactor: 1,
    locale: "en-US",
    timezoneId: "UTC",
    colorScheme: "light",
    reducedMotion: "reduce",
    screenshot: "off",
    trace: "retain-on-failure",
    video: "off",
  },
  projects: [{ name: "parity" }],
});
