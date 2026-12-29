// Headless-browser proof for the UI: the unauthenticated root reaches the real FAB login page,
// the form login signs in, and the DAG list, DAG detail and task view render without errors.
// Run by scripts/quickstart.sh in CI. `UI_SMOKE_MODE=rust` (default) requires the Rust SSR
// marker; `UI_SMOKE_MODE=react` requires the React root.
//
//   PLAYWRIGHT_MODULE=/path/to/node_modules/playwright \
//     node scripts/ui-smoke.mjs http://localhost:8080
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? "playwright");

const [base = "http://localhost:8080"] = process.argv.slice(2);
const mode = process.env.UI_SMOKE_MODE ?? "rust";
if (mode !== "rust" && mode !== "react") {
  console.error(`UI_SMOKE_MODE must be "rust" or "react", got "${mode}"`);
  process.exit(2);
}
const problems = [];

async function waitForUi(page) {
  const marker = page.locator('meta[name="airflow-ui"][content="rust"]');
  if (mode === "rust") {
    await marker.waitFor({ state: "attached", timeout: 90_000 });
    await page.waitForLoadState("networkidle", { timeout: 90_000 });
    await page.waitForFunction(
      () => !document.querySelector('[data-testid="skeleton"]'),
      null,
      { timeout: 90_000 },
    );
    return;
  }
  await page.waitForFunction(
    () => (document.getElementById("root")?.children.length ?? 0) > 0,
    null,
    { timeout: 90_000 },
  );
  if ((await marker.count()) !== 0) {
    throw new Error("the page is serving the Rust UI while UI_SMOKE_MODE=react");
  }
  await page.waitForLoadState("networkidle", { timeout: 90_000 });
  await page.waitForFunction(
    () => !document.querySelector('[data-testid="skeleton"]'),
    null,
    { timeout: 90_000 },
  );
}

function watch(page, { allowUnauthorized = false, allowLoginTz = false } = {}) {
  page.on("pageerror", (error) => {
    // Upstream FAB's login bundle reads Airflow.moment in a ready handler; the login template does
    // not define it, so the exception is identical upstream and does not block the form.
    if (allowLoginTz && error.message.includes("reading 'tz'")) return;
    problems.push(`uncaught exception: ${error.stack ?? error.message}`);
  });
  page.on("requestfailed", (request) => {
    const error = request.failure()?.errorText ?? "";
    if (error !== "net::ERR_ABORTED") problems.push(`request failed: ${request.url()} ${error}`);
  });
  page.on("response", (response) => {
    const status = response.status();
    if (status < 400) return;
    const path = new URL(response.url()).pathname;
    if (status === 404 && path === "/favicon.ico") return;
    if (allowUnauthorized && status === 401 && (path.startsWith("/api/v2/") || path.startsWith("/ui/"))) {
      return;
    }
    problems.push(`HTTP ${status} ${response.request().method()} ${path}`);
  });
}

async function bodyOf(page) {
  return page.evaluate(() => document.body.innerText).catch(() => "");
}

const browser = await chromium.launch({ args: ["--no-sandbox"] });
try {
  // Unauthenticated: / -> 307 /api/v2/auth/login -> /auth/login/ (FAB page).
  const context = await browser.newContext();
  const login = await context.newPage();
  watch(login, { allowUnauthorized: true, allowLoginTz: true });
  try {
    await login.goto(`${base}/`, { waitUntil: "domcontentloaded", timeout: 60_000 });
    await login.locator("#loginbox").waitFor({ timeout: 60_000 });
    await login.locator('form[name="login"] input[name="username"]').waitFor({ timeout: 10_000 });
    if (!login.url().includes("/auth/login")) {
      problems.push(`unauthenticated / ended on ${login.url()}`);
    }
    console.log(`login page: ${login.url()}`);

    // The user path: fill the real FAB form and submit; FAB answers 302 back to next.
    await login.fill('form[name="login"] input[name="username"]', "airflow");
    await login.fill('form[name="login"] input[name="password"]', "airflow");
    await login.click('form[name="login"] input[type="submit"]');
    await login.waitForURL((url) => !url.pathname.startsWith("/auth/login"), { timeout: 60_000 });
    await waitForUi(login);
    const children = await login.evaluate(
      (uiMode) =>
        (uiMode === "rust"
          ? document.getElementById("main")?.children.length
          : document.getElementById("root")?.children.length) ?? 0,
      mode,
    );
    console.log(`home page: ${mode}, children=${children}, url=${login.url()}`);
    await login.close();
  } catch (error) {
    problems.push(`login flow: ${error.stack ?? error.message}`);
    problems.push(`login url: ${login.url()}`);
    problems.push(`login body: ${(await bodyOf(login)).slice(0, 500)}`);
  }

  // Authenticated pages: the DAG list, the canary detail and the consume task view.
  const page = await context.newPage();
  watch(page);
  for (const path of ["/dags", "/dags/canary", "/dags/canary/tasks/consume"]) {
    try {
      await page.goto(`${base}${path}`, { waitUntil: "domcontentloaded", timeout: 60_000 });
      await waitForUi(page);
      if (path === "/dags") {
        await page.waitForFunction(() => document.body.innerText.includes("canary"), null, {
          timeout: 90_000,
        });
      }
      await page.waitForTimeout(2_000);
      const alerts = await page.locator('[role="alert"]').allInnerTexts();
      const bad = alerts.filter((text) => /4\d\d|5\d\d|not found|forbidden|unauthorized/i.test(text));
      if (bad.length > 0) problems.push(`alerts on ${path}: ${bad.join(" | ")}`);
      console.log(`page ${path}: url=${page.url()}`);
    } catch (error) {
      problems.push(`page ${path}: ${error.stack ?? error.message}`);
      problems.push(`page ${path} url: ${page.url()}`);
      problems.push(`page ${path} body: ${(await bodyOf(page)).slice(0, 500)}`);
    }
  }
  // The image must carry the React plugin island, and the browser must be able to evaluate it.
  if (mode === "rust") {
    try {
      const mounts = await page.evaluate(async () => {
        const host = await import("/static/rust-ui/plugin-host/plugin-host.js");
        return typeof host.mountView;
      });
      if (mounts !== "function") problems.push(`plugin host: mountView is ${mounts}`);
    } catch (error) {
      problems.push(`plugin host: ${error.stack ?? error.message}`);
    }
  }
  await context.close();
} finally {
  await browser.close();
}

if (problems.length > 0) {
  console.error("UI smoke failed:");
  for (const problem of problems) console.error(`  ${problem}`);
  process.exit(1);
}
console.log(`ui smoke (${mode}): login, DAG list, DAG detail and task view OK`);
