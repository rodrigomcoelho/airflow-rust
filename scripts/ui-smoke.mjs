// Headless-browser proof for the UI: the unauthenticated root reaches the real FAB login page and
// the authenticated root renders the SPA with the DAG list. Run by scripts/quickstart.sh in CI.
//
//   PLAYWRIGHT_MODULE=/path/to/node_modules/playwright \
//     node scripts/ui-smoke.mjs http://localhost:8080 "$TOKEN"
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? "playwright");

const [base = "http://localhost:8080", token] = process.argv.slice(2);
if (!token) {
  console.error("usage: node ui-smoke.mjs <base-url> <_token>");
  process.exit(2);
}

const problems = [];
function watch(page, { allowUnauthorized = false } = {}) {
  page.on("pageerror", (error) =>
    problems.push(`uncaught exception: ${error.stack ?? error.message}`),
  );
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

const browser = await chromium.launch({ args: ["--no-sandbox"] });
try {
  // Unauthenticated: the SPA must end on the styled FAB login page, not a blank root.
  const anonymous = await browser.newContext();
  const login = await anonymous.newPage();
  watch(login, { allowUnauthorized: true });
  try {
    await login.goto(`${base}/`, { waitUntil: "domcontentloaded", timeout: 60_000 });
    await login.locator("#loginbox").waitFor({ timeout: 60_000 });
    await login.locator('form[name="login"] input[name="username"]').waitFor({ timeout: 10_000 });
    if (!login.url().includes("/auth/login")) {
      problems.push(`unauthenticated / ended on ${login.url()}`);
    }
    console.log(`login page: ${login.url()}`);
  } catch (error) {
    problems.push(`anonymous flow: ${error.stack ?? error.message}`);
    problems.push(`anonymous url: ${login.url()}`);
    const body = await login.evaluate(() => document.body.innerText).catch(() => "");
    problems.push(`anonymous body: ${body.slice(0, 500)}`);
    const html = await login.content().catch(() => "");
    problems.push(`anonymous html: ${html.slice(0, 800)}`);
    const state = await login
      .evaluate(() => ({
        root: document.getElementById("root")?.outerHTML.slice(0, 200),
        base: document.querySelector("head > base")?.getAttribute("href"),
        scripts: [...document.scripts].map((script) => script.src),
      }))
      .catch(() => null);
    problems.push(`anonymous state: ${JSON.stringify(state)}`);
  }
  await anonymous.close();

  // Authenticated: React must render (`#root` non-empty) and show the canary DAG.
  const context = await browser.newContext();
  await context.addCookies([
    { name: "_token", value: token, url: `${base}/`, httpOnly: true, sameSite: "Lax" },
  ]);
  const page = await context.newPage();
  watch(page);
  try {
    await page.goto(`${base}/`, { waitUntil: "domcontentloaded", timeout: 60_000 });
    await page.waitForFunction(
      () => (document.getElementById("root")?.children.length ?? 0) > 0,
      null,
      { timeout: 90_000 },
    );
    const children = await page.evaluate(() => document.getElementById("root")?.children.length ?? 0);
    console.log(`authenticated page: root children=${children}, url=${page.url()}`);
    // The root loads the Dashboard; open the DAG list by URL like a deep link and check canary.
    await page.goto(`${base}/dags`, { waitUntil: "domcontentloaded", timeout: 60_000 });
    await page.waitForFunction(() => document.body.innerText.toLowerCase().includes("canary"), null, {
      timeout: 90_000,
    });
    console.log(`dags page: url=${page.url()}`);
  } catch (error) {
    problems.push(`authenticated flow: ${error.stack ?? error.message}`);
    problems.push(`authenticated url: ${page.url()}`);
    const body = await page.evaluate(() => document.body.innerText).catch(() => "");
    problems.push(`authenticated body: ${body.slice(0, 500)}`);
    const html = await page.content().catch(() => "");
    problems.push(`authenticated html: ${html.slice(0, 800)}`);
    const state = await page
      .evaluate(() => ({
        root: document.getElementById("root")?.outerHTML.slice(0, 200),
        base: document.querySelector("head > base")?.getAttribute("href"),
        scripts: [...document.scripts].map((script) => script.src),
      }))
      .catch(() => null);
    problems.push(`authenticated state: ${JSON.stringify(state)}`);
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
console.log("ui smoke: login page and authenticated SPA OK");
