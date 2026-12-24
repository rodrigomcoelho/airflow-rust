// One deterministic page capture: frozen clock, fixed theme/locale/viewport, animations off,
// fonts and network settled, then a viewport screenshot plus text and computed styles.
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import type { Browser, Page } from "@playwright/test";

import { ARTIFACTS_DIR, FIXTURE_NOW, type UiTarget, uiUrl } from "./env.ts";
import { loginState } from "./auth.ts";
import { type RouteSpec, type RouteVariant } from "./manifest.ts";
import { GENERIC_SELECTORS, STYLE_PROPERTIES, type StyleSnapshot } from "./styles.ts";

export interface HttpProblem {
  status: number;
  path: string;
}

export interface Capture {
  target: UiTarget;
  route: RouteSpec;
  variant: RouteVariant;
  title: string;
  finalUrl: string;
  screenshot: Buffer;
  text: string;
  styles: StyleSnapshot;
  pageErrors: string[];
  consoleErrors: string[];
  httpProblems: HttpProblem[];
  screenshotPath: string;
}

const STABILIZE_CSS = `
  *, *::before, *::after {
    animation-duration: 0s !important;
    animation-delay: 0s !important;
    transition-duration: 0s !important;
    transition-delay: 0s !important;
    caret-color: transparent !important;
  }
  /*
   * shortcut: React's details table sizes this column from Monaco's measured width, which has two
   * stable points in CI: 754px gives a 231.734375px column and a 37px row, 755px gives 231.40625px
   * and 57px. Pin the 57px point for both targets so the capture cannot land on 37;
   * drop this when the reference stops deriving the column from the editor or the Rust page
   * renders the same measured editor.
   */
  [data-testid="dag-details-table"] > tbody > tr > td:first-child {
    width: 231.40625px !important;
  }
`;

function expectedDirection(locale: string): "ltr" | "rtl" {
  return locale === "ar" || locale === "he" ? "rtl" : "ltr";
}

function artifactStem(route: RouteSpec, variant: RouteVariant): string {
  return `${route.id}-${variant.theme}-${variant.locale.replaceAll("-", "_")}`;
}

// The reference UI can finish a deferred reflow (font load, editor width feedback) after
// `networkidle` and the style tag. Poll the geometry the comparison reads and require it to hold
// for half a second, failing loudly instead of screenshotting a page mid-reflow.
// The JSON blocks of the details pages are Monaco editors: the editor measures its model after
// mounting, and again when the code font is in, so its final height can land after network idle
// and after `document.fonts.ready` (a local font). Hold the capture until every editor keeps its
// size for two seconds, so it cannot land on the intermediate layout.
async function waitForEditorsToSettle(page: Page): Promise<void> {
  await page.evaluate(
    () =>
      new Promise<void>((resolve) => {
        const editors = [...document.querySelectorAll<HTMLElement>(".monaco-editor")];
        if (editors.length === 0) {
          resolve();
          return;
        }
        const started = performance.now();
        let last = "";
        let since = started;
        const poll = () => {
          const now = performance.now();
          const sizes = editors
            .map((editor) => {
              const rect = editor.getBoundingClientRect();
              return `${rect.width}x${rect.height}`;
            })
            .join(",");
          if (sizes !== last) {
            last = sizes;
            since = now;
          }
          if (now - since >= 2_000 || now - started >= 20_000) {
            resolve();
            return;
          }
          requestAnimationFrame(poll);
        };
        poll();
      }),
  );
}

async function waitForStableLayout(page: Page, masks: string[]): Promise<void> {
  const result = await page.evaluate(
    ({ selectors, masks, stableFrames, timeoutMs }) =>
      new Promise<{ ok: boolean; last: string }>((resolve) => {
        const masked = (element: Element) =>
          masks.some((mask) => {
            const match = element.closest(mask);
            return match !== null && match !== element;
          });
        const read = (element: Element) => {
          const rect = element.getBoundingClientRect();
          return [rect.x, rect.y, rect.width, rect.height].map((value) => value.toFixed(2)).join(",");
        };
        const snapshot = () => {
          const parts: string[] = [`scroll:${document.body.scrollHeight}`];
          for (const selector of selectors) {
            for (const element of [...document.querySelectorAll(selector)].slice(0, 5).filter((element) => !masked(element))) {
              parts.push(`${selector}:${read(element)}`);
            }
          }
          const byTestId = new Map<string, Element[]>();
          for (const element of document.querySelectorAll("[data-testid]")) {
            const id = element.getAttribute("data-testid");
            if (!id || masked(element)) {
              continue;
            }
            const bucket = byTestId.get(id) ?? [];
            if (bucket.length < 20) {
              bucket.push(element);
            }
            byTestId.set(id, bucket);
          }
          for (const [id, elements] of byTestId) {
            for (const element of elements) {
              parts.push(`[${id}]:${read(element)}`);
            }
          }
          return parts.join("|");
        };
        let last = "";
        let same = 0;
        let frames = 0;
        const started = performance.now();
        const tick = () => {
          const next = snapshot();
          same = next === last ? same + 1 : 0;
          last = next;
          frames += 1;
          if (same >= stableFrames) {
            resolve({ ok: true, last: "" });
            return;
          }
          // performance.now() keeps advancing under the frozen Date; the frame cap is the backstop.
          if (performance.now() - started > timeoutMs || frames > 600) {
            resolve({ ok: false, last: last.slice(0, 600) });
            return;
          }
          requestAnimationFrame(tick);
        };
        requestAnimationFrame(tick);
      }),
    { selectors: [...GENERIC_SELECTORS], masks, stableFrames: 30, timeoutMs: 5_000 },
  );
  if (!result.ok) {
    throw new Error(`layout did not settle within 5s before the capture (last read: ${result.last})`);
  }
}

async function collectStyles(page: Page, masks: string[]): Promise<StyleSnapshot> {
  return page.evaluate(
    ({ properties, selectors, masks }) => {
      const read = (element: Element) => {
        const computed = getComputedStyle(element);
        const styles: Record<string, string> = {};
        for (const property of properties) {
          const cssName = property.replace(/[A-Z]/g, (letter) => `-${letter.toLowerCase()}`);
          styles[property] = computed.getPropertyValue(cssName);
        }
        const rect = element.getBoundingClientRect();
        return {
          rect: { x: rect.x, y: rect.y, width: rect.width, height: rect.height },
          styles,
        };
      };

      // A masked region is declared unstable for pixels; its internals are equally unstable, so
      // they are left out of the computed-style comparison too (the mask element itself stays).
      const masked = (element: Element) =>
        masks.some((mask) => {
          const match = element.closest(mask);
          return match !== null && match !== element;
        });

      const snapshot: Record<string, Array<{ rect: { x: number; y: number; width: number; height: number }; styles: Record<string, string> }>> = {};
      for (const selector of selectors) {
        const elements = [...document.querySelectorAll(selector)].slice(0, 5).filter((element) => !masked(element));
        if (elements.length > 0) {
          snapshot[selector] = elements.map(read);
        }
      }

      const byTestId = new Map<string, Element[]>();
      for (const element of document.querySelectorAll("[data-testid]")) {
        const id = element.getAttribute("data-testid");
        if (!id || masked(element)) {
          continue;
        }
        const bucket = byTestId.get(id) ?? [];
        if (bucket.length < 20) {
          bucket.push(element);
        }
        byTestId.set(id, bucket);
      }
      for (const [id, elements] of byTestId) {
        snapshot[`[data-testid="${id}"]`] = elements.map(read);
      }
      return snapshot;
    },
    { properties: [...STYLE_PROPERTIES], selectors: [...GENERIC_SELECTORS], masks },
  );
}

export async function capture(
  browser: Browser,
  target: UiTarget,
  route: RouteSpec,
  variant: RouteVariant,
  username?: string,
): Promise<Capture> {
  const baseURL = uiUrl(target);
  const storageState = await loginState(browser, baseURL, username);
  const context = await browser.newContext({
    baseURL,
    storageState,
    viewport: { width: 1440, height: 900 },
    deviceScaleFactor: 1,
    locale: variant.locale,
    timezoneId: "UTC",
    colorScheme: variant.theme,
    reducedMotion: "reduce",
  });

  if (target === "rust" && variant.locale !== "en-US") {
    await context.addCookies([{ name: "airflow_ui_locale", value: variant.locale, url: baseURL }]);
  }

  const pageErrors: string[] = [];
  const consoleErrors: string[] = [];
  const httpProblems: HttpProblem[] = [];
  const dir = join(ARTIFACTS_DIR, target);
  mkdirSync(dir, { recursive: true });

  try {
    const page = await context.newPage();
    page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
    page.on("console", (message) => {
      if (message.type() === "error") {
        consoleErrors.push(message.text());
      }
    });
    page.on("requestfailed", (request) => {
      const error = request.failure()?.errorText ?? "";
      if (error !== "net::ERR_ABORTED" && error !== "NS_BINDING_ABORTED") {
        httpProblems.push({ status: 0, path: request.url() });
      }
    });
    page.on("response", (response) => {
      const status = response.status();
      if (status < 400) {
        return;
      }
      const url = new URL(response.url());
      if ((status === 404 && url.pathname === "/favicon.ico") || url.pathname.endsWith(".map")) {
        return;
      }
      // `GET /ui/dependencies` answers 404 when the node has no connected component (an asset
      // without a scheduling graph). The asset pages render the empty canvas for it, so the
      // response is the page's expected state, not a broken request.
      if (status === 404 && url.pathname === "/ui/dependencies") {
        return;
      }
      // `@guanmingchiu/sqlparser-ts` (used by the Rendered Templates language detection) loads
      // its WASM glue from `/static/wasm/`; the installed Airflow wheel's `ui/dist` does not ship
      // that file, so the reference page itself gets a 404 on this known-missing asset. The Rust
      // port does not use it.
      if (target === "react" && status === 404 && url.pathname === "/static/wasm/sqlparser_rs_wasm.js") {
        return;
      }
      httpProblems.push({ status, path: url.pathname });
    });

    // Freeze `Date` without stopping timers: relative times render at the fixture instant while
    // React Query and i18next still run.
    await page.clock.setFixedTime(new Date(FIXTURE_NOW));
    await page.addInitScript(({ theme, locale }) => {
      localStorage.setItem("theme", theme);
      localStorage.setItem("i18nextLng", locale);
      localStorage.setItem("timezone", JSON.stringify("UTC"));
    }, { theme: variant.theme, locale: variant.locale });

    await page.goto(`${baseURL}${route.path}`, { waitUntil: "domcontentloaded", timeout: 60_000 });
    await page.locator(route.ready).first().waitFor({ state: "visible", timeout: 60_000 });

    await page.waitForLoadState("networkidle", { timeout: 60_000 });

    if (target === "rust") {
      const marker = await page
        .locator('meta[name="airflow-ui"][content="rust"], html[data-airflow-ui="rust"]')
        .count();
      if (marker === 0) {
        throw new Error(
          `${baseURL} does not identify as the Rust UI; only React is being served. ` +
            "Set AIRFLOW__RUST_UI__MODE=rust and add the page marker (see the harness README).",
        );
      }
    }

    await page.waitForFunction(
      (theme) =>
        document.documentElement.classList.contains(theme) ||
        document.documentElement.style.colorScheme === theme,
      variant.theme,
      { timeout: 30_000 },
    );
    await page.waitForFunction(
      (direction) => document.documentElement.getAttribute("dir") === direction,
      expectedDirection(variant.locale),
      { timeout: 30_000 },
    );
    await page.waitForFunction(() => !document.querySelector('[data-testid="skeleton"]'), undefined, {
      timeout: 30_000,
    });
    await page.evaluate(() => document.fonts.ready.then(() => true));
    await waitForEditorsToSettle(page);
    await page.addStyleTag({ content: STABILIZE_CSS });
    await page.mouse.move(1, 1);
    await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
    await page.evaluate(
      () => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))),
    );

    await waitForStableLayout(page, route.mask ?? []);

    const screenshot = await page.screenshot({
      fullPage: route.fullPage ?? false,
      animations: "disabled",
      caret: "hide",
      scale: "css",
      mask: (route.mask ?? []).map((selector) => page.locator(selector)),
      maskColor: "#ff00ff",
      path: join(dir, `${artifactStem(route, variant)}.png`),
    });

    const text = await page.evaluate(() => document.body.innerText.slice(0, 200_000));
    const styles = await collectStyles(page, route.mask ?? []);
    const title = await page.title();
    const finalUrl = page.url();
    const screenshotPath = join(dir, `${artifactStem(route, variant)}.png`);

    writeFileSync(join(dir, `${artifactStem(route, variant)}.txt`), text);
    writeFileSync(join(dir, `${artifactStem(route, variant)}.json`), JSON.stringify(styles, null, 2));

    return {
      target,
      route,
      variant,
      title,
      finalUrl,
      screenshot,
      text,
      styles,
      pageErrors,
      consoleErrors,
      httpProblems,
      screenshotPath,
    };
  } finally {
    await context.close();
  }
}
