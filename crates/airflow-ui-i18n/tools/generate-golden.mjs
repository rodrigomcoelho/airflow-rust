// Golden generator for the airflow-ui-i18n tests. This file is NOT part of the
// build: it is run once against upstream i18next and its output is committed as
// tests/golden/i18next.json.
//
// Usage (from the crate directory, installing i18next in a scratch directory):
//   scratch="$(mktemp -d)"
//   (cd "$scratch" && bun add i18next@26.5.12)
//   I18NEXT_ENTRY="$scratch/node_modules/i18next/dist/esm/i18next.js" \
//     bun tools/generate-golden.mjs .
//
// The crate path defaults to the directory two levels above this script.
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const crate = process.argv[2] ?? new URL("..", import.meta.url).pathname;
const locales = join(crate, "locales");
const output = join(crate, "tests", "golden", "i18next.json");

const i18next = await import(process.env.I18NEXT_ENTRY ?? "i18next");
const createInstance = i18next.createInstance ?? i18next.default.createInstance;

const supportedLanguages = [
  "en", "ar", "ca", "de", "el", "es", "fr", "he", "hi", "hu", "it",
  "ja", "ko", "nl", "pl", "pt", "ru", "th", "tr", "zh-CN", "zh-TW",
];
const namespaces = [
  "common", "dashboard", "dags", "admin", "browse",
  "assets", "components", "hitl", "dag", "tasks",
];

const resources = {};
for (const language of supportedLanguages) {
  resources[language] = {};
  for (const namespace of namespaces) {
    const file = join(locales, language, `${namespace}.json`);
    resources[language][namespace] = JSON.parse(await readFile(file, "utf8"));
  }
}

// Mirrors i18nBaseOptions from upstream i18n/config.ts. The undefined-count
// handler is the custom one the React UI installs.
const missingInterpolationHandler = (text, match, options) => {
  const expression = match?.[2] ?? match?.[1] ?? "";
  const name = expression.split(",")[0]?.trim() ?? "";
  return options !== undefined && Object.hasOwn(options, name) ? "" : match[0];
};

const instance = createInstance();
await instance.init({
  lng: "en",
  fallbackLng: "en",
  supportedLngs: supportedLanguages,
  defaultNS: "common",
  ns: namespaces,
  resources,
  initImmediate: false,
  interpolation: { escapeValue: false },
  missingInterpolationHandler,
});

const counts = [0, 1, 2, 3, 5, 11, 21, 101, 1234];

const cases = [];
const push = (name, key, namespace, options = {}) => {
  for (const language of supportedLanguages) {
    const { context, ...vars } = options;
    const args = { ...vars };
    if (context !== undefined) args.context = context;

    cases.push({
      name,
      language,
      namespace,
      key,
      vars: Object.entries(vars).map(([name, value]) => ({
        name,
        value: value === undefined ? null : value,
      })),
      context: context ?? null,
      expected: instance.getFixedT(language, namespace)(key, args),
    });
  }
};

push("plain", "allOperators", "common");
push("interpolation", "draining.tooltip", "dags", { dagDisplayName: "example_dag" });
push("state-reason", "taskInstance.stateReasonSummary.failed", "common", {
  tryNumber: 2,
  totalTries: 5,
});
push("nested-multi", "dagActions.delete.warning", "dags");

for (const count of counts) {
  push(`plural-task-count-${count}`, "graph.taskCount", "components", { count });
  push(`plural-asset-${count}`, "asset", "common", { count });
}
for (const count of [1, 2]) {
  push(`nested-plural-${count}`, "createdAssetEvent", "common", { count });
}
for (const count of [1, 1234]) {
  push(`nested-number-${count}`, "variables.delete.deleteVariable", "admin", { count });
}

push("number-grouping", "logs.search.matchCount", "dag", { current: 1234, total: 56789 });
push("number-zero", "logs.search.matchCount", "dag", { current: 0, total: 0 });
push("number-undefined", "logs.search.matchCount", "dag", { current: undefined, total: 5 });
push("fallback", "dagDetails.bundleVersion", "common");
push("missing", "does.not.exist", "dags");
push("missing-namespace", "nope:key", "common");

const plurals = [];
for (const language of supportedLanguages) {
  const rules = new Intl.PluralRules(language, { type: "cardinal" });
  for (const count of counts) {
    plurals.push({ language, count, category: rules.select(count) });
  }
}

const numbers = [];
for (const language of supportedLanguages) {
  const format = new Intl.NumberFormat(language);
  for (const value of counts) {
    numbers.push({ language, value, expected: format.format(value) });
  }
}

const golden = {
  generated_with: "i18next 26.5.12 and Intl.PluralRules/Intl.NumberFormat in a full-ICU runtime",
  method:
    "Upstream bundles loaded as i18next resources with the options from i18n/config.ts; " +
    "each case is evaluated with i18next.getFixedT(language, namespace). Do not hand-edit.",
  cases,
  plurals,
  numbers,
};

await writeFile(output, `${JSON.stringify(golden, null, 2)}\n`);
console.log(`wrote ${cases.length} cases to ${output}`);
