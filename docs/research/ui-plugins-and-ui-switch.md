# Plugin compatibility and the React/Rust UI switch

Research for the Dioxus rewrite of the Airflow UI. No code changes; sources are primary only.

**Versions checked (2026-12-04)**

- Apache Airflow **3.4.0**, upstream checkout at tag `3.4.0`, commit `619a787ac81e8b7c8a9102fc78e3f0b00625d04e`
  (`apache/airflow@3.4.0`).
- Airflow UI `package.json`: React `^19.3.1`, React DOM `^19.3.1`, Chakra UI `~3.37.0`,
  Emotion `^11.14.0`, Vite `^8.3.5` (`airflow-core/src/airflow/ui/package.json`).
- Dioxus **0.7.10** is the latest stable (2026-07-30); `dioxus-cli` 0.7.11. `0.8.0-alpha.4`
  (2026-11-27) is a pre-release and is not used here (crates.io API for `dioxus`, `dioxus-cli`).
- This repo at `d869477` (v0.1.0).

## Bottom line

1. **With the default `[api] base_url` (unset), the 3.4.0 UI lives at `/`, not under `/ui`.**
   `/ui/*` is the UI-API namespace (`ui_router = AirflowRouter(prefix="/ui")`), and the React app's
   router `basename` is whatever `<base href>` says, which the server fills with
   `request.base_url.path` — the `[api] base_url` path, `/` by default. The repo's `/ui` route
   serves the shell bytes, but with `<base href="/">` the React router sees `/ui/...` and only
   matches its `*` error page. The harness compares bytes, so this is invisible today. The switch
   must be implemented on the **root catch-all**, not on `/ui`.
2. Keeping plugin compatibility is mostly about **not reimplementing the React plugin host**. The
   highest-parity, least-code plan is: ported routes are Dioxus; every other path (unported
   routes, all plugin pages, plugin FastAPI apps, `/pluginsv2`) keeps proxying to the reference
   Python app. That preserves every plugin kind with zero code, including the legacy FAB app.
3. A **minimal React host island** is still required for the places where a plugin renders
   *inside* a Dioxus page: `react_apps` with `destination` `base`, `dashboard`, `dag_overview`,
   `task_overview`, and React `ui_actions`. A full-page `react_apps`/external view can stay on the
   React fallback.
4. The switch is a dedicated, upstream-inert config section: `[rust_ui] mode = react|rust`, env
   `AIRFLOW__RUST_UI__MODE`, default **`react`** during migration. Unknown sections/keys are
   tolerated and readable through `conf.get`, but a dedicated section avoids any collision with
   upstream's inventory.
5. The Dioxus app cannot use its default `/assets` directory at the root: Airflow already has a
   first-class `/assets` page (and `/ui/assets` is the UI API). Its built assets need a whitelist
   route (serve only files present in the Dioxus build manifest, otherwise fall through), and
   server functions must not use Dioxus's default `/api` endpoint (Airflow owns `/api/v2`).

---

## 1. How the 3.4.0 UI loads plugin UIs

### 1.1 Discovery and routing

- Plugins are Python classes (`AirflowPlugin`) loaded from the plugin folder/providers. The React
  UI gets them from `GET /api/v2/plugins` (public API; `routes/public/plugins.py:33-62`), which
  requires the FAB `Plugins` view (`requires_access_view(AccessView.PLUGINS)`); a Viewer gets 403
  (verified in this repo by `harness/api/plugins.sh`). A plugin the schema cannot validate is
  skipped, not fatal (`plugins.py:56-62`).
- The response contains `external_views`, `react_apps`, `ui_actions`, `appbuilder_views`,
  `appbuilder_menu_items`, plus macros/links (`datamodels/plugins.py`; generated types in
  `ui/openapi-gen/requests/types.gen.ts`).
- The list is paginated: `fallback_page_limit=50`, `maximum_page_limit=100`
  (`airflow-core/src/airflow/config_templates/config.yml` defaults; validated in
  `routes/public/plugins.py`). The React UI's nav/tabs/actions call it **without** `limit` and
  ignore `total_entries`, so a deployment with more than 50 plugins silently loses entries. A
  faithful host mirrors that; a better host asks for `limit=100` (or pages) and documents the
  divergence.
- `react_apps` destinations: `nav`, `dag`, `dag_run`, `task`, `task_instance`, `asset`, `base`,
  plus inline page slots `dashboard`, `dag_overview`, `task_overview`
  (`shared/plugins_manager/plugins_manager.py:89-121`; docs
  <https://airflow.apache.org/docs/apache-airflow/3.4.0/administration-and-deployment/plugins.html>).
- Plugin pages are **routes**, not just components: `pluginRoute = { path: "plugin/:page/*",
  element: <ExternalView /> }` is mounted at the root and nested under `dags/:dagId`,
  `dags/:dagId/runs/:runId`, `dags/:dagId/tasks/:taskId`, task-instance and asset layouts
  (`ui/src/router.tsx:83-86, 154, 207, 239, 255, 286, 302`). So the URL of a Dag plugin tab is
  `/dags/<dagId>/plugin/<url_route>`, and the Dag header/tabs stay visible.

### 1.2 `react_apps`: the bundle contract

The host loads a React app by dynamic import and a global registration slot (`ReactPlugin.tsx`):

```ts
// ReactPlugin.tsx:55-90
(globalThis as Record<string, unknown>).AirflowPlugin = undefined;
import(new URL(reactApp.bundle_url, document.baseURI).href).then(() => {
  let component = globalThis[reactApp.name] ?? globalThis.AirflowPlugin;
  if (typeof component !== "function") throw new TypeError(...);
  globalThis[reactApp.name] = component;
  return { default: component };
})
```

Consequences a host must reproduce:

- **Globals are read at import time.** The official bootstrap builds a UMD library named
  `AirflowPlugin` with externals `react`, `react-dom`, `react-router-dom`, `react/jsx-runtime`,
  mapped to globals `React`, `ReactDOM`, `ReactRouterDOM`, `ReactJSXRuntime`
  (`dev/react-plugin-tools/react_plugin_template/vite.config.ts`). If a global is missing when the
  UMD factory runs, the bundle sees `undefined` and fails.
- The 3.4.0 host publishes exactly these globals before rendering anything:
  `React`, `ReactDOM`, `ReactJSXRuntime`, `ReactRouterDOM`, `ChakraUI`, `EmotionReact`
  (`ui/src/main.tsx:48-55`). `ChakraUI`/`EmotionReact` matter for plugins that externalise them:
  the HITL Review plugin does (`providers/common/ai/src/airflow/providers/common/ai/plugins/www/vite.config.ts`),
  while the bootstrap template bundles its own Chakra and Emotion but reads the host's Chakra
  *system*.
- **Theme:** the host builds a Chakra `system` from the `theme` field of `GET /ui/config` and
  publishes it as `globalThis.ChakraUISystem` (`ui/src/context/ChakraCustomProvider.tsx:27-40`;
  `ui/src/theme.ts:482-529`; `routes/ui/config.py:63`). Plugin components that wrap themselves in
  `ChakraProvider value={globalThis.ChakraUISystem}` (bootstrap template and HITL both do) inherit
  the Airflow theme. No `ChakraUISystem` means the plugin falls back to its own default system and
  looks different.
- **Base path:** the URL is resolved against `document.baseURI`. The server puts
  `backend_server_base_url` (= `request.base_url.path`, the deployment root) into
  `<base href="...">` (`core_api/app.py:226-236`; `ui/index.html:5`). Relative `bundle_url`s work
  under a path prefix; a leading `/` opts out (documented in
  <https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/custom-action-plugin.html>,
  "Serving a bundle from your own plugin"). The HITL plugin also reads `<base>` for its own API
  prefix (`.../plugins/www/src/api.ts`).
- **Props:** `ReactPlugin` resolves route params (`assetId`, `dagId`, `mapIndex`, `runId`,
  `taskId`) and passes the full API records it finds in the query cache: `asset`, `assetUri`,
  `dag` (`DAGDetailsResponse`), `dagRun`, `taskInstance` (mapped instance), plus the string ids
  (`ReactPlugin.tsx:92-160`; documented in
  <https://airflow.apache.org/docs/apache-airflow/3.4.0/administration-and-deployment/plugins.html>,
  "React app context props"). It does **not** filter by destination: a `base` app mounted on a Dag
  route receives `dagId`/`dag` too (the docs' "undefined on base/dashboard" is only true when the
  route has no such params).
- **Failure:** a bundle that fails to import renders `null` and logs to the console; the page is
  not replaced (`ReactPlugin.tsx:80-89`). Actions add an error boundary that also swallows render
  errors (`components/PluginActions/PluginActionBoundary.tsx`).

### 1.3 `external_views` / iframes

- An external view with `url_route` renders a sandboxed iframe at `/plugin/<url_route>` (or nested
  under the entity route). Without `url_route` it is a link/nav item only.
- Sandbox flags are intentionally permissive:
  `allow-scripts allow-same-origin allow-forms allow-downloads`
  (`ExternalView.tsx:70-79`), justified in the code by plugin content being part of the
  deployment, not user content. (`allow-same-origin` + `allow-scripts` is not isolation against
  same-origin plugin content; see §3.8.)
- Nav iframes are deep-linkable: the path after `/plugin/<page>/` is mirrored into the address bar
  and back (`hooks/useIframeUrlSync.ts`; `Iframe.tsx`). Embedded/context iframes are not synced.
- `href` tokens are `{DAG_ID}`, `{RUN_ID}`, `{TASK_ID}`, `{MAP_INDEX}`, `{REGION_ID}`,
  `{REGION_INDEX}`, `{ASSET_ID}`, `{ASSET_URI}`; a token with no value is left verbatim so a
  half-resolved URL fails visibly (`utils/pluginTemplate.ts`).
- The `url_route` fallback is `view.url_route ?? view.name.toLowerCase().replace(" ", "-")`.
  JavaScript's `String.replace` with a string replaces only the **first** space: `"My Fancy View"`
  becomes `"my-fancy view"`, not `"my-fancy-view"` (`ExternalView.tsx:39-52`).

### 1.4 `ui_actions`

- Only `dag`, `dag_run`, `task_instance` destinations
  (`plugins_manager.py:359-410`; `datamodels/plugins.py`). An action is validated at plugin load:
  unknown keys are rejected, React action names cannot be blank or `AirflowPlugin`, and a React
  action name may not collide with another React component (a `react_apps` entry keeps the name).
- Actions render in the trailing cell of the entity's table rows, its card (Dags list card view),
  and the header action row (`components/PluginActions/*`; docs
  <https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/custom-action-plugin.html>).
- `link` actions interpolate `{DAG_ID}`/`{RUN_ID}`/`{TASK_ID}`/`{MAP_INDEX}` (and region tokens in
  3.4.0), run the result through `getSafeExternalUrl` (same-origin or `http`/`https`/`mailto` only),
  and open a new tab with an external badge unless the URL is a known Airflow UI route
  (`PluginLinkAction.tsx`; `utils/links.ts:118-161, 290-330`).
- `react` actions render only the trigger button; the component mounts on first click, stays
  mounted, and receives `open`, `onClose`, `triggerRef` plus the entity props. The trigger is an
  Airflow-owned `IconButton` (`PluginReactAction.tsx`; docs above).
- Component props come from the **entity whose button was clicked**, not the page URL. On a table
  row, the record is the row: `dag` for a Dags-list row (only `dagId`, the full details are
  `undefined` there), `dagRun`, or `taskInstance` (`PluginActions/pluginActionContext.ts`).
- `applies_to` is display gating only; it is evaluated client-side and the docs explicitly warn it
  is not authorization (`custom-action-plugin.html`, "Security"). The same is true for views.

### 1.5 AppBuilder / legacy FAB

- `init_flask_plugins` mounts the FAB Flask app at `/pluginsv2` via `WSGIMiddleware` when any
  `appbuilder_views`, `appbuilder_menu_items` or `flask_blueprints` exist; without the FAB provider
  the API server refuses to start (`core_api/app.py:239-268`).
- The React nav shows a single "Legacy FAB views" entry when at least one `appbuilder_views` entry
  has a non-empty `name` (`Nav.tsx:119-140`), and `ExternalView` special-cases
  `page === "legacy-fab-views"` to an iframe of `/pluginsv2/` (`ExternalView.tsx:39-46`). The
  individual old menu items are rendered by the FAB app itself; the React UI does not enumerate
  `appbuilder_menu_items`.

### 1.6 i18n

- 21 locales are listed in `ui/src/i18n/config.ts:22-45` (`en, ar, ca, de, el, es, fr, he, hi, hu,
  it, ja, ko, nl, pl, pt, ru, th, tr, zh-CN, zh-TW`) and loaded from
  `/static/i18n/locales/{{lng}}/{{ns}}.json` with the Airflow version as cache buster
  (`config.ts:150-190`).
- Plugin `ui_translations` are merged server-side into those JSON routes, plus
  `/static/i18n/languages.json`; these routes are registered **before** the static mount
  (`core_api/app.py:53-130`). In this repo they deliberately stay on the Python fallback
  (`crates/airflow-api-server/src/units/airflow_ui.rs`, `dynamic_translation_path`).

### 1.7 Upstream docs for plugin authors at 3.4.0

- Plugins and all contribution types: <https://airflow.apache.org/docs/apache-airflow/3.4.0/administration-and-deployment/plugins.html>
- React apps, bootstrap tool, UMD/externals, MIME for `.cjs`: <https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/custom-view-plugin.html>
- UI actions, React action contract, naming rules: <https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/custom-action-plugin.html>
- Config/env precedence: <https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/set-config.html>

The docs mark the React integration **experimental** and say interfaces may change; the bootstrap
tool is the supported way to build a bundle.

---

## 2. The host contract, stated as requirements

A host that wants a plugin bundle to run unchanged must provide all of the following, at the
moment the bundle is imported:

| Requirement | Why | Source |
|---|---|---|
| `globalThis.React`, `ReactDOM`, `ReactJSXRuntime`, `ReactRouterDOM` | UMD externals of the bootstrap output; read at factory time | `main.tsx:48-55`; bootstrap `vite.config.ts` |
| `globalThis.ChakraUI`, `EmotionReact` | externals of plugins such as HITL | HITL `www/vite.config.ts` |
| `globalThis.ChakraUISystem` | plugin `ChakraProvider value={...}` uses the host theme | `ChakraCustomProvider.tsx:37`; HITL `main.tsx` |
| `<base href="<deployment root>">` | `new URL(bundle_url, document.baseURI)`; HITL API base | `ReactPlugin.tsx:62`; `index.html:5`; `api.ts` |
| A same-origin document with the session cookie | plugin fetch/axios calls expect the UI session | `main.tsx:84-100`; HITL `api.ts` |
| React route params turned into `PluginProps` | plugins read `dagId`, `runId`, `taskId`, records | `ReactPlugin.tsx:92-160` |
| A registration slot (`globalThis[name]` or `AirflowPlugin`), cleared before import | the UMD bundle assigns a global, not an export | `ReactPlugin.tsx:55-90` |
| A working `ReactRouterDOM` context | bootstrap externalises `react-router-dom`; action/link components call `useLocation` | bootstrap `vite.config.ts`; `PluginLinkAction.tsx` |

What the host does **not** provide, and plugins must not expect:

- **No i18next instance / translation function.** Plugin bundles bundle their own i18n if needed.
  `ui_translations` is a host-level translation contribution only.
- **No auth token global.** The React UI talks to the API with the same-origin session cookie; no
  `Authorization` header is injected (`main.tsx:84-100`). `/ui/auth/token` exists for API/CLI
  callers, but the UI does not hand tokens to plugin code. A plugin that needs a bearer token must
  call `/ui/auth/token` itself (same cookie) or bring its own auth.
- **No sandbox.** `react_apps` run in the page's main world with full DOM/cookie access. This is
  upstream's trust model; see §3.8.

---

## 3. What the Dioxus UI must provide, per plugin kind

### 3.1 Whole-route plugin pages (`react_apps` with `nav`/`dag`/… and `url_route`, external views)

**Recommendation: keep these on the React fallback. Do nothing.** The path
`/plugin/<route>` (or `/dags/<id>/plugin/<route>`, …) is not a Dioxus route; the front door proxies
it to the reference app, which boots the same React UI, loads the bundle, resolves props and
renders the plugin tab inside the same Dag/Run/Task layout. Zero reimplementation, exact parity.

Trade-off: crossing from a Dioxus page to a plugin tab is a full document load, and the user then
stays in the React app until the next full load (two SPAs cannot share one document). This is
inherent to route-by-route migration, not specific to plugins.

The alternative — a Dioxus page that mounts the plugin itself — needs a React island anyway and
must reproduce the page-level `ExternalView` lookup (including the `url_route` fallback, the 404
page, the iframe URL sync, and the `legacy-fab-views` special case). It buys only "no reload".
Defer it; port external views natively later if the reload matters (an external view is just an
iframe, §3.4).

### 3.2 Inline `react_apps` (`base`, `dashboard`, `dag_overview`, `task_overview`)

These are rendered *inside* a page (`BaseLayout.tsx:120-130`; `Dashboard.tsx:159-161`;
`Dag/Overview/Overview.tsx:109-111`; `Task/Overview/Overview.tsx:89-91`). An iframe is a poor fit:
the component is expected to participate in the page's flex layout (plugins position themselves
with CSS `order`), use Chakra portals/dialogs anchored to page elements, and inherit the theme.
A React host island is the only faithful option.

The island mounts one component per slot with the same props `ReactPlugin` would pass. It must be
loaded lazily (only when the page actually has a matching plugin) and must render nothing on the
server: SSR and the first client render produce an empty slot; the mount happens in a `use_effect`,
which Dioxus documents as running after hydration and as the correct place for client-only data
(<https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr>, "Hydration Errors" and "Client Only
Data with Effects").

### 3.3 `ui_actions`

- **Link actions: native Rust.** Templating (`pluginTemplate.ts`), `getSafeExternalUrl`
  (`links.ts:118-161`), internal-vs-external classification, `target="_blank"` +
  `rel="noopener noreferrer"`, external badge, and the `applies_to` filter are pure data/DOM.
- **React actions: React island, lazily.** The simplest faithful shape is: Dioxus renders the
  trigger button (so no React root exists until the user clicks), and on click calls the island to
  mount the plugin surface. The island owns `open` state, passes `triggerRef = { current: element
  }`, keeps the component mounted after `onClose` (as upstream does), and unmounts when the page
  is left. This avoids one React root per row on tables.
- If exact Chakra `IconButton` styling of the trigger matters more than cost, let the island render
  the button too (one root per React action). That is upstream's structure but heavier. Start with
  the native trigger.

`applies_to` evaluation is a significant piece of pure logic and must be ported faithfully
(`utils/pluginAppliesTo.ts`):

- Values are OR within a path and AND across paths.
- A path is rooted at the destination's entity unless its first segment names a related record
  (`dag.*`, `dag_run.*`, `task.*`, `task_instance.*`, `asset.*`); a missing root makes the path
  *skipped*, not false.
- Traversing an array fans out; only string/bool/number leaves are comparable.
- A misspelt field is indistinguishable at match time and widens the scope; the Python loader
  tries to catch it at load time (`plugins_manager.py:414-523`).
- Scoped views are withheld while the needed records load (`isAppliesToPending`), to avoid a
  flicker.
- The context is richer than the page records: `dag` is the `DAGResponse` (not details), `task` is
  the task definition at the task instance's `dag_version.version_number`, and
  `groupId` is skipped (`hooks/usePluginAppliesToContext.ts`). A naive "use what the page has"
  port will evaluate the wrong record or show a view too early.
- For table rows, the row record wins for its entity; the route's Dag wins when it is the same Dag
  (`mergeAppliesToContext`).

### 3.4 `external_views` (links and iframe tabs)

A native Dioxus iframe is genuinely small and is the one plugin kind where the React path can be
reproduced cheaply:

- Render an `<iframe sandbox="allow-scripts allow-same-origin allow-forms allow-downloads">` with
  `src` after token substitution and the absolute-URL normalization (`ExternalView.tsx:70-79`;
  `Iframe.tsx`).
- For nav views, port `useIframeUrlSync`: mirror the framed page's same-origin path under
  `/plugin/<page>/...`, update the address bar with `history.replaceState`, and deep-link on load;
  reject off-origin paths.
- For entity-destination views, keep the placeholder-substituted `src` and do not sync.
- The same page handles `legacy-fab-views` by framing `/pluginsv2/`.

Recommendation: phase 1 can leave all external views on the React fallback; phase 2 ports them
natively because the surface is small. If a deployment's plugin tabs are mostly iframes, porting
them removes the reload for the common case.

### 3.5 Legacy FAB

No Rust work is needed beyond not intercepting `/pluginsv2`: it is a WSGI app mounted by the
reference Python server, and the front door already proxies unknown prefixes. A Dioxus nav entry
should be shown when `appbuilder_views` has a named entry, linking to
`/plugin/legacy-fab-views`, which stays on the React fallback (or becomes a native iframe page
later).

### 3.6 Translations

Keep `/static/i18n/languages.json` and `/static/i18n/locales/*` on the Python fallback exactly as
today (`airflow_ui.rs`, `dynamic_translation_path`). The Dioxus UI should load the same 21 locale
JSON files and the plugin language list; then `ui_translations` keeps working in both modes without
the Rust side knowing the merge algorithm. Do not expose i18next to plugin bundles — upstream
doesn't.

### 3.7 The minimal React host island (concrete design)

One small ES module, built once from source pinned to the 3.4.0 versions, served at a fixed path
(e.g. `/ui/_islands/plugin-host.js`, embedded in the Rust binary or served from the Dioxus build).
It is loaded with a dynamic `import()` only when the page has at least one plugin contribution.

API (all data JSON-serializable):

```ts
mountView(el, { bundleUrl, name, props, theme }) -> handle
openAction({ id, bundleUrl, name, props, triggerEl, theme }) -> void
closeAction(id) -> void
unmount(handle) -> void
```

Responsibilities:

1. Import React/ReactDOM/JSX runtime/ReactRouterDOM/Chakra/Emotion; publish the six globals
   **before** importing any plugin bundle (`main.tsx:48-55`).
2. Build the Chakra system from the `theme` JSON with the same `createTheme` code
   (`theme.ts:482-529`) and publish `ChakraUISystem` (or pass it to `ChakraProvider`).
3. Load plugin bundles with the same `new URL(bundle_url, document.baseURI)` + `AirflowPlugin`
   slot logic; cache the component by bundle URL (the browser will not re-execute a module, so
   the cache is required, not an optimization).
4. Wrap the component in a `ChakraProvider value={system}`; for actions, also wrap in a Router
   (see traps) and an error boundary; keep the action component mounted after `onClose`.
5. On unmount, `root.unmount()` and drop the handle; on page change, unmount every root.

This island is *only* for components mounted inside a Dioxus page. Whole-route plugin pages never
touch it. Pin its React/Chakra/Emotion versions and its copy of `theme.ts` to the 3.4.0 UI, and
rebuild it whenever those change; otherwise plugin surfaces drift from the host. The copied
upstream files are Apache-2.0, so keep the license/NOTICE.

### 3.8 Security

- **Trust model unchanged.** UI plugins are deployment code, installed by whoever runs Airflow
  (<https://airflow.apache.org/docs/apache-airflow/3.4.0/security/security_model.html>, "Allowing
  Dag authors to execute selected code…"). A `react_apps` bundle runs in the page's origin with
  full DOM, cookie and API access. An island does not and cannot sandbox it. Only an iframe would,
  and that breaks the component/layout contract. Do not pretend the island adds isolation.
- **`bundle_url` is trusted input.** It comes from `GET /api/v2/plugins` (permission-gated) and is
  imported as script. Never derive it from a URL parameter or a database row a DAG author controls.
- **`href` is untrusted-ish.** Link actions interpolate DAG/task identifiers into the URL; run the
  result through `getSafeExternalUrl` (same-origin or `http(s)`/`mailto`) and use `noopener
  noreferrer` for new tabs. This is upstream behavior and must be preserved.
- **`applies_to` is not authorization.** A hidden button is still callable; the docs say so
  explicitly. The plugin's own API must authenticate/authorize.
- **Plugin FastAPI apps are not authenticated by core.** The docs warn each route is reachable
  anonymously unless the plugin authenticates it (`plugins.html`, "External Views"/warning). The
  front door must not add or remove that boundary.
- **Iframes:** keep the upstream sandbox flags unless deliberately diverging; `allow-same-origin`
  plus `allow-scripts` lets a same-origin framed page reach the parent, which is accepted because
  plugin content is trusted. Do not frame arbitrary URLs from user input.
- **No CSP today.** Adding one later must allow the plugin bundle URLs and their inline styles/
  scripts, or plugins break.

---

## 4. The setup-time UI switch

### 4.1 How upstream configuration behaves

- Format: INI in `$AIRFLOW_CONFIG` / `$AIRFLOW_HOME/airflow.cfg`; env override
  `AIRFLOW__{SECTION}__{KEY}` (double underscores; dots in section names become underscores)
  (<https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/set-config.html>).
- Lookup order in the real parser: env → `airflow.cfg` → `key_cmd` → secrets → defaults →
  provider fallbacks (`shared/configuration/src/airflow_shared/configuration/parser.py:304-324`;
  this repo's ADR-012 records the same env→cfg order).
- **Unknown keys are tolerated and readable.** `_get_env_var_option` builds the name and returns
  `os.environ[name]` with no inventory check (`parser.py:1138-1160`);
  `_get_option_from_config_file` uses `has_option(section, key)` (`parser.py:1212-1235`); `get`
  only reads what the caller asks for (`parser.py:1420-1466`). An unknown section in the file is
  therefore inert to upstream code that never asks for it, and `conf.get("rust_ui","mode")` would
  read it if someone did.
- The generated `airflow.cfg` is only written when the file does not exist
  (`airflow-core/src/airflow/configuration.py:600-649`); an existing `[rust_ui]` section is
  preserved. `airflow config list` prints the current config (including file sections), so a
  `[rust_ui]` section placed in the file would appear in Python's `config list` output; the Rust
  `config list` is a static 3.4.0 port (`crates/airflow-config/src/port.rs:22`) and would not show
  it. This is a reason to prefer the environment variable.
- This repo's `airflow-config` crate already reads env for any section/key first, then the cfg
  map (any section), then defaults (known only) (`crates/airflow-config/src/port.rs`,
  `get`/`env_name`). So `get("rust_ui","mode")` works from `.env`/compose with no new plumbing.

### 4.2 Proposed key

```ini
[rust_ui]
# react = serve the 3.4.0 React UI (default during migration)
# rust  = serve the Rust UI; routes not yet ported fall back to the React UI
mode = react
```

Environment form: **`AIRFLOW__RUST_UI__MODE=react|rust`**.

Why this shape:

- A dedicated section cannot collide with any current or future upstream option; `[api]` already
  has a large inventory and `ui`/`mode` could be taken later.
- The `AIRFLOW__` env form is already how every other deployment knob works, so compose/`.env`
  can carry it with no new mechanism. The Rust binaries read the same env.
- Values are lowercase, explicit, and easy to validate. Unknown/missing → `react` (fail safe) with
  a startup warning; a typo must not take the UI down.
- Do not name it `RUST_UI_MODE`: repo-internal `RUST_*` vars are not part of Airflow config and
  cannot live in `airflow.cfg`.

### 4.3 How compose / `.env` / README expose it

- `.env` (quick start and build-from-source):
  `AIRFLOW__RUST_UI__MODE=react`
- `docker-compose.yaml`, in `&rust-common-env` (so the value is explicit and documented even though
  `env_file` already passes it):
  `AIRFLOW__RUST_UI__MODE: ${AIRFLOW__RUST_UI__MODE:-react}`
- `scripts/quickstart.sh`, when writing `.env`:
  `AIRFLOW__RUST_UI__MODE=${AIRFLOW__RUST_UI__MODE:-react}`
  This lets `AIRFLOW__RUST_UI__MODE=rust bash scripts/quickstart.sh` work in CI or by hand.
- README: a short "UI choice" subsection under "Access the UI":
  - `react` (default): the 3.4.0 UI, byte-for-byte the reference.
  - `rust`: the Rust UI; unported routes and plugin pages show the React UI.
  - change the `.env` line and restart `airflow-apiserver` (`docker compose up -d airflow-apiserver`);
    the init service does not need to rerun.
- ADR-107 (next number) should supersede the "v1 doesn't build a UI" consequence of ADR-022 and
  record: the switch key, the default, the root-vs-`/ui` decision, the React fallback boundary,
  and the plugin-host island.
- **The image must ship both artifacts** (the React dist and the Dioxus WASM/JS), because the
  choice is made at setup time. Budget for the extra build stage and image size; if that is
  unacceptable, publish two image tags (`:X.Y.Z` and `:X.Y.Z-rust`) and make the choice an image
  choice instead of a config key.

### 4.4 What the api-server does today

- `crates/airflow-api-server/src/main.rs` builds one axum router and starts the reference Python
  app on a private port (`original::Original`).
- `units/mod.rs` registers `/ui`, `/ui/{*path}`, `/static/{*path}`, the UI-API paths, `/api/v2/*`,
  auth, etc.; anything unmatched hits the final `.fallback(original::proxy)` (`units/mod.rs:70-72,
  292`). So **`/` and every SPA route are served by the Python reference today**, not by Rust.
- `airflow_ui.rs` serves `/ui` (shell) and `/static` (files) from `RUST_UI_DIST`; it renders the
  index template (base URL + the preload loop) and leaves the i18n merge routes on the fallback.
  The current `render_index` **removes** the `preload_bundle_urls` loop
  (`airflow_ui.rs:81-98`), so a `base` React plugin is not preloaded today; ADR-065 leaves this
  open.
- `/api/v2/plugins` is already native through `scripts/metadata_child.py` (ADR-100) except in
  multi-team mode, which proxies. So the plugin list is available to a Rust UI without Python
  request-per-page.
- `docker-compose.yaml` sets `RUST_UI_DIST=/opt/airflow/ui-dist`; the Dockerfile symlinks that to
  the Python package's `airflow/ui/dist` (`Dockerfile:28-40`).

### 4.5 Routing per mode (the important correction: root, not `/ui`)

`/ui/*` is the UI-API namespace (`ui_router = AirflowRouter(prefix="/ui")`,
`core_api/routes/ui/__init__.py:43`). The SPA is the *last* catch-all, `@app.get("/{rest:path}")`
(`core_api/app.py:226-236`). The React router's `basename` is `<base href>` →
`request.base_url.path` → the `[api] base_url` path, `/` by default (`router.tsx:333-336`;
Starlette `Request.base_url` uses root_path, `starlette/requests.py:107-121`). The README and
quickstart open `http://localhost:8080/` (`README.md:108`, `scripts/quickstart.sh:114`).

Therefore:

```
react mode:  (today)
  /api/* /auth/* /execution/* /pluginsv2/* /static/* /ui/*   -> existing native/proxy routes
  everything else (/, /dags/..., /assets, /plugin/...)         -> final fallback -> Python
                                                               (Python serves the React SPA)

rust mode:
  /api/* /auth/* /execution/* /pluginsv2/* /static/* /ui/*   -> unchanged
  /ui/_server/*                                             -> Dioxus server functions
  /assets/<file>                                            -> Dioxus asset, only if in the build
                                                               manifest; otherwise fall through
  everything else:
      if Route::from_str(path) matches a ported Dioxus route -> Dioxus SSR
      else                                                   -> proxy to Python (React SPA,
                                                                 plugin pages, plugin FastAPI
                                                                 apps, legacy FAB)
```

Why proxy the fallback instead of serving the React `index.html` from Rust:

- Plugin FastAPI apps can be mounted at **arbitrary prefixes** (`fastapi_apps[].url_prefix`);
  the front door cannot distinguish `/inspect/...` (a plugin API) from a UI path without asking
  the plugin metadata. The proxy already gets this right today.
- `/pluginsv2` and auth/redirect behavior are Python concerns; do not duplicate them.
- The React SPA's HTML is already served by Python today; keeping that boundary means "unported
  routes keep the React UI" literally, with zero risk.
- A later step (drop the Python UI) can take over the root fallback: serve the React dist
  `index.html` from Rust for unported routes and keep a `plugin_prefixes` list from
  `/api/v2/plugins` to proxy plugin FastAPI apps first. That is a separate ADR.

Guard the root fallback: only intercept `GET`/`HEAD`, and only for paths that do **not** start
with `/api`, `/auth`, `/execution`, `/pluginsv2`, `/static`, `/ui`, `/health`, `/docs`, `/redoc`
or `/openapi.json` (the same reserved-prefix logic upstream uses, `api_fastapi/app.py:68`, plus the
FastAPI docs/OpenAPI routes). Anything else proxies. This keeps unknown `/api/*` returning JSON
404s instead of the UI, and keeps `/docs` working.

`Route::from_str` comes from the derived `Routable` enum
(`dioxus-router 0.7.10`, `packages/router/src/routable.rs:730: pub trait Routable: FromStr<...>`),
and is the single source of truth for "is this path ported?". Do **not** add a Dioxus catch-all
route; if the enum has no catch-all, plugin paths (`/plugin/...`, `/dags/<id>/plugin/...`) and
unported pages simply fail to parse and fall through to the React app. Strip the query string and
normalize a trailing slash before parsing; a path that fails to parse is always a safe fallback to
React.

`dioxus_server::render_handler` is public and takes `State<FullstackState>` + a request
(`dioxus-server 0.7.10 src/server.rs`, `pub async fn render_handler`), so the front door can call
it directly for a ported path without nesting the whole Dioxus router (which would collide with
the existing `/ui/{*path}` and root routes). Keep one `FullstackState` at startup and clone it per
request. Server functions are the only piece that needs their own router/service; their paths are
already absolute (`/ui/_server/...`).

**Sticky mode.** Once a document is the React app, internal React navigation stays in React, even
for a route Dioxus has ported, until a full page load. Conversely, a Dioxus page must use a plain
`<a href>` (not a Dioxus `Link`) for plugin/unported targets so the browser performs a full load.
This is unavoidable with two SPAs on the same URLs; document it as the migration behavior.

**`/ui` shell alias.** The existing `/ui` and `/ui/{*path}` routes can stay exactly as they are in
both modes (they are what `harness/api/ui.sh` compares). With `<base href="/">`, a browser opened
at `/ui/` matches only React's `*` ErrorPage; do not advertise `/ui` as the UI URL. If you want the
alias to work, redirect `/ui` → `/` (a harness change), not part of this switch.

### 4.6 Default and rollout

- **Default `react`.** The switch exists from the first Rust UI release, but deployments keep the
  reference UI unless they opt in.
- Enable `rust` for the first users only after: (a) the first route package is ported; (b) the
  plugin island works for `base`/`dashboard`/`dag_overview`/`task_overview` and React actions;
  (c) whole-route plugin pages are verified on the proxy fallback; (d) the plugin parity fixture
  (HITL + a bootstrap sample + an Airflow 2 legacy FAB view) passes.
- At route parity, flip the default to `rust` in a release note; keep `react` as the escape hatch
  (the requirement says the end user chooses at setup time, so keep both values indefinitely unless
  the maintainer decides otherwise).

---

## 5. Semantic traps (checklist for the implementer)

1. **UI is at `/`, not `/ui`.** `/ui` is the API; the React `basename` is the deployment root.
   The repo's `/ui` shell alias is not a working SPA entry after hydration.
2. **`/assets` collision.** Dioxus builds assets under `assets/`
   (`dioxus-cli` v0.7.10 `packages/cli/src/build/builder.rs:924`; Manganis
   `Asset::resolve` → `<base>/assets/`, `manganis-core/src/asset.rs`), and Airflow's `/assets`
   page is a UI route. Serve Dioxus assets only for exact manifest filenames, otherwise fall
   through. Do not mount a generic static directory at `/assets`. Serve `.wasm` as
   `application/wasm`, `.js`/`.mjs` as JavaScript, and `.cjs` as JavaScript too — the upstream
   HITL plugin has to call `mimetypes.add_type("application/javascript", ".cjs")` because FastAPI
   otherwise serves plugin bundles as text/plain (see `hitl_review.py`), and `import()` of a
   non-JavaScript MIME fails.
3. **`/api` collision.** `#[server]` defaults its endpoint to `/api`
   (`dioxus-fullstack-macro` v0.7.10 `src/lib.rs:44,104`), which overlaps `/api/v2`. Use
   `#[server(endpoint = "/ui/_server")]` (or similar) on every server function.
4. **`<base href>` is mandatory in the Dioxus document.** `bundle_url` and HITL's API base resolve
   against `document.baseURI`; without a base tag a relative bundle URL resolves under
   `/dags/<dag>/...`. Use the same deployment-root value the React index uses.
5. **Globals before import.** The UMD factory reads `React`/`ReactDOM`/... at import time; set them
   in the island before `import(bundleUrl)`. Publish `ChakraUISystem` before mounting.
6. **The `AirflowPlugin` slot is single and racy.** Upstream clears one global before each import;
   two simultaneous bundle loads can steal each other's component. Serialize loads (or use a
   per-URL cache/queue) and prefer an explicit `globalThis[name]` registration. The browser-global
   trap is real: an action named `Image`/`History`/`Text` finds the browser constructor before the
   plugin's registration; the docs warn about it.
7. **One bundle per React action.** The browser will not re-execute an already-imported module, so
   a second action pointing at the same URL finds nothing after the shared slot is cleared
   (docs: "Give every React action its own bundle_url").
8. **`applies_to` needs the full context, not the page's records.** `dag` is `DAGResponse`, `task`
   is pinned to the TI's `dag_version.version_number`, `groupId` is skipped, and scoped views are
   withheld while loading (`usePluginAppliesToContext.ts`; `pluginAppliesTo.ts`). A naive port
   shows views too early or with the wrong version.
9. **Unknown/misspelt `applies_to` paths widen, not narrow.** They are skipped at match time; the
   Python loader withholds only paths no record has (`plugins_manager.py:414-523`). Do not turn a
   skipped path into `false`.
10. **`applies_to` is not authorization.** Same for the `Plugins` view: a Viewer gets 403 on
    `/api/v2/plugins`; the React UI silently renders no plugin entries. Mirror the silent empty
    state, not an error page.
11. **Plugin FastAPI apps are unauthenticated by core.** Keep the proxy for arbitrary plugin
    prefixes; do not route them through the Dioxus check. The docs warn about this explicitly.
12. **Iframe sandbox flags and URL sync.** `allow-scripts allow-same-origin allow-forms
    allow-downloads`, and only nav views are deep-linkable (`ExternalView.tsx`;
    `useIframeUrlSync.ts`). `allow-same-origin` + `allow-scripts` is not isolation.
13. **`url_route` fallback uses a single-space replace.** `name.toLowerCase().replace(" ", "-")`;
    pin the same behavior if porting `ExternalView`.
14. **`external_views`/`react_apps` without `url_route` are invisible in non-nav destinations.**
    `usePluginTabs` filters `Boolean(url_route)`; only `nav` items work without a route. A `base`
    external view is ignored by the UI (only `react_apps` are mounted at `base`). Mirror, do not
    "fix".
15. **`ReactPlugin` passes route props regardless of destination.** A `base` app on a Dag route
    gets `dagId`/`dag`; the docs' "undefined on base/dashboard" is only true when the route has no
    params. Pin to the code.
16. **Internal link detection is the React route table.** `getInternalRouteTo` matches the full
    React router; an unported Airflow path is internal (navigate in place), while a same-origin
    non-UI path (e.g. a plugin's own backend page) is external (new tab). In Dioxus, decide from
    the full route inventory, not from "same origin".
17. **Base plugin preload is already missing.** `airflow_ui::render_index` strips the
    `preload_bundle_urls` loop (ADR-065 open). If the Dioxus shell serves the HTML, either add the
    `<link rel="modulepreload">` for `destination == "base"` global plugins or accept a load-timing
    difference. The React fallback still works without it.
18. **Color mode.** Plugin Chakra components rely on the `dark`/`light` class that `next-themes`
    (`ColorModeProvider`, `attribute="class"`) puts on `<html>`. A Dioxus shell must set the same
    class and `color-scheme`, or plugin surfaces render with the wrong tokens.
19. **Two routers.** The bootstrap template externalises `react-router-dom`, so the island must
    publish `ReactRouterDOM` and give it a Router context. A plugin that calls `useNavigate` will
    change the browser URL through React Router without the Dioxus router seeing it (Dioxus Web's
    history listens to `popstate`, `dioxus-web 0.7.10 src/history.rs:184,340`; React Router uses
    `pushState`). Rare, but document it or use a Router whose navigation forces a full page load.
20. **Dioxus base path is compile-time in release.** `dioxus-cli-config` reads
    `DIOXUS_ASSET_ROOT` with `option_env!` in release (`src/lib.rs:78-95, 226-236, 264-280`).
    Runtime `[api] base_url` prefixes (the React UI supports them via `<base>`) are a `rust` mode
    risk; either restrict `rust` mode to root deployments in v1 or add a runtime base-path layer.
21. **SSR/hydration.** Plugin slots must render identically on server and first client render
    (empty), then mount in `use_effect`; otherwise Dioxus hydration errors
    (<https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr>). Never import plugin bundles on
    the server.
22. **Unknown `[rust_ui]` in `airflow.cfg` is visible to Python `config list` but not the Rust
    `config list`.** Prefer the env var; if the file is used, accept the difference or teach the
    Rust CLI to append the section.
23. **The plugin list is paginated and the React UI ignores it.** Nav/tabs/actions fetch
    `/api/v2/plugins` with no `limit`; the server falls back to 50 (max 100). More than 50 plugins
    truncate silently, and `total_entries` is ignored. Mirror for parity or request the max and
    document the difference.

---

## 6. Recommendation

1. **Correct the routing premise before building the switch:** the React UI is the root catch-all;
   `/ui/*` is the UI API. Implement the mode on the **root fallback** in `units/mod.rs`.
2. **Add `[rust_ui] mode = react|rust`** (`AIRFLOW__RUST_UI__MODE`), default `react`, read once at
   startup with `airflow_config::get`; unknown value → `react` + warning.
3. **In `rust` mode, only paths that parse as a Dioxus `Route` are SSR'd.** Everything else
   (unported routes, all plugin pages, plugin FastAPI prefixes, `/pluginsv2`) keeps proxying to the
   reference Python app. This preserves all plugin kinds unchanged and keeps the migration honest.
4. **Build one minimal React host island** for `base`/`dashboard`/`dag_overview`/`task_overview`
   react apps and React `ui_actions`, loaded lazily in `use_effect`, pinned to React 19.3.1 /
   Chakra 3.37, publishing the six globals plus `ChakraUISystem`, with `<base href="/">`.
5. **Port the pure-data parts natively**: plugin nav/links, `applies_to`, link actions, plugin
   tabs (as links), icons, and external-view iframes if/when the reload hurts.
6. **Keep plugin i18n and legacy FAB on the Python fallback**; do not reimplement the translation
   merge or the WSGI app.
7. Keep `react` as the default until the island and a plugin parity fixture (HITL, a bootstrap
   sample, an Airflow 2 FAB view) pass, then flip the default to `rust`.

---

## 7. Open questions for the maintainer

1. **Root vs `/ui`:** confirm that the Rust UI is served at the deployment root (same URLs as the
   React UI). If the intention is really `/ui`, the React router basename and every plugin URL
   need rewriting — that is not parity.
2. **`[rust_ui]` name:** is a dedicated section acceptable, or do you prefer a different namespace
   (`[ui]`, `[rust]`, `[api] ui_mode`)? I recommend `[rust_ui] mode`.
3. **Default flip:** when do you want `rust` to become the default? At full route parity, or
   earlier for a beta cohort?
4. **Runtime base path:** must `rust` mode support `[api] base_url` with a path prefix in v1? The
   React UI does; Dioxus's asset base is compile-time in release.
5. **React fallback boundary:** is proxying unported/plugin paths to the Python reference
   acceptable for the whole migration, or do you want the Rust front door to serve the React dist
   `index.html` natively at the root (requires a plugin-prefix list to keep FastAPI apps working)?
6. **Island lifetime:** is the React host island an acceptable permanent compatibility layer, or
   must it be "temporary" with a planned removal? If plugins must keep working, it is probably
   permanent; the alternative is keeping whole pages on React.
7. **Plugin parity suite:** which concrete plugins define "compatible"? I suggest HITL Review
   (externalised Chakra/Emotion), the bootstrap sample (bundled Chakra), one `external_views`
   iframe, one React action, one FAB legacy view, and one `ui_translations` contributor.
8. **Trigger ownership for React actions:** native Dioxus trigger + island surface (recommended,
   cheaper) or React-owned trigger (exact Chakra styling, one root per action per row)?
9. **`applies_to` context:** do you want to port the full `usePluginAppliesToContext` query set
   (including the version-pinned `task` query), or accept a reduced context in v1 and document the
   divergence?
10. **`/ui` alias:** leave it as a byte-compatible shell alias, redirect it to `/`, or remove it?
11. **Base plugin preload:** implement `preload_bundle_urls` in the Rust index renderer now, or
    keep ADR-065's "empty loop" and accept the timing difference?
12. **Multi-team:** should `rust` mode be blocked when `core.multi_team` is true until the plugin
    visibility path is tested? `/api/v2/plugins` proxies in multi-team today.

---

## Source index

Upstream code (3.4.0 checkout, `airflow-core/src/airflow/` unless noted):

- `ui/src/main.tsx`, `ui/src/pages/ReactPlugin.tsx`, `ui/src/pages/ExternalView.tsx`,
  `ui/src/pages/Iframe.tsx`, `ui/src/pages/Plugins.tsx`, `ui/src/router.tsx`,
  `ui/src/layouts/BaseLayout.tsx`, `ui/src/layouts/Nav/{Nav,PluginMenuItem}.tsx`,
  `ui/src/components/PluginActions/*`, `ui/src/hooks/{usePluginActions,usePluginTabs,
  usePluginAppliesToContext,useIframeUrlSync}.ts`, `ui/src/utils/{pluginAppliesTo,pluginTemplate,
  links,pluginIcon,basePath}.ts`, `ui/src/context/ChakraCustomProvider.tsx`, `ui/src/theme.ts`,
  `ui/src/i18n/config.ts`, `ui/index.html`, `ui/package.json`.
- `plugins_manager.py` (`_describe_ui_action_error`, `_get_ui_plugins`, `get_plugin_info`).
- `api_fastapi/core_api/app.py` (static mount, `webapp` catch-all, translations, FAB mount).
- `api_fastapi/core_api/routes/ui/__init__.py`, `routes/ui/config.py`,
  `routes/public/plugins.py`, `datamodels/plugins.py`.
- `shared/plugins_manager/src/airflow_shared/plugins_manager/plugins_manager.py`
  (`BaseDestinationLiteral`, `ReactAppDict`, `PluginActionDict`).
- `shared/configuration/src/airflow_shared/configuration/parser.py`
  (`_lookup_sequence`, `_get_env_var_option`, `_get_option_from_config_file`, `get`).
- `configuration.py:600-649` (`write_default_airflow_configuration_if_needed`), `__main__.py:54-60`.
- `dev/react-plugin-tools/react_plugin_template/{vite.config.ts,package.json,src/main.tsx}`.
- `providers/common/ai/src/airflow/providers/common/ai/plugins/hitl_review.py` and
  `.../plugins/www/{vite.config.ts,src/main.tsx,src/api.ts}`.

Upstream docs (3.4.0): the four URLs cited in §1.7 and §3.8.

Dioxus (0.7.10 unless noted): crates.io `dioxus`, `dioxus-cli`, `dioxus-fullstack`,
`dioxus-server`, `dioxus-router`, `dioxus-web`, `dioxus-cli-config`; docs
<https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr>,
<https://dioxuslabs.com/learn/0.7/essentials/fullstack/axum>,
<https://dioxuslabs.com/learn/0.7/essentials/advanced/breaking_out>; source files
`packages/fullstack-macro/src/lib.rs`, `packages/server/src/{config.rs,server.rs,ssr.rs}`,
`packages/router/src/routable.rs`, `packages/web/src/{history.rs,cfg.rs}`,
`packages/cli/src/build/builder.rs`, `packages/manganis/manganis-core/src/asset.rs`,
`packages/cli-config/src/lib.rs`.

This repo: `crates/airflow-api-server/src/{main.rs,units/mod.rs,units/airflow_ui.rs}`,
`crates/airflow-config/src/port.rs`, `docker-compose.yaml`, `Dockerfile`,
`scripts/quickstart.sh`, `README.md`, `docs/DECISIONS.md` (ADR-010, ADR-012, ADR-022, ADR-065,
ADR-100), `harness/api/{ui,plugins}.sh`.
