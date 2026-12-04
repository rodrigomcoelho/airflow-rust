# Heavy JS widgets in the Airflow 3.4.0 UI: pure-Rust options for the Dioxus rewrite

Research only. No repo changes. **Date:** 2026-12-04.

## 0. Snapshot, method, and how to read the numbers

- Upstream snapshot: commit `619a787ac81e8b7c8a9102fc78e3f0b00625d04e` ("Add release notes for 3.4.0rc3", 2026-11-05), i.e. Airflow **3.4.0rc3**. [S1]
- All upstream paths below are relative to
  `apache/airflow@3.4.0:airflow-core/src/airflow/ui`
  (call it `ui/`). Every usage claim cites `ui/<file>:<line>`.
- Declared dependency ranges come from `ui/package.json`; resolved versions from `ui/pnpm-lock.yaml`. [S2]
- Crate versions were checked on crates.io on 2026-12-04. "Wasm verified" means I compiled a minimal single-export `cdylib` with `rustc 1.99.0`, target `wasm32-unknown-unknown`, `opt-level="s"`, `lto=true`, `codegen-units=1`, `panic="abort"`. Sizes are **smoke-build sizes** (one entry point, no app code, no `wasm-opt`), useful for order-of-magnitude comparison, not a promise of final bundle size.
- JS sizes in the table below are raw `dist` file sizes from unpkg (not gzip, not tree-shaken). [S3]

### What the React UI actually ships today

| Package | Resolved | What the UI loads | Raw JS size |
|---|---|---|---|
| `monaco-editor` | 0.57.0 | lazy chunk: editor + JSON worker + all Monarch grammars | 101.7 MB unpacked; `editor.main.css` 390,829 B [S3] |
| `mermaid` | 12.2.0 | lazy `import("mermaid")` for `mermaid` code fences | 5,494,801 B (`mermaid.min.js`) [S3] |
| `elkjs` | 0.12.1 | Web Worker: `elk-worker.min.js` | 1,631,868 B [S3] |
| `@xyflow/react` | 12.12.0 | graph renderer | 188,484 B (`umd/index.js`) [S3] |
| `chart.js` | 4.6.1 | 4 small charts | 210,078 B (`chart.umd.js`) [S3] |
| `katex` | 0.19.1 | math code blocks | 273,081 B JS + 24,793 B CSS [S3] |
| `@guanmingchiu/sqlparser-ts` | 0.63.0 | SQL language detection (WASM) | 3,666,424 B unpacked [S3] |
| `anser` | 2.3.5 | every log line | 40,168 B unpacked [S3] |
| `html-to-image` | 1.11.13 | graph PNG download | 20,562 B [S3] |
| `i18next` | 26.5.12 | UI translations | 44,300 B (`i18next.min.js`) [S3] |
| `dayjs` | 1.11.23 | dates/timezones | 7,161 B core, plus 21 locales [S3] |

Two facts change the scope:

1. **The Gantt is not Chart.js and the Calendar is not Chart.js.** Both are hand-built HTML/CSS layouts (`ui/src/layouts/Details/Gantt/GanttTimeline.tsx` uses Chakra `Box`/`Badge`; `ui/src/pages/Dag/Calendar/*` builds a date grid). Chart.js is used only for four duration/trend charts. [S1]
2. **`chartjs-adapter-dayjs-4` is declared but never imported.** No chart uses a time scale; all x-axes are category axes with pre-formatted labels. [S1][S2]

**At a glance.** The graph is the only large port (ELK layout + custom SVG; `elk-layout` 0.12.4, EPL-2.0, golden-test against elkjs 0.12.1). The four charts are simple enough to hand-write as SVG. Monaco is mostly read-only and can be replaced by `syntect` + `similar` + a textarea for JSON. Markdown, math and Mermaid have credible pure-Rust crates (`comrak`, `katex-rs`, `merman`). The small libraries are straightforward (`ansi-str`, `sqlparser` 0.63, `saphyr`, `chrono`/`jiff`, a custom i18next runtime). The only justified JS left is `html-to-image` for PNG, Mermaid behind a visual gate, and the permanent React bridge for plugin apps.

---

## 1. `@xyflow/react` 12.12.0 + `elkjs` 0.12.1 — the DAG graph

### 1.1 Where it is used

- Main DAG graph: `ui/src/layouts/Details/Graph/Graph.tsx`, mounted from `ui/src/layouts/Details/DetailsLayout.tsx:334`, so it is shared by every DAG/run/task detail page (Dag, Run, Task, GroupTaskInstance, MappedTaskInstance, TaskInstance).
- Asset dependency graph: `ui/src/pages/Asset/AssetGraph.tsx`, mounted from `ui/src/pages/Asset/AssetLayout.tsx:118`.
- Node/edge components: 2,647 non-test lines under `ui/src/components/Graph/` + `ui/src/layouts/Details/Graph/` (including comments). The graph is a real subsystem, not a widget drop-in. [S1]
- `@visx/group` and `@visx/shape` are used only by `ui/src/components/Graph/Edge.tsx:20-21` to draw ELK polylines. They are trivial to replace with SVG `<path>`.

### 1.2 What is actually used (feature inventory)

**Layout**

- ELK runs in a **Web Worker** created from a Blob URL of `elk-worker.min.js` (`ui/src/components/Graph/useGraphLayout.ts:27-43`). The Blob exists because Vite dev (5173) and Flask (28080) are different origins.
- `generateElkGraph` (`ui/src/components/Graph/elkGraphUtils.ts`) builds an elkjs-compatible JSON graph with:
  - direction `RIGHT | LEFT | UP | DOWN` (`ui/src/components/Graph/DirectionDropdown.tsx:25`);
  - `elk.layered.nodePlacement.strategy: "SIMPLE"`;
  - `elk.layered.thoroughness: "3"` only when edges > 100;
  - `hierarchyHandling: "INCLUDE_CHILDREN"` only when groups are open (note: **unprefixed** key);
  - `elk.padding: "[top=80,left=15,bottom=15,right=15]"` on open groups; `elk.portConstraints: "FIXED_SIDE"` only for `RIGHT`;
  - `elk.core.options.EdgeLabelPlacement: "CENTER"`, `spacing.edgeLabel: "10.0"`;
  - nodes are compound (`children`) and carry `labels`, `is_mapped`, `is_loop`, `loop_max_iterations`, `setup_teardown_type`, `asset_condition_type`, `team`, `ui_color`, `ui_fgcolor`.
- ELK's default edge routing is orthogonal: `edgeRouting` defaults to `UNDEFINED`, and the layered router maps `_ => OrthogonalEdgeRouter` (`edge_router_factory.rs:35-39` in the port; the Java ELK reference documents `UNDEFINED` as a valid value). The UI consumes ELK `sections[].startPoint/bendPoints/endPoint` directly. [S1][S4]
- **Group semantics are custom logic, not ELK automatic layout**:
  - closed group: child ids are rewritten to the group id and crossing edges deduped; internal edges dropped (`rewriteGroupEdges`, `elkGraphUtils.ts:230`);
  - open group: internal edges are kept for ELK and extracted afterwards (`preserveInternal`, line ~430);
  - `hasUniformExternalConnectivity` collapses N crossing edges to one group-level edge when every externally connected child has the same sources/targets (`elkGraphUtils.ts:137`, issue #67714 referenced in the comment).
- **Text measurement is browser-only**: a canvas 2D context measures `bold 18px <body font>`; the result is clamped to **minimum 200 px** (`useGraphLayout.ts:63`, `elkGraphUtils.ts:75-84`). Node width = text + 16; loop badge adds +20; height 80, or 90 with a state bar; `join` is 10×10; `asset-condition` is 30×30 (`elkGraphUtils.ts:370-405`). The 200 px floor applies to **edge labels too**, so short labels still reserve 200 px.
- After layout, `flattenGraph` adds parent `x/y` to child positions and to edge label/bend-point coordinates, and sets `parentNode` (`ui/src/components/Graph/reactflowUtils.ts:62`).

**Rendering (xyflow)**

- 10 node types (`asset`, `asset-alias`, `asset-condition`, `asset-name-ref`, `asset-uri-ref`, `dag`, `join`, `sensor`, `task`, `trigger`) and one custom edge type (`ui/src/components/Graph/graphTypes.ts:36-46`).
- Nodes are **HTML** (Chakra `Flex`/`Box`), not SVG (`ui/src/components/Graph/TaskNode.tsx`); edges are SVG polylines.
- Group cards add a `+ N tasks` / `- N tasks` toggle, the child count, and a `SegmentedStateBar` of child states; mapped tasks use the same bar. Selected nodes get a 4 px blue border and a 4 px size bump (`TaskNode.tsx:140-220`).
- Edge rendering: one `LinePath` per ELK section; `strokeDasharray="10,5"` for setup/teardown; selected edges are width 3 and blue (or purple for `edgeType === "data"`); labels are `<foreignObject>` (`ui/src/components/Graph/Edge.tsx:60-93`).
- Interaction: `nodesDraggable={false}`, `nodesConnectable={false}`, `nodesFocusable={false}`, `edgesFocusable={false}`; pan/zoom only (`Graph.tsx:196-209`).
- Zoom: `minZoom 0.01` on DAG graph, `0.25` on asset graph; `maxZoom 1.5`.
- `onlyRenderVisibleElements` (viewport culling).
- `MiniMap`: pannable/zoomable, node colors by group parity, selected stroke width 15; **hidden above 500 nodes** (`Graph.tsx:218-232`).
- `Controls`: fit view + "zoom to task" (`fitView({ duration: 500, nodes:[{id}], padding:0.5 })`) + download (`ui/src/layouts/Details/Graph/components/GraphControls.tsx`).
- `FitViewOnLayout`: fits only when a new layout is committed, not on task-instance state updates (`ui/src/layouts/Details/Graph/components/FitViewOnLayout.tsx`).
- Task-instance state is merged **after** layout so streaming TI updates do not re-run ELK (`Graph.tsx:142-155`).
- Background dots and theme CSS vars (`getReactFlowThemeStyle`, `ui/src/theme.ts:512-529`).
- Asset graph: server-side filtered dependency graph + gate-path edge selection (`getGatePathEdgeIdsForSelection`, `reactflowUtils.ts:165`).
- PNG download: `toPng(document.querySelector(".react-flow__viewport"))` after `fitView`, filename `${name}-graph.png` (`ui/src/components/Graph/DownloadButton.tsx`).

### 1.3 Pure-Rust options

**Layout**

| Crate | Version checked | License | Wasm | Measured smoke size | Verdict |
|---|---|---|---|---|---|
| `elk-layout` | 0.12.4 | EPL-2.0 OR GPL-3.0-or-later | yes (build passed) | 5,823,503 B / 1,518,265 B gz | **Best parity.** Pure-Rust port of ELK 0.12.2; elkjs-compatible JSON API (`layout_json`/`layout_value`); README claims 1,989/1,989 Java ELK model parity. Young (created 2026-10, 11 GitHub stars) — pin and test. [S5][S6] |
| `graphlay` | 0.5.0 | MIT OR Apache-2.0 | yes (README/npm) | not measured | License-clean fallback. Layered/Sugiyama with compounds, port hints, orthogonal/diagonal routing and an SVG renderer. Not ELK and not layout-parity. [S7] |
| `dugong` / `dagre` | 0.12.0 / 0.1.2 | MIT OR Apache-2.0 / Apache-2.0 | pure Rust | — | Dagre-compatible; good for Mermaid, but no ELK ports/compound semantics/orthogonal section parity. [S8] |
| `elkrs` | 0.1.1 | Apache-2.0 | unknown | — | Claims byte-exact ELK, Apache license; single release (2026-06), 2.1k downloads, no docs. Worth a license-driven spike only. [S9] |
| `dioxus-flow` | 0.1.3 | MIT OR Apache-2.0 | Dioxus web | — | React-Flow-like Dioxus component (pan/zoom/minimap/controls) but its own simple layered layout, 0.1.x, 9 stars. Borrow patterns; do not depend for parity. [S10] |

`elk-layout` accepts the upstream option spellings I tested: bare `hierarchyHandling: "INCLUDE_CHILDREN"`, `elk.padding: "[top=80,left=15,bottom=15,right=15]"`, `elk.portConstraints: "FIXED_SIDE"`, nested children, edge labels and `sections` with `bendPoints`. A local smoke graph laid out correctly (nested group children, labels, orthogonal sections). [S11]

**Rendering**

Dioxus 0.7 supports SVG elements natively, including `<svg>`, `<g>`, `<path>`, `<text>`, `<rect>` and `<foreignObject>` (`packages/html/src/elements.rs` in the Dioxus repo). [S12] There is no need for a canvas or a JS graph library:

- keep the upstream split: HTML node cards in a positioned container + an SVG layer for edges (or SVG `<foreignObject>` for node cards);
- pan/zoom = a transform on the container/`<g>` plus pointer/wheel handlers, with the same min/max/fit math;
- minimap = a second small SVG that draws scaled node rectangles; hide it above 500 nodes;
- culling = skip nodes outside the viewport if profiling requires it (upstream only does it at 500+ for the minimap; `onlyRenderVisibleElements` for nodes).

### 1.4 Gaps and semantic traps

1. **ELK version drift.** Upstream runs `elkjs 0.12.1`; `elk-layout 0.12.4` ports ELK **0.12.2**. Node coordinates can differ slightly. Generate golden layouts by running elkjs 0.12.1 over the React UI's graph fixtures plus a corpus of real DAG structures, then diff `x/y/sections`. [S2][S5]
2. **Bare `hierarchyHandling`.** Upstream uses the unprefixed key. ELK resolves property suffixes; a strict JSON importer may not. `elk-layout` accepted it, but lock this with a test. [S1]
3. **Text measurement.** Canvas `measureText("bold 18px <system-ui>")` with a **200 px floor** is part of the layout. A Rust server has no canvas and may not have the same font. Options: (a) bundle one webfont and measure with `fontdue`/`cosmic-text` (deterministic but changes the system-font look); (b) approximate with `len * 9` (upstream's fallback) and accept drift; (c) lay out on the client after hydration (matches upstream but ships 1.5 MB gz ELK wasm and flashes). This decision affects every node position. [S1]
4. **Group edge rewriting.** `hasUniformExternalConnectivity`, `rewriteGroupEdges`, nested child-id collection, and dedupe are ~250 lines of behavior that must be ported 1:1. If skipped, open groups produce visibly different edge bundles. [S1]
5. **Coordinate flattening.** ELK child coordinates are relative to the parent; edge label and bend-point coordinates must receive the same parent offset. Getting this wrong shifts labels/paths while nodes look fine. [S1]
6. **HTML nodes vs SVG.** React Flow renders node cards as HTML with wrapping, ellipsis, badges and hover tooltips. Reproducing that in raw SVG means re-implementing text layout. Keeping HTML cards + SVG edges is the closest and cheapest path. Consequence: `resvg` cannot rasterize the graph (no `<foreignObject>` support in `usvg 0.50.0`; grep found no implementation), so the PNG download cannot be pure Rust without a second, SVG-native renderer. [S13]
7. **SSR determinism.** For Dioxus fullstack, server-rendered layout and client hydration must be identical: same tzdb/CLDR data, same font metrics, no random ids. If ELK runs only on the client, render the same spinner the React UI renders today.
8. **Performance.** In a native release smoke test with `elk-layout 0.12.4`, a synthetic chain-plus-cross-edge graph took **12 ms (100 nodes / 149 edges), 67 ms (500 / 749), 235 ms (1000 / 1499)**. Server-side layout is fine for typical DAGs; group toggles on 500+ node DAGs will feel the round trip. [S11]
9. **License.** `elk-layout` is EPL-2.0 (or GPL-3.0). EPL-2.0 is weak, file-level copyleft; a statically linked Rust binary redistributes EPL code, so the EPL source/NOTICE obligations must be reviewed. This is the only license concern in this report. `graphlay`/`dugong` are MIT/Apache alternatives at the cost of parity. [S5][S7]
10. **Minimap and controls are interaction details**, not chart concerns: fit padding 0.1, zoom-to-task padding 0.5 / 500 ms, minimap stroke width 15, hide >500 nodes. Port them or users notice immediately. [S1]

### 1.5 Recommendation

**Pure Rust now.**

- Use **`elk-layout 0.12.4`** with the JSON API, pinned, and a golden-layout test against `elkjs 0.12.1` before merging.
- Render with **Dioxus RSX**: HTML node cards + SVG edge layer, no xyflow.
- Run layout **server-side** (SSR + a server function keyed by `(structure, open_groups, direction, version)`); do **not** ship ELK wasm on first cut. Revisit a wasm worker only if group-toggle latency is unacceptable.
- Keep **`html-to-image` (20 KB) as a one-function interop** for the PNG download, or ship SVG-only. This is the one justified temporary JS use in this widget.
- If EPL is not acceptable, run a spike on `elkrs` (Apache-2.0); otherwise accept `graphlay`'s layout differences.

---

## 2. `chart.js` 4.6.1 + `react-chartjs-2` 5.3.1 + annotation 3.1.0 + dayjs adapter

### 2.1 Which charts (answer: durations only)

| Chart | File | Where | What it draws |
|---|---|---|---|
| `DurationChart` | `ui/src/components/DurationChart.tsx` | Dag Overview (`ui/src/pages/Dag/Overview/Overview.tsx:169`), Task Overview (`ui/src/pages/Task/Overview/Overview.tsx:140`) | stacked vertical bars: queued + run duration; median dashed annotation; legend; tooltip; click a bar to navigate; localized duration ticks; timezone-formatted x labels; 280 px fixed height; animation disabled while auto-refreshing |
| `SlowestTaskInstancesChart` | `ui/src/components/SlowestTaskInstancesChart.tsx` | Dag Overview (`Overview.tsx:188`) | horizontal bars; per-task state colors; custom canvas plugin draws duration labels at bar ends (reserves width measured with canvas `measureText`); tooltip; 340 px |
| `LoopHistoryChart` | `ui/src/pages/Task/Overview/LoopHistoryChart.tsx` | Task Overview for loop groups (`Overview.tsx:127`) | bar per loop run; colors by `status`; dashed cap annotation; click navigates; 240 px |
| `TrendCountChart` | `ui/src/components/TrendCountChart.tsx` | `ui/src/components/TrendCountButton.tsx:70` | 200×25 area sparkline; 10 buckets; green/red; no axes/tooltip; tension 0.4 |

Not Chart.js: the Gantt (`ui/src/layouts/Details/Gantt/*`) and Calendar (`ui/src/pages/Dag/Calendar/*`). The dayjs adapter (`chartjs-adapter-dayjs-4`) is never imported; there is no `type: "time"` scale. All x-axes are `CategoryScale` with `formatDate(...)` applied to labels. [S1][S2]

### 2.2 Features actually used

- Scales: `CategoryScale`, `LinearScale`; `stacked: true` on both axes for `DurationChart`.
- Elements: `BarElement`, `PointElement`, `LineElement`, `Filler` (area fill), `Legend`, `Tooltip`.
- Annotation plugin: a horizontal median line on `DurationChart`; a horizontal cap line on `LoopHistoryChart` (label + dash).
- Callbacks: y tick → `renderDuration`; x tick → `formatDate` with a format chosen from the first/last run (`getTickLabelFormat`); click → route; hover → pointer cursor.
- Colors: Chakra semantic tokens resolved via `useToken` + `getComputedCSSVariableValue`.
- Layout: `maintainAspectRatio: false` + fixed-height container; responsive width via Chart.js/ResizeObserver.

### 2.3 Pure-Rust options

| Option | Version | License | Wasm | Measured smoke size | Verdict |
|---|---|---|---|---|---|
| Custom SVG components in Dioxus | — | — | — | — | **Recommended.** 4 simple charts; full control over localized ticks, annotations, tooltips and click. ~600–800 LOC including a shared scale/axis/tooltip module. |
| `charts-rs` | 2.5.0 | Apache-2.0 | yes (build passed) | 721,878 B / 295,445 B gz | Good static SVG engine (31 chart types, themes, mark lines), but **axis formatters are template strings**, not callbacks (`YAxisConfig.formatter: Option<String>`, `common.rs:652`), so `renderDuration(value)` per tick is not expressible. No tooltips/click. [S14] |
| `plotters` | 0.3.7 | MIT | pure Rust (SVG backend) | not measured | Mature (293M downloads) but maintenance-mode since 2024; low-level; interactivity manual. More code than custom SVG for these four charts. [S15] |

### 2.4 Gaps and semantic traps

1. **No time scale, no adapter.** Porting Chart.js does not require a time-scale implementation. Keep category scales and preformatted labels. [S1]
2. **Tick formatting is code.** `renderDuration` uses `Intl.NumberFormat(unit)` + `Intl.ListFormat` (CLDR), and the x-tick format depends on the data span. A static `{c} min` template cannot reproduce it; this rules out `charts-rs` as the primary engine. [S1]
3. **Responsive width.** Chart.js measures the container with `ResizeObserver`; SSR cannot. A custom SVG can use `viewBox` + `preserveAspectRatio` (no JS) or measure client-side. Choose deliberately to avoid hydration mismatch.
4. **Canvas-only affordances.** Tooltips, hover cursor, legend clicks and the bar-end label plugin are canvas paint. Custom SVG needs explicit hover/focus handlers and a tooltip layer; budget them.
5. **`measureText` again.** The slowest-task bar-end label reserves space from canvas text metrics. Custom SVG must measure or reserve a conservative gutter per locale.
6. **Colors.** Per-bar colors come from resolved Chakra tokens; on the server you need the token values, not CSS variables.
7. **Animation semantics.** `DurationChart` disables animation during auto-refresh; the other charts animate on mount. Reproduce or consciously drop.
8. **Accessibility.** Chart.js canvases have no built-in keyboard navigation. A custom SVG can be better, but "parity" does not require replicating canvas inaccessibility.

### 2.5 Recommendation

**Pure Rust now: write four small SVG chart components.** `charts-rs` is not a fit because formatters must be callbacks; `plotters` is unnecessary. No library is needed for Gantt or Calendar.

---

## 3. `monaco-editor` 0.57.0 (and `@monaco-editor/react` 4.7.0)

### 3.1 Where it is used

| Use | File | Mode |
|---|---|---|
| DAG source view | `ui/src/pages/Dag/Code/Code.tsx` | **read-only**; language from API (`code?.language ?? "python"`, line 164); wrap toggle; fullscreen; find; line numbers |
| DAG version diff | `ui/src/pages/Dag/Code/CodeDiffViewer.tsx` | **read-only diff**, side-by-side, `ignoreTrimWhitespace:false`, `originalEditable:false` |
| JSON preview in tables | `ui/src/components/RenderedJsonField.tsx` | **read-only** JSON; folding on; line numbers off; word wrap; auto height; copy button |
| Editable JSON | `ui/src/components/JsonEditor.tsx` | **editable**; used by `FlexibleForm/FieldObject.tsx:45`, `FieldAdvancedArray.tsx:78`, `ConfigForm.tsx:108` (conf), `ConnectionForm.tsx:236` (extra), `CreateAssetEventModal.tsx:232` (extra), `AssetStateStoreModal.tsx:134`, `TaskStateStoreModal.tsx:193`, `XComModal.tsx:224` |

Monaco is also themed manually: `ui/src/context/colorMode/useMonacoTheme.ts` defines `airflow-light` / `airflow-dark` from CSS variables (converted with culori); only editor chrome is overridden, token colors inherit Monaco's `vs` / `vs-dark`. `configureMonaco.ts` registers codeAction, codelens, drop-or-paste, inlayHints, suggest, folding, find, codicon and loads all Monarch grammars lazily. A custom patch fixes Monaco's Python f-string tokenizer (`pythonFStrings.ts`), verified against Monaco 0.52.2 but running 0.57.0. [S1]

### 3.2 Read-only vs editing needs

- **Read-only (majority):** DAG source (potentially thousands of lines), version diff, JSON cells in data tables. Needs: syntax colors, line numbers, find, wrap, copy, diff highlighting, folding for JSON preview.
- **Editing (small but real):** JSON blobs in forms, typically 200 px tall. Needs: editing, JSON parse errors, prettify on blur, undo/redo. No completion, no schema, no multi-cursor.

### 3.3 Pure-Rust options

| Crate | Version | License | Wasm | Measured smoke size | Notes |
|---|---|---|---|---|---|
| `syntect` | 5.3.0 | MIT | yes, with `default-fancy` (fancy-regex, no onig C) | 1,781,421 B / 788,568 B gz with **all** default syntaxes | Mature (46M downloads), Sublime grammars, themes, HTML/ANSI output. Trim the `SyntaxSet` to the 5 languages actually used to cut size. [S16] |
| `arborium` | 2.18.2 | MIT OR Apache-2.0 | claims wasm; **my cdylib smoke build failed to link** `ts_*` symbols | — | Tree-sitter grammars with per-language features (`lang-python`, `lang-json`, `lang-yaml`, `lang-sql`, `lang-bash`). Compiles as an rlib for wasm, but the final `cdylib` link failed with or without LTO. Needs a spike before adoption. [S17] |
| `similar` | 3.2.1 | Apache-2.0 | yes (build passed) | 335,750 B / 101,956 B gz | Myers diff, side-by-side data, line changes. Good replacement for Monaco's diff. [S18] |
| `ropey` | 1.6.1 | MIT | pure Rust | — | Only if very large files need a rope; not required for typical DAGs. [S19] |
| `dioxus-code` / `dioxus-code-editor` | 0.1.2 stable, 0.2.0-alpha.4 | MIT | uses arborium | — | Read-only code blocks + textarea-overlay editor. Alpha; same arborium wasm caveat. Good reference implementation. [S20] |

### 3.4 Gaps and semantic traps

1. **Token colors.** Monaco inherits `vs`/`vs-dark` token colors. Syntect's bundled themes are not identical. Either port the VS Dark+/Light+ token colors into a syntect theme or accept visible color drift — this is the most noticeable "very close" risk in the code view.
2. **Python f-strings.** Upstream patches Monaco's Monarch grammar for triple-quoted f-strings and escaped braces. Syntect's Python grammar may handle these differently. If f-string-heavy DAGs look wrong, a small custom rule or tree-sitter is needed. [S1]
3. **Language coverage.** The API can return any language id; Monaco lazily loads any bundled grammar. Syntect has a large but different set; unknown languages must fall back to plain text. Pin the supported list (python/json/yaml/sql/bash) and test unknown ids.
4. **Find.** Monaco's find widget is a real feature (Ctrl+F, match count, next/prev). Browser find works only on rendered text; if you virtualize lines, you need your own find. Either render all lines (10k lines is large but possible with `content-visibility`) or implement find over the model.
5. **Folding.** `JsonEditor` and `RenderedJsonField` enable folding. A textarea-based editor cannot fold. For 200 px JSON blobs this is acceptable; for large JSON previews it is a UX regression to confirm.
6. **Diff alignment.** Monaco aligns changed blocks with filler lines. `similar` gives `DiffOp`s; side-by-side rendering needs explicit alignment (~200–300 LOC). A unified diff is much cheaper but visually different.
7. **Editing mechanics.** A textarea overlay must handle tab, undo/redo, IME, selection colors, scroll sync and `prefers-color-scheme`. Browser-native undo works if you do not rewrite the value on every keystroke.
8. **SSR.** Highlighting must be deterministic and identical server/client. Monaco is client-only today (lazy); the Rust viewer can SSR the highlighted HTML, which is an improvement but must not depend on client-only fonts.
9. **Performance.** `RenderedJsonField` appears in tables; highlighting every cell can be expensive. Cache highlighted output by `(language, value)` or highlight only visible cells.

### 3.5 Recommendation

**Pure Rust now, split by need.**

- Read-only code + diff: `syntect` (trimmed syntax set) + `similar`; custom find/wrap/fullscreen; no Monaco.
- Editable JSON: textarea (or `dioxus-code-editor`) + `serde_json` validation/prettify. No schema, no completion, so Monaco buys little.
- Keep Monaco only if folding in the JSON preview or pixel-identical diff alignment is a hard requirement. If kept, load it only on the Code route (it is already lazy).

---

## 4. Markdown stack: `react-markdown` 10.1.0, `remark-gfm` 4.0.1, `react-syntax-highlighter` 16.1.2, `mermaid` 12.2.0, `katex` 0.19.1

### 4.1 Where and how

- `ui/src/components/ReactMarkdown.tsx` renders DAG/task/group `doc_md` in modals (`DisplayMarkdownButton`, used from `ui/src/pages/Dag/Header.tsx:159`, `ui/src/pages/Task/Header.tsx:36`, `ui/src/pages/GroupTaskInstance/Header.tsx:74`, `ui/src/pages/Task/GroupTaskHeader.tsx:44`), DAG notes (`ui/src/components/NotePreview.tsx:94`), and flexible-form descriptions (`ui/src/components/FlexibleForm/FlexibleForm.tsx:159,180`).
- **Only `remarkGfm` is wired** (`ReactMarkdown.tsx:208`). `remark-math` and `rehype-katex` are declared but never used. Inline `$...$` is deliberately left literal (test at `ReactMarkdown.test.tsx:71`).
- Math is a **fenced code block** with language `math`: `ReactMarkdownBlocks.tsx:142-170` calls `katex.renderToString(value, { displayMode: true, throwOnError: true })`, injects the HTML, and falls back to a plain code block on error.
- Mermaid is a **fenced code block** with language `mermaid`: `ReactMarkdownBlocks.tsx:180-260` calls `renderMermaidDiagram` and injects the SVG. `ui/src/utils/renderMermaid.ts:42-52` initializes mermaid with `layout: "dagre"`, `look: "classic"`, `securityLevel: "strict"`, `theme: "dark" | "default"` — explicitly to keep the dagre/classic rendering that existing docs were written against.
- All other fences go through Prism via `react-syntax-highlighter`: only `python`, `json`, `yaml`, `sql`, `bash` are registered (`ui/src/utils/syntaxHighlighter.ts:21-33`); unknown languages fall back to plain. Line numbers and a copy button are shown; `math` and `mermaid` get their own frames.
- Markdown links are always `target="_blank" rel="noopener noreferrer"` (`ReactMarkdown.tsx:66-78`). Raw HTML is escaped by react-markdown by default (no `rehype-raw`). [S21][S22]
- GFM features enabled by `remark-gfm`: tables, strikethrough, task lists, autolink literals, footnotes. [S22]

### 4.2 Pure-Rust options

| Concern | Crate | Version | License | Wasm | Measured smoke size | Verdict |
|---|---|---|---|---|---|---|
| Markdown/GFM | `comrak` | 1.3.0 | BSD-2-Clause | yes (build passed) | 506,376 B / 160,816 B gz | **Recommended.** 100% CommonMark + GFM; enable table/strikethrough/autolink/tasklist/footnotes explicitly. Active (2026-12-03). [S23] |
| Markdown (alt) | `pulldown-cmark` | 0.13.6 | MIT | pure Rust | not measured | Smaller, but GFM extension coverage is less complete; more wiring. [S24] |
| Code fences | `syntect` | 5.3.0 | MIT | yes | see §3 | Same highlighter as the code viewer. Port Prism `oneDark`/`oneLight` themes or define equivalents. [S16] |
| Math | `katex-rs` | 0.4.0 | MIT | yes (build passed) | 1,031,210 B / 331,037 B gz | **Recommended.** Pure-Rust KaTeX tracking **KaTeX 0.19.1** — exactly upstream's version; emits the same `katex`/`katex-mathml` HTML classes (verified with a sample). Reuse upstream `katex.min.css` + fonts. [S25] |
| Math (alt) | `ratex` | 0.1.16 subcrates | MIT | yes | not measured | Renders to canvas/SVG/PDF, not KaTeX HTML+MathML; visual parity is a different target. [S26] |
| Mermaid | `merman` | 0.11.0 | MIT OR Apache-2.0 (own code) | yes (browser bindings) | not measured | **Recommended with a gate.** Targets Mermaid 12.3.0 (upstream 12.2.0); all diagram families; dagre available (dugong is a non-optional dependency); strict sanitization by default; used by Zed. Force dagre + classic look, and disable default features to avoid pulling the EPL-2.0 ELK port. [S27] |
| Mermaid (alt) | `ferrigura` | 0.11.0 | MIT core, EPL-2.0 ELK port | native/Node | — | Only 10 diagram types; not enough for arbitrary DAG docs. [S28] |

### 4.3 Gaps and semantic traps

1. **No `remark-math`.** Do not implement inline `$...$`; it would change behavior. Only `math` code fences are math. [S1]
2. **Mermaid 12 defaults differ from upstream's forced settings.** Mermaid 12 defaults to ELK + "neo" look; upstream pins dagre + classic. A Rust renderer must pin the same, or every existing diagram re-lays out. [S1]
3. **Mermaid version drift.** Merman 0.11 targets 12.3.0; upstream 12.2.0. Diagram geometry can differ, especially text measurement and HTML labels. Build a corpus of real DAG docs and require a visual diff within tolerance.
4. **Mermaid security.** Upstream injects SVG after `securityLevel: "strict"`. Merman sanitizes strict by default, but explicitly documents that `securityLevel` is not an execution sandbox; the host must isolate untrusted content (CSP/sandbox). Do not inject raw user HTML. [S29]
5. **KaTeX error behavior.** `throwOnError: true` and fall back to a code block. `katex-rs` returns a typed error; replicate the fallback, including the "math" label and copy button. [S1]
6. **KaTeX CSS is not optional.** `katex-rs` emits KaTeX HTML+MathML but ships no CSS. Reuse `katex@0.19.1/dist/katex.min.css` and the KaTeX fonts (MIT). Without them the math is unstyled and glyphs are wrong. [S25]
7. **GFM must be enabled explicitly.** `comrak::Options::default()` is CommonMark only; set `extension.table`, `strikethrough`, `autolink`, `tasklist`, `footnotes`. `unsafe_` stays false so raw HTML is escaped like react-markdown. [S23][S21]
8. **Links all open a new tab**, including relative links. That is upstream behavior; decide whether to keep it or fix it (a deliberate behavior change).
9. **Prism language list is tiny.** Only 5 languages are registered; unknown fences render plain. Syntect's `find_syntax_by_token` has a different alias set; pin the same five and fall back to plain.
10. **Async Mermaid vs SSR.** Upstream renders after mount and shows a spinner. Merman is synchronous and can render during SSR, but the SVG must be deterministic (stable ids) for hydration; random ids cause mismatch.
11. **Markdown in many small places.** `ReactMarkdown` is used in notes, form descriptions and doc modals, not just the main docs view. A heavy renderer on every small description is a performance trap; cache parsed HTML by content hash.

### 4.4 Recommendation

**Pure Rust now.**

- `comrak` for GFM; `syntect` for fences; `katex-rs` + upstream KaTeX 0.19.1 CSS/fonts for `math` code fences.
- `merman` for `mermaid` code fences, forced to dagre + classic, with a **visual-parity gate** over real docs. Use `default-features = false, features = ["all-diagrams", "svg"]` so dagre (dugong) is present and the EPL-2.0 ELK port is not pulled in. If the gate fails on common diagram types, keep Mermaid.js temporarily in an isolated web component (not a general JS dependency) and file the gap.
- Do not implement inline math; it is not in the 3.4.0 behavior.

---

## 5. The small but load-bearing libraries

### 5.1 `anser` 2.3.5 — ANSI logs

**Where/how.** `ui/src/components/AnsiRenderer.tsx` parses every log line: `fixBackspace` (removes a non-newline char before `\u0008`, repeatedly), strips `\r`, then `Anser.ansiToJson(..., { json: true, remove_empty: true, use_classes: false })`. It maps the 16 standard ANSI RGB strings to Chakra tokens, leaves other colors as `rgb(...)`, maps **only the last decoration** (`bundle.decoration`) to a style (bold → weight, dim → opacity .5, italic, underline, strikethrough, blink, hidden; **reverse is a no-op**), and optionally linkifies `https?://`/`www.` with a custom regex. `useLogs.tsx:78` uses `Anser.ansiToText` for copy/download. [S1]

**Pure-Rust option.** `ansi-str` 0.9.0 (MIT, 8.8M downloads) parses SGR into `AnsiBlock { text, Style }` with foreground/background/effects; a local test confirmed `Fixed(208)` and `Rgb(1,2,3)` support. Measured smoke size: 46,638 B / 17,713 B gz. License: MIT. [S30]

**Gaps/traps.**

- `ansi-str` leaves **non-SGR escape sequences** in the text (`\x1b[2K`, `\x1b[1A`, OSC titles survive — verified locally), unlike anser which strips them. Pre-strip non-SGR CSI/OSC with a small scanner, or write an anser-compatible parser.
- anser's **256-color palette** is generated (16 standard + 6×6×6 levels `[0,95,135,175,215,255]` + 24 grays `8+10*i`); reproduce it exactly. `ansi-str` gives only the index.
- anser swaps fg/bg for `reverse` (defaults: fg white, bg black) and then reports the swapped colors; `ansi-str` exposes `is_inverse()` but does not swap. Do the swap.
- Preserve the **last-decoration-wins** quirk (`bold+underline` renders underline only) and the ignored `reverse` in the Chakra mapping.
- Preserve the exact linkify regex; it is not a standard URL parser.
- Filter empty blocks (`remove_empty: true`) and keep the `\r`/backspace preprocessing.
- Performance: parse per line; memoize by line text. The log view is virtualized, so only visible lines are hot.

**Recommendation:** pure Rust now. `ansi-str` + a ~50-line non-SGR scanner + the 256-color palette is the smallest path; a ~120-line anser-compatible parser is the most faithful.

### 5.2 `@guanmingchiu/sqlparser-ts` 0.63.0 — SQL detection

**Where/how.** Only `ui/src/utils/detectLanguage.ts:36` uses it, to decide whether a rendered template value is SQL. `ui/src/components/SqlParserProvider.tsx` waits for `init()` (WASM) before rendering `RenderedTemplates` (`ui/src/pages/TaskInstance/RenderedTemplates.tsx:120`). `validate(trimmed)` **throws** on a parse error and uses `GenericDialect`; the package is `sqlparser-rs` **0.63.0** compiled to WASM (`v0.63.0/Cargo.toml`: `sqlparser = "0.63.0"`). [S31]

**Pure-Rust option.** `sqlparser` 0.63.0 (Apache-2.0), exactly the same parser and version: `Parser::parse_sql(&GenericDialect {}, trimmed)`. A local test reproduces the behavior (`SELECT ...` → Ok; `key: value` → Err). Measured smoke size: 1,820,695 B / 527,029 B gz (server-side/native; no reason to ship it to wasm for detection). [S32]

**Traps.**

- **Pin 0.63, not 0.64.** 0.64.0 is the latest (2026-11-09) but may accept slightly different syntax; upgrading changes detection. [S32]
- `GenericDialect` is the upstream dialect; do not use Postgres dialect.
- Detection order is JSON → SQL → bash heuristics → YAML → text. [S1]
- `validate` throws; in Rust `parse_sql` returns `Result`; the control flow is equivalent.
- Removing `SqlParserProvider` removes a 3.6 MB npm package (the README says ~600 KB gzipped WASM) and a loading gate. [S3]

**Recommendation:** pure Rust now; delete the provider.

### 5.3 `yaml` 2.9.1 — YAML detection

**Where/how.** Only `ui/src/utils/detectLanguage.ts:60`: `parseYaml(trimmed)` succeeded → `"yaml"`. The parsed value is not used. YAML is checked **last**, but it is extremely permissive: `"hello world"`, `"SELECT * FROM users"`, and `"a b: c"` all parse as YAML. In practice, `"text"` is almost unreachable. That is the current behavior and must be preserved bug-for-bug. [S1]

**Pure-Rust option.** `saphyr` 0.4.1 (MIT OR Apache-2.0, YAML 1.2), measured 192,209 B / 71,451 B gz. A local test matches the permissiveness (`key: value`, `hello world`, `- x\n- y` all succeed). [S33]

**Recommendation:** pure Rust now with `saphyr`; detection only, no document model needed.

### 5.4 `dayjs` 1.11.23 — dates, timezones, durations (the hidden iceberg)

**Where/how.** 52 files import dayjs. The important pieces:

- IANA timezones via `dayjs/plugin/timezone` (`ui/src/utils/datetimeUtils.ts:20-23`, `ui/src/pages/Dag/Calendar/*`, `ui/src/pages/TaskInstance/Logs/TaskLogContent.tsx`).
- Format strings used across the UI: `YYYY-MM-DD`, `YYYY/MM/DD`, `YYYY-MM-DDTHH:mm`, `YYYY-MM-DDTHH:mm:ss.SSS[Z]`, `MMM YYYY`, `MMM DD`, `MMM DD, YYYY`, `MMM DD HH:mm`, `HH:mm`, `HH:mm:ss`, plus `z` for the timezone abbreviation. [S1]
- 21 dayjs locale files are registered eagerly (`ui/src/i18n/dayjsLocale.ts:22-80`); `pt` maps to European Portuguese; Arabic has a custom plural override for `dd/hh/mm/MM/yy` (`ui/src/i18n/dayjsArabicPlurals.ts`).
- Duration formatting does **not** use dayjs for text: `ui/src/utils/datetimeUtils.ts:46-190` uses `Intl.NumberFormat({style:"unit", unitDisplay:"narrow"|"long"})` + `Intl.ListFormat({type:"unit"})` to reproduce `Intl.DurationFormat`, because that API needs Node 23+.
- Relative time uses `Intl.RelativeTimeFormat` (`datetimeUtils.ts:248-276`); numbers use `Intl.NumberFormat` (`ui/src/utils/formatNumber.ts:30`).
- The timezone selector uses `Intl.supportedValuesOf("timeZone")` + `dayjs.tz.guess()` (`ui/src/layouts/Nav/TimezoneSelector.tsx:40-41`); the selected IANA zone is validated with `Intl.DateTimeFormat` (`ui/src/context/timezone/TimezoneProvider.tsx:33`).
- Plugin language names use `Intl.DisplayNames` (`ui/src/layouts/Nav/LanguageSelector.tsx:33`).
- **Quirk:** `formatDate(null | undefined | invalid)` returns **the current time** formatted, not an empty string (`ui/src/utils/datetimeUtils.ts:226-232`). Preserve or consciously fix; if you fix it, some tables change.

**Pure-Rust options.**

- `chrono` 0.4.45 + `chrono-tz` 0.10.4 (MIT OR Apache-2.0): already in the workspace (`Cargo.toml` workspace deps), IANA zones, `%Z` abbreviations, DST. Wasm build passed; measured 544,572 B / 127,591 B gz for a tz conversion + formatting smoke binary. No localized month names. [S34]
- `jiff` 1.1.0 (Unlicense OR MIT): modern, DST-safe, bundled tzdb; measured 52,261 B / 20,978 B gz for tzdb + basic use, ~10× smaller than chrono+chrono-tz in this smoke build. No localized month names either. [S35]
- Localized month/weekday names: **port the 21 dayjs locale tables** (months, monthsShort, weekdays, weekdaysShort, weekdaysMin). ICU4X `icu_datetime` would give CLDR names, but dayjs' names are the visible reference (e.g. Russian `MMM` short forms with dots, Arabic post-formatting of digits). Budget a few dozen lines per locale; Russian and Arabic include functions, not just arrays.
- Numbers/list joining: ICU4X `icu_decimal` + `icu_list` 2.4.0. Relative time: `formatjs_intl_relativetimeformat` 0.2.4 (BSD-3-Clause, ECMA-402 semantics, on-demand CLDR data, active 2026-12) is the cleanest match for `Intl.RelativeTimeFormat`; its wasm support was not verified in this pass. The official `icu_relativetime` 0.1.4 is stuck on ICU4X **1.4** (2023), so adopting it would pull a second ICU major version; avoid unless the whole app pins ICU 1.4. [S36]

**Traps.**

1. **`z` is the abbreviation**, not the zone name (`UTC`, `EST`, `CET`); chrono's `%Z` on a `chrono_tz::Tz` gives the abbreviation for the instant. Verify DST transitions.
2. **Localized month names come from dayjs, not CLDR.** Using ICU/chrono English `%b` will render English months inside translated UIs. Port dayjs locales.
3. **Arabic digits.** `Intl.NumberFormat("ar")` and dayjs `ar` post-format produce Arabic-Indic digits; duration/number formatting must use the locale's numbering system (ICU4X default does).
4. **`pt` is European Portuguese** in the dayjs map, not Brazilian; CLDR `pt` may differ. Use dayjs' table.
5. **Invalid/null date → now.** Decide whether to preserve this; it affects "no date" cells. [S1]
6. **`dayjs.tz.guess()`** is the browser timezone; SSR must use a cookie/Accept-based value or render UTC then swap (hydration mismatch).
7. **LocalStorage.** Timezone is stored under `timezone` (`ui/src/constants/localStorage.ts:21`) and read in render; SSR cannot see it. Same problem as i18n. [S1]
8. **tzdb version drift.** Server-rendered date strings and client date math must use the same tzdb. Rust-on-both-sides helps, but a cached wasm client can lag a server update.
9. **Duration CLDR strings vary by ICU version.** Upstream already says "nothing may depend on a specific CLDR string" (`datetimeUtils.ts:75-80`); keep that contract in tests. Mixing ICU4X (numbers/plurals) with FormatJS (relative time) means two CLDR data sets; pin both and test the same 21 locales.

**Recommendation:** pure Rust now. Use **`chrono` + `chrono-tz`** to match the workspace, port the 21 dayjs locale tables, and use ICU4X decimal/list/relative-time for the `Intl.*` behaviors. `jiff` is the better wasm size/dst story if adding a second datetime stack is acceptable.

### 5.5 `culori` 4.0.2 — CSS color parsing

**Where/how.** Only `ui/src/context/colorMode/useMonacoTheme.ts:20,36-42`: `parse()` a CSS custom property (Chakra OKLCH) and `formatHex()` it so Monaco's `defineTheme` gets `#rrggbb`. Also `readableTextForFill` in `ui/src/components/Graph/nodeColors.ts` normalizes CSS names through a canvas, but does not use culori. [S1]

**Pure-Rust option.** `csscolorparser` 0.9.2 (MIT OR Apache-2.0) parses CSS Color 4 including `oklch()`, `lab()`, `color(display-p3 …)` and formats hex/css (`to_css_hex`). `palette` 0.7.7 for color-space conversion if needed. [S37]

**Traps.** `csscolorparser` does not evaluate `color-mix()` (not in its supported-format list); the upstream graph uses `color-mix(in srgb, …)` for group fills in CSS, which the browser computes. In Rust, compute the mix from known token values, or keep it in CSS and never parse it. If Monaco goes away, culori's only use disappears.

**Recommendation:** remove with Monaco. If a server-side color conversion is still needed, use `csscolorparser` + `palette`.

### 5.6 `html-to-image` 1.11.13 — graph PNG

**Where/how.** One call site: `ui/src/components/Graph/DownloadButton.tsx` fits the view, selects `.react-flow__viewport`, calls `toPng`, downloads `${name}-graph.png`, and toasts on failure. 20 KB. [S1]

**Pure-Rust options.** `resvg` 0.50.0 + `usvg` (Apache-2.0 OR MIT) rasterizes SVG purely in Rust (wasm verified; measured 2,240,269 B / 751,034 B gz with text). But the graph's node cards are HTML, and `usvg 0.50.0` has **no `<foreignObject>` implementation** (no references in its source), so it cannot capture them. [S13]

**Traps.** html-to-image clones the DOM, inlines computed styles, embeds fonts/images, and serializes through an SVG `foreignObject`; cross-origin images can taint the canvas. It captures exactly what the user sees. A separate SVG export would need a second node renderer (rects + text) and would not be pixel-identical (wrapping/ellipsis, badges, tooltips).

**Recommendation:** keep `html-to-image` as a **single-purpose temporary interop** for the download button, or ship SVG-only. Revisit if/when node cards become SVG-native.

### 5.7 `i18next` 26.5.12 — translations, plurals, interpolation

**Scope.** `ui/src/i18n/config.ts`: 21 languages, 8 preloaded namespaces (files include `dag.json` and `tasks.json`, loaded on demand — 10 namespaces on disk), fallback `en`, `escapeValue: false`, `defaultNS: "common"`, key separator `.`, namespace separator `:`, language detection order `localStorage → navigator → htmlTag`, cache in localStorage, backend load path `/static/i18n/locales/{{lng}}/{{ns}}.json?v=<version>`, plugin-contributed languages from `/static/i18n/languages.json`. [S1]

**Actual feature usage (measured over the JSON):**

- 1,301 English strings (≈1,162 logical keys after plural suffixes), ~80 KB for `en`, 1.7 MB total across all locales.
- ~70 plural groups in English; Arabic uses all six CLDR categories (`zero/one/two/few/many/other`).
- 61 `{{count, number}}` placeholders; 49 nested `$t(ns:key)` strings; no `Trans` component, no `defaultValue`, no `returnObjects`, no `keyPrefix`, no `context`, no ordinal plurals. [S1]

**i18next semantics to reproduce (from the 26.5.12 source):**

- Plural suffix = `Intl.PluralRules(lng, {type:"cardinal"}).select(count)` (i18next `pluralResolver.getSuffix`, line ~1129). `count` must be a **number**; a string count skips plural handling.
- Lookup order for `count` is: `key_zero` (only when `count === 0` and not ordinal) → `key_<category>` → `key` (translator `resolve`, lines ~840-880). Missing keys then fall back through the language hierarchy to `en`.
- `_zero` is not a special English rule: for Arabic, `select(0)` is `zero`; for English it is `other`. [S38]
- `{{count, number}}` is `Intl.NumberFormat(lng).format(value)` (i18next `Formatter`, lines ~1424-1434), so digits/grouping are locale-specific.
- `$t(ns:key)` nesting supports a JSON options object after a comma; interpolation is capped at 1,000 replacements (`interpolator.nest`, line ~1293). [S38]
- The app's `missingInterpolationHandler` returns `""` when the placeholder's base name is an own property of the options object, otherwise returns the literal placeholder. This is a quirk; copy it. [S1][S38]

**Pure-Rust options.** No crate consumes i18next JSON with i18next semantics:

- `fluent` / `fluent-bundle` uses FTL syntax and its own plural rules — wrong file format.
- `rust-i18n` uses its own plural syntax (`_one`, `_other` but not i18next's lookup order) and embedded macros.
- `sonix-i18n` is "inspired by i18next" but not a drop-in for these files.
- `i18next` on crates.io does not exist (crates.io search returns unrelated crates). [S39]

**Recommendation:** write a small i18next-compatible runtime (~300–400 LOC): `serde_json` + `icu_plurals` (or `intl_pluralrules` 7.0.2 for the 21 locales) + `icu_decimal` + a `{{...}}`/`$t(...)` parser. Preserve the JSON files unchanged. For wasm, generate an ICU4X data blob for only the 21 locales (`icu_datagen`) rather than shipping `compiled_data` for every locale; load the 21 translation JSON files on demand (1.7 MB total, ~80 KB for `en`). Add a golden test that runs both i18next (Node) and the Rust runtime over every key × count ∈ {0,1,2,3,5,11,21,101} × 21 locales and diffs the output.

**Traps.** Plural lookup order; number formatting; nested `$t`; namespace separator; missing interpolation quirk; on-demand namespaces; **SSR language** (localStorage is invisible to the server); RTL direction (`i18n.dir` — `ar`/`he`); plugin languages with no JSON (fallback to `en`, display name from `Intl.DisplayNames`); version cache-buster on translation URLs.

---

## 6. Cross-cutting traps (these will bite before any single library does)

1. **SSR cannot read `localStorage`, but the UI's language, timezone, graph direction, open groups and dozens of preferences live there.** `i18next` detects `localStorage` first; `TimezoneProvider` reads `timezone`; graph direction/group state are per-DAG localStorage keys (`ui/src/constants/localStorage.ts:21-47`). Options: mirror these to cookies for SSR, or initialize signals to defaults and read localStorage in a post-hydration effect (visible flash, but hydration-safe). Pick one policy globally. [S1]
2. **Hydration determinism.** Any server/client difference in translated strings, date formatting, tzdb, CLDR, Mermaid ids or random ids breaks Dioxus hydration. Server and wasm must share the same Rust formatting/data crates. [S12]
3. **Font metrics are part of layout.** ELK node/edge widths depend on `canvas.measureText` with the system font and a 200 px floor. Choose a bundled font for deterministic SSR, or accept drift/flash. [S1]
4. **Plugin compatibility is a permanent JS boundary, not a temporary one.** `react_apps` and plugin actions are ESM bundles that set `globalThis.AirflowPlugin` (or `globalThis[name]`) to a **React component** and receive host props (`ui/src/pages/ReactPlugin.tsx:55-120`, `ui/src/components/PluginActions/PluginReactAction.tsx`). A Dioxus app cannot render them natively: it needs a React root/iframe bridge on plugin routes, permanently. Decide whether plugin routes stay on the React UI (route-level fallback) instead. [S1]
5. **The graph PNG is the only "HTML → image" need.** Everything else can be SVG/HTML. Keeping one tiny JS function is cheaper than reimplementing DOM serialization. [S1]
6. **Charts and logs are virtualized/canvas-like surfaces.** The Gantt and log view use `@tanstack/react-virtual`; the Rust UI needs equivalent windowing (or `content-visibility`) regardless of which chart renderer is chosen. Not in this report's dependency list, but it is the same "heavy widget" class. [S1]

---

## 7. Recommendation (short)

| Area | Decision | Choice |
|---|---|---|
| DAG layout | Pure Rust now | `elk-layout` 0.12.4, server-side (SSR + server fn), pinned + golden layouts vs elkjs 0.12.1 |
| DAG rendering | Pure Rust now | Dioxus RSX: HTML node cards + SVG edge layer; custom pan/zoom/fit/minimap |
| Graph PNG | Temporary JS | `html-to-image` 1.11.13, one call site; or SVG-only export |
| Charts | Pure Rust now | Four custom SVG components; no chart crate |
| Code view/diff | Pure Rust now | `syntect` 5.3 + `similar` 3.2 |
| JSON editing | Pure Rust now | textarea + `serde_json` validation/prettify |
| Markdown | Pure Rust now | `comrak` 1.3 (GFM options on) |
| Code fences | Pure Rust now | `syntect` (trimmed syntax set) |
| Math | Pure Rust now | `katex-rs` 0.4 + upstream KaTeX 0.19.1 CSS/fonts |
| Mermaid | Pure Rust now, gated | `merman` 0.11, forced dagre + classic; fall back to Mermaid.js only if the visual gate fails |
| ANSI logs | Pure Rust now | `ansi-str` 0.9 + non-SGR scanner + 256-color palette, or a small anser-compatible parser |
| SQL detection | Pure Rust now | `sqlparser` 0.63.0, `GenericDialect`; delete the WASM provider |
| YAML detection | Pure Rust now | `saphyr` 0.4 |
| Dates/timezones | Pure Rust now | `chrono` + `chrono-tz` (already in the workspace); `jiff` only if the maintainer approves a second datetime stack. Port 21 dayjs locale tables; ICU4X for numbers/lists + `formatjs_intl_relativetimeformat` for relative time |
| Colors | Remove with Monaco | `csscolorparser` + `palette` only if still needed |
| i18n | Pure Rust now | custom i18next-compatible runtime + `icu_plurals`/`icu_decimal`; keep upstream JSON |
| Plugins | Permanent JS boundary | React bridge/iframe, or keep plugin routes on the React UI |

**Sequencing:** (1) i18n + date/time foundation (used by everything, and the SSR traps are decided here); (2) Markdown/ANSI/SQL/YAML (read-only surfaces, low risk); (3) charts; (4) code viewer/editor; (5) graph (biggest port + ELK license decision); (6) Mermaid gate. Keep Monaco, Mermaid and html-to-image behind route/feature flags until each replacement passes its visual gate.

**What I would not port:** Gantt/Calendar to a chart library (they are not chart.js); `chartjs-adapter-dayjs-4` (unused); `remark-math`/`rehype-katex` (unused); `@visx/*` (two components, trivially replaced).

---

## 8. Open questions for the maintainer

1. **ELK license.** Is EPL-2.0 acceptable as a statically linked dependency of an Apache-2.0 project (with NOTICE and EPL source availability), or must we use an Apache/MIT layout engine (`elkrs`, `graphlay`, dagre) and accept layout drift? This decides the graph's foundation.
2. **Layout location.** Server-side layout (small client bundle, 50–300 ms round trip on group/direction changes) or client-side wasm ELK (1.5 MB gz, no round trip, closer to today's worker behavior)? Or SSR first paint + client re-layout?
3. **Fonts.** May the Rust UI bundle a webfont (e.g. Inter) for deterministic ELK text measurement, or must it keep the upstream system-ui stack (and accept approximate widths / post-hydration layout)?
4. **Editor scope.** Are folding and a Monaco-style find widget required in the read-only code/JSON views, or are line numbers + wrap + copy + browser find enough? Is a textarea acceptable for JSON editing?
5. **Mermaid parity bar.** Is "same diagram type and readable, within tolerance" enough for Merman 0.11 (Mermaid 12.3.0), or do we need pixel-level parity with 12.2.0? If the latter, keep Mermaid.js temporarily on doc routes.
6. **Plugin routes.** Should `react_apps`/plugin actions remain on the React UI (route-level fallback) instead of hosting a React runtime inside Dioxus? This is the largest permanent JS boundary.
7. **SSR preferences.** Cookies for language/timezone/graph preferences, or client-only defaults + post-hydration swap? This affects every page and i18n implementation.
8. **PNG export.** Is an SVG download acceptable, or is a pixel-identical PNG required? If PNG, approve the one-function `html-to-image` interop (or fund a separate SVG-native exporter).
9. **ICU/FormatJS data.** Is adding ICU4X (Unicode-3.0 data) plus `formatjs_intl_relativetimeformat` (BSD-3-Clause, 0.2.x) acceptable, or should number/relative formatting be hand-rolled for the 21 locales? The official `icu_relativetime` 0.1.4 is not an option without pinning the whole app to ICU4X 1.4.
10. **Date library.** Stay on the workspace's `chrono`/`chrono-tz`, or introduce `jiff` for the UI (smaller wasm, bundled tzdb, DST-safe) and accept two datetime stacks?

---

## Sources

- [S1] Upstream UI snapshot, Airflow 3.4.0rc3, commit `619a787ac81e8b7c8a9102fc78e3f0b00625d04e`; all `ui/src/...` citations above. Upstream: `apache/airflow@3.4.0:airflow-core/src/airflow/ui`.
- [S2] `ui/package.json` and `ui/pnpm-lock.yaml` (resolved versions: `@xyflow/react@12.12.0`, `elkjs@0.12.1`, `chart.js@4.6.1`, `monaco-editor@0.57.0`, `mermaid@12.2.0`, `katex@0.19.1`, `@guanmingchiu/sqlparser-ts@0.63.0`, `anser@2.3.5`, `html-to-image@1.11.13`, `i18next@26.5.12`, `dayjs@1.11.23`).
- [S3] unpkg raw dist files (sizes measured 2026-12-04): `https://unpkg.com/mermaid@12.2.0/dist/mermaid.min.js`, `.../elkjs@0.12.1/lib/elk-worker.min.js`, `.../chart.js@4.6.1/dist/chart.umd.js`, `.../katex@0.19.1/dist/katex.min.js`, `.../html-to-image@1.11.13/dist/html-to-image.js`, `.../i18next@26.5.12/dist/umd/i18next.min.js`, `.../dayjs@1.11.23/dayjs.min.js`, `.../monaco-editor@0.57.0/min/vs/editor/editor.main.css`; npm registry `dist.unpackedSize` for `monaco-editor`, `mermaid`, `@guanmingchiu/sqlparser-ts`, `anser`.
- [S4] ELK edge routing reference: `https://eclipse.dev/elk/reference/options/org-eclipse-elk-edgeRouting.html`; port behavior `org-eclipse-elk-alg-layered-0.12.4/src/org/eclipse/elk/alg/layered/p5edges/edge_router_factory.rs:35-39`.
- [S5] `elk-layout` 0.12.4, crates.io: `https://crates.io/crates/elk-layout/0.12.4`; README: `https://github.com/openedges/elk-rs` (parity claims, wasm size, EPL-2.0 license); docs.rs: `https://docs.rs/elk-layout/0.12.4/elk_layout/`.
- [S6] `org-eclipse-elk-alg-layered` 0.12.4, crates.io: `https://crates.io/crates/org-eclipse-elk-alg-layered`.
- [S7] `graphlay` 0.5.0, crates.io: `https://crates.io/crates/graphlay`; README: `https://github.com/aarkue/graphlay`.
- [S8] `dugong` 0.12.0 and `dagre` 0.1.2, crates.io: `https://crates.io/crates/dugong`, `https://crates.io/crates/dagre`.
- [S9] `elkrs` 0.1.1, crates.io: `https://crates.io/crates/elkrs`.
- [S10] `dioxus-flow` 0.1.3, crates.io: `https://crates.io/crates/dioxus-flow`; README: `https://github.com/XiangpengHao/dioxus-flow`.
- [S11] Local smoke test with `elk-layout 0.12.4`: nested group graph with `hierarchyHandling`, `elk.padding`, `elk.portConstraints`, labels and sections; timing 100/500/1000 nodes. A reproducer is kept with the elk-layout smoke harness.
- [S12] Dioxus 0.7.10 (`https://crates.io/crates/dioxus`); SVG elements: `https://github.com/DioxusLabs/dioxus/blob/main/packages/html/src/elements.rs` (`svg`, `foreignObject`, `path`, etc.).
- [S13] `resvg` 0.50.0 / `usvg` 0.50.0: `https://crates.io/crates/resvg`; README `https://github.com/linebender/resvg`; no `<foreignObject>` implementation found in `usvg-0.50.0/src`.
- [S14] `charts-rs` 2.5.0: `https://crates.io/crates/charts-rs`; README `https://github.com/vicanso/charts-rs`; `YAxisConfig.formatter: Option<String>` at `charts-rs-2.5.0/src/charts/common.rs:652`.
- [S15] `plotters` 0.3.7: `https://crates.io/crates/plotters`.
- [S16] `syntect` 5.3.0: `https://crates.io/crates/syntect`; feature `default-fancy` (fancy-regex, no onig).
- [S17] `arborium` 2.18.2: `https://crates.io/crates/arborium`; docs `https://docs.rs/arborium/2.18.2/arborium/`; local wasm `cdylib` link failure with `ts_*` undefined symbols (rlib build passed).
- [S18] `similar` 3.2.1: `https://crates.io/crates/similar`.
- [S19] `ropey` 1.6.1: `https://crates.io/crates/ropey`.
- [S20] `dioxus-code` 0.1.2 / 0.2.0-alpha.4 and `dioxus-code-editor`: `https://crates.io/crates/dioxus-code`, `https://github.com/ealmloff/dioxus-code`.
- [S21] `react-markdown` 10.1.0: `https://github.com/remarkjs/react-markdown` (HTML escaped by default, `skipHtml`).
- [S22] `remark-gfm` 4.0.1: `https://github.com/remarkjs/remark-gfm` (autolink literals, footnotes, strikethrough, tables, tasklists).
- [S23] `comrak` 1.3.0: `https://crates.io/crates/comrak`; docs `https://docs.rs/comrak/1.3.0/comrak/`.
- [S24] `pulldown-cmark` 0.13.6: `https://crates.io/crates/pulldown-cmark`.
- [S25] `katex-rs` 0.4.0: `https://crates.io/crates/katex-rs`; README `https://github.com/katex-rs/katex-rs` (tracks KaTeX 0.19.1, emits HTML+MathML); local sample output confirmed `katex-display`/`katex-mathml`.
- [S26] RaTeX: `https://github.com/erweixin/RaTeX`; crates `ratex-*` 0.1.16.
- [S27] `merman` 0.11.0: `https://crates.io/crates/merman/0.11.0`; README (targets Mermaid 12.3.0, used by Zed); embedding guide `https://github.com/Latias94/merman/blob/main/docs/rendering/RUST_EMBEDDING.md`; security guide `https://github.com/Latias94/merman/blob/main/docs/security/RENDERING_SECURITY.md`.
- [S28] `ferrigura` 0.11.0: `https://crates.io/crates/ferrigura`; README `https://github.com/sebastian-software/ferrigura`.
- [S29] Merman rendering security: same as [S27] (`securityLevel` is a sanitization policy, not a sandbox).
- [S30] `ansi-str` 0.9.0: `https://crates.io/crates/ansi-str`; `get_blocks`/`AnsiBlock::style` API; local test of `Fixed(208)`/`Rgb(1,2,3)` and non-SGR leftovers.
- [S31] `@guanmingchiu/sqlparser-ts` 0.63.0: npm `https://registry.npmjs.org/@guanmingchiu/sqlparser-ts/0.63.0`; repo `https://github.com/guan404ming/sqlparser-ts` (`v0.63.0/Cargo.toml` pins `sqlparser = "0.63.0"`; `src/lib.rs` `validate_sql` uses `Parser::parse_sql`).
- [S32] `sqlparser` 0.63.0/0.64.0: `https://crates.io/crates/sqlparser`; local test `Parser::parse_sql(&GenericDialect{}, ...)`.
- [S33] `saphyr` 0.4.1: `https://crates.io/crates/saphyr`; local parse test of permissive inputs.
- [S34] `chrono` 0.4.45 / `chrono-tz` 0.10.4: `https://crates.io/crates/chrono`, `https://crates.io/crates/chrono-tz`; repo workspace `Cargo.toml` already lists `chrono` and `chrono-tz`.
- [S35] `jiff` 1.1.0: `https://crates.io/crates/jiff`; docs `https://docs.rs/jiff/1.1.0/jiff/`; measured tzdb smoke size.
- [S36] ICU4X: `https://crates.io/crates/icu/2.4.0`, `https://crates.io/crates/icu_plurals/2.4.0`, `https://crates.io/crates/icu_decimal/2.4.0`, `https://crates.io/crates/icu_list/2.4.0`; relative time: `https://crates.io/crates/formatjs_intl_relativetimeformat/0.2.4` (BSD-3-Clause) and `https://crates.io/crates/icu_relativetime/0.1.4` (depends on ICU4X `~1.4.0`).
- [S37] `csscolorparser` 0.9.2: `https://crates.io/crates/csscolorparser`; docs `https://docs.rs/csscolorparser/0.9.2/csscolorparser/` (CSS Color 4 formats); `palette` 0.7.7: `https://crates.io/crates/palette`.
- [S38] i18next 26.5.12 source: `https://unpkg.com/i18next@26.5.12/dist/cjs/i18next.js` (`PluralResolver.getSuffix`, `Translator.resolve`, `Interpolator`, `Formatter`).
- [S39] crates.io search for i18next/runtime alternatives (2026-12-04): `https://crates.io/api/v1/crates?q=i18next`; `fluent`, `rust-i18n`, `sonix-i18n` checked.
