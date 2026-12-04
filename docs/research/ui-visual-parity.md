# Visual parity with Airflow 3.4.0's Chakra v3 UI, in Dioxus + plain CSS

**Research date:** 2026-12-04  
**Upstream source:** Apache Airflow `3.4.0`, commit `619a787ac81e8b7c8a9102fc78e3f0b00625d04e` (2026-11-05), UI at `airflow-core/src/airflow/ui`.  
**Versions checked:** Chakra UI `3.37.0`, React `19.3.1`, `chakra-react-select` `6.1.3`, `react-resizable-panels` `4.15.3`, `react-icons` `5.7.0`, Playwright `1.64.1`; Dioxus `0.7.10` stable (`0.8.0-alpha.4` is the newest pre-release), `dioxus-cli` `0.7.11`, `dioxus-primitives` `v0.7` branch (crate version `0.0.1`), `icondata` `0.7.0`, ICU4X `2.4.0`.

This report was produced by reading the upstream source, loading the real theme through Chakra's `createSystem` in Bun, dumping the generated token CSS (557 base variables + 303 light + 303 dark semantic variables), rendering representative Chakra components to HTML/CSS, and measuring them in headless Chrome. Component counts come from a regex scan of the 1,059 TypeScript/TSX files; they are occurrence counts, not an AST-perfect inventory, and are accurate to within a handful per component.

---

## TL;DR

1. **Do not re-invent the token values.** Generate a `tokens.css` once from the pinned Chakra `3.37.0` config + Airflow's `theme.ts`, check it in, and load it as a static asset. The app build then needs no Node, no Tailwind, and no CSS-in-JS.
2. **Port the recipes, not the props.** Airflow does not use stock Chakra defaults: Button/IconButton are `sm` (36 px), Table is `sm` (8 px cells), Select is `sm` (36 px), Checkbox/Switch are `sm`, and Dialog is `xl` (max 896 px) with a tinted header. Reproducing Chakra's documented defaults will be visibly wrong.
3. **Use `dioxus-primitives` for behavior only.** It is unstyled, accessible, and covers dialog/menu/popover/tooltip/select/checkbox/switch/tabs/toast/calendar, but it has no styling, its dropdown menu has no submenu/radio/checkbox items, it has no tree/table/file-upload/editable/number-input/drawer, and its overlays do not do collision-aware positioning. Pair it with a Chakra-recipe CSS layer.
4. **The shell and portal theme must live on `<html>`.** Chakra's variables are emitted on `:where(html, .chakra-theme)`, and dark mode is a class on `<html>`. A `.dark` wrapper around only the app body will not theme dialogs, menus, toasts, or tooltips portaled to `document.body`.
5. **Keep a small React/Chakra plugin island.** Airflow's `react_apps` are UMD bundles that expect `globalThis.React`, `ReactDOM`, `ChakraUI`, `EmotionReact`, `ReactRouterDOM`, `ReactJSXRuntime`, and `ChakraUISystem`. A pure-Rust shell cannot load them as-is; treating this as a styling problem understates it.
6. **Icons must be copied from `react-icons@5.7.0`, not from a generic icon crate.** `icondata` matches Feather/Lucide but uses Font Awesome 6 while `react-icons/fa` is Font Awesome 5, uses MDI instead of Material Icons for `react-icons/md`, and lacks `go`, `hi2`, `io5`, and `pi`.
7. **Visual tests need a fixture API, not a live Airflow.** Relative times, durations, ordering, auto-refresh, and chart data all move. Run both UIs against the same fixed dataset and freeze the browser clock.
8. **Budget the heavy surfaces separately.** The bulk of the effort is not the 20 UI primitives; it is the 40-file TanStack Table layer, the 30-file React Flow/elkjs DAG graph, Chart.js dashboards, Monaco, and the i18n/CLDR text formatting.

---

## 1. What the Airflow theme actually is

Airflow does not ship a CSS theme. `src/theme.ts` builds a Chakra v3 "system" at runtime. Chakra v3 delegates interactive behavior to Ark UI (`@ark-ui/react` 5.39.0 in this lockfile), which is why menus, selects, popovers, and dialogs have collision-aware positioning and focus management that plain markup lacks.

- `defaultAirflowTheme` defines color tokens (`brand`, `gray`, all Tailwind 4 palettes), recipe overrides (`button`, `dialog`, `checkbox`, `select`, `switch`, `table`), and semantic colors (`brand`, generic statuses, 16 task/run state tokens, and palette aliases). See [`theme.ts#L33-L480`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L33-L480).
- `createTheme()` merges `defaultConfig` (Chakra's own token system), `defaultAirflowTheme`, and the optional deployment `Theme` from config. See [`theme.ts#L482-L503`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L482-L503) and [`ChakraCustomProvider.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/context/ChakraCustomProvider.tsx).
- Chakra emits all of this as CSS custom properties on `:where(html, .chakra-theme)`, plus light/dark overrides, at `@layer tokens`, in `@layer reset,base,tokens,recipes`. The exact selectors in the generated CSS are `:root, .light` and `.dark, .dark .chakra-theme:not(.light)`. This is Chakra's `cssVarsPrefix: "chakra"` and `cssVarsRoot: ":where(html, .chakra-theme)"`; see [`theme/index.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/index.js) and [`preset-base.js#L158-L160`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/preset-base.js).
- The generated contract is **557 base variables** (322 colors, 91 sizes, 34 spacing, 23 font-related, 14 radii, 13 z-index, etc.) and **303 semantic variables per mode** (light/dark).

This means the cheapest correct path is to treat the generated CSS as the source of truth, not to hand-copy `theme.ts` into Rust constants.

### 1.1 Recommended provenance

Check in a generated `assets/chakra-3.37.0-airflow-3.4.0.css` with a header like:

```css
/* Generated from @chakra-ui/react@3.37.0 + airflow 3.4.0 src/theme.ts.
   Do not edit by hand. Regenerate only when either pin changes. */
```

The generator can be a one-off Bun/Node script kept outside the app build (or a Rust `xtask` that reads a checked-in token JSON). `dx build` then only copies static CSS.

---

## 2. Token contract

### 2.1 Naming rules

Chakra's token path maps to a kebab-case CSS variable with the `chakra` prefix:

| Token path | CSS custom property |
|---|---|
| `colors.brand.600` | `--chakra-colors-brand-600` |
| `colors.up_for_retry.focusRing` | `--chakra-colors-up_for_retry-focus-ring` |
| `colors.bg.muted` | `--chakra-colors-bg-muted` |
| `spacing.3.5` | `--chakra-spacing-3\.5` (the dot is escaped) |
| `radii.l2` | `--chakra-radii-l2` → `var(--chakra-radii-sm)` |
| `fontSizes.sm` | `--chakra-font-sizes-sm` |
| `shadows.md` | `--chakra-shadows-md` |
| `breakpoints.md` | `--chakra-breakpoints-md` |
| `zIndex.popover` | `--chakra-z-index-popover` |
| `colors.colorPalette.solid` | `--chakra-colors-color-palette-solid` (virtual, per element) |

Two naming traps: `focusRing` becomes `focus-ring`, but `up_for_retry` and `upstream_failed` keep their underscores. `3.5` is escaped as `3\.5`; never normalize it to `3-5`.

The base token rule uses `:where(html, .chakra-theme)`, so it has zero specificity; semantic light/dark rules use `:root,.light` and `.dark,...` with normal specificity. This is why unlayered app CSS easily overrides tokens and why keeping the layer order matters.

`colorPalette.*` is not a global token. Chakra emits a block of `--chakra-colors-color-palette-*` variables **on the element that has a `colorPalette` prop**, pointing at the selected palette; children inherit. Airflow uses only seven roles in source: `solid`, `contrast`, `fg`, `muted`, `subtle`, `emphasized`, `focusRing` (plus `border` in stock Chakra recipes, which Airflow's custom state palettes do not define).

### 2.2 Brand and gray ramps

Airflow's `brand` is a custom blue-gray; `gray` is a modified Tailwind ramp with improved contrast. Values are `oklch`; hex is an approximate sRGB conversion for review only.

| Step | brand (oklch) | brand hex | gray (oklch) | gray hex |
|---|---|---|---|---|
| 50 | `oklch(0.98 0.006 248.717)` | `#f5f9fc` | `oklch(0.985 0.004 253)` | `#f8fafd` |
| 100 | `oklch(0.962 0.012 249.460)` | `#edf3fa` | `oklch(0.955 0.006 253)` | `#edf0f4` |
| 200 | `oklch(0.923 0.023 255.082)` | `#dce7f5` | `oklch(0.915 0.01 253)` | `#dee3ea` |
| 300 | `oklch(0.865 0.039 252.420)` | `#c1d5ec` | `oklch(0.85 0.016 253)` | `#c7cfd8` |
| 400 | `oklch(0.705 0.066 256.378)` | `#85a2c9` | `oklch(0.75 0.025 252)` | `#a3afbe` |
| 500 | `oklch(0.575 0.08 257.759)` | `#5b7aa8` | `oklch(0.63 0.042 252)` | `#778ba2` |
| 600 | `oklch(0.469 0.084 257.657)` | `#3c5b89` | `oklch(0.45 0.055 251)` | `#3e5873` |
| 700 | `oklch(0.399 0.084 257.850)` | `#294874` | `oklch(0.35 0.045 251)` | `#293c51` |
| 800 | `oklch(0.324 0.072 260.329)` | `#1d3358` | `oklch(0.28 0.035 251)` | `#1c2a3a` |
| 900 | `oklch(0.259 0.062 265.566)` | `#152242` | `oklch(0.18 0.03 251)` | `#07121e` |
| 950 | `oklch(0.179 0.05 265.487)` | `#071027` | `oklch(0.11 0.025 251)` | `#01050c` |

`black` is **not** `#000`: it is `oklch(0.23185 0.0323 266.44)` ≈ `#161d2d`, specifically to make dark mode a blue-black rather than pure black. `white` is `#FFFFFF`. Source: [`theme.ts#L47-L74`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L47-L74).

### 2.3 Task/run state colors

Every state uses `generateSemanticTokens(color)`: `solid` = `{colors.<palette>.600}` in **both** modes; `contrast` = white in both modes; `fg` = 800 (light) / 200 (dark); `muted` = 200/800; `subtle` = 100/900; `emphasized` = 300/700; `focusRing` = 800/200. There is **no `border` role** for these custom palettes. Source: [`theme.ts#L33-L41`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L33-L41) and [`theme.ts#L438-L454`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L438-L454).

| Token | Palette | `solid` (600, same both modes) | `fg` light / dark | `subtle` light / dark | `emphasized` light / dark |
|---|---|---|---|---|---|
| `active` | `blue` | `blue.600` `#155dfc` | `blue.800` / `blue.200` | `blue.100` / `blue.900` | `blue.300` / `blue.700` |
| `success` | `green` | `green.600` `#007600` | `green.800` / `green.200` | `green.100` / `green.900` | `green.300` / `green.700` |
| `failed` | `red` | `red.600` `#e7000b` | `red.800` / `red.200` | `red.100` / `red.900` | `red.300` / `red.700` |
| `queued` | `stone` | `stone.600` `#57534d` | `stone.800` / `stone.200` | `stone.100` / `stone.900` | `stone.300` / `stone.700` |
| `skipped` | `pink` | `pink.600` `#e60076` | `pink.800` / `pink.200` | `pink.100` / `pink.900` | `pink.300` / `pink.700` |
| `up_for_reschedule` | `sky` | `sky.600` `#0084d1` | `sky.800` / `sky.200` | `sky.100` / `sky.900` | `sky.300` / `sky.700` |
| `up_for_retry` | `yellow` | `yellow.600` `#d08700` | `yellow.800` / `yellow.200` | `yellow.100` / `yellow.900` | `yellow.300` / `yellow.700` |
| `upstream_failed` | `amber` | `amber.600` `#e17100` | `amber.800` / `amber.200` | `amber.100` / `amber.900` | `amber.300` / `amber.700` |
| `running` | `cyan` | `cyan.600` `#0092b8` | `cyan.800` / `cyan.200` | `cyan.100` / `cyan.900` | `cyan.300` / `cyan.700` |
| `restarting` | `violet` | `violet.600` `#7f22fe` | `violet.800` / `violet.200` | `violet.100` / `violet.900` | `violet.300` / `violet.700` |
| `deferred` | `purple` | `purple.600` `#9810fa` | `purple.800` / `purple.200` | `purple.100` / `purple.900` | `purple.300` / `purple.700` |
| `awaiting_input` | `orange` | `orange.600` `#d93f0a` | `orange.800` / `orange.200` | `orange.100` / `orange.900` | `orange.300` / `orange.700` |
| `scheduled` | `zinc` | `zinc.600` `#52525c` | `zinc.800` / `zinc.200` | `zinc.100` / `zinc.900` | `zinc.300` / `zinc.700` |
| `none` | `gray` | `gray.600` `#3e5873` | `gray.800` / `gray.200` | `gray.100` / `gray.900` | `gray.300` / `gray.700` |
| `no_status` | `gray` | `gray.600` `#3e5873` | `gray.800` / `gray.200` | `gray.100` / `gray.900` | `gray.300` / `gray.700` |
| `removed` | `slate` | `slate.600` `#45556c` | `slate.800` / `slate.200` | `slate.100` / `slate.900` | `slate.300` / `slate.700` |
| `brand` | `brand` | `brand.600` `#3c5b89` | `brand.800` / `brand.200` | `brand.100` / `brand.900` | `brand.300` / `brand.700` |
| `danger` | `red` | `red.600` `#e7000b` | `red.800` / `red.200` | `red.100` / `red.900` | `red.300` / `red.700` |
| `info` | `blue` | `blue.600` `#155dfc` | `blue.800` / `blue.200` | `blue.100` / `blue.900` | `blue.300` / `blue.700` |
| `warning` | `amber` | `amber.600` `#e17100` | `amber.800` / `amber.200` | `amber.100` / `amber.900` | `amber.300` / `amber.700` |
| `error` | `red` | `red.600` `#e7000b` | `red.800` / `red.200` | `red.100` / `red.900` | `red.300` / `red.700` |

For each row, emit `--chakra-colors-<token>-{solid,contrast,fg,muted,subtle,emphasized,focus-ring}`; for example `--chakra-colors-up_for_retry-solid` and `--chakra-colors-up_for_retry-focus-ring`. There is no `<token>-border`.

`contrast` is white for every row, including yellow/amber/cyan/sky. That has an accessibility consequence; see §4.5. Note that `green.300`–`green.700` are custom values (the rest of the ramp is Tailwind 4), so substituting Tailwind's green changes `success`.

### 2.4 Generic semantic colors

| CSS variable | Light | Dark |
|---|---|---|
| `--chakra-colors-bg` | `white` | `black` (`#161d2d`) |
| `--chakra-colors-bg-subtle` | `gray.50` `#f8fafd` | `gray.950` `#01050c` |
| `--chakra-colors-bg-muted` | `gray.100` `#edf0f4` | `gray.900` `#07121e` |
| `--chakra-colors-bg-emphasized` | `gray.200` `#dee3ea` | `gray.800` `#1c2a3a` |
| `--chakra-colors-bg-inverted` | `black` | `white` |
| `--chakra-colors-bg-panel` | `white` | `gray.950` `#01050c` |
| `--chakra-colors-bg-error` | `red.50` `#fef2f2` | `red.950` `#460809` |
| `--chakra-colors-bg-warning` | `orange.50` `#fdf9ef` | `orange.950` `#401b00` |
| `--chakra-colors-bg-success` | `green.50` `#f0fdf4` | `green.950` `#032e15` |
| `--chakra-colors-bg-info` | `blue.50` `#eff6ff` | `blue.950` `#162456` |
| `--chakra-colors-fg` | `black` | `gray.50` `#f8fafd` |
| `--chakra-colors-fg-muted` | `gray.600` `#3e5873` | `gray.400` `#a3afbe` |
| `--chakra-colors-fg-subtle` | `gray.400` `#a3afbe` | `gray.500` `#778ba2` |
| `--chakra-colors-fg-inverted` | `gray.50` `#f8fafd` | `black` |
| `--chakra-colors-fg-error` | `red.500` `#fb2c36` | `red.400` `#ff6467` |
| `--chakra-colors-fg-warning` | `orange.600` `#d93f0a` | `orange.300` `#fcc673` |
| `--chakra-colors-fg-success` | `green.600` `#007600` | `green.300` `#2ecd74` |
| `--chakra-colors-fg-info` | `blue.600` `#155dfc` | `blue.300` `#8ec5ff` |
| `--chakra-colors-border` | `gray.200` `#dee3ea` | `gray.800` `#1c2a3a` |
| `--chakra-colors-border-muted` | `gray.100` `#edf0f4` | `gray.900` `#07121e` |
| `--chakra-colors-border-subtle` | `gray.50` `#f8fafd` | `gray.950` `#01050c` |
| `--chakra-colors-border-emphasized` | `gray.300` `#c7cfd8` | `gray.700` `#293c51` |
| `--chakra-colors-border-inverted` | `gray.800` `#1c2a3a` | `gray.200` `#dee3ea` |
| `--chakra-colors-border-error` | `red.500` `#fb2c36` | `red.400` `#ff6467` |
| `--chakra-colors-border-warning` | `orange.500` `#ea5800` | `orange.400` `#ed9740` |
| `--chakra-colors-border-success` | `green.500` `#008a00` | `green.400` `#00a837` |
| `--chakra-colors-border-info` | `blue.500` `#2b7fff` | `blue.400` `#51a2ff` |

Source: Chakra [`semantic-tokens/colors.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/semantic-tokens/colors.js), with the Airflow palette overrides applied.

### 2.5 Typography, spacing, radii, shadows, breakpoints

Chakra's default font stack is:

```
Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif,
"Apple Color Emoji", "Segoe UI Emoji", "Segoe UI Symbol"
```

The mono stack is `SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace`. Airflow **does not load Inter** (no `@font-face`, no Google Fonts, no bundled font in `index.html` or `public/`), so real users see the host fallback unless Inter happens to be installed. This is a font-determinism trap; see §5.

Text styles (Chakra `textStyle`), which are not the same as the raw `lineHeights` tokens:

| textStyle | font size | line height |
|---|---|---|
| `2xs` | 10 px | 12 px |
| `xs` | 12 px | 16 px |
| `sm` | 14 px | 20 px |
| `md` | 16 px | 24 px |
| `lg` | 18 px | 28 px |
| `xl` | 20 px | 30 px |
| `2xl` | 24 px | 32 px |
| `3xl` | 30 px | 38 px |
| `4xl` | 36 px | 44 px |

Spacing is the standard 4 px-based Chakra scale: `0.5`=2, `1`=4, `1.5`=6, `2`=8, `2.5`=10, `3`=12, `3.5`=14, `4`=16, `5`=20, `6`=24, `8`=32, `10`=40, `12`=48, `16`=64, `20`=80, `24`=96 px, up to `96`=384 px.

| Radii token | Value | Note |
|---|---|---|
| `none` | 0 | |
| `2xs` | 1 px | |
| `xs` | 2 px | semantic `l1` |
| `sm` | 4 px | semantic `l2`; Button/Input/Badge |
| `md` | 6 px | semantic `l3`; Dialog/Popover |
| `lg` | 8 px | |
| `xl` | 12 px | |
| `2xl` | 16 px | |
| `3xl` | 24 px | |
| `4xl` | 32 px | |
| `full` | 9999 px | StateBadge, Circle |

Shadows (logical values; Chakra emits these via `color-mix` with the palette vars):

| Token | Light | Dark |
|---|---|---|
| `xs` | `0 1px 2px gray.900/10, 0 0 1px gray.900/20` | `0 1px 1px black/64, 0 0 1px inset gray.300/20` |
| `sm` | `0 2px 4px gray.900/10, 0 0 1px gray.900/30` | `0 2px 4px black/64, 0 0 1px inset gray.300/30` |
| `md` | `0 4px 8px gray.900/10, 0 0 1px gray.900/30` | `0 4px 8px black/64, 0 0 1px inset gray.300/30` |
| `lg` | `0 8px 16px gray.900/10, 0 0 1px gray.900/30` | `0 8px 16px black/64, 0 0 1px inset gray.300/30` |
| `xl` | `0 16px 24px gray.900/10, 0 0 1px gray.900/30` | `0 16px 24px black/64, 0 0 1px inset gray.300/30` |
| `2xl` | `0 24px 40px gray.900/16, 0 0 1px gray.900/30` | `0 24px 40px black/64, 0 0 1px inset gray.300/30` |
| `inner` | `inset 0 2px 4px black/5` | `inset 0 2px 4px black` |
| `inset` | `inset 0 0 0 1px black/5` | `inset 0 0 0 1px gray.300/5` |

Breakpoints are **480 / 768 / 1024 / 1280 / 1536 px** for `sm`/`md`/`lg`/`xl`/`2xl`. Note that Chakra's `sm` is 480 px, not Tailwind's 640 px; responsive props will switch at different widths if you assume Tailwind.

Z-index: `docked` 10, `dropdown` 1000, `sticky` 1100, `banner` 1200, `overlay` 1300, `modal` 1400, `popover` 1500, `skipNav` 1600, `toast` 1700, `tooltip` 1800.

Durations: `fastest` 50 ms, `faster` 100, `fast` 150, `moderate` 200, `slow` 300, `slower` 400, `slowest` 500. Easings: `ease-in` `cubic-bezier(0.42,0,1,1)`, `ease-out` `cubic-bezier(0,0,0.58,1)`, `ease-in-out` `cubic-bezier(0.42,0,0.58,1)`, `ease-in-smooth` `cubic-bezier(0.32,0.72,0,1)`.

### 2.6 Minimal `tokens.css` shape

```css
@layer reset, base, tokens, recipes;

:where(html, .chakra-theme) {
  --chakra-colors-brand-50: oklch(0.98 0.006 248.717);
  /* ... every base token ... */
  --chakra-fonts-body: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI",
    Helvetica, Arial, sans-serif, "Apple Color Emoji", "Segoe UI Emoji",
    "Segoe UI Symbol";
  --chakra-spacing-4: 1rem;
  --chakra-sizes-9: 2.25rem;
  --chakra-radii-l2: var(--chakra-radii-sm);
}

:root, .light {
  --chakra-colors-bg: var(--chakra-colors-white);
  --chakra-colors-fg: var(--chakra-colors-black);
  --chakra-colors-border: var(--chakra-colors-gray-200);
  /* ... every semantic light token ... */
}

.dark, .dark .chakra-theme:not(.light) {
  --chakra-colors-bg: var(--chakra-colors-black);
  --chakra-colors-fg: var(--chakra-colors-gray-50);
  --chakra-colors-border: var(--chakra-colors-gray-800);
  /* ... every semantic dark token ... */
}

html {
  color: var(--chakra-colors-fg);
  background: var(--chakra-colors-bg);
  line-height: 1.5;
  color-scheme: light;
}

.dark { color-scheme: dark; }
```

Custom deployment themes only need to override the palette variables (`--chakra-colors-brand-*`, `--chakra-colors-gray-*`, `--chakra-colors-black`, `--chakra-colors-white`); the semantic variables reference the palette vars, so they follow automatically. The backend schema limits custom tokens to `brand`, `gray`, `black`, and `white`; see [`Theme` in the generated types](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/openapi-gen/requests/types.gen.ts#L3442-L3478). User `globalCss` can be emitted as a separate `<style>` after the token sheet, as upstream does.

### 2.7 Dark mode

Upstream uses `next-themes` with `attribute="class"` and `disableTransitionOnChange`:

- `ColorModeProvider` passes `attribute="class"`; see [`ColorModeProvider.tsx#L20-L22`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/context/colorMode/ColorModeProvider.tsx#L20-L22).
- `next-themes` defaults to `storageKey: "theme"`, `defaultTheme: "system"`, class names `light`/`dark`, and injects a pre-hydration script that reads `localStorage.theme` and sets the class on `<html>` plus `style.colorScheme`; see [`next-themes@0.4.6 dist/index.mjs`](https://unpkg.com/next-themes@0.4.6/dist/index.mjs).
- Chakra's dark condition is `.dark &, .dark .chakra-theme:not(.light) &`; see [`preset-base.js#L158`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/preset-base.js).

For Dioxus, the theme class **must be on `<html>` before first paint** so portaled overlays inherit it. If the app only uses Rust and cookies, the server can read a `theme` cookie and render `<html class="dark" style="color-scheme: dark">`; if you want to preserve the existing React preference, read `localStorage.theme` with a tiny inline head script, exactly as `next-themes` does. This is one of the few places where a 5–10 line JS bootstrap is justified; see §6.

One extra quirk: the custom favicon (`theme.icon` / `theme.icon_dark_mode`) follows the **system** `prefers-color-scheme`, not the in-app theme, while the nav `Logo` follows the in-app `colorMode`. See [`BaseLayout.tsx#L60-L101`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/layouts/BaseLayout.tsx#L60-L101) and [`Logo.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/components/Logo.tsx).

### 2.8 Token traps

- `black` is a blue-black, not `#000`.
- `bg.panel` in dark is `gray.950` (`#01050c`), nearly black. Airflow's dialog overrides `content.bg` to `bg` (`#161d2d`) specifically so dialogs are not darker than the page; menus/popovers still use `bg.panel`. See [`theme.ts#L364-L399`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L364-L399).
- Airflow's custom state palettes have no `border` role. `colorPalette.border` on a state palette resolves to an undefined variable; the stock Chakra recipes that reference it will fall back badly.
- `solid` is 600 in both modes; `contrast` is white in both modes. Four state badges fail WCAG AA as a result (§4.5).
- `fg.subtle` is `gray.400` in light mode: 2.23:1 on white. It is fine for large decorative shapes, not for 14 px text or essential icons.
- `border` is `gray.200` in light mode: 1.29:1 on white. Input outlines and table separators are deliberately low contrast; do not "fix" this if pixel parity is the goal, but do not rely on it for accessibility.
- `brand.muted` (nav background) is `brand.200` in light and `brand.800` in dark, not `bg.muted`.
- The generated CSS uses `color-mix()` for shadows; converting those to plain rgba may shift colors. Keep the generated declarations.

---

## 3. Component inventory

Scale of the existing UI:

- 1,059 TS/TSX files; 343 under `pages/`, 306 under `components/`.
- 429 files import `@chakra-ui/react` directly; 257 import the local `src/system-components` wrappers.
- 2,296 Chakra JSX occurrences across 59 component symbols (including tests; production-only counts are within a few percent).
- 67 route entries in `router.tsx`.

Counts below are JSX tag occurrences / files containing the tag. They include test files (`*.test.*`); excluding them changes most counts by 0–5. They include subcomponents (`<Table.Cell>` counts as Table). Where a component is almost always used through a wrapper (`Dialog`, `Tooltip`, `Menu`, `Popover`), the wrapper's usages are included.

### 3.1 Chakra component families

| Family / component | Uses | Files | Dioxus plan |
|---|---:|---:|---|
| `Box` | 401 | 171 | Plain `<div>` + class; no generic prop emulation |
| `Text` | 342 | 141 | `<p>`/`<span>` + class; inherits body |
| `Table` (Cell 198, Row 101) | 347 | 14 | Semantic `<table>` + CSS; table engine in Rust |
| `HStack` | 207 | 114 | Flex row; default gap 8 px |
| `Button` | 136 | 97 | CSS recipe; `sm` default |
| `Select` (Chakra) | 141 | 20 | `dioxus-primitives` Select / SelectMulti |
| `Flex` | 108 | 74 | Flex + class |
| `VStack` | 98 | 69 | Flex column; default gap 8 px |
| `Field` (Root/Label/HelperText/ErrorText) | 77 | 16 | Accessible field wrapper; CSS |
| `Heading` | 54 | 49 | `<h1>`–`<h6>` + text style; default `xl` |
| `IconButton` | 81 | 64 | Same recipe as Button with `px/py 0` |
| `Stack` | 44 | 21 | Flex; default gap 8 px |
| `Link` | 36 | 30 | `<a>` + CSS; router link wrapper |
| `Accordion` | 33 | 9 | `dioxus-primitives` Accordion |
| `Dialog` | 31 | 6 | `dioxus-primitives` Dialog + CSS |
| `Badge` | 29 | 23 | `<span>` + CSS; StateBadge special case |
| `Skeleton` | 29 | 23 | CSS pulse/shine |
| `ActionBar` | 28 | 7 | Build (selection toolbar) |
| `RadioCard` | 27 | 2 | RadioGroup + card markup |
| `Icon` | 26 | 13 | SVG wrapper, 1em default |
| `Input` | 23 | 21 | Native input + CSS; `md` default |
| `Spacer` | 21 | 7 | `flex: 1` |
| `Separator` | 17 (+2 panel handles) | 13 | CSS border |
| `Code` | 17 | 15 | `<code>` + badge recipe |
| `Portal` | 15 | 15 | Dioxus portal |
| `Checkbox` | 15 | 8 | `dioxus-primitives` Checkbox; `sm` |
| `ClipboardRoot` | 14 | 11 | `navigator.clipboard` via web-sys |
| `Alert` | 11 | 9 | Markup + CSS |
| `Spinner` | 10 | 9 | CSS spin |
| `Stat` | 10 | 2 | Markup + CSS |
| `FileUpload` | 10 | 1 | Native input + drag/drop; build |
| `Menu` | 81 | 20 | `dioxus-primitives` DropdownMenu + submenu/radio extension |
| `Tooltip` | 79 | 56 | `dioxus-primitives` Tooltip + arrow |
| `Popover` | 74 | 16 | `dioxus-primitives` Popover + anchored CSS |
| `TreeView` | 9 | 1 | Build ARIA tree (no primitive) |
| `GridItem` | 9 | 2 | CSS grid |
| `Textarea` | 8 | 7 | Native textarea + CSS |
| `Drawer` | 8 | 1 | Dialog + slide CSS (no primitive) |
| `CloseButton` | 8 | 8 | Button recipe |
| `Center` | 7 | 5 | CSS flex center |
| `Grid` | 6 | 4 | CSS grid |
| `Toast` | 6 | 1 | `dioxus-primitives` Toast |
| `ButtonGroup` | 5 | 5 | CSS inline flex |
| `InputGroup` | 4 | 4 | CSS wrapper |
| `List` | 3 | 1 | Markup + CSS |
| `Editable` | 3 | 1 | Build (input/preview toggle) |
| `LinkOverlay` | 3 | 3 | `<a>` absolute overlay |
| `Image` | 2 | 2 | `<img>` |
| `SimpleGrid` | 2 | 2 | CSS grid |
| `Circle` | 2 | 1 | CSS circle |
| `Container` | 2 | 2 | CSS max-width |
| `VisuallyHidden` | 2 | 2 | `.sr-only` |
| `StackSeparator` | 2 | 2 | CSS |
| `Kbd`, `Mark` | 1 each | 1 each | Markup + CSS |
| `chakra` factory | 19 | 4 | Native element + class |

Not in the table but used through wrappers: `NumberInput` (custom), `Progress` (custom), `SegmentedControl` (custom), `ResizableWrapper` (custom), `RouterLink` (custom).

### 3.2 Local `system-components` wrappers

Airflow wraps Chakra to add defaults and behavior: `Accordion`, `ActionBar`, `Alert`, `ButtonGroupToggle`, `Checkbox`, `Clipboard`, `Dialog`, `IconButton`, `InputWithAddon`, `LazyClipboard`, `Menu`, `Modal`, `NumberInput`, `Pagination`, `Popover`, `ProgressBar`, `RadioCard`, `ResetButton`, `ResizableWrapper`, `RouterLink`, `SegmentedControl`, `Select`, `Switch`, `Toaster`, `Tooltip`.

These wrappers are where much of the visual contract lives. For example:

- `Dialog.Content` always portals, optionally renders a backdrop, and uses the theme's `xl` default; see [`Dialog/Content.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/system-components/Dialog/Content.tsx).
- `Tooltip` always adds a portal, an arrow, and `zIndex="tooltip"`; see [`Tooltip.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/system-components/Tooltip.tsx).
- `Select.Trigger` adds the clear button and RTL overrides for the indicator group; see [`Select/Trigger.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/system-components/Select/Trigger.tsx).

A Dioxus component kit should preserve these defaults, not just the base Chakra component.

### 3.3 `chakra-react-select`, `react-resizable-panels`

- `chakra-react-select@6.1.3` is imported in 14 files (11 non-test). It provides the searchable/async/creatable selects: `SearchSelect`, `TeamSelector`, `TimezoneSelector`, `LanguageSelector`, `FieldDropdown`, `FieldMultiSelect`, `MultiSelectPill` (filter bar). `dioxus-primitives` has `Select`, `SelectMulti`, and `Combobox`; basic search/multi-select maps, but async loading, creatable tags, grouped options, custom `chakraComponents` rendering, and the exact react-select popup styling do not. Budget a custom combobox layer.
- `react-resizable-panels@4.15.3` is used in only two layouts (`DetailsLayout`, `AssetLayout`): 2 groups, 4 panels, 2 handles. It persists layouts and supports keyboard resizing. Replace with a Rust pointer/keyboard splitter; do not port the library.
- `@tanstack/react-table` is imported in 40 files and `@tanstack/react-virtual` in 8. This is the real data-grid dependency; it has no Dioxus equivalent. The visual table is easy; sorting/filtering/pagination/virtualization/URL state is the work.

### 3.4 Icons

`react-icons@5.7.0` is the only icon source. Across the UI:

| Set | Imported | Rendered | Notes |
|---|---:|---:|---|
| `fi` (Feather) | 63 | 54 | Most common; 2 px stroke, 24×24 |
| `md` (Material Icons) | 51 | 51 | 24×24 fill |
| `lu` (Lucide) | 22 | 22 | 24×24, 2 px stroke |
| `pi` (Phosphor) | 7 | 7 | mixed weights |
| `hi2`, `hi` (Heroicons) | 3+2 | 3+2 | 24/20 px variants |
| `fa` (Font Awesome 5) | 2 | 2 | 320×512 viewBox |
| `ai`, `bi`, `bs`, `cg`, `go`, `io5`, `ri`, `tb`, `ti` | 1–2 each | 0–2 | `ti` imported but unused; `ri` has one unused |

Total: **164 distinct icons imported, 151 actually rendered**, across 16 sets.

Shipping without JS:

- The `react-icons` package stores each icon as a `GenIcon` JSON tree in `package/<set>/index.mjs`: `{tag:"svg", attr:{viewBox, fill, stroke, strokeWidth, ...}, child:[...]}`. This is exactly the SVG you need.
- Generate an SVG sprite at development time: one `<symbol id="fi-activity" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" ...>` per icon, containing the same children. A Rust `Icon` component renders `<svg class="chakra-icon" ...><use href="/static/icons.svg#fi-activity"/></svg>`.
- Keep the outer-SVG presentation attributes (`fill`, `stroke`, `stroke-width`, `stroke-linecap`, `stroke-linejoin`, `viewBox`) per icon. Do not assume 24×24/currentColor: `FaChevronLeft` is 320×512 fill, `Md` icons are 24×24 fill, Feather/Lucide are stroke-based.
- Chakra's `Icon` wrapper adds `display:inline-block; line-height:1em; flex-shrink:0; color:currentcolor; vertical-align:middle`; react-icons defaults to `width/height:1em`. Reproduce both.
- Inline the handful of above-the-fold icons (Nav, state icons) if an extra sprite request is undesirable; sprite the rest.
- The Airflow logo is not a react-icon: `AirflowPin` is a `createIcon` with `viewBox="0 0 35 35"` and hardcoded fills (`#017cee`, `#00ad46`, `#04d659`, `#e43921`, `#ff7557`, `#0cb6ff`, `#4a4848`). Ship it inline; see [`AirflowPin.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/assets/AirflowPin.tsx).

Why not `icondata`/`dioxus-free-icons`:

- `icondata@0.7.0` matches Feather and Lucide exactly for the icons checked (`LuChevronDown` is byte-for-byte the same path), but:
  - `react-icons/fa` is Font Awesome **5**; `icondata`'s `FaChevronLeft` is Font Awesome **6** (different path).
  - `react-icons/md` is Material Icons (`MdDateRange`); `icondata`'s `Mdi*` is Material Design Icons, a different set.
  - `go`, `hi2`, `io5`, and `pi` are absent.
- Using `icondata` would silently change geometry for the most visible icons. Generate from `react-icons@5.7.0` instead.
- Licenses: `react-icons` itself is MIT, but the icon sets carry their own licenses (Feather MIT, Lucide ISC, Font Awesome icons CC BY 4.0, etc.). If you vendor SVGs, add the attribution to `NOTICE`.

### 3.5 Recipe defaults that decide the look

These are the values a hand-written "Chakra-like" CSS kit most often gets wrong. All are from Chakra `3.37.0` recipes plus Airflow's `theme.ts` overrides.

| Component | Default in Airflow | Key dimensions / styles |
|---|---|---|
| Button / IconButton | `size="sm"`, `variant="solid"`, `colorPalette="brand"` | height 36 px, min-width 36 px, padding-inline 14 px, gap 8 px, icon 16 px, radius 4 px (`l2`), font 14/20 medium, border 1 px transparent, transition 200 ms. IconButton adds `px:0; py:0; _icon: font-size 1.2em`. Measured 36 px high. |
| Badge | `variant="subtle"`, `size="sm"` by default; StateBadge forces `solid` | Badge size sm: min-height 20 px, padding-inline 6 px, font 12/16. StateBadge overrides radius `full`, font 14, padding 4/8, color `state.contrast`, palette `state`; measured **24 px high with text** (line-height stays 16 px from `textStyle xs`, despite `fontSize="sm"`) and 20 px when empty. |
| Table | `variant="line"`, `size="sm"` | font 14/20, cell padding 8 px, header medium + `fg`, bottom border 1 px. Measured cell height 37 px, header 36.5 px with border-collapse. |
| Input | `size="md"`, `variant="outline"` | height 40 px, padding-inline 12 px, font 14/20, radius 4 px, border 1 px `border`, focus ring inside 1 px. |
| Select | `size="sm"`, `variant="outline"` (Airflow override) | trigger height 36 px, padding-inline 10 px, font 14/20, item padding 4/6, content padding 4 px. |
| Textarea | `size="md"`, `variant="outline"` | same text metrics as Input; no fixed height. |
| Checkbox | `size="sm"` | 16 px control, gap 8 px, label 14/20. |
| Switch | `size="sm"`, `variant="solid"` | 32×16 px track, font 12 px. |
| Dialog | `size="xl"`, `placement="top"`, `scrollBehavior="outside"`, `motionPreset="scale"` | max-width 896 px (`sizes.4xl`), top margin 64 px, positioner padding-inline 16 px, content radius 6 px (`l3`), bg `bg` (not `bg.panel`), shadow `lg`, header bg `brand.muted`, header padding 16/12, body padding 16, footer border-top + padding 16/12, title 18/28 semibold, close trigger `position: static` (inside the header). |
| Menu | `size="md"`, `variant="subtle"` | min-width 128 px, content padding 6 px, radius 4 px (`l2`), bg `bg.panel`, shadow `lg`; item 14/20, padding 6/8, radius 2 px; hover `colorPalette.subtle`. |
| Popover | `size="md"` | padding 20 px, width 320 px (`sizes.xs`) on desktop, radius 6 px, bg `bg.panel`, shadow `lg`; arrow 12 px. |
| Tooltip | default | bg `bg.inverted`, color `fg.inverted`, padding 10/4, radius 4 px, font 12/16 medium, shadow `md`, max-width 320 px; arrow 8 px. |
| Accordion | `size="md"`, `variant="outline"` | item border-bottom 1 px, trigger gap 12 px, text 16/24, padding-inline 16, padding-y 8, medium weight. |
| Toast | default | root padding-y 16, padding-start 16, padding-end 24, gap 12, radius 4 px, bg `bg.panel`, shadow `xl`; width `sm` (384 px) at `md`+; type-colored warning/success/error. |
| Pagination | Airflow wrapper, default `variant="outline"`, `size="sm"` | Button `sm` (36 px); current page `outline`, other pages `ghost`, ellipsis `plain`; `solid` and `subtle` variants remap those. |
| ActionBar | default | floating selection bar; bg `bg.panel`, shadow `md`, radius `l3`, padding 10/12, fixed inset-inline 0. |

The important pattern is that Airflow's defaults are **not** Chakra's documented defaults for Button, Table, Select, Checkbox, Switch, and Dialog. If you copy Chakra docs examples, everything is 4–8 px off.

Recipe sources: Airflow overrides in [`theme.ts#L354-L427`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/theme.ts#L354-L427); Chakra defaults in [`recipes/button.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/button.js), [`recipes/badge.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/badge.js), [`recipes/table.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/table.js), [`recipes/dialog.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/dialog.js), [`recipes/menu.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/menu.js), [`recipes/popover.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/popover.js), [`recipes/tooltip.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/tooltip.js), [`recipes/accordion.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/accordion.js), and [`recipes/toast.js`](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/theme/recipes/toast.js).

### 3.6 Non-Chakra visual surfaces

These are not "components to restyle"; they are separate engine decisions:

| Library | Files | Surface | Pure-Rust risk |
|---|---:|---|---|
| `@xyflow/react` + `elkjs` | 30 + 4 | DAG/asset graph | High. No mature equivalent; `dioxus-flow` 0.1.3 exists but is not React Flow/elkjs-compatible. Layout and interaction are the hard part. |
| `chart.js` / `react-chartjs-2` | 5 | Dashboard, historical metrics, duration charts | Medium. `dioxus-charts` 0.4 exists but will not match Chart.js rendering/tooltips/animation. SVG charts are feasible for static parity. |
| `@monaco-editor/react` / `monaco-editor` | 3 + 2 | DAG code, rendered templates | High. Keep Monaco as a JS island for editing; a read-only `syntect` view is feasible. |
| `react-markdown` + `rehype-katex` + `mermaid` | 1 + 1 + 1 | Markdown docs, Mermaid diagrams | Medium–high. `pulldown-cmark` + `syntect` covers Markdown/code; Mermaid/KaTeX need JS or careful Rust rendering. |
| `react-syntax-highlighter` | 1 | log/code coloring | Low–medium. `syntect` can produce the same token classes/colors. |
| `@tanstack/react-table` + virtual | 40 + 8 | every list page | High behavior effort; visual table is easy. |
| `react-resizable-panels` | 3 | details/asset split view | Medium; implement pointer/keyboard splitter in Rust. |
| `dayjs` + `Intl.*` | 50 | dates, durations, relative times | Medium; text formatting must match CLDR per locale. |

---

## 4. Reproducing this in Dioxus with plain CSS

### 4.1 Dioxus 0.7.10 fullstack facts

- Latest stable is **0.7.10** (2026-07-30); `0.8.0-alpha.4` (2026-11-27) is a pre-release. Use 0.7 until 0.8 is stable. See [crates.io/dioxus](https://crates.io/crates/dioxus).
- Fullstack requires a `server` feature (`dioxus/server`) and a `web` feature (`dioxus/web`); `dx` builds both binaries. See [Dioxus fullstack project setup](https://dioxuslabs.com/learn/0.7/essentials/fullstack/project_setup).
- SSR + hydration is built in; `use_server_future` / `use_loader` serialize server data for hydration. Components must render identically on server and client. See [Dioxus SSR](https://dioxuslabs.com/learn/0.7/essentials/fullstack/ssr).
- Plain CSS is the native styling path: `asset!("/assets/main.css")` + `document::Stylesheet { href: ... }`. No Node or Tailwind is required; Tailwind is optional. See [Dioxus styling](https://dioxuslabs.com/learn/0.7/essentials/ui/styling).
- Dioxus supports SVG inline and `dangerous_inner_html`; icons can be Rust components or static SVG assets. See the same styling page.

A minimal app skeleton:

```rust
use dioxus::prelude::*;

static TOKENS: Asset = asset!("/assets/chakra.css");
static APP: Asset = asset!("/assets/app.css");

fn main() {
    dioxus::launch(App);
}

#[component]
fn App() -> Element {
    rsx! {
        document::Stylesheet { href: TOKENS }
        document::Stylesheet { href: APP }
        document::Script { src: asset!("/assets/plugin-host.js"), defer: true }
        Router::<Route> {}
    }
}
```

### 4.2 Existing Dioxus component libraries: fit

| Library | Version / delivery | What it gives | Fit for Airflow | Gaps |
|---|---|---|---|---|
| `dioxus-primitives` (repo `DioxusLabs/dioxus-components`) | git `v0.7`, crate `0.0.1`, not a real crates.io release (crates.io `dioxus-primitives` is a `0.0.0` placeholder) | Headless, accessible primitives: accordion, alert dialog, dialog, dropdown menu, hover card, popover, tooltip, select, select-multi, combobox, checkbox, switch, radio group, tabs, toast, progress, slider, calendar, date picker, context menu, menubar, toolbar, virtual list | **Best behavioral base.** Use for dialogs, menus, popovers, tooltips, selects, checkboxes, switches, tabs, toasts, radio groups | Unstyled; dropdown menu lacks submenu/radio/checkbox items; no tree, table, file upload, editable, number input, drawer, pagination; overlay positioning is basic; no RTL logic; focus trap ships a 1.4 KB JS asset |
| `dioxus-components` styled preview (`dx components add`) | git `v0.7` / `main` for 0.8 | shadcn-style styled copies of components, plain CSS with CSS variables | **No for styles.** Useful as structural reference and as a source of interaction patterns | Wrong visual language; its own design-system CSS; not a runtime library |
| `dioxus-free-icons` / `icondata` | `0.10.0` / `0.7.0` | Icon data for many sets | **No for exact parity.** Use only after verifying each icon | Fa is FA6 vs react-icons/fa FA5; Md is MDI vs Material Icons; missing go/hi2/io5/pi; Lucide/Feather match |
| `dioxus-charts` | `0.4.0` | Chart components | Possible for simple SVG charts | Not Chart.js visual/interaction parity |
| `dioxus-flow` | `0.1.3` | React-Flow-like node graph | Possible starting point for graph | No elkjs layout parity; immature |
| `dioxus-bootstrap`, `daisyui`-style kits | various | Styled components | No | Wrong design language; extra CSS system |
| Freya | native renderer | Native UI | No | Not a web renderer |

`dioxus-primitives` is a young but active library (359 GitHub stars, pushed 2026-12-02). Pin a commit, not `v0.7` floating, because the API changed materially between 0.7 and 0.8. Its primitives are tested with Playwright and claim WAI-ARIA APG compliance; see the [repo README](https://github.com/DioxusLabs/dioxus-components/tree/v0.7) and [`primitives/Cargo.toml`](https://github.com/DioxusLabs/dioxus-components/blob/v0.7/primitives/Cargo.toml). Its only bundled JS asset is a 1.4 KB focus trap ([`focus-trap.js`](https://github.com/DioxusLabs/dioxus-components/blob/v0.7/primitives/src/js/focus-trap.js)); a few components also use small inline `document::eval` snippets for focus/positioning/scroll behavior. Still mostly Rust/CSS, but not literally zero JS.

**Fit verdict:** use `dioxus-primitives` for behavior, write your own Chakra-recipe CSS, and extend or replace the handful of primitives it lacks. Do not adopt the shadcn styles.

### 4.3 Recommended CSS architecture

Treat the CSS as three layers, mirroring Chakra:

1. `reset.css` — copy Chakra's preflight/global CSS from the pinned package (or reproduce it exactly). It resets margins/padding, sets `box-sizing`, `font: inherit`, `line-height: 1.5`, `body min-height: 100dvh`, etc. Missing it changes every page.
2. `tokens.css` — the generated 557 base + 303 light/dark variables.
3. `recipes.css` — hand-ported component recipes, in `@layer recipes`, using the same variable names.

Keep `@layer reset, base, tokens, recipes;` at the top. If your app CSS is unlayered, it will override every recipe regardless of source order; that is Chakra's cascade contract.

Use the same virtual palette variables as Chakra so recipe CSS can be copied almost verbatim:

```css
/* one block per palette used by the app */
[data-palette="success"] {
  --chakra-colors-color-palette-solid: var(--chakra-colors-success-solid);
  --chakra-colors-color-palette-contrast: var(--chakra-colors-success-contrast);
  --chakra-colors-color-palette-fg: var(--chakra-colors-success-fg);
  --chakra-colors-color-palette-muted: var(--chakra-colors-success-muted);
  --chakra-colors-color-palette-subtle: var(--chakra-colors-success-subtle);
  --chakra-colors-color-palette-emphasized: var(--chakra-colors-success-emphasized);
  --chakra-colors-color-palette-focus-ring: var(--chakra-colors-success-focus-ring);
}
```

Then a Button recipe can look like Chakra's generated CSS:

```css
@layer recipes {
  .chakra-button {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    border-radius: var(--chakra-radii-l2);
    border: 1px solid transparent;
    font-weight: var(--chakra-font-weights-medium);
    line-height: 1.25rem;
    transition: background-color 200ms, border-color 200ms, color 200ms;
  }
  .chakra-button[data-size="sm"] {
    height: var(--chakra-sizes-9);
    min-width: var(--chakra-sizes-9);
    padding-inline: var(--chakra-spacing-3\.5);
    font-size: var(--chakra-font-sizes-sm);
    gap: var(--chakra-spacing-2);
  }
  .chakra-button[data-variant="solid"] {
    background: var(--chakra-colors-color-palette-solid);
    color: var(--chakra-colors-color-palette-contrast);
  }
}
```

Do **not** build a generic Chakra prop emulation layer (`<Box p={4} bg="bg.muted" _hover=...>`). It looks tempting because there are 401 `Box` and 2,296 Chakra JSX uses, but it becomes a second styling engine with incomplete responsive/pseudo/slot behavior. Instead:

- Keep a thin `Box`/`Flex`/`Stack` API with `class`, `id`, `style`, and children only.
- Author semantic classes per page/component (`.dag-table`, `.run-summary`, `.nav-button`).
- Use data attributes for variants (`data-size`, `data-variant`, `data-palette`, `data-state`) because that is what Chakra/Ark selectors already use.

This is less code than a prop engine and much easier to verify against screenshots.

### 4.4 Chakra → Dioxus mapping

| Chakra | Dioxus strategy |
|---|---|
| `Box`, `Flex`, `HStack`, `VStack`, `Stack`, `Spacer`, `Grid`, `SimpleGrid`, `Center`, `Container`, `Circle` | Native elements + CSS classes. Default `Stack` gap 8 px. |
| `Text`, `Heading`, `Code`, `Kbd`, `Mark`, `Link` | Native elements + text-style classes. |
| `Button`, `IconButton`, `ButtonGroup` | `ui-kit::Button` with `data-size`/`data-variant`/`data-palette`; CSS recipe. |
| `Input`, `Textarea`, `InputGroup` | Native input/textarea + CSS; `ui-kit::Field` for label/help/error/aria. |
| `Select` (Chakra) | `dioxus-primitives` Select or SelectMulti; wrap to match trigger/indicator/clear layout. |
| `chakra-react-select` | `dioxus-primitives` Combobox/SelectMulti + custom async/creatable layer; budget separately. |
| `Checkbox`, `Switch` | `dioxus-primitives`; CSS `sm` sizes. |
| `RadioCard` | `dioxus-primitives` RadioGroup + card markup/CSS. |
| `Dialog`, `Drawer`, `ActionBar` | `dioxus-primitives` Dialog/AlertDialog + CSS; Drawer is Dialog + slide; ActionBar is a custom selection toolbar. |
| `Menu` | `dioxus-primitives` DropdownMenu + implement submenu/radio/checkbox items (not in the primitive). |
| `Popover`, `Tooltip` | `dioxus-primitives` + CSS anchor positioning and an arrow; add collision fallbacks. |
| `Accordion` | `dioxus-primitives`. |
| `Tabs` | `dioxus-primitives` if tabs are introduced; check existing custom `NavTabs`. |
| `Table` | Native `<table>` + CSS; write a Rust table state engine (sort/filter/page/virtualize) instead of TanStack; `dioxus-primitives` `virtual_list` can provide row virtualization. |
| `Badge` | Span + CSS; `StateBadge` with the exact overrides and `StateIcon`. |
| `Skeleton`, `Spinner` | CSS only (`pulse`, `bg-position`, `spin`). |
| `Alert`, `Stat`, `List`, `Image` | Markup + CSS. |
| `FileUpload`, `Editable`, `NumberInput`, `TreeView`, `Pagination` | Build; no primitive. |
| `ClipboardRoot` | `navigator.clipboard` through `web-sys`, plus a fallback for insecure contexts. |
| `Portal` | Dioxus portal; ensure the theme class lives on `<html>`. |
| `chakra` factory | Native element + class. |

### 4.5 Accessibility

Chakra's interactive behavior comes from Ark UI (Zag machines): roving tabindex, typeahead, focus trap, escape/outside dismiss, `aria-activedescendant`, etc. `dioxus-primitives` implements similar behavior, but verify each component against the WAI-ARIA APG rather than assuming parity.

What to preserve exactly:

- **Focus ring:** Chakra `focusVisibleRing="outside"` is `outline: 2px solid var(--focus-ring-color); outline-offset: 2px`; `inside` is `outline-width: 1px; outline-offset: 0; border-color: var(--focus-ring-color)`. Buttons use outside, inputs use inside. Source: [`preset-base.js` focusRing utility](https://unpkg.com/@chakra-ui/react@3.37.0/dist/esm/preset-base.js).
- **Disabled:** `opacity: 0.5; cursor: not-allowed` (Chakra `layerStyles.disabled`).
- **Dialog:** `role="dialog"`, `aria-modal="true"`, `aria-labelledby`, `aria-describedby`, focus trap, restore focus, escape and outside-click dismiss. Chakra renders `dir="ltr"` on Ark parts; Dioxus should set `dir` from the document.
- **Menu:** `aria-haspopup`, `aria-expanded`, `role="menu"`/`menuitem`, typeahead, arrow keys, Home/End, submenu behavior. `dioxus-primitives` only has flat items; extend before using it for the user/nav menus.
- **Select:** `role="combobox"`, `aria-expanded`, `aria-controls`, `aria-activedescendant`, `role="listbox"`/`option`, typeahead, clear button label.
- **Tooltip:** `aria-describedby` on the trigger, not `aria-labelledby`; do not make the tooltip focusable; honor `disabled`.
- **Table:** add `scope="col"` to `<th>` (upstream does not, but it is visually neutral and improves accessibility); keep the visual header/cell classes.
- **Reduced motion:** Chakra only has `_motionSafe` on the logo hover; it does not globally disable animations. Add `@media (prefers-reduced-motion: reduce) { *, *::before, *::after { animation-duration: 0.01ms !important; transition-duration: 0.01ms !important; } }` as an accessibility improvement; it does not affect static screenshots.

**Contrast finding (upstream issue, not introduced by Dioxus):** `StateBadge` uses white text on `solid` (600) for every state. WCAG 1.4.3 requires 4.5:1 for normal-size text ([W3C](https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum.html)); using the sRGB approximations above, the ratios with white are:

| State | Solid | Ratio | AA (14 px medium) |
|---|---|---:|---|
| `up_for_retry` | `yellow.600` `#d08700` | 2.94:1 | Fail |
| `upstream_failed` | `amber.600` `#e17100` | 3.20:1 | Fail (large only) |
| `running` | `cyan.600` `#0092b8` | 3.62:1 | Fail (large only) |
| `up_for_reschedule` | `sky.600` `#0084d1` | 4.02:1 | Fail (large only) |
| `awaiting_input` | `orange.600` `#d93f0a` | 4.50:1 | Borderline pass |
| `skipped` | `pink.600` `#e60076` | 4.54:1 | Pass |
| `failed` | `red.600` `#e7000b` | 4.77:1 | Pass |
| `active` | `blue.600` `#155dfc` | 5.25:1 | Pass |
| `success` | `green.600` `#007600` | 5.85:1 | Pass |
| `restarting` | `violet.600` `#7f22fe` | 5.89:1 | Pass |
| `deferred` | `purple.600` `#9810fa` | 5.54:1 | Pass |
| `queued` | `stone.600` `#57534d` | 7.64:1 | Pass |
| `scheduled` | `zinc.600` `#52525c` | 7.72:1 | Pass |
| `removed` | `slate.600` `#45556c` | 7.58:1 | Pass |
| `none` | `gray.600` `#3e5873` | 7.37:1 | Pass |

`fg.subtle` on white is 2.23:1; `border` on white is 1.29:1. These are upstream choices. Decide explicitly whether "parity" means preserve them or whether the Rust UI is allowed to fix them (it would change screenshots). See open questions.

### 4.6 RTL (Arabic and Hebrew)

The supported locale list has 21 entries, including `ar` and `he`; see [`i18n/config.ts#L31-L56`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/i18n/config.ts#L31-L56). `BaseLayout` sets `document.documentElement.dir = i18n.dir(language)` and `lang` on mount and on language change; see [`BaseLayout.tsx#L48-L61`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/layouts/BaseLayout.tsx#L48-L61).

For Dioxus:

- Set `dir` and `lang` on `<html>` server-side, or on a root element plus a tiny bootstrap script. Portaled overlays must inherit `dir`; `dioxus-primitives` does not set `dir` on its parts.
- Port Chakra recipes with logical properties (`padding-inline`, `margin-inline`, `inset-inline-start`, `border-inline-start`, `text-align: start`). Chakra's own recipes already do this; hand-written CSS often regresses to `left`/`right`.
- Audit the app's physical props: 26 `left`, 16 `right`, 6 `ml`, 1 `mr`, 2 `pl`, 1 `pr`, and 7 `_rtl`/5 `_ltr`. Most are in graph/gantt/grid coordinate systems; those are physical and upstream does not obviously mirror them, so verify each view against React before converting `left` to `inset-inline-start`. The shell and details panel use `_rtl` overrides; replicate them with `[dir="rtl"]` selectors.
- Keep timestamps and code/diff/log panes LTR. Upstream explicitly sets `dir="ltr"` on `Time` ([`Time.tsx#L50`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/components/Time.tsx#L50)) and the DAG code page ([`Code.tsx#L183`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/pages/Dag/Code/Code.tsx#L183)). Logs are **not** explicitly LTR upstream; decide whether to preserve that bug or fix it.
- Arabic/Hebrew text metrics differ; do not tighten line-height or add `overflow: hidden` to badges/buttons. The 20 px line-height on 14 px Arabic can clip diacritics; test with real translations.
- `Intl` formatting for Arabic uses Arabic-Indic digits in some locales/options; the Rust formatter must match. See §6.

### 4.7 Fonts and text metrics

- Upstream references `Inter` but ships no font. The actual rendered font is the OS/browser fallback, which differs between macOS (SF), Windows (Segoe UI), and Linux (whatever fontconfig finds). This alone can change text widths and line wraps.
- For visual regression, run both UIs in the same pinned container with the same fonts installed. If you install Inter in the container, both use it (because it is first in the stack) and you test the **intended** typography. Also run a second job without Inter to catch fallback assumptions.
- Install Arabic and Hebrew fonts (e.g. Noto Sans Arabic / Noto Sans Hebrew) in the test image. A minimal Linux container without them will render tofu or fall back differently for `ar`/`he`, and the RTL screenshots will not be comparable.
- Do not bundle Inter in only the Rust UI; that would diverge from React on the same host.
- Chakra's preflight sets `-webkit-font-smoothing: antialiased`, `text-rendering: optimizeLegibility`, `font-feature-settings: "cv11"` on `*`, and `line-height: 1.5` on `html`. These affect glyph rasterization and must be copied.
- Wait for `document.fonts.ready` before screenshots. If you add a webfont later, also wait for the specific `FontFace` set.

### 4.8 SSR/hydration traps that look visual

Dioxus SSR reruns components on the client; any non-deterministic value can produce a hydration error or a visible flash:

- **Theme class:** server must know light/dark before rendering. Use a cookie or `use_server_cached`; do not read `localStorage` during the first render.
- **Locale/dir:** same. Use a cookie or the `Accept-Language` header; do not wait for hydration to set `dir`, or RTL pages flash LTR.
- **Relative times:** "2 minutes ago" computed from `Date.now()` on server and client can differ at a boundary. Pass a server-cached `now` or render absolute timestamps until hydrated.
- **Random IDs:** use `use_server_cached` (or `dioxus-primitives`' server-cached unique IDs) for IDs used in `aria-*`/`id` attributes. IDs are not visual, but hydration mismatches can break event wiring.
- **Portals:** render the same portal target on server and client; don't mount plugin/portal content only on the client without a stable placeholder.
- **Browser-only data:** `window`, `localStorage`, `matchMedia`, `ResizeObserver` must be read in `use_effect`, not during render.
- **`document::eval`:** run only in effects/events, never during SSR.

### 4.9 Plugins: this is an architecture constraint, not a CSS detail

Airflow's React UI publishes its runtime to `globalThis` before loading plugin bundles:

```ts
Reflect.set(globalThis, "React", React);
Reflect.set(globalThis, "ReactDOM", ReactDOM);
Reflect.set(globalThis, "ReactJSXRuntime", ReactJSXRuntime);
Reflect.set(globalThis, "ReactRouterDOM", ReactRouterDOM);
Reflect.set(globalThis, "ChakraUI", ChakraUI);
Reflect.set(globalThis, "EmotionReact", EmotionReact);
```

See [`main.tsx#L48-L55`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/main.tsx#L48-L55). `ReactPlugin` dynamically imports the plugin `bundle_url` and reads a function component from `globalThis[reactApp.name]` (or `globalThis.AirflowPlugin`); see [`ReactPlugin.tsx#L40-L72`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/pages/ReactPlugin.tsx#L40-L72).

Consequences:

- A pure-Rust page cannot load a UMD `react_apps` bundle. It will fail on `React`/`ChakraUI` globals, even if the page itself is pure Rust.
- To keep compatibility, ship a **fixed React plugin host**: React 19.3.1 + ReactDOM + Chakra 3.37.0 + Emotion + React Router DOM, loaded only when plugins exist. It creates a Chakra system from the same theme, sets the globals, and renders plugin components into slots. This is a JS island, but it is not route logic and does not grow with the Rust rewrite.
- The host must share the same `ChakraUISystem`/theme, and plugins that portal to `document.body` need the theme class on `<html>`. If the host uses a different Chakra system, plugin buttons/badges will use different tokens.
- Plugin `react_apps` with `destination: "base"` render above every page; `nav` renders in the sidebar; `tab` renders in details tabs. The Rust shell must expose those mount points and load the host for them.
- Plugin actions: link actions can be rendered as Rust buttons (same Chakra `Button` recipe); React component actions need the host. `appbuilder_views` are legacy Flask pages at `/pluginsv2` and can remain normal links.
- SSR: render the same empty/spinner placeholder as React on the server; mount the plugin host after hydration to avoid mismatches.
- An iframe per plugin is the isolation alternative, but it complicates theme sync, height, portals, and router context; it is unlikely to be "very, very close" without extra work.

### 4.10 Page shell and base path

The React shell is a full-height flex layout: fixed 64 px `Nav` (`width={16}`, `bg="brand.muted"`), main content with `margin-left: 64px`, `padding: 12px`, `padding-bottom: 0`, and its own `overflow-y: auto`; see [`BaseLayout.tsx#L110-L129`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/layouts/BaseLayout.tsx#L110-L129) and [`Nav.tsx#L138-L160`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/layouts/Nav/Nav.tsx#L138-L160). The details layout uses `minW={{ base: "1280px", md: "auto" }}`, i.e. it forces a 1280 px minimum below the 768 px breakpoint and releases it at `md`+; see [`DetailsLayout.tsx`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/layouts/Details/DetailsLayout.tsx).

The HTML shell uses `<base href="{{ backend_server_base_url }}">`, so assets and routes can be served under a path prefix; see [`index.html`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/index.html). Dioxus `asset!` URLs and router links must work under the same prefix. Prototype this early; a base-path mismatch will look like broken CSS on every page.

---

## 5. Visual-regression method

### 5.1 Two layers, not one

**Layer 1: component/recipe fixtures.** A single page that renders every component in every variant/size/state used by Airflow: buttons (solid/subtle/outline/ghost, sm/md), badges (all 16 states, solid and subtle), inputs, selects, checkboxes, switches, tables, dialogs, menus, popovers, tooltips, tabs, toasts, pagination, skeletons, spinners. Render it in React and Dioxus from the same fixed props. This isolates CSS/recipe bugs from data and layout.

**Layer 2: route screenshots.** Once a route is ported, compare full pages for:
- `/home` (dashboard cards/charts)
- `/dags` (table, filters)
- `/dags/:dagId/runs` (tabs, table)
- `/dags/:dagId/grid` and `/graph` (the hard ones)
- `/dag_runs/:runId`
- `/task_instances/.../logs`
- `/connections`, `/variables`, `/pools`, `/configs`
- `/plugins` (plugin host)

Start with the shell + 3 simple routes; do not gate the whole rewrite on the graph.

### 5.2 Fixed seed data

Do not screenshot a live scheduler. Even a "quiet" Airflow instance changes relative times, durations, next-run times, ordering, and auto-refresh state between two page loads.

Build a small fixture dataset (or a `--ui-fixtures` mode) with:

- 3 DAGs: one healthy/success, one failed with retries, one paused/queued, with fixed `dag_id`s and display names.
- 4 DAG runs at fixed timestamps relative to one test instant; task instances covering success/failed/running/queued/skipped/up_for_retry/upstream_failed/deferred/awaiting_input.
- A few assets, connections, variables, pools, providers, bundles, and one plugin entry.
- Empty states and one error state per list page (403/500) for separate fixtures.
- Stable IDs and stable ordering; no `now()` in the fixture generator.

Serve the same fixture responses to React and Dioxus. For Dioxus SSR, the fixture must exist on the server side (server functions run before hydration); browser route interception is not enough. If a real Airflow instance is unavoidable, snapshot the database at a fixed time and freeze the browser clock, but expect computed fields (next run, duration, relative time) to drift.

### 5.3 Determinism checklist

| Source of nondeterminism | Fix |
|---|---|
| Data/time | Fixture API with fixed timestamps; freeze browser clock with `page.clock.install({ time })` before navigation; `setFixedTime` at the test instant. |
| Relative dates/durations | Fixture timestamps relative to the fixed test instant; server-cached `now` if SSR computes them. |
| Fonts | Pinned container with the same fonts; wait for `document.fonts.ready`; run a second job without Inter. |
| Viewport/DPR | Fixed viewport (e.g. 1440×900), `deviceScaleFactor: 1`, no `fullPage` for above-the-fold; per-section screenshots for long pages. |
| Theme | Set `localStorage.theme` and `document.documentElement.className` explicitly; test light and dark. |
| Locale/timezone | `locale: "en-US"`, `timezoneId: "UTC"`; separate RTL run with `ar`/`he`. |
| Animations | Playwright `animations: "disabled"`; `reducedMotion: "reduce"`; no skeleton pulse/spinner phase differences. |
| Hover/focus | `page.mouse.move(-1,-1)`; blur active element; hide caret. |
| Network | Fixture server; `waitForLoadState("networkidle")`; no auto-refresh during capture. |
| Charts/canvas | Mask or exclude; or compare separately with wider tolerance. |
| Plugin async load | Wait for the plugin host's `data-plugin-ready` marker; otherwise screenshot the spinner. |
| Scrollbars | Set `color-scheme`; use a fixed viewport; hide scrollbars only via test stylesheet if they differ. |

Playwright's own docs warn that rendering varies by OS, browser version, hardware, power source, and headless mode; run in one pinned environment. See [Playwright visual comparisons](https://playwright.dev/docs/test-snapshots).

### 5.4 Playwright setup

Use Chromium for pixel diffs. Firefox/WebKit can run structural/computed-style checks, but their rasterization differs; do not mix them into one golden set.

```ts
// playwright.visual.config.ts
import { defineConfig } from "@playwright/test";

export default defineConfig({
  expect: {
    toHaveScreenshot: {
      threshold: 0.1,          // per-pixel color distance (0..1)
      maxDiffPixelRatio: 0.001, // 0.1% of pixels
      animations: "disabled",
      caret: "hide",
      scale: "css",
    },
  },
  // Top-level, not inside `expect`:
  snapshotPathTemplate: "{testDir}/__screenshots__/{arg}{ext}",
  use: {
    viewport: { width: 1440, height: 900 },
    deviceScaleFactor: 1,
    locale: "en-US",
    timezoneId: "UTC",
    colorScheme: "light",
    reducedMotion: "reduce",
  },
});
```

```ts
test("dags page matches React baseline", async ({ page }) => {
  await page.clock.install({ time: new Date("2026-01-15T12:00:00Z") });
  await page.addInitScript(() => localStorage.setItem("theme", "light"));
  await page.goto("/dags");
  await page.evaluate(() => document.fonts.ready);
  await page.waitForLoadState("networkidle");
  await page.mouse.move(-1, -1);
  await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
  await expect(page).toHaveScreenshot("dags-page.png");
});
```

To seed React baselines and compare Dioxus against them, override Playwright's snapshot path so the project name is not part of the filename:

```ts
// top-level config
snapshotPathTemplate: "{testDir}/__screenshots__/{arg}{ext}",
```

Then run the React project with `--update-snapshots` once, commit the PNGs, and run the Dioxus project against the same files. Keep a separate "update baselines" job/manual command; never auto-update on a normal CI run. Run the baseline and comparison jobs sequentially (or in separate CI jobs with the baseline checked in) so they do not write the same snapshot path concurrently.

### 5.5 Recommended thresholds

These are starting points; calibrate after the first 20 fixtures.

| Surface | `threshold` | `maxDiffPixels` / ratio | Notes |
|---|---:|---|---|
| Token/color swatches, solid fills | 0.05 | 0 | Any pixel difference is a real color/token bug. |
| Component fixtures (buttons, badges, inputs, tables) | 0.1 | 0.001 (0.1%) | Text antialiasing is the only expected noise. |
| Full-page routes, light theme | 0.2 | 0.002 (0.2%) | Burn down to 0.001 after CSS stabilizes. |
| Full-page routes, dark theme | 0.2 | 0.002 | Dark `color-mix` shadows can differ by a few pixels. |
| Charts/canvas/graph | mask or 0.3 | 0.02 + manual review | Never let a chart diff block a layout PR without a human looking. |
| RTL/Arabic/Hebrew | 0.2 | 0.002 | Text shaping can differ if the font stack differs; fix fonts first. |

Playwright's default `threshold` is 0.2 and `maxDiffPixels` is unset (any differing pixel fails). Raising `threshold` to hide antialiasing also hides real color errors; prefer a small pixel budget with a strict per-pixel threshold.

### 5.6 Computed-style diff: cheaper and more actionable

Before/alongside pixels, compare computed styles for matching `data-testid` nodes. This catches the exact property that is wrong (font-size, padding, border-color) and does not depend on font rasterization.

Properties to compare:

```
color, backgroundColor, borderColor, borderWidth, borderRadius, boxShadow,
fontFamily, fontSize, fontWeight, fontStyle, lineHeight, letterSpacing,
paddingTop/Right/Bottom/Left, marginTop/Right/Bottom/Left, gap,
width, height, display, flexDirection, alignItems, justifyContent,
position, insetInlineStart/End, top/right/bottom/left, zIndex,
overflow, opacity, transform, textAlign, whiteSpace
```

Also compare `getBoundingClientRect()` with a 0.5 px tolerance. For a table row, check cell widths/heights; for a button, check height and padding; for a badge, check line-height and height (the StateBadge 24 px trap).

### 5.7 Acceptance criteria

- Component fixture: 0 visible diffs; computed styles exact for color/background/border/radius/font/spacing.
- Core route: ≤0.1% differing pixels at 1440×900 after stabilization; no diff in the 64 px Nav, page header, primary table header, or state badges.
- Text: line count and element height match for en/ar/he/de at the same width; no clipped Arabic/Hebrew glyphs.
- Both themes: light and dark; both directions: LTR and RTL.
- No horizontal scrollbar at 1280 px on details pages where upstream releases the min-width; verify the `base`/`md` breakpoint behavior matches.
- Manual side-by-side review for anything above threshold; the reviewer signs off in the PR.

---

## 6. Semantic traps (ranked)

1. **Button/IconButton default size is `sm` (36 px), not Chakra's documented `md` (40 px).** The theme overrides `recipes.button.defaultVariants.size = "sm"`; IconButton uses the button recipe. Copying Chakra docs makes every button 4 px too tall.
2. **Table default is `sm` (8 px cells), not `md` (12 px).** The theme overrides the table slot recipe default. Dense tables are the norm; a "comfortable" table will break every list page.
3. **Dialog default is `xl` (max 896 px), `placement="top"` with a 64 px margin, `scrollBehavior="outside"`, `motionPreset="scale"`.** It also uses `bg` (not `bg.panel`) and a `brand.muted` header, body padding 16, footer border-top 1 px. Stock Chakra dialog is centered, panel-colored, and has an absolute close button.
4. **Select is `sm` (36 px) while Input is `md` (40 px).** A Select next to an Input is intentionally 4 px shorter. Do not normalize them.
5. **Checkbox and Switch are `sm` (16 px box, 32×16 track).** Chakra defaults are `md`; the theme overrides both.
6. **StateBadge is not just `Badge variant="solid"`.** It forces `borderRadius="full"`, `fontSize="sm"`, `px=1/2`, `py=1`, and `color={state}.contrast`. Because `fontSize` overrides only the font size, the line-height stays 16 px from `textStyle xs`; the badge is 24 px high with text, not 28–29 px.
7. **Custom state palettes have no `border` role.** `generateSemanticTokens` emits solid/contrast/fg/muted/subtle/emphasized/focusRing only. Any recipe using `colorPalette.border` on a state palette resolves to an undefined variable.
8. **`solid` is 600 in both modes and `contrast` is white in both modes.** Four state badges fail WCAG AA (yellow, amber, cyan, sky). This is upstream behavior; decide whether parity or accessibility wins.
9. **`black` is a blue-black (`#161d2d`), and `bg.panel` in dark is nearly black (`#01050c`).** Dialogs intentionally use `bg` instead of `bg.panel`; menus/popovers/tooltips do not.
10. **`brand.muted` is the nav background**, not `bg.muted`: `brand.200` light, `brand.800` dark. The nav is 64 px wide and fixed; main content has a 64 px margin and its own scroll container.
11. **`Stack`/`HStack`/`VStack` default gap is 8 px** even when no `gap` prop is set. A plain flex div with `gap: 0` is not equivalent.
12. **Chakra emits CSS in layers.** `@layer reset,base,tokens,recipes`; unlayered app CSS overrides everything. If your CSS is unlayered, you will fight the recipes unpredictably.
13. **The dark selector only works on `<html>` or `.chakra-theme` ancestors.** Portals to `document.body` are outside a `.dark` wrapper div. Put the theme class on `<html>` before paint.
14. **`next-themes` uses `localStorage.theme` and `class="light|dark"` plus `style.colorScheme`.** If Rust uses a different key or a `data-theme` attribute, the two UIs will not share preferences and native form controls/scrollbars will differ.
15. **`Inter` is named but not shipped.** Bundling it in only the Rust UI changes text metrics. For tests, install the same fonts in both environments.
16. **Chakra preflight is part of the look.** It resets all margins/padding, sets `font: inherit`, `box-sizing: border-box`, `line-height: 1.5`, `body min-height: 100dvh`, and `font-feature-settings: "cv11"`. Skipping it shifts everything.
17. **`Icon` is 1em by default, `display:inline-block`, `vertical-align:middle`, `color:currentColor`.** react-icons have per-set `viewBox`/fill/stroke; a generic 24×24 fill icon breaks Font Awesome and Material icons.
18. **RTL is mostly logical, but not entirely.** Chakra recipes use `paddingInline`/`insetInlineStart`; the app has physical `left`/`right` in graph/grid/gantt and a handful of `_rtl` overrides. Porting all physical props to logical ones will move the graph; porting none will break the shell.
19. **Timestamps are explicitly LTR.** `Time` sets `dir="ltr"`; the DAG code page sets `dir="ltr"`. Logs are not explicitly LTR upstream. Do not apply a blanket `direction: ltr` or a blanket RTL.
20. **Plugins need React globals, not just a DOM slot.** `react_apps` UMD bundles expect `React`, `ReactDOM`, `ReactJSXRuntime`, `ReactRouterDOM`, `ChakraUI`, `EmotionReact`, and `ChakraUISystem`. A pure-Rust shell must ship a plugin host or isolate plugins in iframes.
21. **Charts/graph resolve tokens to concrete colors.** `useToken` + `getComputedCSSVariableValue` reads computed CSS variables; dark-mode changes require recomputation. A Rust chart that caches light-mode hex will be wrong in dark mode.
22. **`Intl` duration/relative formatting is CLDR- and browser-version-dependent.** `Intl.NumberFormat({style:"unit"})`, `Intl.ListFormat`, and `Intl.RelativeTimeFormat` produce locale-specific text; Rust ICU4X data must match or every duration/relative time differs across 21 locales. Dates use `dayjs` format tokens (`YYYY-MM-DD HH:mm:ss z`), which are a separate formatter from `Intl`; reproduce both.
23. **i18next JSON is not just flat key/value.** It uses plural suffixes (`_one`, `_other`, `_few`, `_many`, `_two`, `_zero`), `{{count, number}}` formatting, `$t(namespace:key)` nesting, and 10 namespace files under [`public/i18n/locales`](https://github.com/apache/airflow/tree/3.4.0/airflow-core/src/airflow/ui/public/i18n/locales). A naive `serde_json` lookup will render placeholders or wrong plurals. `dioxus-i18n` is Fluent-based, so it would require converting the JSON; a small i18next-compatible Rust loader is the lower-risk path.
24. **The base path is templated.** `index.html` has `<base href="{{ backend_server_base_url }}">`; assets/routes are path-prefix-aware. Dioxus `asset!` and router links must honor it.

---

## 7. Recommendation

1. **Pin the visual contract.** Generate and commit `tokens.css` from `@chakra-ui/react@3.37.0` + Airflow `3.4.0` `theme.ts`; copy Chakra's preflight; keep `@layer reset,base,tokens,recipes`. Do not hand-maintain 860 CSS variables.
2. **Build a small `airflow-ui-kit` in Rust** (roughly 20 components: Button, IconButton, Badge/StateBadge, Field, Input, Textarea, Select, Checkbox, Switch, RadioCard, Table, Dialog, Drawer, Menu, Popover, Tooltip, Tabs, Toast, Pagination, Skeleton/Spinner, FileUpload, Editable, NumberInput, TreeView, ActionBar). Use `dioxus-primitives` for behavior; write the Chakra recipes as CSS.
3. **Do not build a Chakra prop engine.** Use semantic classes/data attributes; a `<Box p={4} bg="bg.muted">` emulation will be larger and less accurate than rewriting pages.
4. **Stay on Dioxus 0.7.10 / `dx` 0.7.11.** Pin `dioxus-primitives` to a commit on the `v0.7` branch. Re-evaluate 0.8 when it is stable, not before.
5. **Ship icons from `react-icons@5.7.0` as an SVG sprite** generated once; no runtime JS. Add the icon-set licenses to `NOTICE`.
6. **Keep a React plugin host island.** It is the only realistic way to preserve `react_apps`/plugin actions without rewriting the plugin ecosystem. Keep it out of pure-Rust routes and load it only when plugins exist.
7. **Make visual regression a gate, not a demo.** Fixture API + component matrix + 6 core routes + computed-style diff. Use Chromium at a pinned viewport/DPR/fonts; compare light/dark and en/ar. Start at 0.2% full-page and burn down to 0.1%.
8. **Migrate in this order:** shell/Nav + Configs/Variables/Connections/Pools → Dags list + filters + Table engine → Dag/Run/Task detail tabs → Dashboard charts → Graph/Gantt/Monaco/Logs. Keep the React fallback for each unported route; do not try to embed it inside the Rust shell without solving the double-nav problem.
9. **Treat i18n/CLDR as part of visual parity.** Use ICU4X 2.4 for plurals/numbers/dates, keep the 10 JSON namespace files, and add locale screenshot coverage early. Text length and wrapping are visual.
10. **Decide the accessibility policy now.** The 600-solid/white-contrast badges are an upstream WCAG failure. Either preserve it (pixel parity) or fix it (better product) and accept a deliberate diff; do not let it drift.

---

## 8. Open questions for the maintainer

1. **How is the UI selected at setup time?** Is it a startup config that mounts Dioxus at `/ui` and React at `/legacy-ui`, or a build-time choice? How do unported routes fall back without rendering two nav shells?
2. **Is a small React/Chakra plugin host acceptable?** Or must plugins be isolated in iframes? Do plugins need React Router context, or only the Chakra system and the globals listed above?
3. **Must the Rust UI honor deployment `theme.tokens` and arbitrary `theme.globalCss`?** If yes, is `globalCss` trusted admin input, or should it be sanitized/limited?
4. **Should the Rust UI share `localStorage` keys with React** (`theme`, `i18nextLng`, timezone/table preferences)? Is a tiny inline theme/dir bootstrap script acceptable to avoid FOUC?
5. **What is the browser support floor?** CSS anchor positioning is Baseline 2026, but support for individual sub-features varies: MDN lists `position-anchor` as fully supported only from Chrome 151 / Safari 27. If older browsers or `position-anchor`-based CSS must work, overlays need a fallback or a different positioning strategy. See [MDN `position-anchor`](https://developer.mozilla.org/en-US/docs/Web/CSS/Reference/Properties/position-anchor).
6. **Fonts:** keep the host fallback (current behavior), or bundle a pinned Inter for deterministic rendering? If bundled, should both UIs load it?
7. **Accessibility vs parity:** fix the yellow/amber/cyan/sky badge contrast and `fg.subtle`/`border` contrast, or reproduce upstream pixel-for-pixel? The same question applies to `scope="col"` and log direction.
8. **Heavy surfaces:** are Chart.js, React Flow/elkjs, Monaco, and Mermaid allowed as temporary JS islands, or must every route be pure Rust before it ships? Which graph/chart library is acceptable long-term?
9. **Dioxus version policy:** commit to 0.7 until 0.8 is stable, or start on 0.8 alpha for the new UI? `dioxus-primitives` has separate branches for each.
10. **Visual acceptance:** who signs off on the thresholds and the route list? Is "very, very close" defined as ≤0.1% pixel diff on core routes plus manual review, or a stricter per-component zero-diff gate?
11. **SSR HTML shell:** can we control `<html class/lang/dir>` per request (custom Axum shell / Dioxus server), or should we rely on a cookie + inline script?
12. **Fixture data:** can we add a `--ui-fixtures` mode to the Rust api-server (or a standalone fixture server) so both UIs can be screenshotted against the same canned responses?

---

## Appendix A: Source and version matrix

| Item | Version / commit | Source |
|---|---|---|
| Airflow | `3.4.0`, `619a787` | [tag](https://github.com/apache/airflow/tree/3.4.0/airflow-core/src/airflow/ui) |
| Chakra UI | `3.37.0` | [npm](https://www.npmjs.com/package/@chakra-ui/react/v/3.37.0) |
| React | `19.3.1` | `package.json` / lockfile |
| `next-themes` | `0.4.6` | [npm](https://www.npmjs.com/package/next-themes/v/0.4.6) |
| `chakra-react-select` | `6.1.3` | [npm](https://www.npmjs.com/package/chakra-react-select/v/6.1.3) |
| `react-resizable-panels` | `4.15.3` | [npm](https://www.npmjs.com/package/react-resizable-panels/v/4.15.3) |
| `react-icons` | `5.7.0` | [npm](https://www.npmjs.com/package/react-icons/v/5.7.0) |
| Playwright | `1.64.1` | [docs](https://playwright.dev/docs/test-snapshots) |
| Dioxus | `0.7.10` stable; `0.8.0-alpha.4` pre-release | [crates.io](https://crates.io/crates/dioxus) |
| `dioxus-cli` | `0.7.11` stable | [crates.io](https://crates.io/crates/dioxus-cli) |
| `dioxus-primitives` | `v0.7` branch, crate `0.0.1` | [repo](https://github.com/DioxusLabs/dioxus-components/tree/v0.7) |
| `icondata` | `0.7.0` | [docs.rs](https://docs.rs/icondata/latest/icondata/) |
| ICU4X | `2.4.0` | [crates.io](https://crates.io/crates/icu) |

## Appendix B: Generated CSS excerpts (authoritative values)

These are excerpts from the real Chakra 3.37.0 + Airflow theme output, useful for spot-checking a port. Companion `--bg-currentcolor` declarations and vendor prefixes are omitted for readability; keep them if you copy the generated CSS verbatim.

```css
/* Button, size sm, variant solid, palette brand (measured 36 px high) */
.chakra-button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  border-radius: var(--chakra-radii-l2);      /* 4px */
  border: 1px solid transparent;
  line-height: 1.25rem;
  font-weight: var(--chakra-font-weights-medium);
  transition-duration: var(--chakra-durations-moderate); /* 200ms */
  height: var(--chakra-sizes-9);              /* 36px */
  min-width: var(--chakra-sizes-9);
  padding-inline: var(--chakra-spacing-3\.5); /* 14px */
  font-size: var(--chakra-font-sizes-sm);     /* 14px */
  gap: var(--chakra-spacing-2);               /* 8px */
  background: var(--chakra-colors-color-palette-solid);
  color: var(--chakra-colors-color-palette-contrast);
}

/* StateBadge with text: 24px high because line-height stays 16px */
.chakra-badge {
  border-radius: var(--chakra-radii-full);
  font-size: var(--chakra-font-sizes-sm);     /* 14px */
  line-height: 1rem;                          /* 16px, from textStyle xs */
  padding: 4px 8px;
  background: var(--chakra-colors-color-palette-solid);
  color: var(--chakra-colors-color-palette-contrast);
}

/* Table, size sm: 8px cells, 14/20 text */
.chakra-table__cell,
.chakra-table__columnHeader {
  padding-inline: var(--chakra-spacing-2);
  padding-block: var(--chakra-spacing-2);
  font-size: var(--chakra-font-sizes-sm);
  line-height: 1.25rem;
  border-bottom-width: 1px;
}

/* Dialog, size xl: max 896px, top 64px, tinted header */
.chakra-dialog__content {
  max-width: var(--chakra-sizes-4xl);         /* 896px */
  border-radius: var(--chakra-radii-l3);      /* 6px */
  background: var(--chakra-colors-bg);        /* not bg.panel */
  box-shadow: var(--chakra-shadows-lg);
  font-size: var(--chakra-font-sizes-sm);
  line-height: 1.25rem;
}
.chakra-dialog__header {
  background: var(--chakra-colors-brand-muted);
  padding-inline: var(--chakra-spacing-4);
  padding-block: var(--chakra-spacing-3);
}
.chakra-dialog__body { padding: var(--chakra-spacing-4); }
.chakra-dialog__footer {
  border-top: 1px solid var(--chakra-colors-border);
  padding-inline: var(--chakra-spacing-4);
  padding-block: var(--chakra-spacing-3);
}
```

## Appendix C: StateIcon mapping (for the Rust enum)

| State | Icon | Set |
|---|---|---|
| `awaiting_input` | `LuUserRoundPen` | Lucide |
| `deferred` | `FiWatch` | Feather |
| `failed` | `FiX` | Feather |
| `queued` | `PiQueue` | Phosphor |
| `removed` | `FiSlash` | Feather |
| `restarting` | `FiRepeat` | Feather |
| `running` | `FiActivity` | Feather |
| `scheduled` | `FiCalendar` | Feather |
| `skipped` | `FiSkipForward` | Feather |
| `success` | `LuCheck` | Lucide |
| `up_for_reschedule` | `LuCalendarSync` | Lucide |
| `up_for_retry` | `LuRedo2` | Lucide |
| `upstream_failed` | `LuCircleFadingArrowUp` | Lucide |
| default | `LuCircleDashed` | Lucide |

Source: [`StateIcon.tsx#L22-L52`](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/ui/src/components/StateIcon.tsx#L22-L52).
