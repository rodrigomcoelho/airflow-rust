# airflow-ui-kit

Airflow 3.4.0 theme tokens and the FND-02/FND-06/FND-07/FND-08/FND-17
foundation primitives for the Dioxus UI: cells, the DataTable, the filter bar
and the flexible form. Plain Rust + plain CSS, no Node or Tailwind.

## What is here

- `tokens.css` — the complete Chakra UI 3.37 token sheet with Airflow 3.4.0's
  palettes and semantic tokens: 557 base variables plus 303 semantic variables
  per light/dark mode, including every task/run state, spacing, radii, font
  sizes, shadows, breakpoints, z-index and durations. Generated from
  `airflow-core/src/airflow/ui/src/theme.ts`; `tests/tokens.rs` pins the values
  transcribed in `docs/research/ui-token-tables.md`.
- `assets/ui-kit.css` — plain-CSS recipes (Button, Badge, StateBadge, Alert,
  ActionBar, Toast, Tooltip, Dialog, Table, Checkbox, Menu, Pagination,
  Skeleton) matching Chakra's emitted recipes and Airflow's `theme.ts`
  overrides.
- `src/filters/` — the FND-07 FilterBar, SearchBar, advanced-search toggle,
  preset filters menu, all pill editors (text, select, multiselect, tags,
  number, boolean, date, date range, Run state) and the pure URL/localStorage
  helpers. `filters/filters.css` is appended to the component sheet.
- Dioxus components: `StateBadge`/`StateIcon`, `Time`, `DurationCell`,
  `RunTypeIcon`, `TruncatedText`, `ActionBar`, `Toaster`, `ErrorAlert`,
  `ConfirmationModal`, plus `Button`, `Badge`, `Tooltip`, `Dialog`.
  Dialog/tooltip behavior comes from `dioxus-primitives`; everything visual is
  ours.
- `DataTable` (FND-06): table/card lists with controlled offset or cursor
  pagination, TanStack-compatible multi-sort, visibility persisted per
  `modelName`, row selection, expandable rows, skeletons, empty/error states and
  the header slots pages compose (`filterActions`, `presentationActions`,
  `primaryActions`). `TableUrlState` reads/writes the `offset`/`limit`/`cursor`/
  `sort` query parameters and mirrors sorting into the pathname-scoped
  localStorage key.
- `forms` (FND-17) — the AIP-68 flexible form: `ParamSpec`/`ParamsSpec`,
  `FormState` (values, validation messages, sections, dirty tracking),
  `FormField` for every schema field, `FlexibleForm`, `ConfigForm` (fields plus
  the editable JSON accordion), `FormModal`, and the connection `hook_meta`
  types plus `ConnectionStandardFields`.
- `examples/gallery.rs` — static SSR gallery (light, dark, RTL, filters, table,
  forms) used by the visual-parity suite.

## Usage

```rust
use airflow_ui_kit::{Stylesheet, ThemeOverrides};

rsx! {
    Stylesheet { overrides: ThemeOverrides::default() }
}
```

The token sheet sets the base `html` surface and `color-scheme`, and each
component root sets `box-sizing: border-box`. The shell still owns the rest of
the Chakra reset (`body { margin: 0; }`, list/form resets) and must render
`<html class="dark">` before first paint so overlays inherit the dark tokens.

`ThemeOverrides::tokens_css` and `global_css` are the hooks for the trusted
`theme.tokens` / `theme.globalCss` values of `GET /ui/config`. Serialize the
deployment's `brand`/`gray`/`black`/`white` palettes as `--chakra-colors-*`
declarations in `tokens_css`; the semantic tokens reference those variables and
follow automatically. `global_css` is appended last, exactly where upstream
emits it.

## Gallery

```sh
CARGO_TARGET_DIR=target/ui-kit cargo run -p airflow-ui-kit --example gallery
# writes target/ui-kit/gallery.html; pass another path as the first argument
```

## Behavior notes and stubs

- `Time` takes the selected IANA timezone as a prop until FND-05's timezone
  context exists. Invalid zones fall back to UTC.
- Duration words are English-only narrow forms. The band policy is a faithful
  port of `datetimeUtils.ts`; route the unit words through `airflow-ui-i18n`
  when it exposes Intl unit formatting.
- `Toaster` is presentational. The queue, auto-dismiss and pause-on-idle
  behavior belong to the shell (FND-05); no timers run in this crate.
- `ErrorAlert` takes a local `ApiError` stand-in so the cell does not depend on
  the UI API crate. Convert the generated API error into it at the call site.
- `dioxus-primitives` mounts dialog content in an effect, so SSR renders no
  dialog. `DialogPreview` mirrors the same classes for static screenshot
  fixtures; use `Dialog`/`ConfirmationModal` in the app.
- `ConfirmationModal` labels default to English; pass localized labels from the
  call site.
- `DataTable` labels and the singular/plural model names default to English;
  pages pass `TableLabels` and `model_name_for_count` from `airflow-ui-i18n`
  when the context exists. `format_number` groups with the `en` separator.
- `DataTable` selection is controlled (`selected_rows` +
  `on_selection_change`); the expanded set is internal and keyed by stable row
  ids so refetches keep rows open. Columns-menu tooltips use the native `title`
  attribute, and the menu is a native `<details>` (it closes on a second click
  instead of outside-click). The app shell can replace both with the
  `dioxus-primitives` menu/tooltip once a portal host is wired.
- `FormLabels` carries the eight `components.flexibleForm.*` messages; defaults
  are the upstream English strings. Route them through `airflow-ui-i18n` for the
  other 20 locales.
- `FormField` uses native `<select>`/`<select multiple>` instead of
  `chakra-react-select`; the rest of the field recipes match Chakra. Upgrade to
  an accessible combobox when the kit owns one.
- `description_md` is rendered as plain text until FND-16 (markdown) lands.
- `FormModal` uses the interactive `Dialog` (SSR renders nothing before
  hydration, like the other dialogs); `FormModalPreview` is the static gallery
  surface.
- Filters take their labels from `FilterConfig`/`FilterBarLabels`; defaults are
  the upstream English strings, so FND-03 can pass translated values without a
  kit change.
- `FilterBar` reports every keystroke; the 100 ms upstream debounce belongs to
  the page. The tags editor renders the options the page supplies (FND-04 owns
  the paginated tag query).
- `advanced_search` entries (`key`/`-key`) and
  `advanced_search_argument` implement the match-anywhere `*_pattern` versus
  index-friendly `*_prefix_pattern` choice. Presets are nested in the bar
  through the `preset_filters` element slot; `presets.rs` owns their
  localStorage JSON and default-on-landing rule.

## Licensing

The token values, recipe measurements and component behavior are derived from
Apache Airflow 3.4.0 (Apache-2.0) and Chakra UI 3.37 (MIT). Icon path data is
from react-icons 5.7.0; see `NOTICE` for the per-set licenses.
