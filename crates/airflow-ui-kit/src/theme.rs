//! Airflow 3.4.0 Chakra token sheet and the `theme.tokens`/`theme.globalCss` hooks.

use dioxus::prelude::*;

/// The checked-in Chakra 3.37 token sheet emitted for Airflow 3.4.0.
///
/// Base palette, size, spacing, radius, shadow, breakpoint and duration tokens
/// live under `:where(html, .chakra-theme)`; the semantic tokens follow in
/// `:root, .light` and `.dark`. Values are pinned by `tests/tokens.rs`.
pub const TOKENS_CSS: &str = include_str!("../tokens.css");

/// Plain-CSS recipes for the components in this crate.
pub const COMPONENTS_CSS: &str = include_str!("../assets/ui-kit.css");

/// Plain-CSS recipes for the FND-07 filter and search components.
pub const FILTERS_CSS: &str = crate::filters::FILTERS_CSS;

/// Deployment theme overrides, mirroring the trusted `theme.tokens` and
/// `theme.globalCss` values returned by `GET /ui/config`.
///
/// Upstream merges `theme.tokens` into the Chakra token config and emits
/// `theme.globalCss` as a stylesheet after the token sheet. Airflow restricts
/// the token overrides to the `brand`, `gray`, `black` and `white` palettes
/// (`Theme` in the generated API types), so the shell can serialize those
/// palettes into `tokens_css` as `--chakra-colors-*` declarations. Both fields
/// are trusted admin input and are appended verbatim.
///
/// Source: `airflow-core/src/airflow/ui/src/theme.ts` (`createTheme`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ThemeOverrides {
    /// Emitted right after the built-in token sheet, inside the same cascade
    /// layer ordering, so custom palette variables win.
    pub tokens_css: String,
    /// Emitted after the component recipes, exactly where upstream appends
    /// `theme.globalCss`.
    pub global_css: String,
}

/// Builds the stylesheet a Dioxus shell should render in `<head>`.
///
/// Order: built-in tokens, `theme.tokens`, component recipes,
/// `theme.globalCss`. This mirrors Chakra's `@layer tokens, recipes` plus the
/// global stylesheet that Airflow appends.
pub fn stylesheet(overrides: &ThemeOverrides) -> String {
    let mut css = String::with_capacity(
        TOKENS_CSS.len()
            + COMPONENTS_CSS.len()
            + overrides.tokens_css.len()
            + overrides.global_css.len()
            + 3,
    );
    css.push_str(TOKENS_CSS);
    css.push('\n');
    css.push_str(&overrides.tokens_css);
    css.push('\n');
    css.push_str(COMPONENTS_CSS);
    css.push('\n');
    css.push_str(FILTERS_CSS);
    css.push('\n');
    css.push_str(&overrides.global_css);
    css
}

/// Renders the full stylesheet once, with deployment overrides applied.
#[component]
pub fn Stylesheet(#[props(default)] overrides: ThemeOverrides) -> Element {
    rsx! {
        style { dangerous_inner_html: stylesheet(&overrides) }
    }
}
