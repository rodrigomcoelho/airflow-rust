//! Tests for the stylesheet assembly and deployment overrides.

use airflow_ui_kit::{COMPONENTS_CSS, Stylesheet, TOKENS_CSS, ThemeOverrides, stylesheet};
use dioxus::prelude::*;

#[test]
fn default_stylesheet_is_tokens_then_components() {
    let css = stylesheet(&ThemeOverrides::default());
    assert!(css.starts_with("/*!"));
    assert!(css.contains("--chakra-colors-brand-600"));
    assert!(css.contains(".airflow-button"));
    let tokens_end = css.find(":where(html, .chakra-theme)").unwrap();
    let components_start = css.find(".airflow-button {").unwrap();
    assert!(tokens_end < components_start);
    assert!(css.contains(TOKENS_CSS));
    assert!(css.contains(COMPONENTS_CSS));
}

#[test]
fn overrides_land_after_tokens_and_after_components() {
    let overrides = ThemeOverrides {
        tokens_css: ":root { --chakra-colors-brand-600: oklch(0.5 0.1 250); }".to_string(),
        global_css: "body { background: red; }".to_string(),
    };
    let css = stylesheet(&overrides);
    let tokens_override = css
        .find("--chakra-colors-brand-600: oklch(0.5 0.1 250)")
        .unwrap();
    let components = css.find(".airflow-button {").unwrap();
    let global = css.find("body { background: red; }").unwrap();
    assert!(tokens_override < components);
    assert!(components < global);
}

#[test]
fn stylesheet_component_renders_the_same_css() {
    let overrides = ThemeOverrides {
        tokens_css: String::new(),
        global_css: "body { color: red; }".to_string(),
    };
    let html = dioxus_ssr::render_element(rsx! { Stylesheet { overrides: overrides.clone() } });
    assert!(html.starts_with("<style>"));
    assert!(html.contains(".airflow-button"));
    assert!(html.contains("body { color: red; }"));
}
