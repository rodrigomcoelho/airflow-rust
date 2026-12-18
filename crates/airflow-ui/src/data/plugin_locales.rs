//! Plugin-contributed languages and their locale bundles.
//!
//! React reads `GET /static/i18n/languages.json` with `resolveExtraLanguages`
//! (`ui/src/i18n/config.ts`) and i18next's HTTP backend loads
//! `/static/i18n/locales/{{lng}}/{{ns}}.json` for every namespace. In this repo those dynamic
//! routes stay on the Python fallback (`airflow_ui.rs::dynamic_translation_path`), so the browser
//! can read them same-origin while SSR cannot know the deployment's plugin set. The list and the
//! bundles are therefore fetched after hydration, like the plugin catalog, and every failure is
//! fail-soft: React's `.catch(() => [])`.

use airflow_ui_i18n::PluginResources;
#[cfg(target_arch = "wasm32")]
use airflow_ui_i18n::{NAMESPACES, parse_languages_json};

/// `GET /static/i18n/languages.json`; no version query, like React.
pub const LANGUAGES_URL: &str = "/static/i18n/languages.json";

/// One namespace bundle URL, with the `?v=` cache buster i18next uses when the version is known.
#[cfg_attr(not(any(target_arch = "wasm32", test)), allow(dead_code))]
pub(crate) fn bundle_url(language: &str, namespace: &str, version: Option<&str>) -> String {
    let query = version
        .filter(|version| !version.is_empty())
        .map(|version| format!("?v={version}"))
        .unwrap_or_default();
    format!("/static/i18n/locales/{language}/{namespace}.json{query}")
}

/// The plugin language codes; empty on any failure or outside the browser.
pub async fn fetch_languages() -> Vec<String> {
    #[cfg(target_arch = "wasm32")]
    if let Some(json) = fetch_text(LANGUAGES_URL).await {
        return parse_languages_json(&json);
    }
    Vec::new()
}

/// The ten namespace bundles of `language`; a missing or broken file is skipped, so its keys
/// fall back to `en` like the server's `{}` for an omitted plugin namespace.
pub async fn fetch_bundles(language: &str, version: Option<&str>) -> PluginResources {
    #[allow(unused_mut)]
    let mut resources = PluginResources::new();
    #[cfg(target_arch = "wasm32")]
    for namespace in NAMESPACES {
        let url = bundle_url(language, namespace, version);
        if let Some(json) = fetch_text(&url).await {
            resources.insert_json(language, namespace, &json);
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = (language, version);
    resources
}

/// Runs one same-origin `fetch` in the browser; `None` for a non-2xx response or any error.
#[cfg(target_arch = "wasm32")]
async fn fetch_text(url: &str) -> Option<String> {
    let url = serde_json::to_string(&airflow_ui_api::with_base(url)).ok()?;
    dioxus::document::eval(&format!(
        "const response = await fetch({url});\
         if (!response.ok) throw new Error('HTTP ' + response.status);\
         return await response.text();"
    ))
    .join::<String>()
    .await
    .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundle_urls_match_the_i18next_load_path() {
        assert_eq!(
            bundle_url("xx", "common", None),
            "/static/i18n/locales/xx/common.json"
        );
        assert_eq!(
            bundle_url("pt-PT", "dag", Some("3.4.1")),
            "/static/i18n/locales/pt-PT/dag.json?v=3.4.1"
        );
        assert_eq!(
            bundle_url("xx", "common", Some("")),
            "/static/i18n/locales/xx/common.json"
        );
    }
}
