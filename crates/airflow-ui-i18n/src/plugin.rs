//! Plugin-contributed languages and their locale bundles.
//!
//! Upstream serves `GET /static/i18n/languages.json` (`{"languages": [...]}`) and merges plugin
//! translations into `/static/i18n/locales/{lng}/{ns}.json` before the static mount
//! (`core_api/app.py:init_ui_translation_views`, 3.4.0). The React client fetches the list and
//! loads every bundle over HTTP. This module keeps the fetched, runtime-owned bundles so
//! [`I18n`](crate::I18n) can resolve them before the embedded ones.
//!
//! The Rust api-server serves these routes natively from the embedded bundles plus the plugin
//! translations loaded at startup (`units/ui_i18n.rs`, F4). This module keeps the fetched,
//! runtime-owned bundles so [`I18n`](crate::I18n) can resolve them before the embedded ones.

use std::collections::HashMap;

use serde_json::Value;

/// Locale bundles fetched for plugin-contributed languages.
///
/// The upstream server merges plugin keys over the bundled JSON, so a fetched `(language,
/// namespace)` bundle replaces the embedded one for that pair. Missing namespaces fall through to
/// the embedded (or English) bundle, exactly like the empty objects the server returns for a new
/// plugin language.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PluginResources {
    resources: HashMap<String, HashMap<String, Value>>,
}

impl PluginResources {
    /// An empty set; the language still resolves from the embedded bundles and `en`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether no bundle was loaded.
    pub fn is_empty(&self) -> bool {
        self.resources.is_empty()
    }

    /// Adds one bundle from its JSON body. Malformed JSON and non-objects are ignored, like
    /// i18next's fail-soft HTTP backend.
    pub fn insert_json(&mut self, language: &str, namespace: &str, json: &str) {
        if let Ok(bundle @ Value::Object(_)) = serde_json::from_str(json) {
            self.insert(language, namespace, bundle);
        }
    }

    /// Adds one already-parsed bundle.
    pub fn insert(&mut self, language: &str, namespace: &str, bundle: Value) {
        self.resources
            .entry(language.to_owned())
            .or_default()
            .insert(namespace.to_owned(), bundle);
    }

    pub(crate) fn lookup(&self, language: &str, namespace: &str, key: &str) -> Option<&str> {
        crate::bundles::lookup_value(self.resources.get(language)?.get(namespace)?, key)
    }
}

/// Parses `GET /static/i18n/languages.json` (`{"languages": ["xx", ...]}`).
///
/// Any other shape, malformed JSON, or a non-string entry is ignored, mirroring React's
/// `resolveExtraLanguages` fail-soft behavior. Duplicate codes keep their first occurrence.
pub fn parse_languages_json(json: &str) -> Vec<String> {
    let Ok(value) = serde_json::from_str::<Value>(json) else {
        return Vec::new();
    };
    let Some(languages) = value.get("languages").and_then(Value::as_array) else {
        return Vec::new();
    };

    let mut codes = Vec::with_capacity(languages.len());
    for language in languages {
        let Some(code) = language.as_str() else {
            continue;
        };
        if !code.is_empty() && !codes.iter().any(|existing| existing == code) {
            codes.push(code.to_owned());
        }
    }
    codes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_server_language_list() {
        assert_eq!(
            parse_languages_json(r#"{"languages": ["xx", "pt-PT"]}"#),
            ["xx", "pt-PT"]
        );
    }

    #[test]
    fn ignores_missing_shapes_and_non_string_entries() {
        assert!(parse_languages_json("{}").is_empty());
        assert!(parse_languages_json(r#"{"languages": null}"#).is_empty());
        assert!(parse_languages_json(r#"{"languages": "xx"}"#).is_empty());
        assert!(parse_languages_json("not json").is_empty());
        assert_eq!(
            parse_languages_json(r#"{"languages": ["", 3, null, "xx", "xx"]}"#),
            ["xx"]
        );
    }

    #[test]
    fn keeps_the_first_duplicate_code() {
        assert_eq!(
            parse_languages_json(r#"{"languages": ["xx", "xx"]}"#),
            ["xx"]
        );
    }

    #[test]
    fn invalid_bundles_are_ignored_and_valid_ones_resolve() {
        let mut resources = PluginResources::new();
        assert!(resources.is_empty());
        resources.insert_json("xx", "common", "not json");
        resources.insert_json("xx", "common", "[1, 2]");
        assert!(resources.is_empty());

        resources.insert_json(
            "xx",
            "common",
            r#"{"plain": "Plugin", "group": {"inner": "Inner"}}"#,
        );
        assert_eq!(resources.lookup("xx", "common", "plain"), Some("Plugin"));
        assert_eq!(
            resources.lookup("xx", "common", "group.inner"),
            Some("Inner")
        );
        assert_eq!(resources.lookup("xx", "other", "plain"), None);
    }
}
