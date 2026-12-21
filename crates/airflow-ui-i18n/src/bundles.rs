//! Embedded Apache Airflow 3.4.0 translation bundles.
//!
//! Files come from `apache/airflow@3.4.0:airflow-core/src/airflow/ui/public/i18n/locales`
//! and are embedded unchanged; `locales/NOTICE` records the attribution.

use std::collections::HashMap;
use std::sync::OnceLock;

use serde_json::Value;

include!(concat!(env!("OUT_DIR"), "/locales.rs"));

static EMBEDDED: OnceLock<Bundles> = OnceLock::new();

/// All locale bundles, parsed once per process (or once per WASM instance).
pub(crate) struct Bundles {
    // i18next loads one resource bundle per (language, namespace) pair.
    resources: HashMap<&'static str, HashMap<&'static str, Value>>,
}

impl Bundles {
    /// Returns the embedded Airflow bundles.
    pub(crate) fn embedded() -> &'static Self {
        EMBEDDED.get_or_init(|| Self::parse(RAW_BUNDLES))
    }

    fn parse(raw: &[(&'static str, &'static str, &'static str)]) -> Self {
        let mut resources: HashMap<&'static str, HashMap<&'static str, Value>> = HashMap::new();

        for (language, namespace, json) in raw {
            let bundle = serde_json::from_str(json).unwrap_or_else(|error| {
                panic!("invalid embedded translation {language}/{namespace}.json: {error}")
            });
            resources
                .entry(language)
                .or_default()
                .insert(namespace, bundle);
        }

        Self { resources }
    }

    pub(crate) fn get(&self, language: &str, namespace: &str) -> Option<&Value> {
        self.resources.get(language)?.get(namespace)
    }

    /// Resolves a translation key exactly like i18next's `deepFind`: a literal flat key
    /// wins over dotted traversal, so upstream keys such as `limitedList.allItems`
    /// resolve even though the same bundle also contains a `limitedList` string.
    pub(crate) fn lookup<'a>(
        &'a self,
        language: &str,
        namespace: &str,
        key: &str,
    ) -> Option<&'a str> {
        lookup_value(self.get(language, namespace)?, key)
    }
}

/// The raw upstream JSON of one embedded `(language, namespace)` bundle.
///
/// The bytes are the 3.4.1 static files unchanged, so serving them directly keeps the
/// browser's `/static/i18n/locales/*` responses byte-identical to the dist mount.
pub fn embedded_bundle(language: &str, namespace: &str) -> Option<&'static str> {
    RAW_BUNDLES
        .iter()
        .find(|(code, name, _)| *code == language && *name == namespace)
        .map(|(_, _, json)| *json)
}

/// Whether `language` is one of the 21 bundled locales (the upstream `bundled_languages`).
pub fn is_bundled_language(language: &str) -> bool {
    RAW_BUNDLES.iter().any(|(code, _, _)| *code == language)
}

/// Resolves one key inside a parsed bundle with i18next's `deepFind` rules: a literal flat key
/// wins over dotted traversal, and only string values are translations (JSON `null` and numbers
/// are not).
pub(crate) fn lookup_value<'a>(bundle: &'a Value, key: &str) -> Option<&'a str> {
    bundle
        .get(key)
        .or_else(|| key.split('.').try_fold(bundle, |node, part| node.get(part)))?
        .as_str()
}

#[cfg(test)]
pub(crate) fn test_bundles(raw: &[(&'static str, &'static str, &'static str)]) -> Bundles {
    Bundles::parse(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embeds_every_upstream_locale_and_namespace() {
        assert_eq!(RAW_BUNDLES.len(), 210);
    }

    #[test]
    fn every_bundle_parses_as_an_object() {
        let bundles = Bundles::embedded();

        for (language, namespace, _) in RAW_BUNDLES {
            let bundle = bundles
                .get(language, namespace)
                .unwrap_or_else(|| panic!("missing {language}/{namespace}"));
            assert!(
                bundle.is_object(),
                "{language}/{namespace} is not a JSON object"
            );
        }
    }

    #[test]
    fn exposes_the_embedded_bundles_for_static_serving() {
        assert!(is_bundled_language("en"));
        assert!(is_bundled_language("zh-TW"));
        assert!(!is_bundled_language("eo"));
        assert!(embedded_bundle("ar", "common").unwrap().starts_with('{'));
        assert!(embedded_bundle("eo", "common").is_none());
        assert!(embedded_bundle("en", "nope").is_none());
    }

    #[test]
    fn prefers_literal_flat_keys_over_dotted_traversal() {
        let bundles = Bundles::embedded();

        assert_eq!(
            bundles.lookup("en", "components", "limitedList.allItems"),
            Some("All {{count, number}} items:")
        );
        assert_eq!(
            bundles.lookup("en", "components", "limitedList.limitedList"),
            None
        );
    }

    #[test]
    fn rejects_null_values_like_i18next() {
        let bundles = test_bundles(&[("en", "test", r#"{"nil": null, "empty": ""}"#)]);

        assert_eq!(bundles.lookup("en", "test", "nil"), None);
        assert_eq!(bundles.lookup("en", "test", "empty"), Some(""));
    }
}
