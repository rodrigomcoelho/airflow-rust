//! Airflow 3.4.0 UI translations with an i18next-compatible resolver.
//!
//! The crate embeds the 21 upstream locale bundles unchanged (210 JSON files,
//! Apache-2.0, see `locales/NOTICE`) and resolves keys with the same rules the
//! React UI uses: namespaces, dotted keys, the `en` fallback chain, `{{var}}` and
//! `{{count, number}}` interpolation, `$t()` nesting, plural and context suffixes
//! selected with ICU4X, and RTL detection.
//!
//! Upstream reference:
//! `apache/airflow@3.4.0:airflow-core/src/airflow/ui/src/i18n/config.ts` and
//! `apache/airflow@3.4.0:airflow-core/src/airflow/ui/public/i18n/locales`.
//!
//! ```
//! use airflow_ui_i18n::{I18n, TranslateArgs};
//!
//! let i18n = I18n::new("de");
//! let text = i18n.t(
//!     "components",
//!     "graph.taskCount",
//!     &TranslateArgs::new().count(1234.0),
//! );
//! assert_eq!(text, "1.234 Tasks");
//! ```

#![deny(unsafe_code)]

mod bundles;
mod duration;
mod interpolate;
mod number;
mod plugin;
mod plural;
mod relative;

pub mod detect;
pub mod resolver;

pub use bundles::{embedded_bundle, is_bundled_language};
pub use detect::{Direction, accepted_language, detect_language, direction, normalize_language};
pub use duration::{DurationPart, DurationUnit, format_duration};
pub use number::format_number;
pub use plugin::{PluginResources, parse_languages_json};
pub use relative::{RelativeTimeUnit, format_relative_time};
pub use resolver::{I18n, TranslateArgs, Value};

/// The default and fallback language (`fallbackLng: "en"` upstream).
pub const DEFAULT_LANGUAGE: &str = "en";

/// The default namespace (`defaultNS: "common"` upstream).
pub const DEFAULT_NAMESPACE: &str = "common";

/// All 21 locales shipped by Airflow 3.4.0, with the names shown in the language
/// selector (`supportedLanguages` in upstream `i18n/config.ts`).
pub const SUPPORTED_LANGUAGES: [(&str, &str); 21] = [
    ("en", "English"),
    ("ar", "العربية"),
    ("ca", "Català"),
    ("de", "Deutsch"),
    ("el", "Ελληνικά"),
    ("es", "Español"),
    ("fr", "Français"),
    ("he", "עברית"),
    ("hi", "हिन्दी"),
    ("hu", "Magyar"),
    ("it", "Italiano"),
    ("ja", "日本語"),
    ("ko", "한국어"),
    ("nl", "Nederlands"),
    ("pl", "Polski"),
    ("pt", "Português"),
    ("ru", "Русский"),
    ("th", "ไทย"),
    ("tr", "Türkçe"),
    ("zh-CN", "简体中文"),
    ("zh-TW", "繁體中文"),
];

/// The eight namespaces upstream preloads (`namespaces` in `i18n/config.ts`).
pub const PRELOADED_NAMESPACES: [&str; 8] = [
    "common",
    "dashboard",
    "dags",
    "admin",
    "browse",
    "assets",
    "components",
    "hitl",
];

/// Every namespace on disk; `dag` and `tasks` are loaded on demand upstream.
pub const NAMESPACES: [&str; 10] = [
    "common",
    "dashboard",
    "dags",
    "admin",
    "browse",
    "assets",
    "components",
    "hitl",
    "dag",
    "tasks",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exposes_the_upstream_language_list() {
        assert_eq!(SUPPORTED_LANGUAGES.len(), 21);
        assert_eq!(SUPPORTED_LANGUAGES[0], ("en", "English"));
        assert_eq!(SUPPORTED_LANGUAGES[20], ("zh-TW", "繁體中文"));
    }

    #[test]
    fn every_namespace_has_a_bundle_in_every_language() {
        for (language, _) in SUPPORTED_LANGUAGES {
            for namespace in NAMESPACES {
                assert!(
                    bundles::Bundles::embedded()
                        .get(language, namespace)
                        .is_some(),
                    "missing {language}/{namespace}.json"
                );
            }
        }
    }

    #[test]
    fn translates_the_documented_example() {
        let i18n = I18n::new("de");
        assert_eq!(
            i18n.t(
                "components",
                "graph.taskCount",
                &TranslateArgs::new().count(1234.0)
            ),
            "1.234 Tasks"
        );
    }
}
