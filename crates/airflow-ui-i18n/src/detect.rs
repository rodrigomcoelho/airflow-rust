//! Language detection and normalization, ported from the upstream i18next setup.
//!
//! Upstream: `apache/airflow@3.4.0:airflow-core/src/airflow/ui/src/i18n/config.ts`
//! (`supportedLanguages`, `convertDetectedLanguage`, and the
//! `localStorage → navigator → htmlTag` detection order).
//!
//! The server cannot read `localStorage`, so the fullstack deployment mirrors the
//! language into the `airflow_ui_locale` cookie and the server resolves
//! `cookie → localStorage key value → Accept-Language` (maintainer decision 13).

use icu_locale::Locale;

use crate::{DEFAULT_LANGUAGE, SUPPORTED_LANGUAGES};

/// Cookie that mirrors the language selected in the UI.
pub const LANGUAGE_COOKIE: &str = "airflow_ui_locale";

/// `i18next-browser-languagedetector` cache key. Upstream keeps this key in
/// `localStorage`; the Rust UI reads and writes the same one.
pub const LANGUAGE_STORAGE_KEY: &str = "i18nextLng";

/// Text direction, matching `i18n.dir()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Left to right.
    Ltr,
    /// Right to left.
    Rtl,
}

impl Direction {
    /// The value used in the HTML `dir` attribute.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ltr => "ltr",
            Self::Rtl => "rtl",
        }
    }
}

/// `i18n.dir()` for the languages Airflow ships. Upstream's `i18next` returns
/// `rtl` for Arabic and Hebrew, and `ltr` for the other 19 locales.
pub fn direction(language: &str) -> Direction {
    match language_base(language) {
        "ar" | "he" => Direction::Rtl,
        _ => Direction::Ltr,
    }
}

/// Port of `convertDetectedLanguage` from upstream `i18n/config.ts`.
///
/// It normalizes one BCP-47 tag and never guesses: a tag that `Intl.Locale`
/// rejects is returned unchanged, exactly like upstream. Chinese variants are
/// resolved by script because the UI distinguishes `zh-CN` from `zh-TW`.
pub fn normalize_language(language: &str) -> String {
    // `Intl.Locale` rejects underscore tags such as the stale `zh_TW`; ICU4X is
    // lenient, so reject them up front to keep the fallback behavior identical.
    if language.contains('_') {
        return language.to_owned();
    }

    let Ok(locale) = language.parse::<Locale>() else {
        return language.to_owned();
    };

    let base = locale.id.to_string();
    if let Some(supported) = supported_code(&base) {
        return supported.to_owned();
    }

    let language_part = locale.id.language.as_str();
    if let Some(supported) = supported_code(language_part) {
        return supported.to_owned();
    }

    if language_part == "zh" {
        return chinese_variant(&locale).to_owned();
    }

    language.to_owned()
}

/// Picks the UI language from the three available sources, in the decided order.
///
/// `cookie` is the value of [`LANGUAGE_COOKIE`], `local_storage` the value of
/// [`LANGUAGE_STORAGE_KEY`], and `accept_language` the raw request header.
pub fn detect_language(
    cookie: Option<&str>,
    local_storage: Option<&str>,
    accept_language: Option<&str>,
) -> String {
    for candidate in [cookie, local_storage].into_iter().flatten() {
        let candidate = candidate.trim();
        if candidate.is_empty() {
            continue;
        }

        let normalized = normalize_language(candidate);
        if let Some(supported) = supported_code(&normalized) {
            return supported.to_owned();
        }
    }

    if let Some(header) = accept_language {
        for tag in parse_accept_language(header) {
            let normalized = normalize_language(&tag);
            if let Some(supported) = supported_code(&normalized) {
                return supported.to_owned();
            }
        }
    }

    DEFAULT_LANGUAGE.to_owned()
}

/// The code to activate for a requested language: one of the 21 bundled locales or one of the
/// plugin-contributed codes. An exact plugin code wins over the built-in base it normalizes to,
/// so a plugin's `pt-PT` is not collapsed to the bundled `pt`. Unknown codes return `None`, and
/// the caller keeps the current language (React's `supportedLngs` fallback).
pub fn accepted_language(language: &str, extra: &[String]) -> Option<String> {
    let language = language.trim();
    if language.is_empty() {
        return None;
    }
    if let Some(code) = extra
        .iter()
        .find(|code| code.eq_ignore_ascii_case(language))
    {
        return Some(code.clone());
    }

    let normalized = normalize_language(language);
    supported_code(&normalized).map(str::to_owned)
}

/// Parses an `Accept-Language` header into tags ordered by quality, dropping
/// `q=0` entries and the `*` wildcard. Ties keep header order.
pub fn parse_accept_language(header: &str) -> Vec<String> {
    let mut weighted: Vec<(f32, String)> = header
        .split(',')
        .filter_map(|entry| {
            let mut parts = entry.split(';');
            let tag = parts.next()?.trim();
            if tag.is_empty() || tag == "*" {
                return None;
            }

            let quality = parts
                .filter_map(|parameter| parameter.trim().strip_prefix("q="))
                .find_map(|quality| quality.trim().parse::<f32>().ok())
                .unwrap_or(1.0);

            (quality > 0.0).then(|| (quality, tag.to_owned()))
        })
        .collect();

    weighted.sort_by(|left, right| right.0.total_cmp(&left.0));
    weighted.into_iter().map(|(_, tag)| tag).collect()
}

fn language_base(language: &str) -> &str {
    language.split(['-', '_']).next().unwrap_or(language)
}

fn supported_code(code: &str) -> Option<&'static str> {
    SUPPORTED_LANGUAGES
        .iter()
        .map(|(code, _)| *code)
        .find(|supported| supported.eq_ignore_ascii_case(code))
}

fn chinese_variant(locale: &Locale) -> &'static str {
    if locale
        .id
        .script
        .as_ref()
        .is_some_and(|script| script.as_str() == "Hant")
    {
        return "zh-TW";
    }
    if locale
        .id
        .script
        .as_ref()
        .is_some_and(|script| script.as_str() == "Hans")
    {
        return "zh-CN";
    }

    // CLDR's likely-subtags table (what `Intl.Locale.maximize()` uses) maps
    // Hong Kong/Macau/Taiwan to Traditional and everything else to Simplified.
    match locale.id.region.as_ref().map(|region| region.as_str()) {
        Some("TW" | "HK" | "MO") => "zh-TW",
        _ => "zh-CN",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_exact_supported_codes() {
        for (code, _) in SUPPORTED_LANGUAGES {
            assert_eq!(normalize_language(code), code);
        }
    }

    #[test]
    fn normalizes_browser_casing() {
        assert_eq!(normalize_language("ZH-CN"), "zh-CN");
        assert_eq!(normalize_language("PT-br"), "pt");
        assert_eq!(normalize_language("en-GB"), "en");
        assert_eq!(normalize_language("he-IL"), "he");
    }

    #[test]
    fn resolves_chinese_scripts_and_regions_like_intl_locale_maximize() {
        assert_eq!(normalize_language("zh"), "zh-CN");
        assert_eq!(normalize_language("zh-SG"), "zh-CN");
        assert_eq!(normalize_language("zh-Hans"), "zh-CN");
        assert_eq!(normalize_language("zh-Hans-HK"), "zh-CN");
        assert_eq!(normalize_language("zh-HK"), "zh-TW");
        assert_eq!(normalize_language("zh-MO"), "zh-TW");
        assert_eq!(normalize_language("zh-Hant"), "zh-TW");
        assert_eq!(normalize_language("zh-Hant-CN"), "zh-TW");
    }

    #[test]
    fn leaves_unknown_or_malformed_tags_untouched() {
        assert_eq!(normalize_language("zh_TW"), "zh_TW");
        assert_eq!(normalize_language("not a locale"), "not a locale");
        assert_eq!(normalize_language("cy-GB"), "cy-GB");
    }

    #[test]
    fn detects_cookie_then_storage_then_header() {
        assert_eq!(
            detect_language(Some("de"), Some("pt"), Some("ja,en;q=0.5")),
            "de"
        );
        assert_eq!(
            detect_language(None, Some("pt-BR"), Some("ja,en;q=0.5")),
            "pt"
        );
        assert_eq!(detect_language(Some("xx"), Some("pt"), Some("ja")), "pt");
        assert_eq!(detect_language(None, None, Some("ja,en;q=0.5")), "ja");
        assert_eq!(detect_language(None, None, None), "en");
    }

    #[test]
    fn skips_unsupported_header_entries() {
        assert_eq!(
            detect_language(None, None, Some("cy-GB,en-US;q=0.9,de;q=0.8")),
            "en"
        );
    }

    #[test]
    fn parses_accept_language_by_quality_with_stable_ties() {
        assert_eq!(
            parse_accept_language("en-US,en;q=0.9,pt-BR;q=0.8,de;q=0"),
            ["en-US", "en", "pt-BR"]
        );
        assert_eq!(
            parse_accept_language("ja,de;q=0.8,fr;q=0.8"),
            ["ja", "de", "fr"]
        );
        assert_eq!(parse_accept_language("*"), Vec::<String>::new());
    }

    #[test]
    fn accepts_built_in_and_plugin_codes_and_rejects_the_rest() {
        let extra = ["xx".to_string(), "pt-PT".to_string()];
        assert_eq!(accepted_language("de", &extra).as_deref(), Some("de"));
        assert_eq!(
            accepted_language("PT-br", &extra).as_deref(),
            Some("pt"),
            "region variants normalize to the built-in base"
        );
        assert_eq!(accepted_language("xx", &extra).as_deref(), Some("xx"));
        assert_eq!(accepted_language("XX", &extra).as_deref(), Some("xx"));
        assert_eq!(
            accepted_language("pt-PT", &extra).as_deref(),
            Some("pt-PT"),
            "an exact plugin code is not collapsed to its built-in base"
        );
        assert_eq!(accepted_language("cy", &extra), None);
        assert_eq!(accepted_language("not a locale", &extra), None);
        assert_eq!(accepted_language("", &extra), None);
        assert_eq!(accepted_language("de", &[]).as_deref(), Some("de"));
    }

    #[test]
    fn direction_matches_i18next_for_supported_locales() {
        assert_eq!(direction("ar"), Direction::Rtl);
        assert_eq!(direction("he-IL"), Direction::Rtl);
        assert_eq!(direction("en"), Direction::Ltr);
        assert_eq!(direction("zh-TW"), Direction::Ltr);
        assert_eq!(Direction::Rtl.as_str(), "rtl");
    }
}
