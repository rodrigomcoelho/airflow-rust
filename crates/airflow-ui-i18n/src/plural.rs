//! Cardinal plural categories, matching `Intl.PluralRules` for the 21 locales.
//!
//! Upstream: `apache/airflow@3.4.0:airflow-core/src/airflow/ui/public/i18n/locales`.
//! i18next 26.5.12 selects the suffix with
//! `new Intl.PluralRules(lng, { type: "cardinal" }).select(count)`
//! (`PluralResolver.getSuffix`). ICU4X implements the same CLDR data.

use icu_decimal::input::Decimal;
use icu_locale::Locale;
use icu_plurals::{
    PluralCategory, PluralOperands, PluralRuleType, PluralRules, PluralRulesOptions,
};

use crate::DEFAULT_LANGUAGE;

/// Builds the cardinal rules for a supported language, falling back to English.
pub(crate) fn rules(language: &str) -> PluralRules {
    let preferences = language
        .parse::<Locale>()
        .unwrap_or_else(|_| DEFAULT_LANGUAGE.parse().expect("English locale"))
        .into();

    PluralRules::try_new(
        preferences,
        PluralRulesOptions::default().with_type(PluralRuleType::Cardinal),
    )
    .expect("compiled ICU data contains every supported locale")
}

/// `Intl.PluralRules.select(count)` for the language's cardinal rules.
pub(crate) fn category(rules: &PluralRules, count: f64) -> PluralCategory {
    if !count.is_finite() {
        return PluralCategory::Other;
    }

    let decimal = Decimal::try_from_str(&count.to_string())
        .unwrap_or_else(|_| Decimal::from(count.trunc() as i64));
    rules.category_for(PluralOperands::from(&decimal))
}

/// The i18next suffix for a category (`_one`, `_few`, ...).
pub(crate) const fn suffix(category: PluralCategory) -> &'static str {
    match category {
        PluralCategory::Zero => "_zero",
        PluralCategory::One => "_one",
        PluralCategory::Two => "_two",
        PluralCategory::Few => "_few",
        PluralCategory::Many => "_many",
        PluralCategory::Other => "_other",
    }
}

/// The CLDR category name as it appears in the translation keys.
#[cfg(test)]
pub(crate) const fn name(category: PluralCategory) -> &'static str {
    match category {
        PluralCategory::Zero => "zero",
        PluralCategory::One => "one",
        PluralCategory::Two => "two",
        PluralCategory::Few => "few",
        PluralCategory::Many => "many",
        PluralCategory::Other => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SUPPORTED_LANGUAGES;

    fn selected(language: &str, count: f64) -> &'static str {
        name(category(&rules(language), count))
    }

    #[test]
    fn english_has_one_and_other() {
        assert_eq!(selected("en", 0.0), "other");
        assert_eq!(selected("en", 1.0), "one");
        assert_eq!(selected("en", 2.0), "other");
        assert_eq!(selected("en", 1.5), "other");
    }

    #[test]
    fn counts_match_intl_plural_rules_samples() {
        assert_eq!(selected("ar", 0.0), "zero");
        assert_eq!(selected("ar", 1.0), "one");
        assert_eq!(selected("ar", 2.0), "two");
        assert_eq!(selected("ar", 3.0), "few");
        assert_eq!(selected("ar", 11.0), "many");
        assert_eq!(selected("ar", 101.0), "other");

        assert_eq!(selected("ru", 1.0), "one");
        assert_eq!(selected("ru", 2.0), "few");
        assert_eq!(selected("ru", 5.0), "many");
        assert_eq!(selected("ru", 21.0), "one");

        assert_eq!(selected("pl", 2.0), "few");
        assert_eq!(selected("pl", 5.0), "many");
        assert_eq!(selected("pl", 1.5), "other");

        assert_eq!(selected("he", 2.0), "two");
        assert_eq!(selected("hi", 0.0), "one");
        assert_eq!(selected("pt", 0.0), "one");
        assert_eq!(selected("fr", 0.0), "one");
        assert_eq!(selected("th", 1.0), "other");
        assert_eq!(selected("zh-CN", 1.0), "other");
    }

    #[test]
    fn every_supported_locale_has_rules() {
        for (code, _) in SUPPORTED_LANGUAGES {
            let rules = rules(code);
            assert!(suffix(category(&rules, 1.0)).starts_with('_'), "{code}");
        }
    }

    #[derive(serde::Deserialize)]
    struct Golden {
        plurals: Vec<GoldenCase>,
    }

    #[derive(serde::Deserialize)]
    struct GoldenCase {
        language: String,
        count: f64,
        category: String,
    }

    #[test]
    fn matches_intl_plural_rules_for_every_recorded_locale_and_count() {
        let golden: Golden = serde_json::from_str(include_str!("../tests/golden/i18next.json"))
            .expect("valid golden file");

        for case in &golden.plurals {
            assert_eq!(
                selected(&case.language, case.count),
                case.category,
                "{} at {}",
                case.language,
                case.count
            );
        }
    }

    #[test]
    fn non_finite_counts_are_other() {
        let rules = rules("ar");
        assert_eq!(category(&rules, f64::NAN), PluralCategory::Other);
        assert_eq!(category(&rules, f64::INFINITY), PluralCategory::Other);
    }

    #[test]
    fn negative_counts_use_the_absolute_value_like_intl() {
        assert_eq!(selected("en", -1.0), "one");
        assert_eq!(selected("ru", -2.0), "few");
    }
}
