//! Locale-aware decimal formatting for `{{count, number}}`.
//!
//! Upstream: i18next 26.5.12's `Formatter` number format, which is
//! `new Intl.NumberFormat(lng).format(value)`; the UI uses it for every
//! `{{count, number}}`/`{{total, number}}` placeholder.
//!
//! `Intl.NumberFormat` defaults to at most three fraction digits and locale
//! grouping. ICU4X's `DecimalFormatter` matches both for the counts the UI
//! passes; fractional values are rounded with Rust's `{:.3}`, which differs
//! from ECMA-402's half-expand only for exact half cases such as `0.0005`.

use icu_decimal::DecimalFormatter;
use icu_decimal::input::Decimal;
use icu_decimal::options::DecimalFormatterOptions;
use icu_locale::Locale;

use crate::DEFAULT_LANGUAGE;

/// Builds a formatter for a supported language, falling back to English.
pub(crate) fn formatter(language: &str) -> DecimalFormatter {
    let preferences = language
        .parse::<Locale>()
        .unwrap_or_else(|_| DEFAULT_LANGUAGE.parse().expect("English locale"))
        .into();

    DecimalFormatter::try_new(preferences, DecimalFormatterOptions::default())
        .expect("compiled ICU data contains every supported locale")
}

/// Formats a number like `Intl.NumberFormat(language).format(value)`.
pub fn format_number(language: &str, value: f64) -> String {
    format(&formatter(language), value)
}

/// Formats a number with an existing formatter.
pub(crate) fn format(formatter: &DecimalFormatter, value: f64) -> String {
    if !value.is_finite() {
        return value.to_string();
    }

    // `Intl.NumberFormat`'s default is maximumFractionDigits: 3. Rust's
    // formatting produces the shortest representation above that precision.
    let rounded = format!("{value:.3}");
    let rounded = rounded.trim_end_matches('0').trim_end_matches('.');

    let decimal = Decimal::try_from_str(rounded).unwrap_or_else(|_| Decimal::from(0));
    formatter.format(&decimal).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(language: &str, value: f64) -> String {
        format(&formatter(language), value)
    }

    #[test]
    fn public_format_number_matches_intl() {
        assert_eq!(format_number("de", 1234.0), "1.234");
        assert_eq!(format_number("en", 1234.0), "1,234");
    }

    #[test]
    fn groups_integers_like_intl() {
        assert_eq!(number("en", 1234.0), "1,234");
        assert_eq!(number("en", 56789.0), "56,789");
        assert_eq!(number("de", 1234.0), "1.234");
        assert_eq!(number("pt", 1234.0), "1.234");
        assert_eq!(number("hi", 1234567.0), "12,34,567");
    }

    #[test]
    fn keeps_locales_without_grouping_at_four_digits() {
        assert_eq!(number("pl", 1234.0), "1234");
        assert_eq!(number("es", 1234.0), "1234");
        assert_eq!(number("it", 1234.0), "1234");
    }

    #[test]
    fn does_not_group_below_four_digits() {
        assert_eq!(number("en", 0.0), "0");
        assert_eq!(number("en", 101.0), "101");
    }

    #[test]
    fn uses_at_most_three_fraction_digits() {
        assert_eq!(number("en", 1.5), "1.5");
        assert_eq!(number("en", 1.23456), "1.235");
        assert_eq!(number("en", 1.0), "1");
    }

    #[derive(serde::Deserialize)]
    struct Golden {
        numbers: Vec<GoldenCase>,
    }

    #[derive(serde::Deserialize)]
    struct GoldenCase {
        language: String,
        value: f64,
        expected: String,
    }

    #[test]
    fn matches_intl_number_format_for_every_recorded_locale_and_value() {
        let golden: Golden = serde_json::from_str(include_str!("../tests/golden/i18next.json"))
            .expect("valid golden file");

        for case in &golden.numbers {
            assert_eq!(
                number(&case.language, case.value),
                case.expected,
                "{} at {}",
                case.language,
                case.value
            );
        }
    }

    #[test]
    fn every_supported_locale_formats() {
        for (code, _) in crate::SUPPORTED_LANGUAGES {
            assert_eq!(number(code, 2.0), "2", "{code}");
        }
    }
}
