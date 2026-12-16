//! Locale-aware relative time rendering.
//!
//! Upstream `getRelativeTime` in `src/utils/datetimeUtils.ts` selects the unit
//! and formats with `Intl.RelativeTimeFormat(locale, { numeric: "auto" })`.
//! The band policy stays in `airflow-ui-kit`; this module renders the long
//! relative-time patterns through ICU4X with the same CLDR plural and numeric
//! data.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use icu_decimal::input::Decimal;
use icu_experimental::relativetime::options::{Numeric, RelativeTimeFormatterOptions};
use icu_experimental::relativetime::{RelativeTimeFormatter, RelativeTimeFormatterPreferences};
use icu_locale::Locale;

use crate::duration::resolve_locale;

/// One relative-time unit, matching the `Intl.RelativeTimeFormat` units the UI uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelativeTimeUnit {
    /// Years (`year`).
    Year,
    /// Months (`month`).
    Month,
    /// Weeks (`week`).
    Week,
    /// Days (`day`).
    Day,
    /// Hours (`hour`).
    Hour,
    /// Minutes (`minute`).
    Minute,
    /// Seconds (`second`).
    Second,
}

struct Formatters {
    year: RelativeTimeFormatter,
    month: RelativeTimeFormatter,
    week: RelativeTimeFormatter,
    day: RelativeTimeFormatter,
    hour: RelativeTimeFormatter,
    minute: RelativeTimeFormatter,
    second: RelativeTimeFormatter,
}

impl Formatters {
    fn try_new(locale: &Locale) -> Option<Self> {
        let options = RelativeTimeFormatterOptions::default().with_numeric(Numeric::Auto);
        let prefs: RelativeTimeFormatterPreferences = locale.clone().into();
        Some(Self {
            year: RelativeTimeFormatter::try_new_long_year(prefs, options).ok()?,
            month: RelativeTimeFormatter::try_new_long_month(prefs, options).ok()?,
            week: RelativeTimeFormatter::try_new_long_week(prefs, options).ok()?,
            day: RelativeTimeFormatter::try_new_long_day(prefs, options).ok()?,
            hour: RelativeTimeFormatter::try_new_long_hour(prefs, options).ok()?,
            minute: RelativeTimeFormatter::try_new_long_minute(prefs, options).ok()?,
            second: RelativeTimeFormatter::try_new_long_second(prefs, options).ok()?,
        })
    }

    fn unit(&self, unit: RelativeTimeUnit) -> &RelativeTimeFormatter {
        match unit {
            RelativeTimeUnit::Year => &self.year,
            RelativeTimeUnit::Month => &self.month,
            RelativeTimeUnit::Week => &self.week,
            RelativeTimeUnit::Day => &self.day,
            RelativeTimeUnit::Hour => &self.hour,
            RelativeTimeUnit::Minute => &self.minute,
            RelativeTimeUnit::Second => &self.second,
        }
    }
}

thread_local! {
    static CACHE: RefCell<HashMap<String, Rc<Formatters>>> = RefCell::new(HashMap::new());
}

fn formatters(language: &str) -> Rc<Formatters> {
    let locale = resolve_locale(language);
    let key = locale.id.to_string();
    CACHE.with(|cache| {
        if let Some(formatters) = cache.borrow().get(&key) {
            return formatters.clone();
        }
        let built =
            Formatters::try_new(&locale).expect("compiled ICU data contains supported locales");
        let formatters = Rc::new(built);
        cache.borrow_mut().insert(key, formatters.clone());
        formatters
    })
}

/// Formats `value` in `unit` like `Intl.RelativeTimeFormat(language, { numeric: "auto" })`.
pub fn format_relative_time(language: &str, value: i64, unit: RelativeTimeUnit) -> String {
    formatters(language)
        .unit(unit)
        .format(Decimal::from(value))
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn format(language: &str, value: i64, unit: RelativeTimeUnit) -> String {
        format_relative_time(language, value, unit)
    }

    #[test]
    fn matches_intl_relativetimeformat_in_en_us() {
        let cases = [
            (-2, RelativeTimeUnit::Minute, "2 minutes ago"),
            (-1, RelativeTimeUnit::Minute, "1 minute ago"),
            (0, RelativeTimeUnit::Second, "now"),
            (10, RelativeTimeUnit::Second, "in 10 seconds"),
            (-1, RelativeTimeUnit::Day, "yesterday"),
            (1, RelativeTimeUnit::Day, "tomorrow"),
            (-1, RelativeTimeUnit::Week, "last week"),
            (1, RelativeTimeUnit::Month, "next month"),
            (2, RelativeTimeUnit::Year, "in 2 years"),
        ];
        for (value, unit, expected) in cases {
            assert_eq!(format("en-US", value, unit), expected, "{value} {unit:?}");
        }
    }

    #[test]
    fn matches_intl_relativetimeformat_in_german() {
        let cases = [
            (-1, RelativeTimeUnit::Minute, "vor 1 Minute"),
            (0, RelativeTimeUnit::Second, "jetzt"),
            (10, RelativeTimeUnit::Hour, "in 10 Stunden"),
            (-2, RelativeTimeUnit::Day, "vorgestern"),
            (-1, RelativeTimeUnit::Day, "gestern"),
            (1, RelativeTimeUnit::Day, "morgen"),
            (-1, RelativeTimeUnit::Week, "letzte Woche"),
            (1, RelativeTimeUnit::Month, "nächsten Monat"),
            (2, RelativeTimeUnit::Year, "in 2 Jahren"),
        ];
        for (value, unit, expected) in cases {
            assert_eq!(format("de", value, unit), expected, "{value} {unit:?}");
        }
    }

    #[test]
    fn matches_intl_relativetimeformat_in_arabic() {
        let cases = [
            (-1, RelativeTimeUnit::Minute, "قبل دقيقة واحدة"),
            (-2, RelativeTimeUnit::Minute, "قبل دقيقتين"),
            (0, RelativeTimeUnit::Second, "الآن"),
            (10, RelativeTimeUnit::Second, "خلال 10 ثوانٍ"),
            (-1, RelativeTimeUnit::Day, "أمس"),
            (2, RelativeTimeUnit::Day, "بعد الغد"),
            (-1, RelativeTimeUnit::Week, "الأسبوع الماضي"),
            (10, RelativeTimeUnit::Year, "خلال 10 سنوات"),
        ];
        for (value, unit, expected) in cases {
            assert_eq!(format("ar", value, unit), expected, "{value} {unit:?}");
        }
    }

    #[test]
    fn an_unknown_locale_falls_back_to_english() {
        assert_eq!(format("xx", -2, RelativeTimeUnit::Minute), "2 minutes ago");
    }

    #[test]
    fn groups_numbers_like_intl() {
        assert_eq!(format("de", 1234, RelativeTimeUnit::Day), "in 1.234 Tagen");
    }
}
