//! Locale-aware narrow duration rendering.
//!
//! Upstream `renderDuration` in `src/utils/datetimeUtils.ts` formats each part with
//! `Intl.NumberFormat(locale, { style: "unit", unit, unitDisplay: "narrow",
//! maximumFractionDigits })` and joins multiple parts with
//! `Intl.ListFormat(locale, { style: "narrow", type: "unit" })`. The band policy
//! stays in `airflow-ui-kit`; this module renders the parts through ICU4X using
//! the same CLDR unit and list patterns.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use icu_decimal::input::Decimal;
use icu_experimental::dimension::units::categorized_formatter::CategorizedFormatter;
use icu_experimental::dimension::units::options::Width;
use icu_experimental::measure::category::{CategorizedMeasureUnit, Duration};
use icu_list::ListFormatter;
use icu_list::options::{ListFormatterOptions, ListLength};
use icu_locale::Locale;

use crate::{DEFAULT_LANGUAGE, SUPPORTED_LANGUAGES};

/// One duration unit, matching the `DurationUnit` values in `datetimeUtils.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationUnit {
    /// Days (`day`).
    Day,
    /// Hours (`hour`).
    Hour,
    /// Minutes (`minute`).
    Minute,
    /// Seconds (`second`).
    Second,
    /// Milliseconds (`millisecond`).
    Millisecond,
}

/// One already-rounded duration part.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DurationPart {
    /// The rounded numeric value.
    pub value: f64,
    /// The unit to display.
    pub unit: DurationUnit,
    /// The `maximumFractionDigits` passed to `Intl.NumberFormat`.
    pub fraction_digits: usize,
}

struct Formatters {
    day: CategorizedFormatter<Duration>,
    hour: CategorizedFormatter<Duration>,
    minute: CategorizedFormatter<Duration>,
    second: CategorizedFormatter<Duration>,
    millisecond: CategorizedFormatter<Duration>,
    list: ListFormatter,
}

fn unit_formatter(
    locale: Locale,
    unit: CategorizedMeasureUnit<Duration>,
) -> Option<CategorizedFormatter<Duration>> {
    CategorizedFormatter::<Duration>::try_new_outlier(locale.into(), unit, Width::Narrow.into())
        .ok()
}

impl Formatters {
    fn try_new(locale: &Locale) -> Option<Self> {
        let list = ListFormatter::try_new_unit(
            locale.clone().into(),
            ListFormatterOptions::default().with_length(ListLength::Narrow),
        )
        .ok()?;
        Some(Self {
            day: unit_formatter(locale.clone(), Duration::day())?,
            hour: unit_formatter(locale.clone(), Duration::hour())?,
            minute: unit_formatter(locale.clone(), Duration::minute())?,
            second: unit_formatter(locale.clone(), Duration::second())?,
            millisecond: unit_formatter(locale.clone(), Duration::millisecond())?,
            list,
        })
    }

    fn unit(&self, unit: DurationUnit) -> &CategorizedFormatter<Duration> {
        match unit {
            DurationUnit::Day => &self.day,
            DurationUnit::Hour => &self.hour,
            DurationUnit::Minute => &self.minute,
            DurationUnit::Second => &self.second,
            DurationUnit::Millisecond => &self.millisecond,
        }
    }
}

thread_local! {
    static CACHE: RefCell<HashMap<String, Rc<Formatters>>> = RefCell::new(HashMap::new());
}

pub(crate) fn resolve_locale(language: &str) -> Locale {
    if let Ok(locale) = language.parse::<Locale>()
        && SUPPORTED_LANGUAGES
            .iter()
            .any(|(code, _)| code.split('-').next() == Some(locale.id.language.as_str()))
    {
        return locale;
    }
    DEFAULT_LANGUAGE.parse::<Locale>().expect("English locale")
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

/// Formats duration parts the way `renderDuration`/`renderExactDuration` do.
pub fn format_duration(language: &str, parts: &[DurationPart]) -> String {
    let formatters = formatters(language);
    let formatted: Vec<String> = parts
        .iter()
        .map(|part| {
            let number = format_number(part.value, part.fraction_digits);
            let decimal = Decimal::try_from_str(&number)
                .expect("formatted duration value is a valid decimal");
            formatters
                .unit(part.unit)
                .format_fixed_decimal(&decimal)
                .to_string()
        })
        .collect();
    if formatted.len() > 1 {
        formatters.list.format_to_string(formatted.iter())
    } else {
        formatted.into_iter().next().unwrap_or_default()
    }
}

/// `Intl.NumberFormat` with `maximumFractionDigits` and trailing zeros removed.
fn format_number(value: f64, fraction_digits: usize) -> String {
    let fixed = format!("{value:.fraction_digits$}");
    if fraction_digits == 0 {
        return fixed;
    }
    let trimmed = fixed.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}
