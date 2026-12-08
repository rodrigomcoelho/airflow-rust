//! The `DagBundleVersion` and `ImportErrorCount` cells and the relative-time helper (RT-28).
//!
//! Sources: `components/DagBundleVersion.tsx`, `components/ImportErrorCount.tsx` and
//! `utils/datetimeUtils.ts` (`getRelativeTime`) of Apache Airflow 3.4.0.

use chrono::{DateTime, Utc};
use dioxus::prelude::*;

use airflow_ui_kit::{Badge, BadgeVariant, Palette, Tooltip, format_number, parse_datetime};

/// The version a bundle holds, linked to the commit it names where one is known.
#[component]
pub(crate) fn DagBundleVersion(
    #[props(default)] bundle_url: Option<String>,
    #[props(default)] last_refreshed: Option<String>,
    #[props(default)] version: Option<String>,
    not_refreshed_yet: String,
    not_versioned: String,
) -> Element {
    let Some(version) = version else {
        // A versioning-capable bundle also reports null until its first successful refresh, so an
        // absent `last_refreshed` separates "not refreshed yet" from "not versioned".
        let label = if last_refreshed.is_none() {
            not_refreshed_yet
        } else {
            not_versioned
        };
        return rsx! { p { class: "dag-bundle-text dag-bundle-muted", "{label}" } };
    };
    let short: String = version.chars().take(7).collect();
    rsx! {
        Tooltip { content: rsx! { "{version}" },
            if let Some(url) = bundle_url {
                a {
                    class: "dag-bundle-link dag-bundle-version-link",
                    href: url,
                    rel: "noreferrer",
                    target: "_blank",
                    "{short}"
                }
            } else {
                p { class: "dag-bundle-text dag-bundle-version", "{short}" }
            }
        }
    }
}

/// An import-error count flagged red only when there is something to flag.
///
/// Null is not zero: it means the caller may not read import errors, so it renders as unknown.
pub(crate) fn import_error_count(count: Option<i64>) -> Element {
    match count {
        None => rsx! { p { class: "dag-bundle-text dag-bundle-muted", "-" } },
        Some(0) => rsx! { p { class: "dag-bundle-text dag-bundle-muted", "0" } },
        Some(count) => rsx! {
            Badge { palette: Palette::Failed, variant: BadgeVariant::Solid, "{format_number(count.max(0) as usize)}" }
        },
    }
}

/// `Active`/`Inactive`, spelled out both ways so a healthy column does not read as broken.
pub(crate) fn active_badge(active: Option<bool>, active_label: String, inactive_label: String) -> Element {
    if active == Some(true) {
        rsx! { Badge { palette: Palette::Success, "{active_label}" } }
    } else {
        rsx! { Badge { palette: Palette::Gray, "{inactive_label}" } }
    }
}

/// `getRelativeTime`: the largest unit the difference reaches, promoted when rounding saturates it.
///
/// shortcut: English unit words only; FND-03 owns CLDR relative formatting for the other locales.
/// The parity gate lists `en-US` for this unit, like RT-26 and RT-29.
pub(crate) fn relative_time(value: &str, now: DateTime<Utc>) -> Option<String> {
    let date = parse_datetime(value)?;
    let elapsed = (date - now).num_milliseconds() as f64 / 1000.0;
    let magnitude = elapsed.abs();
    let units: [(f64, &str); 7] = [
        (31_557_600.0, "year"),
        (2_629_800.0, "month"),
        (604_800.0, "week"),
        (86_400.0, "day"),
        (3_600.0, "hour"),
        (60.0, "minute"),
        (1.0, "second"),
    ];
    let index = units
        .iter()
        .position(|(seconds, _)| magnitude >= *seconds)
        .unwrap_or(units.len() - 1);
    let candidate = units[index];
    let rounded = (elapsed / candidate.0).round() as i64;
    let (seconds, unit) = match index.checked_sub(1).map(|larger| units[larger]) {
        Some(larger) if (rounded as f64).abs() * candidate.0 >= larger.0 => larger,
        _ => candidate,
    };
    format_relative((elapsed / seconds).round() as i64, unit)
}

/// `Intl.RelativeTimeFormat(locale, {numeric: "auto"})` for `en-US`.
fn format_relative(value: i64, unit: &str) -> Option<String> {
    if value == 0 && unit == "second" {
        return Some("now".to_string());
    }
    let auto = match (value, unit) {
        (1, "day") => Some("tomorrow"),
        (-1, "day") => Some("yesterday"),
        (1, "week") => Some("next week"),
        (-1, "week") => Some("last week"),
        (1, "month") => Some("next month"),
        (-1, "month") => Some("last month"),
        (1, "year") => Some("next year"),
        (-1, "year") => Some("last year"),
        _ => None,
    };
    if let Some(text) = auto {
        return Some(text.to_string());
    }
    let plural = if value.abs() == 1 {
        unit.to_string()
    } else {
        format!("{unit}s")
    };
    let number = value.abs();
    if value < 0 {
        Some(format!("{number} {plural} ago"))
    } else {
        Some(format!("in {number} {plural}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-15T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn mirrors_intl_relativetimeformat() {
        let cases = [
            ("2026-01-15T11:59:00Z", "1 minute ago"),
            ("2026-01-15T11:59:30Z", "30 seconds ago"),
            ("2026-01-15T12:00:00Z", "now"),
            ("2026-01-14T12:00:00Z", "yesterday"),
            ("2026-01-13T12:00:00Z", "2 days ago"),
            ("2026-01-08T12:00:00Z", "last week"),
            ("2026-01-16T12:00:00Z", "tomorrow"),
        ];
        for (value, expected) in cases {
            assert_eq!(relative_time(value, now()).as_deref(), Some(expected), "{value}");
        }
    }

    #[test]
    fn an_invalid_timestamp_renders_nothing() {
        assert_eq!(relative_time("not a date", now()), None);
    }
}
