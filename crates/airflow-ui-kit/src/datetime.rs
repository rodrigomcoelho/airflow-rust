//! Date and duration formatting ported from `src/utils/datetimeUtils.ts`.
//!
//! English narrow forms are produced locally. The other 20 locales go through
//! the i18n unit's CLDR/ICU4X layer when it lands; this module deliberately
//! keeps the same band policy so only the unit words need localizing.
//! `shortcut: English-only narrow duration words, route through airflow-ui-i18n when it exposes Intl unit formatting`.

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use chrono_tz::Tz;

/// `DEFAULT_DATETIME_FORMAT` in `datetimeUtils.ts` (`YYYY-MM-DD HH:mm:ss`).
pub const DEFAULT_DATETIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

/// `DEFAULT_DATETIME_FORMAT_WITH_TZ`: the default format plus a `z` zone name.
///
/// Airflow's `Time` tooltip pins UTC, so the literal suffix is `UTC`.
pub const DEFAULT_DATETIME_FORMAT_WITH_TZ: &str = "%Y-%m-%d %H:%M:%S UTC";

const SECONDS_PER_MINUTE: f64 = 60.0;
const SECONDS_PER_HOUR: f64 = 3_600.0;
const SECONDS_PER_DAY: f64 = 86_400.0;

/// Parses the timestamp shapes the Airflow API and fixtures emit.
///
/// RFC 3339 is tried first, then a naive `YYYY-MM-DDTHH:mm:ss[.fff]` (treated
/// as UTC, as Airflow serializes UTC), then a bare date at midnight.
pub fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            return Some(naive.and_utc());
        }
    }
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|naive| naive.and_utc())
}

/// Formats `value` in `timezone` with a strftime `format`.
///
/// Returns the display text and the UTC tooltip text. The tooltip is `None`
/// when the selected zone is UTC (matching `Time.tsx`, which suppresses a
/// title that would repeat the visible time).
pub fn format_datetime(
    value: &str,
    timezone: &str,
    format: &str,
) -> Option<(String, Option<String>)> {
    let parsed = parse_datetime(value)?;
    let zone = timezone.parse::<Tz>().unwrap_or(Tz::UTC);
    let text = parsed.with_timezone(&zone).format(format).to_string();
    let needs_tooltip = !timezone.eq_ignore_ascii_case("UTC");
    let title = needs_tooltip.then(|| parsed.format(DEFAULT_DATETIME_FORMAT_WITH_TZ).to_string());
    Some((text, title))
}

/// A duration broken into the units `renderDuration` displays.
#[derive(Debug, Clone, Copy, PartialEq)]
struct DurationPart {
    value: f64,
    unit: &'static str,
    fraction_digits: usize,
}

/// Rounded, compact duration for tables and charts, e.g. `1h 2m`.
///
/// Port of `renderDuration` in `src/utils/datetimeUtils.ts`: three significant
/// digits per band, two units at most, promoting when rounding reaches the next
/// band. Returns `None` for missing, non-finite or negative input.
pub fn render_duration(seconds: Option<f64>) -> Option<String> {
    let seconds = usable_seconds(seconds)?;
    if seconds > 0.0 && seconds < 0.001 {
        return Some("<1ms".to_string());
    }
    Some(format_parts(&duration_parts(seconds)))
}

/// Exact duration for a `title`, e.g. `1h 2m 5.412s`.
///
/// Port of `renderExactDuration`: every non-zero unit down to fractional
/// seconds, so two similar runs remain distinguishable on hover.
pub fn render_exact_duration(seconds: Option<f64>) -> Option<String> {
    let total = usable_seconds(seconds)?;
    if total < 1.0 {
        return Some(format_parts(&duration_parts(total)));
    }

    let days = (total / SECONDS_PER_DAY).floor();
    let hours = ((total % SECONDS_PER_DAY) / SECONDS_PER_HOUR).floor();
    let minutes = ((total % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE).floor();
    let seconds = ((total % SECONDS_PER_MINUTE) * 1_000.0).round() / 1_000.0;
    let parts = [
        DurationPart {
            value: days,
            unit: "d",
            fraction_digits: 0,
        },
        DurationPart {
            value: hours,
            unit: "h",
            fraction_digits: 0,
        },
        DurationPart {
            value: minutes,
            unit: "m",
            fraction_digits: 0,
        },
        DurationPart {
            value: seconds,
            unit: "s",
            fraction_digits: 3,
        },
    ];
    Some(format_parts(
        &parts
            .into_iter()
            .filter(|part| part.value > 0.0)
            .collect::<Vec<_>>(),
    ))
}

fn usable_seconds(seconds: Option<f64>) -> Option<f64> {
    seconds.filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
}

/// Mirrors `getDurationParts` (the narrow English rendering of its output).
fn duration_parts(seconds: f64) -> Vec<DurationPart> {
    if seconds == 0.0 {
        return vec![DurationPart {
            value: 0.0,
            unit: "s",
            fraction_digits: 0,
        }];
    }

    if seconds < 1.0 {
        let milliseconds = (seconds * 1_000.0).round();
        return if milliseconds < 1_000.0 {
            vec![DurationPart {
                value: milliseconds,
                unit: "ms",
                fraction_digits: 0,
            }]
        } else {
            duration_parts(1.0)
        };
    }

    if seconds < SECONDS_PER_MINUTE {
        // Two decimals under 10s, one above, keeps three significant digits.
        let fraction_digits = if seconds < 10.0 { 2 } else { 1 };
        let rounded = round_to(seconds, fraction_digits);
        return if rounded < SECONDS_PER_MINUTE {
            vec![DurationPart {
                value: rounded,
                unit: "s",
                fraction_digits,
            }]
        } else {
            duration_parts(SECONDS_PER_MINUTE)
        };
    }

    if seconds < SECONDS_PER_HOUR {
        let minutes = (seconds / SECONDS_PER_MINUTE).floor();
        let remaining_seconds = (seconds - minutes * SECONDS_PER_MINUTE).round();
        if remaining_seconds == SECONDS_PER_MINUTE {
            return duration_parts((minutes + 1.0) * SECONDS_PER_MINUTE);
        }
        let mut parts = vec![DurationPart {
            value: minutes,
            unit: "m",
            fraction_digits: 0,
        }];
        if remaining_seconds > 0.0 {
            parts.push(DurationPart {
                value: remaining_seconds,
                unit: "s",
                fraction_digits: 0,
            });
        }
        return parts;
    }

    if seconds < SECONDS_PER_DAY {
        let hours = (seconds / SECONDS_PER_HOUR).floor();
        let remaining_minutes = ((seconds - hours * SECONDS_PER_HOUR) / SECONDS_PER_MINUTE).round();
        if remaining_minutes == 60.0 {
            return duration_parts((hours + 1.0) * SECONDS_PER_HOUR);
        }
        let mut parts = vec![DurationPart {
            value: hours,
            unit: "h",
            fraction_digits: 0,
        }];
        if remaining_minutes > 0.0 {
            parts.push(DurationPart {
                value: remaining_minutes,
                unit: "m",
                fraction_digits: 0,
            });
        }
        return parts;
    }

    let days = (seconds / SECONDS_PER_DAY).floor();
    let remaining_hours = ((seconds - days * SECONDS_PER_DAY) / SECONDS_PER_HOUR).round();
    if remaining_hours == 24.0 {
        return duration_parts((days + 1.0) * SECONDS_PER_DAY);
    }
    let mut parts = vec![DurationPart {
        value: days,
        unit: "d",
        fraction_digits: 0,
    }];
    if remaining_hours > 0.0 {
        parts.push(DurationPart {
            value: remaining_hours,
            unit: "h",
            fraction_digits: 0,
        });
    }
    parts
}

fn round_to(value: f64, fraction_digits: usize) -> f64 {
    let factor = 10f64.powi(fraction_digits as i32);
    (value * factor).round() / factor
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

fn format_parts(parts: &[DurationPart]) -> String {
    parts
        .iter()
        .map(|part| {
            format!(
                "{}{}",
                format_number(part.value, part.fraction_digits),
                part.unit
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_match_upstream_bands() {
        let cases = [
            (0.0, "0s"),
            (0.000_000_4, "<1ms"),
            (0.000_9, "<1ms"),
            (0.001, "1ms"),
            (0.083, "83ms"),
            (0.999_4, "999ms"),
            // Rounding out of the millisecond band promotes to seconds.
            (0.999_6, "1s"),
            (1.0, "1s"),
            (1.5, "1.5s"),
            (9.874_56, "9.87s"),
            // Three significant digits: one decimal from 10s up.
            (14.846, "14.8s"),
            (15.0, "15s"),
            (45.0, "45s"),
            (59.9, "59.9s"),
            // Rounding at the band's precision spills into the next band.
            (59.96, "1m"),
            (60.0, "1m"),
            (65.25, "1m 5s"),
            (545.0, "9m 5s"),
            (540.0, "9m"),
            (3_599.6, "1h"),
            (3_600.0, "1h"),
            (3_725.4, "1h 2m"),
            (5_400.0, "1h 30m"),
            (86_399.6, "1d"),
            (86_400.0, "1d"),
            (90_061.2, "1d 1h"),
            (102_600.0, "1d 5h"),
            (281_445.0, "3d 6h"),
        ];
        for (seconds, expected) in cases {
            assert_eq!(
                render_duration(Some(seconds)).as_deref(),
                Some(expected),
                "{seconds}"
            );
        }
        assert_eq!(render_duration(None), None);
        assert_eq!(render_duration(Some(f64::NAN)), None);
        assert_eq!(render_duration(Some(f64::INFINITY)), None);
        assert_eq!(render_duration(Some(-5.0)), None);
    }

    #[test]
    fn exact_durations_keep_the_units_the_rounded_form_drops() {
        let cases = [
            (3_725.412, "1h 2m 5.412s"),
            (102_600.0, "1d 4h 30m"),
            (281_445.0, "3d 6h 10m 45s"),
            (3_600.0, "1h"),
            (45.5, "45.5s"),
            (0.083, "83ms"),
        ];
        for (seconds, expected) in cases {
            assert_eq!(
                render_exact_duration(Some(seconds)).as_deref(),
                Some(expected)
            );
        }
        assert_eq!(render_duration(Some(3_725.412)).as_deref(), Some("1h 2m"));
        assert_eq!(render_exact_duration(None), None);
        assert_eq!(render_exact_duration(Some(-5.0)), None);
    }

    #[test]
    fn parses_rfc3339_naive_and_date_only() {
        assert_eq!(
            parse_datetime("2026-12-04T15:01:47Z").unwrap().to_rfc3339(),
            "2026-12-04T15:01:47+00:00"
        );
        assert_eq!(
            parse_datetime("2026-12-04T15:01:47.123+02:00")
                .unwrap()
                .to_rfc3339(),
            "2026-12-04T13:01:47.123+00:00"
        );
        assert_eq!(
            parse_datetime("2026-12-04T15:01:47.500")
                .unwrap()
                .to_rfc3339(),
            "2026-12-04T15:01:47.500+00:00"
        );
        assert_eq!(
            parse_datetime("2026-12-04").unwrap().to_rfc3339(),
            "2026-12-04T00:00:00+00:00"
        );
        assert_eq!(parse_datetime("not a date"), None);
    }

    #[test]
    fn formats_in_the_selected_zone_with_a_utc_tooltip() {
        let (text, title) = format_datetime(
            "2026-12-04T15:01:47Z",
            "Europe/Lisbon",
            DEFAULT_DATETIME_FORMAT,
        )
        .unwrap();
        assert_eq!(text, "2026-12-04 15:01:47");
        assert_eq!(title.as_deref(), Some("2026-12-04 15:01:47 UTC"));

        let (text, title) =
            format_datetime("2026-12-04T15:01:47Z", "UTC", DEFAULT_DATETIME_FORMAT).unwrap();
        assert_eq!(text, "2026-12-04 15:01:47");
        assert_eq!(title, None);

        let (text, _) =
            format_datetime("2026-12-04T15:01:47Z", "America/New_York", "%H:%M").unwrap();
        assert_eq!(text, "10:01");
    }
}
