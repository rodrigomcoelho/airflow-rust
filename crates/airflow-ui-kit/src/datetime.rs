//! Date and duration formatting ported from `src/utils/datetimeUtils.ts`.
//!
//! The band policy lives here; `airflow-ui-i18n` renders the narrow unit
//! strings and list joiners with CLDR data for the active locale.

use airflow_ui_i18n::{DurationPart, DurationUnit, RelativeTimeUnit};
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

/// Rounded, compact duration for tables and charts, e.g. `1h 2m`.
///
/// Port of `renderDuration` in `src/utils/datetimeUtils.ts`: three significant
/// digits per band, two units at most, promoting when rounding reaches the next
/// band. Returns `None` for missing, non-finite or negative input.
pub fn render_duration(seconds: Option<f64>, locale: &str) -> Option<String> {
    let seconds = usable_seconds(seconds)?;
    if seconds > 0.0 && seconds < 0.001 {
        return Some(format!(
            "<{}",
            format_parts(
                locale,
                &[DurationPart {
                    value: 1.0,
                    unit: DurationUnit::Millisecond,
                    fraction_digits: 0,
                }]
            )
        ));
    }
    Some(format_parts(locale, &duration_parts(seconds)))
}

/// Exact duration for a `title`, e.g. `1h 2m 5.412s`.
///
/// Port of `renderExactDuration`: every non-zero unit down to fractional
/// seconds, so two similar runs remain distinguishable on hover.
pub fn render_exact_duration(seconds: Option<f64>, locale: &str) -> Option<String> {
    let total = usable_seconds(seconds)?;
    if total < 1.0 {
        return Some(format_parts(locale, &duration_parts(total)));
    }

    let days = (total / SECONDS_PER_DAY).floor();
    let hours = ((total % SECONDS_PER_DAY) / SECONDS_PER_HOUR).floor();
    let minutes = ((total % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE).floor();
    let seconds = ((total % SECONDS_PER_MINUTE) * 1_000.0).round() / 1_000.0;
    let parts = [
        DurationPart {
            value: days,
            unit: DurationUnit::Day,
            fraction_digits: 0,
        },
        DurationPart {
            value: hours,
            unit: DurationUnit::Hour,
            fraction_digits: 0,
        },
        DurationPart {
            value: minutes,
            unit: DurationUnit::Minute,
            fraction_digits: 0,
        },
        DurationPart {
            value: seconds,
            unit: DurationUnit::Second,
            fraction_digits: 3,
        },
    ];
    Some(format_parts(
        locale,
        &parts
            .into_iter()
            .filter(|part| part.value > 0.0)
            .collect::<Vec<_>>(),
    ))
}

/// `getRelativeTime`: the largest unit the difference reaches, promoted when rounding saturates it.
///
/// Port of `getRelativeTime` in `src/utils/datetimeUtils.ts`; formatting uses
/// `Intl.RelativeTimeFormat(locale, { numeric: "auto" })` patterns through ICU4X.
pub fn relative_time(value: &str, now: DateTime<Utc>, locale: &str) -> Option<String> {
    let date = parse_datetime(value)?;
    let elapsed = (date - now).num_milliseconds() as f64 / 1000.0;
    let magnitude = elapsed.abs();
    let units: [(f64, RelativeTimeUnit); 7] = [
        (31_557_600.0, RelativeTimeUnit::Year),
        (2_629_800.0, RelativeTimeUnit::Month),
        (604_800.0, RelativeTimeUnit::Week),
        (86_400.0, RelativeTimeUnit::Day),
        (3_600.0, RelativeTimeUnit::Hour),
        (60.0, RelativeTimeUnit::Minute),
        (1.0, RelativeTimeUnit::Second),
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
    Some(airflow_ui_i18n::format_relative_time(
        locale,
        (elapsed / seconds).round() as i64,
        unit,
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
            unit: DurationUnit::Second,
            fraction_digits: 0,
        }];
    }

    if seconds < 1.0 {
        let milliseconds = (seconds * 1_000.0).round();
        return if milliseconds < 1_000.0 {
            vec![DurationPart {
                value: milliseconds,
                unit: DurationUnit::Millisecond,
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
                unit: DurationUnit::Second,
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
            unit: DurationUnit::Minute,
            fraction_digits: 0,
        }];
        if remaining_seconds > 0.0 {
            parts.push(DurationPart {
                value: remaining_seconds,
                unit: DurationUnit::Second,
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
            unit: DurationUnit::Hour,
            fraction_digits: 0,
        }];
        if remaining_minutes > 0.0 {
            parts.push(DurationPart {
                value: remaining_minutes,
                unit: DurationUnit::Minute,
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
        unit: DurationUnit::Day,
        fraction_digits: 0,
    }];
    if remaining_hours > 0.0 {
        parts.push(DurationPart {
            value: remaining_hours,
            unit: DurationUnit::Hour,
            fraction_digits: 0,
        });
    }
    parts
}

fn round_to(value: f64, fraction_digits: usize) -> f64 {
    let factor = 10f64.powi(fraction_digits as i32);
    (value * factor).round() / factor
}

fn format_parts(locale: &str, parts: &[DurationPart]) -> String {
    airflow_ui_i18n::format_duration(locale, parts)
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
                render_duration(Some(seconds), "en").as_deref(),
                Some(expected),
                "{seconds}"
            );
        }
        assert_eq!(render_duration(None, "en"), None);
        assert_eq!(render_duration(Some(f64::NAN), "en"), None);
        assert_eq!(render_duration(Some(f64::INFINITY), "en"), None);
        assert_eq!(render_duration(Some(-5.0), "en"), None);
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
                render_exact_duration(Some(seconds), "en").as_deref(),
                Some(expected)
            );
        }
        assert_eq!(
            render_duration(Some(3_725.412), "en").as_deref(),
            Some("1h 2m")
        );
        assert_eq!(render_exact_duration(None, "en"), None);
        assert_eq!(render_exact_duration(Some(-5.0), "en"), None);
    }

    #[test]
    fn durations_match_intl_narrow_output_in_every_locale() {
        let cases = [
            ("en", "48s", "2m 6s", "9.87s", "1h 2m 5.412s", "<1ms"),
            (
                "ar",
                "48 \u{62b}",
                "2 \u{62f} \u{648}6 \u{62b}",
                "9.87 \u{62b}",
                "1 \u{633} \u{648}2 \u{62f} \u{648}5.412 \u{62b}",
                "<1 \u{645}\u{644}\u{64a} \u{62b}",
            ),
            (
                "ca",
                "48 s",
                "2 min i 6 s",
                "9,87 s",
                "1 h, 2 min i 5,412 s",
                "<1 ms",
            ),
            (
                "de",
                "48 Sek.",
                "2 Min., 6 Sek.",
                "9,87 Sek.",
                "1h, 2 Min. und 5,412 Sek.",
                "<1ms",
            ),
            (
                "el",
                "48 \u{3b4}",
                "2 \u{3bb} 6 \u{3b4}",
                "9,87 \u{3b4}",
                "1 \u{3ce} 2 \u{3bb} 5,412 \u{3b4}",
                "<1 ms",
            ),
            ("es", "48s", "2min 6s", "9,87s", "1h 2min 5,412s", "<1ms"),
            ("fr", "48s", "2min 6s", "9,87s", "1h 2min 5,412s", "<1ms"),
            (
                "he",
                "48 \u{5e9}\u{5e0}\u{5f3}",
                "2 \u{5d3}\u{5e7}\u{5f3} 6 \u{5e9}\u{5e0}\u{5f3}",
                "9.87 \u{5e9}\u{5e0}\u{5f3}",
                "1 \u{5e9}\u{5e2}\u{5f3} 2 \u{5d3}\u{5e7}\u{5f3} 5.412 \u{5e9}\u{5e0}\u{5f3}",
                "<1 ms",
            ),
            (
                "hi",
                "48 \u{938}\u{947}",
                "2 \u{92e}\u{93f} 6 \u{938}\u{947}",
                "9.87 \u{938}\u{947}",
                "1 \u{918}\u{902}, 2 \u{92e}\u{93f} 5.412 \u{938}\u{947}",
                "<1 \u{92e}\u{93f}\u{970}\u{938}\u{947}\u{970}",
            ),
            (
                "hu",
                "48 mp",
                "2 p \u{e9}s 6 mp",
                "9,87 mp",
                "1 \u{f3}, 2 p \u{e9}s 5,412 mp",
                "<1 ms",
            ),
            ("it", "48s", "2min 6s", "9,87s", "1h 2min 5,412s", "<1ms"),
            ("ja", "48s", "2m6s", "9.87s", "1h2m5.412s", "<1ms"),
            (
                "ko",
                "48\u{cd08}",
                "2\u{bd84} 6\u{cd08}",
                "9.87\u{cd08}",
                "1\u{c2dc}\u{ac04} 2\u{bd84} 5.412\u{cd08}",
                "<1ms",
            ),
            (
                "nl",
                "48 s",
                "2 m, 6 s",
                "9,87 s",
                "1 u, 2 m, 5,412 s",
                "<1 ms",
            ),
            (
                "pl",
                "48 s",
                "2 min i 6 s",
                "9,87 s",
                "1 h, 2 min i 5,412 s",
                "<1 ms",
            ),
            (
                "pt",
                "48 s",
                "2 min 6 s",
                "9,87 s",
                "1 h 2 min 5,412 s",
                "<1 ms",
            ),
            (
                "ru",
                "48 \u{441}",
                "2 \u{43c}\u{438}\u{43d} 6 \u{441}",
                "9,87 \u{441}",
                "1 \u{447} 2 \u{43c}\u{438}\u{43d} 5,412 \u{441}",
                "<1 \u{43c}\u{441}",
            ),
            (
                "th",
                "48\u{e27}\u{e34}",
                "2\u{e19}\u{e32}\u{e17}\u{e35} 6\u{e27}\u{e34}",
                "9.87\u{e27}\u{e34}",
                "1\u{e0a}\u{e21}. 2\u{e19}\u{e32}\u{e17}\u{e35} 5.412\u{e27}\u{e34}",
                "<1 \u{e21}\u{e34}\u{e25}\u{e25}\u{e34}\u{e27}\u{e34}",
            ),
            ("tr", "48sn", "2d 6sn", "9,87sn", "1 sa 2d 5,412sn", "<1msn"),
            (
                "zh-CN",
                "48\u{79d2}",
                "2\u{5206}\u{949f}6\u{79d2}",
                "9.87\u{79d2}",
                "1\u{5c0f}\u{65f6}2\u{5206}\u{949f}5.412\u{79d2}",
                "<1ms",
            ),
            (
                "zh-TW",
                "48 \u{79d2}",
                "2 \u{5206}\u{9418}6 \u{79d2}",
                "9.87 \u{79d2}",
                "1 \u{5c0f}\u{6642}2 \u{5206}\u{9418}5.412 \u{79d2}",
                "<1 \u{6beb}\u{79d2}",
            ),
        ];
        for (locale, short, two_part, decimal, exact, below_ms) in cases {
            assert_eq!(
                render_duration(Some(48.0), locale).as_deref(),
                Some(short),
                "{locale} 48s"
            );
            assert_eq!(
                render_duration(Some(126.0), locale).as_deref(),
                Some(two_part),
                "{locale} 2m 6s"
            );
            assert_eq!(
                render_duration(Some(9.874_56), locale).as_deref(),
                Some(decimal),
                "{locale} 9.87s"
            );
            assert_eq!(
                render_exact_duration(Some(3_725.412), locale).as_deref(),
                Some(exact),
                "{locale} exact"
            );
            assert_eq!(
                render_duration(Some(0.0005), locale).as_deref(),
                Some(below_ms),
                "{locale} <1ms"
            );
        }
        assert_eq!(render_duration(Some(48.0), "xx").as_deref(), Some("48s"));
        assert_eq!(
            render_duration(Some(864_000_000.0), "de").as_deref(),
            Some("10.000 T")
        );
        assert_eq!(
            render_duration(Some(864_000_000.0), "ru").as_deref(),
            Some("10\u{a0}000 \u{434}.")
        );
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

    #[test]
    fn relative_time_matches_intl_relativetimeformat_in_en_us_de_and_ar() {
        let now = parse_datetime("2026-01-15T12:00:00Z").unwrap();
        let cases = [
            (
                "2026-01-15T11:59:00Z",
                "1 minute ago",
                "vor 1 Minute",
                "قبل دقيقة واحدة",
            ),
            (
                "2026-01-15T11:59:30Z",
                "30 seconds ago",
                "vor 30 Sekunden",
                "قبل 30 ثانية",
            ),
            ("2026-01-15T12:00:00Z", "now", "jetzt", "الآن"),
            (
                "2026-01-15T11:00:00Z",
                "1 hour ago",
                "vor 1 Stunde",
                "قبل ساعة واحدة",
            ),
            ("2026-01-14T12:00:00Z", "yesterday", "gestern", "أمس"),
            (
                "2026-01-13T12:00:00Z",
                "2 days ago",
                "vorgestern",
                "أول أمس",
            ),
            (
                "2026-01-08T12:00:00Z",
                "last week",
                "letzte Woche",
                "الأسبوع الماضي",
            ),
            ("2026-01-16T12:00:00Z", "tomorrow", "morgen", "غدًا"),
            (
                "2026-02-15T12:00:00Z",
                "next month",
                "nächsten Monat",
                "الشهر القادم",
            ),
            (
                "2027-02-15T12:00:00Z",
                "next year",
                "nächstes Jahr",
                "السنة القادمة",
            ),
        ];
        for (value, en, de, ar) in cases {
            assert_eq!(
                relative_time(value, now, "en-US").as_deref(),
                Some(en),
                "{value} en-US"
            );
            assert_eq!(
                relative_time(value, now, "de").as_deref(),
                Some(de),
                "{value} de"
            );
            assert_eq!(
                relative_time(value, now, "ar").as_deref(),
                Some(ar),
                "{value} ar"
            );
        }
        assert_eq!(relative_time("not a date", now, "en-US"), None);
        assert_eq!(
            relative_time("2026-01-15T11:56:20Z", now, "de").as_deref(),
            Some("vor 4 Minuten")
        );
        assert_eq!(
            relative_time("2026-01-15T11:59:00Z", now, "xx").as_deref(),
            Some("1 minute ago")
        );
    }

    #[test]
    fn relative_time_promotes_when_rounding_saturates_the_larger_unit() {
        let now = parse_datetime("2026-01-15T12:00:00Z").unwrap();
        // 59.6 seconds rounds to 60 seconds, which saturates the minute band.
        assert_eq!(
            relative_time("2026-01-15T11:59:00.400Z", now, "en-US").as_deref(),
            Some("1 minute ago")
        );
        // 6.99 days rounds to 7 days, which saturates the week band.
        assert_eq!(
            relative_time("2026-01-08T12:14:24Z", now, "en-US").as_deref(),
            Some("last week")
        );
    }
}
