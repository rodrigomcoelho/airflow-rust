//! Date and date-range math for the filter pills.
//!
//! Ported from `src/hooks/useDateRangeFilter.ts` and
//! `src/components/FilterBar/filters/DateRangeCalendar.tsx`, keeping dayjs's
//! text formats and inclusive-end-of-day semantics:
//!
//! - inputs are `YYYY/MM/DD` and `HH:mm`, strict;
//! - a missing time means the start of the day, or the end of the day for the
//!   range's upper bound (`23:59:59.999` in the selected timezone);
//! - committed values are ISO strings in UTC with milliseconds;
//! - comparisons ignore sub-minute differences so re-deriving an unchanged
//!   value does not rewrite the URL.

use chrono::{
    DateTime, Datelike, Duration, LocalResult, Months, NaiveDate, NaiveTime, SecondsFormat,
    TimeZone, Utc,
};
use chrono_tz::Tz;

use super::types::DateRangeValue;

pub const DATE_INPUT_FORMAT: &str = "%Y/%m/%d";
pub const TIME_INPUT_FORMAT: &str = "%H:%M";

/// Which end of a range a calendar click is editing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DateSelection {
    #[default]
    None,
    Start,
    End,
}

/// The four text inputs of the range editor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeInputs {
    pub start: String,
    pub start_time: String,
    pub end: String,
    pub end_time: String,
}

/// A validation error anchored to one editor field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DateRangeValidation {
    pub field: ValidationField,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValidationField {
    Start,
    End,
    StartTime,
    EndTime,
    Range,
}

impl ValidationField {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::End => "end",
            Self::StartTime => "startTime",
            Self::EndTime => "endTime",
            Self::Range => "range",
        }
    }
}

/// `validateDateInput`: empty is valid; the parsed date must round-trip the
/// exact format so `2026/2/3` and `2026/02/31` are rejected.
pub fn validate_date_input(value: &str) -> bool {
    if value.trim().is_empty() {
        return true;
    }
    NaiveDate::parse_from_str(value, DATE_INPUT_FORMAT)
        .map(|date| date.format(DATE_INPUT_FORMAT).to_string() == value)
        .unwrap_or(false)
}

/// `validateTimeInput`, with the same exact-format rule.
pub fn validate_time_input(value: &str) -> bool {
    if value.trim().is_empty() {
        return true;
    }
    NaiveTime::parse_from_str(value, TIME_INPUT_FORMAT)
        .map(|time| time.format(TIME_INPUT_FORMAT).to_string() == value)
        .unwrap_or(false)
}

fn timezone(name: &str) -> Tz {
    name.parse::<Tz>().unwrap_or(chrono_tz::UTC)
}

/// Convert a local wall-clock time to the UTC ISO string dayjs emits. A gap in
/// the daylight-saving calendar moves forward one hour; an ambiguous time takes
/// the earlier offset.
fn local_to_iso(date: NaiveDate, time: NaiveTime, timezone: &Tz) -> Option<String> {
    let naive = date.and_time(time);
    let resolved = match timezone.from_local_datetime(&naive) {
        LocalResult::Single(value) => Some(value),
        LocalResult::Ambiguous(earlier, _) => Some(earlier),
        LocalResult::None => timezone
            .from_local_datetime(&(naive + Duration::hours(1)))
            .earliest(),
    }?;
    Some(
        resolved
            .with_timezone(&Utc)
            .to_rfc3339_opts(SecondsFormat::Millis, true),
    )
}

/// `combineDateAndTime`: the date is mandatory; an absent or invalid time falls
/// back to the start or end of the day.
pub fn combine_date_and_time(
    date: &str,
    time: &str,
    timezone_name: &str,
    end_of_day: bool,
) -> Option<String> {
    let date = NaiveDate::parse_from_str(date, DATE_INPUT_FORMAT).ok()?;
    let timezone = timezone(timezone_name);

    let time = if time.trim().is_empty() || !validate_time_input(time) {
        if end_of_day {
            NaiveTime::from_hms_milli_opt(23, 59, 59, 999)?
        } else {
            NaiveTime::from_hms_opt(0, 0, 0)?
        }
    } else {
        NaiveTime::parse_from_str(time, TIME_INPUT_FORMAT).ok()?
    };

    local_to_iso(date, time, &timezone)
}

/// Format an ISO instant as `MMM DD, YYYY HH:mm` in `timezone_name`.
pub fn format_datetime(iso: &str, timezone_name: &str) -> Option<String> {
    let parsed = DateTime::parse_from_rfc3339(iso).ok()?;
    let timezone = timezone(timezone_name);
    Some(
        parsed
            .with_timezone(&timezone)
            .format("%b %d, %Y %H:%M")
            .to_string(),
    )
}

fn format_date(iso: &str, timezone_name: &str) -> Option<String> {
    let parsed = DateTime::parse_from_rfc3339(iso).ok()?;
    let timezone = timezone(timezone_name);
    Some(
        parsed
            .with_timezone(&timezone)
            .format("%b %d, %Y")
            .to_string(),
    )
}

fn format_time(iso: &str, timezone_name: &str) -> Option<String> {
    let parsed = DateTime::parse_from_rfc3339(iso).ok()?;
    let timezone = timezone(timezone_name);
    Some(parsed.with_timezone(&timezone).format("%H:%M").to_string())
}

/// `formatDisplayValue`: same-day ranges collapse the repeated date.
pub fn format_range_display(
    value: &DateRangeValue,
    timezone_name: &str,
    from_label: &str,
    to_label: &str,
) -> String {
    match (&value.start_date, &value.end_date) {
        (Some(start), Some(end)) => {
            let same_day = format_date(start, timezone_name) == format_date(end, timezone_name);
            if same_day {
                let date = format_date(start, timezone_name).unwrap_or_default();
                let start_time = format_time(start, timezone_name).unwrap_or_default();
                let end_time = format_time(end, timezone_name).unwrap_or_default();
                format!("{date} {start_time} - {end_time}")
            } else {
                match (
                    format_datetime(start, timezone_name),
                    format_datetime(end, timezone_name),
                ) {
                    (Some(start), Some(end)) => format!("{start} - {end}"),
                    _ => String::new(),
                }
            }
        }
        (Some(start), None) => format!(
            "{from_label} {}",
            format_datetime(start, timezone_name).unwrap_or_default()
        ),
        (None, Some(end)) => format!(
            "{to_label} {}",
            format_datetime(end, timezone_name).unwrap_or_default()
        ),
        (None, None) => String::new(),
    }
}

/// `splitValue`: an ISO instant as the editor's date and time strings in the
/// selected timezone.
pub fn range_inputs(value: &DateRangeValue, timezone_name: &str) -> RangeInputs {
    let split = |iso: Option<&String>| -> (String, String) {
        let Some(iso) = iso else {
            return (String::new(), String::new());
        };
        let Ok(parsed) = DateTime::parse_from_rfc3339(iso) else {
            return (String::new(), String::new());
        };
        let timezone = timezone(timezone_name);
        let local = parsed.with_timezone(&timezone);
        (
            local.format(DATE_INPUT_FORMAT).to_string(),
            local.format(TIME_INPUT_FORMAT).to_string(),
        )
    };
    let (start, start_time) = split(value.start_date.as_ref());
    let (end, end_time) = split(value.end_date.as_ref());
    RangeInputs {
        start,
        start_time,
        end,
        end_time,
    }
}

/// `isSameMinuteValue`: both absent, or both valid and in the same minute.
pub fn same_minute(next: Option<&str>, current: Option<&str>) -> bool {
    match (
        next.filter(|value| !value.is_empty()),
        current.filter(|value| !value.is_empty()),
    ) {
        (None, None) => true,
        (Some(next), Some(current)) => {
            let Ok(next) = DateTime::parse_from_rfc3339(next) else {
                return false;
            };
            let Ok(current) = DateTime::parse_from_rfc3339(current) else {
                return false;
            };
            next.timestamp() / 60 == current.timestamp() / 60
        }
        _ => false,
    }
}

/// `commitEditingState`'s equality guard: a calendar-picked `23:59:59.999`
/// matches a typed `23:59`.
pub fn range_is_same_to_the_minute(next: &DateRangeValue, current: &DateRangeValue) -> bool {
    same_minute(next.start_date.as_deref(), current.start_date.as_deref())
        && same_minute(next.end_date.as_deref(), current.end_date.as_deref())
}

fn compare_instants(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    let left = DateTime::parse_from_rfc3339(left).ok()?;
    let right = DateTime::parse_from_rfc3339(right).ok()?;
    Some(left.cmp(&right))
}

/// `validateInputs`: format errors per field plus the start-before-end rule.
pub fn validate_range_inputs(
    inputs: &RangeInputs,
    timezone_name: &str,
) -> Vec<DateRangeValidation> {
    let mut errors = Vec::new();

    if !inputs.start.is_empty() && !validate_date_input(&inputs.start) {
        errors.push(DateRangeValidation {
            field: ValidationField::Start,
            message: "Invalid date format.".to_string(),
        });
    }
    if !inputs.end.is_empty() && !validate_date_input(&inputs.end) {
        errors.push(DateRangeValidation {
            field: ValidationField::End,
            message: "Invalid date format.".to_string(),
        });
    }
    if !inputs.start_time.is_empty() && !validate_time_input(&inputs.start_time) {
        errors.push(DateRangeValidation {
            field: ValidationField::StartTime,
            message: "Invalid time format.".to_string(),
        });
    }
    if !inputs.end_time.is_empty() && !validate_time_input(&inputs.end_time) {
        errors.push(DateRangeValidation {
            field: ValidationField::EndTime,
            message: "Invalid time format.".to_string(),
        });
    }

    if !inputs.start.is_empty()
        && !inputs.end.is_empty()
        && validate_date_input(&inputs.start)
        && validate_date_input(&inputs.end)
    {
        let start = combine_date_and_time(&inputs.start, &inputs.start_time, timezone_name, false);
        let end = combine_date_and_time(&inputs.end, &inputs.end_time, timezone_name, true);
        if let (Some(start), Some(end)) = (start, end)
            && compare_instants(&start, &end).is_some_and(|order| order.is_gt())
        {
            errors.push(DateRangeValidation {
                field: ValidationField::Range,
                message: "Start date/time must be before end date/time".to_string(),
            });
        }
    }

    errors
}

/// `commitEditingState`: valid inputs become an ISO range, absent sides stay
/// `None`.
pub fn commit_range_inputs(inputs: &RangeInputs, timezone_name: &str) -> Option<DateRangeValue> {
    if !validate_range_inputs(inputs, timezone_name).is_empty() {
        return None;
    }
    Some(DateRangeValue {
        start_date: combine_date_and_time(&inputs.start, &inputs.start_time, timezone_name, false),
        end_date: combine_date_and_time(&inputs.end, &inputs.end_time, timezone_name, true),
    })
}

/// The 4–6 week grid the calendar renders: the Sunday on or before the first of
/// the month through the Saturday on or after its last day.
pub fn calendar_days(year: i32, month: u32) -> Vec<NaiveDate> {
    let Some(first) = NaiveDate::from_ymd_opt(year, month, 1) else {
        return Vec::new();
    };
    let start = first - Duration::days(i64::from(first.weekday().num_days_from_sunday()));
    let last = first
        .checked_add_months(Months::new(1))
        .and_then(|next| next.checked_sub_days(chrono::Days::new(1)))
        .unwrap_or(first);
    let end = last + Duration::days(i64::from(6 - last.weekday().num_days_from_sunday()));

    let mut days = Vec::new();
    let mut day = start;
    while day <= end {
        days.push(day);
        day += Duration::days(1);
    }
    days
}

/// dayjs `format("dd")` for the English locale.
pub const WEEKDAY_HEADERS: [&str; 7] = ["Su", "Mo", "Tu", "We", "Th", "Fr", "Sa"];

/// `MMM YYYY`, the calendar's month heading.
pub fn month_label(year: i32, month: u32) -> String {
    NaiveDate::from_ymd_opt(year, month, 1)
        .map(|date| date.format("%b %Y").to_string())
        .unwrap_or_default()
}

/// Move the calendar a month, clamping to the first of the month.
pub fn shift_month(year: i32, month: u32, forward: bool) -> (i32, u32) {
    let Some(first) = NaiveDate::from_ymd_opt(year, month, 1) else {
        return (year, month);
    };
    let moved = if forward {
        first.checked_add_months(Months::new(1))
    } else {
        first.checked_sub_months(Months::new(1))
    };
    match moved {
        Some(date) => (date.year(), date.month()),
        None => (year, month),
    }
}

/// `handleDateClick`: the next range value and the next selection target.
/// Clicking before the start moves the start; clicking after the end clears the
/// end so the range stays ordered.
pub fn apply_calendar_click(
    value: &DateRangeValue,
    selection: DateSelection,
    clicked: NaiveDate,
    timezone_name: &str,
) -> (DateRangeValue, DateSelection) {
    let timezone = timezone(timezone_name);
    let start_date = value
        .start_date
        .as_deref()
        .and_then(|iso| DateTime::parse_from_rfc3339(iso).ok())
        .map(|date| date.with_timezone(&timezone).date_naive());
    let end_date = value
        .end_date
        .as_deref()
        .and_then(|iso| DateTime::parse_from_rfc3339(iso).ok())
        .map(|date| date.with_timezone(&timezone).date_naive());

    let start_of_day = |date: NaiveDate| {
        combine_date_and_time(
            &date.format(DATE_INPUT_FORMAT).to_string(),
            "",
            timezone_name,
            false,
        )
    };
    let end_of_day = |date: NaiveDate| {
        combine_date_and_time(
            &date.format(DATE_INPUT_FORMAT).to_string(),
            "",
            timezone_name,
            true,
        )
    };

    if selection == DateSelection::Start || (start_date.is_none() && end_date.is_none()) {
        let next_end = match end_date {
            Some(end) if clicked > end => None,
            _ => value.end_date.clone(),
        };
        return (
            DateRangeValue {
                start_date: start_of_day(clicked),
                end_date: next_end,
            },
            DateSelection::End,
        );
    }

    if start_date.is_some_and(|start| clicked < start) {
        return (
            DateRangeValue {
                start_date: start_of_day(clicked),
                end_date: end_of_day(clicked),
            },
            DateSelection::None,
        );
    }

    (
        DateRangeValue {
            start_date: value.start_date.clone(),
            end_date: end_of_day(clicked),
        },
        DateSelection::None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_input_formats() {
        assert!(validate_date_input("2026/12/01"));
        assert!(validate_date_input(""));
        assert!(!validate_date_input("2026-12-01"));
        assert!(!validate_date_input("2026/2/1"));
        assert!(!validate_date_input("2026/02/31"));
        assert!(validate_time_input("09:30"));
        assert!(!validate_time_input("9:30"));
        assert!(!validate_time_input("24:00"));
    }

    #[test]
    fn combine_uses_the_selected_zone_and_inclusive_end_of_day() {
        assert_eq!(
            combine_date_and_time("2026/12/01", "09:30", "Asia/Tokyo", false).as_deref(),
            Some("2026-12-01T00:30:00.000Z")
        );
        assert_eq!(
            combine_date_and_time("2026/12/01", "", "UTC", true).as_deref(),
            Some("2026-12-01T23:59:59.999Z")
        );
        assert_eq!(
            combine_date_and_time("2026/12/01", "", "Europe/Lisbon", false).as_deref(),
            Some("2026-12-01T00:00:00.000Z")
        );
        assert_eq!(combine_date_and_time("nope", "", "UTC", false), None);
        assert_eq!(
            combine_date_and_time("2026/12/01", "9:30", "UTC", false).as_deref(),
            Some("2026-12-01T00:00:00.000Z"),
            "an invalid time falls back to the start of day"
        );
    }

    #[test]
    fn display_formats_match_dayjs() {
        let same_day = DateRangeValue::new(
            Some("2026-12-01T09:30:00.000Z".into()),
            Some("2026-12-01T11:00:00.000Z".into()),
        );
        assert_eq!(
            format_range_display(&same_day, "UTC", "From", "To"),
            "Dec 01, 2026 09:30 - 11:00"
        );

        let across_days = DateRangeValue::new(
            Some("2026-12-01T09:30:00.000Z".into()),
            Some("2026-12-03T11:00:00.000Z".into()),
        );
        assert_eq!(
            format_range_display(&across_days, "UTC", "From", "To"),
            "Dec 01, 2026 09:30 - Dec 03, 2026 11:00"
        );

        let start_only = DateRangeValue::new(Some("2026-12-01T09:30:00.000Z".into()), None);
        assert_eq!(
            format_range_display(&start_only, "UTC", "From", "To"),
            "From Dec 01, 2026 09:30"
        );
        let end_only = DateRangeValue::new(None, Some("2026-12-01T09:30:00.000Z".into()));
        assert_eq!(
            format_range_display(&end_only, "UTC", "From", "To"),
            "To Dec 01, 2026 09:30"
        );
    }

    #[test]
    fn inputs_split_in_the_selected_zone() {
        let value = DateRangeValue::new(Some("2026-12-01T00:30:00.000Z".into()), None);
        let inputs = range_inputs(&value, "Asia/Tokyo");
        assert_eq!(inputs.start, "2026/12/01");
        assert_eq!(inputs.start_time, "09:30");
        assert_eq!(inputs.end, "");
    }

    #[test]
    fn same_minute_ignores_seconds_and_absent_values_match() {
        assert!(same_minute(None, None));
        assert!(!same_minute(Some("2026-12-01T09:30:00.000Z"), None));
        assert!(same_minute(
            Some("2026-12-01T09:30:59.999Z"),
            Some("2026-12-01T09:30:00.000Z")
        ));
        assert!(!same_minute(
            Some("2026-12-01T09:31:00.000Z"),
            Some("2026-12-01T09:30:00.000Z")
        ));
    }

    #[test]
    fn validation_flags_format_and_ordering() {
        let invalid = RangeInputs {
            start: "12/01/2026".to_string(),
            end_time: "9:30".to_string(),
            ..RangeInputs::default()
        };
        let errors = validate_range_inputs(&invalid, "UTC");
        assert!(
            errors
                .iter()
                .any(|error| error.field == ValidationField::Start)
        );
        assert!(
            errors
                .iter()
                .any(|error| error.field == ValidationField::EndTime)
        );

        let reversed = RangeInputs {
            start: "2026/12/02".to_string(),
            start_time: "09:00".to_string(),
            end: "2026/12/01".to_string(),
            end_time: "09:00".to_string(),
        };
        let errors = validate_range_inputs(&reversed, "UTC");
        assert!(
            errors
                .iter()
                .any(|error| error.field == ValidationField::Range)
        );
    }

    #[test]
    fn commit_returns_none_for_invalid_inputs() {
        let inputs = RangeInputs {
            start: "2026/12/02".to_string(),
            end: "2026/12/01".to_string(),
            ..RangeInputs::default()
        };
        assert_eq!(commit_range_inputs(&inputs, "UTC"), None);

        let valid = RangeInputs {
            start: "2026/12/01".to_string(),
            start_time: "09:30".to_string(),
            end: "2026/12/02".to_string(),
            end_time: "10:00".to_string(),
        };
        assert_eq!(
            commit_range_inputs(&valid, "UTC"),
            Some(DateRangeValue::new(
                Some("2026-12-01T09:30:00.000Z".into()),
                Some("2026-12-02T10:00:00.000Z".into())
            ))
        );
    }

    #[test]
    fn calendar_grid_starts_on_sunday_and_ends_on_saturday() {
        let days = calendar_days(2026, 12);
        assert_eq!(days.first().unwrap().weekday(), chrono::Weekday::Sun);
        assert_eq!(days.last().unwrap().weekday(), chrono::Weekday::Sat);
        assert!(days.contains(&NaiveDate::from_ymd_opt(2026, 12, 1).unwrap()));
        assert_eq!(month_label(2026, 12), "Dec 2026");
        assert_eq!(shift_month(2026, 12, true), (2027, 1));
        assert_eq!(shift_month(2026, 1, false), (2025, 12));
    }

    #[test]
    fn calendar_clicks_build_an_ordered_range() {
        let empty = DateRangeValue::default();
        let first = NaiveDate::from_ymd_opt(2026, 12, 10).unwrap();
        let (value, next) = apply_calendar_click(&empty, DateSelection::None, first, "UTC");
        assert_eq!(next, DateSelection::End);
        assert_eq!(
            value,
            DateRangeValue::new(Some("2026-12-10T00:00:00.000Z".into()), None)
        );

        let second = NaiveDate::from_ymd_opt(2026, 12, 12).unwrap();
        let (value, next) = apply_calendar_click(&value, next, second, "UTC");
        assert_eq!(next, DateSelection::None);
        assert_eq!(
            value,
            DateRangeValue::new(
                Some("2026-12-10T00:00:00.000Z".into()),
                Some("2026-12-12T23:59:59.999Z".into())
            )
        );

        let earlier = NaiveDate::from_ymd_opt(2026, 12, 11).unwrap();
        let (value, _) = apply_calendar_click(&value, DateSelection::End, earlier, "UTC");
        assert_eq!(
            value,
            DateRangeValue::new(
                Some("2026-12-10T00:00:00.000Z".into()),
                Some("2026-12-11T23:59:59.999Z".into())
            )
        );
    }
}
