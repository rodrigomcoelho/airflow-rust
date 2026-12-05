//! Single date-time pill editor.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/DateFilter.tsx`
//! and `DateTimeInput.tsx`. Upstream uses a popover with a calendar; the 3.4.0
//! filter catalog has no `date` filter in use, so this port keeps the same
//! strict `YYYY/MM/DD` + `HH:mm` inputs and timezone conversion without the
//! calendar popover. The collapsed pill still formats with dayjs's
//! `MMM DD, YYYY, hh:mm A` shape.

use chrono::{DateTime, Timelike};
use dioxus::prelude::*;

use crate::filters::date_range::{
    DATE_INPUT_FORMAT, TIME_INPUT_FORMAT, combine_date_and_time, validate_date_input,
    validate_time_input,
};
use crate::filters::pill::FilterPill;
use crate::filters::types::{FilterConfig, FilterValue};

#[component]
pub fn DateEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    #[props(default = "UTC".to_string())] timezone: String,
    on_change: EventHandler<Option<String>>,
    on_remove: EventHandler<()>,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let iso = value.as_text().unwrap_or_default().to_string();
    let has_value = !iso.is_empty();
    let mut editing = use_signal(|| !has_value);
    let label = config.label.clone();
    let (date, time) = split(&iso, &timezone);
    let mut date_input = use_signal(|| date);
    let mut time_input = use_signal(|| time);
    let display = display_datetime(&iso, &timezone);

    if !editing() {
        return rsx! {
            FilterPill {
                config,
                display_value: display,
                has_value,
                on_activate: move |_| editing.set(true),
                on_remove: move |_| on_remove.call(()),
                remove_label,
            }
        };
    }

    let close_on_key = {
        let timezone = timezone.clone();
        move |event: KeyboardEvent| {
            if event.key() == Key::Enter {
                commit_with(date_input(), time_input(), &timezone, on_change);
                editing.set(false);
            } else if event.key() == Key::Escape {
                if date_input().is_empty() {
                    on_remove.call(());
                } else {
                    editing.set(false);
                }
            }
        }
    };

    rsx! {
        div {
            class: "airflow-filter-editor airflow-filter-editor--date",
            onkeydown: close_on_key,
            span { class: "airflow-filter-editor-label", "{label}" }
            input {
                r#type: "text",
                "aria-label": "Date",
                placeholder: DATE_INPUT_FORMAT,
                value: date_input(),
                autofocus: true,
                oninput: {
                    let timezone = timezone.clone();
                    move |event| {
                        date_input.set(event.value());
                        commit_with(date_input(), time_input(), &timezone, on_change);
                    }
                },
            }
            input {
                r#type: "text",
                class: "airflow-filter-time-input",
                "aria-label": "Time",
                placeholder: TIME_INPUT_FORMAT,
                value: time_input(),
                oninput: {
                    let timezone = timezone.clone();
                    move |event| {
                        time_input.set(event.value());
                        commit_with(date_input(), time_input(), &timezone, on_change);
                    }
                },
            }
        }
    }
}

fn commit_with(
    date: String,
    time: String,
    timezone: &str,
    on_change: EventHandler<Option<String>>,
) {
    if date.is_empty() {
        on_change.call(None);
        return;
    }
    if !validate_date_input(&date) || (!time.is_empty() && !validate_time_input(&time)) {
        return;
    }
    if let Some(next) = combine_date_and_time(&date, &time, timezone, false) {
        on_change.call(Some(next));
    }
}

fn split(iso: &str, timezone: &str) -> (String, String) {
    let Ok(parsed) = DateTime::parse_from_rfc3339(iso) else {
        return (String::new(), String::new());
    };
    let timezone = timezone.parse::<chrono_tz::Tz>().unwrap_or(chrono_tz::UTC);
    let local = parsed.with_timezone(&timezone);
    (
        local.format(DATE_INPUT_FORMAT).to_string(),
        format!("{:02}:{:02}", local.hour(), local.minute()),
    )
}

fn display_datetime(iso: &str, timezone: &str) -> String {
    let Ok(parsed) = DateTime::parse_from_rfc3339(iso) else {
        return String::new();
    };
    let timezone = timezone.parse::<chrono_tz::Tz>().unwrap_or(chrono_tz::UTC);
    parsed
        .with_timezone(&timezone)
        .format("%b %d, %Y, %I:%M %p")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_matches_the_dayjs_pill_format() {
        assert_eq!(
            display_datetime("2026-12-01T09:30:00.000Z", "UTC"),
            "Dec 01, 2026, 09:30 AM"
        );
        assert_eq!(
            display_datetime("2026-12-01T21:05:00.000Z", "Asia/Tokyo"),
            "Dec 02, 2026, 06:05 AM"
        );
        assert_eq!(display_datetime("not a date", "UTC"), "");
    }
}
