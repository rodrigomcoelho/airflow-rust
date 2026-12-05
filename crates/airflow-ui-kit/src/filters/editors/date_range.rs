//! Date-range pill editor with the upstream two-row inputs and calendar.
//!
//! Source: `airflow-core/src/airflow/ui/src/components/FilterBar/filters/DateRangeFilter.tsx`,
//! `DateRangeInputs.tsx`, `DateInput.tsx`, `DateRangeCalendar.tsx` and
//! `useDateRangeFilter.ts`. The editor keeps typed input local until it parses;
//! valid edits are committed so the pill's display tracks them, and Enter
//! collapses it. A calendar click commits immediately and moves the selection
//! target exactly like upstream: first click start, second click end.

use chrono::{Datelike, NaiveDate, Utc};
use dioxus::prelude::*;

use crate::filters::date_range::{
    DATE_INPUT_FORMAT, DateSelection, RangeInputs, TIME_INPUT_FORMAT, WEEKDAY_HEADERS,
    apply_calendar_click, calendar_days, commit_range_inputs, month_label, range_inputs,
    shift_month,
};
use crate::filters::icons;
use crate::filters::labels::FilterBarLabels;
use crate::filters::pill::FilterPill;
use crate::filters::types::{DateRangeValue, FilterConfig, FilterValue};

#[component]
pub fn DateRangeEditor(
    config: FilterConfig,
    #[props(default)] value: FilterValue,
    #[props(default = "UTC".to_string())] timezone: String,
    on_change: EventHandler<Option<DateRangeValue>>,
    on_remove: EventHandler<()>,
    #[props(default)] labels: FilterBarLabels,
    #[props(default = "Remove Filter".to_string())] remove_label: String,
) -> Element {
    let range = value.as_date_range().cloned().unwrap_or_default();
    let has_value = range.is_set();
    let mut editing = use_signal(|| !has_value);
    let initial_inputs = range_inputs(&range, &timezone);
    let mut inputs = use_signal(|| initial_inputs.clone());
    let (year, month) = month_of(&initial_inputs);
    let mut displayed_month = use_signal(|| (year, month));
    let mut selection = use_signal(DateSelection::default);
    let label = config.label.clone();
    let display = crate::filters::date_range::format_range_display(
        &range,
        &timezone,
        &labels.from,
        &labels.to,
    );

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

    let errors = crate::filters::date_range::validate_range_inputs(&inputs(), &timezone);
    let error_for = |field: crate::filters::date_range::ValidationField| {
        errors.iter().find(|error| error.field == field)
    };
    let (calendar_year, calendar_month) = displayed_month();
    let days = calendar_days(calendar_year, calendar_month);
    let today = Utc::now().date_naive();
    let inputs_now = inputs();
    let start_date_error = error_for(crate::filters::date_range::ValidationField::Start);
    let end_date_error = error_for(crate::filters::date_range::ValidationField::End);
    let start_time_error = error_for(crate::filters::date_range::ValidationField::StartTime);
    let end_time_error = error_for(crate::filters::date_range::ValidationField::EndTime);
    let range_error = error_for(crate::filters::date_range::ValidationField::Range);
    let start_date_message = start_date_error.map(|error| error.message.clone());
    let end_date_message = end_date_error.map(|error| error.message.clone());
    let start_time_message = start_time_error.map(|error| error.message.clone());
    let end_time_message = end_time_error.map(|error| error.message.clone());
    let range_message = range_error.map(|error| error.message.clone());

    let close_on_key = {
        let timezone = timezone.clone();
        move |event: KeyboardEvent| {
            if event.key() == Key::Enter {
                let committed = commit(&inputs(), &timezone, on_change);
                if committed {
                    editing.set(false);
                }
            } else if event.key() == Key::Escape {
                if inputs().start.is_empty() && inputs().end.is_empty() {
                    on_remove.call(());
                } else {
                    editing.set(false);
                }
            }
        }
    };

    rsx! {
        div {
            class: "airflow-filter-popover-anchor",
            onkeydown: close_on_key,
            onfocusout: {
                let timezone = timezone.clone();
                move |_| {
                    let _ = commit(&inputs(), &timezone, on_change);
                }
            },
            div { class: "airflow-filter-popover",
                div { class: "airflow-filter-calendar-header",
                    strong { "{label}:" }
                    button {
                        r#type: "button",
                        class: "airflow-filter-calendar-nav",
                        "aria-label": "Close date range",
                        onclick: {
                            let timezone = timezone.clone();
                            move |_| {
                                let _ = commit(&inputs(), &timezone, on_change);
                                if inputs().start.is_empty() && inputs().end.is_empty() {
                                    on_remove.call(());
                                } else {
                                    editing.set(false);
                                }
                            }
                        },
                        {icons::close(Some(14))}
                    }
                }
                div { class: "airflow-filter-timezone",
                    {icons::icon(crate::filters::types::FilterIcon::Clock, Some(12))}
                    span { "{timezone}" }
                }
                div { class: "airflow-filter-date-fields",
                    div { class: "airflow-filter-date-field",
                        label { "{labels.from}" }
                        input {
                            r#type: "text",
                            placeholder: DATE_INPUT_FORMAT,
                            value: inputs_now.start.clone(),
                            "aria-invalid": if start_date_message.is_some() { "true" } else { "false" },
                            autofocus: true,
                            oninput: move |event| {
                                let mut next = inputs();
                                next.start = event.value();
                                inputs.set(next);
                            },
                        }
                        if let Some(message) = start_date_message.clone() {
                            div { class: "airflow-filter-error", "{message}" }
                        }
                    }
                    div { class: "airflow-filter-date-field",
                        label { "{labels.to}" }
                        input {
                            r#type: "text",
                            placeholder: DATE_INPUT_FORMAT,
                            value: inputs_now.end.clone(),
                            "aria-invalid": if end_date_message.is_some() { "true" } else { "false" },
                            oninput: move |event| {
                                let mut next = inputs();
                                next.end = event.value();
                                inputs.set(next);
                            },
                        }
                        if let Some(message) = end_date_message.clone() {
                            div { class: "airflow-filter-error", "{message}" }
                        }
                    }
                }
                div { class: "airflow-filter-date-fields",
                    div { class: "airflow-filter-date-field",
                        label { "{labels.start_time}" }
                        input {
                            r#type: "text",
                            placeholder: TIME_INPUT_FORMAT,
                            value: inputs_now.start_time.clone(),
                            "aria-invalid": if start_time_message.is_some() { "true" } else { "false" },
                            oninput: move |event| {
                                let mut next = inputs();
                                next.start_time = event.value();
                                inputs.set(next);
                            },
                        }
                        if let Some(message) = start_time_message.clone() {
                            div { class: "airflow-filter-error", "{message}" }
                        }
                    }
                    div { class: "airflow-filter-date-field",
                        label { "{labels.end_time}" }
                        input {
                            r#type: "text",
                            placeholder: TIME_INPUT_FORMAT,
                            value: inputs_now.end_time.clone(),
                            "aria-invalid": if end_time_message.is_some() { "true" } else { "false" },
                            oninput: move |event| {
                                let mut next = inputs();
                                next.end_time = event.value();
                                inputs.set(next);
                            },
                        }
                        if let Some(message) = end_time_message.clone() {
                            div { class: "airflow-filter-error", "{message}" }
                        }
                    }
                }
                if let Some(message) = range_message {
                    div { class: "airflow-filter-error", "{message}" }
                }
                div { class: "airflow-filter-calendar",
                    div { class: "airflow-filter-calendar-header",
                        button {
                            r#type: "button",
                            class: "airflow-filter-calendar-nav",
                            "aria-label": "Previous month",
                            onclick: move |_| {
                                let (year, month) = displayed_month();
                                displayed_month.set(shift_month(year, month, false));
                            },
                            {icons::chevron_left(Some(16))}
                        }
                        strong { "{month_label(calendar_year, calendar_month)}" }
                        button {
                            r#type: "button",
                            class: "airflow-filter-calendar-nav",
                            "aria-label": "Next month",
                            onclick: move |_| {
                                let (year, month) = displayed_month();
                                displayed_month.set(shift_month(year, month, true));
                            },
                            {icons::chevron_right(Some(16))}
                        }
                    }
                    div { class: "airflow-filter-calendar-grid",
                        for weekday in WEEKDAY_HEADERS {
                            span { class: "airflow-filter-calendar-weekday", "{weekday}" }
                        }
                        for day in days {
                            {
                                let is_current_month = day.month() == calendar_month;
                                let start_day = day_in_zone(range.start_date.as_deref(), &timezone);
                                let end_day = day_in_zone(range.end_date.as_deref(), &timezone);
                                let is_start = start_day == Some(day);
                                let is_end = end_day == Some(day);
                                let in_range = start_day
                                    .zip(end_day)
                                    .is_some_and(|(start, end)| day > start && day < end);
                                let is_today = day == today;
                                let day_for_click = day;
                                let timezone_for_click = timezone.clone();
                                let range_for_click = range.clone();
                                rsx! {
                                    button {
                                        r#type: "button",
                                        class: "airflow-filter-calendar-day",
                                        "data-outside": (!is_current_month).to_string(),
                                        "data-start": is_start.to_string(),
                                        "data-end": is_end.to_string(),
                                        "data-in-range": in_range.to_string(),
                                        "data-today": is_today.to_string(),
                                        onclick: move |_| {
                                            let (next, next_selection) = apply_calendar_click(
                                                &range_for_click,
                                                selection(),
                                                day_for_click,
                                                &timezone_for_click,
                                            );
                                            on_change.call(Some(next.clone()));
                                            inputs.set(range_inputs(&next, &timezone_for_click));
                                            selection.set(next_selection);
                                            displayed_month.set((day_for_click.year(), day_for_click.month()));
                                        },
                                        "{day.day()}"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn commit(
    inputs: &RangeInputs,
    timezone: &str,
    on_change: EventHandler<Option<DateRangeValue>>,
) -> bool {
    let Some(next) = commit_range_inputs(inputs, timezone) else {
        return false;
    };
    if next.start_date.is_none() && next.end_date.is_none() {
        on_change.call(None);
    } else {
        on_change.call(Some(next));
    }
    true
}

fn month_of(inputs: &RangeInputs) -> (i32, u32) {
    let parsed = [
        NaiveDate::parse_from_str(&inputs.start, DATE_INPUT_FORMAT).ok(),
        NaiveDate::parse_from_str(&inputs.end, DATE_INPUT_FORMAT).ok(),
    ]
    .into_iter()
    .flatten()
    .next();
    match parsed {
        Some(date) => (date.year(), date.month()),
        None => {
            let today = Utc::now().date_naive();
            (today.year(), today.month())
        }
    }
}

fn day_in_zone(iso: Option<&str>, timezone: &str) -> Option<NaiveDate> {
    let iso = iso?;
    let parsed = chrono::DateTime::parse_from_rfc3339(iso).ok()?;
    let timezone = timezone.parse::<chrono_tz::Tz>().unwrap_or(chrono_tz::UTC);
    Some(parsed.with_timezone(&timezone).date_naive())
}
