//! Shared scales, labels and statistics for the SVG charts.
//!
//! Ticks use upstream `getDurationTickStep` (`utils/datetimeUtils.ts`) so a
//! duration axis counts in minutes/hours rather than Chart.js' decimal steps.

use airflow_ui_kit::datetime::{format_datetime, parse_datetime, render_duration};

/// Duration tick step, re-exported from the Gantt data pipeline.
pub use crate::gantt::types::duration_tick_step;

/// Linear axis bounds and ticks for a duration in seconds.
///
/// The upper bound is the first snapped step at or above the data, mirroring
/// Chart.js `beginAtZero` + `stepSize`.
pub fn duration_axis(max_seconds: f64, max_ticks: usize) -> (f64, Vec<f64>) {
    let max_seconds = if max_seconds.is_finite() {
        max_seconds.max(0.0)
    } else {
        0.0
    };
    let step = duration_tick_step(max_seconds, max_ticks);
    let count = if max_seconds <= 0.0 {
        1
    } else {
        ((max_seconds / step).ceil() as usize).max(1)
    };
    let ticks = (0..=count)
        .map(|index| index as f64 * step)
        .collect::<Vec<_>>();
    (step * count as f64, ticks)
}

/// Compact duration for tick and tooltip text (`renderDuration`).
pub fn format_duration(seconds: f64, language: &str) -> String {
    render_duration(Some(seconds.max(0.0)), language)
        .unwrap_or_else(|| render_duration(Some(0.0), language).unwrap_or_default())
}

/// Formats a timestamp in the selected timezone, or an empty string when it
/// cannot be parsed.
pub fn format_chart_time(value: &str, timezone: &str, format: &str) -> String {
    format_datetime(value, timezone, format)
        .map(|(text, _)| text)
        .unwrap_or_default()
}

/// Milliseconds between two API timestamps, or `None` when either is invalid.
pub fn elapsed_ms(start: &str, end: &str) -> Option<i64> {
    Some(timestamp_ms(end)? - timestamp_ms(start)?)
}

/// Parses an API timestamp to Unix milliseconds.
pub fn timestamp_ms(value: &str) -> Option<i64> {
    parse_datetime(value).map(|datetime| datetime.timestamp_millis())
}

/// X-label format for a run-window chart (`getTickLabelFormat`).
///
/// `< 1 day` shows wall-clock time; a longer window shows the date and hour.
pub fn date_tick_format(values: &[String]) -> &'static str {
    if values.len() < 2 {
        return "%H:%M:%S";
    }
    let first = values
        .first()
        .and_then(|value| parse_datetime(value))
        .map(|datetime| datetime.timestamp_millis());
    let last = values
        .last()
        .and_then(|value| parse_datetime(value))
        .map(|datetime| datetime.timestamp_millis());
    match (first, last) {
        (Some(first), Some(last)) if (last - first).abs() < 86_400_000 => "%H:%M:%S",
        (Some(_), Some(_)) => "%b %d %H:%M",
        _ => "%b %d",
    }
}

/// Category indexes to label for a Chart.js `maxTicksLimit` axis.
///
/// Returns evenly spaced indexes, always including the last category.
pub fn tick_indices(count: usize, max_ticks: usize) -> Vec<usize> {
    if count == 0 {
        return Vec::new();
    }
    let max_ticks = max_ticks.max(1).min(count);
    if max_ticks == 1 {
        return vec![count - 1];
    }
    let step = (count - 1) as f64 / (max_ticks - 1) as f64;
    let mut indexes = (0..max_ticks)
        .map(|index| (index as f64 * step).round() as usize)
        .collect::<Vec<_>>();
    indexes.dedup();
    indexes
}

/// Port of `median` (`utils/median.ts`).
pub fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|left, right| left.total_cmp(right));
    let middle = sorted.len() / 2;
    if sorted.len().is_multiple_of(2) {
        (sorted[middle - 1] + sorted[middle]) / 2.0
    } else {
        sorted[middle]
    }
}

/// Milliseconds since the Unix epoch, for charts that talk to a running task.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_axis_snaps_to_counted_units() {
        let (max, ticks) = duration_axis(60.0, 8);
        assert_eq!(max, 60.0);
        assert_eq!(ticks, [0.0, 10.0, 20.0, 30.0, 40.0, 50.0, 60.0]);

        let (max, ticks) = duration_axis(0.0, 8);
        assert_eq!(max, 1.0);
        assert_eq!(ticks, [0.0, 1.0]);
    }

    #[test]
    fn date_format_switches_after_a_day() {
        assert_eq!(
            date_tick_format(&["2024-03-14T10:00:00Z".to_string()]),
            "%H:%M:%S"
        );
        assert_eq!(
            date_tick_format(&[
                "2024-03-14T10:00:00Z".to_string(),
                "2024-03-14T20:00:00Z".to_string()
            ]),
            "%H:%M:%S"
        );
        assert_eq!(
            date_tick_format(&[
                "2024-03-14T10:00:00Z".to_string(),
                "2024-03-16T10:00:00Z".to_string()
            ]),
            "%b %d %H:%M"
        );
        assert_eq!(
            date_tick_format(&["not-a-date".to_string(), "also-not".to_string()]),
            "%b %d"
        );
    }

    #[test]
    fn tick_indexes_include_both_ends() {
        assert_eq!(tick_indices(0, 3), Vec::<usize>::new());
        assert_eq!(tick_indices(2, 3), [0, 1]);
        assert_eq!(tick_indices(10, 3), [0, 5, 9]);
    }

    #[test]
    fn median_handles_even_and_odd_lengths() {
        assert_eq!(median(&[]), 0.0);
        assert_eq!(median(&[3.0, 1.0, 2.0]), 2.0);
        assert_eq!(median(&[4.0, 1.0, 3.0, 2.0]), 2.5);
    }
}
