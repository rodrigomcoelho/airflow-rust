//! Tiny green/red area sparkline for the dashboard's historical-metrics cards.
//!
//! Port of `components/TrendCountChart.tsx` (Chart.js line) to SVG: ten time
//! buckets, no axes or tooltip, red when any bucket has an event.

use dioxus::prelude::*;

use super::scale::timestamp_ms;

/// Sparkline width (`w="200px"`).
pub const TREND_CHART_WIDTH_PX: f64 = 200.0;
/// Sparkline height (`h="25px"`).
pub const TREND_CHART_HEIGHT_PX: f64 = 25.0;
const BUCKET_COUNT: usize = 10;
const PADDING_PX: f64 = 2.0;

/// One event with an optional timestamp (`ChartEvent`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChartEvent {
    /// Event timestamp; `None` is ignored.
    pub timestamp: Option<String>,
}

/// Buckets the events into ten equal intervals of the range (`aggregateEventsIntoIntervals`).
///
/// Mirrors the upstream arithmetic, including a range shorter than ten
/// minutes: the interval size is zero, so later events land in the last
/// bucket and the event exactly at the start is dropped.
pub fn aggregate_events_into_intervals(
    events: &[ChartEvent],
    start_date: &str,
    end_date: &str,
) -> [f64; BUCKET_COUNT] {
    let Some(start) = timestamp_ms(start_date) else {
        return [0.0; BUCKET_COUNT];
    };
    let Some(end) = timestamp_ms(end_date) else {
        return [0.0; BUCKET_COUNT];
    };
    let total_minutes = ((end - start) as f64 / 60_000.0).floor();
    let interval_size = (total_minutes / BUCKET_COUNT as f64).floor();
    let mut intervals = [0.0; BUCKET_COUNT];
    for event in events {
        let Some(timestamp) = event.timestamp.as_deref().and_then(timestamp_ms) else {
            continue;
        };
        let minutes_since_start = (timestamp - start) as f64 / 60_000.0;
        let index = (minutes_since_start / interval_size).floor().min(9.0);
        if index.is_finite() && index >= 0.0 && index < BUCKET_COUNT as f64 {
            intervals[index as usize] += 1.0;
        }
    }
    intervals
}

/// Props for [`TrendCountChart`].
#[derive(Props, Clone, PartialEq)]
pub struct TrendCountChartProps {
    /// Events shown in the range.
    pub events: Vec<ChartEvent>,
    /// Range start (bucket origin).
    pub start_date: String,
    /// Range end.
    pub end_date: String,
}

/// Ten-bucket event sparkline, green when quiet and red when any bucket has an event.
///
/// Port of `components/TrendCountChart.tsx`.
#[component]
pub fn TrendCountChart(props: TrendCountChartProps) -> Element {
    let values = aggregate_events_into_intervals(&props.events, &props.start_date, &props.end_date);
    let alert = values.iter().any(|value| *value > 0.0);
    let max = values.iter().copied().fold(0.0, f64::max).max(1.0);
    let step = TREND_CHART_WIDTH_PX / (BUCKET_COUNT - 1) as f64;
    let usable_height = TREND_CHART_HEIGHT_PX - PADDING_PX * 2.0;
    let points = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            (
                index as f64 * step,
                PADDING_PX + (1.0 - value / max) * usable_height,
            )
        })
        .collect::<Vec<_>>();

    let line = smooth_path(&points);
    let area = format!(
        "{line} L {} {} L 0 {} Z",
        TREND_CHART_WIDTH_PX, TREND_CHART_HEIGHT_PX, TREND_CHART_HEIGHT_PX
    );
    let class = if alert {
        "airflow-trend-chart airflow-trend-chart--alert"
    } else {
        "airflow-trend-chart airflow-trend-chart--ok"
    };

    rsx! {
        div {
            class,
            "data-testid": "trend-count-chart",
            style: "width:{TREND_CHART_WIDTH_PX}px;height:{TREND_CHART_HEIGHT_PX}px",
            svg {
                class: "airflow-trend-chart__svg",
                width: "100%",
                height: "100%",
                view_box: "0 0 {TREND_CHART_WIDTH_PX} {TREND_CHART_HEIGHT_PX}",
                "aria-hidden": "true",
                path { class: "airflow-trend-chart__area", d: "{area}" }
                path { class: "airflow-trend-chart__line", d: "{line}" }
            }
        }
    }
}

/// Catmull-Rom to cubic Bezier, matching Chart.js `tension: 0.4`.
fn smooth_path(points: &[(f64, f64)]) -> String {
    let Some(&(first_x, first_y)) = points.first() else {
        return String::new();
    };
    let tension = 0.4;
    let mut path = format!("M {first_x} {first_y}");
    for index in 0..points.len().saturating_sub(1) {
        let p0 = points[index.saturating_sub(1)];
        let p1 = points[index];
        let p2 = points[index + 1];
        let p3 = points.get(index + 2).copied().unwrap_or(p2);
        let control_1 = (
            p1.0 + (p2.0 - p0.0) * tension / 3.0,
            p1.1 + (p2.1 - p0.1) * tension / 3.0,
        );
        let control_2 = (
            p2.0 - (p3.0 - p1.0) * tension / 3.0,
            p2.1 - (p3.1 - p1.1) * tension / 3.0,
        );
        path.push_str(&format!(
            " C {} {} {} {} {} {}",
            control_1.0, control_1.1, control_2.0, control_2.1, p2.0, p2.1
        ));
    }
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_events_into_ten_intervals() {
        let events = vec![
            ChartEvent {
                timestamp: Some("2024-03-14T00:00:00Z".to_string()),
            },
            ChartEvent {
                timestamp: Some("2024-03-14T05:00:00Z".to_string()),
            },
            ChartEvent {
                timestamp: Some("2024-03-14T09:00:00Z".to_string()),
            },
            ChartEvent { timestamp: None },
        ];
        let intervals = aggregate_events_into_intervals(
            &events,
            "2024-03-14T00:00:00Z",
            "2024-03-14T10:00:00Z",
        );
        assert_eq!(intervals.iter().sum::<f64>(), 3.0);
        assert_eq!(intervals[0], 1.0);
        assert_eq!(intervals[5], 1.0);
        assert_eq!(intervals[9], 1.0);
    }

    #[test]
    fn events_before_the_range_are_ignored_and_later_ones_clamp_to_the_last_bucket() {
        // Upstream `Math.min(..., 9)` puts anything after the range in the last
        // bucket, while a negative index falls off the array and is skipped.
        let events = vec![
            ChartEvent {
                timestamp: Some("2024-03-13T00:00:00Z".to_string()),
            },
            ChartEvent {
                timestamp: Some("2024-03-15T00:00:00Z".to_string()),
            },
        ];
        let intervals = aggregate_events_into_intervals(
            &events,
            "2024-03-14T00:00:00Z",
            "2024-03-14T10:00:00Z",
        );
        assert_eq!(intervals[0], 0.0);
        assert_eq!(intervals[9], 1.0);
    }

    #[test]
    fn smooth_path_walks_every_point() {
        let path = smooth_path(&[(0.0, 0.0), (10.0, 5.0), (20.0, 0.0)]);
        assert!(path.starts_with("M 0 0 C "));
        assert_eq!(path.matches(" C ").count(), 2);
    }
}
