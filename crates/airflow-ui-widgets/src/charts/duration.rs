//! Stacked duration bars: queued + run time per run, with the median total.
//!
//! Port of `components/DurationChart.tsx` (Chart.js) to SVG: a category axis of
//! pre-formatted run timestamps, a duration y-axis, a dashed median line, a
//! bottom legend and clickable bars.

use airflow_ui_i18n::TranslateArgs;
use dioxus::prelude::*;

use airflow_ui_kit::state::{Palette, TaskState};

use super::scale::{
    date_tick_format, duration_axis, elapsed_ms, format_chart_time, format_duration, median,
    now_ms, tick_indices, timestamp_ms,
};

/// Chart height including the legend (`CHART_HEIGHT = "280px"`).
pub const DURATION_CHART_HEIGHT_PX: f64 = 280.0;

const LEGEND_HEIGHT_PX: f64 = 24.0;
const PLOT_LEFT_PX: f64 = 56.0;
const PLOT_RIGHT_PX: f64 = 16.0;
const PLOT_TOP_PX: f64 = 8.0;
const PLOT_BOTTOM_PX: f64 = 34.0;
const DEFAULT_WIDTH_PX: f64 = 800.0;

/// Which entity the bars represent (`kind` prop upstream).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DurationKind {
    /// DAG runs.
    #[default]
    DagRun,
    /// Task instances.
    TaskInstance,
}

/// One bar's inputs.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DurationEntry {
    /// `run_after`, used for the x label.
    pub run_after: String,
    /// Run/task state; drives the run-duration color.
    pub state: Option<TaskState>,
    /// Queue timestamp (`queued_at` for runs, `queued_when` for task instances).
    pub queued_at: Option<String>,
    /// Execution start.
    pub start_date: Option<String>,
    /// Execution end; absent while running.
    pub end_date: Option<String>,
    /// Task-instance route, when the bar should link.
    pub href: Option<String>,
}

impl DurationEntry {
    /// Queued seconds: only a queue that actually precedes the start counts.
    fn queued_seconds(&self) -> f64 {
        let (Some(queued), Some(start)) = (&self.queued_at, &self.start_date) else {
            return 0.0;
        };
        elapsed_ms(queued, start)
            .filter(|milliseconds| *milliseconds > 0)
            .map_or(0.0, |milliseconds| milliseconds as f64 / 1000.0)
    }

    /// Run seconds; a missing start is zero and a missing end means "still running".
    fn run_seconds(&self, now: i64) -> f64 {
        let Some(start) = self.start_date.as_deref().and_then(timestamp_ms) else {
            return 0.0;
        };
        let end = match self.end_date.as_deref() {
            None => now,
            Some(value) => match timestamp_ms(value) {
                Some(end) => end,
                None => return 0.0,
            },
        };
        (end - start).max(0) as f64 / 1000.0
    }
}

/// Props for [`DurationChart`].
#[derive(Props, Clone, PartialEq)]
pub struct DurationChartProps {
    /// Bars, in display order.
    pub entries: Vec<DurationEntry>,
    /// Run vs task-instance title/legend semantics.
    #[props(default)]
    pub kind: DurationKind,
    /// Timezone for the x labels.
    #[props(default = "UTC".to_string())]
    pub timezone: String,
    /// Active UI language, e.g. `en` or `de`.
    #[props(default = "en".to_string())]
    pub language: String,
    /// Chart width override; the component measures itself when absent.
    #[props(default)]
    pub width_px: Option<f64>,
    /// Clock for running entries; defaults to now.
    #[props(default)]
    pub now_ms: Option<i64>,
    /// Called with the entry when a bar is clicked; prevents the full-page link.
    #[props(default)]
    pub on_bar_click: Option<EventHandler<DurationEntry>>,
}

/// Stacked queued + run duration bars with the median total line.
///
/// Port of `components/DurationChart.tsx`; `kind` selects the DAG-run or
/// task-instance title and URL semantics.
#[component]
pub fn DurationChart(props: DurationChartProps) -> Element {
    let locale = crate::i18n::use_widget_locale(&props.language);
    let language = locale.language().to_string();
    let mut measured_width = use_signal(|| props.width_px);

    let now = props.now_ms.unwrap_or_else(now_ms);
    let entries = props.entries.clone();
    let width = measured_width.read().unwrap_or(DEFAULT_WIDTH_PX).max(320.0);
    let svg_height = DURATION_CHART_HEIGHT_PX - LEGEND_HEIGHT_PX;
    let plot_width = (width - PLOT_LEFT_PX - PLOT_RIGHT_PX).max(1.0);
    let plot_height = (svg_height - PLOT_TOP_PX - PLOT_BOTTOM_PX).max(1.0);
    let plot_bottom = PLOT_TOP_PX + plot_height;

    let queued = entries
        .iter()
        .map(DurationEntry::queued_seconds)
        .collect::<Vec<_>>();
    let run = entries
        .iter()
        .map(|entry| entry.run_seconds(now))
        .collect::<Vec<_>>();
    let totals = run
        .iter()
        .zip(&queued)
        .map(|(run, queued)| run + queued)
        .collect::<Vec<_>>();
    let median_total = median(&totals);
    let max_total = totals.iter().copied().fold(0.0, f64::max);
    let (axis_max, y_ticks) = duration_axis(max_total, 8);

    let run_after = entries
        .iter()
        .map(|entry| entry.run_after.clone())
        .collect::<Vec<_>>();
    let x_format = date_tick_format(&run_after);
    let x_labels = run_after
        .iter()
        .map(|value| format_chart_time(value, &props.timezone, x_format))
        .collect::<Vec<_>>();
    let label_indexes = tick_indices(entries.len(), 3);

    let title_key = match props.kind {
        DurationKind::DagRun => "durationChart.lastDagRun",
        DurationKind::TaskInstance => "durationChart.lastTaskInstance",
    };
    let title = locale.t_args(
        "components",
        title_key,
        &TranslateArgs::new().count(entries.len() as f64),
    );
    let queued_label = locale.t("components", "durationChart.queuedDuration");
    let run_label = locale.t("components", "durationChart.runDuration");
    let run_after_label = locale.t("common", "dagRun.runAfter");
    let duration_label = locale.t("common", "duration");
    let legend_run_color = entries.first().and_then(|entry| entry.state).map_or_else(
        || "var(--chakra-colors-none-solid)".to_string(),
        |state| palette_color(state.palette()),
    );
    let legend_queued_color = "var(--chakra-colors-queued-solid)".to_string();

    let band_width = plot_width / entries.len().max(1) as f64;
    let bar_width = band_width * 0.7;
    let median_y = plot_bottom - (median_total / axis_max) * plot_height;
    let median_duration = format_duration(median_total, &language);
    let median_label = locale.t_args(
        "components",
        "durationChart.medianTotalDuration",
        &TranslateArgs::new().var("duration", &median_duration),
    );
    let on_bar_click = props.on_bar_click;

    rsx! {
        div { class: "airflow-chart airflow-duration-chart",
            h3 { class: "airflow-chart__title", "{title}" }
            svg {
                class: "airflow-chart__svg",
                width: "100%",
                height: "{svg_height}",
                view_box: "0 0 {width} {svg_height}",
                onmounted: move |event: Event<MountedData>| {
                    let mounted = event.data.clone();
                    spawn(async move {
                        if let Ok(rect) = mounted.get_client_rect().await {
                            measured_width.set(Some(rect.width()));
                        }
                    });
                },
                onresize: move |event: Event<ResizeData>| {
                    if let Ok(size) = event.data().get_border_box_size() {
                        measured_width.set(Some(size.width));
                    }
                },
                for tick in y_ticks.iter() {
                    {
                        let y = plot_bottom - (tick / axis_max) * plot_height;
                        rsx! {
                            line {
                                class: "airflow-chart__grid-line",
                                x1: PLOT_LEFT_PX,
                                x2: PLOT_LEFT_PX + plot_width,
                                y1: y,
                                y2: y,
                            }
                            text {
                                class: "airflow-chart__axis-label",
                                x: PLOT_LEFT_PX - 6.0,
                                y: y + 3.0,
                                text_anchor: "end",
                                "{format_duration(*tick, &language)}"
                            }
                        }
                    }
                }
                for (index, entry) in entries.iter().enumerate() {
                    {
                        let queued_height = (queued[index] / axis_max) * plot_height;
                        let run_height = (run[index] / axis_max) * plot_height;
                        let x = PLOT_LEFT_PX + index as f64 * band_width + (band_width - bar_width) / 2.0;
                        let run_y = plot_bottom - queued_height - run_height;
                        let queued_y = plot_bottom - queued_height;
                        let fill = entry
                            .state
                            .map_or_else(
                                || "var(--chakra-colors-none-solid)".to_string(),
                                |state| palette_color(state.palette()),
                            );
                        let title = format!(
                            "{}\n{}: {}\n{}: {}",
                            x_labels.get(index).cloned().unwrap_or_default(),
                            queued_label,
                            format_duration(queued[index], &language),
                            run_label,
                            format_duration(run[index], &language)
                        );
                        let entry_value = entry.clone();
                        let bar = rsx! {
                            g {
                                class: "airflow-chart__bar",
                                title { "{title}" }
                                rect {
                                    x,
                                    y: queued_y,
                                    width: bar_width,
                                    height: queued_height.max(0.0),
                                    fill: "var(--chakra-colors-queued-solid)",
                                }
                                rect {
                                    x,
                                    y: run_y,
                                    width: bar_width,
                                    height: run_height.max(0.0),
                                    fill: fill.clone(),
                                }
                            }
                        };
                        if let Some(href) = &entry.href {
                            rsx! {
                                a {
                                    href: airflow_ui_api::with_base(href),
                                    onclick: move |event: Event<MouseData>| {
                                        if let Some(handler) = on_bar_click {
                                            event.prevent_default();
                                            handler.call(entry_value.clone());
                                        }
                                    },
                                    {bar}
                                }
                            }
                        } else {
                            rsx! { {bar} }
                        }
                    }
                }
                line {
                    class: "airflow-chart__annotation",
                    x1: PLOT_LEFT_PX,
                    x2: PLOT_LEFT_PX + plot_width,
                    y1: median_y,
                    y2: median_y,
                }
                text {
                    class: "airflow-chart__annotation-label",
                    x: PLOT_LEFT_PX + 4.0,
                    y: median_y - 4.0,
                    "{median_label}"
                }
                for index in label_indexes {
                    {
                        let label = x_labels.get(index).cloned().unwrap_or_default();
                        let center = PLOT_LEFT_PX + index as f64 * band_width + band_width / 2.0;
                        rsx! {
                            text {
                                class: "airflow-chart__axis-label",
                                x: center,
                                y: plot_bottom + 16.0,
                                text_anchor: "middle",
                                "{label}"
                            }
                        }
                    }
                }
                text {
                    class: "airflow-chart__axis-title",
                    x: PLOT_LEFT_PX + plot_width,
                    y: svg_height - 4.0,
                    text_anchor: "end",
                    "{run_after_label}"
                }
                text {
                    class: "airflow-chart__axis-title",
                    x: 12.0,
                    y: PLOT_TOP_PX + 4.0,
                    transform: "rotate(-90 12 {PLOT_TOP_PX + 4.0})",
                    text_anchor: "end",
                    "{duration_label}"
                }
            }
            div { class: "airflow-chart__legend",
                span { class: "airflow-chart__legend-item",
                    span {
                        class: "airflow-chart__legend-swatch",
                        style: "background:{legend_queued_color}",
                    }
                    "{queued_label}"
                }
                span { class: "airflow-chart__legend-item",
                    span {
                        class: "airflow-chart__legend-swatch",
                        style: "background:{legend_run_color}",
                    }
                    "{run_label}"
                }
            }
        }
    }
}

fn palette_color(palette: Palette) -> String {
    format!("var(--chakra-colors-{}-solid)", palette.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(queued: &str, start: &str, end: &str) -> DurationEntry {
        DurationEntry {
            run_after: start.to_string(),
            state: Some(TaskState::Success),
            queued_at: Some(queued.to_string()),
            start_date: Some(start.to_string()),
            end_date: Some(end.to_string()),
            href: None,
        }
    }

    #[test]
    fn queues_count_only_before_the_start() {
        let entry = entry(
            "2024-03-14T09:59:00Z",
            "2024-03-14T10:00:00Z",
            "2024-03-14T10:05:00Z",
        );
        assert_eq!(entry.queued_seconds(), 60.0);
        assert_eq!(entry.run_seconds(0), 300.0);
    }

    #[test]
    fn a_running_entry_ends_at_the_caller_clock() {
        let mut entry = entry(
            "2024-03-14T09:59:00Z",
            "2024-03-14T10:00:00Z",
            "2024-03-14T10:00:00Z",
        );
        entry.end_date = None;
        let start_ms = 1_710_410_400_000;
        assert_eq!(entry.run_seconds(start_ms + 90_000), 90.0);
    }

    #[test]
    fn an_invalid_end_has_no_run_duration() {
        let mut entry = entry(
            "2024-03-14T09:59:00Z",
            "2024-03-14T10:00:00Z",
            "2024-03-14T10:05:00Z",
        );
        entry.end_date = Some("not-a-date".to_string());
        assert_eq!(entry.run_seconds(1_710_410_700_000), 0.0);
    }

    #[test]
    fn a_missing_start_has_no_run_duration() {
        let mut entry = entry(
            "2024-03-14T09:59:00Z",
            "2024-03-14T10:00:00Z",
            "2024-03-14T10:05:00Z",
        );
        entry.start_date = None;
        assert_eq!(entry.run_seconds(0), 0.0);
        assert_eq!(entry.queued_seconds(), 0.0);
    }
}
