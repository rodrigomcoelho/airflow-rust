//! Horizontal slowest-task bars with a duration label at each bar end.
//!
//! Port of `components/SlowestTaskInstancesChart.tsx` (Chart.js) to SVG: one
//! category per task instance, a state-colored bar and a `renderDuration`
//! label drawn just past the bar tip.

use dioxus::prelude::*;

use airflow_ui_kit::state::{Palette, TaskState};

use super::scale::{duration_axis, format_chart_time, format_duration, tick_indices};

/// Chart height (`CHART_HEIGHT = "340px"`).
pub const SLOWEST_CHART_HEIGHT_PX: f64 = 340.0;

const DEFAULT_WIDTH_PX: f64 = 800.0;
const PLOT_TOP_PX: f64 = 8.0;
const PLOT_BOTTOM_PX: f64 = 34.0;
const LABEL_CHAR_WIDTH_PX: f64 = 6.2;

/// One bar's inputs.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SlowTaskInstance {
    /// Task display name (first y-label line).
    pub task_display_name: String,
    /// `run_after` (second y-label line, `MMM DD HH:mm`).
    pub run_after: String,
    /// Task duration in seconds (`duration`).
    pub duration_seconds: f64,
    /// Bar color source.
    pub state: Option<TaskState>,
    /// Task-instance route, when the bar should link.
    pub href: Option<String>,
}

/// Props for [`SlowestTaskInstancesChart`].
#[derive(Props, Clone, PartialEq)]
pub struct SlowestTaskInstancesChartProps {
    /// Ordered task instances, slowest first.
    pub items: Vec<SlowTaskInstance>,
    /// Timezone for the run label.
    #[props(default = "UTC".to_string())]
    pub timezone: String,
    /// Active UI language, e.g. `en` or `de`.
    #[props(default = "en".to_string())]
    pub language: String,
    /// Chart width override; the component measures itself when absent.
    #[props(default)]
    pub width_px: Option<f64>,
    /// Called with the item when a bar is clicked; prevents the full-page link.
    #[props(default)]
    pub on_bar_click: Option<EventHandler<SlowTaskInstance>>,
}

/// Horizontal slowest-task bars with a duration label past each bar tip.
///
/// Port of `components/SlowestTaskInstancesChart.tsx`.
#[component]
pub fn SlowestTaskInstancesChart(props: SlowestTaskInstancesChartProps) -> Element {
    let locale = crate::i18n::use_widget_locale(&props.language);
    let language = locale.language().to_string();
    let mut measured_width = use_signal(|| props.width_px);
    let items = props.items.clone();
    let title = locale.t("components", "slowestTaskInstances.title");
    let duration_label = locale.t("common", "duration");

    if items.is_empty() {
        let empty = locale.t("components", "slowestTaskInstances.empty");
        return rsx! {
            div { class: "airflow-chart airflow-slowest-chart", "data-testid": "slowest-task-instances-chart",
                h3 { class: "airflow-chart__title", "{title}" }
                div {
                    class: "airflow-chart__empty",
                    style: "height:{SLOWEST_CHART_HEIGHT_PX}px",
                    "{empty}"
                }
            }
        };
    }

    let width = measured_width.read().unwrap_or(DEFAULT_WIDTH_PX).max(320.0);
    let plot_height = SLOWEST_CHART_HEIGHT_PX - PLOT_TOP_PX - PLOT_BOTTOM_PX;
    let plot_bottom = PLOT_TOP_PX + plot_height;

    let name_chars = items
        .iter()
        .map(|item| item.task_display_name.chars().count())
        .max()
        .unwrap_or(0);
    let label_width = (name_chars as f64 * LABEL_CHAR_WIDTH_PX + 16.0).clamp(120.0, width * 0.42);
    let duration_chars = items
        .iter()
        .map(|item| {
            format_duration(item.duration_seconds, &language)
                .chars()
                .count()
        })
        .max()
        .unwrap_or(0);
    let right_reserve = (duration_chars as f64 * LABEL_CHAR_WIDTH_PX + 16.0).clamp(64.0, 160.0);
    let plot_left = label_width;
    let plot_width = (width - plot_left - right_reserve).max(1.0);

    let max_duration = items
        .iter()
        .map(|item| item.duration_seconds.max(0.0))
        .fold(0.0, f64::max);
    let (axis_max, ticks) = duration_axis(max_duration, 8);
    let label_indexes = tick_indices(ticks.len(), 4);
    let band_height = plot_height / items.len() as f64;
    let bar_height = (band_height * 0.6).clamp(2.0, 24.0);
    let on_bar_click = props.on_bar_click;

    rsx! {
        div { class: "airflow-chart airflow-slowest-chart", "data-testid": "slowest-task-instances-chart",
            h3 { class: "airflow-chart__title", "{title}" }
            svg {
                class: "airflow-chart__svg",
                width: "100%",
                height: "{SLOWEST_CHART_HEIGHT_PX}",
                view_box: "0 0 {width} {SLOWEST_CHART_HEIGHT_PX}",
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
                for index in label_indexes {
                    {
                        let tick = ticks.get(index).copied().unwrap_or_default();
                        let x = plot_left + (tick / axis_max) * plot_width;
                        rsx! {
                            line {
                                class: "airflow-chart__grid-line",
                                x1: x,
                                x2: x,
                                y1: PLOT_TOP_PX,
                                y2: plot_bottom,
                            }
                            text {
                                class: "airflow-chart__axis-label",
                                x,
                                y: plot_bottom + 16.0,
                                text_anchor: "middle",
                                "{format_duration(tick, &language)}"
                            }
                        }
                    }
                }
                for (index, item) in items.iter().enumerate() {
                    {
                        let center = PLOT_TOP_PX + index as f64 * band_height + band_height / 2.0;
                        let bar_width = (item.duration_seconds.max(0.0) / axis_max) * plot_width;
                        let fill = item
                            .state
                            .map_or_else(
                                || "var(--chakra-colors-gray-solid)".to_string(),
                                |state| palette_color(state.palette()),
                            );
                        let date = format_chart_time(&item.run_after, &props.timezone, "%b %d %H:%M");
                        let title = format!(
                            "{} · {}\n{}",
                            item.task_display_name,
                            date,
                            format_duration(item.duration_seconds, &language)
                        );
                        let item_value = item.clone();
                        let bar = rsx! {
                            g {
                                class: "airflow-chart__bar",
                                title { "{title}" }
                                rect {
                                    class: "airflow-chart__bar-rect",
                                    x: plot_left,
                                    y: center - bar_height / 2.0,
                                    width: bar_width.max(0.0),
                                    height: bar_height,
                                    rx: 3.0,
                                    fill,
                                }
                                text {
                                    class: "airflow-chart__bar-end-label",
                                    x: plot_left + bar_width + 6.0,
                                    y: center + 3.0,
                                    "{format_duration(item.duration_seconds, &language)}"
                                }
                            }
                        };
                        if let Some(href) = &item.href {
                            rsx! {
                                a {
                                    href: airflow_ui_api::with_base(href),
                                    onclick: move |event: Event<MouseData>| {
                                        if let Some(handler) = on_bar_click {
                                            event.prevent_default();
                                            handler.call(item_value.clone());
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
                for (index, item) in items.iter().enumerate() {
                    {
                        let center = PLOT_TOP_PX + index as f64 * band_height + band_height / 2.0;
                        let date = format_chart_time(&item.run_after, &props.timezone, "%b %d %H:%M");
                        rsx! {
                            text {
                                class: "airflow-chart__axis-label",
                                x: plot_left - 8.0,
                                y: center - 2.0,
                                text_anchor: "end",
                                "{item.task_display_name}"
                            }
                            text {
                                class: "airflow-chart__axis-label airflow-chart__axis-label--muted",
                                x: plot_left - 8.0,
                                y: center + 10.0,
                                text_anchor: "end",
                                "{date}"
                            }
                        }
                    }
                }
                text {
                    class: "airflow-chart__axis-title",
                    x: width - 4.0,
                    y: SLOWEST_CHART_HEIGHT_PX - 4.0,
                    text_anchor: "end",
                    "{duration_label}"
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
        }
    }
}

fn palette_color(palette: Palette) -> String {
    format!("var(--chakra-colors-{}-solid)", palette.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_width_grows_with_the_task_name() {
        let short = (3.0 * LABEL_CHAR_WIDTH_PX + 16.0).clamp(120.0, 800.0 * 0.42);
        let long = (60.0 * LABEL_CHAR_WIDTH_PX + 16.0).clamp(120.0, 800.0 * 0.42);
        assert_eq!(short, 120.0);
        assert!(long > short);
    }
}
