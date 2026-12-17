//! Loop iteration history: bars per run, a cap line, and two summary stats.
//!
//! Port of `pages/Task/Overview/LoopHistoryChart.tsx` (Chart.js) to SVG for
//! bounded loop groups. Bars are green when the loop ends cleanly, red when it
//! fails and muted for other outcomes.

use airflow_ui_i18n::TranslateArgs;
use dioxus::prelude::*;

use super::scale::median;

/// Chart height (`height="240px"`).
pub const LOOP_HISTORY_CHART_HEIGHT_PX: f64 = 240.0;

const DEFAULT_WIDTH_PX: f64 = 800.0;
const PLOT_LEFT_PX: f64 = 48.0;
const PLOT_RIGHT_PX: f64 = 16.0;
const PLOT_TOP_PX: f64 = 8.0;
const PLOT_BOTTOM_PX: f64 = 34.0;

/// Loop run outcome (`LoopHistoryRun.status`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LoopRunStatus {
    /// The loop stopped before reaching its cap.
    StoppedEarly,
    /// The loop used every allowed iteration.
    RanToCap,
    /// The loop failed.
    Failed,
    /// The loop is still running.
    Running,
    /// The loop was removed.
    Removed,
    /// The loop was skipped.
    #[default]
    Skipped,
}

impl LoopRunStatus {
    /// Parses the API string.
    pub fn from_api(value: &str) -> Option<Self> {
        match value {
            "stopped_early" => Some(Self::StoppedEarly),
            "ran_to_cap" => Some(Self::RanToCap),
            "failed" => Some(Self::Failed),
            "running" => Some(Self::Running),
            "removed" => Some(Self::Removed),
            "skipped" => Some(Self::Skipped),
            _ => None,
        }
    }

    /// Chart color token (`success.solid`, `failed.solid`, `fg.muted`).
    fn color(self) -> &'static str {
        match self {
            Self::StoppedEarly | Self::RanToCap => "var(--chakra-colors-success-solid)",
            Self::Failed => "var(--chakra-colors-failed-solid)",
            Self::Running | Self::Removed | Self::Skipped => "var(--chakra-colors-fg-muted)",
        }
    }
}

/// One run in the loop history.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LoopHistoryRun {
    /// Run id (bar label and link).
    pub run_id: String,
    /// Loop outcome.
    pub status: LoopRunStatus,
    /// Iterations this run executed.
    pub iterations_ran: i64,
    /// Configured cap.
    pub max_iterations: i64,
    /// Nested loop region, added to the task-group link.
    pub loop_region_id: Option<String>,
}

/// Props for [`LoopHistoryChart`].
#[derive(Props, Clone, PartialEq)]
pub struct LoopHistoryChartProps {
    /// Runs, oldest first.
    pub runs: Vec<LoopHistoryRun>,
    /// DAG id for bar links.
    pub dag_id: String,
    /// Loop group id for bar links.
    pub group_id: String,
    /// Chart width override; the component measures itself when absent.
    #[props(default)]
    pub width_px: Option<f64>,
    /// Active UI language, e.g. `en` or `de`.
    #[props(default = "en".to_string())]
    pub language: String,
    /// Called with the run when a bar is clicked; prevents the full-page link.
    #[props(default)]
    pub on_run_click: Option<EventHandler<LoopHistoryRun>>,
}

/// Iterations per run for a bounded loop group, with the cap line and two stats.
///
/// Port of `pages/Task/Overview/LoopHistoryChart.tsx`.
#[component]
pub fn LoopHistoryChart(props: LoopHistoryChartProps) -> Element {
    let locale = crate::i18n::use_widget_locale(&props.language);
    let mut measured_width = use_signal(|| props.width_px);
    let runs = props.runs.clone();
    if runs.is_empty() {
        return rsx! {};
    }

    let width = measured_width.read().unwrap_or(DEFAULT_WIDTH_PX).max(320.0);
    let plot_width = (width - PLOT_LEFT_PX - PLOT_RIGHT_PX).max(1.0);
    let plot_height = LOOP_HISTORY_CHART_HEIGHT_PX - PLOT_TOP_PX - PLOT_BOTTOM_PX;
    let plot_bottom = PLOT_TOP_PX + plot_height;

    let iterations = runs
        .iter()
        .map(|run| run.iterations_ran)
        .collect::<Vec<_>>();
    let cap = runs.last().map(|run| run.max_iterations).unwrap_or(0);
    let title = locale.t("dag", "loop.history.title");
    let median_label = locale.t("dag", "loop.history.stats.medianIterations");
    let cap_hits_label = locale.t("dag", "loop.history.stats.capHits");
    let cap_label = locale.t_args(
        "dag",
        "loop.history.capLabel",
        &TranslateArgs::new().var("max", cap),
    );
    let axis_label = locale.t("dag", "loop.history.iterationsAxis");
    let cap_hits = runs
        .iter()
        .filter(|run| run.status == LoopRunStatus::RanToCap)
        .count();
    let median_iterations = median(
        &iterations
            .iter()
            .map(|iterations| *iterations as f64)
            .collect::<Vec<_>>(),
    );
    let axis_max = runs
        .iter()
        .map(|run| run.iterations_ran)
        .max()
        .unwrap_or(0)
        .max(cap)
        .max(1) as f64;
    let step = ((axis_max / 5.0).ceil()).max(1.0);
    let tick_count = (axis_max / step).ceil() as usize + 1;
    let band_width = plot_width / runs.len() as f64;
    let bar_width = band_width * 0.7;
    let cap_y = plot_bottom - (cap.max(0) as f64 / (step * (tick_count - 1) as f64)) * plot_height;
    let axis_top = step * (tick_count - 1) as f64;
    let on_run_click = props.on_run_click;

    rsx! {
        div { class: "airflow-chart airflow-loop-history",
            h3 { class: "airflow-chart__title airflow-loop-history__title", "{title}" }
            div { class: "airflow-loop-history__stats",
                div { class: "airflow-loop-history__stat",
                    span { class: "airflow-loop-history__stat-label", "{median_label}" }
                    span { class: "airflow-loop-history__stat-value", "{format_median(median_iterations)}" }
                }
                div { class: "airflow-loop-history__stat",
                    span { class: "airflow-loop-history__stat-label", "{cap_hits_label}" }
                    span { class: "airflow-loop-history__stat-value", "{cap_hits}" }
                }
            }
            svg {
                class: "airflow-chart__svg",
                width: "100%",
                height: "{LOOP_HISTORY_CHART_HEIGHT_PX}",
                view_box: "0 0 {width} {LOOP_HISTORY_CHART_HEIGHT_PX}",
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
                for tick_index in 0..tick_count {
                    {
                        let value = tick_index as f64 * step;
                        let y = plot_bottom - (value / axis_top) * plot_height;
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
                                "{value}"
                            }
                        }
                    }
                }
                for (index, run) in runs.iter().enumerate() {
                    {
                        let bar_height = (run.iterations_ran as f64 / axis_top) * plot_height;
                        let x = PLOT_LEFT_PX + index as f64 * band_width + (band_width - bar_width) / 2.0;
                        let title = format!("{}\n{}", run.run_id, run.iterations_ran);
                        let href = loop_run_href(&props.dag_id, &props.group_id, run);
                        let run_value = run.clone();
                        let bar = rsx! {
                            g {
                                class: "airflow-chart__bar",
                                title { "{title}" }
                                rect {
                                    class: "airflow-chart__bar-rect",
                                    x,
                                    y: plot_bottom - bar_height,
                                    width: bar_width,
                                    height: bar_height.max(0.0),
                                    rx: 3.0,
                                    fill: run.status.color(),
                                }
                            }
                        };
                        if let Some(href) = href {
                            rsx! {
                                a {
                                    href: airflow_ui_api::with_base(&href),
                                    onclick: move |event: Event<MouseData>| {
                                        if let Some(handler) = on_run_click {
                                            event.prevent_default();
                                            handler.call(run_value.clone());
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
                    class: "airflow-chart__annotation airflow-loop-history__cap",
                    x1: PLOT_LEFT_PX,
                    x2: PLOT_LEFT_PX + plot_width,
                    y1: cap_y,
                    y2: cap_y,
                }
                text {
                    class: "airflow-chart__annotation-label",
                    x: PLOT_LEFT_PX + 4.0,
                    y: cap_y - 4.0,
                    "{cap_label}"
                }
                text {
                    class: "airflow-chart__axis-title",
                    x: 12.0,
                    y: PLOT_TOP_PX + 4.0,
                    transform: "rotate(-90 12 {PLOT_TOP_PX + 4.0})",
                    text_anchor: "end",
                    "{axis_label}"
                }
            }
        }
    }
}

fn loop_run_href(dag_id: &str, group_id: &str, run: &LoopHistoryRun) -> Option<String> {
    if dag_id.is_empty() || group_id.is_empty() {
        return None;
    }
    let mut href = format!("/dags/{dag_id}/runs/{}/tasks/group/{group_id}", run.run_id);
    if let Some(region_id) = &run.loop_region_id {
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("region_id", region_id)
            .finish();
        href.push('?');
        href.push_str(&query);
    }
    Some(href)
}

/// Formats the median the way upstream renders the raw number: whole values
/// without a trailing `.0`, half values with one decimal.
pub fn format_median(value: f64) -> String {
    if (value - value.round()).abs() < f64::EPSILON {
        format!("{}", value.round() as i64)
    } else {
        format!("{value}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_colors_match_the_upstream_branches() {
        assert_eq!(
            LoopRunStatus::RanToCap.color(),
            "var(--chakra-colors-success-solid)"
        );
        assert_eq!(
            LoopRunStatus::StoppedEarly.color(),
            "var(--chakra-colors-success-solid)"
        );
        assert_eq!(
            LoopRunStatus::Failed.color(),
            "var(--chakra-colors-failed-solid)"
        );
        assert_eq!(
            LoopRunStatus::Running.color(),
            "var(--chakra-colors-fg-muted)"
        );
    }

    #[test]
    fn href_includes_the_nested_region() {
        let run = LoopHistoryRun {
            run_id: "run".to_string(),
            loop_region_id: Some("region".to_string()),
            ..LoopHistoryRun::default()
        };
        let href = loop_run_href("dag", "loop", &run).unwrap();
        assert!(href.contains("/dags/dag/runs/run/tasks/group/loop?region_id=region"));
        assert!(loop_run_href("", "loop", &run).is_none());
    }

    #[test]
    fn median_format_keeps_half_values() {
        assert_eq!(format_median(3.0), "3");
        assert_eq!(format_median(3.5), "3.5");
    }
}
