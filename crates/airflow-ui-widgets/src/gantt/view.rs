//! The Gantt timeline renderer.
//!
//! Port of `layouts/Details/Gantt/GanttTimeline.tsx`: a sticky elapsed-time
//! axis, one 20 px row per Grid node and one bar per try phase. Bars are CSS
//! boxes (the upstream Gantt is not SVG); state colors come from the kit's
//! semantic tokens so dark mode is the page's `.dark` class.
//!
//! Tooltip labels resolve the upstream `common:*` keys through the `language`
//! prop. The elapsed axis uses the kit's narrow duration words, which remain
//! English until `airflow-ui-i18n` exposes Intl unit formatting.

use std::collections::HashSet;

use dioxus::prelude::*;

use airflow_ui_kit::components::{StateIcon, Time, Tooltip, TooltipSide};
use airflow_ui_kit::datetime::render_duration;
use airflow_ui_kit::state::{Palette, TaskState};

use super::types::{
    GANTT_ROW_OFFSET_PX, GANTT_STATE_ICON_SIZE_PX, GanttAxisTickLabelAlign, GanttData,
    GanttDataItem, GanttScroll, MIN_SEGMENT_RENDER_PX, ROW_HEIGHT_PX, build_gantt_time_axis_ticks,
    elapsed_seconds, row_window, tick_count_for_width,
};

/// Gantt stylesheet; the shell includes it once.
pub const GANTT_CSS: &str = include_str!("../../assets/gantt.css");

/// Props for [`GanttTimeline`].
#[derive(Props, Clone, PartialEq)]
pub struct GanttTimelineProps {
    /// Rows, bars and the padded time range.
    pub data: GanttData,
    /// Timezone for tooltip timestamps.
    #[props(default = "UTC".to_string())]
    pub timezone: String,
    /// Active UI language, e.g. `en` or `de`.
    #[props(default = "en".to_string())]
    pub language: String,
    /// Body width override; the component measures itself when absent.
    #[props(default)]
    pub width_px: Option<f64>,
    /// Shared scroll from the Grid. `None` renders its own scroll container.
    #[props(default)]
    pub scroll: Option<GanttScroll>,
    /// Selected task id (`/tasks/:taskId`).
    #[props(default)]
    pub selected_task_id: Option<String>,
    /// Selected group id (`/tasks/group/:groupId`).
    #[props(default)]
    pub selected_group_id: Option<String>,
    /// Members of the selected loop group; a pinned pass rings every member.
    #[props(default)]
    pub group_members: Vec<String>,
    /// Selected loop pass (`iteration` query key).
    #[props(default)]
    pub pinned_pass: Option<String>,
    /// DAG id used to build task-instance links.
    #[props(default)]
    pub dag_id: String,
    /// Run id used to build task-instance links; bars are not links when empty.
    #[props(default)]
    pub run_id: String,
    /// The page's current query string; execution coordinates are replaced.
    #[props(default)]
    pub search: String,
    /// Called when a bar is clicked, before the browser follows the link.
    #[props(default)]
    pub on_segment_click: Option<EventHandler<GanttDataItem>>,
}

/// The run timeline: sticky axis, rows and per-try bars.
///
/// Pass `scroll: Some(..)` when the Grid owns the vertical scroll container;
/// otherwise the component renders its own scroller and tracks `onscroll`.
#[component]
pub fn GanttTimeline(props: GanttTimelineProps) -> Element {
    let data = props.data.clone();
    let locale = crate::i18n::use_widget_locale(&props.language);
    let mut measured_width = use_signal(|| props.width_px);
    let mut measured_viewport = use_signal(|| None::<f64>);
    let mut local_scroll_top = use_signal(|| 0.0f64);

    let width_px = measured_width.read().or(props.width_px);
    let (scroll_top_px, viewport_height_px, first_row_offset_px) = match props.scroll {
        Some(scroll) => (
            scroll.top_px,
            scroll.viewport_height_px,
            scroll.first_row_offset_px,
        ),
        None => (
            *local_scroll_top.read(),
            *measured_viewport.read(),
            GANTT_ROW_OFFSET_PX,
        ),
    };

    let tick_count = tick_count_for_width(width_px);
    let ticks = build_gantt_time_axis_ticks(data.min_ms, data.max_ms, tick_count)
        .into_iter()
        .map(|tick| {
            let (text_align, transform) = match tick.label_align {
                GanttAxisTickLabelAlign::Left => ("left", "translateX(0)"),
                GanttAxisTickLabelAlign::Center => ("center", "translateX(-50%)"),
                GanttAxisTickLabelAlign::Right => ("right", "translateX(-100%)"),
            };
            (tick, text_align, transform)
        })
        .collect::<Vec<_>>();
    let window = row_window(
        data.rows.len(),
        scroll_top_px,
        viewport_height_px,
        first_row_offset_px,
    );

    let selected_id = props
        .selected_task_id
        .as_deref()
        .or(props.selected_group_id.as_deref());
    let pinned_scope = props
        .selected_task_id
        .as_deref()
        .map(|task_id| HashSet::from([task_id.to_string()]))
        .unwrap_or_else(|| props.group_members.iter().cloned().collect());
    let pinned_pass = props.pinned_pass.clone();
    let timezone = props.timezone.clone();
    let dag_id = props.dag_id.clone();
    let run_id = props.run_id.clone();
    let search = props.search.clone();
    let max_try_by_key = super::types::build_max_try_by_key(
        &data
            .row_segments
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>(),
    );
    let on_segment_click = props.on_segment_click;
    let canvas_height = data.rows.len() as f64 * ROW_HEIGHT_PX;

    let timeline = rsx! {
        div { class: "airflow-gantt__header",
            div { class: "airflow-gantt__header-spacer", "aria-hidden": "true" }
            div { class: "airflow-gantt__axis",
                for (tick, text_align, transform) in ticks.iter() {
                    div {
                        class: "airflow-gantt__tick",
                        "aria-hidden": "true",
                        style: "left:{tick.left_pct}%",
                    }
                    div {
                        class: "airflow-gantt__tick-label",
                        style: "left:{tick.left_pct}%;text-align:{text_align};transform:{transform}",
                        "{tick.label}"
                    }
                }
            }
        }
        div {
            class: "airflow-gantt__body",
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
            div { class: "airflow-gantt__canvas", style: "height:{canvas_height}px",
                div { class: "airflow-gantt__grid-lines", "aria-hidden": "true",
                    for (tick, _, _) in ticks.iter() {
                        div {
                            class: "airflow-gantt__grid-line",
                            style: "left:{tick.left_pct}%",
                        }
                    }
                }
                for row_index in window {
                    if let Some(row) = data.rows.get(row_index) {
                        {
                            let segments = data
                                .row_segments
                                .get(row_index)
                                .map(Vec::as_slice)
                                .unwrap_or(&[]);
                            let visible_segments = segments
                                .iter()
                                .filter(|segment| {
                                    segment_is_visible(segment, width_px, data.min_ms, data.max_ms)
                                })
                                .collect::<Vec<_>>();
                            let is_selected = selected_id == Some(row.id.as_str());
                            let in_pinned_scope = pinned_scope.contains(&row.id);
                            let row_class = if row.is_group {
                                "airflow-gantt__row airflow-gantt__row--group"
                            } else {
                                "airflow-gantt__row"
                            };
                            rsx! {
                                div {
                                    class: row_class,
                                    style: "top:{row_index as f64 * ROW_HEIGHT_PX}px",
                                    div {
                                        class: if is_selected {
                                            "airflow-gantt__row-inner airflow-gantt__row-inner--selected"
                                        } else {
                                            "airflow-gantt__row-inner"
                                        },
                                        "data-selected": is_selected,
                                        "data-task-id": row.id.clone(),
                                        for (segment_index, segment) in visible_segments.iter().enumerate() {
                                            {
                                                let item = (*segment).clone();
                                                let layout = segment_layout(&item, data.min_ms, data.max_ms, width_px);
                                                let touches_next = adjacent_try(&visible_segments, segment_index, 1, segment);
                                                let touches_prev = adjacent_try(&visible_segments, segment_index, -1, segment);
                                                let is_pinned_pass = in_pinned_scope
                                                    && pinned_pass.as_deref().is_some_and(|pass| {
                                                        !pass.is_empty()
                                                            && item
                                                                .loop_iteration
                                                                .as_ref()
                                                                .is_some_and(|iteration| iteration.iteration.to_string() == pass)
                                                    });
                                                let mut style = item
                                                    .state
                                                    .map(TaskState::palette)
                                                    .unwrap_or(Palette::None)
                                                    .css_vars();
                                                style.push_str(&format!(
                                                    "left:{}%;width:{}%;max-width:{}%;z-index:{};",
                                                    layout.left_pct,
                                                    layout.width_pct,
                                                    100.0 - layout.left_pct,
                                                    segment_index + 1
                                                ));
                                                if touches_prev {
                                                    style.push_str("border-top-left-radius:0;border-bottom-left-radius:0;");
                                                }
                                                if touches_next {
                                                    style.push_str("border-top-right-radius:0;border-bottom-right-radius:0;");
                                                }
                                                if is_pinned_pass {
                                                    style.push_str(
                                                        "border-top:2px solid var(--airflow-gantt-pinned-outline);\
                                                         border-bottom:2px solid var(--airflow-gantt-pinned-outline);",
                                                    );
                                                    if !touches_prev {
                                                        style.push_str("border-left:2px solid var(--airflow-gantt-pinned-outline);");
                                                    }
                                                    if !touches_next {
                                                        style.push_str("border-right:2px solid var(--airflow-gantt-pinned-outline);");
                                                    }
                                                }
                                                let mut class = String::from("airflow-gantt__bar");
                                                if row.is_group {
                                                    class.push_str(" airflow-gantt__bar--group");
                                                }
                                                if is_pinned_pass {
                                                    class.push_str(" airflow-gantt__bar--pinned");
                                                }
                                                let href = super::types::gantt_segment_link(
                                                    &dag_id,
                                                    &run_id,
                                                    &item,
                                                    &max_try_by_key,
                                                )
                                                .map(|link| link.href(&search));
                                                let tooltip =
                                                    tooltip_content(&item, &timezone, &locale);
                                                let title = tooltip_title(&item, &locale);
                                                let click_item = item.clone();
                                                rsx! {
                                                    div {
                                                        class,
                                                        style,
                                                        title: "{title}",
                                                        Tooltip {
                                                            content: tooltip,
                                                            side: TooltipSide::Bottom,
                                                            if let Some(href) = href {
                                                                a {
                                                                    class: "airflow-gantt__bar-link",
                                                                    href: "{href}",
                                                                    onclick: move |_| {
                                                                        if let Some(handler) = on_segment_click {
                                                                            handler.call(click_item.clone());
                                                                        }
                                                                    },
                                                                    if !touches_next {
                                                                        StateIcon {
                                                                            size: GANTT_STATE_ICON_SIZE_PX as u32,
                                                                            state: item.state,
                                                                        }
                                                                    }
                                                                }
                                                            } else {
                                                                button {
                                                                    class: "airflow-gantt__bar-link",
                                                                    r#type: "button",
                                                                    onclick: {
                                                                        let click_item = click_item.clone();
                                                                        move |_| {
                                                                            if let Some(handler) = on_segment_click {
                                                                                handler.call(click_item.clone());
                                                                            }
                                                                        }
                                                                    },
                                                                    if !touches_next {
                                                                        StateIcon {
                                                                            size: GANTT_STATE_ICON_SIZE_PX as u32,
                                                                            state: item.state,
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
                                }
                            }
                        }
                    }
                }
            }
        }
    };

    if props.scroll.is_some() {
        rsx! {
            div { class: "airflow-gantt", {timeline} }
        }
    } else {
        rsx! {
            div { class: "airflow-gantt",
                div {
                    class: "airflow-gantt__scroller",
                    onscroll: move |event: Event<ScrollData>| {
                        local_scroll_top.set(event.scroll_top());
                    },
                    onmounted: move |event: Event<MountedData>| {
                        let mounted = event.data.clone();
                        spawn(async move {
                            if let Ok(rect) = mounted.get_client_rect().await {
                                measured_viewport.set(Some(rect.height()));
                            }
                        });
                    },
                    onresize: move |event: Event<ResizeData>| {
                        if let Ok(size) = event.data().get_border_box_size() {
                            measured_viewport.set(Some(size.height));
                        }
                    },
                    {timeline}
                }
            }
        }
    }
}

/// Left/width placement of one bar, with the upstream 10 px minimum boost.
#[derive(Clone, Copy, Debug, PartialEq)]
struct SegmentLayout {
    left_pct: f64,
    width_pct: f64,
    width_px: f64,
}

fn segment_layout(
    item: &GanttDataItem,
    min_ms: i64,
    max_ms: i64,
    body_width_px: Option<f64>,
) -> SegmentLayout {
    let span_ms = (max_ms - min_ms).max(1) as f64;
    let left_pct = ((item.start_ms() - min_ms) as f64 / span_ms) * 100.0;
    let width_pct = ((item.end_ms() - item.start_ms()).max(0) as f64 / span_ms) * 100.0;
    let width_px = width_pct / 100.0 * body_width_px.unwrap_or(0.0);
    let min_boost = match body_width_px {
        Some(_) if width_px < GANTT_STATE_ICON_SIZE_PX => GANTT_STATE_ICON_SIZE_PX - width_px,
        _ => 0.0,
    };
    let adjusted = match body_width_px {
        Some(body_width) => ((width_px + min_boost) / body_width) * 100.0,
        None => width_pct,
    };
    SegmentLayout {
        left_pct,
        width_pct: adjusted.min(100.0 - left_pct),
        width_px,
    }
}

fn segment_is_visible(
    item: &GanttDataItem,
    width_px: Option<f64>,
    min_ms: i64,
    max_ms: i64,
) -> bool {
    let Some(width) = width_px.filter(|width| *width > 0.0) else {
        return true;
    };
    if item.state != Some(TaskState::Scheduled) && item.state != Some(TaskState::Queued) {
        return true;
    }
    segment_layout(item, min_ms, max_ms, Some(width)).width_px >= MIN_SEGMENT_RENDER_PX
}

fn adjacent_try(
    segments: &[&GanttDataItem],
    index: usize,
    step: isize,
    item: &GanttDataItem,
) -> bool {
    let Some(try_number) = item.try_number else {
        return false;
    };
    let Some(next_index) = index.checked_add_signed(step) else {
        return false;
    };
    let Some(next) = segments.get(next_index) else {
        return false;
    };
    next.task_instance_id == item.task_instance_id && next.try_number == Some(try_number)
}

fn tooltip_title(item: &GanttDataItem, locale: &crate::i18n::WidgetLocale) -> String {
    let state = state_label(item.state, locale);
    match &item.loop_iteration {
        Some(iteration) => format!(
            "{} · {} · {} {}",
            item.task_id,
            state,
            locale.t("common", "taskInstance.iteration"),
            iteration.iteration
        ),

        None => format!("{} · {}", item.task_id, state),
    }
}

fn tooltip_content(
    item: &GanttDataItem,
    timezone: &str,
    locale: &crate::i18n::WidgetLocale,
) -> Element {
    // The tooltip reports the whole try, not the phase this bar draws; the
    // segment bounds are the fallback when the try has no start/end strings.
    let seconds = elapsed_seconds(item.start_when.as_deref(), item.end_when.as_deref())
        .unwrap_or_else(|| (item.end_ms() - item.start_ms()).max(0) as f64 / 1000.0);
    let duration = render_duration(Some(seconds)).unwrap_or_else(|| "0s".to_string());
    let duration = format!("{}: {duration}", locale.t("common", "duration"));
    let task_id = format!("{}: {}", locale.t("common", "taskId"), item.task_id);
    let state = format!(
        "{}: {}",
        locale.t("common", "state"),
        state_label(item.state, locale)
    );
    let iteration = item.loop_iteration.as_ref().map(|iteration| {
        format!(
            "{}: {}",
            locale.t("common", "taskInstance.iteration"),
            iteration.iteration
        )
    });
    let try_number = item
        .try_number
        .map(|try_number| format!("{}: {try_number}", locale.t("common", "tryNumber")));
    let scheduled = item.scheduled_when.as_ref().map(|scheduled| {
        (
            format!("{}: ", locale.t("common", "taskInstance.scheduledWhen")),
            scheduled.clone(),
        )
    });
    let queued = item.queued_when.as_ref().map(|queued| {
        (
            format!("{}: ", locale.t("common", "taskInstance.queuedWhen")),
            queued.clone(),
        )
    });
    let start = item.start_when.as_ref().map(|start| {
        (
            format!("{}: ", locale.t("common", "startDate")),
            start.clone(),
        )
    });
    let end = item
        .end_when
        .as_ref()
        .map(|end| (format!("{}: ", locale.t("common", "endDate")), end.clone()));
    rsx! {
        div { class: "airflow-gantt__tooltip",
            div { class: "airflow-gantt__tooltip-title", "{task_id}" }
            div { "{state}" }
            if let Some(iteration) = iteration {
                div { "{iteration}" }
            }
            if let Some(try_number) = try_number {
                div { "{try_number}" }
            }
            if let Some((label, scheduled)) = scheduled {
                div {
                    "{label}"
                    Time { datetime: scheduled, timezone: timezone.to_string() }
                }
            }
            if let Some((label, queued)) = queued {
                div {
                    "{label}"
                    Time { datetime: queued, timezone: timezone.to_string() }
                }
            }
            if let Some((label, start)) = start {
                div {
                    "{label}"
                    Time { datetime: start, timezone: timezone.to_string() }
                }
            }
            if let Some((label, end)) = end {
                div {
                    "{label}"
                    Time { datetime: end, timezone: timezone.to_string() }
                }
            }
            div { "{duration}" }
        }
    }
}

fn state_label(state: Option<TaskState>, locale: &crate::i18n::WidgetLocale) -> String {
    let key = match state {
        Some(state) => format!("states.{}", state.as_str()),
        None => "states.no_status".to_string(),
    };
    locale.t("common", &key)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::super::types::{GanttLoopIteration, build_max_try_by_key};
    use super::*;

    const MIN_MS: i64 = 1_710_410_400_000;
    const MAX_MS: i64 = MIN_MS + 600_000;

    fn item(start: i64, end: i64) -> GanttDataItem {
        GanttDataItem {
            task_id: "task_1".to_string(),
            task_instance_id: Some("try".to_string()),
            try_number: Some(1),
            state: Some(TaskState::Success),
            x: (start, end),
            ..GanttDataItem::default()
        }
    }

    #[test]
    fn layout_boosts_short_bars_to_the_icon_width() {
        let layout = segment_layout(&item(MIN_MS, MIN_MS + 1_000), MIN_MS, MAX_MS, Some(1_000.0));
        assert!(layout.width_pct > 0.0);
        assert!((layout.width_px - 1000.0 / 600.0).abs() < 0.01);
    }

    #[test]
    fn narrow_scheduled_segments_are_hidden_once_the_width_is_known() {
        let mut segment = item(MIN_MS, MIN_MS + 2_000);
        segment.state = Some(TaskState::Scheduled);
        assert!(segment_is_visible(&segment, None, MIN_MS, MAX_MS));
        assert!(!segment_is_visible(&segment, Some(1_000.0), MIN_MS, MAX_MS));
    }

    #[test]
    fn adjacent_segments_only_join_the_same_try() {
        let first = item(MIN_MS, MIN_MS + 1);
        let mut other = item(MIN_MS + 1, MIN_MS + 2);
        other.task_instance_id = Some("other".to_string());
        let different = vec![&first, &other];
        assert!(!adjacent_try(&different, 0, 1, &first));

        let same = item(MIN_MS + 1, MIN_MS + 2);
        let joined = vec![&first, &same];
        assert!(adjacent_try(&joined, 0, 1, &first));
        assert!(adjacent_try(&joined, 1, -1, &same));
    }

    #[test]
    fn tooltip_labels_use_the_common_keys() {
        let locale = crate::i18n::WidgetLocale::new("de");
        let mut segment = item(MIN_MS, MAX_MS);
        segment.state = Some(TaskState::Running);
        segment.scheduled_when = Some("2024-03-14T09:58:00Z".to_string());
        segment.queued_when = Some("2024-03-14T09:59:00Z".to_string());
        segment.start_when = Some("2024-03-14T10:00:00Z".to_string());
        segment.end_when = Some("2024-03-14T10:05:00Z".to_string());
        segment.loop_iteration = Some(GanttLoopIteration {
            loop_id: "loop".to_string(),
            iteration: 2,
        });

        let html = dioxus_ssr::render_element(tooltip_content(&segment, "UTC", &locale));
        assert!(html.contains("Task ID: task_1"));
        assert!(html.contains("Status: Laufend"));
        assert!(html.contains("Iteration: 2"));
        assert!(html.contains("Versuch Nummer: 1"));
        assert!(html.contains("Geplant ab:"));
        assert!(html.contains("Wartend seit:"));
        assert!(html.contains("Startdatum:"));
        assert!(html.contains("Enddatum:"));
        assert!(html.contains("Laufzeit:"));
        assert_eq!(state_label(None, &locale), "Kein Status");
    }

    #[test]
    fn max_try_map_keys_regions_and_map_slots() {
        let map = build_max_try_by_key(&[
            GanttDataItem {
                try_number: Some(1),
                region_id: Some("region".to_string()),
                region_index: Some(0),
                ..item(0, 1)
            },
            GanttDataItem {
                try_number: Some(3),
                region_id: Some("region".to_string()),
                region_index: Some(0),
                ..item(0, 1)
            },
        ]);
        let mut key = HashMap::new();
        key.insert("task_1:region:0:-1".to_string(), 3);
        assert_eq!(map, key);
    }
}
