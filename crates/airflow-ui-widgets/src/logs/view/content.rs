//! The virtualized log list.

use std::collections::BTreeSet;
use std::rc::Rc;

use dioxus::html::geometry::PixelsVector2D;
use dioxus::prelude::*;

use airflow_ui_kit::{ApiError, ErrorAlert};

use crate::logs::icons;
use crate::logs::model::{
    HighlightColor, LogDisplayOptions, LogGroupKind, LogPayload, LogsLabels, ParsedLogEntry,
    VisibleLogs, group_header_marker, highlight_color,
};

use super::ansi::{AnsiLine, HighlightedText, StructuredRow, TaskIdentityRow};
use super::filters::IconButton;

/// The log line height used by the virtualizer, in CSS pixels (`lineHeight={1.5}` at 12 px).
pub const ROW_HEIGHT: f64 = 18.0;
/// A collapsed group header is a 16 px line box (the Code line-height), not a log line.
const GROUP_HEADER_HEIGHT: f64 = 16.0;
/// How many extra rows to render above and below the viewport.
pub const OVERSCAN: usize = 10;
/// The height assumed before the browser reports the container's size (SSR).
pub const DEFAULT_VIEWPORT_HEIGHT: f64 = 600.0;
/// How close to the bottom keeps following new lines.
pub const SCROLL_BOTTOM_THRESHOLD: f64 = 40.0;

/// Props of [`TaskLogContent`].
#[derive(Props, Clone, PartialEq)]
pub struct TaskLogContentProps {
    /// Labels.
    pub labels: LogsLabels,
    /// All parsed rows.
    pub entries: Vec<ParsedLogEntry>,
    /// The visible rows after group expansion.
    pub visible: VisibleLogs,
    /// Display toggles.
    pub display: LogDisplayOptions,
    /// Search query, when non-empty.
    #[props(default)]
    pub search_query: Option<String>,
    /// Visible indices of search matches.
    #[props(default)]
    pub visible_matches: BTreeSet<usize>,
    /// Visible index of the active match.
    #[props(default)]
    pub current_match: Option<usize>,
    /// `#line` from the URL, mapped to a visible index by the viewer.
    #[props(default)]
    pub hash_visible: Option<usize>,
    /// IANA timezone for timestamps.
    #[props(default = "UTC".to_string())]
    pub timezone: String,
    /// Page URL used by the gutter links (`…/logs?try_number=1`).
    #[props(default)]
    pub line_link: Option<String>,
    /// A request is in flight; shows the progress bar.
    #[props(default)]
    pub loading: bool,
    /// Fetch or render error.
    #[props(default)]
    pub error: Option<ApiError>,
    /// Expanded group ids, for the header marker.
    #[props(default)]
    pub expanded_groups: BTreeSet<usize>,
    /// Toggle a group.
    pub on_toggle_group: EventHandler<usize>,
}

/// The virtualized log content area.
///
/// Source: `pages/TaskInstance/Logs/TaskLogContent.tsx`. The DOM keeps the
/// upstream test ids (`virtual-scroll-container`, `virtualized-list`) and
/// absolute rows positioned by `top` (never `translateY`, which breaks
/// selection across rows in Firefox).
#[component]
pub fn TaskLogContent(props: TaskLogContentProps) -> Element {
    let count = props.visible.items.len();
    // React measures each row; the parity shapes are fixed, so the viewer computes the same
    // cumulative tops from the group-header and line heights.
    let heights: Vec<f64> = props
        .visible
        .items
        .iter()
        .map(|item| row_height(&props.entries[item.entry_index]))
        .collect();
    let mut tops = Vec::with_capacity(count);
    let mut next_top = 0.0;
    for height in &heights {
        tops.push(next_top);
        next_top += height;
    }
    let total_height = next_top;
    let mut viewport = use_signal(|| DEFAULT_VIEWPORT_HEIGHT);
    let mut scroll_top = use_signal(|| 0.0_f64);
    let mut mounted = use_signal(|| None::<Rc<MountedData>>);
    let mut previous_count = use_signal(|| 0usize);
    let mut at_bottom = use_signal(|| true);

    let start = tops
        .partition_point(|top| *top < scroll_top())
        .saturating_sub(OVERSCAN)
        .min(count);
    let end = (tops.partition_point(|top| *top < scroll_top() + viewport()) + OVERSCAN).min(count);

    let mount = move |event: MountedEvent| {
        let data = event.data.clone();
        mounted.set(Some(data.clone()));
        spawn(async move {
            if let Ok(rect) = data.get_client_rect().await {
                viewport.set(rect.height());
            }
            if let Some(target) = mounted.peek().as_ref().cloned() {
                let _ = target
                    .scroll(
                        PixelsVector2D::new(0.0, bottom_offset(total_height, *viewport.peek())),
                        ScrollBehavior::Instant,
                    )
                    .await;
            }
        });
    };

    let resize = move |event: Event<ResizeData>| {
        if let Ok(border) = event.data().get_border_box_size() {
            viewport.set(border.height);
        }
    };

    let scroll = move |event: Event<ScrollData>| {
        let data = event.data();
        scroll_top.set(data.scroll_top());
        at_bottom.set(
            f64::from(data.scroll_height()) - data.scroll_top() - f64::from(data.client_height())
                <= SCROLL_BOTTOM_THRESHOLD,
        );
    };

    let follow_count = count;
    let follow_current = props.current_match;
    let follow_hash = props.hash_visible;
    let follow_tops = tops.clone();
    use_effect(use_reactive!(|(
        follow_count,
        follow_current,
        follow_hash,
    )| {
        if follow_count == 0 {
            return;
        }
        let previous = *previous_count.peek();
        let should_follow = previous == 0 || (follow_count > previous && *at_bottom.peek());
        if should_follow && follow_current.is_none() && follow_hash.is_none() {
            scroll_to_row(
                mounted,
                follow_count - 1,
                &follow_tops,
                total_height,
                *viewport.peek(),
            );
        }
        previous_count.set(follow_count);
    }));

    let navigation_count = count;
    let navigation_current = props.current_match;
    let navigation_hash = props.hash_visible;
    let loading = props.loading;
    let navigation_tops = tops.clone();
    use_effect(use_reactive!(|(
        navigation_count,
        navigation_current,
        navigation_hash,
        loading,
    )| {
        if loading || navigation_count == 0 {
            return;
        }
        if let Some(index) = navigation_current {
            scroll_to_row(
                mounted,
                (index + 3).min(navigation_count - 1),
                &navigation_tops,
                total_height,
                *viewport.peek(),
            );
        } else if let Some(index) = navigation_hash {
            scroll_to_row(
                mounted,
                (index + 5).min(navigation_count - 1),
                &navigation_tops,
                total_height,
                *viewport.peek(),
            );
        }
    }));

    let matches_for_highlight = if props
        .search_query
        .as_deref()
        .is_some_and(|query| !query.is_empty())
    {
        Some(props.visible_matches.clone())
    } else {
        None
    };
    let show_scroll_buttons = count > 1 && total_height > viewport();
    let scroll_class = if props.display.wrap {
        "airflow-logs__code airflow-logs__code--wrap"
    } else {
        "airflow-logs__code"
    };

    rsx! {
        div { class: "airflow-logs__content",
            ErrorAlert { error: props.error }
            div {
                class: "airflow-logs__progress",
                "data-loading": props.loading,
                "aria-hidden": "true",
            }
            div {
                class: "airflow-logs__scroll",
                "data-testid": "virtual-scroll-container",
                onmounted: mount,
                onresize: resize,
                onscroll: scroll,
                code {
                    class: "{scroll_class}",
                    "data-testid": "virtualized-list",
                    div {
                        class: "airflow-logs__rows",
                        style: "height: {total_height}px;",
                        for visible_index in start..end {
                            {
                                let item = props.visible.items[visible_index];
                                let entry = props.entries[item.entry_index].clone();
                                let original_index = item.entry_index;
                                let group_level = entry.group.map(|group| group.level).unwrap_or(0);
                                let is_header = entry.group.is_some_and(|group| group.kind == LogGroupKind::Header);
                                let indent = match entry.group {
                                    Some(_) if is_header => group_level * 4,
                                    Some(_) => group_level * 4 + 4,
                                    None => 0,
                                };
                                let color = highlight_color(
                                    props.current_match,
                                    props.hash_visible,
                                    visible_index,
                                    matches_for_highlight.as_ref(),
                                );
                                let color_class = match color {
                                    HighlightColor::Current => " airflow-logs__row--current",
                                    HighlightColor::Match => " airflow-logs__row--match",
                                    HighlightColor::Hash => " airflow-logs__row--hash",
                                    HighlightColor::Transparent => "",
                                };
                                let row_class = if is_header {
                                    format!("airflow-logs__row airflow-logs__row--header{color_class}")
                                } else {
                                    format!("airflow-logs__row{color_class}")
                                };
                                let width = if props.display.wrap { "100%" } else { "max-content" };
                                let top = tops[visible_index];
                                let testid = if is_header {
                                    format!("group-header-{visible_index}")
                                } else {
                                    format!("virtualized-item-{visible_index}")
                                };
                                let query = props.search_query.clone().unwrap_or_default();
                                let group_id = entry.group.map(|group| group.id);
                                let expanded = group_id.is_some_and(|id| props.expanded_groups.contains(&id));
                                rsx! {
                                    div {
                                        key: "{visible_index}",
                                        class: row_class,
                                        "data-index": visible_index,
                                        "data-original-index": original_index,
                                        "data-testid": "{testid}",
                                        style: "top: {top}px; padding-inline-start: {indent}px; width: {width};",
                                        onclick: move |_| {
                                            if let (true, Some(group_id)) = (is_header, group_id) {
                                                props.on_toggle_group.call(group_id);
                                            }
                                        },
                                        if is_header {
                                            span {
                                                class: "airflow-logs__group",
                                                "data-testid": "summary-{entry.text}",
                                                span { class: "airflow-logs__group-marker", "{group_header_marker(expanded)}" }
                                                " "
                                                if !query.is_empty() {
                                                    HighlightedText {
                                                        text: entry.text.clone(),
                                                        query: query.clone(),
                                                    }
                                                } else {
                                                    "{entry.text}"
                                                }
                                            }
                                        } else {
                                            {
                                                match &entry.payload {
                                                    LogPayload::GroupHeader(name) => rsx! { "{name}" },
                                                    LogPayload::TaskIdentity(fields) => rsx! {
                                                        TaskIdentityRow {
                                                            fields: fields.clone(),
                                                            label: props.labels.task_identity.clone(),
                                                        }
                                                    },
                                                    LogPayload::Structured(_) => rsx! {
                                                        StructuredRow {
                                                            entry: entry.clone(),
                                                            display: props.display.clone(),
                                                            timezone: props.timezone.clone(),
                                                            line_link: props.line_link.clone(),
                                                            labels: props.labels.clone(),
                                                        }
                                                    },
                                                    LogPayload::Text(text) => {
                                                        let text = text.clone();
                                                        rsx! {
                                                            if !query.is_empty() && matches_for_highlight.as_ref().is_some_and(|matches| matches.contains(&visible_index)) {
                                                                HighlightedText { text: crate::logs::ansi::ansi_to_text(&text), query }
                                                            } else {
                                                                AnsiLine { text, linkify: true }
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
            /* shortcut: the reference scroll box ends 2 px above this flex column's bottom. */
            div { class: "airflow-logs__end-gap" }
            if show_scroll_buttons {
                IconButton {
                    label: props.labels.scroll_top.clone(),
                    class: "airflow-logs__scroll-button airflow-logs__scroll-button--top",
                    onclick: {
                        let tops = tops.clone();
                        move |_| {
                            scroll_to_row(mounted, 0, &tops, total_height, *viewport.peek())
                        }
                    },
                    {icons::chevron_up(14)}
                }
                IconButton {
                    label: props.labels.scroll_bottom.clone(),
                    class: "airflow-logs__scroll-button airflow-logs__scroll-button--bottom",
                    onclick: {
                        let tops = tops.clone();
                        move |_| {
                            scroll_to_row(
                                mounted,
                                count.saturating_sub(1),
                                &tops,
                                total_height,
                                *viewport.peek(),
                            )
                        }
                    },
                    {icons::chevron_down(14)}
                }
            }
        }
    }
}

fn row_height(entry: &ParsedLogEntry) -> f64 {
    if entry
        .group
        .is_some_and(|group| group.kind == LogGroupKind::Header)
    {
        GROUP_HEADER_HEIGHT
    } else {
        ROW_HEIGHT
    }
}

fn bottom_offset(total_height: f64, viewport: f64) -> f64 {
    (total_height - viewport).max(0.0)
}

fn scroll_to_row(
    mounted: Signal<Option<Rc<MountedData>>>,
    row: usize,
    tops: &[f64],
    total_height: f64,
    viewport: f64,
) {
    let target = tops
        .get(row)
        .copied()
        .unwrap_or(0.0)
        .min(bottom_offset(total_height, viewport));
    let Some(data) = mounted.peek().as_ref().cloned() else {
        return;
    };
    spawn(async move {
        let _ = data
            .scroll(PixelsVector2D::new(0.0, target), ScrollBehavior::Instant)
            .await;
    });
}
