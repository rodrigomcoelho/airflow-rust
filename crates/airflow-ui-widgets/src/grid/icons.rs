//! Local react-icons stand-ins for the six glyphs the grid uses.
//!
//! TODO(FND-02/FND-08): move these into `airflow-ui-kit::icons_gen` when the kit owner adds the
//! remaining `fi`/`lu` glyphs; the path data is unchanged from react-icons 5.7.0 (`fi`/`lu`), the
//! same source as the kit icons.

use dioxus::prelude::*;

fn icon(size: Option<u32>, body: Element) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            {body}
        }
    }
}

pub(crate) fn chevron_up(size: Option<u32>) -> Element {
    icon(
        size,
        rsx! {
            polyline { points: "18 15 12 9 6 15" }
        },
    )
}

pub(crate) fn chevron_left(size: Option<u32>) -> Element {
    icon(
        size,
        rsx! {
            polyline { points: "15 18 9 12 15 6" }
        },
    )
}

pub(crate) fn chevron_right(size: Option<u32>) -> Element {
    icon(
        size,
        rsx! {
            polyline { points: "9 18 15 12 9 6" }
        },
    )
}

pub(crate) fn chevrons_right(size: Option<u32>) -> Element {
    icon(
        size,
        rsx! {
            polyline { points: "13 17 18 12 13 7" }
            polyline { points: "6 17 11 12 6 7" }
        },
    )
}

pub(crate) fn git_commit(size: Option<u32>) -> Element {
    icon(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "4" }
            line { x1: "1.05", y1: "12", x2: "7", y2: "12" }
            line { x1: "17.01", y1: "12", x2: "22.96", y2: "12" }
        },
    )
}

pub(crate) fn info(size: Option<u32>) -> Element {
    icon(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "10" }
            path { d: "M12 16v-4" }
            path { d: "M12 8h.01" }
        },
    )
}

pub(crate) fn setup_arrow(size: Option<u32>, teardown: bool) -> Element {
    let points = if teardown {
        "7 7 17 17 17 7"
    } else {
        "7 17 17 7 7 7"
    };
    icon(
        size,
        rsx! {
            polyline { points }
        },
    )
}

/// `MdLoop` from react-icons/md, the glyph `TaskName.tsx` puts after a loop group.
pub(crate) fn loop_icon(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 24 24",
            fill: "currentColor",
            path {
                d: "M12 4V1L8 5l4 4V6c3.31 0 6 2.69 6 6 0 1.01-.25 1.97-.7 2.8l1.46 1.46C19.54 15.03 20 13.57 20 12c0-4.42-3.58-8-8-8zm0 14c-3.31 0-6-2.69-6-6 0-1.01.25-1.97.7-2.8L5.24 7.74C4.46 8.97 4 10.43 4 12c0 4.42 3.58 8 8 8v3l4-4-4-4v3z",
            }
        }
    }
}
