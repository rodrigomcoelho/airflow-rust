//! Inline Feather-style icons for the log toolbar.
//!
//! Upstream imports Material icons from `react-icons/md`; the kit does not
//! expose its icon sprite publicly yet, so these local 24 px paths stand in
//! until FND-02 exports the shared set. They keep the same box, stroke and
//! currentColor contract as the shell icons.

use dioxus::prelude::*;

fn svg(size: u32, children: Element) -> Element {
    let size = format!("{size}px");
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
            {children}
        }
    }
}

pub(crate) fn settings(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "3" }
            path { d: "M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1 0 2.83 2 2 0 0 1-2.83 0l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-2 2 2 2 0 0 1-2-2v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83 0 2 2 0 0 1 0-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1-2-2 2 2 0 0 1 2-2h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 0-2.83 2 2 0 0 1 2.83 0l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 2-2 2 2 0 0 1 2 2v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 0 2 2 0 0 1 0 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 2 2 2 2 0 0 1-2 2h-.09a1.65 1.65 0 0 0-1.51 1z" }
        },
    )
}

pub(crate) fn wrap(size: u32) -> Element {
    svg(
        size,
        rsx! {
            line { x1: "21", y1: "6", x2: "3", y2: "6" }
            line { x1: "21", y1: "12", x2: "3", y2: "12" }
            line { x1: "17", y1: "18", x2: "3", y2: "18" }
        },
    )
}

pub(crate) fn clock(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "10" }
            polyline { points: "12 6 12 12 16 14" }
        },
    )
}

pub(crate) fn label(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z" }
            line { x1: "7", y1: "7", x2: "7.01", y2: "7" }
        },
    )
}

pub(crate) fn expand(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "15 3 21 3 21 9" }
            polyline { points: "9 21 3 21 3 15" }
            line { x1: "21", y1: "3", x2: "14", y2: "10" }
            line { x1: "3", y1: "21", x2: "10", y2: "14" }
        },
    )
}

pub(crate) fn compress(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "4 14 10 14 10 20" }
            polyline { points: "20 10 14 10 14 4" }
            line { x1: "14", y1: "10", x2: "21", y2: "3" }
            line { x1: "3", y1: "21", x2: "10", y2: "14" }
        },
    )
}

pub(crate) fn code(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "16 18 22 12 16 6" }
            polyline { points: "8 6 2 12 8 18" }
        },
    )
}

pub(crate) fn fullscreen(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M8 3H5a2 2 0 0 0-2 2v3m18 0V5a2 2 0 0 0-2-2h-3m0 18h3a2 2 0 0 0 2-2v-3M3 16v3a2 2 0 0 0 2 2h3" }
        },
    )
}

pub(crate) fn download(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4" }
            polyline { points: "7 10 12 15 17 10" }
            line { x1: "12", y1: "15", x2: "12", y2: "3" }
        },
    )
}

pub(crate) fn copy(size: u32) -> Element {
    svg(
        size,
        rsx! {
            rect { x: "9", y: "9", width: "13", height: "13", rx: "2" }
            path { d: "M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" }
        },
    )
}

pub(crate) fn search(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "11", cy: "11", r: "8" }
            line { x1: "21", y1: "21", x2: "16.65", y2: "16.65" }
        },
    )
}

pub(crate) fn chevron_up(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "18 15 12 9 6 15" }
        },
    )
}

pub(crate) fn chevron_down(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "6 9 12 15 18 9" }
        },
    )
}

pub(crate) fn close(size: u32) -> Element {
    svg(
        size,
        rsx! {
            line { x1: "18", y1: "6", x2: "6", y2: "18" }
            line { x1: "6", y1: "6", x2: "18", y2: "18" }
        },
    )
}

pub(crate) fn external_link(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" }
            polyline { points: "15 3 21 3 21 9" }
            line { x1: "10", y1: "14", x2: "21", y2: "3" }
        },
    )
}
