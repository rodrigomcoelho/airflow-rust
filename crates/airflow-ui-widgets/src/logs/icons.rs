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

/// A Material Icon glyph: solid fill, no stroke.
fn filled(size: u32, children: Element) -> Element {
    let size = format!("{size}px");
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 24 24",
            fill: "currentColor",
            {children}
        }
    }
}

pub(crate) fn settings(size: u32) -> Element {
    filled(
        size,
        rsx! {
            path { d: "M19.14,12.94c0.04-0.3,0.06-0.61,0.06-0.94c0-0.32-0.02-0.64-0.07-0.94l2.03-1.58c0.18-0.14,0.23-0.41,0.12-0.61 l-1.92-3.32c-0.12-0.22-0.37-0.29-0.59-0.22l-2.39,0.96c-0.5-0.38-1.03-0.7-1.62-0.94L14.4,2.81c-0.04-0.24-0.24-0.41-0.48-0.41 h-3.84c-0.24,0-0.43,0.17-0.47,0.41L9.25,5.35C8.66,5.59,8.12,5.92,7.63,6.29L5.24,5.33c-0.22-0.08-0.47,0-0.59,0.22L2.74,8.87 C2.62,9.08,2.66,9.34,2.86,9.48l2.03,1.58C4.84,11.36,4.8,11.69,4.8,12s0.02,0.64,0.07,0.94l-2.03,1.58 c-0.18,0.14-0.23,0.41-0.12,0.61l1.92,3.32c0.12,0.22,0.37,0.29,0.59,0.22l2.39-0.96c0.5,0.38,1.03,0.7,1.62,0.94l0.36,2.54 c0.05,0.24,0.24,0.41,0.48,0.41h3.84c0.24,0,0.44-0.17,0.47-0.41l0.36-2.54c0.59-0.24,1.13-0.56,1.62-0.94l2.39,0.96 c0.22,0.08,0.47,0,0.59-0.22l1.92-3.32c0.12-0.22,0.07-0.47-0.12-0.61L19.14,12.94z M12,15.6c-1.98,0-3.6-1.62-3.6-3.6 s1.62-3.6,3.6-3.6s3.6,1.62,3.6,3.6S13.98,15.6,12,15.6z" }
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
    filled(
        size,
        rsx! {
            polygon { points: "21,11 21,3 13,3 16.29,6.29 6.29,16.29 3,13 3,21 11,21 7.71,17.71 17.71,7.71" }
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

pub(crate) fn download(size: u32) -> Element {
    filled(
        size,
        rsx! {
            path { d: "M18,15v3H6v-3H4v3c0,1.1,0.9,2,2,2h12c1.1,0,2-0.9,2-2v-3H18z M17,11l-1.41-1.41L13,12.17V4h-2v8.17L8.41,9.59L7,11l5,5 L17,11z" }
        },
    )
}

pub(crate) fn clipboard(size: u32) -> Element {
    svg(
        size,
        rsx! {
            rect { x: "8", y: "2", width: "8", height: "4", rx: "1" }
            path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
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
