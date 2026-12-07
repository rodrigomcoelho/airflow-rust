//! Inline icons the dashboard section headers and cards use.
//!
//! Ported from react-icons 5.7.0 (`fi`, `pi`, `md`, `bi`, `lu`), the sets the Airflow 3.4.0
//! dashboard imports (`pages/Dashboard/*`, `components/PoolBar.tsx`, `components/StatsCard.tsx`).
//! Line icons keep the Feather attributes; filled Material/Bootstrap icons keep the react-icons
//! defaults (`fill=currentColor`, `stroke-width=0`). The SVG is emitted here instead of the kit
//! sprite because these are page-specific and the kit's `.airflow-icon` forces 16 px.

use dioxus::prelude::*;

fn line(size: &str, children: Element) -> Element {
    rsx! {
        svg {
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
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

fn filled(size: &str, view_box: &str, children: Element) -> Element {
    rsx! {
        svg {
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "{view_box}",
            fill: "currentColor",
            stroke: "currentColor",
            stroke_width: "0",
            {children}
        }
    }
}

pub(crate) fn fi_clipboard(size: &str) -> Element {
    line(
        size,
        rsx! {
            path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
            rect { x: "8", y: "2", width: "8", height: "4", rx: "1", ry: "1" }
        },
    )
}

pub(crate) fn fi_zap(size: &str) -> Element {
    line(
        size,
        rsx! {
            polygon { points: "13 2 3 14 12 14 11 22 21 10 12 10 13 2" }
        },
    )
}

pub(crate) fn fi_calendar(size: &str) -> Element {
    line(
        size,
        rsx! {
            rect { x: "3", y: "4", width: "18", height: "18", rx: "2", ry: "2" }
            line { x1: "16", y1: "2", x2: "16", y2: "6" }
            line { x1: "8", y1: "2", x2: "8", y2: "6" }
            line { x1: "3", y1: "10", x2: "21", y2: "10" }
        },
    )
}

pub(crate) fn fi_bar_chart(size: &str) -> Element {
    line(
        size,
        rsx! {
            line { x1: "12", y1: "20", x2: "12", y2: "10" }
            line { x1: "18", y1: "20", x2: "18", y2: "4" }
            line { x1: "6", y1: "20", x2: "6", y2: "16" }
        },
    )
}

pub(crate) fn fi_database(size: &str) -> Element {
    line(
        size,
        rsx! {
            ellipse { cx: "12", cy: "5", rx: "9", ry: "3" }
            path { d: "M21 12c0 1.66-4 3-9 3s-9-1.34-9-3" }
            path { d: "M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5" }
        },
    )
}

pub(crate) fn fi_chevron_right(size: &str) -> Element {
    line(
        size,
        rsx! {
            polyline { points: "9 18 15 12 9 6" }
        },
    )
}

pub(crate) fn fi_chevron_left(size: &str) -> Element {
    line(
        size,
        rsx! {
            polyline { points: "15 18 9 12 15 6" }
        },
    )
}

pub(crate) fn md_health(size: &str) -> Element {
    filled(
        size,
        "0 0 24 24",
        rsx! {
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: "M10.5 13H8v-3h2.5V7.5h3V10H16v3h-2.5v2.5h-3zM12 2 4 5v6.09c0 5.05 3.41 9.76 8 10.91 4.59-1.15 8-5.86 8-10.91V5zm6 9.09c0 4-2.55 7.7-6 8.83-3.45-1.13-6-4.82-6-8.83v-4.7l6-2.25 6 2.25z" }
        },
    )
}

pub(crate) fn md_star_outline(size: &str) -> Element {
    filled(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "m22 9.24-7.19-.62L12 2 9.19 8.63 2 9.24l5.46 4.73L5.82 21 12 17.27 18.18 21l-1.63-7.03zM12 15.4l-3.76 2.27 1-4.28-3.32-2.88 4.38-.38L12 6.1l1.71 4.04 4.38.38-3.32 2.88 1 4.28z" }
        },
    )
}

pub(crate) fn bi_target_lock(size: &str) -> Element {
    filled(
        size,
        "0 0 24 24",
        rsx! {
            circle { cx: "12", cy: "12", r: "3" }
            path { d: "M13 4.069V2h-2v2.069A8.008 8.008 0 0 0 4.069 11H2v2h2.069A8.007 8.007 0 0 0 11 19.931V22h2v-2.069A8.007 8.007 0 0 0 19.931 13H22v-2h-2.069A8.008 8.008 0 0 0 13 4.069zM12 18c-3.309 0-6-2.691-6-6s2.691-6 6-6 6 2.691 6 6-2.691 6-6 6z" }
        },
    )
}

pub(crate) fn pi_books(size: &str) -> Element {
    filled(
        size,
        "0 0 256 256",
        rsx! {
            path { d: "M231.65,194.55,198.46,36.75a16,16,0,0,0-19-12.39L132.65,34.42a16.08,16.08,0,0,0-12.3,19l33.19,157.8A16,16,0,0,0,169.16,224a16.25,16.25,0,0,0,3.38-.36l46.81-10.06A16.09,16.09,0,0,0,231.65,194.55ZM136,50.15c0-.06,0-.09,0-.09l46.8-10,3.33,15.87L139.33,66Zm6.62,31.47,46.82-10.05,3.34,15.9L146,97.53Zm6.64,31.57,46.82-10.06,13.3,63.24-46.82,10.06ZM216,197.94l-46.8,10-3.33-15.87L212.67,182,216,197.85C216,197.91,216,197.94,216,197.94ZM104,32H56A16,16,0,0,0,40,48V208a16,16,0,0,0,16,16h48a16,16,0,0,0,16-16V48A16,16,0,0,0,104,32ZM56,48h48V64H56Zm0,32h48v96H56Zm48,128H56V192h48v16Z" }
        },
    )
}

pub(crate) fn md_task(size: &str) -> Element {
    filled(
        size,
        "0 0 24 24",
        rsx! {
            path { fill: "none", d: "M0 0h24v24H0z" }
            path { d: "M14 2H6c-1.1 0-1.99.9-1.99 2L4 20c0 1.1.89 2 1.99 2H18c1.1 0 2-.9 2-2V8zm4 18H6V4h7v5h5zm-9.18-6.95L7.4 14.46 10.94 18l5.66-5.66-1.41-1.41-4.24 4.24z" }
        },
    )
}

pub(crate) fn lu_plug(size: &str) -> Element {
    line(
        size,
        rsx! {
            path { d: "M12 22v-5" }
            path { d: "M9 8V2" }
            path { d: "M15 8V2" }
            path { d: "M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z" }
        },
    )
}

pub(crate) fn lu_file_warning(size: &str) -> Element {
    line(
        size,
        rsx! {
            path { d: "M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V7Z" }
            path { d: "M12 9v4" }
            path { d: "M12 17h.01" }
        },
    )
}

pub(crate) fn lu_user_round_pen(size: &str) -> Element {
    line(
        size,
        rsx! {
            path { d: "M2 21a8 8 0 0 1 10.821-7.487" }
            path { d: "M21.378 16.626a1 1 0 0 0-3.004-3.004l-4.01 4.012a2 2 0 0 0-.506.854l-.837 2.87a.5.5 0 0 0 .62.62l2.87-.837a2 2 0 0 0 .854-.506z" }
            circle { cx: "10", cy: "8", r: "5" }
        },
    )
}
