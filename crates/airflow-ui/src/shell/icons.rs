//! Inline SVG icons for the shell.
//!
//! The Feather 2 paths match react-icons 5.7.0, which is what Airflow 3.4.0 imports in
//! `layouts/Nav/*.tsx` (MIT, see `airflow-ui-kit/NOTICE`). [`dag_icon`] and [`airflow_pin`] are
//! ported unchanged from `src/assets/DagIcon.tsx` and `src/assets/AirflowPin.tsx` (Apache-2.0).
//!
//! TODO(FND-02): replace these local paths with the generated icon sprite when the theme unit
//! exposes the icons it already carries for the cells.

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

pub(crate) fn fi_grid(size: u32) -> Element {
    svg(
        size,
        rsx! {
            rect { x: "3", y: "3", width: "7", height: "7" }
            rect { x: "14", y: "3", width: "7", height: "7" }
            rect { x: "14", y: "14", width: "7", height: "7" }
            rect { x: "3", y: "14", width: "7", height: "7" }
        },
    )
}

pub(crate) fn fi_database(size: u32) -> Element {
    svg(
        size,
        rsx! {
            ellipse { cx: "12", cy: "5", rx: "9", ry: "3" }
            path { d: "M21 12c0 1.66-4 3-9 3s-9-1.34-9-3" }
            path { d: "M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5" }
        },
    )
}

pub(crate) fn fi_globe(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "10" }
            line { x1: "2", y1: "12", x2: "22", y2: "12" }
            path { d: "M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1-4-10 15.3 15.3 0 0 1 4-10z" }
        },
    )
}

pub(crate) fn fi_settings(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "3" }
            path { d: "M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1 0 2.83 2 2 0 0 1-2.83 0l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-2 2 2 2 0 0 1-2-2v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83 0 2 2 0 0 1 0-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1-2-2 2 2 0 0 1 2-2h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 0-2.83 2 2 0 0 1 2.83 0l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 2-2 2 2 0 0 1 2 2v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 0 2 2 0 0 1 0 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 2 2 2 2 0 0 1-2 2h-.09a1.65 1.65 0 0 0-1.51 1z" }
        },
    )
}

pub(crate) fn fi_lock(size: u32) -> Element {
    svg(
        size,
        rsx! {
            rect { x: "3", y: "11", width: "18", height: "11", rx: "2", ry: "2" }
            path { d: "M7 11V7a5 5 0 0 1 10 0v4" }
        },
    )
}

pub(crate) fn fi_book_open(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M2 3h6a4 4 0 0 1 4 4v14a3 3 0 0 0-3-3H2z" }
            path { d: "M22 3h-6a4 4 0 0 0-4 4v14a3 3 0 0 1 3-3h7z" }
        },
    )
}

pub(crate) fn fi_clock(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "10" }
            polyline { points: "12 6 12 12 16 14" }
        },
    )
}

pub(crate) fn fi_user(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2" }
            circle { cx: "12", cy: "7", r: "4" }
        },
    )
}

pub(crate) fn fi_sun(size: u32) -> Element {
    svg(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "5" }
            line { x1: "12", y1: "1", x2: "12", y2: "3" }
            line { x1: "12", y1: "21", x2: "12", y2: "23" }
            line { x1: "4.22", y1: "4.22", x2: "5.64", y2: "5.64" }
            line { x1: "18.36", y1: "18.36", x2: "19.78", y2: "19.78" }
            line { x1: "1", y1: "12", x2: "3", y2: "12" }
            line { x1: "21", y1: "12", x2: "23", y2: "12" }
            line { x1: "4.22", y1: "19.78", x2: "5.64", y2: "18.36" }
            line { x1: "18.36", y1: "5.64", x2: "19.78", y2: "4.22" }
        },
    )
}

pub(crate) fn fi_moon(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z" }
        },
    )
}

pub(crate) fn fi_monitor(size: u32) -> Element {
    svg(
        size,
        rsx! {
            rect { x: "2", y: "3", width: "20", height: "14", rx: "2", ry: "2" }
            line { x1: "8", y1: "21", x2: "16", y2: "21" }
            line { x1: "12", y1: "17", x2: "12", y2: "21" }
        },
    )
}

pub(crate) fn fi_eye(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z" }
            circle { cx: "12", cy: "12", r: "3" }
        },
    )
}

pub(crate) fn fi_chevron_right(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "9 18 15 12 9 6" }
        },
    )
}

pub(crate) fn fi_chevron_left(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "15 18 9 12 15 6" }
        },
    )
}

pub(crate) fn fi_key(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M21 2l-2 2m-7.61 7.61a5.5 5.5 0 1 1-7.778 7.778 5.5 5.5 0 0 1 7.777-7.777zm0 0L15.5 7.5m0 0l3 3L22 7l-3-3m-3.5 3.5L19 4" }
        },
    )
}

pub(crate) fn fi_log_out(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4" }
            polyline { points: "16 17 21 12 16 7" }
            line { x1: "21", y1: "12", x2: "9", y2: "12" }
        },
    )
}

pub(crate) fn fi_external_link(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" }
            polyline { points: "15 3 21 3 21 9" }
            line { x1: "10", y1: "14", x2: "21", y2: "3" }
        },
    )
}

pub(crate) fn fi_alert_triangle(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z" }
            line { x1: "12", y1: "9", x2: "12", y2: "13" }
            line { x1: "12", y1: "17", x2: "12.01", y2: "17" }
        },
    )
}

pub(crate) fn fi_check(size: u32) -> Element {
    svg(
        size,
        rsx! {
            polyline { points: "20 6 9 17 4 12" }
        },
    )
}

pub(crate) fn fi_clipboard(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2" }
            rect { x: "8", y: "2", width: "8", height: "4", rx: "1", ry: "1" }
        },
    )
}

/// `LuPlug` from lucide (ISC), used for plugin menus.
pub(crate) fn lu_plug(size: u32) -> Element {
    svg(
        size,
        rsx! {
            path { d: "M12 22v-5" }
            path { d: "M9 8V2" }
            path { d: "M15 8V2" }
            path { d: "M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z" }
        },
    )
}

/// `DagIcon.tsx`, the custom Dags icon.
pub(crate) fn dag_icon(size: u32) -> Element {
    let size = format!("{size}px");
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 30 30",
            fill: "none",
            circle {
                cx: "24.6667",
                cy: "7.33331",
                r: "4",
                stroke: "currentColor",
                stroke_width: "2",
                stroke_linecap: "round",
                stroke_linejoin: "round",
            }
            path {
                fill: "currentColor",
                fill_rule: "evenodd",
                clip_rule: "evenodd",
                d: "M7.66667 8C7.66667 7.44772 8.11439 7 8.66667 7C9.21896 7 9.66667 7.44772 9.66667 8L9.66667 20.6667C9.66667 21.2121 9.81375 21.6891 10.0194 21.9976C10.2247 22.3055 10.399 22.3333 10.4444 22.3333L15.7667 22.3333C16.23 20.0511 18.2477 18.3333 20.6667 18.3333C23.4281 18.3333 25.6667 20.5719 25.6667 23.3333C25.6667 26.0948 23.4281 28.3333 20.6667 28.3333C18.2477 28.3333 16.23 26.6156 15.7667 24.3333L10.4444 24.3333C9.54693 24.3333 8.81681 23.7992 8.35532 23.107C7.89419 22.4153 7.66667 21.5357 7.66667 20.6667L7.66667 8ZM17.6667 23.3333C17.6667 21.6765 19.0098 20.3333 20.6667 20.3333C22.3235 20.3333 23.6667 21.6765 23.6667 23.3333C23.6667 24.9902 22.3235 26.3333 20.6667 26.3333C19.0098 26.3333 17.6667 24.9902 17.6667 23.3333Z",
            }
            path {
                d: "M20.6667 7.33331L4.66667 7.33331",
                stroke: "currentColor",
                stroke_width: "2",
                stroke_linecap: "round",
                stroke_linejoin: "round",
            }
        }
    }
}

/// `AirflowPin.tsx`, the default logo.
pub(crate) fn airflow_pin(size: u32) -> Element {
    let size = format!("{size}px");
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 35 35",
            fill: "none",
            g {
                path {
                    fill: "#017cee",
                    d: "M0.861099 35.3873L17.7729 18.0515C17.8788 17.9429 17.8991 17.775 17.8108 17.6516C16.782 16.2156 14.8848 15.9667 14.1814 15.002C12.0981 12.1441 11.5695 10.5266 10.6743 10.6269C10.6117 10.6339 10.556 10.6676 10.512 10.7126L4.4026 16.9752C0.887961 20.5779 0.383943 28.5103 0.291509 35.1524C0.287333 35.4525 0.651482 35.6021 0.861099 35.3873Z",
                }
                path {
                    fill: "#00ad46",
                    d: "M35.4734 34.9588L18.1375 18.047C18.0289 17.941 17.861 17.9207 17.7377 18.0091C16.3017 19.0378 16.0528 20.9351 15.088 21.6384C12.2302 23.7217 10.6126 24.2504 10.7129 25.1456C10.72 25.2082 10.7536 25.2639 10.7987 25.3077L17.0613 31.4172C20.664 34.9319 28.5964 35.4359 35.2385 35.5282C35.5386 35.5326 35.6882 35.1684 35.4734 34.9588Z",
                }
                path {
                    fill: "#04d659",
                    fill_rule: "evenodd",
                    clip_rule: "evenodd",
                    d: "M17.0612 31.4173C15.0932 29.4975 14.1801 25.6994 17.953 17.8671C11.8213 20.6074 9.67257 24.2094 10.7296 25.2407L17.0612 31.4173Z",
                }
                path {
                    fill: "#00c7d4",
                    d: "M35.0445 0.346896L18.1327 17.6827C18.0268 17.7913 18.0065 17.9592 18.0948 18.0825C19.1236 19.5186 21.0209 19.7674 21.724 20.7322C23.8075 23.59 24.3362 25.2075 25.2313 25.1074C25.2938 25.1004 25.3496 25.0666 25.3936 25.0216L31.5029 18.759C35.0177 15.1562 35.5217 7.22392 35.6141 0.58175C35.6182 0.281597 35.2541 0.132024 35.0445 0.346896Z",
                }
                path {
                    fill: "#11e1ee",
                    fill_rule: "evenodd",
                    clip_rule: "evenodd",
                    d: "M31.5031 18.759C29.5832 20.7269 25.7851 21.6401 17.9528 17.8671C20.693 23.9988 24.2951 26.1477 25.3263 25.0905L31.5031 18.759Z",
                }
                path {
                    fill: "#e43921",
                    d: "M0.432658 0.775339L17.7685 17.6871C17.8771 17.793 18.045 17.8134 18.1683 17.725C19.6043 16.6963 19.8532 14.799 20.8179 14.0957C23.6759 12.0123 25.2934 11.4837 25.193 10.5885C25.186 10.526 25.1523 10.4702 25.1074 10.4263L18.8447 4.31685C15.242 0.802203 7.30967 0.298184 0.667512 0.205751C0.367359 0.201573 0.217786 0.565722 0.432658 0.775339Z",
                }
                path {
                    fill: "#ff7557",
                    fill_rule: "evenodd",
                    clip_rule: "evenodd",
                    d: "M18.8446 4.31675C20.8125 6.23662 21.7257 10.0346 17.9528 17.8669C24.0844 15.1267 26.2333 11.5246 25.1761 10.4934L18.8446 4.31675Z",
                }
                path {
                    fill: "#0cb6ff",
                    fill_rule: "evenodd",
                    clip_rule: "evenodd",
                    d: "M4.4028 16.9752C6.32267 15.0072 10.1207 14.0942 17.953 17.867C15.2128 11.7354 11.6107 9.58661 10.5795 10.6437L4.4028 16.9752Z",
                }
                path {
                    fill: "#4a4848",
                    d: "M17.9649 18.6209C18.3825 18.6157 18.7169 18.273 18.7117 17.8553C18.7065 17.4377 18.3638 17.1034 17.9462 17.1085C17.5285 17.1137 17.1942 17.4564 17.1994 17.8741C17.2045 18.2917 17.5473 18.626 17.9649 18.6209Z",
                }
            }
        }
    }
}
