//! Inline SVG icon bodies ported from react-icons 5.7.0.
//!
//! Only the icons Airflow 3.4.0 renders are included. Each function mirrors the
//! `GenIcon` object of the matching react-icons module: the SVG attributes and
//! child elements are the upstream path data, unchanged. See `NOTICE` in this
//! crate for the icon-set licenses.
//!
//! Source: react-icons 5.7.0 (`fi`, `lu`, `pi`, `hi`, `md`, `ri` sets).

use dioxus::prelude::*;

pub(crate) fn fiwatch(size: Option<u32>) -> Element {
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
            circle {
                cx: "12",
                cy: "12",
                r: "7",
            }
            polyline {
                points: "12 9 12 12 13.5 13.5",
            }
            path {
                d: "M16.51 17.35l-.35 3.83a2 2 0 0 1-2 1.82H9.83a2 2 0 0 1-2-1.82l-.35-3.83m.01-10.7l.35-3.83A2 2 0 0 1 9.83 1h4.35a2 2 0 0 1 2 1.82l.35 3.83",
            }
        }
    }
}

pub(crate) fn fix(size: Option<u32>) -> Element {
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
            line {
                x1: "18",
                y1: "6",
                x2: "6",
                y2: "18",
            }
            line {
                x1: "6",
                y1: "6",
                x2: "18",
                y2: "18",
            }
        }
    }
}

pub(crate) fn fislash(size: Option<u32>) -> Element {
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
            circle {
                cx: "12",
                cy: "12",
                r: "10",
            }
            line {
                x1: "4.93",
                y1: "4.93",
                x2: "19.07",
                y2: "19.07",
            }
        }
    }
}

pub(crate) fn firepeat(size: Option<u32>) -> Element {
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
            polyline {
                points: "17 1 21 5 17 9",
            }
            path {
                d: "M3 11V9a4 4 0 0 1 4-4h14",
            }
            polyline {
                points: "7 23 3 19 7 15",
            }
            path {
                d: "M21 13v2a4 4 0 0 1-4 4H3",
            }
        }
    }
}

pub(crate) fn fiactivity(size: Option<u32>) -> Element {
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
            polyline {
                points: "22 12 18 12 15 21 9 3 6 12 2 12",
            }
        }
    }
}

pub(crate) fn ficalendar(size: Option<u32>) -> Element {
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
            rect {
                x: "3",
                y: "4",
                width: "18",
                height: "18",
                rx: "2",
                ry: "2",
            }
            line {
                x1: "16",
                y1: "2",
                x2: "16",
                y2: "6",
            }
            line {
                x1: "8",
                y1: "2",
                x2: "8",
                y2: "6",
            }
            line {
                x1: "3",
                y1: "10",
                x2: "21",
                y2: "10",
            }
        }
    }
}

pub(crate) fn fiskipforward(size: Option<u32>) -> Element {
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
            polygon {
                points: "5 4 15 12 5 20 5 4",
            }
            line {
                x1: "19",
                y1: "5",
                x2: "19",
                y2: "19",
            }
        }
    }
}

pub(crate) fn luuserroundpen(size: Option<u32>) -> Element {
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
            path {
                d: "M2 21a8 8 0 0 1 10.821-7.487",
            }
            path {
                d: "M21.378 16.626a1 1 0 0 0-3.004-3.004l-4.01 4.012a2 2 0 0 0-.506.854l-.837 2.87a.5.5 0 0 0 .62.62l2.87-.837a2 2 0 0 0 .854-.506z",
            }
            circle {
                cx: "10",
                cy: "8",
                r: "5",
            }
        }
    }
}

pub(crate) fn lucheck(size: Option<u32>) -> Element {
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
            path {
                d: "M20 6 9 17l-5-5",
            }
        }
    }
}

pub(crate) fn lucalendarsync(size: Option<u32>) -> Element {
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
            path {
                d: "M11 10v4h4",
            }
            path {
                d: "m11 14 1.535-1.605a5 5 0 0 1 8 1.5",
            }
            path {
                d: "M16 2v4",
            }
            path {
                d: "m21 18-1.535 1.605a5 5 0 0 1-8-1.5",
            }
            path {
                d: "M21 22v-4h-4",
            }
            path {
                d: "M21 8.5V6a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h4.3",
            }
            path {
                d: "M3 10h4",
            }
            path {
                d: "M8 2v4",
            }
        }
    }
}

pub(crate) fn luredo2(size: Option<u32>) -> Element {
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
            path {
                d: "m15 14 5-5-5-5",
            }
            path {
                d: "M20 9H9.5A5.5 5.5 0 0 0 4 14.5A5.5 5.5 0 0 0 9.5 20H13",
            }
        }
    }
}

pub(crate) fn lucirclefadingarrowup(size: Option<u32>) -> Element {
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
            path {
                d: "M12 2a10 10 0 0 1 7.38 16.75",
            }
            path {
                d: "m16 12-4-4-4 4",
            }
            path {
                d: "M12 16V8",
            }
            path {
                d: "M2.5 8.875a10 10 0 0 0-.5 3",
            }
            path {
                d: "M2.83 16a10 10 0 0 0 2.43 3.4",
            }
            path {
                d: "M4.636 5.235a10 10 0 0 1 .891-.857",
            }
            path {
                d: "M8.644 21.42a10 10 0 0 0 7.631-.38",
            }
        }
    }
}

pub(crate) fn lucircledashed(size: Option<u32>) -> Element {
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
            path {
                d: "M10.1 2.182a10 10 0 0 1 3.8 0",
            }
            path {
                d: "M13.9 21.818a10 10 0 0 1-3.8 0",
            }
            path {
                d: "M17.609 3.721a10 10 0 0 1 2.69 2.7",
            }
            path {
                d: "M2.182 13.9a10 10 0 0 1 0-3.8",
            }
            path {
                d: "M20.279 17.609a10 10 0 0 1-2.7 2.69",
            }
            path {
                d: "M21.818 10.1a10 10 0 0 1 0 3.8",
            }
            path {
                d: "M3.721 6.391a10 10 0 0 1 2.7-2.69",
            }
            path {
                d: "M6.391 20.279a10 10 0 0 1-2.69-2.7",
            }
        }
    }
}

pub(crate) fn piqueue(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 256 256",
            fill: "currentColor",
            path {
                d: "M32,64a8,8,0,0,1,8-8H216a8,8,0,0,1,0,16H40A8,8,0,0,1,32,64Zm104,56H40a8,8,0,0,0,0,16h96a8,8,0,0,0,0-16Zm0,64H40a8,8,0,0,0,0,16h96a8,8,0,0,0,0-16Zm112-24a8,8,0,0,1-3.76,6.78l-64,40A8,8,0,0,1,168,200V120a8,8,0,0,1,12.24-6.78l64,40A8,8,0,0,1,248,160Zm-23.09,0L184,134.43v51.14Z",
            }
        }
    }
}

pub(crate) fn hidatabase(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 20 20",
            fill: "currentColor",
            path {
                d: "M3 12v3c0 1.657 3.134 3 7 3s7-1.343 7-3v-3c0 1.657-3.134 3-7 3s-7-1.343-7-3z",
            }
            path {
                d: "M3 7v3c0 1.657 3.134 3 7 3s7-1.343 7-3V7c0 1.657-3.134 3-7 3S3 8.657 3 7z",
            }
            path {
                d: "M17 5c0 1.657-3.134 3-7 3S3 6.657 3 5s3.134-3 7-3 7 1.343 7 3z",
            }
        }
    }
}

pub(crate) fn hilightningbolt(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 20 20",
            fill: "currentColor",
            path {
                fill_rule: "evenodd",
                d: "M11.3 1.046A1 1 0 0112 2v5h4a1 1 0 01.82 1.573l-7 10A1 1 0 018 18v-5H4a1 1 0 01-.82-1.573l7-10a1 1 0 011.12-.38z",
                clip_rule: "evenodd",
            }
        }
    }
}

pub(crate) fn mdplayarrow(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 24 24",
            path {
                fill: "none",
                d: "M0 0h24v24H0z",
            }
            path {
                d: "M8 5v14l11-7z",
            }
        }
    }
}

pub(crate) fn mdoutlineschedule(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 24 24",
            path {
                fill: "none",
                d: "M0 0h24v24H0z",
            }
            path {
                d: "M11.99 2C6.47 2 2 6.48 2 12s4.47 10 9.99 10C17.52 22 22 17.52 22 12S17.52 2 11.99 2M12 20c-4.42 0-8-3.58-8-8s3.58-8 8-8 8 3.58 8 8-3.58 8-8 8m.5-13H11v6l5.25 3.15.75-1.23-4.5-2.67z",
            }
        }
    }
}

pub(crate) fn riarrowgobackfill(size: Option<u32>) -> Element {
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
                d: "M8 7V11L2 6L8 1V5H13C17.4183 5 21 8.58172 21 13C21 17.4183 17.4183 21 13 21H4V19H13C16.3137 19 19 16.3137 19 13C19 9.68629 16.3137 7 13 7H8Z",
            }
        }
    }
}

// DataTable icons: TanStack sort arrows (`react-icons/ti`), the columns menu
// (`react-icons/lu`), the display toggle (`react-icons/fi`), pagination
// (`react-icons/hi2`) and the row expander (`react-icons/fi`).

pub(crate) fn ti_arrow_sorted_down(size: Option<u32>) -> Element {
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
                d: "M5.8 9.7l6.2 6.3 6.2-6.3c.2-.2.3-.5.3-.7s-.1-.5-.3-.7c-.2-.2-.4-.3-.7-.3h-11c-.3 0-.5.1-.7.3-.2.2-.3.4-.3.7s.1.5.3.7z",
            }
        }
    }
}

pub(crate) fn ti_arrow_sorted_up(size: Option<u32>) -> Element {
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
                d: "M18.2 13.3l-6.2-6.3-6.2 6.3c-.2.2-.3.5-.3.7s.1.5.3.7c.2.2.4.3.7.3h11c.3 0 .5-.1.7-.3.2-.2.3-.5.3-.7s-.1-.5-.3-.7z",
            }
        }
    }
}

pub(crate) fn ti_arrow_unsorted(size: Option<u32>) -> Element {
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
                d: "M18.2 9.3l-6.2-6.3-6.2 6.3c-.2.2-.3.4-.3.7s.1.5.3.7c.2.2.4.3.7.3h11c.3 0 .5-.1.7-.3.2-.2.3-.5.3-.7s-.1-.5-.3-.7zM5.8 14.7l6.2 6.3 6.2-6.3c.2-.2.3-.5.3-.7s-.1-.5-.3-.7c-.2-.2-.4-.3-.7-.3h-11c-.3 0-.5.1-.7.3-.2.2-.3.5-.3.7s.1.5.3.7z",
            }
        }
    }
}

pub(crate) fn lu_columns3(size: Option<u32>) -> Element {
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
            rect {
                width: "18",
                height: "18",
                x: "3",
                y: "3",
                rx: "2",
            }
            path {
                d: "M9 3v18",
            }
            path {
                d: "M15 3v18",
            }
        }
    }
}

pub(crate) fn fi_grid(size: Option<u32>) -> Element {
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
            rect {
                x: "3",
                y: "3",
                width: "7",
                height: "7",
            }
            rect {
                x: "14",
                y: "3",
                width: "7",
                height: "7",
            }
            rect {
                x: "14",
                y: "14",
                width: "7",
                height: "7",
            }
            rect {
                x: "3",
                y: "14",
                width: "7",
                height: "7",
            }
        }
    }
}

pub(crate) fn fi_align_justify(size: Option<u32>) -> Element {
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
            line {
                x1: "21",
                y1: "10",
                x2: "3",
                y2: "10",
            }
            line {
                x1: "21",
                y1: "6",
                x2: "3",
                y2: "6",
            }
            line {
                x1: "21",
                y1: "14",
                x2: "3",
                y2: "14",
            }
            line {
                x1: "21",
                y1: "18",
                x2: "3",
                y2: "18",
            }
        }
    }
}

pub(crate) fn fi_chevron_right(size: Option<u32>) -> Element {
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
            polyline {
                points: "9 18 15 12 9 6",
            }
        }
    }
}

pub(crate) fn fi_chevron_down(size: Option<u32>) -> Element {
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
            polyline {
                points: "6 9 12 15 18 9",
            }
        }
    }
}

pub(crate) fn hi_chevron_left(size: Option<u32>) -> Element {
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
                fill_rule: "evenodd",
                d: "M7.72 12.53a.75.75 0 0 1 0-1.06l7.5-7.5a.75.75 0 1 1 1.06 1.06L9.31 12l6.97 6.97a.75.75 0 1 1-1.06 1.06l-7.5-7.5Z",
                clip_rule: "evenodd",
            }
        }
    }
}

pub(crate) fn hi_chevron_right(size: Option<u32>) -> Element {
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
                fill_rule: "evenodd",
                d: "M16.28 11.47a.75.75 0 0 1 0 1.06l-7.5 7.5a.75.75 0 0 1-1.06-1.06L14.69 12 7.72 5.03a.75.75 0 0 1 1.06-1.06l7.5 7.5Z",
                clip_rule: "evenodd",
            }
        }
    }
}

pub(crate) fn hi_mini_ellipsis_horizontal(size: Option<u32>) -> Element {
    let size = size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"));
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box: "0 0 20 20",
            fill: "currentColor",
            path {
                d: "M3 10a1.5 1.5 0 1 1 3 0 1.5 1.5 0 0 1-3 0ZM8.5 10a1.5 1.5 0 1 1 3 0 1.5 1.5 0 0 1-3 0ZM15.5 8.5a1.5 1.5 0 1 0 0 3 1.5 1.5 0 0 0 0-3Z",
            }
        }
    }
}

// Chakra UI's own icons (`@chakra-ui/react` 3.37 `components/icons.js`),
// used by the Alert, Toast and CloseButton recipes.

pub(crate) fn chakra_warning(size: Option<u32>) -> Element {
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
            stroke: "currentColor",
            stroke_width: "0",
            path {
                d: "M12 22C6.47715 22 2 17.5228 2 12C2 6.47715 6.47715 2 12 2C17.5228 2 22 6.47715 22 12C22 17.5228 17.5228 22 12 22ZM12 20C16.4183 20 20 16.4183 20 12C20 7.58172 16.4183 4 12 4C7.58172 4 4 7.58172 4 12C4 16.4183 7.58172 20 12 20ZM11 15H13V17H11V15ZM11 7H13V13H11V7Z",
            }
        }
    }
}

pub(crate) fn chakra_check_circle(size: Option<u32>) -> Element {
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
            stroke: "currentColor",
            stroke_width: "0",
            path {
                d: "M12 22C6.47715 22 2 17.5228 2 12C2 6.47715 6.47715 2 12 2C17.5228 2 22 6.47715 22 12C22 17.5228 17.5228 22 12 22ZM12 20C16.4183 20 20 16.4183 20 12C20 7.58172 16.4183 4 12 4C7.58172 4 4 7.58172 4 12C4 16.4183 7.58172 20 12 20ZM11.0026 16L6.75999 11.7574L8.17421 10.3431L11.0026 13.1716L16.6595 7.51472L18.0737 8.92893L11.0026 16Z",
            }
        }
    }
}

pub(crate) fn chakra_close(size: Option<u32>) -> Element {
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
                fill_rule: "evenodd",
                clip_rule: "evenodd",
                d: "M18.7071 6.70711C19.0976 6.31658 19.0976 5.68342 18.7071 5.29289C18.3166 4.90237 17.6834 4.90237 17.2929 5.29289L12 10.5858L6.70711 5.29289C6.31658 4.90237 5.68342 4.90237 5.29289 5.29289C4.90237 5.68342 4.90237 6.31658 5.29289 6.70711L10.5858 12L5.29289 17.2929C4.90237 17.6834 4.90237 18.3166 5.29289 18.7071C5.68342 19.0976 6.31658 19.0976 6.70711 18.7071L12 13.4142L17.2929 18.7071C17.6834 19.0976 18.3166 19.0976 18.7071 18.7071C19.0976 18.3166 19.0976 17.6834 18.7071 17.2929L13.4142 12L18.7071 6.70711Z",
            }
        }
    }
}

pub(crate) fn fi_eye(size: Option<u32>) -> Element {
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
            path { d: "M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z" }
            circle { cx: "12", cy: "12", r: "3" }
        }
    }
}

pub(crate) fn fi_eye_off(size: Option<u32>) -> Element {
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
            path {
                d: "M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19m-6.72-1.07a3 3 0 1 1-4.24-4.24",
            }
            line { x1: "1", y1: "1", x2: "23", y2: "23" }
        }
    }
}

pub(crate) fn md_error(size: Option<u32>) -> Element {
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
            path { fill: "none", d: "M0 0h24v24H0z" }
            path {
                d: "M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2m1 15h-2v-2h2zm0-4h-2V7h2z",
            }
        }
    }
}

pub(crate) fn fi_save(size: Option<u32>) -> Element {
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
            path { d: "M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z" }
            polyline { points: "17 21 17 13 7 13 7 21" }
            polyline { points: "7 3 7 8 15 8" }
        }
    }
}
