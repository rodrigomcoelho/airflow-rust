//! Inline SVG icons used by the filter bar.
//!
//! Bodies are the react-icons 5.7.0 paths the upstream components import
//! (`IoFilter`, `MdClose`, `MdToggleOn`, `MdCalendarToday`, `MdDateRange`,
//! `MdChecklist`, `MdNumbers`, `MdTextFields`, `MdArrowDropDown`,
//! `MdChevronLeft`, `MdChevronRight`, `MdAccessTime`, `MdCheckCircle`,
//! `LuRegex`, `LuBookmark`, `LuInfo`, `MdPushPin`, `MdOutlinePushPin`,
//! `FiTrash2`, `FiSearch`, `FiX`, `FiTag`). Icons that no filter defaults to
//! stay local to this module instead of growing the shared sprite.

use dioxus::prelude::*;

use super::types::FilterIcon;

fn length(size: Option<u32>) -> String {
    size.map_or_else(|| "1em".to_string(), |px| format!("{px}px"))
}

fn filled(size: Option<u32>, view_box: &str, path: &str) -> Element {
    let size = length(size);
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size.clone(),
            height: size,
            view_box,
            fill: "currentColor",
            path { d: path }
        }
    }
}

fn stroked(size: Option<u32>, children: Element) -> Element {
    let size = length(size);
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

/// The icon a config resolves to, with `Auto` already replaced by the type's.
pub fn icon(icon: FilterIcon, size: Option<u32>) -> Element {
    match icon {
        FilterIcon::Auto | FilterIcon::TextFields => filled(
            size,
            "0 0 24 24",
            "M2.5 4v3h5v12h3V7h5V4zm19 5h-9v3h3v7h3v-7h3z",
        ),
        FilterIcon::Toggle => filled(
            size,
            "0 0 24 24",
            "M17 7H7c-2.76 0-5 2.24-5 5s2.24 5 5 5h10c2.76 0 5-2.24 5-5s-2.24-5-5-5m0 8c-1.66 0-3-1.34-3-3s1.34-3 3-3 3 1.34 3 3-1.34 3-3 3",
        ),
        FilterIcon::CalendarToday => filled(
            size,
            "0 0 24 24",
            "M20 3h-1V1h-2v2H7V1H5v2H4c-1.1 0-2 .9-2 2v16c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2m0 18H4V8h16z",
        ),
        FilterIcon::DateRange => filled(
            size,
            "0 0 24 24",
            "M9 11H7v2h2zm4 0h-2v2h2zm4 0h-2v2h2zm2-7h-1V2h-2v2H8V2H6v2H5c-1.11 0-1.99.9-1.99 2L3 20a2 2 0 0 0 2 2h14c1.1 0 2-.9 2-2V6c0-1.1-.9-2-2-2m0 16H5V9h14z",
        ),
        FilterIcon::Checklist => filled(
            size,
            "0 0 24 24",
            "M22 7h-9v2h9zm0 8h-9v2h9zM5.54 11 2 7.46l1.41-1.41 2.12 2.12 4.24-4.24 1.41 1.41zm0 8L2 15.46l1.41-1.41 2.12 2.12 4.24-4.24 1.41 1.41z",
        ),
        FilterIcon::Numbers => filled(
            size,
            "0 0 24 24",
            "m20.5 10 .5-2h-4l1-4h-2l-1 4h-4l1-4h-2L9 8H5l-.5 2h4l-1 4h-4L3 16h4l-1 4h2l1-4h4l-1 4h2l1-4h4l.5-2h-4l1-4zm-7 4h-4l1-4h4z",
        ),
        FilterIcon::ChevronDown => filled(size, "0 0 24 24", "m7 10 5 5 5-5z"),
        FilterIcon::Filter => filled(
            size,
            "0 0 512 512",
            "M472 168H40a24 24 0 0 1 0-48h432a24 24 0 0 1 0 48m-80 112H120a24 24 0 0 1 0-48h272a24 24 0 0 1 0 48m-96 112h-80a24 24 0 0 1 0-48h80a24 24 0 0 1 0 48",
        ),
        FilterIcon::Tag => stroked(
            size,
            rsx! {
                path { d: "M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z" }
                line { x1: "7", y1: "7", x2: "7.01", y2: "7" }
            },
        ),
        FilterIcon::User => stroked(
            size,
            rsx! {
                path { d: "M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2" }
                circle { cx: "12", cy: "7", r: "4" }
            },
        ),
        FilterIcon::Users => stroked(
            size,
            rsx! {
                path { d: "M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2" }
                circle { cx: "9", cy: "7", r: "4" }
                path { d: "M23 21v-2a4 4 0 0 0-3-3.87" }
                path { d: "M16 3.13a4 4 0 0 1 0 7.75" }
            },
        ),
        FilterIcon::Search => stroked(
            size,
            rsx! {
                circle { cx: "11", cy: "11", r: "8" }
                line { x1: "21", y1: "21", x2: "16.65", y2: "16.65" }
            },
        ),
        FilterIcon::Clock => filled(
            size,
            "0 0 24 24",
            "M11.99 2C6.47 2 2 6.48 2 12s4.47 10 9.99 10C17.52 22 22 17.52 22 12S17.52 2 11.99 2M12 20c-4.42 0-8-3.58-8-8s3.58-8 8-8 8 3.58 8 8-3.58 8-8 8m.5-13H11v6l5.25 3.15.75-1.23-4.5-2.67z",
        ),
        FilterIcon::Pause => filled(size, "0 0 24 24", "M6 19h4V5H6zm8-14v14h4V5z"),
        FilterIcon::PlayArrow => filled(size, "0 0 24 24", "M8 5v14l11-7z"),
        FilterIcon::ErrorOutline => filled(
            size,
            "0 0 24 24",
            "M11 15h2v2h-2zm0-8h2v6h-2zm.99-5C6.47 2 2 6.48 2 12s4.47 10 9.99 10C17.52 22 22 17.52 22 12S17.52 2 11.99 2M12 20c-4.42 0-8-3.58-8-8s3.58-8 8-8 8 3.58 8 8-3.58 8-8 8",
        ),
        FilterIcon::BarChart => stroked(
            size,
            rsx! {
                line { x1: "18", y1: "20", x2: "18", y2: "10" }
                line { x1: "12", y1: "20", x2: "12", y2: "4" }
                line { x1: "6", y1: "20", x2: "6", y2: "14" }
            },
        ),
        FilterIcon::Brackets => stroked(
            size,
            rsx! {
                path { d: "M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2h-2" }
                path { d: "M8 4H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h2" }
            },
        ),
        FilterIcon::Star => filled(
            size,
            "0 0 24 24",
            "m12 17.27 4.15 2.51c.76.46 1.69-.22 1.49-1.08l-1.1-4.72 3.67-3.18c.67-.58.31-1.68-.57-1.75l-4.83-.41-1.89-4.46c-.34-.81-1.5-.81-1.84 0L9.19 8.63l-4.83.41c-.88.07-1.24 1.17-.57 1.75l3.67 3.18-1.1 4.72c-.2.86.73 1.54 1.49 1.08z",
        ),
        FilterIcon::CheckCircle => filled(
            size,
            "0 0 24 24",
            "M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2m-2 15-5-5 1.41-1.41L10 14.17l7.59-7.59L19 8z",
        ),
    }
}

pub fn close(size: Option<u32>) -> Element {
    filled(
        size,
        "0 0 24 24",
        "M19 6.41 17.59 5 12 10.59 6.41 5 5 6.41 10.59 12 5 17.59 6.41 19 12 13.41 17.59 19 19 17.59 13.41 12z",
    )
}

pub fn search(size: Option<u32>) -> Element {
    stroked(
        size,
        rsx! {
            circle { cx: "11", cy: "11", r: "8" }
            line { x1: "21", y1: "21", x2: "16.65", y2: "16.65" }
        },
    )
}

pub fn x(size: Option<u32>) -> Element {
    stroked(
        size,
        rsx! {
            line { x1: "18", y1: "6", x2: "6", y2: "18" }
            line { x1: "6", y1: "6", x2: "18", y2: "18" }
        },
    )
}

pub fn regex(size: Option<u32>) -> Element {
    stroked(
        size,
        rsx! {
            path { d: "M17 3v10" }
            path { d: "m12.67 5.5 8.66 5" }
            path { d: "m12.67 10.5 8.66-5" }
            path { d: "M9 17a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v2a2 2 0 0 0 2 2h2a2 2 0 0 0 2-2v-2z" }
        },
    )
}

pub fn bookmark(size: Option<u32>) -> Element {
    stroked(
        size,
        rsx! { path { d: "m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16z" } },
    )
}

pub fn info(size: Option<u32>) -> Element {
    stroked(
        size,
        rsx! {
            circle { cx: "12", cy: "12", r: "10" }
            path { d: "M12 16v-4" }
            path { d: "M12 8h.01" }
        },
    )
}

pub fn trash(size: Option<u32>) -> Element {
    stroked(
        size,
        rsx! {
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" }
            line { x1: "10", y1: "11", x2: "10", y2: "17" }
            line { x1: "14", y1: "11", x2: "14", y2: "17" }
        },
    )
}

pub fn pin(size: Option<u32>, filled_pin: bool) -> Element {
    if filled_pin {
        filled(
            size,
            "0 0 24 24",
            "M16 9V4h1c.55 0 1-.45 1-1s-.45-1-1-1H7c-.55 0-1 .45-1 1s.45 1 1 1h1v5c0 1.66-1.34 3-3 3v2h5.97v7l1 1 1-1v-7H19v-2c-1.66 0-3-1.34-3-3",
        )
    } else {
        filled(
            size,
            "0 0 24 24",
            "M14 4v5c0 1.12.37 2.16 1 3H9c.65-.86 1-1.9 1-3V4zm3-2H7c-.55 0-1 .45-1 1s.45 1 1 1h1v5c0 1.66-1.34 3-3 3v2h5.97v7l1 1 1-1v-7H19v-2c-1.66 0-3-1.34-3-3V4h1c.55 0 1-.45 1-1s-.45-1-1-1",
        )
    }
}

pub fn chevron_left(size: Option<u32>) -> Element {
    filled(
        size,
        "0 0 24 24",
        "M15.41 7.41 14 6l-6 6 6 6 1.41-1.41L10.83 12z",
    )
}

pub fn chevron_right(size: Option<u32>) -> Element {
    filled(
        size,
        "0 0 24 24",
        "M10 6 8.59 7.41 13.17 12l-4.58 4.59L10 18l6-6z",
    )
}
