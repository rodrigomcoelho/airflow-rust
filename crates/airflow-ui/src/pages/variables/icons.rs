//! The react-icons paths the Variables page renders.
//!
//! `MdAdd`, `MdExpand`, `MdCompress` (react-icons/md), `FiEdit`, `FiTrash2`, `FiUploadCloud`,
//! `FiSave` (react-icons/fi) and `LuFileUp` (react-icons/lu), all at the sizes used by
//! `pages/Variables/**` of Apache Airflow 3.4.0.

use dioxus::prelude::*;

fn icon(size: u32, view_box: &str, path: Element) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "{view_box}",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            {path}
        }
    }
}

/// `MdAdd`.
pub(crate) fn md_add(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M19 13h-6v6h-2v-6H5v-2h6V5h2v6h6z" }
        }
    }
}

/// `MdExpand` (`10 10 10 10` in the reference icon set).
pub(crate) fn md_expand(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M4 20h16v2H4zM4 2h16v2H4zm9 7h3l-4-4-4 4h3v6H8l4 4 4-4h-3z" }
        }
    }
}

/// `MdCompress` (`10 10 10 10` in the reference icon set).
pub(crate) fn md_compress(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 24 24",
            fill: "currentColor",
            path { d: "M8 19h3v3h2v-3h3l-4-4zm8-15h-3V1h-2v3H8l4 4zM4 9v2h16V9zM4 12h16v2H4z" }
        }
    }
}

/// `FiEdit`.
pub(crate) fn fi_edit(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7" }
            path { d: "M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z" }
        },
    )
}

/// `FiTrash2`.
pub(crate) fn fi_trash(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" }
            line { x1: "10", y1: "11", x2: "10", y2: "17" }
            line { x1: "14", y1: "11", x2: "14", y2: "17" }
        },
    )
}

/// `FiUploadCloud`.
pub(crate) fn fi_upload_cloud(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            polyline { points: "16 16 12 12 8 16" }
            line { x1: "12", y1: "12", x2: "12", y2: "21" }
            path { d: "M20.39 18.39A5 5 0 0 0 18 9h-1.26A8 8 0 1 0 3 16.3" }
            polyline { points: "16 16 12 12 8 16" }
        },
    )
}

/// `LuFileUp`.
pub(crate) fn lu_file_up(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V7Z" }
            path { d: "M14 2v4a2 2 0 0 0 2 2h4" }
            path { d: "M12 12v6" }
            path { d: "m15 15-3-3-3 3" }
        },
    )
}

/// `FiSave`.
pub(crate) fn fi_save(size: u32) -> Element {
    icon(
        size,
        "0 0 24 24",
        rsx! {
            path { d: "M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z" }
            polyline { points: "17 21 17 13 7 13 7 21" }
            polyline { points: "7 3 7 8 15 8" }
        },
    )
}
