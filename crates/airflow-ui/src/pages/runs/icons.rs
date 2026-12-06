//! Inline SVG icons used by the run lists.
//!
//! The paths match the react-icons sets Airflow 3.4.0 imports: `CgRedo` for clear, `FiTrash2`
//! for delete, `FiX`/`LuCheck` for mark-as, `MdExpand`/`MdCompress` for the JSON toggle and
//! `PiNoteBold`/`PiNoteBlankBold` for notes (MIT, see the kit's NOTICE).

use dioxus::prelude::*;

fn svg(size: u32, filled: bool, children: Element) -> Element {
    let size_text = format!("{size}px");
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size_text.clone(),
            height: size_text,
            view_box: "0 0 24 24",
            fill: if filled { "currentColor" } else { "none" },
            stroke: if filled { "none" } else { "currentColor" },
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            {children}
        }
    }
}

/// `CgRedo`: the clear/requeue icon.
pub(crate) fn redo(size: u32) -> Element {
    svg(
        size,
        false,
        rsx! {
            path { d: "M15.5 4.5a8 8 0 1 1-11.3 11.3" }
            polyline { points: "15 1.5 15 6 10.5 6" }
        },
    )
}

/// `FiTrash2`.
pub(crate) fn trash(size: u32) -> Element {
    svg(
        size,
        false,
        rsx! {
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6" }
            path { d: "M10 11v6" }
            path { d: "M14 11v6" }
            path { d: "M9 6V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v2" }
        },
    )
}

/// `LuCheck`.
pub(crate) fn check(size: u32) -> Element {
    svg(size, false, rsx! { path { d: "M20 6 9 17l-5-5" } })
}

/// `FiX`.
pub(crate) fn x(size: u32) -> Element {
    svg(
        size,
        false,
        rsx! {
            path { d: "M18 6 6 18" }
            path { d: "m6 6 12 12" }
        },
    )
}

/// `MdExpand`.
pub(crate) fn expand(size: u32) -> Element {
    svg(
        size,
        false,
        rsx! {
            path { d: "M4 4h6v2H6v4H4V4z" }
            path { d: "M20 4v6h-2V6h-4V4h6z" }
            path { d: "M4 20v-6h2v4h4v2H4z" }
            path { d: "M20 20h-6v-2h4v-4h2v6z" }
        },
    )
}

/// `MdCompress`.
pub(crate) fn compress(size: u32) -> Element {
    svg(
        size,
        false,
        rsx! {
            path { d: "M10 4v6H4v-2h4V4h2z" }
            path { d: "M14 4h2v4h4v2h-6V4z" }
            path { d: "M10 20H8v-4H4v-2h6v6z" }
            path { d: "M20 14v2h-6v6h2v-4h4v-4z" }
        },
    )
}

/// `PiNoteBlankBold` / `PiNoteBold`.
pub(crate) fn note(size: u32, has_note: bool) -> Element {
    if has_note {
        return svg(
            size,
            true,
            rsx! {
                path { d: "M5 3h14a2 2 0 0 1 2 2v10l-6 6H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2zm12 14h-4a2 2 0 0 0-2 2v4l6-6z" }
            },
        );
    }
    svg(
        size,
        false,
        rsx! {
            path { d: "M5 3h14a2 2 0 0 1 2 2v10l-6 6H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2z" }
            path { d: "M14 21v-5a2 2 0 0 1 2-2h5" }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn icons_render_an_svg() {
        let html = dioxus_ssr::render_element(rsx! { {trash(14)} });
        assert!(html.contains("<svg"));
        assert!(html.contains("aria-hidden"));
    }
}
