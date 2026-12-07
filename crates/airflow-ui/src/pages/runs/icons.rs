//! Inline SVG icons used by the run lists.
//!
//! The paths are copied from the react-icons 5.7.0 sets Airflow 3.4.0 imports: `CgRedo` for
//! clear, `FiTrash2` for delete, `FiX`/`LuCheck` for mark-as, `MdExpand`/`MdCompress` for the
//! JSON toggle and `PiNoteBold`/`PiNoteBlankBold` for notes (MIT, see the kit's NOTICE).

use dioxus::prelude::*;

fn svg(size: u32, view_box: &str, fill: &str, stroke: &str, children: Element) -> Element {
    let size_text = format!("{size}px");
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: size_text.clone(),
            height: size_text,
            view_box,
            fill,
            stroke,
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            {children}
        }
    }
}

fn stroke_icon(size: u32, children: Element) -> Element {
    svg(size, "0 0 24 24", "none", "currentColor", children)
}

fn filled_icon(size: u32, view_box: &str, children: Element) -> Element {
    svg(size, view_box, "currentColor", "none", children)
}

/// `CgRedo`: the clear/requeue icon.
pub(crate) fn redo(size: u32) -> Element {
    filled_icon(
        size,
        "0 0 24 24",
        rsx! {
            path {
                d: "M13.1459 11.0499L12.9716 9.05752L15.3462 8.84977C14.4471 7.98322 13.2242 7.4503 11.8769 7.4503C9.11547 7.4503 6.87689 9.68888 6.87689 12.4503C6.87689 15.2117 9.11547 17.4503 11.8769 17.4503C13.6977 17.4503 15.2911 16.4771 16.1654 15.0224L18.1682 15.5231C17.0301 17.8487 14.6405 19.4503 11.8769 19.4503C8.0109 19.4503 4.87689 16.3163 4.87689 12.4503C4.87689 8.58431 8.0109 5.4503 11.8769 5.4503C13.8233 5.4503 15.5842 6.24474 16.853 7.52706L16.6078 4.72412L18.6002 4.5498L19.1231 10.527L13.1459 11.0499Z",
                fill: "currentColor",
            }
        },
    )
}

/// `FiTrash2`.
pub(crate) fn trash(size: u32) -> Element {
    stroke_icon(
        size,
        rsx! {
            polyline { points: "3 6 5 6 21 6" }
            path { d: "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" }
            line { x1: "10", y1: "11", x2: "10", y2: "17" }
            line { x1: "14", y1: "11", x2: "14", y2: "17" }
        },
    )
}

/// `LuCheck`.
pub(crate) fn check(size: u32) -> Element {
    stroke_icon(size, rsx! { path { d: "M20 6 9 17l-5-5" } })
}

/// `FiX`.
pub(crate) fn x(size: u32) -> Element {
    stroke_icon(
        size,
        rsx! {
            line { x1: "18", y1: "6", x2: "6", y2: "18" }
            line { x1: "6", y1: "6", x2: "18", y2: "18" }
        },
    )
}

/// `MdExpand`.
pub(crate) fn expand(size: u32) -> Element {
    filled_icon(
        size,
        "0 0 24 24",
        rsx! {
            path { fill: "none", d: "M0 0h24v24H0z" }
            path {
                d: "M4 20h16v2H4zM4 2h16v2H4zm9 7h3l-4-4-4 4h3v6H8l4 4 4-4h-3z",
            }
        },
    )
}

/// `MdCompress`.
pub(crate) fn compress(size: u32) -> Element {
    filled_icon(
        size,
        "0 0 24 24",
        rsx! {
            path { fill: "none", d: "M0 0h24v24H0z" }
            path {
                d: "M8 19h3v3h2v-3h3l-4-4zm8-15h-3V1h-2v3H8l4 4zM4 9v2h16V9zM4 12h16v2H4z",
            }
        },
    )
}

/// `PiNoteBold` / `PiNoteBlankBold`.
pub(crate) fn note(size: u32, has_note: bool) -> Element {
    let path = if has_note {
        "M84,108A12,12,0,0,1,96,96h64a12,12,0,0,1,0,24H96A12,12,0,0,1,84,108Zm32,28H96a12,12,0,0,0,0,24h20a12,12,0,0,0,0-24ZM228,48V156.69a19.86,19.86,0,0,1-5.86,14.14l-51.31,51.31A19.86,19.86,0,0,1,156.69,228H48a20,20,0,0,1-20-20V48A20,20,0,0,1,48,28H208A20,20,0,0,1,228,48ZM52,204h92V156a12,12,0,0,1,12-12h48V52H52Zm139-36H168v23Z"
    } else {
        "M208,28H48A20,20,0,0,0,28,48V208a20,20,0,0,0,20,20H156.69a19.86,19.86,0,0,0,14.14-5.86l51.31-51.31A19.86,19.86,0,0,0,228,156.69V48A20,20,0,0,0,208,28ZM52,52H204v92H156a12,12,0,0,0-12,12v48H52ZM168,191V168h23Z"
    };
    filled_icon(size, "0 0 256 256", rsx! { path { d: path } })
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
