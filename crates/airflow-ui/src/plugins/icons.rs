//! The two icons the plugin surfaces draw themselves.
//!
//! `LuPlug` and `LuExternalLink` from lucide (`PluginActionIcon.tsx`,
//! `PluginTabs.tsx`). The shell has its own inline icon set for the nav; this module stays local
//! until the kit exposes the generated sprite (`TODO(FND-02)` in `shell/icons.rs`).

use dioxus::prelude::*;

/// `LuPlug`, used when a plugin contribution ships no icon.
pub(crate) fn plug_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-plugin-action__icon",
            width: "1rem",
            height: "1rem",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "aria-hidden": "true",
            path { d: "M12 22v-5" }
            path { d: "M9 8V2" }
            path { d: "M15 8V2" }
            path { d: "M18 8v5a4 4 0 0 1-4 4h-4a4 4 0 0 1-4-4V8Z" }
        }
    }
}

/// `LuExternalLink`, the small badge in a link action's corner.
pub(crate) fn external_link_icon() -> Element {
    rsx! {
        svg {
            width: "9px",
            height: "9px",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            "data-testid": "plugin-action-external-indicator",
            path { d: "M15 3h6v6" }
            path { d: "M10 14 21 3" }
            path { d: "M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6" }
        }
    }
}
