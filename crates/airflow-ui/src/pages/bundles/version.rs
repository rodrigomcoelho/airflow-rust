//! The `DagBundleVersion` and `ImportErrorCount` cells (RT-28).
//!
//! Sources: `components/DagBundleVersion.tsx` and `components/ImportErrorCount.tsx`
//! of Apache Airflow 3.4.0.

use dioxus::prelude::*;

use airflow_ui_kit::{Badge, BadgeVariant, Palette, Tooltip, format_number};

/// The version a bundle holds, linked to the commit it names where one is known.
#[component]
pub(crate) fn DagBundleVersion(
    #[props(default)] bundle_url: Option<String>,
    #[props(default)] last_refreshed: Option<String>,
    #[props(default)] version: Option<String>,
    not_refreshed_yet: String,
    not_versioned: String,
) -> Element {
    let Some(version) = version else {
        // A versioning-capable bundle also reports null until its first successful refresh, so an
        // absent `last_refreshed` separates "not refreshed yet" from "not versioned".
        let label = if last_refreshed.is_none() {
            not_refreshed_yet
        } else {
            not_versioned
        };
        return rsx! { p { class: "dag-bundle-text dag-bundle-muted", "{label}" } };
    };
    let short: String = version.chars().take(7).collect();
    rsx! {
        Tooltip { content: rsx! { "{version}" },
            if let Some(url) = bundle_url {
                a {
                    class: "dag-bundle-link dag-bundle-version-link",
                    href: url,
                    rel: "noreferrer",
                    target: "_blank",
                    "{short}"
                }
            } else {
                p { class: "dag-bundle-text dag-bundle-version", "{short}" }
            }
        }
    }
}

/// An import-error count flagged red only when there is something to flag.
///
/// Null is not zero: it means the caller may not read import errors, so it renders as unknown.
pub(crate) fn import_error_count(count: Option<i64>) -> Element {
    match count {
        None => rsx! { p { class: "dag-bundle-text dag-bundle-muted", "-" } },
        Some(0) => rsx! { p { class: "dag-bundle-text dag-bundle-muted", "0" } },
        Some(count) => rsx! {
            Badge { palette: Palette::Failed, variant: BadgeVariant::Solid, "{format_number(count.max(0) as usize)}" }
        },
    }
}

/// `Active`/`Inactive`, spelled out both ways so a healthy column does not read as broken.
pub(crate) fn active_badge(active: Option<bool>, active_label: String, inactive_label: String) -> Element {
    if active == Some(true) {
        rsx! { Badge { palette: Palette::Success, "{active_label}" } }
    } else {
        rsx! { Badge { palette: Palette::Gray, "{inactive_label}" } }
    }
}
