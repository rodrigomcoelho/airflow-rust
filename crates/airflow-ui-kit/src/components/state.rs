//! `StateIcon` and `StateBadge`, the state cells used across every table.

use dioxus::prelude::*;

use crate::components::badge::BadgeSize;
use crate::icons_gen::{
    fiactivity, ficalendar, firepeat, fiskipforward, fislash, fiwatch, fix, lucalendarsync,
    lucheck, lucircledashed, lucirclefadingarrowup, luredo2, luuserroundpen, piqueue,
};
use crate::state::{Palette, TaskState};

type IconFn = fn(Option<u32>) -> Element;

/// The icon for one task state, mapped exactly as `StateIcon.tsx` does.
///
/// `None` follows the upstream default branch (`LuCircleDashed`). Unknown
/// future states are the caller's problem: parse with `TaskState::from_api`,
/// which returns `None` and therefore renders the same dashed circle.
///
/// Source: `airflow-core/src/airflow/ui/src/components/StateIcon.tsx`.
#[component]
pub fn StateIcon(
    #[props(default)] state: Option<TaskState>,
    #[props(default)] size: Option<u32>,
) -> Element {
    let icon: IconFn = match state {
        Some(TaskState::AwaitingInput) => luuserroundpen,
        Some(TaskState::Deferred) => fiwatch,
        Some(TaskState::Failed) => fix,
        Some(TaskState::Queued) => piqueue,
        Some(TaskState::Removed) => fislash,
        Some(TaskState::Restarting) => firepeat,
        Some(TaskState::Running) => fiactivity,
        Some(TaskState::Scheduled) => ficalendar,
        Some(TaskState::Skipped) => fiskipforward,
        Some(TaskState::Success) => lucheck,
        Some(TaskState::UpForReschedule) => lucalendarsync,
        Some(TaskState::UpForRetry) => luredo2,
        Some(TaskState::UpstreamFailed) => lucirclefadingarrowup,
        None => lucircledashed,
    };
    icon(size)
}

/// A solid, fully rounded state pill with the state icon.
///
/// Faithful overrides from `StateBadge.tsx`: `borderRadius="full"`,
/// `variant="solid"`, `fontSize="sm"` (line height stays 16 px from the badge
/// text style, so a text badge is 24 px high), `py=1`, and `px=1` when there
/// are no children or `px=2` when there are. A `None` state renders the
/// `none` palette and the dashed-circle icon, matching `state={null}`.
///
/// Pass `palette` to override the state palette (`awaiting_input`, `brand`
/// and friends are used upstream). `size` only changes the font size.
///
/// Source: `airflow-core/src/airflow/ui/src/components/StateBadge.tsx`.
#[component]
pub fn StateBadge(
    #[props(default)] state: Option<TaskState>,
    #[props(default)] palette: Option<Palette>,
    #[props(default)] size: BadgeSize,
    /// `false` matches `state={undefined}` in the reference: the badge shows only its children.
    /// `None` with the default `true` is `state={null}` and renders the dashed-circle icon.
    #[props(default = true)]
    show_icon: bool,
    #[props(default)] children: Option<Element>,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let palette = palette.unwrap_or_else(|| state.map_or(Palette::None, TaskState::palette));
    // `state={null}` with no caller palette leaves the text color unset; an explicit palette
    // (the Stats and Asset badges) keeps the solid variant's contrast color.
    let uncolored = state.is_none() && palette == Palette::None;
    let has_children = children.is_some();
    let class = format!(
        "airflow-badge airflow-badge--solid airflow-state-badge airflow-state-badge--{}{}{}",
        size.as_str(),
        if has_children {
            ""
        } else {
            " airflow-state-badge--icon-only"
        },
        if uncolored {
            " airflow-state-badge--uncolored"
        } else {
            ""
        }
    );
    rsx! {
        span {
            "data-testid": "state-badge",
            class,
            style: palette.css_vars(),
            ..attributes,
            if show_icon {
                StateIcon { state }
            }
            {children}
        }
    }
}
