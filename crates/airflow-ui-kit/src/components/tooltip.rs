//! `Tooltip`: Chakra-styled content on top of `dioxus-primitives` behavior.

use dioxus::prelude::*;
use dioxus_primitives::ContentSide;
use dioxus_primitives::tooltip::{Tooltip as PrimitiveTooltip, TooltipContent, TooltipTrigger};

/// Which side of the trigger the tooltip opens on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TooltipSide {
    /// Above the trigger (Chakra/Anatomy default).
    #[default]
    Top,
    /// Below the trigger.
    Bottom,
    /// To the left of the trigger.
    Left,
    /// To the right of the trigger.
    Right,
}

impl TooltipSide {
    /// The `data-side` value used by the CSS recipe.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Top => "top",
            Self::Bottom => "bottom",
            Self::Left => "left",
            Self::Right => "right",
        }
    }

    fn into_primitive(self) -> ContentSide {
        match self {
            Self::Top => ContentSide::Top,
            Self::Bottom => ContentSide::Bottom,
            Self::Left => ContentSide::Left,
            Self::Right => ContentSide::Right,
        }
    }
}

/// An accessible tooltip styled as Chakra's `tooltip` recipe.
///
/// Behavior (hover/focus, Escape, ARIA `role="tooltip"` and
/// `aria-describedby`) comes from `dioxus-primitives`; the visual is ours:
/// `bg.inverted`, `fg.inverted`, 10/4 padding, radius 4 px, 12/16 medium text,
/// `shadow.md`, 320 px max width.
///
/// Source: Chakra UI 3.37 `tooltip` recipe and
/// `airflow-core/src/airflow/ui/src/system-components/Tooltip.tsx`.
#[component]
pub fn Tooltip(
    content: Element,
    #[props(default)] side: TooltipSide,
    #[props(default)] disabled: bool,
    children: Element,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    if disabled {
        return children;
    }
    let mut merged = Vec::with_capacity(attributes.len() + 1);
    merged.push(Attribute::new("class", "airflow-tooltip-root", None, false));
    merged.extend(attributes);
    rsx! {
        PrimitiveTooltip {
            attributes: merged,
            TooltipTrigger { class: "airflow-tooltip-trigger", {children} }
            TooltipContent {
                class: "airflow-tooltip",
                side: side.into_primitive(),
                {content}
            }
        }
    }
}
