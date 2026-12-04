//! Chakra-style Badge recipe.

use dioxus::prelude::*;

use crate::state::Palette;

/// Chakra badge variants (Airflow defaults to `subtle`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BadgeVariant {
    /// Filled with `colorPalette.solid`.
    Solid,
    /// Tinted with `colorPalette.subtle`; the Airflow default.
    #[default]
    Subtle,
    /// Transparent with a palette outline.
    Outline,
    /// Tinted with an inset ring.
    Surface,
    /// Text only.
    Plain,
}

impl BadgeVariant {
    /// The CSS modifier segment.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Solid => "solid",
            Self::Subtle => "subtle",
            Self::Outline => "outline",
            Self::Surface => "surface",
            Self::Plain => "plain",
        }
    }
}

/// Chakra badge sizes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BadgeSize {
    /// 10 px text.
    Xs,
    /// 12 px text and a 20 px minimum height; the Airflow default.
    #[default]
    Sm,
    /// 14 px text.
    Md,
    /// 14 px text and a 28 px minimum height.
    Lg,
}

impl BadgeSize {
    /// The CSS modifier segment.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Xs => "xs",
            Self::Sm => "sm",
            Self::Md => "md",
            Self::Lg => "lg",
        }
    }
}

/// A Chakra `Badge`: tinted status text without the `StateBadge` overrides.
///
/// Source: Chakra UI 3.37 `badge` recipe, with Airflow's default palette
/// (`brand`) and default variant/size (`subtle`/`sm`).
#[component]
pub fn Badge(
    #[props(default)] palette: Palette,
    #[props(default)] variant: BadgeVariant,
    #[props(default)] size: BadgeSize,
    children: Element,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let class = format!(
        "airflow-badge airflow-badge--{} airflow-badge--{}",
        variant.as_str(),
        size.as_str()
    );
    rsx! {
        span { class, style: palette.css_vars(), ..attributes, {children} }
    }
}
