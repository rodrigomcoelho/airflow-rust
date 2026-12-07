//! Chakra-style Button recipe.

use dioxus::prelude::*;

use crate::state::Palette;

/// Chakra button variants used by Airflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ButtonVariant {
    /// Filled with `colorPalette.solid`; Airflow's default.
    #[default]
    Solid,
    /// Tinted with `colorPalette.subtle`.
    Subtle,
    /// Tinted with an inset ring.
    Surface,
    /// Transparent with a palette border.
    Outline,
    /// Text with a hover tint.
    Ghost,
    /// Text only.
    Plain,
}

impl ButtonVariant {
    /// The CSS modifier segment.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Solid => "solid",
            Self::Subtle => "subtle",
            Self::Surface => "surface",
            Self::Outline => "outline",
            Self::Ghost => "ghost",
            Self::Plain => "plain",
        }
    }
}

/// Chakra button sizes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ButtonSize {
    /// 32 px high, 12 px text.
    Xs,
    /// 36 px high, 14 px text; Airflow's default.
    #[default]
    Sm,
    /// 40 px high, 14 px text.
    Md,
    /// 44 px high, 16 px text.
    Lg,
}

impl ButtonSize {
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

/// A Chakra `Button`.
///
/// Renders `type="button"` by default, like Chakra. Pass `type: "submit"` in
/// the spread attributes to override it. `disabled` and `aria-*` also flow
/// through the spread attributes.
///
/// Source: Chakra UI 3.37 `button` recipe; Airflow sets
/// `colorPalette: "brand"` and `size: "sm"` as the defaults in `theme.ts`.
#[component]
pub fn Button(
    #[props(default)] palette: Palette,
    #[props(default)] variant: ButtonVariant,
    #[props(default)] size: ButtonSize,
    #[props(default)] disabled: bool,
    #[props(default)] onclick: Option<EventHandler<MouseEvent>>,
    /// Extra classes merged after the recipe classes (e.g. `airflow-icon-button`).
    #[props(default)]
    class: Option<String>,
    children: Element,
    #[props(extends = GlobalAttributes)] attributes: Vec<Attribute>,
) -> Element {
    let class = format!(
        "airflow-button airflow-button--{} airflow-button--{}{}",
        variant.as_str(),
        size.as_str(),
        class
            .filter(|extra| !extra.is_empty())
            .map(|extra| format!(" {extra}"))
            .unwrap_or_default()
    );
    rsx! {
        button {
            r#type: "button",
            class,
            style: palette.css_vars(),
            disabled,
            onclick: move |event| {
                if let Some(handler) = onclick {
                    handler.call(event);
                }
            },
            ..attributes,
            {children}
        }
    }
}
