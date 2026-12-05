//! Airflow 3.4.0 theme and cell primitives for the Dioxus UI.
//!
//! This crate is the foundation of the Dioxus rewrite (FND-02 and FND-08):
//!
//! - [`TOKENS_CSS`] is the checked-in Chakra 3.37 token sheet with Airflow's
//!   palettes and semantic tokens, including every task/run state.
//! - [`stylesheet`] assembles the token sheet, deployment
//!   [`ThemeOverrides`] (`theme.tokens` / `theme.globalCss`) and the component
//!   recipes in the same order as upstream.
//! - [`components`] holds the cells: state badges/icons, time, duration, run
//!   type, truncated text, action bar, toaster, error alert, confirmation
//!   modal, and the Button/Badge/Tooltip/Dialog basics.
//! - [`forms`] holds the AIP-68 flexible form: schema fields, JSON validation,
//!   sections, dirty tracking, the modal shell, and connection `hook_meta`
//!   formatting.
//!
//! The app shell owns the Chakra global reset (at least
//! `box-sizing: border-box`), the theme class on `<html>` before first paint,
//! and the timezone/i18n context. Behavior for tooltips and dialogs comes from
//! `dioxus-primitives`; every visual value is a plain-CSS Chakra recipe.

pub mod components;
pub mod datetime;
pub mod filters;
pub mod forms;
pub mod state;
pub mod theme;

/// Generated inline SVG bodies.
mod icons_gen;

pub use components::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, ApiError,
    Badge, BadgeSize, BadgeVariant, Button, ButtonSize, ButtonVariant, ConfirmationModal, Dialog,
    DialogPreview, DialogSize, DurationCell, ErrorAlert, RunTypeIcon, StateBadge, StateIcon, Time,
    Toast, ToastKind, Toaster, Tooltip, TooltipSide, TruncatedText,
};
pub use datetime::{
    DEFAULT_DATETIME_FORMAT, DEFAULT_DATETIME_FORMAT_WITH_TZ, format_datetime, parse_datetime,
    render_duration, render_exact_duration,
};
pub use filters::{
    AdvancedSearchToggle, DateRangeValue, FilterBar, FilterBarLabels, FilterConfig, FilterEntry,
    FilterIcon, FilterOption, FilterPill, FilterType, FilterValue, FilterValues, MatchMode,
    PresetFilter, PresetFiltersMenu, PresetLabels, RunStateLookback, RunStateValue, SearchBar,
};
pub use state::{DagRunState, Palette, RunType, TaskState};
pub use theme::{COMPONENTS_CSS, FILTERS_CSS, Stylesheet, TOKENS_CSS, ThemeOverrides, stylesheet};
