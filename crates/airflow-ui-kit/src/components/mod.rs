//! Dioxus components for the Airflow foundation kit.

mod action_bar;
mod badge;
mod button;
mod dialog;
mod duration;
mod error_alert;
mod run_type;
mod state;
mod time;
mod toaster;
mod tooltip;
mod truncated_text;

pub use action_bar::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator,
};
pub use badge::{Badge, BadgeSize, BadgeVariant};
pub use button::{Button, ButtonSize, ButtonVariant};
pub use dialog::{ConfirmationModal, Dialog, DialogPreview, DialogSize};
pub use duration::DurationCell;
pub use error_alert::{ApiError, ErrorAlert};
pub use run_type::RunTypeIcon;
pub use state::{StateBadge, StateIcon};
pub use time::Time;
pub use toaster::{Toast, ToastKind, Toaster};
pub use tooltip::{Tooltip, TooltipSide};
pub use truncated_text::TruncatedText;
