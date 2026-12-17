//! The catch-all error page.
//!
//! Ports `src/pages/Error.tsx`: the logo, the status (or the translated `error.title`), the
//! message and the Back/Home actions. `route_ownership` keeps unported URLs on the React UI, so
//! this page is the last route of the Dioxus router and the error boundary's surface.

use dioxus::prelude::*;

use airflow_ui_kit::{Button, ButtonSize, ButtonVariant};

use crate::shell::context::use_shell;
use crate::shell::icons::airflow_pin;

/// What the router or the error boundary knows about the failure.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum RouteError {
    /// No error object: React Router's catch-all (`Error.tsx:27-30`).
    #[default]
    NotFound,
    /// A `RouteErrorResponse`-style status.
    Status { code: u16, message: Option<String> },
    /// A thrown error or a plain string.
    Message(String),
}

/// The error page. Rendering it with the default [`RouteError`] gives upstream's 404.
#[component]
pub fn ErrorPage(#[props(default)] error: RouteError) -> Element {
    let shell = use_shell();
    let (status, message) = match &error {
        RouteError::NotFound => ("404".to_string(), shell.t("common", "error.invalidUrl")),
        RouteError::Status { code, message } => (
            code.to_string(),
            message
                .clone()
                .unwrap_or_else(|| shell.t("common", "error.notFound")),
        ),
        RouteError::Message(message) => (String::new(), message.clone()),
    };
    let heading = if status.is_empty() {
        shell.t("common", "error.title")
    } else {
        status
    };

    rsx! {
        div { class: "airflow-error-page",
            div { class: "airflow-error-card",
                {airflow_pin(50)}
                div { class: "airflow-error-copy",
                    h2 { class: "airflow-error-title", "{heading}" }
                    p { class: "airflow-error-message", "{message}" }
                }
                div { class: "airflow-error-actions",
                    Button {
                        size: ButtonSize::Lg,
                        onclick: move |_| navigate_back(),
                        {shell.t("common", "error.back")}
                    }
                    Button {
                        size: ButtonSize::Lg,
                        variant: ButtonVariant::Outline,
                        onclick: move |_| navigate_home(),
                        {shell.t("common", "error.home")}
                    }
                }
            }
        }
    }
}

fn navigate_back() {
    #[cfg(target_arch = "wasm32")]
    let _ = dioxus::document::eval("window.history.back();");
}

fn navigate_home() {
    #[cfg(target_arch = "wasm32")]
    let _ = dioxus::document::eval(&format!(
        "window.location.assign('{}');",
        airflow_ui_api::with_base("/")
    ));
}
