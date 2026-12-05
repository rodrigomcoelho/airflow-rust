//! The four nav modals: select language, select timezone, generate token, confirm logout.
//!
//! Ports `layouts/Nav/LanguageModal.tsx`, `LanguageSelector.tsx`, `TimezoneModal.tsx`,
//! `TimezoneSelector.tsx`, `TokenGenerationModal.tsx` and `LogoutModal.tsx`. The dialog shell is
//! the kit [`Dialog`], which supplies the Chakra modal recipe; the bodies keep the upstream field
//! layout, the current-time preview and the one-time token warning.

#[cfg(target_arch = "wasm32")]
use chrono::DateTime;
use dioxus::prelude::*;

use airflow_ui_i18n::{SUPPORTED_LANGUAGES, TranslateArgs, direction};

use airflow_ui_kit::{Button, ButtonVariant, ConfirmationModal, Dialog};

use crate::shell::context::use_shell;
use crate::shell::icons::{fi_alert_triangle, fi_clipboard};
use crate::shell::preferences::{is_valid_timezone, logout};

/// The token type offered by the modal (`type TokenType = "api" | "cli"`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TokenKind {
    #[default]
    Api,
    Cli,
}

impl TokenKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Cli => "cli",
        }
    }

    const fn label_key(self) -> &'static str {
        match self {
            Self::Api => "tokenGeneration.apiToken",
            Self::Cli => "tokenGeneration.cliToken",
        }
    }
}

/// The `GenerateTokenResponse` fields the modal shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeneratedToken {
    pub access_token: String,
    pub expires_in_seconds: Option<i64>,
}

/// `formatExpiration` in `TokenGenerationModal.tsx:40-51`.
pub fn format_expiration(seconds: i64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    match (hours, minutes) {
        (0, minutes) => format!("{minutes}m"),
        (hours, 0) => format!("{hours}h"),
        (hours, minutes) => format!("{hours}h {minutes}m"),
    }
}

/// The language dialog.
#[component]
pub fn LanguageModal(open: bool, on_close: EventHandler<()>) -> Element {
    let shell = use_shell();
    let title = shell.t("common", "selectLanguage");
    rsx! {
        Dialog {
            open,
            title,
            on_open_change: Some(EventHandler::new(move |value: bool| {
                if !value {
                    on_close.call(());
                }
            })),
            LanguageSelector {}
        }
    }
}

/// `LanguageSelector.tsx`: the 21 upstream locales plus plugin languages, and the direction
/// preview box.
///
/// shortcut: the native select replaces the upstream searchable combobox; swap it for the FND-17
/// form field when that unit exposes a searchable select.
#[component]
pub fn LanguageSelector() -> Element {
    let shell = use_shell();
    let selected = shell.language();
    let data = shell.data.read();
    let mut codes: Vec<String> = SUPPORTED_LANGUAGES
        .iter()
        .map(|(code, _)| (*code).to_string())
        .collect();
    for code in &data.extra_languages {
        if !codes.iter().any(|existing| existing == code) {
            codes.push(code.clone());
        }
    }
    drop(data);

    let options: Vec<(String, String)> = codes
        .iter()
        .map(|code| {
            let name = SUPPORTED_LANGUAGES
                .iter()
                .find(|(supported, _)| supported == code)
                .map(|(_, name)| (*name).to_string())
                // Plugin languages have no bundled display name; the code is the fallback the
                // browser `Intl.DisplayNames` path uses on failure.
                .unwrap_or_else(|| code.clone());
            (code.clone(), name)
        })
        .collect();

    let selected_name = options
        .iter()
        .find(|(code, _)| *code == selected)
        .map(|(_, name)| name.clone())
        .unwrap_or_else(|| selected.clone());
    let lang_dir = direction(&selected).as_str().to_uppercase();
    let label = shell.t("common", "selectLanguage");
    let direction_label = shell.t("common", "direction");

    rsx! {
        div { class: "airflow-modal-stack",
            label { class: "airflow-field",
                span { class: "airflow-field-label", "{label}" }
                select {
                    class: "airflow-select",
                    "aria-label": label,
                    value: selected.clone(),
                    onchange: move |event| {
                        shell.set_language(&event.value());
                    },
                    for (code, name) in options {
                        option {
                            value: code.clone(),
                            selected: code == selected,
                            "{name}"
                        }
                    }
                }
            }
            div { class: "airflow-modal-summary",
                p { class: "airflow-modal-summary-title", "{selected_name} ({selected})" }
                p { "{direction_label}: {lang_dir}" }
            }
        }
    }
}

/// The timezone dialog.
#[component]
pub fn TimezoneModal(open: bool, on_close: EventHandler<()>) -> Element {
    let shell = use_shell();
    let title = shell.t("common", "timezoneModal.title");
    rsx! {
        Dialog {
            open,
            title,
            on_open_change: Some(EventHandler::new(move |value: bool| {
                if !value {
                    on_close.call(());
                }
            })),
            TimezoneSelector {}
        }
    }
}

/// `TimezoneSelector.tsx`: a searchable list upstream; the native select keeps the same options,
/// keyboard behavior and preview box without a third-party combobox.
///
/// shortcut: native select instead of a searchable combobox; replace with the FND-17 field.
#[component]
pub fn TimezoneSelector() -> Element {
    let shell = use_shell();
    let selected = shell.timezone();
    let initial_now = shell.data.read().now();
    let now = use_signal(move || initial_now);
    let intl_options = use_signal(Vec::<String>::new);

    // The fixture clock is frozen (ADR-122); otherwise tick like the upstream one-second timer.
    #[cfg(target_arch = "wasm32")]
    use_future(move || async move {
        if shell.data.read().clock.is_some() {
            return;
        }
        let mut now = now;
        loop {
            let Ok(milliseconds) = dioxus::document::eval(
                "await new Promise(resolve => setTimeout(resolve, 1000)); return Date.now();",
            )
            .join::<f64>()
            .await
            else {
                break;
            };
            if let Some(value) = DateTime::from_timestamp_millis(milliseconds as i64) {
                now.set(value);
            }
        }
    });

    // `Intl.supportedValuesOf("timeZone")` is the upstream list; chrono-tz is the fallback for the
    // server build and old browsers.
    #[cfg(target_arch = "wasm32")]
    use_future(move || async move {
        let mut intl_options = intl_options;
        let list = dioxus::document::eval(
            "if (!Intl.supportedValuesOf) return []; return Intl.supportedValuesOf('timeZone');",
        )
        .join::<Vec<String>>()
        .await;
        if let Ok(list) = list {
            intl_options.set(list);
        }
    });

    let options = timezone_options(&selected, &intl_options());
    let utc_label = shell.t("common", "timezoneModal.utc");
    let placeholder = shell.t("common", "timezoneModal.placeholder");
    let current_label = shell.t("common", "timezoneModal.current-timezone");
    let zone = selected
        .parse::<chrono_tz::Tz>()
        .unwrap_or(chrono_tz::Tz::UTC);
    let time = now()
        .with_timezone(&zone)
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();

    rsx! {
        div { class: "airflow-modal-stack",
            label { class: "airflow-field",
                span { class: "airflow-field-label", "{placeholder}" }
                select {
                    class: "airflow-select",
                    "aria-label": placeholder,
                    value: selected.clone(),
                    onchange: move |event| {
                        shell.set_timezone(&event.value());
                    },
                    for option in options {
                        option {
                            value: option.clone(),
                            selected: option == selected,
                            if option == "UTC" { "{utc_label}" } else { "{option}" }
                        }
                    }
                }
            }
            div { class: "airflow-modal-summary",
                p { class: "airflow-modal-summary-title", "{current_label} {selected}:" }
                p { class: "airflow-modal-clock", "{time}" }
            }
        }
    }
}

/// The upstream list starts with UTC, then the browser list (or chrono-tz) without duplicates.
pub fn timezone_options(selected: &str, intl: &[String]) -> Vec<String> {
    let mut options = vec!["UTC".to_string()];
    let candidates: Vec<String> = if intl.is_empty() {
        let mut zones: Vec<String> = chrono_tz::TZ_VARIANTS
            .iter()
            .map(|zone| zone.name().to_string())
            .collect();
        zones.sort();
        zones
    } else {
        intl.iter()
            .filter(|zone| is_valid_timezone(zone))
            .cloned()
            .collect()
    };
    for zone in candidates {
        if !options.iter().any(|existing| existing == &zone) {
            options.push(zone);
        }
    }
    if is_valid_timezone(selected) && !options.iter().any(|zone| zone == selected) {
        options.push(selected.to_string());
    }
    options
}

/// The token dialog.
///
/// TODO(FND-04): wire `on_generate` to the `/ui/auth/token` mutation; the modal now renders the
/// full upstream body and a disabled button while no generator is provided.
#[component]
pub fn TokenGenerationModal(
    open: bool,
    on_close: EventHandler<()>,
    #[props(default)] on_generate: Option<EventHandler<TokenKind>>,
    #[props(default)] generated: Option<GeneratedToken>,
    #[props(default)] pending: bool,
    #[props(default)] error: Option<String>,
) -> Element {
    let shell = use_shell();
    let title = shell.t("common", "tokenGeneration.title");
    let mut token_type = use_signal(TokenKind::default);
    let kind = token_type();

    rsx! {
        Dialog {
            open,
            title,
            on_open_change: Some(EventHandler::new(move |value: bool| {
                if !value {
                    on_close.call(());
                }
            })),
            if let Some(token) = generated.clone().filter(|token| !token.access_token.is_empty()) {
                TokenResult { token }
            } else {
                div { class: "airflow-modal-stack",
                    p { {shell.t("common", "tokenGeneration.selectType")} }
                    div { class: "airflow-token-types",
                        Button {
                            variant: if kind == TokenKind::Api { ButtonVariant::Solid } else { ButtonVariant::Outline },
                            onclick: move |_| token_type.set(TokenKind::Api),
                            {shell.t("common", TokenKind::Api.label_key())}
                        }
                        Button {
                            variant: if kind == TokenKind::Cli { ButtonVariant::Solid } else { ButtonVariant::Outline },
                            onclick: move |_| token_type.set(TokenKind::Cli),
                            {shell.t("common", TokenKind::Cli.label_key())}
                        }
                    }
                    div { class: "airflow-token-generate",
                        Button {
                            disabled: on_generate.is_none() || pending,
                            onclick: move |_| {
                                if let Some(generator) = on_generate {
                                    generator.call(kind);
                                }
                            },
                            {shell.t("common", "tokenGeneration.generate")}
                        }
                    }
                    if let Some(error) = error {
                        p { class: "airflow-form-error", "{error}" }
                    }
                }
            }
        }
    }
}

#[component]
fn TokenResult(token: GeneratedToken) -> Element {
    let shell = use_shell();
    let copy_label = shell.t("components", "clipboard.copy");
    let token_value = token.access_token.clone();
    let expiry = token
        .expires_in_seconds
        .filter(|seconds| *seconds > 0)
        .map(|seconds| {
            shell.t_args(
                "common",
                "tokenGeneration.tokenExpiresIn",
                &TranslateArgs::new().var("duration", &format_expiration(seconds)),
            )
        });
    rsx! {
        div { class: "airflow-token-result",
            p { class: "airflow-token-result-title",
                {shell.t("common", "tokenGeneration.tokenGenerated")}
            }
            div { class: "airflow-token-input-row",
                input {
                    class: "airflow-input",
                    readonly: true,
                    "aria-label": shell.t("common", "tokenGeneration.tokenGenerated"),
                    value: token.access_token.clone(),
                }
                Button {
                    size: airflow_ui_kit::ButtonSize::Xs,
                    variant: ButtonVariant::Ghost,
                    onclick: move |_| {
                        copy_to_clipboard(&token_value);
                    },
                    "aria-label": copy_label,
                    {fi_clipboard(16)}
                }
            }
            div { class: "airflow-token-warning",
                {fi_alert_triangle(16)}
                span { {shell.t("common", "tokenGeneration.tokenShownOnce")} }
            }
            if let Some(expiry) = expiry {
                p { class: "airflow-token-expiry", "{expiry}" }
            }
        }
    }
}

fn copy_to_clipboard(value: &str) {
    #[cfg(target_arch = "wasm32")]
    {
        let value = serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string());
        let _ = dioxus::document::eval(&format!(
            "if (navigator.clipboard) {{ navigator.clipboard.writeText({value}); }}"
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = value;
}

/// The logout confirmation.
#[component]
pub fn LogoutModal(open: bool, on_close: EventHandler<()>) -> Element {
    let shell = use_shell();
    let header = shell.t("common", "logout");
    let confirm = shell.t("common", "modal.confirm");
    let cancel = shell.t("common", "modal.cancel");
    rsx! {
        ConfirmationModal {
            open,
            header,
            confirm_label: confirm,
            cancel_label: cancel,
            on_open_change: Some(EventHandler::new(move |value: bool| {
                if !value {
                    on_close.call(());
                }
            })),
            on_confirm: Some(EventHandler::new(move |_| {
                logout();
                on_close.call(());
            })),
            p { {shell.t("common", "logoutConfirmation")} }
        }
    }
}

impl std::fmt::Display for TokenKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[test]
    fn token_expiration_matches_upstream() {
        assert_eq!(format_expiration(59), "0m");
        assert_eq!(format_expiration(60), "1m");
        assert_eq!(format_expiration(3_600), "1h");
        assert_eq!(format_expiration(3_725), "1h 2m");
        assert_eq!(format_expiration(86_400), "24h");
    }

    #[test]
    fn timezone_options_put_utc_first_and_keep_the_selection() {
        let options = timezone_options("Europe/Lisbon", &[]);
        assert_eq!(options[0], "UTC");
        assert!(options.iter().any(|zone| zone == "Europe/Lisbon"));
        assert!(
            options
                .windows(2)
                .all(|pair| pair[0] <= pair[1] || pair[0] == "UTC")
        );

        let intl = vec![
            "Europe/Lisbon".to_string(),
            "Not/AZone".to_string(),
            "UTC".to_string(),
        ];
        let options = timezone_options("America/New_York", &intl);
        assert_eq!(
            options,
            ["UTC", "Europe/Lisbon", "America/New_York"]
                .map(str::to_string)
                .to_vec()
        );
    }

    #[test]
    fn token_kind_labels_and_serialization() {
        assert_eq!(TokenKind::Api.as_str(), "api");
        assert_eq!(TokenKind::Cli.label_key(), "tokenGeneration.cliToken");
    }

    #[component]
    fn TokenFixture(children: Element) -> Element {
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    #[component]
    fn ResultFixture() -> Element {
        rsx! {
            TokenResult {
                token: GeneratedToken {
                    access_token: "header.payload.signature".to_string(),
                    expires_in_seconds: Some(3_725),
                },
            }
        }
    }

    #[test]
    fn token_result_shows_the_secret_once_with_copy_and_expiry() {
        let html = dioxus_ssr::render_element(rsx! {
            TokenFixture { ResultFixture {} }
        });
        assert!(html.contains("Your token has been generated."), "{html}");
        assert!(html.contains("header.payload.signature"));
        assert!(html.contains("This token will only be shown once. Copy it now."));
        assert!(html.contains("This token expires in 1h 2m."));
        assert!(html.contains("Copy"));
    }
}
