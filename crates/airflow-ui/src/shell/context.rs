//! Shell context: locale, timezone, color mode and the data the nav renders.
//!
//! `provide_shell` is called once by the app root; every shell component reads the same context.
//! Changing a preference updates the signal, the localStorage key and the cookie mirror (ADR-119)
//! and applies the document attributes immediately.

use std::fmt;
use std::rc::Rc;

use dioxus::prelude::*;

use airflow_ui_i18n::{I18n, SUPPORTED_LANGUAGES, TranslateArgs, detect::normalize_language};

use crate::shell::model::ShellData;
use crate::shell::preferences::{
    Bootstrap, ColorMode, THEME_STORAGE_KEY, TIMEZONE_STORAGE_KEY, ThemePreference,
    apply_document_attributes, is_valid_timezone, persist,
};
/// The translation catalogue for the active language.
///
/// Wrapping [`I18n`] gives the signal a meaningful equality: two catalogues are equal when they
/// translate the same language. The resolver itself does not implement `PartialEq`.
#[derive(Clone)]
pub struct Locale(Rc<I18n>);

impl Locale {
    fn new(language: &str) -> Self {
        Self(Rc::new(I18n::new(language)))
    }

    pub fn language(&self) -> &str {
        self.0.language()
    }

    /// The underlying resolver, for the pure link builders that need `I18n`.
    pub fn inner(&self) -> &I18n {
        &self.0
    }

    pub fn direction(&self) -> airflow_ui_i18n::Direction {
        self.0.direction()
    }

    pub fn t(&self, namespace: &str, key: &str, args: &TranslateArgs<'_>) -> String {
        self.0.t(namespace, key, args)
    }
}

impl PartialEq for Locale {
    fn eq(&self, other: &Self) -> bool {
        self.0.language() == other.0.language()
    }
}

impl fmt::Debug for Locale {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Locale")
            .field(&self.0.language())
            .finish()
    }
}

/// The shell providers, available to every descendant of the app root.
#[derive(Clone, Copy)]
pub struct ShellContext {
    pub locale: Signal<Locale>,
    pub timezone: Signal<String>,
    pub theme: Signal<ThemePreference>,
    pub system_is_dark: Signal<bool>,
    pub data: Signal<ShellData>,
    /// False when the server had to infer the language from `Accept-Language`; the browser then
    /// migrates the React-era localStorage value after hydration.
    pub language_from_cookie: bool,
    pub timezone_from_cookie: bool,
    pub theme_from_cookie: bool,
}

impl ShellContext {
    /// Translates a `common` (or explicit `namespace`) key with the active locale.
    pub fn t(&self, namespace: &str, key: &str) -> String {
        self.t_args(namespace, key, &TranslateArgs::new())
    }

    /// Translates a key with interpolation or a plural count.
    pub fn t_args(&self, namespace: &str, key: &str, args: &TranslateArgs<'_>) -> String {
        self.locale.read().t(namespace, key, args)
    }

    pub fn language(&self) -> String {
        self.locale.read().language().to_string()
    }

    pub fn direction(&self) -> airflow_ui_i18n::Direction {
        self.locale.read().direction()
    }

    /// The color mode after resolving `system` against the OS preference.
    pub fn color_mode(&self) -> ColorMode {
        ColorMode::resolve(*self.theme.read(), *self.system_is_dark.read())
    }

    pub fn timezone(&self) -> String {
        self.timezone.read().clone()
    }

    /// `changeLanguage`: swap the resolver and persist the choice to both stores.
    pub fn set_language(&self, language: &str) {
        let normalized = normalize_language(language);
        let Some(supported) = SUPPORTED_LANGUAGES
            .iter()
            .find(|(code, _)| code.eq_ignore_ascii_case(&normalized))
            .map(|(code, _)| *code)
        else {
            return;
        };

        let next = Locale::new(supported);
        if *self.locale.read() == next {
            return;
        }
        let direction = next.direction();
        self.locale.clone().set(next);
        persist_language(supported);
        apply_document_attributes(
            supported,
            direction.as_str(),
            ColorMode::resolve(*self.theme.read(), *self.system_is_dark.read()),
        );
    }

    /// `setColorMode`: next-themes writes `theme` and swaps the `<html>` class.
    pub fn set_theme(&self, preference: ThemePreference) {
        self.theme.clone().set(preference);
        persist_theme(preference);
        apply_document_attributes(
            &self.language(),
            self.direction().as_str(),
            ColorMode::resolve(preference, *self.system_is_dark.read()),
        );
    }

    /// `setSelectedTimezone`: usehooks-ts stores JSON and the ADR adds the cookie.
    pub fn set_timezone(&self, timezone: &str) {
        if !is_valid_timezone(timezone) {
            return;
        }
        self.timezone.clone().set(timezone.to_string());
        persist_timezone(timezone);
    }

    pub fn set_system_is_dark(&self, dark: bool) {
        self.system_is_dark.clone().set(dark);
    }

    /// Applies the React-era localStorage values once, only for preferences the server could not
    /// read from a cookie.
    #[cfg(target_arch = "wasm32")]
    pub fn migrate_legacy_storage(&self, snapshot: &crate::shell::preferences::BrowserSnapshot) {
        if !self.language_from_cookie
            && let Some(language) = snapshot.language.as_deref()
        {
            self.set_language(language);
        }
        if !self.timezone_from_cookie
            && let Some(timezone) = snapshot
                .timezone
                .as_deref()
                .filter(|value| is_valid_timezone(value))
                .or(snapshot.system_timezone.as_deref())
        {
            self.set_timezone(timezone);
        }
        if !self.theme_from_cookie
            && let Some(theme) = snapshot.theme.as_deref().and_then(ThemePreference::parse)
        {
            self.set_theme(theme);
        }
        self.set_system_is_dark(snapshot.system_dark);
    }
}

/// Provides the shell context and returns it.
///
/// Must be called unconditionally from the app root (it registers hooks).
pub fn provide_shell(bootstrap: Bootstrap) -> ShellContext {
    provide_shell_with(bootstrap, ShellData::default())
}

/// Provides the shell context with data already loaded (tests and the future FND-04 bootstrap).
pub fn provide_shell_with(bootstrap: Bootstrap, loaded: ShellData) -> ShellContext {
    let locale = use_signal(|| Locale::new(&bootstrap.language));
    let timezone = use_signal(|| bootstrap.timezone.clone());
    let theme = use_signal(|| bootstrap.theme);
    let system_is_dark = use_signal(crate::shell::preferences::initial_system_dark);
    let data = use_signal(|| loaded);
    use_context_provider(|| ShellContext {
        locale,
        timezone,
        theme,
        system_is_dark,
        data,
        language_from_cookie: bootstrap.language_from_cookie,
        timezone_from_cookie: bootstrap.timezone_from_cookie,
        theme_from_cookie: bootstrap.theme_from_cookie,
    })
}

/// The shell context. Panics when called outside [`provide_shell`], which is a programming error.
pub fn use_shell() -> ShellContext {
    use_context::<ShellContext>()
}

fn persist_language(language: &str) {
    persist(
        airflow_ui_i18n::detect::LANGUAGE_COOKIE,
        language,
        airflow_ui_i18n::detect::LANGUAGE_STORAGE_KEY,
        language,
    );
}

fn persist_timezone(timezone: &str) {
    persist(
        crate::shell::preferences::TIMEZONE_COOKIE,
        timezone,
        TIMEZONE_STORAGE_KEY,
        &serde_json::to_string(timezone).unwrap_or_else(|_| "\"UTC\"".to_string()),
    );
}

fn persist_theme(preference: ThemePreference) {
    persist(
        crate::shell::preferences::THEME_COOKIE,
        preference.as_str(),
        THEME_STORAGE_KEY,
        preference.as_str(),
    );
}
