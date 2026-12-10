//! Shell context: locale, timezone, color mode and the data the nav renders.
//!
//! `provide_shell` is called once by the app root; every shell component reads the same context.
//! Changing a preference updates the signal, the localStorage key and the cookie mirror (ADR-119)
//! and applies the document attributes immediately.

use std::fmt;
use std::rc::Rc;

use dioxus::prelude::*;

#[cfg(target_arch = "wasm32")]
use airflow_ui_i18n::PluginResources;
use airflow_ui_i18n::{I18n, TranslateArgs, accepted_language};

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

    /// A catalogue for a code the shell validated: a built-in locale or a plugin-contributed one
    /// whose bundles are not loaded yet (keys still fall back to `en`).
    fn with_language(language: &str) -> Self {
        Self(Rc::new(I18n::with_language(language)))
    }

    /// A catalogue with the fetched plugin bundles attached.
    #[cfg(target_arch = "wasm32")]
    fn with_plugins(language: &str, plugins: Rc<PluginResources>) -> Self {
        Self(Rc::new(I18n::with_plugins(language, plugins)))
    }

    /// Whether the runtime plugin bundles were attached, so the fetch effect stops retrying.
    #[cfg(target_arch = "wasm32")]
    fn has_plugin_bundles(&self) -> bool {
        self.0.has_plugin_bundles()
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
    /// The last requested language that was not accepted yet, retried once the plugin list that
    /// `/static/i18n/languages.json` serves has loaded.
    pending_language: Signal<Option<String>>,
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
    ///
    /// A code is accepted when it is one of the 21 bundled locales or a plugin-contributed
    /// language listed by `/static/i18n/languages.json`; anything else keeps the current
    /// language, like i18next's `supportedLngs`.
    pub fn set_language(&self, language: &str) {
        let languages = self.data.read().extra_languages.clone();
        let Some(accepted) = accepted_language(language, &languages) else {
            // A plugin code requested before `/static/i18n/languages.json` loaded (the React-era
            // migration runs after hydration); the provider retries it once the list arrives.
            if languages.is_empty() {
                self.pending_language
                    .clone()
                    .set(Some(language.to_string()));
            }
            return;
        };
        self.pending_language.clone().set(None);

        if self.language().eq_ignore_ascii_case(&accepted) {
            return;
        }

        // The plugin bundles are fetched by [`provide_shell_with`]'s effect when `accepted` is
        // listed; a built-in language resolves from the embedded bundles immediately.
        let next = Locale::with_language(&accepted);
        let direction = next.direction();
        self.locale.clone().set(next);
        persist_language(&accepted);
        apply_document_attributes(
            &accepted,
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
    let pending_language = use_signal(|| Option::<String>::None);
    let context = use_context_provider(|| ShellContext {
        locale,
        timezone,
        theme,
        system_is_dark,
        data,
        language_from_cookie: bootstrap.language_from_cookie,
        timezone_from_cookie: bootstrap.timezone_from_cookie,
        theme_from_cookie: bootstrap.theme_from_cookie,
        pending_language,
    });

    // The plugin list and locale bundles are served by the Python fallback, so only the browser
    // can read them; React fetches the same routes after its first paint (`resolveExtraLanguages`
    // and the i18next HTTP backend). SSR keeps the built-in list and the first client render
    // matches it because the modal is closed until the user opens it.
    #[cfg(target_arch = "wasm32")]
    {
        let mut data = data;
        use_future(move || async move {
            let languages = crate::data::plugin_locales::fetch_languages().await;
            if !languages.is_empty() {
                data.write().extra_languages = languages;
            }
            // `set_language` may have run first (the localStorage migration) and kept the request
            // here; retry it now that the plugin codes are known.
            let pending = context.pending_language.read().clone();
            if let Some(language) = pending {
                context.set_language(&language);
            }
        });

        let mut locale = locale;
        use_effect(move || {
            let language = locale.read().language().to_string();
            if locale.read().has_plugin_bundles() {
                return;
            }
            let (listed, version) = {
                let data = data.read();
                (
                    data.extra_languages
                        .iter()
                        .any(|code| code.eq_ignore_ascii_case(&language)),
                    data.version.clone(),
                )
            };
            if !listed {
                return;
            }
            spawn(async move {
                let plugins =
                    crate::data::plugin_locales::fetch_bundles(&language, version.as_deref()).await;
                if locale.read().language() == language && !locale.read().has_plugin_bundles() {
                    locale.set(Locale::with_plugins(&language, Rc::new(plugins)));
                }
            });
        });
    }

    context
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
