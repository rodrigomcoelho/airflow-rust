//! Locale, timezone and color-mode preferences with cookie + localStorage parity.
//!
//! Upstream keeps every preference in `localStorage` only, which SSR cannot read
//! (`src/context/timezone/TimezoneProvider.tsx:44-47`, `src/context/colorMode/ColorModeProvider.tsx`,
//! `src/i18n/config.ts`). ADR-119 mirrors locale, timezone and theme into cookies so the server
//! renders the same values the client hydrates:
//!
//! - language: the `airflow_ui_locale` cookie decided by `airflow-ui-i18n` and the unchanged
//!   `i18nextLng` localStorage key;
//! - timezone: `airflow_ui_timezone` and the unchanged `timezone` key (JSON-encoded by
//!   `usehooks-ts` upstream);
//! - theme: `airflow_ui_theme` and the unchanged next-themes `theme` key.
//!
//! The client still writes localStorage, so a user who switches back to the React UI keeps the
//! same choices. The pure parts are used by both the server bootstrap and the wasm client; the
//! browser helpers below are compiled only for wasm.

use chrono::{DateTime, Offset, Utc};
use chrono_tz::Tz;

use airflow_ui_i18n::SUPPORTED_LANGUAGES;
use airflow_ui_i18n::detect::{LANGUAGE_COOKIE, detect_language, normalize_language};

/// Cookie that mirrors the selected timezone for SSR.
pub const TIMEZONE_COOKIE: &str = "airflow_ui_timezone";
/// localStorage key used by `TimezoneProvider` (`constants/localStorage.ts`).
pub const TIMEZONE_STORAGE_KEY: &str = "timezone";
/// Cookie that mirrors the selected color mode for SSR.
pub const THEME_COOKIE: &str = "airflow_ui_theme";
/// next-themes storage key (`ColorModeProvider` uses the default).
pub const THEME_STORAGE_KEY: &str = "theme";

/// One year, matching the persistent preferences these cookies mirror.
pub const COOKIE_MAX_AGE_SECONDS: u64 = 31_536_000;

/// The UTC fallback when a stored timezone is missing or invalid.
pub const FALLBACK_TIMEZONE: &str = "UTC";

/// The three color modes offered by the user menu (`COLOR_MODES` in `UserSettingsButton.tsx`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ThemePreference {
    Light,
    Dark,
    /// `next-themes` default: follow the operating system.
    #[default]
    System,
}

impl ThemePreference {
    /// Parses a stored value; unknown strings keep the next-themes default (`system`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "light" => Some(Self::Light),
            "dark" => Some(Self::Dark),
            "system" => Some(Self::System),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dark => "dark",
            Self::System => "system",
        }
    }
}

/// The resolved mode after applying `system`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColorMode {
    Light,
    Dark,
}

impl ColorMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }

    /// `system` resolves with the OS preference; every other value is fixed.
    pub const fn resolve(preference: ThemePreference, system_is_dark: bool) -> Self {
        match preference {
            ThemePreference::Light => Self::Light,
            ThemePreference::Dark => Self::Dark,
            ThemePreference::System if system_is_dark => Self::Dark,
            ThemePreference::System => Self::Light,
        }
    }
}

/// The preference values available before the first render.
///
/// The `*_from_cookie` flags tell the shell whether the server and client already agreed. When a
/// cookie is absent the browser keeps the SSR defaults and migrates localStorage in an effect, so
/// hydration never sees a different tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bootstrap {
    pub language: String,
    pub timezone: String,
    pub theme: ThemePreference,
    pub language_from_cookie: bool,
    pub timezone_from_cookie: bool,
    pub theme_from_cookie: bool,
}

impl Default for Bootstrap {
    fn default() -> Self {
        Self {
            language: airflow_ui_i18n::DEFAULT_LANGUAGE.to_string(),
            timezone: FALLBACK_TIMEZONE.to_string(),
            theme: ThemePreference::System,
            language_from_cookie: false,
            timezone_from_cookie: false,
            theme_from_cookie: false,
        }
    }
}

impl Bootstrap {
    /// Builds the bootstrap from a cookie header and an `Accept-Language`-style value.
    ///
    /// Used by the server with the request headers and by the client with `document.cookie` and
    /// `navigator.language`, so both sides resolve the same language before the first render.
    pub fn from_headers(cookie_header: &str, accept_language: Option<&str>) -> Self {
        let language_cookie = cookie_value(cookie_header, LANGUAGE_COOKIE);
        let language_from_cookie = supported_language(language_cookie.as_deref()).is_some();
        let language = supported_language(language_cookie.as_deref())
            .unwrap_or_else(|| detect_language(None, None, accept_language));

        let timezone_cookie = cookie_value(cookie_header, TIMEZONE_COOKIE);
        let timezone_from_cookie = timezone_cookie.as_deref().is_some_and(is_valid_timezone);
        let timezone = timezone_cookie
            .filter(|value| is_valid_timezone(value))
            .unwrap_or_else(|| FALLBACK_TIMEZONE.to_string());

        let theme_cookie = cookie_value(cookie_header, THEME_COOKIE);
        let theme = theme_cookie.as_deref().and_then(ThemePreference::parse);
        let theme_from_cookie = theme.is_some();

        Self {
            language,
            timezone,
            theme: theme.unwrap_or_default(),
            language_from_cookie,
            timezone_from_cookie,
            theme_from_cookie,
        }
    }
}

/// Whether a string is an IANA zone `chrono-tz` accepts.
pub fn is_valid_timezone(value: &str) -> bool {
    value.parse::<Tz>().is_ok()
}

/// dayjs `format("Z")` for the selected zone, e.g. `+01:00`.
pub fn timezone_offset(timezone: &str, now: DateTime<Utc>) -> String {
    let zone = timezone.parse::<Tz>().unwrap_or(Tz::UTC);
    now.with_timezone(&zone).offset().fix().to_string()
}

/// `getTimezoneTooltipLabel`: `"{timezone} — {date} {zone}"`.
pub fn timezone_tooltip(timezone: &str, now: DateTime<Utc>) -> String {
    let zone = timezone.parse::<Tz>().unwrap_or(Tz::UTC);
    format!(
        "{timezone} — {}",
        now.with_timezone(&zone).format("%Y-%m-%d %H:%M:%S %Z")
    )
}

/// Reads one cookie out of a `Cookie` header (or `document.cookie`) and percent-decodes it.
pub fn cookie_value(header: &str, name: &str) -> Option<String> {
    header.split(';').find_map(|pair| {
        let (key, value) = pair.trim().split_once('=')?;
        (key == name).then(|| percent_decode(value))
    })
}

/// A `Set-Cookie` value for a preference cookie.
pub fn preference_cookie(name: &str, value: &str) -> String {
    format!(
        "{name}={}; Path=/; Max-Age={COOKIE_MAX_AGE_SECONDS}; SameSite=Lax",
        encode_uri_component(value)
    )
}

fn supported_language(candidate: Option<&str>) -> Option<String> {
    let candidate = candidate?.trim();
    if candidate.is_empty() {
        return None;
    }
    let normalized = normalize_language(candidate);
    SUPPORTED_LANGUAGES
        .iter()
        .find(|(code, _)| code.eq_ignore_ascii_case(&normalized))
        .map(|(code, _)| (*code).to_string())
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let (Some(high), Some(low)) = (hex(bytes[index + 1]), hex(bytes[index + 2]))
        {
            decoded.push(high * 16 + low);
            index += 3;
            continue;
        }
        decoded.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// `encodeURIComponent` for the ASCII tokens these cookies carry (language, IANA zone, theme).
fn encode_uri_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// Reads the two request headers the bootstrap needs.
///
/// Runs on the server only; the `FullstackContext` is set for both SSR and server functions.
#[cfg(feature = "server")]
pub fn server_bootstrap() -> Option<Bootstrap> {
    use dioxus::fullstack::FullstackContext;
    use dioxus::fullstack::http::header::{ACCEPT_LANGUAGE, COOKIE, SET_COOKIE};

    let context = FullstackContext::current()?;
    let (cookie, accept_language) = {
        let parts = context.parts_mut();
        let header = |name| {
            parts
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        };
        (header(COOKIE), header(ACCEPT_LANGUAGE))
    };

    let bootstrap =
        Bootstrap::from_headers(cookie.as_deref().unwrap_or(""), accept_language.as_deref());

    // The locale was inferred from `Accept-Language`; persist it so the browser hydrates from the
    // same value next time (the decision in `docs/research/ui-dioxus-fullstack.md` §7.3).
    if !bootstrap.language_from_cookie
        && let Ok(value) = dioxus::fullstack::http::HeaderValue::from_str(&preference_cookie(
            LANGUAGE_COOKIE,
            &bootstrap.language,
        ))
    {
        context.add_response_header(SET_COOKIE, value);
    }

    Some(bootstrap)
}

/// Reads `document.cookie` and `navigator.language` before the first wasm render.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub fn client_bootstrap() -> Option<Bootstrap> {
    use wasm_bindgen::JsCast;

    let window = web_sys::window()?;
    let document = window
        .document()?
        .dyn_into::<web_sys::HtmlDocument>()
        .ok()?;
    let cookie = document.cookie().ok()?;
    let language = window.navigator().language();
    Some(Bootstrap::from_headers(&cookie, language.as_deref()))
}

/// The bootstrap for this renderer; defaults when neither cookie source exists (tests).
pub fn bootstrap() -> Bootstrap {
    #[cfg(feature = "server")]
    if let Some(bootstrap) = server_bootstrap() {
        return bootstrap;
    }
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    if let Some(bootstrap) = client_bootstrap() {
        return bootstrap;
    }
    Bootstrap::default()
}

/// The OS color-scheme preference, read synchronously on wasm so the first render resolves
/// `system` without a flash.
pub fn initial_system_dark() -> bool {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        web_sys::window()
            .and_then(|window| {
                window
                    .match_media("(prefers-color-scheme: dark)")
                    .ok()
                    .flatten()
            })
            .is_some_and(|query| query.matches())
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        false
    }
}

/// Writes a preference to both stores, exactly like the React UI plus the ADR cookie mirror.
pub fn persist(name: &str, value: &str, storage_key: &str, storage_value: &str) {
    #[cfg(target_arch = "wasm32")]
    {
        let name = json(name);
        let value = json(&encode_uri_component(value));
        let storage_key = json(storage_key);
        let storage_value = json(storage_value);
        let _ = dioxus::document::eval(&format!(
            "document.cookie = {name} + '=' + {value} + '; Path=/; Max-Age={COOKIE_MAX_AGE_SECONDS}; SameSite=Lax';\
             try {{ localStorage.setItem({storage_key}, {storage_value}); }} catch (error) {{}}"
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = (name, value, storage_key, storage_value);
}

/// Applies `<html lang dir>` and the resolved Chakra mode class after hydration.
pub fn apply_document_attributes(language: &str, direction: &str, mode: ColorMode) {
    #[cfg(target_arch = "wasm32")]
    {
        let language = json(language);
        let direction = json(direction);
        let dark = mode == ColorMode::Dark;
        let _ = dioxus::document::eval(&format!(
            "const root = document.documentElement;\
             root.setAttribute('lang', {language});\
             root.setAttribute('dir', {direction});\
             root.classList.toggle('dark', {dark});\
             root.classList.toggle('light', {dark} ? false : true);\
             root.style.colorScheme = {dark} ? 'dark' : 'light';"
        ));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let _ = (language, direction, mode);
}

/// `LogoutModal.onConfirm`: replace the document with the API logout redirect.
pub fn logout() {
    #[cfg(target_arch = "wasm32")]
    let _ = dioxus::document::eval(&format!(
        "window.location.replace('{}');",
        airflow_ui_api::with_base("/api/v2/auth/logout")
    ));
}

#[cfg(target_arch = "wasm32")]
fn json(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

/// The localStorage snapshot the hydration effect migrates and the OS theme probe.
#[cfg(target_arch = "wasm32")]
#[derive(Debug, serde::Deserialize)]
pub struct BrowserSnapshot {
    pub language: Option<String>,
    pub timezone: Option<String>,
    pub theme: Option<String>,
    pub system_timezone: Option<String>,
    pub system_dark: bool,
}

/// Reads the React-era localStorage values (and the OS probe) after hydration.
#[cfg(target_arch = "wasm32")]
pub async fn browser_snapshot() -> Option<BrowserSnapshot> {
    dioxus::document::eval(
        "const read = (key) => { try { return localStorage.getItem(key); } catch (error) { return null; } };\
         let timezone = null;\
         try { const raw = localStorage.getItem('timezone'); if (raw) { const parsed = JSON.parse(raw); if (typeof parsed === 'string') timezone = parsed; } } catch (error) {}\
         let systemTimezone = null;\
         try { systemTimezone = Intl.DateTimeFormat().resolvedOptions().timeZone; } catch (error) {}\
         let systemDark = false;\
         try { systemDark = window.matchMedia('(prefers-color-scheme: dark)').matches; } catch (error) {}\
         return { language: read('i18nextLng'), timezone, theme: read('theme'), systemTimezone, systemDark };",
    )
    .join::<BrowserSnapshot>()
    .await
    .ok()
}

/// Listens for `prefers-color-scheme` changes and sends the first value immediately.
#[cfg(target_arch = "wasm32")]
pub fn watch_system_color_mode() -> dioxus::document::Eval {
    dioxus::document::eval(
        "const query = window.matchMedia('(prefers-color-scheme: dark)');\
         const send = () => dioxus.send(query.matches);\
         send();\
         query.addEventListener('change', send);",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 4, 15, 1, 47).unwrap()
    }

    #[test]
    fn cookie_values_are_decoded_and_named_exactly() {
        let header =
            "airflow_ui_theme=dark; airflow_ui_locale=pt%2DBR; airflow_ui_timezone=Europe%2FLisbon";
        assert_eq!(
            cookie_value(header, LANGUAGE_COOKIE).as_deref(),
            Some("pt-BR")
        );
        assert_eq!(
            cookie_value(header, TIMEZONE_COOKIE).as_deref(),
            Some("Europe/Lisbon")
        );
        assert_eq!(cookie_value(header, THEME_COOKIE).as_deref(), Some("dark"));
        assert_eq!(cookie_value(header, "missing"), None);
        assert_eq!(cookie_value("theme", "theme"), None);
    }

    #[test]
    fn header_bootstrap_prefers_cookies_then_accept_language() {
        let bootstrap = Bootstrap::from_headers(
            "airflow_ui_locale=he; airflow_ui_timezone=Etc%2FGMT%2B5; airflow_ui_theme=system",
            Some("de-DE,de;q=0.9"),
        );
        assert_eq!(bootstrap.language, "he");
        assert!(bootstrap.language_from_cookie);
        assert_eq!(bootstrap.timezone, "Etc/GMT+5");
        assert!(bootstrap.timezone_from_cookie);
        assert_eq!(bootstrap.theme, ThemePreference::System);
        assert!(bootstrap.theme_from_cookie);

        let inferred = Bootstrap::from_headers("", Some("de-DE,de;q=0.9"));
        assert_eq!(inferred.language, "de");
        assert!(!inferred.language_from_cookie);
        assert_eq!(inferred.timezone, FALLBACK_TIMEZONE);
        assert!(!inferred.timezone_from_cookie);
        assert_eq!(inferred.theme, ThemePreference::System);
        assert!(!inferred.theme_from_cookie);
    }

    #[test]
    fn invalid_cookie_values_fall_back() {
        let bootstrap = Bootstrap::from_headers(
            "airflow_ui_locale=xx; airflow_ui_timezone=Not%2FAZone; airflow_ui_theme=sepia",
            None,
        );
        assert_eq!(bootstrap.language, "en");
        assert!(!bootstrap.language_from_cookie);
        assert_eq!(bootstrap.timezone, "UTC");
        assert!(!bootstrap.timezone_from_cookie);
        assert_eq!(bootstrap.theme, ThemePreference::System);
        assert!(!bootstrap.theme_from_cookie);
    }

    #[test]
    fn preference_cookie_is_path_scoped_and_encoded() {
        assert_eq!(
            preference_cookie(TIMEZONE_COOKIE, "Etc/GMT+5"),
            "airflow_ui_timezone=Etc%2FGMT%2B5; Path=/; Max-Age=31536000; SameSite=Lax"
        );
    }

    #[test]
    fn theme_and_color_mode_follow_next_themes() {
        assert_eq!(ThemePreference::parse("dark"), Some(ThemePreference::Dark));
        assert_eq!(ThemePreference::parse("sepia"), None);
        assert_eq!(
            ColorMode::resolve(ThemePreference::System, true),
            ColorMode::Dark
        );
        assert_eq!(
            ColorMode::resolve(ThemePreference::System, false),
            ColorMode::Light
        );
        assert_eq!(
            ColorMode::resolve(ThemePreference::Dark, false),
            ColorMode::Dark
        );
    }

    #[test]
    fn timezone_labels_match_dayjs() {
        assert_eq!(timezone_offset("UTC", now()), "+00:00");
        assert_eq!(timezone_offset("Europe/Lisbon", now()), "+00:00");
        assert_eq!(timezone_offset("America/New_York", now()), "-05:00");
        assert_eq!(
            timezone_tooltip("Europe/Lisbon", now()),
            "Europe/Lisbon — 2026-12-04 15:01:47 WET"
        );
        assert!(!is_valid_timezone("Not/AZone"));
    }
}
