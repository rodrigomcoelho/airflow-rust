//! Locale plumbing for the widgets.
//!
//! The shell owns the language preference; every widget takes it as a
//! `language` prop and memoizes the [`I18n`] catalogue, so a scroll re-render
//! does not rebuild the ICU plural/number formatter. The default is English for
//! standalone SSR and the examples.
//!
//! Source: `src/i18n/config.ts` and the locale namespaces shipped by Apache
//! Airflow 3.4.0.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use airflow_ui_i18n::{I18n, TranslateArgs};
use dioxus::prelude::*;

/// A shared translation catalogue.
#[derive(Clone)]
pub struct WidgetLocale(Rc<I18n>);

impl PartialEq for WidgetLocale {
    fn eq(&self, other: &Self) -> bool {
        self.0.language() == other.0.language()
    }
}

impl fmt::Debug for WidgetLocale {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("WidgetLocale")
            .field(&self.0.language())
            .finish()
    }
}

impl WidgetLocale {
    pub(crate) fn new(language: &str) -> Self {
        Self(Rc::new(I18n::new(language)))
    }

    /// The normalized active language.
    pub fn language(&self) -> &str {
        self.0.language()
    }

    /// Translates one key with no interpolation.
    pub fn t(&self, namespace: &str, key: &str) -> String {
        self.t_args(namespace, key, &TranslateArgs::new())
    }

    /// Translates a key with plural counts or interpolation variables.
    pub fn t_args(&self, namespace: &str, key: &str, args: &TranslateArgs<'_>) -> String {
        self.0.t(namespace, key, args)
    }
}

/// The catalogue for a widget's `language` prop.
///
/// Rebuilt only when the language changes, so a scroll re-render reuses the
/// ICU plural/number formatter.
pub fn use_widget_locale(language: &str) -> WidgetLocale {
    let cache = use_hook(|| {
        Rc::new(RefCell::new((
            language.to_string(),
            WidgetLocale::new(language),
        )))
    });
    if cache.borrow().0 != language {
        *cache.borrow_mut() = (language.to_string(), WidgetLocale::new(language));
    }
    cache.borrow().1.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locales_compare_by_language() {
        assert_eq!(WidgetLocale::new("de"), WidgetLocale::new("de"));
        assert_ne!(WidgetLocale::new("de"), WidgetLocale::new("en"));
    }

    #[test]
    fn translates_plural_and_interpolated_keys() {
        let locale = WidgetLocale::new("de");
        assert_eq!(
            locale.t_args(
                "components",
                "durationChart.lastDagRun",
                &TranslateArgs::new().count(3.0),
            ),
            "Letzte 3 Dag Läufe"
        );
        assert_eq!(
            locale.t_args(
                "dag",
                "loop.history.capLabel",
                &TranslateArgs::new().var("max", 5_i64),
            ),
            "Begrenzung: 5"
        );
    }
}
