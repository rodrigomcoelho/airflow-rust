//! i18next-compatible translation lookup.
//!
//! Upstream: `apache/airflow@3.4.0:airflow-core/src/airflow/ui/src/i18n/config.ts`
//! configures i18next 26.5.12 with `defaultNS: "common"`, `fallbackLng: "en"`,
//! the 21 `supportedLngs`, `escapeValue: false`, and the 10 namespace bundles in
//! `public/i18n/locales`. This module reproduces the lookup rules the UI relies
//! on: namespace prefixes, dotted keys, the language fallback chain, plural
//! suffixes, context suffixes, `$t()` nesting, and that config's missing
//! interpolation behavior.

use std::fmt;
use std::rc::Rc;

use icu_decimal::DecimalFormatter;
use icu_plurals::PluralRules;

use crate::DEFAULT_LANGUAGE;
use crate::bundles::Bundles;
use crate::detect::{self, Direction};
use crate::number;
use crate::plugin::PluginResources;
use crate::plural::{self, suffix};

/// Maximum `$t()` nesting depth before the resolver stops expanding.
const MAX_NESTING_DEPTH: usize = 20;

/// A value available to `{{placeholder}}` interpolation.
#[derive(Debug, Clone, Copy)]
pub enum Value<'a> {
    /// A string value.
    Text(&'a str),
    /// A JavaScript-style number (`f64`).
    Number(f64),
    /// A boolean; i18next renders it as `true`/`false`.
    Bool(bool),
    /// An explicitly passed `undefined`; the upstream handler renders it blank.
    Undefined,
}

impl<'a> From<&'a str> for Value<'a> {
    fn from(value: &'a str) -> Self {
        Self::Text(value)
    }
}

impl<'a> From<&'a String> for Value<'a> {
    fn from(value: &'a String) -> Self {
        Self::Text(value)
    }
}

impl<'a> From<f64> for Value<'a> {
    fn from(value: f64) -> Self {
        Self::Number(value)
    }
}

impl<'a> From<i64> for Value<'a> {
    fn from(value: i64) -> Self {
        Self::Number(value as f64)
    }
}

impl<'a> From<i32> for Value<'a> {
    fn from(value: i32) -> Self {
        Self::Number(f64::from(value))
    }
}

impl<'a> From<u32> for Value<'a> {
    fn from(value: u32) -> Self {
        Self::Number(f64::from(value))
    }
}

impl<'a> From<usize> for Value<'a> {
    fn from(value: usize) -> Self {
        Self::Number(value as f64)
    }
}

impl<'a> From<bool> for Value<'a> {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

/// Arguments for one translation: interpolation variables plus an optional
/// i18next `context` suffix.
#[derive(Debug, Clone, Default)]
pub struct TranslateArgs<'a> {
    values: Vec<(&'a str, Value<'a>)>,
    context: Option<&'a str>,
}

impl<'a> TranslateArgs<'a> {
    /// Empty arguments.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds an interpolation variable.
    pub fn var(mut self, name: &'a str, value: impl Into<Value<'a>>) -> Self {
        self.values.push((name, value.into()));
        self
    }

    /// Adds `count`: it both interpolates `{{count}}` and selects the plural
    /// suffix, like passing `{ count }` to i18next.
    pub fn count(self, count: f64) -> Self {
        self.var("count", count)
    }

    /// Adds a variable that is present but `undefined`. The upstream
    /// `missingInterpolationHandler` renders it as an empty string.
    pub fn undefined(mut self, name: &'a str) -> Self {
        self.values.push((name, Value::Undefined));
        self
    }

    /// Adds the i18next `context` used for `key_context` lookups.
    pub fn context(mut self, context: &'a str) -> Self {
        self.context = Some(context);
        self
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Value<'a>> {
        self.values
            .iter()
            .rev()
            .find_map(|(key, value)| (*key == name).then_some(value))
    }

    fn plural_count(&self) -> Option<f64> {
        match self.get("count") {
            Some(Value::Number(count)) => Some(*count),
            // i18next treats any non-string `count` as plural input; `true`
            // coerces to 1 and `false` to 0 in `Intl.PluralRules`.
            Some(Value::Bool(boolean)) => Some(if *boolean { 1.0 } else { 0.0 }),
            _ => None,
        }
    }

    fn context_suffix(&self) -> Option<&'a str> {
        self.context.filter(|context| !context.is_empty())
    }
}

/// A translation catalogue bound to one language.
///
/// The language is normalized the way i18next resolves a detected tag, and the
/// always-English fallback chain mirrors `fallbackLng: "en"`. A catalogue created with
/// [`I18n::with_plugins`] additionally resolves the runtime bundles a plugin contributes.
pub struct I18n {
    language: String,
    chain: Vec<String>,
    rules: Vec<PluralRules>,
    formatter: DecimalFormatter,
    bundles: &'static Bundles,
    plugins: Option<Rc<PluginResources>>,
}

impl I18n {
    /// Creates a catalogue for `language` (`"pt-BR"` becomes `"pt"`; an
    /// unsupported language becomes `"en"`).
    pub fn new(language: &str) -> Self {
        Self::with_bundles(language, Bundles::embedded())
    }

    /// Creates a catalogue for an accepted plugin-contributed language.
    ///
    /// The caller validates `language` against `/static/i18n/languages.json` (see
    /// [`detect::accepted_language`]); the code is kept as given so a plugin's `pt-PT` is not
    /// collapsed to the built-in `pt`. Bundles in `plugins` win over the embedded ones for the
    /// same `(language, namespace)` pair, and missing keys fall back to `en` like i18next.
    pub fn with_plugins(language: &str, plugins: Rc<PluginResources>) -> Self {
        Self::build(
            canonical_language(language),
            Bundles::embedded(),
            Some(plugins),
        )
    }

    /// Creates a catalogue for an accepted plugin-contributed language before its bundles load.
    ///
    /// The code is taken as given (like [`I18n::with_plugins`]); every key resolves through the
    /// embedded bundle and the `en` fallback until the runtime bundles are attached.
    pub fn with_language(language: &str) -> Self {
        Self::build(canonical_language(language), Bundles::embedded(), None)
    }

    /// Whether runtime plugin bundles are attached, even when the fetches all failed.
    pub fn has_plugin_bundles(&self) -> bool {
        self.plugins.is_some()
    }

    fn with_bundles(language: &str, bundles: &'static Bundles) -> Self {
        let normalized = detect::normalize_language(language);
        let language = crate::SUPPORTED_LANGUAGES
            .iter()
            .map(|(code, _)| *code)
            .find(|code| code.eq_ignore_ascii_case(&normalized))
            .unwrap_or(DEFAULT_LANGUAGE)
            .to_owned();
        Self::build(language, bundles, None)
    }

    fn build(
        language: String,
        bundles: &'static Bundles,
        plugins: Option<Rc<PluginResources>>,
    ) -> Self {
        let chain = language_chain(&language);
        Self {
            rules: chain.iter().map(|code| plural::rules(code)).collect(),
            formatter: number::formatter(&language),
            language,
            chain,
            bundles,
            plugins,
        }
    }

    /// The normalized active language.
    pub fn language(&self) -> &str {
        &self.language
    }

    /// The active language's text direction (`i18n.dir()`).
    pub fn direction(&self) -> Direction {
        detect::direction(&self.language)
    }

    /// Translates `key` in `namespace`, e.g. `t("dags", "draining.label", &args)`.
    ///
    /// `key` may carry a namespace prefix (`"common:allOperators"`), which wins
    /// over `namespace`. Missing keys return the key with the prefix stripped,
    /// like i18next.
    pub fn t(&self, namespace: &str, key: &str, args: &TranslateArgs<'_>) -> String {
        self.translate(namespace, key, args, MAX_NESTING_DEPTH)
    }

    fn translate(
        &self,
        namespace: &str,
        key: &str,
        args: &TranslateArgs<'_>,
        depth: usize,
    ) -> String {
        let (namespace, key) = split_namespace(namespace, key);
        let found = self.resolve(namespace, key, args);

        match found {
            Some(text) => self.render(text, namespace, args, depth),
            // i18next assigns the extracted key and still interpolates/nests it.
            None => self.render(key, namespace, args, depth),
        }
    }

    fn resolve(&self, namespace: &str, key: &str, args: &TranslateArgs<'_>) -> Option<&str> {
        let count = args.plural_count();
        let context = args.context_suffix();

        for (language, rules) in self.chain.iter().zip(&self.rules) {
            let category = count.map(|count| plural::category(rules, count));

            for candidate in candidates(key, context, category, count) {
                if let Some(text) = self.lookup(language, namespace, &candidate) {
                    return Some(text);
                }
            }
        }

        None
    }

    /// One key lookup: fetched plugin bundles win over the embedded ones for the same
    /// `(language, namespace)` pair.
    fn lookup<'a>(&'a self, language: &str, namespace: &str, key: &str) -> Option<&'a str> {
        self.plugins
            .as_deref()
            .and_then(|plugins| plugins.lookup(language, namespace, key))
            .or_else(|| self.bundles.lookup(language, namespace, key))
    }

    fn render(
        &self,
        text: &str,
        namespace: &str,
        args: &TranslateArgs<'_>,
        depth: usize,
    ) -> String {
        let interpolated = crate::interpolate::render(text, args, &self.formatter);
        // i18next `skipOnVariables`: a `$t(` brought in by a value turns nesting off.
        if interpolated.matches("$t(").count() > text.matches("$t(").count() {
            return interpolated;
        }
        self.nest(&interpolated, namespace, args, depth)
    }

    fn nest(&self, input: &str, namespace: &str, args: &TranslateArgs<'_>, depth: usize) -> String {
        if depth == 0 {
            return input.to_owned();
        }

        // shortcut: `$t()` arguments cannot contain parentheses or the i18next
        // options object; the upstream bundles use plain keys only. Upgrade if a
        // plugin locale ships `$t(key, {"count": ...})`.
        let mut output = String::with_capacity(input.len());
        let mut rest = input;

        while let Some(start) = rest.find("$t(") {
            output.push_str(&rest[..start]);
            let after = &rest[start + 3..];

            let Some(end) = after.find(')') else {
                output.push_str(&rest[start..]);
                return output;
            };

            let nested = self.translate(namespace, after[..end].trim(), args, depth - 1);
            output.push_str(&nested);
            rest = &after[end + 1..];
        }

        output.push_str(rest);
        output
    }
}

impl fmt::Debug for I18n {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("I18n")
            .field("language", &self.language)
            .finish_non_exhaustive()
    }
}

/// The i18next fallback chain: the active language, then `en` when it differs.
fn language_chain(language: &str) -> Vec<String> {
    let mut chain = vec![language.to_owned()];
    if language != DEFAULT_LANGUAGE {
        chain.push(DEFAULT_LANGUAGE.to_owned());
    }
    chain
}

/// A built-in code keeps its canonical casing; a plugin-contributed code is kept as given because
/// the shell validated it against `/static/i18n/languages.json` and normalizing would collapse
/// `pt-PT` to the built-in `pt`.
fn canonical_language(language: &str) -> String {
    crate::SUPPORTED_LANGUAGES
        .iter()
        .map(|(code, _)| *code)
        .find(|code| code.eq_ignore_ascii_case(language))
        .unwrap_or(language)
        .to_owned()
}

/// Splits a `namespace:key` prefix. A key containing `$t(` is left intact, like
/// i18next's `extractFromKey` nesting guard.
fn split_namespace<'a>(namespace: &'a str, key: &'a str) -> (&'a str, &'a str) {
    if key.contains("$t(") {
        return (namespace, key);
    }

    match key.split_once(':') {
        Some((prefix, rest)) if !prefix.is_empty() => (prefix, rest),
        _ => (namespace, key),
    }
}

/// Keys tried in i18next order: context+zero, context+plural, context, zero,
/// plural, then the plain key. (`Translator.resolve` builds
/// `[key, plural, zero, context, contextPlural, contextZero]` and pops.)
fn candidates(
    key: &str,
    context: Option<&str>,
    category: Option<icu_plurals::PluralCategory>,
    count: Option<f64>,
) -> Vec<String> {
    let mut keys = Vec::with_capacity(6);
    let is_zero = count == Some(0.0);

    if let Some(context) = context {
        let contextual = format!("{key}_{context}");
        if is_zero {
            keys.push(format!("{contextual}_zero"));
        }
        if let Some(category) = category {
            keys.push(format!("{contextual}{}", suffix(category)));
        }
        keys.push(contextual);
    }

    if is_zero {
        keys.push(format!("{key}_zero"));
    }
    if let Some(category) = category {
        keys.push(format!("{key}{}", suffix(category)));
    }
    keys.push(key.to_owned());

    keys
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundles::test_bundles;

    const EN: &str = r#"{
        "plain": "Plain",
        "greeting": "Hello {{name}}",
        "files_one": "{{count, number}} file",
        "files_other": "{{count, number}} files",
        "files_zero": "no files",
        "files_many": "{{count, number}} files (many)",
        "item_one": "item",
        "item_other": "items",
        "nested": "See $t(plain)",
        "nested_ns": "See $t(other:value)",
        "nested_count": "Total: $t(item)",
        "context_male": "He",
        "context_female": "She",
        "context_male_zero": "No men",
        "context_male_one": "One man",
        "context_male_other": "{{count}} men",
        "flat.key": "Flat",
        "group": {"inner": "Inner"},
        "limited": "Limited",
        "limited.items": "{{count}} items"
    }"#;

    const PT: &str = r#"{
        "plain": "Simples",
        "greeting": "Ola {{name}}",
        "files_one": "{{count, number}} arquivo",
        "files_other": "{{count, number}} arquivos",
        "nested": "Veja $t(plain)"
    }"#;

    const OTHER: &str = r#"{"value": "Other value"}"#;

    fn i18n(language: &str) -> I18n {
        let bundles = Box::leak(Box::new(test_bundles(&[
            ("en", "test", EN),
            ("pt", "test", PT),
            ("en", "other", OTHER),
        ])));
        I18n::with_bundles(language, bundles)
    }

    fn t(language: &str, key: &str, args: &TranslateArgs<'_>) -> String {
        i18n(language).t("test", key, args)
    }

    #[test]
    fn translates_nested_and_flat_keys() {
        assert_eq!(t("en", "plain", &TranslateArgs::new()), "Plain");
        assert_eq!(t("en", "group.inner", &TranslateArgs::new()), "Inner");
        assert_eq!(t("en", "flat.key", &TranslateArgs::new()), "Flat");
        assert_eq!(
            t("en", "limited.items", &TranslateArgs::new()),
            "{{count}} items"
        );
    }

    #[test]
    fn interpolates_variables() {
        assert_eq!(
            t("en", "greeting", &TranslateArgs::new().var("name", "Ada")),
            "Hello Ada"
        );
    }

    #[test]
    fn uses_the_fallback_language_per_key() {
        assert_eq!(
            t("pt", "greeting", &TranslateArgs::new().var("name", "Ada")),
            "Ola Ada"
        );
        assert_eq!(t("pt", "plain", &TranslateArgs::new()), "Simples");
        assert_eq!(t("pt", "context_female", &TranslateArgs::new()), "She");
    }

    #[test]
    fn selects_plural_suffixes_in_the_active_language() {
        assert_eq!(t("en", "files", &TranslateArgs::new().count(1.0)), "1 file");
        assert_eq!(
            t("en", "files", &TranslateArgs::new().count(2.0)),
            "2 files"
        );
        assert_eq!(
            t("pt", "files", &TranslateArgs::new().count(1.0)),
            "1 arquivo"
        );
        assert_eq!(
            t("pt", "files", &TranslateArgs::new().count(2.0)),
            "2 arquivos"
        );
    }

    #[test]
    fn treats_boolean_counts_like_intl() {
        assert_eq!(
            t("en", "files", &TranslateArgs::new().var("count", true)),
            "1 file"
        );
        assert_eq!(
            t("en", "files", &TranslateArgs::new().var("count", false)),
            "no files"
        );
    }

    #[test]
    fn prefers_zero_suffix_for_count_zero() {
        assert_eq!(
            t("en", "files", &TranslateArgs::new().count(0.0)),
            "no files"
        );
    }

    #[test]
    fn formats_plural_counts_with_locale_grouping() {
        assert_eq!(
            t("en", "files", &TranslateArgs::new().count(1234.0)),
            "1,234 files"
        );
        assert_eq!(
            t("pt", "files", &TranslateArgs::new().count(1234.0)),
            "1.234 arquivos"
        );
    }

    #[test]
    fn selects_context_suffixes_before_plurals() {
        assert_eq!(
            t("en", "context", &TranslateArgs::new().context("male")),
            "He"
        );
        assert_eq!(
            t("en", "context", &TranslateArgs::new().context("female")),
            "She"
        );
        assert_eq!(
            t(
                "en",
                "context",
                &TranslateArgs::new().context("male").count(1.0)
            ),
            "One man"
        );
        assert_eq!(
            t(
                "en",
                "context",
                &TranslateArgs::new().context("male").count(3.0)
            ),
            "3 men"
        );
    }

    #[test]
    fn resolves_nested_translations_in_the_same_namespace() {
        assert_eq!(t("en", "nested", &TranslateArgs::new()), "See Plain");
        assert_eq!(t("pt", "nested", &TranslateArgs::new()), "Veja Simples");
    }

    #[test]
    fn resolves_nested_translations_with_a_namespace_prefix() {
        assert_eq!(
            t("en", "nested_ns", &TranslateArgs::new()),
            "See Other value"
        );
    }

    #[test]
    fn does_not_nest_translations_from_variable_values() {
        let args = TranslateArgs::new().var("name", "$t(plain)");
        assert_eq!(t("en", "greeting", &args), "Hello $t(plain)");
    }

    #[test]
    fn passes_count_through_nested_translations() {
        assert_eq!(
            t("en", "nested_count", &TranslateArgs::new().count(2.0)),
            "Total: items"
        );
    }

    #[test]
    fn missing_keys_return_the_key_without_the_prefix() {
        assert_eq!(t("en", "missing.key", &TranslateArgs::new()), "missing.key");
        assert_eq!(t("en", "common:missing", &TranslateArgs::new()), "missing");
        assert_eq!(t("en", "nope:key", &TranslateArgs::new()), "key");
    }

    #[test]
    fn normalizes_the_language_and_falls_back_for_unknown_codes() {
        assert_eq!(i18n("pt-BR").language(), "pt");
        assert_eq!(i18n("xx").language(), "en");
        assert_eq!(i18n("zh-TW").language(), "zh-TW");
        assert_eq!(i18n("ar").direction(), Direction::Rtl);
    }

    #[test]
    fn plugin_bundles_override_embedded_keys_and_fall_back_to_english() {
        let mut plugins = PluginResources::new();
        plugins.insert_json(
            "xx",
            "common",
            r#"{"allOperators": "All operators (plugin)", "pluginOnly": "Plugin only"}"#,
        );
        let i18n = I18n::with_plugins("xx", Rc::new(plugins));

        assert_eq!(i18n.language(), "xx");
        assert_eq!(
            i18n.t("common", "allOperators", &TranslateArgs::new()),
            "All operators (plugin)"
        );
        assert_eq!(
            i18n.t("common", "pluginOnly", &TranslateArgs::new()),
            "Plugin only"
        );
        assert_eq!(
            i18n.t("common", "modal.confirm", &TranslateArgs::new()),
            "Confirm",
            "keys the plugin omits fall back to embedded English"
        );
        assert_eq!(
            i18n.t("common", "does.not.exist", &TranslateArgs::new()),
            "does.not.exist"
        );
    }

    #[test]
    fn plugin_region_and_unknown_codes_stay_selected() {
        let i18n = I18n::with_plugins("pt-PT", Rc::new(PluginResources::new()));
        assert_eq!(i18n.language(), "pt-PT");
        assert_eq!(
            i18n.t("common", "modal.confirm", &TranslateArgs::new()),
            "Confirm"
        );

        let i18n = I18n::with_plugins("cy", Rc::new(PluginResources::new()));
        assert_eq!(i18n.language(), "cy");
        assert_eq!(i18n.direction(), Direction::Ltr);
        assert_eq!(
            i18n.t("common", "allOperators", &TranslateArgs::new()),
            "All Operators"
        );
    }

    #[test]
    fn plugin_bundles_can_override_a_built_in_language() {
        let mut plugins = PluginResources::new();
        plugins.insert_json(
            "pt",
            "common",
            r#"{"allOperators": "Todos os operadores (plugin)"}"#,
        );
        let i18n = I18n::with_plugins("pt", Rc::new(plugins));

        assert_eq!(i18n.language(), "pt");
        assert_eq!(
            i18n.t("common", "allOperators", &TranslateArgs::new()),
            "Todos os operadores (plugin)"
        );
        assert_eq!(
            i18n.t("common", "modal.confirm", &TranslateArgs::new()),
            "Confirmar"
        );
    }
    #[test]
    fn recursive_nesting_stops_at_the_depth_limit() {
        let bundles = Box::leak(Box::new(test_bundles(&[(
            "en",
            "test",
            r#"{"loop": "$t(loop)"}"#,
        )])));
        let i18n = I18n::with_bundles("en", bundles);
        assert_eq!(i18n.t("test", "loop", &TranslateArgs::new()), "$t(loop)");
    }
}
