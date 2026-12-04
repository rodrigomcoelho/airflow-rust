//! `{{variable}}` and `{{variable, number}}` interpolation.
//!
//! Upstream: i18next 26.5.12 `Interpolator.interpolate` plus the custom
//! `missingInterpolationHandler` in
//! `apache/airflow@3.4.0:airflow-core/src/airflow/ui/src/i18n/config.ts`.
//! The handler renders an explicitly passed `undefined` value as blank but
//! keeps the placeholder when the variable was not passed at all.

use icu_decimal::DecimalFormatter;

use crate::resolver::{TranslateArgs, Value};

/// Replaces every `{{expression}}` in `input` with its value.
pub(crate) fn render(
    input: &str,
    args: &TranslateArgs<'_>,
    formatter: &DecimalFormatter,
) -> String {
    let mut output = String::with_capacity(input.len());
    let mut rest = input;

    // shortcut: i18next also understands `{{- name}}` (unescaped) and dotted
    // variable paths; the upstream bundles use neither, so only exact names and
    // the `number` format are implemented.
    while let Some(start) = rest.find("{{") {
        output.push_str(&rest[..start]);
        let after = &rest[start + 2..];

        let Some(end) = after.find("}}") else {
            output.push_str(&rest[start..]);
            return output;
        };

        let expression = &after[..end];
        match value(expression, args, formatter) {
            Some(rendered) => output.push_str(&rendered),
            None => output.push_str(&rest[start..start + 2 + end + 2]),
        }
        rest = &after[end + 2..];
    }

    output.push_str(rest);
    output
}

fn value(
    expression: &str,
    args: &TranslateArgs<'_>,
    formatter: &DecimalFormatter,
) -> Option<String> {
    let mut parts = expression.splitn(2, ',');
    let name = parts.next().unwrap_or_default().trim();
    let format = parts
        .next()
        .map(str::trim)
        .filter(|format| !format.is_empty());

    let value = args.get(name)?;

    match value {
        Value::Undefined => Some(String::new()),
        Value::Text(text) => {
            if format == Some("number") {
                return Some(match text.parse::<f64>() {
                    Ok(number) => crate::number::format(formatter, number),
                    Err(_) => (*text).to_owned(),
                });
            }
            Some((*text).to_owned())
        }
        Value::Bool(boolean) => Some(match format {
            Some("number") => crate::number::format(formatter, if *boolean { 1.0 } else { 0.0 }),
            _ => boolean.to_string(),
        }),
        Value::Number(number) => Some(match format {
            Some("number") => crate::number::format(formatter, *number),
            // i18next warns about an unknown formatter and returns the raw value.
            _ => number.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::number;

    fn args<'a>(values: &'a [(&'a str, Value<'a>)]) -> TranslateArgs<'a> {
        values
            .iter()
            .fold(TranslateArgs::new(), |args, (name, value)| {
                args.var(name, *value)
            })
    }

    fn render_en(input: &str, values: &[(&str, Value<'_>)]) -> String {
        render(input, &args(values), &number::formatter("en"))
    }

    #[test]
    fn replaces_plain_variables() {
        assert_eq!(
            render_en("Hello {{name}}!", &[("name", Value::Text("Airflow"))]),
            "Hello Airflow!"
        );
    }

    #[test]
    fn trims_spaces_inside_placeholders() {
        assert_eq!(
            render_en("{{ name }}", &[("name", Value::Text("ok"))]),
            "ok"
        );
    }

    #[test]
    fn formats_numbers_with_locale_grouping() {
        assert_eq!(
            render_en(
                "{{count, number}} Tasks",
                &[("count", Value::Number(1234.0))]
            ),
            "1,234 Tasks"
        );
    }

    #[test]
    fn keeps_unformatted_numbers_plain() {
        assert_eq!(
            render_en("{{count}}", &[("count", Value::Number(1234.0))]),
            "1234"
        );
    }

    #[test]
    fn formats_fractional_numbers_with_at_most_three_digits() {
        assert_eq!(
            render_en("{{value, number}}", &[("value", Value::Number(1.23456))]),
            "1.235"
        );
    }

    #[test]
    fn missing_variables_keep_the_placeholder() {
        assert_eq!(
            render_en("{{current, number}} of 5", &[]),
            "{{current, number}} of 5"
        );
    }

    #[test]
    fn explicitly_undefined_variables_render_blank() {
        assert_eq!(
            render_en(
                "{{current, number}} of {{total, number}}",
                &[("current", Value::Undefined), ("total", Value::Number(5.0))]
            ),
            " of 5"
        );
    }

    #[test]
    fn renders_booleans_like_javascript() {
        assert_eq!(
            render_en("{{flag}}", &[("flag", Value::Bool(true))]),
            "true"
        );
        assert_eq!(
            render_en("{{flag, number}}", &[("flag", Value::Bool(false))]),
            "0"
        );
    }

    #[test]
    fn unknown_formatters_return_the_raw_value() {
        assert_eq!(
            render_en("{{count, currency}}", &[("count", Value::Number(12.0))]),
            "12"
        );
    }

    #[test]
    fn leaves_unclosed_placeholders_untouched() {
        assert_eq!(render_en("hello {{name", &[]), "hello {{name");
    }

    #[test]
    fn replaces_every_occurrence() {
        assert_eq!(render_en("{{a}} {{a}}", &[("a", Value::Text("x"))]), "x x");
    }
}
