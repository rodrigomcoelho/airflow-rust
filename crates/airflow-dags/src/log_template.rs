//! `render_task_log_filename` (`utils/log/task_log_address.py`): a run's pinned `log_template`
//! rendered with Jinja when it contains `{{`, else with Python's `str.format`, and the regional
//! `log_position` inserted as the parent folder unless the template consumes it.

use std::collections::BTreeMap;

use minijinja::value::ValueKind;
use minijinja::{Environment, Value};
use serde_json::Value as Json;

/// The inputs `prepare_task_log_contexts` gathers for one try.
pub struct Context<'a> {
    /// The `task_instance` row as JSON (`row_to_json`); `ti.<column>` in a Jinja template.
    pub ti: &'a Json,
    pub dag_id: &'a str,
    pub task_id: &'a str,
    pub run_id: &'a str,
    pub try_number: i32,
    pub map_index: i32,
    /// `(run.logical_date or run.run_after).isoformat()`, `ts` in Jinja.
    pub logical_date: String,
    pub data_interval_start: String,
    pub data_interval_end: String,
    pub log_position: &'a str,
}

/// Whether [`render`] reproduces the template: any Jinja template, or a `str.format` one whose
/// fields are bare names (a conversion or format spec runs Python's formatter).
pub fn supported(template: &str) -> bool {
    template.contains("{{") || format_fields(template).is_ok()
}

pub fn render(template: &str, context: &Context) -> Result<String, String> {
    let (filename, consumes_position) = if template.contains("{{") {
        jinja(template, context)?
    } else {
        let fields = format_fields(template)?;
        (
            python_format(template, context)?,
            fields.iter().any(|field| field == "log_position"),
        )
    };
    if context.log_position.is_empty() || consumes_position {
        return Ok(filename);
    }
    Ok(with_position(&filename, context.log_position))
}

/// `str(PurePosixPath(filename).parent / position / PurePosixPath(filename).name)`: pathlib
/// drops empty and `.` parts.
fn with_position(filename: &str, position: &str) -> String {
    let root = if filename.starts_with('/') { "/" } else { "" };
    let mut parts: Vec<&str> = filename
        .split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .collect();
    let name = parts.pop().unwrap_or_default();
    parts.push(position);
    if !name.is_empty() {
        parts.push(name);
    }
    format!("{root}{}", parts.join("/"))
}

/// A `ti` attribute as Jinja sees it: timestamps print like Python's `str(datetime)`.
/// shortcut: datetimes are strings, so `ti.start_date.strftime(...)` does not render; upgrade if
/// a deployment's template calls datetime methods.
fn attribute(value: &Json) -> Value {
    match value {
        Json::Null => Value::from(()),
        Json::Bool(flag) => Value::from(*flag),
        Json::Number(number) => number
            .as_i64()
            .map(Value::from)
            .or_else(|| number.as_f64().map(Value::from))
            .unwrap_or_default(),
        Json::String(text) => match crate::dag_list::parse_datetime(text) {
            Some(when) if text.len() >= 19 && text.as_bytes()[10] == b'T' => {
                Value::from(crate::dags_write::python_isoformat(when).replacen('T', " ", 1))
            }
            _ => Value::from(text.as_str()),
        },
        other => Value::from(other.to_string()),
    }
}

fn jinja(template: &str, context: &Context) -> Result<(String, bool), String> {
    let mut env = Environment::new();
    env.set_unknown_method_callback(minijinja_contrib::pycompat::unknown_method_callback);
    // Jinja prints Python's reprs: `None`, `True`, `False`.
    env.set_formatter(|out, state, value| match value.kind() {
        ValueKind::None => out.write_str("None").map_err(Into::into),
        ValueKind::Bool => out
            .write_str(if value.is_true() { "True" } else { "False" })
            .map_err(Into::into),
        _ => minijinja::escape_formatter(out, state, value),
    });
    let compiled = env
        .template_from_str(template)
        .map_err(|err| err.to_string())?;
    let consumes_position = compiled
        .undeclared_variables(false)
        .contains("log_position");
    let mut ti: BTreeMap<String, Value> = context
        .ti
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, value)| (key.clone(), attribute(value)))
        .collect();
    // The `TaskInstance` properties a row does not hold (`models/taskinstance.py:1425-1443`).
    let column = |name: &str| context.ti.get(name).filter(|value| !value.is_null());
    let region_index = context
        .ti
        .get("region_index")
        .and_then(Json::as_i64)
        .unwrap_or(-1);
    let rendered = column("rendered_map_index")
        .map(attribute)
        .unwrap_or_else(|| {
            if region_index >= 0 {
                Value::from(region_index.to_string())
            } else {
                Value::from(())
            }
        });
    let display = column("task_display_name")
        .or(column("task_id"))
        .map(attribute)
        .unwrap_or_default();
    let operator = column("custom_operator_name")
        .filter(|name| name.as_str() != Some(""))
        .or(column("operator"))
        .map(attribute)
        .unwrap_or_default();
    ti.insert("rendered_map_index".into(), rendered);
    ti.insert("task_display_name".into(), display);
    ti.insert("operator_name".into(), operator);
    ti.insert("map_index".into(), Value::from(context.map_index));
    let values = BTreeMap::from([
        ("ti", Value::from(ti)),
        ("ts", Value::from(context.logical_date.as_str())),
        ("try_number", Value::from(context.try_number)),
        ("log_position", Value::from(context.log_position)),
    ]);
    let filename = compiled.render(values).map_err(|err| err.to_string())?;
    Ok((filename, consumes_position))
}

/// The replacement fields of a `str.format` template; `Err` for anything but bare names.
fn format_fields(template: &str) -> Result<Vec<String>, String> {
    let mut fields = Vec::new();
    let mut chars = template.chars().peekable();
    while let Some(next) = chars.next() {
        match next {
            '{' => {
                let field: String = chars.by_ref().take_while(|c| *c != '}').collect();
                if !template.contains(&format!("{{{field}}}")) {
                    return Err("Single '{' encountered in format string".into());
                }
                if field.is_empty() || !field.chars().all(|c| c.is_alphanumeric() || c == '_') {
                    return Err(format!("unsupported format field {{{field}}}"));
                }
                fields.push(field);
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
            }
            '}' => return Err("Single '}' encountered in format string".into()),
            _ => {}
        }
    }
    Ok(fields)
}

fn python_format(template: &str, context: &Context) -> Result<String, String> {
    let value = |field: &str| -> Result<String, String> {
        Ok(match field {
            "dag_id" => context.dag_id.to_string(),
            "task_id" => context.task_id.to_string(),
            "run_id" => context.run_id.to_string(),
            "data_interval_start" => context.data_interval_start.clone(),
            "data_interval_end" => context.data_interval_end.clone(),
            "logical_date" => context.logical_date.clone(),
            "try_number" => context.try_number.to_string(),
            "log_position" => context.log_position.to_string(),
            other => return Err(format!("KeyError: '{other}'")),
        })
    };
    let mut out = String::new();
    let mut chars = template.chars().peekable();
    while let Some(next) = chars.next() {
        match next {
            '{' => {
                let field: String = chars.by_ref().take_while(|c| *c != '}').collect();
                out.push_str(&value(&field)?);
            }
            '}' => {
                chars.next();
                out.push('}');
            }
            other => out.push(other),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn context<'a>(ti: &'a Json, map_index: i32, log_position: &'a str) -> Context<'a> {
        Context {
            ti,
            dag_id: "d",
            task_id: "t",
            run_id: "r:1",
            try_number: 2,
            map_index,
            logical_date: "2026-11-19T00:00:00+00:00".into(),
            data_interval_start: String::new(),
            data_interval_end: "2026-11-20T00:00:00+00:00".into(),
            log_position,
        }
    }

    fn ti() -> Json {
        json!({"dag_id": "d", "task_id": "t", "run_id": "r:1", "try_number": 3, "hostname": null,
               "start_date": "2026-11-19T00:00:01.5+00:00", "pool": "default_pool"})
    }

    #[test]
    fn the_built_in_template_renders_its_if_and_default() {
        let template = "dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/\
{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}\
attempt={{ try_number|default(ti.try_number) }}.log";
        let ti = ti();
        assert_eq!(
            render(template, &context(&ti, -1, "")).unwrap(),
            "dag_id=d/run_id=r:1/task_id=t/attempt=2.log"
        );
        assert_eq!(
            render(template, &context(&ti, 4, "pass=1")).unwrap(),
            "dag_id=d/run_id=r:1/task_id=t/map_index=4/pass=1/attempt=2.log"
        );
        assert_eq!(
            render(
                "{{ ti.dag_id }}/{{ ti.task_id }}/{{ ts }}/{{ try_number }}.log",
                &context(&ti, -1, "")
            )
            .unwrap(),
            "d/t/2026-11-19T00:00:00+00:00/2.log"
        );
    }

    #[test]
    fn jinja_prints_python_values_and_runs_filters_and_string_methods() {
        let ti = ti();
        let rendered = render(
            "{{ ti.dag_id|upper }}/{{ ti.run_id.replace(':', '_') }}/{{ ti.hostname }}/{{ ti.missing }}/\
{{ ti.start_date }}/{{ ti.pool == 'default_pool' }}.log",
            &context(&ti, -1, ""),
        )
        .unwrap();
        assert_eq!(
            rendered,
            "D/r_1/None//2026-11-19 00:00:01.500000+00:00/True.log"
        );
    }

    #[test]
    fn computed_properties_and_pathlib_parts_follow_python() {
        let ti = json!({"task_id": "t", "task_display_name": null, "rendered_map_index": null,
                        "region_index": 3, "operator": "BashOperator", "custom_operator_name": ""});
        assert_eq!(
            render(
                "{{ ti.task_display_name }}/{{ ti.rendered_map_index }}/{{ ti.operator_name }}.log",
                &context(&ti, -1, "")
            )
            .unwrap(),
            "t/3/BashOperator.log"
        );
        assert_eq!(with_position("a//./b/x.log", "pass=1"), "a/b/pass=1/x.log");
        assert_eq!(with_position("/x.log", "pass=1"), "/pass=1/x.log");
        assert_eq!(with_position("x.log", "pass=1"), "pass=1/x.log");
    }

    #[test]
    fn a_template_that_uses_log_position_places_it_itself() {
        let ti = ti();
        assert_eq!(
            render(
                "{{ ti.dag_id }}/{{ log_position }}/x.log",
                &context(&ti, -1, "pass=0")
            )
            .unwrap(),
            "d/pass=0/x.log"
        );
        assert_eq!(
            render(
                "{dag_id}/{log_position}/{try_number}.log",
                &context(&ti, -1, "pass=0")
            )
            .unwrap(),
            "d/pass=0/2.log"
        );
    }

    #[test]
    fn str_format_takes_bare_fields_only() {
        let ti = ti();
        assert_eq!(
            render(
                "{dag_id}/{run_id}/{data_interval_end}}}{try_number}.log",
                &context(&ti, -1, "pass=1")
            )
            .unwrap(),
            "d/r:1/pass=1/2026-11-20T00:00:00+00:00}2.log"
        );
        assert!(supported("{dag_id}/{try_number}.log"));
        assert!(!supported("{dag_id!r}/{try_number:03d}.log"));
        assert!(render("{nope}.log", &context(&ti, -1, "")).is_err());
        assert!(render("a}b.log", &context(&ti, -1, "")).is_err());
        assert!(!supported("{dag_id.log"));
    }
}
