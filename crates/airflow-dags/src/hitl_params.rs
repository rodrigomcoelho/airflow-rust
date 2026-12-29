//! HITL answer validation (`core_api/routes/public/hitl.py:_validate_params_input`).
//!
//! The reference builds a `SerializedParamsDict` from `params_input` and validates each value
//! with `jsonschema.validate(value, schema, format_checker=FormatChecker())`. This module keeps
//! the same key check, the same per-param error wrapper, the first line of every
//! `ValidationError`/`SchemaError` message, and the draft 2020-12 semantics (including the
//! draft-07 tuple [`items`](https://json-schema.org/draft-07/json-schema-validation) shape when
//! `$schema` names an older draft). Patterns use `fancy-regex` so lookaround and backreferences
//! work like Python's `re`; unresolved external `$ref`s are rejected without network access and
//! `unevaluatedProperties`/`unevaluatedItems` cover the direct property/item locations.

use std::cmp::Ordering;
use std::net::{Ipv4Addr, Ipv6Addr};

use chrono::{Datelike, NaiveDate};
use fancy_regex::Regex;
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::query::percent_decode;

const MAX_DEPTH: usize = 512;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Draft202012,
    Draft7,
    Draft4,
}

fn mode_for(schema: &Value) -> Mode {
    let uri = schema.get("$schema").and_then(Value::as_str).unwrap_or("#");
    let path = uri
        .split("json-schema.org/")
        .nth(1)
        .unwrap_or("")
        .trim_end_matches(['#', '/']);
    match path {
        "draft-03/schema" | "draft-04/schema" => Mode::Draft4,
        "draft-06/schema" | "draft-07/schema" => Mode::Draft7,
        _ => Mode::Draft202012,
    }
}
const TYPES: [&str; 7] = [
    "array", "boolean", "integer", "null", "number", "object", "string",
];

/// `_validate_params_input`: empty `params` or `params_input` skips validation; otherwise the
/// answers must name exactly the declared params and each value must pass its JSON Schema.
pub fn validate_params_input(params: &Value, params_input: &Value) -> Result<(), String> {
    let (Some(params), Some(params_input)) = (params.as_object(), params_input.as_object()) else {
        return Ok(());
    };
    if params.is_empty() || params_input.is_empty() {
        return Ok(());
    }
    if params.len() != params_input.len()
        || params.keys().any(|key| !params_input.contains_key(key))
    {
        let mut param_keys: Vec<&str> = params.keys().map(String::as_str).collect();
        let mut input_keys: Vec<&str> = params_input.keys().map(String::as_str).collect();
        param_keys.sort_unstable();
        input_keys.sort_unstable();
        return Err(format!(
            "params_input {} does not match params {}.",
            py_repr_strings(&input_keys),
            py_repr_strings(&param_keys)
        ));
    }
    for (key, value) in params_input {
        let Some(schema) = params
            .get(key)
            .and_then(Value::as_object)
            .and_then(|spec| spec.get("schema"))
            .filter(|schema| schema.is_object())
        else {
            continue;
        };
        let mode = mode_for(schema);
        check_schema(schema, mode, 0)
            .and_then(|()| validate_value(value, schema, schema, mode, 0))
            .map_err(|message| format!("Invalid input for param {key}: {message}"))?;
    }
    Ok(())
}

/// `str(jsonschema.ValidationError)` of `jsonschema.validate(value, schema)`, for Dag run params.
///
/// shortcut: the "Failed validating ... On instance" block is written only for a keyword of the
/// schema itself (nested and combinator errors keep the first line), and `pprint`'s wrapping at
/// 72 columns is not reproduced; extend when a client depends on the whole text.
pub(crate) fn validate_instance(value: &Value, schema: &Value) -> Result<(), String> {
    let mode = mode_for(schema);
    check_schema(schema, mode, 0)?;
    let Some(error) = best_match(validate_node(value, schema, schema, mode, 0, &[])?) else {
        return Ok(());
    };
    let top_level = error.path.is_empty()
        && schema.as_object().is_some_and(|object| {
            object.contains_key(error.validator)
                && !["$ref", "allOf", "anyOf", "oneOf"]
                    .iter()
                    .any(|key| object.contains_key(*key))
        });
    if !top_level {
        return Err(error.message);
    }
    Err(format!(
        "{}\n\nFailed validating '{}' in schema:\n    {}\n\nOn instance:\n    {}",
        error.message,
        error.validator,
        py_repr(&sorted(schema)),
        py_repr(&sorted(value))
    ))
}

/// `pprint` prints dictionaries with sorted keys.
fn sorted(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
        Value::Object(object) => {
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), sorted(&object[key])))
                    .collect(),
            )
        }
        other => other.clone(),
    }
}

fn validate_value(
    instance: &Value,
    schema: &Value,
    root: &Value,
    mode: Mode,
    depth: usize,
) -> Result<(), String> {
    let errors = validate_node(instance, schema, root, mode, depth, &[])?;
    match best_match(errors) {
        Some(error) => Err(error.message),
        None => Ok(()),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PathPart {
    Key(String),
    Index(usize),
}

#[derive(Clone, Debug)]
struct Error {
    message: String,
    path: Vec<PathPart>,
    validator: &'static str,
    matches_type: bool,
    context: Vec<Error>,
}

impl Error {
    fn new(
        message: String,
        path: Vec<PathPart>,
        validator: &'static str,
        schema: &Value,
        instance: &Value,
    ) -> Self {
        let matches_type = schema
            .as_object()
            .and_then(|object| object.get("type"))
            .is_some_and(|types| type_matches(instance, types));
        Self {
            message,
            path,
            validator,
            matches_type,
            context: Vec::new(),
        }
    }

    fn with_context(mut self, context: Vec<Error>) -> Self {
        self.context = context;
        self
    }
}

/// `jsonschema.exceptions.relevance`; `WEAK_MATCHES = {anyOf, oneOf}` and `STRONG_MATCHES` empty.
fn relevance(error: &Error) -> (i64, &[PathPart], bool, bool) {
    (
        -(error.path.len() as i64),
        &error.path,
        !matches!(error.validator, "anyOf" | "oneOf"),
        !error.matches_type,
    )
}

/// `jsonschema.exceptions.best_match`.
fn best_match(mut errors: Vec<Error>) -> Option<Error> {
    if errors.is_empty() {
        return None;
    }
    let mut best = 0;
    for index in 1..errors.len() {
        if relevance(&errors[index]) > relevance(&errors[best]) {
            best = index;
        }
    }
    let mut chosen = errors.swap_remove(best);
    while !chosen.context.is_empty() {
        let mut context = std::mem::take(&mut chosen.context);
        context.sort_by(|a, b| relevance(a).cmp(&relevance(b)));
        if context.len() >= 2 && relevance(&context[0]) == relevance(&context[1]) {
            return Some(chosen);
        }
        let next = context.remove(0);
        chosen = next;
    }
    Some(chosen)
}

fn validate_node(
    instance: &Value,
    schema: &Value,
    root: &Value,
    mode: Mode,
    depth: usize,
    path: &[PathPart],
) -> Result<Vec<Error>, String> {
    if depth > MAX_DEPTH {
        return Err("maximum recursion depth exceeded".to_string());
    }
    let Some(schema_object) = schema.as_object() else {
        if schema == &Value::Bool(false) {
            return Ok(vec![Error::new(
                format!("False schema does not allow {}", py_repr(instance)),
                path.to_vec(),
                "false",
                schema,
                instance,
            )]);
        }
        return Ok(Vec::new());
    };
    let mut errors = Vec::new();
    if let Some(reference) = schema_object.get("$ref").and_then(Value::as_str) {
        let target = resolve_ref(reference, root)?;
        errors.extend(validate_node(
            instance,
            target,
            root,
            mode,
            depth + 1,
            path,
        )?);
    }
    let mismatch = |message: String, validator: &'static str| {
        Error::new(message, path.to_vec(), validator, schema, instance)
    };
    if let Some(types) = schema_object.get("type")
        && !type_matches(instance, types)
    {
        let types = match types {
            Value::String(name) => py_repr(&Value::String(name.clone())),
            Value::Array(names) => names.iter().map(py_repr).collect::<Vec<_>>().join(", "),
            other => py_repr(other),
        };
        errors.push(mismatch(
            format!("{} is not of type {}", py_repr(instance), types),
            "type",
        ));
    }
    if let Some(values) = schema_object.get("enum").and_then(Value::as_array)
        && !values.iter().any(|value| json_equal(value, instance))
    {
        errors.push(mismatch(
            format!(
                "{} is not one of {}",
                py_repr(instance),
                py_repr(&Value::Array(values.clone()))
            ),
            "enum",
        ));
    }
    if let Some(expected) = schema_object.get("const")
        && !json_equal(expected, instance)
    {
        errors.push(mismatch(
            format!("{} was expected", py_repr(expected)),
            "const",
        ));
    }
    validate_numeric(instance, schema_object, mode, path, &mut errors, schema);
    validate_string(instance, schema_object, path, &mut errors, schema);
    validate_array(
        instance,
        schema_object,
        root,
        mode,
        depth,
        path,
        &mut errors,
        schema,
    )?;
    validate_object(
        instance,
        schema_object,
        root,
        mode,
        depth,
        path,
        &mut errors,
        schema,
    )?;
    validate_combinators(
        instance,
        schema_object,
        root,
        mode,
        depth,
        path,
        &mut errors,
        schema,
    )?;
    Ok(errors)
}

fn validate_numeric(
    instance: &Value,
    schema: &Map<String, Value>,
    mode: Mode,
    path: &[PathPart],
    errors: &mut Vec<Error>,
    full_schema: &Value,
) {
    let Some(instance_value) = number_value(instance) else {
        return;
    };
    let mut check = |keyword: &'static str, failed: bool, message: String| {
        if failed {
            errors.push(Error::new(
                message,
                path.to_vec(),
                keyword,
                full_schema,
                instance,
            ));
        }
    };
    if let Some(limit) = schema.get("minimum")
        && compare_numbers(instance, limit) == Some(Ordering::Less)
    {
        check(
            "minimum",
            true,
            format!(
                "{} is less than the minimum of {}",
                py_repr(instance),
                py_repr(limit)
            ),
        );
    }
    if let Some(limit) = schema.get("maximum")
        && compare_numbers(instance, limit) == Some(Ordering::Greater)
    {
        check(
            "maximum",
            true,
            format!(
                "{} is greater than the maximum of {}",
                py_repr(instance),
                py_repr(limit)
            ),
        );
    }
    if mode == Mode::Draft4 {
        if schema.get("exclusiveMinimum") == Some(&Value::Bool(true))
            && let Some(limit) = schema.get("minimum")
            && matches!(
                compare_numbers(instance, limit),
                Some(Ordering::Less | Ordering::Equal)
            )
        {
            check(
                "exclusiveMinimum",
                true,
                format!(
                    "{} is less than or equal to the minimum of {}",
                    py_repr(instance),
                    py_repr(limit)
                ),
            );
        }
        if schema.get("exclusiveMaximum") == Some(&Value::Bool(true))
            && let Some(limit) = schema.get("maximum")
            && matches!(
                compare_numbers(instance, limit),
                Some(Ordering::Greater | Ordering::Equal)
            )
        {
            check(
                "exclusiveMaximum",
                true,
                format!(
                    "{} is greater than or equal to the maximum of {}",
                    py_repr(instance),
                    py_repr(limit)
                ),
            );
        }
    } else {
        if let Some(limit) = schema.get("exclusiveMinimum")
            && matches!(
                compare_numbers(instance, limit),
                Some(Ordering::Less | Ordering::Equal)
            )
        {
            check(
                "exclusiveMinimum",
                true,
                format!(
                    "{} is less than or equal to the minimum of {}",
                    py_repr(instance),
                    py_repr(limit)
                ),
            );
        }
        if let Some(limit) = schema.get("exclusiveMaximum")
            && matches!(
                compare_numbers(instance, limit),
                Some(Ordering::Greater | Ordering::Equal)
            )
        {
            check(
                "exclusiveMaximum",
                true,
                format!(
                    "{} is greater than or equal to the maximum of {}",
                    py_repr(instance),
                    py_repr(limit)
                ),
            );
        }
    }
    if let Some(divisor) = schema.get("multipleOf").and_then(number_value)
        && divisor != 0.0
    {
        let failed = if schema.get("multipleOf").is_some_and(Value::is_f64) {
            let quotient = instance_value / divisor;
            quotient.fract() != 0.0
        } else {
            instance_value % divisor != 0.0
        };
        check(
            "multipleOf",
            failed,
            format!(
                "{} is not a multiple of {}",
                py_repr(instance),
                py_number(schema.get("multipleOf").unwrap_or(&Value::Null))
            ),
        );
    }
}

fn validate_string(
    instance: &Value,
    schema: &Map<String, Value>,
    path: &[PathPart],
    errors: &mut Vec<Error>,
    full_schema: &Value,
) {
    if let Some(text) = instance.as_str() {
        let length = text.chars().count() as i64;
        if let Some(minimum) = schema.get("minLength").and_then(integer_value)
            && length < minimum
        {
            let suffix = if minimum == 1 {
                "should be non-empty"
            } else {
                "is too short"
            };
            errors.push(Error::new(
                format!("{} {suffix}", py_repr(instance)),
                path.to_vec(),
                "minLength",
                full_schema,
                instance,
            ));
        }
        if let Some(maximum) = schema.get("maxLength").and_then(integer_value)
            && length > maximum
        {
            let suffix = if maximum == 0 {
                "is expected to be empty"
            } else {
                "is too long"
            };
            errors.push(Error::new(
                format!("{} {suffix}", py_repr(instance)),
                path.to_vec(),
                "maxLength",
                full_schema,
                instance,
            ));
        }
        if let Some(pattern) = schema.get("pattern").and_then(Value::as_str)
            && let Some(regex) = compile_pattern(pattern)
            && !pattern_is_match(&regex, text)
        {
            errors.push(Error::new(
                format!(
                    "{} does not match {}",
                    py_repr(instance),
                    py_repr(&Value::String(pattern.to_string()))
                ),
                path.to_vec(),
                "pattern",
                full_schema,
                instance,
            ));
        }
        if let Some(format) = schema.get("format").and_then(Value::as_str)
            && !format_ok(format, text)
        {
            errors.push(Error::new(
                format!(
                    "{} is not a {}",
                    py_repr(instance),
                    py_repr(&Value::String(format.to_string()))
                ),
                path.to_vec(),
                "format",
                full_schema,
                instance,
            ));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_array(
    instance: &Value,
    schema: &Map<String, Value>,
    root: &Value,
    mode: Mode,
    depth: usize,
    path: &[PathPart],
    errors: &mut Vec<Error>,
    full_schema: &Value,
) -> Result<(), String> {
    let Some(items) = instance.as_array() else {
        return Ok(());
    };
    let length = items.len() as i64;
    if let Some(minimum) = schema.get("minItems").and_then(integer_value)
        && length < minimum
    {
        let suffix = if minimum == 1 {
            "should be non-empty"
        } else {
            "is too short"
        };
        errors.push(Error::new(
            format!("{} {suffix}", py_repr(instance)),
            path.to_vec(),
            "minItems",
            full_schema,
            instance,
        ));
    }
    if let Some(maximum) = schema.get("maxItems").and_then(integer_value)
        && length > maximum
    {
        let suffix = if maximum == 0 {
            "is expected to be empty"
        } else {
            "is too long"
        };
        errors.push(Error::new(
            format!("{} {suffix}", py_repr(instance)),
            path.to_vec(),
            "maxItems",
            full_schema,
            instance,
        ));
    }
    if schema.get("uniqueItems") == Some(&Value::Bool(true)) && !unique(items) {
        errors.push(Error::new(
            format!("{} has non-unique elements", py_repr(instance)),
            path.to_vec(),
            "uniqueItems",
            full_schema,
            instance,
        ));
    }
    let mut prefix = 0;
    if mode == Mode::Draft7 {
        if let Some(Value::Array(tuple)) = schema.get("items") {
            prefix = tuple.len();
            for (index, (item, subschema)) in items.iter().zip(tuple).enumerate() {
                let mut child_path = path.to_vec();
                child_path.push(PathPart::Index(index));
                errors.extend(validate_node(
                    item,
                    subschema,
                    root,
                    mode,
                    depth + 1,
                    &child_path,
                )?);
            }
            if items.len() > tuple.len()
                && let Some(additional) = schema.get("additionalItems")
                && additional != &Value::Bool(true)
            {
                if additional == &Value::Bool(false) {
                    let extras = &items[tuple.len()..];
                    let joined = extras.iter().map(py_repr).collect::<Vec<_>>().join(", ");
                    let verb = if extras.len() == 1 { "was" } else { "were" };
                    errors.push(Error::new(
                        format!("Additional items are not allowed ({joined} {verb} unexpected)"),
                        path.to_vec(),
                        "additionalItems",
                        full_schema,
                        instance,
                    ));
                } else {
                    for (index, item) in items.iter().enumerate().skip(tuple.len()) {
                        let mut child_path = path.to_vec();
                        child_path.push(PathPart::Index(index));
                        errors.extend(validate_node(
                            item,
                            additional,
                            root,
                            mode,
                            depth + 1,
                            &child_path,
                        )?);
                    }
                }
            }
        } else if let Some(item_schema) = schema.get("items")
            && item_schema != &Value::Bool(true)
        {
            for (index, item) in items.iter().enumerate() {
                let mut child_path = path.to_vec();
                child_path.push(PathPart::Index(index));
                errors.extend(validate_node(
                    item,
                    item_schema,
                    root,
                    mode,
                    depth + 1,
                    &child_path,
                )?);
            }
        }
    } else {
        if let Some(prefix_items) = schema.get("prefixItems").and_then(Value::as_array) {
            prefix = prefix_items.len();
            for (index, (item, subschema)) in items.iter().zip(prefix_items).enumerate() {
                let mut child_path = path.to_vec();
                child_path.push(PathPart::Index(index));
                errors.extend(validate_node(
                    item,
                    subschema,
                    root,
                    mode,
                    depth + 1,
                    &child_path,
                )?);
            }
        }
        if let Some(item_schema) = schema.get("items") {
            if item_schema == &Value::Bool(false) && items.len() > prefix {
                let extra = items.len() - prefix;
                let extra_word = if prefix == 1 { "item" } else { "items" };
                let rest = if extra == 1 {
                    py_repr(&items[prefix])
                } else {
                    py_repr(&Value::Array(items[prefix..].to_vec()))
                };
                errors.push(Error::new(
                    format!(
                        "Expected at most {prefix} {extra_word} but found {extra} extra: {rest}"
                    ),
                    path.to_vec(),
                    "items",
                    full_schema,
                    instance,
                ));
            } else if item_schema != &Value::Bool(true) {
                for (index, item) in items.iter().enumerate().skip(prefix) {
                    let mut child_path = path.to_vec();
                    child_path.push(PathPart::Index(index));
                    errors.extend(validate_node(
                        item,
                        item_schema,
                        root,
                        mode,
                        depth + 1,
                        &child_path,
                    )?);
                }
            }
        }
    }
    if let Some(contains) = schema.get("contains") {
        let mut matches = 0usize;
        for item in items {
            if validate_node(item, contains, root, mode, depth + 1, path)?.is_empty() {
                matches += 1;
            }
        }
        let (minimum, maximum) = if mode == Mode::Draft202012 {
            (
                schema
                    .get("minContains")
                    .and_then(integer_value)
                    .unwrap_or(1)
                    .max(0) as usize,
                schema
                    .get("maxContains")
                    .and_then(integer_value)
                    .unwrap_or(length)
                    .max(0) as usize,
            )
        } else {
            (1, length.max(0) as usize)
        };
        if matches > maximum {
            errors.push(Error::new(
                format!("Too many items match the given schema (expected at most {maximum})"),
                path.to_vec(),
                "maxContains",
                full_schema,
                instance,
            ));
        } else if matches < minimum {
            let message = if matches == 0 {
                format!(
                    "{} does not contain items matching the given schema",
                    py_repr(instance)
                )
            } else {
                format!(
                    "Too few items match the given schema (expected at least {minimum} but only {matches} matched)"
                )
            };
            errors.push(Error::new(
                message,
                path.to_vec(),
                "contains",
                full_schema,
                instance,
            ));
        }
    }
    if mode == Mode::Draft202012
        && let Some(unevaluated) = schema.get("unevaluatedItems")
    {
        let start = if schema.contains_key("items") {
            items.len()
        } else {
            prefix.min(items.len())
        };
        let extras = &items[start..];
        match unevaluated {
            Value::Bool(false) if !extras.is_empty() => {
                let joined = extras.iter().map(py_repr).collect::<Vec<_>>().join(", ");
                let verb = if extras.len() == 1 { "was" } else { "were" };
                errors.push(Error::new(
                    format!("Unevaluated items are not allowed ({joined} {verb} unexpected)"),
                    path.to_vec(),
                    "unevaluatedItems",
                    full_schema,
                    instance,
                ));
            }
            Value::Object(_) => {
                for (offset, item) in extras.iter().enumerate() {
                    let mut child_path = path.to_vec();
                    child_path.push(PathPart::Index(start + offset));
                    errors.extend(validate_node(
                        item,
                        unevaluated,
                        root,
                        mode,
                        depth + 1,
                        &child_path,
                    )?);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_object(
    instance: &Value,
    schema: &Map<String, Value>,
    root: &Value,
    mode: Mode,
    depth: usize,
    path: &[PathPart],
    errors: &mut Vec<Error>,
    full_schema: &Value,
) -> Result<(), String> {
    let Some(object) = instance.as_object() else {
        return Ok(());
    };
    let length = object.len() as i64;
    if let Some(minimum) = schema.get("minProperties").and_then(integer_value)
        && length < minimum
    {
        let suffix = if minimum == 1 {
            "should be non-empty"
        } else {
            "does not have enough properties"
        };
        errors.push(Error::new(
            format!("{} {suffix}", py_repr(instance)),
            path.to_vec(),
            "minProperties",
            full_schema,
            instance,
        ));
    }
    if let Some(maximum) = schema.get("maxProperties").and_then(integer_value)
        && length > maximum
    {
        let suffix = if maximum == 0 {
            "is expected to be empty"
        } else {
            "has too many properties"
        };
        errors.push(Error::new(
            format!("{} {suffix}", py_repr(instance)),
            path.to_vec(),
            "maxProperties",
            full_schema,
            instance,
        ));
    }
    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for property in required.iter().filter_map(Value::as_str) {
            if !object.contains_key(property) {
                errors.push(Error::new(
                    format!(
                        "{} is a required property",
                        py_repr(&Value::String(property.to_string()))
                    ),
                    path.to_vec(),
                    "required",
                    full_schema,
                    instance,
                ));
            }
        }
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    if let Some(properties) = properties {
        for (property, subschema) in properties {
            if let Some(value) = object.get(property) {
                let mut child_path = path.to_vec();
                child_path.push(PathPart::Key(property.clone()));
                errors.extend(validate_node(
                    value,
                    subschema,
                    root,
                    mode,
                    depth + 1,
                    &child_path,
                )?);
            }
        }
    }
    let patterns = schema.get("patternProperties").and_then(Value::as_object);
    if let Some(patterns) = patterns {
        for (pattern, subschema) in patterns {
            let regex = compile_pattern(pattern).ok_or_else(|| {
                format!(
                    "{} is not a 'regex'",
                    py_repr(&Value::String(pattern.clone()))
                )
            })?;
            for (property, value) in object {
                if pattern_is_match(&regex, property) {
                    let mut child_path = path.to_vec();
                    child_path.push(PathPart::Key(property.clone()));
                    errors.extend(validate_node(
                        value,
                        subschema,
                        root,
                        mode,
                        depth + 1,
                        &child_path,
                    )?);
                }
            }
        }
    }
    if let Some(additional) = schema.get("additionalProperties") {
        let mut extras: Vec<&String> = object
            .keys()
            .filter(|property| {
                let in_properties = properties.is_some_and(|map| map.contains_key(*property));
                let matches_pattern = patterns.is_some_and(|map| {
                    map.keys().any(|pattern| {
                        compile_pattern(pattern)
                            .is_some_and(|regex| pattern_is_match(&regex, property))
                    })
                });
                !in_properties && !matches_pattern
            })
            .collect();
        extras.sort();
        match additional {
            Value::Bool(false) if !extras.is_empty() => {
                let mut sorted: Vec<&str> = extras.iter().map(|key| key.as_str()).collect();
                sorted.sort_unstable();
                let joined = py_repr_join(&sorted);
                let message = if let Some(patterns) = patterns {
                    let verb = if extras.len() == 1 { "does" } else { "do" };
                    let mut pattern_names: Vec<&str> =
                        patterns.keys().map(String::as_str).collect();
                    pattern_names.sort_unstable();
                    format!(
                        "{joined} {verb} not match any of the regexes: {}",
                        py_repr_join(&pattern_names)
                    )
                } else {
                    let verb = if extras.len() == 1 { "was" } else { "were" };
                    format!("Additional properties are not allowed ({joined} {verb} unexpected)")
                };
                errors.push(Error::new(
                    message,
                    path.to_vec(),
                    "additionalProperties",
                    full_schema,
                    instance,
                ));
            }
            Value::Object(_) | Value::Bool(true) => {
                for property in extras {
                    if let Some(value) = object.get(property) {
                        let mut child_path = path.to_vec();
                        child_path.push(PathPart::Key(property.clone()));
                        errors.extend(validate_node(
                            value,
                            additional,
                            root,
                            mode,
                            depth + 1,
                            &child_path,
                        )?);
                    }
                }
            }
            _ => {}
        }
    }
    if mode == Mode::Draft202012
        && let Some(unevaluated) = schema.get("unevaluatedProperties")
    {
        let mut extras: Vec<&String> = object
            .keys()
            .filter(|property| {
                let in_properties = properties.is_some_and(|map| map.contains_key(*property));
                let matches_pattern = patterns.is_some_and(|map| {
                    map.keys().any(|pattern| {
                        compile_pattern(pattern)
                            .is_some_and(|regex| pattern_is_match(&regex, property))
                    })
                });
                !in_properties && !matches_pattern && !schema.contains_key("additionalProperties")
            })
            .collect();
        extras.sort();
        match unevaluated {
            Value::Bool(false) if !extras.is_empty() => {
                let names: Vec<&str> = extras.iter().map(|key| key.as_str()).collect();
                let joined = py_repr_join(&names);
                let verb = if extras.len() == 1 { "was" } else { "were" };
                errors.push(Error::new(
                    format!("Unevaluated properties are not allowed ({joined} {verb} unexpected)"),
                    path.to_vec(),
                    "unevaluatedProperties",
                    full_schema,
                    instance,
                ));
            }
            Value::Object(_) => {
                for property in extras {
                    if let Some(value) = object.get(property) {
                        let mut child_path = path.to_vec();
                        child_path.push(PathPart::Key(property.clone()));
                        errors.extend(validate_node(
                            value,
                            unevaluated,
                            root,
                            mode,
                            depth + 1,
                            &child_path,
                        )?);
                    }
                }
            }
            _ => {}
        }
    }
    if let Some(names) = schema.get("propertyNames") {
        for property in object.keys() {
            let name = Value::String(property.clone());
            errors.extend(validate_node(&name, names, root, mode, depth + 1, path)?);
        }
    }
    if mode == Mode::Draft202012
        && let Some(dependent) = schema.get("dependentRequired").and_then(Value::as_object)
    {
        for (property, dependencies) in dependent {
            if !object.contains_key(property) {
                continue;
            }
            if let Some(dependencies) = dependencies.as_array() {
                for dependency in dependencies.iter().filter_map(Value::as_str) {
                    if !object.contains_key(dependency) {
                        errors.push(Error::new(
                            format!(
                                "{} is a dependency of {}",
                                py_repr(&Value::String(dependency.to_string())),
                                py_repr(&Value::String(property.clone()))
                            ),
                            path.to_vec(),
                            "dependentRequired",
                            full_schema,
                            instance,
                        ));
                    }
                }
            }
        }
    }
    if mode == Mode::Draft202012
        && let Some(dependent) = schema.get("dependentSchemas").and_then(Value::as_object)
    {
        for (property, subschema) in dependent {
            if object.contains_key(property) {
                errors.extend(validate_node(
                    instance,
                    subschema,
                    root,
                    mode,
                    depth + 1,
                    path,
                )?);
            }
        }
    }
    if mode == Mode::Draft7
        && let Some(dependent) = schema.get("dependencies").and_then(Value::as_object)
    {
        for (property, dependency) in dependent {
            if !object.contains_key(property) {
                continue;
            }
            if let Some(items) = dependency.as_array() {
                for item in items.iter().filter_map(Value::as_str) {
                    if !object.contains_key(item) {
                        errors.push(Error::new(
                            format!(
                                "{} is a dependency of {}",
                                py_repr(&Value::String(item.to_string())),
                                py_repr(&Value::String(property.clone()))
                            ),
                            path.to_vec(),
                            "dependencies",
                            full_schema,
                            instance,
                        ));
                    }
                }
            } else if dependency.is_object() || dependency.is_boolean() {
                errors.extend(validate_node(
                    instance,
                    dependency,
                    root,
                    mode,
                    depth + 1,
                    path,
                )?);
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_combinators(
    instance: &Value,
    schema: &Map<String, Value>,
    root: &Value,
    mode: Mode,
    depth: usize,
    path: &[PathPart],
    errors: &mut Vec<Error>,
    full_schema: &Value,
) -> Result<(), String> {
    if let Some(subschemas) = schema.get("allOf").and_then(Value::as_array) {
        for subschema in subschemas {
            errors.extend(validate_node(
                instance,
                subschema,
                root,
                mode,
                depth + 1,
                path,
            )?);
        }
    }
    if let Some(subschemas) = schema.get("anyOf").and_then(Value::as_array) {
        let mut context = Vec::new();
        let mut valid = false;
        for subschema in subschemas {
            let child = validate_node(instance, subschema, root, mode, depth + 1, path)?;
            if child.is_empty() {
                valid = true;
                break;
            }
            context.extend(child);
        }
        if !valid {
            let error = Error::new(
                format!(
                    "{} is not valid under any of the given schemas",
                    py_repr(instance)
                ),
                path.to_vec(),
                "anyOf",
                full_schema,
                instance,
            )
            .with_context(context);
            errors.push(error);
        }
    }
    if let Some(subschemas) = schema.get("oneOf").and_then(Value::as_array) {
        let mut context = Vec::new();
        let mut valid_schemas = Vec::new();
        for subschema in subschemas {
            let child = validate_node(instance, subschema, root, mode, depth + 1, path)?;
            if child.is_empty() {
                valid_schemas.push(subschema);
            } else {
                context.extend(child);
            }
        }
        if valid_schemas.is_empty() {
            errors.push(
                Error::new(
                    format!(
                        "{} is not valid under any of the given schemas",
                        py_repr(instance)
                    ),
                    path.to_vec(),
                    "oneOf",
                    full_schema,
                    instance,
                )
                .with_context(context),
            );
        } else if valid_schemas.len() > 1 {
            let mut ordered = valid_schemas[1..].to_vec();
            ordered.push(valid_schemas[0]);
            let reprs = ordered
                .iter()
                .map(|schema| py_repr(schema))
                .collect::<Vec<_>>()
                .join(", ");
            errors.push(Error::new(
                format!("{} is valid under each of {reprs}", py_repr(instance)),
                path.to_vec(),
                "oneOf",
                full_schema,
                instance,
            ));
        }
    }
    if let Some(not_schema) = schema.get("not")
        && validate_node(instance, not_schema, root, mode, depth + 1, path)?.is_empty()
    {
        errors.push(Error::new(
            format!(
                "{} should not be valid under {}",
                py_repr(instance),
                py_repr(not_schema)
            ),
            path.to_vec(),
            "not",
            full_schema,
            instance,
        ));
    }
    if let Some(if_schema) = schema.get("if") {
        if validate_node(instance, if_schema, root, mode, depth + 1, path)?.is_empty() {
            if let Some(then_schema) = schema.get("then") {
                errors.extend(validate_node(
                    instance,
                    then_schema,
                    root,
                    mode,
                    depth + 1,
                    path,
                )?);
            }
        } else if let Some(else_schema) = schema.get("else") {
            errors.extend(validate_node(
                instance,
                else_schema,
                root,
                mode,
                depth + 1,
                path,
            )?);
        }
    }
    Ok(())
}

fn resolve_ref<'a>(reference: &str, root: &'a Value) -> Result<&'a Value, String> {
    let Some(pointer) = reference.strip_prefix('#') else {
        return Err(format!("Unresolvable: {reference}"));
    };
    if pointer.is_empty() {
        return Ok(root);
    }
    if let Some(pointer) = pointer.strip_prefix('/') {
        let mut current = root;
        for raw in pointer.split('/') {
            let segment = percent_decode(raw).replace("~1", "/").replace("~0", "~");
            current = match current {
                Value::Object(object) => match object.get(&segment) {
                    Some(value) => value,
                    None => {
                        return Err(format!(
                            "PointerToNowhere: '/{}' does not exist within {}",
                            pointer,
                            py_repr(root)
                        ));
                    }
                },
                Value::Array(items) => match segment
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| items.get(index))
                {
                    Some(value) => value,
                    None => {
                        return Err(format!(
                            "PointerToNowhere: '/{}' does not exist within {}",
                            pointer,
                            py_repr(root)
                        ));
                    }
                },
                _ => {
                    return Err(format!(
                        "PointerToNowhere: '/{}' does not exist within {}",
                        pointer,
                        py_repr(root)
                    ));
                }
            };
        }
        return Ok(current);
    }
    let anchor = percent_decode(pointer);
    find_anchor(root, &anchor).ok_or_else(|| {
        format!(
            "PointerToNowhere: '/{}' does not exist within {}",
            pointer,
            py_repr(root)
        )
    })
}

fn find_anchor<'a>(value: &'a Value, anchor: &str) -> Option<&'a Value> {
    match value {
        Value::Object(object) => {
            if object.get("$anchor").and_then(Value::as_str) == Some(anchor)
                || object
                    .get("$id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id == format!("#{anchor}"))
            {
                return Some(value);
            }
            object.values().find_map(|item| find_anchor(item, anchor))
        }
        Value::Array(items) => items.iter().find_map(|item| find_anchor(item, anchor)),
        _ => None,
    }
}

fn check_schema(schema: &Value, mode: Mode, depth: usize) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err("maximum recursion depth exceeded".to_string());
    }
    match schema {
        Value::Bool(_) => Ok(()),
        Value::Object(object) => {
            for (keyword, value) in object {
                match keyword.as_str() {
                    "type" => check_type_keyword(value)?,
                    "minimum" | "maximum" => {
                        check_number(value)?;
                    }
                    "exclusiveMinimum" | "exclusiveMaximum" => {
                        if mode == Mode::Draft4 {
                            if !value.is_boolean() {
                                return Err(format!("{} is not of type 'boolean'", py_repr(value)));
                            }
                        } else {
                            check_number(value)?;
                        }
                    }
                    "multipleOf" => {
                        let number = check_number(value)?;
                        if number <= 0.0 {
                            return Err(format!(
                                "{} is less than or equal to the minimum of 0",
                                py_repr(value)
                            ));
                        }
                    }
                    "minLength" | "maxLength" | "minItems" | "maxItems" | "minProperties"
                    | "maxProperties" | "minContains" | "maxContains" => {
                        check_non_negative_integer(value)?;
                    }
                    "pattern" => {
                        let Value::String(pattern) = value else {
                            return Err(format!("{} is not of type 'string'", py_repr(value)));
                        };
                        if compile_pattern(pattern).is_none() {
                            return Err(format!("{} is not a 'regex'", py_repr(value)));
                        }
                    }
                    "format" | "$ref" | "$schema" | "title" | "description" | "$comment"
                    | "$anchor" | "$id" | "id" => {
                        if !value.is_string() {
                            return Err(format!("{} is not of type 'string'", py_repr(value)));
                        }
                    }
                    "required" => {
                        let Some(items) = value.as_array() else {
                            return Err(format!("{} is not of type 'array'", py_repr(value)));
                        };
                        for item in items {
                            if !item.is_string() {
                                return Err(format!("{} is not of type 'string'", py_repr(item)));
                            }
                        }
                        if !unique(items) {
                            return Err(format!("{} has non-unique elements", py_repr(value)));
                        }
                    }
                    "enum" => {
                        let Some(items) = value.as_array() else {
                            return Err(format!("{} is not of type 'array'", py_repr(value)));
                        };
                        if items.is_empty() {
                            return Err(format!("{} should be non-empty", py_repr(value)));
                        }
                        if !unique(items) {
                            return Err(format!("{} has non-unique elements", py_repr(value)));
                        }
                    }
                    "uniqueItems" => {
                        if !value.is_boolean() {
                            return Err(format!("{} is not of type 'boolean'", py_repr(value)));
                        }
                    }
                    "properties" | "patternProperties" | "definitions" => {
                        let Some(map) = value.as_object() else {
                            return Err(format!("{} is not of type 'object'", py_repr(value)));
                        };
                        if matches!(keyword.as_str(), "patternProperties") {
                            for pattern in map.keys() {
                                if compile_pattern(pattern).is_none() {
                                    return Err(format!(
                                        "{} is not a 'regex'",
                                        py_repr(&Value::String(pattern.clone()))
                                    ));
                                }
                            }
                        }
                        for subschema in map.values() {
                            check_schema(subschema, mode, depth + 1)?;
                        }
                    }
                    "$defs" | "dependentSchemas" if mode == Mode::Draft202012 => {
                        let Some(map) = value.as_object() else {
                            return Err(format!("{} is not of type 'object'", py_repr(value)));
                        };
                        for subschema in map.values() {
                            check_schema(subschema, mode, depth + 1)?;
                        }
                    }
                    "dependentRequired" => {
                        if mode != Mode::Draft202012 {
                            continue;
                        }
                        let Some(map) = value.as_object() else {
                            return Err(format!("{} is not of type 'object'", py_repr(value)));
                        };
                        for dependencies in map.values() {
                            let Some(items) = dependencies.as_array() else {
                                return Err(format!(
                                    "{} is not of type 'array'",
                                    py_repr(dependencies)
                                ));
                            };
                            for item in items {
                                if !item.is_string() {
                                    return Err(format!(
                                        "{} is not of type 'string'",
                                        py_repr(item)
                                    ));
                                }
                            }
                            if !unique(items) {
                                return Err(format!(
                                    "{} has non-unique elements",
                                    py_repr(dependencies)
                                ));
                            }
                        }
                    }
                    "dependencies" => {
                        if mode != Mode::Draft7 {
                            continue;
                        }
                        let Some(map) = value.as_object() else {
                            return Err(format!("{} is not of type 'object'", py_repr(value)));
                        };
                        for dependency in map.values() {
                            if let Some(items) = dependency.as_array() {
                                for item in items {
                                    if !item.is_string() {
                                        return Err(format!(
                                            "{} is not of type 'string'",
                                            py_repr(item)
                                        ));
                                    }
                                }
                                if !unique(items) {
                                    return Err(format!(
                                        "{} is not valid under any of the given schemas",
                                        py_repr(dependency)
                                    ));
                                }
                            } else {
                                check_schema_value(dependency, mode, depth + 1)?;
                            }
                        }
                    }
                    "items" => {
                        if mode == Mode::Draft7
                            && let Some(items) = value.as_array()
                        {
                            for item in items {
                                check_schema(item, mode, depth + 1)?;
                            }
                        } else {
                            check_schema_value(value, mode, depth + 1)?;
                        }
                    }
                    "additionalItems" => {
                        if mode == Mode::Draft7 {
                            check_schema_value(value, mode, depth + 1)?;
                        }
                    }
                    "unevaluatedProperties" | "unevaluatedItems" => {
                        if mode == Mode::Draft202012 {
                            check_schema_value(value, mode, depth + 1)?;
                        }
                    }
                    "additionalProperties"
                    | "contains"
                    | "not"
                    | "if"
                    | "then"
                    | "else"
                    | "propertyNames" => {
                        check_schema_value(value, mode, depth + 1)?;
                    }
                    "prefixItems" => {
                        if mode != Mode::Draft202012 {
                            continue;
                        }
                        let Some(items) = value.as_array() else {
                            return Err(format!("{} is not of type 'array'", py_repr(value)));
                        };
                        for item in items {
                            check_schema(item, mode, depth + 1)?;
                        }
                    }
                    "allOf" | "anyOf" | "oneOf" => {
                        let Some(items) = value.as_array() else {
                            return Err(format!("{} is not of type 'array'", py_repr(value)));
                        };
                        if items.is_empty() {
                            return Err(format!("{} should be non-empty", py_repr(value)));
                        }
                        for item in items {
                            check_schema(item, mode, depth + 1)?;
                        }
                    }
                    _ => {}
                }
            }
            Ok(())
        }
        other => Err(format!(
            "{} is not of type 'object', 'boolean'",
            py_repr(other)
        )),
    }
}

fn check_schema_value(value: &Value, mode: Mode, depth: usize) -> Result<(), String> {
    if !value.is_object() && !value.is_boolean() {
        return Err(format!(
            "{} is not of type 'object', 'boolean'",
            py_repr(value)
        ));
    }
    check_schema(value, mode, depth)
}

fn check_type_keyword(value: &Value) -> Result<(), String> {
    let valid = match value {
        Value::String(name) => TYPES.contains(&name.as_str()),
        Value::Array(names) => {
            !names.is_empty()
                && names
                    .iter()
                    .all(|name| name.as_str().is_some_and(|name| TYPES.contains(&name)))
                && unique(names)
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(format!(
            "{} is not valid under any of the given schemas",
            py_repr(value)
        ))
    }
}

fn check_number(value: &Value) -> Result<f64, String> {
    number_value(value).ok_or_else(|| format!("{} is not of type 'number'", py_repr(value)))
}

fn check_non_negative_integer(value: &Value) -> Result<(), String> {
    let Some(integer) = integer_value(value) else {
        return Err(format!("{} is not of type 'integer'", py_repr(value)));
    };
    if integer < 0 {
        return Err(format!("{} is less than the minimum of 0", py_repr(value)));
    }
    Ok(())
}

fn type_matches(instance: &Value, expected: &Value) -> bool {
    match expected {
        Value::String(name) => is_type(instance, name),
        Value::Array(names) => names
            .iter()
            .filter_map(Value::as_str)
            .any(|name| is_type(instance, name)),
        _ => false,
    }
}

fn is_type(instance: &Value, name: &str) -> bool {
    match name {
        "null" => instance.is_null(),
        "boolean" => instance.is_boolean(),
        "integer" => is_integer(instance),
        "number" => instance.is_number(),
        "string" => instance.is_string(),
        "array" => instance.is_array(),
        "object" => instance.is_object(),
        _ => false,
    }
}

fn is_integer(instance: &Value) -> bool {
    match instance {
        Value::Number(number) => {
            number.is_i64()
                || number.is_u64()
                || number
                    .as_f64()
                    .is_some_and(|value| value.is_finite() && value.fract() == 0.0)
        }
        _ => false,
    }
}

fn number_value(value: &Value) -> Option<f64> {
    let Value::Number(number) = value else {
        return None;
    };
    number
        .as_i64()
        .map(|value| value as f64)
        .or_else(|| number.as_u64().map(|value| value as f64))
        .or_else(|| number.as_f64())
}

fn integer_value(value: &Value) -> Option<i64> {
    is_integer(value).then(|| {
        value
            .as_i64()
            .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
            .or_else(|| value.as_f64().map(|value| value as i64))
            .unwrap_or(0)
    })
}

fn json_equal(one: &Value, two: &Value) -> bool {
    match (one, two) {
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Bool(_), _) | (_, Value::Bool(_)) => false,
        (Value::Number(a), Value::Number(b)) => {
            if let (Some(a), Some(b)) = (a.as_i64(), b.as_i64()) {
                a == b
            } else if let (Some(a), Some(b)) = (a.as_u64(), b.as_u64()) {
                a == b
            } else {
                a.as_f64() == b.as_f64()
            }
        }
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Null, Value::Null) => true,
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| json_equal(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, value)| b.get(key).is_some_and(|other| json_equal(value, other)))
        }
        _ => false,
    }
}

fn unique(items: &[Value]) -> bool {
    for (index, item) in items.iter().enumerate() {
        if items[..index].iter().any(|other| json_equal(item, other)) {
            return false;
        }
    }
    true
}

fn compile_pattern(pattern: &str) -> Option<Regex> {
    Regex::new(pattern).ok()
}

fn pattern_is_match(regex: &Regex, text: &str) -> bool {
    regex.is_match(text).unwrap_or(false)
}

fn compare_numbers(one: &Value, two: &Value) -> Option<Ordering> {
    let (Value::Number(one), Value::Number(two)) = (one, two) else {
        return None;
    };
    if let (Some(one), Some(two)) = (one.as_i64(), two.as_i64()) {
        return Some(one.cmp(&two));
    }
    if let (Some(one), Some(two)) = (one.as_u64(), two.as_u64()) {
        return Some(one.cmp(&two));
    }
    if let (Some(one), Some(two)) = (one.as_i64(), two.as_u64()) {
        return Some(if one < 0 {
            Ordering::Less
        } else {
            (one as u64).cmp(&two)
        });
    }
    if let (Some(one), Some(two)) = (one.as_u64(), two.as_i64()) {
        return Some(if two < 0 {
            Ordering::Greater
        } else {
            one.cmp(&(two as u64))
        });
    }
    one.as_f64()?.partial_cmp(&two.as_f64()?)
}

fn format_ok(format: &str, text: &str) -> bool {
    match format {
        "date" => {
            let bytes = text.as_bytes();
            bytes.len() == 10
                && bytes[4] == b'-'
                && bytes[7] == b'-'
                && bytes
                    .iter()
                    .enumerate()
                    .all(|(index, byte)| matches!(index, 4 | 7) || byte.is_ascii_digit())
                && NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok_and(|date| date.year() >= 1)
        }
        "time" => time_ok(text),
        "duration" => duration_ok(text),
        "email" | "idn-email" => text.contains('@'),
        "idn-hostname" => idn_hostname_ok(text),
        "ipv4" => text.parse::<Ipv4Addr>().is_ok(),
        "ipv6" => text.parse::<Ipv6Addr>().is_ok(),
        "regex" => compile_pattern(text).is_some(),
        "uuid" => uuid_ok(text),
        _ => true,
    }
}

fn time_ok(text: &str) -> bool {
    // The bare `FormatChecker()` in 3.4.1 resolves `time` to the draft-3
    // `strptime("%H:%M:%S")` checker: 1-2 digits per field, no fraction or offset.
    let mut fields = text.split(':');
    let (Some(hour), Some(minute), Some(second), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return false;
    };
    let field = |part: &str, maximum: u32| -> bool {
        !part.is_empty()
            && part.len() <= 2
            && part.bytes().all(|byte| byte.is_ascii_digit())
            && part.parse::<u32>().is_ok_and(|value| value <= maximum)
    };
    field(hour, 23) && field(minute, 59) && field(second, 59)
}

fn duration_ok(text: &str) -> bool {
    let mut rest = match text.strip_prefix('P') {
        Some(rest) => rest,
        None => return false,
    };
    let mut any = false;
    for suffix in *b"YMWD" {
        if let Some(next) = take_duration_number(rest, suffix) {
            rest = next;
            any = true;
        }
    }
    if let Some(next) = rest.strip_prefix('T') {
        rest = next;
        let mut any_time = false;
        for suffix in *b"HMS" {
            if let Some(next) = take_duration_number(rest, suffix) {
                rest = next;
                any_time = true;
                any = true;
            }
        }
        if !any_time {
            return false;
        }
    }
    any && rest.is_empty()
}

fn take_duration_number(text: &str, suffix: u8) -> Option<&str> {
    let bytes = text.as_bytes();
    let mut index = 0;
    let mut digits = false;
    let mut dot = false;
    while let Some(byte) = bytes.get(index) {
        match byte {
            b'0'..=b'9' => {
                digits = true;
                index += 1;
            }
            b'.' | b',' if digits && !dot => {
                dot = true;
                index += 1;
            }
            _ => break,
        }
    }
    if !digits
        || matches!(bytes.get(index - 1), Some(b'.' | b','))
        || bytes.get(index) != Some(&suffix)
    {
        return None;
    }
    Some(&text[index + 1..])
}

fn idn_hostname_ok(text: &str) -> bool {
    let text = text.strip_suffix('.').unwrap_or(text);
    if text.is_empty() || text.len() > 253 {
        return false;
    }
    text.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label.chars().all(|ch| ch.is_alphanumeric() || ch == '-')
    })
}

fn uuid_ok(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 36
        && matches!(bytes[8], b'-')
        && matches!(bytes[13], b'-')
        && matches!(bytes[18], b'-')
        && matches!(bytes[23], b'-')
        && Uuid::parse_str(text).is_ok()
}

fn py_repr_join(values: &[&str]) -> String {
    values
        .iter()
        .map(|value| py_repr(&Value::String((*value).to_string())))
        .collect::<Vec<_>>()
        .join(", ")
}

fn py_repr_strings(values: &[&str]) -> String {
    format!("[{}]", py_repr_join(values))
}

fn py_number(value: &Value) -> String {
    match value {
        Value::Number(number) => number.to_string(),
        other => py_repr(other),
    }
}

fn py_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Number(number) => {
            if number.is_i64() || number.is_u64() {
                number.to_string()
            } else if let Some(value) = number.as_f64() {
                py_float(value)
            } else {
                number.to_string()
            }
        }
        Value::String(text) => py_repr_string(text),
        Value::Array(items) => {
            let inner = items.iter().map(py_repr).collect::<Vec<_>>().join(", ");
            format!("[{inner}]")
        }
        Value::Object(object) => {
            let inner = object
                .iter()
                .map(|(key, value)| format!("{}: {}", py_repr_string(key), py_repr(value)))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{{{inner}}}")
        }
    }
}

fn py_float(value: f64) -> String {
    let formatted = format!("{value:?}");
    let Some((mantissa, exponent)) = formatted.split_once('e') else {
        return formatted;
    };
    let sign = if exponent.starts_with('-') { "-" } else { "+" };
    let digits = exponent
        .trim_start_matches(['+', '-'])
        .trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    let digits = if digits.len() == 1 {
        format!("0{digits}")
    } else {
        digits.to_string()
    };
    format!("{mantissa}e{sign}{digits}")
}

fn py_repr_string(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::new();
    out.push(quote);
    for ch in text.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if ch == quote => {
                out.push('\\');
                out.push(ch);
            }
            ch if (ch as u32) < 0x20 || ch as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", ch as u32));
            }
            ch if ch.is_control() => {
                let code = ch as u32;
                if code <= 0xff {
                    out.push_str(&format!("\\x{code:02x}"));
                } else if code <= 0xffff {
                    out.push_str(&format!("\\u{code:04x}"));
                } else {
                    out.push_str(&format!("\\U{code:08x}"));
                }
            }
            ch => out.push(ch),
        }
    }
    out.push(quote);
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn validate(params: Value, input: Value) -> Result<(), String> {
        validate_params_input(&params, &input)
    }

    fn spec(schema: Value) -> Value {
        json!({"value": null, "description": null, "schema": schema})
    }

    #[test]
    fn key_mismatch_uses_the_reference_detail() {
        let params = json!({
            "note": spec(json!({"type": "string"})),
            "replicas": spec(json!({"type": "integer"})),
        });
        assert_eq!(
            validate(params.clone(), json!({"replicas": 5})).unwrap_err(),
            "params_input ['replicas'] does not match params ['note', 'replicas']."
        );
        assert_eq!(
            validate(params, json!({"color": "red", "note": "x", "replicas": 5})).unwrap_err(),
            "params_input ['color', 'note', 'replicas'] does not match params ['note', 'replicas']."
        );
    }

    #[test]
    fn empty_side_and_missing_schema_accept_any_object() {
        let params = json!({"x": {"schema": {"type": "integer"}}});
        assert_eq!(validate(params.clone(), json!({})), Ok(()));
        assert_eq!(validate(json!({}), json!({"x": "anything"})), Ok(()));
        let schemaless = json!({"x": 1, "y": {"value": 2, "description": serde_json::Value::Null}});
        assert_eq!(
            validate(schemaless, json!({"x": "anything", "y": [1]})),
            Ok(())
        );
        let wrapped_without_dict = json!({"x": {"schema": "not a dict"}});
        assert_eq!(
            validate(wrapped_without_dict, json!({"x": "anything"})),
            Ok(())
        );
    }

    #[test]
    fn reference_schema_cases_match_the_first_line() {
        let params = json!({
            "replicas": spec(json!({"type": "integer", "minimum": 1, "maximum": 10, "default": 3, "description": "n"})),
            "note": spec(json!({"type": "string"})),
        });
        let error = |input: Value| validate(params.clone(), input).unwrap_err();
        assert_eq!(
            error(json!({"replicas": 50, "note": "load test"})),
            "Invalid input for param replicas: 50 is greater than the maximum of 10"
        );
        assert_eq!(
            error(json!({"replicas": 0, "note": "load test"})),
            "Invalid input for param replicas: 0 is less than the minimum of 1"
        );
        assert_eq!(
            error(json!({"replicas": "five", "note": "load test"})),
            "Invalid input for param replicas: 'five' is not of type 'integer'"
        );
        assert_eq!(
            validate(params, json!({"note": "load test", "replicas": 5})),
            Ok(())
        );
    }

    #[test]
    fn params_input_error_order_follows_the_submitted_object() {
        let params = json!({
            "a": spec(json!({"type": "integer"})),
            "b": spec(json!({"type": "integer"})),
        });
        assert_eq!(
            validate(params.clone(), json!({"b": "x", "a": "y"})).unwrap_err(),
            "Invalid input for param b: 'x' is not of type 'integer'"
        );
        assert_eq!(
            validate(params, json!({"a": "y", "b": "x"})).unwrap_err(),
            "Invalid input for param a: 'y' is not of type 'integer'"
        );
    }

    #[test]
    fn scalar_constraints_match_jsonschema_messages() {
        let cases = [
            (
                json!({"type": "string", "minLength": 1}),
                json!(""),
                "'' should be non-empty",
            ),
            (
                json!({"type": "string", "minLength": 3}),
                json!("ab"),
                "'ab' is too short",
            ),
            (
                json!({"type": "string", "maxLength": 0}),
                json!("a"),
                "'a' is expected to be empty",
            ),
            (
                json!({"type": "string", "maxLength": 2}),
                json!("abc"),
                "'abc' is too long",
            ),
            (
                json!({"type": "string", "pattern": "^[a-z]+$"}),
                json!("AB"),
                "'AB' does not match '^[a-z]+$'",
            ),
            (
                json!({"type": "number", "exclusiveMinimum": 1}),
                json!(1),
                "1 is less than or equal to the minimum of 1",
            ),
            (
                json!({"type": "number", "exclusiveMaximum": 10}),
                json!(10),
                "10 is greater than or equal to the maximum of 10",
            ),
            (
                json!({"type": "number", "multipleOf": 2}),
                json!(5),
                "5 is not a multiple of 2",
            ),
            (
                json!({"type": "number", "multipleOf": 0.1}),
                json!(0.3),
                "0.3 is not a multiple of 0.1",
            ),
            (
                json!({"type": "integer", "multipleOf": 0.1}),
                json!(0.3),
                "0.3 is not of type 'integer'",
            ),
            (json!({"type": "integer"}), json!(1.0), ""),
            (
                json!({"type": "integer"}),
                json!(true),
                "True is not of type 'integer'",
            ),
            (
                json!({"type": ["string", "null"]}),
                json!(1),
                "1 is not of type 'string', 'null'",
            ),
            (json!({"const": 6}), json!(5), "6 was expected"),
            (
                json!({"enum": ["a", "b"]}),
                json!("c"),
                "'c' is not one of ['a', 'b']",
            ),
            (json!({"enum": [1]}), json!(true), "True is not one of [1]"),
            (json!({"enum": [1.0]}), json!(1), ""),
        ];
        for (schema, input, expected) in cases {
            let result = validate(json!({"p": spec(schema)}), json!({"p": input}));
            if expected.is_empty() {
                assert!(result.is_ok(), "{result:?}");
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    format!("Invalid input for param p: {expected}")
                );
            }
        }
    }

    #[test]
    fn array_and_object_constraints_match_jsonschema_messages() {
        let cases = [
            (
                json!({"type": "array", "minItems": 1}),
                json!([]),
                "[] should be non-empty",
            ),
            (
                json!({"type": "array", "minItems": 2}),
                json!([1]),
                "[1] is too short",
            ),
            (
                json!({"type": "array", "maxItems": 0}),
                json!([1]),
                "[1] is expected to be empty",
            ),
            (
                json!({"type": "array", "maxItems": 1}),
                json!([1, 2]),
                "[1, 2] is too long",
            ),
            (
                json!({"type": "array", "uniqueItems": true}),
                json!([1, 1]),
                "[1, 1] has non-unique elements",
            ),
            (
                json!({"type": "array", "uniqueItems": true}),
                json!([1, 1.0]),
                "[1, 1.0] has non-unique elements",
            ),
            (
                json!({"type": "array", "uniqueItems": true}),
                json!([1, true]),
                "",
            ),
            (
                json!({"type": "array", "items": {"type": "integer"}}),
                json!([1, "x"]),
                "'x' is not of type 'integer'",
            ),
            (
                json!({"type": "array", "prefixItems": [{"type": "integer"}]}),
                json!([1, "x"]),
                "",
            ),
            (
                json!({"type": "object", "required": ["a"]}),
                json!({}),
                "'a' is a required property",
            ),
            (
                json!({"type": "object", "minProperties": 1}),
                json!({}),
                "{} should be non-empty",
            ),
            (
                json!({"type": "object", "maxProperties": 1}),
                json!({"a": 1, "b": 2}),
                "{'a': 1, 'b': 2} has too many properties",
            ),
            (
                json!({"type": "object", "additionalProperties": false, "properties": {"a": {}}}),
                json!({"a": 1, "b": 2}),
                "Additional properties are not allowed ('b' was unexpected)",
            ),
            (
                json!({"type": "object", "additionalProperties": {"type": "integer"}}),
                json!({"a": "x"}),
                "'x' is not of type 'integer'",
            ),
            (
                json!({"type": "object", "propertyNames": {"pattern": "^[a-z]$"}}),
                json!({"ab": 1}),
                "'ab' does not match '^[a-z]$'",
            ),
            (
                json!({"type": "object", "dependentRequired": {"a": ["b"]}}),
                json!({"a": 1}),
                "'b' is a dependency of 'a'",
            ),
            (
                json!({"type": "array", "contains": {"type": "string"}}),
                json!([1, 2]),
                "[1, 2] does not contain items matching the given schema",
            ),
            (
                json!({"type": "array", "contains": {"type": "string"}, "maxContains": 0}),
                json!([1, "a"]),
                "Too many items match the given schema (expected at most 0)",
            ),
        ];
        for (schema, input, expected) in cases {
            let result = validate(json!({"p": spec(schema)}), json!({"p": input}));
            if expected.is_empty() {
                assert!(result.is_ok(), "{result:?}");
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    format!("Invalid input for param p: {expected}")
                );
            }
        }
    }

    #[test]
    fn boolean_and_combinator_schemas_work() {
        let cases = [
            (json!(true), json!(5), ""),
            (json!(false), json!(5), ""),
            (
                json!({"allOf": [false]}),
                json!(5),
                "False schema does not allow 5",
            ),
            (
                json!({"anyOf": [{"type": "string"}]}),
                json!(5),
                "5 is not of type 'string'",
            ),
            (
                json!({"anyOf": [{"type": "string"}, {"type": "integer", "minimum": 10}]}),
                json!(5),
                "5 is less than the minimum of 10",
            ),
            (
                json!({"allOf": [{"type": "string"}, {"minLength": 2}]}),
                json!(5),
                "5 is not of type 'string'",
            ),
            (
                json!({"oneOf": [{"type": "integer"}, {"type": "number"}]}),
                json!(5),
                "5 is valid under each of {'type': 'number'}, {'type': 'integer'}",
            ),
            (
                json!({"not": {"type": "integer"}}),
                json!(5),
                "5 should not be valid under {'type': 'integer'}",
            ),
            (
                json!({"if": {"type": "integer"}, "then": {"minimum": 10}}),
                json!(5),
                "5 is less than the minimum of 10",
            ),
            (
                json!({"if": {"type": "integer"}, "then": {"minimum": 10}, "else": {"type": "boolean"}}),
                json!("x"),
                "'x' is not of type 'boolean'",
            ),
        ];
        for (schema, input, expected) in cases {
            let result = validate(json!({"p": spec(schema)}), json!({"p": input}));
            if expected.is_empty() {
                assert!(result.is_ok(), "{result:?}");
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    format!("Invalid input for param p: {expected}")
                );
            }
        }
    }

    #[test]
    fn formats_follow_the_reference_format_checker() {
        let valid = [
            ("date", "2026-01-01"),
            ("time", "12:00:00"),
            ("time", "7:04:05"),
            ("time", "12:4:05"),
            ("duration", "PT1.5H"),
            ("duration", "PT1,5H"),
            ("duration", "P1DT2H"),
            ("duration", "P1Y2M3DT4H5M6S"),
            ("email", "@x"),
            ("email", "a@b.com"),
            ("idn-hostname", "ok-host"),
            ("idn-hostname", "example.com."),
            ("uuid", "00000000-0000-0000-0000-000000000000"),
            ("ipv4", "127.0.0.1"),
            ("ipv6", "::1"),
            ("regex", "^a+$"),
            // Unregistered formats are ignored by the reference FormatChecker.
            ("date-time", "x"),
            ("hostname", "anything goes"),
        ];
        for (format, value) in valid {
            let schema = json!({"type": "string", "format": format});
            assert!(
                validate(json!({"p": spec(schema)}), json!({"p": value})).is_ok(),
                "{format} {value}"
            );
        }
        let invalid = [
            ("date", "x"),
            ("date", "2026-13-01"),
            ("time", "25:00:00"),
            ("time", "12:00:00Z"),
            ("time", "12:00:00.5"),
            ("time", "12:00:60"),
            ("duration", "P"),
            ("duration", "invalid"),
            ("email", "x"),
            ("idn-hostname", "-bad.com"),
            ("uuid", "x"),
            ("ipv4", "999.1.1.1"),
            ("ipv6", "x"),
            ("regex", "["),
        ];
        for (format, value) in invalid {
            let schema = json!({"type": "string", "format": format});
            assert_eq!(
                validate(json!({"p": spec(schema)}), json!({"p": value})).unwrap_err(),
                format!(
                    "Invalid input for param p: {} is not a '{format}'",
                    py_repr(&json!(value))
                ),
                "{format} {value}"
            );
        }
    }

    #[test]
    fn patterns_use_the_python_regex_features() {
        let cases = [
            (r"^(?=a)a+$", "a", "", ""),
            (
                r"^(?=a)a+$",
                "b",
                "does not match",
                "'b' does not match '^(?=a)a+$'",
            ),
            (r"^(a)\1$", "aa", "", ""),
            (
                r"^(a)\1$",
                "ab",
                "does not match",
                r"'ab' does not match '^(a)\\1$'",
            ),
        ];
        for (pattern, input, _, expected) in cases {
            let schema = json!({"type": "string", "pattern": pattern});
            let result = validate(json!({"p": spec(schema)}), json!({"p": input}));
            if expected.is_empty() {
                assert!(result.is_ok(), "{pattern} {input}: {result:?}");
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    format!("Invalid input for param p: {expected}"),
                    "{pattern} {input}"
                );
            }
        }
    }

    #[test]
    fn unevaluated_keywords_cover_the_direct_locations() {
        let object = json!({
            "type": "object",
            "properties": {"a": {}},
            "unevaluatedProperties": false,
        });
        assert_eq!(
            validate(
                json!({"p": spec(object.clone())}),
                json!({"p": {"a": 1, "b": 2}})
            )
            .unwrap_err(),
            "Invalid input for param p: Unevaluated properties are not allowed ('b' was unexpected)"
        );
        assert!(validate(json!({"p": spec(object)}), json!({"p": {"a": 1}})).is_ok());
        let array = json!({
            "type": "array",
            "prefixItems": [{}],
            "unevaluatedItems": false,
        });
        assert_eq!(
            validate(json!({"p": spec(array.clone())}), json!({"p": [1, 2]})).unwrap_err(),
            "Invalid input for param p: Unevaluated items are not allowed (2 was unexpected)"
        );
        assert!(validate(json!({"p": spec(array)}), json!({"p": [1]})).is_ok());
    }

    #[test]
    fn draft7_tuple_items_and_additional_items_validate() {
        let schema = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "array",
            "items": [{"type": "integer"}],
        });
        assert_eq!(
            validate(json!({"p": spec(schema)}), json!({"p": ["x"]})).unwrap_err(),
            "Invalid input for param p: 'x' is not of type 'integer'"
        );
        let extra = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "array",
            "items": [{"type": "integer"}],
            "additionalItems": false,
        });
        assert_eq!(
            validate(json!({"p": spec(extra)}), json!({"p": [1, 2]})).unwrap_err(),
            "Invalid input for param p: Additional items are not allowed (2 was unexpected)"
        );
    }

    #[test]
    fn schema_self_checks_match_the_reference() {
        let cases = [
            (
                json!({"type": 5}),
                "5 is not valid under any of the given schemas",
            ),
            (
                json!({"type": []}),
                "[] is not valid under any of the given schemas",
            ),
            (
                json!({"type": ["integer", "integer"]}),
                "['integer', 'integer'] is not valid under any of the given schemas",
            ),
            (
                json!({"required": ["a", "a"]}),
                "['a', 'a'] has non-unique elements",
            ),
            (json!({"title": 5}), "5 is not of type 'string'"),
            (json!({"$comment": 5}), "5 is not of type 'string'"),
            (json!({"$anchor": 5}), "5 is not of type 'string'"),
        ];
        for (schema, expected) in cases {
            assert_eq!(
                validate(json!({"p": spec(schema)}), json!({"p": "x"})).unwrap_err(),
                format!("Invalid input for param p: {expected}")
            );
        }
    }

    #[test]
    fn deep_valid_nesting_and_big_integer_bounds_work() {
        let mut schema = json!({"type": "array"});
        for _ in 0..70 {
            schema = json!({"type": "array", "items": schema});
        }
        let mut value = json!("x");
        for _ in 0..70 {
            value = json!([value]);
        }
        assert_eq!(
            validate(json!({"p": spec(schema)}), json!({"p": value})).unwrap_err(),
            "Invalid input for param p: 'x' is not of type 'array'"
        );
        let big = json!({"minimum": 9_007_199_254_740_993_i64});
        assert_eq!(
            validate(
                json!({"p": spec(big)}),
                json!({"p": 9_007_199_254_740_992_i64})
            )
            .unwrap_err(),
            "Invalid input for param p: 9007199254740992 is less than the minimum of 9007199254740993"
        );
    }

    #[test]
    fn local_refs_resolve_and_missing_refs_report_pointer_to_nowhere() {
        let schema = json!({"$defs": {"num": {"type": "integer"}}, "$ref": "#/$defs/num"});
        assert_eq!(
            validate(json!({"p": spec(schema.clone())}), json!({"p": "x"})).unwrap_err(),
            "Invalid input for param p: 'x' is not of type 'integer'"
        );
        let percent = json!({"$defs": {"a b": {"type": "integer"}}, "$ref": "#/$defs/a%20b"});
        assert_eq!(
            validate(json!({"p": spec(percent)}), json!({"p": "x"})).unwrap_err(),
            "Invalid input for param p: 'x' is not of type 'integer'"
        );
        let anchor = json!({
            "$defs": {"foo": {"$anchor": "fooanchor", "type": "integer"}},
            "$ref": "#fooanchor",
        });
        assert_eq!(
            validate(json!({"p": spec(anchor)}), json!({"p": "x"})).unwrap_err(),
            "Invalid input for param p: 'x' is not of type 'integer'"
        );
        let missing = json!({"$ref": "#/$defs/missing"});
        assert_eq!(
            validate(json!({"p": spec(missing.clone())}), json!({"p": 1})).unwrap_err(),
            format!(
                "Invalid input for param p: PointerToNowhere: '/$defs/missing' does not exist within {}",
                py_repr(&missing)
            )
        );
        let external = json!({"$ref": "https://example.com/schema.json"});
        assert_eq!(
            validate(json!({"p": spec(external)}), json!({"p": 1})).unwrap_err(),
            "Invalid input for param p: Unresolvable: https://example.com/schema.json"
        );
    }

    #[test]
    fn combinator_and_dependency_schema_checks_match() {
        for schema in [
            json!({"allOf": []}),
            json!({"anyOf": []}),
            json!({"oneOf": []}),
        ] {
            assert_eq!(
                validate(json!({"p": spec(schema)}), json!({"p": 5})).unwrap_err(),
                "Invalid input for param p: [] should be non-empty"
            );
        }
        let duplicate = json!({"dependentRequired": {"a": ["b", "b"]}});
        assert_eq!(
            validate(json!({"p": spec(duplicate)}), json!({"p": {"a": 1}})).unwrap_err(),
            "Invalid input for param p: ['b', 'b'] has non-unique elements"
        );
        let draft7_duplicate = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "dependencies": {"a": ["b", "b"]},
        });
        assert_eq!(
            validate(json!({"p": spec(draft7_duplicate)}), json!({"p": {"a": 1}})).unwrap_err(),
            "Invalid input for param p: ['b', 'b'] is not valid under any of the given schemas"
        );
    }

    #[test]
    fn draft_modes_handle_contains_and_exclusive_bounds() {
        let draft7_contains = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "array",
            "contains": {"type": "string"},
            "maxContains": 0,
        });
        assert!(validate(json!({"p": spec(draft7_contains)}), json!({"p": ["a"]})).is_ok());
        let draft7_bool = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "exclusiveMinimum": true,
        });
        assert_eq!(
            validate(json!({"p": spec(draft7_bool)}), json!({"p": 5})).unwrap_err(),
            "Invalid input for param p: True is not of type 'number'"
        );
        let draft4_min = json!({
            "$schema": "http://json-schema.org/draft-04/schema#",
            "minimum": 5,
            "exclusiveMinimum": true,
        });
        assert_eq!(
            validate(json!({"p": spec(draft4_min)}), json!({"p": 5})).unwrap_err(),
            "Invalid input for param p: 5 is less than or equal to the minimum of 5"
        );
        let draft4_max = json!({
            "$schema": "http://json-schema.org/draft-04/schema#",
            "maximum": 5,
            "exclusiveMaximum": true,
        });
        assert_eq!(
            validate(json!({"p": spec(draft4_max)}), json!({"p": 5})).unwrap_err(),
            "Invalid input for param p: 5 is greater than or equal to the maximum of 5"
        );
        let unknown = json!({
            "$schema": "https://example.com/draft-07-custom",
            "type": "integer",
        });
        assert!(validate(json!({"p": spec(unknown)}), json!({"p": 5})).is_ok());
    }

    #[test]
    fn tuple_items_and_bad_schemas_are_errors() {
        let tuple = json!({"type": "array", "items": [{"type": "integer"}]});
        assert_eq!(
            validate(json!({"p": spec(tuple)}), json!({"p": []})).unwrap_err(),
            "Invalid input for param p: [{'type': 'integer'}] is not of type 'object', 'boolean'"
        );
        let bad_type = json!({"type": "nonsense"});
        assert_eq!(
            validate(json!({"p": spec(bad_type)}), json!({"p": "x"})).unwrap_err(),
            "Invalid input for param p: 'nonsense' is not valid under any of the given schemas"
        );
        let bad_min = json!({"minimum": "a"});
        assert_eq!(
            validate(json!({"p": spec(bad_min)}), json!({"p": 1})).unwrap_err(),
            "Invalid input for param p: 'a' is not of type 'number'"
        );
        let bad_pattern = json!({"pattern": "["});
        assert_eq!(
            validate(json!({"p": spec(bad_pattern)}), json!({"p": "x"})).unwrap_err(),
            "Invalid input for param p: '[' is not a 'regex'"
        );
        let bad_multiple = json!({"multipleOf": 0});
        assert_eq!(
            validate(json!({"p": spec(bad_multiple)}), json!({"p": 1})).unwrap_err(),
            "Invalid input for param p: 0 is less than or equal to the minimum of 0"
        );
    }
}
