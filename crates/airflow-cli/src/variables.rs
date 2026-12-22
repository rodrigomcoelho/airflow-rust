use std::io::Write;

use serde_json::Value;
use sqlx::Row;

use crate::json::{dumps, repr, str_value};
use crate::{
    custom_secrets_backend, exit_message, hidden_entries_warning, print_warning, table,
    write_stdout,
};

pub async fn dispatch(args: &[String]) -> Option<i32> {
    match args.first().map(String::as_str) {
        Some("list") => list(&args[1..]).await,
        Some("get") => get(&args[1..]).await,
        Some("set") => set(&args[1..]).await,
        Some("delete") => delete(&args[1..]).await,
        Some("import") => import(&args[1..]).await,
        Some("export") => export(&args[1..]).await,
        _ => None,
    }
}

fn split_flag(arg: &str) -> (&str, bool) {
    match arg.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (arg, false),
    }
}

fn take_value(args: &[String], index: &mut usize) -> Option<String> {
    let arg = &args[*index];
    if let Some((_, value)) = arg.split_once('=') {
        *index += 1;
        return Some(value.to_string());
    }
    let value = args.get(*index + 1)?.clone();
    *index += 2;
    Some(value)
}

fn is_verbose(arg: &str) -> bool {
    matches!(split_flag(arg).0, "-v" | "--verbose")
}

fn is_flag(arg: &str) -> bool {
    arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
}

fn fernet_keys() -> Option<String> {
    airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty())
}

/// `Variable.get_val`: decrypt when flagged; `None` when decryption fails.
fn decrypt_variable(stored: &str, encrypted: bool) -> Option<String> {
    if !encrypted {
        return Some(stored.to_string());
    }
    let keys = fernet_keys()?;
    let raw = airflow_fernet::decrypt(stored, &keys).ok()?;
    String::from_utf8(raw).ok()
}

async fn list(args: &[String]) -> Option<i32> {
    let mut show_values = false;
    let mut hide_sensitive = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        match split_flag(arg).0 {
            "--show-values" => {
                if arg.contains('=') {
                    return None;
                }
                show_values = true;
                index += 1;
            }
            "--hide-sensitive" => {
                if arg.contains('=') {
                    return None;
                }
                hide_sensitive = true;
                index += 1;
            }
            "-o" | "--output" => {
                if take_value(args, &mut index)? != "table" {
                    return None;
                }
            }
            flag if is_verbose(flag) => return None,
            _ => return None,
        }
    }
    if hide_sensitive && !show_values {
        return exit_message("--hide-sensitive can only be used with --show-values");
    }
    if custom_secrets_backend() {
        return None;
    }
    if let Some(warning) = hidden_entries_warning("variables", "AIRFLOW_VAR_") {
        print_warning(&warning);
    }
    let pool = airflow_db::pool().await?;
    if show_values {
        let rows = sqlx::query("select key, val, is_encrypted from variable order by id")
            .fetch_all(pool)
            .await
            .ok()?;
        let mut output = Vec::with_capacity(rows.len());
        for row in rows {
            let key: String = row.try_get("key").ok()?;
            let stored: String = row.try_get("val").ok()?;
            let encrypted: bool = row.try_get("is_encrypted").ok()?;
            let raw = decrypt_variable(&stored, encrypted);
            let value = if hide_sensitive {
                "***".to_string()
            } else {
                raw.unwrap_or_default()
            };
            output.push(vec![key, value]);
        }
        write_stdout(&table(&["key", "val"], &output));
    } else {
        let keys: Vec<String> = sqlx::query_scalar("select distinct key from variable")
            .fetch_all(pool)
            .await
            .ok()?;
        let rows: Vec<Vec<String>> = keys.into_iter().map(|key| vec![key]).collect();
        write_stdout(&table(&["key"], &rows));
    }
    Some(0)
}

async fn get(args: &[String]) -> Option<i32> {
    let mut key: Option<String> = None;
    let mut default: Option<String> = None;
    let mut deserialize = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "-j" | "--json" => {
                    if arg.contains('=') {
                        return None;
                    }
                    deserialize = true;
                    index += 1;
                }
                "-d" | "--default" => default = Some(take_value(args, &mut index)?),
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            if key.is_some() {
                return None;
            }
            key = Some(arg.clone());
            index += 1;
        }
    }
    let key = key?;
    if custom_secrets_backend() {
        return None;
    }
    let value = if let Ok(value) = std::env::var(format!("AIRFLOW_VAR_{}", key.to_uppercase())) {
        Some(value)
    } else {
        let pool = airflow_db::pool().await?;
        let row = sqlx::query(
            "select val, is_encrypted from variable where key = $1 and team_name is null limit 1",
        )
        .bind(&key)
        .fetch_optional(pool)
        .await
        .ok()?;
        match row {
            Some(row) => {
                let stored: String = row.try_get("val").ok()?;
                let encrypted: bool = row.try_get("is_encrypted").ok()?;
                decrypt_variable(&stored, encrypted)
            }
            None => None,
        }
    };
    let Some(value) = value else {
        if let Some(default) = default {
            println!("{default}");
            return Some(0);
        }
        return exit_message(&format!("Variable {key} does not exist."));
    };
    if deserialize {
        let parsed: Value = serde_json::from_str(&value).ok()?;
        println!("{}", str_value(&parsed));
    } else {
        println!("{value}");
    }
    Some(0)
}

async fn set(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut description: Option<String> = None;
    let mut serialize_json = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "--description" => description = Some(take_value(args, &mut index)?),
                "-j" | "--json" => {
                    if arg.contains('=') {
                        return None;
                    }
                    serialize_json = true;
                    index += 1;
                }
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [key, value] = positionals.as_slice() else {
        return None;
    };
    if custom_secrets_backend() {
        return None;
    }
    let stored = if serialize_json {
        dumps(&Value::String(value.clone()), Some(2), false)
    } else {
        value.clone()
    };
    airflow_conn::upsert_variable_bulk(key, &stored, description.as_deref())
        .await
        .ok()?;
    println!("Variable {key} created");
    Some(0)
}

async fn delete(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    for arg in args {
        if is_flag(arg) {
            if is_verbose(arg) {
                return None;
            }
            return None;
        }
        positionals.push(arg.clone());
    }
    let [key] = positionals.as_slice() else {
        return None;
    };
    if custom_secrets_backend() {
        return None;
    }
    let pool = airflow_db::pool().await?;
    sqlx::query("delete from variable where key = $1 and team_name is null")
        .bind(key)
        .execute(pool)
        .await
        .ok()?;
    println!("Variable {key} deleted");
    Some(0)
}

#[derive(Clone)]
struct ImportEntry {
    key: String,
    value: Value,
    description: Option<String>,
}

fn parse_env_file(text: &str) -> Option<Vec<(String, String)>> {
    let mut values: Vec<(String, Vec<String>)> = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') {
            continue;
        }
        let (key, value) = line.split_once('=')?;
        if key.is_empty() || value.is_empty() {
            return None;
        }
        if let Some((_, existing)) = values.iter_mut().find(|(name, _)| name == key) {
            existing.push(value.to_string());
        } else {
            values.push((key.to_string(), vec![value.to_string()]));
        }
    }
    let mut result = Vec::with_capacity(values.len());
    for (key, mut items) in values {
        if items.len() != 1 {
            // VariableNotUnique: the reference prints its exact SystemExit message.
            return None;
        }
        result.push((key, items.remove(0)));
    }
    Some(result)
}

async fn import(args: &[String]) -> Option<i32> {
    let mut path: Option<String> = None;
    let mut action = "overwrite".to_string();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "-a" | "--action-on-existing-key" => {
                    let value = take_value(args, &mut index)?;
                    if !matches!(value.as_str(), "overwrite" | "fail" | "skip") {
                        return None;
                    }
                    action = value;
                }
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            if path.is_some() {
                return None;
            }
            path = Some(arg.clone());
            index += 1;
        }
    }
    let path = path?;
    if custom_secrets_backend() {
        return None;
    }
    if !std::path::Path::new(&path).exists() {
        return exit_message("Missing variables file.");
    }
    let extension = std::path::Path::new(&path)
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let entries: Vec<ImportEntry> = match extension.as_str() {
        "json" => {
            let text = std::fs::read_to_string(&path).ok()?;
            let parsed: Value = serde_json::from_str(&text).ok()?;
            let Value::Object(map) = parsed else {
                return None;
            };
            let mut entries = Vec::with_capacity(map.len());
            for (key, value) in map {
                let (value, description) = match &value {
                    Value::Object(object) if object.contains_key("value") => {
                        let description = match object.get("description") {
                            None | Some(Value::Null) => None,
                            Some(Value::String(text)) => Some(text.clone()),
                            Some(_) => return None,
                        };
                        (object["value"].clone(), description)
                    }
                    _ => (value, None),
                };
                entries.push(ImportEntry {
                    key,
                    value,
                    description,
                });
            }
            entries
        }
        "env" => {
            let text = std::fs::read_to_string(&path).ok()?;
            parse_env_file(&text)?
                .into_iter()
                .map(|(key, value)| ImportEntry {
                    key,
                    value: Value::String(value),
                    description: None,
                })
                .collect()
        }
        _ => return None,
    };
    let pool = airflow_db::pool().await?;
    let existing: Vec<String> = sqlx::query_scalar("select key from variable")
        .fetch_all(pool)
        .await
        .ok()?;
    let existing_set: std::collections::HashSet<String> = existing.into_iter().collect();
    let existing_matching: Vec<String> = entries
        .iter()
        .filter(|entry| existing_set.contains(&entry.key))
        .map(|entry| entry.key.clone())
        .collect();
    if action == "fail" && !existing_matching.is_empty() {
        let mut sorted = existing_matching;
        sorted.sort();
        let list = Value::Array(sorted.into_iter().map(Value::String).collect());
        return exit_message(&format!(
            "Failed. These keys: {} already exists.",
            repr(&list)
        ));
    }
    let mut success = 0usize;
    let mut failed = 0usize;
    let mut skipped: Vec<String> = Vec::new();
    for entry in &entries {
        if action == "skip" && existing_set.contains(&entry.key) {
            skipped.push(entry.key.clone());
            continue;
        }
        let stored = match &entry.value {
            Value::String(text) => text.clone(),
            other => dumps(other, Some(2), false),
        };
        match airflow_conn::upsert_variable_bulk(&entry.key, &stored, entry.description.as_deref())
            .await
        {
            Ok(()) => success += 1,
            Err(err) => {
                println!("Variable import failed: '{}'", err.replace('\'', "\\'"));
                failed += 1;
            }
        }
    }
    println!(
        "{success} of {} variables successfully updated.",
        entries.len()
    );
    if failed > 0 {
        println!("{failed} variable(s) failed to be updated.");
    }
    if !skipped.is_empty() {
        skipped.sort();
        let list = Value::Array(skipped.into_iter().map(Value::String).collect());
        println!(
            "The variables with these keys: {} were skipped because they already exists",
            repr(&list)
        );
    }
    Some(0)
}

async fn export(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    for arg in args {
        if is_flag(arg) {
            if is_verbose(arg) {
                return None;
            }
            return None;
        }
        positionals.push(arg.clone());
    }
    let [path] = positionals.as_slice() else {
        return None;
    };
    if custom_secrets_backend() {
        return None;
    }
    let stdout = path == "-";
    let mut file = None;
    if !stdout {
        file = Some(match std::fs::File::create(path) {
            Ok(file) => file,
            Err(_) => return None,
        });
    }
    let pool = airflow_db::pool().await?;
    let rows = sqlx::query("select key, val, description, is_encrypted from variable order by id")
        .fetch_all(pool)
        .await
        .ok()?;
    let mut map = serde_json::Map::new();
    for row in rows {
        let key: String = row.try_get("key").ok()?;
        let stored: String = row.try_get("val").ok()?;
        let description: Option<String> = row.try_get("description").ok()?;
        let encrypted: bool = row.try_get("is_encrypted").ok()?;
        let raw = decrypt_variable(&stored, encrypted)?;
        let value = match serde_json::from_str::<Value>(&raw) {
            Ok(Value::String(_)) | Err(_) => Value::String(raw),
            Ok(value) => value,
        };
        let has_value_key = value
            .as_object()
            .is_some_and(|object| object.contains_key("value"));
        let description_truthy = description.as_deref().is_some_and(|text| !text.is_empty());
        if description_truthy || has_value_key {
            let mut wrapped = serde_json::Map::new();
            wrapped.insert("value".to_string(), value);
            wrapped.insert(
                "description".to_string(),
                match &description {
                    Some(text) => Value::String(text.clone()),
                    None => Value::Null,
                },
            );
            map.insert(key, Value::Object(wrapped));
        } else {
            map.insert(key, value);
        }
    }
    let count = map.len();
    let body = dumps(&Value::Object(map), Some(4), true);
    if stdout {
        write_stdout(&body);
        let _ = write!(
            std::io::stderr(),
            "\n{count} Variables successfully exported.\n"
        );
    } else {
        file.as_mut().unwrap().write_all(body.as_bytes()).ok()?;
        println!("{count} Variables successfully exported to {path}.");
    }
    Some(0)
}
