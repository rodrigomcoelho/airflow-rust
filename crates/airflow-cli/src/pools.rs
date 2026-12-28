use std::io::Write;

use json::dumps;
use serde_json::Value;

use crate::{exit_message, json, table};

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

/// Split `--flag=value`; returns the flag and consumes one extra argument for `--flag value`.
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

fn split_flag(arg: &str) -> (&str, bool) {
    match arg.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (arg, false),
    }
}

fn is_repeated_flag(arg: &str) -> bool {
    arg == "-v" || arg == "--verbose"
}

async fn list(args: &[String]) -> Option<i32> {
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        match split_flag(arg).0 {
            "-o" | "--output" => {
                let value = take_value(args, &mut index)?;
                if value != "table" {
                    return None;
                }
            }
            flag if is_repeated_flag(flag) => return None,
            _ => return None,
        }
    }
    let collection = airflow_conn::pools().await.ok()?;
    let rows: Vec<Vec<String>> = collection
        .pools
        .iter()
        .map(|pool| {
            vec![
                pool.name.clone(),
                pool.slots.to_string(),
                pool.description
                    .clone()
                    .unwrap_or_else(|| "None".to_string()),
                if pool.include_deferred {
                    "True"
                } else {
                    "False"
                }
                .to_string(),
                pool.team_name.clone().unwrap_or_else(|| "None".to_string()),
            ]
        })
        .collect();
    print!(
        "{}",
        table(
            &[
                "pool",
                "slots",
                "description",
                "include_deferred",
                "team_name"
            ],
            &rows
        )
    );
    Some(0)
}

async fn get(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
        {
            match split_flag(arg).0 {
                "-o" | "--output" => {
                    let value = take_value(args, &mut index)?;
                    if value != "table" {
                        return None;
                    }
                }
                flag if is_repeated_flag(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [name] = positionals.as_slice() else {
        return None;
    };
    let pool = match airflow_conn::pool(name).await {
        Ok(Some(pool)) => pool,
        Ok(None) => return exit_message(&format!("Pool {name} does not exist")),
        Err(_) => return None,
    };
    let rows = vec![vec![
        pool.name,
        pool.slots.to_string(),
        pool.description.unwrap_or_else(|| "None".to_string()),
        if pool.include_deferred {
            "True"
        } else {
            "False"
        }
        .to_string(),
        pool.team_name.unwrap_or_else(|| "None".to_string()),
    ]];
    print!(
        "{}",
        table(
            &[
                "pool",
                "slots",
                "description",
                "include_deferred",
                "team_name"
            ],
            &rows
        )
    );
    Some(0)
}

struct PoolInput {
    name: String,
    slots: i64,
    description: String,
    include_deferred: bool,
    team_name: Option<String>,
}

fn validate_pool(input: &PoolInput) -> bool {
    if input.name.is_empty() || input.name.trim().is_empty() || input.name.chars().count() > 256 {
        return false;
    }
    if i32::try_from(input.slots).is_err() {
        return false;
    }
    if input
        .team_name
        .as_deref()
        .is_some_and(|team| !team.is_empty())
        && !airflow_config::multi_team()
    {
        return false;
    }
    true
}

async fn upsert_pool(input: &PoolInput) -> Result<(), String> {
    let exists = airflow_conn::pool_exists(&input.name).await?;
    if exists {
        airflow_conn::update_pool(
            &input.name,
            Some(input.slots),
            Some(Some(&input.description)),
            Some(input.include_deferred),
            Some(input.team_name.as_deref()),
        )
        .await?;
    } else {
        airflow_conn::insert_pool(
            &input.name,
            input.slots,
            Some(&input.description),
            input.include_deferred,
            input.team_name.as_deref(),
        )
        .await?;
    }
    Ok(())
}

async fn set(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut include_deferred = false;
    let mut team_name: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
        {
            match split_flag(arg).0 {
                "--include-deferred" => {
                    if arg.contains('=') {
                        return None;
                    }
                    include_deferred = true;
                    index += 1;
                }
                "--team-name" => {
                    team_name = Some(take_value(args, &mut index)?);
                }
                flag if is_repeated_flag(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [name, slots, description] = positionals.as_slice() else {
        return None;
    };
    let slots: i64 = slots.parse().ok()?;
    let input = PoolInput {
        name: name.clone(),
        slots,
        description: description.clone(),
        include_deferred,
        team_name,
    };
    if !validate_pool(&input) {
        return None;
    }
    if upsert_pool(&input).await.is_err() {
        return None;
    }
    println!("Pool {} created", input.name);
    Some(0)
}

async fn delete(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
        {
            if is_repeated_flag(split_flag(arg).0) {
                return None;
            }
            return None;
        }
        positionals.push(arg.clone());
        index += 1;
    }
    let [name] = positionals.as_slice() else {
        return None;
    };
    if name == "default_pool" {
        return None;
    }
    match airflow_conn::delete_pool(name).await {
        Ok(true) => {
            println!("Pool {name} deleted");
            Some(0)
        }
        Ok(false) => exit_message(&format!("Pool {name} does not exist")),
        Err(_) => None,
    }
}

/// `int(value)` for values loaded from JSON: numbers, booleans and numeric strings.
fn python_int(value: &Value) -> Option<i64> {
    match value {
        Value::Bool(true) => Some(1),
        Value::Bool(false) => Some(0),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                return Some(value);
            }
            if let Some(value) = number.as_u64() {
                return i64::try_from(value).ok();
            }
            number.as_f64().map(|value| value.trunc() as i64)
        }
        Value::String(text) => {
            let text = text.trim();
            let (sign, digits) = match text.strip_prefix('-') {
                Some(rest) => (-1_i64, rest),
                None => (1, text.strip_prefix('+').unwrap_or(text)),
            };
            if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            let value: i64 = digits.parse().ok()?;
            value.checked_mul(sign)
        }
        _ => None,
    }
}

async fn import(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg != "-" && arg.starts_with('-') {
            return None;
        }
        positionals.push(arg.clone());
        index += 1;
    }
    let [path] = positionals.as_slice() else {
        return None;
    };
    if !std::path::Path::new(path).exists() {
        return exit_message(&format!("Missing pools file {path}"));
    }
    let text = std::fs::read_to_string(path).ok()?;
    let parsed: Value = serde_json::from_str(&text).ok()?;
    let Value::Object(map) = parsed else {
        // The reference raises AttributeError on a non-object JSON document.
        return None;
    };
    let mut valid: Vec<(String, PoolInput)> = Vec::new();
    let mut failed: Vec<String> = Vec::new();
    for (name, value) in &map {
        let Some(object) = value.as_object() else {
            failed.push(name.clone());
            continue;
        };
        if !object.contains_key("slots") || !object.contains_key("description") {
            failed.push(name.clone());
            continue;
        }
        let slots = python_int(&object["slots"])?;
        let description = match &object["description"] {
            Value::String(text) => text.clone(),
            Value::Null => return None,
            _ => return None,
        };
        let include_deferred = match object.get("include_deferred") {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return None,
        };
        let team_name = match object.get("team_name") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) => Some(text.clone()),
            Some(_) => return None,
        };
        let input = PoolInput {
            name: name.clone(),
            slots,
            description,
            include_deferred,
            team_name,
        };
        if !validate_pool(&input) {
            return None;
        }
        valid.push((name.clone(), input));
    }
    for (_, input) in &valid {
        // Earlier pools are saved: falling back would run the import a second time.
        if let Err(err) = upsert_pool(input).await {
            return Some(crate::write_failed(&input.name, err));
        }
    }
    if !failed.is_empty() {
        return exit_message(&format!("Failed to update pool(s): {}", failed.join(", ")));
    }
    println!("Uploaded {} pool(s)", valid.len());
    Some(0)
}

async fn export(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    for arg in args {
        if arg != "-" && arg.starts_with('-') {
            return None;
        }
        positionals.push(arg.clone());
    }
    let [path] = positionals.as_slice() else {
        return None;
    };
    let collection = airflow_conn::pools().await.ok()?;
    let mut map = serde_json::Map::new();
    for pool in &collection.pools {
        let mut entry = serde_json::Map::new();
        entry.insert("slots".to_string(), Value::from(pool.slots));
        entry.insert(
            "description".to_string(),
            match &pool.description {
                Some(text) => Value::String(text.clone()),
                None => Value::Null,
            },
        );
        entry.insert(
            "include_deferred".to_string(),
            Value::Bool(pool.include_deferred),
        );
        if let Some(team) = &pool.team_name {
            entry.insert("team_name".to_string(), Value::String(team.clone()));
        }
        map.insert(pool.name.clone(), Value::Object(entry));
    }
    let body = dumps(&Value::Object(map), Some(4), true);
    let mut file = match std::fs::File::create(path) {
        Ok(file) => file,
        Err(_) => return None,
    };
    if file.write_all(body.as_bytes()).is_err() {
        return None;
    }
    println!("Exported {} pools to {path}", collection.pools.len());
    Some(0)
}
