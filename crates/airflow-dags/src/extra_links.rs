//! `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links`: the operator's
//! extra links.
//!
//! The URL is produced by Python operator code (`task.extra_links` / `task.get_extra_links`), so the
//! native API runs `scripts/extra_links_child.py`: the child resolves the same TaskInstance and Dag
//! version with the reference's DagBag and `resolve_task_scope`, and prints the
//! `ExtraLinkCollectionResponse` body. Source: `routes/public/extra_links.py:65-131`.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

use crate::api_error::ApiError;

/// The `.../links` route is native only where a Python child is configured; otherwise the route
/// proxies, like the other shapes away from the native engine.
pub fn native() -> bool {
    std::env::var_os("RUST_API_CHILD").is_some()
}

#[derive(Debug)]
pub struct Params {
    pub try_number: Option<i32>,
    pub map_index: i32,
    pub region_id: Option<String>,
    pub region_index: Option<i32>,
}

fn int_error(name: &str, raw: &str, kind: &str) -> Value {
    let (error, message, ctx) = match kind {
        "ge" => (
            "greater_than_equal",
            "Input should be greater than or equal to -1",
            json!({"ge": -1}),
        ),
        _ => (
            "int_parsing",
            "Input should be a valid integer, unable to parse string as an integer",
            Value::Null,
        ),
    };
    let mut error = json!({
        "type": error,
        "loc": ["query", name],
        "msg": message,
        "input": raw,
    });
    if !ctx.is_null() {
        error["ctx"] = ctx;
    }
    error
}

fn uuid_error(name: &str, raw: &str) -> Value {
    json!({
        "type": "uuid_parsing",
        "loc": ["query", name],
        "msg": "Input should be a valid UUID, invalid input",
        "input": raw,
    })
}

fn is_uuid(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
}

/// The query pydantic validates before the route runs (`_task_scope` + `TryNumberDep`), in
/// declaration order: `map_index`, `region_id`, `region_index`, then `try_number`.
pub fn parse_query(query: &str) -> Result<Params, ApiError> {
    let pairs = crate::query::pairs(query);
    let last = |name: &str| crate::query::last(&pairs, name);
    let mut errors = Vec::new();
    let mut map_index = -1;
    if let Some(raw) = last("map_index") {
        match raw.parse::<i32>() {
            Ok(value) if value >= -1 => map_index = value,
            Ok(_) => errors.push(int_error("map_index", raw, "ge")),
            Err(_) => errors.push(int_error("map_index", raw, "int")),
        }
    }
    let mut region_id = None;
    if let Some(raw) = last("region_id") {
        if is_uuid(raw) {
            region_id = Some(raw.to_string());
        } else {
            errors.push(uuid_error("region_id", raw));
        }
    }
    let mut region_index = None;
    if let Some(raw) = last("region_index") {
        match raw.parse::<i32>() {
            Ok(value) if value >= -1 => region_index = Some(value),
            Ok(_) => errors.push(int_error("region_index", raw, "ge")),
            Err(_) => errors.push(int_error("region_index", raw, "int")),
        }
    }
    let mut try_number = None;
    if let Some(raw) = last("try_number") {
        match raw.parse::<i32>() {
            Ok(value) => try_number = Some(value),
            Err(_) => errors.push(int_error("try_number", raw, "int")),
        }
    }
    if !errors.is_empty() {
        return Err(ApiError::Unprocessable(Value::Array(errors)));
    }
    Ok(Params {
        try_number,
        map_index,
        region_id,
        region_index,
    })
}

/// Run the child and relay its answer: either the two-field collection or an HTTP error.
pub async fn extra_links(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &Params,
) -> Result<String, ApiError> {
    let command = std::env::var("RUST_API_CHILD")
        .map_err(|_| ApiError::NotPorted("RUST_API_CHILD is not configured".to_string()))?;
    let request = json!({
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": task_id,
        "try_number": params.try_number,
        "map_index": params.map_index,
        "region_id": params.region_id,
        "region_index": params.region_index,
    });
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| ApiError::Internal(format!("extra links child: {err}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(request.to_string().as_bytes())
            .await
            .map_err(|err| ApiError::Internal(format!("extra links child: {err}")))?;
    }
    let output = tokio::time::timeout(Duration::from_secs(120), child.wait_with_output())
        .await
        .map_err(|_| ApiError::Internal("extra links child timed out".to_string()))?
        .map_err(|err| ApiError::Internal(format!("extra links child: {err}")))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    let answer: Value = serde_json::from_str(line).map_err(|_| {
        ApiError::Internal(format!(
            "extra links child: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    })?;
    if let Some(status) = answer.get("status").and_then(Value::as_u64) {
        let detail = answer.get("detail").cloned().unwrap_or(Value::Null);
        return Err(match status {
            400 => ApiError::BadRequest(detail_string(&detail)),
            404 => ApiError::NotFound(detail_string(&detail)),
            409 => ApiError::Conflict(detail),
            _ => ApiError::Internal(detail_string(&detail)),
        });
    }
    let links = answer.get("extra_links").cloned().unwrap_or(json!({}));
    let total = answer
        .get("total_entries")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Ok(json!({"extra_links": links, "total_entries": total}).to_string())
}

fn detail_string(detail: &Value) -> String {
    detail
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| detail.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_query_parameters_are_listed_in_declaration_order() {
        let error =
            parse_query("try_number=x&region_index=y&region_id=nope&map_index=x").unwrap_err();
        assert_eq!(error.status(), 422);
        let body: Value = serde_json::from_str(&error.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        let locs: Vec<&Value> = detail.iter().map(|item| &item["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &json!("map_index"),
                &json!("region_id"),
                &json!("region_index"),
                &json!("try_number"),
            ]
        );
    }

    #[test]
    fn the_scope_parameters_are_validated_like_pydantic() {
        assert!(parse_query("").is_ok());
        assert!(parse_query("try_number=2&map_index=-1").is_ok());
        let error = parse_query("region_index=-2").expect_err("ge");
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("greater_than_equal"));
        let error = parse_query("region_id=nope").expect_err("uuid");
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("uuid_parsing"));
    }
}
