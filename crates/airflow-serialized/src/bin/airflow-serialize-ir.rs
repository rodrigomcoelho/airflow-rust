//! Convert parse-child payload files (`dags[].ir`) to `dags[].data` with the Rust serializer.
//!
//! Usage: `airflow-serialize-ir <in-dir> <out-dir>`. Used by `harness/dagproc/serializer.sh` for
//! the new-vs-old corpus comparison.

use std::path::PathBuf;
use std::process::exit;

use airflow_serialized::serialize_dag;
use serde_json::Value;

fn main() {
    let mut args = std::env::args().skip(1);
    let Some(input) = args.next() else {
        eprintln!("usage: airflow-serialize-ir <in-dir> <out-dir>");
        exit(2);
    };
    let Some(output) = args.next() else {
        eprintln!("usage: airflow-serialize-ir <in-dir> <out-dir>");
        exit(2);
    };
    let input = PathBuf::from(input);
    let output = PathBuf::from(output);
    if let Err(err) = std::fs::create_dir_all(&output) {
        eprintln!("airflow-serialize-ir: {}: {err}", output.display());
        exit(1);
    }
    let mut entries: Vec<PathBuf> = match std::fs::read_dir(&input) {
        Ok(entries) => entries
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .collect(),
        Err(err) => {
            eprintln!("airflow-serialize-ir: {}: {err}", input.display());
            exit(1);
        }
    };
    entries.sort();
    let mut files = 0usize;
    let mut dags = 0usize;
    let mut failures = 0usize;
    for path in entries {
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) => {
                eprintln!("airflow-serialize-ir: {}: {err}", path.display());
                exit(1);
            }
        };
        let mut payload: Value = match serde_json::from_str(&text) {
            Ok(payload) => payload,
            Err(err) => {
                eprintln!("airflow-serialize-ir: {}: {err}", path.display());
                exit(1);
            }
        };
        if let Some(items) = payload.get_mut("dags").and_then(Value::as_array_mut) {
            for dag in items {
                let Some(object) = dag.as_object_mut() else {
                    continue;
                };
                let Some(ir) = object.remove("ir") else {
                    continue;
                };
                match serialize_dag(&ir) {
                    Ok(data) => {
                        object.insert("data".to_string(), data);
                        dags += 1;
                    }
                    Err(err) => {
                        let dag_id = object.get("dag_id").and_then(Value::as_str).unwrap_or("?");
                        eprintln!("airflow-serialize-ir: {} ({dag_id}): {err}", path.display());
                        failures += 1;
                    }
                }
            }
        }
        let target = output.join(path.file_name().unwrap_or_default());
        let text = match serde_json::to_vec(&payload) {
            Ok(text) => text,
            Err(err) => {
                eprintln!("airflow-serialize-ir: {}: {err}", path.display());
                exit(1);
            }
        };
        if let Err(err) = std::fs::write(&target, text) {
            eprintln!("airflow-serialize-ir: {}: {err}", target.display());
            exit(1);
        }
        files += 1;
    }
    println!("airflow-serialize-ir: {dags} dag(s) in {files} file(s), {failures} failure(s)");
    if failures > 0 {
        exit(1);
    }
}
