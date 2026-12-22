//! A/B helper for `harness/dagproc/discovery.sh`: runs the native Rust discovery on
//! `DISCOVER_ROOT` and writes the sorted relative file list to `DISCOVER_OUT`.

use std::path::PathBuf;

use airflow_bundle::{Discovery, DiscoveryOptions, IgnoreSyntax};

#[test]
#[ignore = "driven by harness/dagproc/discovery.sh"]
fn lists_like_python_child() {
    let root = PathBuf::from(std::env::var("DISCOVER_ROOT").expect("DISCOVER_ROOT"));
    let out = PathBuf::from(std::env::var("DISCOVER_OUT").expect("DISCOVER_OUT"));
    let safe_mode = std::env::var("DISCOVER_SAFE_MODE")
        .map(|value| !matches!(value.as_str(), "0" | "false" | "False"))
        .unwrap_or(true);
    let syntax = IgnoreSyntax::parse(
        &std::env::var("DISCOVER_SYNTAX").unwrap_or_else(|_| "glob".to_string()),
    )
    .expect("syntax");
    let files = Discovery::new()
        .scan(
            &root,
            DiscoveryOptions {
                safe_mode,
                ignore_syntax: syntax,
            },
        )
        .expect("discover");
    let mut relatives: Vec<String> = files.into_iter().map(|file| file.relative).collect();
    relatives.sort();
    std::fs::write(out, serde_json::to_string(&relatives).expect("json")).expect("write");
}
