//! Renders the code viewer and a DAG-version diff to one standalone HTML page.
//!
//! Run with `cargo run -p airflow-ui-widgets --example code_viewer > code.html`
//! and open the file. The shell normally includes [`CODE_CSS`] once.

use airflow_ui_widgets::code::{CODE_CSS, CodeDiffView, CodeView};
use dioxus::prelude::*;

fn main() {
    let original =
        "from airflow.sdk import DAG\n\nwith DAG(dag_id=\"example\") as dag:\n    pass\n";
    let modified = "from airflow.sdk import DAG\n\nwith DAG(dag_id=\"example\", schedule=\"@daily\") as dag:\n    pass\n";

    let viewer = dioxus_ssr::render_element(rsx! {
        CodeView { code: modified.to_string(), language: "python".to_string(), wrap: true }
    });
    let diff = dioxus_ssr::render_element(rsx! {
        CodeDiffView {
            original: original.to_string(),
            modified: modified.to_string(),
            language: "python".to_string(),
        }
    });

    println!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><style>{CODE_CSS}</style></head>\
         <body style=\"max-width:960px;margin:2rem auto;font-family:system-ui\">\
         <h2>Code</h2>{viewer}<h2>Diff</h2>{diff}</body></html>"
    );
}
