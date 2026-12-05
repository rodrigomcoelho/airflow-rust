//! Renders GFM, a math fence and a Mermaid fence to one standalone HTML page.
//!
//! Run with `cargo run -p airflow-ui-widgets --example markdown > markdown.html`
//! and open the file. The shell normally includes [`MARKDOWN_CSS`] once.

use airflow_ui_widgets::markdown::{MARKDOWN_CSS, Markdown};
use dioxus::prelude::*;

fn main() {
    let source = r#"# Example DAG

| task | state |
|------|-------|
| extract | success |
| load | running |

- [x] parse
- [ ] run

Docs: https://airflow.apache.org/docs

```python
from airflow.sdk import DAG

with DAG(dag_id="example"):
    pass
```

```math
S = \sum_{i=1}^{n} w_i x_i
```

```mermaid
flowchart LR
  extract --> transform --> load
```
"#;

    let body = dioxus_ssr::render_element(rsx! {
        Markdown { source: source.to_string() }
    });

    println!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><style>{MARKDOWN_CSS}</style></head>\
         <body style=\"max-width:960px;margin:2rem auto;font-family:system-ui\">{body}</body></html>"
    );
}
