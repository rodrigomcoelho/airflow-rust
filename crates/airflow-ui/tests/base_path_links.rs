//! Every raw link in the UI crates must go through `airflow_ui_api::with_base`, or it leaves the
//! deployment when `[api] base_url` has a path. `Link` and the navigator add the prefix themselves.

use std::fs;
use std::path::{Path, PathBuf};

/// `(file, href expression)` of the anchors that render a URL as the server or a plugin wrote it,
/// like the React UI, or one that already carries the base path.
const ALLOWED: &[(&str, &str)] = &[
    // Full URLs.
    (
        "graph/render.rs",
        r#""https://reactflow.dev?utm_source=attribution""#,
    ),
    ("shell/nav.rs", r#""https://airflow.apache.org/""#),
    ("admin_readonly/providers.rs", r#""{href}""#),
    ("admin_readonly/providers.rs", r#""{part}""#),
    ("connections/mod.rs", "docs_link"),
    ("logs/view/ansi.rs", "part.text.clone()"),
    ("logs/view/header.rs", "external.url"),
    // Written by a Dag author, a bundle or an operator link.
    ("markdown/render.rs", r#""{href}""#),
    ("bundles/version.rs", "url"),
    ("dag/code.rs", "bundle_url"),
    ("dag/details.rs", "bundle_url.clone()"),
    ("run/details.rs", "bundle_url.clone()"),
    ("task_instance/details.rs", "bundle_url.clone()"),
    ("task_instance/details.rs", "url.clone()"),
    // Written by a plugin.
    ("shell/nav.rs", "item.href.unwrap_or_default()"),
    ("shell/nav.rs", "item.href.clone().unwrap_or_default()"),
    ("plugins/actions.rs", "href"),
    // `internal_route_to` and `PluginTab::href` add the base path.
    ("plugins/actions.rs", "internal"),
    ("plugins/tabs.rs", "href"),
];

/// Literal root paths that must not appear in a script or a browser call.
const SCRIPT_CALLS: &[&str] = &[
    "fetch(", "import(", "assign(", "replace(", "open(", "href = ", "src: ",
];

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("source directory") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            sources(&path, out);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

/// The text up to the `,` or closing bracket that ends an attribute value.
fn value(text: &str) -> &str {
    let (mut depth, mut quoted, mut escaped) = (0, false, false);
    for (index, character) in text.char_indices() {
        match character {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            _ if quoted => {}
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' | ',' if depth == 0 => return text[..index].trim(),
            ')' | ']' | '}' => depth -= 1,
            _ => {}
        }
    }
    text.trim()
}

/// The `href` values of the raw `a { ... }` elements in `source`.
fn anchor_hrefs(source: &str) -> Vec<&str> {
    let mut found = Vec::new();
    for (start, _) in source.match_indices("a {") {
        let before = source[..start].chars().next_back();
        if before.is_some_and(|character| !character.is_whitespace() && character != '{') {
            continue;
        }
        let mut rest = &source[start + 3..];
        // Attributes come first and each ends with a comma; the first child element stops the loop.
        loop {
            let attribute = value(rest);
            if let Some(href) = attribute.strip_prefix("href") {
                found.push(href.strip_prefix(':').map_or("href", str::trim));
                break;
            }
            let end = attribute.as_ptr() as usize - rest.as_ptr() as usize + attribute.len();
            match rest[end..].trim_start().strip_prefix(',') {
                Some(next) if !attribute.is_empty() => rest = next,
                _ => break,
            }
        }
    }
    found
}

fn script_literals(source: &str) -> Vec<&str> {
    source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .filter(|line| {
            SCRIPT_CALLS.iter().any(|call| {
                line.match_indices(call).any(|(at, _)| {
                    let mut argument = line[at + call.len()..].chars();
                    matches!(argument.next(), Some('\'' | '"' | '`'))
                        && argument.next() == Some('/')
                        && argument
                            .next()
                            .is_some_and(|next| next.is_alphanumeric() || next == '\'')
                })
            })
        })
        .collect()
}

#[test]
fn raw_links_carry_the_base_path() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    for name in ["airflow-ui", "airflow-ui-kit", "airflow-ui-widgets"] {
        sources(&crates.join(name).join("src"), &mut files);
    }
    let (mut anchors, mut problems) = (0, Vec::new());
    for file in files {
        let text = fs::read_to_string(&file).expect("source");
        let source = text.split("#[cfg(test)]\nmod ").next().unwrap_or_default();
        for href in anchor_hrefs(source) {
            anchors += 1;
            let allowed = ALLOWED
                .iter()
                .any(|(path, value)| file.ends_with(path) && *value == href);
            if !href.starts_with("airflow_ui_api::with_base(") && !allowed {
                problems.push(format!("{}: href: {href}", file.display()));
            }
        }
        for line in script_literals(source) {
            problems.push(format!("{}: {}", file.display(), line.trim()));
        }
    }
    assert!(anchors > 100, "the scan found only {anchors} anchors");
    assert!(
        problems.is_empty(),
        "wrap these in airflow_ui_api::with_base, or allow them with a reason:\n{}",
        problems.join("\n")
    );
}

#[test]
fn the_scan_sees_literals_variables_and_shorthand() {
    let source = r#"a { class: "x", href: "/dags", "y" } a { href, b {} } a { span { href: "/no" } }
        a { class: if on { "a, b" } else { "c" }, href: format!("/dags/{}", id(1, 2)), "z" }"#;
    assert_eq!(
        anchor_hrefs(source),
        [r#""/dags""#, "href", r#"format!("/dags/{}", id(1, 2))"#]
    );
    assert_eq!(script_literals("window.location.assign('/dags');").len(), 1);
    assert_eq!(script_literals(r#"img { src: "/a.png" }"#).len(), 1);
    assert_eq!(script_literals("await fetch({url});").len(), 0);
}
