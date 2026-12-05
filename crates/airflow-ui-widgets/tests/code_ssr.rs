//! SSR render tests for the code and diff viewers.

use airflow_ui_widgets::code::{CodeDiffView, CodeView};
use dioxus::prelude::*;

fn render(view: Element) -> String {
    dioxus_ssr::render_element(view)
}

#[test]
fn renders_highlighted_python_with_line_numbers_and_controls() {
    let html = render(rsx! {
        CodeView {
            code: "from airflow.sdk import DAG\n\nwith DAG(dag_id=\"example\"):\n    pass\n".to_string(),
            language: "python".to_string(),
        }
    });

    assert!(html.contains(r#"class="airflow-code""#));
    assert!(html.contains(r#"data-language="python""#));
    assert!(html.contains("airflow-code__tok--keyword"));
    assert!(html.contains("airflow-code__tok--variable"));
    assert!(html.contains(r#"data-line="1""#));
    assert!(html.contains(r#"data-line="4""#));
    assert!(html.contains(r#"aria-label="Copy""#));
    assert!(html.contains(r#"aria-label="Wrap""#));
    assert!(html.contains("aria-pressed=false"));
    assert!(!html.contains("airflow-code--wrap"));
}

#[test]
fn wrap_prop_starts_wrapped_and_can_hide_the_gutter() {
    let html = render(rsx! {
        CodeView {
            code: "print('hi')".to_string(),
            language: "python".to_string(),
            wrap: true,
            line_numbers: false,
        }
    });

    assert!(html.contains("airflow-code--wrap"));
    assert!(html.contains("aria-pressed=true"));
    assert!(html.contains(r#"aria-label="Unwrap""#));
    assert!(!html.contains("airflow-code__number"));
}

#[test]
fn unknown_language_renders_as_plain_text() {
    let html = render(rsx! {
        CodeView {
            code: "hello <world>".to_string(),
            language: "rust".to_string(),
            show_toolbar: false,
        }
    });

    assert!(html.contains(r#"data-language="text""#));
    assert!(html.contains("hello &#60;world&#62;"));
    assert!(!html.contains("airflow-code__toolbar"));
}

#[test]
fn source_is_escaped_not_interpreted_as_markup() {
    let html = render(rsx! {
        CodeView {
            code: "<script>alert(1)</script>".to_string(),
            show_toolbar: false,
        }
    });

    assert!(!html.contains("<script>"));
    assert!(html.contains("&#60;script&#62;"));
}

#[test]
fn empty_source_renders_one_empty_line() {
    let html = render(rsx! {
        CodeView { code: String::new(), show_toolbar: false }
    });

    assert!(html.contains(r#"data-line="1""#));
    assert!(html.contains("airflow-code__number"));
}

#[test]
fn diff_renders_both_sides_with_change_tints() {
    let html = render(rsx! {
        CodeDiffView {
            original: "from airflow.sdk import DAG\n\nwith DAG(dag_id=\"example\"):\n    pass\n".to_string(),
            modified: "from airflow.sdk import DAG\n\nwith DAG(dag_id=\"example\"):\n    raise SystemExit\n".to_string(),
            language: "python".to_string(),
        }
    });

    assert!(html.contains("airflow-code--diff"));
    assert!(html.contains("airflow-code__diff-row--replace"));
    assert!(html.contains("airflow-code__diff-cell--old"));
    assert!(html.contains("airflow-code__diff-cell--new"));
    assert!(html.contains(r#"data-language="python""#));
    assert!(html.contains("airflow-code__tok--keyword"));
    assert!(html.contains("airflow-code__tok--keyword"));
}

#[test]
fn equal_diff_has_no_change_rows() {
    let html = render(rsx! {
        CodeDiffView {
            original: "a\nb\n".to_string(),
            modified: "a\nb\n".to_string(),
        }
    });

    assert!(html.contains("airflow-code__diff-row--equal"));
    assert!(!html.contains("airflow-code__diff-row--delete"));
    assert!(!html.contains("airflow-code__diff-row--insert"));
    assert!(!html.contains("airflow-code__diff-row--replace"));
}

#[test]
fn ssr_output_is_deterministic() {
    let first = render(rsx! {
        CodeView { code: "print('hi')".to_string(), language: "python".to_string() }
    });
    let second = render(rsx! {
        CodeView { code: "print('hi')".to_string(), language: "python".to_string() }
    });
    assert_eq!(first, second);
}
