//! SSR render tests for the GFM markdown widget.

use airflow_ui_widgets::markdown::{Markdown, render_math, render_mermaid};
use dioxus::prelude::*;

fn render(source: &str) -> String {
    dioxus_ssr::render_element(rsx! {
        Markdown { source: source.to_string() }
    })
}

#[test]
fn renders_gfm_tables_with_alignment_and_headers() {
    let html = render("| name | value |\n|:-----|------:|\n| a | 1 |\n");

    assert!(html.contains("airflow-markdown__table"));
    assert!(html.contains("<th"));
    assert!(html.contains("text-align:left"));
    assert!(html.contains("text-align:right"));
    assert!(html.contains("<td"));
    assert!(html.contains(">a</td>"));
}

#[test]
fn renders_task_lists_strikethrough_and_autolinks() {
    let html = render("- [x] done\n- [ ] todo\n\n~~old~~ and https://airflow.apache.org/docs\n");

    assert!(html.contains(r#"type="checkbox""#));
    assert!(html.contains("checked"));
    assert!(html.contains("disabled"));
    assert!(html.contains("airflow-markdown__task"));
    assert!(html.contains("<del>old</del>"));
    assert!(html.contains(r#"href="https://airflow.apache.org/docs""#));
    assert!(html.contains(r#"target="_blank""#));
    assert!(html.contains(r#"rel="noopener noreferrer""#));
}

#[test]
fn headings_and_inline_markup_follow_the_upstream_mapping() {
    let html = render("# One\n\n## Two\n\n`inline` **bold** *em*\n");

    assert!(html.contains("<h1"));
    assert!(html.contains("<h2"));
    assert!(html.contains("airflow-markdown__inline-code"));
    assert!(html.contains("<strong>bold</strong>"));
    assert!(html.contains("<em>em</em>"));
}

#[test]
fn code_fences_go_through_the_highlighter() {
    let html = render("```python\nfrom airflow.sdk import DAG\n\ndef f():\n    return 1\n```\n");

    assert!(html.contains("airflow-markdown__block"));
    assert!(html.contains(">python</span>"));
    assert!(html.contains("airflow-code__line"));
    assert!(html.contains("airflow-code__tok--keyword"));
    assert!(html.contains("airflow-code__tok--number"));
    assert!(html.contains(r#"data-language="python""#));
    assert!(html.contains("airflow-markdown__copy"));
}

#[test]
fn unknown_fences_keep_their_label_without_highlighting() {
    let html = render("```rust\nfn main() {}\n```\n");

    assert!(html.contains(">rust</span>"));
    assert!(html.contains("airflow-code__line"));
    assert!(!html.contains("airflow-code__tok--keyword"));
}

#[test]
fn math_fences_render_katex_and_invalid_math_falls_back_to_code() {
    assert!(render_math(r"S = \sum_{i=1}^{n} w_i x_i").is_some());
    assert!(render_math(r"\frac{1}{").is_none());

    let html = render("```math\nS = \\sum_{i=1}^{n} w_i x_i\n```\n");
    assert!(html.contains("airflow-markdown__math"));
    assert!(html.contains("katex-display"));
    assert!(html.contains(">math</span>"));

    let fallback = render("```math\n\\frac{1}{\n```\n");
    assert!(fallback.contains("airflow-code__line"));
    assert!(fallback.contains(">math</span>"));
    assert!(!fallback.contains("airflow-markdown__math"));
}

#[test]
fn mermaid_fences_render_svg_or_fall_back_to_code() {
    let html = render("```mermaid\nflowchart LR\n  A[extract] --> B[load]\n```\n");
    assert!(html.contains("airflow-markdown__mermaid"));
    assert!(html.contains("<svg"));
    assert!(html.contains(">mermaid</span>"));

    let fallback = render("```mermaid\nthis is not mermaid\n```\n");
    assert!(fallback.contains("airflow-code__line"));
    assert!(fallback.contains(">mermaid</span>"));
    assert!(!fallback.contains("airflow-markdown__mermaid"));
}

#[test]
fn render_mermaid_uses_the_dark_theme_flag() {
    let light = render_mermaid("flowchart LR\n  A --> B", false).unwrap();
    let dark = render_mermaid("flowchart LR\n  A --> B", true).unwrap();
    assert_ne!(light, dark);
}

#[test]
fn raw_html_is_skipped_like_react_markdown_skip_html() {
    let html = render("before\n\n<script>alert(1)</script>\n\n<b>raw</b>\n\nafter\n");

    assert!(!html.contains("<script>"));
    assert!(!html.contains("<b>raw</b>"));
    assert!(html.contains("before"));
    assert!(html.contains("after"));
}

#[test]
fn unsafe_links_are_reduced_to_their_text() {
    let html = render("[click](javascript:alert(1))\n");

    assert!(!html.contains("href=\"javascript:"));
    assert!(html.contains("click"));
}

#[test]
fn images_are_bounded_and_alt_text_is_preserved() {
    let html = render("![a *diagram*](https://example.com/a.png \"title\")\n");
    assert!(html.contains(r#"src="https://example.com/a.png""#));
    assert!(html.contains(r#"alt="a diagram""#));
    assert!(html.contains("airflow-markdown__image"));

    let unsafe_image = render("![x](data:text/html,<script>alert(1)</script>)\n");
    assert!(!unsafe_image.contains("data:text/html"));
}

#[test]
fn inline_dollars_stay_literal_text() {
    let html = render("Costs $5 and $10 today.\n");

    assert!(html.contains("Costs $5 and $10 today."));
    assert!(!html.contains("katex"));
    assert!(!html.contains("airflow-markdown__math"));
}

#[test]
fn blockquotes_lists_and_rules_follow_the_upstream_mapping() {
    let html = render("> quoted\n\n1. one\n2. two\n\n---\n\nline one  \nline two\n");

    assert!(html.contains("<blockquote"));
    assert!(html.contains("airflow-markdown__quote"));
    assert!(html.contains("<ol"));
    assert!(html.contains("airflow-markdown__list"));
    assert!(html.contains("<hr"));
    assert!(html.contains("airflow-markdown__rule"));
    assert!(html.contains("<br"));
}

#[test]
fn empty_source_renders_an_empty_container() {
    let html = render("");
    assert!(html.contains("airflow-markdown"));
    assert!(!html.contains("airflow-markdown__paragraph"));
}

#[test]
fn ssr_output_is_deterministic() {
    let source = "# Doc\n\n| a |\n|---|\n| 1 |\n\n```python\nprint(1)\n```\n";
    assert_eq!(render(source), render(source));
}
