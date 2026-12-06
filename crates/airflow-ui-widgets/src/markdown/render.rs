//! Markdown AST to Dioxus elements.
//!
//! The renderer ports `components/ReactMarkdown.tsx` and
//! `components/ReactMarkdownBlocks.tsx`:
//!
//! - only `remark-gfm` is enabled upstream, so the comrak extensions here are
//!   table, strikethrough, autolink and task list;
//! - raw HTML is skipped (`skipHtml`), never parsed;
//! - links open in a new tab and resolve to the `fg.info` color;
//! - `math` and `mermaid` fences get their own blocks with a copy control, and
//!   fall back to a highlighted code block when the renderer rejects them.
//!
//! All HTML produced by this renderer is built from `Nodes` and Dioxus text
//! nodes, never from the input; the only `dangerous_inner_html` uses are the
//! KaTeX and Merman outputs, whose text is escaped by those parsers.

use comrak::nodes::{
    ListType, Node, NodeCodeBlock, NodeHeading, NodeList, NodeValue, TableAlignment,
};
use comrak::{Arena, Options, parse_document};
use dioxus::prelude::*;

use super::math::render_math;
use super::mermaid::render_mermaid;
use crate::code::{CodeView, Language};

struct MarkdownContext {
    dark: bool,
    copy_label: String,
}

/// Parses `source` and renders its blocks.
pub fn render_markdown(source: &str, dark: bool, copy_label: &str) -> Vec<Element> {
    let arena = Arena::new();
    let options = options();
    let root = parse_document(&arena, source, &options);
    let context = MarkdownContext {
        dark,
        copy_label: copy_label.to_string(),
    };
    root.children()
        .map(|child| render_node(child, &context))
        .collect()
}

fn options() -> Options<'static> {
    let mut options = Options::default();
    options.extension.table = true;
    options.extension.strikethrough = true;
    options.extension.autolink = true;
    options.extension.tasklist = true;
    options
}

fn render_node(node: Node, context: &MarkdownContext) -> Element {
    let value = node.data.borrow().value.clone();
    match value {
        NodeValue::Document => fragment(node, context),
        NodeValue::Paragraph => rsx! {
            p { class: "airflow-markdown__paragraph", {render_children(node, context).into_iter()} }
        },
        NodeValue::Heading(heading) => render_heading(node, heading, context),
        NodeValue::BlockQuote => rsx! {
            blockquote { class: "airflow-markdown__quote", {render_children(node, context).into_iter()} }
        },
        NodeValue::List(list) => render_list(node, list, context),
        NodeValue::Item(_) => rsx! {
            li { class: "airflow-markdown__item", {render_children(node, context).into_iter()} }
        },
        NodeValue::TaskItem(task) => rsx! {
            li { class: "airflow-markdown__item airflow-markdown__task",
                input {
                    r#type: "checkbox",
                    class: "airflow-markdown__checkbox",
                    checked: task.symbol.is_some(),
                    disabled: true,
                }
                {render_children(node, context).into_iter()}
            }
        },
        NodeValue::CodeBlock(code) => render_code_block(*code, context),
        NodeValue::ThematicBreak(_) => rsx! {
            hr { class: "airflow-markdown__rule" }
        },
        NodeValue::Table(_) => render_table(node, context),
        NodeValue::Text(text) => rsx! { "{text}" },
        NodeValue::SoftBreak => rsx! { " " },
        NodeValue::LineBreak => rsx! { br {} },
        NodeValue::Code(code) => rsx! {
            code { class: "airflow-markdown__inline-code", "{code.literal}" }
        },
        NodeValue::Emph(_) => rsx! {
            em { {render_children(node, context).into_iter()} }
        },
        NodeValue::Strong(_) => rsx! {
            strong { {render_children(node, context).into_iter()} }
        },
        NodeValue::Strikethrough(_) => rsx! {
            del { {render_children(node, context).into_iter()} }
        },
        NodeValue::Link(link) => render_link(node, &link.url, &link.title, context),
        NodeValue::Image(link) => render_image(node, &link.url, &link.title, context),
        // `skipHtml` upstream: raw HTML is not rendered, neither parsed nor shown.
        NodeValue::HtmlBlock(_) | NodeValue::HtmlInline(_) => rsx! {},
        // GFM as wired upstream has no footnotes; keep any parsed fallback blank.
        NodeValue::FootnoteReference(_) => rsx! {},
        _ => fragment(node, context),
    }
}

fn fragment(node: Node, context: &MarkdownContext) -> Element {
    rsx! { {render_children(node, context).into_iter()} }
}

fn render_children(node: Node, context: &MarkdownContext) -> Vec<Element> {
    node.children()
        .map(|child| render_node(child, context))
        .collect()
}

fn render_heading(node: Node, heading: NodeHeading, context: &MarkdownContext) -> Element {
    let children = render_children(node, context);
    let class = "airflow-markdown__heading";
    match heading.level {
        1 => rsx! { h1 { class, {children.into_iter()} } },
        2 => rsx! { h2 { class, {children.into_iter()} } },
        3 => rsx! { h3 { class, {children.into_iter()} } },
        4 => rsx! { h4 { class, {children.into_iter()} } },
        5 => rsx! { h5 { class, {children.into_iter()} } },
        _ => rsx! { h6 { class, {children.into_iter()} } },
    }
}

fn render_list(node: Node, list: NodeList, context: &MarkdownContext) -> Element {
    let children = render_children(node, context);
    let class = "airflow-markdown__list";
    if list.list_type == ListType::Ordered {
        let start = list.start.to_string();
        rsx! { ol { class, start, {children.into_iter()} } }
    } else {
        rsx! { ul { class, {children.into_iter()} } }
    }
}

fn render_code_block(code: NodeCodeBlock, context: &MarkdownContext) -> Element {
    let info = code.info.split_whitespace().next().unwrap_or_default();
    let label = if info.is_empty() { "text" } else { info };
    // Upstream strips exactly one trailing newline before rendering a fence
    // (`ReactMarkdown.tsx:166`).
    let source = code.literal.strip_suffix('\n').unwrap_or(&code.literal);
    match label {
        "math" => rsx! {
            MathBlock { source: source.to_string(), copy_label: context.copy_label.clone() }
        },
        "mermaid" => rsx! {
            MermaidBlock {
                chart: source.to_string(),
                dark: context.dark,
                copy_label: context.copy_label.clone(),
            }
        },
        _ => rsx! {
            MarkdownCodeBlock {
                label: label.to_string(),
                source: source.to_string(),
                copy_label: context.copy_label.clone(),
            }
        },
    }
}

fn render_link(node: Node, url: &str, title: &str, context: &MarkdownContext) -> Element {
    let children = render_children(node, context);
    let Some(href) = safe_url(url, false) else {
        return rsx! { {children.into_iter()} };
    };
    rsx! {
        a {
            class: "airflow-markdown__link",
            href: "{href}",
            title: "{title}",
            target: "_blank",
            rel: "noopener noreferrer",
            {children.into_iter()}
        }
    }
}

fn render_image(node: Node, url: &str, title: &str, context: &MarkdownContext) -> Element {
    let Some(src) = safe_url(url, true) else {
        return rsx! { {render_children(node, context).into_iter()} };
    };
    let alt = node_text(node);
    rsx! {
        img {
            class: "airflow-markdown__image",
            src: "{src}",
            alt: "{alt}",
            title: "{title}",
            loading: "lazy",
        }
    }
}

fn node_text(node: Node) -> String {
    let mut text = String::new();
    for descendant in node.descendants() {
        if let NodeValue::Text(value) = &descendant.data.borrow().value {
            text.push_str(value);
        }
    }
    text
}

/// Allows the same URL schemes as react-markdown's default transform.
///
/// A colon only starts a scheme when no path, query or fragment marker comes
/// first, so `/docs/a:b` and `?next=https://example.com` stay relative.
/// `javascript:`, `vbscript:` and every other scheme outside the allowlist
/// are dropped; images additionally allow inline `data:image/*` payloads.
fn safe_url(url: &str, image: bool) -> Option<String> {
    let url = url.trim();
    if url.is_empty() {
        return None;
    }
    let Some(colon) = url.find(':') else {
        return Some(url.to_string());
    };
    if url[..colon].contains(['/', '?', '#']) {
        return Some(url.to_string());
    }
    let scheme = url[..colon].to_ascii_lowercase();
    let allowed = matches!(
        scheme.as_str(),
        "http" | "https" | "mailto" | "tel" | "irc" | "ircs" | "xmpp"
    );
    if allowed {
        return Some(url.to_string());
    }
    if image && scheme == "data" && url[colon + 1..].to_ascii_lowercase().starts_with("image/") {
        return Some(url.to_string());
    }
    None
}

fn render_table(node: Node, context: &MarkdownContext) -> Element {
    let NodeValue::Table(table) = &node.data.borrow().value else {
        return fragment(node, context);
    };
    let alignments = table.alignments.clone();
    let mut head = Vec::new();
    let mut body = Vec::new();
    for row in node.children() {
        let header = matches!(&row.data.borrow().value, NodeValue::TableRow(row) if row.header);
        let rendered = render_table_row(row, &alignments, header, context);
        if header {
            head.push(rendered);
        } else {
            body.push(rendered);
        }
    }
    rsx! {
        div { class: "airflow-markdown__table-wrap",
            table { class: "airflow-markdown__table",
                if !head.is_empty() {
                    thead { {head.into_iter()} }
                }
                tbody { {body.into_iter()} }
            }
        }
    }
}

fn render_table_row(
    row: Node,
    alignments: &[TableAlignment],
    header: bool,
    context: &MarkdownContext,
) -> Element {
    let mut cells = Vec::new();
    for (index, cell) in row.children().enumerate() {
        let alignment = alignments
            .get(index)
            .copied()
            .unwrap_or(TableAlignment::None);
        let style = match alignment {
            TableAlignment::Left => "text-align:left",
            TableAlignment::Center => "text-align:center",
            TableAlignment::Right => "text-align:right",
            TableAlignment::None => "",
        };
        let children = render_children(cell, context);
        cells.push(if header {
            rsx! { th { style, {children.into_iter()} } }
        } else {
            rsx! { td { style, {children.into_iter()} } }
        });
    }
    rsx! { tr { {cells.into_iter()} } }
}

fn copy_to_clipboard(value: &str) {
    crate::code::copy_to_clipboard(value);
}

#[component]
fn MarkdownCodeBlock(label: String, source: String, copy_label: String) -> Element {
    let language = Language::from_token(&label);
    rsx! {
        BlockFrame { label: label.clone(), copy_label, value: source.clone(),
            CodeView {
                code: source,
                language: language.label().to_string(),
                line_numbers: true,
                show_toolbar: false,
                wrap: false,
            }
        }
    }
}

#[component]
fn MathBlock(source: String, copy_label: String) -> Element {
    match render_math(&source) {
        Some(html) => rsx! {
            BlockFrame { label: "math", copy_label, value: source,
                div { class: "airflow-markdown__math", dangerous_inner_html: html }
            }
        },
        None => rsx! {
            MarkdownCodeBlock { label: "math".to_string(), source, copy_label }
        },
    }
}

#[component]
fn MermaidBlock(chart: String, dark: bool, copy_label: String) -> Element {
    match render_mermaid(&chart, dark) {
        Ok(svg) => rsx! {
            BlockFrame { label: "mermaid", copy_label, value: chart,
                div {
                    class: "airflow-markdown__mermaid",
                    // Merman's strict renderer escapes labels and emits its own SVG.
                    dangerous_inner_html: svg,
                }
            }
        },
        Err(_) => rsx! {
            MarkdownCodeBlock { label: "mermaid".to_string(), source: chart, copy_label }
        },
    }
}

#[component]
fn BlockFrame(label: String, copy_label: String, value: String, children: Element) -> Element {
    rsx! {
        div { class: "airflow-markdown__block",
            div { class: "airflow-markdown__block-header",
                span { class: "airflow-markdown__block-label", "{label}" }
                button {
                    r#type: "button",
                    class: "airflow-markdown__copy",
                    "aria-label": "{copy_label}",
                    title: "{copy_label}",
                    onclick: move |_| copy_to_clipboard(&value),
                    svg {
                        class: "airflow-markdown__copy-icon",
                        view_box: "0 0 24 24",
                        fill: "currentColor",
                        "aria-hidden": "true",
                        path { d: "M16 1H4a2 2 0 0 0-2 2v14h2V3h12V1Zm3 4H8a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h11a2 2 0 0 0 2-2V7a2 2 0 0 0-2-2Zm0 16H8V7h11v14Z" }
                    }
                }
            }
            div { class: "airflow-markdown__block-body", {children} }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gfm_extensions_are_enabled() {
        let options = options();
        assert!(options.extension.table);
        assert!(options.extension.strikethrough);
        assert!(options.extension.autolink);
        assert!(options.extension.tasklist);
    }

    #[test]
    fn safe_urls_reject_script_schemes() {
        assert_eq!(
            safe_url("https://airflow.apache.org/docs", false).as_deref(),
            Some("https://airflow.apache.org/docs")
        );
        assert_eq!(safe_url("#section", false).as_deref(), Some("#section"));
        assert_eq!(safe_url("/docs/a:b", false).as_deref(), Some("/docs/a:b"));
        assert_eq!(
            safe_url("?next=https://airflow.apache.org", false).as_deref(),
            Some("?next=https://airflow.apache.org")
        );
        assert_eq!(safe_url("javascript:alert(1)", false), None);
        assert_eq!(safe_url("data:text/html,<script>", false), None);
        assert!(safe_url("data:image/png;base64,AA", true).is_some());
        assert_eq!(safe_url("data:image/png;base64,AA", false), None);
    }

    #[test]
    fn image_alt_text_is_plain_text() {
        let arena = Arena::new();
        let root = parse_document(&arena, "![alt *text*](x.png)", &options());
        let image = root
            .descendants()
            .find(|node| matches!(node.data.borrow().value, NodeValue::Image(_)))
            .unwrap();
        assert_eq!(node_text(image), "alt text");
    }
}
