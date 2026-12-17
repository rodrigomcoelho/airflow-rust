//! ANSI, highlight and structured-line rendering primitives.

use dioxus::prelude::*;

use airflow_ui_kit::{Palette, Time};

use crate::logs::ansi::{AnsiStyle, Decoration, parse_ansi, split_urls};
use crate::logs::model::{
    ErrorDetail, ErrorFrame, LogDisplayOptions, LogLevel, LogPayload, LogsLabels, ParsedLogEntry,
    visible_fields,
};

/// Renders ANSI text as coloured spans.
///
/// Upstream wraps the line in `<code>`; when `linkify` is set it first splits
/// the raw line around `http(s)://` URLs (like `addAnsiWithLinks`).
#[component]
pub fn AnsiLine(text: String, #[props(default)] linkify: bool) -> Element {
    rsx! {
        code { class: "airflow-logs__ansi",
            if linkify {
                for (index, part) in split_urls(&text).into_iter().enumerate() {
                    if part.url {
                        a {
                            key: "{index}",
                            class: "airflow-logs__link",
                            href: part.text.clone(),
                            target: "_blank",
                            rel: "noopener noreferrer",
                            "{part.text}"
                        }
                    } else {
                        AnsiSpans { key: "{index}", text: part.text }
                    }
                }
            } else {
                AnsiSpans { text }
            }
        }
    }
}

#[component]
fn AnsiSpans(text: String) -> Element {
    let spans = parse_ansi(&text);
    rsx! {
        for (index, span) in spans.into_iter().enumerate() {
            span {
                key: "{index}",
                style: ansi_style(&span.style),
                "{span.text}"
            }
        }
    }
}

fn ansi_style(style: &AnsiStyle) -> String {
    let mut css = String::new();
    if let Some(fg) = style.fg {
        css.push_str("color:");
        css.push_str(&fg.css());
        css.push(';');
    }
    if let Some(bg) = style.bg {
        css.push_str("background-color:");
        css.push_str(&bg.css());
        css.push(';');
    }
    let decoration = match style.decoration() {
        Some(Decoration::Bold) => "font-weight:700;",
        Some(Decoration::Dim) => "opacity:0.5;",
        Some(Decoration::Italic) => "font-style:italic;",
        Some(Decoration::Underline) => "text-decoration:underline;",
        Some(Decoration::Blink) => "text-decoration:blink;",
        Some(Decoration::Hidden) => "visibility:hidden;",
        Some(Decoration::Strikethrough) => "text-decoration:line-through;",
        // `reverse` is a no-op in the upstream style mapping: anser already
        // swapped the fg/bg colours.
        Some(Decoration::Reverse) | None => "",
    };
    css.push_str(decoration);
    css
}

/// Splits `text` around `query` and marks the matches, like `HighlightedText`.
#[component]
pub fn HighlightedText(text: String, query: String) -> Element {
    let segments = crate::logs::model::split_by_search_query(&text, &query);
    rsx! {
        for (index, segment) in segments.into_iter().enumerate() {
            if segment.highlight {
                mark { key: "{index}", class: "airflow-logs__mark", "{segment.text}" }
            } else {
                span { key: "{index}", "{segment.text}" }
            }
        }
    }
}

/// The coloured level prefix (`<Code colorPalette=…>` upstream).
#[component]
fn LevelCode(level: String) -> Element {
    let palette = LogLevel::from_api(&level).map(LogLevel::palette);
    let style = palette
        .map(|palette: Palette| {
            format!(
                "color: var(--chakra-colors-{}-fg); background: var(--chakra-colors-{}-subtle); \
                 border-radius: 2px; padding-block: 2px;",
                palette.as_str(),
                palette.as_str()
            )
        })
        .unwrap_or_default();
    rsx! {
        code { class: "airflow-logs__level", style, "{level.to_uppercase()}" }
    }
}

/// One structured log row: gutter number, timestamp, level, event, fields, traceback.
#[component]
pub fn StructuredRow(
    entry: ParsedLogEntry,
    display: LogDisplayOptions,
    timezone: String,
    line_link: Option<String>,
    labels: LogsLabels,
) -> Element {
    let LogPayload::Structured(line) = &entry.payload else {
        return rsx! {};
    };
    let line = line.clone();
    let line_number = entry.line_number;
    let href = line_number.map(|number| match &line_link {
        Some(prefix) => format!("{prefix}#{number}"),
        None => format!("#{number}"),
    });
    let fields = visible_fields(&line, display.show_source);
    let timestamp = line.timestamp.clone();
    rsx! {
        div { class: "airflow-logs__structured",
            if let (Some(number), Some(href)) = (line_number, href) {
                a {
                    class: "airflow-logs__line-number",
                    "data-copy-exclude": "true",
                    id: "{number}",
                    href: airflow_ui_api::with_base(&href),
                    "{number}"
                }
            }
            span { class: "airflow-logs__line",
                if display.show_timestamp {
                    if let Some(timestamp) = timestamp {
                        span { "[", Time { datetime: timestamp, timezone: timezone.clone() }, "] " }
                    }
                }
                if display.show_level {
                    if let Some(level) = &line.level {
                        LevelCode { level: level.clone() }
                        " - "
                    }
                }
                span { class: "airflow-logs__event",
                    AnsiLine { text: line.event.clone(), linkify: true }
                }
                for (index, (key, value)) in fields.into_iter().enumerate() {
                    span { key: "field-{index}", class: "airflow-logs__field",
                        " "
                        span { class: "airflow-logs__key", "{key}" }
                        "={value}"
                    }
                }
                if !line.details.is_empty() {
                    span { class: "airflow-logs__details",
                        for error in line.details.clone() {
                            ErrorDetails { error, labels: labels.clone() }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn ErrorDetails(error: ErrorDetail, labels: LogsLabels) -> Element {
    rsx! {
        details { class: "airflow-logs__traceback", open: true,
            summary {
                span { class: "airflow-logs__traceback-title", "{error.exc_type}: {error.exc_value}" }
            }
            for (index, frame) in error.frames.iter().enumerate() {
                FrameRow { key: "{index}", frame: frame.clone(), labels: labels.clone() }
            }
        }
    }
}

#[component]
fn FrameRow(frame: ErrorFrame, labels: LogsLabels) -> Element {
    let class = if frame.is_user_code() {
        "airflow-logs__frame airflow-logs__frame--user"
    } else {
        "airflow-logs__frame"
    };
    rsx! {
        p { class,
            "{labels.file} "
            span { "\"{frame.filename}\"" }
            ", {labels.location(&frame.lineno, &frame.name)}"
            if let Some(line) = frame.line {
                span { class: "airflow-logs__frame-source", "{line}" }
            }
        }
    }
}

/// The synthetic task-identity preamble row.
#[component]
pub fn TaskIdentityRow(fields: Vec<(String, String)>, label: String) -> Element {
    rsx! {
        span { class: "airflow-logs__preamble",
            span { class: "airflow-logs__preamble-label", "{label}" }
            for (key, value) in fields {
                span { class: "airflow-logs__preamble-field",
                    " "
                    span { class: "airflow-logs__key", "{key}" }
                    "={value}"
                }
            }
        }
    }
}
