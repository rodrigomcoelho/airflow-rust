//! Mermaid diagrams for fenced `mermaid` blocks, rendered with `merman`.
//!
//! Upstream initializes Mermaid with `layout: "dagre"`, `look: "classic"`,
//! `securityLevel: "strict"` and the light/dark theme, then injects the SVG and
//! falls back to a code block on failure (`utils/renderMermaid.ts`,
//! `ReactMarkdownBlocks.tsx:180-260`). `merman` is the pure Rust renderer
//! selected by ADR-111; the EPL-2.0 ELK layout is not enabled, so flowchart
//! placement stays on dagre/dugong and matches the upstream configuration.

use merman::{
    MermaidConfig, OperationControl, RenderOutput, RenderRequest, Renderer, SemanticParser,
    SvgRequest,
};

/// Renders a Mermaid diagram to SVG, or the error string for the code fallback.
pub fn render_mermaid(chart: &str, dark: bool) -> Result<String, String> {
    let theme = if dark { "dark" } else { "default" };
    let config = MermaidConfig::from_value(serde_json::json!({
        "layout": "dagre",
        "look": "classic",
        "securityLevel": "strict",
        "startOnLoad": false,
        "theme": theme,
    }));
    let parser = SemanticParser::new().with_site_config(config);
    let renderer = Renderer::new().with_semantic_parser(parser);
    let output = renderer
        .render(RenderRequest::svg(
            chart,
            OperationControl::new(),
            SvgRequest::default(),
        ))
        .map_err(|error| error.to_string())?;
    match output {
        RenderOutput::Svg(Some(svg)) => Ok(svg.svg().to_string()),
        _ => Err("no Mermaid diagram detected".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_a_flowchart_to_svg() {
        let svg = render_mermaid("flowchart LR\n  A[extract] --> B[load]", false).unwrap();
        assert!(svg.contains("<svg"));
        assert!(svg.contains("extract"));
    }

    #[test]
    fn renders_the_dark_theme() {
        let light = render_mermaid("flowchart LR\n  A --> B", false).unwrap();
        let dark = render_mermaid("flowchart LR\n  A --> B", true).unwrap();
        assert_ne!(light, dark);
    }

    #[test]
    fn unsupported_source_returns_an_error_for_the_fallback() {
        assert!(render_mermaid("this is not mermaid", false).is_err());
    }

    #[test]
    fn output_is_deterministic_for_hydration() {
        let chart = "flowchart LR\n  A[extract] --> B[load]";
        assert_eq!(
            render_mermaid(chart, false).unwrap(),
            render_mermaid(chart, false).unwrap()
        );
    }

    #[test]
    fn labels_cannot_inject_markup() {
        let svg = render_mermaid(
            "flowchart LR\n  A[\"<script>alert(1)</script>\"] --> B",
            false,
        )
        .unwrap();
        assert!(!svg.contains("<script"));
    }
}
