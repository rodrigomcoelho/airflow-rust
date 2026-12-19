//! Color and text helpers for the SVG renderer.
//!
//! `nodeColors.ts` picks a readable foreground from a custom fill; the SVG
//! renderer resolves Chakra token names to CSS variables instead of computed
//! canvas colors.

use super::elk::CHAR_WIDTH;
use super::states::NodeState;
use super::types::{LayoutNode, NodeType, SetupTeardownType};

/// The theme foreground in light mode, as upstream's `LIGHT_TEXT` (`nodeColors.ts:23`).
const LIGHT_TEXT: &str = "var(--chakra-colors-gray-50)";
/// The theme foreground in dark mode, as upstream's `DARK_TEXT`.
const DARK_TEXT: &str = "black";
/// The brightness split used by `nodeColors.ts`.
const BRIGHTNESS_THRESHOLD: f64 = 128.0;

/// Resolves a Chakra color token (`purple.600`) to its CSS variable.
///
/// Raw hex/CSS colors pass through unchanged, as they do through Chakra's
/// `useToken`. Bare names also pass through so CSS names still work.
pub fn css_color(value: &str) -> String {
    if value.contains('.') && !value.contains('(') && !value.starts_with('#') {
        format!("var(--chakra-colors-{})", value.replace('.', "-"))
    } else {
        value.to_string()
    }
}

/// Picks black or gray.50 for a node painted with `color`, matching
/// `readableTextForFill` (`nodeColors.ts:63-84`).
///
/// Chakra palette tokens (`blue.500`) and unparsable colors return `None`, which
/// keeps the theme foreground. Only hex colors are measured; upstream normalizes
/// CSS names through a canvas, which a server cannot do.
pub fn readable_text_for_fill(color: Option<&str>) -> Option<&'static str> {
    let color = color?;
    if color.contains('.') {
        return None;
    }
    let brightness = perceived_brightness(color)?;
    Some(if brightness >= BRIGHTNESS_THRESHOLD {
        DARK_TEXT
    } else {
        LIGHT_TEXT
    })
}

fn perceived_brightness(color: &str) -> Option<f64> {
    let (red, green, blue) = hex_to_rgb(color)?;
    Some((red * 299.0 + green * 587.0 + blue * 114.0) / 1000.0)
}

fn hex_to_rgb(hex: &str) -> Option<(f64, f64, f64)> {
    let hex = hex.strip_prefix('#')?;
    let expand = |value: &str| u8::from_str_radix(value, 16).ok().map(f64::from);
    match hex.len() {
        3 => {
            let mut chars = hex.chars();
            let mut component = || {
                let value = chars.next()?;
                expand(&format!("{value}{value}"))
            };
            Some((component()?, component()?, component()?))
        }
        6 => Some((
            expand(&hex[0..2])?,
            expand(&hex[2..4])?,
            expand(&hex[4..6])?,
        )),
        _ => None,
    }
}

/// The background fill of a node, matching `TaskNode.tsx:113-124`.
///
/// Flat nodes use `ui_color` or the page background. Open groups alternate
/// `bg.muted`/`bg` by depth; a custom group color is mixed 45% (even depth) or
/// 22% (odd depth) into the background.
pub fn node_fill(node: &LayoutNode) -> String {
    let is_open = node.is_group && node.is_open;
    let alternate = is_open && node.depth.is_multiple_of(2);

    if !node.is_group {
        return node
            .ui_color
            .as_deref()
            .map(css_color)
            .unwrap_or_else(|| "var(--chakra-colors-bg)".to_string());
    }

    match node.ui_color.as_deref() {
        None => {
            if alternate {
                "var(--chakra-colors-bg-muted)".to_string()
            } else {
                "var(--chakra-colors-bg)".to_string()
            }
        }
        Some(color) => {
            let share = if alternate { 45 } else { 22 };
            format!(
                "color-mix(in srgb, {} {share}%, var(--chakra-colors-bg))",
                css_color(color)
            )
        }
    }
}

/// The label shown inside a task card.
///
/// Task cards keep `node.label`; the ELK label with `[1000]` and `+ N tasks` is
/// only used to budget width (`elkGraphUtils.ts:376`). Loop and setup/teardown
/// markers append the same glyphs `TaskName.tsx` renders.
pub fn display_label(node: &LayoutNode) -> String {
    let mut label = node.label.clone();
    if node.is_loop {
        match node.loop_max_iterations {
            Some(iterations) => label.push_str(&format!(" \u{21bb} {iterations}")),
            None => label.push_str(" \u{21bb}"),
        }
    }
    match node.setup_teardown_type {
        Some(SetupTeardownType::Setup) => label.push_str(" \u{2197}"),
        Some(SetupTeardownType::Teardown) => label.push_str(" \u{2198}"),
        None => {}
    }
    label
}

/// The operator or group subtitle line (`TaskNode.tsx:137-171`).
pub fn subtitle(node: &LayoutNode) -> Option<String> {
    if node.is_group {
        Some("Task Group".to_string())
    } else {
        node.operator.clone()
    }
}

/// Whether the node draws the state bar underneath the card
/// (`TaskNode.tsx:199`): mapped tasks and closed groups.
pub fn has_state_bar(node: &LayoutNode) -> bool {
    node.is_mapped || (node.is_group && !node.is_open)
}

/// Fits `text` into `max_width` pixels with an ellipsis.
///
/// SVG has no text ellipsis, so the renderer truncates with the same 9 px per
/// character budget used for layout. CJK glyphs are wider than the budget; the
/// clip path on the card catches the overflow.
pub fn truncate(text: &str, max_width: f64) -> String {
    if text_width_estimate(text) <= max_width {
        return text.to_string();
    }
    let budget = (max_width / CHAR_WIDTH).floor().max(1.0) as usize;
    let mut truncated: String = text.chars().take(budget.saturating_sub(1)).collect();
    truncated.push('\u{2026}');
    truncated
}

fn text_width_estimate(text: &str) -> f64 {
    text.chars().count() as f64 * CHAR_WIDTH
}

/// `TaskName.tsx` `MiddleTruncatedLabel` in SVG: keep the last 12 characters visible and
/// ellipsize only the start of a long label.
///
/// The fallback to the plain end ellipsis for short labels or a narrow budget matches the
/// component's `label.length <= TAIL_LENGTH * 2` rule and avoids a tail wider than the card.
pub fn truncate_middle(text: &str, max_width: f64) -> String {
    const TAIL_LENGTH: usize = 12;
    if text_width_estimate(text) <= max_width {
        return text.to_string();
    }
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= TAIL_LENGTH * 2 {
        return truncate(text, max_width);
    }
    let budget = (max_width / CHAR_WIDTH).floor().max(1.0) as usize;
    if budget <= TAIL_LENGTH + 1 {
        return truncate(text, max_width);
    }
    let head_budget = budget - TAIL_LENGTH;
    let mut truncated: String = chars[..chars.len() - TAIL_LENGTH]
        .iter()
        .take(head_budget - 1)
        .collect();
    truncated.push('\u{2026}');
    truncated.extend(&chars[chars.len() - TAIL_LENGTH..]);
    truncated
}

/// The task/group card label: middle-truncate the name and append the loop/setup markers at
/// their fixed width, like `TaskName.tsx`'s non-shrinking suffix spans.
pub fn card_label(node: &LayoutNode) -> String {
    let full = display_label(node);
    let suffix = full.strip_prefix(&node.label).unwrap_or_default();
    let available = (label_width(node) - text_width_estimate(suffix)).max(0.0);
    format!("{}{}", truncate_middle(&node.label, available), suffix)
}

/// The node label width available inside the card after the icon and padding.
pub fn label_width(node: &LayoutNode) -> f64 {
    let reserve = if node.is_group { 92.0 } else { 44.0 };
    (node.width - reserve).max(24.0)
}

/// The second-line width available inside the card.
pub fn detail_width(node: &LayoutNode) -> f64 {
    (node.width - 24.0).max(24.0)
}

/// The minimap fill: the task-instance state when the node has one and is not an open group,
/// otherwise the depth parity (`layouts/Details/Graph/utils/nodeColor.ts:20-38`).
pub fn minimap_fill(node: &LayoutNode, state: Option<&NodeState>) -> Option<String> {
    if node.node_type == NodeType::Join || node.width <= 0.0 || node.height <= 0.0 {
        return None;
    }
    if !node.is_open
        && let Some(color) = state.and_then(NodeState::color)
    {
        return Some(color);
    }
    Some(
        if node.depth.is_multiple_of(2) {
            "var(--chakra-colors-bg-muted)"
        } else {
            "var(--chakra-colors-bg-emphasized)"
        }
        .to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::NodeType;

    #[test]
    fn chakra_tokens_become_css_variables() {
        assert_eq!(css_color("purple.600"), "var(--chakra-colors-purple-600)");
        assert_eq!(css_color("#123456"), "#123456");
        assert_eq!(css_color("transparent"), "transparent");
        assert_eq!(
            css_color("color-mix(in srgb, red, blue)"),
            "color-mix(in srgb, red, blue)"
        );
    }

    #[test]
    fn readable_text_uses_perceived_brightness() {
        assert_eq!(readable_text_for_fill(Some("#ffffff")), Some(DARK_TEXT));
        assert_eq!(readable_text_for_fill(Some("#000")), Some(LIGHT_TEXT));
        assert_eq!(readable_text_for_fill(Some("blue.500")), None);
        assert_eq!(readable_text_for_fill(Some("not-a-color")), None);
        assert_eq!(readable_text_for_fill(None), None);
    }

    #[test]
    fn truncate_fits_the_budget() {
        assert_eq!(truncate("short", 100.0), "short");
        assert_eq!(truncate("a very long task name", 90.0), "a very lo…");
    }

    #[test]
    fn middle_truncation_keeps_the_tail_of_long_names() {
        let long = "mysql___d___dashboard___commerce___vbp___d___0";
        assert_eq!(
            truncate_middle(long, long.chars().count() as f64 * CHAR_WIDTH),
            long
        );
        let truncated = truncate_middle(long, 19.0 * CHAR_WIDTH);
        assert_eq!(truncated, "mysql_…_vbp___d___0");
        // Short labels and narrow budgets keep the plain end ellipsis.
        assert_eq!(truncate_middle("extract", 45.0), "extr…");
        assert_eq!(truncate_middle(long, 13.0 * CHAR_WIDTH), "mysql___d___…");
    }

    #[test]
    fn card_label_reserves_space_for_the_markers() {
        let node = LayoutNode {
            label: "mysql___d___dashboard___commerce___vbp___d___0".to_string(),
            width: 280.0,
            is_loop: true,
            loop_max_iterations: Some(10),
            setup_teardown_type: Some(SetupTeardownType::Setup),
            ..LayoutNode::default()
        };
        let label = card_label(&node);
        assert!(label.ends_with(" \u{21bb} 10 \u{2197}"), "{label}");
        assert!(label.contains('\u{2026}'), "{label}");
        assert!(label.contains("_vbp___d___"), "{label}");
    }

    #[test]
    fn group_fills_alternate_and_mix_custom_colors() {
        let mut node = LayoutNode {
            node_type: NodeType::Task,
            is_group: true,
            is_open: true,
            depth: 0,
            ..LayoutNode::default()
        };
        assert_eq!(node_fill(&node), "var(--chakra-colors-bg-muted)");
        node.depth = 1;
        assert_eq!(node_fill(&node), "var(--chakra-colors-bg)");
        node.ui_color = Some("purple.600".to_string());
        assert_eq!(
            node_fill(&node),
            "color-mix(in srgb, var(--chakra-colors-purple-600) 22%, var(--chakra-colors-bg))"
        );
    }
}
