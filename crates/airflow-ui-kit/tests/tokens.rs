//! Pins the checked-in token sheet to the Airflow 3.4.0 values.
//!
//! The expected tables are transcribed from
//! `docs/research/ui-token-tables.md` (the research `token_tables.md`), which
//! was generated from Chakra UI 3.37 with Airflow's `theme.ts` applied.

use std::collections::BTreeMap;

use airflow_ui_kit::TOKENS_CSS;

fn block(start: &str) -> BTreeMap<String, String> {
    let rest = TOKENS_CSS
        .split_once(start)
        .unwrap_or_else(|| panic!("missing selector {start}"))
        .1;
    let body = rest
        .split_once("\n  }")
        .expect("unterminated token block")
        .0;
    body.lines()
        .filter_map(|line| {
            let line = line.trim().strip_suffix(';')?;
            let (name, value) = line.split_once(": ")?;
            Some((name.to_string(), value.to_string()))
        })
        .collect()
}

fn var(map: &BTreeMap<String, String>, name: &str) -> String {
    map.get(name)
        .unwrap_or_else(|| panic!("missing {name}"))
        .clone()
}

#[test]
fn base_surface_sets_the_dark_color_scheme() {
    assert!(TOKENS_CSS.contains("color: var(--chakra-colors-fg);"));
    assert!(TOKENS_CSS.contains("background: var(--chakra-colors-bg);"));
    assert!(TOKENS_CSS.contains("color-scheme: light;"));
    assert!(TOKENS_CSS.contains(".dark {\n  color-scheme: dark;\n}"));
}

#[test]
fn sheet_has_every_base_and_semantic_variable() {
    let base = block(":where(html, .chakra-theme) {");
    let light = block(":root,\n  .light {");
    let dark = block(".dark,\n  .dark .chakra-theme:not(.light) {");
    assert_eq!(base.len(), 557, "base token count from the Chakra sheet");
    assert_eq!(light.len(), 303, "semantic light token count");
    assert_eq!(dark.len(), 303, "semantic dark token count");
    assert_eq!(
        light.keys().collect::<Vec<_>>(),
        dark.keys().collect::<Vec<_>>()
    );
}

#[test]
fn brand_and_gray_ramps_match_the_oklch_palette() {
    let base = block(":where(html, .chakra-theme) {");
    let brand = [
        ("50", "oklch(0.98 0.006 248.717)"),
        ("100", "oklch(0.962 0.012 249.460)"),
        ("200", "oklch(0.923 0.023 255.082)"),
        ("300", "oklch(0.865 0.039 252.420)"),
        ("400", "oklch(0.705 0.066 256.378)"),
        ("500", "oklch(0.575 0.08 257.759)"),
        ("600", "oklch(0.469 0.084 257.657)"),
        ("700", "oklch(0.399 0.084 257.850)"),
        ("800", "oklch(0.324 0.072 260.329)"),
        ("900", "oklch(0.259 0.062 265.566)"),
        ("950", "oklch(0.179 0.05 265.487)"),
    ];
    let gray = [
        ("50", "oklch(0.985 0.004 253)"),
        ("100", "oklch(0.955 0.006 253)"),
        ("200", "oklch(0.915 0.01 253)"),
        ("300", "oklch(0.85 0.016 253)"),
        ("400", "oklch(0.75 0.025 252)"),
        ("500", "oklch(0.63 0.042 252)"),
        ("600", "oklch(0.45 0.055 251)"),
        ("700", "oklch(0.35 0.045 251)"),
        ("800", "oklch(0.28 0.035 251)"),
        ("900", "oklch(0.18 0.03 251)"),
        ("950", "oklch(0.11 0.025 251)"),
    ];
    for (step, value) in brand {
        assert_eq!(var(&base, &format!("--chakra-colors-brand-{step}")), value);
    }
    for (step, value) in gray {
        assert_eq!(var(&base, &format!("--chakra-colors-gray-{step}")), value);
    }
    // `black` is Airflow's blue-black, not #000.
    assert_eq!(
        var(&base, "--chakra-colors-black"),
        "oklch(0.23185 0.0323 266.44)"
    );
    assert_eq!(var(&base, "--chakra-colors-white"), "#FFFFFF");
}

#[test]
fn task_and_run_states_use_the_exact_palette_roles() {
    let base = block(":where(html, .chakra-theme) {");
    let light = block(":root,\n  .light {");
    let dark = block(".dark,\n  .dark .chakra-theme:not(.light) {");
    // (token, palette) from the task/run state table.
    let states = [
        ("active", "blue"),
        ("success", "green"),
        ("failed", "red"),
        ("queued", "stone"),
        ("skipped", "pink"),
        ("up_for_reschedule", "sky"),
        ("up_for_retry", "yellow"),
        ("upstream_failed", "amber"),
        ("running", "cyan"),
        ("restarting", "violet"),
        ("deferred", "purple"),
        ("awaiting_input", "orange"),
        ("scheduled", "zinc"),
        ("none", "gray"),
        ("no_status", "gray"),
        ("removed", "slate"),
        ("brand", "brand"),
        ("danger", "red"),
        ("info", "blue"),
        ("warning", "amber"),
        ("error", "red"),
    ];
    for (token, palette) in states {
        let prefix = format!("--chakra-colors-{token}");
        let role = |step: &str| format!("var(--chakra-colors-{palette}-{step})");
        // `solid` does not vary by mode, so Chakra emits it in the base block.
        assert_eq!(var(&base, &format!("{prefix}-solid")), role("600"));
        assert_eq!(var(&light, &format!("{prefix}-contrast")), "white");
        assert_eq!(var(&light, &format!("{prefix}-fg")), role("800"));
        assert_eq!(var(&light, &format!("{prefix}-subtle")), role("100"));
        assert_eq!(var(&light, &format!("{prefix}-emphasized")), role("300"));
        assert_eq!(var(&light, &format!("{prefix}-focus-ring")), role("800"));

        assert_eq!(var(&dark, &format!("{prefix}-contrast")), "white");
        assert_eq!(var(&dark, &format!("{prefix}-fg")), role("200"));
        assert_eq!(var(&dark, &format!("{prefix}-subtle")), role("900"));
        assert_eq!(var(&dark, &format!("{prefix}-emphasized")), role("700"));
        assert_eq!(var(&dark, &format!("{prefix}-focus-ring")), role("200"));
    }
    // The table's concrete hex anchors for the solid states.
    let expected_solids = [
        ("active", "blue-600"),
        ("success", "green-600"),
        ("failed", "red-600"),
        ("queued", "stone-600"),
        ("skipped", "pink-600"),
        ("up_for_reschedule", "sky-600"),
        ("up_for_retry", "yellow-600"),
        ("upstream_failed", "amber-600"),
        ("running", "cyan-600"),
        ("restarting", "violet-600"),
        ("deferred", "purple-600"),
        ("awaiting_input", "orange-600"),
        ("scheduled", "zinc-600"),
        ("none", "gray-600"),
        ("no_status", "gray-600"),
        ("removed", "slate-600"),
    ];
    for (token, step) in expected_solids {
        let palette = step.rsplit_once('-').unwrap().0;
        assert_eq!(
            var(&base, &format!("--chakra-colors-{token}-solid")),
            format!("var(--chakra-colors-{palette}-600)")
        );
    }
}

#[test]
fn generic_semantic_colors_match_the_mode_table() {
    let light = block(":root,\n  .light {");
    let dark = block(".dark,\n  .dark .chakra-theme:not(.light) {");
    let rows = [
        (
            "bg",
            "var(--chakra-colors-white)",
            "var(--chakra-colors-black)",
        ),
        (
            "bg-subtle",
            "var(--chakra-colors-gray-50)",
            "var(--chakra-colors-gray-950)",
        ),
        (
            "bg-muted",
            "var(--chakra-colors-gray-100)",
            "var(--chakra-colors-gray-900)",
        ),
        (
            "bg-emphasized",
            "var(--chakra-colors-gray-200)",
            "var(--chakra-colors-gray-800)",
        ),
        (
            "bg-inverted",
            "var(--chakra-colors-black)",
            "var(--chakra-colors-white)",
        ),
        (
            "bg-panel",
            "var(--chakra-colors-white)",
            "var(--chakra-colors-gray-950)",
        ),
        (
            "bg-error",
            "var(--chakra-colors-red-50)",
            "var(--chakra-colors-red-950)",
        ),
        (
            "bg-warning",
            "var(--chakra-colors-orange-50)",
            "var(--chakra-colors-orange-950)",
        ),
        (
            "bg-success",
            "var(--chakra-colors-green-50)",
            "var(--chakra-colors-green-950)",
        ),
        (
            "bg-info",
            "var(--chakra-colors-blue-50)",
            "var(--chakra-colors-blue-950)",
        ),
        (
            "fg",
            "var(--chakra-colors-black)",
            "var(--chakra-colors-gray-50)",
        ),
        (
            "fg-muted",
            "var(--chakra-colors-gray-600)",
            "var(--chakra-colors-gray-400)",
        ),
        (
            "fg-subtle",
            "var(--chakra-colors-gray-400)",
            "var(--chakra-colors-gray-500)",
        ),
        (
            "fg-inverted",
            "var(--chakra-colors-gray-50)",
            "var(--chakra-colors-black)",
        ),
        (
            "fg-error",
            "var(--chakra-colors-red-500)",
            "var(--chakra-colors-red-400)",
        ),
        (
            "fg-warning",
            "var(--chakra-colors-orange-600)",
            "var(--chakra-colors-orange-300)",
        ),
        (
            "fg-success",
            "var(--chakra-colors-green-600)",
            "var(--chakra-colors-green-300)",
        ),
        (
            "fg-info",
            "var(--chakra-colors-blue-600)",
            "var(--chakra-colors-blue-300)",
        ),
        (
            "border",
            "var(--chakra-colors-gray-200)",
            "var(--chakra-colors-gray-800)",
        ),
        (
            "border-muted",
            "var(--chakra-colors-gray-100)",
            "var(--chakra-colors-gray-900)",
        ),
        (
            "border-subtle",
            "var(--chakra-colors-gray-50)",
            "var(--chakra-colors-gray-950)",
        ),
        (
            "border-emphasized",
            "var(--chakra-colors-gray-300)",
            "var(--chakra-colors-gray-700)",
        ),
        (
            "border-inverted",
            "var(--chakra-colors-gray-800)",
            "var(--chakra-colors-gray-200)",
        ),
        (
            "border-error",
            "var(--chakra-colors-red-500)",
            "var(--chakra-colors-red-400)",
        ),
        (
            "border-warning",
            "var(--chakra-colors-orange-500)",
            "var(--chakra-colors-orange-400)",
        ),
        (
            "border-success",
            "var(--chakra-colors-green-500)",
            "var(--chakra-colors-green-400)",
        ),
        (
            "border-info",
            "var(--chakra-colors-blue-500)",
            "var(--chakra-colors-blue-400)",
        ),
    ];
    for (name, light_value, dark_value) in rows {
        assert_eq!(
            var(&light, &format!("--chakra-colors-{name}")),
            light_value,
            "{name}"
        );
        assert_eq!(
            var(&dark, &format!("--chakra-colors-{name}")),
            dark_value,
            "{name}"
        );
    }
}

#[test]
fn spacing_radii_typography_breakpoints_and_z_index_match() {
    let base = block(":where(html, .chakra-theme) {");
    let spacing = [
        ("0\\.5", "0.125rem"),
        ("1", "0.25rem"),
        ("1\\.5", "0.375rem"),
        ("2", "0.5rem"),
        ("2\\.5", "0.625rem"),
        ("3", "0.75rem"),
        ("3\\.5", "0.875rem"),
        ("4", "1rem"),
        ("4\\.5", "1.125rem"),
        ("5", "1.25rem"),
        ("6", "1.5rem"),
        ("7", "1.75rem"),
        ("8", "2rem"),
        ("9", "2.25rem"),
        ("10", "2.5rem"),
        ("11", "2.75rem"),
        ("12", "3rem"),
        ("14", "3.5rem"),
        ("16", "4rem"),
        ("20", "5rem"),
        ("24", "6rem"),
        ("28", "7rem"),
        ("32", "8rem"),
        ("36", "9rem"),
        ("40", "10rem"),
        ("44", "11rem"),
        ("48", "12rem"),
        ("52", "13rem"),
        ("56", "14rem"),
        ("60", "15rem"),
        ("64", "16rem"),
        ("72", "18rem"),
        ("80", "20rem"),
        ("96", "24rem"),
    ];
    for (token, value) in spacing {
        assert_eq!(
            var(&base, &format!("--chakra-spacing-{token}")),
            value,
            "{token}"
        );
    }
    assert_eq!(
        base.keys()
            .filter(|key| key.starts_with("--chakra-spacing-"))
            .count(),
        34,
        "spacing token count"
    );

    let radii = [
        ("none", "0"),
        ("2xs", "0.0625rem"),
        ("xs", "0.125rem"),
        ("sm", "0.25rem"),
        ("md", "0.375rem"),
        ("lg", "0.5rem"),
        ("xl", "0.75rem"),
        ("2xl", "1rem"),
        ("3xl", "1.5rem"),
        ("4xl", "2rem"),
        ("full", "9999px"),
    ];
    for (token, value) in radii {
        assert_eq!(
            var(&base, &format!("--chakra-radii-{token}")),
            value,
            "{token}"
        );
    }
    assert_eq!(var(&base, "--chakra-radii-l1"), "var(--chakra-radii-xs)");
    assert_eq!(var(&base, "--chakra-radii-l2"), "var(--chakra-radii-sm)");
    assert_eq!(var(&base, "--chakra-radii-l3"), "var(--chakra-radii-md)");

    let font_sizes = [
        ("2xs", "0.625rem"),
        ("xs", "0.75rem"),
        ("sm", "0.875rem"),
        ("md", "1rem"),
        ("lg", "1.125rem"),
        ("xl", "1.25rem"),
        ("2xl", "1.5rem"),
        ("3xl", "1.875rem"),
        ("4xl", "2.25rem"),
        ("5xl", "3rem"),
        ("6xl", "3.75rem"),
        ("7xl", "4.5rem"),
        ("8xl", "6rem"),
        ("9xl", "8rem"),
    ];
    for (token, value) in font_sizes {
        assert_eq!(
            var(&base, &format!("--chakra-font-sizes-{token}")),
            value,
            "{token}"
        );
    }

    let breakpoints = [
        ("sm", "480px"),
        ("md", "768px"),
        ("lg", "1024px"),
        ("xl", "1280px"),
        ("2xl", "1536px"),
    ];
    for (token, value) in breakpoints {
        assert_eq!(
            var(&base, &format!("--chakra-breakpoints-{token}")),
            value,
            "{token}"
        );
    }

    let z_index = [
        ("hide", "-1"),
        ("base", "0"),
        ("docked", "10"),
        ("dropdown", "1000"),
        ("sticky", "1100"),
        ("banner", "1200"),
        ("overlay", "1300"),
        ("modal", "1400"),
        ("popover", "1500"),
        ("skip-nav", "1600"),
        ("toast", "1700"),
        ("tooltip", "1800"),
        ("max", "2147483647"),
    ];
    for (token, value) in z_index {
        assert_eq!(
            var(&base, &format!("--chakra-z-index-{token}")),
            value,
            "{token}"
        );
    }

    let durations = [
        ("fastest", "50ms"),
        ("faster", "100ms"),
        ("fast", "150ms"),
        ("moderate", "200ms"),
        ("slow", "300ms"),
        ("slower", "400ms"),
        ("slowest", "500ms"),
    ];
    for (token, value) in durations {
        assert_eq!(
            var(&base, &format!("--chakra-durations-{token}")),
            value,
            "{token}"
        );
    }
}

#[test]
fn shadows_keep_the_color_mix_declarations() {
    let light = block(":root,\n  .light {");
    let dark = block(".dark,\n  .dark .chakra-theme:not(.light) {");
    assert_eq!(
        var(&light, "--chakra-shadows-md"),
        "0px 4px 8px color-mix(in srgb, var(--chakra-colors-gray-900) 10%, transparent), 0px 0px 1px color-mix(in srgb, var(--chakra-colors-gray-900) 30%, transparent)"
    );
    assert_eq!(
        var(&dark, "--chakra-shadows-md"),
        "0px 4px 8px color-mix(in srgb, black 64%, transparent), 0px 0px 1px inset color-mix(in srgb, var(--chakra-colors-gray-300) 30%, transparent)"
    );
}
