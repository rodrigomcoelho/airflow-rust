//! SSR tests for the component markup and recipes.

use airflow_ui_kit::{
    ActionBar, ActionBarCloseTrigger, ActionBarSelectionTrigger, ActionBarSeparator, ApiError,
    Badge, BadgeVariant, Button, ButtonVariant, Dialog, DialogPreview, DialogSize, DurationCell,
    ErrorAlert, RunType, RunTypeIcon, StateBadge, StateIcon, TaskState, Time, Toast, ToastKind,
    Toaster, Tooltip, TruncatedText,
};
use dioxus::prelude::*;

fn render(element: Element) -> String {
    dioxus_ssr::render_element(element)
}

#[test]
fn state_badge_matches_the_solid_recipe() {
    let html = render(rsx! {
            StateBadge { state: TaskState::Failed, "Failed" }
    });
    assert!(html.contains(r#"data-testid="state-badge""#), "{html}");
    assert!(html.contains("airflow-badge--solid"));
    assert!(html.contains("airflow-state-badge--sm"));
    assert!(!html.contains("airflow-state-badge--icon-only"));
    assert!(html.contains("--cp-solid:var(--chakra-colors-failed-solid)"));
    assert!(html.contains("Failed"));
    // Feather FiX path.
    assert!(html.contains(r#"<line x1="18" y1="6""#));
}

#[test]
fn a_null_state_is_the_none_palette_with_the_default_icon() {
    let html = render(rsx! { StateBadge {} });
    assert!(html.contains("airflow-state-badge--icon-only"));
    assert!(html.contains("airflow-state-badge--uncolored"));
    assert!(html.contains("--cp-solid:var(--chakra-colors-none-solid)"));
    // Lucide LuCircleDashed.
    assert!(html.contains("M10.1 2.18"));
}

#[test]
fn every_state_icon_is_distinct_and_non_empty() {
    let mut seen = std::collections::BTreeSet::new();
    for state in TaskState::ALL {
        let html = render(rsx! { StateIcon { state, size: 12 } });
        assert!(html.contains("<svg"), "{state:?} rendered no svg");
        assert!(html.contains(r#"width="12px""#));
        assert!(seen.insert(html), "duplicate icon for {state:?}");
    }
}

#[test]
fn time_renders_in_the_selected_zone_with_a_utc_title() {
    let html = render(rsx! {
            Time { datetime: "2026-12-04T15:01:47Z".to_string(), timezone: "Europe/Lisbon".to_string() }
    });
    assert!(html.contains(r#"data-testid="time-display""#));
    assert!(html.contains(r#"datetime="2026-12-04T15:01:47Z""#));
    assert!(html.contains(r#"title="2026-12-04 15:01:47 UTC""#));
    assert!(html.contains("2026-12-04 15:01:47"));

    let utc = render(rsx! {
            Time { datetime: "2026-12-04T15:01:47Z".to_string() }
    });
    assert!(
        !utc.contains("title="),
        "UTC must not repeat itself in a tooltip"
    );

    let invalid = render(rsx! { Time { datetime: "nope".to_string() } });
    assert_eq!(invalid, "");
}

#[test]
fn duration_cell_puts_the_exact_value_in_the_title() {
    let html = render(rsx! { DurationCell { duration: 3_725.412 } });
    assert!(html.contains(r#"title="1h 2m 5.412s""#));
    assert!(html.contains(">1h 2m</span>"));
    assert_eq!(render(rsx! { DurationCell {} }), "");
}

#[test]
fn run_type_icons_follow_the_upstream_mapping() {
    let manual = render(rsx! { RunTypeIcon { run_type: RunType::Manual } });
    assert!(manual.contains("airflow-run-type-icon"));
    assert!(manual.contains("M8 5v14l11-7z"));
    let asset = render(rsx! { RunTypeIcon { run_type: RunType::AssetTriggered } });
    assert!(asset.contains("M3 12v3c0 1.657"));
    assert_eq!(render(rsx! { RunTypeIcon {} }), "");
}

#[test]
fn truncated_text_clamps_and_keeps_the_full_title() {
    let html = render(rsx! { TruncatedText { text: "a long value" } });
    assert!(html.contains(r#"data-testid="truncated-text""#));
    assert!(html.contains(r#"title="a long value""#));
    assert!(html.contains("airflow-truncated-text"));
}

#[test]
fn error_alert_hides_duplicate_detail_and_renders_the_rest() {
    let html = render(rsx! {
            ErrorAlert {
                error: ApiError {
                    status: 409,
                    message: "Conflict".to_string(),
                    detail: Some("dag already exists".to_string()),
                }
            }
    });
    assert!(html.contains(r#"data-testid="error-alert""#));
    assert!(html.contains("409 Conflict"));
    assert!(html.contains("dag already exists"));
    assert!(html.contains("airflow-alert-detail"));

    let duplicate = render(rsx! {
            ErrorAlert {
                error: ApiError {
                    status: 500,
                    message: "same".to_string(),
                    detail: Some("same".to_string()),
                }
            }
    });
    assert!(!duplicate.contains("airflow-alert-detail"));
    assert_eq!(render(rsx! { ErrorAlert {} }), "");
}

#[test]
fn button_uses_chakra_defaults_and_a_custom_variant() {
    let html = render(rsx! { Button { "Save" } });
    assert!(html.contains(r#"type="button""#));
    assert!(html.contains("airflow-button--solid"));
    assert!(html.contains("airflow-button--sm"));
    assert!(html.contains("--cp-solid:var(--chakra-colors-brand-solid)"));

    let outline = render(rsx! { Button { variant: ButtonVariant::Outline, "Cancel" } });
    assert!(outline.contains("airflow-button--outline"));

    let merged = render(rsx! { Button { class: "layout-class", "Save" } });
    assert!(merged.contains("airflow-button--solid"));
    assert!(merged.contains("layout-class"));
}

#[test]
fn badge_defaults_to_subtle_and_sm() {
    let html = render(rsx! { Badge { "3" } });
    assert!(html.contains("airflow-badge--subtle"));
    assert!(html.contains("airflow-badge--sm"));
    let solid = render(rsx! { Badge { variant: BadgeVariant::Solid, "3" } });
    assert!(solid.contains("airflow-badge--solid"));
}

#[test]
fn action_bar_renders_only_while_open() {
    assert_eq!(render(rsx! { ActionBar { "x" } }), "");
    let html = render(rsx! {
            ActionBar {
                open: true,
                ActionBarSelectionTrigger { "2 selected" }
                ActionBarSeparator {}
                ActionBarCloseTrigger {}
            }
    });
    assert!(html.contains("airflow-actionbar"));
    assert!(html.contains("airflow-actionbar-selection"));
    assert!(html.contains("airflow-actionbar-separator"));
    assert!(html.contains(r#"role="separator""#));
    assert!(html.contains("2 selected"));
}

#[test]
fn toaster_renders_types_titles_closable_state() {
    let html = render(rsx! {
            Toaster {
                toasts: vec![
                    Toast::new(1, ToastKind::Success, "Saved").description("All good"),
                    Toast::new(2, ToastKind::Error, "Failed").not_closable(),
                ],
            }
    });
    assert!(html.contains(r#"data-type="success""#));
    assert!(html.contains(r#"data-type="error""#));
    assert!(html.contains("Saved"));
    assert!(html.contains("All good"));
    assert_eq!(html.matches("airflow-toast-close").count(), 1);
}

#[test]
fn tooltip_mounts_the_primitives_trigger_and_root() {
    let html = render(rsx! {
            Tooltip { content: rsx! { "Delete" }, Button { "x" } }
    });
    assert!(html.contains("airflow-tooltip-root"));
    assert!(html.contains("airflow-tooltip-trigger"));
    assert!(html.contains(r#"aria-describedby="dxc-"#));
}

#[test]
fn dialog_preview_reuses_the_dialog_chrome() {
    let html = render(rsx! {
            DialogPreview {
                open: true,
                title: "Delete dag",
                size: DialogSize::Xl,
                footer: rsx! { Button { "Confirm" } },
                "Body"
            }
    });
    assert!(html.contains("airflow-dialog-overlay"));
    assert!(html.contains("airflow-dialog--xl"));
    assert!(html.contains(r#"role="dialog""#));
    assert!(html.contains("airflow-dialog-header"));
    assert!(html.contains("Delete dag"));
    assert!(html.contains("airflow-dialog-footer"));
}

#[test]
fn dialog_is_empty_until_hydrated() {
    // dioxus-primitives mounts dialog content in an effect; a static render must
    // not leak an overlay into the first paint.
    let html = render(rsx! { Dialog { open: true, title: "Hi", "Body" } });
    assert!(!html.contains("airflow-dialog"));
}
