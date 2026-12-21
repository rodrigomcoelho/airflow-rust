//! One pool card: the header, the edit/delete actions and the slot bar.
//!
//! Ports `pages/Pools/PoolBarCard.tsx` and `components/PoolBar.tsx` of Apache Airflow 3.4.0.

use airflow_ui_api::dto::admin::PoolResponse;
use airflow_ui_api::{QueryKey, QueryParams};

use airflow_ui_kit::{StateIcon, TaskState, format_number};
use dioxus::prelude::*;

use crate::data::config::use_config;
use crate::shell::use_shell;

use super::form::{DeletePoolDialog, EditPoolDialog};

/// `UNLIMITED_SLOTS` (`components/PoolBar.tsx:33`).
pub const UNLIMITED_SLOTS: i64 = -1;

/// One slot segment of the bar, after `slotConfigs` and the include-deferred rule.
#[derive(Clone, Debug, PartialEq)]
struct BarSlot {
    /// `running`, `queued`, `scheduled`, `deferred` or `open`.
    kind: &'static str,
    /// The number rendered inside the segment; `None` is the infinity marker.
    count: Option<u64>,
    /// The flex value: a slot share for a finite pool, a count when the pool is unlimited.
    flex: f64,
    /// URL for the task-instance filter; empty for the open segment.
    href: String,
}

impl BarSlot {
    fn display(&self) -> String {
        self.count
            .map(|count| format_number(count as usize))
            .unwrap_or_else(|| "∞".to_string())
    }

    fn state(&self) -> Option<TaskState> {
        match self.kind {
            "running" => Some(TaskState::Running),
            "queued" => Some(TaskState::Queued),
            "scheduled" => Some(TaskState::Scheduled),
            "deferred" => Some(TaskState::Deferred),
            "open" => Some(TaskState::Success),
            _ => None,
        }
    }

    fn label(&self, shell: &crate::shell::ShellContext) -> String {
        shell.t("common", &format!("states.{}", self.kind))
    }
}

/// The rendered card.
#[component]
pub(crate) fn PoolBarCard(pool: PoolResponse) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let show_team = multi_team && pool.team_name.is_some();
    let slots_label = shell.t("admin", "pools.form.slots");
    let description = pool.description.clone().unwrap_or_default();
    let slots_text = if pool.slots == UNLIMITED_SLOTS {
        "∞".to_string()
    } else {
        format_number(pool.slots.max(0) as usize)
    };
    let deferred_tooltip = shell.t("admin", "pools.deferredSlotsIncluded");
    let edit_label = shell.t("admin", "pools.edit");
    let delete_label = shell.t("admin", "pools.delete.title");
    let slots = bar_slots(&pool);

    rsx! {
        div { class: "pools-card",
            div { class: "pools-card-header",
                div { class: "pools-card-body",
                    div { class: "pools-card-title-row",
                        p { class: "pools-card-title",
                            "{pool.name} ({slots_text} {slots_label})"
                            if show_team {
                                " ("
                                crate::pages::teams::TeamName { team_name: pool.team_name.clone() }
                                ")"
                            }
                            if pool.include_deferred {
                                span {
                                    class: "pools-deferred-icon",
                                    title: deferred_tooltip,
                                    StateIcon { state: Some(TaskState::Deferred), size: 18 }
                                }
                            }
                        }
                        div { class: "pools-card-actions",
                            EditPoolDialog {
                                pool: pool.clone(),
                                label: edit_label,
                                multi_team,
                            }
                            if pool.name != "default_pool" {
                                DeletePoolDialog {
                                    pool_name: pool.name.clone(),
                                    label: delete_label,
                                }
                            }
                        }
                    }
                    // Upstream renders the description as a raw text node (`PoolBarCard.tsx:70-74`,
                    // `pool.description ?? <Text/>`); keep the inherited body style and size.
                    if !description.is_empty() {
                        "{description}"
                    }
                }
            }
            div { class: "pools-card-bar",
                div { class: "pools-bar",
                    for slot in slots.bar {
                        if slot.href.is_empty() {
                            div {
                                key: "{slot.kind}",
                                class: "pools-bar-slot pools-bar-slot--{slot.kind}",
                                style: "flex:{slot.flex};",
                                title: slot.label(&shell),
                                span { class: "pools-bar-slot-icon", StateIcon { state: slot.state(), size: 16 } }
                                p { class: "pools-bar-slot-value", "{slot.display()}" }
                            }
                        } else {
                            a {
                                key: "{slot.kind}",
                                href: airflow_ui_api::with_base(&slot.href),
                                class: "pools-bar-slot pools-bar-slot--{slot.kind}",
                                style: "flex:{slot.flex};",
                                title: slot.label(&shell),
                                span { class: "pools-bar-slot-icon", StateIcon { state: slot.state(), size: 16 } }
                                p { class: "pools-bar-slot-value", "{slot.display()}" }
                            }
                        }
                    }
                }
                div { class: "pools-bar-info",
                    for slot in slots.info {
                        div { class: "pools-bar-info-item", key: "{slot.kind}",
                            StateIcon { state: slot.state(), size: 12 }
                            p { class: "pools-bar-info-text", "{slot.label(&shell)}: {slot.display()}" }
                        }
                    }
                }
            }
        }
    }
}

/// The two slot groups of `PoolBar` (`components/PoolBar.tsx:45-83`).
struct PoolBarSlots {
    bar: Vec<BarSlot>,
    info: Vec<BarSlot>,
}

fn bar_slots(pool: &PoolResponse) -> PoolBarSlots {
    let include_deferred = pool.include_deferred;
    let total = pool.slots;
    let unlimited = total == UNLIMITED_SLOTS;
    let values = [
        ("running", pool.running_slots),
        ("queued", pool.queued_slots),
        ("scheduled", pool.scheduled_slots),
        ("deferred", pool.deferred_slots),
        ("open", pool.open_slots),
    ];
    let value = |kind: &str| {
        values
            .iter()
            .find(|(name, _)| *name == kind)
            .map(|(_, value)| *value)
            .unwrap_or(0)
            .max(0)
    };
    let mut used = 0.0;
    let mut bar = Vec::new();
    // `slotConfigs` order is open, running, queued, scheduled, deferred; the bar keeps that
    // order after the `barSlots` filter (`PoolBar.tsx:45-66`).
    for kind in ["open", "running", "queued"] {
        let raw = value(kind);
        let is_open = kind == "open";
        let count = if is_open && pool.open_slots == UNLIMITED_SLOTS {
            None
        } else {
            Some(raw as u64)
        };
        if !is_open {
            used += raw as f64;
        }
        bar.push(BarSlot {
            kind,
            count,
            flex: if unlimited {
                if is_open { used.max(1.0) } else { raw as f64 }
            } else if total > 0 {
                raw as f64 / total as f64
            } else {
                0.0
            },
            href: if is_open {
                String::new()
            } else {
                task_instances_url(kind, &pool.name)
            },
        });
    }
    if include_deferred {
        let raw = value("deferred");
        used += raw as f64;
        bar.push(BarSlot {
            kind: "deferred",
            count: Some(raw as u64),
            flex: if unlimited {
                raw as f64
            } else if total > 0 {
                raw as f64 / total as f64
            } else {
                0.0
            },
            href: task_instances_url("deferred", &pool.name),
        });
    }
    // Unlimited open slots are measured against the used segments, not the configured slots.
    if unlimited && let Some(open) = bar.iter_mut().find(|slot| slot.kind == "open") {
        open.flex = used.max(1.0);
    }
    // Zero-value bar segments are not rendered (`slot.slotValue > 0`).
    bar.retain(|slot| slot.count.is_none_or(|count| count > 0));

    let mut info = Vec::new();
    let scheduled = value("scheduled");
    if scheduled > 0 {
        info.push(BarSlot {
            kind: "scheduled",
            count: Some(scheduled as u64),
            flex: 0.0,
            href: String::new(),
        });
    }
    if !include_deferred {
        let raw = value("deferred");
        if raw > 0 {
            info.push(BarSlot {
                kind: "deferred",
                count: Some(raw as u64),
                flex: 0.0,
                href: String::new(),
            });
        }
    }
    PoolBarSlots { bar, info }
}

fn task_instances_url(state: &str, pool: &str) -> String {
    let mut params = QueryParams::new();
    params.set(QueryKey::TaskState, state);
    params.set(QueryKey::PoolNamePattern, pool);
    format!("/task_instances?{}", params.to_query_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::QueryClient;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(QueryClient::new);
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    fn pool(slots: i64, running: i64, queued: i64, open: i64, deferred: i64) -> PoolResponse {
        PoolResponse {
            name: "p".to_string(),
            slots,
            description: None,
            include_deferred: false,
            occupied_slots: running + queued,
            running_slots: running,
            queued_slots: queued,
            scheduled_slots: 0,
            open_slots: open,
            deferred_slots: deferred,
            team_name: None,
        }
    }

    #[test]
    fn a_finite_pool_splits_the_bar_by_slot_share() {
        let bar = bar_slots(&pool(10, 3, 2, 5, 0));
        assert_eq!(
            bar.bar
                .iter()
                .map(|slot| (slot.kind, slot.flex, slot.count))
                .collect::<Vec<_>>(),
            [
                ("open", 0.5, Some(5)),
                ("running", 0.3, Some(3)),
                ("queued", 0.2, Some(2))
            ]
        );
        assert!(bar.info.is_empty());
    }

    #[test]
    fn unlimited_open_slots_get_the_infinity_marker_and_the_used_width() {
        let mut unlimited = pool(-1, 2, 1, -1, 0);
        unlimited.include_deferred = true;
        let bar = bar_slots(&unlimited);
        let open = bar.bar.iter().find(|slot| slot.kind == "open").unwrap();
        assert_eq!(open.count, None);
        assert_eq!(open.display(), "∞");
        assert_eq!(open.flex, 3.0);
        assert_eq!(
            bar.bar
                .iter()
                .find(|slot| slot.kind == "running")
                .unwrap()
                .flex,
            2.0
        );
    }

    #[test]
    fn deferred_is_a_bar_segment_only_when_the_pool_includes_it() {
        let without = bar_slots(&pool(10, 1, 1, 8, 2));
        assert!(!without.bar.iter().any(|slot| slot.kind == "deferred"));
        assert!(without.info.iter().any(|slot| slot.kind == "deferred"));
        let mut with = pool(10, 1, 1, 8, 2);
        with.include_deferred = true;
        let with = bar_slots(&with);
        assert!(with.bar.iter().any(|slot| slot.kind == "deferred"));
        assert!(!with.info.iter().any(|slot| slot.kind == "deferred"));
    }

    #[test]
    fn zero_slots_do_not_divide_by_zero() {
        let bar = bar_slots(&pool(0, 0, 0, 0, 0));
        assert!(bar.bar.is_empty());
    }

    #[test]
    fn slot_links_open_the_matching_task_instance_filter() {
        assert_eq!(
            task_instances_url("running", "pool name"),
            "/task_instances?task_state=running&pool_name_pattern=pool+name"
        );
    }

    #[test]
    fn ssr_renders_the_title_bar_and_info_row() {
        let mut fixture = pool(10, 3, 2, 5, 2);
        fixture.description = Some("d".to_string());
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { PoolBarCard { pool: fixture } }
        });
        assert!(html.contains("p (10 Slots)"), "{html}");
        assert!(html.contains(">d<"), "{html}");
        // The open segment is a div; running and queued link to the task-instance filter.
        assert!(html.contains("pools-bar-slot--open"), "{html}");
        assert!(
            html.contains("href=\"/task_instances?task_state=running&#38;pool_name_pattern=p\""),
            "{html}"
        );
        assert!(
            html.contains("href=\"/task_instances?task_state=queued"),
            "{html}"
        );
        // Deferred is an info row until the pool includes it.
        assert!(html.contains("Deferred: 2"), "{html}");
    }

    #[test]
    fn ssr_renders_the_pool_title_without_a_team_when_teamless() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { PoolBarCard { pool: pool(10, 3, 2, 5, 0) } }
        });
        assert!(!html.contains("airflow-team-link"), "{html}");
    }
}
