//! Pool usage bar: one flex row of running/queued/open (and optionally
//! deferred) slots, with scheduled/deferred shown as secondary stats.
//!
//! Port of `components/PoolBar.tsx`. The bar doubles as a filter link to the
//! Task Instances list for every slot except the free "open" slots.

use dioxus::prelude::*;

use airflow_ui_kit::components::{StateIcon, Tooltip, TooltipSide};
use airflow_ui_kit::state::{Palette, TaskState};
use airflow_ui_kit::table::format_number;

/// Sentinel for a pool with no slot limit (`UNLIMITED_SLOTS`).
pub const UNLIMITED_SLOTS: i64 = -1;

/// The five slot counters a pool exposes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolSlots {
    /// Free slots.
    pub open: i64,
    /// Running slots.
    pub running: i64,
    /// Queued slots.
    pub queued: i64,
    /// Scheduled (not yet queued) slots.
    pub scheduled: i64,
    /// Deferred slots.
    pub deferred: i64,
}

impl PoolSlots {
    /// Reads the counters from a `PoolResponse`-shaped value.
    pub const fn new(open: i64, running: i64, queued: i64, scheduled: i64, deferred: i64) -> Self {
        Self {
            open,
            running,
            queued,
            scheduled,
            deferred,
        }
    }

    fn value(self, slot: SlotKind) -> i64 {
        match slot {
            SlotKind::Open => self.open,
            SlotKind::Running => self.running,
            SlotKind::Queued => self.queued,
            SlotKind::Scheduled => self.scheduled,
            SlotKind::Deferred => self.deferred,
        }
    }
}

/// Props for [`PoolBar`].
#[derive(Props, Clone, PartialEq)]
pub struct PoolBarProps {
    /// Slot counters.
    pub slots: PoolSlots,
    /// Total slots (`-1` for unlimited).
    pub total_slots: i64,
    /// Pool name; when present, used slots link to the filtered Task Instances list.
    #[props(default)]
    pub pool_name: Option<String>,
    /// Whether deferred slots consume pool slots (`include_deferred`).
    #[props(default)]
    pub include_deferred: bool,
    /// Dashboard aggregate mode (no pool name; deferred is in the bar).
    #[props(default)]
    pub dashboard: bool,
    /// Active UI language, e.g. `en` or `de`.
    #[props(default = "en".to_string())]
    pub language: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotKind {
    Open,
    Running,
    Queued,
    Scheduled,
    Deferred,
}

impl SlotKind {
    const ALL: [Self; 5] = [
        Self::Open,
        Self::Running,
        Self::Queued,
        Self::Scheduled,
        Self::Deferred,
    ];

    const fn key(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Running => "running",
            Self::Queued => "queued",
            Self::Scheduled => "scheduled",
            Self::Deferred => "deferred",
        }
    }

    fn label(self, locale: &crate::i18n::WidgetLocale) -> String {
        locale.t("common", &format!("states.{}", self.key()))
    }

    const fn palette(self) -> Palette {
        match self {
            Self::Open => Palette::Success,
            Self::Running => Palette::Running,
            Self::Queued => Palette::Queued,
            Self::Scheduled => Palette::Scheduled,
            Self::Deferred => Palette::Deferred,
        }
    }

    const fn icon_state(self) -> Option<TaskState> {
        match self {
            // `slotConfigs` renders open slots with the success icon.
            Self::Open => Some(TaskState::Success),
            Self::Running => Some(TaskState::Running),
            Self::Queued => Some(TaskState::Queued),
            Self::Scheduled => Some(TaskState::Scheduled),
            Self::Deferred => Some(TaskState::Deferred),
        }
    }
}

/// Slot usage bar for one pool, or the dashboard's aggregate row.
///
/// Port of `components/PoolBar.tsx`; used slots link to the filtered Task
/// Instances list, while the free `open` slots do not.
#[component]
pub fn PoolBar(props: PoolBarProps) -> Element {
    let locale = crate::i18n::use_widget_locale(&props.language);
    let unlimited = props.total_slots == UNLIMITED_SLOTS;
    let dashboard = props.dashboard;
    let include_deferred_in_bar = props.include_deferred;
    let bar_slots = SlotKind::ALL
        .into_iter()
        .filter(|slot| {
            matches!(slot, SlotKind::Running | SlotKind::Queued | SlotKind::Open)
                || ((dashboard || include_deferred_in_bar) && *slot == SlotKind::Deferred)
        })
        .collect::<Vec<_>>();
    let info_slots = SlotKind::ALL
        .into_iter()
        .filter(|slot| {
            *slot == SlotKind::Scheduled
                || (!dashboard && !include_deferred_in_bar && *slot == SlotKind::Deferred)
        })
        .collect::<Vec<_>>();

    let displayed = bar_slots
        .into_iter()
        .filter_map(|slot| {
            let value = props.slots.value(slot);
            let unlimited_open = slot == SlotKind::Open && value == UNLIMITED_SLOTS;
            (value > 0 || unlimited_open).then_some((slot, value, unlimited_open))
        })
        .collect::<Vec<_>>();
    let used_slots = displayed
        .iter()
        .filter(|(slot, _, _)| *slot != SlotKind::Open)
        .map(|(_, value, _)| *value)
        .sum::<i64>();
    let info = info_slots
        .into_iter()
        .filter_map(|slot| {
            let value = props.slots.value(slot);
            (value > 0).then_some((slot, value))
        })
        .collect::<Vec<_>>();

    rsx! {
        div { class: "airflow-pool-bar",
            div { class: "airflow-pool-bar__track",
                for (slot, value, unlimited_open) in displayed {
                    {
                        let flex_value = if unlimited {
                            if slot == SlotKind::Open {
                                used_slots.max(1) as f64
                            } else {
                                value as f64
                            }
                        } else if props.total_slots > 0 {
                            value as f64 / props.total_slots as f64
                        } else {
                            0.0
                        };
                        let display_value = if unlimited_open {
                            "∞".to_string()
                        } else {
                            format_number(value.max(0) as usize)
                        };
                        let label = slot.label(&locale);
                        let fill = format!(
                            "background:var(--chakra-colors-{}-solid);color:var(--chakra-colors-{}-contrast);",
                            slot.palette().as_str(),
                            slot.palette().as_str()
                        );
                        let content = rsx! {
                            div {
                                class: "airflow-pool-bar__slot",
                                style: fill,
                                Tooltip {
                                    content: rsx! { "{label}" },
                                    side: TooltipSide::Top,
                                    StateIcon { size: 14, state: slot.icon_state() }
                                    // A `Text` paragraph upstream; the block boundary is part
                                    // of the page's visible text structure.
                                    p { class: "airflow-pool-bar__count", "{display_value}" }
                                }
                            }
                        };
                        let href = if slot == SlotKind::Open {
                            None
                        } else {
                            props
                                .pool_name
                                .as_deref()
                                .map(|pool_name| pool_filter_href(slot.key(), pool_name))
                        };
                        if let Some(href) = href {
                            rsx! {
                                a {
                                    class: "airflow-pool-bar__segment",
                                    style: "flex:{flex_value}",
                                    href: airflow_ui_api::with_base(&href),
                                    {content}
                                }
                            }
                        } else {
                            rsx! {
                                div {
                                    class: "airflow-pool-bar__segment",
                                    style: "flex:{flex_value}",
                                    {content}
                                }
                            }
                        }
                    }
                }
            }
            div { class: "airflow-pool-bar__info",
                for (slot, value) in info {
                    {
                        let label = slot.label(&locale);
                        rsx! {
                            span { class: "airflow-pool-bar__info-item",
                                StateIcon { size: 12, state: slot.icon_state() }
                                p { class: "airflow-pool-bar__info-text",
                                    "{label}: {format_number(value.max(0) as usize)}"
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn pool_filter_href(state: &str, pool_name: &str) -> String {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("task_state", state)
        .append_pair("pool_name_pattern", pool_name)
        .finish();
    format!("/task_instances?{query}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_used_slots_link_to_the_task_list() {
        assert_eq!(
            pool_filter_href("running", "default_pool"),
            "/task_instances?task_state=running&pool_name_pattern=default_pool"
        );
        assert_eq!(SlotKind::Open.key(), "open");
        assert_eq!(SlotKind::Open.palette(), Palette::Success);
    }

    #[test]
    fn slot_values_read_the_right_counter() {
        let slots = PoolSlots::new(127, 1, 2, 3, 4);
        assert_eq!(slots.value(SlotKind::Open), 127);
        assert_eq!(slots.value(SlotKind::Deferred), 4);
    }

    #[test]
    fn slot_labels_use_the_common_states_keys() {
        let locale = crate::i18n::WidgetLocale::new("de");
        assert_eq!(SlotKind::Open.label(&locale), "Frei");
        assert_eq!(SlotKind::Running.label(&locale), "Laufend");
        assert_eq!(SlotKind::Queued.label(&locale), "Wartend");
        assert_eq!(SlotKind::Scheduled.label(&locale), "Geplant");
        assert_eq!(SlotKind::Deferred.label(&locale), "Delegiert");
    }
}
