//! The dashboard Pool Slots summary (`pages/Dashboard/PoolSummary/PoolSummary.tsx`).
//!
//! The aggregate mirrors the reference arithmetic: an unlimited pool makes the whole bar
//! unlimited, deferred slots count only when `include_deferred` is set on that pool, and the
//! per-slot "how many pools have this slot" map is only used to switch the bar into its dashboard
//! shape (the widgets [`airflow_ui_widgets::charts::PoolBar`] has a `dashboard` flag for this).

use dioxus::prelude::*;

use airflow_ui_api::dto::admin::PoolResponse;
use airflow_ui_kit::components::{StateIcon, Tooltip, TooltipSide};
use airflow_ui_kit::state::TaskState;
use airflow_ui_kit::table::format_number;
use airflow_ui_widgets::charts::{PoolBar, PoolSlots, UNLIMITED_SLOTS};

use crate::shell::context::use_shell;

use super::icons::bi_target_lock;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PoolAggregate {
    pub total_slots: i64,
    pub slots: PoolSlots,
    pub deferred_not_counted: i64,
}

/// `PoolSummary.tsx:50-99`: sum the slot counters and track deferred slots not counted.
pub(crate) fn aggregate(pools: &[PoolResponse]) -> PoolAggregate {
    let has_unlimited = pools.iter().any(|pool| pool.slots == UNLIMITED_SLOTS);
    let total_slots = if has_unlimited {
        UNLIMITED_SLOTS
    } else {
        pools.iter().map(|pool| pool.slots).sum()
    };
    let mut slots = PoolSlots::default();
    let mut deferred_not_counted = 0;
    for pool in pools {
        for (kind, value) in [
            (Slot::Deferred, pool.deferred_slots),
            (Slot::Open, pool.open_slots),
            (Slot::Queued, pool.queued_slots),
            (Slot::Running, pool.running_slots),
            (Slot::Scheduled, pool.scheduled_slots),
        ] {
            if kind == Slot::Deferred && !pool.include_deferred {
                deferred_not_counted += value;
                continue;
            }
            let current = kind.get(slots);
            if value == UNLIMITED_SLOTS {
                kind.set(&mut slots, UNLIMITED_SLOTS);
            } else if value > 0 && current != UNLIMITED_SLOTS {
                kind.set(&mut slots, current.saturating_add(value));
            }
        }
    }
    PoolAggregate {
        total_slots,
        slots,
        deferred_not_counted,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slot {
    Deferred,
    Open,
    Queued,
    Running,
    Scheduled,
}

impl Slot {
    fn get(self, slots: PoolSlots) -> i64 {
        match self {
            Slot::Deferred => slots.deferred,
            Slot::Open => slots.open,
            Slot::Queued => slots.queued,
            Slot::Running => slots.running,
            Slot::Scheduled => slots.scheduled,
        }
    }

    fn set(self, slots: &mut PoolSlots, value: i64) {
        let target = match self {
            Slot::Deferred => &mut slots.deferred,
            Slot::Open => &mut slots.open,
            Slot::Queued => &mut slots.queued,
            Slot::Running => &mut slots.running,
            Slot::Scheduled => &mut slots.scheduled,
        };
        *target = value;
    }
}

#[component]
pub(crate) fn PoolSummary(pools: Option<Vec<PoolResponse>>, loading: bool) -> Element {
    let shell = use_shell();
    let has_pools_access = shell.data.read().authorized("Pools");
    let summary = pools.as_deref().map(aggregate);

    rsx! {
        div { class: "dashboard-pool",
            div { class: "dashboard-pool-heading",
                div { class: "dashboard-pool-heading-label",
                    {bi_target_lock("1em")}
                    h2 { class: "dashboard-section-title", "{shell.t(\"dashboard\", \"poolSlots\")}" }
                }
                if has_pools_access {
                    a { class: "dashboard-pool-manage", href: airflow_ui_api::with_base("/pools"),
                        "{shell.t(\"dashboard\", \"managePools\")}"
                    }
                }
            }
            if loading || summary.is_none() {
                div { class: "dashboard-pool-skeleton" }
            } else if let Some(summary) = summary {
                PoolBar {
                    slots: summary.slots,
                    total_slots: summary.total_slots,
                    dashboard: true,
                    language: shell.language(),
                }
                if summary.deferred_not_counted > 0 {
                    Tooltip {
                        side: TooltipSide::Top,
                        content: rsx! { "{shell.t(\"dashboard\", \"deferredSlotsNotCountedTooltip\")}" },
                        div { class: "dashboard-pool-deferred",
                            StateIcon { size: 12, state: Some(TaskState::Deferred) }
                            p { "{deferred_label(&shell, summary.deferred_not_counted)}" }
                        }
                    }
                }
            }
        }
    }
}

fn deferred_label(shell: &crate::shell::context::ShellContext, count: i64) -> String {
    let _ = format_number(count.max(0) as usize);
    shell.t_args(
        "dashboard",
        "deferredSlotsNotCounted",
        &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(
        slots: i64,
        include_deferred: bool,
        open: i64,
        running: i64,
        queued: i64,
        scheduled: i64,
        deferred: i64,
    ) -> PoolResponse {
        PoolResponse {
            name: "pool".into(),
            slots,
            description: None,
            include_deferred,
            occupied_slots: running + queued,
            running_slots: running,
            queued_slots: queued,
            scheduled_slots: scheduled,
            open_slots: open,
            deferred_slots: deferred,
            team_name: None,
        }
    }

    #[test]
    fn aggregate_matches_the_fixture_pools() {
        let summary = aggregate(&[
            pool(128, false, 128, 0, 0, 0, 0),
            pool(8, false, 6, 1, 1, 2, 1),
        ]);
        assert_eq!(summary.total_slots, 136);
        assert_eq!(summary.slots.open, 134);
        assert_eq!(summary.slots.running, 1);
        assert_eq!(summary.slots.queued, 1);
        assert_eq!(summary.slots.scheduled, 2);
        assert_eq!(summary.slots.deferred, 0);
        assert_eq!(summary.deferred_not_counted, 1);
    }

    #[test]
    fn an_unlimited_pool_makes_the_total_unlimited() {
        let summary = aggregate(&[pool(UNLIMITED_SLOTS, false, 3, 1, 0, 0, 0)]);
        assert_eq!(summary.total_slots, UNLIMITED_SLOTS);
        assert_eq!(summary.slots.open, 3);
    }

    #[test]
    fn deferred_counts_when_the_pool_includes_it() {
        let summary = aggregate(&[pool(10, true, 7, 1, 0, 0, 2)]);
        assert_eq!(summary.slots.deferred, 2);
        assert_eq!(summary.deferred_not_counted, 0);
    }
}
