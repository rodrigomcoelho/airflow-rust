//! `RunTypeIcon`: the glyph that explains how a DAG run was created.

use dioxus::prelude::*;

use crate::icons_gen::{
    hidatabase, hilightningbolt, mdoutlineschedule, mdplayarrow, riarrowgobackfill,
};
use crate::state::RunType;

/// The icon for a DAG run type, with the same mapping as `RunTypeIcon.tsx`
/// (database for asset runs, rewind for backfills, play for manual, bolt for
/// operator-triggered, calendar for scheduled).
///
/// Unknown or absent run types render nothing, matching the upstream default
/// branch.
///
/// Source: `airflow-core/src/airflow/ui/src/components/RunTypeIcon.tsx`.
#[component]
pub fn RunTypeIcon(
    #[props(default)] run_type: Option<RunType>,
    #[props(default)] size: Option<u32>,
) -> Element {
    let icon = match run_type {
        Some(RunType::AssetMaterialization | RunType::AssetTriggered) => hidatabase(size),
        Some(RunType::Backfill) => riarrowgobackfill(size),
        Some(RunType::Manual) => mdplayarrow(size),
        Some(RunType::OperatorTriggered) => hilightningbolt(size),
        Some(RunType::Scheduled) => mdoutlineschedule(size),
        None => return rsx! {},
    };
    rsx! {
        span { class: "airflow-run-type-icon", {icon} }
    }
}
