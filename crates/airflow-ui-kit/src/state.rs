//! Airflow state, run-type and color-palette enums used by the cells.

/// Chakra semantic color palettes Airflow 3.4.0 defines.
///
/// The names match the `--chakra-colors-<name>-*` variables in `tokens.css`.
/// Source: `theme.ts` `generateSemanticTokens` calls and the `semanticTokens`
/// block.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Palette {
    /// Deployment brand palette.
    #[default]
    Brand,
    /// Generic danger (red).
    Danger,
    /// Generic info (blue).
    Info,
    /// Generic warning (amber).
    Warning,
    /// Generic error (red).
    Error,
    /// Task state `active` (blue).
    Active,
    /// Task state `success` / DAG run `success` (green).
    Success,
    /// Task state `failed` / DAG run `failed` (red).
    Failed,
    /// Task state `queued` / DAG run `queued` (stone).
    Queued,
    /// Task state `skipped` (pink).
    Skipped,
    /// Task state `up_for_reschedule` (sky).
    UpForReschedule,
    /// Task state `up_for_retry` (yellow).
    UpForRetry,
    /// Task state `upstream_failed` (amber).
    UpstreamFailed,
    /// Task state `running` / DAG run `running` (cyan).
    Running,
    /// Task state `restarting` (violet).
    Restarting,
    /// Task state `deferred` (purple).
    Deferred,
    /// Task state `awaiting_input` (orange).
    AwaitingInput,
    /// Task state `scheduled` (zinc).
    Scheduled,
    /// The `none` semantic palette (gray), used for a null state.
    None,
    /// The `no_status` count palette (gray).
    NoStatus,
    /// Task state `removed` (slate).
    Removed,
    /// Tailwind `red` semantic palette.
    Red,
    /// Tailwind `orange` semantic palette.
    Orange,
    /// Tailwind `amber` semantic palette.
    Amber,
    /// Tailwind `yellow` semantic palette.
    Yellow,
    /// Tailwind `lime` semantic palette.
    Lime,
    /// Tailwind `green` semantic palette.
    Green,
    /// Tailwind `emerald` semantic palette.
    Emerald,
    /// Tailwind `teal` semantic palette.
    Teal,
    /// Tailwind `cyan` semantic palette.
    Cyan,
    /// Tailwind `sky` semantic palette.
    Sky,
    /// Tailwind `blue` semantic palette.
    Blue,
    /// Tailwind `indigo` semantic palette.
    Indigo,
    /// Tailwind `violet` semantic palette.
    Violet,
    /// Tailwind `purple` semantic palette.
    Purple,
    /// Tailwind `fuchsia` semantic palette.
    Fuchsia,
    /// Tailwind `pink` semantic palette.
    Pink,
    /// Tailwind `rose` semantic palette.
    Rose,
    /// Tailwind `slate` semantic palette.
    Slate,
    /// Tailwind `gray` semantic palette.
    Gray,
    /// Tailwind `zinc` semantic palette.
    Zinc,
    /// Tailwind `neutral` semantic palette.
    Neutral,
    /// Tailwind `stone` semantic palette.
    Stone,
}

impl Palette {
    /// The palette segment used in the generated CSS variables.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Brand => "brand",
            Self::Danger => "danger",
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Active => "active",
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Queued => "queued",
            Self::Skipped => "skipped",
            Self::UpForReschedule => "up_for_reschedule",
            Self::UpForRetry => "up_for_retry",
            Self::UpstreamFailed => "upstream_failed",
            Self::Running => "running",
            Self::Restarting => "restarting",
            Self::Deferred => "deferred",
            Self::AwaitingInput => "awaiting_input",
            Self::Scheduled => "scheduled",
            Self::None => "none",
            Self::NoStatus => "no_status",
            Self::Removed => "removed",
            Self::Red => "red",
            Self::Orange => "orange",
            Self::Amber => "amber",
            Self::Yellow => "yellow",
            Self::Lime => "lime",
            Self::Green => "green",
            Self::Emerald => "emerald",
            Self::Teal => "teal",
            Self::Cyan => "cyan",
            Self::Sky => "sky",
            Self::Blue => "blue",
            Self::Indigo => "indigo",
            Self::Violet => "violet",
            Self::Purple => "purple",
            Self::Fuchsia => "fuchsia",
            Self::Pink => "pink",
            Self::Rose => "rose",
            Self::Slate => "slate",
            Self::Gray => "gray",
            Self::Zinc => "zinc",
            Self::Neutral => "neutral",
            Self::Stone => "stone",
        }
    }

    /// Declarations binding a recipe's `--cp-*` variables to this palette.
    ///
    /// `--cp-border` falls back to `muted` for the Airflow task-state palettes,
    /// which do not define a `border` role (the same fallback Chakra recipes
    /// use). Deployments that do define one get it automatically.
    pub fn css_vars(self) -> String {
        let name = self.as_str();
        format!(
            "--cp-solid:var(--chakra-colors-{name}-solid);\
             --cp-contrast:var(--chakra-colors-{name}-contrast);\
             --cp-fg:var(--chakra-colors-{name}-fg);\
             --cp-muted:var(--chakra-colors-{name}-muted);\
             --cp-subtle:var(--chakra-colors-{name}-subtle);\
             --cp-emphasized:var(--chakra-colors-{name}-emphasized);\
             --cp-focus-ring:var(--chakra-colors-{name}-focus-ring);\
             --cp-border:var(--chakra-colors-{name}-border,var(--chakra-colors-{name}-muted));"
        )
    }
}

/// `TaskInstanceState` from the 3.4.0 API.
///
/// Source: `openapi-gen/requests/types.gen.ts` (`TaskInstanceState`) and
/// `components/StateIcon.tsx`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TaskState {
    /// The task is waiting for a human response.
    AwaitingInput,
    /// The task deferred to a trigger.
    Deferred,
    /// The task failed.
    Failed,
    /// The task is queued for a worker.
    Queued,
    /// The task was removed.
    Removed,
    /// The task is restarting.
    Restarting,
    /// The task is running.
    Running,
    /// The task is scheduled.
    Scheduled,
    /// The task was skipped.
    Skipped,
    /// The task succeeded.
    Success,
    /// The task is waiting to be rescheduled.
    UpForReschedule,
    /// The task is waiting for a retry.
    UpForRetry,
    /// An upstream task failed.
    UpstreamFailed,
}

impl TaskState {
    /// Every state, in the order `StateIcon.tsx` enumerates them.
    pub const ALL: [Self; 13] = [
        Self::AwaitingInput,
        Self::Deferred,
        Self::Failed,
        Self::Queued,
        Self::Removed,
        Self::Restarting,
        Self::Running,
        Self::Scheduled,
        Self::Skipped,
        Self::Success,
        Self::UpForReschedule,
        Self::UpForRetry,
        Self::UpstreamFailed,
    ];

    /// The API string for this state.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AwaitingInput => "awaiting_input",
            Self::Deferred => "deferred",
            Self::Failed => "failed",
            Self::Queued => "queued",
            Self::Removed => "removed",
            Self::Restarting => "restarting",
            Self::Running => "running",
            Self::Scheduled => "scheduled",
            Self::Skipped => "skipped",
            Self::Success => "success",
            Self::UpForReschedule => "up_for_reschedule",
            Self::UpForRetry => "up_for_retry",
            Self::UpstreamFailed => "upstream_failed",
        }
    }

    /// The semantic palette this state resolves to.
    pub const fn palette(self) -> Palette {
        match self {
            Self::AwaitingInput => Palette::AwaitingInput,
            Self::Deferred => Palette::Deferred,
            Self::Failed => Palette::Failed,
            Self::Queued => Palette::Queued,
            Self::Removed => Palette::Removed,
            Self::Restarting => Palette::Restarting,
            Self::Running => Palette::Running,
            Self::Scheduled => Palette::Scheduled,
            Self::Skipped => Palette::Skipped,
            Self::Success => Palette::Success,
            Self::UpForReschedule => Palette::UpForReschedule,
            Self::UpForRetry => Palette::UpForRetry,
            Self::UpstreamFailed => Palette::UpstreamFailed,
        }
    }

    /// Parses a `TaskInstanceState` API string.
    pub fn from_api(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_str() == value)
    }
}

impl std::fmt::Display for TaskState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `DagRunState` from the 3.4.0 API.
///
/// Source: `openapi-gen/requests/types.gen.ts` (`DagRunState`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DagRunState {
    /// Run is queued.
    Queued,
    /// Run is running.
    Running,
    /// Run succeeded.
    Success,
    /// Run failed.
    Failed,
}

impl DagRunState {
    /// Every DAG run state.
    pub const ALL: [Self; 4] = [Self::Queued, Self::Running, Self::Success, Self::Failed];

    /// The API string for this state.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Success => "success",
            Self::Failed => "failed",
        }
    }

    /// Parses a `DagRunState` API string.
    pub fn from_api(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_str() == value)
    }
}

impl From<DagRunState> for TaskState {
    fn from(state: DagRunState) -> Self {
        match state {
            DagRunState::Queued => Self::Queued,
            DagRunState::Running => Self::Running,
            DagRunState::Success => Self::Success,
            DagRunState::Failed => Self::Failed,
        }
    }
}

/// `DagRunType` from the 3.4.0 API.
///
/// Source: `openapi-gen/requests/types.gen.ts` (`DagRunType`) and
/// `components/RunTypeIcon.tsx`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RunType {
    /// Backfill run.
    Backfill,
    /// Timetable-scheduled run.
    Scheduled,
    /// Manual run from the UI/CLI.
    Manual,
    /// Run triggered by an operator.
    OperatorTriggered,
    /// Run triggered by an asset.
    AssetTriggered,
    /// Run created by asset materialization.
    AssetMaterialization,
}

impl RunType {
    /// Every DAG run type.
    pub const ALL: [Self; 6] = [
        Self::Backfill,
        Self::Scheduled,
        Self::Manual,
        Self::OperatorTriggered,
        Self::AssetTriggered,
        Self::AssetMaterialization,
    ];

    /// The API string for this run type.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Backfill => "backfill",
            Self::Scheduled => "scheduled",
            Self::Manual => "manual",
            Self::OperatorTriggered => "operator_triggered",
            Self::AssetTriggered => "asset_triggered",
            Self::AssetMaterialization => "asset_materialization",
        }
    }

    /// Parses a `DagRunType` API string.
    pub fn from_api(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|run_type| run_type.as_str() == value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_states_round_trip_and_map_to_tokens() {
        let expected = [
            ("awaiting_input", Palette::AwaitingInput),
            ("deferred", Palette::Deferred),
            ("failed", Palette::Failed),
            ("queued", Palette::Queued),
            ("removed", Palette::Removed),
            ("restarting", Palette::Restarting),
            ("running", Palette::Running),
            ("scheduled", Palette::Scheduled),
            ("skipped", Palette::Skipped),
            ("success", Palette::Success),
            ("up_for_reschedule", Palette::UpForReschedule),
            ("up_for_retry", Palette::UpForRetry),
            ("upstream_failed", Palette::UpstreamFailed),
        ];
        assert_eq!(TaskState::ALL.len(), expected.len());
        for (state, (name, palette)) in TaskState::ALL.into_iter().zip(expected) {
            assert_eq!(state.as_str(), name);
            assert_eq!(state.palette(), palette);
            assert_eq!(TaskState::from_api(name), Some(state));
        }
        assert_eq!(TaskState::from_api("no_status"), None);
    }

    #[test]
    fn run_states_round_trip() {
        for state in DagRunState::ALL {
            assert_eq!(DagRunState::from_api(state.as_str()), Some(state));
            let mapped: TaskState = state.into();
            assert_eq!(mapped.as_str(), state.as_str());
        }
    }

    #[test]
    fn run_types_round_trip() {
        for run_type in RunType::ALL {
            assert_eq!(RunType::from_api(run_type.as_str()), Some(run_type));
        }
        assert_eq!(RunType::from_api("unknown"), None);
    }

    #[test]
    fn css_vars_point_at_the_semantic_token_for_the_palette() {
        let vars = Palette::UpstreamFailed.css_vars();
        assert!(vars.contains("--cp-solid:var(--chakra-colors-upstream_failed-solid)"));
        assert!(vars.contains(
            "--cp-border:var(--chakra-colors-upstream_failed-border,var(--chakra-colors-upstream_failed-muted))"
        ));
    }
}
