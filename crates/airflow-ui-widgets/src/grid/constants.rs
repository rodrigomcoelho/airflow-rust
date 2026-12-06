//! Layout constants shared by the grid and the Gantt (as upstream `constants.ts`).
//!
//! Source: `airflow-core/src/airflow/ui/src/layouts/Details/Grid/constants.ts:20-51`.

/// Height of one task row in pixels (`ROW_HEIGHT`).
pub const ROW_HEIGHT: f64 = 20.0;
/// Height of a task bar / badge inside a row (`TASK_BAR_HEIGHT_PX`).
pub const TASK_BAR_HEIGHT_PX: f64 = 14.0;
/// Top padding of the sticky header (`pt={4}`, 4 × 4 px).
pub const GRID_HEADER_PADDING_PX: f64 = 16.0;
/// Height of the run bars (`height="100px"`).
pub const GRID_HEADER_HEIGHT_PX: f64 = 100.0;
/// Height of the Gantt time axis.
pub const GANTT_AXIS_HEIGHT_PX: f64 = 36.0;
/// Top padding that aligns the Gantt rows with the grid rows.
pub const GANTT_TOP_PADDING_PX: f64 =
    GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX - GANTT_AXIS_HEIGHT_PX;
/// Offset from the scroll top to the first task row, also the virtualizer's padding start.
pub const GANTT_ROW_OFFSET_PX: f64 = GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX;
/// Distance from the scroll top to the first task row in grid-only mode.
pub const GRID_INNER_SCROLL_PADDING_START_PX: f64 = GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX;
/// Height of a run's duration bar (`BAR_HEIGHT`).
pub const BAR_HEIGHT: f64 = GRID_HEADER_HEIGHT_PX;
/// Top of the bundle version glyph inside the header.
pub const BUNDLE_VERSION_INDICATOR_TOP: f64 = 93.0;
/// Left offset of the bundle version glyph.
pub const BUNDLE_VERSION_INDICATOR_LEFT: f64 = -2.0;
/// Size of the git-commit glyph.
pub const BUNDLE_VERSION_ICON_SIZE: f64 = 15.0;
/// Height of the vertical Dag-version line.
pub const DAG_VERSION_INDICATOR_HEIGHT: f64 = 104.0;
/// Z-index shared by the version indicators.
pub const VERSION_INDICATOR_Z_INDEX: i32 = 1;
/// Width of one run column.
pub const RUN_COLUMN_WIDTH_PX: f64 = 18.0;
/// Space reserved for the scrollbar on the right of the run columns.
pub const SCROLLBAR_SPACER_PX: f64 = 16.0;
/// Wider scrollbar spacer when the newer/reset pagination buttons are shown.
pub const SCROLLBAR_SPACER_WITH_PAGER_PX: f64 = 32.0;
/// Minimum width of the task-name column.
pub const TASK_NAME_COLUMN_MIN_WIDTH_PX: f64 = 200.0;
/// Approximate root font size used by `estimateTaskNameColumnWidthPx`.
pub const ROOT_FONT_SIZE_PX: f64 = 16.0;
/// Gradient marking a saved note on a run bar or task cell (`NOTE_GRADIENT`).
///
/// Upstream relies on Chakra's `colorPalette` aliases; the renderer builds the same gradient from
/// the concrete state palette in [`crate::grid::model::note_background`].
pub const NOTE_GRADIENT: &str = "linear-gradient(45deg, var(--chakra-colors-color-palette-solid) calc(100% - 8px), var(--chakra-colors-color-palette-emphasized) calc(100% - 8px))";

/// Task-name indent for a tree depth: `(depth * 0.75 + 0.5)rem`, as `TaskNames.indent`.
pub fn indent_rem(depth: usize) -> f64 {
    depth as f64 * 0.75 + 0.5
}

/// Task-name indent in pixels (`ROOT_FONT_SIZE_PX` per rem).
pub fn indent_px(depth: usize) -> f64 {
    indent_rem(depth) * ROOT_FONT_SIZE_PX
}
