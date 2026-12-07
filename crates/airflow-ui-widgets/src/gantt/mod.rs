//! FND-12: the run Gantt timeline.
//!
//! Port of `layouts/Details/Gantt` from Apache Airflow 3.4.0. The pure data
//! pipeline lives in [`types`]; [`GanttTimeline`] draws the CSS timeline.
//!
//! The widget shares its row geometry and vertical scroll with the Grid
//! (FND-10): the constants come from `grid::constants`, and [`GanttScroll`] is
//! built from the Grid's `ScrollMetrics` so both render the same
//! `grid::virtual_window` rows.

pub mod types;
pub mod view;

pub use view::{GANTT_CSS, GanttTimeline, GanttTimelineProps};

pub use types::{
    GANTT_AXIS_HEIGHT_PX, GANTT_EXECUTION_PARAM_KEYS, GANTT_ROW_OFFSET_PX,
    GANTT_STATE_ICON_SIZE_PX, GANTT_TIME_AXIS_TICK_COUNT, GANTT_TOP_PADDING_PX, GanttAxisTick,
    GanttAxisTickLabelAlign, GanttData, GanttDataItem, GanttGridSummary, GanttLoopIteration,
    GanttRun, GanttScroll, GanttSegmentLink, GanttTask, GanttTry, MIN_SEGMENT_RENDER_PX,
    MIN_TICK_SPACING_PX, ROW_HEIGHT_PX, ROW_OVERSCAN, TASK_BAR_HEIGHT_PX, build_gantt_row_segments,
    build_gantt_time_axis_ticks, build_max_try_by_key, compute_gantt_time_range_ms,
    duration_tick_step, gantt_segment_link, is_state_pending, row_window, tick_count_for_width,
    transform_gantt_data,
};
