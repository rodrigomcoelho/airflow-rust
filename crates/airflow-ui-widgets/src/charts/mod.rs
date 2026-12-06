//! FND-15: the Airflow 3.4.0 charts, in SVG.
//!
//! Ports of the four Chart.js surfaces plus the pool usage bar:
//!
//! - [`DurationChart`] — `components/DurationChart.tsx` (DAG run / task duration).
//! - [`SlowestTaskInstancesChart`] — `components/SlowestTaskInstancesChart.tsx`.
//! - [`TrendCountChart`] — `components/TrendCountChart.tsx` (dashboard history cards).
//! - [`LoopHistoryChart`] — `pages/Task/Overview/LoopHistoryChart.tsx`.
//! - [`PoolBar`] — `components/PoolBar.tsx` (pools list and dashboard summary).
//!
//! Every color is a kit semantic token; dark mode is the page's `.dark` class.
//!
//! TODO(FND-03 i18n): chart titles, axis titles, legends, tooltips and the pool
//! slot labels are English stand-ins for the upstream `components:*`,
//! `common:*` and `dag:*` keys.

pub mod duration;
pub mod loop_history;
pub mod pool;
pub mod scale;
pub mod slowest;
pub mod trend;

/// Chart stylesheet; the shell includes it once.
pub const CHARTS_CSS: &str = include_str!("../../assets/charts.css");

pub use duration::{
    DURATION_CHART_HEIGHT_PX, DurationChart, DurationChartProps, DurationEntry, DurationKind,
};
pub use loop_history::{
    LOOP_HISTORY_CHART_HEIGHT_PX, LoopHistoryChart, LoopHistoryChartProps, LoopHistoryRun,
    LoopRunStatus,
};
pub use pool::{PoolBar, PoolBarProps, PoolSlots, UNLIMITED_SLOTS};
pub use scale::{
    date_tick_format, duration_axis, duration_tick_step, elapsed_ms, format_chart_time,
    format_duration, median, now_ms, tick_indices, timestamp_ms,
};
pub use slowest::{
    SLOWEST_CHART_HEIGHT_PX, SlowTaskInstance, SlowestTaskInstancesChart,
    SlowestTaskInstancesChartProps,
};
pub use trend::{
    ChartEvent, TREND_CHART_HEIGHT_PX, TREND_CHART_WIDTH_PX, TrendCountChart, TrendCountChartProps,
    aggregate_events_into_intervals,
};
