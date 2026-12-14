//! Gantt input types, the run transform and the shared Grid scroll geometry.
//!
//! Upstream computes everything in `layouts/Details/Gantt/utils.ts` and draws
//! it in `GanttTimeline.tsx`. This module is the pure half: one row per flat
//! Grid node, one segment per try phase (scheduled, queued, execution), the
//! padded run time range and the elapsed-time axis ticks.
//!
//! TODO(FND-01 api): `GanttTry`, `GanttGridSummary` and `GanttRun` are local
//! shapes of the `GanttTaskInstance` / `LightGridTaskInstanceSummary` /
//! `GridRunsResponse` DTOs; replace them with the generated types when the API
//! contract lands.

use airflow_ui_kit::datetime::{parse_datetime, render_duration};
use airflow_ui_kit::state::TaskState;
use chrono::{SecondsFormat, Utc};

/// Grid row height in CSS pixels, shared with [`crate::grid`] (`ROW_HEIGHT`).
pub const ROW_HEIGHT_PX: f64 = crate::grid::constants::ROW_HEIGHT;

/// Task bar height inside a row, shared with [`crate::grid`] (`TASK_BAR_HEIGHT_PX`).
pub const TASK_BAR_HEIGHT_PX: f64 = crate::grid::constants::TASK_BAR_HEIGHT_PX;

/// Height of the sticky time axis, shared with [`crate::grid`].
pub const GANTT_AXIS_HEIGHT_PX: f64 = crate::grid::constants::GANTT_AXIS_HEIGHT_PX;

/// Padding above the axis so the Gantt rows line up with the Grid header.
pub const GANTT_TOP_PADDING_PX: f64 = crate::grid::constants::GANTT_TOP_PADDING_PX;

/// Distance from the scroll origin to the first task row, shared with [`crate::grid`].
pub const GANTT_ROW_OFFSET_PX: f64 = crate::grid::constants::GANTT_ROW_OFFSET_PX;

/// Rows kept mounted above and below the viewport, shared with [`crate::grid`].
pub const ROW_OVERSCAN: usize = crate::grid::virtual_window::OVERSCAN;

/// Default number of axis labels when the body width is unknown (`GANTT_TIME_AXIS_TICK_COUNT`).
pub const GANTT_TIME_AXIS_TICK_COUNT: usize = 8;

/// Minimum horizontal gap between axis labels before one is dropped.
pub const MIN_TICK_SPACING_PX: f64 = 110.0;

/// State icon size inside a bar, and therefore the minimum visible bar width.
pub const GANTT_STATE_ICON_SIZE_PX: f64 = 10.0;

/// Scheduled/queued segments narrower than this are not drawn
/// (`MIN_SEGMENT_RENDER_PX`); they are invisible and hide the rounded edge of
/// the adjacent execution bar.
pub const MIN_SEGMENT_RENDER_PX: f64 = 5.0;

/// A flat Grid node, as `flattenNodes` returns it (`Grid/utils.ts` `GridTask`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GanttTask {
    /// Node id: the task id, or the dotted group id.
    pub id: String,
    /// Row label from the Grid; the Gantt itself draws no label column.
    pub label: String,
    /// Tree depth from the Grid.
    pub depth: u32,
    /// Whether the node is a task group.
    pub is_group: bool,
    /// Whether the node is a mapped task.
    pub is_mapped: bool,
}

/// A task instance try as `GET /ui/gantt/{dag_id}/{run_id}` returns it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GanttTry {
    /// Task instance id, used to join adjacent segments of one try.
    pub id: String,
    /// Task id, which joins the try to its Grid row.
    pub task_id: String,
    /// Display name used by the tooltip and the bar.
    pub task_display_name: String,
    /// One-based try number.
    pub try_number: i64,
    /// Try state; `None` is a pending try with no state yet.
    pub state: Option<TaskState>,
    /// Scheduled timestamp, if the scheduler recorded one.
    pub scheduled_dttm: Option<String>,
    /// Queued timestamp, if a worker slot was requested.
    pub queued_dttm: Option<String>,
    /// Actual execution start.
    pub start_date: Option<String>,
    /// Actual execution end; absent while running.
    pub end_date: Option<String>,
    /// Whether the task instance is mapped.
    pub is_mapped: bool,
    /// Map slot, or -1/None for an unmapped task.
    pub map_index: Option<i64>,
    /// Loop region id, when the try belongs to a loop expansion.
    pub region_id: Option<String>,
    /// Loop region index, when the try belongs to a loop expansion.
    pub region_index: Option<i64>,
    /// Loop pass, when the task is inside a loop group.
    pub loop_iteration: Option<GanttLoopIteration>,
}

/// The loop pass a try ran in (`GanttTaskInstance["loop_iteration"]`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GanttLoopIteration {
    /// Loop group id.
    pub loop_id: String,
    /// One-based pass number.
    pub iteration: i64,
}

/// One row of the Grid TI summaries stream (`LightGridTaskInstanceSummary`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GanttGridSummary {
    /// Task or group id.
    pub task_id: String,
    /// Aggregate state.
    pub state: Option<TaskState>,
    /// Earliest child start.
    pub min_start_date: Option<String>,
    /// Latest child end.
    pub max_end_date: Option<String>,
}

/// The selected DAG run (`GridRunsResponse`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GanttRun {
    /// Run id.
    pub run_id: String,
    /// Run state; a pending run extends its range to "now".
    pub state: Option<TaskState>,
    /// Run start; also the fallback axis origin when there are no bars.
    pub start_date: Option<String>,
    /// Run end.
    pub end_date: Option<String>,
}

/// One drawable bar: a try phase or a group/mapped aggregate.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GanttDataItem {
    /// Owning Grid row id.
    pub task_id: String,
    /// Display name.
    pub task_display_name: String,
    /// Task instance id; groups have none.
    pub task_instance_id: Option<String>,
    /// Try number; groups have none.
    pub try_number: Option<i64>,
    /// Bar state.
    pub state: Option<TaskState>,
    /// Whether this is a group aggregate.
    pub is_group: bool,
    /// Whether this is a mapped aggregate.
    pub is_mapped: bool,
    /// Loop pass the bar belongs to.
    pub loop_iteration: Option<GanttLoopIteration>,
    /// Map slot.
    pub map_index: Option<i64>,
    /// Region id.
    pub region_id: Option<String>,
    /// Region index.
    pub region_index: Option<i64>,
    /// Raw scheduled timestamp for the tooltip.
    pub scheduled_when: Option<String>,
    /// Raw queued timestamp for the tooltip.
    pub queued_when: Option<String>,
    /// Raw execution start for the tooltip.
    pub start_when: Option<String>,
    /// Effective execution end for the tooltip ("now" while running).
    pub end_when: Option<String>,
    /// Bar bounds in Unix milliseconds.
    pub x: (i64, i64),
}

impl GanttDataItem {
    /// Left edge in Unix milliseconds.
    pub const fn start_ms(&self) -> i64 {
        self.x.0
    }

    /// Right edge in Unix milliseconds.
    pub const fn end_ms(&self) -> i64 {
        self.x.1
    }
}

/// Everything the timeline needs to render one run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GanttData {
    /// Flat Grid rows, in render order.
    pub rows: Vec<GanttTask>,
    /// Bars per row, parallel to `rows`.
    pub row_segments: Vec<Vec<GanttDataItem>>,
    /// Axis origin after the 2% left padding.
    pub min_ms: i64,
    /// Axis end after the 5% right padding.
    pub max_ms: i64,
}

impl GanttData {
    /// Builds the rows, segments and padded time range for one run.
    ///
    /// `now_ms` is explicit so SSR and tests are deterministic; the page passes
    /// `SystemTime::now()`. Mirrors `transformGanttData`,
    /// `buildGanttRowSegments` and `computeGanttTimeRangeMs` in
    /// `layouts/Details/Gantt/utils.ts`.
    pub fn build(
        rows: &[GanttTask],
        tries: &[GanttTry],
        summaries: &[GanttGridSummary],
        run: Option<&GanttRun>,
        now_ms: i64,
    ) -> Self {
        let items = transform_gantt_data(tries, rows, summaries, now_ms);
        let row_segments = build_gantt_row_segments(rows, &items);
        let (min_ms, max_ms) = compute_gantt_time_range_ms(&items, run, now_ms);
        Self {
            rows: rows.to_vec(),
            row_segments,
            min_ms,
            max_ms,
        }
    }

    /// Whether the run has at least one row (the upstream `Gantt` renders
    /// nothing without a selected run).
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// A time-axis label and its horizontal placement.
#[derive(Clone, Debug, PartialEq)]
pub struct GanttAxisTick {
    /// Localized elapsed duration.
    pub label: String,
    /// Which edge of the tick the label anchors to.
    pub label_align: GanttAxisTickLabelAlign,
    /// Position as a percentage of the chart width.
    pub left_pct: f64,
}

/// Axis label alignment (`left` at the origin, `right` at the end).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GanttAxisTickLabelAlign {
    /// First tick.
    Left,
    /// Interior tick.
    Center,
    /// Last tick.
    Right,
}

/// Whether a try state still advances with wall-clock time (`isStatePending`).
///
/// A `None` state counts as pending, matching upstream `!Boolean(state)`.
pub fn is_state_pending(state: Option<TaskState>) -> bool {
    matches!(
        state,
        None | Some(
            TaskState::AwaitingInput
                | TaskState::Deferred
                | TaskState::Queued
                | TaskState::Restarting
                | TaskState::Running
                | TaskState::Scheduled
                | TaskState::UpForReschedule
                | TaskState::UpForRetry
        )
    )
}

fn parse_ms(value: Option<&str>) -> Option<i64> {
    value
        .and_then(parse_datetime)
        .map(|datetime| datetime.timestamp_millis())
}

/// Seconds between two API timestamps, for the tooltip's elapsed duration.
pub fn elapsed_seconds(start: Option<&str>, end: Option<&str>) -> Option<f64> {
    let milliseconds = parse_ms(end)? - parse_ms(start)?;
    Some(milliseconds.max(0) as f64 / 1000.0)
}

fn timestamp_iso(milliseconds: i64) -> Option<String> {
    chrono::DateTime::<Utc>::from_timestamp_millis(milliseconds)
        .map(|datetime| datetime.to_rfc3339_opts(SecondsFormat::Millis, true))
}

/// Transforms tries and Grid summaries into drawable bars, in row order.
///
/// Port of `transformGanttData`: groups and mapped tasks show one aggregate
/// bar from the Grid summary; ordinary tasks show one bar per try phase, with
/// tries sorted by `try_number`. A try with no schedule, queue or start time
/// contributes nothing.
pub fn transform_gantt_data(
    tries: &[GanttTry],
    rows: &[GanttTask],
    summaries: &[GanttGridSummary],
    now_ms: i64,
) -> Vec<GanttDataItem> {
    let summary_by_task = summaries
        .iter()
        .map(|summary| (summary.task_id.as_str(), summary))
        .collect::<std::collections::HashMap<_, _>>();
    let mut tries_by_task = std::collections::HashMap::<&str, Vec<&GanttTry>>::new();
    for try_row in tries {
        tries_by_task
            .entry(try_row.task_id.as_str())
            .or_default()
            .push(try_row);
    }

    let mut items = Vec::new();
    for row in rows {
        if (row.is_group || row.is_mapped)
            && let Some(summary) = summary_by_task.get(row.id.as_str())
        {
            let (Some(start), Some(end)) = (
                parse_ms(summary.min_start_date.as_deref()),
                parse_ms(summary.max_end_date.as_deref()),
            ) else {
                continue;
            };
            items.push(GanttDataItem {
                task_id: summary.task_id.clone(),
                task_display_name: summary.task_id.clone(),
                state: summary.state,
                is_group: row.is_group,
                is_mapped: row.is_mapped,
                start_when: summary.min_start_date.clone(),
                end_when: summary.max_end_date.clone(),
                x: (start, end),
                ..GanttDataItem::default()
            });
            continue;
        }
        if row.is_group {
            continue;
        }

        if let Some(row_tries) = tries_by_task.get_mut(row.id.as_str()) {
            row_tries.sort_by_key(|try_row| try_row.try_number);
            for try_row in row_tries.iter() {
                items.extend(transform_try(try_row, now_ms));
            }
        }
    }
    items
}

fn transform_try(try_row: &GanttTry, now_ms: i64) -> Vec<GanttDataItem> {
    let pending = is_state_pending(try_row.state);
    let start_ms = parse_ms(try_row.start_date.as_deref());
    let scheduled_ms = parse_ms(try_row.scheduled_dttm.as_deref());
    let queued_ms = parse_ms(try_row.queued_dttm.as_deref());
    // A pending try advances with the clock even when it carries an end_date.
    let end_ms = if pending {
        now_ms
    } else {
        parse_ms(try_row.end_date.as_deref())
            .or(start_ms)
            .unwrap_or(now_ms)
    };
    let end_when = try_row.end_date.clone().or_else(|| {
        (pending && try_row.start_date.is_some())
            .then(|| timestamp_iso(now_ms))
            .flatten()
    });

    let mut items = Vec::new();
    if let Some(scheduled) = scheduled_ms {
        let scheduled_end = queued_ms.or(start_ms).unwrap_or_else(|| {
            if pending || try_row.state == Some(TaskState::Scheduled) {
                now_ms
            } else {
                end_ms
            }
        });
        if scheduled_end > scheduled {
            items.push(segment(
                try_row,
                "scheduled",
                scheduled,
                scheduled_end,
                &end_when,
            ));
        }
    }
    if let Some(queued) = queued_ms {
        let queue_end = start_ms.unwrap_or(if pending { now_ms } else { end_ms });
        if queue_end > queued {
            items.push(segment(try_row, "queued", queued, queue_end, &end_when));
        }
    }
    if let Some(start) = start_ms {
        items.push(segment(
            try_row,
            "execution",
            start,
            start.max(end_ms),
            &end_when,
        ));
    }

    items
}

fn segment(
    try_row: &GanttTry,
    phase: &'static str,
    start: i64,
    end: i64,
    end_when: &Option<String>,
) -> GanttDataItem {
    let state = match phase {
        "scheduled" => Some(TaskState::Scheduled),
        "queued" => Some(TaskState::Queued),
        _ => try_row.state,
    };
    GanttDataItem {
        task_id: try_row.task_id.clone(),
        task_display_name: try_row.task_display_name.clone(),
        task_instance_id: Some(try_row.id.clone()),
        try_number: Some(try_row.try_number),
        state,
        is_group: false,
        is_mapped: try_row.is_mapped,
        loop_iteration: try_row.loop_iteration.clone(),
        map_index: try_row.map_index,
        region_id: try_row.region_id.clone(),
        region_index: try_row.region_index,
        scheduled_when: try_row.scheduled_dttm.clone(),
        queued_when: try_row.queued_dttm.clone(),
        start_when: try_row.start_date.clone(),
        end_when: end_when.clone(),
        x: (start, end),
    }
}

/// Groups bars into one vector per flat node, in row order (`buildGanttRowSegments`).
pub fn build_gantt_row_segments(
    rows: &[GanttTask],
    items: &[GanttDataItem],
) -> Vec<Vec<GanttDataItem>> {
    let mut by_task = std::collections::HashMap::<&str, Vec<GanttDataItem>>::new();
    for item in items {
        by_task
            .entry(item.task_id.as_str())
            .or_default()
            .push(item.clone());
    }
    rows.iter()
        .map(|row| by_task.get(row.id.as_str()).cloned().unwrap_or_default())
        .collect()
}

/// Padded run range: 2% before the earliest bar and 5% after the latest.
///
/// A pending run ends at `now`; an empty run uses the run start as the origin.
/// Port of `computeGanttTimeRangeMs` (`layouts/Details/Gantt/utils.ts`).
pub fn compute_gantt_time_range_ms(
    items: &[GanttDataItem],
    run: Option<&GanttRun>,
    now_ms: i64,
) -> (i64, i64) {
    let active_pending = run.is_some_and(|run| is_state_pending(run.state));
    let effective_end = if active_pending {
        now_ms
    } else {
        run.and_then(|run| parse_ms(run.end_date.as_deref()))
            .unwrap_or(now_ms)
    };

    if items.is_empty() {
        let min = run
            .and_then(|run| parse_ms(run.start_date.as_deref()))
            .unwrap_or(now_ms);
        return (min, effective_end);
    }

    let min = items.iter().map(GanttDataItem::start_ms).min().unwrap_or(0);
    let max = items.iter().map(GanttDataItem::end_ms).max().unwrap_or(0);
    let total = (max - min) as f64;
    (min - (total * 0.02) as i64, max + (total * 0.05) as i64)
}

/// Port of `getDurationTickStep` (`utils/datetimeUtils.ts`): the first unit
/// people count in that keeps the axis at or below `max_ticks`.
pub fn duration_tick_step(max_seconds: f64, max_ticks: usize) -> f64 {
    const STEPS: [f64; 20] = [
        1.0, 2.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0, 900.0, 1800.0, 3600.0, 7200.0,
        10_800.0, 21_600.0, 43_200.0, 86_400.0, 172_800.0, 604_800.0,
    ];
    let max_ticks = max_ticks.max(1) as f64;
    if !max_seconds.is_finite() || max_seconds <= 0.0 {
        return 1.0;
    }
    STEPS
        .into_iter()
        .find(|step| max_seconds / step <= max_ticks)
        .unwrap_or_else(|| (max_seconds / max_ticks).ceil())
}

/// Elapsed-time axis ticks with snapped, human-countable steps
/// (`buildGanttTimeAxisTicks`).
///
/// The first tick aligns left, the last right, and the loop stops as soon as a
/// snapped step reaches the span so labels never stack at the right edge.
pub fn build_gantt_time_axis_ticks(
    min_ms: i64,
    max_ms: i64,
    tick_count: usize,
    language: &str,
) -> Vec<GanttAxisTick> {
    let span_ms = (max_ms - min_ms).max(1) as f64;
    let tick_count = tick_count.max(1);
    let last_index = tick_count - 1;
    let step_ms =
        duration_tick_step(span_ms / 1000.0, tick_count.saturating_sub(1).max(1)) * 1000.0;

    let mut ticks = Vec::new();
    for tick_index in 0..tick_count {
        let is_last =
            tick_index == last_index || (tick_index > 0 && tick_index as f64 * step_ms >= span_ms);
        let elapsed_ms = if tick_count > 1 && is_last {
            span_ms
        } else {
            tick_index as f64 * step_ms
        };
        let label_align = if tick_count == 1 || tick_index == 0 {
            GanttAxisTickLabelAlign::Left
        } else if is_last {
            GanttAxisTickLabelAlign::Right
        } else {
            GanttAxisTickLabelAlign::Center
        };
        ticks.push(GanttAxisTick {
            label: render_duration(Some(elapsed_ms / 1000.0), language)
                .unwrap_or_else(|| render_duration(Some(0.0), language).unwrap_or_default()),
            label_align,
            left_pct: elapsed_ms / span_ms * 100.0,
        });
        if is_last {
            break;
        }
    }
    ticks
}

/// Tick count for a measured body width, with the upstream 110 px spacing.
pub fn tick_count_for_width(body_width_px: Option<f64>) -> usize {
    match body_width_px {
        Some(width) if width > 0.0 => ((width / MIN_TICK_SPACING_PX).floor() as usize).max(2),
        _ => GANTT_TIME_AXIS_TICK_COUNT,
    }
}

/// The visible row window for a shared or standalone scroll container.
///
/// Delegates to the Grid's virtualizer window ([`crate::grid::virtual_window`]),
/// so both widgets render the same rows from the same `scrollTop`/`clientHeight`
/// pair. With no viewport height (SSR) every row renders.
pub fn row_window(
    row_count: usize,
    scroll_top_px: f64,
    viewport_height_px: Option<f64>,
) -> std::ops::Range<usize> {
    match viewport_height_px {
        Some(viewport_height) => crate::grid::virtual_window::visible_window(
            row_count,
            scroll_top_px,
            viewport_height,
            true,
        )
        .range(),
        None => 0..row_count,
    }
}

/// Max try number per task/region, keyed like `getGanttTryKey`.
///
/// Used to pin `try_number` only when a bar is not the latest attempt.
pub fn build_max_try_by_key(items: &[GanttDataItem]) -> std::collections::HashMap<String, i64> {
    let mut max = std::collections::HashMap::new();
    for item in items {
        let key = try_key(item);
        let try_number = item.try_number.unwrap_or(1);
        let entry = max.entry(key).or_insert(0);
        *entry = (*entry).max(try_number);
    }
    max
}

fn try_key(item: &GanttDataItem) -> String {
    format!(
        "{}:{}:{}:{}",
        item.task_id,
        item.region_id.as_deref().unwrap_or(""),
        item.region_index.unwrap_or(-1),
        item.map_index.unwrap_or(-1)
    )
}

/// Query parameters that pin one execution; callers strip these before merging
/// a segment link (`stripExecutionParams`).
pub const GANTT_EXECUTION_PARAM_KEYS: [&str; 3] = ["try_number", "region_id", "region_index"];

/// Where a Gantt bar points.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GanttSegmentLink {
    /// Task instance path without a query string.
    pub path: String,
    /// Query parameters to merge in order.
    pub params: Vec<(String, String)>,
}

impl GanttSegmentLink {
    /// Merges the link into the page's current query string.
    ///
    /// Mirrors `getGanttSegmentTo`: execution coordinates come from the bar,
    /// the loop pass comes from the bar (or is dropped), and unrelated keys
    /// survive.
    pub fn href(&self, current_search: &str) -> String {
        let mut pairs = form_urlencoded::parse(current_search.trim_start_matches('?').as_bytes())
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .filter(|(key, _)| {
                !GANTT_EXECUTION_PARAM_KEYS.contains(&key.as_str())
                    && key != "loop_id"
                    && key != "iteration"
            })
            .collect::<Vec<_>>();
        pairs.extend(self.params.iter().cloned());
        let query = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish();
        if query.is_empty() {
            self.path.clone()
        } else {
            format!("{}?{query}", self.path)
        }
    }
}

/// The task instance path a bar addresses (`getGanttSegmentTo` +
/// `buildTaskInstanceUrl`).
///
/// The caller owns the query string: [`GanttSegmentLink::href`] drops
/// [`GANTT_EXECUTION_PARAM_KEYS`] and a stale loop pass before appending
/// [`GanttSegmentLink::params`].
pub fn gantt_segment_link(
    dag_id: &str,
    run_id: &str,
    item: &GanttDataItem,
    max_try_by_key: &std::collections::HashMap<String, i64>,
) -> Option<GanttSegmentLink> {
    if run_id.is_empty() {
        return None;
    }
    let group = if item.is_group { "group/" } else { "" };
    let mut path = format!("/dags/{dag_id}/runs/{run_id}/tasks/{group}{}", item.task_id);
    if item.is_mapped && !item.is_group {
        path.push_str("/mapped");
    }

    let mut params = Vec::new();
    if let (Some(region_id), Some(region_index)) = (&item.region_id, item.region_index) {
        params.push(("region_id".to_string(), region_id.clone()));
        params.push(("region_index".to_string(), region_index.to_string()));
    }
    if let Some(iteration) = &item.loop_iteration {
        params.push(("loop_id".to_string(), iteration.loop_id.clone()));
        params.push(("iteration".to_string(), iteration.iteration.to_string()));
    }
    if let Some(try_number) = item.try_number
        && try_number < max_try_by_key.get(&try_key(item)).copied().unwrap_or(1)
    {
        params.push(("try_number".to_string(), try_number.to_string()));
    }
    Some(GanttSegmentLink { path, params })
}

/// Scroll position the timeline receives from the Grid's scroll container.
///
/// The Grid owns the shared vertical scroll in the combined detail view; build
/// this from its [`ScrollMetrics`](crate::grid::virtual_window::ScrollMetrics)
/// with [`GanttScroll::from_grid`]. `None` viewport height renders every row
/// for standalone SSR and the examples.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct GanttScroll {
    /// Current scroll offset of the container.
    pub top_px: f64,
    /// Visible height of the container, or `None` for full SSR rendering.
    pub viewport_height_px: Option<f64>,
}

impl GanttScroll {
    /// Builds the contract from an explicit offset and viewport height.
    pub const fn new(top_px: f64, viewport_height_px: Option<f64>) -> Self {
        Self {
            top_px,
            viewport_height_px,
        }
    }

    /// The standalone contract: full SSR rendering.
    pub const fn standalone() -> Self {
        Self::new(0.0, None)
    }

    /// The shared contract, for a Grid container that reports its scroll.
    pub const fn shared(top_px: f64, viewport_height_px: f64) -> Self {
        Self::new(top_px, Some(viewport_height_px))
    }

    /// The Grid's `onscroll` metrics, in the shape the Gantt virtualizer reads.
    pub const fn from_grid(metrics: crate::grid::virtual_window::ScrollMetrics) -> Self {
        Self::new(metrics.scroll_top, Some(metrics.client_height))
    }

    /// The rows this scroll position keeps mounted.
    pub fn row_window(&self, row_count: usize) -> std::ops::Range<usize> {
        row_window(row_count, self.top_px, self.viewport_height_px)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN_MS: i64 = 1_710_410_400_000; // 2024-03-14T10:00:00Z
    const MAX_MS: i64 = MIN_MS + 600_000;

    fn node(id: &str) -> GanttTask {
        GanttTask {
            id: id.to_string(),
            label: id.to_string(),
            ..GanttTask::default()
        }
    }

    fn try_row(task_id: &str, try_number: i64) -> GanttTry {
        GanttTry {
            id: format!("{task_id}-{try_number}"),
            task_id: task_id.to_string(),
            task_display_name: task_id.to_string(),
            try_number,
            state: Some(TaskState::Success),
            start_date: Some("2024-03-14T10:00:00Z".to_string()),
            end_date: Some("2024-03-14T10:05:00Z".to_string()),
            ..GanttTry::default()
        }
    }

    #[test]
    fn axis_ticks_snap_to_counted_units() {
        let ticks = build_gantt_time_axis_ticks(0, 60_000, 8, "en");
        assert_eq!(ticks.len(), 7);
        assert_eq!(ticks[0].label, "0s");
        assert_eq!(ticks[0].left_pct, 0.0);
        assert_eq!(ticks[0].label_align, GanttAxisTickLabelAlign::Left);
        assert_eq!(ticks.last().unwrap().label, "1m");
        assert_eq!(ticks.last().unwrap().left_pct, 100.0);
        assert_eq!(
            ticks.last().unwrap().label_align,
            GanttAxisTickLabelAlign::Right
        );
    }

    #[test]
    fn axis_ticks_do_not_stack_on_a_short_span() {
        let labels = build_gantt_time_axis_ticks(0, 7_000, 8, "en")
            .into_iter()
            .map(|tick| tick.label)
            .collect::<Vec<_>>();
        assert_eq!(labels, ["0s", "1s", "2s", "3s", "4s", "5s", "6s", "7s"]);
    }

    #[test]
    fn axis_supports_a_single_tick() {
        let ticks = build_gantt_time_axis_ticks(1_000, 1_000, 1, "en");
        assert_eq!(ticks.len(), 1);
        assert_eq!(ticks[0].label, "0s");
        assert_eq!(ticks[0].left_pct, 0.0);
    }

    #[test]
    fn tick_count_comes_from_the_body_width() {
        assert_eq!(tick_count_for_width(None), GANTT_TIME_AXIS_TICK_COUNT);
        assert_eq!(tick_count_for_width(Some(1_000.0)), 9);
        assert_eq!(tick_count_for_width(Some(10.0)), 2);
    }

    #[test]
    fn transform_makes_scheduled_queued_and_execution_segments() {
        let mut try_row = try_row("task_1", 1);
        try_row.scheduled_dttm = Some("2024-03-14T09:58:00Z".to_string());
        try_row.queued_dttm = Some("2024-03-14T09:59:00Z".to_string());
        let items = transform_gantt_data(&[try_row], &[node("task_1")], &[], MIN_MS);

        assert_eq!(items.len(), 3);
        assert_eq!(items[0].state, Some(TaskState::Scheduled));
        assert_eq!(items[1].state, Some(TaskState::Queued));
        assert_eq!(items[2].state, Some(TaskState::Success));
        for item in &items {
            assert_eq!(item.start_when.as_deref(), Some("2024-03-14T10:00:00Z"));
            assert_eq!(item.end_when.as_deref(), Some("2024-03-14T10:05:00Z"));
        }
    }

    #[test]
    fn transform_sorts_tries_and_skips_empty_ones() {
        let tries = vec![try_row("task_1", 2), try_row("task_1", 1)];
        let items = transform_gantt_data(&tries, &[node("task_1")], &[], MIN_MS);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].try_number, Some(1));
        assert_eq!(items[1].try_number, Some(2));

        let empty = GanttTry {
            id: "empty".to_string(),
            task_id: "task_2".to_string(),
            task_display_name: "task_2".to_string(),
            try_number: 1,
            ..GanttTry::default()
        };
        assert!(transform_gantt_data(&[empty], &[node("task_2")], &[], MIN_MS).is_empty());
    }

    #[test]
    fn running_try_ends_at_now() {
        let mut try_row = try_row("task_1", 1);
        try_row.state = Some(TaskState::Running);
        try_row.end_date = None;
        let items = transform_gantt_data(&[try_row], &[node("task_1")], &[], MIN_MS + 300_000);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].end_ms(), MIN_MS + 300_000);
        assert_eq!(
            items[0].end_when.as_deref(),
            Some("2024-03-14T10:05:00.000Z")
        );
    }

    #[test]
    fn running_try_reports_now_on_every_segment() {
        let mut try_row = try_row("task_1", 1);
        try_row.state = Some(TaskState::Running);
        try_row.end_date = None;
        try_row.queued_dttm = Some("2024-03-14T09:59:00Z".to_string());
        let items = transform_gantt_data(&[try_row], &[node("task_1")], &[], MIN_MS + 300_000);
        assert_eq!(items.len(), 2);
        for item in &items {
            assert_eq!(item.end_when.as_deref(), Some("2024-03-14T10:05:00.000Z"));
        }
    }

    #[test]
    fn tooltip_elapsed_seconds_reads_the_whole_try() {
        assert_eq!(
            elapsed_seconds(Some("2024-03-14T10:00:00Z"), Some("2024-03-14T10:05:00Z")),
            Some(300.0)
        );
        assert_eq!(elapsed_seconds(Some("2024-03-14T10:00:00Z"), None), None);
    }

    #[test]
    fn group_summary_becomes_one_aggregate_bar() {
        let group = GanttTask {
            is_group: true,
            ..node("group_1")
        };
        let summaries = [GanttGridSummary {
            task_id: "group_1".to_string(),
            state: Some(TaskState::Failed),
            min_start_date: Some("2024-03-14T10:00:00Z".to_string()),
            max_end_date: Some("2024-03-14T10:05:00Z".to_string()),
        }];
        let items = transform_gantt_data(&[], &[group], &summaries, MIN_MS);
        assert_eq!(items.len(), 1);
        assert!(items[0].is_group);
        assert_eq!(items[0].state, Some(TaskState::Failed));

        let missing = [GanttGridSummary {
            task_id: "group_1".to_string(),
            ..GanttGridSummary::default()
        }];
        assert!(transform_gantt_data(&[], &[node("group_1")], &missing, MIN_MS).is_empty());
    }

    #[test]
    fn time_range_pads_two_and_five_percent() {
        let items = vec![GanttDataItem {
            task_id: "task_1".to_string(),
            x: (MIN_MS, MAX_MS),
            ..GanttDataItem::default()
        }];
        let (min, max) = compute_gantt_time_range_ms(&items, None, MAX_MS);
        assert_eq!(min, MIN_MS - 12_000);
        assert_eq!(max, MAX_MS + 30_000);
    }

    #[test]
    fn row_window_follows_the_shared_scroll_offset() {
        let window = row_window(100, 116.0 + 20.0 * 10.0, Some(200.0));
        assert_eq!(window, 5..25);
        assert_eq!(row_window(10, 0.0, None), 0..10);
    }

    #[test]
    fn scroll_contract_is_the_grid_metrics() {
        let metrics = crate::grid::virtual_window::ScrollMetrics::new(516.0, 100.0);
        let scroll = GanttScroll::from_grid(metrics);
        assert_eq!(scroll.top_px, 516.0);
        assert_eq!(scroll.viewport_height_px, Some(100.0));
        assert_eq!(
            scroll.row_window(100),
            crate::grid::virtual_window::visible_window(100, 516.0, 100.0, true).range()
        );
    }

    #[test]
    fn segment_link_pins_regions_loops_and_older_tries() {
        let mut item = GanttDataItem {
            task_id: "body.work".to_string(),
            task_instance_id: Some("ti".to_string()),
            try_number: Some(1),
            region_id: Some("region".to_string()),
            region_index: Some(0),
            loop_iteration: Some(GanttLoopIteration {
                loop_id: "refine".to_string(),
                iteration: 2,
            }),
            x: (0, 1),
            ..GanttDataItem::default()
        };
        let items = vec![
            item.clone(),
            GanttDataItem {
                try_number: Some(2),
                x: (0, 1),
                ..item.clone()
            },
        ];
        let max = build_max_try_by_key(&items);
        let link = gantt_segment_link("dag", "run", &item, &max).unwrap();
        assert_eq!(link.path, "/dags/dag/runs/run/tasks/body.work");
        assert_eq!(
            link.params,
            [
                ("region_id".to_string(), "region".to_string()),
                ("region_index".to_string(), "0".to_string()),
                ("loop_id".to_string(), "refine".to_string()),
                ("iteration".to_string(), "2".to_string()),
                ("try_number".to_string(), "1".to_string()),
            ]
        );

        item.is_group = true;
        assert_eq!(
            gantt_segment_link("dag", "run", &item, &max).unwrap().path,
            "/dags/dag/runs/run/tasks/group/body.work"
        );
        assert!(gantt_segment_link("dag", "", &item, &max).is_none());
    }
}
