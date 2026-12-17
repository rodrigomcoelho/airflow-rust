//! RT-08: the Dag calendar tab.
//!
//! Ports `pages/Dag/Calendar/*` (Apache Airflow 3.4.0): the granularity (daily/hourly) and view
//! mode (total/failed) toggles, the year/month navigation, the run heatmap with one cell per day
//! or hour, the run-state and intensity legend, the deadline markers and the per-cell run-count
//! tooltip.
//!
//! The URL is the reference's state: `calendar-granularity`, `calendar-view-mode` and
//! `calendar-date` (`SearchParamsKeys`), so bookmarks and shared links keep working. Data comes
//! from `/ui/api/calendar/*` server functions backed by `airflow-api-core` in process (ADR-118).
//!
//! Named stand-ins:
//! - The weekday labels come from the `dag` calendar translations, but `dayjs`'s locale data for
//!   month names and the week start is not ported: month abbreviations are English and weeks
//!   start on Sunday, which is what `en-US` renders. The route manifest lists `en-US` only until
//!   the i18n unit owns dayjs' locale-aware date formatting.
//! - Planned runs exist only for the core time-based timetables; asset/partitioned timetables
//!   decode as unsupported in the timetable port and show no planned cells.

use std::collections::HashMap;

use chrono::{DateTime, Datelike, NaiveDate, SecondsFormat, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use dioxus::prelude::*;

use airflow_ui_api::QueryKey;
use airflow_ui_api::dto::calendar::{CalendarDeadline, CalendarRun};
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::state::RunType;
use airflow_ui_kit::{
    Button, ButtonSize, ButtonVariant, ErrorAlert, RunTypeIcon, Tooltip, TooltipSide, format_number,
};

use crate::data::detail;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns;
use crate::shell::ShellContext;
use crate::shell::icons::{fi_alert_triangle, fi_chevron_left, fi_chevron_right, fi_clock};
use crate::shell::use_shell;

use super::query::{current_query, push_url};

pub(crate) const CALENDAR_CSS: &str = include_str!("calendar.css");

/// Which aggregation the calendar asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Granularity {
    Daily,
    Hourly,
}

impl Granularity {
    fn as_str(self) -> &'static str {
        match self {
            Self::Daily => "daily",
            Self::Hourly => "hourly",
        }
    }
}

/// `CalendarColorMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ViewMode {
    Total,
    Failed,
}

impl ViewMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Total => "total",
            Self::Failed => "failed",
        }
    }
}

/// `RunCounts` of one cell.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RunCounts {
    backfill: i64,
    failed: i64,
    planned: i64,
    queued: i64,
    running: i64,
    success: i64,
    total: i64,
}

/// `DeadlineCounts` of one cell.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DeadlineCounts {
    missed: i64,
    pending: i64,
}

/// The colour of a cell: solid, empty, transparent (outside the selected year) or the diagonal
/// split of `CalendarCell`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CellColor {
    Empty,
    Transparent,
    Solid(&'static str),
    Mixed(&'static str, &'static str),
}

/// `TOTAL_COLOR_INTENSITIES` / `FAILURE_COLOR_INTENSITIES` (`calendarUtils.ts:45-58`).
const TOTAL_SCHEME: [CellColor; 5] = [
    CellColor::Empty,
    CellColor::Solid("green-1"),
    CellColor::Solid("green-2"),
    CellColor::Solid("green-3"),
    CellColor::Solid("green-4"),
];
const FAILURE_SCHEME: [CellColor; 5] = [
    CellColor::Empty,
    CellColor::Solid("red-1"),
    CellColor::Solid("red-2"),
    CellColor::Solid("red-3"),
    CellColor::Solid("red-4"),
];
const RUNNING_COLOR: CellColor = CellColor::Solid("running");
const PLANNED_COLOR: CellColor = CellColor::Solid("planned");

/// `CalendarScale`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Scale {
    /// `type: "empty"`: no run at all in the range.
    Empty,
    /// `type: "single_value"`: every non-zero bucket has the same count.
    Single { color: CellColor, max: i64 },
    /// `type: "gradient"`: adaptive thresholds over the observed range.
    Gradient { thresholds: Vec<i64> },
}

impl Scale {
    fn color(&self, counts: &RunCounts, view: ViewMode) -> CellColor {
        let running = if view == ViewMode::Total {
            counts.running
        } else {
            0
        };
        let success = if view == ViewMode::Total {
            counts.success
        } else {
            0
        };
        let has_pending = counts.planned + counts.queued > 0;
        match self {
            Self::Empty => CellColor::Empty,
            Self::Single { .. } => resolve_cell_color(
                FAILURE_SCHEME[2],
                counts.failed,
                has_pending,
                running,
                TOTAL_SCHEME[2],
                success,
            ),
            Self::Gradient { thresholds } => {
                let failed_color = if counts.failed > 0 {
                    intensity_color(counts.failed, &FAILURE_SCHEME, thresholds)
                } else {
                    CellColor::Empty
                };
                let success_color = if success > 0 {
                    intensity_color(success, &TOTAL_SCHEME, thresholds)
                } else {
                    CellColor::Empty
                };
                resolve_cell_color(
                    failed_color,
                    counts.failed,
                    has_pending,
                    running,
                    success_color,
                    success,
                )
            }
        }
    }

    /// `legendItems`: the `(colour, label)` pairs above the state legend.
    fn legend(&self, view: ViewMode) -> Vec<(CellColor, String)> {
        match self {
            Self::Empty => vec![(CellColor::Empty, "0".to_string())],
            Self::Single { color, max } => {
                vec![(CellColor::Empty, "0".to_string()), (*color, max.to_string())]
            }
            Self::Gradient { thresholds } => {
                let scheme = if view == ViewMode::Total {
                    &TOTAL_SCHEME
                } else {
                    &FAILURE_SCHEME
                };
                thresholds
                    .iter()
                    .enumerate()
                    .map(|(index, threshold)| {
                        let next = thresholds.get(index + 1);
                        let label = if index == 0 {
                            "0".to_string()
                        } else if index == thresholds.len() - 1 {
                            format!("{threshold}+")
                        } else if next.is_some_and(|next| threshold + 1 == *next) {
                            threshold.to_string()
                        } else if let Some(next) = next {
                            format!("{threshold}-{}", next - 1)
                        } else {
                            format!("{threshold}+")
                        };
                        (scheme[index.min(scheme.len() - 1)], label)
                    })
                    .collect()
            }
        }
    }
}

/// `resolveCellColor` (`calendarUtils.ts:466-530`).
fn resolve_cell_color(
    failed_color: CellColor,
    failed: i64,
    has_pending: bool,
    running: i64,
    success_color: CellColor,
    success: i64,
) -> CellColor {
    let has_actual = failed > 0 || running > 0 || success > 0;
    if has_pending && has_actual {
        let primary = if failed > 0 {
            failed_color
        } else if running > 0 {
            RUNNING_COLOR
        } else {
            success_color
        };
        return combine(primary, PLANNED_COLOR);
    }
    if has_pending {
        return PLANNED_COLOR;
    }
    if failed > 0 && running > 0 {
        return combine(failed_color, RUNNING_COLOR);
    }
    if failed > 0 && success > 0 {
        return combine(failed_color, success_color);
    }
    if running > 0 && success > 0 {
        return combine(RUNNING_COLOR, success_color);
    }
    if failed > 0 {
        return failed_color;
    }
    if running > 0 {
        return RUNNING_COLOR;
    }
    if success > 0 {
        return success_color;
    }
    CellColor::Empty
}

fn combine(primary: CellColor, secondary: CellColor) -> CellColor {
    match (primary, secondary) {
        (CellColor::Solid(primary), CellColor::Solid(secondary)) => {
            CellColor::Mixed(primary, secondary)
        }
        (CellColor::Solid(primary), _) => CellColor::Solid(primary),
        _ => CellColor::Empty,
    }
}

/// `getIntensityColor`.
fn intensity_color(count: i64, scheme: &[CellColor; 5], thresholds: &[i64]) -> CellColor {
    if count == 0 {
        return scheme[0];
    }
    for index in (1..thresholds.len()).rev() {
        if count >= thresholds[index] {
            return scheme[index.min(scheme.len() - 1)];
        }
    }
    scheme[1]
}

/// `calculateRunCounts`.
fn run_counts(runs: &[ParsedRun]) -> RunCounts {
    let mut counts = RunCounts::default();
    for run in runs {
        match run.state.as_str() {
            "failed" => counts.failed += run.count,
            "planned" => counts.planned += run.count,
            "queued" => counts.queued += run.count,
            "running" => counts.running += run.count,
            "success" => counts.success += run.count,
            _ => {}
        }
        if run.is_backfill {
            counts.backfill += run.count;
        }
        counts.total += run.count;
    }
    counts
}

/// A calendar run row after parsing its date.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedRun {
    at: DateTime<Utc>,
    state: String,
    count: i64,
    is_backfill: bool,
    /// The API's own bucket timestamp, used by the run-list link (`runs[0].date`).
    date: String,
}

impl ParsedRun {
    fn parse(run: &CalendarRun) -> Option<Self> {
        let at = DateTime::parse_from_rfc3339(&run.date)
            .ok()?
            .with_timezone(&Utc);
        Some(Self {
            at,
            state: run.state.clone(),
            count: run.count,
            is_backfill: run.is_backfill,
            date: run.date.clone(),
        })
    }
}

/// The runs and deadlines grouped by the local day (`YYYY-MM-DD`) and hour (`YYYY-MM-DDTHH`) the
/// reference buckets on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CalendarData {
    runs_by_day: HashMap<NaiveDate, Vec<ParsedRun>>,
    runs_by_hour: HashMap<(NaiveDate, u32), Vec<ParsedRun>>,
    deadlines_by_day: HashMap<NaiveDate, DeadlineCounts>,
    deadlines_by_hour: HashMap<(NaiveDate, u32), DeadlineCounts>,
}

impl CalendarData {
    fn new(runs: &[CalendarRun], deadlines: &[CalendarDeadline], timezone: Tz) -> Self {
        let mut data = Self::default();
        for run in runs.iter().filter_map(ParsedRun::parse) {
            let local = run.at.with_timezone(&timezone);
            data.runs_by_day
                .entry(local.date_naive())
                .or_default()
                .push(run.clone());
            data.runs_by_hour
                .entry((local.date_naive(), local.hour()))
                .or_default()
                .push(run);
        }
        for deadline in deadlines {
            let Ok(at) = DateTime::parse_from_rfc3339(&deadline.date) else {
                continue;
            };
            let local = at.with_timezone(&timezone);
            let day = data.deadlines_by_day.entry(local.date_naive()).or_default();
            add_deadline(day, deadline);
            let hour = data
                .deadlines_by_hour
                .entry((local.date_naive(), local.hour()))
                .or_default();
            add_deadline(hour, deadline);
        }
        data
    }
}

fn add_deadline(counts: &mut DeadlineCounts, deadline: &CalendarDeadline) {
    if deadline.missed {
        counts.missed += deadline.count;
    } else {
        counts.pending += deadline.count;
    }
}

/// `createCalendarScale`.
fn build_scale(
    runs: &[CalendarRun],
    granularity: Granularity,
    view: ViewMode,
    timezone: Tz,
) -> Scale {
    let mut grouped: HashMap<String, Vec<ParsedRun>> = HashMap::new();
    for run in runs.iter().filter_map(ParsedRun::parse) {
        let local = run.at.with_timezone(&timezone);
        let key = match granularity {
            Granularity::Daily => local.date_naive().to_string(),
            Granularity::Hourly => format!("{}T{:02}", local.date_naive(), local.hour()),
        };
        grouped.entry(key).or_default().push(run);
    }
    let mut counts: Vec<i64> = Vec::new();
    let mut pending_counts: Vec<i64> = Vec::new();
    for runs in grouped.values() {
        let bucket = run_counts(runs);
        let target = if view == ViewMode::Total {
            bucket.total - bucket.planned - bucket.queued
        } else {
            bucket.failed
        };
        if target > 0 {
            counts.push(target);
        } else {
            let pending = bucket.planned + bucket.queued;
            if pending > 0 {
                pending_counts.push(pending);
            }
        }
    }
    let (max_count, min_count) = if counts.is_empty() {
        match (pending_counts.iter().max(), pending_counts.iter().min()) {
            (Some(max), Some(min)) => (*max, *min),
            _ => (0, 0),
        }
    } else {
        (
            *counts.iter().max().unwrap_or(&0),
            *counts.iter().min().unwrap_or(&0),
        )
    };
    if max_count == 0 {
        return Scale::Empty;
    }
    if min_count == max_count {
        let color = if view == ViewMode::Total {
            TOTAL_SCHEME[2]
        } else {
            FAILURE_SCHEME[2]
        };
        return Scale::Single {
            color,
            max: max_count,
        };
    }
    let range = max_count - min_count;
    let mut thresholds = vec![
        0,
        quarter_threshold(min_count, range, 1, 1),
        quarter_threshold(min_count, range, 2, 2),
        quarter_threshold(min_count, range, 3, 3),
        max_count,
    ];
    thresholds.sort_unstable();
    thresholds.dedup();
    Scale::Gradient { thresholds }
}

/// `Math.max(floor, Math.ceil(minCount + range * quarters / 4))`.
fn quarter_threshold(min: i64, range: i64, quarters: i64, floor: i64) -> i64 {
    let numerator = min * 4 + range * quarters;
    floor.max(numerator.div_euclid(4) + i64::from(numerator.rem_euclid(4) != 0))
}

/// The calendar date's range in UTC, formatted like `dayjs().utc().format()`.
fn range_bounds(date: NaiveDate, granularity: Granularity, timezone: Tz) -> (String, String) {
    let (start, end) = match granularity {
        Granularity::Daily => (
            NaiveDate::from_ymd_opt(date.year(), 1, 1),
            NaiveDate::from_ymd_opt(date.year(), 12, 31),
        ),
        Granularity::Hourly => (
            NaiveDate::from_ymd_opt(date.year(), date.month(), 1),
            last_day_of_month(date.year(), date.month()),
        ),
    };
    (
        local_endpoint(start, timezone, false),
        local_endpoint(end, timezone, true),
    )
}

fn local_endpoint(date: Option<NaiveDate>, timezone: Tz, end_of_day: bool) -> String {
    let Some(date) = date else {
        return String::new();
    };
    let naive = if end_of_day {
        date.and_hms_milli_opt(23, 59, 59, 999)
    } else {
        date.and_hms_milli_opt(0, 0, 0, 0)
    };
    let Some(naive) = naive else {
        return String::new();
    };
    timezone
        .from_local_datetime(&naive)
        .earliest()
        .map(|value| value.with_timezone(&Utc))
        .unwrap_or_else(|| Utc.from_utc_datetime(&naive))
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn last_day_of_month(year: i32, month: u32) -> Option<NaiveDate> {
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    NaiveDate::from_ymd_opt(next_year, next_month, 1).map(|date| date - chrono::Days::new(1))
}

fn shift_years(date: NaiveDate, delta: i32) -> NaiveDate {
    let year = date.year() + delta;
    NaiveDate::from_ymd_opt(year, date.month(), date.day())
        .or_else(|| NaiveDate::from_ymd_opt(year, date.month(), 28))
        .unwrap_or(date)
}

fn shift_months(date: NaiveDate, delta: i32) -> NaiveDate {
    let months = date.year() as i64 * 12 + date.month0() as i64 + delta as i64;
    let year = i32::try_from(months.div_euclid(12)).unwrap_or(date.year());
    let month = months.rem_euclid(12) as u32 + 1;
    let last = last_day_of_month(year, month)
        .map(|date| date.day())
        .unwrap_or(date.day());
    NaiveDate::from_ymd_opt(year, month, date.day().min(last)).unwrap_or(date)
}

fn month_abbreviation(month: u32) -> &'static str {
    [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][(month.clamp(1, 12) - 1) as usize]
}

/// `dayjs()`: the frozen harness clock on the server, the browser clock on the client.
fn now() -> DateTime<Utc> {
    #[cfg(feature = "server")]
    if let Some(fixed) = std::env::var("AIRFLOW__RUST_UI__FIXED_NOW")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .and_then(|value| DateTime::parse_from_rfc3339(value.trim()).ok())
    {
        return fixed.with_timezone(&Utc);
    }
    Utc::now()
}

/// `setSearchParams`: one history entry per change, only the changed key is rewritten.
fn write_url(dag_id: &str, change: RequestedChange) {
    let mut params = current_query();
    match change {
        RequestedChange::Granularity(granularity) => params.set(
            QueryKey::CalendarGranularity,
            granularity.as_str().to_string(),
        ),
        RequestedChange::ViewMode(view) => {
            params.set(QueryKey::CalendarViewMode, view.as_str().to_string())
        }
        RequestedChange::Date(date) => {
            params.set(QueryKey::CalendarDate, date.format("%Y-%m-%d").to_string())
        }
    }
    push_url(&format!("/dags/{dag_id}/calendar"), &params);
}

enum RequestedChange {
    Granularity(Granularity),
    ViewMode(ViewMode),
    Date(NaiveDate),
}

/// The calendar tab, mounted by the Dag page shell.
#[component]
pub(crate) fn CalendarTab(dag_id: String) -> Element {
    let shell = use_shell();
    let timezone_name = shell.timezone();
    let timezone: Tz = timezone_name.parse().unwrap_or(chrono_tz::UTC);
    let today = now().with_timezone(&timezone).date_naive();

    let initial = use_hook(current_query);
    let initial_granularity = if initial.get(QueryKey::CalendarGranularity) == Some("daily") {
        Granularity::Daily
    } else {
        Granularity::Hourly
    };
    let initial_view = if initial.get(QueryKey::CalendarViewMode) == Some("failed") {
        ViewMode::Failed
    } else {
        ViewMode::Total
    };
    let initial_date = initial
        .get(QueryKey::CalendarDate)
        .and_then(|value| NaiveDate::parse_from_str(value, "%Y-%m-%d").ok())
        .unwrap_or(today);

    let mut granularity = use_signal(|| initial_granularity);
    let mut view_mode = use_signal(|| initial_view);
    let mut selected = use_signal(|| initial_date);

    let dag_query = use_query(
        detail::dag_details_key(&dag_id),
        {
            let dag_id = dag_id.clone();
            move || {
                let dag_id = dag_id.clone();
                async move {
                    detail::dag_details(dag_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let partitioned = dag_query
        .data
        .as_ref()
        .is_some_and(|dag| dag.timetable_partitioned);

    let granularity_value = granularity();
    let (gte, lte) = range_bounds(selected(), granularity_value, timezone);
    let calendar_query = if partitioned {
        format!(
            "granularity={}&partition_date_gte={gte}&partition_date_lte={lte}",
            granularity_value.as_str()
        )
    } else {
        format!(
            "granularity={}&logical_date_gte={gte}&logical_date_lte={lte}",
            granularity_value.as_str()
        )
    };
    let deadlines_query = format!(
        "granularity={}&deadline_time_gte={gte}&deadline_time_lte={lte}",
        granularity_value.as_str()
    );

    let runs_query = use_query(
        server_fns::calendar_key(&dag_id, granularity_value.as_str(), &gte, &lte),
        {
            let dag_id = dag_id.clone();
            let query = calendar_query;
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    server_fns::calendar(dag_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let deadlines_result = use_query(
        server_fns::deadlines_key(&dag_id, granularity_value.as_str(), &gte, &lte),
        {
            let dag_id = dag_id.clone();
            let query = deadlines_query;
            move || {
                let dag_id = dag_id.clone();
                let query = query.clone();
                async move {
                    server_fns::calendar_deadlines(dag_id, Some(query))
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;

    let error = runs_query.error.as_ref().map(|error| airflow_ui_kit::ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });
    let is_loading = runs_query.is_loading();
    if runs_query.data.is_none() && !is_loading {
        return rsx! {
            style { dangerous_inner_html: "{CALENDAR_CSS}" }
            div { class: "calendar-empty",
                p { class: "calendar-text", {shell.t("dag", "calendar.noData")} }
            }
        };
    }

    let runs: &[CalendarRun] = runs_query
        .data
        .as_ref()
        .map(|collection| collection.dag_runs.as_slice())
        .unwrap_or_default();
    let deadlines: &[CalendarDeadline] = deadlines_result
        .data
        .as_ref()
        .map(|collection| collection.deadlines.as_slice())
        .unwrap_or_default();
    let view = view_mode();
    let data = CalendarData::new(runs, deadlines, timezone);
    let scale = build_scale(runs, granularity_value, view, timezone);
    let has_deadlines = !deadlines.is_empty();

    let today_in_view = selected().year() == today.year();
    let at_current = if granularity_value == Granularity::Daily {
        today_in_view
    } else {
        today_in_view && selected().month() == today.month()
    };
    let period_label = match granularity_value {
        Granularity::Daily => selected().year().to_string(),
        Granularity::Hourly => format!(
            "{} {}",
            month_abbreviation(selected().month()),
            selected().year()
        ),
    };

    let month_navigation = granularity_value == Granularity::Hourly;
    let previous_label = shell.t(
        "dag",
        if month_navigation {
            "calendar.navigation.previousMonth"
        } else {
            "calendar.navigation.previousYear"
        },
    );
    let next_label = shell.t(
        "dag",
        if month_navigation {
            "calendar.navigation.nextMonth"
        } else {
            "calendar.navigation.nextYear"
        },
    );
    let granularity_labels = [
        (Granularity::Daily, shell.t("dag", "calendar.daily")),
        (Granularity::Hourly, shell.t("dag", "calendar.hourly")),
    ];
    let view_labels = [
        (ViewMode::Total, shell.t("dag", "calendar.totalRuns")),
        (
            ViewMode::Failed,
            shell.t("dag", "overview.buttons.failedRun_other"),
        ),
    ];

    rsx! {
        style { dangerous_inner_html: "{CALENDAR_CSS}" }
        div { class: "calendar-root", "data-testid": "dag-calendar-root",
            {error.map(|error| rsx! { ErrorAlert { error: Some(error) } })}
            div { class: "calendar-header", "data-testid": "calendar-header",
                div { class: "calendar-controls",
                    div { class: "calendar-nav",
                        {
                            let dag_id = dag_id.clone();
                            rsx! {
                                Button {
                                    variant: ButtonVariant::Ghost,
                                    size: ButtonSize::Sm,
                                    class: "airflow-icon-button",
                                    aria_label: previous_label.clone(),
                                    onclick: move |_| {
                                        let next = if month_navigation {
                                            shift_months(selected(), -1)
                                        } else {
                                            shift_years(selected(), -1)
                                        };
                                        selected.set(next);
                                        write_url(&dag_id, RequestedChange::Date(next));
                                    },
                                    {fi_chevron_left(14)}
                                }
                            }
                        }
                        p {
                            class: if at_current { "calendar-text calendar-period calendar-period--current" } else { "calendar-text calendar-period calendar-period--other" },
                            "data-testid": "calendar-current-period",
                            onclick: {
                                let dag_id = dag_id.clone();
                                move |_| {
                                    if at_current {
                                        return;
                                    }
                                    let next = if month_navigation {
                                        NaiveDate::from_ymd_opt(today.year(), today.month(), 1)
                                    } else {
                                        NaiveDate::from_ymd_opt(today.year(), 1, 1)
                                    }
                                    .unwrap_or(today);
                                    selected.set(next);
                                    write_url(&dag_id, RequestedChange::Date(next));
                                }
                            },
                            "{period_label}"
                        }
                        {
                            let dag_id = dag_id.clone();
                            rsx! {
                                Button {
                                    variant: ButtonVariant::Ghost,
                                    size: ButtonSize::Sm,
                                    class: "airflow-icon-button",
                                    aria_label: next_label.clone(),
                                    onclick: move |_| {
                                        let next = if month_navigation {
                                            shift_months(selected(), 1)
                                        } else {
                                            shift_years(selected(), 1)
                                        };
                                        selected.set(next);
                                        write_url(&dag_id, RequestedChange::Date(next));
                                    },
                                    {fi_chevron_right(14)}
                                }
                            }
                        }
                    }
                    div { class: "airflow-button-group",
                        for (value, label) in granularity_labels {
                            {
                                let dag_id = dag_id.clone();
                                rsx! {
                                    Button {
                                        key: "{label}",
                                        variant: if granularity_value == value { ButtonVariant::Solid } else { ButtonVariant::Outline },
                                        size: ButtonSize::Sm,
                                        onclick: move |_| {
                                            granularity.set(value);
                                            write_url(&dag_id, RequestedChange::Granularity(value));
                                        },
                                        "{label}"
                                    }
                                }
                            }
                        }
                    }
                    div { class: "airflow-button-group",
                        for (value, label) in view_labels {
                            {
                                let dag_id = dag_id.clone();
                                rsx! {
                                    Button {
                                        key: "{label}",
                                        variant: if view == value { ButtonVariant::Solid } else { ButtonVariant::Outline },
                                        size: ButtonSize::Sm,
                                        onclick: move |_| {
                                            view_mode.set(value);
                                            write_url(&dag_id, RequestedChange::ViewMode(value));
                                        },
                                        "{label}"
                                    }
                                }
                            }
                        }
                    }
                }
            }
            div { class: "calendar-body",
                if is_loading {
                    div { class: "calendar-loading", "data-testid": "calendar-loading-overlay",
                        div { class: "calendar-loading__spinner" }
                    }
                }
                match granularity_value {
                    Granularity::Daily => rsx! {
                        {daily_view(&data, &scale, selected(), view, &shell, &dag_id)}
                        {calendar_legend(&scale, view, has_deadlines, false, &shell)}
                    },
                    Granularity::Hourly => rsx! {
                        div { class: "calendar-hourly-wrap",
                            div { {hourly_view(&data, &scale, selected(), view, &shell, &dag_id)} }
                            div { class: "calendar-legend-side",
                                {calendar_legend(&scale, view, has_deadlines, true, &shell)}
                            }
                        }
                    },
                }
            }
        }
    }
}

/// One cell of the heatmap.
struct CellData {
    label: String,
    counts: RunCounts,
    deadline: Option<DeadlineCounts>,
    start_date: Option<String>,
}

fn daily_view(
    data: &CalendarData,
    scale: &Scale,
    selected: NaiveDate,
    view: ViewMode,
    shell: &ShellContext,
    dag_id: &str,
) -> Element {
    let year = selected.year();
    let start = NaiveDate::from_ymd_opt(year, 1, 1)
        .map(|date| date - chrono::Days::new(date.weekday().num_days_from_sunday() as u64))
        .unwrap_or(selected);
    let end = last_day_of_month(year, 12).unwrap_or(selected);
    let end = end + chrono::Days::new((6 - end.weekday().num_days_from_sunday() as u64) % 7);
    let mut weeks: Vec<Vec<(NaiveDate, Option<CellData>)>> = Vec::new();
    let mut current = start;
    while current <= end {
        let mut week = Vec::with_capacity(7);
        for _ in 0..7 {
            let cell = (current.year() == year).then(|| {
                let runs = data.runs_by_day.get(&current).cloned().unwrap_or_default();
                CellData {
                    label: current.to_string(),
                    counts: run_counts(&runs),
                    deadline: data.deadlines_by_day.get(&current).copied(),
                    start_date: runs.first().map(|run| run.date.clone()),
                }
            });
            week.push((current, cell));
            current = current + chrono::Days::new(1);
        }
        weeks.push(week);
    }
    let weekdays = [
        shell.t("dag", "calendar.weekdays.sunday"),
        shell.t("dag", "calendar.weekdays.monday"),
        shell.t("dag", "calendar.weekdays.tuesday"),
        shell.t("dag", "calendar.weekdays.wednesday"),
        shell.t("dag", "calendar.weekdays.thursday"),
        shell.t("dag", "calendar.weekdays.friday"),
        shell.t("dag", "calendar.weekdays.saturday"),
    ];

    rsx! {
        div { class: "calendar-daily",
            div { class: "calendar-months",
                div { class: "calendar-months__spacer" }
                div { class: "calendar-months__weeks",
                    for (index, week) in weeks.iter().enumerate() {
                        div { class: "calendar-months__cell", key: "{index}",
                            if let Some((first, _)) = week.first()
                                && first.day() <= 7
                            {
                                p { class: "calendar-text calendar-months__label",
                                    "{month_abbreviation(first.month())}"
                                }
                            }
                        }
                    }
                }
            }
            div { class: "calendar-grid",
                div { class: "calendar-weekdays",
                    for weekday in weekdays {
                        div { class: "calendar-weekday", key: "{weekday}", "{weekday}" }
                    }
                }
                div { class: "calendar-weeks",
                    for (index, week) in weeks.iter().enumerate() {
                        div { class: "calendar-week", key: "{index}",
                            for (_, cell) in week {
                                {
                                    let (color, data) = match cell {
                                        Some(cell) => (scale.color(&cell.counts, view), Some(cell)),
                                        None => (CellColor::Transparent, None),
                                    };
                                    calendar_cell(
                                        dag_id,
                                        color,
                                        data,
                                        view,
                                        "0",
                                        shell,
                                    )
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn hourly_view(
    data: &CalendarData,
    scale: &Scale,
    selected: NaiveDate,
    view: ViewMode,
    shell: &ShellContext,
    dag_id: &str,
) -> Element {
    let first = NaiveDate::from_ymd_opt(selected.year(), selected.month(), 1).unwrap_or(selected);
    let last = last_day_of_month(selected.year(), selected.month()).unwrap_or(selected);
    let mut days: Vec<NaiveDate> = Vec::new();
    let mut current = first;
    while current <= last {
        days.push(current);
        current = current + chrono::Days::new(1);
    }

    rsx! {
        div { class: "calendar-hourly", "data-testid": "calendar-hourly-view",
            div { class: "calendar-hourly__header",
                div { class: "calendar-hourly__week-row",
                    div { class: "calendar-hourly__gutter-wide" }
                    div { class: "calendar-hourly__day-cells",
                        for (index, day) in days.iter().enumerate() {
                            div {
                                class: "calendar-hourly__week-cell",
                                key: "{day}",
                                style: if index % 7 == 6 { "margin-right:8px" } else { "" },
                                if index % 7 == 0 {
                                    p { class: "calendar-text calendar-hourly__week-label",
                                        {
                                            shell.t_args(
                                                "dag",
                                                "calendar.week",
                                                &TranslateArgs::new().var("weekNumber", index / 7 + 1),
                                            )
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                div { class: "calendar-hourly__day-row",
                    div { class: "calendar-hourly__gutter-wide" }
                    div { class: "calendar-hourly__day-cells",
                        for (index, day) in days.iter().enumerate() {
                            {
                                let weekend = matches!(day.weekday().num_days_from_monday(), 5 | 6);
                                let name = shell
                                    .t("dag", weekday_key(day.weekday().num_days_from_sunday()))
                                    .chars()
                                    .next()
                                    .map(String::from)
                                    .unwrap_or_default();
                                rsx! {
                                    div {
                                        class: "calendar-hourly__day-cell",
                                        key: "{day}",
                                        style: if index % 7 == 6 { "margin-right:8px" } else { "" },
                                        p {
                                            class: if weekend { "calendar-text calendar-hourly__date calendar-hourly__date--weekend" } else { "calendar-text calendar-hourly__date" },
                                            "{day.day()}"
                                        }
                                        p {
                                            class: if weekend { "calendar-text calendar-hourly__name calendar-hourly__name--weekend" } else { "calendar-text calendar-hourly__name" },
                                            "{name}"
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            div { class: "calendar-hourly__grid", "data-testid": "calendar-grid",
                div { class: "calendar-hourly__hours",
                    for hour in 0u32..24 {
                        div { class: "calendar-hourly__hour", key: "{hour}",
                            if hour % 4 == 0 { "{hour:02}" }
                        }
                    }
                }
                div { class: "calendar-hourly__rows",
                    for hour in 0u32..24 {
                        div { class: "calendar-hourly__row", key: "{hour}",
                            for (index, day) in days.iter().enumerate() {
                                {
                                    let runs = data
                                        .runs_by_hour
                                        .get(&(*day, hour))
                                        .cloned()
                                        .unwrap_or_default();
                                    let cell = CellData {
                                        label: format!(
                                            "{}, {hour:02}:00",
                                            day.format("%b %d")
                                        ),
                                        counts: run_counts(&runs),
                                        deadline: data.deadlines_by_hour.get(&(*day, hour)).copied(),
                                        start_date: runs.first().map(|run| run.date.clone()),
                                    };
                                    calendar_cell(
                                        dag_id,
                                        scale.color(&cell.counts, view),
                                        Some(&cell),
                                        view,
                                        if index % 7 == 6 { "8px" } else { "0" },
                                        shell,
                                    )
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn weekday_key(index: u32) -> &'static str {
    [
        "calendar.weekdays.sunday",
        "calendar.weekdays.monday",
        "calendar.weekdays.tuesday",
        "calendar.weekdays.wednesday",
        "calendar.weekdays.thursday",
        "calendar.weekdays.friday",
        "calendar.weekdays.saturday",
    ][(index.min(6)) as usize]
}

/// `CalendarCell`: one box, its diagonal split layers, deadline/backfill markers and tooltip.
fn calendar_cell(
    dag_id: &str,
    color: CellColor,
    data: Option<&CellData>,
    view: ViewMode,
    margin_right: &str,
    shell: &ShellContext,
) -> Element {
    let relevant = data
        .map(|data| {
            if view == ViewMode::Failed {
                data.counts.failed
            } else {
                data.counts.total
            }
        })
        .unwrap_or(0);
    let has_data = data.is_some() && relevant > 0;
    let states = data
        .map(|data| {
            [
                ("failed", data.counts.failed),
                ("planned", data.counts.planned),
                ("queued", data.counts.queued),
                ("running", data.counts.running),
                ("success", data.counts.success),
            ]
            .iter()
            .filter(|(state, count)| {
                *count > 0 && (view != ViewMode::Failed || *state == "failed")
            })
            .map(|(state, _)| *state)
            .collect::<Vec<_>>()
            .join(" ")
        })
        .unwrap_or_default();
    let mixed = matches!(color, CellColor::Mixed(_, _));
    let mut style = format!(
        "width:14px;height:14px;position:relative;border-radius:2px;margin-right:{margin_right}"
    );
    if mixed {
        style.push_str(";overflow:hidden");
    }
    let mut layers: Vec<Element> = Vec::new();
    if let CellColor::Mixed(primary, secondary) = color {
        layers.push(rsx! {
            div { class: "calendar-cell__layer cal-bg-{secondary}",
                style: "clip-path:polygon(0 100%,100% 100%,0 0)"
            }
        });
        layers.push(rsx! {
            div { class: "calendar-cell__layer cal-bg-{primary}",
                style: "clip-path:polygon(100% 0,100% 100%,0 0)"
            }
        });
    }
    if let Some(deadline) = data.and_then(|data| data.deadline)
        && (deadline.missed > 0 || deadline.pending > 0)
    {
        layers.push(rsx! {
            div { class: "calendar-cell__overlay", "data-testid": "deadline-indicator",
                {if deadline.missed > 0 { fi_alert_triangle(10) } else { fi_clock(10) }}
            }
        });
    }
    if data.is_some_and(|data| data.counts.backfill > 0) {
        layers.push(rsx! {
            div { class: "calendar-cell__overlay calendar-cell__overlay--backfill",
                "data-testid": "backfill-indicator",
                RunTypeIcon { run_type: Some(RunType::Backfill), size: Some(9) }
            }
        });
    }
    let color_style = match color {
        CellColor::Empty => Some("background-color:var(--calendar-empty)".to_string()),
        CellColor::Transparent => Some("background-color:transparent".to_string()),
        CellColor::Solid(name) => Some(format!("background-color:var(--calendar-{name})")),
        CellColor::Mixed(..) => None,
    };
    if let Some(color_style) = color_style {
        style.push(';');
        style.push_str(&color_style);
    }
    let cell = rsx! {
        div {
            class: "calendar-cell",
            "data-has-data": if has_data { "true" } else { "false" },
            "data-states": "{states}",
            "data-testid": "calendar-cell",
            "data-view-mode": view.as_str(),
            style: "{style}",
            {layers.into_iter()}
        }
    };
    let Some(data) = data else {
        return cell;
    };
    let trigger = match (has_data, data.start_date.as_deref()) {
        (true, Some(start_date)) => {
            let href = if view == ViewMode::Failed {
                format!(
                    "/dags/{dag_id}/runs?start_date_gte={start_date}&sort=start_date&state=failed"
                )
            } else {
                format!("/dags/{dag_id}/runs?start_date_gte={start_date}&sort=start_date")
            };
            rsx! { a { class: "calendar-cell__link", href: airflow_ui_api::with_base(&href), {cell} } }
        }
        _ => cell,
    };
    rsx! {
        Tooltip {
            content: cell_tooltip(data, view, shell),
            side: TooltipSide::Bottom,
            {trigger}
        }
    }
}

fn cell_tooltip(data: &CellData, view: ViewMode, shell: &ShellContext) -> Element {
    let relevant = if view == ViewMode::Failed {
        data.counts.failed
    } else {
        data.counts.total
    };
    let missed = data.deadline.map(|deadline| deadline.missed).unwrap_or(0);
    let pending = data.deadline.map(|deadline| deadline.pending).unwrap_or(0);
    let has_deadlines = missed > 0 || pending > 0;
    let no_runs = format!(
        "{}: {}",
        data.label,
        shell.t(
            "dag",
            if view == ViewMode::Failed {
                "calendar.noFailedRuns"
            } else {
                "calendar.noRuns"
            }
        )
    );
    let states = [
        ("failed", data.counts.failed, "failed"),
        ("planned", data.counts.planned, "stone"),
        ("queued", data.counts.queued, "queued"),
        ("running", data.counts.running, "running"),
        ("success", data.counts.success, "success"),
    ]
    .into_iter()
    .filter(|(state, count, _)| {
        *count != 0 && (view != ViewMode::Failed || *state == "failed")
    })
    .collect::<Vec<_>>();
    rsx! {
        div {
            class: "calendar-tooltip",
            "data-testid": "calendar-tooltip",
            "data-view-mode": view.as_str(),
            p { class: "calendar-text calendar-tooltip__date", "{data.label}" }
            if relevant > 0 || has_deadlines {
                if relevant > 0 {
                    div { class: "calendar-tooltip__group",
                        for (state, count, color) in states {
                            {
                                let label = format!(
                                    "{} {}",
                                    format_number(count.max(0) as usize),
                                    shell.t("common", concat_states(state)),
                                );
                                rsx! {
                                    div {
                                        class: "calendar-tooltip__row",
                                        key: "{state}",
                                        "data-testid": "calendar-tooltip-state-{state}",
                                        span { class: "calendar-tooltip__swatch calendar-swatch--{color}" }
                                        p { class: "calendar-text calendar-tooltip__text", "{label}" }
                                    }
                                }
                            }
                        }
                        if data.counts.backfill > 0 {
                            {
                                let label = format!(
                                    "{} {}",
                                    format_number(data.counts.backfill.max(0) as usize),
                                    shell.t("dag", "calendar.backfill"),
                                );
                                rsx! {
                                    div { class: "calendar-tooltip__row", "data-testid": "calendar-tooltip-backfill",
                                        span { class: "calendar-tooltip__icon",
                                            RunTypeIcon { run_type: Some(RunType::Backfill), size: Some(12) }
                                        }
                                        p { class: "calendar-text calendar-tooltip__text", "{label}" }
                                    }
                                }
                            }
                        }
                    }
                }
                if has_deadlines {
                    div { class: "calendar-tooltip__group",
                        p { class: "calendar-text calendar-tooltip__section",
                            {shell.t("dag", "overview.deadlines.title")}
                        }
                        if missed > 0 {
                            div { class: "calendar-tooltip__row", "data-testid": "calendar-tooltip-deadline-missed",
                                span { class: "calendar-tooltip__icon", {fi_alert_triangle(16)} }
                                p { class: "calendar-text calendar-tooltip__text",
                                    {
                                        shell.t_args(
                                            "dag",
                                            "deadlineStatus.missedCount",
                                            &TranslateArgs::new().count(missed as f64),
                                        )
                                    }
                                }
                            }
                        }
                        if pending > 0 {
                            div { class: "calendar-tooltip__row", "data-testid": "calendar-tooltip-deadline-pending",
                                span { class: "calendar-tooltip__icon", {fi_clock(16)} }
                                p { class: "calendar-text calendar-tooltip__text",
                                    {
                                        shell.t_args(
                                            "dag",
                                            "deadlineStatus.upcomingCount",
                                            &TranslateArgs::new().count(pending as f64),
                                        )
                                    }
                                }
                            }
                        }
                    }
                }
            } else {
                p { class: "calendar-text calendar-tooltip__text", "{no_runs}" }
            }
        }
    }
}

/// `common:states.<state>` needs a literal key, not a runtime-built one.
fn concat_states(state: &str) -> &'static str {
    match state {
        "failed" => "states.failed",
        "planned" => "states.planned",
        "queued" => "states.queued",
        "running" => "states.running",
        _ => "states.success",
    }
}

fn calendar_legend(
    scale: &Scale,
    view: ViewMode,
    has_deadlines: bool,
    vertical: bool,
    shell: &ShellContext,
) -> Element {
    let title = shell.t(
        "dag",
        if view == ViewMode::Failed {
            "overview.buttons.failedRun_other"
        } else {
            "calendar.totalRuns"
        },
    );
    let items = scale.legend(view);
    let view_word = if view == ViewMode::Failed {
        "failed"
    } else {
        "runs"
    };
    rsx! {
        div { class: "calendar-legend",
            div { class: "calendar-legend__intensity",
                p { class: "calendar-text calendar-legend__title", "{title}" }
                if matches!(scale, Scale::Empty) {
                    p { class: "calendar-text calendar-legend__none",
                        "{shell.t(\"dag\", \"calendar.noRuns\")}"
                    }
                } else if vertical {
                    div { class: "calendar-legend__vertical",
                        p { class: "calendar-text calendar-legend__hint",
                            "{shell.t(\"dag\", \"calendar.legend.more\")}"
                        }
                        div { class: "calendar-legend__icons calendar-legend__icons--vertical",
                            for (index, (color, label)) in items.iter().rev().enumerate() {
                                Tooltip {
                                    key: "{index}",
                                    content: rsx! { "{label} {view_word}" },
                                    side: TooltipSide::Right,
                                    {legend_icon(*color)}
                                }
                            }
                        }
                        p { class: "calendar-text calendar-legend__hint",
                            "{shell.t(\"dag\", \"calendar.legend.less\")}"
                        }
                    }
                } else {
                    div { class: "calendar-legend__row",
                        p { class: "calendar-text calendar-legend__hint",
                            "{shell.t(\"dag\", \"calendar.legend.less\")}"
                        }
                        div { class: "calendar-legend__icons",
                            for (index, (color, label)) in items.iter().enumerate() {
                                Tooltip {
                                    key: "{index}",
                                    content: rsx! { "{label} {view_word}" },
                                    side: TooltipSide::Top,
                                    {legend_icon(*color)}
                                }
                            }
                        }
                        p { class: "calendar-text calendar-legend__hint",
                            "{shell.t(\"dag\", \"calendar.legend.more\")}"
                        }
                    }
                }
            }
            div { class: "calendar-legend__states",
                if view == ViewMode::Total {
                    {state_legend_item("green-2", shell.t("common", "states.success"))}
                    {state_legend_item("running", shell.t("common", "states.running"))}
                }
                {state_legend_item("red-2", shell.t("common", "states.failed"))}
                {state_legend_item("planned", shell.t("common", "states.planned"))}
                {
                    let primary = if view == ViewMode::Failed { "red-2" } else { "green-2" };
                    rsx! {
                        div { class: "calendar-legend__item",
                            span { class: "calendar-legend__icon",
                                div { class: "calendar-legend__icon-split",
                                    div { class: "calendar-cell__layer cal-bg-planned",
                                        style: "clip-path:polygon(0 100%,100% 100%,0 0)"
                                    }
                                    div { class: "calendar-cell__layer cal-bg-{primary}",
                                        style: "clip-path:polygon(100% 0,100% 100%,0 0)"
                                    }
                                }
                            }
                            p { class: "calendar-text calendar-legend__text",
                                "{shell.t(\"dag\", \"calendar.legend.mixed\")}"
                            }
                        }
                    }
                }
                div { class: "calendar-legend__item",
                    span { class: "calendar-legend__glyph",
                        RunTypeIcon { run_type: Some(RunType::Backfill), size: Some(14) }
                    }
                    p { class: "calendar-text calendar-legend__text",
                        "{shell.t(\"dag\", \"calendar.backfill\")}"
                    }
                }
            }
            if has_deadlines {
                div { class: "calendar-legend__deadlines",
                    p { class: "calendar-text calendar-legend__title",
                        "{shell.t(\"dag\", \"overview.deadlines.title\")}"
                    }
                    div { class: "calendar-legend__states",
                        div { class: "calendar-legend__item",
                            span { class: "calendar-legend__glyph", {fi_clock(14)} }
                            p { class: "calendar-text calendar-legend__text",
                                "{shell.t(\"dag\", \"deadlineStatus.upcoming\")}"
                            }
                        }
                        div { class: "calendar-legend__item",
                            span { class: "calendar-legend__glyph", {fi_alert_triangle(14)} }
                            p { class: "calendar-text calendar-legend__text",
                                "{shell.t(\"dag\", \"deadlineStatus.missed\")}"
                            }
                        }
                    }
                }
            }
        }
    }
}

fn state_legend_item(color: &str, label: String) -> Element {
    rsx! {
        div { class: "calendar-legend__item",
            span { class: "calendar-legend__icon legend-bg-{color}" }
            p { class: "calendar-text calendar-legend__text", "{label}" }
        }
    }
}

fn legend_icon(color: CellColor) -> Element {
    match color {
        CellColor::Mixed(primary, secondary) => rsx! {
            div { class: "calendar-legend__icon calendar-legend__icon--split",
                div { class: "calendar-cell__layer cal-bg-{secondary}",
                    style: "clip-path:polygon(0 100%,100% 100%,0 0)"
                }
                div { class: "calendar-cell__layer cal-bg-{primary}",
                    style: "clip-path:polygon(100% 0,100% 100%,0 0)"
                }
            }
        },
        CellColor::Solid(name) => rsx! { div { class: "calendar-legend__icon cal-bg-{name}" } },
        _ => rsx! { div { class: "calendar-legend__icon cal-bg-empty" } },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(date: &str, state: &str, count: i64) -> CalendarRun {
        CalendarRun {
            date: date.to_string(),
            state: state.to_string(),
            count,
            is_backfill: false,
        }
    }

    #[test]
    fn the_url_is_the_reference_state() {
        let params = airflow_ui_api::QueryParams::parse(
            "calendar-granularity=daily&calendar-view-mode=failed&calendar-date=2026-03-04",
        );
        assert_eq!(
            params.get(QueryKey::CalendarGranularity),
            Some("daily"),
            "{}",
            params.to_query_string()
        );
        assert_eq!(params.get(QueryKey::CalendarViewMode), Some("failed"));
        assert_eq!(
            params
                .get(QueryKey::CalendarDate)
                .and_then(|value| NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()),
            NaiveDate::from_ymd_opt(2026, 3, 4)
        );
    }

    #[test]
    fn the_month_range_starts_and_ends_at_local_midnight() {
        let utc = chrono_tz::UTC;
        let (gte, lte) = range_bounds(
            NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
            Granularity::Hourly,
            utc,
        );
        assert_eq!(gte, "2026-01-01T00:00:00.000Z");
        assert_eq!(lte, "2026-01-31T23:59:59.999Z");
        let (gte, lte) = range_bounds(
            NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
            Granularity::Daily,
            utc,
        );
        assert_eq!(gte, "2026-01-01T00:00:00.000Z");
        assert_eq!(lte, "2026-12-31T23:59:59.999Z");
    }

    #[test]
    fn the_range_follows_the_selected_timezone() {
        let sao_paulo: Tz = "America/Sao_Paulo".parse().unwrap();
        let (gte, _) = range_bounds(
            NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
            Granularity::Hourly,
            sao_paulo,
        );
        assert_eq!(gte, "2026-01-01T03:00:00.000Z");
    }

    #[test]
    fn navigation_clamps_the_day_to_the_target_month() {
        let march_31 = NaiveDate::from_ymd_opt(2026, 3, 31).unwrap();
        assert_eq!(
            shift_months(march_31, -1),
            NaiveDate::from_ymd_opt(2026, 2, 28).unwrap()
        );
        let feb_29 = NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
        assert_eq!(
            shift_years(feb_29, 1),
            NaiveDate::from_ymd_opt(2025, 2, 28).unwrap()
        );
    }

    #[test]
    fn run_counts_add_every_state_and_the_backfill_flag() {
        let runs = vec![
            ParsedRun::parse(&run("2026-01-15T06:00:00Z", "success", 1)).unwrap(),
            ParsedRun::parse(&run("2026-01-15T06:00:00Z", "failed", 2)).unwrap(),
            ParsedRun {
                is_backfill: true,
                ..ParsedRun::parse(&run("2026-01-15T06:00:00Z", "success", 1)).unwrap()
            },
        ];
        let counts = run_counts(&runs);
        assert_eq!(counts.success, 2);
        assert_eq!(counts.failed, 2);
        assert_eq!(counts.backfill, 1);
        assert_eq!(counts.total, 4);
    }

    #[test]
    fn the_failed_view_only_looks_at_failed_runs() {
        let runs = vec![run("2026-01-15T06:00:00Z", "success", 3)];
        let scale = build_scale(&runs, Granularity::Daily, ViewMode::Failed, chrono_tz::UTC);
        assert_eq!(scale, Scale::Empty);
        let counts = RunCounts {
            success: 3,
            total: 3,
            ..RunCounts::default()
        };
        assert_eq!(scale.color(&counts, ViewMode::Failed), CellColor::Empty);
        assert_eq!(
            scale.color(&counts, ViewMode::Total),
            CellColor::Empty,
            "an empty scale stays empty"
        );
    }

    #[test]
    fn a_single_bucket_uses_the_single_value_scale() {
        let runs = vec![run("2026-01-15T06:00:00Z", "success", 2)];
        let scale = build_scale(&runs, Granularity::Daily, ViewMode::Total, chrono_tz::UTC);
        assert_eq!(
            scale,
            Scale::Single {
                color: TOTAL_SCHEME[2],
                max: 2
            }
        );
    }

    #[test]
    fn a_range_of_counts_builds_deduped_quarter_thresholds() {
        let runs = vec![
            run("2026-01-01T06:00:00Z", "success", 5),
            run("2026-01-02T06:00:00Z", "success", 6),
            run("2026-01-03T06:00:00Z", "success", 7),
            run("2026-01-04T06:00:00Z", "success", 8),
            run("2026-01-05T06:00:00Z", "success", 9),
        ];
        let scale = build_scale(&runs, Granularity::Daily, ViewMode::Total, chrono_tz::UTC);
        assert_eq!(
            scale,
            Scale::Gradient {
                thresholds: vec![0, 6, 7, 8, 9]
            }
        );
    }

    #[test]
    fn pending_and_actual_runs_split_the_cell() {
        let counts = RunCounts {
            success: 2,
            planned: 2,
            total: 4,
            ..RunCounts::default()
        };
        let scale = Scale::Gradient {
            thresholds: vec![0, 1, 2],
        };
        assert_eq!(
            scale.color(&counts, ViewMode::Total),
            CellColor::Mixed("green-2", "planned")
        );
        let pending_only = RunCounts {
            planned: 1,
            total: 1,
            ..RunCounts::default()
        };
        assert_eq!(scale.color(&pending_only, ViewMode::Total), PLANNED_COLOR);
    }

    #[test]
    fn the_legend_labels_follow_the_thresholds() {
        let scale = Scale::Gradient {
            thresholds: vec![0, 2, 3, 5],
        };
        let labels: Vec<String> = scale
            .legend(ViewMode::Total)
            .into_iter()
            .map(|(_, label)| label)
            .collect();
        assert_eq!(labels, ["0", "2", "3-4", "5+"]);
    }

    #[test]
    fn the_daily_weeks_are_whole_weeks_around_the_year() {
        let year = 2026;
        let start = NaiveDate::from_ymd_opt(year, 1, 1)
            .map(|date| date - chrono::Days::new(date.weekday().num_days_from_sunday() as u64))
            .unwrap();
        let end = last_day_of_month(year, 12).unwrap();
        let end = end + chrono::Days::new((6 - end.weekday().num_days_from_sunday() as u64) % 7);
        let days = (end - start).num_days() + 1;
        assert_eq!(days % 7, 0);
        assert_eq!(start.weekday().num_days_from_sunday(), 0);
        assert_eq!(end.weekday().num_days_from_sunday(), 6);
    }
}
