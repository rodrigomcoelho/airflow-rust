//! Port of Airflow's built-in timetables and the scheduling arithmetic behind them.
//!
//! Reference: `airflow/timetables/{base,interval,trigger,simple,assets,events,_cron,_delta}.py`;
//! serialization: `serialization/{encoders,decoders}.py`; timezone helpers:
//! `shared/timezones/src/airflow_shared/timezones/timezone.py` (`make_aware`, `make_naive`).
//!
//! Two reference quirks drive the shape of this file:
//!
//! * `next_dagrun_info` reads the wall clock through `utcnow()` internally (`catchup=False`,
//!   `_skip_to_latest`, `@once` without a start date, continuous). Here the clock is an explicit
//!   `now` argument, so every path is reproducible.
//! * croniter steps on naive wall-clock time and Airflow re-localizes afterwards, including a
//!   fold-hour workaround for schedules that cover every hour. [`CronSchedule`] reproduces that
//!   with croner on naive timestamps and `chrono-tz` localizations.

use std::fmt;

use chrono::{
    DateTime, Datelike, Duration, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, Offset,
    TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;
use serde_json::Value;

/// How far the fold search looks back for a fold twin (`_cron.py:_MAX_DST_SHIFT`).
const MAX_DST_SHIFT: Duration = Duration::hours(2);

/// Guards against a cron expression that never advances (croner stops at year 5000 first).
const MAX_FOLD_STEPS: usize = 100_000;
const MAX_FOLD_TICKS: usize = 10_000;

/// One scheduled Dag run, as `DagRunInfo` builds it.
///
/// Time-based schedules carry `logical_date` and a data interval; a partition timetable
/// (`CronPartitionTimetable`) carries only `run_after`, `partition_key` and `partition_date`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunInfo {
    pub logical_date: Option<DateTime<Utc>>,
    pub data_interval_start: Option<DateTime<Utc>>,
    pub data_interval_end: Option<DateTime<Utc>>,
    pub run_after: DateTime<Utc>,
    pub partition_key: Option<String>,
    pub partition_date: Option<DateTime<Utc>>,
}

impl RunInfo {
    fn exact(at: DateTime<Utc>) -> Self {
        Self {
            logical_date: Some(at),
            data_interval_start: Some(at),
            data_interval_end: Some(at),
            run_after: at,
            partition_key: None,
            partition_date: None,
        }
    }

    fn interval(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        Self {
            logical_date: Some(start),
            data_interval_start: Some(start),
            data_interval_end: Some(end),
            run_after: end,
            partition_key: None,
            partition_date: None,
        }
    }

    fn partition(
        run_after: DateTime<Utc>,
        partition_date: DateTime<Utc>,
        partition_key: String,
    ) -> Self {
        Self {
            logical_date: None,
            data_interval_start: None,
            data_interval_end: None,
            run_after,
            partition_key: Some(partition_key),
            partition_date: Some(partition_date),
        }
    }

    /// The data interval, when this run has one (`get_run_data_interval` returns `None` for a
    /// partitioned run).
    pub fn data_interval(&self) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        Some((self.data_interval_start?, self.data_interval_end?))
    }
}

/// `TimeRestriction`: `earliest`/`latest` are inclusive; `catchup=false` also forbids runs before
/// the current time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRestriction {
    pub earliest: Option<DateTime<Utc>>,
    pub latest: Option<DateTime<Utc>>,
    pub catchup: bool,
}

/// Failure to decode or schedule. Every public entry point returns this instead of panicking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimetableError {
    /// A serialized type outside the seven core timetables (asset/partition/custom plugins), or a
    /// serialized field shape this port does not implement (e.g. `relativedelta`).
    Unsupported(String),
    /// Malformed serialized data, an invalid cron expression, or a schedule that cannot advance.
    Invalid(String),
    /// A partition key the timetable's own key format rejects (`InvalidPartitionKeyError`).
    InvalidPartitionKey(String),
}

impl fmt::Display for TimetableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(message) => write!(f, "unsupported timetable: {message}"),
            Self::Invalid(message) => write!(f, "invalid timetable: {message}"),
            Self::InvalidPartitionKey(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for TimetableError {}

/// A fixed delta (`datetime.timedelta`). `dateutil.relativedelta` (`{"years": …}`-shaped
/// serialized values) is not ported and answers [`TimetableError::Unsupported`].
pub type Delta = Duration;

/// `run_immediately` is `bool | timedelta`; a timedelta is serialized as float seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunImmediately {
    True,
    False,
    After(Duration),
}

/// `CronMixin`: the expanded expression, its timezone and the croniter-compatible stepper.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    expression: String,
    timezone: String,
    tz: TzSpec,
    cron: croner::Cron,
    covers_every_hour: bool,
}

impl CronSchedule {
    /// The expression after `cron_presets` expansion (what `CronMixin._expression` holds).
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// `make_aware` of a wall-clock reading in this schedule's timezone.
    pub fn localize_partition(
        &self,
        naive: NaiveDateTime,
    ) -> Result<DateTime<Utc>, TimetableError> {
        self.tz.make_aware(naive)
    }

    /// The serialized timezone name (or offset in seconds rendered as text).
    pub fn timezone(&self) -> &str {
        &self.timezone
    }

    /// Format an instant in this schedule's timezone (`CronPartitionTimetable._format_key`).
    fn format_in_timezone(&self, instant: DateTime<Utc>, format: &str) -> String {
        match self.tz {
            TzSpec::Named(tz) => instant.with_timezone(&tz).format(format).to_string(),
            TzSpec::Fixed(offset) => instant.with_timezone(&offset).format(format).to_string(),
        }
    }

    fn new(expression: &str, timezone: &Value) -> Result<Self, TimetableError> {
        let tz = TzSpec::decode(timezone)?;
        let expanded = expand_preset(expression);
        let normalized = normalize_wrap_ranges(&expanded);
        let field_count = expanded.split_whitespace().count();
        if field_count != 5 {
            return Err(TimetableError::Invalid(format!(
                "cron expression {expanded:?} has {field_count} fields; Airflow's croniter path is \
                 ported with five fields only (seconds are not enabled in croner)"
            )));
        }
        // `sloppy_ranges`: Airflow's croniter accepts `5/15` (start 5, step 15); croner 5 rejects
        // it by default. Keep the croner 2.x parsing Airflow parity was written against.
        let cron = croner::parser::CronParser::builder()
            .sloppy_ranges(true)
            .build()
            .parse(&normalized)
            .map_err(|error| {
                TimetableError::Invalid(format!("invalid cron {expanded:?}: {error}"))
            })?;
        // croniter normalizes a field to ["*"] when it covers its whole range
        // (`croniter.py:_expand`), and `_covers_every_hour` tests `expanded[1] == ["*"]`.
        // croner's `is_bit_set` takes the per-value bit flag; ALL_BIT is 1.
        let covers_every_hour =
            (0..24u16).all(|hour| matches!(cron.pattern.hours.is_bit_set(hour, 1), Ok(true)));
        let timezone_name = timezone_name(timezone);
        Ok(Self {
            expression: expanded,
            timezone: timezone_name,
            tz,
            cron,
            covers_every_hour,
        })
    }

    /// `_get_next`: first schedule strictly after `current`, DST-corrected.
    fn get_next(&self, current: DateTime<Utc>) -> Result<DateTime<Utc>, TimetableError> {
        let naive = self.tz.wall_clock(current);
        let mut scheduled = self.next_naive(naive)?;
        if !self.covers_every_hour {
            return self.tz.make_aware(scheduled);
        }
        if let Some(exact) = self.localize_if_unambiguous(naive, scheduled) {
            return Ok(exact);
        }
        let mut candidates: Vec<DateTime<Utc>> = self
            .localized_ticks_within_limit(naive, true)?
            .into_iter()
            .filter(|candidate| *candidate > current)
            .collect();
        for _ in 0..MAX_FOLD_STEPS {
            let forward: Vec<DateTime<Utc>> = self
                .tz
                .localize_all_folds(scheduled)
                .into_iter()
                .filter(|candidate| *candidate > current)
                .collect();
            if !forward.is_empty() {
                candidates.extend(forward);
                return candidates.into_iter().min().ok_or_else(|| {
                    TimetableError::Invalid("cron fold search produced no candidate".into())
                });
            }
            scheduled = self.next_naive(scheduled)?;
        }
        Err(TimetableError::Invalid(
            "cron expression did not advance past the current time".into(),
        ))
    }

    /// `_get_prev`: first schedule strictly before `current`, DST-corrected.
    fn get_prev(&self, current: DateTime<Utc>) -> Result<DateTime<Utc>, TimetableError> {
        let naive = self.tz.wall_clock(current);
        let mut scheduled = self.prev_naive(naive)?;
        if !self.covers_every_hour {
            let mut prev = self.tz.make_aware(scheduled)?;
            // make_aware can map a tick inside a gap forward onto `current` or later.
            for _ in 0..MAX_FOLD_STEPS {
                if prev < current {
                    return Ok(prev);
                }
                scheduled = self.prev_naive(scheduled)?;
                prev = self.tz.make_aware(scheduled)?;
            }
            return Err(TimetableError::Invalid(
                "cron expression did not move before the current time".into(),
            ));
        }
        if let Some(exact) = self.localize_if_unambiguous(naive, scheduled) {
            return Ok(exact);
        }
        let mut candidates: Vec<DateTime<Utc>> = self
            .localized_ticks_within_limit(naive, false)?
            .into_iter()
            .filter(|candidate| *candidate < current)
            .collect();
        for _ in 0..MAX_FOLD_STEPS {
            let backward: Vec<DateTime<Utc>> = self
                .tz
                .localize_all_folds(scheduled)
                .into_iter()
                .filter(|candidate| *candidate < current)
                .collect();
            if !backward.is_empty() {
                candidates.extend(backward);
                return candidates.into_iter().max().ok_or_else(|| {
                    TimetableError::Invalid("cron fold search produced no candidate".into())
                });
            }
            scheduled = self.prev_naive(scheduled)?;
        }
        Err(TimetableError::Invalid(
            "cron expression did not move before the current time".into(),
        ))
    }

    fn next_naive(&self, from: NaiveDateTime) -> Result<NaiveDateTime, TimetableError> {
        self.cron
            .find_next_occurrence(&Utc.from_utc_datetime(&from), false)
            .map(|next| next.naive_utc())
            .map_err(|error| TimetableError::Invalid(format!("cron has no next run: {error}")))
    }

    fn prev_naive(&self, from: NaiveDateTime) -> Result<NaiveDateTime, TimetableError> {
        // croner 2.x exposes only forward iteration. Walk the parsed bitfields backwards on the
        // wall clock, jumping whole months/days/hours so a yearly schedule stays cheap.
        let mut candidate = from
            .with_second(0)
            .and_then(|value| value.with_nanosecond(0))
            .ok_or_else(|| TimetableError::Invalid("cron start time is out of range".into()))?;
        if candidate >= from {
            candidate = candidate
                .checked_sub_signed(Duration::minutes(1))
                .ok_or_else(|| TimetableError::Invalid("cron has no previous run".into()))?;
        }
        for _ in 0..MAX_FOLD_STEPS {
            let month = candidate.month();
            let hour = candidate.hour();
            let minute = candidate.minute();
            if !self.cron.pattern.month_match(month).map_err(cron_error)? {
                candidate = first_of_month(candidate)?
                    .checked_sub_signed(Duration::minutes(1))
                    .ok_or_else(|| TimetableError::Invalid("cron has no previous run".into()))?;
                continue;
            }
            if !self
                .cron
                .pattern
                .day_match(
                    candidate.year(),
                    month,
                    candidate.day(),
                    croner::time::Weekday::from_days_from_sunday(
                        candidate.weekday().num_days_from_sunday(),
                    ),
                )
                .map_err(cron_error)?
            {
                candidate = candidate
                    .date()
                    .pred_opt()
                    .ok_or_else(|| TimetableError::Invalid("cron has no previous run".into()))?
                    .and_hms_opt(23, 59, 0)
                    .ok_or_else(|| TimetableError::Invalid("invalid previous day".into()))?;
                continue;
            }
            if !self.cron.pattern.hour_match(hour).map_err(cron_error)? {
                candidate = candidate
                    .checked_sub_signed(Duration::minutes(1))
                    .ok_or_else(|| TimetableError::Invalid("cron has no previous run".into()))?;
                continue;
            }
            if !self.cron.pattern.minute_match(minute).map_err(cron_error)? {
                candidate = candidate
                    .checked_sub_signed(Duration::minutes(1))
                    .ok_or_else(|| TimetableError::Invalid("cron has no previous run".into()))?;
                continue;
            }
            if !self.cron.pattern.second_match(0).map_err(cron_error)? {
                return Err(TimetableError::Invalid(
                    "cron seconds are not supported by the five-field port".into(),
                ));
            }
            return Ok(candidate);
        }
        Err(TimetableError::Invalid(
            "cron expression did not move before the current time".into(),
        ))
    }

    /// `_localize_if_unambiguous`: `Some` only when neither the current wall clock nor the
    /// scheduled wall clock sits in a fold or gap.
    fn localize_if_unambiguous(
        &self,
        naive: NaiveDateTime,
        scheduled: NaiveDateTime,
    ) -> Option<DateTime<Utc>> {
        if self.tz.localize_all_folds(naive).len() != 1 {
            return None;
        }
        let localized = self.tz.localize_all_folds(scheduled);
        if localized.len() == 1 {
            localized.into_iter().next()
        } else {
            None
        }
    }

    /// `_localized_ticks_within_limit`: every cron tick within two wall-clock hours on one side
    /// of `naive` (that side's bound included), localized with all fold twins.
    fn localized_ticks_within_limit(
        &self,
        naive: NaiveDateTime,
        before: bool,
    ) -> Result<Vec<DateTime<Utc>>, TimetableError> {
        let nudge = Duration::microseconds(1);
        let mut tick = if before {
            self.prev_naive(naive + nudge)?
        } else {
            self.next_naive(naive - nudge)?
        };
        let mut localized = Vec::new();
        for _ in 0..MAX_FOLD_TICKS {
            let diff = tick.signed_duration_since(naive);
            if diff > MAX_DST_SHIFT || diff < -MAX_DST_SHIFT {
                return Ok(localized);
            }
            localized.extend(self.tz.localize_all_folds(tick));
            tick = if before {
                self.prev_naive(tick)?
            } else {
                self.next_naive(tick)?
            };
        }
        Err(TimetableError::Invalid(
            "cron fold search did not leave the two-hour window".into(),
        ))
    }

    /// `_align_to_next`: `current + interval`, or `current` when it is already on a boundary.
    fn align_to_next(&self, current: DateTime<Utc>) -> Result<DateTime<Utc>, TimetableError> {
        let next = self.get_next(current)?;
        if self.get_prev(next)? == current {
            Ok(current)
        } else {
            Ok(next)
        }
    }

    /// `_align_to_prev`: `current - interval`, or `current` when it is already on a boundary.
    fn align_to_prev(&self, current: DateTime<Utc>) -> Result<DateTime<Utc>, TimetableError> {
        let prev = self.get_prev(current)?;
        if self.get_next(prev)? == current {
            Ok(current)
        } else {
            Ok(prev)
        }
    }
}

/// `CronTriggerTimetable` / `CronDataIntervalTimetable`.
#[derive(Debug, Clone)]
pub struct CronTimetable {
    schedule: CronSchedule,
    /// Data interval length (`_interval`); zero for data-interval timetables, which carry the
    /// interval in the cron grid instead.
    interval: Delta,
    run_immediately: RunImmediately,
}

impl CronTimetable {
    /// The cron expression, timezone and stepper.
    pub fn schedule(&self) -> &CronSchedule {
        &self.schedule
    }

    /// The fixed data interval length; zero for `CronDataIntervalTimetable`.
    pub fn interval(&self) -> Delta {
        self.interval
    }

    /// `run_immediately` as decoded: a flag, or a timedelta serialized as float seconds.
    pub fn run_immediately(&self) -> RunImmediately {
        self.run_immediately
    }
}

/// `DeltaTriggerTimetable` / `DeltaDataIntervalTimetable`.
#[derive(Debug, Clone, Copy)]
pub struct DeltaTimetable {
    delta: Delta,
    /// Data interval length for the trigger variant.
    interval: Delta,
}

/// The built-in Airflow 3.4.1 timetables.
#[derive(Debug, Clone)]
pub enum Timetable {
    /// `schedule=None`: never schedules. `partitioned_at_runtime` is
    /// `PartitionedAtRuntime`, a `NullTimetable` that defers partition selection to runtime.
    Null { partitioned_at_runtime: bool },
    /// Asset-triggered / partitioned-asset timetables: no time-based next run, but still
    /// `can_be_scheduled` in the protocol. `partitioned` keeps the partition flag.
    Never { partitioned: bool },
    /// `schedule="@once"`: one exact run at the start date (or at `now` without one).
    Once,
    /// `schedule="@continuous"`: one run at a time, as often as the scheduler asks.
    Continuous,
    /// `schedule=<cron>` with runs at the cron tick and a fixed data interval.
    CronTrigger { timetable: CronTimetable },
    /// `schedule=<cron>` where the cron tick bounds the data interval.
    CronDataInterval { timetable: CronTimetable },
    /// `schedule=<cron>` with partition keys formatted from an offset cron tick.
    CronPartition {
        timetable: CronTimetable,
        run_offset: i64,
        key_format: String,
    },
    /// `schedule=<timedelta>` with runs every `delta` and a fixed data interval.
    DeltaTrigger { timetable: DeltaTimetable },
    /// `schedule=<timedelta>` where `delta` is the data interval.
    DeltaDataInterval { timetable: DeltaTimetable },
    /// Several cron expressions; the earliest due trigger wins.
    MultipleCron { timetables: Vec<CronTimetable> },
    /// Fixed list of event instants (`EventsTimetable`).
    Events {
        event_dates: Vec<DateTime<Utc>>,
        restrict_to_events: bool,
    },
    /// `AssetOrTimeSchedule` / `AssetAndTimeSchedule`: delegate to the wrapped timetable.
    Wrapper(Box<Timetable>),
}

impl Timetable {
    /// The data interval of a manual run at `at`. `None` for a plugin timetable: only its own
    /// Python code can infer it.
    pub fn manual_data_interval(
        value: &Value,
        at: DateTime<Utc>,
    ) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        match from_serialized(value) {
            Ok(timetable) => Some(timetable.infer_manual_data_interval(at)),
            Err(TimetableError::Unsupported(_)) => None,
            Err(_) => Some((at, at)),
        }
    }

    /// Decode the `{"__type", "__var"}` value stored for a Dag's timetable.
    pub fn from_serialized(value: &Value) -> Result<Self, TimetableError> {
        from_serialized(value)
    }

    /// `Dag.next_dagrun_info` -> `Timetable.next_dagrun_info_v2`: the call the dag-processor
    /// makes. Only `CronPartitionTimetable` overrides v2; every other built-in delegates to its
    /// classic `next_dagrun_info` with the previous run's data interval.
    pub fn next_dagrun_info(
        &self,
        last: Option<&RunInfo>,
        now: DateTime<Utc>,
        restriction: &TimeRestriction,
    ) -> Result<Option<RunInfo>, TimetableError> {
        match self {
            Self::CronPartition {
                timetable,
                run_offset,
                key_format,
            } => cron_partition_next(timetable, *run_offset, key_format, last, now, restriction),
            Self::Wrapper(inner) => {
                inner.next_classic(last.and_then(RunInfo::data_interval), now, restriction)
            }
            _ => self.next_classic(last.and_then(RunInfo::data_interval), now, restriction),
        }
    }

    /// The classic `next_dagrun_info`: `last` is the previous run, only its data interval is used.
    pub fn next_run_info(
        &self,
        last: Option<&RunInfo>,
        now: DateTime<Utc>,
        restriction: &TimeRestriction,
    ) -> Result<Option<RunInfo>, TimetableError> {
        self.next_classic(last.and_then(RunInfo::data_interval), now, restriction)
    }

    fn next_classic(
        &self,
        last_interval: Option<(DateTime<Utc>, DateTime<Utc>)>,
        now: DateTime<Utc>,
        restriction: &TimeRestriction,
    ) -> Result<Option<RunInfo>, TimetableError> {
        match self {
            Self::Null { .. } | Self::Never { .. } => Ok(None),
            Self::Once => Ok(once_next(last_interval, now, restriction)),
            Self::Continuous => continuous_next(last_interval, now, restriction),
            Self::CronTrigger { timetable } => {
                trigger_next(timetable, last_interval, now, restriction)
            }
            Self::CronPartition { timetable, .. } => {
                trigger_next(timetable, last_interval, now, restriction)
            }
            Self::CronDataInterval { timetable } => {
                data_interval_next(timetable, last_interval, now, restriction)
            }
            Self::DeltaTrigger { timetable } => {
                delta_trigger_next(timetable, last_interval, now, restriction)
            }
            Self::DeltaDataInterval { timetable } => {
                delta_data_interval_next(timetable, last_interval, now, restriction)
            }
            Self::MultipleCron { timetables } => {
                multiple_cron_next(timetables, last_interval, now, restriction)
            }
            Self::Events {
                event_dates,
                restrict_to_events: _,
            } => events_next(event_dates, last_interval, now, restriction),
            Self::Wrapper(inner) => inner.next_classic(last_interval, now, restriction),
        }
    }

    /// `localize_partition_datetime` (`timetables/base.py:315-330`): re-interpret the wall-clock
    /// reading of *value* in the timetable's own timezone (the base is a UTC pass-through).
    pub fn localize_partition_datetime(&self, value: DateTime<Utc>) -> DateTime<Utc> {
        match self {
            Self::CronTrigger { timetable }
            | Self::CronDataInterval { timetable }
            | Self::CronPartition { timetable, .. } => timetable
                .schedule()
                .localize_partition(value.naive_utc())
                .unwrap_or(value),
            _ => value,
        }
    }

    /// `localize_partition_datetime` for a pydantic `datetime` field: Cron timetables re-interpret
    /// the wall-clock fields (`dt.replace(tzinfo=None)`) in the timetable timezone; the base
    /// implementation keeps the instant (naive values are UTC).
    pub fn localize_partition_wall(
        &self,
        wall: chrono::NaiveDateTime,
        instant: DateTime<Utc>,
    ) -> DateTime<Utc> {
        match self {
            Self::CronTrigger { timetable }
            | Self::CronDataInterval { timetable }
            | Self::CronPartition { timetable, .. } => timetable
                .schedule()
                .localize_partition(wall)
                .unwrap_or(instant),
            _ => instant,
        }
    }

    /// `Timetable.periodic`: whether the timetable can enumerate runs for a backfill.
    pub fn periodic(&self) -> bool {
        match self {
            Self::Null { .. } | Self::Never { .. } | Self::Once | Self::Continuous => false,
            Self::Wrapper(inner) => inner.periodic(),
            _ => true,
        }
    }

    /// `Timetable.partitioned`: whether scheduling is keyed by partitions.
    pub fn partitioned(&self) -> bool {
        match self {
            Self::CronPartition { .. } => true,
            Self::Never { partitioned } => *partitioned,
            _ => false,
        }
    }

    /// `Timetable.partitioned_at_runtime`: partition selection is deferred to task runtime
    /// (`PartitionedAtRuntime`).
    pub fn partitioned_at_runtime(&self) -> bool {
        matches!(
            self,
            Self::Null {
                partitioned_at_runtime: true
            }
        )
    }

    /// `Timetable.resolve_partition_date` (`timetables/base.py:332-369`): decode a partition key
    /// into the period-start instant it names, or `None` when the timetable has no temporal
    /// meaning for it. Only `CronPartitionTimetable` has a key format to decode here; partitioned
    /// asset timetables need their partition mappers and custom timetables are user code.
    pub fn resolve_partition_date(
        &self,
        partition_key: Option<&str>,
    ) -> Result<Option<DateTime<Utc>>, TimetableError> {
        let Some(partition_key) = partition_key else {
            return Ok(None);
        };
        if !self.partitioned() || self.partitioned_at_runtime() {
            return Ok(None);
        }
        match self {
            Self::CronPartition {
                timetable,
                key_format,
                ..
            } => match crate::strptime::parse_key(partition_key, key_format) {
                Ok(Some(naive)) => Ok(Some(timetable.schedule().localize_partition(naive)?)),
                Ok(None) => Err(TimetableError::InvalidPartitionKey(format!(
                    "Partition key '{partition_key}' does not match the timetable's \
                     key_format '{key_format}': time data '{partition_key}' does not \
                     match format '{key_format}'"
                ))),
                // 3.4.1's full strptime knows it; this port does not, so it is not a bad key.
                Err(crate::strptime::ParseError::Unsupported(message)) => {
                    Err(TimetableError::Unsupported(message))
                }
                Err(error) => Err(TimetableError::Invalid(error.to_string())),
            },
            _ => Ok(None),
        }
    }

    /// `Dag.iter_dagrun_infos_between`: every run in `[earliest, latest]`, oldest first
    /// (`serialization/definitions/dag.py:505-560`). Partitioned timetables iterate the partition
    /// axis directly (`CronPartitionTimetable.iter_partition_dagrun_infos`), and the classic loop
    /// keeps the runs produced before a timetable error, as the reference does.
    pub fn run_infos_between(
        &self,
        earliest: DateTime<Utc>,
        latest: DateTime<Utc>,
    ) -> Result<Vec<RunInfo>, TimetableError> {
        if !self.periodic() {
            return Ok(Vec::new());
        }
        if let Self::CronPartition {
            timetable,
            key_format,
            ..
        } = self
        {
            let mut current = timetable
                .schedule
                .align_to_next(self.localize_partition_datetime(earliest))?;
            let latest = self.localize_partition_datetime(latest);
            let mut infos = Vec::new();
            while current <= latest {
                infos.push(RunInfo::partition(
                    current,
                    current,
                    timetable.schedule.format_in_timezone(current, key_format),
                ));
                current = timetable.schedule.get_next(current)?;
            }
            return Ok(infos);
        }
        let restriction = TimeRestriction {
            earliest: Some(earliest),
            latest: Some(latest),
            catchup: true,
        };
        let now = Utc::now();
        let mut infos = Vec::new();
        let mut last: Option<RunInfo> = None;
        while let Ok(Some(info)) = self.next_run_info(last.as_ref(), now, &restriction) {
            infos.push(info.clone());
            last = Some(info);
        }
        Ok(infos)
    }

    /// `infer_manual_data_interval`: the interval a manually triggered run covers.
    ///
    /// The argument is Airflow's `run_after` (the trigger time, or the logical date for an exact
    /// timetable).
    pub fn infer_manual_data_interval(
        &self,
        logical_date: DateTime<Utc>,
    ) -> (DateTime<Utc>, DateTime<Utc>) {
        match self {
            Self::Null { .. }
            | Self::Never { .. }
            | Self::Once
            | Self::Continuous
            | Self::CronPartition { .. } => (logical_date, logical_date),
            Self::CronTrigger { timetable } => (
                sub_delta(logical_date, timetable.interval).unwrap_or(logical_date),
                logical_date,
            ),
            Self::DeltaTrigger { timetable } => (
                sub_delta(logical_date, timetable.interval).unwrap_or(logical_date),
                logical_date,
            ),
            Self::CronDataInterval { timetable } => {
                let end = timetable
                    .schedule
                    .align_to_prev(logical_date)
                    .unwrap_or(logical_date);
                let start = timetable.schedule.get_prev(end).unwrap_or(end);
                (start, end)
            }
            Self::DeltaDataInterval { timetable } => (
                sub_delta(logical_date, timetable.delta).unwrap_or(logical_date),
                logical_date,
            ),
            Self::MultipleCron { timetables } => {
                let mut intervals = timetables
                    .iter()
                    .map(|timetable| {
                        (
                            sub_delta(logical_date, timetable.interval).unwrap_or(logical_date),
                            logical_date,
                        )
                    })
                    .collect::<Vec<_>>();
                intervals.sort_by_key(|(start, _)| *start);
                intervals
                    .into_iter()
                    .next()
                    .unwrap_or((logical_date, logical_date))
            }
            Self::Events {
                event_dates,
                restrict_to_events,
            } => events_manual_interval(event_dates, *restrict_to_events, logical_date),
            Self::Wrapper(inner) => inner.infer_manual_data_interval(logical_date),
        }
    }

    /// `Timetable.can_be_scheduled`: whether the scheduler may create runs without an external
    /// trigger. Only `NullTimetable` answers false among the core timetables.
    pub fn generates_runs(&self) -> bool {
        match self {
            Self::Null { .. } => false,
            Self::Wrapper(inner) => inner.generates_runs(),
            _ => true,
        }
    }

    /// `Timetable.periodic`: false for the trivial timetables (`Null`, `@once`, `@continuous`).
    pub fn is_periodic(&self) -> bool {
        self.periodic()
    }
}

/// Decode the `{"__type", "__var"}` timetable value. Unknown types (custom/plugin timetables or
/// an unrecognized future class) are `Unsupported`, not errors.
pub fn from_serialized(value: &Value) -> Result<Timetable, TimetableError> {
    let object = value
        .as_object()
        .ok_or_else(|| TimetableError::Invalid("timetable must be a JSON object".into()))?;
    let type_name = object
        .get("__type")
        .and_then(Value::as_str)
        .ok_or_else(|| TimetableError::Invalid("timetable is missing __type".into()))?;
    // The Task SDK serializes its timetable classes under its own definition module; Core
    // decodes them through `coerce_to_core_timetable` into the same shapes.
    let canonical = match type_name.strip_prefix("airflow.sdk.definitions.timetables.") {
        Some(rest) => format!("airflow.timetables.{rest}"),
        None => type_name.to_owned(),
    };
    let type_name = canonical.as_str();
    let var = object
        .get("__var")
        .cloned()
        .unwrap_or(Value::Object(Default::default()));

    match type_name {
        "airflow.timetables.simple.NullTimetable" => Ok(Timetable::Null {
            partitioned_at_runtime: false,
        }),
        "airflow.timetables.simple.PartitionedAtRuntime" => Ok(Timetable::Null {
            partitioned_at_runtime: true,
        }),
        "airflow.timetables.simple.AssetTriggeredTimetable" => {
            Ok(Timetable::Never { partitioned: false })
        }
        "airflow.timetables.simple.PartitionedAssetTimetable" => {
            Ok(Timetable::Never { partitioned: true })
        }
        "airflow.timetables.simple.OnceTimetable" => Ok(Timetable::Once),
        "airflow.timetables.simple.ContinuousTimetable" => Ok(Timetable::Continuous),
        "airflow.timetables.trigger.CronTriggerTimetable" => {
            let var = var_object(&var, type_name)?;
            Ok(Timetable::CronTrigger {
                timetable: CronTimetable {
                    schedule: CronSchedule::new(
                        required_str(var, "expression", type_name)?,
                        required(var, "timezone", type_name)?,
                    )?,
                    interval: decode_interval(required(var, "interval", type_name)?, "interval")?,
                    run_immediately: decode_run_immediately(var.get("run_immediately")),
                },
            })
        }
        "airflow.timetables.interval.CronDataIntervalTimetable" => {
            let var = var_object(&var, type_name)?;
            Ok(Timetable::CronDataInterval {
                timetable: CronTimetable {
                    schedule: CronSchedule::new(
                        required_str(var, "expression", type_name)?,
                        required(var, "timezone", type_name)?,
                    )?,
                    interval: Duration::zero(),
                    run_immediately: RunImmediately::False,
                },
            })
        }
        "airflow.timetables.trigger.CronPartitionTimetable" => {
            let var = var_object(&var, type_name)?;
            let run_offset = match var.get("run_offset") {
                None | Some(Value::Null) => 0,
                Some(value) => value.as_i64().unwrap_or(0),
            };
            Ok(Timetable::CronPartition {
                timetable: CronTimetable {
                    schedule: CronSchedule::new(
                        required_str(var, "expression", type_name)?,
                        required(var, "timezone", type_name)?,
                    )?,
                    interval: Duration::zero(),
                    run_immediately: decode_run_immediately(var.get("run_immediately")),
                },
                run_offset,
                key_format: required_str(var, "key_format", type_name)?.to_owned(),
            })
        }
        "airflow.timetables.trigger.DeltaTriggerTimetable" => {
            let var = var_object(&var, type_name)?;
            Ok(Timetable::DeltaTrigger {
                timetable: DeltaTimetable {
                    delta: decode_interval(required(var, "delta", type_name)?, "delta")?,
                    interval: decode_interval(required(var, "interval", type_name)?, "interval")?,
                },
            })
        }
        "airflow.timetables.interval.DeltaDataIntervalTimetable" => {
            let var = var_object(&var, type_name)?;
            Ok(Timetable::DeltaDataInterval {
                timetable: DeltaTimetable {
                    delta: decode_interval(required(var, "delta", type_name)?, "delta")?,
                    interval: Duration::zero(),
                },
            })
        }
        "airflow.timetables.trigger.MultipleCronTriggerTimetable" => {
            let var = var_object(&var, type_name)?;
            let expressions = var
                .get("expressions")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    TimetableError::Invalid(format!("{type_name} is missing expressions"))
                })?;
            if expressions.is_empty() {
                return Err(TimetableError::Invalid(
                    "MultipleCronTriggerTimetable has no expressions".into(),
                ));
            }
            let timezone = required(var, "timezone", type_name)?;
            let interval = decode_interval(required(var, "interval", type_name)?, "interval")?;
            let run_immediately = decode_run_immediately(var.get("run_immediately"));
            let mut timetables = Vec::with_capacity(expressions.len());
            for expression in expressions {
                let expression = expression.as_str().ok_or_else(|| {
                    TimetableError::Invalid(format!("{type_name}.expressions must be strings"))
                })?;
                timetables.push(CronTimetable {
                    schedule: CronSchedule::new(expression, timezone)?,
                    interval,
                    run_immediately,
                });
            }
            Ok(Timetable::MultipleCron { timetables })
        }
        "airflow.timetables.events.EventsTimetable" => {
            let var = var_object(&var, type_name)?;
            let dates = var
                .get("event_dates")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    TimetableError::Invalid(format!("{type_name} is missing event_dates"))
                })?;
            let mut event_dates = Vec::with_capacity(dates.len());
            for date in dates {
                let text = date.as_str().ok_or_else(|| {
                    TimetableError::Invalid(format!("{type_name}.event_dates must be strings"))
                })?;
                event_dates.push(parse_event_date(text)?);
            }
            Ok(Timetable::Events {
                event_dates,
                restrict_to_events: var
                    .get("restrict_to_events")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            })
        }
        "airflow.timetables.assets.AssetOrTimeSchedule"
        | "airflow.timetables.assets.AssetAndTimeSchedule" => {
            let var = var_object(&var, type_name)?;
            let inner = from_serialized(required(var, "timetable", type_name)?)?;
            Ok(Timetable::Wrapper(Box::new(inner)))
        }
        other => Err(TimetableError::Unsupported(format!(
            "{other} is a custom/plugin timetable; only Airflow's built-in timetables are ported"
        ))),
    }
}

fn cron_partition_next(
    timetable: &CronTimetable,
    run_offset: i64,
    key_format: &str,
    last: Option<&RunInfo>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let schedule = &timetable.schedule;
    let next_start = if restriction.catchup {
        match last {
            Some(last) => schedule.get_next(last.run_after)?,
            None => match restriction.earliest {
                Some(earliest) => schedule.align_to_next(earliest)?,
                None => calc_first_run(timetable, now)?,
            },
        }
    } else {
        let mut candidates = vec![schedule.align_to_prev(now)?];
        match last {
            Some(last) => candidates.push(schedule.get_next(last.run_after)?),
            None if restriction.earliest.is_none() => {
                candidates.push(calc_first_run(timetable, now)?)
            }
            None => {}
        }
        if let Some(earliest) = restriction.earliest {
            candidates.push(schedule.align_to_next(earliest)?);
        }
        candidates
            .into_iter()
            .max()
            .ok_or_else(|| TimetableError::Invalid("partition timetable had no start".into()))?
    };
    if restriction.latest.is_some_and(|latest| latest < next_start) {
        return Ok(None);
    }
    let mut partition_date = next_start;
    for _ in 0..run_offset.unsigned_abs() {
        partition_date = if run_offset > 0 {
            schedule.get_next(partition_date)?
        } else {
            schedule.get_prev(partition_date)?
        };
    }
    let partition_key = schedule.format_in_timezone(partition_date, key_format);
    Ok(Some(RunInfo::partition(
        next_start,
        partition_date,
        partition_key,
    )))
}

fn multiple_cron_next(
    timetables: &[CronTimetable],
    last_interval: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let now_seconds = now.timestamp_micros() as f64 / 1_000_000.0;
    let mut selected: Option<(f64, RunInfo)> = None;
    for timetable in timetables {
        let Some(info) = trigger_next(timetable, last_interval, now, restriction)? else {
            continue;
        };
        let Some(logical_date) = info.logical_date else {
            continue;
        };
        let timestamp = logical_date.timestamp_micros() as f64 / 1_000_000.0;
        let key = if restriction.catchup {
            timestamp
        } else if timestamp <= now_seconds {
            -timestamp
        } else {
            timestamp
        };
        if selected.as_ref().is_none_or(|(best, _)| key < *best) {
            selected = Some((key, info));
        }
    }
    Ok(selected.map(|(_, info)| info))
}

fn events_next(
    event_dates: &[DateTime<Utc>],
    last_interval: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let mut earliest = restriction.earliest;
    if !restriction.catchup && earliest.is_none_or(|earliest| now > earliest) {
        earliest = Some(now);
    }
    let next_event = event_dates.iter().find(|event| {
        if earliest.is_some_and(|earliest| **event < earliest) {
            return false;
        }
        if last_interval.is_some_and(|(_, end)| **event <= end) {
            return false;
        }
        true
    });
    let Some(event) = next_event else {
        return Ok(None);
    };
    if restriction.latest.is_some_and(|latest| *event > latest) {
        return Ok(None);
    }
    Ok(Some(RunInfo::exact(*event)))
}

fn events_manual_interval(
    event_dates: &[DateTime<Utc>],
    restrict_to_events: bool,
    run_after: DateTime<Utc>,
) -> (DateTime<Utc>, DateTime<Utc>) {
    if !restrict_to_events || event_dates.is_empty() {
        return (run_after, run_after);
    }
    if let Some(first) = event_dates.first()
        && run_after < *first
    {
        return (*first, *first);
    }
    let most_recent = event_dates
        .iter()
        .rev()
        .find(|event| **event <= run_after)
        .copied()
        .unwrap_or(run_after);
    (most_recent, most_recent)
}

fn parse_event_date(text: &str) -> Result<DateTime<Utc>, TimetableError> {
    if let Ok(value) = DateTime::parse_from_rfc3339(text) {
        return Ok(value.with_timezone(&Utc));
    }
    if let Ok(value) = NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(Utc.from_utc_datetime(&value));
    }
    if let Ok(value) = NaiveDate::parse_from_str(text, "%Y-%m-%d")
        && let Some(value) = value.and_hms_opt(0, 0, 0)
    {
        return Ok(Utc.from_utc_datetime(&value));
    }
    Err(TimetableError::Invalid(format!(
        "invalid event date {text:?}"
    )))
}

fn once_next(
    last: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Option<RunInfo> {
    if last.is_some() {
        return None;
    }
    let run_after = restriction.earliest.unwrap_or(now);
    if restriction.latest.is_some_and(|latest| run_after > latest) {
        return None;
    }
    Some(RunInfo::exact(run_after))
}

fn continuous_next(
    last: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let start_date = restriction.earliest.unwrap_or(now);
    let (start, end) = match last {
        Some((last_start, last_end)) if last_end > now => {
            (start_date, add_delta(start_date, last_end - last_start)?)
        }
        Some((_, last_end)) => (last_end, now),
        None => (start_date, start_date.max(now)),
    };
    if restriction.latest.is_some_and(|latest| end > latest) {
        return Ok(None);
    }
    Ok(Some(RunInfo::interval(start, end)))
}

fn trigger_next(
    timetable: &CronTimetable,
    last: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let next_start = if restriction.catchup {
        match last {
            Some((_, last_end)) => timetable.schedule.get_next(last_end)?,
            None => match restriction.earliest {
                Some(earliest) => timetable.schedule.align_to_next(earliest)?,
                None => calc_first_run(timetable, now)?,
            },
        }
    } else {
        let mut candidates = vec![timetable.schedule.align_to_prev(now)?];
        match last {
            Some((_, last_end)) => candidates.push(timetable.schedule.get_next(last_end)?),
            None if restriction.earliest.is_none() => {
                candidates.push(calc_first_run(timetable, now)?)
            }
            None => {}
        }
        if let Some(earliest) = restriction.earliest {
            candidates.push(timetable.schedule.align_to_next(earliest)?);
        }
        candidates.into_iter().max().ok_or_else(|| {
            TimetableError::Invalid("trigger timetable had no start candidate".into())
        })?
    };
    if restriction.latest.is_some_and(|latest| latest < next_start) {
        return Ok(None);
    }
    Ok(Some(RunInfo::interval(
        sub_delta(next_start, timetable.interval)?,
        next_start,
    )))
}

/// `CronTriggerTimetable._calc_first_run`, including the 5-minute / 10% buffer rule.
fn calc_first_run(
    timetable: &CronTimetable,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, TimetableError> {
    let past = timetable.schedule.align_to_prev(now)?;
    let next = timetable.schedule.align_to_next(now)?;
    if matches!(timetable.run_immediately, RunImmediately::True) {
        return Ok(past);
    }
    let buffer = match timetable.run_immediately {
        RunImmediately::After(after) => after,
        _ => {
            let gap = next - past;
            (gap / 10).max(Duration::minutes(5))
        }
    };
    if now - past <= buffer {
        Ok(past)
    } else {
        Ok(next)
    }
}

fn delta_trigger_next(
    timetable: &DeltaTimetable,
    last: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    // DeltaMixin's align_to_next/align_to_prev are the identity and _calc_first_run is now.
    let next_start = if restriction.catchup {
        match last {
            Some((_, last_end)) => add_delta(last_end, timetable.delta)?,
            None => restriction.earliest.unwrap_or(now),
        }
    } else {
        let mut candidates = vec![now];
        match last {
            Some((_, last_end)) => candidates.push(add_delta(last_end, timetable.delta)?),
            None if restriction.earliest.is_none() => candidates.push(now),
            None => {}
        }
        if let Some(earliest) = restriction.earliest {
            candidates.push(earliest);
        }
        candidates
            .into_iter()
            .max()
            .ok_or_else(|| TimetableError::Invalid("delta trigger had no start candidate".into()))?
    };
    if restriction.latest.is_some_and(|latest| latest < next_start) {
        return Ok(None);
    }
    Ok(Some(RunInfo::interval(
        sub_delta(next_start, timetable.interval)?,
        next_start,
    )))
}

fn data_interval_next(
    timetable: &CronTimetable,
    last: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let earliest = if restriction.catchup {
        match restriction.earliest {
            Some(earliest) => Some(timetable.schedule.align_to_next(earliest)?),
            None => None,
        }
    } else {
        Some(skip_to_latest_cron(
            &timetable.schedule,
            restriction.earliest,
            now,
        )?)
    };

    let start = match last {
        None => match earliest {
            Some(start) => start,
            None => return Ok(None),
        },
        Some((last_start, last_end)) => {
            let aligned_end = timetable.schedule.align_to_prev(last_end)?;
            let mut start = match earliest {
                Some(earliest) => aligned_end.max(earliest),
                None => aligned_end,
            };
            // A schedule change can realign onto the previous interval; retry once, then fail
            // like the reference instead of stalling the scheduler.
            if start <= last_start {
                start = timetable.schedule.get_next(start)?;
                if start <= last_start {
                    return Err(TimetableError::Invalid(
                        "CronDataIntervalTimetable did not advance past the last interval start"
                            .into(),
                    ));
                }
            }
            start
        }
    };
    if restriction.latest.is_some_and(|latest| start > latest) {
        return Ok(None);
    }
    let end = timetable.schedule.get_next(start)?;
    Ok(Some(RunInfo::interval(start, end)))
}

fn delta_data_interval_next(
    timetable: &DeltaTimetable,
    last: Option<(DateTime<Utc>, DateTime<Utc>)>,
    now: DateTime<Utc>,
    restriction: &TimeRestriction,
) -> Result<Option<RunInfo>, TimetableError> {
    let earliest = if restriction.catchup {
        restriction.earliest
    } else {
        Some(skip_to_latest_delta(
            timetable.delta,
            restriction.earliest,
            now,
        )?)
    };

    let start = match last {
        None => match earliest {
            Some(start) => start,
            None => return Ok(None),
        },
        Some((last_start, last_end)) => {
            let mut start = match earliest {
                Some(earliest) => last_end.max(earliest),
                None => last_end,
            };
            if start <= last_start {
                start = add_delta(start, timetable.delta)?;
                if start <= last_start {
                    return Err(TimetableError::Invalid(
                        "DeltaDataIntervalTimetable did not advance past the last interval start"
                            .into(),
                    ));
                }
            }
            start
        }
    };
    if restriction.latest.is_some_and(|latest| start > latest) {
        return Ok(None);
    }
    Ok(Some(RunInfo::interval(
        start,
        add_delta(start, timetable.delta)?,
    )))
}

/// `CronDataIntervalTimetable._skip_to_latest`.
fn skip_to_latest_cron(
    schedule: &CronSchedule,
    earliest: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, TimetableError> {
    let last_start = schedule.get_prev(now)?;
    let next_start = schedule.get_next(last_start)?;
    let new_start = if next_start == now {
        last_start
    } else if next_start > now {
        schedule.get_prev(last_start)?
    } else {
        return Err(TimetableError::Invalid(
            "next schedule shouldn't be earlier".into(),
        ));
    };
    match earliest {
        None => Ok(new_start),
        Some(earliest) => Ok(new_start.max(schedule.align_to_next(earliest)?)),
    }
}

/// `DeltaDataIntervalTimetable._skip_to_latest`.
fn skip_to_latest_delta(
    delta: Delta,
    earliest: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, TimetableError> {
    let new_start = sub_delta(round_to_delta(now, delta)?, delta)?;
    Ok(match earliest {
        None => new_start,
        Some(earliest) => new_start.max(earliest),
    })
}

/// `DeltaDataIntervalTimetable._round` for fixed timestamps: floor onto the epoch grid. The
/// reference only uses the start-date anchor for relativedelta months/years, which this port
/// rejects at decode.
fn round_to_delta(dt: DateTime<Utc>, delta: Delta) -> Result<DateTime<Utc>, TimetableError> {
    let delta_micros = delta
        .num_microseconds()
        .ok_or_else(|| TimetableError::Invalid("delta is too large to round".into()))?;
    if delta_micros <= 0 {
        return Err(TimetableError::Invalid(
            "schedule interval must be positive".into(),
        ));
    }
    let dt_micros = dt.timestamp_micros();
    let rounded = dt_micros - dt_micros.rem_euclid(delta_micros);
    DateTime::from_timestamp_micros(rounded)
        .ok_or_else(|| TimetableError::Invalid("rounded timestamp is out of range".into()))
}

fn decode_interval(value: &Value, field: &str) -> Result<Delta, TimetableError> {
    if let Some(seconds) = value.as_f64() {
        return Ok(seconds_to_duration(seconds));
    }
    Err(TimetableError::Unsupported(format!(
        "{field} is a dateutil.relativedelta object; only fixed timedeltas are ported"
    )))
}

fn decode_run_immediately(value: Option<&Value>) -> RunImmediately {
    match value {
        Some(Value::Bool(true)) => RunImmediately::True,
        Some(Value::Bool(false)) | None => RunImmediately::False,
        Some(Value::Number(number)) => match number.as_f64() {
            // encode_run_immediately writes timedelta.total_seconds(), a float. An integer in
            // this slot is not a timedelta for Python's decode either; keep the ratio rule.
            Some(seconds) if number.is_f64() => RunImmediately::After(seconds_to_duration(seconds)),
            _ => RunImmediately::False,
        },
        Some(_) => RunImmediately::False,
    }
}

fn seconds_to_duration(seconds: f64) -> Duration {
    Duration::microseconds((seconds * 1_000_000.0).round() as i64)
}

fn add_delta(dt: DateTime<Utc>, delta: Duration) -> Result<DateTime<Utc>, TimetableError> {
    dt.checked_add_signed(delta)
        .ok_or_else(|| TimetableError::Invalid("scheduled instant is out of range".into()))
}

fn sub_delta(dt: DateTime<Utc>, delta: Duration) -> Result<DateTime<Utc>, TimetableError> {
    dt.checked_sub_signed(delta)
        .ok_or_else(|| TimetableError::Invalid("scheduled instant is out of range".into()))
}

fn first_of_month(value: NaiveDateTime) -> Result<NaiveDateTime, TimetableError> {
    NaiveDate::from_ymd_opt(value.year(), value.month(), 1)
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .ok_or_else(|| TimetableError::Invalid("invalid first day of month".into()))
}

fn cron_error(error: croner::errors::CronError) -> TimetableError {
    TimetableError::Invalid(format!("cron field check failed: {error}"))
}

fn required<'a>(
    object: &'a serde_json::Map<String, Value>,
    field: &str,
    type_name: &str,
) -> Result<&'a Value, TimetableError> {
    object.get(field).ok_or_else(|| {
        TimetableError::Invalid(format!("{type_name} is missing serialized field {field:?}"))
    })
}

fn required_str<'a>(
    object: &'a serde_json::Map<String, Value>,
    field: &str,
    type_name: &str,
) -> Result<&'a str, TimetableError> {
    required(object, field, type_name)?
        .as_str()
        .ok_or_else(|| TimetableError::Invalid(format!("{type_name}.{field} must be a string")))
}

fn var_object<'a>(
    var: &'a Value,
    type_name: &str,
) -> Result<&'a serde_json::Map<String, Value>, TimetableError> {
    var.as_object()
        .ok_or_else(|| TimetableError::Invalid(format!("{type_name}.__var must be a JSON object")))
}

/// `airflow.utils.dates.cron_presets`, plus the aliases croniter itself understands. The
/// reference stores the expanded expression, but `deserialize` runs the same expansion again.
pub fn expand_preset(expression: &str) -> String {
    match expression.to_ascii_lowercase().as_str() {
        "@hourly" => "0 * * * *".into(),
        "@daily" | "@midnight" => "0 0 * * *".into(),
        "@weekly" => "0 0 * * 0".into(),
        "@monthly" => "0 0 1 * *".into(),
        "@quarterly" => "0 0 1 */3 *".into(),
        "@yearly" | "@annually" => "0 0 1 1 *".into(),
        _ => expression.to_owned(),
    }
}

/// croniter accepts descending (wrap-around) ranges such as `5-1` (Sat→Sun, Fri→Mon) and expands
/// them to the union of the two bands; croner rejects them. Rewrite only those tokens to the
/// equivalent comma list, keeping croniter's step/phase rule; every other token is untouched.
fn normalize_wrap_ranges(expression: &str) -> String {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    if fields.len() != 5 {
        return expression.to_owned();
    }
    let normalized: Vec<String> = fields
        .iter()
        .enumerate()
        .map(|(index, field)| normalize_field(index, field))
        .collect();
    normalized.join(" ")
}

fn normalize_field(index: usize, field: &str) -> String {
    let (min, max) = field_bounds(index);
    field
        .split(',')
        .map(|token| {
            let token = if index == 4 {
                normalize_last_weekday(token).unwrap_or_else(|| token.to_owned())
            } else {
                token.to_owned()
            };
            expand_wrap_token(index, min, max, &token).unwrap_or(token)
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// croniter spells "last Friday of the month" as `L5`; croner spells it `5L`. Rewrite the exact
/// token form (`L` + one weekday digit, no step) and leave everything else for croner to reject.
fn normalize_last_weekday(token: &str) -> Option<String> {
    let lowered = token.to_ascii_lowercase();
    let digit = lowered.strip_prefix('l')?;
    if digit.len() != 1 {
        return None;
    }
    let day = digit.parse::<u8>().ok()?;
    if day > 7 {
        return None;
    }
    // croniter canonicalizes Sunday 7 to 0 before expanding the last-weekday marker.
    Some(format!("{}L", if day == 7 { 0 } else { day }))
}

fn expand_wrap_token(index: usize, min: i64, max: i64, token: &str) -> Option<String> {
    let (base, step) = match token.split_once('/') {
        Some((base, step)) => (base, step.parse::<i64>().ok()?),
        None => (token, 1),
    };
    if step <= 0 {
        return None;
    }
    let step = usize::try_from(step).ok()?;
    let (low, high) = base.split_once('-')?;
    let low = field_value(index, min, max, low)?;
    let high = field_value(index, min, max, high)?;
    if low <= high {
        return None;
    }

    let whole: Vec<i64> = (min..=max).collect();
    let mut values: Vec<i64> = (low..=max).step_by(step).collect();
    let mut skip = 0i64;
    if let Some(&last) = values.last()
        && let Some(position) = whole.iter().position(|value| *value == last)
    {
        let already_skipped = (whole.len() - 1 - position) as i64;
        if position as i64 + step as i64 > whole.len() as i64 && already_skipped < step as i64 {
            skip = step as i64 - already_skipped;
        }
    }
    let start = min + skip;
    if start <= high {
        values.extend((start..=high).step_by(step));
    }
    Some(
        values
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(","),
    )
}

fn field_bounds(index: usize) -> (i64, i64) {
    match index {
        0 => (0, 59),
        1 => (0, 23),
        2 => (1, 31),
        3 => (1, 12),
        _ => (0, 6),
    }
}

fn field_value(index: usize, min: i64, max: i64, token: &str) -> Option<i64> {
    let lowered = token.trim().to_ascii_lowercase();
    let value = match lowered.parse::<i64>() {
        Ok(value) => value,
        Err(_) => field_alias(index, &lowered)?,
    };
    // croniter canonicalizes day-of-week 7 to 0 before the range logic.
    let value = if index == 4 && value == 7 { 0 } else { value };
    (min..=max).contains(&value).then_some(value)
}

fn field_alias(index: usize, token: &str) -> Option<i64> {
    let names: &[&str] = match index {
        3 => &[
            "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
        ],
        4 => &["sun", "mon", "tue", "wed", "thu", "fri", "sat"],
        _ => return None,
    };
    names
        .iter()
        .position(|name| *name == token)
        .map(|position| position as i64 + if index == 3 { 1 } else { 0 })
}

fn timezone_name(value: &Value) -> String {
    match value {
        Value::String(name) => name.clone(),
        Value::Number(seconds) => seconds.to_string(),
        other => other.to_string(),
    }
}

/// `pendulum.timezone(name)` / `parse_timezone(offset_seconds)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TzSpec {
    Named(Tz),
    Fixed(FixedOffset),
}

impl TzSpec {
    fn decode(value: &Value) -> Result<Self, TimetableError> {
        if let Some(name) = value.as_str() {
            return name
                .parse::<Tz>()
                .map(Self::Named)
                .map_err(|_| TimetableError::Invalid(format!("unknown timezone {name:?}")));
        }
        if let Some(seconds) = value.as_i64() {
            let seconds = i32::try_from(seconds).map_err(|_| {
                TimetableError::Invalid(format!("timezone offset {seconds} does not fit i32"))
            })?;
            return FixedOffset::east_opt(seconds)
                .map(Self::Fixed)
                .ok_or_else(|| {
                    TimetableError::Invalid(format!("timezone offset {seconds} is out of range"))
                });
        }
        Err(TimetableError::Invalid(
            "timezone must be an IANA name or an offset in seconds".into(),
        ))
    }

    /// `make_naive(value, timezone)`: the wall clock reading in this timezone.
    fn wall_clock(&self, value: DateTime<Utc>) -> NaiveDateTime {
        match self {
            Self::Named(tz) => value.with_timezone(tz).naive_local(),
            Self::Fixed(offset) => value.with_timezone(offset).naive_local(),
        }
    }

    /// `_localize_all_folds`: every instant a naive wall clock maps to, earliest first; a wall
    /// clock skipped by a gap maps to nothing.
    fn localize_all_folds(&self, naive: NaiveDateTime) -> Vec<DateTime<Utc>> {
        match self {
            Self::Named(tz) => match tz.from_local_datetime(&naive) {
                LocalResult::Single(value) => vec![value.with_timezone(&Utc)],
                LocalResult::Ambiguous(earliest, latest) => {
                    vec![earliest.with_timezone(&Utc), latest.with_timezone(&Utc)]
                }
                LocalResult::None => Vec::new(),
            },
            Self::Fixed(offset) => offset
                .from_local_datetime(&naive)
                .single()
                .map(|value| value.with_timezone(&Utc))
                .into_iter()
                .collect(),
        }
    }

    /// `make_aware`: pendulum localizes a fold to its **second** occurrence (`fold=1`), and a
    /// wall clock inside a spring gap to the instant the pre-transition offset gives (pendulum
    /// 3's `Timezone.convert`, which maps 02:30 in a 02:00→03:00 gap to 01:30Z in Zurich).
    fn make_aware(&self, naive: NaiveDateTime) -> Result<DateTime<Utc>, TimetableError> {
        match self {
            Self::Named(tz) => match tz.from_local_datetime(&naive) {
                LocalResult::Single(value) => Ok(value.with_timezone(&Utc)),
                LocalResult::Ambiguous(_, latest) => Ok(latest.with_timezone(&Utc)),
                LocalResult::None => {
                    let before = tz
                        .offset_from_utc_datetime(&(naive - Duration::days(1)))
                        .fix();
                    before
                        .from_local_datetime(&naive)
                        .single()
                        .map(|value| value.with_timezone(&Utc))
                        .ok_or_else(|| {
                            TimetableError::Invalid(format!(
                                "cannot localize {naive} in {}",
                                tz.name()
                            ))
                        })
                }
            },
            Self::Fixed(offset) => offset
                .from_local_datetime(&naive)
                .single()
                .map(|value| value.with_timezone(&Utc))
                .ok_or_else(|| {
                    TimetableError::Invalid(format!("cannot localize {naive} at a fixed offset"))
                }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plugin_timetable_has_no_native_data_interval() {
        let plugin = serde_json::json!({ "__type": "my_plugin.MyTimetable", "__var": {} });
        assert_eq!(
            super::manual_data_interval(&plugin, chrono::Utc::now()),
            None
        );
    }

    #[test]
    fn a_cron_backfill_enumerates_the_whole_window() {
        let timetable = Timetable::from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__var": {
                "expression": "0 1 * * *",
                "interval": 0.0,
                "run_immediately": false,
                "timezone": "UTC",
            },
        }))
        .expect("cron timetable");
        let infos = timetable
            .run_infos_between(
                "2026-01-01T00:00:00Z".parse().expect("earliest"),
                "2026-01-04T00:00:00Z".parse().expect("latest"),
            )
            .expect("run infos");
        let dates: Vec<String> = infos
            .iter()
            .map(|info| {
                info.logical_date
                    .expect("cron run has a logical date")
                    .to_rfc3339()
            })
            .collect();
        assert_eq!(
            dates,
            [
                "2026-01-01T01:00:00+00:00",
                "2026-01-02T01:00:00+00:00",
                "2026-01-03T01:00:00+00:00",
            ]
        );
    }

    #[test]
    fn partition_bounds_are_localized_in_the_timetable_timezone() {
        let timetable = Timetable::from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronTriggerTimetable",
            "__var": {
                "expression": "0 0 * * *",
                "interval": 0.0,
                "run_immediately": false,
                "timezone": "America/New_York",
            },
        }))
        .expect("cron timetable");
        assert_eq!(
            timetable
                .localize_partition_datetime("2026-01-01T00:00:00Z".parse().expect("date"))
                .to_rfc3339(),
            "2026-01-01T05:00:00+00:00"
        );
        let delta = Timetable::from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.simple.NullTimetable",
            "__var": {},
        }))
        .expect("null");
        assert_eq!(
            delta
                .localize_partition_datetime("2026-01-01T00:00:00Z".parse().expect("date"))
                .to_rfc3339(),
            "2026-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn partition_backfills_walk_the_partition_axis() {
        let timetable = from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronPartitionTimetable",
            "__var": {
                "expression": "0 0 * * *",
                "timezone": "UTC",
                "run_immediately": false,
                "run_offset": 0,
                "key_format": "%Y-%m-%dT%H:%M:%S",
            }
        }))
        .expect("cron partition");
        let infos = timetable
            .run_infos_between(
                "2026-11-01T00:00:00Z".parse().expect("earliest"),
                "2026-11-03T00:00:00Z".parse().expect("latest"),
            )
            .expect("infos");
        assert_eq!(infos.len(), 3);
        assert_eq!(infos[0].logical_date, None);
        assert_eq!(
            infos[0].partition_date.unwrap().to_rfc3339(),
            "2026-11-01T00:00:00+00:00"
        );
        assert_eq!(
            infos[0].partition_key.as_deref(),
            Some("2026-11-01T00:00:00")
        );
        assert_eq!(infos[2].run_after.to_rfc3339(), "2026-11-03T00:00:00+00:00");
    }

    #[test]
    fn multiple_cron_picks_the_due_trigger() {
        let timetable = from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.MultipleCronTriggerTimetable",
            "__var": {
                "expressions": ["0 6 * * *", "0 18 * * *"],
                "timezone": "UTC",
                "interval": 0.0,
                "run_immediately": false
            }
        }))
        .expect("multiple cron");
        let earliest = Some("2026-01-01T00:00:00Z".parse().expect("earliest"));
        let catchup = TimeRestriction {
            earliest,
            latest: None,
            catchup: true,
        };
        let run = timetable
            .next_run_info(None, "2026-01-01T12:00:00Z".parse().expect("now"), &catchup)
            .expect("schedule")
            .expect("run");
        assert_eq!(run.run_after.timestamp_micros(), 1_767_247_200_000_000); // 06:00Z

        let no_catchup = TimeRestriction {
            earliest,
            latest: None,
            catchup: false,
        };
        let run = timetable
            .next_run_info(
                None,
                "2026-01-01T20:00:00Z".parse().expect("now"),
                &no_catchup,
            )
            .expect("schedule")
            .expect("run");
        assert_eq!(run.run_after.timestamp_micros(), 1_767_290_400_000_000); // 18:00Z
    }

    #[test]
    fn partition_keys_decode_back_to_their_period_start() {
        let timetable = from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronPartitionTimetable",
            "__var": {
                "expression": "0 0 * * *",
                "timezone": "Asia/Taipei",
                "run_immediately": false,
                "run_offset": 0,
                "key_format": "%Y-%m-%d",
            }
        }))
        .expect("cron partition");
        // The forward direction formats the local date, so local midnight decodes to 16:00Z.
        assert_eq!(
            timetable
                .resolve_partition_date(Some("2026-11-02"))
                .expect("date")
                .expect("some")
                .to_rfc3339(),
            "2026-11-01T16:00:00+00:00"
        );
        assert_eq!(timetable.resolve_partition_date(None).expect("none"), None);
        let err = timetable
            .resolve_partition_date(Some("nope"))
            .expect_err("invalid key");
        assert!(
            err.to_string()
                .contains("does not match the timetable's key_format"),
            "{err}"
        );
    }

    fn cron_partition(timezone: &str, key_format: &str) -> Timetable {
        from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.trigger.CronPartitionTimetable",
            "__var": {
                "expression": "0 0 * * *",
                "timezone": timezone,
                "run_immediately": false,
                "run_offset": 0,
                "key_format": key_format,
            }
        }))
        .expect("cron partition")
    }

    #[test]
    fn partition_key_formats_fill_pythons_defaults() {
        // %Y-%m: the first day of the month; %Y-%m-%dT%H: minute and second zero.
        assert_eq!(
            cron_partition("UTC", "%Y-%m")
                .resolve_partition_date(Some("2026-11"))
                .expect("date")
                .expect("some")
                .to_rfc3339(),
            "2026-11-01T00:00:00+00:00"
        );
        assert_eq!(
            cron_partition("UTC", "%Y-%m-%dT%H")
                .resolve_partition_date(Some("2026-11-02T07"))
                .expect("date")
                .expect("some")
                .to_rfc3339(),
            "2026-11-02T07:00:00+00:00"
        );
        // 02:30 does not exist on this day in New York; pendulum gives the pre-gap offset.
        assert_eq!(
            cron_partition("America/New_York", "%Y-%m-%d %H:%M")
                .resolve_partition_date(Some("2026-03-08 02:30"))
                .expect("date")
                .expect("some")
                .to_rfc3339(),
            "2026-03-08T07:30:00+00:00"
        );
        // A directive this port does not implement is not an invalid key.
        assert!(matches!(
            cron_partition("UTC", "%Y-%m-%d %z").resolve_partition_date(Some("2026-11-02 +0000")),
            Err(TimetableError::Unsupported(_))
        ));
    }

    #[test]
    fn at_runtime_timetables_have_no_partition_date() {
        let at_runtime = from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.simple.PartitionedAtRuntime",
            "__var": {},
        }))
        .expect("at runtime");
        assert!(at_runtime.partitioned_at_runtime());
        assert!(!at_runtime.partitioned());
        assert_eq!(
            at_runtime
                .resolve_partition_date(Some("2026-11-02"))
                .expect("none"),
            None
        );
        let null = from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.simple.NullTimetable",
            "__var": {},
        }))
        .expect("null");
        assert!(!null.partitioned_at_runtime());
    }

    #[test]
    fn non_periodic_timetables_cannot_be_backfilled() {
        let timetable = Timetable::from_serialized(&serde_json::json!({
            "__type": "airflow.timetables.simple.NullTimetable",
            "__var": {},
        }))
        .expect("null timetable");
        assert!(!timetable.periodic());
        assert!(
            timetable
                .run_infos_between(Utc::now(), Utc::now())
                .expect("empty")
                .is_empty()
        );
    }
}
