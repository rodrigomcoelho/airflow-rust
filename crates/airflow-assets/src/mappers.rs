//! Built-in partition mappers (`partition_mappers/*` of 3.4.1) as pure functions.
//!
//! One interface for every mapper: [`PartitionMapper::to_downstream`],
//! [`PartitionMapper::to_upstream`], [`PartitionMapper::to_partition_date`],
//! [`PartitionMapper::is_rollup`] and [`PartitionMapper::wait_policy`]. The scheduler worker
//! calls `to_upstream`, `to_partition_date` and the wait policy for the partitioned runs;
//! the event path calls `to_downstream` and reads `max_downstream_keys`.
//!
//! Sources: `airflow/partition_mappers/{base,window,temporal,product,chain,allowed_key}.py`,
//! `task-sdk/.../partition_mappers/*.py` (the serialized shapes come from
//! `serialization/encoders.py:530-700`).

use std::collections::BTreeSet;
use std::fmt;

use chrono::{
    DateTime, Datelike, Duration, LocalResult, NaiveDate, NaiveDateTime, Offset, TimeZone,
    Timelike, Utc,
};
use chrono_tz::Tz;
use serde_json::Value;

/// A mapper failure: either the mapper ran and rejected the key, or it needs a Python feature
/// this stack does not implement ([`MapperError::is_unsupported`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MapperError {
    message: String,
    unsupported: bool,
}

impl MapperError {
    fn failed(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            unsupported: false,
        }
    }

    fn unsupported(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            unsupported: true,
        }
    }

    /// The mapper needs something this stack cannot run (a custom class, an unported
    /// directive); it never mapped the key, so this is not a key the mapper rejected.
    pub fn is_unsupported(&self) -> bool {
        self.unsupported
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    fn mark_unsupported(mut self) -> Self {
        self.unsupported = true;
        self
    }
}

impl fmt::Display for MapperError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for MapperError {}

pub type MapperResult<T> = Result<T, MapperError>;

fn error<T>(message: impl Into<String>) -> MapperResult<T> {
    Err(MapperError::failed(message))
}

fn unsupported<T>(message: impl Into<String>) -> MapperResult<T> {
    Err(MapperError::unsupported(message))
}

/// One built-in partition mapper.
#[derive(Clone, Debug, PartialEq)]
pub struct PartitionMapper {
    pub max_downstream_keys: Option<usize>,
    pub kind: MapperKind,
}

#[derive(Clone, Debug, PartialEq)]
pub enum MapperKind {
    Identity,
    FixedKey {
        downstream_key: String,
    },
    AllowedKey {
        allowed_keys: Vec<String>,
    },
    Temporal(TemporalMapper),
    Product {
        mappers: Vec<PartitionMapper>,
        delimiter: String,
    },
    Chain {
        mappers: Vec<PartitionMapper>,
    },
    FanOut {
        upstream_mapper: Box<PartitionMapper>,
        window: Window,
        downstream_mapper: Box<PartitionMapper>,
    },
    Rollup {
        upstream_mapper: Box<PartitionMapper>,
        window: Window,
        wait_policy: WaitPolicy,
    },
}

impl PartitionMapper {
    /// Decode a serialized `{"__type": ..., "__var": ...}` mapper.
    ///
    /// A mapper this stack cannot build is *unsupported*, never a bad key: the caller must
    /// not report a mapping failure for a mapper 3.4.1 would have run.
    pub fn parse(value: &Value) -> MapperResult<Self> {
        Self::parse_inner(value).map_err(MapperError::mark_unsupported)
    }

    fn parse_inner(value: &Value) -> MapperResult<Self> {
        let type_name = value
            .get("__type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let body = value
            .get("__var")
            .cloned()
            .unwrap_or_else(|| Value::Object(Default::default()));
        let max_downstream_keys = body
            .get("max_downstream_keys")
            .and_then(Value::as_u64)
            .map(|value| value as usize);
        let kind = match type_name {
            "airflow.partition_mappers.identity.IdentityMapper" => MapperKind::Identity,
            "airflow.partition_mappers.fixed_key.FixedKeyMapper" => MapperKind::FixedKey {
                downstream_key: required_str(&body, "downstream_key")?,
            },
            "airflow.partition_mappers.allowed_key.AllowedKeyMapper" => MapperKind::AllowedKey {
                allowed_keys: string_list(&body, "allowed_keys")?,
            },
            "airflow.partition_mappers.product.ProductMapper" => MapperKind::Product {
                mappers: child_mappers(&body)?,
                delimiter: body
                    .get("delimiter")
                    .and_then(Value::as_str)
                    .unwrap_or("|")
                    .to_string(),
            },
            "airflow.partition_mappers.chain.ChainMapper" => MapperKind::Chain {
                mappers: child_mappers(&body)?,
            },
            "airflow.partition_mappers.base.RollupMapper" => MapperKind::Rollup {
                upstream_mapper: Box::new(PartitionMapper::parse(
                    body.get("upstream_mapper").unwrap_or(&Value::Null),
                )?),
                window: Window::parse(body.get("window").unwrap_or(&Value::Null))?,
                wait_policy: WaitPolicy::parse(body.get("wait_policy").unwrap_or(&Value::Null))?,
            },
            "airflow.partition_mappers.temporal.FanOutMapper" => MapperKind::FanOut {
                upstream_mapper: Box::new(PartitionMapper::parse(
                    body.get("upstream_mapper").unwrap_or(&Value::Null),
                )?),
                window: Window::parse(body.get("window").unwrap_or(&Value::Null))?,
                downstream_mapper: Box::new(PartitionMapper::parse(
                    body.get("downstream_mapper").unwrap_or(&Value::Null),
                )?),
            },
            _ => MapperKind::Temporal(TemporalMapper::parse(type_name, &body)?),
        };
        Ok(Self {
            max_downstream_keys,
            kind,
        })
    }

    /// `PartitionMapper.to_downstream`: the target keys of one source key.
    pub fn to_downstream(&self, key: &str) -> MapperResult<Vec<String>> {
        match &self.kind {
            MapperKind::Identity => Ok(vec![key.to_string()]),
            MapperKind::FixedKey { downstream_key } => Ok(vec![downstream_key.clone()]),
            MapperKind::AllowedKey { allowed_keys } => {
                if allowed_keys.iter().any(|allowed| allowed == key) {
                    Ok(vec![key.to_string()])
                } else {
                    error(format!("Key {key:?} not in allowed keys {allowed_keys:?}"))
                }
            }
            MapperKind::Temporal(mapper) => Ok(vec![mapper.to_downstream(key)?]),
            MapperKind::Product { mappers, delimiter } => {
                let segments: Vec<&str> = key.split(delimiter.as_str()).collect();
                if segments.len() != mappers.len() {
                    return error(format!(
                        "Expected {} segments in key, got {}",
                        mappers.len(),
                        segments.len()
                    ));
                }
                let mut results = Vec::with_capacity(mappers.len());
                for (mapper, segment) in mappers.iter().zip(segments) {
                    let mapped = mapper.to_downstream(segment)?;
                    if mapped.len() != 1 {
                        return error(format!(
                            "ProductMapper child mappers must return a single key, but {} returned multiple keys",
                            mapper.type_name()
                        ));
                    }
                    results.push(mapped.into_iter().next().unwrap());
                }
                Ok(vec![results.join(delimiter)])
            }
            MapperKind::Chain { mappers } => {
                let mut keys = vec![key.to_string()];
                for mapper in mappers {
                    let mut next = Vec::new();
                    for current in &keys {
                        next.extend(mapper.to_downstream(current)?);
                    }
                    keys = next;
                }
                Ok(keys)
            }
            MapperKind::FanOut {
                upstream_mapper,
                window,
                downstream_mapper,
            } => {
                let formatted = upstream_mapper.to_downstream(key)?;
                if formatted.len() != 1 {
                    return error(
                        "FanOutMapper.upstream_mapper must produce a single key from to_downstream",
                    );
                }
                let coarse = upstream_mapper.decode_downstream(&formatted[0])?;
                let members = window.to_upstream(&coarse)?;
                members
                    .iter()
                    .map(|member| downstream_mapper.format_member(member))
                    .collect()
            }
            MapperKind::Rollup {
                upstream_mapper, ..
            } => upstream_mapper.to_downstream(key),
        }
    }

    /// `RollupMapper.to_upstream`: the complete upstream key set for one downstream key.
    ///
    /// `None` for every mapper that is not a rollup.
    pub fn to_upstream(&self, downstream_key: &str) -> MapperResult<Option<BTreeSet<String>>> {
        let MapperKind::Rollup {
            upstream_mapper,
            window,
            ..
        } = &self.kind
        else {
            return Ok(None);
        };
        let decoded = upstream_mapper.decode_downstream(downstream_key)?;
        let expected = window.to_upstream(&decoded)?;
        let mut keys = BTreeSet::new();
        for member in expected {
            keys.insert(upstream_mapper.encode_upstream(&member)?);
        }
        Ok(Some(keys))
    }

    /// `PartitionMapper.to_partition_date`: the temporal anchor of a downstream key.
    pub fn to_partition_date(&self, downstream_key: &str) -> MapperResult<Option<DateTime<Utc>>> {
        match &self.kind {
            MapperKind::Temporal(mapper) => mapper.to_partition_date(downstream_key),
            MapperKind::Product { mappers, delimiter } => {
                let segments: Vec<&str> = downstream_key.split(delimiter.as_str()).collect();
                if segments.len() != mappers.len() {
                    return Ok(None);
                }
                let mut anchors = Vec::new();
                for (mapper, segment) in mappers.iter().zip(segments) {
                    if let Some(anchor) = mapper.to_partition_date(segment)? {
                        anchors.push(anchor);
                    }
                }
                if anchors.len() == 1 {
                    Ok(anchors.pop())
                } else {
                    Ok(None)
                }
            }
            MapperKind::Chain { mappers } => match mappers.last() {
                Some(last) => last.to_partition_date(downstream_key),
                None => Ok(None),
            },
            MapperKind::FanOut {
                downstream_mapper, ..
            } => downstream_mapper.to_partition_date(downstream_key),
            MapperKind::Rollup {
                upstream_mapper, ..
            } => upstream_mapper.to_partition_date(downstream_key),
            MapperKind::Identity | MapperKind::FixedKey { .. } | MapperKind::AllowedKey { .. } => {
                Ok(None)
            }
        }
    }

    /// `PartitionMapper.is_rollup`.
    pub fn is_rollup(&self) -> bool {
        matches!(self.kind, MapperKind::Rollup { .. })
    }

    /// The wait policy of a rollup, `None` for every other mapper.
    pub fn wait_policy(&self) -> Option<&WaitPolicy> {
        match &self.kind {
            MapperKind::Rollup { wait_policy, .. } => Some(wait_policy),
            _ => None,
        }
    }

    /// `PartitionMapper.carry_partition_date`: only the identity mapper passes the
    /// producer's date through (`partition_mappers/identity.py`).
    pub fn carry_partition_date(&self, source: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
        match self.kind {
            MapperKind::Identity => source,
            _ => None,
        }
    }

    fn type_name(&self) -> &'static str {
        match self.kind {
            MapperKind::Identity => "IdentityMapper",
            MapperKind::FixedKey { .. } => "FixedKeyMapper",
            MapperKind::AllowedKey { .. } => "AllowedKeyMapper",
            MapperKind::Temporal(_) => "temporal mapper",
            MapperKind::Product { .. } => "ProductMapper",
            MapperKind::Chain { .. } => "ChainMapper",
            MapperKind::FanOut { .. } => "FanOutMapper",
            MapperKind::Rollup { .. } => "RollupMapper",
        }
    }

    /// Turn a decoded window member into a key: temporal mappers format, the rest use
    /// `FanOutMapper._format_with`'s ISO-8601 fallback.
    fn format_member(&self, member: &Decoded) -> MapperResult<String> {
        match (&self.kind, member) {
            (MapperKind::Temporal(mapper), Decoded::DateTime(value)) => mapper.format(*value),
            (_, Decoded::Text(value)) => Ok(value.clone()),
            (_, Decoded::DateTime(value)) => Ok(value.format("%Y-%m-%dT%H:%M:%S").to_string()),
        }
    }

    /// The decoded form of a downstream key (`PartitionMapper.decode_downstream`).
    fn decode_downstream(&self, downstream_key: &str) -> MapperResult<Decoded> {
        match &self.kind {
            MapperKind::Temporal(mapper) => {
                Ok(Decoded::DateTime(mapper.decode_downstream(downstream_key)?))
            }
            _ => Ok(Decoded::Text(downstream_key.to_string())),
        }
    }

    fn encode_upstream(&self, decoded: &Decoded) -> MapperResult<String> {
        match (&self.kind, decoded) {
            // `make_aware` runs before `strftime`, so a wall time inside a DST gap moves.
            (MapperKind::Temporal(mapper), Decoded::DateTime(value)) => {
                mapper.encode_upstream(*value)
            }
            (_, Decoded::Text(value)) => Ok(value.clone()),
            (_, Decoded::DateTime(value)) => Ok(value.format("%Y-%m-%dT%H:%M:%S").to_string()),
        }
    }
}

fn required_str(body: &Value, field: &str) -> MapperResult<String> {
    match body.get(field).and_then(Value::as_str) {
        Some(value) => Ok(value.to_string()),
        None => error(format!("missing {field}")),
    }
}

fn string_list(body: &Value, field: &str) -> MapperResult<Vec<String>> {
    match body.get(field).and_then(Value::as_array) {
        Some(items) => items
            .iter()
            .map(|item| {
                item.as_str().map(str::to_string).ok_or_else(|| {
                    MapperError::failed(format!("{field} entries must be str; got {item}"))
                })
            })
            .collect(),
        None => error(format!("missing {field}")),
    }
}

fn child_mappers(body: &Value) -> MapperResult<Vec<PartitionMapper>> {
    match body.get("mappers").and_then(Value::as_array) {
        Some(items) => items.iter().map(PartitionMapper::parse).collect(),
        None => error("missing mappers"),
    }
}

/// One temporal mapper (`partition_mappers/temporal.py`).
#[derive(Clone, Debug, PartialEq)]
pub struct TemporalMapper {
    pub unit: TemporalUnit,
    pub timezone: MapperTimezone,
    pub input_format: String,
    pub output_format: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalUnit {
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl TemporalUnit {
    fn default_output_format(self) -> &'static str {
        match self {
            TemporalUnit::Hour => "%Y-%m-%dT%H",
            TemporalUnit::Day => "%Y-%m-%d",
            TemporalUnit::Week => "%Y-%m-%d (W%V)",
            TemporalUnit::Month => "%Y-%m",
            TemporalUnit::Quarter => "%Y-Q{quarter}",
            TemporalUnit::Year => "%Y",
        }
    }
}

impl TemporalMapper {
    fn parse(type_name: &str, body: &Value) -> MapperResult<Self> {
        let unit = match type_name.rsplit('.').next().unwrap_or_default() {
            "StartOfHourMapper" => TemporalUnit::Hour,
            "StartOfDayMapper" => TemporalUnit::Day,
            "StartOfWeekMapper" => TemporalUnit::Week,
            "StartOfMonthMapper" => TemporalUnit::Month,
            "StartOfQuarterMapper" => TemporalUnit::Quarter,
            "StartOfYearMapper" => TemporalUnit::Year,
            other => return error(format!("unsupported partition mapper {other}")),
        };
        let timezone = MapperTimezone::parse(body.get("timezone"))?;
        Ok(Self {
            unit,
            timezone,
            input_format: body
                .get("input_format")
                .and_then(Value::as_str)
                .unwrap_or("%Y-%m-%dT%H:%M:%S")
                .to_string(),
            output_format: body
                .get("output_format")
                .and_then(Value::as_str)
                .unwrap_or(unit.default_output_format())
                .to_string(),
        })
    }

    /// `to_downstream`: parse the upstream key, normalize, format.
    pub fn to_downstream(&self, key: &str) -> MapperResult<String> {
        let naive = match parse_key(key, &self.input_format)? {
            Some(value) => value,
            None => {
                return error(format!(
                    "time data {key:?} does not match format {:?}",
                    self.input_format
                ));
            }
        };
        let aware = localize(&self.timezone, naive);
        self.format(self.normalize(aware.naive_local()))
    }

    /// `normalize`: the canonical start of the partition containing the value.
    pub fn normalize(&self, value: NaiveDateTime) -> NaiveDateTime {
        match self.unit {
            TemporalUnit::Hour => value.with_minute(0).unwrap().with_second(0).unwrap(),
            TemporalUnit::Day => value
                .with_hour(0)
                .unwrap()
                .with_minute(0)
                .unwrap()
                .with_second(0)
                .unwrap(),
            TemporalUnit::Week => {
                let start =
                    value.date() - Duration::days(value.weekday().num_days_from_monday() as i64);
                start.and_hms_opt(0, 0, 0).unwrap()
            }
            TemporalUnit::Month => NaiveDate::from_ymd_opt(value.year(), value.month(), 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            TemporalUnit::Quarter => {
                let month = ((value.month() - 1) / 3) * 3 + 1;
                NaiveDate::from_ymd_opt(value.year(), month, 1)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap()
            }
            TemporalUnit::Year => NaiveDate::from_ymd_opt(value.year(), 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
        }
    }

    /// `format`: strftime with the `{quarter}` placeholder.
    pub fn format(&self, value: NaiveDateTime) -> MapperResult<String> {
        let quarter = (value.month() - 1) / 3 + 1;
        let rendered = render(value, &self.output_format)?;
        Ok(rendered.replace("{quarter}", &quarter.to_string()))
    }

    /// `decode_downstream`: recover the period start from a formatted key.
    pub fn decode_downstream(&self, downstream_key: &str) -> MapperResult<NaiveDateTime> {
        let fields = match parse_fields(downstream_key, &self.output_format)? {
            Some(fields) => fields,
            None => {
                return error(format!(
                    "could not parse {downstream_key:?} with output_format {:?}",
                    self.output_format
                ));
            }
        };
        let year = fields.year.ok_or_else(|| {
            MapperError::failed(format!(
                "could not parse {downstream_key:?} with output_format {:?}; %Y is required",
                self.output_format
            ))
        })?;
        match self.unit {
            TemporalUnit::Quarter => {
                let quarter = fields
                    .quarter
                    .filter(|quarter| (1..=4).contains(quarter))
                    .ok_or_else(|| {
                        MapperError::failed(format!(
                            "could not parse {downstream_key:?} with output_format {:?}; {{quarter}} is required",
                            self.output_format
                        ))
                    })?;
                NaiveDate::from_ymd_opt(year, (quarter - 1) * 3 + 1, 1)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| {
                        MapperError::failed(format!("invalid quarter key {downstream_key:?}"))
                    })
            }
            TemporalUnit::Year => NaiveDate::from_ymd_opt(year, 1, 1)
                .and_then(|date| date.and_hms_opt(0, 0, 0))
                .ok_or_else(|| MapperError::failed(format!("invalid year key {downstream_key:?}"))),
            TemporalUnit::Month => {
                let month = fields.month.unwrap_or(1);
                NaiveDate::from_ymd_opt(year, month, 1)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| {
                        MapperError::failed(format!("invalid month key {downstream_key:?}"))
                    })
            }
            _ => {
                let month = fields.month.ok_or_else(|| {
                    MapperError::failed(format!(
                        "could not parse {downstream_key:?} with output_format {:?}; %m is required",
                        self.output_format
                    ))
                })?;
                let day = fields.day.ok_or_else(|| {
                    MapperError::failed(format!(
                        "could not parse {downstream_key:?} with output_format {:?}; %d is required",
                        self.output_format
                    ))
                })?;
                let hour = fields.hour.unwrap_or(0);
                let minute = fields.minute.unwrap_or(0);
                let second = fields.second.unwrap_or(0);
                NaiveDate::from_ymd_opt(year, month, day)
                    .and_then(|date| date.and_hms_opt(hour, minute, second))
                    .ok_or_else(|| MapperError::failed(format!("invalid key {downstream_key:?}")))
            }
        }
    }

    /// `to_partition_date`: the period anchor, localized in the mapper's timezone.
    pub fn to_partition_date(&self, downstream_key: &str) -> MapperResult<Option<DateTime<Utc>>> {
        let anchor = self.normalize(self.decode_downstream(downstream_key)?);
        Ok(Some(localize(&self.timezone, anchor).with_timezone(&Utc)))
    }

    /// `encode_upstream`: format a decoded member as an upstream key in the mapper's timezone.
    ///
    /// `make_aware` runs first (3.4.1), so a naive member that falls in a DST gap or fold is
    /// resolved before `strftime`.
    pub fn encode_upstream(&self, decoded: NaiveDateTime) -> MapperResult<String> {
        let aware = localize(&self.timezone, decoded);
        render(aware.naive_local(), &self.input_format)
    }
}

/// A mapper timezone: an IANA name (or UTC) or a fixed offset in seconds, the two
/// shapes `encode_timezone` writes (`serialization/encoders.py:133-155`).
#[derive(Clone, Debug, PartialEq)]
pub enum MapperTimezone {
    Named(Tz),
    Fixed(chrono::FixedOffset),
}

impl MapperTimezone {
    fn parse(value: Option<&Value>) -> MapperResult<Self> {
        match value {
            None => Ok(Self::Named(Tz::UTC)),
            Some(Value::String(name)) => name
                .parse::<Tz>()
                .map(Self::Named)
                .map_err(|_| MapperError::failed(format!("unknown timezone {name:?}"))),
            Some(Value::Number(number)) => {
                let seconds = number.as_i64().ok_or_else(|| {
                    MapperError::failed(format!("unknown timezone offset {number}"))
                })?;
                let seconds = i32::try_from(seconds)
                    .ok()
                    .and_then(chrono::FixedOffset::east_opt)
                    .ok_or_else(|| {
                        MapperError::failed(format!("unknown timezone offset {seconds}"))
                    })?;
                Ok(Self::Fixed(seconds))
            }
            Some(other) => error(format!("unknown timezone {other}")),
        }
    }
}

fn localize(timezone: &MapperTimezone, naive: NaiveDateTime) -> DateTime<chrono::FixedOffset> {
    let tz = match timezone {
        MapperTimezone::Fixed(offset) => {
            return offset.from_local_datetime(&naive).unwrap();
        }
        MapperTimezone::Named(tz) => *tz,
    };
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(value) => value,
        // pendulum's default (POST_TRANSITION) takes the later offset on a fold.
        LocalResult::Ambiguous(_, latest) => latest,
        // A skipped wall time is read with the pre-gap offset, which lands after the gap.
        LocalResult::None => {
            let before = tz
                .from_local_datetime(&(naive - Duration::hours(2)))
                .single()
                .map(|value| *value.offset())
                .unwrap_or_else(|| *tz.from_utc_datetime(&naive).offset());
            before
                .fix()
                .from_local_datetime(&naive)
                .unwrap()
                .with_timezone(&tz)
        }
    }
    .fixed_offset()
}

/// The fields a format directive asks for while parsing a key.
#[derive(Default)]
struct Fields {
    year: Option<i32>,
    month: Option<u32>,
    day: Option<u32>,
    hour: Option<u32>,
    minute: Option<u32>,
    second: Option<u32>,
    quarter: Option<u32>,
}

/// A small `strptime`: the directives the built-in formats use.
fn parse_key(key: &str, format: &str) -> MapperResult<Option<NaiveDateTime>> {
    let Some(fields) = parse_fields(key, format)? else {
        return Ok(None);
    };
    let year = fields.year.unwrap_or(1900);
    let month = fields.month.unwrap_or(1);
    let day = fields.day.unwrap_or(1);
    let hour = fields.hour.unwrap_or(0);
    let minute = fields.minute.unwrap_or(0);
    let second = fields.second.unwrap_or(0);
    Ok(NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|date| date.and_hms_opt(hour, minute, second)))
}

/// `Ok(None)` is a key that does not match the format; an unsupported directive is an
/// [`MapperError::is_unsupported`] error, because 3.4.1 (which uses the full strptime) would
/// have parsed it.
fn parse_fields(key: &str, format: &str) -> MapperResult<Option<Fields>> {
    let mut fields = Fields::default();
    let mut rest = key;
    let mut chars = format.char_indices().peekable();
    while let Some((_, character)) = chars.next() {
        if character == '%' {
            let Some((_, directive)) = chars.next() else {
                return Ok(None);
            };
            let (min_width, max_width) = match directive {
                'Y' => (4, 4),
                'm' | 'd' | 'H' | 'M' | 'S' => (1, 2),
                'V' | 'U' | 'W' => (2, 2),
                other => {
                    return unsupported(format!("unsupported strptime directive %{other}"));
                }
            };
            let width = rest
                .char_indices()
                .take_while(|(_, c)| c.is_ascii_digit())
                .count()
                .min(max_width);
            if width < min_width || !rest.is_char_boundary(width) {
                return Ok(None);
            }
            let (value, tail) = rest.split_at(width);
            let Ok(value) = value.parse::<u32>() else {
                return Ok(None);
            };
            match directive {
                'Y' => fields.year = Some(value as i32),
                'm' => fields.month = Some(value),
                'd' => fields.day = Some(value),
                'H' => fields.hour = Some(value),
                'M' => fields.minute = Some(value),
                'S' => fields.second = Some(value),
                // %V/%U/%W are only informative in the week format: the year, month and day
                // of the key give the date back (as StartOfWeekMapper.decode_downstream does).
                _ => {}
            }
            rest = tail;
        } else if character == '{' {
            let mut name = String::new();
            for (_, next) in chars.by_ref() {
                if next == '}' {
                    break;
                }
                name.push(next);
            }
            if name != "quarter" {
                return unsupported(format!("unsupported format placeholder {{{name}}}"));
            }
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            if end == 0 {
                return Ok(None);
            }
            fields.quarter = rest[..end].parse().ok();
            rest = &rest[end..];
        } else if let Some(tail) = rest.strip_prefix(character) {
            rest = tail;
        } else {
            return Ok(None);
        }
    }
    Ok(rest.is_empty().then_some(fields))
}

/// A small `strftime`: the directives the built-in formats use.
///
/// An unsupported directive is an error, not a literal copy: a Dag using one is left out
/// with a reason instead of producing a wrong key.
fn render(value: NaiveDateTime, format: &str) -> MapperResult<String> {
    let mut out = String::new();
    let mut chars = format.chars().peekable();
    while let Some(character) = chars.next() {
        if character != '%' {
            out.push(character);
            continue;
        }
        match chars.next() {
            Some('Y') => out.push_str(&value.year().to_string()),
            Some('m') => out.push_str(&format!("{:02}", value.month())),
            Some('d') => out.push_str(&format!("{:02}", value.day())),
            Some('H') => out.push_str(&format!("{:02}", value.hour())),
            Some('M') => out.push_str(&format!("{:02}", value.minute())),
            Some('S') => out.push_str(&format!("{:02}", value.second())),
            Some('V') => out.push_str(&format!("{:02}", value.iso_week().week())),
            Some(other) => return unsupported(format!("unsupported strftime directive %{other}")),
            None => return error("trailing % in the format"),
        }
    }
    Ok(out)
}

/// A rollup / fan-out window (`partition_mappers/window.py`).
#[derive(Clone, Debug, PartialEq)]
pub struct Window {
    pub kind: WindowKind,
    pub direction: Direction,
}

#[derive(Clone, Debug, PartialEq)]
pub enum WindowKind {
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Segment(BTreeSet<String>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Forward,
    Backward,
}

impl Window {
    pub fn parse(value: &Value) -> MapperResult<Self> {
        let type_name = value
            .get("__type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let body = value.get("__var").cloned().unwrap_or(Value::Null);
        let kind = match type_name.rsplit('.').next().unwrap_or_default() {
            "HourWindow" => WindowKind::Hour,
            "DayWindow" => WindowKind::Day,
            "WeekWindow" => WindowKind::Week,
            "MonthWindow" => WindowKind::Month,
            "QuarterWindow" => WindowKind::Quarter,
            "YearWindow" => WindowKind::Year,
            "SegmentWindow" => {
                let segments = body
                    .get("segments")
                    .and_then(Value::as_array)
                    .ok_or_else(|| MapperError::failed("missing segments".to_string()))?;
                let mut keys = BTreeSet::new();
                for segment in segments {
                    match segment.as_str() {
                        Some(segment) => {
                            keys.insert(segment.to_string());
                        }
                        None => {
                            return error(format!("segment keys must be str; got {segment}"));
                        }
                    }
                }
                WindowKind::Segment(keys)
            }
            other => return error(format!("unsupported window {other}")),
        };
        let direction = match body.get("direction").and_then(Value::as_str) {
            Some("backward") => Direction::Backward,
            _ => Direction::Forward,
        };
        Ok(Self { kind, direction })
    }

    /// `Window.to_upstream`: every decoded member of the period.
    pub fn to_upstream(&self, anchor: &Decoded) -> MapperResult<Vec<Decoded>> {
        if let WindowKind::Segment(segments) = &self.kind {
            // A categorical window ignores the anchor and yields its declared keys.
            return Ok(segments.iter().cloned().map(Decoded::Text).collect());
        }
        let Decoded::DateTime(anchor) = anchor else {
            return error("a temporal window needs a datetime anchor");
        };
        let anchor = *anchor;
        let members = match &self.kind {
            WindowKind::Hour => self.steps(anchor, 60, Duration::minutes),
            WindowKind::Day => self.steps(anchor, 24, Duration::hours),
            WindowKind::Week => self.steps(anchor, 7, Duration::days),
            WindowKind::Month => self.calendar_months(anchor, 1)?,
            WindowKind::Quarter => self.month_steps(anchor, 3)?,
            WindowKind::Year => self.month_steps(anchor, 12)?,
            WindowKind::Segment(_) => unreachable!(),
        };
        Ok(members.into_iter().map(Decoded::DateTime).collect())
    }

    fn steps(
        &self,
        anchor: NaiveDateTime,
        count: i64,
        step: impl Fn(i64) -> Duration,
    ) -> Vec<NaiveDateTime> {
        let base = match self.direction {
            Direction::Forward => anchor,
            Direction::Backward => anchor - step(count - 1),
        };
        (0..count).map(|index| base + step(index)).collect()
    }

    fn month_steps(&self, anchor: NaiveDateTime, count: i64) -> MapperResult<Vec<NaiveDateTime>> {
        if anchor.day() != 1 {
            return error(format!(
                "window expects a period start on day 1 of the month, got {}",
                anchor
            ));
        }
        let base = match self.direction {
            Direction::Forward => anchor,
            Direction::Backward => shift_months(anchor, -((count - 1) as i32)),
        };
        Ok((0..count)
            .map(|index| shift_months(base, index as i32))
            .collect())
    }

    fn calendar_months(
        &self,
        anchor: NaiveDateTime,
        _count: i64,
    ) -> MapperResult<Vec<NaiveDateTime>> {
        if anchor.day() != 1 {
            return error(format!(
                "MonthWindow expects a period start on day 1 of the month, got {}",
                anchor
            ));
        }
        match self.direction {
            Direction::Forward => {
                let next = shift_months(anchor, 1);
                Ok((0..(next - anchor).num_days())
                    .map(|days| anchor + Duration::days(days))
                    .collect())
            }
            Direction::Backward => {
                let previous = shift_months(anchor, -1);
                let days = (anchor - previous).num_days();
                Ok((0..days)
                    .map(|index| previous + Duration::days(index + 1))
                    .collect())
            }
        }
    }
}

fn shift_months(value: NaiveDateTime, months: i32) -> NaiveDateTime {
    let total = value.month0() as i32 + months;
    let year = value.year() + total.div_euclid(12);
    let month = total.rem_euclid(12) as u32 + 1;
    NaiveDate::from_ymd_opt(year, month, value.day().min(28))
        .unwrap_or_else(|| NaiveDate::from_ymd_opt(year, month, 1).unwrap())
        .and_time(value.time())
}

/// A decoded partition value: temporal mappers decode to a datetime, the rest keep the key.
#[derive(Clone, Debug, PartialEq)]
pub enum Decoded {
    DateTime(NaiveDateTime),
    Text(String),
}

/// A rollup wait policy (`partition_mappers/wait_policy.py`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitPolicy {
    WaitForAll,
    MinimumCount(i64),
}

/// `PartitionSatisfaction`: whether the downstream run may fire, and whether it never can.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Satisfaction {
    pub satisfied: bool,
    pub unreachable: bool,
    pub unreachable_reason: Option<String>,
}

impl WaitPolicy {
    pub fn parse(value: &Value) -> MapperResult<Self> {
        let type_name = value
            .get("__type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let body = value.get("__var").cloned().unwrap_or(Value::Null);
        match type_name.rsplit('.').next().unwrap_or_default() {
            "WaitForAll" => Ok(WaitPolicy::WaitForAll),
            "MinimumCount" => match body.get("n").and_then(Value::as_i64) {
                Some(0) | None => error(
                    "MinimumCount(0) is degenerate: n=0 would always fire, even on empty windows",
                ),
                Some(n) => Ok(WaitPolicy::MinimumCount(n)),
            },
            other => error(format!("unsupported wait policy {other}")),
        }
    }

    pub fn is_satisfied(&self, matched: i64, expected: i64) -> bool {
        match self {
            WaitPolicy::WaitForAll => matched == expected,
            WaitPolicy::MinimumCount(n) if *n > 0 => matched >= *n,
            WaitPolicy::MinimumCount(n) => matched >= 0.max(expected + n),
        }
    }

    pub fn is_unreachable(&self, expected: i64) -> bool {
        match self {
            WaitPolicy::MinimumCount(n) if *n > 0 => *n > expected,
            _ => false,
        }
    }

    /// `WaitPolicy.is_satisfied_by_keys`: the scheduler's one entry point.
    pub fn satisfied(
        &self,
        matched: &BTreeSet<String>,
        expected: &BTreeSet<String>,
    ) -> Satisfaction {
        let cardinality = expected.len() as i64;
        let unreachable = self.is_unreachable(cardinality);
        let satisfied = match self {
            WaitPolicy::WaitForAll => expected.is_subset(matched),
            _ => {
                let intersection = matched.intersection(expected).count() as i64;
                self.is_satisfied(intersection, cardinality)
            }
        };
        Satisfaction {
            satisfied,
            unreachable,
            unreachable_reason: unreachable.then(|| match self {
                WaitPolicy::MinimumCount(n) => format!(
                    "wait policy MinimumCount(n={n}) can never be satisfied given the window's cardinality {cardinality}"
                ),
                WaitPolicy::WaitForAll => format!(
                    "wait policy WaitForAll() can never be satisfied given the window's cardinality {cardinality}"
                ),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(type_name: &str, var: Value) -> PartitionMapper {
        PartitionMapper::parse(&json!({"__type": type_name, "__var": var})).expect("parse")
    }

    #[test]
    fn identity_and_fixed_keys() {
        let identity = parse(
            "airflow.partition_mappers.identity.IdentityMapper",
            json!({}),
        );
        assert_eq!(
            identity.to_downstream("2024-01-01").unwrap(),
            vec!["2024-01-01"]
        );
        assert_eq!(identity.to_partition_date("x").unwrap(), None);
        assert!(!identity.is_rollup());

        let fixed = parse(
            "airflow.partition_mappers.fixed_key.FixedKeyMapper",
            json!({"downstream_key": "all"}),
        );
        assert_eq!(fixed.to_downstream("2024-01-01").unwrap(), vec!["all"]);
    }

    #[test]
    fn allowed_keys_reject_unknown_values() {
        let mapper = parse(
            "airflow.partition_mappers.allowed_key.AllowedKeyMapper",
            json!({"allowed_keys": ["a", "b"]}),
        );
        assert_eq!(mapper.to_downstream("a").unwrap(), vec!["a"]);
        assert_eq!(
            mapper.to_downstream("c").unwrap_err().message(),
            "Key \"c\" not in allowed keys [\"a\", \"b\"]"
        );
    }

    #[test]
    fn temporal_mappers_normalize_and_round_trip() {
        let hour = parse(
            "airflow.partition_mappers.temporal.StartOfHourMapper",
            json!({"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                   "output_format": "%Y-%m-%dT%H"}),
        );
        assert_eq!(
            hour.to_downstream("2024-03-13T10:42:15").unwrap(),
            vec!["2024-03-13T10"]
        );
        assert_eq!(
            hour.to_partition_date("2024-03-13T10")
                .unwrap()
                .unwrap()
                .to_rfc3339(),
            "2024-03-13T10:00:00+00:00"
        );

        let week = parse(
            "airflow.partition_mappers.temporal.StartOfWeekMapper",
            json!({"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                   "output_format": "%Y-%m-%d (W%V)"}),
        );
        assert_eq!(
            week.to_downstream("2024-03-13T10:42:15").unwrap(),
            vec!["2024-03-11 (W11)"]
        );
        assert_eq!(
            week.to_partition_date("2024-03-11 (W11)")
                .unwrap()
                .unwrap()
                .to_rfc3339(),
            "2024-03-11T00:00:00+00:00"
        );

        let quarter = parse(
            "airflow.partition_mappers.temporal.StartOfQuarterMapper",
            json!({"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                   "output_format": "%Y-Q{quarter}"}),
        );
        assert_eq!(
            quarter.to_downstream("2024-03-13T10:42:15").unwrap(),
            vec!["2024-Q1"]
        );
        assert_eq!(
            quarter
                .to_partition_date("2024-Q1")
                .unwrap()
                .unwrap()
                .to_rfc3339(),
            "2024-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn rollup_expands_the_window_and_checks_the_policy() {
        let rollup = parse(
            "airflow.partition_mappers.base.RollupMapper",
            json!({
                "upstream_mapper": {
                    "__type": "airflow.partition_mappers.temporal.StartOfDayMapper",
                    "__var": {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                              "output_format": "%Y-%m-%d"}
                },
                "window": {"__type": "airflow.partition_mappers.window.WeekWindow",
                           "__var": {"direction": "forward"}},
                "wait_policy": {"__type": "airflow.partition_mappers.wait_policy.WaitForAll",
                                "__var": {}}
            }),
        );
        assert!(rollup.is_rollup());
        let expected = rollup.to_upstream("2024-03-11").unwrap().unwrap();
        assert_eq!(expected.len(), 7);
        assert!(expected.contains("2024-03-11T00:00:00"));
        assert!(expected.contains("2024-03-17T00:00:00"));
        let policy = rollup.wait_policy().unwrap();
        assert!(policy.satisfied(&expected, &expected).satisfied);
        let partial: BTreeSet<String> = expected.iter().take(6).cloned().collect();
        assert!(!policy.satisfied(&partial, &expected).satisfied);

        let minimum = WaitPolicy::MinimumCount(5);
        assert!(minimum.satisfied(&partial, &expected).satisfied);
        let unreachable = WaitPolicy::MinimumCount(9);
        let result = unreachable.satisfied(&partial, &expected);
        assert!(result.unreachable && !result.satisfied);
    }

    /// Expected values generated by the 3.4.1 classes themselves
    /// (`harness/execution/gen-partition-mappers.py` in the Airflow image).
    #[test]
    fn fixtures_generated_from_the_3_4_1_classes_match() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/partition-mappers.json"))
                .expect("fixture");
        let mut failures: Vec<String> = Vec::new();

        let mut expected_ok = 0;
        for case in fixture["cases"].as_array().unwrap() {
            let type_name = case["mapper"]["__type"].as_str().unwrap_or_default();
            let key = case["key"].as_str().unwrap_or_default();
            let mapper = match PartitionMapper::parse(&case["mapper"]) {
                Ok(mapper) => mapper,
                Err(err) => {
                    failures.push(format!("{type_name}: parse failed: {err}"));
                    continue;
                }
            };
            let downstream_key = case["downstream_key"].as_str().unwrap_or_default();
            if case.get("downstream").is_some() {
                expected_ok += 1;
            }
            if case.get("downstream_error").is_some() && mapper.to_downstream(key).is_ok() {
                failures.push(format!(
                    "{type_name} {key:?}: 3.4.1 errors, the port does not"
                ));
            }
            match (mapper.to_downstream(key), case.get("downstream")) {
                (Ok(got), Some(expected)) => {
                    let expected: Vec<String> = expected
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|value| value.as_str().unwrap().to_string())
                        .collect();
                    let mut got = got;
                    let mut expected = expected;
                    // Segment windows come from a Python frozenset: only there the order is
                    // meaningless. Every other list is the order the runs are created in.
                    let segment = case["window"]["__type"]
                        .as_str()
                        .is_some_and(|name| name.ends_with("SegmentWindow"));
                    if segment {
                        got.sort();
                        expected.sort();
                    }
                    if got != expected {
                        failures.push(format!(
                            "{type_name} {key:?}: downstream {got:?} != {expected:?}"
                        ));
                    }
                }
                (Err(error), None) if case.get("downstream_error").is_some() => {
                    if error.message().is_empty() {
                        failures.push(format!("{type_name} {key:?}: empty error"));
                    }
                }
                (got, expected) => failures.push(format!(
                    "{type_name} {key:?}: downstream {got:?} != {expected:?}"
                )),
            }
            if case.get("upstream").is_some() {
                expected_ok += 1;
            }
            if case.get("upstream_error").is_some() && mapper.to_upstream(downstream_key).is_ok() {
                failures.push(format!(
                    "{type_name} {downstream_key:?}: 3.4.1 errors on upstream, the port does not"
                ));
            }
            if case.get("partition_date").is_some() {
                expected_ok += 1;
            }
            if case.get("partition_date_error").is_some()
                && mapper.to_partition_date(downstream_key).is_ok()
            {
                failures.push(format!(
                    "{type_name} {downstream_key:?}: 3.4.1 errors on partition_date, the port does not"
                ));
            }
            if let Some(expected) = case.get("upstream") {
                let expected: BTreeSet<String> = expected
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value.as_str().unwrap().to_string())
                    .collect();
                match mapper.to_upstream(downstream_key) {
                    Ok(Some(got)) if got == expected => {}
                    other => failures.push(format!(
                        "{type_name} {downstream_key:?}: upstream {other:?} != {expected:?}"
                    )),
                }
            }
            if let Some(expected) = case.get("partition_date") {
                let expected = if expected.is_null() {
                    None
                } else {
                    Some(
                        DateTime::parse_from_rfc3339(expected.as_str().unwrap())
                            .unwrap()
                            .with_timezone(&Utc),
                    )
                };
                let got = mapper.to_partition_date(downstream_key).unwrap_or(None);
                if got != expected {
                    failures.push(format!(
                        "{type_name} {downstream_key:?}: partition_date {got:?} != {expected:?}"
                    ));
                }
            }
        }

        for entry in fixture["wait_policies"].as_array().unwrap() {
            let policy = WaitPolicy::parse(&entry["policy"]).expect("policy");
            let keys = |count: i64| -> BTreeSet<String> {
                (0..count).map(|index| format!("k{index}")).collect()
            };
            let matched = keys(entry["matched"].as_i64().unwrap());
            let expected = keys(entry["expected"].as_i64().unwrap());
            let satisfaction = policy.satisfied(&matched, &expected);
            let wanted_satisfied = entry["satisfied"].as_bool().unwrap();
            let wanted_unreachable = entry["unreachable"].as_bool().unwrap();
            let wanted_reason = entry["unreachable_reason"].as_str();
            if satisfaction.satisfied != wanted_satisfied
                || satisfaction.unreachable != wanted_unreachable
                || satisfaction.unreachable_reason.as_deref() != wanted_reason
            {
                failures.push(format!(
                    "wait policy {:?}: {satisfaction:?} != satisfied {wanted_satisfied}, unreachable {wanted_unreachable}",
                    policy
                ));
            }
        }

        assert!(
            expected_ok > 20,
            "the fixture has success fields: {expected_ok}"
        );
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn unsupported_features_are_not_key_failures() {
        let custom = PartitionMapper::parse(&json!({
            "__type": "plugins.custom.MyMapper", "__var": {}
        }))
        .unwrap_err();
        assert!(custom.is_unsupported());

        let output_directive = parse(
            "airflow.partition_mappers.temporal.StartOfDayMapper",
            json!({"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                   "output_format": "%Y-%b-%d"}),
        );
        assert!(
            output_directive
                .to_downstream("2024-03-13T10:42:15")
                .unwrap_err()
                .is_unsupported()
        );

        let input_directive = parse(
            "airflow.partition_mappers.temporal.StartOfDayMapper",
            json!({"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S%z"}),
        );
        assert!(
            input_directive
                .to_downstream("2024-03-13T10:42:15+00:00")
                .unwrap_err()
                .is_unsupported()
        );

        let bad_key = parse(
            "airflow.partition_mappers.temporal.StartOfDayMapper",
            json!({"timezone": "UTC"}),
        );
        assert!(
            !bad_key
                .to_downstream("not-a-date")
                .unwrap_err()
                .is_unsupported()
        );

        let allowed = parse(
            "airflow.partition_mappers.allowed_key.AllowedKeyMapper",
            json!({"allowed_keys": ["a"]}),
        );
        assert!(!allowed.to_downstream("b").unwrap_err().is_unsupported());
    }

    #[test]
    fn chain_and_product_compose() {
        let chain = parse(
            "airflow.partition_mappers.chain.ChainMapper",
            json!({"mappers": [
                {"__type": "airflow.partition_mappers.temporal.StartOfDayMapper",
                 "__var": {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                           "output_format": "%Y-%m-%d"}},
                {"__type": "airflow.partition_mappers.temporal.StartOfMonthMapper",
                 "__var": {"timezone": "UTC", "input_format": "%Y-%m-%d",
                           "output_format": "%Y-%m"}}
            ]}),
        );
        assert_eq!(
            chain.to_downstream("2024-03-13T10:42:15").unwrap(),
            vec!["2024-03"]
        );

        let product = parse(
            "airflow.partition_mappers.product.ProductMapper",
            json!({"delimiter": "|", "mappers": [
                {"__type": "airflow.partition_mappers.temporal.StartOfMonthMapper",
                 "__var": {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S",
                           "output_format": "%Y-%m"}},
                {"__type": "airflow.partition_mappers.fixed_key.FixedKeyMapper",
                 "__var": {"downstream_key": "all"}}
            ]}),
        );
        assert_eq!(
            product
                .to_downstream("2024-03-13T10:42:15|anything")
                .unwrap(),
            vec!["2024-03|all"]
        );
    }
}
