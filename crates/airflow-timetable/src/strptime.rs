//! A small `strptime`: the format directives the built-in partition key formats use.
//!
//! Python's `datetime.strptime` fills the fields a format does not name with defaults (1900-01-01
//! 00:00:00); chrono's parsers require every field, so `%Y-%m` would not parse. Both the asset
//! partition mappers and the Execution API trigger route decode keys with this.
//!
//! Sources: `_strptime.py` of the Python standard library for the directive widths and defaults,
//! and `timetables/trigger.py:527-545` (`CronPartitionTimetable._decode_partition_date`).

use chrono::{NaiveDate, NaiveDateTime};

/// Why a format could not be parsed. A key that simply does not match the format is `Ok(None)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// A directive or `{placeholder}` this port does not implement. 3.4.1's full `strptime`
    /// would have parsed it, so the caller must not report an invalid key.
    Unsupported(String),
    /// A trailing `%` with no directive.
    TrailingPercent,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported(message) => f.write_str(message),
            Self::TrailingPercent => f.write_str("trailing % in the format"),
        }
    }
}

impl std::error::Error for ParseError {}

/// The fields a format directive asks for while parsing a key.
#[derive(Default, Debug, Clone)]
pub struct Fields {
    pub year: Option<i32>,
    pub month: Option<u32>,
    pub day: Option<u32>,
    pub hour: Option<u32>,
    pub minute: Option<u32>,
    pub second: Option<u32>,
    pub quarter: Option<u32>,
}

/// Parse *key* against *format*, returning the named fields or `None` when they do not match.
///
/// An unsupported directive is an error, never `None`: the caller cannot tell a bad key from a
/// format this port does not know otherwise.
pub fn parse_fields(key: &str, format: &str) -> Result<Option<Fields>, ParseError> {
    let mut fields = Fields::default();
    let mut rest = key;
    let mut chars = format.char_indices().peekable();
    while let Some((_, character)) = chars.next() {
        if character == '%' {
            let Some((_, directive)) = chars.next() else {
                return Err(ParseError::TrailingPercent);
            };
            let (min_width, max_width) = match directive {
                'Y' => (4, 4),
                'm' | 'd' | 'H' | 'M' | 'S' => (1, 2),
                'V' | 'U' | 'W' => (2, 2),
                other => {
                    return Err(ParseError::Unsupported(format!(
                        "unsupported strptime directive %{other}"
                    )));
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
                return Err(ParseError::Unsupported(format!(
                    "unsupported format placeholder {{{name}}}"
                )));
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

/// The key as a wall-clock datetime with Python's defaults for the fields the format omits.
pub fn parse_key(key: &str, format: &str) -> Result<Option<NaiveDateTime>, ParseError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn key(key: &str, format: &str) -> Option<String> {
        parse_key(key, format)
            .expect("supported format")
            .map(|value| value.to_string())
    }

    #[test]
    fn missing_fields_take_pythons_defaults() {
        assert_eq!(
            key("2026-11", "%Y-%m").as_deref(),
            Some("2026-11-01 00:00:00")
        );
        assert_eq!(
            key("2026-11-02T07", "%Y-%m-%dT%H").as_deref(),
            Some("2026-11-02 07:00:00")
        );
        assert_eq!(
            key("2026-11-02T07:08:09", "%Y-%m-%dT%H:%M:%S").as_deref(),
            Some("2026-11-02 07:08:09")
        );
        assert_eq!(key("2026", "%Y").as_deref(), Some("2026-01-01 00:00:00"));
    }

    #[test]
    fn a_key_that_does_not_match_is_none() {
        assert_eq!(key("nope", "%Y-%m-%d"), None);
        assert_eq!(key("2026-11-02tail", "%Y-%m-%d"), None);
        assert_eq!(key("2026-11", "%Y-%m-%d"), None);
    }

    #[test]
    fn an_unknown_directive_is_an_error_not_a_bad_key() {
        // The key must reach the directive: a literal that does not match is `Ok(None)`, which
        // Python reports as "does not match format" too.
        assert!(matches!(parse_fields("2026", "%Y-%Z"), Ok(None)));
        assert!(matches!(
            parse_fields("2026-UTC", "%Y-%Z"),
            Err(ParseError::Unsupported(_))
        ));
        assert!(matches!(
            parse_fields("2026-1", "%Y-{week}"),
            Err(ParseError::Unsupported(_))
        ));
        assert!(matches!(
            parse_fields("2026-", "%Y-%"),
            Err(ParseError::TrailingPercent)
        ));
    }
}
