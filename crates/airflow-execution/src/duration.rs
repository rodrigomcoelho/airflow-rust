//! Pydantic's JSON forms of `datetime.timedelta` (`TIAwaitingInputStatePayload.timeout`,
//! `TIDeferredStatePayload.trigger_timeout`): a number of seconds, or an ISO 8601 duration.
//!
//! ISO 8601 (as pydantic's speedate parses it): `P[nY][nM][nW][nD][T[nH][nM][nS]]`, each number
//! optionally fractional, with an optional leading sign. Years are 365 days, months 30 and weeks 7,
//! matching Python's `timedelta`.

use serde_json::Value;

/// Seconds for a JSON timedelta value; `None` when it is not a valid one.
pub(crate) fn iso_duration_seconds(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        // Pydantic's lax mode reads a JSON bool as an int (True is one second).
        Value::Bool(flag) => Some(if *flag { 1.0 } else { 0.0 }),
        Value::String(text) => parse_iso_duration(text),
        _ => None,
    }
}

fn parse_iso_duration(text: &str) -> Option<f64> {
    let (sign, rest) = match text.as_bytes().first()? {
        b'-' => (-1.0, &text[1..]),
        b'+' => (1.0, &text[1..]),
        _ => (1.0, text),
    };
    let chars = rest.strip_prefix('P')?.chars();
    let mut total = 0.0;
    let mut number = String::new();
    let mut next_rank = 0;
    let mut components = 0;
    let mut in_time = false;
    for c in chars {
        if c.is_ascii_digit() || c == '.' {
            number.push(c);
            continue;
        }
        if c == 'T' && !in_time {
            in_time = true;
            next_rank = next_rank.max(4);
            continue;
        }
        if number.is_empty() {
            return None;
        }
        let amount: f64 = number.parse().ok()?;
        number.clear();
        let (rank, seconds) = match (in_time, c) {
            (false, 'Y') => (0, 365.0 * 86_400.0),
            (false, 'M') => (1, 30.0 * 86_400.0),
            (false, 'W') => (2, 7.0 * 86_400.0),
            (false, 'D') => (3, 86_400.0),
            (true, 'H') => (4, 3_600.0),
            (true, 'M') => (5, 60.0),
            (true, 'S') => (6, 1.0),
            _ => return None,
        };
        // Units must come once each, in this order.
        if rank < next_rank {
            return None;
        }
        next_rank = rank + 1;
        total += amount * seconds;
        components += 1;
    }
    if !number.is_empty() || components == 0 {
        return None;
    }
    Some(sign * total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn seconds(value: Value) -> Option<f64> {
        iso_duration_seconds(&value)
    }

    #[test]
    fn numbers_are_seconds() {
        assert_eq!(seconds(json!(5)), Some(5.0));
        assert_eq!(seconds(json!(-2.5)), Some(-2.5));
        assert_eq!(seconds(json!(true)), Some(1.0));
        assert_eq!(seconds(Value::Null), None);
        assert_eq!(seconds(json!("5")), None);
    }

    #[test]
    fn iso_durations_cover_days_fractions_and_signs() {
        assert_eq!(seconds(json!("PT5S")), Some(5.0));
        assert_eq!(seconds(json!("P1D")), Some(86_400.0));
        assert_eq!(seconds(json!("P1DT2H3M4.5S")), Some(93_784.5));
        assert_eq!(seconds(json!("PT0.000001S")), Some(0.000_001));
        assert_eq!(seconds(json!("-PT5S")), Some(-5.0));
        assert_eq!(seconds(json!("-P1DT1H")), Some(-90_000.0));
        assert_eq!(seconds(json!("+PT5S")), Some(5.0));
        // Python's timedelta units: a year is 365 days, a month 30, a week 7.
        assert_eq!(seconds(json!("P1Y2M3W4DT5H6M7S")), Some(38_898_367.0));
        assert_eq!(seconds(json!("P1M")), Some(2_592_000.0));
        assert_eq!(seconds(json!("P0.5Y")), Some(15_768_000.0));
        // A trailing T after a date component is accepted.
        assert_eq!(seconds(json!("P1DT")), Some(86_400.0));
    }

    #[test]
    fn invalid_durations_are_rejected() {
        for value in [
            json!(""),
            json!("P"),
            json!("PT"),
            json!("P1D2H"),
            json!("PT-5S"),
            json!("--PT5S"),
            json!("P-1D"),
            json!("pt5s"),
            json!("P1H"),
            json!("PT1S2S"),
            json!("PT1S2H"),
            json!("PT1e3S"),
            json!(" PT5S"),
            json!("PT5S "),
            json!("foo"),
        ] {
            assert_eq!(seconds(value.clone()), None, "{value}");
        }
    }
}
