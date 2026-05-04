use serde::de::{Deserialize, Deserializer, Error as DeError};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Error)]
pub enum ParseRateError {
    #[error("rate must not be empty")]
    Empty,
    #[error("rate `{0}` must be of the form `<count> per <duration>` (e.g. `5 per 1s`, `30 per 1m`)")]
    Malformed(String),
    #[error("rate `{0}` count is not a finite positive number")]
    BadCount(String),
    #[error("rate `{input}` duration is invalid: {reason}")]
    BadDuration { input: String, reason: String },
    #[error("rate `{0}` duration must be greater than zero")]
    ZeroDuration(String),
}

/// `<count> per <duration>` → events/sec. e.g. `0.5 per 1s`, `30 per 1m`, `1800 per 1h` all → 0.5.
///
/// `<duration>` accepts any humantime-parseable form (`100ms`, `1s`, `1m`, `1h30m`, …) so periods can be sub-second
/// and compound. The `per` separator must be surrounded by whitespace.
pub(crate) fn parse(s: &str) -> Result<f64, ParseRateError> {
    let s = s.trim();
    if s.is_empty() {
        return Err(ParseRateError::Empty);
    }
    let (count_str, period_str) = s.split_once(" per ").ok_or_else(|| ParseRateError::Malformed(s.to_string()))?;
    let count_str = count_str.trim();
    let period_str = period_str.trim();

    let count: f64 = count_str.parse().map_err(|_| ParseRateError::BadCount(count_str.to_string()))?;
    if !count.is_finite() || count <= 0.0 {
        return Err(ParseRateError::BadCount(count_str.to_string()));
    }

    let period = humantime::parse_duration(period_str)
        .map_err(|e| ParseRateError::BadDuration { input: s.to_string(), reason: e.to_string() })?;
    let period_seconds = period.as_secs_f64();
    if period_seconds <= 0.0 {
        return Err(ParseRateError::ZeroDuration(s.to_string()));
    }

    Ok(count / period_seconds)
}

/// Serde adapter: rate string → f64 events/sec.
pub fn deserialize_rate<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse(&s).map_err(D::Error::custom)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn per_second() {
        assert!(approx(parse("1 per 1s").unwrap(), 1.0));
        assert!(approx(parse("0.5 per 1s").unwrap(), 0.5));
        assert!(approx(parse("10 per 1s").unwrap(), 10.0));
    }

    #[test]
    fn per_minute() {
        assert!(approx(parse("30 per 1m").unwrap(), 0.5));
        assert!(approx(parse("60 per 1m").unwrap(), 1.0));
    }

    #[test]
    fn per_hour() {
        assert!(approx(parse("1800 per 1h").unwrap(), 0.5));
        assert!(approx(parse("3600 per 1h").unwrap(), 1.0));
    }

    #[test]
    fn sub_second_period() {
        // 1 event every 100ms = 10 events/sec.
        assert!(approx(parse("1 per 100ms").unwrap(), 10.0));
    }

    #[test]
    fn compound_period() {
        // 60 events per 90 minutes (5400 seconds).
        assert!(approx(parse("60 per 1h30m").unwrap(), 60.0 / 5400.0));
    }

    #[test]
    fn whitespace_tolerated_around_terms() {
        assert!(approx(parse("  5 per 1s  ").unwrap(), 5.0));
        assert!(approx(parse("5  per  1s").unwrap(), 5.0));
    }

    #[test]
    fn rejects_empty() {
        assert!(matches!(parse(""), Err(ParseRateError::Empty)));
        assert!(matches!(parse("   "), Err(ParseRateError::Empty)));
    }

    #[test]
    fn rejects_missing_per() {
        assert!(matches!(parse("5"), Err(ParseRateError::Malformed(_))));
        assert!(matches!(parse("5/1s"), Err(ParseRateError::Malformed(_))));
        assert!(matches!(parse("5per1s"), Err(ParseRateError::Malformed(_))));
    }

    #[test]
    fn rejects_non_positive_count() {
        assert!(matches!(parse("0 per 1s"), Err(ParseRateError::BadCount(_))));
        assert!(matches!(parse("-1 per 1s"), Err(ParseRateError::BadCount(_))));
        assert!(matches!(parse("nan per 1s"), Err(ParseRateError::BadCount(_))));
        assert!(matches!(parse("abc per 1s"), Err(ParseRateError::BadCount(_))));
    }

    #[test]
    fn rejects_invalid_duration() {
        assert!(matches!(parse("5 per banana"), Err(ParseRateError::BadDuration { .. })));
        assert!(matches!(parse("5 per 5xyz"), Err(ParseRateError::BadDuration { .. })));
    }

    #[test]
    fn trailing_whitespace_after_per_is_malformed() {
        // `"5 per "` trims to `"5 per"`, which doesn't contain the ` per ` separator anymore.
        assert!(matches!(parse("5 per "), Err(ParseRateError::Malformed(_))));
    }

    #[test]
    fn rejects_zero_duration() {
        assert!(matches!(parse("5 per 0s"), Err(ParseRateError::ZeroDuration(_))));
        assert!(matches!(parse("5 per 0ms"), Err(ParseRateError::ZeroDuration(_))));
    }

    #[test]
    fn deserializes_via_serde_adapter() {
        #[derive(serde::Deserialize)]
        struct Wrapper {
            #[serde(deserialize_with = "deserialize_rate")]
            r: f64,
        }
        let w: Wrapper = crate::test_support::parse_yaml("r: 1 per 1s\n").unwrap();
        assert!(approx(w.r, 1.0));
    }
}
