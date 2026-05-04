use serde::de::{Deserialize, Deserializer, Error as DeError};
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ParseDurationError {
    #[error("duration must not be empty")]
    Empty,
    #[error("invalid duration `{input}`: {reason}")]
    Invalid { input: String, reason: String },
}

/// Serde adapter via `humantime`. Accepts `60s`, `5m`, `1h30m`, `1d`, etc.
pub fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse(&s).map_err(D::Error::custom)
}

pub(crate) fn parse(s: &str) -> Result<Duration, ParseDurationError> {
    let s = s.trim();
    if s.is_empty() {
        return Err(ParseDurationError::Empty);
    }
    humantime::parse_duration(s)
        .map_err(|e| ParseDurationError::Invalid { input: s.to_string(), reason: e.to_string() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_seconds() {
        assert_eq!(parse("60s"), Ok(Duration::from_secs(60)));
    }

    #[test]
    fn parses_minutes() {
        assert_eq!(parse("5m"), Ok(Duration::from_secs(300)));
    }

    #[test]
    fn parses_compound() {
        assert_eq!(parse("1h30m"), Ok(Duration::from_secs(5400)));
    }

    #[test]
    fn parses_days() {
        assert_eq!(parse("1d"), Ok(Duration::from_secs(86400)));
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(parse(""), Err(ParseDurationError::Empty));
    }

    #[test]
    fn rejects_invalid() {
        assert!(matches!(parse("not a duration"), Err(ParseDurationError::Invalid { .. })));
    }

    #[derive(serde::Deserialize, Debug)]
    struct Wrapper {
        #[serde(deserialize_with = "deserialize_duration")]
        d: Duration,
    }

    #[test]
    fn deserializes_through_serde() {
        let w: Wrapper = crate::test_support::parse_yaml("d: 1h\n").unwrap();
        assert_eq!(w.d, Duration::from_secs(3600));
    }

    #[test]
    fn deserialize_surfaces_error() {
        let err = crate::test_support::parse_yaml::<Wrapper>("d: bogus\n").unwrap_err();
        assert!(err.to_string().contains("invalid duration"));
    }
}
