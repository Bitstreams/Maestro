use serde::Serialize;
use std::time::Duration;

/// Default `Immediately`; bare YAML keyword `immediately` is the explicit form.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum Start {
    Immediately,
    /// Absolute experiment time.
    At(Duration),
    /// When the named task stops.
    After(String),
}

impl Default for Start {
    fn default() -> Self {
        Start::Immediately
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum Stop {
    OnCompletion,
    /// Whichever fires first: action completes OR duration elapses. This is a max-runtime cap, not a minimum — for a
    /// delay before a downstream task runs, use `Start::At` on that task instead.
    After(Duration),
    /// When the named task ends.
    With(String),
}

impl Default for Stop {
    fn default() -> Self {
        Stop::OnCompletion
    }
}

// Accepts both bare keyword (`immediately`) and a sub-map (`at: 60s` or `after: warmup`).
mod custom_deserialize {
    use super::*;
    use serde::de::{Error as DeError, MapAccess, Visitor};
    use serde::{Deserialize, Deserializer};
    use std::fmt;

    impl<'de> Deserialize<'de> for Start {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserializer.deserialize_any(StartVisitor)
        }
    }

    struct StartVisitor;
    impl<'de> Visitor<'de> for StartVisitor {
        type Value = Start;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("`immediately`, or a single-key sub-map with `at: <duration>` or `after: <task_name>`")
        }
        fn visit_str<E: DeError>(self, v: &str) -> Result<Start, E> {
            match v {
                "immediately" => Ok(Start::Immediately),
                other => Err(E::custom(format!("unknown start keyword `{other}`; expected `immediately`"))),
            }
        }
        fn visit_map<M>(self, mut map: M) -> Result<Start, M::Error>
        where
            M: MapAccess<'de>,
        {
            let key: String = map.next_key()?.ok_or_else(|| M::Error::custom("empty start map"))?;
            let result = match key.as_str() {
                "at" => {
                    let s: String = map.next_value()?;
                    let dur = crate::time::parse(&s).map_err(M::Error::custom)?;
                    Ok(Start::At(dur))
                }
                "after" => {
                    let task: String = map.next_value()?;
                    Ok(Start::After(task))
                }
                "immediately" => {
                    let _: serde::de::IgnoredAny = map.next_value()?;
                    Ok(Start::Immediately)
                }
                other => Err(M::Error::custom(format!("unknown start variant `{other}`; expected `at` or `after`"))),
            };
            if let Some(extra) = map.next_key::<String>()? {
                return Err(M::Error::custom(format!("start has extra key `{extra}`; only one variant allowed")));
            }
            result
        }
    }

    impl<'de> Deserialize<'de> for Stop {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserializer.deserialize_any(StopVisitor)
        }
    }

    struct StopVisitor;
    impl<'de> Visitor<'de> for StopVisitor {
        type Value = Stop;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("`on_completion`, or a single-key sub-map with `after: <duration>` or `with: <task_name>`")
        }
        fn visit_str<E: DeError>(self, v: &str) -> Result<Stop, E> {
            match v {
                "on_completion" => Ok(Stop::OnCompletion),
                other => Err(E::custom(format!("unknown stop keyword `{other}`; expected `on_completion`"))),
            }
        }
        fn visit_map<M>(self, mut map: M) -> Result<Stop, M::Error>
        where
            M: MapAccess<'de>,
        {
            let key: String = map.next_key()?.ok_or_else(|| M::Error::custom("empty stop map"))?;
            let result = match key.as_str() {
                "after" => {
                    let s: String = map.next_value()?;
                    let dur = crate::time::parse(&s).map_err(M::Error::custom)?;
                    Ok(Stop::After(dur))
                }
                "with" => {
                    let task: String = map.next_value()?;
                    Ok(Stop::With(task))
                }
                "on_completion" => {
                    let _: serde::de::IgnoredAny = map.next_value()?;
                    Ok(Stop::OnCompletion)
                }
                other => Err(M::Error::custom(format!("unknown stop variant `{other}`; expected `after` or `with`"))),
            };
            if let Some(extra) = map.next_key::<String>()? {
                return Err(M::Error::custom(format!("stop has extra key `{extra}`; only one variant allowed")));
            }
            result
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_immediately_bare() {
        let s: Start = crate::test_support::parse_yaml("immediately\n").unwrap();
        assert_eq!(s, Start::Immediately);
    }

    #[test]
    fn start_at_duration() {
        let s: Start = crate::test_support::parse_yaml("at: 60s\n").unwrap();
        assert_eq!(s, Start::At(Duration::from_secs(60)));
    }

    #[test]
    fn start_after_task() {
        let s: Start = crate::test_support::parse_yaml("after: warmup\n").unwrap();
        assert_eq!(s, Start::After("warmup".into()));
    }

    #[test]
    fn start_rejects_unknown_keyword() {
        assert!(crate::test_support::parse_yaml::<Start>("eventually\n").is_err());
    }

    #[test]
    fn start_rejects_unknown_variant() {
        assert!(crate::test_support::parse_yaml::<Start>("when: noon\n").is_err());
    }

    #[test]
    fn stop_on_completion_bare() {
        let s: Stop = crate::test_support::parse_yaml("on_completion\n").unwrap();
        assert_eq!(s, Stop::OnCompletion);
    }

    #[test]
    fn stop_after_duration() {
        let s: Stop = crate::test_support::parse_yaml("after: 60s\n").unwrap();
        assert_eq!(s, Stop::After(Duration::from_secs(60)));
    }

    #[test]
    fn stop_with_task() {
        let s: Stop = crate::test_support::parse_yaml("with: warmup\n").unwrap();
        assert_eq!(s, Stop::With("warmup".into()));
    }
}
