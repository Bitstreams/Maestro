use crate::action::Action;
use crate::lifecycle::{Start, Stop};
use maestro_types::deserialize_shape;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    #[serde(deserialize_with = "deserialize_shape")]
    pub name: String,
    #[serde(default)]
    pub start: Start,
    #[serde(default)]
    pub stop: Stop,
    pub action: Action,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn parses_minimal_task() {
        let yaml = r#"
name: warmup
action:
  payment:
    source: alice
    destination: bob
    amount: { constant: 100 }
"#;
        let t: Task = crate::test_support::parse_yaml(yaml).unwrap();
        assert_eq!(t.name, "warmup");
        assert_eq!(t.start, Start::Immediately);
        assert_eq!(t.stop, Stop::OnCompletion);
    }

    #[test]
    fn parses_lifecycle() {
        let yaml = r#"
name: main
start:
  after: warmup
stop:
  after: 60s
action:
  payment:
    source: any
    destination: any
    amount: { constant: 100 }
    rate: 1 per 1s
    count: 60
"#;
        let t: Task = crate::test_support::parse_yaml(yaml).unwrap();
        assert_eq!(t.start, Start::After("warmup".into()));
        assert_eq!(t.stop, Stop::After(Duration::from_secs(60)));
    }

    #[test]
    fn rejects_bad_name() {
        let yaml = r#"
name: Warmup
action:
  payment:
    source: a
    destination: b
    amount: { constant: 1 }
"#;
        assert!(crate::test_support::parse_yaml::<Task>(yaml).is_err());
    }
}
