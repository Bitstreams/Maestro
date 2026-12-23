use crate::distribution::Distribution;
use crate::target::{ChannelTarget, NodeTarget};
use crate::time::deserialize_duration;
use maestro_types::{ChannelPolicy, Close, Implementation, StopMode, deserialize_shape};
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize};
use std::time::Duration;

/// Externally tagged — the YAML key names the variant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Payment(Payment),
    AddNode(AddNode),
    RemoveNode(RemoveNode),
    StartNode(StartNode),
    StopNode(StopNode),
    OpenChannel(OpenChannel),
    CloseChannel(CloseChannel),
    SetChannelPolicy(SetChannelPolicy),
    MineBlocks(MineBlocks),
    Wait(Wait),
    Snapshot(Snapshot),
}

/// No `rate` → one-shot. With `rate` → Poisson stream until `count` or task stop.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payment {
    pub source: NodeTarget,
    pub destination: NodeTarget,
    pub amount: Distribution,
    #[serde(default, deserialize_with = "deserialize_optional_rate")]
    pub rate: Option<f64>,
    #[serde(default)]
    pub count: Option<u32>,
}

fn deserialize_optional_rate<'de, D>(d: D) -> Result<Option<f64>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(d)?;
    match opt {
        None => Ok(None),
        Some(s) => crate::rate::parse(&s).map(Some).map_err(D::Error::custom),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddNode {
    #[serde(deserialize_with = "deserialize_shape")]
    pub identifier: String,
    pub implementation: Implementation,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveNode {
    pub target: NodeTarget,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartNode {
    pub target: NodeTarget,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopNode {
    pub target: NodeTarget,
    #[serde(default)]
    pub mode: StopMode,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenChannel {
    #[serde(deserialize_with = "deserialize_shape")]
    pub source: String,
    #[serde(deserialize_with = "deserialize_shape")]
    pub destination: String,
    pub capacity: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseChannel {
    #[serde(deserialize_with = "deserialize_shape")]
    pub identifier: String,
    #[serde(default)]
    pub kind: Close,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetChannelPolicy {
    pub target: ChannelTarget,
    #[serde(default)]
    pub fee_base: Option<u32>,
    #[serde(default)]
    pub fee_per_million: Option<u32>,
    #[serde(default)]
    pub htlc_minimum: Option<u64>,
    #[serde(default)]
    pub htlc_maximum: Option<u64>,
    #[serde(default)]
    pub cltv_expiry_delta: Option<u16>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

impl SetChannelPolicy {
    pub fn has_any_field(&self) -> bool {
        self.fee_base.is_some()
            || self.fee_per_million.is_some()
            || self.htlc_minimum.is_some()
            || self.htlc_maximum.is_some()
            || self.cltv_expiry_delta.is_some()
            || self.enabled.is_some()
    }

    /// `current` with every `Some` field overlaid.
    pub fn overlay(&self, current: &ChannelPolicy) -> ChannelPolicy {
        ChannelPolicy {
            fee_base: self.fee_base.unwrap_or(current.fee_base),
            fee_per_million: self.fee_per_million.unwrap_or(current.fee_per_million),
            htlc_minimum: self.htlc_minimum.unwrap_or(current.htlc_minimum),
            htlc_maximum: self.htlc_maximum.unwrap_or(current.htlc_maximum),
            cltv_expiry_delta: self.cltv_expiry_delta.unwrap_or(current.cltv_expiry_delta),
            enabled: self.enabled.unwrap_or(current.enabled),
            ..current.clone()
        }
    }
}

/// Either `count` (one-shot, mine N back-to-back) or `rate` (Poisson stream until cancelled). Exactly one must be set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "MineBlocksRaw")]
pub struct MineBlocks {
    pub count: Option<u32>,
    pub rate: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MineBlocksRaw {
    #[serde(default)]
    count: Option<u32>,
    #[serde(default, deserialize_with = "deserialize_optional_rate")]
    rate: Option<f64>,
}

impl TryFrom<MineBlocksRaw> for MineBlocks {
    type Error = String;
    fn try_from(r: MineBlocksRaw) -> Result<Self, Self::Error> {
        match (r.count, r.rate) {
            (Some(_), Some(_)) => Err("mine_blocks: `count` and `rate` are mutually exclusive".into()),
            (None, None) => Err("mine_blocks: exactly one of `count` or `rate` must be set".into()),
            _ => Ok(MineBlocks { count: r.count, rate: r.rate }),
        }
    }
}

/// Sleep `duration`, emit nothing. A no-op pacing element — let gossip drift, let confirmations pile up, space
/// scheduled events. Honors task cancellation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Wait {
    #[serde(deserialize_with = "deserialize_duration")]
    pub duration: Duration,
}

/// Capture ground truth + per-observer beliefs + Brier into `<task>/{topology,beliefs,brier}.json`. `target` selects
/// observers. Pair with `wait` for a drift-vs-time series. See `docs/SPEC.md` §7.11.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub target: NodeTarget,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::target::TargetKeyword;

    #[test]
    fn payment_one_shot() {
        let yaml = r#"
payment:
  source: alice
  destination: bob
  amount:
    constant: 1000
"#;
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Payment(p) => {
                assert_eq!(p.source, NodeTarget::Identifier("alice".into()));
                assert_eq!(p.destination, NodeTarget::Identifier("bob".into()));
                assert_eq!(p.amount, Distribution::Constant(1000.0));
                assert_eq!(p.rate, None);
                assert_eq!(p.count, None);
            }
            other => panic!("expected Payment, got {other:?}"),
        }
    }

    #[test]
    fn payment_streaming() {
        let yaml = r#"
payment:
  source: any
  destination: any
  amount:
    log_normal:
      mu: 16.1
      sigma: 0.5
  rate: 0.5 per 1s
  count: 500
"#;
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Payment(p) => {
                assert_eq!(p.source, NodeTarget::Keyword(TargetKeyword::Any));
                assert_eq!(p.rate, Some(0.5));
                assert_eq!(p.count, Some(500));
            }
            other => panic!("expected Payment, got {other:?}"),
        }
    }

    #[test]
    fn payment_rate_per_minute_yields_correct_events_per_second() {
        let yaml = "payment:\n  source: any\n  destination: any\n  amount:\n    constant: 1000\n  rate: 30 per 1m\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Payment(p) => {
                // 30 per minute = 0.5 events/sec.
                assert!((p.rate.unwrap() - 0.5).abs() < 1e-9);
            }
            other => panic!("expected Payment, got {other:?}"),
        }
    }

    #[test]
    fn payment_rate_sub_second_period() {
        // 1 per 100ms → 10 events/sec; verifies humantime accepts sub-second units in rate.
        let yaml = "payment:\n  source: any\n  destination: any\n  amount:\n    constant: 1\n  rate: 1 per 100ms\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Payment(p) => assert!((p.rate.unwrap() - 10.0).abs() < 1e-9),
            other => panic!("expected Payment, got {other:?}"),
        }
    }

    #[test]
    fn payment_rate_rejects_slash_form() {
        let yaml = "payment:\n  source: any\n  destination: any\n  amount:\n    constant: 1\n  rate: 5/s\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }

    #[test]
    fn add_node() {
        let yaml = r#"
add_node:
  identifier: eve
  implementation: cln
"#;
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::AddNode(AddNode { identifier, implementation }) => {
                assert_eq!(identifier, "eve");
                assert_eq!(implementation, Implementation::Cln);
            }
            other => panic!("expected AddNode, got {other:?}"),
        }
    }

    #[test]
    fn add_node_rejects_bad_identifier() {
        let yaml = "add_node:\n  identifier: Eve\n  implementation: cln\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }

    #[test]
    fn stop_node_default_graceful() {
        let yaml = "stop_node:\n  target: alice\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::StopNode(s) => assert_eq!(s.mode, StopMode::Graceful),
            other => panic!("expected StopNode, got {other:?}"),
        }
    }

    #[test]
    fn stop_node_crash() {
        let yaml = "stop_node:\n  target: alice\n  mode: crash\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::StopNode(s) => assert_eq!(s.mode, StopMode::Crash),
            other => panic!("expected StopNode, got {other:?}"),
        }
    }

    #[test]
    fn open_channel() {
        let yaml = r#"
open_channel:
  source: alice
  destination: bob
  capacity: 1000000
"#;
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::OpenChannel(o) => {
                assert_eq!(o.source, "alice");
                assert_eq!(o.destination, "bob");
                assert_eq!(o.capacity, 1_000_000);
            }
            other => panic!("expected OpenChannel, got {other:?}"),
        }
    }

    #[test]
    fn close_channel_default_cooperative() {
        let yaml = "close_channel:\n  identifier: ch_42\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::CloseChannel(c) => {
                assert_eq!(c.identifier, "ch_42");
                assert_eq!(c.kind, Close::Cooperative);
            }
            other => panic!("expected CloseChannel, got {other:?}"),
        }
    }

    #[test]
    fn set_channel_policy_partial() {
        let yaml = "set_channel_policy:\n  target: all\n  fee_per_million: 250\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::SetChannelPolicy(p) => {
                assert!(p.has_any_field());
                assert_eq!(p.fee_per_million, Some(250));
                assert_eq!(p.fee_base, None);
            }
            other => panic!("expected SetChannelPolicy, got {other:?}"),
        }
    }

    #[test]
    fn set_channel_policy_empty_has_any_field_false() {
        let yaml = "set_channel_policy:\n  target: all\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::SetChannelPolicy(p) => assert!(!p.has_any_field()),
            other => panic!("expected SetChannelPolicy, got {other:?}"),
        }
    }

    #[test]
    fn set_channel_policy_full_all_fields_parse() {
        // Every settable policy field with non-default values. Catches accidental renames or removals.
        let yaml = r#"
set_channel_policy:
  target: all
  fee_base: 1000
  fee_per_million: 250
  htlc_minimum: 1
  htlc_maximum: 990000000
  cltv_expiry_delta: 40
  enabled: false
"#;
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::SetChannelPolicy(p) => {
                assert_eq!(p.fee_base, Some(1000));
                assert_eq!(p.fee_per_million, Some(250));
                assert_eq!(p.htlc_minimum, Some(1));
                assert_eq!(p.htlc_maximum, Some(990_000_000));
                assert_eq!(p.cltv_expiry_delta, Some(40));
                assert_eq!(p.enabled, Some(false));
                assert!(p.has_any_field());
            }
            other => panic!("expected SetChannelPolicy, got {other:?}"),
        }
    }

    #[test]
    fn mine_blocks_count() {
        let yaml = "mine_blocks:\n  count: 6\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::MineBlocks(m) => {
                assert_eq!(m.count, Some(6));
                assert_eq!(m.rate, None);
            }
            other => panic!("expected MineBlocks, got {other:?}"),
        }
    }

    #[test]
    fn mine_blocks_rate() {
        let yaml = "mine_blocks:\n  rate: 6 per 1h\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::MineBlocks(m) => {
                assert_eq!(m.count, None);
                // 6 per 1h = 6/3600 per second ≈ 0.001667
                let r = m.rate.expect("rate set");
                assert!((r - (6.0 / 3600.0)).abs() < 1e-9);
            }
            other => panic!("expected MineBlocks, got {other:?}"),
        }
    }

    #[test]
    fn mine_blocks_rate_per_minute() {
        let yaml = "mine_blocks:\n  rate: 1 per 1m\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::MineBlocks(m) => {
                let r = m.rate.expect("rate set");
                assert!((r - (1.0 / 60.0)).abs() < 1e-9);
            }
            other => panic!("expected MineBlocks, got {other:?}"),
        }
    }

    #[test]
    fn mine_blocks_rejects_both_count_and_rate() {
        let yaml = "mine_blocks:\n  count: 5\n  rate: 6 per 1h\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }

    #[test]
    fn mine_blocks_rejects_neither() {
        let yaml = "mine_blocks: {}\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }

    #[test]
    fn wait() {
        let yaml = "wait:\n  duration: 5m\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Wait(w) => assert_eq!(w.duration, Duration::from_secs(300)),
            other => panic!("expected Wait, got {other:?}"),
        }
    }

    #[test]
    fn wait_rejects_empty_duration() {
        let yaml = "wait:\n  duration: \"\"\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }

    #[test]
    fn snapshot_all() {
        let yaml = "snapshot:\n  target: all\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Snapshot(s) => assert_eq!(s.target, NodeTarget::Keyword(TargetKeyword::All)),
            other => panic!("expected Snapshot, got {other:?}"),
        }
    }

    #[test]
    fn snapshot_identifier() {
        let yaml = "snapshot:\n  target: alice\n";
        let a: Action = crate::test_support::parse_yaml(yaml).unwrap();
        match a {
            Action::Snapshot(s) => assert_eq!(s.target, NodeTarget::Identifier("alice".into())),
            other => panic!("expected Snapshot, got {other:?}"),
        }
    }

    #[test]
    fn rejects_unknown_action() {
        let yaml = "do_thing:\n  with: stuff\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }

    #[test]
    fn rejects_unknown_field() {
        let yaml = "payment:\n  source: a\n  destination: b\n  amount:\n    constant: 1\n  bonus: yes\n";
        assert!(crate::test_support::parse_yaml::<Action>(yaml).is_err());
    }
}
