//! Targets pick which nodes/channels an action runs against. YAML shapes:
//!
//! ```yaml
//! target: all                       # keyword: every node/channel
//! target: any                       # keyword: one (resolver picks)
//! target: alice                     # identifier: this one node/channel
//! target:                           # match map: AND of one predicate per attribute
//!   degree: above 10
//!   implementation: cln
//!   capacity: between 500000 1500000
//! ```
//!
//! The match form is a map keyed by attribute name. Use `between <lo> <hi>` for inclusive ranges
//! (it expands to `at_least <lo>` AND `at_most <hi>` at parse time, so it composes with other predicates
//! in the same match without needing a duplicate-key escape hatch).

use crate::predicate::{ChannelPredicate, NodePredicate, parse_channel_predicate_group, parse_node_predicate_group};
use maestro_types::validate_shape;
use serde::de::{Error as DeError, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::marker::PhantomData;

/// Both parse here; per-action semantics decide which is meaningful.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetKeyword {
    All,
    Any,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum NodeTarget {
    Keyword(TargetKeyword),
    Identifier(String),
    Match(Vec<NodePredicate>),
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum ChannelTarget {
    Keyword(TargetKeyword),
    Identifier(String),
    Match(Vec<ChannelPredicate>),
}

trait TargetLike: Sized {
    type Predicate;
    fn from_keyword(k: TargetKeyword) -> Self;
    fn from_identifier(s: String) -> Self;
    fn from_match(preds: Vec<Self::Predicate>) -> Self;
    fn parse_group(attr: &str, raw: &str) -> Result<Vec<Self::Predicate>, String>;
}

impl TargetLike for NodeTarget {
    type Predicate = NodePredicate;
    fn from_keyword(k: TargetKeyword) -> Self {
        NodeTarget::Keyword(k)
    }
    fn from_identifier(s: String) -> Self {
        NodeTarget::Identifier(s)
    }
    fn from_match(p: Vec<NodePredicate>) -> Self {
        NodeTarget::Match(p)
    }
    fn parse_group(attr: &str, raw: &str) -> Result<Vec<NodePredicate>, String> {
        parse_node_predicate_group(attr, raw)
    }
}

impl TargetLike for ChannelTarget {
    type Predicate = ChannelPredicate;
    fn from_keyword(k: TargetKeyword) -> Self {
        ChannelTarget::Keyword(k)
    }
    fn from_identifier(s: String) -> Self {
        ChannelTarget::Identifier(s)
    }
    fn from_match(p: Vec<ChannelPredicate>) -> Self {
        ChannelTarget::Match(p)
    }
    fn parse_group(attr: &str, raw: &str) -> Result<Vec<ChannelPredicate>, String> {
        parse_channel_predicate_group(attr, raw)
    }
}

// Dispatch on YAML node kind: scalar → Keyword/Identifier, mapping → Match.
struct TargetVisitor<T>(PhantomData<fn() -> T>);

impl<'de, T: TargetLike> Visitor<'de> for TargetVisitor<T> {
    type Value = T;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("`all`, `any`, an identifier, or a predicate map")
    }
    fn visit_str<E: DeError>(self, v: &str) -> Result<T, E> {
        match v {
            "all" => Ok(T::from_keyword(TargetKeyword::All)),
            "any" => Ok(T::from_keyword(TargetKeyword::Any)),
            other => {
                validate_shape(other).map_err(E::custom)?;
                Ok(T::from_identifier(other.to_string()))
            }
        }
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<T, M::Error> {
        let mut preds = Vec::new();
        while let Some((attr, raw)) = map.next_entry::<String, String>()? {
            let group = T::parse_group(&attr, &raw).map_err(M::Error::custom)?;
            preds.extend(group);
        }
        if preds.is_empty() {
            return Err(M::Error::custom("predicate map must contain at least one predicate"));
        }
        Ok(T::from_match(preds))
    }
}

impl<'de> Deserialize<'de> for NodeTarget {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(TargetVisitor::<NodeTarget>(PhantomData))
    }
}

impl<'de> Deserialize<'de> for ChannelTarget {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(TargetVisitor::<ChannelTarget>(PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::predicate::Comparison;

    #[test]
    fn keyword_all() {
        let t: NodeTarget = crate::test_support::parse_yaml("all\n").unwrap();
        assert_eq!(t, NodeTarget::Keyword(TargetKeyword::All));
    }

    #[test]
    fn keyword_any() {
        let t: ChannelTarget = crate::test_support::parse_yaml("any\n").unwrap();
        assert_eq!(t, ChannelTarget::Keyword(TargetKeyword::Any));
    }

    #[test]
    fn identifier_string() {
        let t: NodeTarget = crate::test_support::parse_yaml("alice\n").unwrap();
        assert_eq!(t, NodeTarget::Identifier("alice".into()));
    }

    #[test]
    fn rejects_bad_identifier_shape() {
        assert!(crate::test_support::parse_yaml::<NodeTarget>("Alice\n").is_err());
        assert!(crate::test_support::parse_yaml::<NodeTarget>("ali-ce\n").is_err());
    }

    #[test]
    fn rejects_reserved_as_identifier() {
        // `none` is reserved; identifier validation rejects it.
        assert!(crate::test_support::parse_yaml::<NodeTarget>("none\n").is_err());
    }

    #[test]
    fn predicate_map() {
        let yaml = "degree: above 10\nimplementation: cln\n";
        let t: NodeTarget = crate::test_support::parse_yaml(yaml).unwrap();
        match t {
            NodeTarget::Match(preds) => {
                assert_eq!(preds.len(), 2);
                // serde_yaml preserves insertion order in mapping iteration.
                assert!(matches!(preds[0], NodePredicate::Degree { comparison: Comparison::Above, value: 10 }));
                assert!(matches!(preds[1], NodePredicate::Implementation { comparison: Comparison::Equals, .. }));
            }
            other => panic!("expected Match, got {other:?}"),
        }
    }

    #[test]
    fn predicate_map_channel() {
        let yaml = "capacity: above 1000000\nenabled: true\n";
        let t: ChannelTarget = crate::test_support::parse_yaml(yaml).unwrap();
        match t {
            ChannelTarget::Match(preds) => assert_eq!(preds.len(), 2),
            other => panic!("expected Match, got {other:?}"),
        }
    }

    #[test]
    fn metadata_predicate_via_map() {
        // Non-builtin keys fall through to metadata predicates.
        let yaml = "region: us-east\n";
        let t: NodeTarget = crate::test_support::parse_yaml(yaml).unwrap();
        match t {
            NodeTarget::Match(preds) => {
                assert_eq!(preds.len(), 1);
                assert!(matches!(
                    &preds[0],
                    NodePredicate::Metadata { key, value, .. } if key == "region" && value == "us-east"
                ));
            }
            other => panic!("expected Match, got {other:?}"),
        }
    }

    #[test]
    fn rejects_empty_predicate_map() {
        assert!(crate::test_support::parse_yaml::<NodeTarget>("{}\n").is_err());
    }

    // ---------- between sugar ----------------------------------------------------------------------------

    #[test]
    fn between_expands_to_two_predicates() {
        let yaml = "capacity: between 500000 1500000\n";
        let t: ChannelTarget = crate::test_support::parse_yaml(yaml).unwrap();
        match t {
            ChannelTarget::Match(preds) => {
                assert_eq!(preds.len(), 2);
                assert!(matches!(
                    preds[0],
                    ChannelPredicate::Capacity { comparison: Comparison::AtLeast, value: 500_000 }
                ));
                assert!(matches!(
                    preds[1],
                    ChannelPredicate::Capacity { comparison: Comparison::AtMost, value: 1_500_000 }
                ));
            }
            other => panic!("expected Match, got {other:?}"),
        }
    }

    #[test]
    fn between_composes_with_other_attributes() {
        let yaml = "degree: between 3 7\nimplementation: cln\n";
        let t: NodeTarget = crate::test_support::parse_yaml(yaml).unwrap();
        match t {
            NodeTarget::Match(preds) => assert_eq!(preds.len(), 3),
            other => panic!("expected Match, got {other:?}"),
        }
    }

    #[test]
    fn rejects_between_on_non_numeric() {
        let err =
            crate::test_support::parse_yaml::<NodeTarget>("implementation: between cln lnd\n").unwrap_err().to_string();
        assert!(err.contains("between"), "got {err}");
    }
}
