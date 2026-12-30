//! Predicates filter targets by attribute value.
//!
//! Inside a `Match` target, each predicate is `<attribute>: <expression>`. `<expression>` is one of:
//!
//! ```text
//!   <value>                  # implicit equals
//!   equals <value>           # explicit equals
//!   not <value>              # not-equals
//!   above <value>            # strict greater  (numeric attrs only)
//!   below <value>            # strict less     (numeric attrs only)
//!   at_least <value>         # inclusive lower (numeric attrs only)
//!   at_most <value>          # inclusive upper (numeric attrs only)
//!   between <lo> <hi>        # inclusive range — sugar for `at_least <lo>` AND `at_most <hi>`
//! ```
//!
//! `between` is YAML-layer sugar: it expands at parse time into two AND-joined predicates. Anything that
//! isn't a built-in attribute falls through to a metadata lookup on the node's / channel's metadata map;
//! metadata values are strings, so only `equals` and `not` apply.
//!
//! The crate-level parser entry points are [`parse_node_predicate_group`] and
//! [`parse_channel_predicate_group`]. Both return a `Vec` because `between` expands to two predicates.

use maestro_types::Implementation;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Comparison {
    Equals,
    NotEquals,
    Above,
    Below,
    /// Inclusive lower bound (`x ≥ value`). YAML keyword: `at_least`.
    AtLeast,
    /// Inclusive upper bound (`x ≤ value`). YAML keyword: `at_most`.
    AtMost,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum NodePredicate {
    Implementation { comparison: Comparison, value: Implementation },
    Online { comparison: Comparison, value: bool },
    Degree { comparison: Comparison, value: u32 },
    OutDegree { comparison: Comparison, value: u32 },
    InDegree { comparison: Comparison, value: u32 },
    Metadata { key: String, comparison: Comparison, value: String },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum ChannelPredicate {
    Capacity { comparison: Comparison, value: u64 },
    Closed { comparison: Comparison, value: bool },
    ForwardsCount { comparison: Comparison, value: u64 },
    Balance { comparison: Comparison, value: u64 },
    FeeBase { comparison: Comparison, value: u32 },
    FeePerMillion { comparison: Comparison, value: u32 },
    HtlcMinimum { comparison: Comparison, value: u64 },
    HtlcMaximum { comparison: Comparison, value: u64 },
    CltvExpiryDelta { comparison: Comparison, value: u16 },
    Enabled { comparison: Comparison, value: bool },
    MaxAcceptedHtlcs { comparison: Comparison, value: u16 },
    MaxHtlcValueInFlight { comparison: Comparison, value: u64 },
    Metadata { key: String, comparison: Comparison, value: String },
}

// Operators must be space-delimited: `above 10` is op+value, `above_average` is just a bare value.
// `equals` is accepted explicitly (`equals 10`) and is also the implicit default when no op word is present.
// `at_least` / `at_most` are inclusive bounds (`≥` / `≤`); numeric-only.
// `between` is handled separately by `parse_between` because it takes two values.
fn split_op(s: &str) -> (Comparison, &str) {
    for (op_word, op) in [
        ("above ", Comparison::Above),
        ("below ", Comparison::Below),
        ("at_least ", Comparison::AtLeast),
        ("at_most ", Comparison::AtMost),
        ("not ", Comparison::NotEquals),
        ("equals ", Comparison::Equals),
    ] {
        if let Some(rest) = s.strip_prefix(op_word) {
            return (op, rest.trim_start());
        }
    }
    (Comparison::Equals, s)
}

/// Recognize `between <lo> <hi>`. Returns `Ok(Some((lo, hi)))` on a match, `Ok(None)` if `s` doesn't start
/// with the `between ` keyword, and `Err` if the keyword is present but the value count is wrong.
fn parse_between(s: &str) -> Result<Option<(&str, &str)>, String> {
    let Some(rest) = s.strip_prefix("between ") else { return Ok(None) };
    let toks: Vec<&str> = rest.split_whitespace().collect();
    match toks.as_slice() {
        [lo, hi] => Ok(Some((lo, hi))),
        _ => Err(format!(
            "`between` expects exactly two values (`between <lower> <upper>`); got {} value(s) in `{rest}`",
            toks.len()
        )),
    }
}

fn parse_u32(input: &str, attr: &str) -> Result<u32, String> {
    input.parse::<u32>().map_err(|_| format!("`{attr}` expects an unsigned integer (u32), got `{input}`"))
}

fn parse_u16(input: &str, attr: &str) -> Result<u16, String> {
    input.parse::<u16>().map_err(|_| format!("`{attr}` expects an unsigned integer (u16), got `{input}`"))
}

fn parse_u64(input: &str, attr: &str) -> Result<u64, String> {
    input.parse::<u64>().map_err(|_| format!("`{attr}` expects an unsigned integer (u64), got `{input}`"))
}

fn parse_bool(input: &str, attr: &str) -> Result<bool, String> {
    match input {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("`{attr}` expects `true` or `false`, got `{input}`")),
    }
}

fn parse_implementation(input: &str, attr: &str) -> Result<Implementation, String> {
    match input {
        "cln" => Ok(Implementation::Cln),
        "lnd" => Ok(Implementation::Lnd),
        "ldk" => Ok(Implementation::Ldk),
        _ => Err(format!("`{attr}` expects `cln`, `lnd` or `ldk`, got `{input}`")),
    }
}

fn ensure_equality_op(op: Comparison, attr: &str) -> Result<(), String> {
    match op {
        Comparison::Equals | Comparison::NotEquals => Ok(()),
        Comparison::Above | Comparison::Below | Comparison::AtLeast | Comparison::AtMost => Err(format!(
            "`{attr}` only supports `equals` and `not`; got numeric comparator `above`/`below`/`at_least`/`at_most`"
        )),
    }
}

/// Parse one YAML entry into one or more predicates. `between A B` expands to two predicates
/// (`AtLeast A` AND `AtMost B`); every other form produces exactly one.
pub(crate) fn parse_node_predicate_group(attr: &str, raw: &str) -> Result<Vec<NodePredicate>, String> {
    if let Some((lo, hi)) = parse_between(raw)? {
        return between_node(attr, lo, hi);
    }
    let (op, val) = split_op(raw);
    Ok(vec![build_node_pred(attr, op, val)?])
}

pub(crate) fn parse_channel_predicate_group(attr: &str, raw: &str) -> Result<Vec<ChannelPredicate>, String> {
    if let Some((lo, hi)) = parse_between(raw)? {
        return between_channel(attr, lo, hi);
    }
    let (op, val) = split_op(raw);
    Ok(vec![build_channel_pred(attr, op, val)?])
}

fn between_node(attr: &str, lo: &str, hi: &str) -> Result<Vec<NodePredicate>, String> {
    match attr {
        "degree" | "out_degree" | "in_degree" => {
            Ok(vec![build_node_pred(attr, Comparison::AtLeast, lo)?, build_node_pred(attr, Comparison::AtMost, hi)?])
        }
        _ => Err(format!("`{attr}` does not support `between`; numeric attributes only")),
    }
}

fn between_channel(attr: &str, lo: &str, hi: &str) -> Result<Vec<ChannelPredicate>, String> {
    match attr {
        "capacity"
        | "forwards_count"
        | "balance"
        | "fee_base"
        | "fee_per_million"
        | "htlc_minimum"
        | "htlc_maximum"
        | "cltv_expiry_delta"
        | "max_accepted_htlcs"
        | "max_htlc_value_in_flight" => Ok(vec![
            build_channel_pred(attr, Comparison::AtLeast, lo)?,
            build_channel_pred(attr, Comparison::AtMost, hi)?,
        ]),
        _ => Err(format!("`{attr}` does not support `between`; numeric attributes only")),
    }
}

fn build_node_pred(attr: &str, op: Comparison, val: &str) -> Result<NodePredicate, String> {
    use NodePredicate::*;
    match attr {
        "implementation" => {
            ensure_equality_op(op, attr)?;
            Ok(Implementation { comparison: op, value: parse_implementation(val, attr)? })
        }
        "online" => {
            ensure_equality_op(op, attr)?;
            Ok(Online { comparison: op, value: parse_bool(val, attr)? })
        }
        "degree" => Ok(Degree { comparison: op, value: parse_u32(val, attr)? }),
        "out_degree" => Ok(OutDegree { comparison: op, value: parse_u32(val, attr)? }),
        "in_degree" => Ok(InDegree { comparison: op, value: parse_u32(val, attr)? }),
        other => {
            ensure_equality_op(op, attr)?;
            Ok(Metadata { key: other.to_string(), comparison: op, value: val.to_string() })
        }
    }
}

fn build_channel_pred(attr: &str, op: Comparison, val: &str) -> Result<ChannelPredicate, String> {
    use ChannelPredicate::*;
    match attr {
        "capacity" => Ok(Capacity { comparison: op, value: parse_u64(val, attr)? }),
        "closed" => {
            ensure_equality_op(op, attr)?;
            Ok(Closed { comparison: op, value: parse_bool(val, attr)? })
        }
        "forwards_count" => Ok(ForwardsCount { comparison: op, value: parse_u64(val, attr)? }),
        "balance" => Ok(Balance { comparison: op, value: parse_u64(val, attr)? }),
        "fee_base" => Ok(FeeBase { comparison: op, value: parse_u32(val, attr)? }),
        "fee_per_million" => Ok(FeePerMillion { comparison: op, value: parse_u32(val, attr)? }),
        "htlc_minimum" => Ok(HtlcMinimum { comparison: op, value: parse_u64(val, attr)? }),
        "htlc_maximum" => Ok(HtlcMaximum { comparison: op, value: parse_u64(val, attr)? }),
        "cltv_expiry_delta" => Ok(CltvExpiryDelta { comparison: op, value: parse_u16(val, attr)? }),
        "enabled" => {
            ensure_equality_op(op, attr)?;
            Ok(Enabled { comparison: op, value: parse_bool(val, attr)? })
        }
        "max_accepted_htlcs" => Ok(MaxAcceptedHtlcs { comparison: op, value: parse_u16(val, attr)? }),
        "max_htlc_value_in_flight" => Ok(MaxHtlcValueInFlight { comparison: op, value: parse_u64(val, attr)? }),
        other => {
            ensure_equality_op(op, attr)?;
            Ok(Metadata { key: other.to_string(), comparison: op, value: val.to_string() })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Test helper: parse one (attr, raw) pair and assert a single-predicate result. Used by every test that
    /// expects exactly one predicate; tests asserting `between`-style multi-predicate output use
    /// `parse_node_predicate_group` directly.
    fn parse_node(attr: &str, raw: &str) -> NodePredicate {
        let mut group = parse_node_predicate_group(attr, raw).expect("parse node predicate");
        assert_eq!(group.len(), 1, "test helper expects single-predicate output for `{attr}: {raw}`");
        group.remove(0)
    }

    fn parse_channel(attr: &str, raw: &str) -> ChannelPredicate {
        let mut group = parse_channel_predicate_group(attr, raw).expect("parse channel predicate");
        assert_eq!(group.len(), 1, "test helper expects single-predicate output for `{attr}: {raw}`");
        group.remove(0)
    }

    #[test]
    fn implicit_equals_implementation() {
        let p = parse_node("implementation", "cln");
        assert_eq!(p, NodePredicate::Implementation { comparison: Comparison::Equals, value: Implementation::Cln });
    }

    #[test]
    fn implicit_equals_bool() {
        let p = parse_node("online", "true");
        assert_eq!(p, NodePredicate::Online { comparison: Comparison::Equals, value: true });
    }

    #[test]
    fn above_numeric() {
        let p = parse_node("degree", "above 10");
        assert_eq!(p, NodePredicate::Degree { comparison: Comparison::Above, value: 10 });
    }

    #[test]
    fn below_numeric() {
        let p = parse_channel("capacity", "below 1000000");
        assert_eq!(p, ChannelPredicate::Capacity { comparison: Comparison::Below, value: 1_000_000 });
    }

    #[test]
    fn not_equals() {
        let p = parse_node("implementation", "not lnd");
        assert_eq!(p, NodePredicate::Implementation { comparison: Comparison::NotEquals, value: Implementation::Lnd });
    }

    #[test]
    fn explicit_equals_keyword() {
        let p = parse_node("degree", "equals 10");
        assert_eq!(p, NodePredicate::Degree { comparison: Comparison::Equals, value: 10 });
        let p = parse_node("implementation", "equals cln");
        assert_eq!(p, NodePredicate::Implementation { comparison: Comparison::Equals, value: Implementation::Cln });
        let p = parse_node("online", "equals true");
        assert_eq!(p, NodePredicate::Online { comparison: Comparison::Equals, value: true });
    }

    #[test]
    fn at_least_and_at_most_inclusive_bounds() {
        let p = parse_node("degree", "at_least 5");
        assert_eq!(p, NodePredicate::Degree { comparison: Comparison::AtLeast, value: 5 });
        let p = parse_channel("capacity", "at_most 1000000");
        assert_eq!(p, ChannelPredicate::Capacity { comparison: Comparison::AtMost, value: 1_000_000 });
    }

    #[test]
    fn rejects_at_least_on_non_numeric_attribute() {
        let err = parse_node_predicate_group("implementation", "at_least cln").unwrap_err();
        assert!(err.contains("at_least"), "got {err}");
        let err = parse_node_predicate_group("online", "at_most true").unwrap_err();
        assert!(err.contains("at_most"), "got {err}");
    }

    #[test]
    fn underscore_after_above_means_implicit_equals() {
        // `above_average` is a bare value (no space) — a metadata predicate with implicit equals.
        let p = parse_channel("tier", "above_average");
        assert_eq!(
            p,
            ChannelPredicate::Metadata {
                key: "tier".into(),
                comparison: Comparison::Equals,
                value: "above_average".into(),
            }
        );
    }

    #[test]
    fn unknown_attribute_becomes_metadata_predicate() {
        // Anything that isn't a built-in falls through to a metadata lookup at evaluation time.
        let n = parse_node("frobnicate", "yes");
        assert_eq!(
            n,
            NodePredicate::Metadata { key: "frobnicate".into(), comparison: Comparison::Equals, value: "yes".into() }
        );
        let c = parse_channel("zonk", "5");
        assert_eq!(
            c,
            ChannelPredicate::Metadata { key: "zonk".into(), comparison: Comparison::Equals, value: "5".into() }
        );
    }

    #[test]
    fn rejects_above_on_string_attribute() {
        let err = parse_node_predicate_group("implementation", "above cln").unwrap_err();
        assert!(err.contains("above"), "got {err}");
    }

    #[test]
    fn rejects_above_on_bool_attribute() {
        let err = parse_channel_predicate_group("enabled", "above true").unwrap_err();
        assert!(err.contains("above"), "got {err}");
    }

    #[test]
    fn rejects_bad_numeric() {
        let err = parse_node_predicate_group("degree", "above ten").unwrap_err();
        assert!(err.contains("u32"), "got {err}");
    }

    #[test]
    fn metadata_predicate_flat_form() {
        let p = parse_node("region", "us-east");
        assert_eq!(
            p,
            NodePredicate::Metadata { key: "region".into(), comparison: Comparison::Equals, value: "us-east".into() }
        );
    }

    #[test]
    fn metadata_with_not_operator() {
        let p = parse_node("region", "not us-east");
        assert_eq!(
            p,
            NodePredicate::Metadata {
                key: "region".into(),
                comparison: Comparison::NotEquals,
                value: "us-east".into(),
            }
        );
    }

    #[test]
    fn metadata_rejects_numeric_operators() {
        // Metadata values are strings — numeric comparators are nonsense.
        let err = parse_node_predicate_group("region", "above us-east").unwrap_err();
        assert!(err.contains("above"), "got {err}");
    }

    #[test]
    fn channel_predicate_fee_per_million_parses() {
        let p = parse_channel("fee_per_million", "above 100");
        assert_eq!(p, ChannelPredicate::FeePerMillion { comparison: Comparison::Above, value: 100 });
        let p = parse_channel("fee_per_million", "at_most 500");
        assert_eq!(p, ChannelPredicate::FeePerMillion { comparison: Comparison::AtMost, value: 500 });
        let p = parse_channel("fee_per_million", "250");
        assert_eq!(p, ChannelPredicate::FeePerMillion { comparison: Comparison::Equals, value: 250 });
    }

    #[test]
    fn at_least_on_every_numeric_node_attribute() {
        for attr in ["degree", "out_degree", "in_degree"] {
            let p = parse_node(attr, "at_least 5");
            let comparison = match &p {
                NodePredicate::Degree { comparison, .. }
                | NodePredicate::OutDegree { comparison, .. }
                | NodePredicate::InDegree { comparison, .. } => *comparison,
                other => panic!("unexpected variant for `{attr}`: {other:?}"),
            };
            assert_eq!(comparison, Comparison::AtLeast);
        }
    }

    #[test]
    fn at_most_on_every_numeric_channel_attribute() {
        for (attr, expected) in [
            ("capacity", "Capacity"),
            ("forwards_count", "ForwardsCount"),
            ("balance", "Balance"),
            ("fee_base", "FeeBase"),
            ("fee_per_million", "FeePerMillion"),
            ("htlc_minimum", "HtlcMinimum"),
            ("htlc_maximum", "HtlcMaximum"),
            ("cltv_expiry_delta", "CltvExpiryDelta"),
            ("max_accepted_htlcs", "MaxAcceptedHtlcs"),
            ("max_htlc_value_in_flight", "MaxHtlcValueInFlight"),
        ] {
            let p = parse_channel(attr, "at_most 100");
            let debug = format!("{p:?}");
            assert!(
                debug.starts_with(expected) && debug.contains("AtMost"),
                "expected `{expected}` with AtMost for `{attr}`, got {debug}"
            );
        }
    }

    #[test]
    fn metadata_explicit_equals_keyword_works() {
        let p = parse_node("region", "equals us-east");
        assert_eq!(
            p,
            NodePredicate::Metadata { key: "region".into(), comparison: Comparison::Equals, value: "us-east".into() }
        );
    }

    // ---------- between sugar ------------------------------------------------------------------

    #[test]
    fn between_node_expands_to_at_least_and_at_most() {
        let group = parse_node_predicate_group("degree", "between 5 10").unwrap();
        assert_eq!(
            group,
            vec![
                NodePredicate::Degree { comparison: Comparison::AtLeast, value: 5 },
                NodePredicate::Degree { comparison: Comparison::AtMost, value: 10 },
            ]
        );
    }

    #[test]
    fn between_channel_expands_to_at_least_and_at_most() {
        let group = parse_channel_predicate_group("capacity", "between 500000 1500000").unwrap();
        assert_eq!(
            group,
            vec![
                ChannelPredicate::Capacity { comparison: Comparison::AtLeast, value: 500_000 },
                ChannelPredicate::Capacity { comparison: Comparison::AtMost, value: 1_500_000 },
            ]
        );
    }

    #[test]
    fn between_rejects_non_numeric_attribute() {
        let err = parse_node_predicate_group("implementation", "between cln lnd").unwrap_err();
        assert!(err.contains("between"), "got {err}");
        let err = parse_channel_predicate_group("enabled", "between true false").unwrap_err();
        assert!(err.contains("between"), "got {err}");
        // Metadata keys are also non-numeric — `between` rejects them.
        let err = parse_node_predicate_group("region", "between a b").unwrap_err();
        assert!(err.contains("between"), "got {err}");
    }

    #[test]
    fn between_rejects_wrong_value_count() {
        let err = parse_node_predicate_group("degree", "between 5").unwrap_err();
        assert!(err.contains("two values"), "got {err}");
        let err = parse_node_predicate_group("degree", "between 5 10 15").unwrap_err();
        assert!(err.contains("two values"), "got {err}");
    }

    #[test]
    fn between_rejects_bad_numeric_value() {
        let err = parse_node_predicate_group("degree", "between five ten").unwrap_err();
        assert!(err.contains("u32"), "got {err}");
    }
}
