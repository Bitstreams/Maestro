//! GraphML → [`Network`] via `roxmltree`. See `docs/SPEC.md` §6 for the topology contract.

use maestro_types::{Channel, ChannelPolicy, Implementation, Network, Node};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LoadError {
    #[error("failed to read graph file `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse GraphML: {0}")]
    Parse(#[from] roxmltree::Error),
    #[error("graph file is malformed: {0}")]
    Malformed(String),
    #[error("unsupported feature: {0}")]
    Unsupported(String),
    #[error("attribute error on {entity}: {detail}")]
    Attribute { entity: String, detail: String },
    /// User-defined metadata key collides with a built-in field.
    #[error("reserved metadata key on {entity} `{id}`: `{key}` is a built-in attribute name")]
    ReservedMetadataKey { entity: String, id: String, key: String },
}

const NODE_RESERVED_KEYS: &[&str] = &["identifier", "implementation", "online"];

const CHANNEL_RESERVED_KEYS: &[&str] =
    &["identifier", "source", "destination", "capacity", "balance", "forwards_count", "closed", "policy"];

fn check_reserved_metadata_keys(
    metadata: &HashMap<String, String>,
    reserved: &[&str],
    entity: &str,
    id: &str,
) -> Result<(), LoadError> {
    for key in metadata.keys() {
        if reserved.contains(&key.as_str()) {
            return Err(LoadError::ReservedMetadataKey {
                entity: entity.to_string(),
                id: id.to_string(),
                key: key.clone(),
            });
        }
    }
    Ok(())
}

pub fn load_file(path: impl AsRef<Path>) -> Result<Network, LoadError> {
    let path = path.as_ref();
    let text = fs::read_to_string(path).map_err(|source| LoadError::Io { path: path.to_path_buf(), source })?;
    parse_graphml(&text)
}

/// Public for testing.
pub fn parse_graphml(text: &str) -> Result<Network, LoadError> {
    let doc = roxmltree::Document::parse(text)?;
    let root = doc.root_element();
    if root.tag_name().name() != "graphml" {
        return Err(LoadError::Malformed(format!("root element is `{}`, expected `graphml`", root.tag_name().name())));
    }

    // <key> declarations: id → (for, attr.name, default).
    let keys = collect_keys(&root)?;

    // GraphML allows multiple <graph>s; we take one.
    let graph = root
        .children()
        .find(|n| n.is_element() && n.tag_name().name() == "graph")
        .ok_or_else(|| LoadError::Malformed("no <graph> element".into()))?;

    let mut network = Network::new();
    let mut raw_edges: Vec<RawEdge> = Vec::new();

    for n in graph.children() {
        if !n.is_element() {
            continue;
        }
        match n.tag_name().name() {
            "node" => {
                let node = parse_node(&n, &keys)?;
                let identifier = node.identifier.clone();
                network.nodes.insert(identifier, node);
            }
            "edge" => {
                raw_edges.push(parse_raw_edge(&n, &keys)?);
            }
            "data" | "default" => {
                // Graph-wide attributes; v1 doesn't track them.
            }
            other => {
                // Forward-compat: ignore unknown elements.
                let _ = other;
            }
        }
    }

    // Validate pairing. See `docs/SPEC.md` §6.3.
    let mut by_endpoints: HashMap<(String, String), RawEdge> = HashMap::new();
    for e in raw_edges {
        let key = (e.source.clone(), e.destination.clone());
        if by_endpoints.insert(key.clone(), e).is_some() {
            return Err(LoadError::Malformed(format!(
                "duplicate edge `{} → {}`; each direction may appear at most once",
                key.0, key.1
            )));
        }
    }
    for ((src, dst), edge) in &by_endpoints {
        let reverse_key = (dst.clone(), src.clone());
        let reverse = by_endpoints.get(&reverse_key).ok_or_else(|| {
            LoadError::Malformed(format!(
                "edge `{} → {}` (id `{}`) has no reverse partner; channels must be defined as a pair of directed edges",
                src, dst, edge.identifier
            ))
        })?;
        if edge.capacity != reverse.capacity {
            return Err(LoadError::Attribute {
                entity: format!("channel `{} ↔ {}`", src, dst),
                detail: format!(
                    "paired edges disagree on capacity: `{}` says {}, `{}` says {}",
                    edge.identifier, edge.capacity, reverse.identifier, reverse.capacity
                ),
            });
        }
        if edge.balance.saturating_add(reverse.balance) != edge.capacity {
            return Err(LoadError::Attribute {
                entity: format!("channel `{} ↔ {}`", src, dst),
                detail: format!(
                    "balance(`{}`)={} + balance(`{}`)={} = {} must equal capacity {}",
                    edge.identifier,
                    edge.balance,
                    reverse.identifier,
                    reverse.balance,
                    edge.balance + reverse.balance,
                    edge.capacity
                ),
            });
        }
        let channel = Channel {
            identifier: edge.identifier.clone(),
            source: edge.source.clone(),
            destination: edge.destination.clone(),
            capacity: edge.capacity,
            balance: edge.balance,
            forwards_count: edge.forwards_count,
            closed: edge.closed,
            policy: edge.policy.clone(),
            metadata: edge.metadata.clone(),
        };
        let identifier = channel.identifier.clone();
        if network.channels.insert(identifier.clone(), channel).is_some() {
            return Err(LoadError::Malformed(format!("duplicate channel identifier `{identifier}`")));
        }
    }

    Ok(network)
}

/// Edge data before pairing. One per directed edge in the GraphML; promoted to a `Channel` after partner validation.
struct RawEdge {
    identifier: String,
    source: String,
    destination: String,
    capacity: u64,
    balance: u64,
    forwards_count: u64,
    closed: bool,
    policy: maestro_types::ChannelPolicy,
    metadata: HashMap<String, String>,
}

#[derive(Debug, Clone)]
struct KeyDecl {
    name: String,
    /// `for` attribute: "node", "edge", "all", or "graph".
    domain: String,
    default: Option<String>,
}

fn collect_keys(root: &roxmltree::Node) -> Result<HashMap<String, KeyDecl>, LoadError> {
    let mut keys = HashMap::new();
    for n in root.children().filter(|n| n.is_element() && n.tag_name().name() == "key") {
        let identifier =
            n.attribute("id").ok_or_else(|| LoadError::Malformed("<key> without `id`".into()))?.to_string();
        let name = n
            .attribute("attr.name")
            .ok_or_else(|| LoadError::Malformed(format!("<key id={identifier}> without `attr.name`")))?
            .to_string();
        let domain = n.attribute("for").unwrap_or("all").to_string();
        let default = n
            .children()
            .find(|c| c.is_element() && c.tag_name().name() == "default")
            .and_then(|d| d.text().map(str::to_string));
        keys.insert(identifier, KeyDecl { name, domain, default });
    }
    Ok(keys)
}

/// Flatten `<data>` children to name → value, with key defaults filled in.
fn collect_data(
    elem: &roxmltree::Node,
    keys: &HashMap<String, KeyDecl>,
    domain_filter: &[&str],
) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = HashMap::new();

    // Defaults first, then explicit <data key="X">value</data> overrides.
    for key in keys.values() {
        if domain_filter.iter().any(|d| key.domain == *d || key.domain == "all") {
            if let Some(def) = &key.default {
                out.insert(key.name.clone(), def.clone());
            }
        }
    }

    for d in elem.children().filter(|n| n.is_element() && n.tag_name().name() == "data") {
        if let Some(key_identifier) = d.attribute("key") {
            if let Some(key) = keys.get(key_identifier) {
                let value = d.text().unwrap_or("").trim().to_string();
                out.insert(key.name.clone(), value);
            }
        }
    }

    out
}

fn parse_node(elem: &roxmltree::Node, keys: &HashMap<String, KeyDecl>) -> Result<Node, LoadError> {
    let identifier =
        elem.attribute("id").ok_or_else(|| LoadError::Malformed("<node> without `id`".into()))?.to_string();

    let mut data = collect_data(elem, keys, &["node"]);

    let implementation = match data.remove("implementation").as_deref() {
        Some("cln") => Implementation::Cln,
        Some("lnd") => Implementation::Lnd,
        Some(other) => {
            return Err(LoadError::Attribute {
                entity: format!("node `{identifier}`"),
                detail: format!("unknown implementation `{other}`; expected `cln` or `lnd`"),
            });
        }
        None => {
            return Err(LoadError::Attribute {
                entity: format!("node `{identifier}`"),
                detail: "missing required attribute `implementation`".into(),
            });
        }
    };

    let online = data
        .remove("online")
        .map(|s| parse_bool(&s))
        .transpose()
        .map_err(|e| LoadError::Attribute { entity: format!("node `{identifier}`"), detail: e })?
        .unwrap_or(true);

    check_reserved_metadata_keys(&data, NODE_RESERVED_KEYS, "node", &identifier)?;

    Ok(Node { identifier, implementation, online, metadata: data })
}

fn parse_raw_edge(elem: &roxmltree::Node, keys: &HashMap<String, KeyDecl>) -> Result<RawEdge, LoadError> {
    let identifier =
        elem.attribute("id").ok_or_else(|| LoadError::Malformed("<edge> without `id`".into()))?.to_string();
    let source = elem
        .attribute("source")
        .ok_or_else(|| LoadError::Malformed(format!("<edge id={identifier}> without `source`")))?
        .to_string();
    let destination = elem
        .attribute("target")
        .ok_or_else(|| LoadError::Malformed(format!("<edge id={identifier}> without `target`")))?
        .to_string();

    if source == destination {
        return Err(LoadError::Malformed(format!("edge `{identifier}` is a self-loop ({source} → {destination})")));
    }
    // Channels are always directed; two edges per real BOLT channel.
    if let Some(directed) = elem.attribute("directed") {
        if directed == "false" {
            return Err(LoadError::Unsupported(format!(
                "edge `{identifier}` is undirected; channels must be directed (use two edges per payment channel)"
            )));
        }
    }

    let mut data = collect_data(elem, keys, &["edge"]);

    let entity = format!("edge `{identifier}`");

    let capacity: u64 = take_parsed(&mut data, "capacity", &entity)?;
    // Default to half-capacity so a fixture that omits `balance` on both edges still satisfies the
    // `balance(forward) + balance(reverse) == capacity` invariant (cap/2 + cap/2 == cap).
    let balance: u64 = take_parsed(&mut data, "balance", &entity).unwrap_or(capacity / 2);
    if balance > capacity {
        return Err(LoadError::Attribute {
            entity: entity.clone(),
            detail: format!("balance {balance} exceeds capacity {capacity}"),
        });
    }
    let forwards_count: u64 = take_parsed(&mut data, "forwards_count", &entity).unwrap_or(0);
    let closed = take_bool(&mut data, "closed", &entity).unwrap_or(false);

    let policy = ChannelPolicy {
        fee_base: take_parsed::<u32>(&mut data, "fee_base", &entity).unwrap_or(1000),
        fee_per_million: take_parsed::<u32>(&mut data, "fee_per_million", &entity).unwrap_or(1),
        htlc_minimum: take_parsed::<u64>(&mut data, "htlc_minimum", &entity).unwrap_or(1),
        htlc_maximum: take_parsed::<u64>(&mut data, "htlc_maximum", &entity).unwrap_or(0),
        cltv_expiry_delta: take_parsed::<u16>(&mut data, "cltv_expiry_delta", &entity).unwrap_or(40),
        enabled: take_bool(&mut data, "enabled", &entity).unwrap_or(true),
        max_accepted_htlcs: take_parsed::<u16>(&mut data, "max_accepted_htlcs", &entity).unwrap_or(483),
        max_htlc_value_in_flight: take_parsed::<u64>(&mut data, "max_htlc_value_in_flight", &entity).unwrap_or(0),
    };

    check_reserved_metadata_keys(&data, CHANNEL_RESERVED_KEYS, "edge", &identifier)?;

    Ok(RawEdge { identifier, source, destination, capacity, balance, forwards_count, closed, policy, metadata: data })
}

fn parse_bool(s: &str) -> Result<bool, String> {
    match s.trim() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        other => Err(format!("expected boolean, got `{other}`")),
    }
}

fn take_parsed<T: std::str::FromStr>(
    map: &mut HashMap<String, String>,
    key: &str,
    entity: &str,
) -> Result<T, LoadError> {
    let raw = map.remove(key).ok_or_else(|| LoadError::Attribute {
        entity: entity.into(),
        detail: format!("missing required `{key}`"),
    })?;
    raw.parse::<T>().map_err(|_| LoadError::Attribute {
        entity: entity.into(),
        detail: format!("`{key}` must be {}, got `{raw}`", std::any::type_name::<T>()),
    })
}

fn take_bool(map: &mut HashMap<String, String>, key: &str, entity: &str) -> Result<bool, LoadError> {
    let raw = map.remove(key).ok_or_else(|| LoadError::Attribute {
        entity: entity.into(),
        detail: format!("missing required `{key}`"),
    })?;
    parse_bool(&raw).map_err(|detail| LoadError::Attribute {
        entity: entity.into(),
        detail: format!("{key}: {detail}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_graph() -> &'static str {
        r#"<?xml version="1.0" encoding="UTF-8"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <key id="bal"  for="edge" attr.name="balance" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"><data key="impl">cln</data></node>
    <node id="bob"><data key="impl">lnd</data></node>
    <edge id="ab_f" source="alice" target="bob">
      <data key="cap">1000000</data>
      <data key="bal">600000</data>
    </edge>
    <edge id="ab_b" source="bob" target="alice">
      <data key="cap">1000000</data>
      <data key="bal">400000</data>
    </edge>
  </graph>
</graphml>"#
    }

    #[test]
    fn parses_minimal_graph() {
        let net = parse_graphml(minimal_graph()).unwrap();
        assert_eq!(net.nodes.len(), 2);
        assert_eq!(net.channels.len(), 2, "each directed edge is one Channel");
        let alice = net.nodes.get("alice").unwrap();
        assert_eq!(alice.implementation, Implementation::Cln);
        assert!(alice.online);
        let bob = net.nodes.get("bob").unwrap();
        assert_eq!(bob.implementation, Implementation::Lnd);
        // Forward direction.
        let ab = net.channels.get("ab_f").unwrap();
        assert_eq!(ab.source, "alice");
        assert_eq!(ab.destination, "bob");
        assert_eq!(ab.capacity, 1_000_000);
        assert_eq!(ab.balance, 600_000);
        assert!(!ab.closed);
        assert!(ab.policy.enabled);
        // Reverse direction.
        let ba = net.channels.get("ab_b").unwrap();
        assert_eq!(ba.source, "bob");
        assert_eq!(ba.destination, "alice");
        assert_eq!(ba.capacity, 1_000_000);
        assert_eq!(ba.balance, 400_000);
    }

    #[test]
    fn rejects_unpaired_edge() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b"><data key="cap">1000</data></edge>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("no reverse partner"), "got {err}");
    }

    #[test]
    fn rejects_balance_sum_not_equal_to_capacity() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <key id="bal"  for="edge" attr.name="balance" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b">
      <data key="cap">1000</data>
      <data key="bal">600</data>
    </edge>
    <edge id="ba" source="b" target="a">
      <data key="cap">1000</data>
      <data key="bal">500</data>
    </edge>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("must equal capacity"), "got {err}");
    }

    #[test]
    fn rejects_capacity_mismatch_in_pair() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b"><data key="cap">1000</data></edge>
    <edge id="ba" source="b" target="a"><data key="cap">2000</data></edge>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("disagree on capacity"), "got {err}");
    }

    #[test]
    fn applies_default_values() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string">
    <default>cln</default>
  </key>
  <key id="cap" for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"/>
    <node id="bob"/>
    <edge id="ab" source="alice" target="bob">
      <data key="cap">500000</data>
    </edge>
    <edge id="ba" source="bob" target="alice">
      <data key="cap">500000</data>
    </edge>
  </graph>
</graphml>"#;
        let net = parse_graphml(xml).unwrap();
        assert_eq!(net.nodes.get("alice").unwrap().implementation, Implementation::Cln);
        assert_eq!(net.nodes.get("bob").unwrap().implementation, Implementation::Cln);
    }

    #[test]
    fn rejects_node_without_implementation() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="cap" for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="lonely"/>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("implementation"), "got {err}");
    }

    #[test]
    fn rejects_unknown_implementation() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <graph id="g" edgedefault="directed">
    <node id="x"><data key="impl">eclair</data></node>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("eclair"), "got {err}");
    }

    #[test]
    fn rejects_edge_without_capacity() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <graph id="g" edgedefault="directed">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b"/>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("capacity"), "got {err}");
    }

    #[test]
    fn rejects_undirected_edge() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap" for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="undirected">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b" directed="false">
      <data key="cap">100</data>
    </edge>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        assert!(err.to_string().contains("undirected"), "got {err}");
    }

    #[test]
    fn unknown_attributes_become_metadata() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl"   for="node" attr.name="implementation" attr.type="string"/>
  <key id="region" for="node" attr.name="region" attr.type="string"/>
  <key id="cap"    for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice">
      <data key="impl">cln</data>
      <data key="region">us-east</data>
    </node>
    <node id="bob"><data key="impl">cln</data></node>
    <edge id="ab" source="alice" target="bob">
      <data key="cap">1000</data>
    </edge>
    <edge id="ba" source="bob" target="alice">
      <data key="cap">1000</data>
    </edge>
  </graph>
</graphml>"#;
        let net = parse_graphml(xml).unwrap();
        assert_eq!(net.nodes.get("alice").unwrap().metadata.get("region"), Some(&"us-east".to_string()));
    }

    #[test]
    fn rejects_reserved_metadata_key_on_node() {
        // `identifier` comes from the `id` XML attribute, so a `<data>` key by that name isn't claimed by the
        // built-in extraction — it survives into metadata and trips the reserved-key check.
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="bad"  for="node" attr.name="identifier" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"><data key="impl">cln</data><data key="bad">x</data></node>
    <node id="bob"><data key="impl">cln</data></node>
    <edge id="ab" source="alice" target="bob"><data key="cap">1000</data></edge>
    <edge id="ba" source="bob" target="alice"><data key="cap">1000</data></edge>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("reserved metadata key"), "got {msg}");
        assert!(msg.contains("identifier"), "got {msg}");
    }

    #[test]
    fn rejects_reserved_metadata_key_on_edge() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <key id="bad"  for="edge" attr.name="source" attr.type="string"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"><data key="impl">cln</data></node>
    <node id="bob"><data key="impl">cln</data></node>
    <edge id="ab" source="alice" target="bob"><data key="cap">1000</data><data key="bad">x</data></edge>
    <edge id="ba" source="bob" target="alice"><data key="cap">1000</data></edge>
  </graph>
</graphml>"#;
        let err = parse_graphml(xml).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("reserved metadata key"), "got {msg}");
        assert!(msg.contains("source"), "got {msg}");
    }

    #[test]
    fn parses_full_policy_attributes() {
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl"  for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"   for="edge" attr.name="capacity" attr.type="long"/>
  <key id="fb"    for="edge" attr.name="fee_base" attr.type="int"/>
  <key id="fppm"  for="edge" attr.name="fee_per_million" attr.type="int"/>
  <key id="hmin"  for="edge" attr.name="htlc_minimum" attr.type="long"/>
  <key id="hmax"  for="edge" attr.name="htlc_maximum" attr.type="long"/>
  <key id="cltv"  for="edge" attr.name="cltv_expiry_delta" attr.type="int"/>
  <key id="en"    for="edge" attr.name="enabled" attr.type="boolean"/>
  <graph id="g" edgedefault="directed">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b">
      <data key="cap">1000000</data>
      <data key="fb">2000</data>
      <data key="fppm">500</data>
      <data key="hmin">1000</data>
      <data key="hmax">990000000</data>
      <data key="cltv">144</data>
      <data key="en">false</data>
    </edge>
    <edge id="ba" source="b" target="a">
      <data key="cap">1000000</data>
      <data key="fb">2000</data>
      <data key="fppm">500</data>
      <data key="hmin">1000</data>
      <data key="hmax">990000000</data>
      <data key="cltv">144</data>
      <data key="en">false</data>
    </edge>
  </graph>
</graphml>"#;
        let net = parse_graphml(xml).unwrap();
        // Both directions persist their own policy; we assert on the forward direction here.
        let ab = net.channels.get("ab").unwrap();
        assert_eq!(ab.policy.fee_base, 2000);
        assert_eq!(ab.policy.fee_per_million, 500);
        assert_eq!(ab.policy.htlc_minimum, 1000);
        assert_eq!(ab.policy.htlc_maximum, 990_000_000);
        assert_eq!(ab.policy.cltv_expiry_delta, 144);
        assert!(!ab.policy.enabled);
        let ba = net.channels.get("ba").unwrap();
        assert_eq!(ba.policy.fee_base, 2000);
        assert_eq!(ba.policy.enabled, false);
    }

    #[test]
    fn pair_keeps_independent_policies_per_direction() {
        // Each direction carries its own channel_update; the loader must not coalesce them.
        let xml = r#"<?xml version="1.0"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <key id="fb"   for="edge" attr.name="fee_base" attr.type="int"/>
  <key id="fppm" for="edge" attr.name="fee_per_million" attr.type="int"/>
  <key id="en"   for="edge" attr.name="enabled" attr.type="boolean"/>
  <graph id="g" edgedefault="directed">
    <node id="a"><data key="impl">cln</data></node>
    <node id="b"><data key="impl">cln</data></node>
    <edge id="ab" source="a" target="b">
      <data key="cap">1000</data>
      <data key="fb">100</data>
      <data key="fppm">10</data>
      <data key="en">true</data>
    </edge>
    <edge id="ba" source="b" target="a">
      <data key="cap">1000</data>
      <data key="fb">900</data>
      <data key="fppm">90</data>
      <data key="en">false</data>
    </edge>
  </graph>
</graphml>"#;
        let net = parse_graphml(xml).unwrap();
        let ab = net.channels.get("ab").unwrap();
        let ba = net.channels.get("ba").unwrap();
        assert_eq!(ab.policy.fee_base, 100);
        assert_eq!(ba.policy.fee_base, 900);
        assert_eq!(ab.policy.fee_per_million, 10);
        assert_eq!(ba.policy.fee_per_million, 90);
        assert!(ab.policy.enabled);
        assert!(!ba.policy.enabled);
    }
}
