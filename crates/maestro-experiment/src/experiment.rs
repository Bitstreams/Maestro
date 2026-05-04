use crate::action::{Action, Payment};
use crate::lifecycle::{Start, Stop};
use crate::target::{NodeTarget, TargetKeyword};
use crate::task::Task;
use crate::validate::ValidationErrors;
use maestro_types::{deserialize_shape, validate_shape};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use thiserror::Error;

pub(crate) const CURRENT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum LoadError {
    #[error("failed to read experiment file: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse experiment YAML: {0}")]
    Parse(#[from] serde_yaml::Error),
    #[error(transparent)]
    Validate(#[from] ValidationErrors),
}

/// Run output lands under `<root>/<experiment_name>/<iso8601_timestamp>/`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    #[serde(default = "default_output_root")]
    pub root: PathBuf,
}

impl Default for Output {
    fn default() -> Self {
        Self { root: default_output_root() }
    }
}

fn default_output_root() -> PathBuf {
    PathBuf::from("./results")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopologyRef {
    pub source: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub tasks: Vec<Task>,
}

/// Pre-validation YAML shape. Crate-internal; converted to `Experiment`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawExperiment {
    pub schema_version: u32,
    #[serde(deserialize_with = "deserialize_shape")]
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub seed: u64,
    #[serde(default)]
    pub output: Output,
    pub topology: TopologyRef,
    pub run: Run,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Experiment {
    pub schema_version: u32,
    pub name: String,
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub seed: u64,
    pub output: Output,
    pub topology: TopologyRef,
    pub run: Run,
}

impl Experiment {
    /// Load and validate an experiment from a YAML file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, LoadError> {
        let path = path.as_ref();
        let text = fs::read_to_string(path)?;
        let raw: RawExperiment = parse_yaml(&text)?;
        let exp: Experiment = raw.try_into()?;
        Ok(exp)
    }
}

/// Parse with `singleton_map_recursive` so enums use `key: value` block maps instead of `serde_yaml`'s default
/// `!Variant` tag form.
pub(crate) fn parse_yaml<'de, T>(text: &'de str) -> Result<T, serde_yaml::Error>
where
    T: serde::Deserialize<'de>,
{
    let de = serde_yaml::Deserializer::from_str(text);
    serde_yaml::with::singleton_map_recursive::deserialize(de)
}

impl TryFrom<RawExperiment> for Experiment {
    type Error = ValidationErrors;

    fn try_from(raw: RawExperiment) -> Result<Self, Self::Error> {
        let mut errs = ValidationErrors::new();

        if raw.schema_version != CURRENT_SCHEMA_VERSION {
            errs.push(format!("schema_version is {}, expected {}", raw.schema_version, CURRENT_SCHEMA_VERSION));
        }

        let task_names: Vec<&str> = raw.run.tasks.iter().map(|t| t.name.as_str()).collect();
        let mut seen: HashSet<&str> = HashSet::new();
        let mut duplicates: HashSet<&str> = HashSet::new();
        for name in &task_names {
            if !seen.insert(*name) {
                duplicates.insert(*name);
            }
        }
        for d in &duplicates {
            errs.push(format!("duplicate task name `{d}`"));
        }

        let valid_names: HashSet<&str> = task_names.iter().copied().collect();
        for task in &raw.run.tasks {
            if let Start::After(ref name) = task.start {
                check_reference(name, &valid_names, &mut errs, "start.after");
            }
            if let Stop::With(ref name) = task.stop {
                check_reference(name, &valid_names, &mut errs, "stop.with");
            }

            match &task.action {
                Action::Payment(p) => {
                    let path = format!("run.tasks.{}.action.payment.amount", task.name);
                    p.amount.validate(&mut errs, &path);
                    validate_payment(p, &task.name, &mut errs);
                    // Streaming + on_completion + no count = runs forever.
                    if p.rate.is_some() && p.count.is_none() && matches!(task.stop, Stop::OnCompletion) {
                        errs.push(format!(
                            "task `{}` is a streaming Payment with no `count` and \
                             `stop: on_completion`; it would run forever",
                            task.name
                        ));
                    }
                }
                Action::SetChannelPolicy(s) => {
                    if !s.has_any_field() {
                        errs.push(format!(
                            "task `{}` set_channel_policy must set at least one policy field",
                            task.name
                        ));
                    }
                }
                _ => {}
            }
        }

        // Three-color DFS for start/stop dependency cycles.
        if errs.is_empty() {
            check_acyclic(&raw.run.tasks, &mut errs);
        }

        if !errs.is_empty() {
            return Err(errs);
        }

        Ok(Experiment {
            schema_version: raw.schema_version,
            name: raw.name,
            description: raw.description,
            tags: raw.tags,
            seed: raw.seed,
            output: raw.output,
            topology: raw.topology,
            run: raw.run,
        })
    }
}

fn check_reference(name: &str, valid: &HashSet<&str>, errs: &mut ValidationErrors, where_: &str) {
    if let Err(e) = validate_shape(name) {
        errs.push(format!("{where_} reference `{name}` is not identifier-shaped: {e}"));
        return;
    }
    if !valid.contains(name) {
        errs.push(format!("{where_} references unknown task `{name}`"));
    }
}

fn validate_payment(p: &Payment, task_name: &str, errs: &mut ValidationErrors) {
    if p.count.is_some() && p.rate.is_none() {
        errs.push(format!(
            "task `{task_name}` payment has `count` but no `rate`; \
             count is only meaningful for streaming payments"
        ));
    }
    if let Some(rate) = p.rate {
        if !rate.is_finite() || rate <= 0.0 {
            errs.push(format!("task `{task_name}` payment rate must be finite and positive, got {rate}"));
        }
    }
    if matches!(p.source, NodeTarget::Keyword(TargetKeyword::All))
        || matches!(p.destination, NodeTarget::Keyword(TargetKeyword::All))
    {
        errs.push(format!(
            "task `{task_name}` payment uses `all` as source or destination; \
             `all` (every node fires/receives simultaneously) is not supported for payments"
        ));
    }
}

fn check_acyclic(tasks: &[Task], errs: &mut ValidationErrors) {
    let by_name: HashMap<&str, &Task> = tasks.iter().map(|t| (t.name.as_str(), t)).collect();

    #[derive(Copy, Clone, PartialEq, Eq)]
    enum Color {
        White,
        Gray,
        Black,
    }
    let mut colors: HashMap<&str, Color> = tasks.iter().map(|t| (t.name.as_str(), Color::White)).collect();

    for task in tasks {
        if colors[task.name.as_str()] == Color::White {
            if let Err(cycle) = dfs(task.name.as_str(), &by_name, &mut colors) {
                errs.push(format!("start/stop dependency cycle: {}", cycle.join(" -> ")));
            }
        }
    }

    fn dfs<'a>(
        node: &'a str,
        by_name: &HashMap<&'a str, &'a Task>,
        colors: &mut HashMap<&'a str, Color>,
    ) -> Result<(), Vec<&'a str>> {
        colors.insert(node, Color::Gray);
        let task = by_name[node];
        let mut deps: Vec<&str> = Vec::new();
        if let Start::After(ref n) = task.start {
            deps.push(n.as_str());
        }
        if let Stop::With(ref n) = task.stop {
            deps.push(n.as_str());
        }
        for dep in deps {
            // Skip dangling refs — already reported by check_reference.
            let Some(&color) = colors.get(dep) else { continue };
            match color {
                Color::Gray => return Err(vec![node, dep]),
                Color::White => {
                    if let Err(mut cycle) = dfs(dep, by_name, colors) {
                        cycle.insert(0, node);
                        return Err(cycle);
                    }
                }
                Color::Black => {}
            }
        }
        colors.insert(node, Color::Black);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::parse_str;
    use std::path::PathBuf;

    fn full_yaml() -> &'static str {
        r#"
schema_version: 1
name: example
seed: 42

topology:
  source: graph.graphml

run:
  tasks:
    - name: warmup
      stop: { after: 60s }
      action:
        payment:
          source: any
          destination: any
          amount: { constant: 100 }
          rate: 1 per 1s
          count: 60
    - name: main
      start: { after: warmup }
      action:
        payment:
          source: any
          destination: any
          amount: { log_normal: { mu: 16.1, sigma: 0.5 } }
          rate: 0.5 per 1s
          count: 500
"#
    }

    #[test]
    fn parses_full_example() {
        let exp = parse_str(full_yaml()).unwrap();
        assert_eq!(exp.name, "example");
        assert_eq!(exp.run.tasks.len(), 2);
        assert_eq!(exp.output.root, PathBuf::from("./results"));
    }

    #[test]
    fn rejects_wrong_schema_version() {
        let yaml = full_yaml().replace("schema_version: 1", "schema_version: 99");
        let err = parse_str(&yaml).unwrap_err();
        assert!(err.to_string().contains("schema_version"));
    }

    #[test]
    fn rejects_duplicate_task_names() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: warmup
      action:
        payment:
          source: a
          destination: b
          amount: { constant: 1 }
    - name: warmup
      action:
        payment:
          source: a
          destination: b
          amount: { constant: 1 }
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("duplicate task name"));
    }

    #[test]
    fn rejects_dangling_after_reference() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: main
      start: { after: warmup }
      action:
        payment:
          source: a
          destination: b
          amount: { constant: 1 }
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("unknown task `warmup`"));
    }

    #[test]
    fn rejects_runs_forever() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: forever
      action:
        payment:
          source: a
          destination: b
          amount: { constant: 1 }
          rate: 1 per 1s
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("run forever"));
    }

    #[test]
    fn rejects_count_without_rate() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: oddly
      stop: { after: 60s }
      action:
        payment:
          source: a
          destination: b
          amount: { constant: 1 }
          count: 5
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("count` but no `rate"));
    }

    #[test]
    fn rejects_empty_set_channel_policy() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: noop
      action:
        set_channel_policy:
          target: all
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("at least one policy field"));
    }

    #[test]
    fn rejects_dependency_cycle() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: a
      start: { after: b }
      action:
        payment:
          source: x
          destination: y
          amount: { constant: 1 }
    - name: b
      start: { after: a }
      action:
        payment:
          source: x
          destination: y
          amount: { constant: 1 }
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("cycle"), "got {err}");
    }

    #[test]
    fn rejects_negative_constant_distribution() {
        let yaml = r#"
schema_version: 1
name: x
seed: 1
topology: { source: g.graphml }
run:
  tasks:
    - name: t
      action:
        payment:
          source: a
          destination: b
          amount: { uniform: { min: 10, max: 5 } }
"#;
        let err = parse_str(yaml).unwrap_err();
        assert!(err.to_string().contains("uniform"));
    }

    #[test]
    fn applies_default_output() {
        let exp = crate::test_support::parse_str(full_yaml()).unwrap();
        assert_eq!(exp.output.root, PathBuf::from("./results"));
    }
}
