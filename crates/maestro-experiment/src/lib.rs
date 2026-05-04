//! Experiment YAML parsing and validation. Entry: [`Experiment::from_file`].

mod action;
mod distribution;
mod experiment;
mod lifecycle;
mod predicate;
mod rate;
mod seed;
mod target;
mod task;
mod time;
mod validate;

pub use action::{
    Action, AddNode, CloseChannel, MineBlocks, OpenChannel, Payment, RemoveNode, SetChannelPolicy, Snapshot, StartNode,
    StopNode, Wait,
};
pub use distribution::Distribution;
pub use experiment::{Experiment, LoadError, Output, Run, TopologyRef};
pub use lifecycle::{Start, Stop};
pub use predicate::{ChannelPredicate, Comparison, NodePredicate};
pub use rate::{ParseRateError, deserialize_rate};
pub use seed::SeedRegistry;
pub use target::{ChannelTarget, NodeTarget, TargetKeyword};
pub use task::Task;
pub use time::{ParseDurationError, deserialize_duration};
pub use validate::ValidationErrors;

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    pub(crate) fn parse_str(yaml: &str) -> Result<Experiment, LoadError> {
        let raw: experiment::RawExperiment = experiment::parse_yaml(yaml).map_err(LoadError::Parse)?;
        Experiment::try_from(raw).map_err(LoadError::Validate)
    }

    /// Test helper: parse inner types with the experiment's enum representation.
    pub(crate) fn parse_yaml<'de, T: serde::Deserialize<'de>>(yaml: &'de str) -> Result<T, serde_yaml::Error> {
        experiment::parse_yaml(yaml)
    }
}
