//! Native port identities, independent of invocation assignment and wire shape.
use crate::{Error, Limits, asset, partition::PartitionSelection};

pub const RESULT_PORT: &str = "result";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TaskOwner {
    definition_id: String,
    task_path: String,
}

impl TaskOwner {
    pub fn new(definition_id: &str, task_path: &str, limits: Limits) -> Result<Self, Error> {
        limits.validate()?;
        asset::content_ref(definition_id, "definition")?;
        if task_path.len() > limits.bytes || task_path.split('/').count() > limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        for part in task_path.split('/') {
            asset::identifier(part, limits)?;
        }
        Ok(Self {
            definition_id: definition_id.into(),
            task_path: task_path.into(),
        })
    }

    pub fn definition_id(&self) -> &str {
        &self.definition_id
    }
    pub fn task_path(&self) -> &str {
        &self.task_path
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Direction {
    Input,
    Output,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TaskPort {
    owner: TaskOwner,
    direction: Direction,
    name: String,
}

impl TaskPort {
    pub fn input(owner: &TaskOwner, name: &str, limits: Limits) -> Result<Self, Error> {
        asset::identifier(name, limits)?;
        Ok(Self {
            owner: owner.clone(),
            direction: Direction::Input,
            name: name.into(),
        })
    }

    pub fn asset_output(owner: &TaskOwner, name: &str, limits: Limits) -> Result<Self, Error> {
        asset::identifier(name, limits)?;
        if name == RESULT_PORT {
            return Err(Error("RESERVED_RESULT_PORT"));
        }
        Ok(Self {
            owner: owner.clone(),
            direction: Direction::Output,
            name: name.into(),
        })
    }

    pub fn result(owner: &TaskOwner) -> Self {
        Self {
            owner: owner.clone(),
            direction: Direction::Output,
            name: RESULT_PORT.into(),
        }
    }

    pub fn owner(&self) -> &TaskOwner {
        &self.owner
    }
    pub fn direction(&self) -> Direction {
        self.direction
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn is_asset_output(&self) -> bool {
        self.direction == Direction::Output && self.name != RESULT_PORT
    }
}

/// `None` is one unpartitioned slice, not a zero-element selection or wildcard.
/// Exact partitioned identities include the space revision and optional TIME pin.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AssetSlice {
    asset_key_id: String,
    partition: Option<PartitionSelection>,
}

impl AssetSlice {
    pub fn new(asset_key_id: &str, partition: Option<PartitionSelection>) -> Result<Self, Error> {
        asset::content_ref(asset_key_id, "asset_key")?;
        Ok(Self {
            asset_key_id: asset_key_id.into(),
            partition,
        })
    }

    pub fn asset_key_id(&self) -> &str {
        &self.asset_key_id
    }
    pub fn partition(&self) -> Option<&PartitionSelection> {
        self.partition.as_ref()
    }
}

/// Author-chosen target anchors are independent of any output selection. The
/// planner authenticates this relation revision at the run's original cut.
#[derive(Clone, Copy, Debug)]
pub struct MappedPortInput<'a> {
    pub input: &'a TaskPort,
    pub upstream: &'a TaskPort,
    pub relation_revision: &'a str,
    pub anchors: &'a [PartitionSelection],
}
