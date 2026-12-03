//! Native port identities, independent of invocation assignment and wire shape.
use crate::{Error, Limits, asset, native_task::valid_key, partition::PartitionSelection};
use serde::Serialize;

pub const RESULT_PORT: &str = "result";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Input,
    Output,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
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
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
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

/// A cut in one native workspace's evidence order, not a wall-clock time or
/// a deployment incarnation. Only a backend can establish that it exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PortCut<'a> {
    pub namespace: &'a str,
    pub sequence: u64,
}

impl PortCut<'_> {
    pub fn validate(self) -> Result<(), Error> {
        if !valid_key(self.namespace) || self.sequence > i64::MAX as u64 {
            return Err(Error("INVALID_PORT_CUT"));
        }
        Ok(())
    }
}

/// A reference to native evidence, not evidence itself. The backend must
/// authenticate the receipt's success, visibility, exact port and exact slice.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MaterializationPin {
    commit: String,
    materialization_id: String,
}

impl MaterializationPin {
    pub fn new(commit: &str, materialization_id: &str) -> Result<Self, Error> {
        if !valid_key(commit) {
            return Err(Error("INVALID_MATERIALIZATION_COMMIT"));
        }
        asset::content_ref(materialization_id, "materialization")?;
        Ok(Self {
            commit: commit.into(),
            materialization_id: materialization_id.into(),
        })
    }

    pub fn commit(&self) -> &str {
        &self.commit
    }
    pub fn materialization_id(&self) -> &str {
        &self.materialization_id
    }
}
