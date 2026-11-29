//! Named membership and task selection, independent of worker support.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum GroupScope {
    Direct,
    Recursive,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct GroupSelector {
    pub name: String,
    pub scope: GroupScope,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskGroup {
    /// Qualified executable task names; never output names or task revisions.
    pub tasks: BTreeSet<String>,
    pub children: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskSelection {
    pub tasks: BTreeSet<String>,
    pub groups: BTreeSet<GroupSelector>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GroupError {
    UnknownTask {
        task: String,
        group: Option<String>,
    },
    UnknownGroup {
        name: String,
        parent: Option<String>,
    },
    Cycle {
        group: String,
    },
}

/// A validated catalog and group graph from one policy view.
#[derive(Debug)]
pub struct TaskGroups {
    tasks: BTreeSet<String>,
    groups: BTreeMap<String, TaskGroup>,
}

impl TaskGroups {
    pub fn new(
        tasks: BTreeSet<String>,
        groups: BTreeMap<String, TaskGroup>,
    ) -> Result<Self, GroupError> {
        for (name, group) in &groups {
            if let Some(task) = group.tasks.iter().find(|task| !tasks.contains(*task)) {
                return Err(GroupError::UnknownTask {
                    task: task.clone(),
                    group: Some(name.clone()),
                });
            }
            if let Some(child) = group
                .children
                .iter()
                .find(|child| !groups.contains_key(*child))
            {
                return Err(GroupError::UnknownGroup {
                    name: child.clone(),
                    parent: Some(name.clone()),
                });
            }
        }

        // Iterative DFS validates even unselected groups without using call stack
        // proportional to group nesting. Finished groups need not be revisited.
        let mut active = BTreeSet::new();
        let mut finished = BTreeSet::new();
        let mut work = Vec::new();
        for root in groups.keys() {
            work.push((root, false));
            while let Some((name, exiting)) = work.pop() {
                if exiting {
                    active.remove(name);
                    finished.insert(name);
                } else if !finished.contains(name) {
                    if !active.insert(name) {
                        return Err(GroupError::Cycle {
                            group: name.clone(),
                        });
                    }
                    work.push((name, true));
                    work.extend(
                        groups[name]
                            .children
                            .iter()
                            .rev()
                            .map(|child| (child, false)),
                    );
                }
            }
        }
        Ok(Self { tasks, groups })
    }

    pub fn task_names(&self) -> &BTreeSet<String> {
        &self.tasks
    }

    /// Union explicit tasks and all selected membership, without mutating the graph
    /// or narrowing the result to tasks any worker currently supports.
    pub fn expand(&self, selection: &TaskSelection) -> Result<BTreeSet<String>, GroupError> {
        if let Some(task) = selection
            .tasks
            .iter()
            .find(|task| !self.tasks.contains(*task))
        {
            return Err(GroupError::UnknownTask {
                task: task.clone(),
                group: None,
            });
        }

        let mut tasks = selection.tasks.clone();
        let mut pending = Vec::new();
        for selector in &selection.groups {
            let group =
                self.groups
                    .get(&selector.name)
                    .ok_or_else(|| GroupError::UnknownGroup {
                        name: selector.name.clone(),
                        parent: None,
                    })?;
            if selector.scope == GroupScope::Direct {
                tasks.extend(group.tasks.iter().cloned());
            } else {
                pending.push(&selector.name);
            }
        }
        let mut visited = BTreeSet::new();
        while let Some(name) = pending.pop() {
            if visited.insert(name) {
                let group = &self.groups[name];
                tasks.extend(group.tasks.iter().cloned());
                pending.extend(group.children.iter());
            }
        }
        Ok(tasks)
    }
}
