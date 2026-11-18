//! Portable predecessor declarations and task associations. No native lag authority.
use crate::{
    Error, Limits, asset,
    partition::{time::seconds, window::LocalGrain},
    value,
};
use serde_json::Value;

/// Immutable references to one completely validated state's declared input.
pub struct PredecessorState<'a> {
    path: &'a str,
    predecessor: Option<super::partitions::MappedDataInput<'a>>,
}

impl PredecessorState<'_> {
    pub fn path(&self) -> &str {
        self.path
    }
    pub fn predecessor_input(&self) -> Option<&super::partitions::MappedDataInput<'_>> {
        self.predecessor.as_ref()
    }
}

pub struct PredecessorGroup<'a> {
    axis_binding_id: &'a str,
    mapping_relation_id: &'a str,
    grain: LocalGrain,
    start: i64,
    end: i64,
    lag: i64,
    states: Vec<PredecessorState<'a>>,
    state_output_name: &'a str,
    predecessor_input_name: &'a str,
}

impl PredecessorGroup<'_> {
    pub fn axis_binding_id(&self) -> &str {
        self.axis_binding_id
    }
    pub fn mapping_relation_id(&self) -> &str {
        self.mapping_relation_id
    }
    pub fn grain(&self) -> LocalGrain {
        self.grain
    }
    pub fn start(&self) -> i64 {
        self.start
    }
    pub fn end(&self) -> i64 {
        self.end
    }
    pub fn lag_grains(&self) -> i64 {
        self.lag
    }
    pub fn state_output_name(&self) -> &str {
        self.state_output_name
    }
    pub fn predecessor_input_name(&self) -> &str {
        self.predecessor_input_name
    }
    pub fn state_tasks(&self) -> impl ExactSizeIterator<Item = &str> {
        self.states.iter().map(PredecessorState::path)
    }
    pub fn states(&self) -> impl ExactSizeIterator<Item = &PredecessorState<'_>> {
        self.states.iter()
    }
}

/// Returns no group until the complete batch and task association are validated.
/// Tasks belong to the caller's immutable Definition. This API does not admit
/// the proposed field to Definition grammar or establish native registration.
pub struct PredecessorGroups<'a> {
    groups: Vec<(&'a str, PredecessorGroup<'a>)>,
}

impl<'a> PredecessorGroups<'a> {
    pub fn parse(
        input: &'a Value,
        tasks: &'a [Value],
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, Some(tasks), limits, true, charge)
    }

    /// Full task association inside an independently admitted immutable
    /// Definition. The caller must bound that complete containing document at
    /// these limits; this avoids serializing its subtree again, not any shape,
    /// task/input association, retained-allocation or native authority check.
    pub fn parse_admitted(
        input: &'a Value,
        tasks: &'a [Value],
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, Some(tasks), limits, false, charge)
    }

    /// Validate only closed declaration syntax, before callable modules exist.
    /// This returns no group or task/input association proof. Native Definition
    /// callers must still use `parse` with the actual immutable task array.
    pub fn validate_syntax(
        input: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        PredecessorGroups::parse_inner(input, None, limits, true, charge).map(|_| ())
    }

    /// Syntax-only validation inside an independently admitted document.
    /// The caller must bound the containing tree and its final encoded output;
    /// this avoids serializing an already admitted subtree a second time. No
    /// standalone wire, task association or native authority proof is returned.
    pub fn validate_admitted_syntax(
        input: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        PredecessorGroups::parse_inner(input, None, limits, false, charge).map(|_| ())
    }

    fn parse_inner(
        input: &'a Value,
        tasks: Option<&'a [Value]>,
        limits: Limits,
        admit_wire: bool,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        charge(1)?;
        let groups = input
            .as_object()
            .filter(|groups| !groups.is_empty())
            .ok_or(Error("INVALID_PREDECESSOR_GROUPS"))?;
        let fields = [
            "axis_binding_id",
            "mapping_relation_id",
            "grain",
            "start_local_seconds",
            "end_local_seconds",
            "lag_grains",
            "state_tasks",
            "state_output_name",
            "predecessor_input_name",
        ];
        let mut nodes = 1usize;
        // Closed shallow shape first: no proportional allocation or recursive
        // serialization of an unvalidated nested public candidate.
        for group in groups.values() {
            charge(1)?;
            value::exact_fields(
                group
                    .as_object()
                    .ok_or(Error("INVALID_PREDECESSOR_GROUP"))?,
                &fields,
            )?;
            let names = group["state_tasks"]
                .as_array()
                .filter(|names| !names.is_empty())
                .ok_or(Error("INVALID_PREDECESSOR_TASKS"))?;
            nodes = nodes
                .checked_add(10)
                .and_then(|n| n.checked_add(names.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if nodes > limits.nodes || limits.depth < 3 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            charge(
                names
                    .len()
                    .checked_add(fields.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if !names.iter().all(Value::is_string)
                || fields
                    .iter()
                    .filter(|name| **name != "state_tasks")
                    .any(|name| !group[*name].is_string())
            {
                return Err(Error("INVALID_PREDECESSOR_GROUP"));
            }
        }
        if admit_wire {
            super::partitions::admit_wire(input, limits, charge)?;
        }
        let retained = if tasks.is_some() {
            groups.values().try_fold(
                groups
                    .len()
                    .checked_mul(std::mem::size_of::<(&str, PredecessorGroup<'_>)>())
                    .and_then(|n| n.checked_add(std::mem::size_of::<Self>()))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
                |sum, group| {
                    charge(1)?;
                    group["state_tasks"]
                        .as_array()
                        .expect("validated state task array")
                        .len()
                        .checked_mul(std::mem::size_of::<PredecessorState<'_>>())
                        .and_then(|n| sum.checked_add(n))
                        .ok_or(Error("RESOURCE_LIMIT"))
                },
            )?
        } else {
            0
        };
        if retained > limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if tasks.is_some() {
            charge(
                groups
                    .len()
                    .checked_mul(std::mem::size_of::<(&str, PredecessorGroup<'_>)>())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        let mut candidate = Vec::with_capacity(if tasks.is_some() { groups.len() } else { 0 });
        for (label, raw) in groups {
            charge(label.len())?;
            asset::identifier(label, limits)?;
            let text = |name: &str| raw[name].as_str().expect("validated predecessor string");
            for name in fields.iter().filter(|name| **name != "state_tasks") {
                charge(text(name).len())?;
            }
            let axis_binding_id = text("axis_binding_id");
            let mapping_relation_id = text("mapping_relation_id");
            asset::content_ref(axis_binding_id, "partition_time_axis")?;
            asset::content_ref(mapping_relation_id, "partition_mapping")?;
            let grain = match text("grain") {
                "HOUR" => LocalGrain::Hour,
                "DAY" => LocalGrain::Day,
                _ => return Err(Error("INVALID_TIME_WINDOW_GRAIN")),
            };
            let number = |name| -> Result<i64, Error> {
                let value = text(name);
                if value.strip_prefix('-').unwrap_or(value).len() > limits.integer_digits {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                seconds(value)
            };
            let start = number("start_local_seconds")?;
            let end = number("end_local_seconds")?;
            let lag = number("lag_grains")?;
            let width = grain
                .fixed_seconds()
                .ok_or(Error("INVALID_PREDECESSOR_RANGE"))?;
            if start >= end
                || lag <= 0
                || start.rem_euclid(width) != 0
                || end.rem_euclid(width) != 0
            {
                return Err(Error("INVALID_PREDECESSOR_RANGE"));
            }
            let state_output_name = text("state_output_name");
            let predecessor_input_name = text("predecessor_input_name");
            asset::identifier(state_output_name, limits)?;
            asset::identifier(predecessor_input_name, limits)?;
            let state_tasks = raw["state_tasks"]
                .as_array()
                .expect("validated state task array");
            if tasks.is_some() {
                charge(
                    state_tasks
                        .len()
                        .checked_mul(std::mem::size_of::<PredecessorState<'_>>())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            let mut states = Vec::with_capacity(if tasks.is_some() {
                state_tasks.len()
            } else {
                0
            });
            let mut previous: Option<&str> = None;
            for name in state_tasks {
                let name = name.as_str().expect("validated state task path");
                charge(name.len() + previous.map(str::len).unwrap_or(0))?;
                for segment in name.split('/') {
                    asset::identifier(segment, limits)?;
                }
                if previous.is_some_and(|previous| previous >= name) {
                    return Err(Error("NONCANONICAL_PREDECESSOR_TASKS"));
                }
                previous = Some(name);
                let Some(tasks) = tasks else {
                    // No task/input proof or typed retention in syntax-only
                    // validation. All field/path/wire checks still run.
                    continue;
                };
                let mut selected = None;
                for task in tasks {
                    charge(1)?;
                    let path = task
                        .get("path")
                        .and_then(Value::as_str)
                        .ok_or(Error("INVALID_PREDECESSOR_TASK"))?;
                    charge(name.len() + path.len())?;
                    if path == name && selected.replace(task).is_some() {
                        return Err(Error("DUPLICATE_PREDECESSOR_TASK"));
                    }
                }
                let task = selected.ok_or(Error("UNKNOWN_PREDECESSOR_TASK"))?;
                let outputs = task
                    .get("outputs")
                    .and_then(Value::as_array)
                    .ok_or(Error("INVALID_PREDECESSOR_TASK"))?;
                let mut output_found = false;
                for output in outputs {
                    let port = output
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or(Error("INVALID_PREDECESSOR_TASK"))?;
                    charge(port.len() + state_output_name.len())?;
                    if port == state_output_name {
                        if output_found {
                            return Err(Error("DUPLICATE_PREDECESSOR_OUTPUT"));
                        }
                        output_found = true;
                    }
                }
                if !output_found {
                    return Err(Error("UNKNOWN_PREDECESSOR_OUTPUT"));
                }
                let bindings = task
                    .get("bindings")
                    .and_then(Value::as_object)
                    .ok_or(Error("INVALID_PREDECESSOR_TASK"))?;
                charge(
                    (predecessor_input_name.len() + 1)
                        .checked_mul(bindings.len() + 1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                let predecessor = if let Some(input) = bindings.get(predecessor_input_name) {
                    let input = if admit_wire {
                        super::partitions::MappedDataInput::parse(input, limits, charge)?
                    } else {
                        super::partitions::MappedDataInput::parse_admitted(input, limits, charge)?
                    };
                    charge(
                        input.output_name().len()
                            + state_output_name.len()
                            + input.mapping_relation_id().len()
                            + mapping_relation_id.len(),
                    )?;
                    if input.output_name() != state_output_name
                        || input.mapping_relation_id() != mapping_relation_id
                    {
                        return Err(Error("PREDECESSOR_INPUT_CONTRACT_MISMATCH"));
                    }
                    let mut producer_found = false;
                    for producer in state_tasks {
                        let producer = producer.as_str().expect("validated state task path");
                        charge(producer.len() + input.producer_task_path().len())?;
                        producer_found |= producer == input.producer_task_path();
                    }
                    if !producer_found {
                        return Err(Error("UNKNOWN_PREDECESSOR_PRODUCER"));
                    }
                    Some(input)
                } else {
                    None
                };
                states.push(PredecessorState {
                    path: name,
                    predecessor,
                });
            }
            if tasks.is_some() {
                candidate.push((
                    label.as_str(),
                    PredecessorGroup {
                        axis_binding_id,
                        mapping_relation_id,
                        grain,
                        start,
                        end,
                        lag,
                        states,
                        state_output_name,
                        predecessor_input_name,
                    },
                ));
            }
        }
        Ok(Self { groups: candidate })
    }

    pub fn groups(&self) -> impl ExactSizeIterator<Item = (&str, &PredecessorGroup<'_>)> {
        self.groups.iter().map(|(label, group)| (*label, group))
    }
}
