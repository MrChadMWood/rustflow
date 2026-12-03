//! Portable finite task assignments. Parsing grants no native membership,
//! relation, producer-completion or execution authority.
use crate::{Error, Limits, asset, partition::PartitionSelection};
use serde_json::Value;
use std::{
    borrow::Cow,
    io::{self, Write},
};

#[path = "workflow_partitions/ports.rs"]
pub mod ports;

#[derive(Debug)]
pub struct TaskPartitionAssignments {
    // The admitted JSON map already visits keys in canonical sorted order.
    // Consumers iterate or perform metered linear lookup; no tree is needed.
    selections: Vec<(String, PartitionSelection)>,
}

/// Complete shallow wire admission, before owned selections are allocated.
/// The streaming digest identifies these exact serialized syntax bytes only;
/// it is not a record identity, Definition association or native permission.
pub struct TaskPartitionWire<'a> {
    input: &'a Value,
    limits: Limits,
    digest: String,
    bytes: usize,
}

impl<'a> TaskPartitionWire<'a> {
    pub fn admit(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        TaskPartitionAssignments::validate_shape(input, None, limits, charge)?;
        let mut counter = Counter {
            bytes: 0,
            limit: limits.bytes,
            charge,
            error: None,
            digest: Some(crate::identity::BlobHasher::default()),
        };
        serde_json::to_writer(&mut counter, input)
            .map_err(|_| counter.error.unwrap_or(Error("RESOURCE_LIMIT")))?;
        let bytes = counter.bytes;
        let (digest, hashed) = counter.digest.take().expect("digest enabled").finish();
        if usize::try_from(hashed).ok() != Some(bytes) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Self {
            input,
            limits,
            digest,
            bytes,
        })
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn encoded_bytes(&self) -> usize {
        self.bytes
    }

    /// Definition association is always caller-specific, never cached syntax.
    pub fn validate_paths(
        &self,
        tasks: &[Value],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        for path in self
            .input
            .as_object()
            .expect("admitted assignment shape")
            .keys()
        {
            let mut known = false;
            for task in tasks {
                let candidate = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
                charge(
                    path.len()
                        .checked_add(candidate.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                known |= candidate == path;
            }
            if !known {
                return Err(Error("UNKNOWN_TASK_PARTITION_PATH"));
            }
        }
        Ok(())
    }

    pub fn parse(
        &self,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TaskPartitionAssignments, Error> {
        TaskPartitionAssignments::retain(self.input, self.limits, charge, true)
    }
}

/// Borrow the effective coordinate only AFTER complete invocation/Definition
/// validation. This is derived wire access, not syntax, membership or permission
/// admission. Native callers use an authenticated immutable workflow initial.
pub fn effective_partition_from_validated<'a>(
    arguments: &'a Value,
    task_path: &str,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<&'a Value>, Error> {
    if let Some(raw) = arguments.get("task_partitions") {
        let entries = raw.as_object().ok_or(Error("INVALID_TASK_PARTITIONS"))?;
        if entries.is_empty() {
            return Err(Error("EMPTY_TASK_PARTITIONS"));
        }
        charge(
            task_path
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_mul(entries.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if let Some(selection) = entries.get(task_path) {
            return Ok(Some(selection));
        }
    }
    Ok(arguments.get("partition"))
}

/// Derive a child's wire selection from an already validated invocation and
/// Definition. Native callers must separately authenticate the whole assignment
/// map at the original invocation cut; this lookup supplies no registry proof.
/// Omitted maps retain the borrowed legacy selection, including exact TIME pins.
pub fn effective_partition<'a>(
    arguments: &'a Value,
    tasks: &[Value],
    task_path: &str,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<Cow<'a, Value>>, Error> {
    let Some(raw) = arguments.get("task_partitions") else {
        return Ok(arguments.get("partition").map(Cow::Borrowed));
    };
    let assignments = TaskPartitionAssignments::parse(raw, tasks, limits, charge)?;
    let global = arguments
        .get("partition")
        .map(|raw| {
            charge(1024)?;
            PartitionSelection::parse(raw, limits)
        })
        .transpose()?;
    assignments
        .effective(task_path, global.as_ref(), charge)?
        .map(|selected| {
            charge(1024)?;
            serde_json::to_value(selected)
                .map(Cow::Owned)
                .map_err(|_| Error("INVALID_PARTITION_SELECTION"))
        })
        .transpose()
}

struct Counter<'a, F> {
    bytes: usize,
    limit: usize,
    charge: &'a mut F,
    error: Option<Error>,
    digest: Option<crate::identity::BlobHasher>,
}

impl<F: FnMut(usize) -> Result<(), Error>> Write for Counter<'_, F> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= self.limit);
        let result = bytes
            .len()
            .checked_mul(2)
            .ok_or(Error("RESOURCE_LIMIT"))
            .and_then(|n| (self.charge)(n));
        if let Err(error) = result {
            self.error = Some(error);
            return Err(io::ErrorKind::Other.into());
        }
        self.bytes = next.ok_or(io::ErrorKind::WriteZero)?;
        if let Some(digest) = &mut self.digest {
            digest.update(bytes).map_err(|error| {
                self.error = Some(error);
                io::Error::other("RESOURCE_LIMIT")
            })?;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn admit_wire(
    input: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut counter = Counter {
        bytes: 0,
        limit: limits.bytes,
        charge,
        error: None,
        digest: None,
    };
    serde_json::to_writer(&mut counter, input)
        .map_err(|_| counter.error.unwrap_or(Error("RESOURCE_LIMIT")))
}

/// Explicit named output-binding declaration, not a Result reference or native
/// relation proof. Native admission independently authenticates the invocation.
pub struct MappedDataInput<'a> {
    producer_task_path: &'a str,
    output_name: &'a str,
    mapping_relation_id: &'a str,
}

impl<'a> MappedDataInput<'a> {
    pub fn parse(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, limits, true, charge)
    }

    /// Borrow a binding inside a complete immutable Definition already admitted
    /// at these same limits. Only repeated standalone encoding is omitted.
    pub fn parse_admitted(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, limits, false, charge)
    }

    fn parse_inner(
        input: &'a Value,
        limits: Limits,
        admit: bool,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        charge(1)?;
        let fields = input
            .as_object()
            .ok_or(Error("INVALID_MAPPED_DATA_INPUT"))?;
        crate::value::exact_fields(
            fields,
            &["kind", "task_path", "output_name", "mapping_relation_id"],
        )?;
        for value in fields.values() {
            charge(
                value
                    .as_str()
                    .ok_or(Error("INVALID_MAPPED_DATA_INPUT"))?
                    .len(),
            )?;
        }
        if limits.nodes < 5 || limits.depth < 1 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if admit {
            admit_wire(input, limits, charge)?;
        }
        if input["kind"] != "output" {
            return Err(Error("INVALID_MAPPED_DATA_INPUT"));
        }
        let producer_task_path = input["task_path"].as_str().expect("validated strings");
        let output_name = input["output_name"].as_str().expect("validated strings");
        let mapping_relation_id = input["mapping_relation_id"]
            .as_str()
            .expect("validated strings");
        for part in producer_task_path.split('/') {
            asset::identifier(part, limits)?;
        }
        asset::identifier(output_name, limits)?;
        asset::content_ref(mapping_relation_id, "partition_mapping")?;
        Ok(Self {
            producer_task_path,
            output_name,
            mapping_relation_id,
        })
    }

    pub fn producer_task_path(&self) -> &str {
        self.producer_task_path
    }
    pub fn output_name(&self) -> &str {
        self.output_name
    }
    pub fn mapping_relation_id(&self) -> &str {
        self.mapping_relation_id
    }
}

impl TaskPartitionAssignments {
    /// Exact, allocation-free association with a wire map already admitted under
    /// the caller's document limits. No native membership/permission is implied.
    pub fn validate_wire(
        &self,
        input: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let entries = input.as_object().ok_or(Error("INVALID_TASK_PARTITIONS"))?;
        charge(1)?;
        if entries.len() != self.selections.len() {
            return Err(Error("INVALID_TASK_PARTITIONS"));
        }
        for ((path, selected), (wire_path, raw)) in self.selections.iter().zip(entries) {
            charge(path.len() + wire_path.len() + 1)?;
            if path != wire_path {
                return Err(Error("INVALID_TASK_PARTITIONS"));
            }
            let fields = raw
                .as_object()
                .ok_or(Error("INVALID_PARTITION_SELECTION"))?;
            charge(
                selected.space_revision_id().len()
                    + raw["space_revision_id"].as_str().map(str::len).unwrap_or(0)
                    + 3,
            )?;
            if fields.len() != 2 + usize::from(selected.time_axis_binding_id().is_some())
                || raw["space_revision_id"].as_str() != Some(selected.space_revision_id())
                || raw["member_index"].as_u64() != u64::try_from(selected.member_index()).ok()
            {
                return Err(Error("INVALID_TASK_PARTITIONS"));
            }
            match (
                selected.time_axis_binding_id(),
                fields.get("time_axis_binding_id"),
            ) {
                (Some(expected), Some(actual)) => {
                    charge(expected.len() + actual.as_str().map(str::len).unwrap_or(0))?;
                    if actual.as_str() != Some(expected) {
                        return Err(Error("INVALID_TASK_PARTITIONS"));
                    }
                }
                (None, None) => {}
                _ => return Err(Error("INVALID_TASK_PARTITIONS")),
            }
        }
        Ok(())
    }

    /// `tasks` belongs to the caller's validated Definition. Every supplied
    /// assignment is validated, including tasks outside a later target subset.
    /// The candidate map remains private until the complete batch succeeds.
    pub fn parse(
        input: &Value,
        tasks: &[Value],
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, Some(tasks), limits, charge, true)
    }

    /// Admit the whole finite SOURCE map before a Definition exists. This proves
    /// syntax only; workflow admission must still check every exact task path.
    pub fn parse_unbound(
        input: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, None, limits, charge, true)
    }

    /// Prove complete SOURCE/request syntax without building a discarded map.
    pub fn validate_unbound(
        input: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        Self::parse_inner(input, None, limits, charge, false).map(|_| ())
    }

    fn parse_inner(
        input: &Value,
        tasks: Option<&[Value]>,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        retain: bool,
    ) -> Result<Self, Error> {
        Self::validate_shape(input, tasks, limits, charge)?;
        admit_wire(input, limits, charge)?;
        Self::retain(input, limits, charge, retain)
    }

    fn validate_shape(
        input: &Value,
        tasks: Option<&[Value]>,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        limits.validate()?;
        charge(1)?;
        let entries = input.as_object().ok_or(Error("INVALID_TASK_PARTITIONS"))?;
        if entries.is_empty() {
            return Err(Error("EMPTY_TASK_PARTITIONS"));
        }
        let mut nodes = 1usize;
        // Check the fixed shallow shape without allocating a canonical buffer
        // or recursively walking attacker-supplied nested values.
        for (path, raw) in entries {
            charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let fields = raw
                .as_object()
                .ok_or(Error("INVALID_PARTITION_SELECTION"))?;
            let expected = if fields.contains_key("time_axis_binding_id") {
                &["space_revision_id", "member_index", "time_axis_binding_id"][..]
            } else {
                &["space_revision_id", "member_index"][..]
            };
            crate::value::exact_fields(fields, expected)?;
            for name in ["space_revision_id", "time_axis_binding_id"] {
                if let Some(value) = fields.get(name) {
                    let text = value.as_str().ok_or(Error("INVALID_PARTITION_SELECTION"))?;
                    charge(text.len())?;
                }
            }
            if raw["member_index"].as_u64().is_none() {
                return Err(Error("INVALID_PARTITION_SELECTION"));
            }
            nodes = nodes
                .checked_add(fields.len() + 1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if nodes > limits.nodes || limits.depth < 2 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            for part in path.split('/') {
                asset::identifier(part, limits)?;
            }
            let mut known = tasks.is_none();
            for task in tasks.unwrap_or(&[]) {
                let candidate = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
                charge(
                    path.len()
                        .checked_add(candidate.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                known |= candidate == path;
            }
            if !known {
                return Err(Error("UNKNOWN_TASK_PARTITION_PATH"));
            }
        }
        Ok(())
    }

    fn retain(
        input: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        retain: bool,
    ) -> Result<Self, Error> {
        let entries = input.as_object().expect("admitted assignment shape");
        let capacity = if retain { entries.len() } else { 0 };
        charge(
            capacity
                .checked_mul(std::mem::size_of::<(String, PartitionSelection)>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut selections = Vec::with_capacity(capacity);
        for (path, raw) in entries {
            let string_bytes = raw
                .as_object()
                .expect("validated shape")
                .values()
                .filter_map(Value::as_str)
                .try_fold(path.len(), |sum, value| {
                    sum.checked_add(value.len()).ok_or(Error("RESOURCE_LIMIT"))
                })?;
            // Whole-map shape/wire admission precedes this decoder. Reserve
            // identifier scans and actual retained string copies, plus every
            // remaining fixed-field lookup and content_ref prefix allocation.
            // No second canonical buffer, field vector or tree insertion remains.
            let fields = raw.as_object().expect("validated shape");
            let lookup_bytes = fields.keys().try_fold(
                "space_revision_id".len() + "member_index".len() + "time_axis_binding_id".len(),
                |sum, name| sum.checked_add(name.len()).ok_or(Error("RESOURCE_LIMIT")),
            )?;
            let prefix_bytes = "partition_space:sha256:".len()
                + if fields.contains_key("time_axis_binding_id") {
                    "partition_time_axis:sha256:".len()
                } else {
                    0
                };
            let fixed = lookup_bytes
                .checked_mul(fields.len())
                .and_then(|n| n.checked_add(prefix_bytes))
                .and_then(|n| n.checked_add(std::mem::size_of::<[usize; 12]>()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            charge(
                string_bytes
                    .checked_mul(if retain { 2 } else { 1 })
                    .and_then(|n| n.checked_add(fixed))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if retain {
                let selection = PartitionSelection::parse_admitted(raw, limits)?;
                selections.push((path.clone(), selection));
            } else {
                PartitionSelection::validate_admitted(raw, limits)?;
            }
        }
        Ok(Self { selections })
    }

    pub fn assigned(&self) -> impl Iterator<Item = (&str, &PartitionSelection)> {
        self.selections
            .iter()
            .map(|(path, selection)| (path.as_str(), selection))
    }

    /// The global selection is a default, not a competing child override.
    /// Selection identity includes an optional exact TIME binding.
    /// The caller supplies a task path already validated against the Definition;
    /// this lookup does not replace task/command membership validation.
    pub fn effective<'a>(
        &'a self,
        task_path: &str,
        global: Option<&'a PartitionSelection>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<&'a PartitionSelection>, Error> {
        for (path, selection) in &self.selections {
            charge(
                path.len()
                    .checked_add(task_path.len())
                    .and_then(|n| n.checked_add(1))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if path == task_path {
                return Ok(Some(selection));
            }
        }
        Ok(global)
    }
}
