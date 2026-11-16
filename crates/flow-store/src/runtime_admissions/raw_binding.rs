//! Borrowed admission candidates, not native admission authority. The caller
//! keeps channel SQL, Binding::validate and dependency proofs at their old gates.
use super::*;
use std::ops::Range;

const CORRUPT: Error = Error("CORRUPT_STORE");

/// Fixed selections only. Even absent fields retain their distinction from null.
struct Fields<'a, const N: usize> {
    raw: &'a [u8],
    ranges: [Option<Range<usize>>; N],
    count: usize,
}

impl<'a, const N: usize> Fields<'a, N> {
    fn read(raw: &'a [u8], limits: flow_model::Limits, names: [&str; N]) -> Result<Self, Error> {
        let (count, ranges) =
            json::canonical_object_members(raw, limits, names).map_err(|_| CORRUPT)?;
        Ok(Self { raw, ranges, count })
    }

    fn get(&self, index: usize) -> Option<&'a [u8]> {
        self.ranges[index].clone().map(|range| &self.raw[range])
    }

    fn required(&self, index: usize) -> Result<&'a [u8], Error> {
        self.get(index).ok_or(CORRUPT)
    }

    fn closed(&self) -> Result<(), Error> {
        if self.count == N && self.ranges.iter().all(Option::is_some) {
            Ok(())
        } else {
            Err(CORRUPT)
        }
    }
}

fn text(raw: &[u8]) -> Result<String, Error> {
    // Only a scalar string is decoded, never a candidate container.
    serde_json::from_slice::<String>(raw).map_err(|_| CORRUPT)
}

fn indexed<'a, const N: usize>(
    raw: Option<&'a [u8]>,
    limits: flow_model::Limits,
    names: [&str; N],
) -> Result<[Option<&'a [u8]>; N], Error> {
    match raw {
        Some(raw) if raw.first() == Some(&b'{') => {
            let fields = Fields::read(raw, limits, names)?;
            Ok(std::array::from_fn(|index| fields.get(index)))
        }
        _ => Ok([None; N]),
    }
}

fn indexed_equal(left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    // Value's immutable-index null behavior belongs ONLY to comparisons. No
    // selection is replaced by a fabricated null, and accessors retain absence.
    match (left, right) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        (Some(raw), None) | (None, Some(raw)) => raw == b"null",
    }
}

fn string_equal(raw: Option<&[u8]>, expected: &str) -> bool {
    raw.and_then(|raw| text(raw).ok())
        .is_some_and(|value| value == expected)
}

/// Complete canonical screening, then fixed borrowed root selections. This
/// screens all metadata without materializing it, but is not a whole-loader
/// memory bound: later credential/context consumers still need migration.
pub(super) struct Candidate<'a> {
    binding: Option<&'a [u8]>,
    incarnation: Option<&'a [u8]>,
    owner_generation: Option<&'a [u8]>,
    context: Option<&'a [u8]>,
    resources: Option<&'a [u8]>,
    command: Option<&'a [u8]>,
    request_digest: Option<&'a [u8]>,
    limits: flow_model::Limits,
}

impl<'a> Candidate<'a> {
    pub(super) fn read(raw: &'a [u8], limits: flow_model::Limits) -> Result<Self, Error> {
        let root = Fields::read(raw, limits, *FIELDS)?;
        root.closed()?;
        // Safe standalone as well as after raw_prefix. Do not hoist binding,
        // context or resource semantics into this already-validated prefix.
        task_context::RunIntentRead::parse(root.required(3)?, limits).map_err(|_| CORRUPT)?;
        Ok(Self {
            binding: root.get(5),
            incarnation: root.get(20),
            owner_generation: root.get(21),
            context: root.get(4),
            resources: root.get(6),
            command: root.get(3),
            request_digest: root.get(2),
            limits,
        })
    }

    /// Only the old closed seven-field decode. In particular, channel SQL and
    /// Binding::validate must run in the caller before verify_relations.
    pub(super) fn binding(&self) -> Result<Binding, Error> {
        let fields = Fields::read(
            self.binding.ok_or(CORRUPT)?,
            self.limits,
            [
                "channel_id",
                "incarnation",
                "owner_generation",
                "run_id",
                "attempt_id",
                "segment_id",
                "task_path",
            ],
        )?;
        fields.closed()?;
        Ok(Binding {
            channel_id: text(fields.required(0)?)?,
            incarnation: text(fields.required(1)?)?,
            owner_generation: flow_model::worker::unsigned(&text(fields.required(2)?)?)
                .map_err(|_| CORRUPT)?,
            run_id: text(fields.required(3)?)?,
            attempt_id: text(fields.required(4)?)?,
            segment_id: text(fields.required(5)?)?,
            task_path: text(fields.required(6)?)?,
        })
    }

    pub(super) fn verify_relations(
        &self,
        binding: &Binding,
        owner_text: &str,
    ) -> Result<(), Error> {
        if !string_equal(self.incarnation, &binding.incarnation)
            || !string_equal(self.owner_generation, owner_text)
        {
            return Err(CORRUPT);
        }
        let [context_owner, context_task, context_resources] = indexed(
            self.context,
            self.limits,
            ["owner_generation", "task_path", "resources"],
        )?;
        if !indexed_equal(context_owner, self.owner_generation)
            || !string_equal(context_task, &binding.task_path)
        {
            return Err(CORRUPT);
        }
        let [task_path] = indexed(self.arguments()?, self.limits, ["task_path"])?;
        if !string_equal(task_path, &binding.task_path)
            || !indexed_equal(self.resources, context_resources)
        {
            return Err(CORRUPT);
        }
        Ok(())
    }

    /// Acceptance-equivalent to Model check_resources, with every error mapped
    /// to CORRUPT_STORE as at the original admission-reader call site. External
    /// values stream one at a time; names use the original exact capacity lookup.
    pub(super) fn check_resources(&self, profile: &OperationalProfile) -> Result<(), Error> {
        let fields = Fields::read(
            self.resources.ok_or(CORRUPT)?,
            profile.limits,
            [
                "workers",
                "cpu_units",
                "memory_bytes",
                "staging_bytes",
                "log_bytes",
                "external",
            ],
        )?;
        fields.closed()?;
        for (index, (field, limit)) in [
            ("workers", "worker_count"),
            ("cpu_units", "cpu_units"),
            ("memory_bytes", "memory_reservation_bytes"),
            ("staging_bytes", "staging_bytes"),
            ("log_bytes", "log_memory_bytes"),
        ]
        .iter()
        .enumerate()
        {
            let requested = flow_model::worker::unsigned(&text(fields.required(index)?)?)
                .map_err(|_| CORRUPT)?;
            if (*field == "workers" && requested != 1)
                || requested > profile.limit(limit).map_err(|_| CORRUPT)? as u64
                || (*field == "log_bytes"
                    && requested > profile.limit("log_spool_bytes").map_err(|_| CORRUPT)? as u64)
            {
                return Err(CORRUPT);
            }
        }
        let external = fields.required(5)?;
        json::visit_canonical_object_members(external, profile.limits, &mut |name, range| {
            let amount =
                flow_model::worker::unsigned(&text(&external[range])?).map_err(|_| CORRUPT)?;
            let capacity = profile.payload["limits"]["external_resource_units"]
                .get(name)
                .and_then(Value::as_str)
                .map(flow_model::worker::unsigned)
                .transpose()
                .map_err(|_| CORRUPT)?
                .unwrap_or(0);
            if amount > capacity {
                Err(CORRUPT)
            } else {
                Ok(())
            }
        })
        .map_err(|_| CORRUPT)
    }

    pub(super) fn command_raw(&self) -> Result<&'a [u8], Error> {
        self.command.ok_or(CORRUPT)
    }

    pub(super) fn context_raw(&self) -> Result<&'a [u8], Error> {
        self.context.ok_or(CORRUPT)
    }

    pub(super) fn request_digest(&self) -> Result<String, Error> {
        text(self.request_digest.ok_or(CORRUPT)?)
    }

    fn arguments(&self) -> Result<Option<&'a [u8]>, Error> {
        let [arguments] = indexed(Some(self.command_raw()?), self.limits, ["arguments"])?;
        Ok(arguments)
    }

    pub(super) fn construction_id(&self) -> Result<String, Error> {
        let [construction] = indexed(self.arguments()?, self.limits, ["construction_id"])?;
        text(construction.ok_or(CORRUPT)?)
    }

    pub(super) fn workflow_id(&self) -> Result<Option<String>, Error> {
        let [workflow] = indexed(self.arguments()?, self.limits, ["workflow_id"])?;
        workflow.map(text).transpose()
    }
}

#[cfg(test)]
#[path = "raw_binding_tests.rs"]
mod tests;
