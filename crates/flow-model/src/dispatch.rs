//! Borrowed dispatch references, not producer proofs or execution capabilities.
use crate::json::FieldRead;
use crate::{Error, binding, identity, profile::OperationalProfile};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::BTreeMap;

struct Input<'a> {
    producer_command_id: &'a str,
    output_name: &'a str,
    result_id: Cow<'a, str>,
}

pub struct DispatchReferences<'a> {
    pub command_id: &'a str,
    pub run_id: &'a str,
    inputs: BTreeMap<&'a str, Input<'a>>,
    collections: BTreeMap<&'a str, Value>,
}

fn text(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(Error("CORRUPT_STORE"))
}

fn event<'a>(value: &'a Value, domain: &str) -> Result<&'a str, Error> {
    let id = text(value)?;
    if !identity::is_event_id(domain, id) {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(id)
}

fn progress_error(error: Error) -> Error {
    if error == Error("RESOURCE_LIMIT") {
        error
    } else {
        Error("CORRUPT_STORE")
    }
}

pub struct InvocationReferences<'a> {
    pub commands: &'a Value,
    pub run_id: &'a Value,
}

impl<'a> DispatchReferences<'a> {
    pub fn parse_with_lookup(
        task: &'a Value,
        invocation: InvocationReferences<'a>,
        path: &str,
        profile: &OperationalProfile,
        max_work: usize,
        completed_count: usize,
        completed: impl FnMut(&str) -> Option<&'a Value>,
    ) -> Result<Self, Error> {
        // Runtime-local allowance, not the store operation's inherited meter.
        // Canonical admission is bounded by the existing representation limits;
        // charge the complete binding representation before per-binding parsing.
        let mut remaining = max_work;
        let mut spend = |amount| {
            remaining = remaining
                .checked_sub(amount)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            Ok::<_, Error>(())
        };
        Self::parse_with_meter(
            task,
            invocation,
            path,
            profile,
            completed_count,
            completed,
            &mut spend,
        )
    }

    /// Reference projection only. Native callers may supply their inherited
    /// operation meter; exact result identity/scope still needs Store validation.
    pub fn parse_with_meter(
        task: &'a Value,
        invocation: InvocationReferences<'a>,
        path: &str,
        profile: &OperationalProfile,
        completed_count: usize,
        mut completed: impl FnMut(&str) -> Option<&'a Value>,
        spend: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_fields_with_meter(
            task,
            invocation,
            path,
            profile,
            completed_count,
            |path| Ok(completed(path).map(FieldRead::Value)),
            spend,
        )
    }

    pub fn parse_fields_with_meter(
        task: &'a Value,
        invocation: InvocationReferences<'a>,
        path: &str,
        profile: &OperationalProfile,
        completed_count: usize,
        mut completed: impl FnMut(&str) -> Result<Option<FieldRead<'a>>, Error>,
        spend: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let commands = invocation
            .commands
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?;
        let command_id = event(commands.get(path).ok_or(Error("CORRUPT_STORE"))?, "command")?;
        let run_id = event(invocation.run_id, "run")?;
        let bindings = task["bindings"].as_object().ok_or(Error("CORRUPT_STORE"))?;
        spend(
            identity::canonical(&task["bindings"], profile.limits)
                .map_err(progress_error)?
                .len()
                .checked_mul(2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut inputs = BTreeMap::new();
        let mut collections = BTreeMap::new();
        for (name, declaration) in bindings {
            let binding = binding::parse(declaration, profile.limits).map_err(progress_error)?;
            if let binding::Binding::Collection {
                task_path,
                output_name,
            } = binding
            {
                let producer_command_id = event(
                    commands.get(task_path).ok_or(Error("CORRUPT_STORE"))?,
                    "command",
                )?;
                let family = completed(task_path)?.ok_or(Error("CORRUPT_STORE"))?;
                let field = |names: &[&str]| family.path(names)?.ok_or(Error("CORRUPT_STORE"));
                if field(&["kind"])?.text(Error("CORRUPT_STORE"))?
                    != "WORKFLOW_EXPANSION_FAMILY_COMPLETED"
                    || field(&["command_id"])?.text(Error("CORRUPT_STORE"))? != producer_command_id
                    || field(&["task_path"])?.text(Error("CORRUPT_STORE"))? != task_path
                    || field(&["execution"])?.text(Error("CORRUPT_STORE"))? != "SUCCEEDED"
                    || field(&["required_outputs"])?.text(Error("CORRUPT_STORE"))? != "COMPLETE"
                    || field(&["outputs", output_name, "presence"])?.text(Error("CORRUPT_STORE"))?
                        != "PRESENT"
                    || field(&["outputs", output_name, "collection"])?
                        .array_len()?
                        .is_none()
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                match family {
                    FieldRead::Value(value) => {
                        crate::collection_input::reserve_encoding(value, profile.limits, spend)?;
                    }
                    FieldRead::Canonical(slice) => {
                        spend(slice.bytes().len())?;
                    }
                }
                let body = family
                    .canonical_bytes(profile.limits)
                    .map_err(progress_error)?;
                let candidate = json!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1",
                    "producer_command_id":producer_command_id,"output_name":output_name,
                    "seal_id":field(&["seal_id"])?.text(Error("CORRUPT_STORE"))?,"family_sequence":field(&["committed_sequence"])?.text(Error("CORRUPT_STORE"))?,
                    "family_digest":identity::blob_digest(&body)});
                crate::collection_input::CollectionReference::parse_with_meter(
                    &candidate,
                    profile.limits,
                    spend,
                )
                .map_err(progress_error)?;
                collections.insert(name.as_str(), candidate);
                continue;
            }
            let binding::Binding::Output {
                task_path,
                output_name,
                ..
            } = binding
            else {
                continue;
            };
            spend(
                task_path
                    .len()
                    .checked_add(output_name.len())
                    .and_then(|n| n.checked_add(32))
                    .ok_or(Error("RESOURCE_LIMIT"))?
                    .checked_mul(2 + commands.len().max(completed_count).max(1).ilog2() as usize)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let producer_command_id = event(
                commands.get(task_path).ok_or(Error("CORRUPT_STORE"))?,
                "command",
            )?;
            let producer = completed(task_path)?.ok_or(Error("CORRUPT_STORE"))?;
            let outputs = producer.member("outputs")?.ok_or(Error("CORRUPT_STORE"))?;
            let output_count = outputs.object_len()?.ok_or(Error("CORRUPT_STORE"))?;
            spend(
                output_name
                    .len()
                    .checked_add(16)
                    .ok_or(Error("RESOURCE_LIMIT"))?
                    .checked_mul(2 + output_count.max(1).ilog2() as usize)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let slot = outputs.member(output_name)?.ok_or(Error("CORRUPT_STORE"))?;
            if slot
                .member("presence")?
                .ok_or(Error("CORRUPT_STORE"))?
                .text(Error("CORRUPT_STORE"))?
                != "PRESENT"
            {
                return Err(Error("CORRUPT_STORE"));
            }
            // Presence/nonempty reference only. Identifier grammar and exact
            // Result identity/scope/commitment are still checked by the store.
            let result_id = slot
                .path(&["result", "record_id"])?
                .ok_or(Error("CORRUPT_STORE"))?
                .text(Error("CORRUPT_STORE"))?;
            if result_id.is_empty() {
                return Err(Error("CORRUPT_STORE"));
            }
            spend(
                name.len()
                    .checked_add(result_id.len())
                    .and_then(|n| n.checked_add(64))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            inputs.insert(
                name.as_str(),
                Input {
                    producer_command_id,
                    output_name,
                    result_id,
                },
            );
        }
        Ok(Self {
            command_id,
            run_id,
            inputs,
            collections,
        })
    }

    pub fn input_results(&self) -> Value {
        Value::Object(
            self.inputs
                .iter()
                .map(|(name, input)| {
                    (
                        (*name).to_owned(),
                        json!({
                            "producer_command_id":input.producer_command_id,
                            "output_name":input.output_name,"result_id":input.result_id
                        }),
                    )
                })
                .collect(),
        )
    }

    /// Explicit family selections remain separate from singleton Result inputs.
    /// Store authentication is required before materializing any member value.
    pub fn input_collections(&self) -> Value {
        Value::Object(
            self.collections
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
        )
    }
}
