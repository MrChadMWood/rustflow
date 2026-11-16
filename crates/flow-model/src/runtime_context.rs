//! Pure manual-context derivation from the native fenced channel binding.
use crate::{
    Error, Limits, binding, identity, value,
    worker::{self, Binding},
};
use serde_json::{Value, json};

mod raw;
pub use raw::verify_invocation_metadata_canonical;

pub fn manual(raw: &Value, configuration: &Value, limits: Limits) -> Result<Value, Error> {
    invocation(raw, configuration, None, limits)
}

pub fn invocation(
    raw: &Value,
    configuration: &Value,
    partition: Option<&crate::partition::BoundPartition>,
    limits: Limits,
) -> Result<Value, Error> {
    value::exact_fields(
        raw.as_object().ok_or(Error("INVALID_CHANNEL_BINDING"))?,
        &[
            "channel_id",
            "incarnation",
            "owner_generation",
            "run_id",
            "attempt_id",
            "segment_id",
            "task_path",
        ],
    )?;
    let text = |key: &str| {
        raw[key]
            .as_str()
            .map(str::to_owned)
            .ok_or(Error("INVALID_CHANNEL_BINDING"))
    };
    let bound = Binding {
        channel_id: text("channel_id")?,
        incarnation: text("incarnation")?,
        owner_generation: worker::unsigned(&text("owner_generation")?)?,
        run_id: text("run_id")?,
        attempt_id: text("attempt_id")?,
        segment_id: text("segment_id")?,
        task_path: text("task_path")?,
    };
    bound.validate(limits)?;
    value::validate(configuration, limits)?;
    let mut fields = serde_json::Map::new();
    for name in ["run_id", "attempt_id", "segment_id", "task_path"] {
        fields.insert(
            name.into(),
            json!({"presence":"PRESENT","value":{"tag":"text","value":raw[name]}}),
        );
    }
    fields.insert(
        "invocation_kind".into(),
        json!({"presence":"PRESENT","value":{"tag":"text","value":"MANUAL"}}),
    );
    fields.insert(
        "configuration".into(),
        json!({"presence":"PRESENT","value":configuration}),
    );
    for name in ["mapped_key", "partition_key", "logical_interval"] {
        fields.insert(name.into(), json!({"presence":"ABSENT"}));
    }
    if let Some(partition) = partition {
        fields.insert(
            "partition_key".into(),
            json!({"presence":"PRESENT","value":partition.runtime_key(limits)?}),
        );
    }
    let result = Value::Object(fields);
    identity::canonical(&result, limits)?;
    Ok(result)
}

/// Compare stored manual metadata without rebuilding an owned context tree.
/// The returned partition key still requires exact native selection validation.
pub fn verify_invocation_metadata<'a>(
    bound: &Binding,
    configuration: &Value,
    candidate: &'a Value,
    limits: Limits,
) -> Result<Option<&'a Value>, Error> {
    bound.validate(limits)?;
    value::validate(configuration, limits)?;
    identity::canonical(candidate, limits)?;
    value::exact_fields(
        candidate
            .as_object()
            .ok_or(Error("INVALID_RUNTIME_CONTEXT"))?,
        &[
            "run_id",
            "attempt_id",
            "segment_id",
            "task_path",
            "invocation_kind",
            "configuration",
            "mapped_key",
            "partition_key",
            "logical_interval",
        ],
    )?;
    for (name, expected) in [
        ("run_id", bound.run_id.as_str()),
        ("attempt_id", bound.attempt_id.as_str()),
        ("segment_id", bound.segment_id.as_str()),
        ("task_path", bound.task_path.as_str()),
        ("invocation_kind", "MANUAL"),
    ] {
        let actual = present(&candidate[name])?;
        value::exact_fields(
            actual.as_object().ok_or(Error("INVALID_RUNTIME_CONTEXT"))?,
            &["tag", "value"],
        )?;
        if actual["tag"] != "text" || actual["value"].as_str() != Some(expected) {
            return Err(Error("INVALID_RUNTIME_CONTEXT"));
        }
    }
    if present(&candidate["configuration"])? != configuration {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    for name in ["mapped_key", "logical_interval"] {
        absent(&candidate[name])?;
    }
    let partition = &candidate["partition_key"];
    if partition["presence"] == "PRESENT" {
        present(partition).map(Some)
    } else {
        absent(partition)?;
        Ok(None)
    }
}

fn present(field: &Value) -> Result<&Value, Error> {
    value::exact_fields(
        field.as_object().ok_or(Error("INVALID_RUNTIME_CONTEXT"))?,
        &["presence", "value"],
    )?;
    if field["presence"] != "PRESENT" {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    field.get("value").ok_or(Error("INVALID_RUNTIME_CONTEXT"))
}

fn absent(field: &Value) -> Result<(), Error> {
    value::exact_fields(
        field.as_object().ok_or(Error("INVALID_RUNTIME_CONTEXT"))?,
        &["presence"],
    )?;
    if field["presence"] != "ABSENT" {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    Ok(())
}

pub fn pending(task: &Value, limits: Limits) -> Result<Value, Error> {
    let mut pending = serde_json::Map::new();
    for (name, declaration) in task["bindings"]
        .as_object()
        .ok_or(Error("INVALID_TASK_BINDINGS"))?
    {
        if let binding::Binding::Context(field) = binding::parse(declaration, limits)? {
            if !binding::CONTEXT_FIELDS.contains(&field) {
                return Err(Error("UNSUPPORTED_CONTEXT_FIELD"));
            }
            pending.insert(name.clone(), declaration.clone());
        }
    }
    Ok(Value::Object(pending))
}
