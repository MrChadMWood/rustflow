use super::{Error, Result};
use flow_model::{
    identity::blob_digest,
    native_task::MAX_PREDECESSORS,
    ordinary_retry::RetryPolicy,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::MAX_TASKS;
use serde::{Deserialize, Deserializer, Serialize, de};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    marker::PhantomData,
};

const MAX_RUN_BYTES: usize = 512 * 1024;
const MAX_SOURCE_BYTES: usize = 64 * 1024;
pub const MAX_REQUEST_BYTES: usize = 512 * 1024;
pub const MAX_REPLY_BYTES: usize = 1024;

/// Serde's derived struct visitor also accepts positional arrays by default.
/// The wire requires JSON objects at every struct boundary.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct MapOnly<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> de::Visitor<'de> for MapOnly<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        d.deserialize_map(MapOnly(PhantomData))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub name: String,
    #[serde(deserialize_with = "unique_inputs")]
    pub inputs: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "unique_after",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub after: Vec<String>,
    #[serde(
        default,
        deserialize_with = "present_retry",
        skip_serializing_if = "Option::is_none"
    )]
    pub retry: Option<RetryPolicy>,
}

impl Task {
    /// Required-success predecessors, independent of the worker's input bindings.
    pub fn predecessors(&self) -> Vec<String> {
        self.after
            .iter()
            .chain(self.inputs.values())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect()
    }
}

fn unique_after<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<String>, D::Error> {
    struct After;
    impl<'de> de::Visitor<'de> for After {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded array of unique predecessor identifiers")
        }

        fn visit_seq<A: de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut after = BTreeSet::new();
            while let Some(name) = seq.next_element::<String>()? {
                if after.len() == MAX_PREDECESSORS || !identifier(&name) || !after.insert(name) {
                    return Err(de::Error::custom("invalid control predecessors"));
                }
            }
            Ok(after.into_iter().collect())
        }
    }
    d.deserialize_seq(After)
}

fn present_retry<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<RetryPolicy>, D::Error> {
    Object::<RetryPolicy>::deserialize(d).map(|Object(retry)| Some(retry))
}

fn unique_inputs<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error> {
    struct Inputs;
    impl<'de> de::Visitor<'de> for Inputs {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded input-binding map")
        }

        fn visit_map<A: de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut inputs = BTreeMap::new();
            while let Some((key, value)) = map.next_entry()? {
                if inputs.len() == MAX_PREDECESSORS || inputs.insert(key, value).is_some() {
                    return Err(de::Error::custom("invalid input bindings"));
                }
            }
            Ok(inputs)
        }
    }
    d.deserialize_map(Inputs)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    version: u8,
    pub source: String,
    #[serde(deserialize_with = "task_objects")]
    pub tasks: Vec<Task>,
    #[serde(
        default,
        deserialize_with = "present_repair_source",
        skip_serializing_if = "Option::is_none"
    )]
    pub repair_source: Option<String>,
}

fn present_repair_source<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

fn task_objects<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<Task>, D::Error> {
    Ok(Vec::<Object<Task>>::deserialize(d)?
        .into_iter()
        .map(|Object(task)| task)
        .collect())
}

pub fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

impl Plan {
    pub fn read(stdin: impl Read) -> Result<Self> {
        let mut raw = Vec::new();
        stdin
            .take(MAX_RUN_BYTES as u64 + 1)
            .read_to_end(&mut raw)
            .map_err(|_| Error::Contract)?;
        if raw.len() > MAX_RUN_BYTES {
            return Err(Error::Contract);
        }
        let Object(mut plan): Object<Self> =
            serde_json::from_str(std::str::from_utf8(&raw).map_err(|_| Error::Contract)?)
                .map_err(|_| Error::Contract)?;
        if plan.version != 1
            || plan.source.is_empty()
            || plan.source.len() > MAX_SOURCE_BYTES
            || plan.source.contains('\0')
            || plan.repair_source.as_ref().is_some_and(|source| {
                source.is_empty() || source.len() > MAX_SOURCE_BYTES || source.contains('\0')
            })
            || plan.tasks.is_empty()
            || plan.tasks.len() > MAX_TASKS as usize
            || plan.tasks.iter().any(|task| {
                !identifier(&task.name)
                    || task.retry.is_some_and(|retry| !retry.is_valid())
                    || task
                        .inputs
                        .iter()
                        .any(|(key, value)| !identifier(key) || !identifier(value))
            })
        {
            return Err(Error::Contract);
        }
        plan.tasks.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(plan)
    }

    pub fn topological(&self) -> Result<Vec<&Task>> {
        let mut pending = self
            .tasks
            .iter()
            .map(|task| (task.name.as_str(), (task, task.predecessors())))
            .collect::<BTreeMap<_, _>>();
        if pending.len() != self.tasks.len() {
            return Err(Error::Contract);
        }
        let mut order = Vec::with_capacity(pending.len());
        let mut seen = BTreeSet::new();
        while !pending.is_empty() {
            let size = pending.len();
            pending.retain(|name, (task, predecessors)| {
                if predecessors
                    .iter()
                    .all(|upstream| seen.contains(upstream.as_str()))
                {
                    seen.insert(*name);
                    order.push(*task);
                    false
                } else {
                    true
                }
            });
            if pending.len() == size {
                return Err(Error::Contract); // cycle or missing upstream
            }
        }
        Ok(order)
    }

    pub fn digest(&self) -> Result<String> {
        let mut bytes = b"rustflow/local-preview/plan/v1\0".to_vec();
        serde_json::to_writer(&mut bytes, self).map_err(|_| Error::Contract)?;
        Ok(blob_digest(&bytes))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Scalar {
    Null,
    Bool(bool),
    Integer(i64),
}

impl Scalar {
    pub fn from_bundle(bundle: &ResultBundle) -> Result<Self> {
        if !bundle.is_inline_ordinary() {
            return Err(Error::Native);
        }
        match bundle.proposal() {
            ProposedOutcome::Succeeded {
                returned: Some(value),
                ..
            } => match value {
                ReturnValue::Null => Ok(Self::Null),
                ReturnValue::Bool(value) => Ok(Self::Bool(*value)),
                ReturnValue::Integer(value) => Ok(Self::Integer(*value)),
                ReturnValue::Artifact(_) => Err(Error::Native),
            },
            _ => Err(Error::Native),
        }
    }

    pub fn proposal(self) -> ProposedOutcome {
        let value = match self {
            Self::Null => ReturnValue::Null,
            Self::Bool(value) => ReturnValue::Bool(value),
            Self::Integer(value) => ReturnValue::Integer(value),
        };
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        }
    }
}

#[derive(Serialize)]
pub struct Request<'a> {
    pub version: u8,
    pub source: &'a str,
    pub task: &'a str,
    pub inputs: BTreeMap<&'a str, Scalar>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    version: u8,
    status: Status,
    #[serde(default, deserialize_with = "present_scalar")]
    value: Option<Scalar>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Succeeded,
    Failed,
    Retryable,
}

fn present_scalar<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Scalar>, D::Error> {
    Scalar::deserialize(d).map(Some)
}

#[derive(Debug, PartialEq, Eq)]
pub enum AttemptReply {
    Succeeded(Scalar),
    Failed,
    Retryable,
}

/// A well-formed known failure is distinct from an uncertain exchange.
pub fn parse_reply(bytes: &[u8]) -> Result<AttemptReply> {
    let Object(reply): Object<Reply> = serde_json::from_slice(bytes).map_err(|_| Error::Child)?;
    match (reply.version, reply.status, reply.value) {
        (1, Status::Succeeded, Some(value)) => Ok(AttemptReply::Succeeded(value)),
        (1, Status::Failed, None) => Ok(AttemptReply::Failed),
        (1, Status::Retryable, None) => Ok(AttemptReply::Retryable),
        _ => Err(Error::Child),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_tasks(tasks: &str) -> Result<Plan> {
        Plan::read(format!(r#"{{"version":1,"source":"...","tasks":[{tasks}]}}"#).as_bytes())
    }

    #[test]
    fn after_requires_a_bounded_array_of_unique_identifiers() {
        for after in [
            "null",
            "{}",
            "true",
            r#""producer""#,
            "[null]",
            "[1]",
            "[[]]",
            r#"[""]"#,
            r#"["has-hyphen"]"#,
            r#"["1producer"]"#,
            r#"["é"]"#,
            r#"["producer","\u0070roducer"]"#,
        ] {
            assert!(
                read_tasks(&format!(
                    r#"{{"name":"consumer","inputs":{{}},"after":{after}}}"#
                ))
                .is_err(),
                "{after}"
            );
        }
        assert!(read_tasks(r#"{"name":"consumer","inputs":{},"after":[],"after":[]}"#).is_err());

        let read_after = |after| {
            read_tasks(&format!(
                r#"{{"name":"consumer","inputs":{{}},"after":{after}}}"#
            ))
        };
        let names: Vec<_> = (0..=64).map(|i| format!("_producer{i:02}")).collect();
        let array = |count| serde_json::to_string(&names[..count]).unwrap();
        assert_eq!(read_after(array(64)).unwrap().tasks[0].after, names[..64]);
        assert!(read_after(array(65)).is_err());
        assert!(read_after(format!("[\"{}\"]", "a".repeat(65))).is_err());
    }

    #[test]
    fn topological_uses_the_deduplicated_data_and_control_union() {
        let plan = read_tasks(
            r#"{"name":"a_join","inputs":{"left":"z_data","right":"z_data"},"after":["z_data","b_gate"]},
               {"name":"b_gate","inputs":{},"after":["root"]},
               {"name":"z_data","inputs":{"value":"root"}},
               {"name":"root","inputs":{}}"#,
        )
        .unwrap();
        let order = plan.topological().unwrap();
        assert_eq!(order.first().unwrap().name, "root");
        let join = order.last().unwrap();
        assert_eq!(join.name, "a_join");
        assert_eq!(join.predecessors(), ["b_gate", "z_data"]);
        assert_eq!(join.inputs.len(), 2);
    }

    #[test]
    fn topological_rejects_invalid_control_and_mixed_graphs() {
        for tasks in [
            r#"{"name":"a","inputs":{},"after":["missing"]}"#,
            r#"{"name":"a","inputs":{},"after":["a"]}"#,
            r#"{"name":"a","inputs":{},"after":["b"]},{"name":"b","inputs":{},"after":["a"]}"#,
            r#"{"name":"a","inputs":{},"after":["b"]},{"name":"b","inputs":{"value":"a"}}"#,
        ] {
            assert!(read_tasks(tasks).unwrap().topological().is_err(), "{tasks}");
        }
    }

    #[test]
    fn omitted_and_empty_control_lists_preserve_v1_bytes_and_digest() {
        let canonical = r#"{"version":1,"source":"...","tasks":[{"name":"extract","inputs":{}},{"name":"join","inputs":{"value":"extract"},"retry":{"delay_ms":1000}}]}"#;
        let explicit = canonical.replace(r#""retry":"#, r#""after":[],"retry":"#);
        for raw in [canonical, explicit.as_str()] {
            let plan = Plan::read(raw.as_bytes()).unwrap();
            assert_eq!(serde_json::to_vec(&plan).unwrap(), canonical.as_bytes());
            assert_eq!(
                plan.digest().unwrap(),
                "sha256:a99a3b4260b82b8233565416f49f7c398dab794802208ebcb99324b6da6b3917"
            );
        }
    }

    #[test]
    fn control_list_order_does_not_affect_digest_but_edge_presence_does() {
        let digest = |after| {
            read_tasks(&format!(
                r#"{{"name":"join","inputs":{{"value":"data"}},"after":{after}}},
                   {{"name":"gate","inputs":{{}}}},{{"name":"data","inputs":{{}}}}"#,
            ))
            .unwrap()
            .digest()
            .unwrap()
        };
        assert_eq!(digest(r#"["gate","data"]"#), digest(r#"["data","gate"]"#));
        assert_ne!(digest(r#"["data","gate"]"#), digest(r#"["gate"]"#));
        assert_ne!(digest(r#"["gate"]"#), digest("[]"));
    }

    #[test]
    fn reply_distinguishes_null_from_absent_and_refuses_non_scalars() {
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"succeeded","value":null}"#).unwrap(),
            AttemptReply::Succeeded(Scalar::Null)
        );
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"failed"}"#).unwrap(),
            AttemptReply::Failed
        );
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"retryable"}"#).unwrap(),
            AttemptReply::Retryable
        );
        for raw in [
            r#"[1,"succeeded",null]"#,
            r#"{"version":1,"status":"succeeded"}"#,
            r#"{"version":1,"status":"succeeded","value":1.0}"#,
            r#"{"version":1,"status":"succeeded","value":9223372036854775808}"#,
            r#"{"version":1,"status":"succeeded","value":null,"value":false}"#,
            r#"{"version":1,"status":"succeeded","value":"secret"}"#,
            r#"{"version":1,"status":"failed","value":null}"#,
            r#"{"version":1,"status":"retryable","value":null}"#,
            r#"{"version":1,"status":"retryable","reason":"secret"}"#,
            r#"{"version":2,"status":"retryable"}"#,
            r#"{"version":1,"status":"failed"} {}"#,
        ] {
            assert!(parse_reply(raw.as_bytes()).is_err(), "{raw}");
        }
    }
}
