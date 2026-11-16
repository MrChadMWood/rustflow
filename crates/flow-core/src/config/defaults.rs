//! Explicit schema-annotation lowering, separate from layer instance validation.
use super::{Budget, check, props};
use flow_model::{Error, json::FieldRead, value};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

fn tagged(raw: FieldRead<'_>, budget: &mut Budget, depth: usize) -> Result<Value, Error> {
    budget.step(depth)?;
    let result = if raw.array_len()?.is_some() {
        let mut result = Vec::new();
        raw.visit_array(&mut |_, item| {
            result.push(tagged(item, budget, depth + 1)?);
            Ok(())
        })?;
        json!({"tag":"list","items":result})
    } else if raw.object_len()?.is_some() {
        let mut result = Map::new();
        raw.visit_object(&mut |key, item| {
            result.insert(key.to_owned(), tagged(item, budget, depth + 1)?);
            Ok(())
        })?;
        json!({"tag":"map","entries":result})
    } else if raw.is_string() {
        json!({"tag":"text","value":raw.text(Error("UNSUPPORTED_SCHEMA_DEFAULT_VALUE"))?})
    } else {
        // Only a primitive is owned here, at the original annotation lowering
        // gate after its occurrence step. Never parse a default container.
        let primitive;
        let raw = match raw {
            FieldRead::Value(value) => value,
            FieldRead::Canonical(slice) => {
                primitive = flow_model::json::parse(slice.bytes(), budget.limits)?;
                &primitive
            }
        };
        match raw {
            Value::Null => json!({"tag":"null"}),
            Value::Bool(v) => json!({"tag":"bool","value":v}),
            Value::Number(n) => {
                if !n.as_i64().is_some_and(|v| v.unsigned_abs() < (1u64 << 53)) {
                    return Err(Error("UNSUPPORTED_SCHEMA_DEFAULT_VALUE"));
                }
                json!({"tag":"int","decimal":n.to_string()})
            }
            _ => return Err(Error("UNSUPPORTED_SCHEMA_DEFAULT_VALUE")),
        }
    };
    budget.reserve(&result)?;
    Ok(result)
}

struct Lowerer<'a> {
    budget: &'a mut Budget,
    origins: BTreeMap<String, String>,
}
impl Lowerer<'_> {
    fn node(
        &mut self,
        schema: FieldRead<'_>,
        seed: Option<(Value, String)>,
        schema_pointer: &str,
        path: &str,
        depth: usize,
    ) -> Result<Option<Value>, Error> {
        self.budget.step(depth)?;
        let (mut selected, pointer) = if let Some(seed) = seed {
            seed
        } else if let Some(default) = schema.member("default")? {
            (
                tagged(default, self.budget, depth)?,
                self.budget.pointer(schema_pointer, "default")?,
            )
        } else {
            return Ok(None);
        };
        value::validate(&selected, self.budget.limits)?;
        check(
            schema,
            FieldRead::Value(&selected),
            false,
            self.budget,
            depth,
        )?;
        self.budget
            .reserve(&json!({"path":path,"pointer":pointer}))?;
        self.origins.insert(path.to_owned(), pointer.clone());
        if selected["tag"] == "map" {
            let mut incoming = selected["entries"]
                .as_object()
                .ok_or(Error("INVALID_VALUE"))?
                .clone();
            let mut output = Map::new();
            let properties_pointer = self.budget.pointer(schema_pointer, "properties")?;
            props(schema)?.visit_object(&mut |name, child_schema| {
                let child_path = self.budget.pointer(path, name)?;
                let child_schema_pointer = self.budget.pointer(&properties_pointer, name)?;
                let seed = incoming
                    .remove(name)
                    .map(|value| {
                        self.budget
                            .pointer(&pointer, name)
                            .map(|pointer| (value, pointer))
                    })
                    .transpose()?;
                if let Some(child) = self.node(
                    child_schema,
                    seed,
                    &child_schema_pointer,
                    &child_path,
                    depth + 1,
                )? {
                    output.insert(name.to_owned(), child);
                }
                Ok(())
            })?;
            selected["entries"] = Value::Object(output);
        }
        // Lists are atomic CFG-1 values: no element creation or item mutation.
        // Defaults are a partial layer, not an implicit complete instance.
        // Required members are checked after all six layers have merged.
        check(
            schema,
            FieldRead::Value(&selected),
            false,
            self.budget,
            depth,
        )?;
        Ok(Some(selected))
    }
}

pub(super) fn validate_annotation(
    schema: FieldRead<'_>,
    budget: &mut Budget,
    depth: usize,
) -> Result<(), Error> {
    if schema.member("default")?.is_some() {
        Lowerer {
            budget,
            origins: BTreeMap::new(),
        }
        .node(schema, None, "", "", depth)?;
    }
    Ok(())
}

pub(super) fn lower(
    schema: FieldRead<'_>,
    pointer: &str,
    budget: &mut Budget,
) -> Result<(Value, BTreeMap<String, String>), Error> {
    let mut lowerer = Lowerer {
        budget,
        origins: BTreeMap::new(),
    };
    let seed = schema
        .member("default")?
        .is_none()
        .then(|| (json!({"tag":"map","entries":{}}), pointer.to_owned()));
    let result = lowerer
        .node(schema, seed, pointer, "", 0)?
        .ok_or(Error("INVALID_CONFIG_SCHEMA"))?;
    Ok((result, lowerer.origins))
}
