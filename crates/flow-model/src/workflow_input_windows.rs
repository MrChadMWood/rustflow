//! Portable required-window declarations over named mapped inputs. This parser
//! grants no registry, membership, producer execution or completeness authority.
use crate::{Error, Limits, asset, partition::window::TimeWindowQuery, value};
use serde_json::{Map, Value};

pub struct RequiredInputWindow<'a> {
    input_names: &'a [Value],
    window: TimeWindowQuery<'a>,
}

impl RequiredInputWindow<'_> {
    pub fn input_names(&self) -> impl ExactSizeIterator<Item = &str> {
        self.input_names
            .iter()
            .map(|name| name.as_str().expect("validated input name"))
    }

    pub fn window(&self) -> &TimeWindowQuery<'_> {
        &self.window
    }
}

/// The entire private candidate is checked before any group becomes available.
/// `bindings` belongs to the caller's validated task; each selected binding is
/// independently checked here as a named mapped output declaration.
pub struct RequiredInputWindows<'a> {
    groups: Vec<(&'a str, RequiredInputWindow<'a>)>,
}

impl<'a> RequiredInputWindows<'a> {
    pub fn parse(
        input: &'a Value,
        bindings: &Map<String, Value>,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, limits, charge, &mut |name, charge| {
            charge(
                name.len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(bindings.len()))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let binding = bindings
                .get(name)
                .ok_or(Error("UNKNOWN_INPUT_WINDOW_BINDING"))?;
            super::partitions::MappedDataInput::parse(binding, limits, charge)?;
            Ok(())
        })
    }

    /// Reuse syntax-validated mapped inputs from the same immutable task's
    /// complete binding traversal. This supplies no native relation authority.
    /// The caller must preserve that task association and use inputs validated
    /// under the same applicable limits; this helper cannot establish either.
    pub fn parse_validated(
        input: &'a Value,
        bindings: &[(&str, super::partitions::MappedDataInput<'_>)],
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_inner(input, limits, charge, &mut |name, charge| {
            charge(
                name.len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(bindings.len()))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if !bindings.iter().any(|(key, _)| *key == name) {
                return Err(Error("UNKNOWN_INPUT_WINDOW_BINDING"));
            }
            Ok(())
        })
    }

    fn parse_inner<F: FnMut(usize) -> Result<(), Error>>(
        input: &'a Value,
        limits: Limits,
        charge: &mut F,
        check_binding: &mut impl FnMut(&str, &mut F) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        charge(1)?;
        let groups = input
            .as_object()
            .filter(|groups| !groups.is_empty())
            .ok_or(Error("INVALID_INPUT_WINDOWS"))?;
        let mut nodes = 1usize;
        // The grammar is shallow and closed. Count its complete wire shape before
        // allocation; arbitrary nested candidates never require recursive copies.
        for group in groups.values() {
            charge(1)?;
            let fields = group.as_object().ok_or(Error("INVALID_INPUT_WINDOW"))?;
            value::exact_fields(fields, &["input_names", "window"])?;
            let names = group["input_names"]
                .as_array()
                .filter(|names| !names.is_empty())
                .ok_or(Error("INVALID_INPUT_WINDOW_NAMES"))?;
            let window = group["window"]
                .as_object()
                .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))?;
            value::exact_fields(
                window,
                &[
                    "axis_binding_id",
                    "grain",
                    "anchor_local_seconds",
                    "preceding_grains",
                ],
            )?;
            nodes = nodes
                .checked_add(7)
                .and_then(|n| n.checked_add(names.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if nodes > limits.nodes || limits.depth < 3 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            charge(names.len().checked_add(4).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if !window.values().all(Value::is_string) || !names.iter().all(Value::is_string) {
                return Err(Error("INVALID_INPUT_WINDOW"));
            }
        }
        super::partitions::admit_wire(input, limits, charge)?;
        charge(
            groups
                .len()
                .checked_mul(std::mem::size_of::<(&str, RequiredInputWindow<'_>)>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut candidate = Vec::with_capacity(groups.len());
        for (label, group) in groups {
            charge(label.len())?;
            asset::identifier(label, limits)?;
            let names = group["input_names"].as_array().expect("validated array");
            let window = TimeWindowQuery::parse(&group["window"], limits, charge)?;
            for (index, name) in names.iter().enumerate() {
                let name = name.as_str().expect("validated input string");
                charge(name.len())?;
                asset::identifier(name, limits)?;
                for previous in &names[..index] {
                    let previous = previous.as_str().expect("validated input string");
                    charge(
                        name.len()
                            .checked_add(previous.len())
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    if previous == name {
                        return Err(Error("DUPLICATE_INPUT_WINDOW_NAME"));
                    }
                }
                check_binding(name, charge)?;
            }
            candidate.push((
                label.as_str(),
                RequiredInputWindow {
                    input_names: names,
                    window,
                },
            ));
        }
        Ok(Self { groups: candidate })
    }

    pub fn groups(&self) -> impl Iterator<Item = (&str, &RequiredInputWindow<'_>)> {
        self.groups.iter().map(|(label, group)| (*label, group))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> (Value, Map<String, Value>, Limits) {
        let profile = crate::profile::parse(
            include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
            true,
        )
        .unwrap();
        let relation = format!("partition_mapping:sha256:{}", "a".repeat(64));
        let binding = json!({"kind":"output","task_path":"hour_a",
            "output_name":"result","mapping_relation_id":relation});
        let bindings = json!({"first":binding,"second":binding});
        let raw = json!({"hours":{"input_names":["first","second"],"window":{
            "axis_binding_id":format!("partition_time_axis:sha256:{}", "b".repeat(64)),
            "grain":"DAY","anchor_local_seconds":"0","preceding_grains":"0"}}});
        (raw, bindings.as_object().unwrap().clone(), profile.limits)
    }

    #[test]
    fn groups_borrow_exact_absolute_queries_and_allow_shared_named_inputs() {
        let (mut raw, bindings, limits) = fixture();
        raw["overlap"] = raw["hours"].clone();
        raw["overlap"]["input_names"] = json!(["first"]);
        raw["é label"] = raw["overlap"].clone();
        let before = raw.clone();
        let parsed = RequiredInputWindows::parse(&raw, &bindings, limits, &mut |_| Ok(())).unwrap();
        let groups: Vec<_> = parsed.groups().collect();
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].0, "hours");
        assert_eq!(
            groups[0].1.input_names().collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert_eq!(groups[0].1.window().anchor_local_seconds, 0);
        assert_eq!(groups[0].1.window().window.start(), 0);
        assert_eq!(groups[0].1.window().window.end(), 86400);
        assert_eq!(
            groups[0].1.window().axis_binding_id,
            raw["hours"]["window"]["axis_binding_id"].as_str().unwrap()
        );
        assert_eq!(raw, before);
    }

    #[test]
    fn complete_wire_bounds_and_every_refusing_callback_preserve_candidates() {
        let (raw, bindings, mut limits) = fixture();
        let before = raw.clone();
        limits.bytes = serde_json::to_vec(&raw).unwrap().len();
        limits.nodes = 10;
        limits.depth = 3;
        let mut work = 0usize;
        let mut callbacks = 0usize;
        RequiredInputWindows::parse(&raw, &bindings, limits, &mut |n| {
            work += n;
            callbacks += 1;
            Ok(())
        })
        .unwrap();
        for field in ["bytes", "nodes", "depth"] {
            let mut short = limits;
            match field {
                "bytes" => short.bytes -= 1,
                "nodes" => short.nodes -= 1,
                _ => short.depth -= 1,
            }
            assert!(matches!(
                RequiredInputWindows::parse(&raw, &bindings, short, &mut |_| Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            ));
        }
        for budget in [0, work - 1, work] {
            let mut left = budget;
            let result = RequiredInputWindows::parse(&raw, &bindings, limits, &mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            });
            assert_eq!(result.is_ok(), budget == work);
        }
        for refused in 0..callbacks {
            let mut calls = 0;
            let result = RequiredInputWindows::parse(&raw, &bindings, limits, &mut |_| {
                let current = calls;
                calls += 1;
                if current == refused {
                    Err(Error("WINDOW_TEST_STOP"))
                } else {
                    Ok(())
                }
            });
            assert!(matches!(result, Err(Error("WINDOW_TEST_STOP"))));
            assert_eq!(raw, before);
        }
        let mut pair = raw.clone();
        pair["overlap"] = raw["hours"].clone();
        let mut aggregate = limits;
        aggregate.bytes = serde_json::to_vec(&pair).unwrap().len();
        aggregate.nodes = 19;
        RequiredInputWindows::parse(&pair, &bindings, aggregate, &mut |_| Ok(())).unwrap();
        for field in ["bytes", "nodes"] {
            let mut short = aggregate;
            if field == "bytes" {
                short.bytes -= 1;
            } else {
                short.nodes -= 1;
            }
            assert!(matches!(
                RequiredInputWindows::parse(&pair, &bindings, short, &mut |_| Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            ));
        }
    }

    #[test]
    fn malformed_late_groups_and_nonmapped_bindings_never_release_partial_groups() {
        let (raw, bindings, limits) = fixture();
        let mut invalid = vec![Value::Null, json!({}), json!([]), json!(true)];
        for label in ["", "bad/name", ".", "e\u{301}", "bad\nlabel"] {
            let mut candidate = raw.clone();
            candidate[label] = raw["hours"].clone();
            invalid.push(candidate);
        }
        for late in [
            json!(true),
            json!({"input_names":["first"]}),
            json!({"input_names":["first"],"window":raw["hours"]["window"],"extra":true}),
        ] {
            let mut candidate = raw.clone();
            candidate["zz_late"] = late;
            invalid.push(candidate);
        }
        for (field, value) in [
            ("input_names", json!([])),
            ("input_names", json!(["first", "first"])),
            ("input_names", json!(["first", "missing"])),
            ("input_names", json!(["first", null])),
            ("input_names", json!(["first", "bad/name"])),
            ("window", Value::Null),
        ] {
            let mut candidate = raw.clone();
            candidate["zz_late"] = raw["hours"].clone();
            candidate["zz_late"][field] = value;
            invalid.push(candidate);
        }
        for (field, value) in [
            ("grain", json!("WEEK")),
            ("preceding_grains", json!("-1")),
            ("anchor_local_seconds", json!("00")),
            ("anchor_local_seconds", json!(0)),
            ("axis_binding_id", Value::Null),
            ("extra", json!("unapproved")),
        ] {
            let mut candidate = raw.clone();
            candidate["zz_late"] = raw["hours"].clone();
            candidate["zz_late"]["window"][field] = value;
            invalid.push(candidate);
        }
        for candidate in invalid {
            let before = candidate.clone();
            assert!(
                RequiredInputWindows::parse(&candidate, &bindings, limits, &mut |_| Ok(()))
                    .is_err()
            );
            assert_eq!(candidate, before);
        }
        for replacement in [
            json!({"kind":"literal","value":{"tag":"null"}}),
            json!({"kind":"output","task_path":"hour_a","output_name":"result"}),
        ] {
            let mut changed = bindings.clone();
            changed.insert("second".into(), replacement);
            assert!(RequiredInputWindows::parse(&raw, &changed, limits, &mut |_| Ok(())).is_err());
        }
        RequiredInputWindows::parse(&raw, &bindings, limits, &mut |_| Ok(())).unwrap();
    }

    #[test]
    fn validated_binding_traversal_preserves_names_bounds_and_callback_failures() {
        let (raw, bindings, limits) = fixture();
        let parsed = bindings
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str(),
                    super::super::partitions::MappedDataInput::parse(
                        value,
                        limits,
                        &mut |_| Ok(()),
                    )
                    .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let normal = RequiredInputWindows::parse(&raw, &bindings, limits, &mut |_| Ok(())).unwrap();
        let mut work = 0usize;
        let mut calls = 0usize;
        let typed = RequiredInputWindows::parse_validated(&raw, &parsed, limits, &mut |n| {
            work += n;
            calls += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(
            normal
                .groups()
                .next()
                .unwrap()
                .1
                .input_names()
                .collect::<Vec<_>>(),
            typed
                .groups()
                .next()
                .unwrap()
                .1
                .input_names()
                .collect::<Vec<_>>()
        );
        for budget in [work, work - 1, 0] {
            let mut left = budget;
            assert_eq!(
                RequiredInputWindows::parse_validated(&raw, &parsed, limits, &mut |n| {
                    left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                })
                .is_ok(),
                budget == work
            );
        }
        for refused in 0..calls {
            let mut current = 0usize;
            let result = RequiredInputWindows::parse_validated(&raw, &parsed, limits, &mut |_| {
                let index = current;
                current += 1;
                if index == refused {
                    Err(Error("WINDOW_TEST_STOP"))
                } else {
                    Ok(())
                }
            });
            assert!(matches!(result, Err(Error("WINDOW_TEST_STOP"))));
        }
        let mut late = raw.clone();
        late["zz_late"] = raw["hours"].clone();
        late["zz_late"]["input_names"] = json!(["missing"]);
        assert!(matches!(
            RequiredInputWindows::parse_validated(&late, &parsed, limits, &mut |_| Ok(())),
            Err(Error("UNKNOWN_INPUT_WINDOW_BINDING"))
        ));
        assert_eq!(raw, fixture().0);
    }
}
