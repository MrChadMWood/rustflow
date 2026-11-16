//! Direct native source/workflow boundary controls, without worker execution.
use flow_model::{Error, command, json, profile, value};
use serde_json::{Value, json as object};
use std::{fs::File, io::Read, path::Path};

fn read(path: &Path, cap: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|_| Error("READ_FAILED"))?
        .take(cap as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}

fn run() -> Result<Value, Error> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    if args.len() != 4 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let mode = args[0].to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    if ![
        "source",
        "workflow",
        "plan-records",
        "plan-records-work",
        "plan-resolution-controls",
    ]
    .contains(&mode)
    {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let profile = profile::parse(&read(Path::new(&args[2]), 65536)?, true)?;
    let input = json::parse(
        &read(Path::new(&args[3]), profile.limits.bytes)?,
        profile.limits,
    )?;
    if mode == "plan-records" || mode == "plan-records-work" || mode == "plan-resolution-controls" {
        // Passive fixed-input predecessor identity control, not store opening
        // or permission to execute a serialized construction candidate.
        value::exact_fields(
            input.as_object().ok_or(Error("INVALID_ARGUMENTS"))?,
            &["command", "outcome", "baseline", "run", "generation"],
        )?;
        let mut charges = Vec::new();
        let records = flow_model::workflow::records_with_meter(
            &input["command"],
            &input["outcome"],
            input["baseline"]
                .as_str()
                .ok_or(Error("INVALID_ARGUMENTS"))?,
            input["run"].as_str().ok_or(Error("INVALID_ARGUMENTS"))?,
            input["generation"]
                .as_str()
                .ok_or(Error("INVALID_ARGUMENTS"))?,
            &profile,
            &mut |amount| {
                charges.push(amount);
                Ok(())
            },
        )?;
        if mode == "plan-resolution-controls" {
            let baseline = input["baseline"]
                .as_str()
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            let run = input["run"].as_str().ok_or(Error("INVALID_ARGUMENTS"))?;
            let generation = input["generation"]
                .as_str()
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            let mut origin = object!({"tasks":{}});
            let origin_id = format!("command:r128:{}", "e".repeat(32));
            let result_id = format!("result:sha256:{}", "f".repeat(64));
            for unit in records["plan"]["payload"]["units"]
                .as_array()
                .ok_or(Error("INVALID_RECORD"))?
            {
                if let Some(port) = unit["unit"]["output_name"].as_str() {
                    let path = unit["unit"]["task_path"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?;
                    origin["tasks"][path]["command_id"] = origin_id.clone().into();
                    origin["tasks"][path]["outputs"][port]["result"]["record_id"] =
                        result_id.clone().into();
                }
            }
            let mut typed_charges = Vec::new();
            let typed = flow_model::workflow::records_with_resolution(
                &input["command"],
                &input["outcome"],
                baseline,
                run,
                generation,
                &profile,
                &mut |n| {
                    typed_charges.push(n);
                    Ok(())
                },
                &mut |unit, charge| {
                    if unit.output_name().is_none() {
                        return Ok(flow_model::workflow::UnitResolution::execute());
                    }
                    flow_core::reuse::resolve_planned_unit(unit, &origin_id, &origin, charge)
                },
            )?;
            let mut legacy_charges = Vec::new();
            let legacy = flow_model::workflow::records_with_unit_resolution(
                &input["command"],
                &input["outcome"],
                baseline,
                run,
                generation,
                &profile,
                &mut |n| {
                    legacy_charges.push(n);
                    Ok(())
                },
                &mut |unit, charge| {
                    if unit["unit"]["output_name"].is_null() {
                        return Ok(());
                    }
                    flow_core::reuse::resolve_unit(unit, &origin_id, &origin, charge)
                },
            )?;
            if typed != legacy || typed_charges != legacy_charges {
                return Err(Error("CONTROL_MISMATCH"));
            }
            let mut mutation_calls = 0;
            let changed = flow_model::workflow::records_with_unit_resolution(
                &input["command"],
                &input["outcome"],
                baseline,
                run,
                generation,
                &profile,
                &mut |_| Ok(()),
                &mut |unit, _| {
                    mutation_calls += 1;
                    unit["reason_code"] = "LEGACY_CUSTOM_REASON".into();
                    Ok(())
                },
            )?;
            let invalid = flow_model::workflow::records_with_unit_resolution(
                &input["command"],
                &input["outcome"],
                baseline,
                run,
                generation,
                &profile,
                &mut |_| Ok(()),
                &mut |unit, _| {
                    unit["dependency_units"] = Value::Null;
                    Ok(())
                },
            )
            .err()
            .ok_or(Error("CONTROL_MISMATCH"))?;
            let callback_error = flow_model::workflow::records_with_unit_resolution(
                &input["command"],
                &input["outcome"],
                baseline,
                run,
                generation,
                &profile,
                &mut |_| Ok(()),
                &mut |_, _| Err(Error("CONTROLLED_CALLBACK_FAILURE")),
            )
            .err()
            .ok_or(Error("CONTROL_MISMATCH"))?;
            let cost: usize = charges.iter().sum();
            let mut boundaries = Vec::new();
            for allowance in [0, cost - 1, cost] {
                let mut left = allowance;
                let checked = flow_model::workflow::records_with_meter(
                    &input["command"],
                    &input["outcome"],
                    baseline,
                    run,
                    generation,
                    &profile,
                    &mut |n| {
                        left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                        Ok(())
                    },
                );
                if allowance == cost {
                    if checked? != records {
                        return Err(Error("CONTROL_MISMATCH"));
                    }
                    boundaries.push(object!({"allowance":allowance,"outcome":"PASS"}));
                } else {
                    let error = checked.err().ok_or(Error("CONTROL_MISMATCH"))?;
                    if error != Error("RESOURCE_LIMIT") {
                        return Err(error);
                    }
                    boundaries.push(object!({"allowance":allowance,"outcome":error.0}));
                }
            }
            return Ok(
                object!({"execute":records,"reuse":typed,"charges":charges,"reuse_charges":typed_charges,
                "legacy_equal":true,"legacy_mutation_calls":mutation_calls,"legacy_changed":changed,
                "legacy_invalid_error":invalid.0,"callback_error":callback_error.0,"boundaries":boundaries,
                "origin_authority":"SYNTHETIC_MODEL_ONLY"}),
            );
        }
        if mode == "plan-records" {
            return Ok(records);
        }
        let data = object!({"records":records,"charges":charges});
        flow_model::identity::canonical(&data, profile.limits)?;
        return Ok(data);
    }
    value::exact_fields(
        input.as_object().ok_or(Error("INVALID_ARGUMENTS"))?,
        &[
            "source_command",
            "children",
            "source_id",
            "environment_id",
            "workflow_command",
        ],
    )?;
    let mut store = flow_store::Store::open(Path::new(&args[1]), &profile)?;
    store.begin_source_command(
        &input["source_command"],
        &input["children"],
        input["source_id"]
            .as_str()
            .ok_or(Error("INVALID_ARGUMENTS"))?,
        input["environment_id"]
            .as_str()
            .ok_or(Error("INVALID_ARGUMENTS"))?,
    )?;
    if mode == "source" {
        return Ok(object!({"source_began":true}));
    }
    // The positive-parent control deliberately reaches missing construction.
    // Substituted parents must refuse before that later gate or any intent write.
    store.begin_workflow(
        &input["workflow_command"],
        &format!("run:r128:{}", "f".repeat(32)),
        &object!({}),
    )
}

fn main() -> std::process::ExitCode {
    let (reply, code) = match run() {
        Ok(data) => (object!({"data":data}), 0),
        Err(error) => (
            object!({"error":{"code":error.0}}),
            command::category(error).1,
        ),
    };
    println!("{reply}");
    std::process::ExitCode::from(code)
}
