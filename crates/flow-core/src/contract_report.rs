//! Read-only declared-contract completeness, not type inference or validator execution.
use flow_model::{Error, binding::Binding, definition, identity, profile::OperationalProfile};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Write},
};

#[derive(Serialize)]
struct Producer<'a> {
    task_path: &'a str,
    output_name: &'a str,
    codec: &'a str,
    codec_version: &'a str,
    schema_id: Option<&'a str>,
}

#[derive(Serialize)]
struct DetailRow<'a> {
    task_path: &'a str,
    input_name: &'a str,
    binding_kind: &'a str,
    compatibility: &'static str,
    reason_code: &'static str,
    producer: Option<Producer<'a>>,
    literal_tag: Option<&'a str>,
}

// Counts serialized bytes without retaining an encoded buffer. These are
// borrowed flat rows; optional fields still serialize as explicit nulls.
struct ByteCount {
    bytes: usize,
    maximum: usize,
}

impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= self.maximum)
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    // Optional report rows only, not total allocations or validation work.
    static DETAIL_ROWS_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn report(record: &Value, profile: &OperationalProfile) -> Result<Value, Error> {
    definition::validate_graph(record, profile)?;
    if record["record_id"]
        != identity::content_id("definition", &record["payload"], profile.limits)?
    {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    let tasks: BTreeMap<&str, &Value> = record["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .iter()
        .map(|task| Ok((task["path"].as_str().ok_or(Error("INVALID_RECORD"))?, task)))
        .collect::<Result<_, Error>>()?;
    // Count all declarations before allocating optional detail rows. Crossing
    // the existing detail cap must not first construct the discarded report.
    let (mut schemas, mut validators, mut count) = (0usize, 0usize, 0usize);
    for task in tasks.values() {
        schemas += task["outputs"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .filter(|port| !port["schema_id"].is_null())
            .count();
        validators += task["required_validator_ids"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .len();
        count = count
            .checked_add(
                task["bindings"]
                    .as_object()
                    .ok_or(Error("INVALID_RECORD"))?
                    .len(),
            )
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    let mut report = json!({"schema_version":1,"definition_id":record["record_id"],"scope":"DECLARED_SHAPE_AND_LINKS_ONLY",
        "dimensions":{"graph_links":"PASS","input_type_compatibility":if count==0 {"NOT_APPLICABLE"} else {"UNCHECKED"},
            "output_schemas":if schemas==0 {"NOT_APPLICABLE"} else {"NOT_RUN"},"custom_validators":if validators==0 {"NOT_APPLICABLE"} else {"NOT_RUN"}},
        "counts":{"bindings":count,"unchecked_bindings":count,"declared_output_schemas":schemas,"required_validator_references":validators},
        "detail_status":"AVAILABLE","cause_codes":[],"bindings":[]});
    let query_bytes = profile.limit("query_bytes")?;
    let mut bytes = ByteCount {
        bytes: 0,
        maximum: query_bytes.min(profile.limits.bytes),
    };
    let mut omitted = count > 4096 || serde_json::to_writer(&mut bytes, &report).is_err();
    let mut views = Vec::new();
    if !omitted {
        'tasks: for (&path, task) in &tasks {
            for (name, declaration) in task["bindings"]
                .as_object()
                .ok_or(Error("INVALID_RECORD"))?
            {
                let mut row = DetailRow {
                    task_path: path,
                    input_name: name,
                    binding_kind: declaration["kind"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?,
                    compatibility: "UNCHECKED",
                    reason_code: "CONSUMER_INPUT_CONTRACT_UNDECLARED",
                    producer: None,
                    literal_tag: None,
                };
                match flow_model::binding::parse(declaration, profile.limits)? {
                    Binding::Output {
                        task_path,
                        output_name,
                        ..
                    } => {
                        let producer = tasks
                            .get(task_path)
                            .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
                        let port = producer["outputs"]
                            .as_array()
                            .ok_or(Error("INVALID_RECORD"))?
                            .iter()
                            .find(|port| port["name"] == output_name)
                            .ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))?;
                        row.producer = Some(Producer {
                            task_path,
                            output_name,
                            codec: port["codec"].as_str().ok_or(Error("INVALID_RECORD"))?,
                            codec_version: port["codec_version"]
                                .as_str()
                                .ok_or(Error("INVALID_RECORD"))?,
                            schema_id: if port["schema_id"].is_null() {
                                None
                            } else {
                                Some(port["schema_id"].as_str().ok_or(Error("INVALID_RECORD"))?)
                            },
                        });
                    }
                    Binding::Literal(value) => {
                        row.literal_tag =
                            Some(value["tag"].as_str().ok_or(Error("INVALID_RECORD"))?)
                    }
                    Binding::Collection { .. } => {
                        row.reason_code = "SEALED_COLLECTION_CONTRACT_UNCHECKED";
                    }
                    Binding::Context(_) | Binding::Parameter(_) | Binding::Secret { .. } => (),
                }
                // Empty-array brackets are already in the header count. Add
                // each row and only the commas between rows before owning any.
                if (!views.is_empty() && bytes.write_all(b",").is_err())
                    || serde_json::to_writer(&mut bytes, &row).is_err()
                {
                    omitted = true;
                    break 'tasks;
                }
                views.push(row);
            }
        }
    }
    if !omitted {
        let mut rows = Vec::with_capacity(views.len());
        for row in views {
            #[cfg(test)]
            DETAIL_ROWS_BUILT.with(|rows| rows.set(rows.get() + 1));
            rows.push(serde_json::to_value(row).map_err(|_| Error("ENCODE_FAILED"))?);
        }
        report["bindings"] = Value::Array(rows);
    }
    // Detail loss cannot turn unknown compatibility into PASS or drop counts.
    // Metadata is bounded by the already admitted Definition and report budget;
    // there is no partial prefix that could masquerade as complete coverage.
    // Keep a defensive full canonical/structural admission after rendering.
    // Its actual byte length also checks the query budget without another
    // serialized allocation solely to measure the identical wire length.
    let detail_admitted = !omitted
        && identity::canonical(&report, profile.limits)
            .is_ok_and(|encoded| encoded.len() <= query_bytes);
    if !detail_admitted {
        report["bindings"] = json!([]);
        report["detail_status"] = "OMITTED_RESOURCE_LIMIT".into();
        report["cause_codes"] = json!(["CONTRACT_REPORT_RESOURCE_LIMIT"]);
    }
    identity::canonical(&report, profile.limits)?;
    Ok(report)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (OperationalProfile, Value) {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let id = |domain: &str| format!("{domain}:sha256:{}", "1".repeat(64));
        let payload = json!({"dag_id":"declared","tasks":[{"path":"task","implementation":{"kind":"python","module":"captured","qualname":"work","source_identity":id("fingerprint"),"environment_id":id("environment")},
            "bindings":{"value":{"kind":"literal","value":{"tag":"text","value":"DO_NOT_ECHO"}}},"outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":id("fingerprint"),"managed":true}],
            "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
            "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
            "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),"resources":{"workers":"1","cpu_units":"1","memory_bytes":"1","staging_bytes":"0","log_bytes":"1","external":{}},
            "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[id("fingerprint")]}],
            "edges":[],"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
        let record = json!({"schema_version":1,"record_type":"definition","record_id":identity::content_id("definition",&payload,profile.limits).unwrap(),"payload":payload});
        (profile, record)
    }

    #[test]
    fn borrowed_detail_wire_counts_escaping_and_explicit_nulls_exactly() {
        for schema_id in [None, Some("schema:é\"\\\n")] {
            for output in [false, true] {
                let row = DetailRow {
                    task_path: "tâsk\"\\\n",
                    input_name: "entrée\"\\\n",
                    binding_kind: if output { "output" } else { "literal" },
                    compatibility: "UNCHECKED",
                    reason_code: "CONSUMER_INPUT_CONTRACT_UNDECLARED",
                    producer: output.then_some(Producer {
                        task_path: "up\"\\\n",
                        output_name: "result",
                        codec: "json",
                        codec_version: "1",
                        schema_id,
                    }),
                    literal_tag: if output { None } else { Some("text") },
                };
                let expected = json!({"task_path":"tâsk\"\\\n","input_name":"entrée\"\\\n","binding_kind":if output {"output"} else {"literal"},
                    "compatibility":"UNCHECKED","reason_code":"CONSUMER_INPUT_CONTRACT_UNDECLARED",
                    "producer":if output {json!({"task_path":"up\"\\\n","output_name":"result","codec":"json","codec_version":"1","schema_id":schema_id})} else {Value::Null},
                    "literal_tag":if output {Value::Null} else {json!("text")}});
                assert_eq!(serde_json::to_value(&row).unwrap(), expected);
                let bytes = serde_json::to_vec(&expected).unwrap().len();
                for maximum in [bytes, bytes - 1, 0] {
                    let mut count = ByteCount { bytes: 0, maximum };
                    assert_eq!(
                        serde_json::to_writer(&mut count, &row).is_ok(),
                        maximum == bytes
                    );
                    if maximum == bytes {
                        assert_eq!(count.bytes, bytes);
                    }
                }
            }
        }
    }

    #[test]
    fn detail_query_bytes_are_admitted_before_any_owned_row() {
        let (profile, mut record) = fixture();
        let mut empty = record.clone();
        empty["payload"]["tasks"][0]["bindings"] = json!({});
        assert_detail_byte_boundary(profile, empty, 0);
        record["payload"]["tasks"][0]["bindings"]["other"] =
            json!({"kind":"context","field":"configuration"});
        let (profile, _) = fixture();
        assert_detail_byte_boundary(profile, record.clone(), 2);
        let mut producer = record["payload"]["tasks"][0].clone();
        producer["path"] = "up".into();
        producer["bindings"] = json!({});
        record["payload"]["tasks"][0]["bindings"]["from_up"] =
            json!({"kind":"output","task_path":"up","output_name":"result"});
        record["payload"]["tasks"]
            .as_array_mut()
            .unwrap()
            .push(producer);
        record["payload"]["edges"] = json!([{"from_task":"up","to_task":"task","kind":"DATA","output_name":"result","input_name":"from_up"}]);
        let (profile, _) = fixture();
        assert_detail_byte_boundary(profile, record, 3);
    }

    fn assert_detail_byte_boundary(
        mut profile: OperationalProfile,
        mut record: Value,
        rows: usize,
    ) {
        record["record_id"] =
            identity::content_id("definition", &record["payload"], profile.limits)
                .unwrap()
                .into();
        let expected = report(&record, &profile).unwrap();
        let exact = serde_json::to_vec(&expected).unwrap().len();
        assert_eq!(expected["detail_status"], "AVAILABLE");
        assert_eq!(expected["bindings"].as_array().unwrap().len(), rows);
        for cap in [exact, exact - 1, 0] {
            profile.payload["limits"]["query_bytes"] = cap.to_string().into();
            DETAIL_ROWS_BUILT.with(|rows| rows.set(0));
            let result = report(&record, &profile).unwrap();
            assert_eq!(result["counts"], expected["counts"]);
            assert_eq!(result["dimensions"], expected["dimensions"]);
            if cap == exact {
                assert_eq!(result, expected);
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), rows);
            } else {
                assert_eq!(result["detail_status"], "OMITTED_RESOURCE_LIMIT");
                assert_eq!(result["bindings"], json!([]));
                assert_eq!(
                    result["cause_codes"],
                    json!(["CONTRACT_REPORT_RESOURCE_LIMIT"])
                );
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), 0);
            }
        }
    }

    #[test]
    fn detail_row_cap_precedes_allocation_without_losing_complete_counts() {
        let (mut profile, original) = fixture();
        profile.payload["limits"]["query_bytes"] = profile.limits.bytes.to_string().into();
        for bindings in [4096, 4097] {
            let mut record = original.clone();
            record["payload"]["tasks"][0]["bindings"] = Value::Object(
                (0..bindings)
                    .map(|n| {
                        (
                            format!("input_{n}"),
                            json!({"kind":"literal","value":{"tag":"int","decimal":"7"}}),
                        )
                    })
                    .collect(),
            );
            record["record_id"] =
                identity::content_id("definition", &record["payload"], profile.limits)
                    .unwrap()
                    .into();
            DETAIL_ROWS_BUILT.with(|rows| rows.set(0));
            let result = report(&record, &profile).unwrap();
            assert_eq!(result["counts"]["bindings"], bindings);
            assert_eq!(result["counts"]["unchecked_bindings"], bindings);
            assert_eq!(result["counts"]["declared_output_schemas"], 1);
            assert_eq!(result["counts"]["required_validator_references"], 1);
            assert_eq!(
                result["dimensions"]["input_type_compatibility"],
                "UNCHECKED"
            );
            assert_eq!(result["dimensions"]["output_schemas"], "NOT_RUN");
            assert_eq!(result["dimensions"]["custom_validators"], "NOT_RUN");
            if bindings == 4096 {
                assert_eq!(result["bindings"].as_array().unwrap().len(), bindings);
                assert_eq!(result["detail_status"], "AVAILABLE");
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), bindings);
            } else {
                assert_eq!(result["bindings"], json!([]));
                assert_eq!(result["detail_status"], "OMITTED_RESOURCE_LIMIT");
                assert_eq!(
                    result["cause_codes"],
                    json!(["CONTRACT_REPORT_RESOURCE_LIMIT"])
                );
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), 0);
                let mut invalid_id = record.clone();
                invalid_id["record_id"] = format!("definition:sha256:{}", "0".repeat(64)).into();
                assert_eq!(
                    report(&invalid_id, &profile),
                    Err(Error("IDENTITY_MISMATCH"))
                );
                let mut invalid_graph = record.clone();
                invalid_graph["payload"]["tasks"][0]["bindings"]["input_0"] =
                    json!({"kind":"output","task_path":"missing","output_name":"result"});
                invalid_graph["record_id"] =
                    identity::content_id("definition", &invalid_graph["payload"], profile.limits)
                        .unwrap()
                        .into();
                assert_eq!(
                    report(&invalid_graph, &profile),
                    Err(Error("MISSING_DATA_EDGE"))
                );
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), 0);
            }
        }
    }

    #[test]
    fn detail_row_cap_aggregates_tasks_and_preserves_sorted_producer_details() {
        let (mut profile, original) = fixture();
        profile.payload["limits"]["query_bytes"] = profile.limits.bytes.to_string().into();
        for extra in [0, 1] {
            let mut record = original.clone();
            let make_task = |path: &str, count| {
                let mut task = original["payload"]["tasks"][0].clone();
                task["path"] = path.into();
                task["bindings"] = Value::Object(
                    (0..count)
                        .map(|n| {
                            (
                                format!("input_{n}"),
                                json!({"kind":"literal","value":{"tag":"int","decimal":"7"}}),
                            )
                        })
                        .collect(),
                );
                task
            };
            let first = make_task("a", 2048 + extra);
            let mut second = make_task("z", 2048);
            second["bindings"]["input_0"] =
                json!({"kind":"output","task_path":"a","output_name":"result"});
            // Input task order is deliberately not report order.
            record["payload"]["tasks"] = json!([second, first]);
            record["payload"]["edges"] = json!([{"from_task":"a","to_task":"z","kind":"DATA","output_name":"result","input_name":"input_0"}]);
            record["record_id"] =
                identity::content_id("definition", &record["payload"], profile.limits)
                    .unwrap()
                    .into();
            DETAIL_ROWS_BUILT.with(|rows| rows.set(0));
            let result = report(&record, &profile).unwrap();
            assert_eq!(result["counts"]["bindings"], 4096 + extra);
            assert_eq!(result["counts"]["unchecked_bindings"], 4096 + extra);
            assert_eq!(result["counts"]["declared_output_schemas"], 2);
            assert_eq!(result["counts"]["required_validator_references"], 2);
            if extra == 0 {
                assert_eq!(result["detail_status"], "AVAILABLE");
                let rows = result["bindings"].as_array().unwrap();
                assert_eq!(rows.len(), 4096);
                let keys: Vec<_> = rows
                    .iter()
                    .map(|row| {
                        (
                            row["task_path"].as_str().unwrap(),
                            row["input_name"].as_str().unwrap(),
                        )
                    })
                    .collect();
                assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
                assert_eq!(keys[0], ("a", "input_0"));
                assert_eq!(keys[2048], ("z", "input_0"));
                assert_eq!(
                    rows[2048]["producer"],
                    json!({"task_path":"a","output_name":"result","codec":"json","codec_version":"1","schema_id":original["payload"]["tasks"][0]["outputs"][0]["schema_id"]})
                );
                assert_eq!(rows[2048]["compatibility"], "UNCHECKED");
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), 4096);
            } else {
                assert_eq!(result["detail_status"], "OMITTED_RESOURCE_LIMIT");
                assert_eq!(result["bindings"], json!([]));
                assert_eq!(DETAIL_ROWS_BUILT.with(std::cell::Cell::get), 0);
            }
        }
    }

    #[test]
    fn schema_and_validator_labels_are_not_execution_or_compatibility_passes() {
        let (profile, record) = fixture();
        let result = report(&record, &profile).unwrap();
        assert_eq!(result["dimensions"]["graph_links"], "PASS");
        assert_eq!(
            result["dimensions"]["input_type_compatibility"],
            "UNCHECKED"
        );
        assert_eq!(result["dimensions"]["output_schemas"], "NOT_RUN");
        assert_eq!(result["dimensions"]["custom_validators"], "NOT_RUN");
        assert_eq!(result["counts"]["declared_output_schemas"], 1);
        assert_eq!(result["counts"]["required_validator_references"], 1);
        assert!(!result.to_string().contains("DO_NOT_ECHO"));
    }

    #[test]
    fn invalid_id_or_links_cannot_receive_a_graph_pass() {
        let (profile, mut record) = fixture();
        record["record_id"] = format!("definition:sha256:{}", "0".repeat(64)).into();
        assert_eq!(report(&record, &profile), Err(Error("IDENTITY_MISMATCH")));
        record["payload"]["tasks"][0]["bindings"]["value"] =
            json!({"kind":"output","task_path":"missing","output_name":"result"});
        record["record_id"] =
            identity::content_id("definition", &record["payload"], profile.limits)
                .unwrap()
                .into();
        assert!(report(&record, &profile).is_err());
    }

    #[test]
    fn detail_quota_loss_preserves_unchecked_counts_and_not_run_dimensions() {
        let (mut profile, record) = fixture();
        profile.payload["limits"]["query_bytes"] = "1".into();
        let result = report(&record, &profile).unwrap();
        assert_eq!(result["detail_status"], "OMITTED_RESOURCE_LIMIT");
        assert_eq!(result["bindings"], json!([]));
        assert_eq!(result["counts"]["unchecked_bindings"], 1);
        assert_eq!(
            result["dimensions"]["input_type_compatibility"],
            "UNCHECKED"
        );
        assert_eq!(result["dimensions"]["custom_validators"], "NOT_RUN");
        assert_eq!(
            result["cause_codes"],
            json!(["CONTRACT_REPORT_RESOURCE_LIMIT"])
        );
    }
}
