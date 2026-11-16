//! Borrowed admission selections for the sole native worker reader.
//! These projections are DATA, not admission or execution authority. Owned
//! exports are explicit and limited to fields the old consumer already cloned.
use super::*;
use std::borrow::Cow;

pub(super) fn required_text<'a>(
    admission: JsonRead<'a>,
    path: &[&str],
) -> Result<Cow<'a, str>, Error> {
    admission
        .path(path)?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))
}

/// Match Value::as_str for SQL parameters: absent, null and wrong-type fields
/// all remain None. In particular, wrong types do not cause an earlier error
/// than the original SQL query. A canonical string scalar decodes infallibly.
pub(super) fn optional_text<'a>(
    admission: JsonRead<'a>,
    path: &[&str],
) -> Result<Option<Cow<'a, str>>, Error> {
    Ok(match admission.path(path)? {
        Some(JsonRead::Value(value)) => value.as_str().map(Cow::Borrowed),
        Some(field @ JsonRead::Canonical { raw, .. }) if raw.first() == Some(&b'"') => {
            field.text(Error("CORRUPT_STORE")).ok()
        }
        _ => None,
    })
}

pub(super) fn matches(
    admission: JsonRead<'_>,
    path: &[&str],
    expected: &Value,
) -> Result<bool, Error> {
    json_read::indexed_matches(admission.path(path)?, expected)
}

/// Explicit selected-field hydration, never a whole-admission conversion.
/// Preserve immutable indexing's missing-as-null behavior only at these former
/// clone sites. SOURCE limits screen the fragment; CURRENT payload/copy gates
/// remain at their original consumers. This is not a pre-growth memory proof.
pub(super) fn export_indexed(admission: JsonRead<'_>, path: &[&str]) -> Result<Value, Error> {
    match admission.path(path)? {
        None => Ok(Value::Null),
        Some(JsonRead::Value(value)) => Ok(value.clone()),
        Some(JsonRead::Canonical { raw, limits }) => {
            json::parse(raw, limits).map_err(|_| Error("CORRUPT_STORE"))
        }
    }
}

pub(super) fn export_driver(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
) -> Result<Value, Error> {
    // The selected fragment alone is hydrated at SOURCE limits, then the
    // original recursive CURRENT-profile copy debit/depth gate is replayed.
    // Hydration precedes that debit: allocation admission remains an explicit
    // gap, not encoded-length pre-growth protection or an allowance change.
    let driver = export_indexed(admission, &["context", "driver_authorization"])?;
    read_operation::copy_value(connection, profile, &driver, 0)?;
    Ok(driver)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> flow_model::Limits {
        flow_model::Limits {
            bytes: 1_048_576,
            nodes: 200_000,
            depth: 64,
            integer_digits: 64,
        }
    }

    // Independent retained Value builder: this is a syntax/payload fixture,
    // never a native admission, launch or execution-permission positive.
    fn original_payload(admission: &Value, limits: flow_model::Limits) -> Result<Value, Error> {
        let text = |value: &Value| object!({"tag":"text","value":value});
        let mut payload = object!({"tag":"map","entries":{
            "committed_permit_id":text(&admission["launch_intent_id"]),"plan_id":text(&admission["plan"]["record_id"]),
            "definition_id":text(&admission["context"]["definition_id"]),"environment_id":text(&admission["context"]["environment_id"]),
            "input_bindings":admission["context"]["input_bindings"]}});
        let partition = &admission["context"]["runtime_context"]["partition_key"];
        if partition["presence"] == "PRESENT" {
            payload["entries"]["partition_key"] = partition["value"].clone();
        }
        worker::validate_payload("EXECUTE_PERMISSION", Sender::Parent, &payload, limits)?;
        Ok(payload)
    }

    #[test]
    fn selected_fields_preserve_indexing_and_sql_optional_text() {
        for admission in [
            object!({}),
            object!({"context":null}),
            object!({"context":{"driver_authorization":null}}),
            object!({"command_id":[],"context":{"driver_authorization":{"nested":["escaped\nλ",null]}}}),
            object!({"command_id":"escaped\nλ","binding":{"segment_id":"segment"}}),
        ] {
            let bytes = identity::canonical(&admission, limits()).unwrap();
            let raw = JsonRead::Canonical {
                raw: &bytes,
                limits: limits(),
            };
            let value = JsonRead::Value(&admission);
            for path in [
                &["command_id"][..],
                &["binding", "segment_id"][..],
                &["context", "driver_authorization"][..],
            ] {
                assert_eq!(optional_text(raw, path), optional_text(value, path));
                assert_eq!(required_text(raw, path), required_text(value, path));
                assert_eq!(export_indexed(raw, path), export_indexed(value, path));
                assert_eq!(
                    matches(raw, path, &Value::Null),
                    matches(value, path, &Value::Null)
                );
            }
            assert_eq!(
                optional_text(raw, &["command_id"]).unwrap().as_deref(),
                admission["command_id"].as_str()
            );
        }
    }

    #[test]
    fn permission_builder_matches_original_with_source_not_current_projection_limits() {
        let content = |domain| format!("{domain}:sha256:{}", "0".repeat(64));
        let base = object!({
            "launch_intent_id":format!("command:r128:{}", "0".repeat(32)),
            "plan":{"record_id":content("plan")},"context":{
            "definition_id":content("definition"),"environment_id":content("environment"),
            "input_bindings":{"tag":"map","entries":{}},
            "runtime_context":{"partition_key":{"presence":"ABSENT"}}
        }});
        assert!(original_payload(&base, limits()).is_ok());
        let mut candidates = vec![base.clone(), Value::Null, object!({})];
        for partition in [
            Value::Null,
            object!({"presence":"PRESENT"}),
            object!({"presence":"PRESENT","value":null}),
            object!({"presence":"PRESENT","value":{"tag":"text","value":"escaped\nλ"}}),
            object!({"presence":[],"value":{"tag":"text","value":"ignored"}}),
        ] {
            let mut candidate = base.clone();
            candidate["context"]["runtime_context"]["partition_key"] = partition;
            candidates.push(candidate);
        }
        for candidate in candidates {
            let bytes = identity::canonical(&candidate, limits()).unwrap();
            for current in [
                limits(),
                flow_model::Limits {
                    nodes: 1,
                    ..limits()
                },
                flow_model::Limits {
                    bytes: 8,
                    ..limits()
                },
            ] {
                let expected = original_payload(&candidate, current);
                assert_eq!(payload_read(JsonRead::Value(&candidate), current), expected);
                assert_eq!(
                    payload_read(
                        JsonRead::Canonical {
                            raw: &bytes,
                            limits: limits()
                        },
                        current
                    ),
                    expected
                );
            }
        }
    }

    #[test]
    #[ignore = "requires an owned complete native writer fixture; no execution"]
    fn native_worker_raw_and_value_reads_share_sql_and_permission_gates() {
        let path = std::env::var("LAUNCH_CONTROL_FIXTURE").unwrap();
        let profile = flow_model::profile::parse(
            &std::fs::read(std::env::var("LAUNCH_CONTROL_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let verified = Snapshot::open(Path::new(&path), &profile).unwrap();
        drop(verified);
        let root = Root::open(Path::new(&path), false).unwrap();
        let connection = Connection::open(root.sqlite_path().unwrap()).unwrap();
        let (command, workflow): (String, String) = connection.query_row(
            "SELECT a.command_id,t.workflow_id FROM runtime_admissions a JOIN runtime_workers w ON w.admission_id=a.command_id JOIN workflow_tasks t ON t.command_id=a.command_id WHERE w.state='PERMITTED' ORDER BY a.committed_sequence DESC LIMIT 1", [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(&connection, &profile, &root, Instant::now())
                .unwrap();
        let (_, scope) =
            expansion_publication::load_workflow_context(&connection, &profile, &root, &workflow)
                .unwrap();
        let owner = read_operation::cohort_context(&connection)
            .unwrap()
            .unwrap()
            .profile_owner(&connection)
            .unwrap();
        let admission = runtime_admissions::load(&connection, &owner, &command)
            .unwrap()
            .unwrap();
        let launch = launch::CurrentLaunch::read(
            &connection,
            &owner,
            admission["launch_intent_id"].as_str().unwrap(),
        )
        .unwrap();
        let current =
            runtime_admissions::CurrentAdmission::read_raw(&connection, &owner, &command, &launch)
                .unwrap();
        let expected =
            load_with_launch_parts(&connection, &owner, &admission, Some(&launch)).unwrap();
        let actual = load_with_launch_read_parts(
            &connection,
            &owner,
            current.admission.view(),
            Some(&launch),
        )
        .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual.0["state"], "PERMITTED");
        current.check(&connection, &owner).unwrap();
        // These candidates intentionally do not pass admission validation.
        // They exercise the worker reader's original SQL-as_str error priority
        // before its later worker parsing/native checks, not native authority.
        for field in [
            "command_id",
            "launch_intent_id",
            "incarnation",
            "owner_generation",
        ] {
            for replacement in [Value::Null, object!([]), object!({}), Value::from(1)] {
                let mut candidate = (*admission).clone();
                candidate[field] = replacement;
                let bytes = identity::canonical(&candidate, owner.limits).unwrap();
                let expected =
                    load_with_launch_parts(&connection, &owner, &candidate, Some(&launch))
                        .unwrap_err();
                let actual = load_with_launch_read_parts(
                    &connection,
                    &owner,
                    JsonRead::Canonical {
                        raw: &bytes,
                        limits: owner.limits,
                    },
                    Some(&launch),
                )
                .unwrap_err();
                assert_eq!(actual, expected, "SQL scalar field {field}");
            }
        }
        drop(scope);
        operation.finish(&connection, Ok(())).unwrap();
    }
}
