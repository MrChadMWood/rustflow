//! Immutable local stage identity observations, not recovery or content authority.
use super::*;
use json_read::JsonRead;
use std::os::unix::fs::MetadataExt;

pub(super) const KIND: &str = "ARTIFACT_STAGE_REGISTERED";

pub(super) fn entity(
    launch: &Value,
    output: Option<&str>,
    profile: &OperationalProfile,
) -> Result<String, Error> {
    let id = launch["launch_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    match output {
        None => Ok(id.to_owned()),
        Some(name) => identity::content_id(
            "fingerprint",
            &object!({"kind":"ARTIFACT_STAGE_SLOT_V1","launch_id":id,"output_name":name}),
            profile.limits,
        ),
    }
}

pub(super) fn locator(
    command: &str,
    output: &str,
    profile: &OperationalProfile,
) -> Result<String, Error> {
    let digest = identity::content_id(
        "fingerprint",
        &object!({"kind":"TASK_STAGE_LOCATOR_V1","command_id":command,"output_name":output}),
        profile.limits,
    )?;
    Ok(format!(
        "artifact.stage-{}.pending",
        digest
            .strip_prefix("fingerprint:sha256:")
            .ok_or(Error("CORRUPT_STORE"))?
    ))
}

pub(super) fn expected(
    connection: &Connection,
    profile: &OperationalProfile,
    launch: &Value,
    output: Option<&str>,
) -> Result<(String, u64), Error> {
    let Some(name) = output else {
        return Ok((
            "artifact.stage.pending".to_owned(),
            profile.limit("staging_bytes")? as u64,
        ));
    };
    let command = launch["admission_command_id"]
        .as_str()
        .ok_or(Error("ARTIFACT_STAGE_BINDING"))?;
    let admission = runtime_admissions::load(connection, profile, command)?
        .ok_or(Error("INVALID_ADMISSION"))?;
    expected_admission(profile, launch, name, &admission)
}

fn expected_admission(
    profile: &OperationalProfile,
    launch: &Value,
    name: &str,
    admission: &Value,
) -> Result<(String, u64), Error> {
    expected_admission_view(profile, launch, name, JsonRead::Value(admission))
}

fn expected_admission_view(
    profile: &OperationalProfile,
    launch: &Value,
    name: &str,
    admission: JsonRead<'_>,
) -> Result<(String, u64), Error> {
    let command = admission
        .path(&["command_id"])?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let outputs = task_files::declared_outputs_read(admission)?;
    let ports = flow_model::task_output::file_names(&outputs)?;
    if !ports.contains(&name)
        || !json_read::indexed_matches(
            admission.path(&["launch_intent_id"])?,
            &launch["launch_id"],
        )?
        || launch["admission_command_id"] != command.as_ref()
    {
        return Err(Error("ARTIFACT_STAGE_BINDING"));
    }
    Ok((
        locator(command.as_ref(), name, profile)?,
        task_files::file_limit_read(admission, &outputs)?
            .ok_or(Error("INVALID_FILE_SIZE_LIMIT"))?,
    ))
}

fn number(body: &Value, field: &str) -> Result<u64, Error> {
    flow_model::worker::unsigned(body[field].as_str().ok_or(Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))
}

pub(super) fn load(
    connection: &Connection,
    profile: &OperationalProfile,
    launch: &Value,
    cut: i64,
) -> Result<Option<Value>, Error> {
    load_slot(connection, profile, launch, None, cut)
}

pub(super) fn load_slot(
    connection: &Connection,
    profile: &OperationalProfile,
    launch: &Value,
    output: Option<&str>,
    cut: i64,
) -> Result<Option<Value>, Error> {
    load_slot_expected(connection, profile, launch, output, cut, || {
        expected(connection, profile, launch, output)
    })
}

/// The caller already authenticated this admission in the same native proof.
/// Carry that exact dependency rather than recursively loading it a second time.
pub(super) fn load_slot_from_admission(
    connection: &Connection,
    profile: &OperationalProfile,
    launch: &Value,
    name: &str,
    cut: i64,
    admission: &Value,
) -> Result<Option<Value>, Error> {
    load_slot_from_admission_view(
        connection,
        profile,
        launch,
        name,
        cut,
        JsonRead::Value(admission),
    )
}

/// Same dependency, different DATA representation. Selection/validation stays
/// inside the original expected closure: a missing registration returns None
/// before reading admission fields; stored-body shape still precedes expected.
pub(super) fn load_slot_from_admission_view(
    connection: &Connection,
    profile: &OperationalProfile,
    launch: &Value,
    name: &str,
    cut: i64,
    admission: JsonRead<'_>,
) -> Result<Option<Value>, Error> {
    load_slot_expected(connection, profile, launch, Some(name), cut, || {
        expected_admission_view(profile, launch, name, admission)
    })
}

fn load_slot_expected(
    connection: &Connection,
    profile: &OperationalProfile,
    launch: &Value,
    output: Option<&str>,
    cut: i64,
    expected: impl FnOnce() -> Result<(String, u64), Error>,
) -> Result<Option<Value>, Error> {
    let id = launch["launch_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let selected = entity(launch, output, profile)?;
    let found:Option<(i64,i64,i64,i64)>=connection.query_row(
        "SELECT sequence,length(canonical_body),length(CAST(body_digest AS BLOB)),length(CAST(incarnation AS BLOB)) FROM facts WHERE entity_id=?1 AND kind='ARTIFACT_STAGE_REGISTERED' AND sequence<=?2",
        params![selected,cut],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(db_error)?;
    let Some((sequence, length, digest_length, incarnation_length)) = found else {
        return Ok(None);
    };
    if length < 0 || length as u64 > profile.limits.bytes as u64 || incarnation_length > 256 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    let (raw,digest,incarnation,generation):(Vec<u8>,String,String,i64)=connection.query_row(
        "SELECT canonical_body,body_digest,incarnation,owner_generation FROM facts WHERE sequence=?1",
        [sequence],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(db_error)?;
    let body = json::parse(&raw, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    exact_fields(
        body.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "launch_id",
            "launch_request_digest",
            "profile_id",
            "incarnation",
            "owner_generation",
            "locator",
            "output_name",
            "byte_limit",
            "root_device",
            "root_inode",
            "device",
            "inode",
            "committed_sequence",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    let (locator, byte_limit) = expected()?;
    if canonical(&body, profile)? != raw
        || identity::blob_digest(&raw) != digest
        || body["launch_id"] != id
        || body["launch_request_digest"] != launch["request_digest"]
        || body["profile_id"] != profile.profile_id
        || body["locator"] != locator
        || body["output_name"] != object!(output)
        || number(&body, "byte_limit")? != byte_limit
        || body["incarnation"] != incarnation
        || body["incarnation"] != launch["incarnation"]
        || generation < 1
        || number(&body, "owner_generation")? != generation as u64
        || body["owner_generation"] != launch["owner_generation"]
        || number(&body, "committed_sequence")? != sequence as u64
    {
        return Err(Error("CORRUPT_STORE"));
    }
    for field in ["root_device", "root_inode", "device", "inode"] {
        number(&body, field)?;
    }
    // Registration must precede even launcher registration, not merely the
    // final observed exit. Apply this to retained as well as installed stages;
    // completion replay must not infer pre-permission identity from a late fact.
    if launch::read_body_at(connection, profile, id, sequence - 1)?.0["state"] != "INTENT" {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(body))
}

pub(super) fn matches_root(root: &Root, binding: &Value) -> Result<bool, Error> {
    let info = root.file.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
    Ok(number(binding, "root_device")? == info.dev()
        && number(binding, "root_inode")? == info.ino())
}

pub(super) fn require_current(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    launch: &Value,
) -> Result<Value, Error> {
    require_current_slot(connection, root, profile, launch, None)
}

pub(super) fn load_slot_at_root(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    launch: &Value,
    output: Option<&str>,
    cut: i64,
) -> Result<Option<Value>, Error> {
    let operation = read_operation::Operation::begin_at_root(
        connection,
        profile,
        root,
        std::time::Instant::now(),
    )?;
    let result = load_slot(connection, profile, launch, output, cut);
    operation.finish(connection, result)
}

pub(super) fn require_current_slot(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    launch: &Value,
    output: Option<&str>,
) -> Result<Value, Error> {
    require_current_slot_expected(connection, root, profile, launch, output, || {
        expected(connection, profile, launch, output)
    })
}

/// Final authorization already owns this complete native admission. Recheck its
/// scope only at the original expected-admission point, after registration
/// presence/body shape. The registration, historical launch and physical checks
/// below remain independent; this is not execution permission.
pub(super) fn require_current_slot_from_current_admission(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    launch: &Value,
    name: &str,
    admission: &runtime_admissions::CurrentAdmission<runtime_admissions::RawAdmissionData>,
) -> Result<Value, Error> {
    require_current_slot_expected(connection, root, profile, launch, Some(name), || {
        launch["admission_command_id"]
            .as_str()
            .ok_or(Error("ARTIFACT_STAGE_BINDING"))?;
        #[cfg(test)]
        author_permission_controls::authority_bounds_controls::current_stage_expected_probe();
        admission.check(connection, profile)?;
        expected_admission_view(profile, launch, name, admission.admission.view())
    })
}

fn require_current_slot_expected(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    launch: &Value,
    output: Option<&str>,
    expected: impl FnOnce() -> Result<(String, u64), Error>,
) -> Result<Value, Error> {
    let operation = read_operation::Operation::begin_at_root(
        connection,
        profile,
        root,
        std::time::Instant::now(),
    )?;
    let result = (|| {
        let binding = load_slot_expected(connection, profile, launch, output, i64::MAX, expected)?
            .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?;
        let file = root
            .open_file(
                binding["locator"].as_str().ok_or(Error("CORRUPT_STORE"))?,
                false,
                false,
            )?
            .ok_or(Error("ARTIFACT_STAGE_BINDING"))?;
        let info = file.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
        if !matches_root(root, &binding)?
            || number(&binding, "device")? != info.dev()
            || number(&binding, "inode")? != info.ino()
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        Ok(binding)
    })();
    operation.finish(connection, result)
}

#[cfg(test)]
mod completion_leaf_read_tests {
    use super::*;

    // Original expectation logic copied independently; not a wrapper oracle.
    fn original_expected(
        profile: &OperationalProfile,
        launch: &Value,
        name: &str,
        admission: &Value,
    ) -> Result<(String, u64), Error> {
        let command = admission["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let ports = flow_model::task_output::file_names(&admission["context"]["declared_outputs"])?;
        if !ports.contains(&name)
            || admission["launch_intent_id"] != launch["launch_id"]
            || launch["admission_command_id"] != command
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        Ok((
            locator(command, name, profile)?,
            flow_model::task_output::file_limit(
                &admission["context"]["declared_outputs"],
                &admission["resources"],
            )?
            .ok_or(Error("INVALID_FILE_SIZE_LIMIT"))?,
        ))
    }

    #[test]
    fn selected_inputs_match_original_missing_null_type_and_error_order() {
        let mut profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let source_limits = profile.limits;
        let ports = object!([{"name":"result","optional":false,"codec":"file","codec_version":"1","schema_id":null,"managed":true}]);
        let valid = object!({"command_id":"command","launch_intent_id":"launch","context":{"declared_outputs":ports},"resources":{"staging_bytes":"64"}});
        let mut cases = vec![
            object!({}),
            object!({"command_id":null}),
            object!({"command_id":[],"context":{"declared_outputs":false}}),
            object!({"command_id":"command"}),
            object!({"command_id":"command","context":{"declared_outputs":null}}),
            object!({"command_id":"command","context":{"declared_outputs":false}}),
            valid.clone(),
        ];
        for resources in [
            Value::Null,
            object!({}),
            object!({"staging_bytes":null}),
            object!({"staging_bytes":false}),
            object!({"staging_bytes":"0"}),
            object!({"staging_bytes":"63"}),
        ] {
            let mut candidate = valid.clone();
            candidate["resources"] = resources;
            cases.push(candidate);
        }
        let mut absent_resources = valid.clone();
        absent_resources
            .as_object_mut()
            .unwrap()
            .remove("resources");
        cases.push(absent_resources);
        for launch in [
            object!({"launch_id":"launch","admission_command_id":"command"}),
            object!({"launch_id":"wrong","admission_command_id":"command"}),
            object!({"launch_id":null,"admission_command_id":"command"}),
            object!({"admission_command_id":"command"}),
        ] {
            for candidate in &cases {
                let bytes = identity::canonical(candidate, source_limits).unwrap();
                let raw = JsonRead::Canonical {
                    raw: &bytes,
                    limits: source_limits,
                };
                let expected = original_expected(&profile, &launch, "result", candidate);
                assert_eq!(
                    expected_admission_view(&profile, &launch, "result", raw),
                    expected
                );
                assert_eq!(
                    expected_admission(&profile, &launch, "result", candidate),
                    expected
                );
            }
        }
        // File-limit helper parity covers the zero-file early return, absent
        // versus explicit-null resources, and malformed outputs before resource
        // semantics. Original Model input expressions are the independent oracle.
        for candidate in cases.iter().chain(
            [
                object!({"context":{"declared_outputs":[]}}),
                object!({"context":{"declared_outputs":[]},"resources":null}),
                object!({"context":{"declared_outputs":[]},"resources":{"staging_bytes":false}}),
                object!({"context":{"declared_outputs":[{},{}]},"resources":null}),
            ]
            .iter(),
        ) {
            let expected = flow_model::task_output::file_limit(
                &candidate["context"]["declared_outputs"],
                &candidate["resources"],
            );
            let bytes = identity::canonical(candidate, source_limits).unwrap();
            for view in [
                JsonRead::Value(candidate),
                JsonRead::Canonical {
                    raw: &bytes,
                    limits: source_limits,
                },
            ] {
                let actual = task_files::declared_outputs_read(view)
                    .and_then(|outputs| task_files::file_limit_read(view, &outputs));
                assert_eq!(actual, expected);
            }
        }
        // Locator encoding is the original CURRENT gate; source validation
        // cannot waive it. Binding mismatch must still precede that gate.
        profile.limits.bytes = 1;
        let bytes = identity::canonical(&valid, source_limits).unwrap();
        for launch in [
            object!({"launch_id":"launch","admission_command_id":"command"}),
            object!({"launch_id":"wrong","admission_command_id":"command"}),
        ] {
            let expected = original_expected(&profile, &launch, "result", &valid);
            assert!(expected.is_err());
            assert_eq!(
                expected_admission_view(
                    &profile,
                    &launch,
                    "result",
                    JsonRead::Canonical {
                        raw: &bytes,
                        limits: source_limits
                    }
                ),
                expected
            );
        }
    }
}
