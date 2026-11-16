//! Managed-file physical proof behind the shared output-slot projection.
use super::*;
use flow_model::json::FieldRead;
use flow_model::task_output;
use json_read::JsonRead;
use std::borrow::Cow;

/// Known selected validator input only. Never parse a context/admission owner.
/// SOURCE screening is not an owned-memory bound or a CURRENT-limit waiver.
pub(super) fn declared_outputs_read(admission: JsonRead<'_>) -> Result<Cow<'_, Value>, Error> {
    match admission.path(&["context", "declared_outputs"])? {
        Some(JsonRead::Value(outputs)) => Ok(Cow::Borrowed(outputs)),
        Some(JsonRead::Canonical { raw, limits }) => json::parse(raw, limits)
            .map(Cow::Owned)
            .map_err(|_| Error("CORRUPT_STORE")),
        // Original validate_contract on indexed missing data returns this
        // error. Do not manufacture a null candidate to call it.
        None => Err(Error("UNSUPPORTED_OUTPUT_CONTRACT")),
    }
}

/// Retain the Model file-limit validator and its outputs-before-resources
/// semantics. Only the known resources field can hydrate here; no carrier is
/// retained by callers. Missing resources is not rewritten to explicit null.
pub(super) fn file_limit_read(
    admission: JsonRead<'_>,
    outputs: &Value,
) -> Result<Option<u64>, Error> {
    match admission.path(&["resources"])? {
        Some(JsonRead::Value(resources)) => task_output::file_limit(outputs, resources),
        Some(JsonRead::Canonical { raw, limits }) => {
            let resources = json::parse(raw, limits).map_err(|_| Error("CORRUPT_STORE"))?;
            task_output::file_limit(outputs, &resources)
        }
        None => {
            // Original file_limit does not consult staging_bytes for zero
            // file ports; invalid/duplicate output contracts still fail first.
            if task_output::file_names(outputs)?.is_empty() {
                Ok(None)
            } else {
                Err(Error("INVALID_FILE_SIZE_LIMIT"))
            }
        }
    }
}

pub(super) fn availability(result: &Value) -> Value {
    object!({"result_id":result["record_id"],"blob_digest":result["payload"]["blob_digest"],"byte_count":result["payload"]["byte_count"],"status":"AVAILABLE_VERIFIED"})
}
pub(super) fn verify_result(
    connection: &Connection,
    profile: &OperationalProfile,
    result: &Value,
    cut: i64,
) -> Result<(), Error> {
    verify_result_candidate(connection, profile, FieldRead::Value(result), cut).map(|_| ())
}

/// Compare the complete expected availability object without owning any selected
/// candidate graph. Called only after independent native fact admission.
fn matches_availability(fact: FieldRead<'_>, result: FieldRead<'_>) -> Result<bool, Error> {
    let (length, [id, digest, count, status]) =
        fact.members(["result_id", "blob_digest", "byte_count", "status"])?;
    // All four keys must actually exist: expected-object construction used
    // indexed nulls, but never omitted an expected availability member.
    if length != Some(4) || id.is_none() || digest.is_none() || count.is_none() || status.is_none()
    {
        return Ok(false);
    }
    Ok(json::indexed_equals(id, result.member("record_id")?)?
        && json::indexed_equals(digest, result.path(&["payload", "blob_digest"])?)?
        && json::indexed_equals(count, result.path(&["payload", "byte_count"])?)?
        && json::indexed_matches(status, &Value::String("AVAILABLE_VERIFIED".to_owned()))?)
}

pub(super) fn verify_availability_candidate(
    connection: &Connection,
    profile: &OperationalProfile,
    sequence: i64,
    result: FieldRead<'_>,
) -> Result<(), Error> {
    // Keep the original call argument's required-string gate before fact SQL;
    // derived payload selections must wait until full fact admission succeeds.
    let id = result
        .member("record_id")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    file_outputs::with_fact_read(
        connection,
        profile,
        sequence,
        "BLOB_AVAILABLE_VERIFIED",
        id.as_ref(),
        |fact, _raw| {
            if !matches_availability(fact, result)? {
                return Err(Error("CORRUPT_STORE"));
            }
            Ok(())
        },
    )
}

/// SOURCE data stays borrowed through all native proofs. The only Result owner
/// returned here is the independent CURRENT Model factory output, not a parsed
/// candidate/projection. Equality alone never grants record or birth authority.
pub(super) fn verify_result_candidate(
    connection: &Connection,
    profile: &OperationalProfile,
    result: FieldRead<'_>,
    cut: i64,
) -> Result<Value, Error> {
    let count = {
        let text = result
            .path(&["payload", "byte_count"])?
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?;
        // Unlike stage verification, the original unsigned error propagates.
        flow_model::worker::unsigned(text.as_ref())?
    };
    let native = {
        let digest = result
            .path(&["payload", "blob_digest"])?
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?;
        task_output::file_result(digest.as_ref(), count, profile.limits)?
    };
    if !result.equals_value(&native)? {
        return Err(Error("CORRUPT_STORE"));
    }
    // Full factory equality has now proved this is the original candidate ID.
    let id = native["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let (length, birth): (i64, i64) = connection
        .query_row(
            "SELECT length(canonical_body),created_sequence FROM records WHERE record_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if length < 0 || length as u64 > profile.limits.bytes as u64 || birth > cut {
        return Err(Error("CORRUPT_STORE"));
    }
    let first: i64 = connection
        .query_row(
            "SELECT min(sequence) FROM facts WHERE entity_id=?1 AND kind='BLOB_AVAILABLE_VERIFIED'",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let bytes = canonical(&native, profile)?;
    let valid:bool=connection.query_row("SELECT domain='result' AND format_major=1 AND canonical_body=?2 AND body_digest=?3 FROM records WHERE record_id=?1",
        params![id,bytes,identity::blob_digest(&bytes)],|r|r.get(0)).map_err(db_error)?;
    if !valid
        || first != birth
        || !file_outputs::with_fact_read(
            connection,
            profile,
            birth,
            "BLOB_AVAILABLE_VERIFIED",
            id,
            |fact, _raw| matches_availability(fact, FieldRead::Value(&native)),
        )?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(native)
}

pub(super) fn verify_stage(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    name: &str,
    result: &Value,
    completion: i64,
) -> Result<(), Error> {
    verify_stage_view(
        connection,
        profile,
        JsonRead::Value(admission),
        name,
        result,
        completion,
    )
}

pub(super) fn verify_stage_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    name: &str,
    result: &Value,
    completion: i64,
) -> Result<(), Error> {
    verify_stage_candidate_view(
        connection,
        profile,
        admission,
        name,
        FieldRead::Value(result),
        completion,
    )
}

pub(super) fn verify_stage_candidate_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    name: &str,
    result: FieldRead<'_>,
    completion: i64,
) -> Result<(), Error> {
    let count = {
        let text = result
            .path(&["payload", "byte_count"])?
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?;
        flow_model::worker::unsigned(text.as_ref()).map_err(|_| Error("CORRUPT_STORE"))?
    };
    {
        // Retain original count -> declared contract/limit -> launch order.
        // Release these selected validator owners before native launch reads.
        let outputs = declared_outputs_read(admission)?;
        if count > file_limit_read(admission, &outputs)?.ok_or(Error("CORRUPT_STORE"))? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let launch_id = admission
        .path(&["launch_intent_id"])?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let launch = launch::read_body(connection, profile, launch_id.as_ref())?;
    let registration = stage_registration::load_slot_from_admission_view(
        connection, profile, &launch, name, completion, admission,
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    if flow_model::worker::unsigned(
        registration["committed_sequence"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )? >= flow_model::worker::unsigned(
        launch["committed_sequence"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )? {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

impl Store<'_> {
    pub(super) fn task_stage_paths(&self, context: &Value) -> Result<Value, Error> {
        let mut paths = serde_json::Map::new();
        let command = context["command_id"]
            .as_str()
            .ok_or(Error("INVALID_TASK_CONTEXT"))?;
        let database = self.root.sqlite_path()?;
        let parent = database.parent().ok_or(Error("UNSAFE_WORKSPACE_PATH"))?;
        for name in task_output::file_names(&context["declared_outputs"])? {
            paths.insert(
                name.to_owned(),
                object!(parent.join(stage_registration::locator(command, name, self.profile)?)),
            );
        }
        Ok(Value::Object(paths))
    }
    pub fn file_task_spawn_request(
        &self,
        context: &Value,
        mut request: Value,
    ) -> Result<Value, Error> {
        if let Some(size) =
            task_output::file_limit(&context["declared_outputs"], &context["resources"])?
        {
            request["file_size_limit_bytes"] = size.to_string().into();
            request["bootstrap"]["output_stages"] = self.task_stage_paths(context)?;
        }
        Ok(request)
    }
    pub fn prepare_task_file_stages(
        &mut self,
        admitted: &AdmittedTask,
        launch: &LaunchIntent,
    ) -> Result<std::collections::BTreeMap<String, ArtifactStage>, Error> {
        if admitted.receipt()["launch_intent_id"] != launch.id() {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let context = &admitted.receipt()["context"];
        let names = task_output::file_names(&context["declared_outputs"])?;
        let total = flow_model::worker::unsigned(
            context["resources"]["staging_bytes"]
                .as_str()
                .ok_or(Error("INVALID_RESOURCE_REQUEST"))?,
        )?;
        self.root
            .filesystem(usize::try_from(total).map_err(|_| Error("RESOURCE_LIMIT"))?)?;
        // Each stage/capability owns its file and a root handle throughout
        // conversion. Allow four additional handles for peak lane operations
        // (path verification, equal-blob verification and directory syncing).
        if names
            .len()
            .checked_mul(2)
            .and_then(|count| count.checked_add(4))
            .is_none_or(|count| count > self.profile.limit("live_descriptors").unwrap_or(0))
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut stages = std::collections::BTreeMap::new();
        for name in names {
            let stage = self.begin_task_artifact_stage(launch, name)?;
            stages.insert(
                name.to_owned(),
                self.register_artifact_stage(stage, launch)?,
            );
        }
        Ok(stages)
    }
}

pub(super) fn stage_reports(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    outputs: &Value,
    outcome: &str,
    retained_counts: &serde_json::Map<String, Value>,
    cut: i64,
) -> Result<Value, Error> {
    stage_reports_view(
        connection,
        profile,
        JsonRead::Value(admission),
        outputs,
        outcome,
        retained_counts,
        cut,
    )
}

/// Same-call DATA only: the caller retains the complete filtered count domain.
/// In particular, lookup does not validate or materialize an arbitrary count.
pub(super) enum RetainedCounts<'a> {
    Owned(&'a serde_json::Map<String, Value>),
    Borrowed(&'a std::collections::BTreeMap<String, FieldRead<'a>>),
}

impl<'a> RetainedCounts<'a> {
    fn get(&self, name: &str) -> Option<FieldRead<'a>> {
        match self {
            Self::Owned(counts) => counts.get(name).map(FieldRead::Value),
            Self::Borrowed(counts) => counts.get(name).copied(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Owned(counts) => counts.len(),
            Self::Borrowed(counts) => counts.len(),
        }
    }

    fn has_unknown_names(&self, retained: &std::collections::BTreeSet<&str>) -> bool {
        match self {
            Self::Owned(counts) => counts.keys().any(|name| !retained.contains(name.as_str())),
            Self::Borrowed(counts) => counts.keys().any(|name| !retained.contains(name.as_str())),
        }
    }
}

pub(super) fn stage_reports_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    outputs: &Value,
    outcome: &str,
    retained_counts: &serde_json::Map<String, Value>,
    cut: i64,
) -> Result<Value, Error> {
    stage_reports_candidates_view(
        connection,
        profile,
        admission,
        |name| outputs[name]["presence"] == "PRESENT",
        outcome,
        RetainedCounts::Owned(retained_counts),
        cut,
    )
}

pub(super) fn stage_reports_candidates_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    output_present: impl Fn(&str) -> bool,
    outcome: &str,
    retained_counts: RetainedCounts<'_>,
    cut: i64,
) -> Result<Value, Error> {
    let launch_id = admission
        .path(&["launch_intent_id"])?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let launch = launch::read_body(connection, profile, launch_id.as_ref())?;
    let mut reports = serde_json::Map::new();
    let mut retained = std::collections::BTreeSet::new();
    // Launch proof still precedes declared-output validation, even with no
    // file ports. This selected owner lives while borrowed names are consumed.
    let declared_outputs = declared_outputs_read(admission)?;
    for name in task_output::file_names(&declared_outputs)? {
        let registration = stage_registration::load_slot_from_admission_view(
            connection, profile, &launch, name, cut, admission,
        )?
        .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?;
        let installed = outcome == "SUCCEEDED" && output_present(name);
        let count = if installed {
            Value::Null
        } else {
            retained.insert(name);
            let value = retained_counts
                .get(name)
                .ok_or(Error("RETAINED_STAGE_REQUIRED"))?;
            let text = value.text(Error("CORRUPT_STORE"))?;
            if flow_model::worker::unsigned(text.as_ref())?
                > flow_model::worker::unsigned(
                    registration["byte_limit"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                )?
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            Value::String(text.into_owned())
        };
        reports.insert(name.to_owned(),object!({"output_name":name,"locator":registration["locator"],"registration_sequence":registration["committed_sequence"],
            "device":registration["device"],"inode":registration["inode"],"byte_limit":registration["byte_limit"],"retained_byte_count":count,
            "disposition":if installed{"INSTALLED"}else if outcome=="SUCCEEDED"{"OMITTED_RETAINED"}else{"FAILED_RETAINED"}}));
    }
    if retained.len() != retained_counts.len() || retained_counts.has_unknown_names(&retained) {
        return Err(Error("UNEXPECTED_RETAINED_STAGE"));
    }
    Ok(Value::Object(reports))
}

impl Snapshot<'_> {
    pub fn verify_task_file(&self, id: &str) -> Result<Value, Error> {
        let receipt = self
            .task_completion(id)?
            .ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?;
        let result = &receipt["outputs"]["result"]["result"];
        if result["payload"]["codec"] != "file" {
            return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT"));
        }
        let mut content = self.inspect_unreferenced_blob(
            result["payload"]["blob_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        if content["byte_count"] != result["payload"]["byte_count"] {
            return Err(Error("CORRUPT_ARTIFACT"));
        }
        content["metadata_reference"] = "TASK_FILE_RESULT_AT_CAPTURED_CUT".into();
        Ok(
            object!({"receipt":receipt,"current_content":content,"observation_scope":"CURRENT_CONTENT_NOT_HISTORICAL_FILESYSTEM"}),
        )
    }
}

#[cfg(test)]
#[path = "task_files_native_slot_tests.rs"]
mod native_slot_tests;

#[cfg(test)]
mod retained_count_tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn limits() -> flow_model::Limits {
        flow_model::Limits {
            bytes: 1_048_576,
            nodes: 200_000,
            depth: 64,
            integer_digits: 64,
        }
    }

    // Original root projection, independent of FieldRead and the new adapter.
    fn original_projection(stages: &Value) -> serde_json::Map<String, Value> {
        stages
            .as_object()
            .unwrap()
            .iter()
            .filter_map(|(name, stage)| {
                let count = &stage["retained_byte_count"];
                (!count.is_null()).then(|| (name.clone(), count.clone()))
            })
            .collect()
    }

    fn borrowed_projection<'a>(stages: FieldRead<'a>) -> BTreeMap<String, FieldRead<'a>> {
        let mut counts = BTreeMap::new();
        stages
            .visit_object(&mut |name, stage| {
                if let Some(count) = stage.member("retained_byte_count")? {
                    if !count.is_null() {
                        counts.insert(name.to_owned(), count);
                    }
                }
                Ok(())
            })
            .unwrap();
        counts
    }

    #[test]
    fn retained_counts_preserve_all_filtered_names_and_untyped_data() {
        let stages = object!({
            "absent":{}, "null":{"retained_byte_count":null},
            "primitive":12, "array":[{"retained_byte_count":"1"}],
            "zero":{"retained_byte_count":"0"},
            "unknown":{"retained_byte_count":{"wide":vec![Value::Null;4096]}},
            "\u{e000}":{"retained_byte_count":false},
            "\u{10000}":{"retained_byte_count":"2"},
            "zz-late":{"retained_byte_count":[]}
        });
        let expected = original_projection(&stages);
        let bytes = identity::canonical(&stages, limits()).unwrap();
        for source in [
            FieldRead::Value(&stages),
            FieldRead::canonical(&bytes, limits()).unwrap(),
        ] {
            let projected = borrowed_projection(source);
            assert_eq!(
                projected.keys().collect::<Vec<_>>(),
                expected.keys().collect::<Vec<_>>()
            );
            let counts = RetainedCounts::Borrowed(&projected);
            assert_eq!(counts.len(), expected.len());
            for (name, value) in &expected {
                assert_eq!(counts.get(name).unwrap().equals_value(value), Ok(true));
            }
            for name in ["absent", "null", "primitive", "array", "missing"] {
                assert!(counts.get(name).is_none());
            }
            let all = expected.keys().map(String::as_str).collect::<BTreeSet<_>>();
            assert!(!counts.has_unknown_names(&all));
            assert!(counts.has_unknown_names(&BTreeSet::from(["zero"])));
        }
        let owned = RetainedCounts::Owned(&expected);
        assert_eq!(owned.len(), expected.len());
        assert!(owned.has_unknown_names(&BTreeSet::from(["zero"])));
    }

    #[test]
    fn retained_count_text_consumption_keeps_original_unsigned_errors() {
        for value in [
            Value::Null,
            object!([]),
            object!({"wide":vec![Value::Null;4096]}),
            object!(1),
            object!(false),
            object!(""),
            object!("01"),
            object!("-1"),
            object!("18446744073709551616"),
            object!("0"),
            object!("18446744073709551615"),
        ] {
            let expected = value
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))
                .and_then(flow_model::worker::unsigned);
            let bytes = identity::canonical(&value, limits()).unwrap();
            let owned = serde_json::Map::from_iter([("file".to_owned(), value.clone())]);
            let borrowed = BTreeMap::from([(
                "file".to_owned(),
                FieldRead::canonical(&bytes, limits()).unwrap(),
            )]);
            for counts in [
                RetainedCounts::Owned(&owned),
                RetainedCounts::Borrowed(&borrowed),
            ] {
                let actual = counts
                    .get("file")
                    .unwrap()
                    .text(Error("CORRUPT_STORE"))
                    .and_then(|text| flow_model::worker::unsigned(text.as_ref()));
                assert_eq!(actual, expected);
                // Installed counts are not type-checked by lookup; any extra
                // count survives for the final unexpected-name check.
                assert!(counts.get("file").is_some());
                assert!(counts.has_unknown_names(&BTreeSet::new()));
                assert!(counts.get("missing").is_none());
            }
        }
    }

    #[test]
    fn native_launch_and_registration_fail_before_wide_retained_counts() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/storage-linux.json"),
            true,
        )
        .unwrap();
        let path = std::env::current_dir().unwrap().join(format!(
            "retained-count-test-{}",
            event_id("command").unwrap()
        ));
        initialize(
            &path,
            "command:r128:00000000000000000000000000000031",
            &profile,
        )
        .unwrap();
        {
            let mut store = Store::open(&path, &profile).unwrap();
            let launch = store
                .begin_launch(
                    "command:r128:00000000000000000000000000000032",
                    &object!({"argv":["/bin/true"]}),
                )
                .unwrap();
            let contract = object!([{"name":"file","optional":false,"codec":"file","codec_version":"1","schema_id":null,"managed":true}]);
            // Registration lookup returns None before expected admission closure;
            // no fabricated registration/fact/projection is needed for this gate.
            let admission =
                object!({"launch_intent_id":launch.id(),"context":{"declared_outputs":contract}});
            let counts = serde_json::Map::from_iter([
                ("file".to_owned(), object!({"wide":vec![Value::Null;4096]})),
                ("unknown".to_owned(), object!([])),
            ]);
            let counts_value = Value::Object(counts.clone());
            let count_bytes = identity::canonical(&counts_value, limits()).unwrap();
            let mut borrowed = BTreeMap::new();
            FieldRead::canonical(&count_bytes, limits())
                .unwrap()
                .visit_object(&mut |name, value| {
                    borrowed.insert(name.to_owned(), value);
                    Ok(())
                })
                .unwrap();
            let mut missing_launch = admission.clone();
            missing_launch["launch_intent_id"] =
                "command:r128:00000000000000000000000000000033".into();
            let missing_error = launch::read_body(
                &store.connection,
                &profile,
                missing_launch["launch_intent_id"].as_str().unwrap(),
            )
            .unwrap_err();
            for (candidate, expected) in [
                (&admission, Error("ARTIFACT_STAGE_UNREGISTERED")),
                (&missing_launch, missing_error),
            ] {
                for installed in [false, true] {
                    let outputs =
                        object!({"file":{"presence":if installed {"PRESENT"} else {"ABSENT"}}});
                    let admission_bytes = identity::canonical(candidate, limits()).unwrap();
                    for input in [
                        JsonRead::Value(candidate),
                        JsonRead::Canonical {
                            raw: &admission_bytes,
                            limits: limits(),
                        },
                    ] {
                        for counts in [
                            RetainedCounts::Owned(&counts),
                            RetainedCounts::Borrowed(&borrowed),
                        ] {
                            assert_eq!(
                                stage_reports_candidates_view(
                                    &store.connection,
                                    &profile,
                                    input,
                                    |name| outputs[name]["presence"] == "PRESENT",
                                    "SUCCEEDED",
                                    counts,
                                    i64::MAX,
                                ),
                                Err(expected)
                            );
                        }
                    }
                }
            }
        }
        std::fs::remove_dir_all(path).unwrap();
    }
}
