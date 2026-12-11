//! Isolated producer/consumer for the existing private packed root.
//! Reuses the v1 static page envelope, run index and JSON member reference
//! wire. The closed v1 browser contract does not accept packed history.

use super::*;
use crate::native_history::compaction_fixture::valid_layout_pin;
use flow_model::native_task::InvocationId;
use std::collections::BTreeSet;

const PAGE_FORMAT: &str = "rustflow.static-catalog/1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    batch_id: String,
    outcomes: Vec<ProjectedOutcome>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectedOutcome {
    event_id: String,
    invocation: InvocationId,
    epoch: String,
    succeeded: bool,
    outcome_digest: String,
}

impl From<OutcomeEvent> for ProjectedOutcome {
    fn from(event: OutcomeEvent) -> Self {
        Self {
            event_id: event.event_id,
            invocation: event.invocation,
            epoch: event.epoch.to_string(),
            succeeded: event.succeeded,
            outcome_digest: event.outcome_digest,
        }
    }
}

impl TryFrom<ProjectedOutcome> for OutcomeEvent {
    type Error = CommandError;

    fn try_from(row: ProjectedOutcome) -> Result<Self> {
        let epoch = row.epoch.parse::<i64>().map_err(|_| CommandError::Format)?;
        require(epoch > 0 && epoch.to_string() == row.epoch)?;
        Ok(Self {
            event_id: row.event_id,
            invocation: row.invocation,
            epoch,
            succeeded: row.succeeded,
            outcome_digest: row.outcome_digest,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    path: String,
    sha256: String,
    size: u64,
}

fn member(generation: &str, dir: &str, bytes: &[u8]) -> Result<Value> {
    let digest = blob_digest(bytes);
    Ok(json!({"path":member_path(generation, dir, &digest)?,
        "sha256":&digest[7..],"size":bytes.len()}))
}

fn encode_page(generation: &str, kind: &str, data: Value) -> Result<(String, Vec<u8>, Value)> {
    let bytes = serde_json::to_vec(&json!({"format":PAGE_FORMAT,"generation":generation,
        "type":kind,"kind":"run","data":data}))
    .map_err(|_| CommandError::Format)?;
    require(!bytes.is_empty() && bytes.len() <= MAX_BYTES)?;
    let reference = member(generation, "pages", &bytes)?;
    let path = reference["path"].as_str().ok_or(CommandError::Format)?;
    Ok((path.into(), bytes, reference))
}

fn selection_cut(
    deployment: &Deployment,
    run: &str,
    acks: &[(&str, &ObjectPin)],
) -> Result<String> {
    let bytes = serde_json::to_vec(&json!([
        "rustflow.sqlite-packed-static-selection/1",
        deployment,
        run,
        acks
    ]))
    .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes)[7..].into())
}

pub(in crate::native_task::history_scope) fn project(
    archive: &HistoryArchive,
    req: &CatalogRequest,
    read: CatalogAcceptedRun,
    manifests: &[Vec<u8>],
) -> Result<CatalogCandidate> {
    let generation = &req.generation;
    let run = &req.run;
    let layout = req.packed_layout.as_ref().ok_or(CommandError::Format)?;
    require(req.assets.is_empty() && manifests.len() == 2)?;
    // Use the checked packed scan, not the SQL events or original files as
    // a second row source. The guard independently verifies before intent
    // and switch/replay and owns all writes.
    let rows = read_layout(archive, layout, &read.archives)?;
    let groups = rows
        .into_iter()
        .zip(&read.archives)
        .map(|(events, batch)| {
            require(events.iter().all(|event| event.invocation.run == *run))?;
            Ok(Group {
                batch_id: batch.batch_id.clone(),
                outcomes: events.into_iter().map(ProjectedOutcome::from).collect(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let (detail_path, detail, detail_ref) = encode_page(
        generation,
        "detail",
        json!({"id":run,"label":run,"source_url":null,"attempts":null,
            "status":"Selected packed outcomes only; unlisted outcomes unknown",
            "lineage":null,"packed_history":groups}),
    )?;
    let (index_path, index, index_ref) = encode_page(
        generation,
        "index",
        json!([{"id":run,"label":run,"detail":detail_ref}]),
    )?;
    let archives = manifests
        .iter()
        .map(|bytes| member(generation, "manifests", bytes))
        .collect::<Result<Vec<_>>>()?;
    let acks = read
        .archives
        .iter()
        .map(|batch| {
            let manifest = batch.manifest.as_ref().ok_or(CommandError::Format)?;
            Ok((batch.batch_id.as_str(), manifest))
        })
        .collect::<Result<Vec<_>>>()?;
    let cut = selection_cut(&read.deployment, run, &acks)?;
    Ok(CatalogCandidate {
        frontend: None,
        root: json!({"format":ROOT_FORMAT,"mode":"export","generation":generation,
            "native":{"workspace":read.deployment.namespace,"incarnation":read.deployment.incarnation,
                "read_cut":cut,"cut_kind":"selected-native-sha256"},
            "freshness":{"captured_at":read.captured_at,"stale_after_seconds":null},
            "coverage":{"native":"partial","archive":"partial","observed":"unknown",
                "archive_watermark":null,"observed_watermark":null,
                "note":"Selected packed outcomes only. Original ACK copies are evidence, not row sources. No completeness or watermark claimed."},
            "observation":null,"archives":archives,"packed_layout":layout,
            "indexes":{"asset":[],"run":[{"first":run,"last":run,"ref":index_ref}],"observed":[]}}),
        pages: vec![(index_path, index), (detail_path, detail)],
    })
}

struct StaticRun<'a, F> {
    fetch: F,
    id: &'a str,
}

impl<F: FnMut(&ObjectPin) -> Result<Vec<u8>>> StaticRun<'_, F> {
    fn pinned(&mut self, expected: &ObjectPin) -> Result<Vec<u8>> {
        let bytes = (self.fetch)(expected)?;
        require(bytes.len() as u64 == expected.size && blob_digest(&bytes) == expected.sha256)?;
        Ok(bytes)
    }

    fn member(&mut self, dir: &str, reference: &Value) -> Result<(ObjectPin, Vec<u8>)> {
        let wire: Member =
            serde_json::from_value(reference.clone()).map_err(|_| CommandError::Format)?;
        let expected = ObjectPin {
            path: wire.path,
            sha256: format!("sha256:{}", wire.sha256),
            size: wire.size,
        };
        require(
            valid_pin(&expected) && expected.path == member_path(self.id, dir, &expected.sha256)?,
        )?;
        let bytes = self.pinned(&expected)?;
        Ok((expected, bytes))
    }

    fn page(&mut self, kind: &str, reference: &Value) -> Result<Value> {
        let mut envelope: Value = decode(&self.member("pages", reference)?.1)?;
        require(
            envelope.as_object().is_some_and(|fields| fields.len() == 5)
                && envelope["format"] == PAGE_FORMAT
                && envelope["generation"] == self.id
                && envelope["type"] == kind
                && envelope["kind"] == "run"
                && envelope.get("data").is_some(),
        )?;
        Ok(envelope["data"].take())
    }
}

/// Only a trusted, completed root pin enters this reader. No head lookup,
/// database, archive locator, or fallback; return nothing until both groups,
/// all pages and both exact ACK copies are verified.
pub(in crate::native_task::history_scope) fn read_run(
    destination: &Path,
    root_pin: &ObjectPin,
    run: &str,
) -> Result<(ObjectPin, [ObjectPin; 2], Rows)> {
    let id = root_generation(root_pin)?;
    let dst = open_directory(destination)?;
    let generation = open_subdir(&open_subdir(&dst, "generations")?, id)?;
    read_run_with(root_pin, run, |expected| {
        let (dir, name) = expected.path.rsplit_once('/').ok_or(CommandError::Format)?;
        let bytes = if expected.path == root_pin.path {
            read_bytes(&generation, name)?
        } else {
            read_bytes(&open_subdir(&generation, file_name(dir)?)?, name)?
        };
        bytes.ok_or(CommandError::Format)
    })
}

/// Fetch only validated generation-local pins. The transport must bound each
/// read before allocation; this reader still verifies every length and digest.
pub(in crate::native_task::history_scope) fn read_run_with(
    root_pin: &ObjectPin,
    run: &str,
    fetch: impl FnMut(&ObjectPin) -> Result<Vec<u8>>,
) -> Result<(ObjectPin, [ObjectPin; 2], Rows)> {
    let id = root_generation(root_pin)?;
    let mut view = StaticRun { fetch, id };
    let mut root: Value = decode(&view.pinned(root_pin)?)?;
    require(
        root["format"] == ROOT_FORMAT
            && root["mode"] == "export"
            && root["generation"] == id
            && root["coverage"]["archive"] == "partial"
            && root["coverage"].get("archive_watermark") == Some(&Value::Null),
    )?;
    let layout: ObjectPin =
        serde_json::from_value(root["packed_layout"].take()).map_err(|_| CommandError::Format)?;
    require(valid_layout_pin(&layout))?;
    let [range] = single(&root["indexes"]["run"])?;
    require(range["first"] == run && range["last"] == run)?;
    let index = view.page("index", &range["ref"])?;
    let [entry] = single(&index)?;
    require(entry["id"] == run)?;
    let mut detail = view.page("detail", &entry["detail"])?;
    require(detail["id"] == run)?;
    let groups: [Group; 2] = serde_json::from_value(detail["packed_history"].take())
        .map_err(|_| CommandError::Format)?;
    require(groups[0].batch_id < groups[1].batch_id)?;
    let copies: &[Value; 2] = array(&root["archives"])?;
    let identity = |key: &str| {
        root["native"][key]
            .as_str()
            .filter(|id| valid_key(id))
            .map(str::to_owned)
            .ok_or(CommandError::Format)
    };
    let deployment = Deployment {
        namespace: identity("workspace")?,
        incarnation: identity("incarnation")?,
    };
    let mut seen = BTreeSet::new();
    let mut resolved = Vec::new();
    // Array order is packed row-group order. Each entry matches the ACK
    // copy at the same position, rather than fetching a path in the manifest.
    for (group, copy) in groups.into_iter().zip(copies) {
        let (copy_pin, bytes) = view.member("manifests", copy)?;
        let original = ObjectPin {
            path: OutcomeBatch::manifest_path(&group.batch_id).ok_or(CommandError::Format)?,
            sha256: copy_pin.sha256,
            size: copy_pin.size,
        };
        let manifest =
            BatchManifest::decode_pinned(&original, &bytes).ok_or(CommandError::Format)?;
        let events = group
            .outcomes
            .into_iter()
            .map(OutcomeEvent::try_from)
            .collect::<Result<Vec<_>>>()?;
        require(manifest.namespace == deployment.namespace)?;
        let batch = OutcomeBatch {
            batch_id: group.batch_id,
            source: Deployment {
                namespace: manifest.namespace.clone(),
                incarnation: manifest.reserved_incarnation.clone(),
            },
            manifest: Some(original.clone()),
            events,
        };
        require(
            batch.is_valid()
                && manifest.matches(&batch)
                && batch.events.iter().all(|event| {
                    event.invocation.run == run && seen.insert(event.event_id.clone())
                }),
        )?;
        resolved.push((batch.batch_id, original, batch.events));
    }
    let [
        (first_id, first, first_rows),
        (second_id, second, second_rows),
    ] = resolved.try_into().map_err(|_| CommandError::Format)?;
    require(
        root["native"]["cut_kind"] == "selected-native-sha256"
            && root["native"]["read_cut"]
                == selection_cut(
                    &deployment,
                    run,
                    &[(&first_id, &first), (&second_id, &second)],
                )?,
    )?;
    Ok((layout, [first, second], [first_rows, second_rows]))
}

fn array<const N: usize>(value: &Value) -> Result<&[Value; N]> {
    value
        .as_array()
        .and_then(|array| array.as_slice().try_into().ok())
        .ok_or(CommandError::Format)
}

fn single(value: &Value) -> Result<&[Value; 1]> {
    array(value)
}

pub(in crate::native_task::history_scope) fn check_refusals(
    destination: &Path,
    root_pin: &ObjectPin,
    run: &str,
    scratch: &Path,
) {
    use crate::test_scratch::Scratch;
    use std::fs;

    // Mutate a disposable static-only copy, never the served generation.
    let copy = Scratch::in_dir(scratch, "packed-static-refusals");
    let copy = copy.path();
    let id = root_generation(root_pin).unwrap();
    for dir in ["pages", "manifests"] {
        let rel = format!("generations/{id}/{dir}");
        fs::create_dir_all(copy.join(&rel)).unwrap();
        for file in fs::read_dir(destination.join(&rel)).unwrap() {
            let file = file.unwrap();
            fs::copy(file.path(), copy.join(&rel).join(file.file_name())).unwrap();
        }
    }
    let root_file = copy.join(&root_pin.path);
    fs::copy(destination.join(&root_pin.path), &root_file).unwrap();
    let root: Value = decode(&fs::read(&root_file).unwrap()).unwrap();
    let read = |pin: &ObjectPin| read_run(copy, pin, run);
    let expected = read(root_pin).unwrap();
    let wrong = ObjectPin {
        sha256: blob_digest(b"wrong root"),
        ..root_pin.clone()
    };
    assert!(read(&wrong).is_err());
    let bind_root = |root: &Value| {
        let bytes = serde_json::to_vec(root).unwrap();
        fs::write(&root_file, &bytes).unwrap();
        pin(root_pin.path.clone(), &bytes)
    };
    let index = |root: &Value| root["indexes"]["run"][0]["ref"].clone();
    let path = |reference: &Value| copy.join(reference["path"].as_str().unwrap());
    let index_page: Value = decode(&fs::read(path(&index(&root))).unwrap()).unwrap();
    let detail_ref = &index_page["data"][0]["detail"];
    let detail_bytes = fs::read(path(detail_ref)).unwrap();
    fs::write(
        path(detail_ref),
        [&detail_bytes[..detail_bytes.len() - 1], b" "].concat(),
    )
    .unwrap();
    assert!(read(root_pin).is_err(), "same-size page corruption");
    fs::remove_file(path(detail_ref)).unwrap();
    assert!(read(root_pin).is_err(), "missing detail never falls back");
    fs::write(path(detail_ref), &detail_bytes).unwrap();

    let mut bad = root.clone();
    bad["packed_layout"]["path"] = json!("batch-other.json");
    assert!(read(&bind_root(&bad)).is_err());
    let mut bad = root.clone();
    bad["native"]["read_cut"] = json!(&blob_digest(b"other selection")[7..]);
    assert!(
        read(&bind_root(&bad)).is_err(),
        "wrong exact native selection"
    );
    let mut bad = root.clone();
    bad["archives"].as_array_mut().unwrap().swap(0, 1);
    assert!(
        read(&bind_root(&bad)).is_err(),
        "valid copies matched to wrong groups"
    );
    let mut bad = root.clone();
    bad["indexes"]["run"][0]["ref"]["path"] = json!("generations/old/pages/wrong.json");
    assert!(read(&bind_root(&bad)).is_err(), "wrong reference namespace");

    let bind_page = |page: &Value| {
        let bytes = serde_json::to_vec(page).unwrap();
        let reference = member(id, "pages", &bytes).unwrap();
        fs::write(path(&reference), bytes).unwrap();
        reference
    };
    // These objects satisfy the content pins and generation-local paths.
    // Refusal must come from envelope or payload binding, not the digest.
    let detail: Value = decode(&detail_bytes).unwrap();
    let mut wrong_generation = detail.clone();
    wrong_generation["generation"] = json!("original");
    let mut wrong_subject = detail.clone();
    wrong_subject["data"]["id"] = json!("other-run");
    let mut duplicate = detail;
    let rows = duplicate["data"]["packed_history"][0]["outcomes"]
        .as_array_mut()
        .unwrap();
    rows.push(rows[0].clone());
    for bad_detail in [wrong_generation, wrong_subject, duplicate] {
        let mut bad_index = index_page.clone();
        bad_index["data"][0]["detail"] = bind_page(&bad_detail);
        let mut bad = root.clone();
        bad["indexes"]["run"][0]["ref"] = bind_page(&bad_index);
        assert!(read(&bind_root(&bad)).is_err());
    }

    assert_eq!(read(&bind_root(&root)).unwrap(), expected);
    let manifest = path(&root["archives"][0]);
    fs::remove_file(manifest).unwrap();
    assert!(read(root_pin).is_err(), "missing ACK copy never falls back");
}
