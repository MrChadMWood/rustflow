//! Exact historical input for the observed capture, not source testimony.
use super::*;
use crate::{
    native_history::{HistoryArchive, HistoryOutbox},
    path::Root,
    protected_publication::directory::directory,
};
use flow_model::{native_history::OutcomeBatch, native_task::Checkpoint};
use std::{io::Write, os::unix::fs::OpenOptionsExt, path::Path};

// Reuse the reader in this store unit test without depending on flow-runtime,
// which itself depends on flow-store.
#[path = "../../../flow-runtime/src/orders_snapshot.rs"]
mod orders_snapshot;
use orders_snapshot::{LIMIT, READER, Refusal, STREAM, input_pin, observe, schema};

// Exact original and correction from the R32-J observed-source fixture.
// Pin the bytes independently of the observed rows and the native receipt.
const ORIGINAL: Snapshot = Snapshot {
    bytes: br#"{"stream":"sample-orders-v1","sealed_through":1,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"]],
"changes":[{"seq":1,"order":"A-17","quantity":2}]}"#,
    pin: "sha256:f220eeeed002d197f29640703fd9fd91d4841aa0c566e88557a740df4d5a2a78",
    after: 0,
    through: 1,
};
const CORRECTION: Snapshot = Snapshot {
    bytes: br#"{"stream":"sample-orders-v1","sealed_through":3,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2},{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]}"#,
    pin: "sha256:384ccbd808fa3c7fe679b62378a47029832ff5e65163d3c21cfea9b295ea6b39",
    after: 1,
    through: 3,
};

struct Snapshot {
    bytes: &'static [u8],
    pin: &'static str,
    after: u64,
    through: u64,
}

#[derive(Debug, PartialEq, Eq)]
enum HistoricalRefusal {
    WrongVersion,
    NativeHistory,
    Archive,
    Source(Refusal),
}

/// Use an exact cut and original commit/subject supplied by the test planner.
/// A retained source export must reproduce the accepted window and output.
/// This reader grants neither a prefix attestation nor a custody disposition.
fn historical_input(
    store: &SqliteTaskStore,
    archive: &HistoryArchive,
    batch_id: &str,
    completion: &Completion,
    subject: &CheckSubject,
    source: &Path,
) -> Result<NativeMaterialization, HistoricalRefusal> {
    use HistoricalRefusal::*;
    let page = store
        .capture_batches(STREAM, 1, 0, 1)
        .map_err(|_| NativeHistory)?;
    let [accepted] = page.batches.as_slice() else {
        return Err(NativeHistory);
    };
    let [output] = accepted.materializations.as_slice() else {
        return Err(NativeHistory);
    };
    if accepted.commit != completion.commit
        || &output.check_subject() != subject
        || store
            .lookup(&completion.commit)
            .map_err(|_| NativeHistory)?
            .is_none_or(|receipt| receipt.completion != *completion)
    {
        return Err(WrongVersion);
    }
    let batch = store
        .history_batch(batch_id)
        .map_err(|_| NativeHistory)?
        .ok_or(Archive)?;
    let [event] = batch.events.as_slice() else {
        return Err(Archive);
    };
    if batch.source != completion.fence.deployment
        || batch.manifest.is_none()
        || event.event_id != completion.commit
        || event.invocation != completion.fence.invocation
        || event.epoch != completion.fence.epoch
        || event.outcome_digest != completion.outcome
        || !event.succeeded
        || archive
            .read_batch_references(&batch)
            .map_err(|_| Archive)?
            .is_none()
    {
        return Err(Archive);
    }
    let observed = observe(
        source,
        ORIGINAL.pin,
        &Checkpoint::default(),
        ORIGINAL.after,
        ORIGINAL.through,
    )
    .map_err(Source)?;
    let bytes = observed.rows.as_deref().ok_or(WrongVersion)?.as_bytes();
    if observed.capture != accepted.capture
        || output.artifact.byte_count() != bytes.len() as u64
        || output.artifact.blob_digest() != blob_digest(bytes)
    {
        return Err(WrongVersion);
    }
    Ok(output.clone())
}

#[test]
fn observed_sample_freshness_reopens_exact_historical_input_without_issuing_hold() {
    let scratch = Scratch::new("observed-sample-freshness");
    let root = scratch.path();
    let db = root.join("native.sqlite");
    let cas_dir = root.join("cas");
    let archive_dir = root.join("archive");
    let live_dir = root.join("live-source");
    for path in [&cas_dir, &archive_dir, &live_dir] {
        fs::DirBuilder::new().mode(0o700).create(path).unwrap();
    }
    let cas = LocalArtifacts::initialize(&cas_dir, WS).unwrap();
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let source = live_dir.join("source.json");
    let held = root.join("retained-source-export");
    let held_source = held.join("source.json");
    let mut writer = SqliteTaskStore::initialize_freshness_fixture(&db, WS).unwrap();
    let worker = writer.register_worker("sample-reader").unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!(
            "asset_coordinate:{}",
            blob_digest(b"ordinary-order-landing")
        ),
        binding: format!("asset_binding:{}", blob_digest(READER)),
        asset: "ordinary-order-landing".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let accept = |writer: &mut SqliteTaskStore, name: &str, snapshot: Snapshot| {
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&source)
            .unwrap()
            .write_all(snapshot.bytes)
            .unwrap();
        let head = writer.checkpoint(STREAM).unwrap();
        let id = InvocationId {
            run: "sample-freshness".into(),
            revision: "v1".into(),
            task: name.into(),
        };
        let invocation = Invocation {
            inputs: input_pin(&id, &head, snapshot.after, snapshot.through, snapshot.pin),
            id,
            definition: blob_digest(READER),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        writer
            .submit_capture_batch(&invocation, &contract, STREAM, head.revision)
            .unwrap();
        let admission = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admission.invocation, invocation);
        let observed = observe(
            &source,
            snapshot.pin,
            &head,
            snapshot.after,
            snapshot.through,
        )
        .unwrap();
        assert_eq!(observed.snapshot_pin, snapshot.pin);
        assert_eq!(observed.capture.schema, schema(&observed.columns));
        let bytes = observed.rows.as_deref().unwrap().as_bytes();
        let artifact = cas.install(bytes, LIMIT, deadline()).unwrap();
        let bundle = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate.clone(),
                    binding: slot.binding.clone(),
                    coverage: Coverage::Materialized(artifact),
                }],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            fence: admission.fence,
            commit: name.into(),
            status: OutcomeStatus::Succeeded,
            outcome: observed
                .capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .unwrap(),
        };
        let output = NativeMaterialization::from_accepted_bundle(name, &bundle).remove(0);
        assert_eq!(
            cas.read_verified(&output.artifact, LIMIT, deadline())
                .unwrap(),
            bytes
        );
        let _discarded_reply = writer
            .complete_local_capture_batch(
                &completion,
                &bundle,
                &observed.capture,
                &cas,
                LIMIT,
                deadline(),
            )
            .unwrap();
        // Keep the original request, not the completion reply.
        (completion, output)
    };
    let (original, output) = accept(&mut writer, "observed-original", ORIGINAL);
    // Retain a bounded byte copy under the existing no-replace publisher.
    // This operator-owned fixture does not mint an authorized prefix hold.
    let observed_bytes = Root::open(&live_dir, false)
        .unwrap()
        .read("source.json", LIMIT as usize)
        .unwrap()
        .unwrap();
    assert_eq!(blob_digest(&observed_bytes), ORIGINAL.pin);
    directory(&held, &live_dir, 1, |stage| {
        stage.write("source.json", &observed_bytes)
    })
    .unwrap();
    let batch = writer.reserve_history(1).unwrap().unwrap();
    assert_eq!(batch.events[0].event_id, original.commit);
    writer
        .acknowledge_history(&archive.publish(&batch).unwrap())
        .unwrap();
    let acknowledged: OutcomeBatch = writer.history_batch(&batch.batch_id).unwrap().unwrap();
    let pins = archive
        .read_batch_references(&acknowledged)
        .unwrap()
        .unwrap();
    let subject = output.check_subject();
    let reader = SqliteTaskStore::open_freshness_fixture(&db, true).unwrap();
    assert_eq!(
        historical_input(
            &reader,
            &archive,
            &batch.batch_id,
            &original,
            &subject,
            &held_source
        ),
        Ok(output.clone())
    );
    drop(reader);

    let (correction, later) = accept(&mut writer, "observed-correction", CORRECTION);
    assert_eq!(later.coordinate, output.coordinate);
    assert_eq!(later.binding, output.binding);
    let later_subject = later.check_subject();
    assert_ne!(later_subject, subject);
    assert_ne!(later.artifact, output.artifact);
    let head = writer.checkpoint(STREAM).unwrap();
    drop(writer);
    drop(archive);
    fs::remove_file(&source).unwrap();
    fs::remove_dir_all(&cas_dir).unwrap();
    assert!(
        cas.read_verified(&output.artifact, LIMIT, deadline())
            .is_err()
    );

    let reader = SqliteTaskStore::open_freshness_fixture(&db, true).unwrap();
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let read = |receipt, subject, source| {
        historical_input(&reader, &archive, &batch.batch_id, receipt, subject, source)
    };
    assert_eq!(read(&original, &subject, &held_source), Ok(output.clone()));
    assert_eq!(
        read(&correction, &later_subject, &held_source),
        Err(HistoricalRefusal::WrongVersion)
    );
    assert_eq!(
        read(&original, &later_subject, &held_source),
        Err(HistoricalRefusal::WrongVersion)
    );

    // Receipt and ACK cannot replace the exact original retained source.
    let offline = root.join("retained-source-offline");
    fs::rename(&held, &offline).unwrap();
    assert_eq!(
        read(&original, &subject, &held_source),
        Err(HistoricalRefusal::Source(Refusal::Read(
            std::io::ErrorKind::NotFound
        )))
    );
    fs::create_dir(&held).unwrap();
    fs::write(&held_source, CORRECTION.bytes).unwrap();
    assert_eq!(
        read(&original, &subject, &held_source),
        Err(HistoricalRefusal::Source(Refusal::SnapshotSubstitution))
    );
    fs::remove_dir_all(&held).unwrap(); // remove the substituted fixture, not the original
    fs::rename(&offline, &held).unwrap();
    let parquet = archive_dir.join(&pins.parquet.path);
    let offline_parquet = root.join("offline-history.parquet");
    fs::rename(&parquet, &offline_parquet).unwrap();
    assert_eq!(
        read(&original, &subject, &held_source),
        Err(HistoricalRefusal::Archive)
    );
    fs::rename(&offline_parquet, &parquet).unwrap();
    assert_eq!(read(&original, &subject, &held_source), Ok(output));
    assert_eq!(
        reader.lookup(&original.commit).unwrap().unwrap().completion,
        original
    );
    assert!(reader.lookup_freshness(&original.commit).unwrap().is_none());
    assert_eq!(reader.checkpoint(STREAM).unwrap(), head);
    assert_eq!(
        archive.read_batch_references(&acknowledged).unwrap(),
        Some(pins)
    );
}
