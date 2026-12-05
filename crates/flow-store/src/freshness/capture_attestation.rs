//! One timestamped capture source, under the same trusted local fixture UID
//! as the format-76 custody test. Not a public source or policy registry.
use super::*;
use crate::{path::Root, protected_publication::directory::directory};
use flow_model::native_task::{Checkpoint, EmptyCapture, Rejection};
use std::{io::Write, os::unix::fs::OpenOptionsExt};

const STREAM: &str = "timestamped-sample-orders-v1";
const READER: &[u8] = b"fixture-timestamped-source-reader-v1";
const ATTESTATION: &str = "fixture-owner-event-time-prefix-unix-seconds-v1";
const CAPTURE_REFERENCE: &str = "rustflow.native-capture-source-evidence.v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    seq: u64,
    order: String,
    event_at: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    stream: String,
    sealed_through: u64,
    row: Row,
}

// Strictly separate from the sequence seal and the landing rows. The issuance
// path knows that its small append-only source is closed through an event-time
// boundary. Readers cannot derive that fact from any timestamp in the export.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Attestation {
    kind: String,
    coordinate: String,
    snapshot: String,
    cut: i64,
    observed_at: u64,
    complete_before: u64,
}

fn cursor(seq: u64) -> String {
    blob_digest(format!("{STREAM}\0{seq}").as_bytes())
}

impl Snapshot {
    fn observe(&self, pin: &str, head: &Checkpoint) -> Result<(EmptyCapture, Vec<u8>)> {
        let through =
            u64::try_from(head.revision.checked_add(1).ok_or(INVALID)?).map_err(|_| INVALID)?;
        if through == 0
            || self.stream != STREAM
            || self.sealed_through != through
            || self.row.seq != through
            || head.cursor != (through > 1).then(|| cursor(through - 1))
        {
            return Err(NOT_BOUND);
        }
        Ok((
            EmptyCapture {
                source: STREAM.into(),
                expected_revision: head.revision,
                next_cursor: cursor(through),
                // This exact window includes the entire timestamped export.
                window: blob_digest(&encode(&(READER, STREAM, through - 1, through, pin))?),
                schema: blob_digest(&encode(&[
                    ["seq", "uint64"],
                    ["order", "string"],
                    ["event_at", "unix_seconds"],
                ])?),
            },
            encode(&[&self.row])?,
        ))
    }
}

// Bounded, independently pinned roots, provisioned by the two fixture
// authorities. The parser is not an issuer; neither digest comes from a task
// result, the other owner, mutable source head, or the archive.
#[derive(Clone, Copy)]
struct Held<'a> {
    root: &'a Path,
    pin: &'a str,
}

impl Held<'_> {
    fn read(&self, name: &str, pin: &str) -> Result<Vec<u8>> {
        let bytes = Root::open(self.root, false)?
            .read(name, LIMIT)?
            .ok_or(MISSING)?;
        if blob_digest(&bytes) != pin {
            return Err(NOT_BOUND);
        }
        Ok(bytes)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CaptureReference {
    format: String,
    pub(super) accepted: Completion,
    #[serde(with = "CaptureWindow")]
    pub(super) capture: EmptyCapture,
    coordinate: String,
    binding: String,
    subject: CheckSubject,
    attestation_digest: String,
    policy_digest: String,
}

// Keep this encoding private rather than giving the native command a new wire form.
#[derive(Serialize, Deserialize)]
#[serde(remote = "EmptyCapture", deny_unknown_fields)]
struct CaptureWindow {
    source: String,
    expected_revision: i64,
    next_cursor: String,
    window: String,
    schema: String,
}

impl CaptureReference {
    pub(super) fn validate(&self) -> Result<()> {
        if self.format != CAPTURE_REFERENCE
            || self.capture.source != STREAM
            || self.capture.revision() != Some(1)
            || !valid_digest(&self.attestation_digest)
            || !valid_digest(&self.policy_digest)
        {
            return Err(INVALID);
        }
        self.subject.validate()
    }

    pub(super) fn check_target(
        &self,
        completion: &Completion,
        output: &NativeMaterialization,
        capture: &EmptyCapture,
    ) -> Result<()> {
        if self.accepted != *completion
            || completion.status != OutcomeStatus::Succeeded
            || output.commit != completion.commit
            || self.capture != *capture
            || self.coordinate != output.coordinate
            || self.binding != output.binding
            || self.subject != output.check_subject()
            || completion.fence.invocation.revision != capture.window
        {
            return Err(NOT_BOUND);
        }
        Ok(())
    }

    fn assess(
        &self,
        output: &NativeMaterialization,
        source: Held<'_>,
        policy: Held<'_>,
    ) -> Result<Value> {
        self.validate()?;
        self.check_target(&self.accepted, output, &self.capture)?;
        if self.attestation_digest != source.pin || self.policy_digest != policy.pin {
            return Err(NOT_BOUND);
        }
        let attestation: Attestation = decode(&source.read("prefix.json", source.pin)?)?;
        let policy: Policy = decode(&policy.read("policy.json", policy.pin)?)?;
        if self.capture.revision() != Some(attestation.cut) || attestation.kind != ATTESTATION {
            return Err(NOT_BOUND);
        }
        policy.check_target(&self.accepted, output)?;
        let snapshot: Snapshot = decode(&source.read("snapshot.json", &attestation.snapshot)?)?;
        let (capture, rows) = snapshot.observe(&attestation.snapshot, &Checkpoint::default())?;
        if self.capture != capture
            || output.artifact.blob_digest() != blob_digest(&rows)
            || output.artifact.byte_count() != rows.len() as u64
            || snapshot.row.event_at >= attestation.complete_before
        {
            return Err(NOT_BOUND);
        }
        policy.evaluate(Claim {
            snapshot: &attestation.snapshot,
            coordinate: &attestation.coordinate,
            observed_at: attestation.observed_at,
            complete_before: attestation.complete_before,
        })
    }

    fn prepare(
        &self,
        output: &NativeMaterialization,
        source: Held<'_>,
        policy: Held<'_>,
    ) -> Result<Prepared> {
        self.assess(output, source, policy)?;
        Ok(Prepared(Attachment::parse(encode(self)?)?))
    }
}

/// Resolve from the stable original key and independently provisioned holds,
/// not from a possibly lost reply. Transfer is not release of either hold.
fn recover(
    reader: &SqliteTaskStore,
    deployment: &Deployment,
    commit: &str,
    source: Held<'_>,
    policy: Held<'_>,
) -> Result<(custody::Disposition, Option<Value>)> {
    if reader.deployment() != deployment {
        return Err(NOT_BOUND);
    }
    let Some(accepted) = reader.lookup_freshness(commit).map_err(|_| NOT_BOUND)? else {
        return Ok((custody::Disposition::Retain, None));
    };
    if accepted.receipt.completion.fence.deployment != *deployment {
        return Err(NOT_BOUND);
    }
    let reference = accepted.attachment.capture_reference().ok_or(NOT_BOUND)?;
    let assessment = reference.assess(&accepted.output, source, policy)?;
    Ok((custody::Disposition::Transfer, Some(assessment)))
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[test]
fn owner_attested_capture_keeps_original_event_time_cut_and_custody() {
    let scratch = Scratch::new("capture-event-time-attestation");
    let root = scratch.path();
    let mkdir = |name| {
        let path = root.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    };
    let source_owner = mkdir("source-owner");
    let policy_owner = mkdir("policy-owner");
    Root::open(root, false).unwrap().sync().unwrap();
    // As in the format-76 workspace hold fixture, persist the roots as
    // well as the publications within them. Scratch's parent may be /tmp,
    // so sync it with a directory descriptor rather than Root.
    fs::File::open(root.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
    let live = mkdir("live");
    let live_file = live.join("source.json");
    let cas_dir = mkdir("cas");
    let cas = LocalArtifacts::initialize(&cas_dir, WS).unwrap();
    let archive_dir = mkdir("archive");
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let db = root.join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize_freshness_fixture(&db, WS).unwrap();
    let worker = writer.register_worker("timestamped-source-reader").unwrap();
    let deployment = writer.deployment().clone();
    let slot = EmptyOutputSlot {
        asset: "timestamped-orders".into(),
        coordinate: format!("asset_coordinate:{}", blob_digest(STREAM.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(READER)),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let read = || SqliteTaskStore::open_freshness_fixture(&db, true).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let propose = |writer: &mut SqliteTaskStore, pin: &str, task: &str| {
        let snapshot: Snapshot =
            decode(&Held { root: &live, pin }.read("source.json", pin).unwrap()).unwrap();
        let head = writer.checkpoint(STREAM).unwrap();
        let (capture, rows) = snapshot.observe(pin, &head).unwrap();
        let invocation = Invocation {
            id: InvocationId {
                run: "timestamped-capture".into(),
                revision: capture.window.clone(), // fixture commitment, not native revision semantics
                task: task.into(),
            },
            definition: blob_digest(READER),
            inputs: capture.window.clone(),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        writer
            .submit_capture_batch(&invocation, &contract, STREAM, head.revision)
            .unwrap();
        let admitted = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admitted.invocation, invocation);
        let artifact = cas
            .install(rows.as_slice(), LIMIT as u64, deadline())
            .unwrap();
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
            fence: admitted.fence,
            commit: task.into(),
            status: OutcomeStatus::Succeeded,
            outcome: capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .unwrap(),
        };
        assert_ne!(completion.outcome, bundle.outcome_digest());
        (completion, bundle, capture)
    };
    let append = |seq, order: &str| {
        let event_at = now();
        let snapshot = Snapshot {
            stream: STREAM.into(),
            sealed_through: seq,
            row: Row {
                seq,
                order: order.into(),
                event_at,
            },
        };
        let bytes = encode(&snapshot).unwrap();
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&live_file)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
        (event_at, blob_digest(&bytes))
    };
    // Choose the policy's horizon before reading any event or attestation.
    let required_before = now() + 2;
    let expires_at = required_before + 60;
    let (event_at, snapshot_pin) = append(1, "fresh-A");
    assert!(event_at < required_before);
    std::thread::sleep(Duration::from_secs(2));
    let observed_at = now();
    assert!(observed_at >= required_before);
    let original_hold = source_owner.join("original");
    let attestation = Attestation {
        kind: ATTESTATION.into(),
        coordinate: slot.coordinate.clone(),
        snapshot: snapshot_pin.clone(),
        cut: 1,
        observed_at,
        complete_before: observed_at, // explicit closure by the authority, not derived from seq
    };
    let statement = encode(&attestation).unwrap();
    let prefix_pin = blob_digest(&statement);
    let snapshot = Held {
        root: &live,
        pin: &snapshot_pin,
    }
    .read("source.json", &snapshot_pin)
    .unwrap();
    directory(&original_hold, &live, 2, |stage| {
        stage.write("snapshot.json", &snapshot)?;
        stage.write("prefix.json", &statement)
    })
    .unwrap();
    let source = Held {
        root: &original_hold,
        pin: &prefix_pin,
    };

    // Policy owner binds the selected planned input and time window; it does
    // not read prefix.json or copy the attested complete-before.
    let planned: Snapshot = decode(&snapshot).unwrap();
    let (plan, _) = planned
        .observe(&snapshot_pin, &Checkpoint::default())
        .unwrap();
    let evaluated_at = now();
    let policy = Policy {
        format: POLICY.into(),
        deployment,
        producer: InvocationId {
            run: "timestamped-capture".into(),
            revision: plan.window,
            task: "first".into(),
        },
        coordinate: slot.coordinate.clone(),
        binding: slot.binding.clone(),
        snapshot: snapshot_pin,
        observed_at,
        required_before,
        expires_at,
        evaluated_at,
    };
    let policy_dir = policy_owner.join("original");
    let policy_bytes = encode(&policy).unwrap();
    let policy_pin = blob_digest(&policy_bytes);
    directory(&policy_dir, &live, 1, |stage| {
        stage.write("policy.json", &policy_bytes)
    })
    .unwrap();
    let held_policy = Held {
        root: &policy_dir,
        pin: &policy_pin,
    };
    let expected = object!({"status":"FRESH","reaches_horizon":true});

    let (completion, bundle, capture) = propose(&mut writer, &policy.snapshot, "first");
    let output = NativeMaterialization::from_accepted_bundle(&completion.commit, &bundle).remove(0);
    let subject = output.check_subject();
    let original = CaptureReference {
        format: CAPTURE_REFERENCE.into(),
        accepted: completion.clone(),
        capture: capture.clone(),
        coordinate: output.coordinate.clone(),
        binding: output.binding.clone(),
        subject: subject.clone(),
        attestation_digest: prefix_pin.clone(),
        policy_digest: policy_pin.clone(),
    };
    let reopen = |reader: &SqliteTaskStore| {
        recover(reader, &policy.deployment, "first", source, held_policy)
    };
    let prepared = original.prepare(&output, source, held_policy).unwrap();
    let commitment = prepared.attachment().commitment().to_owned();
    let complete = |writer: &mut SqliteTaskStore, cmd: &Completion, evidence: &Prepared| {
        writer.complete_freshness(cmd, &bundle, evidence, &cas, LIMIT as u64, deadline())
    };
    assert_eq!(reopen(&read()), Ok((custody::Disposition::Retain, None)));
    assert!(matches!(
        writer.replay_freshness(&completion, &bundle, prepared.attachment()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_capture = capture.clone();
    wrong_capture.schema = blob_digest(b"another schema");
    let wrong = CaptureReference {
        capture: wrong_capture,
        ..original.clone()
    };
    assert!(matches!(
        wrong.prepare(&output, source, held_policy),
        Err(NOT_BOUND)
    ));
    let mut wrong_completion = completion.clone();
    wrong_completion.outcome = bundle.outcome_digest();
    assert!(matches!(
        complete(&mut writer, &wrong_completion, &prepared),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut wrong_completion = completion.clone();
    wrong_completion.fence.worker_incarnation = writer.register_worker("other-reader").unwrap();
    let wrong = CaptureReference {
        accepted: wrong_completion.clone(),
        ..original.clone()
    };
    // Even valid operand custody bound to the wrong fence cannot accept.
    let wrong_prepared = wrong.prepare(&output, source, held_policy).unwrap();
    assert!(matches!(
        complete(&mut writer, &wrong_completion, &wrong_prepared),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    writer.inject_freshness_rollback().unwrap();
    assert!(matches!(
        complete(&mut writer, &completion, &prepared),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(ref message))))
            if message == "freshness fixture: after accepted insert"
    ));
    drop(writer);
    let reader = read();
    assert!(reader.lookup(&completion.commit).unwrap().is_none());
    assert!(
        reader
            .lookup_freshness(&completion.commit)
            .unwrap()
            .is_none()
    );
    assert_eq!(reader.checkpoint(STREAM).unwrap(), Checkpoint::default());
    assert!(reader.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(reopen(&reader), Ok((custody::Disposition::Retain, None)));
    drop(reader);
    let mut writer = SqliteTaskStore::open_freshness_fixture(&db, false).unwrap();
    assert!(writer.reserve_history(1).unwrap().is_none());
    writer.renew(&completion.fence, 60_000).unwrap();
    // Withhold the entire completion reply, not just its attachment fields.
    drop(complete(&mut writer, &completion, &prepared).unwrap());
    drop(prepared);
    drop(writer);
    let reader = read();
    let accepted = reader.lookup_freshness("first").unwrap().unwrap();
    assert_eq!(accepted.receipt.completion, completion);
    assert_eq!(accepted.output, output);
    assert_eq!(accepted.attachment.commitment(), commitment);
    assert_eq!(
        reader.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 1,
            cursor: Some(capture.next_cursor.clone())
        }
    );
    assert_eq!(
        reopen(&reader),
        Ok((custody::Disposition::Transfer, Some(expected.clone())))
    );
    drop(reader);
    let mut writer = SqliteTaskStore::open_freshness_fixture(&db, false).unwrap();
    assert!(matches!(
        writer.renew(&completion.fence, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        writer.complete_local_capture_batch(
            &completion,
            &bundle,
            &capture,
            &cas,
            LIMIT as u64,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let batch = writer.reserve_history(1).unwrap().unwrap();
    let [event] = batch.events.as_slice() else {
        panic!("expected the single original outcome");
    };
    assert_eq!(batch.source, completion.fence.deployment);
    assert_eq!(event.event_id, completion.commit);
    assert_eq!(event.invocation, completion.fence.invocation);
    assert_eq!(event.epoch, completion.fence.epoch);
    assert_eq!(event.outcome_digest, completion.outcome);
    assert!(event.succeeded);
    writer
        .acknowledge_history(&archive.publish(&batch).unwrap())
        .unwrap();

    // A later revision uses the same asset coordinate, but has a distinct
    // capture window and materialization version.
    let (later_at, later_pin) = append(2, "fresh-B");
    assert!(later_at >= attestation.complete_before);
    let (later, later_bundle, later_capture) = propose(&mut writer, &later_pin, "second");
    let later_receipt = writer
        .complete_local_capture_batch(
            &later,
            &later_bundle,
            &later_capture,
            &cas,
            LIMIT as u64,
            deadline(),
        )
        .unwrap();
    assert_eq!(later_receipt.completion, later);
    let later_output =
        NativeMaterialization::from_accepted_bundle(&later.commit, &later_bundle).remove(0);
    assert_eq!(output.coordinate, later_output.coordinate);
    assert_ne!(subject, later_output.check_subject());
    drop(writer);
    drop(archive);
    drop(cas);
    fs::remove_dir_all(&live).unwrap();
    fs::remove_dir_all(&cas_dir).unwrap();
    let reader = read();
    assert_eq!(reader.checkpoint(STREAM).unwrap().revision, 2);
    let acknowledged = reader.history_batch(&batch.batch_id).unwrap().unwrap();
    assert_eq!(acknowledged.events, batch.events);
    assert!(acknowledged.manifest.is_some());
    assert!(
        HistoryArchive::open(&archive_dir)
            .unwrap()
            .read_batch_references(&acknowledged)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        reopen(&reader),
        Ok((custody::Disposition::Transfer, Some(expected.clone())))
    );
    assert_eq!(
        recover(&reader, &policy.deployment, "second", source, held_policy),
        Ok((custody::Disposition::Retain, None))
    );
    let page = reader.capture_batches(STREAM, 1, 0, 1).unwrap();
    assert_eq!(page.cut_revision, 1);
    let [batch] = page.batches.as_slice() else {
        panic!("expected original batch")
    };
    assert_eq!(batch.commit, completion.commit);
    assert_eq!(batch.capture, capture);
    assert_eq!(batch.materializations, std::slice::from_ref(&output));
    assert_eq!(
        original.assess(&later_output, source, held_policy),
        Err(NOT_BOUND)
    );
    assert_eq!(
        original.check_target(&later, &output, &capture),
        Err(NOT_BOUND)
    );
    assert_eq!(
        original.check_target(&completion, &output, &later_capture),
        Err(NOT_BOUND)
    );
    let wrong_policy = policy_owner.join("wrong-revision");
    let mut revised: Policy = decode(&policy_bytes).unwrap();
    revised.producer.revision = later.fence.invocation.revision.clone();
    let bytes = encode(&revised).unwrap();
    directory(&wrong_policy, &policy_dir, 1, |stage| {
        stage.write("policy.json", &bytes)
    })
    .unwrap();
    // Even a platform-supplied pin cannot make the wrong revision fit.
    let wrong_policy_pin = blob_digest(&bytes);
    let wrong_reference = CaptureReference {
        policy_digest: wrong_policy_pin.clone(),
        ..original.clone()
    };
    assert_eq!(
        wrong_reference.assess(
            &output,
            source,
            Held {
                root: &wrong_policy,
                pin: &wrong_policy_pin
            }
        ),
        Err(NOT_BOUND)
    );

    // The content-addressed sequence seal itself is not an attestation.
    let sequence_only = source_owner.join("sequence-only");
    directory(&sequence_only, &original_hold, 1, |stage| {
        stage.write("prefix.json", &snapshot)
    })
    .unwrap();
    let sequence_reference = CaptureReference {
        attestation_digest: attestation.snapshot.clone(),
        ..original.clone()
    };
    assert_eq!(
        sequence_reference.assess(
            &output,
            Held {
                root: &sequence_only,
                pin: &attestation.snapshot
            },
            held_policy
        ),
        Err(INVALID)
    );
    assert_eq!(
        recover(
            &reader,
            &policy.deployment,
            "first",
            Held {
                pin: &attestation.snapshot,
                ..source
            },
            held_policy
        ),
        Err(NOT_BOUND)
    );
    assert_eq!(
        recover(
            &reader,
            &policy.deployment,
            "first",
            source,
            Held {
                pin: &prefix_pin,
                ..held_policy
            }
        ),
        Err(NOT_BOUND)
    );
    // A distinct authenticated policy remains a different attachment, even
    // if the completion, checkpoint and output are unchanged.
    let alternate_policy = policy_owner.join("alternate");
    let mut revised: Policy = decode(&policy_bytes).unwrap();
    revised.evaluated_at = revised.expires_at;
    let bytes = encode(&revised).unwrap();
    directory(&alternate_policy, &policy_dir, 1, |stage| {
        stage.write("policy.json", &bytes)
    })
    .unwrap();
    let pin = blob_digest(&bytes);
    let alternative = CaptureReference {
        policy_digest: pin.clone(),
        ..original.clone()
    };
    let alternative = alternative
        .prepare(
            &output,
            source,
            Held {
                root: &alternate_policy,
                pin: &pin,
            },
        )
        .unwrap();
    let mut writer = SqliteTaskStore::open_freshness_fixture(&db, false).unwrap();
    assert!(matches!(
        writer.replay_freshness(&completion, &bundle, alternative.attachment()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    // ACK cannot replace either hold or turn loss into release. Metadata
    // replay requires no CAS or owner operands, but grants no custody.
    for hold in [&original_hold, &policy_dir] {
        let offline = root.join("temporarily-offline");
        fs::rename(hold, &offline).unwrap();
        assert!(reopen(&reader).is_err());
        let replay = writer
            .replay_freshness(&completion, &bundle, &accepted.attachment)
            .unwrap();
        assert_eq!(replay.receipt, accepted.receipt);
        assert_eq!(replay.commitment, commitment);
        fs::rename(&offline, hold).unwrap();
    }
    assert_eq!(
        reopen(&reader),
        Ok((custody::Disposition::Transfer, Some(expected)))
    );
    assert_eq!(reader.pending_outcomes(3).unwrap(), ["first", "second"]);
    println!(
        "source={STREAM} cut=1 window={} commit={} version={} event_at={event_at} observed_at={observed_at} required_before={required_before} evaluated_at={evaluated_at} policy={policy_pin} prefix={prefix_pin} closure={commitment}; atomic attachment recovered; archive ACK retained both holds",
        completion.fence.invocation.revision, completion.commit, subject.materialization_id,
    );
    if std::env::var_os("FRESHNESS_KEEP_CAPTURE_ATTESTATION").is_some() {
        scratch.retain();
    }
}
