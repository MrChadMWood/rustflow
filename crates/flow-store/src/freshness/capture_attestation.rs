//! One timestamped capture source, under the same trusted local fixture UID
//! as the format-76 custody test. Not a source registry or native attachment.
use super::*;
use crate::{path::Root, protected_publication::directory::directory};
use flow_model::native_task::{Checkpoint, EmptyCapture};
use std::{io::Write, os::unix::fs::OpenOptionsExt};

const STREAM: &str = "timestamped-sample-orders-v1";
const READER: &[u8] = b"fixture-timestamped-source-reader-v1";
const ATTESTATION: &str = "fixture-owner-event-time-prefix-unix-seconds-v1";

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

struct Original<'a> {
    cut: i64,
    completion: &'a Completion,
    subject: &'a CheckSubject,
}

impl Original<'_> {
    fn assess(
        &self,
        reader: &SqliteTaskStore,
        source: Held<'_>,
        policy: Held<'_>,
    ) -> Result<Value> {
        let attestation: Attestation = decode(&source.read("prefix.json", source.pin)?)?;
        let policy: Policy = decode(&policy.read("policy.json", policy.pin)?)?;
        // This one proof is for the first nonempty window (0, 1] only.
        if self.cut != 1 || attestation.cut != self.cut || attestation.kind != ATTESTATION {
            return Err(NOT_BOUND);
        }
        let page = reader
            .capture_batches(STREAM, self.cut, 0, 1)
            .map_err(|_| NOT_BOUND)?;
        let [batch] = page.batches.as_slice() else {
            return Err(NOT_BOUND);
        };
        let [output] = batch.materializations.as_slice() else {
            return Err(NOT_BOUND);
        };
        if page.cut_revision != self.cut
            || batch.commit != self.completion.commit
            || output.check_subject() != *self.subject
            || reader
                .lookup(&batch.commit)
                .map_err(|_| NOT_BOUND)?
                .is_none_or(|receipt| receipt.completion != *self.completion)
        {
            return Err(NOT_BOUND);
        }
        policy.check_target(self.completion, output)?;
        let snapshot: Snapshot = decode(&source.read("snapshot.json", &attestation.snapshot)?)?;
        let (capture, rows) = snapshot.observe(&attestation.snapshot, &Checkpoint::default())?;
        if batch.capture != capture
            || self.completion.fence.invocation.revision != capture.window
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

    fn custody(&self, reader: &SqliteTaskStore) -> Result<custody::Disposition> {
        if reader.deployment() != &self.completion.fence.deployment {
            return Err(NOT_BOUND);
        }
        // Same missing-attachment rule as reconcile_native. Any present
        // attachment would need authentication of these particular operands,
        // which the workspace-only format-76 preparation cannot provide.
        match reader
            .lookup_freshness(&self.completion.commit)
            .map_err(|_| NOT_BOUND)?
        {
            None => Ok(custody::Disposition::Retain),
            Some(_) => Err(NOT_BOUND),
        }
    }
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
    let accept = |writer: &mut SqliteTaskStore, pin: &str, task: &str| {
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
        // A standalone format-76 attachment requires the bare bundle digest.
        // Substituting it here would no longer be this capture's completion.
        assert_ne!(completion.outcome, bundle.outcome_digest());
        let output =
            NativeMaterialization::from_accepted_bundle(&completion.commit, &bundle).remove(0);
        writer
            .complete_local_capture_batch(
                &completion,
                &bundle,
                &capture,
                &cas,
                LIMIT as u64,
                deadline(),
            )
            .unwrap(); // retain the submitted identity, not the reply
        (completion, output)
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

    let (completion, output) = accept(&mut writer, &policy.snapshot, "first");
    let subject = output.check_subject();
    let original = Original {
        cut: 1,
        completion: &completion,
        subject: &subject,
    };
    assert_eq!(
        original.assess(&read(), source, held_policy),
        Ok(expected.clone())
    );
    assert_eq!(original.custody(&read()), Ok(custody::Disposition::Retain));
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
    let (later, later_output) = accept(&mut writer, &later_pin, "second");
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
    assert_eq!(original.assess(&reader, source, held_policy), Ok(expected));
    assert_eq!(original.custody(&reader), Ok(custody::Disposition::Retain));

    let wrong_cut = Original { cut: 2, ..original };
    let later_subject = later_output.check_subject();
    let wrong_version = Original {
        completion: &later,
        subject: &later_subject,
        ..original
    };
    let crossed_subject = Original {
        subject: &later_subject,
        ..original
    };
    for wrong in [wrong_cut, wrong_version, crossed_subject] {
        assert_eq!(wrong.assess(&reader, source, held_policy), Err(NOT_BOUND));
    }
    let wrong_policy = policy_owner.join("wrong-revision");
    let mut revised = policy;
    revised.producer.revision = later.fence.invocation.revision;
    let bytes = encode(&revised).unwrap();
    directory(&wrong_policy, &policy_dir, 1, |stage| {
        stage.write("policy.json", &bytes)
    })
    .unwrap();
    // Even an independently supplied pin cannot make the wrong revision fit.
    assert_eq!(
        original.assess(
            &reader,
            source,
            Held {
                root: &wrong_policy,
                pin: &blob_digest(&bytes)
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
    assert_eq!(
        original.assess(
            &reader,
            Held {
                root: &sequence_only,
                pin: &attestation.snapshot
            },
            held_policy
        ),
        Err(INVALID)
    );
    assert_eq!(
        original.assess(
            &reader,
            Held {
                pin: &attestation.snapshot,
                ..source
            },
            held_policy
        ),
        Err(NOT_BOUND)
    );
    assert_eq!(
        original.assess(
            &reader,
            source,
            Held {
                pin: &prefix_pin,
                ..held_policy
            }
        ),
        Err(NOT_BOUND)
    );
    // ACK cannot replace either original hold or turn loss into release.
    for hold in [&original_hold, &policy_dir] {
        let offline = root.join("temporarily-offline");
        fs::rename(hold, &offline).unwrap();
        assert!(original.assess(&reader, source, held_policy).is_err());
        assert_eq!(original.custody(&reader), Ok(custody::Disposition::Retain));
        fs::rename(&offline, hold).unwrap();
    }
    assert_eq!(
        original.assess(&reader, source, held_policy).unwrap()["status"],
        "FRESH"
    );
    println!(
        "source={STREAM} cut=1 window={} commit={} version={} event_at={event_at} observed_at={observed_at} required_before={required_before} evaluated_at={evaluated_at} policy={policy_pin} prefix={prefix_pin}; archive ACK retained both holds; no native attachment",
        completion.fence.invocation.revision, completion.commit, subject.materialization_id,
    );
    if std::env::var_os("FRESHNESS_KEEP_CAPTURE_ATTESTATION").is_some() {
        scratch.retain();
    }
}
