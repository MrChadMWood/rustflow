use std::{
    io::{Cursor, Write},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use flow_model::{
    Error as ArtifactError,
    artifact_ref::ArtifactRef,
    check::Verdict,
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Deployment, Invocation, InvocationId, LossPolicy, Rejection,
        TaskCommands,
    },
    protected_admission::StableKey,
    result_bundle::{
        AssetWriteScope, CheckSlot, CheckedOutputContract, Coverage, MaterializedOutputContract,
        OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle, ReturnValue,
        ScopedOutputSlot, late_reported_output_contract,
    },
};
use flow_store::artifact_verification::{
    InputAvailability, S3VersionRead, S3VersionReadError, S3VersionReader,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

#[path = "support/ordered_capture.rs"]
mod ordered_capture;
#[path = "support/replacement_worker.rs"]
mod replacement_worker;

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "native-fixture";
const CONTENT: &[u8] = b"exact prior version";

#[derive(Clone)]
struct Minio {
    endpoint: String,
    latest_instead: bool,
    deny: bool,
}

impl Minio {
    // Test transport only: fixed loopback address, fixture credentials and bounded responses.
    fn request(
        &self,
        method: &str,
        path: &str,
        data: Option<&[u8]>,
    ) -> Result<S3VersionRead<Cursor<Vec<u8>>>, S3VersionReadError> {
        let error = S3VersionReadError::Unverified;
        let mut curl = Command::new("curl");
        curl.args([
            "-q",
            "--silent",
            "--noproxy",
            "*",
            "--max-time",
            "5",
            "--max-filesize",
            "2048",
            "--http1.1",
            "--include",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--user",
            if self.deny {
                "fixture-unknown:fixture-password"
            } else {
                "fixture-user:fixture-password"
            },
            "--request",
            method,
        ]);
        if data.is_some() {
            curl.args(["--data-binary", "@-", "-H", "Content-Type: application/xml"]);
        }
        let mut child = curl
            .arg(format!("{}{path}", self.endpoint))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| error)?;
        if let Some(data) = data {
            child
                .stdin
                .take()
                .ok_or(error)?
                .write_all(data)
                .map_err(|_| error)?;
        }
        let response = child.wait_with_output().map_err(|_| error)?;
        if !response.status.success() {
            return Err(error);
        }
        let split = response
            .stdout
            .windows(4)
            .position(|s| s == b"\r\n\r\n")
            .ok_or(error)?;
        let headers = std::str::from_utf8(&response.stdout[..split]).map_err(|_| error)?;
        let status = headers
            .lines()
            .next()
            .and_then(|line| line.split_ascii_whitespace().nth(1))
            .ok_or(error)?;
        let body = &response.stdout[split + 4..];
        if status == "404"
            && method == "GET"
            && path.contains("?versionId=")
            && body
                .windows(b"<Code>NoSuchVersion</Code>".len())
                .any(|s| s == b"<Code>NoSuchVersion</Code>")
        {
            return Err(S3VersionReadError::MissingVersion);
        }
        if !matches!(status, "200" | "204") {
            return Err(error);
        }
        let version = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-version-id"))
            .map(|(_, value)| value.trim().to_owned());
        Ok(S3VersionRead {
            returned_version_id: version,
            body: Cursor::new(body.to_vec()),
        })
    }
}

impl S3VersionReader for Minio {
    type Body = Cursor<Vec<u8>>;
    fn workspace(&self) -> &str {
        WS
    }
    fn bucket(&self) -> &str {
        BUCKET
    }
    fn get_version(
        &self,
        key: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        // MinIO fixture uses UUIDs. This is not an AWS version-token URL encoder.
        assert!(version.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-'));
        let query = if self.latest_instead {
            String::new()
        } else {
            format!("?versionId={version}")
        };
        self.request("GET", &format!("/{BUCKET}/{key}{query}"), None)
    }
}

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

fn verify_consumption(
    admin: &mut Client,
    fresh: &mut PostgresTasks,
    worker: &str,
    selection: &flow_model::native_selection::CaptureSelectionRequest<'_>,
) {
    use flow_model::{
        native_consumption::{ConsumptionConfirmation, DestinationEvidence},
        native_task::OutcomeStatus,
        protected_admission::{StableKey, WriteScope, WriteSet},
    };
    let mut destination = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap();
    destination
        .dbname("native_fixture_destination")
        .connect_timeout(Duration::from_secs(5));
    let mut remote = destination.connect(NoTls).unwrap();
    remote.batch_execute("CREATE TABLE applied (operation text PRIMARY KEY, evidence text NOT NULL);
        CREATE TABLE target (id int PRIMARY KEY, value int NOT NULL); INSERT INTO target VALUES (1, 0)").unwrap();
    let backlog = fresh.plan_pending_capture_inputs(selection).unwrap();
    let first = &backlog.batches()[0].batch.materializations;
    let reversed = [first[1].id.clone(), first[0].id.clone()];
    let invalid = flow_model::native_selection::CaptureSelectionRequest {
        exact_inputs: Some(&reversed),
        ..*selection
    };
    assert!(fresh.plan_capture_inputs(&invalid).is_err());
    let picked = [first[0].id.clone()];
    let history_request = selection;
    let selection = &flow_model::native_selection::CaptureSelectionRequest {
        exact_inputs: Some(&picked),
        ..*selection
    };
    let plan = fresh.plan_capture_inputs(selection).unwrap();
    let ids: Vec<_> = plan
        .batches()
        .iter()
        .flat_map(|b| &b.batch.materializations)
        .map(|m| m.id.clone())
        .collect();
    let digest = blob_digest(b"fixture receipt");
    let evidence = DestinationEvidence {
        scope: plan.scope(),
        operation: "load",
        selection_digest: plan.digest(),
        receipt_digest: &digest,
        applied: &ids,
        changed_rows: 0,
    };
    let confirmed = ConsumptionConfirmation::for_selection(&plan, &evidence).unwrap();
    let verify = |confirmation: &ConsumptionConfirmation| {
        let err = |_| ArtifactError("FIXTURE_DESTINATION_UNCONFIRMED");
        let mut conn = destination.connect(NoTls).map_err(err)?;
        let saved: String = conn
            .query_one(
                "SELECT evidence FROM applied WHERE operation = $1",
                &[&confirmation.operation()],
            )
            .map_err(err)?
            .get(0);
        if saved != confirmation.canonical_json() {
            return Err(ArtifactError("FIXTURE_DESTINATION_MISMATCH"));
        }
        Ok(())
    };
    let key = |value| StableKey::new(value).unwrap();
    let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    let mut inv = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "confirm-load".into(),
        },
        definition: blob_digest(b"confirmation"),
        inputs: plan.digest().into(),
        output_contract: confirmed.contract_digest(),
        loss_policy: LossPolicy::Hold,
    };
    fresh
        .submit_consumption(&inv, selection, evidence.operation, &writes)
        .unwrap();
    let cmd = Completion {
        fence: fresh.claim(&inv.id, worker, 60_000).unwrap().unwrap().fence,
        commit: "load-confirmed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: confirmed.outcome_digest(),
    };
    assert!(matches!(
        fresh.complete(&cmd),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        fresh.complete_consumption(&cmd, selection, &evidence, verify),
        Err(Error::Selection(ArtifactError(
            "DESTINATION_CONFIRMATION_FAILED"
        )))
    ));
    let mut apply = remote.transaction().unwrap();
    assert_eq!(
        apply
            .execute(
                "UPDATE target SET value = 0 WHERE id = 1 AND value <> 0",
                &[]
            )
            .unwrap(),
        0
    );
    assert_eq!(
        apply
            .execute(
                "INSERT INTO applied VALUES ($1,$2) ON CONFLICT DO NOTHING",
                &[&evidence.operation, &confirmed.canonical_json()]
            )
            .unwrap(),
        1
    );
    apply.commit().unwrap();
    assert_eq!(
        remote
            .execute(
                "INSERT INTO applied VALUES ($1,$2) ON CONFLICT DO NOTHING",
                &[&evidence.operation, &confirmed.canonical_json()]
            )
            .unwrap(),
        0
    );
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_fail_consumption() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture commit failure' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_fail_consumption AFTER INSERT ON flow_native_v1.consumed_input
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_fail_consumption();").unwrap();
    let Err(Error::Database(error)) =
        fresh.complete_consumption(&cmd, selection, &evidence, verify)
    else {
        panic!("expected deferred commit failure");
    };
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::CHECK_VIOLATION)
    );
    assert!(fresh.lookup(&cmd.commit).unwrap().is_none());
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
    assert!(
        fresh
            .consumed_input(plan.scope(), &ids[0])
            .unwrap()
            .is_none()
    );
    admin.batch_execute("DROP TRIGGER fixture_fail_consumption ON flow_native_v1.consumed_input; DROP FUNCTION flow_native_v1.fixture_fail_consumption()").unwrap();
    let decision = flow_store_postgres::RetentionDecision {
        actor: "operator".into(),
        digest: blob_digest(b"retention decision"),
    };
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_pause_consumption() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(172032); RETURN NULL; END $$;
        CREATE TRIGGER fixture_pause_consumption AFTER INSERT ON flow_native_v1.consumed_input
        FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_pause_consumption();").unwrap();
    let pid = |db: &mut Client| {
        db.query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get::<_, i32>(0)
    };
    let (mut load_db, mut gap_db, mut observer) = (client(), client(), client());
    let (load_pid, gap_pid, gate_pid) = (pid(&mut load_db), pid(&mut gap_db), pid(admin));
    let mut load = PostgresTasks::attach(load_db, fresh.deployment().clone()).unwrap();
    let mut gap_writer = PostgresTasks::attach(gap_db, fresh.deployment().clone()).unwrap();
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(172032)", &[])
        .unwrap();
    let receipt = std::thread::scope(|threads| {
        let load = threads.spawn(|| load.complete_consumption(&cmd, selection, &evidence, verify));
        let mut wait = |waiter, blocker| {
            let deadline = Instant::now() + Duration::from_secs(4);
            while !observer
                .query_one(
                    "SELECT $2 = ANY(pg_blocking_pids($1))",
                    &[&waiter, &blocker],
                )
                .unwrap()
                .get::<_, bool>(0)
            {
                assert!(Instant::now() < deadline, "expected backend lock wait");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        wait(load_pid, gate_pid);
        let gap =
            threads.spawn(|| gap_writer.record_retention_gap(selection, &decision, |_, _, _| true));
        wait(gap_pid, load_pid);
        gate.commit().unwrap();
        let receipt = load.join().unwrap().unwrap();
        assert!(matches!(
            gap.join().unwrap(),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        receipt
    });
    admin.batch_execute("DROP TRIGGER fixture_pause_consumption ON flow_native_v1.consumed_input; DROP FUNCTION flow_native_v1.fixture_pause_consumption()").unwrap();
    assert!(
        fresh
            .retention_gap(plan.scope(), &ids[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fresh
            .complete_consumption(&cmd, selection, &evidence, |_| panic!(
                "replay must not consult destination"
            ))
            .unwrap(),
        receipt
    );
    assert_eq!(fresh.pending_outcomes(10).unwrap(), [cmd.commit.as_str()]);
    assert!(fresh.acknowledge_outcome(&cmd.commit).unwrap());
    assert!(fresh.materializations(&cmd.commit).unwrap().is_empty());
    for id in &ids {
        assert_eq!(
            fresh.consumed_input(plan.scope(), id).unwrap().as_deref(),
            Some(cmd.commit.as_str())
        );
    }
    let scan = flow_model::native_selection::CaptureSelectionRequest {
        limit: 1,
        ..*history_request
    };
    let pending = fresh.plan_pending_capture_inputs(&scan).unwrap();
    assert_eq!(pending.batches()[0].batch.materializations, first[1..]);
    assert_eq!(pending.next_after(), Some(1));
    let sibling = [first[1].id.clone()];
    let gap_request = flow_model::native_selection::CaptureSelectionRequest {
        exact_inputs: Some(&sibling),
        ..scan
    };
    let gap = fresh
        .record_retention_gap(&gap_request, &decision, |scope, input, _| {
            scope == plan.scope() && input.id == sibling[0]
        })
        .unwrap();
    assert_eq!(
        fresh
            .record_retention_gap(&gap_request, &decision, |_, _, _| panic!(
                "exact replay needs no new decision"
            ))
            .unwrap(),
        gap
    );
    assert!(
        fresh
            .consumed_input(plan.scope(), &sibling[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(fresh.plan_pending_capture_inputs(&scan).unwrap(), pending);
    let annotated = fresh.pending_capture_page(&scan).unwrap();
    assert_eq!(annotated.selection, pending);
    assert_eq!(annotated.gaps, [gap]);
    assert_eq!(fresh.plan_capture_inputs(selection).unwrap(), plan);
    let replacement = flow_model::native_selection::CaptureSelectionRequest {
        target_incarnation: "target-v2",
        ..*history_request
    };
    assert!(
        fresh
            .pending_capture_page(&replacement)
            .unwrap()
            .gaps
            .is_empty()
    );
    assert_eq!(
        fresh
            .plan_pending_capture_inputs(&replacement)
            .unwrap()
            .batches(),
        backlog.batches()
    );
    inv.id.task = "duplicate-confirmation".into();
    fresh
        .submit_consumption(&inv, selection, evidence.operation, &writes)
        .unwrap();
    let duplicate = Completion {
        fence: fresh.claim(&inv.id, worker, 60_000).unwrap().unwrap().fence,
        commit: "duplicate".into(),
        ..cmd
    };
    assert!(matches!(
        fresh.complete_consumption(&duplicate, selection, &evidence, verify),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(fresh.lookup("duplicate").unwrap().is_none());
}

fn capture_window() -> flow_model::native_task::EmptyCapture {
    flow_model::native_task::EmptyCapture {
        source: "s3-source".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    }
}

fn verify_checked_outputs(
    admin: &mut Client,
    store: &mut PostgresTasks,
    reader: &Minio,
    worker: &str,
    outputs: &[OutputEvidence],
    contract: &MaterializedOutputContract,
) {
    let subjects = store.materializations("s3-batch").unwrap();
    let check = ProposedCheck {
        contract: format!("contract:{}", blob_digest(b"check")),
        subject: subjects[0].check_subject(),
        verdict: Verdict::Fail,
    };
    let slot = CheckSlot {
        contract: check.contract.clone(),
        subject_commit: "s3-batch".into(),
        subject: check.subject.clone(),
    };
    let pin = CheckedOutputContract::new(contract.clone(), vec![slot.clone()]).unwrap();
    let mut invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "s3-checked".into(),
        },
        definition: blob_digest(b"checked definition"),
        inputs: blob_digest(b"checked inputs"),
        output_contract: pin.digest(),
        loss_policy: LossPolicy::Hold,
    };
    for bad_slot in [
        CheckSlot {
            subject_commit: "s3-checked".into(),
            ..slot.clone()
        },
        CheckSlot {
            subject_commit: "s3-later-batch".into(),
            ..slot.clone()
        },
        CheckSlot {
            subject: flow_model::check::CheckSubject {
                result_id: subjects[1].check_subject().result_id,
                ..slot.subject.clone()
            },
            ..slot.clone()
        },
    ] {
        let bad = CheckedOutputContract::new(contract.clone(), vec![bad_slot]).unwrap();
        invocation.output_contract = bad.digest();
        assert!(matches!(
            store.submit_checked_outputs(&invocation, &bad),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .claim(&invocation.id, worker, 60_000)
                .unwrap()
                .is_none()
        );
    }
    invocation.output_contract = pin.digest();
    store.submit_checked_outputs(&invocation, &pin).unwrap();
    store.submit_checked_outputs(&invocation, &pin).unwrap();
    let fence = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let proposal = |checks| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: outputs.to_vec(),
                checks,
            },
        )
        .unwrap()
    };
    let completion = |bundle: &ResultBundle| Completion {
        fence: fence.clone(),
        commit: "s3-checked".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let exact = proposal(vec![check.clone()]);
    let requested = completion(&exact);
    let deadline = || Instant::now() + Duration::from_secs(10);
    assert!(matches!(
        store.complete(&requested),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let partial = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: outputs[..1].to_vec(),
            checks: vec![check.clone()],
        },
    )
    .unwrap();
    assert!(matches!(
        store.complete_s3_materializations(&completion(&partial), &partial, reader, 10, deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let other = ProposedCheck {
        contract: format!("contract:{}", blob_digest(b"other check")),
        ..check.clone()
    };
    for checks in [
        vec![],
        vec![other.clone()],
        vec![check.clone(), other],
        vec![ProposedCheck {
            subject: subjects[1].check_subject(),
            ..check.clone()
        }],
    ] {
        let bundle = proposal(checks);
        assert!(matches!(
            store.complete_s3_materializations(
                &completion(&bundle),
                &bundle,
                reader,
                10,
                deadline()
            ),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_checked_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT NEW.bundled OR NOT NEW.succeeded
        OR NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
        OR NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r
            JOIN flow_native_v1.attempt t USING (run,revision,task,epoch)
            WHERE t.id = NEW.attempt AND r.released)
        OR NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE id = NEW.attempt AND state = 'complete')
        THEN RAISE EXCEPTION 'checked commit writes missing'; END IF;
        RAISE EXCEPTION 'fixture checked rollback' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_checked_failure AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.commit_id = 's3-checked')
        EXECUTE FUNCTION flow_native_v1.fixture_checked_failure();").unwrap();
    let Err(Error::Database(error)) =
        store.complete_s3_materializations(&requested, &exact, reader, 10, deadline())
    else {
        panic!("expected checked completion to roll back after staging");
    };
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::CHECK_VIOLATION)
    );
    let fresh = PostgresTasks::attach(client(), store.deployment().clone()).unwrap();
    assert!(fresh.lookup(&requested.commit).unwrap().is_none());
    assert!(fresh.checks(&requested.commit).unwrap().is_empty());
    assert!(
        fresh
            .materializations(&requested.commit)
            .unwrap()
            .is_empty()
    );
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
    assert!(
        admin
            .query_one(
                "SELECT NOT r.released FROM flow_native_v1.write_reservation r
                 JOIN flow_native_v1.attempt t USING (run,revision,task,epoch) WHERE t.id = $1",
                &[&fence.attempt]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    admin
        .batch_execute(
            "DROP TRIGGER fixture_checked_failure ON flow_native_v1.acceptance;
        DROP FUNCTION flow_native_v1.fixture_checked_failure();",
        )
        .unwrap();
    let receipt = store
        .complete_s3_materializations(&requested, &exact, reader, 10, deadline())
        .unwrap();
    assert_eq!(
        fresh.checks(&requested.commit).unwrap(),
        std::slice::from_ref(&check)
    );
    let materials = fresh.materializations(&requested.commit).unwrap();
    assert_eq!(materials.len(), outputs.len());
    assert_eq!(
        fresh.pending_outcomes(10).unwrap(),
        [requested.commit.as_str()]
    );
    let no_io = Minio {
        endpoint: String::new(),
        ..reader.clone()
    };
    assert_eq!(
        store
            .complete_s3_materializations(&requested, &exact, &no_io, 0, Instant::now())
            .unwrap(),
        receipt
    );
    let changed = proposal(vec![ProposedCheck {
        verdict: Verdict::Pass,
        ..check
    }]);
    assert!(matches!(
        store.complete_s3_materializations(
            &completion(&changed),
            &changed,
            &no_io,
            0,
            Instant::now()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    // A checked acceptance cannot become the subject of another checked output.
    let nested = CheckedOutputContract::new(
        contract.clone(),
        vec![CheckSlot {
            subject_commit: requested.commit.clone(),
            subject: materials[0].check_subject(),
            ..slot
        }],
    )
    .unwrap();
    invocation.id.task = "s3-nested".into();
    invocation.output_contract = nested.digest();
    assert!(matches!(
        store.submit_checked_outputs(&invocation, &nested),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(store.acknowledge_outcome(&requested.commit).unwrap());
}

fn verify_materialization_batch(
    admin: &mut Client,
    store: &mut PostgresTasks,
    reader: &Minio,
    worker: &str,
) {
    use flow_model::result_bundle::{Coverage, EmptyOutputSlot};

    let slots: Vec<_> = ['a', 'b']
        .into_iter()
        .map(|key| {
            let hash = key.to_string().repeat(64);
            EmptyOutputSlot {
                coordinate: format!("asset_coordinate:sha256:{hash}"),
                binding: format!("asset_binding:sha256:{hash}"),
                asset: key.to_string(),
            }
        })
        .collect();
    let contract = MaterializedOutputContract::new(slots.clone()).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "s3-batch".into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"input"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let capture = capture_window();
    store
        .submit_capture_batch(&invocation, &contract, &capture.source, 0)
        .unwrap();
    let mut empty = invocation.clone();
    empty.id.task = "empty-rival".into();
    empty.output_contract = capture.contract_digest().unwrap();
    store.submit(&empty).unwrap();
    let empty = Completion {
        fence: store
            .claim(&empty.id, worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "empty-rival".into(),
        status: flow_model::native_task::OutcomeStatus::Succeeded,
        outcome: capture.outcome_digest().unwrap(),
    };
    let permit = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap();
    let mut outputs = Vec::new();
    for (slot, content) in slots.iter().zip([b"alpha".as_slice(), b"beta".as_slice()]) {
        let digest = blob_digest(content);
        let placeholder =
            ArtifactRef::s3(WS, &digest, content.len() as u64, BUCKET, "placeholder").unwrap();
        let key = placeholder.s3_object().unwrap().key;
        let path = format!("/{BUCKET}/{key}");
        let version = reader
            .request("PUT", &path, Some(content))
            .unwrap()
            .returned_version_id
            .unwrap();
        if slot.asset == "b" {
            let next = reader
                .request("PUT", &path, Some(content))
                .unwrap()
                .returned_version_id
                .unwrap();
            assert_ne!(version, next);
        }
        outputs.push(OutputEvidence {
            binding: slot.binding.clone(),
            coordinate: slot.coordinate.clone(),
            coverage: Coverage::Materialized(
                ArtifactRef::s3(WS, &digest, content.len() as u64, BUCKET, &version).unwrap(),
            ),
        });
    }
    let bundle = |outputs: Vec<OutputEvidence>| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks: vec![],
            },
        )
        .unwrap()
    };
    let complete = bundle(outputs.clone());
    let partial = bundle(outputs[..1].to_vec());
    let command = |b: &ResultBundle| Completion {
        fence: permit.fence.clone(),
        commit: "s3-batch".into(),
        status: b.status(),
        outcome: capture.batch_outcome_digest(&b.outcome_digest()).unwrap(),
    };
    let request = command(&complete);
    let deadline = || Instant::now() + Duration::from_secs(10);
    let latest = Minio {
        endpoint: reader.endpoint.clone(),
        latest_instead: true,
        deny: false,
    };
    assert!(matches!(
        store.complete_s3_capture_batch(&request, &complete, &capture, &latest, 10, deadline()),
        Err(Error::Artifact(ArtifactError("ARTIFACT_OBJECT_MISMATCH")))
    ));
    assert!(matches!(
        store.complete_s3_capture_batch(
            &command(&partial),
            &partial,
            &capture,
            reader,
            10,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_s3_capture_batch(&request, &complete, &capture, reader, 8, deadline()),
        Err(Error::Artifact(ArtifactError("RESOURCE_LIMIT")))
    ));
    assert!(matches!(
        store.complete(&request),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let ordinary = Completion {
        outcome: complete.outcome_digest(),
        ..request.clone()
    };
    assert!(matches!(
        store.complete_s3_materializations(&ordinary, &complete, reader, 10, deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_batch_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
        OR NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE task = NEW.task AND released)
        OR NOT EXISTS (SELECT 1 FROM flow_native_v1.source_capture WHERE commit_id = NEW.commit_id AND batch_digest IS NOT NULL)
        THEN RAISE EXCEPTION 'commit writes missing'; END IF;
        RAISE EXCEPTION 'fixture rollback' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_batch_failure AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_batch_failure();").unwrap();
    let Err(Error::Database(error)) =
        store.complete_s3_capture_batch(&request, &complete, &capture, reader, 10, deadline())
    else {
        panic!("expected deferred rollback");
    };
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::CHECK_VIOLATION)
    );
    let mut fresh = PostgresTasks::attach(client(), store.deployment().clone()).unwrap();
    assert!(fresh.lookup(&request.commit).unwrap().is_none());
    assert!(fresh.materializations(&request.commit).unwrap().is_empty());
    assert_eq!(fresh.checkpoint(&capture.source).unwrap().revision, 0);
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
    assert!(
        !admin
            .query_one(
                "SELECT released FROM flow_native_v1.write_reservation WHERE task = 's3-batch'",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    admin
        .batch_execute(
            "DROP TRIGGER fixture_batch_failure ON flow_native_v1.acceptance;
        DROP FUNCTION flow_native_v1.fixture_batch_failure();",
        )
        .unwrap();
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_pause_capture() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        PERFORM pg_advisory_xact_lock(172031); RETURN NULL; END $$;
        CREATE TRIGGER fixture_pause_capture AFTER INSERT ON flow_native_v1.source_capture
        FOR EACH ROW WHEN (NEW.batch_digest IS NOT NULL) EXECUTE FUNCTION flow_native_v1.fixture_pause_capture();").unwrap();
    let backend_pid = |client: &mut Client| {
        client
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get::<_, i32>(0)
    };
    let mut batch_db = client();
    let mut empty_db = client();
    let batch_pid = backend_pid(&mut batch_db);
    let empty_pid = backend_pid(&mut empty_db);
    let admin_pid = backend_pid(admin);
    let mut batch_store = PostgresTasks::attach(batch_db, store.deployment().clone()).unwrap();
    let mut empty_store = PostgresTasks::attach(empty_db, store.deployment().clone()).unwrap();
    let mut observer = client();
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(172031)", &[])
        .unwrap();
    let receipt = std::thread::scope(|scope| {
        let batch = scope.spawn(|| {
            batch_store.complete_s3_capture_batch(
                &request,
                &complete,
                &capture,
                reader,
                10,
                deadline(),
            )
        });
        let mut wait = |waiter, blocker| {
            let until = Instant::now() + Duration::from_secs(4);
            while !observer
                .query_one(
                    "SELECT $2 = ANY(pg_blocking_pids($1))",
                    &[&waiter, &blocker],
                )
                .unwrap()
                .get::<_, bool>(0)
            {
                assert!(Instant::now() < until, "expected backend lock wait");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        wait(batch_pid, admin_pid);
        let rival = scope.spawn(|| empty_store.complete_empty_capture(&empty, &capture));
        wait(empty_pid, batch_pid);
        assert_eq!(fresh.checkpoint(&capture.source).unwrap().revision, 0);
        gate.commit().unwrap();
        let receipt = batch.join().unwrap().unwrap();
        assert!(matches!(
            rival.join().unwrap(),
            Err(Error::Rejected(Rejection::Stale))
        ));
        receipt
    });
    admin.batch_execute("DROP TRIGGER fixture_pause_capture ON flow_native_v1.source_capture; DROP FUNCTION flow_native_v1.fixture_pause_capture()").unwrap();
    assert!(fresh.lookup(&empty.commit).unwrap().is_none());
    assert_eq!(
        fresh.checkpoint(&capture.source).unwrap().cursor,
        Some(capture.next_cursor.clone())
    );
    let records = fresh.materializations(&request.commit).unwrap();
    assert_eq!(records.len(), outputs.len());
    assert_ne!(records[0].id, records[1].id);
    for (record, output) in records.iter().zip(&outputs) {
        assert_eq!(record.coordinate, output.coordinate);
        assert_eq!(
            Coverage::Materialized(record.artifact.clone()),
            output.coverage
        );
    }
    assert_eq!(
        fresh.pending_outcomes(10).unwrap(),
        [request.commit.as_str()]
    );
    assert!(fresh.acknowledge_outcome(&request.commit).unwrap());
    let next = flow_model::native_task::EmptyCapture {
        expected_revision: 1,
        next_cursor: blob_digest(b"next cursor"),
        ..capture.clone()
    };
    let mut next_invocation = invocation.clone();
    next_invocation.id.task = "next-empty".into();
    next_invocation.output_contract = next.contract_digest().unwrap();
    store.submit(&next_invocation).unwrap();
    let next_request = Completion {
        fence: store
            .claim(&next_invocation.id, worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "next-empty".into(),
        status: flow_model::native_task::OutcomeStatus::Succeeded,
        outcome: next.outcome_digest().unwrap(),
    };
    store.complete_empty_capture(&next_request, &next).unwrap();
    assert!(fresh.acknowledge_outcome(&next_request.commit).unwrap());
    let cut = fresh.checkpoint(&capture.source).unwrap().revision;
    let original = fresh.capture_batches(&capture.source, cut, 0, 1).unwrap();
    assert_eq!(original.batches[0].capture, capture);
    assert_eq!(original.batches[0].materializations, records);
    assert_eq!(original.next_after, None);
    assert!(matches!(
        fresh.capture_batches(&capture.source, 3, 0, 1),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let late = flow_model::native_task::EmptyCapture {
        expected_revision: cut,
        schema: blob_digest(b"late schema"),
        ..capture.clone()
    };
    let mut later = invocation.clone();
    later.id.task = "s3-later-batch".into();
    store
        .submit_capture_batch(&later, &contract, &capture.source, cut)
        .unwrap();
    let later = Completion {
        fence: store
            .claim(&later.id, worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "s3-later-batch".into(),
        status: request.status,
        outcome: late
            .batch_outcome_digest(&complete.outcome_digest())
            .unwrap(),
    };
    store
        .complete_s3_capture_batch(&later, &complete, &late, reader, 10, deadline())
        .unwrap();
    assert!(fresh.acknowledge_outcome(&later.commit).unwrap());
    assert_eq!(
        fresh.capture_batches(&capture.source, cut, 0, 1).unwrap(),
        original
    );
    let page = fresh.capture_batches(&capture.source, 3, 0, 1).unwrap();
    assert_eq!(page.batches, original.batches);
    assert_eq!(page.next_after, Some(1));
    let last = fresh
        .capture_batches(&capture.source, 3, page.next_after.unwrap(), 1)
        .unwrap();
    assert_eq!(last.batches[0].capture, late);
    assert_eq!(last.batches[0].commit, later.commit);
    assert_eq!(last.next_after, None);
    let initial_readers =
        std::collections::BTreeMap::from([(capture.schema.clone(), blob_digest(b"old reader"))]);
    let policy = blob_digest(b"policy");
    let request_for = |readers| flow_model::native_selection::CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "target-v1",
        generation: std::num::NonZeroU64::MIN,
        policy: &policy,
        source: &capture.source,
        cut: 3,
        after: 0,
        limit: 2,
        readers,
        exact_inputs: None,
    };
    assert!(matches!(
        fresh.plan_capture_inputs(&request_for(&initial_readers)),
        Err(Error::Selection(flow_model::Error(
            "MISSING_CAPTURE_READER"
        )))
    ));
    let mut readers = initial_readers.clone();
    readers.insert(late.schema.clone(), blob_digest(b"new reader"));
    let plan = fresh.plan_capture_inputs(&request_for(&readers)).unwrap();
    assert_eq!(plan.batches()[0].batch, original.batches[0]);
    assert_eq!(plan.batches()[1].batch, last.batches[0]);
    assert_ne!(plan.batches()[0].reader, plan.batches()[1].reader);
    assert_eq!(
        fresh.plan_capture_inputs(&request_for(&readers)).unwrap(),
        plan
    );
    verify_consumption(admin, &mut fresh, worker, &request_for(&readers));
    verify_checked_outputs(admin, &mut fresh, reader, worker, &outputs, &contract);
    let pending = request_for(&readers);
    let verified = fresh
        .inspect_pending_s3_inputs(&pending, reader, 32, deadline())
        .unwrap();
    assert_eq!(verified.observations.len(), 3);
    assert!(
        verified
            .observations
            .iter()
            .all(|(_, status)| *status == InputAvailability::Verified)
    );
    let denied = Minio {
        deny: true,
        ..reader.clone()
    };
    let offline = Minio {
        endpoint: "http://127.0.0.1:0".into(),
        ..reader.clone()
    };
    for unavailable in [&denied, &offline, &latest] {
        let result = fresh
            .inspect_pending_s3_inputs(&pending, unavailable, 32, deadline())
            .unwrap();
        assert_eq!(result.observations[0].1, InputAvailability::Unverified);
    }
    let lost = &verified.selection.batches()[0].batch.materializations[0];
    let exact = lost.artifact.s3_object().unwrap();
    // Delete only this version from the disposable fixture bucket. The newer
    // version remains readable and contains identical bytes.
    reader
        .request(
            "DELETE",
            &format!("/{BUCKET}/{}?versionId={}", exact.key, exact.version_id),
            None,
        )
        .unwrap();
    assert_eq!(
        reader
            .request("GET", &format!("/{BUCKET}/{}", exact.key), None)
            .unwrap()
            .body
            .into_inner(),
        b"beta"
    );
    let observed = fresh
        .inspect_pending_s3_inputs(&pending, reader, 32, deadline())
        .unwrap();
    assert_eq!(observed.selection, verified.selection);
    assert_eq!(
        observed.observations[0],
        (lost.id.clone(), InputAvailability::Missing)
    );
    assert!(
        fresh
            .consumed_input(observed.selection.scope(), &lost.id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fresh
            .complete_s3_capture_batch(&request, &complete, &capture, reader, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
}

fn verify_scoped_and_late_outputs(
    admin: &mut Client,
    store: &mut PostgresTasks,
    reader: &Minio,
    worker: &str,
) {
    let content = b"scoped fixture";
    let digest = blob_digest(content);
    let placeholder =
        ArtifactRef::s3(WS, &digest, content.len() as u64, BUCKET, "placeholder").unwrap();
    let path = format!("/{BUCKET}/{}", placeholder.s3_object().unwrap().key);
    let version = reader
        .request("PUT", &path, Some(content))
        .unwrap()
        .returned_version_id
        .unwrap();
    let newer = reader
        .request("PUT", &path, Some(content))
        .unwrap()
        .returned_version_id
        .unwrap();
    assert_ne!(version, newer);
    let artifact = ArtifactRef::s3(WS, &digest, content.len() as u64, BUCKET, &version).unwrap();
    let scope = |partition: Option<&str>| AssetWriteScope {
        asset: StableKey::new("scoped-orders").unwrap(),
        partition: partition.map(|p| StableKey::new(p).unwrap()),
    };
    let slot = |name: &str, partition| ScopedOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(name.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(name.as_bytes())),
        scope: scope(partition),
    };
    let slot_a = slot("a", Some("today"));
    let slot_b = slot("b", Some("yesterday"));
    let managed = MaterializedOutputContract::new_scoped(vec![slot_a.clone()]).unwrap();
    let whole = MaterializedOutputContract::new_scoped(vec![slot("whole", None)]).unwrap();
    let make_invocation = |task: &str, output_contract| Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"scoped fixture definition"),
        inputs: blob_digest(b"scoped fixture inputs"),
        loss_policy: LossPolicy::Hold,
        output_contract,
    };
    let a = make_invocation("scoped-today", managed.digest());
    let overlap_pin =
        MaterializedOutputContract::new_scoped(vec![slot("rival", Some("today"))]).unwrap();
    let overlap = make_invocation("scoped-rival", overlap_pin.digest());
    let other_pin = MaterializedOutputContract::new_scoped(vec![slot_b.clone()]).unwrap();
    let other = make_invocation("scoped-yesterday", other_pin.digest());
    let whole_invocation = make_invocation("scoped-whole", whole.digest());
    let late = make_invocation("scoped-report", late_reported_output_contract());
    assert!(matches!(
        store.submit_capture_batch(&a, &managed, "source", 0),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.submit(&late),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    for (invocation, pin) in [
        (&a, &managed),
        (&overlap, &overlap_pin),
        (&other, &other_pin),
        (&whole_invocation, &whole),
    ] {
        store.submit_materialized_outputs(invocation, pin).unwrap();
    }
    store.submit_late_reported_materializations(&late).unwrap();
    store.submit_late_reported_materializations(&late).unwrap();
    let fence_a = store.claim(&a.id, worker, 60_000).unwrap().unwrap().fence;
    let fence_b = store
        .claim(&other.id, worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    for blocked in [&overlap, &whole_invocation] {
        assert!(store.claim(&blocked.id, worker, 60_000).unwrap().is_none());
    }
    let bundle = |slot: &ScopedOutputSlot, coverage| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate.clone(),
                    binding: slot.binding.clone(),
                    coverage,
                }],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let command = |commit: &str, fence, bundle: &ResultBundle| Completion {
        fence,
        commit: commit.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let a_bundle = bundle(&slot_a, Coverage::Materialized(artifact.clone()));
    let b_bundle = bundle(&slot_b, Coverage::Materialized(artifact.clone()));
    let a_cmd = command("scoped-today", fence_a.clone(), &a_bundle);
    let b_cmd = command("scoped-yesterday", fence_b, &b_bundle);
    let deadline = || Instant::now() + Duration::from_secs(10);
    let byte_limit = 32;
    let wrong = command("scoped-today", fence_a.clone(), &b_bundle);
    assert!(matches!(
        store.complete_s3_materializations(&wrong, &b_bundle, reader, byte_limit, deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut stale = a_cmd.clone();
    stale.fence.epoch += 1;
    assert!(matches!(
        store.complete_s3_materializations(&stale, &a_bundle, reader, byte_limit, deadline()),
        Err(Error::Rejected(Rejection::Stale))
    ));
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_scoped_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
            OR (NEW.commit_id = 'scoped-today') != EXISTS (
                SELECT 1 FROM flow_native_v1.write_reservation WHERE task = NEW.task AND released)
            THEN RAISE EXCEPTION 'scoped acceptance writes not staged'; END IF;
        RAISE EXCEPTION 'fixture scoped rollback' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_scoped_failure AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_scoped_failure();").unwrap();
    let rolled_back = |result: Result<_, Error>| {
        let Err(Error::Database(error)) = result else {
            panic!("expected deferred rollback");
        };
        assert_eq!(
            error.code(),
            Some(&postgres::error::SqlState::CHECK_VIOLATION)
        );
    };
    rolled_back(store.complete_s3_materializations(
        &a_cmd,
        &a_bundle,
        reader,
        byte_limit,
        deadline(),
    ));
    assert!(store.materializations(&a_cmd.commit).unwrap().is_empty());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert!(store.claim(&overlap.id, worker, 60_000).unwrap().is_none());
    let late_bundle = bundle(
        &slot_a,
        Coverage::LateReportedMaterialization {
            scope: scope(Some("today")),
            artifact: artifact.clone(),
        },
    );
    let late_fence = store
        .claim(&late.id, worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let late_cmd = command("scoped-report", late_fence.clone(), &late_bundle);
    assert!(matches!(
        store.complete(&late_cmd),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_s3_materializations(&late_cmd, &late_bundle, reader, byte_limit, deadline()),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let wrong = command("scoped-report", late_fence, &a_bundle);
    assert!(matches!(
        store.complete_s3_materializations(&wrong, &a_bundle, reader, byte_limit, deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let wrong = command("scoped-report", fence_a, &late_bundle);
    assert!(matches!(
        store.complete_s3_late_reported_materializations(
            &wrong,
            &late_bundle,
            reader,
            byte_limit,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut stale = late_cmd.clone();
    stale.fence.epoch += 1;
    assert!(matches!(
        store.complete_s3_late_reported_materializations(
            &stale,
            &late_bundle,
            reader,
            byte_limit,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let latest = Minio {
        latest_instead: true,
        ..reader.clone()
    };
    assert!(matches!(
        store.complete_s3_late_reported_materializations(
            &late_cmd,
            &late_bundle,
            &latest,
            byte_limit,
            deadline()
        ),
        Err(Error::Artifact(ArtifactError("ARTIFACT_OBJECT_MISMATCH")))
    ));
    rolled_back(store.complete_s3_late_reported_materializations(
        &late_cmd,
        &late_bundle,
        reader,
        byte_limit,
        deadline(),
    ));
    assert_eq!(
        store
            .lookup_late_reported_materializations(&late_cmd.commit)
            .unwrap(),
        None
    );
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    admin
        .batch_execute("DROP TRIGGER fixture_scoped_failure ON flow_native_v1.acceptance;")
        .unwrap();

    let receipt_a = store
        .complete_s3_materializations(&a_cmd, &a_bundle, reader, byte_limit, deadline())
        .unwrap();
    store
        .complete_s3_materializations(&b_cmd, &b_bundle, reader, byte_limit, deadline())
        .unwrap();
    store.claim(&overlap.id, worker, 60_000).unwrap().unwrap();
    assert_eq!(
        store.cancel(&overlap.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&overlap.id).unwrap().unwrap();
    let receipt = store
        .complete_s3_late_reported_materializations(
            &late_cmd,
            &late_bundle,
            reader,
            byte_limit,
            deadline(),
        )
        .unwrap();
    assert_eq!(store.inspect_hold(&overlap.id).unwrap(), Some(hold));
    assert!(
        store
            .claim(&whole_invocation.id, worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(store.materializations(&late_cmd.commit).unwrap().is_empty());
    assert_eq!(
        store
            .lookup_late_reported_materializations(&a_cmd.commit)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .lookup_late_reported_materializations(&late_cmd.commit)
            .unwrap(),
        Some((receipt.clone(), late_bundle.clone()))
    );
    assert!(
        admin
            .query_one(
                "SELECT scope_count = 0 AND required_outputs IS NULL
           AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r WHERE r.task = i.task)
        FROM flow_native_v1.invocation i WHERE task = 'scoped-report'",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );

    let subject = store.materializations(&a_cmd.commit).unwrap()[0].check_subject();
    let bad = CheckedOutputContract::new(
        whole,
        vec![CheckSlot {
            contract: format!("contract:{}", blob_digest(b"late check")),
            subject_commit: late_cmd.commit.clone(),
            subject,
        }],
    )
    .unwrap();
    let check = make_invocation("scoped-late-check", bad.digest());
    assert!(matches!(
        store.submit_checked_outputs(&check, &bad),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    for commit in [&a_cmd.commit, &b_cmd.commit, &late_cmd.commit] {
        assert!(store.acknowledge_outcome(commit).unwrap());
    }
    let no_io = Minio {
        endpoint: String::new(),
        ..reader.clone()
    };
    assert_eq!(
        store
            .complete_s3_late_reported_materializations(
                &late_cmd,
                &late_bundle,
                &no_io,
                0,
                Instant::now()
            )
            .unwrap(),
        receipt
    );
    assert_eq!(
        store
            .complete_s3_materializations(&a_cmd, &a_bundle, &no_io, 0, Instant::now())
            .unwrap(),
        receipt_a
    );
    let changed = bundle(
        &slot_a,
        Coverage::LateReportedMaterialization {
            scope: scope(None),
            artifact,
        },
    );
    let changed_cmd = command(&late_cmd.commit, late_cmd.fence.clone(), &changed);
    assert!(matches!(
        store.complete_s3_late_reported_materializations(
            &changed_cmd,
            &changed,
            &no_io,
            0,
            Instant::now()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(store.pending_outcomes(10).unwrap().is_empty());
}

#[test]
#[ignore = "run via tools/test-native-postgres.sh --with-minio"]
fn exact_s3_version_is_accepted_with_the_fenced_result() {
    let mut minio = Minio {
        endpoint: std::env::var("RUSTFLOW_TEST_MINIO").unwrap(),
        latest_instead: false,
        deny: false,
    };
    assert!(
        minio
            .endpoint
            .strip_prefix("http://127.0.0.1:")
            .is_some_and(|p| p.parse::<u16>().is_ok())
    );
    minio
        .request("PUT", &format!("/{BUCKET}"), Some(b""))
        .unwrap();
    minio.request("PUT", &format!("/{BUCKET}?versioning"), Some(b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>")).unwrap();

    let dep = Deployment {
        namespace: WS.into(),
        incarnation: "fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let mut store = PostgresTasks::attach(client(), dep.clone()).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "s3-result".into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"input"),
        output_contract: blob_digest(b"return"),
        loss_policy: LossPolicy::Hold,
    };
    store.submit(&invocation).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let permit = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let digest = blob_digest(CONTENT);
    let placeholder =
        ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, "placeholder").unwrap();
    let key = placeholder.s3_object().unwrap().key;
    let path = format!("/{BUCKET}/{key}");
    let version = minio
        .request("PUT", &path, Some(CONTENT))
        .unwrap()
        .returned_version_id
        .unwrap();
    let newer = minio
        .request("PUT", &path, Some(CONTENT))
        .unwrap()
        .returned_version_id
        .unwrap();
    assert_ne!(version, newer); // Even identical current bytes cannot satisfy an older version reference.
    let reference = ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, &version).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let request = Completion {
        fence: permit.fence,
        commit: "s3-return".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let deadline = || Instant::now() + Duration::from_secs(10);
    minio.latest_instead = true;
    assert!(matches!(
        store.complete_s3_bundle(&request, &bundle, &minio, 2048, deadline()),
        Err(Error::Artifact(ArtifactError("ARTIFACT_OBJECT_MISMATCH")))
    ));
    assert_eq!(store.lookup(&request.commit).unwrap(), None);
    minio.latest_instead = false;
    let mut stale = request.clone();
    stale.fence.epoch += 1;
    assert!(matches!(
        store.complete_s3_bundle(&stale, &bundle, &minio, 2048, deadline()),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.lookup_bundle(&request.commit).unwrap(), None);
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_fail_s3() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture failure after acceptance writes'; END; $$;
        CREATE CONSTRAINT TRIGGER fixture_fail_s3 AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_fail_s3();").unwrap();
    let Err(Error::Database(error)) =
        store.complete_s3_bundle(&request, &bundle, &minio, 2048, deadline())
    else {
        panic!("expected deferred publication failure");
    };
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::RAISE_EXCEPTION)
    );
    let mut fresh = PostgresTasks::attach(client(), dep.clone()).unwrap();
    assert_eq!(fresh.lookup(&request.commit).unwrap(), None);
    assert_eq!(fresh.lookup_bundle(&request.commit).unwrap(), None);
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
    let orphan = minio.get_version(&key, &version, 2048, deadline()).unwrap();
    assert_eq!(
        orphan.returned_version_id.as_deref(),
        Some(version.as_str())
    );
    assert_eq!(orphan.body.into_inner(), CONTENT);
    admin
        .batch_execute(
            "DROP TRIGGER fixture_fail_s3 ON flow_native_v1.acceptance;
        DROP FUNCTION flow_native_v1.fixture_fail_s3();",
        )
        .unwrap();
    let receipt = store
        .complete_s3_bundle(&request, &bundle, &minio, 2048, deadline())
        .unwrap();
    assert_eq!(
        fresh.lookup_bundle(&request.commit).unwrap(),
        Some(bundle.clone())
    );
    assert_eq!(
        fresh.pending_outcomes(10).unwrap(),
        [request.commit.as_str()]
    );
    assert!(fresh.acknowledge_outcome(&request.commit).unwrap());
    // Historical replay does not perform a fresh read.
    minio.endpoint.clear();
    assert_eq!(
        fresh
            .complete_s3_bundle(&request, &bundle, &minio, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
    minio.endpoint = std::env::var("RUSTFLOW_TEST_MINIO").unwrap();
    replacement_worker::seed_and_take_over(&mut admin, &mut store, &minio, &worker, &receipt);
    verify_materialization_batch(&mut admin, &mut store, &minio, &worker);
    verify_scoped_and_late_outputs(&mut admin, &mut store, &minio, &worker);
}

#[test]
#[ignore = "run only on the quarantined clone from tools/test-native-postgres.sh --with-minio"]
fn s3_materializations_survive_inactive_restore() {
    let copied = Deployment {
        namespace: WS.into(),
        incarnation: "fixture".into(),
    };
    let activated = Deployment {
        namespace: WS.into(),
        incarnation: "restored-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    let checkpoint_pin = replacement_worker::validate_restore(&mut admin, &copied);
    let capture = capture_window();
    admin.execute("UPDATE flow_native_v1.source_capture SET schema_digest = $1 WHERE commit_id = 's3-batch'", &[&blob_digest(b"altered schema")]).unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin.execute("UPDATE flow_native_v1.source_capture SET schema_digest = $1 WHERE commit_id = 's3-batch'", &[&capture.schema]).unwrap();
    let passive = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let (late_receipt, late_bundle) = passive
        .lookup_late_reported_materializations("scoped-report")
        .unwrap()
        .unwrap();
    assert_eq!(late_receipt.completion.fence.deployment, copied);
    assert!(
        passive
            .materializations("scoped-report")
            .unwrap()
            .is_empty()
    );
    let scoped_receipt = passive.lookup("scoped-today").unwrap().unwrap();
    let scoped_bundle = passive.lookup_bundle("scoped-today").unwrap().unwrap();
    assert_eq!(passive.materializations("scoped-today").unwrap().len(), 1);
    let replace_route =
        "UPDATE flow_native_v1.invocation SET output_contract = $1 WHERE task = 'scoped-report'";
    admin
        .execute(replace_route, &[&blob_digest(b"ordinary route")])
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin
        .execute(replace_route, &[&late_reported_output_contract()])
        .unwrap();
    let change_scope =
        "UPDATE flow_native_v1.declared_write SET slice = $1 WHERE task = 'scoped-today'";
    admin.execute(change_scope, &[&"wrong-slice"]).unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin.execute(change_scope, &[&"today"]).unwrap();
    let records = passive.materializations("s3-batch").unwrap();
    assert_eq!(records.len(), 2);
    let checked = passive.lookup("s3-checked").unwrap().unwrap();
    let checked_bundle = passive.lookup_bundle("s3-checked").unwrap().unwrap();
    let checks = passive.checks("s3-checked").unwrap();
    let checked_outputs = passive.materializations("s3-checked").unwrap();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].subject, records[0].check_subject());
    assert_eq!(checks[0].verdict, Verdict::Fail);
    assert_eq!(checked_outputs.len(), 2);
    let pin: String = admin
        .query_one(
            "SELECT required_outputs FROM flow_native_v1.invocation WHERE task = 's3-checked'",
            &[],
        )
        .unwrap()
        .get(0);
    let digest = CheckedOutputContract::parse(&pin).unwrap().digest();
    // This other accepted commit has the same artifacts but not the same subjects.
    let wrong = pin.replace("\"s3-batch\"", "\"s3-later-batch\"");
    let wrong_digest = CheckedOutputContract::parse(&wrong).unwrap().digest();
    assert_ne!(wrong_digest, digest);
    let replace = "UPDATE flow_native_v1.invocation SET required_outputs = $1, output_contract = $2 WHERE task = 's3-checked'";
    admin.execute(replace, &[&wrong, &wrong_digest]).unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin.execute(replace, &[&pin, &digest]).unwrap();
    assert_eq!(
        admin
            .execute(
                "UPDATE flow_native_v1.retention_gap SET capture_commit = 's3-later-batch'",
                &[]
            )
            .unwrap(),
        1
    );
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    assert_eq!(
        admin
            .execute(
                "UPDATE flow_native_v1.retention_gap SET capture_commit = 's3-batch'",
                &[]
            )
            .unwrap(),
        1
    );
    let scope = flow_model::native_consumption::ConsumptionScope::new(
        WS,
        "loader",
        "warehouse",
        "target-v1",
        std::num::NonZeroU64::MIN,
    )
    .unwrap();
    assert_eq!(
        passive
            .consumed_input(&scope, &records[0].id)
            .unwrap()
            .as_deref(),
        Some("load-confirmed")
    );
    admin
        .execute(
            "DELETE FROM flow_native_v1.consumed_input WHERE scope = $1 AND materialization = $2",
            &[&scope.digest(), &records[0].id],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "INSERT INTO flow_native_v1.consumed_input VALUES ($1,$2,'load-confirmed')",
            &[&scope.digest(), &records[0].id],
        )
        .unwrap();
    let bundle = passive.lookup_bundle("s3-batch").unwrap().unwrap();
    let receipt = passive.lookup("s3-batch").unwrap().unwrap();
    PostgresTasks::activate_restore(&mut admin, &copied, &activated).unwrap();
    let mut fresh = PostgresTasks::attach(client(), activated).unwrap();
    let gap = fresh
        .retention_gap(&scope, &records[1].id)
        .unwrap()
        .unwrap();
    assert_eq!(gap.capture_commit, "s3-batch");
    assert_eq!(gap.decision.actor, "operator");
    assert!(
        fresh
            .consumed_input(&scope, &records[1].id)
            .unwrap()
            .is_none()
    );
    assert_eq!(fresh.materializations("s3-batch").unwrap(), records);
    assert_eq!(
        fresh
            .consumed_input(&scope, &records[0].id)
            .unwrap()
            .as_deref(),
        Some("load-confirmed")
    );
    assert_eq!(fresh.checkpoint(&capture.source).unwrap().revision, 3);
    let page = fresh.capture_batches(&capture.source, 3, 0, 2).unwrap();
    assert_eq!(page.batches.len(), 2);
    assert_eq!(page.batches[0].materializations, records);
    let unreachable = Minio {
        endpoint: String::new(),
        latest_instead: false,
        deny: false,
    };
    replacement_worker::verify_activation(&mut fresh, &checkpoint_pin, &unreachable);
    assert_eq!(
        fresh
            .lookup_late_reported_materializations("scoped-report")
            .unwrap(),
        Some((late_receipt.clone(), late_bundle.clone()))
    );
    assert_eq!(
        fresh
            .complete_s3_late_reported_materializations(
                &late_receipt.completion,
                &late_bundle,
                &unreachable,
                0,
                Instant::now()
            )
            .unwrap(),
        late_receipt
    );
    assert_eq!(
        fresh
            .complete_s3_materializations(
                &scoped_receipt.completion,
                &scoped_bundle,
                &unreachable,
                0,
                Instant::now()
            )
            .unwrap(),
        scoped_receipt
    );
    assert_eq!(fresh.checks("s3-checked").unwrap(), checks);
    assert_eq!(
        fresh.materializations("s3-checked").unwrap(),
        checked_outputs
    );
    assert_eq!(
        fresh
            .complete_s3_materializations(
                &checked.completion,
                &checked_bundle,
                &unreachable,
                0,
                Instant::now()
            )
            .unwrap(),
        checked
    );
    assert_eq!(
        fresh
            .complete_s3_capture_batch(
                &receipt.completion,
                &bundle,
                &capture,
                &unreachable,
                0,
                Instant::now()
            )
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
}
