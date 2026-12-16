//! Opt-in PostgreSQL probe. Use a fresh `catalog_checks` database on a
//! dedicated PostgreSQL 16+ fixture, with `CATALOG_CHECK_PG_SOCKET` set to its
//! socket directory. Creates a schema and a SELECT-only role in that fixture.
//! A fixed versioned-object reader supplies bytes only for native acceptance.
//!
//! ```text
//! cargo test --offline --locked -p flow-store-postgres --lib \
//!   catalog_read::checked::fixture::catalog_postgres_exact_version_check_parity \
//!   -- --ignored --exact
//! ```
use super::*;
use flow_inspect::catalog::version_check_detail;
use flow_model::{
    artifact_ref::ArtifactRef,
    check::Verdict,
    identity::blob_digest,
    result_bundle::{
        CheckSlot, CheckedOutputContract, Coverage, EmptyOutputSlot, MaterializedOutputContract,
        OutputEvidence, ProposedCheck,
    },
};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use postgres::{Config, NoTls};
use serde_json::json;
use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "catalog-check-fixture";
const VERSION: &str = "object-version";
const CONTENT: &[u8] = b"identical retained bytes";

fn connect() -> Client {
    Config::new()
        .host_path(
            std::env::var_os("CATALOG_CHECK_PG_SOCKET").expect("dedicated local fixture socket"),
        )
        .user("postgres")
        .dbname("catalog_checks")
        .connect_timeout(Duration::from_secs(4))
        .options("-c statement_timeout=10000 -c lock_timeout=2000")
        .connect(NoTls)
        .unwrap()
}

struct FixtureReader(String);

impl S3VersionReader for FixtureReader {
    type Body = &'static [u8];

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
        assert_eq!((key, version), (self.0.as_str(), VERSION));
        Ok(S3VersionRead {
            returned_version_id: Some(VERSION.into()),
            body: CONTENT,
        })
    }
}

#[test]
#[ignore = "requires fresh catalog_checks database on a dedicated PostgreSQL fixture"]
fn catalog_postgres_exact_version_check_parity() {
    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: "catalog-check-incarnation".into(),
    };
    let mut setup = connect();
    PostgresTasks::initialize(&mut setup, &deployment).unwrap();
    setup
        .batch_execute(
            "CREATE ROLE catalog_check_reader LOGIN NOINHERIT;
             REVOKE ALL ON DATABASE catalog_checks FROM PUBLIC;
             GRANT CONNECT ON DATABASE catalog_checks TO catalog_check_reader;
             GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_check_reader;
             GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO catalog_check_reader",
        )
        .unwrap();
    let mut reader = connect();
    reader
        .batch_execute("SET ROLE catalog_check_reader")
        .unwrap();
    let mut writer = PostgresTasks::attach(connect(), deployment.clone()).unwrap();
    let worker = writer.register_worker("fixture-worker").unwrap();
    let invocation = |run: &str, output_contract| Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "task".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let claim = |writer: &mut PostgresTasks, inv: &Invocation| {
        writer
            .claim(&inv.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence
    };
    let completion = |fence, commit: &str, bundle: &ResultBundle| Completion {
        fence,
        commit: commit.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let slot = |key: &str| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(key.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(key.as_bytes())),
        asset: key.into(),
    };
    let artifact = ArtifactRef::s3(
        WS,
        &blob_digest(CONTENT),
        CONTENT.len() as u64,
        BUCKET,
        VERSION,
    )
    .unwrap();
    let bundle = |slot: &EmptyOutputSlot, checks| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: slot.binding.clone(),
                    coordinate: slot.coordinate.clone(),
                    coverage: Coverage::Materialized(artifact.clone()),
                }],
                checks,
            },
        )
        .unwrap()
    };
    let object_reader = FixtureReader(artifact.s3_object().unwrap().key);
    let accept = |writer: &mut PostgresTasks, request: &Completion, bundle: &ResultBundle| {
        writer
            .complete_s3_materializations(
                request,
                bundle,
                &object_reader,
                128,
                Instant::now() + Duration::from_secs(10),
            )
            .unwrap()
    };
    let input = slot("input");
    let contract = MaterializedOutputContract::new(vec![input.clone()]).unwrap();
    let mut produce = |commit: &str| {
        let inv = invocation(commit, contract.digest());
        writer.submit_materialized_outputs(&inv, &contract).unwrap();
        let bundle = bundle(&input, vec![]);
        let request = completion(claim(&mut writer, &inv), commit, &bundle);
        accept(&mut writer, &request, &bundle);
        writer.materializations(commit).unwrap().pop().unwrap()
    };
    let old = produce("old");
    let new = produce("new");
    assert_ne!(old.id, new.id);
    assert_eq!(old.artifact, new.artifact);
    let check = ProposedCheck {
        contract: format!("contract:{}", blob_digest(b"check")),
        subject: old.check_subject(),
        verdict: Verdict::Pass,
    };
    let diagnostics = slot("diagnostics");
    let pin_contract = CheckedOutputContract::new(
        MaterializedOutputContract::new(vec![diagnostics.clone()]).unwrap(),
        vec![CheckSlot {
            contract: check.contract.clone(),
            subject_commit: old.commit.clone(),
            subject: check.subject.clone(),
        }],
    )
    .unwrap();
    let evaluation = invocation("evaluate-old", pin_contract.digest());
    writer
        .submit_checked_outputs(&evaluation, &pin_contract)
        .unwrap();
    let result = bundle(&diagnostics, vec![check.clone()]);
    let request = completion(claim(&mut writer, &evaluation), "evaluation", &result);
    let read = |reader: &mut Client, subject: &NativeMaterialization, evaluation: &str| {
        PostgresTasks::read_catalog_version_check(
            reader,
            &deployment,
            &subject.commit,
            &subject.id,
            evaluation,
        )
        .unwrap()
        .unwrap()
    };
    let project = |(subject, evaluation): &VersionCheckEvidence, commit: &str| {
        version_check_detail(
            subject,
            commit,
            evaluation
                .as_ref()
                .map(|(receipt, checks)| (receipt, checks.as_slice())),
        )
        .unwrap()
    };
    let pending_evidence = read(&mut reader, &old, &request.commit);
    assert_eq!(pending_evidence, (old.clone(), None));
    let pending = project(&pending_evidence, &request.commit);
    assert!(pending["evaluation_attempt"].is_null());
    assert!(pending["checks"].is_null());

    let mut tx = read_transaction(&mut reader).unwrap();
    pin(&mut tx, &deployment).unwrap();
    assert_eq!(
        tx.query_one("SHOW transaction_read_only", &[])
            .unwrap()
            .get::<_, &str>(0),
        "on"
    );
    assert_eq!(
        tx.query_one("SHOW transaction_isolation", &[])
            .unwrap()
            .get::<_, &str>(0),
        "repeatable read"
    );
    accept(&mut writer, &request, &result);
    // The same pinned snapshot still sees no acceptance, even though the
    // other session has now committed both the receipt and the bundle.
    assert_eq!(
        read_at(&mut tx, &deployment, &old.commit, &old.id, &request.commit)
            .unwrap()
            .unwrap(),
        pending_evidence
    );
    tx.commit().unwrap();

    let failed = invocation("evaluate-failed", pin_contract.digest());
    writer
        .submit_checked_outputs(&failed, &pin_contract)
        .unwrap();
    let failed = Completion {
        fence: claim(&mut writer, &failed),
        commit: "failed-evaluation".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"evaluation error"),
    };
    writer.complete(&failed).unwrap();

    drop(writer);
    drop(setup);

    let old_evidence = read(&mut reader, &old, &request.commit);
    assert_eq!(
        old_evidence,
        (
            old.clone(),
            Some((
                Receipt {
                    completion: request.clone()
                },
                vec![check.clone()]
            ))
        )
    );
    let old_read = project(&old_evidence, &request.commit);
    assert_eq!(
        old_read,
        json!({
            "kind": "native-accepted-check-detail",
            "subject_commit": old.commit,
            "subject": old.check_subject(),
            "evaluation_commit": request.commit,
            "evaluation_attempt": {
                "invocation": request.fence.invocation,
                "id": request.fence.attempt,
                "epoch": request.fence.epoch.to_string(),
                "accepted_status": OutcomeStatus::Succeeded,
            },
            "checks": [{"contract": check.contract, "verdict": "PASS"}],
        })
    );
    let new_evidence = read(&mut reader, &new, &request.commit);
    assert_eq!(
        new_evidence,
        (
            new.clone(),
            Some((
                Receipt {
                    completion: request.clone()
                },
                vec![]
            ))
        )
    );
    let new_read = project(&new_evidence, &request.commit);
    assert_eq!(new_read["subject"], json!(new.check_subject()));
    assert_eq!(
        new_read["evaluation_attempt"],
        old_read["evaluation_attempt"]
    );
    assert_eq!(new_read["checks"], json!([]));
    let different = project(&read(&mut reader, &old, &new.commit), &new.commit);
    assert!(!different["evaluation_attempt"].is_null());
    assert_eq!(different["checks"], json!([]));
    let failed_read = project(&read(&mut reader, &old, &failed.commit), &failed.commit);
    assert_eq!(
        failed_read["evaluation_attempt"]["id"],
        failed.fence.attempt
    );
    assert_eq!(
        failed_read["evaluation_attempt"]["accepted_status"],
        json!(OutcomeStatus::Failed)
    );
    assert_eq!(failed_read["checks"], json!([]));
    let absent = project(&read(&mut reader, &old, "absent"), "absent");
    assert!(absent["evaluation_attempt"].is_null());
    assert!(absent["checks"].is_null());
    for subject_commit in [&new.commit, "absent"] {
        assert!(
            PostgresTasks::read_catalog_version_check(
                &mut reader,
                &deployment,
                subject_commit,
                &old.id,
                &request.commit,
            )
            .unwrap()
            .is_none()
        );
    }
    let wrong_deployment = Deployment {
        incarnation: "wrong".into(),
        ..deployment.clone()
    };
    assert!(matches!(
        PostgresTasks::read_catalog_version_check(
            &mut reader,
            &wrong_deployment,
            &old.commit,
            &old.id,
            &request.commit,
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        PostgresTasks::read_catalog_version_check(
            &mut reader,
            &deployment,
            &old.commit,
            "not-a-version",
            &request.commit,
        ),
        Err(Error::Rejected(Rejection::Invalid))
    ));

    if let Some(flow) = std::env::var_os("CATALOG_CHECK_INSTALLED_FLOW") {
        let socket_dir = PathBuf::from(std::env::var_os("CATALOG_CHECK_PG_SOCKET").unwrap());
        let profile = socket_dir.parent().unwrap().join("check-operator.json");
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&profile)
            .unwrap();
        let pins = |subject: &NativeMaterialization, evaluation| {
            json!({
                "version": 1,
                "reader": {
                    "socket_dir": socket_dir,
                    "socket_owner_uid": fs::symlink_metadata(&socket_dir).unwrap().uid(),
                    "port": 5432,
                    "database": "catalog_checks",
                    "reader_role": "catalog_check_reader",
                },
                "namespace": deployment.namespace,
                "deployment_incarnation": deployment.incarnation,
                "subject_commit": subject.commit,
                "materialization_id": subject.id,
                "evaluation_commit": evaluation,
            })
        };
        let mut query = |pins: serde_json::Value| {
            file.set_len(0).unwrap();
            file.seek(SeekFrom::Start(0)).unwrap();
            file.write_all(pins.to_string().as_bytes()).unwrap();
            Command::new(&flow)
                .args(["catalog", "check-postgres"])
                .arg(&profile)
                .output()
                .unwrap()
        };
        for (pins, expected) in [
            (pins(&old, request.commit.as_str()), old_read),
            (pins(&new, request.commit.as_str()), new_read),
            (pins(&old, "absent"), absent),
            (pins(&old, failed.commit.as_str()), failed_read),
        ] {
            let result = query(pins);
            assert!(result.status.success(), "{result:?}");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&result.stdout).unwrap(),
                expected,
            );
        }
        for (field, value) in [
            ("subject_commit", json!(new.commit)),
            ("deployment_incarnation", json!("wrong")),
            ("extra", json!(true)),
        ] {
            let mut selection = pins(&old, request.commit.as_str());
            selection[field] = value;
            let result = query(selection);
            assert!(!result.status.success(), "{result:?}");
            assert!(result.stdout.is_empty());
        }
        let mut writable = pins(&old, request.commit.as_str());
        writable["reader"]["reader_role"] = json!("postgres");
        let result = query(writable);
        assert!(!result.status.success(), "{result:?}");
        assert!(result.stdout.is_empty());
    }
}
