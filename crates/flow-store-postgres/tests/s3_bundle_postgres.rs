use std::{
    io::{Cursor, Write},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use flow_model::{
    Error as ArtifactError,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands,
    },
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReader};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "native-fixture";
const CONTENT: &[u8] = b"exact prior version";

struct Minio {
    endpoint: String,
    latest_instead: bool,
}

impl Minio {
    // Test transport only: fixed loopback address, fixture credentials and bounded responses.
    fn request(
        &self,
        method: &str,
        path: &str,
        data: Option<&[u8]>,
    ) -> Result<S3VersionRead<Cursor<Vec<u8>>>, ArtifactError> {
        let error = ArtifactError("FIXTURE_S3_IO");
        let mut curl = Command::new("curl");
        curl.args([
            "-q",
            "--silent",
            "--fail",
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
            "fixture-user:fixture-password",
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
        let version = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-version-id"))
            .map(|(_, value)| value.trim().to_owned());
        Ok(S3VersionRead {
            returned_version_id: version,
            body: Cursor::new(response.stdout[split + 4..].to_vec()),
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
    ) -> Result<S3VersionRead<Self::Body>, ArtifactError> {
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

fn verify_materialization_batch(
    admin: &mut Client,
    store: &mut PostgresTasks,
    reader: &Minio,
    worker: &str,
) {
    use flow_model::result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence,
    };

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
    store
        .submit_materialized_outputs(&invocation, &contract)
        .unwrap();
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
        outcome: b.outcome_digest(),
    };
    let request = command(&complete);
    let deadline = || Instant::now() + Duration::from_secs(10);
    let latest = Minio {
        endpoint: reader.endpoint.clone(),
        latest_instead: true,
    };
    assert!(matches!(
        store.complete_s3_materializations(&request, &complete, &latest, 10, deadline()),
        Err(Error::Artifact(ArtifactError("ARTIFACT_OBJECT_MISMATCH")))
    ));
    assert!(matches!(
        store.complete_s3_materializations(&command(&partial), &partial, reader, 10, deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_s3_materializations(&request, &complete, reader, 8, deadline()),
        Err(Error::Artifact(ArtifactError("RESOURCE_LIMIT")))
    ));
    assert!(matches!(
        store.complete(&request),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_batch_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
        OR NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE task = NEW.task AND released)
        THEN RAISE EXCEPTION 'commit writes missing'; END IF;
        RAISE EXCEPTION 'fixture rollback' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_batch_failure AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_batch_failure();").unwrap();
    let Err(Error::Database(error)) =
        store.complete_s3_materializations(&request, &complete, reader, 10, deadline())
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
    let receipt = store
        .complete_s3_materializations(&request, &complete, reader, 10, deadline())
        .unwrap();
    let records = fresh.materializations(&request.commit).unwrap();
    assert_eq!(records.len(), outputs.len());
    assert_ne!(records[0].id, records[1].id);
    for (record, output) in records.iter().zip(outputs) {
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
    assert_eq!(
        fresh
            .complete_s3_materializations(&request, &complete, reader, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
}

#[test]
#[ignore = "run via tools/test-native-postgres.sh --with-minio"]
fn exact_s3_version_is_accepted_with_the_fenced_result() {
    let mut minio = Minio {
        endpoint: std::env::var("RUSTFLOW_TEST_MINIO").unwrap(),
        latest_instead: false,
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
    verify_materialization_batch(&mut admin, &mut store, &minio, &worker);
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
    let passive = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let records = passive.materializations("s3-batch").unwrap();
    assert_eq!(records.len(), 2);
    let bundle = passive.lookup_bundle("s3-batch").unwrap().unwrap();
    let receipt = passive.lookup("s3-batch").unwrap().unwrap();
    PostgresTasks::activate_restore(&mut admin, &copied, &activated).unwrap();
    let mut fresh = PostgresTasks::attach(client(), activated).unwrap();
    assert_eq!(fresh.materializations("s3-batch").unwrap(), records);
    let unreachable = Minio {
        endpoint: String::new(),
        latest_instead: false,
    };
    assert_eq!(
        fresh
            .complete_s3_materializations(
                &receipt.completion,
                &bundle,
                &unreachable,
                0,
                Instant::now()
            )
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(10).unwrap().is_empty());
}
