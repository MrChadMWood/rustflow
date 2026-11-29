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
}
