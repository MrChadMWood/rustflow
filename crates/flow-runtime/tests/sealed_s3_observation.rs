#![cfg(target_os = "linux")]

use flow_model::{
    artifact_ref::ArtifactRef,
    identity,
    observation::indexed::{Registration, SealedS3, standard_bundle_digest},
    profile,
};
use flow_runtime::observation::{indexed, sealed_s3};
use flow_store::{
    Initializer, Snapshot, Store,
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
};
use serde_json::json;
use std::{
    cell::Cell,
    io::{Cursor, Write},
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const BUCKET: &str = "lineage-fixture";
const EVENT: &[u8] = br#"{"schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent","producer":"urn:test","eventTime":"2026-12-01T00:00:00Z","eventType":"COMPLETE","run":{"runId":"00000000-0000-0000-0000-000000000001"},"job":{"namespace":"test","name":"build"}}"#;
const JOB: &[u8] = br#"{"schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent","producer":"urn:test","eventTime":"2026-12-01T00:00:00Z","job":{"namespace":"test","name":"build"}}"#;
const DATASET: &[u8] = br#"{"schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent","producer":"urn:test","eventTime":"2026-12-01T00:00:00Z","dataset":{"namespace":"test","name":"output"}}"#;

// Test-only loopback, fixed fixture credentials. Never installed.
struct Minio {
    port: u16,
    workspace: String,
    gets: Cell<usize>,
    wrong_version: Cell<bool>,
}
type ReadResult = Result<S3VersionRead<Cursor<Vec<u8>>>, S3VersionReadError>;
impl Minio {
    fn request(
        &self,
        method: &str,
        path: &str,
        raw: Option<&[u8]>,
        duration: Duration,
        cap: u64,
    ) -> ReadResult {
        let unverified = S3VersionReadError::Unverified;
        let mut cmd = Command::new("curl");
        cmd.args([
            "-q",
            "--silent",
            "--noproxy",
            "*",
            "--http1.1",
            "--include",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--user",
            "fixture-user:fixture-password",
            "--request",
            method,
        ])
        .args([
            "--max-time",
            &format!("{:.3}", duration.as_secs_f64().max(0.001)),
            "--max-filesize",
            &cap.to_string(),
        ]);
        if raw.is_some() {
            cmd.args([
                "--data-binary",
                "@-",
                "-H",
                "Content-Type: application/xml",
                "-H",
                "Expect:",
            ]);
        }
        let mut child = cmd
            .arg(format!("http://127.0.0.1:{}{path}", self.port))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| unverified)?;
        if let Some(raw) = raw {
            child
                .stdin
                .take()
                .ok_or(unverified)?
                .write_all(raw)
                .map_err(|_| unverified)?;
        }
        let result = child.wait_with_output().map_err(|_| unverified)?;
        if !result.status.success() {
            return Err(unverified);
        }
        let split = result
            .stdout
            .windows(4)
            .position(|v| v == b"\r\n\r\n")
            .ok_or(unverified)?;
        let header = std::str::from_utf8(&result.stdout[..split]).map_err(|_| unverified)?;
        let status = header.split_ascii_whitespace().nth(1).ok_or(unverified)?;
        let body = &result.stdout[split + 4..];
        if status == "404"
            && method == "GET"
            && path.contains("?versionId=")
            && body
                .windows(b"<Code>NoSuchVersion</Code>".len())
                .any(|v| v == b"<Code>NoSuchVersion</Code>")
        {
            return Err(S3VersionReadError::MissingVersion);
        }
        if !matches!(status, "200" | "204") {
            return Err(unverified);
        }
        let version = header
            .lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(n, _)| n.eq_ignore_ascii_case("x-amz-version-id"))
            .map(|(_, v)| v.trim().to_owned());
        Ok(S3VersionRead {
            returned_version_id: version,
            body: Cursor::new(body.to_vec()),
        })
    }

    fn put(&self, path: &str, raw: &[u8]) -> Option<String> {
        self.request("PUT", path, Some(raw), Duration::from_secs(2), 4096)
            .unwrap()
            .returned_version_id
    }

    fn delete(&self, path: &str, version: &str) {
        self.request(
            "DELETE",
            &format!("{path}?versionId={version}"),
            None,
            Duration::from_secs(2),
            4096,
        )
        .unwrap();
    }
}
impl S3VersionReader for Minio {
    type Body = Cursor<Vec<u8>>;
    fn workspace(&self) -> &str {
        &self.workspace
    }
    fn bucket(&self) -> &str {
        BUCKET
    }
    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> ReadResult {
        assert!(version.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'));
        self.gets.set(self.gets.get() + 1);
        let path = if self.wrong_version.get() {
            format!("/{BUCKET}/{key}")
        } else {
            format!("/{BUCKET}/{key}?versionId={version}")
        };
        self.request(
            "GET",
            &path,
            None,
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(2)),
            byte_limit.saturating_add(1).max(4096),
        )
    }
}

fn intent(n: u64) -> String {
    format!("command:r128:{n:032x}")
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

fn add_catalog_at(
    store: &mut Store<'_>,
    p: &profile::OperationalProfile,
    n: u64,
    artifact: &ArtifactRef,
) {
    let r = Registration::parse(&json!({"source":{"schema_version":1,"profile":"SEALED_ATTEMPT/1","source_id":"managed-source","locator_scope":"sealed-managed-s3/1","source_policy_id":"immutable-generation/1","privacy_policy_id":"EXACT_NONSECRET_OBSERVATION_V1","operational_profile_id":p.profile_id,"producer_registration_id":"trusted-fixture"},"wire":"rf-local-indexed-observation-dev/1","producer_id":"fixture","generation_id":format!("generation-{n}"),"head_locator":"sealed-object","producer_order_contract":"rf-generation-u64-order/1","event_key_contract":null,"event_schema_bundle_digest":standard_bundle_digest(),"facet_schema_bundle_digest":standard_bundle_digest(),"required_facets":[],"head_policy":"sealed-managed-s3/1","framing":"openlineage-2-0-2-jsonl/1"}), p.limits).unwrap();
    sealed_s3::register(
        store,
        &intent(n),
        &r,
        &SealedS3::new(artifact.clone(), 3).unwrap(),
    )
    .unwrap();
    indexed::catalog(store, &intent(n + 1), &[json!(intent(n))]).unwrap();
}

#[test]
#[ignore = "requires a fresh disposable loopback MinIO on RUSTFLOW_OBSERVATION_MINIO_PORT"]
fn sealed_exact_version_uses_observation_journal() {
    let root = PathBuf::from(
        std::env::var_os("RUSTFLOW_OBSERVATION_TEST_ROOT").expect("fresh private directory"),
    );
    let workspace_path = root.join("workspace");
    let mut p = serde_json::from_slice::<serde_json::Value>(include_bytes!(
        "../../../profiles/candidates/prepared-python-linux-dx008.json"
    ))
    .unwrap();
    let limits = flow_model::Limits {
        bytes: 32768,
        depth: 16,
        nodes: 1024,
        integer_digits: 20,
    };
    p["limits"]["observation_invocation_work"] = json!("50000");
    p["limits"]["parser_work"] = json!("8000000");
    p.as_object_mut().unwrap().remove("profile_id");
    p["profile_id"] = json!(identity::content_id("profile", &p, limits).unwrap());
    let p = profile::parse(&identity::canonical(&p, limits).unwrap(), true).unwrap();
    let initialized =
        Initializer::prepare_indexed_observation_development(&workspace_path, &intent(1), &p)
            .unwrap()
            .finish()
            .unwrap();
    let reader = Minio {
        port: std::env::var("RUSTFLOW_OBSERVATION_MINIO_PORT")
            .unwrap()
            .parse()
            .unwrap(),
        workspace: initialized["workspace_id"].as_str().unwrap().to_owned(),
        gets: Cell::new(0),
        wrong_version: Cell::new(false),
    };
    let payload = [EVENT, b"\n", JOB, b"\n", DATASET, b"\n"].concat();
    let digest = identity::blob_digest(&payload);
    let artifact = |version: &str| {
        ArtifactRef::s3(
            &reader.workspace,
            &digest,
            payload.len() as u64,
            BUCKET,
            version,
        )
        .unwrap()
    };
    let key = artifact("unused").s3_object().unwrap().key;
    let path = format!("/{BUCKET}/{key}");
    reader.put(&format!("/{BUCKET}"), b"");
    reader.put(&format!("/{BUCKET}?versioning"), b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>");
    let original = reader.put(&path, &payload).unwrap();
    let missing = reader.put(&path, &payload).unwrap();
    let corrupt = reader.put(&path, &vec![b'x'; payload.len()]).unwrap();
    reader.delete(&path, &missing);
    let mut store = Store::open(&workspace_path, &p).unwrap();
    add_catalog_at(&mut store, &p, 2, &artifact(&original));
    assert_eq!(
        sealed_s3::step(&mut store, &intent(4), &intent(3), &reader, Instant::now())
            .unwrap_err()
            .0,
        "ARTIFACT_DEADLINE"
    );
    assert_eq!(reader.gets.get(), 0);
    reader.wrong_version.set(true);
    assert_eq!(
        sealed_s3::step(&mut store, &intent(4), &intent(3), &reader, deadline())
            .unwrap_err()
            .0,
        "ARTIFACT_OBJECT_MISMATCH"
    );
    reader.wrong_version.set(false);
    let applied = sealed_s3::step(&mut store, &intent(4), &intent(3), &reader, deadline()).unwrap();
    assert_eq!(applied["source_access"], "EXACT_VERSION");
    let retained = &applied["turn"]["record"]["payload"]["data"];
    assert_eq!(
        retained["file_witness"]["artifact"],
        artifact(&original).to_value()
    );
    assert_eq!(retained["occurrences"][0]["event_offset"], "0");
    assert_eq!(retained["occurrences"].as_array().unwrap().len(), 3);
    assert_eq!(
        retained["occurrences"][0]["payload_digest"],
        identity::blob_digest(EVENT)
    );
    assert_eq!(
        retained["capture_bytes"],
        std::str::from_utf8(&payload).unwrap()
    );
    reader.delete(&path, &original);
    drop(store);
    let mut store = Store::open(&workspace_path, &p).unwrap();
    let repeated =
        sealed_s3::step(&mut store, &intent(4), &intent(3), &reader, Instant::now()).unwrap();
    assert_eq!(repeated["turn"], applied["turn"]);
    assert_eq!(repeated["source_access"], "NOT_REQUIRED");
    assert_eq!(reader.gets.get(), 2);
    drop(store);
    let snapshot = Snapshot::open(&workspace_path, &p).unwrap();
    let view = snapshot.indexed_inspect(&intent(3)).unwrap();
    assert_eq!(view["native_authority"], false);
    assert_eq!(view["projection"].as_array().unwrap().len(), 3);
    assert!(
        view["diagnostics"]["contexts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["state"] == "COMPLETE")
    );
    drop(snapshot);
    for (registration, version, error) in [
        (5, &missing, "ARTIFACT_UNAVAILABLE"),
        (8, &corrupt, "ARTIFACT_DIGEST_MISMATCH"),
    ] {
        let mut store = Store::open(&workspace_path, &p).unwrap();
        add_catalog_at(&mut store, &p, registration, &artifact(version));
        assert_eq!(
            sealed_s3::step(
                &mut store,
                &intent(registration + 2),
                &intent(registration + 1),
                &reader,
                deadline()
            )
            .unwrap_err()
            .0,
            error
        );
        drop(store);
        let snapshot = Snapshot::open(&workspace_path, &p).unwrap();
        assert_eq!(
            snapshot.indexed_inspect(&intent(registration + 1)).unwrap()["projection"],
            json!([])
        );
        assert!(
            snapshot
                .observation_intent(&intent(registration + 2))
                .is_err()
        );
    }
    assert_eq!(reader.gets.get(), 4);
}
