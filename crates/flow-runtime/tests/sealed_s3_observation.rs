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
const PAYLOAD: &[u8] = include_bytes!("fixtures/sealed-openlineage.jsonl");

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
    let payload = PAYLOAD;
    let digest = identity::blob_digest(payload);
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
    let original = reader.put(&path, payload).unwrap();
    let missing = reader.put(&path, payload).unwrap();
    let corrupt = reader.put(&path, &vec![b'x'; payload.len()]).unwrap();
    reader.delete(&path, &missing);
    let mut store = Store::open(&workspace_path, &p).unwrap();
    add_catalog_at(&mut store, &p, 2, &artifact(&original));
    // Access failures record a retryable refusal without applying anything;
    // the next turn of the same source repeats the exact-version GET.
    let refused = |turn: serde_json::Value, outcome: &str| {
        let d = &turn["turn"]["record"]["payload"]["data"];
        assert_eq!(turn["source_access"], "UNAVAILABLE_OR_UNVERIFIED");
        assert_eq!(d["status"], "POISON");
        assert_eq!(d["retry_key"]["outcome"], outcome);
        assert_eq!(d["occurrences"], json!([]));
        assert_eq!(d["capture_bytes"], "");
    };
    refused(
        sealed_s3::step(&mut store, &intent(20), &intent(3), &reader, Instant::now()).unwrap(),
        "ARTIFACT_DEADLINE",
    );
    assert_eq!(reader.gets.get(), 0);
    reader.wrong_version.set(true);
    refused(
        sealed_s3::step(&mut store, &intent(21), &intent(3), &reader, deadline()).unwrap(),
        "ARTIFACT_OBJECT_MISMATCH",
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
        identity::blob_digest(payload.split(|&byte| byte == b'\n').next().unwrap())
    );
    assert_eq!(
        retained["capture_bytes"],
        std::str::from_utf8(payload).unwrap()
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
        refused(
            sealed_s3::step(
                &mut store,
                &intent(registration + 2),
                &intent(registration + 1),
                &reader,
                deadline(),
            )
            .unwrap(),
            error,
        );
        drop(store);
        let snapshot = Snapshot::open(&workspace_path, &p).unwrap();
        assert_eq!(
            snapshot.indexed_inspect(&intent(registration + 1)).unwrap()["projection"],
            json!([])
        );
    }
    assert_eq!(reader.gets.get(), 4);
}

fn register_sealed(
    store: &mut Store<'_>,
    p: &profile::OperationalProfile,
    n: u64,
    artifact: &ArtifactRef,
    frames: u64,
) {
    let r = Registration::parse(&json!({"source":{"schema_version":1,"profile":"SEALED_ATTEMPT/1","source_id":format!("managed-source-{n}"),"locator_scope":"sealed-managed-s3/1","source_policy_id":"immutable-generation/1","privacy_policy_id":"EXACT_NONSECRET_OBSERVATION_V1","operational_profile_id":p.profile_id,"producer_registration_id":"trusted-fixture"},"wire":"rf-local-indexed-observation-dev/1","producer_id":"fixture","generation_id":format!("generation-{n}"),"head_locator":"sealed-object","producer_order_contract":"rf-generation-u64-order/1","event_key_contract":null,"event_schema_bundle_digest":standard_bundle_digest(),"facet_schema_bundle_digest":standard_bundle_digest(),"required_facets":[],"head_policy":"sealed-managed-s3/1","framing":"openlineage-2-0-2-jsonl/1"}), p.limits).unwrap();
    sealed_s3::register(
        store,
        &intent(n),
        &r,
        &SealedS3::new(artifact.clone(), frames).unwrap(),
    )
    .unwrap();
}

// In-process exact-version reader for the transport-independent journal path.
// The verifier still checks the returned version, byte count and digest.
struct Versions {
    workspace: String,
    objects: Vec<(String, Vec<u8>)>,
    gets: Cell<usize>,
}
impl S3VersionReader for Versions {
    type Body = Cursor<Vec<u8>>;
    fn workspace(&self) -> &str {
        &self.workspace
    }
    fn bucket(&self) -> &str {
        BUCKET
    }
    fn get_version(
        &self,
        _key: &str,
        version: &str,
        _limit: u64,
        _deadline: Instant,
    ) -> ReadResult {
        self.gets.set(self.gets.get() + 1);
        let (_, body) = self.objects.iter().find(|(v, _)| v == version).unwrap();
        Ok(S3VersionRead {
            returned_version_id: Some(version.to_owned()),
            body: Cursor::new(body.clone()),
        })
    }
}

/// R32-G: a sealed object whose exact verified bytes end in a partial record
/// or contain an invalid record is refused once, without applying its valid
/// prefix. Its retained refusal advances the fair turn cursor so another
/// sealed source in the same catalog still applies, and later turns for the
/// refused seal neither GET nor reparse it. A later object with older-dated
/// START/OTHER events is admitted by publication order and keeps COMPLETE.
#[test]
fn sealed_invalid_content_is_retained_poison_and_does_not_block_the_catalog() {
    let root = tempfile_root();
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
    let workspace = initialized["workspace_id"].as_str().unwrap().to_owned();
    let mut partial = PAYLOAD.to_vec();
    partial.extend_from_slice(b"{\"schemaURL\":");
    let first = PAYLOAD.split(|&byte| byte == b'\n').next().unwrap();
    let mut invalid = first.to_vec();
    invalid.extend_from_slice(b"\n{\"schemaURL\":12}\n");
    // A later sealed object delivers an older-dated START and OTHER for the
    // run whose COMPLETE was already applied: publication order, not event
    // time, admits it, and the terminal state is not erased.
    let complete = std::str::from_utf8(first).unwrap();
    let late = format!(
        "{}\n{}\n",
        complete
            .replace("2026-12-01", "2026-11-01")
            .replace("COMPLETE", "START"),
        complete
            .replace("2026-12-01", "2026-10-01")
            .replace("COMPLETE", "OTHER"),
    );
    let objects = vec![
        ("partial".to_owned(), partial),
        ("invalid".to_owned(), invalid),
        ("valid".to_owned(), PAYLOAD.to_vec()),
        ("late".to_owned(), late.into_bytes()),
    ];
    let reference = |version: &str, body: &[u8]| {
        ArtifactRef::s3(
            &workspace,
            &identity::blob_digest(body),
            body.len() as u64,
            BUCKET,
            version,
        )
        .unwrap()
    };
    let mut store = Store::open(&workspace_path, &p).unwrap();
    for (n, (version, body), frames) in [
        (2, &objects[0], 4),
        (3, &objects[1], 2),
        (4, &objects[2], 3),
        (6, &objects[3], 2),
    ] {
        register_sealed(&mut store, &p, n, &reference(version, body), frames);
    }
    let catalog = intent(5);
    indexed::catalog(
        &mut store,
        &catalog,
        &[
            json!(intent(2)),
            json!(intent(3)),
            json!(intent(4)),
            json!(intent(6)),
        ],
    )
    .unwrap();
    let reader = Versions {
        workspace: workspace.clone(),
        objects,
        gets: Cell::new(0),
    };
    let step = |store: &mut Store<'_>, n| {
        sealed_s3::step(store, &intent(n), &catalog, &reader, deadline())
            .unwrap_or_else(|e| panic!("turn {n}: {e:?}"))
    };
    let data = |turn: &serde_json::Value| turn["turn"]["record"]["payload"]["data"].clone();
    let partial_turn = step(&mut store, 10);
    let invalid_turn = step(&mut store, 11);
    for (turn, source, outcome) in [
        (&partial_turn, 2, "OBSERVATION_TRUNCATED_FRAME"),
        (&invalid_turn, 3, "INVALID_OBSERVATION_EVENT"),
    ] {
        assert_eq!(turn["source_access"], "EXACT_VERSION");
        let d = data(turn);
        assert_eq!(d["source_intent"], intent(source));
        assert_eq!(d["status"], "POISON");
        assert_eq!(d["retry_key"]["outcome"], outcome);
        assert_eq!(d["occurrences"], json!([]));
        assert_eq!(d["capture_bytes"], "");
        assert_eq!(d["projection_delta"], json!([]));
    }
    let applied = step(&mut store, 12);
    assert_eq!(data(&applied)["status"], "APPLIED");
    assert_eq!(data(&applied)["source_intent"], intent(4));
    let delayed = step(&mut store, 14);
    assert_eq!(data(&delayed)["status"], "APPLIED");
    assert_eq!(data(&delayed)["source_intent"], intent(6));
    assert_eq!(data(&delayed)["occurrences"].as_array().unwrap().len(), 2);
    assert_eq!(reader.gets.get(), 4);
    let unchanged = step(&mut store, 13);
    assert_eq!(unchanged["source_access"], "NOT_REQUIRED");
    assert_eq!(data(&unchanged)["status"], "POISON_UNCHANGED");
    assert_eq!(data(&unchanged)["disposition_intent"], intent(10));
    assert_eq!(
        data(&unchanged)["retry_key"],
        data(&partial_turn)["retry_key"]
    );
    assert_eq!(reader.gets.get(), 4);
    let replay = step(&mut store, 10);
    assert_eq!(replay["source_access"], "NOT_REQUIRED");
    assert_eq!(replay["turn"], partial_turn["turn"]);
    assert_eq!(reader.gets.get(), 4);
    // The local directory route cannot adopt a sealed refusal.
    assert_eq!(
        indexed::step(&mut store, &intent(10), &catalog, &root.join("absent"))
            .unwrap_err()
            .0,
        "OBSERVATION_SCOPE_MISMATCH"
    );
    drop(store);
    let snapshot = Snapshot::open(&workspace_path, &p).unwrap();
    let view = snapshot.indexed_inspect(&catalog).unwrap();
    assert_eq!(view["native_authority"], false);
    // Only the valid seal's three records are projected; neither refused
    // object's valid first record is visible.
    let witnesses: Vec<_> = view["projection"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row["alternatives"].as_array().unwrap())
        .flat_map(|alt| alt["physical_witnesses"].as_array().unwrap())
        .map(|w| w[0].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        witnesses
            .iter()
            .filter(|s| *s == "managed-source-4")
            .count(),
        3
    );
    assert_eq!(
        witnesses
            .iter()
            .filter(|s| *s == "managed-source-6")
            .count(),
        2
    );
    assert_eq!(witnesses.len(), 5);
    let [state] = view["diagnostics"]["contexts"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("one reported run")
    };
    assert_eq!(state["state"], "COMPLETE");
    assert_eq!(state["terminal_conflict"], false);
    drop(snapshot);
    std::fs::remove_dir_all(&root).unwrap();
}

// Exact-version reader whose responses are scripted per GET: a transport
// failure, another returned version, corrupt bytes, or the exact bytes.
#[derive(Clone, Copy, Debug)]
enum Reply {
    Down,
    OtherVersion,
    Corrupt,
    Exact,
}
struct Scripted {
    workspace: String,
    body: Vec<u8>,
    script: std::cell::RefCell<std::collections::VecDeque<Reply>>,
    gets: Cell<usize>,
}
impl S3VersionReader for Scripted {
    type Body = Cursor<Vec<u8>>;
    fn workspace(&self) -> &str {
        &self.workspace
    }
    fn bucket(&self) -> &str {
        BUCKET
    }
    fn get_version(
        &self,
        _key: &str,
        version: &str,
        _limit: u64,
        _deadline: Instant,
    ) -> ReadResult {
        self.gets.set(self.gets.get() + 1);
        let reply = self.script.borrow_mut().pop_front().expect("scripted GET");
        let mut body = self.body.clone();
        let returned = match reply {
            Reply::Down => return Err(S3VersionReadError::Unverified),
            Reply::OtherVersion => "another-version".to_owned(),
            Reply::Corrupt => {
                body[0] ^= 1;
                version.to_owned()
            }
            Reply::Exact => version.to_owned(),
        };
        Ok(S3VersionRead {
            returned_version_id: Some(returned),
            body: Cursor::new(body),
        })
    }
}

fn private_profile() -> profile::OperationalProfile {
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
    profile::parse(&identity::canonical(&p, limits).unwrap(), true).unwrap()
}

/// R32-G: a transport, version or digest failure of one sealed source records
/// a retryable refusal (no capture, occurrences, projection or progress) that
/// advances the fair turn cursor, so another source in the same catalog is
/// applied meanwhile. Each later turn of the failing source repeats the exact
/// GET: the same failure is POISON_UNCHANGED, a different failure is a new
/// refusal, and once the exact version verifies it is applied in full. After
/// a seal is applied its later turns are CLOSED without another GET.
#[test]
fn sealed_access_failure_is_retryable_and_does_not_block_other_sources() {
    let root = tempfile_root();
    let workspace_path = root.join("workspace");
    let p = private_profile();
    let initialized =
        Initializer::prepare_indexed_observation_development(&workspace_path, &intent(1), &p)
            .unwrap()
            .finish()
            .unwrap();
    let workspace = initialized["workspace_id"].as_str().unwrap().to_owned();
    let reference = |version: &str| {
        ArtifactRef::s3(
            &workspace,
            &identity::blob_digest(PAYLOAD),
            PAYLOAD.len() as u64,
            BUCKET,
            version,
        )
        .unwrap()
    };
    let mut store = Store::open(&workspace_path, &p).unwrap();
    register_sealed(&mut store, &p, 2, &reference("flaky"), 3);
    register_sealed(&mut store, &p, 3, &reference("steady"), 3);
    let catalog = intent(4);
    indexed::catalog(&mut store, &catalog, &[json!(intent(2)), json!(intent(3))]).unwrap();
    use Reply::*;
    let reader = Scripted {
        workspace: workspace.clone(),
        body: PAYLOAD.to_vec(),
        // flaky: Down, (steady: Exact), flaky: Down, OtherVersion, Corrupt, Exact
        script: std::cell::RefCell::new([Down, Exact, Down, OtherVersion, Corrupt, Exact].into()),
        gets: Cell::new(0),
    };
    let data = |turn: &serde_json::Value| turn["turn"]["record"]["payload"]["data"].clone();
    let step = |store: &mut Store<'_>, n| {
        let mut capture = |r: &ArtifactRef| {
            flow_store::artifact_verification::read_configured_s3_version(
                &reader,
                r,
                r.byte_count(),
                deadline(),
            )
        };
        sealed_s3::step_catalog(store, &intent(n), &catalog, None, Some(&mut capture))
            .unwrap_or_else(|e| panic!("turn {n}: {e:?}"))
    };
    let expect = |turn: &serde_json::Value, source, status: &str, outcome: Option<&str>| {
        let d = data(turn);
        assert_eq!(d["source_intent"], intent(source), "{d}");
        assert_eq!(d["status"], status, "{d}");
        if let Some(outcome) = outcome {
            assert_eq!(d["retry_key"]["outcome"], outcome, "{d}");
            assert_eq!(
                d["retry_key"]["object"]["access"],
                "UNAVAILABLE_OR_UNVERIFIED"
            );
            assert_eq!(d["occurrences"], json!([]));
            assert_eq!(d["capture_bytes"], "");
            assert_eq!(d["projection_delta"], json!([]));
            assert!(d.get("raw_ack").is_none());
        }
    };
    let first = step(&mut store, 10);
    expect(&first, 2, "POISON", Some("ARTIFACT_IO"));
    assert_eq!(first["source_access"], "UNAVAILABLE_OR_UNVERIFIED");
    // The other source is not held behind the failing one.
    let steady = step(&mut store, 11);
    expect(&steady, 3, "APPLIED", None);
    assert_eq!(data(&steady)["occurrences"].as_array().unwrap().len(), 3);
    let again = step(&mut store, 12);
    expect(&again, 2, "POISON_UNCHANGED", Some("ARTIFACT_IO"));
    assert_eq!(data(&again)["disposition_intent"], intent(10));
    assert_eq!(reader.gets.get(), 3, "the same failure is still retried");
    let closed = step(&mut store, 13);
    expect(&closed, 3, "CLOSED", None);
    assert_eq!(closed["source_access"], "NOT_REQUIRED");
    assert_eq!(reader.gets.get(), 3, "a closed seal is not read again");
    expect(
        &step(&mut store, 14),
        2,
        "POISON",
        Some("ARTIFACT_OBJECT_MISMATCH"),
    );
    expect(&step(&mut store, 15), 3, "CLOSED", None);
    expect(
        &step(&mut store, 16),
        2,
        "POISON",
        Some("ARTIFACT_DIGEST_MISMATCH"),
    );
    expect(&step(&mut store, 17), 3, "CLOSED", None);
    // Exact replay of a recorded refusal neither reads nor changes it.
    let replay = step(&mut store, 10);
    assert_eq!(replay["turn"], first["turn"]);
    assert_eq!(replay["source_access"], "NOT_REQUIRED");
    assert_eq!(reader.gets.get(), 5);
    // Once the exact version verifies, the whole seal is applied.
    let recovered = step(&mut store, 18);
    expect(&recovered, 2, "APPLIED", None);
    assert_eq!(recovered["source_access"], "EXACT_VERSION");
    assert_eq!(data(&recovered)["occurrences"].as_array().unwrap().len(), 3);
    assert_eq!(
        data(&recovered)["capture_bytes"],
        std::str::from_utf8(PAYLOAD).unwrap()
    );
    expect(&step(&mut store, 19), 3, "CLOSED", None);
    expect(&step(&mut store, 20), 2, "CLOSED", None);
    assert_eq!(reader.gets.get(), 6);
    assert!(reader.script.borrow().is_empty());
    // Without a configured reader a sealed turn commits nothing.
    assert_eq!(
        sealed_s3::step_catalog(&mut store, &intent(21), &catalog, Some(&root), None)
            .unwrap_err()
            .0,
        "OBSERVATION_SOURCE_NOT_CONFIGURED"
    );
    drop(store);
    let snapshot = Snapshot::open(&workspace_path, &p).unwrap();
    assert!(snapshot.observation_intent(&intent(21)).is_err());
    for source in [2, 3] {
        let lineage = snapshot
            .indexed_lineage_snapshot(&catalog, &intent(source))
            .unwrap();
        let applied = &lineage["applied_progress"];
        assert_eq!(
            applied["receipt"]["intent_id"],
            intent(if source == 2 { 18 } else { 11 }),
            "{lineage}"
        );
    }
    drop(snapshot);
    std::fs::remove_dir_all(&root).unwrap();
}

fn tempfile_root() -> PathBuf {
    let base = std::env::var_os("TMPDIR").map_or_else(std::env::temp_dir, PathBuf::from);
    for n in 0.. {
        let root = base.join(format!("rf-sealed-poison-{}-{n}", std::process::id()));
        if std::fs::create_dir(&root).is_ok() {
            return root;
        }
    }
    unreachable!()
}
