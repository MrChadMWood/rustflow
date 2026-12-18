use super::*;
use crate::observation::{indexed, operator, sealed_s3};
use flow_model::{
    identity,
    observation::indexed::{Registration, SealedS3, standard_bundle_digest},
    profile,
};
use flow_store::{Initializer, Snapshot, Store};
use rustix::{
    fs::MemfdFlags,
    net::RecvFlags,
    time::{ClockId, clock_gettime},
};
use serde_json::{Value, json};

#[test]
fn provisioned_observation_turn_accepts_exact_bytes_and_replays_offline() {
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let scratch = std::env::temp_dir().join(format!("observation-operator-{}", std::process::id()));
    std::fs::create_dir(&scratch).unwrap();
    let scratch = Scratch(scratch);
    let path = scratch.0.join("store");
    let offline = scratch.0.join("offline.sock");

    let raw = include_bytes!("../../tests/fixtures/sealed-openlineage.jsonl");
    let digest = identity::blob_digest(raw);
    assert_eq!(raw.len(), 633);
    assert_eq!(
        digest,
        "sha256:0fed740036f4d17a3f2cfe03fb603e0353c77b195b7bc7df1ef218d102bd697f"
    );

    let mut p: Value = serde_json::from_slice(include_bytes!(
        "../../../../profiles/candidates/prepared-python-linux-dx008.json"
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
    let profile_bytes = identity::canonical(&p, limits).unwrap();
    let p = profile::parse(&profile_bytes, true).unwrap();
    let intent = |n| format!("command:r128:{n:032x}");
    let initialized = Initializer::prepare_indexed_observation_development(&path, &intent(1), &p)
        .unwrap()
        .finish()
        .unwrap();
    let workspace = initialized["workspace_id"].as_str().unwrap();
    let artifact = ArtifactRef::s3(
        workspace,
        &digest,
        raw.len() as u64,
        "fixture-bucket",
        "sealed+v/1=",
    )
    .unwrap();
    let support = standard_bundle_digest();
    let registration = Registration::parse(&json!({
        "source":{"schema_version":1,"profile":"SEALED_ATTEMPT/1","source_id":"fixture",
                  "locator_scope":"sealed-managed-s3/1","source_policy_id":"immutable-generation/1",
                  "privacy_policy_id":"EXACT_NONSECRET_OBSERVATION_V1","operational_profile_id":p.profile_id,
                  "producer_registration_id":"operator"},
        "wire":"rf-local-indexed-observation-dev/1","producer_id":"fixture","generation_id":"sealed",
        "head_locator":"sealed-object","producer_order_contract":"rf-generation-u64-order/1",
        "event_key_contract":null,"event_schema_bundle_digest":support,"facet_schema_bundle_digest":support,
        "required_facets":[],"head_policy":"sealed-managed-s3/1","framing":"openlineage-2-0-2-jsonl/1"
    }), p.limits).unwrap();
    let (source, catalog, turn) = (intent(2), intent(3), intent(4));
    let mut store = Store::open(&path, &p).unwrap();
    sealed_s3::register(
        &mut store,
        &source,
        &registration,
        &SealedS3::new(artifact.clone(), 3).unwrap(),
    )
    .unwrap();
    indexed::catalog(&mut store, &catalog, &[json!(source)]).unwrap();
    drop(store);

    let now = clock_gettime(ClockId::Monotonic);
    let cutoff = (now.tv_sec as u64 + 10) * 1_000_000_000 + now.tv_nsec as u64;
    let frame = json!({"version":1,"workspace_path":path,"workspace_id":workspace,
        "profile":std::str::from_utf8(&profile_bytes).unwrap(),"catalog_intent":catalog,
        "source_intent":source,"turn_intent":turn,"provider_path":offline,
        "bucket":"fixture-bucket","provider_uid":1,"task_uid":3,"cutoff_ns":cutoff.to_string()});
    let (receiver, launcher) = pair();
    assert!(operator::read_queued(&receiver).is_err());
    send_packet(
        &launcher,
        serde_json::to_string(&frame).unwrap().as_bytes(),
        &[],
    );
    let frame = operator::read_queued(&receiver).unwrap();

    for (field, value) in [
        ("credentials", json!({"profile":"arbitrary"})),
        ("object_key", json!("unrelated/object")),
        ("version_id", json!("newer-version")),
        ("native_authority", json!(true)),
    ] {
        let mut extended = frame.clone();
        extended[field] = value;
        let rejected = operator::apply(&extended, 2, |_, _, _, _| {
            panic!("must refuse before binding")
        });
        assert_eq!(rejected.unwrap_err().0, "INVALID_FIELDS", "{field}");
    }

    let fd = fs::memfd_create(
        "m501-observation-operator",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )
    .unwrap();
    fs::fchmod(&fd, Mode::from_raw_mode(0o600)).unwrap();
    assert_eq!(rustix::io::write(&fd, raw).unwrap(), raw.len());
    fs::fcntl_add_seals(&fd, SEALS).unwrap();
    send_packet(&launcher, b"{}", &[&fd]);
    assert!(operator::read_queued(&receiver).is_err());
    let mut wrong_source = frame.clone();
    wrong_source["source_intent"] = json!(intent(7));
    assert_eq!(
        operator::apply(&wrong_source, 2, ProviderReadEndpoint::new)
            .unwrap_err()
            .0,
        "OBSERVATION_SCOPE_MISMATCH"
    );
    // Substitute only the connected provider peer. The real request encoder,
    // response verification and journal are used for both replies.
    let object = artifact.s3_object().unwrap();
    let attempt = |frame: &serde_json::Value, reply: &[u8]| {
        let (caller, provider) = pair();
        send_packet(&provider, reply, &[&fd]);
        let result = operator::apply(frame, 2, |path, roles, workspace, bucket| {
            let endpoint = ProviderReadEndpoint::new(path, roles, workspace, bucket)?;
            endpoint.1.replace(Some(caller));
            Ok(endpoint)
        });
        let mut packet = [0; REQUEST_HEADER + MAX_VERSION];
        let (_, n) = net::recv(&provider, &mut packet, RecvFlags::empty()).unwrap();
        assert_eq!(
            &packet[..REQUEST_HEADER],
            &request_header(b"RFG1", &digest, 633).unwrap()
        );
        assert_eq!(&packet[REQUEST_HEADER..n], object.version_id.as_bytes());
        assert_eq!(
            net::recv(&provider, &mut packet, RecvFlags::empty())
                .unwrap()
                .1,
            0
        );
        result
    };
    {
        // A different returned version is an access refusal: it is recorded
        // at the frame's turn intent without bytes or applied progress, so
        // the catalog's fair cursor is not held; the next turn retries.
        let wrong = attempt(&frame, b"RFG2Dnewer-version").unwrap();
        assert_eq!(wrong["source_access"], "UNAVAILABLE_OR_UNVERIFIED");
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let refused = snapshot.observation_intent(&turn).unwrap();
        let d = &refused["record"]["payload"]["data"];
        assert_eq!(d["status"], "POISON");
        assert_eq!(d["retry_key"]["outcome"], "ARTIFACT_IO");
        assert_eq!(d["occurrences"], json!([]));
        assert_eq!(d["capture_bytes"], "");
        let handoff = snapshot
            .indexed_lineage_snapshot(&catalog, &source)
            .unwrap();
        assert_eq!(handoff["latest_source_turn"]["status"], "POISON");
        assert!(handoff["applied_progress"].is_null());
    }
    let turn = intent(5);
    let mut frame = frame;
    frame["turn_intent"] = json!(turn);
    let accepted = attempt(&frame, b"RFG2Dsealed+v/1=").unwrap();
    assert_eq!(accepted["source_access"], "EXACT_VERSION");
    assert_eq!(accepted["native_authority"], false);

    // The real endpoint path never existed, and no connected descriptor is
    // injected for replay. A second GET would fail.
    let replay = operator::apply(&frame, 2, ProviderReadEndpoint::new).unwrap();
    assert_eq!(replay["source_access"], "NOT_REQUIRED");
    assert_eq!(replay["receipt"], accepted["receipt"]);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let retained = snapshot.observation_intent(&turn).unwrap();
    assert_eq!(retained["receipt"], accepted["receipt"]);
    let data = &retained["record"]["payload"]["data"];
    assert_eq!(data["file_witness"]["artifact"], artifact.to_value());
    assert_eq!(data["capture_bytes"], std::str::from_utf8(raw).unwrap());
    let occurrences = data["occurrences"].as_array().unwrap();
    assert_eq!(occurrences.len(), 3);
    let records = raw.strip_suffix(b"\n").unwrap().split(|&b| b == b'\n');
    for ((occurrence, offset), record) in occurrences.iter().zip(["0", "260", "442"]).zip(records) {
        assert_eq!(occurrence["event_offset"], offset);
        assert_eq!(occurrence["event_length"], record.len().to_string());
        assert_eq!(occurrence["payload_digest"], identity::blob_digest(record));
    }
    let view = snapshot.indexed_inspect(&catalog).unwrap();
    assert_eq!(view["native_authority"], false);
    assert!(
        view["diagnostics"]["contexts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["state"] == "COMPLETE")
    );
    let handoff = snapshot
        .indexed_lineage_snapshot(&catalog, &source)
        .unwrap();
    assert_eq!(handoff["scope"], "OBSERVATION_WORKSPACE_ONLY");
    assert_eq!(handoff["source_intent"], source);
    assert_eq!(handoff["latest_source_turn"]["status"], "APPLIED");
    let progress = &handoff["applied_progress"];
    assert_eq!(progress["receipt"]["intent_id"], turn);
    assert_eq!(
        progress["receipt"]["record_id"],
        retained["record"]["record_id"]
    );
    assert_eq!(progress["applied_input_cut"], data["input_cut"]);
    assert_eq!(progress["progress"]["closed"], true);
    assert_eq!(handoff["native_authority"], false);
    assert_eq!(handoff["edge_claims"], json!([])); // This fixture declares no edges.
    assert_eq!(
        snapshot
            .indexed_lineage_snapshot(&catalog, &intent(7))
            .unwrap_err()
            .0,
        "OBSERVATION_SCOPE_MISMATCH"
    );
}
