#![cfg(target_os = "linux")]

//! Fixture-only setup and authenticated inspection. Ingestion is performed
//! exclusively by the installed operator executable.
use flow_model::{
    artifact_ref::ArtifactRef,
    identity,
    observation::indexed::{Registration, SealedS3, standard_bundle_digest},
    profile,
};
use flow_runtime::observation::{indexed, sealed_s3};
use flow_store::{Initializer, Snapshot, Store};
use serde_json::{Value, json};
use std::{io::Read, path::Path};

#[test]
#[ignore = "controlled by tools.tests.installed_observation_reader"]
fn installed_observation_setup() {
    let mut request = String::new();
    std::io::stdin()
        .take(8193)
        .read_to_string(&mut request)
        .unwrap();
    assert!(request.len() <= 8192);
    let args: Value = serde_json::from_str(&request).unwrap();
    let dir = Path::new(args["workspace_path"].as_str().unwrap());
    let mut p: Value = serde_json::from_slice(include_bytes!(
        "../../../profiles/candidates/prepared-python-linux-dx008.json"
    ))
    .unwrap();
    let limits = flow_model::Limits {
        bytes: 32768,
        depth: 16,
        nodes: 1024,
        integer_digits: 20,
    };
    p["limits"]["observation_object_bytes"] = json!("16384");
    p["limits"]["observation_frame_bytes"] = json!("16384");
    p["limits"]["observation_staging_bytes"] = json!("65536");
    p["limits"]["observation_invocation_work"] = json!("300000");
    p["limits"]["parser_work"] = json!("32000000");
    p["limits"]["parser_memory_bytes"] = json!("268435456");
    p["limits"]["reader_lifetime_ms"] = json!("10000");
    p.as_object_mut().unwrap().remove("profile_id");
    p["profile_id"] = json!(identity::content_id("profile", &p, limits).unwrap());
    let raw_profile = identity::canonical(&p, limits).unwrap();
    let profile = profile::parse(&raw_profile, true).unwrap();
    let intent = |n| format!("command:r128:{n:032x}");
    let out = match args["phase"].as_str().unwrap() {
        "init" => {
            let initialized =
                Initializer::prepare_indexed_observation_development(dir, &intent(1), &profile)
                    .unwrap()
                    .finish()
                    .unwrap();
            json!({"workspace_id":initialized["workspace_id"],"profile":std::str::from_utf8(&raw_profile).unwrap()})
        }
        "register" => {
            // Only the deployment-owned fixture driver writes this pipe. A
            // structurally valid version is not proof of any PUT by itself.
            assert_eq!(args.as_object().unwrap().len(), 3);
            let acknowledged = &args["artifact"];
            assert_eq!(acknowledged.as_object().unwrap().len(), 5);
            let payload = include_bytes!("fixtures/installed-openlineage.jsonl");
            assert_eq!(acknowledged["blob_digest"], identity::blob_digest(payload));
            assert_eq!(acknowledged["byte_count"], payload.len());
            let artifact = ArtifactRef::s3(
                acknowledged["workspace_id"].as_str().unwrap(),
                acknowledged["blob_digest"].as_str().unwrap(),
                acknowledged["byte_count"].as_u64().unwrap(),
                acknowledged["bucket"].as_str().unwrap(),
                acknowledged["version_id"].as_str().unwrap(),
            )
            .unwrap();
            let support = standard_bundle_digest();
            let registration = Registration::parse(&json!({
                "source":{"schema_version":1,"profile":"SEALED_ATTEMPT/1","source_id":"fixture",
                          "locator_scope":"sealed-managed-s3/1","source_policy_id":"immutable-generation/1",
                          "privacy_policy_id":"EXACT_NONSECRET_OBSERVATION_V1","operational_profile_id":profile.profile_id,
                          "producer_registration_id":"operator"},
                "wire":"rf-local-indexed-observation-dev/1","producer_id":"fixture","generation_id":"sealed",
                "head_locator":"sealed-object","producer_order_contract":"rf-generation-u64-order/1",
                "event_key_contract":null,"event_schema_bundle_digest":support,"facet_schema_bundle_digest":support,
                "required_facets":[],"head_policy":"sealed-managed-s3/1","framing":"openlineage-2-0-2-jsonl/1"
            }), profile.limits).unwrap();
            let (source, catalog, turn) = (intent(2), intent(3), intent(4));
            let mut store = Store::open(dir, &profile).unwrap();
            let seal = SealedS3::new(artifact, 4).unwrap();
            let registered =
                sealed_s3::register(&mut store, &source, &registration, &seal).unwrap();
            assert_eq!(
                registered["record"]["payload"]["data"]["root"],
                seal.witness()
            );
            indexed::catalog(&mut store, &catalog, &[json!(source)]).unwrap();
            json!({"source_intent":source,"catalog_intent":catalog,"turn_intent":turn})
        }
        "inspect" => {
            let snapshot = Snapshot::open(dir, &profile).unwrap();
            let turn_id = args["turn_intent"].as_str().unwrap();
            let catalog_id = args["catalog_intent"].as_str().unwrap();
            let turn = snapshot.observation_intent(turn_id).unwrap();
            let d = &turn["record"]["payload"]["data"];
            assert_eq!(d["catalog_intent"], catalog_id);
            let ack = snapshot
                .observation_intent(d["raw_ack"].as_str().unwrap())
                .unwrap();
            assert_eq!(ack["record"]["payload"]["kind"], "IRAW");
            let capture = &ack["record"]["payload"]["data"];
            assert_eq!(capture["parent_intent"], turn_id);
            for key in [
                "discovery_intent",
                "segment_index",
                "file_witness",
                "capture_bytes",
            ] {
                assert_eq!(capture[key], d[key], "{key}");
            }
            let view = snapshot.indexed_inspect(catalog_id).unwrap();
            assert_eq!(view["native_authority"], false);
            json!({"turn":turn,"view":view})
        }
        _ => panic!("unexpected observation fixture phase"),
    };
    println!("OBSERVATION_FIXTURE {out}");
}
