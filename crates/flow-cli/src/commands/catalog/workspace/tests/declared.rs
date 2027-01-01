//! R32-G07: an asset's optional description, owners and tags, as its plan
//! declares them, in the catalog and in OpenLineage; absent when omitted.
use super::engine::engine_source;
use super::*;
use crate::commands::catalog::engine_source as source;
use flow_engine::structure::{
    AssetBinding, AssetOwner, AssetStructure, AssetTag, Structure, UsesOrigin,
};
use flow_engine::{Engine, PlanSpec, RunRequest, SlotContract, TaskSpec};
use flow_store::v2::SqliteStore;
use flow_store_api::read::{self, Scope};
use flow_store_api::{Intent, TriggerRule};

fn task(name: &str) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: identity::blob_digest(name.as_bytes()),
        inputs: identity::blob_digest(b"inputs"),
        outputs: vec![SlotContract {
            slot: "return".into(),
            codec_contract: identity::blob_digest(b"codec"),
            required: false,
            keyed: false,
        }],
        loss_policy: LossPolicy::Hold,
        queue: "default".into(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after: Vec::new(),
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }
}

/// One task binding `dw:orders` (described) and `dw:plain` (not).
fn described_run(db: &Path) {
    let mut engine = Engine::open(SqliteStore::initialize(db, "workspace:g07").unwrap()).unwrap();
    let mut plan = PlanSpec::new(vec![task("load")]);
    let roles = BTreeMap::from([("key".to_owned(), vec!["order_id".to_owned()])]);
    plan.structure = Structure {
        assets: BTreeMap::from([
            (
                "dw:orders".to_owned(),
                AssetStructure {
                    roles: roles.clone(),
                    description: Some("One row per order.".into()),
                    owners: vec![
                        AssetOwner {
                            name: "team:sales".into(),
                            kind: None,
                        },
                        AssetOwner {
                            name: "user:jdoe".into(),
                            kind: Some("MAINTAINER".into()),
                        },
                    ],
                    tags: vec![
                        AssetTag {
                            key: "pii".into(),
                            value: None,
                        },
                        AssetTag {
                            key: "tier".into(),
                            value: Some("gold".into()),
                        },
                    ],
                    dataset: None,
                },
            ),
            (
                "dw:plain".to_owned(),
                AssetStructure {
                    roles,
                    ..AssetStructure::default()
                },
            ),
        ]),
        bindings: BTreeMap::from([(
            "load".to_owned(),
            vec![
                AssetBinding {
                    parameter: "orders".into(),
                    asset: "dw:orders".into(),
                    uses: BTreeMap::new(),
                    uses_origin: UsesOrigin::None,
                },
                AssetBinding {
                    parameter: "plain".into(),
                    asset: "dw:plain".into(),
                    uses: BTreeMap::new(),
                    uses_origin: UsesOrigin::None,
                },
            ],
        )]),
    };
    engine
        .submit(
            &plan,
            &RunRequest {
                run: Some("g07".into()),
                parameters: identity::blob_digest(b"p"),
                deadline_at_ms: None,
                max_running: None,
                context: None,
            },
        )
        .unwrap();
}

#[test]
fn a_declared_owner_reaches_catalog_and_lineage_as_declared_and_omitted_fields_stay_absent() {
    let dir = scratch("engine-declared");
    let db = dir.0.join("declared.db");
    described_run(&db);
    let projection = project("g7", vec![engine_source(&db)]).unwrap();
    assert_eq!(projection.root["data"]["format"]["version"], "2.3");
    let assets: BTreeMap<String, Value> = collection(&projection, "assets")
        .into_iter()
        .map(|a| (a["id"].as_str().unwrap().to_owned(), a))
        .collect();
    let orders = get(
        &projection,
        "assets",
        &json!({"type":"asset","id":"dw:orders"}),
    );
    assert_eq!(orders["description"], "One row per order.");
    assert_eq!(orders["owners"], json!(["team:sales", "user:jdoe"]));
    assert_eq!(orders["tags"], json!(["pii", "tier:gold"]));
    let declared = &orders["declared"];
    assert_eq!(declared["origin"], "declared");
    assert_eq!(declared["description"], "One row per order.");
    assert_eq!(
        declared["owners"],
        json!([{"name":"team:sales"},{"name":"user:jdoe","type":"MAINTAINER"}])
    );
    assert_eq!(
        declared["tags"],
        json!([{"key":"pii"},{"key":"tier","value":"gold"}])
    );
    assert!(
        declared["revision"]
            .as_str()
            .unwrap()
            .starts_with("sha256:")
    );
    assert_eq!(declared["deployment"]["type"], "deployment");

    let plain = get(
        &projection,
        "assets",
        &json!({"type":"asset","id":"dw:plain"}),
    );
    assert_eq!(plain["description"], Value::Null);
    assert_eq!(plain["owners"], Value::Null);
    assert_eq!(plain["tags"], Value::Null);
    assert!(plain.get("declared").is_none(), "{plain}");
    assert!(assets.contains_key("dw:plain"));

    let mut store = SqliteStore::open(&db).unwrap();
    let snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, source::MAX_ROWS)
    })
    .unwrap()
    .unwrap();
    use crate::commands::catalog::engine_lineage::{Options, events};
    let export = events(&snapshot, None, Options::default()).unwrap();
    assert!(export.events.iter().all(|e| e.get("dataset").is_none()));
    let datasets: BTreeMap<&str, &Value> = export
        .declared
        .iter()
        .filter_map(|e| Some((e.get("dataset")?["name"].as_str()?, e)))
        .collect();
    assert_eq!(
        datasets.keys().copied().collect::<Vec<_>>(),
        ["dw:orders", "dw:plain"],
        "one event per bound asset"
    );
    let plain_facets = datasets["dw:plain"]["dataset"]["facets"]
        .as_object()
        .unwrap();
    assert_eq!(
        plain_facets.keys().collect::<Vec<_>>(),
        ["rflow_asset"],
        "an omitted field stays absent"
    );
    let event = datasets["dw:orders"];
    assert_eq!(
        event["schemaURL"],
        "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent"
    );
    let facets = &event["dataset"]["facets"];
    assert_eq!(event["dataset"]["name"], "dw:orders");
    assert_eq!(facets["documentation"]["description"], "One row per order.");
    assert_eq!(
        facets["ownership"]["owners"],
        json!([{"name":"team:sales"},{"name":"user:jdoe","type":"MAINTAINER"}])
    );
    assert_eq!(
        facets["tags"]["tags"],
        json!([{"key":"pii","value":"true","source":"declared"},
            {"key":"tier","value":"gold","source":"declared"}])
    );
    assert_eq!(
        facets["rflow_asset"],
        json!({"_producer":crate::commands::catalog::engine_lineage::PRODUCER,
            "_schemaURL":"urn:rustflow:openlineage:facet:rflow_asset:1-0-0#/$defs/RflowAssetDatasetFacet",
            "level":"declared","asset":"dw:orders","planRevision":declared["revision"],
            "roles":{"key":["order_id"]},
            "bindings":[{"job":facets["rflow_asset"]["bindings"][0]["job"],
                "parameter":"orders","usesOrigin":"none"}]})
    );
    assert!(
        facets["rflow_asset"]["bindings"][0]["job"]
            .as_str()
            .unwrap()
            .ends_with(".load")
    );
    let namespace = crate::commands::catalog::engine_lineage::Namespace::of(&snapshot).jobs();
    assert_eq!(event["dataset"]["namespace"], namespace.as_str());
    assert!(namespace.starts_with("rflow://"), "{namespace}");
}
