//! Check the exact installed AssetWorkflow and bind it to the ordinary stock
//! whole-asset publication. This file supplies neither a writer nor worker.
use super::super::wire::MAX_SOURCE_BYTES;
use super::{Error, MAX_ARTIFACT_BYTES, Plan, PreviewMaterialization, Result};
use crate::asset_yaml_validation::{self, SOURCE_BYTES};
use flow_model::{
    Limits,
    asset::{AssetDeclaration, DeploymentScope},
    definition, identity,
    profile::OperationalProfile,
    release::AssetCoordinate,
    result_bundle::EmptyOutputSlot,
    source::CapturedSource,
};
use serde_json::{Value, json};
use std::io::Read;

pub(super) fn read_source(input: &mut impl Read) -> Result<Vec<u8>> {
    // An explicit length separates the exact authored bytes from the ordinary
    // plan frame. Bound each independently before reading either body.
    let mut size = [0; 4];
    input.read_exact(&mut size).map_err(|_| Error::Contract)?;
    let size = u32::from_be_bytes(size) as usize;
    if !(1..=SOURCE_BYTES).contains(&size) {
        return Err(Error::Contract);
    }
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes).map_err(|_| Error::Contract)?;
    Ok(bytes)
}

pub(super) fn publication(raw: &[u8], plan: &Plan) -> Result<PreviewMaterialization> {
    let authored = asset_yaml_validation::materialization(raw).map_err(|_| Error::Contract)?;
    // Do not let a caller swap the projection, slip in additional executable
    // fields, or opt into a different output lifecycle in the native frame.
    let expected = json!({"version":1,"source":plan.source,"artifacts":true,"tasks":[
        {"name":authored.task,"inputs":{},"assets":[authored.asset]}
    ]});
    if plan.placement.is_some()
        || serde_json::to_value(plan).map_err(|_| Error::Contract)? != expected
    {
        return Err(Error::Contract);
    }

    let limits = Limits {
        bytes: 32768,
        depth: 32,
        nodes: 8192,
        integer_digits: 20,
    };
    let id = |domain, value: &Value| {
        identity::content_id(domain, value, limits).map_err(|_| Error::Contract)
    };
    let policy = id(
        "policy",
        &json!({
            "route":"stock-sqlite-required-bytes-asset/v1", "max_bytes": MAX_ARTIFACT_BYTES,
        }),
    )?;
    let executable = CapturedSource::capture(
        plan.source.as_bytes(),
        "python",
        &policy,
        limits,
        MAX_SOURCE_BYTES,
    )
    .map_err(|_| Error::Contract)?;
    let source_id = &executable.record()["record_id"];
    // This contract names the stock execution class, not a portable or attested
    // Python environment. The existing isolated verifier checks the real source.
    let environment = id("environment", &json!({"launch":"stock-local-python/v1"}))?;
    let empty = json!({"tag":"map","entries":{}});
    let declaration = AssetDeclaration {
        key: authored.key,
        task_path: authored.task.clone(),
        producer_name: authored.task,
        output_name: "result".into(),
        scope: DeploymentScope {
            name: vec!["local_preview".into()],
            account_scope: "local".into(),
            resource_scope: "preview".into(),
        },
    };
    let payload = json!({
        "dag_id":authored.dag,"tasks":[{
            "path":declaration.task_path,"implementation":{
                "kind":"python","module":"_flow_local_source","qualname":declaration.task_path,
                "source_identity":source_id,"environment_id":environment,
            },
            "bindings":{},"outputs":[{"name":"result","codec":"bytes","codec_version":"1",
                "optional":false,"managed":true,"schema_id":null}],
            "control_rule":"all_success",
            "effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
            "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[source_id],
                "environment_id":environment,"context_fields":[],"scope_observation_ids":[]},
            "configuration":empty,"execution_policy_id":policy,"resources":{
                "workers":"1","cpu_units":"0","memory_bytes":"0","staging_bytes":MAX_ARTIFACT_BYTES.to_string(),
                "log_bytes":"0","external":{},
            },
            "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,
            "continuation_contract_id":null,"required_validator_ids":[],
        }],
        "edges":[],"parameters":empty,"assets":[declaration],
        "component_lock_ids":[],"construction_observation_ids":[],"schedule_id":null,
        "partition_policy_ids":[],"required_outputs":[],"operational_policy_id":policy,
    });
    let definition_id = id("definition", &payload)?;
    let record = json!({
        "schema_version":1,"record_type":"definition","record_id":definition_id,"payload":payload,
    });
    // Bounded stock graph checking only. No candidate profile or builder runs.
    let validation = OperationalProfile {
        limits,
        query_rows: 1,
        query_bytes: limits.bytes,
        profile_id: policy,
        selected_store: "SQLITE_WAL".into(),
        target_identity: "stock-sqlite-required-bytes-asset/v1".into(),
        payload: json!({"limits":{"graph_nodes":"1","graph_edges":"0",
            "inline_value_bytes":limits.bytes.to_string(),"parser_work":limits.nodes.to_string()}}),
    };
    definition::validate_graph(&record, &validation).map_err(|_| Error::Contract)?;
    let revision = identity::blob_digest(
        format!(
            "rustflow/stock-materialize-yaml/v1\0{}\0{}\0{}",
            identity::blob_digest(raw),
            definition_id,
            plan.digest()?
        )
        .as_bytes(),
    );
    let publication =
        PreviewMaterialization::new_batch(&declaration.task_path, &revision, &[authored.asset])?;
    // Verify that the existing admission route reserves the exact checked
    // asset identity and the unpartitioned coordinate in the stock scope.
    let coordinate = AssetCoordinate {
        asset_key_id: id("asset_key", &json!(declaration.key))?,
        scope: declaration.scope,
        partition: None,
    };
    let expected_coordinate = coordinate.id(limits).map_err(|_| Error::Contract)?;
    let slots: Vec<EmptyOutputSlot> =
        serde_json::from_str(&publication.contract().canonical_json())
            .map_err(|_| Error::Contract)?;
    if !matches!(slots.as_slice(), [slot] if slot.coordinate == expected_coordinate
        && slot.asset == coordinate.asset_key_id)
    {
        return Err(Error::Contract);
    }
    Ok(publication)
}
