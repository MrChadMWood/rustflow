//! Unevaluated VIEW proposals using existing four-member registry semantics.
use super::*;
use asset_alias::DeclarationReply;
use flow_model::asset::{
    self, AssetBinding, AssetDefinition, AssetInput, AssetKind, AssetPayload, AssetTarget,
    VirtualDefinition, VirtualMeaning,
};
use serde::Deserialize;
use std::collections::BTreeMap;

pub(super) struct ViewFields<'a> {
    pub key: &'a Value,
    pub scope: &'a Value,
    pub ids: &'a Value,
    pub expression: &'a Value,
}

fn child(intent: &str, role: &str) -> String {
    let digest = identity::blob_digest(format!("virtual-view-v1\0{intent}\0{role}").as_bytes());
    format!("command:r128:{}", &digest[7..39])
}

impl Snapshot<'_> {
    pub fn view_asset_proposal(
        &self,
        intent: &str,
        input: &Value,
    ) -> Result<AssetDeclarationProposal, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            valid_intent(intent)?;
            read_operation::copy_value(&self.connection, self.profile, input, 0)?;
            identity::canonical(input, self.profile.limits)?;
            exact_fields(
                input.as_object().ok_or(Error("INVALID_VIEW_REQUEST"))?,
                &["key", "scope", "input_binding_ids", "expression"],
            )?;
            self.view_asset_proposal_fields(
                intent,
                ViewFields {
                    key: &input["key"],
                    scope: &input["scope"],
                    ids: &input["input_binding_ids"],
                    expression: &input["expression"],
                },
            )
        })();
        operation.finish(&self.connection, result)
    }

    pub(super) fn view_asset_proposal_fields(
        &self,
        intent: &str,
        fields: ViewFields<'_>,
    ) -> Result<AssetDeclarationProposal, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            valid_intent(intent)?;
            for value in [fields.key, fields.scope, fields.ids, fields.expression] {
                read_operation::copy_value(&self.connection, self.profile, value, 0)?;
            }
            let request = asset::ViewAssetRequest {
                key: asset::AssetKey::deserialize(fields.key)
                    .map_err(|_| Error("INVALID_VIEW_REQUEST"))?,
                scope: asset::DeploymentScope::deserialize(fields.scope)
                    .map_err(|_| Error("INVALID_VIEW_REQUEST"))?,
                input_binding_ids: Vec::<String>::deserialize(fields.ids)
                    .map_err(|_| Error("INVALID_VIEW_REQUEST"))?,
                expression: String::deserialize(fields.expression)
                    .map_err(|_| Error("INVALID_VIEW_REQUEST"))?,
            };
            request.validate(self.profile.limits)?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            assets::validate_binding_closures(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &request.input_binding_ids,
            )?;
            let mut inputs = Vec::new();
            for (index, id) in request.input_binding_ids.iter().enumerate() {
                let target =
                    assets::registered_view(&self.connection, self.profile, &owner, self.cut, id)?;
                if target["record_type"] != "asset_binding" {
                    return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                }
                if target["payload"]["scope"] != *fields.scope {
                    return Err(Error("VIRTUAL_ASSET_SCOPE_MISMATCH"));
                }
                if !target["payload"]["partition"].is_null() {
                    return Err(Error("UNSUPPORTED_ASSET_GRAPH_PARTITION"));
                }
                let key = target["payload"]["asset_key_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                read_operation::step(&self.connection, key.len() + 128)?;
                inputs.push(AssetInput {
                    name: format!("input-{index}"),
                    asset_key_id: key.to_owned(),
                });
            }
            // Reserve genuine selected decode/record construction before new
            // key/scope/expression trees are allocated. Registry reply fees stay separate.
            read_operation::step(&self.connection, 1024)?;
            for (field, copies) in [
                (fields.key, 2),
                (fields.scope, 3),
                (fields.expression, 1),
                (fields.ids, 1),
            ] {
                for _ in 0..copies {
                    read_operation::copy_value(&self.connection, self.profile, field, 0)?;
                }
            }
            let key = AssetPayload::Key(request.key).record(self.profile.limits)?;
            let key_id = key["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let definition = AssetPayload::Definition(AssetDefinition {
                asset_key_id: key_id.clone(),
                revision: "1".into(),
                kind: AssetKind::Virtual,
                description: "Native unevaluated VIEW".into(),
                owners: vec![],
                tags: BTreeMap::new(),
                partition_space_id: None,
                inputs,
                producer_names: vec![],
                check_contract_ids: vec![],
                automation_policy_id: None,
                publication_scope: request.scope.name.clone(),
            })
            .record(self.profile.limits)?;
            let definition_id = definition["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let view = AssetPayload::Virtual(VirtualDefinition {
                asset_key_id: key_id.clone(),
                asset_definition_id: definition_id.clone(),
                scope: request.scope.clone(),
                meaning: VirtualMeaning::View {
                    input_binding_ids: request.input_binding_ids,
                    expression: request.expression,
                },
            })
            .record(self.profile.limits)?;
            let binding = AssetPayload::Binding(AssetBinding {
                asset_key_id: key_id,
                asset_definition_id: definition_id,
                scope: request.scope,
                partition: None,
                target: AssetTarget::Virtual {
                    virtual_definition_id: view["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?
                        .to_owned(),
                },
            })
            .record(self.profile.limits)?;
            self.prepare_asset_declaration(
                owner,
                [
                    (child(intent, "key"), key),
                    (child(intent, "definition"), definition),
                    (child(intent, "virtual"), view),
                    (intent.to_owned(), binding),
                ],
                DeclarationReply::View,
            )
        })();
        operation.finish(&self.connection, result)
    }
}
