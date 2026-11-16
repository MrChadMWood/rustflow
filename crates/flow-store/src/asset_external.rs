//! External declaration convenience; ordinary registry records remain authority.
use super::*;
use asset_alias::DeclarationReply;
use flow_model::asset::{
    self, AssetBinding, AssetDefinition, AssetKind, AssetPayload, AssetTarget,
};
use std::collections::BTreeMap;

fn child(intent: &str, role: &str) -> String {
    let digest = identity::blob_digest(format!("external-asset-v1\0{intent}\0{role}").as_bytes());
    format!("command:r128:{}", &digest[7..39])
}

impl Snapshot<'_> {
    /// Prepare four ordinary registrations without reading external data. This
    /// proposal is neither an atomic transaction nor a writer permit.
    pub fn external_asset_proposal(
        &self,
        intent: &str,
        input: &Value,
    ) -> Result<AssetDeclarationProposal, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            valid_intent(intent)?;
            read_operation::copy_value(&self.connection, self.profile, input, 0)?;
            let request = asset::ExternalAssetRequest::parse(input, self.profile.limits)?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .into(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|n| n.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let strength = request.reference.strength();
            let external = AssetPayload::External(request.reference);
            // Existing external-reference validation proves native Result
            // membership when requested. Other declared evidence IDs retain
            // their existing model-level reference checks, not new read proof.
            assets::validate_closure(&self.connection, self.profile, &owner, self.cut, &external)?;
            if let Some(partition) = &request.partition {
                assets::validate_partition_membership(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    partition,
                )?;
            }
            let external = external.record(self.profile.limits)?;
            let reference_id = external["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let key = AssetPayload::Key(request.key).record(self.profile.limits)?;
            let key_id = key["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let definition = AssetPayload::Definition(AssetDefinition {
                asset_key_id: key_id.clone(),
                revision: "1".into(),
                kind: AssetKind::External,
                description: "Native external asset declaration".into(),
                owners: vec![],
                tags: BTreeMap::from([("external_data_ref".into(), reference_id.clone())]),
                partition_space_id: request
                    .partition
                    .as_ref()
                    .map(|part| part.space_revision_id.clone()),
                inputs: vec![],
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
            let binding = AssetPayload::Binding(AssetBinding {
                asset_key_id: key_id,
                asset_definition_id: definition_id,
                scope: request.scope,
                partition: request.partition,
                target: AssetTarget::External {
                    external_data_ref_id: reference_id.clone(),
                },
            })
            .record(self.profile.limits)?;
            self.prepare_asset_declaration(
                owner,
                [
                    (child(intent, "key"), key),
                    (child(intent, "definition"), definition),
                    (child(intent, "reference"), external),
                    (intent.to_owned(), binding),
                ],
                DeclarationReply::External {
                    reference_id,
                    strength,
                },
            )
        })();
        operation.finish(&self.connection, result)
    }
}

#[cfg(test)]
#[path = "external_declaration_tests.rs"]
mod tests;
