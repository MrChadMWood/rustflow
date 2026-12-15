//! Exact historical lookup for a registered All-upstream mapping.
use super::*;
use flow_model::{asset, partition::PartitionSubset};

impl Snapshot<'_> {
    /// Resolve one exact downstream anchor. The owner's selected cut, not the
    /// reader's current head, supplies birth and membership authority.
    pub fn registered_all_upstream(
        &self,
        workspace: &str,
        cut: i64,
        relation: &str,
        anchor: usize,
        max_members: usize,
    ) -> Result<Value, Error> {
        asset::content_ref(relation, "partition_mapping")?;
        if self.restored || cut <= 0 || cut > self.cut || self.header["workspace_id"] != workspace {
            return Err(Error("PARTITION_MAPPING_SCOPE_MISMATCH"));
        }
        let operation = self.read_operation()?;
        let result = (|| {
            let c = &self.connection;
            let p = self.profile;
            let context = ContextInspection {
                cut,
                ..self.context_inspection()
            };
            let scope = context.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: scope["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: scope["generation"]
                    .as_str()
                    .and_then(|value| value.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let record = assets::registered_view(c, p, &owner, cut, relation)?;
            let payload = record.asset_payload()?;
            let asset::AssetPayload::Mapping(mapping) = &*payload else {
                return Err(Error("CORRUPT_STORE"));
            };
            if !mapping.is_all() {
                return Err(Error("EXPECTED_ALL_PARTITION_MAPPING"));
            }
            let source = pinned_space(c, p, &owner, cut, mapping.source_space_revision_id())?;
            let target = pinned_space(c, p, &owner, cut, mapping.target_space_revision_id())?;
            let anchors = PartitionSubset::new(&target, &[anchor], p.limits)?;
            let subset = mapping.all_upstream(
                &source,
                &target,
                &anchors,
                max_members,
                p.limits,
                &mut |n| read_operation::step(c, n),
            )?;
            let mut members = Vec::new();
            for &index in subset.member_indices() {
                let coordinate = &source.space().members[index];
                let coordinate = object!(coordinate);
                read_operation::copy_value(c, p, &coordinate, 0)?;
                members.push(coordinate);
            }
            let report = object!({
                "workspace_id": workspace,
                "incarnation": owner.incarnation,
                "generation": scope["generation"],
                "read_cut": scope["read_cut"],
                "mapping_revision": relation,
                "source_space_revision": source.id(),
                "target_space_revision": target.id(),
                "anchor_index": anchor,
                "members": members,
            });
            read_operation::response(p, &report)?;
            Ok(report)
        })();
        operation.finish(&self.connection, result)
    }
}
