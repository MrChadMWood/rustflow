//! One verified workspace origin for planned asset output lowering. This is
//! neither a native invocation binding nor materialization evidence.
use super::*;
use flow_model::{
    asset::{self, AssetPayload, AssetTarget},
    protected_admission::{StableKey, WriteScope},
    release::AssetCoordinate,
    result_bundle::EmptyOutputSlot,
    workflow::partitions::ports::{AssetSlice, TaskOwner, TaskPort},
};

/// Read-only proof of a bounded named whole-asset output associated with an
/// exact workspace admission. No native submission API accepts this alone.
#[derive(Debug, PartialEq, Eq)]
pub struct RegisteredPortOrigin {
    workspace: String,
    registry_sequence: i64,
    admission_digest: String,
    port: TaskPort,
    slice: AssetSlice,
    slot: EmptyOutputSlot,
    write_scope: WriteScope,
}

impl RegisteredPortOrigin {
    pub fn workspace(&self) -> &str {
        &self.workspace
    }
    pub fn registry_sequence(&self) -> i64 {
        self.registry_sequence
    }
    pub fn admission_digest(&self) -> &str {
        &self.admission_digest
    }
    pub fn port(&self) -> &TaskPort {
        &self.port
    }
    pub fn slice(&self) -> &AssetSlice {
        &self.slice
    }
    pub fn slot(&self) -> &EmptyOutputSlot {
        &self.slot
    }
    pub fn write_scope(&self) -> &WriteScope {
        &self.write_scope
    }
}

impl Snapshot<'_> {
    /// `binding_id` selects an existing registered record, never an opaque
    /// caller-provided slot or scope. `command_id` selects a retained workspace
    /// admission, not a native task key. Only one exact unpartitioned managed
    /// named output is supported. No task is submitted, claimed or re-executed.
    pub fn read_admitted_port_origin(
        &self,
        command_id: &str,
        binding_id: &str,
    ) -> Result<RegisteredPortOrigin, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let tx = self.connection.unchecked_transaction().map_err(db_error)?;
            let output = self.read_admitted_port_origin_inner(command_id, binding_id)?;
            tx.commit().map_err(db_error)?;
            Ok(output)
        })();
        operation.finish(&self.connection, result)
    }

    fn read_admitted_port_origin_inner(
        &self,
        command_id: &str,
        binding_id: &str,
    ) -> Result<RegisteredPortOrigin, Error> {
        self.asset_reader_live()?;
        asset::content_ref(binding_id, "asset_binding")?;
        let c = &self.connection;
        let p = self.profile;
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
        let (admission, admission_digest) =
            runtime_admissions::load_with_identity(c, p, command_id)?
                .ok_or(Error("PORT_ADMISSION_NOT_AT_CUT"))?;
        let sequence = admission["committed_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if sequence > self.cut {
            return Err(Error("PORT_ADMISSION_NOT_AT_CUT"));
        }
        let registry_sequence = admission["context"]["read_cut"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .filter(|&cut| (1..sequence).contains(&cut))
            .ok_or(Error("CORRUPT_STORE"))?;
        let binding_record = assets::registered_view(c, p, &owner, registry_sequence, binding_id)?;
        assets::validate_registered_closure(c, p, &owner, registry_sequence, binding_id)?;
        binding_record.reserve_owned(c)?;
        let AssetPayload::Binding(binding) = asset::parse_record(&binding_record, p.limits)? else {
            return Err(Error("CORRUPT_STORE"));
        };
        let AssetTarget::Produced {
            producer_binding_id,
            output,
        } = &binding.target
        else {
            return Err(Error("PORT_REQUIRES_MANAGED_PRODUCER"));
        };
        let producer =
            assets::registered_view(c, p, &owner, registry_sequence, producer_binding_id)?;
        producer.reserve_owned(c)?;
        let AssetPayload::Producer(producer) = asset::parse_record(&producer, p.limits)? else {
            return Err(Error("CORRUPT_STORE"));
        };
        let context = &admission["context"];
        let command = &admission["command"];
        read_operation::step(c, output.task_path.len() + output.output_name.len() + 512)?;
        if context["definition_id"] != producer.definition_id
            || context["environment_id"] != producer.environment_id
            || context["task_path"] != output.task_path
            || command["arguments"]["task_path"] != output.task_path
        {
            return Err(Error("PORT_ADMITTED_IMPLEMENTATION_MISMATCH"));
        }
        if binding.partition.is_some() || command["arguments"].get("partition").is_some() {
            return Err(Error("PORT_PARTITION_SCOPE_UNSUPPORTED"));
        }
        let ports = context["declared_outputs"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let mut found = false;
        for port in ports {
            read_operation::step(
                c,
                output.output_name.len()
                    + port["name"].as_str().ok_or(Error("CORRUPT_STORE"))?.len()
                    + 1,
            )?;
            found |= port["name"] == output.output_name;
        }
        if !found {
            return Err(Error("PORT_ADMITTED_IMPLEMENTATION_MISMATCH"));
        }
        let port = TaskPort::asset_output(
            &TaskOwner::new(&producer.definition_id, &output.task_path, p.limits)?,
            &output.output_name,
            p.limits,
        )?;
        // Use the same coordinate derivation as native output contracts. The
        // stable whole-asset key is the asset key, not a binding revision or
        // a coordinate digest. Sliced writes are deliberately unsupported.
        let slice = AssetSlice::new(&binding.asset_key_id, None)?;
        read_operation::step(c, binding_record.encoded_bytes()?)?;
        let coordinate = AssetCoordinate {
            asset_key_id: binding.asset_key_id.clone(),
            scope: binding.scope.clone(),
            partition: None,
        }
        .id(p.limits)?;
        let slot = EmptyOutputSlot {
            binding: binding_record["record_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            coordinate,
            asset: slice.asset_key_id().into(),
        };
        let write_scope = WriteScope::Asset {
            asset: StableKey::new(&slot.asset)?,
            partition: None,
        };
        self.asset_reader_live()?;
        Ok(RegisteredPortOrigin {
            workspace: header["workspace_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            registry_sequence,
            admission_digest,
            port,
            slice,
            slot,
            write_scope,
        })
    }
}
