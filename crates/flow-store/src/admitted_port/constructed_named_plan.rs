//! A retained SDK construction selection, independent of execution eligibility.

use super::*;
#[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
use flow_core::ordinary_named::lower_reviewed_mixed_definition;
use flow_core::ordinary_named::{NamedPlan, lower_definition};
use flow_model::source::CapturedSource;

/// Exact checked construction data. The SDK bundle is the one pinned by the
/// retained environment; this read does not load its bytes or select a worker.
pub struct ConstructedNamedPlan {
    workspace: String,
    committed_sequence: i64,
    retained: read_operation::ReadValue,
    capture: CapturedSource,
    environment: read_operation::ReadValue,
    sdk_bundle_index: usize,
}

impl ConstructedNamedPlan {
    pub fn workspace(&self) -> &str {
        &self.workspace
    }

    pub fn committed_sequence(&self) -> i64 {
        self.committed_sequence
    }

    /// The authenticated construction includes its request and Definition IDs.
    pub fn construction(&self) -> &Value {
        &self.retained
    }

    pub fn plan(&self, profile: &OperationalProfile) -> Result<NamedPlan<'_>, Error> {
        lower_definition(&self.retained["definition"], profile)
    }

    #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
    #[doc(hidden)]
    pub fn reviewed_mixed_plan(
        &self,
        reviewed_id: &str,
        profile: &OperationalProfile,
    ) -> Result<NamedPlan<'_>, Error> {
        lower_reviewed_mixed_definition(&self.retained["definition"], reviewed_id, profile)
    }

    pub fn source(&self) -> &CapturedSource {
        &self.capture
    }

    pub fn environment(&self) -> &Value {
        &self.environment
    }

    pub fn sdk_bundle(&self) -> &Value {
        &self.environment["payload"]["dependency_files"][self.sdk_bundle_index]
    }
}

impl Snapshot<'_> {
    /// Reopen the exact committed SDK construction and match the requested
    /// edge at its original commit cut. No asset, task admission or live
    /// compile authorization participates in this read.
    pub fn read_constructed_named_plan(
        &self,
        construction: &str,
        request_digest: &str,
        cut: i64,
        selected: &TaskPort,
        input: &TaskPort,
    ) -> Result<ConstructedNamedPlan, Error> {
        self.read_named_plan(
            construction,
            request_digest,
            cut,
            selected,
            input,
            |record, profile| lower_definition(record, profile),
        )
    }

    /// Private fixture readback; review comes from the owner, not the selector.
    #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
    #[doc(hidden)]
    pub fn read_reviewed_mixed_named_plan(
        &self,
        construction: &str,
        request_digest: &str,
        cut: i64,
        selected: &TaskPort,
        input: &TaskPort,
        reviewed_id: &str,
    ) -> Result<ConstructedNamedPlan, Error> {
        self.read_named_plan(
            construction,
            request_digest,
            cut,
            selected,
            input,
            |record, profile| lower_reviewed_mixed_definition(record, reviewed_id, profile),
        )
    }

    fn read_named_plan(
        &self,
        construction: &str,
        request_digest: &str,
        cut: i64,
        selected: &TaskPort,
        input: &TaskPort,
        lower: impl for<'a> FnOnce(&'a Value, &OperationalProfile) -> Result<NamedPlan<'a>, Error>,
    ) -> Result<ConstructedNamedPlan, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let tx = self.connection.unchecked_transaction().map_err(db_error)?;
            self.asset_reader_live()?;
            if self.restored {
                return Err(Error("INACTIVE_WORKSPACE"));
            }
            if cut > self.cut {
                return Err(Error("PORT_CONSTRUCTION_NOT_AT_CUT"));
            }
            let profile = self.profile;
            let (retained, sequence) = constructed_at_cut(&tx, profile, cut, construction)?;
            if sequence != cut {
                return Err(Error("PORT_CONSTRUCTION_NOT_AT_CUT"));
            }
            if retained["request_digest"] != request_digest {
                return Err(Error("PORT_NAMED_CONSTRUCTION_MISMATCH"));
            }
            let plan = lower(&retained["definition"], profile)?;
            if selected.owner().definition_id() != plan.definition_id
                || input.owner().definition_id() != plan.definition_id
            {
                return Err(Error("PORT_CONSUMER_DEFINITION_MISMATCH"));
            }
            if selected.kind() != PortKind::NamedOutput
                || input.kind() != PortKind::Input
                || selected.owner().task_path() != plan.producer.path
                || selected.name() != plan.selected_slot
                || input.owner().task_path() != plan.consumer.path
                || input.name() != plan.parameter
            {
                return Err(Error("PORT_CONSUMER_EDGE_MISMATCH"));
            }
            let descriptor = &retained["implementation_descriptor"];
            let bindings = &retained["bindings"];
            if plan.module != "rustflow_captured"
                || descriptor["kind"] != "PYTHON_AST_V1"
                || retained["implementation_identity"] != plan.source_identity
                || bindings["environment_id"] != plan.environment_id
            {
                return Err(Error("UNSUPPORTED_NAMED_CONSTRUCTION"));
            }
            let owner = stamp(&tx)?;
            let captures = constructions::verify_construction_inputs(
                &tx,
                &self._root,
                profile,
                &owner,
                &retained,
            )?;
            let [capture] = <[_; 1]>::try_from(captures)
                .map_err(|_| Error("UNSUPPORTED_NAMED_CONSTRUCTION"))?;
            if capture.record()["payload"]["language"] != "python" {
                return Err(Error("UNSUPPORTED_NAMED_CONSTRUCTION"));
            }
            let environment = context_records::read(
                &tx,
                profile,
                &owner,
                sequence,
                plan.environment_id,
                context_records::Kind::Environment,
            )?;
            if descriptor["interpreter_identity"] != environment["payload"]["interpreter_identity"]
            {
                return Err(Error("CONSTRUCTION_BINDING_MISMATCH"));
            }
            let sdk_bundle_index = environment["payload"]["dependency_files"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .position(|file| {
                    file["path"] == "builtin:flow_sdk/bundle-v1"
                        && file["role"] == "TRUSTED_BOOTSTRAP"
                })
                .ok_or(Error("NAMED_CONSTRUCTION_SDK_BUNDLE_MISSING"))?;
            let workspace = port_text(&self.summary_fields()?["workspace_id"])?.to_owned();
            self.asset_reader_live()?;
            tx.commit().map_err(db_error)?;
            Ok(ConstructedNamedPlan {
                workspace,
                committed_sequence: sequence,
                retained,
                capture,
                environment,
                sdk_bundle_index,
            })
        })();
        operation.finish(&self.connection, result)
    }
}
