//! The embedded owner review is independent of the offered Definition and source.
use flow_core::ordinary_named::{lower_definition, lower_reviewed_mixed_definition};
use flow_model::{
    Error, identity, json,
    profile::OperationalProfile,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use flow_runtime::python_builder;
use serde_json::{Value, json as object};
use std::path::Path;

const SOURCE: &[u8] =
    include_bytes!("../../../../tests/fixtures/named-codec-definition/implementation.py");
const DEFINITION_ID: &str =
    "definition:sha256:b5e63bc2ab16c9acba4d428a7ecea79f31b68e103b3a13d1bc5642ffdbbcc9d5";

pub(super) struct Review {
    pub(super) definition: Value,
    pub(super) source: Vec<u8>,
    pub(super) environment: Value,
}

impl Review {
    pub(super) fn read(
        definition: &str,
        source: &str,
        interpreter: &Path,
        profile: &OperationalProfile,
    ) -> Result<Self, Error> {
        let definition = json::parse(
            &super::read(definition, profile.limits.bytes)?,
            profile.limits,
        )?;
        let plan = lower_reviewed_mixed_definition(&definition, DEFINITION_ID, profile)?;
        let source = super::read(source, flow_store::source_capture_budget(profile)?)?;
        if source != SOURCE {
            return Err(Error("NAMED_CODEC_SOURCE_NOT_REVIEWED"));
        }
        let environment = python_builder::environment_record(interpreter, profile)?;
        if environment["record_id"] != plan.environment_id {
            return Err(Error("NAMED_CODEC_ENVIRONMENT_NOT_REVIEWED"));
        }
        Ok(Self {
            definition,
            source,
            environment,
        })
    }

    pub(super) fn provenance(&self) -> Value {
        object!({"definition_id":DEFINITION_ID,"source_digest":identity::blob_digest(SOURCE)})
    }

    pub(super) fn proposal(
        &self,
        observed: &Value,
        profile: &OperationalProfile,
    ) -> Result<Value, Error> {
        let witness = lower_definition(&observed["definition"], profile)?;
        if observed["implementation_descriptor"]["kind"] != "PYTHON_AST_V1"
            || witness.module != "rustflow_captured"
        {
            return Err(Error("NAMED_CODEC_WITNESS_MISMATCH"));
        }
        let mut proposal = observed.clone();
        let definition = &mut proposal["definition"];
        let output = definition["payload"]["tasks"]
            .as_array_mut()
            .and_then(|tasks| tasks.iter_mut().find(|task| task["path"] == "producer"))
            .and_then(|task| task["outputs"].as_array_mut())
            .and_then(|ports| ports.iter_mut().find(|port| port["name"] == "right"))
            .ok_or(Error("NAMED_CODEC_WITNESS_MISMATCH"))?;
        output["codec"] = "pickle".into();
        definition["record_id"] =
            identity::content_id("definition", &definition["payload"], profile.limits)?.into();
        if *definition != self.definition {
            return Err(Error("NAMED_CODEC_WITNESS_MISMATCH"));
        }
        // Do not attribute the owner's codec change to a Python source span.
        let mapping = &mut proposal["source_map"];
        mapping["payload"]["entries"] = object!([]);
        mapping["record_id"] =
            identity::content_id("source_map", &mapping["payload"], profile.limits)?.into();
        Ok(proposal)
    }

    pub(super) fn report(
        &self,
        receipt: &Value,
        profile: &OperationalProfile,
    ) -> Result<Value, Error> {
        if receipt["definition"] != self.definition || receipt["execution_authorized"] != false {
            return Err(Error("NAMED_CODEC_CONSTRUCTION_MISMATCH"));
        }
        let plan = lower_reviewed_mixed_definition(&receipt["definition"], DEFINITION_ID, profile)?;
        let limits = profile.limits;
        let producer = TaskOwner::new(plan.definition_id, plan.producer.path, limits)?;
        let consumer = TaskOwner::new(plan.definition_id, plan.consumer.path, limits)?;
        let output = TaskPort::named_output(&producer, plan.selected_slot, limits)?;
        let input = TaskPort::input(&consumer, plan.parameter, limits)?;
        let selected = plan
            .slots
            .get(plan.selected_slot)
            .ok_or(Error("NAMED_CODEC_CONSTRUCTION_MISMATCH"))?;
        Ok(object!({
            "receipt": receipt,
            "plan": {
                "definition_id": plan.definition_id,
                "slots": plan.slots,
                "selected_output": output,
                "consumer_input": input,
                "consumer_input_codec": selected,
                "consumer_result_codec": plan.consumer_result,
                "execution_authorized": false,
                "decode_authorized": false
            }
        }))
    }
}
