//! Scoped fixture: YAML declares the graph; an owner review selects the
//! Python implementation to capture and compile. Neither authoring input is
//! trusted to choose its own review.
use flow_core::ordinary_named::{lower_definition, yaml::lower_reviewed_definition};
use flow_model::{
    Error, execution_policy, identity, json,
    profile::OperationalProfile,
    value::exact_fields,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use flow_runtime::python_builder;
use serde_json::{Value, json as object};
use std::path::Path;

pub(super) struct Review {
    review: Value,
    yaml_digest: String,
    python: Vec<u8>,
    environment: Value,
    definition: Value,
}

impl Review {
    pub(super) fn read(
        yaml: &str,
        review: &str,
        source: &str,
        interpreter: &Path,
        profile: &OperationalProfile,
    ) -> Result<Self, Error> {
        // This separate, owner-provisioned file is the fixture trust input,
        // not a report generated from either candidate authoring input.
        let review = json::parse(&super::read(review, 4096)?, profile.limits)?;
        exact_fields(
            review.as_object().ok_or(Error("ARGUMENTS"))?,
            &[
                "source_digest",
                "implementation_identity",
                "environment_id",
                "definition_id",
                "producer",
                "slot",
                "consumer",
                "parameter",
            ],
        )?;
        let text = |field: &str| review[field].as_str().ok_or(Error("ARGUMENTS"));
        let python = super::read(source, flow_store::source_capture_budget(profile)?)?;
        if identity::blob_digest(&python) != text("source_digest")? {
            return Err(Error("NAMED_YAML_SOURCE_REVIEW_MISMATCH"));
        }
        let environment = python_builder::environment_record(interpreter, profile)?;
        if environment["record_id"] != text("environment_id")? {
            return Err(Error("NAMED_YAML_ENVIRONMENT_REVIEW_MISMATCH"));
        }
        let limits = profile.limits;
        let definition_id = text("definition_id")?;
        let producer = TaskOwner::new(definition_id, text("producer")?, limits)?;
        let consumer = TaskOwner::new(definition_id, text("consumer")?, limits)?;
        let port = TaskPort::named_output(&producer, text("slot")?, limits)?;
        let input = TaskPort::input(&consumer, text("parameter")?, limits)?;
        let yaml = super::read(yaml, limits.bytes)?;
        let yaml_digest = identity::blob_digest(&yaml);
        let policy = execution_policy::record(profile)?;
        let policy_id = policy["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        let resources = object!({
            "workers":"1","cpu_units":"1","memory_bytes":profile.limit("memory_reservation_bytes")?.to_string(),
            "staging_bytes":"0","log_bytes":profile.limit("log_memory_bytes")?.to_string(),"external":{}
        });
        let definition = lower_reviewed_definition(
            std::str::from_utf8(&yaml).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?,
            &review["implementation_identity"],
            &environment["record_id"],
            policy_id,
            &resources,
            (&port, &input),
            profile,
        )
        .map_err(|failure| Error(failure.code))?;
        Ok(Self {
            review,
            yaml_digest,
            python,
            environment,
            definition,
        })
    }

    pub(super) fn python_bytes(&self) -> &[u8] {
        &self.python
    }

    pub(super) fn environment(&self) -> &Value {
        &self.environment
    }

    pub(super) fn provenance(&self) -> Value {
        object!({"digest": self.yaml_digest, "review": self.review})
    }

    pub(super) fn proposal(
        self,
        observed: &Value,
        profile: &OperationalProfile,
    ) -> Result<Value, Error> {
        let yaml = lower_definition(&self.definition, profile)?;
        let python = lower_definition(&observed["definition"], profile)?;
        // The compiler proposal witnesses the approved Python implementation
        // and its declarations. It is deliberately NOT the graph we commit.
        if observed["implementation_descriptor"]["kind"] != "PYTHON_AST_V1"
            || observed["implementation_identity"] != yaml.source_identity
            || python.source_identity != yaml.source_identity
            || python.environment_id != yaml.environment_id
            || python.module != "rustflow_captured"
            || python.module != yaml.module
            || python.producer != yaml.producer
            || python.consumer != yaml.consumer
            || python.slots != yaml.slots
            || python.parameter != yaml.parameter
            || python.consumer_result != yaml.consumer_result
        {
            return Err(Error("NAMED_YAML_IMPLEMENTATION_MISMATCH"));
        }
        let mut proposal = observed.clone();
        proposal["definition"] = self.definition;
        // The Python builder's spans describe its own DAG call sites, not
        // this YAML graph. Keep the real capture membership, not those spans.
        let mapping = &mut proposal["source_map"];
        mapping["payload"]["entries"] = object!([]);
        mapping["record_id"] =
            identity::content_id("source_map", &mapping["payload"], profile.limits)?.into();
        Ok(proposal)
    }
}
