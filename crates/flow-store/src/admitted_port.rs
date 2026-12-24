//! One verified workspace origin for planned asset output lowering. This is
//! neither a native invocation binding nor materialization evidence.
use super::*;
use flow_model::{
    asset::{self, AssetPayload, AssetTarget},
    protected_admission::{StableKey, WriteScope},
    release::AssetCoordinate,
    result_bundle::EmptyOutputSlot,
    workflow::partitions::ports::{AssetSlice, PortKind, TaskOwner, TaskPort},
};

#[path = "admitted_port/constructed_named_plan.rs"]
mod constructed_named_plan;
pub use constructed_named_plan::ConstructedNamedPlan;

/// Read-only proof of a bounded named whole-asset output associated with an
/// exact workspace admission. No native submission API accepts this alone.
#[derive(Debug, PartialEq, Eq)]
pub struct RegisteredPortOrigin {
    workspace: String,
    registry_sequence: i64,
    admission_digest: String,
    construction: Option<(String, String)>,
    admitted_plan_id: String,
    source_digest: String,
    source_len: usize,
    environment_id: String,
    callable_module: String,
    callable_qualname: String,
    portable_python: Option<(u8, u8)>,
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
    #[cfg(target_os = "linux")]
    pub(crate) fn construction(&self) -> Option<(&str, &str)> {
        self.construction
            .as_ref()
            .map(|(id, digest)| (id.as_str(), digest.as_str()))
    }
    /// Workspace Plan identity, not the executable revision of a native task.
    pub fn admitted_plan_id(&self) -> &str {
        &self.admitted_plan_id
    }
    pub fn source_digest(&self) -> &str {
        &self.source_digest
    }
    pub fn environment_id(&self) -> &str {
        &self.environment_id
    }
    /// The exact workspace selector, not a name inferred from the task path.
    pub fn callable(&self) -> (&str, &str) {
        (&self.callable_module, &self.callable_qualname)
    }

    /// A compatibility requirement for the import-free scalar executor, not
    /// an observation of a worker. The workspace infrastructure files are
    /// not imported by that executor; all other declared dependencies refuse.
    pub fn portable_python(&self) -> Option<(u8, u8)> {
        self.portable_python
    }

    /// This checks two prerequisites only. It does not establish the native
    /// environment, plan authority, or an invocation association.
    pub fn verify_source_and_callable(
        &self,
        source: &[u8],
        module: &str,
        qualname: &str,
    ) -> Result<(), Error> {
        if source.len() != self.source_len || identity::blob_digest(source) != self.source_digest {
            return Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"));
        }
        if (module, qualname) != self.callable() {
            return Err(Error("PORT_EXECUTABLE_CALLABLE_MISMATCH"));
        }
        Ok(())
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

/// Retained executable identity for a planned named input. This is neither
/// a workspace admission nor evidence that the selected input exists.
#[derive(Debug, serde::Serialize)]
pub struct ConstructedNamedConsumer {
    workspace: String,
    construction_id: String,
    construction_request_digest: String,
    committed_sequence: i64,
    environment_id: String,
    producer: TaskPort,
    input: TaskPort,
    source_digest: String,
    source_len: usize,
    callable: (String, String),
    python: (u8, u8),
}

impl ConstructedNamedConsumer {
    #[cfg(target_os = "linux")]
    pub(crate) fn verify_producer(&self, origin: &RegisteredPortOrigin) -> Result<(), Error> {
        if self.workspace != origin.workspace()
            || origin.construction()
                != Some((&self.construction_id, &self.construction_request_digest))
            || self.committed_sequence > origin.registry_sequence()
            || self.producer.owner() != origin.port().owner()
        {
            return Err(Error("PORT_NAMED_CONSTRUCTION_MISMATCH"));
        }
        Ok(())
    }

    pub fn construction_request_digest(&self) -> &str {
        &self.construction_request_digest
    }

    pub fn environment_id(&self) -> &str {
        &self.environment_id
    }

    pub fn ports(&self) -> (&TaskPort, &TaskPort) {
        (&self.producer, &self.input)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn executable(&self) -> (&str, (&str, &str), (u8, u8)) {
        (
            &self.source_digest,
            (&self.callable.0, &self.callable.1),
            self.python,
        )
    }

    /// Compare a proposed launch with the retained identity. Actual interpreter
    /// and callable validation still belongs to the worker before evaluation.
    pub fn verify_selection(
        &self,
        source: &[u8],
        callable: (&str, &str),
        python: (u8, u8),
    ) -> Result<(), Error> {
        if source.len() != self.source_len || identity::blob_digest(source) != self.source_digest {
            return Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"));
        }
        if callable != (&self.callable.0, &self.callable.1) {
            return Err(Error("PORT_EXECUTABLE_CALLABLE_MISMATCH"));
        }
        if python != self.python {
            return Err(Error("PORT_EXECUTABLE_ENVIRONMENT_MISMATCH"));
        }
        Ok(())
    }
}

impl Store<'_> {
    /// Select one direct named input from a committed ordinary construction at
    /// the requested workspace cut. No asset alias or committed Result is read.
    pub fn read_constructed_named_consumer(
        &self,
        construction: &str,
        cut: i64,
        producer: &TaskPort,
        input: &TaskPort,
    ) -> Result<ConstructedNamedConsumer, Error> {
        let c = &self.connection;
        let p = self.profile;
        let operation =
            read_operation::Operation::begin_at_root(c, p, &self.root, std::time::Instant::now())?;
        let result = (|| {
            let tx = c.unchecked_transaction().map_err(db_error)?;
            self._owner.verify(&self.root)?;
            if stamp(c)? != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            let result =
                read_constructed_consumer(c, p, &self.root, cut, construction, (producer, input))?;
            tx.commit().map_err(db_error)?;
            Ok(result)
        })();
        operation.finish(c, result)
    }
}

fn read_constructed_consumer(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    cut: i64,
    construction: &str,
    (producer, input): (&TaskPort, &TaskPort),
) -> Result<ConstructedNamedConsumer, Error> {
    let (retained, sequence) = constructed_at_cut(c, p, cut, construction)?;
    let owner = stamp(c)?;
    let captures = constructions::verify_construction_inputs(c, root, p, &owner, &retained)?;
    let definition = &retained["definition"];
    let from = producer.owner().task_path();
    let to = input.owner().task_path();
    if producer.kind() != PortKind::NamedOutput
        || input.kind() != PortKind::Input
        || definition["record_id"] != producer.owner().definition_id()
        || definition["record_id"] != input.owner().definition_id()
        || !definition["payload"]["blueprint_provenance"].is_null()
        || !definition["payload"]["keyed_expansions"].is_null()
    {
        return Err(Error("PORT_CONSUMER_DEFINITION_MISMATCH"));
    }
    let task = flow_model::task_context::select_task(definition, to, p.limits)?;
    let parameter = input.name();
    let slot = producer.name();
    let expected_edge = object!({"from_task":from,"to_task":to,"kind":"DATA",
                "output_name":slot,"input_name":parameter});
    let expected_binding =
        object!({(parameter):{"kind":"output","task_path":from,"output_name":slot}});
    if task["bindings"] != expected_binding
        || !definition["payload"]["edges"]
            .as_array()
            .is_some_and(|edges| {
                edges
                    .iter()
                    .filter(|edge| edge["to_task"] == to)
                    .eq([&expected_edge])
            })
    {
        return Err(Error("PORT_CONSUMER_EDGE_MISMATCH"));
    }
    let bindings = &retained["bindings"];
    let environment_id = port_text(&bindings["environment_id"])?;
    let descriptor = &retained["implementation_descriptor"];
    if task["implementation"]["kind"] != "python"
        || task["implementation"]["source_identity"] != retained["implementation_identity"]
        || task["implementation"]["environment_id"] != environment_id
        || task["dependency_contract"]["environment_id"] != environment_id
    {
        return Err(Error("PORT_CONSUMER_DEFINITION_MISMATCH"));
    }
    let environment = context_records::read(
        c,
        p,
        &owner,
        sequence,
        environment_id,
        context_records::Kind::Environment,
    )?;
    let python = portable_python_requirement(&environment["payload"])
        .filter(|_| {
            descriptor["interpreter_identity"] == environment["payload"]["interpreter_identity"]
        })
        .ok_or(Error("PORT_EXECUTABLE_ENVIRONMENT_MISMATCH"))?;
    let capture = captures.first().ok_or(Error("CORRUPT_STORE"))?;
    constructions::verify_prepared_capture(c, p, capture, descriptor)?;
    let callable = flow_model::task_context::callable(task)?;
    flow_model::prepared_identity::verify_callable(descriptor, &callable)?;
    Ok(ConstructedNamedConsumer {
        workspace: port_text(&state(c)?["workspace_id"])?.into(),
        construction_id: construction.into(),
        construction_request_digest: port_text(&retained["request_digest"])?.into(),
        committed_sequence: sequence,
        environment_id: environment_id.into(),
        producer: producer.clone(),
        input: input.clone(),
        source_digest: port_text(&capture.record()["payload"]["original_digest"])?.into(),
        source_len: capture.bytes().len(),
        callable: (
            port_text(&callable["module"])?.into(),
            port_text(&callable["qualname"])?.into(),
        ),
        python,
    })
}

fn constructed_at_cut(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    construction: &str,
) -> Result<(read_operation::ReadValue, i64), Error> {
    if cut <= 0 || cut > publication::cut(c)? {
        return Err(Error("PORT_CONSTRUCTION_NOT_AT_CUT"));
    }
    let retained =
        constructions::read(c, p, construction)?.ok_or(Error("PORT_CONSTRUCTION_NOT_AT_CUT"))?;
    let sequence = retained["committed_sequence"]
        .as_str()
        .and_then(|n| n.parse::<i64>().ok())
        .filter(|seq| *seq > 0 && *seq <= cut)
        .ok_or(Error("PORT_CONSTRUCTION_NOT_AT_CUT"))?;
    if retained["state"] != "COMMITTED" {
        return Err(Error("PORT_CONSTRUCTION_NOT_AT_CUT"));
    }
    if identity::blob_digest(&canonical(&retained["command"], p)?) != retained["request_digest"] {
        return Err(Error("CORRUPT_STORE"));
    }
    builder_rejections::guard_construction(c, p, construction)?;
    Ok((retained, sequence))
}

fn port_text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("CORRUPT_STORE"))
}

impl Snapshot<'_> {
    /// Read retained construction identity beside an unresolved workspace
    /// admission without opening a workspace writer or minting input evidence.
    pub fn read_constructed_named_consumer(
        &self,
        construction: &str,
        cut: i64,
        producer: &TaskPort,
        input: &TaskPort,
    ) -> Result<ConstructedNamedConsumer, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let tx = self.connection.unchecked_transaction().map_err(db_error)?;
            self.asset_reader_live()?;
            if cut > self.cut {
                return Err(Error("PORT_CONSTRUCTION_NOT_AT_CUT"));
            }
            let result = read_constructed_consumer(
                &tx,
                self.profile,
                &self._root,
                cut,
                construction,
                (producer, input),
            )?;
            self.asset_reader_live()?;
            tx.commit().map_err(db_error)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }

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
        let environment = context_records::read(
            c,
            p,
            &owner,
            registry_sequence,
            &producer.environment_id,
            context_records::Kind::Environment,
        )?;
        let portable_python = portable_python_requirement(&environment["payload"]);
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
        // load_with_identity has already authenticated the standalone or
        // workflow Plan against its native records, not just its ID string.
        let plan = runtime_admissions::admission_record(&admission, "plan");
        let admitted_plan_id =
            require_execute_unit(plan, context, &port, &mut |n| read_operation::step(c, n))?;
        let source_record = context_records::read(
            c,
            p,
            &owner,
            registry_sequence,
            context["source_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        let max_source = source_capture_budget(p)?;
        let source_len = source_record["payload"]["byte_count"]
            .as_str()
            .and_then(|n| n.parse::<usize>().ok())
            .filter(|&n| n <= max_source)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::step(c, source_len)?;
        read_operation::native_owned_memory(c, max_source)?;
        let capture =
            source_capture::read_bytes(&self._root, source_record.into_owned(c)?, p, max_source)?;
        let source_digest = context["source_digest"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if capture.record()["payload"]["original_digest"] != source_digest {
            return Err(Error("CORRUPT_SOURCE_BYTES"));
        }
        constructions::verify_prepared_capture(
            c,
            p,
            &capture,
            &context["implementation_descriptor"],
        )?;
        flow_model::prepared_identity::verify_callable(
            &context["implementation_descriptor"],
            &context["callable"],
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
            construction: command["arguments"]["construction_id"]
                .as_str()
                .zip(command["arguments"]["construction_request_digest"].as_str())
                .map(|(id, digest)| (id.into(), digest.into())),
            admitted_plan_id: admitted_plan_id.into(),
            source_digest: source_digest.into(),
            source_len,
            environment_id: producer.environment_id,
            portable_python,
            callable_module: context["callable"]["module"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            callable_qualname: context["callable"]["qualname"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            port,
            slice,
            slot,
            write_scope,
        })
    }
}

fn portable_python_requirement(environment: &Value) -> Option<(u8, u8)> {
    if environment["closure_status"] != "OPAQUE_NONCACHEABLE"
        || !environment["editable_source_ids"].as_array()?.is_empty()
        || !environment["relevant_context_fields"]
            .as_array()?
            .is_empty()
        || environment["preparation"] != object!({"tag":"map","entries":{}})
        || !environment["dependency_files"]
            .as_array()?
            .iter()
            .all(|file| {
                matches!(
                    (file["path"].as_str(), file["role"].as_str()),
                    (
                        Some("builtin:flow_sdk/bundle-v1" | "builtin:rustflow_worker/bootstrap.py"),
                        Some("TRUSTED_BOOTSTRAP")
                    ) | (
                        Some("builtin:rustflow_worker/task.py"),
                        Some("TRUSTED_TASK_EXECUTOR")
                    )
                )
            })
    {
        return None;
    }
    let tag = environment["abi"]
        .as_str()?
        .strip_prefix("cpython-")?
        .split('-')
        .next()?;
    let minor: u8 = tag.strip_prefix('3')?.parse().ok()?;
    (minor >= 11 && tag == format!("3{minor}")).then_some((3, minor))
}

fn require_execute_unit<'a>(
    plan: &'a Value,
    context: &Value,
    port: &TaskPort,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<&'a str, Error> {
    let payload = &plan["payload"];
    for field in [
        "workspace_id",
        "definition_id",
        "environment_id",
        "source_map_id",
    ] {
        if payload[field].as_str().is_none() || payload[field] != context[field] {
            return Err(Error("PORT_ADMITTED_PLAN_MISMATCH"));
        }
    }
    let mut selected = false;
    for entry in payload["units"].as_array().ok_or(Error("CORRUPT_STORE"))? {
        let unit = &entry["unit"];
        let task_path = unit["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let name = unit["output_name"].as_str();
        charge(
            1 + task_path.len()
                + name.map_or(0, str::len)
                + port.owner().task_path().len()
                + port.name().len(),
        )?;
        if task_path == port.owner().task_path()
            && name == Some(port.name())
            && unit["mapped_key"].is_null()
            && unit["partition_key"].is_null()
        {
            if selected || entry["action"] != "EXECUTE" {
                return Err(Error("PORT_ADMITTED_PLAN_MISMATCH"));
            }
            selected = true;
        }
    }
    if !selected {
        return Err(Error("PORT_ADMITTED_PLAN_MISMATCH"));
    }
    plan["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))
}

#[cfg(test)]
mod tests {
    use super::portable_python_requirement;
    use serde_json::json;

    #[test]
    fn portable_python_requirement_accepts_every_supported_minor() {
        let environment = |abi: &str| {
            json!({
                "closure_status": "OPAQUE_NONCACHEABLE",
                "editable_source_ids": [],
                "relevant_context_fields": [],
                "preparation": {"tag": "map", "entries": {}},
                "dependency_files": [
                    {"path": "builtin:flow_sdk/bundle-v1", "role": "TRUSTED_BOOTSTRAP"},
                    {"path": "builtin:rustflow_worker/task.py", "role": "TRUSTED_TASK_EXECUTOR"},
                ],
                "abi": abi,
            })
        };
        for minor in 11..=14u8 {
            assert_eq!(
                portable_python_requirement(&environment(&format!(
                    "cpython-3{minor}-x86_64-linux-gnu"
                ))),
                Some((3, minor))
            );
        }
        for abi in [
            "cpython-310-x86_64-linux-gnu",
            "cpython-39-x86_64-linux-gnu",
            "cpython-3011-x86_64-linux-gnu",
            "pypy-311-x86_64-linux-gnu",
        ] {
            assert_eq!(
                portable_python_requirement(&environment(abi)),
                None,
                "{abi}"
            );
        }
    }
}
