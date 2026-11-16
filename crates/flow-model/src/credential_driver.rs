//! Generic, passive provider request/report contracts. Catalogue approval and
//! executable artifact discovery belong to runtime, never this model.
use crate::{
    Error, Limits,
    credential_use::{CredentialUseContract, DriverInvocation},
    identity,
    json::FieldRead,
    provider_operation,
    task_output::{DeclaredOutputSet, ReadOutputSlot},
    value,
};
use serde_json::{Value, json};

pub fn build_digest(descriptor: &Value) -> Result<&str, Error> {
    descriptor["implementation"]["implementation_id"]
        .as_str()
        .and_then(|s| s.strip_prefix("fingerprint:"))
        .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))
}
pub fn validate_request(request: &Value, descriptor: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(request, limits)?;
    provider_operation::validate_descriptor(descriptor, limits)?;
    let semantic = &descriptor["contract"];
    let mut names = vec!["driver_id", "operation"];
    for field in semantic["input_fields"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
    {
        names.push(field.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?);
    }
    value::exact_fields(
        request.as_object().ok_or(Error("INVALID_DRIVER_REQUEST"))?,
        &names,
    )?;
    if request["driver_id"] != semantic["provider_id"]
        || request["operation"] != semantic["operation"]
    {
        return Err(Error("UNSUPPORTED_CREDENTIAL_DRIVER"));
    }
    for name in ["account_scope", "resource_scope", "subject_id"] {
        provider_operation::identifier(&request[name])?;
    }
    for name in names.into_iter().skip(2) {
        if request[name].as_str().is_none() {
            return Err(Error("INVALID_DRIVER_REQUEST"));
        }
    }
    Ok(())
}
pub fn contract(
    request: &Value,
    descriptor: &Value,
    reference: Option<&str>,
    scope: Option<&str>,
) -> Result<Value, Error> {
    let mut outputs = descriptor["contract"]["report_outputs"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        .clone();
    for output in &mut outputs {
        output["subject_id"] = request["subject_id"].clone();
    }
    let references = match (reference, scope) {
        (Some(reference), Some(scope)) => {
            json!({"credential":{"reference_id":reference,"capability_scope":scope}})
        }
        (None, None) => json!({}),
        _ => return Err(Error("INVALID_DRIVER_GRANT")),
    };
    Ok(
        json!({"schema_version":1,"driver_id":request["driver_id"],"driver_build_digest":build_digest(descriptor)?,"operation":request["operation"],
        "account_scope":request["account_scope"],"resource_scope":request["resource_scope"],"delivery":"SUPERVISED_PRIVATE_FRAME_V1", "credential_bindings":references,
        "reporting":{"mode":"DECLARED_DRIVER_METADATA_V1","outputs":outputs}}),
    )
}
pub fn resource_request(entry: &Value) -> Result<Value, Error> {
    let mut request = json!({"driver_id":entry["driver_id"],"operation":entry["operation"]});
    for field in entry["descriptor"]["contract"]["input_fields"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
    {
        let field = field.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        request[field] = entry[field].clone();
    }
    Ok(request)
}
pub fn validate_resources(metadata: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(metadata, limits)?;
    let mut seen = std::collections::BTreeSet::new();
    for entry in metadata.as_array().ok_or(Error("INVALID_DRIVER_GRANT"))? {
        let descriptor = &entry["descriptor"];
        let resource = entry["resource_ref"]
            .as_str()
            .ok_or(Error("INVALID_DRIVER_GRANT"))?;
        if !resource.is_empty() {
            provider_operation::identifier(&entry["resource_ref"])?;
        }
        provider_operation::validate_descriptor(descriptor, limits)?;
        let mut names = vec![
            "driver_id",
            "driver_build_digest",
            "operation",
            "reference_id",
            "capability_scope",
            "descriptor",
            "resource_ref",
        ];
        for name in descriptor["contract"]["input_fields"]
            .as_array()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        {
            names.push(name.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?);
        }
        value::exact_fields(
            entry.as_object().ok_or(Error("INVALID_DRIVER_GRANT"))?,
            &names,
        )?;
        if entry["driver_build_digest"] != build_digest(descriptor)? {
            return Err(Error("DRIVER_BUILD_MISMATCH"));
        }
        let request = resource_request(entry)?;
        validate_request(&request, descriptor, limits)?;
        let references = descriptor["contract"]["credential_inputs"]
            .as_array()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        if references.len() > 1 || references.first().is_some_and(|v| v != "credential") {
            return Err(Error("UNSUPPORTED_PROVIDER_CREDENTIALS"));
        }
        let body = contract(
            &request,
            descriptor,
            entry["reference_id"].as_str(),
            entry["capability_scope"].as_str(),
        )?;
        if references.is_empty()
            != body["credential_bindings"]
                .as_object()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?
                .is_empty()
        {
            return Err(Error("INVALID_DRIVER_GRANT"));
        }
        CredentialUseContract::parse(&body, limits)?;
        if !seen.insert(identity::canonical(&request, limits)?) {
            return Err(Error("AMBIGUOUS_DRIVER_RESOURCE_GRANT"));
        }
    }
    Ok(())
}
pub fn request_from_task(
    task: &Value,
    resources: &Value,
    limits: Limits,
) -> Result<Option<Value>, Error> {
    let implementation = &task["implementation"];
    if implementation["kind"] != "provider_operation" {
        return Ok(None);
    }
    provider_operation::validate_implementation(implementation, limits)?;
    validate_resources(resources, limits)?;
    let grant = resources
        .as_array()
        .ok_or(Error("INVALID_DRIVER_GRANT"))?
        .iter()
        .find(|entry| {
            entry["driver_id"] == implementation["provider_id"]
                && entry["operation"] == implementation["operation"]
                && (implementation["resource_ref"] == ""
                    || entry["resource_ref"] == implementation["resource_ref"])
        })
        .ok_or(Error("DRIVER_RESOURCE_NOT_AUTHORIZED"))?;
    let descriptor = &grant["descriptor"];
    if implementation["contract_id"] != descriptor["contract"]["contract_id"]
        || implementation["implementation_id"] != descriptor["implementation"]["implementation_id"]
    {
        return Err(Error("DRIVER_BUILD_MISMATCH"));
    }
    let mut names: Vec<&str> = descriptor["contract"]["input_fields"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        .iter()
        .map(|v| v.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR")))
        .collect::<Result<_, _>>()?;
    for credential in descriptor["contract"]["credential_inputs"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
    {
        names.push(
            credential
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
        );
    }
    let bindings = task["bindings"]
        .as_object()
        .ok_or(Error("INVALID_DRIVER_REQUEST"))?;
    value::exact_fields(bindings, &names)?;
    let mut request =
        json!({"driver_id":implementation["provider_id"],"operation":implementation["operation"]});
    for field in descriptor["contract"]["input_fields"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
    {
        let field = field.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        let binding = &bindings[field];
        value::exact_fields(
            binding.as_object().ok_or(Error("INVALID_DRIVER_REQUEST"))?,
            &["kind", "value"],
        )?;
        value::exact_fields(
            binding["value"]
                .as_object()
                .ok_or(Error("INVALID_DRIVER_REQUEST"))?,
            &["tag", "value"],
        )?;
        if binding["kind"] != "literal" || binding["value"]["tag"] != "text" {
            return Err(Error("INVALID_DRIVER_REQUEST"));
        }
        request[field] = binding["value"]["value"].clone();
    }
    validate_request(&request, descriptor, limits)?;
    let outputs = DeclaredOutputSet::parse(&task["outputs"], limits.nodes, limits)?;
    let expected: std::collections::BTreeSet<&str> = descriptor["contract"]["report_outputs"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        .iter()
        .map(|v| {
            v["name"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))
        })
        .collect::<Result<_, _>>()?;
    if outputs.names().collect::<std::collections::BTreeSet<_>>() != expected
        || task["outputs"]
            .as_array()
            .ok_or(Error("INVALID_DRIVER_REQUEST"))?
            .iter()
            .any(|port| port["codec"] != "json" || port["optional"] != false)
    {
        return Err(Error("UNSUPPORTED_DRIVER_OUTPUTS"));
    }
    Ok(Some(request))
}
pub fn select_authorization(
    request: &Value,
    references: &Value,
    metadata: &Value,
    limits: Limits,
) -> Result<Value, Error> {
    validate_resources(metadata, limits)?;
    let grant = metadata
        .as_array()
        .ok_or(Error("INVALID_DRIVER_GRANT"))?
        .iter()
        .find(|entry| resource_request(entry).is_ok_and(|value| value == *request))
        .ok_or(Error("DRIVER_RESOURCE_NOT_AUTHORIZED"))?;
    let descriptor = &grant["descriptor"];
    validate_request(request, descriptor, limits)?;
    let body = contract(
        request,
        descriptor,
        grant["reference_id"].as_str(),
        grant["capability_scope"].as_str(),
    )?;
    if body["credential_bindings"] != *references {
        return Err(Error("SECRET_NOT_AUTHORIZED"));
    }
    Ok(json!({"credential_use":body,"request":request,"descriptor":descriptor}))
}
fn metadata_field(read: Option<FieldRead<'_>>) -> Result<FieldRead<'_>, Error> {
    read.ok_or(Error("CREDENTIAL_REPORT_REFUSED"))
}
fn decode_metadata(value: FieldRead<'_>) -> Result<Value, Error> {
    let tag = metadata_field(value.member("tag")?)?.text(Error("CREDENTIAL_REPORT_REFUSED"))?;
    match tag.as_ref() {
        "text" => Ok(Value::String(
            metadata_field(value.member("value")?)?
                .text(Error("CREDENTIAL_REPORT_REFUSED"))?
                .into_owned(),
        )),
        "map" => {
            let mut result = serde_json::Map::new();
            let entries = metadata_field(value.member("entries")?)?;
            if entries.object_len()?.is_none() {
                return Err(Error("CREDENTIAL_REPORT_REFUSED"));
            }
            entries.visit_object(&mut |name, item| {
                result.insert(name.to_owned(), decode_metadata(item)?);
                Ok(())
            })?;
            Ok(Value::Object(result))
        }
        _ => Err(Error("CREDENTIAL_REPORT_REFUSED")),
    }
}
pub fn validate_completion(
    proposal: &Value,
    authorization: &Value,
    outputs: &Value,
    limits: Limits,
    inline_limit: usize,
) -> Result<(), Error> {
    validate_completion_read(
        FieldRead::Value(proposal),
        authorization,
        outputs,
        limits,
        inline_limit,
    )
}

pub fn validate_completion_read(
    proposal: FieldRead<'_>,
    authorization: &Value,
    outputs: &Value,
    limits: Limits,
    inline_limit: usize,
) -> Result<(), Error> {
    (|| {
        if !match proposal.member("type")? {
            Some(kind) => kind.equals_value(&json!("COMPLETION_PROPOSED"))?,
            None => false,
        } {
            return Err(Error("CREDENTIAL_REPORT_REFUSED"));
        }
        let declared = DeclaredOutputSet::parse(outputs, limits.nodes, limits)?;
        let fields = proposal
            .path(&["payload", "entries"])?
            .ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?;
        let slots = declared.propose_read(fields, limits, inline_limit)?;
        if !slots.succeeded() {
            return Ok(());
        }
        let mut report = serde_json::Map::new();
        for name in slots.names() {
            let Some(ReadOutputSlot::Scalar(value)) = slots.slot(name) else {
                return Err(Error("CREDENTIAL_REPORT_REFUSED"));
            };
            report.insert(name.to_owned(), decode_metadata(value)?);
        }
        let body = &authorization["credential_use"];
        let descriptor = &authorization["descriptor"];
        provider_operation::validate_descriptor(descriptor, limits)?;
        let selected = DriverInvocation {
            driver_id: descriptor["contract"]["provider_id"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
            driver_build_digest: build_digest(descriptor)?,
            operation: descriptor["contract"]["operation"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
            account_scope: body["account_scope"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?,
            resource_scope: body["resource_scope"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?,
            delivery: "SUPERVISED_PRIVATE_FRAME_V1",
            credential_bindings: &body["credential_bindings"],
            reporting: &body["reporting"],
        };
        CredentialUseContract::parse(body, limits)?
            .authorize(&selected)?
            .validate_report(&Value::Object(report), limits)
    })()
    .map_err(|_| Error("CREDENTIAL_REPORT_REFUSED"))
}
