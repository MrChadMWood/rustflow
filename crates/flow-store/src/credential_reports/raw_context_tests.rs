use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn context() -> Value {
    Value::Object(
        task_context::CONTEXT_REQUIRED_FIELDS
            .iter()
            .map(|field| ((*field).into(), Value::Null))
            .collect(),
    )
}

fn original_from_task(
    p: &OperationalProfile,
    context: &Value,
    construction: &Value,
    task: &Value,
) -> Result<Value, Error> {
    if flow_model::task_context::callable(task)? != context["callable"]
        || task["outputs"] != context["declared_outputs"]
        || flow_model::binding::secret_references(task, p.limits)? != context["secret_bindings"]
    {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    let expected = for_task(task, construction, p)?;
    if !expected.is_null()
        && flow_model::task_context::reviewed_bindings(
            task,
            &serde_json::Map::new(),
            &object!({"tag":"map","entries":{}}),
            p.limits,
        )? != context["input_bindings"]
    {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    if context.get("driver_authorization") != Some(&expected) {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    Ok(expected)
}

#[test]
fn raw_context_keeps_exact_closure_and_optional_presence() {
    let p = profile();
    let base = context();
    let mut values = vec![base.clone(), Value::Null, object!([])];
    for &field in &task_context::CONTEXT_REQUIRED_FIELDS {
        let mut changed = base.clone();
        changed.as_object_mut().unwrap().remove(field);
        values.push(changed);
    }
    for name in ["expansion_membership", "cleanup_scope", "unknown"] {
        for value in [Value::Null, object!({}), object!([{}, {}])] {
            let mut changed = base.clone();
            changed[name] = value;
            values.push(changed);
        }
    }
    for value in values {
        let bytes = canonical(&value, &p).unwrap();
        assert_eq!(
            raw_context::ContextRead::read(&bytes, p.limits).is_ok(),
            task_context::validate_context_fields(&value).is_ok()
        );
    }
}

#[test]
fn raw_context_equality_does_not_add_expected_encoder_refusals() {
    let p = profile();
    let mut value = context();
    value["configuration"] = Value::Array((0..20_000).map(|_| object!({"":0})).collect());
    let bytes = canonical(&value, &p).unwrap();
    let raw = raw_context::ContextRead::read(&bytes, p.limits).unwrap();
    assert_eq!(
        raw.matches("configuration", &value["configuration"]),
        Ok(true)
    );
    for expected in [
        object!(1.5),
        object!("x".repeat(p.limits.bytes + 1)),
        object!([null]),
        object!({"later":[{},{}]}),
    ] {
        assert_eq!(raw.matches("driver_authorization", &expected), Ok(false));
        assert_eq!(
            ContextInput::Value(&value).matches("driver_authorization", &expected),
            Ok(false)
        );
    }
    assert_eq!(raw.matches("driver_authorization", &Value::Null), Ok(true));
}

#[test]
fn raw_credential_task_comparisons_keep_original_short_circuit_errors() {
    let p = profile();
    let construction =
        read_operation::ReadValue::with_size_bound(object!({"command":{"arguments":{}}}), 64);
    let task = object!({"implementation":{"kind":"python","module":"fixture","qualname":"work"},
        "outputs":[],"bindings":{}});
    let mut base = context();
    base["callable"] = flow_model::task_context::callable(&task).unwrap();
    base["declared_outputs"] = object!([]);
    base["secret_bindings"] = object!({});
    let mut cases = vec![(base.clone(), task.clone())];
    for field in [
        "callable",
        "declared_outputs",
        "secret_bindings",
        "driver_authorization",
    ] {
        for wrong in [object!(false), object!([{}, {}]), object!({"wrong":null})] {
            let mut changed = base.clone();
            changed[field] = wrong;
            cases.push((changed, task.clone()));
        }
    }
    let mut invalid_task = task.clone();
    invalid_task["bindings"] = object!({"bad":{"kind":"unknown"}});
    for field in ["callable", "declared_outputs"] {
        let mut changed = base.clone();
        changed[field] = Value::Null;
        cases.push((changed, invalid_task.clone()));
    }
    cases.push((base.clone(), invalid_task));
    for (value, task) in cases {
        let expected = original_from_task(&p, &value, &construction, &task);
        let bytes = canonical(&value, &p).unwrap();
        let raw = raw_context::ContextRead::read(&bytes, p.limits).unwrap();
        assert_eq!(
            derive_from_task(&p, &ContextInput::Canonical(&raw), &construction, &task),
            expected
        );
        assert_eq!(
            derive_from_task(&p, &ContextInput::Value(&value), &construction, &task),
            expected
        );
    }
    assert_eq!(
        original_from_task(&p, &base, &construction, &task),
        Ok(Value::Null)
    );
}
