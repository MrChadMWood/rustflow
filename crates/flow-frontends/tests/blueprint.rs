use flow_frontends::{Admission, Limits, Mode, validate};

#[test]
fn blueprint_configuration_keeps_numeric_scalars_in_the_existing_profile() {
    let source = "schema_version: 1\ndag_id: example\nproducers: {}\nblueprints:\n  component:\n    component: local.python_four@v1\n    config: {seed: 1}\n    inputs: {}\n    construction_inputs: {}\n";
    let admission = Admission {
        parser: Limits {
            bytes: 4096,
            depth: 64,
            events: 1024,
            key_bytes: 1024,
            scalar_bytes: 1048576,
            work: 100000,
        },
        integer_digits: 4096,
        retained_bytes: 1048576,
        nodes: 1024,
        response_bytes: 16375,
        schema_work: 1024,
    };
    let result = validate(source, Mode::AssetWorkflow, admission).unwrap();
    let result: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert_eq!(result["manifest"]["blueprints"][0]["config"]["seed"], 1);
    assert_eq!(result["execution_authorized"], false);
}
