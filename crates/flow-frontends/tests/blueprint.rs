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

#[test]
fn configuration_parser_and_schema_share_exact_fit_without_renewal() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let schema = serde_json::json!(true);
    let config = serde_json::json!({"seed":1});
    // Locate the boundary through the public validator, then test both
    // independent allowances at that boundary and at one unit less.
    let parser_fit = (1..1024)
        .find(|work| {
            flow_frontends::blueprint::validate_config(&schema, &config, &profile, 1024, *work)
                .is_ok()
        })
        .unwrap();
    let schema_fit = (1..1024)
        .find(|work| {
            flow_frontends::blueprint::validate_config(
                &schema, &config, &profile, *work, parser_fit,
            )
            .is_ok()
        })
        .unwrap();
    assert!(parser_fit > schema_fit);
    assert_eq!(
        flow_frontends::blueprint::validate_config(
            &schema, &config, &profile, schema_fit, parser_fit
        ),
        Ok(())
    );
    assert!(
        flow_frontends::blueprint::validate_config(
            &schema,
            &config,
            &profile,
            schema_fit,
            parser_fit - 1
        )
        .is_err()
    );
    assert!(
        flow_frontends::blueprint::validate_config(
            &schema,
            &config,
            &profile,
            schema_fit - 1,
            parser_fit
        )
        .is_err()
    );
    // Two equal shares succeed; an aggregate one unit short cannot give both
    // instances the individually sufficient share.
    for _ in 0..2 {
        assert!(
            flow_frontends::blueprint::validate_config(
                &schema,
                &config,
                &profile,
                schema_fit * 2 / 2,
                parser_fit * 2 / 2
            )
            .is_ok()
        );
        assert!(
            flow_frontends::blueprint::validate_config(
                &schema,
                &config,
                &profile,
                schema_fit,
                (parser_fit * 2 - 1) / 2
            )
            .is_err()
        );
    }
}
