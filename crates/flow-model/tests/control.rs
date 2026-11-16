use flow_model::{
    Error,
    control::{ControlProfile, ControlRule},
};

#[test]
fn control_names_are_exact_and_round_trip_without_aliases() {
    let names = [
        "all_success",
        "all_failed",
        "all_done",
        "none_failed_min_one_success",
        "one_success",
        "always",
    ];
    assert_eq!(ControlRule::BASELINE.len(), names.len());
    for (rule, name) in ControlRule::BASELINE.into_iter().zip(names) {
        assert_eq!(ControlRule::try_from(name), Ok(rule));
        assert_eq!(rule.as_str(), name);
    }
    for invalid in [
        "",
        "ALL_SUCCESS",
        " all_done",
        "always ",
        "none_failed",
        "null",
    ] {
        assert_eq!(
            ControlRule::try_from(invalid),
            Err(Error("INVALID_CONTROL_RULE"))
        );
    }
}

#[test]
fn common_names_require_explicit_versioned_profile_not_legacy_parsing() {
    let additions = [
        (
            "all_done_min_one_success",
            ControlRule::AllDoneMinOneSuccess,
        ),
        ("all_skipped", ControlRule::AllSkipped),
        ("one_failed", ControlRule::OneFailed),
        ("one_done", ControlRule::OneDone),
        ("none_failed", ControlRule::NoneFailed),
        ("none_skipped", ControlRule::NoneSkipped),
    ];
    assert_eq!(ControlRule::ALL.len(), 12);
    for (name, rule) in additions {
        assert_eq!(
            ControlRule::try_from(name),
            Err(Error("INVALID_CONTROL_RULE"))
        );
        assert_eq!(
            ControlRule::parse_for_profile(name, ControlProfile::BaselineV1),
            Err(Error("INVALID_CONTROL_RULE"))
        );
        assert_eq!(
            ControlRule::parse_for_profile(name, ControlProfile::CommonV2),
            Ok(rule)
        );
        assert_eq!(rule.as_str(), name);
        assert!(!rule.allows_root());
    }
    for rule in ControlRule::BASELINE {
        for profile in [ControlProfile::BaselineV1, ControlProfile::CommonV2] {
            assert_eq!(
                ControlRule::parse_for_profile(rule.as_str(), profile),
                Ok(rule)
            );
        }
    }
    for invalid in ["all_done_min_one_success ", "ONE_DONE", "setup_aware", ""] {
        assert_eq!(
            ControlRule::parse_for_profile(invalid, ControlProfile::CommonV2),
            Err(Error("INVALID_CONTROL_RULE"))
        );
    }
}

#[test]
fn root_control_subset_is_explicit() {
    for rule in ControlRule::ALL {
        assert_eq!(
            rule.allows_root(),
            matches!(
                rule,
                ControlRule::AllSuccess | ControlRule::AllDone | ControlRule::Always
            )
        );
    }
}
