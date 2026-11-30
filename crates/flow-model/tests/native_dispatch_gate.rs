use flow_model::native_dispatch_gate::{DispatchGate::*, GateCommand::*, GateDecision::*, decide};

#[test]
fn only_explicit_reservation_can_advance() {
    for command in [Authorize, SealWithoutAuthorization] {
        assert_eq!(decide(None, command), Refused);
    }
    for state in [Reserved, Authorized, SealedWithoutAuthorization] {
        assert_eq!(
            flow_model::native_dispatch_gate::DispatchGate::parse(state.label()),
            Ok(state)
        );
    }
    for malformed in ["", "unknown", "Reserved", "authorized "] {
        assert!(flow_model::native_dispatch_gate::DispatchGate::parse(malformed).is_err());
    }
}

#[test]
fn lost_authorization_ack_can_never_be_replayed_or_sealed_as_non_start() {
    let Advance(committed) = decide(Some(Reserved), Authorize) else {
        panic!("initial authorization was refused")
    };
    assert_eq!(committed, Authorized);
    // A client that didn't see the first response, and recovery after restore,
    // both encounter the already committed state, not a fresh grant.
    assert_eq!(decide(Some(committed), Authorize), Retained);
    assert_eq!(decide(Some(committed), SealWithoutAuthorization), Refused);
}

#[test]
fn sealing_is_idempotent_and_permanently_blocks_delayed_authorization() {
    let Advance(sealed) = decide(Some(Reserved), SealWithoutAuthorization) else {
        panic!("initial seal was refused")
    };
    assert_eq!(sealed, SealedWithoutAuthorization);
    assert_eq!(decide(Some(sealed), SealWithoutAuthorization), Retained);
    assert_eq!(decide(Some(sealed), Authorize), Refused);
}
