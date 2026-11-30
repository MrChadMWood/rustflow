use super::{
    IO_TIMEOUT, InboxHoldSelector, OperatorRecoveryError, Selection, parse_object, read_frame,
    write_until,
};
use crate::operator_recovery::unix_eligibility::{
    EligibilityError, EligibilitySelection, PeerEligibilityGrant, record_selected,
};
use flow_model::{native_non_start::EligibilityRecording, native_task::InvocationId};
use serde::{Deserialize, Serialize};
use std::{io, os::unix::net::UnixStream, time::Instant};

const ELIGIBILITY: u8 = 4;
pub(super) const ELIGIBLE: u8 = 9;
// Nine valid keys (up to 128 bytes apiece) plus the JSON envelope.
pub(super) const MAX_ELIGIBILITY_REQUEST: usize = 2048;

// Spell out the flat schema so unknown fields fail closed, independently of
// the three hold-only modes. Authorization and evidence are never wire fields.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EligibilityFrame {
    version: u8,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    attempt: String,
    hold_generation: i64,
    replacement_run: String,
    replacement_revision: String,
    replacement_task: String,
}

impl EligibilityFrame {
    pub(super) fn new(selection: EligibilitySelection) -> Option<Self> {
        let EligibilitySelection {
            deployment,
            original,
            attempt,
            hold_generation,
            replacement,
        } = selection;
        let hold = InboxHoldSelector {
            deployment,
            invocation: original,
            attempt,
            generation: hold_generation,
        };
        if !hold.is_valid() || !replacement.is_valid() || replacement == hold.invocation {
            return None;
        }
        Some(Self {
            version: ELIGIBILITY,
            namespace: hold.deployment.namespace,
            incarnation: hold.deployment.incarnation,
            run: hold.invocation.run,
            revision: hold.invocation.revision,
            task: hold.invocation.task,
            attempt: hold.attempt.as_str().to_owned(),
            hold_generation: hold.generation,
            replacement_run: replacement.run,
            replacement_revision: replacement.revision,
            replacement_task: replacement.task,
        })
    }

    fn parse(bytes: &[u8]) -> Result<EligibilitySelection, OperatorRecoveryError> {
        let frame: Self = parse_object(bytes)?;
        let hold = Selection {
            version: frame.version,
            namespace: frame.namespace,
            incarnation: frame.incarnation,
            run: frame.run,
            revision: frame.revision,
            task: frame.task,
            attempt: frame.attempt,
            hold_generation: frame.hold_generation,
        }
        .into_selector(ELIGIBILITY)?;
        let replacement = InvocationId {
            run: frame.replacement_run,
            revision: frame.replacement_revision,
            task: frame.replacement_task,
        };
        if !replacement.is_valid() || replacement == hold.invocation {
            return Err(OperatorRecoveryError::InvalidSelection);
        }
        Ok(EligibilitySelection {
            deployment: hold.deployment,
            original: hold.invocation,
            attempt: hold.attempt,
            hold_generation: hold.generation,
            replacement,
        })
    }
}

/// Serve one v4 eligibility request from a restricted listener on a blocking
/// stream. The peer half-closes after at most 2048 bytes. Request and reply I/O
/// each have an absolute two-second deadline; the caller provides the store
/// and its operation limits. The response is one byte: `9` for recorded or
/// retained, `1` denied, `2` invalid, `3` stale, or `5` unconfirmed. A missing or
/// unconfirmed reply is not proof of non-commit; consult passive history.
pub fn serve_eligibility_once(
    stream: UnixStream,
    grant: &PeerEligibilityGrant,
    store: &mut impl EligibilityRecording,
) -> io::Result<()> {
    let allowed = rustix::net::sockopt::socket_peercred(&stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid);
    let mut buffer = [0; MAX_ELIGIBILITY_REQUEST + 1];
    // Drain a bounded frame to deliver a clean refusal to a denied peer,
    // without ever parsing or acting on its bytes.
    let frame = read_frame(&stream, &mut buffer);
    let reply = if !allowed {
        1
    } else if let Ok(selection) = frame.and_then(EligibilityFrame::parse) {
        match record_selected(&stream, grant, store, &selection) {
            Ok(_) => ELIGIBLE,
            Err(EligibilityError::Denied) => 1,
            Err(EligibilityError::StaleSelection) => 3,
            Err(EligibilityError::ReadRejected | EligibilityError::DecisionUnconfirmed) => 5,
        }
    } else {
        2
    };
    write_until(&stream, &[reply], Instant::now() + IO_TIMEOUT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operator_recovery::unix_inbox::{RECONCILE, SEAL, STOP, parse_frame};
    use flow_model::{native_task::Deployment, protected_admission::StableKey};
    use serde_json::{json, to_vec};
    use std::{io::Write, net::Shutdown};

    #[test]
    fn eligibility_frame_is_flat_strict_and_disjoint() {
        let key = |c: &str| c.repeat(128);
        let selection = EligibilitySelection {
            deployment: Deployment {
                namespace: key("n"),
                incarnation: key("i"),
            },
            original: InvocationId {
                run: key("o"),
                revision: key("v"),
                task: key("t"),
            },
            attempt: StableKey::new(&key("a")).unwrap(),
            hold_generation: i64::MAX,
            replacement: InvocationId {
                run: key("r"),
                revision: key("s"),
                task: key("u"),
            },
        };
        let mut object = json!({
            "version": 4,
            "namespace": key("n"),
            "incarnation": key("i"),
            "run": key("o"),
            "revision": key("v"),
            "task": key("t"),
            "attempt": key("a"),
            "hold_generation": i64::MAX,
            "replacement_run": key("r"),
            "replacement_revision": key("s"),
            "replacement_task": key("u"),
        });
        let frame = EligibilityFrame::new(selection).unwrap();
        assert_eq!(serde_json::to_value(&frame).unwrap(), object);
        let bytes = to_vec(&frame).unwrap();
        assert!(bytes.len() <= MAX_ELIGIBILITY_REQUEST);
        let parsed = EligibilityFrame::parse(&bytes).unwrap();
        assert_eq!(parsed.replacement.task, key("u"));
        for version in [RECONCILE, STOP, SEAL] {
            assert!(parse_frame(&bytes, version).is_err());
            object["version"] = json!(version);
            assert!(EligibilityFrame::parse(&to_vec(&object).unwrap()).is_err());
        }
        object["version"] = json!(ELIGIBILITY);
        object["actor"] = json!("untrusted");
        assert!(EligibilityFrame::parse(&to_vec(&object).unwrap()).is_err());
        let object = object.as_object_mut().unwrap();
        object.remove("actor");
        object.remove("replacement_task");
        assert!(EligibilityFrame::parse(&to_vec(&object).unwrap()).is_err());
    }

    #[test]
    fn eligibility_request_framing_rejects_a_byte_over_the_cap() {
        for size in [MAX_ELIGIBILITY_REQUEST, MAX_ELIGIBILITY_REQUEST + 1] {
            let (server, mut client) = UnixStream::pair().unwrap();
            client.write_all(&vec![b' '; size]).unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            let mut buffer = [0; MAX_ELIGIBILITY_REQUEST + 1];
            let frame = read_frame(&server, &mut buffer);
            if size == MAX_ELIGIBILITY_REQUEST {
                assert_eq!(frame.unwrap().len(), size);
            } else {
                assert!(frame.is_err());
            }
        }
    }
}
