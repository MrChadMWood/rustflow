use super::{
    IO_TIMEOUT, InboxHoldSelector, OperatorRecoveryError, Selection, parse_object, read_frame,
    write_until,
};
use crate::operator_recovery::{
    unix_eligibility::{self, EligibilityError, EligibilitySelection, PeerEligibilityGrant},
    unix_repeat::{self, PeerRepeatGrant, RepeatError, RepeatSelection},
};
use flow_model::{
    native_non_start::EligibilityRecording, native_repeat::RepeatRecording,
    native_task::InvocationId,
};
use serde::{Deserialize, Serialize};
use std::{io, os::unix::net::UnixStream, time::Instant};

pub(super) const ELIGIBILITY: u8 = 4;
pub(super) const REPEAT: u8 = 5;
pub(super) const ELIGIBLE: u8 = 9;
pub(super) const REPEAT_RECORDED: u8 = 10;
// Nine valid keys (up to 128 bytes apiece) plus the JSON envelope.
pub(super) const MAX_REPLACEMENT_REQUEST: usize = 2048;

// Spell out the flat schema so unknown fields fail closed, independently of
// the three hold-only modes. Authorization and evidence are never wire fields.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReplacementFrame {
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

impl ReplacementFrame {
    pub(super) fn new(
        version: u8,
        hold: InboxHoldSelector,
        replacement: InvocationId,
    ) -> Option<Self> {
        if !hold.is_valid() || !replacement.is_valid() || replacement == hold.invocation {
            return None;
        }
        Some(Self {
            version,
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

    fn parse(
        bytes: &[u8],
        version: u8,
    ) -> Result<(InboxHoldSelector, InvocationId), OperatorRecoveryError> {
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
        .into_selector(version)?;
        let replacement = InvocationId {
            run: frame.replacement_run,
            revision: frame.replacement_revision,
            task: frame.replacement_task,
        };
        if !replacement.is_valid() || replacement == hold.invocation {
            return Err(OperatorRecoveryError::InvalidSelection);
        }
        Ok((hold, replacement))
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
    serve_replacement_once(
        stream,
        grant.uid,
        ELIGIBILITY,
        |stream, hold, replacement| {
            let selection = EligibilitySelection {
                deployment: hold.deployment,
                original: hold.invocation,
                attempt: hold.attempt,
                hold_generation: hold.generation,
                replacement,
            };
            match unix_eligibility::record_selected(stream, grant, store, &selection) {
                Ok(_) => ELIGIBLE,
                Err(EligibilityError::Denied) => 1,
                Err(EligibilityError::StaleSelection) => 3,
                Err(EligibilityError::ReadRejected | EligibilityError::DecisionUnconfirmed) => 5,
            }
        },
    )
}

/// Serve one v5 deliberate-repeat audit request on an accepted private blocking
/// stream. The peer half-closes after at most 2048 bytes; request and reply I/O
/// each have an absolute two-second deadline. The selector has the same flat
/// fields as v4 eligibility, but only v5 is accepted. Risk acceptance and all
/// policy come from the grant. The caller supplies the store and its limits.
/// Reply `10` acknowledges either a new or retained audit; `1` is denied,
/// `2` invalid, `3` stale, and `5` unconfirmed. After an ambiguous response,
/// check passive repeat history. No reservation or dispatch is authorized here.
pub fn serve_repeat_once(
    stream: UnixStream,
    grant: &PeerRepeatGrant,
    store: &mut impl RepeatRecording,
) -> io::Result<()> {
    serve_replacement_once(stream, grant.uid, REPEAT, |stream, hold, replacement| {
        let selection = RepeatSelection {
            deployment: hold.deployment,
            original: hold.invocation,
            attempt: hold.attempt,
            hold_generation: hold.generation,
            replacement,
        };
        match unix_repeat::record_selected(stream, grant, store, &selection) {
            Ok(_) => REPEAT_RECORDED,
            Err(RepeatError::Denied) => 1,
            Err(RepeatError::StaleSelection) => 3,
            Err(RepeatError::ReadRejected | RepeatError::DecisionUnconfirmed) => 5,
        }
    })
}

fn serve_replacement_once(
    stream: UnixStream,
    uid: u32,
    version: u8,
    act: impl FnOnce(&UnixStream, InboxHoldSelector, InvocationId) -> u8,
) -> io::Result<()> {
    let allowed =
        rustix::net::sockopt::socket_peercred(&stream).is_ok_and(|peer| peer.uid.as_raw() == uid);
    let mut buffer = [0; MAX_REPLACEMENT_REQUEST + 1];
    // Drain a bounded frame to deliver a clean refusal to a denied peer,
    // without ever parsing or acting on its bytes.
    let frame = read_frame(&stream, &mut buffer);
    let reply = if !allowed {
        1
    } else if let Ok((hold, replacement)) =
        frame.and_then(|bytes| ReplacementFrame::parse(bytes, version))
    {
        act(&stream, hold, replacement)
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
    use std::{
        io::{Read, Write},
        net::Shutdown,
    };

    fn maximal_selector() -> (InboxHoldSelector, InvocationId) {
        let key = |c: &str| c.repeat(128);
        (
            InboxHoldSelector {
                deployment: Deployment {
                    namespace: key("n"),
                    incarnation: key("i"),
                },
                invocation: InvocationId {
                    run: key("o"),
                    revision: key("v"),
                    task: key("t"),
                },
                attempt: StableKey::new(&key("a")).unwrap(),
                generation: i64::MAX,
            },
            InvocationId {
                run: key("r"),
                revision: key("s"),
                task: key("u"),
            },
        )
    }

    #[test]
    fn replacement_frames_are_flat_strict_and_disjoint() {
        let key = |c: &str| c.repeat(128);
        let (hold, replacement) = maximal_selector();
        let mut object = json!({
            "version": 5,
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
        let frame = ReplacementFrame::new(REPEAT, hold, replacement).unwrap();
        assert_eq!(serde_json::to_value(&frame).unwrap(), object);
        let bytes = to_vec(&frame).unwrap();
        assert!(bytes.len() <= MAX_REPLACEMENT_REQUEST);
        let (_, replacement) = ReplacementFrame::parse(&bytes, REPEAT).unwrap();
        assert_eq!(replacement.task, key("u"));
        assert!(ReplacementFrame::parse(&bytes, ELIGIBILITY).is_err());
        for version in [RECONCILE, STOP, SEAL] {
            assert!(parse_frame(&bytes, version).is_err());
            object["version"] = json!(version);
            assert!(ReplacementFrame::parse(&to_vec(&object).unwrap(), REPEAT).is_err());
        }
        object["version"] = json!(ELIGIBILITY);
        let v4 = to_vec(&object).unwrap();
        assert!(ReplacementFrame::parse(&v4, ELIGIBILITY).is_ok());
        assert!(ReplacementFrame::parse(&v4, REPEAT).is_err());

        object["version"] = json!(REPEAT);
        for field in ["actor", "reason", "writes", "risk"] {
            object[field] = json!("untrusted");
            assert!(ReplacementFrame::parse(&to_vec(&object).unwrap(), REPEAT).is_err());
            object.as_object_mut().unwrap().remove(field);
        }
        let mut duplicate = bytes.clone();
        duplicate.pop();
        duplicate.extend_from_slice(b",\"version\":5}");
        assert!(ReplacementFrame::parse(&duplicate, REPEAT).is_err());
        object.as_object_mut().unwrap().remove("replacement_task");
        assert!(ReplacementFrame::parse(&to_vec(&object).unwrap(), REPEAT).is_err());
    }

    #[test]
    fn repeat_request_at_cap_is_accepted_but_one_more_byte_is_refused() {
        for size in [MAX_REPLACEMENT_REQUEST, MAX_REPLACEMENT_REQUEST + 1] {
            let (server, mut client) = UnixStream::pair().unwrap();
            let (hold, replacement) = maximal_selector();
            let mut bytes =
                to_vec(&ReplacementFrame::new(REPEAT, hold, replacement).unwrap()).unwrap();
            bytes.resize(size, b' ');
            client.write_all(&bytes).unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            let allowed = size == MAX_REPLACEMENT_REQUEST;
            let uid = rustix::net::sockopt::socket_peercred(&server)
                .unwrap()
                .uid
                .as_raw();
            serve_replacement_once(server, uid, REPEAT, |_, _, _| {
                assert!(allowed);
                REPEAT_RECORDED
            })
            .unwrap();
            let mut reply = Vec::new();
            client.read_to_end(&mut reply).unwrap();
            assert_eq!(reply, [if allowed { REPEAT_RECORDED } else { 2 }]);
        }
    }
}
