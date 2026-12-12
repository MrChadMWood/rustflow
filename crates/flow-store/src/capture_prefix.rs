//! Exact one-row source projection and independently pinned event-time testimony.
use flow_model::{
    Error,
    check::CheckSubject,
    identity::{blob_digest, canonical},
    native_task::{
        Checkpoint, Completion, Deployment, EmptyCapture, InvocationId, OutcomeStatus, valid_digest,
    },
    result_bundle::NativeMaterialization,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json as object};

pub const STREAM: &str = "timestamped-sample-orders-v1";
pub(crate) const READER: &[u8] = b"fixture-timestamped-source-reader-v1";
pub(crate) const ATTESTATION: &str = "fixture-owner-event-time-prefix-unix-seconds-v1";
pub(crate) const CAPTURE_REFERENCE: &str = "rustflow.native-capture-source-evidence.v1";
pub(crate) const POLICY: &str = "rustflow.native-pinned-prefix-unix-seconds.v1";
pub(crate) const ACCEPTED_CLOSURE: &str = "rustflow.native-freshness-accepted-closure.v1";
pub(crate) const LIMIT: usize = 4096;
pub(crate) const MAX_UNIX_SECOND: u64 = 253_402_300_799;
pub(crate) const INVALID: Error = Error("INVALID_FRESHNESS_OPERAND");
pub(crate) const NOT_BOUND: Error = Error("FRESHNESS_OPERAND_NOT_BOUND");

#[derive(Debug, PartialEq)]
pub(crate) struct Claim<'a> {
    pub(crate) snapshot: &'a str,
    pub(crate) coordinate: &'a str,
    pub(crate) observed_at: u64,
    pub(crate) complete_before: u64,
}

pub(crate) fn unknown(reason: &str) -> Value {
    object!({"status":"UNKNOWN","reason":reason})
}

// Callers must bind the claim and policy to the accepted subject first.
pub(crate) fn assess_prefix(
    claim: &Claim<'_>,
    required_complete_before: u64,
    expires_at: u64,
    evaluated_at: u64,
) -> Result<(&'static str, bool), &'static str> {
    if evaluated_at < claim.observed_at || claim.observed_at >= expires_at {
        return Err("OBSERVATION_OUTSIDE_EVALUATION_WINDOW");
    }
    let reaches_horizon = claim.complete_before >= required_complete_before;
    let status = if evaluated_at >= expires_at {
        "EXPIRED"
    } else if reaches_horizon {
        "FRESH"
    } else {
        "SHORT"
    };
    Ok((status, reaches_horizon))
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    canonical(
        &serde_json::to_value(value).map_err(|_| INVALID)?,
        crate::storage_format::limits(),
    )
}

pub(crate) fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T, Error> {
    if bytes.len() > LIMIT {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let value = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
    if encode(&value)? != bytes {
        return Err(INVALID);
    }
    Ok(value)
}

pub(crate) fn commitment(
    completion: &Completion,
    source_reference_digest: Option<&str>,
) -> Result<String, Error> {
    Ok(blob_digest(&encode(&object!({
        "format": ACCEPTED_CLOSURE,
        "completion": completion,
        "source_reference_digest": source_reference_digest
    }))?))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Row {
    pub(crate) seq: u64,
    pub(crate) order: String,
    pub(crate) event_at: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub(crate) stream: String,
    pub(crate) sealed_through: u64,
    pub(crate) row: Row,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Attestation {
    pub(crate) kind: String,
    pub(crate) coordinate: String,
    pub(crate) snapshot: String,
    pub(crate) cut: i64,
    pub(crate) observed_at: u64,
    pub(crate) complete_before: u64,
}

pub(crate) fn cursor(seq: u64) -> String {
    blob_digest(format!("{STREAM}\0{seq}").as_bytes())
}

pub(crate) fn capture_at(after: u64, pin: &str) -> Result<EmptyCapture, Error> {
    let through = after.checked_add(1).ok_or(INVALID)?;
    if !valid_digest(pin) {
        return Err(INVALID);
    }
    Ok(EmptyCapture {
        source: STREAM.into(),
        expected_revision: i64::try_from(after).map_err(|_| INVALID)?,
        next_cursor: cursor(through),
        window: blob_digest(&encode(&(READER, STREAM, after, through, pin))?),
        schema: blob_digest(&encode(&[
            ["seq", "uint64"],
            ["order", "string"],
            ["event_at", "unix_seconds"],
        ])?),
    })
}

impl Snapshot {
    pub(crate) fn observe(
        &self,
        pin: &str,
        head: &Checkpoint,
    ) -> Result<(EmptyCapture, Vec<u8>), Error> {
        let after = u64::try_from(head.revision).map_err(|_| INVALID)?;
        let capture = capture_at(after, pin)?;
        let through = after + 1;
        if self.stream != STREAM
            || self.sealed_through != through
            || self.row.seq != through
            || head.cursor != (after != 0).then(|| cursor(after))
        {
            return Err(NOT_BOUND);
        }
        Ok((capture, encode(&[&self.row])?))
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
    pub(crate) format: String,
    pub(crate) deployment: Deployment,
    pub(crate) producer: InvocationId,
    pub(crate) coordinate: String,
    pub(crate) binding: String,
    pub(crate) snapshot: String,
    pub(crate) observed_at: u64,
    pub(crate) required_before: u64,
    pub(crate) expires_at: u64,
    pub(crate) evaluated_at: u64,
}

impl Policy {
    pub(crate) fn check_binding(
        &self,
        deployment: &Deployment,
        producer: &InvocationId,
        coordinate: &str,
        binding: &str,
    ) -> Result<(), Error> {
        if self.format != POLICY
            || self.deployment != *deployment
            || self.producer != *producer
            || self.coordinate != coordinate
            || self.binding != binding
            || !valid_digest(&self.snapshot)
            || self.required_before >= self.expires_at
            || [self.observed_at, self.expires_at, self.evaluated_at]
                .iter()
                .any(|&n| n > MAX_UNIX_SECOND)
        {
            return Err(NOT_BOUND);
        }
        Ok(())
    }

    pub(crate) fn check_target(
        &self,
        accepted: &Completion,
        output: &NativeMaterialization,
    ) -> Result<(), Error> {
        self.check_binding(
            &accepted.fence.deployment,
            &accepted.fence.invocation,
            &output.coordinate,
            &output.binding,
        )
    }

    pub(crate) fn evaluate(&self, claim: Claim<'_>) -> Result<Value, Error> {
        if claim.observed_at != self.observed_at
            || claim.coordinate != self.coordinate
            || claim.snapshot != self.snapshot
            || claim.complete_before > claim.observed_at
        {
            return Err(NOT_BOUND);
        }
        Ok(
            match assess_prefix(
                &claim,
                self.required_before,
                self.expires_at,
                self.evaluated_at,
            ) {
                Ok((status, reaches_horizon)) => {
                    object!({"status":status,"reaches_horizon":reaches_horizon})
                }
                Err(reason) => unknown(reason),
            },
        )
    }
}

/// Match an explicit event-time claim to the first nonempty capture.
/// The row time only checks consistency with the statement.
pub(crate) fn observe_attested(
    attestation: &Attestation,
    snapshot: &Snapshot,
    policy: &Policy,
) -> Result<(EmptyCapture, Vec<u8>, Value), Error> {
    let (capture, rows) = snapshot.observe(&attestation.snapshot, &Checkpoint::default())?;
    if attestation.kind != ATTESTATION
        || capture.revision() != Some(attestation.cut)
        || snapshot.row.event_at >= attestation.complete_before
    {
        return Err(NOT_BOUND);
    }
    let assessment = policy.evaluate(Claim {
        snapshot: &attestation.snapshot,
        coordinate: &attestation.coordinate,
        observed_at: attestation.observed_at,
        complete_before: attestation.complete_before,
    })?;
    Ok((capture, rows, assessment))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CaptureReference {
    pub(crate) format: String,
    pub(crate) accepted: Completion,
    #[serde(with = "CaptureWindow")]
    pub(crate) capture: EmptyCapture,
    pub(crate) coordinate: String,
    pub(crate) binding: String,
    pub(crate) subject: CheckSubject,
    pub(crate) attestation_digest: String,
    pub(crate) policy_digest: String,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "EmptyCapture", deny_unknown_fields)]
struct CaptureWindow {
    source: String,
    expected_revision: i64,
    next_cursor: String,
    window: String,
    schema: String,
}

impl CaptureReference {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.format != CAPTURE_REFERENCE
            || self.capture.source != STREAM
            || self.capture.revision() != Some(1)
            || !valid_digest(&self.attestation_digest)
            || !valid_digest(&self.policy_digest)
        {
            return Err(INVALID);
        }
        self.subject.validate()
    }

    pub(crate) fn check_target(
        &self,
        completion: &Completion,
        output: &NativeMaterialization,
        capture: &EmptyCapture,
    ) -> Result<(), Error> {
        self.validate()?;
        if self.accepted != *completion
            || completion.status != OutcomeStatus::Succeeded
            || output.commit != completion.commit
            || self.capture != *capture
            || self.coordinate != output.coordinate
            || self.binding != output.binding
            || self.subject != output.check_subject()
        {
            return Err(NOT_BOUND);
        }
        Ok(())
    }
}
