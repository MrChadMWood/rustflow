//! One trusted Linux caller, with two immutable command slots per private directory.

use super::*;
use crate::{
    native_task::{CommandError, ScheduledEmptyCapture, SqliteTaskStore},
    path::Root,
};
use flow_core::schedule::SCHEDULE_EVALUATION_ID_PREFIX;
use flow_model::{
    identity::sha256_bytes,
    native_task::{Checkpoint, EmptyCapture, valid_digest, valid_key},
    native_trigger::{MAX_TRIGGER_CURSOR_BYTES, MAX_TRIGGER_REQUEST_BYTES},
    result_bundle::{MaterializedOutputContract, ResultBundle},
};
use std::path::Path;

#[cfg(feature = "operator-scheduled-batch")]
pub(super) mod scheduled_batch;

const WAKE: &str = "wake.command";
const OCCURRENCE: &str = "occurrence.command";
const PREFIX: &[u8] = b"rustflow/daily-caller-command/v1\0";
const MAX_BYTES: usize = 5120;
const INVALID: Error = Error("INVALID_DAILY_CALLER_COMMAND");
const USED: Error = Error("DAILY_CALLER_COMMAND_ALREADY_RETAINED");

/// Open an already provisioned, mode-0700 directory reserved for a single
/// trusted caller and handoff. Never share it with workers or another writer.
/// Existing command slots are recovery-only; this API does not recycle them.
pub struct CallerCommandFiles(Root);

/// Exact predecessor, capture and landing proposed for one scheduled batch.
pub struct BatchOperands<'a> {
    pub predecessor: &'a Checkpoint,
    pub capture: &'a EmptyCapture,
    pub outputs: &'a MaterializedOutputContract,
    pub bundle: &'a ResultBundle,
}

/// Identity of an evaluation confirmed by exact read-back of its native record.
pub struct RetainedWakeEvaluation {
    pub id: String,
    pub observed_utc: i64,
}

/// Identity of an admission confirmed by its original evaluation and request.
pub struct RetainedWakeAdmission {
    pub evaluation_id: String,
    pub request_key: String,
    pub invocation: InvocationId,
}

impl CallerCommandFiles {
    pub fn open(directory: &Path) -> Result<Self, Error> {
        Root::open(directory, false).map(Self)
    }

    fn unused(&self, slot: &str) -> Result<(), Error> {
        if self.0.read(slot, MAX_BYTES)?.is_some()
            || self
                .0
                .read(&format!("{slot}.pending"), MAX_BYTES)?
                .is_some()
        {
            return Err(USED);
        }
        Ok(())
    }

    /// Retain an evaluation command before the native acceptance call. A
    /// no-page wake retains nothing and can only discover pending work.
    pub fn wake<S: DailyWakeStore>(
        &mut self,
        wake: &PreparedWake,
        store: &mut S,
        schedule: &DailyCivilSchedule<'_>,
        after: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<WakeProgress, WakeError<S::Error>> {
        wake.binding.check(store, schedule)?;
        if after < 0 || !(1..=MAX_SCHEDULE_DISCOVERY_EVALUATIONS).contains(&limit) {
            return Err(WakeError::Input(Error("INVALID_DAILY_WAKE_DISCOVERY")));
        }
        self.unused(WAKE)
            .and_then(|()| self.unused(OCCURRENCE))
            .map_err(WakeError::Retention)?;
        if let Some(evaluation) = wake.evaluation() {
            let mut bytes = header(b'W', &wake.binding).map_err(WakeError::Retention)?;
            bytes.extend_from_slice(&wake.original_cursor.revision.to_be_bytes());
            bytes.extend_from_slice(&wake.observed_utc.to_be_bytes());
            bytes.push(wake.page_days as u8);
            put_key(&mut bytes, &evaluation.id).map_err(WakeError::Retention)?;
            put_blob(
                &mut bytes,
                &wake.original_cursor.value,
                MAX_TRIGGER_CURSOR_BYTES,
            )
            .map_err(WakeError::Retention)?;
            self.retain(WAKE, bytes).map_err(WakeError::Retention)?;
        }
        wake.wake(store, schedule, after, limit, charge)
    }

    /// Retain the actual selection, not a new selection derived from an
    /// evaluation acknowledgment. Only then call the native admission route.
    pub fn admit<S: DailyWakeStore>(
        &mut self,
        command: &OccurrenceCommand,
        store: &mut S,
        schedule: &DailyCivilSchedule<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, WakeError<S::Error>> {
        self.retain_occurrence(command, store, schedule, charge)?;
        command.admit(store, schedule, charge)
    }

    /// Retain the exact selection before admitting a typed empty capture.
    /// Only a fresh acknowledged admission permits this caller to launch.
    pub fn admit_empty_capture(
        &mut self,
        command: &OccurrenceCommand,
        store: &mut SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        capture: &ScheduledEmptyCapture<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, WakeError<CommandError>> {
        self.retain_occurrence(command, store, schedule, charge)?;
        store
            .admit_scheduled_empty_capture(
                &command.binding.deployment,
                schedule,
                command.occurrence(),
                capture,
                charge,
            )
            .map_err(WakeError::Admission)
    }

    fn retain_occurrence<S: DailyWakeStore>(
        &self,
        command: &OccurrenceCommand,
        store: &S,
        schedule: &DailyCivilSchedule<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), WakeError<S::Error>> {
        command.binding.check(store, schedule)?;
        self.unused(OCCURRENCE).map_err(WakeError::Retention)?;
        let occurrence = command.occurrence();
        let canonical = schedule
            .occurrence_request(&occurrence.request.key, charge)
            .map_err(WakeError::Input)?;
        if canonical != occurrence.request || !evaluation_id(&occurrence.evaluation_id) {
            return Err(WakeError::Input(INVALID));
        }
        let mut bytes = header(b'O', &command.binding).map_err(WakeError::Retention)?;
        put_key(&mut bytes, &occurrence.evaluation_id).map_err(WakeError::Retention)?;
        put_key(&mut bytes, &occurrence.request.key).map_err(WakeError::Retention)?;
        put_blob(
            &mut bytes,
            &occurrence.request.payload,
            MAX_TRIGGER_REQUEST_BYTES,
        )
        .map_err(WakeError::Retention)?;
        self.retain(OCCURRENCE, bytes).map_err(WakeError::Retention)
    }

    /// Retain selection before submitting the batch. Only a fresh
    /// acknowledgement permits this caller to launch.
    pub fn admit_batch_capture(
        &mut self,
        command: &OccurrenceCommand,
        store: &mut SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, WakeError<CommandError>> {
        self.retain_occurrence(command, store, schedule, charge)?;
        store
            .admit_scheduled_batch_capture(
                &command.binding.deployment,
                schedule,
                command.occurrence(),
                batch,
                charge,
            )
            .map_err(WakeError::Admission)
    }

    fn retain(&self, slot: &str, mut bytes: Vec<u8>) -> Result<(), Error> {
        let digest = sha256_bytes(&bytes);
        bytes.extend_from_slice(&digest);
        if bytes.len() > MAX_BYTES {
            return Err(INVALID);
        }
        self.0
            .install_capture(slot, &format!("{slot}.pending"), &bytes)?;
        // The synced installation alone does not check metadata on a newly
        // created file (for example, the umask may remove an owner permission).
        // Require the same bounded read as recovery and the exact command bytes.
        if self.0.read(slot, MAX_BYTES)?.as_deref() != Some(bytes.as_slice()) {
            return Err(INVALID);
        }
        Ok(())
    }

    /// A missing file or a missing native record is inconclusive. This cannot
    /// select an occurrence or obtain a command capable of writing.
    pub fn resolve_acceptance<S: DailyWakeStore>(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        store: &S,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<RetainedWakeEvaluation>, WakeError<S::Error>> {
        let Some(bytes) = self.0.read(WAKE, MAX_BYTES).map_err(WakeError::Retention)? else {
            return Ok(None);
        };
        let wake =
            decode_wake(&bytes, deployment, schedule, charge).map_err(WakeError::Retention)?;
        if !wake.resolve_acceptance(store, schedule)? {
            return Ok(None);
        }
        let evaluation = wake.evaluation().ok_or(WakeError::Retention(INVALID))?;
        Ok(Some(RetainedWakeEvaluation {
            id: evaluation.id.clone(),
            observed_utc: wake.observed_utc,
        }))
    }

    /// A missing file or a missing native record is inconclusive. No retry,
    /// discovery, cursor mutation, or synthesis from the wake slot occurs.
    pub fn resolve_admission<S: DailyWakeStore>(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        store: &S,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<RetainedWakeAdmission>, WakeError<S::Error>> {
        self.resolve_occurrence(deployment, schedule, charge, |command| {
            command.resolve_admission(store, schedule)
        })
    }

    /// Read back only the retained occurrence and exact typed declaration.
    /// A match is metadata, and a miss is inconclusive. Neither permits launch.
    pub fn resolve_empty_capture_admission(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        store: &SqliteTaskStore,
        capture: &ScheduledEmptyCapture<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<RetainedWakeAdmission>, WakeError<CommandError>> {
        self.resolve_occurrence(deployment, schedule, charge, |command| {
            command.binding.check(store, schedule)?;
            store
                .lookup_scheduled_empty_capture_admission(
                    &command.binding.deployment,
                    schedule,
                    command.occurrence(),
                    capture,
                )
                .map_err(WakeError::Lookup)
        })
    }

    fn resolve_occurrence<E>(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        lookup: impl FnOnce(&OccurrenceCommand) -> Result<Option<InvocationId>, WakeError<E>>,
    ) -> Result<Option<RetainedWakeAdmission>, WakeError<E>> {
        let Some(command) = self
            .read_occurrence(deployment, schedule, charge)
            .map_err(WakeError::Retention)?
        else {
            return Ok(None);
        };
        let occurrence = command.occurrence();
        Ok(lookup(&command)?.map(|invocation| RetainedWakeAdmission {
            evaluation_id: occurrence.evaluation_id.clone(),
            request_key: occurrence.request.key.clone(),
            invocation,
        }))
    }

    /// Match the exact retained batch declaration without granting launch.
    pub fn resolve_batch_capture_admission(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        store: &SqliteTaskStore,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<RetainedWakeAdmission>, WakeError<CommandError>> {
        self.resolve_occurrence(deployment, schedule, charge, |command| {
            command.binding.check(store, schedule)?;
            store
                .lookup_scheduled_batch_capture_admission(
                    &command.binding.deployment,
                    schedule,
                    command.occurrence(),
                    batch,
                )
                .map_err(WakeError::Lookup)
        })
    }

    fn read_occurrence(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<OccurrenceCommand>, Error> {
        self.0
            .read(OCCURRENCE, MAX_BYTES)?
            .map(|bytes| decode_occurrence(&bytes, deployment, schedule, charge))
            .transpose()
    }
}

fn header(kind: u8, binding: &WakeBinding) -> Result<Vec<u8>, Error> {
    let mut bytes = PREFIX.to_vec();
    bytes.push(kind);
    put_key(&mut bytes, &binding.deployment.namespace)?;
    put_key(&mut bytes, &binding.deployment.incarnation)?;
    bytes.extend_from_slice(&binding.pin);
    Ok(bytes)
}

fn put_key(bytes: &mut Vec<u8>, key: &str) -> Result<(), Error> {
    if !valid_key(key) {
        return Err(INVALID);
    }
    bytes.push(key.len() as u8);
    bytes.extend_from_slice(key.as_bytes());
    Ok(())
}

fn put_blob(bytes: &mut Vec<u8>, blob: &[u8], max: usize) -> Result<(), Error> {
    if blob.len() > max {
        return Err(INVALID);
    }
    bytes.extend_from_slice(&(blob.len() as u16).to_be_bytes());
    bytes.extend_from_slice(blob);
    Ok(())
}

struct Decoder<'a>(&'a [u8]);

impl<'a> Decoder<'a> {
    fn open(
        bytes: &'a [u8],
        kind: u8,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
    ) -> Result<Self, Error> {
        if bytes.len() > MAX_BYTES {
            return Err(INVALID);
        }
        let (record, digest) = bytes.split_last_chunk::<32>().ok_or(INVALID)?;
        if &sha256_bytes(record) != digest {
            return Err(INVALID);
        }
        let mut d = Self(record.strip_prefix(PREFIX).ok_or(INVALID)?);
        if d.byte()? != kind {
            return Err(INVALID);
        }
        if d.key()? != deployment.namespace
            || d.key()? != deployment.incarnation
            || d.take(32)? != schedule.pin()
        {
            return Err(Error("DAILY_WAKE_BINDING_MISMATCH"));
        }
        Ok(d)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let (value, rest) = self.0.split_at_checked(len).ok_or(INVALID)?;
        self.0 = rest;
        Ok(value)
    }
    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }
    fn i64(&mut self) -> Result<i64, Error> {
        Ok(i64::from_be_bytes(
            self.take(8)?.try_into().map_err(|_| INVALID)?,
        ))
    }
    fn key(&mut self) -> Result<&'a str, Error> {
        let len = usize::from(self.byte()?);
        std::str::from_utf8(self.take(len)?)
            .ok()
            .filter(|s| valid_key(s))
            .ok_or(INVALID)
    }
    fn blob(&mut self, max: usize) -> Result<&'a [u8], Error> {
        let len = usize::from(u16::from_be_bytes(
            self.take(2)?.try_into().map_err(|_| INVALID)?,
        ));
        if len > max {
            return Err(INVALID);
        }
        self.take(len)
    }
    fn end(self) -> Result<(), Error> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(INVALID)
        }
    }
}

fn evaluation_id(id: &str) -> bool {
    id.strip_prefix(SCHEDULE_EVALUATION_ID_PREFIX)
        .is_some_and(valid_digest)
}

fn decode_wake(
    bytes: &[u8],
    deployment: &Deployment,
    schedule: &DailyCivilSchedule<'_>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PreparedWake, Error> {
    let mut d = Decoder::open(bytes, b'W', deployment, schedule)?;
    let revision = d.i64()?;
    let observed_utc = d.i64()?;
    let page_days = usize::from(d.byte()?);
    let id = d.key()?;
    let value = d.blob(MAX_TRIGGER_CURSOR_BYTES)?.to_vec();
    d.end()?;
    if !evaluation_id(id) {
        return Err(INVALID);
    }
    prepare_wake(
        deployment,
        schedule,
        WakeInput {
            original_cursor: &TriggerCursor { revision, value },
            observed_utc,
            page_days,
            evaluation_id: Some(id),
        },
        charge,
    )
}

fn decode_occurrence(
    bytes: &[u8],
    deployment: &Deployment,
    schedule: &DailyCivilSchedule<'_>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<OccurrenceCommand, Error> {
    let mut d = Decoder::open(bytes, b'O', deployment, schedule)?;
    let id = d.key()?;
    let key = d.key()?;
    let payload = d.blob(MAX_TRIGGER_REQUEST_BYTES)?;
    d.end()?;
    if !evaluation_id(id) {
        return Err(INVALID);
    }
    let request = schedule.occurrence_request(key, charge)?;
    if request.payload != payload {
        return Err(INVALID);
    }
    Ok(OccurrenceCommand::from_retained(
        deployment,
        *schedule.pin(),
        PendingScheduleOccurrence {
            evaluation_id: id.into(),
            request,
        },
    ))
}
