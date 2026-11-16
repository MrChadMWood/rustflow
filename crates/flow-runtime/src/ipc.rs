//! One bounded private-channel receive lane. No stdout parser, store mutation,
//! durable ACK, execution permission, or process-quiescence inference lives here.
use flow_model::{
    Error, Limits, identity, json,
    profile::OperationalProfile,
    worker::{self, Binding, Sender, ValidatedMessage},
};
use serde_json::Value;
use std::{
    io::{self, Read},
    net::Shutdown,
    os::unix::net::UnixStream,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
pub struct ReadCounters {
    bytes: AtomicUsize,
    calls: AtomicUsize,
}
impl ReadCounters {
    pub fn bytes_read(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
    pub fn successful_read_calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Budget {
    pub frame_bytes: usize,
    pub partial_bytes: usize,
    pub total_bytes: usize,
    pub timeout: Duration,
    pub limits: Limits,
}
impl Budget {
    pub fn from_profile(profile: &OperationalProfile) -> Result<Self, Error> {
        let budget = Self {
            frame_bytes: profile.limit("ipc_frame_bytes")?,
            partial_bytes: profile.limit("ipc_partial_bytes")?,
            total_bytes: profile.limit("ipc_total_bytes")?,
            timeout: Duration::from_millis(
                u64::try_from(profile.limit("handshake_timeout_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ),
            limits: profile.limits,
        };
        budget.validate()?;
        Ok(budget)
    }
    fn validate(self) -> Result<(), Error> {
        self.limits.validate()?;
        if self.frame_bytes == 0
            || self.frame_bytes > u32::MAX as usize
            || self.partial_bytes < 4
            || self.total_bytes < 4
            || self.timeout.is_zero()
            || Instant::now().checked_add(self.timeout).is_none()
        {
            return Err(Error("INVALID_IPC_BUDGET"));
        }
        Ok(())
    }
}

pub fn encode_frame(envelope: &Value, max_frame: usize, limits: Limits) -> Result<Vec<u8>, Error> {
    if max_frame == 0 || max_frame > u32::MAX as usize {
        return Err(Error("INVALID_IPC_BUDGET"));
    }
    let bytes = identity::canonical(
        envelope,
        Limits {
            bytes: limits.bytes.min(max_frame),
            ..limits
        },
    )?;
    let length = u32::try_from(bytes.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut frame = Vec::new();
    frame
        .try_reserve_exact(bytes.len().checked_add(4).ok_or(Error("RESOURCE_LIMIT"))?)
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
    frame.extend(length.to_be_bytes());
    frame.extend(bytes);
    Ok(frame)
}

/// Constrain serialization before allocating a complete outbound frame. The
/// partial-buffer cap includes the four-byte header; the aggregate is shared
/// across sends and receives by the owning session.
pub(crate) fn encode_budgeted(
    envelope: &Value,
    budget: Budget,
    remaining: &mut usize,
) -> Result<Vec<u8>, Error> {
    let maximum = budget
        .frame_bytes
        .min(budget.partial_bytes.saturating_sub(4))
        .min(remaining.saturating_sub(4));
    if maximum == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let frame = encode_frame(envelope, maximum, budget.limits)?;
    *remaining = remaining
        .checked_sub(frame.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    Ok(frame)
}

/// The caller has already charged/read the header. Reject before reserving a
/// payload buffer, including when a parser cap is lower than the wire-frame cap.
pub(crate) fn admit_payload(
    length: usize,
    budget: Budget,
    remaining: &mut usize,
) -> Result<(), Error> {
    if length == 0
        || length > budget.frame_bytes
        || length > budget.limits.bytes
        || length > *remaining
        || length.checked_add(4).ok_or(Error("RESOURCE_LIMIT"))? > budget.partial_bytes
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *remaining -= length;
    Ok(())
}

pub struct BoundReceiver {
    stream: UnixStream,
    binding: Binding,
    sender: Sender,
    budget: Budget,
    remaining: usize,
    closed: bool,
    counters: Arc<ReadCounters>,
}
impl BoundReceiver {
    /// The supervisor must supply a private endpoint and its independently
    /// registered binding. Claimed JSON IDs cannot create this channel owner.
    pub fn new(
        stream: UnixStream,
        binding: Binding,
        sender: Sender,
        budget: Budget,
    ) -> Result<Self, Error> {
        budget.validate()?;
        binding.validate(budget.limits)?;
        stream.set_nonblocking(false).map_err(|_| Error("IPC_IO"))?;
        Ok(Self {
            stream,
            binding,
            sender,
            budget,
            remaining: budget.total_bytes,
            closed: false,
            counters: Arc::new(ReadCounters::default()),
        })
    }

    pub fn counters(&self) -> Arc<ReadCounters> {
        Arc::clone(&self.counters)
    }

    pub fn receive(&mut self, expected_sequence: u64) -> Result<ValidatedMessage, Error> {
        if self.closed {
            return Err(Error("IPC_CLOSED"));
        }
        let result = self.read_frame(expected_sequence);
        if result.is_err() {
            self.closed = true;
            let _ = self.stream.shutdown(Shutdown::Both);
        }
        result
    }

    fn read_frame(&mut self, sequence: u64) -> Result<ValidatedMessage, Error> {
        if self.remaining < 4 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.remaining -= 4;
        let deadline = Instant::now()
            .checked_add(self.budget.timeout)
            .ok_or(Error("INVALID_IPC_BUDGET"))?;
        let mut header = [0; 4];
        read_until(&mut self.stream, &mut header, deadline, &self.counters)?;
        let length = u32::from_be_bytes(header) as usize;
        if length == 0 {
            return Err(Error("INVALID_FRAME"));
        }
        admit_payload(length, self.budget, &mut self.remaining)?;
        let mut raw = Vec::new();
        raw.try_reserve_exact(length)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        raw.resize(length, 0);
        read_until(&mut self.stream, &mut raw, deadline, &self.counters)?;
        let envelope = json::parse(&raw, self.budget.limits)?;
        let message = worker::validate(
            envelope,
            &self.binding,
            self.sender,
            sequence,
            self.budget.limits,
        )?;
        if Instant::now() >= deadline {
            return Err(Error("IPC_DEADLINE"));
        }
        Ok(message)
    }
}

fn read_until(
    stream: &mut UnixStream,
    mut buffer: &mut [u8],
    deadline: Instant,
    counters: &ReadCounters,
) -> Result<(), Error> {
    while !buffer.is_empty() {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|time| !time.is_zero())
            .ok_or(Error("IPC_DEADLINE"))?;
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|_| Error("IPC_IO"))?;
        match stream.read(buffer) {
            Ok(0) => return Err(Error("IPC_TRUNCATED")),
            Ok(count) => {
                counters.bytes.fetch_add(count, Ordering::Relaxed);
                counters.calls.fetch_add(1, Ordering::Relaxed);
                buffer = &mut buffer[count..];
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                return Err(Error("IPC_DEADLINE"));
            }
            Err(_) => return Err(Error("IPC_IO")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn selected(partial_bytes: usize, total_bytes: usize) -> Budget {
        Budget {
            frame_bytes: 32,
            partial_bytes,
            total_bytes,
            timeout: Duration::from_secs(1),
            limits: Limits {
                bytes: 32,
                depth: 8,
                nodes: 64,
                integer_digits: 20,
            },
        }
    }
    #[test]
    fn outbound_partial_cap_is_admitted_before_complete_frame_encoding() {
        let budget = selected(10, 100);
        let mut remaining = 100;
        assert_eq!(
            encode_budgeted(&json!("hello"), budget, &mut remaining).unwrap_err(),
            Error("RESOURCE_LIMIT")
        );
        assert_eq!(remaining, 100);
        let frame = encode_budgeted(&json!("hello"), selected(11, 100), &mut remaining).unwrap();
        assert_eq!(frame.len(), 11);
        assert_eq!(remaining, 89);
    }
    #[test]
    fn aggregate_budget_is_shared_across_outbound_and_inbound_bytes() {
        let budget = selected(32, 21);
        let mut remaining = 21;
        assert_eq!(
            encode_budgeted(&json!("hello"), budget, &mut remaining)
                .unwrap()
                .len(),
            11
        );
        remaining -= 4;
        admit_payload(6, budget, &mut remaining).unwrap();
        assert_eq!(remaining, 0);
        assert_eq!(
            encode_budgeted(&json!(0), budget, &mut remaining).unwrap_err(),
            Error("RESOURCE_LIMIT")
        );
    }
    #[test]
    fn parser_and_partial_limits_reject_inbound_before_payload_reservation() {
        let mut budget = selected(32, 100);
        budget.limits.bytes = 3;
        let mut remaining = 96;
        assert_eq!(
            admit_payload(4, budget, &mut remaining).unwrap_err(),
            Error("RESOURCE_LIMIT")
        );
        assert_eq!(remaining, 96);
        assert_eq!(
            admit_payload(8, selected(11, 100), &mut remaining).unwrap_err(),
            Error("RESOURCE_LIMIT")
        );
        admit_payload(8, selected(12, 100), &mut remaining).unwrap();
        assert_eq!(remaining, 88);
    }
}
