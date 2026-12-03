//! Private, per-attempt deployment control. Not part of the provider data wire.

use super::Refusal;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::{FdFlags, fcntl_getfd};
use rustix::time::{ClockId, clock_gettime};
use std::{
    cell::Cell,
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const OBSERVATION: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::runner) enum Operation {
    Get,
    Put,
}

/// Take the caller end of an exclusive, already connected control channel.
/// The provisioner must own the peer, never share it with task or payload
/// processes, and exclusively own the protected endpoint for each start.
pub(in crate::runner) struct CleanupOwner {
    stream: UnixStream,
    sequence: Cell<u64>,
    get: PathBuf,
    put: PathBuf,
    deadline: Instant,
}

impl CleanupOwner {
    #[allow(dead_code, reason = "no installed deployment owner")]
    pub(in crate::runner) fn new(
        stream: UnixStream,
        get: &Path,
        put: &Path,
        deadline: Instant,
    ) -> io::Result<Self> {
        if !fcntl_getfd(&stream)?.contains(FdFlags::CLOEXEC)
            || !get.is_absolute()
            || !put.is_absolute()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            sequence: Cell::new(0),
            get: get.to_owned(),
            put: put.to_owned(),
            deadline,
        })
    }

    pub(super) fn start(
        &self,
        operation: Operation,
        path: &Path,
        deadline: Instant,
    ) -> Result<u64, Refusal> {
        let (kind, bound) = match operation {
            Operation::Get => (b'G', &self.get),
            Operation::Put => (b'P', &self.put),
        };
        if path != bound || deadline > self.deadline {
            return Err(Refusal::Invalid);
        }
        // Sample CLOCK_MONOTONIC first, then Instant, so the transmitted
        // ceiling can be earlier but never later than the caller's deadline.
        let sample = clock_gettime(ClockId::Monotonic);
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(Refusal::Unavailable)?;
        let cutoff = u64::try_from(
            sample.tv_sec as u128 * 1_000_000_000 + sample.tv_nsec as u128 + remaining.as_nanos(),
        )
        .map_err(|_| Refusal::Invalid)?;
        let sequence = self
            .sequence
            .get()
            .checked_add(1)
            .ok_or(Refusal::Unavailable)?;
        self.sequence.set(sequence);
        let mut request = [0; 17];
        request[..9].copy_from_slice(&frame(sequence, kind));
        request[9..].copy_from_slice(&cutoff.to_be_bytes());
        let mut remaining = request.as_slice();
        while !remaining.is_empty() {
            let n = self.io(PollFlags::OUT, deadline, || (&self.stream).write(remaining))?;
            remaining = remaining
                .get(n..)
                .filter(|_| n != 0)
                .ok_or(Refusal::Unavailable)?;
        }
        self.expect(sequence, b'R', deadline)?;
        Ok(sequence)
    }

    /// Only an explicit, exact control frame from the deployment owner counts.
    /// It must be generated after listener/queued rights disposal and confirmed
    /// SDK child and bootstrap reaping, not inferred from a provider status.
    pub(super) fn terminal(&self, sequence: u64, deadline: Instant) -> bool {
        let now = Instant::now();
        let until = (now + OBSERVATION).min(deadline.checked_add(OBSERVATION).unwrap_or(deadline));
        self.expect(sequence, b'T', until).is_ok()
    }

    fn expect(&self, sequence: u64, status: u8, deadline: Instant) -> Result<(), Refusal> {
        let mut received = [0; 9];
        let mut remaining = received.as_mut_slice();
        while !remaining.is_empty() {
            let n = self.io(PollFlags::IN, deadline, || (&self.stream).read(remaining))?;
            remaining = remaining
                .get_mut(n..)
                .filter(|_| n != 0)
                .ok_or(Refusal::Unavailable)?;
        }
        if received != frame(sequence, status) || Instant::now() >= deadline {
            return Err(Refusal::Unavailable);
        }
        Ok(())
    }

    fn io(
        &self,
        interest: PollFlags,
        deadline: Instant,
        mut action: impl FnMut() -> io::Result<usize>,
    ) -> Result<usize, Refusal> {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Refusal::Unavailable);
            }
            match action() {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) => return Err(Refusal::Unavailable),
            }
            let timeout = Timespec::try_from(remaining).map_err(|_| Refusal::Unavailable)?;
            let mut fds = [PollFd::new(&self.stream, interest)];
            match poll(&mut fds, Some(&timeout)) {
                Ok(1) if fds[0].revents().contains(interest) => {}
                Err(rustix::io::Errno::INTR) => {}
                _ => return Err(Refusal::Unavailable),
            }
        }
    }
}

fn frame(sequence: u64, kind: u8) -> [u8; 9] {
    let mut frame = [kind; 9];
    frame[..8].copy_from_slice(&sequence.to_be_bytes());
    frame
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_accepts_earlier_exchange_cutoff_but_requires_matching_terminal() {
        let (caller, mut peer) = UnixStream::pair().unwrap();
        let get = Path::new("/get");
        let cutoff = Instant::now() + Duration::from_secs(2);
        let owner = CleanupOwner::new(caller, get, Path::new("/put"), cutoff).unwrap();
        assert_eq!(
            owner.start(Operation::Get, get, cutoff + Duration::from_secs(1)),
            Err(Refusal::Invalid)
        );
        assert_eq!(
            owner.start(Operation::Get, get, Instant::now()),
            Err(Refusal::Unavailable)
        );
        peer.write_all(&frame(1, b'R')).unwrap();
        let short = cutoff - Duration::from_secs(1);
        assert_eq!(owner.start(Operation::Get, get, short), Ok(1));
        let mut start = [0; 17];
        peer.read_exact(&mut start).unwrap();
        assert_eq!(start[..9], frame(1, b'G'));
        peer.write_all(&frame(2, b'T')).unwrap();
        assert!(!owner.terminal(1, short));
    }
}
