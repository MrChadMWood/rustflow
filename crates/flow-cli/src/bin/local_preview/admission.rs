//! Local envelope for the ordinary shared-object preparation boundary. It
//! neither selects work nor grants native authority. No I/O runs under the lock.

use super::{child::MAX_STAGE_INPUTS, wire::Task};
use flow_model::ordinary_object::{MAX_OBJECT_BYTES, ObjectPlan};
use std::{cell::Cell, collections::BTreeSet, path::Path, sync::Mutex, time::Instant};

#[path = "admission/provider_cleanup.rs"]
mod provider_cleanup;
pub(super) use provider_cleanup::{CleanupOwner, Operation};
#[path = "admission/provider_handoff.rs"]
pub(super) mod provider_handoff;

pub(super) const MAX_INPUT_STAGE_BYTES: u64 = 2 * MAX_OBJECT_BYTES;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    Invalid,
    Saturated,
    Unavailable,
}

pub(super) struct Limits {
    pub(super) tasks: u64,
    pub(super) stage_bytes: u64,
    // Shared FD ceiling for the managed lanes, not the process RLIMIT_NOFILE.
    pub(super) fds: u64,
    pub(super) providers: u64,
    pub(super) control_slots: u64,
    pub(super) control_fds: u64,
    // Trusted launcher/stdio/ordinary SQL headroom beyond stage FDs.
    pub(super) attempt_fds: u64,
    // Per provisioned one-exchange topology: staging, IPC and bootstrap/SDK FDs.
    pub(super) provider_fds: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Usage {
    slots: u64,
    bytes: u64,
    fds: u64,
    providers: u64,
}

impl Usage {
    fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            slots: self.slots.checked_add(other.slots)?,
            bytes: self.bytes.checked_add(other.bytes)?,
            fds: self.fds.checked_add(other.fds)?,
            providers: self.providers.checked_add(other.providers)?,
        })
    }

    fn checked_sub(self, other: Self) -> Option<Self> {
        Some(Self {
            slots: self.slots.checked_sub(other.slots)?,
            bytes: self.bytes.checked_sub(other.bytes)?,
            fds: self.fds.checked_sub(other.fds)?,
            providers: self.providers.checked_sub(other.providers)?,
        })
    }

    fn fits(self, limit: Self) -> bool {
        self.slots <= limit.slots
            && self.bytes <= limit.bytes
            && self.fds <= limit.fds
            && self.providers <= limit.providers
    }
}

#[derive(Debug)]
pub(super) struct Demand {
    local: Usage,
    provider_bytes: Option<u64>,
}

impl Demand {
    /// Compute a preclaim envelope from the same immutable task/codec plan as
    /// `execute`. Native predecessor selection supplies the exact sizes later;
    /// it must still enforce each codec cap and the distinct-input byte limit.
    pub(super) fn for_task(task: &Task, objects: &ObjectPlan) -> Result<Self, Refusal> {
        let mut producers = BTreeSet::new();
        let mut bindings = 0usize;
        let mut input_bytes = 0u64;
        let mut provider_bytes = None;
        for producer in task.inputs.values() {
            let Some(codec) = objects.outputs.get(producer) else {
                continue;
            };
            bindings = bindings.checked_add(1).ok_or(Refusal::Invalid)?;
            if bindings > MAX_STAGE_INPUTS || !codec.is_valid() {
                return Err(Refusal::Invalid);
            }
            if producers.insert(producer) {
                input_bytes = input_bytes
                    .checked_add(codec.max_bytes)
                    .ok_or(Refusal::Invalid)?;
                provider_bytes = provider_bytes.max(Some(codec.max_bytes));
            }
        }
        let mut local = Usage {
            slots: 1,
            bytes: input_bytes.min(MAX_INPUT_STAGE_BYTES),
            // Charge each staging owner plus each binding at both ends of
            // SCM_RIGHTS. Conservatively sum even when phases don't overlap.
            fds: (bindings as u64)
                .checked_mul(2)
                .and_then(|aliases| aliases.checked_add(producers.len() as u64))
                .ok_or(Refusal::Invalid)?,
            providers: 0,
        };
        if let Some(codec) = &task.output_codec {
            if !codec.is_valid() || objects.outputs.get(&task.name) != Some(codec) {
                return Err(Refusal::Invalid);
            }
            local.bytes = local
                .bytes
                .checked_add(codec.max_bytes)
                .ok_or(Refusal::Invalid)?;
            // Owner plus the sent and received writer aliases.
            local.fds = local.fds.checked_add(3).ok_or(Refusal::Invalid)?;
            provider_bytes = provider_bytes.max(Some(codec.max_bytes));
        } else if objects.outputs.contains_key(&task.name) {
            return Err(Refusal::Invalid);
        }
        // Only one exchange in flight per admitted attempt. The provider lane
        // overlaps the local lane: GET source + input copy, or exact PUT copy
        // + fixed-cap output. Fresh acceptance also needs an exact GET source.
        Ok(Self {
            local,
            provider_bytes,
        })
    }
}

pub(super) struct LocalAdmission {
    ordinary: Lane,
    control: Lane,
    attempt_fds: u64,
    provider_fds: u64,
}

impl LocalAdmission {
    pub(super) fn new(limits: Limits) -> Result<Self, Refusal> {
        let ordinary_fds = limits
            .fds
            .checked_sub(limits.control_fds)
            .ok_or(Refusal::Invalid)?;
        if limits.tasks == 0
            || limits.control_slots == 0
            || limits.control_fds == 0
            || limits.attempt_fds == 0
            || limits.attempt_fds > ordinary_fds
            // One file plus its SCM_RIGHTS alias and a socket at each end.
            || (limits.providers != 0 && limits.provider_fds < 4)
        {
            return Err(Refusal::Invalid);
        }
        Ok(Self {
            ordinary: Lane::new(Usage {
                slots: limits.tasks,
                bytes: limits.stage_bytes,
                fds: ordinary_fds,
                providers: limits.providers,
            }),
            control: Lane::new(Usage {
                slots: limits.control_slots,
                fds: limits.control_fds,
                ..Usage::default()
            }),
            attempt_fds: limits.attempt_fds,
            provider_fds: limits.provider_fds,
        })
    }

    /// Reserve all dimensions atomically before native claim. Keep the local
    /// permit until local resources (including launched task aliases) are gone.
    pub(super) fn try_attempt(
        &self,
        demand: &Demand,
    ) -> Result<(Permit<'_>, Option<ProviderPermit<'_>>), Refusal> {
        let mut local = demand.local;
        local.fds = local
            .fds
            .checked_add(self.attempt_fds)
            .ok_or(Refusal::Invalid)?;
        let provider = demand.provider_bytes.map(|bytes| Usage {
            bytes,
            fds: self.provider_fds,
            providers: 1,
            ..Usage::default()
        });
        self.ordinary.reserve(
            local
                .checked_add(provider.unwrap_or_default())
                .ok_or(Refusal::Invalid)?,
        )?;
        Ok((
            Permit {
                lane: &self.ordinary,
                usage: local,
            },
            provider.map(|peak| ProviderPermit {
                lane: &self.ordinary,
                peak,
                pending: Cell::new(None),
                owner: None,
                uploaded: Cell::new(false),
                held: Cell::new(false),
            }),
        ))
    }

    /// Claim may have committed or its SQL work may still be live. Retain
    /// the task slot and ordinary attempt FD headroom, not the stage/alias
    /// charges: neither staging nor launch was entered. There is no refund
    /// based on a timeout, connection drop, or a subsequent ready read.
    pub(super) fn retain_claim_debt(&self, mut permit: Permit<'_>) {
        assert!(std::ptr::eq(permit.lane, &self.ordinary));
        permit.usage = permit
            .usage
            .checked_sub(Usage {
                slots: 1,
                fds: self.attempt_fds,
                ..Usage::default()
            })
            .expect("live ordinary attempt reservation");
    }

    #[cfg(test)]
    pub(super) fn assert_only_claim_debt(&self) {
        assert_eq!(
            *self.ordinary.used.lock().unwrap(),
            Usage {
                slots: 1,
                fds: self.attempt_fds,
                ..Usage::default()
            }
        );
        assert_eq!(*self.control.used.lock().unwrap(), Usage::default());
    }

    /// Separate lane; ordinary reservations cannot borrow from it.
    pub(super) fn try_control(&self, fds: u64) -> Result<Permit<'_>, Refusal> {
        if fds == 0 {
            return Err(Refusal::Invalid);
        }
        let usage = Usage {
            slots: 1,
            fds,
            ..Usage::default()
        };
        self.control.reserve(usage)?;
        Ok(Permit {
            lane: &self.control,
            usage,
        })
    }
}

struct Lane {
    limit: Usage,
    used: Mutex<Usage>,
}

impl Lane {
    fn new(limit: Usage) -> Self {
        Self {
            limit,
            used: Mutex::default(),
        }
    }

    fn reserve(&self, request: Usage) -> Result<(), Refusal> {
        if !request.fits(self.limit) {
            return Err(Refusal::Invalid); // cannot fit even when empty
        }
        let mut used = self.used.lock().map_err(|_| Refusal::Unavailable)?;
        *used = used
            .checked_add(request)
            .filter(|next| next.fits(self.limit))
            .ok_or(Refusal::Saturated)?;
        Ok(())
    }

    fn release(&self, usage: Usage) {
        // A poisoned lane stays unavailable; never manufacture free capacity.
        if let Ok(mut used) = self.used.lock() {
            *used = used
                .checked_sub(usage)
                .expect("release of a live reservation");
        }
    }
}

#[must_use]
pub(super) struct Permit<'a> {
    lane: &'a Lane,
    usage: Usage,
}

impl Permit<'_> {
    // Unconfirmed child exchange: retain the entire local stage reservation.
    pub(super) fn retain(mut self) {
        self.usage = Usage::default();
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.lane.release(self.usage);
    }
}

/// Independently owned so supervision can retain it beyond the local task.
/// Once handed to the transport, assume resources may be live before any
/// connection/send is attempted. Results and socket drops don't clear this.
#[must_use]
pub(super) struct ProviderPermit<'a> {
    lane: &'a Lane,
    peak: Usage,
    pending: Cell<Option<u64>>,
    owner: Option<CleanupOwner>,
    uploaded: Cell<bool>,
    held: Cell<bool>,
}

impl ProviderPermit<'_> {
    /// Provision once, before using this reservation. The protected control
    /// channel must be exclusive to this attempt and its bound data endpoints.
    #[allow(dead_code, reason = "no installed deployment owner")]
    pub(super) fn attach_owner(&mut self, owner: CleanupOwner) -> Result<(), Refusal> {
        self.check_attach()?;
        self.owner = Some(owner);
        Ok(())
    }

    fn check_attach(&self) -> Result<(), Refusal> {
        self.check_ready(0)?;
        // At least one caller control FD in addition to the transport floor.
        // The deployment must provision the larger real topology separately.
        if self.owner.is_some() || self.uploaded.get() || self.peak.fds < 5 {
            return Err(Refusal::Invalid);
        }
        Ok(())
    }

    pub(super) fn check_ready(&self, bytes: u64) -> Result<(), Refusal> {
        if bytes > self.peak.bytes {
            return Err(Refusal::Invalid);
        }
        if self.pending.get().is_some() || self.held.get() {
            return Err(Refusal::Unavailable);
        }
        Ok(())
    }

    pub(super) fn check_upload_ready(&self, bytes: u64) -> Result<(), Refusal> {
        self.check_ready(bytes)?;
        if self.uploaded.get() {
            return Err(Refusal::Unavailable);
        }
        Ok(())
    }

    pub(super) fn begin(
        &self,
        bytes: u64,
        operation: Operation,
        path: &Path,
        deadline: Instant,
    ) -> Result<ProviderExchange<'_>, Refusal> {
        if operation == Operation::Put {
            self.check_upload_ready(bytes)?;
            self.uploaded.set(true);
        } else {
            self.check_ready(bytes)?;
        }
        self.pending.set(Some(bytes));
        let sequence = self
            .owner
            .as_ref()
            .map(|owner| owner.start(operation, path, deadline))
            .transpose()?;
        Ok(ProviderExchange {
            pending: &self.pending,
            held: &self.held,
            owner: self.owner.as_ref().zip(sequence),
            deadline,
        })
    }
}

/// A non-reusable ticket tied to the exact live reservation. Dropping it
/// without observation deliberately leaves debt. No cleanup comes from IPC.
#[must_use]
pub(super) struct ProviderExchange<'a> {
    pending: &'a Cell<Option<u64>>,
    held: &'a Cell<bool>,
    owner: Option<(&'a CleanupOwner, u64)>,
    deadline: Instant,
}

impl ProviderExchange<'_> {
    /// Call only after closing all caller-owned exchange FDs; the deployment
    /// owner accounts for the other end and any queued rights/children.
    pub(super) fn finish(self, hold: bool) {
        if hold {
            self.held.set(true);
        }
        if let Some((owner, sequence)) = self.owner
            && owner.terminal(sequence, self.deadline)
        {
            self.pending.set(None);
        }
    }
}

impl Drop for ProviderPermit<'_> {
    fn drop(&mut self) {
        drop(self.owner.take());
        let release = if let Some(bytes) = self.pending.get() {
            // If the owner is lost, retain the exact-byte/FD/exchange debt for
            // this admission instance. No timeout or speculative refund.
            Usage {
                bytes: self
                    .peak
                    .bytes
                    .checked_sub(bytes)
                    .expect("admitted byte count"),
                ..Usage::default()
            }
        } else {
            self.peak
        };
        self.lane.release(release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::ordinary_object::{CodecId, ObjectCodec};

    fn codec(max_bytes: u64) -> ObjectCodec {
        ObjectCodec {
            id: CodecId::Json,
            version: 1,
            max_bytes,
            module: None,
        }
    }

    fn task() -> Task {
        serde_json::from_str(r#"{"name":"join","inputs":{}}"#).unwrap()
    }

    fn demand(output: Option<u64>) -> Demand {
        let mut task = task();
        task.output_codec = output.map(codec);
        let objects = ObjectPlan {
            outputs: task
                .output_codec
                .clone()
                .map(|c| (task.name.clone(), c))
                .into_iter()
                .collect(),
        };
        Demand::for_task(&task, &objects).unwrap()
    }

    fn limits() -> Limits {
        Limits {
            tasks: 2,
            stage_bytes: 4 * MAX_OBJECT_BYTES,
            fds: 100,
            providers: 2,
            control_slots: 2,
            control_fds: 3,
            attempt_fds: 5,
            provider_fds: 4,
        }
    }

    #[test]
    fn plan_charges_distinct_stages_but_every_alias_and_overlapping_copy() {
        let mut task = task();
        task.output_codec = Some(codec(7));
        task.inputs = [("a", "one"), ("b", "one"), ("c", "two"), ("d", "inline")]
            .map(|(k, v)| (k.into(), v.into()))
            .into();
        let mut objects = ObjectPlan {
            outputs: [
                ("join".into(), codec(7)),
                ("one".into(), codec(11)),
                ("two".into(), codec(13)),
            ]
            .into(),
        };
        let demand = Demand::for_task(&task, &objects).unwrap();
        assert_eq!(demand.local.bytes, 11 + 13 + 7);
        assert_eq!(demand.local.fds, 2 + 2 * 3 + 3);
        assert_eq!(demand.provider_bytes, Some(13));

        task.inputs = (0..MAX_STAGE_INPUTS)
            .map(|i| (format!("arg{i}"), "one".into()))
            .collect();
        assert_eq!(
            Demand::for_task(&task, &objects).unwrap().local.fds,
            1 + 2 * MAX_STAGE_INPUTS as u64 + 3
        );
        task.inputs.insert("too_many".into(), "two".into());
        assert!(matches!(
            Demand::for_task(&task, &objects),
            Err(Refusal::Invalid)
        ));

        task.inputs = (0..3)
            .map(|i| (format!("arg{i}"), format!("producer{i}")))
            .collect();
        objects
            .outputs
            .extend((0..3).map(|i| (format!("producer{i}"), codec(MAX_OBJECT_BYTES))));
        let demand = Demand::for_task(&task, &objects).unwrap();
        assert_eq!(demand.local.bytes, MAX_INPUT_STAGE_BYTES + 7);
        assert_eq!(demand.provider_bytes, Some(MAX_OBJECT_BYTES));
    }

    #[test]
    fn each_ordinary_dimension_refuses_atomically_and_releases() {
        for caps in [
            Limits {
                tasks: 1,
                ..limits()
            },
            Limits {
                stage_bytes: 16,
                ..limits()
            },
            Limits {
                fds: 15,
                ..limits()
            }, // 8 attempt + 4 provider + 3 control
            Limits {
                providers: 1,
                ..limits()
            },
        ] {
            let pool = LocalAdmission::new(caps).unwrap();
            let d = demand(Some(8));
            let active = pool.try_attempt(&d).unwrap();
            assert!(matches!(pool.try_attempt(&d), Err(Refusal::Saturated)));
            drop(active); // native claim refusal, no provider entry
            assert!(pool.try_attempt(&d).is_ok());
        }
        let pool = LocalAdmission::new(Limits {
            stage_bytes: 15,
            ..limits()
        })
        .unwrap();
        assert!(matches!(
            pool.try_attempt(&demand(Some(8))),
            Err(Refusal::Invalid)
        ));
        assert!(pool.try_attempt(&demand(None)).is_ok());
    }

    #[test]
    fn control_slots_and_fds_are_independent_and_cannot_be_borrowed() {
        let pool = LocalAdmission::new(Limits {
            fds: 15,
            ..limits()
        })
        .unwrap();
        let _active = pool.try_attempt(&demand(Some(8))).unwrap();
        assert!(matches!(
            pool.try_attempt(&demand(None)),
            Err(Refusal::Saturated)
        ));
        let first = pool.try_control(2).unwrap();
        assert!(matches!(pool.try_control(2), Err(Refusal::Saturated)));
        let second = pool.try_control(1).unwrap();
        drop(first);
        let third = pool.try_control(1).unwrap();
        assert!(matches!(pool.try_control(1), Err(Refusal::Saturated)));
        drop(second);
        drop(third);
        assert!(pool.try_control(3).is_ok());
    }

    #[test]
    fn dropping_exchange_without_owner_does_not_release_its_reservation() {
        let pool = LocalAdmission::new(Limits {
            tasks: 1,
            providers: 1,
            ..limits()
        })
        .unwrap();
        let d = demand(Some(8));
        let (local, provider) = pool.try_attempt(&d).unwrap();
        let provider = provider.unwrap();
        let start =
            |bytes| provider.begin(bytes, Operation::Get, Path::new("/unused"), Instant::now());
        assert!(matches!(start(9), Err(Refusal::Invalid)));
        start(0).unwrap().finish(false); // empty payload still uses a bootstrap and FDs
        assert!(matches!(start(0), Err(Refusal::Unavailable)));
        drop(local);
        assert!(pool.try_attempt(&demand(None)).is_ok());
        assert!(matches!(pool.try_attempt(&d), Err(Refusal::Saturated)));
        drop(provider);
        assert!(matches!(pool.try_attempt(&d), Err(Refusal::Saturated)));
    }

    #[test]
    fn lost_provider_owner_leaves_exact_byte_fd_and_exchange_debt() {
        let d = demand(Some(8));
        for (bytes, fits) in [(2, true), (3, false)] {
            let pool = LocalAdmission::new(Limits {
                stage_bytes: 18,
                ..limits()
            })
            .unwrap();
            let (local, provider) = pool.try_attempt(&d).unwrap();
            let _ = provider
                .as_ref()
                .unwrap()
                .begin(bytes, Operation::Get, Path::new("/unused"), Instant::now())
                .unwrap();
            drop((local, provider));
            assert_eq!(pool.try_attempt(&d).is_ok(), fits);
        }
        for caps in [
            Limits {
                providers: 1,
                ..limits()
            },
            Limits {
                fds: 18,
                ..limits()
            },
        ] {
            let pool = LocalAdmission::new(caps).unwrap();
            let (local, provider) = pool.try_attempt(&d).unwrap();
            let _ = provider
                .as_ref()
                .unwrap()
                .begin(0, Operation::Get, Path::new("/unused"), Instant::now())
                .unwrap();
            drop((local, provider));
            assert!(matches!(pool.try_attempt(&d), Err(Refusal::Saturated)));
            assert!(pool.try_attempt(&demand(None)).is_ok());
            assert!(pool.try_control(3).is_ok());
        }
    }

    #[test]
    fn configuration_and_checked_arithmetic_fail_closed() {
        assert!(matches!(
            LocalAdmission::new(Limits { fds: 2, ..limits() }),
            Err(Refusal::Invalid)
        ));
        assert!(matches!(
            LocalAdmission::new(Limits {
                provider_fds: 3,
                ..limits()
            }),
            Err(Refusal::Invalid)
        ));
        let pool = LocalAdmission::new(Limits {
            fds: u64::MAX,
            attempt_fds: u64::MAX - 3,
            ..limits()
        })
        .unwrap();
        assert!(matches!(
            pool.try_attempt(&demand(Some(8))),
            Err(Refusal::Invalid)
        ));
        let active = pool.try_attempt(&demand(None)).unwrap();
        assert!(matches!(
            pool.try_attempt(&demand(None)),
            Err(Refusal::Saturated)
        ));
        drop(active);
        assert!(pool.try_attempt(&demand(None)).is_ok());
    }
}
