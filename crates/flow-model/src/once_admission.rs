//! Stable once-per-asset or partition identities, separate from operation keys
//! and temporary write exclusion. This model does not grant dispatch or repeat.

use crate::{
    Error,
    identity::blob_digest,
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use std::collections::BTreeSet;

use crate::native_task::{Fence, Invocation, InvocationId, TaskCommands};

/// First-attempt replies must acknowledge fresh commits, never replay. No
/// transaction may remain open across runtime callbacks.
pub trait GatedOnceCommands: TaskCommands {
    fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Self::Error>;

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::Error>;
}

/// Persist or match complete trusted pins without granting dispatch authority.
pub trait GatedOncePlanning: GatedOnceCommands {
    fn submit_planned_gated_once(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<(), Self::Error>;

    fn recover_planned_gated_once(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<bool, Self::Error>;
}

/// One exact identity. A whole asset and each of its partitions have distinct
/// identities even though their write scopes overlap.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum OnceTarget {
    Asset {
        asset: StableKey,
    },
    Partition {
        asset: StableKey,
        partition: StableKey,
    },
}

impl OnceTarget {
    pub fn asset(&self) -> &StableKey {
        match self {
            Self::Asset { asset } | Self::Partition { asset, .. } => asset,
        }
    }

    pub fn partition(&self) -> Option<&StableKey> {
        match self {
            Self::Asset { .. } => None,
            Self::Partition { partition, .. } => Some(partition),
        }
    }

    /// Stable storage key for this target in the coordination namespace. No
    /// operation, task, run, attempt, definition, or policy contributes to it.
    pub fn digest(&self, namespace: &StableKey) -> String {
        const DOMAIN: &str = "rustflow/once-admission/v1";
        let namespace = namespace.as_str();
        let asset = self.asset().as_str();
        // StableKey cannot contain the NUL delimiter.
        let bytes = match self.partition() {
            None => format!("{DOMAIN}\0asset\0{namespace}\0{asset}"),
            Some(partition) => format!(
                "{DOMAIN}\0partition\0{namespace}\0{asset}\0{}",
                partition.as_str()
            ),
        };
        blob_digest(bytes.as_bytes())
    }
}

/// Canonical once-only identities for the complete invocation's asset writes.
/// Ancillary resources may still require separate exclusion; they are not
/// once-only targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnceAdmission {
    namespace: StableKey,
    targets: Vec<OnceTarget>,
}

impl OnceAdmission {
    /// Use the complete, canonical write declaration. Reject declarations with
    /// no asset writes or both a whole asset and one of its partitions.
    pub fn for_writes(writes: &WriteSet) -> Result<Self, Error> {
        let mut targets: Vec<_> = writes
            .scopes()
            .iter()
            .filter_map(|scope| match scope {
                WriteScope::Asset {
                    asset,
                    partition: None,
                } => Some(OnceTarget::Asset {
                    asset: asset.clone(),
                }),
                WriteScope::Asset {
                    asset,
                    partition: Some(partition),
                } => Some(OnceTarget::Partition {
                    asset: asset.clone(),
                    partition: partition.clone(),
                }),
                WriteScope::Resource(_) => None,
            })
            .collect();
        if targets.is_empty() {
            return Err(Error("MISSING_ONCE_TARGETS"));
        }
        let whole_assets: BTreeSet<_> = targets
            .iter()
            .filter_map(|target| match target {
                OnceTarget::Asset { asset } => Some(asset),
                OnceTarget::Partition { .. } => None,
            })
            .collect();
        if targets
            .iter()
            .any(|target| target.partition().is_some() && whole_assets.contains(target.asset()))
        {
            return Err(Error("REDUNDANT_ONCE_TARGETS"));
        }
        targets.sort_unstable();
        Ok(Self {
            namespace: writes.namespace().clone(),
            targets,
        })
    }

    /// Stable coordination namespace, not a deployment incarnation.
    pub fn namespace(&self) -> &StableKey {
        &self.namespace
    }

    pub fn targets(&self) -> &[OnceTarget] {
        &self.targets
    }

    /// One digest per target, in the same canonical order as `targets`.
    pub fn target_digests(&self) -> impl Iterator<Item = String> + '_ {
        self.targets
            .iter()
            .map(|target| target.digest(&self.namespace))
    }

    /// Compare any proposed writes to this retained admission, regardless of
    /// their proposed policy or the state of a separate recovery hold. Any
    /// overlapping target blocks the entire candidate write set.
    pub fn blocks_writes(&self, candidate: &WriteSet) -> bool {
        self.namespace() == candidate.namespace()
            && candidate.scopes().iter().any(|scope| {
                let WriteScope::Asset { asset, partition } = scope else {
                    return false;
                };
                self.targets.iter().any(|target| {
                    target.asset() == asset
                        && (target.partition().is_none()
                            || partition.is_none()
                            || target.partition() == partition.as_ref())
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(value: &str) -> StableKey {
        StableKey::new(value).unwrap()
    }

    fn scope(asset: &str, partition: Option<&str>) -> WriteScope {
        WriteScope::Asset {
            asset: key(asset),
            partition: partition.map(key),
        }
    }

    fn writes(namespace: &str, scopes: &[WriteScope]) -> WriteSet {
        WriteSet::new(key(namespace), scopes).unwrap()
    }

    #[test]
    fn every_asset_scope_has_a_canonical_exact_identity() {
        let first = scope("orders", Some("2026-11-29"));
        let second = scope("orders", Some("2026-11-30"));
        let whole = scope("customers", None);
        let full = writes(
            "warehouse",
            &[
                second.clone(),
                WriteScope::Resource(key("shared")),
                whole.clone(),
                first.clone(),
            ],
        );
        let reduced = writes("warehouse", &[first, second, whole]);
        let admission = OnceAdmission::for_writes(&full).unwrap();
        assert_eq!(admission, OnceAdmission::for_writes(&reduced).unwrap());
        assert_eq!(admission.namespace(), &key("warehouse"));
        assert_eq!(
            admission.targets(),
            &[
                OnceTarget::Asset {
                    asset: key("customers")
                },
                OnceTarget::Partition {
                    asset: key("orders"),
                    partition: key("2026-11-29")
                },
                OnceTarget::Partition {
                    asset: key("orders"),
                    partition: key("2026-11-30")
                },
            ]
        );
    }

    #[test]
    fn digest_is_domain_separated_and_independent_of_other_writes() {
        let target = scope("orders", Some("2026-11-29"));
        let single =
            OnceAdmission::for_writes(&writes("warehouse", std::slice::from_ref(&target))).unwrap();
        let mixed =
            OnceAdmission::for_writes(&writes("warehouse", &[scope("customers", None), target]))
                .unwrap();
        let digest = single.target_digests().next().unwrap();
        assert_eq!(
            digest,
            "sha256:7f6a8c9ad4ca106942e79bbc4180626af827f8f5d7a5e153980c023ca1076800"
        );
        assert_eq!(
            mixed.target_digests().next().unwrap(),
            "sha256:64ef75326582f50d7e9ef0bef07c2b95358e812fa2db08cee621867ed3960b6e"
        );
        assert_eq!(mixed.target_digests().nth(1).unwrap(), digest);

        let namespace = single.namespace();
        let target = &single.targets()[0];
        assert_ne!(target.digest(&key("other")), digest);
        assert_ne!(
            OnceTarget::Asset {
                asset: key("orders")
            }
            .digest(namespace),
            digest
        );
        for (asset, partition) in [("returns", "2026-11-29"), ("orders", "2026-11-30")] {
            assert_ne!(
                OnceTarget::Partition {
                    asset: key(asset),
                    partition: key(partition)
                }
                .digest(namespace),
                digest
            );
        }
    }

    #[test]
    fn rejects_missing_targets_and_redundant_whole_partition_pairs() {
        for scopes in [&[][..], &[WriteScope::Resource(key("orders"))][..]] {
            assert_eq!(
                OnceAdmission::for_writes(&writes("warehouse", scopes)),
                Err(Error("MISSING_ONCE_TARGETS")),
            );
        }
        let redundant = writes(
            "warehouse",
            &[
                scope("orders", Some("2026-11-29")),
                scope("customers", None),
                scope("orders", None),
            ],
        );
        assert_eq!(
            OnceAdmission::for_writes(&redundant),
            Err(Error("REDUNDANT_ONCE_TARGETS"))
        );
    }

    #[test]
    fn retained_guards_compare_any_candidate_writes() {
        let resource = WriteScope::Resource(key("shared"));
        let partition = scope("orders", Some("2026-11-29"));
        let sibling = scope("orders", Some("2026-11-30"));
        let whole = scope("orders", None);
        let partition_guard = OnceAdmission::for_writes(&writes(
            "warehouse",
            &[
                partition.clone(),
                resource.clone(),
                scope("customers", None),
            ],
        ))
        .unwrap();
        let whole_guard =
            OnceAdmission::for_writes(&writes("warehouse", std::slice::from_ref(&whole))).unwrap();

        for (namespace, scopes, partition_blocks, whole_blocks) in [
            ("warehouse", vec![partition.clone()], true, true),
            ("warehouse", vec![whole.clone()], true, true),
            ("warehouse", vec![sibling.clone()], false, true),
            (
                "warehouse",
                vec![scope("returns", Some("2026-11-29"))],
                false,
                false,
            ),
            ("warehouse", vec![resource], false, false),
            ("warehouse", vec![], false, false),
            ("other", vec![partition], false, false),
            (
                "warehouse",
                vec![scope("customers", Some("shard")), scope("returns", None)],
                true,
                false,
            ),
            // A candidate need not even be a valid once-only declaration.
            ("warehouse", vec![whole, sibling], true, true),
        ] {
            let candidate = writes(namespace, &scopes);
            assert_eq!(
                partition_guard.blocks_writes(&candidate),
                partition_blocks,
                "{candidate:?}"
            );
            assert_eq!(
                whole_guard.blocks_writes(&candidate),
                whole_blocks,
                "{candidate:?}"
            );
        }
    }
}
