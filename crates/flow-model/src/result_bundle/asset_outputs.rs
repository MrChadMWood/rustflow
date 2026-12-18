//! Declared outputs of one ordinary asset task: explicit completeness and
//! the check results that accompany its accepted materializations.
//!
//! A required contract accepts exactly one materialization per declared slot.
//! A subset contract accepts any nonempty subset; unreported slots stay
//! unfilled. Each produced slot carries exactly one verdict for every check
//! declared on it, naming that slot's materialization under the accepting
//! commit. Write reservations always cover every declared slot, because the
//! produced subset is unknown until completion.

use super::*;

const FORMAT: &str = "asset-output-contract-v1";
const INVALID_CONTRACT: Error = Error("INVALID_ASSET_OUTPUT_CONTRACT");
/// Identity limits shared with the standalone materialization route.
pub const ASSET_ID_LIMITS: Limits = Limits {
    bytes: 4096,
    nodes: 256,
    depth: 64, // The 128-byte key admits up to 63 one-character path segments.
    integer_digits: 20,
};

/// Canonical asset identity of an authored `namespace:path/segments` key.
pub fn asset_key_id(key: &str) -> Result<String, Error> {
    let (namespace, path) = key.split_once(':').ok_or(INVALID_CONTRACT)?;
    let key = asset::AssetKey::new(
        namespace,
        &path.split('/').map(str::to_owned).collect::<Vec<_>>(),
        ASSET_ID_LIMITS,
    )?;
    identity::content_id("asset_key", &json!(key), ASSET_ID_LIMITS)
}

/// One recorded output of an accepted asset task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedAsset {
    pub key: String,
    pub materialization: NativeMaterialization,
    pub checks: Vec<(String, CheckSeverity, crate::check::Verdict)>,
}

/// How a declared asset check reports a failed verdict. Severity is catalog
/// meaning; neither value gates the producing task's own completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckSeverity {
    Error,
    Warn,
}

/// One named check over one declared output slot. `contract` is the exact
/// content identity the accepted verdict names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclaredAssetCheck {
    pub coordinate: String,
    pub name: String,
    pub contract: String,
    pub severity: CheckSeverity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetOutputContract {
    keys: Vec<String>,
    slots: Vec<EmptyOutputSlot>,
    subset: bool,
    checks: Vec<DeclaredAssetCheck>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pin<F, K, S, C> {
    format: F,
    keys: K,
    slots: S,
    subset: bool,
    checks: C,
}

impl AssetOutputContract {
    /// Pin 1–64 authored keys with their slots, and up to 64 checks. Each
    /// key must derive its slot's asset identity. A subset contract needs at
    /// least two slots; every check must name a declared coordinate.
    pub fn new(
        slots: Vec<(String, EmptyOutputSlot)>,
        subset: bool,
        mut checks: Vec<DeclaredAssetCheck>,
    ) -> Result<Self, Error> {
        for (key, slot) in &slots {
            if asset_key_id(key)? != slot.asset {
                return Err(INVALID_CONTRACT);
            }
        }
        let mut slots = slots;
        slots.sort_unstable_by(|a, b| a.1.cmp(&b.1));
        let (keys, slots): (Vec<_>, Vec<_>) = slots.into_iter().unzip();
        let EmptyOutputContract(slots) = EmptyOutputContract::new(slots)?;
        if (subset && slots.len() < 2) || checks.len() > MAX_CHECK_SLOTS {
            return Err(INVALID_CONTRACT);
        }
        for check in &checks {
            asset::content_ref(&check.contract, "contract")?;
            if !crate::native_task::valid_key(&check.name)
                || !slots.iter().any(|slot| slot.coordinate == check.coordinate)
            {
                return Err(INVALID_CONTRACT);
            }
        }
        checks.sort_unstable();
        if checks.windows(2).any(|pair| {
            pair[0].contract == pair[1].contract
                || (&pair[0].coordinate, &pair[0].name) == (&pair[1].coordinate, &pair[1].name)
        }) {
            return Err(INVALID_CONTRACT);
        }
        let contract = Self {
            keys,
            slots,
            subset,
            checks,
        };
        if contract.canonical_json().len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        Ok(contract)
    }

    pub fn parse(raw: &str) -> Result<Self, Error> {
        if raw.len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        let pin: Pin<String, Vec<String>, Vec<EmptyOutputSlot>, Vec<DeclaredAssetCheck>> =
            serde_json::from_str(raw).map_err(|_| INVALID)?;
        if pin.format != FORMAT || pin.keys.len() != pin.slots.len() {
            return Err(INVALID);
        }
        let contract = Self::new(
            pin.keys.into_iter().zip(pin.slots).collect(),
            pin.subset,
            pin.checks,
        )?;
        if contract.canonical_json() != raw {
            return Err(INVALID);
        }
        Ok(contract)
    }

    /// Whether a retained pin is in this tagged encoding (without validating it).
    pub fn is_pin(raw: &str) -> bool {
        raw.starts_with(r#"{"format":"asset-output-contract-v1","#)
    }

    pub fn canonical_json(&self) -> String {
        serde_json::to_string(&Pin {
            format: FORMAT,
            keys: &self.keys,
            slots: &self.slots,
            subset: self.subset,
            checks: &self.checks,
        })
        .expect("serialization of validated string fields")
    }

    pub fn digest(&self) -> String {
        identity::blob_digest(format!("rustflow/{FORMAT}\0{}", self.canonical_json()).as_bytes())
    }

    /// Every declared slot, whatever subset a completion later reports.
    pub fn writes(&self, namespace: &str) -> Result<WriteSet, Error> {
        EmptyOutputContract(self.slots.clone()).writes(namespace)
    }

    pub fn slots(&self) -> &[EmptyOutputSlot] {
        &self.slots
    }

    /// Authored asset keys, aligned with `slots`.
    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    /// The authored key of a declared coordinate.
    pub fn key_of(&self, coordinate: &str) -> Option<&str> {
        self.slots
            .iter()
            .position(|slot| slot.coordinate == coordinate)
            .map(|index| self.keys[index].as_str())
    }

    pub fn subset(&self) -> bool {
        self.subset
    }

    pub fn checks(&self) -> &[DeclaredAssetCheck] {
        &self.checks
    }

    /// The exact verdict set a produced output must carry under `commit`.
    pub fn expected_checks(
        &self,
        workspace: &str,
        commit: &str,
        output: &OutputEvidence,
    ) -> Vec<(String, CheckSubject)> {
        let Coverage::Materialized(artifact) = &output.coverage else {
            return Vec::new();
        };
        let subject =
            NativeMaterialization::of(workspace, commit, output, artifact).check_subject();
        self.checks
            .iter()
            .filter(|check| check.coordinate == output.coordinate)
            .map(|check| (check.contract.clone(), subject.clone()))
            .collect()
    }

    /// Build the proposal for the reported outputs (asset key to exact
    /// artifact) under `commit`. Each declared check on a produced output
    /// takes its reported verdict by check name; a declared check without a
    /// result is recorded as `NotRun`, never as passing. A verdict naming an
    /// unknown check or an unreported output is refused.
    pub fn bundle(
        &self,
        workspace: &str,
        commit: &str,
        outputs: std::collections::BTreeMap<String, crate::artifact_ref::ArtifactRef>,
        verdicts: &std::collections::BTreeMap<String, crate::check::Verdict>,
    ) -> Result<ResultBundle, Error> {
        let mut evidence = Vec::with_capacity(outputs.len());
        for (key, artifact) in outputs {
            let at = self
                .keys
                .iter()
                .position(|known| *known == key)
                .ok_or(INVALID_CONTRACT)?;
            let slot = &self.slots[at];
            evidence.push(OutputEvidence {
                binding: slot.binding.clone(),
                coordinate: slot.coordinate.clone(),
                coverage: Coverage::Materialized(artifact),
            });
        }
        let produced = |coordinate: &str| {
            evidence
                .iter()
                .any(|output| output.coordinate == coordinate)
        };
        if verdicts.keys().any(|name| {
            !self
                .checks
                .iter()
                .any(|check| &check.name == name && produced(&check.coordinate))
        }) {
            return Err(INVALID_CONTRACT);
        }
        let mut checks = Vec::new();
        for output in &evidence {
            let Coverage::Materialized(artifact) = &output.coverage else {
                continue;
            };
            let subject =
                NativeMaterialization::of(workspace, commit, output, artifact).check_subject();
            for check in self
                .checks
                .iter()
                .filter(|check| check.coordinate == output.coordinate)
            {
                checks.push(ProposedCheck {
                    contract: check.contract.clone(),
                    subject: subject.clone(),
                    verdict: verdicts
                        .get(&check.name)
                        .cloned()
                        .unwrap_or(crate::check::Verdict::NotRun),
                });
            }
        }
        let bundle = ResultBundle::new(
            workspace,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: evidence,
                checks,
            },
        )?;
        if !self.matches(&bundle, commit) {
            return Err(INVALID_CONTRACT);
        }
        Ok(bundle)
    }

    /// Project an accepted matching bundle: per recorded key, its
    /// materialization and its declared checks with severity and verdict.
    pub fn recorded(&self, commit: &str, bundle: &ResultBundle) -> Option<Vec<RecordedAsset>> {
        if !self.matches(bundle, commit) {
            return None;
        }
        let ProposedOutcome::Succeeded {
            outputs, checks, ..
        } = bundle.proposal()
        else {
            return None;
        };
        let mut recorded = Vec::with_capacity(outputs.len());
        for output in outputs {
            let Coverage::Materialized(artifact) = &output.coverage else {
                return None;
            };
            let materialization =
                NativeMaterialization::of(bundle.workspace(), commit, output, artifact);
            let subject = materialization.check_subject();
            let verdicts = self
                .checks
                .iter()
                .filter(|check| check.coordinate == output.coordinate)
                .map(|check| {
                    let verdict = checks
                        .iter()
                        .find(|proposed| {
                            proposed.contract == check.contract && proposed.subject == subject
                        })?
                        .verdict
                        .clone();
                    Some((check.name.clone(), check.severity, verdict))
                })
                .collect::<Option<Vec<_>>>()?;
            recorded.push(RecordedAsset {
                key: self.key_of(&output.coordinate)?.to_owned(),
                materialization,
                checks: verdicts,
            });
        }
        Some(recorded)
    }

    /// Exact slots, completeness and check subjects for a completion under
    /// `commit`. Verdicts are evidence only; any verdict matches.
    pub fn matches(&self, bundle: &ResultBundle, commit: &str) -> bool {
        let ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks,
        } = bundle.proposal()
        else {
            return false;
        };
        if outputs.is_empty()
            || outputs.len() > self.slots.len()
            || (!self.subset && outputs.len() != self.slots.len())
            || !outputs.iter().all(|output| {
                matches!(output.coverage, Coverage::Materialized(_))
                    && self.slots.iter().any(|slot| {
                        slot.coordinate == output.coordinate && slot.binding == output.binding
                    })
            })
        {
            return false;
        }
        let mut expected: Vec<_> = outputs
            .iter()
            .flat_map(|output| self.expected_checks(bundle.workspace(), commit, output))
            .collect();
        expected.sort_unstable_by(|a, b| check_key(&a.0, &a.1).cmp(&check_key(&b.0, &b.1)));
        checks.len() == expected.len()
            && checks
                .iter()
                .zip(&expected)
                .all(|(check, (contract, subject))| {
                    &check.contract == contract && &check.subject == subject
                })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const WORKSPACE: &str = "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912";

    fn slot(n: char) -> EmptyOutputSlot {
        EmptyOutputSlot {
            coordinate: format!("asset_coordinate:sha256:{}", n.to_string().repeat(64)),
            binding: format!("asset_binding:sha256:{}", n.to_string().repeat(64)),
            asset: asset_key_id(&format!("ns:{n}")).unwrap(),
        }
    }

    fn keyed(n: char) -> (String, EmptyOutputSlot) {
        (format!("ns:{n}"), slot(n))
    }

    fn check(n: char, name: &str, c: char) -> DeclaredAssetCheck {
        DeclaredAssetCheck {
            coordinate: slot(n).coordinate,
            name: name.into(),
            contract: format!("contract:sha256:{}", c.to_string().repeat(64)),
            severity: CheckSeverity::Error,
        }
    }

    fn artifact(byte: u8) -> ArtifactRef {
        ArtifactRef::local(WORKSPACE, &identity::blob_digest(&[byte]), 1).unwrap()
    }

    fn bundle(
        contract: &AssetOutputContract,
        commit: &str,
        produced: &[char],
        verdict: Verdict,
        drop_check: bool,
    ) -> ResultBundle {
        let outputs: Vec<_> = produced
            .iter()
            .map(|&n| OutputEvidence {
                binding: slot(n).binding,
                coordinate: slot(n).coordinate,
                coverage: Coverage::Materialized(artifact(n as u8)),
            })
            .collect();
        let mut checks: Vec<_> = outputs
            .iter()
            .flat_map(|output| contract.expected_checks(WORKSPACE, commit, output))
            .map(|(contract, subject)| ProposedCheck {
                contract,
                subject,
                verdict: verdict.clone(),
            })
            .collect();
        if drop_check {
            checks.pop();
        }
        ResultBundle::new(
            WORKSPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks,
            },
        )
        .unwrap()
    }

    #[test]
    fn required_needs_every_slot_and_subset_allows_a_nonempty_subset() {
        let required =
            AssetOutputContract::new(vec![keyed('b'), keyed('a')], false, vec![]).unwrap();
        let subset = AssetOutputContract::new(vec![keyed('a'), keyed('b')], true, vec![]).unwrap();
        assert_ne!(required.digest(), subset.digest());
        assert_eq!(
            AssetOutputContract::parse(&required.canonical_json()).unwrap(),
            required
        );
        assert!(AssetOutputContract::is_pin(&subset.canonical_json()));
        assert_eq!(required.keys(), ["ns:a", "ns:b"]);
        assert_eq!(required.key_of(&slot('b').coordinate), Some("ns:b"));
        // An authored key must derive its slot's asset identity.
        let mut wrong = keyed('a');
        wrong.0 = "ns:z".into();
        assert!(AssetOutputContract::new(vec![wrong], false, vec![]).is_err());
        let both = bundle(&required, "local:1", &['a', 'b'], Verdict::Pass, false);
        let one = bundle(&required, "local:1", &['a'], Verdict::Pass, false);
        assert!(required.matches(&both, "local:1"));
        assert!(!required.matches(&one, "local:1"));
        assert!(subset.matches(&one, "local:1"));
        assert!(subset.matches(&both, "local:1"));
        // A slot outside the declaration is never accepted.
        let other = bundle(&required, "local:1", &['c'], Verdict::Pass, false);
        assert!(!subset.matches(&other, "local:1"));
        // A subset of one slot is not a subset contract.
        assert!(AssetOutputContract::new(vec![keyed('a')], true, vec![]).is_err());
    }

    #[test]
    fn checks_name_each_produced_materialization_under_the_commit() {
        let contract = AssetOutputContract::new(
            vec![keyed('a'), keyed('b')],
            true,
            vec![check('a', "nonempty", '1'), check('b', "schema", '2')],
        )
        .unwrap();
        let pass = bundle(&contract, "local:1", &['a'], Verdict::Pass, false);
        let fail = bundle(&contract, "local:1", &['a', 'b'], Verdict::Fail, false);
        assert!(contract.matches(&pass, "local:1"));
        assert!(contract.matches(&fail, "local:1"));
        // Evidence for another commit or a missing verdict does not match.
        assert!(!contract.matches(&pass, "local:2"));
        let missing = bundle(&contract, "local:1", &['a', 'b'], Verdict::Pass, true);
        assert!(!contract.matches(&missing, "local:1"));
        // The builder records an unreported declared check as NotRun and
        // refuses verdicts for unknown checks or unproduced outputs.
        let built = contract
            .bundle(
                WORKSPACE,
                "local:1",
                BTreeMap::from([("ns:a".into(), artifact_of(&pass))]),
                &BTreeMap::new(),
            )
            .unwrap();
        let ProposedOutcome::Succeeded { checks, .. } = built.proposal() else {
            panic!()
        };
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].verdict, Verdict::NotRun);
        assert!(contract.matches(&built, "local:1"));
        for name in ["schema", "unknown"] {
            assert!(
                contract
                    .bundle(
                        WORKSPACE,
                        "local:1",
                        BTreeMap::from([("ns:a".into(), artifact_of(&pass))]),
                        &BTreeMap::from([(name.to_owned(), Verdict::Pass)]),
                    )
                    .is_err()
            );
        }
        assert!(
            contract
                .bundle(
                    WORKSPACE,
                    "local:1",
                    BTreeMap::from([("ns:z".into(), artifact_of(&pass))]),
                    &BTreeMap::new()
                )
                .is_err()
        );
        // An unknown check target or duplicate contract is refused.
        assert!(
            AssetOutputContract::new(vec![keyed('a')], false, vec![check('b', "x", '1')]).is_err()
        );
        assert!(
            AssetOutputContract::new(
                vec![keyed('a'), keyed('b')],
                false,
                vec![check('a', "x", '1'), check('b', "y", '1')]
            )
            .is_err()
        );
    }

    fn artifact_of(bundle: &ResultBundle) -> ArtifactRef {
        let ProposedOutcome::Succeeded { outputs, .. } = bundle.proposal() else {
            panic!()
        };
        let Coverage::Materialized(artifact) = &outputs[0].coverage else {
            panic!()
        };
        artifact.clone()
    }
}
