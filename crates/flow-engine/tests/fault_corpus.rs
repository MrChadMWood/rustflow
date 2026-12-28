//! The protected-path fault corpus on the in-memory store.

use flow_engine::conformance::faults::{self, Act, Crash};
use flow_engine::conformance::{Backend, Harness};
use flow_store_api::memory::MemoryStore;

struct Memory(MemoryStore);

impl Backend for Memory {
    type Store = MemoryStore;

    fn connect(&mut self) -> MemoryStore {
        self.0.clone()
    }
}

#[test]
fn the_corpus_enumerates_every_crash_point_and_truthful_resolution() {
    let all = faults::scenarios();
    for crash in faults::CRASHES {
        assert!(all.iter().any(|scenario| scenario.crash == *crash));
    }
    for act in [
        Act::Reconcile,
        Act::NonStart,
        Act::Release,
        Act::Repeat,
        Act::Abandon,
    ] {
        // Each action with no fault, a lost commit and a lost acknowledgement.
        for fault in [
            None,
            Some(flow_store_api::testkit::CommitFault::CommitLost),
            Some(flow_store_api::testkit::CommitFault::AcknowledgementLost),
        ] {
            assert!(
                all.iter()
                    .any(|scenario| scenario.script.contains(&(act, fault))),
                "{act:?} {fault:?}"
            );
        }
    }
    // No operator may truthfully call a started body "never started".
    assert!(!all.iter().any(|scenario| {
        matches!(scenario.crash, Crash::DuringBody | Crash::AfterBody)
            && scenario.script.iter().any(|(act, _)| *act == Act::NonStart)
    }));
    assert_eq!(all.len(), faults::EXPECTED_PROTECTED_SCENARIOS);
    let checkpoints = faults::checkpoint_scenarios();
    for crash in faults::DEFER_CRASHES {
        for retry_safe in [false, true] {
            assert!(
                checkpoints
                    .iter()
                    .any(|scenario| scenario.crash == *crash && scenario.retry_safe == retry_safe),
                "{crash:?} {retry_safe}"
            );
        }
    }
    assert_eq!(checkpoints.len(), faults::EXPECTED_CHECKPOINT_SCENARIOS);
    let admissions = faults::admission_scenarios();
    for crash in faults::ADMIT_CRASHES {
        for retry_safe in [false, true] {
            for newer in [false, true] {
                assert!(
                    admissions.iter().any(|scenario| scenario.crash == *crash
                        && scenario.retry_safe == retry_safe
                        && scenario.newer == newer),
                    "{crash:?} {retry_safe} {newer}"
                );
            }
        }
    }
    assert_eq!(admissions.len(), faults::EXPECTED_ADMISSION_SCENARIOS);
}

#[test]
fn memory_store_never_duplicates_an_effect_across_the_fault_corpus() {
    let mut harness = Harness::new(Memory(MemoryStore::initialize("deployment")));
    let report = faults::run_all(&mut harness);
    eprintln!("fault corpus on memory: {report:?}");
    assert_eq!(report.scenarios, faults::EXPECTED_SCENARIOS);
    assert!(report.held > 0 && report.resolutions > 0 && report.faults > 0);
}
