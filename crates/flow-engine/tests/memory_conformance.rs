//! The conformance suite on the in-memory store.

use flow_engine::conformance::{
    Backend, Harness, assert_ran_every_case, case_names, run_every_case,
};
use flow_store_api::memory::MemoryStore;

struct Memory(MemoryStore);

impl Backend for Memory {
    type Store = MemoryStore;

    fn connect(&mut self) -> MemoryStore {
        self.0.clone()
    }

    fn restore_copy(&mut self) -> Self {
        Self(self.0.fork())
    }

    fn lose_outputs(&mut self, commit: &str) {
        self.0.lose_outputs(commit);
    }

    fn lose_checkpoints(&mut self, run: &str, task: &str) {
        self.0.lose_checkpoints(run, task);
    }
}

#[test]
fn memory_store_passes_every_conformance_case() {
    run_every_case(|_| Harness::new(Memory(MemoryStore::initialize("deployment"))));
}

/// A backend run that leaves out one registered case fails the completeness
/// check, wherever the case sits in the registry.
#[test]
fn a_run_missing_one_case_fails_the_completeness_check() {
    let names = case_names();
    assert!(!names.is_empty());
    for skipped in [0, names.len() / 2, names.len() - 1] {
        let mut ran = names.clone();
        ran.remove(skipped);
        let refused = std::panic::catch_unwind(|| assert_ran_every_case(&ran));
        assert!(
            refused.is_err(),
            "dropping {} went unnoticed",
            names[skipped]
        );
    }
    let mut repeated = names.clone();
    repeated.push(names[0]);
    assert!(std::panic::catch_unwind(|| assert_ran_every_case(&repeated)).is_err());
    assert_ran_every_case(&names);
}
