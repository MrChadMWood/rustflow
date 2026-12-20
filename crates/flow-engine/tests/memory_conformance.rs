//! The conformance suite on the in-memory store.

use flow_engine::conformance::{Backend, Harness, cases};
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
    for (name, case) in cases::<Memory>() {
        eprintln!("conformance case: {name}");
        case(&mut Harness::new(Memory(MemoryStore::initialize(
            "deployment",
        ))));
    }
}
