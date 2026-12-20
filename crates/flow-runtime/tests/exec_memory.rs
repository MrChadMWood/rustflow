//! The worker loop on the in-memory store, whose clock is moved with real
//! time for these cases.

#![cfg(unix)]

mod exec_cases;

#[test]
fn worker_loop_passes_every_case_on_memory() {
    exec_cases::run_all(|_| exec_cases::TickingMemory::initialize());
}
