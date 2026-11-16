//! Opt-in fixed test observations, not a budget, cache, or validation authority.
use super::*;
use std::{cell::Cell, time::Instant};

#[derive(Clone, Copy, Debug, Default)]
struct Observed {
    calls: [usize; 2],
    input_bytes: [usize; 2],
    nanoseconds: [u128; 2],
}

thread_local! {
    static OBSERVED: Cell<Option<Observed>> = const { Cell::new(None) };
}

pub(in crate::workspace) fn begin(kind: usize, bytes: usize) -> Option<(usize, usize, Instant)> {
    OBSERVED.with(|value| value.get().map(|_| (kind, bytes, Instant::now())))
}

pub(in crate::workspace) fn end(measurement: Option<(usize, usize, Instant)>) {
    if let Some((kind, bytes, started)) = measurement {
        let elapsed = started.elapsed().as_nanos();
        OBSERVED.with(|value| {
            if let Some(mut observed) = value.get() {
                observed.calls[kind] += 1;
                observed.input_bytes[kind] += bytes;
                observed.nanoseconds[kind] += elapsed;
                value.set(Some(observed));
            }
        });
    }
}

#[test]
#[ignore = "requires a fresh private INDEPENDENT_NATIVE2_FIXTURE and unchanged profile; diagnostic only"]
fn retained_admission_reads_observe_repeated_selector_scans() {
    let path = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
    let profile_path = std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap();
    let p = flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
    let snapshot = Snapshot::open(Path::new(&path), &p).unwrap();
    let c = &snapshot.connection;
    let mut statement = c
        .prepare("SELECT command_id FROM runtime_admissions ORDER BY committed_sequence")
        .unwrap();
    let ids: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(!ids.is_empty(), "native admission rows required");
    let selected = [ids.first().unwrap(), ids.last().unwrap()];
    for (position, id) in selected.into_iter().enumerate() {
        // Separate original API invocations, not renewal inside one read. Both
        // native errors and successful reads remain observations, not waived gates.
        OBSERVED.with(|value| value.set(Some(Observed::default())));
        let started = Instant::now();
        let operation = snapshot.read_operation().unwrap();
        let before = read_operation::remaining_work(c);
        let result = load(c, &p, id).map(|value| value.is_some());
        let spent = before - read_operation::remaining_work(c);
        let result = operation.finish(c, result);
        let elapsed = started.elapsed();
        let observed = OBSERVED.with(Cell::take).unwrap();
        assert!(
            observed.calls.iter().sum::<usize>() > 0,
            "selector gate not reached"
        );
        println!(
            "ADMISSION_SCAN position={position} outcome={result:?} elapsed_ns={} spent={spent} encoding_calls={} encoding_bytes={} encoding_ns={} json_read_calls={} json_read_bytes={} json_read_ns={}",
            elapsed.as_nanos(),
            observed.calls[0],
            observed.input_bytes[0],
            observed.nanoseconds[0],
            observed.calls[1],
            observed.input_bytes[1],
            observed.nanoseconds[1]
        );
    }
    // This does not sample all Model scans, allocator ownership or process RSS.
    // Timing includes test clock/counter overhead and does not qualify production.
}
