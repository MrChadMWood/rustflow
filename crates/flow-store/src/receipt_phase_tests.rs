//! Receipt phase fences inherit an operation, not new proportional charges.
use super::*;

thread_local! {
    static PHASES: Cell<Option<[usize; 3]>> = const { Cell::new(None) };
}

struct PhaseObservation;
impl PhaseObservation {
    fn arm() -> Self {
        PHASES.with(|value| {
            assert!(value.get().is_none());
            value.set(Some([0; 3]));
        });
        Self
    }

    fn reset(&self) {
        PHASES.with(|value| value.set(Some([0; 3])));
    }

    fn get(&self) -> [usize; 3] {
        PHASES.with(|value| value.get().unwrap())
    }
}

impl Drop for PhaseObservation {
    fn drop(&mut self) {
        PHASES.with(Cell::take);
    }
}

pub(super) fn mark(index: usize) {
    PHASES.with(|value| {
        if let Some(mut seen) = value.get() {
            seen[index] += 1;
            value.set(Some(seen));
        }
    });
}

#[test]
fn receipt_native_phases_recheck_inherited_expiry_and_recover_both_routes() {
    for prepared in [false, true] {
        let (_scratch, p, root) = fixture();
        let mut store = Store::open(&root, &p).unwrap();
        let registered = register(&mut store);
        let c = &store.connection;
        let header = state(c).unwrap();
        let writes = c.total_changes();
        let observation = PhaseObservation::arm();
        for phase in [1, 2, 3] {
            observation.reset();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            read_operation::expire_after_native_phase(c, phase);
            let result = receipt(c, &p, &registered, prepared);
            let seen = observation.get();
            eprintln!(
                "receipt_phase_expiry prepared={prepared} phase={phase} reached_hash_parse_canonical={seen:?}"
            );
            assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
            assert_eq!(seen, [1, usize::from(phase >= 2), usize::from(phase >= 3)]);
            assert_eq!(c.total_changes(), writes);
            assert_eq!(state(c).unwrap(), header);

            observation.reset();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            assert_eq!(
                operation
                    .finish(c, receipt(c, &p, &registered, prepared))
                    .unwrap(),
                registered.receipt
            );
            assert_eq!(observation.get(), [1, 1, 1]);
        }
    }
}

#[test]
fn receipt_native_phase_faults_stop_before_later_authentication_both_routes() {
    for prepared in [false, true] {
        let (_scratch, p, root) = fixture();
        let mut store = Store::open(&root, &p).unwrap();
        let registered = register(&mut store);
        let c = &store.connection;
        let observation = PhaseObservation::arm();
        for scenario in ["stale_digest", "json", "canonical"] {
            let bytes = if scenario == "canonical" {
                [b" ".as_slice(), &registered.body].concat()
            } else {
                b"{".to_vec()
            };
            let digest = if scenario == "stale_digest" {
                registered.digest.clone()
            } else {
                identity::blob_digest(&bytes)
            };
            c.execute(
                "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                params![registered.intent, bytes, digest],
            )
            .unwrap();
            observation.reset();
            let writes = c.total_changes();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let expected = if scenario == "json" {
                json::parse(b"{", p.limits).unwrap_err()
            } else {
                Error("CORRUPT_STORE")
            };
            assert_eq!(
                operation.finish(c, receipt(c, &p, &registered, prepared)),
                Err(expected)
            );
            assert_eq!(
                observation.get(),
                match scenario {
                    "stale_digest" => [1, 0, 0],
                    "json" => [1, 1, 0],
                    "canonical" => [1, 1, 1],
                    _ => unreachable!(),
                }
            );
            assert_eq!(c.total_changes(), writes);
        }
        c.execute(
            "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
            params![registered.intent, registered.body, registered.digest],
        )
        .unwrap();
        observation.reset();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        assert_eq!(
            operation
                .finish(c, receipt(c, &p, &registered, prepared))
                .unwrap(),
            registered.receipt
        );
        assert_eq!(observation.get(), [1, 1, 1]);
    }
}

#[test]
fn receipt_native_fences_do_not_require_a_new_operation() {
    let (_scratch, p, root) = fixture();
    let mut store = Store::open(&root, &p).unwrap();
    let registered = register(&mut store);
    let observation = PhaseObservation::arm();
    for prepared in [false, true] {
        observation.reset();
        assert_eq!(
            receipt(&store.connection, &p, &registered, prepared).unwrap(),
            registered.receipt
        );
        assert_eq!(observation.get(), [1, 1, 1]);
    }
}
