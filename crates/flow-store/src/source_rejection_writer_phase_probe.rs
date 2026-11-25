//! Opt-in observations only; no charges, faults, lifetime extension or authority.
use super::*;

struct State {
    connection: usize,
    last_time: Instant,
    last_work: usize,
    capacity: bool,
    samples: Vec<(&'static str, u128, usize)>,
}

thread_local! {
    static ACTIVE: std::cell::RefCell<Option<State>> = const { std::cell::RefCell::new(None) };
}

pub(super) struct Probe(std::marker::PhantomData<std::rc::Rc<()>>);

impl Probe {
    pub(super) fn arm(c: &Connection) -> Self {
        ACTIVE.with(|active| {
            let mut active = active.borrow_mut();
            assert!(active.is_none(), "phase probes cannot nest");
            let samples = Vec::with_capacity(64);
            *active = Some(State {
                connection: c as *const Connection as usize,
                last_time: Instant::now(),
                last_work: read_operation::remaining_work(c),
                capacity: false,
                samples,
            });
        });
        Self(std::marker::PhantomData)
    }

    pub(super) fn finish(self) -> Vec<(&'static str, u128, usize)> {
        ACTIVE.with(|active| active.borrow_mut().take().unwrap().samples)
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.borrow_mut().take());
    }
}

pub(super) fn mark(c: &Connection, phase: &'static str) {
    record(c, phase, false);
}

pub(super) fn mark_capacity(c: &Connection, phase: &'static str) {
    record(c, phase, true);
}

fn record(c: &Connection, phase: &'static str, capacity_only: bool) {
    ACTIVE.with(|active| {
        let mut active = active.borrow_mut();
        let Some(state) = active.as_mut() else { return };
        if state.connection != c as *const Connection as usize || (capacity_only && !state.capacity)
        {
            return;
        }
        let now = Instant::now();
        let remaining = read_operation::remaining_work(c);
        state.samples.push((
            phase,
            now.duration_since(state.last_time).as_nanos(),
            state.last_work - remaining,
        ));
        state.last_time = now;
        state.last_work = remaining;
        if !capacity_only {
            state.capacity = phase == "prior_outcome";
        }
    });
}

#[test]
fn rejection_writer_phase_probe_is_scoped_passive_and_connection_local() {
    let (_scratch, p, path, _) = fixture();
    let store = Store::open(&path, &p).unwrap();
    let (_other_scratch, other_p, other_path, _) = fixture();
    let other = Store::open(&other_path, &other_p).unwrap();
    // Unarmed and wrong-connection observations need no operation and do nothing.
    mark(&other.connection, "inactive");
    mark_capacity(&other.connection, "inactive_capacity");
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let before = read_operation::remaining_work(&store.connection);
    let probe = Probe::arm(&store.connection);
    mark(&other.connection, "other");
    read_operation::step(&store.connection, 7).unwrap();
    mark(&store.connection, "first");
    mark(&store.connection, "second");
    mark_capacity(&store.connection, "outside_capacity");
    let samples = probe.finish();
    assert_eq!(
        samples
            .iter()
            .map(|(phase, _, work)| (*phase, *work))
            .collect::<Vec<_>>(),
        [("first", 7), ("second", 0)]
    );
    assert_eq!(
        read_operation::remaining_work(&store.connection),
        before - 7
    );
    let probe = Probe::arm(&store.connection);
    mark(&store.connection, "prior_outcome");
    read_operation::step(&store.connection, 3).unwrap();
    mark_capacity(&other.connection, "other_capacity");
    mark_capacity(&store.connection, "capacity:inside");
    mark(&store.connection, "runtime_admissions");
    mark_capacity(&store.connection, "after_capacity");
    assert_eq!(
        probe
            .finish()
            .iter()
            .map(|(phase, _, work)| (*phase, *work))
            .collect::<Vec<_>>(),
        [
            ("prior_outcome", 0),
            ("capacity:inside", 3),
            ("runtime_admissions", 0),
        ]
    );
    assert_eq!(
        read_operation::remaining_work(&store.connection),
        before - 10
    );
    drop(Probe::arm(&store.connection));
    mark(&store.connection, "after_drop");
    assert!(Probe::arm(&store.connection).finish().is_empty());
    operation.finish(&store.connection, Ok(())).unwrap();
    mark(&store.connection, "after_operation");
}
