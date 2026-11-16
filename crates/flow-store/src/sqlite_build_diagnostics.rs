//! Scoped opt-in test attribution, not an allocator or complete connection observer.
use serde_json::{Value, json};
use std::{cell::Cell, time::Instant};

#[derive(Clone, Copy, Default)]
struct Counts {
    calls: usize,
    connections: usize,
    observations: usize,
    verified: usize,
    elapsed_ns: u128,
}

thread_local! {
    static CURRENT: Cell<Option<Counts>> = const { Cell::new(None) };
}

pub(crate) struct Observation;

impl Observation {
    pub(crate) fn arm() -> Self {
        CURRENT.with(|value| {
            assert!(value.get().is_none());
            value.set(Some(Counts::default()));
        });
        Self
    }

    pub(crate) fn as_json(&self) -> Value {
        let counts = CURRENT.with(|value| value.get().unwrap());
        json!({"preflight_calls":counts.calls,
            "preflight_in_memory_connections":counts.connections,
            "fresh_preflight_observations":counts.observations,
            "verified_preflight_observations":counts.verified,
            "preflight_elapsed_ns_including_connection_drop":counts.elapsed_ns.to_string()})
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        CURRENT.with(Cell::take);
    }
}

fn update(change: impl FnOnce(&mut Counts)) {
    CURRENT.with(|value| {
        if let Some(mut counts) = value.get() {
            change(&mut counts);
            value.set(Some(counts));
        }
    });
}

pub(super) struct Span(Option<Instant>);

pub(super) fn start_preflight() -> Span {
    let started = CURRENT
        .with(|value| value.get().is_some())
        .then(Instant::now);
    if started.is_some() {
        update(|counts| counts.calls += 1);
    }
    Span(started)
}

impl Drop for Span {
    fn drop(&mut self) {
        if let Some(started) = self.0 {
            update(|counts| counts.elapsed_ns += started.elapsed().as_nanos());
        }
    }
}

pub(super) fn connection_opened() {
    update(|counts| counts.connections += 1);
}

pub(super) fn observed() {
    update(|counts| counts.observations += 1);
}

pub(super) fn verified() {
    update(|counts| counts.verified += 1);
}

#[test]
fn sqlite_preflight_attribution_is_opt_in_and_scoped() {
    assert!(CURRENT.with(|value| value.get().is_none()));
    super::preflight().unwrap();
    assert!(CURRENT.with(|value| value.get().is_none()));
    {
        let observation = Observation::arm();
        assert_eq!(observation.as_json()["preflight_calls"], 0);
        super::preflight().unwrap();
        let counts = observation.as_json();
        for field in [
            "preflight_calls",
            "preflight_in_memory_connections",
            "fresh_preflight_observations",
            "verified_preflight_observations",
        ] {
            assert_eq!(counts[field], 1);
        }
    }
    assert!(CURRENT.with(|value| value.get().is_none()));
}

#[test]
fn borrowed_connection_build_report_is_fresh_verified_and_recovers_query_failure() {
    use rusqlite::hooks::{AuthContext, Authorization};
    let expected = super::preflight().unwrap().as_json();
    let connection = rusqlite::Connection::open_in_memory().unwrap();
    let observation = Observation::arm();
    for _ in 0..2 {
        assert_eq!(
            super::preflight_connection(&connection).unwrap().as_json(),
            expected
        );
    }
    connection
        .authorizer(Some(|_: AuthContext<'_>| Authorization::Deny))
        .unwrap();
    assert_eq!(
        super::preflight_connection(&connection).unwrap_err(),
        flow_model::Error("STORAGE_IO")
    );
    connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    assert_eq!(
        super::preflight_connection(&connection).unwrap().as_json(),
        expected
    );
    let counts = observation.as_json();
    assert_eq!(counts["preflight_calls"], 4);
    assert_eq!(counts["preflight_in_memory_connections"], 0);
    assert_eq!(counts["fresh_preflight_observations"], 3);
    assert_eq!(counts["verified_preflight_observations"], 3);
    assert_eq!(connection.total_changes(), 0);
    assert!(connection.is_autocommit());
}
