//! The stock authority exercised with independent producer and loader fixtures.
use super::{
    authority::{MappedVerifier as FixtureVerifier, PreparedMappedResult, VerifiedMappedBinding},
    tests::{key, origin, scoped_writer},
    *,
};

const OPERATION: &str = "first-tick";

#[path = "persistent_fixture.rs"]
mod persistent_fixture;

fn native_path() -> std::path::PathBuf {
    std::env::var_os("RF_MAPPED_ORIGIN_CLAIM_DATABASE")
        .unwrap()
        .into()
}

fn empty_attempt(store: &SqliteTaskStore, id: &InvocationId) {
    let state = store
        .conn
        .query_row(
            "SELECT epoch, state,
             (SELECT count(*) FROM attempt a WHERE a.run = i.run),
             (SELECT count(*) FROM write_reservation r WHERE r.run = i.run),
             (SELECT count(*) FROM accepted a WHERE a.run = i.run)
         FROM invocation i WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap();
    assert_eq!(state, (0i64, "ready".to_string(), 0i64, 0i64, 0i64));
}
