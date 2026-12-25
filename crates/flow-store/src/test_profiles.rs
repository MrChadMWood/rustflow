//! Private operational profiles for long native debug fixtures.
//!
//! Lib tests no longer depend on these profiles to survive load: under
//! `cfg(test)` every reader-lifetime and owner-deadline check samples the frozen
//! test clock of `crate::deadline_clock`. These profiles are kept unchanged for
//! the fixtures already bound to them, whose workspace identity must keep
//! matching, and for fixtures a shipped binary also opens: that binary runs on
//! the real clock.
//!
//! Candidate profiles bound a reader at `reader_lifetime_ms` (1024 ms) and an
//! owner at `invocation_deadline_ms`, both measured on the wall clock from the
//! Snapshot/Store opening. A composed debug fixture keeps one reader or writer
//! open across many unoptimized proof phases, so on a loaded host the wall
//! clock alone could expire it before the oracle under test was reached. That
//! is a false failure: those fixtures assert work, bytes, rows, identity and
//! rollback, not elapsed time.
//!
//! Such fixtures bind a fresh workspace to a private finite profile that only
//! raises these two wall-clock lifetimes and is re-identified, so the workspace
//! header and every reader use that profile's own identity. Work, byte, row,
//! node, depth and other limits are unchanged. Deadline oracles inside the
//! fixtures stay deterministic: they back-date a reader's opening anchor
//! (`deadline_clock::now() - lifetime`) or advance an active operation's clock sample to its
//! deadline, so the ordinary deadline check still discovers and latches the
//! refusal. Real elapsed-time expiry is covered by the few real-clock opt-in
//! tests listed in `crate::deadline_clock`.
use flow_model::{identity, profile, profile::OperationalProfile};

/// Finite reader lifetime for composed debug fixtures (5 minutes).
pub(crate) const FIXTURE_READER_LIFETIME_MS: &str = "300000";
/// Finite owner invocation deadline for composed debug fixtures (15 minutes).
pub(crate) const FIXTURE_INVOCATION_DEADLINE_MS: &str = "900000";

/// The candidate document with only the wall-clock lifetimes raised and a
/// recomputed `profile_id`. Parsing the returned bytes revalidates it.
pub(crate) fn fixture_profile_bytes(candidate: &[u8]) -> Vec<u8> {
    let parsed = profile::parse(candidate, true).unwrap();
    let mut document = parsed.payload;
    document["limits"]["reader_lifetime_ms"] = FIXTURE_READER_LIFETIME_MS.into();
    document["limits"]["invocation_deadline_ms"] = FIXTURE_INVOCATION_DEADLINE_MS.into();
    // The identity covers the document without its own `profile_id` field.
    let id = identity::content_id("profile", &document, parsed.limits).unwrap();
    document["profile_id"] = id.into();
    serde_json::to_vec(&document).unwrap()
}

/// Raise only the reader wall-clock lifetime on an in-process profile value
/// and keep its candidate identity. Only for a fixture whose workspace a
/// shipped binary also opens: that binary binds its embedded candidate
/// `profile_id`, so the workspace cannot be re-identified, while the long
/// native fixture still needs a load-independent reader lifetime. The owner
/// `invocation_deadline_ms` stays genuine because the workspace persists it in
/// its owner record, which the binary verifies against its own profile. This is
/// not an admitted profile; the binary applies its genuine lifetimes to its own
/// commands.
pub(crate) fn raise_reader_lifetime_in_process(profile: &mut OperationalProfile) {
    profile.payload["limits"]["reader_lifetime_ms"] = FIXTURE_READER_LIFETIME_MS.into();
}

pub(crate) fn fixture_profile(candidate: &[u8]) -> OperationalProfile {
    profile::parse(&fixture_profile_bytes(candidate), true).unwrap()
}

#[test]
fn fixture_profile_raises_only_wall_clock_lifetimes_under_its_own_identity() {
    let candidate: &[u8] = include_bytes!("../../../profiles/candidates/builder-linux.json");
    let original = profile::parse(candidate, true).unwrap();
    let fixture = fixture_profile(candidate);
    assert_ne!(fixture.profile_id, original.profile_id);
    assert_eq!(fixture.limit("reader_lifetime_ms").unwrap(), 300_000);
    assert_eq!(fixture.limit("invocation_deadline_ms").unwrap(), 900_000);
    let mut expected = original.payload.clone();
    expected["limits"]["reader_lifetime_ms"] = FIXTURE_READER_LIFETIME_MS.into();
    expected["limits"]["invocation_deadline_ms"] = FIXTURE_INVOCATION_DEADLINE_MS.into();
    assert_eq!(fixture.payload, expected);
    assert_eq!(
        format!("{:?}", fixture.limits),
        format!("{:?}", original.limits)
    );
    assert_eq!(fixture.query_rows, original.query_rows);
    assert_eq!(fixture.query_bytes, original.query_bytes);
}

#[test]
fn in_process_reader_lifetime_keeps_the_shipped_candidate_identity() {
    let candidate: &[u8] =
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json");
    let original = profile::parse(candidate, true).unwrap();
    let mut raised = original.clone();
    raise_reader_lifetime_in_process(&mut raised);
    assert_eq!(raised.profile_id, original.profile_id);
    assert_eq!(raised.limit("reader_lifetime_ms").unwrap(), 300_000);
    let mut expected = original.payload.clone();
    expected["limits"]["reader_lifetime_ms"] = FIXTURE_READER_LIFETIME_MS.into();
    assert_eq!(raised.payload, expected);
    assert_eq!(
        format!("{:?}", raised.limits),
        format!("{:?}", original.limits)
    );
}
