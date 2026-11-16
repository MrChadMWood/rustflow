//! Authenticated getter controls on the existing fresh native controller fixture.
use super::*;

pub(super) fn check<'a>(
    store: &mut Store<'a>,
    original: &'a OperationalProfile,
    exact: &'a mut OperationalProfile,
    short: &'a mut OperationalProfile,
    command: &Value,
    receipt: &Value,
) {
    // Native process/exit testimony is synthetic; no worker execution or
    // permission against a retained inactive workspace occurs in this control.
    let before = state(&store.connection).unwrap();
    let changes = store.connection.total_changes();
    let bytes = canonical(receipt, original).unwrap().len();
    let stored: i64 = store
        .connection
        .query_row(
            "SELECT length(body) FROM task_completions WHERE command_id=?1",
            [command["command_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored as usize, bytes);
    assert!(bytes < original.query_bytes);
    exact.query_bytes = bytes;
    short.query_bytes = bytes - 1;
    for (profile, success) in [(&*short, false), (&*exact, true)] {
        store.profile = profile;
        let result = store.task_completion(command);
        if success {
            assert_eq!(result.unwrap().as_ref(), Some(receipt));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
    }
    store.profile = original;

    let c = &store.connection;
    let operation = read_operation::Operation::begin(c, original, Instant::now()).unwrap();
    let start = read_operation::remaining_work(c);
    assert_eq!(
        store.task_completion(command).unwrap().as_ref(),
        Some(receipt)
    );
    let used = start - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(used > 0 && used < start);
    // Consume an inherited allowance using the existing test helper, not a new
    // profile or reduced production charge. Every call starts a cold operation.
    for (allowed, success) in [(0, false), (used - 1, false), (used, true)] {
        let operation = read_operation::Operation::begin(c, original, Instant::now()).unwrap();
        read_operation::step(c, start - allowed).unwrap();
        let result = store.task_completion(command);
        if success {
            assert_eq!(operation.finish(c, result).unwrap().as_ref(), Some(receipt));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
        }
    }
    let operation = read_operation::Operation::begin(c, original, Instant::now()).unwrap();
    read_operation::expire_after_native_phase(c, 1);
    let result = store.task_completion(command);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(
        store.task_completion(command).unwrap().as_ref(),
        Some(receipt)
    );
    assert_eq!(state(c).unwrap(), before);
    assert_eq!(c.total_changes(), changes);
    eprintln!(
        "populated_store_completion bytes={bytes} one_byte_short={} work={used} one_work_short={} inherited_native_expiry=true recovery=true",
        bytes - 1,
        used - 1
    );
}
