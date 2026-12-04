//! Probe existing native hooks, not an admission route. The upstream CLI unit
//! fixture independently verifies the workspace receipt and loader first.
use super::*;
use crate::native_task::{executable_origin, local_preview};
use flow_model::{
    native_task::{Cancellation, trigger_run_id},
    native_trigger::{MAX_TRIGGER_REQUEST_BYTES, TriggerRequest},
};
use serde_json::{Value, json};

#[test]
#[ignore = "requires the exact checked mapped-origin handoff from the CLI fixture"]
fn mapped_native_storage_checks_guard_and_request_run_rollback() {
    let input = std::fs::read(std::env::var_os("RF_MAPPED_ORIGIN_CHECKED_INPUT").unwrap()).unwrap();
    let checked: Value = serde_json::from_slice(&input).unwrap();
    assert_eq!(
        checked["format"],
        "rustflow/private-mapped-admission-input/v1"
    );
    assert_eq!(serde_json::to_vec(&checked).unwrap(), input);
    let local: Invocation = serde_json::from_value(checked["invocation"].clone()).unwrap();
    assert_eq!(local.id.run, local_preview::RUN);
    let namespace = local_preview::NAMESPACE;
    let resource = "fixture-business-sink";
    assert_eq!(
        checked["destination"],
        json!({"namespace":namespace,"resource":resource})
    );
    let writes =
        |resource| WriteSet::new(key(namespace), &[WriteScope::Resource(key(resource))]).unwrap();
    let destination = writes(resource);

    let scratch = Scratch::new("mapped-origin-storage");
    let path = scratch.path().join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, namespace).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let authority = store.deployment().clone();
    let submit_and_guard = |store: &mut SqliteTaskStore, invocation: &Invocation, input: &[u8]| {
        let submit = SqliteTaskStore::prepare_bound_submission(
            invocation,
            None,
            &[],
            Some(&destination),
            None,
            None,
        )?;
        store.write(|tx, current| {
            executable_origin::require_deployment(current, &authority)?;
            submit(tx, current)?;
            assert!(matches_declaration(tx, &invocation.id, Some(&destination))?);
            executable_origin::retain(tx, &invocation.id, input)
        })
    };

    // The established trigger ID cannot be passed to the common submit hook.
    let mut requested = local.clone();
    let request = "mapped-tick";
    assert!(input.len() > MAX_TRIGGER_REQUEST_BYTES);
    assert!(
        !TriggerRequest {
            key: request.into(),
            payload: input.clone(),
        }
        .is_valid()
    );
    requested.id.run = trigger_run_id(namespace, "mapped-fixture", request).unwrap();
    assert!(matches!(
        submit_and_guard(&mut store, &requested, &input),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    // A distinct, valid request-derived run passes the common submit hook.
    // Bind that real run while preserving the complete verified producer bytes
    // in the envelope (it is not a new admitted input format).
    requested.id.run =
        blob_digest(format!("rustflow/test-mapped-run/v1\0{namespace}\0{request}").as_bytes());
    let rebound = serde_json::to_vec(&json!({
        "deployment":authority,
        "request":request,
        "invocation":requested,
        "checked_input":checked,
    }))
    .unwrap();
    // Isolate the independent run and byte-count constraints. A short marker
    // is only a storage/dispatch-guard control, never evidence for admission.
    let marker = serde_json::to_vec(&json!(["fixture-origin-slot", blob_digest(&input)])).unwrap();
    assert!(input.len() > 8192);
    assert!(marker.len() <= 8192);
    for (invocation, bytes) in [
        (&requested, rebound.as_slice()),
        (&requested, marker.as_slice()),
        (&local, input.as_slice()),
    ] {
        assert!(matches!(
            submit_and_guard(&mut store, invocation, bytes),
            Err(CommandError::Sqlite(error))
                if error.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK
        ));
        assert!(
            read_invocation(&peer.conn, &invocation.id)
                .unwrap()
                .is_none()
        );
        assert!(matches_declaration(&peer.conn, &invocation.id, None).unwrap());
    }
    submit_and_guard(&mut store, &local, &marker).unwrap();
    let worker = peer.register_worker("ordinary-fixture").unwrap();
    assert!(peer.ready(None, 10).unwrap().ready.is_empty());
    assert!(peer.claim(&local.id, &worker, 60_000).unwrap().is_none());
    assert!(matches!(
        peer.submit_scoped(&local, &destination),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // Demonstrate the remaining exclusion gap without claiming mapped work.
    // This separate ordinary fixture simulates a pre-existing native writer.
    let blocker = Invocation {
        id: InvocationId {
            run: "ordinary-blocker".into(),
            revision: "ordinary-v1".into(),
            task: "fixture-writer".into(),
        },
        definition: blob_digest(b"ordinary fixture definition"),
        inputs: blob_digest(b"no inputs"),
        output_contract: blob_digest(b"ordinary fixture return"),
        loss_policy: LossPolicy::Hold,
    };
    peer.submit_scoped(&blocker, &destination).unwrap();
    assert_eq!(check_claim(&store.conn, &local.id).unwrap(), Some(true));
    assert!(peer.claim(&blocker.id, &worker, 60_000).unwrap().is_some());
    assert_eq!(check_claim(&store.conn, &local.id).unwrap(), None);
    assert_eq!(
        peer.cancel(&blocker.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(peer.inspect_hold(&blocker.id).unwrap().is_some());
    assert_eq!(check_claim(&store.conn, &local.id).unwrap(), None);
    let mut disjoint = blocker.clone();
    disjoint.id.run = "ordinary-disjoint".into();
    peer.submit_scoped(&disjoint, &writes("other-native-resource"))
        .unwrap();
    assert!(peer.claim(&disjoint.id, &worker, 60_000).unwrap().is_some());

    drop(store);
    let reopened = SqliteTaskStore::open(&path).unwrap();
    let retained: (Vec<u8>, i64) = reopened.conn.query_row(
        "SELECT executable_origin, epoch FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![local.id.run, local.id.revision, local.id.task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(retained, (marker, 0));
    assert!(matches_declaration(&reopened.conn, &local.id, Some(&destination)).unwrap());
    assert!(
        read_invocation(&reopened.conn, &requested.id)
            .unwrap()
            .is_none()
    );
}
