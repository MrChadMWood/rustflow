//! One-shot child delivery and failure controls for the shared result authority.
use super::*;
use crate::native_task::local_named_attempt::Authority;
use flow_model::result_bundle::ResultBundle;

impl<'a> Launch<'a, '_> {
    fn deliver_value(
        self,
        selected: &[u8],
    ) -> std::result::Result<PreparedMappedResult<'a>, LaunchError> {
        let exact = self.binding.verifier.fresh.exact;
        let expected = result::selected_value(exact, selected).map_err(LaunchError::Refused)?;
        let mut frame = Vec::with_capacity(exact.len() + 1 + selected.len());
        frame.extend(exact);
        frame.push(b'\n');
        frame.extend(selected);
        let (binding, admission, generation, endpoint) = self.release(&frame)?;
        let Observation(reply) = endpoint
            .observe(&value_reply(expected))
            .map_err(LaunchError::Unconfirmed)?;
        let value = std::str::from_utf8(&reply)
            .ok()
            .and_then(|text| text.strip_prefix("mapped-value/v1:")?.strip_suffix('\n'))
            .and_then(|scalar| scalar.parse().ok())
            .ok_or(LaunchError::Unconfirmed(DeliveryLoss::Reply))?;
        PreparedMappedResult::new(binding, admission.fence, generation, value)
            .map_err(LaunchError::Refused)
    }
}

fn resolve(
    store: &SqliteTaskStore,
    loader: &FixtureVerifier<'_>,
    operation: &StableKey,
) -> Result<Option<(Receipt, ResultBundle)>> {
    let input = OwnerMappedInput::new(
        store.deployment(),
        operation,
        loader.configured_writes.clone(),
        &blob_digest(loader.fresh.exact),
        loader.fresh.exact,
    )?;
    let MappedState::Accepted(receipt) = input.inspect(store)? else {
        return Ok(None);
    };
    let bundle = store
        .lookup_bundle(&receipt.completion.commit)?
        .ok_or(CommandError::Format)?;
    Ok(Some((receipt, bundle)))
}

fn selected_bytes() -> Vec<u8> {
    let root = std::path::PathBuf::from(std::env::var_os("RF_MAPPED_ORIGIN_FIXTURE").unwrap());
    let reviewed: Value =
        serde_json::from_slice(&std::fs::read(root.join("mapped-origin-test.json")).unwrap())
            .unwrap();
    reviewed["value_bytes"]
        .as_str()
        .unwrap()
        .as_bytes()
        .to_vec()
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_stock_owner_projects_only_the_pinned_selection() {
    let (_scratch, path, mut store) = tests::fixture("mapped-stock-owner");
    let exact = origin();
    let fresh = revalidated();
    let approval = blob_digest(&fresh);
    let scope = verifier(&fresh, SINK).configured_writes;
    let deployment = store.deployment().clone();
    let operation = key(OPERATION);
    assert!(matches!(
        OwnerMappedInput::new(
            &deployment,
            &operation,
            scope.clone(),
            &blob_digest(b"other"),
            &exact
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let input = OwnerMappedInput::new(&deployment, &operation, scope, &approval, &exact).unwrap();
    let id = input.admit(&mut store).unwrap();
    assert_eq!(input.inspect(&store).unwrap(), MappedState::Ready);
    let ordinary = store.register_worker("ordinary").unwrap();
    assert!(store.claim(&id, &ordinary, 5_000).unwrap().is_none());
    assert!(
        input
            .project(&mut store, br#"{"tag":"text","value":"substitute"}"#)
            .is_err()
    );
    empty_attempt(&store, &id);
    let selected = selected_bytes();
    let accepted = input.project(&mut store, &selected).unwrap();
    assert!(matches!(accepted, MappedState::Accepted(_)));
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(input.admit(&mut store).unwrap(), id);
    assert_eq!(input.inspect(&store).unwrap(), accepted);
    assert_eq!(input.project(&mut store, &selected).unwrap(), accepted);
    let other = key("other-operation");
    let input = OwnerMappedInput::new(
        &deployment,
        &other,
        verifier(&fresh, SINK).configured_writes,
        &approval,
        &exact,
    )
    .unwrap();
    assert!(matches!(
        input.inspect(&store),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}

#[test]
#[ignore = "requires checked producer and independent loader handoff; saves terminal stock database"]
fn mapped_result_accept_once_and_resolve_after_commit_ack_loss() {
    let path = std::path::PathBuf::from(std::env::var_os("RF_MAPPED_RESULT_DATABASE").unwrap());
    let exact = origin();
    let mut store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let id = admit(&mut store, &exact);
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let writer = scoped_writer(&mut peer, SINK);
    let ordinary = peer.register_worker("ordinary-writer").unwrap();
    let fresh = revalidated();
    let loader = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let mut worker = SelectedWorker::provision(&mut store, &loader, Reply::Value).unwrap();
    let worker_id = worker.incarnation.clone();
    let prepared = worker
        .claim(&mut store, &operation)
        .unwrap()
        .unwrap()
        .deliver_value(&selected_bytes())
        .unwrap();
    let command = prepared.command.clone();
    let expected = prepared.bundle.clone();
    assert_eq!(command.fence.invocation, id);
    assert_eq!(command.fence.worker_incarnation, worker_id);
    assert!(peer.claim(&writer.id, &ordinary, 5_000).unwrap().is_none());
    assert!(resolve(&peer, &loader, &operation).unwrap().is_none());
    assert!(matches!(
        peer.complete_bundle(&command, &expected),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // The transaction commits; deliberately lose its ACK, then close all
    // handles. Only the private passive point read can resolve the ambiguity.
    drop(prepared.accept(&mut store).unwrap());
    drop(store);
    drop(peer);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let (receipt, bundle) = resolve(&reader, &loader, &operation).unwrap().unwrap();
    assert_eq!(receipt.completion, command);
    assert_eq!(bundle, expected);
    assert_eq!(
        reader.lookup(&command.commit).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(reader.lookup_bundle(&command.commit).unwrap(), Some(bundle));
    assert_eq!(
        retained_state(&reader, &id),
        ("accepted".into(), 1, true, 1)
    );
    let outbox: i64 = reader
        .conn
        .query_row("SELECT count(*) FROM outcome_outbox", [], |r| r.get(0))
        .unwrap();
    assert_eq!(outbox, 1);
    assert!(resolve(&reader, &verifier(&fresh, "other-sink"), &operation).is_err());
    assert!(resolve(&reader, &loader, &key("other-operation")).is_err());
    drop(reader);
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    for sql in [
        "UPDATE accepted SET digest = 'wrong'",
        "DELETE FROM accepted",
        "UPDATE write_reservation SET released = 0",
        "UPDATE attempt SET state = 'dispatch'",
        "INSERT OR REPLACE INTO accepted SELECT * FROM accepted",
    ] {
        assert!(
            matches!(
                reopened.conn.execute(sql, []),
                Err(e) if e.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
            ),
            "{sql}"
        );
    }
    assert_eq!(admit(&mut reopened, &exact), id);
    assert!(worker.claim(&mut reopened, &operation).is_err());
    let mut replacement = SelectedWorker::provision(&mut reopened, &loader, Reply::Value).unwrap();
    assert!(replacement.claim(&mut reopened, &operation).is_err());
    assert!(matches!(
        reopened.complete_bundle(&command, &expected),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        resolve(&reopened, &loader, &operation).unwrap().unwrap().0,
        receipt
    );
    assert!(
        reopened
            .claim(&writer.id, &ordinary, 5_000)
            .unwrap()
            .is_some()
    );
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_result_reopen_rejects_changed_receipt_with_exact_catalog() {
    let (_scratch, path, mut store) = tests::fixture("mapped-result-corrupt");
    admit(&mut store, &origin());
    let fresh = revalidated();
    let loader = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let mut worker = SelectedWorker::provision(&mut store, &loader, Reply::Value).unwrap();
    let result = worker
        .claim(&mut store, &operation)
        .unwrap()
        .unwrap()
        .deliver_value(&selected_bytes())
        .unwrap();
    let wrong_bundle = result::bundle(local_preview::NAMESPACE, -1).unwrap();
    result.accept(&mut store).unwrap();
    drop(store);
    let raw = Connection::open(&path).unwrap();
    let sql: String = raw
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name = 'mapped_acceptance_no_update'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    raw.execute_batch("DROP TRIGGER mapped_acceptance_no_update;")
        .unwrap();
    raw.execute(
        "UPDATE accepted SET bundle = ?1, digest = ?2",
        params![
            wrong_bundle.canonical_bytes(),
            wrong_bundle.outcome_digest()
        ],
    )
    .unwrap();
    raw.execute_batch(&sql).unwrap();
    restore::validate_schema(&raw).unwrap();
    drop(raw);
    assert!(matches!(
        SqliteTaskStore::open_read_only(&path),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
}

fn with_command(
    store: &mut SqliteTaskStore,
    proof: &PreparedMappedResult<'_>,
    command: &Completion,
    bundle: &ResultBundle,
) -> Result<Receipt> {
    store.complete_with(
        command,
        Some(bundle),
        None,
        None,
        false,
        None,
        Some(Authority::MappedResult(proof)),
    )
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_result_refuses_substitution_stale_hold_and_preserves_rollback() {
    for held in [false, true] {
        let (_scratch, path, mut store) = tests::fixture("mapped-result-negative");
        let id = admit(&mut store, &origin());
        let fresh = revalidated();
        let loader = verifier(&fresh, SINK);
        let operation = key(OPERATION);
        let mut peer = SqliteTaskStore::open(&path).unwrap();
        let writer = scoped_writer(&mut peer, SINK);
        let other_worker = peer.register_worker("mapped-observer").unwrap();
        let ordinary = peer
            .claim(&writer.id, &other_worker, 5_000)
            .unwrap()
            .unwrap();
        let mut worker = SelectedWorker::provision(&mut store, &loader, Reply::Value).unwrap();
        assert!(worker.claim(&mut store, &operation).unwrap().is_none());
        let ordinary_completion = Completion {
            commit: "ordinary-before-mapped".into(),
            fence: ordinary.fence,
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"ordinary"),
        };
        peer.complete(&ordinary_completion).unwrap();
        let mut worker = SelectedWorker::provision(&mut store, &loader, Reply::Value).unwrap();
        let mut proof = worker
            .claim(&mut store, &operation)
            .unwrap()
            .unwrap()
            .deliver_value(&selected_bytes())
            .unwrap();
        for substitute in [
            Fence {
                worker_incarnation: other_worker.clone(),
                ..proof.command.fence.clone()
            },
            Fence {
                attempt: "other-attempt".into(),
                ..proof.command.fence.clone()
            },
            Fence {
                epoch: 2,
                ..proof.command.fence.clone()
            },
            Fence {
                deployment: Deployment {
                    incarnation: "other-deployment".into(),
                    ..store.deployment().clone()
                },
                ..proof.command.fence.clone()
            },
            ordinary_completion.fence.clone(),
        ] {
            let command = Completion {
                fence: substitute,
                ..proof.command.clone()
            };
            assert!(matches!(
                with_command(&mut peer, &proof, &command, &proof.bundle),
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
        let fake = result::bundle(local_preview::NAMESPACE, -1).unwrap();
        assert!(matches!(
            with_command(&mut peer, &proof, &proof.command, &fake),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        proof.generation += 1;
        assert!(matches!(
            with_command(&mut peer, &proof, &proof.command, &proof.bundle),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        proof.generation -= 1;
        peer.conn
            .execute_batch(
                "CREATE TEMP TRIGGER fail_mapped_finalize BEFORE UPDATE OF state ON main.invocation
                 WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'finalize rollback'); END;",
            )
            .unwrap();
        assert!(matches!(
            with_command(&mut peer, &proof, &proof.command, &proof.bundle),
            Err(CommandError::Sqlite(e))
                if e.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
        ));
        drop(peer);
        let reader = SqliteTaskStore::open_read_only(&path).unwrap();
        assert_eq!(
            retained_state(&reader, &id),
            ("claimed".into(), 1, false, 0)
        );
        assert!(reader.lookup(&proof.command.commit).unwrap().is_none());
        assert!(resolve(&reader, &loader, &operation).unwrap().is_none());
        let mut peer = SqliteTaskStore::open(&path).unwrap();
        peer.conn
            .execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&proof.command.fence.attempt],
            )
            .unwrap();
        if held {
            assert_eq!(peer.recover_expired(&id).unwrap(), Recovery::Held);
        }
        assert!(matches!(
            proof.accept(&mut peer),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(
            retained_state(&peer, &id),
            (if held { "held" } else { "claimed" }.into(), 1, false, 0)
        );
    }
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_result_substituted_selected_bytes_or_lost_value_reply_leave_hold() {
    for replaced in [false, true] {
        let (_scratch, path, mut store) = tests::fixture("mapped-result-unconfirmed");
        let id = admit(&mut store, &origin());
        let fresh = revalidated();
        let loader = verifier(&fresh, SINK);
        let operation = key(OPERATION);
        let mut worker = SelectedWorker::provision(&mut store, &loader, Reply::LoseValue).unwrap();
        let launch = worker.claim(&mut store, &operation).unwrap().unwrap();
        let attempt = launch.claim.0.fence.attempt.clone();
        let selected = selected_bytes();
        let outcome = launch.deliver_value(if replaced {
            br#"{"tag":"text","value":"substituted"}"#
        } else {
            &selected
        });
        if replaced {
            assert!(matches!(
                outcome,
                Err(LaunchError::Refused(CommandError::Rejected(
                    Rejection::Invalid
                )))
            ));
        } else {
            assert!(matches!(
                outcome,
                Err(LaunchError::Unconfirmed(DeliveryLoss::TruncatedReply))
            ));
        }
        drop(outcome);
        assert!(worker.claim(&mut store, &operation).is_err());
        drop(store);
        let mut reopened = SqliteTaskStore::open(&path).unwrap();
        assert!(resolve(&reopened, &loader, &operation).unwrap().is_none());
        reopened
            .conn
            .execute("UPDATE attempt SET deadline = 0 WHERE id = ?1", [attempt])
            .unwrap();
        assert_eq!(reopened.recover_expired(&id).unwrap(), Recovery::Held);
        assert!(resolve(&reopened, &loader, &operation).unwrap().is_none());
        assert_eq!(retained_state(&reopened, &id), ("held".into(), 1, false, 0));
    }
}
