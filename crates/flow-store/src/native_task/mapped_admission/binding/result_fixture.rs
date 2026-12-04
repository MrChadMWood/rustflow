//! The only producer of completion authority is the one-shot fixed child.
use super::*;
use crate::native_task::local_named_attempt::Authority;
use flow_model::result_bundle::ResultBundle;

pub(in crate::native_task) struct PreparedMappedResult<'a> {
    binding: VerifiedMappedBinding<'a>,
    generation: i64,
    command: Completion,
    bundle: ResultBundle,
}

impl<'a> Launch<'a, '_> {
    fn deliver_value(
        self,
        selected: &[u8],
    ) -> std::result::Result<PreparedMappedResult<'a>, LaunchError> {
        let exact = self.binding.verifier.fresh.exact;
        let expected = selected_value(exact, selected).map_err(LaunchError::Refused)?;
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
        let bundle =
            result::bundle(&binding.deployment.namespace, value).map_err(LaunchError::Refused)?;
        let command = result::command(admission.fence, generation, exact, &bundle)
            .map_err(LaunchError::Refused)?;
        Ok(PreparedMappedResult {
            binding,
            generation,
            command,
            bundle,
        })
    }
}

impl PreparedMappedResult<'_> {
    pub(in crate::native_task) fn check(
        &self,
        tx: &Connection,
        command: &Completion,
        bundle: Option<&ResultBundle>,
    ) -> Result<()> {
        if command != &self.command || bundle != Some(&self.bundle) {
            return Err(Rejection::Conflict.into());
        }
        let fence = &command.fence;
        let deployment = &fence.deployment;
        self.binding.check_exact_binding(
            tx,
            deployment,
            &fence.invocation,
            &fence.worker_incarnation,
        )?;
        let history = self
            .matching_history(tx, deployment)?
            .ok_or(Rejection::Stale)?;
        if history.held || history.accepted {
            return Err(Rejection::Stale.into());
        }
        let slot = placement::registered_slot(tx, deployment, self.binding.worker)?;
        placement::check_claim(
            tx,
            &self.binding.invocation,
            None,
            self.binding.worker,
            &slot,
        )?;
        // The shared acceptance path performs the actual live deadline check.
        Ok(())
    }

    fn matching_history(
        &self,
        conn: &Connection,
        deployment: &Deployment,
    ) -> Result<Option<persistent::ClaimHistory>> {
        let binding = &self.binding;
        let history = persistent::validate_join(
            conn,
            deployment,
            &binding.invocation,
            &binding.verifier.configured_writes,
        )?;
        if history.as_ref().is_some_and(|h| {
            h.attempt != self.command.fence.attempt
                || h.worker != self.command.fence.worker_incarnation
                || h.generation != self.generation
        }) {
            return Err(Rejection::Conflict.into());
        }
        Ok(history)
    }

    fn accept(self, store: &mut SqliteTaskStore) -> Result<Receipt> {
        store.complete_with(
            &self.command,
            Some(&self.bundle),
            None,
            None,
            false,
            None,
            Some(Authority::MappedResult(&self)),
        )
    }
}

fn resolve(
    store: &SqliteTaskStore,
    loader: &FixtureVerifier<'_>,
    operation: &StableKey,
) -> Result<Option<(Receipt, ResultBundle)>> {
    // Passive operation-key read; it cannot make a new PreparedMappedResult.
    let tx = store.conn.unchecked_transaction()?;
    let deployment = store.deployment();
    let id = loader.fresh.invocation(deployment, operation);
    let saved: Option<Vec<u8>> = tx
        .query_row(
            "SELECT checked_input FROM mapped_admission WHERE operation = ?1
                AND (namespace,incarnation,run,revision,task) = (?2,?3,?4,?5,?6)",
            params![
                operation.as_str(),
                deployment.namespace,
                deployment.incarnation,
                id.id.run,
                id.id.revision,
                id.id.task
            ],
            |r| r.get(0),
        )
        .optional()?;
    if saved.as_deref() != Some(loader.fresh.exact)
        || loader.configured_writes != loader.fresh.writes
    {
        return Err(Rejection::Conflict.into());
    }
    let history = persistent::validate_join(&tx, deployment, &id, &loader.configured_writes)?;
    let terminal = match history {
        Some(h) if h.accepted => result::terminal(&tx, deployment, &id.id, &h)?,
        _ => None,
    };
    tx.commit()?;
    Ok(terminal)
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
#[ignore = "requires checked producer and independent loader handoff; saves terminal format 75"]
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
