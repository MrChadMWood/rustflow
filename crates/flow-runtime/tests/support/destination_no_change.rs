//! Private R32-J fixture: business rows and the original operation's receipt
//! share a destination transaction, but not RustFlow's database.
use super::*;
use flow_model::native_consumption::ConsumptionReconciliationHistory;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::Deserialize;
use std::path::Path;

const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const CONFIG_REFUSED: Error = Error("MERGE_FIXTURE_CONFIG_REFUSED");
const READER_UNAVAILABLE: Error = Error("MERGE_FIXTURE_READER_UNAVAILABLE");
const NOT_CONFIRMED: Error = Error("MERGE_FIXTURE_UNCONFIRMED");
const READ_RECEIPT: &str = "SELECT confirmation FROM receipts WHERE operation = ?1";
const CONFIG: &str = r#"{"adapter":"rustflow/private-orders-merge/v1","destination_scope":"sha256:14a6c2aa171516105f1f84bb3958301b3c91c246fdb29d7ebae55a0cc39402b4","resource":"warehouse"}"#;

fn target(path: &Path, body: &[u8]) -> Connection {
    let db = Connection::open(path).unwrap();
    db.execute_batch(
        "PRAGMA synchronous=FULL;
         CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL);
         CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL) STRICT;",
    )
    .unwrap();
    db.execute("INSERT INTO orders VALUES (1, ?1)", [body])
        .unwrap();
    db
}

fn body(db: &Connection) -> Vec<u8> {
    db.query_row("SELECT body FROM orders WHERE id = 1", [], |r| r.get(0))
        .unwrap()
}

fn receipt_count(db: &Connection) -> u32 {
    db.query_row("SELECT count(*) FROM receipts", [], |r| r.get(0))
        .unwrap()
}

fn confirmation(intent: &ProtectedConsumptionIntent, changed: u64) -> ConsumptionConfirmation {
    let digest =
        blob_digest(format!("{ADAPTER}\0{}\0{changed}", intent.canonical_json()).as_bytes());
    ConsumptionConfirmation::for_intent(intent, &digest, changed).unwrap()
}

// The trusted fixture reader maps the one exact accepted blob to order 1's
// payload. Equality is evaluated by SQLite, not inferred from an operation ID
// or synthesized from a lost reply.
fn merge_once(
    db: &mut Connection,
    intent: &ProtectedConsumptionIntent,
    payload: &[u8],
) -> rusqlite::Result<ConsumptionConfirmation> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = tx.execute(
        "INSERT INTO orders VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET body = excluded.body
         WHERE orders.body IS NOT excluded.body",
        [payload],
    )?;
    let result = confirmation(intent, changed as u64);
    tx.execute(
        "INSERT INTO receipts VALUES (?1, ?2)",
        params![intent.operation(), result.canonical_json()],
    )?;
    tx.commit()?;
    Ok(result)
}

struct DisconnectedWriter<'a> {
    db: Connection,
    fixture: &'a Fixture,
    intent: &'a ProtectedConsumptionIntent,
    calls: Vec<&'static str>,
}

impl ProtectedDestination for DisconnectedWriter<'_> {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.calls.push("apply");
        if intent != self.intent
            || *writes != self.fixture.writes
            || &ProtectedConsumptionIntent::for_selection(selection, OPERATION).ok()? != intent
        {
            return None;
        }
        let [batch] = selection.batches() else {
            return None;
        };
        let [input] = batch.batch.materializations.as_slice() else {
            return None;
        };
        let payload = self
            .fixture
            .artifacts
            .read_verified(&input.artifact, BYTES, deadline())
            .ok()?;
        let committed = merge_once(&mut self.db, intent, &payload).unwrap();
        assert_eq!(committed.changed_rows(), 0);
        None // Drop the reply after COMMIT.
    }
}

impl DestinationLookup for DisconnectedWriter<'_> {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.calls.push("lookup:disconnected");
        None
    }

    fn verify_confirmation(&mut self, _: &ConsumptionConfirmation) -> Result<(), Error> {
        panic!("a disconnected writer returned evidence")
    }
}

// Enabling example for an installed recovery configuration, not a public
// config parser or dispatcher. The caller cannot use this document to supply
// a database path, an intent, a confirmation, or a choice to reapply.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptSelection {
    adapter: String,
    destination_scope: String,
    resource: String,
}

fn select_receipt_reader<'a>(
    config: &[u8],
    provisioned_path: &Path,
    intent: &'a ProtectedConsumptionIntent,
    writes: &'a WriteSet,
) -> Result<OriginalReader<'a>, Error> {
    if config.len() > 1024 {
        return Err(CONFIG_REFUSED);
    }
    let selection: ReceiptSelection = serde_json::from_slice(config).map_err(|_| CONFIG_REFUSED)?;
    let [WriteScope::Resource(resource)] = writes.scopes() else {
        return Err(CONFIG_REFUSED);
    };
    if selection.adapter != ADAPTER
        || selection.destination_scope != intent.scope_digest()
        || selection.resource != resource.as_str()
        || !intent.scope().is_in_namespace(writes.namespace().as_str())
    {
        return Err(CONFIG_REFUSED);
    }
    OriginalReader::open(provisioned_path, intent, writes)
}

// The path and complete pins are provisioned by the private fixture, not by
// the recovery caller. The reopened handle cannot apply or repair target data.
struct OriginalReader<'a> {
    db: Connection,
    intent: &'a ProtectedConsumptionIntent,
    writes: &'a WriteSet,
}

impl<'a> OriginalReader<'a> {
    fn open(
        path: &Path,
        intent: &'a ProtectedConsumptionIntent,
        writes: &'a WriteSet,
    ) -> Result<Self, Error> {
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| READER_UNAVAILABLE)?;
        // Refuse an incompatible database, including an append-only inbox.
        // Schema is only a compatibility check, not authority to trust a file.
        db.prepare(READ_RECEIPT).map_err(|_| READER_UNAVAILABLE)?;
        Ok(Self { db, intent, writes })
    }

    fn read(&self) -> Option<ConsumptionConfirmation> {
        let raw: String = self
            .db
            .query_row(READ_RECEIPT, [self.intent.operation()], |r| r.get(0))
            .optional()
            .ok()??;
        let recorded =
            ConsumptionConfirmation::parse_retained(&raw, self.writes.namespace().as_str()).ok()?;
        (self.intent.matches_confirmation(&recorded)
            && recorded == confirmation(self.intent, recorded.changed_rows()))
        .then_some(recorded)
    }
}

impl DestinationLookup for OriginalReader<'_> {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        (intent == self.intent && writes == self.writes)
            .then(|| self.read())
            .flatten()
    }

    fn verify_confirmation(&mut self, candidate: &ConsumptionConfirmation) -> Result<(), Error> {
        (self.read().as_ref() == Some(candidate))
            .then_some(())
            .ok_or(NOT_CONFIRMED)
    }
}

impl DestinationReconciliation for OriginalReader<'_> {
    fn verify_final_outcome(&mut self, request: &ReconcileConsumption) -> Result<(), Error> {
        if &request.held.intent != self.intent || &request.held.hold.writes != self.writes {
            return Err(NOT_CONFIRMED);
        }
        // This fixture runs synchronously, with no queued writes; the only
        // writer has been closed before recovery.
        self.verify_confirmation(&request.confirmation)
    }
}

#[test]
fn first_noop_merge_survives_reply_loss_and_reconciles_after_restart() {
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let selected = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selected, OPERATION).unwrap();
    let reader_for =
        |path: &Path| select_receipt_reader(CONFIG.as_bytes(), path, &intent, &fixture.writes);
    let path = fixture.root.join("orders.sqlite");
    let db = target(&path, BATCH); // Target matches before any load has run.
    assert_eq!(receipt_count(&db), 0);
    let mut writer = DisconnectedWriter {
        db,
        fixture: &fixture,
        intent: &intent,
        calls: vec![],
    };
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut writer, &load, LEASE)
            .unwrap(),
        DispatchResult::Uncertain
    );
    assert_eq!(writer.calls, ["apply", "lookup:disconnected"]);
    drop(writer);
    assert_eq!(store.cancel(&load).unwrap(), Cancellation::HeldForRecovery);
    drop(store);

    let mut store = fixture.reopen();
    let hold = store.inspect_hold(&load).unwrap().unwrap();
    // Even with matching target data, neither absence nor an unrelated
    // receipt under the same operation key may resolve the native hold.
    let other = fixture.root.join("wrong-evidence.sqlite");
    let other_db = target(&other, BATCH);
    let mut reader = reader_for(&other).unwrap();
    let assert_held = |store: &SqliteTaskStore| {
        assert_eq!(store.inspect_hold(&load).unwrap().as_ref(), Some(&hold));
        assert_eq!(
            store
                .consumed_input(intent.scope(), &fixture.exact[0])
                .unwrap(),
            None
        );
        assert_eq!(
            store.lookup_consumption_reconciliation(&load).unwrap(),
            None
        );
        assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
    };
    let assert_unresolved = |reader: &mut OriginalReader<'_>| {
        let HeldLookup::Unresolved(retained) = lookup_held(&store, reader, &load).unwrap() else {
            panic!("unrelated evidence resolved an original operation");
        };
        assert_eq!(retained.hold, hold);
        assert_eq!(retained.intent, intent);
        assert_held(&store);
    };
    assert_unresolved(&mut reader);
    let alternate_selection = store
        .plan_capture_inputs(&CaptureSelectionRequest {
            target_incarnation: "warehouse-other",
            ..fixture.request()
        })
        .unwrap();
    let foreign =
        ProtectedConsumptionIntent::for_selection(&alternate_selection, OPERATION).unwrap();
    other_db
        .execute(
            "INSERT INTO receipts VALUES (?1, ?2)",
            params![OPERATION, confirmation(&foreign, 0).canonical_json()],
        )
        .unwrap();
    assert_unresolved(&mut reader);

    let declaration = protected_admission(&selected, OPERATION, fixture.writes.clone()).unwrap();
    assert!(
        store
            .claim_protected(&load, &fixture.worker, LEASE, &declaration)
            .unwrap()
            .is_none()
    );
    // Recovery is by receipt, not by reconstructing or applying the batch.
    fs::remove_file(
        fixture
            .root
            .join(WS)
            .join(fixture.artifact.local_blob_name().unwrap()),
    )
    .unwrap();
    let mut reader = reader_for(&path).unwrap();
    assert!(
        reader
            .lookup_original(&intent, &writes("different-target"))
            .is_none()
    );
    let HeldLookup::Confirmed {
        held,
        confirmation: saved,
    } = lookup_held(&store, &mut reader, &load).unwrap()
    else {
        panic!("lost reply must resolve to the original durable receipt");
    };
    assert_eq!(saved.applied(), fixture.exact);
    assert_eq!(saved.changed_rows(), 0);
    assert_eq!(body(&reader.db), BATCH);
    assert_eq!(receipt_count(&reader.db), 1);
    assert_held(&store); // Observation is not acceptance.

    let key = |s| StableKey::new(s).unwrap();
    let request = ReconcileConsumption {
        authority: store.deployment().clone(),
        actor: key("fixture-operator"),
        reason: key("original-merge-receipt"),
        commit: key("reconciled-no-change"),
        held: *held,
        confirmation: *saved,
    };
    let forged = ReconcileConsumption {
        confirmation: confirmation(&intent, 1),
        ..request.clone()
    };
    assert!(intent.matches_confirmation(&forged.confirmation));
    assert!(reconcile_held(&mut store, &mut reader, &forged, |r| r == &forged).is_err());
    assert_held(&store);

    let accepted = reconcile_held(&mut store, &mut reader, &request, |r| r == &request).unwrap();
    drop(reader);
    drop(store);
    let mut store = fixture.reopen();
    let mut reader = reader_for(&path).unwrap();
    let completion = &accepted.receipt.completion;
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(completion.outcome, request.confirmation.outcome_digest());
    assert_eq!(completion.fence.invocation, load);
    assert_eq!(completion.fence.attempt, hold.summary.attempt);
    assert_eq!(store.inspect_hold(&load).unwrap(), None);
    assert_eq!(
        store.lookup(&completion.commit).unwrap(),
        Some(accepted.receipt.clone())
    );
    assert_eq!(
        store
            .consumed_input(intent.scope(), &fixture.exact[0])
            .unwrap()
            .as_deref(),
        Some(completion.commit.as_str())
    );
    assert!(
        store
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reconcile_held(&mut store, &mut reader, &request, |_| panic!(
            "exact audit replay must not reauthorize"
        ))
        .unwrap(),
        accepted
    );
    assert_eq!(
        reader.lookup_original(&intent, &fixture.writes),
        Some(request.confirmation)
    );
    assert_eq!(receipt_count(&reader.db), 1);
    assert_eq!(body(&reader.db), BATCH);
    eprintln!(
        "configured={CONFIG} operation={} changed_rows=0 applied={:?} \
         destination_receipts=1 reconciled={} output_materializations=0",
        intent.operation(),
        intent.inputs(),
        completion.commit,
    );
}

#[test]
fn receipt_selection_refuses_bad_configuration_and_append_only_inbox() {
    use flow_store::destination_inbox::Inbox;

    let (fixture, store) = Fixture::new();
    let selected = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selected, OPERATION).unwrap();
    let config: serde_json::Value = serde_json::from_str(CONFIG).unwrap();
    let missing = fixture.root.join("never-created.sqlite");
    let select_error = |raw: &[u8], path: &Path| {
        select_receipt_reader(raw, path, &intent, &fixture.writes)
            .err()
            .expect("no reader may be returned")
    };
    for (field, value) in [
        ("adapter", "rustflow/destination-inbox/receipt/v1"),
        ("destination_scope", &blob_digest(b"other target")),
        ("resource", "other-resource"),
        ("path", "untrusted.sqlite"),
        ("operation", OPERATION),
        ("mode", "apply"),
    ] {
        let mut refused = config.clone();
        refused[field] = value.into();
        assert_eq!(
            select_error(refused.to_string().as_bytes(), &missing),
            CONFIG_REFUSED,
            "{field}",
        );
    }
    let duplicate = CONFIG.replacen('{', &format!(r#"{{"adapter":"{ADAPTER}","#), 1);
    for raw in [duplicate.as_bytes(), b"{}", b"{", &[b' '; 1025]] {
        assert_eq!(select_error(raw, &missing), CONFIG_REFUSED);
    }
    // A correct config reaches a distinct open/compatibility check. No
    // database is created or silently retried via the inbox code.
    assert_eq!(
        select_error(CONFIG.as_bytes(), &missing),
        READER_UNAVAILABLE
    );
    assert!(!missing.exists());
    let inbox_path = fixture.root.join("append-only.sqlite");
    let inbox = Inbox::initialize(&inbox_path, &intent.scope_digest(), &fixture.writes).unwrap();
    assert_eq!(
        select_error(CONFIG.as_bytes(), &inbox_path),
        READER_UNAVAILABLE
    );
    assert!(inbox.lookup(&intent).unwrap().is_none());
    eprintln!(
        "refused before open: inbox adapter, wrong scope/resource, path/operation/mode \
         override, duplicate/missing/malformed/oversized config; valid config with \
         absent file or append-only inbox: reader unavailable; no inbox receipt"
    );
}

#[test]
fn changed_merge_rolls_back_without_receipt_and_lookup_retains_original_count() {
    let (fixture, store) = Fixture::new();
    let selected = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selected, OPERATION).unwrap();
    let path = fixture.root.join("orders.sqlite");
    let mut db = target(&path, b"old body");
    db.execute_batch(
        "CREATE TEMP TRIGGER fail_receipt BEFORE INSERT ON receipts
         BEGIN SELECT RAISE(ABORT, 'receipt fault'); END;",
    )
    .unwrap();
    assert_eq!(
        merge_once(&mut db, &intent, BATCH)
            .unwrap_err()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
    assert_eq!(body(&db), b"old body");
    assert_eq!(receipt_count(&db), 0);
    db.execute_batch("DROP TRIGGER fail_receipt;").unwrap();
    let accepted = merge_once(&mut db, &intent, BATCH).unwrap();
    assert_eq!(accepted.changed_rows(), 1);
    drop(db);

    let mut reader =
        select_receipt_reader(CONFIG.as_bytes(), &path, &intent, &fixture.writes).unwrap();
    assert_eq!(body(&reader.db), BATCH);
    // The target now matches, but replay returns the original one-row count
    // rather than reevaluating the merge and reporting a zero.
    assert_eq!(
        reader.lookup_original(&intent, &fixture.writes),
        Some(accepted)
    );
    assert_eq!(receipt_count(&reader.db), 1);
}
