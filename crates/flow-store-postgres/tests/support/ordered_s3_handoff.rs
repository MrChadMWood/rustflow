use super::*;
use flow_model::native_selection::CaptureSelection;
use flow_runtime::{
    capture_inbox::ordered_s3::{
        OrderedCaptureBinding, OrderedCaptureNative, OrderedS3Destination,
    },
    protected_consumption::{DispatchError, DispatchResult},
};

#[path = "ordered_s3_transport.rs"]
mod transport;
use transport::FixtureS3;

const TARGET: &str = "fixture-warehouse";

fn configured_db(input: &str, database: &str, role: &str) -> Config {
    let mut config: Config = std::env::var(input).unwrap().parse().unwrap();
    assert!(
        matches!(config.get_hosts(), [postgres::config::Host::Tcp(host)] if host == "127.0.0.1")
    );
    assert!(matches!(config.get_ports(), [port] if *port != 0));
    assert_eq!(config.get_dbname(), Some(database));
    assert_eq!(config.get_user(), Some(role));
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000");
    config
}

fn connect(config: &Config) -> Client {
    config.connect(NoTls).unwrap()
}

fn read_only(config: &Config) -> Client {
    config
        .clone()
        .options("-c default_transaction_read_only=on -c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

fn check_roles(source: &Config, writer: &Config, observer: &Config) {
    assert_eq!(source.get_ports(), writer.get_ports());
    assert_eq!(source.get_ports(), observer.get_ports());
    let mut src = connect(source);
    let mut dst = connect(writer);
    let mut audit = read_only(observer);
    for (connection, expected) in [
        (&mut src, "ordered_source"),
        (&mut dst, "ordered_writer"),
        (&mut audit, "ordered_observer"),
    ] {
        let row = connection
            .query_one(
                "SELECT current_user::text, rolsuper, rolcreatedb, rolcreaterole, rolreplication,
                     pg_has_role(current_user, 'pg_write_all_data', 'MEMBER')
                 FROM pg_roles WHERE rolname = current_user",
                &[],
            )
            .unwrap();
        assert_eq!(row.get::<_, &str>(0), expected);
        assert!((1..=5).all(|i| !row.get::<_, bool>(i)));
    }
    assert!(
        src.query_one(
            "SELECT NOT has_database_privilege(current_user, 'ordered_destination_db', 'CONNECT')",
            &[],
        )
        .unwrap()
        .get::<_, bool>(0)
    );
    let row = dst
        .query_one(
            "SELECT NOT has_database_privilege(current_user, 'ordered_source_db', 'CONNECT'),
                current_setting('fsync') = 'on' AND current_setting('synchronous_commit') = 'on',
                has_table_privilege('ordered_fixture.effect', 'INSERT'),
                has_table_privilege('ordered_fixture.receipt', 'INSERT'),
                NOT has_table_privilege('ordered_fixture.effect', 'UPDATE, DELETE, TRUNCATE'),
                NOT has_table_privilege('ordered_fixture.receipt', 'UPDATE, DELETE, TRUNCATE'),
                NOT has_table_privilege('ordered_fixture.binding', 'INSERT, UPDATE, DELETE, TRUNCATE')",
            &[],
        )
        .unwrap();
    assert!((0..7).all(|i| row.get::<_, bool>(i)));
    let row = audit
        .query_one(
            "SELECT NOT has_database_privilege(current_user, 'ordered_source_db', 'CONNECT'),
                current_setting('transaction_read_only') = 'on',
                has_table_privilege('ordered_fixture.effect', 'SELECT'),
                has_table_privilege('ordered_fixture.receipt', 'SELECT'),
                NOT has_table_privilege('ordered_fixture.effect', 'INSERT, UPDATE, DELETE, TRUNCATE'),
                NOT has_table_privilege('ordered_fixture.receipt', 'INSERT, UPDATE, DELETE, TRUNCATE'),
                NOT has_table_privilege('ordered_fixture.binding', 'INSERT, UPDATE, DELETE, TRUNCATE'),
                NOT pg_has_role(current_user, 'ordered_writer', 'MEMBER')",
            &[],
        )
        .unwrap();
    assert!((0..8).all(|i| row.get::<_, bool>(i)));
}

struct DestinationObserver {
    scope: ConsumptionScope,
    writes: WriteSet,
    incarnation: String,
    connection: Client,
    lookup_calls: u32,
    verify_calls: u32,
}

fn receipt_digest(
    scope: &ConsumptionScope,
    id: i64,
    operation: &str,
    selection: &str,
    bytes: &[u8],
) -> String {
    blob_digest(
        format!(
            "ordered-s3-fixture/v2\0{}\0{id}\0{operation}\0{selection}\0{}",
            scope.digest(),
            blob_digest(bytes)
        )
        .as_bytes(),
    )
}

impl DestinationObserver {
    fn open(
        config: &Config,
        scope: &ConsumptionScope,
        writes: &WriteSet,
        incarnation: &str,
    ) -> Option<Self> {
        let mut connection = read_only(config);
        let found = connection
            .query_opt(
                "SELECT 1 FROM ordered_fixture.binding WHERE target = $1 AND incarnation = $2",
                &[&TARGET, &incarnation],
            )
            .unwrap();
        found.map(|_| Self {
            scope: scope.clone(),
            writes: writes.clone(),
            incarnation: incarnation.to_owned(),
            connection,
            lookup_calls: 0,
            verify_calls: 0,
        })
    }

    fn read_original(&mut self, operation: &str) -> Option<(Vec<u8>, ConsumptionConfirmation)> {
        let row = self
            .connection
            .query_opt(
                "SELECT e.id, e.body, r.evidence FROM ordered_fixture.effect e
                 JOIN ordered_fixture.receipt r ON e.id = r.effect
                 JOIN ordered_fixture.binding b ON e.incarnation = b.incarnation
                 WHERE e.operation = $1 AND b.target = $2 AND b.incarnation = $3",
                &[&operation, &TARGET, &self.incarnation],
            )
            .ok()??;
        let bytes: Vec<u8> = row.get(1);
        let saved = ConsumptionConfirmation::parse_retained(row.get(2), WS).ok()?;
        (saved.scope() == &self.scope
            && saved.operation() == operation
            && saved.changed_rows() == 1
            && saved.receipt_digest()
                == receipt_digest(
                    &self.scope,
                    row.get(0),
                    operation,
                    saved.selection_digest(),
                    &bytes,
                ))
        .then_some((bytes, saved))
    }

    fn counts(&mut self, operation: &str) -> (i64, i64) {
        let row = self
            .connection
            .query_one(
                "SELECT (SELECT count(*) FROM ordered_fixture.effect WHERE operation = $1),
                        (SELECT count(*) FROM ordered_fixture.receipt r
                         JOIN ordered_fixture.effect e ON e.id = r.effect WHERE e.operation = $1)",
                &[&operation],
            )
            .unwrap();
        (row.get(0), row.get(1))
    }
}

impl DestinationLookup for DestinationObserver {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.lookup_calls += 1;
        if writes != &self.writes {
            return None;
        }
        let (_, saved) = self.read_original(intent.operation())?;
        intent.matches_confirmation(&saved).then_some(saved)
    }

    fn verify_confirmation(
        &mut self,
        confirmation: &ConsumptionConfirmation,
    ) -> Result<(), ArtifactError> {
        self.verify_calls += 1;
        self.read_original(confirmation.operation())
            .filter(|(_, saved)| saved == confirmation)
            .map(|_| ())
            .ok_or(ArtifactError("ORDERED_FIXTURE_RECEIPT_UNCONFIRMED"))
    }
}

struct Destination {
    writer: Client,
    observer: DestinationObserver,
    apply_calls: u32,
    lookup_calls: u32,
    lose_reply: bool,
}

impl Destination {
    fn calls(&self) -> (u32, u32, u32) {
        (
            self.apply_calls,
            self.lookup_calls,
            self.observer.verify_calls,
        )
    }
}

impl DestinationLookup for Destination {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.lookup_calls += 1;
        if self.lose_reply {
            return None;
        }
        self.observer.lookup_original(intent, writes)
    }

    fn verify_confirmation(
        &mut self,
        confirmation: &ConsumptionConfirmation,
    ) -> Result<(), ArtifactError> {
        self.observer.verify_confirmation(confirmation)
    }
}

impl OrderedS3Destination for Destination {
    fn apply_verified_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
        bytes: &[u8],
    ) -> Option<ConsumptionConfirmation> {
        self.apply_calls += 1;
        if selection.scope() != &self.observer.scope || writes != &self.observer.writes {
            return None;
        }
        let mut tx = self.writer.transaction().ok()?;
        // Deliberately append, with no operation-key deduplication to hide a second call.
        let id: i64 = tx
            .query_opt(
                "INSERT INTO ordered_fixture.effect (incarnation, operation, body)
                 SELECT incarnation, $3, $4 FROM ordered_fixture.binding
                 WHERE target = $1 AND incarnation = $2 RETURNING id",
                &[
                    &TARGET,
                    &self.observer.incarnation,
                    &intent.operation(),
                    &bytes,
                ],
            )
            .ok()??
            .get(0);
        let confirmation = ConsumptionConfirmation::for_intent(
            intent,
            &receipt_digest(
                selection.scope(),
                id,
                intent.operation(),
                selection.digest(),
                bytes,
            ),
            1,
        )
        .ok()?;
        if tx
            .execute(
                "INSERT INTO ordered_fixture.receipt VALUES ($1, $2)",
                &[&id, &confirmation.canonical_json()],
            )
            .ok()?
            != 1
        {
            return None;
        }
        tx.commit().ok()?;
        (!self.lose_reply).then_some(confirmation)
    }
}

#[test]
#[ignore = "requires allocated disposable PostgreSQL source/destination databases and local MinIO"]
fn private_ordered_s3_handoff_uses_original_version_and_does_not_redispatch() {
    let source = configured_db(
        "RUSTFLOW_TEST_ORDERED_SOURCE",
        "ordered_source_db",
        "ordered_source",
    );
    let writer = configured_db(
        "RUSTFLOW_TEST_ORDERED_DESTINATION",
        "ordered_destination_db",
        "ordered_writer",
    );
    let observer = configured_db(
        "RUSTFLOW_TEST_ORDERED_OBSERVER",
        "ordered_destination_db",
        "ordered_observer",
    );
    check_roles(&source, &writer, &observer);
    let source_incarnation = std::env::var("RUSTFLOW_TEST_ORDERED_SOURCE_INCARNATION").unwrap();
    let target_incarnation = std::env::var("RUSTFLOW_TEST_ORDERED_TARGET_INCARNATION").unwrap();
    assert_ne!(source_incarnation, target_incarnation);

    let publisher = FixtureS3::configured("PUBLISHER");
    let deadline = || Instant::now() + Duration::from_secs(10);
    let digest = blob_digest(CONTENT);
    let placeholder =
        ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, "placeholder").unwrap();
    let key = placeholder.s3_object().unwrap().key;
    let path = format!("/{BUCKET}/{key}");
    let original = publisher
        .request("PUT", &path, Some(CONTENT), deadline())
        .unwrap()
        .returned_version_id
        .unwrap();
    let artifact = ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, &original).unwrap();

    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: source_incarnation,
    };
    let mut admin = connect(&source);
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut store = PostgresTasks::attach(connect(&source), deployment.clone()).unwrap();
    let worker = store.register_worker("ordered-publisher").unwrap();
    let capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    };
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"binding")),
        asset: "orders".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact.clone()),
            }],
        },
    )
    .unwrap();
    let producer = invocation("capture-original", outputs.digest());
    store
        .submit_capture_batch(&producer, &outputs, "orders", 0)
        .unwrap();
    let fence = store
        .claim(&producer.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    store
        .complete_s3_capture_batch(
            &Completion {
                fence,
                commit: "capture-original".into(),
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            &publisher,
            CONTENT.len() as u64,
            deadline(),
        )
        .unwrap();

    // Same key, same length, different bytes and version. Latest really is the overwrite.
    let newer = b"newer other version";
    assert_eq!(newer.len(), CONTENT.len());
    let latest = publisher
        .request("PUT", &path, Some(newer), deadline())
        .unwrap()
        .returned_version_id
        .unwrap();
    assert_ne!(latest, original);
    let current = publisher.request("GET", &path, None, deadline()).unwrap();
    assert_eq!(
        current.returned_version_id.as_deref(),
        Some(latest.as_str())
    );
    assert_eq!(current.body.into_inner(), newer);
    assert_eq!(publisher.reads(), [(key.clone(), original.clone())]);
    drop(publisher);
    drop(store);

    let reader = FixtureS3::configured("READER");
    reader.assert_put_denied(&format!("/{BUCKET}/reader-write-probe"), deadline());
    let inspector = PostgresTasks::attach(read_only(&source), deployment.clone()).unwrap();
    let retained = inspector.materializations("capture-original").unwrap();
    let [materialization] = retained.as_slice() else {
        panic!("expected the retained singleton capture");
    };
    assert_eq!(materialization.artifact, artifact);
    let inputs = [materialization.id.clone()];
    let mut store = PostgresTasks::attach(connect(&source), deployment.clone()).unwrap();
    let worker = store.register_worker("ordered-consumer").unwrap();
    println!(
        "capture-original retained {}; key {key} original {original} newer {latest}; target {target_incarnation}",
        inputs[0]
    );
    let first = InitialBoundary {
        revision: 1,
        commit: "capture-original",
    };
    let policy = blob_digest(b"policy");
    let readers = BTreeMap::from([(capture.schema, blob_digest(b"reader"))]);
    let writes = WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new(TARGET).unwrap())],
    )
    .unwrap();
    let native = OrderedCaptureNative {
        matches: PostgresTasks::matches_ordered_gated_consumption,
        reserve: PostgresTasks::reserve_ordered_gated_consumption,
    };
    let cases = [("accepted-load", false), ("held-load", true)].map(|(consumer, lose_reply)| {
        let scope =
            ConsumptionScope::new(WS, consumer, TARGET, &target_incarnation, NonZeroU64::MIN)
                .unwrap();
        store
            .bind_ordered_capture_scope(&deployment, &scope, "orders", &policy, first)
            .unwrap();
        (consumer, lose_reply, scope)
    });
    for (consumer, lose_reply, scope) in cases {
        let exact = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer,
            target: TARGET,
            target_incarnation: &target_incarnation,
            generation: NonZeroU64::MIN,
            policy: &policy,
            source: "orders",
            cut: 1,
            after: 0,
            limit: 1,
            readers: &readers,
            exact_inputs: Some(&inputs),
        })
        .unwrap();
        let operation = scope.application_digest(&inputs[0]).unwrap();
        let inv = invocation(consumer, blob_digest(b"unused"));
        let binding = OrderedCaptureBinding {
            deployment: &deployment,
            id: &inv.id,
            definition: &inv.definition,
            scope: &scope,
            exact: &exact,
            boundary: OrderedCaptureBoundary::Initial,
            first,
            writes: &writes,
        };
        assert!(!binding.inspect(&inspector, native.matches).unwrap());
        store
            .submit_ordered_gated_consumption(
                inv.id.clone(),
                inv.definition.clone(),
                &scope,
                &exact,
                OrderedCaptureBoundary::Initial,
                &writes,
            )
            .unwrap();
        assert!(
            DestinationObserver::open(&observer, &scope, &writes, "wrong-incarnation").is_none()
        );
        let open_destination = |lose_reply| Destination {
            writer: connect(&writer),
            observer: DestinationObserver::open(&observer, &scope, &writes, &target_incarnation)
                .expect("destination binding mismatch"),
            apply_calls: 0,
            lookup_calls: 0,
            lose_reply,
        };
        let mut dest = open_destination(lose_reply);
        let gets = reader.reads();
        assert!(binding.inspect(&inspector, native.matches).unwrap());
        assert_eq!(reader.reads(), gets);
        assert_eq!(attempts(&mut admin, &inv.id), 0);
        assert_eq!(dest.observer.counts(&operation), (0, 0));
        let run = |store: &mut PostgresTasks, dest: &mut Destination, budget| {
            binding.run(
                store,
                &native,
                &worker,
                60_000,
                &reader,
                budget,
                deadline(),
                dest,
            )
        };
        let size = CONTENT.len() as u64;
        assert!(matches!(
            run(&mut store, &mut dest, size - 1),
            Err(DispatchError::InputsUnavailable)
        ));
        assert_eq!(dest.calls(), (0, 0, 0));
        assert_eq!(attempts(&mut admin, &inv.id), 0);
        assert_eq!(reader.reads(), gets);
        let result = run(&mut store, &mut dest, size).unwrap();
        assert_eq!(
            reader.reads().strip_prefix(gets.as_slice()).unwrap(),
            [(key.clone(), original.clone())]
        );
        assert_eq!(attempts(&mut admin, &inv.id), 1);
        assert_eq!(dest.calls(), if lose_reply { (1, 1, 0) } else { (1, 0, 1) });
        drop(dest);
        drop(store);
        let reopened = PostgresTasks::attach(read_only(&source), deployment.clone()).unwrap();
        let mut audit =
            DestinationObserver::open(&observer, &scope, &writes, &target_incarnation).unwrap();
        assert_eq!(audit.counts(&operation), (1, 1));
        let (effect, confirmation) = audit.read_original(&operation).unwrap();
        assert_eq!(effect, CONTENT);
        assert_eq!(confirmation.applied(), &inputs);
        println!(
            "{consumer}: one verified destination receipt {} for {operation}",
            confirmation.receipt_digest()
        );
        store = PostgresTasks::attach(connect(&source), deployment.clone()).unwrap();
        let mut dest = open_destination(false);

        let (retained_hold, retained_receipt) = if lose_reply {
            assert_eq!(result, DispatchResult::Uncertain);
            // Fault injection on this disposable fixture only; native recovery creates the hold.
            assert_eq!(admin.execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE (run, revision, task) = ($1, $2, $3)",
                &[&inv.id.run, &inv.id.revision, &inv.id.task],
            ).unwrap(), 1);
            assert_eq!(store.recover_expired(&inv.id).unwrap(), Recovery::Held);
            let hold = store.inspect_hold(&inv.id).unwrap().unwrap();
            // Observe the original receipt after recovery via a read-only destination session.
            let reads = reader.reads();
            assert!(
                matches!(lookup_held(&reopened, &mut audit, &inv.id).unwrap(),
                HeldLookup::Confirmed { held, confirmation: recovered }
                if held.hold == hold && *recovered == confirmation)
            );
            assert_eq!((audit.lookup_calls, audit.verify_calls), (1, 1));
            assert_eq!(reader.reads(), reads);
            let alternate = invocation("held-alternate", inv.definition.clone()).id;
            store
                .submit_ordered_gated_consumption(
                    alternate.clone(),
                    inv.definition.clone(),
                    &scope,
                    &exact,
                    OrderedCaptureBoundary::Initial,
                    &writes,
                )
                .unwrap();
            let alternate_binding = OrderedCaptureBinding {
                id: &alternate,
                boundary: OrderedCaptureBoundary::Initial,
                ..binding
            };
            assert_eq!(
                alternate_binding
                    .run(
                        &mut store,
                        &native,
                        &worker,
                        60_000,
                        &reader,
                        size,
                        deadline(),
                        &mut dest
                    )
                    .unwrap(),
                DispatchResult::NotAdmitted
            );
            assert_eq!(attempts(&mut admin, &alternate), 0);
            assert_eq!(reopened.consumed_input(&scope, &inputs[0]).unwrap(), None);
            println!("{consumer}: fresh passive lookup confirmed original receipt; hold remains");
            (Some(hold), None)
        } else {
            let DispatchResult::Accepted(receipt) = result else {
                panic!("expected native acceptance");
            };
            assert_eq!(receipt.completion.fence.epoch, 1);
            assert_eq!(receipt.completion.outcome, confirmation.outcome_digest());
            assert_eq!(
                reopened
                    .consumed_input(&scope, &inputs[0])
                    .unwrap()
                    .as_deref(),
                Some(receipt.completion.commit.as_str())
            );
            assert_eq!(
                reopened.lookup(&receipt.completion.commit).unwrap(),
                Some((*receipt).clone())
            );
            println!(
                "{consumer}: fresh native session reopened commit {}",
                receipt.completion.commit
            );
            (None, Some(*receipt))
        };

        let unchanged = reader.reads();
        assert!(binding.inspect(&reopened, native.matches).unwrap());
        assert!(binding.inspect(&reopened, native.matches).unwrap());
        assert_eq!(reader.reads(), unchanged);
        assert_eq!(
            run(&mut store, &mut dest, size).unwrap(),
            DispatchResult::NotAdmitted
        );
        assert_eq!(dest.calls(), (0, 0, 0));
        assert_eq!(attempts(&mut admin, &inv.id), 1);
        assert_eq!(reopened.inspect_hold(&inv.id).unwrap(), retained_hold);
        assert_eq!(
            reopened.consumed_input(&scope, &inputs[0]).unwrap(),
            retained_receipt
                .as_ref()
                .map(|r| r.completion.commit.clone())
        );
        if let Some(receipt) = retained_receipt {
            assert_eq!(
                reopened.lookup(&receipt.completion.commit).unwrap(),
                Some(receipt)
            );
        }
        assert_eq!(audit.counts(&operation), (1, 1));
        assert_eq!(
            audit.read_original(&operation),
            Some((effect, confirmation))
        );
        println!("{consumer}: no destination calls or extra attempt on redispatch");
    }
}
