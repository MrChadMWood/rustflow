use super::*;
use flow_model::native_selection::CaptureSelection;
use flow_runtime::{
    capture_inbox::ordered_s3::{
        OrderedCaptureBinding, OrderedCaptureNative, OrderedS3Destination,
    },
    protected_consumption::{DispatchError, DispatchResult},
};
use std::cell::Cell;

struct ConfiguredReader {
    minio: Minio,
    gets: Cell<u32>,
}

impl S3VersionReader for ConfiguredReader {
    type Body = Cursor<Vec<u8>>;

    fn workspace(&self) -> &str {
        WS
    }

    fn bucket(&self) -> &str {
        BUCKET
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        self.gets.set(self.gets.get() + 1);
        self.minio.get_version(key, version, byte_limit, deadline)
    }
}

fn read_only(mut config: Config) -> Client {
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c default_transaction_read_only=on -c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

struct Destination {
    scope: ConsumptionScope,
    writes: WriteSet,
    writer: Client,
    observer: Client,
    apply_calls: u32,
    lookup_calls: u32,
    verify_calls: u32,
    lose_reply: bool,
}

fn receipt_digest(id: i64, operation: &str, bytes: &[u8]) -> String {
    blob_digest(
        format!(
            "ordered-s3-fixture/v1\0{id}\0{operation}\0{}",
            blob_digest(bytes)
        )
        .as_bytes(),
    )
}

impl Destination {
    fn read_original(&mut self, operation: &str) -> Option<(Vec<u8>, ConsumptionConfirmation)> {
        let row = self
            .observer
            .query_opt(
                "SELECT e.id, e.body, r.evidence FROM ordered_fixture_effect e
                 JOIN ordered_fixture_receipt r ON e.id = r.effect WHERE e.operation = $1",
                &[&operation],
            )
            .ok()??;
        let bytes: Vec<u8> = row.get(1);
        let saved = ConsumptionConfirmation::parse_retained(row.get(2), WS).ok()?;
        (saved.scope() == &self.scope
            && saved.operation() == operation
            && saved.changed_rows() == 1
            && saved.receipt_digest() == receipt_digest(row.get(0), operation, &bytes))
        .then_some((bytes, saved))
    }

    fn counts(&mut self, operation: &str) -> (i64, i64) {
        let row = self
            .observer
            .query_one(
                "SELECT (SELECT count(*) FROM ordered_fixture_effect WHERE operation = $1),
                        (SELECT count(*) FROM ordered_fixture_receipt r
                         JOIN ordered_fixture_effect e ON e.id = r.effect WHERE e.operation = $1)",
                &[&operation],
            )
            .unwrap();
        (row.get(0), row.get(1))
    }

    fn calls(&self) -> (u32, u32, u32) {
        (self.apply_calls, self.lookup_calls, self.verify_calls)
    }
}

impl DestinationLookup for Destination {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.lookup_calls += 1;
        if self.lose_reply || writes != &self.writes {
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

impl OrderedS3Destination for Destination {
    fn apply_verified_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
        bytes: &[u8],
    ) -> Option<ConsumptionConfirmation> {
        self.apply_calls += 1;
        assert_eq!(selection.scope(), &self.scope);
        assert_eq!(writes, &self.writes);
        let mut tx = self.writer.transaction().unwrap();
        // Deliberately append, with no operation-key deduplication to hide a second call.
        let id: i64 = tx
            .query_one(
                "INSERT INTO ordered_fixture_effect (operation, body) VALUES ($1, $2) RETURNING id",
                &[&intent.operation(), &bytes],
            )
            .unwrap()
            .get(0);
        let confirmation = ConsumptionConfirmation::for_intent(
            intent,
            &receipt_digest(id, intent.operation(), bytes),
            1,
        )
        .unwrap();
        assert_eq!(
            tx.execute(
                "INSERT INTO ordered_fixture_receipt VALUES ($1, $2)",
                &[&id, &confirmation.canonical_json()],
            )
            .unwrap(),
            1
        );
        tx.commit().unwrap();
        (!self.lose_reply).then_some(confirmation)
    }
}

#[test]
#[ignore = "requires allocated disposable PostgreSQL source/destination databases and local MinIO"]
fn private_ordered_s3_handoff_uses_original_version_and_does_not_redispatch() {
    let minio = Minio {
        endpoint: std::env::var("RUSTFLOW_TEST_MINIO").unwrap(),
        latest_instead: false,
        deny: false,
    };
    assert!(
        minio
            .endpoint
            .strip_prefix("http://127.0.0.1:")
            .is_some_and(|p| p.parse::<u16>().is_ok())
    );
    let source: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse()
        .unwrap();
    let destination: Config = std::env::var("RUSTFLOW_TEST_ORDERED_DESTINATION")
        .expect("set a disposable destination PostgreSQL DSN")
        .parse()
        .unwrap();
    for config in [&source, &destination] {
        assert!(
            matches!(config.get_hosts(), [postgres::config::Host::Tcp(host)] if host == "127.0.0.1")
        );
        assert!(config.get_dbname().is_some());
    }
    assert_ne!(source.get_dbname(), destination.get_dbname());
    let mut destination = destination;
    destination
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000");
    destination.connect(NoTls).unwrap().batch_execute(
        "CREATE TABLE ordered_fixture_effect (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, operation text NOT NULL, body bytea NOT NULL
        );
        CREATE TABLE ordered_fixture_receipt (
            effect bigint PRIMARY KEY REFERENCES ordered_fixture_effect(id), evidence text NOT NULL
        );",
    ).unwrap();

    minio
        .request("PUT", &format!("/{BUCKET}"), Some(b""))
        .unwrap();
    minio.request("PUT", &format!("/{BUCKET}?versioning"), Some(b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>")).unwrap();
    let digest = blob_digest(CONTENT);
    let placeholder =
        ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, "placeholder").unwrap();
    let path = format!("/{BUCKET}/{}", placeholder.s3_object().unwrap().key);
    let original = minio
        .request("PUT", &path, Some(CONTENT))
        .unwrap()
        .returned_version_id
        .unwrap();
    let artifact = ArtifactRef::s3(WS, &digest, CONTENT.len() as u64, BUCKET, &original).unwrap();

    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: "private-ordered-s3".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let worker = store.register_worker("ordered-worker").unwrap();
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
                coverage: Coverage::Materialized(artifact),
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
            &minio,
            CONTENT.len() as u64,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();

    // Same key, same length, different bytes and version. Latest really is the overwrite.
    let newer = b"newer other version";
    assert_eq!(newer.len(), CONTENT.len());
    let latest = minio
        .request("PUT", &path, Some(newer))
        .unwrap()
        .returned_version_id
        .unwrap();
    assert_ne!(latest, original);
    let current = minio.request("GET", &path, None).unwrap();
    assert_eq!(
        current.returned_version_id.as_deref(),
        Some(latest.as_str())
    );
    assert_eq!(current.body.into_inner(), newer);
    let reader = ConfiguredReader {
        minio,
        gets: Cell::new(0),
    };

    let inputs = [store
        .materializations("capture-original")
        .unwrap()
        .remove(0)
        .id];
    let first = InitialBoundary {
        revision: 1,
        commit: "capture-original",
    };
    let policy = blob_digest(b"policy");
    let readers = BTreeMap::from([(capture.schema, blob_digest(b"reader"))]);
    let writes = WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(
            StableKey::new("fixture-warehouse").unwrap(),
        )],
    )
    .unwrap();
    let native = OrderedCaptureNative {
        matches: PostgresTasks::matches_ordered_gated_consumption,
        reserve: PostgresTasks::reserve_ordered_gated_consumption,
    };
    let inspector = PostgresTasks::attach(read_only(source), deployment.clone()).unwrap();

    let cases = [("accepted-load", false), ("held-load", true)].map(|(consumer, lose_reply)| {
        let scope = ConsumptionScope::new(
            WS,
            consumer,
            "fixture-warehouse",
            "disposable",
            NonZeroU64::MIN,
        )
        .unwrap();
        store
            .bind_ordered_capture_scope(&deployment, &scope, "orders", &policy, first)
            .unwrap();
        (consumer, lose_reply, scope)
    });
    for (consumer, lose_reply, scope) in cases {
        let exact = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer,
            target: "fixture-warehouse",
            target_incarnation: "disposable",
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
        let mut dest = Destination {
            scope: scope.clone(),
            writes: writes.clone(),
            writer: destination.connect(NoTls).unwrap(),
            observer: read_only(destination.clone()),
            apply_calls: 0,
            lookup_calls: 0,
            verify_calls: 0,
            lose_reply,
        };
        let gets = reader.gets.get();
        assert!(binding.inspect(&inspector, native.matches).unwrap());
        assert_eq!(reader.gets.get(), gets);
        assert_eq!(attempts(&mut admin, &inv.id), 0);
        assert_eq!(dest.counts(&operation), (0, 0));
        let run = |store: &mut PostgresTasks, dest: &mut Destination, budget| {
            binding.run(
                store,
                &native,
                &worker,
                60_000,
                &reader,
                budget,
                Instant::now() + Duration::from_secs(10),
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
        assert_eq!(reader.gets.get(), gets);
        let result = run(&mut store, &mut dest, size).unwrap();
        assert_eq!(reader.gets.get(), gets + 1);
        assert_eq!(attempts(&mut admin, &inv.id), 1);
        assert_eq!(dest.counts(&operation), (1, 1));
        let (effect, confirmation) = dest.read_original(&operation).unwrap();
        assert_eq!(effect, CONTENT);
        assert_eq!(confirmation.applied(), &inputs);

        if lose_reply {
            assert_eq!(result, DispatchResult::Uncertain);
            assert_eq!(dest.calls(), (1, 1, 0));
            // Fault injection on this disposable fixture only; native recovery creates the hold.
            assert_eq!(admin.execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE (run, revision, task) = ($1, $2, $3)",
                &[&inv.id.run, &inv.id.revision, &inv.id.task],
            ).unwrap(), 1);
            store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
            assert_eq!(store.recover_expired(&inv.id).unwrap(), Recovery::Held);
            let hold = store.inspect_hold(&inv.id).unwrap().unwrap();
            // Observe the original receipt after recovery via a read-only destination session.
            dest.lose_reply = false;
            assert!(
                matches!(lookup_held(&inspector, &mut dest, &inv.id).unwrap(),
                HeldLookup::Confirmed { held, confirmation: recovered }
                if held.hold == hold && *recovered == confirmation)
            );
            assert_eq!(dest.calls(), (1, 2, 1));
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
                        Instant::now() + Duration::from_secs(10),
                        &mut dest
                    )
                    .unwrap(),
                DispatchResult::NotAdmitted
            );
            assert_eq!(attempts(&mut admin, &alternate), 0);
            assert_eq!(store.inspect_hold(&inv.id).unwrap(), Some(hold));
            assert_eq!(inspector.consumed_input(&scope, &inputs[0]).unwrap(), None);
        } else {
            let DispatchResult::Accepted(receipt) = result else {
                panic!("expected native acceptance");
            };
            assert_eq!(receipt.completion.fence.epoch, 1);
            assert_eq!(receipt.completion.outcome, confirmation.outcome_digest());
            assert_eq!(
                inspector
                    .consumed_input(&scope, &inputs[0])
                    .unwrap()
                    .as_deref(),
                Some(receipt.completion.commit.as_str())
            );
            assert_eq!(
                inspector.lookup(&receipt.completion.commit).unwrap(),
                Some(*receipt)
            );
            assert_eq!(dest.calls(), (1, 0, 1));
        }

        let unchanged = (reader.gets.get(), dest.calls());
        assert!(binding.inspect(&inspector, native.matches).unwrap());
        assert!(binding.inspect(&inspector, native.matches).unwrap());
        assert_eq!((reader.gets.get(), dest.calls()), unchanged);
        assert_eq!(
            run(&mut store, &mut dest, size).unwrap(),
            DispatchResult::NotAdmitted
        );
        assert_eq!(dest.calls(), unchanged.1);
        assert_eq!(attempts(&mut admin, &inv.id), 1);
        assert_eq!(dest.counts(&operation), (1, 1));
        assert_eq!(dest.read_original(&operation), Some((effect, confirmation)));
    }
}
