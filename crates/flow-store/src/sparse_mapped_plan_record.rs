//! Private fresh-workspace candidate. No stock storage decoding or dispatch.
use super::record_text as text;
use super::*;
use ports::{Evidence, Requirements, pins::SubmissionPins};

pub(in crate::workspace) const OPERATION: &str = "attach_test_workflow_mapped_selection";
const FACT: &str = "TEST_WORKFLOW_MAPPED_SELECTION_V1";
const CONTRACT: &str = "rustflow/test-mapped-selection/civil-day-region-rename/v1";
const EVIDENCE_SCOPE: &str = "ONLY_SELECTED_WORKFLOW_PRODUCER_ASSIGNMENT_V1";
pub(in crate::workspace) const FIELDS: &[&str] = &[
    "selection",
    "selection_id",
    "intent_id",
    "request_digest",
    "incarnation",
    "owner_generation",
    "committed_sequence",
];

#[derive(serde::Serialize)]
struct SelectionScope<'a> {
    workflow: &'a str,
    child: &'a str,
    binding: &'a str,
    materialization: &'a str,
}

impl<'a> SelectionScope<'a> {
    fn parse(value: &'a Value) -> Result<Self, Error> {
        exact_fields(
            value.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &["workflow", "child", "binding", "materialization"],
        )?;
        let scope = Self {
            workflow: text(&value["workflow"])?,
            child: text(&value["child"])?,
            binding: text(&value["binding"])?,
            materialization: text(&value["materialization"])?,
        };
        scope.validate()?;
        Ok(scope)
    }

    fn validate(&self) -> Result<(), Error> {
        valid_intent(self.workflow)?;
        valid_intent(self.child)?;
        flow_model::asset::content_ref(self.binding, "asset_binding")?;
        flow_model::asset::content_ref(self.materialization, "materialization")
    }
}

impl SparsePolicy {
    fn parse(value: &Value, limits: flow_model::Limits) -> Result<Self, Error> {
        exact_fields(
            value.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &[
                "intermediate_space",
                "static_rename",
                "window_time_axis",
                "windows",
                "x_anchors",
                "y_anchors",
            ],
        )?;
        let anchors = |field: &str| {
            let raw = value[field]
                .as_array()
                .filter(|raw| (1..=2).contains(&raw.len()))
                .ok_or(Error("MAPPED_RECORD_UNSUPPORTED"))?;
            raw.iter()
                .map(|raw| PartitionSelection::parse(raw, limits))
                .collect::<Result<Vec<_>, Error>>()
        };
        let windows = [(259200, 259200), (345600, 342000)];
        if value["windows"] != object!(windows) {
            return Err(Error("MAPPED_RECORD_UNSUPPORTED"));
        }
        Ok(Self {
            intermediate_space: text(&value["intermediate_space"])?.into(),
            static_rename: text(&value["static_rename"])?.into(),
            window_time_axis: text(&value["window_time_axis"])?.into(),
            windows,
            x_anchors: anchors("x_anchors")?,
            y_anchors: anchors("y_anchors")?,
        })
    }
}

fn enabled(header: &Value) -> Result<(), Error> {
    if header["record_contracts"] != crate::storage_format::test_mapped_selection_manifest()? {
        return Err(Error("MAPPED_RECORD_UNSUPPORTED"));
    }
    Ok(())
}

fn intent_id(child: &str) -> String {
    let digest = identity::blob_digest(format!("{OPERATION}\0{child}").as_bytes());
    format!("command:r128:{}", &digest[7..39])
}

fn digest(value: &Value, p: &OperationalProfile) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(value, p)?))
}

fn request(scope: &Value, policy: &Value, p: &OperationalProfile) -> Result<String, Error> {
    digest(
        &object!({"contract":CONTRACT,"scope":scope,"policy":policy}),
        p,
    )
}

fn with_selection<T>(
    reader: &MappingCut<'_>,
    scope: &SelectionScope<'_>,
    policy: &SparsePolicy,
    consume: impl FnOnce(
        &ports::PortPlan<'_>,
        &WorkflowInitialView,
        PortCut<'_>,
        Value,
    ) -> Result<T, Error>,
) -> Result<T, Error> {
    Sparse::with_policy_plan(
        reader,
        scope.workflow,
        scope.binding,
        policy,
        SparseEvidence::SelectedChild(scope.materialization),
        |plan, initial, cut| {
            if initial["task_commands"]["down"] != scope.child {
                return Err(Error("MAPPED_RECORD_CHILD_MISMATCH"));
            }
            let producer = text(&initial["task_commands"]["up"])?;
            let completion = reader.completion(producer)?;
            let pins = SubmissionPins::prepare(plan, reader.p.limits)?;
            let pins_value = json::parse(pins.canonical_bytes(), reader.p.limits)?;
            let selection = object!({
                "contract":CONTRACT,
                "workspace":cut.namespace,
                "incarnation":reader.owner.incarnation,
                "evidence_sequence":cut.sequence.to_string(),
                "scope":scope,
                "workflow_intention_sequence":initial["committed_sequence"],
                "plan":initial["records"]["plan"]["record_id"],
                "run":initial["records"]["run"]["record_id"],
                "definition":initial["construction"]["definition"]["record_id"],
                "producer":producer,
                "producer_commit_sequence":completion["committed_sequence"],
                "producer_assignment":initial["command"]["arguments"]["task_partitions"]["up"],
                "evidence_scope":EVIDENCE_SCOPE,
                "policy":policy,
                "pins_digest":pins.digest(),
                "pins":pins_value,
            });
            consume(plan, initial, cut, selection)
        },
    )
}

// The fact is found by the exact reserved child, not by a caller's policy or
// arbitrary sequence. The subordinate intent is separate from task admission.
fn envelope(
    c: &Connection,
    p: &OperationalProfile,
    child: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    let intent = intent_id(child);
    let (count, sequence): (i64, Option<i64>) = c
        .query_row(
            "SELECT count(*),max(sequence) FROM (
             SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3 LIMIT 2
         )",
            params![child, FACT, cut],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    let intent_sequence: Option<i64> = c.query_row(
        "SELECT committed_sequence FROM intents WHERE intent_id=?1 AND operation=?2 AND committed_sequence<=?3",
        params![intent, OPERATION, cut],
        |r| r.get(0),
    ).optional().map_err(db_error)?;
    if count == 0 && intent_sequence.is_none() {
        return Ok(None);
    }
    let sequence = sequence
        .filter(|_| count == 1 && sequence == intent_sequence)
        .ok_or(Error("CORRUPT_STORE"))?;
    let body = file_outputs::read_fact(c, p, sequence, FACT, child)?;
    let selection = &body["selection"];
    exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, FIELDS)?;
    if body["intent_id"] != intent
        || !exact_sequence(body.get("committed_sequence"), sequence)
        || !exact_sequence(selection.get("evidence_sequence"), sequence - 1)
        || selection["scope"]["child"] != child
        || selection["incarnation"] != body["incarnation"]
        || selection["contract"] != CONTRACT
        || body["selection_id"] != digest(selection, p)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let persisted_incarnation: String = c
        .query_row(
            "SELECT incarnation FROM intents WHERE intent_id=?1",
            [&intent],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let request = request(&selection["scope"], &selection["policy"], p)?;
    if body["incarnation"] != persisted_incarnation
        || body["request_digest"] != request
        || lookup_registration_receipt(c, &intent, Ok(request), OPERATION, sequence, p)? != body
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(body))
}

fn resolve<T>(
    context: ContextInspection<'_>,
    workflow: &str,
    body: &Value,
    consume: impl FnOnce(&WorkflowInitialView, RetainedMappedInputs<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    let selection = &body["selection"];
    let scope = SelectionScope::parse(&selection["scope"])?;
    if scope.workflow != workflow {
        return Err(Error("MAPPED_RECORD_CHILD_MISMATCH"));
    }
    let at = positive_sequence(&selection["evidence_sequence"])?;
    let reader = MappingCut::new(ContextInspection { cut: at, ..context })?;
    if selection["workspace"] != reader.workspace
        || selection["incarnation"] != reader.owner.incarnation
    {
        return Err(Error("MAPPED_RECORD_CUT_UNAVAILABLE"));
    }
    let policy = SparsePolicy::parse(&selection["policy"], reader.p.limits)?;
    with_selection(&reader, &scope, &policy, |plan, initial, cut, fresh| {
        if &fresh != selection {
            return Err(Error("MAPPED_RECORD_CONTENT_MISMATCH"));
        }
        let pins = canonical(&selection["pins"], reader.p)?;
        consume(
            initial,
            RetainedMappedInputs::verify(plan, cut, &pins, reader.p.limits)?,
        )
    })
}

impl Store<'_> {
    /// The private fixture controller selects the policy using the real Store
    /// owner. Neither lookup selectors nor worker arguments reach this entry.
    fn issue_mapped_attachment(
        &mut self,
        expected: &OwnerStamp,
        scope: &SelectionScope<'_>,
        policy: &SparsePolicy,
    ) -> Result<Value, Error> {
        self._owner.verify(&self.root)?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let p = self.profile;
        let header = header(&self.root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        enabled(&header)?;
        scope.validate()?;
        let policy_value = object!(policy);
        SparsePolicy::parse(&policy_value, p.limits)?;
        let request = request(&object!(scope), &policy_value, p)?;
        let intent = intent_id(scope.child);
        // Under the exclusive owner, the no-write reissue path has no need to
        // checkpoint WAL. The authoritative history lookup is inside the tx.
        let used: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                [&intent],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if !used {
            admit_write(&self.root, &self.connection, p)?;
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let op = read_operation::Operation::begin_at_root(
            &tx,
            p,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self._owner.verify(&self.root)?;
            check_header(&tx, &header, p)?;
            if stamp(&tx)? != *expected {
                return Err(Error("STALE_OWNER"));
            }
            let prior = publication::cut(&tx)?;
            let context = ContextInspection {
                connection: &tx,
                _root: &self.root,
                profile: p,
                cut: prior,
                header: &header,
            };
            if let Some(existing) = envelope(&tx, p, scope.child, prior)? {
                if existing["request_digest"] != request {
                    return Err(Error("MAPPED_RECORD_SELECTION_CONFLICT"));
                }
                resolve(context, scope.workflow, &existing, |_, _| Ok(()))?;
                return Ok((existing, false));
            }
            if lookup(&tx, &intent, &request, p)?.is_some() || used {
                return Err(Error("INTENT_COLLISION"));
            }
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM workflows w JOIN workflow_tasks t ON w.command_id=t.workflow_id
                    WHERE w.command_id=?1 AND w.terminal_sequence IS NULL AND t.command_id=?2 AND t.task_path='down')
                 AND NOT EXISTS(SELECT 1 FROM facts WHERE entity_id=?2
                    AND kind IN ('TASK_ADMITTED','TASK_COMPLETED',?3,?4,'EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1'))
                 AND NOT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?2)
                 AND NOT EXISTS(SELECT 1 FROM task_completions WHERE command_id=?2)
                 AND NOT EXISTS(SELECT 1 FROM intents WHERE intent_id=?2)",
                params![scope.workflow, scope.child, workflow_cancellations::KIND, workflow_branches::SKIPPED],
                |r| r.get::<_, bool>(0),
            ).map_err(db_error)? {
                return Err(Error("MAPPED_RECORD_CHILD_UNAVAILABLE"));
            }
            let reader = MappingCut::new(context)?;
            let selection = with_selection(&reader, scope, policy, |_, _, _, data| Ok(data))?;
            let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            let body = object!({
                "selection_id":digest(&selection, p)?,
                "selection":selection,
                "intent_id":intent,
                "request_digest":request,
                "incarnation":expected.incarnation,
                "owner_generation":expected.generation.to_string(),
                "committed_sequence":next.to_string(),
            });
            let mut state = state(&tx)?;
            state["last_sequence"] = next.to_string().into();
            let fact_bytes = identity::CanonicalValue::new(&body, write_limits(p)?)?;
            let receipt = prepare_receipt(
                &tx,
                Intent {
                    id: &intent,
                    operation: OPERATION,
                    request_digest: &request,
                },
                &expected.incarnation,
                next,
                &body,
                p,
            )?;
            let projection_bytes = identity::CanonicalValue::new(&state, write_limits(p)?)?;
            if fact_bytes.as_bytes().len() + receipt.bytes.len() + projection_bytes.as_bytes().len()
                > p.limit("transaction_batch_bytes")?
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            fact_prepared(&tx, next, expected, scope.child, FACT, &fact_bytes)?;
            receipt.write(&tx)?;
            if tx.execute(
                "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1 AND last_sequence=?2 AND generation=?3 AND incarnation=?4",
                params![next, prior, expected.generation, expected.incarnation],
            ).map_err(db_error)? != 1 {
                return Err(Error("STALE_OWNER"));
            }
            projection_prepared(&tx, "workspace", next, &projection_bytes)?;
            self._owner.verify(&self.root)?;
            read_operation::commit_handoff(&tx)?;
            Ok((body, true))
        })();
        let (body, written) = op.finish(&tx, result)?;
        if written {
            tx.commit().map_err(db_error)?;
            self.root.validate_database_files()?;
        }
        Ok(body)
    }
}

impl Snapshot<'_> {
    fn read_mapped_attachment<T>(
        &self,
        workflow: &str,
        child: &str,
        expected_id: &str,
        consume: impl FnOnce(&WorkflowInitialView, RetainedMappedInputs<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        enabled(&self.header)?;
        if self.restored {
            return Err(Error("MAPPED_RECORD_CUT_UNAVAILABLE"));
        }
        valid_intent(workflow)?;
        valid_intent(child)?;
        self.asset_reader_live()?;
        let op = self.read_operation()?;
        let result = (|| {
            let tx = self.connection.unchecked_transaction().map_err(db_error)?;
            let body = envelope(&tx, self.profile, child, self.cut)?
                .ok_or(Error("MAPPED_RECORD_NOT_FOUND"))?;
            if body["selection_id"] != expected_id {
                return Err(Error("MAPPED_RECORD_ID_MISMATCH"));
            }
            let result = resolve(self.context_inspection(), workflow, &body, consume)?;
            self.asset_reader_live()?;
            tx.commit().map_err(db_error)?;
            Ok(result)
        })();
        op.finish(&self.connection, result)
    }
}

pub(in crate::workspace::dependency_tests) fn initialize_fixture(
    path: &Path,
    p: &OperationalProfile,
) -> Result<Value, Error> {
    let mut initializer = Initializer::prepare_contracts(
        path,
        &event("command", 1),
        p,
        Some(crate::storage_format::test_mapped_selection_manifest()?),
    )?;
    initializer.commit()?;
    initializer.finish()
}

#[test]
fn sparse_port_planner_reopens_durable_mapped_attachment() {
    exercise(PartitionPlannerFixture::SparseRecordAuthority { durable: true });
}

#[test]
fn sparse_port_planner_prepares_mapped_attachment_with_fenced_predecessor() {
    exercise(PartitionPlannerFixture::SparseRecordAuthority { durable: false });
}

#[test]
fn sparse_port_planner_mapped_attachment_admits_only_the_exact_candidate_manifest() {
    use crate::storage_format::{self, OUTPUT_SCHEMA_CHECKS, TEST_WORKFLOW_MAPPED_SELECTION};

    let candidate = storage_format::test_mapped_selection_manifest().unwrap();
    storage_format::validate_manifest(&candidate).unwrap();
    for wrong in [object!(2), object!("1"), Value::Null] {
        let mut changed = candidate.clone();
        changed["required_contracts"][TEST_WORKFLOW_MAPPED_SELECTION] = wrong;
        assert_eq!(
            storage_format::validate_manifest(&changed),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    let mut combined = candidate;
    combined["required_contracts"][OUTPUT_SCHEMA_CHECKS] = object!(1);
    assert_eq!(
        storage_format::validate_manifest(&combined),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
    let mut stock = storage_format::manifest().unwrap();
    stock["optional_contracts"][TEST_WORKFLOW_MAPPED_SELECTION] = object!(1);
    storage_format::validate_manifest(&stock).unwrap();
    assert_eq!(
        enabled(&object!({"record_contracts":stock})),
        Err(Error("MAPPED_RECORD_UNSUPPORTED"))
    );
}

#[test]
fn sparse_port_planner_mapped_attachment_refuses_stock_workspace() {
    let profile = flow_model::profile::parse(TASK_CANDIDATE_PROFILE, true).unwrap();
    let scratch = Scratch::new("mapped-attachment-stock");
    let path = scratch.path().join("workspace");
    initialize(&path, &event("command", 1), &profile).unwrap();
    let mut store = Store::open(&path, &profile).unwrap();
    let before = cancellation_controls::image(&store.connection);
    let owner = store.stamp();
    let scope = SelectionScope {
        workflow: "",
        child: "",
        binding: "",
        materialization: "",
    };
    let policy = SparsePolicy {
        intermediate_space: String::new(),
        static_rename: String::new(),
        window_time_axis: String::new(),
        windows: [(259200, 259200), (345600, 342000)],
        x_anchors: vec![],
        y_anchors: vec![],
    };
    assert_eq!(
        store.issue_mapped_attachment(&owner, &scope, &policy),
        Err(Error("MAPPED_RECORD_UNSUPPORTED"))
    );
    assert_eq!(cancellation_controls::image(&store.connection), before);
    drop(store);
    let bytes = |name| fs::read(path.join(name)).unwrap();
    let before = ["format.json", "init-request.json", "metadata.sqlite"].map(bytes);
    assert_eq!(
        initialize_fixture(&path, &profile),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(
        ["format.json", "init-request.json", "metadata.sqlite"].map(bytes),
        before
    );
    let reader = Snapshot::open(&path, &profile).unwrap();
    assert_eq!(
        reader.read_mapped_attachment("", "", "", |_, _| panic!("stock reader")),
        Err::<(), _>(Error("MAPPED_RECORD_UNSUPPORTED"))
    );
}

impl Sparse {
    pub(in super::super) fn check_record_authority(
        &self,
        mut store: Store<'_>,
        path: &Path,
        workflow: &str,
        completed: &Value,
        binding: &str,
        durable: bool,
    ) {
        let profile = store.profile;
        let owner = store.stamp();
        let command = text(&completed["command"]["command_id"]).unwrap();
        let open = || Snapshot::open(path, profile).unwrap();
        let child = {
            let snapshot = open();
            let operation = snapshot.read_operation().unwrap();
            let result = workflows::initial(&snapshot.connection, profile, workflow);
            let initial = operation
                .finish(&snapshot.connection, result)
                .unwrap()
                .unwrap();
            text(&initial["task_commands"]["down"]).unwrap().to_owned()
        };
        let old = open();
        let registered = store
            .record_asset_materialization(
                &owner,
                &event("command", 314),
                binding,
                command,
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        let materialization = text(&registered["record"]["record_id"]).unwrap();
        let scope = SelectionScope {
            workflow,
            child: &child,
            binding,
            materialization,
        };
        let original = self
            .policy(FixtureSelection::Original, profile.limits)
            .unwrap();
        let renamed = self
            .policy(FixtureSelection::OtherRename, profile.limits)
            .unwrap();
        let mut reordered = original.clone();
        reordered.x_anchors.reverse();
        let preview = |reader: &Snapshot<'_>, policy| {
            let operation = reader.read_operation()?;
            let result = (|| {
                let tx = reader
                    .connection
                    .unchecked_transaction()
                    .map_err(db_error)?;
                let view = MappingCut::new(reader.context_inspection())?;
                let data = with_selection(&view, &scope, policy, |_, _, _, data| Ok(data))?;
                tx.commit().map_err(db_error)?;
                Ok(data)
            })();
            operation.finish(&reader.connection, result)
        };
        assert_eq!(
            preview(&old, &original),
            Err(Error("MAPPED_RECORD_ACCEPTANCE_UNAVAILABLE"))
        );
        drop(old);

        let predecessor = open();
        // Run the durable producer's exact preparation under the existing
        // writer fence and transaction even before a candidate is enabled.
        let exact = {
            let header = header(&store.root, profile).unwrap().unwrap();
            store._owner.verify(&store.root).unwrap();
            let tx = store
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            assert_eq!(stamp(&tx).unwrap(), owner);
            let op = read_operation::Operation::begin_at_root(
                &tx,
                profile,
                &store.root,
                std::time::Instant::now(),
            )
            .unwrap();
            let view = MappingCut::new(ContextInspection {
                connection: &tx,
                _root: &store.root,
                profile,
                cut: publication::cut(&tx).unwrap(),
                header: &header,
            })
            .unwrap();
            let result = with_selection(&view, &scope, &original, |_, _, _, data| Ok(data));
            op.finish(&tx, result).unwrap()
        };
        assert_eq!(exact, preview(&predecessor, &original).unwrap());
        let alternative = preview(&open(), &renamed).unwrap();
        assert_eq!(exact["pins"], alternative["pins"]);
        assert_eq!(exact["pins_digest"], alternative["pins_digest"]);
        assert_ne!(exact["policy"], alternative["policy"]);
        assert_ne!(exact["pins"], preview(&open(), &reordered).unwrap()["pins"]);
        let predecessor_cut = predecessor.cut;
        assert_eq!(
            registered["receipt"]["committed_sequence"],
            predecessor_cut.to_string()
        );
        assert_eq!(exact["evidence_scope"], EVIDENCE_SCOPE);
        let inputs = &exact["pins"]["invocations"][0]["asset_inputs"];
        let required = inputs[0]["selection"]["slices"].as_array().unwrap();
        assert_eq!(required.len(), 3);
        assert_eq!(
            required[0]["evidence"],
            object!({
                "state":"accepted","pin":MaterializationPin::new(command, materialization).unwrap()
            })
        );
        assert_eq!(
            required[0]["slice"]["partition"],
            exact["producer_assignment"]
        );
        for row in &required[1..] {
            assert_eq!(row["evidence"], object!({"state":"missing"}));
            assert_ne!(row["slice"]["partition"], exact["producer_assignment"]);
        }
        assert_eq!(inputs[1]["selection"], object!({"state":"no_dependencies"}));
        if !durable {
            let before = cancellation_controls::image(&store.connection);
            assert_eq!(
                store.issue_mapped_attachment(&owner, &scope, &original),
                Err(Error("MAPPED_RECORD_UNSUPPORTED"))
            );
            assert_eq!(cancellation_controls::image(&store.connection), before);
            return;
        }
        let stale = OwnerStamp {
            generation: owner.generation + 1,
            ..owner.clone()
        };
        assert_eq!(
            store.issue_mapped_attachment(&stale, &scope, &original),
            Err(Error("STALE_OWNER")),
        );
        // Force a failure after the fact insert but before the sibling intent
        // insert. The existing transaction must publish neither on failure.
        store
            .connection
            .execute_batch(&format!(
                "CREATE TEMP TRIGGER fail_mapped_attach BEFORE INSERT ON main.intents
             WHEN NEW.operation='{OPERATION}' BEGIN SELECT RAISE(ABORT,'fixture'); END"
            ))
            .unwrap();
        let files = || {
            ["metadata.sqlite", "metadata.sqlite-wal"]
                .map(|name| fs::read(path.join(name)).unwrap())
        };
        let rollback_bytes = files();
        let before = cancellation_controls::image(&store.connection);
        assert_eq!(
            store.issue_mapped_attachment(&owner, &scope, &original),
            Err(Error("STORAGE_IO")),
        );
        assert_eq!(cancellation_controls::image(&store.connection), before);
        assert_eq!(files(), rollback_bytes);
        store
            .connection
            .execute_batch("DROP TRIGGER fail_mapped_attach")
            .unwrap();
        let issued = store
            .issue_mapped_attachment(&owner, &scope, &original)
            .unwrap();
        let id = text(&issued["selection_id"]).unwrap();
        assert_eq!(issued["selection"], exact);
        assert_eq!(
            issued["committed_sequence"],
            (predecessor_cut + 1).to_string()
        );
        assert_eq!(
            predecessor.read_mapped_attachment(workflow, &child, id, |_, _| panic!("future fact")),
            Err::<(), _>(Error("MAPPED_RECORD_NOT_FOUND"))
        );
        drop(predecessor);
        assert_eq!(issued["selection"]["evidence_scope"], EVIDENCE_SCOPE);
        let intent = text(&issued["intent_id"]).unwrap();
        assert_ne!(intent, child);
        workflows::check_namespace(&store.connection, profile, &child, Some(workflow)).unwrap();
        assert!(
            !store
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                    [&child],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        );

        let image = cancellation_controls::image(&store.connection);
        let before = files();
        for changed in [&renamed, &reordered] {
            assert_eq!(
                store.issue_mapped_attachment(&owner, &scope, changed),
                Err(Error("MAPPED_RECORD_SELECTION_CONFLICT"))
            );
            assert_eq!(files(), before);
            assert_eq!(cancellation_controls::image(&store.connection), image);
        }
        let competing_id = digest(&alternative, profile).unwrap();
        assert_ne!(id, competing_id);
        let (successor, _, _) = self.discover_north(&mut store);
        let before = files();
        assert_eq!(
            store.issue_mapped_attachment(&owner, &scope, &original),
            Ok(issued.clone())
        );
        assert_eq!(files(), before);

        // A separately checksummed receipt must not override the committed
        // fact, even when the alternative selection has identical pins.
        let mut other_receipt = issued.clone();
        other_receipt["selection"] = alternative;
        other_receipt["selection_id"] = object!(competing_id);
        {
            let tx = store.connection.transaction().unwrap();
            let bytes = canonical(&other_receipt, profile).unwrap();
            let corrupt_digest = identity::blob_digest(&bytes);
            assert_eq!(
                tx.execute(
                    "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3",
                    params![bytes, corrupt_digest, intent],
                )
                .unwrap(),
                1
            );
            let cut = publication::cut(&tx).unwrap();
            let op = read_operation::Operation::begin_at_root(
                &tx,
                profile,
                &store.root,
                std::time::Instant::now(),
            )
            .unwrap();
            let result = envelope(&tx, profile, &child, cut);
            assert_eq!(op.finish(&tx, result), Err(Error("CORRUPT_STORE")));
            tx.rollback().unwrap();
        }
        assert_eq!(files(), before);
        drop(store);

        // A fresh read-only connection receives only workflow/child/selection
        // identities. It has neither the issuing Store nor the policy object.
        let latest = open();
        assert!(latest.cut > predecessor_cut + 1);
        assert!(latest.asset_record(&successor).is_ok());
        drop(latest);
        for (wrong_workflow, wrong_child, wrong_id, error) in [
            (
                workflow,
                child.as_str(),
                competing_id.as_str(),
                "MAPPED_RECORD_ID_MISMATCH",
            ),
            (workflow, command, id, "MAPPED_RECORD_NOT_FOUND"),
            (command, child.as_str(), id, "MAPPED_RECORD_CHILD_MISMATCH"),
        ] {
            assert_eq!(
                open().read_mapped_attachment(
                    wrong_workflow,
                    wrong_child,
                    wrong_id,
                    |_, _| panic!("wrong selection")
                ),
                Err::<(), _>(Error(error))
            );
        }
        let reader = open();
        reader
            .read_mapped_attachment(workflow, &child, id, |initial, replay| {
                let limits = profile.limits;
                let definition = text(&initial["construction"]["definition"]["record_id"])?;
                let invocation = InvocationId {
                    run: text(&initial["records"]["run"]["record_id"])?.into(),
                    revision: definition.into(),
                    task: "down".into(),
                };
                let down = TaskOwner::new(definition, "down", limits)?;
                let up = TaskOwner::new(definition, "up", limits)?;
                let x_port = TaskPort::input(&down, "x", limits)?;
                let y_port = TaskPort::input(&down, "y", limits)?;
                let upstream = TaskPort::asset_output(&up, "other", limits)?;
                let x = MappedPortInput {
                    input: &x_port,
                    upstream: &upstream,
                    relation_revision: &self.mapping,
                    anchors: &original.x_anchors,
                };
                let y = MappedPortInput {
                    input: &y_port,
                    anchors: &original.y_anchors,
                    ..x
                };
                let Requirements::Required(rows) = replay.input(&invocation, x)? else {
                    panic!("x must have sparse requirements");
                };
                let [
                    (first, accepted),
                    (second, missing_east),
                    (third, missing_west),
                ] = rows.as_slice()
                else {
                    panic!("wrong candidates");
                };
                assert_eq!(
                    [first, second, third].map(|slice| slice.partition().unwrap().member_index()),
                    [0, 2, 4]
                );
                assert_eq!(
                    *accepted,
                    Evidence::Accepted(MaterializationPin::new(command, materialization)?)
                );
                // The misses are different assignments from the sole selected
                // producer child. They do not certify asset-wide absence.
                let assigned =
                    PartitionSelection::parse(&issued["selection"]["producer_assignment"], limits)?;
                assert_eq!(first.partition(), Some(&assigned));
                assert_ne!(second.partition(), Some(&assigned));
                assert_ne!(third.partition(), Some(&assigned));
                assert_eq!([missing_east, missing_west], [&Evidence::Missing; 2]);
                assert_eq!(replay.input(&invocation, y)?, &Requirements::NoDependencies);
                Ok(())
            })
            .unwrap();
        assert_eq!(reader.connection.total_changes(), 0);
    }
}
