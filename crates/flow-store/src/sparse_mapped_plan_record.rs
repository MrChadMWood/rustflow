//! Test-only proof of the proposed workspace receipt attachment. The draft
//! has in-process custody; it is not a registered record or a launch input.
use super::*;
use ports::{Evidence, Requirements, pins::SubmissionPins};

#[derive(Clone, serde::Serialize)]
struct SelectedChild {
    workflow: String,
    binding: String,
    materialization: String,
}

#[derive(Clone)]
struct Draft {
    id: String,
    namespace: String,
    incarnation: String,
    sequence: i64,
    scope: SelectedChild,
    policy: SparsePolicy,
    pins: Vec<u8>,
}

impl Draft {
    // Both issuance and reopening use one SQLite read transaction. Only the
    // original, verified workspace facts may supply identity and acceptance.
    fn read<T>(
        sparse: &Sparse,
        reader: &Snapshot<'_>,
        scope: &SelectedChild,
        policy: &SparsePolicy,
        consume: impl FnOnce(
            &ports::PortPlan<'_>,
            &WorkflowInitialView,
            PortCut<'_>,
            Draft,
        ) -> Result<T, Error>,
    ) -> Result<T, Error> {
        reader.asset_reader_live()?;
        let tx = reader
            .connection
            .unchecked_transaction()
            .map_err(db_error)?;
        let result = sparse.with_policy_plan(
            reader,
            &scope.workflow,
            &scope.binding,
            policy,
            SparseEvidence::SelectedChild(&scope.materialization),
            |plan, initial, cut| {
                let limits = reader.profile.limits;
                let historical = reader.summary_fields()?;
                let incarnation = historical["incarnation"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                let producer = initial["task_commands"]["up"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                let completion = reader
                    .task_completion(producer)?
                    .ok_or(Error("MAPPED_RECORD_ACCEPTANCE_UNAVAILABLE"))?;
                let pins = SubmissionPins::prepare(plan, limits)?;
                let payload = object!({
                    "contract":"rustflow/test-mapped-selection/civil-day-region-rename/v1",
                    "namespace":cut.namespace, "incarnation":incarnation, "sequence":cut.sequence.to_string(),
                    "scope":scope, "workflow_plan":initial["records"]["plan"]["record_id"],
                    "consumer":initial["task_commands"]["down"],
                    "producer":producer, "producer_commit_sequence":completion["committed_sequence"],
                    "producer_assignment":initial["command"]["arguments"]["task_partitions"]["up"],
                    "policy":policy, "pins":pins.digest()
                });
                let draft = Draft {
                    id: identity::blob_digest(&identity::canonical(&payload, limits)?),
                    namespace: cut.namespace.into(),
                    incarnation: incarnation.into(),
                    sequence: reader.cut,
                    scope: scope.clone(),
                    policy: policy.clone(),
                    pins: pins.canonical_bytes().into(),
                };
                consume(plan, initial, cut, draft)
            },
        )?;
        reader.asset_reader_live()?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }

    fn resolve<T>(
        &self,
        sparse: &Sparse,
        mut reader: Snapshot<'_>,
        expected_id: &str,
        consume: impl FnOnce(&WorkflowInitialView, RetainedMappedInputs<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if expected_id != self.id {
            return Err(Error("MAPPED_RECORD_ID_MISMATCH"));
        }
        if reader.restored
            || reader.header["workspace_id"] != self.namespace
            || reader.header["incarnation"] != self.incarnation
            || !(1..=reader.cut).contains(&self.sequence)
        {
            return Err(Error("MAPPED_RECORD_CUT_UNAVAILABLE"));
        }
        // Test-local owned handle. There is no arbitrary historical cut API.
        reader.cut = self.sequence;
        let result = Self::read(
            sparse,
            &reader,
            &self.scope,
            &self.policy,
            |plan, initial, cut, fresh| {
                if fresh.id != self.id {
                    return Err(Error("MAPPED_RECORD_ID_MISMATCH"));
                }
                let checked =
                    RetainedMappedInputs::verify(plan, cut, &self.pins, reader.profile.limits)?;
                consume(initial, checked)
            },
        );
        assert_eq!(reader.connection.total_changes(), 0);
        result
    }
}

#[test]
fn sparse_port_planner_reopens_exact_mapped_record_draft() {
    exercise(PartitionPlannerFixture::SparseRecordAuthority);
}

impl Sparse {
    pub(in super::super) fn check_record_authority(
        &self,
        store: &mut Store<'_>,
        path: &std::path::Path,
        workflow: &str,
        completed: &Value,
        binding: &str,
    ) {
        let profile = store.profile;
        let owner = store.stamp();
        let command = completed["command"]["command_id"].as_str().unwrap();
        let open = || Snapshot::open(path, profile).unwrap();
        let before_cut = open().cut;
        let registered = store
            .record_asset_materialization(
                &owner,
                &event("command", 314),
                binding,
                command,
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        let materialization = registered["record"]["record_id"].as_str().unwrap();
        let scope = SelectedChild {
            workflow: workflow.into(),
            binding: binding.into(),
            materialization: materialization.into(),
        };
        let issue = |reader: &Snapshot<'_>, variant| {
            Draft::read(
                self,
                reader,
                &scope,
                &self.policy(variant, profile.limits)?,
                |_, _, _, draft| Ok(draft),
            )
        };
        let exact = issue(&open(), FixtureSelection::Original).unwrap();
        assert_eq!(
            registered["receipt"]["committed_sequence"],
            exact.sequence.to_string()
        );
        let mut before = open();
        before.cut = before_cut;
        assert_eq!(
            issue(&before, FixtureSelection::Original).err(),
            Some(Error("MAPPED_RECORD_ACCEPTANCE_UNAVAILABLE"))
        );
        let renamed = issue(&open(), FixtureSelection::OtherRename).unwrap();
        assert_eq!(
            exact.pins, renamed.pins,
            "same pins under different registered rule operands"
        );
        assert_ne!(exact.id, renamed.id);
        let mut reversed = exact.policy.clone();
        reversed.x_anchors.reverse();
        let reordered =
            Draft::read(self, &open(), &scope, &reversed, |_, _, _, draft| Ok(draft)).unwrap();
        assert_ne!(exact.pins, reordered.pins);
        assert_ne!(exact.id, reordered.id);

        let (successor, _, _) = self.discover_north(store);
        let written = store.connection.total_changes();
        let later = open();
        assert!(later.cut > exact.sequence);
        assert!(later.asset_record(&successor).is_ok());

        // The reference is to the original selection, not any locally valid
        // draft. Also refuse a payload with the original key but changed rule.
        let relabelled = Draft {
            policy: renamed.policy.clone(),
            ..exact.clone()
        };
        let advanced = Draft {
            sequence: later.cut,
            ..exact.clone()
        };
        drop(later);
        for wrong in [&renamed, &reordered, &relabelled, &advanced] {
            assert_eq!(
                wrong.resolve(self, open(), &exact.id, |_, _| panic!(
                    "substitution escaped"
                )),
                Err::<(), _>(Error("MAPPED_RECORD_ID_MISMATCH"))
            );
        }
        assert_eq!(
            Draft {
                incarnation: "wrong-incarnation".into(),
                ..exact.clone()
            }
            .resolve(self, open(), &exact.id, |_, _| panic!("wrong cut escaped")),
            Err::<(), _>(Error("MAPPED_RECORD_CUT_UNAVAILABLE"))
        );

        exact
            .resolve(self, open(), &exact.id, |initial, replay| {
                let definition = initial["construction"]["definition"]["record_id"]
                    .as_str()
                    .unwrap();
                let invocation = InvocationId {
                    run: initial["records"]["run"]["record_id"]
                        .as_str()
                        .unwrap()
                        .into(),
                    revision: definition.into(),
                    task: "down".into(),
                };
                let limits = profile.limits;
                let down = TaskOwner::new(definition, "down", limits)?;
                let up = TaskOwner::new(definition, "up", limits)?;
                let x_port = TaskPort::input(&down, "x", limits)?;
                let y_port = TaskPort::input(&down, "y", limits)?;
                let upstream = TaskPort::asset_output(&up, "other", limits)?;
                let x = MappedPortInput {
                    input: &x_port,
                    upstream: &upstream,
                    relation_revision: self.mapping.as_str(),
                    anchors: &exact.policy.x_anchors,
                };
                let y = MappedPortInput {
                    input: &y_port,
                    anchors: &exact.policy.y_anchors,
                    ..x
                };
                let requirements = replay.input(&invocation, x)?;
                let Requirements::Required(rows) = requirements else {
                    panic!("x must be sparse")
                };
                let [
                    (first, accepted),
                    (second, missing_east),
                    (third, missing_west),
                ] = rows.as_slice()
                else {
                    panic!("wrong candidates")
                };
                assert_eq!(
                    [first, second, third].map(|slice| slice.partition().unwrap().member_index()),
                    [0, 2, 4]
                );
                assert_eq!(
                    *accepted,
                    Evidence::Accepted(MaterializationPin::new(command, materialization)?)
                );
                assert_eq!([missing_east, missing_west], [&Evidence::Missing; 2]);
                assert_eq!(replay.input(&invocation, y)?, &Requirements::NoDependencies);
                Ok(())
            })
            .unwrap();
        assert_eq!(store.connection.total_changes(), written);
    }
}
