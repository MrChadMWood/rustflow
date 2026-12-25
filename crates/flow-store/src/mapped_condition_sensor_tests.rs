//! Exercise native sensor acceptance against the real mapped workspace fixture.

use super::{MappedConditionQuery, Snapshot, Value};
use crate::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, SensorEvaluationOrigin, SqliteTaskStore, TriggerCursor, TriggerEvaluation,
        TriggerRequest, after_mapped_read, local_preview,
    },
    test_scratch::Scratch,
};
use flow_model::{
    Error,
    identity::blob_digest,
    native_task::{Completion, Invocation, OutcomeStatus, Receipt, Rejection, TaskCommands},
    native_trigger::CatalogTaskCut,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const TRIGGER: &str = "ordinary-sensor-v1:mapped-condition-v1:local";

pub(super) struct Journey {
    scratch: Scratch,
    native: SqliteTaskStore,
    cas: LocalArtifacts,
    target: CatalogTaskCut,
}

struct Poll {
    invocation: Invocation,
    completion: Completion,
    bundle: ResultBundle,
}

pub(super) struct Original {
    poll: Poll,
    accepted: (Receipt, Value),
    request: TriggerRequest,
}

impl Journey {
    pub(super) fn new(namespace: &str) -> Self {
        let scratch = Scratch::new("mapped-catalog-sensor");
        let native =
            SqliteTaskStore::initialize(&scratch.path().join("native.db"), namespace).unwrap();
        let cas = LocalArtifacts::initialize(scratch.path(), namespace).unwrap();
        let target = CatalogTaskCut {
            task: "load".into(),
            definition: blob_digest(b"load"),
            inputs: blob_digest(b"load-inputs"),
            output_contract: local_preview::output_contract(),
        };
        Self {
            scratch,
            native,
            cas,
            target,
        }
    }

    fn poll(&mut self, occurrence: &str, invocation: Invocation, wire: Value) -> Poll {
        self.native.submit(&invocation).unwrap();
        let worker = self.native.register_worker("sensor").unwrap();
        let claim = self
            .native
            .claim(&invocation.id, &worker, 30_000)
            .unwrap()
            .unwrap();
        let bytes = serde_json::to_vec(&wire).unwrap();
        let bundle = ResultBundle::new(
            &self.native.deployment().namespace,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(
                    self.cas
                        .install(bytes.as_slice(), 4096, deadline())
                        .unwrap(),
                )),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            fence: claim.fence,
            commit: format!("sensor-{occurrence}"),
            outcome: bundle.outcome_digest(),
            status: OutcomeStatus::Succeeded,
        };
        Poll {
            invocation,
            completion,
            bundle,
        }
    }

    fn progress(&self) -> (TriggerCursor, [i64; 7]) {
        let conn = rusqlite::Connection::open_with_flags(
            self.scratch.path().join("native.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let counts = conn
            .query_row(
                "SELECT (SELECT count(*) FROM trigger_evaluation),
                    (SELECT count(*) FROM trigger_evaluation_request),
                    (SELECT count(*) FROM trigger_request_intent),
                    (SELECT count(*) FROM catalog_task_cut),
                    (SELECT count(*) FROM sensor_acceptance),
                    (SELECT count(*) FROM accepted),
                    (SELECT count(*) FROM outcome_outbox)",
                [],
                |r| {
                    Ok([
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ])
                },
            )
            .unwrap();
        (self.native.trigger_cursor(TRIGGER).unwrap(), counts)
    }

    pub(super) fn accept_update<'a>(
        &mut self,
        workspace: &Path,
        snapshot: impl Fn() -> Snapshot<'a>,
        eligible: MappedConditionQuery<'_>,
        suppressed: [MappedConditionQuery<'_>; 3],
        report: &Value,
    ) -> Original {
        let deployment = self.native.deployment().clone();
        let cursor = TriggerCursor::default();
        let origin = SensorEvaluationOrigin {
            deployment: &deployment,
            trigger: TRIGGER,
            occurrence: "accepted",
            cursor: &cursor,
            source_input: &blob_digest(b"evaluator auxiliary input"),
        };
        let definition = blob_digest(b"poll");
        let (invocation, request) = origin
            .mapped_catalog_invocation("poll", &definition, &snapshot(), eligible, &self.target)
            .unwrap();
        let request = request.unwrap();
        let exact = json!({"key":request.key, "catalog_cut":request.catalog_cut().unwrap()});
        assert!(
            origin
                .catalog_invocation("poll", &definition, &[&self.target])
                .is_err()
        );
        assert!(
            self.native
                .accept_trigger_evaluation(&TriggerEvaluation {
                    trigger: TRIGGER.into(),
                    id: "detached".into(),
                    expected_revision: 0,
                    next_cursor: vec![],
                    requests: vec![request.clone()],
                })
                .is_err()
        );

        let refuse = |this: &mut Self, occurrence, query, proposals| {
            let origin = SensorEvaluationOrigin {
                occurrence,
                ..origin
            };
            let (invocation, allowed) = origin
                .mapped_catalog_invocation("poll", &definition, &snapshot(), query, &this.target)
                .unwrap();
            assert_eq!(
                allowed.is_some(),
                occurrence == "extra" || occurrence == "crossed-cut"
            );
            let poll = this.poll(occurrence, invocation, wire(proposals));
            let before = this.progress();
            let result = this.native.complete_mapped_catalog_sensor(
                &origin,
                (snapshot(), query, &this.target),
                &poll.invocation,
                &poll.completion,
                &poll.bundle,
                Some((&this.cas, deadline())),
            );
            assert!(
                matches!(result, Err(CommandError::Rejected(Rejection::Conflict))),
                "{occurrence}: {result:?}"
            );
            assert_eq!(this.progress(), before);
        };
        for (occurrence, query) in ["in-flight", "unknown", "current"]
            .into_iter()
            .zip(suppressed)
        {
            refuse(self, occurrence, query, vec![exact.clone()]);
        }
        let target_pin = self.target.digest().unwrap();
        refuse(
            self,
            "extra",
            eligible,
            vec![
                exact.clone(),
                json!({"key":"extra", "catalog_cut":target_pin}),
            ],
        );
        refuse(
            self,
            "crossed-cut",
            eligible,
            vec![
                exact.clone(),
                json!({"key":request.key, "catalog_cut":blob_digest(b"crossed target cut")}),
            ],
        );

        // Prepare a second waiter at the original cursor, then commit the
        // first evaluator ahead of it using another native connection.
        let stale = SensorEvaluationOrigin {
            occurrence: "stale",
            ..origin
        };
        let (stale_invocation, _) = stale
            .mapped_catalog_invocation("poll", &definition, &snapshot(), eligible, &self.target)
            .unwrap();
        let stale_poll = self.poll("stale", stale_invocation, wire(vec![exact.clone()]));
        let poll = self.poll("accepted", invocation, wire(vec![exact.clone(), exact]));
        let before = self.progress();
        let wrong_target = CatalogTaskCut {
            definition: blob_digest(b"wrong"),
            ..self.target.clone()
        };
        for (query, target, verified) in [
            (eligible, &self.target, None),
            (eligible, &wrong_target, Some((&self.cas, deadline()))),
            (suppressed[2], &self.target, Some((&self.cas, deadline()))),
        ] {
            assert!(
                self.native
                    .complete_mapped_catalog_sensor(
                        &origin,
                        (snapshot(), query, target),
                        &poll.invocation,
                        &poll.completion,
                        &poll.bundle,
                        verified,
                    )
                    .is_err()
            );
            assert_eq!(self.progress(), before);
        }
        let mut writer = SqliteTaskStore::open(&self.scratch.path().join("native.db")).unwrap();
        let reader = snapshot();
        let lifetime =
            Duration::from_millis(reader.profile.limit("reader_lifetime_ms").unwrap() as u64);
        // A stall inside the evidence read still spends the reader lifetime.
        let mut stalled = reader;
        stalled.opened_at = crate::deadline_clock::now().checked_sub(lifetime).unwrap();
        let result = writer.complete_mapped_catalog_sensor(
            &origin,
            (stalled, eligible, &self.target),
            &poll.invocation,
            &poll.completion,
            &poll.bundle,
            Some((&self.cas, deadline())),
        );
        assert!(
            matches!(
                result,
                Err(CommandError::Selection(Error("ARTIFACT_DEADLINE")))
            ),
            "{result:?}"
        );
        assert_eq!(self.progress(), before);
        // A stall after the read, before the durable commit (a disk-flush
        // pause), does not: the reader is already closed when it happens.
        let guard = workspace.canonicalize().unwrap().join("retention.lock");
        let idle = reader_handles(&guard);
        let held = snapshot();
        assert_eq!(reader_handles(&guard), idle + 1);
        after_mapped_read::set(move || {
            crate::deadline_clock::elapse(lifetime);
            assert_eq!(reader_handles(&guard), idle, "the reader is closed");
        });
        let accepted = writer.complete_mapped_catalog_sensor(
            &origin,
            (held, eligible, &self.target),
            &poll.invocation,
            &poll.completion,
            &poll.bundle,
            // The CAS check samples the same elapsed clock after the hook.
            Some((&self.cas, deadline() + lifetime)),
        );
        crate::deadline_clock::resume();
        let accepted = accepted.unwrap();
        assert_eq!(&accepted.1, report);
        let after = self.progress();
        assert_eq!(after.1, [1; 7]);
        assert!(matches!(
            self.native.complete_mapped_catalog_sensor(
                &stale,
                (snapshot(), eligible, &self.target),
                &stale_poll.invocation,
                &stale_poll.completion,
                &stale_poll.bundle,
                Some((&self.cas, deadline())),
            ),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(self.progress(), after);
        Original {
            poll,
            accepted,
            request,
        }
    }

    pub(super) fn replay_after_advance<'a>(
        &mut self,
        snapshot: impl Fn() -> Snapshot<'a>,
        original: Original,
        query: MappedConditionQuery<'_>,
        overlapping: MappedConditionQuery<'_>,
        later_query: MappedConditionQuery<'_>,
    ) {
        let deployment = self.native.deployment().clone();
        let cursor = self.native.trigger_cursor(TRIGGER).unwrap();
        let source = blob_digest(b"evaluator auxiliary input");
        let second = SensorEvaluationOrigin {
            deployment: &deployment,
            trigger: TRIGGER,
            occurrence: "overlap",
            cursor: &cursor,
            source_input: &source,
        };
        let run = self
            .native
            .create_or_get_trigger_run(TRIGGER, &original.request)
            .unwrap();
        let task = self
            .native
            .plan_catalog_trigger_task(&run)
            .unwrap()
            .unwrap();
        assert_eq!(task, self.target.invocation(&run.id).unwrap());
        self.native.acknowledge_trigger_request(&run).unwrap();

        // Use a different committed read cut that still sees the same update.
        let (invocation, request) = second
            .mapped_catalog_invocation(
                "poll",
                &blob_digest(b"poll"),
                &snapshot(),
                overlapping,
                &self.target,
            )
            .unwrap();
        assert_eq!(request.as_ref(), Some(&original.request));
        let request = request.unwrap();
        let poll = self.poll(
            "overlap",
            invocation,
            wire(vec![
                json!({"key":request.key, "catalog_cut":request.catalog_cut().unwrap()}),
            ]),
        );
        self.native
            .complete_mapped_catalog_sensor(
                &second,
                (snapshot(), overlapping, &self.target),
                &poll.invocation,
                &poll.completion,
                &poll.bundle,
                Some((&self.cas, deadline())),
            )
            .unwrap();
        assert!(self.native.pending_trigger_requests(4).unwrap().is_empty());
        let after = self.progress();
        assert_eq!(after.1, [2, 2, 1, 1, 2, 2, 2]);

        let changed_target = CatalogTaskCut {
            definition: blob_digest(b"another owner-approved target"),
            ..self.target.clone()
        };
        let retarget = SensorEvaluationOrigin {
            occurrence: "retarget",
            cursor: &after.0,
            ..second
        };
        let (invocation, changed_request) = retarget
            .mapped_catalog_invocation(
                "poll",
                &blob_digest(b"poll"),
                &snapshot(),
                overlapping,
                &changed_target,
            )
            .unwrap();
        let changed_request = changed_request.unwrap();
        assert_eq!(changed_request.key, request.key);
        let poll = self.poll("retarget", invocation, wire(vec![
            json!({"key":changed_request.key, "catalog_cut":changed_request.catalog_cut().unwrap()}),
        ]));
        assert!(matches!(
            self.native.complete_mapped_catalog_sensor(
                &retarget,
                (snapshot(), overlapping, &changed_target),
                &poll.invocation,
                &poll.completion,
                &poll.bundle,
                Some((&self.cas, deadline())),
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(self.progress(), after);

        // Do not use the new native head as the original baseline. The
        // retained cursor and historical workspace cuts are independent.
        let mut reopened = SqliteTaskStore::open(&self.scratch.path().join("native.db")).unwrap();
        let (prior, receipt) = reopened.catalog_sensor_cursor(TRIGGER, "accepted").unwrap();
        assert_eq!(prior, TriggerCursor::default());
        assert_eq!(receipt.as_ref(), Some(&original.accepted.0));
        let first = SensorEvaluationOrigin {
            occurrence: "accepted",
            cursor: &prior,
            ..second
        };
        let complete = |store: &mut SqliteTaskStore, query| {
            store.complete_mapped_catalog_sensor(
                &first,
                (snapshot(), query, &self.target),
                &original.poll.invocation,
                &original.poll.completion,
                &original.poll.bundle,
                None,
            )
        };
        assert!(complete(&mut reopened, later_query).is_err());
        assert!(
            complete(
                &mut reopened,
                MappedConditionQuery {
                    since: overlapping.since,
                    ..query
                }
            )
            .is_err()
        );
        assert_eq!(complete(&mut reopened, query).unwrap(), original.accepted);
        assert_eq!(
            reopened
                .lookup_catalog_sensor_request(TRIGGER, &request.key)
                .unwrap(),
            Some(request)
        );
        assert_eq!(
            reopened
                .lookup_trigger_run(TRIGGER, &run.request.key)
                .unwrap(),
            Some(run)
        );
        assert_eq!(self.progress(), after);
    }
}

/// This process's open descriptors of one workspace content guard: each live
/// reader holds its own shared lock. (SQLite may defer closing a database
/// descriptor while another connection holds a lock, so count the guard.)
fn reader_handles(guard: &PathBuf) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|target| target == guard)
        .count()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn wire(requests: Vec<Value>) -> Value {
    json!({"format":"sensor-evaluation-v1", "next_cursor":[7], "requests":requests})
}
