//! Checked fixture seam between two existing stores. The source selector is
//! not evidence; reopen the workspace's authenticated read for every join.
use super::*;
use crate::workspace::Snapshot;
use std::path::Path;

#[path = "closure.rs"]
pub(in crate::workspace::freshness) mod closure;

// Consumer configuration, not copied from the producer's marker or the
// generated selection file. The rule uses whole Unix seconds on both sides.
const COORDINATE: &str =
    "asset_coordinate:sha256:8aa38c87f842a6f3ba9eb5382689335985aa82cfd9d4ccbaf2bebf9e6aa4aff5";
const SNAPSHOT: &str = "sha256:dcecaae54b4865f44bba5e1b794b32adeec63ac55d653348c8bda32f52f86991";
const OBSERVED_AT: u64 = 110;
const EVALUATED_AT: u64 = 111;
const REQUIRED_BEFORE: u64 = 99; // Workspace grant requires 100.
const EXPIRES_AT: u64 = 118; // Workspace grant expires at 120.

fn provision_policy<'a>(
    deployment: &'a Deployment,
    producer: &'a InvocationId,
    output: &'a EmptyOutputSlot,
) -> PrefixPolicy<'a> {
    PrefixPolicy {
        deployment,
        producer,
        output,
        source_pin: SNAPSHOT,
        required_complete_before: REQUIRED_BEFORE,
        expires_at: EXPIRES_AT,
    }
}

// The fixture uses the existing opaque invocation revision as a commitment.
// The accepted fence already retains it; no new public revision semantics.
fn policy_revision(policy: &PrefixPolicy<'_>) -> String {
    blob_digest(
        &serde_json::to_vec(&object!({
            "rule":"PINNED_SOURCE_PREFIX_V1", "clock":"unix_seconds",
            "deployment":policy.deployment, "run":policy.producer.run, "task":policy.producer.task,
            "coordinate":policy.output.coordinate, "binding":policy.output.binding,
            "snapshot":policy.source_pin, "observation_inclusive":OBSERVED_AT,
            "required_complete_before_exclusive":policy.required_complete_before,
            "expires_at_exclusive":policy.expires_at,
        }))
        .unwrap(),
    )
}

#[derive(Debug)]
struct SourcePrefix {
    value: Value,
    publication_root: String,
    producer_binding: String,
}

impl SourcePrefix {
    fn reopen(workspace: &Path, selector: &Value) -> Result<Option<Self>, flow_model::Error> {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )?;
        let workspace = Snapshot::open(workspace, &profile)?;
        let mut request = selector.clone();
        request["evaluated_at"] = EVALUATED_AT.into();
        let read = workspace.partition_freshness(&request)?;
        let witness = &read["freshness"];
        if witness["status"] == "UNKNOWN" {
            return Ok(None);
        }
        let coverage = &read["coverage"];
        let bad = flow_model::Error("EXPECTED_AUTHENTICATED_SOURCE_PREFIX");
        if read["kind"] != "NATIVE_PARTITION_EVENT_TIME_FRESHNESS_V1"
            || read["member_coverage"] != "ACCEPTED"
            || witness["authority"] != "OPERATOR_GRANTED_PRODUCER_TESTIMONY"
        {
            return Err(bad);
        }
        let member = coverage["covered"]
            .as_array()
            .and_then(|members| {
                members
                    .iter()
                    .find(|m| m["member_index"] == request["member_index"])
            })
            .ok_or(bad)?;
        // The fixture produces this bounded projection as ordinary result
        // bytes. It is not a self-authenticating token or a new record kind.
        // No read cut, status, age, or workspace policy horizon is copied.
        let value = object!({
            "clock":"unix_seconds",
            "workspace":coverage["workspace_id"],"incarnation":coverage["incarnation"],
            "acceptance":coverage["acceptance_event_id"],"member":member,
            "producer":witness["producer_command_id"],"attempt":witness["producer_attempt_id"],
            "snapshot":witness["source_snapshot_id"],"coordinate":witness["coordinate_id"],
            "observed_at":witness["observation_inclusive"],"complete_before":witness["complete_before_exclusive"],
        });
        Ok(Some(Self {
            value,
            publication_root: coverage["publication_root_id"].as_str().ok_or(bad)?.into(),
            producer_binding: witness["producer_binding_id"].as_str().ok_or(bad)?.into(),
        }))
    }

    fn claim(&self) -> Option<Claim<'_>> {
        let claim = Claim {
            snapshot: self.value["snapshot"].as_str()?,
            coordinate: self.value["coordinate"].as_str()?,
            observed_at: instant(&self.value["observed_at"])?,
            complete_before: instant(&self.value["complete_before"])?,
        };
        (self.value["clock"] == "unix_seconds"
            && claim.observed_at == OBSERVED_AT
            && claim.complete_before <= claim.observed_at)
            .then_some(claim)
    }

    fn bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&self.value).unwrap()
    }
}

// This exact point is supplied by the trusted fixture, not selected by
// "latest", artifact digest, an output name, or the source application's head.
struct NativePin {
    completion: Completion,
    subject: CheckSubject,
}

fn checked_freshness(
    point: &ExactPoint,
    pin: &NativePin,
    policy: &PrefixPolicy<'_>,
    prefix: Option<&SourcePrefix>,
    evaluated_at: u64,
) -> Value {
    let Some(prefix) = prefix else {
        return unknown("NO_SOURCE_TESTIMONY");
    };
    let Some(claim) = prefix.claim() else {
        return unknown("TESTIMONY_NOT_BOUND");
    };
    let expected = prefix.bytes();
    let artifact = &point.materialization.artifact;
    if artifact.byte_count() != expected.len() as u64
        || artifact.blob_digest() != blob_digest(&expected)
        || point.accepted.completion.fence.invocation.revision != policy_revision(policy)
    {
        return unknown("TESTIMONY_NOT_BOUND");
    }
    freshness(
        point,
        policy,
        Some(&Testimony {
            claim,
            completion: &pin.completion,
            subject: pin.subject.clone(),
        }),
        evaluated_at,
    )
}

#[test]
#[ignore = "requires event_time_freshness_journey.py's source-built workspace fixtures"]
fn native_point_reopens_authenticated_workspace_source_prefix() {
    let source = std::path::PathBuf::from(std::env::var_os("FRESHNESS_RUN").unwrap());
    let selectors: Value =
        serde_json::from_slice(&fs::read(source.join("native-source-selectors.json")).unwrap())
            .unwrap();
    let reopen = |workspace: &str, selector: &str| {
        SourcePrefix::reopen(
            &source.join(workspace).join("workspace"),
            &selectors[selector],
        )
        .unwrap()
    };

    let scratch = Scratch::new("native-source-binding");
    let db = scratch.path().join("native.sqlite");
    let cas_root = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, WS).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = writer.register_worker("prefix-consumer").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let slot = EmptyOutputSlot {
        coordinate: COORDINATE.into(),
        binding: format!("asset_binding:{}", blob_digest(b"covered")),
        asset: "covered".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let deployment = writer.deployment().clone();
    let invocation = |task: &str| {
        let mut id = InvocationId {
            run: "source-binding".into(),
            revision: String::new(),
            task: task.into(),
        };
        id.revision = policy_revision(&provision_policy(&deployment, &id, &slot));
        Invocation {
            id,
            definition: blob_digest(b"publish exact workspace prefix projection"),
            inputs: blob_digest(b"private fixture source selection"),
            output_contract: outputs.digest(),
            loss_policy: LossPolicy::Hold,
        }
    };
    let original = invocation("produce-v1");
    let newer = invocation("produce-v2");
    let policy = provision_policy(&deployment, &original.id, &slot);
    assert_ne!(original.id.revision, newer.id.revision);

    let bytes = reopen("qualified", "accepted").unwrap().bytes();
    let artifact = cas.install(bytes.as_slice(), 2048, deadline()).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                binding: slot.binding.clone(),
                coordinate: slot.coordinate.clone(),
                coverage: Coverage::Materialized(artifact),
            }],
            checks: vec![],
        },
    )
    .unwrap();
    let accept = |writer: &mut SqliteTaskStore, inv: &Invocation, commit: &str| {
        writer.submit_materialized_outputs(inv, &outputs).unwrap();
        let completion = Completion {
            fence: writer
                .claim(&inv.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .fence,
            commit: commit.into(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        let receipt = writer
            .complete_local_materializations(&completion, &bundle, &cas, 2048, deadline())
            .unwrap();
        let subject =
            NativeMaterialization::from_accepted_bundle(commit, &bundle)[0].check_subject();
        (receipt, subject)
    };
    let (receipt, subject) = accept(&mut writer, &original, "prefix-v1");
    let pin = NativePin {
        completion: receipt.completion.clone(),
        subject,
    };
    let read_original = |read: &SqliteTaskStore| {
        exact_point(
            read,
            &pin.completion.commit,
            &pin.subject.materialization_id,
            "no-check",
        )
        .unwrap()
        .unwrap()
    };
    let assess_original = |point: &ExactPoint| {
        let evidence = reopen("qualified", "accepted").unwrap();
        checked_freshness(point, &pin, &policy, Some(&evidence), EVALUATED_AT)
    };
    let before = {
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        assess_original(&read_original(&reader))
    };
    assert_eq!(before, object!({"status":"FRESH","reaches_horizon":true}));
    let (successor_receipt, successor_subject) = accept(&mut writer, &newer, "prefix-v2");
    drop(writer);
    drop(cas);
    fs::remove_dir_all(cas_root).unwrap();
    drop(bytes);

    let native_read = SqliteTaskStore::open_read_only(&db).unwrap();
    let point = read_original(&native_read);
    assert_eq!(point.accepted, receipt);
    assert_eq!(point.materialization.check_subject(), pin.subject);
    let source_prefix = reopen("qualified", "accepted").unwrap();
    let assess =
        |prefix: Option<&SourcePrefix>, at| checked_freshness(&point, &pin, &policy, prefix, at);
    assert_eq!(assess(Some(&source_prefix), EVALUATED_AT), before);
    assert_eq!(
        assess(Some(&source_prefix), policy.expires_at),
        object!({"status":"EXPIRED","reaches_horizon":true})
    );
    assert_eq!(
        assess(Some(&source_prefix), OBSERVED_AT - 1),
        unknown("OBSERVATION_OUTSIDE_EVALUATION_WINDOW")
    );
    for (workspace, selector) in [
        ("qualified", "empty"),
        ("qualified", "wrong_coordinate"),
        ("qualified", "equal_result_successor"),
        ("discovery", "ungranted"),
        ("no-marker", "no_marker"),
    ] {
        let prefix = reopen(workspace, selector);
        assert!(prefix.is_none(), "{selector}");
        assert_eq!(
            assess(prefix.as_ref(), EVALUATED_AT),
            unknown("NO_SOURCE_TESTIMONY")
        );
    }
    assert_eq!(assess(None, EVALUATED_AT), unknown("NO_SOURCE_TESTIMONY"));
    let other = reopen("short", "other_authorized_origin").unwrap();
    assert_eq!(other.claim(), source_prefix.claim());
    assert_eq!(
        assess(Some(&other), EVALUATED_AT),
        unknown("TESTIMONY_NOT_BOUND")
    );
    assert_eq!(
        checked_freshness(
            &point,
            &pin,
            &PrefixPolicy {
                source_pin: SOURCE_PIN,
                ..policy
            },
            Some(&source_prefix),
            EVALUATED_AT
        ),
        unknown("TESTIMONY_NOT_BOUND")
    );
    assert_eq!(
        checked_freshness(
            &point,
            &pin,
            &PrefixPolicy {
                expires_at: 120,
                ..policy
            },
            Some(&source_prefix),
            EVALUATED_AT,
        ),
        unknown("TESTIMONY_NOT_BOUND")
    );
    let successor = exact_point(
        &native_read,
        "prefix-v2",
        &successor_subject.materialization_id,
        "no-check",
    )
    .unwrap()
    .unwrap();
    assert_eq!(successor.accepted, successor_receipt);
    assert_eq!(
        successor.materialization.artifact,
        point.materialization.artifact
    );
    assert_ne!(successor.materialization.check_subject(), pin.subject);
    assert_eq!(
        checked_freshness(
            &successor,
            &pin,
            &PrefixPolicy {
                producer: &newer.id,
                ..policy
            },
            Some(&source_prefix),
            EVALUATED_AT
        ),
        unknown("TESTIMONY_NOT_BOUND")
    );
    assert_eq!(
        native_read.lookup(&pin.completion.commit).unwrap(),
        Some(receipt)
    );
}
