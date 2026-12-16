use flow_model::{
    Error, Limits,
    artifact_ref::ArtifactRef,
    expansion::KeyedRowContract,
    identity::blob_digest,
    keyed_child_plan::{AcceptedKeyedOutput, KeyedChildPlan},
    native_task::{
        Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, valid_key,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use serde_json::{Value, json};

const NAMESPACE: &str = "workspace:r128:11111111111111111111111111111111";
const LIMITS: Limits = Limits {
    bytes: 4096,
    depth: 16,
    nodes: 128,
    integer_digits: 32,
};

struct Producer {
    invocation: Invocation,
    outputs: ObjectPlan,
}

impl Producer {
    fn new(id: CodecId) -> Self {
        let outputs = ObjectPlan {
            outputs: [(
                "discover".into(),
                ObjectCodec {
                    id,
                    version: 1,
                    max_bytes: LIMITS.bytes as u64,
                    module: None,
                },
            )]
            .into(),
        };
        Self {
            invocation: Invocation {
                id: InvocationId {
                    run: "run".into(),
                    revision: blob_digest(b"graph"),
                    task: "discover".into(),
                },
                definition: blob_digest(b"graph"),
                inputs: blob_digest(b"inputs"),
                output_contract: outputs.digest(),
                loss_policy: LossPolicy::Hold,
            },
            outputs,
        }
    }

    fn receipt(&self, commit: &str, bundle: &ResultBundle) -> Receipt {
        Receipt {
            completion: Completion {
                fence: Fence {
                    deployment: Deployment {
                        namespace: NAMESPACE.into(),
                        incarnation: "original".into(),
                    },
                    invocation: self.invocation.id.clone(),
                    worker_incarnation: "worker".into(),
                    attempt: "attempt".into(),
                    epoch: 1,
                },
                commit: commit.into(),
                status: bundle.status(),
                outcome: bundle.outcome_digest(),
            },
        }
    }

    fn accepted<'a>(
        &'a self,
        commit: &'a str,
        receipt: &'a Receipt,
        bundle: Option<&'a ResultBundle>,
    ) -> AcceptedKeyedOutput<'a> {
        AcceptedKeyedOutput {
            namespace: NAMESPACE,
            producer: &self.invocation,
            commit,
            outputs: &self.outputs,
            receipt,
            bundle,
        }
    }

    fn prepare(&self, template: &str, commit: &str, payload: &[u8]) -> KeyedChildPlan {
        let bundle = outcome(payload, "version-1");
        let receipt = self.receipt(commit, &bundle);
        prepare(
            template,
            self.accepted(commit, &receipt, Some(&bundle)),
            payload,
        )
        .unwrap()
    }
}

fn outcome(payload: &[u8], version: &str) -> ResultBundle {
    let artifact = ArtifactRef::s3(
        NAMESPACE,
        &blob_digest(payload),
        payload.len() as u64,
        "flow-test-bucket",
        version,
    )
    .unwrap();
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(artifact)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn prepare(
    template: &str,
    accepted: AcceptedKeyedOutput<'_>,
    payload: &[u8],
) -> Result<KeyedChildPlan, Error> {
    KeyedChildPlan::prepare(template, &row_contract(), accepted, payload, LIMITS, 3)
}

fn row_contract() -> KeyedRowContract {
    KeyedRowContract::new(&["value".into()], 64, LIMITS).unwrap()
}

fn row(key: &str, value: &str) -> Value {
    json!({"key":key,"inputs":{"value":{"tag":"text","value":value}}})
}

#[test]
fn reordered_enumerations_keep_template_key_children_but_pin_different_producer_outputs() {
    let producer = Producer::new(CodecId::Json);
    let template = blob_digest(b"template");
    let a = row("a", "first");
    let e = row("e\u{301}", "original e\u{301}");
    let raw = serde_json::to_vec(&[e.clone(), a.clone()]).unwrap();
    let reordered = serde_json::to_vec(&[a.clone(), e.clone()]).unwrap();
    let original = producer.prepare(&template, "original", &raw);
    let successor = producer.prepare(&template, "successor", &reordered);
    assert_eq!(original, producer.prepare(&template, "original", &raw));
    assert_eq!(original.children(), successor.children());
    assert_ne!(original, successor);
    assert_ne!(original.artifact(), successor.artifact());
    let original_bundle = outcome(&raw, "version-1");
    assert_eq!(
        prepare(
            &template,
            producer.accepted("original", original.receipt(), Some(&original_bundle)),
            &reordered,
        ),
        Err(Error("KEYED_PRODUCER_PAYLOAD_MISMATCH"))
    );
    assert_eq!(original.template(), template);
    assert_eq!(original.receipt().completion.commit, "original");
    assert_eq!(original.children()[0].row().canonical_key(), b"a");
    let child = &original.children()[1];
    assert!(valid_key(child.task()));
    assert_ne!(child.task(), original.children()[0].task());
    assert_eq!(child.row().canonical_key(), "é".as_bytes());
    assert_eq!(
        serde_json::from_slice::<Value>(child.row().canonical_row()).unwrap(),
        e
    );

    let later = serde_json::to_vec(&[a, row("é", "new data")]).unwrap();
    let changed = producer.prepare(&template, "changed-data", &later);
    assert_eq!(changed.children()[1].task(), child.task());
    assert_ne!(changed.children()[1].row(), child.row());
    let other = producer.prepare(&blob_digest(b"other template"), "original", &raw);
    assert_ne!(other.children()[1].task(), child.task());
}

#[test]
fn binds_exact_producer_commit_outcome_reference_and_payload() {
    let producer = Producer::new(CodecId::Json);
    let template = blob_digest(b"template");
    let raw = serde_json::to_vec(&[row("a", "first")]).unwrap();
    let changed = serde_json::to_vec(&[row("a", "other")]).unwrap();
    assert_eq!(changed.len(), raw.len());
    let bundle = outcome(&raw, "version-1");
    let crossed = outcome(&raw, "version-2");
    let receipt = producer.receipt("original", &bundle);
    let mut wrong_producer = receipt.clone();
    wrong_producer.completion.fence.invocation.task = "sibling".into();

    for accepted in [
        producer.accepted("other-commit", &receipt, Some(&bundle)),
        producer.accepted("original", &wrong_producer, Some(&bundle)),
        producer.accepted("original", &receipt, Some(&crossed)),
    ] {
        assert_eq!(
            prepare(&template, accepted, &raw),
            Err(Error("KEYED_PRODUCER_RECEIPT_MISMATCH"))
        );
    }
    for bytes in [&changed[..], &raw[..raw.len() - 1]] {
        assert_eq!(
            prepare(
                &template,
                producer.accepted("original", &receipt, Some(&bundle)),
                bytes,
            ),
            Err(Error("KEYED_PRODUCER_PAYLOAD_MISMATCH"))
        );
    }
    let original = producer.prepare(&template, "original", &raw);
    let other = producer.prepare(&template, "other-commit", &raw);
    assert_eq!(original.children(), other.children());
    assert_eq!(original.artifact(), other.artifact());
    assert_ne!(original, other);

    let pickle = Producer::new(CodecId::Pickle);
    assert_eq!(
        prepare(
            &template,
            pickle.accepted("original", &receipt, Some(&bundle)),
            &raw,
        ),
        Err(Error("KEYED_PRODUCER_OUTPUT_CONTRACT"))
    );
}

#[test]
fn refuses_normalized_duplicates_wrong_input_and_non_row_returns() {
    let producer = Producer::new(CodecId::Json);
    let template = blob_digest(b"template");
    for (data, error) in [
        (
            json!([row("é", "first"), row("e\u{301}", "second")]),
            "DUPLICATE_EXPANSION_KEY",
        ),
        (
            json!([{"key":"a","inputs":{"other":{"tag":"null"}}}]),
            "INVALID_EXPANSION_INPUTS",
        ),
        (json!(false), "INVALID_KEYED_ROWS"),
        (Value::Null, "INVALID_KEYED_ROWS"),
    ] {
        let raw = serde_json::to_vec(&data).unwrap();
        let bundle = outcome(&raw, "version-1");
        let receipt = producer.receipt("original", &bundle);
        assert_eq!(
            prepare(
                &template,
                producer.accepted("original", &receipt, Some(&bundle)),
                &raw,
            ),
            Err(Error(error))
        );
    }
}

#[test]
fn accepted_empty_batch_has_a_plan_but_failure_or_unavailable_result_does_not() {
    let producer = Producer::new(CodecId::Json);
    let template = blob_digest(b"template");
    let empty = producer.prepare(&template, "succeeded", b"[]");
    assert!(empty.children().is_empty());
    assert_eq!(empty.receipt().completion.status, OutcomeStatus::Succeeded);
    assert_eq!(empty.artifact().blob_digest(), blob_digest(b"[]"));
    let failed = producer.receipt(
        "failed",
        &ResultBundle::new(NAMESPACE, ProposedOutcome::Failed).unwrap(),
    );
    assert_eq!(
        prepare(&template, producer.accepted("failed", &failed, None), b""),
        Err(Error("KEYED_PRODUCER_FAILED"))
    );
    assert_eq!(
        prepare(
            &template,
            producer.accepted("succeeded", empty.receipt(), None),
            b"",
        ),
        Err(Error("KEYED_PRODUCER_NO_BUNDLE"))
    );
}

#[test]
fn bounds_children_and_projected_row_and_key_bytes() {
    let producer = Producer::new(CodecId::Json);
    let template = blob_digest(b"template");
    let raw = serde_json::to_vec(&[row("row-one", "first"), row("row-two", "second")]).unwrap();
    let bundle = outcome(&raw, "version-1");
    let receipt = producer.receipt("original", &bundle);
    for (bytes, max_rows) in [(LIMITS.bytes, 1), (raw.len(), 2), (raw.len() - 1, 2)] {
        assert_eq!(
            KeyedChildPlan::prepare(
                &template,
                &row_contract(),
                producer.accepted("original", &receipt, Some(&bundle)),
                &raw,
                Limits { bytes, ..LIMITS },
                max_rows,
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
}
