//! Expansions: a task's accepted success creates the child invocations of
//! a template, sealed with the outcome in one transaction.
//!
//! The plan declares the template ([`ExpandSpec`]); the producer's success
//! envelope names the keys ([`Expanded`]); the completion transaction
//! writes one immutable `expansion` row, one invocation per key and their
//! edges ([`Sealing`]). A child is an ordinary invocation from then on. Its
//! task key is a function of the template and the key alone
//! ([`child_task`]), so a producer that discovers the same keys in another
//! order names the same children.

use crate::envelope::Envelope;
use crate::plan::{self, Diagnostic, Limits, PlanSpec, TaskSpec};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, valid_key};
use flow_store_api::{
    Dependent, DependentEdge, Dependents, EdgeKind, EdgeRow, ExpansionRow, InvocationRow,
    InvocationState, Mutation, PredecessorOutcome, RunRow, StoreError, Tx,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Longest expansion key, in UTF-8 bytes of its NFC form.
pub const KEY_BYTES: usize = 256;
/// Hex digits of a child's task key after `TEMPLATE:`.
pub const CHILD_HEX: usize = 32;
/// Longest template name: a child's task key is a valid key.
pub const TEMPLATE_BYTES: usize = 128 - 1 - CHILD_HEX;
/// Failure class of a producer whose result cannot be expanded: rows that
/// are not keyed rows of the template, two keys equal after
/// normalization, or more rows than [`Limits::expansion_children`].
pub const FAILURE_INVALID: &str = "expansion_invalid";
/// Refusal of a plan whose expansion facet is malformed.
pub const INVALID_EXPANSION: &str = "INVALID_EXPANSION";
/// Refusal of a linked rerun of a plan with an expansion.
pub const RERUN_EXPANSION_UNSUPPORTED: &str = "RERUN_EXPANSION_UNSUPPORTED";

/// One template of a plan: `task` is instantiated once per key of the
/// accepted success of `over`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpandSpec {
    /// The producer: a task of the plan.
    pub over: String,
    /// The template. Its `task` is the template's name and its `after`
    /// names the producer only.
    pub task: TaskSpec,
    /// The names every row of the producer's result gives a value for:
    /// the parameters a child's body receives. Ascending. The engine
    /// stores them with the plan; the worker checks the rows against
    /// them before it reports the expansion.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<String>,
}

/// What a producer's success expands: its template and the keys, each in
/// normalization form C, unique and ascending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expanded {
    pub template: String,
    pub keys: Vec<String>,
}

impl Expanded {
    /// `keys` of any spelling and order as an expansion of `template`:
    /// normalized and sorted. `None` when a key is empty or too long, or
    /// two keys are equal after normalization.
    pub fn of(template: &str, keys: impl IntoIterator<Item = String>) -> Option<Self> {
        let mut keys: Vec<String> = keys
            .into_iter()
            .map(|key| canonical_key(&key))
            .collect::<Option<_>>()?;
        keys.sort_unstable();
        keys.windows(2)
            .all(|pair| pair[0] != pair[1])
            .then(|| Self {
                template: template.to_owned(),
                keys,
            })
    }

    pub fn is_well_formed(&self, limits: &Limits) -> bool {
        valid_template(&self.template)
            && self.keys.len() <= limits.expansion_children
            && self
                .keys
                .iter()
                .all(|key| canonical_key(key).as_deref() == Some(key))
            && self.keys.windows(2).all(|pair| pair[0] < pair[1])
    }

    pub(crate) fn digest_text(&self, text: &mut String) {
        text.push_str(&format!("\0expanded\0{}", self.template));
        for key in &self.keys {
            // A key holds any character but is length-prefixed here.
            text.push_str(&format!("\0{}:{key}", key.len()));
        }
    }

    /// Each key with its child's task key, ascending by key.
    pub fn children(&self) -> Vec<(&str, String)> {
        self.keys
            .iter()
            .map(|key| (key.as_str(), child_task(&self.template, key)))
            .collect()
    }

    /// The stored manifest: canonical JSON `{KEY: CHILD TASK}`.
    pub fn manifest(&self) -> String {
        let children: BTreeMap<&str, String> = self.children().into_iter().collect();
        serde_json::to_string(&children).expect("a manifest serializes")
    }
}

/// Parse a stored manifest: each key with its child's task key.
pub fn parse_manifest(manifest: &str) -> Option<BTreeMap<String, String>> {
    serde_json::from_str(manifest).ok()
}

/// `key` in normalization form C, or `None` when it is empty or longer
/// than [`KEY_BYTES`] there.
pub fn canonical_key(key: &str) -> Option<String> {
    let key = flow_model::expansion::nfc(key);
    (!key.is_empty() && key.len() <= KEY_BYTES).then_some(key)
}

/// The task key of the child of `template` for the normalized `key`.
pub fn child_task(template: &str, key: &str) -> String {
    let digest = blob_digest(format!("rustflow/expansion-child/v1\0{key}").as_bytes());
    let hex = digest.strip_prefix("sha256:").unwrap_or(&digest);
    format!("{template}:{}", &hex[..CHILD_HEX])
}

/// The template a task key names a child of, by its form alone:
/// `TEMPLATE:` and [`CHILD_HEX`] lowercase hex digits.
pub fn template_of(task: &str) -> Option<&str> {
    let (template, hex) = task.rsplit_once(':')?;
    (hex.len() == CHILD_HEX
        && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && !template.is_empty())
    .then_some(template)
}

/// The name limits, task groups and placement know a task by: a child's
/// template, any other task's own key.
pub fn member_name(task: &str) -> &str {
    template_of(task).unwrap_or(task)
}

fn valid_template(name: &str) -> bool {
    valid_key(name) && name.len() <= TEMPLATE_BYTES && template_of(name).is_none()
}

fn diagnostic(task: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        code: INVALID_EXPANSION,
        task: Some(task.to_owned()),
        message: message.into(),
    }
}

/// The template the accepted success of `task` expands, if any.
pub fn template_over<'a>(plan: &'a PlanSpec, task: &str) -> Option<&'a str> {
    plan.expand
        .iter()
        .find(|(_, spec)| spec.over == task)
        .map(|(name, _)| name.as_str())
}

/// What is wrong with a plan's expansion facet. A plan without one is
/// checked for the reserved child form only when it would matter: it has
/// none, so its tasks may be named anything.
pub fn problems(plan: &PlanSpec, limits: &Limits) -> Vec<Diagnostic> {
    let mut found = Vec::new();
    if plan.expand.is_empty() {
        return found;
    }
    if plan.evaluator.is_some() {
        found.push(Diagnostic {
            code: INVALID_EXPANSION,
            task: None,
            message: "an evaluator plan expands nothing".to_owned(),
        });
    }
    for task in &plan.tasks {
        if template_of(&task.task).is_some() {
            found.push(diagnostic(
                &task.task,
                "a task of a plan with an expansion is not named like a child \
                 (NAME:32 hex digits)",
            ));
        }
    }
    let mut producers: BTreeMap<&str, &str> = BTreeMap::new();
    for (name, spec) in &plan.expand {
        let template = &spec.task;
        if !valid_template(name) || template.task != *name {
            found.push(diagnostic(
                name,
                format!(
                    "a template is named by a valid key of at most {TEMPLATE_BYTES} bytes \
                     that is not shaped like a child, and its task carries that name"
                ),
            ));
            continue;
        }
        if plan.tasks.iter().any(|task| task.task == *name) {
            found.push(diagnostic(
                name,
                "a template is not also a task of the plan",
            ));
        }
        let Some(producer) = plan.tasks.iter().find(|task| task.task == spec.over) else {
            found.push(diagnostic(
                name,
                format!("the producer {} is not a task of this plan", spec.over),
            ));
            continue;
        };
        let before = found.len();
        if let Some(other) = producers.insert(spec.over.as_str(), name) {
            found.push(diagnostic(
                name,
                format!(
                    "the producer {} already expands template {other}",
                    spec.over
                ),
            ));
        }
        if template.after.is_empty()
            || template.after.iter().any(|edge| {
                edge.predecessor != spec.over
                    || !matches!(edge.kind, EdgeKind::Data | EdgeKind::Control)
            })
        {
            found.push(diagnostic(
                name,
                "a template's edges are data or control edges from its producer, at least one",
            ));
        }
        if !spec.inputs.iter().all(|input| valid_key(input))
            || !spec.inputs.windows(2).all(|pair| pair[0] < pair[1])
        {
            found.push(diagnostic(
                name,
                "a template's inputs are distinct names in ascending order",
            ));
        }
        if template.once || !template.writes.is_empty() || template.checkpoint.is_some() {
            found.push(diagnostic(
                name,
                "a template declares no once target, write scope or checkpoint",
            ));
        }
        if plan.assets.contains_key(name)
            || plan.requires.contains_key(name)
            || plan.order.contains_key(name)
            || plan.sources.contains_key(name)
            || plan.partitions.ports.contains_key(name)
            || plan.structure.bindings.contains_key(name)
        {
            found.push(diagnostic(
                name,
                "a template declares no assets, gate, order, source, partition port or \
                 structural binding",
            ));
        }
        if found.len() > before {
            continue;
        }
        // Everything a task declares is checked as a task's: the template
        // beside its producer, as a plan of the two.
        let mut pair = vec![
            TaskSpec {
                after: Vec::new(),
                ..producer.clone()
            },
            template.clone(),
        ];
        pair.sort_by(|a, b| a.task.cmp(&b.task));
        let alone = PlanSpec {
            tasks: pair,
            codecs: plan.codecs.clone(),
            ..PlanSpec::empty()
        };
        let request = plan::RunRequest {
            run: None,
            parameters: blob_digest(b""),
            deadline_at_ms: None,
            max_running: None,
            context: None,
        };
        found.extend(
            plan::validate(&alone, &request, limits)
                .into_iter()
                .filter(|problem| problem.task.as_deref() == Some(name)),
        );
    }
    found
}

/// The children a producer's success seals, and everything the sealing
/// transaction writes for them.
#[derive(Debug, Clone)]
pub struct Sealing {
    producer: String,
    children: Vec<String>,
    mutations: Vec<Mutation>,
}

impl Sealing {
    /// Overlay the new children, `ready`, on the producer's loaded
    /// dependants that hold an `expansion` edge to it, so the completion
    /// that advances them counts the children it is about to write. Their
    /// edges are inserted `pending` ([`PredecessorOutcome::Pending`]), so
    /// the completion moves each to `open` in the dependant's counts; a
    /// dependant not loaded here counts them at its next readiness load.
    pub fn overlay(&self, dependents: &mut Dependents) {
        let Dependents::Loaded(dependents) = dependents else {
            return;
        };
        for Dependent { edges, .. } in dependents {
            if edges
                .iter()
                .any(|edge| edge.predecessor == self.producer && edge.kind == EdgeKind::Expansion)
            {
                edges.extend(self.children.iter().map(|child| DependentEdge {
                    predecessor: child.clone(),
                    kind: EdgeKind::Control,
                    seen: PredecessorOutcome::Pending,
                    state: InvocationState::Ready,
                }));
            }
        }
    }

    /// What the sealing writes. The edges it inserts must precede the
    /// counts a completion writes for them, so the caller applies these
    /// first.
    pub fn mutations(self) -> Vec<Mutation> {
        self.mutations
    }
}

/// The template the stored invocation expands (`invocation.assets`).
pub fn expands(row: &InvocationRow) -> Result<Option<String>, StoreError> {
    crate::assets::TaskAssets::parse(&row.assets)
        .map(|assets| assets.expands)
        .ok_or_else(|| StoreError::Corrupt("stored asset declarations do not parse".into()))
}

/// The pure check of an outcome against the stored invocation: a success
/// of a producer carries the expansion of its template, and nothing else
/// carries one.
pub fn matches(expands: Option<&str>, envelope: &Envelope) -> bool {
    match (
        &envelope.expanded,
        envelope.status == crate::envelope::Status::Succeeded,
    ) {
        (Some(expanded), true) => expands == Some(expanded.template.as_str()),
        (None, true) => expands.is_none(),
        (expanded, false) => expanded.is_none(),
    }
}

/// What accepting `envelope` as the success of `row` seals: `None` for a
/// task that expands nothing, and for an envelope the decision refuses
/// ([`matches`]).
pub fn seal<T: Tx + ?Sized>(
    tx: &mut T,
    run: &RunRow,
    row: &InvocationRow,
    envelope: &Envelope,
    now_ms: i64,
) -> Result<Option<Sealing>, StoreError> {
    let (Some(expanded), Some(template)) = (&envelope.expanded, expands(row)?) else {
        return Ok(None);
    };
    if expanded.template != template || envelope.status != crate::envelope::Status::Succeeded {
        return Ok(None);
    }
    let corrupt = |what: &str| StoreError::Corrupt(format!("run {}: {what}", run.run));
    let plan = tx
        .load_plan(&row.id.revision)?
        .and_then(|document| PlanSpec::parse(&document))
        .ok_or_else(|| corrupt("the plan of an expansion does not parse"))?;
    let spec = plan
        .expand
        .get(&template)
        .filter(|spec| spec.over == row.id.task)
        .ok_or_else(|| corrupt("the plan lacks the template its producer expands"))?;
    let joins: Vec<&str> = plan
        .tasks
        .iter()
        .filter(|task| {
            task.after
                .iter()
                .any(|edge| edge.kind == EdgeKind::Expansion && edge.predecessor == row.id.task)
        })
        .map(|task| task.task.as_str())
        .collect();
    let children = expanded.children();
    let mut mutations = vec![Mutation::InsertExpansion(ExpansionRow {
        run: run.run.clone(),
        producer: row.id.task.clone(),
        template: template.clone(),
        commit: envelope.commit.clone(),
        children: children.len() as i64,
        manifest: expanded.manifest(),
        sealed_at_ms: now_ms,
    })];
    let (output_slots, output_contract) = plan::output_contract(&plan.stored_slots(&spec.task));
    let deadline_at_ms = match (spec.task.deadline_at_ms, run.deadline_at_ms) {
        (Some(task), Some(run)) => Some(task.min(run)),
        (task, run) => task.or(run),
    };
    let retry = spec
        .task
        .retry
        .as_ref()
        .map(|policy| serde_json::to_string(policy).expect("retry policy serializes"));
    for (_, child) in &children {
        let invocation = InvocationRow {
            id: InvocationId {
                run: run.run.clone(),
                revision: row.id.revision.clone(),
                task: child.clone(),
            },
            // Its only predecessor succeeds in this transaction.
            state: InvocationState::Ready,
            epoch: 0,
            retries_used: 0,
            not_before_ms: now_ms,
            deadline_at_ms,
            attempt_timeout_ms: spec.task.attempt_timeout_ms,
            definition: spec.task.definition.clone(),
            inputs: spec.task.inputs.clone(),
            output_contract: output_contract.clone(),
            output_slots: output_slots.clone(),
            loss_policy: spec.task.loss_policy,
            queue: spec.task.queue.clone(),
            trigger_rule: spec.task.trigger_rule,
            retry: retry.clone(),
            failure: None,
            cancel_requested: false,
            writes: plan::writes_text(&[]),
            once: false,
            placement: plan.placement_text(&template),
            checkpoint: None,
            assets: crate::assets::TaskAssets::default().text(),
            gate: plan.gate_text(&template),
        };
        // A run whose cancellation was requested while the producer ran
        // settles the children as it settled every task it found.
        let cancelled = if run.cancel_requested_at_ms.is_some() {
            crate::decide::decide_cancel(&invocation, None, now_ms)?.1
        } else {
            Vec::new()
        };
        mutations.push(Mutation::InsertInvocation(invocation));
        mutations.extend(spec.task.after.iter().map(|edge| {
            Mutation::InsertEdge(EdgeRow {
                run: run.run.clone(),
                task: child.clone(),
                predecessor: edge.predecessor.clone(),
                kind: edge.kind,
                slot: edge.slot.clone(),
                parameter: edge.parameter.clone(),
                optional: edge.optional,
                binding: edge.binding,
                // The child is inserted `ready` with zero counts and is
                // never waiting: its edge counts nowhere.
                seen: PredecessorOutcome::Pending,
            })
        }));
        mutations.extend(joins.iter().map(|join| {
            Mutation::InsertEdge(EdgeRow {
                run: run.run.clone(),
                task: (*join).to_owned(),
                predecessor: child.clone(),
                kind: EdgeKind::Control,
                slot: None,
                parameter: None,
                optional: false,
                binding: 0,
                seen: PredecessorOutcome::Pending,
            })
        }));
        mutations.extend(cancelled);
    }
    Ok(Some(Sealing {
        producer: row.id.task.clone(),
        children: children.into_iter().map(|(_, child)| child).collect(),
        mutations,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_child_is_named_by_its_template_and_normalized_key_alone() {
        let composed = Expanded::of("leaf", ["\u{e9}".to_owned(), "plain".to_owned()]).unwrap();
        let decomposed = Expanded::of("leaf", ["plain".to_owned(), "e\u{301}".to_owned()]).unwrap();
        assert_eq!(composed, decomposed);
        let children = composed.children();
        assert_eq!(children.len(), 2);
        for (_, child) in &children {
            assert_eq!(template_of(child), Some("leaf"));
            assert!(valid_key(child));
        }
        assert_ne!(children[0].1, children[1].1);
        assert_eq!(parse_manifest(&composed.manifest()).unwrap().len(), 2);
        // Two spellings of one key are one child: refused.
        assert!(Expanded::of("leaf", ["\u{e9}".to_owned(), "e\u{301}".to_owned()]).is_none());
        assert!(Expanded::of("leaf", [String::new()]).is_none());
        assert!(Expanded::of("leaf", ["k".repeat(KEY_BYTES + 1)]).is_none());
        assert_eq!(template_of("leaf"), None);
        assert_eq!(template_of("a:b"), None);
        assert_eq!(member_name(&child_task("leaf", "k")), "leaf");
        assert_eq!(member_name("leaf"), "leaf");
    }
}
