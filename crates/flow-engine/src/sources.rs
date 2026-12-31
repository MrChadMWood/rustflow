//! Sources (CAP-01, `docs/architecture/capture-consumption.md` section
//! 3.1): a capturing task polls a named source, and its accepted success
//! advances the source.
//!
//! - **Declaration.** `PlanSpec.sources` names each capturing task's
//!   source; an absent name is `FLOW.TASK` of the run's registered flow.
//!   Submission derives the write scope `source` on the name, so guard 10
//!   admits one poll of a source at a time across the deployment.
//! - **Claim.** The admission carries the source's revision and cursor
//!   ([`Grant`]), read under the scope anchor the claim holds; the
//!   attempt's placement record keeps the revision.
//! - **Complete.** A success carries a [`Capture`]. Under the scope anchor
//!   (lock 8) the completion compares the source's revision with the one
//!   delivered: on a mismatch nothing is written and the completion is
//!   refused ([`crate::Error::SourceSuperseded`]); else, in the
//!   acceptance's transaction, one `source_poll` row is inserted at the
//!   next revision and the source advanced. An empty poll lands nothing
//!   and is the fact `covered`; a reported schema is stored once under
//!   `reported/1`, and one whose digest differs from the newest reported
//!   before is the fact `changed`; a gap raises a `source_gap` event.
//! - **Reset.** An operator's reset writes a `reset` poll the same way,
//!   expecting the revision it names.

use crate::Error;
use crate::plan::{Diagnostic, PlanSpec, WriteScope};
use flow_model::native_task::{Rejection, valid_key};
use flow_store_api::partitions::Coverage;
use flow_store_api::sources::{
    CaptureMutation, MAX_CURSOR, MAX_DOCUMENT, MAX_SOURCE_NAME, PollCoverage, SourcePollRow,
    SourceRow,
};
use flow_store_api::{
    AttemptRow, CompletionContext, EventKind, EventRow, Mutation, ObservedSchemaRow, ScopeKey,
    ScopeKind, Tx,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

/// The completion of a capturing task whose source moved since its claim
/// (an operator reset). Nothing was written; the worker fails the attempt
/// with [`FAILURE_SOURCE_SUPERSEDED`] and the retry policy applies. Also
/// a reset that expects another revision.
pub const SOURCE_SUPERSEDED: &str = "SOURCE_SUPERSEDED";
/// The failure class of a superseded poll.
pub const FAILURE_SOURCE_SUPERSEDED: &str = "source_superseded";
/// A capturing task without a source name in a run of no registered flow,
/// so `FLOW.TASK` names nothing.
pub const SOURCE_NAME_REQUIRED: &str = "SOURCE_NAME_REQUIRED";
/// A source declaration the plan cannot hold.
pub const INVALID_SOURCE: &str = "INVALID_SOURCE";
/// A reset of a source no poll or reset has made.
pub const SOURCE_UNKNOWN: &str = "SOURCE_UNKNOWN";
/// A reset whose cursor, actor or reason is out of bounds.
pub const SOURCE_RESET_INVALID: &str = "SOURCE_RESET_INVALID";
/// Most fields of one reported schema.
pub const MAX_SCHEMA_FIELDS: usize = 4096;
/// Longest field name or type of a reported schema, in bytes.
pub const MAX_SCHEMA_NAME: usize = 1024;
/// Most polls one page lists.
pub const MAX_POLL_PAGE: u32 = 1000;
/// Longest reset actor and reason, in bytes (as `rflow streams` marks).
const MAX_ACTOR: usize = 256;
const MAX_REASON: usize = 2048;

/// One task's source declaration (`PlanSpec.sources`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSpec {
    /// The parameter the body receives its source in (the one whose
    /// default is `source(...)`, or YAML `inputs: {P: {source: NAME}}`).
    pub parameter: String,
    /// `None`: `FLOW.TASK` of the run's registered flow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// What the claim delivers to a capturing task's body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub name: String,
    /// 0 before the source's first poll.
    pub revision: i64,
    pub cursor: Option<String>,
}

/// What a capturing task's success reports of its poll
/// (`Envelope.capture`). Part of the outcome digest when present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capture {
    /// `Batch` or `Empty`; never `Reset`.
    pub coverage: PollCoverage,
    /// The cursor after the poll; `None` clears it.
    pub cursor: Option<String>,
    /// Canonical JSON the task chose (a window, offsets).
    pub range: Option<String>,
    /// Canonical JSON: what the source no longer holds.
    pub gap: Option<String>,
    /// The reported schema: `(field, type)` in the order given.
    pub schema: Option<Vec<(String, String)>>,
}

fn document_ok(doc: &Option<String>) -> bool {
    doc.as_ref().is_none_or(|text| {
        (2..=MAX_DOCUMENT).contains(&text.len()) && serde_json::from_str::<Json>(text).is_ok()
    })
}

impl Capture {
    pub fn is_well_formed(&self) -> bool {
        self.coverage != PollCoverage::Reset
            && self.cursor.as_ref().is_none_or(|c| c.len() <= MAX_CURSOR)
            && document_ok(&self.range)
            && document_ok(&self.gap)
            && self.schema.as_ref().is_none_or(|fields| {
                fields.len() <= MAX_SCHEMA_FIELDS
                    && fields.iter().all(|(name, ty)| {
                        !name.is_empty()
                            && name.len() <= MAX_SCHEMA_NAME
                            && !ty.is_empty()
                            && ty.len() <= MAX_SCHEMA_NAME
                    })
            })
    }

    /// The canonical `reported/1` schema text.
    pub fn schema_body(&self) -> Option<String> {
        let fields = self.schema.as_ref()?;
        let fields: Vec<Json> = fields
            .iter()
            .map(|(name, ty)| json!({"name": name, "type": ty}))
            .collect();
        Some(json!({"format": "reported/1", "fields": fields}).to_string())
    }

    pub(crate) fn digest_text(&self, text: &mut String) {
        text.push_str(&format!("\0capture\0{}", self.coverage.as_str()));
        for (word, value) in [
            ("cursor", &self.cursor),
            ("range", &self.range),
            ("gap", &self.gap),
        ] {
            if let Some(value) = value {
                text.push_str(&format!("\0{word}\0{value}"));
            }
        }
        if let Some(body) = self.schema_body() {
            text.push_str(&format!("\0schema\0{body}"));
        }
    }
}

/// The plan's source problems: a declaration names a task of the plan, a
/// valid name, and no evaluator; no task declares a `source` scope itself.
fn valid_parameter(parameter: &str) -> bool {
    let mut chars = parameter.chars();
    parameter.len() <= 64
        && chars
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|next| next.is_ascii_alphanumeric() || next == '_')
}

pub(crate) fn problems(plan: &PlanSpec) -> Vec<Diagnostic> {
    let mut found = Vec::new();
    let refused = |task: &str, message: String| Diagnostic {
        code: INVALID_SOURCE,
        task: Some(task.to_owned()),
        message,
    };
    for (task, spec) in &plan.sources {
        if !plan.tasks.iter().any(|known| known.task == *task) {
            found.push(refused(
                task,
                format!("source of {task}, which is not a task"),
            ));
        }
        if spec
            .name
            .as_deref()
            .is_some_and(|name| !valid_key(name) || name.len() > MAX_SOURCE_NAME)
        {
            found.push(refused(
                task,
                "a source name is 1 to 128 letters, digits and `_-.:`".to_owned(),
            ));
        }
        if !valid_parameter(&spec.parameter) {
            found.push(refused(
                task,
                "a source parameter is an ASCII identifier of 1 to 64 characters".to_owned(),
            ));
        }
        if plan.evaluator.is_some() {
            found.push(refused(task, "an evaluator does not capture".to_owned()));
        }
    }
    for task in &plan.tasks {
        if task
            .writes
            .iter()
            .any(|scope| scope.kind == ScopeKind::Source)
        {
            found.push(refused(
                &task.task,
                "a source scope is derived from the task's source, never declared".to_owned(),
            ));
        }
    }
    found
}

/// The derived `source` write scope of each capturing task of a run of
/// `flow`.
pub(crate) fn scopes(
    plan: &PlanSpec,
    flow: Option<&str>,
) -> Result<BTreeMap<String, WriteScope>, Error> {
    let mut out = BTreeMap::new();
    for (task, spec) in &plan.sources {
        let name = match (&spec.name, flow) {
            (Some(name), _) => name.clone(),
            (None, Some(flow)) => format!("{flow}.{task}"),
            (None, None) => {
                return Err(Error::Invalid(vec![Diagnostic {
                    code: SOURCE_NAME_REQUIRED,
                    task: Some(task.clone()),
                    message: format!(
                        "{task} captures from the derived source FLOW.{task}, and this run is of \
                         no registered flow: name the source (source(\"NAME\")), or run the flow \
                         the project applied"
                    ),
                }]));
            }
        };
        if !valid_key(&name) || name.len() > MAX_SOURCE_NAME {
            return Err(Error::Invalid(vec![Diagnostic {
                code: INVALID_SOURCE,
                task: Some(task.clone()),
                message: format!("the derived source name {name} is longer than 128 bytes"),
            }]));
        }
        out.insert(
            task.clone(),
            WriteScope {
                kind: ScopeKind::Source,
                name,
                slice: String::new(),
            },
        );
    }
    Ok(out)
}

/// The source a stored invocation polls: its derived scope's name.
fn polled(writes: &str) -> Option<String> {
    let scopes: Vec<WriteScope> = serde_json::from_str(writes).ok()?;
    scopes
        .into_iter()
        .find(|scope| scope.kind == ScopeKind::Source)
        .map(|scope| scope.name)
}

/// The source and revision an attempt's claim delivered.
fn granted(attempt: &AttemptRow) -> Option<(String, i64)> {
    let record: Json = serde_json::from_str(&attempt.placement).ok()?;
    let source = record.get("source")?;
    Some((
        source.get("name")?.as_str()?.to_owned(),
        source.get("revision")?.as_i64()?,
    ))
}

/// The claim of a capturing invocation: read its source under the scope
/// anchor the claim holds, and record the revision in the attempt.
pub(crate) fn grant<T: Tx + ?Sized>(
    tx: &mut T,
    writes: &str,
    mutations: &mut [Mutation],
) -> Result<Option<Grant>, Error> {
    let Some(name) = polled(writes) else {
        return Ok(None);
    };
    let row = tx.load_source(&name, false)?;
    let grant = Grant {
        revision: row.as_ref().map_or(0, |row| row.revision),
        cursor: row.and_then(|row| row.cursor),
        name,
    };
    for mutation in mutations.iter_mut() {
        if let Mutation::InsertAttempt(attempt) = mutation {
            let mut record: Json = serde_json::from_str(&attempt.placement)
                .map_err(|_| flow_store_api::StoreError::Corrupt("attempt placement".into()))?;
            record["source"] = json!({"name": grant.name, "revision": grant.revision});
            attempt.placement = record.to_string();
        }
    }
    Ok(Some(grant))
}

fn superseded(name: &str, expected: i64, found: i64) -> Error {
    Error::SourceSuperseded(format!(
        "{SOURCE_SUPERSEDED}: source {name} is at revision {found}, not {expected}; \
         nothing was written"
    ))
}

/// The writes of an accepted capturing success, added to its acceptance's
/// `mutations`. `Err` writes nothing: a success of a capturing task
/// without a capture (or a capture of any other task) is invalid, and a
/// source that moved since the claim is superseded.
pub(crate) fn accept<T: Tx + ?Sized>(
    tx: &mut T,
    ctx: &CompletionContext,
    capture: Option<&Capture>,
    mutations: &mut Vec<Mutation>,
) -> Result<(), Error> {
    let Some(acceptance) = mutations.iter().find_map(|mutation| match mutation {
        Mutation::InsertAcceptance(row)
            if row.status == flow_model::native_task::OutcomeStatus::Succeeded =>
        {
            Some(row.clone())
        }
        _ => None,
    }) else {
        return Ok(());
    };
    let attempt = ctx
        .attempt
        .as_ref()
        .filter(|row| row.id == acceptance.attempt);
    let (name, expected) = match (attempt.and_then(granted), capture) {
        (None, None) => return Ok(()),
        (Some(grant), Some(_)) => grant,
        _ => return Err(Rejection::Invalid.into()),
    };
    let capture = capture.expect("matched above");
    let landed = mutations
        .iter()
        .filter(|mutation| {
            matches!(mutation, Mutation::InsertMaterialization(row)
                if row.commit == acceptance.commit && row.coverage == Coverage::Value)
        })
        .count() as i64;
    if capture.coverage == PollCoverage::Empty && landed > 0 {
        return Err(Rejection::Invalid.into());
    }
    let key = ScopeKey {
        kind: ScopeKind::Source,
        name: name.clone(),
        slice: String::new(),
    };
    tx.load_scopes(&[key], true)?;
    let stored = tx.load_source(&name, true)?;
    let revision = stored.as_ref().map_or(0, |row| row.revision);
    if revision != expected {
        return Err(superseded(&name, expected, revision));
    }
    let digest = capture.schema_body().map(|body| {
        let digest = crate::observed::schema_digest(&body);
        mutations.push(Mutation::InsertObservedSchema(ObservedSchemaRow {
            digest: digest.clone(),
            format: "reported/1".to_owned(),
            body,
        }));
        digest
    });
    let previous = stored.as_ref().and_then(|row| row.schema_digest.clone());
    let changed = digest.is_some() && digest != previous;
    let id = &acceptance.invocation;
    let now_ms = ctx.now_ms;
    mutations.push(Mutation::Capture(CaptureMutation::PutSource {
        expect_revision: stored.as_ref().map(|row| row.revision),
        row: SourceRow {
            name: name.clone(),
            revision: revision + 1,
            cursor: capture.cursor.clone(),
            flow: ctx.run.as_ref().and_then(|run| run.flow.clone()),
            task: Some(id.task.clone()),
            schema_digest: digest.clone().or(previous),
            created_at_ms: stored.as_ref().map_or(now_ms, |row| row.created_at_ms),
            changed_at_ms: now_ms,
        },
    }));
    mutations.push(Mutation::Capture(CaptureMutation::InsertPoll(
        SourcePollRow {
            source: name,
            revision: revision + 1,
            coverage: capture.coverage,
            commit: Some(acceptance.commit.clone()),
            run: Some(id.run.clone()),
            task: Some(id.task.clone()),
            epoch: Some(acceptance.epoch),
            cursor: capture.cursor.clone(),
            range: capture.range.clone(),
            gap: capture.gap.clone(),
            schema_digest: digest,
            schema_changed: changed,
            landed,
            actor: None,
            reason: None,
            accepted_at_ms: now_ms,
        },
    )));
    if capture.gap.is_some() {
        mutations.push(Mutation::InsertEvent(EventRow {
            run: id.run.clone(),
            task: id.task.clone(),
            epoch: acceptance.epoch,
            kind: EventKind::SourceGap,
            commit: Some(acceptance.commit.clone()),
            at_ms: now_ms,
        }));
    }
    Ok(())
}

/// The evidence facts of a poll a success wrote: `covered` for an empty
/// poll, `changed` for a changed reported schema.
pub fn facts(poll: &SourcePollRow) -> Vec<crate::evidence::Fact> {
    let mut facts = Vec::new();
    if poll.coverage == PollCoverage::Empty {
        facts.push(crate::evidence::Fact::Covered);
    }
    if poll.schema_changed {
        facts.push(crate::evidence::Fact::Changed);
    }
    facts
}

/// The poll an accepted commit's mutations insert, if any.
pub(crate) fn written<'a>(mutations: &'a [Mutation], commit: &str) -> Option<&'a SourcePollRow> {
    mutations.iter().find_map(|mutation| match mutation {
        Mutation::Capture(CaptureMutation::InsertPoll(row))
            if row.commit.as_deref() == Some(commit) =>
        {
            Some(row)
        }
        _ => None,
    })
}

/// An operator's reset of a source (`rflow sources reset`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetRequest {
    pub name: String,
    /// `None` clears the cursor.
    pub cursor: Option<String>,
    pub expect_revision: i64,
    pub actor: String,
    pub reason: Option<String>,
}

impl ResetRequest {
    fn problem(&self) -> Option<String> {
        let line = |text: &str| !text.chars().any(char::is_control);
        if !valid_key(&self.name) {
            return Some("give a source name".into());
        }
        if self.cursor.as_ref().is_some_and(|c| c.len() > MAX_CURSOR) {
            return Some(format!("a cursor is at most {MAX_CURSOR} bytes"));
        }
        if self.actor.is_empty()
            || self.actor.len() > MAX_ACTOR
            || !line(&self.actor)
            || self.actor.contains(' ')
        {
            return Some(
                "--actor is a name without spaces or control characters, at most 256 bytes".into(),
            );
        }
        if self
            .reason
            .as_ref()
            .is_some_and(|reason| reason.is_empty() || reason.len() > MAX_REASON || !line(reason))
        {
            return Some("--reason is one line of text, at most 2048 bytes".into());
        }
        if self.expect_revision < 0 {
            return Some("--expect-revision is the revision `rflow sources show` prints".into());
        }
        None
    }
}

fn refused(code: &'static str, message: String) -> Error {
    Error::Invalid(vec![Diagnostic {
        code,
        task: None,
        message,
    }])
}

/// The reset's writes: the source at the next revision with the new
/// cursor, and its `reset` poll. Under the scope anchor (lock 8).
pub(crate) fn reset<T: Tx + ?Sized>(
    tx: &mut T,
    request: &ResetRequest,
    now_ms: i64,
) -> Result<(SourcePollRow, Vec<Mutation>), Error> {
    if let Some(problem) = request.problem() {
        return Err(refused(SOURCE_RESET_INVALID, problem));
    }
    let key = ScopeKey {
        kind: ScopeKind::Source,
        name: request.name.clone(),
        slice: String::new(),
    };
    tx.load_scopes(&[key], true)?;
    let Some(stored) = tx.load_source(&request.name, true)? else {
        return Err(refused(
            SOURCE_UNKNOWN,
            format!(
                "no source {} in this deployment; see `rflow sources list`",
                request.name
            ),
        ));
    };
    if stored.revision != request.expect_revision {
        return Err(refused(
            SOURCE_SUPERSEDED,
            format!(
                "source {} is at revision {}, not {}; nothing was written",
                request.name, stored.revision, request.expect_revision
            ),
        ));
    }
    let poll = SourcePollRow {
        source: request.name.clone(),
        revision: stored.revision + 1,
        coverage: PollCoverage::Reset,
        commit: None,
        run: None,
        task: None,
        epoch: None,
        cursor: request.cursor.clone(),
        range: None,
        gap: None,
        schema_digest: None,
        schema_changed: false,
        landed: 0,
        actor: Some(request.actor.clone()),
        reason: request.reason.clone(),
        accepted_at_ms: now_ms,
    };
    let mutations = vec![
        Mutation::Capture(CaptureMutation::PutSource {
            expect_revision: Some(stored.revision),
            row: SourceRow {
                revision: stored.revision + 1,
                cursor: request.cursor.clone(),
                changed_at_ms: now_ms,
                ..stored
            },
        }),
        Mutation::Capture(CaptureMutation::InsertPoll(poll.clone())),
    ];
    Ok((poll, mutations))
}

/// One source and its newest polls (`rflow sources show`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceView {
    pub row: SourceRow,
    /// Newest first.
    pub polls: Vec<SourcePollRow>,
    /// The `reported/1` body of the newest reported schema.
    pub schema: Option<String>,
}

impl<S: flow_store_api::Store> crate::Engine<S> {
    /// Up to `limit` sources named after `after`, ascending. Locks nothing.
    pub fn list_sources(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> crate::Result<Vec<SourceRow>> {
        crate::require(
            after.is_none_or(valid_key)
                && (1..=flow_model::native_task::MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(flow_store_api::Intent::Read)?;
        Ok(tx.load_sources(after, limit)?)
    }

    /// One source with its `polls` newest polls, or `None`. Locks nothing.
    pub fn show_source(&mut self, name: &str, polls: u32) -> crate::Result<Option<SourceView>> {
        crate::require(valid_key(name) && (1..=MAX_POLL_PAGE).contains(&polls))?;
        let mut tx = self.store.begin(flow_store_api::Intent::Read)?;
        let Some(row) = tx.load_source(name, false)? else {
            return Ok(None);
        };
        let polls = tx.load_source_polls(name, None, polls)?;
        let schema = match &row.schema_digest {
            Some(digest) => tx.load_observed_schema(digest)?.map(|schema| schema.body),
            None => None,
        };
        Ok(Some(SourceView { row, polls, schema }))
    }

    /// Up to `limit` polls of `name` below revision `before`, newest first.
    pub fn source_polls(
        &mut self,
        name: &str,
        before: Option<i64>,
        limit: u32,
    ) -> crate::Result<Option<Vec<SourcePollRow>>> {
        crate::require(valid_key(name) && (1..=MAX_POLL_PAGE).contains(&limit))?;
        let mut tx = self.store.begin(flow_store_api::Intent::Read)?;
        if tx.load_source(name, false)?.is_none() {
            return Ok(None);
        }
        Ok(Some(tx.load_source_polls(name, before, limit)?))
    }

    /// Reset a source's cursor as an operator, expecting its revision: one
    /// `reset` poll at the next revision. Refused with
    /// [`SOURCE_SUPERSEDED`] when the source is at another revision.
    pub fn reset_source(&mut self, request: &ResetRequest) -> crate::Result<SourcePollRow> {
        crate::automation::recovery::refuse_evaluator_actor(&request.actor)?;
        let mut tx = self.store.begin(flow_store_api::Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let (poll, mutations) = reset(&mut tx, request, now_ms)?;
        tx.apply(mutations)?;
        crate::committed(tx)?;
        Ok(poll)
    }
}
