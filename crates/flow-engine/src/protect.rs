//! Scopes, once admissions, holds and their resolution: the protection
//! rules, written once for every backend.
//!
//! A write scope is reserved from dispatch until an accepted outcome or a
//! recorded release. A once-only target remembers that execution may have
//! started, by target alone. An invocation whose effects are unknown is
//! `held` with one hold row; only a recorded operator resolution moves it.

use crate::envelope::{Envelope, Status};
use crate::plan::{SlotContract, stored_writes};
use flow_model::identity::blob_digest;
use flow_model::native_task::{Deployment, InvocationId, OutcomeStatus, Rejection};
use flow_store_api::*;
use std::collections::BTreeMap;

fn corrupt<T>(what: &str) -> Result<T, StoreError> {
    Err(StoreError::Corrupt(what.into()))
}

/// The declared write scopes of a stored invocation, ascending.
pub fn scopes_of(row: &InvocationRow) -> Result<Vec<ScopeKey>, StoreError> {
    stored_writes(&row.writes).map_or_else(|| corrupt("stored write scopes do not parse"), Ok)
}

pub fn has_scopes(row: &InvocationRow) -> bool {
    row.writes != "[]"
}

/// Draws consecutive generations per scope anchor from a loaded context.
struct Generations(BTreeMap<(ScopeKind, String), i64>);

impl Generations {
    fn of(context: &ScopeContext) -> Self {
        Self(
            context
                .generations
                .iter()
                .map(|(kind, name, generation)| ((*kind, name.clone()), *generation))
                .collect(),
        )
    }

    fn next(&mut self, scope: &ScopeKey) -> Result<i64, StoreError> {
        match self.0.get_mut(&(scope.kind, scope.name.clone())) {
            Some(generation) => {
                *generation += 1;
                Ok(*generation)
            }
            None => corrupt("scope generation was not loaded with its scope"),
        }
    }

    fn store(self, touched: &[ScopeKey]) -> Vec<Mutation> {
        self.0
            .into_iter()
            .filter(|((kind, name), _)| {
                touched
                    .iter()
                    .any(|scope| scope.kind == *kind && &scope.name == name)
            })
            .map(|((kind, name), generation)| Mutation::PutScopeGeneration {
                kind,
                name,
                generation,
            })
            .collect()
    }
}

fn set_reservations(id: &InvocationId, epoch: i64, state: ReservationState) -> Mutation {
    Mutation::SetReservations {
        run: id.run.clone(),
        task: id.task.clone(),
        epoch,
        state,
    }
}

/// The once admission of every once-only target of `row`, in one state.
pub(crate) fn once_rows(
    row: &InvocationRow,
    scopes: &[ScopeKey],
    epoch: i64,
    state: OnceState,
    repeat_authorised: bool,
    admitted_at_ms: i64,
) -> Vec<Mutation> {
    // A consumer task's once targets are its applications (CAP-04): its
    // scopes, the derived target scope among them, only exclude.
    if !row.once || !crate::consumers::ports_of(row).is_empty() {
        return Vec::new();
    }
    scopes
        .iter()
        .filter(|scope| scope.kind == ScopeKind::Asset)
        .map(|scope| {
            Mutation::PutOnce(OnceRow {
                scope: scope.clone(),
                run: row.id.run.clone(),
                task: row.id.task.clone(),
                epoch,
                state,
                repeat_authorised,
                admitted_at_ms,
            })
        })
        .collect()
}

/// What admission writes for guards 10 and 12: a reservation of every
/// declared scope at a fresh generation, and the once admission of every
/// once-only target. Persisted with the attempt, before any dispatch.
pub(crate) fn admit(ctx: &ClaimContext, epoch: i64) -> Result<Vec<Mutation>, StoreError> {
    let row = &ctx.invocation;
    let scopes = scopes_of(row)?;
    if scopes.is_empty() {
        return Ok(Vec::new());
    }
    let mut mutations = Vec::new();
    if row.epoch > 0 {
        // A reservation carried through an authorised repeat ends here.
        mutations.push(set_reservations(
            &row.id,
            row.epoch,
            ReservationState::Released,
        ));
    }
    let mut generations = Generations::of(&ctx.scopes);
    for scope in &scopes {
        mutations.push(Mutation::InsertReservation(ReservationRow {
            run: row.id.run.clone(),
            task: row.id.task.clone(),
            epoch,
            generation: generations.next(scope)?,
            scope: scope.clone(),
            state: ReservationState::Reserved,
        }));
    }
    mutations.extend(generations.store(&scopes));
    mutations.extend(once_rows(
        row,
        &scopes,
        epoch,
        OnceState::Admitted,
        false,
        ctx.now_ms,
    ));
    Ok(mutations)
}

/// An accepted outcome ends the reservation. A success keeps the once
/// admission as history; a failure whose body provably never started voids it.
pub(crate) fn settle_outcome(
    row: &InvocationRow,
    started_at_ms: i64,
    status: &Status,
) -> Result<Vec<Mutation>, StoreError> {
    if !has_scopes(row) {
        return Ok(Vec::new());
    }
    let state = match status {
        Status::Succeeded => OnceState::Completed,
        Status::Failed { .. } => OnceState::Void,
    };
    let mut mutations = vec![set_reservations(
        &row.id,
        row.epoch,
        ReservationState::Released,
    )];
    mutations.extend(once_rows(
        row,
        &scopes_of(row)?,
        row.epoch,
        state,
        false,
        started_at_ms,
    ));
    Ok(mutations)
}

/// The rows of a new hold: the hold itself and its retained reservations.
pub(crate) fn open_hold(
    row: &InvocationRow,
    reason: HoldReason,
    commit: Option<&str>,
    now_ms: i64,
) -> Vec<Mutation> {
    let mut mutations = vec![Mutation::InsertHold(HoldRow {
        run: row.id.run.clone(),
        task: row.id.task.clone(),
        epoch: row.epoch,
        reason,
        commit: commit.map(str::to_owned),
        opened_at_ms: now_ms,
        state: HoldState::Open,
    })];
    if has_scopes(row) {
        mutations.push(set_reservations(&row.id, row.epoch, ReservationState::Held));
    }
    mutations
}

/// A lost attempt under `retry_safe` gives its scopes back.
pub(crate) fn release_lost(row: &InvocationRow) -> Vec<Mutation> {
    if has_scopes(row) {
        vec![set_reservations(
            &row.id,
            row.epoch,
            ReservationState::Released,
        )]
    } else {
        Vec::new()
    }
}

/// The acknowledgement an authorised repeat requires, spelled out.
pub const REPEAT_RISK: &str = "possible_overlap_and_duplicate_effects";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolve {
    /// Accept the retained result of the held dispatch without repeating it.
    ReconcileCompletion(Box<Envelope>),
    /// The held dispatch is established never to have started: eligible again.
    EstablishedNonStart,
    /// Work is stopped and assessed: release the write exclusion only. This
    /// never makes the invocation eligible.
    ReleaseExclusion,
    /// Permit one further dispatch, accepting [`REPEAT_RISK`].
    AuthoriseRepeat { risk: String },
    /// Stop future work. Unresolved exclusion and admission history stay.
    Abandon,
}

impl Resolve {
    pub fn action(&self) -> ResolutionAction {
        match self {
            Self::ReconcileCompletion(_) => ResolutionAction::ReconcileCompletion,
            Self::EstablishedNonStart => ResolutionAction::EstablishedNonStart,
            Self::ReleaseExclusion => ResolutionAction::ReleaseExclusion,
            Self::AuthoriseRepeat { .. } => ResolutionAction::AuthoriseRepeat,
            Self::Abandon => ResolutionAction::Abandon,
        }
    }
}

/// The longest `actor` a resolution records, in UTF-8 bytes.
pub const MAX_ACTOR_BYTES: usize = 128;
/// The longest `explanation` a resolution records, in UTF-8 bytes.
pub const MAX_EXPLANATION_BYTES: usize = 2048;

/// Who recorded a resolution: a name such as `alice` or `ops@example.com`.
/// Any UTF-8 text without spaces or control characters, at most
/// [`MAX_ACTOR_BYTES`] bytes.
pub fn valid_actor(actor: &str) -> bool {
    !actor.is_empty()
        && actor.len() <= MAX_ACTOR_BYTES
        && !actor.chars().any(|c| c.is_control() || c.is_whitespace())
}

/// Why a resolution was recorded: an ordinary sentence. Any UTF-8 text that
/// is not blank and has no control characters (so no line breaks), at most
/// [`MAX_EXPLANATION_BYTES`] bytes.
pub fn valid_explanation(explanation: &str) -> bool {
    !explanation.trim().is_empty()
        && explanation.len() <= MAX_EXPLANATION_BYTES
        && !explanation.chars().any(char::is_control)
}

/// One operator action on the hold of `(id, epoch)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveRequest {
    pub id: InvocationId,
    pub epoch: i64,
    pub actor: String,
    pub explanation: String,
    /// Digest of the assessment evidence. Required by every action that
    /// asserts a fact about the held dispatch: reconciliation, non-start and
    /// exclusion release.
    pub evidence: Option<String>,
    pub action: Resolve,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub record: ResolutionRow,
    /// The identical action was already recorded; nothing was written.
    pub replayed: bool,
}

/// The one audit-record encoding. Its digest identifies an exact replay.
pub fn record_digest(namespace: &str, request: &ResolveRequest) -> String {
    let (commit, outcome) = match &request.action {
        Resolve::ReconcileCompletion(envelope) => {
            (envelope.commit.clone(), envelope.outcome_digest())
        }
        _ => Default::default(),
    };
    let risk = match &request.action {
        Resolve::AuthoriseRepeat { risk } => risk.as_str(),
        _ => "",
    };
    blob_digest(
        format!(
            "rustflow/resolution/v2\0{namespace}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{commit}\0{outcome}\0{risk}",
            request.id.run,
            request.id.revision,
            request.id.task,
            request.epoch,
            request.action.action().as_str(),
            request.actor,
            request.explanation,
            request.evidence.as_deref().unwrap_or_default(),
        )
        .as_bytes(),
    )
}

/// Everything a resolution reads, loaded in one transaction.
pub struct ResolveContext<'a> {
    pub pinned: &'a Deployment,
    pub settle: &'a SettleContext,
    pub detail: &'a HoldDetail,
    /// Loaded for the invocation's declared scopes.
    pub scopes: &'a ScopeContext,
    /// The attempt that already carries the reconciled commit id, if any.
    pub commit_owner: Option<&'a AttemptRow>,
    /// A reconciled success's slices, for an invocation with partitions
    /// ([`crate::partition::completion::prepare`]).
    pub recording: Option<&'a crate::partition::completion::Recording>,
}

pub enum ResolveDecision {
    Replay(ResolutionRow),
    Record(ResolutionRow, Vec<Mutation>),
}

fn scopes_text(affected: &[(ScopeKey, i64)]) -> String {
    let rows: Vec<_> = affected
        .iter()
        .map(|(scope, generation)| {
            serde_json::json!({
                "kind": scope.kind.as_str(),
                "name": scope.name,
                "slice": scope.slice,
                "generation": generation,
            })
        })
        .collect();
    serde_json::Value::Array(rows).to_string()
}

pub fn decide_resolve(
    ctx: &ResolveContext<'_>,
    request: &ResolveRequest,
) -> Result<ResolveDecision, crate::Error> {
    let action = request.action.action();
    let digest = record_digest(&ctx.pinned.namespace, request);
    if let Some(recorded) = ctx.detail.resolutions.iter().find(|r| r.action == action) {
        return if recorded.digest == digest {
            Ok(ResolveDecision::Replay(recorded.clone()))
        } else {
            Err(Rejection::Conflict.into())
        };
    }
    let hold = &ctx.detail.hold;
    let Some(row) = &ctx.settle.invocation else {
        return Err(Rejection::Stale.into());
    };
    if hold.state != HoldState::Open {
        return Err(Rejection::Stale.into());
    }
    let now_ms = ctx.settle.now_ms;
    let id = &row.id;
    // The hold still decides its invocation: later actions that would move
    // the invocation need it held at the hold's epoch.
    let held = row.state == InvocationState::Held && row.epoch == hold.epoch;
    let attempt = ctx.settle.attempt.as_ref().filter(|attempt| {
        held && attempt.epoch == hold.epoch && attempt.state == AttemptState::Held
    });
    let cancelled = row.cancel_requested
        || ctx
            .settle
            .run
            .as_ref()
            .is_some_and(|run| run.cancel_requested_at_ms.is_some());
    let declared = scopes_of(row)?;
    let active: Vec<&ReservationRow> = ctx
        .detail
        .reservations
        .iter()
        .filter(|reservation| reservation.state != ReservationState::Released)
        .collect();
    let admitted_at_ms = |scope: &ScopeKey| {
        ctx.scopes
            .once
            .iter()
            .find(|once| &once.scope == scope)
            .map_or(now_ms, |once| once.admitted_at_ms)
    };
    let once = |state: OnceState, authorised: bool| -> Vec<Mutation> {
        declared
            .iter()
            .flat_map(|scope| {
                once_rows(
                    row,
                    std::slice::from_ref(scope),
                    hold.epoch,
                    state,
                    authorised,
                    admitted_at_ms(scope),
                )
            })
            .collect()
    };
    let needs_evidence = !matches!(
        request.action,
        Resolve::AuthoriseRepeat { .. } | Resolve::Abandon
    );
    if needs_evidence && request.evidence.is_none() {
        return Err(Rejection::Invalid.into());
    }

    let mut mutations = Vec::new();
    let mut affected = Vec::new();
    let mut generations = Generations::of(ctx.scopes);
    // Ends the retained exclusion at a new generation of every scope.
    // The limit slots the held dispatch retains end with its exclusion.
    let slots = &ctx.detail.limits;
    let mut release = |mutations: &mut Vec<Mutation>,
                       affected: &mut Vec<(ScopeKey, i64)>|
     -> Result<(), StoreError> {
        mutations.extend(crate::limits::resolve(id, slots, now_ms));
        // Nothing says how many units the held dispatch's body spent.
        mutations.extend(crate::limits::unknown_held(id, slots, now_ms));
        if active.is_empty() {
            return Ok(());
        }
        for reservation in &active {
            affected.push((
                reservation.scope.clone(),
                generations.next(&reservation.scope)?,
            ));
        }
        mutations.push(set_reservations(id, hold.epoch, ReservationState::Released));
        Ok(())
    };
    let end_attempt = |attempt: &AttemptRow| Mutation::UpdateAttempt {
        attempt: attempt.id.clone(),
        expect_state: attempt.state,
        set: AttemptUpdate {
            state: AttemptState::Expired,
            ..AttemptUpdate::of(attempt)
        },
    };
    let update = |change: &dyn Fn(&mut InvocationUpdate)| {
        let mut set = InvocationUpdate::of(row);
        change(&mut set);
        Mutation::UpdateInvocation {
            id: id.clone(),
            expect_state: row.state,
            expect_epoch: row.epoch,
            set,
        }
    };
    let event = |kind: EventKind, commit: Option<&str>| {
        Mutation::InsertEvent(EventRow {
            run: id.run.clone(),
            task: id.task.clone(),
            epoch: hold.epoch,
            kind,
            commit: commit.map(str::to_owned),
            at_ms: now_ms,
        })
    };
    let propagate = || {
        Mutation::PutPropagation(PropagationRow {
            run: id.run.clone(),
            task: id.task.clone(),
            after: None,
        })
    };
    let mut commit = None;
    // Whether the hold stays listed after this action.
    let mut open = false;
    match &request.action {
        Resolve::Abandon => {
            if !held {
                return Err(Rejection::Conflict.into());
            }
            mutations.push(update(&|set| {
                set.state = InvocationState::Cancelled;
                set.cancel_requested = true;
            }));
            mutations.push(event(EventKind::Cancelled, None));
            mutations.push(propagate());
            open = !active.is_empty() || !slots.is_empty();
        }
        Resolve::ReleaseExclusion => {
            if active.is_empty() && slots.is_empty() {
                return Err(Rejection::Conflict.into());
            }
            release(&mut mutations, &mut affected)?;
            // Not a repeat permission: the invocation is left exactly as it is.
            open = held;
        }
        Resolve::EstablishedNonStart => {
            // An accepted failure that reported a started body, or a hold
            // without a lost dispatch, contradicts "never started".
            let Some(attempt) = attempt.filter(|_| hold.reason != HoldReason::AcceptedFailure)
            else {
                return Err(Rejection::Conflict.into());
            };
            mutations.push(end_attempt(attempt));
            release(&mut mutations, &mut affected)?;
            mutations.extend(once(OnceState::Void, false));
            if cancelled {
                mutations.push(update(&|set| {
                    set.state = InvocationState::Cancelled;
                    set.cancel_requested = true;
                }));
                mutations.push(event(EventKind::Cancelled, None));
                mutations.push(propagate());
            } else {
                mutations.push(update(&|set| {
                    set.state = InvocationState::Ready;
                    set.epoch = hold.epoch + 1;
                    set.not_before_ms = now_ms;
                }));
                mutations.push(event(EventKind::Recovered, None));
            }
        }
        Resolve::AuthoriseRepeat { risk } => {
            if risk != REPEAT_RISK {
                return Err(Rejection::Invalid.into());
            }
            if !held || cancelled {
                return Err(Rejection::Conflict.into());
            }
            mutations.extend(attempt.map(end_attempt));
            // The exclusion moves to the next epoch still held, so the
            // repeat itself, and nothing else, takes the scopes next.
            release(&mut mutations, &mut affected)?;
            for (scope, generation) in &affected {
                mutations.push(Mutation::InsertReservation(ReservationRow {
                    run: id.run.clone(),
                    task: id.task.clone(),
                    epoch: hold.epoch + 1,
                    scope: scope.clone(),
                    generation: *generation,
                    state: ReservationState::Held,
                }));
            }
            mutations.extend(once(OnceState::Admitted, true));
            mutations.push(update(&|set| {
                set.state = InvocationState::Ready;
                set.epoch = hold.epoch + 1;
                set.not_before_ms = now_ms;
            }));
            mutations.push(event(EventKind::Recovered, None));
        }
        Resolve::ReconcileCompletion(envelope) => {
            let Some(attempt) = attempt.filter(|_| hold.reason != HoldReason::AcceptedFailure)
            else {
                return Err(Rejection::Conflict.into());
            };
            let Ok(slots) = serde_json::from_str::<Vec<SlotContract>>(&row.output_slots) else {
                return Err(StoreError::Corrupt("stored output slots do not parse".into()).into());
            };
            if envelope.fence != attempt.fence(&ctx.pinned.namespace)
                || envelope.status != Status::Succeeded
                || !envelope.satisfies(&slots)
                || ctx.commit_owner.is_some()
            {
                return Err(Rejection::Conflict.into());
            }
            let completion = envelope.completion();
            commit = Some(completion.commit.clone());
            mutations.push(Mutation::UpdateAttempt {
                attempt: attempt.id.clone(),
                expect_state: attempt.state,
                set: AttemptUpdate {
                    state: AttemptState::Succeeded,
                    commit: commit.clone(),
                    status: Some(OutcomeStatus::Succeeded),
                    outcome: Some(completion.outcome.clone()),
                    report: envelope.report.clone(),
                    ..AttemptUpdate::of(attempt)
                },
            });
            mutations.push(update(&|set| set.state = InvocationState::Succeeded));
            let acceptance = AcceptanceRow {
                commit: completion.commit.clone(),
                invocation: id.clone(),
                epoch: hold.epoch,
                attempt: attempt.id.clone(),
                status: OutcomeStatus::Succeeded,
                outcome: completion.outcome.clone(),
                accepted_at_ms: now_ms,
            };
            let Some(assets) = crate::assets::TaskAssets::parse(&row.assets) else {
                return Err(
                    StoreError::Corrupt("stored asset declarations do not parse".into()).into(),
                );
            };
            // A producer's reconciled success carries its expansion, which
            // the caller seals with it ([`crate::expansion::seal`]).
            if !crate::expansion::matches(assets.expands.as_deref(), envelope) {
                return Err(Rejection::Conflict.into());
            }
            let Some(recorded) =
                crate::assets::records(&assets, &acceptance, envelope, ctx.recording)
            else {
                return Err(Rejection::Conflict.into());
            };
            let settings = crate::generation::GenerationSettings::of_record(&attempt.placement);
            let observed = if settings.observed_schema {
                crate::observed::records(&acceptance, &envelope.outputs)
            } else {
                Vec::new()
            };
            mutations.push(Mutation::InsertAcceptance(acceptance));
            mutations.extend(
                envelope
                    .outputs
                    .iter()
                    .map(|output| Mutation::InsertOutput(output.row(&completion.commit))),
            );
            mutations.extend(recorded);
            mutations.extend(observed);
            mutations.push(event(EventKind::Succeeded, commit.as_deref()));
            mutations.push(propagate());
            release(&mut mutations, &mut affected)?;
            mutations.extend(once(OnceState::Completed, false));
        }
    }
    let touched: Vec<ScopeKey> = affected.iter().map(|(scope, _)| scope.clone()).collect();
    mutations.extend(generations.store(&touched));
    if !open {
        mutations.push(Mutation::CloseHold {
            run: id.run.clone(),
            task: id.task.clone(),
            epoch: hold.epoch,
        });
    }
    let record = ResolutionRow {
        run: id.run.clone(),
        task: id.task.clone(),
        epoch: hold.epoch,
        action,
        actor: request.actor.clone(),
        explanation: request.explanation.clone(),
        evidence: request.evidence.clone(),
        commit,
        scopes: scopes_text(&affected),
        digest,
        at_ms: now_ms,
    };
    mutations.push(Mutation::InsertResolution(record.clone()));
    Ok(ResolveDecision::Record(record, mutations))
}

#[cfg(test)]
mod audit_text_tests {
    use super::{valid_actor, valid_explanation};

    #[test]
    fn an_actor_is_a_name_and_an_explanation_is_a_sentence() {
        for actor in ["alice", "ops@example.com", "Zoë", &"a".repeat(128)] {
            assert!(valid_actor(actor), "{actor}");
        }
        for actor in ["", "Jane Doe", "tab\there", "nul\0", &"a".repeat(129)] {
            assert!(!valid_actor(actor), "{actor:?}");
        }
        let sentence = "Checked the warehouse: the load never started, so it is safe to abandon.";
        for explanation in [sentence, "ok", "Überprüft — kein Lauf.", &"é".repeat(1024)] {
            assert!(valid_explanation(explanation), "{explanation}");
        }
        for explanation in [
            "",
            "   ",
            "two\nlines",
            "nul\0",
            "bell\u{7}",
            &"é".repeat(1025),
        ] {
            assert!(!valid_explanation(explanation), "{explanation:?}");
        }
    }
}
