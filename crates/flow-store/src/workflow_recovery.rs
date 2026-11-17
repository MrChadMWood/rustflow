//! One-shot terminal publication from closed evidence. Never resumes execution
//! under an old expiry policy and never returns an execution-capable Store.
use super::*;

#[cfg(test)]
#[path = "authority_lane_author_tests.rs"]
mod authority_lane_author_tests;
use std::collections::BTreeSet;

const KIND: &str = "WORKFLOW_FINALIZATION_RECOVERED";
const GENERATIONS_KIND: &str = "WORKFLOW_GENERATIONS_FINALIZATION_RECOVERED";

fn generation_roles(initial: &WorkflowInitialView) -> bool {
    initial
        .get("declared_expansions")
        .is_some_and(|roles| roles["format_version"] == 2)
}

/// Inspect both authority lanes before any absence or legacy fallback. An
/// immutable publication preceding a later finalization remains legitimate;
/// publications after its evidence cut must reference that exact authority.
fn authority_lane(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<Option<(i64, Value)>, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut statement = c.prepare("SELECT sequence,kind FROM facts WHERE entity_id=?1 AND kind IN (?2,?3) ORDER BY sequence LIMIT 2").map_err(db_error)?;
    let rows = statement
        .query_map(params![workflow, KIND, GENERATIONS_KIND], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    if rows.len() > 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let Some((sequence, kind)) = rows.first() else {
        return Ok(None);
    };
    if kind
        != if generation_roles(initial) {
            GENERATIONS_KIND
        } else {
            KIND
        }
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = file_outputs::read_fact(c, p, *sequence, kind, workflow)?;
    let terminal = number(&body["terminal_sequence"])?;
    let cut = number(&body["evidence_cut"])?;
    let families = body["family_publications"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    let expected_terminal = sequence
        .checked_add(i64::try_from(families.len()).map_err(|_| Error("RESOURCE_LIMIT"))?)
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let closed:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM workflows WHERE command_id=?1 AND terminal_sequence=?2) AND EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND sequence=?2 AND kind='WORKFLOW_COMPLETED')",
        params![workflow,terminal],|row|row.get(0)).map_err(db_error)?;
    if cut.checked_add(2) != Some(*sequence) || terminal != expected_terminal || !closed {
        return Err(Error("CORRUPT_STORE"));
    }
    let terminal_body = file_outputs::read_fact(c, p, terminal, "WORKFLOW_COMPLETED", workflow)?;
    let bytes = canonical(&body, p)?;
    read_operation::step(c, bytes.len())?;
    let reference = object!({"committed_sequence":body["committed_sequence"],"digest":identity::blob_digest(&bytes)});
    if terminal_body.get("recovery") != Some(&reference) {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some((*sequence, body)))
}

pub(super) fn require_no_orphan(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<(), Error> {
    if authority_lane(c, p, initial)?.is_some() {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn require_no_authority(c: &Connection, workflow: &str) -> Result<(), Error> {
    let present: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN (?2,?3))",
            params![workflow, KIND, GENERATIONS_KIND],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if present {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Presence only selects a fresh terminal proof, never grants authority. The
/// lane check is intentionally shallower than PublicationAuthority::read.
pub(super) fn has_authority_lane(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<bool, Error> {
    authority_lane(c, p, initial).map(|lane| lane.is_some())
}

#[cfg(test)]
pub(super) fn check_authority_lane(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<(), Error> {
    authority_lane(c, p, initial).map(|_| ())
}

fn require_generations(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !extended(c, p)?
        || !expansion_families::capability(c, p, "workflow-declared-expansion-generations")?
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static SHORT_BATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static EXHAUST_PREPARATION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static LAST_BATCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn number(value: &Value) -> Result<i64, Error> {
    let text = value.as_str().ok_or(Error("CORRUPT_STORE"))?;
    let value = flow_model::worker::unsigned(text).map_err(|_| Error("CORRUPT_STORE"))?;
    i64::try_from(value).map_err(|_| Error("CORRUPT_STORE"))
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let workspace: String = c
        .query_row(
            "SELECT workspace_id FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::FINALIZATION_RECOVERY)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn extended(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    let genesis = invocation_budgets::contracts(c, p)?;
    Ok(genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::CLOSED_FINALIZATION_RECOVERY)
        == Some(&object!(1)))
}

/// Historical evidence only: never observes a live clock, renews a budget or
/// makes this publication owner an execution-segment owner.
fn predecessor(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    cut: i64,
) -> Result<(i64, Option<Value>, Option<Value>), Error> {
    if let Some(policy) = initial["command"]["arguments"].get("invocation_policy")
        && flow_model::invocation_budget::InvocationPolicy::parse(policy, p)?.permits_recovery()
    {
        let segment = invocation_segments::at_cut(c, p, initial, cut)?;
        let publication = task_publication::predecessor(c, p, initial, cut)?;
        return Ok((
            publication
                .as_ref()
                .map_or(segment.generation, |publication| publication.0),
            if segment.index > 1 {
                Some(segment.reference)
            } else {
                None
            },
            publication.map(|publication| publication.1),
        ));
    }
    Ok((number(&initial["owner_generation"])?, None, None))
}

/// Validated publication authority, separate from original execution provenance.
/// Only the private preparation path may construct an uncommitted authority.
pub(super) struct PublicationAuthority {
    body: Value,
    reference: Value,
    cut: i64,
}

impl PublicationAuthority {
    fn prepared(body: Value, p: &OperationalProfile) -> Result<Self, Error> {
        let cut = number(&body["evidence_cut"])?;
        let reference = object!({"committed_sequence":body["committed_sequence"],"digest":identity::blob_digest(&canonical(&body,p)?)});
        Ok(Self {
            body,
            reference,
            cut,
        })
    }

    pub(super) fn evidence_cut(&self) -> i64 {
        self.cut
    }

    pub(super) fn decorate(&self, body: &mut Value) {
        body["owner_generation"] = self.body["owner_generation"].clone();
        body["recovery"] = self.reference.clone();
    }

    pub(super) fn read(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        publication: &Value,
        command: &str,
        sequence: i64,
    ) -> Result<Option<Self>, Error> {
        Self::read_view(
            c,
            p,
            initial,
            json::FieldRead::Value(publication),
            command,
            sequence,
        )
    }

    pub(super) fn read_view(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        publication: json::FieldRead<'_>,
        command: &str,
        sequence: i64,
    ) -> Result<Option<Self>, Error> {
        let lane = authority_lane(c, p, initial)?;
        let Some(reference) = publication.member("recovery")? else {
            if let Some((_, body)) = lane
                && sequence > number(&body["evidence_cut"])?
            {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(None);
        };
        require(c, p)?;
        let (count, [committed, digest]) = reference.members(["committed_sequence", "digest"])?;
        if count != Some(2) || committed.is_none() || digest.is_none() {
            return Err(Error("CORRUPT_STORE"));
        }
        let committed = committed.ok_or(Error("CORRUPT_STORE"))?;
        let text = committed.text(Error("CORRUPT_STORE"))?;
        let recovery_sequence =
            flow_model::worker::unsigned(&text).map_err(|_| Error("CORRUPT_STORE"))?;
        let recovery_sequence =
            i64::try_from(recovery_sequence).map_err(|_| Error("CORRUPT_STORE"))?;
        let (lane_sequence, body) = lane.ok_or(Error("CORRUPT_STORE"))?;
        if lane_sequence != recovery_sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        let workflow = initial["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let generations = generation_roles(initial);
        if generations {
            require_generations(c, p)?;
        }
        let kind = if generations { GENERATIONS_KIND } else { KIND };
        // authority_lane just authenticated this exact selected fact (including
        // its canonical body/digest and terminal linkage) in this read interval.
        // Keep that actual body for the remaining whole-authority checks rather
        // than loading the identical fact a second time.
        let extension = body.get("closure_kind").is_some();
        let mut fields = vec![
            "kind",
            "mode",
            "workflow_id",
            "request_digest",
            "run_id",
            "seal_id",
            "incarnation",
            "original_owner_generation",
            "previous_owner_generation",
            "owner_generation",
            "evidence_cut",
            "committed_sequence",
            "family_publications",
            "terminal_sequence",
        ];
        if generations {
            fields.retain(|field| *field != "seal_id");
            fields.extend(["plan_digest", "seal_refs"]);
            if !extension || body["closure_kind"] != "DECLARED_EXPANSION_GENERATIONS:1" {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        if extension {
            if !extended(c, p)? {
                return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
            }
            if !generations
                && !matches!(
                    body["closure_kind"].as_str(),
                    Some("ORDINARY:1" | "SEALED_EXPANSION:1")
                )
            {
                return Err(Error("CORRUPT_STORE"));
            }
            fields.push("closure_kind");
            if body.get("previous_execution_segment").is_some() {
                fields.push("previous_execution_segment");
            }
            if body.get("previous_task_publication").is_some() {
                fields.push("previous_task_publication");
            }
        }
        exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let authority = Self::prepared(body, p)?;
        let body = &authority.body;
        let previous = number(&body["previous_owner_generation"])?;
        let generation = number(&body["owner_generation"])?;
        let terminal = number(&body["terminal_sequence"])?;
        let (expected_previous, previous_segment, previous_publication) = if extension {
            predecessor(c, p, initial, authority.cut)?
        } else {
            (number(&initial["owner_generation"])?, None, None)
        };
        if !reference.equals_value(&authority.reference)?
            || body["kind"] != kind
            || body["mode"] != "FINALIZATION_ONLY"
            || body["workflow_id"] != workflow
            || body["request_digest"] != initial["request_digest"]
            || body["run_id"] != initial["records"]["run"]["record_id"]
            || body["incarnation"] != initial["incarnation"]
            || body["original_owner_generation"] != initial["owner_generation"]
            || previous != expected_previous
            || body.get("previous_execution_segment") != previous_segment.as_ref()
            || body.get("previous_task_publication") != previous_publication.as_ref()
            || previous.checked_add(1) != Some(generation)
            || authority.cut < number(&initial["committed_sequence"])?
            || authority.cut.checked_add(2) != Some(recovery_sequence)
            || !committed.equals_value(&body["committed_sequence"])?
            || match publication.member("owner_generation")? {
                Some(actual) => !actual.equals_value(&body["owner_generation"])?,
                None => !body["owner_generation"].is_null(),
            }
            || sequence <= recovery_sequence
            || sequence > terminal
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let generation_closure = if generations {
            Some(expansion_publication::generation_closure(
                c,
                p,
                initial,
                authority.cut,
            )?)
        } else {
            None
        };
        let seal = if generations {
            None
        } else {
            match expansion_publication::recovery_seal(c, p, workflow) {
                Ok(seal) => Some(seal),
                Err(Error("EXPANSION_SEAL_NOT_FOUND"))
                    if extension && body["closure_kind"] == "ORDINARY:1" =>
                {
                    None
                }
                Err(Error("EXPANSION_SEAL_NOT_FOUND")) if extension => {
                    return Err(Error("CORRUPT_STORE"));
                }
                Err(error) => return Err(error),
            }
        };
        if let Some(closure) = &generation_closure
            && (body["plan_digest"] != *closure.plan_digest()
                || body["seal_refs"] != *closure.references())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if let Some(seal) = &seal {
            if body["seal_id"] != seal["record_id"]
                || (extension && body["closure_kind"] != "SEALED_EXPANSION:1")
            {
                return Err(Error("CORRUPT_STORE"));
            }
        } else if !generations && body["seal_id"] != Value::Null {
            return Err(Error("CORRUPT_STORE"));
        }
        let count: i64 = {
            c.query_row("SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN (?2,?3) LIMIT 2)",
                params![workflow,KIND,GENERATIONS_KIND],|row|row.get(0)).map_err(db_error)?
        };
        let acquired = file_outputs::read_fact(
            c,
            p,
            recovery_sequence - 1,
            "OWNER_ACQUIRED",
            initial["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let anchor: bool = c
            .query_row(
                "SELECT owner_generation=?2 FROM facts WHERE sequence=?1",
                params![recovery_sequence - 1, generation],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let terminal_matches:bool = c.query_row("SELECT EXISTS(SELECT 1 FROM workflows w JOIN facts f ON f.sequence=w.terminal_sequence WHERE w.command_id=?1 AND w.terminal_sequence=?2 AND f.kind='WORKFLOW_COMPLETED' AND f.entity_id=?1 AND f.owner_generation=?3)",params![workflow,terminal,generation],|row|row.get(0)).map_err(db_error)?;
        if count != 1
            || !anchor
            || acquired != object!({"generation":generation.to_string()})
            || !terminal_matches
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let families = body["family_publications"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let mut seen = BTreeSet::new();
        let mut expected = recovery_sequence;
        let mut selected = command == workflow && sequence == terminal;
        let mut generation_targets = Vec::new();
        if let Some(closure) = &generation_closure {
            for seal in closure.seals() {
                for member in seal["payload"]["templates"]
                    .as_array()
                    .ok_or(Error("CORRUPT_STORE"))?
                {
                    let id = member["command_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    let sequences = {
                        let mut statement = c.prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 2").map_err(db_error)?;
                        statement
                            .query_map(params![id, expansion_families::KIND], |row| {
                                row.get::<_, i64>(0)
                            })
                            .map_err(db_error)?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(db_error)?
                    };
                    if sequences.len() != 1 {
                        return Err(Error("CORRUPT_STORE"));
                    }
                    if sequences[0] > authority.cut {
                        generation_targets.push((
                            id,
                            member["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?,
                            sequences[0],
                        ));
                    }
                }
            }
            if generation_targets.len() != families.len() {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        for (index, family) in families.iter().enumerate() {
            exact_fields(
                family.as_object().ok_or(Error("CORRUPT_STORE"))?,
                &["command_id", "committed_sequence"],
            )
            .map_err(|_| Error("CORRUPT_STORE"))?;
            expected = expected.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            let id = family["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let member_matches = if generations {
                generation_targets
                    .get(index)
                    .is_some_and(|(target, _, actual)| *target == id && *actual == expected)
            } else {
                seal.as_ref().ok_or(Error("CORRUPT_STORE"))?["payload"]["templates"]
                    .as_array()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .iter()
                    .any(|member| member["command_id"] == id)
            };
            if number(&family["committed_sequence"])? != expected
                || !seen.insert(id)
                || !member_matches
            {
                return Err(Error("CORRUPT_STORE"));
            }
            selected |= command == id && sequence == expected;
            if generations {
                let path = generation_targets[index].1;
                let binding = expansion_publication::template_binding(c, p, workflow, path)?;
                let body = expansion_families::derive_for_publication(
                    c,
                    p,
                    initial,
                    &binding,
                    expected,
                    Some(&authority),
                )?;
                let actual = file_outputs::read_fact(c, p, expected, expansion_families::KIND, id)?;
                if body != actual {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
        }
        if expected.checked_add(1) != Some(terminal) || !selected {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(authority))
    }
}

impl Store<'_> {
    /// Close an interrupted, already-quiescent workflow in one transaction. The
    /// legacy lane requires a leaf seal; a separate capability admits closed
    /// ordinary evidence and authenticated execution-successor history.
    /// Missing production, pending SOURCE, held admissions/files or unresolved
    /// launches refuse. This grants no new task permission or execution lease.
    pub fn recover_quiescent_workflow(
        path: &Path,
        profile: &OperationalProfile,
        command: &Value,
    ) -> Result<Value, Error> {
        admit(profile)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut c = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
        sqlite::validate_schema(&c)?;
        check_header(&c, &header, profile)?;
        let operation = read_operation::Operation::begin_at_root(
            &c,
            profile,
            &root,
            std::time::Instant::now(),
        )?;
        let result = recover(&root, &owner, &guard, &mut c, profile, command);
        operation.finish(&c, result)
    }
}

fn recover(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Value, Error> {
    require(c, p)?;
    flow_model::workflow::validate_request(command, p)?;
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    if initial["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    let generations = generation_roles(&initial);
    let profile_owner = if generations {
        require_generations(c, p)?;
        // This actual native Operation already owns the whole effective profile.
        // Keep its identity through this immediate read cut instead of repeatedly
        // comparing an offered copy at every generation dependency edge.
        Some(read_operation::generation_source(c, p)?.0)
    } else {
        None
    };
    let p = profile_owner.as_deref().unwrap_or(p);
    if generations {
        source_commands::ensure_free(c, p)?;
    }
    let _cohort = expansion_publication::enter_cohort_workflow(c, p, root, &initial)?;
    if let Some(prior) = workflows::outcome(c, p, workflow)? {
        return Ok(prior);
    }
    let orphan: bool = {
        c.query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN (?2,?3))",
            params![workflow, KIND, GENERATIONS_KIND],
            |row| row.get(0),
        )
        .map_err(db_error)?
    };
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    launch::reject_unfinished(c, p)?;
    retention_state::reject_pending(c, p)?;
    runtime_admissions::ensure_free(c, p)?;
    file_outputs::ensure_free(c, p)?;
    source_commands::ensure_free(c, p)?;
    let unrelated:bool = c.query_row("SELECT EXISTS(SELECT 1 FROM workflows WHERE terminal_sequence IS NULL AND command_id!=?1)",[workflow],|row|row.get(0)).map_err(db_error)?;
    if unrelated {
        return Err(Error("WORKFLOW_RECOVERY_REQUIRED"));
    }
    let prior = stamp(c)?;
    let extension = extended(c, p)?;
    let cut = publication::cut(c)?;
    let (expected_previous, previous_segment, previous_publication) = if extension {
        predecessor(c, p, &initial, cut)?
    } else {
        (number(&initial["owner_generation"])?, None, None)
    };
    if initial["incarnation"] != prior.incarnation || expected_previous != prior.generation {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let mut current = prior.clone();
    current.generation = prior
        .generation
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let state_before = state(c)?;
    let cut = number(&state_before["last_sequence"])?;
    let acquired_sequence = cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let authority_sequence = acquired_sequence
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let generation_closure = if generations {
        Some(expansion_publication::generation_closure(
            c, p, &initial, cut,
        )?)
    } else {
        None
    };
    let seal = if generations {
        None
    } else {
        match expansion_publication::recovery_seal(c, p, workflow) {
            Ok(seal) => Some(seal),
            Err(Error("EXPANSION_SEAL_NOT_FOUND")) if extension => None,
            Err(error) => return Err(error),
        }
    };
    // Current completion proofs join the same native initial and SQL interval.
    // Share them with reservation and family preparation; neither absence nor
    // physical readiness is lent beyond this cut or across publication writes.
    let history = if generations {
        workflows::current_history(c, p, &initial)?
    } else {
        None
    };
    let legacy_views = if history.is_none() {
        Some(workflows::task_views(c, p, &initial)?)
    } else {
        None
    };
    let contains_task = |path: &str| {
        history
            .as_ref()
            .is_some_and(|history| history.tasks().contains_key(path))
            || legacy_views
                .as_ref()
                .is_some_and(|views| views.contains_key(path))
    };
    let (_, active) =
        runtime_admissions::workflow_reservations_with_history(c, p, &initial, history.as_ref())?;
    if !active.is_empty() {
        return Err(Error("WORKFLOW_INCOMPLETE"));
    }
    let mut bindings = Vec::new();
    let mut publications = Vec::new();
    let mut sequence = authority_sequence;
    let seals: Vec<_> = generation_closure
        .as_ref()
        .map(|closure| closure.seals().iter().collect())
        .unwrap_or_else(|| seal.iter().collect());
    for seal in seals {
        for member in seal["payload"]["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let path = member["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            if contains_task(path) {
                continue;
            }
            let binding = expansion_publication::template_binding(c, p, workflow, path)?;
            sequence = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            publications.push(
            object!({"command_id":member["command_id"],"committed_sequence":sequence.to_string()}),
        );
            bindings.push((path.to_owned(), sequence, binding));
        }
    }
    let terminal_sequence = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let mut authority_body = object!({"kind":KIND,"mode":"FINALIZATION_ONLY",
        "workflow_id":workflow,"request_digest":initial["request_digest"],"run_id":initial["records"]["run"]["record_id"],
        "seal_id":seal.as_ref().map(|seal|seal["record_id"].clone()).unwrap_or(Value::Null),"incarnation":prior.incarnation,"original_owner_generation":initial["owner_generation"],
        "previous_owner_generation":prior.generation.to_string(),"owner_generation":current.generation.to_string(),
        "evidence_cut":cut.to_string(),"committed_sequence":authority_sequence.to_string(),
        "family_publications":publications,"terminal_sequence":terminal_sequence.to_string()});
    if let Some(closure) = &generation_closure {
        let body = authority_body
            .as_object_mut()
            .ok_or(Error("CORRUPT_STORE"))?;
        body.remove("seal_id");
        body.insert("kind".into(), object!(GENERATIONS_KIND));
        body.insert(
            "closure_kind".into(),
            object!("DECLARED_EXPANSION_GENERATIONS:1"),
        );
        body.insert("plan_digest".into(), closure.plan_digest().clone());
        body.insert("seal_refs".into(), closure.references().clone());
    } else if extension {
        authority_body["closure_kind"] = if seal.is_some() {
            "SEALED_EXPANSION:1"
        } else {
            "ORDINARY:1"
        }
        .into();
    }
    // GEN requires this extension. Its predecessor was already fully proved
    // above in this unchanged cut, as was the legacy extended predecessor.
    if extension {
        if let Some(reference) = previous_segment {
            authority_body["previous_execution_segment"] = reference;
        }
        if let Some(reference) = previous_publication {
            authority_body["previous_task_publication"] = reference;
        }
    }
    let authority = PublicationAuthority::prepared(authority_body, p)?;
    let mut families = Vec::new();
    for (_, sequence, binding) in &bindings {
        let body = expansion_families::derive_with_history(
            c,
            p,
            &initial,
            binding,
            *sequence,
            Some(&authority),
            history.as_ref(),
        )?;
        let bytes = write_canonical(&body, p)?;
        families.push((*sequence, body, bytes));
    }
    if let Some(history) = &history {
        history.check_current(c, p, workflow)?;
    }
    let mut views = match history {
        Some(history) => history.into_tasks(c)?,
        None => legacy_views.ok_or(Error("CORRUPT_STORE"))?,
    };
    for ((path, _, _), (_, body, bytes)) in bindings.into_iter().zip(&families) {
        views.insert(
            path,
            read_operation::ReadValue::with_size_bound(body.clone(), bytes.len()),
        );
    }
    if !extension
        && views.len()
            != initial["task_commands"]
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
                .len()
    {
        return Err(Error("WORKFLOW_INCOMPLETE"));
    }
    let mut logical = workflows::prepare_recovery_completion(
        c,
        p,
        initial,
        terminal_sequence,
        views,
        &authority,
    )?;
    let tasks = logical["tasks"].take();
    logical["tasks"] = workflows::task_references(&tasks, &mut |n| read_operation::step(c, n))?;
    let terminal_bytes = write_canonical(&logical, p)?;
    let authority_bytes = write_canonical(&authority.body, p)?;
    let acquired = object!({"generation":current.generation.to_string()});
    let mut workspace = state_before.clone();
    workspace["generation"] = current.generation.to_string().into();
    workspace["last_sequence"] = terminal_sequence.to_string().into();
    let mut batch = terminal_bytes
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(authority_bytes.len()))
        .and_then(|n| n.checked_add(canonical(&acquired, p).ok()?.len()))
        .and_then(|n| n.checked_add(canonical(&workspace, p).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    for (_, _, bytes) in &families {
        batch = batch
            .checked_add(bytes.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    #[cfg(test)]
    if EXHAUST_PREPARATION.take() {
        read_operation::step(
            c,
            read_operation::remaining_work(c)
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
    }
    let batch_limit = p.limit("transaction_batch_bytes")?;
    #[cfg(test)]
    LAST_BATCH.set(batch);
    #[cfg(test)]
    let batch_limit = if SHORT_BATCH.take() {
        batch.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?
    } else {
        batch_limit
    };
    if batch > batch_limit
        || families
            .len()
            .checked_add(3)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > p.limit("transaction_batch_events")?
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    owner.verify(root)?;
    guard.verify(root)?;
    admit_write(root, c, p)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != prior || state(&tx)? != state_before {
        return Err(Error("STALE_OWNER"));
    }
    read_operation::commit_handoff(&tx)?;
    fact(
        &tx,
        acquired_sequence,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    fact(
        &tx,
        authority_sequence,
        &current,
        workflow,
        if generations { GENERATIONS_KIND } else { KIND },
        &authority.body,
        p,
    )?;
    for (sequence, body, bytes) in &families {
        let id = body["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        fact(
            &tx,
            *sequence,
            &current,
            id,
            expansion_families::KIND,
            body,
            p,
        )?;
        tx.execute(
            "INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",
            params![
                expansion_families::PROJECTION,
                id,
                sequence,
                bytes,
                identity::blob_digest(bytes)
            ],
        )
        .map_err(db_error)?;
    }
    fact(
        &tx,
        terminal_sequence,
        &current,
        workflow,
        "WORKFLOW_COMPLETED",
        &logical,
        p,
    )?;
    let changed = tx.execute("UPDATE workflows SET terminal_sequence=?2 WHERE command_id=?1 AND terminal_sequence IS NULL",params![workflow,terminal_sequence]).map_err(db_error)?;
    if changed != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    tx.execute(
        "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
        params![current.generation, terminal_sequence],
    )
    .map_err(db_error)?;
    projection(&tx, workflow, terminal_sequence, &logical, p)?;
    projection(&tx, "workspace", terminal_sequence, &workspace, p)?;
    tx.commit().map_err(db_error)?;
    logical["tasks"] = tasks;
    Ok(logical)
}

#[cfg(test)]
pub(super) fn controls<I: PartialEq + std::fmt::Debug>(
    store: &mut Store<'_>,
    workflow: &str,
    image: impl Fn(&Connection) -> I,
) {
    controls_inner(store, workflow, image, "SUCCEEDED", None)
}

#[cfg(test)]
pub(super) struct ClosureProfiles<'p> {
    pub short_events: &'p OperationalProfile,
    pub short_bytes: &'p mut OperationalProfile,
    pub exact: &'p mut OperationalProfile,
}

#[cfg(test)]
pub(super) fn closed_controls<'p, I: PartialEq + std::fmt::Debug>(
    store: &mut Store<'p>,
    workflow: &str,
    image: impl Fn(&Connection) -> I,
    profiles: ClosureProfiles<'p>,
) {
    controls_inner(store, workflow, image, "FAILED", Some(profiles))
}

#[cfg(test)]
fn controls_inner<'p, I: PartialEq + std::fmt::Debug>(
    store: &mut Store<'p>,
    workflow: &str,
    image: impl Fn(&Connection) -> I,
    expected_outcome: &str,
    profiles: Option<ClosureProfiles<'p>>,
) {
    let normal = store.profile;
    let command = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap()["command"]
        .clone();
    let run = |store: &mut Store<'_>| {
        let operation = read_operation::Operation::begin(
            &store.connection,
            store.profile,
            std::time::Instant::now(),
        )
        .unwrap();
        let result = recover(
            &store.root,
            &store._owner,
            &store._guard,
            &mut store.connection,
            store.profile,
            &command,
        );
        operation.finish(&store.connection, result)
    };
    let before = image(&store.connection);
    // A committed authority without an atomic terminal close is corruption,
    // not permission to append another authority and create unreadable history.
    store
        .connection
        .execute_batch("SAVEPOINT orphan_recovery;")
        .unwrap();
    let cut = number(&state(&store.connection).unwrap()["last_sequence"]).unwrap();
    fact(
        &store.connection,
        cut + 1,
        &store.stamp,
        workflow,
        KIND,
        &object!({}),
        store.profile,
    )
    .unwrap();
    store
        .connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [cut + 1],
        )
        .unwrap();
    let corrupt = image(&store.connection);
    assert_eq!(run(store).err(), Some(Error("CORRUPT_STORE")));
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute_batch("ROLLBACK TO orphan_recovery; RELEASE orphan_recovery;")
        .unwrap();
    assert_eq!(image(&store.connection), before);
    EXHAUST_PREPARATION.set(true);
    assert_eq!(run(store).err(), Some(Error("RESOURCE_LIMIT")));
    assert!(
        !EXHAUST_PREPARATION.get(),
        "inherited exhaustion reaches complete recovery preparation"
    );
    assert_eq!(image(&store.connection), before);
    SHORT_BATCH.set(true);
    assert_eq!(run(store).err(), Some(Error("RESOURCE_LIMIT")));
    assert!(
        !SHORT_BATCH.get(),
        "one-short control must reach complete batch admission"
    );
    assert_eq!(image(&store.connection), before);
    let exact_profile = if let Some(profiles) = profiles {
        let bytes = LAST_BATCH.get();
        assert!(bytes > 0);
        profiles.short_bytes.payload["limits"]["transaction_batch_bytes"] =
            (bytes - 1).to_string().into();
        profiles.exact.payload["limits"]["transaction_batch_bytes"] = bytes.to_string().into();
        profiles.exact.payload["limits"]["transaction_batch_events"] = "3".into();
        for ceiling in [profiles.short_events, &*profiles.short_bytes] {
            store.profile = ceiling;
            assert_eq!(run(store).err(), Some(Error("RESOURCE_LIMIT")));
            assert_eq!(LAST_BATCH.get(), bytes);
            assert_eq!(image(&store.connection), before);
        }
        store.profile = normal;
        Some(&*profiles.exact)
    } else {
        None
    };
    let mut kinds = vec![KIND];
    match expansion_publication::recovery_seal(&store.connection, normal, workflow) {
        Ok(_) => kinds.push(expansion_families::KIND),
        Err(Error("EXPANSION_SEAL_NOT_FOUND")) => (),
        Err(error) => panic!("unexpected seal refusal: {}", error.0),
    }
    kinds.push("WORKFLOW_COMPLETED");
    for (index, kind) in kinds.iter().enumerate() {
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER recovery_abort BEFORE INSERT ON facts WHEN NEW.kind='{kind}' BEGIN SELECT RAISE(ABORT,'recovery fault reached'); END;")).unwrap();
        assert_eq!(run(store).err(), Some(Error("STORAGE_IO")));
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        assert_eq!(
            reached.load(std::sync::atomic::Ordering::Relaxed),
            index + 1
        );
        assert_eq!(image(&store.connection), before);
        store
            .connection
            .execute_batch("DROP TRIGGER recovery_abort;")
            .unwrap();
    }
    let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let updates = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = reached.clone();
    let observed_updates = updates.clone();
    store
        .connection
        .update_hook(Some(
            move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                    observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                if action == rusqlite::hooks::Action::SQLITE_UPDATE {
                    if table == "workflows" {
                        observed_updates.fetch_or(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    if table == "workspace_header" {
                        observed_updates.fetch_or(2, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            },
        ))
        .unwrap();
    // The predicate proves terminal fact, workflow/header update and workflow
    // projection are present before the final workspace projection aborts.
    store.connection.execute_batch(&format!("CREATE TEMP TRIGGER recovery_late_abort BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM workflows w JOIN facts f ON f.sequence=w.terminal_sequence JOIN workspace_header h ON h.singleton=1 WHERE w.command_id='{workflow}' AND f.kind='WORKFLOW_COMPLETED' AND f.owner_generation=h.generation AND h.last_sequence=w.terminal_sequence AND EXISTS(SELECT 1 FROM read_projection_versions p WHERE p.projection_name='metadata' AND p.entity_key=w.command_id AND p.valid_from=w.terminal_sequence)) BEGIN SELECT RAISE(ABORT,'terminal and projections reached'); END;")).unwrap();
    assert_eq!(run(store).err(), Some(Error("STORAGE_IO")));
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    store
        .connection
        .execute_batch("DROP TRIGGER recovery_late_abort")
        .unwrap();
    assert_eq!(
        reached.load(std::sync::atomic::Ordering::Relaxed),
        kinds.len() + 1
    );
    assert_eq!(updates.load(std::sync::atomic::Ordering::Relaxed), 3);
    assert_eq!(image(&store.connection), before);
    store.profile = exact_profile.unwrap_or(normal);
    let outcome = run(store).unwrap();
    store.profile = normal;
    assert_eq!(outcome["execution"], expected_outcome);
    assert_eq!(
        outcome["owner_generation"],
        (store.stamp.generation + 1).to_string()
    );
    let after = image(&store.connection);
    assert_eq!(run(store).unwrap(), outcome);
    assert_eq!(image(&store.connection), after);
}

#[cfg(test)]
pub(super) fn pending_source_control<I: PartialEq + std::fmt::Debug>(
    store: &mut Store<'_>,
    workflow: &str,
    image: impl Fn(&Connection) -> I,
) {
    let command = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap()["command"]
        .clone();
    let before = image(&store.connection);
    let operation = read_operation::Operation::begin(
        &store.connection,
        store.profile,
        std::time::Instant::now(),
    )
    .unwrap();
    let result = recover(
        &store.root,
        &store._owner,
        &store._guard,
        &mut store.connection,
        store.profile,
        &command,
    );
    assert_eq!(
        operation.finish(&store.connection, result).err(),
        Some(Error("SOURCE_RECOVERY_REQUIRED"))
    );
    assert_eq!(image(&store.connection), before);
}
