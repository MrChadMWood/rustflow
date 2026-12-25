//! Local native publication through the existing fenced writer. Policy authority,
//! structural maps, exact execution provenance and check evidence remain distinct.
use super::*;
#[path = "publication/completeness.rs"]
mod completeness;
#[cfg(test)]
#[path = "publication/completeness_tests.rs"]
mod completeness_tests;
#[path = "publication/repair.rs"]
mod repair;
#[cfg(test)]
#[path = "publication/repair_tests.rs"]
mod repair_tests;
use crate::publication_map::{self, Change, MapBudget, NodeSource, PreparedMap};
use flow_model::{
    asset::{AssetPayload, MaterializationRecord},
    check::{CheckEvidence, CheckSubject, EvaluationContext, Verdict},
    publication::{PublicationCandidate, PublicationValidation, RequirementEvaluation},
    publication_policy::{ProducerEligibility, PublicationPolicy},
    release::{AssetCoordinate, PublicationRoot, PublishedBinding},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicationReceipt<S = String> {
    intent_id: S,
    incarnation: S,
    owner_generation: S,
    committed_sequence: S,
    candidate_id: S,
    root_id: S,
    policy_id: S,
    parent_event: S,
    validation_id: Option<S>,
    check_ids: Vec<S>,
    checks: Option<Verdict>,
    event_id: Option<S>,
    scope: S,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JournalFact<S = String> {
    receipt: PublicationReceipt<S>,
    records: Vec<S>,
    actor_uid: S,
}

#[cfg(test)]
impl JournalFact {
    fn into_value(self) -> Result<Value, Error> {
        let receipt = self.receipt;
        let checks = encoded(&receipt.checks)?;
        let mut body = serde_json::Map::new();
        for (name, value) in [
            ("intent_id", receipt.intent_id),
            ("incarnation", receipt.incarnation),
            ("owner_generation", receipt.owner_generation),
            ("committed_sequence", receipt.committed_sequence),
            ("candidate_id", receipt.candidate_id),
            ("root_id", receipt.root_id),
            ("policy_id", receipt.policy_id),
            ("parent_event", receipt.parent_event),
            ("scope", receipt.scope),
        ] {
            body.insert(name.to_owned(), Value::String(value));
        }
        body.insert(
            "validation_id".into(),
            receipt
                .validation_id
                .map(Value::String)
                .unwrap_or(Value::Null),
        );
        body.insert(
            "event_id".into(),
            receipt.event_id.map(Value::String).unwrap_or(Value::Null),
        );
        body.insert(
            "check_ids".into(),
            Value::Array(receipt.check_ids.into_iter().map(Value::String).collect()),
        );
        body.insert("checks".into(), checks);
        Ok(Value::Object(
            [
                ("receipt".into(), Value::Object(body)),
                (
                    "records".into(),
                    Value::Array(self.records.into_iter().map(Value::String).collect()),
                ),
                ("actor_uid".into(), Value::String(self.actor_uid)),
            ]
            .into_iter()
            .collect(),
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Acceptance {
    workspace_id: String,
    incarnation: String,
    parent_event: Option<String>,
    candidate_id: String,
    intent_id: String,
    intent_payload_digest: String,
    reason: String,
    committed_sequence: String,
}
impl Acceptance {
    fn from_receipt<S: AsRef<str>>(
        receipt: &PublicationReceipt<S>,
        workspace: &str,
        digest: &str,
        reason: &str,
    ) -> Self {
        Self {
            workspace_id: workspace.to_owned(),
            incarnation: receipt.incarnation.as_ref().to_owned(),
            parent_event: Some(receipt.parent_event.as_ref().to_owned()),
            candidate_id: receipt.candidate_id.as_ref().to_owned(),
            intent_id: receipt.intent_id.as_ref().to_owned(),
            intent_payload_digest: digest.to_owned(),
            reason: reason.to_owned(),
            committed_sequence: receipt.committed_sequence.as_ref().to_owned(),
        }
    }
}

struct Head {
    event: String,
    policy: Option<String>,
    root: PublicationRoot,
}

pub(super) fn cut(c: &Connection) -> Result<i64, Error> {
    // Observe the actual active SQL cut, not an allocated public header view.
    // Header/catalogue authentication belongs to its existing entry boundary;
    // this scalar observation grants none of that unrelated authority.
    c.query_row(
        "SELECT last_sequence FROM workspace_header WHERE singleton=1 AND status='ACTIVE'",
        [],
        |row| row.get(0),
    )
    .map_err(db_error)
}
fn child_intent(intent: &str, role: &str) -> Result<String, Error> {
    valid_intent(intent)?;
    let hash = identity::blob_digest(format!("native-publication-v1\0{intent}\0{role}").as_bytes());
    Ok(format!("command:r128:{}", &hash[7..39]))
}
fn encoded(value: &impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(value).map_err(|_| Error("ENCODE_FAILED"))
}

fn stored(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    domain: &str,
    at: i64,
    event: bool,
) -> Result<(Value, i64), Error> {
    if event {
        if !identity::is_event_id(domain, id) {
            return Err(Error("INVALID_PUBLICATION_EVENT"));
        }
    } else {
        flow_model::asset::content_ref(id, domain)?;
    }
    read_operation::step(c, 1)?;
    let meta: Option<(i64, i64)> = c
        .query_row(
            "SELECT length(canonical_body),created_sequence FROM records WHERE record_id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let (size, sequence) = meta.ok_or(Error("PUBLICATION_RECORD_NOT_FOUND"))?;
    if sequence > at {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    if size < 0 || size as u64 > p.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::native_owned_memory(
        c,
        (size as usize)
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let (bytes,digest):(Vec<u8>,String)=c.query_row("SELECT canonical_body,body_digest FROM records WHERE record_id=?1 AND domain=?2 AND format_major=1 AND created_sequence=?3 AND length(canonical_body)=?4",
        params![id,domain,sequence,size],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
    let payload = json::parse(&bytes, p.limits)?;
    if identity::blob_digest(&bytes) != digest
        || identity::canonical(&payload, p.limits)? != bytes
        || (!event && identity::content_id(domain, &payload, p.limits)? != id)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok((
        object!({"schema_version":1,"record_type":domain,"record_id":id,"payload":payload}),
        sequence,
    ))
}

pub(super) fn validate_group_birth(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    sequence: i64,
    at: i64,
) -> Result<(), Error> {
    let fact = journal(c, p, sequence, at)?;
    journal_member(c, &fact, id)
}

fn journal_member(c: &Connection, fact: &Value, id: &str) -> Result<(), Error> {
    for record in fact["records"].as_array().ok_or(Error("CORRUPT_STORE"))? {
        read_operation::step(c, 1)?;
        if record == id {
            return Ok(());
        }
    }
    Err(Error("CORRUPT_STORE"))
}

/// A same-operation event record already acquired and fully content-checked by
/// stored(). This is private borrowed input to the unchanged journal joins.
struct CheckedEvent<'a> {
    record: &'a Value,
    sequence: i64,
}

/// One native join for birth, historical head inspection and receipt replay.
/// Content shared by later groups retains its original verified birth sequence.
fn journal(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    at: i64,
) -> Result<read_operation::ReadValue, Error> {
    journal_with_event(c, p, sequence, at, None)
}

fn journal_with_event(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    at: i64,
    checked: Option<CheckedEvent<'_>>,
) -> Result<read_operation::ReadValue, Error> {
    read_operation::memo_prepared(c, &format!("publication-journal:{sequence}:{at}"), || {
        let (value, bytes) =
            journal_uncached(c, p, sequence, at, checked).map_err(required_history)?;
        // Retain the original verified wire tree. Borrowed receipt fields used
        // below neither consume its strings nor reconstruct JSON map keys.
        Ok(Some(read_operation::ReadValue::with_size_bound(
            value, bytes,
        )))
    })?
    .ok_or(Error("CORRUPT_STORE"))
}
fn journal_uncached(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    at: i64,
    checked: Option<CheckedEvent<'_>>,
) -> Result<(Value, usize), Error> {
    if sequence > at {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let sizes:(i64,i64,i64)=c.query_row("SELECT length(CAST(kind AS BLOB)),length(CAST(entity_id AS BLOB)),length(CAST(incarnation AS BLOB)) FROM facts WHERE sequence=?1",[sequence],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?))).map_err(db_error)?;
    if [sizes.0, sizes.1, sizes.2]
        .iter()
        .any(|size| !(1..=256).contains(size))
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let (kind, entity, incarnation, generation): (String, String, String, i64) = c
        .query_row(
            "SELECT kind,entity_id,incarnation,owner_generation FROM facts WHERE sequence=?1",
            [sequence],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(db_error)?;
    let (operation, scope, reason) = match kind.as_str() {
        "PUBLICATION_PREPARED" => ("prepare_publication", "PREPARATION", None),
        "PUBLICATION_POLICY_ACTIVATED" => (
            "activate_publication_policy",
            "POLICY_ACTIVATION",
            Some("POLICY_ACTIVATION"),
        ),
        "NATIVE_ASSETS_ACCEPTED" => ("accept_publication", "ASSET_PUBLICATION", Some("PUBLISH")),
        _ => return Err(Error("CORRUPT_STORE")),
    };
    let value = file_outputs::read_fact(c, p, sequence, &kind, &entity)?;
    exact_fields(
        value.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &["receipt", "records", "actor_uid"],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    exact_fields(
        value["receipt"].as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "intent_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
            "candidate_id",
            "root_id",
            "policy_id",
            "parent_event",
            "validation_id",
            "check_ids",
            "checks",
            "event_id",
            "scope",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    let length: i64 = c
        .query_row(
            "SELECT length(canonical_body) FROM facts WHERE sequence=?1",
            [sequence],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let bytes = usize::try_from(length).map_err(|_| Error("CORRUPT_STORE"))?;
    let records = value["records"].as_array().ok_or(Error("CORRUPT_STORE"))?;
    let checks = value["receipt"]["check_ids"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    // The two borrowed-reference vectors are the only proportional DTO storage.
    // Admit them before deserialization; the wire tree itself is not cloned.
    read_operation::step(
        c,
        records
            .len()
            .checked_add(checks.len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let fact = JournalFact::<&str>::deserialize(&value).map_err(|_| Error("CORRUPT_STORE"))?;
    let receipt = &fact.receipt;
    let current = state(c)?;
    if receipt.committed_sequence != sequence.to_string()
        || receipt.owner_generation != generation.to_string()
        || receipt.incarnation != incarnation
        || incarnation != current["incarnation"]
        || generation < 1
        || generation > stamp(c)?.generation
        || receipt.scope != scope
        || fact.records.is_empty()
    {
        return Err(Error("CORRUPT_STORE"));
    }
    flow_model::worker::unsigned(fact.actor_uid).map_err(|_| Error("CORRUPT_STORE"))?;
    let request:String=c.query_row("SELECT request_digest FROM intents WHERE intent_id=?1 AND operation=?2 AND committed_sequence=?3",params![receipt.intent_id,operation,sequence],|row|row.get(0)).map_err(db_error)?;
    if lookup(c, receipt.intent_id, &request, p)?.as_ref() != Some(&value["receipt"]) {
        return Err(Error("CORRUPT_STORE"));
    }
    let (record, born) = stored(c, p, receipt.candidate_id, "candidate", at, false)?;
    let candidate = flow_model::publication::parse_candidate(&record, p.limits)?;
    if candidate.workspace_id() != current["workspace_id"]
        || candidate.incarnation() != incarnation
        || candidate.parent_event() != receipt.parent_event
        || candidate.root_id() != receipt.root_id
        || candidate.policy_id() != receipt.policy_id
        || born > sequence
        || (operation != "accept_publication" && born != sequence)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let index:bool=c.query_row("SELECT base_acceptance=?2 AND policy_id=?3 AND publication_root_id=?4 AND result_set_digest IS NULL FROM candidates WHERE candidate_id=?1",
        params![receipt.candidate_id,candidate.parent_event(),candidate.policy_id(),candidate.root_id()],|row|row.get(0)).map_err(db_error)?;
    if !index {
        return Err(Error("CORRUPT_STORE"));
    }
    let reconstructed = match (&candidate, operation) {
        (PublicationCandidate::PolicyActivation { .. }, "activate_publication_policy") => {
            let (record, _) = stored(c, p, candidate.policy_id(), "policy", at, false)?;
            flow_model::publication_policy::parse_record(&record, p.limits)?;
            self::request(operation, candidate.parent_event(), &record, p)?
        }
        (
            PublicationCandidate::Assets {
                put_materialization_ids,
                remove_coordinate_ids,
                ..
            },
            "prepare_publication",
        ) => self::request(
            operation,
            candidate.parent_event(),
            &object!({"puts":put_materialization_ids,"removes":remove_coordinate_ids}),
            p,
        )?,
        (PublicationCandidate::Assets { .. }, "accept_publication") => self::request(
            operation,
            candidate.parent_event(),
            &object!({"candidate_id":receipt.candidate_id}),
            p,
        )?,
        _ => return Err(Error("CORRUPT_STORE")),
    };
    if request != reconstructed {
        return Err(Error("CORRUPT_STORE"));
    }
    match &candidate {
        PublicationCandidate::PolicyActivation { .. } => {
            if operation != "activate_publication_policy"
                || receipt.validation_id.is_some()
                || !receipt.check_ids.is_empty()
                || receipt.checks.is_some()
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        PublicationCandidate::Assets {
            validation_id,
            put_materialization_ids,
            remove_coordinate_ids,
            ..
        } => {
            if operation == "activate_publication_policy"
                || receipt.validation_id != Some(validation_id.as_str())
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let (record, _) = stored(c, p, validation_id, "publication_validation", at, false)?;
            let validation = flow_model::publication::parse_validation(&record, p.limits)?;
            if validation.root_id != receipt.root_id
                || validation.parent_event != receipt.parent_event
                || validation.policy_id != receipt.policy_id
                || validation.request_digest
                    != self::request(
                        "prepare_publication",
                        candidate.parent_event(),
                        &object!({"puts":put_materialization_ids,"removes":remove_coordinate_ids}),
                        p,
                    )?
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let mut ids = Vec::new();
            let mut verdict = Verdict::Pass;
            for evaluation in &validation.requirements {
                let (record, _) = stored(c, p, &evaluation.check_id, "check", at, false)?;
                flow_model::check::validate_record(&record, p.limits)?;
                let evidence = CheckEvidence::parse(&record["payload"], p.limits)?;
                if evidence.contract_id != evaluation.contract_id
                    || evidence.subjects != evaluation.subjects
                    || evidence.context != validation.context
                    || evidence.implementation_id != validation.implementation_id
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                if evidence.verdict == Verdict::Error {
                    verdict = Verdict::Error;
                } else if evidence.verdict != Verdict::Pass && verdict != Verdict::Error {
                    verdict = Verdict::Fail;
                }
                ids.push(evaluation.check_id.clone());
            }
            let checks = if ids.is_empty() { None } else { Some(verdict) };
            if receipt.check_ids != ids
                || receipt.checks != checks
                || (operation == "accept_publication"
                    && matches!(
                        checks,
                        Some(Verdict::Fail | Verdict::Error | Verdict::NotRun)
                    ))
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    if let Some(reason) = reason {
        let event = receipt.event_id.ok_or(Error("CORRUPT_STORE"))?;
        if entity != event || !fact.records.contains(&event) {
            return Err(Error("CORRUPT_STORE"));
        }
        let acquired;
        let (record, born) = if let Some(checked) = checked {
            if checked.sequence != sequence
                || checked.record["record_id"] != event
                || checked.record["record_type"] != "acceptance"
            {
                return Err(Error("CORRUPT_STORE"));
            }
            (checked.record, checked.sequence)
        } else {
            acquired = stored(c, p, event, "acceptance", at, true)?;
            (&acquired.0, acquired.1)
        };
        let body: Acceptance = serde_json::from_value(record["payload"].clone())
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if born != sequence
            || body != Acceptance::from_receipt(receipt, candidate.workspace_id(), &request, reason)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let valid:bool=c.query_row("SELECT incarnation=?2 AND parent_event=?3 AND candidate_id=?4 AND intent_id=?5 AND request_digest=?6 AND reason=?7 AND committed_sequence=?8 FROM accepted_events WHERE event_id=?1",
            params![event,incarnation,receipt.parent_event,receipt.candidate_id,receipt.intent_id,request,reason,sequence],|row|row.get(0)).map_err(db_error)?;
        if !valid {
            return Err(Error("CORRUPT_STORE"));
        }
    } else if receipt.event_id.is_some()
        || entity != receipt.candidate_id
        || !fact.records.iter().any(|id| id == &receipt.candidate_id)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok((value, bytes))
}

struct Nodes<'a> {
    c: &'a Connection,
    p: &'a OperationalProfile,
    at: i64,
    overlay: BTreeMap<String, Value>,
}
impl NodeSource for Nodes<'_> {
    fn read(&mut self, id: &str) -> Result<Value, Error> {
        if let Some(record) = self.overlay.get(id) {
            return Ok(record.clone());
        }
        let (record, sequence) = stored(self.c, self.p, id, "publication_node", self.at, false)
            .map_err(required_history)?;
        validate_group_birth(self.c, self.p, id, sequence, self.at)?;
        Ok(record)
    }
    fn work(&mut self, units: usize) -> Result<(), Error> {
        read_operation::step(self.c, units)
    }
}
fn budget(p: &OperationalProfile) -> Result<MapBudget, Error> {
    Ok(MapBudget {
        record_limits: p.limits,
        max_work: p.limit("parser_work")?,
        max_records: p.limit("transaction_batch_events")?,
        max_bytes: p.limit("transaction_batch_bytes")?,
    })
}

/// Backup preserves every historical/candidate root, not only the accepted head.
/// Nodes stay in SQLite; verify their existing journal births and radix shape
/// without exporting or expanding a legacy whole-result map.
pub(super) fn verify_backup_roots(
    c: &Connection,
    p: &OperationalProfile,
    at: i64,
) -> Result<(), Error> {
    head(c, p, at)?;
    let mut statement = c
        .prepare("SELECT record_id FROM records WHERE domain='publication_root' ORDER BY record_id")
        .map_err(db_error)?;
    let mut rows = statement.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let id: String = row.get(0).map_err(db_error)?;
        let (record, born) = stored(c, p, &id, "publication_root", at, false)?;
        validate_group_birth(c, p, &id, born, at)?;
        let root = flow_model::release::parse_root(&record, p.limits)?;
        let mut nodes = Nodes {
            c,
            p,
            at,
            overlay: BTreeMap::new(),
        };
        publication_map::verify(&root, budget(p)?, &mut nodes)?;
    }
    Ok(())
}

fn required_history(error: Error) -> Error {
    if matches!(
        error.0,
        "PUBLICATION_RECORD_NOT_FOUND" | "CONTEXT_NOT_AT_CUT"
    ) {
        Error("CORRUPT_STORE")
    } else {
        error
    }
}

fn head(c: &Connection, p: &OperationalProfile, at: i64) -> Result<Head, Error> {
    head_with_candidates(c, p, at, &mut |_, _, _| Ok(()))
}

fn head_with_candidates(
    c: &Connection,
    p: &OperationalProfile,
    at: i64,
    accepted: &mut impl FnMut(&str, &str, i64) -> Result<(), Error>,
) -> Result<Head, Error> {
    let mut event:String=c.query_row("SELECT event_id FROM accepted_events WHERE committed_sequence<=?1 ORDER BY committed_sequence DESC LIMIT 1",[at],|row|row.get(0)).map_err(db_error)?;
    let mut before = at;
    let mut latest = None;
    loop {
        // The latest receipt alone is not proof of an intact accepted chain. Follow
        // strictly older parents through genesis under the same operation budget.
        read_operation::step(c, 1)?;
        let (record, sequence) =
            stored(c, p, &event, "acceptance", before, true).map_err(required_history)?;
        let body = &record["payload"];
        let valid:bool=c.query_row("SELECT candidate_id=?2 AND incarnation=?3 AND parent_event IS ?4 AND intent_id=?5 AND request_digest=?6 AND reason=?7 AND committed_sequence=?8 FROM accepted_events WHERE event_id=?1",
        params![event,body["candidate_id"].as_str(),body["incarnation"].as_str(),body["parent_event"].as_str(),body["intent_id"].as_str(),body["intent_payload_digest"].as_str(),body["reason"].as_str(),sequence],|row|row.get(0)).map_err(db_error)?;
        let current = state(c)?;
        if !valid
            || body["workspace_id"] != current["workspace_id"]
            || body["incarnation"] != current["incarnation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if body["reason"] == "GENESIS" {
            let fact = file_outputs::read_fact(c, p, sequence, "GENESIS_ACCEPTED", &event)?;
            let (candidate, _) = stored(
                c,
                p,
                body["candidate_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                "candidate",
                at,
                false,
            )
            .map_err(required_history)?;
            if fact != *body
                || candidate["payload"]["result_set"] != object!([])
                || !candidate["payload"]["base_acceptance_event"].is_null()
            {
                return Err(Error("CORRUPT_STORE"));
            }
            accepted(
                body["candidate_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                &event,
                sequence,
            )?;
            return Ok(latest.unwrap_or(Head {
                event,
                policy: None,
                root: PublicationRoot::empty(),
            }));
        }
        // The event was just read through stored at the strictly decreasing
        // ancestry cut. Reuse those verified bytes for the journal's acceptance
        // comparison; all receipt, index, candidate and birth joins still run.
        let fact = journal_with_event(
            c,
            p,
            sequence,
            at,
            Some(CheckedEvent {
                record: &record,
                sequence,
            }),
        )?;
        journal_member(c, &fact, &event)?;
        let id = body["candidate_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let (candidate, born) = stored(c, p, id, "candidate", at, false)?;
        validate_group_birth(c, p, id, born, at)?;
        let candidate = flow_model::publication::parse_candidate(&candidate, p.limits)?;
        let (root, born) = stored(c, p, candidate.root_id(), "publication_root", at, false)
            .map_err(required_history)?;
        validate_group_birth(c, p, candidate.root_id(), born, at)?;
        accepted(id, &event, sequence)?;
        if latest.is_none() {
            latest = Some(Head {
                event: event.clone(),
                policy: Some(candidate.policy_id().to_owned()),
                root: flow_model::release::parse_root(&root, p.limits)?,
            });
        }
        event = body["parent_event"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned();
        before = sequence.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?;
    }
}

fn materialization(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    at: i64,
    id: &str,
) -> Result<MaterializationRecord, Error> {
    let record = context_records::read(
        c,
        p,
        owner,
        at,
        id,
        context_records::Kind::Asset("materialization"),
    )?;
    let parsed = flow_model::asset::parse_record(&record, p.limits)?;
    assets::validate_closure(c, p, owner, at, &parsed)?;
    let AssetPayload::Materialization(materialized) = parsed else {
        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
    };
    Ok(materialized)
}
fn binding(materialized: &MaterializationRecord, id: &str) -> PublishedBinding {
    PublishedBinding {
        coordinate: AssetCoordinate {
            asset_key_id: materialized.asset_key_id.clone(),
            scope: materialized.scope.clone(),
            partition: materialized.partition.clone(),
        },
        asset_binding_id: materialized.asset_binding_id.clone(),
        materialization_id: id.to_owned(),
        result_id: materialized.result_id.clone(),
    }
}

/// Retention consumes the existing native publication proof, not a page or a
/// structural certificate. The caller holds the content guard and one meter.
/// A selected candidate is explicit; absence selects the accepted head at cut.
pub(super) fn visit_retained_results(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    selection: Option<(&str, bool)>,
    visit: &mut impl FnMut(&str, &str) -> Result<(), Error>,
) -> Result<(), Error> {
    let (root, at) = match selection {
        Some((id, true)) => {
            let at = acceptance_cut(c, cut, id)?;
            let selected = head(c, p, at)?;
            if selected.event != id {
                return Err(Error("CORRUPT_STORE"));
            }
            (selected.root, at)
        }
        Some((id, false)) => {
            let (record, birth) = stored(c, p, id, "candidate", cut, false)?;
            validate_group_birth(c, p, id, birth, cut)?;
            let candidate = flow_model::publication::parse_candidate(&record, p.limits)?;
            let (record, birth) =
                stored(c, p, candidate.root_id(), "publication_root", cut, false)?;
            validate_group_birth(c, p, candidate.root_id(), birth, cut)?;
            (flow_model::release::parse_root(&record, p.limits)?, cut)
        }
        None => (head(c, p, cut)?.root, cut),
    };
    visit_retained_root_results(c, p, at, &root, visit)
}

fn visit_retained_root_results(
    c: &Connection,
    p: &OperationalProfile,
    at: i64,
    root: &PublicationRoot,
    visit: &mut impl FnMut(&str, &str) -> Result<(), Error>,
) -> Result<(), Error> {
    let owner = stamp(c)?;
    let mut nodes = Nodes {
        c,
        p,
        at,
        overlay: BTreeMap::new(),
    };
    let verified = publication_map::verify(root, budget(p)?, &mut nodes)?;
    publication_map::export(&verified, budget(p)?, &mut nodes, |selected| {
        let native = materialization(c, p, &owner, at, &selected.materialization_id)?;
        if binding(&native, &selected.materialization_id) != *selected {
            return Err(Error("CORRUPT_STORE"));
        }
        visit(&selected.result_id, &native.producer_command_id)
    })
    .map(|_| ())
}

pub(super) struct RetainedCandidates<'a> {
    c: &'a Connection,
    p: &'a OperationalProfile,
    cut: i64,
    accepted: Vec<(String, String, i64)>,
}

pub(super) fn visit_current_retained_results<'a>(
    c: &'a Connection,
    p: &'a OperationalProfile,
    cut: i64,
    visit: &mut impl FnMut(&str, &str) -> Result<(), Error>,
) -> Result<RetainedCandidates<'a>, Error> {
    let bytes = p
        .query_rows
        .checked_mul(512 + std::mem::size_of::<(String, String, i64)>())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > p.limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::native_owned_memory(c, bytes)?;
    let mut accepted = Vec::with_capacity(p.query_rows);
    let selected = head_with_candidates(c, p, cut, &mut |id, event, sequence| {
        if accepted.len() >= p.query_rows || id.len() > 256 || event.len() > 256 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        read_operation::step(c, id.len() + event.len() + 1)?;
        accepted.push((id.to_owned(), event.to_owned(), sequence));
        Ok(())
    })?;
    visit_retained_root_results(c, p, cut, &selected.root, visit)?;
    Ok(RetainedCandidates {
        c,
        p,
        cut,
        accepted,
    })
}

/// Exclusion from pending roots requires a native accepted receipt, not a bare
/// EXISTS over a mutable index. Include record-only candidates to detect a lost
/// candidate projection instead of silently dropping its root.
pub(super) fn visit_pending_retained_results(
    proof: &RetainedCandidates<'_>,
    visit: &mut impl FnMut(&str, &str) -> Result<(), Error>,
) -> Result<(), Error> {
    let RetainedCandidates {
        c,
        p,
        cut,
        accepted,
    } = proof;
    let cut = *cut;
    if self::cut(c)? != cut {
        return Err(Error("RETENTION_CUT_CHANGED"));
    }
    retention::visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT candidate_id AS id FROM candidates UNION SELECT record_id AS id FROM records WHERE domain='candidate' AND created_sequence<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            read_operation::step(c, accepted.len() + 1)?;
            if accepted.iter().any(|(candidate, _, _)| candidate == id) {
                Ok(())
            } else {
                visit_retained_results(c, p, cut, Some((id, false)), visit)
            }
        },
    )
}

/// Reuse the already authenticated current ancestry, while proving selected
/// candidate/root birth at the historical event's cut and visiting its whole map.
pub(super) fn visit_retained_ancestor_results(
    proof: &RetainedCandidates<'_>,
    event: &str,
    visit: &mut impl FnMut(&str, &str) -> Result<(), Error>,
) -> Result<(), Error> {
    let RetainedCandidates {
        c,
        p,
        cut,
        accepted,
    } = proof;
    if self::cut(c)? != *cut {
        return Err(Error("RETENTION_CUT_CHANGED"));
    }
    read_operation::step(c, accepted.len() + 1)?;
    let Some((id, _, at)) = accepted.iter().find(|(_, id, _)| id == event) else {
        return visit_retained_results(c, p, *cut, Some((event, true)), visit);
    };
    if *at == 2 {
        return visit_retained_results(c, p, *cut, Some((event, true)), visit);
    }
    visit_retained_results(c, p, *at, Some((id, false)), visit)
}

pub(super) fn validate_policy_references(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    at: i64,
    policy: &PublicationPolicy,
) -> Result<(), Error> {
    policy.validate(p.limits)?;
    for member in &policy.members {
        read_operation::step(c, 1)?;
        context_records::read(
            c,
            p,
            owner,
            at,
            &member.coordinate.asset_key_id,
            context_records::Kind::Asset("asset_key"),
        )?;
        if let Some(partition) = &member.coordinate.partition {
            // Declaring a coordinate grants no membership authority. Resolve
            // its exact registered sparse revision, including typed domains.
            assets::validate_partition_membership(c, p, owner, at, partition)?;
        }
        if let ProducerEligibility::Exact { allowed_producers } = &member.producer_rule {
            for pair in allowed_producers {
                let record = context_records::read(
                    c,
                    p,
                    owner,
                    at,
                    &pair.producer_binding_id,
                    context_records::Kind::Asset("producer_binding"),
                )?;
                let parsed = flow_model::asset::parse_record(&record, p.limits)?;
                assets::validate_closure(c, p, owner, at, &parsed)?;
                let AssetPayload::Producer(producer) = parsed else {
                    return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                };
                if producer.scope != member.coordinate.scope
                    || !producer.outputs.iter().any(|output| {
                        output.asset_key_id == member.coordinate.asset_key_id
                            && output.asset_definition_id == pair.asset_definition_id
                    })
                {
                    return Err(Error("PUBLICATION_PRODUCER_NOT_AUTHORIZED"));
                }
            }
        }
    }
    for requirement in &policy.requirements {
        let contract = checks::contract(c, p, owner, at, &requirement.contract_id)?;
        if requirement.subjects.keys().ne(contract.subjects()) {
            return Err(Error("CHECK_SUBJECT_MISMATCH"));
        }
    }
    Ok(())
}

fn validate_binding(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    at: i64,
    value: &PublishedBinding,
    policy: &PublicationPolicy,
) -> Result<(), Error> {
    let materialized = materialization(c, p, owner, at, &value.materialization_id)?;
    if binding(&materialized, &value.materialization_id) != *value {
        return Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH"));
    }
    let member = policy
        .members
        .iter()
        .find(|member| member.coordinate == value.coordinate)
        .ok_or(Error("UNDECLARED_PUBLICATION_MEMBER"))?;
    match &member.producer_rule {
        ProducerEligibility::AuthorizedSourceRuns => {
            let admission = runtime_admissions::load(c, p, &materialized.producer_command_id)?
                .ok_or(Error("TASK_NOT_ADMITTED"))?;
            let construction = admission["command"]["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            source_commands::authorized_construction(c, p, construction, at)?;
        }
        ProducerEligibility::Exact { allowed_producers } => {
            if !allowed_producers.iter().any(|pair| {
                pair.asset_definition_id == materialized.asset_definition_id
                    && pair.producer_binding_id == materialized.producer_binding_id
            }) {
                return Err(Error("PUBLICATION_PRODUCER_NOT_AUTHORIZED"));
            }
        }
    }
    let result = assets::native_result(c, p, at, &materialized.result_id)?;
    if result["payload"]["codec"] != "json" || result["payload"]["codec_version"] != "1" {
        return Err(Error("UNSUPPORTED_PUBLICATION_CODEC"));
    }
    let definition = context_records::read(
        c,
        p,
        owner,
        at,
        &materialized.asset_definition_id,
        context_records::Kind::Asset("asset_definition"),
    )?;
    let AssetPayload::Definition(definition) =
        flow_model::asset::parse_record(&definition, p.limits)?
    else {
        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
    };
    let coordinate = value.coordinate.id(p.limits)?;
    for contract in definition.check_contract_ids {
        if !policy.requirements.iter().any(|requirement| {
            requirement.contract_id == contract && requirement.applies_to.contains(&coordinate)
        }) {
            return Err(Error("MISSING_REQUIRED_PUBLICATION_CHECK"));
        }
    }
    Ok(())
}

fn policy(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    at: i64,
    id: &str,
) -> Result<PublicationPolicy, Error> {
    let record = context_records::read(
        c,
        p,
        owner,
        at,
        id,
        context_records::Kind::PublicationPolicy,
    )?;
    flow_model::publication_policy::parse_record(&record, p.limits)
}

fn view(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    at: i64,
    root: &PublicationRoot,
    policy: &PublicationPolicy,
    overlay: BTreeMap<String, Value>,
) -> Result<BTreeMap<String, PublishedBinding>, Error> {
    let mut nodes = Nodes { c, p, at, overlay };
    let verified = publication_map::verify(root, budget(p)?, &mut nodes)?;
    let mut bindings = BTreeMap::new();
    publication_map::export(&verified, budget(p)?, &mut nodes, |value| {
        validate_binding(c, p, owner, at, value, policy)?;
        let id = value.coordinate.id(p.limits)?;
        if bindings.insert(id, value.clone()).is_some() {
            return Err(Error("IDENTITY_COLLISION"));
        }
        Ok(())
    })?;
    if bindings.len() != policy.members.len() {
        return Err(Error("MISSING_PUBLICATION_MEMBER"));
    }
    for member in &policy.members {
        if !bindings.contains_key(&member.coordinate.id(p.limits)?) {
            return Err(Error("MISSING_PUBLICATION_MEMBER"));
        }
    }
    Ok(bindings)
}

fn expected_subjects(
    requirement: &flow_model::publication_policy::CheckRequirement,
    bindings: &BTreeMap<String, PublishedBinding>,
) -> Result<BTreeMap<String, CheckSubject>, Error> {
    requirement
        .subjects
        .iter()
        .map(|(role, id)| {
            let binding = bindings
                .get(id)
                .ok_or(Error("MISSING_PUBLICATION_MEMBER"))?;
            Ok((
                role.clone(),
                CheckSubject {
                    materialization_id: binding.materialization_id.clone(),
                    result_id: binding.result_id.clone(),
                },
            ))
        })
        .collect()
}

/// Reconstruct the exact requested change set. Acceptance uses the same bounded
/// algorithm independently of the retained proposal's claimed root/write set.
fn propose(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    at: i64,
    base_root: &PublicationRoot,
    puts: &[String],
    removes: &[String],
) -> Result<(PreparedMap, Vec<String>), Error> {
    let mut nodes = Nodes {
        c,
        p,
        at,
        overlay: BTreeMap::new(),
    };
    let base = publication_map::verify(base_root, budget(p)?, &mut nodes)?;
    let mut changes = Vec::new();
    let mut coordinates = Vec::new();
    for id in puts {
        let materialized = materialization(c, p, owner, at, id)?;
        let value = binding(&materialized, id);
        coordinates.push(value.coordinate.id(p.limits)?);
        changes.push(Change::Put(value));
    }
    let mut found = Vec::new();
    if !removes.is_empty() {
        publication_map::export(&base, budget(p)?, &mut nodes, |value| {
            let id = value.coordinate.id(p.limits)?;
            if removes.binary_search(&id).is_ok() {
                found.push(id.clone());
                coordinates.push(id);
                changes.push(Change::Remove(value.coordinate.clone()));
            }
            Ok(())
        })?;
    }
    found.sort();
    if found != removes {
        return Err(Error("PUBLICATION_COORDINATE_NOT_FOUND"));
    }
    coordinates.sort();
    if coordinates.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error("DUPLICATE_PUBLICATION_COORDINATE"));
    }
    Ok((
        publication_map::prepare(&base, &changes, budget(p)?, &mut nodes)?,
        coordinates,
    ))
}

fn sorted_refs(values: &[String], domain: &str) -> Result<(), Error> {
    if values.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(Error("NONCANONICAL_PUBLICATION_SET"));
    }
    for id in values {
        flow_model::asset::content_ref(id, domain)?;
    }
    Ok(())
}

struct Mutation<'a> {
    request: &'a str,
    receipt: PublicationReceipt,
    records: Vec<Value>,
    transition: PublicationTransition,
}

enum CheckedPolicyActivation<H> {
    Replay(Value),
    Fresh {
        record: Value,
        digest: String,
        current: H,
    },
}

/// Policy activation creates and accepts its own candidate in one transaction;
/// ordinary publication first proposes, then explicitly accepts an existing one.
enum PublicationTransition {
    Propose(PublicationCandidate),
    Accept(Acceptance),
    ActivatePolicy(PublicationCandidate, Acceptance),
}

impl PublicationTransition {
    fn journal_labels(&self) -> (&'static str, &'static str) {
        match self {
            Self::Propose(_) => ("prepare_publication", "PUBLICATION_PREPARED"),
            Self::Accept(_) => ("accept_publication", "NATIVE_ASSETS_ACCEPTED"),
            Self::ActivatePolicy(..) => (
                "activate_publication_policy",
                "PUBLICATION_POLICY_ACTIVATED",
            ),
        }
    }

    fn into_writes(self) -> (Option<PublicationCandidate>, Option<Acceptance>) {
        match self {
            Self::Propose(candidate) => (Some(candidate), None),
            Self::Accept(acceptance) => (None, Some(acceptance)),
            Self::ActivatePolicy(candidate, acceptance) => (Some(candidate), Some(acceptance)),
        }
    }
}

/// A batch that passed fenced parent admission and exact reply and batch limits.
/// Its reads and durable writes use this same SQLite transaction and owner stamp.
struct AdmittedPublication<'connection, 'request> {
    tx: rusqlite::Transaction<'connection>,
    owner: &'connection OwnerStamp,
    profile: &'connection OperationalProfile,
    operation: &'static str,
    fact_kind: &'static str,
    request: &'request str,
    result: PublicationReceipt,
    records: Vec<Value>,
    candidate_write: Option<PublicationCandidate>,
    acceptance_write: Option<Acceptance>,
    fact_body: Value,
    reply: Value,
    next_state: Value,
    expected_inserted: i64,
    next: i64,
    count: i64,
    accepted_count: i64,
}

fn commit(store: &mut Store<'_>, mutation: Mutation<'_>) -> Result<PublicationReceipt, Error> {
    store.artifact_owner()?;
    admit_write(&store.root, &store.connection, store.profile)?;
    let tx = store
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    admit_publication(tx, &store.stamp, store.profile, mutation)?.write()
}

fn admit_publication<'connection, 'request>(
    tx: rusqlite::Transaction<'connection>,
    owner: &'connection OwnerStamp,
    profile: &'connection OperationalProfile,
    mut mutation: Mutation<'request>,
) -> Result<AdmittedPublication<'connection, 'request>, Error> {
    if stamp(&tx)? != *owner {
        return Err(Error("STALE_OWNER"));
    }
    let mut next_state = state(&tx)?;
    if next_state["head_acceptance"] != mutation.receipt.parent_event {
        return Err(Error("STALE_PARENT_ACCEPTANCE"));
    }
    let next = cut(&tx)?.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    mutation.receipt.committed_sequence = next.to_string();
    let (operation, fact_kind) = mutation.transition.journal_labels();
    let (candidate_write, mut acceptance_write) = mutation.transition.into_writes();
    if let Some(acceptance) = &mut acceptance_write {
        acceptance.committed_sequence = next.to_string();
    }
    let mut records = mutation.records;
    if let Some(body) = &acceptance_write {
        records.push(object!({"schema_version":1,"record_type":"acceptance","record_id":mutation.receipt.event_id,"payload":encoded(body)?}));
    }
    // Phase 2: finalize reply, deduplicated insertions, counters and aggregate
    // bytes before the first SQL mutation. A refused reply cannot publish a head.
    // Determine deduplicated insertions and the exact final projection before
    // admitting the batch. Counter digit growth is part of the measured state.
    let mut unique = BTreeMap::new();
    let mut expected_inserted = 0i64;
    for record in &records {
        let id = record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        if let Some(previous) = unique.insert(id, record) {
            if previous != record {
                return Err(Error("IDENTITY_COLLISION"));
            }
            continue;
        }
        let payload = identity::canonical(&record["payload"], profile.limits)?;
        let exists:Option<bool>=tx.query_row("SELECT domain=?2 AND format_major=1 AND canonical_body=?3 AND body_digest=?4 FROM records WHERE record_id=?1",
            params![id,record["record_type"].as_str(),payload,identity::blob_digest(&payload)],|row|row.get(0)).optional().map_err(db_error)?;
        match exists {
            Some(false) => return Err(Error("IDENTITY_COLLISION")),
            Some(true) => {}
            None => {
                expected_inserted = expected_inserted
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?
            }
        }
    }
    let accepted = i64::from(acceptance_write.is_some());
    let count = next_state["record_count"]
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .and_then(|n| n.checked_add(expected_inserted))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let accepted_count = next_state["accepted_event_count"]
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .and_then(|n| n.checked_add(accepted))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    next_state["record_count"] = count.to_string().into();
    next_state["accepted_event_count"] = accepted_count.to_string().into();
    next_state["last_sequence"] = next.to_string().into();
    if accepted != 0 {
        next_state["head_acceptance"] = mutation.receipt.event_id.clone().into();
    }
    let reply = encoded(&mutation.receipt)?;
    read_operation::response(profile, &reply)?;
    let journal = JournalFact {
        receipt: mutation.receipt.clone(),
        records: records
            .iter()
            .map(|record| {
                record["record_id"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or(Error("INVALID_RECORD"))
            })
            .collect::<Result<_, _>>()?,
        actor_uid: rustix::process::geteuid().as_raw().to_string(),
    };
    let fact_body = encoded(&journal)?;
    let mut bytes = identity::canonical(&fact_body, profile.limits)?
        .len()
        .checked_add(identity::canonical(&reply, profile.limits)?.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    for record in &records {
        bytes = bytes
            .checked_add(identity::canonical(record, profile.limits)?.len())
            .and_then(|n| {
                n.checked_add(
                    identity::canonical(&record["payload"], profile.limits)
                        .ok()?
                        .len(),
                )
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    bytes = bytes
        .checked_add(
            canonical(&next_state, profile)?
                .len()
                .checked_mul(2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > profile.limit("transaction_batch_bytes")?
        || profile.limit("transaction_batch_events")? < 1
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(AdmittedPublication {
        tx,
        owner,
        profile,
        operation,
        fact_kind,
        request: mutation.request,
        result: mutation.receipt,
        records,
        candidate_write,
        acceptance_write,
        fact_body,
        reply,
        next_state,
        expected_inserted,
        next,
        count,
        accepted_count,
    })
}

impl AdmittedPublication<'_, '_> {
    fn write(self) -> Result<PublicationReceipt, Error> {
        let Self {
            tx,
            owner,
            profile,
            operation,
            fact_kind,
            request,
            result,
            records,
            candidate_write,
            acceptance_write,
            fact_body,
            reply,
            next_state,
            expected_inserted,
            next,
            count,
            accepted_count,
        } = self;
        let mut inserted = 0i64;
        // Phase 3: records, fact, receipt, candidate/acceptance and head are one
        // rollback-protected mutation. No filesystem output installation occurs here.
        for record in &records {
            if insert_record(
                &tx,
                record["record_id"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                record["record_type"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                &record["payload"],
                next,
                profile,
            )? {
                inserted = inserted.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            }
        }
        if inserted != expected_inserted {
            return Err(Error("CORRUPT_STORE"));
        }
        let entity = result.event_id.as_ref().unwrap_or(&result.candidate_id);
        fact(&tx, next, owner, entity, fact_kind, &fact_body, profile)?;
        receipt(
            &tx,
            Intent {
                id: &result.intent_id,
                operation,
                request_digest: request,
            },
            &owner.incarnation,
            next,
            &reply,
            profile,
        )?;
        if let Some(candidate) = candidate_write {
            tx.execute("INSERT INTO candidates(candidate_id,base_acceptance,result_set_digest,policy_id,publication_root_id) VALUES(?1,?2,NULL,?3,?4)",params![result.candidate_id,candidate.parent_event(),candidate.policy_id(),candidate.root_id()]).map_err(db_error)?;
        }
        if let Some(body) = acceptance_write {
            tx.execute(
                "INSERT INTO accepted_events VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    result.event_id,
                    owner.incarnation,
                    result.parent_event,
                    result.candidate_id,
                    result.intent_id,
                    request,
                    body.reason,
                    next
                ],
            )
            .map_err(db_error)?;
        }
        tx.execute("UPDATE workspace_header SET head_acceptance=?1,last_sequence=?2,record_count=?3,accepted_event_count=?4 WHERE singleton=1",params![next_state["head_acceptance"].as_str(),next,count,accepted_count]).map_err(db_error)?;
        projection(&tx, "workspace", next, &next_state, profile)?;
        // Phase 4: hand off cooperative read limits before durable commit so a late
        // deadline cannot replace a successful commit with a budget-refusal claim.
        read_operation::commit_handoff(&tx)?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }
}

fn request(
    operation: &str,
    parent: &str,
    body: &Value,
    p: &OperationalProfile,
) -> Result<String, Error> {
    valid_event("acceptance", &Value::String(parent.to_owned()))
        .then_some(())
        .ok_or(Error("INVALID_PUBLICATION_EVENT"))?;
    Ok(identity::blob_digest(&identity::canonical(
        &object!({"operation":operation,"parent_event":parent,"body":body,"profile_id":p.profile_id}),
        p.limits,
    )?))
}
fn replay(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    digest: &str,
) -> Result<Option<PublicationReceipt>, Error> {
    let Some(value) = lookup(c, intent, digest, p)? else {
        return Ok(None);
    };
    let receipt: PublicationReceipt =
        serde_json::from_value(value.clone()).map_err(|_| Error("CORRUPT_STORE"))?;
    let sequence = receipt
        .committed_sequence
        .parse::<i64>()
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let fact = journal(c, p, sequence, cut(c)?)?;
    if fact["receipt"] != value {
        return Err(Error("CORRUPT_STORE"));
    }
    // Replay validates the receipt's historical chain, never the current head
    // as a substitute and never by moving the accepted head backwards.
    let historical = head(c, p, sequence)?;
    if historical.event != receipt.event_id.as_deref().unwrap_or(&receipt.parent_event) {
        return Err(Error("CORRUPT_STORE"));
    }
    let (root, _) = stored(c, p, &receipt.root_id, "publication_root", sequence, false)
        .map_err(required_history)?;
    let root = flow_model::release::parse_root(&root, p.limits)?;
    let mut nodes = Nodes {
        c,
        p,
        at: sequence,
        overlay: BTreeMap::new(),
    };
    publication_map::verify(&root, budget(p)?, &mut nodes)?;
    read_operation::response(p, &value)?;
    Ok(Some(receipt))
}

impl Store<'_> {
    /// Common one-asset quality policy: bind the sole declared check role to the
    /// captured coordinate. Multi-subject policies require explicit role maps.
    pub fn activate_materialization_policy(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        parent: &str,
        materialization_id: &str,
        contract_id: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let derived = (|| {
            let at = cut(&self.connection)?;
            read_operation::bind_root(&self.connection, self.profile, &self.root)?;
            let materialized = materialization(
                &self.connection,
                self.profile,
                &self.stamp,
                at,
                materialization_id,
            )?;
            let contract =
                checks::contract(&self.connection, self.profile, &self.stamp, at, contract_id)?;
            if contract.subjects().len() != 1 {
                return Err(Error("EXPLICIT_PUBLICATION_ROLES_REQUIRED"));
            }
            let coordinate = binding(&materialized, materialization_id).coordinate;
            let id = coordinate.id(self.profile.limits)?;
            Ok(PublicationPolicy {
                kind: flow_model::publication_policy::KIND.to_owned(),
                revision: "1".to_owned(),
                mode: flow_model::publication_policy::PublicationMode::NativeJsonResults,
                members: vec![
                    flow_model::publication_policy::PublicationMember::native_source_runs(
                        coordinate,
                    ),
                ],
                requirements: vec![flow_model::publication_policy::CheckRequirement {
                    name: "quality".to_owned(),
                    contract_id: contract_id.to_owned(),
                    applies_to: vec![id.clone()],
                    subjects: BTreeMap::from([(contract.subjects()[0].clone(), id)]),
                }],
                release_groups: vec![],
            })
        })();
        let declaration = operation.finish(&self.connection, derived)?;
        self.activate_publication_policy(expected, intent, parent, &declaration)
    }
    pub fn register_publication_policy(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            flow_model::publication_policy::parse_record(record, self.profile.limits)?;
            self.register_context_record(expected, intent, record, "policy")
        })();
        operation.finish(&self.connection, result)
    }
    pub fn activate_publication_policy(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        parent: &str,
        declaration: &PublicationPolicy,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        // Do not write a policy record on replay or on a preflight refusal.
        let checked = self
            .check_policy_activation(expected, intent, parent, declaration, drop)
            .map(|checked| match checked {
                CheckedPolicyActivation::Replay(prior) => Some(prior),
                CheckedPolicyActivation::Fresh { .. } => None,
            });
        if let Some(prior) = operation.finish(&self.connection, checked)? {
            return Ok(prior);
        }
        self.register_publication_policy(
            expected,
            &child_intent(intent, "policy")?,
            &declaration.record(self.profile.limits)?,
        )?;
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.activate_publication_policy_inner(expected, intent, parent, declaration);
        operation.finish(&self.connection, result)
    }
    fn check_policy_activation<H>(
        &self,
        expected: &OwnerStamp,
        intent: &str,
        parent: &str,
        declaration: &PublicationPolicy,
        retain_head: impl FnOnce(Head) -> H,
    ) -> Result<CheckedPolicyActivation<H>, Error> {
        valid_intent(intent)?;
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let record = declaration.record(self.profile.limits)?;
        let digest = request("activate_publication_policy", parent, &record, self.profile)?;
        if let Some(receipt) = replay(&self.connection, self.profile, intent, &digest)? {
            // As on return to the caller, release request data before encoding
            // the reply whose size replay already checked.
            drop((digest, record));
            return encoded(&receipt).map(CheckedPolicyActivation::Replay);
        }
        let current = head(&self.connection, self.profile, cut(&self.connection)?)?;
        if current.event != parent {
            return Err(Error("STALE_PARENT_ACCEPTANCE"));
        }
        // Preflight uses only the equality check. It need not retain the head
        // while authenticating references; the fresh write phase still needs it.
        let current = retain_head(current);
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        validate_policy_references(
            &self.connection,
            self.profile,
            &self.stamp,
            cut(&self.connection)?,
            declaration,
        )?;
        Ok(CheckedPolicyActivation::Fresh {
            record,
            digest,
            current,
        })
    }

    fn activate_publication_policy_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        parent: &str,
        declaration: &PublicationPolicy,
    ) -> Result<Value, Error> {
        // Registration committed separately. Recheck under the fresh operation;
        // preflight data does not authorize publication after that handoff.
        let (record, digest, current) = match self.check_policy_activation(
            expected,
            intent,
            parent,
            declaration,
            std::convert::identity,
        )? {
            CheckedPolicyActivation::Replay(prior) => return Ok(prior),
            CheckedPolicyActivation::Fresh {
                record,
                digest,
                current,
            } => (record, digest, current),
        };
        let mut nodes = Nodes {
            c: &self.connection,
            p: self.profile,
            at: cut(&self.connection)?,
            overlay: BTreeMap::new(),
        };
        publication_map::verify(&current.root, budget(self.profile)?, &mut nodes)?;
        let root = current.root.record(self.profile.limits)?;
        let candidate = PublicationCandidate::PolicyActivation {
            workspace_id: state(&self.connection)?["workspace_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            incarnation: self.stamp.incarnation.clone(),
            parent_event: parent.to_owned(),
            policy_id: record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned(),
            root_id: current.root.id(self.profile.limits)?,
        };
        let candidate_record = candidate.record(self.profile.limits)?;
        let event = event_id("acceptance")?;
        let receipt = PublicationReceipt {
            intent_id: intent.to_owned(),
            incarnation: self.stamp.incarnation.clone(),
            owner_generation: self.stamp.generation.to_string(),
            committed_sequence: "0".to_owned(),
            candidate_id: candidate_record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned(),
            root_id: candidate.root_id().to_owned(),
            policy_id: candidate.policy_id().to_owned(),
            parent_event: parent.to_owned(),
            validation_id: None,
            check_ids: vec![],
            checks: None,
            event_id: Some(event),
            scope: "POLICY_ACTIVATION".to_owned(),
        };
        let acceptance = Acceptance::from_receipt(
            &receipt,
            candidate.workspace_id(),
            &digest,
            "POLICY_ACTIVATION",
        );
        // The declaration transaction ended; activation has a fresh meter and a
        // distinct irreversible commit handoff.
        commit(
            self,
            Mutation {
                request: &digest,
                receipt,
                records: vec![root, candidate_record],
                transition: PublicationTransition::ActivatePolicy(candidate, acceptance),
            },
        )
        .and_then(|value| encoded(&value))
    }

    pub fn prepare_publication(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        parent: &str,
        puts: &[String],
        removes: &[String],
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.prepare_publication_inner(expected, intent, parent, puts, removes);
        operation.finish(&self.connection, result)
    }
    fn prepare_publication_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        parent: &str,
        puts: &[String],
        removes: &[String],
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        sorted_refs(puts, "materialization")?;
        sorted_refs(removes, "asset_coordinate")?;
        let digest = request(
            "prepare_publication",
            parent,
            &object!({"puts":puts,"removes":removes}),
            self.profile,
        )?;
        if let Some(prior) = replay(&self.connection, self.profile, intent, &digest)? {
            return encoded(&prior);
        }
        let at = cut(&self.connection)?;
        let current = head(&self.connection, self.profile, at)?;
        if current.event != parent {
            return Err(Error("STALE_PARENT_ACCEPTANCE"));
        }
        let policy_id = current.policy.ok_or(Error("PUBLICATION_POLICY_REQUIRED"))?;
        let effective = policy(&self.connection, self.profile, &self.stamp, at, &policy_id)?;
        validate_policy_references(&self.connection, self.profile, &self.stamp, at, &effective)?;
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        let (prepared, coordinates) = propose(
            &self.connection,
            self.profile,
            &self.stamp,
            at,
            &current.root,
            puts,
            removes,
        )?;
        for group in &effective.release_groups {
            if group
                .members
                .iter()
                .any(|id| coordinates.binary_search(id).is_ok())
                && group
                    .members
                    .iter()
                    .any(|id| coordinates.binary_search(id).is_err())
            {
                return Err(Error("MISSING_RELEASE_GROUP_MEMBER"));
            }
        }
        let mut records = prepared.records().to_vec();
        let overlay = records
            .iter()
            .map(|record| {
                Ok((
                    record["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?
                        .to_owned(),
                    record.clone(),
                ))
            })
            .collect::<Result<BTreeMap<_, _>, Error>>()?;
        let root = prepared.root().manifest();
        let bindings = view(
            &self.connection,
            self.profile,
            &self.stamp,
            at,
            root,
            &effective,
            overlay,
        )?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error("CLOCK_UNAVAILABLE"))?
            .as_millis();
        let context = EvaluationContext {
            profile_id: self.profile.profile_id.clone(),
            read_cut: at.to_string(),
            evaluated_at_ms: now.to_string(),
        };
        let mut evaluations = Vec::new();
        let mut check_ids = Vec::new();
        let mut verdict = Verdict::Pass;
        let evaluator = checks::EvaluatorSelection::default();
        for requirement in &effective.requirements {
            let subjects = expected_subjects(requirement, &bindings)?;
            let ids = subjects
                .iter()
                .map(|(name, value)| (name.clone(), value.materialization_id.clone()))
                .collect();
            let evidence = checks::derive(
                &self.connection,
                self.profile,
                &self.stamp,
                &requirement.contract_id,
                &ids,
                context.clone(),
                &evaluator,
            )?;
            if evidence.subjects != subjects {
                return Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"));
            }
            if evidence.verdict == Verdict::Error {
                verdict = Verdict::Error;
            } else if evidence.verdict != Verdict::Pass && verdict != Verdict::Error {
                verdict = Verdict::Fail;
            }
            let record = evidence.record(self.profile.limits)?;
            let check_id = record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            evaluations.push(RequirementEvaluation {
                name: requirement.name.clone(),
                contract_id: requirement.contract_id.clone(),
                subjects,
                check_id: check_id.clone(),
            });
            check_ids.push(check_id);
            records.push(record);
        }
        let root_id = root.id(self.profile.limits)?;
        let validation = PublicationValidation {
            kind: flow_model::publication::VALIDATION_KIND.to_owned(),
            root_id: root_id.clone(),
            parent_event: parent.to_owned(),
            policy_id: policy_id.clone(),
            request_digest: digest.clone(),
            implementation_id: evaluator
                .implementation_id(&self.connection, self.profile)?
                .to_owned(),
            context,
            requirements: evaluations,
        };
        let validation_record = validation.record(self.profile.limits)?;
        let validation_id = validation_record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?
            .to_owned();
        let candidate = PublicationCandidate::Assets {
            workspace_id: state(&self.connection)?["workspace_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            incarnation: self.stamp.incarnation.clone(),
            parent_event: parent.to_owned(),
            policy_id: policy_id.clone(),
            root_id: root_id.clone(),
            validation_id: validation_id.clone(),
            put_materialization_ids: puts.to_vec(),
            remove_coordinate_ids: removes.to_vec(),
            write_coordinates: coordinates,
        };
        let candidate_record = candidate.record(self.profile.limits)?;
        let receipt = PublicationReceipt {
            intent_id: intent.to_owned(),
            incarnation: self.stamp.incarnation.clone(),
            owner_generation: self.stamp.generation.to_string(),
            committed_sequence: "0".to_owned(),
            candidate_id: candidate_record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned(),
            root_id,
            policy_id,
            parent_event: parent.to_owned(),
            validation_id: Some(validation_id),
            check_ids,
            checks: if effective.requirements.is_empty() {
                None
            } else {
                Some(verdict)
            },
            event_id: None,
            scope: "PREPARATION".to_owned(),
        };
        records.push(validation_record);
        records.push(candidate_record);
        commit(
            self,
            Mutation {
                request: &digest,
                receipt,
                records,
                transition: PublicationTransition::Propose(candidate),
            },
        )
        .and_then(|receipt| encoded(&receipt))
    }

    pub fn accept_publication(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        candidate_id: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.accept_publication_inner(expected, intent, candidate_id);
        operation.finish(&self.connection, result)
    }
    fn accept_publication_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        candidate_id: &str,
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let at = cut(&self.connection)?;
        let (record, born) = stored(
            &self.connection,
            self.profile,
            candidate_id,
            "candidate",
            at,
            false,
        )?;
        validate_group_birth(&self.connection, self.profile, candidate_id, born, at)?;
        let candidate = flow_model::publication::parse_candidate(&record, self.profile.limits)?;
        let PublicationCandidate::Assets {
            validation_id,
            write_coordinates,
            put_materialization_ids,
            remove_coordinate_ids,
            ..
        } = &candidate
        else {
            return Err(Error("INVALID_PUBLICATION_CANDIDATE"));
        };
        let digest = request(
            "accept_publication",
            candidate.parent_event(),
            &object!({"candidate_id":candidate_id}),
            self.profile,
        )?;
        if let Some(prior) = replay(&self.connection, self.profile, intent, &digest)? {
            return encoded(&prior);
        }
        let current = head(&self.connection, self.profile, at)?;
        if current.event != candidate.parent_event() {
            return Err(Error("STALE_PARENT_ACCEPTANCE"));
        }
        if current.policy.as_deref() != Some(candidate.policy_id())
            || candidate.incarnation() != self.stamp.incarnation
            || candidate.workspace_id() != state(&self.connection)?["workspace_id"]
        {
            return Err(Error("PUBLICATION_POLICY_MISMATCH"));
        }
        let effective = policy(
            &self.connection,
            self.profile,
            &self.stamp,
            at,
            candidate.policy_id(),
        )?;
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        let (rebuilt, coordinates) = propose(
            &self.connection,
            self.profile,
            &self.stamp,
            at,
            &current.root,
            put_materialization_ids,
            remove_coordinate_ids,
        )?;
        if rebuilt.root().manifest().id(self.profile.limits)? != candidate.root_id()
            || coordinates != *write_coordinates
        {
            return Err(Error("PUBLICATION_VALIDATION_SCOPE_MISMATCH"));
        }
        let (root, sequence) = stored(
            &self.connection,
            self.profile,
            candidate.root_id(),
            "publication_root",
            at,
            false,
        )?;
        validate_group_birth(
            &self.connection,
            self.profile,
            candidate.root_id(),
            sequence,
            at,
        )?;
        let root = flow_model::release::parse_root(&root, self.profile.limits)?;
        let bindings = view(
            &self.connection,
            self.profile,
            &self.stamp,
            at,
            &root,
            &effective,
            BTreeMap::new(),
        )?;
        for group in &effective.release_groups {
            if group
                .members
                .iter()
                .any(|id| write_coordinates.binary_search(id).is_ok())
                && group
                    .members
                    .iter()
                    .any(|id| write_coordinates.binary_search(id).is_err())
            {
                return Err(Error("MISSING_RELEASE_GROUP_MEMBER"));
            }
        }
        let (record, sequence) = stored(
            &self.connection,
            self.profile,
            validation_id,
            "publication_validation",
            at,
            false,
        )?;
        validate_group_birth(&self.connection, self.profile, validation_id, sequence, at)?;
        let validation = flow_model::publication::parse_validation(&record, self.profile.limits)?;
        let expected_request = request(
            "prepare_publication",
            candidate.parent_event(),
            &object!({"puts":put_materialization_ids,"removes":remove_coordinate_ids}),
            self.profile,
        )?;
        if validation.root_id != candidate.root_id()
            || validation.parent_event != candidate.parent_event()
            || validation.policy_id != candidate.policy_id()
            || validation.request_digest != expected_request
            || validation.context.profile_id != self.profile.profile_id
            || validation
                .context
                .read_cut
                .parse::<i64>()
                .ok()
                .is_none_or(|cut| cut >= born)
            || validation.requirements.len() != effective.requirements.len()
        {
            return Err(Error("PUBLICATION_VALIDATION_SCOPE_MISMATCH"));
        }
        let mut check_ids = Vec::new();
        let evaluator = checks::EvaluatorSelection::default();
        for (required, evaluation) in effective.requirements.iter().zip(&validation.requirements) {
            let subjects = expected_subjects(required, &bindings)?;
            if required.name != evaluation.name
                || required.contract_id != evaluation.contract_id
                || subjects != evaluation.subjects
            {
                return Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"));
            }
            let (record, sequence) = stored(
                &self.connection,
                self.profile,
                &evaluation.check_id,
                "check",
                at,
                false,
            )?;
            validate_group_birth(
                &self.connection,
                self.profile,
                &evaluation.check_id,
                sequence,
                at,
            )?;
            checks::validate_evidence_with_selection(
                &self.connection,
                self.profile,
                &self.stamp,
                at,
                &record,
                &evaluator,
            )?;
            let evidence = CheckEvidence::parse(&record["payload"], self.profile.limits)?;
            checks::require_bound_pass(
                &evidence,
                &required.contract_id,
                &subjects,
                &validation.context,
                &validation.implementation_id,
            )?;
            check_ids.push(evaluation.check_id.clone());
        }
        evaluator.validate_retained_implementation(
            &self.connection,
            self.profile,
            &validation.implementation_id,
        )?;
        let event = event_id("acceptance")?;
        let receipt = PublicationReceipt {
            intent_id: intent.to_owned(),
            incarnation: self.stamp.incarnation.clone(),
            owner_generation: self.stamp.generation.to_string(),
            committed_sequence: "0".to_owned(),
            candidate_id: candidate_id.to_owned(),
            root_id: candidate.root_id().to_owned(),
            policy_id: candidate.policy_id().to_owned(),
            parent_event: candidate.parent_event().to_owned(),
            validation_id: Some(validation_id.clone()),
            checks: if check_ids.is_empty() {
                None
            } else {
                Some(Verdict::Pass)
            },
            check_ids,
            event_id: Some(event),
            scope: "ASSET_PUBLICATION".to_owned(),
        };
        let acceptance =
            Acceptance::from_receipt(&receipt, candidate.workspace_id(), &digest, "PUBLISH");
        commit(
            self,
            Mutation {
                request: &digest,
                receipt,
                records: vec![],
                transition: PublicationTransition::Accept(acceptance),
            },
        )
        .and_then(|value| encoded(&value))
    }
}

impl Snapshot<'_> {
    /// Resolve one exact native coordinate at this finite read cut. Absence is
    /// explicit (`found: false`, `binding: null`), including empty genesis.
    /// This revalidates the full accepted chain and map, not just a lookup path;
    /// it neither evaluates current health nor grants publication authority.
    /// Historical mode authenticates the selected event's chain and full map at
    /// its original acceptance sequence, not the later current head or map.
    pub fn publication_binding(&self, lookup: &PublicationLookup) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let publication_cut = match &lookup.at {
                Some(event) => acceptance_cut(&self.connection, self.cut, event)?,
                None => self.cut,
            };
            let current = head(&self.connection, self.profile, publication_cut)?;
            if lookup
                .at
                .as_ref()
                .is_some_and(|event| event != &current.event)
            {
                return Err(Error("CORRUPT_STORE"));
            }
            if lookup
                .head
                .as_ref()
                .is_some_and(|pin| pin != &current.event)
            {
                return Err(Error("STALE_CURSOR"));
            }
            let mut nodes = Nodes {
                c: &self.connection,
                p: self.profile,
                at: publication_cut,
                overlay: BTreeMap::new(),
            };
            let verified =
                publication_map::verify(&current.root, budget(self.profile)?, &mut nodes)?;
            let mut output = PageOutput::new(self.profile);
            // Match borrowed bindings, never clone an unadmitted component or
            // stop at a hit. Late native corruption outranks output refusal.
            // Coordinate hashing uses the existing bounded native model helper,
            // as page cursors do. Map byte/work and parser caps bound this full
            // scan; these work proxies are not exact CPU/hash accounting.
            publication_map::export(&verified, budget(self.profile)?, &mut nodes, |binding| {
                if binding.coordinate.id(self.profile.limits)? == lookup.coordinate_id {
                    output.push(binding, self.profile)?;
                }
                Ok(())
            })?;
            let binding = output.finish()?.pop();
            let mut data = object!({
                "head_acceptance": current.event,
                "policy_id": current.policy,
                "root": current.root.record(self.profile.limits)?,
                "coordinate_id": lookup.coordinate_id,
                "found": binding.is_some(),
                "binding": null,
                "read_cut": self.cut.to_string(),
                "current_health": "NOT_EVALUATED"
            });
            data["binding"] = binding.unwrap_or(Value::Null);
            if lookup.at.is_some() {
                data["lookup_mode"] = Value::String("HISTORICAL".into());
                data["publication_cut"] = Value::String(publication_cut.to_string());
            }
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }

    /// A bounded response, not a bounded/sublinear history read. Every request
    /// rechecks the original native chain and the entire map at this read cut.
    pub fn publication_page(&self, page: &PublicationPage) -> Result<Value, Error> {
        if page.limit > self.profile.limit("map_keys")?.min(self.profile.query_rows) {
            return Err(Error("PUBLICATION_SELECTOR"));
        }
        let operation = self.read_operation()?;
        let result = (|| {
            let publication_cut = match &page.at {
                Some(event) => acceptance_cut(&self.connection, self.cut, event)?,
                None => self.cut,
            };
            let current = head(&self.connection, self.profile, publication_cut)?;
            if page
                .at
                .as_ref()
                .is_some_and(|event| event != &current.event)
            {
                return Err(Error("CORRUPT_STORE"));
            }
            if page.head.as_ref().is_some_and(|pin| pin != &current.event) {
                return Err(Error("STALE_CURSOR"));
            }
            let mut nodes = Nodes {
                c: &self.connection,
                p: self.profile,
                at: publication_cut,
                overlay: BTreeMap::new(),
            };
            let verified =
                publication_map::verify(&current.root, budget(self.profile)?, &mut nodes)?;
            let mut output = PageOutput::new(self.profile);
            let mut found = page.after.is_none();
            let mut more = false;
            let mut last = None;
            // No early visitor break: late invalid/missing nodes retain native
            // error priority, including when output admission has already failed.
            publication_map::export(&verified, budget(self.profile)?, &mut nodes, |binding| {
                if !found {
                    found = page.after.as_deref()
                        == Some(binding.coordinate.id(self.profile.limits)?.as_str());
                } else if output.selected < page.limit {
                    output.push(binding, self.profile)?;
                    last = Some(binding.coordinate.id(self.profile.limits)?);
                } else {
                    more = true;
                }
                Ok(())
            })?;
            if !found {
                return Err(Error("PUBLICATION_CURSOR_NOT_FOUND"));
            }
            let bindings = output.finish()?;
            let mut data = object!({
                "head_acceptance": current.event,
                "policy_id": current.policy,
                "root": current.root.record(self.profile.limits)?,
                "bindings": [],
                "read_cut": self.cut.to_string(),
                "current_health": "NOT_EVALUATED",
                "complete": !more,
                "next_after": if more { last } else { None }
            });
            data["bindings"] = Value::Array(bindings);
            if page.at.is_some() {
                data["page_mode"] = Value::String("HISTORICAL".into());
                data["publication_cut"] = Value::String(publication_cut.to_string());
            }
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }

    pub fn publication(&self) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let current = head(&self.connection, self.profile, self.cut)?;
            let mut nodes = Nodes {
                c: &self.connection,
                p: self.profile,
                at: self.cut,
                overlay: BTreeMap::new(),
            };
            let verified =
                publication_map::verify(&current.root, budget(self.profile)?, &mut nodes)?;
            let mut bindings = Vec::new();
            publication_map::export(&verified, budget(self.profile)?, &mut nodes, |binding| {
                bindings.push(binding.clone());
                Ok(())
            })?;
            let data = object!({"head_acceptance":current.event,"policy_id":current.policy,"root":current.root.record(self.profile.limits)?,"bindings":bindings,"read_cut":self.cut.to_string(),"current_health":"NOT_EVALUATED"});
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}

/// An exact native coordinate selector, validated before copying any input.
/// An optional acceptance-event pin fixes both the root and effective policy;
/// even a policy-only successor returns `STALE_CURSOR`.
/// `at_acceptance` instead selects an immutable historical acceptance cut.
#[derive(Debug)]
pub struct PublicationLookup {
    coordinate_id: String,
    head: Option<String>,
    at: Option<String>,
}
impl PublicationLookup {
    pub fn new(coordinate_id: &str, head: Option<&str>) -> Result<Self, Error> {
        if flow_model::asset::content_ref(coordinate_id, "asset_coordinate").is_err()
            || head.is_some_and(|id| !identity::is_event_id("acceptance", id))
        {
            return Err(Error("PUBLICATION_SELECTOR"));
        }
        Ok(Self {
            coordinate_id: coordinate_id.to_owned(),
            head: head.map(str::to_owned),
            at: None,
        })
    }

    /// Inspect the root/policy accepted at this original native event, not the
    /// current head. This is deliberately distinct from a current-head pin.
    pub fn at_acceptance(coordinate_id: &str, event: &str) -> Result<Self, Error> {
        if flow_model::asset::content_ref(coordinate_id, "asset_coordinate").is_err()
            || !identity::is_event_id("acceptance", event)
        {
            return Err(Error("PUBLICATION_SELECTOR"));
        }
        Ok(Self {
            coordinate_id: coordinate_id.to_owned(),
            head: None,
            at: Some(event.to_owned()),
        })
    }
}

// The projection selects a cut, never authority. head() authenticates the native
// record/fact/journal/index and strictly older ancestry at that original cut.
// An orphaned native event must not masquerade as ordinary unknown-ID absence.
fn acceptance_cut(c: &Connection, at: i64, event: &str) -> Result<i64, Error> {
    read_operation::step(c, 1)?;
    let selected: Option<i64> = c
        .query_row(
            "SELECT committed_sequence FROM accepted_events WHERE event_id=?1",
            [event],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let Some(selected) = selected else {
        read_operation::step(c, 1)?;
        let orphan: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1)",
            [event], |row| row.get(0),
        ).map_err(db_error)?;
        return Err(Error(if orphan {
            "CORRUPT_STORE"
        } else {
            "PUBLICATION_ACCEPTANCE_NOT_FOUND"
        }));
    };
    if selected < 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    if selected > at {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    Ok(selected)
}

/// Validated, stateless selectors. Cursors name an existing coordinate in native
/// export order, not a lexical range of coordinate hashes. Pinning the acceptance
/// event also pins its root and policy; a policy-only successor is stale too.
/// `at_acceptance` instead uses that immutable historical event for continuation.
#[derive(Debug)]
pub struct PublicationPage {
    limit: usize,
    after: Option<String>,
    head: Option<String>,
    at: Option<String>,
}
impl PublicationPage {
    pub fn new(limit: usize, after: Option<&str>, head: Option<&str>) -> Result<Self, Error> {
        if limit == 0
            || (after.is_some() && head.is_none())
            || head.is_some_and(|id| !identity::is_event_id("acceptance", id))
            || after
                .is_some_and(|id| flow_model::asset::content_ref(id, "asset_coordinate").is_err())
        {
            return Err(Error("PUBLICATION_SELECTOR"));
        }
        Ok(Self {
            limit,
            after: after.map(str::to_owned),
            head: head.map(str::to_owned),
            at: None,
        })
    }

    /// Enumerate the complete map selected by an original native acceptance.
    /// The historical event itself pins continuation; no current-head pin is used.
    pub fn at_acceptance(limit: usize, after: Option<&str>, event: &str) -> Result<Self, Error> {
        // Reuse selector validation before copying; the event satisfies the
        // continuation pin requirement, then becomes the historical selector.
        let mut page = Self::new(limit, after, Some(event))?;
        page.at = page.head.take();
        Ok(page)
    }
}

// Page-local requested-storage bound, independent of the unchanged map/cache/read
// proof budgets. Count borrowed serialization without allocating a binding clone
// or a byte buffer. Each JSON node/key/string uses at least one wire byte. 1024
// bytes per wire byte conservatively covers Value/BTree entries, strings, array
// capacity and old/new Vec backing overlap (not allocator RSS). No typed Binding
// is cloned; to_value borrows the currently visited binding. The fixed allowance
// covers response keys/root/IDs/selectors (including historical mode and a <=19
// digit publication cut); historical adds <128 wire bytes and <2048 requested
// bytes within the existing 4096-wire/16384-retained fixed allowances. Four
// response buffers cover canonical
// Vec growth and CLI admission. This is not an aggregate DX009 memory proof.
struct PageOutput {
    values: Vec<Value>,
    selected: usize,
    wire: usize,
    retained: usize,
    failed: bool,
}
impl PageOutput {
    fn new(p: &OperationalProfile) -> Self {
        let retained = p
            .query_bytes
            .min(p.limits.bytes)
            .checked_mul(4)
            .and_then(|n| n.checked_add(16_384));
        Self {
            values: Vec::new(),
            selected: 0,
            wire: 4096,
            retained: retained.unwrap_or(usize::MAX),
            failed: p.query_bytes.min(p.limits.bytes) < 4096
                || retained
                    .is_none_or(|n| !p.limit("parser_memory_bytes").is_ok_and(|cap| n <= cap)),
        }
    }
    fn push(&mut self, binding: &PublishedBinding, p: &OperationalProfile) -> Result<(), Error> {
        self.selected += 1;
        if self.failed {
            return Ok(());
        }
        let mut count = PageBytes(0);
        if serde_json::to_writer(&mut count, binding).is_err() {
            self.failed = true;
            return Ok(());
        }
        let wire = self
            .wire
            .checked_add(count.0)
            .and_then(|n| n.checked_add(1));
        let retained = count
            .0
            .checked_mul(1024)
            .and_then(|n| self.retained.checked_add(n));
        if wire.is_none_or(|n| n > p.query_bytes.min(p.limits.bytes))
            || retained.is_none_or(|n| !p.limit("parser_memory_bytes").is_ok_and(|cap| n <= cap))
        {
            self.failed = true;
            return Ok(());
        }
        // Admission precedes both array growth and conversion, including variable
        // partition trees and deployment scope strings.
        if self.values.try_reserve_exact(1).is_err() {
            self.failed = true;
            return Ok(());
        }
        self.values
            .push(serde_json::to_value(binding).map_err(|_| Error("ENCODE_FAILED"))?);
        self.wire = wire.ok_or(Error("RESOURCE_LIMIT"))?;
        self.retained = retained.ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    fn finish(self) -> Result<Vec<Value>, Error> {
        if self.failed {
            Err(Error("RESOURCE_LIMIT"))
        } else {
            Ok(self.values)
        }
    }
}
struct PageBytes(usize);
impl std::io::Write for PageBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("page size"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod boundary_tests {
    use crate::test_scratch::Scratch;
    #[test]
    fn publication_lookup_validates_exact_domain_before_copying() {
        let coordinate = format!("asset_coordinate:sha256:{}", "1".repeat(64));
        let head = "acceptance:r128:11111111111111111111111111111111";
        assert!(PublicationLookup::new(&coordinate, None).is_ok());
        assert!(PublicationLookup::new(&coordinate, Some(head)).is_ok());
        assert!(PublicationLookup::at_acceptance(&coordinate, head).is_ok());
        for id in [
            "".to_owned(),
            "--json".to_owned(),
            format!("asset_key:sha256:{}", "1".repeat(64)),
            format!("asset_coordinate:sha256:{}", "A".repeat(64)),
            "界".repeat(100_000),
            format!("{coordinate}x"),
        ] {
            assert_eq!(
                PublicationLookup::new(&id, None).unwrap_err().0,
                "PUBLICATION_SELECTOR"
            );
            assert_eq!(
                PublicationLookup::at_acceptance(&id, head).unwrap_err().0,
                "PUBLICATION_SELECTOR"
            );
        }
        assert_eq!(
            PublicationLookup::new(&coordinate, Some("bad"))
                .unwrap_err()
                .0,
            "PUBLICATION_SELECTOR"
        );
        for event in [
            "bad",
            "--json",
            "command:r128:11111111111111111111111111111111",
            &coordinate,
            &"界".repeat(100_000),
        ] {
            assert_eq!(
                PublicationLookup::at_acceptance(&coordinate, event)
                    .unwrap_err()
                    .0,
                "PUBLICATION_SELECTOR"
            );
        }
    }

    #[test]
    fn publication_page_selectors_are_validated_before_copying() {
        let head = "acceptance:r128:11111111111111111111111111111111";
        let cursor = format!("asset_coordinate:sha256:{}", "1".repeat(64));
        assert!(PublicationPage::new(1, None, None).is_ok());
        assert!(PublicationPage::new(1, Some(&cursor), Some(head)).is_ok());
        let historical = PublicationPage::at_acceptance(1, Some(&cursor), head).unwrap();
        assert_eq!(historical.at.as_deref(), Some(head));
        assert!(historical.head.is_none());
        for (limit, after, event) in [
            (0, None, head),
            (1, Some("bad"), head),
            (
                1,
                Some(cursor.as_str()),
                "command:r128:11111111111111111111111111111111",
            ),
            (1, None, "--json"),
            (1, None, &"界".repeat(100_000)),
        ] {
            assert_eq!(
                PublicationPage::at_acceptance(limit, after, event)
                    .unwrap_err()
                    .0,
                "PUBLICATION_SELECTOR"
            );
        }
        for (limit, after, pin) in [
            (0, None, None),
            (1, Some(cursor.as_str()), None),
            (1, Some("bad"), Some(head)),
            (1, None, Some("--json")),
        ] {
            assert_eq!(
                PublicationPage::new(limit, after, pin).unwrap_err().0,
                "PUBLICATION_SELECTOR"
            );
        }
    }

    #[test]
    fn publication_page_pre_growth_bound_covers_variable_binding_and_array_overlap() {
        let mut p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let vector: Value = serde_json::from_slice(include_bytes!(
            "../../../contracts/candidate_map/vectors-v1.json"
        ))
        .unwrap();
        let binding: PublishedBinding = serde_json::from_value(object!({
            "coordinate":vector["coordinate"],
            "asset_binding_id":vector["binding_ids"]["asset_binding_id"],
            "materialization_id":vector["binding_ids"]["materialization_id"],
            "result_id":vector["binding_ids"]["result_id"]
        }))
        .unwrap();
        let mut wide = binding.clone();
        wide.coordinate.scope.name = vec!["variable".repeat(10); 8];
        // Include a variable typed partition tree, not just the fixed ID fields.
        wide.coordinate.partition = Some(flow_model::asset::PartitionCoordinate {
            space_revision_id: format!("partition_space:sha256:{}", "1".repeat(64)),
            values: [(
                "axis".into(),
                object!({"tag":"text","value":"wide".repeat(100)}),
            )]
            .into(),
        });
        wide.validate(p.limits).unwrap();
        let encoded = serde_json::to_vec(&wide).unwrap();
        let mut count = PageBytes(0);
        serde_json::to_writer(&mut count, &wide).unwrap();
        assert_eq!(count.0, encoded.len());
        let mut output = PageOutput::new(&p);
        output.push(&binding, &p).unwrap();
        let old = output.retained;
        output.push(&wide, &p).unwrap();
        assert_eq!(output.retained - old, encoded.len() * 1024);
        assert_eq!(
            output.finish().unwrap(),
            vec![
                serde_json::to_value(&binding).unwrap(),
                serde_json::to_value(&wide).unwrap()
            ]
        );

        let mut refused = PageOutput::new(&p);
        // Exactly one byte short of the component admission. No Value or Vec
        // element is allocated; the late Resource result is retained for export.
        let cap = refused.retained + encoded.len() * 1024 - 1;
        p.payload["limits"]["parser_memory_bytes"] = cap.to_string().into();
        refused.push(&wide, &p).unwrap();
        assert!(refused.values.is_empty());
        assert_eq!(refused.values.capacity(), 0);
        assert_eq!(refused.finish().unwrap_err().0, "RESOURCE_LIMIT");
        p.query_bytes = 4095;
        assert_eq!(
            PageOutput::new(&p).finish().unwrap_err().0,
            "RESOURCE_LIMIT"
        );
        p.query_bytes = 4096 + encoded.len(); // missing the comma allowance
        let mut refused = PageOutput::new(&p);
        refused.push(&wide, &p).unwrap();
        assert_eq!(refused.values.capacity(), 0);
        assert_eq!(refused.finish().unwrap_err().0, "RESOURCE_LIMIT");
    }

    #[test]
    fn moved_journal_tree_preserves_canonical_nulls_arrays_and_encoded_length() {
        use super::*;
        for checks in [
            None,
            Some(Verdict::Pass),
            Some(Verdict::Fail),
            Some(Verdict::Error),
            Some(Verdict::NotRun),
        ] {
            let fact=JournalFact { receipt:PublicationReceipt {
                intent_id:"command:r128:11111111111111111111111111111111".into(),incarnation:"incarnation:r128:11111111111111111111111111111111".into(),owner_generation:"1".into(),committed_sequence:"12".into(),
                candidate_id:"candidate:sha256:1111111111111111111111111111111111111111111111111111111111111111".into(),root_id:"root".into(),policy_id:"policy".into(),parent_event:"parent".into(),
                validation_id:checks.as_ref().map(|_|"validation".into()),check_ids:if checks.is_some(){vec!["one".into(),"two".into()]}else{vec![]},
                checks,event_id:Some("event".into()),scope:"ASSET_PUBLICATION".into(),
            },records:vec!["one".into(),"two".into()],actor_uid:"42".into() };
            let expected = encoded(&fact).unwrap();
            let limits = flow_model::Limits {
                bytes: 65536,
                depth: 64,
                nodes: 100000,
                integer_digits: 4096,
            };
            let bytes = identity::canonical(&expected, limits).unwrap();
            let borrowed = JournalFact::<&str>::deserialize(&expected).unwrap();
            assert_eq!(encoded(&borrowed).unwrap(), expected);
            assert_eq!(
                borrowed.receipt.intent_id.as_ptr(),
                expected["receipt"]["intent_id"].as_str().unwrap().as_ptr()
            );
            assert_eq!(
                borrowed.actor_uid.as_ptr(),
                expected["actor_uid"].as_str().unwrap().as_ptr()
            );
            for (text, value) in borrowed
                .records
                .iter()
                .zip(expected["records"].as_array().unwrap())
            {
                assert_eq!(text.as_ptr(), value.as_str().unwrap().as_ptr());
            }
            for (text, value) in borrowed
                .receipt
                .check_ids
                .iter()
                .zip(expected["receipt"]["check_ids"].as_array().unwrap())
            {
                assert_eq!(text.as_ptr(), value.as_str().unwrap().as_ptr());
            }
            let moved = fact.into_value().unwrap();
            assert_eq!(moved, expected);
            assert_eq!(identity::canonical(&moved, limits).unwrap(), bytes);
        }
    }
    use super::*;

    // This tests the private transaction seam, not candidate eligibility. Public
    // controls supply genuine source/check authority and counter transitions.
    fn mutation(store: &Store<'_>) -> Mutation<'static> {
        let state = state(&store.connection).unwrap();
        let parent = state["head_acceptance"].as_str().unwrap();
        let candidate: String = store
            .connection
            .query_row(
                "SELECT candidate_id FROM accepted_events WHERE event_id=?1",
                [parent],
                |r| r.get(0),
            )
            .unwrap();
        let root = PublicationRoot::empty()
            .record(store.profile.limits)
            .unwrap();
        let receipt = PublicationReceipt {
            intent_id: format!("command:r128:{:032x}", cut(&store.connection).unwrap()),
            incarnation: store.stamp.incarnation.clone(),
            owner_generation: store.stamp.generation.to_string(),
            committed_sequence: "0".into(),
            candidate_id: candidate,
            root_id: root["record_id"].as_str().unwrap().into(),
            policy_id: format!("policy:sha256:{}", "1".repeat(64)),
            parent_event: parent.into(),
            validation_id: None,
            check_ids: vec![],
            checks: None,
            event_id: Some(event_id("acceptance").unwrap()),
            scope: "TRANSACTION_SEAM_TEST".into(),
        };
        let acceptance = Acceptance::from_receipt(
            &receipt,
            state["workspace_id"].as_str().unwrap(),
            "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "PUBLISH",
        );
        Mutation {
            request: "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            receipt,
            records: vec![root.clone(), root],
            transition: PublicationTransition::Accept(acceptance),
        }
    }

    fn stored_bytes(c: &Connection, receipt: &PublicationReceipt) -> (usize, usize) {
        let sequence = receipt.committed_sequence.parse::<i64>().unwrap();
        let fact: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .unwrap();
        let reply: Vec<u8> = c
            .query_row(
                "SELECT receipt_body FROM intents WHERE intent_id=?1",
                [&receipt.intent_id],
                |r| r.get(0),
            )
            .unwrap();
        let projection: Vec<u8> = c.query_row("SELECT body FROM read_projection_versions WHERE entity_key='workspace' AND valid_from=?1", [sequence], |r| r.get(0)).unwrap();
        let fact_body: Value = serde_json::from_slice(&fact).unwrap();
        let mut size = fact.len() + reply.len() + 2 * projection.len();
        for id in fact_body["records"].as_array().unwrap() {
            let (domain, body): (String, Vec<u8>) = c
                .query_row(
                    "SELECT domain,canonical_body FROM records WHERE record_id=?1",
                    [id.as_str().unwrap()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            let payload: Value = serde_json::from_slice(&body).unwrap();
            let envelope =
                object!({"schema_version":1,"record_type":domain,"record_id":id,"payload":payload});
            // Independent serde serialization over canonical sorted maps; no use
            // of the transaction's preflight sizing or insertion counters.
            size += serde_json::to_vec(&envelope).unwrap().len() + body.len();
        }
        (size, reply.len())
    }

    #[test]
    fn publication_deadline_after_accepted_event_insert_rolls_back_every_write() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let scratch = Scratch::new("publication-deadline");
        let path = scratch.path().join("workspace");
        initialize(&path, "command:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", &p).unwrap();
        {
            let mut store = Store::open(&path, &p).unwrap();
            let before = state(&store.connection).unwrap();
            let count = |c: &Connection, table: &str| {
                c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap()
            };
            let tables = [
                "records",
                "facts",
                "intents",
                "accepted_events",
                "read_projection_versions",
            ];
            let counts = tables.map(|table| count(&store.connection, table));
            let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let signal = reached.clone();
            store
                .connection
                .update_hook(Some(
                    move |_: rusqlite::hooks::Action, _: &str, table: &str, _: i64| {
                        if table == "accepted_events" {
                            signal.store(true, std::sync::atomic::Ordering::SeqCst);
                            crate::deadline_clock::elapse(std::time::Duration::from_millis(1100));
                        }
                    },
                ))
                .unwrap();
            let op =
                read_operation::Operation::begin(&store.connection, &p, std::time::Instant::now())
                    .unwrap();
            let next = mutation(&store);
            let result = commit(&mut store, next);
            assert_eq!(
                op.finish(&store.connection, result).unwrap_err().0,
                "ARTIFACT_DEADLINE"
            );
            assert!(reached.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(tables.map(|table| count(&store.connection, table)), counts);
        }
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn exact_batch_and_reply_one_short_refuse_before_any_publication_write() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let scratch = Scratch::new("publication-boundaries");
        let base = scratch.path().join("workspace");
        std::fs::create_dir(&base).unwrap();
        for prefill in [0, 8, 94, 96, 98] {
            let mut sizes: Option<(usize, usize)> = None;
            for index in 0..5 {
                let root = base.join(format!("{prefill}-{index}"));
                initialize(&root, "command:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", &p).unwrap();
                let mut narrowed = flow_model::profile::parse(
                    include_bytes!("../../../profiles/candidates/builder-linux.json"),
                    true,
                )
                .unwrap();
                if let Some((batch, reply)) = sizes {
                    let (name, size) = if index <= 2 {
                        ("transaction_batch_bytes", batch)
                    } else {
                        ("query_bytes", reply)
                    };
                    narrowed.payload["limits"][name] =
                        (size - usize::from(index % 2 == 1)).to_string().into();
                    if name == "query_bytes" {
                        narrowed.query_bytes = size - usize::from(index % 2 == 1);
                    }
                }
                let mut store = Store::open(&root, &p).unwrap();
                for _ in 0..prefill {
                    let next = mutation(&store);
                    commit(&mut store, next).unwrap();
                }
                // Only the private seam uses a narrower borrowed profile. No public
                // profile admission is bypassed by a product API or production hook.
                store.profile = &narrowed;
                let before = state(&store.connection).unwrap();
                let records: i64 = store
                    .connection
                    .query_row("SELECT count(*) FROM records", [], |r| r.get(0))
                    .unwrap();
                let mutation = mutation(&store);
                let result = commit(&mut store, mutation);
                if index == 1 || index == 3 {
                    assert_eq!(result.unwrap_err().0, "RESOURCE_LIMIT");
                    assert_eq!(state(&store.connection).unwrap(), before);
                    assert_eq!(
                        store
                            .connection
                            .query_row("SELECT count(*) FROM records", [], |r| r.get::<_, i64>(0))
                            .unwrap(),
                        records
                    );
                    assert_eq!(
                        store
                            .connection
                            .query_row(
                                "SELECT count(*) FROM intents WHERE operation='accept_publication'",
                                [],
                                |r| r.get::<_, i64>(0)
                            )
                            .unwrap(),
                        prefill
                    );
                } else {
                    let receipt = result.unwrap();
                    let measured = stored_bytes(&store.connection, &receipt);
                    if index == 0 {
                        sizes = Some(measured);
                    } else {
                        assert_eq!(Some(measured), sizes);
                    }
                    // Duplicate root entries occupy bytes in the actual request, but
                    // insert once; root + acceptance is the exact durable increment.
                    assert_eq!(
                        store
                            .connection
                            .query_row("SELECT count(*) FROM records", [], |r| r.get::<_, i64>(0))
                            .unwrap(),
                        records + if prefill == 0 { 2 } else { 1 }
                    );
                    let after = state(&store.connection).unwrap();
                    assert_eq!(
                        after["record_count"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap(),
                        records + if prefill == 0 { 2 } else { 1 }
                    );
                    assert_eq!(
                        after["last_sequence"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap(),
                        before["last_sequence"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap()
                            + 1
                    );
                    assert_eq!(
                        after["accepted_event_count"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap(),
                        prefill + 2
                    );
                    if prefill == 8 || prefill == 98 {
                        assert_eq!(
                            after["accepted_event_count"].as_str().unwrap().len(),
                            before["accepted_event_count"].as_str().unwrap().len() + 1
                        );
                    }
                    if prefill == 94 || prefill == 96 {
                        let name = if prefill == 94 {
                            "record_count"
                        } else {
                            "last_sequence"
                        };
                        assert_eq!(
                            after[name].as_str().unwrap().len(),
                            before[name].as_str().unwrap().len() + 1,
                            "prefill {prefill} field {name}: {} -> {}",
                            before[name],
                            after[name]
                        );
                    }
                    let value = encoded(&receipt).unwrap();
                    assert!(read_operation::response(&narrowed, &value).is_ok());
                }
            }
        }
        std::fs::remove_dir_all(base).unwrap();
    }
}
