//! Terminal failed SOURCE construction, never a committed Definition or retry
//! permit. The original construction intent remains immutable and unusable.
use super::*;

const CYCLE_EVIDENCE: &str = "SOURCE_CYCLE_DIAGNOSTIC_INSTALLED";
const CYCLE_VALIDATION: &str = "NATIVE_CYCLE_EVIDENCE_V1";

#[cfg(test)]
#[path = "builder_cycle_diagnostic_tests.rs"]
mod cycle_tests;

fn cycle_capability(c: &Connection, p: &OperationalProfile, start: &Value) -> Result<bool, Error> {
    let workspace = start["command"]["workspace"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", workspace)?;
    let manifest = &genesis["record_contracts"];
    if genesis["record_contracts_digest"] != crate::storage_format::digest(manifest)? {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(
        manifest["required_contracts"].get(crate::storage_format::BUILDER_CYCLE_DIAGNOSTIC)
            == Some(&object!(1)),
    )
}

pub(super) fn has_cycle_evidence(c: &Connection, id: &str) -> Result<bool, Error> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2)",
        params![id, CYCLE_EVIDENCE],
        |row| row.get(0),
    )
    .map_err(db_error)
}

fn cycle_evidence(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    construction: &Value,
    sequence: i64,
    terminal: &Value,
) -> Result<(), Error> {
    let id = start["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let (count, installed): (i64, Option<i64>) = c
        .query_row(
            "SELECT count(*),min(sequence) FROM facts WHERE entity_id=?1 AND kind=?2",
            params![id, CYCLE_EVIDENCE],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(db_error)?;
    if count == 0 {
        if terminal["diagnostic_validation"] != "NATIVE_AT_REJECTION"
            || (terminal["rejection_code"] == "GRAPH_CYCLE"
                && terminal["diagnostic"]["source_spans"]
                    .as_array()
                    .is_some_and(|spans| {
                        spans.iter().any(|span| span.get("source_origin").is_some())
                    }))
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(());
    }
    let installed = installed.ok_or(Error("CORRUPT_STORE"))?;
    if count != 1
        || !cycle_capability(c, p, start)?
        || installed >= sequence
        || installed > publication::cut(c)?
        || installed <= number(&terminal["process_receipt"]["committed_sequence"])?
        || terminal["diagnostic_validation"] != CYCLE_VALIDATION
        || terminal["rejection_origin"] != "NATIVE_DEFINITION"
        || terminal["rejection_code"] != "GRAPH_CYCLE"
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let proof = file_outputs::read_fact(c, p, installed, CYCLE_EVIDENCE, id)?;
    exact_fields(
        proof.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "version",
            "source_command_id",
            "source_sequence",
            "request_digest",
            "source_id",
            "environment_id",
            "construction_id",
            "construction_sequence",
            "construction_request_digest",
            "process_sequence",
            "process_digest",
            "profile_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
            "evidence",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    if proof["version"] != 1
        || proof["source_command_id"] != id
        || proof["source_sequence"] != start["committed_sequence"]
        || proof["request_digest"] != start["request_digest"]
        || proof["source_id"] != start["source_id"]
        || proof["environment_id"] != start["environment_id"]
        || proof["construction_id"] != terminal["construction_id"]
        || proof["construction_sequence"] != construction["committed_sequence"]
        || proof["construction_request_digest"] != construction["request_digest"]
        || proof["process_sequence"] != terminal["process_receipt"]["committed_sequence"]
        || proof["process_digest"]
            != identity::blob_digest(&canonical(&terminal["process_receipt"], p)?)
        || proof["profile_id"] != p.profile_id
        || proof["incarnation"] != start["incarnation"]
        || proof["owner_generation"] != start["owner_generation"]
        || number(&proof["committed_sequence"])? != installed
        || proof["evidence"]["diagnostic"] != terminal["diagnostic"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    flow_core::cycle_diagnostic::NativeCycleEvidence::validate(&proof["evidence"], p).map_err(
        |error| {
            if error == Error("RESOURCE_LIMIT") {
                error
            } else {
                Error("CORRUPT_STORE")
            }
        },
    )?;
    // report() performs retained-byte geometry revalidation once. Even reports
    // without displayed origins still require this independent evidence check.
    Ok(())
}

fn number(value: &Value) -> Result<i64, Error> {
    value
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .filter(|n| *n > 0)
        .ok_or(Error("CORRUPT_STORE"))
}

fn report(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    construction: &Value,
    sequence: i64,
    value: &Value,
) -> Result<(), Error> {
    read_operation::copy_value(c, p, value, 0)?;
    let fields = value.as_object().ok_or(Error("CORRUPT_STORE"))?;
    let required = if fields.contains_key("details") {
        vec!["code", "source_spans", "cause_codes", "details"]
    } else {
        vec!["code", "source_spans", "cause_codes"]
    };
    exact_fields(fields, &required).map_err(|_| Error("CORRUPT_STORE"))?;
    value["code"]
        .as_str()
        .and_then(flow_core::authoring_diagnostic::public_code)
        .ok_or(Error("CORRUPT_STORE"))?;
    if canonical(value, p)?.len() > p.limit("query_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let causes = value["cause_codes"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    if !causes.is_empty() && value["cause_codes"] != object!(["DIAGNOSTIC_RESOURCE_LIMIT"]) {
        return Err(Error("CORRUPT_STORE"));
    }
    let owner = OwnerStamp {
        incarnation: start["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .into(),
        generation: number(&start["owner_generation"])?,
    };
    let snapshot = context_records::read(
        c,
        p,
        &owner,
        number(&construction["committed_sequence"])?,
        start["source_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        context_records::Kind::SourceSnapshot,
    )?;
    let bytes = snapshot["payload"]["byte_count"]
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let spans = value["source_spans"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    if value["details"].get("blueprint_diagnostic").is_some() {
        return blueprints::verify_diagnostic(c, p, start, sequence, value);
    }
    if spans.len() > 2 {
        return Err(Error("CORRUPT_STORE"));
    }
    let prepared_origins = spans.iter().any(|span| span.get("source_origin").is_some())
        || value["details"].get("asset_key").is_some()
        || (value["code"] == "DUPLICATE_ASSET_DECLARATION" && !spans.is_empty())
        || (value["code"] == "GRAPH_CYCLE" && !spans.is_empty());
    if prepared_origins {
        retained_origins(c, p, start, sequence, value)?;
    }
    for span in spans.iter().filter(|_| !prepared_origins) {
        exact_fields(
            span.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &[
                "role",
                "start_byte",
                "end_byte",
                "line",
                "column",
                "coverage",
            ],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        if !matches!(
            span["role"].as_str(),
            Some("ERROR" | "FIRST_DEFINITION" | "RELATED_TASK")
        ) || span["coverage"] != "CANDIDATE_RANGE"
            || span["start_byte"]
                .as_u64()
                .zip(span["end_byte"].as_u64())
                .is_none_or(|(a, b)| a > b || b > bytes)
            || span["line"].as_u64().is_none_or(|n| n == 0)
            || span["column"].as_u64().is_none_or(|n| n == 0)
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if let Some(details) = fields.get("details") {
        let fields = details.as_object().ok_or(Error("CORRUPT_STORE"))?;
        let allowed = [
            "source_path",
            "source_sha256",
            "source_id",
            "diagnostic_status",
            "source_location_status",
            "task_path",
            "related_task_path",
            "asset_key",
            "cycle_paths",
        ];
        if fields.keys().any(|name| !allowed.contains(&name.as_str()))
            || details["source_path"] != start["command"]["arguments"]["source"]
            || details["source_id"] != start["source_id"]
            || details["source_sha256"] != snapshot["payload"]["original_digest"]
            || !matches!(
                details["diagnostic_status"].as_str(),
                Some("AVAILABLE" | "OMITTED_RESOURCE_LIMIT")
            )
            || !matches!(
                details["source_location_status"].as_str(),
                Some("PRESENT" | "PARTIAL" | "UNAVAILABLE")
            )
        {
            return Err(Error("CORRUPT_STORE"));
        }
        for field in ["task_path", "related_task_path"] {
            if let Some(value) = fields.get(field) {
                task_path(value, p)?;
            }
        }
        if let Some(value) = fields.get("cycle_paths") {
            let paths = value.as_array().ok_or(Error("CORRUPT_STORE"))?;
            if paths.len() < 2
                || paths.len() > p.limit("graph_nodes")?.saturating_add(1)
                || paths.first() != paths.last()
            {
                return Err(Error("CORRUPT_STORE"));
            }
            for path in paths {
                task_path(path, p)?;
            }
        }
    }
    Ok(())
}

fn task_path(value: &Value, p: &OperationalProfile) -> Result<(), Error> {
    let path = value
        .as_str()
        .filter(|s| s.len() <= 1024)
        .ok_or(Error("CORRUPT_STORE"))?;
    for segment in path.split('/') {
        if identity::normalized_identifiers(&[segment.into()], p.limits)
            .map_err(|_| Error("CORRUPT_STORE"))?[0]
            != segment
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub(super) fn validate(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    sequence: i64,
    body: &Value,
) -> Result<(), Error> {
    exact_fields(
        body.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "command",
            "request_digest",
            "source_status",
            "rejection_stage",
            "rejection_origin",
            "rejection_code",
            "diagnostic",
            "diagnostic_validation",
            "construction_id",
            "construction_intended_sequence",
            "construction_request_digest",
            "construction_disposition",
            "process_receipt",
            "builder_execution",
            "task_execution",
            "external_effects",
            "shutdown",
            "profile_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    if body["command"] != start["command"]
        || body["request_digest"] != start["request_digest"]
        || body["source_status"] != "REJECTED"
        || body["rejection_stage"] != "BUILDER_VALIDATION"
        || body["construction_disposition"] != "REJECTED_NO_DEFINITION"
        || !matches!(
            body["diagnostic_validation"].as_str(),
            Some("NATIVE_AT_REJECTION" | "NATIVE_CYCLE_EVIDENCE_V1")
        )
        || body["builder_execution"] != "EXITED"
        || body["task_execution"] != "NOT_STARTED"
        || body["external_effects"] != "NOT_RECONCILED"
        || body["shutdown"] != "QUIESCENT"
        || body["profile_id"] != p.profile_id
        || body["incarnation"] != start["incarnation"]
        || body["owner_generation"] != start["owner_generation"]
        || number(&body["committed_sequence"])? != sequence
        || body["rejection_code"] != body["diagnostic"]["code"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let code = body["rejection_code"]
        .as_str()
        .and_then(flow_core::authoring_diagnostic::public_code)
        .ok_or(Error("CORRUPT_STORE"))?;
    match body["rejection_origin"].as_str() {
        Some("AUTHORING_DECLARATION") if code != Error("GRAPH_CYCLE") => (),
        Some("NATIVE_DEFINITION") => (),
        _ => return Err(Error("CORRUPT_STORE")),
    }
    let id = start["children"]["construction"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let link: bool=c.query_row("SELECT source_command_id=?2 AND intended_sequence=?3 FROM source_construction_links WHERE construction_id=?1",params![id,start["command"]["command_id"].as_str(),number(&start["committed_sequence"])?],|row|row.get(0)).map_err(db_error)?;
    if !link {
        return Err(Error("CORRUPT_STORE"));
    }
    let construction = constructions::read(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    if construction["state"] != "INTENDED"
        || body["construction_id"] != id
        || body["construction_intended_sequence"] != construction["committed_sequence"]
        || body["construction_request_digest"] != construction["request_digest"]
        || construction["incarnation"] != start["incarnation"]
        || construction["owner_generation"] != start["owner_generation"]
        || !source_commands::trusted_builder_matches(c, p, start, &construction["command"])?
        || construction["bindings"]["source_id"] != start["source_id"]
        || construction["bindings"]["environment_id"] != start["environment_id"]
        || construction["bindings"]["launch_id"] != start["children"]["launch"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let stopped = &body["process_receipt"];
    launch::verify_terminal(c, p, stopped)?;
    if stopped["launch_id"] != construction["bindings"]["launch_id"]
        || stopped["request_digest"] != construction["bindings"]["launch_request_digest"]
        || stopped["incarnation"] != start["incarnation"]
        || stopped["owner_generation"] != start["owner_generation"]
        || stopped["observed_exit"]["exit_code"] != 0
        || !stopped["observed_exit"]["signal"].is_null()
        || number(&construction["committed_sequence"])? <= number(&start["committed_sequence"])?
        || number(&stopped["committed_sequence"])? <= number(&construction["committed_sequence"])?
        || number(&stopped["committed_sequence"])? >= sequence
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let admitted: bool=c.query_row("SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE committed_sequence<?2 AND json_extract(CAST(body AS TEXT),'$.command.arguments.construction_id')=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?3 AND kind='WORKFLOW_INTENDED' AND sequence<?2)",params![id,sequence,start["children"]["workflow"].as_str()],|row|row.get(0)).map_err(db_error)?;
    if admitted {
        return Err(Error("CORRUPT_STORE"));
    }
    cycle_evidence(c, p, start, &construction, sequence, body)?;
    report(c, p, start, &construction, sequence, &body["diagnostic"])
}

/// Revalidate the complete retained root-derived geometry at the rejection cut.
/// No author paths, interpreter or worker testimony supplies retained bytes.
pub(super) fn retained_origins(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    sequence: i64,
    report: &Value,
) -> Result<(Value, Vec<flow_model::source::CapturedSource>), Error> {
    if !matches!(
        report["code"].as_str(),
        Some("INVALID_AUTHORING_DEFINITION" | "DUPLICATE_ASSET_DECLARATION" | "GRAPH_CYCLE")
    ) || report["source_spans"]
        .as_array()
        .is_none_or(|spans| spans.is_empty())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let (private, mapping) =
        flow_core::authoring_diagnostic::retained_rejection_map(report, &start["source_id"], p)?;
    let owner = OwnerStamp {
        incarnation: start["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .into(),
        generation: number(&start["owner_generation"])?,
    };
    let root = read_operation::operation_root(c)?;
    let captures = source_capture::map_sources(
        c,
        &root,
        p,
        &owner,
        sequence.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?,
        &mapping,
    )?;
    let capture = captures.first().ok_or(Error("CORRUPT_STORE"))?;
    let mut expected = if report["code"] == "GRAPH_CYCLE" {
        flow_core::authoring_diagnostic::validate_retained_cycle(report, &mapping, &captures, p)?
    } else {
        flow_core::authoring_diagnostic::validate_prepared(
            report["code"]
                .as_str()
                .and_then(flow_core::authoring_diagnostic::public_code)
                .ok_or(Error("CORRUPT_STORE"))?,
            &private,
            &object!(false),
            capture,
            p,
        )?
        .0
        .ok_or(Error("CORRUPT_STORE"))?
    };
    expected["details"]["source_path"] = start["command"]["arguments"]["source"].clone();
    if expected != *report {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok((mapping, captures))
}

/// A rejected SOURCE closes its construction intent permanently, without
/// turning that intent into a successfully committed construction.
pub(super) fn guard_construction(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let source: Option<(String,i64)>=c.query_row("SELECT CAST(substr(CAST(source_command_id AS BLOB),1,256) AS TEXT),length(CAST(source_command_id AS BLOB)) FROM source_construction_links WHERE construction_id=?1",[id],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(db_error)?;
        let Some((source, length)) = source else {
            let missing: bool=c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND json_extract(CAST(canonical_body AS TEXT),'$.children.construction')=?1)",[id],|row|row.get(0)).map_err(db_error)?;
            return if missing {
                Err(Error("CORRUPT_STORE"))
            } else {
                Ok(())
            };
        };
        if !(1..=256).contains(&length) {
            return Err(Error("CORRUPT_STORE"));
        }
        let start = source_commands::initial(c, p, &source)?.ok_or(Error("CORRUPT_STORE"))?;
        if start["children"]["construction"] != id {
            return Err(Error("CORRUPT_STORE"));
        }
        let rejected: bool=c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='SOURCE_COMMAND_REJECTED')",[&source],|row|row.get(0)).map_err(db_error)?;
        if rejected {
            let prior = source_commands::outcome(c, p, &source)?.ok_or(Error("CORRUPT_STORE"))?;
            if prior["rejection_stage"] == "BUILDER_VALIDATION" {
                return Err(Error("CONSTRUCTION_REJECTED"));
            }
        }
        Ok(())
    })();
    operation.finish(c, result)
}

impl Store<'_> {
    /// Trusted native validation testimony plus an already persisted normal
    /// supervisor exit. This does not accept a worker failure as process proof.
    pub fn reject_source_builder(
        &mut self,
        id: &str,
        origin: &str,
        diagnostic: Value,
        process: Value,
    ) -> Result<Value, Error> {
        self.reject_source_builder_with_cycle(id, origin, diagnostic, process, None)
    }

    pub fn reject_source_builder_with_cycle(
        &mut self,
        id: &str,
        origin: &str,
        mut diagnostic: Value,
        process: Value,
        evidence: Option<flow_core::cycle_diagnostic::NativeCycleEvidence>,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            if !matches!(origin, "AUTHORING_DECLARATION" | "NATIVE_DEFINITION") {
                return Err(Error("INVALID_BUILDER_REJECTION"));
            }
            let code = diagnostic["code"]
                .as_str()
                .and_then(flow_core::authoring_diagnostic::public_code)
                .ok_or(Error("INVALID_BUILDER_REJECTION"))?;
            let start = source_commands::initial(&self.connection, self.profile, id)?
                .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            if start["incarnation"] != self.stamp.incarnation
                || number(&start["owner_generation"])? != self.stamp.generation
            {
                return Err(Error("STALE_OWNER"));
            }
            if let Some(prior) = source_commands::outcome(&self.connection, self.profile, id)? {
                if prior["rejection_stage"] != "BUILDER_VALIDATION"
                    || prior["rejection_origin"] != origin
                    || prior["diagnostic"] != diagnostic
                    || prior["process_receipt"] != process
                {
                    return Err(Error("SOURCE_REJECTION_CONFLICT"));
                }
                match (&evidence, prior["diagnostic_validation"].as_str()) {
                    (Some(evidence), Some(CYCLE_VALIDATION)) => {
                        let sequence: i64 = self
                            .connection
                            .query_row(
                                "SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2",
                                params![id, CYCLE_EVIDENCE],
                                |row| row.get(0),
                            )
                            .map_err(db_error)?;
                        let stored = file_outputs::read_fact(
                            &self.connection,
                            self.profile,
                            sequence,
                            CYCLE_EVIDENCE,
                            id,
                        )?;
                        if stored["evidence"] != *evidence.value() {
                            return Err(Error("SOURCE_REJECTION_CONFLICT"));
                        }
                    }
                    (None, Some("NATIVE_AT_REJECTION")) => (),
                    _ => return Err(Error("SOURCE_REJECTION_CONFLICT")),
                }
                return Ok(prior);
            }
            runtime_admissions::ensure_free(&self.connection, self.profile)?;
            file_outputs::ensure_free(&self.connection, self.profile)?;
            // A live builder cannot supply terminal process evidence. Refuse
            // that indexed fence before rebuilding unrelated workflow history;
            // successful rejection still requires the complete history below.
            launch::reject_unfinished(&self.connection, self.profile)?;
            workflows::ensure_free(&self.connection, self.profile)?;
            read_operation::copy_value(&self.connection, self.profile, &start["command"], 0)?;
            read_operation::copy_value(&self.connection, self.profile, &process, 0)?;
            let construction = constructions::read(
                &self.connection,
                self.profile,
                start["children"]["construction"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?
            .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
            admit_write(&self.root, &self.connection, self.profile)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if stamp(&tx)? != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            let mut next = number(&state(&tx)?["last_sequence"])?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let mut installed = false;
            if let Some(evidence) = evidence {
                flow_core::cycle_diagnostic::NativeCycleEvidence::validate(
                    evidence.value(),
                    self.profile,
                )?;
                if origin != "NATIVE_DEFINITION" || evidence.diagnostic() != &diagnostic {
                    return Err(Error("INVALID_BUILDER_REJECTION"));
                }
                // Transfer the already bounded native projection; do not copy a
                // second candidate/proof tree or duplicate the launch receipt.
                let process_digest = identity::blob_digest(&canonical(&process, self.profile)?);
                let proof = object!({
                    "version": 1,
                    "source_command_id": id,
                    "source_sequence": start["committed_sequence"],
                    "request_digest": start["request_digest"],
                    "source_id": start["source_id"],
                    "environment_id": start["environment_id"],
                    "construction_id": start["children"]["construction"],
                    "construction_sequence": construction["committed_sequence"],
                    "construction_request_digest": construction["request_digest"],
                    "process_sequence": process["committed_sequence"],
                    "process_digest": process_digest,
                    "profile_id": self.profile.profile_id,
                    "incarnation": start["incarnation"],
                    "owner_generation": start["owner_generation"],
                    "committed_sequence": next.to_string(),
                    "evidence": evidence.into_value()
                });
                // Both facts and their projections share one transaction allowance.
                // Reserve terminal/envelope headroom before writing optional proof.
                let bound = canonical(&proof, self.profile)?
                    .len()
                    .checked_add(canonical(&diagnostic, self.profile)?.len())
                    .and_then(|n| {
                        n.checked_add(canonical(&start["command"], self.profile).ok()?.len())
                    })
                    .and_then(|n| n.checked_add(canonical(&process, self.profile).ok()?.len()))
                    .and_then(|n| n.checked_add(8192))
                    .and_then(|n| n.checked_mul(3))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                let capable = cycle_capability(&tx, self.profile, &start)?;
                if bound <= self.profile.limit("transaction_batch_bytes")?
                    && self.profile.limit("transaction_batch_events")? >= 2
                    && capable
                {
                    source_commands::append(
                        &tx,
                        self.profile,
                        &self.stamp,
                        id,
                        CYCLE_EVIDENCE,
                        &proof,
                        next,
                    )?;
                    next = next.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
                    installed = true;
                } else {
                    diagnostic = if capable {
                        object!({"code":"GRAPH_CYCLE","source_spans":[],"cause_codes":["DIAGNOSTIC_RESOURCE_LIMIT"]})
                    } else {
                        object!({"code":"GRAPH_CYCLE","source_spans":[],"cause_codes":[]})
                    };
                }
            }
            let mut body = object!({"command":start["command"],"request_digest":start["request_digest"],"source_status":"REJECTED","rejection_stage":"BUILDER_VALIDATION","rejection_origin":origin,"rejection_code":code.0,"diagnostic":null,"diagnostic_validation":"NATIVE_AT_REJECTION","construction_id":start["children"]["construction"],"construction_intended_sequence":construction["committed_sequence"],"construction_request_digest":construction["request_digest"],"construction_disposition":"REJECTED_NO_DEFINITION","process_receipt":null,"builder_execution":"EXITED","task_execution":"NOT_STARTED","external_effects":"NOT_RECONCILED","shutdown":"QUIESCENT","profile_id":self.profile.profile_id,"incarnation":start["incarnation"],"owner_generation":start["owner_generation"],"committed_sequence":next.to_string()});
            if installed {
                body["diagnostic_validation"] = CYCLE_VALIDATION.into();
            }
            body["diagnostic"] = diagnostic;
            body["process_receipt"] = process;
            validate(&tx, self.profile, &start, next, &body)?;
            source_commands::append(
                &tx,
                self.profile,
                &self.stamp,
                id,
                "SOURCE_COMMAND_REJECTED",
                &body,
                next,
            )?;
            if tx.execute("UPDATE source_commands SET terminal_sequence=?2 WHERE command_id=?1 AND terminal_sequence IS NULL",params![id,next]).map_err(db_error)?!=1 {return Err(Error("CORRUPT_STORE"));}
            read_operation::commit_handoff(&tx)?;
            tx.commit().map_err(db_error)?;
            Ok(body)
        })();
        operation.finish(&self.connection, result)
    }
}
