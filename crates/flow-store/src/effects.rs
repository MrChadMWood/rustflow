//! One operation per enrolled task; immutable intent, dispatch and observations.
//! This module never invokes a service or interprets a local exit as remote success.
use super::*;
use flow_model::effects::{EffectCertainty, EffectRequest};

#[cfg(test)]
#[path = "effects_controls.rs"]
mod controls;
#[cfg(test)]
#[path = "effects_integration_controls.rs"]
mod integration_controls;
#[path = "effects_recovery.rs"]
pub(super) mod recovery;

const APPROVED: &str = "EXTERNAL_EFFECT_APPROVED_V1";
const DISPATCH: &str = "EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1";
const OBSERVED: &str = "EXTERNAL_EFFECT_OBSERVED_V1";
const UNKNOWN: &str = "EXTERNAL_EFFECT_RECONCILIATION_UNKNOWN_V1";

/// Retention cannot discover effect roots only through the admission index:
/// independently visit immutable effects and projection keys, refusing orphan
/// or unsupported entries before any caller may conclude absence/unreachability.
pub(super) fn validate_retention_inventory(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
) -> Result<(), Error> {
    // An observer role has a workspace projection, rather than an effect-key
    // projection. Inventory that independent side too: a removed role fact
    // cannot disappear merely because the effect fact scan no longer sees it.
    let orphan_workspace_version: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM read_projection_versions v WHERE v.projection_name='metadata' AND v.projection_version='1' AND v.entity_key='workspace' AND v.valid_from<=?1 AND NOT EXISTS(SELECT 1 FROM facts f WHERE f.sequence=v.valid_from))",
        [cut], |r| r.get(0),
    ).map_err(db_error)?;
    if orphan_workspace_version {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut statement = c.prepare("SELECT sequence,kind,entity_id FROM facts WHERE kind GLOB 'EXTERNAL_EFFECT_*' AND sequence<=?1 ORDER BY sequence LIMIT ?2").map_err(db_error)?;
    let cap = i64::try_from(p.query_rows)
        .map_err(|_| Error("RESOURCE_LIMIT"))?
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut rows = statement.query(params![cut, cap]).map_err(db_error)?;
    let mut count = 0;
    while let Some(row) = rows.next().map_err(db_error)? {
        count += 1;
        if count > p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let kind_value = row.get_ref(1).map_err(db_error)?;
        let entity_value = row.get_ref(2).map_err(db_error)?;
        let kind = kind_value.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
        let entity = entity_value.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
        if kind.len() > 128 || entity.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        if ![
            APPROVED,
            DISPATCH,
            OBSERVED,
            UNKNOWN,
            "EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1",
        ]
        .contains(&kind)
        {
            return Err(Error("UNSUPPORTED_RETENTION_ROOT"));
        }
        let body = file_outputs::read_fact(c, p, sequence, kind, entity)?;
        let command = body["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        valid_intent(command)?;
        runtime_admissions::load(c, p, command)?.ok_or(Error("CORRUPT_STORE"))?;
        read(c, p, command, cut)?.ok_or(Error("CORRUPT_STORE"))?;
        if kind == "EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1" {
            recovery::validate_observer_role(c, p, command, sequence)?;
        }
    }
    retention::visit_ids(
        c,
        p,
        "SELECT DISTINCT entity_key FROM read_projection_versions WHERE entity_key GLOB 'effect*' AND entity_key>=?1 AND valid_from<=?2 ORDER BY entity_key LIMIT ?3",
        cut,
        |key| {
            let foreign: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE entity_key=?1 AND valid_from<=?2 AND (projection_name!='metadata' OR projection_version!='1'))",
                params![key,cut],|row|row.get(0)).map_err(db_error)?;
            if foreign {
                return Err(Error("CORRUPT_STORE"));
            }
            let (command, kind) = key
                .strip_prefix("effect:")
                .and_then(|key| key.rsplit_once(':'))
                .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?;
            if ![APPROVED, DISPATCH, OBSERVED, UNKNOWN].contains(&kind) {
                return Err(Error("UNSUPPORTED_RETENTION_ROOT"));
            }
            valid_intent(command)?;
            read(c, p, command, cut)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )
}

/// Read-only bridge for complete copied-cut inventory. The owning recovery
/// helper authenticates observer roles independently of publication eligibility.
pub(super) fn validate_backup_observer(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    sequence: i64,
) -> Result<(), Error> {
    recovery::validate_observer_role(c, p, command, sequence)
}

/// Enumerate effect commands from their native fact/projection grammars.
/// Approval entities are operation IDs; the authenticated body owns command_id.
/// No generic JSON reference walking or caller-selected new allowance.
pub(super) fn backup_commands(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
) -> Result<Vec<String>, Error> {
    let mut commands = std::collections::BTreeSet::new();
    let mut insert = |command: &str| -> Result<(), Error> {
        if !identity::is_event_id("command", command) {
            return Err(Error("CORRUPT_STORE"));
        }
        if !commands.contains(command) && commands.len() >= p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        commands.insert(command.to_owned());
        Ok(())
    };
    let mut statement = c.prepare("SELECT sequence,kind,entity_id FROM facts WHERE kind LIKE 'EXTERNAL_EFFECT_%' AND sequence<=?1 ORDER BY sequence").map_err(db_error)?;
    let mut rows = statement.query([cut]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let kind = row
            .get_ref(1)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let entity = row
            .get_ref(2)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if kind.len() > 128 || entity.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        if kind == APPROVED {
            let approval = file_outputs::read_fact(c, p, sequence, APPROVED, entity)?;
            if approval["operation_id"] != entity {
                return Err(Error("CORRUPT_STORE"));
            }
            insert(
                approval["command_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
        } else if matches!(
            kind,
            DISPATCH | OBSERVED | UNKNOWN | "EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1"
        ) {
            insert(entity)?;
        } else {
            return Err(Error("UNSUPPORTED_EFFECT_HISTORY"));
        }
    }
    let mut statement = c.prepare("SELECT entity_key FROM read_projection_versions WHERE projection_name='metadata' AND entity_key LIKE 'effect:%' AND valid_from<=?1 ORDER BY entity_key").map_err(db_error)?;
    let mut rows = statement.query([cut]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let key = row
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let (command, kind) = key
            .strip_prefix("effect:")
            .and_then(|s| s.rsplit_once(':'))
            .ok_or(Error("CORRUPT_STORE"))?;
        if key.len() > 512 || !matches!(kind, APPROVED | DISPATCH | OBSERVED | UNKNOWN) {
            return Err(Error("CORRUPT_STORE"));
        }
        insert(command)?;
    }
    Ok(commands.into_iter().collect())
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !expansion_families::capability(c, p, crate::storage_format::EXTERNAL_EFFECTS)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn subject(context: &Value, p: &OperationalProfile) -> Result<String, Error> {
    // Exclude read-cut/status and workflow history. Bind the actual selected
    // immutable task/inputs instead of creating another owned history payload.
    let mut selected = serde_json::Map::new();
    for name in [
        "definition_id",
        "source_map_id",
        "environment_id",
        "source_id",
        "source_digest",
        "implementation_identity",
        "task_path",
        "callable",
        "sdk_bundle_digest",
        "input_bindings",
        "input_provenance",
        "configuration",
        "declared_outputs",
        "effect_contract",
        "resources",
        "result_reporting",
    ] {
        selected.insert(
            name.to_owned(),
            context
                .get(name)
                .ok_or(Error("INVALID_TASK_CONTEXT"))?
                .clone(),
        );
    }
    Ok(identity::blob_digest(&canonical(
        &Value::Object(selected),
        p,
    )?))
}

fn number(v: &Value) -> Result<i64, Error> {
    let value = flow_model::worker::unsigned(v.as_str().ok_or(Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    i64::try_from(value)
        .ok()
        .filter(|n| *n > 0)
        .ok_or(Error("CORRUPT_STORE"))
}

fn digest(value: &Value) -> bool {
    value
        .as_str()
        .and_then(|text| text.strip_prefix("sha256:"))
        .is_some_and(|text| {
            text.len() == 64
                && text
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

/// A projection cannot prove enrollment absence. Stream the immutable approval
/// journal under both the enclosing SQLite/read-work budget and a hard row cap.
/// Each body uses the normal bounded authenticated fact reader; no SQL JSON
/// decoder, second registry, or unbounded result materialization is introduced.
fn approval_sequence(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    cut: i64,
) -> Result<Option<i64>, Error> {
    let cap = p.limits.nodes;
    let mut query = c.prepare("SELECT sequence,length(CAST(entity_id AS BLOB)) FROM facts WHERE kind=?1 AND sequence<=?2 ORDER BY sequence LIMIT ?3").map_err(db_error)?;
    let mut rows = query
        .query(params![
            APPROVED,
            cut,
            i64::try_from(cap)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?
        ])
        .map_err(db_error)?;
    let mut found = None;
    let mut count = 0;
    while let Some(row) = rows.next().map_err(db_error)? {
        if count == cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        count += 1;
        read_operation::step(c, 1)?;
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let length: i64 = row.get(1).map_err(db_error)?;
        if !(1..=256).contains(&length) {
            return Err(Error("CORRUPT_STORE"));
        }
        let entity: String = c
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let body = file_outputs::read_fact(c, p, sequence, APPROVED, &entity)?;
        if body["operation_id"] != entity
            || !body["command_id"]
                .as_str()
                .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if body["command_id"] == command && found.replace(sequence).is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(found)
}

fn event(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    kind: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    read_operation::step(c, 1)?;
    let projection_key = format!("effect:{command}:{kind}");
    let sequences = if kind == APPROVED {
        let sequence = approval_sequence(c, p, command, cut)?;
        if sequence.is_none() {
            let orphan: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND entity_key=?1 AND valid_from<=?2)",params![projection_key,cut],|r|r.get(0)).map_err(db_error)?;
            if orphan {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        sequence.into_iter().collect::<Vec<_>>()
    } else {
        let mut statement = c.prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3 ORDER BY sequence LIMIT 2").map_err(db_error)?;
        statement
            .query_map(params![command, kind, cut], |r| r.get::<_, i64>(0))
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?
    };
    if sequences.len() > 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    sequences.first().map(|sequence| {
        let entity: String = if kind == APPROVED {
            c.query_row("SELECT entity_id FROM facts WHERE sequence=?1 AND kind=?2 AND length(CAST(entity_id AS BLOB))<=256",params![sequence,kind],|r|r.get(0)).map_err(db_error)?
        } else { command.to_owned() };
        let body = file_outputs::read_fact(c,p,*sequence,kind,&entity)?;
        if kind == APPROVED && body["operation_id"] != entity { return Err(Error("CORRUPT_STORE")); }
        let mut fields = vec!["kind","command_id","incarnation","owner_generation","committed_sequence","operation_id"];
        fields.extend_from_slice(match kind {
            APPROVED => &["request","command_digest","subject","operator","approval_policy"],
            DISPATCH => &["approval_sequence","admission_digest","binding","launch_id"],
            OBSERVED | UNKNOWN => &["dispatch_sequence","certainty","evidence","authority"],
            _ => return Err(Error("CORRUPT_STORE")),
        });
        flow_model::value::exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields).map_err(|_|Error("CORRUPT_STORE"))?;
        if number(&body["committed_sequence"])? != *sequence || body["command_id"] != command || body["kind"] != kind {
            return Err(Error("CORRUPT_STORE"));
        }
        let raw = canonical(&body,p)?;
        let valid: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND incarnation=?2 AND CAST(owner_generation AS TEXT)=?3) AND (SELECT count(*) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?4)=1 AND EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?4 AND valid_from=?1 AND valid_to IS NULL AND tombstone=0 AND body=?5 AND body_digest=?6)",params![sequence,body["incarnation"].as_str(),body["owner_generation"].as_str(),format!("effect:{command}:{kind}"),raw,identity::blob_digest(&raw)],|r|r.get(0)).map_err(db_error)?;
        if !valid { return Err(Error("CORRUPT_STORE")); }
        Ok(body)
    }).transpose()
}

/// Exact-cut view; later reconciliation must never validate an earlier completion.
pub(super) fn read(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    if !identity::is_event_id("command", command) {
        return Err(Error("INVALID_COMMAND_INTENT"));
    }
    recovery::require_declared_roles(c, p, command)?;
    let Some(approval) = event(c, p, command, APPROVED, cut)? else {
        if event(c, p, command, DISPATCH, cut)?.is_some()
            || event(c, p, command, OBSERVED, cut)?.is_some()
            || event(c, p, command, UNKNOWN, cut)?.is_some()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    require(c, p)?;
    let request =
        EffectRequest::parse(&approval["request"], p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    if approval["operation_id"] != request.operation_id() {
        return Err(Error("CORRUPT_STORE"));
    }
    if !digest(&approval["command_digest"])
        || !digest(&approval["subject"])
        || approval["approval_policy"] != "EXACT_EFFECT_OWNER_GENERATION_V1"
        || approval["operator"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let dispatch = event(c, p, command, DISPATCH, cut)?;
    let unknown = event(c, p, command, UNKNOWN, cut)?;
    let terminal = event(c, p, command, OBSERVED, cut)?;
    let observation = terminal.as_ref().or(unknown.as_ref());
    let mut certainty = "INTENT_RECORDED";
    if let Some(dispatch) = &dispatch {
        let binding = &dispatch["binding"];
        flow_model::value::exact_fields(
            binding.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &[
                "channel_id",
                "incarnation",
                "owner_generation",
                "run_id",
                "attempt_id",
                "segment_id",
                "task_path",
            ],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        for (field, domain) in [
            ("channel_id", "channel"),
            ("incarnation", "incarnation"),
            ("run_id", "run"),
            ("attempt_id", "attempt"),
            ("segment_id", "segment"),
        ] {
            if !binding[field]
                .as_str()
                .is_some_and(|id| identity::is_event_id(domain, id))
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        if binding["incarnation"] != approval["incarnation"]
            || binding["owner_generation"] != approval["owner_generation"]
            || dispatch["incarnation"] != approval["incarnation"]
            || dispatch["owner_generation"] != approval["owner_generation"]
            || binding["task_path"].as_str().is_none_or(str::is_empty)
            || !digest(&dispatch["admission_digest"])
            || !dispatch["launch_id"]
                .as_str()
                .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if dispatch["approval_sequence"] != approval["committed_sequence"]
            || dispatch["operation_id"] != approval["operation_id"]
            || number(&dispatch["committed_sequence"])? <= number(&approval["committed_sequence"])?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        certainty = "UNCERTAIN";
    }
    for observation in unknown.iter().chain(terminal.iter()) {
        if observation["authority"] != "TRUSTED_NATIVE_CONTROLLER_OBSERVATION_V1"
            || observation["evidence"]
                .as_object()
                .is_none_or(|map| map.is_empty())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let dispatch = dispatch.as_ref().ok_or(Error("CORRUPT_STORE"))?;
        if observation["dispatch_sequence"] != dispatch["committed_sequence"]
            || observation["operation_id"] != approval["operation_id"]
            || number(&observation["committed_sequence"])?
                <= number(&dispatch["committed_sequence"])?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let parsed = EffectCertainty::parse(
            observation["certainty"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        if (observation["kind"] == UNKNOWN) != (parsed == EffectCertainty::Unknown) {
            return Err(Error("CORRUPT_STORE"));
        }
        certainty = parsed.name();
    }
    if let (Some(unknown), Some(terminal)) = (&unknown, &terminal) {
        if number(&unknown["committed_sequence"])? >= number(&terminal["committed_sequence"])? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(Some(
        object!({"command_id":command,"operation_id":approval["operation_id"],"certainty":certainty,
        "approval":approval,"dispatch":dispatch,"observation":observation,"unknown_observation":unknown,"as_of_sequence":cut.to_string()}),
    ))
}

pub(super) fn require_resolved(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    attempt: &str,
    cut: i64,
) -> Result<(), Error> {
    if let Some(view) = read(c, p, command, cut)? {
        if !view["dispatch"].is_null() && view["dispatch"]["binding"]["attempt_id"] != attempt {
            return Err(Error("EFFECT_ADMISSION_MISMATCH"));
        }
        if view["certainty"] != "CONFIRMED_APPLIED" && view["certainty"] != "CONFIRMED_NOT_APPLIED"
        {
            return Err(Error("EFFECT_UNCERTAIN"));
        }
    }
    Ok(())
}

pub(super) fn quiescent_uncertain(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
    cut: i64,
) -> Result<bool, Error> {
    let Some(view) = read(c, p, command, cut)? else {
        return Ok(false);
    };
    if view["dispatch"].is_null()
        || view["certainty"] == "CONFIRMED_APPLIED"
        || view["certainty"] == "CONFIRMED_NOT_APPLIED"
    {
        return Ok(false);
    }
    let body = launch::read_body(
        c,
        p,
        view["dispatch"]["launch_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    Ok(body["state"] == "QUIESCENT")
}

/// Called at native permission, including callers outside PythonWorkflow.
pub(super) fn check_permission(
    c: &Connection,
    p: &OperationalProfile,
    admission: &Value,
) -> Result<(), Error> {
    let command = admission["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let Some(view) = read(c, p, command, publication::cut(c)?)? else {
        return Ok(());
    };
    let dispatch = &view["dispatch"];
    let approval = &view["approval"];
    if view["certainty"] != "UNCERTAIN"
        || dispatch.is_null()
        || dispatch["admission_digest"] != identity::blob_digest(&canonical(admission, p)?)
        || approval["owner_generation"] != admission["owner_generation"]
        || approval["incarnation"] != admission["incarnation"]
        || approval["subject"] != subject(&admission["context"], p)?
    {
        return Err(Error("EFFECT_PERMISSION_MISMATCH"));
    }
    Ok(())
}

fn append(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    command: &str,
    kind: &str,
    mut body: Value,
) -> Result<Value, Error> {
    let mut workspace = state(c)?;
    let next = workspace["last_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    body["kind"] = kind.into();
    body["command_id"] = command.into();
    body["incarnation"] = owner.incarnation.clone().into();
    body["owner_generation"] = owner.generation.to_string().into();
    body["committed_sequence"] = next.to_string().into();
    workspace["last_sequence"] = next.to_string().into();
    let bytes = canonical(&body, p)?
        .len()
        .checked_mul(4)
        .and_then(|n| n.checked_add(canonical(&workspace, p).ok()?.len().checked_mul(2)?))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > p.limit("transaction_batch_bytes")? || p.limit("transaction_batch_events")? < 1 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::commit_handoff(c)?;
    let entity = if kind == APPROVED {
        body["operation_id"]
            .as_str()
            .ok_or(Error("INVALID_EFFECT_REQUEST"))?
    } else {
        command
    };
    fact(c, next, owner, entity, kind, &body, p)?;
    projection(c, &format!("effect:{command}:{kind}"), next, &body, p)?;
    c.execute(
        "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
        [next],
    )
    .map_err(db_error)?;
    projection(c, "workspace", next, &workspace, p)?;
    Ok(body)
}

impl Store<'_> {
    /// Validate a scoped ordinary-Python observation proposal after native local
    /// exit. A scalar success or a caught exception supplies no remote certainty.
    pub fn observe_external_effect_completion(
        &mut self,
        token: &AdmittedTask,
        proposal: &Value,
        process: &Value,
    ) -> Result<(), Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            let id = token.receipt()["command_id"]
                .as_str()
                .ok_or(Error("INVALID_ADMISSION"))?;
            let Some(view) = read(
                &self.connection,
                self.profile,
                id,
                publication::cut(&self.connection)?,
            )?
            else {
                return Ok(());
            };
            let admission = runtime_admissions::load(&self.connection, self.profile, id)?
                .ok_or(Error("INVALID_ADMISSION"))?;
            if !runtime_admissions::matches_hydrated(&admission, token.receipt()) {
                return Err(Error("ADMISSION_BINDING_MISMATCH"));
            }
            let (outcome, _) =
                task_completions::validate_proposal(&admission, proposal, self.profile)?;
            task_completions::verify_exit(
                &self.connection,
                self.profile,
                &admission,
                process,
                &outcome,
            )?;
            task_proposals::check_completion(
                &self.connection,
                self.profile,
                &admission,
                proposal,
                process,
            )?;
            let name = view["approval"]["request"]["observation_output"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let fields = &proposal["payload"]["entries"];
            let slots = fields["output_slots"]["items"]
                .as_array()
                .ok_or(Error("INVALID_OUTPUT_SLOT"))?;
            let selected = slots
                .iter()
                .find(|slot| slot["entries"]["output_name"]["value"] == name);
            let Some(slot) = selected else {
                return Ok(());
            };
            let value = &slot["entries"]["value"];
            if slot["entries"]["presence"]["value"] != "PRESENT" || value["tag"] != "map" {
                return Ok(());
            }
            let observation = &value["entries"];
            if observation.get("effect_certainty").is_none() {
                return Ok(());
            }
            flow_model::value::exact_fields(
                observation
                    .as_object()
                    .ok_or(Error("INVALID_EFFECT_OBSERVATION"))?,
                &[
                    "effect_certainty",
                    "operation_id",
                    "account_scope",
                    "destination",
                    "arguments",
                    "evidence",
                ],
            )?;
            if observation["effect_certainty"]["tag"] != "text"
                || observation["operation_id"]["tag"] != "text"
                || observation["account_scope"]["tag"] != "text"
                || observation["destination"]["tag"] != "text"
                || observation["arguments"]["tag"] != "map"
                || observation["evidence"]["tag"] != "map"
            {
                return Err(Error("INVALID_EFFECT_OBSERVATION"));
            }
            let declared = &view["approval"]["request"];
            if observation["account_scope"]["value"] != declared["account_scope"]
                || observation["destination"]["value"] != declared["destination"]
                || observation["arguments"]["entries"] != declared["arguments"]
            {
                return Err(Error("EFFECT_OBSERVATION_BINDING_MISMATCH"));
            }
            let certainty = EffectCertainty::parse(
                observation["effect_certainty"]["value"]
                    .as_str()
                    .ok_or(Error("INVALID_EFFECT_OBSERVATION"))?,
            )?;
            let operation_id = observation["operation_id"]["value"]
                .as_str()
                .ok_or(Error("INVALID_EFFECT_OBSERVATION"))?;
            self.reconcile_external_effect(id,operation_id,certainty,&object!({"kind":"SCOPED_TRUSTED_PYTHON_OBSERVATION_V1","proposal_digest":identity::blob_digest(&canonical(proposal,self.profile)?),"observation":observation["evidence"]}))?;
            Ok(())
        })();
        operation.finish(&self.connection, result)
    }

    /// Explicit operator approval, not compile trust. No worker is launched.
    pub fn approve_external_effect(
        &mut self,
        command: &Value,
        selection: flow_model::environment::Selection<'_>,
        request: &EffectRequest,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            require(&self.connection, self.profile)?;
            let context = self.review_construction_task_inner(
                &self.stamp,
                command,
                selection.interpreter_identity,
                selection.interpreter_digest,
                selection.abi,
                None,
            )?;
            let subject = subject(&context, self.profile)?;
            if !matches!(
                context["effect_contract"]["kind"].as_str(),
                Some("OPAQUE" | "IDEMPOTENT_MUTATION")
            ) {
                return Err(Error("EFFECT_TASK_MUST_BE_NONCACHEABLE"));
            }
            let port = request.declaration()["observation_output"]
                .as_str()
                .ok_or(Error("INVALID_EFFECT_REQUEST"))?;
            if !context["declared_outputs"]
                .as_array()
                .ok_or(Error("INVALID_TASK_CONTEXT"))?
                .iter()
                .any(|output| output["name"] == port && output["codec"] == "json")
            {
                return Err(Error("EFFECT_OBSERVATION_OUTPUT_REQUIRED"));
            }
            let id = command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?;
            let digest = identity::blob_digest(&canonical(command, self.profile)?);
            if let Some(prior) = read(
                &self.connection,
                self.profile,
                id,
                publication::cut(&self.connection)?,
            )? {
                if prior["approval"]["request"] != *request.declaration()
                    || prior["approval"]["command_digest"] != digest
                    || prior["approval"]["subject"] != subject
                {
                    return Err(Error("EFFECT_INTENT_COLLISION"));
                }
                return Ok(prior["approval"].clone());
            }
            let admitted: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1)",
                    [id],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            if admitted {
                return Err(Error("EFFECT_APPROVAL_TOO_LATE"));
            }
            let collision: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2)",
                    params![request.operation_id(), APPROVED],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            if collision {
                return Err(Error("EFFECT_INTENT_COLLISION"));
            }
            if let Some(previous) = request.declaration()["previous_operation"].as_str() {
                let exists: bool = self
                    .connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2)",
                        params![previous, APPROVED],
                        |r| r.get(0),
                    )
                    .map_err(db_error)?;
                if !exists {
                    return Err(Error("EFFECT_PREDECESSOR_NOT_FOUND"));
                }
            }
            admit_write(&self.root, &self.connection, self.profile)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if stamp(&tx)? != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            let body = append(
                &tx,
                self.profile,
                &self.stamp,
                id,
                APPROVED,
                object!({"operation_id":request.operation_id(),"request":request.declaration(),"command_digest":digest,"subject":subject,"operator":format!("local-uid:{}",rustix::process::geteuid().as_raw()),"approval_policy":"EXACT_EFFECT_OWNER_GENERATION_V1"}),
            )?;
            tx.commit().map_err(db_error)?;
            Ok(body)
        })();
        operation.finish(&self.connection, result)
    }

    /// Conservative dispatch possibility before release of any enrolled worker.
    pub fn arm_external_effect(&mut self, token: &AdmittedTask) -> Result<(), Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            let id = token.receipt()["command_id"]
                .as_str()
                .ok_or(Error("INVALID_ADMISSION"))?;
            let Some(view) = read(
                &self.connection,
                self.profile,
                id,
                publication::cut(&self.connection)?,
            )?
            else {
                return Ok(());
            };
            let admission = runtime_admissions::load(&self.connection, self.profile, id)?
                .ok_or(Error("INVALID_ADMISSION"))?;
            if !runtime_admissions::matches_hydrated(&admission, token.receipt()) {
                return Err(Error("ADMISSION_BINDING_MISMATCH"));
            }
            let approval = &view["approval"];
            if approval["owner_generation"] != self.stamp.generation.to_string()
                || approval["incarnation"] != self.stamp.incarnation
                || approval["subject"] != subject(&admission["context"], self.profile)?
                || approval["command_digest"]
                    != identity::blob_digest(&canonical(&admission["command"], self.profile)?)
            {
                return Err(Error("EFFECT_APPROVAL_MISMATCH"));
            }
            if !view["dispatch"].is_null() {
                return Err(Error("EFFECT_REPEAT_FORBIDDEN"));
            }
            admit_write(&self.root, &self.connection, self.profile)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if stamp(&tx)? != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            append(
                &tx,
                self.profile,
                &self.stamp,
                id,
                DISPATCH,
                object!({"operation_id":approval["operation_id"],"approval_sequence":approval["committed_sequence"],"admission_digest":identity::blob_digest(&canonical(&admission,self.profile)?),"binding":admission["binding"],"launch_id":admission["launch_intent_id"]}),
            )?;
            tx.commit().map_err(db_error)?;
            Ok(())
        })();
        operation.finish(&self.connection, result)
    }

    /// Trusted native-controller observation, not a worker claim or a replay grant.
    /// UNKNOWN remains represented by dispatch; no repeat allowance is created.
    pub fn reconcile_external_effect(
        &mut self,
        command: &str,
        operation_id: &str,
        certainty: EffectCertainty,
        evidence: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            canonical(evidence, self.profile)?;
            if !evidence.is_object() || evidence.as_object().is_none_or(|m| m.is_empty()) {
                return Err(Error("INVALID_EFFECT_OBSERVATION"));
            }
            let view = read(
                &self.connection,
                self.profile,
                command,
                publication::cut(&self.connection)?,
            )?
            .ok_or(Error("EFFECT_NOT_FOUND"))?;
            if view["operation_id"] != operation_id || view["dispatch"].is_null() {
                return Err(Error("EFFECT_OBSERVATION_BINDING_MISMATCH"));
            }
            if !view["observation"].is_null()
                && !(view["certainty"] == "UNKNOWN" && certainty != EffectCertainty::Unknown)
            {
                if view["certainty"] != certainty.name()
                    || view["observation"]["evidence"] != *evidence
                {
                    return Err(Error("EFFECT_OBSERVATION_CONFLICT"));
                }
                return Ok(view);
            }
            if certainty == EffectCertainty::NotApplied {
                let launch = launch::read_body(
                    &self.connection,
                    self.profile,
                    view["dispatch"]["launch_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                )?;
                if launch["state"] != "QUIESCENT" {
                    return Err(Error("EFFECT_LOCAL_PROCESS_UNRESOLVED"));
                }
            }
            admit_write(&self.root, &self.connection, self.profile)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if stamp(&tx)? != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            append(
                &tx,
                self.profile,
                &self.stamp,
                command,
                if certainty == EffectCertainty::Unknown {
                    UNKNOWN
                } else {
                    OBSERVED
                },
                object!({"operation_id":operation_id,"dispatch_sequence":view["dispatch"]["committed_sequence"],"certainty":certainty.name(),"evidence":evidence,"authority":"TRUSTED_NATIVE_CONTROLLER_OBSERVATION_V1"}),
            )?;
            tx.commit().map_err(db_error)?;
            read(
                &self.connection,
                self.profile,
                command,
                publication::cut(&self.connection)?,
            )?
            .ok_or(Error("CORRUPT_STORE"))
        })();
        operation.finish(&self.connection, result)
    }
}

impl Snapshot<'_> {
    /// Source-free, network-free external intent and certainty at this snapshot.
    pub fn external_effect(&self, command: &str) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = read(&self.connection, self.profile, command, self.cut);
        operation.finish(&self.connection, result)
    }
}
