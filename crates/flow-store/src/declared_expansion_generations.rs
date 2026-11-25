//! Deterministic initial metadata, not publication or execution authority.
//! Native callers separately authenticate GEN metadata and policy2 admission.
use flow_model::keyed_expansions::GenerationReadiness;
use flow_model::{Error, identity, keyed_expansions::GenerationPlan, profile::OperationalProfile};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(super) struct Inputs<'a> {
    pub(super) command: &'a Value,
    pub(super) definition: &'a Value,
    pub(super) commands: &'a Value,
}

#[derive(Clone, Copy)]
enum Role {
    Seal,
    Template,
    Discovery,
}
impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Seal => "SEAL",
            Self::Template => "TEMPLATE",
            Self::Discovery => "DISCOVERY",
        }
    }
}

struct Reservation {
    command_id: String,
    cohort_index: String,
    role: Role,
    task_path: Option<String>,
}

/// Owned descriptors already produced by native derivation. Kept only by the
/// private workflow intention, together with its unmodified metadata/command.
/// This has no constructor from persisted or caller-supplied metadata.
pub(super) struct Reservations(Vec<Reservation>);

/// Private checked derivative of actual source/profile/selected-command inputs.
/// No arbitrary metadata constructor or alternate-profile entry method exists.
pub(super) struct DerivedRoles<'a> {
    profile: &'a OperationalProfile,
    workflow_id: &'a str,
    metadata: Value,
    reservations: Vec<Reservation>,
}

fn encoding(
    value: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let bytes = identity::canonical(value, p.limits)?;
    charge(bytes.len())?;
    Ok(bytes)
}

// These callers need validated length, not canonical data. Charge only the
// direct sizing walk; retain exact bytes for independent reservation accounting.
// Validation still finishes before the original callback position.
fn measure_encoding(
    value: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<usize, Error> {
    let measured = identity::canonical_measure(value, p.limits)?;
    charge(measured.work_units())?;
    Ok(measured.bytes())
}

fn metadata_id(
    p: &OperationalProfile,
    plan_digest: &str,
    index: &str,
    role: Role,
    path: Option<&str>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<String, Error> {
    let tuple = json!({"kind":"DECLARED_KEYED_COMMAND_ROLE:2","plan_digest":plan_digest,
        "cohort_index":index,"role":role.name(),"task_path":path});
    let bytes = encoding(&tuple, p, charge)?;
    charge(bytes.len())?;
    let digest = identity::blob_digest(&bytes);
    Ok(format!("command:r128:{}", &digest[7..39]))
}

pub(super) fn derive<'a>(
    p: &'a OperationalProfile,
    inputs: Inputs<'a>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<DerivedRoles<'a>>, Error> {
    let commands = inputs
        .commands
        .as_object()
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    measure_encoding(inputs.commands, p, charge)?;
    let selected: Vec<_> = commands.keys().map(String::as_str).collect();
    let plan = GenerationPlan::new_with_meter(inputs.definition, p, &selected, charge)?;
    derive_for_plan(p, inputs, &plan, charge)
}

#[cfg(test)]
pub(super) fn derive_with_readiness<'a>(
    p: &'a OperationalProfile,
    inputs: Inputs<'a>,
    owner: std::sync::Arc<Value>,
    profile_owner: std::sync::Arc<OperationalProfile>,
    selected: &[&'a str],
    prepared: Option<&'a Arc<GenerationReadiness>>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(Option<DerivedRoles<'a>>, Arc<GenerationReadiness>), Error> {
    derive_with_readiness_and_identity(
        p,
        inputs,
        ReadinessOwners {
            construction: owner,
            profile: profile_owner,
        },
        selected,
        prepared,
        None,
        charge,
    )
}

pub(super) struct ReadinessOwners {
    pub construction: Arc<Value>,
    pub profile: Arc<OperationalProfile>,
}

pub(super) fn derive_with_readiness_and_identity<'a>(
    p: &'a OperationalProfile,
    inputs: Inputs<'a>,
    owners: ReadinessOwners,
    selected: &[&'a str],
    prepared: Option<&'a Arc<GenerationReadiness>>,
    identity: Option<&flow_model::keyed_expansions::ConstructionDefinitionIdentity>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(Option<DerivedRoles<'a>>, Arc<GenerationReadiness>), Error> {
    let ReadinessOwners {
        construction: owner,
        profile: profile_owner,
    } = owners;
    let mut prepared = match prepared {
        Some(prepared)
            if std::ptr::eq(p, &*profile_owner)
                && prepared.matches_static_owners(&owner, &profile_owner, inputs.definition) =>
        {
            Some(prepared)
        }
        _ => None,
    };
    if let Some(static_plan) = prepared
        && let Some(cohorts) = static_plan.static_role_cohorts()
    {
        // O(1) direct-view entry/guard inspection, including empty cohorts.
        // A guard miss instead keeps plan_with_meter's original entry debit.
        charge(1)?;
        if static_plan.matches_static_inputs(
            &owner,
            &profile_owner,
            inputs.definition,
            selected,
            charge,
        )? {
            let roles = derive_for_static_roles(
                p,
                inputs,
                cohorts,
                |path, charge| static_plan.static_role_producer_with_meter(path, charge),
                charge,
            )?;
            return Ok((roles, Arc::clone(static_plan)));
        }
        // A mismatched selection is not a prepared plan for these inputs.
        // Full admission, rather than broadening the caller's selection.
        prepared = None;
    }
    let borrowed = prepared
        .map(|prepared| prepared.plan_with_meter(charge))
        .transpose()?
        .flatten();
    // The parsed selected-set reconstruction prepays four linear path passes
    // plus its tree work. Two of those passes cover this optional exact original
    // selection comparison (both byte operands). No extra fallback debit can
    // overtake an earlier native metadata error.
    let borrowed = match (borrowed, prepared) {
        (Some(plan), Some(prepared))
            if prepared.matches_static_inputs(
                &owner,
                &profile_owner,
                inputs.definition,
                selected,
                &mut |_| Ok(()),
            )? =>
        {
            Some(plan)
        }
        _ => None,
    };
    let reused = borrowed.is_some();
    let plan = if let Some(plan) = borrowed {
        plan
    } else {
        GenerationPlan::new_with_construction_identity(
            inputs.definition,
            p,
            selected,
            identity,
            charge,
        )?
    };
    let definition = inputs.definition;
    let roles = derive_for_plan(p, inputs, &plan, charge)?;
    let share = if reused {
        prepared
    } else if let Some(prepared) = prepared {
        // A fit miss used full admission for the actual selection. Only after
        // native metadata errors have been checked, replace the old ownership
        // transfer/walk with a metered selection check against the exact owner.
        prepared
            .matches_static_inputs(&owner, &profile_owner, definition, selected, charge)?
            .then_some(prepared)
    } else {
        None
    };
    let admitted = if let Some(prepared) = share {
        // Even the parsed fit-miss/full-admission route can share the exact
        // original immutable owner. Never carry its old native origin wrapper.
        Arc::clone(prepared)
    } else {
        Arc::new(plan.into_readiness(owner, profile_owner, charge)?)
    };
    Ok((roles, admitted))
}

/// Keep the original command-object/encoding prefix ahead of any optional
/// native source checks. This produces the same selected keys as full admission.
pub(super) fn selected_commands<'a>(
    p: &OperationalProfile,
    commands: &'a Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<&'a str>, Error> {
    let selected = commands
        .as_object()
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    measure_encoding(commands, p, charge)?;
    Ok(selected.keys().map(String::as_str).collect())
}

fn derive_for_plan<'a>(
    p: &'a OperationalProfile,
    inputs: Inputs<'a>,
    plan: &GenerationPlan<'a>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<DerivedRoles<'a>>, Error> {
    let declared = plan.declaration();
    derive_for_static_roles(
        p,
        inputs,
        plan.cohorts()
            .iter()
            .map(|cohort| (cohort.index(), cohort.templates())),
        |path, charge| {
            let comparisons = 1usize
                .checked_add(declared.templates().len().max(1).ilog2() as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            charge(
                path.len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(comparisons))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let ordinal = declared
                .templates()
                .binary_search_by_key(&path, |template| template.task_path)
                .map_err(|_| Error("INVALID_WORKFLOW_SCOPE"))?;
            Ok(declared.templates()[ordinal].producer_path)
        },
        charge,
    )
}

fn derive_for_static_roles<'a, 's, T, I, F>(
    p: &'a OperationalProfile,
    inputs: Inputs<'a>,
    cohorts: I,
    mut producer: F,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<DerivedRoles<'a>>, Error>
where
    T: AsRef<str> + serde::Serialize + 's,
    I: ExactSizeIterator<Item = (usize, &'s [T])> + Clone,
    F: FnMut(&str, &mut dyn FnMut(usize) -> Result<(), Error>) -> Result<&'s str, Error>,
{
    let commands = inputs
        .commands
        .as_object()
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    let workflow_id = inputs.command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    if !identity::is_event_id("command", workflow_id) {
        return Err(Error("INVALID_WORKFLOW_REQUEST"));
    }
    let mut occupied = BTreeSet::from([workflow_id.to_owned()]);
    for id in commands.values() {
        let id = id.as_str().ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
        charge(id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !identity::is_event_id("command", id) {
            return Err(Error("INVALID_WORKFLOW_SCOPE"));
        }
        if !occupied.insert(id.to_owned()) {
            return Err(Error("INTENT_COLLISION"));
        }
    }
    // Full declaration/selection/ID admission precedes this omission. Ordinary
    // selections are not silently broadened merely to create metadata roles.
    if cohorts.len() == 0 {
        return Ok(None);
    }
    let template_count = cohorts.clone().try_fold(0usize, |count, (_, paths)| {
        count
            .checked_add(paths.len())
            .ok_or(Error("RESOURCE_LIMIT"))
    })?;
    let entry_count = template_count
        .checked_mul(2)
        .and_then(|n| n.checked_add(cohorts.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if entry_count > p.limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    charge(entry_count)?;
    let membership: Vec<_> = cohorts
        .clone()
        .enumerate()
        .map(|(ordinal, (index, paths))| {
            if index != ordinal {
                return Err(Error("INVALID_WORKFLOW_SCOPE"));
            }
            Ok(json!({"index":index.to_string(),"templates":paths}))
        })
        .collect::<Result<_, _>>()?;
    let tuple = json!({"kind":"DECLARED_KEYED_GENERATION_PLAN:2","format_version":2,
        "workflow_id":workflow_id,"definition_id":inputs.definition["record_id"],
        "task_commands":inputs.commands,"cohorts":membership});
    let bytes = encoding(&tuple, p, charge)?;
    charge(bytes.len())?;
    let plan_digest = identity::blob_digest(&bytes);
    let mut cohort_metadata = Vec::new();
    let mut templates = serde_json::Map::new();
    let mut reservations = Vec::new();
    for (index, paths) in cohorts {
        let index = index.to_string();
        let seal = metadata_id(p, &plan_digest, &index, Role::Seal, None, charge)?;
        if !occupied.insert(seal.clone()) {
            return Err(Error("INTENT_COLLISION"));
        }
        cohort_metadata.push(json!({"index":index,"templates":paths,"seal_intent":seal}));
        reservations.push(Reservation {
            command_id: seal,
            cohort_index: index.clone(),
            role: Role::Seal,
            task_path: None,
        });
        for path in paths {
            let path = path.as_ref();
            // The checked declaration is canonically ordered. Use its exact
            // source binding, not a caller's producer or mutable projection.
            let producer_path = producer(path, charge)?;
            charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let producer = commands
                .get(producer_path)
                .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
            let discovery =
                metadata_id(p, &plan_digest, &index, Role::Discovery, Some(path), charge)?;
            if !occupied.insert(discovery.clone()) {
                return Err(Error("INTENT_COLLISION"));
            }
            templates.insert(
                path.to_owned(),
                json!({"template_command_id":commands[path],
                "producer_command_id":producer,"discovery_intent":discovery}),
            );
            for (command_id, role) in [
                (
                    commands[path]
                        .as_str()
                        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?
                        .to_owned(),
                    Role::Template,
                ),
                (discovery, Role::Discovery),
            ] {
                reservations.push(Reservation {
                    command_id,
                    cohort_index: index.clone(),
                    role,
                    task_path: Some(path.to_owned()),
                });
            }
        }
    }
    if reservations.len() != entry_count {
        return Err(Error("INVALID_WORKFLOW_SCOPE"));
    }
    let metadata = json!({"format_version":2,"plan_digest":plan_digest,"cohorts":cohort_metadata,"templates":templates});
    measure_encoding(&metadata, p, charge)?;
    Ok(Some(DerivedRoles {
        profile: p,
        workflow_id,
        metadata,
        reservations,
    }))
}

impl DerivedRoles<'_> {
    pub(super) fn into_prepared(self) -> (Value, Reservations) {
        (self.metadata, Reservations(self.reservations))
    }

    pub(super) fn into_value(self) -> Value {
        self.metadata
    }

    pub(super) fn verify_metadata(
        &self,
        candidate: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.verify_metadata_read(flow_model::json::FieldRead::Value(candidate), charge)
    }

    pub(super) fn verify_metadata_read(
        &self,
        candidate: flow_model::json::FieldRead<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        match candidate {
            flow_model::json::FieldRead::Value(value) => {
                // Retain canonical_measure's legacy malformed-Value replay and
                // its validation-before-callback order.
                measure_encoding(value, self.profile, charge)?;
            }
            flow_model::json::FieldRead::Canonical(_) => {
                let bytes = candidate.canonical_bytes(self.profile.limits)?;
                let stats = flow_model::json::inspect(&bytes, self.profile.limits)?;
                let work = stats
                    .nodes()
                    .checked_add(stats.object_entries())
                    .and_then(|n| n.checked_add(stats.text_bytes()))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                charge(work)?;
            }
        }
        // Construction already validated this exact private derivative under the
        // same immutable profile. It has no mutable/public metadata accessor.
        // Keep independent candidate validation and the whole-value comparison,
        // not a second sizing walk of our unchanged expected value.
        if !candidate.equals_value(&self.metadata)? {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    pub(super) fn entries(
        &self,
        sequence: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<(String, Value)>, Error> {
        reservation_entries(
            &self.reservations,
            self.profile,
            self.workflow_id,
            &self.metadata["plan_digest"],
            sequence,
            charge,
        )
    }
}

impl Reservations {
    pub(super) fn entries(
        &self,
        p: &OperationalProfile,
        body: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<(String, Value)>, Error> {
        reservation_entries(
            &self.0,
            p,
            body["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            &body["declared_expansions"]["plan_digest"],
            &body["committed_sequence"],
            charge,
        )
    }
}

fn reservation_entries(
    reservations: &[Reservation],
    p: &OperationalProfile,
    workflow_id: &str,
    plan_digest: &Value,
    sequence: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<(String, Value)>, Error> {
    let text = sequence.as_str().ok_or(Error("CORRUPT_STORE"))?;
    let number = flow_model::worker::unsigned(text).map_err(|_| Error("CORRUPT_STORE"))?;
    if number == 0 || i64::try_from(number).is_err() {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut entries = Vec::new();
    let mut total = 0usize;
    for reservation in reservations {
        let entry = json!({"kind":"DECLARED_KEYED_ROLE:2","command_id":reservation.command_id,
                "workflow_id":workflow_id,"intended_sequence":sequence,"plan_digest":plan_digest,
                "cohort_index":reservation.cohort_index,"role":reservation.role.name(),"task_path":reservation.task_path});
        let key = format!("declared-keyed-role:{}", reservation.command_id);
        let bytes = measure_encoding(&entry, p, charge)?;
        charge(key.len())?;
        let reserved = bytes
            .checked_mul(2)
            .and_then(|n| n.checked_add(key.len()))
            .and_then(|n| n.checked_add(256))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        total = total.checked_add(reserved).ok_or(Error("RESOURCE_LIMIT"))?;
        if total > p.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        entries.push((key, entry));
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn foreign_role_screen_validates_nested_canonical_values_before_owner_filter() {
        let (p, _, current, _) = inputs();
        let workflow = current["command_id"].as_str().unwrap();
        let foreign = format!("command:r128:{:032x}", 101);
        let body = json!({"workflow_id":foreign,"nested":{
            "array":[null,true,false,0,-1,9007199254740991_i64,"escaped\n\t\"\\ λ"],
            "object":{"\u{e000}":[],"😀":{}}
        }});
        let bytes = identity::canonical(&body, p.limits).unwrap();
        assert!(super::super::fully_validated_foreign_role(
            &bytes, &p, workflow
        ));
        assert!(!super::super::fully_validated_foreign_role(
            &bytes, &p, &foreign
        ));
        for owner in [
            Value::Null,
            json!(1),
            json!({}),
            json!([]),
            json!("bad-owner"),
        ] {
            let bytes = identity::canonical(&json!({"workflow_id":owner}), p.limits).unwrap();
            assert!(!super::super::fully_validated_foreign_role(
                &bytes, &p, workflow
            ));
        }
        for bytes in [b"{}".as_slice(), b"null", b"[]"] {
            assert!(!super::super::fully_validated_foreign_role(
                bytes, &p, workflow
            ));
        }
    }

    #[test]
    fn foreign_role_screen_fails_closed_on_nested_encoding_and_local_quotas() {
        let (p, _, current, _) = inputs();
        let workflow = current["command_id"].as_str().unwrap();
        let owner = format!("command:r128:{:032x}", 101);
        // Invalid data comes after the owner as well as before it: selecting a
        // foreign owner never permits an unvalidated suffix.
        for nested in [
            r#"{"b":0,"a":1}"#,
            r#"{"a":0,"a":1}"#,
            r#"[1, 2]"#,
            r#"[1.0]"#,
            r#"[9007199254740992]"#,
            r#"[01]"#,
            r#"["\u0061"]"#,
            "[\"unescaped\ntext\"]",
            r#"["\ud800"]"#,
        ] {
            for raw in [
                format!(r#"{{"workflow_id":"{owner}","z":{nested}}}"#),
                format!(r#"{{"a":{nested},"workflow_id":"{owner}"}}"#),
            ] {
                assert!(
                    !super::super::fully_validated_foreign_role(raw.as_bytes(), &p, workflow),
                    "{raw}"
                );
            }
        }
        let bytes =
            identity::canonical(&json!({"workflow_id":owner,"z":[[[null]]]}), p.limits).unwrap();
        for quota in ["bytes", "nodes", "depth"] {
            let mut limited = p.clone();
            match quota {
                "bytes" => limited.limits.bytes = bytes.len() - 1,
                "nodes" => limited.limits.nodes = 2,
                "depth" => limited.limits.depth = 2,
                _ => unreachable!(),
            }
            assert!(
                !super::super::fully_validated_foreign_role(&bytes, &limited, workflow),
                "{quota}"
            );
        }
    }

    #[test]
    fn checked_role_row_matches_owned_reference_without_owning_current_tree() {
        let (p, _, current, _) = inputs();
        let workflow = current["command_id"].as_str().unwrap();
        // A bounded wide nested row exercises the actual borrowed comparator,
        // not just the foreign-owner early return. This is not an M64 bound.
        let expected = json!({"workflow_id":workflow,"z":(0..128)
            .map(|n| json!({"n":n,"text":"escaped\n\t\"\\ λ","values":[null,true,[]]}))
            .collect::<Vec<_>>()});
        let bytes = identity::canonical(&expected, p.limits).unwrap();
        let mut cases = vec![bytes.clone()];
        for owner in [Value::Null, json!(false), json!("bad-owner")] {
            cases.push(identity::canonical(&json!({"workflow_id":owner}), p.limits).unwrap());
        }
        cases.extend([
            b"{}".to_vec(),
            b"null".to_vec(),
            format!(r#"{{"workflow_id":"{workflow}","z":[1, 2]}}"#).into_bytes(),
            format!(r#"{{"workflow_id":"{workflow}","z":{{"a":0,"a":1}}}}"#).into_bytes(),
            format!(r#"{{"workflow_id":"{workflow}"}} trailing"#).into_bytes(),
        ]);
        for raw in cases {
            let reference = (|| {
                let body = flow_model::json::parse(&raw, p.limits).ok()?;
                if identity::canonical(&body, p.limits).ok()? != raw {
                    return None;
                }
                let owner = body["workflow_id"].as_str()?;
                crate::workspace::valid_intent(owner).ok()?;
                Some((owner.to_owned(), body == expected))
            })();
            let borrowed = super::super::checked_role_row(&raw, &p).map(|(body, owner)| {
                assert!(body.read().as_value().is_none());
                assert_eq!(body.bytes().as_ptr(), raw.as_ptr());
                (
                    owner.into_owned(),
                    body.read().equals_value(&expected).unwrap(),
                )
            });
            assert_eq!(borrowed, reference);
        }
        let (body, _) = super::super::checked_role_row(&bytes, &p).unwrap();
        for changed in [
            json!({"workflow_id":workflow}),
            json!({"workflow_id":workflow,"z":null}),
            json!({"workflow_id":workflow,"z":[]}),
        ] {
            assert!(!body.read().equals_value(&changed).unwrap());
        }
    }

    // Reuse an existing authenticated V1 initial, read-only and immutable. It
    // supplies only the audit's current command/birth fields, not native2 proof.
    fn role_audit_initial(
        p: &OperationalProfile,
    ) -> crate::workspace::workflows::WorkflowInitialView {
        use crate::workspace::workflows;
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/store/workflow-members-one-reuse-meter-v3/metadata.sqlite");
        let c = rusqlite::Connection::open_with_flags(
            format!("file:{}?immutable=1", path.display()),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
        )
        .unwrap();
        let workflow: String = c
            .query_row(
                "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        workflows::initial(&c, p, &workflow).unwrap().unwrap()
    }

    fn role_audit_table() -> rusqlite::Connection {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE read_projection_versions(
            entity_key TEXT,projection_name TEXT,projection_version TEXT,
            valid_from INTEGER,valid_to INTEGER,tombstone INTEGER,body BLOB,body_digest TEXT);",
        )
        .unwrap();
        c
    }

    #[test]
    fn initial_parts_keep_absent_roles_distinct_from_null_and_complete_candidates() {
        use crate::workspace::read_operation;
        use flow_model::json::FieldRead;

        let (p, _, _, _) = inputs();
        let initial = role_audit_initial(&p);
        let construction = initial.construction_proof().unwrap();
        assert!(
            construction["definition"]["payload"]
                .get("keyed_expansions")
                .is_none()
        );
        let c = role_audit_table();
        let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let verify = |roles: Option<FieldRead<'_>>| {
            super::super::verify_initial_parts_with_identity(
                &c,
                &p,
                super::super::InitialRoleInputs {
                    command: &initial["command"],
                    construction: &construction,
                    commands: &initial["task_commands"],
                    sequence: &initial["committed_sequence"],
                    roles,
                },
                Some(&initial),
                None,
            )
            .map(|readiness| readiness.is_some())
        };
        assert_eq!(verify(None), Ok(false));
        assert_eq!(
            super::super::verify_initial(&c, &p, &initial, Some(&initial))
                .map(|readiness| readiness.is_some()),
            Ok(false)
        );
        for candidate in [Value::Null, json!({"templates":{},"z":[{"a":null}]})] {
            let bytes = identity::canonical(&candidate, p.limits).unwrap();
            for view in [
                FieldRead::Value(&candidate),
                FieldRead::canonical(&bytes, p.limits).unwrap(),
            ] {
                assert_eq!(verify(Some(view)), Err(Error("CORRUPT_STORE")));
            }
        }
        assert_eq!(c.total_changes(), 0);
        op.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn role_actual_audit_borrows_current_and_foreign_but_errors_fall_back() {
        use crate::workspace::read_operation;
        let (p, _, _, _) = inputs();
        let initial = role_audit_initial(&p);
        let workflow = initial["command"]["command_id"].as_str().unwrap();
        let key = "declared-keyed-role:control";
        let foreign = format!("command:r128:{:032x}", 101);
        let foreign_body = json!({"workflow_id":foreign,"z":[null,{"a":true}]});
        let current_body = json!({"workflow_id":workflow,"z":[null,{"a":true}]});
        let foreign_bytes = identity::canonical(&foreign_body, p.limits).unwrap();
        let current_bytes = identity::canonical(&current_body, p.limits).unwrap();
        let noncanonical = format!(r#"{{"workflow_id":"{foreign}","z":[1, 2]}}"#).into_bytes();
        let invalid_owner = br#"{"workflow_id":null}"#.to_vec();
        let missing_owner = b"{}".to_vec();
        for (bytes, expected, result, owned_fallbacks) in [
            (foreign_bytes.clone(), vec![], Ok(()), 0),
            (
                current_bytes.clone(),
                vec![(key.to_owned(), current_body.clone())],
                Ok(()),
                0,
            ),
            (current_bytes, vec![], Err(Error("CORRUPT_STORE")), 0),
            (
                foreign_bytes,
                vec![(key.to_owned(), current_body)],
                Err(Error("CORRUPT_STORE")),
                0,
            ),
            (noncanonical, vec![], Err(Error("CORRUPT_STORE")), 1),
            (invalid_owner, vec![], Err(Error("CORRUPT_STORE")), 1),
            (missing_owner, vec![], Err(Error("CORRUPT_STORE")), 1),
        ] {
            let c = role_audit_table();
            c.execute(
                "INSERT INTO read_projection_versions VALUES(?1,'metadata','1',?2,NULL,0,?3,?4)",
                rusqlite::params![
                    key,
                    initial["committed_sequence"]
                        .as_str()
                        .unwrap()
                        .parse::<i64>()
                        .unwrap(),
                    &bytes,
                    identity::blob_digest(&bytes)
                ],
            )
            .unwrap();
            let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            super::super::ROLE_ROW_OWNED_FALLBACKS.with(|count| count.set(0));
            assert_eq!(
                super::super::audit_role_namespace(&c, &p, &initial, &expected),
                result
            );
            super::super::ROLE_ROW_OWNED_FALLBACKS
                .with(|count| assert_eq!(count.get(), owned_fallbacks));
            op.finish(&c, Ok(())).unwrap();
        }
    }

    #[test]
    fn foreign_role_actual_audit_digest_precedes_screen_and_retains_shared_debit_boundary() {
        use crate::workspace::read_operation;
        let (p, _, _, _) = inputs();
        let initial = role_audit_initial(&p);
        let c = role_audit_table();
        let bytes = format!(
            r#"{{"workflow_id":"command:r128:{:032x}","z":[null]}}"#,
            101
        )
        .into_bytes();
        c.execute("INSERT INTO read_projection_versions VALUES('declared-keyed-role:bad','metadata','1',1,NULL,0,?1,?2)",
            rusqlite::params![&bytes, format!("sha256:{}", "0".repeat(64))]).unwrap();
        let mut owned_cost = None;
        for owned in [true, false] {
            let check = || {
                let op =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let before = read_operation::remaining_work(&c);
                assert_eq!(
                    super::super::audit_role_namespace(&c, &p, &initial, &[]),
                    Err(Error("CORRUPT_STORE"))
                );
                let cost = before - read_operation::remaining_work(&c);
                // The original owning lane keeps its three real passes; the
                // borrower removes exactly the actual Vec export copy.
                let passes = if owned { 3 } else { 2 };
                assert!(cost >= bytes.len() * passes + "declared-keyed-role:bad".len());
                op.finish(&c, Ok(())).unwrap();
                for short in [0, 1] {
                    let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now())
                        .unwrap();
                    let remaining = read_operation::remaining_work(&c);
                    read_operation::step(&c, remaining - (cost - short)).unwrap();
                    super::super::ROLE_ROW_OWNED_FALLBACKS.with(|count| count.set(0));
                    let expected = if short == 0 {
                        "CORRUPT_STORE"
                    } else {
                        "RESOURCE_LIMIT"
                    };
                    assert_eq!(
                        super::super::audit_role_namespace(&c, &p, &initial, &[]),
                        Err(Error(expected))
                    );
                    super::super::ROLE_ROW_OWNED_FALLBACKS.with(|count| assert_eq!(count.get(), 0));
                    let finished = op.finish(&c, Ok(()));
                    if short == 0 {
                        finished.unwrap();
                    } else {
                        assert_eq!(finished, Err(Error("RESOURCE_LIMIT")));
                    }
                }
                cost
            };
            let cost = if owned {
                crate::workspace::with_owned_namespace_blobs(check)
            } else {
                check()
            };
            if owned {
                owned_cost = Some(cost);
            } else {
                assert_eq!(owned_cost.unwrap() - cost, bytes.len());
            }
        }
    }

    #[test]
    fn current_role_audit_retains_metadata_and_final_shared_debit_boundary() {
        use crate::workspace::read_operation;
        let (p, _, _, _) = inputs();
        let initial = role_audit_initial(&p);
        let key = "declared-keyed-role:current";
        let body = json!({"workflow_id":initial["command"]["command_id"],"z":[null,true]});
        let bytes = identity::canonical(&body, p.limits).unwrap();
        let expected = vec![(key.to_owned(), body)];
        let c = role_audit_table();
        c.execute(
            "INSERT INTO read_projection_versions VALUES(?1,'metadata','1',?2,NULL,0,?3,?4)",
            rusqlite::params![
                key,
                initial["committed_sequence"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap(),
                &bytes,
                identity::blob_digest(&bytes)
            ],
        )
        .unwrap();
        // Stop at the final byte debit, before metadata rejection. Keep BOTH
        // actual storage representations' exact/one-short latch oracles.
        c.execute("UPDATE read_projection_versions SET tombstone=1", [])
            .unwrap();
        let mut owned_cost = None;
        for owned in [true, false] {
            let check = || {
                let op =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let before = read_operation::remaining_work(&c);
                assert_eq!(
                    super::super::audit_role_namespace(&c, &p, &initial, &expected),
                    Err(Error("CORRUPT_STORE"))
                );
                let cost = before - read_operation::remaining_work(&c);
                let passes = if owned { 4 } else { 3 };
                assert!(cost > bytes.len() * passes + key.len() * 2);
                op.finish(&c, Ok(())).unwrap();
                for short in [0, 1] {
                    let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now())
                        .unwrap();
                    let remaining = read_operation::remaining_work(&c);
                    read_operation::step(&c, remaining - (cost - short)).unwrap();
                    let error = if short == 0 {
                        "CORRUPT_STORE"
                    } else {
                        "RESOURCE_LIMIT"
                    };
                    assert_eq!(
                        super::super::audit_role_namespace(&c, &p, &initial, &expected),
                        Err(Error(error))
                    );
                    let finished = op.finish(&c, Ok(()));
                    if short == 0 {
                        finished.unwrap();
                    } else {
                        assert_eq!(finished, Err(Error("RESOURCE_LIMIT")));
                    }
                }
                cost
            };
            let cost = if owned {
                crate::workspace::with_owned_namespace_blobs(check)
            } else {
                check()
            };
            if owned {
                owned_cost = Some(cost);
            } else {
                assert_eq!(owned_cost.unwrap() - cost, bytes.len());
            }
        }
        c.execute("UPDATE read_projection_versions SET tombstone=0", [])
            .unwrap();
        // The namespace audit historically uses signed string parsing, not the
        // generation reservation's stricter unsigned sequence grammar.
        let number = initial["committed_sequence"].as_str().unwrap();
        for sequence in [json!(format!("00{number}")), json!(format!("+{number}"))] {
            let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            assert_eq!(
                super::super::audit_role_namespace_parts(
                    &c,
                    &p,
                    &initial["command"],
                    &sequence,
                    &expected,
                ),
                Ok(())
            );
            op.finish(&c, Ok(())).unwrap();
        }
        for mutation in [
            "projection_name='other'",
            "projection_version='2'",
            "valid_from=0",
            "valid_to=1",
        ] {
            c.execute_batch("SAVEPOINT role_control").unwrap();
            c.execute(
                &format!("UPDATE read_projection_versions SET {mutation}"),
                [],
            )
            .unwrap();
            let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            assert_eq!(
                super::super::audit_role_namespace(&c, &p, &initial, &expected),
                Err(Error("CORRUPT_STORE")),
                "{mutation}"
            );
            op.finish(&c, Ok(())).unwrap();
            c.execute_batch("ROLLBACK TO role_control; RELEASE role_control")
                .unwrap();
        }
    }

    fn inputs() -> (OperationalProfile, Value, Value, Value) {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let definition: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/generation-frontier-author/definition.json"
        ))
        .unwrap();
        let commands = definition["payload"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(n, task)| {
                (
                    task["path"].as_str().unwrap().to_owned(),
                    json!(format!("command:r128:{:032x}", n + 1)),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        (
            p,
            definition,
            json!({"command_id":format!("command:r128:{:032x}", 100)}),
            Value::Object(commands),
        )
    }

    // Reuse the admitted multi-rank fixture, including its ordinary collection
    // consumers. Raw row order deliberately differs from canonical typed order.
    fn small_inputs(rows: usize) -> (OperationalProfile, Value, Value, Value) {
        let (p, mut definition, command, commands) = inputs();
        let templates = definition["payload"]["keyed_expansions"]["templates"]
            .as_array_mut()
            .unwrap();
        templates.truncate(rows);
        templates.reverse();
        if rows == 1 {
            let tasks = definition["payload"]["tasks"].as_array_mut().unwrap();
            let consumer = tasks.iter_mut().find(|task| task["path"] == "d").unwrap();
            consumer["bindings"]["items"] = json!({"kind":"literal","value":{"tag":"null"}});
            definition["payload"]["edges"]
                .as_array_mut()
                .unwrap()
                .retain(|edge| !(edge["from_task"] == "c" && edge["to_task"] == "d"));
        }
        definition["record_id"] =
            identity::content_id("definition", &definition["payload"], p.limits)
                .unwrap()
                .into();
        (p, definition, command, commands)
    }

    #[test]
    fn direct_static_roles_match_parsed_metadata_reservations_and_share_exact_arc() {
        use crate::workspace::read_operation;
        use rusqlite::Connection;
        for rows in [1, 2] {
            let (p, definition, command, all_commands) = small_inputs(rows);
            for member in [false, true] {
                let owner = Arc::new(if member {
                    json!({"definition":definition})
                } else {
                    definition.clone()
                });
                let definition = if member {
                    &owner["definition"]
                } else {
                    &*owner
                };
                let p = Arc::new(p.clone());
                // Full selection includes two ranks at r=2; subsets include
                // one rank, no templates, and no selected tasks at all.
                for selection in [
                    None,
                    Some(vec!["a", "rows"]),
                    Some(vec!["rows"]),
                    Some(vec![]),
                ] {
                    let commands = match selection {
                        None => all_commands.clone(),
                        Some(paths) => Value::Object(
                            paths
                                .into_iter()
                                .map(|path| (path.to_owned(), all_commands[path].clone()))
                                .collect(),
                        ),
                    };
                    let selected: Vec<_> = commands
                        .as_object()
                        .unwrap()
                        .keys()
                        .map(String::as_str)
                        .collect();
                    let prepared = Arc::new(
                        GenerationPlan::new_with_meter(definition, &p, &selected, &mut |_| Ok(()))
                            .unwrap()
                            .into_readiness(owner.clone(), p.clone(), &mut |_| Ok(()))
                            .unwrap(),
                    );
                    assert!(prepared.static_role_cohorts().is_some());
                    if rows == 2 && selected.len() == 6 {
                        assert_eq!(prepared.static_role_cohorts().unwrap().len(), 2);
                        assert_eq!(
                            prepared
                                .static_role_producer_with_meter("a", &mut |_| Ok(()))
                                .unwrap(),
                            "rows"
                        );
                        assert_eq!(
                            prepared
                                .static_role_producer_with_meter("c", &mut |_| Ok(()))
                                .unwrap(),
                            "b"
                        );
                    }
                    let c = Connection::open_in_memory().unwrap();
                    let run = |offered| {
                        derive_with_readiness(
                            &p,
                            Inputs {
                                command: &command,
                                definition,
                                commands: &commands,
                            },
                            owner.clone(),
                            p.clone(),
                            &selected,
                            offered,
                            &mut |n| read_operation::step(&c, n),
                        )
                    };
                    let mut expected = None;
                    let mut costs = Vec::new();
                    for offered in [None, Some(&prepared)] {
                        let operation =
                            read_operation::Operation::begin(&c, &p, std::time::Instant::now())
                                .unwrap();
                        let before = read_operation::remaining_work(&c);
                        let (roles, admitted) = run(offered).unwrap();
                        let actual = roles.map(|roles| {
                            (
                                roles.metadata.clone(),
                                roles.entries(&json!("17"), &mut |_| Ok(())).unwrap(),
                            )
                        });
                        if offered.is_some() {
                            assert_eq!(&actual, expected.as_ref().unwrap());
                            assert!(Arc::ptr_eq(&admitted, &prepared));
                            assert_eq!(admitted.retained_bytes(), prepared.retained_bytes());
                        } else {
                            expected = Some(actual);
                        }
                        costs.push(before - read_operation::remaining_work(&c));
                        operation.finish(&c, Ok(())).unwrap();
                    }
                    assert!(costs[1] < costs[0], "direct={costs:?}");
                    // Shared work is neither renewed nor retried on failure.
                    let operation =
                        read_operation::Operation::begin(&c, &p, std::time::Instant::now())
                            .unwrap();
                    let available = read_operation::remaining_work(&c);
                    read_operation::step(&c, available - (costs[1] - 1)).unwrap();
                    assert_eq!(run(Some(&prepared)).err().unwrap().0, "RESOURCE_LIMIT");
                    assert_eq!(read_operation::step(&c, 0).unwrap_err().0, "RESOURCE_LIMIT");
                    assert_eq!(
                        operation.finish(&c, Ok(())).unwrap_err().0,
                        "RESOURCE_LIMIT"
                    );
                    assert_eq!(c.total_changes(), 0);
                }
            }
        }
    }

    #[test]
    fn prepared_static_roles_wrong_owner_profile_or_selection_use_fresh_admission() {
        let (p, definition, command, commands) = small_inputs(2);
        let owner = Arc::new(json!({"definition":definition}));
        let p = Arc::new(p);
        let selected: Vec<_> = commands
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let prepared = Arc::new(
            GenerationPlan::new_with_meter(&owner["definition"], &p, &selected, &mut |_| Ok(()))
                .unwrap()
                .into_readiness(owner.clone(), p.clone(), &mut |_| Ok(()))
                .unwrap(),
        );
        for mismatch in ["owner", "profile", "selection"] {
            let owner = if mismatch == "owner" {
                Arc::new((*owner).clone())
            } else {
                owner.clone()
            };
            let profile = if mismatch == "profile" {
                Arc::new((*p).clone())
            } else {
                p.clone()
            };
            let commands = if mismatch == "selection" {
                json!({"a":commands["a"],"rows":commands["rows"]})
            } else {
                commands.clone()
            };
            let selected: Vec<_> = commands
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            let run = |offered| {
                derive_with_readiness(
                    &profile,
                    Inputs {
                        command: &command,
                        definition: &owner["definition"],
                        commands: &commands,
                    },
                    owner.clone(),
                    profile.clone(),
                    &selected,
                    offered,
                    &mut |_| Ok(()),
                )
            };
            let (expected, _) = run(None).unwrap();
            let (actual, admitted) = run(Some(&prepared)).unwrap();
            assert_eq!(
                actual.unwrap().metadata,
                expected.unwrap().metadata,
                "{mismatch}"
            );
            assert!(!Arc::ptr_eq(&admitted, &prepared), "{mismatch}");
        }
        // A member address alone is insufficient to claim a different root.
        assert!(
            !prepared
                .matches_static_inputs(
                    &Arc::new(owner["definition"].clone()),
                    &p,
                    &owner["definition"],
                    &selected,
                    &mut |_| Ok(())
                )
                .unwrap()
        );
        assert_eq!(
            GenerationPlan::new_with_meter(&owner["definition"], &p, &selected, &mut |_| Ok(()))
                .unwrap()
                .into_readiness(
                    Arc::new(owner["definition"].clone()),
                    p.clone(),
                    &mut |_| Ok(())
                )
                .unwrap_err()
                .0,
            "GENERATION_DEFINITION_OWNER_MISMATCH"
        );
    }

    #[test]
    fn larger_raw_declaration_keeps_metered_parsed_reborrow_and_shared_owner() {
        let (p, definition, command, commands) = inputs();
        let owner = Arc::new(definition);
        let p = Arc::new(p);
        let selected: Vec<_> = commands
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let prepared = Arc::new(
            GenerationPlan::new_with_meter(&owner, &p, &selected, &mut |_| Ok(()))
                .unwrap()
                .into_readiness(owner.clone(), p.clone(), &mut |_| Ok(()))
                .unwrap(),
        );
        assert!(prepared.static_role_cohorts().is_none());
        let mut reborrow_work = 0;
        assert!(
            prepared
                .plan_with_meter(&mut |n| {
                    reborrow_work += n;
                    Ok(())
                })
                .unwrap()
                .is_some()
        );
        let mut work = 0;
        let (actual, admitted) = derive_with_readiness(
            &p,
            Inputs {
                command: &command,
                definition: &owner,
                commands: &commands,
            },
            owner.clone(),
            p.clone(),
            &selected,
            Some(&prepared),
            &mut |n| {
                work += n;
                Ok(())
            },
        )
        .unwrap();
        assert!(work >= reborrow_work, "guard miss must actually parse");
        let expected = derive(
            &p,
            Inputs {
                command: &command,
                definition: &owner,
                commands: &commands,
            },
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(actual.unwrap().metadata, expected.unwrap().metadata);
        assert!(Arc::ptr_eq(&admitted, &prepared));
        // Same-length but different selections must also miss through the
        // three-row parsed branch, not reuse the source's cohort membership.
        let selected_a = ["a", "rows"];
        let selected_x = ["rows", "x"];
        let source = Arc::new(
            GenerationPlan::new_with_meter(&owner, &p, &selected_a, &mut |_| Ok(()))
                .unwrap()
                .into_readiness(owner.clone(), p.clone(), &mut |_| Ok(()))
                .unwrap(),
        );
        assert!(source.static_role_cohorts().is_none());
        let commands_x = json!({"rows":commands["rows"], "x":commands["x"]});
        let run = |offered| {
            derive_with_readiness(
                &p,
                Inputs {
                    command: &command,
                    definition: &owner,
                    commands: &commands_x,
                },
                owner.clone(),
                p.clone(),
                &selected_x,
                offered,
                &mut |_| Ok(()),
            )
            .unwrap()
        };
        let (expected, _) = run(None);
        let (actual, admitted) = run(Some(&source));
        let expected = expected.unwrap();
        let actual = actual.unwrap();
        assert_eq!(actual.metadata, expected.metadata);
        assert_eq!(
            actual.entries(&json!("17"), &mut |_| Ok(())).unwrap(),
            expected.entries(&json!("17"), &mut |_| Ok(())).unwrap()
        );
        assert!(!Arc::ptr_eq(&admitted, &source));
    }

    #[test]
    fn raw_guard_miss_keeps_original_parse_debits_before_native_metadata_error() {
        use crate::workspace::read_operation;
        use rusqlite::Connection;
        let (p, definition, _, commands) = inputs();
        let owner = Arc::new(definition);
        let p = Arc::new(p);
        let selected: Vec<_> = commands
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let prepared = Arc::new(
            GenerationPlan::new_with_meter(&owner, &p, &selected, &mut |_| Ok(()))
                .unwrap()
                .into_readiness(owner.clone(), p.clone(), &mut |_| Ok(()))
                .unwrap(),
        );
        assert!(prepared.static_role_cohorts().is_none());
        let mut old_prefix = 0;
        prepared
            .plan_with_meter(&mut |n| {
                old_prefix += n;
                Ok(())
            })
            .unwrap()
            .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let available = read_operation::remaining_work(&c);
        read_operation::step(&c, available - old_prefix).unwrap();
        let command = json!({"command_id":"invalid"});
        let error = derive_with_readiness(
            &p,
            Inputs {
                command: &command,
                definition: &owner,
                commands: &commands,
            },
            owner.clone(),
            p.clone(),
            &selected,
            Some(&prepared),
            &mut |n| read_operation::step(&c, n),
        )
        .err()
        .unwrap();
        assert_eq!(error.0, "INVALID_WORKFLOW_REQUEST");
        assert_eq!(read_operation::remaining_work(&c), 0);
        // Only resource errors from the shared Store meter latch this operation.
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn memory_fit_fallback_keeps_complete_derivation_and_inherited_work() {
        use crate::workspace::read_operation;
        use rusqlite::Connection;
        use std::sync::Arc;
        let (p, original_definition, command, commands) = inputs();
        for member in [false, true] {
            let owner = Arc::new(if member {
                json!({"definition":original_definition.clone()})
            } else {
                original_definition.clone()
            });
            let definition = if member {
                &owner["definition"]
            } else {
                &*owner
            };
            let selected: Vec<_> = commands
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            let original_profile = Arc::new(p.clone());
            let original = GenerationPlan::new_with_meter(
                definition,
                &original_profile,
                &selected,
                &mut |_| Ok(()),
            )
            .unwrap()
            .into_readiness(owner.clone(), original_profile.clone(), &mut |_| Ok(()))
            .unwrap();
            assert!(
                original.static_role_cohorts().is_none(),
                "three raw rows must parse, not scan"
            );
            // A reduced-memory UNIT profile, not the unchanged pair's comparison
            // profile. No workspace rows or native authority are manufactured here.
            let mut candidate = original_profile.payload.clone();
            candidate["limits"]["parser_memory_bytes"] =
                (original.retained_bytes() + 4096).to_string().into();
            candidate["profile_id"] =
                identity::content_id("profile", &candidate, original_profile.limits)
                    .unwrap()
                    .into();
            let p = Arc::new(
                flow_model::profile::parse(&serde_json::to_vec(&candidate).unwrap(), true).unwrap(),
            );
            let prepared = Arc::new(
                GenerationPlan::new_with_meter(definition, &p, &selected, &mut |_| Ok(()))
                    .unwrap()
                    .into_readiness(owner.clone(), p.clone(), &mut |_| Ok(()))
                    .unwrap(),
            );
            assert!(prepared.plan_with_meter(&mut |_| Ok(())).unwrap().is_none());
            let retained = prepared.retained_bytes();
            let c = Connection::open_in_memory().unwrap();
            let run = |use_prepared: bool| {
                let selected =
                    selected_commands(&p, &commands, &mut |n| read_operation::step(&c, n))?;
                derive_with_readiness(
                    &p,
                    Inputs {
                        command: &command,
                        definition,
                        commands: &commands,
                    },
                    owner.clone(),
                    p.clone(),
                    &selected,
                    use_prepared.then_some(&prepared),
                    &mut |n| read_operation::step(&c, n),
                )
            };
            let mut costs = Vec::new();
            let mut expected = None;
            for use_prepared in [false, true] {
                let operation =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let before = read_operation::remaining_work(&c);
                let (roles, admitted) = run(use_prepared).unwrap();
                let roles = roles.unwrap();
                let actual = (
                    roles.metadata.clone(),
                    roles.entries(&json!("17"), &mut |_| Ok(())).unwrap(),
                );
                if let Some(expected) = &expected {
                    assert_eq!(&actual, expected);
                } else {
                    expected = Some(actual);
                }
                assert!(admitted.plan_with_meter(&mut |_| Ok(())).unwrap().is_none());
                if use_prepared {
                    assert!(Arc::ptr_eq(&admitted, &prepared));
                }
                costs.push(before - read_operation::remaining_work(&c));
                operation.finish(&c, Ok(())).unwrap();
            }
            assert!(
                costs[1] < costs[0],
                "fallback still inspects/parses, but shares the admitted owner: {costs:?}"
            );
            eprintln!(
                "STORE_PLAN_FALLBACK_WORK member={member} ordinary={} inspected_fallback={}",
                costs[0], costs[1]
            );
            for allowance in [costs[1], costs[1] - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let available = read_operation::remaining_work(&c);
                read_operation::step(&c, available - allowance).unwrap();
                let result = run(true);
                if allowance == costs[1] {
                    assert_eq!(
                        result.unwrap().0.unwrap().metadata,
                        expected.as_ref().unwrap().0
                    );
                    assert_eq!(read_operation::remaining_work(&c), 0);
                    operation.finish(&c, Ok(())).unwrap();
                } else {
                    assert_eq!(result.err().unwrap().0, "RESOURCE_LIMIT");
                    assert_eq!(
                        operation.finish(&c, Ok(())).err().unwrap().0,
                        "RESOURCE_LIMIT"
                    );
                }
                assert_eq!(prepared.retained_bytes(), retained);
                assert!(prepared.plan_with_meter(&mut |_| Ok(())).unwrap().is_none());
                assert_eq!(c.total_changes(), 0);
            }
            // Separate invocation, not a reset of a failed shared operation:
            // ordinary admission still succeeds at its own measured allowance.
            let operation =
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let available = read_operation::remaining_work(&c);
            read_operation::step(&c, available - costs[0]).unwrap();
            assert_eq!(run(false).unwrap().0.unwrap().metadata, expected.unwrap().0);
            assert_eq!(read_operation::remaining_work(&c), 0);
            operation.finish(&c, Ok(())).unwrap();
        }
    }

    #[test]
    fn prepared_descriptors_move_without_copy_and_match_independent_derivation() {
        let (p, definition, command, commands) = inputs();
        let mut static_work = 0;
        let derived = derive(
            &p,
            Inputs {
                command: &command,
                definition: &definition,
                commands: &commands,
            },
            &mut |n| {
                static_work += n;
                Ok(())
            },
        )
        .unwrap()
        .unwrap();
        let candidate_work = identity::canonical_measure(&derived.metadata, p.limits)
            .unwrap()
            .work_units();
        let c = rusqlite::Connection::open_in_memory().unwrap();
        for short in [false, true] {
            use crate::workspace::read_operation;
            let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let allowance = candidate_work - usize::from(short);
            read_operation::step(&c, read_operation::remaining_work(&c) - allowance).unwrap();
            let result =
                derived.verify_metadata(&derived.metadata, &mut |n| read_operation::step(&c, n));
            if short {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
                assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
            } else {
                assert_eq!(result, Ok(()));
                assert_eq!(read_operation::remaining_work(&c), 0);
                op.finish(&c, result).unwrap();
            }
        }
        // A private expected value does not exempt a supplied candidate from
        // structural validation, even when it will also fail equality.
        let malformed = json!(1.5);
        let expected_error = identity::canonical(&malformed, p.limits).unwrap_err();
        assert_eq!(
            derived.verify_metadata(&malformed, &mut |_| Ok(())),
            Err(expected_error)
        );
        let pointer = derived.reservations.as_ptr();
        let capacity = derived.reservations.capacity();
        let expected = derived.entries(&json!("17"), &mut |_| Ok(())).unwrap();
        let (metadata, prepared) = derived.into_prepared();
        assert_eq!(prepared.0.as_ptr(), pointer);
        assert_eq!(prepared.0.capacity(), capacity);
        let body =
            json!({"command":command,"declared_expansions":metadata,"committed_sequence":"17"});
        let mut entry_work = 0;
        let actual = prepared
            .entries(&p, &body, &mut |n| {
                entry_work += n;
                Ok(())
            })
            .unwrap();
        assert_eq!(actual, expected);
        assert!(entry_work < static_work);
        // The retained descriptors do not authorize a historical candidate:
        // its independent native derivative still compares the whole metadata.
        let mut forged = body["declared_expansions"].clone();
        forged["plan_digest"] = json!(format!("sha256:{}", "f".repeat(64)));
        let independent = derive(
            &p,
            Inputs {
                command: &body["command"],
                definition: &definition,
                commands: &commands,
            },
            &mut |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            independent.verify_metadata(&forged, &mut |_| Ok(())),
            Err(Error("CORRUPT_STORE"))
        );
    }

    #[test]
    fn prepared_entries_preserve_sequence_errors_and_charge_refusals() {
        let (p, definition, command, commands) = inputs();
        let derived = derive(
            &p,
            Inputs {
                command: &command,
                definition: &definition,
                commands: &commands,
            },
            &mut |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        let (metadata, prepared) = derived.into_prepared();
        let mut body =
            json!({"command":command,"declared_expansions":metadata,"committed_sequence":"0"});
        let mut called = false;
        assert_eq!(
            prepared.entries(&p, &body, &mut |_| {
                called = true;
                Err(Error("RESOURCE_LIMIT"))
            }),
            Err(Error("CORRUPT_STORE"))
        );
        assert!(!called);
        body["committed_sequence"] = json!("17");
        assert_eq!(
            prepared.entries(&p, &body, &mut |_| Err(Error("RESOURCE_LIMIT"))),
            Err(Error("RESOURCE_LIMIT"))
        );
    }

    #[test]
    fn sizing_screens_preserve_encoder_errors_before_callbacks() {
        let (p, definition, command, commands) = inputs();
        let metadata = derive(
            &p,
            Inputs {
                command: &command,
                definition: &definition,
                commands: &commands,
            },
            &mut |_| Ok(()),
        )
        .unwrap()
        .unwrap()
        .into_value();
        for case in ["float", "bytes", "nodes", "depth"] {
            let mut limited = p.clone();
            let value = if case == "float" {
                json!({"a": [null, 1.5], "z": 9007199254740992_u64})
            } else {
                json!({"a": [["λ\n"]], "z": true})
            };
            match case {
                "bytes" => limited.limits.bytes = 8,
                "nodes" => limited.limits.nodes = 2,
                "depth" => limited.limits.depth = 1,
                _ => (),
            }
            let expected = encoding(&value, &limited, &mut |_| {
                panic!("invalid encoding charged")
            })
            .unwrap_err();
            let roles = DerivedRoles {
                profile: &limited,
                workflow_id: command["command_id"].as_str().unwrap(),
                metadata: metadata.clone(),
                reservations: vec![],
            };
            let mut refuse =
                |_| -> Result<(), Error> { panic!("validation must precede callback") };
            assert_eq!(roles.verify_metadata(&value, &mut refuse), Err(expected));
            if case != "float" {
                let bytes = identity::canonical(&value, p.limits).unwrap();
                let raw = flow_model::json::FieldRead::canonical(&bytes, p.limits).unwrap();
                assert_eq!(roles.verify_metadata_read(raw, &mut refuse), Err(expected));
            }
            assert_eq!(
                selected_commands(&limited, &value, &mut refuse),
                Err(expected)
            );
            assert_eq!(
                derive(
                    &limited,
                    Inputs {
                        command: &command,
                        definition: &definition,
                        commands: &value,
                    },
                    &mut refuse
                )
                .err(),
                Some(expected)
            );
        }
        let roles = DerivedRoles {
            profile: &p,
            workflow_id: command["command_id"].as_str().unwrap(),
            metadata: metadata.clone(),
            reservations: vec![],
        };
        for candidate in [&metadata, &commands] {
            let mut charges = vec![];
            assert_eq!(
                roles.verify_metadata(candidate, &mut |n| {
                    charges.push(n);
                    Err(Error("INJECTED_CALLBACK"))
                }),
                Err(Error("INJECTED_CALLBACK"))
            );
            let measured = identity::canonical_measure(candidate, p.limits).unwrap();
            assert_eq!(charges, [measured.work_units()]);
            assert!(charges[0] <= identity::canonical(candidate, p.limits).unwrap().len());
            let bytes = identity::canonical(candidate, p.limits).unwrap();
            let raw = flow_model::json::FieldRead::canonical(&bytes, p.limits).unwrap();
            let mut raw_charges = vec![];
            assert_eq!(
                roles.verify_metadata_read(raw, &mut |n| {
                    raw_charges.push(n);
                    Err(Error("INJECTED_CALLBACK"))
                }),
                Err(Error("INJECTED_CALLBACK"))
            );
            assert_eq!(raw_charges, charges);
        }
        let mut charges = vec![];
        assert_eq!(
            selected_commands(&p, &commands, &mut |n| {
                charges.push(n);
                Err(Error("INJECTED_CALLBACK"))
            }),
            Err(Error("INJECTED_CALLBACK"))
        );
        assert_eq!(
            charges,
            [identity::canonical_measure(&commands, p.limits)
                .unwrap()
                .work_units()]
        );
    }

    #[test]
    fn raw_metadata_measures_complete_candidate_before_equality_and_shared_refusal() {
        use crate::workspace::read_operation;
        use flow_model::json::FieldRead;

        let (p, definition, command, commands) = small_inputs(1);
        let roles = derive(
            &p,
            Inputs {
                command: &command,
                definition: &definition,
                commands: &commands,
            },
            &mut |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        let mut extra = roles.metadata.clone();
        extra["z-extra"] = json!({"😀":{"\u{e000}":[null,true,-1,"λ\n\t\"\\"]}});
        let mut changed = roles.metadata.clone();
        changed["cohorts"][0]["templates"] = json!([]);
        let c = rusqlite::Connection::open_in_memory().unwrap();
        for candidate in [&roles.metadata, &extra, &changed, &Value::Null] {
            let bytes = identity::canonical(candidate, p.limits).unwrap();
            let raw = FieldRead::canonical(&bytes, p.limits).unwrap();
            assert!(raw.as_value().is_none());
            let stats = flow_model::json::inspect(&bytes, p.limits).unwrap();
            let cost = identity::canonical_measure(candidate, p.limits)
                .unwrap()
                .work_units();
            assert_eq!(
                cost,
                stats.nodes() + stats.object_entries() + stats.text_bytes()
            );
            let expected = if candidate == &roles.metadata {
                Ok(())
            } else {
                Err(Error("CORRUPT_STORE"))
            };
            for view in [FieldRead::Value(candidate), raw] {
                let mut charges = vec![];
                assert_eq!(
                    roles.verify_metadata_read(view, &mut |n| {
                        charges.push(n);
                        Ok(())
                    }),
                    expected
                );
                assert_eq!(charges, [cost]);
                for allowance in [cost, cost - 1, 0] {
                    let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now())
                        .unwrap();
                    read_operation::step(&c, read_operation::remaining_work(&c) - allowance)
                        .unwrap();
                    let actual =
                        roles.verify_metadata_read(view, &mut |n| read_operation::step(&c, n));
                    if allowance == cost {
                        assert_eq!(actual, expected);
                        assert_eq!(read_operation::remaining_work(&c), 0);
                        op.finish(&c, Ok(())).unwrap();
                    } else {
                        assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
                        assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
                        assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
                    }
                }
            }
        }
    }

    #[test]
    fn reservation_batch_guard_uses_exact_bytes_and_original_callback_positions() {
        let (p, definition, command, commands) = small_inputs(1);
        let roles = derive(
            &p,
            Inputs {
                command: &command,
                definition: &definition,
                commands: &commands,
            },
            &mut |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        let sequence = json!("17");
        let expected = roles.entries(&sequence, &mut |_| Ok(())).unwrap();
        let mut total = 0;
        let mut charges = vec![];
        for (key, entry) in &expected {
            let bytes = encoding(entry, &p, &mut |_| Ok(())).unwrap().len();
            let measured = identity::canonical_measure(entry, p.limits).unwrap();
            assert_eq!(measured.bytes(), bytes);
            assert!(measured.work_units() < bytes);
            total += 2 * bytes + key.len() + 256;
            charges.extend([measured.work_units(), key.len()]);
        }
        for short in [0, 1] {
            // Local valid fixture only; the selected comparison profile is unchanged.
            let mut payload = p.payload.clone();
            payload["limits"]["transaction_batch_bytes"] = (total - short).to_string().into();
            payload["profile_id"] = identity::content_id("profile", &payload, p.limits)
                .unwrap()
                .into();
            let limited =
                flow_model::profile::parse(&serde_json::to_vec(&payload).unwrap(), true).unwrap();
            let run = |charge: &mut _| {
                reservation_entries(
                    &roles.reservations,
                    &limited,
                    roles.workflow_id,
                    &roles.metadata["plan_digest"],
                    &sequence,
                    charge,
                )
            };
            let mut observed = vec![];
            let result = run(&mut |n| {
                observed.push(n);
                Ok(())
            });
            assert_eq!(observed, charges);
            if short == 0 {
                assert_eq!(result.unwrap(), expected);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            // Both the sizing and key-copy callbacks retain their positions,
            // even when the batch refusal will follow the final key debit.
            for stop in 0..charges.len() {
                let mut observed = vec![];
                let result = reservation_entries(
                    &roles.reservations,
                    &limited,
                    roles.workflow_id,
                    &roles.metadata["plan_digest"],
                    &sequence,
                    &mut |n| {
                        observed.push(n);
                        if observed.len() == stop + 1 {
                            Err(Error("INJECTED_CALLBACK"))
                        } else {
                            Ok(())
                        }
                    },
                );
                assert_eq!(result, Err(Error("INJECTED_CALLBACK")));
                assert_eq!(observed, charges[..=stop]);
            }
        }
    }
}
