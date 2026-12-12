//! One genesis-authorized source-prefix testimony. Not an execution or acceptance gate.
use super::*;
use flow_model::{asset, release::AssetCoordinate};
use serde::Deserialize;

const RULE: &str = "PINNED_SOURCE_PREFIX_V1";
const MARKER: &str = "SOURCE_PREFIX_COMPLETE_V1";
pub(crate) const MAX_UNIX_SECOND: u64 = 253_402_300_799;

pub(super) fn verify_initialization(
    c: &Connection,
    p: &OperationalProfile,
    header: &Value,
) -> Result<(), Error> {
    if !c.is_autocommit() {
        return verify_initialization_in_read(c, p, header);
    }
    // Snapshot opening already supplies a transaction; other callers need a
    // read transaction for the length, body and fact stamp to share a cut.
    let tx = c.unchecked_transaction().map_err(db_error)?;
    verify_initialization_in_read(&tx, p, header)?;
    tx.commit().map_err(db_error)
}

fn verify_initialization_in_read(
    c: &Connection,
    p: &OperationalProfile,
    header: &Value,
) -> Result<(), Error> {
    let workspace = header["workspace_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let limits = crate::storage_format::limits();
    let (raw, generation, incarnation) = file_outputs::read_bounded_fact_bytes(
        c,
        p,
        1,
        "WORKSPACE_INITIALIZED",
        workspace,
        limits.bytes,
    )?;
    read_operation::step(c, raw.len().checked_mul(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
    read_operation::native_phase(c, || {
        let initialization = json::parse(&raw, limits)?;
        if identity::canonical(&initialization, limits)? != raw {
            return Err(Error("CORRUPT_STORE"));
        }
        join_initialization(header, &initialization, generation, &incarnation)
    })
}

fn join_initialization(
    header: &Value,
    body: &Value,
    generation: i64,
    fact_incarnation: &str,
) -> Result<(), Error> {
    if generation != 1
        || header["incarnation"] != fact_incarnation
        || [
            "workspace_id",
            "incarnation",
            "record_contracts",
            "record_contracts_digest",
            "ddl_source_digest",
        ]
        .iter()
        .any(|key| header[*key] != body[*key])
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn instant(n: &Value) -> Option<u64> {
    n.as_u64().filter(|&n| n <= MAX_UNIX_SECOND)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Grant {
    rule: String,
    coordinate: AssetCoordinate,
    producer_binding_id: String,
    output: asset::OutputUnit,
    source_intent: String,
    code_snapshot_id: String,
    source_snapshot_id: String,
    required_complete_before: u64,
    expires_at: u64,
}

impl Grant {
    pub(crate) fn parse(input: &Value) -> Result<Self, Error> {
        // Leave space within the existing 4096-byte initialization fact for
        // the base manifest, identity and the fenced bootstrap envelope.
        let mut limits = crate::storage_format::limits();
        limits.bytes = 1536;
        identity::canonical(input, limits)?;
        let grant = Self::deserialize(input).map_err(|_| Error("INVALID_FRESHNESS_GRANT"))?;
        grant.coordinate.validate(limits)?;
        valid_intent(&grant.source_intent)?;
        asset::content_ref(&grant.producer_binding_id, "producer_binding")?;
        asset::content_ref(&grant.code_snapshot_id, "source_snapshot")?;
        for part in grant.output.task_path.split('/') {
            asset::identifier(part, limits)?;
        }
        asset::identifier(&grant.output.output_name, limits)?;
        if grant.rule != RULE
            || grant.coordinate.partition.is_none()
            || !valid_snapshot(&grant.source_snapshot_id)
            || grant.required_complete_before >= grant.expires_at
            || grant.expires_at > MAX_UNIX_SECOND
        {
            return Err(Error("INVALID_FRESHNESS_GRANT"));
        }
        Ok(grant)
    }
}

fn valid_snapshot(id: &str) -> bool {
    id.len() == 71
        && id.strip_prefix("sha256:").is_some_and(|s| {
            s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

// Ordinary Python returns a JSON envelope. Inspect only its bounded marker,
// never scan rows or decode a second unbounded representation of the data.
#[derive(Debug, PartialEq)]
pub(crate) struct Claim<'a> {
    pub(crate) snapshot: &'a str,
    pub(crate) coordinate: &'a str,
    pub(crate) observed_at: u64,
    pub(crate) complete_before: u64,
}

fn claim(value: &Value) -> Result<Option<Claim<'_>>, &'static str> {
    let bad = "INVALID_SOURCE_MARKER";
    let entries = &value["entries"];
    let Some(marker) = entries.get("event_time_completeness") else {
        return Ok(None);
    };
    if value["tag"] != "map"
        || entries.as_object().is_none_or(|map| map.len() != 2)
        || entries["rows"]["tag"] != "list"
        || marker["tag"] != "map"
    {
        return Err(bad);
    }
    let fields = &marker["entries"];
    if fields.as_object().is_none_or(|map| map.len() != 5) {
        return Err(bad);
    }
    let text = |key: &str| {
        let field = &fields[key];
        (field["tag"] == "text")
            .then(|| field["value"].as_str())
            .flatten()
            .ok_or(bad)
    };
    let seconds = |key: &str| {
        let field = &fields[key];
        let s = field["decimal"].as_str().ok_or(bad)?;
        if field["tag"] != "int" || s.len() > 12 {
            return Err(bad);
        }
        s.parse::<u64>()
            .ok()
            .filter(|&n| n <= MAX_UNIX_SECOND)
            .ok_or(bad)
    };
    if text("kind")? != MARKER {
        return Err(bad);
    }
    let claim = Claim {
        snapshot: text("source_snapshot_id")?,
        coordinate: text("coordinate_id")?,
        observed_at: seconds("observed_at")?,
        complete_before: seconds("complete_before")?,
    };
    if !valid_snapshot(claim.snapshot) || claim.complete_before > claim.observed_at {
        return Err(bad);
    }
    Ok(Some(claim))
}

fn committed(value: &Value) -> Result<i64, Error> {
    value["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("CORRUPT_STORE"))
}

pub(crate) fn unknown(reason: &str) -> Value {
    object!({"status":"UNKNOWN","reason":reason})
}

// Shared fixed-horizon rule; callers must bind the claim and policy to the
// accepted subject before evaluating. Not an interpretation of store clocks.
pub(crate) fn assess_prefix(
    claim: &Claim<'_>,
    required_complete_before: u64,
    expires_at: u64,
    evaluated_at: u64,
) -> Result<(&'static str, bool), &'static str> {
    if evaluated_at < claim.observed_at || claim.observed_at >= expires_at {
        return Err("OBSERVATION_OUTSIDE_EVALUATION_WINDOW");
    }
    let reaches_horizon = claim.complete_before >= required_complete_before;
    let status = if evaluated_at >= expires_at {
        "EXPIRED"
    } else if reaches_horizon {
        "FRESH"
    } else {
        "SHORT"
    };
    Ok((status, reaches_horizon))
}

impl Snapshot<'_> {
    /// Called only after full authentication of the chosen acceptance and exact
    /// coverage membership, in the same native read operation and at its cut.
    pub(super) fn assess_freshness(
        &self,
        owner: &OwnerStamp,
        at: i64,
        member: Option<&flow_model::release::PublishedBinding>,
        evaluated_at: u64,
    ) -> Result<Value, Error> {
        let c = &self.connection;
        let p = self.profile;
        read_operation::step(c, 2048)?; // fixed reply/decision fields, not the Result tree
        read_operation::native_owned_memory(c, 8192)?;
        if self.restored {
            return Err(Error("INACTIVE_RESTORE"));
        }
        let Some(member) = member else {
            return Ok(unknown("NO_ACCEPTED_MEMBER"));
        };
        let manifest = &self.header["record_contracts"];
        let Some(grant) = manifest.get("event_time_freshness_grant") else {
            return Ok(unknown("NO_OPERATOR_GRANT"));
        };
        // Snapshot opening authenticated these exact manifest bytes against the
        // sequence-1 initialization fact in this incarnation. No later grant,
        // lookup argument or task metadata can modify them.
        read_operation::copy_value(c, p, grant, 0)?;
        let grant = Grant::parse(grant)?;
        if member.coordinate != grant.coordinate {
            return Ok(unknown("NO_GRANT_FOR_COORDINATE"));
        }
        // The parent completeness path already authenticated this materialization's
        // closure, including producer binding, Definition, environment and attempt.
        let record = context_records::read_asset_view(
            c,
            p,
            owner,
            at,
            &member.materialization_id,
            "materialization",
        )?;
        let materialization = record.asset_payload()?;
        let asset::AssetPayload::Materialization(materialized) = materialization.as_ref() else {
            return Err(Error("CORRUPT_STORE"));
        };
        if materialized.producer_binding_id != grant.producer_binding_id {
            return Ok(unknown("PRODUCER_NOT_GRANTED"));
        }
        let record = context_records::read_asset_view(
            c,
            p,
            owner,
            at,
            &member.asset_binding_id,
            "asset_binding",
        )?;
        // Asset bindings are validated by the context reader but do not carry
        // a cached domain object. Borrow the exact validated named slot.
        let target = &record["payload"]["target"];
        if target["kind"] != "PRODUCED" {
            return Err(Error("CORRUPT_STORE"));
        }
        let output = &target["output"];
        let task_path = output["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let output_name = output["output_name"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if task_path != grant.output.task_path || output_name != grant.output.output_name {
            return Ok(unknown("OUTPUT_NOT_GRANTED"));
        }
        let completion = task_completions::read(c, p, &materialized.producer_command_id)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let cut = committed(&completion)?;
        let admission_cut = completion["admission_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|&s| s < cut)
            .ok_or(Error("CORRUPT_STORE"))?;
        let arguments = &completion["command"]["arguments"];
        let slot = &completion["outputs"][output_name];
        if completion["attempt_id"] != materialized.producer_attempt_id
            || cut > at
            || arguments["task_path"] != task_path
            || slot["presence"] != "PRESENT"
            || slot["result"]["record_id"] != member.result_id
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let Some(start) = source_commands::initial(c, p, &grant.source_intent)? else {
            return Ok(unknown("INVOCATION_NOT_GRANTED"));
        };
        let production_start = committed(&start)?;
        if start["command"]["operation"] != "run_source"
            || !(1 < production_start && production_start < admission_cut)
            || start["children"]["workflow"] != arguments["workflow_id"]
            || start["children"]["construction"] != arguments["construction_id"]
        {
            return Ok(unknown("INVOCATION_NOT_GRANTED"));
        }
        if start["source_id"] != grant.code_snapshot_id
            || start["environment_id"] != materialized.environment_id
        {
            return Ok(unknown("SOURCE_OR_ENVIRONMENT_NOT_GRANTED"));
        }
        if !self.prepared_producer(owner, admission_cut, &completion, &grant.code_snapshot_id)? {
            return Ok(unknown("NOT_PREPARED_PYTHON_PRODUCER"));
        }

        let result = &slot["result"]["payload"];
        if result["codec"] != "json" || result["codec_version"] != "1" {
            return Err(Error("UNSUPPORTED_PUBLICATION_CODEC"));
        }
        let claim = match claim(&result["value"]) {
            Ok(Some(claim)) => claim,
            Ok(None) => return Ok(unknown("NO_SOURCE_MARKER")),
            Err(reason) => return Ok(unknown(reason)),
        };
        let coordinate = grant.coordinate.id(crate::storage_format::limits())?;
        if claim.snapshot != grant.source_snapshot_id || claim.coordinate != coordinate {
            return Ok(unknown("SOURCE_OR_MARKER_COORDINATE_NOT_GRANTED"));
        }
        let (status, reaches_horizon) = match assess_prefix(
            &claim,
            grant.required_complete_before,
            grant.expires_at,
            evaluated_at,
        ) {
            Ok(decision) => decision,
            Err(reason) => return Ok(unknown(reason)),
        };
        Ok(
            object!({"status":status,"authority":"OPERATOR_GRANTED_PRODUCER_TESTIMONY",
            "producer_binding_id":materialized.producer_binding_id,
            "producer_command_id":materialized.producer_command_id,"producer_attempt_id":materialized.producer_attempt_id,
            "source_intent":grant.source_intent,"source_snapshot_id":claim.snapshot,"coordinate_id":coordinate,
            "grant_effective_cut":"1","source_intended_cut":production_start.to_string(),
            "observation_inclusive":claim.observed_at,"observation_lag_seconds":evaluated_at - claim.observed_at,
            "complete_before_exclusive":claim.complete_before,
            "required_complete_before_exclusive":grant.required_complete_before,"expires_at_exclusive":grant.expires_at,
            "reaches_horizon":reaches_horizon}),
        )
    }

    fn prepared_producer(
        &self,
        owner: &OwnerStamp,
        at: i64,
        completion: &Value,
        capture_id: &str,
    ) -> Result<bool, Error> {
        let c = &self.connection;
        let p = self.profile;
        let command = completion["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let admission = runtime_admissions::load(c, p, command)?.ok_or(Error("CORRUPT_STORE"))?;
        let context = &admission["context"];
        if committed(&admission)? != at || context["source_id"] != capture_id {
            return Err(Error("CORRUPT_STORE"));
        }
        // This is the producer's authenticated selected context, rederived from
        // its native construction and Definition, not project/caller metadata.
        if context.get("driver_authorization") != Some(&Value::Null)
            || context["callable"]["module"].as_str().is_none()
            || context["callable"]["qualname"].as_str().is_none()
        {
            return Ok(false);
        }
        let source = context_records::read(
            c,
            p,
            owner,
            at,
            capture_id,
            context_records::Kind::SourceSnapshot,
        )?;
        let source_payload = &source["payload"];
        if source_payload["language"] != "python"
            || source_payload["original_digest"] != context["source_digest"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let size = source_payload["byte_count"]
            .as_str()
            .and_then(|s| s.parse::<usize>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if size > source_capture_budget(p)? {
            return Err(read_operation::resource_limit(c));
        }
        // Bound read growth by the authenticated length, not the source quota.
        // Capture authentication (hash, UTF-8, record) and prepared parsing
        // (JSON, hex buffers, maps, hashing) use the same inherited operation.
        read_operation::step(c, size.checked_mul(32).ok_or(Error("RESOURCE_LIMIT"))?)?;
        read_operation::native_owned_memory(
            c,
            size.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        read_operation::copy_value(c, p, &source, 0)?;
        let prepared = read_operation::native_phase(c, || {
            let capture = source_capture::read_bytes(&self._root, source.into_owned(c)?, p, size)?;
            let text =
                std::str::from_utf8(capture.bytes()).map_err(|_| Error("CORRUPT_SOURCE_BYTES"))?;
            Ok(flow_model::prepared_project::parse(text, p.limits)?.is_some())
        })?;
        if prepared && context["sdk_bundle_digest"].as_str().is_none() {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(prepared)
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "freshness/native_point.rs"]
mod native_point;
#[cfg(all(test, target_os = "linux"))]
pub(crate) use native_point::source_binding::closure::{
    Attachment, MAX_ATTACHMENT_BYTES, Prepared,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_format;

    #[test]
    fn freshness_bootstrap_admits_size_before_fetch() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let workspace = "workspace:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let incarnation = "incarnation:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let header = object!({"workspace_id":workspace,"incarnation":incarnation,
            "record_contracts":{},"record_contracts_digest":identity::blob_digest(b"manifest"),
            "ddl_source_digest":identity::blob_digest(b"catalogue")});
        let mut body = header.clone();
        body["padding"] = "".into();
        let base = canonical(&body, &profile).unwrap().len();
        let max = storage_format::limits().bytes;
        assert_eq!(max, 4096);
        assert!(profile.limits.bytes > max);
        for (size, result, fetches) in [
            (0, Err(Error("RESOURCE_LIMIT")), 0),
            (max, Ok(()), 1),
            (max + 1, Err(Error("RESOURCE_LIMIT")), 0),
        ] {
            // Isolated SQL length fixtures, not created or modified workspaces.
            let c = Connection::open_in_memory().unwrap();
            c.execute_batch("CREATE TABLE facts(sequence INTEGER PRIMARY KEY, kind TEXT, entity_id TEXT, canonical_body BLOB, body_digest TEXT, owner_generation INTEGER, incarnation TEXT);
                CREATE TABLE workspace_header(singleton INTEGER PRIMARY KEY, incarnation TEXT, generation INTEGER);").unwrap();
            c.execute("INSERT INTO workspace_header VALUES(1,?1,1)", [incarnation])
                .unwrap();
            let raw = if size == 0 {
                Vec::new()
            } else {
                body["padding"] = "a".repeat(size - base).into();
                canonical(&body, &profile).unwrap()
            };
            assert_eq!(raw.len(), size);
            c.execute(
                "INSERT INTO facts VALUES(1,'WORKSPACE_INITIALIZED',?1,?2,?3,1,?4)",
                params![workspace, raw, identity::blob_digest(&raw), incarnation],
            )
            .unwrap();
            file_outputs::take_fact_fetch_count();
            let op =
                read_operation::Operation::begin(&c, &profile, std::time::Instant::now()).unwrap();
            assert_eq!(
                op.finish(&c, verify_initialization(&c, &profile, &header)),
                result
            );
            assert_eq!(
                file_outputs::take_fact_fetch_count(),
                fetches,
                "size {size}"
            );
            assert!(c.is_autocommit());
        }
    }

    #[test]
    #[ignore = "requires the owned successful public freshness workspace and exact request"]
    fn freshness_inherits_remaining_native_read_work() {
        let workspace = std::env::var_os("FLOW_FRESHNESS_BUDGET_WORKSPACE").unwrap();
        let request = std::env::var_os("FLOW_FRESHNESS_BUDGET_REQUEST").unwrap();
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let request = json::parse(&std::fs::read(request).unwrap(), p.limits).unwrap();
        let path = Path::new(&workspace);
        let read = |allowed: Option<usize>| {
            let snapshot = Snapshot::open(path, &p).unwrap();
            let c = &snapshot.connection;
            let operation = snapshot.read_operation().unwrap();
            let before = read_operation::remaining_work(c);
            if let Some(n) = allowed {
                read_operation::step(c, before - n).unwrap();
            }
            let assessed = snapshot.partition_freshness(&request);
            let charged = before - read_operation::remaining_work(c);
            (operation.finish(c, assessed), charged)
        };
        let (assessment, cost) = read(None);
        let assessment = assessment.unwrap();
        assert_eq!(assessment["freshness"]["status"], "FRESH");
        assert_eq!(read(Some(cost)).0, Ok(assessment));
        assert_eq!(read(Some(cost - 1)).0, Err(Error("RESOURCE_LIMIT")));
        println!("freshness exact native work={cost}; one fewer unit refused");
    }

    #[test]
    fn freshness_genesis_rejects_typed_body_or_stamp_mismatch() {
        // Detached data for the owning join only: no durable history is edited.
        let header = object!({"workspace_id":format!("workspace:r128:{:032x}",1),
            "incarnation":format!("incarnation:r128:{:032x}",2),
            "record_contracts":{},"record_contracts_digest":identity::blob_digest(b"manifest"),
            "ddl_source_digest":identity::blob_digest(b"catalogue")});
        let incarnation = header["incarnation"].as_str().unwrap();
        assert_eq!(
            join_initialization(&header, &header, 1, incarnation),
            Ok(())
        );
        for (field, other) in [
            (
                "workspace_id",
                "workspace:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            ),
            (
                "incarnation",
                "incarnation:r128:cccccccccccccccccccccccccccccccc",
            ),
        ] {
            let mut body = header.clone();
            body[field] = other.into();
            assert_eq!(
                join_initialization(&header, &body, 1, incarnation),
                Err(Error("CORRUPT_STORE"))
            );
        }
        assert_eq!(
            join_initialization(&header, &header, 2, incarnation),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(
            join_initialization(
                &header,
                &header,
                1,
                "incarnation:r128:cccccccccccccccccccccccccccccccc"
            ),
            Err(Error("CORRUPT_STORE"))
        );
    }

    #[test]
    fn freshness_manifest_is_standalone_at_semantic_decode() {
        fn id(domain: &str) -> String {
            format!("{domain}:sha256:{:064x}", 1)
        }
        let base = storage_format::manifest().unwrap();
        let mut selected = base.clone();
        selected["required_contracts"][storage_format::EVENT_TIME_FRESHNESS] = 1.into();
        selected["event_time_freshness_grant"] = object!({"rule":RULE,
            "coordinate":{"asset_key_id":id("asset_key"),"scope":{"name":["local"],"account_scope":"local","resource_scope":"local"},
              "partition":{"space_revision_id":id("partition_space"),"values":{"tenant":{"tag":"text","value":"a"}}}},
            "producer_binding_id":id("producer_binding"),"output":{"task_path":"produce","output_name":"result"},
            "source_intent":format!("command:r128:{:032x}",1),"code_snapshot_id":id("source_snapshot"),
            "source_snapshot_id":identity::blob_digest(b"snapshot"),"required_complete_before":100,"expires_at":120});
        assert!(storage_format::digest(&selected).is_ok());
        for extras in [
            vec![
                (storage_format::SAVED_WORKFLOW_PLANS, 1),
                (storage_format::RETENTION_DELETION, 1),
            ],
            vec![(storage_format::PREPARED_MODULE_IDENTITY, 1)],
            vec![
                (storage_format::PREPARED_MODULE_IDENTITY, 1),
                (flow_model::prepared_identity::LAYOUT_CAPABILITY, 1),
            ],
            vec![(
                flow_model::observation::CAPABILITY,
                flow_model::observation::CAPABILITY_VERSION,
            )],
            vec![
                (
                    flow_model::observation::CAPABILITY,
                    flow_model::observation::CAPABILITY_VERSION,
                ),
                (
                    flow_model::observation::indexed::CAPABILITY,
                    flow_model::observation::indexed::CAPABILITY_VERSION,
                ),
                (storage_format::RETENTION_DELETION, 1),
            ],
            vec![(storage_format::MONTHLY_CALENDAR_WINDOWS, 1)],
            vec![(storage_format::OUTPUT_SCHEMA_CHECKS, 1)],
        ] {
            let mut other = base.clone();
            let mut joint = selected.clone();
            for (name, version) in extras {
                other["required_contracts"][name] = object!(version);
                joint["required_contracts"][name] = object!(version);
            }
            assert!(storage_format::digest(&other).is_ok());
            assert_eq!(
                storage_format::digest(&joint),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
        }
        let mut malformed = selected.clone();
        malformed["required_contracts"][storage_format::EVENT_TIME_FRESHNESS] = 2.into();
        assert_eq!(
            storage_format::digest(&malformed),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        malformed = selected.clone();
        malformed
            .as_object_mut()
            .unwrap()
            .remove("event_time_freshness_grant");
        assert!(storage_format::digest(&malformed).is_err());
        malformed = base.clone();
        malformed["event_time_freshness_grant"] = selected["event_time_freshness_grant"].clone();
        assert!(storage_format::digest(&malformed).is_err());
        assert_eq!(storage_format::manifest().unwrap(), base);
    }
}
