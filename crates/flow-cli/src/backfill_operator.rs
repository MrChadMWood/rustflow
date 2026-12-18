//! Installed owner-operated UTC campaign over content-pinned local day slices.
use crate::{
    partition_registry,
    private_operator_config::{read_private_config, read_private_file, validate_private_database},
};
use flow_core::partition::backfill_campaign::{
    AdmissionPolicy, ApplyOrdering, DailyCampaign, DailyCampaignSpec, LOCAL_APPLY_DEFINITION,
    LOCAL_STAGE_DEFINITION, LOCAL_STAGE_OUTPUT, PredecessorPolicy, RegisteredDaySelection,
    Reprocessing, StageProducer,
};
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{
        ConsumptionScope, ProtectedConsumptionHistory, ProtectedConsumptionReconciliation,
        ReconcileConsumption,
    },
    native_task::{TaskCommands, valid_digest},
    partition::{membership::AxisDefinition, time::utc_value},
    protected_admission::StableKey,
};
use flow_runtime::backfill_target::{LocalTarget, rows};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, SqliteTaskStore,
        backfill_campaign::{
            CampaignApplyTarget, CampaignDayGate, CampaignStageRepair, DayOutcome, StagedDay,
        },
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const INVALID: Error = Error("INVALID_DAILY_BACKFILL_PROFILE");
const NATIVE: Error = Error("DAILY_BACKFILL_NATIVE_UNCONFIRMED");
const SOURCE: Error = Error("DAILY_BACKFILL_SOURCE_UNCONFIRMED");
const LEASE_MS: u32 = 60_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    workspace: PathBuf,
    source: PathBuf,
    target_path: PathBuf,
    destination_identity: String,
    target_scope: ConsumptionScope,
    campaign: Selection,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    version: u8,
    name: String,
    first_day: i64,
    last_day: i64,
    source_snapshot: String,
    reprocessing: Reprocessing,
    ordering: ApplyOrdering,
    admission: AdmissionPolicy,
    #[serde(default)]
    registered_source: Option<RegisteredSource>,
    #[serde(default)]
    predecessor: Option<PredecessorPolicy>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisteredSource {
    registry: PathBuf,
    workspace_id: String,
    space_revision: String,
}

impl RegisteredSource {
    fn admit(&self) -> Result<RegisteredDaySelection, Error> {
        let space = partition_registry::read_space(
            &self.registry,
            &self.workspace_id,
            &self.space_revision,
        )?;
        if space.axes != ["utc_day"] || space.axis_definitions.len() != 1 {
            return Err(INVALID);
        }
        let Some(AxisDefinition::Dynamic {
            membership_revision_id,
        }) = space.axis_definitions.get("utc_day")
        else {
            return Err(INVALID);
        };
        // The native record read already bounded and verified the complete sparse
        // space and its membership closure. Convert only its explicit tuples.
        let days = space
            .members
            .iter()
            .map(|tuple| utc_value(tuple.get("utc_day").ok_or(INVALID)?, &mut |_| Ok(())))
            .collect::<Result<Vec<_>, _>>()?;
        RegisteredDaySelection::from_days(
            self.workspace_id.clone(),
            self.space_revision.clone(),
            membership_revision_id.clone(),
            days,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Proof {
    siblings: Vec<String>,
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [operation, path, operands @ ..] = args else {
        return Err(INVALID);
    };
    let uid = rustix::process::geteuid().as_raw();
    if operation == "init-target" && operands.is_empty() {
        return Ok(json!({"identity": LocalTarget::initialize(Path::new(path), uid)?}));
    }
    let profile: Profile = read_private_config(Path::new(path), uid, 16 * 1024)?;
    let Profile {
        workspace,
        source,
        target_path,
        destination_identity,
        target_scope,
        campaign,
    } = profile;
    if !workspace.is_absolute() || !source.is_absolute() || !target_path.is_absolute() {
        return Err(INVALID);
    }
    let target = CampaignApplyTarget {
        scope: target_scope,
        definition: blob_digest(LOCAL_APPLY_DEFINITION),
        destination_identity,
    };
    let key = DailyCampaign::trigger_for(&campaign.name)?;
    let registered_source = campaign.registered_source.as_ref();
    let mut spec = DailyCampaignSpec {
        version: campaign.version,
        campaign: campaign.name,
        first_day: campaign.first_day,
        last_day: campaign.last_day,
        producer: StageProducer {
            task: "fetch-local-day".into(),
            definition: blob_digest(LOCAL_STAGE_DEFINITION),
            output_contract: blob_digest(LOCAL_STAGE_OUTPUT),
            source_snapshot: campaign.source_snapshot,
        },
        apply_scope: native(target.pin())?,
        reprocessing: campaign.reprocessing,
        ordering: campaign.ordering,
        admission: campaign.admission,
        registered_selection: None,
        predecessor: campaign.predecessor,
    };
    let db = workspace.join("native.sqlite");
    validate_private_database(&db, uid)?;
    if operation == "inspect" {
        let start = match operands {
            [] => 0,
            [index] => member_index(index)?,
            _ => return Err(INVALID),
        };
        let store = native(SqliteTaskStore::open_read_only(&db))?;
        return inspect(&store, &key, start, spec, registered_source);
    }
    let mut store = native(SqliteTaskStore::open(&db))?;
    native(store.require_daily_campaign_writer())?;
    let namespace = store.deployment().namespace.clone();
    if !target.scope.is_in_namespace(&namespace) {
        return Err(INVALID);
    }
    if operation == "provision" && operands.is_empty() {
        spec.registered_selection = registered_source.map(RegisteredSource::admit).transpose()?;
        let campaign = DailyCampaign::prepare(spec)?;
        let mut destination =
            LocalTarget::open(&target_path, uid, &target.destination_identity, true)?;
        destination.bind_scope(&target.scope.digest())?;
        native(store.register_daily_campaign(&campaign, &target))?;
        return Ok(
            json!({"status":"provisioned","trigger":key,"requested":campaign.requested_days()}),
        );
    }
    let (campaign, _) = native(store.inspect_daily_campaign(&key))?;
    verify_retained(spec, registered_source, &campaign)?;
    let key = campaign.trigger();
    match (operation.to_str(), operands) {
        (Some("queue"), []) => {
            let original = native(store.trigger_cursor(key))?;
            let cursor = native(store.queue_daily_campaign_page(key, &original))?;
            Ok(
                json!({"status": if cursor.is_some() { "queued" } else { "exhausted" },
                "queued_through": campaign.requested_prefix(cursor.as_ref().unwrap_or(&original))?}),
            )
        }
        (Some("cancel"), [reason]) => {
            native(store.cancel_daily_campaign(key, reason.to_str().ok_or(INVALID)?))?;
            Ok(json!({"status":"cancelled"}))
        }
        (Some("stage"), [index]) => {
            let index = member_index(index)?;
            if let Some((receipt, value)) = native(store.daily_campaign_stage_result(key, index))? {
                return Ok(staged(&receipt, &value));
            }
            if let Some(receipt) = native(store.daily_campaign_stage_failure(key, index))? {
                return Ok(stage_failure(&receipt));
            }
            let Some(invocation) = native(store.issue_daily_campaign_stage(key, index))? else {
                return Ok(json!({"status":"waiting"}));
            };
            native(store.recover_expired(&invocation.id))?;
            let worker = native(store.register_worker("daily-backfill-fetch"))?;
            let Some(admission) =
                native(store.claim_daily_campaign_stage(&invocation.id, &worker, LEASE_MS))?
            else {
                return Ok(json!({"status":"unsettled","invocation":invocation.id}));
            };
            let fetched = (|| {
                let artifacts = LocalArtifacts::open(&workspace.join("cas"), &namespace)?;
                let value = read_stage(&source, &campaign, index, uid, &artifacts)?;
                Ok((artifacts, value))
            })();
            let (artifacts, value) = match fetched {
                Ok(pair) => pair,
                Err(FetchError::Unavailable(error)) => {
                    native(store.abandon_daily_campaign_fetch(&admission.fence))?;
                    return Err(error);
                }
                Err(FetchError::InvalidPinnedRows) => {
                    let receipt = native(store.reject_daily_campaign_stage_rows(&admission.fence))?;
                    return Ok(stage_failure(&receipt));
                }
            };
            let receipt = native(store.complete_daily_campaign_stage(
                &admission.fence,
                &value,
                &artifacts,
                deadline(),
            ))?;
            Ok(staged(&receipt, &value))
        }
        (Some("hold"), [index]) => {
            let index = member_index(index)?;
            let (receipt, _) =
                native(store.daily_campaign_stage_result(key, index))?.ok_or(NATIVE)?;
            let plan =
                native(store.reopen_daily_campaign_apply(key, index, &receipt.completion.commit))?
                    .ok_or(NATIVE)?;
            native(store.hold_daily_campaign_apply(&plan.invocation.id))?;
            let held =
                native(store.inspect_held_consumption(&plan.invocation.id))?.ok_or(NATIVE)?;
            Ok(
                json!({"status":"held","invocation":plan.invocation.id,"attempt":held.hold.summary.attempt}),
            )
        }
        (Some("repair"), [index, authorization, replacement]) => repair(
            &mut store,
            &campaign,
            &workspace,
            member_index(index)?,
            Path::new(authorization),
            Path::new(replacement),
            uid,
        ),
        (Some("apply" | "recover"), [index]) => apply(
            &mut store,
            &campaign,
            &target,
            &target_path,
            &workspace,
            member_index(index)?,
            uid,
            operation == "recover",
        ),
        _ => Err(INVALID),
    }
}

fn verify_retained(
    mut expected: DailyCampaignSpec,
    registered_source: Option<&RegisteredSource>,
    retained: &DailyCampaign,
) -> Result<(), Error> {
    match (registered_source, &retained.spec().registered_selection) {
        (None, None) => {}
        (Some(source), Some(selection))
            if source.workspace_id == selection.workspace_id
                && source.space_revision == selection.space_revision =>
        {
            expected.registered_selection = Some(selection.clone());
        }
        _ => return Err(INVALID),
    }
    if &expected != retained.spec() {
        return Err(INVALID);
    }
    Ok(())
}

fn inspect(
    store: &SqliteTaskStore,
    key: &str,
    start: i64,
    spec: DailyCampaignSpec,
    registered_source: Option<&RegisteredSource>,
) -> Result<Value, Error> {
    let (retained, position, members, next) =
        native(store.inspect_daily_campaign_members(key, start))?;
    verify_retained(spec, registered_source, &retained)?;
    Ok(
        json!({"status":"retained","trigger":key,"campaign":retained.spec(),"position":position,
        "members":members,"next":next}),
    )
}

#[allow(
    clippy::too_many_arguments,
    reason = "exact local campaign and destination operands"
)]
fn apply(
    store: &mut SqliteTaskStore,
    campaign: &DailyCampaign,
    target: &CampaignApplyTarget,
    target_path: &Path,
    workspace: &Path,
    index: i64,
    uid: u32,
    recover: bool,
) -> Result<Value, Error> {
    let key = campaign.trigger();
    let member = campaign.member(index).ok_or(INVALID)?;
    match native(store.gate_daily_campaign_day(key, index))? {
        CampaignDayGate::Proceed => {}
        CampaignDayGate::WaitForRepair(predecessor) => {
            return Ok(json!({"status":"waiting","predecessor":predecessor}));
        }
        CampaignDayGate::Settled(disposition) => {
            let status = match disposition.outcome {
                DayOutcome::StageFailed => "stage_failed",
                DayOutcome::Skipped => "skipped",
                DayOutcome::FailedBeforeExecution => "failed_before_execution",
            };
            return Ok(json!({"status":status,"disposition":disposition}));
        }
    }
    let Some((stage, value)) = native(store.daily_campaign_stage_result(key, index))? else {
        return Ok(json!({"status":"waiting"}));
    };
    let stage_commit = &stage.completion.commit;
    if native(store.settle_daily_campaign_day(key, index, stage_commit))? {
        if let Some(plan) = native(store.reopen_daily_campaign_apply(key, index, stage_commit))? {
            let [input] = plan.intent.inputs() else {
                return Err(NATIVE);
            };
            let (receipt, confirmation) =
                native(store.read_consumed_input_confirmation(plan.intent.scope(), input))?
                    .ok_or(NATIVE)?;
            return Ok(
                json!({"status":"settled","stage_receipt":stage,"receipt":receipt,"confirmation":confirmation}),
            );
        }
        return Ok(json!({"status":"settled","stage_receipt":stage}));
    }
    let plan = if recover {
        native(store.reopen_daily_campaign_apply(key, index, stage_commit))?
    } else {
        native(store.prepare_daily_campaign_apply(key, index, stage_commit))?
    };
    let Some(plan) = plan else {
        return Ok(json!({"status":"waiting","stage_receipt":stage}));
    };
    if recover {
        let destination = LocalTarget::open(target_path, uid, &target.destination_identity, false)?;
        let Some(confirmation) = destination.read_original(member.day, &plan.intent)? else {
            return Ok(json!({"status":"unconfirmed","invocation":plan.invocation.id}));
        };
        native(store.hold_daily_campaign_apply(&plan.invocation.id))?;
        let held = native(store.inspect_held_consumption(&plan.invocation.id))?.ok_or(NATIVE)?;
        let commit = format!("campaign-resolved:{}", held.hold.summary.attempt);
        let request = ReconcileConsumption {
            authority: store.deployment().clone(),
            held,
            actor: StableKey::new("local-owner")?,
            reason: StableKey::new("original-target-receipt")?,
            commit: StableKey::new(&commit)?,
            confirmation,
        };
        let recovered = native(store.reconcile_consumption(&request, |request| {
            destination
                .read_original(member.day, &plan.intent)
                .ok()
                .flatten()
                .as_ref()
                == Some(&request.confirmation)
        }))?;
        if !native(store.settle_daily_campaign_day(key, index, stage_commit))? {
            return Err(NATIVE);
        }
        return Ok(
            json!({"status":"settled","stage_receipt":stage,"receipt":recovered.receipt,
            "confirmation":request.confirmation}),
        );
    }
    let mut destination = LocalTarget::open(target_path, uid, &target.destination_identity, true)?;
    let StagedDay::Artifact { reference } = value else {
        return Err(NATIVE);
    };
    let artifacts = LocalArtifacts::open(&workspace.join("cas"), &store.deployment().namespace)?;
    let bytes = artifacts.read_verified(
        &reference,
        campaign.spec().admission.max_stage_bytes_per_day,
        deadline(),
    )?;
    let rows = rows(&bytes)?;
    let worker = native(store.register_worker("daily-backfill-apply"))?;
    let Some(fence) = native(store.reserve_daily_campaign_apply(&plan, &worker, LEASE_MS))? else {
        let status = if native(store.inspect_held_consumption(&plan.invocation.id))?.is_some() {
            "held"
        } else {
            "waiting"
        };
        return Ok(json!({"status":status,"invocation":plan.invocation.id}));
    };
    if !native(store.authorize_gated_dispatch(&fence))? {
        return Ok(json!({"status":"unconfirmed","invocation":plan.invocation.id}));
    }
    let confirmation = destination.apply(member.day, &plan.intent, &rows)?;
    let receipt = native(
        store.confirm_daily_campaign_apply(&fence, &confirmation, |expected| {
            destination
                .read_original(member.day, &plan.intent)
                .ok()
                .flatten()
                .as_ref()
                == Some(expected)
        }),
    )?;
    if !native(store.settle_daily_campaign_day(key, index, stage_commit))? {
        return Err(NATIVE);
    }
    Ok(
        json!({"status":"settled","stage_receipt":stage,"receipt":receipt,"confirmation":confirmation}),
    )
}

/// Owner repair of one definitively failed day from authorized replacement
/// bytes. The failed stage stays retained; ordered apply then resumes at the
/// first unsettled day. An exact replay needs only the authorization.
fn repair(
    store: &mut SqliteTaskStore,
    campaign: &DailyCampaign,
    workspace: &Path,
    index: i64,
    authorization: &Path,
    replacement: &Path,
    uid: u32,
) -> Result<Value, Error> {
    let key = campaign.trigger();
    campaign.member(index).ok_or(INVALID)?;
    let authorization: CampaignStageRepair = read_private_config(authorization, uid, 4096)?;
    let repaired = |store: &SqliteTaskStore| -> Result<Option<Value>, Error> {
        let Some((failed, retained, Some(_))) =
            native(store.daily_campaign_stage_repair(key, index))?
        else {
            return Ok(None);
        };
        if retained != authorization {
            return Err(NATIVE);
        }
        let (receipt, value) =
            native(store.daily_campaign_stage_result(key, index))?.ok_or(NATIVE)?;
        Ok(Some(json!({"status":"repaired","failed_receipt":failed,
            "authorization":retained,"stage":staged(&receipt, &value)})))
    };
    if let Some(replay) = repaired(store)? {
        return Ok(replay);
    }
    let limit = campaign.spec().admission.max_stage_bytes_per_day;
    let bytes = read_private_file(replacement, uid, limit)?;
    // Refuse a crossed or invalid replacement before any native write.
    if blob_digest(&bytes) != authorization.replacement {
        return Err(INVALID);
    }
    let empty = rows(&bytes).map_err(|_| INVALID)?.is_empty();
    let Some(invocation) =
        native(store.issue_daily_campaign_stage_repair(key, index, &authorization))?
    else {
        return Ok(json!({"status":"waiting"}));
    };
    native(store.recover_expired(&invocation.id))?;
    let worker = native(store.register_worker("daily-backfill-repair"))?;
    let Some(admission) =
        native(store.claim_daily_campaign_stage(&invocation.id, &worker, LEASE_MS))?
    else {
        if let Some(replay) = repaired(store)? {
            return Ok(replay);
        }
        return Ok(json!({"status":"unsettled","invocation":invocation.id}));
    };
    let namespace = store.deployment().namespace.clone();
    let installed = (|| {
        let artifacts = LocalArtifacts::open(&workspace.join("cas"), &namespace)?;
        let value = if empty {
            StagedDay::CompletedEmpty
        } else {
            StagedDay::Artifact {
                reference: artifacts.install(bytes.as_slice(), limit, deadline())?,
            }
        };
        Ok::<_, Error>((artifacts, value))
    })();
    let (artifacts, value) = match installed {
        Ok(pair) => pair,
        Err(error) => {
            native(store.abandon_daily_campaign_fetch(&admission.fence))?;
            return Err(error);
        }
    };
    native(store.complete_daily_campaign_stage(&admission.fence, &value, &artifacts, deadline()))?;
    repaired(store)?.ok_or(NATIVE)
}

enum FetchError {
    Unavailable(Error),
    InvalidPinnedRows,
}

impl From<Error> for FetchError {
    fn from(error: Error) -> Self {
        Self::Unavailable(error)
    }
}

fn read_stage(
    source: &Path,
    campaign: &DailyCampaign,
    index: i64,
    uid: u32,
    artifacts: &LocalArtifacts,
) -> Result<StagedDay, FetchError> {
    let member = campaign.member(index).ok_or(INVALID)?;
    let bits = (campaign.requested_days() as u64)
        .next_power_of_two()
        .trailing_zeros() as usize;
    let proof: Proof = read_private_config(&source.join(format!("{index}.proof.json")), uid, 4096)?;
    if proof.siblings.len() != bits || !proof.siblings.iter().all(|item| valid_digest(item)) {
        return Err(SOURCE.into());
    }
    let limit = campaign.spec().admission.max_stage_bytes_per_day;
    let bytes = read_private_file(&source.join(format!("{index}.json")), uid, limit)?;
    let mut node = blob_digest(
        format!(
            "rustflow/utc-snapshot-leaf/v1\0{}\0{}",
            member.day,
            blob_digest(&bytes)
        )
        .as_bytes(),
    );
    for (bit, sibling) in proof.siblings.iter().enumerate() {
        let (left, right) = if (index >> bit) & 1 == 0 {
            (&node, sibling)
        } else {
            (sibling, &node)
        };
        node = blob_digest(format!("rustflow/utc-snapshot-node/v1\0{left}\0{right}").as_bytes());
    }
    if node != campaign.spec().producer.source_snapshot {
        return Err(SOURCE.into());
    }
    if rows(&bytes)
        .map_err(|_| FetchError::InvalidPinnedRows)?
        .is_empty()
    {
        return Ok(StagedDay::CompletedEmpty);
    }
    Ok(StagedDay::Artifact {
        reference: artifacts.install(bytes.as_slice(), limit, deadline())?,
    })
}

fn stage_failure(receipt: &flow_model::native_task::Receipt) -> Value {
    json!({"status":"failed","reason":"invalid_pinned_rows","receipt":receipt})
}

fn staged(receipt: &flow_model::native_task::Receipt, value: &StagedDay) -> Value {
    match value {
        StagedDay::Artifact { reference } => json!({"status":"staged","receipt":receipt,
            "artifact":{"digest":reference.blob_digest(),"bytes":reference.byte_count()}}),
        StagedDay::CompletedEmpty => json!({"status":"completed_empty","receipt":receipt}),
    }
}

fn native<T>(result: Result<T, CommandError>) -> Result<T, Error> {
    result.map_err(|_| NATIVE)
}

fn member_index(value: &OsString) -> Result<i64, Error> {
    value
        .to_str()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value >= 0)
        .ok_or(INVALID)
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}
