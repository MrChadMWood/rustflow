//! Exact origin for the admitted singleton scalar builder entry.
use super::{
    local_preview::{NAMESPACE, RUN, output_contract},
    *,
};
use crate::RegisteredPortOrigin;
use flow_model::{Error, identity::blob_digest};
use serde::Serialize;

const FORMAT: &str = "rustflow/native-executable-origin/v1";
const MAX_PIN_BYTES: usize = 8192;
const MAX_SOURCE_BYTES: usize = 64 * 1024;

/// An opaque, checked submission/read expectation, not a worker token. It
/// can only be built from a store-verified registered port origin and the
/// exact preimage of a supported builder invocation.
#[derive(Debug, PartialEq, Eq)]
pub struct ExecutableOriginPin {
    invocation: Invocation,
    canonical: Vec<u8>,
    #[cfg(target_os = "linux")]
    worker: ExecutableWorkerPin,
}

/// The execution-relevant projection of the exact canonical origin. This is
/// metadata for the trusted parent/child exchange, not a dispatch token.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq, Serialize)]
#[doc(hidden)]
pub struct ExecutableWorkerPin {
    source_digest: String,
    module: String,
    qualname: String,
    python: (u8, u8),
}

/// Private in-memory binding to the normal SQLite attempt. Not a public
/// dispatch token and not evidence that the worker checked its executable.
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub struct LocalExecutableAttempt<'a> {
    pin: &'a ExecutableOriginPin,
    admission: Admission,
}

#[cfg(target_os = "linux")]
impl LocalExecutableAttempt<'_> {
    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    pub(super) fn check(&self, conn: &Connection, fence: &Fence) -> Result<()> {
        if fence != &self.admission.fence || !matches_pin(conn, self.pin)? {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Evidence<'a> {
    namespace: &'a str,
    invocation: &'a Invocation,
    workspace: &'a str,
    registry_sequence: i64,
    admission: &'a str,
    plan: &'a str,
    definition: &'a str,
    port_name: &'a str,
    binding: &'a str,
    coordinate: &'a str,
    asset: &'a str,
    source: &'a str,
    callable: (&'a str, &'a str),
    environment: &'a str,
    portable_python: (u8, u8),
}

impl ExecutableOriginPin {
    /// `invocation` is the actual builder entry, not an independently chosen
    /// ID or digest. V1 supports only a one-task scalar plan with no inputs,
    /// control edges, artifacts, or execution overrides.
    pub fn validate_local_scalar(
        origin: &RegisteredPortOrigin,
        source: &str,
        invocation: &Invocation,
    ) -> std::result::Result<Self, Error> {
        let task = origin.port().owner().task_path();
        if source.is_empty()
            || source.len() > MAX_SOURCE_BYTES
            || source.contains('\0')
            || task.len() > 64
            || !task
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            || !task.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(Error("PORT_EXECUTABLE_PLAN_UNSUPPORTED"));
        }
        origin.verify_source_and_callable(source.as_bytes(), "rustflow_captured", task)?;
        let portable_python = origin
            .portable_python()
            .ok_or(Error("PORT_EXECUTABLE_ENVIRONMENT_UNSUPPORTED"))?;
        if &singleton_invocation(origin, source)? != invocation {
            return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
        }
        let slot = origin.slot();
        let canonical = serde_json::to_vec(&(
            FORMAT,
            Evidence {
                namespace: NAMESPACE,
                invocation,
                workspace: origin.workspace(),
                registry_sequence: origin.registry_sequence(),
                admission: origin.admission_digest(),
                plan: origin.admitted_plan_id(),
                definition: origin.port().owner().definition_id(),
                port_name: origin.port().name(),
                binding: &slot.binding,
                coordinate: &slot.coordinate,
                asset: &slot.asset,
                source: origin.source_digest(),
                callable: origin.callable(),
                environment: origin.environment_id(),
                portable_python,
            },
        ))
        .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
        if canonical.len() > MAX_PIN_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        #[cfg(target_os = "linux")]
        let worker = {
            let (module, qualname) = origin.callable();
            ExecutableWorkerPin {
                source_digest: origin.source_digest().into(),
                module: module.into(),
                qualname: qualname.into(),
                python: portable_python,
            }
        };
        Ok(Self {
            invocation: invocation.clone(),
            canonical,
            #[cfg(target_os = "linux")]
            worker,
        })
    }

    pub fn invocation(&self) -> &Invocation {
        &self.invocation
    }
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }
}

// Exact serialization order of the singleton subset of the builder's v1
// Plan/Task serializers. No parser for other plan shapes and no opaque plan
// digest supplied by the caller. Builder changes must preserve this preimage
// or introduce a new contract.
fn singleton_invocation(
    origin: &RegisteredPortOrigin,
    source: &str,
) -> std::result::Result<Invocation, Error> {
    #[derive(Serialize)]
    struct Plan<'a> {
        version: u8,
        source: &'a str,
        tasks: [Task<'a>; 1],
    }
    #[derive(Serialize)]
    struct Task<'a> {
        name: &'a str,
        inputs: std::collections::BTreeMap<&'a str, &'a str>,
    }
    let task = origin.port().owner().task_path();
    let mut bytes = b"rustflow/local-preview/plan/v1\0".to_vec();
    serde_json::to_writer(
        &mut bytes,
        &Plan {
            version: 1,
            source,
            tasks: [Task {
                name: task,
                inputs: Default::default(),
            }],
        },
    )
    .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    let ordinary = blob_digest(&bytes);
    let revision = blob_digest(
        format!(
            "rustflow/admitted-local-scalar/v1\0{ordinary}\0{}\0{}",
            origin.workspace(),
            origin.admission_digest()
        )
        .as_bytes(),
    );
    Ok(Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision,
        inputs: blob_digest(b"rustflow/local-preview/bindings/v1\0{}"),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    })
}

pub(super) fn guarded(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn
        .query_row(
            "SELECT origin_required OR executable_origin IS NOT NULL FROM invocation
        WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

pub(super) fn present(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row("SELECT EXISTS (SELECT 1 FROM invocation WHERE origin_required OR executable_origin IS NOT NULL)", [], |r| r.get(0))?)
}

impl SqliteTaskStore {
    /// Submit a single native plan and its pin atomically. An
    /// existing unpinned invocation cannot be upgraded, even with equal fields.
    pub fn submit_local_executable_origin(
        &mut self,
        expected: &Deployment,
        pin: &ExecutableOriginPin,
    ) -> Result<()> {
        let invocation = pin.invocation();
        let submit = Self::prepare_bound_submission(invocation, None, &[], None, None, None)?;
        self.write(|tx, current| {
            require_deployment(current, expected)?;
            if matches_pin(tx, pin)? {
                return Ok(());
            }
            submit(tx, current)?;
            let id = &invocation.id;
            if tx.execute(
                "UPDATE invocation SET origin_required = 1, executable_origin = ?4
                WHERE (run,revision,task) = (?1,?2,?3) AND epoch = 0 AND state = 'ready'
                    AND origin_required = 0 AND executable_origin IS NULL",
                params![id.run, id.revision, id.task, pin.canonical_bytes()],
            )? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(())
        })
    }

    /// One native read snapshot, comparing trusted expectation with both the
    /// declaration and exact canonical provenance. False means no invocation.
    /// An existing row without the pin, or with different pins, is an error.
    pub fn verify_local_executable_origin(
        &self,
        expected: &Deployment,
        pin: &ExecutableOriginPin,
    ) -> Result<bool> {
        require_deployment(&self.deployment, expected)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, expected)?;
        let matched = matches_pin(&tx, pin)?;
        tx.commit()?;
        Ok(matched)
    }

    /// Join the exact pin to the normal first attempt under the SQLite writer
    /// transaction. This route is not part of ordinary discovery or dispatch.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn claim_local_executable_origin<'a>(
        &mut self,
        expected: &Deployment,
        pin: &'a ExecutableOriginPin,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalExecutableAttempt<'a>>> {
        require_deployment(&self.deployment, expected)?;
        self.claim_inner(
            &pin.invocation.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::LocalExecutable(pin),
        )
        .map(|admission| admission.map(|admission| LocalExecutableAttempt { pin, admission }))
    }

    /// Recheck the pin and the current native fence in one read snapshot, then
    /// return its exact worker projection. No source is retained or loaded.
    /// The snapshot ends before worker execution; this does not renew the lease
    /// or replace the child's checks of its bytes, callable and interpreter.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn verify_local_executable_attempt<'pin>(
        &self,
        attempt: &LocalExecutableAttempt<'pin>,
    ) -> Result<&'pin ExecutableWorkerPin> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let fence = &attempt.admission.fence;
        active_deadline(&tx, &self.deployment, fence, now(&tx)?)?;
        attempt.check(&tx, fence)?;
        tx.commit()?;
        Ok(&attempt.pin.worker)
    }

    /// Retain only a normal inline scalar receipt or a definitive task failure.
    /// Exact replay is metadata-only and uses the original attempt, not a claim.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn complete_local_executable_attempt(
        &mut self,
        attempt: &LocalExecutableAttempt<'_>,
        bundle: Option<&flow_model::result_bundle::ResultBundle>,
    ) -> Result<Receipt> {
        if let Some(bundle) = bundle {
            require(bundle.is_inline_ordinary() && bundle.workspace() == NAMESPACE)?;
        }
        let fence = attempt.admission.fence.clone();
        let completion = Completion {
            commit: format!("local:{}", fence.attempt),
            fence,
            status: bundle.map_or(OutcomeStatus::Failed, |bundle| bundle.status()),
            outcome: bundle.map_or_else(local_preview::failed_outcome, |bundle| {
                bundle.outcome_digest()
            }),
        };
        self.complete_with(
            &completion,
            bundle,
            None,
            None,
            false,
            None,
            Some(super::local_named_attempt::Authority::ExecutableOrigin(
                attempt,
            )),
        )
    }
}

fn require_deployment(actual: &Deployment, expected: &Deployment) -> Result<()> {
    if actual != expected || actual.namespace != NAMESPACE {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn matches_pin(conn: &Connection, pin: &ExecutableOriginPin) -> Result<bool> {
    let id = &pin.invocation.id;
    let Some(stored) = read_invocation(conn, id)? else {
        return Ok(false);
    };
    let valid = conn.query_row("SELECT origin_required = 1 AND executable_origin IS ?4
        AND scope_count = 0 AND required_outputs IS NULL AND capture_contract IS NULL
        AND consumption_contract IS NULL AND protected_binding IS NULL AND protected_consumption IS NULL
        AND NOT gated_dispatch AND gated_recipe IS NULL AND NOT once_only AND combined_plan IS NULL
        AND NOT named_only AND named_returns IS NULL
        FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run,id.revision,id.task,pin.canonical_bytes()], |r| r.get::<_, bool>(0))?;
    if !valid
        || stored.invocation != pin.invocation
        || stored.placement.is_some()
        || stored.predecessors != "[]"
        || stored.retry.is_some()
        || stored.deadline_at_ms.is_some()
        || stored.all_done
        || !write_scope::matches_declaration(conn, id, None)?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(true)
}

pub(super) fn check_first_claim(conn: &Connection, pin: &ExecutableOriginPin) -> Result<()> {
    let id = &pin.invocation.id;
    if !matches_pin(conn, pin)?
        || conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM attempt WHERE (run,revision,task) = (?1,?2,?3))
                OR EXISTS (SELECT 1 FROM invocation WHERE (run,revision) = (?1,?2) AND task <> ?3)",
            params![id.run, id.revision, id.task],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}
