//! Private, fresh-only SQLite composition for the fixed typed-config worker.

use super::{
    Admission, AttemptReply, Cancellation, Error, Invocation, InvocationId, LossPolicy, NAMESPACE,
    PreviewSubmission, RUN, Result, TaskCommands, WireValue, accept_return, blob_digest,
    child::{CONFIG_BATCH, CONFIG_TOKEN, ConfigLauncher, LEASE_MS},
    output_contract,
    wire::{MAX_REQUEST_BYTES, MAX_SOURCE_BYTES, Object, identifier},
};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use std::time::Instant;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ref<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    env: &'a str,
}

impl Ref<'_> {
    fn is(&self, kind: &str, env: &str) -> bool {
        (self.kind, self.env) == (kind, env)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct References<'a> {
    #[serde(borrow)]
    batch_size: Object<Ref<'a>>,
    #[serde(borrow)]
    token: Object<Ref<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    version: u8,
    source: String,
    task: String,
    #[serde(borrow)]
    config: Object<References<'a>>,
}

struct BoundPlan<'a> {
    frame: &'a [u8],
    invocation: Invocation,
}

impl<'a> BoundPlan<'a> {
    fn bind(retained: &'a [u8], offered: &[u8]) -> Result<Self> {
        if retained.len() > MAX_REQUEST_BYTES || offered != retained {
            return Err(Error::Contract);
        }
        let Object(Request {
            version,
            source,
            task,
            config:
                Object(References {
                    batch_size: Object(batch),
                    token: Object(token),
                }),
        }): Object<Request> = serde_json::from_slice(retained).map_err(|_| Error::Contract)?;
        if version != 1
            || !identifier(&task)
            || source.is_empty()
            || source.len() > MAX_SOURCE_BYTES
            || source.contains('\0')
            || !batch.is("i64", CONFIG_BATCH)
            || !token.is("secret_utf8", CONFIG_TOKEN)
        {
            return Err(Error::Contract);
        }

        // Format 70 already pins the definition to the invocation revision.
        // Hash the exact owner-retained bytes, including names/types; no value
        // ever participates. The distinct domain cannot match stock Plan::digest.
        let mut canonical = b"rustflow/local-preview/typed-config/v1\0".to_vec();
        canonical.extend_from_slice(retained);
        let revision = blob_digest(&canonical);
        Ok(Self {
            frame: retained,
            invocation: Invocation {
                id: InvocationId {
                    run: RUN.into(),
                    revision: revision.clone(),
                    task,
                },
                definition: revision,
                inputs: blob_digest(b"rustflow/local-preview/typed-config/no-predecessors/v1"),
                output_contract: output_contract(),
                loss_policy: LossPolicy::Hold,
            },
        })
    }

    fn submission(&self) -> [PreviewSubmission<'_>; 1] {
        [PreviewSubmission {
            invocation: &self.invocation,
            predecessors: &[],
            retry: None,
        }]
    }

    fn admitted_frame(&self, claim: &Admission) -> Result<&'a [u8]> {
        if claim.invocation != self.invocation
            || claim.fence.invocation != self.invocation.id
            || claim.fence.deployment.namespace != NAMESPACE
            || !claim.predecessors.is_empty()
        {
            return Err(Error::Native);
        }
        Ok(self.frame)
    }

    fn run_fresh(&self, store: &mut SqliteTaskStore, launch: &ConfigLauncher<'_>) -> Result<()> {
        store.submit_local_preview_plan(&self.submission())?;
        let worker = store.register_worker("local-typed-config")?;
        let started = Instant::now();
        let claim = store
            .claim(&self.invocation.id, &worker, LEASE_MS)?
            .ok_or(Error::Native)?;
        let commit = match self
            .admitted_frame(&claim)
            .and_then(|frame| launch.run(frame, started, claim.lease_until_ms))
        {
            Ok(AttemptReply::Succeeded(value @ WireValue::Scalar(_))) => Some(value),
            Ok(AttemptReply::Failed) => None, // Exact child proved definitive ordinary failure.
            _ => {
                // The ordinary loss path preserves the attempt as Held; it
                // does not invent a failure, a result, or permission to repeat.
                if !matches!(
                    store.cancel(&self.invocation.id)?,
                    Cancellation::HeldForRecovery
                ) {
                    return Err(Error::Native);
                }
                return Err(Error::Child);
            }
        };
        // Do not retry or cancel by invocation after an unconfirmed acceptance.
        accept_return(store, &claim, commit, None, started)?;
        Ok(())
    }
}

#[path = "typed_config_tests.rs"]
mod tests;
