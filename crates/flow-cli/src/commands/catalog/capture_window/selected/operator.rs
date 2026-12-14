//! An owner-provisioned selection, not an input receipt or a pending page.

use super::{
    CaptureSelectionRequest, CatalogCaptureWindowSelection, CatalogExactCheckSelection, CheckPins,
    Error, Expected, Value,
};
use crate::private_operator_config::read_private_file;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    asset::content_ref,
    identity::blob_digest,
    native_selection::ExactCaptureRequest,
    native_task::{Deployment, InvocationId, valid_digest, valid_key},
};
use flow_store::native_task::{
    CaptureRecencyPolicy, CatalogCaptureWindowDeliverySelection, CatalogConsumptionSelection,
    CatalogOrderedPassSelection,
    history_scope::{CatalogRequest, ScopeGuard},
};
use serde::{Deserialize, Deserializer};
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    num::NonZeroU64,
    path::{Path, PathBuf},
};

const INVALID: Error = Error("INVALID_CATALOG_CAPTURE_WINDOW_PINS");
const FORMAT: &str = "rustflow.catalog-capture-window-pins/1";
const CHECK_FORMAT: &str = "rustflow.catalog-capture-window-check-pins/1";
const DELIVERY_FORMAT: &str = "rustflow.catalog-capture-window-delivery-pins/1";
const CROSS_RUN_DELIVERY_FORMAT: &str = "rustflow.catalog-cross-run-capture-window-delivery-pins/1";
const ORDERED_PASS_FORMAT: &str = "rustflow.catalog-ordered-pass-pins/1";
const INDEPENDENT_FORMAT: &str = "rustflow.catalog-independent-delivery-pins/1";
const SEALED_JSON_FORMAT: &str = "rustflow.catalog-sealed-json-inbox-pins/1";
const MAX_BYTES: u64 = 48 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pins {
    format: String,
    workspace: String,
    incarnation: String,
    run: String,
    source: String,
    source_revision_cut: i64,
    producer_commit: String,
    materialization: String,
    empty_commit: String,
    empty_window: String,
    original: Selection,
    pending: Selection,
    #[serde(default, deserialize_with = "present")]
    result_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    evaluation_commit: Option<String>,
    #[serde(default, deserialize_with = "present")]
    delivery: Option<Delivery>,
    #[serde(default, deserialize_with = "present")]
    source_observation: Option<super::lineage::SourceObservation>,
    #[serde(default, deserialize_with = "present")]
    target_observation_db: Option<PathBuf>,
    #[serde(default, deserialize_with = "present")]
    transform_declaration: Option<PathBuf>,
    #[serde(default, deserialize_with = "present")]
    capture_recency: Option<RecencyPins>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecencyPins {
    at_ms: i64,
    max_age_ms: i64,
}

// Distinguish an omitted field from a present null, which neither variant
// accepts. The flag and format below determine the exact required field set.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    producer_run: String,
    #[serde(default, deserialize_with = "present")]
    empty_run: Option<String>,
    #[serde(default, deserialize_with = "present")]
    held_producer_run: Option<String>,
    #[serde(default, deserialize_with = "present")]
    held_run: Option<String>,
    confirmation_commit: String,
    confirmed: Consumer,
    held: Consumer,
    held_attempt: String,
    hold_generation: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Consumer {
    revision: String,
    task: String,
    operation: String,
    producer_commit: String,
    recipe: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrderedPassPins {
    format: String,
    workspace: String,
    incarnation: String,
    run: String,
    confirmed: Consumer,
    confirmation_commit: String,
    evaluation_commit: String,
    sensor_evaluation: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IndependentPins {
    format: String,
    workspace: String,
    incarnation: String,
    run: String,
    producer_run: String,
    held_run: String,
    confirmed: Consumer,
    held: Consumer,
    confirmation_commit: String,
    held_attempt: String,
    hold_generation: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SealedJsonPins {
    format: String,
    workspace: String,
    incarnation: String,
    run: String,
    confirmed: Consumer,
    confirmation_commit: String,
    empty_commit: String,
    empty_window: String,
    pending: Selection,
}

impl SealedJsonPins {
    fn export(self, db: &Path, destination: &Path, run: &str) -> Result<Value, Error> {
        if self.format != SEALED_JSON_FORMAT
            || self.run != run
            || ![
                &self.workspace,
                &self.incarnation,
                &self.confirmation_commit,
                &self.empty_commit,
            ]
            .into_iter()
            .all(|key| valid_key(key))
            || !valid_digest(&self.empty_window)
        {
            return Err(INVALID);
        }
        let deployment = Deployment {
            namespace: self.workspace,
            incarnation: self.incarnation,
        };
        let confirmed = self.confirmed.selection(&deployment, run)?;
        let original = confirmed.capture.as_request();
        let readers = self.pending.readers()?;
        let pending = self
            .pending
            .request(original.source, original.cut, &readers);
        let pins = CatalogCaptureWindowSelection {
            deployment: &deployment,
            original: &confirmed.capture,
            producer_commit: &confirmed.producer_commit,
            empty: InitialBoundary {
                commit: &self.empty_commit,
                revision: original.cut,
            },
            empty_window: &self.empty_window,
        };
        super::publish_sealed_json_inbox(
            db,
            destination,
            &pins,
            &pending,
            &confirmed,
            &self.confirmation_commit,
            &self.pending.selection_digest,
        )
    }
}

impl IndependentPins {
    fn export(self, db: &Path, destination: &Path, run: &str) -> Result<Value, Error> {
        if self.format != INDEPENDENT_FORMAT
            || self.run != run
            || ![&self.workspace, &self.incarnation]
                .into_iter()
                .all(|key| valid_key(key))
        {
            return Err(INVALID);
        }
        let deployment = Deployment {
            namespace: self.workspace,
            incarnation: self.incarnation,
        };
        super::publish_independent(
            db,
            destination,
            run,
            &CatalogCaptureWindowDeliverySelection {
                producer_run: &self.producer_run,
                confirmed: &self.confirmed.selection(&deployment, run)?,
                confirmation_commit: &self.confirmation_commit,
                held: &self.held.selection(&deployment, &self.held_run)?,
                held_attempt: &self.held_attempt,
                hold_generation: self.hold_generation,
            },
        )
    }
}

impl OrderedPassPins {
    fn publish(
        self,
        raw: &[u8],
        guard: &mut ScopeGuard,
        request: &CatalogRequest,
    ) -> Result<Value, Error> {
        if self.format != ORDERED_PASS_FORMAT
            || self.run != request.run
            || ![
                &self.workspace,
                &self.incarnation,
                &self.confirmation_commit,
                &self.evaluation_commit,
            ]
            .into_iter()
            .all(|key| valid_key(key))
            || !valid_digest(&self.sensor_evaluation)
        {
            return Err(INVALID);
        }
        let deployment = Deployment {
            namespace: self.workspace,
            incarnation: self.incarnation,
        };
        let confirmed = self.confirmed.selection(&deployment, &request.run)?;
        super::publish_ordered_pass(
            guard,
            request,
            &blob_digest(raw),
            &CatalogOrderedPassSelection {
                delivery: &confirmed,
                confirmation_commit: &self.confirmation_commit,
                evaluation_commit: &self.evaluation_commit,
                sensor_evaluation: &self.sensor_evaluation,
            },
        )
    }
}

impl Consumer {
    fn selection(
        &self,
        deployment: &Deployment,
        run: &str,
    ) -> Result<CatalogConsumptionSelection, Error> {
        let consumer_invocation = InvocationId {
            run: run.into(),
            revision: self.revision.clone(),
            task: self.task.clone(),
        };
        if !consumer_invocation.is_valid()
            || !valid_key(&self.operation)
            || !valid_key(&self.producer_commit)
        {
            return Err(INVALID);
        }
        Ok(CatalogConsumptionSelection {
            deployment: deployment.clone(),
            capture: ExactCaptureRequest::parse_retained(&self.recipe).map_err(|_| INVALID)?,
            producer_commit: self.producer_commit.clone(),
            consumer_invocation,
            operation: self.operation.clone(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
    policy_digest: String,
    after: i64,
    limit: u32,
    readers: Vec<(String, String)>,
    selection_digest: String,
}

impl Selection {
    fn readers(&self) -> Result<BTreeMap<String, String>, Error> {
        let readers: BTreeMap<_, _> = self.readers.iter().cloned().collect();
        if readers.len() != self.readers.len() || !valid_digest(&self.selection_digest) {
            return Err(INVALID);
        }
        Ok(readers)
    }

    fn request<'a>(
        &'a self,
        source: &'a str,
        cut: i64,
        readers: &'a BTreeMap<String, String>,
    ) -> CaptureSelectionRequest<'a> {
        CaptureSelectionRequest {
            consumer: &self.consumer,
            target: &self.target,
            target_incarnation: &self.target_incarnation,
            generation: self.generation,
            policy: &self.policy_digest,
            source,
            cut,
            after: self.after,
            limit: self.limit,
            readers,
            exact_inputs: None,
        }
    }
}

pub(crate) fn execute(
    db: &Path,
    destination: &Path,
    run: &OsStr,
    args: &[OsString],
) -> Result<Value, Error> {
    let [flag, path] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let format = match flag.to_str() {
        Some("--exact-capture-window") => FORMAT,
        Some("--exact-capture-window-check") => CHECK_FORMAT,
        Some("--exact-capture-window-delivery") => DELIVERY_FORMAT,
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    export(
        db,
        Publisher::Unregistered(destination),
        run,
        Path::new(path),
        format,
    )
}

pub(crate) fn export_delivery(
    db: &Path,
    destination: &Path,
    run: &OsStr,
    pins: &Path,
) -> Result<Value, Error> {
    export(
        db,
        Publisher::Unregistered(destination),
        run,
        pins,
        DELIVERY_FORMAT,
    )
}

enum Publisher<'a> {
    Unregistered(&'a Path),
    Managed {
        guard: &'a mut ScopeGuard,
        request: &'a CatalogRequest,
    },
}

#[allow(dead_code, reason = "installed entry point lives in flow-local")]
pub(crate) fn publish_managed(
    db: &Path,
    guard: &mut ScopeGuard,
    request: &CatalogRequest,
    pins: &Path,
) -> Result<Value, Error> {
    export(
        db,
        Publisher::Managed { guard, request },
        OsStr::new(&request.run),
        pins,
        CROSS_RUN_DELIVERY_FORMAT,
    )
}

fn export(
    db: &Path,
    mut publisher: Publisher<'_>,
    run: &OsStr,
    path: &Path,
    format: &str,
) -> Result<Value, Error> {
    let run = run.to_str().filter(|s| valid_key(s)).ok_or(INVALID)?;
    let uid = rustix::process::geteuid().as_raw();
    let raw = read_private_file(path, uid, MAX_BYTES).map_err(|_| INVALID)?;
    if raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(INVALID);
    }
    if let Publisher::Managed { guard, request } = &mut publisher
        && let Ok(pins) = serde_json::from_slice::<OrderedPassPins>(&raw)
    {
        return pins.publish(&raw, guard, request);
    }
    if let Publisher::Unregistered(destination) = &publisher
        && format == DELIVERY_FORMAT
        && let Ok(pins) = serde_json::from_slice::<SealedJsonPins>(&raw)
    {
        return pins.export(db, destination, run);
    }
    if let Publisher::Unregistered(destination) = &publisher
        && format == DELIVERY_FORMAT
        && let Ok(pins) = serde_json::from_slice::<IndependentPins>(&raw)
    {
        return pins.export(db, destination, run);
    }
    let pins: Pins = serde_json::from_slice(&raw).map_err(|_| INVALID)?;
    let format = match pins.format.as_str() {
        CROSS_RUN_DELIVERY_FORMAT if format == DELIVERY_FORMAT => CROSS_RUN_DELIVERY_FORMAT,
        actual if actual == format => format,
        _ => return Err(INVALID),
    };
    if pins.run != run
        || (pins.capture_recency.is_some()
            && (format != CROSS_RUN_DELIVERY_FORMAT
                || !matches!(publisher, Publisher::Unregistered(_))))
        || (pins.source_observation.is_some() && format != CROSS_RUN_DELIVERY_FORMAT)
        || (pins.target_observation_db.is_some() && pins.source_observation.is_none())
        || (pins.transform_declaration.is_some() && pins.target_observation_db.is_none())
        || pins.source_revision_cut <= 0
        || ![
            &pins.workspace,
            &pins.incarnation,
            &pins.producer_commit,
            &pins.empty_commit,
        ]
        .into_iter()
        .all(|key| valid_key(key))
        || !valid_digest(&pins.empty_window)
    {
        return Err(INVALID);
    }
    let check = match (
        format,
        pins.result_id,
        pins.evaluation_commit,
        &pins.delivery,
    ) {
        (FORMAT, None, None, None)
        | (DELIVERY_FORMAT | CROSS_RUN_DELIVERY_FORMAT, None, None, Some(_)) => None,
        (CHECK_FORMAT, Some(result_id), Some(evaluation_commit), None)
            if content_ref(&result_id, "result").is_ok() && valid_key(&evaluation_commit) =>
        {
            Some(CheckPins {
                selection: CatalogExactCheckSelection {
                    subject_commit: pins.producer_commit.clone(),
                    materialization_id: pins.materialization.clone(),
                    evaluation_commit,
                },
                result_id,
            })
        }
        _ => return Err(INVALID),
    };

    let cut = pins.source_revision_cut;
    let original_readers = pins.original.readers()?;
    let pending_readers = pins.pending.readers()?;
    // The native exact request verifies the type and identity of this singleton.
    let original = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        exact_inputs: Some(std::slice::from_ref(&pins.materialization)),
        ..pins.original.request(&pins.source, cut, &original_readers)
    })
    .map_err(|_| INVALID)?;
    let pending = pins.pending.request(&pins.source, cut, &pending_readers);
    if !pending.is_valid() {
        return Err(INVALID);
    }
    let deployment = Deployment {
        namespace: pins.workspace,
        incarnation: pins.incarnation,
    };
    let window = CatalogCaptureWindowSelection {
        deployment: &deployment,
        original: &original,
        producer_commit: &pins.producer_commit,
        empty: InitialBoundary {
            commit: &pins.empty_commit,
            revision: cut,
        },
        empty_window: &pins.empty_window,
    };
    let expected = Expected {
        original: &pins.original.selection_digest,
        pending: &pins.pending.selection_digest,
    };
    if let Some(delivery) = pins.delivery {
        let (held_run, cross_run) = match (
            format,
            delivery.empty_run.as_deref(),
            delivery.held_producer_run.as_deref(),
            delivery.held_run.as_deref(),
        ) {
            (DELIVERY_FORMAT, None, None, None) => (run, None),
            (
                CROSS_RUN_DELIVERY_FORMAT,
                Some(empty_run),
                Some(held_producer_run),
                Some(held_run),
            ) if held_run != run && [empty_run, held_producer_run].into_iter().all(valid_key) => {
                (held_run, Some((empty_run, held_producer_run)))
            }
            _ => return Err(INVALID),
        };
        let confirmed = delivery.confirmed.selection(&deployment, run)?;
        let held = delivery.held.selection(&deployment, held_run)?;
        let delivery = CatalogCaptureWindowDeliverySelection {
            producer_run: &delivery.producer_run,
            confirmed: &confirmed,
            confirmation_commit: &delivery.confirmation_commit,
            held: &held,
            held_attempt: &delivery.held_attempt,
            hold_generation: delivery.hold_generation,
        };
        let selection = match cross_run {
            Some((empty_run, held_producer_run)) => super::DeliverySelection::CrossRun {
                pins: super::CatalogCrossRunCaptureDeliverySelection {
                    delivery,
                    empty_run,
                    held_producer_run,
                    recency: pins.capture_recency.map(|pins| CaptureRecencyPolicy {
                        at_ms: pins.at_ms,
                        max_age_ms: pins.max_age_ms,
                    }),
                },
                source_observation: pins.source_observation.as_ref(),
                target_observation_db: pins.target_observation_db.as_deref(),
                transform_declaration: pins.transform_declaration.as_deref(),
            },
            None => super::DeliverySelection::SameRun(delivery),
        };
        return match publisher {
            Publisher::Unregistered(destination) => super::publish_delivery(
                db,
                destination,
                run,
                &window,
                &pending,
                expected,
                selection,
            ),
            Publisher::Managed { guard, request } => super::publish_managed_delivery(
                db,
                (guard, request),
                &blob_digest(&raw),
                &window,
                &pending,
                expected,
                selection,
            ),
        };
    }
    let Publisher::Unregistered(destination) = publisher else {
        return Err(INVALID);
    };
    super::export(db, destination, run, &window, &pending, expected, check)
}
