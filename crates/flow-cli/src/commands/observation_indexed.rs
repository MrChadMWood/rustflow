//! Shared command composition for the indexed observation journal.
use flow_model::{Error, json, observation::indexed::Registration, profile::OperationalProfile};
use flow_store::{Initializer, Snapshot, Store};
use serde_json::Value;
use std::path::Path;

pub(super) enum Operation<'a> {
    Init(&'a str),
    Register(&'a str, &'a Path, &'a Registration),
    Catalog(&'a str, &'a [Value]),
    // Development command only; the stock operator steps mixed catalogs.
    #[allow(dead_code, reason = "flow-local uses sealed_s3::step_catalog")]
    Step(&'a str, &'a str, &'a Path),
    Inspect(&'a str),
    Lineage(&'a str, &'a str),
    Intent(&'a str),
}

pub(super) fn registration(
    raw: &[u8],
    profile: &OperationalProfile,
) -> Result<Registration, Error> {
    if raw.len() > 4096 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Registration::parse(&json::parse(raw, profile.limits)?, profile.limits)
}

impl Operation<'_> {
    pub(super) fn run(
        self,
        workspace: &Path,
        profile: &OperationalProfile,
    ) -> Result<Value, Error> {
        use flow_runtime::observation::indexed;
        match self {
            Self::Init(intent) => {
                Initializer::prepare_indexed_observation_development(workspace, intent, profile)?
                    .finish()
            }
            Self::Register(intent, directory, registration) => indexed::register(
                &mut Store::open(workspace, profile)?,
                intent,
                directory,
                registration,
            ),
            Self::Catalog(intent, sources) => {
                indexed::catalog(&mut Store::open(workspace, profile)?, intent, sources)
            }
            Self::Step(intent, catalog, directory) => indexed::step(
                &mut Store::open(workspace, profile)?,
                intent,
                catalog,
                directory,
            ),
            Self::Inspect(catalog) => Snapshot::open(workspace, profile)?.indexed_inspect(catalog),
            Self::Lineage(catalog, source) => {
                Snapshot::open(workspace, profile)?.indexed_lineage_snapshot(catalog, source)
            }
            Self::Intent(intent) => Snapshot::open(workspace, profile)?.observation_intent(intent),
        }
    }
}
