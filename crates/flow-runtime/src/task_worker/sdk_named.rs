//! Prepare a native SDK producer's loader data and bind the original claim.
//! The private fixture may consume the join to resolve the producer.

mod resolve;
pub use resolve::{ResolveProbe, SdkNamedRelease, SdkNamedRole, SdkNamedRun};
#[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
#[doc(hidden)]
pub mod reviewed_decoder;

use crate::{python_builder, python_location::Location, sdk_bundle::SdkPackage};
use flow_model::{Error, identity, profile::OperationalProfile};
use flow_store::{
    ConstructedNamedPlan,
    native_task::{
        BoundSdkNamedProducer, SdkNamedOrigin, SdkNamedProducerAttempt, SqliteTaskStore,
    },
};
use serde_json::{Value, json};
use std::path::Path;

const INSTALLED_CODEC_MISMATCH: Error = Error("NAMED_INSTALLED_CODEC_MISMATCH");

fn read_installed_codec(file: std::fs::File) -> Result<String, Error> {
    use std::io::Read;
    let expected = crate::python_worker::NAMED_CODEC_SOURCE;
    let mut codec = String::new();
    file.take(expected.len() as u64 + 1)
        .read_to_string(&mut codec)
        .map_err(|_| INSTALLED_CODEC_MISMATCH)?;
    if codec != expected {
        return Err(INSTALLED_CODEC_MISMATCH);
    }
    Ok(codec)
}

/// Checked loader data shared with the isolated loader fixture.
pub struct NamedSdkLoader {
    task: Value,
    package: SdkPackage,
    installed_executor: Option<String>,
}

impl NamedSdkLoader {
    pub fn prepare(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        interpreter: &Path,
    ) -> Result<Self, Error> {
        Self::prepare_observed(proof, profile, interpreter).map(|(loader, _)| loader)
    }

    fn prepare_observed(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        interpreter: &Path,
    ) -> Result<(Self, Value), Error> {
        let source = std::str::from_utf8(proof.source().bytes())
            .map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
        let observed = python_builder::environment_for_source(interpreter, profile, source)?;
        let retained = &proof.environment()["payload"];
        for field in ["abi", "interpreter_identity", "interpreter_digest"] {
            if retained[field] != observed["payload"][field] {
                return Err(Error("NAMED_PLAN_INTERPRETER_MISMATCH"));
            }
        }
        let mut location = Location::select(interpreter)?.hello()?;
        let package = SdkPackage::shipped(profile)?.with_python_paths(location["paths"].take());
        let sdk = proof.sdk_bundle();
        if sdk["digest"] != package.description()["sha256"]
            || sdk["size_bytes"]
                .as_str()
                .and_then(|size| size.parse().ok())
                != Some(package.bytes().len())
        {
            return Err(Error("NAMED_PLAN_SDK_MISMATCH"));
        }
        let source_record = proof.source().record();
        if source_record["payload"]["original_digest"] != identity::blob_digest(source.as_bytes()) {
            return Err(Error("NAMED_PLAN_SOURCE_MISMATCH"));
        }
        let construction = proof.construction();
        Ok((
            Self {
                task: json!({
                    "source_record": source_record,
                    "source_utf8": source,
                    "implementation_identity": construction["implementation_identity"],
                    "implementation_descriptor": construction["implementation_descriptor"],
                }),
                package,
                installed_executor: None,
            },
            observed,
        ))
    }

    pub fn task(&self) -> &Value {
        &self.task
    }

    pub fn package(&self) -> &SdkPackage {
        &self.package
    }
}

pub struct PreparedSdkNamedProducer {
    origin: SdkNamedOrigin,
    loader: NamedSdkLoader,
    selector: Value,
    consumer_selector: Value,
}

impl PreparedSdkNamedProducer {
    pub fn prepare(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        interpreter: &Path,
    ) -> Result<Self, Error> {
        Self::from_loader(
            proof,
            profile,
            NamedSdkLoader::prepare(proof, profile, interpreter)?,
        )
    }

    #[doc(hidden)]
    pub fn prepare_installed(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        interpreter: &Path,
        installed: &Path,
    ) -> Result<Self, Error> {
        let mut loader = NamedSdkLoader::prepare(proof, profile, interpreter)?;
        let codec = read_installed_codec(
            std::fs::File::open(installed.join("flow_sdk/_local_object.py"))
                .map_err(|_| INSTALLED_CODEC_MISMATCH)?,
        )?;
        loader.installed_executor = Some(format!("{codec}\n{}", crate::python_worker::TASK_SOURCE));
        Self::from_loader(proof, profile, loader)
    }

    fn from_loader(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        loader: NamedSdkLoader,
    ) -> Result<Self, Error> {
        let plan = proof.plan(profile)?;
        Ok(Self {
            origin: SdkNamedOrigin::new(proof, profile)
                .map_err(|_| Error("NAMED_NATIVE_PROJECTION"))?,
            loader,
            selector: json!({"module": plan.module, "qualname": plan.producer.qualname}),
            consumer_selector: json!({"module": plan.module, "qualname": plan.consumer.qualname}),
        })
    }

    /// Compare the independently prepared loader's origin in the same native
    /// check that verifies the current paired pins, fence, and lease.
    pub fn bind<'a>(
        self,
        native: &SqliteTaskStore,
        attempt: SdkNamedProducerAttempt<'a>,
    ) -> Result<SdkNamedPreImport<'a>, Error> {
        let bound = native
            .bind_sdk_named_producer(attempt, &self.origin)
            .map_err(|_| Error("NAMED_NATIVE_PREIMPORT_REFUSED"))?;
        Ok(SdkNamedPreImport {
            bound,
            loader: self.loader,
            selector: self.selector,
        })
    }
}

/// A consuming native join and its prepared loader data. A future exchange
/// must own this value and recheck it before sending any permission.
pub struct SdkNamedPreImport<'a> {
    bound: BoundSdkNamedProducer<'a>,
    loader: NamedSdkLoader,
    selector: Value,
}

impl SdkNamedPreImport<'_> {
    pub fn native(&self) -> &BoundSdkNamedProducer<'_> {
        &self.bound
    }

    pub fn loader(&self) -> &NamedSdkLoader {
        &self.loader
    }

    pub fn selector(&self) -> &Value {
        &self.selector
    }
}
