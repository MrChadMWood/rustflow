//! Private example of the deployment launcher side of a fresh registration.
//! No store writer or process launch is provided by this example.
use super::{ObservedInterpreter, ObservedRelocatedRuntime};
use flow_model::{
    Error,
    native_task::{Deployment, valid_key},
};
use std::{
    fs::{self, DirBuilder, OpenOptions},
    io::{Read, Seek, Write},
    os::unix::fs::{DirBuilderExt, symlink},
    path::{Path, PathBuf},
};

/// Supplied by the local provisioner, not by a DAG, inspection, or slot lookup.
/// The provisioner must keep this canonical path and its tree stable throughout
/// registration and any subsequent authorized use.
struct SelectedLocalWorker {
    deployment: Deployment,
    slot: String,
    executable: PathBuf,
}

#[derive(Clone, PartialEq, Eq)]
struct LaunchKey {
    deployment: Deployment,
    slot: String,
    launch: String,
}

struct PendingLaunch {
    key: LaunchKey,
    executable: PathBuf,
}

struct RegistrationIntent {
    key: LaunchKey,
    measured: ObservedRelocatedRuntime,
}

struct FreshRegistration {
    key: LaunchKey,
    worker_incarnation: String,
}

struct RegisteredLaunch {
    key: LaunchKey,
    executable: PathBuf,
    worker_incarnation: String,
}

impl SelectedLocalWorker {
    fn begin(self) -> Result<PendingLaunch, Error> {
        if !valid_key(&self.deployment.namespace)
            || !valid_key(&self.deployment.incarnation)
            || !valid_key(&self.slot)
            || !self.executable.is_absolute()
        {
            return Err(Error("INVALID_LOCAL_LAUNCH_SELECTION"));
        }
        Ok(PendingLaunch {
            key: LaunchKey {
                deployment: self.deployment,
                slot: self.slot,
                launch: crate::python::event("local-launch")?,
            },
            executable: self.executable,
        })
    }
}

impl PendingLaunch {
    /// The sink must check the active deployment and allocate a new incarnation
    /// with the observation in one transaction. Its direct acknowledgment must
    /// carry this intent's key; reading an existing row is not acknowledgment.
    /// On error, including an uncertain commit, this pending launch is spent.
    fn register(
        self,
        insert_fresh: impl FnOnce(RegistrationIntent) -> Result<FreshRegistration, Error>,
    ) -> Result<RegisteredLaunch, Error> {
        let captured = ObservedInterpreter::capture(&self.executable)?;
        if captured.path.as_os_str() != self.executable.as_os_str() {
            return Err(Error("LOCAL_LAUNCH_SELECTION_MISMATCH"));
        }
        let measured = captured
            .into_relocated_observation()
            .ok_or(Error("RELOCATED_OBSERVATION_REQUIRED"))?;
        let ack = insert_fresh(RegistrationIntent {
            key: self.key.clone(),
            measured,
        })?;
        if ack.key != self.key || !valid_key(&ack.worker_incarnation) {
            return Err(Error("LOCAL_LAUNCH_REGISTRATION_MISMATCH"));
        }
        Ok(RegisteredLaunch {
            key: self.key,
            executable: self.executable,
            worker_incarnation: ack.worker_incarnation,
        })
    }
}

struct PrivateCopy(PathBuf);

impl PrivateCopy {
    fn new(fixed: &Path) -> Self {
        let path = fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(crate::python::event("local-launch-example").unwrap());
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        let fixture = Self(path);
        fs::create_dir(fixture.0.join("bin")).unwrap();
        fs::create_dir(fixture.0.join("lib")).unwrap();
        fs::copy(fixed, fixture.executable()).unwrap();
        copy_lib(
            fixed.ancestors().nth(2).unwrap(),
            &fixture.0,
            Path::new("lib"),
        );
        fixture
    }

    fn executable(&self) -> PathBuf {
        self.0.join("bin/python3.13")
    }
}

impl Drop for PrivateCopy {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn copy_lib(source: &Path, destination: &Path, relative: &Path) {
    for entry in fs::read_dir(source.join(relative)).unwrap() {
        let entry = entry.unwrap();
        let child = relative.join(entry.file_name());
        if entry.file_name() == "__pycache__"
            || [
                "lib/pkgconfig",
                "lib/libpython3.13.so",
                "lib/python3.13/site-packages",
            ]
            .iter()
            .any(|skip| child == Path::new(skip))
        {
            continue;
        }
        let ty = entry.file_type().unwrap();
        if ty.is_dir() {
            fs::create_dir(destination.join(&child)).unwrap();
            copy_lib(source, destination, &child);
        } else {
            assert!(ty.is_file(), "unexpected fixture entry: {child:?}");
            fs::copy(entry.path(), destination.join(&child)).unwrap();
        }
    }
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_FIXED_PYTHON pointing to the reviewed local installation"]
fn reviewed_local_launch_hands_off_one_fresh_registration() {
    let fixed = fs::canonicalize(
        std::env::var_os("RUSTFLOW_TEST_FIXED_PYTHON").expect("reviewed local Python path"),
    )
    .unwrap();
    let fixture = PrivateCopy::new(&fixed);
    let executable = fixture.executable();
    let current = Deployment {
        namespace: "local-launch-fixture".into(),
        incarnation: "deployment-v2".into(),
    };
    let select = |deployment: Deployment, executable: PathBuf| SelectedLocalWorker {
        deployment,
        slot: "loader".into(),
        executable,
    };
    let begin = || select(current.clone(), executable.clone()).begin().unwrap();

    // Fake the synchronous transaction boundary, not a durable native write.
    // The active deployment is independent of the launcher's selection.
    let mut inserted = Vec::new();
    let mut insert_fresh = |intent: RegistrationIntent| {
        if intent.key.deployment != current {
            return Err(Error("STALE_DEPLOYMENT"));
        }
        let worker_incarnation = crate::python::event("fixture-worker")?;
        inserted.push((
            worker_incarnation.clone(),
            intent.key.clone(),
            intent.measured.into_pin_parts(),
        ));
        Ok(FreshRegistration {
            key: intent.key,
            worker_incarnation,
        })
    };

    let old_deployment = Deployment {
        incarnation: "deployment-v1".into(),
        ..current.clone()
    };
    assert_eq!(
        select(old_deployment, executable.clone())
            .begin()
            .unwrap()
            .register(&mut insert_fresh)
            .err(),
        Some(Error("STALE_DEPLOYMENT"))
    );
    let first = begin().register(&mut insert_fresh).unwrap();
    assert_eq!(first.executable, executable);
    assert_eq!(first.key.deployment, current);
    assert_eq!(first.key.slot, "loader");

    // A lost reply never recovers the inserted incarnation by slot or grants
    // launch. A new selection/intent takes its own measurement.
    assert_eq!(
        begin()
            .register(|intent| {
                insert_fresh(intent)?;
                Err(Error("REGISTRATION_UNCONFIRMED"))
            })
            .err(),
        Some(Error("REGISTRATION_UNCONFIRMED"))
    );
    let replacement = begin().register(insert_fresh).unwrap();
    assert_ne!(replacement.worker_incarnation, first.worker_incarnation);
    assert_eq!(inserted.len(), 3);
    for (_, _, (class, image, tree)) in &inserted {
        assert_eq!(
            (*class, image.as_str(), tree.as_str()),
            (
                "INTERNAL_CPYTHON_313_LINUX_X86_64_GNU_RELOCATION_V1",
                "sha256:8a9082ea4d03f7bed8b8802934fb4f7c13ebcc182cf8e939946f52058968175f",
                "sha256:6ebc62f0d78b5b5356b1a4c05e0d99789d080c262933a2bc8ea5161a984e8644",
            )
        );
    }
    assert_eq!(inserted[0].0, first.worker_incarnation);
    assert_eq!(inserted[2].0, replacement.worker_incarnation);
    assert!(inserted[0].1 == first.key);
    assert!(inserted[2].1 == replacement.key);

    // Even a read returning the exact earlier row cannot acknowledge a new
    // registration of the same selected deployment, executable, and slot.
    assert_eq!(
        begin()
            .register(|_| Ok(FreshRegistration {
                key: inserted[0].1.clone(),
                worker_incarnation: inserted[0].0.clone(),
            }))
            .err(),
        Some(Error("LOCAL_LAUNCH_REGISTRATION_MISMATCH"))
    );
    assert_eq!(
        begin()
            .register(|mut intent| {
                intent.key.deployment.incarnation = "other-deployment".into();
                Ok(FreshRegistration {
                    key: intent.key,
                    worker_incarnation: "unexpected-worker".into(),
                })
            })
            .err(),
        Some(Error("LOCAL_LAUNCH_REGISTRATION_MISMATCH"))
    );

    // Tamper after the launch is selected, before capture. Refuse all of
    // these before calling the registration sink.
    let pending = begin();
    fs::remove_file(&executable).unwrap();
    fs::write(&executable, b"not the reviewed executable").unwrap();
    assert_eq!(
        pending
            .register(|_| panic!("bad image reached registration"))
            .err(),
        Some(Error("UNREVIEWED_INTERPRETER"))
    );
    fs::copy(&fixed, &executable).unwrap();
    let pending = begin();
    let mut stdlib = OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.0.join("lib/python3.13/os.py"))
        .unwrap();
    let mut byte = [0];
    stdlib.read_exact(&mut byte).unwrap();
    stdlib.rewind().unwrap();
    stdlib.write_all(&[byte[0] ^ 1]).unwrap();
    assert_eq!(
        pending
            .register(|_| panic!("bad tree reached registration"))
            .err(),
        Some(Error("INTERPRETER_LOCATION_MISMATCH"))
    );
    stdlib.rewind().unwrap();
    stdlib.write_all(&byte).unwrap();
    drop(stdlib);

    let pending = begin();
    fs::remove_file(&executable).unwrap();
    symlink(&fixed, &executable).unwrap();
    assert_eq!(
        pending
            .register(|_| panic!("aliased image reached registration"))
            .err(),
        Some(Error("LOCAL_LAUNCH_SELECTION_MISMATCH"))
    );
    assert_eq!(
        select(current.clone(), fixed)
            .begin()
            .unwrap()
            .register(|_| panic!("fixed path reached registration"))
            .err(),
        Some(Error("RELOCATED_OBSERVATION_REQUIRED"))
    );
}
