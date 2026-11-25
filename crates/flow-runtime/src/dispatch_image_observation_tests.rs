use super::*;
use std::os::unix::fs::MetadataExt;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn binding() -> Binding {
    Binding {
        channel_id: "channel:r128:11111111111111111111111111111111".into(),
        incarnation: "incarnation:r128:22222222222222222222222222222222".into(),
        owner_generation: 1,
        run_id: "run:r128:33333333333333333333333333333333".into(),
        attempt_id: "attempt:r128:44444444444444444444444444444444".into(),
        segment_id: "segment:r128:55555555555555555555555555555555".into(),
        task_path: "selected".into(),
    }
}

fn shared_constructor_description_matches_fresh_public_descriptions(path: &Path) -> Value {
    let p = profile();
    let image = ObservedInterpreter::capture(path).unwrap();
    let environment = crate::python_builder::environment_from_observation(&image, &p).unwrap();
    assert_eq!(
        environment,
        crate::python_builder::environment_record(path, &p).unwrap()
    );
    let binding = binding();
    let shared = task_request_from_observation(image, Path::new("/"), &binding, &p).unwrap();
    assert_eq!(
        shared,
        task_request(path, Path::new("/"), &binding, &p).unwrap()
    );
    let (actual, _) = interpreter_image(&shared).unwrap();
    let expected = File::open(path).unwrap();
    assert_eq!(
        (
            actual.metadata().unwrap().dev(),
            actual.metadata().unwrap().ino()
        ),
        (
            expected.metadata().unwrap().dev(),
            expected.metadata().unwrap().ino()
        )
    );
    environment
}

#[test]
#[ignore = "requires the explicitly provisioned fixed interpreter and retained location observation"]
fn fixed_image_matches_retained_observation_and_admits_legacy_alias() {
    let path = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_FIXED_PYTHON").unwrap());
    let evidence =
        std::fs::read(std::env::var_os("RUSTFLOW_TEST_FIXED_PYTHON_RECORD").unwrap()).unwrap();
    assert_eq!(
        identity::blob_digest(&evidence),
        "sha256:26cda76fc85212dc70176741189767040ffea2debe260fc2c6156af6f3084c25"
    );
    let retained: Value = serde_json::from_slice(&evidence).unwrap();
    let (canonical, hello) = fixed_probe_interpreter(&path).unwrap();
    assert_eq!(hello, retained);
    shared_constructor_description_matches_fresh_public_descriptions(&path);

    let dir = std::env::temp_dir().join(crate::python::event("command").unwrap());
    std::fs::create_dir(&dir).unwrap();
    let alias = dir.join("legacy-python");
    std::os::unix::fs::symlink(&canonical, &alias).unwrap();
    let mut launch = request(&path, &dir, &binding(), &profile()).unwrap();
    launch["argv"][0] = json!(alias);
    let result = (|| {
        crate::supervisor::validate_request(&launch)?;
        let (image, location) = interpreter_image(&launch)?;
        assert!(!location.relocated());
        assert_eq!(location.executable, canonical);
        let output = location.command(&image, launch["argv"][0].as_str().unwrap())
            .env_clear().current_dir(&dir).args(["-I", "-S", "-c", concat!(
                "import sys; ",
                "assert not sys.dont_write_bytecode; ",
                "sys.dont_write_bytecode=True; import json; ",
                "print(json.dumps(dict(prefix=sys.prefix,exec_prefix=sys.exec_prefix,paths=sys.path)))"
            )]).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        let actual: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            actual,
            json!({"prefix":retained["prefix"],"exec_prefix":retained["exec_prefix"],"paths":retained["paths"]})
        );
        Ok::<(), Error>(())
    })();
    std::fs::remove_file(alias).unwrap();
    std::fs::remove_dir(dir).unwrap();
    result.unwrap();
}

#[test]
#[ignore = "requires fixed input and a disposable normalized interpreter copy; see trusted-builder.md"]
fn relocated_image_pins_startup_tree_and_rechecks_before_exec() {
    let path = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_RELOCATED_PYTHON").unwrap());
    let root = path.parent().unwrap().parent().unwrap();
    assert!(root.to_str().unwrap().contains(' '));
    assert!(Location::select(&path).unwrap().relocated());
    let environment = shared_constructor_description_matches_fresh_public_descriptions(&path);
    let fixed = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_FIXED_PYTHON").unwrap());
    let (fixed, _) = fixed_probe_interpreter(&fixed).unwrap();
    assert_eq!(
        environment,
        crate::python_builder::environment_record(&fixed, &profile()).unwrap()
    );
    let launch = request(&path, root, &binding(), &profile()).unwrap();
    assert_eq!(launch["argv"][1], "-I");
    assert_eq!(launch["argv"][2], "-S");
    assert_eq!(launch["environment"], json!({}));
    let mut aliased = launch.clone();
    aliased["argv"][0] = json!(format!("{}/./bin/python3.13", root.display()));
    assert_eq!(
        crate::supervisor::validate_request(&aliased),
        Err(Error("INTERPRETER_LOCATION_MISMATCH"))
    );
    let mut claimed = launch.clone();
    claimed["bootstrap"]["interpreter_digest"] = identity::blob_digest(b"different image").into();
    assert_eq!(
        crate::supervisor::validate_request(&claimed),
        Err(Error("UNREVIEWED_INTERPRETER"))
    );
    assert_eq!(
        interpreter_image(&claimed).err(),
        Some(Error("UNREVIEWED_INTERPRETER"))
    );
    let (image, location) = interpreter_image(&launch).unwrap();
    let actual = location.command(&image, path.to_str().unwrap())
        .env_clear().current_dir(root).args(["-I", "-S", "-c", concat!(
            "import sys, json; ",
            "assert sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode; ",
            "assert 'site' not in sys.modules; ",
            "print(json.dumps(dict(prefix=sys.prefix,exec_prefix=sys.exec_prefix,paths=sys.path)))"
        )]).output().unwrap();
    assert!(actual.status.success(), "{:?}", actual);
    assert_eq!(
        serde_json::from_slice::<Value>(&actual.stdout).unwrap(),
        location.hello().unwrap()
    );

    // A new archive can change imports even though the image is untouched.
    let archive = root.join("lib/python313.zip");
    let extra = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&archive)
        .unwrap();
    drop(extra);
    let observed = ObservedInterpreter::capture(&path).err();
    let gate = interpreter_image(&launch).err();
    std::fs::remove_file(archive).unwrap();
    assert_eq!(observed, Some(Error("INTERPRETER_LOCATION_MISMATCH")));
    assert_eq!(gate, observed);

    // Reuse the request built from the unchanged tree. Each control still
    // passes interpreter/argv validation: it must fail at the gate's recheck.
    let gate_rejection = || {
        crate::supervisor::validate_request(&launch).unwrap();
        interpreter_image(&launch).err()
    };
    let library = root.join("lib/libtcl9.0.so");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&library)
        .unwrap();
    use std::os::unix::fs::FileExt;
    let offset = file.metadata().unwrap().len() - 1;
    let mut byte = [0];
    file.read_exact_at(&mut byte, offset).unwrap();
    file.write_all_at(&[byte[0] ^ 1], offset).unwrap();
    let changed = gate_rejection();
    file.write_all_at(&byte, offset).unwrap();
    assert_eq!(changed, Some(Error("INTERPRETER_LOCATION_MISMATCH")));

    // Keep the original bytes and names. Following either link would see the
    // same content; reject the link itself, not an extra or a missing file.
    for entry in [library, root.join("lib/python3.13/lib-dynload")] {
        let moved = root
            .parent()
            .unwrap()
            .join(crate::python::event("command").unwrap());
        std::fs::rename(&entry, &moved).unwrap();
        std::os::unix::fs::symlink(&moved, &entry).unwrap();
        let linked = gate_rejection();
        std::fs::remove_file(&entry).unwrap();
        std::fs::rename(moved, &entry).unwrap();
        assert_eq!(
            linked,
            Some(Error("INTERPRETER_LOCATION_MISMATCH")),
            "{entry:?}"
        );
    }
    assert!(interpreter_image(&launch).is_ok());
}

#[test]
fn gate_rehashes_same_inode_mutation_and_replacement_without_a_description_lease() {
    let root = std::env::temp_dir();
    let path = root.join(format!(
        "observed-image-{}",
        crate::python::event("command").unwrap()
    ));
    let replacement = path.with_extension("replacement");
    std::fs::write(&path, b"abc").unwrap();
    let identity = Value::String(digest_image(&mut File::open(&path).unwrap()).unwrap());
    let original_inode = File::open(&path).unwrap().metadata().unwrap().ino();
    std::fs::write(&path, b"abd").unwrap();
    assert_eq!(
        File::open(&path).unwrap().metadata().unwrap().ino(),
        original_inode
    );
    assert_eq!(
        checked_interpreter_file(&path, &identity).unwrap_err(),
        Error("INTERPRETER_IDENTITY_MISMATCH")
    );
    std::fs::write(&replacement, b"xyz").unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    assert_eq!(
        checked_interpreter_file(&path, &identity).unwrap_err(),
        Error("INTERPRETER_IDENTITY_MISMATCH")
    );
    std::fs::write(&replacement, b"abc").unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let selected = checked_interpreter_file(&path, &identity).unwrap();
    assert_ne!(selected.metadata().unwrap().ino(), original_inode);
    // Replacement after verification cannot retarget the actual selected fd.
    std::fs::write(&replacement, b"xyz").unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    assert_ne!(
        selected.metadata().unwrap().ino(),
        File::open(&path).unwrap().metadata().unwrap().ino()
    );
    std::fs::remove_file(path).unwrap();
}
