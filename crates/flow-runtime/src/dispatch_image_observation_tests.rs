use super::*;
use std::os::unix::fs::MetadataExt;

#[test]
fn shared_constructor_description_matches_fresh_public_descriptions() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let path = PathBuf::from(location().unwrap()["executable"].as_str().unwrap());
    let image = ObservedInterpreter::capture(&path).unwrap();
    let environment = crate::python_builder::environment_from_observation(&image, &p).unwrap();
    assert_eq!(
        environment,
        crate::python_builder::environment_record(&path, &p).unwrap()
    );
    let binding = Binding {
        channel_id: "channel:r128:11111111111111111111111111111111".into(),
        incarnation: "incarnation:r128:22222222222222222222222222222222".into(),
        owner_generation: 1,
        run_id: "run:r128:33333333333333333333333333333333".into(),
        attempt_id: "attempt:r128:44444444444444444444444444444444".into(),
        segment_id: "segment:r128:55555555555555555555555555555555".into(),
        task_path: "selected".into(),
    };
    let shared = task_request_from_observation(image, Path::new("/"), &binding, &p).unwrap();
    assert_eq!(
        shared,
        task_request(&path, Path::new("/"), &binding, &p).unwrap()
    );
    let actual = interpreter_image(&shared).unwrap();
    let expected = File::open(&path).unwrap();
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
}

#[test]
fn gate_rehashes_same_inode_mutation_and_replacement_without_a_description_lease() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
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
