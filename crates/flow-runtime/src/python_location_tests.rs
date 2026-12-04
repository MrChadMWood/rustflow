use super::*;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(crate::python::event("command").unwrap());
        fs::create_dir(&path).unwrap();
        fs::create_dir(path.join("lib")).unwrap();
        Self(path)
    }

    fn visit(&self, tree: &mut Tree) -> Result<(), Error> {
        tree.visit(&self.0.join("lib"), Path::new("lib"), 0)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn fixed_location_verification_is_not_tree_evidence() {
    let fixture = Fixture::new();
    // Exercise the fixed branch without requiring a particular host path.
    // This is not even a valid relocated layout (lib exists but bin does not).
    let location = Location {
        executable: fixture.0.join(EXE),
        relocated_root: None,
    };
    assert_eq!(location.verify_import_tree(), Ok(None));
}

#[test]
fn unreviewed_tree_is_not_observed() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.0.join("bin")).unwrap();
    let executable = fixture.0.join(EXE);
    File::create(&executable).unwrap();
    fs::write(fixture.0.join("lib/os.py"), b"unreviewed").unwrap();
    let location = Location {
        executable,
        relocated_root: Some(fixture.0.clone()),
    };
    assert_eq!(location.verify_import_tree(), Err(MISMATCH));
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
#[test]
#[ignore = "requires RUSTFLOW_TEST_FIXED_PYTHON pointing to the reviewed local installation"]
fn reviewed_local_capture_supplies_registration_observation() {
    use crate::python_worker::{ObservedInterpreter, ObservedRelocatedRuntime};
    use std::io::{Seek, Write};

    // Stand-in for the trusted controller's new-registration input, using the
    // deployment and exact fresh incarnation from the controlled launch. No
    // invocation requirement, registration write, or claim is involved.
    fn registration_input<'a>(
        deployment: &'a str,
        incarnation: &'a str,
        observation: ObservedRelocatedRuntime,
    ) -> (&'a str, &'a str, (&'static str, String, String)) {
        (deployment, incarnation, observation.into_pin_parts())
    }

    // Prepare a private byte-only copy; do not launch Python or alter the input.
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

    let fixed = Location::select(Path::new(
        &std::env::var_os("RUSTFLOW_TEST_FIXED_PYTHON").expect("reviewed local Python path"),
    ))
    .unwrap();
    assert!(
        ObservedInterpreter::capture(&fixed.executable)
            .unwrap()
            .into_relocated_observation()
            .is_none()
    );
    let fixture = Fixture::new();
    fs::create_dir(fixture.0.join("bin")).unwrap();
    let executable = fixture.0.join(EXE);
    fs::copy(&fixed.executable, &executable).unwrap();
    copy_lib(
        fixed.executable.ancestors().nth(2).unwrap(),
        &fixture.0,
        Path::new("lib"),
    );

    let observation = ObservedInterpreter::capture(&executable)
        .unwrap()
        .into_relocated_observation()
        .unwrap();
    let (deployment, incarnation, (class, image, tree)) =
        registration_input("deployment-v1", "W2", observation);
    assert_eq!(
        (
            deployment,
            incarnation,
            class,
            image.as_str(),
            tree.as_str()
        ),
        (
            "deployment-v1",
            "W2",
            "INTERNAL_CPYTHON_313_LINUX_X86_64_GNU_RELOCATION_V1",
            "sha256:8a9082ea4d03f7bed8b8802934fb4f7c13ebcc182cf8e939946f52058968175f",
            "sha256:6ebc62f0d78b5b5356b1a4c05e0d99789d080c262933a2bc8ea5161a984e8644",
        )
    );

    // An exact tree is not sufficient with an unrelated image.
    let wrong_image = fixture.0.join("bin/other");
    fs::write(&wrong_image, b"not the reviewed executable").unwrap();
    fs::rename(wrong_image, &executable).unwrap();
    assert_eq!(
        ObservedInterpreter::capture(&executable).err(),
        Some(Error("UNREVIEWED_INTERPRETER"))
    );
    fs::copy(&fixed.executable, &executable).unwrap();

    // Change a byte without changing the entry count or total size.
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
        ObservedInterpreter::capture(&executable).err(),
        Some(MISMATCH)
    );

    // Selecting a fixed image via an alias in this relocated layout cannot
    // produce a relocated pin (even if the adjacent tree is exact).
    stdlib.rewind().unwrap();
    stdlib.write_all(&byte).unwrap();
    fs::remove_file(&executable).unwrap();
    std::os::unix::fs::symlink(&fixed.executable, &executable).unwrap();
    assert!(
        ObservedInterpreter::capture(&executable)
            .unwrap()
            .into_relocated_observation()
            .is_none()
    );
}

#[test]
fn tree_entry_cap_charges_pending_siblings_across_directories() {
    let fixture = Fixture::new();
    let lib = fixture.0.join("lib");
    let first = lib.join("a");
    fs::create_dir(&first).unwrap();
    for n in 0..2045 {
        File::create(lib.join(format!("z{n:04}"))).unwrap();
    }
    File::create(first.join("at-cap")).unwrap();
    let mut tree = Tree::default();
    fixture.visit(&mut tree).unwrap();
    assert_eq!((tree.entries, tree.children), (2048, 2047));

    File::create(first.join("one-over")).unwrap();
    let mut tree = Tree::default();
    assert_eq!(fixture.visit(&mut tree), Err(Error("RESOURCE_LIMIT")));
    // The root's 2045 later siblings are already charged even though none
    // have been visited. Fail while enumerating `a`, not after hashing them.
    assert_eq!((tree.entries, tree.children), (2, 2047));
}

#[test]
fn tree_byte_cap_is_aggregate_and_refuses_one_over_before_reading() {
    let fixture = Fixture::new();
    let lib = fixture.0.join("lib");
    let first = File::create(lib.join("a")).unwrap();
    let last = File::create(lib.join("z")).unwrap();
    first.set_len(96 * 1024 * 1024 - 1).unwrap();
    last.set_len(1).unwrap();
    let mut tree = Tree::default();
    fixture.visit(&mut tree).unwrap();
    assert_eq!(tree.bytes, 96 * 1024 * 1024);
    let hashed_at_cap = tree.digest.finish().1;

    last.set_len(2).unwrap();
    let mut tree = Tree::default();
    assert_eq!(fixture.visit(&mut tree), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(tree.bytes, 96 * 1024 * 1024 - 1);
    // The second record contributes its kind and name, but no file length
    // (eight bytes) or content (one byte at the successful boundary).
    assert_eq!(tree.digest.finish().1, hashed_at_cap - 9);
}

#[test]
fn tree_depth_cap_admits_twelve_and_refuses_thirteen() {
    let fixture = Fixture::new();
    let mut path = fixture.0.join("lib");
    for _ in 0..12 {
        path.push("d");
        fs::create_dir(&path).unwrap();
    }
    fixture.visit(&mut Tree::default()).unwrap();
    fs::create_dir(path.join("d")).unwrap();
    assert_eq!(
        fixture.visit(&mut Tree::default()),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn tree_relative_utf8_path_cap_admits_512_bytes_and_refuses_513() {
    let fixture = Fixture::new();
    let parent = Path::new("lib").join("a".repeat(169)).join("b".repeat(169));
    fs::create_dir_all(fixture.0.join(&parent)).unwrap();
    let relative = parent.join("é".repeat(84));
    assert_eq!(relative.as_os_str().len(), 512);
    let at = fixture.0.join(relative);
    File::create(&at).unwrap();
    fixture.visit(&mut Tree::default()).unwrap();
    let over = parent.join(format!("{}c", "é".repeat(84)));
    assert_eq!(over.as_os_str().len(), 513);
    fs::rename(at, fixture.0.join(over)).unwrap();
    assert_eq!(
        fixture.visit(&mut Tree::default()),
        Err(Error("RESOURCE_LIMIT"))
    );
}
