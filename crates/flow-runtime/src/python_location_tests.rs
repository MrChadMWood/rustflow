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
