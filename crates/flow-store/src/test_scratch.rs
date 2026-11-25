//! Private roots for native tests. Keep failed fixtures and named diagnostics.
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
};

pub(crate) struct Scratch(PathBuf);

impl Scratch {
    pub(crate) fn new(label: &str) -> Self {
        Self::in_dir(&std::env::temp_dir(), label)
    }

    pub(crate) fn in_dir(parent: &Path, label: &str) -> Self {
        let parent = parent
            .canonicalize()
            .expect("test scratch parent must exist");
        assert!(
            !label.is_empty()
                && label
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        );
        let id = crate::workspace::event_id("command").unwrap();
        let path = parent.join(format!(
            "flow-store-{label}-{}",
            id.rsplit(':').next().unwrap()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    pub(crate) fn retain(self) -> PathBuf {
        let mut scratch = self;
        let path = std::mem::take(&mut scratch.0);
        eprintln!("retained flow-store test scratch: {}", path.display());
        path
    }
}

/// Copy only the files listed in a checked-in store fixture's manifest,
/// checking the independent bytes and size before opening SQLite.
pub(crate) fn copy_store_fixture(input: &Path, path: &Path) -> serde_json::Value {
    use std::os::unix::fs::PermissionsExt;

    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
    for (name, item) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(input.join(name)).unwrap();
        assert_eq!(
            flow_model::identity::blob_digest(&bytes),
            format!("sha256:{}", item["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, item["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    manifest
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if self.0.as_os_str().is_empty() {
            return;
        }
        if std::thread::panicking() {
            eprintln!("failed flow-store test scratch: {}", self.0.display());
        } else if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!(
                "could not remove flow-store test scratch {}: {error}",
                self.0.display()
            );
        }
    }
}
