//! The local store accepts the user's existing root as it is.

#![cfg(unix)]

use flow_artifacts::{ArtifactStore, LocalCas};
use flow_model::identity::blob_digest;
use std::os::unix::fs::PermissionsExt;

/// A world-readable (`0755`) root is not refused: its permissions are the
/// user's choice. The store still writes and reads its objects there.
#[test]
fn an_existing_world_readable_root_is_accepted() {
    let root = std::env::temp_dir().join(format!("flow-artifacts-0755-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    let bytes = b"stored under a 0755 root";
    let store = LocalCas::open(&root).unwrap();
    let stored = store
        .put(&blob_digest(bytes), bytes.len() as u64, &mut &bytes[..])
        .unwrap();
    let reopened = LocalCas::open(&root).unwrap();
    assert_eq!(reopened.identity(), store.identity());
    let mut read = Vec::new();
    reopened.read(&stored, &mut read).unwrap();
    assert_eq!(read, bytes);
    // The root keeps the mode the user gave it.
    let mode = std::fs::metadata(&root).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o755);
    std::fs::remove_dir_all(&root).unwrap();
}
