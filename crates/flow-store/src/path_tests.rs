use super::*;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};

#[test]
fn database_stat_checks_reject_unsafe_objects_without_opening_sqlite_inodes() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!(
            "lock-safe-path-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&path)
        .unwrap();
    let path = path.canonicalize().unwrap();
    let root = Root::open(&path, false).unwrap();
    root.prepare_database_file().unwrap();
    assert_eq!(root.database_file_size("metadata.sqlite").unwrap(), Some(0));
    assert_eq!(
        root.database_file_size("metadata.sqlite-wal").unwrap(),
        None
    );
    for name in [
        "metadata.sqlite",
        "metadata.sqlite-wal",
        "metadata.sqlite-shm",
    ] {
        assert_eq!(
            root.open_file(name, false, false).err(),
            Some(Error("SQLITE_FILE_ACCESS_REQUIRES_VFS"))
        );
    }
    let database = path.join("metadata.sqlite");
    std::fs::set_permissions(&database, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        root.validate_database_files(),
        Err(Error("UNSAFE_WORKSPACE_PATH"))
    );
    std::fs::set_permissions(&database, std::fs::Permissions::from_mode(0o600)).unwrap();
    let wal = path.join("metadata.sqlite-wal");
    symlink("metadata.sqlite", &wal).unwrap();
    assert_eq!(
        root.validate_database_files(),
        Err(Error("UNSAFE_WORKSPACE_PATH"))
    );
    std::fs::remove_file(&wal).unwrap();
    std::fs::hard_link(&database, &wal).unwrap();
    assert_eq!(
        root.validate_database_files(),
        Err(Error("UNSAFE_WORKSPACE_PATH"))
    );
    std::fs::remove_file(&wal).unwrap();
    std::fs::create_dir(&wal).unwrap();
    assert_eq!(
        root.validate_database_files(),
        Err(Error("UNSAFE_WORKSPACE_PATH"))
    );
    std::fs::remove_dir(&wal).unwrap();
    root.prepare_database_file().unwrap();
    root.validate_database_files().unwrap();
    drop(root);
    std::fs::remove_file(database).unwrap();
    std::fs::remove_dir(path).unwrap();
}
