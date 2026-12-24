//! Development directory publication under the adopted other-user/passive-input
//! boundary. Private names are not a same-UID/root sandbox. No worker gets these
//! handles. Public names are installed once and are never rollback targets.
use crate::storage_capability;
use flow_model::Error;
use rustix::fs::{self, AtFlags, Mode, OFlags, RenameFlags, Stat};
use std::{
    fs::File,
    io::Write,
    path::{Component, Path, PathBuf},
};

#[path = "protected_directory.rs"]
pub(crate) mod directory;

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

fn same(a: &Stat, b: &Stat) -> bool {
    a.st_dev == b.st_dev && a.st_ino == b.st_ino
}

fn no_acl(file: &File) -> bool {
    // POSIX permission semantics. Refuse extended/default ACLs rather than
    // assuming that a portable mode predicate describes them. A filesystem or
    // mount without xattr/ACL support (EOPNOTSUPP) cannot carry an ACL.
    ["system.posix_acl_access", "system.posix_acl_default"]
        .iter()
        .all(|name| {
            matches!(
                fs::fgetxattr(file, *name, &mut [0u8; 256]),
                Err(rustix::io::Errno::NODATA | rustix::io::Errno::OPNOTSUPP)
            )
        })
}

fn private(file: &File) -> bool {
    fs::fstat(file).is_ok_and(|s| {
        s.st_uid == rustix::process::geteuid().as_raw() && s.st_mode & 0o777 == 0o700
    }) && no_acl(file)
}

fn open_directory(path: &Path) -> Result<File, Error> {
    let absolute = std::path::absolute(path).map_err(|_| Error("INVALID_ARCHIVE_DESTINATION"))?;
    let mut directory =
        File::from(fs::open("/", DIRECTORY, Mode::empty()).map_err(|_| Error("ARCHIVE_IO"))?);
    for component in absolute.components() {
        match component {
            Component::RootDir => (),
            Component::Normal(name) => {
                directory = File::from(
                    fs::openat(&directory, name, DIRECTORY, Mode::empty())
                        .map_err(|_| Error("INVALID_ARCHIVE_DESTINATION"))?,
                )
            }
            _ => return Err(Error("INVALID_ARCHIVE_DESTINATION")),
        }
    }
    Ok(directory)
}

struct Destination {
    parent: File,
    anchor: File,
    anchor_path: PathBuf,
    leaf: std::ffi::OsString,
}

impl Destination {
    fn open(path: &Path, excluded: Option<&Path>) -> Result<Self, Error> {
        let path = std::path::absolute(path).map_err(|_| Error("INVALID_ARCHIVE_DESTINATION"))?;
        let leaf = path
            .file_name()
            .ok_or(Error("INVALID_ARCHIVE_DESTINATION"))?
            .to_owned();
        let parent_path = path.parent().ok_or(Error("INVALID_ARCHIVE_DESTINATION"))?;
        let excluded = excluded.map(open_directory).transpose()?;
        let excluded = excluded
            .as_ref()
            .map(fs::fstat)
            .transpose()
            .map_err(|_| Error("ARCHIVE_IO"))?;
        let mut directory =
            File::from(fs::open("/", DIRECTORY, Mode::empty()).map_err(|_| Error("ARCHIVE_IO"))?);
        let mut prefix = PathBuf::from("/");
        let mut anchor = None;
        let mut protected_ancestry = true;
        let uid = rustix::process::geteuid().as_raw();
        for component in parent_path.components() {
            match component {
                Component::RootDir => continue,
                Component::Normal(name) => {
                    let parent = fs::fstat(&directory).map_err(|_| Error("ARCHIVE_IO"))?;
                    let next = File::from(
                        fs::openat(&directory, name, DIRECTORY, Mode::empty())
                            .map_err(|_| Error("INVALID_ARCHIVE_DESTINATION"))?,
                    );
                    let child = fs::fstat(&next).map_err(|_| Error("ARCHIVE_IO"))?;
                    // Sticky /tmp is allowed only when both parent and child are
                    // root/operator-owned. Another UID cannot rename the anchor
                    // through a writable parent. Extended ACLs are rejected.
                    protected_ancestry &= (parent.st_uid == 0 || parent.st_uid == uid)
                        && (child.st_uid == 0 || child.st_uid == uid)
                        && (parent.st_mode & 0o022 == 0 || parent.st_mode & 0o1000 != 0)
                        && no_acl(&directory);
                    if excluded.as_ref().is_some_and(|s| same(s, &child)) {
                        return Err(Error("INVALID_ARCHIVE_DESTINATION"));
                    }
                    prefix.push(name);
                    if protected_ancestry && private(&next) {
                        anchor = Some((
                            next.try_clone().map_err(|_| Error("ARCHIVE_IO"))?,
                            prefix.clone(),
                        ));
                    }
                    directory = next;
                }
                _ => return Err(Error("INVALID_ARCHIVE_DESTINATION")),
            }
        }
        match fs::statat(&directory, &leaf, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => return Err(Error("ARCHIVE_DESTINATION_EXISTS")),
            Err(rustix::io::Errno::NOENT) => (),
            Err(_) => return Err(Error("ARCHIVE_IO")),
        }
        let (anchor, anchor_path) = anchor.ok_or(Error("ARCHIVE_PRIVATE_ANCHOR_REQUIRED"))?;
        let parent = fs::fstat(&directory).map_err(|_| Error("ARCHIVE_IO"))?;
        let owned = fs::fstat(&anchor).map_err(|_| Error("ARCHIVE_IO"))?;
        // The anchor must share the destination's filesystem so the final
        // RENAME_NOREPLACE is one atomic namespace change; the filesystem must
        // not be a known-unsafe kind. No filesystem identity is pinned.
        if parent.st_dev != owned.st_dev {
            return Err(storage_capability::UNSUPPORTED);
        }
        storage_capability::admit(
            &directory,
            storage_capability::UNSUPPORTED,
            Error("ARCHIVE_IO"),
        )?;
        Ok(Self {
            parent: directory,
            anchor,
            anchor_path,
            leaf,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Gate {
    AfterMkdir,
    OpenDirectory,
    CreateFile,
    BeforeSync,
    BeforePublish,
    Published,
    BeforeCleanup,
    BeforeUnlink,
    BeforeRmdir,
}

pub fn destination(
    path: &Path,
    name: &str,
    write: impl FnOnce(&mut File) -> Result<(), Error>,
) -> Result<(), Error> {
    destination_excluding(path, name, None, write)
}

pub fn destination_excluding(
    path: &Path,
    name: &str,
    excluded: Option<&Path>,
    write: impl FnOnce(&mut File) -> Result<(), Error>,
) -> Result<(), Error> {
    destination_with_gate(path, name, excluded, write, |_, _| Ok(()))
}

fn destination_with_gate(
    path: &Path,
    name: &str,
    excluded: Option<&Path>,
    write: impl FnOnce(&mut File) -> Result<(), Error>,
    mut gate: impl FnMut(Gate, &Path) -> std::io::Result<()>,
) -> Result<(), Error> {
    if !matches!(name, "archive.lfar" | "report.html") {
        return Err(Error("INVALID_ARCHIVE_DESTINATION"));
    }
    let target = Destination::open(path, excluded)?;
    let stage = format!(
        ".rustflow-archive-{}",
        crate::workspace::event_id("command")?
    );
    let diagnostic = target.anchor_path.join(&stage);
    fs::mkdirat(&target.anchor, stage.as_str(), Mode::from_raw_mode(0o700))
        .map_err(|_| Error("ARCHIVE_IO"))?;
    // Immediate cleanup scope. Source names are protected by the established
    // anchor premise, not by an alleged atomic mkdir/stat operation.
    let mut root: Option<File> = None;
    let mut file: Option<File> = None;
    let mut published = false;
    let result = (|| {
        gate(Gate::AfterMkdir, &diagnostic).map_err(|_| Error("ARCHIVE_IO"))?;
        gate(Gate::OpenDirectory, &diagnostic).map_err(|_| Error("ARCHIVE_IO"))?;
        root = Some(File::from(
            fs::openat(&target.anchor, stage.as_str(), DIRECTORY, Mode::empty())
                .map_err(|_| Error("ARCHIVE_IO"))?,
        ));
        let root = root.as_ref().unwrap();
        if !private(&target.anchor) || !private(root) {
            return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
        }
        gate(Gate::CreateFile, &diagnostic).map_err(|_| Error("ARCHIVE_IO"))?;
        file = Some(File::from(
            fs::openat(
                root,
                name,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
            .map_err(|_| Error("ARCHIVE_IO"))?,
        ));
        let file = file.as_mut().unwrap();
        write(file)?;
        gate(Gate::BeforeSync, &diagnostic).map_err(|_| Error("ARCHIVE_IO"))?;
        file.flush()
            .and_then(|()| file.sync_all())
            .map_err(|_| Error("ARCHIVE_IO"))?;
        let owned_file = fs::fstat(&*file).map_err(|_| Error("ARCHIVE_IO"))?;
        let owned_root = fs::fstat(root).map_err(|_| Error("ARCHIVE_IO"))?;
        if owned_file.st_uid != rustix::process::geteuid().as_raw()
            || owned_file.st_mode & 0o170000 != 0o100000
            || owned_file.st_nlink != 1
            || owned_file.st_mode & 0o777 != 0o600
        {
            return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
        }
        fs::fsync(root).map_err(|_| Error("ARCHIVE_IO"))?;
        gate(Gate::BeforePublish, &diagnostic).map_err(|_| Error("ARCHIVE_IO"))?;
        if !private(&target.anchor)
            || !private(root)
            || !same(
                &owned_root,
                &fs::statat(&target.anchor, stage.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(|_| Error("ARCHIVE_IO"))?,
            )
            || !same(
                &owned_file,
                &fs::statat(root, name, AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(|_| Error("ARCHIVE_IO"))?,
            )
        {
            return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
        }
        // The only public installation. No public source filename is resolved.
        fs::renameat_with(
            &target.anchor,
            stage.as_str(),
            &target.parent,
            &target.leaf,
            RenameFlags::NOREPLACE,
        )
        .map_err(|error| {
            if error == rustix::io::Errno::EXIST {
                Error("ARCHIVE_DESTINATION_EXISTS")
            } else if storage_capability::unsupported_operation(error) {
                storage_capability::UNSUPPORTED
            } else {
                Error("ARCHIVE_IO")
            }
        })?;
        published = true; // Before every fallible post-publication operation.
        gate(Gate::Published, &diagnostic).map_err(|_| Error("ARCHIVE_PUBLICATION_UNCERTAIN"))?;
        fs::fsync(&target.anchor)
            .and_then(|()| fs::fsync(&target.parent))
            .map_err(|_| Error("ARCHIVE_PUBLICATION_UNCERTAIN"))?;
        if !same(
            &owned_root,
            &fs::statat(&target.parent, &target.leaf, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|_| Error("ARCHIVE_PUBLICATION_UNCERTAIN"))?,
        ) {
            return Err(Error("ARCHIVE_PUBLICATION_UNCERTAIN"));
        }
        Ok(())
    })();
    if result.is_ok() || published {
        return result;
    }
    // Never address P/leaf in rollback. A loss of the private premise produces
    // honest residue; neither recursion nor public-name cleanup is a fallback.
    if gate(Gate::BeforeCleanup, &diagnostic).is_err()
        || !private(&target.anchor)
        || root.as_ref().is_some_and(|root| !private(root))
    {
        return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
    }
    // Even an injected open failure must leave an ordinary owned directory
    // removable. Reopen only inside S; a real permission/protection loss refuses.
    if root.is_none() {
        root = Some(File::from(
            fs::openat(&target.anchor, stage.as_str(), DIRECTORY, Mode::empty())
                .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?,
        ));
    }
    let cleanup_root = root.as_ref().unwrap();
    if !private(cleanup_root)
        || !same(
            &fs::fstat(cleanup_root).map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?,
            &fs::statat(&target.anchor, stage.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?,
        )
    {
        return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
    }
    if let (Some(root), Some(file)) = (&root, &file) {
        if gate(Gate::BeforeUnlink, &diagnostic).is_err()
            || !private(&target.anchor)
            || !private(root)
        {
            return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
        }
        let actual = fs::statat(root, name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
        let owned = fs::fstat(file).map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
        if !same(&actual, &owned) || fs::unlinkat(root, name, AtFlags::empty()).is_err() {
            return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
        }
    }
    if gate(Gate::BeforeRmdir, &diagnostic).is_err()
        || !private(&target.anchor)
        || fs::unlinkat(&target.anchor, stage.as_str(), AtFlags::REMOVEDIR).is_err()
    {
        return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs as disk,
        os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        sync::{Arc, Barrier},
    };

    mod exact_fixture {
        use std::{fs, io::Read};

        pub(super) fn load() -> Vec<u8> {
            const INPUT: &str = "FLOW_ARCHIVE_100K_FIXTURE";
            const LEN: usize = 53_044;
            let path = std::env::var_os(INPUT).expect("missing FLOW_ARCHIVE_100K_FIXTURE");
            let metadata = fs::metadata(&path).expect("stat FLOW_ARCHIVE_100K_FIXTURE");
            assert!(metadata.is_file(), "{INPUT} must name a regular file");
            assert_eq!(metadata.len(), LEN as u64, "{INPUT} length");
            let file = fs::File::open(path).expect("open FLOW_ARCHIVE_100K_FIXTURE");
            let mut bytes = Vec::with_capacity(LEN + 1);
            file.take((LEN + 1) as u64)
                .read_to_end(&mut bytes)
                .expect("read FLOW_ARCHIVE_100K_FIXTURE");
            assert_eq!(bytes.len(), LEN, "{INPUT} length");
            assert_eq!(
                flow_model::identity::blob_digest(&bytes),
                "sha256:61ea676cc20972d97fd2f340039b6de3e3a3759dc196e722f2a1cfee9f34a6fc",
                "{INPUT} SHA-256"
            );
            bytes
        }
    }

    fn base() -> PathBuf {
        base_under(&std::env::temp_dir().canonicalize().unwrap())
    }

    fn base_under(parent: &Path) -> PathBuf {
        let path = parent.join(format!(
            "archive-private-{}",
            crate::workspace::event_id("command").unwrap()
        ));
        disk::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    }
    // Publication treats the archive as opaque. Exercise writes of the same
    // size with deterministic binary data, without needing an LFAR reader.
    static OPAQUE_ARCHIVE: [u8; 53_044] = {
        let mut bytes = [0; 53_044];
        let mut i = 0;
        while i < bytes.len() {
            bytes[i] = (i ^ (i >> 8)) as u8;
            i += 1;
        }
        bytes
    };

    fn bytes<'a>(name: &str, archive: &'a [u8]) -> &'a [u8] {
        if name == "archive.lfar" {
            archive
        } else {
            b"<!doctype html><title>Passive report</title><p>retained</p>"
        }
    }
    fn empty(path: &Path) {
        assert_eq!(disk::read_dir(path).unwrap().count(), 0);
    }
    fn remove_output(path: &Path, name: &str) {
        disk::remove_file(path.join(name)).unwrap();
        disk::remove_dir(path).unwrap();
    }

    #[test]
    fn both_formats_keep_early_open_create_callback_seal_and_sync_failures_private() {
        check_early_failures(&OPAQUE_ARCHIVE);
    }

    #[test]
    #[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
    fn both_formats_keep_early_open_create_callback_seal_and_sync_failures_private_with_exact_100k_archive()
     {
        check_early_failures(&exact_fixture::load());
    }

    fn check_early_failures(archive: &[u8]) {
        for name in ["archive.lfar", "report.html"] {
            for fault in [
                Gate::AfterMkdir,
                Gate::OpenDirectory,
                Gate::CreateFile,
                Gate::BeforeSync,
                Gate::BeforePublish,
            ] {
                let base = base();
                let output = base.join("output");
                assert_eq!(
                    destination_with_gate(
                        &output,
                        name,
                        None,
                        |file| {
                            file.write_all(bytes(name, archive)).unwrap();
                            Ok(())
                        },
                        |at, stage| {
                            assert_eq!(stage.parent(), Some(base.as_path()));
                            assert!(!output.exists(), "no public staging at {at:?}");
                            if at == fault {
                                Err(std::io::Error::from_raw_os_error(28))
                            } else {
                                Ok(())
                            }
                        }
                    ),
                    Err(Error("ARCHIVE_IO"))
                );
                empty(&base);
                disk::remove_dir(base).unwrap();
            }
            for error in [Error("ARCHIVE_IO"), Error("ARCHIVE_INCOMPLETE")] {
                let base = base();
                let output = base.join("output");
                assert_eq!(
                    destination(&output, name, |file| {
                        file.write_all(b"unsealed prefix").unwrap();
                        Err(error)
                    }),
                    Err(error)
                );
                empty(&base);
                disk::remove_dir(base).unwrap();
            }
        }
    }

    #[test]
    fn whole_directory_publication_preserves_exact_bytes_and_validated_inodes() {
        check_whole_directory_publication(&OPAQUE_ARCHIVE);
    }

    #[test]
    #[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
    fn whole_directory_publication_preserves_exact_bytes_and_validated_inodes_with_exact_100k_archive()
     {
        check_whole_directory_publication(&exact_fixture::load());
    }

    fn check_whole_directory_publication(archive: &[u8]) {
        for name in ["archive.lfar", "report.html"] {
            let base = base();
            let parent = base.join("parent");
            disk::create_dir(&parent).unwrap();
            disk::set_permissions(&parent, disk::Permissions::from_mode(0o755)).unwrap();
            let output = parent.join("output");
            let mut identity = None;
            destination_with_gate(
                &output,
                name,
                None,
                |file| {
                    file.write_all(bytes(name, archive)).unwrap();
                    Ok(())
                },
                |at, stage| {
                    if at == Gate::AfterMkdir || at == Gate::BeforePublish {
                        assert_eq!(stage.parent(), Some(base.as_path()));
                        assert!(!output.exists());
                        assert!(!stage.join("incomplete").exists());
                    }
                    if at == Gate::BeforePublish {
                        identity = Some((
                            disk::metadata(stage)?.ino(),
                            disk::metadata(stage.join(name))?.ino(),
                        ));
                    }
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                (
                    disk::metadata(&output).unwrap().ino(),
                    disk::metadata(output.join(name)).unwrap().ino()
                ),
                identity.unwrap()
            );
            assert_eq!(disk::read(output.join(name)).unwrap(), bytes(name, archive));
            assert_eq!(disk::read_dir(&base).unwrap().count(), 1);
            remove_output(&output, name);
            disk::remove_dir(parent).unwrap();
            disk::remove_dir(base).unwrap();
        }
    }

    #[test]
    fn preexisting_and_last_barrier_colliders_are_never_adopted_or_removed() {
        check_colliders(&OPAQUE_ARCHIVE);
    }

    #[test]
    #[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
    fn preexisting_and_last_barrier_colliders_are_never_adopted_or_removed_with_exact_100k_archive()
    {
        check_colliders(&exact_fixture::load());
    }

    fn check_colliders(archive: &[u8]) {
        for name in ["archive.lfar", "report.html"] {
            for kind in ["file", "symlink", "empty", "nonempty"] {
                for late in [false, true] {
                    let base = base();
                    let output = base.join("output");
                    let target = base.join("symlink-target");
                    let create = || -> std::io::Result<()> {
                        match kind {
                            "file" => disk::write(&output, b"unowned"),
                            "symlink" => {
                                disk::write(&target, b"target")?;
                                std::os::unix::fs::symlink(&target, &output)
                            }
                            "empty" => disk::create_dir(&output),
                            _ => {
                                disk::create_dir(&output)?;
                                disk::write(output.join("user-data"), b"unowned")
                            }
                        }
                    };
                    if !late {
                        create().unwrap();
                    }
                    let mut inode = (!late).then(|| disk::symlink_metadata(&output).unwrap().ino());
                    assert_eq!(
                        destination_with_gate(
                            &output,
                            name,
                            None,
                            |file| {
                                assert!(late);
                                file.write_all(bytes(name, archive)).unwrap();
                                Ok(())
                            },
                            |at, _| {
                                if at == Gate::BeforePublish {
                                    create()?;
                                    inode = Some(disk::symlink_metadata(&output)?.ino());
                                }
                                Ok(())
                            }
                        ),
                        Err(Error("ARCHIVE_DESTINATION_EXISTS"))
                    );
                    assert_eq!(
                        disk::symlink_metadata(&output).unwrap().ino(),
                        inode.unwrap()
                    );
                    match kind {
                        "file" => {
                            assert_eq!(disk::read(&output).unwrap(), b"unowned");
                            disk::remove_file(&output).unwrap();
                        }
                        "symlink" => {
                            assert_eq!(disk::read(&output).unwrap(), b"target");
                            disk::remove_file(&output).unwrap();
                            disk::remove_file(target).unwrap();
                        }
                        "empty" => disk::remove_dir(&output).unwrap(),
                        _ => {
                            assert_eq!(disk::read(output.join("user-data")).unwrap(), b"unowned");
                            remove_output(&output, "user-data");
                        }
                    }
                    empty(&base);
                    disk::remove_dir(base).unwrap();
                }
            }
        }
    }

    #[test]
    fn public_replacement_before_sync_error_preserves_replacement_and_complete_orphan() {
        check_public_replacement(&OPAQUE_ARCHIVE);
    }

    #[test]
    #[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
    fn public_replacement_before_sync_error_preserves_replacement_and_complete_orphan_with_exact_100k_archive()
     {
        check_public_replacement(&exact_fixture::load());
    }

    fn check_public_replacement(archive: &[u8]) {
        for name in ["archive.lfar", "report.html"] {
            let base = base();
            let output = base.join("output");
            let moved = base.join("complete-moved");
            assert_eq!(
                destination_with_gate(
                    &output,
                    name,
                    None,
                    |file| {
                        file.write_all(bytes(name, archive)).unwrap();
                        Ok(())
                    },
                    |at, _| {
                        assert!(!matches!(
                            at,
                            Gate::BeforeCleanup | Gate::BeforeUnlink | Gate::BeforeRmdir
                        ));
                        if at == Gate::Published {
                            disk::rename(&output, &moved)?;
                            disk::create_dir(&output)?;
                            disk::write(output.join("user-data"), b"replacement")?;
                            return Err(std::io::Error::from_raw_os_error(28));
                        }
                        Ok(())
                    }
                ),
                Err(Error("ARCHIVE_PUBLICATION_UNCERTAIN"))
            );
            assert_eq!(disk::read(moved.join(name)).unwrap(), bytes(name, archive));
            assert_eq!(
                disk::read(output.join("user-data")).unwrap(),
                b"replacement"
            );
            remove_output(&moved, name);
            remove_output(&output, "user-data");
            empty(&base);
            disk::remove_dir(base).unwrap();
        }
    }

    #[test]
    fn private_protection_loss_retains_residue_and_cleanup_only_addresses_private_names() {
        for name in ["archive.lfar", "report.html"] {
            for fault in [Gate::BeforeCleanup, Gate::BeforeUnlink, Gate::BeforeRmdir] {
                let base = base();
                let output = base.join("output");
                let mut residue = None;
                assert_eq!(
                    destination_with_gate(
                        &output,
                        name,
                        None,
                        |file| {
                            file.write_all(b"partial").unwrap();
                            Err(Error("ARCHIVE_IO"))
                        },
                        |at, stage| {
                            if matches!(
                                at,
                                Gate::BeforeCleanup | Gate::BeforeUnlink | Gate::BeforeRmdir
                            ) {
                                assert_eq!(stage.parent(), Some(base.as_path()));
                                assert!(!output.exists());
                            }
                            if at == fault {
                                residue = Some(stage.to_owned());
                                disk::set_permissions(&base, disk::Permissions::from_mode(0o777))?;
                            }
                            Ok(())
                        }
                    ),
                    Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"))
                );
                let residue = residue.unwrap();
                assert!(residue.exists());
                disk::set_permissions(&base, disk::Permissions::from_mode(0o700)).unwrap();
                if fault != Gate::BeforeRmdir {
                    assert_eq!(disk::read(residue.join(name)).unwrap(), b"partial");
                    disk::remove_file(residue.join(name)).unwrap();
                }
                disk::remove_dir(residue).unwrap();
                empty(&base);
                disk::remove_dir(base).unwrap();
            }
        }
    }

    #[test]
    fn missing_anchor_symlink_and_source_containment_refuse_before_mutation() {
        // Private configured scratch ancestors would make this a positive.
        let output = Path::new("/tmp").join(format!(
            "archive-no-anchor-{}",
            crate::workspace::event_id("command").unwrap()
        ));
        assert_eq!(
            destination(&output, "archive.lfar", |_| panic!("preflight")),
            Err(Error("ARCHIVE_PRIVATE_ANCHOR_REQUIRED"))
        );
        assert!(!output.exists());
        let base = base();
        let source = base.join("source");
        disk::create_dir(&source).unwrap();
        assert_eq!(
            destination_excluding(
                &source.join("output"),
                "archive.lfar",
                Some(&source),
                |_| panic!("source")
            ),
            Err(Error("INVALID_ARCHIVE_DESTINATION"))
        );
        let link = base.join("link");
        std::os::unix::fs::symlink(&source, &link).unwrap();
        assert_eq!(
            destination(&link.join("output"), "report.html", |_| panic!("symlink")),
            Err(Error("INVALID_ARCHIVE_DESTINATION"))
        );
        empty(&source);
        disk::remove_file(link).unwrap();
        disk::remove_dir(source).unwrap();
        disk::remove_dir(base).unwrap();
    }

    #[test]
    fn extended_default_acl_and_unsafe_filesystem_refuse_before_staging() {
        // No private ancestor may serve as a fallback after the ACL refusal.
        let base = base_under(Path::new("/tmp"));
        let anchor = open_directory(&base).unwrap();
        // Linux POSIX default ACL: owner rwx, named other UID rwx, group ---,
        // mask rwx, other ---. Mode stays 0700; the ACL check must still refuse.
        let mut acl = 2u32.to_le_bytes().to_vec();
        for (tag, permissions, id) in [
            (1u16, 7u16, u32::MAX),
            (2, 7, 65534),
            (4, 0, u32::MAX),
            (16, 7, u32::MAX),
            (32, 0, u32::MAX),
        ] {
            acl.extend(tag.to_le_bytes());
            acl.extend(permissions.to_le_bytes());
            acl.extend(id.to_le_bytes());
        }
        fs::fsetxattr(
            &anchor,
            "system.posix_acl_default",
            &acl,
            fs::XattrFlags::empty(),
        )
        .unwrap();
        assert_eq!(disk::metadata(&base).unwrap().mode() & 0o777, 0o700);
        assert_eq!(
            destination(&base.join("output"), "report.html", |_| panic!(
                "ACL preflight"
            )),
            Err(Error("ARCHIVE_PRIVATE_ANCHOR_REQUIRED"))
        );
        empty(&base);
        fs::fremovexattr(&anchor, "system.posix_acl_default").unwrap();
        disk::remove_dir(base).unwrap();

        // A known-unsafe filesystem (injected NFS) refuses before staging, even
        // with a private parent.
        let other = self::base();
        let nfs = fs::FsWord::from(0x6969_u32);
        assert_eq!(
            storage_capability::with_injected_type(nfs, || destination(
                &other.join("output"),
                "archive.lfar",
                |_| panic!("filesystem preflight")
            )),
            Err(Error("UNSUPPORTED_FILESYSTEM"))
        );
        empty(&other);
        disk::remove_dir(other).unwrap();

        // tmpfs is an admitted local filesystem: no identity pin remains.
        let shm = Path::new("/dev/shm");
        if disk::metadata(shm).is_ok_and(|m| m.is_dir()) {
            let other = base_under(shm);
            let output = other.join("output");
            destination(&output, "archive.lfar", |file| {
                file.write_all(b"tmpfs").map_err(|_| Error("ARCHIVE_IO"))
            })
            .unwrap();
            assert_eq!(disk::read(output.join("archive.lfar")).unwrap(), b"tmpfs");
            disk::remove_file(output.join("archive.lfar")).unwrap();
            disk::remove_dir(output).unwrap();
            disk::remove_dir(other).unwrap();
        }
    }

    #[test]
    fn concurrent_exporters_have_one_winner_and_no_loser_deletion() {
        for name in ["archive.lfar", "report.html"] {
            let base = base();
            let output = base.join("output");
            let barrier = Arc::new(Barrier::new(2));
            let jobs: Vec<_> = [b"first".as_slice(), b"second".as_slice()]
                .into_iter()
                .map(|body| {
                    let output = output.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        destination_with_gate(
                            &output,
                            name,
                            None,
                            |file| {
                                file.write_all(body).unwrap();
                                Ok(())
                            },
                            |at, _| {
                                if at == Gate::BeforePublish {
                                    barrier.wait();
                                }
                                Ok(())
                            },
                        )
                    })
                })
                .collect();
            let results: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
            assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
            assert_eq!(
                results
                    .iter()
                    .filter(|r| **r == Err(Error("ARCHIVE_DESTINATION_EXISTS")))
                    .count(),
                1
            );
            assert!(matches!(
                disk::read(output.join(name)).unwrap().as_slice(),
                b"first" | b"second"
            ));
            assert_eq!(disk::read_dir(&base).unwrap().count(), 1);
            remove_output(&output, name);
            disk::remove_dir(base).unwrap();
        }
    }
}
