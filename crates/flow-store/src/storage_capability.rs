//! Documented local storage capabilities. Admission no longer names a machine,
//! architecture or filesystem identity. A store directory is admitted unless its
//! filesystem is a known-unsafe kind (below); every operation the store relies
//! on is then checked by its own syscall result, and an unsupported operation
//! refuses with the same code instead of degrading.
//!
//! Required capabilities, all Linux syscalls on a local filesystem:
//! - `openat`/`openat2` with `O_NOFOLLOW`, `O_DIRECTORY` and `RESOLVE_*`;
//! - `renameat2(RENAME_NOREPLACE)` for immutable installs;
//! - `O_TMPFILE` plus `linkat` through `/proc/self/fd` for the local CAS;
//! - `fsync` of files and directories, POSIX mode/owner bits, single links;
//! - `flock` and shared `mmap` for SQLite WAL and its `-shm` index;
//! - `fstatvfs` free-space accounting.
//!
//! Durability is the mount's: tmpfs or ramfs content lasts only as long as the
//! mount. This module does not attest power-loss durability of any device.
use flow_model::Error;
use rustix::{fd::AsFd, fs, io::Errno};

pub(crate) const UNSUPPORTED: Error = Error("UNSUPPORTED_FILESYSTEM");

/// `statfs` `f_type` values (linux/magic.h and the filesystems' sources) whose
/// semantics the local store cannot rely on. Network and FUSE filesystems do not
/// give SQLite WAL a coherent shared-memory index or reliable POSIX locks across
/// clients; FAT-family and NTFS mounts lack the owner/mode/link semantics.
const REFUSED: &[(u32, &str)] = &[
    (0x0000_6969, "nfs"),
    (0x0000_517b, "smb"),
    (0xff53_4d42, "cifs"),
    (0xfe53_4d42, "smb2"),
    (0x6573_5546, "fuse"),
    (0x0102_1997, "9p"),
    (0x00c3_6400, "ceph"),
    (0x5346_414f, "afs"),
    (0x6b41_4653, "kafs"),
    (0x7375_7245, "coda"),
    (0x0000_564c, "ncp"),
    (0x0bd0_0bd0, "lustre"),
    (0x4750_4653, "gpfs"),
    (0x0000_4d44, "vfat"),
    (0x2011_bab0, "exfat"),
    (0x5346_544e, "ntfs"),
];

/// Normalize the platform `f_type` word to its 32-bit Linux magic value.
fn magic(f_type: fs::FsWord) -> u32 {
    f_type as u64 as u32
}

/// The refused filesystem kind for one `f_type`, if any.
pub(crate) fn refused_kind(f_type: fs::FsWord) -> Option<&'static str> {
    let value = magic(f_type);
    REFUSED
        .iter()
        .find(|(known, _)| *known == value)
        .map(|(_, kind)| *kind)
}

pub(crate) fn admit_type(f_type: fs::FsWord, refusal: Error) -> Result<(), Error> {
    match refused_kind(f_type) {
        Some(_) => Err(refusal),
        None => Ok(()),
    }
}

#[cfg(test)]
thread_local! {
    /// Test-only injected `f_type` for every filesystem query on this thread.
    static INJECTED: std::cell::Cell<Option<fs::FsWord>> = const { std::cell::Cell::new(None) };
}

/// Run `body` as if every store filesystem on this thread reported `f_type`.
#[cfg(test)]
pub(crate) fn with_injected_type<T>(f_type: fs::FsWord, body: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            INJECTED.with(|cell| cell.set(None));
        }
    }
    INJECTED.with(|cell| cell.set(Some(f_type)));
    let _reset = Reset;
    body()
}

/// The `statfs` `f_type` of the filesystem holding `fd`.
pub(crate) fn filesystem_type(fd: impl AsFd) -> Result<fs::FsWord, Errno> {
    #[cfg(test)]
    if let Some(injected) = INJECTED.with(std::cell::Cell::get) {
        return Ok(injected);
    }
    fs::fstatfs(fd).map(|info| info.f_type)
}

/// Admit the filesystem holding `fd`.
pub(crate) fn admit(fd: impl AsFd, refusal: Error, io: Error) -> Result<(), Error> {
    admit_type(filesystem_type(fd).map_err(|_| io)?, refusal)
}

/// A capability syscall result that means the filesystem lacks the operation
/// (for example `renameat2` flags or `O_TMPFILE`), not a transient I/O error.
pub(crate) fn unsupported_operation(error: Errno) -> bool {
    matches!(error, Errno::INVAL | Errno::OPNOTSUPP | Errno::NOSYS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::DirBuilderExt;

    const ADMITTED: &[(u32, &str)] = &[
        (0x9123_683e, "btrfs"),
        (0x0000_ef53, "ext4"),
        (0x5846_5342, "xfs"),
        (0x0102_1994, "tmpfs"),
        (0x8584_58f6, "ramfs"),
        (0x794c_7630, "overlayfs"),
        (0xf2f5_2010, "f2fs"),
        (0x2fc1_2fc1, "zfs"),
    ];

    #[test]
    fn known_unsafe_filesystems_refuse_with_the_supplied_code() {
        for (value, kind) in REFUSED {
            let injected = fs::FsWord::from(*value);
            assert_eq!(refused_kind(injected), Some(*kind));
            assert_eq!(
                admit_type(injected, UNSUPPORTED),
                Err(UNSUPPORTED),
                "{kind}"
            );
            let artifact = Error("UNSUPPORTED_ARTIFACT_FILESYSTEM");
            assert_eq!(admit_type(injected, artifact), Err(artifact), "{kind}");
        }
    }

    #[test]
    fn local_filesystems_are_admitted_without_an_identity_pin() {
        for (value, kind) in ADMITTED {
            let injected = fs::FsWord::from(*value);
            assert_eq!(refused_kind(injected), None, "{kind}");
            assert_eq!(admit_type(injected, UNSUPPORTED), Ok(()), "{kind}");
        }
    }

    #[test]
    fn sign_extended_words_normalize_to_the_linux_magic() {
        // A 32-bit signed f_type reports CIFS as a negative word.
        let signed = i64::from(0xff53_4d42_u32 as i32);
        assert_eq!(refused_kind(signed as fs::FsWord), Some("cifs"));
    }

    #[test]
    fn the_real_scratch_filesystems_are_admitted() {
        for path in [std::env::temp_dir(), "/dev/shm".into()] {
            let Ok(dir) = std::fs::File::open(&path) else {
                continue;
            };
            let f_type = filesystem_type(&dir).unwrap();
            assert_eq!(
                admit(&dir, UNSUPPORTED, Error("STORAGE_IO")),
                admit_type(f_type, UNSUPPORTED)
            );
            assert_eq!(refused_kind(f_type), None, "{path:?}");
        }
    }

    #[test]
    fn injection_is_scoped_to_the_body() {
        let dir = std::fs::File::open(std::env::temp_dir()).unwrap();
        let nfs = fs::FsWord::from(0x6969_u32);
        assert_eq!(
            with_injected_type(nfs, || admit(&dir, UNSUPPORTED, Error("STORAGE_IO"))),
            Err(UNSUPPORTED)
        );
        assert_eq!(filesystem_type(&dir), fs::fstatfs(&dir).map(|i| i.f_type));
    }

    #[test]
    fn only_missing_operations_map_to_capability_refusal() {
        for errno in [Errno::INVAL, Errno::OPNOTSUPP, Errno::NOSYS] {
            assert!(unsupported_operation(errno));
        }
        for errno in [
            Errno::IO,
            Errno::NOSPC,
            Errno::EXIST,
            Errno::NOENT,
            Errno::ACCESS,
        ] {
            assert!(!unsupported_operation(errno));
        }
    }

    /// End-to-end admission through the real workspace and CAS entry points.
    mod entry_points {
        use super::*;
        use crate::native_artifacts::LocalArtifacts;
        use flow_model::{identity, profile::OperationalProfile};
        use std::path::Path;

        const NFS: u32 = 0x6969;
        const FUSE: u32 = 0x6573_5546;

        fn profile(label: Option<&str>) -> OperationalProfile {
            let raw = include_bytes!("../../../profiles/candidates/storage-linux.json");
            let Some(label) = label else {
                return flow_model::profile::parse(raw, true).unwrap();
            };
            let parsed = flow_model::profile::parse(raw, true).unwrap();
            let mut document = parsed.payload;
            document["target_identity"] = label.into();
            document["profile_id"] = identity::content_id("profile", &document, parsed.limits)
                .unwrap()
                .into();
            flow_model::profile::parse(&serde_json::to_vec(&document).unwrap(), true).unwrap()
        }

        fn scratch(parent: &Path, label: &str) -> std::path::PathBuf {
            crate::test_scratch::Scratch::in_dir(parent, label).retain()
        }

        fn intent() -> String {
            crate::workspace::event_id("command").unwrap()
        }

        fn injected(value: u32) -> fs::FsWord {
            fs::FsWord::from(value)
        }

        fn init_open_and_remove(parent: &Path, profile: &OperationalProfile) {
            let root = scratch(parent, "capability");
            let workspace = root.join("workspace");
            crate::initialize(&workspace, &intent(), profile).unwrap();
            drop(crate::Store::open(&workspace, profile).unwrap());
            crate::inspect(&workspace, profile).unwrap();
            std::fs::remove_dir_all(root).unwrap();
        }

        #[test]
        fn workspace_refuses_an_unsafe_filesystem_at_init_and_open() {
            let p = profile(None);
            let root = scratch(&std::env::temp_dir(), "capability-refusal");
            let workspace = root.join("workspace");
            assert_eq!(
                with_injected_type(injected(NFS), || crate::initialize(
                    &workspace,
                    &intent(),
                    &p
                )
                .map(drop)),
                Err(UNSUPPORTED)
            );
            std::fs::remove_dir_all(&root).unwrap();
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&root)
                .unwrap();
            crate::initialize(&workspace, &intent(), &p).unwrap();
            assert_eq!(
                with_injected_type(injected(FUSE), || crate::Store::open(&workspace, &p)
                    .map(drop)),
                Err(UNSUPPORTED)
            );
            drop(crate::Store::open(&workspace, &p).unwrap());
            std::fs::remove_dir_all(root).unwrap();
        }

        #[test]
        fn workspace_runs_on_tmpfs_and_the_profile_label_is_not_admission() {
            init_open_and_remove(&std::env::temp_dir(), &profile(None));
            init_open_and_remove(&std::env::temp_dir(), &profile(Some("ANY_HOST_LABEL")));
            let shm = Path::new("/dev/shm");
            if shm.is_dir() {
                init_open_and_remove(shm, &profile(None));
            }
        }

        #[test]
        fn local_cas_refuses_an_unsafe_filesystem_and_admits_tmpfs() {
            let artifact = Error("UNSUPPORTED_ARTIFACT_FILESYSTEM");
            let namespace = crate::workspace::event_id("workspace").unwrap();
            let root = scratch(&std::env::temp_dir(), "capability-cas");
            assert_eq!(
                with_injected_type(injected(FUSE), || LocalArtifacts::initialize(
                    &root, &namespace
                )
                .map(drop)),
                Err(artifact)
            );
            assert!(std::fs::read_dir(&root).unwrap().next().is_none());
            std::fs::remove_dir(root).unwrap();
            let shm = Path::new("/dev/shm");
            if shm.is_dir() {
                let root = scratch(shm, "capability-cas");
                drop(LocalArtifacts::initialize(&root, &namespace).unwrap());
                drop(LocalArtifacts::open(&root, &namespace).unwrap());
                std::fs::remove_dir_all(root).unwrap();
            }
        }
    }
}
