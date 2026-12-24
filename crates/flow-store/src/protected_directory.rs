//! Multi-file native backup publication. The destination policy is shared with
//! archive publication; only private, recorded inodes are cleanup targets.
use super::*;
use std::collections::BTreeMap;

#[cfg(test)]
type Control = Box<dyn FnMut(&str, &Path) -> Result<(), Error>>;
#[cfg(test)]
thread_local! {
    static CONTROL: std::cell::RefCell<Option<Control>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
pub(crate) fn with_control<T>(control: Control, run: impl FnOnce() -> T) -> T {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            CONTROL.with(|slot| *slot.borrow_mut() = None);
        }
    }
    CONTROL.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(control);
    });
    let _clear = Clear;
    run()
}
fn control(_phase: &str, _path: &Path) -> Result<(), Error> {
    #[cfg(test)]
    CONTROL.with(|slot| {
        if let Some(control) = slot.borrow_mut().as_mut() {
            control(_phase, _path)
        } else {
            Ok(())
        }
    })?;
    Ok(())
}

pub(crate) struct Stage {
    root: File,
    path: PathBuf,
    files: BTreeMap<String, Stat>,
    directories: BTreeMap<String, (File, Stat)>,
    maximum: usize,
}

impl Stage {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    fn parent(&self, name: &str) -> Result<(&File, String), Error> {
        let parts: Vec<_> = name.split('/').collect();
        if parts.len() > 2
            || parts
                .iter()
                .any(|p| p.is_empty() || *p == "." || *p == "..")
        {
            return Err(Error("INVALID_BACKUP_PATH"));
        }
        match parts.as_slice() {
            [leaf] => Ok((&self.root, (*leaf).to_owned())),
            [directory, leaf] => Ok((
                &self
                    .directories
                    .get(*directory)
                    .ok_or(Error("INVALID_BACKUP_PATH"))?
                    .0,
                (*leaf).to_owned(),
            )),
            _ => Err(Error("INVALID_BACKUP_PATH")),
        }
    }

    pub(crate) fn directory(&mut self, name: &str) -> Result<(), Error> {
        if !matches!(name, "task-logs-v1" | "task-logs-v2") {
            return Err(Error("INVALID_BACKUP_PATH"));
        }
        if self.directories.contains_key(name) {
            return Ok(());
        }
        fs::mkdirat(&self.root, name, Mode::from_raw_mode(0o700))
            .map_err(|_| Error("ARCHIVE_IO"))?;
        let file = File::from(
            fs::openat(&self.root, name, DIRECTORY, Mode::empty())
                .map_err(|_| Error("ARCHIVE_IO"))?,
        );
        let stat = fs::fstat(&file).map_err(|_| Error("ARCHIVE_IO"))?;
        self.directories.insert(name.to_owned(), (file, stat));
        Ok(())
    }

    pub(crate) fn create(&mut self, name: &str) -> Result<File, Error> {
        if self.files.len() >= self.maximum || self.files.contains_key(name) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let (parent, leaf) = self.parent(name)?;
        let file = File::from(
            fs::openat(
                parent,
                leaf.as_str(),
                OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
            .map_err(|_| Error("ARCHIVE_IO"))?,
        );
        let stat = fs::fstat(&file).map_err(|_| Error("ARCHIVE_IO"))?;
        self.files.insert(name.to_owned(), stat);
        Ok(file)
    }

    pub(crate) fn write(&mut self, name: &str, bytes: &[u8]) -> Result<(), Error> {
        let mut file = self.create(name)?;
        file.write_all(bytes)
            .and_then(|()| file.sync_all())
            .map_err(|_| Error("ARCHIVE_IO"))
    }

    fn verify(&self) -> Result<(), Error> {
        use std::os::fd::AsRawFd;
        if !private(&self.root) {
            return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
        }
        for (name, (file, owned)) in &self.directories {
            if !private(file)
                || !same(
                    owned,
                    &fs::statat(&self.root, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                        .map_err(|_| Error("ARCHIVE_IO"))?,
                )
            {
                return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
            }
        }
        for (name, owned) in &self.files {
            let (parent, leaf) = self.parent(name)?;
            let named = fs::statat(parent, leaf.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|_| Error("ARCHIVE_IO"))?;
            if !same(owned, &named)
                || named.st_nlink != 1
                || named.st_mode & 0o777 != 0o600
                || named.st_uid != rustix::process::geteuid().as_raw()
            {
                return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
            }
        }
        // No untracked SQLite sidecar, foreign file or incomplete child may be
        // published or adopted for cleanup merely because its directory is ours.
        for (prefix, root) in std::iter::once(("", &self.root)).chain(
            self.directories
                .iter()
                .map(|(name, (file, _))| (name.as_str(), file)),
        ) {
            let mut count = 0usize;
            for entry in std::fs::read_dir(format!("/proc/self/fd/{}", root.as_raw_fd()))
                .map_err(|_| Error("ARCHIVE_IO"))?
            {
                count = count
                    .checked_add(1)
                    .filter(|n| *n <= self.maximum + 2)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                let name = entry
                    .map_err(|_| Error("ARCHIVE_IO"))?
                    .file_name()
                    .into_string()
                    .map_err(|_| Error("ARCHIVE_DESTINATION_CHANGED"))?;
                let full = if prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{prefix}/{name}")
                };
                if !self.files.contains_key(&full)
                    && !(prefix.is_empty() && self.directories.contains_key(&name))
                {
                    return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
                }
            }
        }
        Ok(())
    }

    fn cleanup(&self) -> Result<(), Error> {
        self.verify()
            .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
        for name in self.files.keys() {
            let (parent, leaf) = self.parent(name)?;
            let actual = fs::statat(parent, leaf.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
            if !private(parent)
                || !same(
                    self.files
                        .get(name)
                        .ok_or(Error("ARCHIVE_CLEANUP_INCOMPLETE"))?,
                    &actual,
                )
            {
                return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
            }
            fs::unlinkat(parent, leaf.as_str(), AtFlags::empty())
                .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
        }
        for name in self.directories.keys() {
            fs::unlinkat(&self.root, name.as_str(), AtFlags::REMOVEDIR)
                .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
        }
        Ok(())
    }
}

pub(crate) fn directory<T>(
    path: &Path,
    excluded: &Path,
    maximum_files: usize,
    write: impl FnOnce(&mut Stage) -> Result<T, Error>,
) -> Result<T, Error> {
    let target = Destination::open(path, Some(excluded))?;
    let name = format!(
        ".rustflow-backup-{}",
        crate::workspace::event_id("command")?
    );
    fs::mkdirat(&target.anchor, name.as_str(), Mode::from_raw_mode(0o700))
        .map_err(|_| Error("ARCHIVE_IO"))?;
    let root = File::from(
        fs::openat(&target.anchor, name.as_str(), DIRECTORY, Mode::empty())
            .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?,
    );
    let owned = fs::fstat(&root).map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
    let mut stage = Stage {
        root,
        path: target.anchor_path.join(&name),
        files: BTreeMap::new(),
        directories: BTreeMap::new(),
        maximum: maximum_files,
    };
    let mut published = false;
    let result = (|| {
        stage.verify()?;
        let result = write(&mut stage)?;
        control("after_write", stage.path())?;
        stage.verify()?;
        for (file, _) in stage.directories.values() {
            fs::fsync(file).map_err(|_| Error("ARCHIVE_IO"))?;
        }
        fs::fsync(&stage.root).map_err(|_| Error("ARCHIVE_IO"))?;
        if !private(&target.anchor)
            || !same(
                &owned,
                &fs::statat(&target.anchor, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(|_| Error("ARCHIVE_IO"))?,
            )
        {
            return Err(Error("ARCHIVE_DESTINATION_CHANGED"));
        }
        control("before_publish", stage.path())?;
        fs::renameat_with(
            &target.anchor,
            name.as_str(),
            &target.parent,
            &target.leaf,
            RenameFlags::NOREPLACE,
        )
        .map_err(|e| {
            if e == rustix::io::Errno::EXIST {
                Error("ARCHIVE_DESTINATION_EXISTS")
            } else if crate::storage_capability::unsupported_operation(e) {
                crate::storage_capability::UNSUPPORTED
            } else {
                Error("ARCHIVE_IO")
            }
        })?;
        published = true;
        control("published", path).map_err(|_| Error("ARCHIVE_PUBLICATION_UNCERTAIN"))?;
        fs::fsync(&target.anchor)
            .and_then(|()| fs::fsync(&target.parent))
            .map_err(|_| Error("ARCHIVE_PUBLICATION_UNCERTAIN"))?;
        if !same(
            &owned,
            &fs::statat(&target.parent, &target.leaf, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|_| Error("ARCHIVE_PUBLICATION_UNCERTAIN"))?,
        ) {
            return Err(Error("ARCHIVE_PUBLICATION_UNCERTAIN"));
        }
        Ok(result)
    })();
    if result.is_err() && !published {
        if !private(&target.anchor)
            || !same(
                &owned,
                &fs::statat(&target.anchor, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?,
            )
        {
            return Err(Error("ARCHIVE_CLEANUP_INCOMPLETE"));
        }
        stage.cleanup()?;
        fs::unlinkat(&target.anchor, name.as_str(), AtFlags::REMOVEDIR)
            .map_err(|_| Error("ARCHIVE_CLEANUP_INCOMPLETE"))?;
    }
    result
}
