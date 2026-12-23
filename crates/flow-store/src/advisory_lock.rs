//! Advisory `flock` locks with an explicit release.
//!
//! A `flock` lock belongs to the open file description, not to the
//! descriptor or the process. When any thread of this process spawns a
//! child, the child receives a copy of the whole descriptor table (glibc
//! `posix_spawn` clones with `CLONE_VM | CLONE_VFORK` but without
//! `CLONE_FILES`, and the `fork` fallback copies it too). The copies stay
//! open until the child's `exec` closes the close-on-exec ones. Closing our
//! descriptor during that window leaves the description, and so the lock,
//! alive. A later acquire on a fresh description, by this process or by
//! another one, is then refused although no owner holds the lock.
//!
//! [`Locked`] releases with `LOCK_UN` before the descriptor is closed. That
//! unlocks the description itself, whatever copies a pending child still
//! holds, so a later acquire is refused only by a real holder. Acquisition
//! is unchanged: a nonblocking `flock` on a description opened by the
//! caller. Exclusion against other processes and against other
//! descriptions in this process is the kernel's, as before; only the
//! release stops depending on unrelated children reaching `exec`.
use std::{borrow::Borrow, fs::File, fs::TryLockError, ops::Deref};

/// A file description locked by this value until it is dropped.
///
/// Never wrap a description that something else also locks: the release
/// unlocks the description for every descriptor that refers to it.
pub(crate) struct Locked<F: Borrow<File>>(F);

impl<F: Borrow<File>> Locked<F> {
    pub(crate) fn exclusive(file: F) -> Result<Self, TryLockError> {
        file.borrow().try_lock()?;
        Ok(Self(file))
    }

    pub(crate) fn shared(file: F) -> Result<Self, TryLockError> {
        file.borrow().try_lock_shared()?;
        Ok(Self(file))
    }
}

impl<F: Borrow<File>> Deref for Locked<F> {
    type Target = File;

    fn deref(&self) -> &File {
        self.0.borrow()
    }
}

impl<F: Borrow<File>> Drop for Locked<F> {
    fn drop(&mut self) {
        // `LOCK_UN` on a description this value locked cannot block. If it
        // fails, closing the last copy still releases the lock as before.
        let _ = self.0.borrow().unlock();
    }
}

#[cfg(test)]
#[path = "advisory_lock_tests.rs"]
pub(crate) mod tests;
