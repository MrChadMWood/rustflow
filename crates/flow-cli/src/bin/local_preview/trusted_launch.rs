//! Deployment-owned launcher inputs, separate from task interpreter resolution.

use super::{Error, Result};
use rustix::process::{getegid, geteuid, getgid, getuid};
use std::{
    io::{PipeWriter, pipe},
    path::Path,
    process::{Command, Stdio},
};

pub(crate) struct TrustedLaunch<'a> {
    unshare: &'a Path,
    bootstrap_python: &'a Path,
    task_uid: u32,
    task_gid: u32,
}

impl<'a> TrustedLaunch<'a> {
    /// The caller must provision immutable trusted executables, their loader,
    /// libraries and path components, the fixed mapping helpers, and dedicated
    /// subordinate IDs. Absolute paths alone do not establish this trust.
    #[allow(dead_code, reason = "internal provisioning seam; no public selector")]
    pub(crate) fn provision(
        unshare: &'a Path,
        bootstrap_python: &'a Path,
        task_uid: u32,
        task_gid: u32,
    ) -> Result<Self> {
        if !unshare.is_absolute()
            || !bootstrap_python.is_absolute()
            || [task_uid, task_gid]
                .iter()
                .any(|id| *id == 0 || *id == u32::MAX)
        {
            return Err(Error::Child);
        }
        Ok(Self {
            unshare,
            bootstrap_python,
            task_uid,
            task_gid,
        })
    }

    pub(super) fn command(
        &self,
        python: &Path,
        module: &str,
        socket_mode: bool,
    ) -> Result<(Command, PipeWriter)> {
        let uid = getuid();
        let gid = getgid();
        if uid.is_root()
            || uid != geteuid()
            || gid != getegid()
            || self.task_uid == uid.as_raw()
            || self.task_gid == gid.as_raw()
            || !python.is_absolute()
            || python == self.bootstrap_python
        {
            return Err(Error::Child);
        }
        let (owner_read, owner_write) = pipe().map_err(|_| Error::Child)?;
        let mut cmd = Command::new(self.unshare);
        cmd.env_clear()
            .args(["--map-user=0", "--map-group=0"])
            .arg(format!("--map-users=1:{}:1", self.task_uid))
            .arg(format!("--map-groups=1:{}:1", self.task_gid))
            .args(["--pid", "--fork", "--kill-child=KILL", "--"])
            .arg(self.bootstrap_python)
            .args(["-I", "-S", "-c", include_str!("trusted_launch.py")])
            .args(
                [uid.as_raw(), gid.as_raw(), self.task_uid, self.task_gid].map(|id| id.to_string()),
            )
            .arg(python)
            .arg(module)
            .args(socket_mode.then_some(super::STAGE_ARG))
            .env("PATH", "/usr/bin:/bin") // provisioned newuidmap/newgidmap for unshare
            .env("LC_ALL", "C")
            .current_dir("/")
            // Private launch ownership, not task stderr. Only the caller owns
            // the CLOEXEC writer. PID 1 supplies /dev/null to the task instead.
            .stderr(Stdio::from(owner_read));
        Ok((cmd, owner_write))
    }
}
