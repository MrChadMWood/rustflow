//! Inactive copy and fresh-incarnation activation of native SQLite metadata.

use super::*;
use rusqlite::backup::{Backup, StepResult};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
    time::Instant,
};

impl SqliteTaskStore {
    /// Fence this file against further native writes. Does not stop user code
    /// or fence another independently writable copy.
    pub fn deactivate(&mut self) -> Result<()> {
        self.write(|tx, _| {
            tx.execute("UPDATE deployment SET active = 0 WHERE singleton = 1", [])?;
            Ok(())
        })
    }

    /// Copy an already inactive database into a fresh path, validate the copied
    /// metadata, and publish without replacing an existing destination.
    /// The destination's parent must be trusted and already provisioned.
    pub fn restore_inactive(source: &Path, destination: &Path) -> Result<Self> {
        let mut source = Self::open(source)?;
        let snapshot = source
            .conn
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        let active: bool = snapshot.query_row(
            "SELECT active FROM deployment WHERE singleton = 1",
            [],
            |r| r.get(0),
        )?;
        if active {
            return Err(Rejection::Conflict.into());
        }

        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let suffix: String =
            snapshot.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
        let dir = parent.join(format!(".rustflow-restore-{suffix}"));
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(CommandError::Io)?;
        let stage = Stage(dir);
        let file = stage.0.join("store");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&file)
            .map_err(CommandError::Io)?;
        let mut copy = connect(&file)?;
        {
            let backup = Backup::new(&snapshot, &mut copy)?;
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if Instant::now() >= deadline {
                    return Err(CommandError::Io(std::io::Error::from(
                        std::io::ErrorKind::TimedOut,
                    )));
                }
                match backup.step(128)? {
                    StepResult::Done => break,
                    StepResult::More => (),
                    _ => std::thread::sleep(Duration::from_millis(5)),
                }
            }
        }
        snapshot.commit()?;
        if copy.query_row(
            "SELECT active FROM deployment WHERE singleton = 1",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(CommandError::Format);
        }
        validate_history(&copy)?;
        let mode: String = copy.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        check_wal(&mode)?;
        copy.close().map_err(|(_, error)| error)?;
        // Publishing only the main file is safe only after SQLite cleanly closes
        // its private destination and no journal sidecar remains.
        for name in ["store-wal", "store-shm", "store-journal"] {
            if stage.0.join(name).try_exists().map_err(CommandError::Io)? {
                return Err(CommandError::Format);
            }
        }
        fs::File::open(&file)
            .and_then(|f| f.sync_all())
            .map_err(CommandError::Io)?;
        fs::hard_link(&file, destination).map_err(CommandError::Io)?;
        fs::File::open(parent)
            .and_then(|f| f.sync_all())
            .map_err(CommandError::Io)?;
        Self::open(destination)
    }

    /// Deliberately activate an inactive file with a fresh incarnation. An old
    /// handle remains fenced; reopen the file to use the new authority.
    pub fn activate_restored(&mut self) -> Result<Deployment> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active: Option<bool> = tx
            .query_row(
                "SELECT active FROM deployment WHERE singleton = 1
            AND namespace = ?1 AND incarnation = ?2",
                params![self.deployment.namespace, self.deployment.incarnation],
                |r| r.get(0),
            )
            .optional()?;
        if active != Some(false) {
            return Err(Rejection::Conflict.into());
        }
        validate_history(&tx)?;
        // A snapshot cannot prove a prior worker stopped or an effect did not
        // happen. Preserve the epochs, attempt identity and historical results.
        tx.execute(
            "UPDATE attempt SET state = 'held' WHERE state = 'dispatch'",
            [],
        )?;
        tx.execute("UPDATE invocation SET state = 'held' WHERE state = 'claimed' OR (state = 'ready' AND epoch > 0)", [])?;
        let incarnation: String = tx.query_row(
            "UPDATE deployment SET incarnation = lower(hex(randomblob(16))), active = 1
            WHERE singleton = 1 RETURNING incarnation",
            [],
            |r| r.get(0),
        )?;
        tx.execute("INSERT INTO deployment_history VALUES (?1)", [&incarnation])?;
        tx.commit()?;
        Ok(Deployment {
            namespace: self.deployment.namespace.clone(),
            incarnation,
        })
    }
}

fn validate_history(conn: &Connection) -> Result<()> {
    let check: String = conn.query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))?;
    let mut foreign = conn.prepare("PRAGMA foreign_key_check")?;
    if check != "ok" || foreign.query([])?.next()?.is_some() {
        return Err(CommandError::Format);
    }
    let bad: bool = conn.query_row("SELECT EXISTS(
        SELECT 1 FROM invocation i WHERE i.epoch != coalesce((SELECT max(a.epoch) FROM attempt a
            WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task)), 0)
        OR (i.state = 'claimed') != EXISTS(SELECT 1 FROM attempt a
            WHERE (a.run, a.revision, a.task, a.epoch) = (i.run, i.revision, i.task, i.epoch) AND a.state = 'dispatch')
        OR (i.state = 'accepted') != EXISTS(SELECT 1 FROM accepted a
            WHERE (a.run, a.revision, a.task, a.epoch) = (i.run, i.revision, i.task, i.epoch))
        UNION ALL SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
            WHERE t.state != 'accepted' OR NOT EXISTS(SELECT 1 FROM outcome_outbox o WHERE o.commit_id = a.commit_id)
        UNION ALL SELECT 1 FROM attempt a JOIN invocation i USING (run, revision, task)
            WHERE (a.state = 'dispatch' AND (i.state != 'claimed' OR a.epoch != i.epoch))
               OR (a.state = 'accepted' AND (i.state != 'accepted' OR a.epoch != i.epoch))
        UNION ALL SELECT 1 FROM attempt a JOIN worker w ON w.incarnation = a.worker WHERE w.deployment != a.deployment
        UNION ALL SELECT 1 FROM worker w WHERE NOT EXISTS(SELECT 1 FROM deployment_history h WHERE h.incarnation = w.deployment)
        UNION ALL SELECT 1 FROM deployment d WHERE NOT EXISTS(SELECT 1 FROM deployment_history h WHERE h.incarnation = d.incarnation)
    )", [], |r| r.get(0))?;
    if bad {
        return Err(CommandError::Format);
    }
    Ok(())
}

struct Stage(PathBuf);

impl Drop for Stage {
    fn drop(&mut self) {
        for name in ["store", "store-journal", "store-wal", "store-shm"] {
            let _ = fs::remove_file(self.0.join(name));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

#[cfg(test)]
mod tests;
