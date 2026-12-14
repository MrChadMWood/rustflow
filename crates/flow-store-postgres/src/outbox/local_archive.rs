//! One owner-enrolled archive for a dedicated local preview database.
use super::*;
use crate::{Rejection, local_preview};
use flow_store::native_history::{PackedHistoryReferences, ordered_pack_acks};
use flow_store::native_task::{CommandError, history_scope::LocalHistoryArchive};
use std::path::Path;

enum AckSelection<'a> {
    Batch(&'a str),
    Commit(&'a str),
}

impl PostgresTasks {
    pub fn enroll_local_history(&self, root: &Path) -> Result<(), Error> {
        self.command(|tx| {
            lock_history(tx)?;
            require_unbound(tx)?;
            require_local_owner(tx, &self.deployment)?;
            if !tx
                .query_one(
                    "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)
                        AND (SELECT count(*) FROM flow_native_v1.deployment_incarnation) = 1",
                    &[],
                )?
                .try_get::<_, bool>(0)?
            {
                return Err(Rejection::Conflict.into());
            }
            let identity = tx.query_one(
                "SELECT c.system_identifier::text, d.oid::text,
                        replace(gen_random_uuid()::text, '-', '')
                 FROM pg_catalog.pg_control_system() c CROSS JOIN pg_catalog.pg_database d
                 WHERE d.datname = current_database()",
                &[],
            )?;
            let server: &str = identity.try_get(0)?;
            let database: &str = identity.try_get(1)?;
            let nonce: &str = identity.try_get(2)?;
            // Install the file marker before committing the SQL binding. If
            // interrupted here the marked archive refuses ordinary publication.
            let archive = LocalHistoryArchive::acquire(root, true).map_err(|_| Error::Invariant)?;
            let pin = archive.seal(nonce).map_err(|_| Error::Invariant)?;
            tx.batch_execute(
                "CREATE TABLE flow_native_v1.history_local_archive (
                    singleton boolean PRIMARY KEY CHECK (singleton),
                    incarnation text NOT NULL REFERENCES flow_native_v1.deployment_incarnation (id),
                    server_id text NOT NULL,
                    database_oid oid NOT NULL,
                    owner_oid oid NOT NULL,
                    archive_pin text NOT NULL
                )",
            )?;
            tx.execute(
                "INSERT INTO flow_native_v1.history_local_archive
                 VALUES (true, $1, $2, $3::text::oid, current_user::regrole::oid, $4)",
                &[&self.deployment.incarnation, &server, &database, &pin],
            )?;
            Ok(())
        })
    }

    pub fn export_local_history(
        &self,
        root: &Path,
        limit: u32,
    ) -> Result<Option<ObjectPin>, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let archive = LocalHistoryArchive::acquire(root, false).map_err(|_| Error::Invariant)?;
        let guarded = |tx: &mut Transaction<'_>| {
            lock_history(tx)?;
            require_bound_archive(tx, &self.deployment, &archive)
        };
        let batch = self.command(|tx| {
            guarded(tx)?;
            reserve_at(tx, &self.deployment, limit)
        })?;
        let Some(batch) = batch else { return Ok(None) };
        let durable = archive
            .publish(&batch, |link| {
                self.command(|tx| {
                    guarded(tx)?;
                    link().map_err(|_| Error::Invariant)
                })
                .map_err(|_| CommandError::Format)
            })
            .map_err(|_| Error::Invariant)?;
        self.command(|tx| {
            guarded(tx)?;
            acknowledge_at(tx, &self.deployment, &durable)
        })?;
        Ok(durable.batch().manifest.clone())
    }

    /// Pack only exact ACKed batches of the enrolled incarnation. Reuse
    /// the writer's archive lock and short native fence at each file link.
    pub fn pack_local_history(
        &self,
        root: &Path,
        acks: &[ObjectPin],
    ) -> Result<PackedHistoryReferences, Error> {
        let ordered = ordered_pack_acks(acks).map_err(|_| Rejection::Invalid)?;
        let archive = LocalHistoryArchive::acquire(root, false).map_err(|_| Error::Invariant)?;
        let load = |tx: &mut Transaction<'_>| {
            require_bound_archive(tx, &self.deployment, &archive)?;
            ordered
                .iter()
                .map(|(id, pin)| {
                    let batch = load_batch(tx, &self.deployment.namespace, id)?
                        .ok_or(Rejection::Conflict)?;
                    validate(
                        batch.source == self.deployment && batch.manifest.as_ref() == Some(*pin),
                    )?;
                    Ok(batch)
                })
                .collect::<Result<Vec<_>, Error>>()
        };
        let batches = self.inspect(|tx| {
            super::require_active_snapshot(tx)?;
            load(tx)
        })?;
        let guard = |tx: &mut Transaction<'_>| {
            lock_history(tx)?;
            validate(load(tx)? == batches)
        };
        let packed = archive
            .pack(&batches, |link| {
                self.command(|tx| {
                    guard(tx)?;
                    link().map_err(|_| Error::Invariant)
                })
                .map_err(|_| CommandError::Format)
            })
            .map_err(|_| Error::Invariant)?;
        self.command(guard)?;
        Ok(packed)
    }

    /// Resolve only a positive, fully verified ACK for this exact batch.
    pub fn read_local_history_ack(&self, root: &Path, id: &str) -> Result<ObjectPin, Error> {
        validate(valid_digest(id))?;
        let (_, pin) = self.read_local_history_ack_selected(root, AckSelection::Batch(id))?;
        Ok(pin)
    }

    /// Resolve an ACK by exact native commit membership in the active,
    /// owner-bound archive. A missing or pending batch is inconclusive.
    pub fn read_local_history_ack_by_commit(
        &self,
        root: &Path,
        commit: &str,
    ) -> Result<(String, ObjectPin), Error> {
        validate(valid_key(commit))?;
        self.read_local_history_ack_selected(root, AckSelection::Commit(commit))
    }

    fn read_local_history_ack_selected(
        &self,
        root: &Path,
        selection: AckSelection<'_>,
    ) -> Result<(String, ObjectPin), Error> {
        let archive = LocalHistoryArchive::acquire(root, false).map_err(|_| Error::Invariant)?;
        self.inspect(|tx| {
            let binding = require_bound_archive(tx, &self.deployment, &archive)?;
            let id: String = match selection {
                AckSelection::Batch(id) => id.into(),
                AckSelection::Commit(commit) => tx
                    .query_opt(
                        "SELECT history_batch FROM flow_native_v1.outcome_outbox
                         WHERE commit_id = $1 AND history_batch IS NOT NULL",
                        &[&commit],
                    )?
                    .ok_or(Error::Invariant)?
                    .try_get(0)?,
            };
            let batch = load_batch(tx, &self.deployment.namespace, &id)?.ok_or(Error::Invariant)?;
            if batch.source != self.deployment
                || matches!(selection, AckSelection::Commit(commit)
                    if !batch.events.iter().any(|event| event.event_id == commit))
            {
                return Err(Error::Invariant);
            }
            archive
                .read_acknowledged_manifest(&batch)
                .map_err(|_| Error::Invariant)?;
            validate(archive.binding().map_err(|_| Error::Invariant)? == binding)?;
            Ok((id, batch.manifest.ok_or(Error::Invariant)?))
        })
    }
}

fn require_bound_archive(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    archive: &LocalHistoryArchive,
) -> Result<String, Error> {
    require_local_owner(tx, deployment)?;
    let pin = archive.binding().map_err(|_| Error::Invariant)?;
    match_archive_binding(tx, deployment, &pin)?;
    Ok(pin)
}

pub(crate) fn require_archive_binding(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    pin: &str,
) -> Result<(), Error> {
    require_dedicated_preview(tx, deployment)?;
    match_archive_binding(tx, deployment, pin)
}

fn match_archive_binding(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    pin: &str,
) -> Result<(), Error> {
    validate(
        tx.query_one(
            "SELECT EXISTS (
                SELECT 1 FROM flow_native_v1.history_local_archive a
                JOIN pg_catalog.pg_database d ON d.oid = a.database_oid
                JOIN pg_catalog.pg_namespace n ON n.nspname = 'flow_native_v1'
                CROSS JOIN pg_catalog.pg_control_system() c
                WHERE a.singleton AND a.incarnation = $1 AND a.archive_pin = $2
                  AND a.owner_oid = d.datdba AND a.owner_oid = n.nspowner
                  AND d.datname = current_database() AND a.server_id = c.system_identifier::text
            )",
            &[&deployment.incarnation, &pin],
        )?
        .try_get(0)?,
    )
}

fn require_local_owner(tx: &mut Transaction<'_>, deployment: &Deployment) -> Result<(), Error> {
    require_dedicated_preview(tx, deployment)?;
    validate(
        tx.query_one(
            "SELECT session_user = current_user
            AND EXISTS (SELECT 1 FROM pg_catalog.pg_database
                        WHERE datname = current_database() AND datdba = current_user::regrole)
            AND EXISTS (SELECT 1 FROM pg_catalog.pg_namespace
                        WHERE nspname = 'flow_native_v1' AND nspowner = current_user::regrole)",
            &[],
        )?
        .try_get(0)?,
    )
}

fn require_dedicated_preview(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<(), Error> {
    local_preview::require_preview_server(tx)?;
    local_preview::require_unlinked_preview(tx, deployment)?;
    validate(
        tx.query_one(
            "SELECT inet_client_addr() IS NULL AND inet_server_addr() IS NULL
            AND current_setting('listen_addresses') = ''
            AND current_setting('fsync') = 'on'",
            &[],
        )?
        .try_get(0)?,
    )
}
