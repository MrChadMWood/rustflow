//! Linux unit-test-only native attachment. No format or API selector in a
//! normal library build, and no freshness data in the ordinary history event.

use super::*;
use crate::{
    native_artifacts::LocalArtifacts,
    workspace::freshness::{Attachment, Prepared},
};
use flow_model::{
    native_task::EmptyCapture,
    result_bundle::{NativeMaterialization, ResultBundle},
};
use std::time::Instant;

pub(super) enum Evidence<'a> {
    Prepared(&'a Prepared),
    Replay(&'a Attachment),
}

impl Evidence<'_> {
    pub(super) fn attachment(&self) -> &Attachment {
        match self {
            Self::Prepared(prepared) => prepared.attachment(),
            Self::Replay(attachment) => attachment,
        }
    }
}

#[derive(Debug)]
pub(crate) struct AttachedReceipt {
    pub(crate) receipt: Receipt,
    pub(crate) attachment: Attachment,
    pub(crate) output: NativeMaterialization,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CompletionReply {
    pub(crate) receipt: Receipt,
    pub(crate) commitment: String,
}

impl SqliteTaskStore {
    pub(crate) fn initialize_freshness_fixture(path: &Path, namespace: &str) -> Result<Self> {
        Self::initialize_schema(path, namespace, NativeSchema::FreshnessFixture)
    }

    pub(crate) fn open_freshness_fixture(path: &Path, read_only: bool) -> Result<Self> {
        NativeSchema::FreshnessFixture.version()?;
        let conn = if read_only {
            connect_with_access(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?
        } else {
            connect(path)?
        };
        Self::load_existing_schema(conn, NativeSchema::FreshnessFixture)
    }

    pub(crate) fn complete_freshness(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        prepared: &Prepared,
        cas: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<CompletionReply> {
        self.check_freshness_request(completion, bundle, prepared.attachment())?;
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none() {
            materialization::verify_local_outputs(bundle, cas, byte_limit, deadline)?;
        }
        let receipt = self.complete_with(
            completion,
            Some(bundle),
            prepared.attachment().capture(),
            None,
            Evidence::Prepared(prepared),
            None,
            None,
        )?;
        Ok(reply(receipt, prepared.attachment()))
    }

    /// Metadata replay can never create acceptance, even with a live fence
    /// and a structurally valid identity copied from the durable pending file.
    pub(crate) fn replay_freshness(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        attachment: &Attachment,
    ) -> Result<CompletionReply> {
        self.check_freshness_request(completion, bundle, attachment)?;
        let receipt = self.complete_with(
            completion,
            Some(bundle),
            attachment.capture(),
            None,
            Evidence::Replay(attachment),
            None,
            None,
        )?;
        Ok(reply(receipt, attachment))
    }

    fn check_freshness_request(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
        attachment: &Attachment,
    ) -> Result<()> {
        require(
            matches!(self.schema, NativeSchema::FreshnessFixture)
                && valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace,
        )?;
        check_target(attachment, completion, bundle, attachment.capture()).map(|_| ())
    }

    /// Read a versioned attachment at the original commit in a single snapshot.
    /// Absence is not terminal non-acceptance; this grants no custody release.
    pub(crate) fn lookup_freshness(&self, commit: &str) -> Result<Option<AttachedReceipt>> {
        require(matches!(self.schema, NativeSchema::FreshnessFixture) && valid_key(commit))?;
        let tx = self.conn.unchecked_transaction()?;
        let Some(receipt) = lookup(&tx, &self.deployment.namespace, commit)? else {
            return Ok(None);
        };
        let Some(attachment) = read_attachment(&tx, commit)? else {
            return Ok(None);
        };
        let capture = super::checkpoint::lookup_capture(&tx, commit)?;
        let captured: bool = tx.query_row(
            "SELECT captured FROM accepted WHERE commit_id = ?1",
            [commit],
            |r| r.get(0),
        )?;
        if capture.is_some() != captured {
            return Err(CommandError::Format);
        }
        let bundle = self.read_bundle(&tx, commit)?.ok_or(CommandError::Format)?;
        let output = check_target(&attachment, &receipt.completion, &bundle, capture.as_ref())
            .map_err(|_| CommandError::Format)?;
        tx.commit()?;
        Ok(Some(AttachedReceipt {
            receipt,
            attachment,
            output,
        }))
    }

    pub(crate) fn inject_freshness_rollback(&self) -> Result<()> {
        require(matches!(self.schema, NativeSchema::FreshnessFixture))?;
        // The write-scope finish, accepted/outbox insert and any checkpoint
        // insert have already run. TEMP never changes the owned DDL.
        self.conn.execute_batch(
            "CREATE TEMP TRIGGER abort_freshness_fixture BEFORE UPDATE OF state ON main.attempt
             WHEN NEW.state = 'accepted' BEGIN
                 SELECT RAISE(ABORT, 'freshness fixture: after accepted insert');
             END",
        )?;
        Ok(())
    }
}

fn reply(receipt: Receipt, attachment: &Attachment) -> CompletionReply {
    CompletionReply {
        receipt,
        commitment: attachment.commitment().into(),
    }
}

pub(super) fn check_target(
    attachment: &Attachment,
    completion: &Completion,
    bundle: &ResultBundle,
    capture: Option<&EmptyCapture>,
) -> Result<NativeMaterialization> {
    let batch = bundle.outcome_digest();
    let outcome = match capture {
        Some(capture) => capture
            .batch_outcome_digest(&batch)
            .ok_or(Rejection::Invalid)?,
        None => batch,
    };
    require(
        bundle.workspace() == completion.fence.deployment.namespace
            && bundle.status() == completion.status
            && outcome == completion.outcome
            && materialization::local_outputs(bundle).is_some_and(|outputs| outputs.len() == 1),
    )?;
    let [output] = NativeMaterialization::from_accepted_bundle(&completion.commit, bundle)
        .try_into()
        .map_err(|_| Rejection::Invalid)?;
    attachment
        .check(completion, &output, capture)
        .map_err(|_| Rejection::Conflict)?;
    Ok(output)
}

pub(super) fn compare_replay(
    tx: &Connection,
    completion: &Completion,
    evidence: Option<&Evidence<'_>>,
) -> Result<()> {
    let stored = read_attachment(tx, &completion.commit)?;
    match (stored, evidence) {
        (None, None) => Ok(()),
        (Some(persisted), Some(requested)) if persisted.same_as(requested.attachment()) => Ok(()),
        _ => Err(Rejection::Conflict.into()),
    }
}

fn read_attachment(conn: &Connection, commit: &str) -> Result<Option<Attachment>> {
    let (present, bytes, digest): (bool, Option<Vec<u8>>, Option<String>) = conn.query_row(
        "SELECT freshness_v1_reference IS NOT NULL OR freshness_v1_commitment IS NOT NULL,
                CASE WHEN octet_length(freshness_v1_reference) BETWEEN 1 AND ?2 THEN freshness_v1_reference END,
                CASE WHEN octet_length(freshness_v1_commitment) = 71 THEN freshness_v1_commitment END
         FROM accepted WHERE commit_id = ?1",
        params![commit, crate::workspace::freshness::MAX_ATTACHMENT_BYTES as i64],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    match (present, bytes, digest) {
        (false, None, None) => Ok(None),
        (true, Some(bytes), Some(digest)) => {
            let attachment = Attachment::parse(bytes).map_err(|_| CommandError::Format)?;
            if attachment.commitment() != digest {
                return Err(CommandError::Format);
            }
            Ok(Some(attachment))
        }
        _ => Err(CommandError::Format),
    }
}

#[test]
fn freshness_fixture_schema_isolated_from_configured_native_formats() {
    let scratch = crate::test_scratch::Scratch::new("native-freshness-format");
    let stock = scratch.path().join("stock.sqlite");
    let fixture = scratch.path().join("freshness.sqlite");
    let configured = SqliteTaskStore::initialize(&stock, "test-namespace").unwrap();
    let version = |conn: &Connection| {
        conn.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))
            .unwrap()
    };
    assert_eq!(version(&configured.conn), FORMAT_VERSION);
    assert!(matches!(
        SqliteTaskStore::open_freshness_fixture(&stock, true),
        Err(CommandError::Format)
    ));
    if !SqliteTaskStore::SUPPORTS_ORDINARY_DEFERRAL {
        assert!(matches!(
            SqliteTaskStore::initialize_freshness_fixture(&fixture, "test-namespace"),
            Err(CommandError::Format)
        ));
        assert!(!fixture.exists());
        return;
    }
    assert_eq!(
        configured
            .conn
            .query_row(
                "SELECT count(*) FROM pragma_table_info('accepted') WHERE name LIKE 'freshness%'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        2
    );
    let mut candidate =
        SqliteTaskStore::initialize_freshness_fixture(&fixture, "test-namespace").unwrap();
    assert_eq!(version(&candidate.conn), 76);
    assert!(!super::ordinary_deferral::enabled(&candidate.conn).unwrap());
    assert!(
        !candidate
            .conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'ordinary_deferral')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    );
    drop(SqliteTaskStore::open_freshness_fixture(&fixture, true).unwrap());
    assert!(matches!(
        SqliteTaskStore::open(&fixture),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::open_read_only(&fixture),
        Err(CommandError::Format)
    ));
    candidate.deactivate().unwrap();
    assert!(matches!(
        candidate.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let unused = scratch.path().join("restore.sqlite");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&fixture, &unused),
        Err(CommandError::Format)
    ));
    assert!(!unused.exists());
    for marker in [70, 71, 72, 73, 74, 75, 77, 78, FORMAT_VERSION] {
        candidate
            .conn
            .pragma_update(None, "user_version", marker)
            .unwrap();
        assert!(matches!(
            SqliteTaskStore::open_freshness_fixture(&fixture, true),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&fixture),
            Err(CommandError::Format)
        ));
    }
    configured
        .conn
        .pragma_update(None, "user_version", 76)
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::open_freshness_fixture(&stock, true),
        Err(CommandError::Format)
    )); // retagging a stock DB can't substitute for exact fixture DDL
}
