//! Private enabling fixture: the same trusted test UID plays four roles.
//! Protected publication makes each role's record durable and no-replace.
//! A detached receiver proof models the missing atomic attachment receipt.
use super::*;
use crate::{
    owner::{ContentGuard, Owner},
    path::Root,
    protected_publication::directory::directory,
    sqlite::{self, error as db_error},
};

const IO: Error = Error("FRESHNESS_CUSTODY_IO");
const BUDGET: u64 = 8 * 1024 * 1024;
const ACTORS: [&str; 4] = ["source-owner", "policy-owner", "pending", "receiver"];

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Disposition {
    Retain,
    Transfer,
}

pub(super) struct Custody<'a> {
    root: &'a Path,
    db: &'a Path,
    key: String,
    reference: Reference,
    reference_digest: String,
    commitment: String,
}

/// A fresh mint requires the durable pending record and both owner holds.
/// Native SQL only sees this already authenticated, immutable projection.
pub(crate) struct Prepared(Attachment);

impl Prepared {
    pub(crate) fn attachment(&self) -> &Attachment {
        &self.0
    }
}

fn original_key(deployment: &Deployment, commit: &str) -> Result<String> {
    Ok(blob_digest(&encode(&(deployment, commit))?))
}

fn publish(path: &Path, excluded: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    directory(path, excluded, 1, |stage| stage.write(name, bytes))
}

fn read(path: &Path, name: &str) -> Result<Vec<u8>> {
    Root::open(path, false)?.read(name, LIMIT)?.ok_or(MISSING)
}

// A small, deliberately flat, stopped workspace only. The source owner and
// content guard stabilize the registered source bytes and SQLite cut. Use the
// SQLite backup engine for metadata (never copy a live DB or its WAL as files).
// This is neither a general workspace pin nor an active or restorable backup.
fn hold_source(source: &Path, held: &Path) -> Result<()> {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )?;
    let root = Root::open(source, false)?;
    root.filesystem(0)?;
    let owner = Owner::acquire(&root, false)?;
    let guard = ContentGuard::shared(&root, false)?;
    root.validate_database_files()?;
    let connection = sqlite::connect(&root.sqlite_path()?, &p, false, false)?;
    let page_size: u32 = connection
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .map_err(db_error)?;
    if page_size != 4096 {
        return Err(Error("UNSUPPORTED_STORE_SETTINGS"));
    }
    let mut remaining = BUDGET;
    directory(held, source, 32, |stage| {
        let metadata = stage.create("metadata.sqlite")?;
        let mut copy = sqlite::backup_destination(&stage.path().join("metadata.sqlite"), &p)?;
        {
            let engine = rusqlite::backup::Backup::new(&connection, &mut copy).map_err(db_error)?;
            loop {
                remaining = remaining
                    .checked_sub(u64::from(page_size))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                match engine.step(1).map_err(db_error)? {
                    rusqlite::backup::StepResult::Done => break,
                    rusqlite::backup::StepResult::More => (),
                    _ => return Err(Error("FRESHNESS_SOURCE_COPY_INCOMPLETE")),
                }
            }
        }
        copy.pragma_update(None, "journal_mode", "WAL")
            .map_err(db_error)?;
        copy.close().map_err(|(_, error)| db_error(error))?;
        metadata.sync_all().map_err(|_| IO)?;
        // New content lock for the held copy; never copy active owner/IPC
        // authority. SQLite may create transient sidecars during later reads.
        stage.write("retention.lock", b"")?;
        stage.write(
            "format.json",
            &root.read("format.json", LIMIT)?.ok_or(MISSING)?,
        )?;
        for (index, item) in fs::read_dir(source).map_err(|_| IO)?.enumerate() {
            if index == 32 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let name = item.map_err(|_| IO)?.file_name();
            let name = name.to_str().ok_or(IO)?;
            if name.starts_with("source-") && name.ends_with(".utf8") {
                let capture = root.open_file(name, false, false)?.ok_or(MISSING)?;
                let mut target = stage.create(name)?;
                let copied =
                    std::io::copy(&mut capture.take(remaining + 1), &mut target).map_err(|_| IO)?;
                remaining = remaining
                    .checked_sub(copied)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                target.sync_all().map_err(|_| IO)?;
            }
        }
        guard.verify(&root)?;
        owner.verify(&root)
    })
}

impl<'a> Custody<'a> {
    /// The receiver cannot be called before both owner publications and a
    /// durable pending locator. A partial publication is not permission to
    /// submit or reclaim; there is intentionally no cleanup/release API here.
    pub(super) fn stage(
        root: &'a Path,
        db: &'a Path,
        source: &Path,
        reference_bytes: &[u8],
        policy_bytes: &[u8],
        output: &NativeMaterialization,
    ) -> Result<Self> {
        let reference: Reference = decode(reference_bytes)?;
        let key = original_key(
            &reference.accepted.fence.deployment,
            &reference.accepted.commit,
        )?;
        let reference_digest = blob_digest(reference_bytes);
        let commitment =
            AcceptedClosure::new(&reference.accepted, Some(&reference_digest)).commitment()?;
        let held = Self {
            root,
            db,
            key,
            reference,
            reference_digest,
            commitment,
        };
        for actor in ACTORS {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(root.join(actor))
                .map_err(|_| IO)?;
        }
        Root::open(root, false)?.sync()?;
        Root::open(root.parent().ok_or(IO)?, false)?.sync()?;
        if policy_bytes.len() > LIMIT {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if blob_digest(policy_bytes) != held.reference.policy_digest {
            return Err(NOT_BOUND);
        }
        hold_source(source, &held.source_path())?;
        publish(&held.policy_path(), source, "policy.json", policy_bytes)?;
        held.reopen(output)?;
        publish(
            &root.join("pending").join(&held.key),
            source,
            "reference.json",
            reference_bytes,
        )?;
        Ok(held)
    }

    /// The recovery entry needs only the trusted native deployment/original
    /// commit and actor roots. Nothing comes from the ambiguous response.
    pub(super) fn open(
        root: &'a Path,
        db: &'a Path,
        deployment: &Deployment,
        original_commit: &str,
    ) -> Result<Self> {
        let key = original_key(deployment, original_commit)?;
        let bytes = read(&root.join("pending").join(&key), "reference.json")?;
        let reference: Reference = decode(&bytes)?;
        if reference.accepted.fence.deployment != *deployment
            || reference.accepted.commit != original_commit
        {
            return Err(NOT_BOUND);
        }
        let reference_digest = blob_digest(&bytes);
        let commitment =
            AcceptedClosure::new(&reference.accepted, Some(&reference_digest)).commitment()?;
        Ok(Self {
            root,
            db,
            key,
            reference,
            reference_digest,
            commitment,
        })
    }

    pub(super) fn source_path(&self) -> std::path::PathBuf {
        self.root.join("source-owner").join(&self.commitment)
    }

    pub(super) fn policy_path(&self) -> std::path::PathBuf {
        self.root.join("policy-owner").join(&self.commitment)
    }

    fn receiver_path(&self) -> std::path::PathBuf {
        self.root.join("receiver").join(&self.key)
    }

    pub(super) fn reopen(&self, output: &NativeMaterialization) -> Result<Value> {
        self.reference.assess(
            &self.reference.policy_digest,
            &read(&self.policy_path(), "policy.json")?,
            &self.reference.accepted,
            output,
            &self.source_path(),
        )
    }

    pub(super) fn attachment(&self) -> Result<Attachment> {
        let bytes = read(&self.root.join("pending").join(&self.key), "reference.json")?;
        if blob_digest(&bytes) != self.reference_digest {
            return Err(NOT_BOUND);
        }
        Attachment::parse(bytes)
    }

    pub(super) fn prepare_native(
        &self,
        independent_policy_pin: &str,
        output: &NativeMaterialization,
    ) -> Result<Prepared> {
        let attachment = self.attachment()?;
        attachment.check(&self.reference.accepted, output)?;
        self.reference.assess(
            independent_policy_pin,
            &read(&self.policy_path(), "policy.json")?,
            &self.reference.accepted,
            output,
            &self.source_path(),
        )?;
        Ok(Prepared(attachment))
    }

    pub(super) fn reconcile_native(&self) -> Result<Disposition> {
        let reader = SqliteTaskStore::open_freshness_fixture(self.db, true).map_err(|_| IO)?;
        let command = &self.reference.accepted;
        if reader.deployment() != &command.fence.deployment {
            return Err(NOT_BOUND);
        }
        let Some(persisted) = reader.lookup_freshness(&command.commit).map_err(|_| IO)? else {
            return Ok(Disposition::Retain); // missing commit or ordinary-only receipt
        };
        if persisted.receipt.completion != *command
            || !persisted.attachment.same_as(&self.attachment()?)
        {
            return Err(NOT_BOUND);
        }
        self.reopen(&persisted.output)?;
        Ok(Disposition::Transfer)
    }

    fn accepted_point(&self) -> Result<Option<ExactPoint>> {
        let reader = SqliteTaskStore::open_read_only(self.db).map_err(|_| IO)?;
        let command = &self.reference.accepted;
        if reader.deployment() != &command.fence.deployment {
            return Err(NOT_BOUND);
        }
        let Some(receipt) = reader.lookup(&command.commit).map_err(|_| IO)? else {
            return Ok(None);
        };
        if receipt.completion != *command {
            return Err(NOT_BOUND);
        }
        exact_point(
            &reader,
            &command.commit,
            &self.reference.subject.materialization_id,
            "no-check",
        )
        .map_err(|_| IO)?
        .map(Some)
        .ok_or(NOT_BOUND)
    }

    // Stand-in solely for the trusted receiver: no real native transaction
    // atomically binds this record. A gap after native commit keeps both holds.
    pub(super) fn record_detached_receiver_proof(&self, receipt: &Receipt) -> Result<()> {
        let point = self.accepted_point()?.ok_or(NOT_BOUND)?;
        if point.accepted != *receipt {
            return Err(NOT_BOUND);
        }
        self.reopen(&point.materialization)?;
        let attached =
            AcceptedClosure::new(&point.accepted.completion, Some(&self.reference_digest))
                .commitment()?;
        publish(
            &self.receiver_path(),
            &self.source_path(),
            "commitment.json",
            &encode(&attached)?,
        )
    }

    /// Transfer the obligation to the verified accepted closure. Both
    /// operand roots remain exactly where they were; transfer is not release.
    pub(super) fn reconcile(&self) -> Result<Disposition> {
        let Some(point) = self.accepted_point()? else {
            return Ok(Disposition::Retain); // not-found is not a final abort
        };
        let receiver = self.receiver_path();
        match fs::symlink_metadata(&receiver) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Disposition::Retain); // bare ordinary receipt
            }
            Err(_) => return Err(IO),
            Ok(_) => (),
        }
        let attached: String = decode(&read(&receiver, "commitment.json")?)?;
        AcceptedClosure::new(&point.accepted.completion, Some(&self.reference_digest))
            .require_replay(&attached)?;
        self.reopen(&point.materialization)?;
        Ok(Disposition::Transfer)
    }
}
