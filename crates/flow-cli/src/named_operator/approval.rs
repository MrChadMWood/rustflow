//! Deployment-owned approval and one-way redemption for the exact named pair.

use crate::private_operator_config::read_private_file;
use flow_model::{
    Error, identity,
    native_task::{Deployment, Fence, InvocationId},
};
use flow_runtime::task_worker::sdk_named::{SdkNamedRelease, SdkNamedRole as Role};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) const REFUSED: Error = Error("NAMED_OPERATOR_APPROVAL_REFUSED");
const LIMIT: u64 = 16 * 1024;

/// Hash the running native executable, not a selected path. Native ELF size
/// is bounded independently of the reviewed Python interpreter image.
pub(super) fn running_image_digest() -> Result<String, Error> {
    const NATIVE_IMAGE_LIMIT: u64 = 256 * 1024 * 1024;
    let image = File::open("/proc/self/exe").map_err(|_| REFUSED)?;
    let mut reader = BufReader::new(image.take(NATIVE_IMAGE_LIMIT + 1));
    let mut digest = identity::BlobHasher::default();
    loop {
        let bytes = reader.fill_buf().map_err(|_| REFUSED)?;
        if bytes.is_empty() {
            let (digest, count) = digest.finish();
            return (count <= NATIVE_IMAGE_LIMIT)
                .then_some(digest)
                .ok_or(REFUSED);
        }
        digest.update(bytes)?;
        let count = bytes.len();
        reader.consume(count);
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub deployment: Deployment,
    pub producer: InvocationId,
    pub consumer: InvocationId,
    pub config_digest: String,
    pub profile_digest: String,
    pub native_digest: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    version: u8,
    binding: Binding,
    #[serde(skip_serializing_if = "Option::is_none")]
    launch_selector_digest: Option<String>,
    worker_incarnation: String,
    expires_at_ms: i64,
    revoked: bool,
}

pub(super) struct PendingApproval {
    approval: Approval,
    raw: Vec<u8>,
    approval_path: PathBuf,
    redemption_path: PathBuf,
    uid: u32,
}

pub(super) struct Execution {
    retained: PendingApproval,
    next: Option<Role>,
}

impl PendingApproval {
    pub(super) fn load(
        db: &Path,
        uid: u32,
        binding: &Binding,
        launch_selector_digest: Option<&str>,
    ) -> Result<Self, Error> {
        // These are assigned by the deployment, not extra caller operands.
        let sibling = |suffix: &str| {
            let mut name = db.as_os_str().to_owned();
            name.push(suffix);
            PathBuf::from(name)
        };
        let approval_path = sibling(".named-approval.json");
        let redemption_path = sibling(".named-execution.json");
        let raw = read_private_file(&approval_path, uid, LIMIT).map_err(|_| REFUSED)?;
        if raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
            return Err(REFUSED);
        }
        let approval: Approval = serde_json::from_slice(&raw).map_err(|_| REFUSED)?;
        // Typed decoding refuses duplicate known fields. Comparing the shape
        // also rejects extra fields in the shared native ID structs, whose
        // ordinary serde decoding allows additions.
        let shape: serde_json::Value = serde_json::from_slice(&raw).map_err(|_| REFUSED)?;
        if shape != serde_json::to_value(&approval).map_err(|_| REFUSED)?
            || approval.version
                != if launch_selector_digest.is_some() {
                    2
                } else {
                    1
                }
            || approval.launch_selector_digest.as_deref() != launch_selector_digest
            || approval.revoked
            || &approval.binding != binding
            || approval.worker_incarnation.len() != 32
            || !approval
                .worker_incarnation
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(REFUSED);
        }
        let pending = Self {
            approval,
            raw,
            approval_path,
            redemption_path,
            uid,
        };
        pending.check_current()?;
        Ok(pending)
    }

    fn check_current(&self) -> Result<(), Error> {
        // Replacing/removing the approval invalidates the original owner's
        // snapshot. Another approval cannot extend this execution's cutoff.
        if read_private_file(&self.approval_path, self.uid, LIMIT).map_err(|_| REFUSED)? != self.raw
            || SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| REFUSED)?
                .as_millis()
                >= u128::try_from(self.approval.expires_at_ms).map_err(|_| REFUSED)?
        {
            return Err(REFUSED);
        }
        Ok(())
    }

    pub(super) fn redeem(self) -> Result<Execution, Error> {
        self.check_current()?;
        let mut retained = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&self.redemption_path)
            .map_err(|_| REFUSED)?;
        // Never replace, recover, or unlink this record. Even an empty or
        // partially written record burns redemption. A durable binding must
        // precede any claim; ambiguous I/O gives no in-memory execution owner.
        retained.write_all(&self.raw).map_err(|_| REFUSED)?;
        retained.sync_all().map_err(|_| REFUSED)?;
        File::open(self.redemption_path.parent().ok_or(REFUSED)?)
            .and_then(|dir| dir.sync_all())
            .map_err(|_| REFUSED)?;
        Ok(Execution {
            retained: self,
            next: Some(Role::Producer),
        })
    }
}

impl Execution {
    pub(super) fn worker(&self) -> &str {
        &self.retained.approval.worker_incarnation
    }

    pub(super) fn check_current(&self, role: Role) -> Result<(), Error> {
        if self.next != Some(role)
            || read_private_file(&self.retained.redemption_path, self.retained.uid, LIMIT)
                .map_err(|_| REFUSED)?
                != self.retained.raw
        {
            return Err(REFUSED);
        }
        self.retained.check_current()
    }

    /// Called only from the matching consuming runtime entry, after it has
    /// reverified the original claim (including attempt ID, epoch and lease).
    pub(super) fn consume(&mut self, release: SdkNamedRelease<'_>) -> Result<i64, Error> {
        let (role, fence) = release.into_parts();
        self.consume_verified(role, fence)
    }

    fn consume_verified(&mut self, role: Role, fence: &Fence) -> Result<i64, Error> {
        let binding = &self.retained.approval.binding;
        let invocation = match role {
            Role::Producer => &binding.producer,
            Role::Consumer => &binding.consumer,
        };
        if &fence.invocation != invocation
            || fence.deployment != binding.deployment
            || fence.epoch != 1
            || fence.worker_incarnation != self.worker()
        {
            return Err(REFUSED);
        }
        self.check_current(role)?;
        self.next = match role {
            Role::Producer => Some(Role::Consumer),
            Role::Consumer => None,
        };
        Ok(self.retained.approval.expires_at_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::DirBuilderExt};

    #[test]
    fn named_release_checks_role_worker_and_current_approval() {
        let uid = rustix::process::geteuid().as_raw();
        let root = std::env::temp_dir().join(format!("named-release-unit-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        // Remove only this test's own directory, including on assertion failure.
        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let scratch = Scratch(root);
        let db = scratch.0.join("native.db");
        let approval_path = scratch.0.join("native.db.named-approval.json");
        let put = |path: &Path, bytes: &[u8]| {
            let replacement = scratch.0.join("approval.replace");
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&replacement)
                .unwrap();
            file.write_all(bytes).unwrap();
            fs::rename(replacement, path).unwrap();
        };
        let producer = InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: "producer".into(),
        };
        let mut approval = Approval {
            version: 1,
            binding: Binding {
                deployment: Deployment {
                    namespace: "local".into(),
                    incarnation: "deployment".into(),
                },
                consumer: InvocationId {
                    task: "consumer".into(),
                    ..producer.clone()
                },
                producer,
                config_digest: "config".into(),
                profile_digest: "profile".into(),
                native_digest: "native".into(),
            },
            launch_selector_digest: None,
            worker_incarnation: "00".repeat(16),
            expires_at_ms: i64::MAX,
            revoked: false,
        };
        let original = serde_json::to_vec(&approval).unwrap();
        let marker = scratch.0.join("native.db.named-execution.json");
        assert!(PendingApproval::load(&db, uid, &approval.binding, None).is_err());
        approval.expires_at_ms = 1;
        put(&approval_path, &serde_json::to_vec(&approval).unwrap());
        assert!(PendingApproval::load(&db, uid, &approval.binding, None).is_err());
        approval.expires_at_ms = i64::MAX;
        let mut substituted = serde_json::to_value(&approval).unwrap();
        substituted["binding"]["native_digest"] = "substituted".into();
        put(&approval_path, &serde_json::to_vec(&substituted).unwrap());
        assert!(PendingApproval::load(&db, uid, &approval.binding, None).is_err());
        let duplicate_field = [b"{\"version\":1,", &original[1..]].concat();
        put(&approval_path, &duplicate_field);
        assert!(PendingApproval::load(&db, uid, &approval.binding, None).is_err());
        assert!(!marker.exists());
        put(&approval_path, &original);
        let duplicate = PendingApproval::load(&db, uid, &approval.binding, None).unwrap();
        let mut execution = PendingApproval::load(&db, uid, &approval.binding, None)
            .unwrap()
            .redeem()
            .unwrap();
        assert!(duplicate.redeem().is_err());
        assert_eq!(fs::read(&marker).unwrap(), original);
        let mut producer = Fence {
            invocation: approval.binding.producer.clone(),
            deployment: approval.binding.deployment.clone(),
            worker_incarnation: "wrong".into(),
            epoch: 1,
            attempt: "original-producer".into(),
        };
        assert_eq!(
            execution.consume_verified(Role::Producer, &producer),
            Err(REFUSED)
        );
        producer.worker_incarnation = approval.worker_incarnation.clone();
        assert_eq!(
            execution.consume_verified(Role::Consumer, &producer),
            Err(REFUSED)
        );
        assert_eq!(
            execution.consume_verified(Role::Producer, &producer),
            Ok(i64::MAX)
        );
        assert_eq!(
            execution.consume_verified(Role::Producer, &producer),
            Err(REFUSED)
        );
        execution.check_current(Role::Consumer).unwrap();
        let consumer = Fence {
            invocation: approval.binding.consumer.clone(),
            attempt: "original-consumer".into(),
            ..producer.clone()
        };
        assert_eq!(
            execution.consume_verified(
                Role::Consumer,
                &Fence {
                    epoch: 2,
                    ..consumer.clone()
                }
            ),
            Err(REFUSED)
        );
        assert_eq!(
            execution.consume_verified(Role::Consumer, &consumer),
            Ok(i64::MAX)
        );
        assert_eq!(
            execution.consume_verified(Role::Consumer, &consumer),
            Err(REFUSED)
        );

        // Revocation after selecting the consumer, before its release.
        // Use a different private DB pathname; never reset the first marker.
        let db = scratch.0.join("revoked.db");
        let approval_path = scratch.0.join("revoked.db.named-approval.json");
        put(&approval_path, &original);
        let mut execution = PendingApproval::load(&db, uid, &approval.binding, None)
            .unwrap()
            .redeem()
            .unwrap();
        execution
            .consume_verified(Role::Producer, &producer)
            .unwrap();
        execution.check_current(Role::Consumer).unwrap();
        approval.revoked = true;
        put(&approval_path, &serde_json::to_vec(&approval).unwrap());
        assert_eq!(
            execution.consume_verified(Role::Consumer, &consumer),
            Err(REFUSED)
        );
    }
}
