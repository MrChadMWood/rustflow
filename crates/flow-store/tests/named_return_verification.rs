use flow_model::{
    Error, Limits,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
    workflow::partitions::ports::TaskOwner,
};
use flow_store::artifact_verification::{
    S3VersionRead, S3VersionReadError, S3VersionReader, named_returns::NamedReturnStorage,
};
use flow_store::native_artifacts::unbounded_deadline;
use std::{cell::RefCell, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OTHER: &str = "workspace:r128:1123456789abcdef0123456789abcdef";
const BUCKET: &str = "managed-bucket";

fn deadline() -> Instant {
    unbounded_deadline()
}

fn contract(slots: &[(&str, u64)]) -> NamedReturnContract {
    let owner = TaskOwner::new(
        &format!("definition:{}", blob_digest(b"definition")),
        "group/producer",
        Limits {
            bytes: 128,
            depth: 4,
            nodes: 8,
            integer_digits: 20,
        },
    )
    .unwrap();
    NamedReturnContract::new(
        owner,
        slots
            .iter()
            .map(|(name, limit)| {
                (
                    (*name).into(),
                    ObjectCodec {
                        id: CodecId::Json,
                        version: 1,
                        max_bytes: *limit,
                        module: None,
                    },
                )
            })
            .collect(),
    )
    .unwrap()
}

fn bundle(contract: &NamedReturnContract, slots: &[(&str, &ArtifactRef)]) -> NamedReturnBundle {
    NamedReturnBundle::new_named(
        WS,
        contract,
        slots
            .iter()
            .map(|(name, reference)| ((*name).into(), (*reference).clone()))
            .collect(),
    )
    .unwrap()
}

fn s3(version: &str) -> ArtifactRef {
    ArtifactRef::s3(WS, &blob_digest(b"data"), 4, BUCKET, version).unwrap()
}

type Reply = Result<(Option<&'static str>, &'static [u8]), S3VersionReadError>;

struct Reader<'a> {
    entries: &'a [(&'a ArtifactRef, Reply)],
    calls: RefCell<Vec<String>>,
    deadline: Instant,
    bucket: &'static str,
}

impl<'a> Reader<'a> {
    fn new(entries: &'a [(&'a ArtifactRef, Reply)], deadline: Instant) -> Self {
        Self {
            entries,
            deadline,
            bucket: BUCKET,
            calls: RefCell::default(),
        }
    }
}

impl S3VersionReader for Reader<'_> {
    type Body = &'static [u8];

    fn workspace(&self) -> &str {
        WS
    }
    fn bucket(&self) -> &str {
        self.bucket
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        assert_eq!(deadline, self.deadline);
        let (_, reply) = self
            .entries
            .iter()
            .find(|(reference, _)| {
                let expected = reference.s3_object().unwrap();
                limit == reference.byte_count()
                    && key == expected.key
                    && version == expected.version_id
            })
            .expect("configured exact GET including bound; no fallback");
        self.calls.borrow_mut().push(version.to_owned());
        reply.map(|(version, body)| S3VersionRead {
            returned_version_id: version.map(str::to_owned),
            body,
        })
    }
}

#[test]
fn s3_budget_deduplicates_full_refs_but_never_collapses_versions() {
    let v1 = s3("v1");
    let v2 = s3("v2");
    let contract = contract(&[("a", 4), ("b", 8), ("c", 4)]);
    let bundle = bundle(&contract, &[("a", &v1), ("b", &v1), ("c", &v2)]);
    let until = deadline();
    let entries = [
        (&v1, Ok((Some("v1"), &b"data"[..]))),
        (&v2, Ok((Some("v2"), &b"data"[..]))),
    ];
    let reader = Reader::new(&entries, until);
    let storage = NamedReturnStorage::default().with_s3(&reader);
    assert_eq!(
        storage.verify(WS, &contract, &bundle, 7, until).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        storage
            .verify(WS, &contract, &bundle, 8, Instant::now())
            .err(),
        Some(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        storage.verify(OTHER, &contract, &bundle, 8, until).err(),
        Some(Error("ARTIFACT_WORKSPACE_MISMATCH"))
    );
    let wrong = NamedReturnContract::new(
        contract.task().clone(),
        vec![("a".into(), contract.slots()["a"].clone())],
    )
    .unwrap();
    assert_eq!(
        storage.verify(WS, &wrong, &bundle, 8, until).err(),
        Some(Error("NAMED_RETURN_MISMATCH"))
    );
    assert!(reader.calls.borrow().is_empty());

    let verified = storage.verify(WS, &contract, &bundle, 8, until).unwrap();
    assert_eq!(verified.contract(), &contract);
    assert_eq!(verified.bundle(), &bundle);
    assert_eq!(verified.deadline(), until);
    assert_eq!(*reader.calls.borrow(), ["v1", "v2"]);
}

#[test]
fn s3_refuses_any_bad_later_slot_without_evidence() {
    let v1 = s3("v1");
    let v2 = s3("v2");
    let contract = contract(&[("a", 4), ("b", 4)]);
    let bundle = bundle(&contract, &[("a", &v1), ("b", &v2)]);
    let until = deadline();
    for (reply, error) in [
        (
            Err(S3VersionReadError::MissingVersion),
            "ARTIFACT_UNAVAILABLE",
        ),
        (Err(S3VersionReadError::Unverified), "ARTIFACT_IO"),
        (Ok((Some("v1"), &b"data"[..])), "ARTIFACT_OBJECT_MISMATCH"),
        (Ok((None, &b"data"[..])), "ARTIFACT_OBJECT_MISMATCH"),
        (Ok((Some("v2"), &b"evil"[..])), "ARTIFACT_DIGEST_MISMATCH"),
        (Ok((Some("v2"), &b"data!"[..])), "ARTIFACT_LENGTH_MISMATCH"),
        (Ok((Some("v2"), &b"dat"[..])), "ARTIFACT_LENGTH_MISMATCH"),
    ] {
        let entries = [(&v1, Ok((Some("v1"), &b"data"[..]))), (&v2, reply)];
        let reader = Reader::new(&entries, until);
        let storage = NamedReturnStorage::default().with_s3(&reader);
        assert_eq!(
            storage.verify(WS, &contract, &bundle, 8, until).err(),
            Some(Error(error))
        );
        assert_eq!(*reader.calls.borrow(), ["v1", "v2"]);
    }
    let mut other_bucket = Reader::new(&[], until);
    other_bucket.bucket = "other-bucket";
    assert_eq!(
        NamedReturnStorage::default()
            .with_s3(&other_bucket)
            .verify(WS, &contract, &bundle, 8, until)
            .err(),
        Some(Error("ARTIFACT_STORAGE_MISMATCH"))
    );
    assert!(other_bucket.calls.borrow().is_empty());
}

#[cfg(target_os = "linux")]
mod local {
    use super::*;
    use flow_store::native_artifacts::LocalArtifacts;
    use std::{
        fs::{self, DirBuilder, Permissions},
        os::unix::fs::{DirBuilderExt, PermissionsExt},
        path::PathBuf,
        time::{SystemTime, UNIX_EPOCH},
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(format!("named-verify-{}-{nonce}", std::process::id()));
            DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn real_local_durability_refuses_missing_corrupt_size_and_deadline() {
        let scratch = Scratch::new();
        let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
        let until = deadline();
        let a = cas.install(&b"data"[..], 4, until).unwrap();
        let b = cas.install(&b"text"[..], 4, until).unwrap();
        let contract = contract(&[("a", 5), ("b", 5), ("c", 5)]);
        let proposal = bundle(&contract, &[("a", &a), ("b", &b), ("c", &a)]);
        let storage = NamedReturnStorage::default().with_local(&cas);
        assert_eq!(
            storage
                .verify(WS, &contract, &proposal, 8, until)
                .unwrap()
                .bundle(),
            &proposal
        );
        assert_eq!(
            storage.verify(WS, &contract, &proposal, 7, until).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            storage
                .verify(WS, &contract, &proposal, 8, Instant::now())
                .err(),
            Some(Error("ARTIFACT_DEADLINE"))
        );
        let wrong_size = ArtifactRef::local(WS, b.blob_digest(), 5).unwrap();
        let wrong = bundle(&contract, &[("a", &a), ("b", &wrong_size), ("c", &a)]);
        assert_eq!(
            storage.verify(WS, &contract, &wrong, 9, until).err(),
            Some(Error("ARTIFACT_LENGTH_MISMATCH"))
        );
        let path = scratch.0.join(WS).join(b.local_blob_name().unwrap());
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        fs::write(&path, b"evil").unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
        assert_eq!(
            storage.verify(WS, &contract, &proposal, 8, until).err(),
            Some(Error("ARTIFACT_DIGEST_MISMATCH"))
        );
        fs::remove_file(path).unwrap();
        assert_eq!(
            storage.verify(WS, &contract, &proposal, 8, until).err(),
            Some(Error("ARTIFACT_UNAVAILABLE"))
        );
    }

    #[test]
    fn one_budget_covers_both_configured_backends_without_digest_aliasing() {
        let scratch = Scratch::new();
        let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
        let until = deadline();
        let here = cas.install(&b"data"[..], 4, until).unwrap();
        let remote = s3("v1");
        let entries = [(&remote, Ok((Some("v1"), &b"data"[..])))];
        let reader = Reader::new(&entries, until);
        let contract = contract(&[("a", 4), ("b", 4)]);
        let proposal = bundle(&contract, &[("a", &remote), ("b", &here)]);
        let remote_only = NamedReturnStorage::default().with_s3(&reader);
        assert_eq!(
            remote_only.verify(WS, &contract, &proposal, 8, until).err(),
            Some(Error("ARTIFACT_BACKEND_MISMATCH"))
        );
        let storage = remote_only.with_local(&cas);
        assert_eq!(
            storage.verify(WS, &contract, &proposal, 7, until).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        assert!(reader.calls.borrow().is_empty());
        assert_eq!(
            storage
                .verify(WS, &contract, &proposal, 8, until)
                .unwrap()
                .bundle(),
            &proposal
        );
        assert_eq!(*reader.calls.borrow(), ["v1"]);
    }
}
