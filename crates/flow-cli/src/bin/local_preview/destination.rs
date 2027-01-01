//! Where lineage segments and history batches are written: a local
//! directory, or a bucket and key prefix of an S3-compatible store
//! (`s3://bucket/prefix`).
//!
//! An S3 destination reuses the artifact store's client
//! ([`S3Store`]): its endpoint, signing, TLS and deadlines.
//! Every object is placed once with a conditional write and never replaced
//! ([`S3Store::put_once`]); an object already there must hold the same
//! bytes. A worker resolves the applied credentials reference
//! ([`S3Credentials`]) when it writes: the access key pair from the named
//! environment variables or from an owner-private JSON file. The command
//! forms take an object store configuration file (`--object-store FILE`,
//! as for artifacts) for the endpoint and keys; the URL names the bucket
//! and prefix.

use flow_engine::destination::{Location, S3Credentials};
use flow_runtime::flow_artifacts::{ArtifactError, Placement, S3Keys, S3Store};
use std::path::{Path, PathBuf};

/// One opened destination.
#[derive(Debug)]
pub(crate) enum Target {
    Directory(PathBuf),
    S3(Box<S3Store>),
}

/// Why an object was not placed or read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The destination holds other bytes under the name.
    Diverged,
    /// The destination answered that it holds no such object.
    Absent,
    /// The destination could not be opened, reached or written.
    Unavailable,
}

impl From<ArtifactError> for Failure {
    fn from(error: ArtifactError) -> Self {
        match error {
            ArtifactError::Corrupt => Self::Diverged,
            _ => Self::Unavailable,
        }
    }
}

/// The bucket and key prefix of `s3://bucket[/prefix][/]`, or `None` when
/// `text` is not such a URL. The S3 client checks both names.
pub(crate) fn s3_url(text: &str) -> Option<(String, String)> {
    let rest = text.strip_prefix("s3://")?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    (!bucket.is_empty()).then(|| (bucket.to_owned(), prefix.to_owned()))
}

/// Open the applied `location`, resolving an S3 destination's credentials
/// reference in this process.
pub(crate) fn open(location: &Location) -> Result<Target, Failure> {
    match location {
        Location::Directory(directory) => Ok(Target::Directory(PathBuf::from(directory))),
        Location::S3(s3) => {
            let keys = match &s3.credentials {
                S3Credentials::Env {
                    access_key_id,
                    secret_access_key,
                } => {
                    let var = |name: &str| std::env::var(name).map_err(|_| Failure::Unavailable);
                    S3Keys::new(var(access_key_id)?, var(secret_access_key)?)
                }
                S3Credentials::File(path) => {
                    S3Keys::from_file(Path::new(path)).map_err(|_| Failure::Unavailable)?
                }
            };
            let config = keys.config(
                s3.endpoint.clone(),
                s3.region.clone(),
                s3.bucket.clone(),
                s3.prefix.clone(),
            );
            S3Store::new(config)
                .map(|store| Target::S3(Box::new(store)))
                .map_err(|_| Failure::Unavailable)
        }
    }
}

/// The artifact store of a target's `artifacts: {s3: ...}`: `value` is its
/// location as [`flow_engine::destination::s3_location`] reads it, with
/// the credentials reference resolved in this process. No secret is ever
/// passed on a command line or written for it.
pub(crate) fn artifact_store(value: &str) -> Result<S3Store, &'static str> {
    let value: serde_json::Value =
        serde_json::from_str(value).map_err(|_| "the s3 artifact store is not valid")?;
    let location = flow_engine::destination::s3_location(&value)
        .ok_or("the s3 artifact store is not valid")?;
    match open(&Location::S3(location)) {
        Ok(Target::S3(store)) => Ok(*store),
        _ => Err("the s3 artifact store cannot be opened (its credentials are not readable)"),
    }
}

/// A command form's destination: a directory (made absolute), or an
/// `s3://` URL with the endpoint and keys of the object store
/// configuration `object_store`.
pub(crate) fn from_command(
    destination: &Path,
    object_store: Option<&Path>,
) -> Result<Target, Failure> {
    let text = destination.to_str();
    match (text.and_then(s3_url), object_store) {
        (Some((bucket, prefix)), Some(config)) => S3Store::from_file(config)
            .and_then(|store| store.located(&bucket, &prefix))
            .map(|store| Target::S3(Box::new(store)))
            .map_err(|_| Failure::Unavailable),
        (None, None) if !text.is_some_and(|t| t.contains("://")) => {
            std::path::absolute(destination)
                .map(Target::Directory)
                .map_err(|_| Failure::Unavailable)
        }
        _ => Err(Failure::Unavailable),
    }
}

impl Target {
    /// The destination as reported: the directory, or `s3://bucket/prefix`.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Directory(path) => path.display().to_string(),
            Self::S3(store) => {
                let (bucket, prefix) = store.location();
                if prefix.is_empty() {
                    format!("s3://{bucket}")
                } else {
                    format!("s3://{bucket}/{prefix}")
                }
            }
        }
    }
}

/// Place `bytes` as object `name` of an S3 destination once.
pub(crate) fn put_once(store: &S3Store, name: &str, bytes: &[u8]) -> Result<(), Failure> {
    match store.put_once(name, bytes)? {
        Placement::Written | Placement::Present => Ok(()),
        Placement::Diverged => Err(Failure::Diverged),
    }
}

/// The bytes of object `name` of an S3 destination, at most `max`.
pub(crate) fn get(store: &S3Store, name: &str, max: u64) -> Result<Vec<u8>, Failure> {
    store.get_named(name, max)?.ok_or(Failure::Absent)
}

/// An S3 destination as an archive of outcome batches.
pub(crate) struct Batches<'a>(pub &'a S3Store);

impl flow_store::native_history::BatchObjects for Batches<'_> {
    fn read(&self, name: &str, max: u64) -> std::io::Result<Option<Vec<u8>>> {
        match self.0.get_named(name, max) {
            Ok(found) => Ok(found),
            Err(ArtifactError::Corrupt) => Err(flow_store::native_history::diverged()),
            Err(error) => Err(std::io::Error::other(error.to_string())),
        }
    }

    fn place(&self, name: &str, bytes: &[u8]) -> std::io::Result<()> {
        match self.0.put_once(name, bytes) {
            Ok(Placement::Written | Placement::Present) => Ok(()),
            Ok(Placement::Diverged) => Err(flow_store::native_history::diverged()),
            Err(error) => Err(std::io::Error::other(error.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_urls_name_a_bucket_and_an_optional_prefix() {
        assert_eq!(s3_url("s3://b"), Some(("b".into(), String::new())));
        assert_eq!(s3_url("s3://b/"), Some(("b".into(), String::new())));
        assert_eq!(
            s3_url("s3://b/team/lineage/"),
            Some(("b".into(), "team/lineage".into()))
        );
        assert_eq!(s3_url("s3://"), None);
        assert_eq!(s3_url("/srv/lineage"), None);
        assert_eq!(s3_url("https://b/x"), None);
    }

    #[test]
    fn a_command_needs_a_store_configuration_for_s3_and_none_for_a_directory() {
        assert!(matches!(
            from_command(Path::new("/srv/lineage"), None),
            Ok(Target::Directory(path)) if path == Path::new("/srv/lineage")
        ));
        for (destination, config) in [
            ("s3://bucket/prefix", None),
            ("/srv/lineage", Some(Path::new("/nonexistent/s3.json"))),
            ("https://host/x", None),
            (
                "s3://bucket/prefix",
                Some(Path::new("/nonexistent/s3.json")),
            ),
        ] {
            assert_eq!(
                from_command(Path::new(destination), config).unwrap_err(),
                Failure::Unavailable
            );
        }
    }

    #[test]
    fn applied_s3_credentials_are_resolved_from_the_environment_or_a_file() {
        let location = |credentials| {
            Location::S3(flow_engine::destination::S3Location {
                bucket: "rf-dest".into(),
                prefix: "sales".into(),
                endpoint: "http://127.0.0.1:9".into(),
                region: None,
                credentials,
            })
        };
        let missing = S3Credentials::Env {
            access_key_id: "RF_DESTINATION_TEST_UNSET_ID".into(),
            secret_access_key: "RF_DESTINATION_TEST_UNSET_SECRET".into(),
        };
        assert_eq!(open(&location(missing)).unwrap_err(), Failure::Unavailable);
        // Keys present in a private file. An environment variable the host
        // happens to set (such as PATH) is not a valid key on every host.
        let directory = std::env::temp_dir().join(format!(
            "rf-destination-keys-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let keys = directory.join("keys.json");
        std::fs::write(
            &keys,
            br#"{"access_key_id":"rfdestid","secret_access_key":"rfdestsecret"}"#,
        )
        .unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&keys, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let opened = open(&location(S3Credentials::File(
            keys.to_str().unwrap().into(),
        )));
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(opened.unwrap().describe(), "s3://rf-dest/sales");
        assert_eq!(
            open(&location(S3Credentials::File(
                "/nonexistent/keys.json".into()
            )))
            .unwrap_err(),
            Failure::Unavailable
        );
    }
}
