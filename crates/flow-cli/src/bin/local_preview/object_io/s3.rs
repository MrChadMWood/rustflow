//! The installed runner's deployment-configured versioned S3-compatible object
//! store: the one shared SigV4/HTTPS client in `flow_runtime::s3_client`, bound
//! to the runner's object namespace. The runner, never task code, holds the
//! credentials. Configuration schema, refusal codes, digest-signed uploads that
//! require a provider version, the bucket versioning check and exact-version
//! reads are the shared client's; this module only fixes the namespace.

use flow_model::artifact_ref::ArtifactRef;
use flow_runtime::s3_client;
use flow_store::native_task::local_preview::NAMESPACE;
use std::{io::Read, path::Path, time::Instant};

pub(in crate::runner) use s3_client::VersionReader;

#[derive(Debug)]
pub(in crate::runner) struct S3Store(s3_client::S3Store);

impl S3Store {
    /// Read the owner-private configuration file (see `s3_client::S3Store::from_file`).
    pub(in crate::runner) fn from_file(path: &Path) -> Result<Self, &'static str> {
        s3_client::S3Store::from_file(path).map(Self)
    }

    /// Refuse unless the bucket reports enabled versioning.
    pub(in crate::runner) fn require_versioned(
        &self,
        deadline: Instant,
    ) -> Result<(), &'static str> {
        self.0.require_versioned(deadline)
    }

    /// Upload one blob under its runner-namespace content key, signed with
    /// its digest as the payload hash, and pin the provider-returned version.
    pub(in crate::runner) fn put(
        &self,
        digest: &str,
        size: u64,
        body: impl Read,
        deadline: Instant,
    ) -> Result<ArtifactRef, &'static str> {
        self.0.put(NAMESPACE, digest, size, body, deadline)
    }

    /// One exact-version read port for runner-namespace references.
    pub(in crate::runner) fn reader(&self) -> VersionReader<'_> {
        self.0.reader(NAMESPACE)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{InputResolver, ObjectStore, StagedObject};
    use super::*;
    use std::{
        fs::{self, File},
        io::Write,
        net::TcpListener,
        os::unix::fs::OpenOptionsExt,
        sync::mpsc,
        thread,
        time::Duration,
    };

    fn serve(responses: Vec<Vec<u8>>) -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (send, receive) = mpsc::channel();
        thread::spawn(move || {
            for response in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut buf = [0; 4096];
                while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = stream.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let head = String::from_utf8_lossy(&raw).into_owned();
                let length = head
                    .lines()
                    .find_map(|l| l.strip_prefix("Content-Length: "))
                    .map(|v| v.trim().parse::<usize>().unwrap())
                    .unwrap_or(0);
                let end = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                while raw.len() < end + length {
                    let n = stream.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                send.send(head).unwrap();
                stream.write_all(&response).unwrap();
            }
        });
        (endpoint, receive)
    }

    fn reply(status: &str, headers: &[&str], body: &[u8]) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n", body.len());
        for header in headers {
            out.push_str(header);
            out.push_str("\r\n");
        }
        out.push_str("\r\n");
        let mut out = out.into_bytes();
        out.extend_from_slice(body);
        out
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    /// Open the store through the shipped configuration-file path.
    fn configured(endpoint: &str, mode: u32) -> Result<S3Store, &'static str> {
        let dir = std::env::temp_dir().join(format!(
            "flow-local-s3-wrapper-{}-{mode:o}-{}",
            std::process::id(),
            endpoint.rsplit(':').next().unwrap()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.json");
        let _ = fs::remove_file(&path);
        File::options()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&path)
            .unwrap()
            .write_all(
                format!(
                    r#"{{"endpoint":"{endpoint}","bucket":"flow-objects","access_key_id":"a","secret_access_key":"s3cr3t"}}"#
                )
                .as_bytes(),
            )
            .unwrap();
        let store = S3Store::from_file(&path);
        fs::remove_dir_all(&dir).unwrap();
        store
    }

    #[test]
    fn wrapper_uses_the_shared_configuration_and_versioning_refusals() {
        assert_eq!(
            configured("http://127.0.0.1:9", 0o644).unwrap_err(),
            s3_client::CONFIG
        );
        let (endpoint, heads) = serve(vec![
            reply(
                "200 OK",
                &[],
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
            ),
            reply("200 OK", &[], b"<VersioningConfiguration/>"),
            reply("403 Forbidden", &[], b""),
        ]);
        let store = configured(&endpoint, 0o600).unwrap();
        assert!(!format!("{store:?}").contains("s3cr3t"));
        assert_eq!(store.require_versioned(deadline()), Ok(()));
        assert!(
            heads
                .recv()
                .unwrap()
                .starts_with("GET /flow-objects?versioning= ")
        );
        assert_eq!(
            store.require_versioned(deadline()),
            Err(s3_client::UNVERSIONED)
        );
        assert_eq!(store.require_versioned(deadline()), Err(s3_client::DENIED));
    }

    #[test]
    fn staged_inputs_and_outputs_use_only_verified_exact_versions() {
        let payload = b"[1, 2, 3]".to_vec();
        let digest = flow_model::identity::blob_digest(&payload);
        let mut corrupt = payload.clone();
        corrupt[1] = b'9';
        let (endpoint, heads) = serve(vec![
            reply("200 OK", &["x-amz-version-id: v7"], b""),
            reply("200 OK", &["x-amz-version-id: v7"], &payload),
            reply("200 OK", &["x-amz-version-id: v7"], &corrupt),
            reply("200 OK", &["x-amz-version-id: v8"], &payload),
            // An upload without a usable version is never accepted.
            reply("200 OK", &["x-amz-version-id: null"], b""),
        ]);
        let store = configured(&endpoint, 0o600).unwrap();
        // Output: a frozen prefix is hashed, signed and pinned to the version.
        let output = StagedObject::output(64).unwrap();
        File::from(output.writer().unwrap())
            .write_all(&payload)
            .unwrap();
        let reference = output
            .freeze(64, payload.len() as u64)
            .unwrap()
            .store(ObjectStore::S3(&store), deadline())
            .unwrap();
        let head = heads.recv().unwrap();
        assert!(
            head.starts_with("PUT /flow-objects/rustflow/artifacts/"),
            "{head}"
        );
        let hash = digest.strip_prefix("sha256:").unwrap();
        assert!(
            head.lines()
                .any(|l| l == format!("x-amz-content-sha256: {hash}")),
            "{head}"
        );
        assert_eq!(reference.blob_digest(), digest);
        assert_eq!(reference.workspace_id(), NAMESPACE);
        assert_eq!(reference.s3_object().unwrap().version_id, "v7");
        // Input: only the exact verified version becomes a sealed stage.
        let stage =
            StagedObject::input(InputResolver::S3(&store), &reference, 64, deadline()).unwrap();
        let mut staged = Vec::new();
        File::from(stage.reader().unwrap())
            .read_to_end(&mut staged)
            .unwrap();
        assert_eq!(staged, payload);
        assert!(heads.recv().unwrap().contains("?versionId=v7 "));
        for expected in ["ARTIFACT_DIGEST_MISMATCH", "ARTIFACT_OBJECT_MISMATCH"] {
            assert_eq!(
                StagedObject::input(InputResolver::S3(&store), &reference, 64, deadline())
                    .err()
                    .map(|error| error.0),
                Some(expected)
            );
        }
        let _ = heads.recv();
        let _ = heads.recv();
        assert_eq!(
            store.put(&digest, payload.len() as u64, &payload[..], deadline()),
            Err(s3_client::UNVERSIONED)
        );
    }
}
