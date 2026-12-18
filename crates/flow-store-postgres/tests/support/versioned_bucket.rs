//! Test transport for the disposable MinIO fixture of the native-minio gate:
//! fixed loopback address, fixture credentials and bounded responses. This
//! is not a product S3 client.

use std::{
    cell::Cell,
    io::{Cursor, Write},
    process::{Command, Stdio},
    time::Instant,
};

use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};

pub struct VersionedBucket {
    pub endpoint: String,
    pub workspace: &'static str,
    pub bucket: &'static str,
    /// Version reads served; a historical replay must not add any.
    pub reads: Cell<usize>,
}

impl VersionedBucket {
    /// Create the bucket with versioning enabled.
    pub fn create(endpoint: String, workspace: &'static str, bucket: &'static str) -> Self {
        assert!(
            endpoint
                .strip_prefix("http://127.0.0.1:")
                .is_some_and(|port| port.parse::<u16>().is_ok())
        );
        let store = Self {
            endpoint,
            workspace,
            bucket,
            reads: Cell::new(0),
        };
        store
            .request("PUT", &format!("/{bucket}"), Some(b""))
            .unwrap();
        store
            .request(
                "PUT",
                &format!("/{bucket}?versioning"),
                Some(
                    b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                      <Status>Enabled</Status></VersioningConfiguration>",
                ),
            )
            .unwrap();
        store
    }

    /// Upload one object version and return the provider's version ID.
    pub fn put(&self, key: &str, bytes: &[u8]) -> String {
        self.request("PUT", &format!("/{}/{key}", self.bucket), Some(bytes))
            .unwrap()
            .returned_version_id
            .expect("versioned bucket returns a version ID")
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        data: Option<&[u8]>,
    ) -> Result<S3VersionRead<Cursor<Vec<u8>>>, S3VersionReadError> {
        let error = S3VersionReadError::Unverified;
        let mut curl = Command::new("curl");
        curl.args([
            "-q",
            "--silent",
            "--noproxy",
            "*",
            "--max-time",
            "5",
            "--max-filesize",
            "2048",
            "--http1.1",
            "--include",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--user",
            "fixture-user:fixture-password",
            "--request",
            method,
        ]);
        if data.is_some() {
            curl.args(["--data-binary", "@-", "-H", "Content-Type: application/xml"]);
        }
        let mut child = curl
            .arg(format!("{}{path}", self.endpoint))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| error)?;
        if let Some(data) = data {
            child
                .stdin
                .take()
                .ok_or(error)?
                .write_all(data)
                .map_err(|_| error)?;
        }
        let response = child.wait_with_output().map_err(|_| error)?;
        if !response.status.success() {
            return Err(error);
        }
        let split = response
            .stdout
            .windows(4)
            .position(|s| s == b"\r\n\r\n")
            .ok_or(error)?;
        let headers = std::str::from_utf8(&response.stdout[..split]).map_err(|_| error)?;
        let status = headers
            .lines()
            .next()
            .and_then(|line| line.split_ascii_whitespace().nth(1))
            .ok_or(error)?;
        let body = &response.stdout[split + 4..];
        if status == "404"
            && method == "GET"
            && path.contains("?versionId=")
            && body
                .windows(b"<Code>NoSuchVersion</Code>".len())
                .any(|s| s == b"<Code>NoSuchVersion</Code>")
        {
            return Err(S3VersionReadError::MissingVersion);
        }
        if !matches!(status, "200" | "204") {
            return Err(error);
        }
        let version = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-version-id"))
            .map(|(_, value)| value.trim().to_owned());
        Ok(S3VersionRead {
            returned_version_id: version,
            body: Cursor::new(body.to_vec()),
        })
    }
}

impl S3VersionReader for VersionedBucket {
    type Body = Cursor<Vec<u8>>;

    fn workspace(&self) -> &str {
        self.workspace
    }

    fn bucket(&self) -> &str {
        self.bucket
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        // MinIO fixture versions are UUIDs; this is not an AWS token encoder.
        assert!(version.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-'));
        self.reads.set(self.reads.get() + 1);
        self.request(
            "GET",
            &format!("/{}/{key}?versionId={version}", self.bucket),
            None,
        )
    }
}
