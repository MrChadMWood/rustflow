//! Small loopback-only transport for the disposable ordered fixture.

use super::*;
use std::cell::RefCell;

pub(super) struct FixtureS3 {
    endpoint: String,
    credentials: String,
    gets: RefCell<Vec<(String, String)>>,
}

struct FixtureResponse {
    status: u16,
    read: S3VersionRead<Cursor<Vec<u8>>>,
}

impl FixtureS3 {
    pub(super) fn configured(role: &str) -> Self {
        let endpoint = std::env::var("RUSTFLOW_TEST_ORDERED_MINIO").unwrap();
        assert!(
            endpoint
                .strip_prefix("http://127.0.0.1:")
                .and_then(|p| p.parse::<u16>().ok())
                .is_some_and(|port| port != 0)
        );
        let credentials = std::env::var(format!("RUSTFLOW_TEST_ORDERED_S3_{role}")).unwrap();
        // The private launcher emits only generated hex credentials. Do not
        // interpolate arbitrary strings into the curl config carried on stdin.
        assert!(credentials.split_once(':').is_some_and(|(key, secret)| {
            [key, secret]
                .iter()
                .all(|part| part.len() >= 20 && part.bytes().all(|b| b.is_ascii_hexdigit()))
        }));
        Self {
            endpoint,
            credentials,
            gets: RefCell::new(vec![]),
        }
    }

    pub(super) fn request(
        &self,
        method: &str,
        path: &str,
        data: Option<&[u8]>,
        deadline: Instant,
    ) -> Result<S3VersionRead<Cursor<Vec<u8>>>, S3VersionReadError> {
        let FixtureResponse { status, read } = self.exchange(method, path, data, deadline)?;
        (status == 200)
            .then_some(read)
            .ok_or(S3VersionReadError::Unverified)
    }

    pub(super) fn assert_put_denied(&self, path: &str, deadline: Instant) {
        let result = self
            .exchange("PUT", path, Some(b"denied"), deadline)
            .unwrap();
        assert_eq!(result.status, 403);
    }

    fn exchange(
        &self,
        method: &str,
        path: &str,
        data: Option<&[u8]>,
        deadline: Instant,
    ) -> Result<FixtureResponse, S3VersionReadError> {
        let error = S3VersionReadError::Unverified;
        let millis = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .min(5_000);
        if millis == 0 {
            return Err(error);
        }
        let mut curl = Command::new("curl");
        curl.args([
            "-q",
            "--config",
            "-",
            "--silent",
            "--noproxy",
            "*",
            "--max-time",
            &format!("{}.{:03}", millis / 1_000, millis % 1_000),
            "--max-filesize",
            "2048",
            "--http1.1",
            "--include",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--request",
            method,
        ]);
        if let Some(data) = data {
            // Only the test's short ASCII payloads are accepted here. Do not
            // use curl's @file syntax or pass credentials in the argument list.
            let data = std::str::from_utf8(data).map_err(|_| error)?;
            assert!(!data.starts_with('@'));
            curl.args(["--data-binary", data]);
        }
        let mut child = curl
            .arg(format!("{}{path}", self.endpoint))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| error)?;
        let config_result = writeln!(
            child.stdin.take().ok_or(error)?,
            "user = \"{}\"",
            self.credentials
        );
        let response = child.wait_with_output().map_err(|_| error)?;
        config_result.map_err(|_| error)?;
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
            .and_then(|status| status.parse().ok())
            .ok_or(error)?;
        let version = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-version-id"))
            .map(|(_, value)| value.trim().to_owned());
        Ok(FixtureResponse {
            status,
            read: S3VersionRead {
                returned_version_id: version,
                body: Cursor::new(response.stdout[split + 4..].to_vec()),
            },
        })
    }

    pub(super) fn reads(&self) -> Vec<(String, String)> {
        self.gets.borrow().clone()
    }
}

impl S3VersionReader for FixtureS3 {
    type Body = Cursor<Vec<u8>>;

    fn workspace(&self) -> &str {
        WS
    }

    fn bucket(&self) -> &str {
        BUCKET
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        // The private case is bounded to the two tiny fixture bodies and the
        // known provider version-token shape, not a general S3 client.
        assert!(byte_limit <= CONTENT.len() as u64);
        assert!(!version.is_empty() && version.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-'));
        self.gets.borrow_mut().push((key.into(), version.into()));
        self.request(
            "GET",
            &format!("/{BUCKET}/{key}?versionId={version}"),
            None,
            deadline,
        )
    }
}
