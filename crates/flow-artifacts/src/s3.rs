//! An S3-compatible bucket as an artifact store.
//!
//! One object per digest under `<prefix>/sha256/<aa>/<62 hex>`. The key is
//! the content, so a write is idempotent, concurrent writers agree, and no
//! bucket versioning is needed: there is never a second version of a key
//! with different bytes. A `put` verifies the bytes against the digest
//! before it sends them, signs the payload hash, and confirms the object
//! with a `HEAD` before it returns. Every read verifies size and digest.
//!
//! Transport: HTTP/1.1 path-style requests signed with AWS Signature Version
//! 4 (header form, signed payload hash), one connection per request, bounded
//! by a deadline around every socket operation. HTTPS uses rustls with the
//! configured CA bundle (or the system bundle). The process holds the
//! credentials (a configuration file, which should be private to the user;
//! never argv or logs).

use crate::{
    ArtifactError, ArtifactRef, ArtifactStore, Result, StoredObject, copy_verified, digest_hex,
    digest_of, expect, list_bounds,
};
use flow_model::identity::{hex, sha256_bytes};
use flow_model::native_task::valid_key;
use std::{
    fs::File,
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const MAX_CONFIG_BYTES: u64 = 16 * 1024;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_SMALL_BODY: usize = 64 * 1024;
/// A `ListObjectsV2` answer of at most [`crate::MAX_LIST`] keys.
const MAX_LIST_BODY: usize = 4 * 1024 * 1024;
const CHUNK: usize = 64 * 1024;
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);
const SYSTEM_CA_BUNDLES: [&str; 3] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
];
const CONFIG: ArtifactError = ArtifactError::Invalid("the S3 store configuration is not usable");

fn unavailable() -> ArtifactError {
    ArtifactError::Unreachable("the endpoint did not answer in time".into())
}

fn protocol() -> ArtifactError {
    ArtifactError::Unreachable("the endpoint answered with a malformed response".into())
}

fn unexpected(status: u16) -> ArtifactError {
    match status {
        401 | 403 => ArtifactError::Denied,
        _ => ArtifactError::Unreachable(format!("the endpoint answered with status {status}")),
    }
}

/// Where the objects are and how to reach them.
#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    /// `http://host[:port]` or `https://host[:port]`.
    pub endpoint: String,
    pub bucket: String,
    /// Key prefix inside the bucket, without leading or trailing `/`.
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub region: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    /// Absolute path of a PEM CA bundle for an HTTPS endpoint.
    #[serde(default)]
    pub ca_file: Option<String>,
    /// The store identity. Set it when processes reach the same bucket
    /// through different endpoint names; otherwise it is derived from the
    /// endpoint, bucket and prefix.
    #[serde(default)]
    pub identity: Option<String>,
    /// Bound on each request, in seconds.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
}

/// Secret material; never formatted.
#[derive(Clone)]
struct Secret(String);

#[derive(Debug, Clone)]
struct Endpoint {
    tls: bool,
    host: String,
    port: u16,
    /// Exact `Host` header value, which is also signed.
    authority: String,
}

#[derive(Clone)]
pub struct S3Store {
    identity: String,
    endpoint: Endpoint,
    region: String,
    bucket: String,
    prefix: String,
    access_key: String,
    secret: Secret,
    timeout: Duration,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl std::fmt::Debug for S3Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Store")
            .field("identity", &self.identity)
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

fn valid_bucket(bucket: &str) -> bool {
    let edge = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    (3..=63).contains(&bucket.len())
        && bucket.bytes().all(|b| edge(b) || b == b'-' || b == b'.')
        && edge(bucket.as_bytes()[0])
        && edge(bucket.as_bytes()[bucket.len() - 1])
}

fn valid_prefix(prefix: &str) -> bool {
    prefix.is_empty()
        || prefix.len() <= 256
            && prefix.split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            })
}

/// The bytes of one credentials file: a regular file, not a symlink, at
/// most 16 KiB. One that is not private to this user (mode 0600 or 0400,
/// owned by this user) is read after one warning.
fn read_private(path: &Path, what: &str) -> Result<Vec<u8>> {
    let file = File::options()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
        .map_err(|_| CONFIG)?;
    let meta = file.metadata().map_err(|_| CONFIG)?;
    if !meta.is_file() || meta.len() > MAX_CONFIG_BYTES {
        return Err(CONFIG);
    }
    crate::private::warn_unless_private(what, path, &meta);
    let mut raw = Vec::new();
    file.take(MAX_CONFIG_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|_| CONFIG)?;
    Ok(raw)
}

/// The access key pair of a JSON file (private to the user, or read after a
/// warning): its
/// `access_key_id` and `secret_access_key`. Other members (an object store
/// configuration's endpoint, bucket and so on) are not read, so a store
/// configuration file serves. The secret is never formatted.
pub struct S3Keys {
    pub access_key_id: String,
    secret_access_key: Secret,
}

impl std::fmt::Debug for S3Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Keys")
            .field("access_key_id", &self.access_key_id)
            .finish_non_exhaustive()
    }
}

impl S3Keys {
    pub fn new(access_key_id: String, secret_access_key: String) -> Self {
        Self {
            access_key_id,
            secret_access_key: Secret(secret_access_key),
        }
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        #[derive(serde::Deserialize)]
        struct Keys {
            access_key_id: String,
            secret_access_key: String,
        }
        let keys: Keys = serde_json::from_slice(&read_private(path, "S3 credentials file")?)
            .map_err(|_| CONFIG)?;
        Ok(Self::new(keys.access_key_id, keys.secret_access_key))
    }

    /// The configuration of a store at `endpoint` with these keys.
    pub fn config(
        self,
        endpoint: String,
        region: Option<String>,
        bucket: String,
        prefix: String,
    ) -> S3Config {
        S3Config {
            endpoint,
            bucket,
            prefix,
            region,
            access_key_id: self.access_key_id,
            secret_access_key: self.secret_access_key.0,
            ca_file: None,
            identity: None,
            timeout_seconds: None,
        }
    }
}

/// What [`S3Store::put_once`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// This call placed the bytes.
    Written,
    /// The object already held exactly these bytes.
    Present,
    /// The object holds other bytes; nothing was replaced.
    Diverged,
}

/// Whether `name` is a key below a prefix: `/`-separated nonempty parts of
/// letters, digits, `-`, `_` and `.`, none `.` or `..`.
fn valid_name(name: &str) -> bool {
    !name.is_empty() && valid_prefix(name)
}

impl S3Store {
    /// Read one JSON configuration file (a regular file, not a symlink; one
    /// that is not mode 0600 or 0400 and owned by this user is read after a
    /// warning).
    pub fn from_file(path: &Path) -> Result<Self> {
        Self::new(
            serde_json::from_slice(&read_private(path, "S3 configuration file")?)
                .map_err(|_| CONFIG)?,
        )
    }

    pub fn new(config: S3Config) -> Result<Self> {
        let endpoint = parse_endpoint(&config.endpoint).ok_or(CONFIG)?;
        let region = config.region.unwrap_or_else(|| "us-east-1".into());
        let token = |value: &str, max: usize| {
            (1..=max).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_graphic())
        };
        if !valid_bucket(&config.bucket)
            || !valid_prefix(&config.prefix)
            || !token(&config.access_key_id, 256)
            || !token(&config.secret_access_key, 256)
            || !(1..=32).contains(&region.len())
            || !region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || config.timeout_seconds == Some(0)
            || config.identity.as_deref().is_some_and(|id| !valid_key(id))
        {
            return Err(CONFIG);
        }
        let tls = if endpoint.tls {
            Some(tls_config(config.ca_file.as_deref())?)
        } else if config.ca_file.is_some() {
            return Err(CONFIG);
        } else {
            None
        };
        let identity = config.identity.unwrap_or_else(|| {
            let name = format!(
                "rustflow/artifact-store/s3\0{}\0{}\0{}",
                endpoint.authority, config.bucket, config.prefix
            );
            format!("s3-{}", &hex(&sha256_bytes(name.as_bytes()))[..32])
        });
        Ok(Self {
            identity,
            endpoint,
            region,
            bucket: config.bucket,
            prefix: config.prefix,
            access_key: config.access_key_id,
            secret: Secret(config.secret_access_key),
            timeout: config
                .timeout_seconds
                .map_or(DEFAULT_TIMEOUT, Duration::from_secs),
            tls,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The bucket and key prefix this handle addresses.
    pub fn location(&self) -> (&str, &str) {
        (&self.bucket, &self.prefix)
    }

    /// Create the configured bucket if it does not exist. For provisioning
    /// and fixtures; the store itself never needs it.
    pub fn create_bucket(&self) -> Result<()> {
        let deadline = Instant::now() + self.timeout;
        let path = format!("/{}", self.bucket);
        let mut response = self.send("PUT", &path, None, deadline)?;
        let status = response.status;
        let body = response.small_body(deadline).unwrap_or_default();
        match status {
            200 => Ok(()),
            409 if String::from_utf8_lossy(&body).contains("BucketAlreadyOwnedByYou") => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    /// The same endpoint and credentials, addressing `bucket` under
    /// `prefix` instead: a view for named objects ([`Self::put_once`],
    /// [`Self::get_named`]).
    pub fn located(&self, bucket: &str, prefix: &str) -> Result<Self> {
        if !valid_bucket(bucket) || !valid_prefix(prefix) {
            return Err(CONFIG);
        }
        let mut located = self.clone();
        bucket.clone_into(&mut located.bucket);
        prefix.clone_into(&mut located.prefix);
        Ok(located)
    }

    /// `/<bucket>/<prefix>/<name>`.
    fn named_path(&self, name: &str) -> Result<String> {
        if !valid_name(name) {
            return Err(ArtifactError::Invalid("not an object name"));
        }
        Ok(if self.prefix.is_empty() {
            format!("/{}/{name}", self.bucket)
        } else {
            format!("/{}/{}/{name}", self.bucket, self.prefix)
        })
    }

    /// The bytes of object `name` under the prefix, at most `max` of them,
    /// or `None` when the store answers that it holds no such key. A larger
    /// object is [`ArtifactError::Corrupt`].
    pub fn get_named(&self, name: &str, max: u64) -> Result<Option<Vec<u8>>> {
        let path = self.named_path(name)?;
        let deadline = Instant::now() + self.timeout;
        let mut response = self.send("GET", &path, None, deadline)?;
        match response.status {
            200 => {}
            404 => {
                let body = response.small_body(deadline)?;
                return if String::from_utf8_lossy(&body).contains("<Code>NoSuchKey</Code>") {
                    Ok(None)
                } else {
                    Err(unexpected(404))
                };
            }
            other => return Err(unexpected(other)),
        }
        let length = response
            .header("content-length")
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|_| response.header("transfer-encoding").is_none())
            .ok_or_else(protocol)?;
        if length > max {
            return Err(ArtifactError::Corrupt);
        }
        let max = usize::try_from(max).map_err(|_| ArtifactError::Invalid("too large"))?;
        response.bounded_body(deadline, max).map(Some)
    }

    /// The named objects under the prefix after `after`, in key order: at
    /// most `limit` (1 to 1000) of them, each with its size. A key that is
    /// not an object name ([`Self::get_named`]) is left out.
    pub fn list_named(&self, after: Option<&str>, limit: u32) -> Result<Vec<(String, u64)>> {
        if !(1..=1000).contains(&limit) || after.is_some_and(|name| !valid_name(name)) {
            return Err(ArtifactError::Invalid("not a listing"));
        }
        let deadline = Instant::now() + self.timeout;
        let prefix = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", self.prefix)
        };
        let start = after.map(|name| format!("{prefix}{name}"));
        let max_keys = limit.to_string();
        let mut query = vec![
            ("list-type", "2"),
            ("max-keys", max_keys.as_str()),
            ("prefix", prefix.as_str()),
        ];
        if let Some(start) = &start {
            query.push(("start-after", start.as_str()));
        }
        let path = format!("/{}", self.bucket);
        let mut response = self.send_query("GET", &path, &query, &[], None, deadline)?;
        let status = response.status;
        let body = response.bounded_body(deadline, MAX_LIST_BODY)?;
        if status != 200 {
            return Err(unexpected(status));
        }
        let text = std::str::from_utf8(&body).map_err(|_| protocol())?;
        let mut found = Vec::new();
        for contents in elements(text, "Contents") {
            let key = element(contents, "Key").ok_or_else(protocol)?;
            let Some(name) = key
                .strip_prefix(prefix.as_str())
                .filter(|name| valid_name(name))
            else {
                continue;
            };
            let size = element(contents, "Size")
                .and_then(|size| size.parse::<u64>().ok())
                .ok_or_else(protocol)?;
            found.push((name.to_owned(), size));
        }
        found.sort();
        found.dedup_by(|a, b| a.0 == b.0);
        found.truncate(limit as usize);
        Ok(found)
    }

    /// Place `bytes` as object `name` under the prefix exactly once: never
    /// replacing an object. An object already there must hold the same
    /// bytes ([`Placement::Present`]), else nothing is written
    /// ([`Placement::Diverged`]).
    ///
    /// The write is a conditional `PUT` (`If-None-Match: *`): a provider
    /// refuses it with 412 when the key exists, and the existing object is
    /// then compared. Because not every S3-compatible provider honours the
    /// condition, the object is read first and placed only when absent, and
    /// read back after the write: the acknowledgement is not the evidence,
    /// the object is. A provider that answers 501 to the condition gets the
    /// same unconditional write after the absence check.
    pub fn put_once(&self, name: &str, bytes: &[u8]) -> Result<Placement> {
        let max = bytes.len() as u64;
        let compare = |found: Option<Vec<u8>>| {
            found.map(|found| {
                if found == bytes {
                    Placement::Present
                } else {
                    Placement::Diverged
                }
            })
        };
        // A larger object holds other bytes.
        let read = || match self.get_named(name, max) {
            Err(ArtifactError::Corrupt) => Ok(Some(Placement::Diverged)),
            other => other.map(compare),
        };
        if let Some(found) = read()? {
            return Ok(found);
        }
        let path = self.named_path(name)?;
        let hash = hex(&sha256_bytes(bytes));
        let mut conditional = true;
        // A concurrent conditional write of the same key (409) is retried.
        for _ in 0..4 {
            let deadline = Instant::now() + self.timeout;
            let mut source = bytes;
            let headers: &[(&str, &str)] = if conditional {
                &[("If-None-Match", "*")]
            } else {
                &[]
            };
            let mut response = self.send_query(
                "PUT",
                &path,
                &[],
                headers,
                Some((&hash, max, &mut source)),
                deadline,
            )?;
            let status = response.status;
            let body = response.small_body(deadline).unwrap_or_default();
            let text = String::from_utf8_lossy(&body);
            match status {
                200 => {
                    return match read()? {
                        Some(Placement::Present) => Ok(Placement::Written),
                        Some(other) => Ok(other),
                        None => Err(ArtifactError::Unreachable(
                            "the acknowledged object is not readable".into(),
                        )),
                    };
                }
                412 => {
                    if let Some(found) = read()? {
                        return Ok(found);
                    }
                }
                409 => {}
                501 if conditional => conditional = false,
                400 if text.contains("XAmzContentSHA256Mismatch") => {
                    return Err(ArtifactError::Corrupt);
                }
                other => return Err(unexpected(other)),
            }
        }
        Err(ArtifactError::Unreachable(
            "the conditional write did not settle".into(),
        ))
    }

    fn path(&self, hex: &str) -> String {
        let prefix = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", self.prefix)
        };
        format!(
            "/{}/{prefix}sha256/{}/{}",
            self.bucket,
            &hex[..2],
            &hex[2..]
        )
    }

    /// `GET` the object: a 200 response positioned at its body, or the
    /// classified refusal. Only an authenticated `NoSuchKey` is `Missing`.
    fn open(&self, hex: &str, deadline: Instant) -> Result<Response> {
        let mut response = self.send("GET", &self.path(hex), None, deadline)?;
        match response.status {
            200 => Ok(response),
            404 => {
                let body = response.small_body(deadline)?;
                if String::from_utf8_lossy(&body).contains("<Code>NoSuchKey</Code>") {
                    Err(ArtifactError::Missing)
                } else {
                    Err(unexpected(404))
                }
            }
            other => Err(unexpected(other)),
        }
    }

    fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<(&str, u64, &mut dyn Read)>,
        deadline: Instant,
    ) -> Result<Response> {
        self.send_query(method, path, &[], &[], body, deadline)
    }

    /// One request; `headers` are sent unsigned after the signed ones.
    fn send_query(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        headers: &[(&str, &str)],
        body: Option<(&str, u64, &mut dyn Read)>,
        deadline: Instant,
    ) -> Result<Response> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| unavailable())?;
        let (payload_hash, length) = match &body {
            Some((hash, size, _)) => (*hash, *size),
            None => (EMPTY_SHA256, 0),
        };
        let query = canonical_query(query);
        let authorization = self.authorization(method, path, &query, payload_hash, now);
        let target = if query.is_empty() {
            canonical_uri(path)
        } else {
            format!("{}?{query}", canonical_uri(path))
        };
        let mut head = format!(
            "{method} {target} HTTP/1.1\r\nHost: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {payload_hash}\r\nAuthorization: {authorization}\r\nConnection: close\r\n",
            self.endpoint.authority,
            amz_date(now.as_secs()),
        );
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if body.is_some() {
            head.push_str(&format!("Content-Length: {length}\r\n"));
        }
        head.push_str("\r\n");
        let mut connection = self.connect(deadline)?;
        connection.write_all_by(head.as_bytes(), deadline)?;
        if let Some((_, size, reader)) = body {
            let mut buffer = vec![0; CHUNK];
            let mut remaining = size;
            while remaining > 0 {
                let want = remaining.min(CHUNK as u64) as usize;
                let read = match reader.read(&mut buffer[..want]) {
                    Ok(0) => return Err(ArtifactError::Corrupt),
                    Ok(read) => read,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => {
                        return Err(ArtifactError::Unreachable(format!("source: {error}")));
                    }
                };
                connection.write_all_by(&buffer[..read], deadline)?;
                remaining -= read as u64;
            }
        }
        connection.flush_by(deadline)?;
        Response::read(connection, deadline)
    }

    fn authorization(
        &self,
        method: &str,
        path: &str,
        canonical_query: &str,
        payload_hash: &str,
        now: Duration,
    ) -> String {
        let date_time = amz_date(now.as_secs());
        let date = &date_time[..8];
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let signed = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!(
            "{method}\n{}\n{canonical_query}\nhost:{}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{date_time}\n\n{signed}\n{payload_hash}",
            canonical_uri(path),
            self.endpoint.authority,
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{date_time}\n{scope}\n{}",
            hex(&sha256_bytes(canonical.as_bytes()))
        );
        let mut key = hmac(format!("AWS4{}", self.secret.0).as_bytes(), date.as_bytes());
        key = hmac(&key, self.region.as_bytes());
        key = hmac(&key, b"s3");
        key = hmac(&key, b"aws4_request");
        let signature = hex(&hmac(&key, string_to_sign.as_bytes()));
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            self.access_key
        )
    }

    fn connect(&self, deadline: Instant) -> Result<Connection> {
        let addresses = (self.endpoint.host.as_str(), self.endpoint.port)
            .to_socket_addrs()
            .map_err(|_| unavailable())?;
        let mut stream = None;
        for address in addresses {
            let remaining = remaining(deadline)?;
            if let Ok(connected) = TcpStream::connect_timeout(&address, remaining) {
                stream = Some(connected);
                break;
            }
        }
        let stream = stream.ok_or_else(unavailable)?;
        let _ = stream.set_nodelay(true);
        match &self.tls {
            None => Ok(Connection::Plain(stream)),
            Some(config) => {
                let name = rustls::pki_types::ServerName::try_from(self.endpoint.host.clone())
                    .map_err(|_| CONFIG)?;
                let client =
                    rustls::ClientConnection::new(config.clone(), name).map_err(|_| CONFIG)?;
                Ok(Connection::Tls(Box::new(rustls::StreamOwned::new(
                    client, stream,
                ))))
            }
        }
    }
}

/// Fixture seams for the fault cases; never part of a shipped command.
#[cfg(feature = "conformance")]
impl S3Store {
    /// Lose the object of `artifact`, or replace it with other bytes of the
    /// same length, the way an operator mistake or a lifecycle rule would.
    pub fn damage(&self, artifact: &ArtifactRef, fault: flow_store_api::InputFault) {
        let (hash, _) = expect(&self.identity, artifact).unwrap();
        let deadline = Instant::now() + self.timeout;
        let path = self.path(&hash);
        let mut response = match fault {
            flow_store_api::InputFault::Missing | flow_store_api::InputFault::Expired => {
                self.send("DELETE", &path, None, deadline).unwrap()
            }
            flow_store_api::InputFault::Corrupt => {
                let mut bytes = self.get(artifact).unwrap();
                bytes[0] ^= 0xff;
                let other = hex(&sha256_bytes(&bytes));
                let mut source = bytes.as_slice();
                self.send(
                    "PUT",
                    &path,
                    Some((&other, bytes.len() as u64, &mut source)),
                    deadline,
                )
                .unwrap()
            }
        };
        assert!(matches!(response.status, 200 | 204), "{}", response.status);
        let _ = response.small_body(deadline);
    }
}

impl ArtifactStore for S3Store {
    fn identity(&self) -> &str {
        &self.identity
    }

    fn put(&self, digest: &str, size: u64, source: &mut dyn Read) -> Result<ArtifactRef> {
        let artifact = ArtifactRef {
            store: self.identity.clone(),
            digest: digest.to_owned(),
            size: i64::try_from(size)
                .map_err(|_| ArtifactError::Invalid("the size is too large"))?,
        };
        let (hash, _) = expect(&self.identity, &artifact)?;
        // Verified here before a byte is sent: the key is the content, so
        // wrong bytes must never reach it, and not every provider checks the
        // signed payload hash. The object is held in memory for that.
        let mut bytes = Vec::new();
        let verified = copy_verified(source, &mut bytes, digest, size)
            .map_err(|error| ArtifactError::Unreachable(format!("source: {error}")))?;
        if !verified {
            return Err(ArtifactError::Corrupt);
        }
        let deadline = Instant::now() + self.timeout;
        let path = self.path(&hash);
        let mut source = bytes.as_slice();
        let mut response = self.send("PUT", &path, Some((&hash, size, &mut source)), deadline)?;
        let status = response.status;
        let body = response.small_body(deadline).unwrap_or_default();
        match status {
            200 => {}
            // The provider hashed the payload and it is not the digest's.
            400 if String::from_utf8_lossy(&body).contains("XAmzContentSHA256Mismatch") => {
                return Err(ArtifactError::Corrupt);
            }
            other => return Err(unexpected(other)),
        }
        // The acknowledgement is not the evidence: the object is.
        self.probe(&artifact)?;
        Ok(artifact)
    }

    fn read(&self, artifact: &ArtifactRef, sink: &mut dyn Write) -> Result<()> {
        let (hash, size) = expect(&self.identity, artifact)?;
        let deadline = Instant::now() + self.timeout;
        let response = self.open(&hash, deadline)?;
        let length = response
            .header("content-length")
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|_| response.header("transfer-encoding").is_none())
            .ok_or_else(protocol)?;
        if length != size {
            return Err(ArtifactError::Corrupt);
        }
        let mut body = Body {
            response,
            remaining: length,
            deadline,
        };
        match copy_verified(&mut body, sink, &artifact.digest, size) {
            Ok(true) => Ok(()),
            Ok(false) => Err(ArtifactError::Corrupt),
            Err(error) => Err(ArtifactError::Unreachable(format!("read: {error}"))),
        }
    }

    fn list(&self, after: Option<&str>, limit: u32) -> Result<Vec<StoredObject>> {
        let limit = list_bounds(after, limit)?;
        let deadline = Instant::now() + self.timeout;
        let root = self.path(&"0".repeat(64));
        // `/<bucket>/<prefix>/sha256/`: the key prefix every object has.
        let prefix = root[self.bucket.len() + 2..root.len() - 65].to_owned();
        let start = after.map(|digest| {
            let hex = &digest["sha256:".len()..];
            format!("{prefix}{}/{}", &hex[..2], &hex[2..])
        });
        let max_keys = limit.to_string();
        let mut query = vec![
            ("list-type", "2"),
            ("max-keys", max_keys.as_str()),
            ("prefix", prefix.as_str()),
        ];
        if let Some(start) = &start {
            query.push(("start-after", start.as_str()));
        }
        let path = format!("/{}", self.bucket);
        let mut response = self.send_query("GET", &path, &query, &[], None, deadline)?;
        let status = response.status;
        let body = response.bounded_body(deadline, MAX_LIST_BODY)?;
        if status != 200 {
            return Err(unexpected(status));
        }
        let text = std::str::from_utf8(&body).map_err(|_| protocol())?;
        let mut found = Vec::new();
        for contents in elements(text, "Contents") {
            let key = element(contents, "Key").ok_or_else(protocol)?;
            // Keys under the prefix that are not an object address are not
            // objects of this store.
            let Some(rest) = key.strip_prefix(prefix.as_str()) else {
                continue;
            };
            let Some(digest) = rest
                .split_once('/')
                .filter(|(shard, tail)| shard.len() == 2 && tail.len() == 62)
                .and_then(|(shard, tail)| digest_of(&format!("{shard}{tail}")))
            else {
                continue;
            };
            let size = element(contents, "Size")
                .and_then(|size| size.parse::<u64>().ok())
                .ok_or_else(protocol)?;
            let modified_at_ms = element(contents, "LastModified")
                .and_then(parse_time_ms)
                .ok_or_else(protocol)?;
            found.push(StoredObject {
                digest,
                size,
                modified_at_ms,
            });
        }
        found.sort_by(|a, b| a.digest.cmp(&b.digest));
        found.dedup_by(|a, b| a.digest == b.digest);
        found.truncate(limit);
        Ok(found)
    }

    fn delete(&self, digest: &str) -> Result<()> {
        let hash = digest_hex(digest)?;
        let deadline = Instant::now() + self.timeout;
        let mut response = self.send("DELETE", &self.path(hash), None, deadline)?;
        let status = response.status;
        let _ = response.small_body(deadline);
        match status {
            // S3 answers 204 for an absent key too.
            200 | 204 => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    fn probe(&self, artifact: &ArtifactRef) -> Result<()> {
        let (hash, size) = expect(&self.identity, artifact)?;
        let deadline = Instant::now() + self.timeout;
        let response = self.send("HEAD", &self.path(&hash), None, deadline)?;
        let response = match response.status {
            200 => response,
            // A HEAD carries no error code; ask again with one that does.
            404 => self.open(&hash, deadline)?,
            other => return Err(unexpected(other)),
        };
        let length = response
            .header("content-length")
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(protocol)?;
        if length == size {
            Ok(())
        } else {
            Err(ArtifactError::Corrupt)
        }
    }
}

struct Body {
    response: Response,
    remaining: u64,
    deadline: Instant,
}

impl Read for Body {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        let want = self.remaining.min(buf.len() as u64) as usize;
        let count = self.response.read_body(&mut buf[..want], self.deadline)?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.remaining -= count as u64;
        Ok(count)
    }
}

enum Connection {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Connection {
    fn tcp(&self) -> &TcpStream {
        match self {
            Self::Plain(stream) => stream,
            Self::Tls(stream) => &stream.sock,
        }
    }

    fn arm(&self, deadline: Instant) -> Result<()> {
        let remaining = remaining(deadline)?;
        let tcp = self.tcp();
        tcp.set_read_timeout(Some(remaining))
            .and_then(|()| tcp.set_write_timeout(Some(remaining)))
            .map_err(|_| unavailable())
    }

    fn write_all_by(&mut self, mut bytes: &[u8], deadline: Instant) -> Result<()> {
        while !bytes.is_empty() {
            self.arm(deadline)?;
            let written = match self {
                Self::Plain(stream) => stream.write(bytes),
                Self::Tls(stream) => stream.write(bytes),
            };
            match written {
                Ok(0) => return Err(unavailable()),
                Ok(count) => bytes = &bytes[count..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return Err(unavailable()),
            }
        }
        Ok(())
    }

    fn flush_by(&mut self, deadline: Instant) -> Result<()> {
        self.arm(deadline)?;
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
        .map_err(|_| unavailable())
    }

    fn read_by(&mut self, buf: &mut [u8], deadline: Instant) -> io::Result<usize> {
        self.arm(deadline)
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?;
        loop {
            let read = match self {
                Self::Plain(stream) => stream.read(buf),
                Self::Tls(stream) => stream.read(buf),
            };
            match read {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                other => return other,
            }
        }
    }
}

struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    connection: Connection,
    buffered: Vec<u8>,
}

impl Response {
    fn read(mut connection: Connection, deadline: Instant) -> Result<Self> {
        let mut raw = Vec::new();
        let mut chunk = [0; 4096];
        let end = loop {
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break end;
            }
            if raw.len() > MAX_HEADER_BYTES {
                return Err(protocol());
            }
            let count = connection
                .read_by(&mut chunk, deadline)
                .map_err(|_| unavailable())?;
            if count == 0 {
                return Err(unavailable());
            }
            raw.extend_from_slice(&chunk[..count]);
        };
        let head = std::str::from_utf8(&raw[..end]).map_err(|_| protocol())?;
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| {
                let mut parts = line.split(' ');
                (parts.next()?.starts_with("HTTP/1."))
                    .then(|| parts.next()?.parse::<u16>().ok())
                    .flatten()
            })
            .ok_or_else(protocol)?;
        let headers = lines
            .map(|line| {
                line.split_once(':')
                    .map(|(name, value)| {
                        (name.trim().to_ascii_lowercase(), value.trim().to_owned())
                    })
                    .ok_or_else(protocol)
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            status,
            headers,
            connection,
            buffered: raw[end + 4..].to_vec(),
        })
    }

    fn header(&self, name: &str) -> Option<&str> {
        let mut values = self.headers.iter().filter(|(key, _)| key == name);
        let first = values.next()?;
        // A repeated identity header is ambiguous evidence.
        values.next().is_none().then_some(first.1.as_str())
    }

    fn read_body(&mut self, buf: &mut [u8], deadline: Instant) -> io::Result<usize> {
        if !self.buffered.is_empty() {
            let count = self.buffered.len().min(buf.len());
            buf[..count].copy_from_slice(&self.buffered[..count]);
            self.buffered.drain(..count);
            return Ok(count);
        }
        self.connection.read_by(buf, deadline)
    }

    /// A bounded diagnostic or metadata body (identity or chunked framing).
    fn small_body(&mut self, deadline: Instant) -> Result<Vec<u8>> {
        self.bounded_body(deadline, MAX_SMALL_BODY)
    }

    /// A body of at most `max` bytes (identity or chunked framing).
    fn bounded_body(&mut self, deadline: Instant, max: usize) -> Result<Vec<u8>> {
        let chunked = self
            .header("transfer-encoding")
            .is_some_and(|value| value.eq_ignore_ascii_case("chunked"));
        let length = self
            .header("content-length")
            .and_then(|value| value.parse::<usize>().ok());
        let mut raw = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            if length.is_some_and(|length| raw.len() >= length) || raw.len() > max {
                break;
            }
            if chunked && chunked_complete(&raw) {
                break;
            }
            let count = self
                .read_body(&mut chunk, deadline)
                .map_err(|_| unavailable())?;
            if count == 0 {
                break;
            }
            raw.extend_from_slice(&chunk[..count]);
        }
        if raw.len() > max {
            return Err(protocol());
        }
        if chunked {
            return dechunk(&raw).ok_or_else(protocol);
        }
        if let Some(length) = length {
            if raw.len() < length {
                return Err(unavailable());
            }
            raw.truncate(length);
        }
        Ok(raw)
    }
}

fn chunked_complete(raw: &[u8]) -> bool {
    raw.ends_with(b"0\r\n\r\n") && dechunk(raw).is_some()
}

fn dechunk(mut raw: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line = raw.windows(2).position(|w| w == b"\r\n")?;
        let size_text = std::str::from_utf8(&raw[..line]).ok()?;
        let size = usize::from_str_radix(size_text.split(';').next()?.trim(), 16).ok()?;
        raw = &raw[line + 2..];
        if size == 0 {
            return Some(out);
        }
        out.extend_from_slice(raw.get(..size)?);
        raw = raw.get(size..)?.strip_prefix(b"\r\n")?;
    }
}

/// The text of every `<name>...</name>` element of `xml`, in order. Enough
/// for the flat answers of `ListObjectsV2`; never a general XML reader.
fn elements<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut found = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        found.push(&after[..end]);
        rest = &after[end + close.len()..];
    }
    found
}

fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    elements(xml, name).into_iter().next()
}

/// Unix milliseconds of an S3 time such as `2026-12-24T10:00:00.000Z`.
fn parse_time_ms(text: &str) -> Option<i64> {
    let text = text.strip_suffix('Z')?;
    let (date, time) = text.split_once('T')?;
    let mut date = date.split('-').map(|part| part.parse::<i64>().ok());
    let (year, month, day) = (date.next()??, date.next()??, date.next()??);
    let (clock, fraction) = match time.split_once('.') {
        Some((clock, fraction)) => (clock, fraction),
        None => (time, "0"),
    };
    let mut clock = clock.split(':').map(|part| part.parse::<i64>().ok());
    let (hour, minute, second) = (clock.next()??, clock.next()??, clock.next()??);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let millis = format!("{fraction:0<3}")[..3].parse::<i64>().ok()?;
    // Days since 1970-01-01 of a proleptic Gregorian date.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 24 + hour) * 60 + minute) * 60_000 + second * 1000 + millis)
}

fn remaining(deadline: Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(unavailable)
}

fn parse_endpoint(text: &str) -> Option<Endpoint> {
    let (tls, rest) = if let Some(rest) = text.strip_prefix("https://") {
        (true, rest)
    } else {
        (false, text.strip_prefix("http://")?)
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.is_empty()
        || !authority
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-.:[]".contains(&b))
    {
        return None;
    }
    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, after) = bracketed.split_once(']')?;
        let port = match after {
            "" => None,
            port => Some(port.strip_prefix(':')?),
        };
        (host, port)
    } else {
        match authority.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if host.is_empty() || host.contains(':') && !authority.starts_with('[') {
        return None;
    }
    let port = match port {
        Some(port) => port.parse::<u16>().ok().filter(|port| *port != 0)?,
        None if tls => 443,
        None => 80,
    };
    Some(Endpoint {
        tls,
        host: host.to_owned(),
        port,
        authority: authority.to_owned(),
    })
}

fn tls_config(ca_file: Option<&str>) -> Result<Arc<rustls::ClientConfig>> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let path = match ca_file {
        Some(path) if Path::new(path).is_absolute() => path,
        Some(_) => return Err(CONFIG),
        None => SYSTEM_CA_BUNDLES
            .into_iter()
            .find(|path| Path::new(path).is_file())
            .ok_or(CONFIG)?,
    };
    let mut roots = rustls::RootCertStore::empty();
    for certificate in CertificateDer::pem_file_iter(path).map_err(|_| CONFIG)? {
        roots
            .add(certificate.map_err(|_| CONFIG)?)
            .map_err(|_| CONFIG)?;
    }
    if roots.is_empty() {
        return Err(CONFIG);
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| CONFIG)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&sha256_bytes(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(64 + data.len());
    inner.extend(block.iter().map(|b| b ^ 0x36));
    inner.extend_from_slice(data);
    let mut outer = Vec::with_capacity(96);
    outer.extend(block.iter().map(|b| b ^ 0x5c));
    outer.extend_from_slice(&sha256_bytes(&inner));
    sha256_bytes(&outer)
}

fn uri_encode(value: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) || (keep_slash && byte == b'/') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn canonical_uri(path: &str) -> String {
    uri_encode(path, true)
}

fn canonical_query(query: &[(&str, &str)]) -> String {
    let mut pairs: Vec<_> = query
        .iter()
        .map(|(key, value)| (uri_encode(key, false), uri_encode(value, false)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn amz_date(seconds: u64) -> String {
    let days = (seconds / 86_400) as i64;
    let rem = seconds % 86_400;
    // Civil date from days since 1970-01-01 (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::identity::blob_digest;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    fn config(endpoint: &str) -> S3Config {
        S3Config {
            endpoint: endpoint.into(),
            bucket: "examplebucket".into(),
            prefix: String::new(),
            region: None,
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            ca_file: None,
            identity: None,
            timeout_seconds: Some(10),
        }
    }

    fn store(endpoint: &str) -> S3Store {
        S3Store::new(config(endpoint)).unwrap()
    }

    #[test]
    fn signature_v4_matches_the_published_get_bucket_lifecycle_example() {
        // AWS S3 API reference, "Signature Calculations for the Authorization
        // Header", example GET Bucket Lifecycle (virtual-hosted request).
        let store = store("http://examplebucket.s3.amazonaws.com");
        let when = Duration::from_secs(1_369_353_600); // 2013-05-24T00:00:00Z
        assert_eq!(amz_date(when.as_secs()), "20130524T000000Z");
        let header = store.authorization(
            "GET",
            "/",
            &canonical_query(&[("lifecycle", "")]),
            EMPTY_SHA256,
            when,
        );
        assert_eq!(
            header,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;x-amz-content-sha256;x-amz-date, \
             Signature=fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
        );
        assert!(!format!("{store:?}").contains("EXAMPLEKEY"));
    }

    #[test]
    fn hmac_matches_rfc_4231_case_2() {
        assert_eq!(
            hex(&hmac(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn configuration_is_strict_and_identity_is_stable() {
        let a = store("http://127.0.0.1:9000");
        assert_eq!(a.identity(), store("http://127.0.0.1:9000/").identity());
        assert!(valid_key(a.identity()));
        assert_ne!(a.identity(), store("http://127.0.0.1:9001").identity());
        let with = |change: &dyn Fn(&mut S3Config)| {
            let mut config = config("http://127.0.0.1:9000");
            change(&mut config);
            S3Store::new(config)
        };
        assert_ne!(
            with(&|c| c.prefix = "team/a".into()).unwrap().identity(),
            a.identity()
        );
        assert_eq!(
            with(&|c| c.identity = Some("shared".into()))
                .unwrap()
                .identity(),
            "shared"
        );
        for refused in [
            with(&|c| c.endpoint = "ftp://host".into()),
            with(&|c| c.bucket = "Upper".into()),
            with(&|c| c.prefix = "/lead".into()),
            with(&|c| c.prefix = "a/../b".into()),
            with(&|c| c.secret_access_key = "has space".into()),
            with(&|c| c.ca_file = Some("/etc/ssl/cert.pem".into())),
            with(&|c| c.identity = Some("not a key".into())),
            with(&|c| c.timeout_seconds = Some(0)),
        ] {
            assert_eq!(refused.unwrap_err(), CONFIG);
        }
        assert!(
            serde_json::from_str::<S3Config>(
                r#"{"endpoint":"http://h","bucket":"abc","access_key_id":"a","secret_access_key":"s","other":1}"#
            )
            .is_err()
        );
    }

    /// One-shot fake provider: answers each accepted request with the next
    /// canned response and reports the request head it received.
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

    fn head_reply(status: &str, length: usize) -> Vec<u8> {
        format!("HTTP/1.1 {status}\r\nContent-Length: {length}\r\n\r\n").into_bytes()
    }

    const NO_KEY: &[u8] = b"<Error><Code>NoSuchKey</Code></Error>";

    #[test]
    fn a_put_is_confirmed_by_the_object_and_never_sends_the_secret() {
        let value = b"the value";
        let digest = blob_digest(value);
        let hash = &digest[7..];
        let (endpoint, heads) = serve(vec![
            reply("200 OK", &[], b""),
            head_reply("200 OK", value.len()),
            // Acknowledged, but the object is not there: not durable.
            reply("200 OK", &[], b""),
            head_reply("404 Not Found", 0),
            reply("404 Not Found", &[], NO_KEY),
            reply(
                "400 Bad Request",
                &[],
                b"<Error><Code>XAmzContentSHA256Mismatch</Code></Error>",
            ),
            reply(
                "403 Forbidden",
                &[],
                b"<Error><Code>AccessDenied</Code></Error>",
            ),
            reply("503 Slow Down", &[], b""),
        ]);
        let store = store(&endpoint);
        let artifact = store.put_bytes(value).unwrap();
        assert_eq!(
            (artifact.store.as_str(), artifact.size, &artifact.digest),
            (store.identity(), 9, &digest)
        );
        let put = heads.recv().unwrap();
        let key = format!("/examplebucket/sha256/{}/{}", &hash[..2], &hash[2..]);
        assert!(put.starts_with(&format!("PUT {key} HTTP/1.1\r\n")), "{put}");
        assert!(put.contains(&format!("x-amz-content-sha256: {hash}\r\n")));
        assert!(put.contains("Content-Length: 9\r\n"));
        assert!(!put.contains("EXAMPLEKEY"));
        assert!(
            heads
                .recv()
                .unwrap()
                .starts_with(&format!("HEAD {key} HTTP/1.1\r\n"))
        );
        assert_eq!(store.put_bytes(value), Err(ArtifactError::Missing));
        for _ in 0..3 {
            heads.recv().unwrap();
        }
        assert_eq!(store.put_bytes(value), Err(ArtifactError::Corrupt));
        assert_eq!(store.put_bytes(value), Err(ArtifactError::Denied));
        assert!(matches!(
            store.put_bytes(value),
            Err(ArtifactError::Unreachable(_))
        ));
        // A source shorter than the declared size never completes a request.
        let unreachable = S3Store::new(config("http://127.0.0.1:1")).unwrap();
        assert!(matches!(
            unreachable.put_bytes(value),
            Err(ArtifactError::Unreachable(_))
        ));
    }

    #[test]
    fn reads_verify_size_and_digest_and_classify_every_refusal() {
        let value = b"the value";
        let (endpoint, _heads) = serve(vec![
            reply("200 OK", &[], value),
            reply("200 OK", &[], b"THE value"),
            reply("200 OK", &[], b"the value and more"),
            reply("404 Not Found", &[], NO_KEY),
            reply(
                "404 Not Found",
                &[],
                b"<Error><Code>NoSuchBucket</Code></Error>",
            ),
            reply("403 Forbidden", &[], b""),
            b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nthe".to_vec(),
            head_reply("200 OK", 9),
            head_reply("200 OK", 8),
        ]);
        let store = store(&endpoint);
        let artifact = ArtifactRef {
            store: store.identity().to_owned(),
            digest: blob_digest(value),
            size: 9,
        };
        assert_eq!(store.get(&artifact).unwrap(), value);
        assert_eq!(store.get(&artifact), Err(ArtifactError::Corrupt));
        assert_eq!(store.get(&artifact), Err(ArtifactError::Corrupt));
        assert_eq!(store.get(&artifact), Err(ArtifactError::Missing));
        // Only an authenticated NoSuchKey proves the object is gone.
        assert!(matches!(
            store.get(&artifact),
            Err(ArtifactError::Unreachable(_))
        ));
        assert_eq!(store.get(&artifact), Err(ArtifactError::Denied));
        assert!(matches!(
            store.get(&artifact),
            Err(ArtifactError::Unreachable(_))
        ));
        assert_eq!(store.probe(&artifact), Ok(()));
        assert_eq!(store.probe(&artifact), Err(ArtifactError::Corrupt));
        let other = ArtifactRef {
            store: "elsewhere".into(),
            ..artifact
        };
        assert_eq!(store.get(&other), Err(ArtifactError::WrongStore));
    }

    #[test]
    fn list_answers_are_parsed_and_foreign_keys_skipped() {
        assert_eq!(parse_time_ms("1970-01-01T00:00:00.000Z"), Some(0));
        assert_eq!(
            parse_time_ms("2026-12-24T10:00:01.5Z"),
            Some(1_798_106_401_500)
        );
        assert_eq!(
            parse_time_ms("2026-12-24T10:00:01Z"),
            Some(1_798_106_401_000)
        );
        assert_eq!(parse_time_ms("2026-13-01T00:00:00Z"), None);
        assert_eq!(amz_date(1_798_106_401), "20261224T100001Z");
        let hex = &blob_digest(b"x")[7..];
        let other = &blob_digest(b"y")[7..];
        let body = format!(
            "<ListBucketResult><Contents><Key>p/sha256/{}/{}</Key>\
             <LastModified>2026-12-24T10:00:01.000Z</LastModified><Size>1</Size></Contents>\
             <Contents><Key>p/sha256/zz/readme</Key><LastModified>2026-12-24T10:00:01.000Z\
             </LastModified><Size>3</Size></Contents>\
             <Contents><Key>p/sha256/{}/{}</Key>\
             <LastModified>2026-12-24T10:00:02.000Z</LastModified><Size>1</Size></Contents>\
             </ListBucketResult>",
            &other[..2],
            &other[2..],
            &hex[..2],
            &hex[2..]
        );
        let (endpoint, requests) = serve(vec![
            reply("200 OK", &[], body.as_bytes()),
            reply("204 No Content", &[], b""),
        ]);
        let mut config = config(&endpoint);
        config.prefix = "p".into();
        let store = S3Store::new(config).unwrap();
        let after = blob_digest(b"a");
        let listed = store.list(Some(&after), 10).unwrap();
        let mut expected = [blob_digest(b"x"), blob_digest(b"y")];
        expected.sort();
        assert_eq!(
            listed.iter().map(|o| o.digest.clone()).collect::<Vec<_>>(),
            expected
        );
        let request = requests.recv().unwrap();
        let a = &after[7..];
        assert!(
            request.starts_with(&format!(
                "GET /examplebucket?list-type=2&max-keys=10&prefix=p%2Fsha256%2F\
                 &start-after=p%2Fsha256%2F{}%2F{} HTTP/1.1\r\n",
                &a[..2],
                &a[2..]
            )),
            "{request}"
        );
        store.delete(&blob_digest(b"x")).unwrap();
        assert!(requests.recv().unwrap().starts_with(&format!(
            "DELETE /examplebucket/p/sha256/{}/{} HTTP/1.1\r\n",
            &hex[..2],
            &hex[2..]
        )));
        assert!(matches!(
            store.list(None, 0),
            Err(ArtifactError::Invalid(_))
        ));
    }

    #[test]
    fn chunked_diagnostic_bodies_are_decoded() {
        assert_eq!(
            dechunk(b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n").unwrap(),
            b"hello world"
        );
        assert!(dechunk(b"5\r\nhel").is_none());
    }

    #[test]
    fn a_named_object_is_placed_once_and_never_replaced() {
        let bytes = b"segment bytes";
        let located = |endpoint: &str| store(endpoint).located("dest-bucket", "lineage/a").unwrap();
        // Absent: a conditional write, then the object read back.
        let (endpoint, heads) = serve(vec![
            reply("404 Not Found", &[], NO_KEY),
            reply("200 OK", &[], b""),
            reply("200 OK", &[], bytes),
        ]);
        assert_eq!(
            located(&endpoint).put_once("segments/one.ndjson", bytes),
            Ok(Placement::Written)
        );
        let get = heads.recv().unwrap();
        assert!(get.starts_with("GET /dest-bucket/lineage/a/segments/one.ndjson HTTP/1.1"));
        let put = heads.recv().unwrap();
        assert!(put.starts_with("PUT /dest-bucket/lineage/a/segments/one.ndjson HTTP/1.1"));
        assert!(put.contains("\r\nIf-None-Match: *\r\n"), "{put}");
        assert!(!put.contains("EXAMPLEKEY"));
        assert!(heads.recv().unwrap().starts_with("GET "));
        // Present with the same bytes: nothing is written.
        let (endpoint, heads) = serve(vec![reply("200 OK", &[], bytes)]);
        assert_eq!(
            located(&endpoint).put_once("segments/one.ndjson", bytes),
            Ok(Placement::Present)
        );
        assert!(heads.recv().unwrap().starts_with("GET "));
        // Other bytes, of the same or another length: diverged, no write.
        for other in [&b"other  bytes!"[..], b"longer than the segment bytes"] {
            let (endpoint, heads) = serve(vec![reply("200 OK", &[], other)]);
            assert_eq!(
                located(&endpoint).put_once("segments/one.ndjson", bytes),
                Ok(Placement::Diverged)
            );
            assert!(heads.recv().unwrap().starts_with("GET "));
            assert!(heads.try_recv().is_err());
        }
        // A writer that raced in first: the condition fails (412) and the
        // winner's bytes decide.
        for (winner, expected) in [
            (&bytes[..], Placement::Present),
            (b"raced", Placement::Diverged),
        ] {
            let (endpoint, _heads) = serve(vec![
                reply("404 Not Found", &[], NO_KEY),
                reply(
                    "412 Precondition Failed",
                    &[],
                    b"<Code>PreconditionFailed</Code>",
                ),
                reply("200 OK", &[], winner),
            ]);
            assert_eq!(
                located(&endpoint).put_once("segments/one.ndjson", bytes),
                Ok(expected)
            );
        }
        // A provider that ignored the condition and kept another writer's
        // bytes is caught by the read-back.
        let (endpoint, _heads) = serve(vec![
            reply("404 Not Found", &[], NO_KEY),
            reply("200 OK", &[], b""),
            reply("200 OK", &[], b"raced"),
        ]);
        assert_eq!(
            located(&endpoint).put_once("segments/one.ndjson", bytes),
            Ok(Placement::Diverged)
        );
        // A provider without conditional writes (501) gets the plain write
        // after the absence check.
        let (endpoint, heads) = serve(vec![
            reply("404 Not Found", &[], NO_KEY),
            reply("501 Not Implemented", &[], b"<Code>NotImplemented</Code>"),
            reply("200 OK", &[], b""),
            reply("200 OK", &[], bytes),
        ]);
        assert_eq!(
            located(&endpoint).put_once("segments/one.ndjson", bytes),
            Ok(Placement::Written)
        );
        let _ = heads.recv();
        assert!(heads.recv().unwrap().contains("If-None-Match"));
        assert!(!heads.recv().unwrap().contains("If-None-Match"));
        // Refusals are classified, and names stay below the prefix.
        let (endpoint, _heads) = serve(vec![reply("403 Forbidden", &[], b"")]);
        assert_eq!(
            located(&endpoint).put_once("segments/one.ndjson", bytes),
            Err(ArtifactError::Denied)
        );
        let named = located("http://127.0.0.1:9");
        for bad in ["", "/lead", "a/../b", "a//b", "sp ace"] {
            assert!(matches!(
                named.put_once(bad, bytes),
                Err(ArtifactError::Invalid(_))
            ));
        }
        assert_eq!(
            store("http://127.0.0.1:9")
                .located("Upper", "")
                .unwrap_err(),
            CONFIG
        );
    }

    #[test]
    fn a_named_read_is_bounded_and_only_no_such_key_is_absent() {
        let located = |endpoint: &str| store(endpoint).located("dest-bucket", "").unwrap();
        let (endpoint, heads) = serve(vec![
            reply("200 OK", &[], b"manifest"),
            reply("404 Not Found", &[], NO_KEY),
            reply("404 Not Found", &[], b"<Code>NoSuchBucket</Code>"),
            reply("200 OK", &[], b"too long for the pin"),
        ]);
        let named = located(&endpoint);
        assert_eq!(
            named.get_named("runs-a.json", 8),
            Ok(Some(b"manifest".to_vec()))
        );
        assert!(
            heads
                .recv()
                .unwrap()
                .starts_with("GET /dest-bucket/runs-a.json HTTP/1.1")
        );
        assert_eq!(named.get_named("runs-a.json", 8), Ok(None));
        assert!(matches!(
            named.get_named("runs-a.json", 8),
            Err(ArtifactError::Unreachable(_))
        ));
        assert_eq!(
            named.get_named("runs-a.json", 8),
            Err(ArtifactError::Corrupt)
        );
    }

    #[test]
    fn keys_are_read_from_a_file_other_users_can_read_after_a_warning() {
        let dir = std::env::temp_dir().join(format!("rf-s3-keys-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("keys.json");
        std::fs::write(
            &path,
            r#"{"endpoint":"http://h:1","bucket":"abc","access_key_id":"AK","secret_access_key":"SECRETVALUE"}"#,
        )
        .unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o644))
            .unwrap();
        assert_eq!(S3Keys::from_file(&path).unwrap().access_key_id, "AK");
        // A symlink is still refused.
        let link = dir.join("link.json");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert_eq!(S3Keys::from_file(&link).unwrap_err(), CONFIG);
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .unwrap();
        let keys = S3Keys::from_file(&path).unwrap();
        assert_eq!(keys.access_key_id, "AK");
        assert!(!format!("{keys:?}").contains("SECRETVALUE"));
        let config = keys.config(
            "http://127.0.0.1:9000".into(),
            None,
            "dest".into(),
            String::new(),
        );
        assert!(S3Store::new(config).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
