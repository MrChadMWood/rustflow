//! Deployment-configured versioned S3-compatible object store for the
//! installed runner. The runner, never task code, holds the credentials. Each
//! upload is pinned to the exact provider version it returns; every read
//! selects that version and the existing native verifier checks the returned
//! version, length and SHA-256 before any byte is staged for a task.
//!
//! Transport: HTTP/1.1 path-style requests signed with AWS Signature Version 4
//! (header form, signed payload hash), one connection per request, bounded by
//! the caller's absolute deadline around every socket operation. HTTPS uses
//! rustls with the configured CA bundle (or the system bundle).

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::{hex, sha256_bytes},
};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use flow_store::native_task::local_preview::NAMESPACE;
use std::{
    cell::Cell,
    fs::File,
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Invalid, unreadable or insecure configuration file.
pub(crate) const CONFIG: &str = "ARTIFACT_STORE_CONFIG";
/// The endpoint could not be reached or did not answer within the deadline.
pub(crate) const UNAVAILABLE: &str = "ARTIFACT_STORE_UNAVAILABLE";
/// The provider refused the configured credentials or request.
pub(crate) const DENIED: &str = "ARTIFACT_STORE_DENIED";
/// The bucket does not have versioning enabled, or an upload returned no
/// usable version. Unversioned keys cannot pin an exact accepted object.
pub(crate) const UNVERSIONED: &str = "ARTIFACT_STORE_UNVERSIONED";
/// The provider answered with an unexpected or malformed response.
pub(crate) const PROTOCOL: &str = "ARTIFACT_STORE_PROTOCOL";

const MAX_CONFIG_BYTES: u64 = 16 * 1024;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_SMALL_BODY: usize = 64 * 1024;
const CHUNK: usize = 64 * 1024;
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const SYSTEM_CA_BUNDLES: [&str; 3] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
];

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    endpoint: String,
    bucket: String,
    #[serde(default)]
    region: Option<String>,
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    ca_file: Option<String>,
}

/// Secret material; never formatted.
struct Secret(String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

#[derive(Debug)]
struct Endpoint {
    tls: bool,
    host: String,
    port: u16,
    /// Exact `Host` header value, which is also signed.
    authority: String,
}

pub(in crate::runner) struct S3Store {
    endpoint: Endpoint,
    region: String,
    bucket: String,
    access_key: String,
    secret: Secret,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl std::fmt::Debug for S3Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Store")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl S3Store {
    /// Read one owner-private configuration file (mode 0600 or 0400, owned by
    /// this user, not a symlink). Credentials stay in this process.
    pub(in crate::runner) fn from_file(path: &Path) -> Result<Self, &'static str> {
        let file = File::options()
            .read(true)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(path)
            .map_err(|_| CONFIG)?;
        let meta = file.metadata().map_err(|_| CONFIG)?;
        if !meta.is_file()
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.mode() & 0o077 != 0
            || meta.len() > MAX_CONFIG_BYTES
        {
            return Err(CONFIG);
        }
        let mut raw = Vec::new();
        file.take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut raw)
            .map_err(|_| CONFIG)?;
        let config: ConfigFile = serde_json::from_slice(&raw).map_err(|_| CONFIG)?;
        Self::from_config(config)
    }

    fn from_config(config: ConfigFile) -> Result<Self, &'static str> {
        let endpoint = parse_endpoint(&config.endpoint).ok_or(CONFIG)?;
        // Reuse the reference's bucket naming rules.
        ArtifactRef::s3(
            NAMESPACE,
            &format!("sha256:{EMPTY_SHA256}"),
            0,
            &config.bucket,
            "v",
        )
        .map_err(|_| CONFIG)?;
        let region = config.region.unwrap_or_else(|| "us-east-1".into());
        let token = |value: &str, max: usize| {
            (1..=max).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_graphic())
        };
        if !token(&config.access_key_id, 256)
            || !token(&config.secret_access_key, 256)
            || !(1..=32).contains(&region.len())
            || !region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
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
        Ok(Self {
            endpoint,
            region,
            bucket: config.bucket,
            access_key: config.access_key_id,
            secret: Secret(config.secret_access_key),
            tls,
        })
    }

    /// Refuse unless the bucket reports `Status=Enabled` versioning.
    pub(in crate::runner) fn require_versioned(
        &self,
        deadline: Instant,
    ) -> Result<(), &'static str> {
        let path = format!("/{}", self.bucket);
        let mut response = self.send(
            "GET",
            &path,
            &[("versioning", "")],
            None::<(&str, u64, io::Empty)>,
            deadline,
        )?;
        let status = response.status;
        let body = response.small_body(deadline)?;
        match status {
            200 => {}
            401 | 403 => return Err(DENIED),
            _ => return Err(PROTOCOL),
        }
        let text = std::str::from_utf8(&body).map_err(|_| PROTOCOL)?;
        if text.contains("<Status>Enabled</Status>") {
            Ok(())
        } else {
            Err(UNVERSIONED)
        }
    }

    /// Upload one immutable blob under its canonical content key and return
    /// the reference pinned to the provider-returned version. The signed
    /// payload hash lets the provider reject bytes that changed in transit.
    /// An error after the request was sent means the outcome is unknown; the
    /// caller must not accept or retry it as if nothing was written.
    pub(in crate::runner) fn put(
        &self,
        digest: &str,
        size: u64,
        body: impl Read,
        deadline: Instant,
    ) -> Result<ArtifactRef, &'static str> {
        let hash = digest.strip_prefix("sha256:").ok_or(PROTOCOL)?;
        // Validate the coordinates before any I/O; the version is replaced.
        let key = ArtifactRef::s3(NAMESPACE, digest, size, &self.bucket, "pending")
            .map_err(|_| PROTOCOL)?
            .s3_object()
            .ok_or(PROTOCOL)?
            .key;
        let path = format!("/{}/{key}", self.bucket);
        let mut response = self.send("PUT", &path, &[], Some((hash, size, body)), deadline)?;
        let status = response.status;
        let version = response.header("x-amz-version-id").map(str::to_owned);
        let _ = response.small_body(deadline);
        match status {
            200 => {}
            401 | 403 => return Err(DENIED),
            500..=599 => return Err(UNAVAILABLE),
            _ => return Err(PROTOCOL),
        }
        let version = version.filter(|v| v != "null").ok_or(UNVERSIONED)?;
        ArtifactRef::s3(NAMESPACE, digest, size, &self.bucket, &version).map_err(|_| UNVERSIONED)
    }

    /// One exact-version read port. Keep it for one verification so its
    /// transport diagnosis can refine a generic unverified result.
    pub(in crate::runner) fn reader(&self) -> VersionReader<'_> {
        VersionReader {
            store: self,
            failure: Cell::new(None),
        }
    }

    fn send(
        &self,
        method: &str,
        path: &str,
        query: &[(&str, &str)],
        body: Option<(&str, u64, impl Read)>,
        deadline: Instant,
    ) -> Result<Response, &'static str> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| UNAVAILABLE)?;
        let (payload_hash, length) = match &body {
            Some((hash, size, _)) => (*hash, *size),
            None => (EMPTY_SHA256, 0),
        };
        let canonical_query = canonical_query(query);
        let authorization = self.authorization(method, path, &canonical_query, payload_hash, now);
        let target = if canonical_query.is_empty() {
            path.to_owned()
        } else {
            format!("{path}?{canonical_query}")
        };
        let mut head = format!(
            "{method} {target} HTTP/1.1\r\nHost: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {payload_hash}\r\nAuthorization: {authorization}\r\nConnection: close\r\n",
            self.endpoint.authority,
            amz_date(now.as_secs()),
        );
        if body.is_some() {
            head.push_str(&format!("Content-Length: {length}\r\n"));
        }
        head.push_str("\r\n");
        let mut connection = self.connect(deadline)?;
        connection.write_all_by(head.as_bytes(), deadline)?;
        if let Some((_, size, mut reader)) = body {
            let mut buffer = vec![0; CHUNK];
            let mut remaining = size;
            while remaining > 0 {
                let want = remaining.min(CHUNK as u64) as usize;
                let read = reader.read(&mut buffer[..want]).map_err(|_| PROTOCOL)?;
                if read == 0 {
                    return Err(PROTOCOL);
                }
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

    fn connect(&self, deadline: Instant) -> Result<Connection, &'static str> {
        let addresses = (self.endpoint.host.as_str(), self.endpoint.port)
            .to_socket_addrs()
            .map_err(|_| UNAVAILABLE)?;
        let mut stream = None;
        for address in addresses {
            let remaining = remaining(deadline)?;
            if let Ok(connected) = TcpStream::connect_timeout(&address, remaining) {
                stream = Some(connected);
                break;
            }
        }
        let stream = stream.ok_or(UNAVAILABLE)?;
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

/// Exact-version GET adapter bound to the configured workspace and bucket.
pub(in crate::runner) struct VersionReader<'a> {
    store: &'a S3Store,
    failure: Cell<Option<&'static str>>,
}

impl VersionReader<'_> {
    /// Refine a generic verifier refusal with the transport's diagnosis.
    pub(in crate::runner) fn diagnose(&self, error: flow_model::Error) -> &'static str {
        match (error.0, self.failure.get()) {
            ("ARTIFACT_IO", Some(code)) => code,
            (code, _) => code,
        }
    }
}

impl S3VersionReader for VersionReader<'_> {
    type Body = Body;

    fn workspace(&self) -> &str {
        NAMESPACE
    }

    fn bucket(&self) -> &str {
        &self.store.bucket
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        let fail = |code| {
            self.failure.set(Some(code));
            S3VersionReadError::Unverified
        };
        let path = format!("/{}/{key}", self.store.bucket);
        let mut response = self
            .store
            .send(
                "GET",
                &path,
                &[("versionId", version)],
                None::<(&str, u64, io::Empty)>,
                deadline,
            )
            .map_err(fail)?;
        match response.status {
            200 => {}
            404 => {
                // Only an authenticated NoSuchVersion/NoSuchKey for the exact
                // version qualifies as missing.
                let body = response.small_body(deadline).map_err(fail)?;
                let text = String::from_utf8_lossy(&body);
                return Err(
                    if text.contains("<Code>NoSuchVersion</Code>")
                        || text.contains("<Code>NoSuchKey</Code>")
                    {
                        S3VersionReadError::MissingVersion
                    } else {
                        fail(PROTOCOL)
                    },
                );
            }
            // Some providers report a malformed or unknown version ID as 400.
            400 => {
                let body = response.small_body(deadline).map_err(fail)?;
                let text = String::from_utf8_lossy(&body);
                return Err(if text.contains("<Code>InvalidArgument</Code>") {
                    S3VersionReadError::MissingVersion
                } else {
                    fail(PROTOCOL)
                });
            }
            401 | 403 => return Err(fail(DENIED)),
            500..=599 => return Err(fail(UNAVAILABLE)),
            _ => return Err(fail(PROTOCOL)),
        }
        let length = response
            .header("content-length")
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|_| response.header("transfer-encoding").is_none())
            .ok_or_else(|| fail(PROTOCOL))?;
        // Never stream more than the verifier's limit plus its EOF probe.
        let length = length.min(byte_limit.saturating_add(1));
        let returned_version_id = response.header("x-amz-version-id").map(str::to_owned);
        Ok(S3VersionRead {
            returned_version_id,
            body: Body {
                response,
                remaining: length,
                deadline,
            },
        })
    }
}

pub(in crate::runner) struct Body {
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

    fn arm(&self, deadline: Instant) -> Result<(), &'static str> {
        let remaining = remaining(deadline)?;
        let tcp = self.tcp();
        tcp.set_read_timeout(Some(remaining))
            .and_then(|()| tcp.set_write_timeout(Some(remaining)))
            .map_err(|_| UNAVAILABLE)
    }

    fn write_all_by(&mut self, mut bytes: &[u8], deadline: Instant) -> Result<(), &'static str> {
        while !bytes.is_empty() {
            self.arm(deadline)?;
            let written = match self {
                Self::Plain(stream) => stream.write(bytes),
                Self::Tls(stream) => stream.write(bytes),
            };
            match written {
                Ok(0) => return Err(UNAVAILABLE),
                Ok(count) => bytes = &bytes[count..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return Err(UNAVAILABLE),
            }
        }
        Ok(())
    }

    fn flush_by(&mut self, deadline: Instant) -> Result<(), &'static str> {
        self.arm(deadline)?;
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Tls(stream) => stream.flush(),
        }
        .map_err(|_| UNAVAILABLE)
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
    fn read(mut connection: Connection, deadline: Instant) -> Result<Self, &'static str> {
        let mut raw = Vec::new();
        let mut chunk = [0; 4096];
        let end = loop {
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break end;
            }
            if raw.len() > MAX_HEADER_BYTES {
                return Err(PROTOCOL);
            }
            let count = connection
                .read_by(&mut chunk, deadline)
                .map_err(|_| UNAVAILABLE)?;
            if count == 0 {
                return Err(UNAVAILABLE);
            }
            raw.extend_from_slice(&chunk[..count]);
        };
        let head = std::str::from_utf8(&raw[..end]).map_err(|_| PROTOCOL)?;
        let mut lines = head.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| {
                let mut parts = line.split(' ');
                (parts.next()?.starts_with("HTTP/1."))
                    .then(|| parts.next()?.parse::<u16>().ok())
                    .flatten()
            })
            .ok_or(PROTOCOL)?;
        let headers = lines
            .map(|line| {
                line.split_once(':')
                    .map(|(name, value)| {
                        (name.trim().to_ascii_lowercase(), value.trim().to_owned())
                    })
                    .ok_or(PROTOCOL)
            })
            .collect::<Result<_, _>>()?;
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
    fn small_body(&mut self, deadline: Instant) -> Result<Vec<u8>, &'static str> {
        let chunked = self
            .header("transfer-encoding")
            .is_some_and(|value| value.eq_ignore_ascii_case("chunked"));
        let length = self
            .header("content-length")
            .and_then(|value| value.parse::<usize>().ok());
        let mut raw = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            if length.is_some_and(|length| raw.len() >= length) || raw.len() > MAX_SMALL_BODY {
                break;
            }
            if chunked && chunked_complete(&raw) {
                break;
            }
            let count = self
                .read_body(&mut chunk, deadline)
                .map_err(|_| UNAVAILABLE)?;
            if count == 0 {
                break;
            }
            raw.extend_from_slice(&chunk[..count]);
        }
        if raw.len() > MAX_SMALL_BODY {
            return Err(PROTOCOL);
        }
        if chunked {
            return dechunk(&raw).ok_or(PROTOCOL);
        }
        if let Some(length) = length {
            if raw.len() < length {
                return Err(UNAVAILABLE);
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

fn remaining(deadline: Instant) -> Result<Duration, &'static str> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or(UNAVAILABLE)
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

fn tls_config(ca_file: Option<&str>) -> Result<Arc<rustls::ClientConfig>, &'static str> {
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
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    fn store(endpoint: &str) -> S3Store {
        S3Store::from_config(ConfigFile {
            endpoint: endpoint.into(),
            bucket: "examplebucket".into(),
            region: None,
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            ca_file: None,
        })
        .unwrap()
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
    fn endpoint_and_configuration_are_strict() {
        for bad in [
            "ftp://x",
            "http://",
            "http://a/b",
            "http://u@h",
            "http://h:0",
            "http://h:x",
        ] {
            assert!(parse_endpoint(bad).is_none(), "{bad}");
        }
        let endpoint = parse_endpoint("http://10.0.0.1:9000").unwrap();
        assert_eq!(
            (endpoint.port, endpoint.authority.as_str()),
            (9000, "10.0.0.1:9000")
        );
        assert_eq!(parse_endpoint("https://s3.example").unwrap().port, 443);
        let config = || ConfigFile {
            endpoint: "http://127.0.0.1:9".into(),
            bucket: "flow-objects".into(),
            region: Some("us-east-1".into()),
            access_key_id: "a".into(),
            secret_access_key: "s".into(),
            ca_file: None,
        };
        assert!(S3Store::from_config(config()).is_ok());
        let mut bad = config();
        bad.bucket = "Bad_Bucket".into();
        assert_eq!(S3Store::from_config(bad).unwrap_err(), CONFIG);
        let mut bad = config();
        bad.secret_access_key = "has space".into();
        assert_eq!(S3Store::from_config(bad).unwrap_err(), CONFIG);
        let mut bad = config();
        bad.ca_file = Some("/etc/ssl/certs/ca-certificates.crt".into());
        assert_eq!(S3Store::from_config(bad).unwrap_err(), CONFIG);
    }

    #[test]
    fn configuration_file_must_be_owner_private() {
        let dir = std::env::temp_dir().join(format!("rustflow-s3-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.json");
        std::fs::write(
            &path,
            br#"{"endpoint":"http://127.0.0.1:9","bucket":"flow-objects","access_key_id":"a","secret_access_key":"s"}"#,
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(S3Store::from_file(&path).unwrap_err(), CONFIG);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(S3Store::from_file(&path).is_ok());
        let link = dir.join("link.json");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert_eq!(S3Store::from_file(&link).unwrap_err(), CONFIG);
        std::fs::write(&path, br#"{"endpoint":"http://127.0.0.1:9","bucket":"flow-objects","access_key_id":"a","secret_access_key":"s","extra":1}"#).unwrap();
        assert_eq!(S3Store::from_file(&path).unwrap_err(), CONFIG);
        std::fs::remove_dir_all(&dir).unwrap();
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

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    fn bucket_store(endpoint: &str) -> S3Store {
        let mut store = store(endpoint);
        store.bucket = "flow-objects".into();
        store
    }

    #[test]
    fn versioning_must_be_enabled_and_credentials_never_cross_the_wire() {
        let (endpoint, heads) = serve(vec![
            reply(
                "200 OK",
                &[],
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
            ),
            reply(
                "200 OK",
                &[],
                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
            ),
            reply("200 OK", &[], b"<VersioningConfiguration/>"),
            reply(
                "403 Forbidden",
                &[],
                b"<Error><Code>AccessDenied</Code></Error>",
            ),
        ]);
        let store = bucket_store(&endpoint);
        assert_eq!(store.require_versioned(deadline()), Ok(()));
        let head = heads.recv().unwrap();
        assert!(
            head.starts_with("GET /flow-objects?versioning= HTTP/1.1\r\n"),
            "{head}"
        );
        assert!(!head.contains("EXAMPLEKEY"));
        assert_eq!(store.require_versioned(deadline()), Err(UNVERSIONED));
        assert_eq!(store.require_versioned(deadline()), Err(UNVERSIONED));
        assert_eq!(store.require_versioned(deadline()), Err(DENIED));
    }

    #[test]
    fn unreachable_endpoint_is_unavailable() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        assert_eq!(
            bucket_store(&endpoint).require_versioned(deadline()),
            Err(UNAVAILABLE)
        );
    }

    #[test]
    fn upload_pins_the_returned_version_and_refuses_unversioned_writes() {
        let payload = b"{\"a\": 1}";
        let digest = flow_model::identity::blob_digest(payload);
        let (endpoint, heads) = serve(vec![
            reply("200 OK", &["x-amz-version-id: 3f1c-abc"], b""),
            reply("200 OK", &["x-amz-version-id: null"], b""),
            reply("200 OK", &[], b""),
        ]);
        let store = bucket_store(&endpoint);
        let reference = store.put(&digest, 8, &payload[..], deadline()).unwrap();
        let head = heads.recv().unwrap();
        let hex_digest = &digest["sha256:".len()..];
        assert!(
            head.contains(&format!("x-amz-content-sha256: {hex_digest}\r\n")),
            "{head}"
        );
        assert!(head.starts_with(&format!(
            "PUT /flow-objects/{} ",
            reference.s3_object().unwrap().key
        )));
        let object = reference.s3_object().unwrap();
        assert_eq!(
            (object.bucket, object.version_id),
            ("flow-objects", "3f1c-abc")
        );
        assert_eq!(
            store.put(&digest, 8, &payload[..], deadline()),
            Err(UNVERSIONED)
        );
        assert_eq!(
            store.put(&digest, 8, &payload[..], deadline()),
            Err(UNVERSIONED)
        );
    }

    #[test]
    fn reads_select_the_exact_version_and_the_verifier_refuses_any_substitute() {
        use flow_store::artifact_verification::{
            read_configured_s3_version, verify_configured_s3_version,
        };
        let payload = b"exact retained bytes";
        let digest = flow_model::identity::blob_digest(payload);
        let reference = ArtifactRef::s3(
            NAMESPACE,
            &digest,
            payload.len() as u64,
            "flow-objects",
            "v1",
        )
        .unwrap();
        let mut corrupt = payload.to_vec();
        corrupt[0] ^= 1;
        let (endpoint, heads) = serve(vec![
            reply("200 OK", &["x-amz-version-id: v1"], payload),
            reply("200 OK", &["x-amz-version-id: v2"], payload),
            reply("200 OK", &[], payload),
            reply("200 OK", &["x-amz-version-id: v1"], &corrupt),
            reply("200 OK", &["x-amz-version-id: v1"], &payload[..5]),
            reply(
                "404 Not Found",
                &[],
                b"<Error><Code>NoSuchVersion</Code></Error>",
            ),
            reply("503 Slow Down", &[], b""),
            reply(
                "403 Forbidden",
                &[],
                b"<Error><Code>AccessDenied</Code></Error>",
            ),
        ]);
        let store = bucket_store(&endpoint);
        let check = |expect: Result<(), &'static str>| {
            let reader = store.reader();
            let result = verify_configured_s3_version(&reader, &reference, 1024, deadline())
                .map_err(|error| reader.diagnose(error));
            assert_eq!(result, expect);
        };
        let reader = store.reader();
        assert_eq!(
            read_configured_s3_version(&reader, &reference, 1024, deadline()).unwrap(),
            payload
        );
        let head = heads.recv().unwrap();
        assert!(head.contains("?versionId=v1 HTTP/1.1"), "{head}");
        check(Err("ARTIFACT_OBJECT_MISMATCH"));
        check(Err("ARTIFACT_OBJECT_MISMATCH"));
        check(Err("ARTIFACT_DIGEST_MISMATCH"));
        check(Err("ARTIFACT_LENGTH_MISMATCH"));
        check(Err("ARTIFACT_UNAVAILABLE"));
        check(Err(UNAVAILABLE));
        check(Err(DENIED));
        // Another bucket's reference is refused before any request.
        let other = ArtifactRef::s3(
            NAMESPACE,
            &digest,
            payload.len() as u64,
            "other-bucket",
            "v1",
        )
        .unwrap();
        let reader = store.reader();
        assert_eq!(
            verify_configured_s3_version(&reader, &other, 1024, deadline()),
            Err(flow_model::Error("ARTIFACT_STORAGE_MISMATCH"))
        );
    }

    #[test]
    fn staged_inputs_and_outputs_use_only_verified_exact_versions() {
        use super::super::{InputResolver, ObjectStore, StagedObject};
        let payload = b"[1, 2, 3]".to_vec();
        let digest = flow_model::identity::blob_digest(&payload);
        let mut corrupt = payload.clone();
        corrupt[1] = b'9';
        let (endpoint, heads) = serve(vec![
            reply("200 OK", &["x-amz-version-id: v7"], b""),
            reply("200 OK", &["x-amz-version-id: v7"], &payload),
            reply("200 OK", &["x-amz-version-id: v7"], &corrupt),
            reply("200 OK", &["x-amz-version-id: v8"], &payload),
        ]);
        let store = bucket_store(&endpoint);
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
        assert_eq!(reference.blob_digest(), digest);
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
    }

    #[test]
    fn chunked_diagnostic_bodies_are_decoded() {
        assert_eq!(
            dechunk(b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n").unwrap(),
            b"abcde"
        );
        assert!(dechunk(b"3\r\nab").is_none());
    }
}
