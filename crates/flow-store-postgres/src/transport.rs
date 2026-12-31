//! The one PostgreSQL transport of the execution engine.
//!
//! An [`Endpoint`] is a libpq-style URL (`postgresql://` or `postgres://`)
//! that names either TCP, with or without TLS, or a Unix-socket directory.
//! TLS uses rustls with the ring provider; the server is verified against
//! the CA file the URL names (`sslrootcert`). There is no system trust store
//! and no silent downgrade:
//!
//! | `sslmode` | TCP | Unix socket |
//! | --- | --- | --- |
//! | absent | `verify-full` | `disable` |
//! | `verify-full` | chain and host name | refused |
//! | `verify-ca` | chain only | refused |
//! | `require` | `verify-ca`; refused without `sslrootcert` | refused |
//! | `disable` | plain TCP, explicit only | plain |
//! | `prefer`, `allow` | refused (they can downgrade) | refused |
//!
//! `sslcert`/`sslkey` add a client certificate. Every other URL parameter is
//! libpq's and is read by `tokio-postgres` (for example `connect_timeout`,
//! `keepalives_idle`, `tcp_user_timeout`, `application_name`, `options`,
//! `host=/run/postgresql` for a socket directory). When the URL does not set
//! them, the endpoint bounds connection and dead-peer detection
//! ([`DEFAULT_CONNECT_TIMEOUT`], [`DEFAULT_TCP_USER_TIMEOUT`] and keepalives),
//! so a worker whose backend becomes unreachable learns it in bounded time.
//!
//! A password is never required in the URL: [`Endpoint::with_password`]
//! takes it from a file the caller read.

use postgres::config::{Host, SslMode};
use postgres::{Client, NoTls};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, ring};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres_rustls::MakeRustlsConnect;

/// Bound on establishing one connection, when the URL sets none.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Unacknowledged data older than this closes the connection (Linux
/// `TCP_USER_TIMEOUT`), when the URL sets none.
pub const DEFAULT_TCP_USER_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_KEEPALIVES_IDLE: Duration = Duration::from_secs(5);
const DEFAULT_KEEPALIVES_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_KEEPALIVES_RETRIES: u32 = 3;
/// libpq's (and tokio-postgres') keepalive idle default: two hours.
const LIBPQ_KEEPALIVES_IDLE: Duration = Duration::from_secs(2 * 60 * 60);
const MAX_URL: usize = 4096;
/// Bytes of a Unix socket pathname: `sun_path` holds 108 with the NUL.
const MAX_SOCKET_PATH: usize = 107;
const MAX_PEM: u64 = 256 * 1024;

/// How the server is authenticated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    /// No TLS: a Unix socket, or TCP that the URL disabled explicitly.
    Disable,
    /// TLS; the certificate chain must lead to `sslrootcert`.
    VerifyCa,
    /// TLS; the chain must lead to `sslrootcert` and name the host.
    VerifyFull,
}

impl TlsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }
}

/// Why a URL is not an endpoint. The text never contains a password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointError(pub String);

impl fmt::Display for EndpointError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EndpointError {}

fn refuse<T>(message: impl Into<String>) -> Result<T, EndpointError> {
    Err(EndpointError(message.into()))
}

/// A parsed connection target. No `Debug`: it may hold a password.
#[derive(Clone)]
pub struct Endpoint {
    config: postgres::Config,
    mode: TlsMode,
    tls: Option<Arc<ClientConfig>>,
    unix: bool,
}

fn percent_decode(text: &str) -> Result<String, EndpointError> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'%' => {
                let hex = text
                    .get(at + 1..at + 3)
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok());
                let Some(byte) = hex else {
                    return refuse("the URL has an invalid percent escape");
                };
                out.push(byte);
                at += 3;
            }
            b'+' => {
                out.push(b' ');
                at += 1;
            }
            byte => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8(out).or_else(|_| refuse("the URL is not UTF-8 after decoding"))
}

fn read_pem(path: &Path, what: &str) -> Result<Vec<u8>, EndpointError> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_PEM + 1).read_to_end(&mut bytes))
        .or_else(|_| refuse(format!("{what} {} cannot be read", path.display())))?;
    if bytes.len() as u64 > MAX_PEM {
        return refuse(format!("{what} {} is larger than 256 KiB", path.display()));
    }
    Ok(bytes)
}

fn certificates(path: &Path, what: &str) -> Result<Vec<CertificateDer<'static>>, EndpointError> {
    let pem = read_pem(path, what)?;
    let found: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(&pem).collect();
    match found {
        Ok(found) if !found.is_empty() => Ok(found),
        _ => refuse(format!(
            "{what} {} holds no PEM certificate",
            path.display()
        )),
    }
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

/// `verify-ca`: the WebPKI chain check without the host-name check.
#[derive(Debug)]
struct ChainOnly(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for ChainOnly {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

fn client_config(
    mode: TlsMode,
    root: &Path,
    identity: Option<(&Path, &Path)>,
) -> Result<ClientConfig, EndpointError> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(root, "sslrootcert")? {
        roots
            .add(certificate)
            .or_else(|_| refuse("sslrootcert holds a certificate that is not a usable CA"))?;
    }
    let provider = provider();
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .or_else(|_| refuse("no TLS protocol version is available"))?;
    let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
        .build()
        .or_else(|_| refuse("sslrootcert cannot verify servers"))?;
    let builder = match mode {
        TlsMode::VerifyCa => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(ChainOnly(verifier))),
        _ => builder.with_webpki_verifier(verifier),
    };
    match identity {
        None => Ok(builder.with_no_client_auth()),
        Some((cert, key)) => {
            let chain = certificates(cert, "sslcert")?;
            let pem = read_pem(key, "sslkey")?;
            let key = PrivateKeyDer::from_pem_slice(&pem)
                .or_else(|_| refuse("sslkey holds no PEM private key"))?;
            builder
                .with_client_auth_cert(chain, key)
                .or_else(|_| refuse("sslcert and sslkey do not form a usable client identity"))
        }
    }
}

impl Endpoint {
    /// Parse a libpq-style URL. Reads the certificate files it names now,
    /// so a bad file is reported before any connection is attempted.
    pub fn parse(url: &str) -> Result<Self, EndpointError> {
        if url.len() > MAX_URL {
            return refuse("the PostgreSQL URL is longer than 4096 bytes");
        }
        if !(url.starts_with("postgresql://") || url.starts_with("postgres://")) {
            return refuse("the PostgreSQL URL must start with postgresql:// or postgres://");
        }
        let (base, query) = match url.split_once('?') {
            Some((base, query)) => (base, query),
            None => (url, ""),
        };
        let mut kept = Vec::new();
        let (mut sslmode, mut root, mut cert, mut key) = (None, None, None, None);
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let slot = match name {
                "sslmode" => &mut sslmode,
                "sslrootcert" => &mut root,
                "sslcert" => &mut cert,
                "sslkey" => &mut key,
                "sslnegotiation" | "sslcrl" | "sslcrldir" | "sslsni" | "requiressl" => {
                    return refuse(format!("the URL parameter {name} is not supported"));
                }
                _ => {
                    kept.push(pair);
                    continue;
                }
            };
            if slot.replace(percent_decode(value)?).is_some() {
                return refuse(format!("the URL repeats {name}"));
            }
        }
        let rebuilt = if kept.is_empty() {
            base.to_owned()
        } else {
            format!("{base}?{}", kept.join("&"))
        };
        let mut config = postgres::Config::from_str(&rebuilt)
            // The parser's message can echo the URL; it is not repeated.
            .or_else(|_| refuse("the PostgreSQL URL does not parse"))?;
        let hosts = config.get_hosts();
        if hosts.len() != 1 {
            return refuse("the PostgreSQL URL must name exactly one host or socket directory");
        }
        let unix = matches!(hosts[0], Host::Unix(_));
        if let Host::Unix(directory) = &hosts[0] {
            // The kernel cannot address a longer socket; say so before any
            // connection attempt rather than report a failed connect.
            let port = config.get_ports().first().copied().unwrap_or(5432);
            let length = directory.as_os_str().len() + format!("/.s.PGSQL.{port}").len();
            if length > MAX_SOCKET_PATH {
                return refuse(format!(
                    "the PostgreSQL socket path (directory/.s.PGSQL.{port}) is {length} bytes; \
                     a Unix socket path is at most {MAX_SOCKET_PATH} bytes, so use a shorter \
                     socket directory"
                ));
            }
        }
        let mode = match (sslmode.as_deref(), unix) {
            (None | Some("disable"), true) => TlsMode::Disable,
            (Some("disable"), false) => TlsMode::Disable,
            (None | Some("verify-full"), false) => TlsMode::VerifyFull,
            (Some("verify-ca"), false) => TlsMode::VerifyCa,
            (Some("require"), false) if root.is_some() => TlsMode::VerifyCa,
            (Some("require"), false) => {
                return refuse(
                    "sslmode=require does not verify the server; name its CA with sslrootcert \
                     (verify-ca or verify-full), or select sslmode=disable explicitly",
                );
            }
            (Some("prefer" | "allow"), _) => {
                return refuse(
                    "sslmode=prefer and sslmode=allow can fall back to plain text; \
                     select verify-full, verify-ca or disable",
                );
            }
            (Some(_), true) => return refuse("TLS does not apply to a Unix socket"),
            (Some(other), false) => return refuse(format!("unknown sslmode {other}")),
        };
        let tls = match mode {
            TlsMode::Disable => {
                if root.is_some() || cert.is_some() || key.is_some() {
                    return refuse("TLS files are given but TLS is disabled");
                }
                config.ssl_mode(SslMode::Disable);
                None
            }
            TlsMode::VerifyCa | TlsMode::VerifyFull => {
                let Some(root) = root.as_deref() else {
                    return refuse(
                        "TLS needs sslrootcert=FILE, the PEM CA that signed the server \
                         certificate (no system trust store is used)",
                    );
                };
                if root == "system" {
                    return refuse("sslrootcert=system is not supported; name a PEM CA file");
                }
                let identity = match (cert.as_deref(), key.as_deref()) {
                    (None, None) => None,
                    (Some(cert), Some(key)) => Some((Path::new(cert), Path::new(key))),
                    _ => return refuse("sslcert and sslkey must be given together"),
                };
                config.ssl_mode(SslMode::Require);
                Some(Arc::new(client_config(mode, Path::new(root), identity)?))
            }
        };
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(DEFAULT_CONNECT_TIMEOUT);
        }
        if !unix {
            if config.get_tcp_user_timeout().is_none() {
                config.tcp_user_timeout(DEFAULT_TCP_USER_TIMEOUT);
            }
            if config.get_keepalives() && config.get_keepalives_idle() == LIBPQ_KEEPALIVES_IDLE {
                config.keepalives_idle(DEFAULT_KEEPALIVES_IDLE);
            }
            if config.get_keepalives_interval().is_none() {
                config.keepalives_interval(DEFAULT_KEEPALIVES_INTERVAL);
            }
            if config.get_keepalives_retries().is_none() {
                config.keepalives_retries(DEFAULT_KEEPALIVES_RETRIES);
            }
        }
        if config.get_application_name().is_none() {
            config.application_name("rustflow");
        }
        Ok(Self {
            config,
            mode,
            tls,
            unix,
        })
    }

    /// Use this password (for example read from a private file). Replaces a
    /// password in the URL.
    pub fn with_password(mut self, password: &[u8]) -> Self {
        self.config.password(password);
        self
    }

    /// Whether a password is set (in the URL or by [`Self::with_password`]).
    pub fn has_password(&self) -> bool {
        self.config.get_password().is_some()
    }

    pub fn mode(&self) -> TlsMode {
        self.mode
    }

    pub fn is_unix(&self) -> bool {
        self.unix
    }

    /// Where this endpoint connects, without any secret: for messages and
    /// inspection.
    pub fn describe(&self) -> String {
        let target = match &self.config.get_hosts()[0] {
            Host::Tcp(host) => format!(
                "{host}:{}",
                self.config.get_ports().first().copied().unwrap_or(5432)
            ),
            Host::Unix(path) => format!("unix:{}", PathBuf::from(path).display()),
        };
        format!(
            "{} {target} database {} as {}",
            if self.unix {
                "socket"
            } else {
                match self.mode {
                    TlsMode::Disable => "tcp",
                    TlsMode::VerifyCa => "tls(verify-ca)",
                    TlsMode::VerifyFull => "tls(verify-full)",
                }
            },
            self.config
                .get_dbname()
                .or(self.config.get_user())
                .unwrap_or("?"),
            self.config.get_user().unwrap_or("?"),
        )
    }

    /// One new session.
    pub fn connect(&self) -> Result<Client, postgres::Error> {
        match &self.tls {
            None => self.config.connect(NoTls),
            Some(tls) => self.config.connect(MakeRustlsConnect::new((**tls).clone())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_follow_the_table_and_never_downgrade() {
        let unix = Endpoint::parse("postgresql://flow@%2Frun%2Fpostgresql/flow").unwrap();
        assert!(unix.is_unix());
        // The longest addressable socket: `/` + 92 bytes + `/.s.PGSQL.5432`.
        let longest = format!("postgresql://flow@%2F{}/flow", "d".repeat(92));
        assert!(Endpoint::parse(&longest).unwrap().is_unix());
        assert_eq!(unix.mode(), TlsMode::Disable);
        let plain = Endpoint::parse("postgresql://flow@db:5432/flow?sslmode=disable").unwrap();
        assert_eq!((plain.is_unix(), plain.mode()), (false, TlsMode::Disable));
        for (url, why) in [
            ("postgresql://flow@db/flow", "sslrootcert"),
            (
                "postgresql://flow@db/flow?sslmode=require",
                "does not verify",
            ),
            ("postgresql://flow@db/flow?sslmode=prefer", "fall back"),
            ("postgresql://flow@db/flow?sslmode=allow", "fall back"),
            ("postgresql://flow@db/flow?sslmode=bogus", "unknown sslmode"),
            (
                "postgresql://flow@%2Frun/flow?sslmode=verify-full",
                "Unix socket",
            ),
            (
                "postgresql://flow@db/flow?sslmode=verify-full&sslrootcert=system",
                "system",
            ),
            (
                "postgresql://flow@db/flow?sslmode=disable&sslrootcert=/x",
                "TLS is disabled",
            ),
            ("mysql://flow@db/flow", "must start"),
            (
                &format!("postgresql://flow@%2F{}/flow", "d".repeat(93)),
                "is 108 bytes; a Unix socket path is at most 107 bytes",
            ),
            ("postgresql://a@h1,h2/flow?sslmode=disable", "exactly one"),
            (
                "postgresql://flow@db/flow?sslmode=disable&sslmode=disable",
                "repeats",
            ),
            (
                "postgresql://flow@db/flow?sslnegotiation=direct",
                "not supported",
            ),
            (
                "postgresql://flow@db/flow?sslmode=verify-ca&sslrootcert=/nonexistent/ca.pem",
                "cannot be read",
            ),
        ] {
            let error = Endpoint::parse(url).err().expect(url).0;
            assert!(error.contains(why), "{url}: {error}");
        }
    }

    #[test]
    fn timeouts_are_bounded_unless_the_url_sets_them() {
        let endpoint = Endpoint::parse("postgresql://flow:secret@db/flow?sslmode=disable").unwrap();
        assert_eq!(
            endpoint.config.get_connect_timeout(),
            Some(&DEFAULT_CONNECT_TIMEOUT)
        );
        assert_eq!(
            endpoint.config.get_tcp_user_timeout(),
            Some(&DEFAULT_TCP_USER_TIMEOUT)
        );
        assert_eq!(
            endpoint.config.get_keepalives_idle(),
            DEFAULT_KEEPALIVES_IDLE
        );
        assert!(!endpoint.describe().contains("secret"));
        let set = Endpoint::parse(
            "postgresql://flow@db/flow?sslmode=disable&connect_timeout=3&keepalives_idle=60",
        )
        .unwrap();
        assert_eq!(
            set.config.get_connect_timeout(),
            Some(&Duration::from_secs(3))
        );
        assert_eq!(set.config.get_keepalives_idle(), Duration::from_secs(60));
    }
}
