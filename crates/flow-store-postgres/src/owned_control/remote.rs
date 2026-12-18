//! Explicit TCP/TLS provisioning for the existing native exchange owner.

use super::*;
use rustls::{ClientConfig, RootCertStore, client::Resumption, pki_types::CertificateDer};
use std::{
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{io::ReadBuf, net::TcpStream};
use tokio_postgres::{
    config::{ChannelBinding, SslMode, SslNegotiation},
    tls::MakeTlsConnect,
};
use tokio_postgres_rustls::MakeRustlsConnect;

const MAX_STARTUP: Duration = Duration::from_secs(5);
const MAX_STARTUP_RECEIVE: usize = 256 * 1024;
const MAX_CA_DER: usize = 16 * 1024;
const MAX_PASSWORD: usize = 1024;

/// Trusted connection data, not an application/worker input or a DSN. No
/// Debug or serialization: the caller owns secret acquisition and lifetime.
pub struct ProvisionedTls<'a> {
    pub address: SocketAddr,
    pub server_name: &'a str,
    pub ca_der: &'a [u8],
    pub database: &'a str,
    pub role: &'a str,
    pub password: &'a [u8],
}

impl Control {
    /// Dedicated renewal owner. Callers must reserve its capacity separately
    /// from ordinary work before opening it.
    pub fn attach_tls(
        endpoint: &ProvisionedTls<'_>,
        allowance: &mut StartupAllowance,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        let session = Session::attach_tls(endpoint, allowance, &deployment, until)?;
        Ok(Self {
            deployment,
            session: Some(session),
            retain_on_stale: false,
            report: None,
        })
    }
}

/// Fresh ordinary session, never borrowed from renewal or acceptance. Caller
/// reserves command resources before calling; no return proves backend exit.
pub fn claim_ordinary_once_tls(
    endpoint: &ProvisionedTls<'_>,
    allowance: &mut StartupAllowance,
    deployment: &Deployment,
    id: &InvocationId,
    worker: &str,
    lease_ms: u32,
    until: Instant,
) -> Result<Option<Admission>, Error> {
    claim_once(deployment, id, worker, lease_ms, until, || {
        Session::attach_tls(endpoint, allowance, deployment, until)
    })
}

impl Session {
    fn attach_tls(
        endpoint: &ProvisionedTls<'_>,
        allowance: &mut StartupAllowance,
        deployment: &Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        let until = until.min(Instant::now() + MAX_STARTUP);
        validate(valid_deployment(deployment))?;
        let (mut session, startup) = Self::connect_tls(endpoint, allowance, until)?;
        session.verify_attachment(deployment, until)?;
        startup.store(true, Ordering::Relaxed);
        Ok(session)
    }

    #[cfg(feature = "unix-control-test")]
    pub(super) fn connect_tls_side_table(
        endpoint: &ProvisionedTls<'_>,
        allowance: &mut StartupAllowance,
        until: Instant,
    ) -> Result<Self, Error> {
        let (session, startup) =
            Self::connect_tls(endpoint, allowance, until.min(Instant::now() + MAX_STARTUP))?;
        startup.store(true, Ordering::Relaxed);
        Ok(session)
    }

    fn connect_tls(
        endpoint: &ProvisionedTls<'_>,
        allowance: &mut StartupAllowance,
        until: Instant,
    ) -> Result<(Self, Arc<AtomicBool>), Error> {
        let runtime = Self::runtime()?;
        let attached = Arc::new(AtomicBool::new(false));
        let (client, connection) = within(&runtime, until, async {
            let (config, mut bridge) = endpoint.configure()?;
            let tls = MakeTlsConnect::<StartupSocket>::make_tls_connect(
                &mut bridge,
                endpoint.server_name,
            )
            .map_err(|_| Error::ControlUnacknowledged)?;
            allowance.begin(until)?;
            let stream = TcpStream::connect(endpoint.address)
                .await
                .map_err(|_| Error::ControlUnacknowledged)?;
            let stream = StartupSocket {
                stream,
                until,
                remaining: MAX_STARTUP_RECEIVE,
                attached: Arc::clone(&attached),
            };
            // The socket and TLS server name are supplied directly: no DNS,
            // alternate targets, libpq environment or connection task.
            config
                .connect_raw(stream, tls)
                .await
                .map_err(|_| Error::ControlUnacknowledged)
        })?;
        Ok((Self::new(runtime, client, connection), attached))
    }
}

impl ProvisionedTls<'_> {
    fn configure(&self) -> Result<(tokio_postgres::Config, MakeRustlsConnect), Error> {
        let dns = self.server_name;
        validate(
            self.address.port() != 0
                && !self.address.ip().is_unspecified()
                && !dns.is_empty()
                && dns.len() <= 253
                && dns.parse::<IpAddr>().is_err()
                && dns.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
                && valid_pg_identifier(self.database)
                && valid_pg_identifier(self.role)
                && (1..=MAX_CA_DER).contains(&self.ca_der.len())
                && (1..=MAX_PASSWORD).contains(&self.password.len())
                && !self.password.contains(&0),
        )?;
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(self.ca_der))
            .map_err(|_| Error::Rejected(Rejection::Invalid))?;
        let mut tls =
            ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
                .with_safe_default_protocol_versions()
                .map_err(|_| Error::ControlUnacknowledged)?
                .with_root_certificates(roots)
                .with_no_client_auth();
        tls.resumption = Resumption::disabled();
        let mut config = tokio_postgres::Config::new();
        config
            .user(self.role)
            .dbname(self.database)
            .password(self.password)
            .ssl_negotiation(SslNegotiation::Postgres)
            .ssl_mode(SslMode::Require)
            .channel_binding(ChannelBinding::Require);
        Ok((config, MakeRustlsConnect::new(tls)))
    }
}

fn valid_pg_identifier(value: &str) -> bool {
    // Standard PostgreSQL NAMEDATALEN=64, measured in UTF-8 bytes.
    (1..=63).contains(&value.len()) && !value.as_bytes().contains(&0)
}

// Bound pre-attach framing/TLS work even for a certified but misbehaving
// endpoint. A timer alone cannot interrupt a driver processing ready data in
// one poll. After attach the existing per-command deadlines apply instead.
struct StartupSocket {
    stream: TcpStream,
    until: Instant,
    remaining: usize,
    attached: Arc<AtomicBool>,
}

impl StartupSocket {
    fn starting(&self) -> io::Result<bool> {
        let starting = !self.attached.load(Ordering::Relaxed);
        if starting && Instant::now() >= self.until {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(starting)
    }
}

impl AsyncRead for StartupSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.starting()? {
            return Pin::new(&mut self.stream).poll_read(cx, buf);
        }
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let len = self.remaining.min(buf.remaining());
        if len == 0 {
            return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
        }
        let mut limited = ReadBuf::new(buf.initialize_unfilled_to(len));
        std::task::ready!(Pin::new(&mut self.stream).poll_read(cx, &mut limited))?;
        let received = limited.filled().len();
        self.remaining -= received;
        buf.advance(received);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for StartupSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.starting()?;
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.starting()?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    #[test]
    fn startup_socket_limits_receive_without_leaking_into_later_commands() {
        Session::runtime().unwrap().block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let stream = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut peer, _) = listener.accept().await.unwrap();
            peer.write_all(b"abc").await.unwrap();
            let attached = Arc::new(AtomicBool::new(false));
            let mut socket = StartupSocket {
                stream,
                until: Instant::now() + Duration::from_secs(1),
                remaining: 2,
                attached: Arc::clone(&attached),
            };
            assert_eq!(socket.read_u16().await.unwrap(), u16::from_be_bytes(*b"ab"));
            assert_eq!(
                socket.read_u8().await.unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            socket.until = Instant::now();
            assert_eq!(
                socket.read_u8().await.unwrap_err().kind(),
                io::ErrorKind::TimedOut
            );
            attached.store(true, Ordering::Relaxed);
            assert_eq!(socket.read_u8().await.unwrap(), b'c');
        });
    }

    #[test]
    fn a_synchronous_poll_that_finishes_late_cannot_grant_authority() {
        let runtime = Session::runtime().unwrap();
        let deadline = Instant::now() + Duration::from_millis(25);
        let result = within(&runtime, deadline, async {
            std::thread::sleep(
                deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(5),
            );
            Ok(())
        });
        assert!(matches!(result, Err(Error::ControlUnacknowledged)));
    }
}
