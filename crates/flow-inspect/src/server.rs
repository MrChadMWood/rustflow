//! Finite HTTP/1.1 loopback transport; no store or execution authority.
//! One request per connection, unique ASCII headers, Content-Length only.
use flow_model::{Error, Limits, identity, json};
use serde_json::{Value, json as object};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
    net::{IpAddr, SocketAddr, TcpListener, TcpStream},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const HEADER_BYTES: usize = 8192;
const HEADER_COUNT: usize = 48;
const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'none'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'";

pub struct Config {
    pub address: SocketAddr,
    pub lifetime: Duration,
    pub request_timeout: Duration,
    /// Reserve the existing native reader deadline before entering the adapter.
    pub native_timeout: Duration,
    pub requests: usize,
    pub limits: Limits,
    pub response_bytes: usize,
}
pub enum Reply {
    Json(Value),
    /// Already verified, selected, bounded native bytes; never inline HTML.
    Attachment(Vec<u8>),
}
pub struct Server {
    listener: TcpListener,
    config: Config,
    authority: String,
    origin: String,
    capability: String,
    expires: Instant,
    expires_unix_ms: u128,
}
pub fn random_capability() -> Result<String, Error> {
    let mut bytes = [0_u8; 32];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(identity::hex(&bytes))
}
impl Server {
    pub fn bind(config: Config) -> Result<Self, Error> {
        // No DNS resolution or trust in Forwarded; only canonical loopback IPs.
        if !matches!(config.address.ip(), IpAddr::V4(ip) if ip == std::net::Ipv4Addr::LOCALHOST)
            && !matches!(config.address.ip(), IpAddr::V6(ip) if ip == std::net::Ipv6Addr::LOCALHOST)
        {
            return Err(Error("LOOPBACK_REQUIRED"));
        }
        config.limits.validate()?;
        if config.lifetime.is_zero()
            || config.request_timeout.is_zero()
            || config.native_timeout.is_zero()
            || config.request_timeout <= config.native_timeout
            || config.lifetime < config.request_timeout
            || config.requests == 0
            || config.response_bytes == 0
        {
            return Err(Error("INVALID_SERVER_LIMITS"));
        }
        let listener = TcpListener::bind(config.address).map_err(|_| Error("LISTEN_FAILED"))?;
        listener
            .set_nonblocking(true)
            .map_err(|_| Error("LISTEN_FAILED"))?;
        let authority = listener
            .local_addr()
            .map_err(|_| Error("LISTEN_FAILED"))?
            .to_string();
        let origin = format!("http://{authority}");
        let expires = Instant::now()
            .checked_add(config.lifetime)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let expires_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error("CLOCK_FAILED"))?
            .as_millis()
            .checked_add(config.lifetime.as_millis())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(Self {
            listener,
            config,
            authority,
            origin,
            capability: random_capability()?,
            expires,
            expires_unix_ms,
        })
    }
    pub fn origin(&self) -> &str {
        &self.origin
    }
    /// Caller supplies an exclusive private file in its owned directory.
    pub fn write_capability(&self, mut file: &File) -> Result<(), Error> {
        let data = object!({"schema_version":1,"capability":self.capability,"origin":self.origin,
            "pid":std::process::id(),"expires_unix_ms":self.expires_unix_ms.to_string()});
        serde_json::to_writer(&mut file, &data).map_err(|_| Error("WRITE_FAILED"))?;
        file.write_all(b"\n")
            .and_then(|_| file.sync_all())
            .map_err(|_| Error("WRITE_FAILED"))
    }
    /// No application queue, at most one native reader. Invalid/public requests
    /// never invoke `read`. Consuming the server closes its listener on every
    /// exit and prevents renewing the request allowance. The adapter must use
    /// native bounded Snapshot APIs.
    pub fn run(
        self,
        stop: &AtomicBool,
        mut read: impl FnMut(&str, Value) -> Result<Reply, Error>,
    ) -> Result<(), Error> {
        let mut admitted = 0;
        while !stop.load(Ordering::Relaxed)
            && Instant::now() < self.expires
            && admitted < self.config.requests
        {
            match self.listener.accept() {
                Ok((mut stream, _)) => {
                    admitted += 1;
                    let deadline = Instant::now()
                        .checked_add(self.config.request_timeout)
                        .ok_or(Error("RESOURCE_LIMIT"))?
                        .min(self.expires);
                    if self.request(&mut stream, deadline, &mut read).is_err() {
                        // Never include request strings or workspace state.
                        let _ = response(
                            &mut stream,
                            deadline,
                            400,
                            "application/json",
                            b"{\"error\":\"REQUEST_REJECTED\"}",
                            false,
                            false,
                        );
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(_) => return Err(Error("LISTEN_FAILED")),
            }
        }
        Ok(())
    }
    fn request(
        &self,
        stream: &mut TcpStream,
        deadline: Instant,
        read: &mut impl FnMut(&str, Value) -> Result<Reply, Error>,
    ) -> Result<(), Error> {
        let request = receive(stream, deadline, self.config.limits.bytes.min(16384))?;
        if request.headers.get("host") != Some(&self.authority) {
            return Err(Error("REQUEST_REJECTED"));
        }
        let origin = request.headers.get("origin");
        if origin.is_some_and(|value| value != &self.origin) {
            return Err(Error("REQUEST_REJECTED"));
        }
        if matches!(request.method.as_str(), "GET" | "HEAD") {
            if !request.body.is_empty() {
                return Err(Error("REQUEST_REJECTED"));
            }
            let (kind, bytes): (&str, &[u8]) = match request.path.as_str() {
                "/" => (
                    "text/html; charset=utf-8",
                    include_bytes!("../../../web/assets/index.html"),
                ),
                "/app.js" => (
                    "text/javascript; charset=utf-8",
                    include_bytes!("../../../web/assets/app.js"),
                ),
                "/app.css" => (
                    "text/css; charset=utf-8",
                    include_bytes!("../../../web/assets/app.css"),
                ),
                _ => return Err(Error("REQUEST_REJECTED")),
            };
            return response(
                stream,
                deadline,
                200,
                kind,
                bytes,
                request.method == "HEAD",
                false,
            );
        }
        if request.method != "POST"
            || !matches!(request.path.as_str(), "/session" | "/query" | "/artifact")
            || origin != Some(&self.origin)
            || request.headers.get("content-type").map(String::as_str) != Some("application/json")
            || !equal_capability(
                &self.capability,
                request
                    .headers
                    .get("x-flow-capability")
                    .map(String::as_str)
                    .unwrap_or(""),
            )
            || Instant::now() >= self.expires
        {
            return Err(Error("REQUEST_REJECTED"));
        }
        let value = json::parse(&request.body, self.config.limits)?;
        let reply = if request.path == "/session" {
            if value != object!({}) {
                return Err(Error("REQUEST_REJECTED"));
            }
            Reply::Json(
                object!({"status":"AUTHENTICATED","expires_unix_ms":self.expires_unix_ms.to_string()}),
            )
        } else {
            if deadline.saturating_duration_since(Instant::now()) <= self.config.native_timeout {
                return Err(Error("REQUEST_REJECTED"));
            }
            match read(&request.path, value) {
                Ok(reply) => reply,
                Err(error) => Reply::Json(object!({"error":error.0})),
            }
        };
        let (kind, body, attachment) = match reply {
            Reply::Json(value) => (
                "application/json",
                identity::canonical(
                    &value,
                    Limits {
                        bytes: self.config.response_bytes,
                        ..self.config.limits
                    },
                )?,
                false,
            ),
            Reply::Attachment(bytes) => ("application/octet-stream", bytes, true),
        };
        if body.len() > self.config.response_bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        response(stream, deadline, 200, kind, &body, false, attachment)
    }
}
// Fixed-size comparison, no secret-dependent early exit. black_box prevents
// substitution with an early-exit memcmp; not a whole-request timing claim.
fn equal_capability(expected: &str, supplied: &str) -> bool {
    let mut difference = usize::from(supplied.len() != 64);
    for index in 0..64 {
        let byte = supplied.as_bytes().get(index).copied().unwrap_or(0);
        difference |= usize::from(std::hint::black_box(expected.as_bytes()[index] ^ byte));
    }
    std::hint::black_box(difference) == 0
}
struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}
fn remaining(deadline: Instant) -> Result<Duration, Error> {
    let duration = deadline.saturating_duration_since(Instant::now());
    if duration.is_zero() {
        Err(Error("REQUEST_REJECTED"))
    } else {
        Ok(duration)
    }
}
fn receive(stream: &mut TcpStream, deadline: Instant, body_limit: usize) -> Result<Request, Error> {
    let mut raw = Vec::with_capacity(HEADER_BYTES);
    while !raw.ends_with(b"\r\n\r\n") {
        if raw.len() == HEADER_BYTES {
            return Err(Error("REQUEST_REJECTED"));
        }
        stream
            .set_read_timeout(Some(remaining(deadline)?))
            .map_err(|_| Error("READ_FAILED"))?;
        let mut byte = [0];
        stream
            .read_exact(&mut byte)
            .map_err(|_| Error("READ_FAILED"))?;
        raw.push(byte[0]);
    }
    let text = std::str::from_utf8(&raw).map_err(|_| Error("REQUEST_REJECTED"))?;
    let mut lines = text[..text.len() - 4].split("\r\n");
    let line = lines.next().ok_or(Error("REQUEST_REJECTED"))?;
    let parts: Vec<_> = line.split(' ').collect();
    if parts.len() != 3
        || parts[2] != "HTTP/1.1"
        || !matches!(parts[0], "GET" | "HEAD" | "POST")
        || !matches!(
            parts[1],
            "/" | "/app.js" | "/app.css" | "/session" | "/query" | "/artifact"
        )
    {
        return Err(Error("REQUEST_REJECTED"));
    }
    let mut headers = BTreeMap::new();
    for line in lines {
        if headers.len() >= HEADER_COUNT {
            return Err(Error("REQUEST_REJECTED"));
        }
        let (key, value) = line.split_once(':').ok_or(Error("REQUEST_REJECTED"))?;
        if key.is_empty()
            || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || !value.bytes().all(|b| b == b'\t' || (32..=126).contains(&b))
        {
            return Err(Error("REQUEST_REJECTED"));
        }
        if headers
            .insert(
                key.to_ascii_lowercase(),
                value.trim_matches([' ', '\t']).to_owned(),
            )
            .is_some()
        {
            return Err(Error("REQUEST_REJECTED"));
        }
    }
    if ["transfer-encoding", "expect", "upgrade", "trailer"]
        .iter()
        .any(|key| headers.contains_key(*key))
    {
        return Err(Error("REQUEST_REJECTED"));
    }
    let length = match headers.get("content-length") {
        Some(text) => {
            usize::try_from(crate::query::counter(text)?).map_err(|_| Error("RESOURCE_LIMIT"))?
        }
        None if parts[0] != "POST" => 0,
        None => return Err(Error("REQUEST_REJECTED")),
    };
    if length > body_limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut body = vec![0; length];
    let mut offset = 0;
    while offset < length {
        stream
            .set_read_timeout(Some(remaining(deadline)?))
            .map_err(|_| Error("READ_FAILED"))?;
        let count = stream
            .read(&mut body[offset..])
            .map_err(|_| Error("READ_FAILED"))?;
        if count == 0 {
            return Err(Error("READ_FAILED"));
        }
        offset += count;
    }
    stream
        .set_nonblocking(true)
        .map_err(|_| Error("READ_FAILED"))?;
    let pipelined = stream.peek(&mut [0_u8; 1]).is_ok_and(|count| count != 0);
    stream
        .set_nonblocking(false)
        .map_err(|_| Error("READ_FAILED"))?;
    if pipelined {
        return Err(Error("REQUEST_REJECTED"));
    }
    Ok(Request {
        method: parts[0].into(),
        path: parts[1].into(),
        headers,
        body,
    })
}
fn response(
    stream: &mut TcpStream,
    deadline: Instant,
    status: u16,
    kind: &str,
    body: &[u8],
    head: bool,
    attachment: bool,
) -> Result<(), Error> {
    let disposition = if attachment {
        "Content-Disposition: attachment; filename=\"rustflow-artifact.bin\"\r\n"
    } else {
        ""
    };
    let header = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nX-Content-Type-Options: nosniff\r\nCross-Origin-Resource-Policy: same-origin\r\nContent-Security-Policy: {}\r\n{disposition}\r\n",
        if status == 200 { "OK" } else { "Bad Request" },
        body.len(),
        if attachment {
            "sandbox; default-src 'none'"
        } else {
            CSP
        }
    );
    for bytes in [header.as_bytes(), if head { &[] } else { body }] {
        let mut offset = 0;
        while offset < bytes.len() {
            stream
                .set_write_timeout(Some(remaining(deadline)?))
                .map_err(|_| Error("WRITE_FAILED"))?;
            let count = stream
                .write(&bytes[offset..])
                .map_err(|_| Error("WRITE_FAILED"))?;
            if count == 0 {
                return Err(Error("WRITE_FAILED"));
            }
            offset += count;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            address: "127.0.0.1:0".parse().unwrap(),
            lifetime: Duration::from_millis(500),
            request_timeout: Duration::from_millis(150),
            native_timeout: Duration::from_millis(1),
            requests: 1,
            limits: Limits {
                bytes: 1024,
                depth: 16,
                nodes: 128,
                integer_digits: 20,
            },
            response_bytes: 1024,
        }
    }

    #[test]
    fn rejects_nonloopback_before_binding() {
        for address in [
            "0.0.0.0:0",
            "192.0.2.1:0",
            "[::]:0",
            "[::ffff:127.0.0.1]:0",
            "127.0.0.2:0",
        ] {
            let mut config = config();
            config.address = address.parse().unwrap();
            assert!(matches!(
                Server::bind(config),
                Err(Error("LOOPBACK_REQUIRED"))
            ));
        }
    }

    #[test]
    fn real_partial_header_and_body_have_absolute_deadlines_without_reader_entry() {
        for body in [false, true] {
            let server = Server::bind(config()).unwrap();
            let address = server.listener.local_addr().unwrap();
            let prefix = if body {
                format!(
                    "POST /query HTTP/1.1\r\nHost: {address}\r\nOrigin: http://{address}\r\nContent-Type: application/json\r\nX-Flow-Capability: {}\r\nContent-Length: 20\r\n\r\n{{",
                    server.capability
                )
            } else {
                "GET / HTTP/1.1\r\nHo".to_owned()
            };
            let started = Instant::now();
            let thread = std::thread::spawn(move || {
                server.run(&AtomicBool::new(false), |_, _| {
                    panic!("partial request entered native reader")
                })
            });
            let mut stream = TcpStream::connect(address).unwrap();
            stream.write_all(prefix.as_bytes()).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut response = Vec::new();
            let _ = stream.read_to_end(&mut response);
            thread.join().unwrap().unwrap();
            assert!(started.elapsed() < Duration::from_secs(2));
        }
    }

    #[test]
    fn progressing_input_does_not_renew_absolute_deadline_or_request_allowance() {
        for body in [false, true] {
            let mut config = config();
            config.lifetime = Duration::from_secs(3);
            config.request_timeout = Duration::from_millis(300);
            let server = Server::bind(config).unwrap();
            let address = server.listener.local_addr().unwrap();
            let prefix = if body {
                format!(
                    "POST /query HTTP/1.1\r\nHost: {address}\r\nOrigin: http://{address}\r\nContent-Type: application/json\r\nX-Flow-Capability: {}\r\nContent-Length: 1024\r\n\r\n",
                    server.capability
                )
            } else {
                "GET / HTTP/1.1\r\nX-Slow: ".to_owned()
            };
            let thread = std::thread::spawn(move || {
                server.run(&AtomicBool::new(false), |_, _| {
                    panic!("slow input entered reader")
                })
            });
            let mut stream = TcpStream::connect(address).unwrap();
            stream.write_all(prefix.as_bytes()).unwrap();
            let started = Instant::now();
            let writer = std::thread::spawn(move || {
                for _ in 0..100 {
                    if stream.write_all(b"x").is_err() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
            });
            thread.join().unwrap().unwrap();
            assert!(started.elapsed() >= Duration::from_millis(200));
            assert!(started.elapsed() < Duration::from_secs(2));
            TcpListener::bind(address).unwrap();
            writer.join().unwrap();
        }
    }

    #[test]
    fn early_disconnect_and_response_backpressure_release_listener() {
        for disconnected in [true, false] {
            let mut config = config();
            config.lifetime = Duration::from_secs(3);
            config.request_timeout = Duration::from_millis(300);
            config.response_bytes = 16 * 1024 * 1024;
            let server = Server::bind(config).unwrap();
            let address = server.listener.local_addr().unwrap();
            let request = format!(
                "POST /artifact HTTP/1.1\r\nHost: {address}\r\nOrigin: http://{address}\r\nContent-Type: application/json\r\nX-Flow-Capability: {}\r\nContent-Length: 2\r\n\r\n{{}}",
                server.capability
            );
            let thread = std::thread::spawn(move || {
                server.run(&AtomicBool::new(false), |_, _| {
                    Ok(Reply::Attachment(vec![0; 16 * 1024 * 1024]))
                })
            });
            let mut stream = TcpStream::connect(address).unwrap();
            if disconnected {
                stream.write_all(b"POST /artifact HTTP/1.1\r\n").unwrap();
                stream.shutdown(std::net::Shutdown::Both).unwrap();
            } else {
                stream.write_all(request.as_bytes()).unwrap();
                // Do not read: the response must not hold admission indefinitely.
            }
            let started = Instant::now();
            thread.join().unwrap().unwrap();
            assert!(started.elapsed() < Duration::from_secs(2));
            TcpListener::bind(address).unwrap();
        }
    }

    #[test]
    fn expired_session_never_enters_reader_and_fixed_capability_comparison() {
        let server = Server::bind(config()).unwrap();
        assert!(equal_capability(&server.capability, &server.capability));
        assert!(!equal_capability(&server.capability, ""));
        for index in 0..64 {
            let mut changed = server.capability.clone().into_bytes();
            changed[index] = if changed[index] == b'0' { b'1' } else { b'0' };
            assert!(!equal_capability(
                &server.capability,
                std::str::from_utf8(&changed).unwrap()
            ));
        }
        std::thread::sleep(Duration::from_millis(510));
        let address = server.listener.local_addr().unwrap();
        server
            .run(&AtomicBool::new(false), |_, _| panic!("expired reader"))
            .unwrap();
        TcpListener::bind(address).unwrap();
    }
}
