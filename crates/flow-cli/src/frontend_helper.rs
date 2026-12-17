//! Finite Linux passive-parser process, private socket and observed cleanup.
//! RLIMIT_AS bounds address space, not an RSS/cgroup or hostile-user sandbox.
use flow_frontends::{Admission, Limits, Mode};
use flow_model::{Error, identity, profile::OperationalProfile};
use rustix::process::{self, Resource, Rlimit, Signal};
use std::{
    fs::File,
    io::{Read, Write},
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

fn io_error(_: std::io::Error) -> Error {
    Error("FRONTEND_HELPER_IO")
}
fn cap(resource: Resource, value: u64, apply: bool) -> Result<(), Error> {
    if process::getrlimit(resource)
        .maximum
        .is_some_and(|maximum| maximum < value)
    {
        return Err(Error("UNSUPPORTED_PARSER_ENFORCEMENT"));
    }
    if apply {
        let expected = Rlimit {
            current: Some(value),
            maximum: Some(value),
        };
        process::setrlimit(resource, expected)
            .map_err(|_| Error("UNSUPPORTED_PARSER_ENFORCEMENT"))?;
        if process::getrlimit(resource) != expected {
            return Err(Error("UNSUPPORTED_PARSER_ENFORCEMENT"));
        }
    }
    Ok(())
}

fn transfer(
    stream: &mut UnixStream,
    buffer: &mut [u8],
    write: bool,
    deadline: Instant,
    incoming: &mut usize,
) -> Result<(), Error> {
    let mut offset = 0;
    while offset < buffer.len() {
        if Instant::now() >= deadline {
            return Err(Error("DEADLINE_EXCEEDED"));
        }
        let result = if write {
            stream.write(&buffer[offset..])
        } else {
            stream.read(&mut buffer[offset..])
        };
        match result {
            Ok(0) => return Err(Error("FRONTEND_HELPER_FAILED")),
            Ok(n) => {
                offset += n;
                if !write {
                    *incoming = incoming.checked_add(n).ok_or(Error("RESOURCE_LIMIT"))?;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(1))
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(io_error(error)),
        }
    }
    Ok(())
}
fn reap(child: &mut Child, deadline: Instant) -> Result<std::process::ExitStatus, Error> {
    loop {
        if let Some(status) = child.try_wait().map_err(io_error)? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            return Err(Error("SHUTDOWN_UNRESOLVED"));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn drain_eof(
    stream: &mut UnixStream,
    mut remaining: usize,
    deadline: Instant,
) -> Result<(), Error> {
    let mut buffer = [0u8; 4096];
    let mut reset_seen = false;
    loop {
        if Instant::now() >= deadline {
            return Err(Error("SHUTDOWN_UNRESOLVED"));
        }
        let length = buffer.len().min(
            remaining
                .checked_add(1)
                .ok_or(Error("SHUTDOWN_UNRESOLVED"))?,
        );
        match stream.read(&mut buffer[..length]) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                remaining = remaining
                    .checked_sub(n)
                    .ok_or(Error("SHUTDOWN_UNRESOLVED"))?
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(1))
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            // A reset after unread peer data is not itself EOF. Require a
            // subsequent actual zero-byte read within the same cleanup window.
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset && !reset_seen => {
                reset_seen = true
            }
            Err(_) => return Err(Error("SHUTDOWN_UNRESOLVED")),
        }
    }
}

pub fn run(
    source: &[u8],
    mode: &str,
    profile: &OperationalProfile,
    source_path: &str,
    input_paths: &[std::path::PathBuf],
) -> Result<serde_json::Value, Error> {
    let bound = |key| profile.limit(key);
    let cpu_ms = bound("parser_cpu_ms")?;
    if !cpu_ms.is_multiple_of(1000) {
        return Err(Error("UNSUPPORTED_PARSER_ENFORCEMENT"));
    }
    let cpu_seconds =
        u64::try_from(cpu_ms.checked_add(999).ok_or(Error("INVALID_PROFILE"))? / 1000)
            .map_err(|_| Error("INVALID_PROFILE"))?;
    let memory = bound("parser_memory_bytes")? as u64;
    cap(Resource::As, memory, false)?;
    cap(Resource::Cpu, cpu_seconds, false)?;
    let input_cap = bound("source_bytes")?.min(
        bound("ipc_frame_bytes")?
            .checked_sub(4)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    );
    let response_cap = profile
        .query_bytes
        .min(
            bound("ipc_frame_bytes")?
                .checked_sub(9)
                .ok_or(Error("INVALID_PROFILE"))?,
        )
        .min(
            bound("ipc_total_bytes")?
                .checked_sub(
                    source
                        .len()
                        .checked_add(18)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?,
        );
    if source.len() > input_cap || response_cap == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let numbers = [
        input_cap,
        bound("source_depth")?,
        bound("source_tokens")?,
        bound("map_key_bytes")?,
        bound("inline_value_bytes")?,
        bound("parser_work")?,
        bound("integer_digits")?,
        bound("metadata_document_bytes")?,
        bound("graph_nodes")?,
        response_cap,
        cpu_ms,
        usize::try_from(memory).map_err(|_| Error("INVALID_PROFILE"))?,
        bound("schema_work")?,
        profile.query_rows.min(bound("graph_nodes")?),
    ];
    let contract: serde_json::Value =
        serde_json::from_slice(include_bytes!("../../../contracts/namespace-helper.json"))
            .map_err(|_| Error("INVALID_HELPER_CONTRACT"))?;
    let helper_path = contract["path"]
        .as_str()
        .ok_or(Error("INVALID_HELPER_CONTRACT"))?;
    let mut helper_image = flow_runtime::source::open_regular(std::path::Path::new(helper_path))?;
    let mut helper_bytes = Vec::new();
    (&mut helper_image)
        .take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut helper_bytes)
        .map_err(io_error)?;
    if helper_bytes.len() > 4 * 1024 * 1024
        || identity::blob_digest(&helper_bytes)
            != format!(
                "sha256:{}",
                contract["sha256"]
                    .as_str()
                    .ok_or(Error("INVALID_HELPER_CONTRACT"))?
            )
    {
        return Err(Error("HELPER_IDENTITY_MISMATCH"));
    }
    let (mut socket, peer) = UnixStream::pair().map_err(io_error)?;
    socket.set_nonblocking(true).map_err(io_error)?;
    let wall = Duration::from_millis(bound("task_deadline_ms")? as u64);
    let reap_bound = Duration::from_millis(bound("force_reap_ms")? as u64);
    let deadline = Instant::now()
        .checked_add(wall)
        .ok_or(Error("INVALID_PROFILE"))?;
    let image = File::open("/proc/self/exe").map_err(io_error)?;
    // unshare execs without a fork: same selected child PID and parent relation.
    // fd 0 pins this native image, fd 1 is a private bidirectional socket.
    let mut child = Command::new(format!("/proc/self/fd/{}", helper_image.as_raw_fd()))
        .args([
            "--user",
            "--map-root-user",
            "--net",
            "--",
            "/proc/self/fd/0",
            "__frontend_helper",
        ])
        .arg(std::process::id().to_string())
        .arg(mode)
        .args(numbers.map(|n| n.to_string()))
        .env_clear()
        .current_dir("/")
        .stdin(Stdio::from(image))
        .stdout(Stdio::from(OwnedFd::from(peer)))
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| Error("FRONTEND_HELPER_SPAWN_FAILED"))?;
    let mut incoming = 0usize;
    let result = (|| {
        let mut ready = [0; 5];
        transfer(&mut socket, &mut ready, false, deadline, &mut incoming)?;
        if &ready != b"YAML1" {
            return Err(Error("UNSUPPORTED_PARSER_ENFORCEMENT"));
        }
        let mut header = u32::try_from(source.len())
            .map_err(|_| Error("RESOURCE_LIMIT"))?
            .to_be_bytes();
        transfer(&mut socket, &mut header, true, deadline, &mut incoming)?;
        let mut input = source.to_vec();
        transfer(&mut socket, &mut input, true, deadline, &mut incoming)?;
        let mut header = [0; 5];
        transfer(&mut socket, &mut header, false, deadline, &mut incoming)?;
        let length = u32::from_be_bytes(
            header[1..]
                .try_into()
                .map_err(|_| Error("FRONTEND_PROTOCOL"))?,
        );
        if header[0] > 2 || (header[0] == 0 && (length == 0 || length as usize > response_cap)) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // Failure is a fixed-size same-image ordinal, never an oversized error
        // string sent after exhausting the admitted response payload allowance.
        let payload_length = if header[0] == 2 {
            let mut size = [0; 4];
            transfer(&mut socket, &mut size, false, deadline, &mut incoming)?;
            let size = u32::from_be_bytes(size) as usize;
            if size == 0 || size > response_cap {
                return Err(Error("RESOURCE_LIMIT"));
            }
            size
        } else if header[0] == 0 {
            length as usize
        } else {
            0
        };
        let mut output = vec![0; payload_length];
        if payload_length != 0 {
            transfer(&mut socket, &mut output, false, deadline, &mut incoming)?;
        }
        // A report is tentative until actual exit and channel EOF are observed.
        let status = reap(&mut child, deadline)?;
        let mut trailing = [0];
        match socket.read(&mut trailing) {
            Ok(0) => {}
            Ok(n) => {
                incoming = incoming.checked_add(n).ok_or(Error("RESOURCE_LIMIT"))?;
                return Err(Error("FRONTEND_PROTOCOL"));
            }
            _ => return Err(Error("FRONTEND_PROTOCOL")),
        }
        if !status.success() {
            return Err(Error("FRONTEND_HELPER_FAILED"));
        }
        if header[0] != 0 {
            let code = flow_frontends::rejection_at(length).ok_or(Error("FRONTEND_PROTOCOL"))?;
            let diagnostic = if header[0] == 2 {
                Some(flow_model::json::parse(
                    &output,
                    flow_model::Limits {
                        bytes: response_cap,
                        depth: 64,
                        nodes: bound("parser_work")?,
                        integer_digits: bound("integer_digits")?,
                    },
                )?)
            } else {
                None
            };
            if mode.ends_with("-batch") {
                if let Some(index) = diagnostic
                    .as_ref()
                    .and_then(|value| value["batch_index"].as_u64())
                    .and_then(|n| usize::try_from(n).ok())
                {
                    let item = flow_frontends::batch::item_at(source, index)
                        .ok_or(Error("FRONTEND_PROTOCOL"))?;
                    let path = input_paths.get(index).ok_or(Error("FRONTEND_PROTOCOL"))?;
                    return failure_report(
                        code,
                        diagnostic,
                        item,
                        &path.to_string_lossy(),
                        profile.query_bytes,
                        Some(index),
                    );
                }
                let cause_codes = if diagnostic.is_none() {
                    serde_json::json!(["DIAGNOSTIC_RESOURCE_LIMIT"])
                } else {
                    serde_json::json!([])
                };
                return Ok(
                    serde_json::json!({"validation_error":{"code":code,"source_spans":[],"cause_codes":cause_codes}}),
                );
            }
            return failure_report(
                code,
                diagnostic,
                source,
                source_path,
                profile.query_bytes,
                None,
            );
        }
        let mut report = flow_model::json::parse(
            &output,
            flow_model::Limits {
                bytes: response_cap,
                depth: 64,
                nodes: bound("parser_work")?,
                integer_digits: bound("integer_digits")?,
            },
        )?;
        if mode.ends_with("-batch") {
            let results = report["results"]
                .as_array()
                .ok_or(Error("FRONTEND_PROTOCOL"))?;
            if results.len() != input_paths.len() {
                return Err(Error("FRONTEND_PROTOCOL"));
            }
            for (index, item) in results.iter().enumerate() {
                let body = flow_frontends::batch::item_at(source, index)
                    .ok_or(Error("FRONTEND_PROTOCOL"))?;
                if item["input_index"].as_u64() != Some(index as u64)
                    || item["source_sha256"] != identity::blob_digest(body)
                {
                    return Err(Error("FRONTEND_PROTOCOL"));
                }
            }
            report["input_manifest_sha256"] = identity::blob_digest(source).into();
        } else {
            report["source_sha256"] = identity::blob_digest(source).into();
        }
        report["profile_id"] = profile.profile_id.clone().into();
        report["helper"] = serde_json::json!({"shutdown":"QUIESCENT","parent_death":"SIGKILL_ARMED_AND_PARENT_RECHECKED","memory_mechanism":"RLIMIT_AS","address_space_bytes":memory.to_string(),"cpu_seconds":cpu_seconds.to_string(),"network":"NEW_USER_NET_NAMESPACE","wall_ms":wall.as_millis().to_string(),"response_bytes":response_cap.to_string()});
        Ok(report)
    })();
    // Every post-spawn error path kills and observes reap before returning.
    let cleanup_deadline = Instant::now()
        .checked_add(reap_bound)
        .ok_or(Error("INVALID_PROFILE"))?;
    if child
        .try_wait()
        .map_err(|_| Error("SHUTDOWN_UNRESOLVED"))?
        .is_none()
    {
        child.kill().map_err(|_| Error("SHUTDOWN_UNRESOLVED"))?;
        reap(&mut child, cleanup_deadline).map_err(|_| Error("SHUTDOWN_UNRESOLVED"))?;
    }
    if result.is_err() {
        let remaining = response_cap
            .checked_add(14)
            .and_then(|cap| cap.checked_sub(incoming))
            .ok_or(Error("SHUTDOWN_UNRESOLVED"))?;
        drain_eof(&mut socket, remaining, cleanup_deadline)?;
    }
    result
}

struct Input;
impl Read for Input {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        rustix::io::read(std::io::stdout(), buffer).map_err(Into::into)
    }
}
pub fn entry() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(2).collect();
    if args.len() != 16 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let parent = args[0]
        .parse::<u32>()
        .map_err(|_| Error("INVALID_ARGUMENTS"))?;
    let same_parent = || process::getppid().is_some_and(|pid| pid.as_raw_pid() as u32 == parent);
    if !same_parent() {
        return Err(Error("OWNER_LOST"));
    }
    process::set_parent_process_death_signal(Some(Signal::KILL))
        .map_err(|_| Error("UNSUPPORTED_PARSER_ENFORCEMENT"))?;
    if !same_parent() || process::parent_process_death_signal().ok() != Some(Some(Signal::KILL)) {
        return Err(Error("OWNER_LOST"));
    }
    let (mode, batch) = match args[1].as_str() {
        "yaml" => (Mode::CandidateSteps, false),
        "asset-yaml" => (Mode::AssetWorkflow, false),
        "schema" => (Mode::PortableSchema, false),
        "yaml-batch" => (Mode::CandidateSteps, true),
        "schema-batch" => (Mode::PortableSchema, true),
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let n = |index: usize| {
        args[index + 2]
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or(Error("INVALID_LIMITS"))
    };
    if !n(10)?.is_multiple_of(1000) {
        return Err(Error("UNSUPPORTED_PARSER_ENFORCEMENT"));
    }
    let cpu = n(10)? / 1000;
    cap(Resource::As, n(11)? as u64, true)?;
    cap(Resource::Cpu, cpu as u64, true)?;
    cap(Resource::Core, 0, true)?;
    let admission = Admission {
        parser: Limits {
            bytes: n(0)?,
            depth: n(1)?,
            events: n(2)?,
            key_bytes: n(3)?,
            scalar_bytes: n(4)?,
            work: n(5)?,
        },
        integer_digits: n(6)?,
        retained_bytes: n(7)?,
        nodes: n(8)?,
        response_bytes: n(9)?,
        schema_work: n(12)?,
    };
    let mut output = std::io::stdout().lock();
    output.write_all(b"YAML1").map_err(io_error)?;
    output.flush().map_err(io_error)?;
    let mut input = Input;
    let mut header = [0; 4];
    input.read_exact(&mut header).map_err(io_error)?;
    let length = u32::from_be_bytes(header) as usize;
    if length > admission.parser.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes).map_err(io_error)?;
    let validation = if batch {
        flow_frontends::batch::validate(&bytes, mode, admission, n(13)?)
    } else {
        let source = std::str::from_utf8(&bytes).map_err(|_| Error("INVALID_UTF8"))?;
        flow_frontends::validate(source, mode, admission)
    };
    let (status, number, report) = match validation {
        Ok(report) => (
            0,
            u32::try_from(report.len()).map_err(|_| Error("RESOURCE_LIMIT"))?,
            report,
        ),
        Err(error) => (
            if error.diagnostic.is_some() { 2 } else { 1 },
            flow_frontends::rejection_index(error.code).ok_or(Error("FRONTEND_PROTOCOL"))?,
            error.diagnostic.unwrap_or_default(),
        ),
    };
    let mut header = [0; 5];
    header[0] = status;
    header[1..].copy_from_slice(&number.to_be_bytes());
    output.write_all(&header).map_err(io_error)?;
    if status == 2 {
        output
            .write_all(
                &u32::try_from(report.len())
                    .map_err(|_| Error("RESOURCE_LIMIT"))?
                    .to_be_bytes(),
            )
            .map_err(io_error)?;
    }
    output
        .write_all(report.as_bytes())
        .and_then(|()| output.flush())
        .map_err(io_error)?;
    Ok(())
}

fn failure_report(
    code: &'static str,
    diagnostic: Option<serde_json::Value>,
    source: &[u8],
    source_path: &str,
    cap: usize,
    input_index: Option<usize>,
) -> Result<serde_json::Value, Error> {
    use serde_json::json;
    let mut spans = Vec::new();
    let mut details = json!({"source_path":source_path,"source_sha256":identity::blob_digest(source),"diagnostic_status":if diagnostic.is_some() {"AVAILABLE"} else {"OMITTED_RESOURCE_LIMIT"}});
    if let Some(index) = input_index {
        details["input_index"] = index.into();
    }
    if let Some(diagnostic) = diagnostic {
        if diagnostic["execution_authorized"] != false || diagnostic["apply_authorized"] != false {
            return Err(Error("FRONTEND_PROTOCOL"));
        }
        let (error, pairs) = if let Some(error) = diagnostic.get("error") {
            details["pointer"] = error["pointer"].clone();
            details["admission_phase"] = error["admission_phase"].clone();
            if code == "CONFLICTING_PREDECESSOR_MAPPING"
                && let Some(values) = error.get("conflicting_values")
            {
                details["conflicting_values"] = values.clone();
            }
            (
                error,
                [
                    ("ERROR", error.get("source")),
                    ("FIRST_DEFINITION", error.get("first_source")),
                ],
            )
        } else if let Some(error) = diagnostic.get("schema_error") {
            details["schema_pointer"] = error["schema_pointer"].clone();
            details["instance_pointer"] = error["instance_pointer"].clone();
            (
                error,
                [
                    ("SCHEMA", error.get("schema_source")),
                    ("INSTANCE", error.get("instance_source")),
                ],
            )
        } else {
            return Err(Error("FRONTEND_PROTOCOL"));
        };
        if error["code"] != code {
            return Err(Error("FRONTEND_PROTOCOL"));
        }
        let text = std::str::from_utf8(source).map_err(|_| Error("INVALID_UTF8"))?;
        for (role, at) in pairs {
            let Some(at) = at.filter(|value| !value.is_null()) else {
                continue;
            };
            let Some(start) = at["start_byte"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
            else {
                continue;
            };
            let end = at["end_byte"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok());
            if !text.is_char_boundary(start)
                || end.is_some_and(|end| end < start || !text.is_char_boundary(end))
                || at["line"].as_u64().is_none_or(|n| n == 0)
                || at["column"].as_u64().is_none_or(|n| n == 0)
            {
                return Err(Error("FRONTEND_PROTOCOL"));
            }
            let mut span = at.clone();
            span["role"] = role.into();
            spans.push(span);
        }
    }
    details["source_location_status"] = if spans.is_empty() {
        "UNAVAILABLE"
    } else {
        "PRESENT"
    }
    .into();
    let mut error = json!({"code":code,"source_spans":spans,"details":details,"cause_codes":[]});
    // Count exact JSON emission into a non-allocating bounded sink before the
    // terminal serializer can allocate an output payload above the query cap.
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(bytes.len())
                .ok_or(std::io::ErrorKind::WriteZero)?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    if serde_json::to_writer(Count(cap), &error).is_err() {
        // Essential code survives. Diagnostic loss is explicit; no location is fabricated.
        error = json!({"code":code,"source_spans":[],"cause_codes":["DIAGNOSTIC_RESOURCE_LIMIT"]});
    } else if error["details"]["diagnostic_status"] == "OMITTED_RESOURCE_LIMIT" {
        error["cause_codes"] = json!(["DIAGNOSTIC_RESOURCE_LIMIT"]);
    }
    Ok(json!({"validation_error":error}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cleanup_drains_exact_remaining_bytes_and_requires_real_eof() {
        let (mut reader, mut writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        writer.write_all(b"abcd").unwrap();
        drop(writer);
        assert!(drain_eof(&mut reader, 4, Instant::now() + Duration::from_millis(100)).is_ok());
    }
    #[test]
    fn cleanup_cannot_refill_the_incoming_byte_allowance() {
        let (mut reader, mut writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        writer.write_all(b"abcde").unwrap();
        drop(writer);
        assert_eq!(
            drain_eof(&mut reader, 4, Instant::now() + Duration::from_millis(100)),
            Err(Error("SHUTDOWN_UNRESOLVED"))
        );
    }
    #[test]
    fn open_quiet_peer_is_not_inferred_to_have_reached_eof() {
        let (mut reader, _writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        assert_eq!(
            drain_eof(&mut reader, 4, Instant::now() + Duration::from_millis(2)),
            Err(Error("SHUTDOWN_UNRESOLVED"))
        );
    }
    #[test]
    fn partial_receive_retains_its_byte_charge_when_the_deadline_expires() {
        let (mut reader, mut writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        writer.write_all(b"ab").unwrap();
        let mut buffer = [0; 4];
        let mut incoming = 0;
        assert_eq!(
            transfer(
                &mut reader,
                &mut buffer,
                false,
                Instant::now() + Duration::from_millis(100),
                &mut incoming
            ),
            Err(Error("DEADLINE_EXCEEDED"))
        );
        assert_eq!(incoming, 2);
        drop(writer);
        assert!(
            drain_eof(
                &mut reader,
                4 - incoming,
                Instant::now() + Duration::from_millis(100)
            )
            .is_ok()
        );
    }
}
