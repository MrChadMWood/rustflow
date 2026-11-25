//! Read-only adapter: HTTP input never selects a path, SQL, writer or worker.
use super::Success;
use flow_inspect::server::{Config, Reply, Server, random_capability};
use flow_model::{Error, command, identity, profile::OperationalProfile, value::exact_fields};
use flow_store::{PublicationPage, Snapshot};
use rustix::fs::{self, AtFlags, Mode, OFlags};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::File,
    io::Read,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

struct CapabilityFile {
    directory: File,
    file: File,
    name: OsString,
    removed: bool,
}
impl CapabilityFile {
    fn create(path: &Path) -> Result<Self, Error> {
        let path = std::path::absolute(path).map_err(|_| Error("UNSAFE_CAPABILITY_PATH"))?;
        let parent = path.parent().ok_or(Error("UNSAFE_CAPABILITY_PATH"))?;
        let name = path
            .file_name()
            .ok_or(Error("UNSAFE_CAPABILITY_PATH"))?
            .to_owned();
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut directory: File = fs::open("/", flags, Mode::empty())
            .map_err(|_| Error("UNSAFE_CAPABILITY_PATH"))?
            .into();
        for component in parent.components() {
            match component {
                Component::RootDir => (),
                Component::Normal(name) => {
                    directory = fs::openat(&directory, name, flags, Mode::empty())
                        .map_err(|_| Error("UNSAFE_CAPABILITY_PATH"))?
                        .into()
                }
                _ => return Err(Error("UNSAFE_CAPABILITY_PATH")),
            }
        }
        let info = fs::fstat(&directory).map_err(|_| Error("UNSAFE_CAPABILITY_PATH"))?;
        if info.st_uid != rustix::process::geteuid().as_raw() || info.st_mode & 0o777 != 0o700 {
            return Err(Error("UNSAFE_CAPABILITY_PATH"));
        }
        let file: File = fs::openat(
            &directory,
            &name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
        .map_err(|_| Error("CAPABILITY_CREATE_FAILED"))?
        .into();
        let held = Self {
            directory,
            file,
            name,
            removed: false,
        };
        let info = fs::fstat(&held.file).map_err(|_| Error("UNSAFE_CAPABILITY_PATH"))?;
        if info.st_mode & 0o777 != 0o600 || info.st_uid != rustix::process::geteuid().as_raw() {
            return Err(Error("UNSAFE_CAPABILITY_PATH"));
        }
        Ok(held)
    }
    fn remove(&mut self) -> Result<(), Error> {
        if self.removed {
            return Ok(());
        }
        let held = fs::fstat(&self.file).map_err(|_| Error("CAPABILITY_CLEANUP_FAILED"))?;
        let current = fs::statat(&self.directory, &self.name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|_| Error("CAPABILITY_CLEANUP_FAILED"))?;
        if held.st_dev != current.st_dev || held.st_ino != current.st_ino {
            return Err(Error("CAPABILITY_CLEANUP_FAILED"));
        }
        fs::unlinkat(&self.directory, &self.name, AtFlags::empty())
            .map_err(|_| Error("CAPABILITY_CLEANUP_FAILED"))?;
        self.removed = true;
        Ok(())
    }
}
impl Drop for CapabilityFile {
    fn drop(&mut self) {
        let _ = self.remove();
    }
}

pub fn execute(args: &[OsString]) -> Result<Success, Error> {
    let mut options = BTreeMap::new();
    let mut candidate = false;
    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        if flag == "--candidate-profile" && !candidate {
            candidate = true;
            continue;
        }
        let flag = flag.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
        if ![
            "--workspace",
            "--profile",
            "--bind",
            "--session-cap-file",
            "--session-ms",
            "--request-ms",
            "--max-requests",
            "--cursor-ms",
        ]
        .contains(&flag)
            || options
                .insert(flag, iter.next().ok_or(Error("INVALID_ARGUMENTS"))?)
                .is_some()
        {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let get = |key| options.get(key).copied().ok_or(Error("INVALID_ARGUMENTS"));
    let number = |key| -> Result<u64, Error> {
        flow_inspect::query::counter(get(key)?.to_str().ok_or(Error("INVALID_ARGUMENTS"))?)
    };
    let profile = flow_inspect::profile::load(
        File::open(get("--profile")?).map_err(|_| Error("READ_FAILED"))?,
        candidate,
    )?;
    let workspace = PathBuf::from(get("--workspace")?);
    let address: SocketAddr = get("--bind")?
        .to_str()
        .ok_or(Error("INVALID_ARGUMENTS"))?
        .parse()
        .map_err(|_| Error("LOOPBACK_REQUIRED"))?;
    if address.port() == 0 {
        return Err(Error("FIXED_PORT_REQUIRED"));
    }
    let lifetime = Duration::from_millis(number("--session-ms")?);
    let request_timeout = Duration::from_millis(number("--request-ms")?);
    let cursor_lifetime = Duration::from_millis(number("--cursor-ms")?);
    let native_timeout = Duration::from_millis(profile.limit("reader_lifetime_ms")? as u64);
    let requests =
        usize::try_from(number("--max-requests")?).map_err(|_| Error("RESOURCE_LIMIT"))?;
    // The explicitly requested listener has its own finite lifetime. A native
    // query still fits the unchanged invocation and reader deadlines; otherwise
    // the ordinary 10-second engine profile would expire during manual login.
    if cursor_lifetime.is_zero()
        || cursor_lifetime > lifetime
        || request_timeout > Duration::from_millis(profile.limit("invocation_deadline_ms")? as u64)
        || requests > profile.limit("ui_rows")?
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let server = Server::bind(Config {
        address,
        lifetime,
        request_timeout,
        native_timeout,
        requests,
        limits: profile.limits,
        response_bytes: profile.query_bytes,
    })?;
    let cap_path = PathBuf::from(get("--session-cap-file")?);
    // No workspace is opened until an authenticated, typed query arrives.
    let cap_parent = cap_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if cap_parent
        .canonicalize()
        .map_err(|_| Error("UNSAFE_CAPABILITY_PATH"))?
        .starts_with(
            workspace
                .canonicalize()
                .map_err(|_| Error("UNSAFE_WORKSPACE_PATH"))?,
        )
    {
        return Err(Error("UNSAFE_CAPABILITY_PATH"));
    }
    let mut cap = CapabilityFile::create(&cap_path)?;
    server.write_capability(&cap.file)?;
    eprintln!(
        "Read-only inspection: {}\nCapability file: {}\nPress Enter (or close stdin) to stop; session also expires automatically.",
        server.origin(),
        cap_path.display()
    );
    let stop = Arc::new(AtomicBool::new(false));
    let input_stop = Arc::clone(&stop);
    std::thread::spawn(move || {
        let mut byte = [0];
        let _ = std::io::stdin().read(&mut byte);
        input_stop.store(true, Ordering::Relaxed);
    });
    let mut adapter = Reader {
        workspace: &workspace,
        profile: &profile,
        cursor: None,
        cursor_lifetime,
    };
    let result = server.run(&stop, |route, value| adapter.query(route, value));
    drop(adapter);
    cap.remove()?;
    result?;
    Ok(Success {
        data: json!({"status":"STOPPED"}),
        outcomes: command::no_domain_outcomes(),
    })
}

/// One opaque continuation, not a read registry/cache. No guard survives a
/// request. Reopening must match the exact native cut/incarnation/profile;
/// concurrent writes conservatively expire the cursor instead of mixing cuts.
struct Cursor {
    token: String,
    query: Value,
    context: Value,
    offset: usize,
    expires: Instant,
}
struct Reader<'a> {
    workspace: &'a Path,
    profile: &'a OperationalProfile,
    cursor: Option<Cursor>,
    cursor_lifetime: Duration,
}
fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str, Error> {
    value[field]
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or(Error("INVALID_QUERY"))
}
fn digest_id(text: &str) -> bool {
    text.strip_prefix("sha256:").is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}
impl Reader<'_> {
    fn query(&mut self, route: &str, value: Value) -> Result<Reply, Error> {
        let map = value.as_object().ok_or(Error("INVALID_QUERY"))?;
        if route == "/artifact" {
            exact_fields(map, &["workflow", "record_id", "digest"])?;
            let workflow = text(&value, "workflow")?;
            if !identity::is_event_id("command", workflow) {
                return Err(Error("INVALID_QUERY"));
            }
            let record_id = text(&value, "record_id")?;
            let digest = text(&value, "digest")?;
            // IDs/digests only, never a user-supplied native path.
            if !record_id
                .strip_prefix("result:")
                .or_else(|| record_id.strip_prefix("source_snapshot:"))
                .is_some_and(digest_id)
                || !digest_id(digest)
            {
                return Err(Error("INVALID_QUERY"));
            }
            let snapshot = Snapshot::open(self.workspace, self.profile)?;
            let archive = snapshot.archive_workflow(workflow, true, true)?;
            let record = &archive.view()["records"][record_id];
            let field = match record["record_type"].as_str() {
                Some("source_snapshot") => "source_blob",
                Some("result") if record["payload"]["codec"] == "file" => "blob_digest",
                _ => return Err(Error("ARTIFACT_UNAVAILABLE")),
            };
            if record["payload"][field] != digest {
                return Err(Error("ARTIFACT_UNAVAILABLE"));
            }
            // All inventory payloads are selected above, so their native index
            // matches the native handle list. Open only the selected bytes.
            let index = archive.view()["payloads"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .position(|entry| entry["digest"] == digest)
                .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
            let (_, selected_digest, size, mut reader) = archive.payload(index)?;
            if selected_digest != digest {
                return Err(Error("CORRUPT_STORE"));
            }
            let size = usize::try_from(size).map_err(|_| Error("RESOURCE_LIMIT"))?;
            if size > self.profile.query_bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut bytes = vec![0; size];
            reader
                .read_exact(&mut bytes)
                .map_err(|_| Error("ARTIFACT_IO"))?;
            if reader.read(&mut [0]).map_err(|_| Error("ARTIFACT_IO"))? != 0
                || identity::blob_digest(&bytes) != digest
            {
                return Err(Error("CORRUPT_ARTIFACT"));
            }
            archive.ensure_live()?;
            return Ok(Reply::Attachment(bytes));
        }
        let kind = text(&value, "query")?;
        match kind {
            "summary" => exact_fields(map, &["query"]),
            "page" => exact_fields(map, &["query", "workflow", "section", "limit", "cursor"]),
            "publication-page" => exact_fields(map, &["query", "limit", "after", "head"]),
            "materialization-dependencies" => exact_fields(map, &["query", "id"]),
            "workflow" | "task" | "source" | "logs" | "provenance" | "retention" | "capture" => {
                exact_fields(map, &["query", "id"])
            }
            _ => return Err(Error("UNSUPPORTED_QUERY")),
        }?;
        if kind == "page" {
            return self.page(value);
        }
        if kind == "publication-page" {
            return self.publication_page(&value);
        }
        let id = if kind == "summary" {
            ""
        } else {
            text(&value, "id")?
        };
        if matches!(kind, "workflow" | "task" | "source" | "logs" | "provenance")
            && !identity::is_event_id("command", id)
        {
            return Err(Error("INVALID_QUERY"));
        }
        if kind == "capture" && !digest_id(id) {
            return Err(Error("INVALID_QUERY"));
        }
        if kind == "materialization-dependencies" {
            flow_model::asset::content_ref(id, "materialization")
                .map_err(|_| Error("INVALID_QUERY"))?;
            let snapshot = Snapshot::open(self.workspace, self.profile)?;
            let data = snapshot.materialization_dependencies(id)?;
            let inputs = data["inputs"].as_object().ok_or(Error("CORRUPT_STORE"))?;
            if inputs.len() > self.profile.limit("ui_rows")? {
                return Err(Error("RESOURCE_LIMIT"));
            }
            return Ok(Reply::Json(data));
        }
        let snapshot = Snapshot::open(self.workspace, self.profile)?;
        let data = match kind {
            "summary" => snapshot.summary()?,
            "workflow" => snapshot.workflow_outcome(id)?.unwrap_or(Value::Null),
            "task" => snapshot.task_completion(id)?.unwrap_or(Value::Null),
            "source" => snapshot.source_outcome(id)?.unwrap_or(Value::Null),
            "logs" => snapshot.task_logs(id)?,
            "provenance" => snapshot.blueprint_provenance(id)?,
            "retention" => serde_json::to_value(snapshot.deletion_preview(id)?)
                .map_err(|_| Error("INVALID_QUERY"))?,
            "capture" => snapshot.blob_availability(id)?,
            _ => return Err(Error("UNSUPPORTED_QUERY")),
        };
        Ok(Reply::Json(json!({"data":data})))
    }
    fn publication_page(&self, query: &Value) -> Result<Reply, Error> {
        let selector = |field: &str| match &query[field] {
            Value::Null => Ok(None),
            Value::String(id) => Ok(Some(id.as_str())),
            _ => Err(Error("PUBLICATION_SELECTOR")),
        };
        let limit = query["limit"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(Error("PUBLICATION_SELECTOR"))?;
        let page = PublicationPage::new(limit, selector("after")?, selector("head")?)?;
        if limit > self.profile.limit("ui_rows")? {
            return Err(Error("PUBLICATION_SELECTOR"));
        }
        let snapshot = Snapshot::open(self.workspace, self.profile)?;
        Ok(Reply::Json(snapshot.publication_page(&page)?))
    }
    fn page(&mut self, mut query: Value) -> Result<Reply, Error> {
        let workflow = text(&query, "workflow")?.to_owned();
        let section = text(&query, "section")?.to_owned();
        if !identity::is_event_id("command", &workflow)
            || ![
                "task-dispositions",
                "tasks",
                "records",
                "payloads",
                "plan",
                "history",
            ]
            .contains(&section.as_str())
        {
            return Err(Error("INVALID_QUERY"));
        }
        let limit = query["limit"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(Error("INVALID_QUERY"))?;
        if limit == 0 || limit > self.profile.query_rows.min(self.profile.limit("ui_rows")?) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let token = query["cursor"].take();
        let prior = if token.is_null() {
            None
        } else {
            let token = token.as_str().ok_or(Error("INVALID_QUERY"))?;
            let cursor = self.cursor.as_ref().ok_or(Error("STALE_CURSOR"))?;
            if cursor.token != token || cursor.query != query || Instant::now() >= cursor.expires {
                return Err(Error("STALE_CURSOR"));
            }
            Some(cursor)
        };
        let snapshot = Snapshot::open(self.workspace, self.profile)?;
        let summary = snapshot.summary()?;
        let context = json!({"workspace_id":summary["workspace_id"],"incarnation":summary["incarnation"],
            "read_cut":summary["read_cut"],"profile_id":summary["profile_id"]});
        if prior.is_some_and(|cursor| cursor.context != context) {
            return Err(Error("STALE_CURSOR"));
        }
        let offset = prior.map_or(0, |cursor| cursor.offset);
        let expires = prior.map_or(
            Instant::now()
                .checked_add(self.cursor_lifetime)
                .ok_or(Error("RESOURCE_LIMIT"))?,
            |cursor| cursor.expires,
        );
        let archive = snapshot.archive_workflow(&workflow, false, false)?;
        let view = archive.view();
        // Native inventory is already bounded by aggregate query_bytes/rows and
        // native proof work. This is presentation paging, not a scalable SQL page.
        let (total, rows) = match section.as_str() {
            "task-dispositions" => task_dispositions(view, offset, limit)?,
            "tasks" | "records" => {
                let entries = view[&section].as_object().ok_or(Error("CORRUPT_STORE"))?;
                let rows = entries
                    .iter()
                    .skip(offset)
                    .take(limit)
                    .map(|(id, data)| json!({"id":id,"detail":data}))
                    .collect();
                (entries.len(), rows)
            }
            "payloads" => {
                let entries = view["payloads"].as_array().ok_or(Error("CORRUPT_STORE"))?;
                (
                    entries.len(),
                    entries.iter().skip(offset).take(limit).cloned().collect(),
                )
            }
            "plan" => (1, vec![json!({"id":"initial","detail":view["initial"]})]),
            "history" => (1, vec![json!({"id":"terminal","detail":view["terminal"]})]),
            _ => return Err(Error("INVALID_QUERY")),
        };
        if offset > total {
            return Err(Error("STALE_CURSOR"));
        }
        let end = offset.saturating_add(limit).min(total);
        let next = if end < total {
            Some(random_capability()?)
        } else {
            None
        };
        let data = json!({"context":context,"section":section,"rows":rows,
            "total":total,"next_cursor":next,"scope":"ordinary-workflow/1","paging":"bounded-native-inventory"});
        identity::canonical_size(
            &data,
            flow_model::Limits {
                bytes: self.profile.query_bytes,
                ..self.profile.limits
            },
        )?;
        self.cursor = next.map(|token| Cursor {
            token,
            query,
            context,
            offset: end,
            expires,
        });
        Ok(Reply::Json(data))
    }
}

/// Project only the selected page from the already proved ordinary archive.
/// Plan units link by native task path; completion receipts also bind the command.
/// Absence alone is not a runtime state. A block needs explicit terminal evidence.
fn task_dispositions(
    view: &Value,
    offset: usize,
    limit: usize,
) -> Result<(usize, Vec<Value>), Error> {
    let commands = view["initial"]["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    let plan = &view["initial"]["records"]["plan"];
    let mut selected = std::collections::BTreeMap::new();
    for (path, command) in commands.iter().skip(offset).take(limit) {
        let completion = &view["tasks"][path];
        if !completion.is_null() && &completion["command_id"] != command {
            return Err(Error("CORRUPT_STORE"));
        }
        selected.insert(path.as_str(), (command, Vec::new(), false));
    }
    for unit in plan["payload"]["units"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        let path = unit["unit"]["task_path"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some((_, units, _)) = selected.get_mut(path) {
            units.push(unit);
        }
    }
    let terminal = &view["terminal"];
    if !terminal.is_null() {
        for blocked in terminal["blocked_tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let path = blocked.as_str().ok_or(Error("CORRUPT_STORE"))?;
            if let Some((_, _, blocked)) = selected.get_mut(path) {
                *blocked = true;
            }
        }
    }
    let mut rows = Vec::with_capacity(selected.len());
    for (path, (command, units, blocked)) in selected {
        let completion = &view["tasks"][path];
        let observed = match (blocked, completion.is_null()) {
            (true, true) => {
                json!({"kind":"TERMINAL_BLOCKED","terminal_sequence":terminal["committed_sequence"]})
            }
            (false, true) => json!({"kind":"NO_DISPOSITION_AT_CUT"}),
            (false, false) => json!({"kind":"TASK_COMPLETION","receipt":completion}),
            (true, false) => return Err(Error("CORRUPT_STORE")),
        };
        rows.push(json!({"id":path,"detail":{
            "workflow_id":view["workflow_id"],"task_command_id":command,
            "plan_id":plan["record_id"],"planned_units":units,"observed":observed
        }}));
    }
    Ok((commands.len(), rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn absent_completion_does_not_supply_a_disposition() {
        let mut archive = json!({
            "initial":{"task_commands":{"blocked":"command-a","unresolved":"command-b"},
                "records":{"plan":{"record_id":"plan-id","payload":{"units":[
                    {"unit":{"task_path":"blocked"},"eligibility":"READY"},
                    {"unit":{"task_path":"unresolved"},"eligibility":"PENDING"}
                ]}}}},
            "tasks":{}, "terminal":{"blocked_tasks":["blocked"],"committed_sequence":"33"}
        });
        let (total, page) = task_dispositions(&archive, 1, 1).unwrap();
        assert_eq!(total, 2);
        assert_eq!(page.len(), 1);
        assert_eq!(page[0]["id"], "unresolved");
        assert_eq!(
            page[0]["detail"]["planned_units"][0]["eligibility"],
            "PENDING"
        );
        assert_eq!(
            page[0]["detail"]["observed"],
            json!({"kind":"NO_DISPOSITION_AT_CUT"})
        );
        let (_, page) = task_dispositions(&archive, 0, 1).unwrap();
        assert_eq!(page[0]["detail"]["observed"]["kind"], "TERMINAL_BLOCKED");
        archive["tasks"]["blocked"] = json!({"command_id":"command-b"});
        assert_eq!(
            task_dispositions(&archive, 0, 1),
            Err(Error("CORRUPT_STORE"))
        );
    }

    #[test]
    fn replaced_capability_inode_is_not_unlinked_on_cleanup_or_drop() {
        let directory = std::env::temp_dir().join(format!(
            "inspector-cleanup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = directory.join("session.json");
        let saved = directory.join("held.json");
        let mut cap = CapabilityFile::create(&path).unwrap();
        std::fs::rename(&path, &saved).unwrap();
        std::fs::write(&path, b"user replacement, not a capability").unwrap();
        assert!(matches!(
            cap.remove(),
            Err(Error("CAPABILITY_CLEANUP_FAILED"))
        ));
        drop(cap);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"user replacement, not a capability"
        );
        std::fs::remove_file(path).unwrap();
        std::fs::remove_file(saved).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn serve_parser_receives_literal_switch_values_and_refuses_without_authority() {
        let profile = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../profiles/candidates/builder-linux.json");
        for (flag, value, expected) in [
            ("--bind", "--profile", "LOOPBACK_REQUIRED"),
            ("--session-ms", "--json", "INVALID_COUNTER"),
            ("--request-ms", "--startup-observation", "INVALID_COUNTER"),
            ("--cursor-ms", "--no-startup-timing", "INVALID_COUNTER"),
            ("--max-requests", "--profile", "INVALID_COUNTER"),
        ] {
            let mut input: Vec<OsString> = ["serve", "--workspace", "not-opened", "--profile"]
                .map(OsString::from)
                .into();
            input.push(profile.as_os_str().to_owned());
            input.extend(
                [
                    "--candidate-profile",
                    "--bind",
                    "127.0.0.1:8765",
                    "--session-cap-file",
                    "not-created",
                    "--session-ms",
                    "10000",
                    "--request-ms",
                    "2500",
                    "--cursor-ms",
                    "1024",
                    "--max-requests",
                    "10",
                ]
                .map(OsString::from),
            );
            let index = input.iter().position(|arg| arg == flag).unwrap();
            input[index + 1] = value.into();
            let globals = crate::global_args::extract(input);
            assert_eq!(
                (globals.json, globals.observation, globals.no_timing),
                (0, 0, 0)
            );
            assert!(matches!(execute(&globals.args[1..]), Err(Error(error)) if error == expected));
        }
    }
}
