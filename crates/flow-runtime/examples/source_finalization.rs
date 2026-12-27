//! Bounded same-owner SOURCE finalization control; uses the ordinary native runtime.
#![forbid(unsafe_code)]
use flow_model::{Error, json, profile};
use flow_runtime::python::PythonWorkflow;
use flow_runtime::{source, supervisor};
use flow_store::Store;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    os::fd::AsFd,
    path::Path,
    time::{Duration, Instant},
};

#[path = "source_finalization/pending.rs"]
mod pending;

fn read(path: &str, maximum: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(maximum.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("INPUT_IO"))?;
    if bytes.len() > maximum {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}

fn respond(value: &Value) -> Result<(), Error> {
    println!("{value}");
    std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))
}

fn control(input: &impl AsFd, deadline: Instant) -> Result<String, Error> {
    let mut line = Vec::with_capacity(32);
    for _ in 0..32 {
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(Error("ARTIFACT_DEADLINE"))?;
            let timeout = Timespec {
                tv_sec: remaining
                    .as_secs()
                    .try_into()
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
                tv_nsec: remaining.subsec_nanos().into(),
            };
            let mut fds = [PollFd::new(input, PollFlags::IN)];
            match poll(&mut fds, Some(&timeout)) {
                Ok(0) => return Err(Error("ARTIFACT_DEADLINE")),
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => return Err(Error("CONTROL_IO")),
            }
            let mut byte = [0];
            match rustix::io::read(input, &mut byte) {
                Ok(1) => {
                    line.push(byte[0]);
                    if byte[0] == b'\n' {
                        return String::from_utf8(line).map_err(|_| Error("CONTROL_IO"));
                    }
                    break;
                }
                Err(rustix::io::Errno::INTR) => continue,
                _ => return Err(Error("CONTROL_IO")),
            }
        }
    }
    Err(Error("CONTROL_IO"))
}

fn run(args: &[String]) -> Result<(), Error> {
    if args.len() != 4
        && !(args.len() == 5
            && matches!(
                args[4].as_str(),
                "recover"
                    | "recover-workflow"
                    | "recover-source"
                    | "recover-source-closed"
                    | "recover-source-acquired"
                    | "recover-source-intention"
                    | "recover-source-intention-held"
            ))
    {
        return Err(Error("ARGUMENTS"));
    }
    // A budget-expiry proof names a file holding how far its invocation clock
    // has been moved forward, instead of racing a short real segment.
    if let Some(path) = std::env::var_os("SOURCE_FINALIZATION_CLOCK_ADVANCE") {
        flow_store::invocation_clock_fixture::advance_from(path.into())?;
    }
    let profile = profile::parse(&read(&args[2], 65536)?, true)?;
    let deadline = Instant::now()
        .checked_add(Duration::from_millis(
            profile
                .limit("invocation_deadline_ms")?
                .try_into()
                .map_err(|_| Error("RESOURCE_LIMIT"))?,
        ))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let command = json::parse(&read(&args[3], profile.limits.bytes)?, profile.limits)?;
    let id = command["command_id"].as_str().ok_or(Error("ARGUMENTS"))?;
    if args.get(4).map(String::as_str) == Some("recover") {
        return respond(
            &json!({"result":Store::recover_source_finalization(Path::new(&args[1]), &profile, &command)?}),
        );
    }
    if args.get(4).map(String::as_str) == Some("recover-workflow") {
        let store = Store::recover_workflow_execution(Path::new(&args[1]), &profile, &command)?;
        return respond(
            &json!({"state":"EXECUTION_ACQUIRED","generation":store.stamp().generation}),
        );
    }
    if args.get(4).is_some_and(|mode| {
        matches!(
            mode.as_str(),
            "recover-source-intention" | "recover-source-intention-held"
        )
    }) {
        let intention =
            Store::recover_source_workflow_intention(Path::new(&args[1]), &profile, &command)?;
        if args[4] == "recover-source-intention-held" {
            respond(&json!({"state":"SOURCE_INTENTION_RECORDED","intention":intention}))?;
            return match control(&std::io::stdin(), deadline)?.as_str() {
                "close\n" => Ok(()),
                _ => Err(Error("CONTROL_IO")),
            };
        }
        return respond(&json!({"intention":intention}));
    }
    if args
        .get(4)
        .is_some_and(|mode| mode.starts_with("recover-source"))
    {
        let mut store =
            Store::recover_source_workflow_execution(Path::new(&args[1]), &profile, &command)?;
        if args[4] == "recover-source-acquired" {
            respond(
                &json!({"state":"SOURCE_EXECUTION_ACQUIRED","generation":store.stamp().generation}),
            )?;
            return match control(&std::io::stdin(), deadline)?.as_str() {
                "close\n" => Ok(()),
                _ => Err(Error("CONTROL_IO")),
            };
        }
        let child = store.recovered_source_workflow_request(&command)?;
        let executable = std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?;
        let interpreter = command["arguments"]["interpreter"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?;
        let mut workflow = PythonWorkflow::prepare(
            &mut store,
            &profile,
            &child,
            Path::new(interpreter),
            &executable,
        )?;
        while workflow.step()?.is_some() {}
        let outcome = workflow.finish()?;
        if args[4] == "recover-source-closed" {
            respond(&json!({"state":"SOURCE_SUCCESSOR_CHILD_CLOSED","workflow":outcome}))?;
            return match control(&std::io::stdin(), deadline)?.as_str() {
                "close\n" => Ok(()),
                _ => Err(Error("CONTROL_IO")),
            };
        }
        let ordinary = store
            .finish_source_command(id)
            .err()
            .ok_or(Error("EXPECTED_REFUSAL"))?;
        return respond(
            &json!({"result":store.finish_recovered_source_command(&command)?,"ordinary_finish_error":ordinary.0}),
        );
    }
    let mut store = Store::open(Path::new(&args[1]), &profile)?;
    let executable = std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?;
    respond(&json!({"state":"OPENED","generation":store.stamp().generation}))?;
    let input = std::io::stdin();
    let mut executed = false;
    // This is a finite test protocol, not an alternate scheduler or recovery API.
    // The same owner and original invocation deadline span every request.
    for _ in 0..16 {
        let line = control(&input, deadline)?;
        let result = match line.as_str() {
            "execute\n" if !executed => {
                executed = true;
                source::execute(&mut store, &profile, &command, &executable)
            }
            "children\n" if !executed => {
                executed = true;
                pending::execute_children(&mut store, &profile, &command, &executable)
            }
            "workflow-intent\n" if !executed => {
                executed = true;
                pending::intend_workflow(&mut store, &profile, &command, &executable)
            }
            "construction\n" if !executed => {
                executed = true;
                pending::commit_construction(&mut store, &profile, &command, &executable)
            }
            "step-one\n" | "step-two\n" | "step-three\n" if !executed => {
                executed = true;
                let steps = match line.as_str() {
                    "step-one\n" => 1,
                    "step-two\n" => 2,
                    _ => 3,
                };
                pending::execute_steps(&mut store, &profile, &command, &executable, steps)
            }
            "declared-discovery\n" | "declared-seal\n" if !executed => {
                executed = true;
                pending::declared_metadata(
                    &mut store,
                    &profile,
                    &command,
                    &executable,
                    line == "declared-seal\n",
                )
            }
            "finish\n" if executed => store.finish_source_command(id),
            "close\n" => return Ok(()),
            _ => return Err(Error("CONTROL_IO")),
        };
        match result {
            Ok(value) => respond(&json!({"result":value}))?,
            Err(error) => respond(&json!({"error":error.0}))?,
        }
    }
    Err(Error("CONTROL_LIMIT"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_accepts_complete_frame_and_refuses_overlong_or_closed_input() {
        for (bytes, expected) in [
            (b"finish\n".as_slice(), Ok("finish\n".to_owned())),
            (
                b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n".as_slice(),
                Err(Error("CONTROL_IO")),
            ),
            (b"partial".as_slice(), Err(Error("CONTROL_IO"))),
        ] {
            let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
            rustix::io::write(&writer, bytes).unwrap();
            drop(writer);
            assert_eq!(
                control(&reader, Instant::now() + Duration::from_secs(1)),
                expected
            );
        }
    }

    #[test]
    fn partial_frame_does_not_reset_or_escape_the_original_deadline() {
        let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
        rustix::io::write(&writer, b"partial").unwrap();
        let deadline = Instant::now() + Duration::from_millis(20);
        assert_eq!(control(&reader, deadline), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(control(&reader, deadline), Err(Error("ARTIFACT_DEADLINE")));
        drop(writer);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    if let Err(error) = run(&args) {
        eprintln!("{}", error.0);
        std::process::exit(1);
    }
}
