//! Exercise the actual concatenated Python roles over private real sockets.
#![cfg(target_os = "linux")]

use flow_model::{Limits, worker};
use flow_runtime::{python_builder, python_worker};
use serde_json::Value;
use std::process::Command;

const PROBE: &str = include_str!("support/worker_framing.py");

fn check(source: &str, case: &str, expected_message: &str) {
    let location: Value = serde_json::from_str(include_str!(
        "../../../contracts/python-bootstrap-location.json"
    ))
    .unwrap();
    let output = Command::new(location["executable"].as_str().unwrap())
        .args([
            "-I",
            "-S",
            "-B",
            "-c",
            PROBE,
            source,
            case,
            expected_message,
        ])
        .env_clear()
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{case}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
#[ignore = "requires the pinned Linux bootstrap interpreter"]
fn builder_frame_and_preflight_preserve_refusal_class_and_unspent_capacity() {
    check(python_builder::SOURCE, "builder", "");
}

#[test]
#[ignore = "requires the pinned Linux bootstrap interpreter"]
fn bootstrap_frame_and_task_permission_preserve_role_boundaries() {
    let channel = format!("channel:r128:{}", "1".repeat(32));
    let id = worker::message_id(
        &channel,
        worker::Sender::Parent,
        1,
        Limits {
            bytes: 16384,
            depth: 32,
            nodes: 4096,
            integer_digits: 20,
        },
    )
    .unwrap();
    check(python_worker::SOURCE, "bootstrap", &id);
}
