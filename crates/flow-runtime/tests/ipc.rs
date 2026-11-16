#![cfg(unix)]
use flow_model::{
    Error, Limits,
    worker::{Binding, Sender},
};
use flow_runtime::ipc::{BoundReceiver, Budget, encode_frame};
use serde_json::{Value, json};
use std::{
    io::Write,
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

const LIMITS: Limits = Limits {
    bytes: 16384,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

fn binding() -> Binding {
    Binding {
        channel_id: format!("channel:r128:{}", "1".repeat(32)),
        incarnation: format!("incarnation:r128:{}", "2".repeat(32)),
        owner_generation: 1,
        run_id: format!("run:r128:{}", "3".repeat(32)),
        attempt_id: format!("attempt:r128:{}", "4".repeat(32)),
        segment_id: format!("segment:r128:{}", "5".repeat(32)),
        task_path: "group/task".into(),
    }
}
fn budget() -> Budget {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/ipc-boundary.json"),
        true,
    )
    .unwrap();
    Budget::from_profile(&profile).unwrap()
}
fn message() -> Value {
    let b = binding();
    let id = flow_model::worker::message_id(&b.channel_id, Sender::Worker, 0, LIMITS).unwrap();
    json!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED","channel_id":b.channel_id,"incarnation":b.incarnation,
        "owner_generation":"1","run_id":b.run_id,"attempt_id":b.attempt_id,"segment_id":b.segment_id,"task_path":b.task_path,
        "message_id":id,"sequence":"0","payload":{"tag":"map","entries":{
            "outcome":{"tag":"text","value":"SUCCEEDED"},"output_slots":{"tag":"list","items":[]},
            "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}}}})
}

#[test]
fn real_socket_fragments_reassemble_at_every_boundary() {
    let expected = message();
    let frame = encode_frame(&expected, 16384, LIMITS).unwrap();
    for split in 1..frame.len() {
        let (local, mut peer) = UnixStream::pair().unwrap();
        let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, budget()).unwrap();
        let counters = receiver.counters();
        let bytes = frame.clone();
        let writer = std::thread::spawn(move || {
            peer.write_all(&bytes[..split]).unwrap();
            let deadline = Instant::now() + Duration::from_secs(1);
            while counters.bytes_read() < split {
                assert!(Instant::now() < deadline, "first fragment was not observed");
                std::thread::yield_now();
            }
            peer.write_all(&bytes[split..]).unwrap();
        });
        let received = receiver.receive(0).unwrap();
        assert_eq!(received.envelope, expected);
        assert_eq!(receiver.counters().bytes_read(), frame.len());
        writer.join().unwrap();
    }
}

#[test]
fn oversize_header_rejects_without_waiting_for_a_body() {
    let (local, mut peer) = UnixStream::pair().unwrap();
    let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, budget()).unwrap();
    peer.write_all(&u32::MAX.to_be_bytes()).unwrap();
    assert_eq!(receiver.receive(0).unwrap_err(), Error("RESOURCE_LIMIT"));
    assert_eq!(receiver.receive(0).unwrap_err(), Error("IPC_CLOSED"));
}

#[test]
fn partial_payload_cap_rejects_from_header_without_reading_a_body() {
    let (local, mut peer) = UnixStream::pair().unwrap();
    let mut selected = budget();
    selected.partial_bytes = 4;
    let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, selected).unwrap();
    peer.write_all(&1_u32.to_be_bytes()).unwrap();
    assert_eq!(receiver.receive(0).unwrap_err(), Error("RESOURCE_LIMIT"));
    assert_eq!(receiver.counters().bytes_read(), 4);
    assert_eq!(receiver.receive(0).unwrap_err(), Error("IPC_CLOSED"));
}

#[test]
fn every_truncated_prefix_is_rejected() {
    let frame = encode_frame(&message(), 16384, LIMITS).unwrap();
    for end in 0..frame.len() {
        let (local, mut peer) = UnixStream::pair().unwrap();
        let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, budget()).unwrap();
        peer.write_all(&frame[..end]).unwrap();
        drop(peer);
        assert!(receiver.receive(0).is_err(), "truncation at {end}");
    }
}

#[test]
fn sibling_and_stale_frames_do_not_authorize_the_bound_channel() {
    for field in [
        "attempt_id",
        "channel_id",
        "incarnation",
        "owner_generation",
        "run_id",
        "segment_id",
        "task_path",
        "message_id",
    ] {
        let (local, mut peer) = UnixStream::pair().unwrap();
        let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, budget()).unwrap();
        let mut forged = message();
        forged[field] = "forged".into();
        peer.write_all(&encode_frame(&forged, 16384, LIMITS).unwrap())
            .unwrap();
        assert!(receiver.receive(0).is_err(), "{field}");
    }
}

#[test]
fn frame_deadline_is_not_an_unbounded_wait() {
    let (local, mut peer) = UnixStream::pair().unwrap();
    let mut limits = budget();
    limits.timeout = Duration::from_millis(30);
    let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, limits).unwrap();
    peer.write_all(&[0, 0]).unwrap();
    let start = Instant::now();
    assert_eq!(receiver.receive(0).unwrap_err(), Error("IPC_DEADLINE"));
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[test]
fn cumulative_byte_budget_cannot_be_bypassed_by_small_frames() {
    let frame = encode_frame(&message(), 16384, LIMITS).unwrap();
    let (local, mut peer) = UnixStream::pair().unwrap();
    let mut limits = budget();
    limits.total_bytes = frame.len();
    let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, limits).unwrap();
    peer.write_all(&frame).unwrap();
    receiver.receive(0).unwrap();
    assert_eq!(receiver.receive(1).unwrap_err(), Error("RESOURCE_LIMIT"));
}

#[test]
fn duplicate_json_keys_zero_frames_and_trailing_json_reject() {
    for body in [
        b"".as_slice(),
        b"{\"major\":1,\"major\":1}",
        b"{} {}",
        b"\xff",
    ] {
        let (local, mut peer) = UnixStream::pair().unwrap();
        let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, budget()).unwrap();
        peer.write_all(&(body.len() as u32).to_be_bytes()).unwrap();
        peer.write_all(body).unwrap();
        assert!(receiver.receive(0).is_err());
        assert_eq!(receiver.receive(0).unwrap_err(), Error("IPC_CLOSED"));
    }
}

#[test]
fn progress_does_not_reset_the_absolute_frame_deadline() {
    let (local, mut peer) = UnixStream::pair().unwrap();
    let mut limits = budget();
    limits.timeout = Duration::from_millis(35);
    let mut receiver = BoundReceiver::new(local, binding(), Sender::Worker, limits).unwrap();
    let writer = std::thread::spawn(move || {
        for byte in [0, 0, 4, 0] {
            if peer.write_all(&[byte]).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    assert_eq!(receiver.receive(0).unwrap_err(), Error("IPC_DEADLINE"));
    writer.join().unwrap();
}
