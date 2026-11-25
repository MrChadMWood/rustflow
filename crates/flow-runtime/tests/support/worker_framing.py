"""Probe the native-embedded channels without entering the product launcher."""

from contextlib import contextmanager
import hashlib
import json
import os
import socket
import struct
import sys

source, role, message_id = sys.argv[1:]
scope = {"__name__": "embedded_worker_probe"}
exec(compile(source, "builtin:worker-control", "exec"), scope)
protocol = {
    "builder": "BUILDER_PROTOCOL_REJECTED",
    "bootstrap": "BOOTSTRAP_PROTOCOL_REJECTED",
}[role]


@contextmanager
def connected():
    saved = os.dup(0)
    # The inherited fd is the only input to the embedded Channel constructor.
    local, peer = socket.socketpair()
    with local, peer:
        peer.settimeout(1)
        try:
            os.dup2(local.fileno(), 0)
            worker = scope["Channel"]()
            yield worker, peer
        finally:
            if "worker" in locals():
                worker.socket.close()
            os.dup2(saved, 0)
            os.close(saved)


def wire(body):
    return struct.pack(">I", len(body)) + body


def refuses(invoke, reason, error=ValueError):
    try:
        invoke()
    except error as exc:
        assert type(exc) is error and str(exc) == reason, repr(exc)
    else:
        raise AssertionError(f"expected {reason}")


# Exact-sized legal frame, then framing failures without consuming a following
# byte. A half-close distinguishes short body refusal from an idle socket.
with connected() as (channel, peer):
    body = b'"' + b"x" * 16382 + b'"'
    peer.sendall(wire(body))
    assert channel.receive() == "x" * 16382
    assert channel.remaining == 65536 - 16388
for size in (0, 16385):
    with connected() as (channel, peer):
        peer.sendall(struct.pack(">I", size) + b"!")
        refuses(channel.receive, protocol)
        assert channel.remaining == 65532 and channel.socket.recv(1) == b"!"
with connected() as (channel, peer):
    peer.sendall(b"\0\0\0\x03{}")
    peer.shutdown(socket.SHUT_WR)
    refuses(channel.receive, protocol)
with connected() as (channel, peer):
    body = b'"' + b"x" * 16378 + b'"'
    for _ in range(4):
        peer.sendall(wire(body))
        assert len(channel.receive()) == 16378
    peer.sendall(wire(b"{}"))
    refuses(channel.receive, protocol)
    assert channel.remaining == 0
    assert channel.socket.recv(1) == wire(b"{}")[:1]

# Match nested duplicates even when values agree and the spelling differs.
for body, reason in (
    (rb'{"nested":{"k":1,"\u006b":1}}', protocol),
    (b'{"nested":1.5}', protocol if role == "builder" else "NONINTEGER_JSON_NUMBER"),
    (b'{"nested":NaN}', protocol if role == "builder" else "NONINTEGER_JSON_NUMBER"),
):
    with connected() as (channel, peer):
        peer.sendall(wire(body))
        refuses(channel.receive, reason)

# The same valid JSON tree is inside the builder depth budget, but outside the
# bootstrap budget; the bootstrap check is not replaced by builder grammar.
with connected() as (channel, peer):
    peer.sendall(wire(b"[" * 17 + b"null" + b"]" * 17))
    if role == "builder":
        assert type(channel.receive()) is list
    else:
        refuses(channel.receive, protocol)

if role == "builder":
    with connected() as (channel, peer):
        initial = channel.remaining
        limit = scope["_ResourceLimit"]
        # String bytes fit the shape budget; quoting pushes the framed bytes over.
        refuses(lambda: channel.prepare("x" * 16383), "BUILDER_RESOURCE_LIMIT", limit)
        frame = channel.prepare({"z": 1, "a": "ok"})
        expected = wire(b'{"z":1,"a":"ok"}')
        assert frame == expected and channel.remaining == initial
        assert channel.socket.gettimeout() is None
        peer.setblocking(False)
        try:
            peer.recv(1)
        except BlockingIOError:
            pass
        else:
            raise AssertionError("builder preflight touched the wire")
        peer.settimeout(1)
        channel.send_prepared(frame)
        with peer.makefile("rb") as stream:
            assert stream.read(len(expected)) == expected
        assert channel.remaining == initial - len(expected)
else:
    with connected() as (channel, peer):
        channel.send({"z": 1, "a": "ok"})
        expected = wire(b'{"a":"ok","z":1}')
        with peer.makefile("rb") as stream:
            assert stream.read(len(expected)) == expected
        assert channel.remaining == 65536 - len(expected)

    # With a native-derived message ID, the positive control reaches executor
    # dispatch. Duplicate keys and a different role message must not reach it.
    binding = {
        "channel_id": "channel:r128:" + "1" * 32,
        "incarnation": "incarnation:r128:" + "2" * 32,
        "owner_generation": "1",
        "run_id": "run:r128:" + "3" * 32,
        "attempt_id": "attempt:r128:" + "4" * 32,
        "segment_id": "segment:r128:" + "5" * 32,
        "task_path": "group/task",
    }
    permission = dict.fromkeys(
        (
            "committed_permit_id",
            "plan_id",
            "definition_id",
            "input_bindings",
            "environment_id",
        ),
        None,
    )
    envelope = dict(
        binding,
        major=1,
        minor=0,
        type="EXECUTE_PERMISSION",
        sequence="1",
        message_id=message_id,
        payload={"tag": "map", "entries": permission},
    )
    executor = "def execute_task(*args):\n    return 'reached task dispatch'\n"
    executor_spec = {
        "source_utf8": executor,
        "source_digest": "sha256:" + hashlib.sha256(executor.encode()).hexdigest(),
    }
    valid = json.dumps(envelope).encode()
    for body in (
        valid.replace(b'"sequence": "1"', b'"sequence": "1", "sequence": "1"'),
        valid.replace(b"EXECUTE_PERMISSION", b"SHUTDOWN"),
        valid,
    ):
        with connected() as (channel, peer):
            peer.sendall(wire(body))
            task = {"permission": {"entries": permission}, "executor": executor_spec}
            if body == valid:
                assert (
                    scope["execute_task"](channel, binding, task)
                    == "reached task dispatch"
                )
            else:
                refuses(lambda: scope["execute_task"](channel, binding, task), protocol)
                assert task["executor"] is executor_spec
