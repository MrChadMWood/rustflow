"""Isolated fresh bootstrap with separate startup-only and literal-task capabilities.

The native gate embeds these bytes after durable launch permission. Only fd 0
carries control; stdout/stderr are logs. Task imports require a bound typed
EXECUTE_PERMISSION, retained-byte/AST checks and a top-level callable check.
Frame waits have no worker timer: the parent enforces its task, owner and
invocation deadlines, and parent loss reaches the worker as socket end of file
(namespace init also exits on owner loss, which ends every namespace member).
The ungated named SDK pair worker instead arms a parent-death SIGKILL before
any task code, so it also ends with its host while task code runs.
"""

import sys

if not sys.flags.isolated or not sys.flags.no_site:
    raise SystemExit(125)
sys.dont_write_bytecode = True

import base64
import hashlib
import json
import struct
import unicodedata
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .framing import _FramedChannel, _unique_json_pairs
    from .sdk_handle import (
        receive_sdk_handle,
        receive_source_handle,
        receive_prepared_archive,
    )

FRAME = 16384
TOTAL = 65536
CAPABILITY = "bootstrap.shutdown.v1"
TASK_CAPABILITY = "task.literal.v1"
NATIVE_RESOLVE_CAPABILITY = "task.native-resolve.v1"
NATIVE_PRODUCER_CAPABILITY = "task.native-named-producer.v1"
NATIVE_CONSUMER_CAPABILITY = "task.native-named-consumer.v1"


PR_SET_PDEATHSIG = 1


def die_with_parent(parent):
    """Arm SIGKILL on loss of the spawning host thread, then confirm the host.

    The launcher's spawning thread waits for or kills this worker before it
    returns, so it outlives the worker. A host lost before the prctl has already
    reparented this process; the pid check then refuses before any task code.
    """
    import os
    import signal

    require(type(parent) is int and 1 < parent < 2**31)
    try:
        import ctypes

        prctl = ctypes.CDLL(None, use_errno=True).prctl
    except (ImportError, AttributeError, OSError):
        require(False)
    prctl.argtypes = (ctypes.c_int,) + (ctypes.c_ulong,) * 4
    prctl.restype = ctypes.c_int
    require(prctl(PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0) == 0)
    require(os.getppid() == parent)


def native_action(task):
    if "native_input" in task:
        return "invoke_named_consumer"
    return "invoke_named_producer" if "native_outputs" in task else "resolve_producer_only"
BINDING_FIELDS = {
    "channel_id",
    "incarnation",
    "owner_generation",
    "run_id",
    "attempt_id",
    "segment_id",
    "task_path",
}
ENVELOPE_FIELDS = BINDING_FIELDS | {
    "major",
    "minor",
    "type",
    "message_id",
    "sequence",
    "payload",
}


def require(condition):
    if not condition:
        raise ValueError("BOOTSTRAP_PROTOCOL_REJECTED")


def exact(value, fields):
    require(type(value) is dict and set(value) == set(fields))


def pairs(items):
    return _unique_json_pairs(items, require)


def reject_number(_):
    raise ValueError("NONINTEGER_JSON_NUMBER")


def tree(value, depth=0, budget=None):
    if budget is None:
        budget = [2048]
    budget[0] -= 1
    require(depth <= 16 and budget[0] >= 0)
    if type(value) is dict:
        for key, item in value.items():
            key.encode("utf-8")
            tree(item, depth + 1, budget)
    elif type(value) is list:
        for item in value:
            tree(item, depth + 1, budget)
    elif type(value) is str:
        value.encode("utf-8")
    elif type(value) is int:
        require(len(str(value)) <= 20)


def canonical(value):
    # All map keys of this finite protocol are exact ASCII contract fields.
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def counter(text):
    require(type(text) is str and text.isascii() and text.isdigit())
    require(text == "0" or not text.startswith("0"))
    value = int(text)
    require(value <= 2**64 - 1)
    return value


def event(domain, value):
    prefix = domain + ":r128:"
    require(type(value) is str and value.startswith(prefix))
    suffix = value[len(prefix) :]
    require(len(suffix) == 32 and all(c in "0123456789abcdef" for c in suffix))


def profile_id(value):
    require(type(value) is str and value.startswith("profile:sha256:"))
    suffix = value[len("profile:sha256:") :]
    require(len(suffix) == 64 and all(c in "0123456789abcdef" for c in suffix))


def binding(value):
    exact(value, BINDING_FIELDS)
    for field, domain in [
        ("channel_id", "channel"),
        ("incarnation", "incarnation"),
        ("run_id", "run"),
        ("attempt_id", "attempt"),
        ("segment_id", "segment"),
    ]:
        event(domain, value[field])
    require(counter(value["owner_generation"]) > 0)
    require(type(value["task_path"]) is str)
    for part in value["task_path"].split("/"):
        require(part not in ("", ".", "..") and "\\" not in part)
        require(unicodedata.normalize("NFC", part) == part)
        require(not any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in part))


def message_id(channel, direction, sequence):
    body = canonical([channel, direction, str(sequence)])
    preimage = (
        b"localflow\0"
        + struct.pack(">HH", 1, 7)
        + b"message"
        + struct.pack(">Q", len(body))
        + body
    )
    return "message:sha256:" + hashlib.sha256(preimage).hexdigest()


class Channel(_FramedChannel):
    def __init__(self):
        super().__init__(TOTAL)

    def receive(self):
        raw = self._receive_admitted(FRAME, require)
        value = json.loads(
            raw,
            object_pairs_hook=pairs,
            parse_float=reject_number,
            parse_constant=reject_number,
        )
        tree(value)
        return value

    def send(self, value):
        raw = canonical(value)
        require(0 < len(raw) <= FRAME and len(raw) + 4 <= self.remaining)
        self._send_admitted(struct.pack(">I", len(raw)) + raw)


def parent_frame(channel, expected, sequence, kind):
    frame = channel.receive()
    exact(frame, ENVELOPE_FIELDS)
    require(type(frame["major"]) is int and frame["major"] == 1)
    require(type(frame["minor"]) is int and frame["minor"] == 0)
    require(all(frame[key] == expected[key] for key in BINDING_FIELDS))
    require(counter(frame["sequence"]) == sequence and frame["type"] == kind)
    require(
        frame["message_id"]
        == message_id(expected["channel_id"], "PARENT_TO_WORKER", sequence)
    )
    payload = frame["payload"]
    exact(payload, {"tag", "entries"})
    require(payload["tag"] == "map")
    return payload["entries"]


def text(value):
    return {"tag": "text", "value": value}


def execute_task(channel, binding, task):
    permission = parent_frame(channel, binding, 1, "EXECUTE_PERMISSION")
    native = "native_resolve" in task
    if native:
        exact(permission, {"native_resolve"})
        exact(permission["native_resolve"], {"fence", "lease_until_ms", "origin_pin", "action"}
              | ({"input"} if "native_input" in task else set())
              | ({"outputs"} if "native_outputs" in task else set()))
        require(permission["native_resolve"]["action"] == native_action(task))
    else:
        exact(
            permission,
            {
                "committed_permit_id",
                "plan_id",
                "definition_id",
                "input_bindings",
                "environment_id",
            }
            | ({"partition_key"} if "partition_key" in permission else set()),
        )
        require(permission == task["permission"]["entries"])
    code = task.pop("executor")
    exact(code, {"source_utf8", "source_digest"})
    require(
        type(code["source_utf8"]) is str
        and "sha256:" + hashlib.sha256(code["source_utf8"].encode()).hexdigest()
        == code["source_digest"]
    )
    scope = globals().copy()
    exec(
        compile(
            code["source_utf8"],
            "builtin:rflow/_worker/task.py",
            "exec",
            dont_inherit=True,
        ),
        scope,
    )
    if native:
        scope["_resolve_native_producer"](channel, binding, task, permission["native_resolve"])
        channel.socket.close()
        return
    return scope["execute_task"](channel, binding, task, permission)


def main():
    channel = Channel()
    initial = channel.receive()
    task_mode = "task" in initial
    # Only the ungated named launcher carries, and must carry, its own pid.
    ungated = task_mode and type(initial["task"]) is dict and "native_resolve" in initial["task"]
    exact(
        initial,
        {"binding", "challenge", "profile_id", "task"}
        | ({"parent_pid"} if ungated else set())
        if task_mode
        else {"binding", "challenge", "profile_id"},
    )
    if ungated:
        die_with_parent(initial["parent_pid"])
    capability = TASK_CAPABILITY if task_mode else CAPABILITY
    if task_mode and "native_resolve" in initial["task"]:
        capability = {
            "invoke_named_consumer": NATIVE_CONSUMER_CAPABILITY,
            "invoke_named_producer": NATIVE_PRODUCER_CAPABILITY,
            "resolve_producer_only": NATIVE_RESOLVE_CAPABILITY,
        }[native_action(initial["task"])]
    expected = initial["binding"]
    binding(expected)
    if task_mode and "authoring" in initial["task"]:
        require(channel.remaining >= 1)
        channel.remaining -= 1
        initial["task"]["authoring"] = receive_sdk_handle(
            channel.socket, initial["task"]["authoring"]
        )
    if task_mode and "source_handle" in initial["task"]:
        require(channel.remaining >= 1)
        channel.remaining -= 1
        initial["task"]["source_utf8"] = receive_source_handle(
            channel.socket, initial["task"].pop("source_handle")
        )
    if task_mode and "prepared_archive" in initial["task"]:
        require(channel.remaining >= 1)
        channel.remaining -= 1
        initial["task"]["prepared_archive"] = receive_prepared_archive(
            channel.socket, initial["task"]["prepared_archive"]
        )
    if task_mode and "source_handle" in initial["task"]["executor"]:
        require(channel.remaining >= 1)
        channel.remaining -= 1
        code = initial["task"]["executor"]
        code["source_utf8"] = receive_source_handle(
            channel.socket, code.pop("source_handle")
        )
    if capability in (NATIVE_PRODUCER_CAPABILITY, NATIVE_CONSUMER_CAPABILITY):
        outputs = initial["task"]["native_outputs"]
        require(type(outputs) is dict and len(outputs) == (2 if capability == NATIVE_PRODUCER_CAPABILITY else 1))
        require(channel.remaining >= 2)
        channel.remaining -= 2
        initial["task"]["output_fds"] = [
            _receive_descriptor(channel.socket) for _ in outputs
        ]
        if capability == NATIVE_CONSUMER_CAPABILITY:
            initial["task"]["input_fd"] = _receive_descriptor(channel.socket)
    profile_id(initial["profile_id"])
    challenge = initial["challenge"]
    require(type(challenge) is str and len(challenge) == 32)
    decoded = base64.b64decode(challenge, altchars=b"-_", validate=True)
    require(base64.urlsafe_b64encode(decoded).decode().rstrip("=") == challenge)
    source = sys.orig_argv[sys.orig_argv.index("-c") + 1].encode("utf-8")
    hello = dict(
        expected,
        major=1,
        minor=0,
        type="HELLO",
        sequence="0",
        message_id=message_id(expected["channel_id"], "WORKER_TO_PARENT", 0),
        payload={
            "tag": "map",
            "entries": {
                "worker_build_id": text("sha256:" + hashlib.sha256(source).hexdigest()),
                "sdk_version": text("0.0.0"),
                "supported_minor_versions": {
                    "tag": "list",
                    "items": [{"tag": "int", "decimal": "0"}],
                },
                "capabilities": {"tag": "list", "items": [text(capability)]},
                "challenge_response": {"tag": "bytes", "base64url": challenge},
            },
        },
    )
    channel.send(hello)
    accepted = parent_frame(channel, expected, 0, "ACCEPT")
    require(
        accepted
        == {
            "selected_minor": {"tag": "int", "decimal": "0"},
            "capabilities": {"tag": "list", "items": [text(capability)]},
            "profile_id": text(initial["profile_id"]),
        }
    )
    if task_mode:
        return execute_task(channel, expected, initial["task"])
    stopped = parent_frame(channel, expected, 1, "SHUTDOWN")
    exact(stopped, {"reason"})
    exact(stopped["reason"], {"tag", "value"})
    require(
        stopped["reason"]["tag"] == "text" and type(stopped["reason"]["value"]) is str
    )
    channel.socket.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (
        ValueError,
        TypeError,
        KeyError,
        IndexError,
        OSError,
        RecursionError,
        UnicodeError,
    ):
        print("BOOTSTRAP_PROTOCOL_REJECTED", file=sys.stderr)
        raise SystemExit(125)
