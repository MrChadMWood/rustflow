"""Native-owned prepared monthly task exchange, launched without site imports."""

from array import array
from contextlib import ExitStack
import fcntl
import hashlib
import json
import math
import os
import socket
import sys
import sysconfig
import time


def require(condition):
    if not condition:
        raise ValueError("MONTHLY_DISPATCH_REFUSED")


def exact(value, fields):
    require(type(value) is dict and value.keys() == fields)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def sealed(fd, description):
    info = os.fstat(fd)
    size = description["size_bytes"]
    require(type(size) is int and info.st_size == size)
    require(fcntl.fcntl(fd, 1034) & 15 == 15)  # F_GET_SEALS, all content seals
    with open("/proc/self/fd/" + str(fd), "rb") as stream:
        require("sha256:" + hashlib.file_digest(stream, "sha256").hexdigest() == description["sha256"])
    return fd


def receive(resources):
    with socket.socket(fileno=os.dup(0)) as channel:
        fds = array("i")
        marker, ancillary, flags, _ = channel.recvmsg(
            1, socket.CMSG_SPACE(fds.itemsize * 3), socket.MSG_CMSG_CLOEXEC,
        )
        for level, kind, data in ancillary:
            require((level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS))
            fds.frombytes(data)
        for fd in fds:
            resources.callback(os.close, fd)
        require(marker == b"S" and len(fds) == 3 and not flags & socket.MSG_CTRUNC)
        with channel.makefile("rb") as stream:
            raw = stream.read(524289)
    require(len(raw) <= 524288)
    return json.loads(raw), fds


def execute(frame, fds, resources):
    claim = frame["claim"]
    fence = claim["fence"]
    require(fence["epoch"] == 1 and fence["invocation"] == claim["invocation"]["id"])
    require(fence["invocation"]["run"] == "local-monthly-materialization-v1")
    require(sys.implementation.name == "cpython" and sysconfig.get_config_var("SOABI") == frame["abi"])
    with open("/proc/self/exe", "rb") as executable:
        require("sha256:" + hashlib.file_digest(executable, "sha256").hexdigest() == frame["interpreter_digest"])

    # Trusted execution code comes from the same native image as the frame.
    scope = globals().copy()
    for name, source in frame["builtin_sources"].items():
        exec(compile(source, "builtin:" + name, "exec", dont_inherit=True), scope)
    descriptor = frame["sdk"]
    sdk_fd = sealed(fds[0], descriptor)
    with open("/proc/self/fd/" + str(sdk_fd), "rb") as stream:
        sdk_bytes = stream.read(descriptor["size_bytes"] + 1)
    archive_fd = sealed(fds[1], frame["archive"])
    file_descriptor = frame["file"]
    file_fd = sealed(fds[2], file_descriptor)
    sdk = resources.enter_context(scope["load_sdk_handle"]((sdk_bytes, descriptor)).install("worker"))
    from flow_sdk._prepared import install

    task = frame["task"]
    source_id = task["source_record"]["record_id"]
    tree = scope["_verify_task_source"](task)
    selector = task["callable"]
    name, decorated = scope["_task_selector"](selector, sdk)
    require(decorated)
    require(time.time_ns() // 1_000_000 < claim["lease_until_ms"])
    # The prepared loader owns and closes the descriptor passed to it.
    prepared = resources.enter_context(install(task["source_utf8"], source_id, os.dup(archive_fd)))
    scope["_load_captured_task_module"](tree, source_id)
    module, _ = scope["_resolve_task_callable"](selector["module"], name, decorated, sdk, source_id, prepared)
    declaration = module.__dict__[name]
    require(declaration.outputs.keys() == {"result"})
    specification = declaration.outputs["result"]
    require(specification.codec == "json" and not specification.optional)

    class StagedInput(sdk.ManagedInputFile):
        __slots__ = ()

        def open(self, mode="rb"):
            require(mode == "rb")
            return open("/proc/self/fd/" + str(file_fd), "rb")

    decode = scope["decode_value"]
    inputs = {key: decode(value) for key, value in frame["inline"].items()}
    inputs[file_descriptor["name"]] = StagedInput({
        "result_id": file_descriptor["result_id"],
        "blob_digest": file_descriptor["sha256"],
        "byte_count": str(file_descriptor["size_bytes"]),
    })
    configuration = decode(frame["configuration"])
    binding = {
        "run_id": "run:r128:" + fence["attempt"],
        "attempt_id": "attempt:r128:" + fence["attempt"],
        "segment_id": "segment:r128:" + fence["attempt"],
        "task_path": fence["invocation"]["task"],
        "incarnation": "incarnation:r128:" + fence["deployment"]["incarnation"],
    }
    runtime = {
        key: {"presence": "PRESENT", "value": value}
        for key, value in dict(
            binding, configuration=configuration, invocation_kind="MANUAL",
            partition_key=decode(frame["partition_key"]),
        ).items() if key != "incarnation"
    }
    runtime.update({key: {"presence": "ABSENT"} for key in ("mapped_key", "logical_interval")})
    require(time.time_ns() // 1_000_000 < claim["lease_until_ms"])
    (slot,) = sdk._invoke(module, name, inputs, binding, configuration, runtime=runtime)
    value = decode(slot)
    returned = value.pop("value")
    require(value == {
        "output_name": "result", "presence": "PRESENT", "codec": "json",
        "codec_version": "1", "schema_id": None,
    })
    output = bytearray()
    for chunk in scope["_json_chunks"](returned, set()):
        encoded = chunk.encode("utf-8")
        require(len(output) + len(encoded) <= frame["output_limit"])
        output.extend(encoded)
    return canonical(fence) + b"\n" + output


with ExitStack() as resources:
    reply = resources.enter_context(os.fdopen(os.dup(1), "wb"))
    os.dup2(2, 1)  # Project output is never the result transport.
    frame, fds = receive(resources)
    reply.write(execute(frame, fds, resources))
