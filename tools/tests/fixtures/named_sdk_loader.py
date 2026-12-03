"""Isolated fixture for the production loader functions; never invokes tasks."""

import hashlib
import json
from pathlib import Path
import socket
import struct
import sys
import sysconfig


def check(root, mode):
    scope = {"__name__": "rustflow_named_loader_fixture"}
    for name in ("sdk_handle", "framing", "bootstrap", "values", "task"):
        filename = root / f"{name}.py"
        exec(compile(filename.read_bytes(), str(filename), "exec"), scope)
    with socket.socket(fileno=0) as stream:
        stream.settimeout(10)
        size = struct.unpack(">I", stream.recv(4, socket.MSG_WAITALL))[0]
        assert 0 < size <= 16384
        frame = json.loads(stream.recv(size, socket.MSG_WAITALL))
        description = frame["sdk"]
        if mode == "sdk-digest":
            description["sha256"] = "sha256:" + "0" * 64
        elif mode == "sdk-size":
            description["size_bytes"] -= 1
        verified = scope["receive_sdk_handle"](stream, description)
        if mode == "abi":
            frame["abi"] = "cpython-314-x86_64-linux-gnu"
        elif mode == "image":
            frame["interpreter_digest"] = "sha256:" + "0" * 64
        with open("/proc/self/exe", "rb") as image:
            digest = "sha256:" + hashlib.file_digest(image, "sha256").hexdigest()
        if (
            sys.implementation.name != "cpython"
            or sysconfig.get_config_var("SOABI") != frame["abi"]
            or digest != frame["interpreter_digest"]
        ):
            raise ValueError("NAMED_FIXTURE_INTERPRETER_MISMATCH")
        task = frame["task"]
        if mode == "source":
            task["source_utf8"] = task["source_utf8"].replace("20", "21")
        tree = scope["_verify_task_source"](task)
    source_id = task["source_record"]["record_id"]

    def no_task_body(frame, event, _arg):
        if (
            event == "call"
            and frame.f_code.co_filename == source_id
            and frame.f_code.co_name != "<module>"
        ):
            raise AssertionError("task body called")

    with scope["load_sdk_handle"](verified).install("worker") as sdk:
        sys.setprofile(no_task_body)
        try:
            module = scope["_load_captured_task_module"](tree, source_id)
            resolved = []
            for selector in frame["selectors"]:
                name, decorated = scope["_task_selector"](selector, sdk)
                assert decorated
                owner, fn = scope["_resolve_task_callable"](
                    selector["module"], name, decorated, sdk, source_id, {}
                )
                assert owner is module
                resolved.append(fn.__qualname__)
            producer, consumer = (module.__dict__[name] for name in resolved)
            assert sorted(producer.outputs) == frame["slots"]
            assert not producer.signature.parameters
            assert list(consumer.signature.parameters) == [frame["parameter"]]
            assert list(consumer.outputs) == ["result"]
            for output in [*producer.outputs.values(), consumer.outputs["result"]]:
                assert output.codec == "json" and not output.optional
        finally:
            sys.setprofile(None)
    return {"resolved": resolved, "slot": frame["selected_slot"]}


if __name__ == "__main__":
    try:
        print(json.dumps(check(Path(sys.argv[1]), sys.argv[2])))
    except ValueError as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
