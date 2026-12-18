"""Observe coexisting representations during verification, not installation."""

import json
import socket
import sys
import types

receiver, encoded = sys.argv[1:]
scope = {}
exec(compile(receiver, "builtin:rustflow_worker/sdk_handle.py", "exec"), scope)
description = json.loads(encoded)
with socket.socket(fileno=0) as connection:
    received = scope["receive_sdk_handle"](connection, description)


def trace_verify(frame, event, _):
    if event == "return":
        verified = frame.f_locals
        decoder = frame.f_back.f_locals
        raw = decoder["raw"]
        assert raw is received[0] and type(raw) is bytes
        assert len(raw) == description["size_bytes"] == decoder["offset"]
        manifest_bytes = len(decoder["encoded"])
        sources = decoder["sources"]
        checked = verified["checked"]
        compiled = verified["code"]
        assert len(sources) == len(checked) == len(compiled)
        assert all(type(code) is types.CodeType for code in compiled.values())
        source_bytes = 0
        for (_, data), (_, text) in zip(sources, checked):
            assert type(data) is bytes and type(text) is str
            assert data == text.encode("utf-8")
            source_bytes += len(data)
        assert 12 + manifest_bytes + source_bytes == len(raw)
        observed.update(
            container_bytes=len(raw),
            manifest_bytes=manifest_bytes,
            member_source_bytes=source_bytes,
            compiled_modules=len(compiled),
        )
    return trace_verify


def trace(frame, event, _):
    if (
        event == "call"
        and frame.f_code.co_name == "verify"
        and frame.f_code.co_filename == "builtin:flow_sdk/_bundle.py"
    ):
        return trace_verify
    return None


observed = {}
sys.settrace(trace)
try:
    bundle = scope["load_sdk_handle"](received)
finally:
    sys.settrace(None)
assert bundle.bundle_id == description["bundle_id"] and observed
assert not any(
    name == "flow_sdk" or name.startswith("flow_sdk.") for name in sys.modules
)
# The builder entrypoint imports the whole shipped package first; an import
# of an unshipped module refuses here with UNDECLARED_SDK_MODULE.
with bundle.install("builder") as sdk:
    assert sdk is sys.modules["flow_sdk.authoring"]
    observed["builder_imported_modules"] = sum(
        name == "flow_sdk" or name.startswith("flow_sdk.") for name in sys.modules
    )
assert not any(
    name == "flow_sdk" or name.startswith("flow_sdk.") for name in sys.modules
)
print(json.dumps(observed, sort_keys=True))
