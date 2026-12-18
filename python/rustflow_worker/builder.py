"""I03 single-source trusted builder. No source is evaluated before BUILD."""

import sys

if not sys.flags.isolated or not sys.flags.no_site:
    raise SystemExit(125)
sys.dont_write_bytecode = True
import hashlib
import ast
import json
import struct
import sysconfig
import time
import types
import os
import fcntl
from contextlib import contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .framing import _FramedChannel, _unique_json_pairs
    from .sdk_handle import (
        load_sdk_handle,
        receive_sdk_handle,
        receive_source_handle,
        receive_prepared_archive,
        receive_candidate_slot,
    )
    from .values import code_digest

FRAME = 16384
TOTAL = 65536


def require(condition):
    if not condition:
        raise ValueError("BUILDER_PROTOCOL_REJECTED")


class _ResourceLimit(ValueError):
    """A locally proven pre-I/O violation of an existing numerical budget."""


def capacity(condition):
    if not condition:
        raise _ResourceLimit("BUILDER_RESOURCE_LIMIT")


def keys(value, expected):
    require(type(value) is dict and set(value) == set(expected))


def pairs(items):
    return _unique_json_pairs(items, require)


def reject_number(_):
    raise ValueError("BUILDER_PROTOCOL_REJECTED")


def bounded(value, depth=0, budget=None):
    if budget is None:
        budget = [4096, FRAME]
    budget[0] -= 1
    capacity(depth <= 32 and budget[0] >= 0)
    if type(value) is dict:
        for key, item in value.items():
            require(type(key) is str)
            bounded(key, depth + 1, budget)
            bounded(item, depth + 1, budget)
    elif type(value) is list:
        for item in value:
            bounded(item, depth + 1, budget)
    elif type(value) is str:
        capacity(len(value) <= FRAME)
        budget[1] -= len(value.encode("utf-8"))
        capacity(budget[1] >= 0)
    elif type(value) is int:
        capacity(len(str(value)) <= 20)
    else:
        require(value is None or type(value) is bool)


class Channel(_FramedChannel):
    def __init__(self):
        super().__init__(TOTAL)

    def receive(self):
        deadline = time.monotonic() + 3
        value = json.loads(
            self._receive_admitted(FRAME, deadline, require),
            object_pairs_hook=pairs,
            parse_float=reject_number,
            parse_constant=reject_number,
        )
        bounded(value)
        return value

    def prepare(self, value):
        """Preflight immutable framed bytes without charging or touching the socket."""
        bounded(value)
        raw = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode(
            "utf-8"
        )
        capacity(0 < len(raw) <= FRAME and len(raw) + 4 <= self.remaining)
        return struct.pack(">I", len(raw)) + raw

    def send_prepared(self, frame):
        capacity(len(frame) <= self.remaining)
        self._send_admitted(frame, 3)

    def send(self, value):
        self.send_prepared(self.prepare(value))


def reject_authoring(channel, initial, grant, code, diagnostic):
    rejection = {
        "major": 1,
        "kind": "AUTHORING_REJECTED",
        "binding": initial["binding"],
        "source_id": grant["source_id"],
        "environment_id": grant["environment_id"],
        "code": code,
        "diagnostic": diagnostic,
        "diagnostic_omitted": False,
    }
    try:
        frame = channel.prepare(rejection)
    except _ResourceLimit:
        if diagnostic is None:
            raise
        rejection.update(diagnostic=None, diagnostic_omitted=True)
        frame = channel.prepare(rejection)
    # An attempted send, partial frame, timeout or failed exit never permits a
    # replacement response. Native must observe the successful complete outcome.
    channel.send_prepared(frame)
    channel.socket.close()


def candidate_budget(description):
    require(
        type(description) is dict
        and set(description) == {"format", "bytes", "depth", "nodes", "integer_digits"}
    )
    require(type(description["format"]) is int and description["format"] == 1)
    result = {}
    for name in ("bytes", "depth", "nodes", "integer_digits"):
        text = description[name]
        require(
            type(text) is str
            and 0 < len(text) <= 20
            and text.isascii()
            and text.isdecimal()
        )
        value = int(text)
        require(0 < value <= 2**64 - 1 and str(value) == text)
        result[name] = value
    require(result["depth"] <= 32 and result["integer_digits"] <= 20)
    return result


@contextmanager
def candidate_output(channel, description):
    if description is None:
        yield None
        return
    limits = candidate_budget(description)
    require(channel.remaining >= 1)
    channel.remaining -= 1
    fd = receive_candidate_slot(channel.socket)
    try:
        yield fd, limits
    finally:
        os.close(fd)


def payload_bytes(value, limits):
    budget = [limits["nodes"], limits["bytes"]]

    def visit(item, depth=0):
        budget[0] -= 1
        capacity(depth <= limits["depth"] and budget[0] >= 0)
        if type(item) is dict:
            for key, child in item.items():
                require(type(key) is str)
                visit(key, depth + 1)
                visit(child, depth + 1)
        elif type(item) is list:
            for child in item:
                visit(child, depth + 1)
        elif type(item) is str:
            capacity(len(item) <= limits["bytes"])
            budget[1] -= len(item.encode("utf-8"))
            capacity(budget[1] >= 0)
        elif type(item) is int:
            require(abs(item) <= 2**53 - 1)
            capacity(len(str(item)) <= limits["integer_digits"])
        else:
            require(item is None or type(item) is bool)

    visit(value)
    raw = bytearray()
    for text in json.JSONEncoder(separators=(",", ":"), ensure_ascii=False).iterencode(
        value
    ):
        capacity(len(text) <= limits["bytes"] - len(raw))
        part = text.encode("utf-8")
        capacity(len(part) <= limits["bytes"] - len(raw))
        raw.extend(part)
    return memoryview(raw).toreadonly()


def prepare_candidate(channel, candidate, slot):
    try:
        return channel.prepare(candidate), None
    except _ResourceLimit:
        if slot is None:
            raise
    raw = payload_bytes(
        {"definition": candidate["definition"], "source_map": candidate["source_map"]},
        slot[1],
    )
    response = {
        key: candidate[key]
        for key in ("major", "binding", "source_id", "environment_id")
    }
    response.update(
        kind="CANDIDATE_PAYLOAD_V1",
        payload=dict(
            sha256="sha256:" + hashlib.sha256(raw).hexdigest(), size_bytes=len(raw)
        ),
    )
    return channel.prepare(response), raw


def write_candidate(fd, raw):
    raw = memoryview(raw)
    offset = 0
    while offset < len(raw):
        try:
            count = os.pwrite(fd, raw[offset : offset + 65536], offset)
        except InterruptedError:
            continue
        if count == 0:
            raise OSError("CANDIDATE_SLOT_WRITE")
        offset += count
    fcntl.fcntl(fd, 1033, 0x0F)
    require(fcntl.fcntl(fd, 1034) & 0x0F == 0x0F)


def main():
    channel = Channel()
    initial = channel.receive()
    keys(initial, {"major", "challenge", "binding"})
    require(type(initial["major"]) is int and initial["major"] == 1)
    own_source = sys.orig_argv[sys.orig_argv.index("-c") + 1].encode("utf-8")
    channel.send(
        {
            "major": 1,
            "kind": "BUILDER_HELLO",
            "binding": initial["binding"],
            "challenge_response": initial["challenge"],
            "source_digest": "sha256:" + hashlib.sha256(own_source).hexdigest(),
            "implementation": sys.implementation.name,
            "version": list(sys.version_info[:3]),
            "abi": sysconfig.get_config_var("SOABI"),
            "prefix": sys.prefix,
            "exec_prefix": sys.exec_prefix,
            "paths": sys.path,
        }
    )
    sdk_grant = channel.receive()
    sdk_fields = {"major", "kind", "binding", "source_id", "environment_id", "package"}
    keys(sdk_grant, sdk_fields)
    require(
        type(sdk_grant["major"]) is int
        and sdk_grant["major"] == 1
        and sdk_grant["kind"] == "SDK_BUNDLE_V1"
        and sdk_grant["binding"] == initial["binding"]
    )
    require(channel.remaining >= 1)
    channel.remaining -= 1
    verified_sdk = receive_sdk_handle(channel.socket, sdk_grant["package"])
    grant = channel.receive()
    keys(
        grant,
        {
            "major",
            "kind",
            "binding",
            "source_id",
            "source_digest",
            "capture_policy_id",
            "source_work",
            "source_bytes",
            "authoring_budget",
            "blueprint_budget",
            "candidate_slot",
            "environment_id",
            "context",
        }
        | ({"source_handle"} if "source_handle" in grant else {"source_utf8"})
        | ({"prepared_archive"} if "prepared_archive" in grant else set())
        | ({"semantic_descriptor"} if "semantic_descriptor" in grant else set()),
    )
    if "source_handle" in grant:
        require(channel.remaining >= 1)
        channel.remaining -= 1
        grant["source_utf8"] = receive_source_handle(
            channel.socket, grant.pop("source_handle")
        )
    if "prepared_archive" in grant:
        require(channel.remaining >= 1)
        channel.remaining -= 1
        grant["prepared_archive"] = receive_prepared_archive(
            channel.socket, grant["prepared_archive"]
        )
    with candidate_output(channel, grant.pop("candidate_slot")) as slot:
        evaluate_build(channel, initial, sdk_grant, grant, slot, verified_sdk)


def evaluate_build(channel, initial, sdk_grant, grant, slot, verified_sdk):
    require(
        type(grant["major"]) is int and grant["major"] == 1 and grant["kind"] == "BUILD"
    )
    require(
        grant["binding"] == initial["binding"] and type(grant["source_utf8"]) is str
    )
    require(
        sdk_grant["source_id"] == grant["source_id"]
        and sdk_grant["environment_id"] == grant["environment_id"]
    )
    raw = grant["source_utf8"].encode("utf-8")
    for name in ("source_work", "source_bytes"):
        text = grant[name]
        require(
            type(text) is str
            and 0 < len(text) <= 20
            and text.isascii()
            and text.isdecimal()
        )
        require(0 < int(text) <= 2**64 - 1 and str(int(text)) == text)
    require(len(raw) <= int(grant["source_bytes"]))
    policy = grant["capture_policy_id"]
    require(
        type(policy) is str
        and policy.startswith("policy:sha256:")
        and len(policy) == 78
    )
    require(all(character in "0123456789abcdef" for character in policy[14:]))
    require("sha256:" + hashlib.sha256(raw).hexdigest() == grant["source_digest"])
    tree = ast.parse(grant["source_utf8"], filename=grant["source_id"], mode="exec")
    kind, ast_digest = code_digest(tree, grant["source_utf8"])
    # This frame is emitted by the verified bootstrap before project code runs.
    descriptor = {
        "kind": kind,
        "interpreter_identity": grant["context"]["interpreter_identity"],
        "ast_digest": ast_digest,
    }
    if "semantic_descriptor" in grant:
        # The native controller derives eligibility from retained bytes. This is
        # a grant, never a Python purity assertion or Python-selected identity.
        descriptor = grant["semantic_descriptor"]
    canonical = json.dumps(
        descriptor, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode()
    preimage = (
        b"localflow\0"
        + struct.pack(">HH", 1, 11)
        + b"fingerprint"
        + struct.pack(">Q", len(canonical))
        + canonical
    )
    implementation_id = "fingerprint:sha256:" + hashlib.sha256(preimage).hexdigest()
    channel.send(
        {
            "major": 1,
            "kind": "CODE_IDENTITY",
            "binding": initial["binding"],
            "source_id": grant["source_id"],
            "descriptor": descriptor,
        }
    )
    grant["context"]["implementation_identity"] = implementation_id
    module = types.ModuleType("rustflow_captured")
    module.__file__ = grant["source_id"]
    sys.modules[module.__name__] = module
    with load_sdk_handle(verified_sdk).install("builder") as sdk:
        call_sources: dict[str, tuple[str, bytes]] = {}
        if "prepared_archive" in grant:
            from flow_sdk._prepared import install

            with install(
                grant["source_utf8"],
                grant["source_id"],
                grant["prepared_archive"],
                call_sources=call_sources,
                capture_policy_id=grant["capture_policy_id"],
            ) as prepared:
                grant["context"]["prepared_modules"] = sorted(prepared)
                build(
                    channel, initial, grant, tree, raw, module, sdk, slot, call_sources
                )
        else:
            grant["context"]["prepared_modules"] = []
            build(channel, initial, grant, tree, raw, module, sdk, slot)


def build(channel, initial, grant, tree, raw, module, sdk, slot, call_sources=None):
    from flow_sdk.authoring import _construction_budget
    from flow_sdk.blueprint import prepared_permission
    from flow_sdk._prepared import PREFIX, NATIVE_PREFIX

    modules = {}
    registry = None
    prefix = next(
        (
            item
            for item in (PREFIX, NATIVE_PREFIX)
            if grant["source_utf8"].startswith(item)
        ),
        None,
    )
    if prefix is not None:
        prepared = json.loads(grant["source_utf8"][len(prefix) :].split("\n", 1)[0])
        modules = {entry["name"]: entry["digest"] for entry in prepared["modules"]}
        resources = [
            entry
            for entry in prepared["resources"]
            if entry["path"] == "rustflow-blueprints.json"
        ]
        if resources:
            registry = json.loads(
                bytes.fromhex(resources[0]["hex"]), object_pairs_hook=pairs
            )
    with (
        _construction_budget(grant["authoring_budget"]),
        prepared_permission(modules, registry, grant["blueprint_budget"]),
    ):
        frame = _build(
            channel, initial, grant, tree, raw, module, sdk, slot, call_sources
        )
        if frame is not None:
            # Only the framed response crosses this boundary. Release the
            # builder's candidate locals before native readback can begin.
            channel.send_prepared(frame)
            channel.socket.close()


def _build(channel, initial, grant, tree, raw, module, sdk, slot, call_sources=None):
    from flow_sdk._locations import CallLocations

    locations = CallLocations(sdk, grant, tree, raw, call_sources)
    try:
        exec(
            compile(tree, grant["source_id"], "exec", dont_inherit=True),
            module.__dict__,
        )
        definition = (
            module.__dict__["build_definition"](grant["context"])
            if "build_definition" in module.__dict__
            else sdk.definition_from_module(module, grant["context"])
        )
        from flow_sdk.blueprint import validate_requests

        validate_requests(definition)
    except sdk.AuthoringError as error:
        diagnostic = (
            locations.rejection[1]
            if locations.rejection is not None and locations.rejection[0] is error
            else None
        )
        if diagnostic is None and hasattr(error, "blueprint_origin"):
            origins = module.__dict__.get("_RUSTFLOW_YAML_ORIGINS", {})
            origin = origins.get("paths", {}).get(
                getattr(error, "blueprint_instance", None)
            )
            if origin is not None:
                from flow_sdk._prepared import _source_id

                yaml_raw = module.__dict__["_RUSTFLOW_YAML_SOURCE"].encode("utf-8")
                diagnostic = {
                    "kind": "BLUEPRINT_EXPANSION_ERROR_V1",
                    "origin": error.blueprint_origin,
                    "instantiations": error.blueprint_sites,
                    "site": dict(
                        origin,
                        source_id=_source_id(
                            yaml_raw, grant["capture_policy_id"], "yaml"
                        ),
                        expansion_sites=[],
                    ),
                }
        reject_authoring(channel, initial, grant, error.code, diagnostic)
        return
    mapping = {
        "source_snapshot_ids": [grant["source_id"]],
        "entries": [
            {
                "semantic_pointer": "",
                "span": {
                    "source_id": grant["source_id"],
                    "byte_start": "0",
                    "byte_end": str(len(raw)),
                    "line": "1",
                    "column": "1",
                    "expansion_sites": [],
                },
            }
        ],
    }
    mapping["entries"].extend(locations.take_entries(definition))
    origins = module.__dict__.get("_RUSTFLOW_YAML_ORIGINS")
    if origins is not None:
        from flow_sdk._prepared import _source_id

        require(
            type(origins) is dict
            and set(origins) == {"coverage", "paths"}
            and origins["coverage"] == "TASK_KEY_ANCHOR"
            and type(origins["paths"]) is dict
            and len(origins["paths"]) <= int(grant["source_work"])
        )
        yaml_raw = module.__dict__["_RUSTFLOW_YAML_SOURCE"].encode("utf-8")
        # Spend the existing invocation allowance, not a fresh per-document one.
        # Native capture independently enforces root plus distinct selected bytes.
        locations.position_left -= (
            len(yaml_raw) + len(origins["paths"]) + len(definition["tasks"])
        )
        locations.source_left -= len(yaml_raw)
        if locations.position_left < 0 or locations.source_left < 0:
            reject_authoring(channel, initial, grant, sdk._LIMIT, None)
            return
        yaml_id = _source_id(yaml_raw, grant["capture_policy_id"], "yaml")
        for index, task in enumerate(
            sorted(definition["tasks"], key=lambda task: task["path"])
        ):
            origin = origins["paths"].get(task["path"])
            if origin is not None:
                require(
                    type(origin) is dict
                    and set(origin) == {"byte_start", "byte_end", "line", "column"}
                )
                mapping["entries"].append(
                    {
                        "semantic_pointer": "/tasks/" + str(index),
                        "span": dict(origin, source_id=yaml_id, expansion_sites=[]),
                    }
                )
    mapping["source_snapshot_ids"].extend(
        sorted(
            {
                entry["span"]["source_id"]
                for entry in mapping["entries"]
                if entry["span"]["source_id"] != grant["source_id"]
            }
        )
    )
    candidate = {
        "major": 1,
        "kind": "CANDIDATE",
        "binding": initial["binding"],
        "source_id": grant["source_id"],
        "environment_id": grant["environment_id"],
        "definition": definition,
        "source_map": mapping,
    }
    try:
        frame, raw = prepare_candidate(channel, candidate, slot)
    except _ResourceLimit:
        # This is a complete local capacity decision, before any candidate byte
        # is sent. It is not a successful validation of the candidate contents.
        reject_authoring(channel, initial, grant, sdk._LIMIT, None)
        return
    if raw is not None:
        write_candidate(slot[0], raw)
    return frame


# Fixed SDK-loader refusals the native parent may report instead of an
# anonymous closed channel. No other exception text leaves the builder.
SURFACED_BUILDER_FAILURES = frozenset(
    ("UNDECLARED_SDK_MODULE", "UNDECLARED_SDK_IMPORT", "AMBIENT_SDK_IMPORT")
)


if __name__ == "__main__":
    try:
        main()
    except BaseException as error:
        code = error.args[0] if type(error) is ModuleNotFoundError and len(error.args) == 1 else None
        if type(code) is str and code in SURFACED_BUILDER_FAILURES:
            print("BUILDER_FAILED " + code, file=sys.stderr)
        else:
            print("BUILDER_FAILED", file=sys.stderr)
        raise SystemExit(125)
