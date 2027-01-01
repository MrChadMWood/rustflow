"""Private one-request subprocess for the Linux local preview."""

import array
import ast
import hashlib
import io
import os
import resource
import socket
import sys
import time
import types
from contextlib import ExitStack, contextmanager
from importlib.machinery import SourceFileLoader
from importlib.util import spec_from_file_location
from inspect import Parameter, signature

from . import _local_object
from . import _structure
from .local import (
    AssetResult,
    COMPLETED_EMPTY,
    RetryTask,
    _ARTIFACT_LIMIT,
    _ROUTE_INPUT_LIMIT,
    _MATERIALIZATION_ASSET_LIMIT,
    _CODEC_ORIGIN_ERROR,
    _FRAME_LIMIT,
    _SOURCE_LIMIT,
    _completed_empty_producer,
    _Defer,
    _decode,
    _encode,
    _has_objects,
    _identifier,
    _materialization_graph,
    _parse_source,
    _mixed_producer,
    _codec_origins,
    _plan,
    _reject_all_done,
    _reject_deadlines,
    _reject_extended_retry,
    _reject_objects,
    _reject_subsettable,
    _scalar,
    _semantic_yield_producer,
    _subset_pair_producer,
    _subset_producer,
    _task_entries,
    _version_one,
)

# Opt-in phase trace for performance measurement (``RUSTFLOW_ATTEMPT_TRACE``,
# the file the native worker traces to): one JSON line per phase on the
# native side's monotonic clock, with this process's CPU time. Nothing else
# changes; a line that cannot be written is dropped.
_TRACE = os.environ.get("RUSTFLOW_ATTEMPT_TRACE")


def _trace(phase, **fields):
    if not _TRACE:
        return
    try:
        import json

        line = {"p": phase, "pid": os.getpid(), "t": time.monotonic_ns(), "c": time.process_time_ns()}
        descriptor = os.open(_TRACE, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_CLOEXEC, 0o600)
        try:
            os.write(descriptor, (json.dumps(line | fields) + "\n").encode())
        finally:
            os.close(descriptor)
    except Exception:
        pass


# The coordinator owns artifact storage. Object bytes stay off the protocol pipe.
_HEX_DIGITS = frozenset("0123456789abcdef")
_NO_OBJECT_IO = object()
_STAGE_ARG = "--attempt-descriptors"
_ADMITTED_FIXTURE_ARG = "--admitted-scalar-fixture"
_DEFERRAL_FIXTURE_ARG = "--ordinary-deferral-fixture"
# Hex plus the envelope must fit the existing 5120-byte reply bound.
_DEFERRAL_FIXTURE_BYTES = 2048
CHECKPOINT_LIMIT = 2048  # Hex and the envelope fit the worker reply limit.
_NO_CHECKPOINT = object()
_MAX_STAGE_FDS = _ROUTE_INPUT_LIMIT + 1
_INT_BYTES = array.array("i").itemsize


class _Stages:
    """Own received FDs until they are handed to an individual codec stream."""

    def __init__(self):
        self.fds = []

    def close(self):
        for slot, fd in enumerate(self.fds):
            if fd is not None:
                self.fds[slot] = None
                os.close(fd)

    def open(self, slot, *, output=False):
        fd = self.fds[slot]
        # The caller uses an owning context even if codec code closes its view.
        return os.fdopen(fd, "r+b" if output else "rb", buffering=0 if output else -1,
                         closefd=False)

    def drop(self, slot):
        fd, self.fds[slot] = self.fds[slot], None
        os.close(fd)

    def _receive(self, endpoint, count, *, marker=False):
        chunk, ancillary, flags, _ = endpoint.recvmsg(
            count, socket.CMSG_SPACE(_INT_BYTES * _MAX_STAGE_FDS), socket.MSG_CMSG_CLOEXEC,
        )
        valid = not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC)
        for level, kind, payload in ancillary:
            if (level, kind) != (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                valid = False
                continue
            remainder = len(payload) % _INT_BYTES
            rights = array.array("i")
            rights.frombytes(payload[:len(payload) - remainder])
            self.fds.extend(rights)  # include all delivered rights in error cleanup
            valid &= not remainder
        if marker:
            valid &= chunk == b"S" and len(ancillary) == 1 and 1 <= len(self.fds) <= _MAX_STAGE_FDS
        else:
            valid &= not ancillary
        if not valid:
            raise ValueError("invalid object descriptor frame")
        return chunk

    def read(self, endpoint):
        if endpoint.family != socket.AF_UNIX or endpoint.type != socket.SOCK_STREAM:
            raise ValueError("invalid object request endpoint")
        self._receive(endpoint, 1, marker=True)
        raw = bytearray()
        while len(raw) <= _FRAME_LIMIT:
            chunk = self._receive(endpoint, min(64 * 1024, _FRAME_LIMIT + 1 - len(raw)))
            if not chunk:
                break
            raw.extend(chunk)
        return raw


def _input_value(value, artifacts):
    if _scalar(value):
        return value
    if artifacts and type(value) is dict and value.keys() == {"bytes_hex"}:
        text = value["bytes_hex"]
        if (
            type(text) is str
            and len(text) <= 2 * _ARTIFACT_LIMIT
            and len(text) % 2 == 0
            and all(digit in _HEX_DIGITS for digit in text)
        ):
            return bytes.fromhex(text)
    raise ValueError("invalid worker input value")


def _object_staging(message, inputs, name, tasks, stages):
    options = tasks.get(name)
    if options is None:
        raise ValueError("worker task does not match local plan")
    expected_inputs = {}
    for parameter, producer in options["inputs"].items():
        if parameter in options.get("input_slots", {}):
            expected_inputs[parameter] = tasks[producer]["named_outputs"][options["input_slots"][parameter]]
        elif "output_codec" in tasks[producer]:
            expected_inputs[parameter] = tasks[producer]["output_codec"]
    expected_output = options.get("output_codec")
    named = options.get("named_outputs", {})
    pinned_modules = sorted({
        codec["module"]
        for task in tasks.values()
        for codec in task.get("named_outputs", {}).values()
        if codec["id"] == "custom"
    })
    fields = {"inputs"}
    if expected_output is not None:
        fields.add("output")
    if named:
        fields.add("outputs")
    if pinned_modules:
        fields.add("codec_origins")
    if type(message) is not dict or message.keys() != fields:
        raise ValueError("invalid object worker request")
    handles = message["inputs"]
    if (
        type(handles) is not dict or handles.keys() != expected_inputs.keys()
        or len(handles) > _ROUTE_INPUT_LIMIT
        or len(stages.fds) != len(handles) + (expected_output is not None) + len(named)
        or inputs.keys() & handles.keys()
        or (inputs.keys() | handles.keys()) != options["inputs"].keys()
    ):
        raise ValueError("object inputs do not match local plan")
    for slot, parameter in enumerate(sorted(expected_inputs)):
        _local_object.handle(handles[parameter], expected_inputs[parameter], slot, stages.fds[slot])
    if expected_output is not None:
        slot = len(handles)
        _local_object.handle(message["output"], expected_output, slot, stages.fds[slot], output=True)
    if named:
        handles = message["outputs"]
        if type(handles) is not dict or handles.keys() != named.keys():
            raise ValueError("named stages do not match the declared outputs")
        identities = set()
        for slot, output in enumerate(sorted(named)):
            fd = stages.fds[slot]
            _local_object.handle(handles[output], named[output], slot, fd, output=True)
            info = os.fstat(fd)
            identity = (info.st_dev, info.st_ino)
            if identity in identities:
                raise ValueError("named outputs need independent stages")
            identities.add(identity)
    if pinned_modules:
        # The entire graph's module can execute in any attempt, including a JSON
        # sibling consumer. Install the verified source importer before that code
        # or any decoder is allowed to run.
        _pin_named_codec(pinned_modules, message.pop("codec_origins"))
    return message


class _VerifiedSourceLoader(SourceFileLoader):
    def __init__(self, name, path, source):
        super().__init__(name, path)
        self.source = source

    def get_data(self, path):
        if path != self.path:
            raise OSError("only verified codec source is available")
        return self.source

    def get_code(self, fullname):
        # The default SourceFileLoader reads caches even under -B. Compile only
        # the bytes already hashed against the launch pin; never reopen source.
        return self.source_to_code(self.source, self.path)


class _NamedCodecFinder:
    def __init__(self, snapshot):
        self.sources = {}
        for record, (source, data) in snapshot.items():
            package = len(record.parts) > 1 and record.name == "__init__.py"
            parts = record.parts[:-1] if package else (*record.parts[:-1], record.stem)
            if not all(part.isidentifier() for part in parts):
                continue
            name = ".".join(parts)
            if name in self.sources:
                raise ValueError(_CODEC_ORIGIN_ERROR)
            self.sources[name] = str(source), data
        self.roots = {name.partition(".")[0] for name in self.sources}

    def find_spec(self, fullname, path=None, target=None):
        if fullname.partition(".")[0] not in self.roots:
            return None
        if fullname not in self.sources:
            raise ModuleNotFoundError("no verified codec source for module", name=fullname)
        source, data = self.sources[fullname]
        return spec_from_file_location(fullname, source, loader=_VerifiedSourceLoader(fullname, source, data))


def _pin_named_codec(modules, origins):
    snapshot = {}
    if len(modules) != 1 or _codec_origins(modules, snapshot=snapshot) != origins:
        raise ValueError(_CODEC_ORIGIN_ERROR)
    finder = _NamedCodecFinder(snapshot)
    if modules[0] not in finder.sources or any(
        name.partition(".")[0] in finder.roots for name in sys.modules
    ):
        raise ValueError(_CODEC_ORIGIN_ERROR)
    sys.meta_path.insert(0, finder)


def _admitted_declaration(source):
    # Exact private named declaration lives in the already verified source.
    prefix = "# rustflow-private-named-v1: "
    line = source.split("\n", 1)[0].removesuffix("\r")
    if not line.startswith(prefix) or len(line[len(prefix):].encode("utf-8")) > 1024:
        raise ValueError("missing admitted named declaration")
    declaration = _decode(line[len(prefix):].encode("utf-8"))
    if (
        type(declaration) is not dict or declaration.keys() != {"producer", "slots"}
        or not _identifier(declaration["producer"]) or type(declaration["slots"]) is not dict
        or len(declaration["slots"]) != 2
    ):
        raise ValueError("invalid admitted named declaration")
    return declaration


def _admitted_outputs(declaration, task, object_io, stages):
    if type(object_io) is not dict or object_io.keys() != {"outputs"}:
        raise ValueError("invalid admitted named object I/O")
    outputs = object_io["outputs"]
    if (
        declaration["producer"] != task
        or type(outputs) is not dict or outputs.keys() != declaration["slots"].keys()
        or len(outputs) != 2 or len(stages.fds) != len(outputs)
    ):
        raise ValueError("invalid admitted named stages")
    identities = set()
    total = 0
    for slot, name in enumerate(sorted(outputs)):
        codec = _local_object.descriptor(declaration["slots"][name], normalized=True)
        value = outputs[name]
        if (
            not _identifier(name) or name == "result" or codec["id"] != "json"
            or type(value) is not dict or value.keys() != {"handle", "identity"}
        ):
            raise ValueError("invalid admitted named slot")
        fd = stages.fds[slot]
        _local_object.handle(value["handle"], codec, slot, fd, output=True)
        stat = os.fstat(fd)
        identity = (str(stat.st_dev), str(stat.st_ino))
        if value["identity"] != list(identity) or identity in identities:
            raise ValueError("wrong admitted named descriptor")
        identities.add(identity)
        total += codec["max_bytes"]
    if total > _local_object.MAX_BYTES:
        raise ValueError("admitted named stages exceed budget")
    return {name: value["handle"] for name, value in outputs.items()}


def _admitted_named_input(declaration, task, binding, stages):
    if (
        type(binding) is not dict
        or binding.keys() != {"producer", "slot", "parameter", "digest", "handle"}
        or binding["producer"] != declaration["producer"] or binding["producer"] == task
        or not _identifier(binding["parameter"]) or not _identifier(binding["slot"])
        or binding["slot"] == "result" or binding["slot"] not in declaration["slots"]
        or len(stages.fds) != 1
    ):
        raise ValueError("invalid admitted named input")
    codec = _local_object.descriptor(declaration["slots"][binding["slot"]], normalized=True)
    if codec["id"] != "json":
        raise ValueError("invalid admitted named input codec")
    handle = binding["handle"]
    fd = stages.fds[0]
    _local_object.handle(handle, codec, 0, fd)
    # The fixture carries only compact scalar returns; a signed i64 takes at
    # most twenty bytes. Hash and decode the same bytes, independent of fd offset.
    if not 0 < handle["size"] <= 20:
        raise ValueError("admitted named input is not a scalar extent")
    raw = os.pread(fd, handle["size"], 0)
    if len(raw) != handle["size"] or binding["digest"] != "sha256:" + hashlib.sha256(raw).hexdigest():
        raise ValueError("admitted named input digest mismatch")
    stages.drop(0)
    value = _local_object.decode(handle, io.BytesIO(raw))
    if not _scalar(value):
        raise ValueError("invalid admitted named input value")
    return {binding["parameter"]: value}


def _admitted_request(message, stages, *, descriptor_mode):
    # Internal import-free subset. Inspect the whole module before exec:
    # no defaults, decorators, annotations, dynamic imports or module effects.
    fields = {"version", "source", "task", "inputs", "admitted"}
    if descriptor_mode:
        fields.add("object_io")
    if message.keys() != fields:
        raise ValueError("invalid admitted request")
    pin = message["admitted"]
    if (
        type(pin) is not dict or pin.keys() != {"source_digest", "module", "qualname", "python"}
        or pin["module"] != "rustflow_captured" or pin["qualname"] != message["task"]
        or not _identifier(pin["qualname"])
        or sys.implementation.name != "cpython"
        or pin["python"] != list(sys.version_info[:2])
        or sys.version_info < (3, 11)
    ):
        raise ValueError("admitted selector or environment mismatch")
    inputs = message["inputs"]
    if type(inputs) is not dict or inputs:
        raise ValueError("admitted scalar entry must have no inputs")
    source = message["source"]
    if type(source) is not str:
        raise ValueError("invalid admitted source")
    source_bytes = source.encode("utf-8")
    if not 0 < len(source_bytes) <= _SOURCE_LIMIT or b"\0" in source_bytes:
        raise ValueError("invalid admitted source")
    if pin["source_digest"] != "sha256:" + hashlib.sha256(source_bytes).hexdigest():
        raise ValueError("admitted source digest mismatch")
    named = declaration = None
    if descriptor_mode:
        declaration = _admitted_declaration(source)
        object_io = message["object_io"]
        if type(object_io) is dict and object_io.keys() == {"named_input"}:
            inputs = _admitted_named_input(declaration, pin["qualname"], object_io["named_input"], stages)
        else:
            named = _admitted_outputs(declaration, pin["qualname"], object_io, stages)
    tree, code = _parse_source(source)
    names = set()
    selected = None
    allowed = (ast.Return, ast.Constant, ast.Name, ast.Load, ast.BinOp,
               ast.Add, ast.Sub, ast.Mult, ast.UnaryOp, ast.UAdd, ast.USub)
    for node in tree.body:
        if (not isinstance(node, ast.FunctionDef) or not _identifier(node.name)
            or node.name in names or node.decorator_list or node.returns
            or node.type_params or node.args.defaults or node.args.kw_defaults
            or node.args.posonlyargs or node.args.vararg or node.args.kwarg
            or node.args.kwonlyargs or any(arg.annotation for arg in node.args.args)
            or len(node.body) != 1 or not isinstance(node.body[0], ast.Return)):
            raise ValueError("unsupported admitted scalar source")
        returned = node.body[0]
        expressions = [returned]
        if declaration is not None and node.name == declaration["producer"]:
            output = returned.value
            if (
                not isinstance(output, ast.Dict)
                or any(not isinstance(key, ast.Constant) or type(key.value) is not str for key in output.keys)
                or sorted(key.value for key in output.keys) != sorted(declaration["slots"])
                or node.args.args
            ):
                raise ValueError("admitted named source does not return the declared slots")
            expressions = output.values
        if any(not isinstance(part, allowed)
               or (isinstance(part, ast.Constant) and not _scalar(part.value))
               for expr in expressions for part in ast.walk(expr)):
            raise ValueError("unsupported admitted source expression")
        names.add(node.name)
        if node.name == pin["qualname"]:
            selected = node
    if (
        selected is None or [arg.arg for arg in selected.args.args] != list(inputs)
        or (declaration is not None and declaration["producer"] not in names)
    ):
        raise ValueError("admitted callable or parameters not found")
    return (
        code, pin["qualname"], inputs, False, False, None, None, False, None,
        None, stages, pin["module"], named,
    )


def _request(raw, stages=None, *, admitted_fixture=False, descriptor_mode=False):
    return _request_message(
        _decode(raw), stages, admitted_fixture=admitted_fixture, descriptor_mode=descriptor_mode,
    )


def _request_message(message, stages, *, admitted_fixture=False, descriptor_mode=False):
    mapped_version = (
        message["version"]
        if (
            not admitted_fixture
            and not descriptor_mode
            and type(message) is dict
            and type(message.get("version")) is int
            and message["version"] in (2, 3)
        )
        else None
    )
    mapped_batch = mapped_version is not None
    if not mapped_batch and not _version_one(message):
        raise ValueError("invalid worker request")
    mapped_slots = None
    if mapped_batch:
        output_field = "materialization_slots" if mapped_version == 3 else "materialization_assets"
        if message.keys() != {"version", "source", "task", "inputs", "artifacts", output_field}:
            raise ValueError("invalid mapped batch request")
        if mapped_version == 3:
            mapped_slots = _mapped_slots(message.pop(output_field))
            message["materialization_assets"] = sorted(set(mapped_slots.values()))
    if stages is None:
        stages = _Stages()
    if stages.fds and "object_io" not in message:
        raise ValueError("unexpected object descriptors")
    if admitted_fixture:
        return _admitted_request(message, stages, descriptor_mode=descriptor_mode)
    if descriptor_mode:
        object_io = message.get("object_io")
        handles = object_io.get("inputs") if type(object_io) is dict else None
        if type(handles) is dict and "keyed-row" in handles:
            from ._local_keyed import worker_request

            return worker_request(message, stages, handles["keyed-row"])
    if "empty_asset" in message:
        if (
            message.keys() != {
                "version", "source", "task", "inputs", "artifacts",
                "materialization_assets", "empty_asset",
            }
            or message["artifacts"] is not True
            or type(message["inputs"]) is not dict
            or message["inputs"]
        ):
            raise ValueError("invalid mixed worker request")
        code, tasks = _plan(message["source"])
        _reject_objects(tasks.values())
        _reject_deadlines(tasks.values())
        empty_asset = message["empty_asset"]
        producer = _mixed_producer(_task_entries(tasks), empty_asset)
        if (
            message["task"] != producer["name"]
            or message["materialization_assets"] != producer["assets"]
        ):
            raise ValueError("mixed worker request does not match local plan")
        return (
            code, producer["name"], {}, False, True, producer["assets"], None, False, empty_asset
        )
    if "completed_empty" in message:
        if (
            message.keys() != {"version", "source", "task", "inputs", "completed_empty"}
            or message["completed_empty"] is not True
            or type(message["inputs"]) is not dict
            or message["inputs"]
        ):
            raise ValueError("invalid completed-empty worker request")
        code, tasks = _plan(message["source"])
        _reject_objects(tasks.values())
        _reject_deadlines(tasks.values())
        producer = _completed_empty_producer(_task_entries(tasks))
        if message["task"] != producer["name"]:
            raise ValueError("completed-empty worker request does not match local plan")
        return code, producer["name"], {}, False, False, None, None, True
    bound = message.pop("bound", None)
    recorded = message.pop("recorded_assets", None)
    artifacts = message.pop("artifacts", False)
    object_io = message.pop("object_io", _NO_OBJECT_IO)
    checkpoint = message.pop("object_checkpoint", _NO_CHECKPOINT)
    singular = "requested_asset" in message
    pair = "requested_assets" in message
    if singular and pair:
        raise ValueError("invalid selected worker request")
    requested_asset = message.pop("requested_asset", None)
    requested_assets = message.pop("requested_assets", None)
    materialization_assets = None
    if "materialization_assets" in message:
        materialization_assets = message.pop("materialization_assets")
        if (
            singular
            or pair
            or artifacts is not True
            or type(materialization_assets) is not list
            or not 2 <= len(materialization_assets) <= _MATERIALIZATION_ASSET_LIMIT
        ):
            raise ValueError("invalid worker materialization request")
    if type(artifacts) is not bool or message.keys() != {
        "version",
        "source",
        "task",
        "inputs",
    }:
        raise ValueError("invalid worker request")
    name = message["task"]
    inputs = message["inputs"]
    if not _identifier(name) or type(inputs) is not dict:
        raise ValueError("invalid worker task or inputs")
    if mapped_batch:
        if (
            materialization_assets is None
            or len(materialization_assets) != 2
            or len(inputs) < 2
            or not all(map(_scalar, inputs.values()))
            or object_io is not _NO_OBJECT_IO
            or checkpoint is not _NO_CHECKPOINT
        ):
            raise ValueError("invalid mapped batch request")
    elif materialization_assets is not None and (
        len(inputs) > 2 or (len(inputs) == 2 and not all(map(_scalar, inputs.values())))
    ):
        raise ValueError("invalid worker materialization request")
    # Inline input bytes have their own limit, independent of the output batch.
    inputs = {key: _input_value(value, artifacts) for key, value in inputs.items()}
    parameter = "requested_assets" if pair else "requested_asset" if singular else None
    # Requirements and groups were enforced when this attempt was admitted
    # (claim guards 5 and 6); the body ignores them.
    code, tasks = _plan(
        message["source"], subset_parameter=parameter,
        allow_deferral=object_io is not _NO_OBJECT_IO,
        allow_semantic_yield=not mapped_batch and parameter is None and object_io is _NO_OBJECT_IO,
        eligibility_out={},
    )
    collect_yields = False
    if any("semantic_yield" in options for options in tasks.values()):
        producer = _semantic_yield_producer(_task_entries(tasks))
        if name == producer["name"]:
            if not artifacts or inputs or materialization_assets != producer["assets"]:
                raise ValueError("semantic yield requires exact admitted batch slots")
            collect_yields = True
        elif artifacts or materialization_assets is not None:
            raise ValueError("semantic yield followers require plain scalar requests")
    if recorded is not None or any("record_assets" in options for options in tasks.values()):
        recorded = _recorded_request(recorded, tasks, name, parameter, materialization_assets)
    if _has_objects(tasks.values()):
        if artifacts or parameter is not None or materialization_assets is not None:
            raise ValueError("invalid route for object worker request")
        staging = _object_staging(object_io, inputs, name, tasks, stages)
        if ("deferral" in tasks[name]) != (checkpoint is not _NO_CHECKPOINT):
            raise ValueError("object checkpoint phase does not match local plan")
        if checkpoint is not _NO_CHECKPOINT:
            staging["checkpoint"] = None if checkpoint == "first" else checkpoint_bytes(checkpoint)
        retry_enabled = "retry" in tasks[name]
        return code, name, inputs, retry_enabled, False, recorded, None, False, None, staging, stages
    if object_io is not _NO_OBJECT_IO or checkpoint is not _NO_CHECKPOINT:
        raise ValueError("object worker request needs an object plan")
    if artifacts:
        _reject_deadlines(tasks.values())
        _reject_all_done(tasks.values())
        _reject_extended_retry(tasks.values())
    if parameter is not None:
        entries = _task_entries(tasks)
        producer = (
            _subset_pair_producer(entries, requested_assets)
            if pair
            else _subset_producer(entries, requested_asset)
        )
        if not artifacts or inputs or name != producer["name"]:
            raise ValueError("invalid selected worker request")
        if pair:
            # Keep the original selected keys for batch validation even if the
            # producer mutates the list it receives.
            inputs = {"requested_assets": requested_assets.copy()}
            return code, name, inputs, False, artifacts, requested_assets
        return code, name, inputs, False, artifacts, None, requested_asset
    _reject_subsettable(tasks.values())
    options = tasks.get(name)
    # Control edges are validated in the plan, not passed as function arguments.
    if options is None or inputs.keys() != options["inputs"].keys():
        raise ValueError("worker request does not match local plan")
    inputs = inputs | bound_views(bound, options)
    # The plan's declared keys are already validated, unique and sorted.
    if (
        materialization_assets is not None
        and (
            materialization_assets != options.get("assets")
            # Only a standalone batch pins the one fixed staging retry; the
            # runner, not the child, classifies its CAS install errors.
            or ("retry" in options and (
                len(tasks) != 1 or inputs or options.get("after")
                or options["retry"].keys() != {"delay_ms"}
            ))
            or (inputs and options.get("after"))
        )
    ):
        raise ValueError("worker materialization request does not match local plan")
    if not mapped_batch and materialization_assets is not None and len(inputs) == 2:
        # A two-input batch requires the exact static materialization graph.
        # A scalar-compatible frame alone does not prove distinct ordinary roots.
        _materialization_graph(_task_entries(tasks))
    if collect_yields:
        materialization_assets = _YieldSlots(materialization_assets)
    if mapped_slots is not None:
        materialization_assets = _MappedSlots(mapped_slots)
    if recorded is not None:
        materialization_assets = recorded
    return code, name, inputs, "retry" in options, artifacts, materialization_assets


def bound_views(bound, options):
    """The ``AssetView`` of each bound parameter (structural columns).

    ``bound`` is the request's ``{parameter: {"key", "roles"}}`` from the
    stored plan revision; it must name exactly the task's bound parameters
    and their assets.
    """
    declared = options.get("bind", {})
    if bound is None:
        bound = {}
    if type(bound) is not dict or bound.keys() != declared.keys():
        raise ValueError("bound assets do not match local plan")
    views = {}
    for parameter, view in bound.items():
        if (
            type(view) is not dict or view.keys() != {"key", "roles"}
            or view["key"] != declared[parameter]["asset"] or type(view["roles"]) is not dict
        ):
            raise ValueError("bound assets do not match local plan")
        views[parameter] = _structure.AssetView(view["key"], view["roles"])
    return views


class _Recorded(tuple):
    """A validated ``record_assets`` request: (declared keys, subset, check names)."""


def _recorded_request(recorded, tasks, name, parameter, materialization_assets):
    """Match a recorded-asset request with the exact plan declaration.

    A task declaring ``record_assets`` is only ever run with its request, and a
    request never names any other task.
    """
    options = tasks.get(name)
    if options is None or ("record_assets" in options) != (recorded is not None):
        raise ValueError("recorded-asset request does not match local plan")
    if recorded is None:
        return None
    if (
        type(recorded) is not dict
        or recorded.keys() != {"assets", "subset", "checks"}
        or parameter is not None
        or materialization_assets is not None
        or recorded["assets"] != options["assets"]
        or recorded["subset"] is not ("subsettable" in options)
        or recorded["checks"] != sorted(options.get("checks", {}))
    ):
        raise ValueError("recorded-asset request does not match local plan")
    checks = {check: spec["asset"] for check, spec in options.get("checks", {}).items()}
    return _Recorded((tuple(options["assets"]), recorded["subset"], checks))


_VERDICTS = {True: "pass", False: "fail", "error": "error"}


def _recorded_reply(value, recorded):
    assets, subset, checks = recorded
    if type(value) is AssetResult:
        outputs, verdicts = value.outputs, value.checks
    else:
        outputs, verdicts = value, {}
    if type(outputs) is bytes and len(assets) == 1:
        outputs = {assets[0]: outputs}
    if type(outputs) is not dict or type(verdicts) is not dict:
        return {"version": 1, "status": "failed"}
    # Validate and serialize the same entries even if task code retains them.
    outputs, verdicts = outputs.copy(), verdicts.copy()
    if (
        not outputs
        or any(type(key) is not str or type(data) is not bytes for key, data in outputs.items())
        or not outputs.keys() <= set(assets)
        or (not subset and outputs.keys() != set(assets))
        or sum(map(len, outputs.values())) > _ARTIFACT_LIMIT
        or any(
            type(check) is not str or check not in checks or checks[check] not in outputs
            or (type(verdict) is not bool and verdict != "error")
            for check, verdict in verdicts.items()
        )
    ):
        return {"version": 1, "status": "failed"}
    reply = {
        "version": 1,
        "status": "succeeded",
        "recorded": {key: {"bytes_hex": outputs[key].hex()} for key in sorted(outputs)},
    }
    if verdicts:
        reply["checks"] = {check: _VERDICTS[verdicts[check]] for check in sorted(verdicts)}
    return reply


_MAX_MAPPED_DAYS = 31


def _mapped_slots(slots):
    # Two or more civil days of one asset (at most a month) and one whole asset.
    if (
        type(slots) is not dict
        or not 3 <= len(slots) <= _MAX_MAPPED_DAYS + 1
        or "whole-asset" not in slots
    ):
        raise ValueError("invalid mapped slots")
    days = []
    for key, asset in slots.items():
        if type(asset) is not str:
            raise ValueError("invalid mapped slot asset")
        if key == "whole-asset":
            continue
        prefix, _, day = key.partition(":")
        if prefix != "civil-day" or not 1 <= len(day) <= 20 or str(int(day)) != day:
            raise ValueError("invalid mapped slot day")
        days.append(asset)
    if len(set(days)) != 1 or days[0] == slots["whole-asset"]:
        raise ValueError("invalid mapped slot assets")
    return slots


class _MappedSlots(tuple):
    """The exact plan-local slot keys, not a set of asset names."""


class _YieldSlots(tuple):
    """The worker's validated semantic mode and exact required slots, not a wire field."""


def _collect_yields(generator, slots):
    if type(generator) is not types.GeneratorType:
        raise ValueError("semantic yield task must produce a synchronous generator")
    outputs = {}
    total = 0
    for record in generator:
        if type(record) is not tuple or len(record) != 2:
            raise ValueError("invalid semantic yield record")
        key, data = record
        if type(key) is not str or type(data) is not bytes or key not in slots or key in outputs:
            raise ValueError("invalid or duplicate semantic yield slot")
        total += len(data)
        if total > _ARTIFACT_LIMIT:
            raise ValueError("semantic yield byte budget exceeded")
        outputs[key] = data
    if len(outputs) != len(slots):
        raise ValueError("missing required semantic yield slots")
    return outputs


class _FixtureDefer:
    """Private cooperative return, recognized only on an opted-in first segment."""

    def __init__(self, delay_ms, checkpoint):
        self.delay_ms = delay_ms
        self.checkpoint = checkpoint

    def reply(self):
        if (
            type(self.delay_ms) is not int
            or not 1 <= self.delay_ms <= 60_000
            or type(self.checkpoint) is not bytes
            or not 1 <= len(self.checkpoint) <= _DEFERRAL_FIXTURE_BYTES
        ):
            # An invalid cooperative end is not an ordinary failure or retry.
            raise SystemExit(2)
        return {
            "version": 1,
            "status": "deferred",
            "delay_ms": self.delay_ms,
            "checkpoint_hex": self.checkpoint.hex(),
        }


def _deferral_request(raw, stages):
    message = _decode(raw)
    if not _version_one(message):
        raise ValueError("invalid deferral fixture")
    segment = message.get("segment")
    keys = {"version", "segment", "request"}
    if segment == "first" and message.keys() == keys:
        checkpoint = None
    elif segment == "continuation" and message.keys() == keys | {"checkpoint_hex"}:
        text = message["checkpoint_hex"]
        if (
            type(text) is not str
            or not 2 <= len(text) <= 2 * _DEFERRAL_FIXTURE_BYTES
            or any(char not in _HEX_DIGITS for char in text)
        ):
            raise ValueError("invalid checkpoint encoding")
        checkpoint = bytes.fromhex(text)
    else:
        raise ValueError("invalid deferral segment")
    request = message["request"]
    if (
        not _version_one(request)
        or request.keys() != {"version", "source", "task", "inputs"}
        or request["inputs"] != {}
    ):
        raise ValueError("expected a scalar root fixture request")
    args = _request_message(request, stages)
    return args, (checkpoint,)


def checkpoint_bytes(text):
    if (
        type(text) is not str
        or not 2 <= len(text) <= 2 * CHECKPOINT_LIMIT
        or any(char not in _HEX_DIGITS for char in text)
    ):
        raise ValueError("invalid continuation checkpoint")
    return bytes.fromhex(text)


def cooperative_reply(value, *, first):
    if type(value) is not _Defer:
        return None
    if (
        not first
        or type(value.delay_ms) is not int
        or not 1 <= value.delay_ms <= 60_000
        or type(value.checkpoint) is not bytes
        or not 1 <= len(value.checkpoint) <= CHECKPOINT_LIMIT
    ):
        # Invalid cooperative ends are not known failures or retries.
        raise SystemExit(2)
    return {
        "version": 1, "status": "deferred", "delay_ms": value.delay_ms,
        "checkpoint_hex": value.checkpoint.hex(),
    }


class _ResourceError(Exception):
    """Setup or cleanup failed; keep the provider exception out of reports."""

    def __init__(self, stage):
        self.stage = stage


def _enter_resource(stack, factory, dependencies):
    try:
        manager = factory(**dependencies)
        exit_manager = type(manager).__exit__
        value = type(manager).__enter__(manager)
    except Exception:
        raise _ResourceError("resource_setup") from None

    def close(*exception):
        try:
            # A provider may observe a task failure, but cannot suppress it.
            exit_manager(manager, *exception)
        except Exception:
            if exception[1] is not None and not isinstance(exception[1], Exception):
                return  # Preserve interruption as an ambiguous attempt.
            active = exception[1]
            if isinstance(active, _ResourceError) and active.stage != "resource_cleanup":
                raise _ResourceError("resource_setup_and_cleanup") from None
            raise _ResourceError("resource_cleanup") from None

    stack.push(close)
    return value


@contextmanager
def _bind_resources(function, inputs):
    bindings = getattr(function, "__rustflow_resources__", {})
    if not bindings:
        yield inputs
        return

    values = {}
    with ExitStack() as stack:
        def load(name):
            if name not in values:
                factory = function.__globals__[name]
                dependencies = {
                    key: load(key)
                    for key, parameter in sorted(signature(factory).parameters.items())
                    if parameter.default is Parameter.empty
                }
                values[name] = _enter_resource(stack, factory, dependencies)
            return values[name]

        yield inputs | {parameter: load(factory) for parameter, factory in sorted(bindings.items())}


def _execute(
    code,
    name,
    inputs,
    retry_enabled,
    artifacts,
    materialization_assets=None,
    requested_asset=None,
    completed_empty=False,
    empty_asset=None,
    object_io=None,
    stages=None,
    admitted_module=None,
    admitted_outputs=None,
    *,
    deferral=None,
    cooperative_return=None,
):
    if object_io is not None:
        try:
            decoded = {}
            for parameter, staged in sorted(object_io["inputs"].items()):
                slot = staged["slot"]
                try:
                    try:
                        file = stages.open(slot)
                    except OSError as exc:
                        raise _local_object.InputReadError from exc
                    decoded[parameter] = _local_object.decode(staged, file)
                finally:
                    stages.drop(slot)
        except _local_object.InputReadError:
            return {"version": 1, "status": "object_failed", "stage": "input_read"}
        except Exception:
            return {"version": 1, "status": "object_failed", "stage": "decode"}
        inputs = inputs | decoded
        if "checkpoint" in object_io:
            inputs["checkpoint"] = object_io["checkpoint"]
    namespace = {"__name__": admitted_module or "_flow_local_source"}
    if admitted_module is not None:
        namespace["__builtins__"] = {}
    if deferral is not None:
        (checkpoint,) = deferral
        namespace["_fixture_checkpoint"] = checkpoint
        if checkpoint is None:
            namespace["_fixture_defer"] = _FixtureDefer
    # Module initialization and import errors are not task classifications.
    exec(code, namespace)
    function = namespace[name]
    if admitted_module is not None and (
        type(function) is not types.FunctionType or function.__module__ != admitted_module
        or function.__qualname__ != name or function.__code__.co_filename != "<local source>"
    ):
        raise ValueError("admitted callable mismatch")
    if requested_asset is not None:
        value = function(requested_asset=requested_asset)
        if type(value) is bytes and len(value) <= _ARTIFACT_LIMIT:
            return {
                "version": 1,
                "status": "succeeded",
                "value": {"bytes_hex": value.hex()},
            }
        return {"version": 1, "status": "failed"}
    try:
        with _bind_resources(function, inputs) as arguments:
            value = function(**arguments)
            if type(materialization_assets) is _YieldSlots:
                # Nothing leaves the worker until normal exhaustion. Exact slot
                # membership and uniqueness bound the record count as we iterate.
                value = _collect_yields(value, materialization_assets)
    except _ResourceError as exc:
        return {"version": 1, "status": "resource_failed", "stage": exc.stage}
    except RetryTask as exc:
        if materialization_assets is None and retry_enabled and type(exc) is RetryTask:
            _REPORTED_FAILURE[0] = exc
            return {"version": 1, "status": "retryable"}
        raise
    if deferral is not None and type(value) is _FixtureDefer:
        if checkpoint is not None:
            raise SystemExit(2)
        return value.reply()
    if cooperative_return is not None:
        reply = cooperative_return(value)
        if reply is not None:
            return reply
    if object_io is not None and "checkpoint" in object_io:
        reply = cooperative_reply(value, first=object_io["checkpoint"] is None)
        if reply is not None:
            return reply
    if type(materialization_assets) is _Recorded:
        return _recorded_reply(value, materialization_assets)
    named_outputs = admitted_outputs if admitted_outputs is not None else (object_io or {}).get("outputs")
    if named_outputs is not None:
        if type(value) is not dict or value.keys() != named_outputs.keys():
            return {"version": 1, "status": "failed"}
        sizes = {}
        for name, staged in sorted(named_outputs.items()):
            slot = staged["slot"]
            try:
                result = _local_object.encode(staged, stages.open(slot, output=True), value[name])
            except OSError:
                result = "output_write"
            finally:
                stages.drop(slot)
            if type(result) is str:
                return {"version": 1, "status": "object_failed", "stage": result}
            sizes[name] = result
        if admitted_outputs is not None:
            return {"version": 1, "status": "object", "size": sizes}
        return {"version": 1, "status": "named_objects", "sizes": sizes}
    if object_io is not None and "output" in object_io:
        staged = object_io["output"]
        slot = staged["slot"]
        try:
            result = _local_object.encode(staged, stages.open(slot, output=True), value)
        except OSError:
            result = "output_write"
        finally:
            stages.drop(slot)
        if type(result) is str:
            return {"version": 1, "status": "object_failed", "stage": result}
        return {"version": 1, "status": "object", "size": result}
    if completed_empty:
        status = "completed_empty" if value is COMPLETED_EMPTY else "failed"
        return {"version": 1, "status": status}
    if empty_asset is not None:
        if type(value) is not dict or len(value) != 2:
            return {"version": 1, "status": "failed"}
        # Validate and serialize the same entries even if task code retains the dict.
        value = value.copy()
        if (
            len(value) != 2
            or any(type(key) is not str for key in value)
            or value.keys() != set(materialization_assets)
            or value[empty_asset] is not COMPLETED_EMPTY
        ):
            return {"version": 1, "status": "failed"}
        byte_key = next(key for key in materialization_assets if key != empty_asset)
        data = value[byte_key]
        if type(data) is not bytes or len(data) > _ARTIFACT_LIMIT:
            return {"version": 1, "status": "failed"}
        return {
            "version": 1,
            "status": "mixed",
            "asset": byte_key,
            "empty_asset": empty_asset,
            "value": {"bytes_hex": data.hex()},
        }
    if materialization_assets is not None:
        if type(value) is not dict or len(value) != len(materialization_assets):
            return {"version": 1, "status": "failed"}
        # Validate and serialize the same entries even if task code retains the dict.
        value = value.copy()
        if (
            any(type(key) is not str or type(data) is not bytes for key, data in value.items())
            or value.keys() != set(materialization_assets)
            or sum(map(len, value.values())) > _ARTIFACT_LIMIT
        ):
            return {"version": 1, "status": "failed"}
        by_slot = type(materialization_assets) is _MappedSlots
        return {
            "version": 3 if by_slot else 1,
            "status": "succeeded",
            ("slots" if by_slot else "outputs"): {
                key: {"bytes_hex": value[key].hex()} for key in materialization_assets
            },
        }
    if _scalar(value):
        return {"version": 1, "status": "succeeded", "value": value}
    if artifacts and type(value) is bytes and len(value) <= _ARTIFACT_LIMIT:
        return {"version": 1, "status": "succeeded", "value": {"bytes_hex": value.hex()}}
    return {"version": 1, "status": "failed"}


# Bounds the optional report line: the native reply limit is 6 KiB in total.
_REPLY_LIMIT = 6144
_REPORT_MESSAGE_CHARS = 2048
_REPORTED_FAILURE = [None]
# Set by a worker module whose reply carries more than its outcome: called
# with the reply, whatever its status, and returns the reply to send.
_REPLY_HOOK = [None]


def _usage():
    try:
        own = resource.getrusage(resource.RUSAGE_SELF)
        children = resource.getrusage(resource.RUSAGE_CHILDREN)
    except Exception:
        return None
    cpu = own.ru_utime + own.ru_stime + children.ru_utime + children.ru_stime
    # Linux reports ru_maxrss in KiB.
    return cpu, max(own.ru_maxrss, children.ru_maxrss) * 1024


def _failure(exc, response):
    if exc is None and response.get("status") == "failed":
        return {"type": "flow.InvalidResult", "message": "the task result is not a supported local value"}
    if exc is None:
        return None
    kind = type(exc)
    name = kind.__qualname__ if kind.__module__ == "builtins" else f"{kind.__module__}.{kind.__qualname__}"
    try:
        message = str(exc)
    except Exception:
        message = ""
    # Native redaction bounds, masks and normalizes the text; no traceback.
    return {"type": name, "message": message[:_REPORT_MESSAGE_CHARS] or name}


def _report_line(data, started_ms, before, exc, response):
    # Worker-clock instants and own process usage for this attempt body.
    finished_ms = time.time_ns() // 1_000_000
    report = {"started_at_ms": started_ms, "finished_at_ms": max(finished_ms, started_ms)}
    after = _usage()
    if before is not None and after is not None:
        report["cpu_ms"] = max(0, round((after[0] - before[0]) * 1000))
        report["peak_rss_bytes"] = after[1]
    failure = _failure(exc, response) if type(response) is dict else None
    for candidate in ([failure] if failure else []) + [None]:
        if candidate is None:
            report.pop("error", None)
        else:
            report["error"] = candidate
        try:
            line = b"\n" + _encode(report)
        except Exception:
            return b""
        if len(data) + len(line) <= _REPLY_LIMIT:
            return line
    return b""


def main(*, private_decoder=None, report=False):
    # The native runner opts in; task code never sees the request.
    report_requested = os.environ.pop("FLOW_LOCAL_WORKER_REPORT", None) == "1"
    _trace("py_ready")
    stages = _Stages()
    try:
        # os.dup is close-on-exec; application output and its subprocesses see
        # /dev/null as stdout and stderr, not the protocol pipe.
        reply_fd = os.dup(1)
        os.register_at_fork(after_in_child=lambda: os.close(reply_fd))
        owner = os.getpid()
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), 1)
            os.dup2(sink.fileno(), 2)
        args = sys.argv[1:]
        descriptor_mode = args in ([_STAGE_ARG], [_STAGE_ARG, _ADMITTED_FIXTURE_ARG])
        admitted_fixture = args in ([_ADMITTED_FIXTURE_ARG], [_STAGE_ARG, _ADMITTED_FIXTURE_ARG])
        deferral_fixture = args == [_DEFERRAL_FIXTURE_ARG]
        if private_decoder is not None and args:
            raise ValueError("invalid private worker arguments")
        if descriptor_mode:
            with socket.socket(fileno=0) as endpoint:
                raw = stages.read(endpoint)
        elif not args or admitted_fixture or deferral_fixture:
            raw = sys.stdin.buffer.read(_FRAME_LIMIT + 1)
        else:
            raise ValueError("invalid worker argument")
        null = os.open(os.devnull, os.O_RDONLY)
        if null == 0:
            # The socket context closed fd 0; open reused it.
            os.set_inheritable(0, True)
        else:
            try:
                os.dup2(null, 0)
            finally:
                os.close(null)
        if private_decoder is not None:
            run = private_decoder(raw)
            _trace("py_request")
        elif deferral_fixture:
            request, deferral = _deferral_request(raw, stages)
        else:
            request = _request(
                raw, stages, admitted_fixture=admitted_fixture, descriptor_mode=descriptor_mode,
            )
            deferral = None
        if private_decoder is None:
            def run():
                return _execute(*request, deferral=deferral)
    except BaseException:
        # No user code ran. An invalid/missing protocol response is not a task
        # outcome; the native side decides how to record an ambiguous attempt.
        stages.close()
        os._exit(2)

    # The plain worker module and the engine worker (`report`) split a report
    # line from their reply.
    reporting = report_requested and (report if private_decoder is not None else (
        not admitted_fixture and not deferral_fixture
    ))
    started_ms = time.time_ns() // 1_000_000
    before = _usage()
    failure = None
    try:
        try:
            response = run()
        finally:
            stages.close()
        failure = _REPORTED_FAILURE[0]
    except Exception as exc:
        failure = exc
        response = {"version": 1, "status": "failed"}
    except BaseException:
        # Process cancellation/system exit is not an ordinary task exception.
        os._exit(2)
    try:
        if os.getpid() != owner:
            os._exit(2)
        if _REPLY_HOOK[0] is not None:
            response = _REPLY_HOOK[0](response)
        data = _encode(response)
        if reporting:
            try:
                data += _report_line(data, started_ms, before, failure, response)
            except Exception:
                pass
        _trace("py_reply")
        if os.write(reply_fd, data) != len(data):
            os._exit(2)
    except BaseException:
        os._exit(2)
    # The reply is the only output. Do not run process or task atexit hooks.
    os._exit(0)


if __name__ == "__main__":
    main()
