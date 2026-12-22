"""Task bodies for the execution engine's worker (one request, one reply).

The worker names the task's code instead of shipping its source:

- ``{"kind": "bundle", "path": DIR, "module": NAME}``: the worker wrote the
  plan's source bundle, checked against its digest, into ``DIR`` once per
  worker process. ``DIR`` goes first on ``sys.path`` and ``NAME`` is
  imported with ``importlib``, so Python's own bytecode cache in ``DIR``
  serves every later attempt of the same definition.
- ``{"kind": "installed", "module": NAME, "sha256": DIGEST}``: ``NAME`` is
  importable in this interpreter's environment. Its source file must still
  have the digest recorded when the plan was submitted; otherwise the reply
  is ``"unavailable"`` and the body does not start.

Each attempt is a fresh interpreter: the module's top level runs once per
attempt, before the body. A failure while importing the module is a task
failure, as an exception in the body is. The rest of the request is the
version 1 scalar request: ``"task"``, ``"inputs"``, ``"retry"`` (whether
``RetryTask`` asks for a retry) and, for a task that declares a checkpoint,
``"checkpoint": true`` with the committed ``"checkpoint_hex"`` of a re-entry.
A task that runs another name's function (one function backs several
tasks) adds ``"function"``, the name of the module-level function to call.
A task with bound parameters (structural columns) also receives
``"bound": {parameter: {"key": ASSET, "roles": {role: [column, ...]}}}``
from the stored plan revision; each parameter receives a frozen
``AssetView``.
The reply is the scalar reply, or ``"deferred"`` with the checkpoint as hex,
followed by the optional report line.
"""

import hashlib
import importlib
import importlib.util
import sys
import types

from . import _structure
from ._local_worker import _HEX_DIGITS, _REPORTED_FAILURE, main
from .local import RetryTask, _Defer, _decode, _identifier, _scalar, _version_one

# Hex in both directions stays far inside the 64 MiB frame. The engine
# stores a small checkpoint inline and a larger one in the artifact store.
CHECKPOINT_BYTES = 1 << 20
# The engine's own default bound; a deployment may refuse less.
MAX_DELAY_MS = 30 * 24 * 60 * 60 * 1000


def _checkpoint(text):
    if (
        type(text) is not str
        or len(text) % 2
        or len(text) > 2 * CHECKPOINT_BYTES
        or any(char not in _HEX_DIGITS for char in text)
    ):
        raise ValueError("invalid checkpoint")
    return bytes.fromhex(text)


def _module_name(name):
    return type(name) is str and all(map(_identifier, name.split(".")))


def _code(code):
    """Validate the code reference; nothing is imported yet."""
    if type(code) is not dict or not _module_name(code.get("module")):
        raise ValueError("invalid code reference")
    if code.get("kind") == "bundle" and code.keys() == {"kind", "path", "module"}:
        if type(code["path"]) is not str or not code["path"].startswith("/"):
            raise ValueError("invalid bundle path")
    elif code.get("kind") == "installed" and code.keys() == {"kind", "module", "sha256"}:
        digest = code["sha256"]
        if type(digest) is not str or len(digest) != 64 or not set(digest) <= _HEX_DIGITS:
            raise ValueError("invalid installed module digest")
    else:
        raise ValueError("invalid code reference")
    return code


def _available(code):
    """Whether the referenced code is the code the plan was submitted with.

    Runs no project code for a bundle or a top-level installed module (a
    dotted name imports its parent packages to find the module).
    """
    if code["kind"] == "bundle":
        sys.path.insert(0, code["path"])
        return True
    try:
        spec = importlib.util.find_spec(code["module"])
        origin = spec.origin if spec is not None and spec.has_location else None
        if not origin:
            return False
        with open(origin, "rb") as source:
            return hashlib.sha256(source.read()).hexdigest() == code["sha256"]
    except (ImportError, OSError, ValueError):
        return False


def _bound(bound):
    """The ``AssetView`` of each bound parameter, as the plan states it."""
    if type(bound) is not dict or not bound or not all(map(_identifier, bound)):
        raise ValueError("invalid bound assets")
    views = {}
    for parameter, view in bound.items():
        if (
            type(view) is not dict or view.keys() != {"key", "roles"}
            or not _structure.valid_key(view["key"]) or type(view["roles"]) is not dict
        ):
            raise ValueError("invalid bound assets")
        views[parameter] = _structure.AssetView(view["key"], view["roles"])
    return views


def _task(module, name):
    function = getattr(module, name, None)
    if (
        type(function) is not types.FunctionType
        or function.__module__ != module.__name__
        or function.__qualname__ != name
    ):
        raise LookupError(f"module {module.__name__} defines no task {name}")
    return function


def _decode_request(raw):
    message = _decode(raw)
    keys = {"version", "code", "task", "inputs", "retry"}
    optional = {"checkpoint", "checkpoint_hex", "bound", "function"}
    if not _version_one(message) or not keys <= message.keys() <= keys | optional:
        raise ValueError("invalid engine worker request")
    code = _code(message["code"])
    name = message["task"]
    function_name = message.get("function", name)
    inputs = message["inputs"]
    retry = message["retry"]
    resumable = message.get("checkpoint", False)
    if (
        not _identifier(name)
        or not _identifier(function_name)
        or ("function" in message and function_name == name)
        or type(inputs) is not dict
        or not all(map(_identifier, inputs))
        or not all(map(_scalar, inputs.values()))
        or type(retry) is not bool
        or type(resumable) is not bool
        or ("checkpoint_hex" in message and not resumable)
    ):
        raise ValueError("invalid engine worker task or inputs")
    if "bound" in message:
        views = _bound(message["bound"])
        if not views.keys().isdisjoint(inputs) or (resumable and "checkpoint" in views):
            raise ValueError("a bound parameter is also an input")
        inputs |= views
    if resumable:
        if "checkpoint" in inputs:
            raise ValueError("checkpoint is not an input")
        inputs["checkpoint"] = (
            _checkpoint(message["checkpoint_hex"]) if "checkpoint_hex" in message else None
        )

    def run():
        if not _available(code):
            return {"version": 1, "status": "unavailable"}
        # Module initialization and import errors are task failures.
        function = _task(importlib.import_module(code["module"]), function_name)
        try:
            value = function(**inputs)
        except RetryTask as exc:
            if retry and type(exc) is RetryTask:
                _REPORTED_FAILURE[0] = exc
                return {"version": 1, "status": "retryable"}
            raise
        if type(value) is _Defer:
            if (
                not resumable
                or type(value.delay_ms) is not int
                or not 1 <= value.delay_ms <= MAX_DELAY_MS
                or type(value.checkpoint) is not bytes
                or len(value.checkpoint) > CHECKPOINT_BYTES
            ):
                # An invalid cooperative end is not a known failure or a retry.
                raise SystemExit(2)
            return {
                "version": 1, "status": "deferred", "delay_ms": value.delay_ms,
                "checkpoint_hex": value.checkpoint.hex(),
            }
        if _scalar(value):
            return {"version": 1, "status": "succeeded", "value": value}
        return {"version": 1, "status": "failed"}

    return run


if __name__ == "__main__":
    main(private_decoder=_decode_request, report=True)
