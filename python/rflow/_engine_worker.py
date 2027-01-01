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
attempt, before the body. The task module's ``@task`` options are executed
as planned: a bare task name in ``inputs`` or ``after`` is that task's name,
so a forward reference to a task defined further down the module imports
(``_DeclarationLoader``). A failure while importing the module is a task
failure, as an exception in the body is. Values travel as files of the
attempt's private directory ``"dir"``, encoded by their codec
(``rflow._values``): ``"inputs"`` maps each data parameter to
``{"file": "in-N", "codec": DESCRIPTOR}`` (or ``null``, an optional input
whose producer did not succeed) and ``"outputs"`` each output slot to
``{"file": "out-N", "codec": DESCRIPTOR}``, which the child creates. A task
with the one slot ``return`` returns its value; a task with named slots
returns a dict with exactly those keys. ``"trusted"`` is the run's trust
policy: without it a pickle or custom codec is refused (``"untrusted"``).
``"retry"`` says whether ``RetryTask`` asks for a retry, and ``"retry_on"``
lists the exception types the task's ``retry`` names (``_retry_listed``),
which the body's raising also reports ``"retryable"``; for a task that
declares a checkpoint,
``"checkpoint": true`` with the committed ``"checkpoint_hex"`` of a re-entry.
A task that runs another name's function (one function backs several
tasks) adds ``"function"``, the name of the module-level function to call.
A task with bound parameters (structural columns) also receives
``"bound": {parameter: {"key": ASSET, "roles": {role: [column, ...]}}}``
from the stored plan revision; each parameter receives a frozen
``AssetView``.
A run with a context (why it started: an automation's request, or a
manual run's ``--param`` values) adds ``"run"``, the context document. Every
request from the engine carries ``"identity"``: ``{"run": RUN, "flow": FLOW
| null, "task": TASK, "attempt": EPOCH}``. ``rflow.local.run_context()``
returns both as one ``RunContext`` during every attempt (its document
``{}`` without ``"run"``).
A task that declares assets receives ``"assets": {slot: ASSET}``, one slot
per asset key it records in this run, and ``"checks": [NAME, ...]`` when it
declares checks. It returns an ``AssetResult``, a dict whose keys are
exactly those asset keys, or (one key) the asset's value itself; each value
is encoded by the slot's codec, and ``EMPTY`` (or ``COMPLETED_EMPTY``)
reports the asset empty. A subsettable task's slots are listed in
``"optional": [SLOT, ...]``: it returns any nonempty subset of its keys. A
generator body (``semantic_yield``) yields ``(ASSET, value)`` pairs instead,
each key at most once, and they are recorded only if it returns normally.
A body with a ``requested_assets`` parameter receives the sorted keys of
``"assets"``, and one with ``requested_asset`` the one key (``rflow
materialize --asset``). A succeeded reply carries the reported
verdicts as ``"checks": {NAME: "pass" | "fail" | "error"}``.
Partitions: a slot holding a partitioned asset is keyed, and
``"slices": {slot: {"asset", "domain", "reported", "keys": [KEY, ...],
"windows": [[START_S, END_S] | null, ...]}}`` names the partitions the
attempt produces (``rflow.local.partition_keys``); ``"check_assets": {NAME:
ASSET}`` names each check's asset. A partitioned asset's value is a dict of
partition key to value, or (one partition) the value itself; ``EMPTY`` as
a value (of the asset, or of one partition) reports the slice empty. The
succeeded reply adds ``"slices": {slot: {"values": [KEY, ...], "empty":
[KEY, ...]}}`` (the ``I``th value in file ``out-N-I``), ``"empty": [SLOT,
...]`` for a plain slot reported empty, and a check over a partitioned
asset as ``{KEY: VERDICT}``. ``"asset_inputs": {parameter: {"asset",
"slices": [{"key", "state", "window", "file"?, "codec"?}]}}`` are the
task's input ports (``ASSET.data()``): a partitioned asset's parameter
receives ``Slices`` of its ``bound`` slices (decoded on access), with
``missing`` and ``empty`` keys; an unpartitioned one (one slice of key
``""``) its value, or ``None`` when it is empty or missing. A consumer
port (``ASSET.unconsumed()``) also has ``"consumer": {"name",
"generation", "sequence", "operation", "versions": [{"key", "commit",
"accepted_at_ms"}]}``, one slice per version in delivery order, and its
parameter receives ``Batches``; the succeeded reply then carries
``"consumed": {parameter: {"count"?, "changed_rows"?, "receipt"?}}`` for
each port the body confirmed with ``Batches.confirm``, and ``"unchanged":
[SLOT, ...]`` for each plain slot returned as ``UNCHANGED`` (no file).
An evaluator task (a sensor's body, ``"evaluator": "sensor"``) has no
outputs: it is called with the cursor of the run context (``"cursor"``)
when it takes an argument, and returns an ``Evaluation`` (or ``None``, an
empty one keeping the cursor). Its succeeded reply carries
``"evaluation": {"requests": [{"flow", "key", "params", "partitions"?}],
"cursor": JSON, "more": bool, "discoveries"?: {DOMAIN: [KEY]},
"retirements"?: {DOMAIN: [KEY]}}`` (the marked fields only when set); the
cursor is the one read when the body kept it.
A recovery evaluator's body (``"evaluator": "recovery"``, AU-11) is called
with a ``Hold`` over the run context and returns a ``Recovery`` (or
``None``, no action); its reply's evaluation is ``{"recovery": {"action",
"reason", "evidence", "risk"}}``.
A dispatch that holds named limits receives ``"limits": {NAME: {"interval_ms",
"jitter", "burst"} | null}``: how ``rflow.local.limit(NAME)`` spaces the
body's own calls under a limit it holds alone (``slots: 1``; ``interval_ms``
0 without a rate, ``jitter`` in percent), or ``null`` for a limit other
dispatches may hold too. A reply of any status then carries ``"limits":
{NAME: {"units", "age_ms", "waited_ms"}}`` for each limit the body called
``limit`` for: the units it spent (the one its dispatch counts included),
how long before the reply it spent the last, and how long it waited.
A capturing task (CAP-01) receives ``"source": {"parameter", "name",
"revision", "cursor"}``: its parameter receives a ``Source``, and its body
returns ``Source.batch(value, ...)`` (``value`` is then what the task
returns) or ``Source.empty(...)`` (no output file is written). The
succeeded reply carries ``"capture": {"coverage": "batch" | "empty",
"cursor"?, "range"?, "gap"?, "schema"?}``.
The reply's status is ``"succeeded"`` (every output file written),
``"failed"``, ``"retryable"``, ``"resource_setup"``, ``"resource_cleanup"`` or
``"resource_setup_and_cleanup"`` (a resource factory of the task's
``resources`` failed to open, to close, or both; nothing is written),
``"throttled"`` (the body raised ``Throttled``;
``"retry_after_ms"`` carries the delay it asked for, when it gave one),
``"unavailable"``, ``"input_codec"`` (an input
could not be decoded; the body did not start), ``"output_codec"`` (the
returned value has no encoding under its codec), ``"untrusted"`` or
``"deferred"`` with the checkpoint as hex, followed by the optional report
line.
"""

import ast
import hashlib
import importlib
import importlib.machinery
import importlib.util
import inspect
import os
import re
import sys
import types

from . import _structure, _values, local
from ._local_worker import (
    _HEX_DIGITS, _REPLY_HOOK, _REPORTED_FAILURE, _ResourceError, _bind_resources, _trace, main,
)
from .local import (
    COMPLETED_EMPTY, EMPTY, UNCHANGED, AssetResult, Batch, Batches, Evaluation, RetryTask, RunContext, Slices,
    Source, Throttled, _Capture, _Defer, _KEEP_CURSOR, _decode, _identifier, _version_one,
)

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


def _declared_names(tree):
    """Each bare name in a ``task(...)`` call's ``inputs`` or ``after``:
    planning canonicalizes it to the literal task name. The walk is
    ``ast.walk``'s queue, so it reads a module at any depth Python parses."""
    found = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == "task"):
            continue
        for keyword in node.keywords:
            value = keyword.value
            if keyword.arg == "after" and isinstance(value, ast.List):
                found += (item for item in value.elts if isinstance(item, ast.Name))
            elif keyword.arg == "inputs" and isinstance(value, ast.Dict):
                for member in value.values:
                    if isinstance(member, ast.Dict):
                        found += (
                            item for field, item in zip(member.keys, member.values)
                            if isinstance(field, ast.Constant) and field.value == "task"
                            and isinstance(item, ast.Name)
                        )
                    elif isinstance(member, ast.Name):
                        found.append(member)
    return found


class SourceNestingError(Exception):
    """The task module nests deeper than this interpreter's compiler takes."""


class _DeclarationLoader(importlib.machinery.SourceFileLoader):
    """Loads the task module with its declarations as planned.

    A bundle module keeps Python's bytecode cache in its private directory.
    An installed module is compiled from its source each time, so its
    shared ``__pycache__`` is neither read nor written.
    """

    def __init__(self, fullname, path, *, cached):
        super().__init__(fullname, path)
        self._cached = cached

    def source_to_code(self, data, path, *, _optimize=-1):
        # The module compiles from its text, with each declared name written
        # as its literal: a rewritten tree would be converted and walked
        # recursively, which fails well before Python's compiler does.
        try:
            names = _declared_names(ast.parse(data, filename=path))
            source = local._constant_names(importlib.util.decode_source(data), names) if names else data
            return compile(source, path, "exec", dont_inherit=True, optimize=_optimize)
        except (RecursionError, MemoryError):
            raise SourceNestingError(local._too_deep(importlib.util.decode_source(data))) from None

    def get_code(self, fullname):
        if self._cached:
            return super().get_code(fullname)
        return self.source_to_code(self.get_data(self.path), self.path)


class _DeclarationFinder:
    """Finds the task module; every other import is Python's own."""

    def __init__(self, module, cached):
        self._module, self._cached = module, cached

    def find_spec(self, fullname, path=None, target=None):
        if fullname != self._module:
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        if (
            spec is None or not spec.has_location
            or not isinstance(spec.loader, importlib.machinery.SourceFileLoader)
        ):
            return spec
        loader = _DeclarationLoader(fullname, spec.origin, cached=self._cached)
        return importlib.util.spec_from_file_location(
            fullname, spec.origin, loader=loader,
            submodule_search_locations=spec.submodule_search_locations,
        )


def _import(code):
    finder = _DeclarationFinder(code["module"], cached=code["kind"] == "bundle")
    sys.meta_path.insert(0, finder)
    try:
        return importlib.import_module(code["module"])
    finally:
        sys.meta_path.remove(finder)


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


_FILE = re.compile(r"(in|out)-[0-9]{1,5}")


def _value_file(directory, entry, prefix):
    """The path and codec of one value file of the attempt directory."""
    if (
        type(entry) is not dict or entry.keys() != {"file", "codec"}
        or type(entry["file"]) is not str or not _FILE.fullmatch(entry["file"])
        or not entry["file"].startswith(prefix + "-")
    ):
        raise ValueError("invalid value file")
    return os.path.join(directory, entry["file"]), _values.descriptor(entry["codec"], normalized=True)


_VERDICTS = {True: "pass", False: "fail", "error": "error"}


def _retry_listed(exc, names):
    """Whether ``exc`` is an instance of a class ``names`` lists by name.

    Each class of ``type(exc).__mro__`` is compared with each name: a
    builtin class by its bare name (``TimeoutError``), any other by its
    defining module and qualified name (``json.decoder.JSONDecodeError``),
    or by a dotted path that resolves to the same class object through a
    module the attempt has already imported (``json.JSONDecodeError``, a
    re-export). Nothing is imported to decide, so a name whose module the
    attempt never imported matches nothing.
    """
    mro = type(exc).__mro__
    for cls in mro:
        module = cls.__module__
        if (cls.__qualname__ if module == "builtins" else f"{module}.{cls.__qualname__}") in names:
            return True
    for name in names:
        parts = name.split(".")
        for split in range(len(parts) - 1, 0, -1):
            found = sys.modules.get(".".join(parts[:split]))
            if found is None:
                continue
            try:
                for part in parts[split:]:
                    found = getattr(found, part)
            except Exception:
                break
            if isinstance(found, type) and found in mro:
                return True
            break
    return False

def _failure(message):
    _REPORTED_FAILURE[0] = ValueError(message)


def _slice_values(asset, value, request):
    """``({key: value}, [empty keys])`` of a partitioned asset's returned
    value, or ``None`` (reported) when it does not cover the requested
    partitions exactly."""
    keys = request["keys"]
    reported = request["reported"]
    if value is EMPTY:
        if reported:
            _failure(f"asset {asset}: a reported asset returns a dict of the partitions it "
                     "lands, not EMPTY")
            return None
        return {}, list(keys)
    if type(value) is dict and value and all(type(key) is str for key in value) and (
        reported or set(value) <= set(keys)
    ):
        given = value
    elif not reported and len(keys) == 1:
        given = {keys[0]: value}
    else:
        _failure(
            f"asset {asset} is partitioned: return a dict of each requested partition "
            f"({', '.join(keys[:8])}{', ...' if len(keys) > 8 else ''}) to its value or EMPTY"
        )
        return None
    if not reported:
        absent = [key for key in keys if key not in given]
        if absent:
            _failure(
                f"asset {asset}: partitions {', '.join(absent[:8])} are not returned; return "
                "each requested partition's value, or EMPTY for one with no data"
            )
            return None
        order = keys
    else:
        order = sorted(given)
    values = {key: given[key] for key in order if given[key] is not EMPTY}
    empty = [key for key in order if given[key] is EMPTY]
    return values, empty


def _requested(function, assets, inputs):
    """``{"requested_asset": KEY}`` or ``{"requested_assets": [KEY, ...]}``
    when the body takes that parameter unbound, else ``{}``; ``None`` (with
    the reason reported) when it takes ``requested_asset`` and this run
    requests more than one key."""
    try:
        parameters = inspect.signature(function).parameters
    except (TypeError, ValueError):
        return {}
    keys = sorted(assets.values())
    if "requested_assets" in parameters and "requested_assets" not in inputs:
        return {"requested_assets": keys}
    if "requested_asset" in parameters and "requested_asset" not in inputs:
        if len(keys) != 1:
            _failure(
                f"the task takes requested_asset and this run requests {len(keys)} of its "
                "assets; select one with rflow materialize --asset KEY, or take "
                "requested_assets"
            )
            return None
        return {"requested_asset": keys[0]}
    return {}


def _yielded(generator, keys):
    """The ``{key: value}`` a ``semantic_yield`` body yielded, or ``None``
    (with the reason reported) when an item is not a pair of a declared key
    and its value, or names a key twice. A raise propagates: nothing it
    yielded is recorded."""
    yielded = {}
    for item in generator:
        if type(item) is not tuple or len(item) != 2 or item[0] not in keys or item[0] in yielded:
            generator.close()
            _failure(
                "a semantic_yield task yields (asset key, value) pairs, each declared key at "
                f"most once; {sorted(keys)} are declared"
            )
            return None
        yielded[item[0]] = item[1]
    return yielded


def _asset_values(
    value, assets, declared_checks, slices=None, check_assets=None, optional=frozenset(),
):
    """The slot values, partition values, empty reports and verdicts of a
    ``record_assets`` body: ``(values, keyed, empty, verdicts)``, where
    ``values`` maps a plain slot to its value, ``keyed`` a keyed slot to
    ``({key: value}, [empty keys])`` and ``empty`` lists the plain slots
    reported ``EMPTY``.

    ``None`` (with the reason reported) when the return does not name
    exactly the declared keys, does not cover its partitions or reports a
    check it does not declare.
    """
    slices = slices or {}
    check_assets = check_assets or {}
    keys = set(assets.values())
    # The keys of a subsettable task's slots: any nonempty subset is returned.
    subset = {assets[slot] for slot in optional}
    if type(value) is AssetResult:
        outputs, verdicts = value.outputs, value.checks
    elif type(value) is dict and value.keys() and value.keys() <= keys and (
        keys - value.keys() <= subset
    ):
        outputs, verdicts = value, {}
    elif len(keys) == 1:
        outputs, verdicts = {next(iter(keys)): value}, {}
    else:
        outputs, verdicts = value, {}
    if (
        type(outputs) is not dict or not outputs or not outputs.keys() <= keys
        or not keys - outputs.keys() <= subset
    ):
        _REPORTED_FAILURE[0] = ValueError(
            f"a task that records assets returns its asset keys {sorted(keys)}"
            + (" (a subsettable task any nonempty subset of them)" if subset else "")
            + ": an AssetResult, a dict with those keys, or the value of its one key"
        )
        return None
    def verdict(given):
        return type(given) is bool or given == "error"

    if type(verdicts) is not dict or any(
        type(name) is not str or name not in declared_checks
        or not (verdict(given) or (
            type(given) is dict and all(type(k) is str and verdict(v) for k, v in given.items())
        ))
        for name, given in verdicts.items()
    ):
        _REPORTED_FAILURE[0] = ValueError(
            "AssetResult checks map declared check names to True, False or \"error\" (or, for "
            "a partitioned asset, a dict of partition key to one of them)"
        )
        return None
    values, keyed, empty = {}, {}, []
    for slot, key in assets.items():
        if key not in outputs:
            continue  # An unfilled slot of a subsettable task.
        if slot in slices:
            found = _slice_values(key, outputs[key], slices[slot])
            if found is None:
                return None
            keyed[slot] = found
        elif outputs[key] is EMPTY or outputs[key] is COMPLETED_EMPTY:
            empty.append(slot)
        else:
            values[slot] = outputs[key]
    by_asset = {key: slot for slot, key in assets.items()}
    reported = {}
    for name in sorted(verdicts):
        given = verdicts[name]
        slot = by_asset.get(check_assets.get(name))
        if check_assets.get(name) is not None and check_assets[name] not in outputs:
            _failure(f"check {name} is over asset {check_assets[name]}, which is not returned")
            return None
        if slot not in keyed:
            if type(given) is dict:
                _failure(f"check {name} is over an unpartitioned asset: True, False or \"error\"")
                return None
            if slot in empty:
                _failure(f"check {name} is over an asset returned EMPTY, which has no value")
                return None
            reported[name] = _VERDICTS[given]
            continue
        materialized = keyed[slot][0]
        if type(given) is not dict:
            given = dict.fromkeys(materialized, given)
        elif not set(given) <= set(materialized):
            _failure(f"check {name} names partitions with no returned value")
            return None
        if given:
            reported[name] = {key: _VERDICTS[given[key]] for key in sorted(given)}
    return values, keyed, empty, reported


_STATES = ("bound", "empty", "missing", "out_of_range")


def _window(value):
    if value is None:
        return None
    if (
        type(value) is not list or len(value) != 2
        or not all(type(item) is int for item in value) or value[0] >= value[1]
    ):
        raise ValueError("invalid engine worker slice window")
    return value


def _output_slices(value, assets):
    """The requested partitions of each keyed slot."""
    if value is None:
        return {}
    if type(value) is not dict or assets is None or not set(value) <= set(assets):
        raise ValueError("invalid engine worker slices")
    out = {}
    for slot, request in value.items():
        if (
            type(request) is not dict
            or request.keys() != {"asset", "domain", "reported", "keys", "windows"}
            or request["asset"] != assets[slot] or type(request["reported"]) is not bool
            or type(request["keys"]) is not list or type(request["windows"]) is not list
            or len(request["keys"]) != len(request["windows"])
            or not all(type(key) is str and key for key in request["keys"])
            or len(set(request["keys"])) != len(request["keys"])
        ):
            raise ValueError("invalid engine worker slices")
        request = dict(request, windows=[_window(item) for item in request["windows"]])
        out[slot] = request
    return out


def _resolved(value):
    """One resolved selection: ``(keys, windows)``, a refusal's message, or
    ``None`` for a domain the run does not select."""
    if value is None:
        return None
    if type(value) is dict and value.keys() == {"refused"} and type(value["refused"]) is str:
        return value["refused"]
    if (
        type(value) is not dict or value.keys() != {"keys", "windows"}
        or type(value["keys"]) is not list or type(value["windows"]) is not list
        or len(value["keys"]) != len(value["windows"])
        or not all(type(key) is str and key for key in value["keys"])
        or len(set(value["keys"])) != len(value["keys"])
    ):
        raise ValueError("invalid engine worker selection")
    return list(value["keys"]), [_window(item) for item in value["windows"]]


def _selection(value):
    """The run's resolved selection: ``{"domains": {domain: resolved},
    "assets": {asset: (domain, resolved)}}``, or ``None``."""
    if value is None:
        return None
    if (
        type(value) is not dict or value.keys() != {"domains", "assets"}
        or type(value["domains"]) is not dict or type(value["assets"]) is not dict
    ):
        raise ValueError("invalid engine worker selection")
    assets = {}
    for asset, entry in value["assets"].items():
        if (
            type(entry) is not dict or entry.keys() != {"domain", "keys"}
            or entry["domain"] not in value["domains"]
        ):
            raise ValueError("invalid engine worker selection")
        assets[asset] = (entry["domain"], _resolved(entry["keys"]))
    domains = {domain: _resolved(entry) for domain, entry in value["domains"].items()}
    return {"domains": domains, "assets": assets}


def _asset_ports(value, directory):
    """The pinned slices of each asset input port."""
    if value is None:
        return {}
    if type(value) is not dict or not all(map(_identifier, value)):
        raise ValueError("invalid engine worker asset inputs")
    out = {}
    for parameter, port in value.items():
        if (
            type(port) is not dict or not {"asset", "slices"} <= port.keys()
            or not port.keys() <= {"asset", "slices", "consumer"}
            or not _structure.valid_key(port["asset"]) or type(port["slices"]) is not list
        ):
            raise ValueError("invalid engine worker asset inputs")
        consumer = _consumer(port.get("consumer"), len(port["slices"]))
        slices = []
        for entry in port["slices"]:
            if (
                type(entry) is not dict or not {"key", "state", "window"} <= entry.keys()
                or not entry.keys() <= {"key", "state", "window", "file", "codec"}
                or type(entry["key"]) is not str or entry["state"] not in _STATES
                or (entry["state"] == "bound") != ("file" in entry)
            ):
                raise ValueError("invalid engine worker asset inputs")
            slice_ = {"key": entry["key"], "state": entry["state"],
                      "window": _window(entry["window"])}
            if "file" in entry:
                path, codec = _value_file(
                    directory, {"file": entry["file"], "codec": entry.get("codec")}, "in",
                )
                slice_["path"], slice_["codec"] = path, codec
            slices.append(slice_)
        out[parameter] = {"asset": port["asset"], "slices": slices}
        if consumer is not None:
            out[parameter]["consumer"] = consumer
    return out


def _consumer(value, count):
    """A consumer port's consumer, operation identity and versions: one
    per slice, in the same (delivery) order."""
    if value is None:
        return None
    if (
        type(value) is not dict
        or value.keys() != {"name", "generation", "sequence", "operation", "versions"}
        or type(value["name"]) is not str or not value["name"]
        or type(value["generation"]) is not int or type(value["sequence"]) is not int
        or type(value["operation"]) is not str
        or type(value["versions"]) is not list or len(value["versions"]) != count
        or not all(
            type(version) is dict and version.keys() == {"key", "commit", "accepted_at_ms"}
            and type(version["key"]) is str and type(version["commit"]) is str
            and type(version["accepted_at_ms"]) is int
            for version in value["versions"]
        )
    ):
        raise ValueError("invalid engine worker consumer port")
    return value


def _port_value(port, produced, trusted):
    """What a parameter that reads an asset receives: an unpartitioned
    asset's value (``None`` when empty or missing), else ``Slices``."""
    slices = port["slices"]

    def loader(entry):
        def load():
            with open(entry["path"], "rb") as source:
                return _values.decode(source.read(), entry["codec"], trusted=trusted)
        return load

    consumer = port.get("consumer")
    if consumer is not None:
        if not all(entry["state"] == "bound" for entry in slices):
            raise ValueError("a consumer port's version has no value")
        return Batches(
            [
                Batch._of(version["key"], version["commit"], version["accepted_at_ms"],
                          loader(entry))
                for version, entry in zip(consumer["versions"], slices)
            ],
            consumer=consumer["name"], operation_id=consumer["operation"],
            sequence=consumer["sequence"],
        )
    if len(slices) == 1 and slices[0]["key"] == "":
        entry = slices[0]
        return loader(entry)() if entry["state"] == "bound" else None
    bound = [entry for entry in slices if entry["state"] == "bound"]
    return Slices._of(
        port["asset"], [entry["key"] for entry in bound],
        {entry["key"]: loader(entry) for entry in bound},
        {entry["key"]: tuple(entry["window"]) for entry in slices if entry["window"] is not None},
        [entry["key"] for entry in slices if entry["state"] == "missing"],
        [entry["key"] for entry in slices if entry["state"] == "empty"],
        produced,
    )


def _evaluate(function, context):
    """Run a sensor body with the cursor it reads and reply its evaluation."""
    cursor = context.get("cursor")
    code = function.__code__
    takes = code.co_argcount + code.co_kwonlyargcount > 0 or code.co_flags & 0x04
    value = function(cursor) if takes else function()
    if value is None:
        value = Evaluation()
    if type(value) is not Evaluation:
        raise TypeError("a sensor returns an Evaluation (or None)")
    return {
        "version": 1, "status": "succeeded",
        "evaluation": {
            "requests": [_request(request) for request in value.requests],
            "cursor": cursor if value.cursor is _KEEP_CURSOR else value.cursor,
            "more": value.more,
            **{field: getattr(value, field) for field in ("discoveries", "retirements")
               if getattr(value, field)},
        },
    }


def _request(request):
    """One ``RunRequest`` on the wire; ``partitions`` only when it selects."""
    wire = {"flow": request.flow, "key": request.key, "params": request.params}
    if request.partitions is not None:
        wire["partitions"] = request.partitions
    return wire


# AU-11 recovery evaluators.
def _recover(function, context):
    """Run a recovery evaluator body on the hold it reads and reply its
    decision; ``None`` decides nothing."""
    value = function(local.Hold(context))
    if value is None:
        value = local.Recovery.no_action("the evaluator returned nothing")
    if type(value) is not local.Recovery:
        raise TypeError("a recovery evaluator returns a Recovery (or None)")
    return {
        "version": 1, "status": "succeeded",
        "evaluation": {
            "recovery": {"action": value.action, "reason": value.reason,
                         "evidence": value.evidence, "risk": value.risk,
                         **({"receipt": value.receipt, "changed_rows": value.changed_rows}
                            if value.receipt is not None else {})},
        },
    }
# End AU-11.


def _limits(held):
    """The named limits of the dispatch: a pacer for one it holds alone."""
    if type(held) is not dict:
        raise ValueError("invalid engine worker limits")
    out = {}
    for name, pace in held.items():
        if type(name) is not str or not name:
            raise ValueError("invalid engine worker limits")
        if pace is None:
            out[name] = None
            continue
        if (
            type(pace) is not dict or pace.keys() != {"interval_ms", "jitter", "burst"}
            or any(type(value) is not int for value in pace.values())
            or not 0 <= pace["interval_ms"] <= MAX_DELAY_MS
            or not 0 <= pace["jitter"] <= 100
            or pace["burst"] < 1
        ):
            raise ValueError("invalid engine worker limits")
        out[name] = local._Pacer(pace["interval_ms"], pace["jitter"], pace["burst"])
    return out


def _source(value):
    """The task's source as its claim read it, and the parameter it binds."""
    if (
        type(value) is not dict or value.keys() != {"parameter", "name", "revision", "cursor"}
        or not _identifier(value["parameter"])
        or type(value["name"]) is not str or not value["name"]
        or type(value["revision"]) is not int or value["revision"] < 0
        or not (value["cursor"] is None or type(value["cursor"]) is str)
    ):
        raise ValueError("invalid engine worker source")
    return value["parameter"], Source(value["name"], value["revision"], value["cursor"])


def _with_limits(reply):
    """``reply`` with what the body spent of its limits, whatever it replies."""
    spent = local._limit_units()
    if spent and type(reply) is dict:
        reply = {**reply, "limits": spent}
    return reply


def _identity(identity):
    """The ``RunContext`` identity keywords of a request's ``"identity"``."""
    if (
        type(identity) is not dict or identity.keys() != {"run", "flow", "task", "attempt"}
        or type(identity["run"]) is not str or type(identity["task"]) is not str
        or not (identity["flow"] is None or type(identity["flow"]) is str)
        or type(identity["attempt"]) is not int or identity["attempt"] < 1
    ):
        raise ValueError("invalid engine worker identity")
    return identity


def _decode_request(raw):
    message = _decode(raw)
    keys = {"version", "code", "task", "inputs", "outputs", "dir", "trusted", "retry"}
    optional = {
        "checkpoint", "checkpoint_hex", "bound", "function", "assets", "checks", "run", "evaluator",
        "asset_inputs", "slices", "check_assets", "selection", "limits", "source", "optional",
        "identity", "retry_on",
    }
    if not _version_one(message) or not keys <= message.keys() <= keys | optional:
        raise ValueError("invalid engine worker request")
    code = _code(message["code"])
    name = message["task"]
    function_name = message.get("function", name)
    directory = message["dir"]
    trusted = message["trusted"]
    retry = message["retry"]
    retry_on = message.get("retry_on", [])
    resumable = message.get("checkpoint", False)
    evaluator = message.get("evaluator")
    if evaluator is not None and (
        evaluator not in ("sensor", "recovery") or message["outputs"] or message["inputs"] or resumable
        or "assets" in message or "bound" in message or type(message.get("run")) is not dict
    ):
        raise ValueError("invalid engine worker evaluator")
    if (
        not _identifier(name)
        or not _identifier(function_name)
        or ("function" in message and function_name == name)
        or type(directory) is not str or not directory.startswith("/")
        or type(message["inputs"]) is not dict
        or not all(map(_identifier, message["inputs"]))
        or type(message["outputs"]) is not dict or not (message["outputs"] or evaluator)
        or not all(map(_identifier, message["outputs"]))
        or type(trusted) is not bool
        or type(retry) is not bool
        or type(retry_on) is not list or (retry_on and not retry)
        or not all(type(item) is str and item for item in retry_on)
        or type(resumable) is not bool
        or ("checkpoint_hex" in message and not resumable)
    ):
        raise ValueError("invalid engine worker task or inputs")
    files = {
        parameter: None if entry is None else _value_file(directory, entry, "in")
        for parameter, entry in message["inputs"].items()
    }
    outputs = {
        slot: _value_file(directory, entry, "out") for slot, entry in message["outputs"].items()
    }
    assets = message.get("assets")
    declared_checks = message.get("checks", [])
    if assets is not None and (
        type(assets) is not dict or assets.keys() != outputs.keys()
        or not all(type(key) is str and key for key in assets.values())
        or len(set(assets.values())) != len(assets)
    ):
        raise ValueError("invalid engine worker assets")
    if (
        type(declared_checks) is not list
        or (declared_checks and assets is None)
        or not all(type(name) is str and name for name in declared_checks)
        or declared_checks != sorted(set(declared_checks))
    ):
        raise ValueError("invalid engine worker checks")
    optional = message.get("optional", [])
    if type(optional) is not list or (optional and (
        assets is None or not set(optional) <= assets.keys() or len(set(optional)) != len(optional)
    )):
        raise ValueError("invalid engine worker optional slots")
    optional = frozenset(optional)
    slices = _output_slices(message.get("slices"), assets)
    selection = _selection(message.get("selection"))
    check_assets = message.get("check_assets", {})
    if type(check_assets) is not dict or not set(check_assets) <= set(declared_checks):
        raise ValueError("invalid engine worker check assets")
    ports = _asset_ports(message.get("asset_inputs"), directory)
    if not ports.keys().isdisjoint(files):
        raise ValueError("an asset input is also an input")
    whole = assets is None and outputs.keys() == {"return"}
    views = {}
    if "bound" in message:
        views = _bound(message["bound"])
        if (
            not views.keys().isdisjoint(files) or not views.keys().isdisjoint(ports)
            or (resumable and "checkpoint" in views)
        ):
            raise ValueError("a bound parameter is also an input")
    if resumable and "checkpoint" in files:
        raise ValueError("checkpoint is not an input")
    captured = _source(message["source"]) if "source" in message else None
    if captured is not None and (
        evaluator is not None or resumable
        or captured[0] in files or captured[0] in ports or captured[0] in views
    ):
        raise ValueError("a source parameter is also an input")
    checkpoint = _checkpoint(message["checkpoint_hex"]) if "checkpoint_hex" in message else None
    if "run" in message and type(message["run"]) is not dict:
        raise ValueError("invalid engine worker run context")
    identity = _identity(message["identity"]) if "identity" in message else {}
    context = RunContext(message.get("run", {}), **identity)
    limits = _limits(message.get("limits", {}))
    # The worker is this process's parent now; `limit` checks it still is.
    local._WORKER_PID = os.getppid()
    local._BODY_PID = os.getpid()
    local._HELD_LIMITS = limits
    if limits:
        _REPLY_HOOK[0] = _with_limits

    _trace("py_identity", **identity)

    def run():
        # What ``rflow.local.run_context()`` returns in this attempt, from
        # before the module's top level runs.
        local._RUN_CONTEXT = context
        if not _available(code):
            return {"version": 1, "status": "unavailable"}
        codecs = [codec for _, codec in outputs.values()]
        codecs += [entry[1] for entry in files.values() if entry is not None]
        codecs += [
            entry["codec"] for port in ports.values() for entry in port["slices"]
            if "codec" in entry
        ]
        if not trusted and any(codec["id"] in _values.TRUSTED_IDS for codec in codecs):
            _REPORTED_FAILURE[0] = _values.UntrustedCodec(
                "TRUST_POLICY_FORBIDS_CODEC: a pickle or custom codec needs the trust policy"
            )
            return {"version": 1, "status": "untrusted"}
        # Inputs are decoded before the module runs: a value that cannot be
        # read is not the task's failure, and its body never starts.
        inputs = {}
        try:
            for parameter, entry in files.items():
                if entry is None:
                    inputs[parameter] = None
                    continue
                path, codec = entry
                with open(path, "rb") as source:
                    inputs[parameter] = _values.decode(source.read(), codec, trusted=trusted)
        except _values.UntrustedCodec as exc:
            _REPORTED_FAILURE[0] = exc
            return {"version": 1, "status": "untrusted"}
        except Exception as exc:
            _REPORTED_FAILURE[0] = exc
            return {"version": 1, "status": "input_codec"}
        inputs |= views
        # The task's own partitions, then its asset inputs.
        local._PARTITIONS = {
            request["asset"]: (list(request["keys"]), list(request["windows"]))
            for request in slices.values()
        }
        local._SELECTION = selection
        produced = {}
        for request in slices.values():
            for key, window in zip(request["keys"], request["windows"]):
                if window is not None:
                    produced[key] = tuple(window)
        try:
            for parameter, port in ports.items():
                inputs[parameter] = _port_value(port, produced, trusted)
        except _values.UntrustedCodec as exc:
            _REPORTED_FAILURE[0] = exc
            return {"version": 1, "status": "untrusted"}
        except Exception as exc:
            _REPORTED_FAILURE[0] = exc
            return {"version": 1, "status": "input_codec"}
        if resumable:
            inputs["checkpoint"] = checkpoint
        if captured is not None:
            inputs[captured[0]] = captured[1]
        _trace("py_inputs")
        # Module initialization and import errors are task failures.
        try:
            module = _import(code)
        except SourceNestingError as exc:
            raise SourceNestingError(
                f"task {name} cannot start: Python cannot compile module {code['module']}: {exc}"
            ) from None
        function = _task(module, function_name)
        _trace("py_import")
        if evaluator == "recovery":  # AU-11.
            return _recover(function, message["run"])
        if assets is not None:
            # The asset keys this run requests of the task, for a body
            # that asks (``rflow materialize --asset KEY``).
            requested = _requested(function, assets, inputs)
            if requested is None:
                return {"version": 1, "status": "failed"}
            inputs |= requested
        try:
            if evaluator is not None:
                return _evaluate(function, message["run"])
            # Resources (``@task(resources=...)``) open before the body and
            # close after it, in reverse order; a setup or cleanup failure is
            # its own outcome and leaves no output.
            with _bind_resources(function, inputs) as arguments:
                value = function(**arguments)
            _trace("py_body")
            if assets is not None and isinstance(value, types.GeneratorType):
                value = _yielded(value, set(assets.values()))
                if value is None:
                    return {"version": 1, "status": "output_codec"}
        except _ResourceError as exc:
            return {"version": 1, "status": exc.stage}
        except RetryTask as exc:
            if retry and (type(exc) is RetryTask or _retry_listed(exc, retry_on)):
                _REPORTED_FAILURE[0] = exc
                return {"version": 1, "status": "retryable"}
            raise
        except Throttled as exc:
            # The engine decides what follows: the `on-throttle` policy of
            # the limits this dispatch holds, else the task's own retry.
            _REPORTED_FAILURE[0] = exc
            reply = {"version": 1, "status": "throttled"}
            after = getattr(exc, "retry_after_ms", None)
            if type(after) is int and 0 <= after <= MAX_DELAY_MS:
                reply["retry_after_ms"] = after
            return reply
        except Exception as exc:
            # A raised type the retry names is a classified failure as
            # `RetryTask` is; any other stays a final failure. Only the
            # raised exception's own classes count: not its cause, context
            # or an exception group's members.
            if retry_on and _retry_listed(exc, retry_on):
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
        capture = None
        if captured is not None:
            if type(value) is not _Capture:
                _REPORTED_FAILURE[0] = ValueError(
                    f"a task that captures from source {captured[1].name} returns "
                    f"{captured[0]}.batch(...) or {captured[0]}.empty(...)"
                )
                return {"version": 1, "status": "failed"}
            capture, value = value.reply(), value.value
            if capture["coverage"] == "empty":
                # Nothing was read: no output is written.
                return {"version": 1, "status": "succeeded", "capture": capture}
        elif type(value) is _Capture:
            _REPORTED_FAILURE[0] = ValueError(
                "batch(...) and empty(...) are the result of a task that captures from a source"
            )
            return {"version": 1, "status": "failed"}
        reported, keyed, empty = {}, {}, []
        consumed = {
            parameter: inputs[parameter]._confirmed for parameter in ports
            if type(inputs.get(parameter)) is Batches and inputs[parameter]._confirmed
        }
        if assets is not None:
            values = _asset_values(
                value, assets, declared_checks, slices, check_assets, optional,
            )
            if values is None:
                return {"version": 1, "status": "output_codec"}
            values, keyed, empty, reported = values
        elif whole:
            values = {"return": value}
        elif type(value) is dict and value.keys() == outputs.keys():
            values = value
        else:
            _REPORTED_FAILURE[0] = ValueError(
                f"the task returns the named outputs {sorted(outputs)} as a dict with exactly "
                "those keys"
            )
            return {"version": 1, "status": "output_codec"}
        # A plain slot returned UNCHANGED: no value and no materialization.
        unchanged = sorted(
            slot for slot, item in values.items() if item is UNCHANGED and slot not in keyed
        )
        written = {}
        for slot, (path, codec) in sorted(outputs.items()):
            if slot in empty or slot in unchanged:
                continue
            if slot not in keyed and slot not in values:
                continue  # An unfilled slot of a subsettable task.
            if slot in keyed:
                items = keyed[slot][0]
                targets = [(f"{path}-{at}", item) for at, item in enumerate(items.values())]
                written[slot] = {"values": list(items), "empty": keyed[slot][1]}
            else:
                targets = [(path, values[slot])]
            for target, item in targets:
                try:
                    data = _values.encode(item, codec, trusted=trusted)
                except Exception as exc:
                    _REPORTED_FAILURE[0] = exc
                    return {"version": 1, "status": "output_codec"}
                with open(target, "xb") as sink:
                    sink.write(data)
        _trace("py_encode")
        reply = {"version": 1, "status": "succeeded"}
        if reported:
            reply["checks"] = reported
        if written:
            reply["slices"] = written
        if empty:
            reply["empty"] = sorted(empty)
        if capture is not None:
            reply["capture"] = capture
        if consumed:
            reply["consumed"] = consumed
        if unchanged:
            reply["unchanged"] = unchanged
        return reply

    return run


if __name__ == "__main__":
    main(private_decoder=_decode_request, report=True)
