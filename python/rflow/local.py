"""Static Python and YAML authoring and commands for the Linux local preview."""

import ast
from base64 import urlsafe_b64encode
from bisect import bisect_right
from collections import Counter
import contextlib
import datetime
from hashlib import sha256
from importlib.machinery import PathFinder, SourceFileLoader
from inspect import CO_GENERATOR
import io
from itertools import islice
import json
import keyword
import os
from pathlib import Path
import platform
import re
import stat
import subprocess
import sys
import threading
import tokenize
from types import CodeType, FunctionType, MappingProxyType
import warnings
from collections.abc import Callable, Mapping, Sequence
from typing import Any, overload

from ._dependency import attach as _attach_markers
from . import _order
from . import _partitions
from . import _structure
from ._partitions import (
    Partitions, PortMapping, daily, dimensions, dynamic, hourly, latest, monthly, multi, static,
    weekly, window,
)
from ._structure import AssetData, AssetView, UndeclaredRole, Uses, asset
from ._dependency import P as _P, R as _R, TaskFunction
from ._local_object import descriptor as _codec_descriptor
from ._local_object import MAX_BYTES as _OBJECT_BYTES

__all__ = [
    "AssetData",
    "AssetResult",
    "AssetView",
    "AssetYamlError",
    "COMPLETED_EMPTY",
    "EMPTY",
    "UNCHANGED",
    "Batch",
    "Batches",
    "Partitions",
    "PortMapping",
    "Slices",
    "Source",
    "Evaluation",
    "Hold",
    "LocalCommandError",
    "LocalRunIncomplete",
    "PlanRefused",
    "REPEAT_RISK",
    "RetryTask",
    "Throttled",
    "Recovery",
    "RunRequest",
    "approve_run",
    "approved_runs",
    "asset",
    "cancel",
    "cancel_run",
    "daily",
    "decisions",
    "defer",
    "dimensions",
    "dynamic",
    "environment",
    "explain_run",
    "hourly",
    "limit",
    "inspect",
    "inspect_run",
    "inspect_materialization",
    "latest",
    "limits",
    "list_tasks",
    "materialize",
    "monthly",
    "multi",
    "partition_keys",
    "partition_window",
    "pass_unit",
    "plan",
    "provision_postgres",
    "recovery",
    "recovery_activate",
    "recovery_copy",
    "recovery_deactivate",
    "recovery_status",
    "run_context",
    "runs",
    "sensor",
    "set_stream_start",
    "source",
    "static",
    "stream",
    "streams",
    "submit",
    "recovery_validate",
    "rerun",
    "resource",
    "restore_artifact",
    "restore_materialization_artifact",
    "resume",
    "resume_linked",
    "revoke_run",
    "run",
    "submit_run",
    "task",
    "UndeclaredRole",
    "Uses",
    "weekly",
    "window",
    "work_approved_runs",
]

# BEGIN native limits: generated from `flow-local limits native --json`; a flow-cli test
# checks this block against the native limits table. Do not edit by hand.
_LIMITS = {
    "artifact_bytes": 2048,
    "asset_checks": 16,
    "assets_per_task": 16,
    "codec_source_files": 4096,
    "keyed_child_bytes": 1048576,
    "keyed_children": 1024,
    "materialization_assets": 4,
    "once_scopes": 8,
    "plan_assets": 64,
    "plan_source_bytes": 8388608,
    "plan_tasks_ceiling": 100000,
    "plan_tasks_default": 100000,
    "project_yaml_bytes": 262144,
    "recorded_assets": 16,
    "request_bytes": 67108864,
    "route_task_inputs": 64,
    "route_tasks": 64,
    "source_bytes": 65536,
    "task_inputs": 10000,
    "task_predecessors": 10000,
    "task_resources": 16,
    "wire_bytes": 524288,
    "yaml_nesting_depth": 16,
    "yaml_producer_inputs": 64,
    "yaml_producers": 64,
    "yaml_source_bytes": 65536,
}
# END native limits
# Every plan, wire and request bound comes from the native limits table.
_SOURCE_LIMIT = _LIMITS["source_bytes"]
_YAML_SOURCE_LIMIT = _LIMITS["yaml_source_bytes"]
_PLAN_SOURCE_LIMIT = _LIMITS["plan_source_bytes"]
_FRAME_LIMIT = _LIMITS["request_bytes"]
# Tasks per plan: RUSTFLOW_MAX_PLAN_TASKS or the native default.
_PLAN_TASKS_ENV = "RUSTFLOW_MAX_PLAN_TASKS"
_PLAN_TASK_DEFAULT = _LIMITS["plan_tasks_default"]
_PLAN_TASK_CEILING = _LIMITS["plan_tasks_ceiling"]
_TASK_LIMIT = _LIMITS["route_tasks"]
_ASSETS_PER_TASK_LIMIT = _LIMITS["assets_per_task"]
_ASSET_LIMIT = _LIMITS["plan_assets"]
_INPUT_LIMIT = _LIMITS["task_inputs"]
# Data inputs on the PreviewStore routes (object staging, YAML DAGs, bound columns).
_ROUTE_INPUT_LIMIT = _LIMITS["route_task_inputs"]
_PREDECESSOR_LIMIT = _LIMITS["task_predecessors"]
_RESOURCE_LIMIT = _LIMITS["task_resources"]
_WIRE_LIMIT = _LIMITS["wire_bytes"]
_ARTIFACT_LIMIT = _LIMITS["artifact_bytes"]
_MATERIALIZATION_ASSET_LIMIT = _LIMITS["materialization_assets"]
_SEMANTIC_YIELD_BYTES = "bytes_v1"
_IDENTIFIER = re.compile(r"[a-zA-Z_][a-zA-Z_0-9]{0,63}\Z")
_POSTGRES_DATABASE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")
_NATIVE_KEY = re.compile(r"[a-zA-Z_0-9.:-]{1,128}\Z")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_MATERIALIZATION_ID = re.compile(r"materialization:sha256:[0-9a-f]{64}\Z")
_WORKSPACE_ID = re.compile(r"workspace:r128:[0-9a-f]{32}\Z")
_ARTIFACT_COUNT = re.compile(r"(?:0|[1-9][0-9]{0,7})\Z")
_S3_BUCKET = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]\Z")
_S3_VERSION = re.compile(r"[A-Za-z0-9._~+/=-]{1,1024}\Z")
_OBJECT_FAILURE_STAGES = ("input_read", "decode", "encode", "size_limit", "output_write")
_STATUSES = frozenset(
    {
        "succeeded", "failed", "blocked", "pending", "held", "retry_waiting",
        "cancelled", "deadline_expired", "not_applicable",
    }
)
_DEADLINE_OMITTED = object()
_HOOK_RULES = ("on_success", "on_failure")
_TERMINAL_RULES = ("all_done", *_HOOK_RULES)
# Trigger rules only the execution engine runs (`rflow run --slots`); a plan
# that the PreviewStore route keeps is refused with ENGINE_TRIGGER_RULE_ON_OLD_ROUTE.
_ENGINE_RULES = ("all_success", "one_success", "none_failed", "none_failed_min_one_success")
_TRIGGER_RULES = (*_TERMINAL_RULES, *_ENGINE_RULES)
_DEADLINE_VALUE_ERROR = "deadline_at_ms must be a positive signed i64 Unix millisecond timestamp"
_ONCE_VALUE_ERROR = (
    'once requires a {"asset": KEY, "partition": KEY} mapping (partition optional) or a list '
    "of one to eight such distinct, non-overlapping mappings; keys use 1-128 letters, digits, "
    "'_', '-', '.' or ':'; or True on a task with a consumer port"
)
_ONCE_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_BUILTIN_OBJECT_CODECS = ("json", "pickle")
_CODEC_ORIGIN_ERROR = "execution requires the compatible installed custom codec package"
_CODEC_SOURCE_FILES = _LIMITS["codec_source_files"]
_OBJECT_OMITTED = object()
_MATERIALIZATION_STATUSES = (
    "pending", "in_flight", "retry_waiting", "held", "failed", "succeeded",
)
_MATERIALIZATION_UNKNOWN = (
    "; outcome unknown, inspect materialization before taking further action"
)
_MATERIALIZATION_STAGING_DIAGNOSTIC = (
    "materialization output staging failed in the local artifact store"
)
_CANCEL_DISPOSITIONS = ("cancelled_before_dispatch", "held", "already_accepted")
_RUN_CANCEL_DISPOSITIONS = (*_CANCEL_DISPOSITIONS, "exclusion_released")
_RUN_CANCEL_OUTCOMES = ("cancelled", "unresolved", "partially_completed", "already_completed")
_NATIVE = Path(__file__).with_name("_bin") / "flow-local"
_DISTRIBUTION = "rflow"
_ENVIRONMENT_LIMIT = 2048
# Match the native PreviewEnvironment token grammars.
_ENVIRONMENT_TOKEN = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,126}[A-Za-z0-9])?")
_ENVIRONMENT_PYTHON_VERSION = re.compile(r"[0-9][A-Za-z0-9._+]{0,127}")
# Installed wheels carry normalized PEP 440 versions. Bound and validate the
# header before exporting it: metadata can be missing or contain arbitrary text.
_DISTRIBUTION_VERSION = re.compile(
    r"(?:[0-9]+!)?[0-9]+(?:\.[0-9]+)*(?:(?:a|b|rc)[0-9]+)?"
    r"(?:\.post[0-9]+)?(?:\.dev[0-9]+)?(?:\+[a-z0-9]+(?:\.[a-z0-9]+)*)?"
)


class LocalCommandError(RuntimeError):
    """A native command could not provide a usable result."""


class LocalRunIncomplete(LocalCommandError):
    """A run reported work that has not succeeded, possibly awaiting a retry.

    ``report`` is the decoded run report, the value a successful call would
    have returned, with every task's state. ``returncode`` is 1, the exit
    status of the matching ``rflow`` command.
    """

    def __init__(self, report):
        self.report = report
        self.returncode = 1
        super().__init__("local run did not succeed; see the report")


class RetryTask(Exception):
    """Explicitly classify a task failure as safe to retry if it opted in."""


# The engine's longest delay: 30 days.
_MAX_RETRY_AFTER_MS = 30 * 24 * 60 * 60 * 1000


def _retry_after_ms(value, now=None):
    """Milliseconds of a ``Retry-After``: a number of seconds (an int, a
    float or its text) or an HTTP-date, from ``now`` (an aware datetime; the
    current time when None). At most 30 days; a date in the past is 0.
    ``None`` for no value and for one that is neither."""
    import email.utils
    import math

    if value is None or type(value) is bool:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("ascii")
        except UnicodeDecodeError:
            return None
    seconds = None
    if isinstance(value, (int, float)):
        seconds = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text, re.ASCII):
            seconds = float(text)
        else:
            try:
                at = email.utils.parsedate_to_datetime(text)
            except (TypeError, ValueError, IndexError):
                return None
            if at.tzinfo is None:
                at = at.replace(tzinfo=datetime.timezone.utc)
            if now is None:
                now = datetime.datetime.now(datetime.timezone.utc)
            seconds = (at - now).total_seconds()
    if seconds is None or math.isnan(seconds):
        return None
    seconds = min(max(seconds, 0.0), _MAX_RETRY_AFTER_MS / 1000)
    return min(math.ceil(seconds * 1000), _MAX_RETRY_AFTER_MS)


class Throttled(Exception):
    """The service this task calls asked it to slow down (an HTTP 429).

    Raise it from a task on a project target. ``retry_after`` is what the
    service asked for: seconds (a number or its text) or a raw
    ``Retry-After`` header value, which may be an HTTP-date; a value that is
    neither is ignored. ``retry_after_ms`` is that delay in milliseconds, or
    ``None``.

    A task that is a member of a named limit (``limits:`` in the project
    file) is run again later by the limit's ``on-throttle`` policy, no
    earlier than ``retry_after``; the wait uses none of the task's own
    ``retry`` budget, and the limit is paused until then, so no other
    member starts meanwhile. A task under no limit is retried only when it
    declares ``retry``, as for ``RetryTask``, no earlier than
    ``retry_after``.
    """

    def __init__(self, message=None, *, retry_after=None):
        super().__init__(*(() if message is None else (message,)))
        self.retry_after = retry_after
        self.retry_after_ms = _retry_after_ms(retry_after)


class _Pacer:
    """One exclusive limit of the attempt: the units its body spends, spaced
    on the monotonic clock. ``interval`` and the times are nanoseconds."""

    __slots__ = ("interval", "jitter", "burst", "lock", "next", "units", "last", "waited")

    def __init__(self, interval_ms, jitter, burst):
        import threading

        self.interval = interval_ms * 1_000_000
        self.jitter = jitter
        self.burst = burst
        self.lock = threading.Lock()
        # The time the rate has reached: a unit is due `burst - 1` intervals
        # before it, as the deployment counts.
        self.next = 0
        self.units = 0
        self.last = 0
        self.waited = 0

    def _step(self):
        if not self.jitter:
            return self.interval
        # Not the task's own random sequence.
        share = int.from_bytes(os.urandom(4), "big") / 2**32
        return self.interval + int(self.interval * self.jitter / 100 * share)

    def spend(self):
        import time

        # One caller at a time: threads take their units in turn.
        with self.lock:
            now = time.monotonic_ns()
            if self.units:
                due = self.next - (self.burst - 1) * self.interval
                while now < due:
                    time.sleep((due - now) / 1_000_000_000)
                    arrived = time.monotonic_ns()
                    self.waited += arrived - now
                    now = arrived
                    # A body whose worker ended spends nothing more.
                    _worker_alive()
            # The first call is the unit the dispatch itself counts.
            self.next = max(self.next, now) + self._step()
            self.units += 1
            self.last = now


# Set by the engine worker's child for the one attempt it runs: the named
# limits its dispatch holds ({NAME: _Pacer, or None for a shared limit}), the
# worker's process id and the child's own.
_HELD_LIMITS = None
_WORKER_PID = None
_BODY_PID = None


def _worker_alive():
    if _WORKER_PID is not None and os.getppid() != _WORKER_PID:
        raise SystemExit(
            "LIMIT_WORKER_GONE: the worker that started this task ended, so its limits are "
            "no longer held; the task stops here"
        )


def _limit_units():
    """What the attempt's body spent of each limit it called ``limit`` for:
    ``{NAME: {"units", "age_ms", "waited_ms"}}``, for the worker's reply."""
    import time

    now = time.monotonic_ns()
    return {
        name: {
            "units": pacer.units,
            "age_ms": max(0, now - pacer.last) // 1_000_000,
            "waited_ms": pacer.waited // 1_000_000,
        }
        for name, pacer in sorted((_HELD_LIMITS or {}).items())
        if pacer is not None and pacer.units
    }


def limit(name):
    """Wait until this task may make one more call under the limit ``name``.

    Call it in a task body before each call to the service a named limit
    (``limits:`` in the project file) protects. The task must be a member
    of the limit, and the limit must have ``slots: 1``: the running task is
    then its only holder and spaces its own calls by the limit's ``rate``,
    ``burst`` and ``jitter``, waiting in this call for as long as needed.
    The first call returns at once: it is the one unit that starting the
    task already counted. A task that never calls ``limit`` counts that one
    unit. The wait is local; no call reaches the deployment's store. When
    the task ends, the deployment starts the next member no sooner than
    the rate allows after this task's last call. Calls from several
    threads are spaced in turn. A limit without a ``rate`` spaces nothing.

    Raises ``RuntimeError`` whose message starts with ``LIMIT_NOT_HELD``
    when this task is not running as a member of ``name`` (or the call is
    made in a process the task started, not in the task itself), and with
    ``LIMIT_SHARED`` when the limit's ``slots`` is not 1. ``rflow project
    plan`` reports both for a literal name before anything runs. Raises
    ``SystemExit`` (``LIMIT_WORKER_GONE``) when the worker that started
    the task has ended: the task then holds no limit and must stop.
    """
    if type(name) is not str:
        raise TypeError("limit takes the name of a limit as a string")
    held = _HELD_LIMITS
    # A process the task started has its own clock and counts: only the
    # task's own process paces.
    if held is None or name not in held or os.getpid() != _BODY_PID:
        raise RuntimeError(
            f"LIMIT_NOT_HELD: this task does not hold the limit {name}; add the task or one of "
            f"its groups to limits.{name} in the project file and run it on a project target"
        )
    pacer = held[name]
    if pacer is None:
        raise RuntimeError(
            f"LIMIT_SHARED: the limit {name} admits more than one task at a time, so a task "
            f"cannot pace its own calls by it; set limits.{name}.slots to 1"
        )
    _worker_alive()
    pacer.spend()


_SOURCE_CURSOR_LIMIT = 3072
_SOURCE_DOCUMENT_LIMIT = 4096
_SOURCE_SCHEMA_FIELDS = 4096


class _SourceDefault:
    """What ``source(...)`` evaluates to in a module: the planner reads the
    call, and the worker replaces the default with the task's ``Source``."""

    __slots__ = ("name",)

    def __init__(self, name):
        self.name = name

    def __repr__(self):
        return "source()" if self.name is None else f"source({self.name!r})"


def source(name=None):
    """Declare, as a task parameter's default, the source the task captures from.

    ``def extract(src=source("orders")): ...`` makes ``extract`` a capturing
    task: its parameter receives a ``Source`` with the cursor of the source's
    last accepted poll, and its body returns ``src.batch(value, ...)`` or
    ``src.empty(...)``. Without a name the source is ``FLOW.TASK`` of the
    run's registered flow. One poll of a source runs at a time: a second
    waits for the first to complete and then reads its cursor. YAML:
    ``inputs: {src: {source: orders}}``.
    """
    if name is not None and (type(name) is not str or not 1 <= len(name) <= 128):
        raise TypeError("source takes the name of a source as a string of 1 to 128 characters")
    return _SourceDefault(name)


class _Capture:
    """A capturing body's result: its value (a batch) and what it polled."""

    __slots__ = ("coverage", "value", "cursor", "range", "gap", "schema")

    def __init__(self, coverage, value, cursor, range, gap, schema):
        self.coverage, self.value = coverage, value
        self.cursor, self.range, self.gap, self.schema = cursor, range, gap, schema

    def reply(self):
        reply = {"coverage": self.coverage}
        for field in ("cursor", "range", "gap", "schema"):
            if getattr(self, field) is not None:
                reply[field] = getattr(self, field)
        return reply


def _source_document(value, what):
    if value is None:
        return None
    if type(value) is not dict:
        raise TypeError(f"{what} is a dict of JSON values")
    text = json.dumps(value, sort_keys=True, separators=(",", ":"))
    if len(text) > _SOURCE_DOCUMENT_LIMIT:
        raise ValueError(f"{what} is at most {_SOURCE_DOCUMENT_LIMIT} bytes of JSON")
    return value


def _source_schema(schema):
    if schema is None:
        return None
    pairs = list(schema.items()) if type(schema) is dict else schema
    if (
        type(pairs) not in (list, tuple) or not 1 <= len(pairs) <= _SOURCE_SCHEMA_FIELDS
        or not all(
            type(pair) in (list, tuple) and len(pair) == 2
            and all(type(part) is str and 1 <= len(part) <= 1024 for part in pair)
            for pair in pairs
        )
        or len({name for name, _ in pairs}) != len(pairs)
    ):
        raise TypeError(
            "schema is a dict (or list of pairs) of distinct field names to type names"
        )
    return [list(pair) for pair in pairs]


class Source:
    """The source a capturing task polls, as its claim read it.

    ``name`` is the source's name, ``revision`` the number of polls and
    resets accepted so far (0 before the first) and ``cursor`` the text the
    last one left (``None`` before the first). The body returns
    ``batch(...)`` with what it read or ``empty(...)`` when nothing was new;
    either may advance the cursor.
    """

    __slots__ = ("name", "revision", "cursor")

    def __init__(self, name, revision, cursor):
        self.name, self.revision, self.cursor = name, revision, cursor

    def __repr__(self):
        return f"Source({self.name!r}, revision={self.revision}, cursor={self.cursor!r})"

    def _capture(self, coverage, value, cursor, range, gap, schema):
        if cursor is None:
            cursor = self.cursor
        if cursor is not None and (
            type(cursor) is not str or len(cursor.encode()) > _SOURCE_CURSOR_LIMIT
        ):
            raise TypeError(f"cursor is a string of at most {_SOURCE_CURSOR_LIMIT} bytes")
        return _Capture(
            coverage, value, cursor, _source_document(range, "range"),
            _source_document(gap, "gap"), _source_schema(schema),
        )

    def batch(self, value, *, cursor=None, range=None, schema=None, gap=None):
        """The task's result for a poll that read something: ``value`` is
        what the task returns (its output, or its assets), ``cursor`` where
        the next poll starts (unchanged when omitted), ``range`` a JSON
        dict naming what was read, ``schema`` the fields read (``{name:
        type}``) and ``gap`` a JSON dict naming what the source lost."""
        return self._capture("batch", value, cursor, range, gap, schema)

    def empty(self, *, cursor=None, range=None, schema=None, gap=None):
        """The task's result for a poll that found nothing new: no output
        is written, the poll is recorded ``covered``."""
        return self._capture("empty", None, cursor, range, gap, schema)


# The worker compares by identity, never by equality or truthiness.
COMPLETED_EMPTY = object()
"""Marker a task returns to record that one declared asset is intentionally empty.

Return it from a standalone task that declares exactly one unpartitioned asset
key, or as the value of the pinned key in the dict an ``empty_asset``
materialization returns. Success records a ``completed_empty`` commit with no
artifact. The worker compares by identity; ``None`` and empty bytes do not count.
"""


class AssetResult:
    """The result of a task that declares assets, on ``rflow run``.

    ``outputs`` maps produced declared asset keys to values: every declared
    key, or for a subsettable task a nonempty subset (the rest stay
    unfilled). A value may be any value the default codec stores, or
    ``EMPTY``.
    ``checks`` maps declared check names over produced keys to ``True``
    (pass), ``False`` (fail) or ``"error"`` (could not be evaluated). A
    declared check without a result is recorded as not run, never as passing.
    A check verdict never fails the task. Returning bytes (one declared key)
    or a dict of keys to bytes is the same as an ``AssetResult`` without checks.
    """

    __slots__ = ("outputs", "checks")

    def __init__(self, outputs, checks=None):
        self.outputs = outputs
        self.checks = {} if checks is None else checks

    def __repr__(self):
        return f"AssetResult(outputs={sorted(self.outputs)!r}, checks={self.checks!r})"


class _Empty:
    """``EMPTY``: return it as an asset's value, or one partition's, from a
    task that declares assets, and the slice is recorded as intentionally
    empty (accepted evidence that it has no value) instead of being
    materialized. A consumer then receives the slice as absent, not
    missing."""

    __slots__ = ()
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self):
        return "EMPTY"

    def __reduce__(self):
        return (_Empty, ())

    def __bool__(self):
        return False


EMPTY = _Empty()
"""Return it as an asset's value, or as one partition's, from a
task that declares assets: the slice is recorded as intentionally empty
(``coverage`` ``empty``), accepted evidence that it has no value, instead of
being materialized. A task that reads the asset then receives the slice as
absent (``Slices.empty``; ``None`` for an unpartitioned asset), not missing.
"""


class _Unchanged:
    """``UNCHANGED``: see the module constant."""

    __slots__ = ()
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self):
        return "UNCHANGED"

    def __reduce__(self):
        return (_Unchanged, ())


UNCHANGED = _Unchanged()
"""Return it as an unpartitioned asset's value (or a plain output's) from a
task whose success changed nothing there, typically a load that found
every row already applied: the success is accepted with no value and no
new materialization of that output, and the versions its consumer ports
read are still confirmed.
"""


class Batch:
    """One version a consumer port delivers: its partition ``key`` (``""``
    for an unpartitioned asset), the ``commit`` that materialized it, when
    it was accepted (``accepted_at``, a UTC datetime) and its ``value``,
    decoded when first read."""

    __slots__ = ("_key", "_commit", "_accepted_at_ms", "_load", "_value", "_loaded")

    def __init__(self, value=None, *, key="", commit=None, accepted_at_ms=None):
        self._key, self._commit, self._accepted_at_ms = key, commit, accepted_at_ms
        self._load, self._value, self._loaded = None, value, True

    @classmethod
    def _of(cls, key, commit, accepted_at_ms, load):
        batch = cls(key=key, commit=commit, accepted_at_ms=accepted_at_ms)
        batch._load, batch._loaded = load, False
        return batch

    @property
    def key(self):
        return self._key

    @property
    def commit(self):
        return self._commit

    @property
    def accepted_at(self):
        if self._accepted_at_ms is None:
            return None
        return _utc(self._accepted_at_ms / 1000)

    @property
    def value(self):
        if not self._loaded:
            self._value, self._loaded = self._load(), True
        return self._value

    def __repr__(self):
        return f"Batch(key={self._key!r}, commit={self._commit!r})"


class Batches(Sequence):
    """What a consumer port (``ASSET.unconsumed()``) delivers: the oldest
    versions of the asset its consumer has not consumed yet, in arrival
    order, as ``Batch`` items. ``operation_id`` is the same on every
    attempt of the invocation: write it to the destination in the same
    transaction as the data so a repeated attempt can find it there.

    A success confirms every batch; ``confirm(count)`` confirms only the
    first ``count`` (the rest are pending again), with an optional
    ``changed_rows`` and ``receipt`` (the destination's own transaction id,
    at most 512 bytes). A failure confirms none.

    Build one by hand to call a task function directly:
    ``Batches([rows_1, rows_2])``.
    """

    __slots__ = ("_items", "_consumer", "_operation", "_sequence", "_confirmed")

    def __init__(self, values=(), *, consumer=None, operation_id=None, sequence=None):
        self._items = tuple(
            value if type(value) is Batch else Batch(value) for value in values
        )
        self._consumer, self._operation, self._sequence = consumer, operation_id, sequence
        self._confirmed = None

    @property
    def consumer(self):
        return self._consumer

    @property
    def operation_id(self):
        return self._operation

    @property
    def sequence(self):
        return self._sequence

    def __getitem__(self, index):
        return self._items[index]

    def __len__(self):
        return len(self._items)

    def values(self):
        """Every batch's value, in delivery order."""
        return [batch.value for batch in self._items]

    def confirm(self, count=None, *, changed_rows=None, receipt=None):
        """Confirm the first ``count`` batches (all by default) when the
        task succeeds."""
        if count is not None and (type(count) is not int or not 0 <= count <= len(self._items)):
            raise ValueError(f"confirm count is 0 to {len(self._items)}")
        if changed_rows is not None and (type(changed_rows) is not int or changed_rows < 0):
            raise ValueError("changed_rows is a count of 0 or more")
        if receipt is not None and (
            type(receipt) is not str or not receipt or len(receipt.encode()) > 512
        ):
            raise ValueError("receipt is a nonempty text of at most 512 bytes")
        self._confirmed = {
            field: value for field, value in (
                ("count", count), ("changed_rows", changed_rows), ("receipt", receipt),
            ) if value is not None
        }

    def __repr__(self):
        return f"Batches({len(self._items)} of {self._consumer or 'a consumer'})"


def _utc(seconds):
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc)


class Slices(Mapping):
    """The slices of a partitioned asset a task parameter reads
    (``ASSET.data()``): an ordered, read-only mapping of partition key to
    value, in partition order, each value decoded when first read.

    Only slices with a value are items. ``missing`` lists the keys that had
    no record (only under ``missing="allow"``); ``empty`` the keys recorded
    intentionally empty (``EMPTY``), which are absent, not missing.
    ``window(key)`` is a time partition's ``(start, end)`` as UTC datetimes
    (``None`` for another domain); ``within(key)`` the slices inside the
    window of the task's own partition ``key`` (an hourly input of a daily
    task: ``hours.within("2024-11-03")``).

    Build one by hand to call a task function directly:
    ``Slices({"2024-01-01": 3})``.
    """

    __slots__ = ("_asset", "_values", "_loaders", "_windows", "_missing", "_empty", "_outputs")

    def __init__(self, values=None, *, missing=(), empty=(), windows=None, asset=None):
        values = dict(values or {})
        if not all(type(key) is str for key in values):
            raise TypeError("Slices keys are partition keys (str)")
        self._asset = asset
        self._values = values
        self._loaders = {}
        self._windows = dict(windows or {})
        self._missing = tuple(missing)
        self._empty = tuple(empty)
        self._outputs = {}

    @classmethod
    def _of(cls, asset, entries, loaders, windows, missing, empty, outputs):
        out = cls(asset=asset, missing=missing, empty=empty, windows=windows)
        out._values = dict.fromkeys(entries, _UNREAD)
        out._loaders = loaders
        out._outputs = outputs
        return out

    @property
    def asset(self):
        """The asset key, or ``None`` for slices built by hand."""
        return self._asset

    @property
    def missing(self) -> tuple:
        return self._missing

    @property
    def empty(self) -> tuple:
        return self._empty

    def __getitem__(self, key):
        value = self._values[key]
        if value is _UNREAD:
            value = self._loaders.pop(key)()
            self._values[key] = value
        return value

    def __iter__(self):
        return iter(self._values)

    def __len__(self):
        return len(self._values)

    def window(self, key):
        found = self._windows.get(key)
        return None if found is None else (_utc(found[0]), _utc(found[1]))

    def within(self, key):
        """The slices whose window lies inside the window of the task's own
        output partition ``key``, as ``Slices``."""
        bounds = self._outputs.get(key)
        if bounds is None:
            raise KeyError(f"{key!r} is not a time partition this task produces")
        inside = [
            item for item in self._values
            if item in self._windows
            and self._windows[item][0] >= bounds[0] and self._windows[item][1] <= bounds[1]
        ]
        out = Slices._of(
            self._asset, inside,
            {item: self._loaders[item] for item in inside if item in self._loaders},
            {item: self._windows[item] for item in inside}, (), (), self._outputs,
        )
        for item in inside:
            if self._values[item] is not _UNREAD:
                out._values[item] = self._values[item]
        out._missing = tuple(
            item for item in self._missing if item in self._windows
            and self._windows[item][0] >= bounds[0] and self._windows[item][1] <= bounds[1]
        )
        out._empty = tuple(
            item for item in self._empty if item in self._windows
            and self._windows[item][0] >= bounds[0] and self._windows[item][1] <= bounds[1]
        )
        return out

    def __repr__(self):
        name = "" if self._asset is None else f"{self._asset}: "
        return f"Slices({name}{list(self._values)!r}, missing={list(self._missing)!r})"


_UNREAD = object()
# The task's own partitions during an attempt: asset key -> (keys, windows).
_PARTITIONS = {}
# The run's resolved selection during an attempt of a run that pins
# partition domains: {"domains": {domain: resolved}, "assets": {asset:
# (domain, resolved)}}, where resolved is (keys, windows), a refusal's
# message, or None for a domain the run does not select.
_SELECTION = None


def _selected(name, resolved, what):
    if resolved is None:
        raise LookupError(f"{what}: the run did not select partition domain {name}")
    if type(resolved) is str:
        raise LookupError(f"{what}: {resolved}")
    return resolved


def _partition_asset(asset):
    from ._partitions import Partitions

    if isinstance(asset, Partitions):
        key = asset.name
    else:
        key = asset.key if isinstance(asset, (AssetView, AssetData)) else asset
    if type(key) is not str:
        raise TypeError(
            "partition_keys takes an asset(...) declaration, an asset key or a partition "
            "domain (its name or declaration)"
        )
    found = _PARTITIONS.get(key)
    if found is not None:
        return key, found
    selection = _SELECTION
    if selection is not None and key in selection["assets"]:
        domain, resolved = selection["assets"][key]
        if resolved is None:
            raise LookupError(
                f"asset {key} is partitioned by {domain}, and the run did not select "
                f"partition domain {domain}"
            )
        return key, _selected(domain, resolved, f"asset {key}")
    if selection is not None and key in selection["domains"]:
        return key, _selected(key, selection["domains"][key], f"partition domain {key}")
    if selection is None:
        raise LookupError(
            f"{key} is not a partitioned asset this task produces, and the run selects no "
            "partitions"
        )
    raise LookupError(
        f"{key} is neither a partition domain the run pins nor a partitioned asset of its flow"
    )


def partition_keys(asset) -> tuple:
    """The partition keys of the current run, in partition order, for
    ``asset``: an ``asset(...)`` declaration or its key, or a partition
    domain (its name, such as ``"sources"``, or its declaration).

    In a task that records the partitioned asset, these are the partitions
    the attempt produces. In any task of a run that selects partitions,
    they are the run's selection: the domain's selected keys at the
    membership pinned when the run was submitted (``--partitions all``
    resolved then), and an asset's are those keys within its extent, the
    keys a task that records it produces. Nothing is declared for it. A
    domain the run did not select raises ``LookupError``."""
    return tuple(_partition_asset(asset)[1][0])


def partition_window(asset, key):
    """The ``(start, end)`` of partition ``key`` of ``asset`` (as
    ``partition_keys`` takes it) in the current run, as UTC datetimes;
    ``None`` for a domain without windows (static, dynamic, multi)."""
    name, (keys, windows) = _partition_asset(asset)
    if key not in keys:
        raise KeyError(f"{key!r} is not a partition of {name} in this attempt")
    found = windows[keys.index(key)]
    return None if found is None else (_utc(found[0]), _utc(found[1]))


def _distribution_version():
    # Imported here: it costs every task attempt's child about 10 ms to load
    # and is read only by diagnostics and codec pinning.
    from importlib import metadata

    try:
        versions = metadata.metadata(_DISTRIBUTION).get_all("Version")
    except (metadata.PackageNotFoundError, OSError, ValueError):
        return "unknown"
    if versions is not None and len(versions) == 1:
        version = versions[0]
        if (
            type(version) is str
            and len(version) <= 128
            and _DISTRIBUTION_VERSION.fullmatch(version)
        ):
            return version
    return "unknown"


def environment(*, db=None):
    """Return v1 diagnostics as a JSON-ready dict, without running or admitting work.

    With no database, describe this installation. Its distribution version is
    ``"unknown"`` when installed version metadata is missing or invalid.
    With an existing SQLite database, read the retained launch report for a
    fresh unconfigured run. This does not need the original source or
    artifact store. The report is diagnostic, not used for admission or as
    per-attempt provenance.
    """
    if db is not None:
        return _retained_environment(db)
    try:
        # Use just the OS and machine fields. Avoid platform.uname() fallbacks
        # that may probe hostnames, environment variables or system commands.
        system_info = os.uname()
        system, machine = system_info.sysname, system_info.machine
    except (AttributeError, OSError):
        system = machine = "unknown"
    return {
        "version": 1,
        "python": {
            "implementation": platform.python_implementation(),
            "version": platform.python_version(),
        },
        "platform": {"system": system or "unknown", "machine": machine or "unknown"},
        "distribution": {"name": _DISTRIBUTION, "version": _distribution_version()},
    }


def _valid_environment(report):
    if not _version_one(report) or report.keys() != {
        "version", "python", "platform", "distribution"
    }:
        return False
    for section, keys in (
        ("python", {"implementation", "version"}),
        ("platform", {"system", "machine"}),
        ("distribution", {"name", "version"}),
    ):
        fields = report[section]
        if type(fields) is not dict or fields.keys() != keys or not all(
            type(value) is str and 0 < len(value) <= 128
            for value in fields.values()
        ):
            return False
    version = report["distribution"]["version"]
    python = report["python"]
    platform_tokens = (python["implementation"], *report["platform"].values())
    return (
        all(
            _ENVIRONMENT_TOKEN.fullmatch(value) and ".." not in value
            for value in platform_tokens
        )
        and _ENVIRONMENT_PYTHON_VERSION.fullmatch(python["version"]) is not None
        and ".." not in python["version"]
        and report["distribution"]["name"] == _DISTRIBUTION
        and (version == "unknown" or _DISTRIBUTION_VERSION.fullmatch(version) is not None)
    )


def _retained_environment(db):
    try:
        result = _native((["inspect-environment", "--db", _db_path(db)], None), capture=True)
    except (OSError, UnicodeError):
        raise LocalCommandError(
            "cannot resolve database path for environment inspection"
        ) from None
    if result.returncode != 0:
        raise LocalCommandError("no usable retained launch environment report")
    try:
        if type(result.stdout) is not bytes or len(result.stdout) > _ENVIRONMENT_LIMIT:
            raise ValueError
        report = _decode(result.stdout)
        if not _valid_environment(report):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(
            "local engine returned an invalid launch environment report"
        ) from None
    return report


class _Defer:
    def __init__(self, delay_ms, checkpoint):
        self.delay_ms = delay_ms
        self.checkpoint = checkpoint


def defer(*, delay_ms, checkpoint):
    """Return a cooperative end from a dispatch of a checkpoint_v1 task.

    Use in a task declaring ``deferral="checkpoint_v1"``. Pass a delay of
    1 ms to 30 days and the checkpoint as bytes: at most 16 KiB, stored with
    the run, or up to 1 MiB where an artifact store holds it. The next dispatch starts no earlier than the delay and receives
    exactly those bytes as its ``checkpoint``. The engine validates the
    request after the task returns; an invalid request fails the attempt.
    """
    return _Defer(delay_ms, checkpoint)


def _frozen(value):
    """A read-only copy of a decoded JSON value: objects become read-only
    mappings and arrays tuples."""
    if type(value) is dict:
        return MappingProxyType({key: _frozen(item) for key, item in value.items()})
    if type(value) is list:
        return tuple(_frozen(item) for item in value)
    return value


def _thawed(value):
    if isinstance(value, MappingProxyType):
        return {key: _thawed(item) for key, item in value.items()}
    if type(value) is tuple:
        return [_thawed(item) for item in value]
    return value


class RunContext:
    """Which run, flow, task and attempt is running, and why the run
    started, as ``run_context()`` returns it.

    Every attempt has four identity attributes, from the engine: ``run``
    (the run id), ``flow`` (the registered flow the run was submitted as,
    such as ``etl.orders``, or ``None`` for a run of a flow file given to
    ``rflow run FILE``), ``task`` (the task's name) and ``attempt`` (this
    dispatch's number in the task, from 1; each retry and each re-entry
    after ``defer`` is a new dispatch). ``(run, task)`` names the task's
    work in this run across all its dispatches, such as an idempotency key
    for an external system.

    Every other attribute is one field of the run's stored context,
    read-only, with the JSON type the context stores it as, or ``None``
    when the context does not hold it:
    ``automation`` (the
    automation's name), ``kind`` (``"schedule"``, ``"sensor"``,
    ``"condition"`` or ``"backfill"``), ``key`` (the request key, such as a
    tick instant or a backfill member), ``scheduled_at`` and ``interval``
    (``{"start", "end"}``) for a schedule tick, each instant a UTC string such
    as ``"2026-12-03T00:00:00Z"`` (``datetime.fromisoformat`` reads it as a
    timezone-aware ``datetime``), ``upstream``
    (``{"flow", "run", "outcome"}``) for a run condition, ``params`` (a
    mapping: ``--param`` values of a manual run, a sensor's or backfill's
    parameters), ``partitions`` (the run's partition request as submitted,
    ``{domain: "all" | {"keys": [...]} | {"range": [first, last]}}``; use
    ``partition_keys`` for the resolved keys) and, for a sensor
    evaluation, ``cursor`` and ``cursor_revision``. Objects are read-only
    mappings and arrays tuples;
    ``as_dict()`` returns a fresh plain copy of the stored context
    document, ``{}`` for a run without one; the identity is not part of it.
    """

    __slots__ = ("_fields", "_identity")
    _NAMES = ("automation", "kind", "key", "scheduled_at", "interval", "upstream", "params",
              "partitions", "cursor", "cursor_revision")
    _IDENTITY = ("run", "flow", "task", "attempt")

    def __init__(self, document, *, run=None, flow=None, task=None, attempt=None):
        if type(document) is not dict:
            raise TypeError("a run context is a JSON object")
        object.__setattr__(self, "_fields", _frozen(document))
        object.__setattr__(self, "_identity",
                           {"run": run, "flow": flow, "task": task, "attempt": attempt})

    def __getattr__(self, name):
        if name in RunContext._IDENTITY:
            return self._identity[name]
        if name in RunContext._NAMES:
            return self._fields.get(name)
        raise AttributeError(name)

    def __setattr__(self, name, value):
        raise AttributeError("a run context is read-only")

    def as_dict(self):
        """The stored context document as a new plain ``dict`` (``{}`` for a
        run without one)."""
        return _thawed(self._fields)

    def __eq__(self, other):
        return (type(other) is RunContext and self._fields == other._fields
                and self._identity == other._identity)

    __hash__ = None

    def __repr__(self):
        identity = ", ".join(f"{name}={value!r}" for name, value in self._identity.items())
        return f"RunContext({self.as_dict()!r}, {identity})"


# Set by the engine worker's child for the one attempt it runs.
_RUN_CONTEXT = None


def run_context():
    """Return the current attempt's ``RunContext``, or ``None`` outside one.

    Call it in a task body. Every attempt receives one, whatever started
    the run, and nothing is declared for it; a task that never calls it is
    unaffected. ``run``, ``flow``, ``task`` and ``attempt`` say which
    dispatch this is: ``f"{ctx.run}.{ctx.task}"`` is the same in every
    dispatch of the task in the run and differs in every other run, so it
    serves as the idempotency key of work the task starts elsewhere; see
    "Start an external job and wait for it" in the runbooks. ``attempt``
    counts the task's dispatches from 1.

    The other fields say why the run started; they are ``None`` when the
    run has no such field, as in a plain ``rflow run`` without
    ``--param``. A run that an automation started (a schedule tick, a
    sensor or condition request, a backfill member) or that was submitted
    with ``--param KEY=VALUE`` or ``--partition(s)`` has a stored context:
    ``automation``, ``kind`` (``schedule``, ``sensor``, ``condition`` or
    ``backfill``), ``key``, ``scheduled_at``, ``interval`` (``start`` and
    ``end``), ``upstream``, ``params``, ``partitions`` (the partition
    request, unresolved), ``cursor`` and ``cursor_revision``;
    ``as_dict()`` returns a mutable copy of that document (``{}`` without
    one). A manual submission's context holds only ``params`` (each value
    a string) and ``partitions``. The stored context is fixed when the run
    is created and every attempt of every task of the run reads the same
    one. Code that tested ``run_context() is None`` to detect a run without
    a context tests ``not run_context().as_dict()`` instead.
    """
    return _RUN_CONTEXT


# Bounds of one evaluation, as the engine checks them.
_EVALUATION_REQUESTS = 256
_CURSOR_BYTES = 3072
_REQUEST_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_EVALUATOR_KEY = re.compile(r"eval-[0-9]+")
_FLOW_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_SENSOR_EVERY = re.compile(r"[1-9][0-9]{0,8}(?:s|m|h|d|w)")


def _canonical_json(value, what):
    """Canonical JSON text of a JSON value (sorted keys, no spaces)."""
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                          allow_nan=False)
    except (TypeError, ValueError):
        raise TypeError(f"{what} must be JSON: null, booleans, numbers, strings, lists and "
                        "objects with string keys") from None


class RunRequest:
    """One run a sensor asks for: a run of flow ``flow`` keyed ``key``.

    ``key`` names the work (a file name, an object version): the same key
    is requested once, so a sensor that sees the same file twice makes one
    run, and the same key with other ``params`` is refused as a conflict.
    ``params`` is a JSON object the run reads as ``run_context().params``.
    A key is 1 to 64 letters, digits, ``_``, ``.``, ``:`` or ``-``; keys
    ``eval-N`` are the sensor's own.

    ``partitions`` selects the run's partitions, by domain:
    ``{"customers": ["acme"]}``, ``{"daily": {"range": ["2024-03-01",
    "2024-03-07"]}}`` or ``{"customers": "all"}``. A key the same
    evaluation discovers is a member when the run starts.
    """

    __slots__ = ("flow", "key", "params", "partitions")

    def __init__(self, flow, *, key, params=None, partitions=None):
        if type(flow) is not str or not _FLOW_NAME.fullmatch(flow):
            raise ValueError("RunRequest flow must be a flow name")
        if type(key) is not str or not _REQUEST_KEY.fullmatch(key) or _EVALUATOR_KEY.fullmatch(key):
            raise ValueError("RunRequest key must be 1 to 64 letters, digits, _ . : or -, "
                             "and not eval-N")
        params = {} if params is None else params
        if type(params) is not dict:
            raise TypeError("RunRequest params must be a dict")
        _canonical_json(params, "RunRequest params")
        object.__setattr__(self, "flow", flow)
        object.__setattr__(self, "key", key)
        object.__setattr__(self, "params", params)
        object.__setattr__(self, "partitions", _selection(partitions))

    def __setattr__(self, name, value):
        raise AttributeError("a RunRequest is read-only")

    def __eq__(self, other):
        return (type(other) is RunRequest
                and (self.flow, self.key, self.params, self.partitions)
                == (other.flow, other.key, other.params, other.partitions))

    __hash__ = None

    def __repr__(self):
        partitions = "" if self.partitions is None else f", partitions={self.partitions!r}"
        return f"RunRequest({self.flow!r}, key={self.key!r}, params={self.params!r}{partitions})"


_PARTITION_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_PARTITION_SLICE = re.compile(r"(?=.{1,128}$)[A-Za-z0-9_.:-]+(?:\|[A-Za-z0-9_.:-]+)*")
_DOMAIN_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,63}")
_EVALUATION_DOMAINS = 16
_MEMBERSHIP_KEYS = 256


def _keys(value, what, *, slices=False):
    pattern = _PARTITION_SLICE if slices else _PARTITION_KEY
    if type(value) not in (list, tuple) or not value:
        raise ValueError(f"{what} is a nonempty list of partition keys")
    for key in value:
        if type(key) is not str or not pattern.fullmatch(key):
            raise ValueError(f"{what}: {key!r} is not a partition key (letters, digits, "
                             "_ . : or -)")
    return list(value)


def _selection(partitions):
    """A RunRequest's ``partitions`` as the engine's canonical selection:
    domains sorted, a key list sorted and deduplicated."""
    if partitions is None:
        return None
    if type(partitions) is not dict or not partitions:
        raise TypeError("RunRequest partitions is a dict of domain selections")
    out = {}
    for domain, selection in partitions.items():
        if type(domain) is not str or not _DOMAIN_NAME.fullmatch(domain):
            raise ValueError(f"RunRequest partitions: {domain!r} is not a domain name")
        what = f"RunRequest partitions[{domain!r}]"
        if selection == "all":
            out[domain] = "all"
        elif type(selection) in (list, tuple):
            out[domain] = {"keys": sorted(set(_keys(selection, what, slices=True)))}
        elif type(selection) is dict and set(selection) == {"keys"}:
            out[domain] = {"keys": sorted(set(_keys(selection["keys"], what, slices=True)))}
        elif type(selection) is dict and set(selection) == {"range"}:
            bounds = _keys(selection["range"], what, slices=True)
            if len(bounds) != 2:
                raise ValueError(f"{what}: range is [FIRST, LAST]")
            out[domain] = {"range": bounds}
        else:
            raise ValueError(f'{what} is a list of keys, {{"range": [FIRST, LAST]}} or "all"')
    return {domain: out[domain] for domain in sorted(out)}


def _membership(changes, what):
    """``discoveries`` or ``retirements``: ``{domain: [key, ...]}``."""
    if changes is None:
        return {}
    if type(changes) is not dict:
        raise TypeError(f"Evaluation {what} is a dict of domain to keys")
    out = {}
    for domain, keys in changes.items():
        if type(domain) is not str or not _DOMAIN_NAME.fullmatch(domain):
            raise ValueError(f"Evaluation {what}: {domain!r} is not a domain name")
        keys = _keys(keys, f"Evaluation {what}[{domain!r}]")
        if len(set(keys)) != len(keys):
            raise ValueError(f"Evaluation {what}[{domain!r}] names a key twice")
        out[domain] = keys
    return out


_KEEP_CURSOR = object()


class Evaluation:
    """What one sensor evaluation decided: the runs it requests and its new
    cursor.

    ``requests`` is a list of ``RunRequest`` (at most 256). ``cursor`` is
    any JSON value of at most 3072 bytes (``None`` clears it); omitted, the
    cursor the evaluation read is kept. ``more=True`` evaluates again at
    once instead of after ``every``.

    ``discoveries`` adds keys to dynamic partition domains and
    ``retirements`` retires members, each ``{domain: [key, ...]}`` (at most
    16 domains and 256 keys per domain). Only a key named in
    ``retirements`` is retired: one the sensor no longer lists stays a
    member.

    The requests, membership changes and cursor are recorded together, or
    not at all: if the cursor changed since the evaluation read it, nothing
    is recorded and the next evaluation reads the new one.
    """

    __slots__ = ("requests", "cursor", "more", "discoveries", "retirements")

    def __init__(self, requests=(), *, cursor=_KEEP_CURSOR, more=False, discoveries=None,
                 retirements=None):
        requests = list(requests)
        if len(requests) > _EVALUATION_REQUESTS:
            raise ValueError(f"an Evaluation has at most {_EVALUATION_REQUESTS} requests")
        if not all(type(request) is RunRequest for request in requests):
            raise TypeError("Evaluation requests must be RunRequest objects")
        if cursor is not _KEEP_CURSOR:
            text = _canonical_json(cursor, "an Evaluation cursor")
            if len(text.encode("utf-8")) > _CURSOR_BYTES:
                raise ValueError(f"an Evaluation cursor is at most {_CURSOR_BYTES} bytes of JSON")
        if type(more) is not bool:
            raise TypeError("Evaluation more must be True or False")
        discoveries = _membership(discoveries, "discoveries")
        retirements = _membership(retirements, "retirements")
        domains = set(discoveries) | set(retirements)
        if len(domains) > _EVALUATION_DOMAINS:
            raise ValueError(f"an Evaluation changes at most {_EVALUATION_DOMAINS} domains")
        for domain in domains:
            found, retired = discoveries.get(domain, []), retirements.get(domain, [])
            if set(found) & set(retired):
                raise ValueError(f"an Evaluation both discovers and retires a key of {domain}")
            if len(found) + len(retired) > _MEMBERSHIP_KEYS:
                raise ValueError(f"an Evaluation changes at most {_MEMBERSHIP_KEYS} keys of "
                                 f"{domain}; return more=True and change the rest next")
        object.__setattr__(self, "requests", tuple(requests))
        object.__setattr__(self, "cursor", cursor)
        object.__setattr__(self, "more", more)
        object.__setattr__(self, "discoveries", discoveries)
        object.__setattr__(self, "retirements", retirements)

    def __setattr__(self, name, value):
        raise AttributeError("an Evaluation is read-only")

    def __repr__(self):
        cursor = "" if self.cursor is _KEEP_CURSOR else f", cursor={self.cursor!r}"
        changes = "".join(f", {name}={getattr(self, name)!r}"
                          for name in ("discoveries", "retirements") if getattr(self, name))
        return f"Evaluation({list(self.requests)!r}{cursor}, more={self.more!r}{changes})"


def sensor(function=None, *, every=None):
    """Declare a sensor: a function that looks for new work and returns an
    ``Evaluation`` of ``RunRequest`` objects and a new cursor.

    The function takes the sensor's cursor (``None`` at first) as its one
    argument, or none, and runs on a worker of the deployment about every
    ``every`` (a literal duration of at least a minute, such as ``"1m"``,
    ``"5m"`` or ``"1h"``; default ``"1m"``). It is registered as flow ``FILE_FLOW.FUNCTION`` and sensor of
    the same name when the project is applied, with no project-file entry
    (``sensors.settings.NAME`` may override ``every`` or set ``paused``).
    A lost attempt is evaluated again: a sensor body only reads and
    returns, the engine records what it returned. Returning ``None`` is an
    empty evaluation that keeps the cursor. Calling the function still
    runs the plain body.
    """
    if every is not None and (type(every) is not str or not _SENSOR_EVERY.fullmatch(every)
                              or every.endswith("s") and int(every[:-1]) < 60):
        raise ValueError('sensor every must be a duration of at least 1m, such as "5m" or "1h"')

    def mark(body):
        if not isinstance(body, FunctionType):
            raise TypeError("@sensor marks a function")
        return body

    return mark if function is None else mark(function)


# Recovery evaluators.
_HOLD_REASONS = ("prior_dispatch_unresolved", "cancelled_after_admission", "accepted_failure")
REPEAT_RISK = "possible_overlap_and_duplicate_effects"
"""The exact acknowledgement ``Recovery.authorise_repeat(..., risk=...)`` must
carry: running the held task again may overlap its lost attempt and repeat
its effects."""
_RECOVERY_TEXT = 2048
# The longest consumption receipt the engine records.
_RECOVERY_RECEIPT = 512


def recovery(function=None, *, flow=None, task=None, reason=None):
    """Declare a recovery evaluator: a function that reads one held task and
    returns a ``Recovery`` (an action, or ``Recovery.no_action``).

    ``flow`` names the flow whose holds it evaluates; ``task`` narrows it to
    one task and ``reason`` to hold reasons (``"prior_dispatch_unresolved"``,
    ``"cancelled_after_admission"``, ``"accepted_failure"`` or a list of
    them). All are literals. The function takes the hold as its one
    argument (a ``Hold``) and runs on a worker of the deployment once per
    matching hold. It is registered as flow ``FILE_FLOW.FUNCTION`` and
    recovery evaluator of the same name when the project is applied; the
    project file must grant it actions in ``recovery.settings.NAME.allow``.
    Its action is recorded as actor ``evaluator:NAME`` and refused by the
    same rules an operator's ``rflow recovery resolve`` is. Calling the
    function still runs the plain body.
    """
    if function is not None and isinstance(function, FunctionType) and flow is None:
        raise TypeError('@recovery needs flow=, such as @recovery(flow="orders", task="load")')
    if flow is not None and (type(flow) is not str or not _FLOW_NAME.fullmatch(flow)):
        raise ValueError("recovery flow must be a flow name")
    if task is not None and (type(task) is not str or not _FLOW_NAME.fullmatch(task)):
        raise ValueError("recovery task must be a task name")
    reasons = [reason] if type(reason) is str else list(reason or ())
    if any(item not in _HOLD_REASONS for item in reasons):
        raise ValueError(f"recovery reason accepts {', '.join(_HOLD_REASONS)}")

    def mark(body):
        if not isinstance(body, FunctionType):
            raise TypeError("@recovery marks a function")
        if flow is None:
            raise TypeError('@recovery needs flow=, such as @recovery(flow="orders", task="load")')
        return body

    return mark if function is None else mark(function)


class Hold:
    """The held task a recovery evaluator reads: ``run``, ``task``,
    ``epoch``, ``reason``, ``flow``, ``opened_at_ms`` and ``commit`` of the
    hold; ``loss_policy``, ``once``, ``scopes``, ``retries_used`` and
    ``cancel_requested`` of the task; ``attempt`` and ``worker`` (dicts, or
    ``None``) of the lost dispatch; ``resolutions`` already recorded on the
    hold, ``automatic_actions`` already taken on the task, and the held
    run's own ``run_context`` (a dict or ``None``). ``consumption`` lists
    what a consumer task's held dispatch was given, one dict per consumer:
    ``consumer``, ``generation``, ``sequence``, ``operation`` (the
    operation identity the target records), ``count`` and ``versions``.
    ``context`` is the whole document."""

    __slots__ = ("context",)

    def __init__(self, context):
        if type(context) is not dict or type(context.get("hold")) is not dict:
            raise TypeError("a Hold reads a recovery evaluator's run context")
        object.__setattr__(self, "context", context)

    def __getattr__(self, name):
        context = object.__getattribute__(self, "context")
        hold, task = context["hold"], context.get("task") or {}
        if name in ("run", "task", "epoch", "reason", "flow", "opened_at_ms", "commit"):
            return hold.get(name)
        if name in ("loss_policy", "once", "scopes", "retries_used", "cancel_requested"):
            return task.get(name)
        if name in ("attempt", "worker", "run_context"):
            return context.get(name)
        if name in ("resolutions", "consumption"):
            return list(context.get(name) or ())
        if name == "automatic_actions":
            return context.get(name, 0)
        raise AttributeError(name)

    def __setattr__(self, name, value):
        raise AttributeError("a Hold is read-only")

    def __repr__(self):
        return f"Hold(run={self.run!r}, task={self.task!r}, epoch={self.epoch!r}, reason={self.reason!r})"


class Recovery:
    """What a recovery evaluator decided about one hold: one resolution
    action, or none. Build it with ``Recovery.reconcile_completion``,
    ``established_non_start``,
    ``release_exclusion``, ``authorise_repeat``, ``abandon`` or
    ``no_action``. ``reason`` is one line, the resolution's explanation.
    ``evidence`` is text recorded by its digest (the evaluator's own record
    of what it checked) and is required by ``established_non_start`` and
    ``release_exclusion``. ``authorise_repeat`` needs ``risk`` to be
    exactly ``REPEAT_RISK``. ``reconcile_completion`` reconciles a consumer
    task's held dispatch from the target's own record of its operation: the
    ``receipt`` the target recorded (and ``changed_rows`` when known); any
    other task's held result is something only an operator can supply."""

    __slots__ = ("action", "reason", "evidence", "risk", "receipt", "changed_rows")

    def __init__(self, action, reason, *, evidence=None, risk=None, receipt=None,
                 changed_rows=None):
        if action is not None and action not in ("reconcile_completion", "established_non_start",
                                                 "release_exclusion", "authorise_repeat",
                                                 "abandon"):
            raise ValueError("a Recovery action is reconcile_completion, established_non_start, "
                             "release_exclusion, authorise_repeat, abandon or None")
        if (receipt is None) != (action != "reconcile_completion"):
            raise ValueError("reconcile_completion, and only it, names the receipt")
        if receipt is not None and (type(receipt) is not str or not receipt.strip()
                                    or "\n" in receipt or "\r" in receipt
                                    or len(receipt.encode("utf-8")) > _RECOVERY_RECEIPT):
            raise ValueError(f"a Recovery receipt is one line of at most {_RECOVERY_RECEIPT} "
                             "bytes")
        if changed_rows is not None and (receipt is None or type(changed_rows) is not int
                                         or not 0 <= changed_rows < 1 << 63):
            raise ValueError("a Recovery changed_rows is a non-negative integer beside a receipt")
        if type(reason) is not str or not reason.strip() or "\n" in reason:
            raise ValueError("a Recovery reason is a non-blank line of text")
        for what, text in (("reason", reason), ("evidence", evidence), ("risk", risk)):
            if text is not None and (type(text) is not str
                                     or len(text.encode("utf-8")) > _RECOVERY_TEXT):
                raise ValueError(f"a Recovery {what} is text of at most {_RECOVERY_TEXT} bytes")
        object.__setattr__(self, "action", action)
        object.__setattr__(self, "reason", reason)
        object.__setattr__(self, "evidence", evidence)
        object.__setattr__(self, "risk", risk)
        object.__setattr__(self, "receipt", receipt)
        object.__setattr__(self, "changed_rows", changed_rows)

    @classmethod
    def reconcile_completion(cls, reason, *, receipt, evidence, changed_rows=None):
        """The target applied the held consumer dispatch's operation and
        recorded it as ``receipt``: confirm what it was given."""
        return cls("reconcile_completion", reason, evidence=evidence, receipt=receipt,
                   changed_rows=changed_rows)

    @classmethod
    def established_non_start(cls, reason, *, evidence):
        """The lost dispatch never started its body: run the task again."""
        return cls("established_non_start", reason, evidence=evidence)

    @classmethod
    def release_exclusion(cls, reason, *, evidence):
        """Release the held write scopes; the task stays held."""
        return cls("release_exclusion", reason, evidence=evidence)

    @classmethod
    def authorise_repeat(cls, reason, *, risk, evidence=None):
        """Dispatch the task once more, accepting ``risk`` (``REPEAT_RISK``)."""
        return cls("authorise_repeat", reason, evidence=evidence, risk=risk)

    @classmethod
    def abandon(cls, reason, *, evidence=None):
        """Cancel the held task; its dependants settle."""
        return cls("abandon", reason, evidence=evidence)

    @classmethod
    def no_action(cls, reason):
        """Decide nothing: the hold stays for the operator."""
        return cls(None, reason)

    def __setattr__(self, name, value):
        raise AttributeError("a Recovery is read-only")

    def __eq__(self, other):
        return type(other) is Recovery and all(
            getattr(self, name) == getattr(other, name) for name in self.__slots__)

    __hash__ = None

    def __repr__(self):
        return f"Recovery({self.action!r}, {self.reason!r})"
# End recovery evaluators.


def resource(factory):
    """Declare a worker-local factory that returns a synchronous context manager."""
    return factory


@overload
def task(function: Callable[_P, _R], /) -> TaskFunction[_P, _R]: ...


@overload
def task(
    function: None = None, /, **options: Any,
) -> Callable[[Callable[_P, _R]], TaskFunction[_P, _R]]: ...


def task(
    function=None,
    *,
    inputs=None,
    resources=None,
    infer_inputs=None,
    retry=None,
    loss_policy=None,
    deadline_at_ms=_DEADLINE_OMITTED,
    deferral=None,
    after=None,
    trigger_rule=None,
    assets=None,
    subsettable=False,
    output_codec=_OBJECT_OMITTED,
    outputs=None,
    semantic_yield=None,
    once=None,
    record_assets=False,
    checks=None,
    requires=None,
    groups=None,
    bind=None,
    order=None,
    gate=None,
    source=None,
):
    """Mark a task with optional inputs, retry, control and asset declarations.

    ``source`` is reserved for YAML-lowered modules (a manifest's
    ``{source: NAME}`` input); Python code captures from a source with a
    parameter default of ``source("NAME")``.

    Return the function itself with two markers for consumers:
    ``function.output`` stands for its return value and
    ``function.named_output("slot")`` for one named output (see the end of
    this description). Calling the function still runs the plain body.

    ``requires`` lists capability facts every eligible worker must declare
    (``rflow worker --capability gpu``; ``os:linux``, ``arch:x86_64`` and
    ``python:3.14`` are measured). ``groups`` adds the task to task groups
    that workers allow or exclude (``rflow worker --allow-group etl``) and the
    deployment policy routes. Both are literal lists of names, honoured by
    ``rflow deploy submit`` to a shared deployment.

    Use task names or bare names of declared functions in ``inputs`` and
    ``after``. ``infer_inputs`` overrides the module's literal
    ``infer_inputs = True`` setting (default off). Only unbound required
    keyword parameters can infer a producer with exactly the same name.

    Pass ``resources={"parameter": "factory"}`` to open resources for each
    attempt. Names refer to top-level ``@resource`` functions in the same
    source. Factory parameters name other resources. Resources close in
    reverse order before the attempt publishes an outcome. A setup or cleanup
    failure fails the task with ``failure_class`` ``resource_setup``,
    ``resource_cleanup`` or ``resource_setup_and_cleanup``, and is not retried.

    To opt in to retrying an exact ``RetryTask`` failure, use a literal ``retry``
    dict, written in the decorator, with integer ``delay_ms`` (1 to
    2592000000, 30 days). The planner reads the source without running it, so
    ``retry=RETRY`` naming a module constant is refused; write the dictionary
    on each task. Optional integer ``max_retries`` (1–10000, excluding the
    initial attempt) defaults to 1. Optional ``backoff`` defaults to
    ``"fixed"``; ``"exponential"`` doubles the delay for each successive
    retry, starting with ``delay_ms``. Optional integer ``max_delay_ms`` (1 to
    2592000000) caps each delay after backoff; the cap is otherwise 30 days.
    Optional ``jitter``, a fraction from 0 to 1 in steps of 0.001 (default
    0), shortens each delay by up to that fraction; the failed attempt fixes
    the amount, so a replay of that failure chooses the same time. A value
    out of range is refused with its own code, such as
    ``RETRY_MAX_RETRIES_RANGE``. Optional ``on``, a literal list of 1 to 32
    exception type names, also retries an exception the body raises (in
    any nested call) whose class or a base class is named: a builtin by its
    bare name (``"TimeoutError"``, ``"ConnectionError"``), any other class
    by a dotted path, where it is defined (``"json.decoder.JSONDecodeError"``)
    or re-exported by a module the attempt imported
    (``"json.JSONDecodeError"``). Names are checked for shape only; a bare
    name must be a builtin subclass of ``Exception`` (``RETRY_ON_NAME``).
    Only the raised exception's own classes count, not its ``__cause__``,
    ``__context__`` or an exception group's members; ``Throttled``, resource
    failures and interpreter exits keep their own outcomes. ``RetryTask`` is
    always retried; without ``on`` nothing else is. Where a plan uses a
    feature the execution engine does not run yet, only up to 60000 ms and
    3 retries, without ``max_delay_ms``, ``jitter`` or ``on``, are accepted
    (``RETRY_ROUTE_RANGE``).

    Set ``loss_policy="retry_safe"`` only if this task can safely repeat after
    losing a dispatched attempt, including when that attempt already acted
    or is still running. The default is to hold the lost attempt. This option
    cannot share a task with ``deadline_at_ms``. Each task chooses it on its
    own, beside ``retry`` (a lost attempt spends no retry) and trigger rules
    on any task, on ``rflow run FILE``, ``resume``, ``rerun`` and a project
    target alike. Only a plan that another option keeps off the execution
    engine is bounded to an unconfigured scalar run or resume without
    ``retry`` on the same task (``LOSS_POLICY_ROUTE``).

    Set ``once={"asset": "warehouse:orders", "partition": "2026-11-29"}`` (or a
    list of up to eight such scopes; omit ``partition`` for the whole asset) to
    declare the write scope this task's effect covers and require manual
    recovery for it. RustFlow admits that scope at most once, on the
    execution engine (SQLite, PostgreSQL and shared deployments): the
    admission is recorded before the body can start and retained after
    success, so a task of any later run that declares the same scope waits
    and never runs; a lost attempt, or a body that started and failed, is
    held until an operator resolves it with ``rflow recovery resolve``; and
    resume, ``retry``, rerun and backfills never start it again. Independent
    scopes and tasks continue. The operator can reconcile the completion
    (``--action reconcile-completion --value JSON``), establish that the body
    never started, release the exclusion, abandon the task, or authorise one
    repeat that accepts possible duplicate effects. Partition keys are
    literal; the task cannot also declare ``loss_policy``, a checkpoint
    deferral or an ordered ``unit: group``.

    On a task with an ``ASSET.unconsumed()`` port, set ``once=True`` instead:
    the versions each run is given are its once targets and every
    unpartitioned asset it records is its target. A lost or failed-after-start
    attempt is held with its versions admitted to it; the operator (or a
    recovery evaluator) reconciles it from the destination's record of
    ``Batches.operation_id`` with ``--action reconcile-completion --consumed
    RECEIPT``. Asset scopes on such a task are refused
    (``ONCE_CONSUMER_TARGETS``).

    Set ``deadline_at_ms`` to a literal positive signed 64-bit Unix millisecond
    timestamp to prevent new claims and acceptance at or after that cutoff.
    Omit it for no deadline. Deadlines are supported for unconfigured scalar
    SQLite and dedicated PostgreSQL run or resume, where no task in the plan
    may declare assets or ``all_done``, and for an unconfigured managed-object
    plan with a private artifact root (or a PostgreSQL object store) on run,
    ``max_attempts`` run and resume, where cutoffs, ``all_done`` joins and
    retries can share the plan (no assets). PostgreSQL does not allow a deadline
    and classified retry on the same task. On SQLite, a retry retains its
    original eligibility and cannot run at or after the deadline. Work that
    expires before admission reports ``deadline_expired``; an interrupted
    deadline-bound claim stays held.

    For explicit cooperative deferral, use literal ``deferral="checkpoint_v1"``
    on any task with a keyword-only ``checkpoint`` parameter that is not one
    of its inputs, for example ``def poll(rows, *, checkpoint)``. The
    execution engine runs it on SQLite, PostgreSQL and a shared deployment.
    The first dispatch receives ``None`` and may return ``defer(...)``, which
    ends the attempt and frees its worker slot; each later dispatch receives
    the same pinned inputs and the exact bytes of the latest committed
    checkpoint, and may defer again or return the task's value. Several tasks
    of one plan may defer, and a deferring task may take data inputs,
    ``after``, a trigger rule, a retry policy, resources (opened around each
    segment), assets, partitions and named limits like any task; a
    named-limit slot stays held while the task is deferred. A retry re-enters
    the latest committed checkpoint. On the task,
    ``loss_policy="retry_safe"`` permits only re-entry from the committed
    checkpoint after a lost continuation; a lost first segment, and any loss
    under the default Hold, stays held. A once-only task cannot defer
    (``CHECKPOINT_WITH_ONCE``): it is dispatched once, and a deferral would
    dispatch it again.

    By default, all upstream tasks must succeed. In an unconfigured scalar
    SQLite or dedicated-socket PostgreSQL run or resume, use
    ``trigger_rule="all_done"`` with a nonempty
    ``after`` list to wait for each named parent to commit success or
    definitive failure. This task cannot declare inputs, retry, assets, or
    subsettable. A parent that is waiting to retry, held, cancelled, or has
    never run does not satisfy the rule.

    Use ``trigger_rule="on_success"`` or ``"on_failure"`` with a nonempty
    ``after`` list for a follow-up task (a hook). After every parent has a
    committed outcome, a success hook runs if all succeeded and a failure hook
    runs if any failed. The other hook is ``skipped``. A failed hook does not fail
    the run unless a task depends on it.

    For assets, use a literal list of keys of the form namespace:path[/part...],
    each written as a string in the decorator: declarations are read without
    running the module, so a name or constant holding a key is refused. Each
    segment is an ASCII identifier of at most 64 characters and a key is at
    most 128 characters. Declare at most 16 keys per task and 64 per plan,
    each with exactly one producer.

    On ``rflow run`` (the execution engine, on SQLite and PostgreSQL, with or
    without an artifact root) declaring assets records them: each declared
    key is one output of the task (no deadline, trigger rule,
    ``output_codec``, ``outputs`` or ``once``), and the engine records each
    key's materialization and every check verdict with the task's accepted
    success; ``record_assets=True`` restates it. A key's value is any value
    of the default codec; ``EMPTY`` (or ``COMPLETED_EMPTY``) records the key
    as intentionally empty. Return an ``AssetResult``, a dict of the
    declared keys, or (one key) the value itself; a generator body declared
    ``semantic_yield="bytes_v1"`` yields ``(key, value)`` pairs instead,
    recorded only when it returns normally. All declared keys are required
    unless ``subsettable=True`` (two or more keys), which accepts a nonempty
    subset and leaves the rest unfilled; ``rflow materialize --asset KEY``
    selects keys, and a ``requested_asset`` or ``requested_assets``
    parameter receives them. The task may declare ``retry`` and
    ``loss_policy``: what a failed, retried or lost attempt returned is
    never recorded, a lost attempt's late completion is refused, and only
    the succeeding attempt's records commit, with its completion. Under
    ``loss_policy="retry_safe"`` an attempt lost with its worker is
    dispatched again (its slices requested again) and records once. Name
    checks over declared keys with ``checks={"name": "ns:key"}`` or
    ``{"name": {"asset": "ns:key", "severity": "warn"}}`` (default severity
    ``"error"``); the verdicts are recorded with the same commit as the
    materializations they examine, an unreported declared check is recorded
    as not run, and no verdict fails the task. Other tasks may follow it
    with ``after`` but cannot take its (absent) return value. It may take
    scalar, byte or object inputs, and
    shares a plan with ``output_codec`` tasks, which record no asset coverage.

    Set ``output_codec`` to ``"json"``, ``"pickle"``, or a literal dict with
    ``id``, optional ``version`` (default 1), and optional ``max_bytes``
    (default 16 MiB; from 1 byte to 64 MiB). Built-ins require version 1.
    For ``id="custom"``, name an importable ``module`` providing
    ``encode(value, file, version)`` and ``decode(file, version)``. Use pickle
    and custom codecs only with trusted code and object stores. A task body
    can opt into retry; codec and storage failures do not schedule retries.

    On unconfigured SQLite, declare two required ``outputs`` with independent
    JSON or explicitly trusted pickle v1 codecs and byte limits. One slot can
    instead use a trusted custom codec from an installed pure-Python wheel. Each of up to
    two scalar consumers binds its one keyword as
    ``inputs={"value": {"task": "producer", "output": "slot"}}``.

    ``bind={"target": "dw:dim_customer"}`` gives parameter ``target`` the
    declared structure of that asset, an ``AssetView`` of its roles (see
    ``asset``). The long form ``{"asset": key, "uses": {"match": "key"}}``
    also says which roles the task uses for what. A parameter default that
    names an ``asset(...)`` declaration binds the same way:
    ``def load(target: AssetView = dim_customer)``.

    ``order=True`` says this task depends on the previous unit of its
    stream: a run's task waits until the task (or any producer of the same
    asset) succeeded for the previous position, which for a scheduled run is
    the previous tick. Everything else is derived or defaulted, and a literal
    mapping sets only what differs: ``by`` (``"interval"``), ``after``
    (``"previous"``, every position, or ``"recorded"``, the nearest earlier
    recorded one), ``requires`` (the evidence: ``"succeeded"``,
    ``"materialized"``, ``"checked"``, or ``{"any": [...]}`` /
    ``{"all": [...]}`` of them; default ``"succeeded"``), ``otherwise``
    (``"wait"``, ``"skip"`` or ``"fail"`` when the predecessor is
    definitively unsatisfied; default ``"wait"``), ``stream`` (default
    ``asset:KEY`` for a task producing one asset, else ``task:FLOW.TASK``),
    ``unit`` (``"strict"``, the default, accepts each position before the
    next starts; ``"group"`` makes one run's task one unit over every position
    it covers, checking only the first position's predecessor and accepting
    them all with its one success; see "Ordered tasks and gates" in the
    project file format) and ``start`` (a date or UTC instant; default
    derived when the stream is created). An ``order`` on
    ``asset(...)`` makes every producer of that asset ordered. A predecessor
    nobody requested always waits. ``rflow project show`` prints each value
    with its origin; the project file may set ``requires``, ``otherwise`` and
    ``start``.

    ``gate=`` makes the task wait for stored evidence before it runs:
    ``{"task": "extract", "is": "materialized"}`` (a task of this flow:
    ``succeeded``, ``materialized`` or ``checked``, and for a task that
    captures from a source ``covered`` (its poll was empty) or ``changed``
    (its reported schema changed); the task need not also be in ``after``), ``{"asset": "sales:fx", "is": "checked"}`` (the newest
    whole-asset materialization: ``materialized`` or ``checked``), combined
    with ``{"all": [...]}``, ``{"any": [...]}`` and ``{"not": ...}``. Each
    leaf's ``otherwise`` (default ``"wait"``) says what a definitively false
    leaf does; on an ``all`` the first false leaf's applies. Declarations of
    ``order`` and ``gate`` are literal and read without running the module. ``rflow plan``
    shows them. They run on the execution engine: a run of an ordered task
    needs a position (a schedule's or backfill's tick for ``by: interval``), and a
    flow that another feature keeps off the execution engine is refused with
    ``ORDER_NOT_ADMITTED``.

    One function can back several tasks, each with its own bindings:
    ``customer_keys = count_keys.bind(source=customers)`` is a task named
    ``customer_keys`` that runs ``count_keys`` with ``source`` bound to the
    ``customers`` declaration. A ``bind`` keyword names a parameter; its
    value is an ``asset(...)`` declaration or an upstream ``task.output``.
    The bound function runs only as its bindings, with its ``@task(...)``
    options. ``name = task(...)(function)`` applies options to a plain
    function the same way. Type checkers check ``bind`` arguments against
    the function's parameters.

    A parameter default can declare the same data binding:
    ``def consumer(rows: list[dict] = producer.output)`` is
    ``inputs={"rows": producer}``, and ``producer.named_output("slot")`` selects
    one named output. Define the producer above the consumer; use ``inputs``
    for a forward reference. Type checkers see ``producer.output`` as the
    producer's return type; at runtime it is a marker that refuses any use as
    a value, so call the plain function with that argument supplied.
    """
    if bind is not None and (
        not isinstance(bind, dict) or not bind
        or not all(_identifier(parameter) for parameter in bind)
    ):
        raise ValueError("bind must map parameter names to assets")
    if infer_inputs is not None and type(infer_inputs) is not bool:
        raise ValueError("infer_inputs must be Boolean")
    for declared in (requires, groups):
        if declared is not None:
            _eligibility_names(declared)
    if once is not None:
        if once is not True:
            _once_scopes(once)
        if loss_policy is not None:
            raise ValueError("once cannot be combined with loss_policy")
    if order is not None:
        if _order.fields(order).get("unit") == "group" and once is not None:
            raise ValueError(_ORDER_WITH_ONCE_GROUP)
    if gate is not None:
        _order.gate(gate)
    if source is not None and (
        type(source) is not dict or len(source) != 1
        or not all(_identifier(key) and type(name) is str for key, name in source.items())
    ):
        raise ValueError("INVALID_SOURCE: a YAML source names one input")
    if loss_policy is not None and (type(loss_policy) is not str or loss_policy != "retry_safe"):
        raise ValueError('loss_policy must be "retry_safe"')
    if loss_policy is not None and deadline_at_ms is not _DEADLINE_OMITTED:
        raise ValueError("loss_policy and deadline_at_ms cannot be declared on the same task")
    if deadline_at_ms is not _DEADLINE_OMITTED and not _positive_i64(deadline_at_ms):
        raise ValueError(_DEADLINE_VALUE_ERROR)
    if deferral is not None and (type(deferral) is not str or deferral != "checkpoint_v1"):
        raise ValueError("invalid deferral contract")
    if trigger_rule is not None and trigger_rule not in _TRIGGER_RULES:
        raise ValueError("invalid trigger_rule")
    if semantic_yield is not None and (
        type(semantic_yield) is not str or semantic_yield != _SEMANTIC_YIELD_BYTES
    ):
        raise ValueError("invalid private semantic yield contract")
    if output_codec is not _OBJECT_OMITTED:
        _codec_descriptor(output_codec)
    if record_assets is not False and record_assets is not True:
        raise ValueError("record_assets must be True")
    # Declared assets record on the execution engine, so checks need only
    # assets (the plan's static reading enforces the rest).
    if checks is not None and (not (record_assets or assets) or type(checks) is not dict):
        raise ValueError("checks require declared assets")
    if resources is not None:
        if (
            type(resources) is not dict or not 1 <= len(resources) <= _RESOURCE_LIMIT
            or not all(_identifier(name) and _identifier(factory) for name, factory in resources.items())
        ):
            raise ValueError("resources require a nonempty mapping of parameter names to factory names")

        def declare(function):
            function.__rustflow_resources__ = dict(resources)
            return _attach_markers(function)

        return declare if function is None else declare(function)
    if function is None:
        return _attach_markers
    return _attach_markers(function)


def _identifier(value):
    return type(value) is str and _IDENTIFIER.fullmatch(value) is not None


_KEYED_CHILD_TASK = re.compile(r"[0-9a-f]{32}")


def _task_name(value):
    """A task of a run: a declared task, or a keyed child (``LEAF:`` and
    32 hex digits, as a run report's ``keyed_children`` names it)."""
    if type(value) is not str:
        return False
    leaf, colon, child = value.partition(":")
    return _identifier(leaf) and (not colon or _KEYED_CHILD_TASK.fullmatch(child) is not None)


_ELIGIBILITY_LIMIT = 256
_ELIGIBILITY_ERROR = (
    f"requires and groups must be lists of at most {_ELIGIBILITY_LIMIT} names "
    "(letters, digits, '_', '.', ':' or '-')"
)


def _eligibility_names(value):
    """Sorted distinct requirement or group names, or ValueError."""
    if type(value) not in (list, tuple) or len(value) > _ELIGIBILITY_LIMIT or not all(
        type(name) is str and _NATIVE_KEY.fullmatch(name) for name in value
    ):
        raise ValueError(_ELIGIBILITY_ERROR)
    return sorted(set(value))


def _task_eligibility(node):
    if not isinstance(node, (ast.List, ast.Tuple)) or not all(
        isinstance(item, ast.Constant) for item in node.elts
    ):
        raise _declaration_error(node, _ELIGIBILITY_ERROR)
    try:
        return _eligibility_names([item.value for item in node.elts])
    except ValueError as exc:
        raise _declaration_error(node, str(exc)) from None


def _once_scopes(value):
    """Canonical sorted once-only scopes from literal mappings, or ValueError."""
    items = value if type(value) is list else [value]
    if not 1 <= len(items) <= 8:
        raise ValueError(_ONCE_VALUE_ERROR)
    scopes = []
    for item in items:
        if (
            type(item) is not dict or "asset" not in item or item.keys() - {"asset", "partition"}
            or not all(type(key) is str and _ONCE_KEY.fullmatch(key) for key in item.values())
        ):
            raise ValueError(_ONCE_VALUE_ERROR)
        scopes.append({key: item[key] for key in ("asset", "partition") if key in item})
    scopes.sort(key=lambda scope: (scope["asset"], scope.get("partition", "")))
    for index, scope in enumerate(scopes):
        for other in scopes[:index]:
            if other["asset"] == scope["asset"] and (
                "partition" not in other or "partition" not in scope
                or other["partition"] == scope["partition"]
            ):
                raise ValueError(_ONCE_VALUE_ERROR)
    return scopes


def _task_once(node):
    def literal(item):
        if not isinstance(item, ast.Dict) or not all(
            isinstance(key, ast.Constant) and isinstance(value, ast.Constant)
            for key, value in zip(item.keys, item.values)
        ):
            raise _declaration_error(node, _ONCE_VALUE_ERROR)
        mapping = {}
        for key, value in zip(item.keys, item.values):
            if key.value in mapping:
                raise _declaration_error(node, _ONCE_VALUE_ERROR)
            mapping[key.value] = value.value
        return mapping

    # ``once=True``: a consumer task's applications are its once targets.
    if isinstance(node, ast.Constant) and node.value is True:
        return True
    if isinstance(node, ast.List):
        value = [literal(item) for item in node.elts]
    else:
        value = literal(node)
    try:
        return _once_scopes(value)
    except ValueError as exc:
        raise _declaration_error(node, str(exc)) from None


def _asset_key(value):
    if type(value) is not str or len(value) > 128:
        return False
    namespace, colon, path = value.partition(":")
    return bool(colon) and _identifier(namespace) and all(
        _identifier(part) for part in path.split("/")
    )


def _declaration_error(node, message):
    return ValueError(f"line {node.lineno}: {message}")


def _task_options(
    node, direct_references, *, allow_deferral=False, allow_semantic_yield=False,
    function=None, defined=(), allow_eligibility=False, allow_source=False, engine=False,
):
    """A task's literal options. With ``engine`` (a plan the execution
    engine runs: ``run``, ``resume``, ``rerun`` and deployment submission),
    declaring ``assets`` is what records them: the task is a recording task
    (``record_assets`` in the plan) and may yield its assets
    (``semantic_yield``)."""
    allow_semantic_yield = allow_semantic_yield or engine
    options = {"inputs": {}}
    if isinstance(node, ast.Name) and node.id == "task":
        if function is not None:
            _merge_dependency_defaults(options, function, defined, set())
        return options
    if not (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "task"
        and not node.args
    ):
        raise _declaration_error(node, "only the local @task decorator is supported")
    seen = set()
    for argument in node.keywords:
        option = argument.arg
        value = argument.value
        if option == "semantic_yield" and allow_semantic_yield:
            if (
                option in seen or not isinstance(value, ast.Constant)
                or value.value != _SEMANTIC_YIELD_BYTES
            ):
                raise _declaration_error(value, 'semantic_yield must be literal "bytes_v1"')
            seen.add(option)
            options[option] = value.value
            continue
        if option in ("requires", "groups"):
            if not allow_eligibility:
                raise _declaration_error(
                    value,
                    f"{option} is honoured only by `rflow deploy submit` to a shared deployment",
                )
            if option in seen:
                raise _declaration_error(value, f"{option} may be declared at most once")
            seen.add(option)
            names = _task_eligibility(value)
            if names:
                options[option] = names
            continue
        if option in ("order", "gate"):
            if option in seen:
                raise _declaration_error(value, f"{option} may be declared at most once")
            seen.add(option)
            literal = _structure._literal(value, (
                f"{option} must be literal: True or a mapping of strings, lists and mappings, "
                "written in the decorator (declarations are read without running the module)"
            ) if option == "order" else (
                "gate must be a literal mapping written in the decorator (declarations are "
                "read without running the module)"
            ))
            try:
                options[option] = (
                    _order.fields(literal) if option == "order" else _order.gate(literal)
                )
            except ValueError as exc:
                raise _declaration_error(value, str(exc)) from None
            continue
        if option == "source" and allow_source:
            # Only a YAML-lowered module states a source here: it is how the
            # lowered source keeps the manifest's ``{source: NAME}`` input.
            try:
                literal = ast.literal_eval(value)
            except ValueError:
                literal = None
            if (
                option in seen or type(literal) is not dict or len(literal) != 1
                or not all(_identifier(key) and type(name) is str for key, name in literal.items())
            ):
                raise _declaration_error(value, "INVALID_SOURCE: a YAML source names one input")
            seen.add(option)
            ((parameter, name),) = literal.items()
            options["source"] = {"parameter": parameter, "name": name}
            continue
        if option == "bind":
            if option in seen:
                raise _declaration_error(value, "bind may be declared at most once")
            seen.add(option)
            options["bind"] = _structure.bind_option(value)
            continue
        if option == "deferral":
            if not allow_deferral:
                raise _declaration_error(
                    value, "deferral requires a supported scalar run or resume"
                )
            if (
                option in seen or not isinstance(value, ast.Constant)
                or value.value != "checkpoint_v1"
            ):
                raise _declaration_error(value, 'deferral must be literal "checkpoint_v1"')
            seen.add(option)
            options[option] = value.value
            continue
        if (
            option not in (
                "inputs", "resources", "retry", "loss_policy", "deadline_at_ms", "after", "trigger_rule",
                "assets", "subsettable", "output_codec", "outputs", "infer_inputs", "once",
                "record_assets", "checks",
            )
            or option in seen
        ):
            raise _declaration_error(
                node,
                "@task accepts only inputs, resources, retry, loss_policy, deadline_at_ms, after, "
                "trigger_rule, assets, subsettable, output_codec, outputs, infer_inputs, once, "
                "record_assets, checks, bind, order and gate, each at most once",
            )
        seen.add(option)
        if option == "infer_inputs":
            options[option] = _literal_inference(value)
            continue
        if option == "once":
            options[option] = _task_once(value)
            continue
        if option == "loss_policy":
            if not isinstance(value, ast.Constant) or value.value != "retry_safe":
                raise _declaration_error(value, 'loss_policy must be literal "retry_safe"')
            options[option] = "retry_safe"
            continue
        if option == "deadline_at_ms":
            if not isinstance(value, ast.Constant) or not _positive_i64(value.value):
                raise _declaration_error(value, _DEADLINE_VALUE_ERROR)
            options[option] = value.value
            continue
        if option == "trigger_rule":
            if not isinstance(value, ast.Constant) or value.value not in _TRIGGER_RULES:
                raise _declaration_error(
                    value,
                    'trigger_rule must be literal "all_done", "on_success", "on_failure", '
                    '"all_success", "one_success", "none_failed", or "none_failed_min_one_success"',
                )
            # all_success is the default rule: the plan omits it.
            if value.value != "all_success":
                options[option] = value.value
            continue
        if option == "after":
            after = _task_after(value, direct_references)
            if after:
                options["after"] = after
            continue
        if option == "assets":
            options[option] = _task_assets(value)
            continue
        if option == "subsettable":
            if not isinstance(value, ast.Constant) or value.value is not True:
                raise _declaration_error(value, "subsettable must be literal True")
            options["subsettable"] = True
            continue
        if option == "record_assets":
            if not isinstance(value, ast.Constant) or value.value is not True:
                raise _declaration_error(value, "record_assets must be literal True")
            options["record_assets"] = True
            continue
        if option == "checks":
            options["checks"] = _task_checks(value)
            continue
        if option == "output_codec":
            options[option] = _task_codec(value)
            continue
        if not isinstance(value, ast.Dict):
            raise _declaration_error(value, (
                f"{option} must be a literal dictionary written in the decorator: the planner "
                "reads the source without running it, so a name such as a module constant is "
                "not resolved"
            ) if isinstance(value, ast.Name) else f"{option} must be a literal dictionary")
        if option == "inputs":
            options["inputs"], slots = _task_inputs(value, direct_references)
            if slots:
                options["input_slots"] = slots
        elif option == "resources":
            bindings = {}
            for parameter, factory in zip(value.keys, value.values):
                if (
                    not isinstance(parameter, ast.Constant) or not _identifier(parameter.value)
                    or parameter.value in bindings
                    or not isinstance(factory, ast.Constant) or not _identifier(factory.value)
                ):
                    raise _declaration_error(value, "resources require distinct literal parameter and factory names")
                bindings[parameter.value] = factory.value
            if not 1 <= len(bindings) <= _RESOURCE_LIMIT:
                raise _declaration_error(value, "resources require one to sixteen bindings")
            options["resources"] = bindings
        elif option == "outputs":
            options["named_outputs"] = _named_outputs(value)
        else:
            options["retry"] = _task_retry(value)
    if function is not None:
        _merge_dependency_defaults(options, function, defined, seen)
    # A once-only task is never repeated without an operator's decision; a
    # loss policy would repeat it. What else a once plan may declare is the
    # native admission table's (the execution engine's plan rows).
    if {"once", "loss_policy"} <= seen:
        raise _declaration_error(node, "once cannot be combined with loss_policy")
    if {"loss_policy", "deadline_at_ms"} <= seen:
        raise _declaration_error(
            node, "loss_policy and deadline_at_ms cannot be declared on the same task"
        )
    # Inputs and retry on a join are route rows of the native admission
    # table: the execution engine admits them (an input from a predecessor
    # that may fail must be optional); the PreviewStore routes refuse them.
    # Follow-up hooks (on_success, on_failure) keep their old shape.
    if options.get("trigger_rule") in ("on_success", "on_failure") and (
        not options.get("after") or not seen.isdisjoint(("inputs", "retry", "assets", "subsettable"))
    ):
        raise _declaration_error(
            node,
            f"{options['trigger_rule']} requires nonempty after and no inputs, retry, assets, "
            "or subsettable",
        )
    if "trigger_rule" in options and (
        not (options.get("after") or options.get("inputs"))
        or not seen.isdisjoint(("assets", "subsettable"))
    ):
        rule = options["trigger_rule"]
        raise _declaration_error(
            node, f"{rule} requires predecessors (after or inputs) and no assets or subsettable"
        )
    if engine and options.get("assets"):
        # An asset declaration on the execution engine records the assets
        # with the task's accepted success; record_assets restates it.
        options["record_assets"] = True
    if "checks" in options and "record_assets" not in options:
        raise _declaration_error(
            node, "checks require declared assets" if engine else "checks require record_assets=True"
        )
    if "semantic_yield" in options and engine and "assets" not in options:
        raise _declaration_error(node, "semantic_yield requires declared assets")
    if "record_assets" in options:
        assets = options.get("assets", ())
        # once=True (a consumer task's applications as once targets)
        # records its target like any load.
        written = seen - ({"once"} if options.get("once") is True else set())
        excluded = sorted(written.intersection(_RECORDED_ASSET_EXCLUSIONS))
        if excluded and "record_assets" not in seen:
            raise _declaration_error(
                node, f"a task that declares assets records them on the execution engine, "
                f"so it takes no {', '.join(excluded)}",
            )
        if (
            not 1 <= len(assets) <= _RECORDED_ASSET_LIMIT
            or not written.isdisjoint(_RECORDED_ASSET_EXCLUSIONS)
            or any(check["asset"] not in assets for check in options.get("checks", {}).values())
            or (
                "subsettable" in options
                and (
                    len(assets) < 2
                    or (not engine and not seen.isdisjoint(("retry", "loss_policy")))
                )
            )
        ):
            raise _declaration_error(node, _RECORDED_ASSET_ERROR)
        return options
    if "subsettable" in options and (
        not 2 <= len(options.get("assets", ())) <= _MATERIALIZATION_ASSET_LIMIT
        or not seen.isdisjoint(("inputs", "after", "retry"))
    ):
        raise _declaration_error(
            node, "subsettable requires two to four assets and no inputs, after, or retry"
        )
    return options


_ORDER_WITH_ONCE_GROUP = (
    "ORDER_WITH_ONCE_GROUP: an ordered task with unit group cannot be once-only: one "
    "admission cannot cover several positions honestly; use unit strict"
)
_RECORDED_ASSET_LIMIT = 16
_CHECK_LIMIT = 16
# A recording task may retry and declare a loss policy: each attempt's
# records are its own, and only the accepted success commits them, with its
# completion (the engine's completion contract: a failure publishes nothing,
# and a lost attempt's fence is stale once recovery settles it).
_RECORDED_ASSET_EXCLUSIONS = (
    "deadline_at_ms", "trigger_rule", "output_codec", "outputs", "once",
)
_RECORDED_ASSET_ERROR = (
    "record_assets requires one to sixteen declared assets (two or more when subsettable, "
    "and then no retry or loss_policy off the execution engine), checks naming declared "
    "assets, and no deadline_at_ms, trigger_rule, output_codec, outputs or once other than "
    "once=True; on the execution engine every task that declares assets records them"
)


def _task_checks(node):
    """Literal named checks: name -> "ns:key" or {"asset": key, "severity": "warn"|"error"}."""
    error = (
        'checks must map one to sixteen distinct identifiers to a literal asset key or '
        '{"asset": key, "severity": "error" or "warn"}, written as string literals (not '
        'names or constants: declarations are read without running the module)'
    )
    if not isinstance(node, ast.Dict) or not 1 <= len(node.keys) <= _CHECK_LIMIT:
        raise _declaration_error(node, error)
    checks = {}
    for name, value in zip(node.keys, node.values):
        if (
            not isinstance(name, ast.Constant) or not isinstance(name.value, str)
            or not _identifier(name.value) or name.value in checks
        ):
            raise _declaration_error(node, error)
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            checks[name.value] = {"asset": value.value}
            continue
        if not isinstance(value, ast.Dict):
            raise _declaration_error(node, error)
        check = {}
        for key, item in zip(value.keys, value.values):
            if (
                not isinstance(key, ast.Constant) or key.value not in ("asset", "severity")
                or key.value in check or not isinstance(item, ast.Constant)
                or not isinstance(item.value, str)
            ):
                raise _declaration_error(node, error)
            check[key.value] = item.value
        if "asset" not in check or check.get("severity", "error") not in ("error", "warn"):
            raise _declaration_error(node, error)
        if check.get("severity") == "error":
            del check["severity"]  # The default stays omitted on the wire.
        checks[name.value] = check
    return checks


def _task_codec(node):
    value = None
    if isinstance(node, ast.Constant):
        value = node.value
    elif isinstance(node, ast.Dict):
        value = {}
        for key, item in zip(node.keys, node.values):
            if (
                not isinstance(key, ast.Constant) or type(key.value) is not str
                or key.value in value or not isinstance(item, ast.Constant)
            ):
                raise _declaration_error(node, "output_codec requires distinct literal fields")
            value[key.value] = item.value
    try:
        return _codec_descriptor(value)
    except ValueError as exc:
        raise _declaration_error(node, str(exc)) from None


def _literal_inference(value):
    if not isinstance(value, ast.Constant) or type(value.value) is not bool:
        raise _declaration_error(value, "infer_inputs must be a literal Boolean")
    return value.value


def _task_reference(items, index, direct_references, message):
    value = items[index]
    if isinstance(value, ast.Constant) and _identifier(value.value):
        return value.value
    if isinstance(value, ast.Name) and _identifier(value.id):
        # The retained source is unchanged. The executable declaration uses
        # the same canonical name and never reads a module binding (including
        # forward references) when decorators run in a worker.
        items[index] = ast.copy_location(ast.Constant(value.id), value)
        direct_references.append(value)
        return value.id
    raise _declaration_error(value, message)


def _task_after(value, direct_references):
    if not isinstance(value, ast.List):
        raise _declaration_error(value, "after must be a literal list of task names")
    names = set()
    for index, item in enumerate(value.elts):
        name = _task_reference(value.elts, index, direct_references,
                               "after entries must be literal task names or direct task references")
        if name in names:
            raise _declaration_error(item, "duplicate upstream task in after")
        names.add(name)
    return sorted(names)


def _task_assets(value):
    if not isinstance(value, ast.List):
        raise _declaration_error(value, "assets must be a literal list of asset keys")
    if len(value.elts) > _ASSETS_PER_TASK_LIMIT:
        raise _declaration_error(value, "at most 16 assets per task are supported")
    keys = set()
    for item in value.elts:
        if not isinstance(item, ast.Constant):
            raise _declaration_error(
                item,
                'assets entries must be literal asset keys, strings such as "ns:name", not '
                "names, constants or expressions; write each key in the decorator "
                "(declarations are read without running the module)",
            )
        if not _asset_key(item.value):
            raise _declaration_error(item, "assets entries must be literal asset keys")
        if item.value in keys:
            raise _declaration_error(item, "duplicate asset key in task")
        keys.add(item.value)
    return sorted(keys)


def _task_inputs(mapping, direct_references):
    bindings = {}
    slots = {}
    for index, (key, value) in enumerate(zip(mapping.keys, mapping.values)):
        if not isinstance(key, ast.Constant) or not _identifier(key.value):
            raise _declaration_error(
                mapping, "inputs must map parameter names to task names"
            )
        if key.value in bindings:
            raise _declaration_error(mapping, "duplicate input parameter")
        if isinstance(value, ast.Dict):
            fields = {}
            diagnostic = "named input requires a task reference and literal output"
            for member_index, (field, member) in enumerate(zip(value.keys, value.values)):
                if (not isinstance(field, ast.Constant) or field.value not in ("task", "output")
                        or field.value in fields):
                    raise _declaration_error(value, diagnostic)
                if field.value == "task":
                    fields["task"] = _task_reference(
                        value.values, member_index, direct_references, diagnostic,
                    )
                elif isinstance(member, ast.Constant) and _identifier(member.value):
                    fields["output"] = member.value
                else:
                    raise _declaration_error(value, diagnostic)
            if fields.keys() != {"task", "output"}:
                raise _declaration_error(value, diagnostic)
            bindings[key.value] = fields["task"]
            if fields["output"] != "result":
                slots[key.value] = fields["output"]
        else:
            bindings[key.value] = _task_reference(
                mapping.values, index, direct_references,
                "inputs must map parameter names to task names or direct task references",
            )
    return bindings, slots


def _named_outputs(mapping):
    outputs = {}
    for key, value in zip(mapping.keys, mapping.values):
        if (not isinstance(key, ast.Constant) or not _identifier(key.value)
                or key.value == "result" or key.value in outputs):
            raise _declaration_error(mapping, "outputs needs distinct identifier slot names")
        outputs[key.value] = _task_codec(value)
    if not 1 <= len(outputs) <= _NAMED_SLOTS:
        raise _declaration_error(mapping, f"outputs needs one to {_NAMED_SLOTS} named slots")
    return outputs


# The engine's `max_output_slots`.
_NAMED_SLOTS = 64


# The execution engine's retry range (`flow_engine::retry`). A plan an old
# route takes keeps that route's narrower bounds; the native plan reader
# refuses a wider policy there with RETRY_ROUTE_RANGE.
_MAX_RETRIES = 10_000
_MAX_RETRY_DELAY_MS = 30 * 24 * 3_600_000
_RETRY_KEYS = ("delay_ms", "max_retries", "backoff", "max_delay_ms", "jitter", "on")
_RETRY_SHAPE = (
    "retry requires a literal dict with integer delay_ms; optional keys are "
    "max_retries, backoff, max_delay_ms, jitter and on"
)
# `retry={"on": [...]}`: the engine's class bound, and the names the worker
# matches against a raised exception's classes (`_engine_worker._retry_listed`).
_MAX_RETRY_ERRORS = 32
_RETRY_ERROR_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*")
_RETRY_RANGES = {
    "delay_ms": "RETRY_DELAY_RANGE: retry delay_ms is an integer from 1 to "
    f"{_MAX_RETRY_DELAY_MS} (30 days)",
    "max_retries": f"RETRY_MAX_RETRIES_RANGE: retry max_retries is an integer from 1 to {_MAX_RETRIES}",
    "backoff": 'retry backoff is "fixed" or "exponential"',
    "max_delay_ms": "RETRY_MAX_DELAY_RANGE: retry max_delay_ms is an integer from 1 to "
    f"{_MAX_RETRY_DELAY_MS} (30 days)",
    "jitter": "RETRY_JITTER_RANGE: retry jitter is a number from 0 to 1 in steps of 0.001",
    "on": f"RETRY_ON_NAME: retry on lists 1 to {_MAX_RETRY_ERRORS} distinct exception types, "
    "each a builtin's bare name or a qualified module.Name",
}


def _task_retry(mapping):
    fields = {}
    for key, value in zip(mapping.keys, mapping.values):
        if (
            not isinstance(key, ast.Constant)
            or key.value not in _RETRY_KEYS
            or key.value in fields
        ):
            raise _declaration_error(mapping, _RETRY_SHAPE)
        if key.value == "on" and isinstance(value, (ast.List, ast.Tuple)):
            if not all(isinstance(item, ast.Constant) for item in value.elts):
                raise _declaration_error(mapping, _RETRY_RANGES["on"])
            fields["on"] = [item.value for item in value.elts]
            continue
        if not isinstance(value, ast.Constant):
            raise _declaration_error(mapping, _RETRY_RANGES["on"] if key.value == "on" else _RETRY_SHAPE)
        fields[key.value] = value.value
    if "delay_ms" not in fields:
        raise _declaration_error(mapping, _RETRY_SHAPE)
    for key in _RETRY_KEYS:
        if key in fields and not _retry_value_valid(key, fields[key]):
            raise _declaration_error(mapping, _RETRY_RANGES[key])
    return _literal_retry_policy(fields)


def _jitter_permille(value):
    """Thousandths of a jitter fraction from 0 to 1 in steps of 0.001.

    The native plan reader and YAML frontend use the same arithmetic.
    """
    if type(value) not in (int, float):
        return None
    scaled = value * 1000.0
    if scaled != scaled or scaled in (float("inf"), float("-inf")):
        return None
    permille = round(scaled)
    return permille if 0 <= permille <= 1000 and abs(scaled - permille) <= 1e-9 else None


def _retry_error_name_valid(name):
    """A builtin exception's bare name, or a dotted ``module.Name`` path.

    The name is checked for shape only; whether a dotted path names a class
    is decided when an attempt raises. A bare name must be a builtin
    subclass of ``Exception`` here, so a misspelled or unqualified name is
    refused instead of never matching. Builtins have no other spelling.
    """
    if type(name) is not str or len(name) > 128 or not _RETRY_ERROR_NAME.fullmatch(name):
        return False
    parts = name.split(".")
    if any(keyword.iskeyword(part) for part in parts) or parts[0] == "builtins":
        return False
    if len(parts) > 1:
        return True
    import builtins

    found = getattr(builtins, name, None)
    return isinstance(found, type) and issubclass(found, Exception)


def _retry_value_valid(key, value):
    if key == "on":
        return (
            type(value) in (list, tuple) and 1 <= len(value) <= _MAX_RETRY_ERRORS
            and all(_retry_error_name_valid(name) for name in value)
            and len(set(value)) == len(value)
        )
    if key == "backoff":
        return type(value) is str and value in ("fixed", "exponential")
    if key == "jitter":
        return _jitter_permille(value) is not None
    bound = _MAX_RETRIES if key == "max_retries" else _MAX_RETRY_DELAY_MS
    return type(value) is int and 1 <= value <= bound


def _literal_retry_policy(fields):
    """The canonical policy, omitting each default, or ``None`` when invalid."""
    if (
        type(fields) is not dict or fields.keys() - set(_RETRY_KEYS) or "delay_ms" not in fields
        or not all(_retry_value_valid(key, value) for key, value in fields.items())
    ):
        return None
    policy = {"delay_ms": fields["delay_ms"]}
    if fields.get("max_retries", 1) != 1:
        policy["max_retries"] = fields["max_retries"]
    if fields.get("backoff", "fixed") != "fixed":
        policy["backoff"] = fields["backoff"]
    if "max_delay_ms" in fields:
        policy["max_delay_ms"] = fields["max_delay_ms"]
    if fields.get("jitter", 0):
        policy["jitter"] = float(fields["jitter"])
    if "on" in fields:
        policy["on"] = sorted(fields["on"])
    return policy


def _single_fixed_retry(policy):
    """One fixed retry of at most 60 s: what every route without the execution engine accepts."""
    return policy.keys() == {"delay_ms"} and policy["delay_ms"] <= 60_000


def _dependency_default(default):
    """``(producer, output)`` for ``producer.output`` or ``producer.named_output("slot")``."""
    if (
        isinstance(default, ast.Attribute) and default.attr == "output"
        and isinstance(default.value, ast.Name)
    ):
        return default.value.id, None
    if (
        isinstance(default, ast.Call) and isinstance(default.func, ast.Attribute)
        and default.func.attr == "named_output" and isinstance(default.func.value, ast.Name)
        and not default.keywords and len(default.args) == 1
        and isinstance(default.args[0], ast.Constant) and _identifier(default.args[0].value)
    ):
        return default.func.value.id, default.args[0].value
    return None


def _parameter_defaults(node):
    args = node.args
    positional = args.posonlyargs + args.args
    defaults = [None] * (len(positional) - len(args.defaults)) + list(args.defaults)
    return (*zip(positional, defaults), *zip(args.kwonlyargs, args.kw_defaults))


def _dependency_defaults(node):
    """Task parameters whose default names an upstream output (a data binding)."""
    found = {}
    for argument, default in _parameter_defaults(node):
        if default is not None and (dependency := _dependency_default(default)) is not None:
            found[argument.arg] = (*dependency, default)
    return found


def _merge_dependency_defaults(options, function, defined, seen):
    dependencies = _dependency_defaults(function)
    for parameter, (producer, output, default) in dependencies.items():
        if parameter in options["inputs"]:
            raise _declaration_error(
                default, f"parameter {parameter} has both a dependency default and an inputs binding",
            )
        if producer not in defined:
            raise _declaration_error(
                default,
                f"dependency default {producer} must name a @task function defined above "
                "this task; use inputs for a forward reference",
            )
        options["inputs"][parameter] = producer
        if output is not None and output != "result":
            options.setdefault("input_slots", {})[parameter] = output
    if dependencies:
        seen.add("inputs")


def _passive_annotation(node):
    """A type expression that only names types: no calls, lambdas or operators but ``|``.

    The walk keeps its own stack, so a long ``A | B | ...`` union is read at
    any depth Python parses."""
    pending = [node]
    while pending:
        node = pending.pop()
        if isinstance(node, ast.Name):
            continue
        if isinstance(node, ast.Attribute):
            pending.append(node.value)
        elif isinstance(node, ast.Constant):
            if not (node.value is None or node.value is Ellipsis or type(node.value) is str):
                return False
        elif isinstance(node, ast.Subscript):
            pending += (node.value, node.slice)
        elif isinstance(node, (ast.Tuple, ast.List)):
            pending += node.elts
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            pending += (node.left, node.right)
        else:
            return False
    return True


def _is_task_function(node):
    return len(node.decorator_list) == 1 and (
        (isinstance(decorator := node.decorator_list[0], ast.Name) and decorator.id == "task")
        or (isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Name)
            and decorator.func.id == "task")
    )


def _parameters(node, *, typed_defaults=(), structural=(), as_task=None):
    args = node.args
    parameters = [*args.posonlyargs, *args.args, *args.kwonlyargs]
    parameters.extend(arg for arg in (args.vararg, args.kwarg) if arg is not None)
    # Admitted annotations: an optional input ``x: T | None = None``, and
    # on a task, passive type expressions on a dependency-default parameter
    # (``rows: list[dict] = producer.output``) and on the return.
    is_task = _is_task_function(node) if as_task is None else as_task
    dependencies = _dependency_defaults(node)
    if dependencies and not is_task:
        raise _declaration_error(
            next(iter(dependencies.values()))[2], "dependency defaults are valid only on @task parameters"
        )
    typed_defaults = {*typed_defaults, *_optional_parameters(node)}
    if (
        (node.returns is not None and not (is_task and _passive_annotation(node.returns)))
        or any(
            arg.annotation is not None and arg.arg not in typed_defaults
            and not (arg.arg in dependencies and _passive_annotation(arg.annotation))
            and not (
                arg.arg in structural
                and _structure.passive_structural_annotation(arg.annotation)
            )
            for arg in parameters
        )
        or getattr(node, "type_params", ())
    ):
        raise _declaration_error(
            node, "annotations and type parameters are unsupported"
        )
    for argument, default in _parameter_defaults(node):
        if default is None or argument.arg in dependencies:
            continue
        if argument.arg in structural and (
            isinstance(default, ast.Name) or _data_call(default)
        ):
            # An asset(...) declaration (a structural binding) or its
            # ``.data(...)`` (an input port, read by the planner).
            continue
        if _data_call(default):
            raise _declaration_error(default, (
                f"{default.func.value.id}.{default.func.attr}() names no asset(...) declaration "
                "of this module"
            ))
        if _source_call(default):
            # ``source(...)``: the task's source (read by the planner).
            continue
        try:
            if any(isinstance(part, ast.Call) for part in ast.walk(default)):
                raise ValueError
            ast.literal_eval(default)
        except (ValueError, TypeError, RecursionError):
            raise _declaration_error(default, "parameter defaults must be passive literals") from None
    if any(not _identifier(arg.arg) for arg in parameters):
        raise _declaration_error(
            node, "parameters must be ASCII identifiers up to 64 characters"
        )
    return {arg.arg for arg in parameters}


def _required_parameters(node):
    # A dependency default is a data binding, not a default value.
    return {
        argument.arg for argument, default in _parameter_defaults(node)
        if argument in node.args.args + node.args.kwonlyargs
        and (default is None or _dependency_default(default) is not None)
    }


def _optional_annotation(annotation):
    if isinstance(annotation, ast.BinOp) and isinstance(annotation.op, ast.BitOr):
        return any(
            isinstance(side, ast.Constant) and side.value is None
            for side in (annotation.left, annotation.right)
        )
    if isinstance(annotation, ast.Subscript):
        base = annotation.value
        name = base.id if isinstance(base, ast.Name) else base.attr if isinstance(
            base, ast.Attribute
        ) else None
        return name == "Optional"
    return False


def _optional_parameters(node):
    """Parameters declared ``x: T | None = None`` (or ``Optional[T] = None``).

    A dependency default with an optional annotation, ``x: T | None =
    producer.output``, is optional in the same way.
    """
    return {
        argument.arg
        for argument, default in _parameter_defaults(node)
        if (
            (isinstance(default, ast.Constant) and default.value is None)
            or (default is not None and _dependency_default(default) is not None)
        )
        and _optional_annotation(argument.annotation)
    }


def _resource_dependencies(node):
    from .local_config import ConfigSnapshot

    args = node.args
    if args.posonlyargs or args.vararg or args.kwarg or args.defaults:
        raise _declaration_error(node, "resource configuration must use keyword-only defaults")
    types = {"bool": bool, "int": int, "str": str}
    schema, configuration = {}, {}
    for parameter, default in zip(args.kwonlyargs, args.kw_defaults):
        if default is None:
            continue
        annotation = parameter.annotation
        if not isinstance(annotation, ast.Name) or annotation.id not in types:
            raise _declaration_error(parameter, "resource config needs a bool, int, or str annotation")
        try:
            configuration[parameter.arg] = ast.literal_eval(default)
        except (ValueError, TypeError, RecursionError):
            raise _declaration_error(parameter, "resource config needs a literal default") from None
        schema[parameter.arg] = types[annotation.id]
    if configuration:
        try:
            ConfigSnapshot(configuration, schema=schema)
        except ValueError as exc:
            raise _declaration_error(node, str(exc)) from None
    _parameters(node, typed_defaults=schema)
    return _required_parameters(node)


# The rflow.local names a task module imports to declare its plan.
_DECLARATION_IMPORTS = frozenset((
    "task", "resource", "RetryTask", "Throttled", "limit", "COMPLETED_EMPTY", "defer",
    "AssetResult",
    "asset", "AssetView", "Uses", "run_context", "sensor", "RunRequest", "Evaluation",
    # Recovery evaluators.
    "recovery", "Recovery",
    # Partition domains, input ports and slices.
    "Partitions", "hourly", "daily", "weekly", "monthly", "static", "dynamic", "multi",
    "AssetData", "PortMapping", "window", "latest", "dimensions", "EMPTY", "Slices",
    # Consumers.
    "Batch", "Batches", "UNCHANGED",
    "partition_keys", "partition_window",
    # Sources.
    "source", "Source",
))


def _entry_points():
    """The public functions of rflow.local that start or read work
    (``run``, ``resume``, ``inspect`` and the rest). A task module may import
    them, and the other public names, for its ``__main__`` block."""
    return frozenset(
        name for name in __all__
        if name not in _DECLARATION_IMPORTS and type(globals()[name]) is FunctionType
    )


def _main_guard(node):
    """Whether a module-level statement is ``if __name__ == "__main__":``.

    No worker imports a task module as ``__main__``, so the guarded block
    runs only when the file itself is the program (``python orders.py``),
    never while planning or in an attempt."""
    test = node.test if isinstance(node, ast.If) else None
    return (
        isinstance(test, ast.Compare) and len(test.ops) == 1
        and isinstance(test.ops[0], ast.Eq)
        and isinstance(test.left, ast.Name) and test.left.id == "__name__"
        and isinstance(test.comparators[0], ast.Constant)
        and test.comparators[0].value == "__main__"
    )


def _check_main_guard(node):
    if node.orelse:
        raise _declaration_error(
            node.orelse[0], 'an if __name__ == "__main__": block cannot have an else branch'
        )
    for inner in ast.walk(node):
        if any(map(_task_decorator, getattr(inner, "decorator_list", ()))):
            raise _declaration_error(
                inner, "declare tasks as synchronous functions at module scope"
            )


def _import_time_nodes(node):
    """The nodes of a module-level statement that run when the module is
    imported: all but the bodies of functions and lambdas, whose decorators
    and defaults do run."""
    stack = [node]
    while stack:
        current = stack.pop()
        yield current
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            stack.extend(getattr(current, "decorator_list", ()))
            stack.extend(current.args.defaults)
            stack.extend(default for default in current.args.kw_defaults if default)
        else:
            stack.extend(ast.iter_child_nodes(current))


def _check_entry_calls(tree):
    """Refuse a call to an imported entry point outside the ``__main__``
    block: every worker imports the module, so the call would start the
    work again from inside each attempt."""
    entry_names = {
        alias.asname or alias.name
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module == "rflow.local" and not node.level
        for alias in node.names if alias.name in _entry_points()
    }
    if not entry_names:
        return
    for statement in tree.body:
        if _main_guard(statement):
            continue
        for node in _import_time_nodes(statement):
            if (
                isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id in entry_names
            ):
                raise _declaration_error(node, (
                    f"ENTRY_POINT_UNGUARDED: {node.func.id}() at module scope would run "
                    "again each time a worker imports this module; call it under "
                    'if __name__ == "__main__":'
                ))


def _imports(node):
    if isinstance(node, ast.ImportFrom):
        if (
            node.level
            or not node.module
            or any(alias.name == "*" for alias in node.names)
        ):
            raise _declaration_error(
                node, "relative and wildcard imports are unsupported"
            )
        if node.module == "rflow.local" and all(
            alias.name in __all__
            and (alias.name not in _DECLARATION_IMPORTS or alias.asname is None)
            for alias in node.names
        ):
            return [alias.asname or alias.name for alias in node.names]
        modules = [node.module]
    else:
        modules = [alias.name for alias in node.names]
    if any(
        module == "__future__" or module.split(".")[0] not in sys.stdlib_module_names
        for module in modules
    ):
        raise _declaration_error(
            node,
            "only standard library imports, the local task, resource, RetryTask, "
            "COMPLETED_EMPTY, AssetResult, defer, run_context, asset, AssetView and Uses "
            "declarations and the other public rflow.local names are supported",
        )
    return [alias.asname or alias.name.split(".")[0] for alias in node.names]


def _plan_task_limit():
    raw = os.environ.get(_PLAN_TASKS_ENV)
    if raw is None:
        return _PLAN_TASK_DEFAULT
    if not re.fullmatch(r"[1-9][0-9]{0,5}", raw) or int(raw) > _PLAN_TASK_CEILING:
        raise ValueError(
            f"PLAN_LIMIT_INVALID: {_PLAN_TASKS_ENV} must be a decimal task count "
            f"from 1 to {_PLAN_TASK_CEILING}"
        )
    return int(raw)


_BUDGET_KEYS = ("task_ms", "exchange_ms", "staging_ms")


def _literal_budgets(value):
    """A literal plan budget declaration with the native bounds."""
    invalid = _declaration_error(
        value,
        "BUDGETS_INVALID: budgets must be a literal dict of integer task_ms "
        "(1000..86400000), exchange_ms (1000..60000) and staging_ms "
        "(10..six exchanges) milliseconds",
    )
    if not isinstance(value, ast.Dict) or len(value.keys) != len(_BUDGET_KEYS):
        raise invalid
    budgets = {}
    for key, item in zip(value.keys, value.values):
        if (
            not isinstance(key, ast.Constant) or key.value not in _BUDGET_KEYS
            or key.value in budgets
            or not isinstance(item, ast.Constant) or type(item.value) is not int
        ):
            raise invalid
        budgets[key.value] = item.value
    if not (
        1_000 <= budgets["task_ms"] <= 86_400_000
        and 1_000 <= budgets["exchange_ms"] <= 60_000
        and 10 <= budgets["staging_ms"] <= 6 * budgets["exchange_ms"]
    ):
        raise invalid
    return {key: budgets[key] for key in _BUDGET_KEYS}


def _parse_source(source):
    if type(source) is not str or len(source.encode("utf-8")) > _PLAN_SOURCE_LIMIT:
        raise ValueError("local source must be UTF-8 text up to 8 MiB")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # Compile warnings may contain source text.
            tree = ast.parse(source, filename="<local source>")
            # Parsing alone misses scope errors, e.g. return outside a function.
            # Compile the text, not the tree: Python 3.11 converts a tree
            # back recursively, within the recursion limit (about 990
            # levels), while its compiler takes the text about three times
            # as deep.
            code = compile(source, "<local source>", "exec", dont_inherit=True)
        for token in tokenize.generate_tokens(
            io.StringIO(source, newline=None).readline
        ):
            if token.type == tokenize.NAME and not token.string.isascii():
                raise ValueError(f"line {token.start[0]}: use ASCII identifiers")
    except SyntaxError as exc:
        location = f"line {exc.lineno}: " if exc.lineno is not None else ""
        if exc.msg.startswith("too many "):
            # A nesting limit of Python's own (parentheses, blocks).
            raise ValueError(f"{location}{exc.msg} for Python's compiler") from None
        raise ValueError(f"{location}invalid Python syntax") from None
    except (RecursionError, MemoryError):
        # CPython's parser and compiler bound how deeply an expression or
        # an elif chain nests; past that they raise these, without a line.
        raise ValueError(_too_deep(source)) from None
    except tokenize.TokenError:
        raise ValueError("invalid Python source") from None
    return tree, code


# What CPython accepts in a function body, measured for each version.
_NESTING_LIMITS = (
    "Python 3.11 accepts about 2,900 chained operators or elif branches; 3.12 and "
    "later about 5,900 elif branches and 9,900 (3.14: 28,000) chained operators"
)


def _too_deep(source):
    """The refusal of a source nested past Python's own compiler limits: it
    names the first top-level statement that fails alone, as ``task NAME``
    when a ``@task`` decorates it, and the limits by version."""
    where, subject = "", "the module"
    try:
        found = _deep_statement(source)
    except (SyntaxError, ValueError, tokenize.TokenError):
        found = None
    if found is not None:
        line, subject = found
        where = f"line {line}: "
    version = f"{sys.version_info[0]}.{sys.version_info[1]}"
    return (
        f"{where}{subject} nests too deeply for Python {version}'s compiler "
        f"({_NESTING_LIMITS}); split the expression, e.g. sum([a, b, ...]) "
        "for a + b + ..., or use a dict lookup for a long elif chain"
    )


def _deep_statement(source):
    """``(line, subject)`` of the first top-level statement (with its
    decorators) that Python cannot parse or compile alone for its depth."""
    lines = io.StringIO(source, newline="").readlines()
    statements = []  # [first line, [first tokens of each logical line]]
    level, start = 0, True
    for token in tokenize.generate_tokens(io.StringIO(source, newline=None).readline):
        kind = token.type
        if kind == tokenize.INDENT:
            level += 1
        elif kind == tokenize.DEDENT:
            level -= 1
        elif kind == tokenize.NEWLINE:
            start = True
        elif kind in (tokenize.NL, tokenize.COMMENT, tokenize.ENCODING, tokenize.ENDMARKER):
            continue
        elif start:
            start = False
            if level == 0:
                if statements and statements[-1][1][-1][0] == "@":
                    statements[-1][1].append([token.string])
                else:
                    statements.append([token.start[0], [[token.string]]])
        elif level == 0 and len(statements[-1][1][-1]) < 3:
            statements[-1][1][-1].append(token.string)
    for index, (line, logical) in enumerate(statements):
        end = statements[index + 1][0] if index + 1 < len(statements) else len(lines) + 1
        text = "".join(lines[line - 1:end - 1])
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                compile(text, "<local source>", "exec", dont_inherit=True)
        except (RecursionError, MemoryError):
            pass
        except Exception:
            continue
        else:
            continue
        task = any(words[:2] == ["@", "task"] for words in logical)
        head = next(words for words in logical if words[0] != "@")
        if head[:1] == ["async"]:
            head = head[1:]
        if head[:1] in (["def"], ["class"]) and len(head) > 1:
            kind = "task" if task and head[0] == "def" else (
                "function" if head[0] == "def" else "class"
            )
            return line, f"{kind} {head[1]}"
        return line, "the statement"
    return None


def _constant_names(source, names):
    """``source`` with each ``ast.Name`` node of ``names`` written as the
    string literal of its identifier, as planning canonicalizes a task
    reference in ``inputs`` or ``after``.

    Callers compile the text rather than a rewritten tree: a tree's
    conversion and recursive walks fail far earlier than Python's compiler
    does on text."""
    if not names:
        return source
    lines = io.StringIO(source, newline="").readlines()
    edits = {}
    for node in names:
        edits.setdefault(node.lineno - 1, []).append(
            (node.col_offset, node.end_col_offset, repr(node.id))
        )
    for index, spans in edits.items():
        # AST columns count UTF-8 bytes.
        data = lines[index].encode("utf-8")
        for start, end, text in sorted(spans, reverse=True):
            data = data[:start] + text.encode("utf-8") + data[end:]
        lines[index] = data.decode("utf-8")
    return "".join(lines)


def _ast_shape(tree):
    """A text of ``tree``'s node types and fields without positions, like
    ``ast.dump``, built with an explicit stack: equal for equal structures,
    and independent of how deeply the tree nests."""
    parts, pending = [], [(False, tree)]
    while pending:
        literal, item = pending.pop()
        if literal:
            parts.append(item)
        elif isinstance(item, ast.AST):
            pieces = [(True, type(item).__name__ + "(")]
            for field in item._fields:
                pieces += [(True, field + "="), (False, getattr(item, field, None)), (True, ",")]
            pieces.append((True, ")"))
            pending.extend(reversed(pieces))
        elif isinstance(item, list):
            pieces = [(True, "[")]
            for element in item:
                pieces += [(False, element), (True, ",")]
            pieces.append((True, "]"))
            pending.extend(reversed(pieces))
        else:
            parts.append(repr(item))
    return "".join(parts)


def _without_bind(tasks):
    return {
        name: {key: value for key, value in options.items() if key != "bind"}
        for name, options in tasks.items()
    }


def _structure_declarations(tree, assets_in):
    """Asset roles declared in the module and outside it, and ``Uses`` aliases.

    Returns ``(names, roles, aliases, described, ordered, partitioned,
    where)``: declaration name -> key, key -> roles, alias name -> ``(uses,
    node)``, key -> its declared descriptive fields (only keys that declare
    some), key -> the ``order`` fields an asset declares for its producers,
    key -> its partitions declaration (``_partitions.normalize``), and key ->
    where it is declared. A key declared twice anywhere is
    ``DUPLICATE_ASSET_STRUCTURE``, naming both places, even when the two
    declarations are equal.
    """
    names, roles, aliases, where, described, ordered = {}, {}, {}, {}, {}, {}
    partitioned = {}
    for key, declared, place, metadata in assets_in:
        roles[key] = declared
        where[key] = place
        metadata = dict(metadata)
        if "order" in metadata:
            ordered[key] = metadata.pop("order")
        if "partitions" in metadata:
            partitioned[key] = metadata.pop("partitions")
        if metadata:
            described[key] = metadata
    for node in tree.body:
        if not (
            isinstance(node, ast.Assign) and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
        ):
            continue
        declaration = _structure.asset_declaration(node.value)
        if declaration is not None:
            key, declared, metadata = declaration
            if key in roles:
                raise _declaration_error(node, (
                    f"DUPLICATE_ASSET_STRUCTURE: asset {key} is declared here and at "
                    f"{where[key]}; declare each asset's roles once"
                ))
            names[node.targets[0].id] = key
            roles[key] = declared
            where[key] = f"Python line {node.lineno}"
            if "order" in metadata:
                ordered[key] = metadata.pop("order")
            if "partitions" in metadata:
                partitioned[key] = metadata.pop("partitions")
            if metadata:
                described[key] = metadata
            continue
        alias = _structure.alias_declaration(node.value)
        if alias is not None:
            aliases[node.targets[0].id] = alias
    return names, roles, aliases, described, ordered, partitioned, where


def _structure_assignment(node, names, aliases):
    """A module-level ``Name = asset(...)`` or ``Name = Annotated[..., Uses(...)]``."""
    if not (
        isinstance(node, ast.Assign) and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
    ):
        return False
    target = node.targets[0].id
    if target in names:
        return names[target] == _structure.asset_declaration(node.value)[0]
    return target in aliases


def _data_call(node):
    """Whether a default has the shape ``NAME.data(...)`` or
    ``NAME.unconsumed(...)``."""
    return (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr in ("data", "unconsumed") and isinstance(node.func.value, ast.Name)
    )


_YAML_LOWERED = re.compile(r"# RustFlow YAML source sha256:[0-9a-f]{64}(?:\r\n|\r|\n)?")


def _yaml_lowered(source, tree):
    """Whether ``source`` is a module lowered from YAML: a module-level
    ``from rflow.local import task`` whose line follows the ``# RustFlow YAML
    source`` header line. The lowering puts both above the first function a
    producer runs, which need not be the module's first statement."""
    lines = io.StringIO(source, newline="").readlines()
    return any(
        isinstance(node, ast.ImportFrom) and node.module == "rflow.local" and node.level == 0
        and [alias.name for alias in node.names] == ["task"] and node.lineno >= 2
        and _YAML_LOWERED.fullmatch(lines[node.lineno - 2]) is not None
        for node in tree.body
    )


def _source_call(node):
    """Whether a default has the shape ``source(...)``."""
    return (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id == "source"
    )


def _source_parameter(node):
    """``{"parameter", "name"?}`` of the task parameter whose default is
    ``source(...)``, or ``None``: what makes the task capture from a source."""
    found = None
    for argument, default in _parameter_defaults(node):
        if default is None or not _source_call(default):
            continue
        if found is not None:
            raise _declaration_error(default, (
                "INVALID_SOURCE: a task captures from at most one source"
            ))
        found = {"parameter": argument.arg}
        arguments = [*default.args, *(keyword.value for keyword in default.keywords)]
        if len(arguments) > 1 or any(
            keyword.arg != "name" for keyword in default.keywords
        ):
            raise _declaration_error(default, "INVALID_SOURCE: source takes one name")
        if arguments:
            name = arguments[0]
            if not (
                isinstance(name, ast.Constant) and type(name.value) is str
                and _NATIVE_KEY.fullmatch(name.value) and len(name.value) <= 128
            ):
                raise _declaration_error(name, (
                    "INVALID_SOURCE: a source name is a literal string of 1 to 128 letters, "
                    "digits and '_', '.', ':' or '-'"
                ))
            found["name"] = name.value
    return found


def _data_ports(node, names):
    """``{parameter: port}`` of the task parameters whose default reads a
    module ``asset(...)`` declaration (``NAME.data(...)``): its input ports."""
    found = {}
    for argument, default in _parameter_defaults(node):
        if default is None:
            continue
        port = _structure.data_default(default, names)
        if port is not None:
            found[argument.arg] = port[1]
        elif _data_call(default):
            raise _declaration_error(default, (
                f"{default.func.value.id}.data() names no asset(...) declaration of this module"
            ))
    return found


def _structural_parameters(node, names):
    """Task parameters that may carry a structural annotation or default."""
    found = {
        argument.arg for argument, default in _parameter_defaults(node)
        if (isinstance(default, ast.Name) and default.id in names)
        or (_data_call(default) and default.func.value.id in names)
    }
    if len(node.decorator_list) == 1 and isinstance(node.decorator_list[0], ast.Call):
        for keyword in node.decorator_list[0].keywords:
            if keyword.arg == "bind" and isinstance(keyword.value, ast.Dict):
                found.update(
                    key.value for key in keyword.value.keys
                    if isinstance(key, ast.Constant) and type(key.value) is str
                )
    return found


def _backing_statement(node):
    """``(name, (function, kind, call))`` for a module-level
    ``name = function.bind(...)`` or ``name = task(...)(function)``."""
    if not (
        isinstance(node, ast.Assign) and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
    ):
        return None
    backed = _structure.backing(node.value)
    return None if backed is None else (node.targets[0].id, backed)


def _task_decorator(node):
    return isinstance(node, ast.Name) and node.id == "task" or (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "task"
    )


def _bound_names(node):
    """Module names one statement binds, as far as the plan needs them."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [node.name]
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        return [alias.asname or alias.name.split(".")[0] for alias in node.names]
    targets = []
    if isinstance(node, ast.Assign):
        targets = node.targets
    elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
        targets = [node.target]
    return [
        name.id for target in targets for name in ast.walk(target) if isinstance(name, ast.Name)
    ]


def _open_statement(node, open_scope_out):
    """Accept a module-level statement outside the plain grammar (engine plans)."""
    if open_scope_out is None:
        raise _declaration_error(
            node,
            "only imports, a docstring and synchronous function definitions are supported at module scope",
        )
    if isinstance(node, ast.ImportFrom) and node.level:
        raise _declaration_error(node, "relative imports are unsupported")
    for inner in ast.walk(node):
        if any(map(_task_decorator, getattr(inner, "decorator_list", ()))):
            raise _declaration_error(
                inner, "declare tasks as synchronous functions at module scope"
            )
    if "task" in _bound_names(node):
        raise _declaration_error(node, "task is reserved for the local decorator")
    open_scope_out.append(node.lineno)


def _plan(
    source, *, subset_parameter=None, allow_assets=True, allow_deferral=False,
    allow_semantic_yield=False, declared_tasks=None, budgets_out=None, eligibility_out=None,
    assets_in=(), structure_out=None, bind_where=None, open_scope_out=None, partitions_out=None,
    ports_in=None, engine=False,
):
    """Validate the entire module and DAG without running any source code.

    With ``engine`` or ``open_scope_out`` (a plan the execution engine
    runs), declaring assets records them (``_task_options``).

    A module-level literal ``budgets`` dict is appended to ``budgets_out``.
    With ``eligibility_out`` (a dict), ``@task(requires=..., groups=...)``
    is accepted and collected there by task name instead of entering the plan.

    Structural columns: ``assets_in`` lists asset roles declared outside the
    module (YAML manifest, ``--assets`` file) as ``(key, roles, where)``;
    the roles of every bound asset are added to ``structure_out`` (a dict).
    ``bind_where`` names where each YAML task's ``bind`` is written.

    With ``open_scope_out`` (a list), any other module-level statement is
    accepted too (constants, classes, other imports, helpers with other
    decorators) and its line is appended there: only the execution engine
    imports such a module. Tasks stay literal ``@task`` functions at module
    scope, and no other statement may rebind a task's name.

    Partitions: the plan's ``partitions`` facet (``_partitions.facet``, the
    domains and bindings of the partitioned assets the tasks record) is
    added to ``partitions_out`` (a dict) when it is not empty. ``ports_in``
    maps a YAML task to its input ports (``{parameter: port}``), as a
    parameter's ``ASSET.data()`` default gives them;
    A YAML-lowered module (``_yaml_lowered``: the ``# RustFlow YAML
    source`` header above its ``task`` import) states a manifest's ``{source: NAME}`` input as
    ``@task(source={parameter: NAME})``, which plans as that parameter's
    ``source(NAME)`` default; no other module accepts that option.
    """
    tree, code = _parse_source(source)
    yaml_lowered = _yaml_lowered(source, tree)
    _check_entry_calls(tree)
    (asset_names, roles, aliases, described, ordered, partitioned,
     declared_where) = _structure_declarations(tree, assets_in)
    task_limit = _plan_task_limit()
    generators = {
        body.co_name for body in code.co_consts
        if isinstance(body, CodeType) and body.co_flags & CO_GENERATOR
    }

    bindings = {"__builtins__", "__name__", "__doc__"}
    functions = []
    tasks: dict[str, Any] = {}
    factories = {}
    resource_imported = False
    direct_references = []
    infer_inputs = False
    declared_assets = set()
    has_asset_declaration = False
    plain_asset_declaration = False
    opened = []  # Names bound by statements outside the plain grammar.
    # Tasks backed by an existing function: ``Name = function.bind(...)``
    # makes ``function`` a template that runs only through its bindings;
    # ``Name = task(...)(function)`` adds a task and leaves ``function`` as
    # it is. The parameters such statements bind may carry structural
    # annotations on the function.
    templates, backed_structural = set(), {}
    for node in tree.body:
        backed = _backing_statement(node)
        if backed is None:
            continue
        _, (function_name, kind, call) = backed
        if kind == "bind":
            templates.add(function_name)
            found = {keyword.arg for keyword in call.keywords if keyword.arg}
        else:
            found = set()
            if isinstance(call.func, ast.Call):
                for keyword in call.func.keywords:
                    if keyword.arg == "bind" and isinstance(keyword.value, ast.Dict):
                        found.update(
                            key.value for key in keyword.value.keys
                            if isinstance(key, ast.Constant) and type(key.value) is str
                        )
        backed_structural.setdefault(function_name, set()).update(found)
    function_nodes, function_parameters = {}, {}
    task_nodes = {}  # Task name -> (function, statement that declares it).
    data_ports = {}  # Task name -> {parameter: input port} (ASSET.data()).
    capture_sources = {}  # Task name -> {"parameter", "name"?} (source()).

    def declare(name, node, decorator, where, arguments):
        """Plan the task ``name`` that runs function ``node``.

        ``decorator`` holds its options (``@task(...)`` on the function, or
        the ``task(...)`` of ``Name = task(...)(function)``); ``where`` is
        the statement errors point at; ``arguments`` are the
        ``(assets, inputs)`` of ``Name = function.bind(...)``, else ``None``.
        """
        nonlocal has_asset_declaration, plain_asset_declaration
        parameters = function_parameters[node.name]
        task_nodes[name] = (node, where)
        options = _task_options(
            decorator, direct_references, allow_deferral=allow_deferral,
            allow_semantic_yield=allow_semantic_yield, function=node, defined=tasks,
            allow_eligibility=eligibility_out is not None, allow_source=yaml_lowered,
            engine=engine or open_scope_out is not None,
        )
        bind = options.pop("bind", {})
        yaml_source = options.pop("source", None)
        skip = ()
        if arguments is not None:
            # An argument of bind replaces the function's own binding of that
            # parameter: a default, an inputs entry or a bind= entry.
            bound_assets, bound_inputs = arguments
            skip = bound_inputs.keys()
            slots = options.get("input_slots", {})
            for parameter in bound_assets.keys() | bound_inputs.keys():
                options["inputs"].pop(parameter, None)
                slots.pop(parameter, None)
                bind.pop(parameter, None)
            bind.update(bound_assets)
            for parameter, (producer, output, value) in bound_inputs.items():
                if producer not in tasks:
                    raise _declaration_error(value, (
                        f"bind argument {parameter} must name the output of a task defined "
                        "above this statement"
                    ))
                options["inputs"][parameter] = producer
                if output is not None and output != "result":
                    slots[parameter] = output
            if slots:
                options["input_slots"] = slots
            else:
                options.pop("input_slots", None)
        if name != node.name:
            options["function"] = node.name
        ports = {} if arguments is not None else _data_ports(node, asset_names)
        # A YAML producer's input ports (``inputs: {p: {asset: KEY}}``).
        for parameter, port in (ports_in or {}).get(name, {}).items():
            if parameter in ports:
                raise _declaration_error(where, (
                    f"parameter {parameter} reads an asset in YAML and has a .data() default"
                ))
            ports[parameter] = port
        for parameter in ports:
            if parameter in options["inputs"] or parameter in bind:
                raise _declaration_error(where, (
                    f"parameter {parameter} reads an asset (.data()) and is also bound to an "
                    "input or an asset view"
                ))
        if ports:
            data_ports[name] = ports
        captured = None if arguments is not None else _source_parameter(node)
        if captured is not None and "source" not in bindings:
            raise _declaration_error(where, "import source from rflow.local before using it")
        if yaml_source is not None:
            if captured is not None:
                raise _declaration_error(where, (
                    "INVALID_SOURCE: the task names a source in YAML and has a source() default"
                ))
            captured = yaml_source
        if captured is not None:
            if (
                captured["parameter"] in options["inputs"] or captured["parameter"] in bind
                or captured["parameter"] in ports
            ):
                raise _declaration_error(where, (
                    f"INVALID_SOURCE: parameter {captured['parameter']} receives the task's "
                    "source and is also bound to an input, an asset or an asset view"
                ))
            capture_sources[name] = captured
        bound = _structure.resolve(
            node, bind, asset_names, roles, aliases, skip=skip,
            stated_in="python" if declared_tasks is None else "yaml",
            stated_where=(bind_where or {}).get(name),
        )
        if bound and structure_out is not None:
            _structure.check(
                node, bound, roles, where=(bind_where or {}).get(name), task=name, at=where,
            )
        if bound:
            if not bound.keys().isdisjoint(
                options["inputs"].keys() | options.get("resources", {}).keys()
            ):
                raise _declaration_error(where, (
                    "INVALID_ASSET_BINDING: a parameter is bound to an asset and also "
                    "to an input or resource"
                ))
            options["bind"] = bound
        declared = {
            key: options.pop(key) for key in ("requires", "groups") if key in options
        }
        if declared:
            eligibility_out[name] = declared
        if "task" not in bindings:
            raise _declaration_error(
                where, "import task from rflow.local before using it"
            )
        if node.args.posonlyargs or node.args.vararg or node.args.kwarg:
            raise _declaration_error(
                where, "task parameters must accept explicit keyword bindings"
            )
        resources = options.get("resources", {})
        if not resources.keys() <= parameters or resources.keys() & options["inputs"].keys():
            raise _declaration_error(where, "resource bindings must name task parameters without data bindings")
        if "deferral" in options:
            # Any task may defer; its other parameters bind as on any task.
            if (
                not any(arg.arg == "checkpoint" for arg in node.args.kwonlyargs)
                or "checkpoint" in options["inputs"] or "checkpoint" in options.get("bind", {})
                or "checkpoint" in resources
            ):
                raise _declaration_error(
                    where, "deferral requires a keyword-only checkpoint parameter that is not an input"
                )
            if "once" in options:
                raise _declaration_error(where, (
                    "CHECKPOINT_WITH_ONCE: a once-only task is dispatched once; a deferral "
                    "would dispatch it again"
                ))
        elif "subsettable" in options and "record_assets" not in options:
            allowed = (
                (subset_parameter,)
                if subset_parameter is not None
                else ("requested_asset", "requested_assets")
            )
            if _required_parameters(node) != parameters or not any(
                parameters == {name} for name in allowed
            ):
                raise _declaration_error(
                    where, f"subsettable task must take only {' or '.join(allowed)}"
                )
            if "requested_assets" in parameters and len(options["assets"]) < 3:
                raise _declaration_error(
                    where, "requested_assets requires three or four declared assets"
                )
        elif not options["inputs"].keys() <= parameters:
            raise _declaration_error(
                where, "every task parameter needs exactly one input binding"
            )
        if (node.name in generators) != ("semantic_yield" in options):
            raise _declaration_error(
                where,
                "generator tasks are unsupported"
                if node.name in generators else "semantic_yield requires a synchronous generator",
            )
        if "assets" in options:
            if not allow_assets:
                raise _declaration_error(
                    where, "this command does not support assets"
                )
            has_asset_declaration = True
            if "record_assets" not in options:
                plain_asset_declaration = True
            if not options["assets"]:
                del options["assets"]  # Preserve the canonical wire omission.
        assets = options.get("assets", ())
        if not declared_assets.isdisjoint(assets):
            raise _declaration_error(where, "asset key has multiple producers")
        declared_assets.update(assets)
        if len(declared_assets) > _ASSET_LIMIT:
            raise _declaration_error(
                where, "at most 64 declared assets are supported"
            )
        tasks[name] = options
        if len(tasks) > task_limit:
            raise _declaration_error(
                where,
                f"PLAN_TOO_LARGE: the plan has more than {task_limit} tasks, the "
                f"configured limit; set {_PLAN_TASKS_ENV} (at most "
                f"{_PLAN_TASK_CEILING}) or split the plan",
            )

    for index, node in enumerate(tree.body):
        if (
            index == 0
            and isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Constant)
        ):
            if isinstance(node.value.value, str):
                continue
        if _main_guard(node):
            # Runs only as the program itself, so planning ignores it.
            _check_main_guard(node)
            continue
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            try:
                names = _imports(node)
            except ValueError:
                if open_scope_out is None or (
                    isinstance(node, ast.ImportFrom) and node.module == "rflow.local"
                ):
                    raise
                _open_statement(node, open_scope_out)
                opened.extend(_bound_names(node))
                continue
            sdk_import = isinstance(node, ast.ImportFrom) and node.module == "rflow.local"
            if "task" in names and not sdk_import:
                raise _declaration_error(
                    node, "task is reserved for the local decorator"
                )
            resource_imported |= sdk_import and "resource" in names
        elif (
            declared_tasks is None and isinstance(node, ast.Assign) and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "infer_inputs"
        ):
            infer_inputs = _literal_inference(node.value)
            names = ["infer_inputs"]
        elif (
            declared_tasks is None and isinstance(node, ast.Assign) and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "budgets"
        ):
            declared_budgets = _literal_budgets(node.value)
            if budgets_out is not None:
                budgets_out.append(declared_budgets)
            names = ["budgets"]
        elif _structure_assignment(node, asset_names, aliases):
            names = [node.targets[0].id]
        elif (
            open_scope_out is not None and isinstance(node, ast.FunctionDef)
            and node.decorator_list and not any(map(_task_decorator, node.decorator_list))
            and not any(
                isinstance(item, ast.Name) and item.id == "resource" for item in node.decorator_list
            )
        ):
            # A helper with its own decorators (a resource factory is not one).
            _open_statement(node, open_scope_out)
            opened.append(node.name)
            continue
        elif (backed := _backing_statement(node)) is not None:
            # ``Name = function.bind(...)`` or ``Name = task(...)(function)``:
            # one more task, named ``Name``, that runs an existing function.
            task_name, (function_name, kind, call) = backed
            function = function_nodes.get(function_name)
            if function is None or (kind == "bind") != (function_name in templates):
                raise _declaration_error(node, (
                    f"{function_name} is not a function defined above this statement"
                    if function is None else
                    f"{function_name} is a task function; bind it with "
                    f"{function_name}.bind(...) or apply task(...) to a plain function"
                ))
            if kind == "bind":
                decorator = function.decorator_list[0]
                arguments = _structure.bind_arguments(call, asset_names, _dependency_default)
            else:
                decorator = call.func if isinstance(call.func, ast.Call) else ast.copy_location(
                    ast.Name(id="task", ctx=ast.Load()), call.func,
                )
                arguments = None
            declare(task_name, function, decorator, node, arguments)
            names = [task_name]
        elif isinstance(node, ast.FunctionDef):
            functions.append(node)
            if node.name == "task":
                raise _declaration_error(
                    node, "task is reserved for the local decorator"
                )
            names = [node.name]
            is_resource = (
                len(node.decorator_list) == 1
                and isinstance(node.decorator_list[0], ast.Name)
                and node.decorator_list[0].id == "resource"
            )
            parameters = (
                _resource_dependencies(node) if is_resource
                else _parameters(
                    node, structural=_structural_parameters(node, asset_names)
                    | backed_structural.get(node.name, set()),
                    as_task=node.name in backed_structural or None,
                )
            )
            if is_resource:
                if not resource_imported or node.name in generators:
                    raise _declaration_error(node, "import resource from rflow.local and return a context manager")
                factories[node.name] = (node, parameters)
                if len(factories) > _RESOURCE_LIMIT:
                    raise _declaration_error(node, "at most sixteen resource factories are supported")
            elif node.decorator_list and len(node.decorator_list) != 1:
                raise _declaration_error(node, "only one decorator is supported")
            if not is_resource:
                function_nodes[node.name] = node
                function_parameters[node.name] = parameters
            if not is_resource and node.decorator_list and node.name not in templates:
                declare(node.name, node, node.decorator_list[0], node, None)
            elif node.name in templates and not _is_task_function(node):
                raise _declaration_error(node, (
                    f"{node.name} is bound with {node.name}.bind(...): decorate it with @task"
                ))
        else:
            _open_statement(node, open_scope_out)
            opened.extend(_bound_names(node))
            continue
        for name in names:
            if not _identifier(name) or name in bindings:
                raise _declaration_error(node, "invalid or duplicate module binding")
            bindings.add(name)

    if not tasks:
        raise ValueError("local source needs at least one @task function")
    for name in opened:
        if name in tasks or name in factories:
            raise ValueError(f"module-level code rebinds the task or resource name {name}")
    _validate_resources(factories)
    # A deferring task's resources open around each segment of its body.
    if any(options.get("resources") for options in tasks.values()) and (
        has_asset_declaration
        or any("semantic_yield" in options for options in tasks.values())
    ):
        raise ValueError("resource bindings require a task plan without asset outputs or semantic yields")
    for name, captured in capture_sources.items():
        # The native plan's own field order (``SourceSpec``).
        tasks[name]["source"] = {
            "parameter": captured["parameter"],
            **({"name": captured["name"]} if "name" in captured else {}),
        }
    if declared_tasks is not None and _without_bind(tasks) != _without_bind(declared_tasks):
        raise LocalCommandError("lowered Python does not match the local YAML authoring projection")
    _lower_order(tasks, task_nodes, ordered)
    facet = _partitions.facet(tasks, partitioned, declared_where, data_ports)
    if partitions_out is not None:
        partitions_out.update(facet)
    if structure_out is not None:
        # Every bound asset, and every produced asset that says what it is
        # (a description, owners, tags or its physical dataset).
        for options in tasks.values():
            keys = [binding["asset"] for binding in options.get("bind", {}).values()]
            keys += [key for key in options.get("assets", ()) if key in described]
            for key in keys:
                if key in roles:
                    structure_out[key] = {
                        "roles": {role: list(columns) for role, columns in roles[key].items()},
                        **json.loads(json.dumps(described.get(key, {}))),
                    }
        conflict = _structure.dataset_conflict(structure_out)
        if conflict is not None:
            raise ValueError(conflict)
    # A loss policy is each task's own on the execution engine; the plan
    # rules (LOSS_POLICY_ROUTE) bound a plan another option keeps off it.
    if any("once" in options for options in tasks.values()):
        _check_once_plan(tasks.values(), has_asset_declaration, engine=open_scope_out is not None)
    # On the execution engine a task that records one asset passes that
    # asset's value to the tasks that take it as an input.
    engine = engine or open_scope_out is not None
    recorded = {
        name for name, options in tasks.items()
        if "record_assets" in options and not (engine and len(options.get("assets", ())) == 1)
    }
    if recorded and any(
        not recorded.isdisjoint(options["inputs"].values())
        or not recorded.isdisjoint(options.get("input_slots", {}).values())
        for options in tasks.values()
    ):
        raise ValueError(
            "a task that records several assets passes no value to other tasks (what it "
            "returns is recorded as its assets); order them with after=, bind one asset "
            "with bind=, or have a separate task return the value they need"
            if engine else
            "a task that records assets passes no value to other tasks (what it returns is "
            "recorded as its assets); order them with after=, and have a separate task "
            "return the value they need"
        )
    if _has_objects(tasks.values()) and (plain_asset_declaration or any(
        "subsettable" in options and "record_assets" not in options for options in tasks.values()
    )):
        raise ValueError("output_codec cannot share a plan with asset declarations")
    # On the execution engine a hook is an ordinary follow-up task beside
    # managed objects; only the old routes' object runs take no hook.
    if not engine and _has_objects(tasks.values()) and any(
        options.get("trigger_rule") in _HOOK_RULES for options in tasks.values()
    ):
        raise ValueError("output_codec plans support only the all_done trigger rule")
    # On the execution engine a hook is a follow-up task beside
    # asset tasks (HOOK_WITH_ASSETS bounds only the PreviewStore routes).
    if has_asset_declaration and not engine and any(
        options.get("trigger_rule") in _HOOK_RULES for options in tasks.values()
    ):
        raise ValueError("hooks require a plan without asset declarations")
    # Scalar plans keep joins and cutoffs apart; managed-object plans (which
    # never declare assets) can pin both.
    # Scalar joins with cutoffs are a route row (DEADLINE_WITH_TRIGGER_RULE)
    # that the execution engine lifts.
    if has_asset_declaration:
        _reject_deadlines(
            tasks.values(), reason="plans with asset declarations or all_done are unsupported"
        )
    for function in functions:
        for statement in function.body:
            for child in ast.walk(statement):
                if getattr(child, "decorator_list", ()):
                    raise _declaration_error(child, "nested decorators are unsupported")
                if isinstance(child, ast.Call) and isinstance(child.func, ast.Name):
                    if child.func.id == "task" or child.func.id in tasks:
                        raise _declaration_error(
                            child, "refer to tasks only through input bindings"
                        )

    dependencies = {}
    for name, (function, where) in task_nodes.items():
        options = tasks[name]
        data = set(options["inputs"].values())
        control = set(options.get("after", ()))
        if not data <= tasks.keys():
            raise _declaration_error(
                where, "input refers to an unknown upstream task"
            )
        if not control <= tasks.keys():
            raise _declaration_error(
                where, "after refers to an unknown upstream task"
            )
        resources = options.get("resources", {})
        if not set(resources.values()) <= factories.keys():
            raise _declaration_error(where, "resource binding refers to an unknown factory")
        infer = options.pop("infer_inputs", infer_inputs)
        if "subsettable" not in options:
            required = (
                _required_parameters(function) - resources.keys() - options.get("bind", {}).keys()
                - data_ports.get(name, {}).keys()
                - {options.get("source", {}).get("parameter")}
                - ({"checkpoint"} if "deferral" in options else set())
            )
            missing = required - options["inputs"].keys()
            if infer and "trigger_rule" not in options:
                for producer in sorted(missing & tasks.keys()):
                    if "named_outputs" in tasks[producer]:
                        raise _declaration_error(where, "inferred producer requires an explicit output slot")
                    options["inputs"][producer] = producer
                    data.add(producer)
            if not required <= options["inputs"].keys():
                raise _declaration_error(
                    where, "every task parameter needs exactly one input binding unless it has a default"
                )
        if "trigger_rule" in options:
            # A join receives None for an input declared `x: T | None = None`
            # whose predecessor did not succeed.
            optional = sorted(_optional_parameters(function) & options["inputs"].keys())
            if optional:
                options["optional_inputs"] = optional
        dependencies[name] = data | control
        refusal = _predecessors_refusal(name, options)
        if refusal is not None:
            raise _declaration_error(where, refusal)
    # Kahn's algorithm: linear in tasks plus edges at the configured limit.
    waiting = {name: len(upstream) for name, upstream in dependencies.items()}
    successors = {}
    for name, upstream in dependencies.items():
        for parent in upstream:
            successors.setdefault(parent, []).append(name)
    ready = [name for name, count in waiting.items() if not count]
    while ready:
        name = ready.pop()
        del waiting[name]
        for child in successors.get(name, ()):
            waiting[child] -= 1
            if not waiting[child]:
                ready.append(child)
    dependencies = waiting
    if dependencies:
        function = next(
            where for name, (_, where) in task_nodes.items() if name in dependencies
        )
        raise _declaration_error(function, "task graph contains a cycle")
    if direct_references:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            code = compile(_constant_names(source, direct_references), "<local source>",
                           "exec", dont_inherit=True)
    return code, tasks


def _predecessors_refusal(name, options):
    """The native ``TASK_PREDECESSORS_LIMIT`` sentence for a task over a bound,
    else ``None``: the same count and bounds that apply and run check, so a
    plan ``rflow plan`` accepts is not refused for them later. The execution
    engine counts one edge per data input and one per ``after`` entry that
    no input already names."""
    inputs = options["inputs"]
    if len(inputs) > _INPUT_LIMIT:
        return (
            f"TASK_PREDECESSORS_LIMIT: task {name} declares {len(inputs)} data inputs; "
            f"at most {_INPUT_LIMIT}"
        )
    producers = set(inputs.values())
    count = len(inputs) + sum(parent not in producers for parent in options.get("after", ()))
    if count > _PREDECESSOR_LIMIT:
        return (
            f"TASK_PREDECESSORS_LIMIT: task {name} declares {count} predecessors; "
            f"at most {_PREDECESSOR_LIMIT}"
        )
    return None


def _lower_order(tasks, task_nodes, ordered):
    """Resolve each task's ``order`` (its own fields over those of an asset
    it produces) and give each ``gate`` task subject its control edge."""
    for name, options in tasks.items():
        where = task_nodes[name][1]
        own = options.pop("order", None)
        assets = options.get("assets", ())
        sources = [key for key in assets if key in ordered]
        if own is None and not sources:
            pass
        elif len(sources) > 1 and "stream" not in (own or {}):
            raise _declaration_error(where, (
                f"ORDER_STREAM_REQUIRED: task {name} produces {', '.join(sources)}, each "
                "declaring an order; name the one stream with order={\"stream\": ...}"
            ))
        else:
            declared = {**(ordered[sources[0]] if sources else {}), **(own or {})}
            resolved = _order.resolve(declared, assets, sources[0] if sources else None)
            if resolved["unit"] == "group" and "once" in options:
                raise _declaration_error(where, _ORDER_WITH_ONCE_GROUP)
            options["order"] = resolved
        if "gate" not in options:
            continue
        subjects = _order.gate_tasks(options["gate"])
        unknown = [subject for subject in subjects if subject not in tasks or subject == name]
        if unknown:
            raise _declaration_error(where, (
                f"GATE_UNKNOWN_TASK: the gate of {name} names {', '.join(unknown)}, which is "
                + ("the task itself" if unknown == [name] else "not a task of this flow")
            ))
        if options.get("trigger_rule") in _HOOK_RULES:
            raise _declaration_error(where, (
                f"GATE_INVALID: {options['trigger_rule']} runs after its after list settles; "
                "a hook takes no gate"
            ))
        edges = set(subjects) - set(options["inputs"].values()) - set(options.get("after", ()))
        if edges:
            options["after"] = sorted(set(options.get("after", ())) | edges)


def _validate_resources(factories):
    pending = {}
    for name, (node, dependencies) in factories.items():
        if not dependencies <= factories.keys():
            raise _declaration_error(node, "resource dependency refers to an unknown factory")
        pending[name] = set(dependencies)
    while pending:
        ready = {name for name, needs in pending.items() if not needs}
        if not ready:
            node, _ = factories[min(pending)]
            raise _declaration_error(node, "resource dependency graph contains a cycle")
        pending = {name: needs - ready for name, needs in pending.items() if name not in ready}


def _scalar(value):
    return (
        value is None
        or type(value) is bool
        or (type(value) is int and -(2**63) <= value < 2**63)
    )


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object member")
        result[key] = value
    return result


def _decode(frame):
    if len(frame) > _FRAME_LIMIT:
        raise ValueError("local message exceeds 64 MiB")
    return json.loads(frame.decode("utf-8"), object_pairs_hook=_unique_object)


def _encode(message):
    frame = json.dumps(
        message, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    if len(frame) > _FRAME_LIMIT:
        raise ValueError("local message exceeds 64 MiB")
    return frame


def _version_one(message):
    return (
        type(message) is dict
        and type(message.get("version")) is int
        and message["version"] == 1
    )


def _read_regular_file(path, limit, description):
    # Refuse pipes, devices, etc. without blocking on their open or read.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError(f"{description} must be a regular file")
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"{description} exceeds {limit // 1024} KiB")
    return data


def _read_source(path, limit=_PLAN_SOURCE_LIMIT):
    data = _read_regular_file(path, limit, "local source")
    try:
        return data.decode("utf-8")
    except UnicodeError:
        raise ValueError("local source must be UTF-8") from None


def _yaml_name(value):
    return _identifier(value) and not keyword.iskeyword(value) and value != "__debug__"


def _yaml_projection(report, raw, digest):
    """Validate the private native response before inserting anything into Python."""
    invalid = LocalCommandError("invalid local YAML authoring response")
    if (
        not _version_one(report)
        or report.keys() - {"assets"} != {"version", "dag_id", "source_sha256", "tasks", "task_origins"}
    ):
        raise invalid
    if report["source_sha256"] != digest:
        raise LocalCommandError("local YAML authoring source digest mismatch")
    dag_id = report["dag_id"]
    entries = report["tasks"]
    if (
        type(dag_id) is not str
        or not re.fullmatch(r"[ -~]{1,1024}", dag_id)
        or dag_id in (".", "..") or "/" in dag_id or "\\" in dag_id
        or type(entries) is not list or not 1 <= len(entries) <= _TASK_LIMIT
    ):
        raise invalid

    tasks = {}
    for entry in entries:
        if (
            type(entry) is not dict
            or not {"name", "inputs"} <= entry.keys() <= {
                "name", "inputs", "after", "retry", "loss_policy", "deadline_at_ms", "trigger_rule",
                "output_codec", "deferral", "named_outputs", "input_slots", "infer_inputs", "once",
                "assets", "record_assets", "subsettable", "checks", "bind", "function",
                "order", "gate", "ports", "source",
            }
        ):
            raise invalid
        name, inputs, after = entry["name"], entry["inputs"], entry.get("after", [])
        if (
            not _yaml_name(name) or name in tasks
            or type(inputs) is not dict or len(inputs) > _ROUTE_INPUT_LIMIT
            or any(not _yaml_name(key) or not _yaml_name(value) for key, value in inputs.items())
            or type(after) is not list or len(after) > _TASK_LIMIT
            or not all(_yaml_name(parent) for parent in after)
            or len(set(after)) != len(after)
        ):
            raise invalid
        tasks[name] = {"inputs": dict(sorted(inputs.items()))}
        if "function" in entry:
            if not _yaml_name(entry["function"]) or entry["function"] == name:
                raise invalid
            tasks[name]["function"] = entry["function"]
        if "bind" in entry:
            tasks[name]["bind"] = _yaml_bind(entry["bind"], invalid)
        if "ports" in entry:
            ports = entry["ports"]
            if (
                type(ports) is not dict or not 1 <= len(ports) + len(inputs) <= _ROUTE_INPUT_LIMIT
                or not ports.keys().isdisjoint(inputs)
                or any(
                    not _yaml_name(parameter) or type(port) is not dict
                    or not {"asset"} <= port.keys() <= (
                        {"asset", "unconsumed", "limit", "versions", "order", "start", "name",
                         "allow_empty"} if "unconsumed" in port
                        else {"asset", "mapping", "missing", "from"}
                    )
                    or not _structure.valid_key(port["asset"])
                    for parameter, port in ports.items()
                )
            ):
                raise invalid
            tasks[name]["ports"] = ports
        if "source" in entry:
            captured = entry["source"]
            if (
                type(captured) is not dict or captured.keys() != {"parameter", "name"}
                or not _yaml_name(captured["parameter"]) or captured["parameter"] in inputs
                or captured["parameter"] in entry.get("ports", {})
                or type(captured["name"]) is not str
                or not _NATIVE_KEY.fullmatch(captured["name"]) or len(captured["name"]) > 128
            ):
                raise invalid
            tasks[name]["source"] = captured
        if "infer_inputs" in entry:
            if type(entry["infer_inputs"]) is not bool:
                raise invalid
            tasks[name]["infer_inputs"] = entry["infer_inputs"]
        if "input_slots" in entry:
            slots = entry["input_slots"]
            if (type(slots) is not dict or not slots or not slots.keys() <= inputs.keys()
                    or any(not _yaml_name(slot) or slot == "result" for slot in slots.values())):
                raise invalid
            tasks[name]["input_slots"] = slots
        if "named_outputs" in entry:
            slots = entry["named_outputs"]
            if (type(slots) is not dict or not 1 <= len(slots) <= _NAMED_SLOTS
                    or any(not _yaml_name(slot) or slot == "result" for slot in slots)):
                raise invalid
            try:
                codecs = {slot: _codec_descriptor(codec, normalized=True) for slot, codec in slots.items()}
            except ValueError:
                raise invalid from None
            tasks[name]["named_outputs"] = codecs
        if after:
            tasks[name]["after"] = sorted(after)
        if "retry" in entry:
            retry = _literal_retry_policy(entry["retry"])
            if retry is None or retry != entry["retry"]:
                raise invalid
            tasks[name]["retry"] = retry
        if "loss_policy" in entry:
            if entry["loss_policy"] != "retry_safe" or "deadline_at_ms" in entry:
                raise invalid
            tasks[name]["loss_policy"] = entry["loss_policy"]
        if "once" in entry:
            if entry["once"] is True:
                scopes = True
            else:
                try:
                    scopes = _once_scopes(entry["once"])
                except ValueError:
                    raise invalid from None
                if scopes != entry["once"]:
                    raise invalid
            tasks[name]["once"] = scopes
        if "deadline_at_ms" in entry:
            deadline = entry["deadline_at_ms"]
            if not _positive_i64(deadline):
                raise invalid
            tasks[name]["deadline_at_ms"] = deadline
        if "output_codec" in entry:
            try:
                codec = _codec_descriptor(entry["output_codec"], normalized=True)
            except ValueError:
                raise invalid from None
            tasks[name]["output_codec"] = codec
        if "deferral" in entry:
            if entry["deferral"] != "checkpoint_v1":
                raise invalid
            tasks[name]["deferral"] = "checkpoint_v1"
        if "trigger_rule" in entry:
            rule = entry["trigger_rule"]
            if (
                rule not in _TRIGGER_RULES or inputs or not after or "retry" in entry
            ):
                raise invalid
            tasks[name]["trigger_rule"] = rule
        if ("record_assets" in entry) != ("assets" in entry) or (
            ("subsettable" in entry or "checks" in entry) and "record_assets" not in entry
        ):
            raise invalid
        if "record_assets" in entry:
            assets, checks = entry["assets"], entry.get("checks", {})
            if (
                entry["record_assets"] is not True
                or type(assets) is not list or not 1 <= len(assets) <= _RECORDED_ASSET_LIMIT
                or not all(_asset_key(key) for key in assets) or assets != sorted(set(assets))
                or entry.get("subsettable", True) is not True
                or type(checks) is not dict or len(checks) > _CHECK_LIMIT
                or ("checks" in entry and not checks)
                or any(
                    not _identifier(check) or type(spec) is not dict
                    or spec.get("asset") not in assets
                    or spec.keys() not in ({"asset"}, {"asset", "severity"})
                    or spec.get("severity", "warn") != "warn"
                    for check, spec in checks.items()
                )
            ):
                raise invalid
            tasks[name]["assets"] = assets
            tasks[name]["record_assets"] = True
            if "subsettable" in entry:
                tasks[name]["subsettable"] = True
            if checks:
                tasks[name]["checks"] = checks
    # A managed-object graph (an output_codec on any producer) may combine
    # joins and deadlines; the native parser refuses them in a scalar one.
    if (
        any("trigger_rule" in task for task in tasks.values())
        and any("deadline_at_ms" in task for task in tasks.values())
        and not any("output_codec" in task for task in tasks.values())
    ):
        raise invalid
    for task in tasks.values():
        if not (set(task["inputs"].values()) | set(task.get("after", ()))) <= tasks.keys():
            raise invalid

    locations = _yaml_locations(report["task_origins"], raw, tasks)
    # An input port's `mapping`, `missing` and `from` pass through as
    # written: they are lowered here by the constructors `ASSET.data()` uses.
    for name, task in tasks.items():
        if "ports" not in task:
            continue
        line, column = locations[name]
        lowered = {}
        for parameter, port in sorted(task["ports"].items()):
            if parameter in task.get("bind", {}):
                raise ValueError(
                    f"YAML line {line}, column {column}: INVALID_ASSET_BINDING: task {name}: "
                    f"parameter {parameter} reads an asset (inputs) and is also bound (bind)"
                )
            try:
                lowered[parameter] = (
                    _partitions.consumer_from_plain(port) if "unconsumed" in port
                    else _partitions.port_from_plain(port)
                )
            except ValueError as exc:
                code, _, message = str(exc).partition(": ")
                raise ValueError(
                    f"YAML line {line}, column {column}: {code}: task {name}, input "
                    f"{parameter}: {message}"
                ) from None
        task["ports"] = lowered
    # A producer's `order:` and `gate:` are passed through as written; they
    # are checked here, as `@task(order=..., gate=...)` checks them.
    for entry in entries:
        for field in ("order", "gate"):
            if field in entry:
                try:
                    tasks[entry["name"]][field] = (
                        _order.fields(entry[field]) if field == "order"
                        else _order.gate(entry[field])
                    )
                except ValueError as exc:
                    line, column = locations[entry["name"]]
                    raise ValueError(f"YAML line {line}, column {column}: {exc}") from None
    return (
        tasks,
        locations,
        _yaml_assets(report.get("assets", {}), "YAML", invalid),
    )


def _yaml_bind(bind, invalid):
    """A projected YAML ``bind``: parameter -> {"asset": key, "uses"?: {...}}."""
    if type(bind) is not dict or not 1 <= len(bind) <= _ROUTE_INPUT_LIMIT:
        raise invalid
    out = {}
    for parameter, entry in bind.items():
        if (
            not _yaml_name(parameter) or type(entry) is not dict
            or not {"asset"} <= entry.keys() <= {"asset", "uses"}
            or not _structure.valid_key(entry["asset"])
        ):
            raise invalid
        out[parameter] = {"asset": entry["asset"]}
        if "uses" in entry:
            try:
                uses = _structure.normalize_uses(entry["uses"])
            except (ValueError, AttributeError, TypeError):
                raise invalid from None
            if not uses or uses != entry["uses"]:
                raise invalid
            out[parameter]["uses"] = uses
    return out


def _yaml_assets(assets, label, invalid):
    """Natively parsed asset roles: a list of ``(key, roles, where, metadata)``.

    The parser passes ``description``, ``owners`` and ``tags`` through as it
    read them; they are checked here, as ``asset(...)`` checks them, so a
    refusal names the asset and the key with the asset's YAML location.
    """
    if type(assets) is not dict or len(assets) > _ASSET_LIMIT:
        raise invalid
    found = []
    for key, entry in assets.items():
        if (
            type(entry) is not dict
            or not {"roles", "line", "column"} <= entry.keys()
            <= {"roles", "line", "column", "order", *_structure.METADATA_KEYS, *_YAML_PARTITION_KEYS}
            or not all(
                type(entry[part]) is str and re.fullmatch(r"[1-9][0-9]{0,4}", entry[part])
                for part in ("line", "column")
            )
        ):
            raise invalid
        try:
            roles = _structure.normalize_roles(key, entry["roles"])
        except (ValueError, AttributeError, TypeError):
            raise invalid from None
        place = f"{label} line {entry['line']}, column {entry['column']}"
        try:
            metadata = _structure.normalize_metadata(
                key, **{name: entry[name] for name in _structure.METADATA_KEYS if name in entry},
            )
        except ValueError as exc:
            raise ValueError(f"{place}: {exc}") from None
        if "order" in entry:
            try:
                metadata["order"] = _order.fields(entry["order"])
            except ValueError as exc:
                raise ValueError(f"{place}: asset {key}: {exc}") from None
        try:
            declared = {
                field: entry.get(yaml_field) for yaml_field, field in _YAML_PARTITION_KEYS.items()
            }
            if declared["partitions"] is not None:
                declared["partitions"] = _partitions.from_plain(declared["partitions"])
            partitioned = _partitions.normalize(key, **declared)
        except ValueError as exc:
            code, _, message = str(exc).partition(": ")
            if not message.startswith("asset "):
                message = f"asset {key}: {message}"
            raise ValueError(f"{place}: {code}: {message}") from None
        if partitioned is not None:
            metadata["partitions"] = partitioned
        found.append((key, roles, place, metadata))
    return found


# The partition keys of a YAML asset entry, by the ``_partitions.normalize``
# argument each gives.
_YAML_PARTITION_KEYS = {
    "partitions": "partitions", "start": "start", "end": "end", "exclude": "exclude",
    "include-open": "include_open",
}


def _assets_file(path):
    """The asset roles of an ``--assets`` file, read by the bundled parser."""
    if path is None:
        return []
    raw, digest = _read_authoring_yaml(path)
    result = _native((["authoring-assets"], raw), capture=True, diagnostic=True)
    if result.returncode == 2:
        raise ValueError(_yaml_diagnostic(result.stderr).replace("YAML", "assets file", 1))
    invalid = LocalCommandError("invalid local assets file response")
    if result.returncode != 0:
        raise invalid
    try:
        report = _decode(result.stdout)
    except (ValueError, RecursionError):
        raise invalid from None
    if (
        not _version_one(report) or report.keys() != {"version", "source_sha256", "assets"}
        or report["source_sha256"] != digest
    ):
        raise invalid
    return _yaml_assets(report["assets"], f"assets file {os.fspath(path)}", invalid)


def _structure_inputs(*sources):
    """Merge asset roles declared outside the module; one key twice is refused."""
    merged, where = [], {}
    for source in sources:
        for key, roles, place, metadata in source:
            if key in where:
                raise ValueError(
                    f"DUPLICATE_ASSET_STRUCTURE: asset {key} is declared at {where[key]} and at "
                    f"{place}; declare each asset's roles once"
                )
            where[key] = place
            merged.append((key, roles, place, metadata))
    return merged


def _yaml_locations(origins, raw, tasks):
    invalid = LocalCommandError("invalid local YAML authoring response")
    if (
        type(origins) is not dict or origins.keys() != {"coverage", "paths"}
        or origins["coverage"] != "TASK_KEY_ANCHOR"
        or type(origins["paths"]) is not dict or origins["paths"].keys() != tasks.keys()
    ):
        raise invalid
    line_starts = [3 if raw.startswith(b"\xef\xbb\xbf") else 0]
    line_starts.extend(match.end() for match in re.finditer(rb"\r\n|\r|\n", raw))
    locations = {}
    for name, anchor in origins["paths"].items():
        if (
            type(anchor) is not dict
            or anchor.keys() != {"byte_start", "byte_end", "line", "column"}
            or not all(type(part) is str and re.fullmatch(r"(?:0|[1-9][0-9]{0,4})", part)
                       for part in anchor.values())
        ):
            raise invalid
        start, end, line, column = (
            int(anchor[key]) for key in ("byte_start", "byte_end", "line", "column")
        )
        if not line_starts[0] <= start < end <= len(raw):
            raise invalid
        # The document has already been checked as UTF-8. Anchors must cover
        # complete characters, not continuation bytes in a different lexeme.
        if raw[start] & 0xc0 == 0x80 or (end < len(raw) and raw[end] & 0xc0 == 0x80):
            raise invalid
        if line != bisect_right(line_starts, start):
            raise invalid
        if column != 1 + len(raw[line_starts[line - 1]:start].decode("utf-8")):
            raise invalid
        locations[name] = (line, column)
    return locations


def _read_authoring_yaml(path):
    try:
        # Refuse pipes, devices, etc. without blocking on their open or read.
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("YAML: local YAML source must be a regular file")
            raw = stream.read(_YAML_SOURCE_LIMIT + 1)
    except OSError:
        raise ValueError("YAML: cannot read local source") from None
    if len(raw) > _YAML_SOURCE_LIMIT:
        raise ValueError(
            f"{os.fspath(path)}: YAML_TOO_LARGE: the file is {max(info.st_size, len(raw))} "
            f"bytes, over the limit of {_YAML_SOURCE_LIMIT} bytes "
            f"({_YAML_SOURCE_LIMIT // 1024} KiB) for one YAML DAG or assets file; split the "
            "flow into smaller flows, or declare it in Python"
        )
    try:
        raw.decode("utf-8")
    except UnicodeError:
        raise ValueError("YAML: local source must be UTF-8") from None
    return raw, f"sha256:{sha256(raw).hexdigest()}"


def _authoring_yaml(path):
    raw, digest = _read_authoring_yaml(path)
    result = _native((["authoring-yaml"], raw), capture=True, diagnostic=True)
    if result.returncode == 2:
        raise ValueError(_yaml_diagnostic(result.stderr))
    if result.returncode != 0:
        raise LocalCommandError("local YAML authoring did not complete safely")
    try:
        report = _decode(result.stdout)
    except (ValueError, RecursionError):
        raise LocalCommandError("invalid local YAML authoring response") from None
    tasks, locations, assets = _yaml_projection(report, raw, digest)
    return digest, tasks, locations, assets


def _yaml_diagnostic(stderr):
    # The native route emits only a static code and optional coordinates. Do
    # not forward arbitrary subprocess diagnostics, paths, or source text.
    match = re.fullmatch(
        rb"rflow: ([A-Z][A-Z_0-9]{0,63})"
        rb"(?: at line ([0-9]{1,5}), column ([0-9]{1,5}))?"
        rb"( \(first at line [0-9]{1,5}, column [0-9]{1,5}\))?\n",
        stderr,
    )
    if not match:
        return "YAML: local authoring refused the document"
    code = match[1].decode("ascii")
    first = match[4].decode("ascii") if match[4] else ""
    if match[2] and int(match[2]) > 0 and int(match[3]) > 0:
        return f"YAML line {int(match[2])}, column {int(match[3])}: {code}{first}"
    return f"YAML: {code}{first}"


def _python_location(error, original_lines=None):
    message = str(error)
    match = re.match(r"line ([0-9]+): (.*)\Z", message)
    if match:
        line = int(match[1])
        if original_lines is not None and 1 <= line < len(original_lines):
            line = original_lines[line]
        return ValueError(f"Python line {line}: {match[2]}")
    return ValueError(f"Python: {message}")


def _yaml_execution_plan(
    source, yaml, *, allow_deferral=False, locations_out=None, assets=None, engine=False,
):
    """The lowered plan of a YAML DAG. ``engine`` (a plan the execution
    engine runs) admits what the same Python plan admits there."""
    digest, projected, locations, declared = _authoring_yaml(yaml)
    if locations_out is not None:
        locations_out.update(locations)
    return _lower_yaml_tasks(
        source, digest, projected, locations, allow_deferral=allow_deferral,
        assets_in=_structure_inputs(declared, _assets_file(assets)), engine=engine,
    )


class AssetYamlError(ValueError):
    """A native AssetWorkflow authoring refusal for the supplied YAML bytes.

    ``diagnostic`` is the decoded native refusal; its ``error`` object holds
    the stable ``code``, which is also the exception message.
    """

    def __init__(self, diagnostic):
        self.diagnostic = diagnostic
        super().__init__(diagnostic["error"]["code"])


def _asset_yaml_plan(source, yaml):
    raw, digest = _read_authoring_yaml(yaml)
    result = _native((["authoring-asset-yaml"], raw), capture=True, diagnostic=True)
    invalid = LocalCommandError("invalid local AssetWorkflow authoring response")
    if result.returncode not in (0, 2):
        raise invalid
    try:
        report = _decode(result.stdout if result.returncode == 0 else result.stderr)
    except (ValueError, RecursionError):
        raise invalid from None
    if type(report) is not dict or report.get("source_sha256") != digest:
        raise invalid
    if result.returncode == 2:
        error = report.get("error")
        if (
            result.stdout or report.get("execution_authorized") is not False
            or report.get("apply_authorized") is not False or type(error) is not dict
            or type(error.get("code")) is not str
            or not re.fullmatch(r"[A-Z][A-Z_0-9]{0,63}", error["code"])
        ):
            raise invalid
        raise AssetYamlError(report)
    if (
        result.stderr or not _version_one(report)
        or report.keys() != {"version", "source_sha256", "task", "asset", "task_origins"}
        or not _yaml_name(report["task"]) or not _asset_key(report["asset"])
    ):
        raise invalid
    # The producer records its one asset on the execution engine.
    tasks = {report["task"]: {"inputs": {}, "assets": [report["asset"]], "record_assets": True}}
    locations = _yaml_locations(report["task_origins"], raw, tasks)
    return raw, _lower_yaml_tasks(source, digest, tasks, locations)


def _lower_yaml_tasks(
    source, digest, projected, locations, *, allow_deferral=False, assets_in=(), engine=False,
):
    # Input ports are no task option: the planner adds them to the
    # parameters' ``.data()`` defaults, so the plan holds one port document.
    ports = {name: options["ports"] for name, options in projected.items() if "ports" in options}
    projected = {
        name: {key: value for key, value in options.items() if key != "ports"}
        for name, options in projected.items()
    }
    try:
        original = _read_source(source)
        tree, _ = _parse_source(original)
    except OSError:
        raise ValueError("Python: cannot read local source") from None
    except ValueError as exc:
        raise _python_location(exc) from None

    # A producer runs the function of its own name, or (``function``) the
    # callable it names: one function may back several producers.
    callables = {name: options.get("function", name) for name, options in projected.items()}
    selected = {}
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue  # The planner checks all other module statements.
        if node.decorator_list:
            raise ValueError(f"Python line {node.lineno}: YAML requires unadorned functions")
        if node.name in callables.values():
            if isinstance(node, ast.AsyncFunctionDef):
                raise ValueError(f"Python line {node.lineno}: YAML requires synchronous functions")
            if node.name in selected:
                raise ValueError(f"Python line {node.lineno}: duplicate YAML task function")
            selected[node.name] = node
    for name in sorted(projected):
        if callables[name] not in selected:
            line, col = locations[name]
            raise ValueError(f"YAML line {line}, column {col}: task needs a matching top-level Python function")
        node = selected[callables[name]]
        named = {argument.arg for argument in (*node.args.args, *node.args.kwonlyargs)}
        for parameter in sorted(ports.get(name, {}).keys() - named):
            line, col = locations[name]
            raise ValueError(
                f"YAML line {line}, column {col}: task {name}: input {parameter} reads an asset, "
                f"but function {node.name} has no parameter {parameter}"
            )

    # Preserve exact bytes (including CRLF/mixed newlines, comments, Unicode
    # text and the final newline's absence). Insert before the first selected
    # function, leaving the module docstring and header in place.
    # A producer named like its function is a decorator above it, as
    # always; each other producer of a function is ``name =
    # task(...)(function)`` at the end of the module.
    by_line = {
        node.lineno: projected.get(name) for name, node in selected.items()
    }
    first = min(by_line)

    def decorator(options):
        arguments = []
        # Terminal-control declarations forbid even explicit empty inputs.
        if options["inputs"] or ("after" in options and "trigger_rule" not in options):
            slots = options.get("input_slots", {})
            inputs = {
                parameter: {"task": task, "output": slots[parameter]} if parameter in slots else task
                for parameter, task in options["inputs"].items()
            }
            arguments.append(f"inputs={inputs!r}")
        if "after" in options:
            arguments.append(f"after={options['after']!r}")
        if "infer_inputs" in options:
            arguments.append(f"infer_inputs={options['infer_inputs']!r}")
        if "trigger_rule" in options:
            arguments.append(f"trigger_rule={json.dumps(options['trigger_rule'])}")
        if "retry" in options:
            arguments.append(f"retry={options['retry']!r}")
        if "loss_policy" in options:
            arguments.append(f"loss_policy={options['loss_policy']!r}")
        if "once" in options:
            arguments.append(f"once={options['once']!r}")
        if "order" in options:
            arguments.append(f"order={options['order'] or True!r}")
        if "gate" in options:
            arguments.append(f"gate={options['gate']!r}")
        if "deadline_at_ms" in options:
            arguments.append(f"deadline_at_ms={options['deadline_at_ms']}")
        if "output_codec" in options:
            arguments.append(f"output_codec={options['output_codec']!r}")
        if "named_outputs" in options:
            arguments.append(f"outputs={options['named_outputs']!r}")
        if "assets" in options:
            arguments.append(f"assets={options['assets']!r}")
        if "record_assets" in options:
            arguments.append("record_assets=True")
        if "subsettable" in options:
            arguments.append("subsettable=True")
        if "checks" in options:
            arguments.append(f"checks={options['checks']!r}")
        if "deferral" in options:
            arguments.append('deferral="checkpoint_v1"')
        if "source" in options:
            # The manifest's ``{source: NAME}`` input (see ``_plan``).
            source = options["source"]
            arguments.append(f"source={ {source['parameter']: source['name']}!r}")
        if "bind" in options:
            bind = {
                parameter: entry if "uses" in entry else entry["asset"]
                for parameter, entry in options["bind"].items()
            }
            arguments.append(f"bind={bind!r}")
        return f"task({', '.join(arguments)})" if arguments else "task"

    generated, original_lines = [], [0]
    eol = "\n"
    for number, line in enumerate(io.StringIO(original, newline=""), start=1):
        if number in by_line:
            newline = re.search(r"(?:\r\n|\r|\n)\Z", line)
            eol = newline[0] if newline else "\n"
            inserts = []
            if number == first:
                inserts.extend((f"# RustFlow YAML source {digest}", "from rflow.local import task"))
            if by_line[number] is not None:
                inserts.append("@" + decorator(by_line[number]))
            generated.extend(text + eol for text in inserts)
            original_lines.extend([number] * len(inserts))
        generated.append(line)
        original_lines.append(number)
    backed = sorted(name for name in projected if callables[name] != name)
    if backed:
        if generated and not re.search(r"(?:\r\n|\r|\n)\Z", generated[-1]):
            generated.append(eol)
            original_lines.append(original_lines[-1])
        for name in backed:
            application = decorator(projected[name])
            if application == "task":
                application = "task("
            else:
                application = application[:-1] + ")("
            generated.append(f"{name} = {application}{callables[name]})" + eol)
            # A refusal on a generated line points at the function.
            original_lines.append(selected[callables[name]].lineno)
    lowered = "".join(generated)
    structure, partitions = {}, {}
    try:
        _, tasks = _plan(
            lowered, allow_deferral=allow_deferral, declared_tasks=projected,
            assets_in=assets_in, structure_out=structure, partitions_out=partitions, ports_in=ports,
            engine=engine, bind_where={name: "YAML line {}, column {}".format(*locations[name]) for name in projected},
        )
    except ValueError as exc:
        raise _python_location(exc, original_lines) from None
    plan = {"version": 1, "source": lowered, "tasks": _task_entries(tasks)}
    if structure:
        plan["assets"] = dict(sorted(structure.items()))
    if partitions:
        plan["partitions"] = partitions
    return plan


# The exit status of a command whose stdout reader went away (a closed
# pipe): 128 plus SIGPIPE, as a shell reports a process SIGPIPE stopped.
CLOSED_OUTPUT_STATUS = 128 + 13
_stdout_closed = False


def _close_stdout():
    """After a write found stdout's reader gone: point stdout at the null
    device, so the rest of the command (and the native commands it starts)
    finish their work without output, and remember it for the exit status."""
    global _stdout_closed
    _stdout_closed = True
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(devnull, sys.stdout.fileno())
        finally:
            os.close(devnull)
    except (OSError, ValueError):
        pass


def _write_stdout(data):
    """Write and flush ``data`` (bytes) to stdout; a closed pipe does not
    stop the command (``_close_stdout``)."""
    if _stdout_closed:
        return
    try:
        sys.stdout.buffer.write(data)
        sys.stdout.flush()
    except BrokenPipeError:
        _close_stdout()


def _counted(number, noun, plural=None):
    """``number`` and ``noun``, in its plural form (``plural``, else
    ``noun`` and ``s``) unless ``number`` is 1: ``1 task``, ``2 tasks``."""
    return f"{number} {noun if number == 1 else plural or noun + 's'}"


def _positive_i64(value):
    return type(value) is int and 0 < value < 2**63


def _task_entries(tasks):
    return [{"name": name, **options} for name, options in tasks.items()]


def _has_objects(tasks):
    return any("output_codec" in entry or "named_outputs" in entry for entry in tasks)


def _has_named(tasks):
    return any("named_outputs" in entry or "input_slots" in entry for entry in tasks)


def _validate_named_graph(tasks):
    producers = [name for name, task in tasks.items() if "named_outputs" in task]
    message = "named outputs require one producer and one or two scalar consumers each selecting one exact slot"
    if not 2 <= len(tasks) <= 3 or len(producers) != 1:
        raise ValueError(message)
    producer = producers[0]
    root = tasks[producer]
    if root.keys() - {"resources"} != {"inputs", "named_outputs"} or root["inputs"]:
        raise ValueError(message)
    for consumer in tasks.keys() - {producer}:
        sink = tasks[consumer]
        if (sink.keys() - {"resources"} != {"inputs", "input_slots"} or len(sink["inputs"]) != 1
                or sink["inputs"].keys() != sink["input_slots"].keys()):
            raise ValueError(message)
        parameter, = sink["inputs"]
        if sink["inputs"][parameter] != producer or sink["input_slots"][parameter] not in root["named_outputs"]:
            raise ValueError(message)


def _reject_objects(tasks):
    if _has_objects(tasks):
        raise ValueError("output_codec requires a supported object run/resume with --artifact-root")


def _reject_subsettable(tasks):
    if any("subsettable" in entry and "record_assets" not in entry for entry in tasks):
        raise ValueError("subsettable tasks require selected materialization")


def _reject_all_done(tasks):
    rules = {entry["trigger_rule"] for entry in tasks if "trigger_rule" in entry}
    if rules:
        subject = "hooks" if rules.intersection(_HOOK_RULES) else "all_done"
        raise ValueError(
            f"{subject} execution requires unconfigured scalar run or resume "
            "on SQLite or dedicated-socket PostgreSQL (Python without asset declarations)"
        )


def _reject_extended_retry(tasks):
    # The parser omits default-valued fields; only delay_ms is present for the baseline.
    if any("retry" in entry and not _single_fixed_retry(entry["retry"]) for entry in tasks):
        raise ValueError(
            "extended retry requires unconfigured scalar SQLite or PostgreSQL run or resume, "
            "or supported SQLite object execution"
        )


def _check_once_plan(tasks, has_asset_declaration=False, *, engine=False):
    """One plan cannot admit overlapping once scopes. Off the execution engine
    (``engine``: a command it can take) a once plan is also plain."""
    tasks = list(tasks)
    declared = [scope for options in tasks
                if isinstance(options.get("once"), list) for scope in options["once"]]
    try:
        if declared:
            _once_scopes(declared)
    except ValueError:
        raise ValueError("once scopes of different tasks in one plan must not overlap") from None
    if engine:
        return
    if has_asset_declaration or any(
        not options.keys().isdisjoint((
            "deferral", "semantic_yield", "trigger_rule", "output_codec", "named_outputs",
            "input_slots", "subsettable", "loss_policy", "deadline_at_ms", "assets",
        ))
        or ("retry" in options and not _single_fixed_retry(options["retry"]))
        for options in tasks
    ):
        raise ValueError(
            "once requires an unconfigured scalar SQLite or PostgreSQL run, resume or "
            "rerun, without assets, loss_policy, deadlines, control rules, checkpoints or managed outputs"
        )


def _reject_once(tasks):
    if any("once" in entry for entry in tasks):
        raise ValueError(
            "once requires an unconfigured scalar SQLite or PostgreSQL run, resume or "
            "rerun, without assets, loss_policy, deadlines, control rules, checkpoints or managed outputs"
        )


def _reject_loss_policy(tasks):
    if any("loss_policy" in entry for entry in tasks):
        raise ValueError("loss_policy requires unconfigured scalar SQLite or scalar PostgreSQL run or resume")


def _reject_deadlines(tasks, *, reason=None):
    if any("deadline_at_ms" in entry for entry in tasks):
        raise ValueError(
            f"deadline_at_ms requires unconfigured scalar SQLite or PostgreSQL run or resume; {reason}"
            if reason else "deadline_at_ms requires unconfigured scalar SQLite or PostgreSQL run or resume"
        )


def _check_restricted_execution_tasks(
    tasks, *, extended_retry=False, scalar_postgres=False, allow_all_done=False
):
    if scalar_postgres:
        if any("deadline_at_ms" in task and "retry" in task for task in tasks):
            raise ValueError("PostgreSQL deadline_at_ms and retry cannot be declared on the same task")
    else:
        _reject_deadlines(tasks)
    if not allow_all_done:
        _reject_all_done(tasks)
    if not extended_retry:
        _reject_extended_retry(tasks)


def _subset_producer(tasks, asset):
    # The entries must come from the static parser, not an untrusted frame.
    if not _asset_key(asset):
        raise ValueError("asset must be a valid declared asset key")
    if len(tasks) != 1 or tasks[0].get("subsettable") is not True:
        raise ValueError("asset selection requires exactly one subsettable task")
    producer = tasks[0]
    if asset not in producer["assets"]:
        raise ValueError("requested asset is not declared by the subsettable task")
    return producer


def _subset_pair_producer(tasks, assets):
    # Protocol frames, unlike public arguments, must already be in canonical order.
    if (
        type(assets) is not list
        or len(assets) != 2
        or not _asset_selection(assets)
        or assets != sorted(assets)
    ):
        raise ValueError("requested_assets must be two distinct sorted asset keys")
    producer = _subset_producer(tasks, assets[0])
    if len(producer["assets"]) < 3:
        raise ValueError("requested_assets requires three or four declared assets")
    if assets[1] not in producer["assets"]:
        raise ValueError("requested asset is not declared by the subsettable task")
    return producer


def _materialization_selection(asset, assets):
    if assets is None:
        return ("requested_asset", [asset]) if asset is not None else (None, None)
    if asset is not None:
        raise ValueError("select only one of asset or assets")
    keys = _bounded_list(assets, 2)
    if keys is None or len(keys) != 2 or not _asset_selection(keys):
        raise ValueError("assets must contain exactly two distinct valid asset keys")
    return "requested_assets", sorted(keys)


def plan(source, *, yaml=None, assets=None):
    """Return the static plan for a UTF-8 source file without running it.

    The version 1 result contains only task declarations, sorted by name.
    No source imports run and no database is needed. Module-level code other
    than imports and functions is accepted, as ``run`` on the execution
    engine accepts it, and is not run. With ``yaml=PATH``, the
    bundled parser reads a YAML DAG whose ``tasks.NAME``
    callables name unadorned top-level functions in the Python source.
    With ``assets=PATH``, it also reads asset roles from that file (an
    ``assets:`` mapping, as in the YAML DAG). A plan whose tasks bind assets
    also has ``assets``: the roles of each bound asset.
    Use materialize(..., dry_run=True) to see what a selection would record.
    """
    if yaml is None:
        structure, partitions = {}, {}
        _, tasks = _plan(
            _read_source(source), allow_deferral=True,
            assets_in=_structure_inputs(_assets_file(assets)), structure_out=structure,
            open_scope_out=[], partitions_out=partitions,
        )
        entries = _task_entries(tasks)
    else:
        lowered = _yaml_execution_plan(source, yaml, allow_deferral=True, assets=assets, engine=True)
        entries, structure = lowered["tasks"], lowered.get("assets", {})
        partitions = lowered.get("partitions", {})
    _reject_subsettable(entries)
    result = {
        "version": 1,
        "tasks": sorted(entries, key=lambda entry: entry["name"]),
    }
    if structure:
        result["assets"] = dict(sorted(structure.items()))
    if partitions:
        result["partitions"] = partitions
    return result


def list_tasks(source, *, yaml=None, assets=None):
    """List task names and direct dependencies from the validated static plan.

    Tasks, input parameters and ``after`` predecessors are in lexical order,
    not execution order. Each row names the trigger rule, defaulting to
    ``all_success``. No source code is run and no store is needed. The listing
    is for discovery, not a run request or a check of worker eligibility.
    """
    report = plan(source, yaml=yaml, assets=assets)
    return {
        "version": 1,
        "tasks": [
            {
                "name": entry["name"],
                "inputs": dict(sorted(entry["inputs"].items())),
                "after": entry.get("after", []),
                "trigger_rule": entry.get("trigger_rule", "all_success"),
                **({"resources": entry["resources"]} if "resources" in entry else {}),
            }
            for entry in report["tasks"]
        ],
    }


def _db_path(db, option="--db"):
    return _absolute_path(db, f"{option} requires a nonempty SQLite path")


def _absolute_path(value, error, *, require_absolute=False):
    try:
        path = os.fspath(value)
    except TypeError:
        raise ValueError(error) from None
    if (
        type(path) is not str
        or not path
        or "\0" in path
        or (require_absolute and not os.path.isabs(path))
    ):
        raise ValueError(error)
    return os.path.join(os.getcwd(), path) if not os.path.isabs(path) else path


def _backend_args(db, postgres):
    if type(postgres) is not bool:
        raise ValueError("postgres must be True or False")
    if (db is not None) == postgres:
        raise ValueError("select exactly one of db or postgres=True")
    if postgres:
        # Only the native engine reads and validates RUSTFLOW_POSTGRES_DSN.
        return ["--postgres"]
    return ["--db", _db_path(db)]


# The module name of a plan whose file name is not one (`flow_plan` in the
# native lowering too).
_DEFAULT_MODULE = "flow_plan"


def _code_module(path):
    """The module name the execution engine imports a plan file under: its
    file name without ``.py`` when that is a usable module name."""
    stem = os.path.basename(os.fspath(path))
    stem = stem[:-3] if stem.endswith(".py") else stem
    if (
        _identifier(stem) and not keyword.iskeyword(stem) and stem != "__main__"
        and stem not in sys.stdlib_module_names and stem not in ("rflow", "rustflow")
    ):
        return stem
    return _DEFAULT_MODULE


def _execution_plan(
    source, *, yaml=None, subset_parameter=None, allow_assets=True, allow_deferral=False,
    allow_semantic_yield=False, config=None, locations_out=None, eligibility=False, assets=None,
    code=False,
):
    """The plan document. With ``eligibility``, task requirements
    and groups are accepted and sent as a top-level ``eligibility`` map.

    With ``code`` (commands the execution engine can take: run, resume,
    rerun and deployment submission), the plan names its module for the
    engine's workers, and a Python plan may have any module-level code: the
    engine imports the module. The other routes refuse a plan that uses that
    (``MODULE_CODE_UNSUPPORTED_HERE``). A configured plan is lowered source
    and keeps the plain grammar."""
    if yaml is not None:
        if eligibility:
            raise ValueError("requires and groups are not supported with --yaml")
        plan = _yaml_execution_plan(
            source, yaml, allow_deferral=allow_deferral, locations_out=locations_out,
            assets=assets, engine=code,
        )
        if code:
            plan["code"] = {"module": _code_module(source)}
        return plan
    path = source
    source = _read_source(source)
    if config is not None:
        # Host authoring only; isolated workers/verifiers load just the lowered plan.
        from .local_config import _lower

        source = _lower(config, source)
        code = False
    budgets = []
    declared = {} if eligibility else None
    structure, partitions = {}, {}
    opened = [] if code else None
    _, tasks = _plan(
        source, subset_parameter=subset_parameter, allow_assets=allow_assets,
        allow_deferral=allow_deferral, allow_semantic_yield=allow_semantic_yield,
        budgets_out=budgets, eligibility_out=declared,
        assets_in=_structure_inputs(_assets_file(assets)), structure_out=structure,
        open_scope_out=opened, partitions_out=partitions,
    )
    plan = {"version": 1, "source": source, "tasks": _task_entries(tasks)}
    if structure:
        plan["assets"] = dict(sorted(structure.items()))
    if partitions:
        plan["partitions"] = partitions
    if budgets:
        plan["budgets"] = budgets[0]
    if declared:
        plan["eligibility"] = declared
    if code:
        plan["code"] = {"module": _code_module(path)}
        if opened:
            plan["code"]["open_scope"] = True
    return plan


def _python_args():
    if not sys.executable:
        raise LocalCommandError("cannot locate the current Python interpreter")
    # Keep the venv executable path, even when it is a symlink to the base interpreter.
    return ["--python", os.path.abspath(sys.executable)]


def _execution_args(command, arguments, workers):
    return [command, *arguments, *_python_args(), "--workers", str(workers)]


def _check_linked_object_tasks(tasks, *, json_only):
    # A linked object revision keeps each task's exact classified retry
    # policy, including the bounded budget of the unconfigured object route.
    codecs = ("json",) if json_only else _BUILTIN_OBJECT_CODECS
    if any(
        entry.get("output_codec", {}).get("id", "json") not in codecs
        or entry.get("assets")
        for entry in tasks
    ):
        raise ValueError(
            "linked output_codec requires built-in JSON or trusted SQLite pickle with --artifact-root, "
            "without assets; pickle does not support body repair, and "
            "PostgreSQL linked JSON supports at most one repair task"
        )


def _pinned_codec_modules(tasks):
    return sorted({
        codec["module"]
        for task in tasks
        for codec in (task.get("output_codec", {}), *task.get("named_outputs", {}).values())
        if codec.get("id") == "custom"
    })


def _codec_origins(modules, *, snapshot=None):
    """Pin wheel-owned Python sources without imports; optionally retain the hashed bytes.

    Modules are found on this interpreter's path as its environment configures
    it, the same path the task child searches.
    """
    result = []
    for module in modules:
        sources = []
        search = None
        components = module.split(".")
        for depth in range(1, len(components) + 1):
            name = ".".join(components[:depth])
            spec = PathFinder.find_spec(name, search)
            if spec is None or not isinstance(spec.loader, SourceFileLoader):
                raise ValueError(_CODEC_ORIGIN_ERROR)
            source = Path(spec.origin).resolve(strict=True)
            if not source.is_file() or (depth < len(components) and not spec.submodule_search_locations):
                raise ValueError(_CODEC_ORIGIN_ERROR)
            sources.append(source)
            search = spec.submodule_search_locations

        top = sources[0]
        root = top.parent.parent if top.name == "__init__.py" else top.parent
        relative = [source.relative_to(root).as_posix() for source in sources]
        required = set(relative)
        owners = []
        from importlib import metadata

        for dist in metadata.distributions(path=[str(root)]):
            records = dist.files or ()
            if required.issubset(record.as_posix() for record in records):
                owners.append((dist, records))
        if len(owners) != 1:
            raise ValueError(_CODEC_ORIGIN_ERROR)
        dist, records = owners[0]
        result.append([module, _codec_wheel_pin(root, dist, records, snapshot)])
    return result


def _codec_wheel_pin(root, dist, records, snapshot):
    wheel = (dist.read_text("WHEEL") or "").splitlines()
    tags = [line for line in wheel if line.startswith("Tag: ")]
    if (
        "Root-Is-Purelib: true" not in wheel or not tags
        or any(not tag.endswith("-none-any") for tag in tags)
        or not dist.metadata["Name"] or not dist.version
    ):
        raise ValueError(_CODEC_ORIGIN_ERROR)
    sources = []
    for record in records:
        if (not record.parts or record.is_absolute() or ".." in record.parts or "__pycache__" in record.parts
                or record.parts[0].endswith(".dist-info")):
            continue
        if record.suffix in (".pyc", ".pyo", ".pth", ".so", ".pyd"):
            raise ValueError(_CODEC_ORIGIN_ERROR)
        if record.suffix == ".py":
            sources.append(record)
    if not 1 <= len(sources) <= _CODEC_SOURCE_FILES or len(sources) != len(set(sources)):
        raise ValueError(_CODEC_ORIGIN_ERROR)
    pin = sha256(b"rustflow/codec-origin/v1\0" + _encode([dist.metadata["Name"], dist.version]))
    remaining = _OBJECT_BYTES
    for record in sorted(sources):
        source = root / record
        recorded = record.hash
        if (source.resolve(strict=True) != source or not source.is_file()
                or recorded is None or recorded.mode != "sha256"):
            raise ValueError(_CODEC_ORIGIN_ERROR)
        digest = sha256()
        verified = io.BytesIO() if snapshot is not None else None
        with source.open("rb") as stream:
            while data := stream.read(min(remaining + 1, 128 * 1024)):
                remaining -= len(data)
                if remaining < 0:
                    raise ValueError(_CODEC_ORIGIN_ERROR)
                digest.update(data)
                if verified is not None:
                    verified.write(data)
        if recorded.value != urlsafe_b64encode(digest.digest()).rstrip(b"=").decode("ascii"):
            raise ValueError(_CODEC_ORIGIN_ERROR)
        pin.update(b"\0" + _encode([record.as_posix(), digest.hexdigest()]))
        if verified is not None:
            snapshot[record] = (source, verified.getvalue())
    return f"sha256:{pin.hexdigest()}"


def _probe_codec_origins(modules):
    try:
        # The same environment and path as the task child, which honours it.
        # The probe imports no codec module and reads at most the bounded
        # wheel sources, so its exit bounds the wait; a wall-clock limit
        # would refuse a valid package on a loaded host.
        result = subprocess.run(
            [_python_args()[1], "-P", "-c",
             "import json, sys; from rflow.local import _codec_origins; "
             "print(json.dumps(_codec_origins(sys.argv[1:])))", *modules],
            stdin=subprocess.DEVNULL, capture_output=True, check=True,
        )
        return _decode(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raise ValueError(_CODEC_ORIGIN_ERROR) from None


class PlanRefused(ValueError, LocalCommandError):
    """The native admission table refused this execution request.

    ``codes`` lists the diagnostic codes, and ``diagnostics`` the native
    diagnostics (``code``, ``task``, ``path``, ``message`` and ``hint``), in
    table order. The exception message has one line per diagnostic, in the
    form ``WHERE: CODE: message (task T); hint``, where ``WHERE`` is the
    task's location in the author's source or ``plan``.
    """

    def __init__(self, diagnostics, locations):
        self.diagnostics = diagnostics
        self.codes = [diagnostic["code"] for diagnostic in diagnostics]
        super().__init__("\n".join(
            _render_diagnostic(diagnostic, locations) for diagnostic in diagnostics
        ))


def _render_diagnostic(diagnostic, locations):
    where = locations.get(diagnostic.get("task")) or "plan"
    text = f"{where}: {diagnostic['code']}: {diagnostic['message']}"
    if diagnostic.get("task") is not None:
        text += f" (task {diagnostic['task']})"
    return f"{text}; {diagnostic['hint']}"


class _ExecutionRequest(tuple):
    """The (args, frame) of an execution command plus what its native plan
    check needs: authoring flags and each task's source location."""

    def __new__(cls, args, frame, flags, locations, observe=False):
        request = super().__new__(cls, (args, frame))
        request.check_flags = flags
        request.locations = locations
        request.observe_environment = observe
        return request


def _admitted(engine, request):
    """Check an execution request natively; then add the launch environment."""
    _check_plan(engine, request)
    args, frame = request
    if request.observe_environment:
        report = environment()
        if not _valid_environment(report):
            raise LocalCommandError("cannot collect a usable launch environment report")
        args = [*args, "--environment-json", _encode(report).decode("ascii")]
    return args, frame


def _python_locations(source):
    try:
        tree = ast.parse(_read_source(source))
    except (OSError, SyntaxError, ValueError):
        return {}
    locations = {
        node.name: f"Python line {min([node.lineno, *(d.lineno for d in node.decorator_list)])}"
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    # A task backed by another task's function is its own statement.
    for node in tree.body:
        if _backing_statement(node) is not None:
            locations[node.targets[0].id] = f"Python line {node.lineno}"
    return locations


_CHECK_LIMIT = 1 << 20


def _check_plan(engine, request):
    """Refuse before launch: ask the native admission table about this request."""
    diagnostics = _plan_diagnostics(engine, request)
    if diagnostics:
        raise PlanRefused(diagnostics, request.locations)


def _plan_diagnostics(engine, request):
    """The native admission table's diagnostics for one execution request."""
    args, frame = request
    try:
        result = subprocess.run(
            [engine, "plan", "check", "--json", *request.check_flags, *args],
            input=frame, capture_output=True, check=False,
        )
    except OSError:
        raise LocalCommandError("cannot launch the bundled local engine") from None
    invalid = LocalCommandError("local engine could not check the plan")
    if result.returncode not in (0, 1) or len(result.stdout) > _CHECK_LIMIT:
        raise invalid
    try:
        report = _decode(result.stdout)
    except (ValueError, RecursionError):
        raise invalid from None
    diagnostics = report.get("diagnostics") if type(report) is dict else None
    if (
        not _version_one(report) or report.keys() != {"version", "ok", "diagnostics"}
        or type(diagnostics) is not list or report["ok"] is not (result.returncode == 0)
        or report["ok"] is not (not diagnostics)
        or any(
            type(diagnostic) is not dict
            or not diagnostic.keys() <= {"code", "task", "path", "message", "hint"}
            or not all(type(diagnostic.get(key)) is str for key in ("code", "path", "message", "hint"))
            or not re.fullmatch(r"[A-Z][A-Z_0-9]{0,63}", diagnostic["code"])
            or ("task" in diagnostic and not _identifier(diagnostic["task"]))
            for diagnostic in diagnostics
        )
    ):
        raise invalid
    return diagnostics


def limits():
    """The native engine's plan, wire and request limits as a JSON object."""
    try:
        result = subprocess.run(
            [_NATIVE, "limits", "native", "--json"], capture_output=True, check=False,
        )
    except OSError:
        raise LocalCommandError("cannot launch the bundled local engine") from None
    invalid = LocalCommandError("local engine returned invalid limits")
    if result.returncode != 0 or len(result.stdout) > _CHECK_LIMIT:
        raise invalid
    try:
        report = _decode(result.stdout)
    except (ValueError, RecursionError):
        raise invalid from None
    if (
        not _version_one(report)
        or not all(type(key) is str and type(value) is int and value >= 0
                   for key, value in report.items())
        or not report.keys() >= _LIMITS.keys() | {"max_plan_tasks"}
    ):
        raise invalid
    return report


_LINKED_COMMANDS = frozenset(("rerun", "rerun-postgres", "resume-linked"))


def _execution_request(
    command,
    source,
    arguments,
    workers,
    *,
    yaml=None,
    repair_source=None,
    artifact_root=None,
    postgres=False,
    max_attempts=None,
    config=None,
    keyed_child=None,
    object_store=None,
    slots=None,
    run_id=None,
    assets=None,
    asset_yaml=None,
    code=True,
):
    # Argument values only: every feature-combination rule is a native
    # admission-table row, checked before launch (`flow-local plan check`).
    # Without ``code`` the source is read as the PreviewStore routes read it (a
    # mapped window run, which the monthly_window facet keeps there).
    # `slots` or `run_id` ask for the execution engine; `flow-local` refuses
    # them for a plan that a legacy facet keeps on the PreviewStore route.
    engine = _engine_requested(slots, run_id)
    if engine:
        engine_args = [
            "--slots", str(_engine_slots(slots, workers)),
            *_engine_run_id(run_id),
        ]
        if max_attempts is not None and (type(max_attempts) is not int or max_attempts < 1):
            raise ValueError("max_attempts must be a positive integer")
    elif command in _LINKED_COMMANDS:
        # Linked runs stay on the PreviewStore route.
        if type(workers) is not int or workers not in (1, 2):
            raise ValueError("workers must be 1 or 2")
        if max_attempts is not None and (type(max_attempts) is not int or max_attempts != 1):
            raise ValueError("max_attempts must be 1")
    elif type(workers) is not int or not 1 <= workers <= _ENGINE_SLOTS:
        raise ValueError(f"workers must be an integer from 1 to {_ENGINE_SLOTS}")
    elif max_attempts is not None and (type(max_attempts) is not int or max_attempts < 1):
        raise ValueError("max_attempts must be a positive integer")
    artifact_args = []
    for flag, path in (("--artifact-root", artifact_root), ("--object-store", object_store)):
        if path is not None:
            artifact_args.extend((flag, _absolute_path(path, f"{flag} requires a nonempty path")))
    storage = artifact_root is not None or object_store is not None
    yaml_locations = {} if yaml is not None else None
    if asset_yaml is not None:
        # An AssetWorkflow manifest (`rflow materialize --yaml`): its one
        # producer, lowered like a YAML DAG's.
        if yaml is not None or config is not None or assets is not None:
            raise ValueError("an AssetWorkflow manifest takes no DAG YAML, config or asset roles")
        _, plan = _asset_yaml_plan(source, asset_yaml)
        plan["code"] = {"module": _code_module(source)}
        yaml_locations = {}
    else:
        plan = _execution_plan(
            source, yaml=yaml, config=config, allow_deferral=True, locations_out=yaml_locations,
            assets=assets, code=code,
        )
    if keyed_child is not None:
        from ._local_keyed import declaration

        plan["keyed_child"] = declaration(plan["source"], plan["tasks"], keyed_child)
    attempt_args = ["--max-attempts", str(max_attempts)] if max_attempts is not None else []
    named = _has_named(plan["tasks"])
    # Which plans pin installed custom-codec origins is part of the frame.
    pinned = (command in ("run", "resume") and postgres and storage) or (named and not postgres)
    if pinned and (modules := _pinned_codec_modules(plan["tasks"])):
        plan["codec_origins"] = _probe_codec_origins(modules)
    if artifact_args:
        plan["artifacts"] = True
    if repair_source is not None:
        # Keep the original plan intact; native preflight checks the proposed edit.
        # Repair is a specialized route and keeps the 64 KiB source bound.
        plan["repair_source"] = _read_source(repair_source, _SOURCE_LIMIT)
    frame = _encode(plan)
    if engine:
        args = [command, *arguments, *artifact_args, *attempt_args, *_python_args(), *engine_args]
    else:
        args = _execution_args(command, [*arguments, *artifact_args, *attempt_args], workers)
    # The launch environment is observed only after the native check admits.
    observe = command == "run" and not postgres and keyed_child is None and not named
    flags = [
        *(["--yaml"] if yaml is not None or asset_yaml is not None else []),
        *(["--config"] if config is not None else []),
    ]
    if yaml is not None:
        locations = {
            name: f"YAML line {line}, column {column}"
            for name, (line, column) in yaml_locations.items()
        }
    else:
        locations = _python_locations(source)
    return _ExecutionRequest(args, frame, flags, locations, observe)


# The execution engine. `flow-local` dispatches a run or
# resume to it when the request names the engine (`--slots`, `--run`) and the
# plan has no legacy facet (`flow-local plan route --json`); every other plan
# keeps its PreviewStore route unchanged.
_ENGINE_SLOTS = 64
_ENGINE_RUN_STATES = frozenset(
    {"active", "cancelling", "blocked", "cancelled", "failed", "succeeded"}
)
_ENGINE_TASK_STATES = frozenset(
    {
        "waiting", "ready", "running", "deferred", "retry_wait", "succeeded", "failed",
        "skipped", "upstream_failed", "cancelled", "held",
    }
)
_ENGINE_CANCELLATIONS = frozenset(
    {
        "not_found", "already_accepted", "cancelled_before_dispatch", "held_for_recovery",
        "exclusion_released",
    }
)
_ENGINE_RUN_FIELDS = {
    "run", "revision", "created_at_ms", "task_count", "sealed", "cancel_requested", "context",
}


def _engine_requested(slots, run_id):
    return slots is not None or run_id is not None


def _engine_slots(slots, workers):
    value = workers if slots is None else slots
    if type(value) is not int or not 0 <= value <= _ENGINE_SLOTS:
        raise ValueError(f"slots must be an integer from 0 to {_ENGINE_SLOTS}")
    return value


def _engine_run_id(run_id, *, required=False):
    if run_id is None and not required:
        return []
    if not _native_key(run_id):
        raise ValueError("run_id must be a native key (letters, digits, '_', '-', '.', ':')")
    return ["--run", run_id]


def _check_engine_run(report):
    if (
        not _version_one(report)
        or report.get("route") != "engine"
        or not _native_key(report.get("run"))
        or not _digest(report.get("revision"))
        or type(report.get("task_count")) is not int
        or type(report.get("sealed")) is not bool
        or type(report.get("cancel_requested")) is not bool
        or type(report.get("created_at_ms")) is not int
        # Why the run started (its stored context), or null.
        or not (report.get("context") is None or type(report["context"]) is dict)
    ):
        raise ValueError


def _engine_failure(result, what):
    """The execution engine's coded refusal (``ENGINE_*``) or a generic error."""
    line = (result.stderr or b"").decode("ascii", errors="replace").strip()
    match = re.fullmatch(
        r"rflow: ((?:ENGINE_[A-Z_]{1,40}|TRUST_POLICY_FORBIDS_CODEC|ARTIFACTS_UNREACHABLE)"
        r": [ -~]{1,960})",
        line,
    )
    if match:
        return LocalCommandError(match.group(1))
    return LocalCommandError(f"local engine exited with status {result.returncode}; no usable {what}")


def _engine_reply(result):
    """Whether a run, resume, inspect or cancel command answered from the
    execution engine: its JSON reply names ``"route": "engine"``, or it
    refused with an ``ENGINE_*`` code."""
    if (getattr(result, "stderr", None) or b"").startswith((
        b"rflow: ENGINE_", b"rflow: TRUST_POLICY_FORBIDS_CODEC",
        b"rflow: ARTIFACTS_UNREACHABLE",
    )):
        return True
    try:
        reply = _decode(result.stdout or b"")
    except (ValueError, RecursionError):
        return False
    return type(reply) is dict and reply.get("route") == "engine"


def _engine_structure(assets):
    """The ``assets`` of an engine run report: per asset of the plan's
    structure its roles, the task parameters bound to it (structural
    columns) and, when declared, its physical ``dataset``."""
    if type(assets) is not dict or not assets:
        return False
    for key, entry in assets.items():
        if (
            not _structure.valid_key(key) or type(entry) is not dict
            or not {"roles", "bound"} <= entry.keys() <= {"roles", "bound", "dataset"}
            or type(entry["bound"]) is not list
        ):
            return False
        try:
            _structure.normalize_roles(key, entry["roles"])
            if "dataset" in entry:
                _structure.normalize_metadata(key, dataset=entry["dataset"])
        except (ValueError, AttributeError, TypeError):
            return False
        for row in entry["bound"]:
            if (
                type(row) is not dict
                or not {"task", "parameter", "uses_origin"} <= row.keys()
                <= {"task", "parameter", "uses_origin", "uses"}
                or not _identifier(row["task"]) or not _identifier(row["parameter"])
                or row["uses_origin"] not in ("python", "yaml", "none")
                or ("uses" in row) is (row["uses_origin"] == "none")
            ):
                return False
    return True


def _engine_instance(name):
    """An output slot, or one slice of a partitioned one (``SLOT@KEY``)."""
    if type(name) is not str:
        return False
    slot, separator, key = name.partition("@")
    return _identifier(slot) and (not separator or _partitions.valid_key(key))


def _engine_outputs(outputs):
    """Each output slot's stored metadata: codec contract, representation,
    size and digest, and the artifact store of an external value."""
    return type(outputs) is dict and all(
        _engine_instance(slot) and type(row) is dict
        and {"codec_contract", "representation", "size", "digest"} <= row.keys()
        <= {"codec_contract", "representation", "size", "digest", "store"}
        and row["representation"] in ("inline", "external")
        and ("store" in row) is (row["representation"] == "external")
        and type(row["size"]) is int and type(row["digest"]) is str
        for slot, row in outputs.items()
    )


def _engine_unavailable(records):
    """Committed inputs a ready task waits for: their bytes were found
    missing or corrupt (put them back and resume)."""
    return type(records) is list and bool(records) and all(
        type(row) is dict and row.keys() == {"commit", "slot", "fault"}
        and type(row["commit"]) is str and _identifier(row["slot"])
        and row["fault"] in ("missing", "corrupt")
        for row in records
    )


_WAITING_ON_KEYS = {
    "slots": {"slots", "held", "holders"},
    "rate": {"rate", "interval_ms", "burst", "due_ms"},
    "paused": {"until_ms", "paused_at_ms", "pause_reason", "resume"},
}


def _engine_waiting_on(found):
    """Whether ``found`` is the ``waiting_on`` of a task that waits for a
    named limit: its ``limit``, the ``reason`` and that reason's fields."""
    if type(found) is not dict or type(found.get("limit")) is not str:
        return False
    keys = _WAITING_ON_KEYS.get(found.get("reason") if type(found.get("reason")) is str else None)
    if keys is None or found.keys() != keys | {"limit", "reason"}:
        return False
    if found["reason"] == "slots":
        return type(found["holders"]) is list
    if found["reason"] == "rate":
        return type(found["rate"]) is str and type(found["due_ms"]) is int
    return found["until_ms"] is None or type(found["until_ms"]) is int


def _engine_keyed_children(report):
    """The child task names of a run report's ``keyed_children``: each
    sealed producer with its leaf and the child task of every key."""
    keyed = report.get("keyed_children", {})
    tasks = report.get("tasks")
    if type(keyed) is not dict or type(tasks) is not dict or ("keyed_children" in report and not keyed):
        raise ValueError
    names = set()
    for producer, sealed in keyed.items():
        if (
            producer not in tasks
            or type(sealed) is not dict
            or sealed.keys() != {"template", "sealed_at_ms", "children"}
            or not _identifier(sealed["template"])
            or type(sealed["sealed_at_ms"]) is not int
            or type(sealed["children"]) is not dict
        ):
            raise ValueError
        for key, child in sealed["children"].items():
            leaf, _, digest = child.partition(":") if type(child) is str else ("", "", "")
            if (
                type(key) is not str or not key
                or leaf != sealed["template"]
                or _KEYED_CHILD_TASK.fullmatch(digest) is None
                or child not in tasks or child in names
            ):
                raise ValueError
            names.add(child)
    return names


def _engine_report(result, *, running):
    if result.returncode not in ((0, 1) if running else (0,)):
        raise _engine_failure(result, "report")
    try:
        report = _decode(result.stdout)
        _check_engine_run(report)
        children = _engine_keyed_children(report)
        if (
            report.keys() - {"assets", "keyed_children"}
            != {"version", "route", "state", "counts", "tasks", *_ENGINE_RUN_FIELDS}
            or ("assets" in report and not _engine_structure(report["assets"]))
            or report["state"] not in _ENGINE_RUN_STATES
            or type(report["tasks"]) is not dict
            or len(report["tasks"]) != report["task_count"]
            or type(report["counts"]) is not dict
            or not report["counts"].keys() <= _ENGINE_TASK_STATES
            or sum(report["counts"].values()) != report["task_count"]
        ):
            raise ValueError
        for name, task in report["tasks"].items():
            if (
                not (_identifier(name) or name in children)
                or type(task) is not dict
                or task.get("state") not in _ENGINE_TASK_STATES
                or not {"state", "attempts", "retries_used", "trigger_rule"} <= task.keys() <= {
                    "state", "attempts", "retries_used", "trigger_rule", "failure",
                    "failure_class", "failure_message", "cancel_requested", "value",
                    "eligible_at_ms", "outputs", "input_unavailable", "materializations",
                    "waiting_on", "throttles_used", "throttled", "limits",
                }
                or ("outputs" in task) is not (task["state"] == "succeeded")
                or ("materializations" in task and (
                    "outputs" not in task or type(task["materializations"]) is not dict
                ))
                or ("input_unavailable" in task and not (
                    task["state"] == "ready" and _engine_unavailable(task["input_unavailable"])
                ))
                or ("waiting_on" in task and not (
                    task["state"] in ("ready", "retry_wait")
                    and _engine_waiting_on(task["waiting_on"])
                ))
                or ("value" in task and "outputs" not in task)
                or ("outputs" in task and not _engine_outputs(task["outputs"]))
                or ("eligible_at_ms" in task) is not (task["state"] == "retry_wait")
                or ("eligible_at_ms" in task and type(task["eligible_at_ms"]) is not int)
                or ("failure_message" in task and type(task["failure_message"]) is not str)
                or ("limits" in task and not (
                    type(task["limits"]) is dict and task["limits"]
                    and all(
                        type(limit) is str and type(spent) is dict
                        and spent.keys() == {"units", "waited_ms"}
                        and type(spent["units"]) is int and spent["units"] >= 1
                        and type(spent["waited_ms"]) is int and spent["waited_ms"] >= 0
                        for limit, spent in task["limits"].items()
                    )
                ))
                or ("throttles_used" in task) is not ("throttled" in task)
                or ("throttled" in task and not (
                    type(task["throttles_used"]) is int and task["throttles_used"] >= 1
                    and type(task["throttled"]) is dict
                    and task["throttled"].keys() == {
                        "attempt", "at_ms", "retry_after_ms", "wake_at_ms",
                    }
                    and all(
                        type(task["throttled"][name]) is int
                        or (name == "retry_after_ms" and task["throttled"][name] is None)
                        for name in task["throttled"]
                    )
                ))
            ):
                raise ValueError
    except (ValueError, RecursionError, TypeError):
        raise LocalCommandError("local engine returned an invalid run report") from None
    if result.returncode == 1:
        raise LocalRunIncomplete(report)
    return report


def submit(source, db=None, *, postgres=False, run_id=None, yaml=None, assets=None,
           new_run=False):
    """Submit a scalar DAG to the execution engine without executing it.

    The plan must use only features the execution engine runs; otherwise
    PlanRefused or LocalCommandError names the features that it does not run
    yet. Many runs share one deployment: ``run_id`` names the run (the
    same name and plan replay the submission). Without it, as with ``run``,
    the one unfinished run of this plan revision is reported unchanged, or
    a new run is admitted when there is none; ``new_run=True`` always
    admits a new run. Return the run report with every task's state.
    """
    return _engine_report(
        _native(_run_request(source, db, 1, postgres=postgres, yaml=yaml, slots=0, run_id=run_id,
                             assets=assets, new_run=new_run),
                capture=True, diagnostic=True),
        running=False,
    )


def _engine_read(args):
    return _native((args, None), capture=True, diagnostic=True)


# `runs list` states: an inspect report's, and a run retention is removing.
_LISTED_RUN_STATES = _ENGINE_RUN_STATES | {"expiring"}


@contextlib.contextmanager
def _deployment_args(db, postgres, target, project):
    """The native backend arguments of ``db``, ``postgres=True`` or project
    target ``target`` (found from ``project``, default the current
    directory), for the length of the block."""
    if target is None:
        if project is not None:
            raise ValueError("project requires target")
        yield _backend_args(db, postgres)
        return
    if type(postgres) is not bool:
        raise ValueError("postgres must be True or False")
    if db is not None or postgres:
        raise ValueError("select exactly one of db, postgres=True and target")
    if not _native_key(target):
        raise ValueError("target must be a target name of the project")
    from . import _local_deployment

    with _local_deployment.target_backend(target, project) as backend:
        yield backend


def runs(db=None, *, postgres=False, after=None, limit=None, flow=None, state=None,
         newest=False, target=None, project=None):
    """List the execution engine's runs in one deployment, one page at a time.

    Return ``{"version": 1, "route": "engine", "runs": [...], "next": KEY}``;
    pass ``after=next`` for the following page (``limit`` up to 256). The
    order is by run key; ``newest=True`` lists newest first, by creation time
    (``created_at_ms``, then key), and its pages stay stable while runs are
    created or removed. Each run names the registered ``flow`` it was
    submitted as, or ``None``, and its ``state`` (``active``, ``cancelling``,
    ``blocked``, ``cancelled``, ``failed``, ``succeeded``, or ``expiring``
    while retention removes it); ``flow=NAME`` lists only the runs of that
    flow and ``state=STATE`` only the runs in that state. Name the
    deployment with ``db``, ``postgres=True`` or ``target`` (a target of the
    project found from ``project``, default the current directory).
    """
    args = ["runs", "list"]
    if flow is not None:
        if not _native_key(flow):
            raise ValueError("flow must be a registered flow name")
        args.extend(("--flow", flow))
    if state is not None:
        if state not in _LISTED_RUN_STATES:
            raise ValueError("state must be one of " + ", ".join(sorted(_LISTED_RUN_STATES)))
        args.extend(("--state", state))
    if type(newest) is not bool:
        raise ValueError("newest must be True or False")
    if newest:
        args.append("--newest")
    if after is not None:
        if not _native_key(after):
            raise ValueError("after must be a run key from a previous page")
        args.extend(("--after", after))
    if limit is not None:
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("limit must be an integer from 1 to 256")
        args.extend(("--limit", str(limit)))
    with _deployment_args(db, postgres, target, project) as backend:
        result = _engine_read([*args, *backend])
    if result.returncode != 0:
        raise _engine_failure(result, "run list")
    try:
        report = _decode(result.stdout)
        if (
            not _version_one(report)
            or report.keys() != {"version", "route", "runs", "next"}
            or report["route"] != "engine"
            or type(report["runs"]) is not list
            or (report["next"] is not None and not _native_key(report["next"]))
        ):
            raise ValueError
        for row in report["runs"]:
            if type(row) is not dict or row.keys() != _ENGINE_RUN_FIELDS | {"flow", "state"}:
                raise ValueError
            listed = dict(row)
            name = listed.pop("flow")
            listed_state = listed.pop("state")
            if not (name is None or _native_key(name)) or flow not in (None, name):
                raise ValueError
            if listed_state not in _LISTED_RUN_STATES or state not in (None, listed_state):
                raise ValueError
            _check_engine_run({"version": 1, "route": "engine", **listed})
    except (ValueError, RecursionError):
        raise LocalCommandError("local engine returned an invalid run list") from None
    return report


def _stream_name(name):
    """A plausible stream name; the engine checks the rest."""
    if type(name) is not str or not _valid_audit_text(name, 128) or name.startswith("-"):
        raise ValueError("stream must be a stream name as rflow streams list prints it")
    return name


def _stream_position(position, what):
    if type(position) is not str or not _valid_audit_text(position, 128) or position.startswith("-"):
        raise ValueError(
            f"{what} must be a stream position (a unit key, or a date YYYY-MM-DD or "
            "UTC instant YYYY-MM-DDTHH:MM:SSZ for an interval stream)"
        )
    return position


def _streams_command(args, target, project, what):
    """``rflow streams ...`` on target ``target``: its decoded version-1 reply,
    or LocalCommandError carrying the native refusal (``CODE: message``)."""
    if target is None:
        raise ValueError("target must name a target of the project")
    with _deployment_args(None, False, target, project) as backend:
        result = _engine_read([*args, *backend])
    if result.returncode != 0:
        line = (result.stderr or b"").decode("utf-8", errors="replace").strip()
        match = re.fullmatch(r"rflow: ([A-Z][A-Z0-9_]{0,63}: .{1,2048})", line)
        if match:
            raise LocalCommandError(match.group(1))
        raise LocalCommandError(f"rflow {' '.join(args[:2])} exited with status "
                                f"{result.returncode}; no usable {what}")
    try:
        report = _decode(result.stdout)
        if not _version_one(report) or type(report.get("deployment")) is not dict:
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(f"local engine returned an invalid {what}") from None
    return report


def streams(target, *, project=None, waiting=False, after=None, limit=None):
    """The ordered streams of target ``target``'s deployment, by name.

    Return ``{"version": 1, "deployment": ..., "streams": [...], "next_after":
    NAME}``. Each stream has its ``start`` boundary (``None`` until an
    operator or the project sets one), its ``latest`` unit with facts, and
    how many tasks occupy its units and are not finished (``live``) or can
    be claimed now (``ready``). ``waiting=True`` lists only streams with a
    live occupant; pass ``after=next_after`` for the next page.
    """
    args = ["streams", "list"]
    if type(waiting) is not bool:
        raise ValueError("waiting must be True or False")
    if waiting:
        args.append("--waiting")
    if after is not None:
        args.extend(("--after", _stream_name(after)))
    if limit is not None:
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("limit must be an integer from 1 to 256")
        args.extend(("--limit", str(limit)))
    report = _streams_command(args, target, project, "stream list")
    if type(report.get("streams")) is not list:
        raise LocalCommandError("local engine returned an invalid stream list")
    return report


def stream(name, target, *, project=None, after=None, to=None, limit=None):
    """One ordered stream of target ``target``'s deployment.

    Return its ``stream`` row, a page of ``units`` in position order (after
    ``after``, through ``to``; ``limit`` up to 256, default 20) with their
    facts, evidence and live ``occupants`` (each with the order ``gate`` a
    claim would evaluate and, when it waits, the ``next`` step), every
    operator ``marks`` entry, and ``next_after`` for the next page.
    """
    args = ["streams", "show", _stream_name(name)]
    if after is not None:
        args.extend(("--after", _stream_position(after, "after")))
    if to is not None:
        args.extend(("--to", _stream_position(to, "to")))
    if limit is not None:
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("limit must be an integer from 1 to 256")
        args.extend(("--limit", str(limit)))
    report = _streams_command(args, target, project, "stream")
    if type(report.get("units")) is not list or type(report.get("marks")) is not list:
        raise LocalCommandError("local engine returned an invalid stream")
    return report


def _mark(args, actor, reason, target, project):
    if not _valid_audit_text(actor, 256) or any(c.isspace() for c in actor):
        raise ValueError("actor must be a name without spaces or control characters")
    if not _valid_audit_text(reason, 2048) or not reason.strip():
        raise ValueError("reason must be one line of text")
    report = _streams_command(
        [*args, "--actor", actor, "--reason", reason], target, project, "mark"
    )
    if type(report.get("mark")) is not dict or type(report.get("replayed")) is not bool:
        raise LocalCommandError("local engine returned an invalid mark")
    return report


def _valid_audit_text(value, limit):
    return (
        type(value) is str and 0 < len(value.encode()) <= limit
        and not any(ord(c) < 32 or ord(c) == 127 for c in value)
    )


def set_stream_start(name, at, *, actor, reason, target, project=None):
    """Set stream ``name``'s start boundary to position ``at`` (a unit key, or
    a date or UTC instant for an interval stream): the first unit that needs no
    predecessor. It creates the stream when nothing has yet. Repeating the
    start in effect replays it; repeating a superseded one is refused
    (``ORDER_MARK_SUPERSEDED``). Return the recorded ``mark``, ``replayed``
    and the ``stream`` row. Needs a login that may write.
    """
    return _mark(
        ["streams", "start", _stream_name(name), "--at", _stream_position(at, "at")],
        actor, reason, target, project,
    )


def pass_unit(name, position, *, actor, reason, target, project=None):
    """Mark unit ``position`` of stream ``name`` passed: it satisfies every
    successor's requirement, whatever its runs did, and keeps its evidence.
    A unit nobody requested is created. Write scopes, once admissions and
    holds still apply to the successors. Once per unit: the identical pass
    replays, any other is refused (``ORDER_UNIT_PASSED``).
    """
    return _mark(
        ["streams", "pass", _stream_name(name), _stream_position(position, "position")],
        actor, reason, target, project,
    )


def decisions(run_id, target, *, task=None, project=None):
    """Guard 9's record of run ``run_id`` on target ``target``: for each
    ordered or gated task (only ``task`` when given), ``order``, the stream
    units it occupies with their facts, and ``gate_decisions``, the retained
    decisions (``admitted``, ``failed`` or ``skipped``, each with the gate
    tree it was decided on), as ``rflow inspect --run-id RUN --attempts``
    reads them. A task that still waits has no decision yet; ``stream``
    shows why it waits.
    """
    if not _native_key(run_id):
        raise ValueError("run_id must be a run key")
    if task is not None and not _task_name(task):
        raise ValueError("task must be an ASCII identifier up to 64 characters")
    if target is None:
        raise ValueError("target must name a target of the project")
    with _deployment_args(None, False, target, project) as backend:
        result = _engine_read(["__engine_read", "inspect", "--run", run_id, *backend])
    if result.returncode != 0:
        raise _engine_failure(result, "run read")
    try:
        report = _decode(result.stdout)
        if report.get("schema") != "rustflow.engine-inspect/1":
            raise ValueError
        found = {
            row["task"]: {"order": row["order"], "gate_decisions": row["gate_decisions"]}
            for row in report["invocations"]
            if (row["order"] or row["gate_decisions"]) and task in (None, row["task"])
        }
        if not all(type(v["order"]) is list and type(v["gate_decisions"]) is list
                   for v in found.values()):
            raise ValueError
    except (ValueError, KeyError, TypeError, RecursionError):
        raise LocalCommandError("local engine returned an invalid run read") from None
    return found


def inspect_run(run_id, db=None, *, postgres=False, target=None, project=None):
    """Read one execution-engine run: its state, counts and every task.

    Name the deployment with ``db``, ``postgres=True`` or ``target`` (a target
    of the project found from ``project``, default the current directory).
    """
    args = ["inspect", *_engine_run_id(run_id, required=True)]
    with _deployment_args(db, postgres, target, project) as backend:
        result = _engine_read([*args, *backend])
    return _engine_report(result, running=False)


def explain_run(run_id, task, db=None, *, postgres=False, worker=None, target=None,
                project=None):
    """Why one task of an execution-engine run is or is not running.

    Return the claim guards' own verdicts in guard order and the decisive one,
    and for a task with partitions each port's slices at the run's pins
    (``partitions``, ``None`` otherwise). Without ``worker`` (a registered
    worker incarnation) the guards of a worker (1, 5 and 6) are not
    evaluated, so the decisive guard is what holds the task for every
    worker, and ``None`` for a task any worker may run. A gated or ordered task adds
    ``gate``, guard 9's evaluated gate tree; a run held by its flow's
    active-run limit while another run of the flow waits on an order or a gate
    adds ``hazard`` (``code`` and ``message``); a task waiting for a named
    limit adds ``waiting_on``: the ``limit`` and the ``reason``. ``slots``
    adds its ``slots`` and the ``holders``, each ``run``, ``task``, ``epoch``
    and ``state``, with the ``recover`` command of a slot a recovery hold
    retains; ``rate`` adds the ``rate``, ``interval_ms``, ``burst`` and
    ``due_ms``, the time the next unit is admitted; ``paused`` adds
    ``until_ms`` (``None`` until resumed), ``paused_at_ms``, ``pause_reason``
    and the ``resume`` command. Name the deployment with
    ``db``, ``postgres=True`` or ``target`` (a target of the project found from
    ``project``, default the current directory).
    """
    if not _task_name(task):
        raise ValueError("task must be an ASCII identifier up to 64 characters")
    args = ["explain", *_engine_run_id(run_id, required=True), "--task", task]
    if worker is not None:
        if not _native_key(worker):
            raise ValueError("worker must be a native worker incarnation")
        args.extend(("--worker", worker))
    with _deployment_args(db, postgres, target, project) as backend:
        result = _engine_read([*args, *backend])
    if result.returncode != 0:
        raise _engine_failure(result, "explanation")
    try:
        report = _decode(result.stdout)
        if (
            not _version_one(report)
            or report.keys() - {"gate", "hazard", "waiting_on"} != {
                "version", "route", "run", "revision", "task", "state", "trigger_rule",
                "predecessors", "guards", "decisive", "partitions",
            }
            or report["run"] != run_id or report["task"] != task
            or report["state"] not in _ENGINE_TASK_STATES
            or type(report["guards"]) is not list
            or not (
                report["partitions"] is None
                or (
                    type(report["partitions"]) is dict
                    and report["partitions"].keys() == {"outputs", "inputs"}
                    and all(
                        type(ports) is list for ports in report["partitions"].values()
                    )
                )
            )
            or type(report.get("gate", {})) is not dict
            or ("hazard" in report and (
                type(report["hazard"]) is not dict
                or report["hazard"].keys() != {"code", "message"}
                or not all(type(v) is str for v in report["hazard"].values())))
            or ("waiting_on" in report and not _engine_waiting_on(report["waiting_on"]))
        ):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError("local engine returned an invalid explanation") from None
    return report


def _engine_cancel(run_id, task, db, postgres, target=None, project=None):
    args = ["cancel", *_engine_run_id(run_id, required=True)]
    if task is not None:
        if not _task_name(task):
            raise ValueError("task must be an ASCII identifier up to 64 characters")
        args.append(task)
    with _deployment_args(db, postgres, target, project) as backend:
        result = _engine_read([*args, *backend])
    return _engine_cancel_reply(result, run_id)


def _engine_cancel_reply(result, run_id):
    if result.returncode not in (0, 1):
        raise _engine_failure(result, "cancellation acknowledgement")
    try:
        reply = _decode(result.stdout)
        if (
            not _version_one(reply) or reply.get("route") != "engine"
            or not _native_key(reply.get("run"))
            or (run_id is not None and reply.get("run") != run_id)
            or reply.get("found") is not (result.returncode == 0)
            or (reply["found"] and (
                reply.get("outcome") not in (
                    _ENGINE_CANCELLATIONS
                    | {"cancelled", "unresolved", "partially_completed", "already_completed"}
                )
            ))
        ):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(
            "local engine returned an invalid cancellation acknowledgement"
        ) from None
    return reply


def _run_request(
    source,
    db,
    workers,
    *,
    postgres=False,
    command="run",
    yaml=None,
    artifact_root=None,
    max_attempts=None,
    config=None,
    expected_incarnation=None,
    keyed_child=None,
    object_store=None,
    slots=None,
    run_id=None,
    assets=None,
    trust_codecs=False,
    new_run=False,
    partition=(),
    partitions=(),
    select_assets=(),
    dry_run=False,
    asset_yaml=None,
    code=True,
):
    if type(trust_codecs) is not bool:
        raise ValueError("trust_codecs must be True or False")
    if type(new_run) is not bool:
        raise ValueError("new_run must be True or False")
    if new_run and (command != "run" or run_id is not None):
        raise ValueError("new_run applies to run without run_id")
    if expected_incarnation is not None and not _native_key(expected_incarnation):
        raise ValueError("expected_incarnation must be a native deployment incarnation ID")
    args, frame = request = _execution_request(
        command,
        source,
        _backend_args(db, postgres),
        workers,
        yaml=yaml,
        artifact_root=artifact_root,
        max_attempts=max_attempts,
        config=config,
        keyed_child=keyed_child,
        postgres=postgres,
        object_store=object_store,
        slots=slots,
        run_id=run_id,
        assets=assets,
        asset_yaml=asset_yaml,
        code=code,
    )
    if expected_incarnation is not None:
        args.extend(("--expect-incarnation", expected_incarnation))
    if trust_codecs:
        args.append("--trust-codecs")
    if new_run:
        args.append("--new-run")
    # The partitions the run covers: the native engine run
    # resolves them against the plan's partitioned assets.
    for key in partition:
        args.extend(("--partition", key))
    for span in partitions:
        args.extend(("--partitions", span))
    # A fresh run restricted to the producers of these assets (the run
    # context's `select`; `rflow materialize --asset` sends the same).
    for asset in select_assets:
        args.extend(("--asset", asset))
    if dry_run:
        args.append("--dry-run")
    return request


def _partition_selection(partitions):
    """``(keys, spans)`` of ``run(partitions=...)``: keys for
    ``--partition``, ranges and ``all`` for ``--partitions``."""
    if partitions is None:
        return (), ()
    items = [partitions] if type(partitions) is str else partitions
    if isinstance(items, (bytes, bytearray)) or not isinstance(items, (list, tuple)) or not items:
        raise ValueError(
            "partitions is a partition key, a FIRST..LAST range, \"all\", or a list of them"
        )
    keys, spans = [], []
    for item in items:
        if type(item) is not str or not item or len(item) > 512 or "\n" in item:
            raise ValueError("each partition is a nonempty key or FIRST..LAST range")
        value = item.partition("=")[2] if "=" in item else item
        (spans if ".." in value or value == "all" else keys).append(item)
    return tuple(keys), tuple(spans)


def _resume_linked_request(
    source, db, workers, *, postgres=False, yaml=None, repair_source=None, artifact_root=None,
    max_attempts=None,
):
    return _execution_request(
        "resume-linked",
        source,
        _backend_args(db, postgres),
        workers,
        yaml=yaml,
        repair_source=repair_source,
        artifact_root=artifact_root,
        postgres=postgres,
        max_attempts=max_attempts,
    )


def _task_selection(names):
    return (
        0 < len(names) <= _TASK_LIMIT
        and all(_identifier(name) for name in names)
        and len(set(names)) == len(names)
    )


def _asset_selection(keys):
    return (
        len(keys) <= _ASSET_LIMIT
        and all(_asset_key(key) for key in keys)
        and len(set(keys)) == len(keys)
    )


def _bounded_list(values, limit):
    if values is None:
        return []
    if not isinstance(values, (str, bytes, bytearray)):
        try:
            return list(islice(values, limit + 1))
        except TypeError:
            pass
    return None


def _rerun_request(
    source,
    from_db,
    tasks,
    db,
    *,
    yaml=None,
    assets=None,
    postgres=False,
    target_database=None,
    dry_run,
    workers,
    include_downstream,
    include_upstream,
    repair_source=None,
    repair_task=None,
    repair_tasks=None,
    artifact_root=None,
    max_attempts=None,
):
    if type(postgres) is not bool:
        raise ValueError("postgres must be True or False")
    if type(include_downstream) is not bool:
        raise ValueError("include_downstream must be True or False")
    if type(include_upstream) is not bool:
        raise ValueError("include_upstream must be True or False")
    if postgres:
        if from_db is not None or db is not None:
            raise ValueError("from_db and db are supported only with SQLite")
        if type(dry_run) is not bool or (target_database is not None) == dry_run:
            raise ValueError("select exactly one of target_database or dry_run=True")
        if target_database is not None and (
            type(target_database) is not str
            or _POSTGRES_DATABASE.fullmatch(target_database) is None
        ):
            raise ValueError(
                "target_database must be a plain ASCII identifier up to 63 characters"
            )
    else:
        if target_database is not None:
            raise ValueError("target_database requires postgres=True")
        if type(dry_run) is not bool or (db is not None) == dry_run:
            raise ValueError("select exactly one of db or dry_run=True")
    if repair_task is not None and repair_tasks is not None:
        raise ValueError("repair_task and repair_tasks are mutually exclusive")
    has_repair_tasks = repair_task is not None or repair_tasks is not None
    if (repair_source is not None) != has_repair_tasks:
        raise ValueError(
            "repair_source and either repair_task or repair_tasks must be supplied together"
        )
    names = _bounded_list(tasks, _TASK_LIMIT)
    if names is None or (names and not _task_selection(names)):
        raise ValueError(
            "tasks must be an iterable of up to 64 distinct ASCII task names"
        )
    keys = _bounded_list(assets, _ASSET_LIMIT)
    if keys is None or not _asset_selection(keys):
        raise ValueError("assets must be an iterable of up to 64 distinct asset keys")
    if yaml is not None and keys:
        raise ValueError("YAML rerun supports task selection only, not asset seeds")
    if not names and not keys:
        raise ValueError(
            "rerun requires at least one task or asset seed (--task or --asset)"
        )
    if max_attempts is not None and dry_run:
        raise ValueError("max_attempts requires execution of a linked object plan")
    repairs = []
    if repair_task is not None:
        if not _identifier(repair_task) or repair_task not in names:
            raise ValueError("repair_task must be an explicitly selected task")
        repairs = [repair_task]
    elif repair_tasks is not None:
        repairs = _bounded_list(repair_tasks, _TASK_LIMIT)
        if repairs is None or not _task_selection(repairs):
            raise ValueError("repair_tasks must contain 1 to 64 distinct ASCII task names")
        if not set(repairs).issubset(names):
            raise ValueError("repair_tasks must all be explicitly selected tasks")
    arguments = [] if postgres else ["--from-db", _db_path(from_db, "--from-db")]
    for name in names:
        arguments.extend(("--task", name))
    for key in keys:
        arguments.extend(("--asset", key))
    if include_downstream:
        arguments.append("--include-downstream")
    if include_upstream:
        arguments.append("--include-upstream")
    for name in repairs:
        arguments.extend(("--repair-task", name))
    if dry_run:
        arguments.append("--dry-run")
    elif postgres:
        # Only native code reads the DSN and derives the target connection.
        arguments.extend(("--target-database", target_database))
    else:
        arguments.extend(("--db", _db_path(db)))
    return _execution_request(
        "rerun-postgres" if postgres else "rerun",
        source,
        arguments,
        workers,
        yaml=yaml,
        repair_source=repair_source,
        artifact_root=artifact_root,
        postgres=postgres,
        max_attempts=max_attempts,
    )


# `backend`: the native backend arguments already resolved (a project
# target's profile), instead of ``db`` or ``postgres``.
def _inspect_request(db, *, postgres=False, backend=None):
    return ["inspect", *(backend or _backend_args(db, postgres))], None


def _inspect_attempts_request(db, *, postgres=False, backend=None):
    return ["inspect-attempts", *(backend or _backend_args(db, postgres))], None


def _cancel_request(task, db, *, postgres=False, backend=None):
    if not _task_name(task):
        raise ValueError("task must be an ASCII identifier up to 64 characters")
    return ["cancel", task, *(backend or _backend_args(db, postgres))], None


def _cancel_run_request(db, *, postgres=False, backend=None):
    return ["cancel-run", *(backend or _backend_args(db, postgres))], None


def _check_run_cancellation(value):
    """Validate a run-wide cancellation section; return it or raise ValueError.

    ``cancelled`` is accepted only when every task was cancelled before
    dispatch, so a winning completion or held dispatch is never reported as
    a completed cancellation.
    """
    if (
        type(value) is not dict
        or value.keys() != {"scope", "outcome", "tasks"}
        or value["scope"] != "run"
        or value["outcome"] not in _RUN_CANCEL_OUTCOMES
        or type(value["tasks"]) is not dict
        or not value["tasks"]
        or len(value["tasks"]) > _TASK_LIMIT
        or any(
            not _identifier(name) or outcome not in _RUN_CANCEL_DISPOSITIONS
            for name, outcome in value["tasks"].items()
        )
    ):
        raise ValueError
    outcomes = set(value["tasks"].values())
    if outcomes & {"held", "exclusion_released"}:
        expected = "unresolved"
    elif outcomes == {"cancelled_before_dispatch"}:
        expected = "cancelled"
    elif outcomes == {"already_accepted"}:
        expected = "already_completed"
    else:
        expected = "partially_completed"
    if value["outcome"] != expected:
        raise ValueError
    return value


def _restore_artifact_request(task, file, db, *, postgres=False, artifact_root=None, slot=None,
                              object_store=None, run_id=None):
    if not _task_name(task):
        raise ValueError("task must be an ASCII identifier up to 64 characters")
    if slot is not None and (not _identifier(slot) or slot == "result"):
        raise ValueError("slot must be an ASCII named output identifier other than 'result'")
    if run_id is not None and not _native_key(run_id):
        raise ValueError("run_id must be a native run key")
    file = _absolute_path(file, "FILE requires a nonempty path")
    stores = []
    if artifact_root is not None:
        stores.extend(("--artifact-root",
                       _absolute_path(artifact_root, "--artifact-root requires a nonempty path")))
    if object_store is not None:
        stores.extend(("--object-store",
                       _absolute_path(object_store, "--object-store requires a nonempty path")))
    return [
        "artifact-restore",
        task,
        file,
        *_backend_args(db, postgres),
        *stores,
        *(("--slot", slot) if slot is not None else ()),
        *(("--run", run_id) if run_id is not None else ()),
    ], None


def _native(request, *, capture, diagnostic=False, _engine=None):
    if isinstance(request, _ExecutionRequest):
        request = _admitted(_NATIVE if _engine is None else _engine, request)
    args, frame = request
    stderr = subprocess.PIPE if diagnostic else subprocess.DEVNULL if capture else None
    if frame is not None and args[:1] in (["run"], ["resume"]):
        return _watched([_NATIVE if _engine is None else _engine, *args, "--control-stdin"],
                        frame, stdout=subprocess.PIPE if capture else None, stderr=stderr)
    try:
        return subprocess.run(
            [_NATIVE if _engine is None else _engine, *args],
            input=frame,
            stdin=subprocess.DEVNULL if frame is None else None,
            stdout=subprocess.PIPE if capture else None,
            stderr=stderr,
            check=False,
        )
    except OSError:
        raise LocalCommandError("cannot launch the bundled local engine") from None


def _watched(command, frame, *, stdout, stderr):
    """Run the engine's ``run`` or ``resume`` with the plan frame as the first
    line of its standard input, and hold that pipe open while this process
    lives. When this process ends first, killed or not, the pipe ends and the
    engine stops its worker loop: it does not go on with the run unobserved."""
    read, write = os.pipe()
    try:
        child = subprocess.Popen(command, stdin=read, stdout=stdout, stderr=stderr)
    except OSError:
        os.close(write)
        raise LocalCommandError("cannot launch the bundled local engine") from None
    finally:
        os.close(read)

    def feed():
        try:
            with open(write, "wb", closefd=False) as pipe:
                pipe.write(frame)
                pipe.write(b"\n")
        except OSError:
            pass  # the engine exited without reading it

    feeder = threading.Thread(target=feed, daemon=True)
    feeder.start()
    try:
        out, err = child.communicate()
    except BaseException:
        child.kill()
        child.wait()
        raise
    finally:
        feeder.join()
        os.close(write)
    return subprocess.CompletedProcess(command, child.returncode, out, err)


def _native_key(value):
    return type(value) is str and _NATIVE_KEY.fullmatch(value) is not None


def _digest(value):
    return type(value) is str and _DIGEST.fullmatch(value) is not None


def _check_repair(repair, selected):
    if type(repair) is not dict or not _digest(repair.get("source_digest")):
        raise ValueError
    if repair.keys() == {"task", "source_digest"}:
        name = repair["task"]
        if not _identifier(name) or name not in selected:
            raise ValueError
    elif repair.keys() == {"tasks", "source_digest"}:
        names = repair["tasks"]
        if (
            type(names) is not list
            or len(names) < 2
            or not _task_selection(names)
            or names != sorted(names)
            or not set(names) <= selected
        ):
            raise ValueError
    else:
        raise ValueError


def _check_asset_selection(selection, selected):
    if type(selection) is not dict or selection.keys() != {"requested", "affected"}:
        raise ValueError
    requested = selection["requested"]
    affected = selection["affected"]
    if (
        type(requested) is not list
        or not _asset_selection(requested)
        or requested != sorted(requested)
        or type(affected) is not dict
        or not affected
        or not _asset_selection(affected)
        or not set(requested) <= affected.keys()
        or not all(_identifier(name) and name in selected for name in affected.values())
        or any(
            count > _ASSETS_PER_TASK_LIMIT
            for count in Counter(affected.values()).values()
        )
    ):
        raise ValueError


def _check_rerun(lineage, *, allow_recomputed, allow_objects, json_only):
    required_fields = {
        "parent",
        "parent_revision",
        "revision",
        "selected",
        "reused",
    }
    allowed_fields = required_fields | {"repair", "asset_selection"}
    if allow_recomputed:
        allowed_fields.add("recomputed")
    if allow_objects:
        allowed_fields.update(("objects", "retained_objects", "named_input"))
    if type(lineage) is not dict or not (
        required_fields <= lineage.keys() <= allowed_fields
    ):
        raise ValueError
    parent = lineage["parent"]
    if (
        type(parent) is not dict
        or parent.keys() != {"namespace", "incarnation"}
        or not all(_native_key(value) for value in parent.values())
        or not _digest(lineage["parent_revision"])
        or not _digest(lineage["revision"])
        or lineage["parent_revision"] == lineage["revision"]
    ):
        raise ValueError
    selected = lineage["selected"]
    if type(selected) is not list or not _task_selection(selected):
        raise ValueError
    selected = set(selected)
    codecs = {}
    if "objects" in lineage:
        objects = lineage["objects"]
        if (
            type(objects) is not dict or objects.keys() != {"outputs"}
            or type(objects["outputs"]) is not dict or not _task_selection(objects["outputs"])
            or "asset_selection" in lineage
        ):
            raise ValueError
        codecs = {
            name: _codec_descriptor(codec, normalized=True)
            for name, codec in objects["outputs"].items()
        }
        allowed = ("json",) if json_only or "repair" in lineage else _BUILTIN_OBJECT_CODECS
        if any(codec["id"] not in allowed for codec in codecs.values()):
            raise ValueError
    if "repair" in lineage:
        _check_repair(lineage["repair"], selected)
        if codecs and json_only and "tasks" in lineage["repair"]:
            raise ValueError
    if "asset_selection" in lineage:
        _check_asset_selection(lineage["asset_selection"], selected)
    reused = lineage["reused"]
    if type(reused) is not dict or not reused.keys() <= selected:
        raise ValueError
    receipts = {}
    for upstream in reused.values():
        if type(upstream) is not dict or not 0 < len(upstream) <= _TASK_LIMIT:
            raise ValueError
        for producer, receipt in upstream.items():
            if (
                not _identifier(producer)
                or producer in selected
                or type(receipt) is not dict
                or receipt.keys() != {"commit", "outcome"}
                or not _native_key(receipt["commit"])
                or not _digest(receipt["outcome"])
                or receipts.setdefault(producer, receipt) != receipt
            ):
                raise ValueError

    retained_objects = lineage.get("retained_objects", {})
    if (
        type(retained_objects) is not dict
        or retained_objects.keys() != receipts.keys() & codecs.keys()
        or ("retained_objects" in lineage and not retained_objects)
    ):
        raise ValueError
    for producer, ref in retained_objects.items():
        _check_artifact(ref, limit=codecs[producer]["max_bytes"])
        if ref["workspace_id"] != parent["namespace"]:
            raise ValueError

    if "named_input" in lineage:
        named = lineage["named_input"]
        if (
            type(named) is not dict
            or named.keys() != {"parameter", "slot", "original_failure"}
            or not _identifier(named["parameter"])
            or not _identifier(named["slot"])
            or named["slot"] == "result"
            or len(selected) != 1 or reused.keys() != selected
            or len(receipts) != 1 or receipts.keys() != codecs.keys()
            or any(codec["id"] != "json" for codec in codecs.values())
            or lineage.keys() & {"repair", "asset_selection", "recomputed"}
        ):
            raise ValueError
        failed = named["original_failure"]
        if (
            type(failed) is not dict
            or failed.keys() != {"commit", "outcome"}
            or not _native_key(failed["commit"])
            or not _digest(failed["outcome"])
            or failed["commit"] == next(iter(receipts.values()))["commit"]
        ):
            raise ValueError

    if "recomputed" in lineage:
        recomputed = lineage["recomputed"]
        # Reused producers were required to be outside the selection above.
        if (
            type(recomputed) is not dict
            or not 0 < len(recomputed) <= _TASK_LIMIT
            or not recomputed.keys() <= selected
        ):
            raise ValueError
        commits = set()
        for producer, receipt in recomputed.items():
            if (
                type(receipt) is not dict
                or receipt.keys() != {"commit", "outcome", "artifact"}
                or not _native_key(receipt["commit"])
                or receipt["commit"] in commits
                or not _digest(receipt["outcome"])
            ):
                raise ValueError
            if codecs:
                if producer not in codecs:
                    raise ValueError
                _check_artifact(receipt["artifact"], limit=codecs[producer]["max_bytes"])
                if receipt["artifact"]["workspace_id"] != parent["namespace"]:
                    raise ValueError
            else:
                _check_artifact(receipt["artifact"])
            commits.add(receipt["commit"])
    return codecs


def _check_artifact(ref, *, limit=_ARTIFACT_LIMIT, s3=False):
    fields = {"format", "backend", "workspace_id", "blob_digest", "byte_count"}
    if s3:
        fields |= {"bucket", "version_id"}
    if (
        type(ref) is not dict
        or ref.keys() != fields
        or ref["format"] != "artifact-ref-v1"
        or ref["backend"] != ("s3" if s3 else "local")
        or (s3 and (
            type(ref["bucket"]) is not str
            or _S3_BUCKET.fullmatch(ref["bucket"]) is None
            or type(ref["version_id"]) is not str
            or _S3_VERSION.fullmatch(ref["version_id"]) is None
            or ref["version_id"] == "null"
        ))
        or type(ref["workspace_id"]) is not str
        or _WORKSPACE_ID.fullmatch(ref["workspace_id"]) is None
        or not _digest(ref["blob_digest"])
        or type(ref["byte_count"]) is not str
        or _ARTIFACT_COUNT.fullmatch(ref["byte_count"]) is None
        or int(ref["byte_count"]) > limit
    ):
        raise ValueError


def _check_object_reference(obj, *, json_only=False, s3=False):
    if type(obj) is not dict or obj.keys() != {"artifact", "codec"}:
        raise ValueError
    codec = _codec_descriptor(obj["codec"], normalized=True)
    if json_only and codec["id"] != "json":
        raise ValueError
    _check_artifact(obj["artifact"], limit=codec["max_bytes"], s3=s3)
    return codec


def _report(
    result,
    *,
    running,
    allow_rerun=False,
    require_rerun=False,
    dry_run=False,
    allow_artifacts=False,
    allow_objects=False,
    json_objects_only=False,
    allow_named=False,
    allow_keyed=False,
    s3_objects=False,
):
    if result.returncode not in ((0, 1) if running else (0,)):
        raise LocalCommandError(
            f"local engine exited with status {result.returncode}; no usable report"
        )
    try:
        report = _decode(result.stdout)
        if not _version_one(report):
            raise ValueError
        if dry_run:
            if report.keys() != {"version", "rerun"}:
                raise ValueError
            _check_rerun(
                report["rerun"], allow_recomputed=allow_artifacts, allow_objects=allow_objects,
                json_only=json_objects_only,
            )
            return report
        fields = {"version", "tasks"}
        if "follow_ups" in report:
            fields.add("follow_ups")
        if require_rerun or (allow_rerun and "rerun" in report):
            fields.add("rerun")
        if allow_keyed and "keyed_children" in report:
            if fields != {"version", "tasks"}:
                raise ValueError
            fields.add("keyed_children")
        if "cancellation" in report:
            if not fields.isdisjoint(("rerun", "keyed_children")):
                raise ValueError
            fields.add("cancellation")
        if report.keys() != fields:
            raise ValueError
        tasks = report["tasks"]
        if "cancellation" in fields and (
            _check_run_cancellation(report["cancellation"])["tasks"].keys() != tasks.keys()
        ):
            raise ValueError
        if (
            type(tasks) is not dict
            or len(tasks) > _TASK_LIMIT
            or (running and not tasks)
        ):
            raise ValueError
        # Passive PostgreSQL reads learn the run's object storage from the
        # report itself; every object of one report uses the same storage.
        object_backends = set()
        child_ids = set()
        if "keyed_children" in fields:
            from ._local_keyed import check_report

            child_ids = check_report(report["keyed_children"], tasks)
        follow_ups = report.get("follow_ups", {})
        if "follow_ups" in fields and (
            "rerun" in fields
            or type(follow_ups) is not dict or not follow_ups
            or not follow_ups.keys() <= tasks.keys()
            or any(rule not in _HOOK_RULES for rule in follow_ups.values())
        ):
            raise ValueError
        linked_codecs = None
        if "rerun" in fields:
            linked_codecs = _check_rerun(
                report["rerun"], allow_recomputed=allow_artifacts,
                allow_objects=allow_objects, json_only=json_objects_only,
            )
            if tasks.keys() != set(report["rerun"]["selected"]):
                raise ValueError
        task_fields = {"status", "value", "worker", "eligible_at_ms", "deadline_at_ms"}
        if allow_artifacts:
            task_fields.add("artifact")
        if allow_objects and linked_codecs != {}:
            task_fields.update(("object", "stage"))
        if linked_codecs:
            task_fields.discard("artifact")
        if allow_named and "rerun" not in fields:
            task_fields.add("named_outputs")
        if allow_artifacts and "rerun" not in fields:
            task_fields.add("assets")
        named = False
        deferred = False
        for name, info in tasks.items():
            if (
                (not _identifier(name) and name not in child_ids)
                or type(info) is not dict
                or not info.keys() <= task_fields
            ):
                raise ValueError
            status = info.get("status")
            if status == "deferred":
                if (
                    deferred
                    or info.keys() != {"status", "eligible_at_ms"}
                    or not _positive_i64(info["eligible_at_ms"])
                ):
                    raise ValueError
                deferred = True
                continue
            if type(status) is not str or status not in _STATUSES:
                raise ValueError
            if status == "cancelled" and info.keys() != {"status"}:
                raise ValueError
            if status == "not_applicable" and (name not in follow_ups or info.keys() != {"status"}):
                raise ValueError
            if status == "deadline_expired":
                if info.keys() != {"status", "deadline_at_ms"} or not _positive_i64(
                    info["deadline_at_ms"]
                ):
                    raise ValueError
            elif "deadline_at_ms" in info:
                raise ValueError
            if "worker" in info and type(info["worker"]) is not str:
                raise ValueError
            result_fields = info.keys() & {"value", "artifact", "object", "named_outputs", "assets"}
            if len(result_fields) != int(status == "succeeded"):
                raise ValueError
            if linked_codecs and status == "succeeded" and (name in linked_codecs) != ("object" in result_fields):
                raise ValueError
            if "value" in result_fields and not _scalar(info["value"]):
                raise ValueError
            if "artifact" in result_fields:
                _check_artifact(info["artifact"])
            if "object" in result_fields:
                obj = info["object"]
                if info.keys() != {"status", "worker", "object"}:
                    raise ValueError
                s3 = s3_objects
                if s3 is None:
                    s3 = (type(obj) is dict and type(obj.get("artifact")) is dict
                          and obj["artifact"].get("backend") == "s3")
                    object_backends.add(s3)
                    if len(object_backends) != 1:
                        raise ValueError
                codec = _check_object_reference(
                    obj, json_only=json_objects_only,
                    s3=s3,
                )
                if linked_codecs and (
                    codec != linked_codecs.get(name)
                    or obj["artifact"]["workspace_id"] != report["rerun"]["parent"]["namespace"]
                ):
                    raise ValueError
            if "assets" in result_fields:
                if info.keys() != {"status", "worker", "assets"}:
                    raise ValueError
                _check_recorded_assets(info["assets"])
            if "named_outputs" in result_fields:
                outputs = info["named_outputs"]
                if (named or not 2 <= len(tasks) <= 3
                        or info.keys() != {"status", "worker", "named_outputs"}
                        or type(outputs) is not dict or len(outputs) != 2
                        or any(not _identifier(slot) or slot == "result" for slot in outputs)):
                    raise ValueError
                codecs = [
                    _check_object_reference(obj, json_only=json_objects_only)
                    for obj in outputs.values()
                ]
                if len(codecs) != 2:
                    raise ValueError
                if any(other.keys() & {"artifact", "object", "named_outputs"}
                       for task, other in tasks.items() if task != name and type(other) is dict):
                    raise ValueError
                named = True
            if "stage" in info and (
                status != "failed" or info.keys() != {"status", "worker", "stage"}
                or info["stage"] not in _OBJECT_FAILURE_STAGES
            ):
                raise ValueError
            if status == "retry_waiting":
                if not _positive_i64(info.get("eligible_at_ms")):
                    raise ValueError
            elif "eligible_at_ms" in info:
                raise ValueError
        sealed = "keyed_children" not in fields or report["keyed_children"]["children"] is not None
        if running and (result.returncode == 0) != (sealed and all(
            info["status"] == "succeeded"
            or (name in follow_ups and info["status"] in ("failed", "not_applicable", "blocked"))
            for name, info in tasks.items()
        )):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError("local engine returned an invalid report") from None
    if running and result.returncode == 1:
        raise LocalRunIncomplete(report)
    return report


_REPORTED_VERDICTS = ("pass", "fail", "error", "not_run")


def _check_recorded_assets(assets):
    """Recorded asset keys, each with its materialization, artifact and checks."""
    if type(assets) is not dict or not 1 <= len(assets) <= _RECORDED_ASSET_LIMIT:
        raise ValueError
    for key, record in assets.items():
        if (
            type(key) is not str or ":" not in key or type(record) is not dict
            or not {"materialization", "artifact"} <= record.keys()
            or not record.keys() <= {"materialization", "artifact", "checks"}
            or type(record["materialization"]) is not str
            or not record["materialization"].startswith("materialization:")
        ):
            raise ValueError
        _check_artifact(record["artifact"])
        checks = record.get("checks", {})
        if type(checks) is not dict or ("checks" in record and not checks):
            raise ValueError
        for check, result in checks.items():
            if (
                not _identifier(check) or type(result) is not dict
                or result.keys() != {"severity", "verdict"}
                or result["severity"] not in ("error", "warn")
                or result["verdict"] not in _REPORTED_VERDICTS
            ):
                raise ValueError


def run(
    source, db=None, *, workers=1, postgres=False, artifact_root=None,
    yaml=None, max_attempts=None, config=None, expected_incarnation=None, keyed_child=None,
    object_store=None, slots=None, run_id=None, assets=None, trust_codecs=False,
    new_run=False, partitions=None,
):
    """Run a trusted UTF-8 source file with a SQLite path or postgres=True.

    A task file can run itself with ``python orders.py``. Import ``run``
    next to ``task`` and call it at the end of the file, under a
    ``__main__`` guard:

        if __name__ == "__main__":
            print(run(__file__, db="orders.sqlite")["tasks"]["paid_total"]["value"])

    Planning never runs that block, and workers import the file under its own
    module name, never as ``__main__``, so the block runs only in the calling
    process. A call to ``run`` or another function of this module outside
    the block is refused with ``ENTRY_POINT_UNGUARDED``: every worker that
    imports the file would run it again. The program's ``__file__`` is an
    absolute path, so the file is found from any working directory; a
    relative ``db`` and the files the tasks open are relative to the
    working directory.

    A scalar plan runs on the execution engine: the SQLite file or
    PostgreSQL schema holds many runs, ``workers`` (or ``slots``) is 1 to
    64 concurrent task bodies, retries settle inside the run, and the
    result is the engine run report. Without ``run_id`` the call is safe to
    repeat, for example from a scheduled job: it continues the one
    unfinished run of this plan revision (tasks that succeeded do not run
    again; held tasks stay held) and starts a new run only when there is
    none. Several unfinished runs refuse with ``ENGINE_RUNS_UNFINISHED``.
    The report's ``run`` names the run this call started or continued.
    Pass ``new_run=True`` to start a new run regardless. The rest of this
    description covers
    plans that use a feature the execution engine does not run yet (an
    artifact root, object store, deferral and others).
    PostgreSQL requires a dedicated fresh local database configured in the
    native engine's process environment. Select exactly one backend.
    For an unconfigured built-in JSON first run, ``expected_incarnation``
    selects the exact deployment from ``provision_postgres``. Use the same
    private artifact root. Normal resume needs no first-run pin.
    Pass ``yaml=PATH`` to use a YAML DAG over unadorned functions.
    Pass ``assets=PATH`` to read asset roles from a separate file (see
    ``asset``); resume needs the same roles.
    YAML accepts the same explicit ``output_codec`` declarations as Python
    with a private artifact root. Pickle requires trusted code and storage and
    the same compatible Python and installed packages on SQLite run/resume.
    Installed custom codecs require a local backend with the compatible
    installed package. ``deadline_at_ms`` and ``all_done`` require unconfigured
    execution; scalar plans use one or the other, while managed-object plans
    can combine them with retries and cannot declare assets.
    To resume, keep both original files.
    On either backend, pass an existing private artifact_root on persistent
    local storage to let tasks return bytes up to 2 KiB. The successful
    task's report contains a local ArtifactRef in "artifact" instead of a
    "value" member.
    Unconfigured SQLite plans can declare ``output_codec`` to
    persist return values as objects. A success reports "object" with its
    codec and reference; codec failures report a fixed "stage". With one
    worker, pass ``max_attempts=1`` to stop after one attempt and resume later.
    ``keyed_child="leaf"`` runs a plain function once per keyed row that
    the plan's one JSON task returns (SQLite or PostgreSQL). The report's
    ``keyed_children`` maps each key to its child task once the task has
    succeeded. Pass the same declaration on resume.
    In unconfigured Python SQLite execution with a private artifact root,
    ``config=ConfigSnapshot(...)`` adds a JSON v1 ``configuration`` producer.
    Bind it by name with task inputs. Supply only nonsecret values,
    and retain the original snapshot for exact resume.
    Unconfigured local Unix-socket PostgreSQL object runs with a private
    artifact root or an object store accept classified retries (not on a
    cutoff task), cutoffs and ``all_done`` joins. With one worker, ``max_attempts=1`` stops after one
    attempt on an object graph or a stock named JSON graph. This
    bound is per command and does not make an uncertain attempt retryable.
    Object resume requires the original accepted bytes in the same artifact
    root.
    Any task can declare ``deferral="checkpoint_v1"``; the run waits
    for each deferral's wake and goes on.
    With postgres=True, pass ``object_store=PATH`` instead of artifact_root to
    keep managed objects in a versioned S3-compatible bucket. PATH is an
    owner-private (mode 0600) JSON file with ``endpoint``, ``bucket``,
    optional ``region`` and ``ca_file``, ``access_key_id`` and
    ``secret_access_key``; credentials never appear on the command line and
    task code never receives them. The bucket must have versioning enabled.
    Each accepted object reference pins its exact provider version, and every
    read verifies that version, length and digest. Separately provisioned
    runners with the same database and configuration can continue the run.
    It accepts the same classified retries, ``max_attempts=1``,
    ``all_done`` joins and cutoffs as a private artifact root; a retried
    attempt's accepted reference pins the version that attempt uploaded.
    Return the decoded native report, or raise LocalRunIncomplete with .report
    if the run reported any non-succeeded task. It does not wait for retry delays.

    Pass ``slots=N`` (concurrent task bodies; ``workers`` is its old spelling)
    or ``run_id=NAME`` to run a scalar DAG on the execution engine: many runs
    share one deployment, any trigger rule (``all_success``, ``all_done``,
    ``one_success``, ``none_failed``, ``none_failed_min_one_success``)
    combines with inputs, retry and ``deadline_at_ms``, and a join's input
    from a predecessor that may fail must be declared ``x: T | None = None``
    and then receives None. ``slots=0`` submits without executing (see
    submit). A plan that uses a feature the execution engine does not run
    yet is refused with ``slots`` or ``run_id``.

    ``partitions`` names the partitions a plan with partitioned assets
    runs: a key (``"us"``, ``"region=eu"``), a range ``"FIRST..LAST"``
    (inclusive), ``"all"``, or a list of them, as ``rflow run --partition``
    and ``--partitions`` take them.
    """
    partition, spans = _partition_selection(partitions)
    request = _run_request(
        source,
        db,
        workers,
        postgres=postgres,
        yaml=yaml,
        artifact_root=artifact_root,
        max_attempts=max_attempts,
        config=config,
        expected_incarnation=expected_incarnation,
        keyed_child=keyed_child,
        object_store=object_store,
        slots=slots,
        run_id=run_id,
        assets=assets,
        trust_codecs=trust_codecs,
        new_run=new_run,
        partition=partition,
        partitions=spans,
    )
    result = _native(request, capture=True, diagnostic=True)
    if partitions is not None or _engine_requested(slots, run_id) or _engine_reply(result):
        return _engine_report(result, running=True)
    storage = artifact_root if object_store is None else object_store
    return _report(
        result,
        running=True,
        allow_artifacts=storage is not None,
        allow_objects=storage is not None,
        json_objects_only=postgres,
        allow_named=artifact_root is not None,
        allow_keyed=keyed_child is not None,
        s3_objects=object_store is not None,
    )


def inspect(db=None, *, postgres=False, target=None, project=None):
    """Read a stored report without executing tasks or loading source.

    Name the store with ``db``, ``postgres=True`` or ``target`` (a target of
    the project found from ``project``, default the current directory, whose
    execution deployment must hold one run; ``inspect_run`` names one).

    SQLite and PostgreSQL reports may include the bounded lineage object
    described by rerun(). Local artifact references are reported without
    opening the artifact store.
    Stock SQLite and dedicated local PostgreSQL named producers report their
    two retained ``named_outputs``.
    A ``deadline_expired`` task reports only its status and ``deadline_at_ms``.
    A waiting deferral reports its ``eligible_at_ms``, never checkpoint bytes.
    Keyed runs include the original producer receipt and the sealed key-to-ID
    map (``None`` before admission), without opening the artifact store.
    """
    with _deployment_args(db, postgres, target, project) as backend:
        result = _native(
            _inspect_request(db, postgres=postgres, backend=backend), capture=True,
            diagnostic=True,
        )
    if _engine_reply(result):
        # An execution deployment: its one run (or ENGINE_RUN_REQUIRED).
        return _engine_report(result, running=False)
    return _report(
        result,
        running=False,
        allow_rerun=True,
        allow_artifacts=True,
        allow_objects=True,
        json_objects_only=postgres,
        allow_named=True,
        allow_keyed=not postgres,
        # A configured PostgreSQL run may retain versioned S3 references.
        s3_objects=None if postgres else False,
    )


def _check_materialization_evidence(evidence):
    if (
        type(evidence) is not dict
        or evidence.keys() != {"id", "commit", "artifact"}
        or type(evidence["id"]) is not str
        or _MATERIALIZATION_ID.fullmatch(evidence["id"]) is None
        or not _native_key(evidence["commit"])
    ):
        raise ValueError
    _check_artifact(evidence["artifact"])


def _check_materializations(evidence, asset, expected_assets):
    if (
        type(evidence) is not dict
        or not 2 <= len(evidence) <= _MATERIALIZATION_ASSET_LIMIT
        or asset not in evidence
        or not all(_asset_key(key) for key in evidence)
        or (expected_assets is not None and evidence.keys() != set(expected_assets))
    ):
        raise ValueError
    for entry in evidence.values():
        _check_materialization_evidence(entry)
    if (
        len({entry["id"] for entry in evidence.values()}) != len(evidence)
        or len({entry["commit"] for entry in evidence.values()}) != 1
        or sum(int(entry["artifact"]["byte_count"]) for entry in evidence.values())
        > _ARTIFACT_LIMIT
    ):
        raise ValueError


def _check_mixed_outputs(evidence, asset, declared_assets, empty_asset):
    if type(evidence) is not dict or evidence.keys() != {"materialized", "completed_empty"}:
        raise ValueError
    materialized, completed = evidence["materialized"], evidence["completed_empty"]
    if any(type(group) is not dict or len(group) != 1 for group in (materialized, completed)):
        raise ValueError
    byte_key, marker_key = next(iter(materialized)), next(iter(completed))
    keys = {byte_key, marker_key}
    if (
        not _asset_key(byte_key)
        or not _asset_key(marker_key)
        or byte_key == marker_key
        or asset not in keys
        or (declared_assets is not None and keys != set(declared_assets))
        or (empty_asset is not None and marker_key != empty_asset)
    ):
        raise ValueError
    _check_materialization_evidence(materialized[byte_key])
    marker = completed[marker_key]
    if (
        type(marker) is not dict
        or marker.keys() != {"commit"}
        or marker["commit"] != materialized[byte_key]["commit"]
    ):
        raise ValueError


def _check_staging_observation(observation, task):
    if (
        type(observation) is not dict
        or observation.keys() != {"kind", "fence"}
        or observation["kind"] != "cas_staging_install_error"
    ):
        raise ValueError
    fence = observation["fence"]
    if (
        type(fence) is not dict
        or fence.keys() != {"deployment", "invocation", "worker_incarnation", "attempt", "epoch"}
        or not _native_key(fence["worker_incarnation"])
        or not _native_key(fence["attempt"])
        or type(fence["epoch"]) is not int
        # Epoch 2 is the attempt after one pinned staging retry.
        or fence["epoch"] not in (1, 2)
    ):
        raise ValueError
    deployment, invocation = fence["deployment"], fence["invocation"]
    if (
        type(deployment) is not dict
        or deployment.keys() != {"namespace", "incarnation"}
        or type(deployment["namespace"]) is not str
        or not _WORKSPACE_ID.fullmatch(deployment["namespace"])
        or not _native_key(deployment["incarnation"])
        or type(invocation) is not dict
        or invocation.keys() != {"run", "revision", "task"}
        or invocation["run"] != "local-materialization-v1"
        or not _digest(invocation["revision"])
        or invocation["task"] != task
    ):
        raise ValueError


def _check_materialization_report(
    report, asset, task, declared_assets, expected, *, selected=None, inspect_subset=False,
    completed_empty=False, inspect_completed_empty=False,
    empty_asset=None, inspect_mixed=False, inspect_staging=False,
):
    if (
        not _version_one(report)
        or not _identifier(report.get("task"))
        or (task is not None and report["task"] != task)
        or report.get("asset") != asset
        or report.get("status") not in expected
    ):
        raise ValueError
    fields = {"version", "task", "asset", "status"}
    saw_staging_error = "staging_observation" in report
    if saw_staging_error:
        if (
            not inspect_staging
            or report["status"] not in ("in_flight", "held")
            or any(field in report for field in (
                "supplied_inputs", "materialization", "materializations",
                "mixed_outputs", "completed_empty",
            ))
        ):
            raise ValueError
        _check_staging_observation(report["staging_observation"], report["task"])
        fields.add("staging_observation")
    if "supplied_inputs" in report:
        if (
            report.keys() != fields | {"materialization", "supplied_inputs"}
            or report["status"] != "succeeded"
        ):
            raise ValueError
        materialization = report["materialization"]
        _check_materialization_evidence(materialization)
        edges = report["supplied_inputs"]
        if type(edges) is not list or len(edges) != 2:
            raise ValueError
        for edge in edges:
            names = ("consumer", "input", "upstream")
            pins = ("consumer_attempt", "consumer_commit", "upstream_attempt", "upstream_commit")
            if (
                type(edge) is not dict
                or edge.keys() != {*names, *pins, "upstream_outcome"}
                or not all(_identifier(edge[name]) for name in names)
                or not all(_native_key(edge[pin]) for pin in pins)
                or not _digest(edge["upstream_outcome"])
            ):
                raise ValueError
        first, second = edges
        if (
            first["consumer"] != second["upstream"]
            or first["consumer_attempt"] != second["upstream_attempt"]
            or first["consumer_commit"] != second["upstream_commit"]
            or second["consumer"] != report["task"]
            or second["consumer_commit"] != materialization["commit"]
            or len({first["upstream"], first["consumer"], second["consumer"]}) != 3
            or selected is not None or completed_empty or empty_asset is not None
            or (declared_assets is not None and declared_assets != [asset])
        ):
            raise ValueError
        return
    if "mixed_outputs" in report:
        if (
            not (empty_asset is not None or inspect_mixed)
            or report["status"] != "succeeded"
            or report.keys() != fields | {"mixed_outputs"}
        ):
            raise ValueError
        _check_mixed_outputs(report["mixed_outputs"], asset, declared_assets, empty_asset)
        return
    if empty_asset is not None:
        if report["status"] == "succeeded" or report.keys() != fields:
            raise ValueError
        return
    if "completed_empty" in report:
        if (
            not (completed_empty or inspect_completed_empty)
            or selected is not None
            or report["status"] != "succeeded"
            or report.keys() != fields | {"completed_empty"}
        ):
            raise ValueError
        evidence = report["completed_empty"]
        if (
            type(evidence) is not dict
            or evidence.keys() != {"commit"}
            or not _native_key(evidence["commit"])
        ):
            raise ValueError
        return
    if completed_empty:
        if report["status"] == "succeeded" or report.keys() != fields:
            raise ValueError
        return
    if "selection" in report:
        if selected is None and not inspect_subset:
            raise ValueError
        selection = report["selection"]
        if type(selection) is not dict or selection.keys() != {
            "declared_assets",
            "requested_assets",
        }:
            raise ValueError
        declared = selection["declared_assets"]
        requested = selection["requested_assets"]
        if (
            type(declared) is not list
            or not 2 <= len(declared) <= _MATERIALIZATION_ASSET_LIMIT
            or not _asset_selection(declared)
            or declared != sorted(declared)
            or (declared_assets is not None and declared != declared_assets)
            or type(requested) is not list
            or not 1 <= len(requested) <= 2
            or len(requested) >= len(declared)
            or not _asset_selection(requested)
            or requested != sorted(requested)
            or not set(requested).issubset(declared)
            or (selected is not None and requested != selected)
            or (saw_staging_error and len(requested) != 2)
            or asset not in declared
            or (report["status"] == "unrequested") != (asset not in requested)
        ):
            raise ValueError
        fields.add("selection")
        if report["status"] == "succeeded":
            if len(requested) == 2 and report.keys() == fields | {"materializations"}:
                _check_materializations(report["materializations"], asset, requested)
            elif len(requested) == 1 and report.keys() == fields | {"materialization"}:
                _check_materialization_evidence(report["materialization"])
            else:
                raise ValueError
        elif report.keys() != fields:
            raise ValueError
        return
    if selected is not None or report["status"] == "unrequested":
        raise ValueError
    if report["status"] == "succeeded":
        if report.keys() == fields | {"materializations"}:
            _check_materializations(report["materializations"], asset, declared_assets)
        elif report.keys() == fields | {"materialization"} and (
            declared_assets is None or len(declared_assets) == 1
        ):
            _check_materialization_evidence(report["materialization"])
        else:
            raise ValueError
    elif report.keys() != fields:
        raise ValueError


def _check_dag_materialization_report(
    report, task, declared_assets, ordinary, prerequisites, returncode, *, artifact_prerequisite
):
    if not _version_one(report) or report.keys() != {"version", "producer", "downstream"}:
        raise ValueError
    downstream = report["downstream"]
    if type(downstream) is not dict or downstream.keys() != ordinary.keys():
        raise ValueError
    statuses = {}
    for name, entry in downstream.items():
        if type(entry) is not dict:
            raise ValueError
        status = entry.get("status")
        if status == "succeeded":
            if name == artifact_prerequisite and entry.keys() == {"status", "artifact"}:
                _check_artifact(entry["artifact"])
            elif entry.keys() != {"status", "value"} or not _scalar(entry["value"]):
                raise ValueError
        elif status not in ("failed", "blocked") or entry.keys() != {"status"}:
            raise ValueError
        statuses[name] = status
    expected = ("succeeded", "failed")
    if any(statuses[name] != "succeeded" for name in prerequisites):
        expected = ("pending",)
    producer = report["producer"]
    _check_materialization_report(producer, declared_assets[0], task, declared_assets, expected)
    statuses[task] = producer["status"]
    for name, predecessors in ordinary.items():
        ready = all(statuses[predecessor] == "succeeded" for predecessor in predecessors)
        if ready != (statuses[name] != "blocked"):
            raise ValueError
    if (returncode == 0) != all(status == "succeeded" for status in statuses.values()):
        raise ValueError


def _materialization_report(
    result,
    asset,
    *,
    task=None,
    declared_assets=None,
    ordinary=None,
    prerequisites=(),
    artifact_prerequisite=None,
    selected=None,
    inspect_subset=False,
    completed_empty=False,
    inspect_completed_empty=False,
    empty_asset=None,
    inspect_mixed=False,
    inspect_staging=False,
):
    expected = _MATERIALIZATION_STATUSES
    if inspect_subset:
        expected += ("unrequested",)
    unknown = ""
    if task is not None:
        expected = {0: ("succeeded",), 1: ("failed",)}.get(result.returncode, ())
        unknown = _MATERIALIZATION_UNKNOWN
    if not expected or (task is None and result.returncode != 0):
        raise LocalCommandError(
            f"local engine exited with status {result.returncode}; "
            f"no usable materialization report{unknown}"
        )
    try:
        report = _decode(result.stdout)
        if ordinary is None:
            _check_materialization_report(
                report,
                asset,
                task,
                declared_assets,
                expected,
                selected=selected,
                inspect_subset=inspect_subset,
                completed_empty=completed_empty,
                inspect_completed_empty=inspect_completed_empty,
                empty_asset=empty_asset,
                inspect_mixed=inspect_mixed,
                inspect_staging=inspect_staging,
            )
        else:
            _check_dag_materialization_report(
                report, task, declared_assets, ordinary, prerequisites, result.returncode,
                artifact_prerequisite=artifact_prerequisite,
            )
    except (ValueError, RecursionError):
        raise LocalCommandError(
            f"local engine returned an invalid materialization report{unknown}"
        ) from None
    if task is not None and result.returncode == 1:
        raise LocalRunIncomplete(report)
    return report


def _completed_empty_producer(tasks):
    if len(tasks) == 1:
        entry = tasks[0]
        if (
            entry.keys() == {"name", "inputs", "assets"}
            and not entry["inputs"]
            and len(entry["assets"]) == 1
        ):
            return entry
    raise ValueError(
        "completed-empty requires one standalone task declaring exactly one asset, "
        "without inputs, after, retry, or subsettable"
    )


def _mixed_producer(tasks, empty_asset):
    # Entries come from the static parser, not an untrusted frame.
    if not _asset_key(empty_asset):
        raise ValueError("empty_asset must be a valid declared asset key")
    if len(tasks) == 1:
        entry = tasks[0]
        if (
            entry.keys() == {"name", "inputs", "assets"}
            and not entry["inputs"]
            and len(entry["assets"]) == 2
            and empty_asset in entry["assets"]
        ):
            return entry
    raise ValueError(
        "mixed materialization requires one standalone task declaring exactly two assets "
        "including empty_asset, without inputs, after, retry, or subsettable"
    )


def _materialization_graph(tasks):
    _reject_subsettable(tasks)
    if len(tasks) == 1:
        entry = tasks[0]
        if (
            not 1 <= len(entry.get("assets", ())) <= _MATERIALIZATION_ASSET_LIMIT
            or entry["inputs"]
            or entry.get("after")
        ):
            raise ValueError(
                "materialize requires one to four declared assets and no inputs or after"
            )
        if "retry" in entry and (
            len(entry["assets"]) < 2
            or not _single_fixed_retry(entry["retry"])
            or "semantic_yield" in entry
        ):
            raise ValueError(
                "materialize retry requires one standalone producer of two to four "
                "assets and a single fixed retry"
            )
        return entry, None, ()
    if len(tasks) > 4:
        raise ValueError("materialize supports at most four tasks")
    if any("retry" in entry for entry in tasks):
        raise ValueError("multi-task materialize does not support retry")
    producers = [entry for entry in tasks if entry.get("assets")]
    if len(producers) != 1 or len(producers[0]["assets"]) > _MATERIALIZATION_ASSET_LIMIT:
        raise ValueError(
            "multi-task materialize requires one producer with one to four declared assets"
        )
    producer = producers[0]
    if (
        len(tasks) == 3 and len(producer["assets"]) == 1
        and len(producer["inputs"]) == 1 and not any(entry.get("after") for entry in tasks)
    ):
        by_name = {entry["name"]: entry for entry in tasks}
        second = by_name[next(iter(producer["inputs"].values()))]
        if len(second["inputs"]) == 1:
            first = by_name[next(iter(second["inputs"].values()))]
            if not first["inputs"]:
                return (
                    producer, {first["name"]: (), second["name"]: (first["name"],)},
                    (first["name"], second["name"]),
                )
    ordinary = {
        entry["name"]: entry.get("after", ()) for entry in tasks if entry is not producer
    }
    if any(entry["inputs"] for entry in tasks if entry is not producer):
        raise ValueError("materialize supports data inputs only on the producer")

    # The static plan already checked that all edges name existing tasks and are acyclic.
    predecessors = producer.get("after", ())
    inputs = producer["inputs"]
    if inputs:
        if len(inputs) > 2 or predecessors:
            raise ValueError(
                "materialize supports one or two named data inputs "
                "and no producer after dependencies"
            )
        predecessors = tuple(inputs.values())
    if len(inputs) == 2:
        roots = set(predecessors)
        if len(roots) != 2 or any(ordinary[name] for name in roots):
            raise ValueError(
                "materialize with two inputs requires two distinct root prerequisites"
            )
        # With at most four tasks there is room for at most one follower.
        if any(producer["name"] not in ordinary[name] for name in ordinary.keys() - roots):
            raise ValueError(
                "materialize with two inputs requires the follower to name the producer in after"
            )
        return producer, ordinary, predecessors

    if len(predecessors) > 1 or any(ordinary[name] for name in predecessors):
        raise ValueError(
            "materialize requires exactly one root prerequisite directly before the producer"
        )

    # A follower may also name the prerequisite, but needs a path from the producer.
    reached = {producer["name"]}
    for _ in ordinary:
        reached |= {
            name for name, parents in ordinary.items() if reached.intersection(parents)
        }
    if ordinary.keys() - reached - set(predecessors):
        raise ValueError(
            "multi-task materialize requires every follower to depend on the producer via after"
        )
    return producer, ordinary, predecessors


def _semantic_yield_producer(tasks):
    """Require an all-required byte batch with scalar followers."""
    producer, _, predecessors = _materialization_graph(tasks)
    if (
        producer.keys() != {"name", "inputs", "assets", "semantic_yield"}
        or producer["semantic_yield"] != _SEMANTIC_YIELD_BYTES
        or producer["inputs"] or predecessors or len(producer["assets"]) < 2
        or any(
            entry is not producer and entry.keys() != {"name", "inputs", "after"}
            for entry in tasks
        )
    ):
        raise ValueError("semantic_yield requires one root byte batch and followers")
    return producer


def _semantic_yield_plan(source):
    """Build the exact materialization frame from source text for native verification."""
    _, tasks = _plan(source, allow_semantic_yield=True)
    entries = _task_entries(tasks)
    _semantic_yield_producer(entries)
    return {"version": 1, "source": source, "tasks": entries, "artifacts": True}


def materialize(
    source, db=None, *, postgres=False, asset=None, assets=None, partitions=None,
    artifact_root=None, object_store=None, yaml=None, dry_run=False, trust_codecs=False,
):
    """Materialize declared assets: run ``source`` on the execution engine
    like run(), which records every declared asset with its task's accepted
    success.

    Select a SQLite path or postgres=True (trusted Unix socket via
    RUSTFLOW_POSTGRES_DSN). ``asset`` (one key) or ``assets`` (a list of
    keys) selects what the run materializes: the producers of those keys
    and every task they need run, and the other tasks are skipped
    (``not_selected``), as ``rflow run --asset KEY`` selects them. A
    subsettable producer materializes exactly the selected keys it declares,
    each then required (its ``requested_asset`` or ``requested_assets``
    parameter receives them); any other producer materializes all of its
    assets, since its invocation is indivisible. ``partitions`` names the
    partitions of partitioned assets, as run() takes it. Without a selection
    every task runs.

    A key's value is any value of the default codec; ``EMPTY`` (or
    ``COMPLETED_EMPTY``) records the key as intentionally empty. Pass
    ``artifact_root`` (an existing private local directory) or
    ``object_store`` (an S3-compatible bucket configuration, as run() takes
    it) to keep values above the inline limit there, and
    ``trust_codecs=True`` when the plan declares a pickle or custom codec.

    ``yaml`` is an AssetWorkflow manifest that declares one required
    unpartitioned ``result`` asset of one unadorned no-input function of
    ``source``; fragment conflicts raise ``AssetYamlError`` before any
    worker or store is set up.

    With ``dry_run=True`` nothing runs and nothing is written: the reply is
    the run's dry run (``rflow run --dry-run``), whose ``assets`` maps each
    task that would run to the keys it would record (every sibling key of a
    non-subsettable producer) and whose ``not_selected`` lists the tasks the
    selection skips.

    Return the engine run report, or raise LocalRunIncomplete with it when a
    task did not succeed; inspect_materialization() reads the records.
    """
    if asset is not None and assets is not None:
        raise ValueError("pass asset or assets, not both")
    selected = [asset] if asset is not None else list(assets or ())
    if not all(_asset_key(key) for key in selected) or len(set(selected)) != len(selected):
        raise ValueError("each selected asset must be a distinct valid asset key")
    if type(dry_run) is not bool:
        raise ValueError("dry_run must be True or False")
    partition, spans = _partition_selection(partitions)
    request = _run_request(
        source, db, 1, postgres=postgres, artifact_root=artifact_root,
        object_store=object_store, trust_codecs=trust_codecs, partition=partition,
        partitions=spans, select_assets=selected, dry_run=dry_run, asset_yaml=yaml,
    )
    result = _native(request, capture=True, diagnostic=True)
    if dry_run:
        return _dry_run_report(result)
    return _engine_report(result, running=True)


def _dry_run_report(result):
    """The decoded ``--dry-run`` reply of an engine run command."""
    if result.returncode != 0:
        raise _engine_failure(result, "dry run")
    try:
        report = _decode(result.stdout)
        if (
            type(report) is not dict or not _version_one(report)
            or report.get("dry_run") is not True or type(report.get("assets")) is not dict
        ):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError("local engine returned an invalid dry run") from None
    return report


def inspect_materialization(asset, db=None, *, postgres=False, target=None, project=None):
    """Passively read a version-1 report for an exact asset key.

    Select the existing SQLite db, postgres=True for the configured local
    PostgreSQL database, or ``target`` for that target of the project found
    from ``project`` (default the current directory). The report names the requested key as "asset" and,
    for a successful all-byte multi-asset publication, includes the full
    accepted "materializations" map.
    For a subsettable task it reports the retained selection and an
    unrequested sibling has status "unrequested" with no evidence.
    On either backend, completed-empty success reports the retained commit in
    "completed_empty", with no materialization evidence.
    On both backends, querying either key of a successful mixed batch returns
    the same complete "mixed_outputs" map.
    On SQLite, an unresolved multi-output attempt may report
    "staging_observation": the native CAS install returned an error at the
    original fence. Its absence does not classify worker loss, and its
    presence is not coverage, proof of absent effects, or permission to retry.
    No source, task execution, or artifact store access is needed. The report
    describes retained native evidence, not current availability of the bytes.
    """
    if not _asset_key(asset):
        raise ValueError("asset must be a valid declared asset key")
    with _deployment_args(db, postgres, target, project) as backend:
        args = ["inspect-materialization", asset, *backend]
        result = _native((args, None), capture=True, diagnostic=True)
    if _engine_reply(result):
        # An execution deployment (project, deployment and engine runs):
        # the asset's newest materialization, or null when it has none.
        if result.returncode not in (0, 1):
            raise _engine_failure(result, "materialization report")
        try:
            report = _decode(result.stdout)
            if (
                type(report) is not dict
                or report.keys() != {"version", "route", "asset", "materialization"}
                or report["asset"] != asset
                or (report["materialization"] is None) is not (result.returncode == 1)
            ):
                raise ValueError
        except (ValueError, RecursionError):
            raise LocalCommandError("local engine returned an invalid asset report") from None
        return report
    return _materialization_report(
        result, asset, inspect_subset=True,
        inspect_completed_empty=True, inspect_mixed=True, inspect_staging=not postgres,
    )


def cancel(task, db=None, *, postgres=False, run_id=None, target=None, project=None):
    """Request cancellation of one exact task in an existing local run.

    Return the native acknowledgement without releasing a hold or authorizing
    repeat. A running task body is held, and its worker stops it at the next
    lease renewal; it may already have had effects. On LocalCommandError, inspect the
    stored report; a missing acknowledgement does not establish non-commit.
    With ``run_id``, cancel the task in that execution-engine run; the reply's
    ``found`` is False for an unknown run or task. Name the store with
    ``db``, ``postgres=True`` or ``target`` (a target of the project found
    from ``project``, default the current directory).
    """
    if run_id is not None:
        return _engine_cancel(run_id, task, db, postgres, target, project)
    with _deployment_args(db, postgres, target, project) as backend:
        result = _native(
            _cancel_request(task, db, postgres=postgres, backend=backend), capture=True,
            diagnostic=True,
        )
    if _engine_reply(result):
        return _engine_cancel_reply(result, None)
    if result.returncode != 0:
        raise _engine_failure(result, "cancellation acknowledgement")
    try:
        reply = _decode(result.stdout)
        if (
            not _version_one(reply)
            or reply.keys() != {"version", "task", "disposition"}
            or reply["task"] != task
            or reply["disposition"] not in _CANCEL_DISPOSITIONS
        ):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(
            "local engine returned an invalid cancellation acknowledgement"
        ) from None
    return reply


def cancel_run(db=None, *, postgres=False, run_id=None, target=None, project=None):
    """Request run-wide cancellation of an existing local run.

    The native engine durably records the intent and applies the per-task
    decision to every task in one transaction: never-started tasks will not
    start, a completion that already won stays accepted and a dispatched task
    is held. Return ``{"version": 1, "scope": "run", "outcome": ..., "tasks":
    {...}}``. ``outcome`` is ``cancelled`` only when no task was dispatched;
    otherwise it is ``partially_completed``, ``already_completed`` or
    ``unresolved`` (a held dispatch). A running body's worker stops it at the
    next lease renewal; this does not release a hold or authorize repeat. Repeating returns the same report. On
    LocalCommandError, inspect the stored report; a missing acknowledgement
    does not establish non-commit. With ``run_id``, record the intent on that
    execution-engine run and report each task's resolution. Name the store
    with ``db``, ``postgres=True`` or ``target`` (a target of the project
    found from ``project``, default the current directory).
    """
    if run_id is not None:
        return _engine_cancel(run_id, None, db, postgres, target, project)
    with _deployment_args(db, postgres, target, project) as backend:
        result = _native(
            _cancel_run_request(db, postgres=postgres, backend=backend), capture=True,
            diagnostic=True,
        )
    if _engine_reply(result):
        return _engine_cancel_reply(result, None)
    if result.returncode != 0:
        raise LocalCommandError(
            f"local engine exited with status {result.returncode}; "
            "no usable run cancellation acknowledgement"
        )
    try:
        reply = _decode(result.stdout)
        if not _version_one(reply) or reply.keys() != {"version", "scope", "outcome", "tasks"}:
            raise ValueError
        _check_run_cancellation({key: reply[key] for key in ("scope", "outcome", "tasks")})
    except (ValueError, RecursionError):
        raise LocalCommandError(
            "local engine returned an invalid run cancellation acknowledgement"
        ) from None
    return reply


def restore_artifact(task, file, db=None, *, postgres=False, artifact_root=None, slot=None,
                     object_store=None, run_id=None):
    """Put back exact bytes of one task's accepted stored value.

    Select the existing SQLite db or postgres=True for the database
    configured in RUSTFLOW_POSTGRES_DSN. Pass an exact copy as file and the
    store that held the value: the run's artifact_root, or for an
    execution-engine run its artifact_root or object_store. The native
    engine opens the file without following a link and verifies its digest
    and length before it touches the store. It never changes the accepted
    result or runs a task.

    On an execution-engine deployment the copy is the stored object itself
    (the encoded value at ``sha256/<aa>/<62 hex>``). Select the run with
    run_id when the deployment holds several, and the output with slot when
    the task has several (default: its return value). A missing object is
    written, an object that no longer verifies is replaced atomically and an
    intact object is left as it is. A value that value retention let go is
    put back too (an inline one needs no store) and its ``expired`` record
    cleared. Return ``{"version": 1, "route": "engine", "run", "task",
    "slot", "found", "output"}`` where ``found`` is ``missing``, ``corrupt``,
    ``intact`` or ``expired`` and ``output`` is the slot's recorded
    metadata. A consumer waiting for the bytes runs at the next
    ``resume``, which verifies them again.

    On an older-route database return a version-1 report with the exact
    task name and its retained local ``artifact`` reference, or ``object``
    containing its retained ``artifact`` and ``codec``; such a route does
    not overwrite a corrupt object. For a stock named producer, pass the
    exact ``slot``; the report includes ``slot`` and ``object`` for that
    slot. LocalCommandError means no usable report was received, not that
    nothing changed. The SDK never automatically retries.
    """
    request = _restore_artifact_request(
        task, file, db, postgres=postgres, artifact_root=artifact_root, slot=slot,
        object_store=object_store, run_id=run_id,
    )
    result = _native(request, capture=True, diagnostic=True)
    if result.returncode != 0:
        raise _engine_failure(result, "artifact restoration report")
    try:
        report = _decode(result.stdout)
        if not _version_one(report) or report.get("task") != task:
            raise ValueError
        if report.get("route") == "engine":
            if (report.keys() != {"version", "route", "run", "task", "slot", "found", "output"}
                    or (slot is not None and report["slot"] != slot)
                    or (run_id is not None and report["run"] != run_id)
                    or report["found"] not in ("missing", "corrupt", "intact", "expired")
                    or type(report["output"]) is not dict
                    or report["output"].get("representation")
                    not in (("external", "inline") if report["found"] == "expired"
                            else ("external",))):
                raise ValueError
            return report
        if run_id is not None or object_store is not None or artifact_root is None:
            raise ValueError
        if slot is not None:
            if report.keys() != {"version", "task", "slot", "object"} or report["slot"] != slot:
                raise ValueError
        elif report.keys() == {"version", "task", "artifact"}:
            _check_artifact(report["artifact"])
        elif report.keys() != {"version", "task", "object"}:
            raise ValueError
        if "object" in report:
            codec = _check_object_reference(report["object"], json_only=postgres)
            if codec["id"] not in _BUILTIN_OBJECT_CODECS:
                raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(
            "local engine returned an invalid artifact restoration report"
        ) from None
    return report


def restore_materialization_artifact(
    asset, file, db=None, *, artifact_root, postgres=False
):
    """Restore exact bytes for one accepted materialization output.

    Select the existing SQLite db or postgres=True for the PostgreSQL database
    configured in RUSTFLOW_POSTGRES_DSN over a trusted local Unix socket.
    Pass the exact asset key, a file containing a copy of the accepted bytes
    (up to 2 KiB), and the original private artifact store. Select an output
    of an accepted standalone whole batch of one to four required outputs,
    the selected output of a standalone one-of-two subset or one member of
    an accepted selected pair from three or four declared outputs,
    the materialized output of an accepted standalone mixed pair, or the
    sole output of the closed dependent scalar A → B → producer chain. The
    original receipt and complete output contract are verified, including
    every selected sibling of a subset, the mixed pair's completed-empty
    role, or the chain's original input receipts. Unrequested and
    completed-empty slots have no bytes to restore. No source, task
    execution, database mutation, or overwrite is involved.

    Return a version-1 report with the producer task, exact asset key,
    retained commit, and local artifact reference. LocalCommandError means
    no usable report was received, not that installation did not occur.
    The SDK never automatically retries.
    """
    if not _asset_key(asset):
        raise ValueError("asset must be a valid declared asset key")
    args = [
        "artifact-restore-materialization",
        asset,
        _absolute_path(file, "FILE requires a nonempty path"),
        *_backend_args(db, postgres),
        "--artifact-root",
        _absolute_path(artifact_root, "--artifact-root requires a nonempty path"),
    ]
    result = _native((args, None), capture=True)
    if result.returncode != 0:
        raise LocalCommandError(
            f"local engine exited with status {result.returncode}; "
            "no usable materialization artifact restoration report"
        )
    try:
        report = _decode(result.stdout)
        if (
            not _version_one(report)
            or report.keys() != {"version", "task", "asset", "commit", "artifact"}
            or not _identifier(report["task"])
            or report["asset"] != asset
            or not _native_key(report["commit"])
        ):
            raise ValueError
        _check_artifact(report["artifact"])
    except (ValueError, RecursionError):
        raise LocalCommandError(
            "local engine returned an invalid materialization artifact restoration report"
        ) from None
    return report


def _recovery(
    command,
    db,
    *,
    postgres=False,
    expected_incarnation=None,
    target_db=None,
    artifact_root=None,
    object_store=None,
):
    provision = command == "provision-postgres"
    args = [command] if provision else [command, *_backend_args(db, postgres)]
    status = command == "recovery-status" or provision
    activate = command == "recovery-activate"
    if not status:
        if not _native_key(expected_incarnation):
            raise ValueError("expected_incarnation must be a valid deployment identity")
        args.extend(("--expect-incarnation", expected_incarnation))
    copy = command == "recovery-copy"
    if copy and not postgres:
        args.extend(("--target-db", _db_path(target_db, "--target-db")))
    if copy and postgres and target_db is not None:
        raise ValueError("PostgreSQL recovery-copy stages the loaded copy selected by the socket")
    if artifact_root is not None:
        root = _absolute_path(
            artifact_root,
            "--artifact-root requires an absolute path",
            require_absolute=True,
        )
        args.extend(("--artifact-root", root))
    if object_store is not None:
        if not postgres or artifact_root is not None or command not in (
            "recovery-validate", "recovery-activate",
        ):
            raise ValueError(
                "object_store requires PostgreSQL recovery_validate or recovery_activate "
                "without artifact_root"
            )
        args.extend(("--object-store", _absolute_path(
            object_store, "object_store requires an absolute path", require_absolute=True,
        )))

    unknown = (
        "; outcome unknown, inspect recovery status before taking further action"
        if provision or command in ("recovery-deactivate", "recovery-copy", "recovery-activate")
        else ""
    )
    result = _native((args, None), capture=True, diagnostic=True)
    if result.returncode != 0:
        # An execution-engine deployment refuses this form before it reads
        # or writes anything and names its `rflow restore` command, which
        # this function then runs with the same arguments.
        refusal = _engine_failure(result, f"{command} report")
        if str(refusal).startswith("ENGINE_RECOVERY_FORM:") and not provision:
            return _engine_restore(command.removeprefix("recovery-"), args[1:])
        raise LocalCommandError(
            f"local engine exited with status {result.returncode}; "
            f"no usable {command} report{unknown}"
        )
    try:
        report = _decode(result.stdout)
        rekeyed_copy = copy and isinstance(report, dict) and "source_incarnation" in report
        fields = {"version", "namespace", "incarnation", "active"}
        if rekeyed_copy:
            fields.add("source_incarnation")
        if (
            not _version_one(report)
            or report.keys() != fields
            or not _native_key(report["namespace"])
            or not _native_key(report["incarnation"])
            or type(report["active"]) is not bool
        ):
            raise ValueError
        if provision:
            if not report["active"]:
                raise ValueError
        elif activate:
            if not report["active"] or report["incarnation"] == expected_incarnation:
                raise ValueError
        elif rekeyed_copy:
            if (
                report["active"]
                or report["source_incarnation"] != expected_incarnation
                or report["incarnation"] == expected_incarnation
            ):
                raise ValueError
        elif not status:
            if report["active"] or report["incarnation"] != expected_incarnation or (copy and postgres):
                raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(
            f"local engine returned an invalid {command} report{unknown}"
        ) from None
    return report


def _engine_restore(verb, args):
    """`flow-local restore VERB` with the backend, pin and store arguments
    of the older recovery form, on an execution-engine deployment."""
    keep = {"--db", "--postgres", "--expect-incarnation"}
    if verb == "copy":
        keep.add("--target-db")
    if verb in ("validate", "activate"):
        keep.update(("--artifact-root", "--object-store"))
    request, index = ["restore", verb], 0
    while index < len(args):
        flag = args[index]
        takes = flag != "--postgres"
        if flag in keep:
            request.extend(args[index:index + 1 + takes])
        index += 1 + takes
    result = _native((request, None), capture=True, diagnostic=True)
    if result.returncode not in (0, 1):
        raise _engine_failure(result, f"restore {verb} report")
    try:
        report = _decode(result.stdout)
        if (
            type(report) is not dict
            or not _version_one(report)
            or report.get("route") != "engine"
            or type(report.get("active")) is not bool
            or not _native_key(report.get("incarnation"))
        ):
            raise ValueError
    except (ValueError, RecursionError):
        raise LocalCommandError(f"local engine returned an invalid restore {verb} report") from None
    if result.returncode == 1:
        problems = report.get("problems")
        if type(problems) is not list or not problems:
            raise LocalCommandError(f"local engine returned an invalid restore {verb} report")
        raise LocalCommandError(
            f"restore {verb} found {len(problems)} problem(s): " + "; ".join(map(str, problems))
        )
    return report


def provision_postgres(artifact_root):
    """Provision a dedicated empty socket-only PostgreSQL database for its first JSON run."""
    if artifact_root is None:
        raise ValueError("provision_postgres requires a private artifact root")
    return _recovery("provision-postgres", None, artifact_root=artifact_root)


def recovery_status(db=None, *, postgres=False):
    """Read the existing deployment's version-1 namespace, incarnation and active state.

    On an execution-engine deployment each ``recovery_*`` function runs the
    matching ``rflow restore`` verb with the same arguments and returns its
    report (``"route": "engine"``). Engine validation verifies every stored
    value; a problem raises LocalCommandError naming it.
    """
    return _recovery("recovery-status", db, postgres=postgres)


def recovery_deactivate(expected_incarnation, db=None, *, postgres=False):
    """Deactivate the expected deployment.

    On an execution-engine deployment every later write is refused: a worker
    still running a task stops the body at its next lease renewal or control
    step, completes nothing and exits. A body's effects up to then remain, and
    a process this deployment no longer reaches (a PreviewStore runner, a body
    whose worker is gone) is not stopped. An unusable acknowledgement does not
    establish non-commit. Never retry blindly.
    """
    return _recovery(
        "recovery-deactivate", db, postgres=postgres, expected_incarnation=expected_incarnation
    )


def recovery_copy(db=None, target_db=None, expected_incarnation=None, *, postgres=False,
                  artifact_root=None):
    """Copy inactive SQLite metadata or stage a supported offline PostgreSQL copy.

    SQLite requires a fresh target path; the optional artifact root is for
    validation. For PostgreSQL, point the socket configuration at the
    quarantined copy and pass no database paths. A settled checkpoint copy
    takes no artifact root; a settled stock named JSON copy requires its CAS.
    The PostgreSQL copy stays inactive under a fresh incarnation.
    An unusable acknowledgement does not establish non-commit. Never retry blindly.
    """
    return _recovery(
        "recovery-copy",
        db,
        postgres=postgres,
        target_db=target_db,
        expected_incarnation=expected_incarnation,
        artifact_root=artifact_root,
    )


def recovery_validate(
    expected_incarnation, db=None, *, postgres=False, artifact_root=None, object_store=None,
):
    """Validate the expected inactive deployment and its retained references.

    For a PostgreSQL cut whose objects live in a configured versioned bucket,
    pass ``object_store=PATH`` (the run's store configuration) instead of
    artifact_root; every exact retained version is read and checked.
    """
    return _recovery(
        "recovery-validate",
        db,
        postgres=postgres,
        expected_incarnation=expected_incarnation,
        artifact_root=artifact_root,
        object_store=object_store,
    )


def recovery_activate(
    expected_incarnation, db=None, *, postgres=False, artifact_root=None, object_store=None,
):
    """Deliberately activate the expected inactive deployment under a fresh incarnation.

    Pass ``object_store`` as for recovery_validate when the objects live in a
    configured versioned bucket. An unusable acknowledgement does not
    establish non-commit. Never retry blindly.
    """
    return _recovery(
        "recovery-activate",
        db,
        postgres=postgres,
        expected_incarnation=expected_incarnation,
        artifact_root=artifact_root,
        object_store=object_store,
    )


def resume(
    source, db=None, *, workers=1, postgres=False, artifact_root=None,
    yaml=None, max_attempts=None, config=None, keyed_child=None, object_store=None,
    slots=None, run_id=None, assets=None, trust_codecs=False,
):
    """Continue a submitted DAG using exactly the original complete source.

    Select the same backend, database, and artifact root (if enabled) as for run.
    No retry policy is needed to dispatch queued tasks whose prerequisites
    succeeded. Accepted results are reused; held, failed, and cancelled tasks
    are not reset. A still-eligible declared retry can repeat an invocation
    after a failure its retry policy names. An unconfigured scalar Python task that declared
    ``loss_policy="retry_safe"`` can also get a new attempt after its lost
    dispatch lease expires.
    Unconfigured SQLite object plans and local PostgreSQL JSON object or
    stock named JSON plans with one worker may use ``max_attempts=1`` to
    bound this resume command.
    For keyed children, pass the original ``keyed_child`` declaration. Once
    the children exist, resume runs them from the retained rows and never
    calls the producer again.
    If run used ``config=ConfigSnapshot(...)``, pass the same semantic
    snapshot again. Its lowered source is part of the exact retained plan;
    pending consumers read the accepted JSON object, not caller values.
    Unconfigured PostgreSQL object plans support only built-in JSON v1.
    PostgreSQL object plans require the original local CAS bytes for pending
    consumers, or, for a run started with ``object_store``, the same store
    configuration (any runner host that reaches the database and bucket).
    For a YAML run, pass the implementation file as source
    and the manifest as ``yaml=PATH``. Both must match the original bytes.
    If run read asset roles with ``assets=PATH``, pass a file with the same roles.
    For YAML managed objects, pass the original artifact root as well.
    For YAML checkpoint deferral, pass the exact original manifest and source.

    A deferred task's continuation receives its retained checkpoint, no
    earlier than its wake, which resume waits for; any original absolute
    cutoff still applies.
    Like run, return a report on success or raise LocalRunIncomplete with
    .report on incomplete work. This command does not wait for retry delays.
    """
    # An execution-engine run continues by name (or, without run_id, the
    # one unfinished run of this plan revision); nothing succeeded reruns.
    result = _native(_run_request(
        source, db, workers, postgres=postgres, command="resume", yaml=yaml,
        artifact_root=artifact_root, max_attempts=max_attempts,
        config=config, keyed_child=keyed_child, object_store=object_store,
        slots=slots, run_id=run_id, assets=assets, trust_codecs=trust_codecs,
    ), capture=True, diagnostic=True)
    if _engine_requested(slots, run_id) or _engine_reply(result):
        return _engine_report(result, running=True)
    storage = artifact_root if object_store is None else object_store
    return _report(
        result,
        running=True,
        allow_artifacts=storage is not None,
        allow_objects=storage is not None,
        json_objects_only=postgres,
        allow_named=artifact_root is not None,
        allow_keyed=keyed_child is not None,
        s3_objects=object_store is not None,
    )


def resume_linked(
    source, db=None, *, postgres=False, yaml=None, repair_source=None, workers=1,
    artifact_root=None, max_attempts=None,
):
    """Continue eligible work in an existing linked rerun target.

    Pass the SQLite target as db, or pass postgres=True and set
    RUSTFLOW_POSTGRES_DSN to the target's local Unix-socket connection.

    Pass the exact original complete UTF-8 source and, only for a repaired
    target, the exact repair source used to create it. The target pins the
    selection, any repair, and retained inputs; the parent database is not
    needed. Accepted work is preserved, and holds and cancellations are not reset.
    For a YAML target, pass its exact original manifest as yaml as well
    as the exact Python implementation. YAML does not support body repair.
    If artifacts were enabled, pass the same private artifact root used for
    the rerun. Unconfigured SQLite supports built-in JSON and trusted pickle;
    dedicated PostgreSQL supports built-in JSON. Python-authored JSON
    targets can use body-only repairs that preserve all codec declarations;
    PostgreSQL linked JSON supports one repaired task. Required bytes are
    verified before continuation. Linked object tasks keep their exact
    classified retry policy; with one worker, ``max_attempts=1`` stops after
    one attempt of a linked object target, per command.

    Return the execution report with linked lineage, or raise
    LocalRunIncomplete with .report if any selected task has not succeeded.
    This command does not wait for retry delays. If no usable report is returned,
    inspect the target rather than assume that nothing ran.
    """
    request = _resume_linked_request(
        source,
        db,
        workers,
        postgres=postgres,
        yaml=yaml,
        repair_source=repair_source,
        artifact_root=artifact_root,
        max_attempts=max_attempts,
    )
    result = _native(request, capture=True, diagnostic=True)
    if result.returncode == 2:
        # An execution-engine deployment names its `rflow resume --run-id`.
        refusal = _engine_failure(result, "report")
        if str(refusal).startswith("ENGINE_RESUME_FORM:"):
            raise refusal
    return _report(
        result,
        running=True,
        require_rerun=True,
        allow_artifacts=artifact_root is not None,
        allow_objects=artifact_root is not None,
        json_objects_only=postgres,
    )


def rerun(
    source,
    from_db=None,
    tasks=None,
    db=None,
    *,
    yaml=None,
    assets=None,
    postgres=False,
    target_database=None,
    dry_run=False,
    workers=1,
    include_downstream=False,
    include_upstream=False,
    repair_source=None,
    repair_task=None,
    repair_tasks=None,
    artifact_root=None,
    max_attempts=None,
    parent=None,
    run_id=None,
    object_store=None,
    trust_codecs=False,
    target=None,
    project=None,
):
    """Select tasks by name or asset key using a run's exact original source.

    With parent, rerun the execution-engine run named parent instead. Pass
    the parent run's artifact_root and object_store so its values above the
    inline limit are verified and bound and new ones stored, assets for its
    asset roles, and trust_codecs=True when the plan declares a pickle or
    custom codec. The
    new run (named run_id, or only planned with dry_run=True) is in the same
    deployment (db, postgres=True, or target, a target of the project found
    from project, default the current directory) and re-executes tasks, their
    dependants with include_downstream=True and their missing prerequisites
    with include_upstream=True. Every other task is bound to the parent's
    result when its code and declaration are unchanged and the parent
    retained an intact success. When source is edited, a task whose own
    function changed, and every task that depends on it, runs again; an
    edit outside the task functions (an import, a helper, any YAML byte)
    changes every task. The reply is the engine's {"version", "route",
    "dry_run", "decision", ...}, with replayed and the new run's report
    after execution; LocalRunIncomplete carries it when a re-executed task
    did not succeed. workers sets the worker slots; on a target they are the
    slots of the target's worker (rflow worker --once) that does the work
    available after the submission, and workers=0 only submits. The new run
    carries the parent's run context, so run_context() in its tasks returns
    the parent's, and an ordered task keeps the parent's stream units. The
    remaining paragraphs describe a rerun without parent.

    For a YAML parent, pass its exact original manifest as yaml as well
    as the exact Python implementation, including for dry runs. Select by task
    name only; YAML cannot be combined with asset seeds or repair. A managed
    object parent must be unconfigured and use the original local artifact root.

    With postgres=True, the native engine reads RUSTFLOW_POSTGRES_DSN for the
    parent. Pass dry_run=True or name a separate precreated, empty database on
    the same local Unix-socket endpoint via target_database. The name must be a
    plain ASCII identifier matching [A-Za-z_][A-Za-z0-9_]{0,62}; connection
    settings other than the database name stay unchanged. Do not pass SQLite
    paths. Linked PostgreSQL targets can be inspected and resumed, but not
    used as rerun parents.

    Pass at least one task name or asset key using tasks and/or assets, each an
    iterable of at most 64 distinct names or keys. The engine selects the union
    of named tasks and producers of the exact keys in the original plan.
    include_downstream=True includes all transitive descendants of that
    selection. Then include_upstream=True adds only required
    predecessors without retained accepted success and does not expand downstream
    from these additions. Both options require bools.

    To repair task bodies, supply one repair_source (a trusted UTF-8 Python
    file up to 64 KiB) and either repair_task (one name) or repair_tasks (an
    iterable of 1–64 distinct names). Name only tasks explicitly listed in tasks,
    not producers selected only by assets or tasks added by expansion. Still
    pass the exact original file as source.
    The native engine verifies the edits are confined to the named task bodies.
    PostgreSQL linked JSON allows only one named repair task.
    The repair lineage object has source_digest and either task for one name
    or tasks for two or more names, sorted by ASCII task name.

    With SQLite, pass the parent path as from_db and either a fresh SQLite path
    as db or dry_run=True. On either backend, dry run creates no target and
    returns version 1 with a rerun object describing the parent, the two
    revisions, the selection, and reused success receipts by consumer and
    producer. Execution leaves the parent unchanged and returns the task report
    with lineage; LocalRunIncomplete carries unfinished work.
    When selected tasks declare assets, the asset_selection lineage lists
    requested keys (possibly empty) and all affected keys mapped to their
    selected producers. This is declaration impact, not materialization or
    evidence that an asset requirement has been satisfied.
    For an artifact-enabled parent, pass its private artifact_root for either mode.
    When an explicitly selected artifact producer is scheduled to replace a
    missing artifact, both reports include a recomputed map keyed by producer.
    Each entry records the original commit, outcome digest, and ArtifactRef;
    this is provenance, not a reused input or proof of new success. The map is
    absent when no artifact producer is scheduled for recomputation.

    Built-in JSON and trusted SQLite pickle plans report the exact codec map
    as objects.outputs and inherited references as retained_objects, separately
    from reused receipt identities. With one worker, max_attempts=1 may stop
    linked managed object execution after the first attempt without resetting
    any work. Pickle requires compatible trusted Python packages and does not
    support body repair.

    A stock JSON v1 named fanout can rerun one consumer whose original
    attempt definitively failed with input_read, after another consumer
    accepted success and the selected slot's exact bytes have been restored.
    Use the original source, no selection expansion or body edits, and the
    local artifact_root. The named_input lineage identifies the slot and
    original failed receipt; reused identifies the original producer.

    The SDK checks the 512 KiB frame, lineage shape, bounded task names, asset
    keys, native keys (1–128 ASCII characters), and SHA-256 digest syntax. It
    does not verify receipt contents against the parent database or resubmit
    automatically.
    If execution gives no usable report, inspect the target rather than assume
    that nothing ran.
    """
    if parent is not None:
        if (from_db is not None or target_database is not None
                or repair_source is not None or repair_task is not None
                or repair_tasks is not None or max_attempts is not None):
            raise ValueError("a rerun with parent takes no from_db, target_database, "
                             "repair_source, repair_task, repair_tasks or max_attempts")
        if type(include_downstream) is not bool or type(include_upstream) is not bool:
            raise TypeError("include_downstream and include_upstream must be bools")
        from . import _local_engine_rerun

        return _local_engine_rerun.rerun(
            source, parent, list(tasks or ()), run_id=run_id, db=db, postgres=postgres,
            target=target, project=project, downstream=include_downstream, upstream=include_upstream, dry_run=dry_run,
            slots=workers, yaml=yaml, assets=assets, artifact_root=artifact_root,
            object_store=object_store, trust_codecs=trust_codecs,
        )
    if run_id is not None:
        raise ValueError("run_id needs parent: pass the run to rerun as parent=")
    if target is not None or project is not None:
        raise ValueError("target and project need parent: they name an execution-engine "
                         "deployment")
    if object_store is not None or trust_codecs is not False:
        raise ValueError("the store and trust_codecs keywords need parent: they apply "
                         "to execution-engine reruns")
    request = _rerun_request(
        source,
        from_db,
        tasks,
        db,
        yaml=yaml,
        assets=assets,
        postgres=postgres,
        target_database=target_database,
        dry_run=dry_run,
        workers=workers,
        include_downstream=include_downstream,
        include_upstream=include_upstream,
        repair_source=repair_source,
        repair_task=repair_task,
        repair_tasks=repair_tasks,
        artifact_root=artifact_root,
        max_attempts=max_attempts,
    )
    return _report(
        _native(request, capture=True),
        running=not dry_run,
        require_rerun=True,
        dry_run=dry_run,
        allow_artifacts=artifact_root is not None,
        allow_objects=artifact_root is not None,
        json_objects_only=postgres,
    )


# Operator-approved runs in one local PostgreSQL database.
_APPROVED_RUN = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
_APPROVED_PLAN_LIMIT = 8
_APPROVED_SCOPE_ERROR = (
    "approved runs support inline scalar Python or YAML tasks with Hold or "
    "retry_safe loss policy; no retry, deadline, checkpoint, hook, asset or object"
)


def _approved_name(run):
    if type(run) is not str or _APPROVED_RUN.fullmatch(run) is None:
        raise ValueError("run must be 1-63 lowercase letters, digits, '_' or '-'")
    return run


def _approved_plan(source, yaml=None):
    plan = _execution_plan(source, yaml=yaml)
    tasks = plan["tasks"]
    if any(
        key in entry
        for entry in tasks
        for key in (
            "retry", "deadline_at_ms", "deferral", "trigger_rule", "assets", "subsettable",
            "output_codec", "named_outputs", "input_slots", "resources", "semantic_yield",
        )
    ):
        raise ValueError(_APPROVED_SCOPE_ERROR)
    return plan


def _approved_request(operation, *, source=None, run=None, revision=None, yaml=None,
                      plans=None, workers=1):
    args = ["approved-runs", operation, "--postgres"]
    frame = None
    if operation in ("submit", "approve"):
        args.extend(("--run", _approved_name(run)))
        frame = _encode(_approved_plan(source, yaml))
    elif operation == "revoke":
        if not _digest(revision):
            raise ValueError("revision must be the exact retained sha256 plan revision")
        args.extend(("--run", _approved_name(run), "--revision", revision))
    elif operation == "work":
        if type(workers) is not int or workers not in (1, 2):
            raise ValueError("workers must be 1 or 2")
        if type(plans) is not dict or not 0 < len(plans) <= _APPROVED_PLAN_LIMIT:
            raise ValueError(f"supply 1 to {_APPROVED_PLAN_LIMIT} run plans")
        entries = []
        for name, plan_source in plans.items():
            plan_yaml = None
            if isinstance(plan_source, tuple):
                plan_source, plan_yaml = plan_source
            entries.append({"run": _approved_name(name), "plan": _approved_plan(plan_source, plan_yaml)})
        frame = json.dumps(
            {"version": 1, "plans": entries}, ensure_ascii=False, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        args.extend((*_python_args(), "--workers", str(workers)))
    elif operation != "status":
        raise ValueError("unknown approved-run operation")
    return args, frame


def _approved_call(request, *, incomplete_ok=False):
    result = _native(request, capture=True, diagnostic=True)
    if result.returncode == 0 or (incomplete_ok and result.returncode == 1):
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise LocalCommandError("unreadable approved-run response") from None
    message = (result.stderr or b"").decode("utf-8", errors="replace").strip()
    raise LocalCommandError(message or "approved-run command failed")


def submit_run(source, run, *, yaml=None):
    """Submit one exact plan as approved-route run ``run`` without approving it.

    The database is selected by RUSTFLOW_POSTGRES_DSN (local Unix socket). A
    fresh database is initialized for approved runs; such a database holds no
    stock single-plan run. Resubmitting identical bytes is a no-op.
    """
    return _approved_call(_approved_request("submit", source=source, run=run, yaml=yaml))


def approve_run(source, run, *, yaml=None):
    """Deployment operator: submit if needed and approve the exact plan.

    The approval is an immutable PostgreSQL record keyed by namespace, run and
    revision that pins the exact invocation set. Workers claim the run's tasks
    only while it is approved and unrevoked, checked in each claim transaction.
    """
    return _approved_call(_approved_request("approve", source=source, run=run, yaml=yaml))


def revoke_run(run, revision):
    """Deployment operator: revoke an approval. Later claims refuse without
    creating an attempt; already admitted attempts keep their fence."""
    return _approved_call(_approved_request("revoke", run=run, revision=revision))


def approved_runs():
    """Read retained approval and revocation records."""
    return _approved_call(_approved_request("status"))


def work_approved_runs(plans, *, workers=1):
    """Run ready work across several approved runs with one worker cohort.

    ``plans`` maps each run name to its exact source path (or a
    ``(source, yaml)`` pair). Returns the report; a run that is not approved
    is refused at claim with no attempt and reported with ``refused``.
    """
    return _approved_call(
        _approved_request("work", plans=plans, workers=workers), incomplete_ok=True,
    )
