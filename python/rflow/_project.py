"""The project file (`rflow_project.yml`) and its effective configuration.

`rflow project show` and `rflow project flows` read the project file, its
`config-paths` fragments and the flows under its `flow-paths`, offline: no
backend is opened and no flow file is imported or run. Python flows are
planned by the same static planner as `rflow plan`; YAML flows are lowered
with their implementation module like `rflow plan --yaml`.

Every setting resolves to an effective value with an ``origin``
(``explicit``, ``default`` or ``derived``) and a ``source`` (``FILE:LINE``,
relative to the project root, or ``builtin``). The documented defaults table
is :data:`SETTINGS`; ``docs/reference/project-file.md`` is tested against it.
Settings are stored and shown only: later work enforces them.

Secrets are references (``{env: NAME}``, ``{file: PATH}``). A URL holding a
password and a literal ``password`` value are refused, and ``show`` and
``flows`` read no environment variable or secret file.

`rflow project plan|apply|status` compare the project with a target's
deployment and apply it (``docs/reference/project-plan.md``). Only they open a
backend: the target's backend becomes a temporary owner-private profile,
and a ``{env: NAME}`` password is written only to a temporary 0600 file
beside it. The plan document never holds a target's backend, a password or
an environment value.
"""

import argparse
import ast
import contextlib
import fnmatch
import json
import os
import re
import shutil
import stat
import sys
import tempfile
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None

from . import _order
from . import local

SCHEMA = "rflow.project/1"
PLAN_SCHEMA = "rflow.project-plan/1"
FLOWS_SCHEMA = "rflow.project-flows/1"
PROJECT_FILE = "rflow_project.yml"
# Bytes of one project YAML file, from the native limits table; the native
# reader refuses a larger file with the same code.
_YAML_LIMIT = local._LIMITS["project_yaml_bytes"]
_FLOW_LIMIT = 4096
_ROLES = ("tasks", "automation", "retention", "history", "lineage", "catalog", "maintenance", "all")
# Maintenance kinds a `maintenance:KIND` role may name (`flow_store_api::MaintenanceKind`).
_MAINTENANCE_KINDS = ("artifacts.sweep", "catalog.export", "history.export", "lineage.emit",
                      "lineage.import",
                      "retention.automation", "retention.runs", "retention.values",
                      "workers.reap")
_DESTINATION_KINDS = ("lineage", "catalog", "history", "contracts")
_LINEAGE_EVENTS = ("run", "job", "dataset")
_DURATION = re.compile(r"(?:forever|[1-9][0-9]{0,8}(?:s|m|h|d|w|y))")
_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}")
# What PostgreSQL accepts unquoted, short enough for the `_runtime` suffix.
_ROLE_PREFIX = re.compile(r"(?!pg_)[a-z][a-z0-9_]{0,54}")
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_FLOW_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,127}")
_URL_PASSWORD = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://[^/?#@\s]*:[^/?#@\s]*@")
_KEYWORD_PASSWORD = re.compile(r"(?:^|\s)password\s*=", re.IGNORECASE)
# Retention data classes and what one item of each is.
_RETENTION_CLASSES = {
    "runs": "terminal runs per flow",
    "values": "task values",
    "plans": "plan revisions per flow",
    "history": "history archive partitions",
    "lineage-segments": "lineage segments",
    "imported-lineage": "imported lineage payloads",
    "captures": "capture batches",
    "asset-versions": "versions per asset",
    "contracts": "generated contracts per asset",
}

# Settings with a fixed path: (path, kind, default, description). The kind
# names the accepted values; a default of None is shown as null, and
# "derived" is computed from other settings. This is the documented defaults
# table: docs/reference/project-file.md must list exactly these rows.
SETTINGS = (
    ("flow-paths", "paths", ["flows"], "directories searched for flows"),
    ("config-paths", "paths", ["config"], "directories of YAML fragments and typed flow configuration"),
    ("default-target", "name", None, "the target used without --target; derived as the only target when there is one"),
    ("targets-file", "path", None, "a separate YAML file holding `targets:`"),
    ("flows.on-missing", "ignore|warn|retire", "warn", "what a plan does with a flow no longer in the project"),
    ("schedules.on-missing", "warn|retire", "retire", "what a plan does with a schedule no longer in the project"),
    ("partitions.on-missing", "warn|retire", "warn", "what a plan does with a partition domain no longer in the project"),
    ("generate.failure-text.store", "message|class", "message", "failure text kept in the store"),
    ("generate.failure-text.export", "message|class", "class", "failure text in lineage and catalog exports"),
    ("generate.attempt-report.resources", "bool", True, "times, CPU and peak memory per attempt"),
    ("generate.observed-schema", "bool", True, "observed Arrow field names, types, nullability and rows, and NumPy dtype and shape, recorded at encode time"),
    ("generate.source-in-exports", "bool", False, "task source in exports"),
    ("generate.history.export", "auto|bool", "auto", "history export; auto is on when a history destination exists"),
    ("generate.lineage.emit", "auto|bool", "auto", "lineage emission; auto is on when a lineage destination exists"),
    ("generate.lineage.events", "run|job|dataset list", ["run", "job", "dataset"], "lineage event families"),
    ("generate.lineage.include-evaluations", "bool", False, "lineage for sensor and recovery evaluator runs"),
    ("generate.catalog.export", "auto|bool", "auto", "catalog export; auto is on when a catalog destination exists"),
    ("generate.catalog.window.runs-per-flow", "int", 200, "runs per flow in one catalog export"),
    ("generate.catalog.window.days", "int", 30, "days of runs in one catalog export"),
    *(
        row
        for name, noun in _RETENTION_CLASSES.items()
        for row in (
            (f"retention.{name}.keep-for", "duration", "forever", f"keep {noun} at least this long"),
            (f"retention.{name}.keep-last", "int", None, f"also keep the newest this many {noun}"),
        )
    ),
    ("retention.runs.failed.keep-for", "duration", "derived", "keep failed runs for this age; derived from retention.runs.keep-for"),
    ("retention.values.store-expiry", "duration", None, "the artifact store's own expiry, when it has one"),
    ("retention.catalog.keep-generations", "int", 2, "catalog generations kept"),
    ("retention.workers.idle", "duration", "1d", "how long an idle worker registration is kept"),
    ("retention.orphans.grace", "duration", "7d", "an unreferenced artifact younger than this is never removed"),
    ("retention.orphans.sweep", "bool", False, "remove unreferenced artifacts older than retention.orphans.grace"),
    ("retention.tombstones.keep-for", "duration", "forever", "how long a removed run's tombstone is kept"),
    ("retention.automation.evaluations.keep-last", "count", None, "keep the newest this many evaluations per automation; a live automation always keeps its latest, and with 0 an ended one keeps none"),
    ("retention.automation.requests.keep-for", "duration", "forever", "keep a sensor's or run condition's requests at least this long; a schedule's or backfill's request goes once its run is gone"),
    ("maintenance.max-delay", "duration", "24h", "a maintenance job overdue this long is claimed before tasks"),
    ("maintenance.max-items", "int", 1000, "items per maintenance batch"),
    ("maintenance.strict", "bool", False, "only workers with a named profile run maintenance"),
)

# Fields of a named entry (a target, destination, worker profile, flow
# setting): (field, kind, default, description). Shown for each entry.
TARGET_FIELDS = (
    ("backend", "sqlite|postgres|profile", None, "`{sqlite: PATH}`, `{postgres: {url, schema, password, create-schema}}` or `{profile: NAME}`; required"),
    ("artifacts", "local|s3", None, "`{local: PATH}` or `{s3: {bucket, prefix, region, endpoint, credentials}}`"),
    ("namespace", "name", "derived", "the deployment namespace; derived from `name`"),
    ("auto-maintenance", "bool", "derived", "workers run the maintenance that deletes on their own; derived: off for SQLite, on for PostgreSQL"),
    ("roles", "bool", False, "keep the deployment's `<prefix>_read` and `<prefix>_runtime` group roles; PostgreSQL only"),
    ("role-prefix", "role prefix", "derived", "the group roles' name prefix; derived: the PostgreSQL schema"),
)
DESTINATION_FIELDS = (
    ("kind", "lineage|catalog|history|contracts", None, "what the destination receives; required"),
    ("location", "text", None, "where it is written; required"),
    ("credentials", "secret", None, "`{env: NAME}`, `{env: [NAME, ...]}` or `{file: PATH}`"),
    ("endpoint", "text", None, "an `s3://` location's `http(s)://host[:port]`; derived from region"),
    ("region", "text", None, "an `s3://` location's region; derived: `us-east-1`"),
)
# The fields of one `lineage.imports.NAME`: where OpenLineage records are
# read from.
IMPORT_FIELDS = (
    ("location", "text", None, "a local directory or an `s3://bucket/prefix` location; required"),
    ("credentials", "secret", None, "an `s3://` location's `{env: [ID_VAR, SECRET_VAR]}` or `{file: PATH}`"),
    ("endpoint", "text", None, "an `s3://` location's `http(s)://host[:port]`; derived from region"),
    ("region", "text", None, "an `s3://` location's region; derived: `us-east-1`"),
)
# The access key pair of an s3:// destination without `credentials`.
S3_DEFAULT_CREDENTIALS = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"]
_S3_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_S3_PART = re.compile(r"[A-Za-z0-9._-]+")
_S3_ENDPOINT = re.compile(r"https?://[A-Za-z0-9.-]+(:[0-9]{1,5})?/?")
_S3_REGION = re.compile(r"[a-z0-9-]{1,32}")
PROFILE_FIELDS = (
    ("roles", "role list", ["all"], "work the worker may claim"),
    ("pools", "names", [], "worker pools"),
    ("queues", "names", [], "queues"),
    ("capabilities", "names", [], "declared capabilities"),
    ("allow", "groups/tasks", {"groups": [], "tasks": []}, "the only tasks the worker may run; empty allows all"),
    ("exclude", "groups/tasks", {"groups": [], "tasks": []}, "tasks the worker never runs"),
    ("slots", "int", 1, "tasks run at once"),
    ("destinations", "names", [], "destinations the worker may write"),
    ("bounds.max-wall", "duration", None, "stop claiming at this age, then drain"),
    ("bounds.max-items", "int", "derived", "items per maintenance batch; derived from maintenance.max-items"),
    ("bounds.idle-exit", "duration", None, "exit after this long with no work"),
    ("bounds.max-bytes", "int", None, "bytes per export batch"),
)
FLOW_FIELDS = (
    ("protect", "bool", False, "a plan that would retire the flow fails"),
    ("config", "path", "derived", "typed configuration; derived from `config/<flow>.json` when present"),
    ("max-active-runs", "int", None, "most runs of the flow active at once; unlimited when unset"),
    ("on-limit", "wait|skip", "wait", "a new run at max-active-runs: `wait` for an earlier run to finish, or `skip` and start nothing"),
)
# Fields of a flow's `flows.settings.FLOW.backfill` block: automatic
# backfill of each schedule of the flow, opt-in. A task opts out with
# `flows.settings.FLOW.tasks.TASK.backfill: false`.
BACKFILL_FIELDS = (
    ("lookback", "date|instant|duration", None, "how far back gaps are filled: a date `YYYY-MM-DD`, an instant `YYYY-MM-DDTHH:MM:SSZ`, or a rolling duration such as `30d`; required"),
    ("max-active", "int", 4, "members of one automatic backfill running at once"),
    ("max-members", "int", 256, "ticks one evaluation examines, so at most this many members per automatic backfill"),
    ("order", "any|sequential", "any", "`sequential` starts a member only after the previous one finished"),
    ("on-failure", "wait|skip|fail", "wait", "with order `sequential`: what a failed member does to the members after it"),
)
# Bounds the engine applies to a backfill policy.
_BACKFILL_MAX = {"max-active": 256, "max-members": 4096}
# A schedule with automatic backfill: `NAME.fill-KEY` stays a 63-byte name.
_BACKFILL_SCHEDULE_NAME = 41
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
# Fields of a `schedules.NAME` entry. Exactly one of `cron` and
# `every`; the `catchup` fields may be given as one scalar mode.
SCHEDULE_FIELDS = (
    ("flow", "name", None, "the flow the schedule starts; required"),
    ("cron", "cron", None, "a five-field cron expression (minute hour day-of-month month day-of-week)"),
    ("every", "interval", None, "a fixed interval on the UTC axis, such as `15m`, aligned to multiples of it since the Unix epoch"),
    ("timezone", "timezone", "UTC", "the IANA timezone `cron` is read in; its offsets are pinned when the project is planned"),
    ("catchup.mode", "latest|all|none", "latest", "missed ticks: run the `latest` once, `all` oldest first, or `none`"),
    ("catchup.order", "any|sequential", "any", "with mode `all`: `sequential` starts a tick only after the previous tick's run finished"),
    ("catchup.on-failure", "wait|skip|fail", "wait", "with order `sequential`: what a failed tick does to the ticks after it"),
    ("catchup.batch", "int", None, "with mode `all`: ticks requested per evaluation; null is `max-backlog`"),
    ("start-deadline", "deadline", None, "a tick evaluated later than this after its time is recorded as missed and not run"),
    ("max-backlog", "int", 16, "most requests of the schedule outstanding at once; the schedule waits beyond it"),
    ("start", "instant", None, "`YYYY-MM-DDTHH:MM:SSZ`: ticks from this instant, and how far back the pinned calendar reaches; by default the first tick after apply"),
    ("partitions", "partition-rule", None, "the partitions each tick's run selects: `previous`, `current`, `{last: N}`, `{offset: -K}` (time domains) or `all` (static and dynamic); `{DOMAIN: RULE}` for a flow with several domains; required when the flow's assets are partitioned"),
    ("paused", "bool", None, "`true` pauses and `false` resumes; unset, pausing is the operator's"),
    ("protect", "bool", False, "a plan that would retire the schedule fails"),
)
# A schedule's `partitions` rule: previous, current, all, {last: N}
# or {offset: -K}; the engine checks it against the flow at plan.
_RULE_WORDS = ("previous", "current", "all")
_RULE_SPAN = 1000
# Fields of a `triggers.NAME` entry: a condition over runs,
# assets and partition slices that starts `flow`.
TRIGGER_FIELDS = (
    ("flow", "name", None, "the flow the trigger starts; required"),
    ("when", "condition", None, "the condition: `{run: FLOW, is: STATE}` (`succeeded`, `failed` or `finished`), `{asset: KEY, is: STATE}` (`missing`, `updated`, `materialized`, `checked`, `stale` or `in-progress`), `{deps: KEY, all: STATE}` or `{deps: KEY, any: STATE}` (the upstream slices of a partitioned asset), `{consumer: NAME, is: pending}` (the consumer has landed versions it has not consumed), or `all`, `any` and `not` of them; a partitioned asset's leaf may name the slices it evaluates, `partitions: latest`, `all`, `{last: N}`, `{range: [FIRST, LAST]}` or `{keys: [...]}`; required"),
    ("every", "poll", "30s", "how often the condition is evaluated (at least `1s`); a throttle, not a latency promise"),
    ("max-backlog", "int", 16, "most requests of the trigger outstanding at once; it waits beyond it"),
    ("max-candidates", "int", 256, "most slices one evaluation of a partitioned condition reads (1 to 256)"),
    ("paused", "bool", None, "`true` pauses and `false` resumes; unset, pausing is the operator's"),
    ("protect", "bool", False, "a plan that would retire the trigger fails"),
)
# The predicates and operators of a trigger's `when`.
_RUN_IS = ("succeeded", "failed", "finished")
_ASSET_IS = ("missing", "updated", "materialized", "checked", "stale", "in-progress")
# The slices a partitioned leaf evaluates (`partitions:`), at most 256.
_SCOPE_WORDS = ("latest", "all")
_MAX_SCOPE = 256
_CONDITION_NODES = 32
_ASSET_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_CONDITION_DEPTH = 8
# Fields of a `sensors.settings.NAME` entry. A sensor is declared by
# its `@sensor` code; these only override it.
SENSOR_FIELDS = (
    ("every", "interval", "1m", "how often the sensor is evaluated, at most, and at least 1m apart; overrides `@sensor(every=...)`"),
    ("paused", "bool", None, "`true` pauses and `false` resumes; unset, pausing is the operator's"),
)
_SENSOR_INTERVAL = re.compile(r"[1-9][0-9]{0,8}(?:s|m|h|d|w)")
# Fields of a `limits.NAME` entry: a named limit bounds how many of its
# member tasks run at once and how fast they start, across flows and runs. A
# member is every task of a listed group and every listed task.
LIMIT_FIELDS = (
    ("slots", "int", None, "most member tasks running at once, 1 to 1000000; one of `slots` and `rate` is required"),
    ("rate", "rate", None, "how fast member tasks start: `COUNT/PERIOD`, such as `1/2s` (one each two seconds), `10/s` or `600/1h`; units `ms`, `s`, `m`, `h`, `d`"),
    ("burst", "int", 1, "most starts an idle limit allows at once before the rate spaces them, 1 to 1000000; only with `rate`"),
    ("jitter", "percent", "0%", "each wait between two starts is lengthened by up to this share of itself, `0%` to `100%`; only with `rate`"),
    ("groups", "names", [], "task groups whose tasks are members: `workers.groups` names and the groups tasks declare in code"),
    ("tasks", "names", [], "member tasks as `FLOW.TASK`; a sensor's evaluator is `SENSOR.FUNCTION`"),
    ("on-throttle.max_retries", "int", 20, "most times one member task waits and runs again after it raises `Throttled`, 1 to 10000; the next `Throttled` fails it"),
    ("on-throttle.delay_ms", "int", 30000, "the first wait after a `Throttled`, in milliseconds, up to 30 days; a longer `retry_after` from the task is used instead"),
    ("on-throttle.backoff", "fixed|exponential", "exponential", "`exponential` doubles the wait with each `Throttled` of the same task; `fixed` keeps it"),
    ("on-throttle.max_delay_ms", "int", 3600000, "the longest wait `backoff` reaches, in milliseconds, up to 30 days"),
    ("on-throttle.jitter", "number", 0.25, "each wait is shortened by up to this share of itself, 0 to 1 in steps of 0.001; never below the task's `retry_after`"),
)
_LIMIT_ON_THROTTLE = {
    field.split(".", 1)[1]: (kind, default)
    for field, kind, default, _ in LIMIT_FIELDS if field.startswith("on-throttle.")
}
_LIMIT_THROTTLE_RETRIES = 10_000
_LIMIT_SLOTS = 1_000_000
_LIMIT_RATE = re.compile(r"([1-9][0-9]{0,8})/([1-9][0-9]{0,8})?(ms|s|m|h|d)")
_LIMIT_RATE_UNITS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}
_LIMIT_PERIOD_MS = 30 * 86_400_000
_LIMIT_JITTER = re.compile(r"(?:100|[1-9]?[0-9])%")
# Fields of a `recovery.settings.NAME` entry. A recovery evaluator is
# declared by its `@recovery` code (which carries its selector); `allow` is
# the grant of authority and is required.
RECOVERY_FIELDS = (
    ("allow", "recovery actions", None, "the resolution actions the evaluator may take; required"),
    ("max-actions", "int", 1, "automatic actions per task of a run, by every evaluator, before the operator decides (at most 100)"),
    ("after", "recovery age", None, "the minimum age of a hold before it is evaluated; unset, at once"),
    ("every", "recovery age", "30s", "how often the open holds are scanned, at most, and at least 1s apart"),
    ("paused", "bool", None, "`true` pauses and `false` resumes; unset, pausing is the operator's"),
)
# The actions an evaluator may be allowed. reconcile_completion takes a
# consumer task's consumption result; any other task's retained
# result only an operator can supply.
_RECOVERY_ACTIONS = ("reconcile_completion", "established_non_start", "release_exclusion",
                     "authorise_repeat", "abandon")
_HOLD_REASONS = ("prior_dispatch_unresolved", "cancelled_after_admission", "accepted_failure")
_RECOVERY_MAX_ACTIONS = 100
_TASK_NAME = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
# End recovery evaluators.
# The longest automation name the engine stores.
_SENSOR_NAME_BYTES = 63
_SCHEDULE_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,62}")
_INTERVAL = re.compile(r"[1-9][0-9]{0,8}(?:s|m|h|d|w)")
_DEADLINE = re.compile(r"[1-9][0-9]{0,8}(?:s|m|h|d|w|y)")
_INSTANT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
_ZONE = re.compile(r"[A-Za-z0-9_+-]{1,64}(?:/[A-Za-z0-9_+-]{1,64}){0,3}")
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 7 * 86400, "y": 365 * 86400}
# Field ranges of a five-field cron expression.
_CRON_FIELDS = (("minute", 0, 59), ("hour", 0, 23), ("day-of-month", 1, 31), ("month", 1, 12),
                ("day-of-week", 0, 7))
# Years of timezone offsets a plan pins after the start of the current
# five-year period, so at least ten years always remain and the pin moves
# (a visible plan change) once every five years. An earlier schedule or
# extent `start` extends the horizon back to its own period, never before
# _HORIZON_FIRST_YEAR (keeps the pinned offset table small).
_HORIZON_YEARS = 15
_HORIZON_FIRST_YEAR = 1970
_TZIF_LIMIT = 64 * 1024
# The largest max-active-runs a project may set.
_MAX_ACTIVE_RUNS = 1_000_000
# Task-level effective values, from the task declaration.
TASK_FIELDS = (
    ("loss_policy", "hold|retry_safe", "hold", "what happens to an attempt whose worker is lost"),
    ("queue", "name", "default", "the queue the task is claimed from"),
    ("trigger_rule", "rule", "all_success", "when the task may start"),
    ("retry", "policy", None, "`{delay_ms, max_retries, backoff, max_delay_ms, jitter}`"),
    ("deadline_at_ms", "int", None, "absolute task deadline, Unix milliseconds"),
    ("attempt_timeout_ms", "int", None, "per-attempt timeout"),
)
# The values of an ordered task, shown under `tasks.T.order`:
# declared with the task or its asset; `requires`, `otherwise` and `start`
# may also be set by `flows.settings.F.tasks.T.order`.
ORDER_FIELDS = (
    ("by", "source", "interval", "what a position is: the run's tick (`scheduled_at` of its schedule or backfill)"),
    ("after", "previous|recorded", "previous", "`previous`: the position just before is required; `recorded`: the nearest earlier position work was submitted for"),
    ("requires", "requirement", "succeeded", "the evidence the predecessor's accepted success must show"),
    ("otherwise", "wait|skip|fail", "wait", "what a definitively unsatisfied predecessor does to this task; a position nobody requested always waits"),
    ("stream", "name", "derived", "the chain: `asset:KEY` for a task producing one asset or ordered by its asset, else `task:FLOW.TASK`"),
    ("unit", "strict|group", "strict", "`strict`: each run's task occupies one position, accepted before the next starts; `group`: one run occupies every position it covers, checks only the predecessor of the first, and gives each its facts when its one success is accepted"),
    ("start", "position", "derived", "the stream's first position; derived from the earliest `start` of the flow's schedules, else set by the apply that creates the stream"),
)
# Reductions a generate override may make.
_OVERRIDE_VALUES = {
    "failure-text.store": ("class",),
    "failure-text.export": ("class",),
    "attempt-report.resources": (False,),
    "observed-schema": (False,),
    "source-in-exports": (False,),
    "history.export": (False,),
    "lineage.emit": (False,),
    "catalog.export": (False,),
}
# Generate keys the beta does not promise: a project that sets one, at the
# deployment or in an override, is refused with GENERATION_UNSUPPORTED rather
# than stored and ignored.
_UNSUPPORTED = {
    "catalog.contracts": "RustFlow does not generate data contracts: a contract is an agreement "
                         "its authors state in advance",
    "lineage.include-maintenance": "maintenance is never emitted as lineage: it is RustFlow's own "
                                   "housekeeping, not data lineage",
}
_AUTO_DESTINATION = {
    "generate.history.export": "history",
    "generate.lineage.emit": "lineage",
    "generate.catalog.export": "catalog",
}
_FRAGMENT_KEYS = (
    "targets", "destinations", "flows", "generate", "retention", "maintenance", "workers", "schedules",
    "triggers", "sensors",
    # Lineage imports.
    "lineage",
    # Recovery evaluators.
    "recovery",
    # Partition domains.
    "partitions",
    "limits",
)
_PROJECT_KEYS = (
    "version", "name", "flow-paths", "config-paths", "default-target", "targets-file", *_FRAGMENT_KEYS,
)


class ProjectError(ValueError):
    """A refused project; the message names the file and line."""


class _Node:
    """One located YAML value: ``kind`` is map, list or a scalar tag."""

    __slots__ = ("kind", "value", "file", "line")

    def __init__(self, kind, value, file, line):
        self.kind, self.value, self.file, self.line = kind, value, file, line

    @property
    def where(self):
        return f"{self.file}:{self.line}"


def _leaf(value, origin, source):
    return {"value": value, "origin": origin, "source": source}


def _explicit(node):
    return _leaf(_plain(node), "explicit", node.where)


def _default(value):
    return _leaf(value, "default", "builtin")


def _plain(node):
    if node.kind == "map":
        return {key: _plain(child) for key, (child, _) in node.value.items()}
    if node.kind == "list":
        return [_plain(item) for item in node.value]
    return node.value


def _convert(tree, file):
    tag, line = tree["tag"], tree["line"]
    if tag == "map":
        entries = {}
        for entry in tree["entries"]:
            child = _convert(entry["value"], file)
            # A key's line is where a refusal of the key or its value points.
            child.line = entry["line"] if child.kind in ("map", "list") else child.line
            entries[entry["key"]] = (child, entry["line"])
        return _Node("map", entries, file, line)
    if tag == "list":
        return _Node("list", [_convert(item, file) for item in tree["items"]], file, line)
    value = {"null": None, "bool": tree.get("value"), "int": None, "float": tree.get("value"),
             "text": tree.get("value")}[tag]
    if tag == "int":
        value = int(tree["value"])
    return _Node(tag, value, file, line)


def _too_large(shown, size):
    """The refusal of a project YAML file of ``size`` bytes, over the bound."""
    hint = ("move sections or entries into fragment files in a `config-paths` directory"
            if shown == PROJECT_FILE else "split it into smaller files")
    return ProjectError(
        f"{shown}: PROJECT_YAML_TOO_LARGE: the file is {size} bytes, over the limit of "
        f"{_YAML_LIMIT} bytes ({_YAML_LIMIT // 1024} KiB) for one project YAML file; "
        f"{hint}, each within the same limit"
    )


def _read_yaml(root, path):
    """The located tree of one YAML file; ``path`` is relative to ``root``."""
    shown = path.as_posix()
    try:
        # Refuse pipes, devices, etc. without blocking on their open or read.
        with os.fdopen(os.open(root / path, os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ProjectError(f"{shown} must be a regular file")
            raw = stream.read(_YAML_LIMIT + 1)
        if len(raw) > _YAML_LIMIT:
            raise _too_large(shown, max(info.st_size, len(raw)))
        raw.decode("utf-8")
    except UnicodeError:
        raise ProjectError(f"{shown}: YAML must be UTF-8") from None
    except OSError:
        raise ProjectError(f"{shown}: cannot read the file") from None
    if not raw.strip():
        raise ProjectError(f"{shown}:1: the file is empty")
    result = local._native((["project-yaml"], raw), capture=True, diagnostic=True)
    if result.returncode == 2:
        match = re.fullmatch(
            rb"rflow: ([A-Z][A-Z_0-9]{0,63})(?: at line ([0-9]{1,6}), column ([0-9]{1,6}))?"
            rb"(?: \(first at line ([0-9]{1,6}), column [0-9]{1,6}\))?\n",
            result.stderr,
        )
        if not match:
            raise ProjectError(f"{shown}: the YAML is refused")
        line = f":{int(match[2])}" if match[2] else ""
        first = f" (first at line {int(match[4])})" if match[4] else ""
        code = match[1].decode()
        if code == "PROJECT_YAML_TOO_LARGE":
            raise _too_large(shown, len(raw))
        hint = ""
        if code == "YAML_AMBIGUOUS_SCALAR" and match[2]:
            hint = _ambiguous_hint(raw, int(match[2]), int(match[3]))
        raise ProjectError(f"{shown}{line}: {code}{first}{hint}")
    if result.returncode != 0:
        raise local.LocalCommandError("project YAML reading did not complete safely")
    try:
        report = json.loads(result.stdout)
        node = _convert(report["root"], shown)
    except (ValueError, KeyError, TypeError, RecursionError):
        raise local.LocalCommandError("invalid project YAML response") from None
    if node.kind != "map":
        raise ProjectError(f"{shown}:{node.line}: the document must be a mapping")
    return node


def _ambiguous_hint(raw, line, column):
    """What a ``YAML_AMBIGUOUS_SCALAR`` refusal names: the key and the plain
    value at 1-based ``line`` and ``column`` of ``raw``, and the value
    quoted; empty when the text there is not a plain value."""
    lines = raw.decode("utf-8").splitlines()
    if not 1 <= line <= len(lines) or not 1 <= column <= len(lines[line - 1]):
        return ""
    text = lines[line - 1]
    value = re.match(r"[^\s,\]\}#]+(?: +[^\s,\]\}#]+)*", text[column - 1:])
    if value is None or value[0][0] in "\"'":
        return ""
    value = value[0]
    key = re.search(r"([^\s{},\[\]:#]+)\s*:\s*$", text[:column - 1])
    quoted = json.dumps(value)
    kind = "a date" if value[0].isdigit() else "a boolean"
    if key is None:
        return f": the plain value {value} reads as {kind} in YAML; quote it as {quoted}"
    return f": {key[1]}: {value} reads as {kind} in YAML; quote it as {key[1]}: {quoted}"


def _fail(node, message):
    raise ProjectError(f"{node.where}: {message}")


def _unsupported(node, path, reason):
    """``GENERATION_UNSUPPORTED``: a generate key the beta does not promise."""
    _fail(node, f"GENERATION_UNSUPPORTED: {path} is not supported; {reason}")


def _map(node, path, keys=None):
    if node.kind != "map":
        _fail(node, f"{path} must be a mapping")
    if keys is not None:
        for key, (child, line) in node.value.items():
            if key not in keys:
                raise ProjectError(f"{child.file}:{line}: unknown key {_join(path, key)}")
    return node.value


def _join(path, key):
    return f"{path}.{key}" if path else key


def _text(node, path, pattern=None):
    if node.kind != "text" or not node.value or (pattern and not pattern.fullmatch(node.value)):
        _fail(node, f"{path} must be {'a valid name' if pattern else 'nonempty text'}")
    return node.value


def _names(node, path, pattern=_NAME, choices=None):
    if node.kind != "list":
        _fail(node, f"{path} must be a list")
    values = []
    for item in node.value:
        value = _text(item, path, pattern)
        if choices is not None and value not in choices:
            _fail(item, f"{path} accepts {', '.join(choices)}")
        if value in values:
            _fail(item, f"{path} lists {value} twice")
        values.append(value)
    return values


def _roles(node, path):
    """Role names as the engine reads them: `_ROLES` or `maintenance:KIND`."""
    values = _names(node, path, re.compile(r"[a-z][a-z0-9_.:-]{0,127}"))
    for item, value in zip(node.value, values):
        kind = value.partition("maintenance:")[2] if value.startswith("maintenance:") else None
        if value not in _ROLES and kind not in _MAINTENANCE_KINDS:
            _fail(item, f"{path} accepts {', '.join(_ROLES)} or maintenance:KIND "
                        f"({', '.join(_MAINTENANCE_KINDS)})")
    return values


def _check_secrets(node, path=""):
    """Refuse a literal password or a URL holding one, anywhere."""
    if node.kind == "map":
        for key, (child, _) in node.value.items():
            if key.lower() in ("password", "passwd", "secret", "token") and child.kind != "map":
                _fail(child, f"{_join(path, key)} must be a reference such as "
                      "{env: NAME} or {file: PATH}, not a literal value")
            _check_secrets(child, _join(path, key))
    elif node.kind == "list":
        for item in node.value:
            _check_secrets(item, path)
    elif node.kind == "text" and (
        _URL_PASSWORD.match(node.value) or _KEYWORD_PASSWORD.search(node.value)
    ):
        _fail(node, f"{path} holds a password; use password: {{file: PATH}} or {{env: NAME}}")


def _secret(node, path, many=False):
    """A secret reference, returned as the reference itself."""
    fields = _map(node, path, ("env", "file"))
    if len(fields) != 1:
        _fail(node, f"{path} must be {{env: NAME}} or {{file: PATH}}")
    ((kind, (child, _)),) = fields.items()
    if kind == "file":
        return {"file": _text(child, _join(path, "file"))}
    if many and child.kind == "list":
        names = _names(child, _join(path, "env"), _ENV_NAME)
        if not names:
            _fail(child, f"{path}.env must name a variable")
        return {"env": names}
    return {"env": _text(child, _join(path, "env"), _ENV_NAME)}


def _relative(node, path, root):
    text = _text(node, path)
    candidate = Path(text)
    if candidate.is_absolute() or ".." in candidate.parts:
        _fail(node, f"{path} must be a path inside the project")
    return candidate


def _paths(node, path, root):
    if node.kind != "list" or not node.value:
        _fail(node, f"{path} must be a nonempty list of directories")
    return [_relative(item, path, root) for item in node.value]


# --- reading and merging -----------------------------------------------------


def find_root(start):
    """The nearest directory at or above ``start`` holding the project file."""
    current = Path(start).resolve()
    for candidate in (current, *current.parents):
        if (candidate / PROJECT_FILE).is_file():
            return candidate
    raise ProjectError(f"no {PROJECT_FILE} in {current} or any parent directory")


def _merge(into, node, path=""):
    """Merge fragment ``node`` into ``into``: a key set twice is refused."""
    for key, (child, line) in node.value.items():
        if key in into.value:
            first, first_line = into.value[key]
            if first.kind == "map" and child.kind == "map":
                _merge(first, child, _join(path, key))
                continue
            raise ProjectError(
                f"{child.file}:{line}: {_join(path, key)} is also defined at "
                f"{first.file}:{first_line}; define each key once"
            )
        into.value[key] = (child, line)


def _fragments(root, document, warnings):
    """The project file merged with its fragments and targets file."""
    paths = (
        _paths(document.value["config-paths"][0], "config-paths", root)
        if "config-paths" in document.value else None
    )
    files = []
    for directory in paths or [Path("config")]:
        full = root / directory
        if not full.is_dir():
            if paths is not None:
                raise ProjectError(f"{PROJECT_FILE}: config path {directory.as_posix()} is not a directory")
            continue
        files.extend(
            directory / name for name in sorted(os.listdir(full))
            if name.endswith((".yml", ".yaml")) and (full / name).is_file()
        )
    merged = _Node("map", dict(document.value), document.file, document.line)
    for relative in files:
        fragment = _read_yaml(root, relative)
        _map(fragment, "", _FRAGMENT_KEYS)
        _merge(merged, fragment)
    if "targets-file" in merged.value:
        node = merged.value["targets-file"][0]
        relative = _relative(node, "targets-file", root)
        if (root / relative).is_file():
            fragment = _read_yaml(root, relative)
            _map(fragment, "", ("targets",))
            files.append(relative)
            _merge(merged, fragment)
        else:
            warnings.append({"code": "TARGETS_FILE_MISSING", "file": relative.as_posix(),
                             "source": node.where})
    return merged, [path.as_posix() for path in files]


# --- settings ----------------------------------------------------------------


def _set(tree, path, leaf):
    parts = path.split(".")
    for part in parts[:-1]:
        tree = tree.setdefault(part, {})
    tree[parts[-1]] = leaf


def _lookup(document, path):
    """The located node at a fixed settings path, or None."""
    node = document
    for part in path.split("."):
        if node.kind != "map" or part not in node.value:
            return None
        node = node.value[part][0]
    return node


def _value(node, path, kind, choices=None):
    if kind == "bool":
        if node.kind != "bool":
            _fail(node, f"{path} must be true or false")
        return node.value
    if kind == "int":
        if node.kind != "int" or node.value < 1:
            _fail(node, f"{path} must be a positive integer")
        return node.value
    if kind == "count":
        if node.kind != "int" or node.value < 0:
            _fail(node, f"{path} must be a non-negative integer")
        return node.value
    if kind == "duration":
        if node.kind != "text" or not _DURATION.fullmatch(node.value):
            _fail(node, f"{path} must be forever or a duration such as 90d, 24h or 2y")
        return node.value
    if kind == "auto|bool":
        if not (node.kind == "bool" or (node.kind == "text" and node.value == "auto")):
            _fail(node, f"{path} must be auto, true or false")
        return node.value
    if kind == "run|job|dataset list":
        values = _names(node, path, choices=_LINEAGE_EVENTS)
        if not values:
            _fail(node, f"{path} must name at least one event family")
        return values
    if kind == "paths":
        return [item.as_posix() for item in _paths(node, path, None)]
    if kind == "name":
        return _text(node, path, _NAME)
    if kind == "path":
        return _relative(node, path, None).as_posix()
    options = kind.split("|")
    if node.kind != "text" or node.value not in options:
        _fail(node, f"{path} accepts {', '.join(options)}")
    return node.value


def _check_shape(document):
    """Refuse every key the settings tables do not name."""
    fixed = {}
    named = {"targets", "destinations", "flows.settings", "generate.overrides", "workers.profiles",
             "workers.groups", "workers.routes", "schedules", "triggers",
             "sensors.settings",
             # Recovery evaluators.
             "recovery.settings",
             # Partition domains.
             "partitions", "limits",
             # Lineage imports.
             "lineage.imports"}
    for path, reason in _UNSUPPORTED.items():
        node = _lookup(document, f"generate.{path}")
        if node is not None:
            _unsupported(node, f"generate.{path}", reason)
    for path in (*(row[0] for row in SETTINGS), *named):
        parts = path.split(".")
        for depth in range(len(parts)):
            fixed.setdefault(".".join(parts[:depth]), set()).add(parts[depth])
    fixed[""] |= {"version", "name"}

    def walk(node, path):
        if path in named or path not in fixed:
            return
        for key, (child, _) in _map(node, path, fixed[path]).items():
            sub = _join(path, key)
            if sub in fixed or sub in named:
                if child.kind != "map":
                    _fail(child, f"{sub} must be a mapping")
                walk(child, sub)

    walk(document, "")


def _destinations(document):
    out, kinds = {}, {}
    node = _lookup(document, "destinations")
    if node is None:
        return out, kinds
    for name, (entry, line) in _map(node, "destinations").items():
        path = f"destinations.{name}"
        if not _NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name")
        fields = _map(entry, path, [field for field, *_ in DESTINATION_FIELDS])
        resolved = {}
        for field, kind, _default_value, _ in DESTINATION_FIELDS:
            if field not in fields:
                if field in ("kind", "location"):
                    _fail(entry, f"{path} needs {field}")
                resolved[field] = _default(None)
                continue
            child = fields[field][0]
            if field == "credentials":
                resolved[field] = _leaf(_secret(child, f"{path}.credentials", many=True),
                                        "explicit", child.where)
            elif field == "kind":
                resolved[field] = _leaf(_value(child, f"{path}.kind", kind), "explicit", child.where)
            else:
                resolved[field] = _leaf(_text(child, f"{path}.{field}"), "explicit", child.where)
        kinds.setdefault(resolved["kind"]["value"], []).append((name, entry.file, line))
        out[name] = resolved
    history = kinds.get("history", [])
    if len(history) > 1:
        (_, file, line), (name, *_rest) = history[1], history[0]
        raise ProjectError(f"{file}:{line}: a project declares at most one history destination; "
                           f"{name} is one")
    return out, kinds


def _imports(document):
    """The ``lineage.imports`` map: each import's fields, as leaves."""
    out = {}
    node = _lookup(document, "lineage.imports")
    if node is None:
        return out
    for name, (entry, line) in _map(node, "lineage.imports").items():
        path = f"lineage.imports.{name}"
        if not _NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name")
        if entry.kind != "map":
            _fail(entry, f"{path} must be a mapping")
        fields = _map(entry, path, [field for field, *_ in IMPORT_FIELDS])
        resolved = {}
        for field, *_ in IMPORT_FIELDS:
            if field not in fields:
                if field == "location":
                    _fail(entry, f"{path} needs location")
                resolved[field] = _default(None)
                continue
            child = fields[field][0]
            if field == "credentials":
                resolved[field] = _leaf(_secret(child, f"{path}.credentials", many=True),
                                        "explicit", child.where)
            else:
                resolved[field] = _leaf(_text(child, f"{path}.{field}"), "explicit", child.where)
        out[name] = resolved
    return out


def _import_values(imports, root):
    """The applied ``lineage.imports``, as values of the ``generation``
    resource: each import's location, and the absolute ``directory`` or the
    ``s3`` value (bucket, prefix, endpoint, region, credentials reference)
    the ``lineage.import`` maintenance job reads."""
    values = []
    for name, fields in sorted(imports.items()):
        path = f"lineage.imports.{name}"
        location = fields["location"]
        values.append(_entry(f"imports.{name}.location", location))
        if location["value"].startswith("s3://"):
            values.append(_entry(f"imports.{name}.s3",
                                 _leaf(_s3_location(path, fields, root), "derived",
                                       location["source"])))
            continue
        for field in ("endpoint", "region", "credentials"):
            if fields[field]["value"] is not None:
                raise ProjectError(f"{fields[field]['source']}: {path}.{field} applies only "
                                   "to an s3:// location")
        if "://" in location["value"]:
            raise ProjectError(f"{location['source']}: {path}.location must be a local "
                               "directory or an s3:// location")
        directory = os.path.normpath(os.path.join(os.path.abspath(root), location["value"]))
        values.append(_entry(f"imports.{name}.directory",
                             _leaf(directory, "derived", location["source"])))
    return values


def _backend(node, path):
    fields = _map(node, path, ("sqlite", "postgres", "profile"))
    if len(fields) != 1:
        _fail(node, f"{path} must be one of {{sqlite: PATH}}, {{postgres: ...}} or {{profile: NAME}}")
    ((kind, (child, _)),) = fields.items()
    if kind == "sqlite":
        return "sqlite", {"sqlite": _text(child, f"{path}.sqlite")}
    if kind == "profile":
        return "profile", {"profile": _text(child, f"{path}.profile", _NAME)}
    postgres = _map(child, f"{path}.postgres", ("url", "schema", "password", "create-schema"))
    if "url" not in postgres:
        _fail(child, f"{path}.postgres needs url")
    value = {"url": _text(postgres["url"][0], f"{path}.postgres.url")}
    if "schema" in postgres:
        value["schema"] = _text(postgres["schema"][0], f"{path}.postgres.schema", _NAME)
    if "password" in postgres:
        value["password"] = _secret(postgres["password"][0], f"{path}.postgres.password")
    # Opt-in: `rflow run --apply` creates a missing schema. Shown only when set.
    if "create-schema" in postgres:
        value["create-schema"] = _value(postgres["create-schema"][0],
                                        f"{path}.postgres.create-schema", "bool")
    return "postgres", {"postgres": value}


def _artifacts(node, path):
    fields = _map(node, path, ("local", "s3"))
    if len(fields) != 1:
        _fail(node, f"{path} must be {{local: PATH}} or {{s3: ...}}")
    ((kind, (child, _)),) = fields.items()
    if kind == "local":
        return {"local": _text(child, f"{path}.local")}
    s3 = _map(child, f"{path}.s3", ("bucket", "prefix", "region", "endpoint", "credentials"))
    if "bucket" not in s3:
        _fail(child, f"{path}.s3 needs bucket")
    value = {}
    for field in ("bucket", "prefix", "region", "endpoint"):
        if field in s3:
            value[field] = _text(s3[field][0], f"{path}.s3.{field}")
    if "credentials" in s3:
        value["credentials"] = _secret(s3["credentials"][0], f"{path}.s3.credentials", many=True)
    return {"s3": value}


def _targets(document, name_leaf, warnings):
    out = {}
    node = _lookup(document, "targets")
    if node is None:
        return out
    for name, (entry, line) in _map(node, "targets").items():
        path = f"targets.{name}"
        if not _NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name")
        fields = _map(entry, path, [field for field, *_ in TARGET_FIELDS])
        if "backend" not in fields:
            _fail(entry, f"{path} needs backend")
        backend_node = fields["backend"][0]
        kind, backend = _backend(backend_node, f"{path}.backend")
        resolved = {"backend": _leaf(backend, "explicit", backend_node.where)}
        if "artifacts" in fields:
            child = fields["artifacts"][0]
            resolved["artifacts"] = _leaf(_artifacts(child, f"{path}.artifacts"), "explicit", child.where)
        else:
            resolved["artifacts"] = _default(None)
        if "namespace" in fields:
            resolved["namespace"] = _explicit_value(fields["namespace"][0], f"{path}.namespace", "name")
        else:
            resolved["namespace"] = _leaf(name_leaf["value"], "derived", name_leaf["source"])
        if "auto-maintenance" in fields:
            resolved["auto-maintenance"] = _explicit_value(
                fields["auto-maintenance"][0], f"{path}.auto-maintenance", "bool")
        else:
            # A {profile: NAME} target's backend is read only when it is used.
            resolved["auto-maintenance"] = _leaf(
                {"sqlite": False, "postgres": True}.get(kind), "derived", backend_node.where)
        _target_roles(fields, kind, backend, path, resolved, warnings)
        out[name] = resolved
    return out


def _target_roles(fields, kind, backend, path, resolved, warnings):
    """``roles`` and ``role-prefix`` of one target."""
    if "roles" in fields:
        resolved["roles"] = _explicit_value(fields["roles"][0], f"{path}.roles", "bool")
    else:
        resolved["roles"] = _default(False)
    if "role-prefix" in fields:
        child = fields["role-prefix"][0]
        resolved["role-prefix"] = _leaf(_text(child, f"{path}.role-prefix", _ROLE_PREFIX),
                                        "explicit", child.where)
    elif kind == "postgres" and "schema" in backend["postgres"]:
        resolved["role-prefix"] = _leaf(backend["postgres"]["schema"], "derived",
                                        fields["backend"][0].where)
    else:
        resolved["role-prefix"] = _default(None)
    given = [field for field in ("roles", "role-prefix") if field in fields]
    if kind == "profile" and given:
        _fail(fields[given[0]][0], f"{path}.{given[0]}: a {{profile: NAME}} target takes its "
              "roles setting from the backend profile (`roles`, `role_prefix`)")
    if kind == "sqlite" and given:
        warnings.append({"code": "ROLES_IGNORED", "target": path.removeprefix("targets."),
                         "message": "group roles are a PostgreSQL setting; this SQLite target "
                         "ignores roles and role-prefix"})
    if kind == "postgres" and resolved["roles"]["value"] \
            and not _ROLE_PREFIX.fullmatch(resolved["role-prefix"]["value"] or ""):
        _fail(fields["backend"][0], f"{path}: the schema is too long to be the roles' prefix; "
              "set role-prefix")


def _explicit_value(node, path, kind):
    return _leaf(_value(node, path, kind), "explicit", node.where)


def _settings(document, root, warnings):
    """Every setting with its effective value, origin and source."""
    _check_shape(document)
    _check_secrets(document)
    settings = {}
    fields = document.value
    version = fields.get("version", (None,))[0]
    if version is None:
        raise ProjectError(f"{PROJECT_FILE}:1: version is required")
    if version.kind != "int" or version.value != 1:
        _fail(version, "version must be 1")
    settings["version"] = _explicit(version)
    if "name" not in fields:
        raise ProjectError(f"{PROJECT_FILE}:1: name is required")
    settings["name"] = _explicit_value(fields["name"][0], "name", "name")

    destinations, kinds = _destinations(document)
    targets = _targets(document, settings["name"], warnings)
    settings["destinations"] = destinations
    settings["imports"] = _imports(document)
    settings["targets"] = targets
    for path, kind, default, _ in SETTINGS:
        node = _lookup(document, path)
        if node is not None:
            leaf = _explicit_value(node, path, kind)
        elif path == "default-target":
            leaf = _default(None)
            if len(targets) == 1:
                (only,) = targets
                leaf = _leaf(only, "derived", _lookup(document, f"targets.{only}").where)
        elif default != "derived":
            leaf = _default(default)
        else:  # retention.runs.failed.keep-for
            base = _lookup(document, "retention.runs.keep-for")
            leaf = (_leaf(base.value, "derived", base.where) if base is not None
                    else _leaf("forever", "derived", "builtin"))
        if path in _AUTO_DESTINATION and leaf["value"] == "auto":
            declared = kinds.get(_AUTO_DESTINATION[path], [])
            source = f"{declared[0][1]}:{declared[0][2]}" if declared else (
                node.where if node is not None else "builtin")
            leaf = _leaf(bool(declared), "derived", source)
        _set(settings, path, leaf)
    target = settings["default-target"]
    if target["value"] is not None and target["value"] not in targets:
        _fail(_lookup(document, "default-target"), f"default-target names no target {target['value']}")
    return settings, kinds


def _workers(document, settings, tasks, destinations):
    workers = {"groups": {}, "profiles": {}, "routes": {"groups": {}}}
    groups = _lookup(document, "workers.groups")
    for name, (entry, line) in (_map(groups, "workers.groups").items() if groups else ()):
        path = f"workers.groups.{name}"
        if not _NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name")
        fields = _map(entry, path, ("tasks",))
        if "tasks" not in fields:
            _fail(entry, f"{path} needs tasks")
        listed = _names(fields["tasks"][0], f"{path}.tasks", re.compile(r"[A-Za-z0-9_.-]{1,512}"))
        for task, item in zip(listed, fields["tasks"][0].value):
            if task not in tasks:
                _fail(item, f"{path}.tasks names no task {task}; use FLOW.TASK")
        workers["groups"][name] = {"tasks": _leaf(listed, "explicit", fields["tasks"][0].where)}
    routes = _lookup(document, "workers.routes")
    if routes is not None:
        route_fields = _map(routes, "workers.routes", ("groups",))
        if "groups" in route_fields:
            for name, (entry, line) in _map(route_fields["groups"][0], "workers.routes.groups").items():
                path = f"workers.routes.groups.{name}"
                if name not in workers["groups"]:
                    raise ProjectError(f"{entry.file}:{line}: {path} names no group in workers.groups")
                fields = _map(entry, path, ("pools", "queues"))
                workers["routes"]["groups"][name] = {
                    field: (_leaf(_names(fields[field][0], f"{path}.{field}"), "explicit",
                                  fields[field][0].where)
                            if field in fields else _default([]))
                    for field in ("pools", "queues")
                }
    profiles = _lookup(document, "workers.profiles")
    max_items = settings["maintenance"]["max-items"]
    for name, (entry, line) in (_map(profiles, "workers.profiles").items() if profiles else ()):
        path = f"workers.profiles.{name}"
        if not _NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name")
        fields = _map(entry, path, {field.split(".")[0] for field, *_ in PROFILE_FIELDS})
        bounds = _map(fields["bounds"][0], f"{path}.bounds",
                      [field[7:] for field, *_ in PROFILE_FIELDS if field.startswith("bounds.")]
                      ) if "bounds" in fields else {}
        resolved = {}
        for field, kind, default, _ in PROFILE_FIELDS:
            node = (bounds.get(field[7:], (None,))[0] if field.startswith("bounds.")
                    else fields.get(field, (None,))[0])
            full = f"{path}.{field}"
            if node is None:
                leaf = (_leaf(max_items["value"], "derived", max_items["source"])
                        if default == "derived" else _default(default))
            elif field == "roles":
                leaf = _leaf(_roles(node, full), "explicit", node.where)
                if not leaf["value"]:
                    _fail(node, f"{full} must name at least one role")
            elif kind == "names":
                leaf = _leaf(_names(node, full), "explicit", node.where)
                if field == "destinations":
                    for item in node.value:
                        if item.value not in destinations:
                            _fail(item, f"{full} names no destination {item.value}")
            elif kind == "groups/tasks":
                selector = _map(node, full, ("groups", "tasks"))
                value = {"groups": [], "tasks": []}
                for key, (child, _) in selector.items():
                    value[key] = _names(child, f"{full}.{key}", re.compile(r"[A-Za-z0-9_.-]{1,512}"))
                    known = workers["groups"] if key == "groups" else tasks
                    for item in child.value:
                        if item.value not in known:
                            _fail(item, f"{full}.{key} names no {key[:-1]} {item.value}")
                leaf = _leaf(value, "explicit", node.where)
            else:
                leaf = _explicit_value(node, full, kind)
            _set(resolved, field, leaf)
        workers["profiles"][name] = resolved
    return workers


# --- flows -------------------------------------------------------------------


def _decorators(tree):
    """Task name -> the ``task`` call (or name) that declares it."""
    found, functions = {}, {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            functions[node.name] = node
            if len(node.decorator_list) == 1 and local._task_decorator(node.decorator_list[0]):
                found[node.name] = (node.decorator_list[0], node)
            continue
        backed = local._backing_statement(node)
        if backed is None:
            continue
        name, (function, kind, call) = backed
        if kind == "bind" and function in functions and functions[function].decorator_list:
            found[name] = (functions[function].decorator_list[0], node)
        elif kind != "bind":
            found[name] = (call.func if isinstance(call.func, ast.Call) else None, node)
    return found


def _retry(policy):
    if policy is None:
        return None
    return {"delay_ms": policy["delay_ms"], "max_retries": policy.get("max_retries", 1),
            "backoff": policy.get("backoff", "fixed"),
            "max_delay_ms": policy.get("max_delay_ms"), "jitter": policy.get("jitter", 0.0)}


def _task_values(entry, explicit, where):
    """The effective task-level values; ``explicit`` maps a field to its line."""
    values = {
        "loss_policy": entry.get("loss_policy", "hold"),
        "queue": "default",
        "trigger_rule": entry.get("trigger_rule", "all_success"),
        "retry": _retry(entry.get("retry")),
        "deadline_at_ms": entry.get("deadline_at_ms"),
        "attempt_timeout_ms": None,
    }
    return {
        field: (_leaf(value, "explicit", f"{where}:{explicit[field]}") if field in explicit
                else _default(value))
        for field, value in values.items()
    }


def _python_flow(root, relative, groups_out, task_groups_out=None):
    shown = relative.as_posix()
    try:
        source = local._read_source(root / relative)
        tree, _ = local._parse_source(source)
        tasks = {}
        eligibility = {}
        _, tasks = local._plan(
            source, allow_deferral=True, structure_out={}, open_scope_out=[],
            eligibility_out=eligibility,
        )
        for task, declared in eligibility.items():
            groups_out.update(declared.get("groups", ()))
            if task_groups_out is not None:
                task_groups_out[task] = set(declared.get("groups", ()))
    except OSError:
        raise ProjectError(f"{shown}: cannot read the flow") from None
    except ValueError as exc:
        message = str(exc)
        if message == "local source needs at least one @task function":
            return None
        match = re.match(r"line ([0-9]+): (.*)\Z", message, re.DOTALL)
        if match:
            raise ProjectError(f"{shown}:{match[1]}: {match[2]}") from None
        raise ProjectError(f"{shown}: {message}") from None
    declared = _decorators(tree)
    assets = _asset_orders(tree)
    out = {}
    for name in sorted(tasks):
        decorator, statement = declared.get(name, (None, None))
        explicit = {}
        keywords = decorator.keywords if isinstance(decorator, ast.Call) else ()
        lines = {}
        for keyword in keywords:
            if keyword.arg in ("loss_policy", "trigger_rule", "retry", "deadline_at_ms"):
                explicit[keyword.arg] = keyword.lineno
            if keyword.arg in ("order", "gate"):
                lines[keyword.arg] = _order_lines(keyword)
        line = statement.lineno if statement is not None else 1
        out[name] = {"source": f"{shown}:{line}", **_task_values(tasks[name], explicit, shown)}
        source = next((assets[key] for key in tasks[name].get("assets", ()) if key in assets),
                      None)
        _declared_order(out[name], tasks[name], lines, source, shown, line)
    return out


def _limit_calls(root, relative):
    """The ``limit("NAME")`` calls of a Python flow file with a literal name:
    ``{FUNCTION: [(NAME, line)]}`` by the module-level function the call is
    written in. ``limit`` is the name imported from ``rflow.local``, or the
    attribute ``local.limit``."""
    try:
        tree, _ = local._parse_source(local._read_source(root / relative))
    except (OSError, ValueError):
        return {}
    imported = any(
        isinstance(node, ast.ImportFrom) and node.module == "rflow.local"
        and any(alias.name == "limit" and alias.asname is None for alias in node.names)
        for node in tree.body
    )
    out = {}
    for function in tree.body:
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(function):
            if not (isinstance(node, ast.Call) and len(node.args) == 1 and not node.keywords
                    and isinstance(node.args[0], ast.Constant)
                    and type(node.args[0].value) is str):
                continue
            called = node.func
            if (imported and isinstance(called, ast.Name) and called.id == "limit") or (
                isinstance(called, ast.Attribute) and called.attr == "limit"
                and isinstance(called.value, (ast.Name, ast.Attribute))
                and (called.value.id if isinstance(called.value, ast.Name)
                     else called.value.attr) == "local"
            ):
                out.setdefault(function.name, []).append((node.args[0].value, node.lineno))
    return out


def _limit_checks(calls, limits, groups):
    """Refuse a ``limit("NAME")`` call no run could make: ``LIMIT_NOT_HELD``
    when the limit does not select the calling task, ``LIMIT_SHARED`` when
    its ``slots`` is not 1. ``calls`` maps each Python flow file to
    ``(members, {FUNCTION: [(NAME, line)]})`` with ``members`` the
    ``{FUNCTION: (FLOW.TASK, code groups)}`` of its task functions; a call
    in another function of the file must suit one of the file's tasks."""
    def selects(name, member, code_groups):
        limit = limits[name]
        if member in limit["tasks"]["value"]:
            return True
        return any(
            group in code_groups or member in groups.get(group, {}).get("tasks", {}).get("value", ())
            for group in limit["groups"]["value"]
        )

    for file, (members, found) in sorted(calls.items()):
        for function, listed in sorted(found.items()):
            for name, line in listed:
                where = f"{file}:{line}"
                if function in members:
                    candidates = [members[function]]
                else:
                    candidates = list(members.values())
                if name not in limits or not any(
                    selects(name, member, code_groups) for member, code_groups in candidates
                ):
                    if function in members:
                        task = members[function][0]
                        why = (f"task {task} is not a member of limits.{name}; add {task} to "
                               f"limits.{name}.tasks, or one of its groups to "
                               f"limits.{name}.groups")
                    else:
                        why = (f"no task of {file} is a member of limits.{name}; add the task "
                               f"that makes this call to limits.{name}.tasks")
                    raise ProjectError(
                        f"{where}: LIMIT_NOT_HELD: limit({name!r}) is called here, but {why}")
                if limits[name]["slots"]["value"] != 1:
                    raise ProjectError(
                        f"{where}: LIMIT_SHARED: limit({name!r}) is called here, but limits.{name} "
                        f"admits more than one task at a time (slots: "
                        f"{limits[name]['slots']['value'] or 'unset'}); a task paces its own calls "
                        f"only under a limit with slots: 1"
                    )


def _order_lines(keyword):
    """``(line of the keyword, {field: line})`` of ``order=`` or ``gate=``."""
    value = keyword.value
    fields = {}
    if isinstance(value, ast.Dict):
        fields = {key.value: key.lineno for key in value.keys
                  if isinstance(key, ast.Constant) and type(key.value) is str}
    return keyword.lineno, fields


def _asset_orders(tree):
    """Asset key -> the lines of its ``asset(..., order=...)`` declaration."""
    out = {}
    for node in tree.body:
        if not (isinstance(node, ast.Assign) and isinstance(node.value, ast.Call)
                and isinstance(node.value.func, ast.Name) and node.value.func.id == "asset"
                and node.value.args and isinstance(node.value.args[0], ast.Constant)):
            continue
        for keyword in node.value.keywords:
            if keyword.arg == "order":
                out[node.value.args[0].value] = _order_lines(keyword)
    return out


def _declared_order(values, entry, lines, asset, shown, line):
    """Add a task's ``order`` (one leaf per field) and ``gate`` values.

    ``entry`` is the planned task, ``lines`` the lines of its own
    ``order``/``gate`` declarations and ``asset`` those of the asset order
    it takes. A field is explicit where declared (the task's own wins),
    derived for a stream named after the asset, and defaulted otherwise;
    `stream` and `start` without a declaration are derived later, from the
    flow's name and its schedules (``_order_settings``)."""
    if "gate" in entry:
        at = lines.get("gate", (line, {}))[0]
        values["gate"] = _leaf(entry["gate"], "explicit", f"{shown}:{at}")
    if "order" not in entry:
        return
    own = lines.get("order", (line, {}))[1]
    inherited = asset[1] if asset is not None else {}
    order = {}
    for field in _order.FIELDS:
        if field == "group":
            continue
        value = entry["order"].get(field)
        if field in own:
            order[field] = _leaf(value, "explicit", f"{shown}:{own[field]}")
        elif field in inherited:
            order[field] = _leaf(value, "explicit", f"{shown}:{inherited[field]}")
        elif field == "stream" and value is not None:
            at = asset[0] if asset is not None else line
            order[field] = _leaf(value, "derived", f"{shown}:{at}")
        elif field in _order.DEFAULTS:
            order[field] = _default(value)
        else:
            order[field] = None  # Derived by _order_settings.
    values["order"] = order


def _sensor_every(text):
    """Whether ``text`` is a sensor interval: a duration of at least 60s."""
    return bool(_SENSOR_INTERVAL.fullmatch(text)) and int(text[:-1]) * _UNITS[text[-1]] >= 60


def _sensor_decorator(node):
    """The ``sensor`` or ``sensor(...)`` decorator of a function, if any."""
    return isinstance(node, ast.Name) and node.id == "sensor" or (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id == "sensor"
    )


def _python_sensors(root, relative, base):
    """The ``@sensor`` functions of a Python flow file, ``{name: sensor}``:
    each is the one task of an evaluator flow ``BASE.FUNCTION``."""
    shown = relative.as_posix()
    try:
        tree, _ = local._parse_source(local._read_source(root / relative))
    except OSError:
        raise ProjectError(f"{shown}: cannot read the flow") from None
    except ValueError as exc:
        raise ProjectError(f"{shown}: {exc}") from None
    out = {}
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        marks = [d for d in node.decorator_list if _sensor_decorator(d)]
        if not marks:
            continue
        where = f"{shown}:{node.lineno}"
        if isinstance(node, ast.AsyncFunctionDef) or len(node.decorator_list) != 1:
            raise ProjectError(f"{where}: a sensor is a synchronous function with only @sensor")
        arguments = node.args
        count = len(arguments.posonlyargs) + len(arguments.args)
        if arguments.kwonlyargs or arguments.vararg or arguments.kwarg or count > 1:
            raise ProjectError(f"{where}: a sensor takes its cursor as its one argument, or none")
        name = f"{base}.{node.name}"
        if len(name.encode("utf-8")) > _SENSOR_NAME_BYTES:
            raise ProjectError(f"{where}: sensor {name} is longer than {_SENSOR_NAME_BYTES} "
                               "bytes; give the function or file a shorter name")
        every = _default("1m")
        mark = marks[0]
        if isinstance(mark, ast.Call):
            if mark.args or any(keyword.arg != "every" for keyword in mark.keywords):
                raise ProjectError(f"{where}: @sensor takes only every=")
            for keyword in mark.keywords:
                value = keyword.value
                if (not isinstance(value, ast.Constant) or type(value.value) is not str
                        or not _sensor_every(value.value)):
                    raise ProjectError(f"{shown}:{value.lineno}: @sensor every must be a literal "
                                       'duration of at least 1m, such as "5m" or "1h"')
                every = _leaf(value.value, "explicit", f"{shown}:{value.lineno}")
        out[name] = {"function": node.name, "every": every, "line": node.lineno}
    return out


def _sensor_flow(shown, line, function):
    """The tasks of a sensor's evaluator flow: its body, retry_safe."""
    values = _task_values({"loss_policy": "retry_safe"}, {}, shown)
    values["loss_policy"] = _leaf("retry_safe", "derived", f"{shown}:{line}")
    return {function: {"source": f"{shown}:{line}", **values}}


# Recovery evaluators.
def _recovery_decorator(node):
    """The ``recovery(...)`` decorator of a function, if any."""
    return isinstance(node, ast.Name) and node.id == "recovery" or (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id == "recovery"
    )


def _python_recoveries(root, relative, base):
    """The ``@recovery`` functions of a Python flow file, ``{name: found}``:
    each is the one task of an evaluator flow ``BASE.FUNCTION`` whose
    selector (``flow``, ``task``, ``reason``) is on the decorator."""
    shown = relative.as_posix()
    try:
        tree, _ = local._parse_source(local._read_source(root / relative))
    except OSError:
        raise ProjectError(f"{shown}: cannot read the flow") from None
    except ValueError as exc:
        raise ProjectError(f"{shown}: {exc}") from None
    out = {}
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        marks = [d for d in node.decorator_list if _recovery_decorator(d)]
        if not marks:
            continue
        where = f"{shown}:{node.lineno}"
        if isinstance(node, ast.AsyncFunctionDef) or len(node.decorator_list) != 1:
            raise ProjectError(f"{where}: a recovery evaluator is a synchronous function with "
                               "only @recovery")
        arguments = node.args
        count = len(arguments.posonlyargs) + len(arguments.args)
        if arguments.kwonlyargs or arguments.vararg or arguments.kwarg or count != 1:
            raise ProjectError(f"{where}: a recovery evaluator takes the hold as its one argument")
        name = f"{base}.{node.name}"
        if len(name.encode("utf-8")) > _SENSOR_NAME_BYTES:
            raise ProjectError(f"{where}: recovery evaluator {name} is longer than "
                               f"{_SENSOR_NAME_BYTES} bytes; give the function or file a "
                               "shorter name")
        mark = marks[0]
        keywords = mark.keywords if isinstance(mark, ast.Call) else []
        if (not isinstance(mark, ast.Call) or mark.args
                or any(keyword.arg not in ("flow", "task", "reason") for keyword in keywords)):
            raise ProjectError(f'{where}: @recovery takes flow=, and optionally task= and '
                               'reason=, such as @recovery(flow="orders", task="load")')
        select = {}
        for keyword in keywords:
            value = keyword.value
            at = f"{shown}:{value.lineno}"
            if keyword.arg == "reason" and isinstance(value, (ast.List, ast.Tuple)):
                items = value.elts
            else:
                items = [value]
            texts = []
            for item in items:
                if not isinstance(item, ast.Constant) or type(item.value) is not str:
                    raise ProjectError(f"{at}: @recovery {keyword.arg} must be a literal string"
                                       + (" or a list of them" if keyword.arg == "reason" else ""))
                texts.append(item.value)
            if keyword.arg == "reason":
                for text in texts:
                    if text not in _HOLD_REASONS:
                        raise ProjectError(f"{at}: @recovery reason accepts "
                                           f"{', '.join(_HOLD_REASONS)}")
                leaf = sorted(set(texts)) if isinstance(value, (ast.List, ast.Tuple)) else texts[0]
            else:
                leaf = texts[0]
                pattern = local._FLOW_NAME if keyword.arg == "flow" else _TASK_NAME
                if not pattern.fullmatch(leaf):
                    raise ProjectError(f"{at}: @recovery {keyword.arg} must name a "
                                       f"{keyword.arg}")
            select[keyword.arg] = _leaf(leaf, "explicit", at)
        if "flow" not in select:
            raise ProjectError(f'{where}: @recovery needs flow=, the flow whose holds it '
                               'evaluates')
        out[name] = {"function": node.name, "select": select, "line": node.lineno}
    return out


def _recoveries(document, flows):
    """Each recovery evaluator (a ``@recovery`` evaluator flow) with its
    effective values: ``flow``, ``select.*`` from the decorator and the
    ``recovery.settings.NAME`` fields, of which ``allow`` is required."""
    node = _lookup(document, "recovery.settings")
    declared = _map(node, "recovery.settings") if node is not None else {}
    evaluators = {name: flow for name, flow in flows.items() if flow["kind"] == "recovery"}
    for name, (entry, line) in declared.items():
        if name not in evaluators:
            raise ProjectError(f"{entry.file}:{line}: recovery.settings.{name} names no "
                               "@recovery function; see `rflow project flows`")
    out = {}
    for name, flow in sorted(evaluators.items()):
        path = f"recovery.settings.{name}"
        if name not in declared:
            raise ProjectError(f"{flow['where']}: recovery evaluator {name} needs "
                               f"{path}.allow, the actions it may take (one or more of "
                               f"{', '.join(_RECOVERY_ACTIONS)})")
        given = _map(declared[name][0], path, [f for f, *_ in RECOVERY_FIELDS])
        if "allow" not in given:
            _fail(declared[name][0], f"{path}.allow is required: list the actions the "
                                     f"evaluator may take ({', '.join(_RECOVERY_ACTIONS)})")
        child = given["allow"][0]
        if child.kind == "text":
            allow = [child.value]
        else:
            allow = _names(child, f"{path}.allow", re.compile(r"[a-z_]{1,64}"))
        if not allow or any(action not in _RECOVERY_ACTIONS for action in allow):
            _fail(child, f"{path}.allow accepts {', '.join(_RECOVERY_ACTIONS)}")
        resolved = {"flow": _leaf(name, "derived", flow["where"]),
                    "select": dict(flow["select"]),
                    "allow": _leaf(allow, "explicit", child.where),
                    "max-actions": _default(1), "after": _default(None),
                    "every": _default("30s"), "paused": _default(None)}
        for field in ("after", "every"):
            if field in given:
                child = given[field][0]
                if child.kind != "text" or not _SENSOR_INTERVAL.fullmatch(child.value):
                    _fail(child, f"{path}.{field} must be a duration such as 30s, 10m or 1h")
                resolved[field] = _leaf(child.value, "explicit", child.where)
        if "max-actions" in given:
            child = given["max-actions"][0]
            if child.kind != "int" or not 1 <= child.value <= _RECOVERY_MAX_ACTIONS:
                _fail(child, f"{path}.max-actions must be a whole number from 1 to "
                             f"{_RECOVERY_MAX_ACTIONS}")
            resolved["max-actions"] = _leaf(child.value, "explicit", child.where)
        if "paused" in given:
            child = given["paused"][0]
            resolved["paused"] = _leaf(_value(child, f"{path}.paused", "bool"), "explicit",
                                       child.where)
        out[name] = resolved
    return out
# End recovery evaluators.


def _yaml_flow(root, relative, document, flow_path):
    shown = relative.as_posix()
    producers = _map(document.value["producers"][0], "producers")
    modules = set()
    lines = {}
    for name, (entry, line) in producers.items():
        fields = entry.value if entry.kind == "map" else {}
        callable_node = fields.get("callable", (None,))[0]
        if callable_node is None or callable_node.kind != "text" or "." not in callable_node.value:
            raise ProjectError(f"{shown}:{line}: producer {name} needs callable MODULE.FUNCTION")
        modules.add((callable_node.value.rpartition(".")[0], callable_node.line))
        lines[name] = (line, {key: key_line for key, (_, key_line) in fields.items()})
    if len({module for module, _ in modules}) != 1:
        raise ProjectError(f"{shown}: every callable must name one implementation module")
    module, module_line = sorted(modules)[0]
    candidates = [relative.parent / Path(*module.split(".")).with_suffix(".py"),
                  flow_path / Path(*module.split(".")).with_suffix(".py")]
    implementation = next((path for path in candidates if (root / path).is_file()), None)
    if implementation is None:
        raise ProjectError(f"{shown}:{module_line}: no implementation module {module}.py beside the YAML")
    try:
        lowered = local._yaml_execution_plan(
            root / implementation, root / relative, allow_deferral=True, engine=True,
        )
    except OSError:
        raise ProjectError(f"{shown}: cannot read the flow") from None
    except ValueError as exc:
        message = str(exc)
        match = re.match(r"(YAML|Python) line ([0-9]+)(?:, column [0-9]+)?: (.*)\Z", message, re.DOTALL)
        if match:
            file = shown if match[1] == "YAML" else implementation.as_posix()
            raise ProjectError(f"{file}:{match[2]}: {match[3]}") from None
        raise ProjectError(f"{shown}: {message}") from None
    out = {}
    orders = {}
    assets = document.value.get("assets", (None,))[0]
    if assets is not None and assets.kind == "map":
        for key, (asset, _) in assets.value.items():
            given = asset.value if asset.kind == "map" else {}
            if "order" in given:
                orders[key] = _yaml_order_lines(given["order"])
    for entry in sorted(lowered["tasks"], key=lambda task: task["name"]):
        line, keys = lines[entry["name"]]
        explicit = {field: keys[field] for field in ("loss_policy", "trigger_rule", "retry", "deadline_at_ms")
                    if field in keys}
        out[entry["name"]] = {"source": f"{shown}:{line}", **_task_values(entry, explicit, shown)}
        fields = producers[entry["name"]][0]
        given = fields.value if fields.kind == "map" else {}
        declared = {field: _yaml_order_lines(given[field]) for field in ("order", "gate")
                    if field in given}
        source = next((orders[key] for key in entry.get("assets", ()) if key in orders), None)
        _declared_order(out[entry["name"]], entry, declared, source, shown, line)
    return out, implementation.as_posix()


def _yaml_order_lines(entry):
    """``(line, {field: line})`` of a YAML ``order:`` or ``gate:`` value."""
    node, line = entry
    fields = ({key: key_line for key, (_, key_line) in node.value.items()}
              if node.kind == "map" else {})
    return line, fields


def _discover(root, flow_paths, explicit_paths, groups_out, limit_calls_out=None):
    """Every flow under the flow paths: ``{name: flow}``, refusing duplicates.
    ``groups_out`` (a set) receives the task groups the flows' code declares;
    ``limit_calls_out`` (a dict) each Python file's literal ``limit`` calls
    with its task functions, as ``_limit_checks`` reads them."""
    flows = {}
    seen = 0
    for flow_path in flow_paths:
        full = root / flow_path
        if not full.is_dir():
            if explicit_paths:
                raise ProjectError(f"{PROJECT_FILE}: flow path {flow_path.as_posix()} is not a directory")
            continue
        found = []
        for directory, subdirectories, files in os.walk(full):
            subdirectories[:] = sorted(
                name for name in subdirectories if not name.startswith((".", "__"))
            )
            for name in sorted(files):
                if name.endswith((".py", ".yaml", ".yml")) and not name.startswith((".", "__")):
                    found.append(Path(directory, name).relative_to(root))
        for relative in sorted(found):
            seen += 1
            if seen > _FLOW_LIMIT:
                raise ProjectError(f"more than {_FLOW_LIMIT} flow files under the flow paths")
            if relative.suffix == ".py":
                inner = relative.relative_to(flow_path).with_suffix("")
                if not all(_FLOW_PART.fullmatch(part) for part in inner.parts):
                    continue
                base = ".".join(inner.parts)
                for sensor, found in _python_sensors(root, relative, base).items():
                    where = f"{relative.as_posix()}:{found['line']}"
                    if sensor in flows:
                        raise ProjectError(
                            f"{where}: sensor {sensor} is also the name of {flows[sensor]['where']}; "
                            "flow names must be unique"
                        )
                    flows[sensor] = {
                        "name": sensor, "kind": "sensor", "file": relative.as_posix(),
                        "where": where, "function": found["function"], "every": found["every"],
                        "tasks": _sensor_flow(relative.as_posix(), found["line"], found["function"]),
                    }
                # A @recovery function is an evaluator flow too.
                for evaluator, found in _python_recoveries(root, relative, base).items():
                    where = f"{relative.as_posix()}:{found['line']}"
                    if evaluator in flows:
                        raise ProjectError(
                            f"{where}: recovery evaluator {evaluator} is also the name of "
                            f"{flows[evaluator]['where']}; flow names must be unique"
                        )
                    flows[evaluator] = {
                        "name": evaluator, "kind": "recovery", "file": relative.as_posix(),
                        "where": where, "function": found["function"],
                        "select": found["select"],
                        "tasks": _sensor_flow(relative.as_posix(), found["line"],
                                              found["function"]),
                    }
                task_groups = {}
                tasks = _python_flow(root, relative, groups_out, task_groups)
                if limit_calls_out is not None:
                    found = _limit_calls(root, relative)
                    if found:
                        # A sensor or recovery function is the one task of
                        # its own evaluator flow.
                        members = {
                            entry["function"]: (f"{flow}.{entry['function']}", set())
                            for flow, entry in flows.items()
                            if entry["file"] == relative.as_posix() and "function" in entry
                        }
                        members.update({
                            task: (f"{base}.{task}", task_groups.get(task, set()))
                            for task in (tasks or {})
                        })
                        limit_calls_out[relative.as_posix()] = (members, found)
                if tasks is None:
                    continue
                name, kind, implementation, line = base, "python", None, None
            else:
                document = _read_yaml(root, relative)
                if not {"dag_id", "producers"} <= document.value.keys():
                    continue
                dag_id = document.value["dag_id"][0]
                name = _text(dag_id, "dag_id")
                line = dag_id.line
                tasks, implementation = _yaml_flow(root, relative, document, flow_path)
                kind = "yaml"
            where = relative.as_posix() + (f":{line}" if line else "")
            if name in flows:
                raise ProjectError(
                    f"{where}: flow name {name} is also used by {flows[name]['where']}; "
                    "flow names must be unique"
                )
            flows[name] = {"name": name, "kind": kind, "file": relative.as_posix(),
                           "where": where, "tasks": tasks}
            if implementation is not None:
                flows[name]["implementation"] = implementation
    return flows


def _flow_settings(document, flows, config_paths, root):
    node = _lookup(document, "flows.settings")
    declared = _map(node, "flows.settings") if node is not None else {}
    for name, (entry, line) in declared.items():
        if name not in flows:
            raise ProjectError(f"{entry.file}:{line}: flows.settings.{name} names no discovered flow")
    for name, flow in flows.items():
        fields = (_map(declared[name][0], f"flows.settings.{name}",
                       [f for f, *_ in FLOW_FIELDS] + ["backfill", "tasks"])
                  if name in declared else {})
        _backfill_settings(fields, name, flow)
        protect = fields.get("protect", (None,))[0]
        flow["protect"] = (_explicit_value(protect, f"flows.settings.{name}.protect", "bool")
                           if protect is not None else _default(False))
        limit = fields.get("max-active-runs", (None,))[0]
        on_limit = fields.get("on-limit", (None,))[0]
        if limit is not None:
            flow["max-active-runs"] = _explicit_value(
                limit, f"flows.settings.{name}.max-active-runs", "int")
            if limit.value > _MAX_ACTIVE_RUNS:
                _fail(limit, f"flows.settings.{name}.max-active-runs must be at most "
                      f"{_MAX_ACTIVE_RUNS}")
        else:
            flow["max-active-runs"] = _default(None)
        if on_limit is not None:
            if limit is None:
                _fail(on_limit, f"flows.settings.{name}.on-limit applies only with "
                      "max-active-runs; set both, or neither for no limit")
            flow["on-limit"] = _explicit_value(
                on_limit, f"flows.settings.{name}.on-limit", "wait|skip")
        else:
            flow["on-limit"] = _default("wait")
        found = [directory / f"{name}.json" for directory in config_paths
                 if (root / directory / f"{name}.json").is_file()]
        config = fields.get("config", (None,))[0]
        if config is not None:
            if found:
                _fail(config, f"flows.settings.{name}.config and {found[0].as_posix()} both "
                      "configure the flow; keep one")
            flow["config"] = _explicit_value(config, f"flows.settings.{name}.config", "path")
        elif len(found) > 1:
            raise ProjectError(f"{found[1].as_posix()}: also configures {name} "
                               f"({found[0].as_posix()}); keep one")
        elif found:
            flow["config"] = _leaf(found[0].as_posix(), "derived", found[0].as_posix())
        else:
            flow["config"] = _default(None)
        path = flow["config"]["value"]
        if path is not None:
            try:
                from ._local_cli import _read_config
                _read_config(root / path)
            except ValueError as exc:
                raise ProjectError(f"{path}: {exc}") from None


def _order_settings(flows, settings, warnings):
    """Each ordered task's project values: the project file's
    ``flows.settings.F.tasks.T.order`` (``requires``, ``otherwise``,
    ``start``), the derived stream and start, and the plan warnings."""
    for name, flow in flows.items():
        overrides = flow.pop("order-overrides", {})
        for task, node in overrides.items():
            path = f"flows.settings.{name}.tasks.{task}.order"
            order = flow["tasks"][task].get("order")
            if order is None:
                _fail(node, f"{path} applies only to an ordered task: whether a task is "
                      "ordered is its code's (@task(order=...), or order on an asset it produces)")
            try:
                values = _order.overrides(_plain(node))
            except ValueError as exc:
                _fail(node, f"{path}: {exc}")
            lines = _map(node, path)
            for field, value in values.items():
                order[field] = _leaf(value, "explicit", lines[field][0].where)
        if flow["kind"] not in ("python", "yaml"):
            continue
        starts = sorted(
            (_order.start_position(schedule["start"]["value"]), schedule["start"]["source"])
            for schedule in settings["schedules"].values()
            if type(schedule) is dict and "flow" in schedule
            and schedule["flow"]["value"] == name and schedule["start"]["value"] is not None
        )
        ordered = []
        for task, values in sorted(flow["tasks"].items()):
            order = values.get("order")
            if order is None:
                continue
            ordered.append(task)
            if order["stream"] is None:
                order["stream"] = _leaf(f"task:{name}.{task}", "derived", values["source"])
            if order["start"] is None:
                # Without a schedule start the apply that creates the stream
                # sets it to its own time (shown as null here).
                order["start"] = (_leaf(starts[0][0], "derived", starts[0][1]) if starts
                                  else _leaf(None, "derived", "builtin"))
        waiting = [task for task in ordered
                   if flow["tasks"][task]["order"]["otherwise"]["value"] == "wait"]
        if waiting and flow["max-active-runs"]["value"] is not None:
            warnings.append({
                "code": "ORDER_WAIT_WITH_RUN_LIMIT", "flow": name, "tasks": waiting,
                "source": flow["max-active-runs"]["source"],
                "message": (f"flow {name} limits its active runs and {', '.join(waiting)} "
                            "waits for its previous position: a later run waiting there "
                            "holds a slot, so a repair run of a failed position queues "
                            "behind it; raise the limit, or set otherwise: skip or fail"),
            })
        grouped = [task for task in ordered
                   if flow["tasks"][task]["order"]["unit"]["value"] == "group"]
        if grouped:
            warnings.append({
                "code": "ORDER_GROUPED_UNIT", "flow": name, "tasks": grouped,
                "source": flow["tasks"][grouped[0]]["order"]["unit"]["source"],
                "message": (f"{', '.join(grouped)} of flow {name} use unit group: a run "
                            "covering several positions runs once for all of them, only the "
                            "predecessor of its first position is checked, their order is "
                            "the task's own, and none is a successful predecessor until that "
                            "one success is accepted; use unit strict to accept each "
                            "position before the next starts"),
            })
        for evaluator, recovery in sorted(settings["recovery"].items()):
            select = recovery["select"]
            if select["flow"]["value"] != name or "abandon" not in recovery["allow"]["value"]:
                continue
            chosen = [task for task in ordered
                      if ("task" not in select or select["task"]["value"] == task)
                      and flow["tasks"][task]["order"]["otherwise"]["value"] != "wait"]
            if chosen:
                warnings.append({
                    "code": "ORDER_EVALUATOR_MAY_ABANDON", "flow": name, "tasks": chosen,
                    "evaluator": evaluator, "source": recovery["allow"]["source"],
                    "message": (f"recovery evaluator {evaluator} may abandon a held "
                                f"{', '.join(chosen)}; each later position then skips or "
                                "fails as its otherwise says, until a repair"),
                })


def _backfill_settings(fields, name, flow):
    """A flow's automatic backfill block and its task exclusions:
    ``flow["backfill"]`` is the resolved block, or absent."""
    path = f"flows.settings.{name}"
    block = fields.get("backfill", (None,))[0]
    excluded = []
    tasks = fields.get("tasks", (None,))[0]
    if tasks is not None:
        for task, (entry, line) in _map(tasks, f"{path}.tasks").items():
            if task not in flow["tasks"]:
                raise ProjectError(f"{entry.file}:{line}: {path}.tasks.{task} names no task "
                                   f"of flow {name}")
            given = _map(entry, f"{path}.tasks.{task}", ["backfill", "order"])
            if "order" in given:
                flow.setdefault("order-overrides", {})[task] = given["order"][0]
            if "backfill" in given:
                value = given["backfill"][0]
                if value.kind != "bool" or value.value is not False:
                    _fail(value, f"{path}.tasks.{task}.backfill accepts only false: a task "
                          "opts out of its flow's automatic backfill, never in")
                if block is None:
                    _fail(value, f"{path}.tasks.{task}.backfill applies only with "
                          f"{path}.backfill")
                excluded.append((task, value.where))
    if block is None:
        return
    given = _map(block, f"{path}.backfill", [f for f, *_ in BACKFILL_FIELDS])
    resolved = {}
    for field, kind, default, _ in BACKFILL_FIELDS:
        where = f"{path}.backfill.{field}"
        if field not in given:
            if default is None:
                _fail(block, f"{where} is required: a date, an instant or a duration such as "
                      "30d; automatic backfill never reaches back without a bound")
            resolved[field] = _default(default)
            continue
        child = given[field][0]
        if field == "lookback":
            text = child.value if child.kind == "text" else None
            if text is None or not (_DATE.fullmatch(text) or _INSTANT.fullmatch(text)
                                    or _DEADLINE.fullmatch(text)):
                _fail(child, f"{where} must be a date YYYY-MM-DD, an instant "
                      "YYYY-MM-DDTHH:MM:SSZ or a duration such as 30d")
            value = text
        elif kind == "int":
            value = _value(child, where, "int")
            if value > _BACKFILL_MAX[field]:
                _fail(child, f"{where} must be at most {_BACKFILL_MAX[field]}")
        else:
            value = _value(child, where, kind)
        resolved[field] = _leaf(value, "explicit", child.where)
    if excluded:
        resolved["exclude"] = _leaf(sorted(task for task, _ in excluded), "explicit",
                                    excluded[0][1])
    if len(excluded) == len(flow["tasks"]):
        _fail(block, f"{path}.backfill: every task opts out; remove the block instead")
    flow["backfill"] = resolved


_CRON_FIELD = re.compile(r"[0-9*,/-]{1,64}")


def _cron(node, path):
    """A five-field cron expression, pre-checked here (five fields of digits,
    ``*``, ``,``, ``-`` and ``/``) so a typo names its field and line; the
    engine's parser (``flow_core::tick::Cron``, the one the evaluator uses)
    confirms it in :func:`_confirm_crons`."""
    text = _text(node, path)
    fields = text.split()
    if len(fields) != 5:
        _fail(node, f"{path}: AUTOMATION_CRON: a cron expression has five fields "
              "(minute hour day-of-month month day-of-week)")
    for field, (name, low, high) in zip(fields, _CRON_FIELDS):
        if not _CRON_FIELD.fullmatch(field):
            _fail(node, f"{path}: AUTOMATION_CRON: the {name} field {field!r} accepts *, "
                  f"numbers from {low} to {high}, ranges N-M, steps /S and comma lists")
    return " ".join(fields)


def _confirm_crons(crons):
    """Check ``(node, path, text)`` cron expressions with the engine's parser,
    in one call of the bundled engine; the first refused one fails."""
    if not crons:
        return
    frame = json.dumps({"version": 1, "crons": [text for _, _, text in crons]}).encode()
    result = local._native((["schedule-check"], frame), capture=True, diagnostic=True)
    try:
        errors = json.loads(result.stdout)["errors"] if result.returncode == 0 else None
    except (ValueError, KeyError, TypeError):
        errors = None
    if not isinstance(errors, list) or len(errors) != len(crons):
        raise local.LocalCommandError("cron checking did not complete safely")
    for (node, path, _text), error in zip(crons, errors):
        if error is not None:
            _fail(node, f"{path}: AUTOMATION_CRON: {error}")


def _partition_rule(node, path, by_domain=True):
    """A schedule's ``partitions`` rule, or a mapping of domain to rule."""
    form = (f"{path} is previous, current, all, {{last: N}} (1 to {_RULE_SPAN}), "
            f"{{offset: -K}} (0 to -{_RULE_SPAN}), or {{DOMAIN: RULE}}")
    if node.kind == "text" and node.value in _RULE_WORDS:
        return node.value
    if node.kind != "map" or not node.value:
        _fail(node, f"SCHEDULE_PARTITION_INVALID: {form}")
    fields = {key: child for key, (child, _) in node.value.items()}
    if len(fields) == 1 and next(iter(fields)) in ("last", "offset"):
        (name, child), = fields.items()
        low, high = (1, _RULE_SPAN) if name == "last" else (-_RULE_SPAN, 0)
        if child.kind != "int" or not low <= child.value <= high:
            _fail(child, f"SCHEDULE_PARTITION_INVALID: {path}.{name} is an integer from "
                  f"{low} to {high}")
        return {name: child.value}
    if not by_domain:
        _fail(node, f"SCHEDULE_PARTITION_INVALID: {form}")
    out = {}
    for domain, child in fields.items():
        if not _DOMAIN.fullmatch(domain) or domain in ("last", "offset"):
            _fail(child, f"SCHEDULE_PARTITION_INVALID: {path}: {domain!r} is not a domain name")
        out[domain] = _partition_rule(child, f"{path}.{domain}", by_domain=False)
    return out


def _schedule_value(node, path, kind):
    if kind == "partition-rule":
        return _partition_rule(node, path)
    if kind == "cron":
        return _cron(node, path)
    if kind == "interval":
        if node.kind != "text" or not _INTERVAL.fullmatch(node.value) \
                or int(node.value[:-1]) * _UNITS[node.value[-1]] < 60:
            _fail(node, f"{path} must be an interval of at least 60s, such as 15m, 1h or 1d")
        return node.value
    if kind == "deadline":
        if node.kind != "text" or not _DEADLINE.fullmatch(node.value):
            _fail(node, f"{path} must be an age such as 30m, 6h or 2d")
        return node.value
    if kind == "timezone":
        if node.kind != "text" or not _ZONE.fullmatch(node.value) or ".." in node.value:
            _fail(node, f"{path}: AUTOMATION_TIMEZONE: {path} must be an IANA timezone name "
                  "such as Europe/Berlin")
        return node.value
    if kind == "instant":
        if node.kind != "text" or not _INSTANT.fullmatch(node.value):
            _fail(node, f"{path} must be a UTC instant YYYY-MM-DDTHH:MM:SSZ")
        try:
            import datetime
            datetime.datetime.strptime(node.value, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            _fail(node, f"{path} is not a valid date and time")
        if node.value < "1970":
            _fail(node, f"{path} must not be before 1970")
        return node.value
    if kind == "int" and node.kind == "int" and node.value > 1_000_000:
        _fail(node, f"{path} must be at most 1000000")
    return _value(node, path, kind)


def _schedules(document, flows):
    """``schedules.NAME`` entries with their effective values."""
    node = _lookup(document, "schedules")
    out = {}
    if node is None:
        return out
    fields = {field: (kind, default) for field, kind, default, _ in SCHEDULE_FIELDS}
    top = {field.partition(".")[0] for field in fields}
    crons = []
    for name, (entry, line) in _map(node, "schedules").items():
        if name == "on-missing":
            continue
        path = f"schedules.{name}"
        if not _SCHEDULE_NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name (a letter, "
                               "then at most 62 letters, digits, _ or -)")
        given = _map(entry, path, sorted(top))
        resolved = {}

        def put(field, leaf):
            _set(resolved, field, leaf)

        for field in ("flow", "cron", "every", "timezone", "start-deadline", "max-backlog",
                      "start", "partitions", "paused", "protect"):
            kind, default = fields[field]
            if field in given:
                child = given[field][0]
                put(field, _leaf(_schedule_value(child, f"{path}.{field}", kind), "explicit",
                                 child.where))
            elif field not in ("cron", "every", "partitions"):
                put(field, _default(default))
        if "flow" not in given:
            _fail(entry, f"{path} needs flow")
        if ("cron" in given) == ("every" in given):
            _fail(entry, f"{path} needs exactly one of cron and every")
        if "every" in given and "timezone" in given:
            _fail(given["timezone"][0], f"{path}.timezone applies only to cron; every is "
                  "measured on the UTC axis")
        flow = resolved["flow"]
        if flow["value"] not in flows:
            _fail(given["flow"][0], f"AUTOMATION_TARGET_MISSING: {path}.flow names no "
                  f"discovered flow {flow['value']}; see `rflow project flows`")
        _catchup(given.get("catchup", (None,))[0], f"{path}.catchup", fields, put)
        if "cron" in given:
            crons.append((given["cron"][0], f"{path}.cron", resolved["cron"]["value"]))
        out[name] = resolved
    _confirm_crons(crons)
    return out


# A domain name: the engine's key charset, at most 63 bytes.
_DOMAIN = re.compile(r"[A-Za-z0-9_.:-]{1,63}")
# A partition key: the engine's key charset (flow_core::slices::key).
_PARTITION_KEY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
# The most keys a static domain declares.
_STATIC_KEYS = 4096


def _partitions(document):
    """``partitions.NAME`` domains with their effective values: the
    dynamic and static domains a project shares by name. Time domains come
    from code with their assets."""
    node = _lookup(document, "partitions")
    out = {}
    if node is None:
        return out
    for name, (entry, line) in _map(node, "partitions").items():
        if name == "on-missing":
            continue
        path = f"partitions.{name}"
        if not _SCHEDULE_NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name (a letter, "
                               "then at most 62 letters, digits, _ or -)")
        given = _map(entry, path, ["kind", "keys"])
        if "kind" not in given:
            _fail(entry, f"{path} needs kind: dynamic or static")
        kind_node = given["kind"][0]
        kind = kind_node.value if kind_node.kind == "text" else None
        if kind in ("time", "multi"):
            _fail(kind_node, f"PARTITION_DOMAIN_INVALID: {path}: a {kind} domain is declared "
                  "with its assets in code, not in the project file")
        if kind not in ("dynamic", "static"):
            _fail(kind_node, f"{path}.kind accepts dynamic, static")
        resolved = {"kind": _leaf(kind, "explicit", kind_node.where)}
        if kind == "dynamic":
            if "keys" in given:
                _fail(given["keys"][0], f"PARTITION_DOMAIN_INVALID: {path}: a dynamic domain's "
                      "keys are operational state (rflow partitions add|retire), not project "
                      "settings")
        else:
            if "keys" not in given:
                _fail(entry, f"PARTITION_DOMAIN_INVALID: {path}: a static domain needs keys")
            keys_node = given["keys"][0]
            keys = _plain(keys_node)
            if (keys_node.kind != "list" or not keys
                    or not all(type(key) is str for key in keys)):
                _fail(keys_node, f"PARTITION_DOMAIN_INVALID: {path}.keys is a list of 1 to "
                      f"{_STATIC_KEYS} keys")
            if len(keys) > _STATIC_KEYS:
                _fail(keys_node, f"PARTITION_DOMAIN_INVALID: {path}.keys has more than "
                      f"{_STATIC_KEYS} keys")
            for key in keys:
                if not _PARTITION_KEY.fullmatch(key):
                    _fail(keys_node, f"PARTITION_KEY_INVALID: {path}.keys: {key!r} is not a "
                          "key (1 to 128 letters, digits, _, ., : or -)")
            repeated = sorted({key for key in keys if keys.count(key) > 1})
            if repeated:
                _fail(keys_node, f"PARTITION_DOMAIN_INVALID: {path}.keys repeats "
                      f"{', '.join(repeated)}")
            resolved["keys"] = _leaf(keys, "explicit", keys_node.where)
        out[name] = resolved
    return out


def _on_throttle(given, path):
    """The effective ``on-throttle`` policy of a limit: how a member task
    that raises ``Throttled`` waits, and how often."""
    fields = {} if given is None else _map(given[0], path, sorted(_LIMIT_ON_THROTTLE))
    resolved = {}
    for field, (kind, default) in _LIMIT_ON_THROTTLE.items():
        if field not in fields:
            resolved[field] = _default(default)
            continue
        child = fields[field][0]
        where = f"{path}.{field}"
        if field == "backoff":
            if child.kind != "text" or child.value not in ("fixed", "exponential"):
                _fail(child, f"{where} must be fixed or exponential")
            value = child.value
        elif field == "jitter":
            value = child.value if child.kind in ("int", "float") else None
            permille = None if value is None else round(value * 1000)
            if permille is None or not 0 <= value <= 1 or abs(value * 1000 - permille) > 1e-9:
                _fail(child, f"{where} must be a number from 0 to 1 in steps of 0.001, "
                      "such as 0.25")
            value = float(value)
        else:
            low, high = ((1, _LIMIT_THROTTLE_RETRIES) if field == "max_retries"
                         else (1, _LIMIT_PERIOD_MS))
            if child.kind != "int" or not low <= child.value <= high:
                _fail(child, f"{where} must be a whole number from {low} to {high}")
            value = child.value
        resolved[field] = _leaf(value, "explicit", child.where)
    return resolved


def _limits(document, tasks, groups):
    """``limits.NAME`` entries with their effective values: how many member
    tasks run at once, how fast they start, and the members by group and by
    ``FLOW.TASK``."""
    node = _lookup(document, "limits")
    out = {}
    if node is None:
        return out
    for name, (entry, line) in _map(node, "limits").items():
        path = f"limits.{name}"
        if not _SCHEDULE_NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name (a letter, "
                               "then at most 62 letters, digits, _ or -)")
        given = _map(entry, path, [field for field, *_ in LIMIT_FIELDS if "." not in field]
                     + ["on-throttle"])
        if "slots" not in given and "rate" not in given:
            _fail(entry, f"{path} needs slots (the most member tasks running at once), "
                  "rate (how fast they start, such as 1/2s) or both")
        resolved = {}
        for field in ("slots", "burst"):
            if field not in given:
                resolved[field] = _default(None if field == "slots" else 1)
                continue
            child = given[field][0]
            if child.kind != "int" or not 1 <= child.value <= _LIMIT_SLOTS:
                _fail(child, f"{path}.{field} must be a whole number from 1 to {_LIMIT_SLOTS}")
            resolved[field] = _leaf(child.value, "explicit", child.where)
        if "rate" in given:
            rate = given["rate"][0]
            found = _LIMIT_RATE.fullmatch(rate.value) if rate.kind == "text" else None
            period = found and int(found[2] or 1) * _LIMIT_RATE_UNITS[found[3]]
            if not found or not int(found[1]) <= period <= _LIMIT_PERIOD_MS:
                _fail(rate, f"{path}.rate must be COUNT/PERIOD such as 1/2s, 10/s or 600/1h "
                      "(units ms, s, m, h, d): at most one each millisecond and at least "
                      "one each 30 days")
            resolved["rate"] = _leaf(rate.value, "explicit", rate.where)
        else:
            resolved["rate"] = _default(None)
        if "jitter" in given:
            jitter = given["jitter"][0]
            if jitter.kind != "text" or not _LIMIT_JITTER.fullmatch(jitter.value):
                _fail(jitter, f"{path}.jitter must be a percentage from 0% to 100%, such as 40%")
            resolved["jitter"] = _leaf(jitter.value, "explicit", jitter.where)
        else:
            resolved["jitter"] = _default("0%")
        if "rate" not in given:
            for field in ("burst", "jitter"):
                if field in given:
                    _fail(given[field][0], f"{path}.{field} applies only with {path}.rate")
        for field, known in (("groups", groups), ("tasks", tasks)):
            if field not in given:
                resolved[field] = _default([])
                continue
            child = given[field][0]
            listed = _names(child, f"{path}.{field}", re.compile(r"[A-Za-z0-9_.-]{1,512}"))
            for item in child.value:
                if item.value not in known:
                    _fail(item, f"{path}.{field} names no {field[:-1]} {item.value}"
                          + ("; use FLOW.TASK" if field == "tasks" else
                             "; a group is declared in workers.groups or by a task in code"))
            resolved[field] = _leaf(sorted(listed), "explicit", child.where)
        if not resolved["groups"]["value"] and not resolved["tasks"]["value"]:
            _fail(entry, f"{path} needs members: groups, tasks or both")
        resolved["on-throttle"] = _on_throttle(given.get("on-throttle"), f"{path}.on-throttle")
        out[name] = resolved
    return out


def _triggers(document, flows):
    """``triggers.NAME`` entries with their effective values."""
    node = _lookup(document, "triggers")
    out = {}
    if node is None:
        return out
    fields = {field: (kind, default) for field, kind, default, _ in TRIGGER_FIELDS}
    for name, (entry, line) in _map(node, "triggers").items():
        path = f"triggers.{name}"
        if not _SCHEDULE_NAME.fullmatch(name):
            raise ProjectError(f"{entry.file}:{line}: {path} is not a valid name (a letter, "
                               "then at most 62 letters, digits, _ or -)")
        given = _map(entry, path, sorted(fields))
        resolved = {}
        for field, (kind, default) in fields.items():
            if field in given:
                child = given[field][0]
                if kind == "condition":
                    value = _condition(child, f"{path}.when")
                elif kind == "poll":
                    if child.kind != "text" or not _INTERVAL.fullmatch(child.value):
                        _fail(child, f"{path}.every must be an interval of at least 1s, "
                              "such as 30s or 5m")
                    value = child.value
                else:
                    value = _schedule_value(child, f"{path}.{field}", kind)
                    if field == "max-candidates" and value > _MAX_SCOPE:
                        _fail(child, f"{path}.max-candidates must be at most {_MAX_SCOPE}")
                resolved[field] = _leaf(value, "explicit", child.where)
            else:
                resolved[field] = _default(default)
        for field in ("flow", "when"):
            if field not in given:
                _fail(entry, f"{path} needs {field}")
        flow = resolved["flow"]["value"]
        if flow not in flows:
            _fail(given["flow"][0], f"AUTOMATION_TARGET_MISSING: {path}.flow names no "
                  f"discovered flow {flow}; see `rflow project flows`")
        watched = _watched(resolved["when"]["value"])
        if watched == flow:
            _fail(given["when"][0], f"CONDITION_INVALID: {path} starts flow {flow} after a run "
                  "of it; each run would request the next")
        out[name] = resolved
    return out


def _sensors(document, flows):
    """Each sensor (a ``@sensor`` evaluator flow) with its effective values:
    ``flow`` (its evaluator flow, of the same name), ``every`` and ``paused``,
    which ``sensors.settings.NAME`` may override."""
    node = _lookup(document, "sensors.settings")
    declared = _map(node, "sensors.settings") if node is not None else {}
    sensors = {name: flow for name, flow in flows.items() if flow["kind"] == "sensor"}
    for name, (entry, line) in declared.items():
        if name not in sensors:
            raise ProjectError(f"{entry.file}:{line}: sensors.settings.{name} names no @sensor "
                               "function; see `rflow project flows`")
    out = {}
    for name, flow in sorted(sensors.items()):
        path = f"sensors.settings.{name}"
        given = _map(declared[name][0], path, [f for f, *_ in SENSOR_FIELDS]) if name in declared else {}
        resolved = {"flow": _leaf(name, "derived", flow["where"]), "every": flow["every"],
                    "paused": _default(None)}
        if "every" in given:
            child = given["every"][0]
            if child.kind != "text" or not _sensor_every(child.value):
                _fail(child, f"{path}.every must be a duration of at least 1m, such as 5m or 1h")
            resolved["every"] = _leaf(child.value, "explicit", child.where)
        if "paused" in given:
            child = given["paused"][0]
            resolved["paused"] = _leaf(_value(child, f"{path}.paused", "bool"), "explicit",
                                       child.where)
        out[name] = resolved
    return out


def _watched(when):
    """The flow of the run predicate of a checked ``when``, if any."""
    if "run" in when:
        return when["run"]
    for item in when.get("all", ()):
        if "run" in item:
            return item["run"]
    return None


def _scope(node, path):
    """A leaf's ``partitions``: latest, all, {last: N}, {range: [FIRST, LAST]}
    or {keys: [...]}; the engine checks the keys against the domain."""
    form = (f"CONDITION_INVALID: {path} is latest, all, {{last: N}} (1 to {_MAX_SCOPE}), "
            f"{{range: [FIRST, LAST]}} or {{keys: [...]}} (1 to {_MAX_SCOPE} keys)")
    if node.kind == "text" and node.value in _SCOPE_WORDS:
        return node.value
    if node.kind != "map" or len(node.value) != 1:
        _fail(node, form)
    (name, (item, _)), = node.value.items()
    if name == "last" and item.kind == "int" and 1 <= item.value <= _MAX_SCOPE:
        return {"last": item.value}
    if name == "range" and item.kind == "list" and len(item.value) == 2 \
            and all(key.kind == "text" for key in item.value):
        return {"range": [key.value for key in item.value]}
    if name == "keys" and item.kind == "list" and item.value \
            and all(key.kind == "text" for key in item.value):
        keys = sorted({key.value for key in item.value})
        if len(keys) <= _MAX_SCOPE:
            return {"keys": keys}
    _fail(node, form)


def _condition(node, path):
    """A trigger's ``when``, checked: the grammar, the bounds, at most one run
    predicate at the root or directly in a root ``all``, one ``partitions``
    scope, and no slice (a scope or ``deps``) beside a run predicate. The
    engine checks the slices against the flows at plan."""
    count = [0]
    runs = []
    scopes = []
    sliced = []

    def walk(node, path, depth, place):
        count[0] += 1
        if count[0] > _CONDITION_NODES:
            _fail(node, f"CONDITION_INVALID: {path}: a condition has at most "
                  f"{_CONDITION_NODES} nodes")
        if depth >= _CONDITION_DEPTH:
            _fail(node, f"CONDITION_INVALID: {path}: a condition nests at most "
                  f"{_CONDITION_DEPTH} levels")
        if node.kind != "map":
            _fail(node, f"CONDITION_INVALID: {path} must be a mapping such as "
                  "{run: extract, is: succeeded}")
        keys = sorted(node.value)
        child = {key: grand for key, (grand, _) in node.value.items()}
        if keys in (["all"], ["any"]):
            items = child[keys[0]]
            if items.kind != "list" or not items.value:
                _fail(items, f"CONDITION_INVALID: {path}.{keys[0]} takes a non-empty list")
            return {keys[0]: [walk(item, f"{path}.{keys[0]}[{at}]", depth + 1,
                                   "root-all" if keys[0] == "all" and place == "root" else "inner")
                              for at, item in enumerate(items.value)]}
        if keys == ["not"]:
            return {"not": walk(child["not"], f"{path}.not", depth + 1, "inner")}
        if keys == ["consumer", "is"]:
            name = child["consumer"]
            if name.kind != "text" or not _ASSET_KEY.fullmatch(name.value):
                _fail(name, f"CONDITION_INVALID: {path}.consumer names a consumer, such as "
                      "load.apply.batches")
            if child["is"].kind != "text" or child["is"].value != "pending":
                _fail(child["is"], f"CONDITION_INVALID: {path}.is of a consumer is pending")
            return {"consumer": name.value, "is": "pending"}
        if keys == ["is", "run"]:
            flow = child["run"]
            if flow.kind != "text" or not _NAME.fullmatch(flow.value):
                _fail(flow, f"CONDITION_INVALID: {path}.run names a flow")
            if child["is"].kind != "text" or child["is"].value not in _RUN_IS:
                _fail(child["is"], f"CONDITION_INVALID: {path}.is of a run is one of "
                      f"{', '.join(_RUN_IS)}")
            if place == "inner":
                _fail(node, f"CONDITION_INVALID: {path}: a run predicate stands at the root of "
                      "when, or directly in its all")
            runs.append(node)
            if len(runs) > 1:
                _fail(node, f"CONDITION_INVALID: {path}: a condition has at most one run "
                      "predicate")
            return {"run": flow.value, "is": child["is"].value}
        scoped = "partitions" in child
        leaf = [key for key in keys if key != "partitions"]
        if leaf in (["asset", "is"], ["all", "deps"], ["any", "deps"]):
            subject = "asset" if leaf[0] == "asset" else "deps"
            asset = child[subject]
            if asset.kind != "text" or not _ASSET_KEY.fullmatch(asset.value):
                _fail(asset, f"CONDITION_INVALID: {path}.{subject} names an asset key")
            word = "is" if subject == "asset" else leaf[0]
            state = child[word]
            if state.kind != "text" or state.value not in _ASSET_IS:
                _fail(state, f"CONDITION_INVALID: {path}.{word} of an asset is one of "
                      f"{', '.join(_ASSET_IS)}")
            out = {subject: asset.value, word: state.value}
            if scoped:
                out["partitions"] = _scope(child["partitions"], f"{path}.partitions")
                if scopes and scopes[0] != out["partitions"]:
                    _fail(child["partitions"], f"CONDITION_INVALID: {path}.partitions: the "
                          "leaves of one condition name one partitions: scope")
                scopes.append(out["partitions"])
            if scoped or subject == "deps":
                sliced.append(node)
            return out
        _fail(node, f"CONDITION_INVALID: {path} is one of {{run, is}}, {{asset, is}}, "
              f"{{deps, all}}, {{deps, any}}, {{consumer, is}}, {{all}}, {{any}} and {{not}}; found "
              f"{', '.join(keys) or 'nothing'}")

    out = walk(node, path, 0, "root")
    if runs and sliced:
        _fail(sliced[0], f"CONDITION_INVALID: {path}: a run-scoped trigger reads whole "
              "assets; it names no partitions: or deps")
    return out


def _catchup(node, path, fields, put):
    """``catchup`` as a mode (``catchup: all``) or a mapping of its fields."""
    given = {}
    if node is not None and node.kind == "map":
        given = {key: child for key, (child, _) in
                 _map(node, path, ("mode", "order", "on-failure", "batch")).items()}
    elif node is not None:
        given = {"mode": node}
    for field in ("mode", "order", "on-failure", "batch"):
        kind, default = fields[f"catchup.{field}"]
        if field in given:
            put(f"catchup.{field}", _leaf(_schedule_value(given[field], f"{path}.{field}", kind),
                                          "explicit", given[field].where))
        else:
            put(f"catchup.{field}", _default(default))
    mode = given["mode"].value if "mode" in given else "latest"
    for field in ("order", "batch"):
        if field in given and mode != "all":
            _fail(given[field], f"{path}.{field} applies only with mode all")
    order = given["order"].value if "order" in given else "any"
    if "on-failure" in given and order != "sequential":
        _fail(given["on-failure"], f"{path}.on-failure applies only with order sequential")


def _overrides(document, flows, families):
    node = _lookup(document, "generate.overrides")
    if node is None:
        return {}
    patterns = {}
    for pattern, (entry, line) in _map(node, "generate.overrides").items():
        values = {}

        def walk(child, prefix):
            for key, (grand, _) in _map(child, f"generate.overrides.{pattern}{prefix}").items():
                sub = f"{prefix[1:]}.{key}" if prefix else key
                if grand.kind == "map":
                    walk(grand, f"{prefix}.{key}")
                    continue
                full = f"generate.overrides.{pattern}.{sub}"
                if sub in _UNSUPPORTED:
                    _unsupported(grand, full, _UNSUPPORTED[sub])
                elif sub == "lineage.events":
                    listed = _value(grand, full, "run|job|dataset list")
                    if not set(listed) <= set(families):
                        _fail(grand, f"{full} may only reduce what is generated "
                              f"(families of generate.lineage.events: {', '.join(families)})")
                    values[sub] = (listed, grand)
                elif sub not in _OVERRIDE_VALUES:
                    _fail(grand, f"unknown key {full}")
                elif grand.value not in _OVERRIDE_VALUES[sub] or grand.kind == "int":
                    _fail(grand, f"{full} may only reduce what is generated "
                          f"({', '.join(map(json.dumps, _OVERRIDE_VALUES[sub]))})")
                else:
                    values[sub] = (grand.value, grand)

        walk(entry, "")
        patterns[pattern] = values
    for name, flow in flows.items():
        applied = {}
        for pattern in sorted(patterns):
            if not fnmatch.fnmatchcase(name, pattern):
                continue
            for sub, (value, grand) in patterns[pattern].items():
                if sub in applied and applied[sub]["value"] != value:
                    _fail(grand, f"generate.overrides {pattern} and another pattern set "
                          f"{sub} of flow {name} differently ({applied[sub]['source']})")
                applied[sub] = _leaf(value, "explicit", grand.where)
        if applied:
            flow["generate"] = {}
            for sub in sorted(applied):
                _set(flow["generate"], sub, applied[sub])
    return patterns


def _history_warnings(settings, warnings):
    """``HISTORY_NOT_ARCHIVED`` when run retention has an explicit rule (so
    ``retention.runs`` can remove runs) and history export resolves off: a
    removed run then keeps only its tombstone."""
    runs = settings["retention"]["runs"]
    rules = [runs["keep-for"], runs["keep-last"], runs["failed"]["keep-for"]]
    explicit = [leaf for leaf in rules if leaf["origin"] == "explicit"]
    if explicit and settings["generate"]["history"]["export"]["value"] is not True:
        warnings.append({"code": "HISTORY_NOT_ARCHIVED", "setting": "generate.history.export",
                         "source": explicit[0]["source"],
                         "message": "runs removed by retention.runs are not archived; declare "
                                    "a history destination to keep their history"})


def _maintenance_warnings(settings, name, entry, warnings):
    """``RETENTION_ON_DEMAND`` when target ``name`` runs no deleting
    maintenance on its own (``auto-maintenance`` resolves off) while the
    project sets a retention rule that deletes: nothing goes until
    ``rflow maintenance run`` runs."""
    if entry["auto-maintenance"]["value"] is not False:
        return
    retention = settings["retention"]
    rules = [retention["runs"]["keep-for"], retention["runs"]["keep-last"],
             retention["runs"]["failed"]["keep-for"], retention["values"]["keep-for"],
             retention["values"]["keep-last"]]
    explicit = [leaf for leaf in rules if leaf["origin"] == "explicit"]
    if not explicit:
        return
    warnings.append({
        "code": "RETENTION_ON_DEMAND", "target": name,
        "setting": f"targets.{name}.auto-maintenance", "source": explicit[0]["source"],
        "message": f"target {name} deletes nothing on its own (auto-maintenance is off): "
                   f"retention removes runs and values only when `rflow maintenance run "
                   f"--target {name}` runs; set auto-maintenance: true on the target to have "
                   "its workers do it"})


def load(path=None, *, target=None):
    """The ``rflow.project/1`` document of the project at or above ``path``."""
    root = find_root(path if path is not None else os.getcwd())
    document = _read_yaml(root, Path(PROJECT_FILE))
    _map(document, "", _PROJECT_KEYS)
    warnings = []
    merged, files = _fragments(root, document, warnings)
    settings, _kinds = _settings(merged, root, warnings)
    flow_paths = [Path(item) for item in settings["flow-paths"]["value"]]
    config_paths = [Path(item) for item in settings["config-paths"]["value"]]
    code_groups = set()
    limit_calls = {}
    flows = _discover(root, flow_paths, settings["flow-paths"]["origin"] == "explicit",
                      code_groups, limit_calls)
    tasks = {f"{flow}.{task}" for flow, entry in flows.items() for task in entry["tasks"]}
    settings["workers"] = _workers(merged, settings, tasks, settings["destinations"])
    _flow_settings(merged, flows, config_paths, root)
    settings["schedules"].update(_schedules(merged, flows))
    settings["triggers"] = _triggers(merged, flows)
    settings["sensors"] = _sensors(merged, flows)
    # Recovery evaluators.
    settings["recovery"] = _recoveries(merged, flows)
    _order_settings(flows, settings, warnings)
    settings["partitions"].update(_partitions(merged))
    settings["limits"] = _limits(merged, tasks, settings["workers"]["groups"].keys() | code_groups)
    _limit_checks(limit_calls, settings["limits"], settings["workers"]["groups"])
    _overrides(merged, flows, settings["generate"]["lineage"]["events"]["value"])
    _history_warnings(settings, warnings)
    settings["flows"]["settings"] = {
        name: {field: flow[field] for field, *_ in FLOW_FIELDS} for name, flow in flows.items()
    }
    for name, flow in flows.items():
        if "backfill" in flow:
            settings["flows"]["settings"][name]["backfill"] = flow["backfill"]
    _backfill_schedules(settings)
    raw_overrides = _lookup(merged, "generate.overrides")
    settings["generate"]["overrides"] = (
        _leaf(_plain(raw_overrides), "explicit", raw_overrides.where) if raw_overrides is not None
        else _default({})
    )
    if target is not None:
        if target not in settings["targets"]:
            raise ProjectError(f"--target {target} names no target in the project")
        selected = _leaf(target, "explicit", "--target")
    else:
        selected = settings["default-target"]
    for flow in flows.values():
        del flow["where"]
        flow.pop("every", None)
        for field, *_ in FLOW_FIELDS:
            del flow[field]
    return {
        "schema": SCHEMA,
        "project": settings["name"]["value"],
        "files": [PROJECT_FILE, *files],
        "target": selected,
        "settings": settings,
        "flows": [flows[name] for name in sorted(flows)],
        "warnings": warnings,
    }


# --- commands ----------------------------------------------------------------


_ACCEPTS = {
    "paths": "list of directories",
    "name": "name",
    "path": "path",
    "bool": "true or false",
    "int": "positive integer",
    "count": "non-negative integer",
    "duration": "`forever` or an age such as `90d`",
    "auto|bool": "`auto`, true or false",
    "run|job|dataset list": "list of `run`, `job`, `dataset`",
    "role list": "list of roles",
    "names": "list of names",
    "groups/tasks": "`{groups: [...], tasks: [...]}`",
    "sqlite|postgres|profile": "mapping",
    "role prefix": "lower-case identifier",
    "local|s3": "mapping",
    "secret": "secret reference",
    "text": "text",
    "number": "number",
    "policy": "mapping",
    "rule": "trigger rule",
    "cron": "cron expression",
    "interval": "an interval such as `15m` (at least `60s`)",
    # Recovery evaluators.
    "recovery actions": "list of `established_non_start`, `release_exclusion`, `authorise_repeat`, `abandon`",
    "recovery age": "a duration such as `30s`, `10m` or `1h`",
    "timezone": "IANA timezone name",
    "deadline": "an age such as `6h`",
    "instant": "UTC instant",
    "condition": "condition mapping",
    "partition-rule": "partition rule",
    "poll": "an interval such as `30s` (at least `1s`)",
    "source": "`interval`",
    "requirement": "`succeeded`, `materialized`, `checked`, `{any: [...]}` or `{all: [...]}`",
    "position": "a date `YYYY-MM-DD` or a UTC instant",
    "rate": "`COUNT/PERIOD`",
    "percent": "a percentage such as `40%`",
}


def _accepts(kind):
    if kind in _ACCEPTS:
        return _ACCEPTS[kind]
    options = [f"`{option}`" for option in kind.split("|")]
    return ", ".join(options[:-1]) + " or " + options[-1]


def defaults_table(rows=SETTINGS, heading="Setting"):
    """A Markdown table of ``rows``: the documented defaults table."""
    lines = [f"| {heading} | Accepts | Default | Meaning |", "| --- | --- | --- | --- |"]
    for path, kind, default, meaning in rows:
        shown = "derived" if default == "derived" else json.dumps(default)
        lines.append(f"| `{path}` | {_accepts(kind)} | `{shown}` | {meaning} |")
    return "\n".join(lines) + "\n"


def _is_leaf(value):
    return type(value) is dict and value.keys() == {"value", "origin", "source"}


def _render(tree, prefix, out):
    for key in sorted(tree):
        value = tree[key]
        path = _join(prefix, key)
        if _is_leaf(value):
            out.append(f"  {path} = {json.dumps(value['value'], sort_keys=True)}"
                       f"  ({value['origin']}, {value['source']})")
        elif type(value) is dict and value:
            _render(value, path, out)


def _human(document, ticks=None):
    target = document["target"]
    lines = [f"project {document['project']}: {', '.join(document['files'])}",
             f"target: {target['value'] if target['value'] is not None else '(none)'}"
             f"  ({target['origin']}, {target['source']})",
             "settings:"]
    _render(document["settings"], "", lines)
    lines.append(f"flows: {len(document['flows'])}")
    for flow in document["flows"]:
        lines.append(f"  {flow['name']} ({flow['kind']}, {flow['file']})")
        for name, task in flow["tasks"].items():
            lines.append(f"    {name} ({task['source']})")
            for field, _kind, _default_value, _ in TASK_FIELDS:
                leaf = task[field]
                lines.append(f"      {field} = {json.dumps(leaf['value'], sort_keys=True)}"
                             f"  ({leaf['origin']}, {leaf['source']})")
            nested = []
            _render({field: task[field] for field in ("order", "gate") if field in task}, "",
                    nested)
            lines.extend("    " + line for line in nested)
        if "generate" in flow:
            _render({"generate": flow["generate"]}, "", lines)
    if ticks:
        lines.append("next ticks (UTC, then the schedule's timezone):")
        for name, entry in sorted(ticks.items()):
            zone = document["settings"]["schedules"][name]["timezone"]["value"]
            lines.append(f"  {name} ({zone})")
            if "error" in entry:
                lines.append(f"    {entry['error']['code']}: {entry['error']['message']}")
            lines.extend(_tick_line(tick) for tick in entry.get("ticks", []))
    for warning in document["warnings"]:
        lines.append(f"warning: {warning['code']} {warning.get('file', '')} ({warning['source']})")
    return "\n".join(lines)


def _flows_document(document):
    return {
        "schema": FLOWS_SCHEMA,
        "project": document["project"],
        "flows": [
            {"name": flow["name"], "kind": flow["kind"], "file": flow["file"],
             **({"implementation": flow["implementation"]} if "implementation" in flow else {}),
             "tasks": sorted(flow["tasks"])}
            for flow in document["flows"]
        ],
    }


def add_parser(commands):
    """Add ``rflow project show|flows|plan|apply|status`` to the ``rflow`` argparse tree."""
    project = commands.add_parser(
        "project", help="show, plan and apply a project's flows and configuration",
        allow_abbrev=False,
    )
    operations = project.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    show = operations.add_parser(
        "show", help="show every setting and task value with its origin and source",
        allow_abbrev=False,
    )
    show.add_argument("--target", metavar="T", help="the target to select instead of default-target")
    show.add_argument(
        "--next", metavar="N", type=int, default=3, choices=range(0, 101),
        help="list each schedule's next N ticks in UTC and its timezone (default 3, at most 100)",
    )
    flows = operations.add_parser(
        "flows", help="list the flows discovered under the flow paths", allow_abbrev=False,
    )
    plan = operations.add_parser(
        "plan", help="compare the project with a target's deployment and write the plan file",
        allow_abbrev=False,
    )
    plan.add_argument("--target", metavar="T", help="the target to plan for instead of default-target")
    plan.add_argument("--out", metavar="FILE", required=True, help="where to write the plan document")
    plan.add_argument(
        "--detailed-exitcode", action="store_true",
        help="exit 0 without changes, 2 with changes and 1 on an error",
    )
    plan.add_argument(
        "--prune", action="store_true",
        help="retire the flows this project applied and no longer declares "
             "(flows.on-missing: retire for this plan)",
    )
    plan.add_argument(
        "--take-ownership", action="store_true",
        help="adopt flows and resources another project applied instead of refusing them",
    )
    apply = operations.add_parser(
        "apply", help="apply a plan file to its target's deployment in one transaction",
        allow_abbrev=False,
    )
    apply.add_argument("plan_file", metavar="FILE", help="a plan file written by rflow project plan")
    apply.add_argument("--target", metavar="T", help="the target (default: the one the plan names)")
    apply.add_argument("--actor", metavar="NAME", help="who applies, recorded with the revision")
    apply.add_argument("--source-ref", metavar="REF", help="the source revision, recorded with it")
    status = operations.add_parser(
        "status", help="show what a target's deployment last applied", allow_abbrev=False,
    )
    status.add_argument("--target", metavar="T", help="the target instead of default-target")
    for parser in (apply, status):
        backend = parser.add_mutually_exclusive_group()
        backend.add_argument("--backend", metavar="NAME", help="a named backend profile instead of a target")
        backend.add_argument("--profile", metavar="FILE", help="a backend profile file instead of a target")
    for parser in (show, flows, plan, apply, status):
        parser.add_argument(
            "--project", metavar="DIR",
            help=f"project directory (default: the nearest directory with {PROJECT_FILE})",
        )
        parser.add_argument("--json", action="store_true", help="print the document as JSON")
    return project


# --- plan and apply ----------------------------------------------------------


def _flatten(tree, prefix=""):
    """``(path, leaf)`` of every leaf under ``tree``, by path."""
    if _is_leaf(tree):
        yield prefix or "value", tree
        return
    for key in sorted(tree):
        value = tree[key]
        path = _join(prefix, key)
        if _is_leaf(value):
            yield path, value
        elif type(value) is dict:
            yield from _flatten(value, path)


def _entry(path, leaf):
    return {"path": path, "value": leaf["value"], "origin": leaf["origin"], "source": leaf["source"]}


def _sdk_plan(root, flow):
    """The SDK plan frame of a flow, as ``rflow deploy submit`` compiles it."""
    try:
        if flow["kind"] in ("sensor", "recovery"):  # Recovery evaluators too.
            # The one task of the evaluator flow is the sensor body; the
            # worker imports the module as the engine imports a flow's.
            source = local._read_source(root / flow["file"])
            plan = {
                "version": 1, "source": source,
                "tasks": [{"name": flow["function"], "inputs": {}}],
                "code": {"module": local._code_module(flow["file"]), "open_scope": True},
                "evaluator": flow["kind"],
            }
        elif flow["kind"] == "yaml":
            plan = local._execution_plan(
                str(root / flow["implementation"]), yaml=str(root / flow["file"]), code=True,
                allow_deferral=True,
            )
        else:
            # A checkpoint task runs on the execution engine, as `rflow run`.
            plan = local._execution_plan(str(root / flow["file"]), eligibility=True, code=True,
                                         allow_deferral=True)
        # The project file's order values (requires, otherwise, start) are
        # explicit leaves; the code's own explicit values are the same.
        for entry in plan["tasks"]:
            order = flow["tasks"].get(entry["name"], {}).get("order")
            if "order" in entry and order is not None:
                for field in _order.OVERRIDES:
                    if order[field]["origin"] == "explicit":
                        entry["order"][field] = order[field]["value"]
        return local._encode(plan).decode("utf-8")
    except (OSError, ValueError, local.LocalCommandError) as exc:
        raise ProjectError(f"{flow['file']}: {exc}") from None


def _policy(workers, warnings):
    """The routing policy the project's ``workers`` groups and routes declare."""
    groups = {
        name: {"tasks": sorted({task.rpartition(".")[2] for task in group["tasks"]["value"]})}
        for name, group in sorted(workers["groups"].items())
    }
    routes = {}
    for name, route in sorted(workers["routes"]["groups"].items()):
        if route["pools"]["value"]:
            routes[name] = {"pools": sorted(route["pools"]["value"])}
        if route["queues"]["value"]:
            warnings.append({"code": "ROUTE_QUEUES_NOT_ENFORCED", "group": name,
                             "source": route["queues"]["source"]})
    values = [_entry(path, leaf) for path, leaf in _flatten(workers["groups"], "groups")]
    values += [_entry(path, leaf) for path, leaf in _flatten(workers["routes"], "routes")]
    return {"version": 1, "groups": groups, "group_routes": routes}, values


def _target(document, target):
    name = target if target is not None else document["target"]["value"]
    if name is None:
        raise ProjectError("the project has no default-target; pass --target T")
    targets = document["settings"]["targets"]
    if name not in targets:
        raise ProjectError(f"--target {name} names no target in the project")
    return name, targets[name]


def _s3_location(path, fields, root):
    """The applied ``s3`` value of an ``s3://bucket/prefix`` destination:
    bucket, key prefix, endpoint, region and the credentials reference (an
    absolute ``file`` or two ``env`` names), never a secret."""
    location = fields["location"]
    source = location["source"]
    rest = location["value"].removeprefix("s3://").rstrip("/")
    bucket, _, prefix = rest.partition("/")
    if (not _S3_BUCKET.fullmatch(bucket) or ".." in bucket
            or prefix and (len(prefix) > 256 or not all(
                _S3_PART.fullmatch(part) and part not in (".", "..")
                for part in prefix.split("/")))):
        raise ProjectError(f"{source}: {path}.location must be s3://BUCKET[/PREFIX] with a valid "
                           "bucket name and key prefix")
    region = fields["region"]["value"]
    if region is not None and not _S3_REGION.fullmatch(region):
        raise ProjectError(f"{fields['region']['source']}: {path}.region is not a region name")
    endpoint = fields["endpoint"]["value"]
    if endpoint is None:
        endpoint = f"https://s3.{region or 'us-east-1'}.amazonaws.com"
    elif not _S3_ENDPOINT.fullmatch(endpoint):
        raise ProjectError(f"{fields['endpoint']['source']}: {path}.endpoint must be "
                           "http://HOST[:PORT] or https://HOST[:PORT]")
    credentials = fields["credentials"]["value"]
    if credentials is None:
        credentials = {"env": list(S3_DEFAULT_CREDENTIALS)}
    elif "file" in credentials:
        secret = Path(credentials["file"])
        credentials = {"file": str(secret if secret.is_absolute() else Path(root).resolve() / secret)}
    elif not isinstance(credentials["env"], list) or len(credentials["env"]) != 2:
        raise ProjectError(f"{fields['credentials']['source']}: {path}.credentials of an s3 "
                           "location is {env: [ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR]} or "
                           "{file: PATH}")
    return {"bucket": bucket, "prefix": prefix, "endpoint": endpoint.rstrip("/"),
            "region": region, "credentials": credentials}


def _destination_values(destinations, root):
    """The applied destinations, as values of the ``generation`` resource
    (what generation writes where). A catalog destination is a local
    directory: its location, relative to the project root, resolves to the
    absolute ``directory`` the ``catalog.export`` maintenance job writes to.
    A lineage or history destination (``lineage.emit``, ``history.export``)
    is such a directory or an ``s3://bucket/prefix`` location, applied as its
    ``s3`` value: bucket, prefix, endpoint, region and the credentials
    reference the writing worker resolves."""
    values = []
    for name, fields in sorted(destinations.items()):
        path = f"destinations.{name}"
        values += [_entry(f"{path}.{field}", fields[field]) for field in ("kind", "location")]
        kind = fields["kind"]["value"]
        location = fields["location"]
        s3 = location["value"].startswith("s3://")
        if not s3:
            for field in ("endpoint", "region"):
                if fields[field]["value"] is not None:
                    raise ProjectError(f"{fields[field]['source']}: {path}.{field} applies only "
                                       "to an s3:// location")
        if kind in ("lineage", "history") and s3:
            values.append(_entry(f"{path}.s3", _leaf(_s3_location(path, fields, root), "derived",
                                                     location["source"])))
        elif kind in ("catalog", "lineage", "history"):
            if "://" in location["value"]:
                allowed = "a local directory or an s3:// location" if kind != "catalog" else \
                    "a local directory"
                raise ProjectError(f"{location['source']}: {path}.location must be {allowed} "
                                   f"for a {kind} destination")
            directory = os.path.normpath(os.path.join(os.path.abspath(root), location["value"]))
            values.append(_entry(f"{path}.directory", _leaf(directory, "derived", location["source"])))
    return values


def _tzif(zone):
    """The TZif bytes of ``zone`` on this host: the first file under
    ``zoneinfo.TZPATH``, else the ``tzdata`` package; None when neither has
    it. ``UTC`` needs none."""
    if zone == "UTC":
        return None
    import zoneinfo
    for directory in zoneinfo.TZPATH:
        candidate = Path(directory, *zone.split("/"))
        try:
            if candidate.is_file():
                with open(candidate, "rb") as file:
                    data = file.read(_TZIF_LIMIT + 1)
                if data.startswith(b"TZif") and len(data) <= _TZIF_LIMIT:
                    return data
        except OSError:
            continue
    try:
        from importlib import resources
        package = resources.files("tzdata.zoneinfo").joinpath(*zone.split("/"))
        data = package.read_bytes()
        if data.startswith(b"TZif") and len(data) <= _TZIF_LIMIT:
            return data
    except (ImportError, OSError, ValueError):
        pass
    return None


def _horizon(start, refused, year=None):
    """The pinned horizon ``[start, end)`` in Unix seconds: from 1 January of
    the current five-year period, or of an earlier ``start``'s, through 1
    January ``_HORIZON_YEARS`` years after the current period's, so the
    current period and at least ten years after it are always inside and an
    early ``start`` widens the horizon backwards only. ``year`` is the
    current UTC year (now by default). A ``start`` before
    ``_HORIZON_FIRST_YEAR`` is refused: ``refused`` is the message prefix
    (source, code and what it belongs to)."""
    import calendar
    import datetime
    if year is None:
        year = datetime.datetime.now(datetime.timezone.utc).year
    current = year - year % 5
    first = current
    if start is not None:
        if int(start[:4]) < _HORIZON_FIRST_YEAR:
            raise ProjectError(f"{refused}: start {start} is before {_HORIZON_FIRST_YEAR}, "
                               "the earliest year a pinned calendar reaches")
        first = min(first, int(start[:4]) - int(start[:4]) % 5)

    def seconds(at):
        return calendar.timegm((at, 1, 1, 0, 0, 0))
    return seconds(first), seconds(current + _HORIZON_YEARS)


def _backfill_schedules(settings):
    """Refuse a schedule name too long for its automatic backfill names."""
    for name, subtree in settings["schedules"].items():
        if name == "on-missing":
            continue
        flow = settings["flows"]["settings"].get(subtree["flow"]["value"], {})
        if "backfill" in flow and len(name) > _BACKFILL_SCHEDULE_NAME:
            raise ProjectError(f"{subtree['flow']['source']}: schedules.{name}: a schedule of a "
                               f"flow with automatic backfill has a name of at most "
                               f"{_BACKFILL_SCHEDULE_NAME} characters")


def _automations(settings):
    """The ``automations`` of the desired-state frame: each schedule's values
    and the timezone data the engine pins."""
    import base64
    out = []
    for name, subtree in sorted(settings["schedules"].items()):
        if name == "on-missing":
            continue
        zone = subtree["timezone"]["value"]
        tzif = _tzif(zone)
        start_utc, end_utc = _horizon(
            subtree["start"]["value"],
            f"{subtree['start']['source']}: AUTOMATION_START: schedule {name}")
        out.append({
            "kind": "schedule", "name": name, "flow": subtree["flow"]["value"],
            "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)],
            "calendar": {"zone": zone, "start_utc": start_utc, "end_utc": end_utc,
                         "tzif": base64.b64encode(tzif).decode("ascii") if tzif else None},
        })
    # Automatic backfill: one policy `SCHEDULE.fill` per schedule of
    # a flow with a `backfill` block, kept as a project condition.
    for name, subtree in sorted(settings["schedules"].items()):
        if name == "on-missing":
            continue
        flow = subtree["flow"]["value"]
        block = settings["flows"]["settings"].get(flow, {}).get("backfill")
        if block is None:
            continue
        source = f"flows.settings.{flow}.backfill"
        values = [
            {"path": "flow", "value": flow, "origin": "derived", "source": source},
            {"path": "policy", "value": "backfill", "origin": "derived", "source": source},
            {"path": "schedule", "value": name, "origin": "derived", "source": source},
        ]
        values += [_entry(path, leaf) for path, leaf in _flatten(block)]
        out.append({"kind": "condition", "name": f"{name}.fill", "flow": flow,
                    "values": sorted(values, key=lambda value: value["path"])})
    # Triggers are automations of kind `condition`, without a calendar.
    for name, subtree in sorted(settings.get("triggers", {}).items()):
        out.append({
            "kind": "condition", "name": name, "flow": subtree["flow"]["value"],
            "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)],
        })
    # Sensors are automations of kind `sensor`, without a calendar.
    for name, subtree in sorted(settings.get("sensors", {}).items()):
        out.append({
            "kind": "sensor", "name": name, "flow": subtree["flow"]["value"],
            "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)],
        })
    # Recovery evaluators are automations of kind `recovery`.
    for name, subtree in sorted(settings.get("recovery", {}).items()):
        out.append({
            "kind": "recovery", "name": name, "flow": subtree["flow"]["value"],
            "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)],
        })
    return out


def _domain_values(spec, source):
    """The effective values of a domain a flow's plan declares
    (``PlanSpec.partitions.domains``), by the paths the engine stores."""
    values = []
    for path, value in sorted(spec.items()):
        if path == "dimensions":
            value = [[dimension["name"], dimension["domain"]] for dimension in value]
        values.append({"path": path, "value": value, "origin": "derived", "source": source})
    return values


def _partition_domains(settings, flows):
    """The ``domains`` of the desired state's ``partitions``: those of the
    ``partitions:`` section and those the flows' code declares (every time
    domain is one), with a time domain's timezone data. A domain declared
    twice with different definitions is refused, naming both places."""
    import base64
    domains, where, starts = {}, {}, {}
    for name, subtree in sorted(settings["partitions"].items()):
        if name == "on-missing":
            continue
        domains[name] = [_entry(path, leaf) for path, leaf in _flatten(subtree)]
        where[name] = subtree["kind"]["source"]
    for flow in flows:
        facet = json.loads(flow["sdk"]).get("partitions", {})
        source = f"flow {flow['name']}"
        for name, spec in sorted(facet.get("domains", {}).items()):
            values = _domain_values(spec, source)
            if name in domains:
                stated = {value["path"]: value["value"] for value in domains[name]}
                if stated != {value["path"]: value["value"] for value in values}:
                    raise ProjectError(
                        f"PARTITION_DOMAIN_CONFLICT: partition domain {name} is declared by "
                        f"{where[name]} and differently by {source}; give one of them "
                        "another name")
                continue
            domains[name], where[name] = values, source
        # The earliest extent start of each domain's assets sets the start
        # of its pinned calendar horizon.
        for binding in facet.get("assets", {}).values():
            start = binding.get("extent", {}).get("start")
            if start is None:
                continue
            spec = facet["domains"].get(binding["domain"], {})
            names = [binding["domain"]] + [d["domain"] for d in spec.get("dimensions", [])]
            for name in names:
                starts[name] = min(start, starts.get(name, start))
    out = []
    for name, values in sorted(domains.items()):
        stated = {value["path"]: value["value"] for value in values}
        calendar = None
        if stated.get("kind") == "time":
            zone = stated.get("timezone", "UTC")
            tzif = _tzif(zone)
            start_utc, end_utc = _horizon(
                starts.get(name), f"PARTITION_HORIZON: partition domain {name}: an asset's extent")
            calendar = {"zone": zone, "start_utc": start_utc, "end_utc": end_utc,
                        "tzif": base64.b64encode(tzif).decode("ascii") if tzif else None}
        out.append({"name": name, "calendar": calendar, "values": values})
    return out


def _desired(document, root, target, prune=False, take_ownership=False):
    """The desired-state frame of ``flow-local project plan``. ``prune``
    retires missing flows whatever ``flows.on-missing`` says."""
    settings = document["settings"]
    name, entry = _target(document, target)
    warnings = list(document["warnings"])
    _maintenance_warnings(settings, name, entry, warnings)
    flows = []
    for flow in document["flows"]:
        values = [
            {"path": "kind", "value": flow["kind"], "origin": "derived", "source": flow["file"]},
            {"path": "file", "value": flow["file"], "origin": "derived", "source": flow["file"]},
        ]
        if "implementation" in flow:
            values.append({"path": "implementation", "value": flow["implementation"],
                           "origin": "derived", "source": flow["file"]})
        for task, fields in sorted(flow["tasks"].items()):
            values += [_entry(f"tasks.{task}.{path}", leaf)
                       for path, leaf in _flatten({field: value for field, value in fields.items()
                                                   if field != "source"})]
        # The backfill block is its policies', not the flow's.
        values += [_entry(path, leaf)
                   for path, leaf in _flatten(settings["flows"]["settings"][flow["name"]])
                   if not path.startswith("backfill.")]
        values += [_entry(path, leaf) for path, leaf in _flatten(flow.get("generate", {}), "generate")]
        flows.append({"name": flow["name"], "sdk": _sdk_plan(root, flow), "values": values})
    resources = [
        {"kind": "retention_policy", "name": data_class,
         "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)]}
        for data_class, subtree in sorted(settings["retention"].items())
    ]
    resources.append({"kind": "generation", "name": "default",
                      "values": [_entry(path, leaf) for path, leaf in _flatten(settings["generate"])]
                      + _destination_values(settings["destinations"], root)
                      + _import_values(settings["imports"], root)})
    maintenance = [_entry(path, leaf) for path, leaf in _flatten(settings["maintenance"])]
    # Stored only when the target sets it: otherwise each worker takes the
    # default of the backend it opens (off for SQLite, on for PostgreSQL).
    if entry["auto-maintenance"]["origin"] == "explicit":
        maintenance.append(_entry("automatic", entry["auto-maintenance"]))
    resources.append({"kind": "maintenance", "name": "default", "values": maintenance})
    for profile, subtree in sorted(settings["workers"]["profiles"].items()):
        resources.append({"kind": "worker_profile", "name": profile,
                          "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)]})
    for limit, subtree in sorted(settings["limits"].items()):
        resources.append({"kind": "limit", "name": limit,
                          "values": [_entry(path, leaf) for path, leaf in _flatten(subtree)]})
    policy, policy_values = _policy(settings["workers"], warnings)
    return {
        "version": 1,
        "project": document["project"],
        "target": name,
        "namespace": entry["namespace"]["value"],
        "flows": flows,
        "policy": policy,
        "policy_values": policy_values,
        "resources": resources,
        "warnings": warnings,
        "on_missing": "retire" if prune else settings["flows"]["on-missing"]["value"],
        "automations": _automations(settings),
        "automation_on_missing": "retire" if prune else settings["schedules"]["on-missing"]["value"],
        "take_ownership": take_ownership,
        "partitions": {
            "on_missing": "retire" if prune else settings["partitions"]["on-missing"]["value"],
            "domains": _partition_domains(settings, flows),
        },
    }


def _private(path, data):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as file:
        file.write(data)


@contextlib.contextmanager
def _backend_args(options, root=None, document=None, target=None):
    """The ``--backend|--profile`` arguments of the selected backend: given
    directly, or a target's backend as a temporary owner-private profile."""
    if getattr(options, "backend", None) is not None:
        yield ["--backend", options.backend]
        return
    if getattr(options, "profile", None) is not None:
        yield ["--profile", os.path.abspath(options.profile)]
        return
    name, entry = _target(document, target)
    backend = entry["backend"]["value"]
    if "profile" in backend:
        yield ["--backend", backend["profile"]]
        return
    profile = {"version": 1, "namespace": entry["namespace"]["value"]}
    with scratch("target") as directory:
        if "sqlite" in backend:
            profile.update(backend="sqlite", path=str((root / backend["sqlite"]).absolute()))
        else:
            postgres = backend["postgres"]
            if "schema" not in postgres:
                raise ProjectError(f"targets.{name}.backend.postgres needs schema to open a deployment")
            profile.update(backend="postgres", url=postgres["url"], schema=postgres["schema"])
            if postgres.get("create-schema"):
                profile["create_schema"] = True
            if entry["roles"]["value"]:
                profile.update(roles=True, role_prefix=entry["role-prefix"]["value"])
            password = postgres.get("password")
            if password is not None and "file" in password:
                profile["password_file"] = str((root / password["file"]).absolute())
            elif password is not None:
                value = os.environ.get(password["env"])
                if not value:
                    raise ProjectError(
                        f"targets.{name}.backend.postgres.password: {password['env']} is not set"
                    )
                profile["password_file"] = os.path.join(directory, "password")
                _private(profile["password_file"], value.encode("utf-8"))
        path = os.path.join(directory, "profile.json")
        _private(path, json.dumps(profile).encode("utf-8"))
        yield ["--profile", path]


def _call(args, frame=None):
    """Run the bundled engine; its stdout, or a ProjectError with its refusal."""
    try:
        done = local._native((args, frame), capture=True, diagnostic=True)
    except local.LocalCommandError as exc:
        raise ProjectError(str(exc)) from None
    if done.returncode != 0:
        message = done.stderr.decode("utf-8", "replace").strip()
        message = message.removeprefix("rflow: ") or "the local engine failed"
        raise ProjectError(message)
    return done.stdout


def _plan_command(options):
    root = find_root(options.project if options.project is not None else os.getcwd())
    document = load(root, target=options.target)
    frame = local._encode(_desired(document, root, options.target, prune=options.prune,
                                   take_ownership=options.take_ownership))
    with _backend_args(options, root, document, options.target) as backend:
        plan = _call(["project", "plan", *backend], frame)
    parsed = json.loads(plan)
    out = Path(options.out)
    temporary = out.with_name(f".{out.name}.tmp")
    temporary.write_bytes(plan)
    os.replace(temporary, out)
    report = {
        "schema": parsed["schema"], "out": str(out), "plan_digest": parsed["plan_digest"],
        "changes": parsed["changes"], "warnings": parsed["warnings"],
    }
    if options.json:
        print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    else:
        for action in parsed["actions"]:
            if action["action"] == "none":
                continue
            line = f"{action['action']} {action['kind']} {action['name']}"
            if action["action"] == "retire" and action["kind"] == "flow":
                line += (f" ({local._counted(action['unfinished_runs'], 'unfinished run')}, "
                         f"{local._counted(action['open_holds'], 'open hold')}, "
                         f"{local._counted(action['once_admissions'], 'once admission')})")
                for automation in action.get("automations", []):
                    line += (f"\n  {automation['kind']} {automation['name']} targets it "
                             f"({automation['state']}, "
                             f"{local._counted(automation['open_requests'], 'open request')})")
            elif action["action"] == "retire" and action["kind"] == "partition_domain":
                open_runs = action["open_runs"]
                line += (f" ({local._counted(open_runs, 'open run')} "
                         f"{'selects' if open_runs == 1 else 'select'} it)")
            elif action["action"] == "retire" and action["kind"] == "limit":
                line += (f" ({local._counted(action['holders'], 'slot')} in use, "
                         f"{local._counted(action['waiting'], 'task')} waiting; it stops "
                         "bounding its members)")
            elif action["action"] == "retire":
                line += f" ({local._counted(action['open_requests'], 'open request')})"
            elif action["action"] == "adopt":
                line += f" (from {action['managed_by']})"
            if action["kind"] == "schedule" and action["action"] in ("update", "adopt") \
                    and "state" in action:
                line += f" (now {action['state']})"
            if action["kind"] == "asset_partition" and action["action"] == "create":
                bound = {value["path"]: value.get("value") for value in action["values"]}
                line += f" (domain {bound['domain']})"
            if action["kind"] == "partition_domain" and "keys" in action:
                keys = action["keys"]
                line += (f" (keys added: {', '.join(keys['added']) or 'none'}; "
                         f"retired: {', '.join(keys['retired']) or 'none'})")
            if action["action"] == "drifted" and "drift" in action:
                state = action["drift"]["state"]
                line += (f" (an operator left it {state['before']}; the project sets "
                         f"{state['after']})")
            print(line)
            for change in _capture_changes(action, ("added", "removed")):
                print(change)
            for value in action["values"]:
                if "before" in value:
                    print(f"  {value['path']}: {json.dumps(value['before'], sort_keys=True)}"
                          f" -> {json.dumps(value['after'], sort_keys=True)}"
                          f"  ({value['origin']}, {value['source']})")
        for warning in parsed["warnings"]:
            print("warning: " + json.dumps(warning, sort_keys=True))
        if parsed["target"]["incarnation"] is None:
            print(f"target {parsed['target']['name']} has no deployment yet: everything is "
                  "created, and `rflow project apply` creates the deployment first")
        print(f"{parsed['changes']} changes; plan written to {out}")
    return 2 if options.detailed_exitcode and parsed["changes"] else 0


def _apply_command(options):
    try:
        plan = Path(options.plan_file).read_bytes()
    except OSError as exc:
        raise ProjectError(f"cannot read the plan file: {exc.strerror}") from None
    root = document = None
    target = options.target
    if options.backend is None and options.profile is None:
        try:
            named = json.loads(plan)["target"]["name"]
        except (ValueError, KeyError, TypeError):
            named = None
        target = target if target is not None else named
        root = find_root(options.project if options.project is not None else os.getcwd())
        document = load(root, target=target)
    args = ["project", "apply"]
    if options.actor is not None:
        args += ["--actor", options.actor]
    if options.source_ref is not None:
        args += ["--source-ref", options.source_ref]
    with _backend_args(options, root, document, target) as backend:
        report = json.loads(_call([*args, *backend], plan))
    if options.json:
        print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    elif report["replayed"]:
        print(f"already applied as generation {report['generation']}; nothing written")
    else:
        if report.get("created"):
            print("created the deployment")
        print(f"applied generation {report['generation']} ({report['changes']} changes)")
        for action in json.loads(plan).get("actions", ()):
            for change in _capture_changes(action, ("added", "removed")):
                print(change)
    return 0


def _capture_changes(action, changes):
    """The lines of a flow action's consumers and sources the plan adds or
    removes, with each consumer's pending count."""
    out = []
    for consumer in action.get("consumers", ()):
        if consumer["change"] in changes:
            out.append(f"  {consumer['change']} consumer {consumer['name']} of "
                       f"{consumer['asset']} ({consumer['pending']} pending)")
    for source in action.get("sources", ()):
        if source["change"] in changes:
            out.append(f"  {source['change']} source {source['name']} "
                       f"(revision {source['revision']})")
    return out


def _status_command(options):
    root = document = None
    if options.backend is None and options.profile is None:
        root = find_root(options.project if options.project is not None else os.getcwd())
        document = load(root, target=options.target)
    with _backend_args(options, root, document, options.target) as backend:
        report = json.loads(_call(["project", "status", *backend]))
    if options.json:
        print(json.dumps(report, sort_keys=True, separators=(",", ":")))
        return 0
    print(f"project {report['project'] or '(none applied)'}: generation {report['generation']}"
          f", policy generation {report['policy_generation']}")
    for flow in report["flows"]:
        print(f"  flow {flow['name']} {flow['revision']} ({flow['state']}, {flow['managed_by']})")
    for resource in report["resources"]:
        print(f"  {resource['kind']} {resource['name']} ({resource['managed_by']})")
    return 0


def run(options):
    """Run a parsed ``rflow project`` command; refusals exit 2 (1 for a plan
    with ``--detailed-exitcode``)."""
    commands = {"plan": _plan_command, "apply": _apply_command, "status": _status_command}
    if options.operation in commands:
        try:
            return commands[options.operation](options)
        except (ProjectError, local.LocalCommandError) as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 1 if getattr(options, "detailed_exitcode", False) else 2
    try:
        document = load(options.project, target=getattr(options, "target", None))
    except (ProjectError, local.LocalCommandError) as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    if options.operation == "flows":
        report = _flows_document(document)
        if options.json:
            print(json.dumps(report, sort_keys=True, separators=(",", ":")))
        else:
            for flow in report["flows"]:
                print(f"{flow['name']}\t{flow['kind']}\t{flow['file']}\t"
                      f"{local._counted(len(flow['tasks']), 'task')}")
        return 0
    try:
        ticks = _next_ticks(document, options.next)
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    if options.json:
        print(json.dumps({**document, "next_ticks": ticks}, sort_keys=True,
                         separators=(",", ":")))
    else:
        print(_human(document, ticks))
    return 0


def _next_ticks(document, count):
    """Each schedule's next ``count`` ticks after now (or its ``start``),
    computed by the bundled engine from this host's zone data as ``project
    plan`` pins it: ``{name: {"ticks": [...]}}``, or ``{"error": {code,
    message}}`` for one the engine refuses (an unknown zone on this host)."""
    # Only a schedule has ticks; a sensor, trigger or recovery evaluator
    # has none to list.
    automations = [entry for entry in _automations(document["settings"])
                   if entry["kind"] == "schedule"]
    if not automations or count == 0:
        return {}
    import time
    frame = {"version": 1, "after_ms": int(time.time() * 1000), "count": count,
             "automations": automations}
    result = local._native((["schedule-ticks"], json.dumps(frame).encode()), capture=True,
                           diagnostic=True)
    try:
        listed = json.loads(result.stdout)["schedules"] if result.returncode == 0 else None
        return {entry["name"]: {key: entry[key] for key in ("ticks", "error") if key in entry}
                for entry in listed}
    except (ValueError, KeyError, TypeError):
        raise local.LocalCommandError("schedule ticks did not complete safely") from None


def _tick_line(tick):
    line = f"    {tick['at']}  {tick.get('local', '')}"
    if tick["rule"] == "civil_gap":
        line += f"  (gap: {tick.get('named', '')} does not exist; fires at the end of the gap)"
    elif tick["rule"] == "civil_fold":
        line += "  (fold: the first of two occurrences)"
    return line


# Owner-private scratch directories of the ``--target`` commands.
#
# ``rflow run --target`` and the other commands that open a project target
# write the target's backend profile into a temporary directory that lives as
# long as the command. A command killed with SIGKILL cannot remove its own, so
# each directory is named ``rflow-KIND-PID-*`` and holds ``.lock``, which its
# process keeps locked (``flock``) while it lives. Each new directory's command
# first removes the stale ones: a directory of this user whose process is gone
# and whose lock no process holds. Another user's directory, a directory whose
# process is alive, or one without a lock is left alone. Without ``fcntl``
# (Windows) nothing is swept.
_SCRATCH_NAME = re.compile(r"rflow-(?:run|target|worker)-([1-9][0-9]{0,9})-")
_SCRATCH_LOCK = ".lock"


def _scratch_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def _scratch_held(path):
    """Whether a live process holds the lock of the directory at ``path``;
    a missing lock counts as held (the directory may be being created)."""
    try:
        descriptor = os.open(os.path.join(path, _SCRATCH_LOCK), os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return True
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return True
    finally:
        os.close(descriptor)
    return False


def sweep_scratch(root=None):
    """Remove the stale scratch directories under ``root`` (default: the
    temporary directory); return the names removed."""
    if fcntl is None:
        return []
    root = tempfile.gettempdir() if root is None else root
    try:
        names = os.listdir(root)
    except OSError:
        return []
    removed = []
    uid = os.getuid()
    for name in names:
        match = _SCRATCH_NAME.match(name)
        if match is None or int(match.group(1)) == os.getpid():
            continue
        path = os.path.join(root, name)
        try:
            info = os.lstat(path)
        except OSError:
            continue
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != uid:
            continue
        if _scratch_alive(int(match.group(1))) or _scratch_held(path):
            continue
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.lexists(path):
            removed.append(name)
    return removed


@contextlib.contextmanager
def scratch(kind):
    """A new owner-private scratch directory ``rflow-KIND-PID-*`` for the
    length of the block, locked while this process lives; stale ones are
    removed first."""
    sweep_scratch()
    with tempfile.TemporaryDirectory(prefix=f"rflow-{kind}-{os.getpid()}-") as temp:
        descriptor = os.open(os.path.join(temp, _SCRATCH_LOCK),
                             os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            if fcntl is not None:
                fcntl.flock(descriptor, fcntl.LOCK_EX)
            yield temp
        finally:
            os.close(descriptor)
