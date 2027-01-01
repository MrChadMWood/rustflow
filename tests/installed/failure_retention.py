"""Exception-text retention policy for installed lanes.

Product rule (docs/formats/attempt-lifecycle.md; D5 and G6 of
docs/development/web-app-design.md): an attempt that did not succeed may
retain one bounded, redacted failure message in
`attempt_lifecycle.failure_message`. Nothing else is retained from a task
body: no source, path, stdout, stderr, traceback or payload, and no exception
text in plans, receipts, bundles or any other table.

Failing fixtures raise `FAILURE_EXCEPTION`. Its plain part `FAILURE_TEXT` must
appear exactly in the redacted failure message and nowhere else in the store.
Its credential-shaped parts, `password=<SENTINELS[2]>` and the 40-character
opaque key `SENTINELS[3]`, must appear only as `[REDACTED]`; the shared raw-byte
and command-output guards keep checking that those values are absent
everywhere, together with the stdout and stderr sentinels.
"""

import json
import shutil
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import SENTINELS, require

FAILURE_TEXT = "G1_FAILURE_MESSAGE_81C2E9"
FAILURE_EXCEPTION = f"{FAILURE_TEXT} password={SENTINELS[2]} key {SENTINELS[3]}"
REDACTED_TEXT = f"{FAILURE_TEXT} password=[REDACTED] key [REDACTED]"
LIFECYCLE = ("attempt_lifecycle", "failure_message")
# The execution engine keeps the message in the attempt's diagnostic report.
ENGINE_REPORT = ("attempt", "report")


def failure_message(kind="RuntimeError"):
    """The exact retained message for `kind(FAILURE_EXCEPTION)`."""
    return f"{kind}: {REDACTED_TEXT}"


def check_attempt_failures(report, expected):
    """Check `rflow inspect --attempts` JSON against `{task: exception class}`.

    Each listed task has at least one attempt whose failure message is exactly
    the redacted fixture text; no other attempt carries the plain marker.
    """
    if isinstance(report, str):
        report = json.loads(report)
    if report.get("schema") == "rustflow.engine-inspect/1":
        # Engine attempt history (`rflow inspect --attempts`): every attempt.
        report = {"attempts": [
            {"invocation": {"task": row["task"]}, "report": attempt.get("report")}
            for row in report["invocations"] for attempt in row["attempts"]
        ]}
    elif report.get("route") == "engine":
        # An engine run report carries each task's current-attempt message.
        report = {"attempts": [
            {"invocation": {"task": task}, "report": {"failure_message": row["failure_message"]}}
            for task, row in report["tasks"].items() if "failure_message" in row
        ]}
    seen = {}
    for attempt in report["attempts"]:
        task = attempt["invocation"]["task"]
        message = (attempt.get("report") or {}).get("failure_message")
        if message is None or FAILURE_TEXT not in message:
            continue
        require(
            task in expected and message == failure_message(expected[task]),
            f"{task}: unexpected retained failure message {message!r}",
        )
        seen[task] = seen.get(task, 0) + 1
    require(
        seen.keys() == expected.keys(),
        f"redacted failure message missing for {sorted(expected.keys() - seen.keys())}",
    )
    return seen


def _check_value(where, value, messages):
    if where == LIFECYCLE:
        require(value in messages, f"unexpected retained failure message {value!r}")
    elif where == ENGINE_REPORT:
        if isinstance(value, str) and value.startswith("\\\\x"):
            value = bytes.fromhex(value[3:])  # a PostgreSQL COPY bytea value
        report = json.loads(value)
        message = report.pop("failure_message", None)
        require(
            message in messages and FAILURE_TEXT not in json.dumps(report),
            f"unexpected retained failure message {message!r}",
        )
    else:
        require(False, f"exception text retained outside failure_message: {where}")


def check_sqlite_retention(db, messages):
    """Exception text is only in redacted failure messages of a SQLite store.

    Scans a private copy (with its WAL) column by column, as text and as bytes.
    `messages` is the set of allowed failure_message values. Returns how many
    rows hold the marker.
    """
    db = Path(db)
    marker = FAILURE_TEXT.encode()
    hits = 0
    with tempfile.TemporaryDirectory(prefix="rf-retention-") as temp:
        copy = Path(temp) / db.name
        for suffix in ("", "-wal"):
            source = db.with_name(db.name + suffix)
            if source.exists():
                shutil.copyfile(source, copy.with_name(copy.name + suffix))
        with closing(sqlite3.connect(copy)) as conn:
            tables = [
                name
                for (name,) in conn.execute(
                    "SELECT name FROM sqlite_schema WHERE type = 'table'"
                    " AND name NOT LIKE 'sqlite_%'"
                )
            ]
            for table in tables:
                quoted = '"' + table.replace('"', '""') + '"'
                columns = [row[1] for row in conn.execute(f"PRAGMA table_info({quoted})")]
                for column in columns:
                    name = '"' + column.replace('"', '""') + '"'
                    rows = conn.execute(
                        f"SELECT {name} FROM {quoted}"
                        f" WHERE instr(CAST({name} AS BLOB), ?) > 0",
                        (marker,),
                    ).fetchall()
                    for (value,) in rows:
                        hits += 1
                        _check_value((table, column), value, messages)
    return hits


def check_postgres_retention(dump, messages):
    """Exception text is only in redacted failure messages of a pg_dump.

    `dump` is `Journey.snapshot(db)`. Text and hex-encoded bytea values are
    both searched; any match outside a `failure_message` COPY value fails.
    """
    needles = (FAILURE_TEXT, FAILURE_TEXT.encode().hex())
    table, columns, hits = None, None, 0
    for line in dump:
        if table is None and line.startswith("COPY ") and line.endswith(" FROM stdin;"):
            head = line[len("COPY "):-len(" FROM stdin;")]
            name, _, rest = head.partition(" (")
            table = name.rpartition(".")[2].strip('"')
            columns = [part.strip().strip('"') for part in rest.rstrip(")").split(",")]
            continue
        if table is not None and line == "\\.":
            table = columns = None
            continue
        if not any(needle in line.lower() or needle in line for needle in needles):
            continue
        require(table is not None, "exception text retained outside table data")
        values = line.split("\t")
        require(len(values) == len(columns), f"unparsable COPY row in {table}")
        for column, value in zip(columns, values):
            if any(needle in value.lower() or needle in value for needle in needles):
                hits += 1
                _check_value((table, column), value, messages)
    return hits
