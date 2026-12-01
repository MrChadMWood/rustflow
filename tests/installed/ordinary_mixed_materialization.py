"""Qualify the installed SQLite two-asset mixed-output materialization route."""

import argparse
import hashlib
import json
import os
import re
import select
import socket
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, SENTINELS, check_report, command, db_snapshot, require
from ordinary_multi_materialization import content_id, slots
from ordinary_rerun import check_effects, install

A, B = KEYS = ("ns:a", "ns:b")
DECLARATION = f"@task(assets={list(KEYS)!r})"
SOURCE = f'''\
"""Installed selected-rerun fixture: import probe 86d71120."""

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from flow_sdk.local import COMPLETED_EMPTY, task


{DECLARATION}
def producer():
    if Path("observe").exists():
        with closing(sqlite3.connect("file:run.sqlite?mode=ro", uri=True)) as con:
            assert not con.execute("SELECT commit_id FROM accepted").fetchall()
            assert not con.execute("SELECT commit_id FROM outcome_outbox").fetchall()
            Path("live-scope").write_text(json.dumps({{
                "writes": con.execute("SELECT run, revision, task, kind, name, slice FROM declared_write ORDER BY name").fetchall(),
                "reservation": con.execute("SELECT run, revision, task, epoch, generation, released FROM write_reservation").fetchall(),
                "attempt": con.execute("SELECT run, revision, task, epoch, id, worker, deadline FROM attempt").fetchall(),
            }}))
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\\n")
        effect.flush()
        os.fsync(effect.fileno())
    BODY
'''

# Fail the SQL statement that would publish the outbox, after the CAS write.
# This modifies only a disposable fault-injection database, never the ordinary cases.
ROLLBACK = """\
with closing(sqlite3.connect("run.sqlite")) as con:
        con.execute("CREATE TRIGGER journey_rollback BEFORE INSERT ON outcome_outbox "
                    "BEGIN SELECT RAISE(ABORT, 'journey rollback'); END")
        con.commit()
    """

SDK = """\
import json
import sys

from flow_sdk.local import (
    LocalCommandError, LocalRunIncomplete, inspect_materialization, materialize,
)

verb, target, db, raw = sys.argv[1:]
options = json.loads(raw)
try:
    if verb == "materialize":
        report = materialize(target, db or None, **options)
    else:
        assert verb == "inspect"
        report = inspect_materialization(target, db)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(exc.returncode)
except (LocalCommandError, ValueError) as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""


def check_mixed_report(report, key, status, empty):
    evidence = report.get("mixed_outputs")
    expected = {"version": 1, "task": "producer", "asset": key, "status": status}
    if status == "succeeded":
        expected["mixed_outputs"] = evidence
        require(
            isinstance(evidence, dict)
            and evidence.keys() == {"materialized", "completed_empty"}
            and evidence["materialized"].keys() == set(KEYS) - {empty}
            and evidence["completed_empty"].keys() == {empty},
            "wrong mixed batch roles",
        )
        [materialized] = evidence["materialized"].values()
        require(
            materialized.keys() == {"id", "commit", "artifact"}, "wrong materialization"
        )
        require(
            evidence["completed_empty"][empty] == {"commit": materialized["commit"]}
            and isinstance(materialized["commit"], str)
            and materialized["commit"],
            "empty key has artifact evidence or a different commit",
        )
    require(
        report == expected and type(report["version"]) is int, "wrong report envelope"
    )
    return evidence


def check_native(db, live, status, batch, empty):
    # Rebuild exact public asset/coordinate/binding identities independently.
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        [(run, revision, task, epoch, count, required, state)] = con.execute(
            "SELECT run, revision, task, epoch, scope_count, required_outputs, state FROM invocation"
        )
        identity = (run, revision, task, epoch)
        require(
            run == "local-materialization-v1"
            and task == "producer"
            and epoch == 1
            and count == 2,
            "wrong invocation or scope count",
        )
        pinned = {}
        for key, (asset, coordinate) in slots(KEYS).items():
            pinned[key] = {
                "asset": asset,
                "coordinate": coordinate,
                "binding": content_id(
                    "asset_binding",
                    {
                        "preview": run,
                        "coordinate": coordinate,
                        "revision": revision,
                        "task": task,
                    },
                ),
            }
        require(
            json.loads(required)
            == {
                "slots": sorted(pinned.values(), key=lambda row: row["coordinate"]),
                "empty_coordinate": pinned[empty]["coordinate"],
            },
            "wrong required output slots or completed-empty role pin",
        )
        writes = con.execute(
            "SELECT run, revision, task, kind, name, slice FROM declared_write ORDER BY name"
        ).fetchall()
        require(
            writes
            == sorted(
                (*identity[:3], "asset", slot["asset"], "") for slot in pinned.values()
            ),
            "expected exactly two whole-asset writes",
        )
        [(a_run, a_rev, a_task, a_epoch, attempt, worker, deadline, attempt_state)] = (
            con.execute(
                "SELECT run, revision, task, epoch, id, worker, deadline, state FROM attempt"
            )
        )
        require(
            (a_run, a_rev, a_task, a_epoch) == identity and deadline > 0,
            "wrong exact attempt",
        )
        reservation = con.execute(
            "SELECT run, revision, task, epoch, generation, released FROM write_reservation"
        ).fetchall()
        require(
            reservation == [(*identity, 1, int(status == "succeeded"))],
            "wrong scope release",
        )
        require(
            live
            == {
                "writes": [list(row) for row in writes],
                "reservation": [[*identity, 1, 0]],
                "attempt": [[*identity, attempt, worker, deadline]],
            },
            "claim was not reserved before effects or the exact claim changed",
        )
        receipts = con.execute(
            "SELECT run, revision, task, epoch, commit_id, succeeded, bundle FROM accepted"
        ).fetchall()
        outbox = con.execute("SELECT commit_id, pending FROM outcome_outbox").fetchall()
        if status in ("held", "rollback"):
            require(not receipts and not outbox, f"{status}: accepted partial evidence")
            if status == "held":
                require(
                    state in ("held", "cancel_held") and attempt_state == "held",
                    "worker loss did not durably hold the exact reservation",
                )
            else:
                require(
                    con.execute(
                        "SELECT name FROM sqlite_schema WHERE name='journey_rollback'"
                    ).fetchall()
                    == [("journey_rollback",)],
                    "rollback trigger was not installed",
                )
            return
        commit = f"local:{attempt}"
        [(r_run, r_rev, r_task, r_epoch, actual, succeeded, raw)] = receipts
        require(
            (r_run, r_rev, r_task, r_epoch, actual) == (*identity, commit)
            and outbox == [(commit, 1)]
            and state == attempt_state == "accepted",
            "expected one accepted attempt and one pending outbox entry",
        )
        if status == "failed":
            require(
                succeeded == 0 and raw is None,
                "failed attempt retained output evidence",
            )
            return
        [(workspace,)] = con.execute("SELECT namespace FROM deployment")
        outputs = []
        for key, slot in pinned.items():
            coordinate = slot["coordinate"]
            row = {"coordinate": coordinate, "binding": slot["binding"]}
            if key == empty:
                row["kind"] = "completed_empty"
            else:
                record = batch["materialized"][key]
                digest = hashlib.sha256(
                    f"rustflow/native-materialization/v1\0{workspace}\0{commit}\0{coordinate}".encode()
                ).hexdigest()
                require(
                    record["id"] == f"materialization:sha256:{digest}"
                    and record["commit"] == commit
                    and record["artifact"]["workspace_id"] == workspace,
                    "materialization is not bound to the exact commit and coordinate",
                )
                row.update(kind="materialized", artifact=record["artifact"])
            outputs.append(row)
        require(
            succeeded == 1
            and json.loads(raw)
            == {
                "format": "result-bundle-v1",
                "workspace": workspace,
                "status": "SUCCEEDED",
                "returned": None,
                "checks": [],
                "outputs": sorted(outputs, key=lambda row: row["coordinate"]),
            },
            "receipt did not accept exactly the two mixed outputs",
        )
        return workspace


def check_artifact(cas, payload, workspace=None, artifact=None):
    [blob] = list(cas.glob("*/blob-*"))
    digest = hashlib.sha256(payload).hexdigest()
    require(
        blob.name == f"blob-{digest}" and blob.read_bytes() == payload,
        "wrong CAS bytes",
    )
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", blob.parent.name),
        "wrong CAS workspace",
    )
    if artifact is not None:
        require(
            blob.parent.name == workspace
            and artifact
            == {
                "format": "artifact-ref-v1",
                "backend": "local",
                "workspace_id": workspace,
                "blob_digest": f"sha256:{digest}",
                "byte_count": str(len(payload)),
            },
            "wrong local artifact reference",
        )


def check_journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()
    driver = root / "sdk.py"
    driver.write_text(SDK, encoding="utf-8")
    sdk = [python, "-I", driver]
    module = command(
        "locate installed engine",
        [python, "-I", "-c", "from flow_sdk import local; print(local.__file__)"],
        operator,
        env,
    ).strip()
    native = Path(module).with_name("_bin") / "flow-local"
    require(native.is_file(), "missing installed native engine")

    def case(label, body, *, fixture=SOURCE):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        source.write_text(fixture.replace("BODY", body), encoding="utf-8")
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def cli(source, db, cas, empty=A):
        return [
            flow,
            "materialize",
            source,
            "--db",
            db,
            "--artifact-root",
            cas,
            "--empty-asset",
            empty,
        ]

    def sdk_run(source, db, **options):
        return [*sdk, "materialize", source, db, json.dumps(options)]

    def wire(source, empty):
        return {
            "version": 1,
            "source": source.read_text(encoding="utf-8"),
            "artifacts": True,
            "empty_asset": empty,
            "tasks": [{"name": "producer", "inputs": {}, "assets": list(KEYS)}],
        }

    def native_run(label, backend, plan, cwd, *, code, settings=env):
        result = subprocess.run(
            [native, "materialize", *backend, "--python", python, "--workers", "1"],
            cwd=cwd,
            env=settings,
            input=json.dumps(plan),
            text=True,
            capture_output=True,
            timeout=20,
            check=False,
        )
        require(
            not any(
                token in result.stdout or token in result.stderr for token in SENTINELS
            ),
            f"{label}: task output leaked",
        )
        require(
            result.returncode == code,
            f"{label}: expected {code}, got {result.returncode}: {result.stderr}",
        )
        return result.stdout

    def inspect(db, key, *, via_sdk=False, code=0):
        argv = (
            [*sdk, "inspect", key, db, "{}"]
            if via_sdk
            else [flow, "inspect-materialization", key, "--db", db]
        )
        return command(f"inspect {key}", argv, operator, env, code=code)

    mixed = f"return {{{B!r}: b'x' * 2048, {A!r}: COMPLETED_EMPTY}}"
    modes = {
        "cli": (mixed, A, b"x" * 2048, "succeeded"),
        "sdk": (f"return {{{A!r}: b'', {B!r}: COMPLETED_EMPTY}}", B, b"", "succeeded"),
        "native": (mixed, A, b"x" * 2048, "succeeded"),
        "rollback": (ROLLBACK + mixed, A, b"x" * 2048, "rollback"),
        "loss": ("os._exit(23)", A, None, "held"),
    }
    for name, value in {
        "missing-empty": f"{{{B!r}: b'x'}}",
        "missing-bytes": f"{{{A!r}: COMPLETED_EMPTY}}",
        "extra": f"{{{B!r}: b'x', {A!r}: COMPLETED_EMPTY, 'ns:c': b''}}",
        "swapped": f"{{{A!r}: b'x', {B!r}: COMPLETED_EMPTY}}",
        "all-empty": f"{{{A!r}: COMPLETED_EMPTY, {B!r}: COMPLETED_EMPTY}}",
        "all-bytes": f"{{{A!r}: b'', {B!r}: b'x'}}",
        "none-at-empty": f"{{{A!r}: None, {B!r}: b'x'}}",
        "wrong-bytes-type": f"{{{A!r}: COMPLETED_EMPTY, {B!r}: bytearray(b'x')}}",
        "oversize": f"{{{A!r}: COMPLETED_EMPTY, {B!r}: b'x' * 2049}}",
        "wrong-container": f"[({A!r}, COMPLETED_EMPTY), ({B!r}, b'x')]",
        "bare-empty": "COMPLETED_EMPTY",
        "bare-none": "None",
    }.items():
        modes[name] = (f"return {value}", A, None, "failed")
    modes["exception"] = (
        'raise RuntimeError("G1_SENTINEL_EXCEPTION_81C2E9")',
        A,
        None,
        "failed",
    )

    for label, (body, empty, payload, status) in modes.items():
        cwd, source, db, cas = case(label, body)
        (cwd / "observe").touch()
        opts = {"artifact_root": str(cas), "empty_asset": empty}
        code = {"succeeded": 0, "failed": 1}.get(status, 2)
        argv = (
            sdk_run(source, db, **opts)
            if label in ("sdk", "none-at-empty")
            else cli(source, db, cas, empty)
        )
        stdout = (
            native_run(
                label,
                ["--db", db, "--artifact-root", cas],
                wire(source, empty),
                cwd,
                code=code,
            )
            if label == "native"
            else command(label, argv, cwd, env, code=code)
        )
        report = json.loads(stdout) if code < 2 else None
        require(
            code < 2 or not stdout,
            f"{label}: uncertain command emitted a completion report",
        )
        batch = (
            check_mixed_report(report, A, status, empty) if report is not None else None
        )
        live = json.loads((cwd / "live-scope").read_text(encoding="utf-8"))
        workspace = check_native(db, live, status, batch, empty)
        check_effects(cwd, {"producer": 1})
        if status == "succeeded":
            check_artifact(
                cas,
                payload,
                workspace,
                next(iter(batch["materialized"].values()))["artifact"],
            )
        elif status == "rollback":
            check_artifact(
                cas, payload
            )  # An orphan is not an accepted materialization.
        else:
            require(
                not list(cas.glob("*/blob-*")), f"{label}: wrote a sibling artifact"
            )
        before = db_snapshot(db, ignore_empty_wal=True)
        imports = (cwd / "source-imports").read_bytes()
        for repeat in (
            argv,
            [flow, "resume", source, "--db", db],
            [flow, "recovery-status", "--db", db],
        ):
            require(
                not command(f"{label}: refuse continuation", repeat, cwd, env, code=2),
                "unsupported continuation emitted a report",
            )
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if status == "succeeded":
            copy = root / "restore-copy"
            copy.write_bytes(payload)
            cas.mkdir(mode=0o700)
            require(
                not command(
                    "mixed artifact restore refused",
                    [
                        flow,
                        "artifact-restore",
                        "producer",
                        copy,
                        "--db",
                        db,
                        "--artifact-root",
                        cas,
                    ],
                    operator,
                    env,
                    code=2,
                )
                and not list(cas.iterdir()),
                "restore published a report or changed the virgin CAS",
            )
            cas.rmdir()
            copy.unlink()
        db.chmod(0o400)
        for key in KEYS:
            for via_sdk in (False, True):
                retained = json.loads(inspect(db, key, via_sdk=via_sdk))
                expected_status = status
                if status == "rollback":
                    expected_status = retained["status"]
                    require(
                        expected_status in ("in_flight", "held"),
                        "rollback became terminal",
                    )
                check_mixed_report(retained, key, expected_status, empty)
                if report is None:
                    report = retained
                require(
                    retained == {**report, "asset": key},
                    f"{label}: inspection changed the batch",
                )
        require(
            not inspect(db, "ns:unknown", code=2), "undeclared asset returned a batch"
        )
        require(
            db_snapshot(db, ignore_empty_wal=True) == before,
            f"{label}: reader or refusal changed SQLite",
        )
        require(
            imports
            and (cwd / "source-imports").read_bytes() == imports
            and not cas.exists()
            and not list(operator.iterdir()),
            "inspection ran source or touched CAS",
        )
        check_effects(cwd, {"producer": 1})

    def untouched(cwd, source, cas):
        require(
            set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
            "preflight ran source, initialized storage or left other effects",
        )

    cwd, source, db, cas = case("preflight", mixed)
    base = cli(source, db, cas)
    for argv in (
        [*base, "--asset", A],
        [*base, "--asset", A, "--asset", B],
        [*base, "--completed-empty"],
        [*base, "--dry-run"],
        [*base, "--placement", cwd / "placement.json"],
        [*base, "--workers", "2"],
        cli(source, db, cas, "ns:foreign"),
        cli(source, db, cas, "not-a-key"),
        [flow, "materialize", source, "--db", db, "--empty-asset", A],
        sdk_run(source, db, artifact_root=str(cas), empty_asset=True),
        sdk_run(source, db, artifact_root=str(cas), empty_asset=A, assets=list(KEYS)),
        sdk_run(
            source, db, artifact_root=str(cas), empty_asset=A, completed_empty=True
        ),
    ):
        require(
            not command("unsupported mixed options", argv, cwd, env, code=2),
            "preflight emitted a report",
        )
        untouched(cwd, source, cas)

    plan = wire(source, A)
    sqlite_args = ["--db", db, "--artifact-root", cas]
    for patch in (
        {"empty_asset": True},
        {"empty_asset": "ns:foreign"},
        {"artifacts": False},
        {"completed_empty": True},
        {"requested_asset": A},
        {"requested_assets": list(KEYS)},
        {"tasks": [{**plan["tasks"][0], "assets": [A, "ns:other"]}]},
    ):
        require(
            not native_run(
                f"native preflight {patch}", sqlite_args, {**plan, **patch}, cwd, code=2
            ),
            "unsupported native plan emitted a report",
        )
        untouched(cwd, source, cas)

    # A valid, reachable socket setting: PG mixed must refuse before it connects,
    # not merely fail to resolve a DSN or fail to initialize a missing database.
    with socket.socket(socket.AF_UNIX) as trap:
        trap.bind(str(root / ".s.PGSQL.5432"))
        trap.listen()
        postgres_env = {
            **env,
            "RUSTFLOW_POSTGRES_DSN": f"host='{root}' dbname=journey user=journey",
        }
        for argv in (
            [
                flow,
                "materialize",
                source,
                "--postgres",
                "--artifact-root",
                cas,
                "--empty-asset",
                A,
            ],
            sdk_run(source, "", postgres=True, artifact_root=str(cas), empty_asset=A),
        ):
            require(
                not command("PostgreSQL mixed", argv, cwd, postgres_env, code=2),
                "PG emitted a report",
            )
            untouched(cwd, source, cas)
        require(
            not native_run(
                "native PostgreSQL mixed",
                ["--postgres", "--artifact-root", cas],
                plan,
                cwd,
                code=2,
                settings=postgres_env,
            ),
            "native PG emitted a report",
        )
        require(
            not select.select([trap], [], [], 0)[0],
            "mixed route attempted a PostgreSQL connection",
        )
        untouched(cwd, source, cas)

    seed = "\n\n@task\ndef seed():\n    return None\n"
    for label, fixture in {
        "one-asset": SOURCE.replace(DECLARATION, f"@task(assets={[A]!r})"),
        "three-assets": SOURCE.replace(
            DECLARATION, f"@task(assets={[A, B, 'ns:c']!r})"
        ),
        "extra-task": SOURCE + seed,
        "control-edge": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', after=["seed"])'
        )
        + seed,
        "input-edge": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', inputs={"value": "seed"})'
        ).replace("def producer():", "def producer(value):")
        + seed,
        "retry": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ', retry={"delay_ms": 1})'
        ),
        "subsettable": SOURCE.replace(
            DECLARATION, DECLARATION[:-1] + ", subsettable=True)"
        ).replace("def producer():", "def producer(requested_asset):"),
    }.items():
        cwd, source, db, cas = case(label, mixed, fixture=fixture)
        preview = (
            [flow, "materialize", source, "--dry-run", "--asset", A]
            if label == "subsettable"
            else [flow, "plan", source]
        )
        command(f"static plan {label}", preview, cwd, env)
        for argv in (
            cli(source, db, cas),
            sdk_run(source, db, artifact_root=str(cas), empty_asset=A),
        ):
            require(
                not command(f"unsupported {label}", argv, cwd, env, code=2),
                "unsupported plan emitted a report",
            )
            untouched(cwd, source, cas)

    # Do not reinterpret None, the standalone marker, or an ordinary byte batch.
    cwd, source, db, _ = case("ordinary-none", "return None")
    check_report(
        command("ordinary None", [flow, "run", source, "--db", db], cwd, env),
        {"producer": ("succeeded", None)},
    )
    require(not inspect(db, A, code=2), "ordinary None produced asset evidence")
    check_effects(cwd, {"producer": 1})
    cwd, source, db, cas = case(
        "standalone-empty",
        "return COMPLETED_EMPTY",
        fixture=SOURCE.replace(DECLARATION, f"@task(assets={[A]!r})"),
    )
    legacy = json.loads(
        command(
            "standalone empty",
            [flow, "materialize", source, "--db", db, "--completed-empty"],
            cwd,
            env,
        )
    )
    require(
        set(legacy) == {"version", "task", "asset", "status", "completed_empty"}
        and legacy["status"] == "succeeded"
        and legacy["completed_empty"].keys() == {"commit"}
        and not list(cas.iterdir())
        and json.loads(inspect(db, A)) == legacy,
        "standalone empty did not retain its distinct contract",
    )
    check_effects(cwd, {"producer": 1})
    cwd, source, db, cas = case("ordinary-bytes", f"return {{{A!r}: b'', {B!r}: b'x'}}")
    legacy = json.loads(
        command(
            "ordinary batch",
            [flow, "materialize", source, "--db", db, "--artifact-root", cas],
            cwd,
            env,
        )
    )
    require(
        set(legacy) == {"version", "task", "asset", "status", "materializations"}
        and legacy["status"] == "succeeded"
        and legacy["materializations"].keys() == set(KEYS)
        and legacy["materializations"][A]["artifact"]["byte_count"] == "0"
        and len(list(cas.glob("*/blob-*"))) == 2
        and json.loads(inspect(db, B)) == {**legacy, "asset": B},
        "ordinary byte batch did not retain both materializations",
    )
    check_effects(cwd, {"producer": 1})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-mixed-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / ".s.PGSQL.5432")) < 108,
                "set a shorter TMPDIR for Unix sockets",
            )
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            check_journey(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(
            f"FAIL installed ordinary mixed materialization (SQLite): {exc}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed ordinary mixed materialization (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
