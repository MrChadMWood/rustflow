"""Verify installed single and batch artifact-input publication on SQLite and PG16."""

import argparse
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from local_preview import FIXTURES, ROOT, SENTINELS, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, receipts
from ordinary_materialization_dag import check_receipts
from ordinary_multi_materialization import slots
from ordinary_renewal import now_ms, wait_for
from ordinary_rerun import check_effects, install
from ordinary_scalar_batch_materialization import check_native as check_batch_contract
from ordinary_scalar_materialization import write_postgres_reader
from postgres_preview import Journey

ASSET = "ns:a"
PAYLOAD = bytes(range(256)) * 8
KEYS = ("ns:c", "ns:b", "ns:a", "ns:d")
PENDING = {"version": 1, "task": "producer", "asset": ASSET, "status": "pending"}
FOLLOWERS = {"middle": False, "leaf": None}


def check_reference(cas, ref, data):
    workspace = ref["workspace_id"]
    digest = hashlib.sha256(data).hexdigest()
    require(
        re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
        and ref
        == {
            "format": "artifact-ref-v1",
            "backend": "local",
            "workspace_id": workspace,
            "blob_digest": f"sha256:{digest}",
            "byte_count": str(len(data)),
        },
        "report must expose only the bounded ordinary reference",
    )
    return cas / workspace / ("blob-" + digest)


def prerequisite(db, pg):
    [(task, commit, ok, bundle, pending)] = [
        row for row in receipts(db, pg) if row[0] == "z_prepare"
    ]
    require(ok == pending == 1, f"{task}: missing success receipt or outbox")
    require(
        bundle["status"] == "SUCCEEDED" and bundle["outputs"] == bundle["checks"] == [],
        "ordinary prerequisite published data or checks",
    )
    returned = bundle["returned"]
    require(
        returned == {"kind": "artifact", "artifact": returned["artifact"]},
        "invalid return",
    )
    return commit, returned["artifact"]


def graph(stdout, outcome, followers, *, blocked=False):
    report = json.loads(stdout)
    downstream = {"z_prepare": outcome}
    downstream.update(
        {
            name: {"status": "blocked"}
            if blocked
            else {"status": "succeeded", "value": value}
            for name, value in followers.items()
        }
    )
    require(
        type(report["version"]) is int
        and report
        == {
            "version": 1,
            "producer": report["producer"],
            "downstream": downstream,
        },
        "wrong DAG report or prerequisite evidence",
    )
    if not blocked:
        for name, value in followers.items():
            require(
                type(report["downstream"][name]["value"]) is type(value),
                f"{name}: lost scalar type",
            )
    return report["producer"]


def check_publication(
    cas, producer, receipt, keys, prerequisite_commit, input_blob, data
):
    producer_commit, bundle = receipt
    require(producer_commit != prerequisite_commit, "reused prerequisite receipt")
    field = "materializations" if len(keys) > 1 else "materialization"
    records = producer[field] if len(keys) > 1 else {ASSET: producer[field]}
    require(
        type(producer["version"]) is int
        and producer == {**PENDING, "status": "succeeded", field: producer[field]}
        and records.keys() == set(keys),
        "wrong producer publication report",
    )
    by_coordinate = {row["coordinate"]: row for row in bundle["outputs"]}
    require(
        bundle["status"] == "SUCCEEDED"
        and bundle["checks"] == []
        and bundle["returned"] is None
        and bundle["workspace"] == input_blob.parent.name
        and len(bundle["outputs"]) == len(by_coordinate) == len(keys),
        "expected exactly one required output per key on the producer receipt",
    )
    if len(keys) > 1:
        require(
            len(data) == 2048
            and sum(
                int(row["artifact"]["byte_count"]) for row in by_coordinate.values()
            )
            == 2048,
            "input and aggregate output must independently reach their 2 KiB bounds",
        )
    digest = hashlib.sha256(data).hexdigest()
    blobs = {input_blob}
    for index, (key, (_, coordinate)) in enumerate(slots(keys).items()):
        header = json.dumps(
            [prerequisite_commit, digest] + ([key] if len(keys) > 1 else [])
        )
        payload = header.encode("ascii")
        if len(keys) > 1:
            length = 512 if index else 2048 - 512 * (len(keys) - 1)
            payload += data[: length - len(payload)]
        record = records[key]
        output = by_coordinate[coordinate]
        ref = record["artifact"]
        identity = hashlib.sha256(
            f"rustflow/native-materialization/v1\0{bundle['workspace']}\0{producer_commit}\0{coordinate}".encode()
        ).hexdigest()
        require(
            record
            == {
                "id": f"materialization:sha256:{identity}",
                "commit": producer_commit,
                "artifact": ref,
            }
            and output["kind"] == "materialized"
            and output["artifact"] == ref
            and ref["workspace_id"] == bundle["workspace"],
            f"{key}: evidence did not match the required slot on the one producer commit",
        )
        blob = check_reference(cas, ref, payload)
        require(
            blob not in blobs and blob.read_bytes() == payload,
            f"{key}: wrong output bytes",
        )
        blobs.add(blob)
    require(set(cas.glob("*/blob-*")) == blobs, "unexpected CAS blobs")


@contextmanager
def instrument_native(root, python, env, gdb):
    site = command(
        "locate private native binary",
        [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        root,
        env,
    ).strip()
    native = Path(site) / "flow_sdk/_bin/flow-local"
    require(
        native.is_relative_to(root / "venv"), "instrument only the test installation"
    )
    saved = native.with_name("flow-local.saved")
    native.rename(saved)
    try:
        debugger = shlex.join(
            [
                str(gdb),
                "-q",
                "-nx",
                "-batch",
                "--return-child-result",
                "-x",
                str(FIXTURES / "artifact_input_fault.gdb"),
                "--args",
                str(saved),
            ]
        )
        native.write_text(
            "#!/bin/sh\n"
            # Inspection must use the uninstrumented binary even in this case.
            'if [ "$1" != materialize ]; then\n'
            f'  exec {shlex.quote(str(saved))} "$@"\n'
            "fi\n"
            "cat > fault-request || exit 90\n"
            f'{debugger} "$@" > fault-gdb.log 2>&1\n'
            "code=$?\n"
            "[ ! -f fault-stdout ] || cat fault-stdout\n"
            'exit "$code"\n',
            encoding="utf-8",
        )
        native.chmod(0o700)
        yield
    finally:
        saved.replace(native)


def journey(root, flow, python, env, *, pg=None, gdb=None):
    cases = root / ("postgres" if pg else "sqlite")
    operator = cases / "operator"
    operator.mkdir(parents=True)
    driver = operator / "sdk.py"
    shutil.copyfile(FIXTURES / "materialization_sdk.py", driver)
    sdk = [python, "-I", driver]
    text = (FIXTURES / "artifact_input_materialization.py").read_text(encoding="utf-8")
    short = text[: text.index('\n\n@task(after=["producer"])')]

    def case(label, data, keys, *, mode=None, followers=False):
        cwd = cases / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        variant = text if followers else short
        if len(keys) > 1:
            variant = variant.replace('assets=["ns:a"]', f"assets={json.dumps(keys)}")
            (cwd / "batch-case.json").write_text(
                json.dumps([mode, keys]), encoding="ascii"
            )
        if pg:
            db = "artifact_input_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
            write_postgres_reader(cwd, pg, db)
        source.write_text(variant, encoding="utf-8")
        (cwd / "seed").write_bytes(data)
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def materialize(route, source, db, cas):
        if route == "sdk":
            return [*sdk, "materialize", source, "--postgres" if pg else db, cas]
        return [flow, "materialize", source, *backend(db), "--artifact-root", cas]

    def inspect(route, asset, db):
        if route == "sdk":
            return [*sdk, "inspect-materialization", asset, "--postgres" if pg else db]
        return [flow, "inspect-materialization", asset, *backend(db)]

    def invoke(label, argv, db, cwd=operator, *, code=0):
        label = f"{cases.name} {label} ({cwd.name})"
        # The SDK driver keeps the engine stderr of its last refused call; show
        # it when the exit code is wrong and never leave it in the operator.
        engine = driver.with_name("engine-stderr.log")
        try:
            if pg:
                return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
            return command(label, argv, cwd, env, code=code)
        except AssertionError as exc:
            if not engine.is_file():
                raise
            detail = engine.read_text(encoding="utf-8", errors="replace")[-4000:]
            if any(token in detail for token in (pg.sentinels if pg else SENTINELS)):
                detail = "(withheld: it contains a secret or task-output sentinel)"
            raise AssertionError(f"{exc}\nengine stderr kept by the SDK driver:\n{detail}") from None
        finally:
            engine.unlink(missing_ok=True)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def inspect_offline(
        cwd, source, db, cas, keys, producer, effects, *, restart=False
    ):
        before = snapshot(db)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, "the import probe missed execution")
        source.unlink()
        cas.rename(cwd / "offline-cas")
        if pg:
            if restart:
                pg.crash_and_reopen()
                after = snapshot(db)
                check_postgres_restart(before, after)
                before = after
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "read-only inspection precondition not met",
            )
        for asset in (*keys, "ns:extra"):
            for route in ("cli", "sdk"):
                result = invoke(
                    "offline inspection",
                    inspect(route, asset, db),
                    db,
                    code=0 if asset in keys else 2,
                )
                if asset in keys:
                    persisted = json.loads(result)
                    require(
                        persisted == {**producer, "asset": asset}
                        and type(persisted["version"]) is int,
                        f"{cwd.name}/{asset}: offline inspection changed evidence",
                    )
                else:
                    require(
                        not result,
                        "inspection returned evidence for an undeclared asset",
                    )
        require(
            snapshot(db) == before,
            "inspection changed the store",
        )
        require(not cas.exists(), "inspection recreated the CAS")
        require(
            (cwd / "source-imports").read_bytes() == imports,
            "inspection imported the DAG",
        )
        check_effects(cwd, effects)

    matrix = (
        # name, keys, input, followers, producer status, lost task
        ("prerequisite-failure", (ASSET,), PAYLOAD, False, "pending", None),
        ("prerequisite-loss", (ASSET,), PAYLOAD, False, "pending", "z_prepare"),
        ("oversize", (ASSET,), PAYLOAD + b"!", False, "pending", None),
        ("empty", (ASSET,), b"", False, "succeeded", None),
        ("limit", (ASSET,), PAYLOAD, False, "succeeded", None),
        ("followers", (ASSET,), PAYLOAD, True, "succeeded", None),
        ("batch-two", ("ns:a", "ns:b"), PAYLOAD, False, "succeeded", None),
        ("batch-three", KEYS[:3], PAYLOAD, False, "succeeded", None),
        ("batch-four", KEYS, PAYLOAD, True, "succeeded", None),
        ("batch-input-oversize", KEYS, PAYLOAD + b"!", True, "pending", None),
        ("output-missing", KEYS, PAYLOAD, True, "failed", None),
        ("output-extra", KEYS, PAYLOAD, True, "failed", None),
        ("output-type", KEYS, PAYLOAD, True, "failed", None),
        ("output-oversize", KEYS, PAYLOAD, True, "failed", None),
        ("producer-loss", KEYS, PAYLOAD, True, "held", "producer"),
    )
    for route in ("cli", "sdk"):
        for label, keys, data, has_followers, status, lost in matrix:
            name = f"{route}-{label}"
            followers = FOLLOWERS if has_followers else {}
            cwd, source, db, cas = case(
                name, data, keys, mode=label, followers=has_followers
            )
            if label.startswith("prerequisite-"):
                (cwd / label).touch()
            code = 2 if lost else int(status != "succeeded")
            stdout = invoke(
                name, materialize(route, source, db, cas), db, cwd, code=code
            )
            effects = {"z_prepare": 1}
            envelope = {**PENDING, "status": status}
            terminal = (
                {}
                if lost == "z_prepare"
                else {"z_prepare": "failed" if status == "pending" else "succeeded"}
            )
            if status in ("succeeded", "failed"):
                terminal["producer"] = status
            if status == "succeeded":
                terminal.update(dict.fromkeys(followers, "succeeded"))
                effects.update(dict.fromkeys(followers, 1))

            if status == "pending":
                outcome = {"status": "failed"}
                require(
                    not list(cas.glob("*/blob-*")),
                    "unsuccessful prerequisite installed a CAS object",
                )
                require(
                    not (cwd / "consumed").exists(), "producer consumed rejected input"
                )
            else:
                commit, input_ref = prerequisite(db, pg)
                outcome = {"status": "succeeded", "artifact": input_ref}
                input_blob = check_reference(cas, input_ref, data)
                require(
                    input_blob.read_bytes() == (cwd / "consumed").read_bytes() == data,
                    "bytes differ between the committed prerequisite, producer binding and output evidence",
                )
                if status != "succeeded":
                    require(
                        set(cas.glob("*/blob-*")) == {input_blob},
                        "invalid or lost producer installed a sibling blob",
                    )
                effects["producer"] = 1
                if len(keys) > 1:
                    effects["batch-ready"] = 1

            if len(keys) > 1:
                receipt = check_batch_contract(db, pg, keys, followers, terminal, lost)
            else:
                receipt = check_receipts(db, terminal, lost, pg)
            if lost:
                require(
                    not stdout, f"{lost}: returned a completion report on worker loss"
                )
                producer = envelope
            else:
                producer = graph(
                    stdout, outcome, followers, blocked=status != "succeeded"
                )
            if status == "succeeded":
                check_publication(
                    cas, producer, receipt, keys, commit, input_blob, data
                )
            else:
                require(
                    producer == envelope and type(producer["version"]) is int,
                    "non-success exposed a publication",
                )
            check_effects(cwd, effects)
            inspect_offline(
                cwd,
                source,
                db,
                cas,
                keys,
                producer,
                effects,
                restart=route == "cli"
                and label in ("limit", "batch-four", "producer-loss"),
            )

    if not pg:
        keys = ("ns:a", "ns:b")
        cwd, source, db, cas = case("renewal", PAYLOAD, keys, mode="renewal", followers=True)

        def active_producer():
            with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True)) as con:
                rows = con.execute(
                    "SELECT id, epoch, state, deadline FROM attempt WHERE task = 'producer'"
                ).fetchall()
                accepted = con.execute(
                    "SELECT task FROM accepted ORDER BY task"
                ).fetchall()
            require(accepted == [("z_prepare",)], "published before the producer returned")
            [row] = rows
            return row

        launched = now_ms()
        with subprocess.Popen(
            materialize("cli", source, db, cas),
            cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as proc:
            try:
                wait_for((cwd / "batch-ready.effect").exists, proc, "producer barrier")
                attempt, epoch, state, initial_end = active_producer()
                # The lease was granted after the launch and before this read,
                # however long either took on a loaded host.
                require(
                    epoch == 1 and state == "dispatch"
                    and initial_end - launched > 25_000 and initial_end - now_ms() <= 35_000,
                    "did not observe the original producer lease",
                )
                wait_for(lambda: now_ms() > initial_end + 100, proc, "original lease expiry")
                current = active_producer()
                require(
                    current[:3] == (attempt, epoch, state) and current[3] > now_ms(),
                    "producer was not renewed on the original fence",
                )
                (cwd / "release").touch()
                stdout, stderr = proc.communicate()
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate(timeout=10)
        require(proc.returncode == 0, f"renewed materialization failed: {stderr!r}")
        commit, input_ref = prerequisite(db, pg)
        report = graph(stdout, {"status": "succeeded", "artifact": input_ref}, FOLLOWERS)
        effects = dict.fromkeys(("z_prepare", "producer", "batch-ready", *FOLLOWERS), 1)
        terminal = dict.fromkeys(("z_prepare", "producer", *FOLLOWERS), "succeeded")
        receipt = check_batch_contract(db, pg, keys, FOLLOWERS, terminal, None)
        check_publication(cas, report, receipt, keys, commit, check_reference(cas, input_ref, PAYLOAD), PAYLOAD)
        check_effects(cwd, effects)
        inspect_offline(cwd, source, db, cas, keys, report, effects)

    if gdb:
        with instrument_native(root, python, env, gdb):
            for kind, route, keys in (
                ("missing", "cli", (ASSET,)),
                ("corrupt", "sdk", (ASSET,)),
                ("missing", "sdk", KEYS),
                ("corrupt", "cli", KEYS[:3]),
            ):
                batch = len(keys) > 1
                cwd, source, db, cas = case(
                    f"{kind}-{len(keys)}", PAYLOAD, keys, followers=batch
                )
                (cwd / "fault-kind").write_text(kind, encoding="ascii")
                # Inspect the fault marker even if GDB or native execution failed.
                result = subprocess.run(
                    materialize(route, source, db, cas),
                    cwd=cwd,
                    env=pg.flow_env(db) if pg else env,
                    capture_output=True,
                    timeout=120,
                    check=False,
                )
                if not (cwd / "fault-fired").exists():
                    log = cwd / "fault-gdb.log"
                    detail = (
                        log.read_text().strip()
                        if log.exists()
                        else "wrapper did not run"
                    )
                    if pg:
                        detail = detail.replace(pg.secret, "<redacted>")
                    raise AssertionError(
                        f"{cases.name} {kind}: did not interrupt a committed CAS open: {detail}"
                    )
                require(
                    result.returncode == 2 and not result.stdout,
                    f"{kind}: returned a publication report",
                )
                _, ref = prerequisite(db, pg)
                require(
                    json.loads((cwd / "fault-fired").read_bytes()) == ref,
                    "fault did not target the exact committed reference",
                )
                blob = check_reference(cas, ref, PAYLOAD)
                expected = set() if kind == "missing" else {blob}
                require(
                    set(cas.glob("*/blob-*")) == expected,
                    "fault installed or recreated a blob",
                )
                if kind == "corrupt":
                    require(
                        blob.read_bytes() == b"\x01" + PAYLOAD[1:],
                        "fault changed corrupt data",
                    )
                terminal = {"z_prepare": "succeeded"}
                if batch:
                    check_batch_contract(db, pg, keys, FOLLOWERS, terminal, "producer")
                else:
                    check_receipts(db, terminal, "producer", pg)
                effects = {"z_prepare": 1}
                check_effects(cwd, effects)
                require(
                    not (cwd / "consumed").exists(), "producer consumed damaged input"
                )
                inspect_offline(
                    cwd, source, db, cas, keys, {**PENDING, "status": "held"}, effects
                )

    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--faults",
        action="store_true",
        help="inject missing/corrupt objects using GDB with Python on Linux x86_64",
    )
    parser.add_argument(
        "--postgres",
        action="store_true",
        help="also qualify artifact inputs on socket-only PG16",
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    gdb = shutil.which("gdb") if args.faults else None
    if args.faults and (not gdb or platform.machine() != "x86_64"):
        parser.error("--faults requires Python-enabled GDB and Linux x86_64")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-art-input-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(docker, "Docker with a cached PG16 image is required")
                pg = Journey(root, Path(docker).resolve())
                require(
                    len(os.fsencode(pg.socket / ".s.PGSQL.5432")) < 108,
                    "set a shorter TMPDIR",
                )
                flow, python = install(root, wheel, pg.env)
                journey(root, flow, python, pg.env, gdb=gdb)
                with pg.server(args.image, persistent=True):
                    journey(root, flow, python, pg.env, pg=pg, gdb=gdb)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, python = install(root, wheel, env)
                journey(root, flow, python, env, gdb=gdb)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(f"FAIL installed artifact-input materialization: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed artifact-input materialization: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
