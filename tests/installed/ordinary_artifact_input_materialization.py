"""Verify installed artifact-input materialization on SQLite and optional PG16."""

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
from contextlib import contextmanager
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_materialization import check_postgres_restart, receipts
from ordinary_materialization_dag import check_receipts
from ordinary_rerun import check_effects, install
from ordinary_scalar_materialization import write_postgres_reader
from postgres_preview import Journey

ASSET = "ns:a"
PAYLOAD = bytes(range(256)) * 8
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


def graph(stdout, outcome, followers):
    report = json.loads(stdout)
    downstream = {"z_prepare": outcome}
    downstream.update(
        {name: {"status": "succeeded", "value": value} for name, value in followers.items()}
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
    for name, value in followers.items():
        require(
            type(report["downstream"][name]["value"]) is type(value),
            f"{name}: lost scalar type",
        )
    return report["producer"]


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

    def case(label, data, *, batch=False, followers=False):
        cwd = cases / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        variant = text if followers else short
        if batch:
            variant = variant.replace('["ns:a"]', '["ns:a", "ns:b"]').replace(
                'return json.dumps([commit, digest]).encode("ascii")',
                'return {"ns:a": b"first", "ns:b": b"second"}',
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
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

    def inspect_offline(cwd, source, db, cas, producer, effects, *, restart=False):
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
                "postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on"
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                "read-only inspection precondition not met",
            )
        for asset in (ASSET, "ns:missing"):
            for route in ("cli", "sdk"):
                result = invoke(
                    "offline inspection",
                    inspect(route, asset, db),
                    db,
                    code=0 if asset == ASSET else 2,
                )
                if asset == ASSET:
                    require(
                        json.loads(result) == producer,
                        "offline inspection changed evidence",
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

    for route in ("cli", "sdk"):
        for label, mode, data, code in (
            ("raise", "prerequisite-failure", PAYLOAD, 1),
            ("lose", "prerequisite-loss", PAYLOAD, 2),
            ("oversize", None, PAYLOAD + b"!", 1),
            ("batch", None, PAYLOAD, 1),
            ("empty", None, b"", 0),
            ("limit", None, PAYLOAD, 0),
            ("followers", None, PAYLOAD, 0),
        ):
            name = f"{route}-{label}"
            followers = FOLLOWERS if label == "followers" else {}
            cwd, source, db, cas = case(
                name, data, batch=label == "batch", followers=bool(followers)
            )
            if mode:
                (cwd / mode).touch()
            stdout = invoke(
                name, materialize(route, source, db, cas), db, cwd, code=code
            )
            effects = {"z_prepare": 1}
            if code != 0:
                if code == 2:
                    require(
                        not stdout, "prerequisite loss returned an authoritative report"
                    )
                    check_receipts(db, {}, "z_prepare", pg)
                else:
                    require(
                        graph(stdout, {"status": "failed"}, {}) == PENDING,
                        "prerequisite failure exposed a publication",
                    )
                    check_receipts(db, {"z_prepare": "failed"}, None, pg)
                producer = PENDING
                require(
                    not list(cas.glob("*/blob-*")),
                    "unsuccessful prerequisite installed a CAS object",
                )
                require(
                    not (cwd / "consumed").exists(), "producer consumed rejected input"
                )
            else:
                commit, input_ref = prerequisite(db, pg)
                input_blob = check_reference(cas, input_ref, data)
                producer = graph(
                    stdout,
                    {"status": "succeeded", "artifact": input_ref},
                    followers,
                )
                producer_commit, bundle = check_receipts(
                    db,
                    dict.fromkeys(("z_prepare", "producer", *followers), "succeeded"),
                    None,
                    pg,
                )
                record = producer["materialization"]
                require(
                    producer
                    == {**PENDING, "status": "succeeded", "materialization": record},
                    "wrong producer report",
                )
                require(
                    record.keys() == {"id", "commit", "artifact"}
                    and record["commit"] == producer_commit != commit,
                    "wrong publication receipt",
                )
                ref = record["artifact"]
                payload = json.dumps([commit, hashlib.sha256(data).hexdigest()]).encode(
                    "ascii"
                )
                output_blob = check_reference(cas, ref, payload)
                [output] = bundle["outputs"]
                material = (
                    f"{bundle['workspace']}\0{producer_commit}\0{output['coordinate']}"
                )
                identity = hashlib.sha256(
                    f"rustflow/native-materialization/v1\0{material}".encode()
                )
                require(
                    output["kind"] == "materialized"
                    and output["artifact"] == ref
                    and record["id"]
                    == "materialization:sha256:" + identity.hexdigest(),
                    "only the producer output may materialize",
                )
                require(
                    input_blob != output_blob
                    and set(cas.glob("*/blob-*")) == {input_blob, output_blob}
                    and input_blob.read_bytes()
                    == (cwd / "consumed").read_bytes()
                    == data
                    and output_blob.read_bytes() == payload,
                    "bytes differ between the committed prerequisite, producer binding and output evidence",
                )
                effects["producer"] = 1
                effects.update(dict.fromkeys(followers, 1))
            check_effects(cwd, effects)
            inspect_offline(
                cwd,
                source,
                db,
                cas,
                producer,
                effects,
                restart=route == "cli" and label == "limit",
            )

    if gdb:
        with instrument_native(root, python, env, gdb):
            for kind, route in (("missing", "cli"), ("corrupt", "sdk")):
                cwd, source, db, cas = case(kind, PAYLOAD)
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
                check_receipts(db, {"z_prepare": "succeeded"}, "producer", pg)
                effects = {"z_prepare": 1}
                check_effects(cwd, effects)
                producer = json.loads(
                    invoke(
                        "inspect after input loss",
                        inspect("cli", ASSET, db),
                        db,
                    )
                )
                require(
                    producer == {**PENDING, "status": "held"},
                    "fault did not leave the producer held without publication",
                )
                inspect_offline(cwd, source, db, cas, producer, effects)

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
