"""Verify installed SQLite materialization from two exact committed scalar inputs."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import FIXTURES, ROOT, command, db_snapshot, require
from ordinary_materialization import receipts
from ordinary_materialization_dag import check_producer, check_receipts
from ordinary_multi_materialization import slots
from ordinary_rerun import check_effects, install
from ordinary_scalar_materialization import check_graph

ROOTS = ("a_left", "z_right")
INPUTS = 'inputs={"z_input": "a_left", "a_input": "z_right"}'
DECLARATION = '["ns:d", "ns:c", "ns:b", "ns:a"]'
FOLLOWER = '@task(after=["producer", "a_left"])'


def check_native(db, keys, edges, terminal, lost, values):
    publication = check_receipts(db, terminal, lost, None)
    claimed = set(terminal) | ({lost} if lost else set())
    producer_claimed = "producer" in terminal
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as con:
        rows = con.execute(
            "SELECT task, predecessors, scope_count, epoch, required_outputs FROM invocation"
        ).fetchall()
        require(len(rows) == len(edges), "wrong number of invocations")
        for task, parents, scopes, epoch, contract in rows:
            require(json.loads(parents) == edges[task], f"{task}: wrong dependencies")
            require(epoch == int(task in claimed), f"{task}: wrong claim epoch")
            if task != "producer":
                require(
                    scopes == 0 and contract is None, f"{task}: has write authority"
                )
            else:
                pinned = json.loads(contract)
                expected = set(slots(keys).values())
                require(
                    scopes == len(pinned) == len(keys)
                    and {(row["asset"], row["coordinate"]) for row in pinned}
                    == expected,
                    "producer did not pin precisely its required output slots",
                )
        require(
            con.execute(
                "SELECT task, generation, epoch, released FROM write_reservation"
            ).fetchall()
            == (
                [("producer", 1, 1, int(publication is not None))]
                if producer_claimed
                else []
            ),
            "unexpected producer reservation or release",
        )
        require(
            con.execute("SELECT highwater FROM write_generation").fetchall()
            == [(int(producer_claimed),)],
            "unexpected write generation allocation",
        )

    commits = {}
    for name, commit, ok, bundle, _ in receipts(db):
        commits[name] = commit
        if not ok:
            require(bundle == {}, f"{name}: failed task stored a success bundle")
            continue
        require(bundle["status"] == "SUCCEEDED" and bundle["checks"] == [], name)
        if name == "producer":
            require(
                bundle["returned"] is None, "producer also published a return value"
            )
            require(
                {row["coordinate"]: row["binding"] for row in bundle["outputs"]}
                == {row["coordinate"]: row["binding"] for row in pinned},
                "producer did not accept the exact pinned output slots",
            )
            continue
        value = values[name]
        returned = bundle["returned"]
        expected = {"kind": "null"}
        if value is not None:
            expected = {
                "kind": {bool: "bool", int: "integer"}[type(value)],
                "value": value,
            }
            require(
                type(returned["value"]) is type(value), f"{name}: wrong scalar type"
            )
        require(
            returned == expected and bundle["outputs"] == [], f"{name}: wrong bundle"
        )
    require(len(set(commits.values())) == len(commits), "tasks shared a commit ID")
    return publication, commits


def check_payloads(keys, values, commits):
    bound = [
        [commits[name], type(values[name]).__name__, values[name]] for name in ROOTS
    ]
    payloads = {}
    for index, key in enumerate(keys):
        header = json.dumps([key, *bound]).encode("ascii")
        size = 2048 - 512 * (len(keys) - 1) if index == 0 else 512
        payloads[key] = header + bytes([index]) * (size - len(header))
    return payloads


def journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()
    driver = operator / "sdk.py"
    driver.write_bytes((FIXTURES / "materialization_sdk.py").read_bytes())
    sdk = [python, "-I", driver]
    text = (FIXTURES / "two_scalar_materialization.py").read_text(encoding="utf-8")
    short = text.split(FOLLOWER)[0]

    def case(label, variant):
        cwd = root / label
        cwd.mkdir()
        source, db, cas = (cwd / name for name in ("dag.py", "run.sqlite", "cas"))
        source.write_text(variant, encoding="utf-8")
        cas.mkdir(mode=0o700)
        return cwd, source, db, cas

    def materialize(route, source, db, cas, *, postgres=False):
        if route == "sdk":
            return [*sdk, "materialize", source, "--postgres" if postgres else db, cas]
        backend = ["--postgres"] if postgres else ["--db", db]
        return [flow, "materialize", source, *backend, "--artifact-root", cas]

    def inspect(route, asset, db):
        if route == "sdk":
            return [*sdk, "inspect-materialization", asset, db]
        return [flow, "inspect-materialization", asset, "--db", db]

    cases = (
        # name, bound values, asset count, follower style, producer status, lost root
        ("one", False, None, 1, None, "succeeded", None),
        ("two", -(2**63), False, 2, "direct", "succeeded", None),
        ("three", None, 2**63 - 1, 3, None, "succeeded", None),
        ("four", 2**63 - 1, -(2**63), 4, "join", "succeeded", None),
        ("missing-output", False, None, 4, "join", "failed", None),
        ("oversize-output", None, False, 4, "direct", "failed", None),
        ("failed-root", "raise", False, 4, "join", "pending", None),
        ("bytes-root", "bytes", None, 4, "direct", "pending", None),
        ("lost-root", False, "lose", 4, "join", "pending", "z_right"),
    )
    for route in ("cli", "sdk"):
        for name, left, right, count, follower, status, lost in cases:
            label = f"{route}-{name}"
            keys = tuple(f"ns:{key}" for key in "dcba"[-count:])
            variant = text if follower else short
            if follower == "direct":
                variant = variant.replace(FOLLOWER, '@task(after=["producer"])')
            cwd, source, db, cas = case(
                label, variant.replace(DECLARATION, json.dumps(keys))
            )
            (cwd / "case.json").write_text(json.dumps([name, keys]), encoding="ascii")
            values = dict(zip(ROOTS, (left, right), strict=True))
            for task, value in values.items():
                (cwd / f"{task}.json").write_text(json.dumps(value), encoding="ascii")
            edges = {"a_left": [], "z_right": [], "producer": list(ROOTS)}
            if follower:
                values["follower"] = False
                edges["follower"] = (
                    ["a_left", "producer"] if follower == "join" else ["producer"]
                )
            terminal = dict.fromkeys(ROOTS, "succeeded")
            if lost:
                del terminal[lost]
            elif status == "pending":
                terminal["a_left"] = "failed"
            else:
                terminal["producer"] = status
                if status == "succeeded" and follower:
                    terminal["follower"] = "succeeded"

            code = 2 if lost else int(status != "succeeded")
            stdout = command(
                label, materialize(route, source, db, cas), cwd, env, code=code
            )
            effects = dict.fromkeys((*ROOTS, *(name + "_checked" for name in ROOTS)), 1)
            if "producer" in terminal:
                effects.update(producer=1, bindings_checked=1)
            if "follower" in terminal:
                effects["follower"] = 1
            check_effects(cwd, effects)
            publication, commits = check_native(db, keys, edges, terminal, lost, values)
            if lost:
                require(not stdout, f"{label}: returned a report on worker loss")
                producer = {
                    "version": 1,
                    "task": "producer",
                    "asset": "ns:a",
                    "status": "pending",
                }
            else:
                producer = check_graph(stdout, values, terminal)
            payloads = dict.fromkeys(keys, b"")
            if publication:
                payloads = check_payloads(keys, values, commits)
                reports = (
                    {"ns:a": producer["materialization"]}
                    if count == 1
                    else producer["materializations"]
                )
                by_slot = {
                    row["coordinate"]: row["artifact"]
                    for row in publication[1]["outputs"]
                }
                for key, (_, coordinate) in slots(keys).items():
                    require(
                        reports[key]["artifact"] == by_slot[coordinate],
                        f"{key}: wrong output artifact",
                    )
            check_producer(producer, cas, payloads, status, publication)

            before = db_snapshot(db, ignore_empty_wal=True)
            imports = (cwd / "source-imports").read_bytes()
            require(imports, f"{label}: missed source execution")
            source.unlink()
            cas.rename(cwd / "offline-cas")
            for reader in ("cli", "sdk"):
                for key in keys:
                    result = command(label, inspect(reader, key, db), operator, env)
                    reopened = json.loads(result)
                    require(
                        type(reopened["version"]) is int
                        and reopened == {**producer, "asset": key},
                        f"{key}: changed passive evidence",
                    )
                require(
                    not command(
                        label, inspect(reader, "ns:extra", db), operator, env, code=2
                    ),
                    "inspection reported an undeclared output",
                )
            require(
                db_snapshot(db, ignore_empty_wal=True) == before,
                "inspection mutated SQLite",
            )
            require(not cas.exists(), "inspection recreated the CAS")
            require(
                (cwd / "source-imports").read_bytes() == imports,
                "inspection imported source",
            )
            check_effects(cwd, effects)

    third = "\n\n@task\ndef third():\n    mark('third')\n    return 1\n"
    alias = short.replace('\n\n@task\ndef z_right():\n    return root("z_right")\n', "")
    refusals = {
        "aliased-inputs": alias.replace('"a_input": "z_right"', '"a_input": "a_left"'),
        "three-inputs": (short + third)
        .replace(INPUTS, INPUTS[:-1] + ', "extra": "third"}')
        .replace(
            "def producer(z_input, a_input):", "def producer(z_input, a_input, extra):"
        ),
        "mixed-edges": (short + third).replace(INPUTS, f'{INPUTS}, after=["third"]'),
        "non-root-input": short.replace(
            "@task\ndef z_right", '@task(after=["a_left"])\ndef z_right'
        ),
        "bypass-follower": text.replace(FOLLOWER, '@task(after=["a_left", "z_right"])'),
        "data-follower": text.replace(
            f"{FOLLOWER}\ndef follower():",
            '@task(inputs={"value": "a_left"}, after=["producer"])\ndef follower(value):',
        ),
        "second-follower": text
        + third.replace("@task\n", '@task(after=["follower"])\n'),
        "postgres": text,
    }
    for label, variant in refusals.items():
        cwd, source, db, cas = case(label, variant)
        command(f"plan {label}", [flow, "plan", source], cwd, env)
        for route in ("cli", "sdk"):
            args = materialize(route, source, db, cas, postgres=label == "postgres")
            if label == "postgres":
                # No server or DSN is required: a backend connection/config error
                # is not evidence of the SQLite-only shape's preflight restriction.
                result = subprocess.run(
                    args,
                    cwd=cwd,
                    env=env,
                    capture_output=True,
                    timeout=120,
                    check=False,
                )
                require(
                    result.returncode == 2
                    and not result.stdout
                    and b"sqlite" in result.stderr.lower(),
                    f"{route}: PostgreSQL did not refuse the SQLite-only shape at preflight",
                )
            else:
                require(
                    not command(label, args, cwd, env, code=2),
                    f"{route}/{label}: returned evidence",
                )
            require(
                set(cwd.iterdir()) == {source, cas} and not list(cas.iterdir()),
                f"{route}/{label}: preflight created state or imported source",
            )
    require(set(operator.iterdir()) == {driver}, "inspection wrote operator files")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-two-scalar-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            journey(root, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as exc:
        print(f"FAIL installed two-scalar materialization: {exc}", file=sys.stderr)
        return 1
    print(f"PASS installed two-scalar materialization (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
