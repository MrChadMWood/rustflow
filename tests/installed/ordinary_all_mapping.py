"""Registered All pin: stock ordinary SQLite with concurrent registry mutation."""

import argparse
import json
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from local_preview import check_report, db_snapshot, require
from ordinary_retry import install_sqlite_venv

BINDING = "ORDINARY_ALL_MAPPING_BINDING_MISMATCH"
MISMATCH = "resume plan does not match the retained DAG"


def text(value):
    return {"tag": "text", "value": value}


def member(key, region):
    return {"key": text(key), "region": text(region)}


def graph(path, producers, *, barrier=False):
    # Literal task declarations on the ordinary supported authoring path.
    source = [
        "from pathlib import Path",
        "import time",
        "from flow_sdk.local import task",
    ]
    for key, value in producers.items():
        source += ["@task", f"def p_{key}():"]
        if barrier and key == "a":
            source += [
                "    Path('entered').touch()",
                "    deadline = time.monotonic() + 20",
                "    while not Path('release').exists():",
                "        assert time.monotonic() < deadline, 'barrier release missing'",
                "        time.sleep(0.01)",
            ]
        source.append(f"    return {value}")
    bindings = {f"v_{key}": f"p_{key}" for key in producers}
    source += [
        f"@task(inputs={bindings!r})",
        f"def total({', '.join(bindings)}):",
        f"    result = sum([{', '.join(bindings)}])",
        "    with Path('consumer-calls').open('a', encoding='utf-8') as log:",
        "        log.write(f'{result}\\n')",
        "    return result",
    ]
    path.write_text("\n".join(source) + "\n", encoding="utf-8")
    return path


def exercise(root, flow, env, *, baseline):
    registry = root / "registry"
    registration = root / "registration.json"
    effects = root / "consumer-calls"
    db = root / "original.sqlite"
    absent = root / "refused.sqlite"
    serial = 0

    def intent():
        nonlocal serial
        serial += 1
        return f"command:r128:{serial:032x}"

    def write(path, value):
        path.write_text(json.dumps(value), encoding="utf-8")
        path.chmod(0o600)
        return path

    def call(*args, status=0, error=None):
        result = subprocess.run(
            [flow, *map(str, args)], cwd=root, env=env, capture_output=True,
            text=True, timeout=25, check=False,
        )
        if error is not None:
            require(result.returncode != 0 and not result.stdout and error in result.stderr,
                    (args, result))
            print(f"refused {args[:2]}: {result.stderr.strip()}", flush=True)
        else:
            require(result.returncode == status, (args, result))
        return result.stdout

    def registered(kind, payload, *, error=None):
        write(registration, {"kind": kind, "payload": payload})
        output = call("mapped", "register-partition", registry, registration, intent(), error=error)
        if error is None:
            record = json.loads(output)
            return record["record_id"], record["receipt"]["committed_sequence"]
        return None

    def membership(active, retired, previous=None):
        return registered("partition_membership", {
            "axis": "key", "value_type": "TEXT", "previous_revision_id": previous,
            "active_values": list(map(text, active)), "retired_values": list(map(text, retired)),
        })[0]

    def space(revision, members):
        return registered("partition_space", {
            "axes": ["key", "region"], "members": members,
            "axis_definitions": {
                "key": {"kind": "DYNAMIC", "membership_revision_id": revision},
                "region": {"kind": "STATIC", "value_type": "TEXT",
                           "values": list(map(text, ("east", "north", "west")))},
            },
        })[0]

    def mapping(source, *, error=None):
        return registered("partition_mapping", {
            "source_space_revision_id": source, "target_space_revision_id": target,
            "policy": "ALL",
        }, error=error)

    def profile(name, selection, members):
        relation, cut = selection
        return write(root / f"{name}.json", {
            "version": 1, "registry": str(registry), "workspace_id": workspace,
            "read_cut": cut, "mapping_revision": relation, "anchor_index": 0,
            "consumer": "total", "inputs": [
                {"member_index": index, "coordinate": coordinate,
                 "input": f"v_{key}", "producer": f"p_{key}"}
                for index, (key, coordinate) in enumerate(members.items())
            ],
        })

    def bind(selected, dag, *, error=None):
        output = call("mapped", "bind-all", selected, dag, error=error)
        return json.loads(output) if error is None else None

    def arguments(verb, selected, dag, store, bound, *flags):
        return ["mapped", verb, selected, dag, "--db", store,
                "--all-pin", bound["pin"], "--plan-revision", bound["plan_revision"], *flags]

    def expect_members(bound, members):
        require(bound["snapshot"]["members"] == list(members.values()), bound)
        require(bound["required_inputs"] == [
            {"member_index": index, "coordinate": coordinate,
             "input": f"v_{key}", "producer": f"p_{key}"}
            for index, (key, coordinate) in enumerate(members.items())
        ], bound)
        require(bound["requirements"] == ("REQUIRED" if members else "NO_DEPENDENCIES"), bound)
        print("selection:", json.dumps(bound, sort_keys=True), flush=True)

    def attempts(store):
        with closing(sqlite3.connect(store.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute(
                "SELECT task,id,revision,epoch,state FROM attempt ORDER BY task"
            ).fetchall()

    def receipts(store):
        with closing(sqlite3.connect(store.as_uri() + "?mode=ro", uri=True)) as conn:
            return dict(conn.execute("SELECT task,commit_id FROM accepted WHERE succeeded"))

    workspace = json.loads(call("mapped", "init-partitions", registry, intent()))["workspace_id"]
    old_revision = membership(["a", "c"], [])
    old_members = {"a": member("a", "east"), "c": member("c", "west")}
    old_space = space(old_revision, list(old_members.values()))
    target = registered("partition_space", {
        "axes": ["group"], "members": [{"group": text("default")}],
    })[0]
    if baseline:
        legacy = graph(root / "baseline.py", {"a": 11, "c": 7})
        check_report(call("run", legacy, "--db", db), {
            "p_a": ("succeeded", 11), "p_c": ("succeeded", 7), "total": ("succeeded", 18),
        })
        mapping(old_space, error="INVALID_FIELDS")
        print("ordinary DAG and sparse registry work; predecessor cannot register All", flush=True)
        return

    old_binding = mapping(old_space)
    original = profile("original", old_binding, old_members)
    original_graph = graph(root / "original.py", {"a": 11, "c": 7}, barrier=True)
    original_pin = bind(original, original_graph)
    expect_members(original_pin, old_members)
    require(original_pin["snapshot"]["read_cut"] == old_binding[1], original_pin)

    # Run the real producer, blocked inside its body. Atomically discover d
    # AND retire a in a single fenced membership successor while it is active.
    # Publish the exact new sparse space and mapping before releasing a.
    later_members = {"c": member("c", "west"), "d": member("d", "north")}
    with subprocess.Popen(
        [flow, *arguments("run-all", original, original_graph, db, original_pin,
                          "--max-attempts", "1")],
        cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as running:
        try:
            deadline = time.monotonic() + 10
            while not (root / "entered").exists():
                if running.poll() is not None:
                    stdout, stderr = running.communicate()
                    raise AssertionError(("original producer exited before barrier",
                                          running.returncode, stdout, stderr))
                require(time.monotonic() < deadline, "original producer never reached the barrier")
                time.sleep(0.01)
            (before,) = attempts(db)
            require(before[0] == "p_a" and before[4] == "dispatch", before)
            changed = membership(["c", "d"], ["a"], old_revision)
            later_binding = mapping(space(changed, list(later_members.values())))
            require(running.poll() is None and attempts(db) == [before] and not effects.exists(),
                    "membership commit did not overlap the original dispatched producer")
            require(bind(original, original_graph) == original_pin, "historical read drifted in flight")
            print(f"committed discovery+retirement {changed} at {later_binding[1]} "
                  f"while original attempt {before[1]} was dispatched", flush=True)
        finally:
            (root / "release").touch()
        stdout, stderr = running.communicate(timeout=25)
        require(running.returncode == 1 and not stderr and stdout, (stdout, stderr))
    (first,) = attempts(db)
    require(first[:4] == before[:4] and first[4] == "accepted" and not effects.exists(), first)
    original_receipts = receipts(db)
    require(original_receipts.keys() == {"p_a"}, original_receipts)
    stopped_bytes = db_snapshot(db, ignore_empty_wal=True)

    changed_graph = graph(root / "changed.py", {"c": 7, "d": 19})
    later = profile("later", later_binding, later_members)
    later_pin = bind(later, changed_graph)
    expect_members(later_pin, later_members)
    require(later_pin["pin"] != original_pin["pin"], (later_pin, original_pin))

    # Valid graph + valid new mapping, at the wrong cut. No database or body.
    crossing = profile("future-at-old-cut", (later_binding[0], old_binding[1]), later_members)
    call(*arguments("run-all", crossing, changed_graph, absent, later_pin),
         error="CONTEXT_NOT_AT_CUT")
    missing = profile("unresolved", ("partition_mapping:sha256:" + "0" * 64, old_binding[1]),
                      old_members)
    call(*arguments("run-all", missing, original_graph, absent, original_pin),
         error="ASSET_RECORD_NOT_FOUND")
    wrong_rows = profile("wrong-rows", later_binding, old_members)
    call(*arguments("run-all", wrong_rows, original_graph, absent, original_pin), error=BINDING)
    unregistered_anchor = write(root / "invalid-anchor.json", json.loads(original.read_text()) | {
        "anchor_index": 1,
    })
    call(*arguments("run-all", unregistered_anchor, original_graph, absent, original_pin),
         error="PARTITION_NOT_IN_SPACE")
    require(not absent.exists() and not effects.exists(), root)

    reintroduced = membership(["a", "c", "d"], [], changed)
    rejoined = old_members | {"d": later_members["d"]}
    reintroduced_binding = mapping(space(reintroduced, list(rejoined.values())))
    same_graph_later_cut = profile("same-graph-later-cut", (old_binding[0], reintroduced_binding[1]),
                                   old_members)
    same_members_new_cut = bind(same_graph_later_cut, original_graph)
    require(same_members_new_cut["pin"] != original_pin["pin"], same_members_new_cut)
    call(*arguments("resume-all", same_graph_later_cut, original_graph, db, same_members_new_cut),
         error=MISMATCH)
    call(*arguments("resume-all", later, changed_graph, db, later_pin), error=MISMATCH)
    # The store holds the old route's mapped deployment, so a plain resume
    # stays on that route (the engine never converts it), which refuses the
    # unmapped plan against the retained mapped DAG without writing.
    call("resume", original_graph, "--db", db,
         error="resume plan does not match the retained DAG")
    require(db_snapshot(db, ignore_empty_wal=True) == stopped_bytes and not effects.exists(), db)
    require(bind(original, original_graph) == original_pin, "pin drifted after reintroduction")

    done = call(*arguments("resume-all", original, original_graph, db, original_pin))
    check_report(done, {
        "p_a": ("succeeded", 11), "p_c": ("succeeded", 7), "total": ("succeeded", 18),
    })
    settled = db_snapshot(db, ignore_empty_wal=True)
    rows = attempts(db)
    require(rows[0] == first and [row[0] for row in rows] == ["p_a", "p_c", "total"]
            and all(row[2:] == (original_pin["plan_revision"], 1, "accepted") for row in rows),
            rows)
    require(receipts(db)["p_a"] == original_receipts["p_a"], receipts(db))
    require(call(*arguments("resume-all", original, original_graph, db, original_pin)) == done
            and db_snapshot(db, ignore_empty_wal=True) == settled, db)
    require(effects.read_text(encoding="utf-8") == "18\n", effects)

    check_report(call(*arguments("run-all", later, changed_graph, root / "later.sqlite", later_pin)),
                 {"p_c": ("succeeded", 7), "p_d": ("succeeded", 19), "total": ("succeeded", 26)})
    rejoined_graph = graph(root / "rejoined.py", {"a": 11, "c": 7, "d": 19})
    rejoined_profile = profile("rejoined", reintroduced_binding, rejoined)
    rejoined_pin = bind(rejoined_profile, rejoined_graph)
    expect_members(rejoined_pin, rejoined)
    check_report(call(*arguments("run-all", rejoined_profile, rejoined_graph,
                                 root / "rejoined.sqlite", rejoined_pin)), {
        "p_a": ("succeeded", 11), "p_c": ("succeeded", 7), "p_d": ("succeeded", 19),
        "total": ("succeeded", 37),
    })

    empty_graph = graph(root / "empty.py", {})
    empty = profile("empty", mapping(space(reintroduced, [])), {})
    empty_pin = bind(empty, empty_graph)
    expect_members(empty_pin, {})
    check_report(call(*arguments("run-all", empty, empty_graph, root / "empty.sqlite", empty_pin)),
                 {"total": ("succeeded", 0)})
    excessive = [f"k{index:02}" for index in range(64)]
    wide_revision = membership(excessive, [])
    wide = profile("wide", mapping(space(wide_revision, [member(k, "east") for k in excessive])), {})
    call(*arguments("run-all", wide, empty_graph, absent, empty_pin), error="RESOURCE_LIMIT")
    require(not absent.exists() and effects.read_text(encoding="utf-8") == "18\n26\n37\n0\n", effects)
    print("concurrent discovery/retirement, fresh retirement/reintroduction, empty, "
          "bounds, crossed cuts and exact reopen passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--baseline", action="store_true")
    options = parser.parse_args()
    with TemporaryDirectory(prefix="rf-ordinary-all-") as temp:
        root = Path(temp)
        flow, environment = install_sqlite_venv(root, options.wheel.resolve(strict=True))
        exercise(root, flow, environment, baseline=options.baseline)
