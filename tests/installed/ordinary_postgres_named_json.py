"""Exercise stock named JSON pairs and fanout on dedicated socket-only PostgreSQL."""

import argparse
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
from time import monotonic

from ordinary_named_outputs import DAG, MANIFEST, SOURCE
from ordinary_named_fanout import SDK_PLACEMENT, check_placed_named_cancel, fanout_sources, repair_placed_slot
from ordinary_linked_json import corrupt as corrupt_blob, stage_source
from ordinary_postgres_placed_json_recovery import SDK_VALIDATE, identity, retained_rows
from ordinary_postgres_placed_json_renewal import wait_past
from ordinary_recovery import copy_postgres
from ordinary_resume import wait_for
from ordinary_rerun import check_effects
from ordinary_yaml import Case
from postgres_preview import DSN, Journey, _hold_worker_commit_ready, require


SDK = """\
import json
import sys
from flow_sdk.local import inspect, restore_artifact, resume
if len(sys.argv) == 1:
    report = inspect(postgres=True)
elif sys.argv[1] == "repair":
    backup, root = sys.argv[2:]
    report = restore_artifact("producer", backup, postgres=True, artifact_root=root, slot="right")
else:
    source, root, manifest = sys.argv[1:]
    report = resume(source, postgres=True, artifact_root=root, yaml=manifest or None)
print(json.dumps(report))
"""

LINKED_SDK = """\
import json
import sys
from flow_sdk.local import inspect, rerun, resume_linked
action, source, manifest, root, target = sys.argv[1:]
kwargs = dict(postgres=True, yaml=manifest or None, artifact_root=root)
if action == "dry":
    report = rerun(source, tasks=["a_left"], dry_run=True, **kwargs)
elif action == "rerun":
    report = rerun(source, tasks=["a_left"], target_database=target, **kwargs)
elif action == "resume":
    report = resume_linked(source, **kwargs)
else:
    report = inspect(postgres=True)
print(json.dumps(report))
"""


class NamedCase(Case):
    def __init__(self, journey, name, *, yaml=False, fanout=False):
        super().__init__(journey, name, postgres=True)
        implementation, decorated, manifest = (
            fanout_sources(mixed=False) if fanout else (SOURCE, DAG, MANIFEST)
        )
        self.source.write_text(implementation if yaml else decorated, encoding="utf-8")
        self.manifest.write_text(manifest, encoding="utf-8")
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.mode = self.cwd / "mode"
        self.mode.write_text("ok", encoding="utf-8")
        self.authoring = [self.source, "--yaml", self.manifest] if yaml else [self.source]
        self.execution = [*self.authoring, "--postgres", "--artifact-root", self.cas]

    def receipts(self, database=None):
        return self.journey.sql(
            database or self.pg,
            "SELECT concat_ws('|', a.task, a.commit_id, a.succeeded::int, a.named_bundle::int, "
            "coalesce(encode(a.bundle, 'hex'), ''), o.pending::int, a.run, a.revision, a.attempt, t.epoch, "
            "t.worker, w.deployment, a.outcome) FROM flow_native_v1.acceptance a "
            "JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
            "JOIN flow_native_v1.attempt t ON t.id = a.attempt "
            "JOIN flow_native_v1.worker w ON w.incarnation = t.worker ORDER BY a.task",
        ).splitlines()

    def report(self, verb, *args, code=0):
        return json.loads(self.cli(verb, verb, *args, code=code))

    def sdk_report(self, *args):
        return json.loads(self.journey.command(
            "SDK named JSON", [self.journey.flow.with_name("python"), "-I", "-c", SDK, *args],
            cwd=self.cwd, env=self.env,
        ))


def repair_selected(case, selected, output, before, *, sdk_first):
    backup = case.cwd / "right.backup"
    selected.rename(backup)
    assert not case.cli("missing selected bytes", "resume", *case.execution, code=2,
                        error="verified bytes")
    exact = backup.read_bytes()
    corrupt = bytes([exact[0] ^ 1]) + exact[1:]
    selected.write_bytes(corrupt)
    selected.chmod(0o400)
    assert not case.cli("corrupt selected bytes", "resume", *case.execution, code=2,
                        error="verified bytes")
    selected.unlink()
    wrong = case.cwd / "wrong.backup"
    wrong.write_bytes(corrupt)
    sibling_backup = case.cwd / "left.backup"
    sibling_backup.write_bytes(b"false")

    files = {path: path.read_bytes() for path in (case.source, case.manifest)}
    for path in files:
        path.unlink()
    # The operation must work even when the server defaults to read-only.
    pg = case.journey
    pg.sql("postgres", f"ALTER DATABASE {case.pg} SET default_transaction_read_only = on")
    assert pg.sql(case.pg, "SHOW transaction_read_only").strip() == "on"

    def args(path, slot=None, task="producer"):
        selector = ["--slot", slot] if slot is not None else []
        return ["artifact-restore", task, path, "--postgres", "--artifact-root", case.cas, *selector]

    def entries():
        return {path: (path.stat().st_ino, path.read_bytes())
                for path in selected.parent.iterdir() if path.is_file()}

    def refuse(label, *argv):
        retained = entries()
        assert not case.cli(label, *argv, code=2, error="artifact")
        assert entries() == retained

    refuse("missing slot", *args(backup))
    refuse("unknown slot", *args(backup, "unknown"))
    refuse("wrong task", *args(backup, "right", task="consumer"))
    refuse("wrong slot for backup", *args(backup, "left"))
    refuse("sibling backup for right", *args(sibling_backup, "right"))
    refuse("wrong digest at exact length", *args(wrong, "right"))
    selected.write_bytes(corrupt)
    selected.chmod(0o400)
    refuse("occupied corrupt CAS object", *args(backup, "right"))
    selected.unlink()
    retained = entries()

    def cli():
        return json.loads(case.cli("CLI slot repair", *args(backup, "right")))

    def sdk():
        return case.sdk_report("repair", backup, case.cas)

    first, repeat = (sdk, cli) if sdk_first else (cli, sdk)
    report = {"version": 1, "task": "producer", "slot": "right", "object": output}
    assert first() == report
    landed = entries()
    assert landed == {**retained, selected: (selected.stat().st_ino, exact)}
    assert repeat() == report and entries() == landed
    assert case.snapshot() == before
    check_effects(case.cwd, {"producer": 1})

    pg.sql("postgres", f"ALTER DATABASE {case.pg} RESET default_transaction_read_only")
    for path, raw in files.items():
        path.write_bytes(raw)


def check_exact_resume(case):
    first = case.report("run", *case.execution, "--max-attempts", "1", code=1)
    producer = first["tasks"]["producer"]
    assert first["tasks"]["consumer"] == {"status": "pending"}
    assert producer["status"] == "succeeded" and set(producer["named_outputs"]) == {"left", "right"}
    original, = case.receipts()
    assert original.startswith("producer|local:") and original.split("|")[2:4] == ["1", "1"]
    check_effects(case.cwd, {"producer": 1})

    selected = None
    for slot, data, size in (
        ("left", b"false", 8),
        ("right", b'{"numbers":[19,23]}', 48),
    ):
        output = producer["named_outputs"][slot]
        ref = output["artifact"]
        assert output["codec"] == {"id": "json", "version": 1, "max_bytes": size}
        digest = hashlib.sha256(data).hexdigest()
        assert ref["blob_digest"] == f"sha256:{digest}" and ref["byte_count"] == str(len(data))
        path = case.cas / ref["workspace_id"] / f"blob-{digest}"
        assert path.read_bytes() == data
        if slot == "left" and "--yaml" not in case.authoring:
            path.unlink()  # Resume must not require the unselected sibling's bytes.
        if slot == "right":
            selected = path

    before = case.snapshot()
    source = case.source.read_text(encoding="utf-8")
    case.source.write_text(source + "\n# different source\n", encoding="utf-8")
    assert not case.cli("source drift", "resume", *case.execution, code=2,
                        error="resume plan does not match")
    case.source.write_text(source, encoding="utf-8")
    if "--yaml" in case.authoring:
        case.manifest.write_text(MANIFEST.replace("output: right", "output: left"), encoding="utf-8")
        assert not case.cli("selected-slot drift", "resume", *case.execution, code=2,
                            error="resume plan does not match")
        case.manifest.write_text(MANIFEST, encoding="utf-8")
    assert selected is not None
    repair_selected(case, selected, producer["named_outputs"]["right"], before,
                    sdk_first="--yaml" in case.authoring)

    finished = case.report("resume", *case.execution, "--workers", "2")
    assert finished["tasks"]["producer"] == producer
    assert finished["tasks"]["consumer"]["value"] == 42
    consumer, retained = case.receipts()
    assert retained == original and consumer.startswith("consumer|local:")
    check_effects(case.cwd, {"producer": 1, "consumer": 1})

    before = case.snapshot()
    placement = case.cwd / "placement.json"
    placement.write_text('{"expected_revision":1,"profiles":{"worker":{}}}', encoding="utf-8")
    assert not case.cli("refuse retrofit of unconfigured named pair", "resume", *case.execution,
                        "--placement", placement, code=2, error="could not confirm placement")
    assert case.snapshot() == before
    assert case.report("resume", *case.execution) == finished
    manifest = case.manifest if "--yaml" in case.authoring else ""
    assert case.sdk_report(case.source, case.cas, manifest) == finished
    case.source.unlink()
    case.manifest.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    assert case.report("inspect", "--postgres") == finished
    assert case.sdk_report() == finished
    assert case.snapshot() == before
    check_effects(case.cwd, {"producer": 1, "consumer": 1})
    return finished


def check_inactive(case, finished):
    receipts = case.receipts()
    active = case.report("recovery-status", "--postgres")
    assert active["active"]
    expected = ["--postgres", "--expect-incarnation", active["incarnation"]]
    assert case.report("recovery-deactivate", *expected) == {**active, "active": False}
    assert case.report("inspect", "--postgres") == finished
    assert case.receipts() == receipts
    for verb in ("recovery-copy", "recovery-validate", "recovery-activate"):
        assert not case.cli("no artifact root", verb, *expected, code=2, error="recovery")
    check_effects(case.cwd, {"producer": 1, "consumer": 1})


def check_atomic_failure(case, *, consumers=("consumer",)):
    case.mode.write_text("over_budget", encoding="utf-8")
    failed = case.report("run", *case.execution, code=1)
    assert failed["tasks"]["producer"]["status"] == "failed"
    assert failed["tasks"]["producer"]["stage"] == "size_limit"
    assert "named_outputs" not in failed["tasks"]["producer"]
    assert {name: task for name, task in failed["tasks"].items() if name != "producer"} == {
        name: {"status": "blocked"} for name in consumers
    }
    row, = case.receipts()
    assert row.startswith("producer|local:") and row.split("|")[2:6] == ["0", "0", "", "1"]
    assert not list(case.cas.rglob("blob-*"))
    check_effects(case.cwd, {"producer": 1})


def check_passive_linked_consumer(case, target, report, selected_blob, target_incarnation, inspect_copy=None):
    pg = case.journey
    loaded = f"{target}_copy"
    pg.sql("postgres", f"CREATE DATABASE {loaded}")
    expected = ["--expect-incarnation", target_incarnation]
    storage = ["--artifact-root", case.cas]

    def invoke(db, verb, *args, code=0):
        raw = pg.command(verb, [pg.flow, verb, "--postgres", *args], cwd=case.cwd,
                         env=pg.flow_env(db), code=code)
        if code == 2:
            assert not raw
            return None
        return json.loads(raw)

    def retained(db):
        plan = pg.sql(db, "SELECT encode(plan, 'hex') FROM flow_native_v1.preview_rerun_link").strip()
        return retained_rows(pg, db), plan

    active = identity(pg, target)
    assert active["active"] and active["incarnation"] == target_incarnation
    inactive = {**active, "active": False}
    receipts, plan = retained(target)
    assert len(receipts["acceptance"]) == 1
    invoke(target, "recovery-validate", *expected, *storage, code=2)
    assert invoke(target, "recovery-deactivate", *expected) == inactive
    receipts["deployment"][0]["active"] = False
    assert retained(target) == (receipts, plan)
    copy_postgres(pg, target, loaded)
    assert retained(loaded) == (receipts, plan) and invoke(loaded, "recovery-status") == inactive
    before = pg.snapshot(loaded)
    invoke(loaded, "recovery-validate", "--expect-incarnation",
           report["rerun"]["parent"]["incarnation"], *storage, code=2)
    invoke(loaded, "recovery-validate", *expected, code=2)

    exact = selected_blob.read_bytes()
    corrupt_blob(selected_blob, exact)
    wrong = selected_blob.read_bytes()
    invoke(loaded, "recovery-validate", *expected, *storage, code=2)
    assert selected_blob.read_bytes() == wrong
    selected_blob.unlink()
    invoke(loaded, "recovery-validate", *expected, *storage, code=2)
    selected_blob.write_bytes(exact)
    selected_blob.chmod(0o400)
    assert invoke(loaded, "recovery-validate", *expected, *storage) == inactive
    sdk = [pg.flow.with_name("python"), "-I", "-c", SDK_VALIDATE, target_incarnation, case.cas]
    assert json.loads(pg.command("SDK passive named link", sdk, cwd=case.cwd,
                                 env=pg.flow_env(loaded))) == inactive
    invoke(loaded, "recovery-copy", *expected, *storage, code=2)
    invoke(loaded, "recovery-activate", *expected, *storage, code=2)
    invoke(loaded, "resume-linked", *case.authoring, *storage, code=2)

    offline = case.cas.with_name("passive-linked-cas-offline")
    case.cas.rename(offline)
    try:
        assert invoke(loaded, "recovery-status") == inactive
        assert invoke(loaded, "inspect") == report
        if inspect_copy:
            pg.sql("postgres", f"ALTER DATABASE {target} WITH ALLOW_CONNECTIONS false")
            source_paths = [case.source, case.manifest]
            for path in source_paths:
                path.rename(path.with_suffix(".offline"))
            try:
                inspect_copy(loaded)
            finally:
                for path in source_paths:
                    path.with_suffix(".offline").rename(path)
                pg.sql("postgres", f"ALTER DATABASE {target} WITH ALLOW_CONNECTIONS true")
    finally:
        offline.rename(case.cas)
    assert pg.snapshot(loaded) == before and retained(loaded) == (receipts, plan)

    # Exercise damaged cuts once; both authoring lanes use the same native pins.
    if "--yaml" in case.authoring:
        return
    crossed = json.loads(bytes.fromhex(plan))
    crossed["named_input"]["failed_consumer"]["fence"]["deployment"]["incarnation"] = target_incarnation
    wrong_plan = json.dumps(crossed, separators=(",", ":")).encode().hex()
    drop_outcome = ("DELETE FROM flow_native_v1.outcome_outbox; "
                    "DELETE FROM flow_native_v1.acceptance; ")
    faults = {
        "crossed": f"UPDATE flow_native_v1.preview_rerun_link SET plan = decode('{wrong_plan}', 'hex')",
        "bundle": "UPDATE flow_native_v1.acceptance SET bundle = decode('00', 'hex')",
        # Lifecycle instants reference attempts; drop them with the attempt.
        "pending": drop_outcome + "DELETE FROM flow_native_v1.attempt_lifecycle; "
                   "DELETE FROM flow_native_v1.attempt; "
                   "UPDATE flow_native_v1.invocation SET state = 'ready', epoch = 0",
        "held": drop_outcome + "UPDATE flow_native_v1.attempt SET state = 'held'; "
                "UPDATE flow_native_v1.invocation SET state = 'held'",
    }
    for fault, sql in faults.items():
        damaged = f"named_link_{fault}"
        pg.sql("postgres", f"CREATE DATABASE {damaged} TEMPLATE {loaded}")
        pg.sql(damaged, sql)
        snapshot = pg.snapshot(damaged)
        invoke(damaged, "recovery-status", code=2)
        invoke(damaged, "recovery-validate", *expected, *storage, code=2)
        assert pg.snapshot(damaged) == snapshot


def check_linked_consumer(case, *, yaml, producer, blob, data, rows, corrupt, inspect_linked, inactive_linked):
    pg = case.journey
    target = case.pg + "_linked"
    pg.sql("postgres", f"CREATE DATABASE {target}")
    parent_before, target_empty = case.snapshot(), pg.snapshot(target)
    rerun = ["rerun", *case.execution]
    execute = [*rerun, "--target-database", target]
    assert not case.cli("refuse absent or corrupt slot", *execute, "--task", "a_left", code=2,
                        error="verified bytes")
    if corrupt:
        blob.unlink()
    backup = case.cwd / "linked-left.backup"
    backup.write_bytes(data)
    selected = producer["named_outputs"]["left"]
    repair = case.report("artifact-restore", "producer", backup, "--slot", "left",
                         "--postgres", "--artifact-root", case.cas)
    assert repair["object"] == selected
    for selection in (
        ["--task", "producer"],
        ["--task", "consumer"],
        ["--task", "a_left", "--task", "consumer"],
        ["--task", "a_left", "--include-downstream"],
    ):
        assert not case.cli("refuse unsupported named selection", *execute, *selection, code=2)
    assert pg.snapshot(target) == target_empty and case.snapshot() == parent_before

    def sdk(action, database):
        return json.loads(pg.command(
            f"SDK linked named {action}",
            [pg.flow.with_name("python"), "-I", "-c", LINKED_SDK, action, case.source,
             case.manifest if yaml else "", case.cas, target],
            cwd=case.cwd, env=pg.flow_env(database),
        ))

    def target_cli(*argv, code=0):
        return pg.command(f"linked {argv[0]}", [pg.flow, *argv], cwd=case.cwd,
                          env=pg.flow_env(target), code=code)

    # The complete bundle authenticates both slots; execution reads just left.
    other = producer["named_outputs"]["right"]["artifact"]
    other_path = case.cas / other["workspace_id"] / f"blob-{other['blob_digest'].removeprefix('sha256:')}"
    parked = case.cwd / "linked-right.offline"
    other_path.rename(parked)
    try:
        dry = json.loads(case.cli("dry run exact named selection", *rerun, "--task", "a_left",
                                  "--dry-run"))
        assert sdk("dry", case.pg) == dry
        report = sdk("rerun", case.pg) if yaml else json.loads(
            case.cli("rerun only the failed consumer", *execute, "--task", "a_left")
        )
        assert report["tasks"].keys() == {"a_left"} and report["tasks"]["a_left"]["value"] == 17
        lineage = report["rerun"]
        assert lineage == dry["rerun"]
        assert lineage["parent"]["incarnation"] == rows["producer"][11]
        assert lineage["parent_revision"] == rows["producer"][7]
        assert lineage["reused"] == {"a_left": {"producer": {
            "commit": rows["producer"][1], "outcome": rows["producer"][12],
        }}}
        assert lineage["named_input"] == {"parameter": "label", "slot": "left", "original_failure": {
            "commit": rows["a_left"][1], "outcome": rows["a_left"][12],
        }}
        assert lineage["retained_objects"] == {"producer": selected["artifact"]}
        assert lineage["objects"] == {"outputs": {"producer": selected["codec"]}}
        facts = ("SELECT concat_ws('|', c.task, c.commit_id, c.attempt, w.deployment, c.succeeded::int) "
                 "FROM flow_native_v1.acceptance c JOIN flow_native_v1.attempt a ON a.id = c.attempt "
                 "JOIN flow_native_v1.worker w ON w.incarnation = a.worker")
        cut, = pg.sql(target, facts).splitlines()
        task, commit, attempt, incarnation, success = cut.split("|")
        assert (task, success) == ("a_left", "1") and commit == f"local:{attempt}"
        assert incarnation != rows["producer"][11] and commit not in {row[1] for row in rows.values()}
        check_effects(case.cwd, {"producer": 1, "consumer": 1, "a_left": 1})
        assert not case.cli("refuse an occupied linked target", *execute, "--task", "a_left", code=2)

        pg.sql("postgres", f"ALTER DATABASE {case.pg} WITH ALLOW_CONNECTIONS false")
        try:
            assert pg.sql("postgres", f"SELECT datallowconn FROM pg_database WHERE datname = '{case.pg}'").strip() == "f"
            resume = ["resume-linked", *case.execution]
            assert json.loads(target_cli(*resume)) == sdk("resume", target) == report
            target_settled = pg.snapshot(target)
            authored = case.manifest if yaml else case.source
            original = authored.read_text(encoding="utf-8")
            slot = "output: left" if yaml else '"output": "left"'
            limit = "max_bytes: 8" if yaml else '"max_bytes": 8'
            for before, after in ((slot, slot.replace("left", "right")), (limit, limit.replace("8", "9"))):
                assert before in original
                authored.write_text(original.replace(before, after), encoding="utf-8")
                assert not target_cli(*resume, code=2)
            authored.write_text(original, encoding="utf-8")

            # Native link readers and claims must reject losing source backend attribution.
            payload = pg.sql(target, "SELECT encode(plan, 'hex') FROM flow_native_v1.preview_rerun_link").strip()
            wrong_origin = json.loads(bytes.fromhex(payload))
            assert wrong_origin["named_input"].pop("backend") == "postgres"
            wrong = json.dumps(wrong_origin, separators=(",", ":")).encode().hex()
            update = "UPDATE flow_native_v1.preview_rerun_link SET plan = decode('{}', 'hex')"
            pg.sql(target, update.format(wrong))
            assert not target_cli("inspect", "--postgres", code=2)
            assert not target_cli(*resume, code=2)
            pg.sql(target, update.format(payload))

            offline_cas = case.cas.with_name("linked-cas-offline")
            case.cas.rename(offline_cas)
            try:
                assert json.loads(target_cli("inspect", "--postgres")) == sdk("inspect", target) == report
                ancestry = json.loads(target_cli("catalog", "ordinary-upstream", "--postgres",
                                                task, attempt))["ancestry"]
                assert ancestry["edges"] == [{
                    "consumer": task, "input": "label", "upstream": "producer",
                    "upstream_scope": "retained-parent", "upstream_slot": "left",
                }]
                assert [node["commit"] for node in ancestry["nodes"]] == [commit]
                assert [node["commit"] for node in ancestry["parent"]["nodes"]] == [rows["producer"][1]]
                if inspect_linked and not inactive_linked:
                    inspect_linked(case, target, ancestry, rows)
            finally:
                offline_cas.rename(case.cas)
            assert pg.snapshot(target) == target_settled
            if inspect_linked is None or inactive_linked:
                def inspect_copy(copy):
                    inspect_linked(case, copy, ancestry, rows)

                check_passive_linked_consumer(case, target, report, blob, incarnation,
                                              inspect_copy if inspect_linked else None)
        finally:
            pg.sql("postgres", f"ALTER DATABASE {case.pg} WITH ALLOW_CONNECTIONS true")
        assert pg.sql(target, facts).splitlines() == [cut]
        assert case.snapshot() == parent_before
    finally:
        parked.rename(other_path)


def check_fanout(case, *, yaml, bad_slot=None, corrupt=False, inspect_linked=None, inactive_linked=False):
    first = case.report("run", *case.execution, "--max-attempts", "1", code=1)
    producer = first["tasks"]["producer"]
    assert producer["status"] == "succeeded" and producer["named_outputs"].keys() == {"left", "right"}
    assert first["tasks"]["a_left"] == first["tasks"]["consumer"] == {"status": "pending"}
    original, = case.receipts()
    check_effects(case.cwd, {"producer": 1})

    if bad_slot:
        queued = case.snapshot()
        assert not case.cli("refuse unsettled fanout source", "rerun", *case.execution,
                            "--task", "a_left", "--dry-run", code=2)
        assert case.snapshot() == queued

    authored = case.manifest if yaml else case.source
    text = authored.read_text(encoding="utf-8")
    binding = "output: left" if yaml else '"output": "left"'
    authored.write_text(text.replace(binding, binding.replace("left", "right")), encoding="utf-8")
    before = case.snapshot()
    assert not case.cli("changed fanout binding", "resume", *case.execution, code=2,
                        error="resume plan does not match")
    assert case.snapshot() == before
    authored.write_text(text, encoding="utf-8")

    if bad_slot:
        ref = producer["named_outputs"][bad_slot]["artifact"]
        digest = ref["blob_digest"].removeprefix("sha256:")
        blob = case.cas / ref["workspace_id"] / f"blob-{digest}"
        data = blob.read_bytes()
        blob.unlink()
        if corrupt:
            blob.write_bytes(bytes([data[0] ^ 1]) + data[1:])
            blob.chmod(0o400)
        # Run with one worker; the first branch's input failure must settle
        # before the worker is free to run the other branch.
        final = case.report("resume", *case.execution, code=1)
    else:
        final = case.report("resume", *case.execution, "--workers", "2")
        assert case.sdk_report(case.source, case.cas, case.manifest if yaml else "") == final

    assert final["tasks"]["producer"] == producer
    outcomes = case.receipts()
    assert len(outcomes) == 3 and outcomes[-1] == original
    rows = {parts[0]: parts for parts in (row.split("|") for row in outcomes)}
    assert len({row[1] for row in rows.values()}) == 3
    effects = {"producer": 1}
    for slot, task, value in (("left", "a_left", 17), ("right", "consumer", 42)):
        status = final["tasks"][task]
        if slot == bad_slot:
            assert status["status"] == "failed" and status["stage"] == "input_read"
            assert "value" not in status and rows[task][2:4] == ["0", "0"]
        else:
            assert status["status"] == "succeeded" and status["value"] == value
            assert rows[task][2:4] == ["1", "0"]
            effects[task] = 1
    check_effects(case.cwd, effects)
    assert case.report("resume", *case.execution, code=int(bad_slot is not None)) == final
    assert case.receipts() == outcomes
    if bad_slot == "left":
        check_linked_consumer(case, yaml=yaml, producer=producer, blob=blob, data=data, rows=rows,
                              corrupt=corrupt, inspect_linked=inspect_linked, inactive_linked=inactive_linked)
        effects["a_left"] = 1
    before = case.snapshot()

    case.source.unlink()
    case.manifest.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    assert case.report("inspect", "--postgres") == case.sdk_report() == final
    for slot, task, parameter, sibling in (
        ("left", "a_left", "label", "consumer"),
        ("right", "consumer", "value", "a_left"),
    ):
        prefix = ["catalog", "ordinary-upstream", "--postgres", task]
        attempt = rows[task][8]
        assert not case.cli("crossed consumer attempt", *prefix, rows[sibling][8], code=2,
                            error="ORDINARY_ANCESTRY_UNAVAILABLE")
        if slot == bad_slot:
            assert not case.cli("failed branch ancestry", *prefix, attempt, code=2,
                                error="ORDINARY_ANCESTRY_UNAVAILABLE")
            continue
        proof = json.loads(case.cli("offline exact fanout ancestry", *prefix, attempt))["ancestry"]
        assert proof["root"] == dict(run=rows[task][6], revision=rows[task][7], task=task)
        assert proof["edges"] == [
            dict(consumer=task, input=parameter, upstream="producer", upstream_slot=slot)
        ]
        assert [(node["task"], node["attempt"], node["commit"]) for node in proof["nodes"]] == [
            (name, rows[name][8], rows[name][1]) for name in (task, "producer")
        ]
    if bad_slot:
        assert not case.cli("failed fanout cannot be passively recovered", "recovery-status",
                            "--postgres", code=2, error="recovery")
        assert not case.cli("failed fanout cannot be deactivated for copy", "recovery-deactivate",
                            "--postgres", "--expect-incarnation", rows["producer"][11],
                            code=2, error="recovery")
    else:
        status = case.report("recovery-status", "--postgres")
        assert status["active"] and status["incarnation"] == rows["producer"][11]
    assert case.snapshot() == before and case.receipts() == outcomes
    check_effects(case.cwd, effects)


def check_scope(case):
    before = case.snapshot()
    pickle = DAG.replace('"right": {"id": "json"', '"right": {"id": "pickle"')
    _, fanout, _ = fanout_sources(mixed=False)
    too_many = fanout + """
@task(inputs={"value": {"task": "producer", "output": "left"}})
def third_consumer(value):
    return value
"""
    for label, source in (("pickle", pickle), ("three consumers", too_many)):
        case.source.write_text(source, encoding="utf-8")
        assert not case.cli(label, "run", *case.execution, code=2)
    case.source.write_text(DAG, encoding="utf-8")
    placement = case.cwd / "placement.json"
    placement.write_text("{}", encoding="utf-8")
    assert not case.cli("placement", "run", *case.execution, "--placement", placement, code=2)
    assert not case.cli("no local CAS", "run", *case.authoring, "--postgres", code=2)
    assert case.snapshot() == before and not list(case.cas.iterdir())
    check_effects(case.cwd, {})


def check_placed_passive(pg, source, cwd, cas, authoring, report, config, *, faults, inspect_copy=None):
    target = f"{source}_copy"
    pg.sql("postgres", f"CREATE DATABASE {target}")

    def invoke(db, verb, *args, code=0):
        raw = pg.command(verb, [pg.flow, verb, "--postgres", *args], cwd=cwd,
                         env=pg.flow_env(db), code=code)
        if code == 2:
            assert not raw
            return None
        return json.loads(raw)

    active = identity(pg, source)
    inactive = {**active, "active": False}
    expected = ["--expect-incarnation", active["incarnation"]]
    storage = ["--artifact-root", cas]
    assert invoke(source, "recovery-status") == active
    invoke(source, "recovery-validate", *expected, *storage, code=2)
    assert invoke(source, "recovery-deactivate", *expected) == inactive
    copy_postgres(pg, source, target)
    original = retained_rows(pg, source)
    assert retained_rows(pg, target) == original
    assert invoke(target, "recovery-status") == inactive
    before = pg.snapshot(target)
    invoke(target, "recovery-validate", *expected, code=2)
    invoke(target, "recovery-validate", "--expect-incarnation", "stale", *storage, code=2)
    for output in report["tasks"]["producer"]["named_outputs"].values():
        ref = output["artifact"]
        blob = cas / ref["workspace_id"] / ("blob-" + ref["blob_digest"].removeprefix("sha256:"))
        saved = blob.with_name("saved-" + blob.name)
        blob.rename(saved)
        try:
            invoke(target, "recovery-validate", *expected, *storage, code=2)
            blob.write_bytes(saved.read_bytes())
            corrupt_blob(blob, saved.read_bytes())
            invoke(target, "recovery-validate", *expected, *storage, code=2)
        finally:
            saved.replace(blob)
    assert invoke(target, "recovery-validate", *expected, *storage) == inactive
    sdk = [pg.flow.with_name("python"), "-I", "-c", SDK_VALIDATE, active["incarnation"], cas]
    assert json.loads(pg.command("SDK validate placed named copy", sdk, cwd=cwd,
                                 env=pg.flow_env(target))) == inactive
    invoke(target, "recovery-copy", *expected, *storage, code=2)  # No rekey of configured history.
    # This load stays passive; ordinary_restore_activation.py covers deliberate
    # activation. A stale pin never activates it.
    invoke(target, "recovery-activate", "--expect-incarnation", "stale", *storage, code=2)
    config_data = json.loads(config.read_bytes())
    config.write_text(json.dumps(config_data | {"expected_revision": report["placement_revision"]}))
    invoke(target, "resume", *authoring, *storage, "--placement", config, code=2)
    invoke(target, "resume-linked", *authoring, *storage, code=2)

    paths = [*(arg for arg in authoring if isinstance(arg, Path)), config, cas]
    pg.sql("postgres", f"ALTER DATABASE {source} WITH ALLOW_CONNECTIONS false")
    try:
        for path in paths:
            path.rename(path.with_name(path.name + ".offline"))
        assert invoke(target, "recovery-status") == inactive
        assert invoke(target, "inspect") == report
        sdk = [pg.flow.with_name("python"), "-I", "-c", SDK]
        assert json.loads(pg.command("SDK inspect stopped placed named copy", sdk, cwd=cwd,
                                     env=pg.flow_env(target))) == report
        if report["tasks"].get("a_left", {}).get("status") == "cancelled":
            for name in ("a_left", "consumer"):
                pg.command("refuse cancellation on the inactive load", [pg.flow, "cancel", name, "--postgres"],
                           cwd=cwd, env=pg.flow_env(target), code=2,
                           error="local PostgreSQL configuration, connection or native store failed")
        if inspect_copy:
            inspect_copy(target)
    finally:
        pg.sql("postgres", f"ALTER DATABASE {source} WITH ALLOW_CONNECTIONS true")
        cas.with_name(cas.name + ".offline").rename(cas)
    assert pg.snapshot(target) == before and retained_rows(pg, target) == retained_rows(pg, source) == original

    if faults:
        remove = """DELETE FROM flow_native_v1.outcome_outbox WHERE commit_id IN
            (SELECT commit_id FROM flow_native_v1.acceptance WHERE task = 'a_left');
            DELETE FROM flow_native_v1.acceptance WHERE task = 'a_left'; """
        mutations = [
            ("wrong_admission", "UPDATE flow_native_v1.attempt SET placement_revision = 2 "
             "WHERE task = 'producer'"),
            ("crossed_slot", "UPDATE flow_native_v1.invocation SET inputs = "
             "(SELECT inputs FROM flow_native_v1.invocation WHERE task = 'consumer') WHERE task = 'a_left'"),
            ("bad_bundle", "UPDATE flow_native_v1.acceptance SET bundle = decode('00','hex') "
             "WHERE task = 'producer'"),
        ]
        if report["tasks"]["a_left"]["status"] == "cancelled":
            mutations.extend([
                ("dispatched", "UPDATE flow_native_v1.invocation SET state = 'ready', epoch = 1 WHERE task = 'a_left'"),
                ("nonzero_cancellation", "UPDATE flow_native_v1.invocation SET epoch = 1 WHERE task = 'a_left'"),
            ])
        else:
            mutations.extend([
                ("held", remove + "UPDATE flow_native_v1.attempt SET state = 'held' WHERE task = 'a_left'; "
                 "UPDATE flow_native_v1.invocation SET state = 'held' WHERE task = 'a_left'"),
                ("cancelled_with_attempt", "UPDATE flow_native_v1.invocation SET state = 'cancelled', epoch = 0 WHERE task = 'a_left'"),
            ])
        for name, sql in mutations:
            damaged = f"{source}_{name}"
            pg.sql("postgres", f"CREATE DATABASE {damaged} TEMPLATE {target}")
            pg.sql(damaged, sql)
            snapshot = pg.snapshot(damaged)
            invoke(damaged, "recovery-status", code=2)
            invoke(damaged, "recovery-validate", *expected, *storage, code=2)
            invoke(damaged, "inspect", code=2)
            assert pg.snapshot(damaged) == snapshot


def check_placed_fanout(case, *, yaml, damage=None, inspect_placed=None, inspect_copy=None):
    config = case.cwd / "placement.json"
    policy = {
        "groups": {"left": {"tasks": ["a_left"]}},
        "group_routes": {"left": ["reader"]},
        "requires": {"a_left": ["decode"]},
        "profiles": {
            "writer": {"exclude": {"tasks": ["a_left"]}},
            "reader": {"online": False, "capabilities": ["decode"], "allow": {"tasks": ["a_left"]}},
        },
        "retain_offline": True,
    }

    def execute(action, placement, *, sdk=False, code=0):
        config.write_text(json.dumps(placement), encoding="utf-8")
        if sdk:
            raw = case.journey.command(
                f"SDK configured named {action}",
                [case.journey.flow.with_name("python"), "-I", "-c", SDK_PLACEMENT, action,
                 case.source, "--postgres", case.cas, config, *([case.manifest] if yaml else [])],
                cwd=case.cwd, env=case.env, code=code,
            )
        else:
            raw = case.cli(f"configured named {action}", action, *case.execution,
                           "--placement", config, code=code)
        if code == 2:
            assert not raw
            return None
        return json.loads(raw)

    empty = case.snapshot()
    execute("run", policy | {"requires": {"a_left": ["unavailable"]}}, code=2)
    assert case.snapshot() == empty and not list(case.cas.iterdir())
    check_effects(case.cwd, {})
    initial = execute("run", policy, sdk=yaml, code=1)
    assert initial["placement_revision"] == 1
    assert initial["tasks"]["a_left"] == {"status": "pending"}
    assert initial["tasks"]["consumer"]["value"] == 42
    check_effects(case.cwd, {"producer": 1, "consumer": 1})
    receipts = case.receipts()
    assert [row.split("|", 1)[0] for row in receipts] == ["consumer", "producer"]
    checkpoint = case.snapshot()
    # A never-dispatched consumer is a recoverable cut; status changes nothing.
    status = json.loads(case.cli("recovery status with offline pending consumer",
                                 "recovery-status", "--postgres"))
    assert status["active"] and status["incarnation"] == identity(case.journey, case.pg)["incarnation"]
    assert case.snapshot() == checkpoint

    discover = ("discover-placement", "a_left", "--postgres")
    paths = [case.source, case.manifest, config, case.cas]
    for path in paths:
        path.rename(path.with_name(path.name + ".offline"))
    try:
        assert case.report("inspect", "--postgres") == case.sdk_report() == initial
        pending = json.loads(case.cli("offline discovery", *discover))
        assert pending["placement_revision"] == 1 and pending["attempts"] == []
        assert pending["compatible_registered_workers"] == []
        assert [row["worker_slot"] for row in pending["current_workers"]] == ["writer"]
        assert pending["offline_profiles"] == [
            {"worker_slot": "reader", "compatible": True, "reasons": []},
        ]
    finally:
        for path in paths:
            path.with_name(path.name + ".offline").rename(path)
    assert case.snapshot() == checkpoint

    replacement = {key: value for key, value in policy.items() if key != "retain_offline"} | {
        "expected_revision": 1,
        "profiles": policy["profiles"] | {
            "reader": policy["profiles"]["reader"] | {"online": True},
        },
    }
    execute("resume", replacement | {"expected_revision": 2}, code=2)
    execute("resume", replacement | {"requires": {}}, code=2)
    weak = replacement["profiles"]["reader"] | {"capabilities": []}
    execute("resume", replacement | {"profiles": replacement["profiles"] | {"reader": weak}}, code=2)
    authored = case.manifest if yaml else case.source
    exact_source = authored.read_bytes()
    authored.write_bytes(exact_source + b"\n# exact authoring mismatch\n")
    execute("resume", replacement, code=2)
    authored.write_bytes(exact_source)
    assert not case.cli("refuse unconfigured resume of placed graph", "resume", *case.execution, code=2)
    assert case.snapshot() == checkpoint and case.receipts() == receipts

    outputs = initial["tasks"]["producer"]["named_outputs"]

    def blob(slot):
        ref = outputs[slot]["artifact"]
        return case.cas / ref["workspace_id"] / ("blob-" + ref["blob_digest"].removeprefix("sha256:"))

    selected = blob("left")
    exact = selected.read_bytes()
    assert exact == b"false"
    sibling = blob("right")
    sibling_exact = sibling.read_bytes()
    sibling.unlink()  # The already-settled sibling is not an input to this claim.
    backup = case.cwd / "left.backup"
    backup.write_bytes(exact)
    (case.cwd / "sibling.backup").write_bytes(sibling_exact)
    selected.unlink()
    if damage == "corrupt":
        selected.write_bytes(b"true ")
        selected.chmod(0o400)

    pg = case.journey
    role = f"{case.pg}_repair"
    writer = f"{role}_writer"
    pg.sql(case.pg, f"""
        CREATE ROLE {role} LOGIN;
        CREATE ROLE {writer} LOGIN;
        ALTER ROLE {role} SET default_transaction_read_only = on;
        ALTER ROLE {writer} SET default_transaction_read_only = on;
        REVOKE TEMPORARY ON DATABASE {case.pg} FROM PUBLIC;
        GRANT CONNECT ON DATABASE {case.pg} TO {role}, {writer};
        GRANT USAGE ON SCHEMA flow_native_v1 TO {role}, {writer};
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO {role}, {writer};
        GRANT INSERT ON flow_native_v1.invocation TO {writer};
    """)

    if not yaml and not damage:
        # The ordinary writer may have a broad INSERT grant in other native
        # fixtures. It still cannot claim an empty control-pin table, and
        # the owner cannot add a pin after installation has committed.
        reject_insert = """
            DO $$
            BEGIN
                INSERT INTO flow_native_v1.preview_all_done
                SELECT run, revision, task FROM flow_native_v1.invocation WHERE task = 'a_left';
                RAISE EXCEPTION 'accepted a late control pin';
            EXCEPTION WHEN SQLSTATE 'RF001' THEN
                IF SQLERRM <> '{}' THEN RAISE; END IF;
            END;
            $$;
        """
        pg.sql(case.pg, f"""
            {reject_insert.format('ordinary control pins require fresh local preview installation')}
            GRANT INSERT ON flow_native_v1.preview_all_done TO {writer};
            SET LOCAL ROLE {writer};
            {reject_insert.format('ordinary control pins are immutable')}
            RESET ROLE;
            REVOKE INSERT ON flow_native_v1.preview_all_done FROM {writer};
        """)
        assert pg.sql(case.pg, "SELECT count(*) FROM flow_native_v1.preview_all_done").strip() == "0"

    def role_env(user):
        return case.env | {DSN: case.env[DSN].replace(" user=postgres ", f" user={user} ")}

    def repair():
        repair_placed_slot(case.cwd, pg.flow, pg.flow.with_name("python"), role_env(role),
                           ["--postgres"], case.cas, [path for path in paths if path != case.cas],
                           outputs, backup, case.snapshot, sdk_first=yaml, writable_env=role_env(writer))

    if not damage:
        repair()
        assert case.report("inspect", "--postgres") == initial
        assert json.loads(case.cli("discover after pending slot repair", *discover)) == pending
        check_effects(case.cwd, {"producer": 1, "consumer": 1})
    final = execute("resume", replacement, sdk=not yaml, code=1 if damage else 0)
    assert final["placement_revision"] == 2
    assert all(final["tasks"][task] == initial["tasks"][task] for task in ("producer", "consumer"))
    if damage:
        assert final["tasks"]["a_left"]["stage"] == "input_read"
    else:
        assert final["tasks"]["a_left"]["value"] == 17
    expected_effects = {"producer": 1, "consumer": 1} | ({} if damage else {"a_left": 1})
    check_effects(case.cwd, expected_effects)
    settled = case.receipts()
    assert settled[1:] == receipts
    admissions = """SELECT concat_ws('|', task, epoch, placement_revision, logical_id, worker)
        FROM flow_native_v1.attempt JOIN flow_native_v1.worker ON worker = incarnation ORDER BY task"""
    rows = case.journey.sql(case.pg, admissions).splitlines()
    assert [row.rsplit("|", 1)[0] for row in rows] == [
        "a_left|1|2|reader", "consumer|1|1|writer", "producer|1|1|writer",
    ]
    assert rows[1].rsplit("|", 1)[1] == rows[2].rsplit("|", 1)[1]
    [attempt] = json.loads(case.cli("replacement discovery", *discover))["attempts"]
    assert attempt["attempt_epoch"] == 1 and attempt["placement_revision"] == 2
    assert attempt["worker_incarnation"] == rows[0].rsplit("|", 1)[1]
    completed = case.snapshot()
    execute("resume", replacement, code=2)
    assert case.snapshot() == completed
    if damage:
        repair()
        assert case.report("inspect", "--postgres") == final
        replay = execute("resume", replacement | {"expected_revision": 2}, code=1)
        assert replay["tasks"] == final["tasks"] and case.receipts() == settled
        assert case.journey.sql(case.pg, admissions).splitlines() == rows
        assert not case.cli("refuse placed named linked selection", "rerun", *case.execution,
                            "--task", "a_left", "--dry-run", code=2, error="configured placement")
        assert not case.cli("refuse failed named passive recovery", "recovery-status", "--postgres", code=2)
    else:
        sibling.write_bytes(sibling_exact)
        sibling.chmod(0o400)
        if inspect_placed is None:
            check_placed_passive(case.journey, case.pg, case.cwd, case.cas, case.authoring,
                                 final, config, faults=not yaml and inspect_copy is None, inspect_copy=inspect_copy)
        else:
            for path in paths:
                path.rename(path.with_name(path.name + ".offline"))
            inspect_placed(case)
    check_effects(case.cwd, expected_effects)


def check_acknowledgment(case, *, prepared_only):
    pg = case.journey
    offline = case.cwd / "offline"

    def cut():
        if not prepared_only:
            case.cas.rename(offline)

    with _hold_worker_commit_ready(
        pg, "acceptance", route="named", commit_number=3 if prepared_only else 4, before_reply=cut,
    ) as (directory, ready, retired):
        start = monotonic()
        raw = pg.command(
            "withhold the named producer COMMIT acknowledgment",
            [pg.flow, "run", *case.execution], cwd=case.cwd,
            env=pg.flow_env(case.pg, address=f"host='{directory}'"),
            code=2 if prepared_only else 1, timeout=10,
        )
        assert ready.is_set() and retired.wait(1) and monotonic() - start < 8
    evidence = "SELECT convert_from(preview_completion,'UTF8') FROM flow_native_v1.attempt WHERE task='producer'"
    pin = pg.sql(case.pg, evidence)
    record = json.loads(pin)
    assert record["format"] == "local-preview-completion-v1"
    assert set(json.loads(record["canonical_bundle"])["returned"]["slots"]) == {"left", "right"}
    original = case.receipts()
    if prepared_only:
        assert not raw and not original
        pg.command("fence the unresolved original dispatch", [pg.flow, "cancel", "producer", "--postgres"],
                   cwd=case.cwd, env=case.env)
        final = case.report("resume", *case.execution, code=1)
        assert final["tasks"]["producer"] == {"status": "held"}
        assert final["tasks"]["consumer"] == {"status": "blocked"}
        assert not case.receipts()
        check_effects(case.cwd, {"producer": 1})
    else:
        first = json.loads(raw)
        assert offline.is_dir() and first["tasks"]["producer"]["status"] == "succeeded"
        assert first["tasks"]["consumer"] == {"status": "pending"}
        assert len(original) == 1 and record["completion"]["commit"] == original[0].split("|")[1]
        offline.rename(case.cas)
        final = case.report("resume", *case.execution)
        assert final["tasks"]["consumer"]["value"] == 42
        assert original[0] in case.receipts()
        check_effects(case.cwd, {"producer": 1, "consumer": 1})
    assert case.report("inspect", "--postgres") == final
    assert pg.sql(case.pg, evidence) == pin


def check_configured_acknowledgment(case, *, commits):
    pg = case.journey
    config = case.cwd / "placement.json"
    config.write_text(json.dumps({"profiles": {"original": {}}}), encoding="utf-8")
    release = case.cwd / "release"
    offline = case.cwd / "cas-offline"
    case.source.write_text(DAG.replace(
        '    record("producer")\n',
        '''    record("producer")
    from time import monotonic, sleep
    Path("producer-ready").write_bytes(b"once\\n")
    until = monotonic() + 50
    while not Path("release").exists():
        assert monotonic() < until
        sleep(0.02)
''',
    ), encoding="utf-8")
    execution = [*case.execution, "--placement", config]

    def attempt():
        return json.loads(pg.sql(case.pg, """
            SELECT json_build_array(id, worker, epoch, placement_revision, deadline_ms,
                                    state, convert_from(preview_completion, 'UTF8'))
            FROM flow_native_v1.attempt WHERE task = 'producer'
        """))

    def cut():
        if commits:
            # A readback of the retained named envelope needs no artifact I/O.
            case.cas.rename(offline)
        else:
            # Prove that final acceptance started but cannot commit late.
            # The sequence increment survives rollback as fixture-only evidence.
            pg.sql(case.pg, """
                CREATE SEQUENCE public.final_acceptance_started;
                CREATE FUNCTION public.reject_final() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM nextval('public.final_acceptance_started');
                    PERFORM pg_sleep(3);
                    RAISE EXCEPTION 'fixture rollback';
                END $$;
                CREATE TRIGGER reject_final BEFORE INSERT ON flow_native_v1.acceptance
                FOR EACH ROW EXECUTE FUNCTION public.reject_final();
            """)

    with _hold_worker_commit_ready(
        pg, "acceptance", route="named", commit_number=4 if commits else 3,
        before_reply=cut, withhold=commits, idle_timeout=65,
    ) as (directory, ready, retired):
        proxy = pg.flow_env(case.pg, address=f"host='{directory}'")
        with subprocess.Popen(
            [pg.flow, "run", *execution], cwd=case.cwd, env=proxy,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True,
        ) as original:
            try:
                wait_for(case.cwd / "producer-ready", original)
                first = attempt()
                assert first[2:4] == [1, 1] and first[5:] == ["active", None]
                if commits:
                    wait_past(first[4])
                    renewed = attempt()
                    assert original.poll() is None and renewed[:4] == first[:4]
                    assert renewed[4] > first[4] and renewed[5:] == first[5:]
                started = monotonic()
                release.touch()
                stdout, stderr = original.communicate(timeout=10)
                require(not any(token in stdout or token in stderr for token in pg.sentinels),
                        "configured named acceptance leaked a sentinel")
                require(original.returncode == (1 if commits else 2),
                        f"configured named acceptance exited {original.returncode}\n{stdout}\n{stderr}")
            finally:
                if original.poll() is None:
                    os.killpg(original.pid, signal.SIGKILL)
                    original.communicate(timeout=5)
        assert ready.is_set() and retired.wait(1) and monotonic() - started < 8

    retained = attempt()
    assert retained[:4] == first[:4] and retained[6]
    record = json.loads(retained[6])
    completion = record["completion"]
    assert record["format"] == "local-preview-completion-v1"
    assert completion["commit"] == f"local:{first[0]}"
    assert completion["fence"]["worker_incarnation"] == first[1]
    assert set(json.loads(record["canonical_bundle"])["returned"]["slots"]) == {"left", "right"}

    config.write_text(json.dumps({
        "expected_revision": 1, "profiles": {"replacement": {}},
    }), encoding="utf-8")
    before = case.receipts()
    if commits:
        observed = json.loads(stdout)
        assert observed["placement_revision"] == 1 and offline.is_dir()
        assert observed["tasks"]["producer"]["status"] == "succeeded"
        assert observed["tasks"]["consumer"] == {"status": "pending"}
        [original_receipt] = before
        fields = original_receipt.split("|")
        assert fields[:4] == ["producer", completion["commit"], "1", "1"]
        assert bytes.fromhex(fields[4]).decode() == record["canonical_bundle"]
        assert fields[8:11] == [first[0], "1", first[1]] and fields[12] == completion["outcome"]
        offline.rename(case.cas)
        final = case.report("resume", *execution)
        assert final["placement_revision"] == 2
        assert final["tasks"]["producer"] == observed["tasks"]["producer"]
        assert final["tasks"]["consumer"]["value"] == 42
        picked = pg.sql(case.pg, """
            SELECT concat_ws('|', a.epoch, a.placement_revision, w.logical_id)
            FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker
            WHERE a.task = 'consumer'
        """).strip()
        assert picked == "1|2|replacement"
        assert original_receipt in case.receipts() and attempt() == retained
        check_effects(case.cwd, {"producer": 1, "consumer": 1})
    else:
        assert not stdout and "completion not confirmed" in stderr and not before
        assert pg.sql(case.pg, "SELECT last_value, is_called FROM public.final_acceptance_started").strip() == "1|t"
        assert retained[5] == "active"
        wait_past(retained[4])
        final = case.report("resume", *execution, code=1)
        assert final["placement_revision"] == 2
        assert final["tasks"] == {"producer": {"status": "held"}, "consumer": {"status": "blocked"}}
        assert attempt() == [*retained[:5], "held", retained[6]] and not case.receipts()
        assert pg.sql(case.pg, "SELECT count(*) FROM flow_native_v1.attempt").strip() == "1"
        check_effects(case.cwd, {"producer": 1})
    assert case.report("inspect", "--postgres") == final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--source-native", type=Path, help="matching source-built flow-local instead of a wheel")
    parser.add_argument("--image", default="postgres:16.4")
    focus = parser.add_mutually_exclusive_group()
    focus.add_argument("--acceptance-ack", action="store_true", help="only run prepared and final acknowledgment loss cases")
    focus.add_argument("--configured-acceptance-ack", action="store_true",
                       help="only run configured named final acceptance and replacement cases")
    args = parser.parse_args()
    if (args.wheel is None) == (args.source_native is None):
        parser.error("provide a wheel or a source-built executable")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("PostgreSQL fixture requires Docker and a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-named-") as scratch:
        journey = Journey(Path(scratch), docker)
        if args.wheel:
            journey.install(args.wheel.resolve(strict=True))
        else:
            stage_source(journey.root, args.source_native.resolve(strict=True), journey.env)
        with journey.server(args.image):
            if args.configured_acceptance_ack:
                check_configured_acknowledgment(NamedCase(journey, "named_placed_committed"), commits=True)
                check_configured_acknowledgment(NamedCase(journey, "named_placed_unconfirmed"), commits=False)
                print("PASS configured named final ACK loss and original prepared hold")
                return
            if args.acceptance_ack:
                check_acknowledgment(NamedCase(journey, "named_prepared_ack"), prepared_only=True)
                check_acknowledgment(NamedCase(journey, "named_final_ack"), prepared_only=False)
                print("PASS named PostgreSQL prepared and final acknowledgment loss")
                return
            for yaml in (False, True):
                check_placed_named_cancel(
                    journey.root / f"cancel-{yaml}", journey.flow, journey.flow.with_name("python"),
                    journey.env, yaml=yaml, postgres=journey,
                    passive=partial(check_placed_passive, journey),
                )
            check_scope(NamedCase(journey, "named_scope"))
            for case in (NamedCase(journey, "named_python"), NamedCase(journey, "named_yaml", yaml=True)):
                check_inactive(case, check_exact_resume(case))
            check_atomic_failure(NamedCase(journey, "named_failure"))
            check_atomic_failure(NamedCase(journey, "fanout_failure", fanout=True),
                                 consumers=("a_left", "consumer"))
            check_fanout(NamedCase(journey, "fanout_python", fanout=True), yaml=False)
            check_fanout(NamedCase(journey, "fanout_yaml", yaml=True, fanout=True), yaml=True)
            check_fanout(NamedCase(journey, "fanout_missing", fanout=True), yaml=False, bad_slot="left")
            check_fanout(NamedCase(journey, "fanout_corrupt", yaml=True, fanout=True),
                         yaml=True, bad_slot="left", corrupt=True)
            pair = NamedCase(journey, "placed_pair", yaml=True)
            config = pair.cwd / "placement.json"
            config.write_text('{"profiles":{"reader":{}}}', encoding="utf-8")
            report = pair.report("run", *pair.execution, "--placement", config)
            assert report["placement_revision"] == 1 and report["tasks"]["consumer"]["value"] == 42
            check_placed_passive(journey, pair.pg, pair.cwd, pair.cas, pair.authoring,
                                 report, config, faults=False)
            for name, yaml, damage in (
                ("placed_python", False, None), ("placed_yaml", True, None),
                ("placed_missing", False, "missing"), ("placed_corrupt", True, "corrupt"),
            ):
                check_placed_fanout(NamedCase(journey, name, yaml=yaml, fanout=True),
                                    yaml=yaml, damage=damage)
    print("PASS dedicated PostgreSQL named JSON: slot repair, cancellation, passive recovery, and unconfigured linked recovery")


if __name__ == "__main__":
    main()
