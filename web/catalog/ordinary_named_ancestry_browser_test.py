"""Publish exact named-output ancestry and browse it over static GETs."""

import argparse
from contextlib import closing
from functools import partial
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

from ordinary_ancestry_browser_test import (
    HEAD, READER, TABLES, UNAVAILABLE, browse, grant_reader, member, provision_reader,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_fanout import check as check_fanout_recovery, check_placed, check_placed_named_cancel, fanout_sources
from ordinary_named_outputs import authoring_sources, native
from ordinary_placed_json_recovery import mutate_copy
from ordinary_postgres_named_json import (
    NamedCase, check_exact_resume, check_fanout, check_placed_fanout, check_placed_passive,
)
from ordinary_postgres_named_recovery import recover
from ordinary_recovery import copy_postgres
from ordinary_rerun import check_effects, install
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

RUN = "local-preview-v1"


def check(root, flow, env, *, yaml, fanout, mixed):
    private = root / "private"
    private.mkdir(parents=True, mode=0o700)
    cas = private / "cas"
    cas.mkdir(mode=0o700)
    source, manifest, db = (private / name for name in ("tasks.py", "dag.yaml", "run.sqlite"))
    sources = fanout_sources if fanout else authoring_sources
    implementation, decorated, manifest_text = sources(mixed=mixed)
    source.write_text(implementation if yaml else decorated, encoding="utf-8")
    if yaml:
        manifest.write_text(manifest_text, encoding="utf-8")
    store = ["--db", db, "--artifact-root", cas]
    authoring = [source, "--yaml", manifest] if yaml else [source]
    (private / "mode").write_text("ok", encoding="utf-8")
    command("accept producer only", [flow, "run", *authoring, *store, "--max-attempts", "1"],
            private, env, code=1)
    producer, = native(db)
    assert producer[:1] == ("producer",) and producer[2:] == (1, 1, None)
    (private / "mode").unlink()
    command("resume named consumers", [flow, "resume", *authoring, *store, "--workers", "2"], private, env)
    consumers = {"consumer": ("value", "right")}
    if fanout:
        consumers["a_left"] = ("label", "left")
    check_effects(private, dict.fromkeys(("producer", *consumers), 1))
    receipts = {row[0]: row for row in native(db)}
    assert receipts.pop("producer") == producer and receipts.keys() == consumers.keys()
    source.unlink()
    if yaml:
        manifest.unlink()
    cas.rename(private / "offline-cas")
    before = db_snapshot(db, ignore_empty_wal=True)
    missing = private / "no-seal.sqlite"
    mutate_copy(db, missing, "UPDATE deployment SET ordinary_input_bindings=NULL, ordinary_inputs_sealed=0",
                trigger="ordinary_input_bindings_immutable")
    missing.chmod(0o600)

    published = []
    for task, (parameter, slot) in consumers.items():
        _, commit, succeeded, named_bundle, named_input = receipts[task]
        assert succeeded == 1 and named_bundle == 0
        link = json.loads(named_input)
        exact = link["consumer"]
        upstream = link["producer"]["completion"]
        assert exact["commit"] == commit and upstream["commit"] == producer[1]
        attempt = exact["fence"]["attempt"]
        trace = json.loads(command("read exact ordinary ancestry",
                                   [flow, "catalog", "ordinary-upstream", db, task, attempt],
                                   private, env))["ancestry"]
        assert trace["edges"] == [{"consumer": task, "input": parameter, "upstream": "producer",
                                   "upstream_slot": slot}]
        assert trace["root"] == exact["fence"]["invocation"]
        assert trace["nodes"] == [
            dict(task=completion["fence"]["invocation"]["task"], attempt=completion["fence"]["attempt"],
                 commit=completion["commit"], outcome=completion["outcome"], control_only=[])
            for completion in (exact, upstream)
        ]
        document_root = root / task
        destination = document_root / "catalog"
        destination.mkdir(parents=True)
        args = [flow, "catalog", "export-sqlite", db, destination]
        pins = ["--ordinary-ancestry", trace["root"]["revision"], task, attempt]
        result = json.loads(command("publish exact named ancestry", [*args, RUN, *pins], private, env))
        head = (destination / HEAD).read_bytes()
        cut = json.loads(head)
        assert cut["native"] == result["native"] and cut["generation"] == result["generation"]
        assert cut["observation"] is None and cut["archives"] == [] and cut["indexes"]["asset"] == []
        assert (destination / "generations" / cut["generation"] / "root.json").read_bytes() == head
        index, = cut["indexes"]["run"]
        row, = member(destination, index["ref"])
        detail = member(destination, row["detail"])
        assert detail["ordinary_ancestry"] == trace and detail["lineage"] is None
        sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

        def refuse(label, argv):
            assert not command(label, argv, private, env, code=2)
            assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

        crossed = next((json.loads(row[-1])["consumer"]["fence"]["attempt"]
                        for name, row in receipts.items() if name != task), upstream["fence"]["attempt"])
        for wrong in (crossed, "missing-attempt"):
            refuse("wrong accepted attempt", [*args, RUN, *pins[:-1], wrong])
        refuse("wrong run", [*args, "missing-run", *pins])
        refuse("wrong revision", [*args, RUN, pins[0], "sha256:" + "0" * 64, task, attempt])
        refuse("wrong task", [*args, RUN, *pins[:2], "no-task", attempt])
        refuse("producer has no consumer binding",
               [*args, RUN, *pins[:2], "producer", upstream["fence"]["attempt"]])
        refuse("missing sealed binding",
               [flow, "catalog", "export-sqlite", missing, destination, RUN, *pins])
        for extra in (["unused:asset"], ["--invocations", "rev/task"], ["--observation", "a", "b", "c"],
                      ["--supplied-inputs", "asset", "materialization", "commit"], pins):
            refuse("mixed or duplicate mode", [*args, RUN, *extra, *pins])
        refuse("literal option injection", [*args, RUN, "--", *pins])

        published.append((document_root, trace, cut, (index["ref"]["path"], row["detail"]["path"]),
                          f"producer (slot {slot}) → {task} ({parameter})"))
    assert len({cut["native"]["read_cut"] for _, _, cut, _, _ in published}) == len(consumers)
    assert db_snapshot(db, ignore_empty_wal=True) == before
    # Remove the retained private workspace from its original locator before starting static HTTP.
    private.rename(root / "offline")
    for directory, trace, cut, pages, label in published:
        browse(directory, trace, cut, pages, edge_labels=(label,))


def postgres_receipts(case, task, parameter, slot):
    rows = {row[0]: row for row in (line.split("|") for line in case.receipts())}
    namespace, run_incarnation = case.journey.sql(
        case.pg, "SELECT namespace, incarnation FROM flow_native_v1.deployment WHERE singleton",
    ).strip().split("|")
    nodes = []
    for name in (task, "producer"):
        _, commit, success, named, _, _, run, revision, attempt, epoch, _, incarnation, outcome = rows[name]
        assert success == epoch == "1" and incarnation == run_incarnation
        assert named == ("1" if name == "producer" else "0")
        if name == task:
            root = dict(run=run, revision=revision, task=task)
        else:
            assert (run, revision) == (root["run"], root["revision"])
        nodes.append(dict(task=name, attempt=attempt, commit=commit, outcome=outcome, control_only=[]))
    return dict(
        deployment=dict(namespace=namespace, incarnation=run_incarnation), root=root, nodes=nodes,
        edges=[dict(consumer=task, input=parameter, upstream="producer", upstream_slot=slot)],
    )


def damage_named_databases(journey, source):
    marker = "flow_native_v1.local_preview_v1"
    changes = {
        "named_missing": f"UPDATE {marker} SET ordinary_input_bindings = NULL, ordinary_inputs_sealed = false",
        "named_crossed": f"""UPDATE {marker} SET ordinary_input_bindings = convert_to(
            replace(convert_from(ordinary_input_bindings, 'UTF8'), '"slot":"right"', '"slot":"left"'),
            'UTF8')""",
    }
    for db, change in changes.items():
        journey.sql("postgres", f"CREATE DATABASE {db} TEMPLATE {source}")
        journey.sql(db, f"""
            ALTER TABLE {marker} DISABLE TRIGGER ordinary_inputs_immutable;
            {change};
            ALTER TABLE {marker} ENABLE TRIGGER ordinary_inputs_immutable
        """)
    missing_receipt = "named_no_outbox"
    journey.sql("postgres", f"CREATE DATABASE {missing_receipt} TEMPLATE {source}")
    journey.sql(missing_receipt, """
        DELETE FROM flow_native_v1.outcome_outbox
        WHERE commit_id = (SELECT commit_id FROM flow_native_v1.acceptance WHERE task = 'producer')
    """)
    return (*changes, missing_receipt)


def check_postgres(root, wheel):
    journey = Journey(root, shutil.which("docker") or "docker")
    journey.install(wheel)
    published = []
    with journey.server(POSTGRES_IMAGE, expected_major=16):
        pairs = [NamedCase(journey, "named_python"), NamedCase(journey, "named_yaml", yaml=True)]
        for case in pairs:
            check_exact_resume(case)
        fanouts = []
        for yaml in (False, True):
            case = NamedCase(journey, f"fanout_{'yaml' if yaml else 'python'}", yaml=yaml, fanout=True)
            check_fanout(case, yaml=yaml)
            fanouts.append(case)
        damaged = damage_named_databases(journey, pairs[0].pg)
        uid = provision_reader(journey, (*(case.pg for case in (*pairs, *fanouts)), *damaged),
                               tables=(*TABLES, "source_capture"))
        for case in (*pairs, *fanouts):
            published.append(publish_postgres(case, uid, damaged if case is pairs[0] else (),
                                              task="consumer", parameter="value", slot="right"))
        for case in fanouts:
            published.append(publish_postgres(case, uid, (), task="a_left", parameter="label", slot="left"))
    journey.command("PostgreSQL removed", [*journey.docker, "inspect", journey.name], code=1)
    for directory, trace, cut, pages, label in published:
        browse(directory, trace, cut, pages, edge_labels=(label,))


def publish_postgres(case, uid, damaged, *, task, parameter, slot):
    journey = case.journey
    expected = postgres_receipts(case, task, parameter, slot)
    consumer, producer = expected["nodes"]
    anchor = dict(expected["root"], attempt=consumer["attempt"])
    deployment = expected["deployment"]
    profile = dict(
        version=1, socket_dir=str(journey.socket), socket_owner_uid=uid, port=5432,
        database=case.pg, reader_role=READER, namespace=deployment["namespace"],
        deployment_incarnation=deployment["incarnation"], run=RUN, assets=[], ordinary_ancestry=anchor,
    )
    profile_path = case.cwd / "export.json"
    profile_path.touch(mode=0o600)
    directory = journey.root / f"published-{case.pg}-{task}"
    destination = directory / "catalog"
    destination.mkdir(parents=True, mode=0o700)

    def export(selection, error=None):
        profile_path.write_text(json.dumps(selection), encoding="utf-8")
        return case.cli("publish named ancestry", "catalog", "export-postgres", profile_path, destination,
                        code=0 if error is None else 2, error=error)

    before = {db: journey.snapshot(db) for db in (case.pg, *damaged)}
    trace = json.loads(case.cli("exact named ancestry", "catalog", "ordinary-upstream", "--postgres",
                                task, consumer["attempt"]))["ancestry"]
    assert trace == expected
    cut, pages = published_cut(destination, trace, json.loads(export(profile)))
    sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

    def refuse(selection, error=UNAVAILABLE):
        assert not export(selection, error)
        assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

    for pin in (
        dict(anchor, run="missing-run"),
        dict(anchor, revision="sha256:" + "0" * 64),
        dict(anchor, task="missing-task"),
        dict(anchor, attempt="missing-attempt"),
        dict(anchor, attempt=producer["attempt"]),
        dict(anchor, task="producer", attempt=producer["attempt"]),
    ):
        refuse(dict(profile, ordinary_ancestry=pin))
    for db in damaged:
        refuse(dict(profile, database=db))
        assert not journey.command(
            "damaged retained ancestry", [journey.flow, "catalog", "ordinary-upstream", "--postgres",
                                          task, consumer["attempt"]],
            env=journey.flow_env(db), code=2, error="ORDINARY_ANCESTRY_UNAVAILABLE",
        )
    assert not case.cli("crossed named ancestry", "catalog", "ordinary-upstream", "--postgres",
                        task, producer["attempt"], code=2, error="ORDINARY_ANCESTRY_UNAVAILABLE")
    refuse(dict(profile, ordinary_ancestry=expected["root"]), "INVALID_CATALOG_POSTGRES_PROFILE")
    refuse(dict(profile, invocations=[expected["root"]]))
    assert {db: journey.snapshot(db) for db in before} == before
    return directory, trace, cut, pages, f"producer (slot {slot}) → {task} ({parameter})"


def published_cut(destination, trace, result):
    head = (destination / HEAD).read_bytes()
    cut = json.loads(head)
    assert cut["native"] == result["native"] and cut["generation"] == result["generation"]
    assert cut["native"]["incarnation"] == trace["deployment"]["incarnation"]
    assert cut["native"]["workspace"] == trace["deployment"]["namespace"]
    assert cut["observation"] is None and cut["archives"] == [] and cut["indexes"]["asset"] == []
    assert (destination / "generations" / cut["generation"] / "root.json").read_bytes() == head
    index, = cut["indexes"]["run"]
    row, = member(destination, index["ref"])
    detail = member(destination, row["detail"])
    assert detail["ordinary_ancestry"] == trace and detail["lineage"] is None
    return cut, (index["ref"]["path"], row["detail"]["path"])


def placed_selection(deployment, rows, *, inactive, cancelled):
    receipts = []
    nodes = {}
    for run, revision, task, attempt, commit, outcome, policy in rows:
        assert run == RUN and commit == f"local:{attempt}"
        receipts.append([revision, task, commit, outcome, "Succeeded"])
        nodes[task] = dict(task=task, attempt=attempt, commit=commit, outcome=outcome,
                           control_only=[], placement_revision=str(policy))
    expected = {"producer": "1", "consumer": "2"} if cancelled else {
        "producer": "1", "consumer": "1", "a_left": "2",
    }
    assert {task: node["placement_revision"] for task, node in nodes.items()} == expected
    task, parameter, slot = ("consumer", "value", "right") if cancelled else ("a_left", "label", "left")
    root = dict(run=run, revision=revision, task=task)
    trace = dict(
        deployment=deployment, root=root, nodes=[nodes[task], nodes["producer"]],
        edges=[dict(consumer=task, input=parameter, upstream="producer", upstream_slot=slot)],
    )
    if inactive:
        trace["inactive_placed_named"] = True
    return trace, receipts


def placed_cut(destination, trace, result, backend, receipts):
    cut, pages = published_cut(destination, trace, result)
    index, = cut["indexes"]["run"]
    row, = member(destination, index["ref"])
    detail = member(destination, row["detail"])
    selection = [f"rustflow.{backend}-accepted-catalog/1", trace["deployment"], detail, receipts, [], []]
    encoded = json.dumps(selection, sort_keys=True, separators=(",", ":")).encode()
    assert cut["native"]["read_cut"] == hashlib.sha256(encoded).hexdigest()
    return cut, pages


def placed_edge_label(trace):
    edge, = trace["edges"]
    return f"producer (slot {edge['upstream_slot']}) → {edge['consumer']} ({edge['input']})"


def check_placed_sqlite(root, flow, python, env, *, yaml, inactive=False, cancelled=False):
    private = root / "private"
    destination = root / "catalog"
    destination.mkdir(parents=True)
    published = []

    def inspect(db):
        original = private / ("cancel.sqlite" if cancelled else "run.sqlite")
        if inactive:
            assert db != original and not original.exists()
        assert not any((private / name).exists() for name in ("tasks.py", "dag.yaml", "placement.json", "cas"))
        before = db_snapshot(db, ignore_empty_wal=True)
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
            namespace, incarnation = reader.execute("SELECT namespace, incarnation FROM deployment").fetchone()
            rows = reader.execute("""
                SELECT a.run, a.revision, a.task, t.id, a.commit_id, a.digest, t.placement_revision
                FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                ORDER BY a.revision, a.task
            """).fetchall()
        trace, receipts = placed_selection(dict(namespace=namespace, incarnation=incarnation), rows,
                                           inactive=inactive, cancelled=cancelled)
        target, producer = trace["nodes"]
        revision = trace["root"]["revision"]
        task = trace["root"]["task"]
        if not inactive:
            assert json.loads(command("configured named ancestry",
                                      [flow, "catalog", "ordinary-upstream", db, task, target["attempt"]],
                                      private, env))["ancestry"] == trace
        mode = ["--inactive-placed-named-incarnation", incarnation] if inactive else []

        def export(source, attempt, *, code=0, selected_revision=revision, selected_task=task, tail=mode):
            return command("publish configured named ancestry",
                           [flow, "catalog", "export-sqlite", source, destination, RUN,
                            "--ordinary-ancestry", selected_revision, selected_task, attempt, *tail],
                           private, env, code=code)

        cut, pages = placed_cut(destination, trace, json.loads(export(db, target["attempt"])), "sqlite", receipts)
        sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

        def refuse(source, attempt, **options):
            assert not export(source, attempt, code=2, **options)
            assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

        refuse(db, producer["attempt"])
        refuse(db, "missing-attempt")
        refuse(db, target["attempt"], selected_revision="sha256:" + "0" * 64)
        damage = [
            ("crossed-policy", "UPDATE attempt SET placement_revision=2 WHERE task='producer'"),
            ("invalid-old-policy", "UPDATE placement_policy SET snapshot=x'7b7d' WHERE revision=1"),
        ]
        if inactive:
            refuse(db, target["attempt"], tail=[])
            refuse(db, target["attempt"], tail=[mode[0], "wrong-incarnation"])
            refuse(db, target["attempt"], tail=["--inactive-linked-incarnation", incarnation])
            damage.append(("active-target", "UPDATE deployment SET active=1"))
            if not yaml:
                failed = private / "failed-case"
                check_placed(failed, flow, python, env, yaml=False, damage="missing")
                # Recovery refuses this genuine failed graph. Flip only the
                # authority bit in a disposable copy to reach the reader's
                # independent settled-history check.
                failed_copy = failed / "inactive-failure.sqlite"
                mutate_copy(failed / "run.sqlite", failed_copy, "UPDATE deployment SET active=0")
                failed_copy.chmod(0o600)
                with closing(sqlite3.connect(failed_copy.as_uri() + "?mode=ro", uri=True)) as reader:
                    failed_revision, sibling_attempt = reader.execute(
                        "SELECT revision, id FROM attempt WHERE task='consumer'"
                    ).fetchone()
                    failed_incarnation, = reader.execute("SELECT incarnation FROM deployment").fetchone()
                    assert reader.execute("SELECT succeeded FROM accepted WHERE task='a_left'").fetchone() == (0,)
                failure_before = db_snapshot(failed_copy, ignore_empty_wal=True)
                refuse(failed_copy, sibling_attempt, selected_revision=failed_revision, selected_task="consumer",
                       tail=[mode[0], failed_incarnation])
                assert db_snapshot(failed_copy, ignore_empty_wal=True) == failure_before
        else:
            damage.append(("inactive-target", "UPDATE deployment SET active=0"))
        if cancelled:
            refuse(db, target["attempt"], selected_task="a_left")
            damage.append(("pending-sibling", "UPDATE invocation SET state='ready' WHERE task='a_left'"))
        else:
            damage.append(("crossed-slot", "UPDATE accepted SET named_input=(SELECT named_input FROM accepted "
                           "WHERE task='consumer') WHERE task='a_left'"))
        for name, sql in damage:
            copy = private / f"ancestry-{name}.sqlite"
            mutate_copy(db, copy, sql)
            copy.chmod(0o600)
            copy_before = db_snapshot(copy, ignore_empty_wal=True)
            refuse(copy, target["attempt"])
            assert db_snapshot(copy, ignore_empty_wal=True) == copy_before
        assert db_snapshot(db, ignore_empty_wal=True) == before
        published.append((trace, cut, pages))

    if cancelled:
        check_placed_named_cancel(private, flow, python, env, yaml=yaml, inspect_copy=inspect)
    else:
        callback = {"inspect_copy" if inactive else "inspect_placed": inspect}
        check_placed(private, flow, python, env, yaml=yaml, damage=None, **callback)
    private.rename(root.with_name(root.name + "-offline"))
    (trace, cut, pages), = published
    browse(root, trace, cut, pages, edge_labels=(placed_edge_label(trace),))


def check_placed_postgres(root, wheel, *, inactive=False):
    journey = Journey(root, shutil.which("docker") or "docker")
    journey.install(wheel)
    published = []
    with journey.server(POSTGRES_IMAGE, expected_major=16):
        uid = provision_reader(journey, ())
        failed_copy = None
        if inactive:
            failed = NamedCase(journey, "placed_failed", fanout=True)
            check_placed_fanout(failed, yaml=False, damage="missing")
            failed_copy = "placed_failed_attached"
            journey.sql("postgres", f"CREATE DATABASE {failed_copy} TEMPLATE {failed.pg}")
            journey.sql(failed_copy, "UPDATE flow_native_v1.deployment SET active=false")
        for yaml in (False, True):
            case = NamedCase(journey, f"placed_{'yaml' if yaml else 'python'}", yaml=yaml, fanout=True)
            if inactive:
                check_placed_fanout(case, yaml=yaml, inspect_copy=lambda db:
                                   published.append(publish_placed_postgres(
                                       journey, case.cwd, db, uid, original=case.pg,
                                       failed_copy=None if yaml else failed_copy)))
            else:
                check_placed_fanout(case, yaml=yaml, inspect_placed=lambda case:
                                   published.append(publish_placed_postgres(journey, case.cwd, case.pg, uid)))
        if inactive:
            cwd = journey.root / "cancelled"
            check_placed_named_cancel(
                cwd, journey.flow, journey.flow.with_name("python"), journey.env, yaml=True, postgres=journey,
                passive=partial(check_placed_passive, journey),
                inspect_copy=lambda db: published.append(publish_placed_postgres(
                    journey, cwd, db, uid, original="named_cancel_yaml", cancelled=True)),
            )
    journey.command("PostgreSQL removed", [*journey.docker, "inspect", journey.name], code=1)
    for directory, trace, cut, pages in published:
        browse(directory, trace, cut, pages, edge_labels=(placed_edge_label(trace),))


def publish_placed_postgres(pg, cwd, database, uid, *, original=None, cancelled=False, failed_copy=None):
    inactive = original is not None
    assert not any((cwd / name).exists() for name in ("tasks.py", "placement.json", "cas"))
    if inactive:
        assert pg.sql("postgres", f"SELECT datallowconn FROM pg_database WHERE datname='{original}'").strip() == "f"
    namespace, incarnation = pg.sql(database, "SELECT namespace, incarnation FROM flow_native_v1.deployment").strip().split("|")
    rows = pg.sql(database, """
        SELECT concat_ws('|', a.run, a.revision, a.task, a.attempt, a.commit_id, a.outcome, t.placement_revision)
        FROM flow_native_v1.acceptance a JOIN flow_native_v1.attempt t ON t.id = a.attempt
        ORDER BY a.revision, a.task
    """).splitlines()
    trace, receipts = placed_selection(dict(namespace=namespace, incarnation=incarnation),
                                       [row.split("|") for row in rows], inactive=inactive, cancelled=cancelled)
    target, producer = trace["nodes"]
    if not inactive:
        raw = pg.command("configured named ancestry", [pg.flow, "catalog", "ordinary-upstream", "--postgres",
                         "a_left", target["attempt"]], cwd=cwd, env=pg.flow_env(database))
        assert json.loads(raw)["ancestry"] == trace
    damage = {
        "crossed_policy": "UPDATE flow_native_v1.attempt SET placement_revision=2 WHERE task='producer'",
        "invalid_old_policy": "UPDATE flow_native_v1.placement_policy SET snapshot=decode('7b7d','hex') WHERE revision=1",
        "crossed_active": f"UPDATE flow_native_v1.deployment SET active={'true' if inactive else 'false'}",
    }
    if cancelled:
        damage["pending_sibling"] = "UPDATE flow_native_v1.invocation SET state='ready' WHERE task='a_left'"
    copies = [f"{database}_{name}" for name in damage]
    for db, sql in zip(copies, damage.values(), strict=True):
        pg.sql("postgres", f"CREATE DATABASE {db} TEMPLATE {database}")
        pg.sql(db, sql)
    grant_reader(pg, (database, *copies), tables=None if inactive else (*TABLES, "source_capture"))
    before = {db: pg.snapshot(db) for db in (database, *copies)}
    anchor = dict(trace["root"], attempt=target["attempt"])
    if inactive:
        anchor["inactive_placed_named"] = True
    profile = dict(
        version=1, socket_dir=str(pg.socket), socket_owner_uid=uid, port=5432, database=database,
        reader_role=READER, namespace=namespace, deployment_incarnation=incarnation, run=RUN,
        assets=[], ordinary_ancestry=anchor,
    )
    profile_path = cwd / "placed-export.json"
    profile_path.touch(mode=0o600)
    directory = pg.root / f"published-{database}"
    destination = directory / "catalog"
    destination.mkdir(parents=True, mode=0o700)

    def export(selection, error=None):
        profile_path.write_text(json.dumps(selection), encoding="utf-8")
        return pg.command("publish configured named ancestry", [pg.flow, "catalog", "export-postgres",
                          profile_path, destination], cwd=cwd, code=2 if error else 0, error=error)

    cut, pages = placed_cut(destination, trace, json.loads(export(profile)), "postgres", receipts)
    sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

    def refuse(selection, error=UNAVAILABLE):
        assert not export(selection, error)
        assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

    for pin in (dict(anchor, attempt=producer["attempt"]), dict(anchor, attempt="missing-attempt"),
                dict(anchor, revision="sha256:" + "0" * 64)):
        refuse(dict(profile, ordinary_ancestry=pin))
    for db in copies:
        refuse(dict(profile, database=db))
    if cancelled:
        refuse(dict(profile, ordinary_ancestry=dict(anchor, task="a_left")))
    if inactive:
        active = {key: value for key, value in anchor.items() if key != "inactive_placed_named"}
        refuse(dict(profile, ordinary_ancestry=active))
        refuse(dict(profile, ordinary_ancestry=dict(active, inactive_linked=True)))
        refuse(dict(profile, ordinary_ancestry=dict(anchor, inactive_linked=True)))
        refuse(dict(profile, ordinary_ancestry=dict(anchor, receipt_origin_incarnation="unrelated-origin")))
        refuse(dict(profile, deployment_incarnation="wrong-incarnation"))
        if failed_copy:
            grant_reader(pg, (failed_copy,), tables=None)
            failed_before = pg.snapshot(failed_copy)
            failed_incarnation = pg.sql(failed_copy, "SELECT incarnation FROM flow_native_v1.deployment").strip()
            failed_revision, sibling_attempt = pg.sql(failed_copy, """
                SELECT revision || '|' || attempt FROM flow_native_v1.acceptance WHERE task='consumer'
            """).strip().split("|")
            assert pg.sql(failed_copy, """
                SELECT succeeded FROM flow_native_v1.acceptance WHERE task='a_left'
            """).strip() == "f"
            refuse(dict(profile, database=failed_copy, deployment_incarnation=failed_incarnation,
                        ordinary_ancestry=dict(anchor, revision=failed_revision, task="consumer", attempt=sibling_attempt)))
            assert pg.snapshot(failed_copy) == failed_before
    pg.sql(database, f"GRANT UPDATE ON flow_native_v1.placement_policy TO {READER}")
    try:
        refuse(profile, "CATALOG_SOURCE_FAILED")
    finally:
        pg.sql(database, f"REVOKE UPDATE ON flow_native_v1.placement_policy FROM {READER}")
    assert {db: pg.snapshot(db) for db in before} == before
    return directory, trace, cut, pages


def linked_cut(destination, trace, result, backend):
    cut, pages = published_cut(destination, trace, result)
    index, = cut["indexes"]["run"]
    row, = member(destination, index["ref"])
    detail = member(destination, row["detail"])
    node, = trace["nodes"]
    anchor = trace["root"]
    assert detail["attempts"] == [{"id": node["attempt"], "status": "accepted success (task a_left)"}]
    receipts = [[anchor["revision"], anchor["task"], node["commit"], node["outcome"], "Succeeded"]]
    selection = [f"rustflow.{backend}-accepted-catalog/1", trace["deployment"], detail, receipts, [], []]
    encoded = json.dumps(selection, sort_keys=True, separators=(",", ":")).encode()
    assert cut["native"]["read_cut"] == hashlib.sha256(encoded).hexdigest()
    return cut, pages


def check_linked(root, flow, python, env, *, yaml, inactive):
    private = root / "private"
    destination = root / "catalog"
    destination.mkdir(parents=True)
    published = []

    def inspect_linked(target, trace, producer, failure):
        def retained(completion):
            fence = completion["fence"]
            return {key: fence[key] for key in ("invocation", "deployment", "attempt", "epoch")} | {
                key: completion[key] for key in ("commit", "outcome")
            }

        assert producer["status"] == "Succeeded" and failure["status"] == "Failed"
        parent = trace["parent"]
        assert parent["nodes"] == [retained(producer)] and parent["original_failure"] == retained(failure)
        assert parent["deployment"] == producer["fence"]["deployment"] == failure["fence"]["deployment"]
        assert parent["revision"] == producer["fence"]["invocation"]["revision"]
        assert parent["deployment"]["incarnation"] != trace["deployment"]["incarnation"]
        anchor = trace["root"]
        assert parent["revision"] != anchor["revision"]
        node, = trace["nodes"]
        pins = [RUN, "--ordinary-ancestry", anchor["revision"], anchor["task"], node["attempt"]]
        mode = ()
        if inactive:
            assert all(not (private / name).exists() for name in ("run.sqlite", "linked.sqlite", "cas"))
            mode = ("--inactive-linked-incarnation", trace["deployment"]["incarnation"])
            trace = dict(trace, inactive_linked=True)
        before = db_snapshot(target, ignore_empty_wal=True)

        def export(db, selection, *, code=0):
            return command("publish selected linked ancestry",
                           [flow, "catalog", "export-sqlite", db, destination, *selection],
                           private, env, code=code)

        cut, pages = linked_cut(destination, trace, json.loads(export(target, [*pins, *mode])), "sqlite")
        sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

        def refuse(db, selection, selected_mode=mode):
            assert not export(db, [*selection, *selected_mode], code=2)
            assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed
            assert json.loads((destination / HEAD).read_bytes())["native"] == cut["native"]

        for receipt in (producer, failure):
            refuse(target, [*pins[:-1], receipt["fence"]["attempt"]])
        refuse(target, [*pins[:2], parent["revision"], *pins[3:]])
        refuse(target, [*pins[:-2], "producer", pins[-1]])
        refuse(target, [*pins[:-1], "missing-attempt"])
        for name, sql, trigger in (
            ("missing-link", "DELETE FROM preview_rerun_link", "preview_linked_object_no_delete"),
            ("crossed-slot", """UPDATE preview_rerun_link SET plan = CAST(
                replace(CAST(plan AS TEXT), '"slot":"left"', '"slot":"right"') AS BLOB)""",
             "preview_linked_object_no_update"),
            ("missing-failure", """UPDATE preview_rerun_link SET plan = CAST(
                json_remove(CAST(plan AS TEXT), '$.named_input.failed_consumer') AS BLOB)""",
             "preview_linked_object_no_update"),
        ):
            damaged = private / f"{name}.sqlite"
            mutate_copy(target, damaged, sql, trigger=trigger)
            damaged.chmod(0o600)
            if name != "missing-link":
                # Keep the manifest marker coherent so refusal reaches the proof.
                with closing(sqlite3.connect(damaged)) as db, db:
                    plan, = db.execute("SELECT plan FROM preview_rerun_link").fetchone()
                    marker = "sha256:" + hashlib.sha256(plan).hexdigest()
                    db.execute("UPDATE deployment SET preview_rerun_digest = ?", (marker,))
            refuse(damaged, pins)
        if inactive:
            refuse(target, pins, ())
            refuse(target, pins, (mode[0], parent["deployment"]["incarnation"]))
            refuse(target, [*pins, "--invocations", f"{anchor['revision']}/{anchor['task']}"])
            for name, sql in (
                ("damaged-bundle", "UPDATE accepted SET bundle = x'00'"),
                ("unexpected-history", "INSERT INTO deployment_history VALUES (2, 'extra-origin', 0)"),
                ("active-target", "UPDATE deployment SET active = 1"),
            ):
                damaged = private / f"catalog-{name}.sqlite"
                mutate_copy(target, damaged, sql)
                damaged.chmod(0o600)
                refuse(damaged, pins)
            target.chmod(0o620)
            try:
                refuse(target, pins)
            finally:
                target.chmod(0o600)
        assert db_snapshot(target, ignore_empty_wal=True) == before
        published.append((trace, cut, pages))

    check_fanout_recovery(private, flow, python, env, yaml=yaml, mode="missing",
                          inspect_linked=inspect_linked, inactive_linked=inactive)
    private.rename(root.with_name(root.name + "-offline"))
    (trace, cut, pages), = published
    browse(root, trace, cut, pages, edge_labels=("producer (slot left) → a_left (label)",))


def check_linked_postgres(root, wheel, *, inactive=False):
    journey = Journey(root, shutil.which("docker") or "docker")
    journey.install(wheel)
    published = []
    with journey.server(POSTGRES_IMAGE, expected_major=16):
        uid = provision_reader(journey, ())
        for yaml in (False, True):
            case = NamedCase(journey, "linked_yaml" if yaml else "linked_python", yaml=yaml, fanout=True)

            def inspect_linked(case, target, ancestry, rows):
                published.append(publish_linked_postgres(case, target, ancestry, rows, uid, inactive=inactive))

            check_fanout(case, yaml=yaml, bad_slot="left", inspect_linked=inspect_linked,
                         inactive_linked=inactive)
    journey.command("PostgreSQL removed", [*journey.docker, "inspect", journey.name], code=1)
    for directory, trace, cut, pages in published:
        browse(directory, trace, cut, pages, edge_labels=("producer (slot left) → a_left (label)",))


def publish_linked_postgres(case, target, trace, rows, uid, *, inactive):
    pg = case.journey
    assert not case.cas.exists()
    assert pg.sql("postgres", f"SELECT datallowconn FROM pg_database WHERE datname = '{case.pg}'").strip() == "f"
    if inactive:
        original = f"{case.pg}_linked"
        assert pg.sql("postgres", f"SELECT datallowconn FROM pg_database WHERE datname = '{original}'").strip() == "f"
        trace = dict(trace, inactive_linked=True)
    namespace, incarnation = pg.sql(
        target, "SELECT namespace, incarnation FROM flow_native_v1.deployment WHERE singleton",
    ).strip().split("|")
    deployment = dict(namespace=namespace, incarnation=incarnation)

    def retained(row, succeeded):
        task, commit, success, _, _, _, run, revision, attempt, epoch, _, origin, outcome = row
        assert success == succeeded and epoch == "1"
        return dict(invocation=dict(run=run, revision=revision, task=task),
                    deployment=dict(namespace=namespace, incarnation=origin),
                    attempt=attempt, epoch=1, commit=commit, outcome=outcome)

    target_row, = case.receipts(target)
    fresh = retained(target_row.split("|"), "1")
    producer, failure = retained(rows["producer"], "1"), retained(rows["a_left"], "0")
    assert fresh["deployment"] == deployment and trace["deployment"] == deployment
    assert trace["root"] == fresh["invocation"]
    assert trace["nodes"] == [{
        **{k: fresh[k] for k in ("deployment", "attempt", "commit", "outcome")},
        "task": "a_left", "control_only": [],
    }]
    assert trace["parent"] == dict(deployment=producer["deployment"],
                                  revision=producer["invocation"]["revision"], nodes=[producer],
                                  original_failure=failure)

    link = "flow_native_v1.preview_rerun_link"
    damage = {
        "crossed": f"""UPDATE {link} SET plan = convert_to(
            replace(convert_from(plan, 'UTF8'), '"slot":"left"', '"slot":"right"'), 'UTF8')""",
        "missing": f"DELETE FROM {link}",
        "inactive": "UPDATE flow_native_v1.deployment SET active = false",
    }
    if inactive:
        damage.pop("inactive")
        damage.update(
            activated="UPDATE flow_native_v1.deployment SET active = true",
            bad_bundle="UPDATE flow_native_v1.acceptance SET bundle = decode('00', 'hex')",
            extra_origin="INSERT INTO flow_native_v1.deployment_incarnation VALUES ('extra-origin')",
        )
    copies = [f"{target}_{name}" for name in damage]
    for db, sql in zip(copies, damage.values(), strict=True):
        pg.sql("postgres", f"CREATE DATABASE {db} TEMPLATE {target}")
        pg.sql(db, sql)
    tables = None if inactive else (*TABLES, "preview_rerun_link", "deployment_incarnation")
    grant_reader(pg, (target, *copies), tables=tables)
    anchor = dict(fresh["invocation"], attempt=fresh["attempt"])
    if inactive:
        anchor["inactive_linked"] = True
    profile = dict(
        version=1, socket_dir=str(pg.socket), socket_owner_uid=uid, port=5432, database=target,
        reader_role=READER, namespace=namespace, deployment_incarnation=incarnation, run=RUN,
        assets=[], ordinary_ancestry=anchor,
    )
    path = case.cwd / "linked-export.json"
    path.touch(mode=0o600)
    directory = pg.root / f"published-{target}"
    destination = directory / "catalog"
    destination.mkdir(parents=True, mode=0o700)

    def export(selection, error=None):
        path.write_text(json.dumps(selection), encoding="utf-8")
        # The exporter receives only the reader profile, with no execution DSN.
        return pg.command("publish linked PostgreSQL ancestry",
                          [pg.flow, "catalog", "export-postgres", path, destination],
                          cwd=case.cwd, code=2 if error else 0, error=error)

    cut, pages = linked_cut(destination, trace, json.loads(export(profile)), "postgres")
    sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

    def refuse(selection, error=UNAVAILABLE):
        assert not export(selection, error)
        assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

    for pin in (dict(anchor, attempt=producer["attempt"]), dict(anchor, attempt=failure["attempt"]),
                dict(anchor, attempt="missing-attempt"), dict(anchor, revision=producer["invocation"]["revision"]),
                dict(anchor, task="producer"), dict(anchor, receipt_origin_incarnation=producer["deployment"]["incarnation"])):
        refuse(dict(profile, ordinary_ancestry=pin))
    refuse(dict(profile, deployment_incarnation=producer["deployment"]["incarnation"]))
    for db in copies:
        refuse(dict(profile, database=db))
    if inactive:
        active_anchor = {key: value for key, value in anchor.items() if key != "inactive_linked"}
        refuse(dict(profile, ordinary_ancestry=active_anchor))
        refuse(dict(profile, ordinary_ancestry=dict(
            active_anchor, receipt_origin_incarnation=producer["deployment"]["incarnation"])))
        refuse(dict(profile, invocations=[trace["root"]]))
    else:
        refuse(dict(profile, database=copies[-1], ordinary_ancestry=dict(
            anchor, receipt_origin_incarnation=producer["deployment"]["incarnation"])))
    pg.sql(target, f"GRANT UPDATE ON {link} TO {READER}")
    try:
        refuse(profile, "CATALOG_SOURCE_FAILED")
    finally:
        pg.sql(target, f"REVOKE UPDATE ON {link} FROM {READER}")
    pg.sql(target, f"REVOKE SELECT ON {link} FROM {READER}")
    refuse(profile)
    return directory, trace, cut, pages


def check_passive_postgres(root, wheel):
    journey = Journey(root, shutil.which("docker") or "docker")
    journey.install(wheel)
    published = []
    with journey.server(POSTGRES_IMAGE, expected_major=16):
        targets = []
        for name, fanout in (("python_pair", False), ("yaml_fanout", True)):
            case = NamedCase(journey, name, yaml=fanout, fanout=fanout)
            report = case.report("run", *case.execution, "--workers", "2")
            consumers = [("consumer", "value", "right")]
            assert report["tasks"]["consumer"]["value"] == 42
            if fanout:
                consumers.append(("a_left", "label", "left"))
                assert report["tasks"]["a_left"]["value"] == 17
            traces = [postgres_receipts(case, *args) for args in consumers]
            origin = traces[0]["deployment"]["incarnation"]
            target = f"{case.pg}_copy"
            recover(case, "deactivate", case.pg, origin)
            journey.sql("postgres", f"CREATE DATABASE {target}")
            copy_postgres(journey, case.pg, target)
            journey.sql("postgres", f"ALTER DATABASE {case.pg} ALLOW_CONNECTIONS false")
            if not fanout:
                journey.sql("postgres", f"CREATE DATABASE unstaged_pair TEMPLATE {target}")
            staged = recover(case, "copy", target, origin, cas=True)
            copy = staged["incarnation"]
            assert not staged["active"] and staged["source_incarnation"] == origin and copy != origin
            assert recover(case, "validate", target, copy, cas=True)["incarnation"] == copy
            # A settled stock named copy can be deliberately activated
            # (ordinary_restore_activation.py); this one stays passive for the
            # export below. A stale pin never activates it.
            recover(case, "activate", target, "stale", cas=True, code=2)
            assert recover(case, "status", target)["active"] is False
            case.source.unlink()
            case.manifest.unlink()
            case.cas.rename(case.cwd / "offline-cas")
            for trace in traces:
                trace["receipt_origin"] = trace["deployment"]
                trace["deployment"] = dict(trace["receipt_origin"], incarnation=copy)
            targets.append((case, target, traces))

        pair = targets[0][1]
        damaged = damage_named_databases(journey, pair)
        for db, sql in {
            "named_ambiguous_origin": "INSERT INTO flow_native_v1.deployment_incarnation VALUES ('extra-origin')",
            "named_active_copy": "UPDATE flow_native_v1.deployment SET active = true",
        }.items():
            journey.sql("postgres", f"CREATE DATABASE {db} TEMPLATE {pair}")
            journey.sql(db, sql)
            damaged += (db,)
        uid = provision_reader(journey, (*(target for _, target, _ in targets), *damaged, "unstaged_pair"),
                               tables=None)
        for case, target, traces in targets:
            tested_databases = (target, *damaged, "unstaged_pair") if target == pair else (target,)
            before = {db: journey.snapshot(db) for db in tested_databases}
            for trace in traces:
                published.append(publish_passive(case, target, uid, tested_databases[1:], trace))
            assert {db: journey.snapshot(db) for db in before} == before
            check_effects(case.cwd, dict.fromkeys(
                ("producer", *(trace["root"]["task"] for trace in traces)), 1))
    journey.command("PostgreSQL removed", [*journey.docker, "inspect", journey.name], code=1)
    for directory, trace, cut, pages, label in published:
        browse(directory, trace, cut, pages, edge_labels=(label,))


def publish_passive(case, target, uid, damaged, trace):
    journey = case.journey
    copy, origin = trace["deployment"], trace["receipt_origin"]
    consumer, producer = trace["nodes"]
    task, attempt = consumer["task"], consumer["attempt"]
    anchor = dict(trace["root"], attempt=attempt, receipt_origin_incarnation=origin["incarnation"])
    profile = dict(
        version=1, socket_dir=str(journey.socket), socket_owner_uid=uid, port=5432,
        database=target, reader_role=READER, namespace=copy["namespace"],
        deployment_incarnation=copy["incarnation"], run=RUN, assets=[], ordinary_ancestry=anchor,
    )
    profile_path = case.cwd / "passive-export.json"
    profile_path.touch(mode=0o600)
    directory = journey.root / f"published-{target}-{task}"
    destination = directory / "catalog"
    destination.mkdir(parents=True, mode=0o700)

    def read(operation, selection, *, error=None, selected_attempt=attempt):
        profile_path.write_text(json.dumps(selection), encoding="utf-8")
        args = ([profile_path, destination] if operation == "export-postgres"
                else ["--postgres-profile", profile_path, task, selected_attempt])
        # Do not provide the execution connection string to either operation.
        return journey.command(operation, [journey.flow, "catalog", operation, *args],
                               cwd=case.cwd, code=0 if error is None else 2, error=error)

    assert json.loads(read("ordinary-upstream", profile))["ancestry"] == trace
    cut, pages = published_cut(destination, trace, json.loads(read("export-postgres", profile)))
    sealed = {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()}

    def refuse(selection, error=UNAVAILABLE, *, selected_attempt=attempt):
        for operation in ("ordinary-upstream", "export-postgres"):
            assert not read(operation, selection, error=error, selected_attempt=selected_attempt)
        assert {p: p.read_bytes() for p in destination.rglob("*") if p.is_file()} == sealed

    active_anchor = {key: value for key, value in anchor.items() if key != "receipt_origin_incarnation"}
    refuse(dict(profile, ordinary_ancestry=active_anchor))
    refuse(dict(profile, ordinary_ancestry=dict(anchor, receipt_origin_incarnation=None)),
           "INVALID_CATALOG_POSTGRES_PROFILE")
    for value in (copy["incarnation"], "missing-origin"):
        refuse(dict(profile, ordinary_ancestry=dict(anchor, receipt_origin_incarnation=value)))
    refuse(dict(profile, deployment_incarnation=origin["incarnation"]))
    refuse(dict(profile, deployment_incarnation="missing-copy"))
    refuse(dict(profile, ordinary_ancestry=dict(anchor, attempt=producer["attempt"])),
           selected_attempt=producer["attempt"])
    refuse(dict(profile, ordinary_ancestry=dict(anchor, revision="sha256:" + "0" * 64)))
    refuse(dict(profile, invocations=[trace["root"]]))
    for db in damaged:
        refuse(dict(profile, database=db))
    if damaged:
        refuse(dict(profile, database="unstaged_pair", deployment_incarnation=origin["incarnation"],
                    ordinary_ancestry=dict(anchor, receipt_origin_incarnation=copy["incarnation"])))
        journey.sql(target, f"GRANT UPDATE ON flow_native_v1.invocation TO {READER}")
        try:
            refuse(profile, "CATALOG_SOURCE_FAILED")
        finally:
            journey.sql(target, f"REVOKE UPDATE ON flow_native_v1.invocation FROM {READER}")
    edge, = trace["edges"]
    return directory, trace, cut, pages, f"producer (slot {edge['upstream_slot']}) → {task} ({edge['input']})"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--passive-copy", action="store_true")
    mode.add_argument("--linked", action="store_true")
    mode.add_argument("--inactive-linked", action="store_true")
    mode.add_argument("--placed", action="store_true")
    mode.add_argument("--inactive-placed", action="store_true")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    if args.passive_copy and not args.postgres:
        parser.error("--passive-copy requires --postgres")
    linked = args.linked or args.inactive_linked
    placed = args.placed or args.inactive_placed
    retained = " from verified inactive metadata" if args.inactive_linked else ""
    if args.postgres:
        with tempfile.TemporaryDirectory(prefix="rf-pg-named-ancestry-") as scratch:
            directory = Path(scratch).resolve()
            if placed:
                check_placed_postgres(directory, wheel, inactive=args.inactive_placed)
            elif linked:
                check_linked_postgres(directory, wheel, inactive=args.inactive_linked)
            else:
                check_pg = check_passive_postgres if args.passive_copy else check_postgres
                check_pg(directory, wheel)
        if placed:
            scope = "inactive" if args.inactive_placed else "active"
            print(f"PostgreSQL Python/YAML {scope} configured named replacement: exact stopped GET-only ancestry passed")
        elif linked:
            print(f"PostgreSQL Python/YAML selected named rerun: exact stopped GET-only ancestry{retained} passed")
        else:
            mode = " from a fresh inactive copy" if args.passive_copy else ""
            print(f"PostgreSQL Python/YAML named JSON pair and fanout: exact stopped GET-only ancestry{mode} passed")
        return
    with tempfile.TemporaryDirectory(prefix="rf-stopped-named-ancestry-") as scratch:
        root = Path(scratch).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        if placed:
            for yaml in (False, True):
                check_placed_sqlite(root / f"placed-{yaml=}", flow, python, env, yaml=yaml, inactive=args.inactive_placed)
            if args.inactive_placed:
                check_placed_sqlite(root / "cancelled", flow, python, env, yaml=True, inactive=True, cancelled=True)
            scope = "inactive" if args.inactive_placed else "active"
            print(f"SQLite Python/YAML {scope} configured named replacement: exact stopped GET-only ancestry passed")
            return
        if linked:
            for yaml in (False, True):
                check_linked(root / f"linked-{yaml=}", flow, python, env, yaml=yaml,
                             inactive=args.inactive_linked)
            print(f"SQLite Python/YAML selected named rerun: exact stopped GET-only ancestry{retained} passed")
            return
        for mixed in (False, True):
            for yaml in (False, True):
                for fanout in (False, True):
                    check(root / f"{mixed=}-{yaml=}-{fanout=}", flow, env,
                          yaml=yaml, fanout=fanout, mixed=mixed)
    print("SQLite Python/YAML named pair and fanout, JSON and mixed codecs: exact stopped GET-only ancestry passed")


if __name__ == "__main__":
    main()
