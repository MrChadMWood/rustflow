"""Publish exact named-output ancestry and browse it over static GETs."""

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

from ordinary_ancestry_browser_test import HEAD, READER, TABLES, UNAVAILABLE, browse, member, provision_reader

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "installed"))
from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_fanout import fanout_sources
from ordinary_named_outputs import authoring_sources, native
from ordinary_placed_json_recovery import mutate_copy
from ordinary_postgres_named_json import NamedCase, check_exact_resume, check_fanout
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


def damage_named_databases(case):
    journey = case.journey
    marker = "flow_native_v1.local_preview_v1"
    changes = {
        "named_missing": f"UPDATE {marker} SET ordinary_input_bindings = NULL, ordinary_inputs_sealed = false",
        "named_crossed": f"""UPDATE {marker} SET ordinary_input_bindings = convert_to(
            replace(convert_from(ordinary_input_bindings, 'UTF8'), '"slot":"right"', '"slot":"left"'),
            'UTF8')""",
    }
    for db, change in changes.items():
        journey.sql("postgres", f"CREATE DATABASE {db} TEMPLATE {case.pg}")
        journey.sql(db, f"""
            ALTER TABLE {marker} DISABLE TRIGGER ordinary_inputs_immutable;
            {change};
            ALTER TABLE {marker} ENABLE TRIGGER ordinary_inputs_immutable
        """)
    missing_receipt = "named_no_outbox"
    journey.sql("postgres", f"CREATE DATABASE {missing_receipt} TEMPLATE {case.pg}")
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
        damaged = damage_named_databases(pairs[0])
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
    result = json.loads(export(profile))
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
    return (directory, trace, cut, (index["ref"]["path"], row["detail"]["path"]),
            f"producer (slot {slot}) → {task} ({parameter})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    if args.postgres:
        with tempfile.TemporaryDirectory(prefix="rf-pg-named-ancestry-") as scratch:
            check_postgres(Path(scratch).resolve(), wheel)
        print("PostgreSQL Python/YAML named JSON pair and fanout: exact stopped GET-only ancestry passed")
        return
    with tempfile.TemporaryDirectory(prefix="rf-stopped-named-ancestry-") as scratch:
        root = Path(scratch).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, _ = install(root, wheel, env)
        for mixed in (False, True):
            for yaml in (False, True):
                for fanout in (False, True):
                    check(root / f"{mixed=}-{yaml=}-{fanout=}", flow, env,
                          yaml=yaml, fanout=fanout, mixed=mixed)
    print("SQLite Python/YAML named pair and fanout, JSON and mixed codecs: exact stopped GET-only ancestry passed")


if __name__ == "__main__":
    main()
