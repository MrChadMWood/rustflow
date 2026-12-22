"""Verify installed multi-task repair and exact restart on SQLite or socket-only PG16.

A plain plan with an artifact root runs on the execution engine. A repair is
a linked rerun of the edited source (`flow rerun EDITED --parent RUN --from
B --from C`) in the parent's deployment: the selected tasks and every
dependant of a changed task re-execute, every unchanged task whose parent
outcome is an intact success is bound by receipt (here A, D and the
producer whose value is a stored object), and the linked run continues with
`flow resume EDITED --run-id RUN` after its runner is lost. The engine
detects which task bodies changed, so there is no separate repair-task list.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, command, require
from ordinary_cancel import check_ack
from ordinary_postgres_artifact import check_effects
from ordinary_repair import replace_once
from ordinary_resume import lose_runner
from ordinary_rerun import EngineStore, check_decision, check_linked_facts, install
from postgres_preview import Journey

PARENT = "parent"
# Above the engine's inline limit: the producer's value is a store object.
PAYLOAD = bytes(range(256)) * 80
NEW_B = b"""\
    if a is not False:
        raise AssertionError("B did not receive exact retained False")
    return 41
"""
NEW_C = """\
    if type(b) is not int or b != 41:
        raise AssertionError("C did not receive repaired B's outcome")
    if type(data) is not bytes or data != bytes(range(256)) * 80:
        raise AssertionError("Réparation did not receive exact retained bytes")
    return b + len(data)
""".encode("utf-8")
SDK = """\
import json
import sys

from flow_sdk import local

source, backend, destination, cas = sys.argv[1:]
options = {"postgres": True} if backend == "--postgres" else {"db": backend}
if destination == "--dry-run":
    options["dry_run"] = True
else:
    options["run_id"] = destination
print(json.dumps(local.rerun(
    source, tasks=(name for name in ("C", "B")), parent="parent", artifact_root=cas, **options,
)))
"""


def check_journey(root, flow, python, env, pg=None):
    cwd, operator = root / "work", root / "operator"
    cwd.mkdir()
    operator.mkdir()
    store = EngineStore(cwd, env, postgres=pg, name="multi_repair", path=cwd / "repair.sqlite")

    def invoke(label, argv, *, code=0, at=cwd, error=None):
        return store.invoke(label, argv, code=code, error=error, cwd=at)

    def inspect(run):
        return json.loads(invoke(
            "inspect retained history",
            [flow, "inspect", *store.storage, "--run-id", run], at=operator,
        ))

    source, edit = cwd / "original.py", cwd / "edited.py"
    imports, cas, input_bytes = (
        cwd / name for name in ("source-imports", "cas", "producer-input")
    )
    original = (FIXTURES / "multi_repair.py").read_bytes()
    edited = replace_once(
        original, b'    raise ValueError("original B deliberately fails")\n', NEW_B
    )
    edited = replace_once(edited, b"    return -1\n", NEW_C)
    source.write_bytes(original)
    edit.write_bytes(edited)
    cas.mkdir(mode=0o700)
    input_bytes.write_bytes(PAYLOAD)
    artifact = ["--artifact-root", cas]
    (cwd / "release").touch()  # B_hold returns at once unless a case holds it.

    parent_report = json.loads(invoke(
        "run original branching DAG",
        [flow, "run", source, *store.storage, *artifact, "--run-id", PARENT], code=1,
    ))
    check_report(json.dumps(parent_report), {
        "A": ("succeeded", False),
        "B": ("failed", NO_VALUE),
        "B_hold": ("blocked", NO_VALUE),
        "C": ("blocked", NO_VALUE),
        "D": ("succeeded", False),
        "producer": ("succeeded", NO_VALUE),
    })
    output = parent_report["tasks"]["producer"]["outputs"]["return"]
    digest = output["digest"].removeprefix("sha256:")
    blob = cas / "sha256" / digest[:2] / digest[2:]
    stored = blob.read_bytes()
    require(output["representation"] == "external"
            and hashlib.sha256(stored).hexdigest() == digest, "wrong parent store object")
    require(inspect(PARENT) == parent_report, "reopened parent lost its original report")
    identity, revision, receipts, _ = store.facts(PARENT)
    require(receipts.keys() == {"A", "D", "producer"}, "wrong parent accepted receipts")
    parent_before = store.snapshot()
    imports_before = imports.read_bytes()
    require(imports_before, "import probe missed execution")
    effects = dict.fromkeys(("A", "B", "D", "producer"), 1)
    check_effects(cwd, effects)
    (cwd / "different-scalar").touch()
    input_bytes.write_bytes(PAYLOAD[::-1])  # Exact reuse, not recomputation of either producer.

    def rerun(path, *seeds, flags=()):
        return [flow, "rerun", path, *store.storage, "--parent", PARENT,
                *(part for seed in seeds for part in ("--from", seed)), *flags, *artifact]

    select = rerun(edit, "B", "C")
    sdk = [python, "-I", "-c", SDK, edit, "--postgres" if pg else str(store.db)]

    def no_effects(label):
        require(imports.read_bytes() == imports_before, f"{label}: imported source")
        check_effects(cwd, effects)

    def unchanged(label):
        require(store.snapshot() == parent_before, f"{label}: wrote to the deployment")
        no_effects(label)

    # The older target-database form names the linked command and writes nothing.
    origin = ["--postgres"] if pg else ["--from-db", store.db]
    old_form = [flow, "rerun", source, *origin, *artifact, "--repair-task", "B",
                "--repair-task", "C", "--repair-source", edit, "--task", "B", "--task", "C"]
    if not pg:
        invoke("older repair form", [*old_form, "--db", cwd / "target.sqlite"], code=2,
               error=f"--parent {PARENT} --from B --from C")
        require(not list(cwd.glob("target.sqlite*")), "older form created a target")
        unchanged("older repair form")

    # B changed and is selected; B_hold depends on it; A, D and the producer
    # are unchanged intact successes and are bound by receipt.
    bound = {task: ("bind", "reused") for task in ("A", "D", "producer")}
    actions = {**bound, "B": ("run", "selected"), "C": ("run", "selected"),
               "B_hold": ("run", "depends_on_changed")}
    dry = check_decision(json.loads(invoke("CLI preview", [*select, "--dry-run"])),
                         revision, receipts, actions)
    require(
        json.loads(invoke("SDK preview", [*sdk, "--dry-run", cas]))["decision"] == dry,
        "SDK and CLI disagree",
    )
    # C needs no explicit selection: it depends on the changed B.
    closure = check_decision(
        json.loads(invoke("closure preview", [*rerun(edit, "B", flags=["--downstream"]),
                                              "--dry-run"])),
        revision, receipts, {**actions, "B_hold": ("run", "downstream"), "C": ("run", "downstream")},
    )
    require(closure["counts"] == dry["counts"], "the closure chose other tasks")
    # A changed omitted producer body is re-executed, never bound to the
    # receipt of the code it no longer has.
    edit.write_bytes(replace_once(
        edited, b'return Path("producer-input").read_bytes()', b'return b"changed"'))
    check_decision(json.loads(invoke("changed omitted producer", [*select, "--dry-run"])),
                   revision, receipts, {**actions, "producer": ("run", "changed")})
    edit.write_bytes(edited)
    unchanged("preview")

    b_ok, c_ok = ("succeeded", 41), ("succeeded", 41 + len(PAYLOAD))
    complete = json.loads(invoke("SDK repair", [*sdk, "target", cas]))
    require(complete["decision"] == dry, "the repair took another decision than its preview")
    check_report(json.dumps(complete["report"]), {
        "A": ("succeeded", False), "B": b_ok, "B_hold": ("succeeded", None), "C": c_ok,
        "D": ("succeeded", False), "producer": ("succeeded", NO_VALUE),
    })
    effects.update(B=2, B_hold=1, late_return=1, C=1)
    check_effects(cwd, effects)
    require(inspect("target") == complete["report"], "reopened target differs from repair report")
    target_revision, _ = check_linked_facts(store, "target", identity, revision, receipts,
                                            ["B", "B_hold", "C"], ["A", "D", "producer"])
    require(target_revision != revision, "the edited source kept the parent's revision")
    require(store.facts(PARENT)[2] == receipts, "the repair changed the parent")

    def hold():
        ack = invoke(
            "fence live body",
            [flow, "cancel", "B_hold", *store.storage, "--run-id", "interrupted"], at=operator,
        )
        check_ack(ack, "B_hold", "held")
        require(not (cwd / "late_return.effect").exists(), "body passed closed gate")

    # After B commits, the one-slot runner dispatches B_hold before C. The
    # barrier counts this launch's B_hold markers only.
    (cwd / "release").unlink()
    for marker in ("B_hold", "late_return"):
        (cwd / f"{marker}.effect").unlink()
    lose_runner([*select, "--slots", "1", "--run-id", "interrupted"],
                cwd, store.env, flow, hold, held_task="B_hold")
    effects.update(B=3, B_hold=1, late_return=1)
    check_effects(cwd, effects)
    before = inspect("interrupted")
    held = {"B": b_ok, "B_hold": ("held", NO_VALUE)}
    check_report(json.dumps(before), {
        **held, "C": ("pending", NO_VALUE), "A": ("succeeded", False),
        "D": ("succeeded", False), "producer": ("succeeded", NO_VALUE),
    })
    _, accepted_before = check_linked_facts(store, "interrupted", identity, revision, receipts,
                                            ["B"], ["A", "D", "producer"])
    interrupted_before = store.snapshot()
    imports_before = imports.read_bytes()

    resume = [flow, "resume", edit, *store.storage, *artifact, "--run-id", "interrupted"]

    def refuse_resume(label, argv, error):
        require(not invoke(label, argv, code=2, error=error), f"{label}: returned a report")
        require(store.snapshot() == interrupted_before, f"{label}: wrote target state")
        no_effects(label)

    # The linked run's plan is the edited source: the original source, or
    # any other repair, is a different plan.
    refuse_resume("original source",
                  [flow, "resume", source, *store.storage, *artifact, "--run-id", "interrupted"],
                  "ENGINE_RESUME_MISMATCH")
    edit.write_bytes(edited + b"\n# unchanged declarations, different bytes\n")
    refuse_resume("changed repair bytes", resume, "ENGINE_RESUME_MISMATCH")
    edit.write_bytes(
        replace_once(edited, b"return b + len(data)", b"return b + len(data) + 1")
    )
    refuse_resume("different valid B/C repair", resume, "ENGINE_RESUME_MISMATCH")
    edit.write_bytes(edited)
    if not pg:
        refuse_resume("older linked resume form",
                      [flow, "resume-linked", source, *store.storage, *artifact,
                       "--repair-source", edit], "ENGINE_RESUME_FORM")
    # The original source is not needed to continue the linked run.
    source.rename(cwd / "offline-original.py")
    resumed = json.loads(invoke("resume exact repair", resume, code=1))
    (cwd / "offline-original.py").rename(source)
    check_report(json.dumps(resumed), {
        **held, "C": c_ok, "A": ("succeeded", False), "D": ("succeeded", False),
        "producer": ("succeeded", NO_VALUE),
    })
    require(
        all(resumed["tasks"][name] == before["tasks"][name] for name in held),
        "resume changed accepted or held task history",
    )
    _, accepted = check_linked_facts(store, "interrupted", identity, revision, receipts,
                                     ["B", "C"], ["A", "D", "producer"])
    require(accepted["B"] == accepted_before["B"], "resume replaced the accepted B receipt")
    effects["C"] += 1
    check_effects(cwd, effects)
    require(blob.read_bytes() == stored, "repair changed the original store object")

    imports_before = imports.read_bytes()
    source.unlink()
    edit.unlink()
    retained = store.snapshot()
    for run, expected in ((PARENT, parent_report), ("target", complete["report"]),
                          ("interrupted", resumed)):
        require(inspect(run) == expected, "source-free inspect changed report")
    require(store.snapshot() == retained, "source-free inspect changed durable history")
    require(store.facts(PARENT)[2] == receipts, "parent receipts changed")
    require(not any(operator.iterdir()), "operator commands created local files")
    no_effects("source-free inspect")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-multi-repair-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                pg = Journey(root, Path(docker).resolve())
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image) as version:
                    backend = f"PostgreSQL {version}"
                    check_journey(root, flow, python, pg.env, pg)
            else:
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
    ) as error:
        print(f"FAIL installed ordinary multi-task repair ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary multi-task repair ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
