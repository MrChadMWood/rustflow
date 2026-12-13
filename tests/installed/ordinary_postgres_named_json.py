"""Exercise the stock named JSON pair on dedicated socket-only PostgreSQL."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from ordinary_named_outputs import DAG, MANIFEST, SOURCE
from ordinary_linked_json import stage_source
from ordinary_rerun import check_effects
from ordinary_yaml import Case
from postgres_preview import Journey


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


class NamedCase(Case):
    def __init__(self, journey, name, *, yaml=False):
        super().__init__(journey, name, postgres=True)
        self.source.write_text(SOURCE if yaml else DAG, encoding="utf-8")
        self.manifest.write_text(MANIFEST, encoding="utf-8")
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.mode = self.cwd / "mode"
        self.mode.write_text("ok", encoding="utf-8")
        self.authoring = [self.source, "--yaml", self.manifest] if yaml else [self.source]
        self.execution = [*self.authoring, "--postgres", "--artifact-root", self.cas]

    def receipts(self):
        return self.journey.sql(
            self.pg,
            "SELECT concat_ws('|', a.task, a.commit_id, a.succeeded::int, a.named_bundle::int, "
            "encode(a.bundle, 'hex'), o.pending::int, a.run, a.revision, a.attempt, t.epoch, "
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
    assert case.report("resume", *case.execution) == finished
    manifest = case.manifest if "--yaml" in case.authoring else ""
    assert case.sdk_report(case.source, case.cas, manifest) == finished
    case.source.unlink()
    case.manifest.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    assert case.report("inspect", "--postgres") == finished
    assert case.sdk_report() == finished
    assert case.snapshot() == before
    active = case.report("recovery-status", "--postgres")
    assert active["active"]
    expected = ["--postgres", "--expect-incarnation", active["incarnation"]]
    assert case.report("recovery-deactivate", *expected) == {**active, "active": False}
    assert case.report("inspect", "--postgres") == finished
    assert case.receipts() == [consumer, original]
    for verb in ("recovery-copy", "recovery-validate", "recovery-activate"):
        assert not case.cli("no artifact root", verb, *expected, code=2, error="recovery")
    check_effects(case.cwd, {"producer": 1, "consumer": 1})


def check_atomic_failure(case):
    case.mode.write_text("over_budget", encoding="utf-8")
    failed = case.report("run", *case.execution, code=1)
    assert failed["tasks"]["producer"]["status"] == "failed"
    assert failed["tasks"]["producer"]["stage"] == "size_limit"
    assert failed["tasks"]["consumer"] == {"status": "blocked"}
    row, = case.receipts()
    assert row.startswith("producer|local:") and row.split("|")[2:5] == ["0", "0", "1"]
    assert not list(case.cas.rglob("blob-*"))
    check_effects(case.cwd, {"producer": 1})


def check_scope(case):
    before = case.snapshot()
    pickle = DAG.replace('"right": {"id": "json"', '"right": {"id": "pickle"')
    fanout = DAG + """
@task(inputs={"value": {"task": "producer", "output": "left"}})
def another_consumer(value):
    return value
"""
    for label, source in (("pickle", pickle), ("fanout", fanout)):
        case.source.write_text(source, encoding="utf-8")
        assert not case.cli(label, "run", *case.execution, code=2)
    case.source.write_text(DAG, encoding="utf-8")
    placement = case.cwd / "placement.json"
    placement.write_text("{}", encoding="utf-8")
    assert not case.cli("placement", "run", *case.execution, "--placement", placement, code=2)
    assert not case.cli("no local CAS", "run", *case.authoring, "--postgres", code=2)
    assert case.snapshot() == before and not list(case.cas.iterdir())
    check_effects(case.cwd, {})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, nargs="?")
    parser.add_argument("--source-native", type=Path, help="matching source-built flow-local instead of a wheel")
    parser.add_argument("--image", default="postgres:16.4")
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
            check_scope(NamedCase(journey, "named_scope"))
            check_exact_resume(NamedCase(journey, "named_python"))
            check_exact_resume(NamedCase(journey, "named_yaml", yaml=True))
            check_atomic_failure(NamedCase(journey, "named_failure"))
    print("PASS ordinary named JSON and exact slot repair on dedicated PostgreSQL")


if __name__ == "__main__":
    main()
