"""Exercise the stock named JSON pair on dedicated socket-only PostgreSQL."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from ordinary_named_outputs import DAG, MANIFEST, SOURCE
from ordinary_rerun import check_effects
from ordinary_yaml import Case
from postgres_preview import Journey


SDK = """\
import json
import sys
from flow_sdk.local import inspect, resume
if len(sys.argv) == 1:
    report = inspect(postgres=True)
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
            "encode(a.bundle, 'hex'), o.pending::int) FROM flow_native_v1.acceptance a "
            "JOIN flow_native_v1.outcome_outbox o USING (commit_id) ORDER BY a.task",
        ).splitlines()

    def report(self, verb, *args, code=0):
        return json.loads(self.cli(verb, verb, *args, code=code))

    def sdk_report(self, *args):
        return json.loads(self.journey.command(
            "SDK named JSON", [self.journey.flow.with_name("python"), "-I", "-c", SDK, *args],
            cwd=self.cwd, env=self.env,
        ))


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
        if slot == "left":
            path.unlink()  # Resume must not require the unselected sibling's bytes.
        else:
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
    quarantined = selected.with_name("unavailable")
    selected.rename(quarantined)
    assert not case.cli("missing selected bytes", "resume", *case.execution, code=2,
                        error="verified bytes")
    selected.write_bytes(b"!" * quarantined.stat().st_size)
    assert not case.cli("corrupt selected bytes", "resume", *case.execution, code=2,
                        error="verified bytes")
    quarantined.replace(selected)
    assert case.snapshot() == before
    check_effects(case.cwd, {"producer": 1})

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
    check_effects(case.cwd, {"producer": 1, "consumer": 1})


def check_atomic_failure(case):
    case.mode.write_text("over_budget", encoding="utf-8")
    failed = case.report("run", *case.execution, code=1)
    assert failed["tasks"]["producer"]["status"] == "failed"
    assert failed["tasks"]["producer"]["stage"] == "size_limit"
    assert failed["tasks"]["consumer"] == {"status": "blocked"}
    row, = case.receipts()
    assert row.startswith("producer|local:") and row.split("|")[2:] == ["0", "0", "1"]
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
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    docker = shutil.which("docker")
    if docker is None:
        parser.error("PostgreSQL fixture requires Docker and a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-named-") as scratch:
        journey = Journey(Path(scratch), docker)
        journey.install(args.wheel.resolve(strict=True))
        with journey.server(args.image):
            check_scope(NamedCase(journey, "named_scope"))
            check_exact_resume(NamedCase(journey, "named_python"))
            check_exact_resume(NamedCase(journey, "named_yaml", yaml=True))
            check_atomic_failure(NamedCase(journey, "named_failure"))
    print("PASS installed ordinary named JSON on dedicated PostgreSQL")


if __name__ == "__main__":
    main()
