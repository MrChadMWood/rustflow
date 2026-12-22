"""Named JSON pairs and fanout on the execution engine over socket-only PostgreSQL.

Named outputs are ordinary engine values on PostgreSQL as on SQLite: each
slot is one output row with its own codec contract, small slots are inline
and slots above the inline limit are local store objects. A consumer reads
only the slot it selects; any number of consumers may select a slot.

``--acceptance-ack`` loses the acknowledgment of the producer's acceptance
on the wire, once after the server committed it and once before the COMMIT
reached the server. The engine decides each by the commit's identity on a
new session without running the body again.
"""

import argparse
import hashlib
import json
import queue
import shutil
import tempfile
import threading
from pathlib import Path
from urllib.parse import quote

from ordinary_named_fanout import fanout_sources, stored_sources
from ordinary_named_outputs import DAG, MANIFEST, SOURCE
from ordinary_postgres_remote_destination import _exact
from ordinary_rerun import EngineStore, check_effects
from ordinary_yaml import Case
from postgres_preview import Journey
from shared_deployment_workers import FaultProxy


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

THIRD = """
@task(inputs={"value": {"task": "producer", "output": "left"}})
def third_consumer(value):
    return value
"""

LEFT, RIGHT = b"false", b'{"numbers":[19,23]}'


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def blob(cas, output):
    hex_digest = output["digest"].removeprefix("sha256:")
    return cas / "sha256" / hex_digest[:2] / hex_digest[2:]


class NamedCase(Case):
    def __init__(self, journey, name, *, yaml=False, fanout=False, stored=False):
        super().__init__(journey, name, postgres=True)
        implementation, decorated, manifest = (
            stored_sources(mixed=False) if stored
            else fanout_sources(mixed=False) if fanout else (SOURCE, DAG, MANIFEST)
        )
        self.source.write_text(implementation if yaml else decorated, encoding="utf-8")
        self.manifest.write_text(manifest, encoding="utf-8")
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.mode = self.cwd / "mode"
        self.mode.write_text("ok", encoding="utf-8")
        self.authoring = [self.source, "--yaml", self.manifest] if yaml else [self.source]
        self.execution = [*self.authoring, "--postgres", "--artifact-root", self.cas]
        self.store = EngineStore(self.cwd, {}, postgres=journey, name=self.pg, create=False)

    def acceptances(self):
        """(run, task, status, commit) of every acceptance."""
        return sorted(self.store.rows("run, task, status, commit_id", "acceptance"))

    receipts = acceptances

    def outputs(self, commit):
        return sorted(self.store.rows("slot, codec_contract, representation, size, digest",
                                      "output", "commit_id = ?", commit))

    def report(self, verb, *args, code=0, error=None):
        raw = self.cli(verb, verb, *args, code=code, error=error)
        if code == 2:
            assert not raw, f"{verb} refusal returned a report"
            return None
        return json.loads(raw)

    def sdk_report(self, *args):
        return json.loads(self.journey.command(
            "SDK named JSON", [self.journey.flow.with_name("python"), "-I", "-c", SDK, *args],
            cwd=self.cwd, env=self.env,
        ))

    def sdk_args(self):
        return [self.source, self.cas, self.manifest if "--yaml" in self.authoring else ""]


def check_pair(producer):
    """The producer accepted exactly the two inline JSON slots."""
    outputs = producer["outputs"]
    assert producer["state"] == "succeeded" and outputs.keys() == {"left", "right"}, producer
    for slot, data in (("left", LEFT), ("right", RIGHT)):
        info = outputs[slot]
        assert info["representation"] == "inline" and "store" not in info, info
        assert info["digest"] == digest(data) and info["size"] == len(data), info
    # Each slot pins its own codec (the two differ in max_bytes).
    assert outputs["left"]["codec_contract"] != outputs["right"]["codec_contract"]


def check_scope(journey):
    case = NamedCase(journey, "named_scope")
    before = case.snapshot()
    # Pickle runs project code when read: refused without the trust policy,
    # before anything is written.
    case.source.write_text(DAG.replace('"right": {"id": "json"', '"right": {"id": "pickle"'),
                           encoding="utf-8")
    case.report("run", *case.execution, code=2, error="TRUST_POLICY_FORBIDS_CODEC")
    assert case.snapshot() == before and not list(case.cas.iterdir())
    check_effects(case.cwd, {})

    # No preview cap on a slot's consumers, and inline values need no store.
    case = NamedCase(journey, "named_three", fanout=True)
    case.source.write_text(case.source.read_text(encoding="utf-8") + THIRD, encoding="utf-8")
    done = case.report("run", *case.authoring, "--postgres")
    tasks = done["tasks"]
    check_pair(tasks["producer"])
    assert (tasks["a_left"]["value"], tasks["consumer"]["value"], tasks["third_consumer"]["value"]) \
        == (17, 42, False), tasks
    assert [row[1:3] for row in case.acceptances()] == [
        (task, "succeeded") for task in ("a_left", "consumer", "producer", "third_consumer")]
    check_effects(case.cwd, {"producer": 1, "a_left": 1, "consumer": 1})


def check_exact_resume(case):
    yaml = "--yaml" in case.authoring
    first = case.report("run", *case.execution, "--max-attempts", "1", code=1)
    producer, consumer = first["tasks"]["producer"], first["tasks"]["consumer"]
    check_pair(producer)
    assert consumer["state"] == "ready" and consumer["attempts"] == 0, consumer
    [original] = case.acceptances()
    assert original[1:3] == ("producer", "succeeded")
    assert case.outputs(original[3]) == sorted(
        (slot, info["codec_contract"], "inline", info["size"], info["digest"])
        for slot, info in producer["outputs"].items())
    assert not list(case.cas.rglob("sha256/*/*"))
    check_effects(case.cwd, {"producer": 1})

    before = case.snapshot()
    source = case.source.read_text(encoding="utf-8")
    # The Python implementation source is part of the plan revision.
    case.source.write_text(source + "\n# different source\n", encoding="utf-8")
    case.report("resume", *case.execution, code=2, error="ENGINE_RESUME_MISMATCH")
    case.source.write_text(source, encoding="utf-8")
    if yaml:
        case.manifest.write_text(MANIFEST.replace("output: right", "output: left"), encoding="utf-8")
        case.report("resume", *case.execution, code=2, error="ENGINE_RESUME_MISMATCH")
        case.manifest.write_text(MANIFEST, encoding="utf-8")
    assert case.snapshot() == before
    case.mode.unlink()  # An accidental producer repeat now also fails.

    finished = case.report("resume", *case.execution, "--slots", "2")
    assert finished["tasks"]["producer"] == producer
    assert finished["tasks"]["consumer"]["value"] == 42
    settled = case.acceptances()
    assert original in settled and [row[1:3] for row in settled] == [
        ("consumer", "succeeded"), ("producer", "succeeded")]
    edges = case.store.rows("task, predecessor, kind, slot, parameter", "edge")
    assert edges == [("consumer", "producer", "data", "right", "value")], edges
    check_effects(case.cwd, {"producer": 1, "consumer": 1})

    before = case.snapshot()
    assert case.report("resume", *case.execution) == finished
    assert case.sdk_report(*case.sdk_args()) == finished
    case.source.unlink()
    case.manifest.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    assert case.report("inspect", "--postgres") == finished
    assert case.sdk_report() == finished
    assert case.snapshot() == before and case.acceptances() == settled
    check_effects(case.cwd, {"producer": 1, "consumer": 1})
    return finished


def check_inactive(case, finished):
    """A deactivated deployment still reads; it runs nothing."""
    settled = case.acceptances()
    status = case.report("restore", "status", "--postgres")
    assert status["active"], status
    expect = ["--expect-incarnation", status["incarnation"]]
    case.report("restore", "deactivate", "--postgres", *expect)
    assert not case.report("restore", "status", "--postgres")["active"]
    assert case.report("inspect", "--postgres") == finished
    # Every value is inline: the inactive deployment validates without a store.
    valid = case.report("restore", "validate", "--postgres", *expect)
    assert not valid["problems"], valid
    assert case.acceptances() == settled
    check_effects(case.cwd, {"producer": 1, "consumer": 1})


def check_atomic_failure(case, *, consumers=("consumer",)):
    case.mode.write_text("over_budget", encoding="utf-8")
    failed = case.report("run", *case.execution, code=1)
    producer = failed["tasks"]["producer"]
    # The pair is all-or-nothing: no slot of a failed producer is kept.
    assert producer["state"] == "failed" and producer.get("failure_class") == "output_codec"
    assert "max_bytes" in producer.get("failure_message", "") and "outputs" not in producer
    for name in consumers:
        assert failed["tasks"][name]["state"] == "upstream_failed"
        assert failed["tasks"][name]["attempts"] == 0
    [row] = case.acceptances()
    assert row[1:3] == ("producer", "failed") and case.outputs(row[3]) == []
    assert not list(case.cas.rglob("sha256/*/*"))
    check_effects(case.cwd, {"producer": 1})


def ancestry(case, task, attempt):
    return json.loads(case.cli(f"{task} ancestry", "catalog", "upstream", "--postgres",
                               task, attempt))["ancestry"]


def check_fanout(case, *, yaml):
    first = case.report("run", *case.execution, "--max-attempts", "1", "--run-id", "parent", code=1)
    producer = first["tasks"]["producer"]
    check_pair(producer)
    assert first["tasks"]["a_left"]["state"] == first["tasks"]["consumer"]["state"] == "ready"
    [original] = case.acceptances()
    check_effects(case.cwd, {"producer": 1})

    authored = case.manifest if yaml else case.source
    text = authored.read_text(encoding="utf-8")
    binding = "output: left" if yaml else '"output": "left"'
    authored.write_text(text.replace(binding, binding.replace("left", "right")), encoding="utf-8")
    before = case.snapshot()
    case.report("resume", *case.execution, code=2, error="ENGINE_RESUME_MISMATCH")
    assert case.snapshot() == before
    authored.write_text(text, encoding="utf-8")
    case.mode.unlink()

    final = case.report("resume", *case.execution, "--slots", "2")
    assert final["tasks"]["producer"] == producer
    assert final["tasks"]["a_left"]["value"] == 17 and final["tasks"]["consumer"]["value"] == 42
    settled = case.acceptances()
    assert original in settled and len({row[3] for row in settled}) == 3
    edges = sorted(case.store.rows("task, predecessor, slot, parameter", "edge"))
    assert edges == [("a_left", "producer", "left", "label"), ("consumer", "producer", "right", "value")]
    assert case.report("resume", *case.execution) == final and case.acceptances() == settled
    check_effects(case.cwd, {"producer": 1, "a_left": 1, "consumer": 1})

    before = case.snapshot()
    case.source.unlink()
    case.manifest.unlink()
    case.cas.rename(case.cas.with_name("cas-offline"))
    assert case.report("inspect", "--postgres") == case.sdk_report() == final
    attempts = dict(case.store.rows("task, attempt", "acceptance"))
    commits = {row[1]: row[3] for row in settled}
    for task, parameter, slot, sibling in (
        ("a_left", "label", "left", "consumer"),
        ("consumer", "value", "right", "a_left"),
    ):
        # Each consumer's ancestry names exactly the slot it read.
        proof = ancestry(case, task, attempts[task])
        assert [(edge["consumer"], edge["input"], edge["upstream"], edge["upstream_slot"])
                for edge in proof["edges"]] == [(task, parameter, "producer", slot)], proof
        assert sorted((node["task"], node["commit"]) for node in proof["nodes"]) == sorted(
            (name, commits[name]) for name in (task, "producer")), proof
        case.cli("crossed consumer attempt", "catalog", "upstream", "--postgres", task,
                 attempts[sibling], code=2)
    assert case.snapshot() == before and case.acceptances() == settled


def check_stored_fanout(journey):
    """Slots above the inline limit are store objects: a missing slot blocks
    only its own consumer, exact bytes are put back by artifact-restore, and
    a selected rerun binds the retained pair."""
    case = NamedCase(journey, "fanout_stored", stored=True)
    first = case.report("run", *case.execution, "--max-attempts", "1", "--run-id", "parent", code=1)
    producer = first["tasks"]["producer"]
    paths = {}
    for slot, info in producer["outputs"].items():
        assert info["representation"] == "external" and info["store"].startswith("local-"), info
        paths[slot] = blob(case.cas, info)
        assert digest(paths[slot].read_bytes()) == info["digest"]
    assert paths.keys() == {"left", "right"}
    case.mode.unlink()

    backup = case.cwd / "left.backup"
    paths["left"].rename(backup)
    blocked = case.report("resume", *case.execution, code=1)
    entry = blocked["tasks"]["a_left"]
    assert blocked["state"] == "blocked" and entry["state"] == "ready" and "value" not in entry
    assert [(row["slot"], row["fault"]) for row in entry["input_unavailable"]] == [("left", "missing")]
    assert blocked["tasks"]["consumer"]["value"] == 42, "the sibling was stranded"
    check_effects(case.cwd, {"producer": 1, "consumer": 1})

    restore = ["artifact-restore", "producer", backup, "--slot", "left", "--postgres",
               "--artifact-root", case.cas]
    put = case.report(*restore)
    assert put["route"] == "engine" and put["slot"] == "left" and put["found"] == "missing", put
    assert paths["left"].read_bytes() == backup.read_bytes()
    assert case.report(*restore)["found"] == "intact", "a repeated put-back rewrote the object"
    final = case.report("resume", *case.execution)
    assert final["tasks"]["a_left"]["value"] == 17
    assert final["tasks"]["consumer"] == blocked["tasks"]["consumer"]
    assert final["tasks"]["producer"] == producer
    settled = case.acceptances()
    check_effects(case.cwd, {"producer": 1, "consumer": 1, "a_left": 1})

    # Binding a receipt binds all of its outputs, so each must be intact.
    rerun = ["rerun", case.source, "--postgres", "--artifact-root", case.cas, "--parent", "parent",
             "--from", "a_left"]
    offline = case.cwd / "right.offline"
    paths["right"].rename(offline)
    unchanged = case.snapshot()
    case.report(*rerun, "--dry-run", code=2, error="RERUN_MISSING_PREREQUISITE")
    assert case.snapshot() == unchanged
    offline.rename(paths["right"])
    dry = case.report(*rerun, "--dry-run")["decision"]
    commits = {row[1]: row[3] for row in settled}
    actions = {task["task"]: (task["action"], task.get("commit")) for task in dry["tasks"]}
    assert actions == {"a_left": ("run", None), "consumer": ("bind", commits["consumer"]),
                       "producer": ("bind", commits["producer"])}, dry
    linked = case.report(*rerun, "--run-id", "target")
    assert linked["decision"] == dry
    assert linked["report"]["tasks"]["a_left"]["value"] == 17
    assert linked["report"]["tasks"]["producer"]["outputs"] == producer["outputs"]
    assert [row for row in case.acceptances() if row[0] == "parent"] == settled
    check_effects(case.cwd, {"producer": 1, "consumer": 1, "a_left": 2})


class AckProxy(FaultProxy):
    """FaultProxy that can also cut a session in place of forwarding the
    COMMIT of the next transaction that accepts an outcome: the server rolls
    it back and the worker never hears either way."""

    def __init__(self, target):
        self.cut_next = threading.Event()
        super().__init__(target)

    def _requests(self, client, server, commits):
        statements, accepting = {}, False
        try:
            size = int.from_bytes(_exact(client, 4), "big")
            server.sendall(size.to_bytes(4, "big") + _exact(client, size - 4))
            while True:
                header = _exact(client, 5)
                body = _exact(client, int.from_bytes(header[1:], "big") - 4)
                kind = header[:1]
                if kind == b"P":
                    name, sql = body.split(b"\0", 2)[:2]
                    statements[name] = sql
                elif kind == b"B":
                    name = body.split(b"\0", 2)[1]
                    accepting |= b".acceptance (" in statements.get(name, b"") \
                        and statements[name].lstrip().startswith(b"INSERT")
                elif kind == b"Q" and body in (b"COMMIT\0", b"ROLLBACK\0"):
                    if body == b"COMMIT\0" and accepting and self.cut_next.is_set():
                        self.cut_next.clear()
                        with self.lock:
                            self.dropped += 1
                        break
                    if body == b"COMMIT\0":
                        commits.put(accepting)
                    accepting = False
                server.sendall(header + body)
        except (EOFError, OSError):
            pass
        finally:
            self._close(client, server)


def check_acknowledgment(journey, *, committed):
    case = NamedCase(journey, "named_final_ack" if committed else "named_unsent_ack")
    proxy = AckProxy(journey.socket_file)
    try:
        (proxy.drop_next if committed else proxy.cut_next).set()
        url = (f"postgresql://postgres:{quote(journey.secret, safe='')}@127.0.0.1:{proxy.port}"
               f"/{case.pg}?sslmode=disable")
        raw = journey.command(
            "lose the named producer's acceptance acknowledgment",
            [journey.flow, "run", *case.execution], cwd=case.cwd,
            env={**case.env, "RUSTFLOW_POSTGRES_DSN": url}, timeout=60,
        )
        assert proxy.dropped == 1, "the acceptance acknowledgment was not lost"
    finally:
        proxy.close()
        proxy.cut()
    report = json.loads(raw)
    producer = report["tasks"]["producer"]
    check_pair(producer)
    assert producer["attempts"] == 1 and report["tasks"]["consumer"]["value"] == 42, report
    accepted = case.acceptances()
    assert [row[1:3] for row in accepted] == [("consumer", "succeeded"), ("producer", "succeeded")]
    # The one acceptance is the original attempt's own commit.
    [(attempt, commit)] = case.store.rows("id, commit_id", "attempt", "task = ?", "producer")
    assert ("producer", attempt) in case.store.rows("task, attempt", "acceptance")
    assert commit == next(row[3] for row in accepted if row[1] == "producer")
    check_effects(case.cwd, {"producer": 1, "consumer": 1})
    assert case.report("inspect", "--postgres") == report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--acceptance-ack", action="store_true",
                        help="only run the lost acceptance acknowledgment cases")
    args = parser.parse_args()
    docker = shutil.which("docker")
    if docker is None:
        parser.error("PostgreSQL fixture requires Docker and a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-named-") as scratch:
        journey = Journey(Path(scratch), docker)
        journey.install(args.wheel.resolve(strict=True))
        with journey.server(args.image):
            if args.acceptance_ack:
                check_acknowledgment(journey, committed=True)
                check_acknowledgment(journey, committed=False)
                print("PASS named PostgreSQL acceptance acknowledgment loss")
                return
            check_scope(journey)
            for case in (NamedCase(journey, "named_python"), NamedCase(journey, "named_yaml", yaml=True)):
                check_inactive(case, check_exact_resume(case))
            check_atomic_failure(NamedCase(journey, "named_failure"))
            check_atomic_failure(NamedCase(journey, "fanout_failure", fanout=True),
                                 consumers=("a_left", "consumer"))
            check_fanout(NamedCase(journey, "fanout_python", fanout=True), yaml=False)
            check_fanout(NamedCase(journey, "fanout_yaml", yaml=True, fanout=True), yaml=True)
            check_stored_fanout(journey)
    print("PASS named PostgreSQL JSON pair and fanout")


if __name__ == "__main__":
    main()
