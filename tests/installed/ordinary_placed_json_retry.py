"""Exercise bounded known-failure retry in a placed SQLite JSON graph."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

from local_preview import ROOT, command, require
from ordinary_objects import check_consumer, check_object
from ordinary_rerun import check_effects, install
from ordinary_resume import wait_for
from ordinary_retry import now_ms, wait_until_eligible

DELAY = 5000
RETRY = {"delay_ms": DELAY, "max_retries": 2, "backoff": "exponential"}
TASKS = ("producer", "recover", "consumer")
INDEPENDENT = """
@task
def independent():
    record("independent")
    return None
"""
DAG = """\
from pathlib import Path
from flow_sdk.local import RetryTask, task

def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as marker:
        marker.write(name + "\\n")

@task(output_codec="json")
def producer():
    record("producer")
    return {"flag": False, "seed": Path("seed").read_text(encoding="utf-8")}

@task(inputs={"value": "producer"}, output_codec="json"RETRY_PIN)
def recover(value):
    record("recover")
    assert value == {"flag": False, "seed": "original" * (80 * 1024)}
    count = len(Path("recover.effect").read_text(encoding="utf-8").splitlines())
RECOVERY_BODY
    return {"items": [value["seed"], value["flag"], None]}

@task(inputs={"result": "recover"})
def consumer(result):
    record("consumer")
    assert result == {"items": ["original" * (80 * 1024), False, None]}
    return 42
"""
MANIFEST = """\
schema_version: 1
dag_id: placed_json_retry
producers:
  producer: {callable: tasks.producer, output_codec: PRODUCER_CODEC}
  recover:
    callable: tasks.recover
    inputs: {value: {task: producer, output: result}}
    output_codec: json
RETRY_PIN  consumer:
    callable: tasks.consumer
    inputs: {result: {task: recover, output: result}}
"""
CLASSIFIED = """\
    if count == 2:
        from time import monotonic, sleep
        Path("started").write_text("once\\n", encoding="utf-8")
        until = monotonic() + 20
        while not Path("release").exists():
            assert monotonic() < until
            sleep(0.01)
    if count <= 2:
        raise RetryTask()
"""
SDK = """\
import json
import sys
from pathlib import Path
from flow_sdk.local import LocalRunIncomplete, resume

source, db, cas, placement, yaml = sys.argv[1:]
try:
    report = resume(source, db, artifact_root=cas, placement=json.loads(Path(placement).read_bytes()),
                    yaml=yaml or None)
except LocalRunIncomplete as error:
    print(json.dumps(error.report))
    sys.exit(1)
print(json.dumps(report))
"""


class Authoring:
    def __init__(self, source, retry, body, *, independent, yaml):
        self.source = source
        self.manifest = source.with_suffix(".yaml") if yaml else None
        self.retry, self.body, self.independent = retry, body, independent
        self.write(retry)

    def write(self, retry, *, producer_codec="json", producer_limit=None):
        codec = {"id": producer_codec, "max_bytes": producer_limit} if producer_limit else producer_codec
        text = DAG.replace("RECOVERY_BODY", self.body)
        if self.independent:
            text += INDEPENDENT
        if self.manifest is None:
            text = text.replace('output_codec="json"', f"output_codec={codec!r}", 1)
            text = text.replace("RETRY_PIN", f", retry={retry!r}" if retry else "")
        else:
            text = "".join(line for line in text.splitlines(keepends=True) if not line.startswith("@task"))
            text = text.replace("import RetryTask, task\n", "import RetryTask\n")
            manifest = MANIFEST.replace("PRODUCER_CODEC", json.dumps(codec))
            manifest = manifest.replace("RETRY_PIN", f"    retry: {json.dumps(retry)}\n" if retry else "")
            if self.independent:
                manifest += "  independent: {callable: tasks.independent}\n"
            self.manifest.write_text(manifest, encoding="utf-8")
        self.source.write_text(text, encoding="utf-8")

    def args(self):
        return ["--yaml", self.manifest] if self.manifest else []

    def refuse_drift(self, case, error, *, changed_codec=None):
        for path in (self.source, self.manifest):
            if path is None:
                continue
            original = path.read_bytes()
            path.write_bytes(original + b"\n# exact source drift\n")
            case.refuse("resume", error)
            path.write_bytes(original)
        self.write({**self.retry, "delay_ms": self.retry["delay_ms"] + 1})
        case.refuse("resume", error)
        self.write(self.retry, producer_limit=2097152)
        case.refuse("resume", error)
        if changed_codec is not None:
            self.write(self.retry, producer_codec=changed_codec)
            case.refuse("resume", error)
        self.write(self.retry)

    def remove(self):
        self.source.unlink()
        if self.manifest is not None:
            self.manifest.unlink()


class Case:
    def __init__(self, root, flow, python, env, retry, body, *, independent=False, yaml=False):
        root.mkdir()
        self.cwd, self.flow, self.python, self.env = root, flow, python, env
        self.source, self.db, self.cas, self.policy = (
            root / name for name in ("dag.py", "run.sqlite", "cas", "policy.json")
        )
        self.cas.mkdir(mode=0o700)
        self.authoring = Authoring(self.source, retry, body, independent=independent, yaml=yaml)
        self.tasks = (*TASKS, "independent") if independent else TASKS
        (root / "seed").write_text("original" * (80 * 1024), encoding="utf-8")

    def place(self, revision=None, *, qualified=True):
        slot = f"worker_{revision or 0}"
        value = {
            "profiles": {slot: {"capabilities": ["json"] if qualified else []}},
            "requires": {name: ["json"] for name in self.tasks},
        }
        if revision is not None:
            value["expected_revision"] = revision
        self.policy.write_text(json.dumps(value), encoding="utf-8")

    def args(self, action):
        return [self.flow, action, self.source, "--db", self.db,
                "--artifact-root", self.cas, "--placement", self.policy, *self.authoring.args()]

    def report(self, action, *, code=0):
        args = [self.flow, "inspect", "--db", self.db] if action == "inspect" else self.args(action)
        return json.loads(command(action, args, self.cwd, self.env, code=code))

    def refuse(self, action, reason, *, postgres=False):
        args = self.args(action)
        if postgres:
            args[3:5] = ["--postgres"]
        out = subprocess.run(args, cwd=self.cwd, env=self.env, capture_output=True, timeout=12)
        require(out.returncode == 2 and out.stdout == b"" and reason in out.stderr,
                f"expected {reason!r} before mutation: {out.returncode}, {out.stderr!r}")

    def native(self):
        # Read-only oracles for exact policies, fences and receipts. Omit
        # lease clocks, which may independently renew during replacement.
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            return {
                key: db.execute(sql).fetchall()
                for key, sql in {
                    "pins": "SELECT task, definition, inputs, output_contract, placement, "
                            "retry_delay_ms, retry_max, retry_exponential FROM invocation ORDER BY task",
                    "codec": "SELECT * FROM preview_object_plan",
                    "workers": "SELECT logical_id, incarnation FROM worker ORDER BY logical_id",
                    "head": "SELECT max(revision) FROM placement_policy",
                    "attempts": "SELECT a.task, a.epoch, a.state, a.id, a.placement_revision, w.logical_id "
                                "FROM attempt a JOIN worker w ON w.incarnation = a.worker ORDER BY a.task, a.epoch",
                    "failures": "SELECT task, epoch, failed_at_ms, eligible_at_ms FROM preview_retry_failure ORDER BY epoch",
                    "accepted": "SELECT task, epoch, commit_id, digest, bundle FROM accepted ORDER BY task",
                }.items()
            }


def waiting(report, native, intervals):
    task = report["tasks"]["recover"]
    history = native["failures"]
    require([(name, epoch, due - failed) for name, epoch, failed, due in history]
            == [("recover", i, delay) for i, delay in enumerate(intervals, 1)],
            "retry count or chosen delay changed")
    require(task == {"status": "retry_waiting", "eligible_at_ms": history[-1][3]},
            "report lost the original eligibility timestamp")
    require(report["tasks"]["consumer"] == {"status": "pending"}, "consumer used a failure")
    return task["eligible_at_ms"]


def check_retry_discovery(flow, cwd, env, storage, settled, revision):
    found = json.loads(command(
        "offline retry placement discovery",
        [flow, "discover-placement", "recover", *storage], cwd, env,
    ))
    workers = dict(settled["workers"])
    expected = [
        {
            "attempt": attempt, "attempt_epoch": epoch, "placement_revision": admitted,
            "worker_slot": slot, "worker_incarnation": workers[slot],
        }
        for task, epoch, _, attempt, admitted, slot, *_ in settled["attempts"]
        if task == "recover"
    ]
    require(found["placement_revision"] == revision and found["attempts"] == expected,
            "discovery changed the retry sequence or original worker evidence")
    keys = found["invocation"]
    for attempt in found["attempts"]:
        point = json.loads(command(
            "offline retry placement inspection",
            [flow, "inspect-placement", keys["run"], keys["revision"], keys["task"],
             attempt["worker_incarnation"], "--attempt-epoch", str(attempt["attempt_epoch"]),
             *storage], cwd, env,
        ))
        require(point["invocation"] == keys and point["policy"] == {"status": "compatible"}
                and all(point[key] == value for key, value in attempt.items() if key != "attempt"),
                "exact inspection disagreed with the discovered admission")


def check_replacement(case):
    retry = case.authoring.retry
    exponential = retry.get("backoff") == "exponential"
    next_delay = 2 * DELAY if exponential else DELAY
    case.place(qualified=False)
    case.refuse("run", b"impossible configuration")
    case.place()
    case.refuse("run", b"fixed one-retry policy", postgres=True)
    case.authoring.write({**retry, "max_retries": 0})
    case.refuse("run", b"YAML_INVALID_RETRY_POLICY" if case.authoring.manifest else b"max_retries")
    require(not case.db.exists() and not list(case.cas.iterdir()), "fresh refusal wrote state")
    case.authoring.write(retry)

    first = case.report("run", code=1)
    original = case.native()
    eligible = waiting(first, original, [DELAY])
    blob = check_object(first["tasks"]["producer"], "json", case.cas)
    require([row[0] for row in original["accepted"]] == ["independent", "producer"]
            and first["tasks"]["independent"]["status"] == "succeeded"
            and first["tasks"]["independent"]["value"] is None,
            "known failure stranded the independent branch or accepted a result")
    require(next(row for row in original["pins"] if row[0] == "recover")[-3:] == (DELAY, 2, exponential),
            "native retry policy changed")
    replacement_seed = case.cwd / "next-seed"
    replacement_seed.write_text("wrong if recomputed", encoding="utf-8")
    replacement_seed.replace(case.cwd / "seed")

    case.place(1, qualified=False)
    case.refuse("resume", b"impossible configuration")
    case.place(9)
    case.refuse("resume", b"could not confirm placement activation")
    case.place(1)
    case.authoring.refuse_drift(
        case, b"could not confirm placement activation",
        changed_codec="pickle" if case.authoring.manifest is None else None,
    )
    saved = case.cwd / "original-object"
    blob.rename(saved)
    try:
        case.refuse("resume", b"verified bytes in a trusted root")
        exact = saved.read_bytes()
        blob.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
        blob.chmod(0o400)
        case.refuse("resume", b"verified bytes in a trusted root")
    finally:
        saved.replace(blob)
    require(case.native() == original, "failed preflight changed native pins, receipts or attempts")
    check_effects(case.cwd, {"producer": 1, "recover": 1, "independent": 1})

    require(now_ms() < eligible, "early replacement missed the first delay")
    early = case.report("resume", code=1)
    after_early = case.native()
    require(early == {**first, "placement_revision": 2}, "early replacement changed task state")
    require({**after_early, "head": original["head"], "workers": original["workers"]} == original,
            "early replacement changed more than placement")
    case.refuse("resume", b"could not confirm placement activation")
    require(case.native() == after_early, "stale replacement changed the active cohort")
    wait_until_eligible(eligible, max_delay_ms=DELAY)

    case.place(2)
    release = case.cwd / "release"
    with subprocess.Popen(case.args("resume"), cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as old:
        try:
            wait_for(case.cwd / "started", old)
            in_flight = case.native()
            case.place(3)
            sdk = [case.python, "-I", "-c", SDK, case.source, case.db, case.cas, case.policy,
                   case.authoring.manifest or ""]
            with subprocess.Popen(sdk, cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as replacement:
                try:
                    until = monotonic() + 8
                    while case.report("inspect")["placement_revision"] != 4:
                        require(replacement.poll() is None and monotonic() < until,
                                "replacement did not publish")
                        sleep(0.02)
                    live = case.native()
                    require({**live, "head": in_flight["head"], "workers": in_flight["workers"]}
                            == in_flight, "replacement stole or changed the admitted attempt")
                finally:
                    release.touch()
                stdout, stderr = replacement.communicate(timeout=20)
                require(replacement.returncode == 1, f"SDK did not report retry: {stderr!r}")
                second = json.loads(stdout)
        finally:
            release.touch()
        _, stderr = old.communicate(timeout=20)
        require(old.returncode == 1, f"retired worker did not record the failure: {stderr!r}")
    after_second = case.native()
    due = waiting(second, after_second, [DELAY, next_delay])
    require(after_second["accepted"] == original["accepted"], "replacement changed accepted input")
    wait_until_eligible(due, max_delay_ms=next_delay)

    case.place(4)
    final = case.report("resume")
    check_object(final["tasks"]["recover"], "json", case.cas)
    check_consumer(final["tasks"]["consumer"])
    require(all(final["tasks"][task] == first["tasks"][task] for task in ("producer", "independent")),
            "an already accepted branch ran again")
    settled = case.native()
    require(
        [(task, epoch, state, revision, slot) for task, epoch, state, _, revision, slot in settled["attempts"]]
        == [("consumer", 1, "accepted", 5, "worker_4"), ("independent", 1, "accepted", 1, "worker_0"),
            ("producer", 1, "accepted", 1, "worker_0"),
            ("recover", 1, "retry_failed", 1, "worker_0"), ("recover", 2, "retry_failed", 3, "worker_2"),
            ("recover", 3, "accepted", 5, "worker_4")],
        "attempt history crossed placement or retry budget",
    )
    require(settled["failures"] == after_second["failures"]
            and all(row in settled["accepted"] for row in original["accepted"])
            and (settled["pins"], settled["codec"]) == (original["pins"], original["codec"]),
            "settlement changed retained policy, codec, or accepted input")
    check_effects(case.cwd, {"producer": 1, "recover": 3, "consumer": 1, "independent": 1})
    case.authoring.remove()
    case.policy.unlink()
    case.cas.rename(case.cwd / "offline-cas")
    check_retry_discovery(case.flow, case.cwd, case.env, ["--db", case.db], settled, 5)
    require(case.report("inspect") == final and case.native() == settled,
            "source-free inspection changed settled evidence")
    read = [case.flow, "catalog", "ordinary-upstream", case.db]
    accepted = {task: (commit, digest) for task, _, commit, digest, _ in settled["accepted"]}
    [consumer] = [attempt for task, _, _, attempt, _, _ in settled["attempts"] if task == "consumer"]
    ancestry = json.loads(command(
        "offline retry ancestry", [*read, "consumer", consumer], case.cwd, case.env,
    ))["ancestry"]
    require(
        [(node["task"], node["commit"], node["outcome"]) for node in ancestry["nodes"]]
        == [(task, *accepted[task]) for task in ("consumer", "recover", "producer")],
        "ancestry did not follow the successful third attempt",
    )
    for task, _, state, attempt, _, _ in settled["attempts"]:
        if task == "recover" and state == "retry_failed":
            refused = subprocess.run([*read, task, attempt], cwd=case.cwd, env=case.env,
                                     capture_output=True, timeout=12)
            require(refused.returncode == 2 and not refused.stdout
                    and b"ORDINARY_ANCESTRY_UNAVAILABLE" in refused.stderr,
                    "classified failure selected the later accepted result")
    print("placed JSON retry: retained retry timing and original input across revisions 1–5")


def check_terminal(case, *, lost=False):
    case.place()
    if lost:
        out = command("lost worker", case.args("run"), case.cwd, case.env, code=2)
        require(not out, "lost worker reported a definitive outcome")
    else:
        case.report("run", code=1)
    case.place(1)
    after = case.report("resume", code=1)
    tasks = after["tasks"]
    require(tasks["recover"]["status"] == ("held" if lost else "failed")
            and tasks["consumer"] == {"status": "blocked"}, "failure became retryable")
    native = case.native()
    require(not native["failures"]
            and len([a for a in native["attempts"] if a[0] == "recover"]) == 1,
            "loss or undeclared retry gained a new attempt")
    require([row[0] for row in native["accepted"]] == (["producer"] if lost else ["producer", "recover"]),
            "loss created acceptance or definitive failure was lost")
    check_effects(case.cwd, {"producer": 1, "recover": 1})
    print("placed JSON retry:", "expired loss stayed held" if lost else "no policy meant no retry")


def check_exhaustion(case, delay):
    case.place()
    first = case.report("run", code=1)
    eligible = waiting(first, case.native(), [delay])
    wait_until_eligible(eligible, max_delay_ms=delay)
    case.place(1)
    exhausted = case.report("resume", code=1)
    settled = case.native()
    require(exhausted["tasks"]["recover"]["status"] == "failed"
            and exhausted["tasks"]["consumer"] == {"status": "blocked"}, "retry did not exhaust")
    case.place(2)
    reopened = case.report("resume", code=1)
    after = case.native()
    require(reopened == {**exhausted, "placement_revision": 3}
            and {**after, "head": settled["head"], "workers": settled["workers"]} == settled,
            "replacement reset an exhausted budget")
    check_effects(case.cwd, {"producer": 1, "recover": 2})
    print("placed JSON retry: exhausted budget did not reopen")


def check(root, flow, python, env, *, yaml=False):
    retry = {"delay_ms": DELAY, "max_retries": 2} if yaml else RETRY
    check_replacement(Case(root / "replacement", flow, python, env, retry, CLASSIFIED,
                           independent=True, yaml=yaml))
    check_terminal(Case(root / "zero", flow, python, env, None, "    raise RetryTask()", yaml=yaml))
    delay = 1000
    check_exhaustion(Case(root / "exhausted", flow, python, env, {"delay_ms": delay},
                          "    raise RetryTask()", yaml=yaml), delay)
    check_terminal(Case(root / "loss", flow, python, env, retry, "    import os\n    os._exit(23)",
                        yaml=yaml), lost=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--yaml", action="store_true", help="declare the same DAG in YAML")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use Linux CPython compatible with the stock wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    with tempfile.TemporaryDirectory(prefix="rf-placed-json-retry-") as scratch:
        root = Path(scratch).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        check(root, flow, python, env, yaml=args.yaml)
    print(f"PASS installed ordinary placed JSON retry (SQLite, {'YAML' if args.yaml else 'Python'}): {wheel}")


if __name__ == "__main__":
    main()
