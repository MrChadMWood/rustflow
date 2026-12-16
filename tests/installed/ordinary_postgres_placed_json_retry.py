"""Exercise fixed one-retry placement for installed PostgreSQL JSON v1."""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

from ordinary_objects import check_consumer, check_object
from ordinary_placed_json_retry import CLASSIFIED, TASKS, Authoring, check_retry_discovery
from ordinary_rerun import check_effects
from ordinary_resume import wait_for
from ordinary_retry import now_ms, wait_until_eligible
from postgres_preview import ROOT, Journey, require
from preview_matrix import POSTGRES_IMAGE, expected_postgres_major

DELAY = 7000
RETRY = {"delay_ms": DELAY}
SDK = """\
import json
import sys
from pathlib import Path
from flow_sdk.local import LocalRunIncomplete, resume

source, cas, placement, yaml = sys.argv[1:]
try:
    report = resume(source, postgres=True, artifact_root=cas, placement=json.loads(Path(placement).read_bytes()),
                    yaml=yaml or None)
except LocalRunIncomplete as error:
    print(json.dumps(error.report))
    sys.exit(1)
print(json.dumps(report))
"""


class Case:
    def __init__(self, journey, name, body, retry=RETRY, *, independent=False, yaml=False):
        self.journey, self.name = journey, name
        journey.sql("postgres", f"CREATE DATABASE {name}")
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source, self.cas, self.policy = (
            self.cwd / path for path in ("dag.py", "cas", "policy.json")
        )
        self.cas.mkdir(mode=0o700)
        self.env = journey.flow_env(name)
        self.authoring = Authoring(self.source, retry, body, independent=independent, yaml=yaml)
        self.tasks = (*TASKS, "independent") if independent else TASKS
        (self.cwd / "seed").write_text("original" * (80 * 1024), encoding="utf-8")

    def place(self, expected=None, *, qualified=True):
        value = {
            "profiles": {
                f"worker_{expected or 0}": {"capabilities": ["json"] if qualified else []}
            },
            "requires": {name: ["json"] for name in self.tasks},
        }
        if expected is not None:
            value["expected_revision"] = expected
        self.policy.write_text(json.dumps(value), encoding="utf-8")

    def args(self, action):
        if action == "inspect":
            return [self.journey.flow, action, "--postgres"]
        return [self.journey.flow, action, self.source, "--postgres",
                "--artifact-root", self.cas, "--placement", self.policy, *self.authoring.args()]

    def report(self, action, *, code=0):
        return json.loads(self.journey.command(
            action, self.args(action), cwd=self.cwd, env=self.env, code=code,
        ))

    def refuse(self, action, error):
        require(not self.journey.command(
            action, self.args(action), cwd=self.cwd, env=self.env, code=2, error=error,
        ), "refusal emitted a task report")

    def native(self):
        # One read-only statement; omit renewable lease clocks.
        return json.loads(self.journey.sql(self.name, """
            SELECT json_build_object(
                'head', (SELECT revision FROM flow_native_v1.placement_head WHERE singleton),
                'workers', ARRAY(SELECT json_build_array(logical_id, incarnation)
                    FROM flow_native_v1.worker ORDER BY logical_id),
                'pins', ARRAY(SELECT json_build_array(task, definition, inputs, output_contract,
                          placement, ordinary_retry_delay_ms)
                    FROM flow_native_v1.invocation ORDER BY task),
                'codec', (SELECT json_build_array(revision, digest, plan)
                    FROM flow_native_v1.preview_object_plan WHERE singleton),
                'attempts', ARRAY(SELECT json_build_array(a.task, a.epoch, a.state, a.id,
                          a.placement_revision, w.logical_id, a.retry_recorded_ms, a.retry_eligible_ms)
                    FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker
                    ORDER BY a.task, a.epoch),
                'accepted', ARRAY(SELECT json_build_array(task, attempt, commit_id, outcome, bundle)
                    FROM flow_native_v1.acceptance ORDER BY task))
        """).strip())


def stable_after_replacement(before, after):
    return {**after, "head": before["head"], "workers": before["workers"]} == before


def waiting(report, state, delay, *, accepted=("producer",)):
    [failure] = [row for row in state["attempts"] if row[2] == "retry_scheduled"]
    require(failure[:3] == ["recover", 1, "retry_scheduled"]
            and failure[-1] - failure[-2] == delay, "changed retry decision")
    require(report["tasks"]["recover"] == {"status": "retry_waiting", "eligible_at_ms": failure[-1]}
            and report["tasks"]["consumer"] == {"status": "pending"}, "invalid pending report")
    require(tuple(row[0] for row in state["accepted"]) == accepted, "unexpected accepted results")
    return failure


def check_replacement(case):
    case.place(qualified=False)
    case.refuse("run", "impossible configuration")
    case.place()
    case.authoring.write({**RETRY, "max_retries": 2})
    case.refuse("run", "fixed one-retry policy")
    require(case.journey.sql(case.name, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t"
            and not list(case.cas.iterdir()), "fresh refusal wrote state")
    case.authoring.write(RETRY)

    release = case.cwd / "release"
    with subprocess.Popen(case.args("run"), cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as old:
        try:
            wait_for(case.cwd / "started", old)
            first = case.report("inspect")
            before = case.native()
            original = next(row for row in before["attempts"] if row[0] == "recover")
            require(original[1:3] == [1, "active"] and original[4:6] == [1, "worker_0"],
                    "wrong original admission")
            blob = check_object(first["tasks"]["producer"], "json", case.cas)
            require(first["tasks"]["independent"]["status"] == "succeeded"
                    and first["tasks"]["independent"]["value"] is None,
                    "independent branch did not complete")
            case.place(1)
            sdk = [case.journey.flow.with_name("python"), "-I", "-c", SDK,
                   case.source, case.cas, case.policy, case.authoring.manifest or ""]
            with subprocess.Popen(sdk, cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as replacement:
                try:
                    deadline = monotonic() + 8
                    while case.report("inspect")["placement_revision"] != 2:
                        require(replacement.poll() is None and monotonic() < deadline,
                                "replacement did not publish")
                        sleep(0.02)
                    require(stable_after_replacement(before, case.native()),
                            "replacement changed an admitted attempt or accepted input")
                finally:
                    release.touch()
                stdout, stderr = replacement.communicate(timeout=15)
                require(replacement.returncode == 1, f"SDK did not report a waiting retry: {stderr!r}")
                current = json.loads(stdout)
        finally:
            release.touch()
        _, stderr = old.communicate(timeout=15)
        require(old.returncode == 1, f"retired worker did not record the classified failure: {stderr!r}")

    pending = case.native()
    failure = waiting(current, pending, DELAY, accepted=("independent", "producer"))
    due = failure[-1]
    require(failure[3:6] == original[3:6] and pending["accepted"] == before["accepted"],
            "retry or input was rebound")
    case.place(2, qualified=False)
    case.refuse("resume", "impossible configuration")
    case.place(1)
    case.refuse("resume", "could not confirm placement activation")
    case.place(2)
    case.authoring.refuse_drift(case, "could not confirm placement activation")
    backup = case.cwd / "original-object"
    blob.rename(backup)
    try:
        case.refuse("resume", "verified bytes in a trusted root")
        exact = backup.read_bytes()
        blob.write_bytes(bytes([exact[0] ^ 1]) + exact[1:])
        blob.chmod(0o400)
        case.refuse("resume", "verified bytes in a trusted root")
    finally:
        backup.replace(blob)
    require(case.native() == pending, "refused changes replaced policy or retry history")
    check_effects(case.cwd, {"producer": 1, "recover": 1, "independent": 1})
    replacement_seed = case.cwd / "next-seed"
    replacement_seed.write_text("wrong if recomputed", encoding="utf-8")
    replacement_seed.replace(case.cwd / "seed")
    require(now_ms() < due, "early replacement missed the delay")
    early = case.report("resume", code=1)
    require(early == {**current, "placement_revision": 3}
            and stable_after_replacement(pending, case.native()), "early replacement changed retry timing")
    wait_until_eligible(due, max_delay_ms=DELAY)

    case.place(3)
    final = case.report("resume")
    check_object(final["tasks"]["recover"], "json", case.cas)
    check_consumer(final["tasks"]["consumer"])
    require(all(final["tasks"][task] == first["tasks"][task] for task in ("producer", "independent")),
            "an already accepted branch ran again")
    settled = case.native()
    attempts = {(row[0], row[1]): row for row in settled["attempts"]}
    retry = attempts["recover", 2]
    require(len(attempts) == 5 and attempts["recover", 1] == failure
            and retry[2] == "complete" and retry[4:6] == [4, "worker_3"]
            and all(attempts[row[0], row[1]] == row for row in before["attempts"] if row[0] != "recover")
            and all(row in settled["accepted"] for row in before["accepted"])
            and settled["pins"] == before["pins"] and settled["codec"] == before["codec"],
            "success revised the policy, initial receipt or native retry history")
    check_effects(case.cwd, {"producer": 1, "recover": 2, "consumer": 1, "independent": 1})
    case.authoring.remove()
    case.policy.unlink()
    case.cas.rename(case.cwd / "offline-cas")
    check_retry_discovery(case.journey.flow, case.cwd, case.env, ["--postgres"], settled, 4)
    require(case.report("inspect") == final and case.native() == settled,
            "source-free read changed accepted evidence")
    print("PostgreSQL placed JSON retry: original fence, eligibility and input survived revisions 1–4")


def check_exhaustion(case):
    case.place()
    first = case.report("run", code=1)
    due = waiting(first, case.native(), 1000)[-1]
    wait_until_eligible(due, max_delay_ms=1000)
    case.place(1)
    terminal = case.report("resume", code=1)
    require(terminal["tasks"]["recover"]["status"] == "failed"
            and terminal["tasks"]["consumer"] == {"status": "blocked"}, "retry did not exhaust")
    settled = case.native()
    case.place(2)
    reopened = case.report("resume", code=1)
    require(reopened == {**terminal, "placement_revision": 3}
            and stable_after_replacement(settled, case.native()), "replacement reopened exhausted budget")
    check_effects(case.cwd, {"producer": 1, "recover": 2})
    print("PostgreSQL placed JSON retry: exhausted budget did not reopen")


def check_loss(case):
    case.place()
    require(not case.journey.command(
        "lost worker", case.args("run"), cwd=case.cwd, env=case.env, code=2,
    ), "unknown loss emitted a definitive report")
    case.place(1)
    tasks = case.report("resume", code=1)["tasks"]
    retained = case.native()
    require(tasks["recover"] == {"status": "held"} and tasks["consumer"] == {"status": "blocked"}
            and [a[:2] for a in retained["attempts"]] == [["producer", 1], ["recover", 1]]
            and all(a[-2:] == [None, None] for a in retained["attempts"])
            and [a[0] for a in retained["accepted"]] == ["producer"], "unknown loss granted a retry")
    check_effects(case.cwd, {"producer": 1, "recover": 1})
    print("PostgreSQL placed JSON retry: unknown loss stayed held")


def check(journey, *, yaml=False):
    body = CLASSIFIED.replace("if count == 2:", "if count == 1:").replace(
        "if count <= 2:", "if count == 1:",
    )
    check_replacement(Case(journey, "pg_retry_replace", body, independent=True, yaml=yaml))
    check_exhaustion(Case(journey, "pg_retry_exhausted", "    raise RetryTask()", {"delay_ms": 1000},
                          yaml=yaml))
    check_loss(Case(journey, "pg_retry_loss", "    import os\n    os._exit(23)", yaml=yaml))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--yaml", action="store_true", help="declare the same DAG in YAML")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    docker = shutil.which("docker")
    if not docker or sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use compatible Linux CPython and Docker with a cached PostgreSQL image")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-pg-retry-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        journey = Journey(root, Path(docker).resolve())
        journey.install(wheel)
        image = journey.command(
            "require cached PostgreSQL image",
            [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "--", args.image],
        ).strip()
        require(image.startswith("sha256:"), "expected a cached image ID")
        with journey.server(image, expected_major=expected_postgres_major()) as version:
            check(journey, yaml=args.yaml)
    print(f"PASS installed placed PostgreSQL JSON retry ({'YAML' if args.yaml else 'Python'}, "
          f"server_version_num={version}): {wheel}")


if __name__ == "__main__":
    main()
