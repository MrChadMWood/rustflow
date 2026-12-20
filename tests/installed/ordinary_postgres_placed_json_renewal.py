"""Installed renewal and completion reply loss for placed PostgreSQL JSON."""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import monotonic, sleep

from ordinary_objects import check_consumer, check_object
from ordinary_postgres_placed_json_retry import (
    DELAY, Case, stable_after_replacement, waiting,
)
from ordinary_renewal import wait_for
from ordinary_rerun import check_effects
from ordinary_retry import now_ms, wait_until_eligible
from postgres_preview import (
    RENEWAL_EXCHANGE_BUDGET_S, ROOT, Journey, _hold_worker_commit_ready, require,
)
from preview_matrix import POSTGRES_IMAGE

LONG = """\
    if count == 1:
        raise RetryTask()
    from time import monotonic, sleep
    Path("started").touch()
    until = monotonic() + 55
    while not Path("release").exists():
        assert monotonic() < until
        sleep(0.02)
"""


def fence(case, task, epoch):
    return json.loads(case.journey.sql(case.name, f"""
        SELECT json_build_array(id, worker, epoch, placement_revision, deadline_ms, state)
        FROM flow_native_v1.attempt WHERE task = '{task}' AND epoch = {epoch}
    """))


def wait_past(at):
    remaining = at - now_ms()
    require(remaining <= 36000, "unexpected native lease range")
    sleep((max(0, remaining) + 125) / 1000)


def check_long(case):
    case.place()
    first = case.report("run", code=1)
    original = case.native()
    retry = waiting(first, original, DELAY)
    case.place(1)
    require(now_ms() < retry[-1], "fixture missed early retry replacement")
    early = case.report("resume", code=1)
    require(early == {**first, "placement_revision": 2}
            and stable_after_replacement(original, case.native()), "replacement rebased the retry")
    wait_until_eligible(retry[-1], max_delay_ms=DELAY)
    case.place(2)
    old = subprocess.Popen(case.args("resume"), cwd=case.cwd, env=case.env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    replacement = None
    try:
        wait_for((case.cwd / "started").exists, old, "long JSON body", 8)
        initial = fence(case, "recover", 2)
        require(initial[2:4] == [2, 3] and initial[-1] == "active", "wrong initial fence")
        previous = case.native()
        case.place(3)
        replacement = subprocess.Popen(case.args("resume"), cwd=case.cwd, env=case.env,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        wait_for(lambda: case.native()["head"] == 4, replacement, "replacement publication", 8)
        require(stable_after_replacement(previous, case.native()), "replacement stole the active attempt")
        wait_past(initial[-2])
        renewed = fence(case, "recover", 2)
        require(old.poll() is None and replacement.poll() is None and renewed[:4] == initial[:4]
                and now_ms() > initial[-2] and renewed[-2] > now_ms() and renewed[-1] == "active",
                "the same admitted JSON attempt did not survive its first lease")
        (case.cwd / "release").touch()
        _, error = old.communicate(timeout=8)
        require(old.returncode in (0, 1) and not error, "old fence could not accept after replacement")
        stdout, error = replacement.communicate(timeout=8)
        require(replacement.returncode == 0 and not error, "replacement did not consume the result")
        tasks = json.loads(stdout)["tasks"]
        check_object(tasks["recover"], "json", case.cas)
        check_consumer(tasks["consumer"])
        final = case.native()
        require(next(row for row in final["attempts"] if row[:2] == ["recover", 1]) == retry
                and final["pins"] == original["pins"]
                and next(row for row in final["accepted"] if row[0] == "producer") == original["accepted"][0]
                and fence(case, "recover", 2)[:4] == initial[:4]
                and next(row for row in final["accepted"] if row[0] == "recover")[1] == initial[0]
                and fence(case, "consumer", 1)[3] == 4, "acceptance or retry changed native authority")
        check_effects(case.cwd, {"producer": 1, "recover": 2, "consumer": 1})
    finally:
        (case.cwd / "release").touch()
        for proc in (old, replacement):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=5)
    print("Long JSON retry accepted on its original renewed fence; revision 4 consumed the exact result.", flush=True)


def staged_blob(case):
    [blob] = case.cas.glob("*/blob-*")
    return blob


def proxy_run(case, address, code, *, error=None):
    return case.journey.command(
        "placed JSON acceptance exchange", case.args("run"), cwd=case.cwd,
        env=case.journey.flow_env(case.name, address=f"host='{address}'"),
        code=code, timeout=10, error=error,
    )


def check_applied_ack(case):
    case.place()
    offline = case.cwd / "offline"
    moved = []

    def remove_bytes():
        blob = staged_blob(case)
        blob.rename(offline)
        moved.append(blob)

    try:
        with _hold_worker_commit_ready(
            case.journey, "acceptance", route="json", commit_number=4, before_reply=remove_bytes,
        ) as (address, ready, retired):
            first = json.loads(proxy_run(case, address, 1))
            require(ready.is_set() and retired.wait(1) and offline.exists(),
                    "the exact receipt was not read after a withheld ACK and absent CAS bytes")
            require(first["tasks"]["producer"]["status"] == "succeeded"
                    and first["tasks"]["recover"] == {"status": "pending"}, "readback did not retire the owner")
    finally:
        if moved:
            offline.rename(moved[0])
    original = case.native()["accepted"]
    require(len(original) == 1 and original[0][0] == "producer", "readback added a result")
    check_object(first["tasks"]["producer"], "json", case.cas)
    case.place(1)
    complete = case.report("resume")
    check_consumer(complete["tasks"]["consumer"])
    require(next(row for row in case.native()["accepted"] if row[0] == "producer") == original[0],
            "replacement changed the reconciled outcome")
    check_effects(case.cwd, {"producer": 1, "recover": 1, "consumer": 1})
    print("Applied object completion ACK loss resolved by the original receipt without CAS access.", flush=True)


def check_bad_bytes(case, corrupt):
    case.place()

    def alter():
        blob = staged_blob(case)
        if corrupt:
            exact = blob.read_bytes()
            substitute = case.cwd / "substitute"
            substitute.write_bytes(b"!" + exact[1:])
            substitute.chmod(blob.stat().st_mode & 0o777)
            substitute.replace(blob)
        else:
            blob.unlink()

    # After the metadata preflight ACK, the final verification must read the
    # durable bytes again. The acceptance itself has not yet been submitted.
    with _hold_worker_commit_ready(
        case.journey, "acceptance", route="json", before_reply=alter, withhold=False,
    ) as (address, ready, _):
        report = json.loads(proxy_run(case, address, 1))
    producer = report["tasks"]["producer"]
    require(ready.is_set() and producer["status"] == "failed" and producer["stage"] == "output_write"
            and report["tasks"]["recover"] == {"status": "blocked"}
            and case.native()["accepted"][0][-1] is None, "bad staged bytes became an accepted object")
    check_effects(case.cwd, {"producer": 1})


def block_producer(case, seconds):
    text = case.source.read_text(encoding="utf-8")
    marker = '    record("producer")'
    require(text.count(marker) == 1, "expected one producer barrier insertion point")
    text = text.replace(marker, '''\
    record("producer")
    from time import monotonic, sleep
    until = monotonic() + %d
    while not Path("release").exists():
        assert monotonic() < until
        sleep(0.02)
''' % seconds, 1)
    case.source.write_text(text, encoding="utf-8")


def check_unconfirmed(case):
    block_producer(case, 15)
    case.place()
    with subprocess.Popen(case.args("run"), cwd=case.cwd, env=case.env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as old:
        try:
            wait_for((case.cwd / "producer.effect").exists, old, "producer body", 8)
            initial = fence(case, "producer", 1)
            # Fixture-owned SQL only. Make the acceptance exchange time out,
            # and ensure that the abandoned transaction cannot commit later.
            case.journey.sql(case.name, """
                CREATE FUNCTION public.fixture_defer_acceptance() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_sleep(3);
                    RAISE EXCEPTION 'fixture rollback';
                END $$;
                CREATE TRIGGER fixture_defer_acceptance BEFORE INSERT ON flow_native_v1.acceptance
                FOR EACH ROW EXECUTE FUNCTION public.fixture_defer_acceptance();
            """)
            (case.cwd / "release").touch()
            stdout, stderr = old.communicate(timeout=8)
            require(not stdout and old.returncode == 2 and b"completion not confirmed" in stderr,
                    "a missing original receipt was treated as an acknowledged outcome")
        finally:
            if old.poll() is None:
                old.kill()
                old.communicate(timeout=5)
    retained = fence(case, "producer", 1)
    require(retained[:-2] == initial[:-2] and retained[-2] >= initial[-2]
            and retained[-1] == initial[-1] and not case.native()["accepted"],
            "uncertain completion changed the original attempt")
    pin_sql = "SELECT preview_completion FROM flow_native_v1.attempt WHERE task = 'producer'"
    prepared = case.journey.sql(case.name, pin_sql).strip()
    require(prepared, "unconfirmed acceptance discarded the prepared envelope")
    wait_past(retained[-2])
    case.place(1)
    report = case.report("resume", code=1)
    final = case.native()
    require(report["tasks"]["producer"] == {"status": "held"}
            and report["tasks"]["recover"] == {"status": "blocked"}
            and not final["accepted"] and len(final["attempts"]) == 1
            and fence(case, "producer", 1) == [*retained[:-1], "held"],
            "expiration or replacement rearmed the unresolved object completion")
    check_effects(case.cwd, {"producer": 1})
    require(case.journey.sql(case.name, pin_sql).strip() == prepared,
            "reopening the held attempt changed its original envelope")
    print("Unconfirmed object completion with no exact receipt expired into the original hold.", flush=True)


def check_lost_renewal(case):
    block_producer(case, 25)
    case.place()
    with _hold_worker_commit_ready(case.journey, "renewal", route="json") as (address, ready, retired):
        with subprocess.Popen(
            case.args("run"), cwd=case.cwd,
            env=case.journey.flow_env(case.name, address=f"host='{address}'"),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        ) as old:
            try:
                wait_for((case.cwd / "producer.effect").exists, old, "JSON body", 8)
                original = fence(case, "producer", 1)
                wait_for(ready.is_set, old, "committed renewal", 13)
                withheld = monotonic()
                (case.cwd / "release").touch()
                # The runner joins its in-flight renewal before it may use the
                # body result, and that renewal waits out its bounded exchange
                # budget (LEASE_MS / 7 = 5 s) from its send, just before the
                # withheld ACK. A 5 s wait from here equalled that budget and
                # left only the commit and polling latency for runner teardown;
                # bound the exit by the budget plus a fixed teardown margin, as
                # the scalar renewal case does, instead of racing the budget.
                stdout, stderr = old.communicate(timeout=RENEWAL_EXCHANGE_BUDGET_S + 5)
                waited = monotonic() - withheld
                require(not stdout and old.returncode == 2
                        and b"worker authority could not be confirmed" in stderr
                        and retired.wait(1), "lost renewal ACK published a result")
            finally:
                if old.poll() is None:
                    old.kill()
                    old.communicate(timeout=5)
    renewed = fence(case, "producer", 1)
    require(renewed[:4] == original[:4] and renewed[-2] > original[-2]
            and renewed[-1] == "active" and not case.native()["accepted"],
            "lost reply changed the original fence or accepted a result")
    wait_past(renewed[-2])
    case.place(1)
    report = case.report("resume", code=1)
    retained = case.native()
    require(report["tasks"]["producer"] == {"status": "held"}
            and report["tasks"]["recover"] == {"status": "blocked"}
            and fence(case, "producer", 1) == [*renewed[:-1], "held"]
            and len(retained["attempts"]) == 1 and not retained["accepted"],
            "replacement repeated an attempt with unconfirmed renewal authority")
    check_effects(case.cwd, {"producer": 1})
    print("Unconfirmed renewal stopped publication and preserved the original hold "
          f"(runner exited {waited:.3f} s after the withheld ACK).", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    docker = shutil.which("docker")
    require(docker and sys.platform == "linux" and sys.implementation.name == "cpython"
            and wheel.suffix == ".whl" and not wheel.is_relative_to(ROOT),
            "use a compatible external wheel and cached local Docker image")
    with tempfile.TemporaryDirectory(prefix="rf-pg-json-renew-") as tmp:
        root = Path(tmp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        journey = Journey(root, Path(docker).resolve())
        journey.install(wheel)
        with journey.server(args.image) as version:
            with ThreadPoolExecutor(max_workers=2) as workers:
                long = workers.submit(check_long, Case(journey, "json_long", LONG))
                unknown = workers.submit(check_unconfirmed, Case(journey, "json_unknown", ""))
                check_applied_ack(Case(journey, "json_ack", "", retry=None))
                check_bad_bytes(Case(journey, "json_missing", "", retry=None), False)
                check_bad_bytes(Case(journey, "json_corrupt", "", retry=None), True)
                unknown.result()
                long.result()
                check_lost_renewal(Case(journey, "json_lost_renewal", "", retry=None))
    print(f"PASS installed placed PostgreSQL JSON renewal and readback (server_version_num={version}): {wheel}")


if __name__ == "__main__":
    main()
