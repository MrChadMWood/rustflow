"""Exercise same-slot registration and restart through the installed console."""

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

from ordinary_placement import (
    Case,
    INITIAL,
    VALUES,
    check_stale_claim,
    discover,
    policy,
    require,
    successful,
)
from ordinary_resume import wait_for
from ordinary_rerun import install
from postgres_preview import Journey


def check_registration(case):
    # Make b_routed ready only after the old primary's admitted attempt drains.
    source = case.exact.replace(
        b"@task\ndef b_routed", b'@task(after=["a_held"])\ndef b_routed'
    )
    require(source != case.exact, "fixture lost the successor dependency")
    case.source.write_bytes(source)
    initial = policy()
    case.set_policy(initial)

    def head():
        return json.loads(discover(case, "c_capped"))

    def workers(report):
        roster = {
            worker["worker_slot"]: worker["worker_incarnation"]
            for worker in report["current_workers"]
        }
        require(
            len(report["current_workers"]) == len(roster) == 2
            and roster.keys() == {"primary", "peer"}
            and len(set(roster.values())) == 2,
            f"expected one current incarnation per online slot: {roster}",
        )
        return roster

    def receipts():
        if case.pg:
            return case.rows(
                "SELECT task, attempt, commit_id, outcome FROM flow_native_v1.acceptance ORDER BY task"
            )
        return case.rows(
            "SELECT r.task, a.id, r.commit_id, r.digest FROM accepted r "
            "JOIN attempt a USING (run, revision, task, epoch) ORDER BY r.task"
        )

    def registrations():
        return case.rows(
            f"SELECT logical_id, incarnation FROM {case.schema}worker ORDER BY logical_id, incarnation"
        )

    def inspect_pair(report, task, worker, *selector):
        target = report["invocation"]
        return json.loads(case.run(
            f"inspect placement for {task} and exact worker",
            [case.journey.flow, "inspect-placement", target["run"], target["revision"],
             task, worker, *case.storage, *selector],
        ))

    def unclaimed(report):
        require(
            not report["attempts"] and case.rows(
                f"SELECT task, epoch, state FROM {case.schema}invocation WHERE task = 'c_capped'"
            ) == [("c_capped", "0" if case.pg else 0, "ready")],
            "the ready write task consumed a claim without an accepted capability",
        )

    offline = policy()
    offline["profiles"]["primary"]["capabilities"] = []
    offline.update(expected_revision=1, retain_offline=True)

    with case.live(case.cli("run")) as old:
        wait_for(case.cwd / "a_held.effect", old)
        wait_for(case.cwd / "d_peer.effect", old)
        deadline = monotonic() + 5
        while not (before := receipts()):
            require(monotonic() < deadline, "independent receipt did not commit")
            sleep(0.02)
        require([row[0] for row in before] == ["d_peer"], "unexpected receipt before drain")
        admitted = {row[0]: row for row in case.attempts()}
        first = head()
        original = workers(first)
        require(
            first["placement_revision"] == 1
            and first["compatible_registered_workers"] == [original["primary"]]
            and set(admitted) == {"a_held", "d_peer"}
            and admitted["a_held"][2:6] == (original["primary"], "primary", 1, 1),
            "initial claim and accepted capabilities disagree with the original roster",
        )
        unclaimed(first)

        old_rows = registrations()
        case.run("second fresh launch naming the active slots", case.cli("run"), codes=(2,))
        require(
            head() == first and registrations() == old_rows
            and case.attempts() == list(admitted.values()) and receipts() == before,
            "duplicate fresh launch changed the live roster, attempts, or receipts",
        )
        case.effects(admitted)

        case.set_policy(offline)
        with case.live(case.cli("resume")) as replacement:
            deadline = monotonic() + 8
            while (changed := head())["placement_revision"] == 1:
                require(monotonic() < deadline, "replacement did not publish the new roster")
                if replacement.poll() is not None:
                    case.result("replacement before publication", replacement)
                    raise AssertionError("replacement exited before publication")
                sleep(0.02)
            current = workers(changed)
            require(
                changed["placement_revision"] == 2
                and set(original.values()).isdisjoint(current.values())
                and set(registrations()) == set(old_rows) | set(current.items())
                and changed["invocation"] == first["invocation"]
                and changed["compatible_registered_workers"] == []
                and changed["offline_profiles"] == [
                    {"worker_slot": "replacement", "compatible": True, "reasons": []}
                ],
                "replacement failed to install fresh incarnations or remove the write capability",
            )
            unclaimed(changed)
            stale = inspect_pair(changed, "c_capped", original["primary"])
            denied = inspect_pair(changed, "c_capped", current["primary"])
            historical = inspect_pair(
                changed, "a_held", original["primary"], "--attempt-epoch", "1"
            )
            require(
                stale["policy"] == {"status": "denied", "code": "worker_not_accepted"}
                and denied["policy"] == {
                    "status": "denied", "code": "incompatible",
                    "reasons": [{"code": "missing_capability", "capability": "write"}],
                }
                and historical["policy"] == {"status": "compatible"}
                and historical["placement_revision"] == 1,
                "current and admitted authority were confused after replacement",
            )
            new_rows = registrations()
            case.run(
                "second replacement using the same expected revision",
                case.cli("resume"), codes=(2,), error="could not confirm placement activation",
            )
            require(
                head() == changed and registrations() == new_rows
                and case.attempts() == list(admitted.values()) and receipts() == before,
                "stale replacement left a worker, advanced a fence, or changed a receipt",
            )
            case.effects(admitted)
            case.release.touch()
            partial = json.loads(case.result("same-slot replacement drains", replacement, (1,)))
            case.result("superseded original drains", old, (1,))

    old_attempts = {row[0]: row for row in case.attempts()}
    retained = receipts()
    require(
        partial == json.loads(case.inspect()) and partial["placement_revision"] == 2
        and partial["tasks"]["a_held"]["value"] == VALUES["a_held"]
        and partial["tasks"]["b_routed"]["status"] == "succeeded"
        and partial["tasks"]["c_capped"] == {"status": "pending"}
        and set(old_attempts) == {"a_held", "b_routed", "d_peer"}
        and old_attempts["a_held"][:-1] == admitted["a_held"][:-1]
        and old_attempts["d_peer"] == admitted["d_peer"]
        and old_attempts["b_routed"][2:6] == (current["primary"], "primary", 1, 2)
        and {row[:2] for row in retained} == {
            (task, row[1]) for task, row in old_attempts.items()
        }
        and before[0] in retained,
        "drain lost original receipts or let the incumbent admit a successor",
    )
    unclaimed(head())
    case.effects(old_attempts)

    # Both commands and their workers have stopped. Reopen with a fresh roster
    # that accepts a write-capable peer; the former primary still cannot claim c.
    restart = policy()
    restart["profiles"]["primary"]["capabilities"] = []
    restart["profiles"]["peer"]["capabilities"].append("write")
    case.set_policy(restart | {"expected_revision": 2})
    output = case.run("restart stopped placement", case.cli("resume"))
    final = successful(
        case, output, 3, INITIAL | {"c_capped": "peer"},
        {"a_held": 1, "d_peer": 1, "b_routed": 2, "c_capped": 3, "e_joined": 3},
    )
    case.source.unlink()
    case.config.unlink()
    stopped = head()
    restarted = workers(stopped)
    require(
        set(restarted.values()).isdisjoint(worker for _, worker in new_rows)
        and set(registrations()) == set(new_rows) | set(restarted.items())
        and stopped["invocation"] == first["invocation"]
        and stopped["compatible_registered_workers"] == [restarted["peer"]]
        and final["c_capped"][2] == restarted["peer"]
        and all(final[task] == attempt for task, attempt in old_attempts.items())
        and set(retained).issubset(receipts())
        and json.loads(case.inspect()) == json.loads(output),
        "stopped restart reused an incarnation or changed original execution evidence",
    )
    print(
        "PASS revisions 1/2/3: duplicate refused; original attempt drained; "
        "same-slot successor admitted by the new incarnation; "
        "write task stayed at epoch 0 until a restarted peer accepted it at epoch 1"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file():
        parser.error("provide an existing wheel for the running CPython version")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("Docker with a cached PostgreSQL image is required")
    with tempfile.TemporaryDirectory(prefix="rf-register-") as scratch:
        root = Path(scratch).resolve()
        journey = Journey(root, Path(docker).resolve() if docker else None)
        install(root, wheel, journey.env)
        if args.postgres:
            with journey.server(args.image, expected_major=16):
                check_registration(Case(journey, "worker_registration", True))
                check_stale_claim(Case(journey, "worker_registration_race", True),
                                  replacement_slot="original")
        else:
            check_registration(Case(journey, "worker_registration", False))
    print(f"PASS installed worker registration ({'PostgreSQL' if args.postgres else 'SQLite'}): {wheel}")


if __name__ == "__main__":
    sys.exit(main())
