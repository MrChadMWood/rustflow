"""R32-E: resume a large bounded backfill from its retained expansion.

Maintained selector: ``daily_backfill_large_resume``. See
docs/development/scopes/store.md#large-campaign-resume-r32-e.

An installed SQLite UTC daily campaign over hundreds or thousands of days
(704 by default, eleven request pages; the scale tier runs 4,096) runs through
the public ``rflow backfill`` commands. Registration
creates no per-day rows; request pages are accepted lazily, at most one page
beyond the bounded staging window. Every command is a fresh process that
resumes from the durable position alone.

The operator process is lost (SIGKILL) at each crash point:

* waiting for the writer before accepting a request page, a stage or an apply
  (a test transaction holds ``BEGIN IMMEDIATE``): nothing is retained;
* after the commit of a request page, a stage and an apply, before the reply
  (an ``LD_PRELOAD`` shim sends SIGKILL to ``flow-local`` at its first write to
  standard output, which follows the commit): the work is retained, and a
  resumed command replays it.

At every crash point and at the end the journey checks that the retained
expansion is never regenerated or deleted: the immutable request intents
(position, key and payload), page evaluations and accepted stage rows observed
before the crash are an exact prefix of those afterwards. The accepted pages
never exceed the settled prefix plus the staging window and one page. A
mid-campaign re-provision of the same profile replays the original
registration without change, and
paged inspection still lists every historical member with its original
receipt after the campaign settles.

Independent work in the same native store keeps progressing: an unrelated
source capture commits every 512 days and while the campaign's staging window
is full and its next day waits, without changing the campaign.

The fault days are fixed (192, 291, 320, 388, 448, 485 and 582) and the
re-provision falls on the middle day, so any campaign of at least 704 days
reaches every fault and the day-512 capture; the journey asserts that each of
them fired.
"""

import argparse
import json
import os
import signal
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

from daily_backfill_campaign import digest, private, write_source
from local_preview import require
from ordinary_retry import install_sqlite_venv

FIRST = 20_000
PAGE = 64
WINDOW = 8
SPACING = 97  # every 97th day is nonempty
# Day index -> fault injected before settling that day. The middle day of the
# campaign is re-provisioned as well (see faults()).
FAULTS = {
    PAGE * 3: "queue-before",
    PAGE * 7: "queue-after",
    SPACING * 3: "stage-after",
    SPACING * 4: "apply-after",
    SPACING * 5: "stage-before",
    SPACING * 6: "apply-before",
    PAGE * 5: "saturate",
}
FAULTS_DAY = {fault: day for day, fault in FAULTS.items()}
CAPTURE_EVERY = 512
# The smallest campaign that reaches every fault day and the first interleaved
# capture after day 0, with the re-provision on a day of its own.
MIN_DAYS = 704


def faults(days):
    """Every injected fault of a campaign of ``days`` days, by day index."""
    middle = days // 2
    if middle in FAULTS:
        raise ValueError(f"the re-provision day {middle} collides with a fault")
    return {day: fault for day, fault in {**FAULTS, middle: "reprovision"}.items() if day < days}
KILL_SHIM = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <unistd.h>
/* SIGKILL flow-local at its first write to standard output (its reply). */
static int armed = -1;
static void gate(int fd) {
    if (fd != 1) return;
    if (armed < 0) {
        char exe[512];
        ssize_t n = readlink("/proc/self/exe", exe, sizeof exe - 1);
        armed = 0;
        if (n > 0) { exe[n] = 0; armed = strstr(exe, "/flow-local") != NULL; }
    }
    if (armed) {
        const char *mark = getenv("RF_KILL_MARK");
        if (mark) { int f = open(mark, O_CREAT | O_WRONLY, 0600); if (f >= 0) close(f); }
        raise(SIGKILL);
    }
}
ssize_t write(int fd, const void *buf, size_t n) {
    static ssize_t (*real)(int, const void *, size_t);
    if (!real) real = dlsym(RTLD_NEXT, "write");
    gate(fd);
    return real(fd, buf, n);
}
ssize_t writev(int fd, const struct iovec *iov, int count) {
    static ssize_t (*real)(int, const struct iovec *, int);
    if (!real) real = dlsym(RTLD_NEXT, "writev");
    gate(fd);
    return real(fd, iov, count);
}
"""


class Campaign:
    def __init__(self, root, flow, env, days):
        self.root, self.flow, self.env, self.days = root, flow, env, days
        self.profile = root / "profile.json"
        self.db = root / "campaign" / "native.sqlite"
        self.destination = root / "target.sqlite"
        self.crashes = []
        self.captures = []
        self.fired = []  # (day index, fault) in the order they were injected
        shim = root / "kill-on-reply.so"
        source = root / "kill-on-reply.c"
        source.write_text(KILL_SHIM)
        subprocess.run(["cc", "-shared", "-fPIC", "-O2", "-o", shim, source, "-ldl"], check=True)
        self.shim = shim

    # ------------------------------------------------------------ commands
    def command(self, *args, refused=False, env=None):
        result = subprocess.run([self.flow, *map(str, args)], cwd=self.root, env=env or self.env,
                                capture_output=True, check=False, timeout=120)
        if refused:
            require(result.returncode != 0 and not result.stdout, (args, result.stdout))
            return result.stderr.decode()
        require(result.returncode == 0, f"{args}: {result.stderr.decode()}")
        return json.loads(result.stdout)

    def call(self, operation, *args, **kwargs):
        return self.command("backfill", operation, self.profile, *args, **kwargs)

    def position(self):
        return self.call("inspect")["position"]

    # ------------------------------------------------------------- evidence
    def retained(self):
        """Immutable retained expansion: request intents, page evaluations, accepted stages."""
        with closing(sqlite3.connect(f"{self.db.as_uri()}?mode=ro", uri=True)) as conn:
            intents = conn.execute(
                "SELECT position, request_key, hex(payload) FROM trigger_request_intent "
                "WHERE trigger_key LIKE 'daily-backfill-v1:%' ORDER BY position").fetchall()
            evaluations = conn.execute(
                "SELECT revision, evaluation_id, hex(cursor) FROM trigger_evaluation "
                "WHERE trigger_key LIKE 'daily-backfill-v1:%' ORDER BY revision").fetchall()
            stages = conn.execute(
                "SELECT member_index, run, stage_commit FROM daily_campaign_stage "
                "WHERE stage_commit IS NOT NULL ORDER BY member_index").fetchall()
            applies = conn.execute(
                "SELECT member_index, run FROM daily_campaign_apply ORDER BY member_index").fetchall()
            settled = conn.execute("SELECT settled_prefix FROM daily_campaign").fetchone()[0]
        return {"intents": intents, "evaluations": evaluations, "stages": stages,
                "applies": applies, "settled": settled}

    def independent(self, label):
        """Commit one capture of an unrelated source in the same native store."""
        revision = len(self.captures)
        batch = self.root / f"independent-{revision}.json"
        private(batch, json.dumps({"seq": revision, "label": label}).encode())
        pin = digest(f"independent-cursor-{revision + 1}".encode())
        fixed = digest(b"independent-feed-v1")
        before = self.retained()
        started = monotonic()
        receipt = self.command("capture", "record", self.root / "campaign", "independent-feed",
                               "--expect-revision", revision, "--cursor", pin, "--window", fixed,
                               "--schema", fixed, "--batch", batch)
        elapsed = monotonic() - started
        require(receipt["status"] == "accepted" and receipt["revision"] == revision + 1, receipt)
        require(self.retained() == before, f"{label}: independent capture changed the campaign")
        self.captures.append({"label": label, "revision": receipt["revision"], "elapsed_s": round(elapsed, 3)})

    def check_prefix(self, before, after, label):
        for name in ("intents", "evaluations", "stages", "applies"):
            require(after[name][:len(before[name])] == before[name],
                    f"{label}: retained {name} were rewritten or deleted")
        require(after["settled"] >= before["settled"], f"{label}: settled prefix moved back")
        require(len(after["intents"]) <= after["settled"] + WINDOW + PAGE,
                f"{label}: {len(after['intents'])} intents exceed the bounded expansion "
                f"at settled {after['settled']}")
        require(len(after["intents"]) == min(self.days, PAGE * len(after["evaluations"])),
                f"{label}: intents and accepted pages disagree")

    # --------------------------------------------------------------- faults
    def lost_waiting(self, operation, *args, label):
        """SIGKILL the operator while it waits for the native writer lock."""
        before = self.retained()
        with closing(sqlite3.connect(self.db, timeout=0)) as guard:
            guard.execute("BEGIN IMMEDIATE")
            proc = subprocess.Popen([self.flow, "backfill", operation, self.profile, *map(str, args)],
                                    cwd=self.root, env=self.env, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, start_new_session=True)
            sleep(0.6)
            require(proc.poll() is None, f"{label}: the operator did not wait for the writer")
            os.killpg(proc.pid, signal.SIGKILL)
            out, _ = proc.communicate(timeout=10)
            guard.rollback()
        require(proc.returncode == -signal.SIGKILL and not out, f"{label}: operator was not lost")
        after = self.retained()
        require(after == before, f"{label}: a write lost before acceptance left state")
        self.crashes.append({"label": label, "point": "before-acceptance", "operation": operation,
                             "retained_intents": len(after["intents"])})
        return after

    def lost_after_commit(self, operation, *args, label):
        """SIGKILL flow-local at its reply, after its native commit."""
        before = self.retained()
        mark = self.root / f"killed-{len(self.crashes)}"
        env = {**self.env, "LD_PRELOAD": str(self.shim), "RF_KILL_MARK": str(mark)}
        result = subprocess.run([self.flow, "backfill", operation, self.profile, *map(str, args)],
                                cwd=self.root, env=env, capture_output=True, check=False, timeout=120)
        require(mark.exists() and result.returncode != 0 and not result.stdout,
                f"{label}: flow-local was not lost at its reply: {result.returncode} {result.stderr}")
        after = self.retained()
        self.check_prefix(before, after, label)
        require(after != before, f"{label}: the committed work was not retained")
        self.crashes.append({"label": label, "point": "after-commit", "operation": operation,
                             "retained_intents": len(after["intents"])})
        return before, after

    # ------------------------------------------------------------ journey
    def provision(self):
        daily_rows = [[] for _ in range(self.days)]
        for index in range(0, self.days, SPACING):
            daily_rows[index] = [(f"order:{index % 7}", index), (f"day:{index}", 1)]
        source = self.root / "source"
        snapshot = write_source(source, range(FIRST, FIRST + self.days), daily_rows)
        self.nonempty = {index for index, rows in enumerate(daily_rows) if rows}
        space = self.command("capture", "init", self.root / "campaign")
        identity = self.command("backfill", "init-target", self.destination)["identity"]
        options = {
            "workspace": str(self.root / "campaign"), "source": str(source),
            "target_path": str(self.destination), "destination_identity": identity,
            "target_scope": {
                "namespace": space["namespace"], "consumer": "daily-merge", "target": "orders-table",
                "target_incarnation": "original", "generation": 1,
            },
            "campaign": {
                "version": 1, "name": "orders-history", "first_day": FIRST,
                "last_day": FIRST + self.days - 1, "source_snapshot": snapshot,
                "reprocessing": "all_selected", "ordering": "previous_day_from_scope_origin",
                "admission": {
                    "request_page_days": PAGE, "max_active_fetches": 2,
                    "max_unsettled_stage_days": WINDOW, "max_stage_bytes_per_day": 1 << 20,
                    "max_unsettled_stage_bytes": WINDOW << 20,
                },
            },
        }
        private(self.profile, json.dumps(options).encode())
        campaign = self.call("provision")
        require(campaign["requested"] == self.days, campaign)
        self.provisioned = campaign
        retained = self.retained()
        require(not retained["intents"] and not retained["evaluations"],
                "provision eagerly expanded the campaign")

    def settle(self, index):
        stage = self.call("stage", index)
        expected = "staged" if index in self.nonempty else "completed_empty"
        require(stage["status"] == expected, f"stage {index}: {stage}")
        applied = self.call("apply", index)
        require(applied["status"] == "settled", f"apply {index}: {applied}")
        return stage, applied

    def run(self):
        started = monotonic()
        self.provision()
        receipts = {}
        planned = faults(self.days)
        index, queued = 0, 0
        while index < self.days:
            fault = planned.get(index)
            if fault:
                self.fired.append((index, fault))
            if fault or queued == index:
                # The operator resumes from the durable position alone.
                position = self.position()
                require(position["settled_through"] == index, f"resume position {position} at {index}")
                queued = position["queued_through"]
            if queued == index:
                if fault == "queue-before":
                    self.lost_waiting("queue", label=f"queue page at day {index}")
                    fault = None
                if fault == "queue-after":
                    before, after = self.lost_after_commit("queue", label=f"queue page at day {index}")
                    require(len(after["intents"]) == len(before["intents"]) + min(PAGE, self.days - index),
                            "lost queue reply did not retain exactly one page")
                    fault = None
                else:
                    queued = self.call("queue")
                    require(queued["status"] == "queued", queued)
                queued = self.position()["queued_through"]
                require(queued == min(self.days, index + PAGE), "queue did not accept exactly the next page")
            if fault == "stage-after":
                self.lost_after_commit("stage", index, label=f"stage day {index}")
            elif fault == "stage-before":
                self.lost_waiting("stage", index, label=f"stage day {index}")
            elif fault == "reprovision":
                before = self.retained()
                require(self.call("provision") == self.provisioned and self.retained() == before,
                        "re-provisioning the same profile did not replay the original registration")
                self.crashes.append({"label": f"re-provision at day {index}", "point": "operator-restart",
                                     "retained_intents": len(before["intents"])})
            elif fault == "saturate":
                # Fill the bounded staging window: the next day waits, while
                # independent work in the same native store is still accepted.
                for day in range(index, index + WINDOW):
                    self.call("stage", day)
                require(self.call("stage", index + WINDOW) == {"status": "waiting"},
                        "the staging window did not bound campaign admission")
                self.independent(f"campaign window full at day {index}")
            if index % CAPTURE_EVERY == 0:
                self.independent(f"interleaved at day {index}")
            if fault in ("apply-after", "apply-before"):
                stage = self.call("stage", index)
                if fault == "apply-after":
                    self.lost_after_commit("apply", index, label=f"apply day {index}")
                else:
                    self.lost_waiting("apply", index, label=f"apply day {index}")
            stage, applied = self.settle(index)
            if index in self.nonempty or index % CAPTURE_EVERY == 0:
                receipts[index] = (stage, applied)
            index += 1
        # Every planned fault fired once, in day order, and left its record.
        require(self.fired == sorted(planned.items()),
                f"faults fired {self.fired}, planned {sorted(planned.items())}")
        recorded = [crash["label"] for crash in self.crashes]
        for day, fault in planned.items():
            label = {
                "queue-before": f"queue page at day {day}", "queue-after": f"queue page at day {day}",
                "stage-after": f"stage day {day}", "stage-before": f"stage day {day}",
                "apply-after": f"apply day {day}", "apply-before": f"apply day {day}",
                "reprovision": f"re-provision at day {day}",
            }.get(fault)
            if label:
                require(label in recorded, f"fault {fault} at day {day} left no crash record")
        captured = [capture["label"] for capture in self.captures]
        expected = [f"interleaved at day {day}" for day in range(0, self.days, CAPTURE_EVERY)]
        require([label for label in captured if label.startswith("interleaved")] == expected,
                f"interleaved captures {captured}")
        if "saturate" in planned.values():
            require(f"campaign window full at day {FAULTS_DAY['saturate']}" in captured,
                    f"no capture while the staging window was full: {captured}")
        final = self.retained()
        require(len(final["intents"]) == self.days and final["settled"] == self.days
                and len(final["evaluations"]) == -(-self.days // PAGE),
                f"final expansion {len(final['intents'])} intents, {len(final['evaluations'])} pages")
        require([row[0] for row in final["stages"]] == list(range(self.days)),
                "a historical member lost its accepted stage")
        # Every historical member is still listed with its original receipt.
        members, start = [], 0
        while start is not None:
            page = self.call("inspect", start)
            members.extend(page["members"])
            start = page["next"]
        require(len(members) == self.days, f"inspection listed {len(members)} members")
        for index, (stage, applied) in receipts.items():
            require(self.call("stage", index) == stage and self.call("apply", index) == applied,
                    f"day {index}: settled receipt did not replay")
            require(members[index]["stage_commit"] == stage["receipt"]["completion"]["commit"],
                    f"day {index}: inspection lost the original stage commit")
        with closing(sqlite3.connect(f"{self.destination.as_uri()}?mode=ro", uri=True)) as target:
            days = [row[0] for row in target.execute("SELECT day FROM target_receipt ORDER BY day")]
        require(days == [FIRST + index for index in sorted(self.nonempty)],
                f"destination operations {days}")
        checkpoint = self.command("capture", "checkpoint", self.root / "campaign", "independent-feed")
        require(checkpoint["revision"] == len(self.captures), checkpoint)
        return {
            "days": self.days, "page_days": PAGE, "stage_window": WINDOW,
            "pages": len(final["evaluations"]), "intents": len(final["intents"]),
            "nonempty_days": sorted(self.nonempty), "crash_points": self.crashes,
            "independent_captures": self.captures,
            "elapsed_s": round(monotonic() - started, 1),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--days", type=int, default=MIN_DAYS,
                        help=f"campaign size (default and minimum {MIN_DAYS}; the scale tier runs 4096)")
    parser.add_argument("--out", type=Path, help="file for the retained JSON result")
    args = parser.parse_args()
    require(args.days >= MIN_DAYS or os.environ.get("RF_E_SMALL") == "1",
            f"use a campaign of at least {MIN_DAYS} days, which reaches every fault day")
    if args.days // 2 in FAULTS:
        parser.error(f"--days {args.days} puts the re-provision on fault day {args.days // 2}")
    if args.days >= MIN_DAYS:
        require(set(faults(args.days)) == {*FAULTS, args.days // 2}, "a fault day lies beyond the campaign")
    wheel = args.wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="rf-large-campaign-") as directory:
        root = Path(directory)
        flow, env = install_sqlite_venv(root, wheel)
        result = Campaign(root, flow, env, args.days).run()
    if args.out:
        args.out.write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps({key: value for key, value in result.items() if key != "nonempty_days"}, indent=1))
    print(f"PASS installed large campaign resumed {args.days} days from its retained expansion")


if __name__ == "__main__":
    main()
