"""R32-E on emulated independent hosts: schedule and sensor crash matrix.

Maintained selector: ``postgres-automation-independent-hosts``. See
docs/development/independent-host-emulation.md and
docs/development/scopes/store.md#automation-crash-matrix-on-independent-hosts-r32-e.

Run as an unprivileged user; the script re-executes itself in a private lab
namespace (see ``isolated_hosts.py``). One disposable PostgreSQL 16.4 server is
reachable only through the declared database-host address. Two worker hosts
install the exact wheel into their own private filesystem and share one
deployment through the same backend profile. Each has its own copy of the
capture workspace (its private local CAS); neither can reach the other.

Every crash is a whole-host SIGKILL (the kernel kills every process on the
host, including its database relay). A crashed node restarts as a fresh host
(new namespaces, address and PID 1) on the same retained disk, like a machine
that reboots, and reuses its installed wheel.

Database-side gates hold each crash point open without a product hook:

* *before acceptance*: a separate session holds the deployment row that every
  native write transaction shares. The node's write waits behind it, and the
  node is lost while it waits. Releasing the row lets the orphaned
  transaction run to its next client read, which fails, so it aborts.
* *after acceptance*: a deferred constraint trigger on the accepted row waits
  for an advisory lock at COMMIT. The node has sent COMMIT and waits for the
  reply when it is lost. Releasing the lock commits the transaction after the
  client is gone, so the reply is never received.

Schedule occurrence (one-day registrations for consecutive civil days):

1. node-a and node-b wake the same occurrence behind the held row. One
   evaluation is accepted; the other node receives its exact replay.
2. node-a is lost while its wake waits before acceptance: nothing is
   retained. node-b then accepts the occurrence.
3. node-a is lost after its wake commit was sent: the evaluation and its
   pending request are retained without a reply. node-b replays the original
   evaluation and admits and runs the one capture.
4. node-a is lost while its handoff waits before admission (before run
   dispatch): no run, task or attempt exists. node-b admits once.
5. node-a is lost after the admission commit (run created, not claimed).
   node-b finds the same logical run and executes it once; repeated handoffs
   on both nodes replay the original receipt.
5b. Both nodes hand off one accepted occurrence at once: one logical run and
   one attempt; the claim loser claims nothing and reports a definite
   outcome: the winner's receipt, or HANDOFF_ALREADY_CLAIMED (exit 7) while
   the winner is unsettled.

Sensor revision (ordered merge sensor over the captures):

6. node-a is lost while its sensor wake waits before acceptance; the head
   stays at revision 0 with no evaluation or intent.
7. node-a (restarted) and node-b evaluate the same revision and cut behind the
   held row: one evaluation and one request; the other is an exact replay.
8. node-b (the destination owner) is lost while its delivery waits before
   dispatch: no attempt. Restarted, it delivers once.
9. node-a is lost after the next revision's wake commit was sent; node-b
   replays it and delivers the retained request once.

Finally, all nodes are stopped and the database is unchanged over a quiet
interval (all-off: no automatic progress), and both restarted nodes recover
every accepted request and receipt by exact replay.
"""

import argparse
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import monotonic, sleep

from isolated_hosts import lab, reexec_in_lab
from local_preview import require

DB = "automation"
STREAM = "sample-orders-v1"
COLUMNS = [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]]
SCHEMA = None  # computed in main (needs digest)
FIRST_DAY = 20_000
GATE_KEY = 72_420_001
LOCK_HOLDER = "rf-e-gate-holder"


def digest(data):
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


class Session:
    """One interactive psql session in the database container (the fault gate)."""

    MARK = "__rf_e_done__"

    def __init__(self, pg):
        self.proc = subprocess.Popen(
            [*pg.docker, "exec", "-i", "--env", f"PGAPPNAME={LOCK_HOLDER}", pg.name, "psql",
             "-h", "/run/rustflow", "-U", "postgres", "-d", DB, "-XAtq", "-v", "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=pg.env,
        )
        self.pid = self.query("SELECT pg_backend_pid()")[0]

    def query(self, statement):
        self.proc.stdin.write(f"{statement};\n\\echo {self.MARK}\n")
        self.proc.stdin.flush()
        lines = []
        while (line := self.proc.stdout.readline()) != "":
            if line.strip() == self.MARK:
                return lines
            lines.append(line.rstrip("\n"))
        raise AssertionError(f"gate session ended: {self.proc.stderr.read()}")

    def close(self):
        if self.proc.poll() is None:
            self.proc.stdin.close()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


class Journey:
    def __init__(self, pg, world, wheel, out):
        self.pg, self.world, self.wheel, self.out = pg, world, wheel, out
        self.hosts = {}
        self.index = 0
        self.timeline = []
        for name in ("node-a", "node-b"):
            self.hosts[name] = self.new_host(name)
        self.record("isolation", world.isolation_report())
        for host in self.hosts.values():
            host.install(wheel)
            for sub in ("plans", "snapshots"):
                (host.dir / sub).mkdir(mode=0o700)

    # ---------------------------------------------------------------- hosts
    def new_host(self, name):
        host = self.world.worker_host(f"{name}-{self.index}" if self.index > 1 else name, self.index,
                                      own_root=True, socket_relay=True)
        self.index += 1
        return host

    def lose(self, name):
        """SIGKILL every process on the host (its PID 1 included)."""
        host = self.hosts[name]
        host.kill()
        self.log(f"{name} ({host.name}) lost: SIGKILL to its PID 1 and every process on it")

    def restart(self, name):
        """Boot a fresh host on the lost host's retained disk."""
        old = self.hosts[name]
        require(not old.alive, f"{name} is still running")
        new = self.new_host(name)
        for entry in old.dir.iterdir():
            if entry.name != "pg":  # the old host's relay endpoint, not retained state
                entry.rename(new.dir / entry.name)
        self.hosts[name] = new
        self.log(f"{name} restarted as fresh host {new.name} on its retained disk")
        return new

    # -------------------------------------------------------------- records
    def record(self, name, value):
        (self.out / f"{name}.json").write_text(json.dumps(value, indent=1, sort_keys=True) + "\n")

    def log(self, message):
        print(f"[{monotonic():.1f}] {message}", flush=True)
        self.timeline.append(message)
        with (self.out / "journey.log").open("a") as stream:
            stream.write(message + "\n")

    def sql(self, statement):
        return self.pg.sql(DB, statement).strip()

    # ------------------------------------------------------------ commands
    def argv(self, operation, *operands):
        return ["/run/host/venv/bin/rflow", "capture", operation, "/run/host/capture", *map(str, operands)]

    def env(self, name):
        return self.hosts[name].socket_env(DB, self.pg.secret)

    def start(self, name, operation, *operands, tag=None):
        host = self.hosts[name]
        tag = tag or operation
        stdout = open(self.out / f"{host.name}.{tag}.stdout", "w")
        stderr = open(self.out / f"{host.name}.{tag}.stderr", "w")
        proc = host.popen(self.argv(operation, *operands), cwd="/run/host", env=self.env(name),
                          stdout=stdout, stderr=stderr)
        proc.files = (stdout, stderr)
        proc.tag = f"{host.name}.{tag}"
        return proc

    def finish(self, proc, *, code=0, timeout=120):
        proc.wait(timeout=timeout)
        for stream in proc.files:
            stream.close()
        stdout = (self.out / f"{proc.tag}.stdout").read_text()
        stderr = (self.out / f"{proc.tag}.stderr").read_text()
        require(self.pg.secret not in stdout + stderr, f"{proc.tag}: DSN secret leaked")
        require(proc.returncode == code, f"{proc.tag}: expected exit {code}, got {proc.returncode}\n"
                f"stdout: {stdout}\nstderr: {stderr}")
        return json.loads(stdout) if code == 0 else stderr

    def run(self, name, operation, *operands, code=0, tag=None):
        return self.finish(self.start(name, operation, *operands, tag=tag), code=code)

    # ---------------------------------------------------------------- gates
    def backends(self):
        """Backend PIDs of client sessions other than the gate holder."""
        rows = self.sql(f"""
            SELECT pid FROM pg_stat_activity
            WHERE datname = '{DB}' AND backend_type = 'client backend'
              AND application_name <> '{LOCK_HOLDER}' AND pid <> pg_backend_pid()
        """)
        return {int(pid) for pid in rows.split()}

    def blocked_by(self, holder, count, label, procs):
        """The sessions waiting on `holder`; no wall-clock deadline, bounded by `procs`."""
        while True:
            ended = [proc for proc in procs if proc.poll() is not None]
            rows = self.sql(f"""
                SELECT pid, wait_event_type, wait_event,
                       left(regexp_replace(query, '\\s+', ' ', 'g'), 120) FROM pg_stat_activity
                WHERE {holder} = ANY(pg_blocking_pids(pid))
            """)
            waiting = [line.split("|", 3) for line in rows.splitlines()]
            if len(waiting) >= count:
                require(len(waiting) == count, f"{label}: unexpected waiters {waiting}")
                return waiting
            require(not ended, f"{label}: a command exited ({[p.returncode for p in ended]}) "
                    f"before {count} sessions waited, got {waiting}")
            sleep(0.02)

    def drained(self, pids, label):
        """Wait until the orphaned backends of a lost node have ended.

        No wall-clock deadline: the server ends them once their client is
        gone, and each probe is a query to that server.
        """
        while pids & self.backends():
            sleep(0.05)

    def hold_deployment(self):
        gate = Session(self.pg)
        gate.query("BEGIN")
        gate.query("SELECT 1 FROM flow_native_v1.deployment WHERE singleton FOR UPDATE")
        return gate

    def install_commit_gate(self, table):
        self.sql(f"""
            CREATE SCHEMA IF NOT EXISTS rf_fault;
            CREATE OR REPLACE FUNCTION rf_fault.wait_at_commit() RETURNS trigger
              LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared({GATE_KEY}); RETURN NULL; END $$;
            CREATE CONSTRAINT TRIGGER rf_fault_commit_gate AFTER INSERT ON flow_native_v1.{table}
              DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION rf_fault.wait_at_commit()
        """)

    def remove_commit_gate(self, table):
        self.sql(f"DROP TRIGGER rf_fault_commit_gate ON flow_native_v1.{table}")

    def lost_before_acceptance(self, name, operation, *operands, label):
        """Lose the node while its native write waits behind the held deployment row."""
        before = self.backends()
        gate = self.hold_deployment()
        try:
            proc = self.start(name, operation, *operands, tag=f"{label}-lost")
            waiting = self.blocked_by(gate.pid, 1, label, [proc])
            orphans = {int(row[0]) for row in waiting}
            self.lose(name)
            proc.wait(timeout=30)
            gate.query("ROLLBACK")
        finally:
            gate.close()
        self.drained(orphans | (self.backends() - before), label)
        self.log(f"{label}: {name} lost while its write waited before acceptance; waiter {waiting}")
        return waiting

    def lost_after_commit(self, name, table, operation, *operands, label):
        """Lose the node after it sent COMMIT; the commit then completes without it."""
        self.install_commit_gate(table)
        gate = Session(self.pg)
        try:
            gate.query(f"SELECT pg_advisory_lock({GATE_KEY})")
            proc = self.start(name, operation, *operands, tag=f"{label}-lost")
            waiting = self.blocked_by(gate.pid, 1, label, [proc])
            require(waiting[0][3].strip().upper().startswith("COMMIT"),
                    f"{label}: the node did not wait at COMMIT: {waiting}")
            orphans = {int(row[0]) for row in waiting}
            self.lose(name)
            proc.wait(timeout=30)
            gate.query(f"SELECT pg_advisory_unlock({GATE_KEY})")
        finally:
            gate.close()
        self.drained(orphans, label)
        self.remove_commit_gate(table)
        self.log(f"{label}: {name} lost after sending COMMIT; the commit completed without it")
        return waiting

    def raced(self, names, operation, operands, label, codes=None, allowed=None):
        """Run one command on two nodes whose writes queue behind the held row."""
        gate = self.hold_deployment()
        try:
            procs = [self.start(name, operation, *operands, tag=f"{label}-race") for name in names]
            waiting = self.blocked_by(gate.pid, len(procs), label, procs)
            gate.query("COMMIT")
        finally:
            gate.close()
        if codes is not None or allowed is not None:
            for proc in procs:
                proc.wait(timeout=120)
            exits = [proc.returncode for proc in procs]
            require(sorted(exits) == sorted(codes) if codes is not None
                    else set(exits) <= allowed,
                    f"{label}: exit codes {exits}, expected {codes or sorted(allowed)}")
            results = [self.finish(proc, code=proc.returncode) for proc in procs]
            self.log(f"{label}: {names} raced behind the held row; waiters {waiting}; exits "
                     f"{[proc.returncode for proc in procs]}")
            return results, waiting
        results = [self.finish(proc) for proc in procs]
        self.log(f"{label}: {names} raced behind the held row; waiters {waiting}")
        return results, waiting

    # ------------------------------------------------------------- fixture
    def write_private(self, inner, data, hosts=None):
        for name in hosts or self.hosts:
            path = self.hosts[name].path(inner)
            path.write_bytes(data)
            path.chmod(0o600)
        return inner

    def plan(self, sequence, quantity, *, scheduled):
        snapshot = canonical({
            "stream": STREAM, "sealed_through": sequence, "columns": COLUMNS,
            "changes": [{"seq": sequence, "order": "A-17", "quantity": quantity}],
        })
        body = {
            "version": 1, "deployment": self.deployment, "expected_revision": sequence - 1,
            "after": sequence - 1, "through": sequence, "snapshot_sha256": digest(snapshot),
            "schema": digest(canonical(["fixture-order-columns-v1", COLUMNS])), "coverage": "batch",
        }
        if scheduled:
            body["scheduled_day"] = FIRST_DAY + sequence
        plan = self.write_private(f"/run/host/plans/{sequence}.json", canonical(body))
        path = self.write_private(f"/run/host/snapshots/{sequence}.json", snapshot)
        return plan, path, body

    def schedule_state(self, trigger):
        return self.sql(f"""
            SELECT (SELECT count(*) FROM flow_native_v1.trigger_evaluation WHERE trigger_key = '{trigger}'),
                   (SELECT count(*) FROM flow_native_v1.trigger_request_intent WHERE trigger_key = '{trigger}'),
                   (SELECT count(*) FROM flow_native_v1.trigger_logical_run WHERE trigger_key = '{trigger}'),
                   (SELECT count(*) FROM flow_native_v1.daily_schedule_admission WHERE trigger_key = '{trigger}'),
                   (SELECT count(*) FROM flow_native_v1.attempt a JOIN flow_native_v1.trigger_logical_run r
                      ON a.run = r.run_id WHERE r.trigger_key = '{trigger}'),
                   (SELECT count(*) FROM flow_native_v1.source_capture)
        """)

    # -------------------------------------------------------------- journey
    def setup(self):
        initialized = self.run("node-a", "init", "--postgres")
        self.deployment = {key: initialized[key] for key in ("namespace", "incarnation")}
        # One backend profile: node-b receives the same workspace configuration
        # and its own private copy of the namespace-bound local CAS.
        shutil.copytree(self.hosts["node-a"].dir / "capture", self.hosts["node-b"].dir / "capture",
                        symlinks=True)
        self.log(f"deployment {self.deployment['namespace']} initialized on node-a; "
                 "node-b uses the same profile")

    def schedule(self):
        results = {}
        # (1) Two nodes evaluate one occurrence.
        plan, snap, body = self.plan(1, 2, scheduled=True)
        registration = self.run("node-a", "scheduled-register", "--plan", plan)
        trigger = registration["trigger"]
        observed = str(body["scheduled_day"] * 86_400)
        wake = ("--plan", plan, "--observed-utc", observed)
        (first, second), waiters = self.raced(("node-a", "node-b"), "scheduled-wake", wake, "S1 wake")
        fresh, replay = sorted((first, second), key=lambda r: r["status"] != "evaluated")
        require(fresh["status"] == "evaluated" and replay == {**fresh, "status": "evaluation-replay"},
                f"two nodes did not retain one evaluation: {first} {second}")
        require(self.schedule_state(trigger) == "1|1|0|0|0|0",
                f"S1: unexpected state after the wake race {self.schedule_state(trigger)}")
        receipt = self.run("node-b", "scheduled-poll", "--plan", plan, "--evaluation", fresh["evaluation"],
                           "--snapshot", snap)
        require(receipt["status"] == "accepted", receipt)
        require(self.run("node-a", "scheduled-poll", "--plan", plan, "--evaluation", fresh["evaluation"],
                         "--snapshot", snap) == receipt, "node-a did not replay the original receipt")
        require(self.schedule_state(trigger) == "1|1|1|1|1|1", self.schedule_state(trigger))
        results["S1"] = {"wakes": [first, second], "waiters": waiters, "receipt": receipt}

        # (2) Lost before acceptance, (3) lost after acceptance, then dispatch.
        plan, snap, body = self.plan(2, 3, scheduled=True)
        trigger = self.run("node-a", "scheduled-register", "--plan", plan)["trigger"]
        wake = ("--plan", plan, "--observed-utc", str(body["scheduled_day"] * 86_400))
        before = self.schedule_state(trigger)
        require(before.startswith("0|0|0|0|0|"), before)
        self.lost_before_acceptance("node-a", "scheduled-wake", *wake, label="S2 wake")
        require(self.schedule_state(trigger) == before, "a wake lost before acceptance left state")
        self.restart("node-a")
        self.lost_after_commit("node-a", "trigger_evaluation", "scheduled-wake", *wake, label="S3 wake")
        after = self.schedule_state(trigger)
        require(after == before.replace("0|0|0|0|0|", "1|1|0|0|0|", 1),
                f"the evaluation committed after the node was lost is not retained: {after}")
        self.restart("node-a")
        replayed = self.run("node-b", "scheduled-wake", *wake)
        require(replayed["status"] == "evaluation-replay" and replayed["requests"] == 1, replayed)
        require(self.run("node-a", "scheduled-wake", *wake) == replayed,
                "the restarted node did not replay the original evaluation")
        evaluation = replayed["evaluation"]
        poll = ("--plan", plan, "--evaluation", evaluation, "--snapshot", snap)
        # (4) Lost before run dispatch.
        self.lost_before_acceptance("node-a", "scheduled-poll", *poll, label="S4 handoff")
        require(self.schedule_state(trigger) == after, "a handoff lost before dispatch left state")
        self.restart("node-a")
        # (5) Lost after the admission commit (run created, not claimed).
        self.lost_after_commit("node-a", "trigger_logical_run", "scheduled-poll", *poll, label="S5 handoff")
        admitted = self.schedule_state(trigger)
        require(admitted.split("|")[:5] == ["1", "1", "1", "1", "0"],
                f"the admission committed without its node is not retained alone: {admitted}")
        self.restart("node-a")
        receipt = self.run("node-b", "scheduled-poll", *poll)
        require(receipt["status"] == "accepted", receipt)
        require(self.run("node-a", "scheduled-poll", *poll) == receipt
                and self.run("node-b", "scheduled-poll", *poll) == receipt,
                "repeated handoffs did not replay the original receipt")
        final = self.schedule_state(trigger)
        require(final.split("|")[:5] == ["1", "1", "1", "1", "1"], final)
        results["S2-S5"] = {"evaluation": evaluation, "receipt": receipt, "state": final}

        # Both nodes hand off the same accepted occurrence at once.
        plan, snap, body = self.plan(3, 4, scheduled=True)
        trigger = self.run("node-a", "scheduled-register", "--plan", plan)["trigger"]
        evaluation = self.run("node-a", "scheduled-wake", "--plan", plan, "--observed-utc",
                              str(body["scheduled_day"] * 86_400))["evaluation"]
        poll = ("--plan", plan, "--evaluation", evaluation, "--snapshot", snap)
        # Both admit the one logical run (the second replays the admission). The
        # claim has one winner, which captures; the loser never claims or reads
        # the source. It returns the winner's original receipt if that is
        # already accepted, otherwise the definite CONFLICT 7 while the winner
        # is unsettled; an unconfirmed completion is never reported.
        raced, waiters = self.raced(("node-a", "node-b"), "scheduled-poll", poll, "S1b handoff",
                                    codes=None, allowed={0, 7})
        claimed = ("HANDOFF_ALREADY_CLAIMED: another attempt already owns this request and it "
                   "is unsettled; this command claimed nothing and read no source; repeat the "
                   "handoff later to read its original receipt")
        winners = [result for result in raced if isinstance(result, dict)]
        losers = [result for result in raced if not isinstance(result, dict)]
        require(winners and all(result["status"] == "accepted" for result in winners)
                and all(result == winners[0] for result in winners)
                and all(loser.strip().endswith(claimed) for loser in losers),
                f"S1b: unexpected concurrent handoff results {raced}")
        winner = winners[0]
        self.record("handoff-race", {"results": raced, "waiters": waiters})
        state = self.schedule_state(trigger)
        require(state.split("|")[:5] == ["1", "1", "1", "1", "1"],
                f"two concurrent handoffs of one request created duplicate work: {state}")
        settled = self.run("node-b", "scheduled-poll", *poll)
        require(settled == winner and self.run("node-a", "scheduled-poll", *poll) == settled,
                "the concurrent handoff did not settle one replayable receipt")
        results["S1b"] = {"race": raced, "receipt": settled, "state": self.schedule_state(trigger)}
        self.record("schedule", results)
        return results

    def sensor_state(self):
        return self.sql("""
            SELECT coalesce(max(h.revision), 0),
                   (SELECT count(*) FROM flow_native_v1.trigger_evaluation
                     WHERE starts_with(trigger_key, 'ordered-merge-sensor-v1:')),
                   (SELECT count(*) FROM flow_native_v1.trigger_request_intent
                     WHERE starts_with(trigger_key, 'ordered-merge-sensor-v1:')),
                   (SELECT count(*) FROM flow_native_v1.attempt WHERE task LIKE 'orders-%'),
                   (SELECT count(*) FROM flow_native_v1.consumed_input)
            FROM flow_native_v1.trigger_head h WHERE starts_with(h.trigger_key, 'ordered-merge-sensor-v1:')
        """)

    def terminals(self):
        destination = self.hosts["node-b"].path("/run/host/merge.sqlite")
        uri = f"{destination.as_uri()}?mode=ro"
        import sqlite3
        from contextlib import closing
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            return conn.execute("SELECT operation, confirmation FROM inbox_terminal ORDER BY 1").fetchall()

    def sensor(self):
        results = {}
        first, second = "/run/host/plans/1.json", "/run/host/plans/2.json"
        # node-b owns the destination; the sensor itself needs only PostgreSQL.
        merge = self.run("node-b", "ordered-init", "--plan", first, "--destination",
                         "/run/host/merge.sqlite", "--merge-orders")
        target = merge["target_incarnation"]

        def wake(cut, revision):
            return ("--plan", first, "--cut", str(cut), "--target-incarnation", target,
                    "--expected-revision", str(revision), "--reader", "orders-v1")

        def deliver(plan, cut, evaluation, prior=None):
            return ("--plan", plan, "--cut", str(cut), "--target-incarnation", target,
                    *(("--prior-plan", prior) if prior else ()), "--merge-orders", "--reader", "orders-v1",
                    "--sensor-evaluation", evaluation, "--destination", "/run/host/merge.sqlite")

        # (6) Lost before acceptance of revision 0.
        require(self.sensor_state() == "0|0|0|0|0", self.sensor_state())
        self.lost_before_acceptance("node-a", "ordered-sensor-wake", *wake(2, 0), label="S6 sensor")
        require(self.sensor_state() == "0|0|0|0|0", f"S6: lost wake left state {self.sensor_state()}")
        self.restart("node-a")
        # (7) Two nodes evaluate the same revision and cut.
        (one, two), waiters = self.raced(("node-a", "node-b"), "ordered-sensor-wake", wake(2, 0), "S7 sensor")
        fresh, replay = sorted((one["wake"], two["wake"]), key=lambda w: w["replayed"])
        require(not fresh["replayed"] and replay == {**fresh, "replayed": True}
                and fresh["revision"] == 1 and fresh["request"] is not None,
                f"S7: two nodes did not retain one sensor decision: {one} {two}")
        require(self.sensor_state() == "1|1|1|0|0", f"S7: {self.sensor_state()}")
        results["S7"] = {"wakes": [one, two], "waiters": waiters}
        # (8) The destination owner is lost before dispatch of the request.
        handoff = deliver(first, 1, fresh["evaluation"])
        self.lost_before_acceptance("node-b", "ordered-deliver", *handoff, label="S8 dispatch")
        require(self.sensor_state() == "1|1|1|0|0", f"S8: lost dispatch left state {self.sensor_state()}")
        self.restart("node-b")
        require(self.terminals() == [], "S8: the destination changed before dispatch")
        delivered = self.run("node-b", "ordered-deliver", *handoff)
        require(delivered["status"] == "accepted", delivered)
        require(self.run("node-b", "ordered-deliver", *handoff) == delivered,
                "S8: repeated delivery did not replay the original receipt")
        require(self.sensor_state() == "1|1|1|1|1" and len(self.terminals()) == 1,
                f"S8: {self.sensor_state()} {self.terminals()}")
        # (9) Lost after the next revision's acceptance commit.
        self.lost_after_commit("node-a", "trigger_evaluation", "ordered-sensor-wake", *wake(2, 1),
                               label="S9 sensor")
        require(self.sensor_state() == "2|2|2|1|1",
                f"S9: the evaluation committed without its node is not retained: {self.sensor_state()}")
        self.restart("node-a")
        recovered = self.run("node-b", "ordered-sensor-wake", *wake(2, 1))["wake"]
        require(recovered["replayed"] and recovered["revision"] == 2 and recovered["request"] is not None,
                f"S9: the retained request was not recovered by replay: {recovered}")
        require(self.run("node-a", "ordered-sensor-wake", *wake(2, 1))["wake"] == recovered,
                "S9: the restarted node did not replay the same decision")
        second_handoff = deliver(second, 2, recovered["evaluation"], first)
        later = self.run("node-b", "ordered-deliver", *second_handoff)
        require(later["status"] == "accepted", later)
        require(self.sensor_state() == "2|2|2|2|2" and len(self.terminals()) == 2,
                f"S9: {self.sensor_state()} {self.terminals()}")
        results["S8-S9"] = {"first": delivered, "second": later, "recovered_wake": recovered}
        self.record("sensor", results)
        self.handoffs = (wake, handoff, second_handoff, delivered, later, fresh, recovered)
        return results

    def all_off(self, schedule):
        """No node runs: nothing progresses. Restarted nodes replay every decision."""
        for name in list(self.hosts):
            self.lose(name)
        before = self.pg.snapshot(DB)
        sleep(5)
        require(self.pg.snapshot(DB) == before, "the database changed while every node was off")
        for name in list(self.hosts):
            self.restart(name)
        wake, handoff, second_handoff, delivered, later, fresh, recovered = self.handoffs
        require(self.run("node-a", "ordered-sensor-wake", *wake(2, 0))["wake"] == {**fresh, "replayed": True}
                and self.run("node-b", "ordered-sensor-wake", *wake(2, 1))["wake"] == recovered
                and self.run("node-b", "ordered-deliver", *handoff) == delivered
                and self.run("node-b", "ordered-deliver", *second_handoff) == later,
                "restarted nodes did not replay the original sensor decisions and receipts")
        for sequence, key in ((1, "S1"), (2, "S2-S5")):
            plan, snap = f"/run/host/plans/{sequence}.json", f"/run/host/snapshots/{sequence}.json"
            receipt = schedule[key]["receipt"]
            evaluation = receipt_evaluation = schedule[key].get("evaluation")
            if evaluation is None:
                evaluation = schedule[key]["wakes"][0]["evaluation"]
            for name in ("node-a", "node-b"):
                require(self.run(name, "scheduled-poll", "--plan", plan, "--evaluation", evaluation,
                                 "--snapshot", snap) == receipt,
                        f"{name}: restarted node did not replay schedule receipt {sequence}")
        require(self.pg.snapshot(DB) == before, "replay after restart changed the database")
        self.log("all-off: no database change while every node was off; restarted nodes replayed "
                 "every original evaluation and receipt without change")
        self.record("final-state", {
            "evaluations": self.sql("SELECT trigger_key, revision, evaluation_id FROM "
                                    "flow_native_v1.trigger_evaluation ORDER BY 1, 2").splitlines(),
            "intents": self.sql("SELECT trigger_key, request_key, pending FROM "
                                "flow_native_v1.trigger_request_intent ORDER BY 1, 2").splitlines(),
            "logical_runs": self.sql("SELECT trigger_key, request_key, run_id FROM "
                                     "flow_native_v1.trigger_logical_run ORDER BY 1, 2").splitlines(),
            "attempts": self.sql("SELECT run, task, epoch, state FROM flow_native_v1.attempt "
                                 "ORDER BY 1, 2, 3").splitlines(),
            "timeline": self.timeline,
        })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--out", type=Path, help="directory for retained journey evidence")
    options = parser.parse_args()
    reexec_in_lab()
    from postgres_preview import Journey as Postgres

    wheel = options.wheel.resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix="rf-e-", dir=os.environ.get("TMPDIR", "/tmp")))
    out = (options.out or root / "out").resolve()
    out.mkdir(parents=True, exist_ok=True)
    docker = Path(shutil.which("docker")).resolve()
    pg = Postgres(root / f"pg{secrets.token_hex(4)}", docker)
    pg.root.mkdir()
    try:
        with pg.server(options.image) as version, lab(root) as world:
            world.database_host(pg.socket)
            pg.sql("postgres", f"CREATE DATABASE {DB}")
            journey = Journey(pg, world, wheel, out)
            try:
                journey.setup()
                schedule = journey.schedule()
                result = {"schedule": schedule, "sensor": journey.sensor()}
                journey.all_off(schedule)
            finally:
                logs = subprocess.run([*pg.docker, "logs", pg.name], capture_output=True,
                                      text=True, timeout=30, check=False)
                (out / "postgres.log").write_text(logs.stdout + logs.stderr)
            result.update({
                "wheel": wheel.name,
                "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                "postgres_server_version_num": version,
            })
            journey.record("result", result)
            print("R32-E independent-host automation crash matrix passed", flush=True)
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
