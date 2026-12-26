"""Deliver exact PostgreSQL-ordered landings to a stock remote PostgreSQL destination.

The control store is a socket-only disposable PostgreSQL 16 cluster. The
destination is a second disposable cluster reached only over TCP through a
loopback proxy owned by this test. The proxy injects process-level faults:
it drops the destination's COMMIT reply after the transaction is durable,
refuses the read-only lookup role, or parks a COMMIT until native recovery
has held the attempt. The installed `rflow` must reattach by the stable
operation token where lookup works, keep the attempt held (UNKNOWN) where it
does not, and never submit the same delivery to the destination again.
"""

import argparse
import hashlib
import json
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

from incremental_capture import canonical, digest
from local_preview import ROOT, require, wait_past, wait_until
from ordinary_capture_declaration import COLUMNS, ROW, STREAM, private_file
from postgres_preview import Journey

DATABASE = "remote_owner_orders"
WAREHOUSE = "warehouse"
PGDATA = "/var/lib/postgresql/data/rustflow"
WRITER_DSN = "RUSTFLOW_DESTINATION_POSTGRES_DSN"
LOOKUP_DSN = "RUSTFLOW_DESTINATION_LOOKUP_DSN"


def _exact(stream, size):
    data = b""
    while len(data) < size:
        chunk = stream.recv(size - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


class Proxy:
    """Loopback TCP front for the destination's private Unix socket."""

    def __init__(self, target):
        self.target = str(target)
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.mode = "pass"
        self.connections = 0
        self.commits = 0
        self.dropped = 0
        self.parked = threading.Event()
        self.release = threading.Event()
        self.committed = threading.Event()
        self.lock = threading.Lock()
        self.threads = []
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self):
        self.listener.close()

    def counts(self):
        with self.lock:
            return self.connections, self.commits

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            with self.lock:
                self.connections += 1
                mode = self.mode
            if mode == "refuse":
                client.close()
                continue
            # Replies are forwarded one protocol message per write: without
            # TCP_NODELAY, Nagle and delayed ACKs add ~40 ms to every round
            # trip (a reconnect's statement preparation then takes seconds).
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.connect(self.target)
            session = [
                threading.Thread(target=self._upstream, args=(client, server, mode), daemon=True),
                threading.Thread(target=self._downstream, args=(client, server, mode), daemon=True),
            ]
            self.threads.extend(session)
            for thread in session:
                thread.start()

    def session_ended(self):
        """Why no proxied destination session can still commit, or None."""
        if any(thread.is_alive() for thread in self.threads):
            return None
        return "the proxied destination session ended"

    def _upstream(self, client, server, mode):
        try:
            size = int.from_bytes(_exact(client, 4), "big")
            server.sendall(size.to_bytes(4, "big") + _exact(client, size - 4))
            while True:
                header = _exact(client, 5)
                body = _exact(client, int.from_bytes(header[1:], "big") - 4)
                if mode == "stall_commit" and header[:1] == b"Q" and body == b"COMMIT\0":
                    # The destination session is still alive and will commit
                    # after native recovery has already held the attempt.
                    self.parked.set()
                    # Parked until the test releases it (always, in its
                    # cleanup), never for a fixed time.
                    self.release.wait()
                    server.sendall(header + body)
                    self.committed.wait()
                    continue
                server.sendall(header + body)
        except (EOFError, OSError):
            pass
        finally:
            for end in (client, server):
                try:
                    end.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def _downstream(self, client, server, mode):
        alive = True
        try:
            while True:
                header = _exact(server, 5)
                body = _exact(server, int.from_bytes(header[1:], "big") - 4)
                if header[:1] == b"C" and body == b"COMMIT\0":
                    with self.lock:
                        self.commits += 1
                    self.committed.set()
                    if mode == "drop_commit":
                        # Durable at the destination; the reply is lost.
                        with self.lock:
                            self.dropped += 1
                        break
                if alive:
                    try:
                        client.sendall(header + body)
                    except OSError:
                        alive = False
        except (EOFError, OSError):
            pass
        finally:
            for end in (client, server):
                try:
                    end.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


def outcome(confirmation):
    value = json.loads(confirmation)
    return digest(json.dumps([
        "rustflow/consumption-confirmation/v1", value["scope"], value["operation"],
        value["selection_digest"], value["receipt_digest"], value["applied"], value["changed_rows"],
    ], separators=(",", ":"), ensure_ascii=False).encode())


def journey(root, wheel, pg, dest):
    pg.install(wheel)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"

    # Destination provisioning by its own administrator: a schema-owning
    # writer, a separate SELECT-only lookup role and a role with no access.
    passwords = {role: "RF_DEST_" + secrets.token_hex(12) for role in ("writer", "lookup", "denied")}
    pg.sentinels = (*pg.sentinels, *passwords.values())
    dest.command("destination password authentication", [
        *dest.docker, "exec", dest.name, "sh", "-ec",
        f"printf 'local all postgres trust\\nlocal all all scram-sha-256\\n' > {PGDATA}/pg_hba.conf",
    ])
    dest.sql("postgres", "SELECT pg_reload_conf()")
    for role, password in passwords.items():
        dest.sql("postgres", f"CREATE ROLE rf_{role} LOGIN PASSWORD '{password}'")
    dest.sql("postgres", f"CREATE DATABASE {WAREHOUSE}")
    dest.sql("postgres", f"GRANT CREATE ON DATABASE {WAREHOUSE} TO rf_writer")
    writer_proxy, lookup_proxy = Proxy(dest.socket_file), Proxy(dest.socket_file)

    def dsn(proxy, role):
        return f"host=127.0.0.1 port={proxy.port} dbname={WAREHOUSE} user=rf_{role} password={passwords[role]}"

    def environment(*, lookup_role="lookup", writer=True, lookup=True):
        env = pg.flow_env(DATABASE)
        if writer:
            env[WRITER_DSN] = dsn(writer_proxy, "writer")
        if lookup:
            env[LOOKUP_DSN] = dsn(lookup_proxy, lookup_role)
        return env

    def run(operation, *operands, code=0, env=None):
        args = [pg.flow, "capture", operation, workspace, *operands]
        output = pg.command(f"{operation} {[str(o) for o in operands]}", args, env=env or environment(), code=code)
        require(code == 0 or not output, f"{operation}: refused operation reported output")
        return json.loads(output) if code == 0 else None

    def native(statement):
        return pg.sql(DATABASE, statement).strip()

    def destination(statement):
        return dest.sql(WAREHOUSE, statement).strip()

    def receipts():
        rows = destination("""
            SELECT r.operation, d.materialization, encode(d.body, 'hex'), r.confirmation, r.intent
            FROM rustflow_destination_v1.receipt r JOIN rustflow_destination_v1.delivery d USING (operation)
            ORDER BY d.materialization
        """)
        return [tuple(row.split("|", 4)) for row in rows.splitlines()]

    def cas_digests():
        return {hashlib.sha256(path.read_bytes()).hexdigest()
                for path in (workspace / "cas").rglob("*") if path.is_file()}

    initialized = run("init", "--postgres")
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}

    def poll(revision):
        seq = revision + 1
        raw = canonical({
            "stream": STREAM, "sealed_through": seq, "columns": COLUMNS,
            "changes": [{**ROW, "seq": seq}],
        })
        snapshot = private_file(root / f"source-{seq}.json", raw)
        plan = private_file(root / f"plan-{seq}.json", canonical({
            "version": 1, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": seq, "snapshot_sha256": digest(raw),
            "schema": digest(canonical(["fixture-order-columns-v1", COLUMNS])), "coverage": "batch",
        }))
        receipt = run("task-poll", "--postgres", "--plan", plan, "--snapshot", snapshot)
        require(receipt["status"] == "accepted", "owner capture was not accepted")
        snapshot.unlink()
        return plan, receipt

    captures = [poll(revision) for revision in range(5)]
    plans = [plan for plan, _ in captures]
    originals = [receipt for _, receipt in captures]

    # Refused configurations bind nothing.
    run("ordered-init", "--plan", plans[0], "--destination-postgres", code=2,
        env=environment(writer=False))
    bad_uri = environment()
    bad_uri[WRITER_DSN] = f"postgresql://rf_writer:{passwords['writer']}@127.0.0.1:{writer_proxy.port}/{WAREHOUSE}"
    run("ordered-init", "--plan", plans[0], "--destination-postgres", code=2, env=bad_uri)
    run("ordered-init", "--plan", plans[0], "--destination-postgres", "--normalize-orders", code=2)
    require(destination("SELECT to_regnamespace('rustflow_destination_v1') IS NULL") == "t",
            "a refused configuration provisioned the destination")

    bound = run("ordered-init", "--plan", plans[0], "--destination-postgres")
    require(bound["capture_receipt"] == originals[0]["receipt"]
            and bound["acceptance"] == "strict-per-batch", "bound a different origin")
    target = bound["target_incarnation"]
    destination(f"GRANT USAGE ON SCHEMA rustflow_destination_v1 TO rf_lookup; "
                f"GRANT SELECT ON ALL TABLES IN SCHEMA rustflow_destination_v1 TO rf_lookup")
    require(destination("SELECT count(*) FROM rustflow_destination_v1.binding") == "1",
            "destination binding missing")

    # An independent consumer on its own write resource (the stock merge).
    # Native ordering binds every scope before the first consumption submit.
    merge_dir = root / "merge"
    merge_dir.mkdir(mode=0o700)
    merge = merge_dir / "orders.sqlite"
    merge_target = run("ordered-init", "--plan", plans[0], "--merge-orders",
                       "--destination", merge)["target_incarnation"]

    def pins(index):
        return ("--plan", plans[index], "--cut", str(index + 1), "--target-incarnation", target,
                *(("--prior-plan", plans[index - 1]) if index else ()))

    remote = ("--destination-postgres",)

    def deliver(index, *, code=0, env=None):
        return run("ordered-deliver", *pins(index), *remote, code=code, env=env)

    def check_receipt(result, index):
        materialization = originals[index]["materializations"][0]
        matches = [row for row in receipts() if row[1] == materialization]
        require(len(matches) == 1, f"delivery {index} is not exactly one destination effect")
        operation, _, body, confirmation, intent = matches[0]
        require(json.loads(intent)["operation"] == operation == json.loads(confirmation)["operation"],
                "destination receipt is not keyed by the stable operation")
        require(result["receipt"]["completion"]["outcome"] == outcome(confirmation),
                "native acceptance does not bind the destination receipt")
        require(hashlib.sha256(bytes.fromhex(body)).hexdigest() in cas_digests(),
                "destination body is not the exact verified landing")

    # Ordered gate: the successor cannot pass its unconfirmed predecessor.
    blocked = deliver(1)
    require(blocked["status"] == "not_admitted" and not receipts(), "successor passed its predecessor")
    first = deliver(0)
    require(first["status"] == "accepted" and first["capture_receipt"] == originals[0]["receipt"],
            "first delivery was not accepted")
    check_receipt(first, 0)
    before = writer_proxy.counts()
    require(deliver(0) == first and writer_proxy.counts() == before and len(receipts()) == 1,
            "exact replay contacted the destination writer or changed the receipt")

    # Lost reply after a durable destination commit, lookup available: the
    # same dispatch reattaches by the stable operation and accepts once.
    writer_proxy.mode = "drop_commit"
    second = deliver(1)
    writer_proxy.mode = "pass"
    require(writer_proxy.dropped == 1 and second["status"] == "accepted",
            "lost acknowledgement was not reattached through the lookup role")
    check_receipt(second, 1)
    require(native("SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'orders-2'") == "1",
            "reattachment spent another attempt")

    # Lost reply and lookup impossible: the outcome stays unknown and held.
    writer_proxy.mode, lookup_proxy.mode = "drop_commit", "refuse"
    third = deliver(2)
    writer_proxy.mode = "pass"
    require(writer_proxy.dropped == 2 and third["status"] == "unconfirmed",
            "an unobservable outcome was reported as settled")
    require(len(receipts()) == 3 and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "2",
            "the destination effect or native progress is wrong after a lost reply")
    before = writer_proxy.counts()
    early = subprocess.run([pg.flow, "capture", "ordered-deliver", workspace, *pins(2), *remote],
                           env=environment(), capture_output=True, timeout=60, check=False)
    require(writer_proxy.counts() == before and len(receipts()) == 3,
            "a repeat during the live lease submitted the delivery again")
    require(not any(token.encode() in early.stdout + early.stderr for token in pg.sentinels),
            "a repeat leaked a secret")
    require(early.returncode == 2 or json.loads(early.stdout)["status"] in ("not_admitted", "unconfirmed"),
            "a repeat during the live lease was admitted")
    held = None

    def recover():
        nonlocal held
        held = run("ordered-recover", *pins(2))
        return held["status"] == "held"

    wait_past(recover, "the expired dispatch's original hold", 20)
    attempt = native("""
        SELECT a.id FROM flow_native_v1.attempt a WHERE a.task = 'orders-3' AND a.epoch = 1
    """)
    require(held["fence"]["attempt"] == attempt and held["capture_receipt"] == originals[2]["receipt"],
            "hold replaced the original fence")
    for _ in range(2):
        require(deliver(2) == held and run("ordered-status", *pins(2)) == held,
                "repeat delivery of a held attempt did not return the original hold")
    require(writer_proxy.counts() == before and len(receipts()) == 3,
            "a held delivery was submitted to the destination again")
    successor = deliver(3)
    require(successor["status"] == "not_admitted" and len(receipts()) == 3,
            "a held predecessor's destination effect authorized its successor")

    # Unrelated work with an independent write resource continues.
    merged = run("ordered-deliver", "--plan", plans[0], "--cut", "1", "--target-incarnation", merge_target,
                 "--merge-orders", "--reader", "orders-v1", "--destination", merge)
    require(merged["status"] == "accepted", "independent work was blocked by the held destination")

    selector = ("--attempt", attempt, "--hold-generation", str(held["hold_generation"]))

    def reconcile(*hold, code=0, env=None):
        return run("ordered-reconcile", *pins(2), *remote, *(hold or selector), code=code, env=env)

    # Lookup impossible: refused connection, no SELECT grant, a writable role,
    # or no lookup configuration. Each leaves the hold unknown.
    reconcile(code=2)
    lookup_proxy.mode = "pass"
    reconcile(code=2, env=environment(lookup_role="denied"))
    reconcile(code=2, env=environment(lookup_role="writer"))
    reconcile(code=2, env=environment(lookup=False))
    reconcile("--attempt", "wrong-attempt", "--hold-generation", str(held["hold_generation"]), code=2)
    reconcile("--attempt", attempt, "--hold-generation", str(held["hold_generation"] + 1), code=2)
    require(run("ordered-status", *pins(2)) == held
            and native("SELECT count(*) FROM flow_native_v1.consumption_reconciliation") == "0",
            "an impossible lookup settled the held delivery")

    # Reattach by the stable token: the same attempt settles without resubmission.
    before = writer_proxy.counts()
    settled = reconcile(env=environment(writer=False))
    fence = held["fence"]
    require(settled["status"] == "accepted" and settled["receipt"]["completion"]["fence"] == fence
            and settled["receipt"]["completion"]["commit"] == digest(
                f"rustflow/protected-consumption-commit/v1\0{fence['deployment']['namespace']}"
                f"\0{fence['deployment']['incarnation']}\0{attempt}".encode()),
            "reconciliation replaced the original attempt")
    check_receipt(settled, 2)
    require(writer_proxy.counts() == before and len(receipts()) == 3
            and native("SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'orders-3'") == "1",
            "reattachment submitted the delivery again")
    audit = native("""
        SELECT a.attempt, x.hold_generation, x.prior_state FROM flow_native_v1.consumption_reconciliation x
        JOIN flow_native_v1.acceptance a USING (commit_id)
    """)
    require(audit == f"{attempt}|{held['hold_generation']}|held", "reconciliation was not audited")
    fourth = deliver(3)
    require(fourth["status"] == "accepted", "the reattached confirmation did not release the successor")
    check_receipt(fourth, 3)

    # The native lease expires while the destination session is still alive.
    # The hold claims nothing about stop: the original commits afterwards and
    # only an explicit lookup can settle that same attempt.
    writer_proxy.mode = "stall_commit"
    late = subprocess.Popen([pg.flow, "capture", "ordered-deliver", workspace, *pins(4), *remote],
                            env=environment(), cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        wait_until(writer_proxy.parked.is_set, "the parked destination COMMIT", late)
        stdout, _ = late.communicate()
        require(late.returncode == 0 and json.loads(stdout)["status"] == "unconfirmed",
                "an uncommitted destination transaction was reported as settled")
        require(len(receipts()) == 4, "the parked destination transaction was visible")
        late_held = None

        def recover_late():
            nonlocal late_held
            late_held = run("ordered-recover", *pins(4))
            return late_held["status"] == "held"

        wait_past(recover_late, "the paused delivery's hold after lease expiry", 20)
        writer_proxy.release.set()
        wait_until(writer_proxy.committed.is_set, "the original destination session's commit",
                   writer_proxy.session_ended)
        require(len(receipts()) == 5, "the late destination commit is not visible")
    finally:
        writer_proxy.release.set()
        if late.poll() is None:
            late.kill()
            late.communicate(timeout=5)
    writer_proxy.mode = "pass"
    require(run("ordered-status", *pins(4)) == late_held and deliver(4) == late_held,
            "a late destination commit changed or released the native hold")
    late_attempt = late_held["fence"]["attempt"]
    late_settled = run("ordered-reconcile", *pins(4), *remote, "--attempt", late_attempt,
                       "--hold-generation", str(late_held["hold_generation"]), env=environment(writer=False))
    require(late_settled["status"] == "accepted"
            and late_settled["receipt"]["completion"]["fence"] == late_held["fence"],
            "the late original effect did not settle the same attempt")
    check_receipt(late_settled, 4)
    require(len(receipts()) == 5, "an effect was duplicated")

    # Source-free, destination-free replay of the settled reconciliation.
    lookup_proxy.mode = writer_proxy.mode = "refuse"
    (workspace / "cas").rename(root / "offline-cas")
    pg.sql("postgres", f"ALTER DATABASE {DATABASE} SET default_transaction_read_only = on")
    require(run("ordered-status", *pins(2)) == settled and reconcile() == settled
            and deliver(2) == settled, "replay required the destination or changed the receipt")
    writer_proxy.close()
    lookup_proxy.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-remote-destination-") as temp, \
                tempfile.TemporaryDirectory(prefix="rfd-") as destination_temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            # A separate short private root keeps the Unix socket path valid.
            dest_root = Path(destination_temp).resolve()
            pg, dest = Journey(root, docker), Journey(dest_root, docker)
            with pg.server(options.image), dest.server(options.image):
                journey(root, wheel, pg, dest)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed remote PostgreSQL destination: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed remote PostgreSQL destination: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
