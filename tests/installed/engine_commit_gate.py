"""A database-side gate at COMMIT for installed engine journeys on PostgreSQL.

No product hook holds a crash point open: a deferred constraint trigger on
one engine table waits, at COMMIT, for an advisory lock a separate psql
session holds (as ``automation_independent_hosts.py`` does). An installed
``rflow`` process whose transaction inserted a row of that table has sent
COMMIT and waits for the reply. The journey then SIGKILLs that process and
decides how the transaction ends:

* *lost commit*: the waiting backend is terminated before the lock is
  released, so the transaction never commits and the client never learns it;
* *lost acknowledgement*: the lock is released after the client is gone, so
  the transaction commits and its reply is never received.

The gate writes no engine row: it adds a trigger to the table and drops it
again. Waits are bounded by the gated processes, never by a time.
"""

import subprocess
import time

from local_preview import require

GATE_KEY = 72_420_011
HOLDER = "rf-commit-gate-holder"


class Session:
    """One interactive psql session in the database container."""

    MARK = "__rf_gate_done__"

    def __init__(self, journey, database):
        self.proc = subprocess.Popen(
            [*journey.docker, "exec", "-i", "--env", f"PGAPPNAME={HOLDER}", journey.name, "psql",
             "-h", "/run/rustflow", "-U", "postgres", "-d", database, "-XAtq", "-v",
             "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.pid = int(self.query("SELECT pg_backend_pid()")[0])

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
            self.proc.wait()


class CommitGate:
    """Hold every COMMIT of a transaction that inserted into ``table``."""

    def __init__(self, journey, database, schema, table):
        self.journey, self.database = journey, database
        self.schema, self.table = schema, table
        journey.sql(database, f"""
            CREATE SCHEMA IF NOT EXISTS rf_fault;
            CREATE OR REPLACE FUNCTION rf_fault.wait_at_commit() RETURNS trigger
              LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared({GATE_KEY});
              RETURN NULL; END $$;
            CREATE CONSTRAINT TRIGGER rf_fault_commit_gate AFTER INSERT ON {schema}.{table}
              DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION rf_fault.wait_at_commit()
        """)
        self.session = Session(journey, database)
        self.session.query(f"SELECT pg_advisory_lock({GATE_KEY})")
        self.open = True

    def waiting(self, label, *processes):
        """The backend PID of the one transaction waiting at COMMIT; fails
        once every named process (``Popen``) has exited first."""
        while True:
            rows = self.journey.sql(self.database, f"""
                SELECT pid, left(regexp_replace(query, '\\s+', ' ', 'g'), 40)
                FROM pg_stat_activity WHERE {self.session.pid} = ANY(pg_blocking_pids(pid))
            """)
            found = [line.split("|", 1) for line in rows.splitlines() if line]
            if found:
                require(len(found) == 1, f"{label}: more than one waiter: {found}")
                require(found[0][1].strip().upper().startswith("COMMIT"),
                        f"{label}: the transaction did not wait at COMMIT: {found}")
                return int(found[0][0])
            require(not processes or any(p.poll() is None for p in processes),
                    f"{label}: every gated process exited before it waited at COMMIT")
            time.sleep(0.05)

    def lose_commit(self, pid):
        """End the waiting transaction without committing it."""
        self.journey.sql(self.database, f"SELECT pg_terminate_backend({pid})")
        self._gone(pid)
        self.release()

    def lose_acknowledgement(self, pid):
        """Let the waiting transaction commit after its client is gone."""
        self.release()
        self._gone(pid)

    def release(self):
        if self.open:
            self.session.query(f"SELECT pg_advisory_unlock({GATE_KEY})")
            self.open = False

    def _gone(self, pid):
        # The server ends the backend once its client is gone; each probe is
        # a query to that server, so no deadline is needed.
        while self.journey.sql(self.database,
                               f"SELECT count(*) FROM pg_stat_activity WHERE pid = {pid}"
                               ).strip() != "0":
            time.sleep(0.05)

    def close(self):
        """Release the lock and drop the trigger."""
        try:
            self.release()
        finally:
            self.session.close()
            self.journey.sql(self.database,
                             f"DROP TRIGGER rf_fault_commit_gate ON {self.schema}.{self.table}")
