"""Four simultaneous first ``rflow run --apply`` commands, from an exact installed wheel.

    python3 -B tests/installed/bi_devops_concurrent_apply.py WHEEL --postgres

A standing regression of a user's proof of concept (W13; names synthetic).
A scheduler starts the same job on four hosts at once against a PostgreSQL
target nobody has initialised. The target's profile sets ``create-schema:
true`` for an ordinary login, ``rf_job``, and each of the four commands is
``rflow run --target shared --apply ops6 --run-id first --param day=DAY``,
each released at the same moment from its own FIFO once all four are
waiting on it:

1. ``missing``: the schema does not exist; ``rf_job`` may create schemas in
   its database (``GRANT CREATE ON DATABASE``).
2. ``premade``: an administrator created the empty schema for ``rf_job``
   (``CREATE SCHEMA ... AUTHORIZATION rf_job``) in a database where
   ``rf_job`` may not create schemas.

In each, all four commands exit 0; exactly one deployment exists, with one
incarnation every command registered under; ``rf_job`` owns the schema and
its tables; exactly one command creates the deployment and exactly one
makes the changes of applying the project and names them, while each other
one either says that another process already applied that generation or,
having found it applied, says nothing of it; there
is one run, ``first``, it succeeded, and its audit holds every task exactly
once in dependency order; afterwards ``rflow run`` finds nothing pending.
"""

import json
import os
import re
import subprocess
from urllib.parse import quote

from bi_devops_support import (
    IDLE,
    TARGET,
    Deployment,
    check_run,
    exited,
    flow_source,
    limits_yaml,
    main,
    settings_yaml,
)
from local_preview import require

GATE_LANES = {
    "family": "bi devops",
    "interpreters": "release",
    "summary": (
        "the user's four simultaneous first rflow run --apply commands on PostgreSQL, "
        "against a missing schema with create-schema: true and an administrator-made empty "
        "schema owned by a login without database CREATE: every command succeeds, one "
        "deployment is created and the project applied once, and the one run's work is "
        "done once."
    ),
    "lanes": {"postgres-bi_devops_concurrent_apply": ("--postgres",)},
}

LOGIN = "rf_job"
DAY = "2026-12-30"
COMMANDS = 4


class Target(Deployment):
    """A project whose PostgreSQL target no command has touched yet."""

    def __init__(self, journey, name, schema):
        self.journey, self.postgres, self.name, self.schema = journey, True, name, schema
        self.root = journey.root / name
        self.project = self.root / "project"
        self.audit = self.root / "audit"
        for directory in (self.project / "flows", self.audit):
            directory.mkdir(parents=True)
        url = f"postgresql://{LOGIN}@{quote(str(journey.socket), safe='')}/{name}"
        (self.project / "rflow_project.yml").write_text(
            f"version: 1\nname: {name}\ndefault-target: {TARGET}\ntargets:\n"
            f"  {TARGET}:\n    backend: {{postgres: {{url: {json.dumps(url)}, "
            f"schema: {schema}, create-schema: true}}}}\n"
            + settings_yaml(("ops6",)) + limits_yaml(("ops6",)))
        (self.project / "flows" / "ops6.py").write_text(flow_source("ops6"))
        self.env = {**journey.env, "BI_DEVOPS_AUDIT": str(self.audit)}
        self.started = []

    def sql(self, statement):
        return self.journey.sql(self.name, statement).strip()

    def together(self):
        """The four commands, released at once: (exit, stdout, stderr) each."""
        gates = [self.root / f"gate{n}" for n in range(COMMANDS)]
        for gate in gates:
            os.mkfifo(gate)
        processes = [self.start("__sh__", gate) for gate in gates]
        # Opening a FIFO to write waits for its reader: once every one is
        # open, all four commands are at the barrier.
        writers = [open(gate, "w") for gate in gates]
        for writer in writers:
            writer.close()
        outputs = [process.communicate() for process in processes]
        return [(process.returncode, *output) for process, output in zip(processes, outputs)]

    def start(self, *args):
        if args[0] != "__sh__":
            return super().start(*args)
        command = (f'read _ < "$1"; exec "$2" run --target {TARGET} --apply ops6 '
                   f"--run-id first --param day={DAY}")
        process = subprocess.Popen(
            ["sh", "-c", command, "sh", str(args[1]), str(self.journey.flow)],
            cwd=self.project, env=self.env, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True)
        self.started.append(process)
        return process


def scenario(journey, name, schema, setup):
    journey.sql("postgres", f"CREATE DATABASE {name}")
    target = Target(journey, name, schema)
    for statement in setup:
        target.sql(statement)
    may_create = target.sql(f"SELECT has_database_privilege('{LOGIN}', '{name}', 'CREATE')")
    require(may_create == ("t" if name == "missing" else "f"),
            f"{name}: {LOGIN} CREATE on the database: {may_create}")
    try:
        results = target.together()
        codes = [code for code, _, _ in results]
        require(codes == [0] * COMMANDS, f"{name}: exits {codes}\n" + "\n".join(
            f"--- exit {code}\n{out[-1500:]}\n{err[-1500:]}" for code, out, err in results))
        registered = [json.loads(line) for _, out, _ in results for line in out.splitlines()
                      if '"event":"registered"' in line]
        incarnations = {event["deployment_incarnation"] for event in registered}
        require(len(registered) == COMMANDS and len(incarnations) == 1,
                f"{name}: deployment incarnations {incarnations}")
        errors = [err for _, _, err in results]
        created = [err for err in errors if "created" in err]
        # One command makes the changes of generation 1 and names them; each
        # other one says another process applied it (it planned before the
        # winner committed) or says nothing (it planned after: nothing to do).
        changes = [re.findall(r"applied project generation 1 to target shared \((\d+) changes\)",
                              err) for err in errors]
        applied = [found for found in changes if found]
        require(len(created) == 1 and all(len(found) <= 1 for found in changes)
                and len(applied) == 1 and applied[0] != ["0"],
                f"{name}: {len(created)} created and {len(applied)} applied: {errors}")
        for err, found in zip(errors, changes):
            if found:
                continue
            require("rflow: applied " not in err,
                    f"{name}: a command that applied nothing names changes: {err}")
            require("project generation 1 was already applied by another process" in err
                    or "generation" not in err,
                    f"{name}: a losing command's report: {err}")
        for _, out, _ in results:
            exited(name, out)
        owner = target.sql(f"SELECT pg_get_userbyid(nspowner) FROM pg_namespace "
                           f"WHERE nspname = '{schema}'")
        foreign = target.sql(f"SELECT count(*) FROM pg_tables WHERE schemaname = '{schema}' "
                             f"AND tableowner <> '{LOGIN}'")
        schemas = target.sql(f"SELECT count(*) FROM pg_namespace WHERE nspowner = "
                             f"(SELECT oid FROM pg_roles WHERE rolname = '{LOGIN}')")
        require(owner == LOGIN and foreign == "0" and schemas == "1",
                f"{name}: schema owner {owner}, {foreign} foreign tables, {schemas} schemas")
        status = target.json("deploy", "status")
        require(status["pending"] == IDLE, f"{name}: deploy status pending {status['pending']}")
        runs = target.runs()
        require([run["run"] for run in runs] == ["first"], f"{name}: runs {runs}")
        require(target.inspect("first")["state"] == "succeeded", f"{name}: first")
        check_run(target.marks(), "ops6", "first", DAY)
        idle = target.run(f"{name} afterwards")
        require(idle["claimed"] == 0 and idle["pending"] == IDLE, f"{name}: {idle}")
    finally:
        target.stop_started()


def body(journey, postgres):
    journey.sql("postgres", f"CREATE ROLE {LOGIN} LOGIN")
    scenario(journey, "missing", "rf_missing", [f"GRANT CREATE ON DATABASE missing TO {LOGIN}"])
    scenario(journey, "premade", "rf_premade",
             [f"CREATE SCHEMA rf_premade AUTHORIZATION {LOGIN}"])


if __name__ == "__main__":
    raise SystemExit(main(__doc__, "BI devops concurrent apply", body, postgres_only=True))
