"""Run the first project target guide on an exact installed wheel.

    python3 -B tests/installed/first_target.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes the project that
`docs/guides/deploy/scheduled-command.md` shows (its `orders.py` and
`rflow_project.yml` blocks) and runs, verbatim through bash, every command
of the page's SQLite tab or (``--postgres``) its PostgreSQL tab, in order;
every command of that tab must run. On PostgreSQL the target's URL is the
disposable socket-only 16.4 server's (trust authentication, no password),
and the login ``rf_sales`` has ``CREATE`` on the database.

SQLite:

1. ``rflow deploy init --target local`` creates the deployment;
   ``rflow run --target local orders --apply`` applies and runs ``orders``
   to success; ``deploy submit`` records ``orders-2``, the next ``rflow run
   --target local`` runs it, and ``deploy inspect`` reports it succeeded;
2. in a copy of the project without the file, ``rflow run --target local
   orders --apply`` alone creates the file, applies and runs (the page's
   "optional").
3. the page's project file padded with a comment to ``project_yaml_bytes``
   of ``rflow limits native`` is accepted by ``rflow deploy init``; one byte
   more is refused by ``deploy init``, ``rflow project plan --out`` and ``rflow
   run --target local orders --apply`` (exit 2) with
   ``PROJECT_YAML_TOO_LARGE``, the file, its size and the limit, and no
   deployment file is created.

PostgreSQL (``create-schema``):

1. default, schema missing: ``rflow run --target shared orders --apply``
   and ``rflow project plan --target shared`` are refused with
   ``DEPLOY_SCHEMA_MISSING`` (exit 2), the message names the schema,
   ``rflow deploy init``, ``CREATE`` and ``create-schema: true`` and starts
   as the page shows it, and no schema is created;
2. the PostgreSQL tab: ``deploy init``, ``run --apply``, ``deploy submit``,
   ``run`` and ``deploy inspect``, as on SQLite;
3. ``create-schema: true`` (the page's snippet) on a missing schema: ``rflow
   run --target shared orders --apply`` prints the page's line, creates the
   schema and deployment, applies and runs to success;
4. ``create-schema: true`` on that existing deployment: the next ``run
   --apply`` creates nothing (no line, same incarnation) and runs;
5. ``create-schema: true`` for the login ``rf_plain``, which lacks
   ``CREATE`` on the database: refused with ``DEPLOY_PERMISSION`` naming
   ``CREATE``, PostgreSQL's ``permission denied`` and the pre-created
   schema's ``AUTHORIZATION``, and no schema exists;
6. an empty schema an administrator created for ``rf_plain`` (``CREATE
   SCHEMA ... AUTHORIZATION rf_plain``), in a database where it has no
   ``CREATE``: the page's PostgreSQL tab runs as on step 2 (``deploy init``
   reports ``"adopted": true``), and ``create-schema: true`` with ``run
   --apply`` prints the page's line for an existing empty schema,
   initialises another such schema, applies and runs;
7. refusals that change nothing: a schema that holds a table (``deploy
   init``: ``DEPLOY_EXISTS`` naming it; ``run --apply`` with create-schema:
   ``DEPLOY_NOT_FOUND``) and an empty schema owned by another role, of
   which ``rf_plain`` is a member (``DEPLOY_NOT_OWNER`` naming the owner and
   ``ALTER SCHEMA ... OWNER TO rf_plain``, from both commands).
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

PAGE = ROOT / "docs/guides/deploy/scheduled-command.md"
DATABASE, AUTO_DATABASE = "rflow", "rflow_auto"
DOCUMENTED_URL = "postgresql://rf_sales@db.internal:5432/rflow?sslrootcert=/etc/rustflow/ca.pem"
CREATED = "rflow: created PostgreSQL schema and the deployment of target shared (create-schema)"
ADOPTED = ("rflow: created the deployment of target shared in its existing empty PostgreSQL "
           "schema (create-schema)")
OWNED_DATABASE = "rflow_owned"


def blocks(kind):
    """The page's fenced ``kind`` blocks, less their fence's indent (a tab's)."""
    text = PAGE.read_text(encoding="utf-8")
    found = re.findall(rf"^( *)```{kind}\n(.*?)^\1```$", text, re.MULTILINE | re.DOTALL)
    return ["".join(f"{line[len(indent):]}\n" for line in body.splitlines())
            for indent, body in found]


def tab(name):
    """The commands of the page's ``=== "name"`` tab, in order."""
    text = PAGE.read_text(encoding="utf-8")
    match = re.search(rf'^=== "{name}"\n\n((?:    .*\n|\n)*)', text, re.MULTILINE)
    require(match is not None, f"the page has no {name} tab")
    body = textwrap.dedent(match[1])
    commands = re.search(r"^```sh\n(.*?)^```$", body, re.MULTILINE | re.DOTALL)
    require(commands is not None, f"the {name} tab has no sh block")
    return [line for line in commands[1].splitlines() if line.strip()]


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "first-target"
        self.root.mkdir()
        python, = blocks("python")
        project, snippet = blocks("yaml")
        self.flow_file, self.project_text, self.snippet = python, project, snippet
        require(DOCUMENTED_URL in project and DOCUMENTED_URL in snippet,
                "the page's PostgreSQL URL changed; update DOCUMENTED_URL")
        self.socket = quote(str(journey.socket), safe="") if postgres else None

    def url(self, login="rf_sales", database=DATABASE):
        return f"postgresql://{login}@{self.socket}/{database}"

    def project(self, name, text):
        """A project directory with the page's flow and ``text`` as its file."""
        directory = self.root / name
        (directory / "flows").mkdir(parents=True)
        (directory / "flows" / "orders.py").write_text(self.flow_file)
        (directory / "rflow_project.yml").write_text(text)
        return directory

    def socket_text(self, text, login="rf_sales", database=DATABASE, schema="sales"):
        """The page's YAML on the socket server: its URL replaced, the
        password reference dropped (trust authentication)."""
        require("        password: {env: RFLOW_PG_PASSWORD}\n" in text, "no password line")
        text = text.replace("        password: {env: RFLOW_PG_PASSWORD}\n", "")
        return text.replace(DOCUMENTED_URL, self.url(login, database)).replace(
            "schema: sales", f"schema: {schema}")

    def shell(self, label, line, cwd, code=0, error=None):
        """One documented command, verbatim through bash: (stdout, stderr)."""
        result = subprocess.run(["bash", "-c", line], cwd=cwd, env=self.journey.env,
                                capture_output=True, text=True, check=False)
        require(result.returncode == code,
                f"{label}: {line}: expected exit {code}, got {result.returncode}\n"
                f"stdout: {result.stdout}\nstderr: {result.stderr}")
        if error is not None:
            require(error in result.stderr, f"{label}: expected {error}: {result.stderr}")
        return result.stdout, result.stderr

    def flow(self, label, *args, cwd, code=0, error=None):
        """A check the page does not show verbatim."""
        return self.journey.command(label, [self.journey.flow, *map(str, args)], cwd=cwd,
                                    code=code, error=error)

    def ran(self, stdout, label):
        """The run a ``rflow run --target`` started, which succeeded."""
        lines = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        started = [line for line in lines if line.get("action") == "started"]
        require(len(started) == 1, f"{label}: no started run: {lines}")
        exited = [line for line in lines if line.get("event") == "exited"]
        require(exited and exited[-1]["runs"]["failed"] == 0, f"{label}: {lines}")
        return started[0]["run"]

    def state(self, run, target, cwd):
        reply = json.loads(self.flow(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                                     "--target", target, cwd=cwd))
        return reply["state"]

    def schemas(self, database, name):
        return self.journey.sql(database, f"SELECT count(*) FROM pg_namespace "
                                          f"WHERE nspname = '{name}'").strip()

    def tables(self, database, schema):
        return self.journey.sql(database, "SELECT count(*) FROM pg_class c JOIN pg_namespace n "
                                          f"ON n.oid = c.relnamespace WHERE n.nspname = '{schema}'"
                                ).strip()

    def page_tab(self, name, target, cwd, adopted=False):
        """Every command of the tab, in order, with what the page says of each."""
        commands = tab(name)
        expected = [
            f"rflow deploy init --target {target}",
            f"rflow run --target {target} orders --apply",
            f"rflow deploy submit --flow orders --run-id orders-2 --target {target}",
            f"rflow run --target {target}",
            f"rflow deploy inspect --run-id orders-2 --target {target}",
        ]
        require(commands == expected, f"the {name} tab changed: {commands}")
        init, apply, submit, drain, inspect = commands
        created = json.loads(self.shell(name, init, cwd)[0])
        require(created["created"] is True, f"{name}: deploy init: {created}")
        if self.postgres:
            require(created["adopted"] is adopted, f"{name}: deploy init: {created}")
        stdout, stderr = self.shell(name, apply, cwd)
        require("rflow: applied create flow orders" in stderr, f"{name}: applied: {stderr}")
        run = self.ran(stdout, apply)
        require(self.state(run, target, cwd) == "succeeded", f"{name}: {run} did not succeed")
        submitted = json.loads(self.shell(name, submit, cwd)[0])
        require(submitted["run"] == "orders-2", f"{name}: submit: {submitted}")
        require(self.state("orders-2", target, cwd) != "succeeded", "orders-2 ran at submit")
        stdout, _ = self.shell(name, drain, cwd)
        lines = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = [line for line in lines if line.get("event") == "exited"]
        require(exited and exited[-1]["runs"]["failed"] == 0, f"{name}: drain: {lines}")
        reply = json.loads(self.shell(name, inspect, cwd)[0])
        require(reply["state"] == "succeeded", f"{name}: orders-2: {reply}")


def sqlite(case):
    project = case.project("sqlite", case.project_text)
    case.page_tab("SQLite", "local", project)
    require((project / ".rflow/local.db").is_file(), "no SQLite deployment file")
    # The page's "optional": run --apply alone creates the missing file.
    fresh = case.project("sqlite-fresh", case.project_text)
    stdout, stderr = case.shell("fresh", "rflow run --target local orders --apply", fresh)
    require("created the deployment of target local" in stderr, f"fresh: {stderr}")
    case.ran(stdout, "fresh run --apply")
    # The size bound of the project file, on every command that reads it.
    limit = json.loads(case.flow("limits", "limits", "native", cwd=case.root))[
        "project_yaml_bytes"]
    text = case.project_text
    size = len(text.encode())
    at_limit = case.project("sqlite-at-limit", text + "#" + "x" * (limit - size - 2) + "\n")
    require((at_limit / "rflow_project.yml").stat().st_size == limit, "padding")
    created = json.loads(case.shell("at limit", "rflow deploy init --target local", at_limit)[0])
    require(created["created"] is True, f"at limit: deploy init: {created}")
    over = case.project("sqlite-over-limit", text + "#" + "x" * (limit - size - 1) + "\n")
    refusal = (f"rflow: rflow_project.yml: PROJECT_YAML_TOO_LARGE: the file is {limit + 1} "
               f"bytes, over the limit of {limit} bytes")
    for line in ("rflow deploy init --target local",
                 "rflow project plan --target local --out plan.json",
                 "rflow run --target local orders --apply"):
        _, stderr = case.shell("over limit", line, over, code=2)
        require(stderr.startswith(refusal), f"over limit: {line}: {stderr}")
    require(not (over / ".rflow").exists() and not (over / "plan.json").exists(),
            "a refused project file created a deployment or a plan")


def postgres(case):
    journey = case.journey
    for database in (DATABASE, AUTO_DATABASE):
        journey.sql("postgres", f"CREATE DATABASE {database}")
    journey.sql("postgres",
                "CREATE ROLE rf_sales LOGIN; CREATE ROLE rf_plain LOGIN; "
                f"GRANT CREATE ON DATABASE {DATABASE} TO rf_sales; "
                f"GRANT CREATE ON DATABASE {AUTO_DATABASE} TO rf_sales")
    apply = "rflow run --target shared orders --apply"

    # 1. Default: a missing schema is refused by name and nothing is created.
    project = case.project("postgres", case.socket_text(case.project_text))
    shown = next(block for block in blocks("text") if "DEPLOY_SCHEMA_MISSING" in block)
    shown = shown.strip().removesuffix("...").rstrip()
    _, stderr = case.shell("default", apply, project, code=2, error="DEPLOY_SCHEMA_MISSING")
    require(stderr.startswith(shown), f"not as the page shows it:\n{stderr}\n{shown}")
    for text in ("PostgreSQL schema sales does not exist", "`rflow deploy init`",
                 "CREATE on the database", "`create-schema: true`", "nothing was written"):
        require(text in stderr, f"the refusal does not say {text!r}: {stderr}")
    case.flow("plan", "project", "plan", "--target", "shared", "--out", "plan.json",
              cwd=project, code=2, error="DEPLOY_SCHEMA_MISSING")
    require(case.schemas(DATABASE, "sales") == "0", "a refused run created the schema")

    # 2. The page's PostgreSQL tab.
    case.page_tab("PostgreSQL", "shared", project)

    # 3. create-schema on a missing schema: created, applied, run.
    page_yaml = case.project_text.split("  shared:\n")[0]
    auto_text = case.socket_text(page_yaml + case.snippet, database=AUTO_DATABASE)
    require("create-schema: true" in auto_text, "the page's snippet lost create-schema")
    auto = case.project("postgres-auto", auto_text)
    stdout, stderr = case.shell("create-schema", apply, auto)
    require(CREATED in stderr and CREATED in PAGE.read_text(), f"create-schema: {stderr}")
    case.ran(stdout, "create-schema run --apply")
    require(case.schemas(AUTO_DATABASE, "sales") == "1", "the schema was not created")
    status = json.loads(case.flow("status", "deploy", "status", "--target", "shared", cwd=auto))

    # 4. An existing deployment is used as it is.
    stdout, stderr = case.shell("existing", apply, auto)
    require("created" not in stderr, f"existing: created again: {stderr}")
    case.ran(stdout, "existing run --apply")
    again = json.loads(case.flow("status", "deploy", "status", "--target", "shared", cwd=auto))
    require(again["incarnation"] == status["incarnation"], "the deployment was replaced")

    # 5. A login without CREATE on the database.
    denied = case.project("postgres-denied", case.socket_text(
        page_yaml + case.snippet, login="rf_plain", database=AUTO_DATABASE,
        schema="sales_denied"))
    _, stderr = case.shell("no CREATE", apply, denied, code=2, error="DEPLOY_PERMISSION")
    for text in ("cannot create PostgreSQL schema sales_denied", "permission denied",
                 "CREATE on the database", "CREATE SCHEMA sales_denied AUTHORIZATION",
                 "nothing was written"):
        require(text in stderr, f"the permission refusal does not say {text!r}: {stderr}")
    require(case.schemas(AUTO_DATABASE, "sales_denied") == "0", "a denied login made a schema")

    # 6. An empty schema an administrator created for a login without CREATE.
    journey.sql("postgres", f"CREATE DATABASE {OWNED_DATABASE}")
    journey.sql(OWNED_DATABASE,
                "CREATE ROLE rf_other NOLOGIN; GRANT rf_other TO rf_plain; "
                "CREATE SCHEMA sales AUTHORIZATION rf_plain; "
                "CREATE SCHEMA premade AUTHORIZATION rf_plain; "
                "CREATE SCHEMA full_init AUTHORIZATION rf_plain; "
                "CREATE TABLE full_init.kept (x int); ALTER TABLE full_init.kept OWNER TO rf_plain; "
                "CREATE SCHEMA full_run AUTHORIZATION rf_plain; "
                "CREATE TABLE full_run.kept (x int); ALTER TABLE full_run.kept OWNER TO rf_plain; "
                "CREATE SCHEMA foreign_owned AUTHORIZATION rf_other")
    may_create = journey.sql(OWNED_DATABASE, "SELECT has_database_privilege('rf_plain', "
                                             f"'{OWNED_DATABASE}', 'CREATE')").strip()
    require(may_create == "f", f"rf_plain has CREATE on {OWNED_DATABASE}: {may_create}")

    def owned(name, schema, text):
        return case.project(name, case.socket_text(text, login="rf_plain",
                                                   database=OWNED_DATABASE, schema=schema))

    case.page_tab("PostgreSQL", "shared", owned("postgres-owned", "sales", case.project_text),
                  adopted=True)
    adopting = owned("postgres-premade", "premade", page_yaml + case.snippet)
    stdout, stderr = case.shell("create-schema premade", apply, adopting)
    require(ADOPTED in stderr and ADOPTED in PAGE.read_text(), f"premade: {stderr}")
    require(CREATED not in stderr, f"premade: said it created the schema: {stderr}")
    case.ran(stdout, "create-schema run --apply on the empty schema")
    owner = journey.sql(OWNED_DATABASE, "SELECT pg_get_userbyid(relowner) FROM pg_class "
                                        "WHERE oid = 'premade.deployment'::regclass").strip()
    require(owner == "rf_plain", f"the login does not own its deployment: {owner}")

    # 7. A schema that holds anything, or that another role owns, is refused
    #    and stays as it was.
    full = owned("postgres-full-init", "full_init", case.project_text)
    init = "rflow deploy init --target shared"
    _, stderr = case.shell("full init", init, full, code=2, error="DEPLOY_EXISTS")
    for text in ("PostgreSQL schema full_init", "not empty", "table full_init.kept",
                 "never adopted", "nothing was written"):
        require(text in stderr, f"non-empty init does not say {text!r}: {stderr}")
    full_run = owned("postgres-full-run", "full_run", page_yaml + case.snippet)
    _, stderr = case.shell("full run", apply, full_run, code=2, error="DEPLOY_NOT_FOUND")
    for text in ("PostgreSQL schema full_run", "not empty", "table full_run.kept",
                 "never adopted"):
        require(text in stderr, f"non-empty run --apply does not say {text!r}: {stderr}")
    for schema in ("full_init", "full_run"):
        require(case.tables(OWNED_DATABASE, schema) == "1", f"{schema} was written")
    foreign_init = owned("postgres-foreign-init", "foreign_owned", case.project_text)
    foreign_run = owned("postgres-foreign-run", "foreign_owned", page_yaml + case.snippet)
    for label, line, cwd in (("foreign init", init, foreign_init),
                             ("foreign run", apply, foreign_run)):
        _, stderr = case.shell(label, line, cwd, code=2, error="DEPLOY_NOT_OWNER")
        for text in ("PostgreSQL schema foreign_owned", "owned by rf_other",
                     "ALTER SCHEMA foreign_owned OWNER TO rf_plain", "nothing was written"):
            require(text in stderr, f"{label} does not say {text!r}: {stderr}")
    require(case.tables(OWNED_DATABASE, "foreign_owned") == "0", "foreign_owned was written")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-first-target-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                case = Case(journey, args.postgres)
                (postgres if args.postgres else sqlite)(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed first target ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed first target ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
