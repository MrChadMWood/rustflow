"""Console entry point for the Linux local preview."""

import argparse
import contextlib
import importlib
import json
import os
import sys

from . import _project, _ui, local
from .local_config import ConfigSnapshot

_CONFIG_FILE_LIMIT = 48 * 1024
# `rflow catalog` commands that write browser files beside their data when
# rflow-ui is installed, and otherwise name it.
_UI_EXPORTS = frozenset({
    "export-sqlite", "export-postgres", "export-capture", "export-workspace",
    "export-workspace-postgres", "export-engine", "publish-managed",
})
_CONFIG_TYPES = {"bool": bool, "int": int, "str": str}

_RECOVERY_HELP = {
    "recovery-status": "read the deployment namespace, incarnation and active state",
    "recovery-deactivate": "deactivate the expected deployment",
    "recovery-copy": "copy inactive SQLite metadata or stage a supported offline PostgreSQL copy",
    "recovery-validate": "validate the expected inactive deployment",
    "recovery-activate": "activate the expected inactive deployment under a fresh incarnation",
}


# Old command forms whose execution-engine equivalent has qualified
# (`rflow schedules`, `rflow backfills`, `rflow deploy init`, `rflow restore`).
# They still run, but `rflow --help` and the command reference do not list
# them; each is removed when its last bound acceptance case moves.
HIDDEN = frozenset({
    "schedule", "backfill", "provision-postgres", "restore-postgres", *_RECOVERY_HELP,
})


# Commands that the argparse tree does not parse: (command words, owner,
# summary). The owner is a `rflow` module whose `main` parses the command
# (and whose `owns`, when present, may decline it), or "native" for the
# bundled engine. `main` dispatches on the first word; the reference
# generator reads the same table.
DELEGATED = (
    (("rerun", "--parent"), "_local_engine_rerun",
     "rerun selected tasks of an execution-engine run as a new linked run"),
    (("restore",), "_local_engine_rerun",
     "check, deactivate, copy, validate or activate an execution-engine deployment"),
    (("deploy",), "_local_deployment",
     "initialize, inspect or submit runs to a shared deployment"),
    (("worker",), "_local_deployment",
     "run one shared-deployment worker until it is drained"),
    (("workers",), "_local_deployment", "list, drain or inspect shared-deployment workers"),
    (("tasks",), "_local_deployment", "explain which workers may run a task of a shared run"),
    (("policy",), "_local_deployment", "publish or show a shared deployment's worker policy"),
    (("domains",), "_local_deployment", "list, assign or release placement-domain owners"),
    (("maintenance",), "_local_deployment",
     "show a deployment's maintenance jobs, or run the jobs that delete now"),
    (("retention",), "_local_deployment",
     "explain, pin or unpin the retention of a shared deployment's runs"),
    (("schedules",), "_local_deployment",
     "list, show, pause, resume or skip the schedules a project applied"),
    (("triggers",), "_local_deployment",
     "list, show, pause or resume the triggers a project applied"),
    (("backfills",), "_local_deployment",
     "create, list, show, pause, resume, cancel or repair backfill campaigns"),
    (("sensors",), "_local_deployment",
     "list, show, pause, resume, reset or dry-run the sensors a project applied"),
    (("partitions",), "_local_deployment",
     "list or show partition domains, add and retire dynamic keys, or show an asset's status"),
    (("streams",), "_local_deployment",
     "list or show ordered streams, or start a stream and pass a unit"),
    (("sources",), "_local_deployment",
     "list or show the sources capturing tasks poll, page their polls, or reset one"),
    (("consumers",), "_local_deployment",
     "list or show consumers and their pending versions, reprocess one or skip versions"),
    (("limits",), "_local_deployment",
     "list, show, pause or resume the named limits a project applied, or show the "
     "native size limits"),
    (("recovery",), "native",
     "inspect and resolve protected recovery holds, or dry-run a recovery evaluator"),
)


def _delegated_owner(argv):
    # AU-11: `recovery evaluate --dry-run` runs a body here; every other
    # recovery verb is native.
    if argv[:2] == ["recovery", "evaluate"]:
        return "_local_deployment"
    # CAP-05: `lineage imports` reads a deployment; `lineage emit` is parsed
    # here.
    if argv[:2] == ["lineage", "imports"]:
        return "_local_deployment"
    for words, owner, _summary in DELEGATED:
        if argv[:1] == [words[0]]:
            return owner
    return None


def _recovery_help(verb):
    """`rflow recovery VERB --help`: the native engine's usage lines of VERB
    (all of them for a verb it does not list)."""
    try:
        result = local._native((["recovery", "--help"], None), capture=True)
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    text = result.stdout.decode("utf-8", errors="replace")
    lines = [
        line for line in text.splitlines()
        if len(line.split()) > 2 and verb in line.split()[2].split("|")
    ]
    print("\n".join(lines) + "\n" if lines else text, end="")
    return 0 if result.returncode == 0 else 2


def _subparser(parser, *path):
    """The nested command parser at `path` of the argparse tree."""
    for name in path:
        (commands,) = (
            action for action in parser._actions
            if isinstance(action, argparse._SubParsersAction)
        )
        parser = commands.choices[name]
    return parser


# `rflow observation` verbs, their help and their native positional operands.
_OBSERVATION_COMMANDS = (
    ("init", "initialize an owner-private observation workspace", ("intent",)),
    ("register", "enroll an exact local source generation", ("intent", "directory", "registration")),
    ("register-s3", "seal one exact S3 object version as a source generation",
     ("intent", "registration", "object")),
    ("catalog", "select one or two registered generations in turn order",
     ("intent", "source_intent", "second_source_intent")),
    ("step", "apply one bounded turn or resolve its retained receipt", ("intent", "catalog", "directory")),
    ("inspect", "read retained observations without the producer", ("catalog",)),
    ("lineage-snapshot", "read exact source-scoped lineage without the producer", ("catalog", "source_intent")),
    ("intent", "read an exact historical receipt without the producer", ("intent",)),
)
_OBSERVATION_OPERANDS = {verb: operands for verb, _, operands in _OBSERVATION_COMMANDS}


# `rflow --help`: the main journeys first; the command list above them also
# holds owner commands for specialised deployments.
_TOP_LEVEL_EPILOG = """\
A project (rflow_project.yml; target T from its targets: section):
  rflow project flows                    list the project's flows
  rflow project show                     every setting in effect and where it comes from
  rflow run --target T FLOW --apply      apply the project to T (creating a SQLite
                                         target), run FLOW and exit; JSON lines on stdout
  rflow project plan --target T --out plan.json
  rflow project apply plan.json          review, then apply a change
  rflow runs list --target T --newest     the newest runs first (also --flow NAME,
                                         --state STATE)
  rflow deploy inspect --run-id RUN --target T
                                         one run: task states, values, asset checks
  rflow schedules list --target T        schedules (also triggers, sensors, backfills)
  rflow recovery list --target T         held tasks; resolve them with rflow recovery resolve
  rflow worker --target T                a long-running worker for target T (also
                                         --backend NAME or --profile FILE)

One Python file on a local SQLite database:
  rflow run flow.py --db run.sqlite      run it, or continue its unfinished run
  rflow inspect --db run.sqlite          the stored report

More: 'rflow deploy --help' (shared deployments, workers, schedules and run
--target), 'rflow recovery --help' (held tasks), 'rflow --version'."""


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, _message):
        # argparse can include rejected values (such as a misplaced DSN).
        super().error("invalid command arguments; see --help")


# Execution-engine commands also accept a postgresql:// URL; the older
# per-route stores accept only a Unix-socket keyword DSN.
_SOCKET_ONLY = "trusted local PostgreSQL Unix socket via RUSTFLOW_POSTGRES_DSN"


def _add_backend(parser, *, db_help, required=True,
                 postgres_help="PostgreSQL via RUSTFLOW_POSTGRES_DSN"):
    backend = parser.add_mutually_exclusive_group(required=required)
    backend.add_argument("--db", metavar="PATH", help=db_help)
    backend.add_argument("--postgres", action="store_true", help=postgres_help)
    return backend


# `rflow runs list --state`, in the order a run moves through them.
_LISTED_RUN_STATES = (
    "active", "cancelling", "blocked", "cancelled", "failed", "succeeded", "expiring",
)


def _add_target(backend, parser):
    """``--target T`` beside ``backend``'s flags, and ``--project DIR``."""
    backend.add_argument(
        "--target", metavar="T",
        help="target T of the project (rflow_project.yml) instead of --db or --postgres",
    )
    parser.add_argument(
        "--project", metavar="DIR",
        help="with --target, the project directory (default: found from the current one)",
    )


def _target_options(parser, options):
    """``target`` and ``project`` keyword arguments of a parsed command."""
    if options.project is not None and options.target is None:
        parser.error("--project requires --target")
    return {"target": options.target, "project": options.project}


def _add_failure_messages(parser):
    parser.add_argument(
        "--failure-messages", action="store_true",
        help="also publish each failed attempt's redacted failure message "
        "(by default only its failure class)",
    )


def _failure_messages(options):
    return ["--failure-messages"] if options.failure_messages else []


def _add_include_evaluations(parser):
    parser.add_argument(
        "--include-evaluations", action="store_true",
        help="also publish sensor and recovery evaluator runs (by default they are left out)",
    )


def _include_evaluations(options):
    return ["--include-evaluations"] if options.include_evaluations else []


def _add_source(parser):
    parser.add_argument(
        "--source", action="store_true",
        help="also publish each task's source text from the plan's source bundle "
        "(generate.source-in-exports; by default no source)",
    )


def _source(options):
    return ["--source"] if options.source else []


def _add_catalog_export(parser):
    _add_failure_messages(parser)
    parser.add_argument(
        "--runs-per-flow", type=int, metavar="N",
        help="export the newest N runs of each flow whatever their age "
        "(default 200; 0 for none)",
    )
    parser.add_argument(
        "--days", type=int, metavar="N",
        help="export every run created within N days of the newest recorded instant "
        "(default 30; 0 for none)",
    )
    parser.add_argument(
        "--keep-generations", type=int, metavar="N",
        help="after the catalog switches, keep only the served generation and its "
        "N-1 newest predecessors (default: keep every generation)",
    )


def _catalog_export(options):
    args = _failure_messages(options)
    for flag, value in (
        ("--runs-per-flow", options.runs_per_flow),
        ("--days", options.days),
        ("--keep-generations", options.keep_generations),
    ):
        if value is not None:
            args.extend((flag, str(value)))
    return args


def _add_artifact_root(parser):
    parser.add_argument(
        "--artifact-root",
        metavar="PATH",
        help="existing private local artifact store for bytes or declared task objects",
    )


def _add_yaml(parser):
    parser.add_argument("--yaml", metavar="DAG.yaml", help="YAML DAG")


def _add_assets(parser):
    parser.add_argument(
        "--assets", metavar="FILE",
        help="asset roles to read with SOURCE: a YAML file with an assets: mapping",
    )


def _read_config(path):
    try:
        data = local._read_regular_file(path, _CONFIG_FILE_LIMIT, "configuration snapshot")
    except OSError:
        raise ValueError("cannot read configuration snapshot") from None
    try:
        document = json.loads(data.decode("utf-8"), object_pairs_hook=local._unique_object)
    except (ValueError, RecursionError):
        raise ValueError("configuration snapshot must be UTF-8 JSON without duplicate members") from None
    if type(document) is not dict or document.keys() != {"schema", "values"}:
        raise ValueError("configuration snapshot requires exactly schema and values")
    schema = document["schema"]
    if type(schema) is not dict or any(
        type(kind) is not str or kind not in _CONFIG_TYPES for kind in schema.values()
    ):
        raise ValueError("configuration schema must be an object of bool, int, or str type names")
    return ConfigSnapshot(
        document["values"], schema={name: _CONFIG_TYPES[kind] for name, kind in schema.items()}
    )


def _destination(parser, name, value, object_store):
    """A lineage or history destination: a local directory made absolute,
    or ``s3://BUCKET[/PREFIX]`` with ``--object-store``."""
    if value.startswith("s3://"):
        if object_store is None:
            parser.error(f"{name} s3://... needs --object-store FILE")
        if not value[len("s3://"):].split("/", 1)[0]:
            parser.error(f"{name} must be s3://BUCKET[/PREFIX]")
        return value
    if "://" in value:
        parser.error(f"{name} must be a local directory or s3://BUCKET[/PREFIX]")
    if object_store is not None:
        parser.error(f"--object-store applies only to an s3:// {name}")
    return os.path.abspath(value)


def _configured_execution(options):
    if len(options.config) != 1:
        raise ValueError("specify --config only once")
    if (
        options.db is None
        or options.artifact_root is None
        or options.yaml is not None
        or options.keyed_child is not None
        or getattr(options, "object_store", None) is not None
    ):
        raise ValueError("--config requires an unconfigured Python run or resume on SQLite with --artifact-root")
    if getattr(options, "new_run", False):
        raise ValueError("--new-run applies to plans that run on the execution engine, not --config")
    config = _read_config(options.config[0])
    operation = local.run if options.command == "run" else local.resume
    try:
        report = operation(
            options.source,
            options.db,
            config=config,
            artifact_root=options.artifact_root,
            workers=options.workers if options.workers is not None else 1,
            max_attempts=options.max_attempts,
        )
        status = 0
    except local.LocalRunIncomplete as exc:
        report, status = exc.report, exc.returncode
    print(json.dumps(report, separators=(",", ":")))
    return status


def _print_task_summary(report, heading):
    print(f"{heading}: {len(report['tasks'])} tasks")
    for task in report["tasks"]:
        notes = [
            f"{parameter} <- {upstream}.{task.get('input_slots', {}).get(parameter, 'result')}"
            for parameter, upstream in task["inputs"].items()
        ]
        if task.get("after"):
            notes.append("after " + ", ".join(task["after"]))
        notes.extend(
            f"{parameter} <- resource {factory}"
            for parameter, factory in sorted(task.get("resources", {}).items())
        )
        if task.get("trigger_rule", "all_success") != "all_success":
            notes.append(f"trigger {task['trigger_rule']}")
        print(f"  {task['name']}" + (f": {'; '.join(notes)}" if notes else ""))


def _recover(options):
    command = options.command
    if command == "recovery-status":
        return local.recovery_status(options.db, postgres=options.postgres)
    if command == "recovery-copy":
        return local.recovery_copy(
            options.db,
            options.target_db,
            options.expect_incarnation,
            postgres=options.postgres,
            artifact_root=options.artifact_root,
        )
    if command == "recovery-deactivate":
        return local.recovery_deactivate(
            options.expect_incarnation, options.db, postgres=options.postgres
        )
    operation = (
        local.recovery_validate if command == "recovery-validate" else local.recovery_activate
    )
    return operation(
        options.expect_incarnation,
        options.db,
        postgres=options.postgres,
        artifact_root=options.artifact_root,
        object_store=options.object_store,
    )


def build_parser():
    """The `rflow` argparse tree; delegated commands are in `DELEGATED`."""
    parser = _ArgumentParser(
        prog="rflow",
        description=(
            "Run Python task flows: one file on a local database, or the flows of a\n"
            "project (rflow_project.yml) on a target deployment, with schedules,\n"
            "triggers, sensors and workers. Every command has --help."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=_TOP_LEVEL_EPILOG,
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    runs = commands.add_parser(
        "runs",
        help="list a deployment's runs, or operate operator-approved PostgreSQL runs",
        description=(
            "List the execution engine's runs of a SQLite or PostgreSQL deployment "
            "(runs list), or submit, approve, revoke and work operator-approved runs in one "
            "local PostgreSQL database. One deployment operator owns approval for the "
            "database; claims require a current approval."
        ),
        allow_abbrev=False,
    )
    runs_commands = runs.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text in (
        ("submit", "submit one exact plan as a run without approving it"),
        ("approve", "submit if needed and approve one exact plan for a run"),
    ):
        operation = runs_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument("source", metavar="SOURCE", help="trusted UTF-8 Python file")
        operation.add_argument("--run", required=True, metavar="NAME")
        _add_yaml(operation)
        operation.add_argument("--postgres", action="store_true", required=True)
    revoke = runs_commands.add_parser("revoke", help="revoke one run approval", allow_abbrev=False)
    revoke.add_argument("--run", required=True, metavar="NAME")
    revoke.add_argument("--revision", required=True, metavar="SHA256")
    revoke.add_argument("--postgres", action="store_true", required=True)
    status = runs_commands.add_parser("status", help="read approval records", allow_abbrev=False)
    status.add_argument("--postgres", action="store_true", required=True)
    work = runs_commands.add_parser(
        "work", help="claim ready work across the supplied approved runs", allow_abbrev=False,
    )
    work.add_argument(
        "--plan", nargs=2, action="append", required=True, metavar=("NAME", "SOURCE"),
        help="one run and its exact original source (repeat, at most 8)",
    )
    work.add_argument("--postgres", action="store_true", required=True)
    work.add_argument("--workers", type=int, choices=(1, 2), default=1)
    listing_runs = runs_commands.add_parser(
        "list", help="list the execution engine's runs in one deployment", allow_abbrev=False,
        description=(
            "List a deployment's runs as JSON, one page at a time: in run-key order, or "
            "with --newest newest first by creation time (created_at_ms, then run key). "
            "Each run names the flow it was submitted as (null for a submitted plan) and "
            "its state; `rflow deploy inspect --run-id RUN --target T` (or `rflow inspect --run-id "
            "RUN --db PATH`) shows one run's tasks. Pass "
            "the reply's next as --after for the following page; pages stay stable while "
            "runs are created or removed."
        ),
    )
    _add_target(
        _add_backend(listing_runs, db_help="existing execution-engine SQLite database"),
        listing_runs,
    )
    listing_runs.add_argument("--flow", metavar="NAME", help="only the runs of this flow")
    listing_runs.add_argument(
        "--state", choices=_LISTED_RUN_STATES, metavar="STATE",
        help="only the runs in this state: " + ", ".join(_LISTED_RUN_STATES),
    )
    listing_runs.add_argument(
        "--newest", action="store_true", help="newest first, by creation time",
    )
    listing_runs.add_argument("--after", metavar="RUN", help="continue after this run")
    listing_runs.add_argument("--limit", type=int, metavar="N", help="at most N runs (1-256)")
    asset_yaml = commands.add_parser(
        "validate-asset-yaml", help="validate an AssetWorkflow YAML file without running it",
        allow_abbrev=False,
    )
    asset_yaml.add_argument("source", metavar="FILE")
    catalog = commands.add_parser(
        "catalog", help="inspect or publish exact retained catalog evidence", allow_abbrev=False,
        epilog="An export's browser files come from the optional rflow-ui distribution "
        '(pip install "rflow[ui]"); without it an export writes its data only.',
    )
    catalog_commands = catalog.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    ordinary_upstream = catalog_commands.add_parser(
        "upstream", help="read supplied DATA ancestry for one accepted task attempt",
        allow_abbrev=False,
    )
    ancestry_backend = ordinary_upstream.add_mutually_exclusive_group()
    ancestry_backend.add_argument("--postgres", action="store_true", help="active dedicated local PostgreSQL preview")
    ancestry_backend.add_argument("--postgres-profile", metavar="PROFILE",
                                 help="reviewed read-only profile for an inactive named JSON copy")
    ordinary_upstream.add_argument("db", metavar="DB", nargs="?", help="existing private SQLite database")
    ordinary_upstream.add_argument("task", metavar="TASK", help="exact task name")
    ordinary_upstream.add_argument("attempt", metavar="ATTEMPT", help="exact accepted attempt ID")
    export_sqlite = catalog_commands.add_parser(
        "export-sqlite", help="publish a retained old-route SQLite run with optional selected evidence",
        usage="%(prog)s [options] DB DIRECTORY RUN [ASSET ...]", allow_abbrev=False,
    )
    export_sqlite.add_argument("db", metavar="DB", help="owner-private native SQLite database")
    export_sqlite.add_argument("directory", metavar="DIRECTORY", help="dedicated static directory")
    export_sqlite.add_argument("run", metavar="RUN", help="exact retained native run")
    export_sqlite.add_argument("assets", metavar="ASSET", nargs="*", help="selected native asset keys (up to four)")
    export_sqlite.add_argument(
        "--invocations", action="append", nargs="+", metavar="REVISION/TASK",
        help="include up to 64 distinct exact invocation receipts and holds from the selected run",
    )
    export_sqlite.add_argument(
        "--observation", action="append", nargs=3, metavar=("OBS_WORKSPACE", "CATALOG_INTENT", "SOURCE_INTENT"),
        help="include passive lineage from one source in the stock observation journal",
    )
    export_sqlite.add_argument(
        "--transform-metadata", action="append", metavar="PRIVATE_POLICY",
        help="publish one exact observed transform to a new private catalog directory",
    )
    export_sqlite.add_argument(
        "--supplied-inputs", action="append", nargs=3, metavar=("ASSET", "MATERIALIZATION_ID", "COMMIT"),
        help="select the exact accepted SQLite scalar-chain asset and its supplied DATA inputs",
    )
    export_sqlite.add_argument(
        "--ancestry", action="append", nargs=3, metavar=("REVISION", "TASK", "ATTEMPT"),
        help="select exact supplied DATA ancestry for one accepted SQLite named-output consumer",
    )
    export_sqlite.add_argument(
        "--receipt-lineage", action="append", nargs=2, metavar=("INCARNATION", "REVISION"),
        help="select supplied DATA lineage and impact for one settled old-route SQLite revision",
    )
    inactive_ancestry = export_sqlite.add_mutually_exclusive_group()
    inactive_ancestry.add_argument(
        "--retained-upstream", action="append", nargs=2, metavar=("INPUT", "ROOT_PIN"),
        help="with --ancestry, pin a retained publication for this exact supplied input",
    )
    inactive_ancestry.add_argument(
        "--inactive-linked-incarnation", action="append", metavar="INCARNATION",
        help="with --ancestry, pin the inactive named-rerun target's original incarnation",
    )
    inactive_ancestry.add_argument(
        "--inactive-attested-capture", action="append", nargs=4,
        metavar=("NAMESPACE", "INCARNATION", "ARCHIVE_DIR", "BATCH_ID"),
        help="select one original ACKed attested capture from an explicitly inactive SQLite deployment",
    )
    export_sqlite.add_argument(
        "--attested-capture-pins", action="append", metavar="PROFILE",
        help="with --inactive-attested-capture, pin the original capture and evaluation",
    )
    export_postgres = catalog_commands.add_parser(
        "export-postgres", help="publish a retained run from a dedicated PostgreSQL reader",
        allow_abbrev=False,
    )
    export_postgres.add_argument("profile", metavar="PROFILE", help="absolute owner-private reader profile")
    export_postgres.add_argument("directory", metavar="DIRECTORY", help="dedicated static directory")
    export_capture = catalog_commands.add_parser(
        "export-capture", help="publish an exact retained SQLite delivery cut", allow_abbrev=False
    )
    export_capture.add_argument("db", metavar="DB", help="owner-private native SQLite database")
    export_capture.add_argument("directory", metavar="DIRECTORY", help="dedicated static directory")
    export_capture.add_argument("run", metavar="RUN", help="exact retained consumer run")
    export_capture.add_argument("--pins", metavar="PROFILE", required=True)
    export_workspace = catalog_commands.add_parser(
        "export-workspace",
        help="publish every run of up to eight execution-engine or old-route SQLite databases "
        "as one catalog",
        allow_abbrev=False,
    )
    export_workspace.add_argument("directory", metavar="DIRECTORY", help="dedicated static directory")
    export_workspace.add_argument("dbs", metavar="DB", nargs="+", help="owner-private native SQLite database")
    _add_catalog_export(export_workspace)
    export_workspace_postgres = catalog_commands.add_parser(
        "export-workspace-postgres",
        help="publish every run of up to eight PostgreSQL deployments (execution-engine or "
        "old-route, one reader profile each) as one catalog",
        allow_abbrev=False,
    )
    export_workspace_postgres.add_argument("directory", metavar="DIRECTORY", help="dedicated static directory")
    export_workspace_postgres.add_argument(
        "profiles", metavar="PROFILE", nargs="+", help="owner-private reader profile of one deployment"
    )
    _add_catalog_export(export_workspace_postgres)
    export_engine = catalog_commands.add_parser(
        "export-engine",
        help="publish every run of up to eight execution-engine deployments as one catalog",
        allow_abbrev=False,
    )
    export_engine.add_argument("directory", metavar="DIRECTORY", help="dedicated static directory")
    engine_sources = export_engine.add_mutually_exclusive_group(required=True)
    engine_sources.add_argument(
        "--db", metavar="PATH", action="append", help="execution-engine SQLite database (repeatable)",
    )
    engine_sources.add_argument(
        "--postgres", action="store_true",
        help="the execution-engine deployment of RUSTFLOW_POSTGRES_DSN",
    )
    _add_target(engine_sources, export_engine)
    _add_catalog_export(export_engine)
    _add_source(export_engine)
    openlineage_engine = catalog_commands.add_parser(
        "openlineage-engine",
        help="write execution-engine plans and runs as replayable OpenLineage events",
        allow_abbrev=False,
    )
    _add_target(
        _add_backend(openlineage_engine, db_help="existing execution-engine SQLite database"),
        openlineage_engine,
    )
    openlineage_engine.add_argument("--run-id", metavar="RUN", help="one execution-engine run")
    _add_failure_messages(openlineage_engine)
    _add_include_evaluations(openlineage_engine)
    _add_source(openlineage_engine)
    check_sqlite = catalog_commands.add_parser(
        "check-sqlite", help="inspect one exact SQLite version and check", allow_abbrev=False
    )
    check_sqlite.add_argument("db", metavar="DB", help="native SQLite database")
    check_sqlite.add_argument("subject_commit", metavar="SUBJECT_COMMIT")
    check_sqlite.add_argument("materialization_id", metavar="MATERIALIZATION_ID")
    check_sqlite.add_argument("evaluation_commit", metavar="EVALUATION_COMMIT")
    check_postgres = catalog_commands.add_parser(
        "check-postgres", help="inspect one exact PostgreSQL version and check", allow_abbrev=False
    )
    check_postgres.add_argument("profile", metavar="PROFILE", help="owner-private exact check reader profile")
    publish_managed = catalog_commands.add_parser(
        "publish-managed", help="publish one generation from an enrolled SQLite history scope",
        allow_abbrev=False,
    )
    publish_managed.add_argument("profile", metavar="PROFILE", help="absolute owner-private history profile")
    publish_managed.add_argument("request", metavar="REQUEST", help="absolute owner-private generation request")
    managed_selection = publish_managed.add_mutually_exclusive_group()
    managed_selection.add_argument("--capture-pins", metavar="PROFILE", help="exact checked cross-run delivery pins")
    managed_selection.add_argument("--attested-capture-pins", metavar="PROFILE", help="exact original attested capture and evaluation pins")
    capture = commands.add_parser(
        "capture", help="poll sources and retain accepted batches locally", allow_abbrev=False
    )
    capture_commands = capture.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text in (
        ("init", "create a fresh local capture workspace"),
        ("record", "accept a completed batch or explicit empty poll"),
        ("poll", "observe and accept an exact sealed orders snapshot window"),
        ("task-poll", "run an owner-issued poll as a task"),
        ("task-receipt", "inspect the exact owner-issued poll without reading its source"),
        ("scheduled-register", "register one owner-issued capture occurrence"),
        ("scheduled-wake", "accept one explicit wake for the registered occurrence"),
        ("scheduled-poll", "hand off or resolve one exact retained capture occurrence"),
        ("append-inbox-init", "create a private SQLite materialization inbox"),
        ("append-inbox-record", "record an exact sealed JSON landing (or a declared group) once in the inbox"),
        ("append-inbox-recover", "hold an expired inbox delivery without reapplying it"),
        ("ordered-init", "bind a fixed local inbox or PostgreSQL destination to the first PostgreSQL orders landing"),
        ("ordered-sensor-wake", "retain one explicit sensor decision for the bound PostgreSQL orders merge"),
        ("ordered-deliver", "deliver one exact PostgreSQL orders landing (or a declared group) to the bound inbox or PostgreSQL destination"),
        ("ordered-status", "read the original ordered PostgreSQL delivery receipt or hold"),
        ("ordered-recover", "hold an expired ordered PostgreSQL delivery without reapplying it"),
        ("ordered-reconcile", "confirm an authorized held delivery from its original inbox or destination receipt"),
        ("run-linked", "run a DAG with an exact accepted capture as input"),
        ("checkpoint", "read the accepted source position"),
        ("pending", "select an exact pending page at a retained source cut"),
        ("fetch", "write one exact accepted batch to stdout after byte verification"),
        ("repair-landing", "restore exact landing bytes from a backup for settled stock orders capture"),
        ("freshness", "assess one exact landing's recency or owner-attested event-time prefix"),
    ):
        operation = capture_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument("directory", metavar="DIRECTORY", help="local capture workspace")
        if verb in ("init", "task-poll", "task-receipt", "checkpoint", "pending"):
            operation.add_argument("--postgres", action="store_true", help="dedicated local PostgreSQL Unix socket")
        if verb in ("checkpoint", "pending"):
            operation.add_argument("--plan", metavar="FILE",
                                   help="with --postgres: any owner-issued plan of this workspace")
        if verb == "run-linked":
            operation.add_argument("graph", metavar="DAG.py")
            operation.add_argument("--plan", metavar="FILE", required=True)
            operation.add_argument("--materialization", required=True)
            operation.add_argument("--producer", metavar="TASK", required=True)
            operation.add_argument("--db", required=True, help="fresh SQLite target")
            operation.add_argument("--artifact-root", required=True, help="private target artifact directory")
            operation.add_argument("--max-attempts", type=int, choices=(1,))
        elif verb in ("task-poll", "task-receipt") or verb.startswith("scheduled-"):
            operation.add_argument("--plan", metavar="FILE", required=True, help="owner-private issued poll plan")
            if verb == "task-receipt":
                operation.add_argument("--landing-schema", action="store_true",
                                       help="verify retained bytes and observe the exact stock orders landing schema")
                operation.add_argument("--commit", help="exact accepted commit from the receipt")
                operation.add_argument("--materialization", help="exact landing materialization from the receipt")
            if verb in ("task-poll", "scheduled-poll"):
                operation.add_argument("--snapshot", metavar="FILE", required=True)
                operation.add_argument("--declaration", metavar="PYTHON", help="Python task pinned by the owner plan")
            if verb == "scheduled-wake":
                operation.add_argument("--observed-utc", type=int, required=True, help="explicit wake time as Unix seconds")
            if verb == "scheduled-poll":
                operation.add_argument("--evaluation", required=True, help="exact retained wake evaluation")
        elif verb.startswith("append-inbox-"):
            if verb != "append-inbox-recover":
                operation.add_argument("--destination", metavar="INBOX", required=True)
                operation.add_argument(
                    "--grouped", action="store_true",
                    help="declare (init) or use an atomic source-order group target instead of strict per-landing delivery",
                )
            # Repeat --plan/--commit/--materialization once per group member in
            # source order. Strict delivery, recovery and grouped init name exactly one.
            operation.add_argument("--plan", metavar="FILE", action="append",
                                   required=verb != "append-inbox-init")
            operation.add_argument("--commit", action="append", required=verb != "append-inbox-init")
            operation.add_argument("--materialization", action="append",
                                   required=verb != "append-inbox-init")
            if verb != "append-inbox-init":
                operation.add_argument("--target-incarnation", required=True)
        elif verb == "ordered-sensor-wake":
            operation.add_argument("--plan", metavar="FILE", required=True, help="initial bound owner capture plan")
            operation.add_argument("--target-incarnation", required=True)
            operation.add_argument("--cut", type=int, required=True, help="exact accepted source revision")
            operation.add_argument("--expected-revision", type=int, required=True, help="original sensor cursor revision")
            operation.add_argument("--reader", choices=("orders-v1", "orders-v2"), required=True)
        elif verb.startswith("ordered-"):
            operation.add_argument("--plan", metavar="FILE", required=True)
            destination_mode = operation.add_mutually_exclusive_group()
            destination_mode.add_argument("--normalize-orders", action="store_true",
                                          help="append fixed nullable-currency audit rows")
            destination_mode.add_argument("--merge-orders", action="store_true",
                                          help="merge one order into the fixed local business row")
            destination_mode.add_argument(
                "--grouped", action="store_true",
                help="declare (init) or use an atomic source-order group contract on the plain inbox",
            )
            operation.add_argument(
                "--after-empty", metavar="FILE",
                help="root a strict plain-inbox target at this accepted explicitly empty poll plan",
            )
            operation.add_argument(
                "--predicate", choices=("task-success", "materialization"), metavar="PREDICATE",
                help="with --after-empty: what the empty poll must satisfy before its successor "
                "(task-success or materialization)",
            )
            operation.add_argument(
                "--successor-plan", metavar="FILE",
                help="with --after-empty: the first nonempty plan after the empty poll (default --plan)",
            )
            if verb in ("ordered-init", "ordered-deliver", "ordered-reconcile"):
                target = operation.add_mutually_exclusive_group(required=True)
                target.add_argument("--destination", metavar="INBOX")
                target.add_argument(
                    "--destination-postgres", action="store_true",
                    help="stock PostgreSQL destination: writer via RUSTFLOW_DESTINATION_POSTGRES_DSN, "
                         "read-only lookup via RUSTFLOW_DESTINATION_LOOKUP_DSN",
                )
            if verb != "ordered-init":
                operation.add_argument("--target-incarnation", required=True)
                operation.add_argument("--cut", type=int, required=True)
                operation.add_argument("--prior-plan", metavar="FILE")
                operation.add_argument("--group-plan", metavar="FILE", action="append", default=[],
                                       help="further group member landing plan in source order (with --grouped)")
                operation.add_argument("--reader", metavar="VERSION",
                                       help="exact historical reader: orders-v1 or orders-v2")
                operation.add_argument("--sensor-evaluation", help="require this retained merge sensor handoff")
            if verb == "ordered-reconcile":
                operation.add_argument("--attempt", required=True)
                operation.add_argument("--hold-generation", type=int, required=True)
        elif verb != "init":
            operation.add_argument("source", metavar="SOURCE", help="stable source name")
        if verb == "record":
            operation.add_argument("--expect-revision", type=int, required=True)
            for pin in ("cursor", "window", "schema"):
                operation.add_argument(f"--{pin}", metavar="SHA256", required=True)
            poll = operation.add_mutually_exclusive_group(required=True)
            poll.add_argument("--batch", metavar="FILE", help="nonempty regular file, at most 64 KiB")
            poll.add_argument("--empty", action="store_true", help="explicitly completed empty poll")
        elif verb == "poll":
            operation.add_argument("--snapshot", metavar="FILE", required=True)
            operation.add_argument("--snapshot-sha256", metavar="SHA256", required=True)
            operation.add_argument("--expect-revision", type=int, required=True)
            operation.add_argument("--after", type=int, required=True)
            operation.add_argument("--through", type=int, required=True)
            operation.add_argument("--source-attestation", metavar="FILE")
            operation.add_argument("--attestation-sha256", metavar="SHA256")
            operation.add_argument("--event-time-policy", metavar="FILE")
            operation.add_argument("--policy-sha256", metavar="SHA256")
        elif verb == "pending":
            operation.add_argument("--cut", type=int, required=True)
            operation.add_argument("--after", type=int, default=0)
            operation.add_argument("--limit", type=int, default=32)
            for key in ("consumer", "target", "target-incarnation", "policy"):
                operation.add_argument(f"--{key}", required=True)
            operation.add_argument(
                "--reader", metavar="SCHEMA_SHA256=READER_SHA256", action="append", default=[]
            )
        elif verb in ("fetch", "freshness", "repair-landing"):
            operation.add_argument("--revision", type=int, required=True)
            operation.add_argument("--commit", required=True)
            operation.add_argument("--materialization", required=True)
            if verb == "freshness":
                clock = operation.add_mutually_exclusive_group(required=True)
                clock.add_argument("--at-ms", type=int, help="explicit Unix-ms recency clock cut")
                clock.add_argument("--at-unix-seconds", type=int, help="exact policy event-time evaluation cut")
                operation.add_argument("--max-age-ms", type=int, help="positive maximum age in ms for recency")
            elif verb == "repair-landing":
                operation.add_argument("--file", metavar="BACKUP", required=True, help="exact accepted landing bytes")
    environment = commands.add_parser(
        "environment", help="show local environment diagnostics as JSON", allow_abbrev=False
    )
    environment.add_argument(
        "--db", metavar="PATH", help="read the launch diagnostics from an existing SQLite run"
    )
    plan = commands.add_parser(
        "plan", help="show the static DAG without running it", allow_abbrev=False
    )
    plan.add_argument("source", metavar="SOURCE", help="trusted UTF-8 Python file")
    _add_yaml(plan)
    _add_assets(plan)
    plan.add_argument("--json", action="store_true", help="show the YAML DAG plan as JSON")
    _project.add_parser(commands)
    listing = commands.add_parser(
        "list", help="list tasks and direct dependencies from source", allow_abbrev=False
    )
    listing.add_argument("source", metavar="SOURCE", help="UTF-8 Python file")
    _add_yaml(listing)
    _add_assets(listing)
    listing.add_argument("--json", action="store_true", help="show the task list as JSON")
    explain = commands.add_parser(
        "explain", help="explain which workers may run one task of a run, as JSON",
        allow_abbrev=False,
    )
    explain.add_argument("--run-id", metavar="RUN", required=True, help="execution-engine run")
    _add_target(_add_backend(explain, db_help="existing execution-engine SQLite database"), explain)
    explain.add_argument(
        "--task", metavar="NAME", action="append", required=True, help="exact task name",
    )
    materialize = commands.add_parser(
        "materialize",
        help="materialize declared assets (all, or the selected keys and what they need)",
        description=(
            "Without --artifact-root, --completed-empty, --empty-asset and --yaml, run the "
            "plan on the execution engine like rflow run, which records every declared asset "
            "with its task's accepted success; repeat --asset KEY to run only the producers "
            "of those keys and the tasks they depend on. A subsettable producer materializes "
            "exactly the selected keys it declares; any other producer materializes all of "
            "its assets. The report is the engine run report. "
            "With --artifact-root, materialize one to four assets from one producer with one worker. "
            "SQLite and PostgreSQL support a root producer with up to three followers. "
            "Both also support one root prerequisite directly before the producer "
            "and up to two followers. On either backend, the producer may bind that "
            "prerequisite's committed scalar result (None, bool, or signed 64-bit integer) "
            "or up to 2 KiB of committed bytes verified against the same-host artifact store "
            "reference, via one named input instead of after. "
            "Followers must depend directly or transitively "
            "on the producer via after and may also name the prerequisite. "
            "Both backends also support two named producer inputs from two distinct roots. "
            "Both roots must commit scalar results, not bytes, before the producer can run. "
            "This shape allows no producer after and at most one "
            "control-only follower. The follower must name the producer in after and "
            "may also name either or both roots. "
            "SQLite also supports exactly two scalar tasks in a named DATA chain "
            "ending at a producer of one required asset, without after edges or followers. "
            "Only the producer declares assets. No retries. "
            "Return bytes for one asset or a dict of bytes for exactly the declared assets, "
            "up to 2 KiB total, independent of the input limit. "
            "On either backend, --asset KEY selects one output from a sole producer with "
            "subsettable=True and two to four declared keys. It takes only requested_asset "
            "and returns up to 2 KiB of bytes. On either backend, repeat --asset to select two "
            "distinct keys from a sole subsettable producer declaring three or four keys. "
            "It takes only requested_assets (a sorted list) and returns a dict of bytes "
            "for exactly those two keys, up to 2 KiB total. With --dry-run, show the "
            "static impact (every sibling of a non-subsettable producer) without a backend or artifact store."
        ),
        epilog=(
            "Multi-task reports list all non-producer tasks in downstream, including the "
            "prerequisites. A sole named prerequisite returning bytes reports a local artifact reference, "
            "not the bytes. A failed prerequisite leaves the producer pending without evidence "
            "and followers blocked (exit 1); independent roots still run. "
            "An uncertain prerequisite outcome produces no execution report. "
            "If prerequisite bytes are missing or corrupt, "
            "the producer does not run and there is no execution report (exit 2); use "
            "inspect-materialization to read the held producer state."
        ),
        allow_abbrev=False,
    )
    materialize.add_argument("source", metavar="SOURCE", help="trusted UTF-8 Python file")
    materialize.add_argument("--yaml", metavar="ASSETS.yaml", help="one required asset on SQLite")
    _add_backend(materialize, db_help="new SQLite database", required=False, postgres_help=_SOCKET_ONLY)
    materialize.add_argument(
        "--artifact-root", metavar="ABS", help="existing private artifact store"
    )
    materialize.add_argument(
        "--completed-empty", action="store_true",
        help=(
            "record coverage on either backend when one standalone producer returns "
            "COMPLETED_EMPTY for one asset; no artifact store"
        ),
    )
    materialize.add_argument(
        "--empty-asset", metavar="KEY", action="append",
        help=(
            "on either backend, pin COMPLETED_EMPTY for one key of a standalone "
            "two-asset producer; the other key returns up to 2 KiB of local bytes"
        ),
    )
    materialize.add_argument(
        "--asset", metavar="KEY", action="append",
        help="exact declared key (repeatable; with --artifact-root, repeat once to select a pair)",
    )
    materialize.add_argument(
        "--dry-run", action="store_true", help="preview impact without execution"
    )
    inspect_materialization = commands.add_parser(
        "inspect-materialization", help="read one asset's stored report", allow_abbrev=False,
        description=(
            "Read one asset's stored report. On an execution-engine deployment (project "
            "targets and engine runs) it is the asset's newest materialization: the run and "
            "task that recorded it, its check verdicts and a small plain value; exit 1 with "
            '"materialization": null when the asset has none.'
        ),
    )
    inspect_materialization.add_argument(
        "asset", metavar="ASSET", help="exact declared asset key"
    )
    _add_target(
        _add_backend(
            inspect_materialization, db_help="existing SQLite database",
            postgres_help=_SOCKET_ONLY,
        ),
        inspect_materialization,
    )
    for verb, help_text, source_help, db_help in (
        (
            "run",
            "run a local Python DAG, or continue its unfinished run",
            "trusted UTF-8 Python file",
            "SQLite database that holds many runs (a new file for a plan that uses a feature "
            "the execution engine does not run yet)",
        ),
        (
            "resume",
            "continue a submitted DAG, with or without a retry policy",
            "exact original complete UTF-8 Python file",
            "existing SQLite database",
        ),
    ):
        command = commands.add_parser(verb, help=help_text, allow_abbrev=False)
        command.add_argument(
            "source", metavar="SOURCE", help=source_help,
            **({"nargs": "?"} if verb == "run" else {}),
        )
        _add_yaml(command)
        _add_assets(command)
        backend = _add_backend(command, db_help=db_help)
        command.add_argument(
            "--check", action="store_true",
            help="check the request against the native admission table; print diagnostics "
            "as JSON and exit 1 if refused, without running",
        )
        if verb == "run":
            run = command
            run.epilog = (
                "Runs with --postgres and --artifact-root support built-in JSON v1 task "
                "objects. The project form is rflow run --target T [FLOW] [--run-id RUN] "
                "[--param KEY=VALUE]... [--project DIR] [--apply] [worker options such as "
                "--idle-exit SECONDS, --max-wall DURATION, --max-items N and --role R]; "
                "`rflow deploy --help` describes it."
            )
            backend.add_argument(
                "--retained", metavar="NAME", action="append",
                help="launch one owner-approved retained named execution (Linux SQLite)",
            )
            run.add_argument(
                "--expect-incarnation", metavar="ID", action="append",
                help="explicit first run in the exact deployment from provision-postgres",
            )
            run.add_argument(
                "--target", metavar="T",
                help="the single scheduled-job command on target T of the project: refuse "
                "with PROJECT_NOT_APPLIED (exit 2, nothing written) unless the target applied "
                "the project as it is, or with --apply apply it first as `rflow project apply` "
                "would (never pruning or taking ownership); start a new "
                "run of FLOW (a project flow name, in place of SOURCE; with --param "
                "KEY=VALUE, repeated, the run's parameters, which a task body reads with "
                "rflow.local.run_context(); exit 3 with "
                "RUN_LIMIT_REACHED when its max-active-runs with on-limit skip refuses it), "
                "then work on every unfinished run, evaluate the target's due schedules and run "
                "the ticks they request (the automation role; without FLOW it starts no run of its "
                "own), and do due maintenance within the worker "
                "options --role, --max-wall and --max-items, and exit (1 when a run it "
                "started or worked on failed, 4 when one is blocked, 5 when one was "
                "cancelled); maintenance that deletes "
                "runs only where the target's auto-maintenance is on (off for SQLite; see "
                "`rflow deploy --help` and `rflow maintenance run`)",
            )
            run.add_argument(
                "--new-run", action="store_true",
                help="start a new run even when an unfinished run of this plan exists "
                "(without it, run continues that run and starts one only when there is none)",
            )
            run.add_argument(
                "--partition", metavar="[DOMAIN=]KEY", action="append",
                help="run the partition KEY of the plan's partitioned assets (repeatable); "
                "DOMAIN may be left out when the assets use one partition domain",
            )
            run.add_argument(
                "--partitions", metavar="[DOMAIN=]FIRST..LAST|all", action="append",
                help="run the partitions from FIRST to LAST (inclusive), or all of them",
            )
            run.add_argument(
                "--asset", dest="select_assets", metavar="KEY", action="append",
                help="run only the tasks that materialize asset KEY and the tasks they need "
                "(repeatable); the rest are skipped, and inputs are read from stored records",
            )
            run.add_argument(
                "--dry-run", action="store_true",
                help="show the partitions each task would run (its port slices) and write nothing",
            )
        _add_artifact_root(command)
        command.add_argument(
            "--object-store", metavar="FILE",
            help=(
                "JSON configuration of an S3-compatible bucket for task values above the "
                "inline limit (SQLite or PostgreSQL; with or without --artifact-root); keep "
                "it mode 0600: one other users can read is used after a warning"
            ),
        )
        command.add_argument(
            "--trust-codecs", action="store_true",
            help="allow pickle and custom codecs to encode and decode this run's values",
        )
        command.add_argument(
            "--keyed-child", metavar="FUNCTION",
            help="pin a leaf function for one JSON producer (Python SQLite)",
        )
        command.add_argument(
            "--config", metavar="FILE", action="append",
            help="nonsecret UTF-8 JSON snapshot (schema and values; Python SQLite with --artifact-root)",
        )
        command.add_argument(
            "--max-attempts", type=int,
            help="stop after this many attempts and leave the run resumable (1 for a plan "
            "that uses a feature the execution engine does not run yet: unconfigured "
            "local object plans with one worker)",
        )
        command.add_argument(
            "--slots", type=int, metavar="N",
            help="run a scalar DAG on the execution engine with N concurrent task bodies "
            "(0 submits without executing); refused for a plan that uses a feature the "
            "execution engine does not run yet",
        )
        command.add_argument(
            "--run-id", metavar="RUN",
            help="execution-engine run name, a request key that is safe to repeat; many runs "
            "share one deployment (without it, run and resume continue the one unfinished "
            "run of this plan)",
        )
        command.add_argument(
            "--workers", type=int, metavar="N",
            help="concurrent task bodies (1 to 64; 1 or 2 for a plan that uses a feature "
            "the execution engine does not run yet)",
        )
    resume_linked = commands.add_parser(
        "resume-linked",
        help="continue eligible work in an existing linked rerun target",
        description=(
            "Continue a linked rerun target. With --postgres, "
            "set RUSTFLOW_POSTGRES_DSN to the target database, not the parent."
        ),
        allow_abbrev=False,
    )
    resume_linked.add_argument(
        "source", metavar="ORIGINAL", help="exact original complete UTF-8 Python file"
    )
    _add_yaml(resume_linked)
    resume_linked.add_argument(
        "--check", action="store_true",
        help="check the request against the native admission table; print diagnostics "
        "as JSON and exit 1 if refused, without running",
    )
    _add_backend(resume_linked, db_help="existing linked SQLite target", postgres_help=_SOCKET_ONLY)
    resume_linked.add_argument(
        "--repair-source",
        metavar="EDITED",
        help="exact repair source used to create the target (repaired targets only)",
    )
    resume_linked.add_argument("--workers", type=int, choices=(1, 2), default=1)
    _add_artifact_root(resume_linked)
    resume_linked.add_argument(
        "--max-attempts", type=int, choices=(1,),
        help="stop after one attempt (linked object targets with one worker)",
    )
    rerun = commands.add_parser(
        "rerun",
        help="select tasks by name or declared asset key",
        description="Select at least one --task or --asset seed from a local run.",
        allow_abbrev=False,
    )
    rerun.add_argument(
        "source", metavar="SOURCE", help="exact original complete UTF-8 Python file"
    )
    _add_yaml(rerun)
    rerun.add_argument(
        "--check", action="store_true",
        help="check the request against the native admission table; print diagnostics "
        "as JSON and exit 1 if refused, without running",
    )
    parent = rerun.add_mutually_exclusive_group(required=True)
    parent.add_argument("--from-db", metavar="PATH", help="parent SQLite database")
    parent.add_argument(
        "--postgres",
        action="store_true",
        help="parent local PostgreSQL database via RUSTFLOW_POSTGRES_DSN",
    )
    rerun.add_argument(
        "--task",
        metavar="NAME",
        action="append",
        help="task name (repeatable)",
    )
    rerun.add_argument(
        "--asset",
        metavar="KEY",
        action="append",
        help="exact declared asset key; select its whole producer task (repeatable)",
    )
    rerun.add_argument(
        "--include-downstream",
        action="store_true",
        help="include all transitive descendants of the task and asset seeds",
    )
    rerun.add_argument(
        "--include-upstream",
        action="store_true",
        help="then add required predecessors without retained accepted success",
    )
    rerun.add_argument(
        "--repair-source",
        metavar="PATH",
        action="append",
        help="one trusted UTF-8 Python file containing all edited task bodies "
        "(requires --repair-task)",
    )
    rerun.add_argument(
        "--repair-task",
        metavar="NAME",
        action="append",
        help="distinct explicit --task whose body was edited "
        "(repeatable; requires --repair-source)",
    )
    destination = rerun.add_mutually_exclusive_group(required=True)
    destination.add_argument(
        "--db", metavar="PATH", help="fresh target SQLite database"
    )
    destination.add_argument(
        "--target-database",
        metavar="NAME",
        help="precreated empty database on the same local endpoint (requires --postgres)",
    )
    destination.add_argument(
        "--dry-run",
        action="store_true",
        help="explain selection and reuse without executing",
    )
    rerun.add_argument("--workers", type=int, choices=(1, 2), default=1)
    rerun.add_argument(
        "--max-attempts", type=int, choices=(1,),
        help="stop after one attempt (one worker, linked managed object execution only)",
    )
    _add_artifact_root(rerun)
    inspect = commands.add_parser(
        "inspect", help="read the stored report", allow_abbrev=False
    )
    inspect_selection = _add_backend(inspect, db_help="existing SQLite database")
    _add_target(inspect_selection, inspect)
    inspect_selection.add_argument(
        "--retained", metavar="NAME", action="append",
        help="read one owner-provisioned retained named execution (Linux SQLite)",
    )
    inspect.add_argument(
        "--attempts", action="store_true",
        help="read recorded run, worker and attempt lifecycle instants instead of the task report",
    )
    inspect.add_argument("--run-id", metavar="RUN", help="read one execution-engine run")
    cancel = commands.add_parser(
        "cancel", help="request cancellation of one stored task or the whole run",
        allow_abbrev=False,
    )
    cancel.add_argument("task", metavar="TASK", nargs="?", help="exact task name")
    cancel.add_argument(
        "--run", action="store_true",
        help="record a run-wide cancellation intent and report each task's winner "
        "(with --run-id, of that run)",
    )
    cancel.add_argument(
        "--run-id", metavar="RUN",
        help="cancel TASK, or with no TASK the whole run, of this execution-engine run",
    )
    _add_target(_add_backend(cancel, db_help="existing SQLite database"), cancel)
    restore = commands.add_parser(
        "artifact-restore",
        help="put back exact bytes of an accepted stored value or named output",
        allow_abbrev=False,
    )
    restore.add_argument("task", metavar="TASK", help="exact task name")
    restore.add_argument("file", metavar="FILE", help="file containing an exact copy")
    restore.add_argument("--slot", action="append", metavar="SLOT", help="exact accepted named output slot")
    _add_backend(restore, db_help="existing SQLite database", postgres_help=_SOCKET_ONLY)
    restore.add_argument(
        "--artifact-root",
        metavar="ROOT",
        help="the run's private local artifact store",
    )
    restore.add_argument(
        "--object-store",
        metavar="CONFIG",
        help="the run's S3-compatible bucket configuration (execution-engine runs; "
        "keep it mode 0600: one other users can read is used after a warning)",
    )
    restore.add_argument(
        "--run-id", metavar="RUN",
        help="the execution-engine run, when the deployment holds several",
    )
    restore_materialization = commands.add_parser(
        "artifact-restore-materialization",
        help="restore exact bytes for one accepted materialization output",
        allow_abbrev=False,
    )
    restore_materialization.add_argument(
        "asset", metavar="ASSET", help="exact asset key"
    )
    restore_materialization.add_argument(
        "file", metavar="FILE", help="file containing an exact copy"
    )
    _add_backend(restore_materialization, db_help="existing SQLite database", postgres_help=_SOCKET_ONLY)
    restore_materialization.add_argument(
        "--artifact-root",
        metavar="ROOT",
        required=True,
        help="original private artifact store",
    )
    provision = commands.add_parser(
        "provision-postgres",
        help="prepare one empty dedicated Unix-socket PostgreSQL deployment for its first JSON run",
        allow_abbrev=False,
    )
    provision.add_argument(
        "--artifact-root", metavar="ABS", required=True, help="existing private artifact root"
    )
    for verb, help_text in _RECOVERY_HELP.items():
        recovery = commands.add_parser(verb, help=help_text, allow_abbrev=False)
        _add_backend(recovery, db_help="existing SQLite database", postgres_help=_SOCKET_ONLY)
        if verb == "recovery-copy":
            recovery.add_argument(
                "--target-db", metavar="PATH", help="fresh target path (SQLite only)"
            )
        if verb != "recovery-status":
            recovery.add_argument(
                "--expect-incarnation",
                metavar="ID",
                required=True,
                help="existing incarnation from recovery-status",
            )
        if verb in ("recovery-copy", "recovery-validate", "recovery-activate"):
            recovery.add_argument(
                "--artifact-root",
                metavar="ABS",
                help="absolute path to the retained artifact store",
            )
        if verb in ("recovery-validate", "recovery-activate"):
            recovery.add_argument(
                "--object-store", metavar="FILE", type=os.path.abspath,
                help="PostgreSQL only: versioned S3 store configuration holding the objects",
            )
    mapped = commands.add_parser(
        "mapped", help="bind and run a SQLite DAG over a registered weekly or monthly window",
        description=(
            "Owner-provisioned SQLite window and partition registry routes, each prepared by its "
            "own profile or registry. A project's partition domains are `rflow partitions`."
        ),
        allow_abbrev=False,
    )
    mapped_commands = mapped.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    bind_window = mapped_commands.add_parser(
        "bind-window", help="check DAG inputs against a pinned monthly or weekly window",
        allow_abbrev=False,
    )
    bind_window.add_argument("profile", metavar="PROFILE")
    bind_window.add_argument("graph", metavar="GRAPH")
    for verb, help_text in (
        ("run-window", "start a SQLite DAG with a pinned window"),
        ("resume-window", "resume a SQLite DAG with its original pinned window"),
    ):
        command = mapped_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        command.add_argument("profile", metavar="PROFILE")
        command.add_argument("graph", metavar="GRAPH")
        for flag in ("db", "window-pin", "plan-revision"):
            command.add_argument(f"--{flag}", required=True)
        command.add_argument("--exact-input-pin", help="required when the profile declares an exact input")
        command.add_argument("--publication-pin", help="required for an independently selected publication month")
        command.add_argument("--max-attempts", type=int, choices=(1,))
        command.add_argument("--artifact-root", help="existing private CAS root for a selected civil publication")
        if verb == "resume-window":
            command.add_argument("--incarnation", help="original incarnation; required for civil publication")
    inspect_window = mapped_commands.add_parser(
        "inspect-window", help="read exact SQLite input receipts for a checked window",
        allow_abbrev=False,
    )
    inspect_window.add_argument("profile", metavar="PROFILE")
    for flag in ("db", "window-pin", "graph-revision", "incarnation"):
        inspect_window.add_argument(f"--{flag}", required=True)
    inspect_window.add_argument("--exact-input-pin", help="required when the profile declares an exact input")
    inspect_window.add_argument("--publication-pin", help="required for an independently selected publication month")
    for verb, help_text in (
        ("init-partitions", "initialize an owner-private partition registry"),
        ("register-partition", "register one immutable partition membership or sparse space"),
    ):
        command = mapped_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        command.add_argument("registry", metavar="REGISTRY")
        if verb == "register-partition":
            command.add_argument("declaration", metavar="DECLARATION")
        command.add_argument("intent", metavar="INTENT")
    check = commands.add_parser(
        "check", help="run one owner-approved SQLite text check",
        description=(
            "Evaluate one text check an owner provisioned in a SQLite workspace. Asset checks "
            "declared on a task (`checks=`) are evaluated when the task runs; `rflow deploy "
            "inspect` and `rflow inspect-materialization` show their verdicts."
        ),
        allow_abbrev=False,
    )
    check_commands = check.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    evaluate_check = check_commands.add_parser(
        "evaluate", help="evaluate one owner-provisioned check by name", allow_abbrev=False
    )
    evaluate_check.add_argument("name", metavar="NAME", help="owner-provisioned logical name")
    restore_postgres = commands.add_parser(
        "restore-postgres",
        help="stage, verify or activate a quarantined private PostgreSQL copy",
        allow_abbrev=False,
    )
    restore_commands = restore_postgres.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text in (
        ("stage", "validate and mark the exact copy inactive"),
        ("verify", "validate the history of the exact inactive copy"),
        ("activate", "revalidate and activate with a fresh incarnation"),
        ("status", "read back the active flag for the exact expected identity"),
    ):
        operation = restore_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument("profile", help="absolute owner-private target profile")
        operation.add_argument("namespace", help="exact deployment namespace")
        operation.add_argument("incarnation", help="exact current incarnation")
        if verb == "activate":
            operation.add_argument("fresh", help="new random lowercase UUIDv4")
    history = commands.add_parser(
        "history", help="enroll, export, or inspect local outcome history", allow_abbrev=False
    )
    history_commands = history.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text in (
        ("enroll", "enroll a fresh history destination for an exact active deployment"),
        ("export-next", "resume or export one durable Parquet batch"),
        ("enroll-postgres", "bind one dedicated PostgreSQL deployment to its private archive"),
        ("export-next-postgres", "resume or export one batch to the enrolled PostgreSQL archive"),
        ("read-ack-postgres", "verify one exact acknowledged PostgreSQL history batch"),
        ("inspect-retention", "verify the immediately previous and current managed roots"),
        ("inspect-roots", "verify managed SQLite archive roots and exact retained references"),
        ("inspect-retention-postgres", "verify archive objects selected by two consecutive PostgreSQL roots"),
        ("pack", "pack 2–4 acknowledged batches in an enrolled archive"),
        ("pack-postgres", "pack 2–4 exact acknowledged batches in the enrolled PostgreSQL archive"),
        ("pack-postgres-page", "pack one pinned page of an exact PostgreSQL archive selection"),
        ("pack-two", "pack exactly two acknowledged batches in an enrolled archive"),
    ):
        operation = history_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument(
            "profile", metavar="PROFILE", help=(
                "absolute owner-private PostgreSQL catalog export profile for the head"
                if verb == "inspect-retention-postgres"
                else "absolute owner-private history profile"
            )
        )
        if verb in ("export-next", "export-next-postgres"):
            operation.add_argument("--limit", required=True, metavar="ROWS", help="1–256 new rows")
        if verb == "export-next":
            operation.add_argument(
                "--run", metavar="RUN", help="reserve outcomes for one exact accepted run"
            )
        elif verb == "inspect-retention":
            operation.add_argument(
                "previous_root_pin", metavar="PREVIOUS_ROOT_PIN", help="absolute owner-private root pin file"
            )
        elif verb == "inspect-roots":
            operation.add_argument(
                "references", metavar="REFERENCES", help="absolute owner-private archive references file"
            )
        elif verb == "inspect-retention-postgres":
            operation.add_argument("destination", metavar="DESTINATION", help="absolute catalog destination")
            operation.add_argument("--include-older", action="store_true",
                                   help="also verify the predecessor's exact predecessor")
        elif verb == "read-ack-postgres":
            selector = operation.add_mutually_exclusive_group(required=True)
            selector.add_argument(
                "batch_id", nargs="?", metavar="BATCH_ID", help="exact retained sha256 batch ID"
            )
            selector.add_argument(
                "--commit", action="append", metavar="COMMIT_ID",
                help="exact native commit ID of a batch member",
            )
        elif verb in ("pack", "pack-two", "pack-postgres"):
            operation.add_argument("ack_pins", metavar="ACK_PINS", help="owner-private file with manifest pins")
        elif verb == "pack-postgres-page":
            operation.add_argument("directory", metavar="PLAN_DIRECTORY", help="absolute owner-private plan directory")
            operation.add_argument("page", metavar="PAGE_SHA256", help="exact sha256: digest of the plan page")
    export_engine_history = history_commands.add_parser(
        "export-engine",
        help="export every accepted execution-engine outcome to Parquet batches, every finished run's manifest and automation evaluations",
        allow_abbrev=False,
    )
    export_engine_history.add_argument(
        "archive", metavar="ARCHIVE",
        help="unmanaged archive directory (created when absent) or s3://BUCKET[/PREFIX]")
    export_engine_history.add_argument(
        "--object-store", metavar="FILE", type=os.path.abspath,
        help="owner-private S3 store configuration (endpoint and keys) for an s3:// archive")
    _add_target(
        _add_backend(export_engine_history, db_help="existing execution-engine SQLite database"),
        export_engine_history,
    )
    export_engine_history.add_argument(
        "--limit", type=int, metavar="N", help="most outcomes, or evaluations of one automation, per batch (default and most 256)",
    )
    compact_engine_history = history_commands.add_parser(
        "compact-engine",
        help="pack acknowledged execution-engine outcome batches, 2 to 4 at a time, each pack a "
             "new generation; deletes nothing",
        allow_abbrev=False,
    )
    compact_engine_history.add_argument(
        "archive", metavar="ARCHIVE", help="the directory rflow history export-engine writes")
    _add_target(
        _add_backend(compact_engine_history, db_help="existing execution-engine SQLite database"),
        compact_engine_history,
    )
    read_engine_history = history_commands.add_parser(
        "read-engine",
        help="read acknowledged execution-engine outcome batches as of one pinned generation",
        allow_abbrev=False,
    )
    read_engine_history.add_argument(
        "archive", metavar="ARCHIVE", help="the directory rflow history export-engine writes")
    _add_target(
        _add_backend(read_engine_history, db_help="existing execution-engine SQLite database"),
        read_engine_history,
    )
    read_engine_history.add_argument(
        "--generation", type=int, metavar="G",
        help="read as of generation G (default: the current one; 0 is before any pack)",
    )
    read_engine_history.add_argument(
        "--after", metavar="BATCH", help="start after batch BATCH (the previous page's next)")
    read_engine_history.add_argument(
        "--limit", type=int, metavar="N", help="most batches per page (default 64, most 256)")
    lineage = commands.add_parser(
        "lineage", help="emit OpenLineage events durably to a directory or S3 prefix, or list, "
                        "show and step the applied lineage imports",
        allow_abbrev=False,
    )
    lineage_commands = lineage.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    # Parsed by `_local_deployment` (`_delegated_owner`); listed here for help.
    lineage_commands.add_parser(
        "imports",
        help="list, show or step the OpenLineage imports a project applied",
        usage="\n  rflow lineage imports list (--backend NAME | --profile FILE | --target T)"
              "\n  rflow lineage imports show NAME [--after ORDINAL] [--limit N] [--raw]"
              " (--backend NAME | --profile FILE | --target T)"
              "\n  rflow lineage imports step (--backend NAME | --profile FILE | --target T)",
        description="The native engine parses these commands; `rflow lineage imports "
                    "--help` describes each.",
        add_help=False,
        allow_abbrev=False,
    )
    lineage_emit = lineage_commands.add_parser(
        "emit",
        help="write every pending OpenLineage batch as one immutable segment and manifest",
        allow_abbrev=False,
    )
    lineage_emit.add_argument(
        "--to", required=True, metavar="DEST",
        help="local destination directory (created owner-private; its parent must exist) "
             "or s3://BUCKET[/PREFIX]",
    )
    lineage_emit.add_argument(
        "--object-store", metavar="FILE", type=os.path.abspath,
        help="owner-private S3 store configuration (endpoint and keys) for an s3:// destination")
    _add_target(
        _add_backend(lineage_emit, db_help="existing execution-engine SQLite database"),
        lineage_emit,
    )
    lineage_emit.add_argument(
        "--events", metavar="FAMILIES",
        help="comma-separated event families to reserve: run, job, dataset (default all)",
    )
    lineage_emit.add_argument(
        "--limit", type=int, metavar="N", help="most events per batch (default and most 1024)",
    )
    _add_failure_messages(lineage_emit)
    _add_include_evaluations(lineage_emit)
    _add_source(lineage_emit)
    inspect_batch = history_commands.add_parser(
        "inspect-batch", help="verify and read one pinned Parquet batch offline", allow_abbrev=False
    )
    inspect_batch.add_argument(
        "archive", metavar="ARCHIVE", help="absolute detached archive directory"
    )
    inspect_batch.add_argument(
        "ack_pin", metavar="ACK_PIN", help="absolute owner-private manifest pin file"
    )
    inspect_batch.add_argument(
        "--inactive-db", metavar="SQLITE", help="also verify the original ACK and rows in this inactive SQLite database"
    )
    inspect_batch.add_argument("--run", metavar="RUN", help="show only events for one exact run")
    inspect_pack = history_commands.add_parser(
        "inspect-pack", help="verify a detached pack and inspect one exact run", allow_abbrev=False
    )
    inspect_pack.add_argument("archive", metavar="ARCHIVE", help="absolute detached archive directory")
    inspect_pack.add_argument("layout_pin", metavar="LAYOUT_PIN", help="owner-private packed layout pin file")
    inspect_pack.add_argument("ack_pins", metavar="ACK_PINS", help="owner-private file with all original ACK pins")
    inspect_pack.add_argument("--run", required=True, metavar="RUN", help="exact run to inspect")
    observation = commands.add_parser(
        "observation", help="record or inspect immutable OpenLineage segments and sealed S3 objects",
        allow_abbrev=False
    )
    observation_commands = observation.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text, operands in _OBSERVATION_COMMANDS:
        operation = observation_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument("workspace", metavar="WORKSPACE", type=os.path.abspath)
        for operand in operands:
            if operand == "directory" and verb == "step":
                operation.add_argument(
                    operand, metavar=operand.upper(), type=os.path.abspath, nargs="?",
                    help="registered local directory of the selected source (local sources)",
                )
                operation.add_argument(
                    "--object-store", metavar="FILE", type=os.path.abspath,
                    help="owner-private (0600) JSON configuration of the versioned S3-compatible "
                         "bucket holding sealed sources (credentials are read only from this file)",
                )
            elif operand in ("directory", "registration", "object"):
                operation.add_argument(operand, metavar=operand.upper(), type=os.path.abspath)
            elif operand == "second_source_intent":
                operation.add_argument(operand, metavar=operand.upper(), nargs="?")
            else:
                operation.add_argument(operand, metavar=operand.upper())
    backfill = commands.add_parser(
        "backfill", help="operate one owner-provisioned daily campaign profile",
        description=(
            "Operate one durable UTC daily campaign that a profile provisions in a SQLite "
            "workspace. To backfill a project's flow on its target, use `rflow backfills`."
        ),
        allow_abbrev=False,
    )
    backfill_commands = backfill.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text in (
        ("init-target", "create a private destination database and print its identity"),
        ("provision", "register the profile's campaign with the workspace"),
        ("inspect", "read the campaign, or a page of its days from INDEX"),
        ("queue", "advance the request frontier by one page"),
        ("stage", "fetch, verify and accept one day's source slice"),
        ("apply", "apply one staged day to the destination, in day order"),
        ("hold", "hold one staged day's apply for an operator"),
        ("recover", "settle a held or interrupted apply of one day"),
        ("cancel", "cancel the campaign with a reason"),
    ):
        operation = backfill_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument("profile", metavar="TARGET" if verb == "init-target" else "PROFILE")
        if verb in ("stage", "apply", "hold", "recover"):
            operation.add_argument("index", type=int)
        elif verb == "inspect":
            operation.add_argument("index", nargs="?", type=int)
        elif verb == "cancel":
            operation.add_argument("reason")
    schedule = commands.add_parser(
        "schedule", help="provision or operate one owner-provisioned SQLite schedule profile",
        description=(
            "Provision or operate one schedule profile in a SQLite workspace. A project's "
            "schedules (the schedules: section of rflow_project.yml) are `rflow schedules`."
        ),
        allow_abbrev=False,
    )
    schedule_commands = schedule.add_subparsers(dest="operation", required=True, metavar="COMMAND")
    for verb, help_text in (
        ("provision-empty", "register one exact typed empty orders occurrence"),
        ("provision-batch", "register one exact typed nonempty orders occurrence"),
        ("provision-task", "register one owner-approved Python root"),
        ("wake-once", "evaluate one bounded page and attempt at most one admission"),
        ("inspect", "read an exact retained evaluation/request and its target"),
        ("inspect-day", "read one civil day's decision from an exact schedule evaluation"),
        ("inspect-hour", "read one hour's decision on the pinned schedule clock"),
        ("pending", "page through retained queued occurrences"),
        ("skip-task", "permanently skip one queued occurrence"),
        ("resolve", "read exact results from the original handoff"),
        ("launch-task", "claim and execute the exact admitted root once"),
        ("resolve-task", "read the exact root receipt or recovery hold"),
        ("cancel-task", "cancel an admitted, never-claimed root whose once scope another run retains"),
        ("backfill-select", "seal exact retained task or stock orders capture occurrences"),
        ("backfill-inspect", "read a sealed selection and its original occurrence results"),
        ("backfill-launch", "admit and launch one selected occurrence"),
        ("backfill-skip", "permanently skip one selected occurrence before admission"),
        ("backfill-cancel", "atomically skip a sealed selection before admission"),
    ):
        operation = schedule_commands.add_parser(verb, help=help_text, allow_abbrev=False)
        operation.add_argument(
            "profile", metavar="PROFILE", help="absolute owner-private profile path"
        )
        if verb in ("inspect", "launch-task", "resolve-task", "cancel-task", "skip-task"):
            operation.add_argument("evaluation_id", metavar="EVALUATION_ID")
            operation.add_argument("request_key", metavar="REQUEST_KEY")
        elif verb in ("inspect-day", "inspect-hour"):
            operation.add_argument("evaluation_id", metavar="EVALUATION_ID")
            operation.add_argument(
                "period", metavar="EPOCH_HOUR" if verb == "inspect-hour" else "EPOCH_DAY", type=int,
            )
        elif verb == "pending":
            operation.add_argument("--after", default="", help="next cursor from the same schedule")
            operation.add_argument("--limit", type=int, default=16, help="evaluation revisions (1–16)")
        elif verb == "wake-once":
            operation.add_argument(
                "--evaluate-only", action="store_true",
                help="retain a pinned task or stock orders evaluation without admitting a run",
            )
        elif verb == "backfill-select":
            operation.add_argument(
                "members", metavar="MEMBER", nargs="+", help="EVALUATION_ID:EPOCH_DAY_OR_HOUR",
            )
        elif verb in ("backfill-inspect", "backfill-launch", "backfill-skip", "backfill-cancel"):
            operation.add_argument("selection", metavar="SELECTION", type=os.path.abspath)
            operation.add_argument("pin", metavar="SELECTION_PIN")
            if verb in ("backfill-launch", "backfill-skip"):
                operation.add_argument("period", metavar="EPOCH_DAY_OR_HOUR", type=int)
        if verb in ("skip-task", "backfill-skip", "backfill-cancel"):
            operation.add_argument("--reason", required=True)
    # Hidden commands still parse and run; only the listing drops them.
    commands._choices_actions[:] = [
        action for action in commands._choices_actions if action.dest not in HIDDEN
    ]
    return parser


def _deployment(deployments, parser, options, db=None):
    """The native backend arguments of a command's ``--db PATH`` (``db``
    when given), ``--postgres`` or ``--target T [--project DIR]``; a
    target's profile lives as long as ``deployments``."""
    return deployments.enter_context(local._deployment_args(
        options.db if db is None else db, options.postgres,
        **_target_options(parser, options),
    ))


def main(argv=None):
    # A project target's temporary profile outlives the native command.
    with contextlib.ExitStack() as deployments:
        return _main(argv, deployments)


def _main(argv, deployments):
    argv = sys.argv[1:] if argv is None else list(argv)
    if argv in (["--version"], ["version"]):
        print(f"RustFlow {local._distribution_version()}")
        return 0
    owner = _delegated_owner(argv)
    try:
        ui = _ui.export_environment()
    except _ui.VersionMismatch as exc:
        # Only an export writes browser files; every other command, including
        # a worker, runs as usual and its engines see no web files.
        if argv[:1] == ["catalog"] and argv[1:2] and argv[1] in _UI_EXPORTS:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
        os.environ.pop(_ui.ENVIRONMENT, None)
        ui = False
    if owner == "native":
        if argv[:1] == ["recovery"] and argv[1:2] and not argv[1].startswith("-") and (
            "--help" in argv or "-h" in argv
        ):
            return _recovery_help(argv[1])
        if argv[:1] == ["recovery"] and any(
            arg == "--target" or arg.startswith("--target=") for arg in argv
        ):
            # `rflow recovery list|inspect|resolve --target T`: the project
            # target's deployment, as for the other deployment commands.
            from . import _local_deployment

            return _local_deployment.on_target(argv)
        try:
            status = local._native((argv, None), capture=False).returncode
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
        return status if status >= 0 else 128 - status
    if owner is not None:
        module = importlib.import_module(f".{owner}", __package__)
        if getattr(module, "owns", lambda _argv: True)(argv):
            return module.main(argv)
    if argv[:1] == ["run"] and "--help" not in argv and "-h" not in argv:
        # `rflow run --target T [FLOW]`: the shared-deployment form.
        from . import _local_deployment

        if _local_deployment.owns(argv):
            return _local_deployment.main(argv)
    if argv[:2] == ["local", "materialize"]:
        argv = argv[1:]
    parser = build_parser()
    options = parser.parse_args(argv)
    # Command parsers whose usage the checks below print with an error.
    run, rerun, plan, explain, materialize, inspect, observation = (
        _subparser(parser, name)
        for name in ("run", "rerun", "plan", "explain", "materialize", "inspect", "observation")
    )
    ordinary_upstream, export_sqlite, export_workspace, export_workspace_postgres, export_engine = (
        _subparser(parser, "catalog", name)
        for name in (
            "upstream", "export-sqlite", "export-workspace",
            "export-workspace-postgres", "export-engine",
        )
    )
    export_engine_history = _subparser(parser, "history", "export-engine")
    compact_engine_history = _subparser(parser, "history", "compact-engine")
    read_engine_history = _subparser(parser, "history", "read-engine")
    lineage_emit = _subparser(parser, "lineage", "emit")
    if options.command == "project":
        return _project.run(options)
    if options.command == "cancel" and options.run_id is None and (options.task is None) != options.run:
        parser.error("select exactly one of TASK or --run")
    if options.command == "cancel" and options.run_id is not None and options.run and (
        options.task is not None
    ):
        print("rflow: --run cancels the whole run; omit TASK, or omit --run to cancel only TASK",
              file=sys.stderr)
        return 2
    if options.command == "validate-asset-yaml":
        try:
            status = local._native(
                (["validate-asset-yaml", options.source], None), capture=False,
            ).returncode
        except local.LocalCommandError as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
        return status if status >= 0 else 128 - status
    if options.command == "runs":
        try:
            if options.operation == "list":
                report = local.runs(
                    options.db, postgres=options.postgres, after=options.after, limit=options.limit,
                    flow=options.flow, state=options.state, newest=options.newest,
                    **_target_options(_subparser(parser, "runs", "list"), options),
                )
                print(json.dumps(report, separators=(",", ":")))
                return 0
            if options.operation == "work":
                names = [name for name, _ in options.plan]
                if len(set(names)) != len(names):
                    raise ValueError("each --plan run name must be distinct")
                request = local._approved_request(
                    "work", plans=dict(options.plan), workers=options.workers,
                )
            else:
                request = local._approved_request(
                    options.operation,
                    source=getattr(options, "source", None),
                    run=getattr(options, "run", None),
                    revision=getattr(options, "revision", None),
                    yaml=getattr(options, "yaml", None),
                )
            status = local._native(request, capture=False).returncode
        except (ValueError, local.LocalCommandError) as exc:
            print(f"rflow: {exc}", file=sys.stderr)
            return 2
        except OSError:
            print("rflow: cannot read local source", file=sys.stderr)
            return 2
        return status if status >= 0 else 128 - status
    if options.command == "run":
        if options.retained is None:
            if options.source is None:
                run.error("run requires SOURCE")
        elif len(options.retained) != 1 or any(
            getattr(options, option) is not None
            for option in (
                "source", "yaml", "workers", "artifact_root", "max_attempts", "config",
                "expect_incarnation", "object_store",
                "keyed_child", "slots", "run_id",
            )
        ) or options.new_run:
            run.error("retained run requires exactly one name without run options")
        if options.expect_incarnation is not None and (
            len(options.expect_incarnation) != 1 or options.config is not None
        ):
            run.error("--expect-incarnation requires one ID and no --config")
        if options.new_run and options.run_id is not None:
            run.error("--new-run starts a run with a new name; omit --run-id")
    if options.command == "plan" and options.yaml is None and options.json:
        plan.error("--json requires --yaml")
    if options.command == "materialize":
        if options.yaml is not None and (
            options.postgres or options.asset is not None or options.empty_asset is not None
            or options.completed_empty or options.dry_run
        ):
            materialize.error("--yaml requires SQLite and no selection or alternate completion mode")
        engine_form = (
            options.artifact_root is None and options.yaml is None
            and options.empty_asset is None and not options.completed_empty
            and not options.dry_run
        )
        if options.asset is not None and len(options.asset) > 2 and not engine_form:
            materialize.error("expected one key or two distinct keys")
        if options.empty_asset is not None:
            if (
                len(options.empty_asset) != 1
                or (options.db is None and not options.postgres)
                or options.artifact_root is None
                or options.asset is not None
                or options.completed_empty
                or options.dry_run
            ):
                materialize.error(
                    "--empty-asset requires one key, a backend, and an artifact store, "
                    "without selection, dry run, or --completed-empty"
                )
        elif options.completed_empty:
            if (
                (options.db is None and not options.postgres)
                or options.artifact_root is not None
                or options.asset is not None
                or options.dry_run
            ):
                materialize.error(
                    "completed-empty requires a backend and no selection, dry run, or artifact store"
                )
        elif options.dry_run:
            if (
                options.asset is None
                or options.db is not None
                or options.postgres
                or options.artifact_root is not None
            ):
                materialize.error("dry-run requires an asset and no backend or store")
        elif options.db is None and not options.postgres:
            materialize.error("execution requires a backend")
    if options.command == "rerun" and not (options.task or options.asset):
        rerun.print_usage(sys.stderr)
        rerun.exit(
            2, "rflow rerun: requires at least one task or asset seed (--task or --asset)\n"
        )
    try:
        if getattr(options, "config", None) is not None:
            return _configured_execution(options)
        if options.command == "provision-postgres":
            report = local.provision_postgres(options.artifact_root)
            print(json.dumps(report, separators=(",", ":")))
            return 0
        if options.command == "environment":
            print(json.dumps(local.environment(db=options.db), separators=(",", ":")))
            return 0
        if options.command == "plan":
            report = local.plan(options.source, yaml=options.yaml, assets=options.assets)
            if options.yaml is not None and not options.json:
                _print_task_summary(report, "DAG")
            else:
                print(json.dumps(report, separators=(",", ":")))
            return 0
        if options.command == "list":
            report = local.list_tasks(options.source, yaml=options.yaml, assets=options.assets)
            if options.json:
                print(json.dumps(report, separators=(",", ":")))
            else:
                _print_task_summary(report, "DAG")
            return 0
        if options.command == "explain":
            if len(options.task) != 1:
                explain.error("explain requires exactly one --task")
            report = local.explain_run(
                options.run_id, options.task[0], options.db, postgres=options.postgres,
                **_target_options(explain, options),
            )
            print(json.dumps(report, separators=(",", ":")))
            return 0
        if options.command == "materialize":
            selection = {}
            if options.asset is not None:
                selection = (
                    {"asset": options.asset[0]}
                    if len(options.asset) == 1
                    else {"assets": sorted(options.asset)}
                )
            if options.dry_run:
                report = local.preview_materialization(options.source, **selection)
                print(json.dumps(report, separators=(",", ":")))
                return 0
            try:
                report = local.materialize(
                    options.source,
                    options.db,
                    postgres=options.postgres,
                    artifact_root=options.artifact_root,
                    yaml=options.yaml,
                    completed_empty=options.completed_empty,
                    empty_asset=None if options.empty_asset is None else options.empty_asset[0],
                    **selection,
                )
                status = 0
            except local.LocalRunIncomplete as exc:
                report, status = exc.report, exc.returncode
            print(json.dumps(report, separators=(",", ":")))
            return status
        if options.command == "inspect-materialization":
            report = local.inspect_materialization(
                options.asset, options.db, postgres=options.postgres,
                **_target_options(_subparser(parser, "inspect-materialization"), options),
            )
            print(json.dumps(report, separators=(",", ":")))
            # An execution deployment without a materialization of the asset.
            return 1 if report.get("route") == "engine" and report["materialization"] is None else 0
        if options.command in _RECOVERY_HELP:
            if options.command == "recovery-copy" and (
                (options.target_db is not None) == options.postgres
            ):
                parser.error("invalid recovery-copy arguments")
            print(json.dumps(_recover(options), separators=(",", ":")))
            return 0
        if options.command == "artifact-restore":
            slots = options.slot or []
            if len(slots) > 1:
                raise ValueError("specify --slot only once")
            # An expired inline value needs no store; the engine refuses
            # every other restore without one, writing nothing.
            report = local.restore_artifact(
                options.task,
                options.file,
                options.db,
                postgres=options.postgres,
                artifact_root=options.artifact_root,
                object_store=options.object_store,
                run_id=options.run_id,
                slot=slots[0] if slots else None,
            )
            print(json.dumps(report, separators=(",", ":")))
            return 0
        if options.command == "artifact-restore-materialization":
            report = local.restore_materialization_artifact(
                options.asset,
                options.file,
                options.db,
                artifact_root=options.artifact_root,
                postgres=options.postgres,
            )
            print(json.dumps(report, separators=(",", ":")))
            return 0
        if options.command == "mapped" and options.operation == "bind-window":
            graph = local._execution_plan(options.graph)
            request = ["mapped", "bind-window", options.profile], local._encode(graph)
        elif options.command == "mapped" and options.operation in ("run-window", "resume-window"):
            mode = "run" if options.operation == "run-window" else "resume"
            checked = local._run_request(options.graph, options.db, 1, command=mode)
            local._check_plan(local._NATIVE, checked)
            args, frame = checked
            prepare = ["mapped", "run-window", options.profile, options.window_pin, options.plan_revision]
            if options.exact_input_pin is not None:
                prepare.append(options.exact_input_pin)
            if options.publication_pin is not None:
                prepare.extend(("--publication-pin", options.publication_pin))
            checked = local._native((prepare, frame), capture=True, diagnostic=True)
            if checked.returncode != 0:
                sys.stderr.write(checked.stderr.decode("utf-8", errors="replace"))
                return checked.returncode if checked.returncode > 0 else 128 - checked.returncode
            graph = json.loads(frame)
            bound = json.loads(checked.stdout)
            graph["monthly_window"] = bound
            publication = "publication_profile" in bound
            incarnation = getattr(options, "incarnation", None)
            if publication != (options.artifact_root is not None) or (
                mode == "resume" and publication != (incarnation is not None)
            ):
                raise ValueError("selected civil publication requires --artifact-root and, on resume, --incarnation")
            if publication:
                args.extend(("--artifact-root", local._absolute_path(
                    options.artifact_root, "--artifact-root requires a nonempty path",
                )))
            if incarnation is not None:
                args.extend(("--expect-incarnation", incarnation))
            if options.max_attempts is not None:
                args.extend(("--max-attempts", str(options.max_attempts)))
            request = args, local._encode(graph)
        elif options.command == "mapped" and options.operation == "inspect-window":
            args = [
                "mapped", "inspect-window", options.profile, os.path.abspath(options.db),
                options.window_pin, options.graph_revision, options.incarnation,
            ]
            if options.exact_input_pin is not None:
                args.append(options.exact_input_pin)
            if options.publication_pin is not None:
                args.extend(("--publication-pin", options.publication_pin))
            request = args, None
        elif options.command == "mapped" and options.operation in ("init-partitions", "register-partition"):
            args = ["mapped", options.operation, os.path.abspath(options.registry)]
            if options.operation == "register-partition":
                args.append(os.path.abspath(options.declaration))
            request = [*args, options.intent], None
        elif options.command == "check":
            request = [options.command, options.operation, options.name], None
        elif options.command == "restore-postgres":
            args = [
                options.command, options.operation, options.profile, options.namespace,
                options.incarnation,
            ]
            if options.operation == "activate":
                args.append(options.fresh)
            request = args, None
        elif options.command == "history" and options.operation == "export-engine":
            if options.limit is not None and not 1 <= options.limit <= 256:
                export_engine_history.error("--limit must be from 1 to 256")
            archive = _destination(export_engine_history, "ARCHIVE", options.archive,
                                   options.object_store)
            request = [
                "__engine_read", "history", archive,
                *(["--limit", str(options.limit)] if options.limit is not None else []),
                *(["--object-store", options.object_store] if options.object_store else []),
                *_deployment(deployments, export_engine_history, options,
                             os.path.abspath(options.db) if options.db else None),
            ], None
        elif options.command == "history" and options.operation in ("compact-engine", "read-engine"):
            command = (compact_engine_history if options.operation == "compact-engine"
                       else read_engine_history)
            if "://" in options.archive:
                command.error("ARCHIVE must be a local directory")
            args = ["__engine_read",
                    "history-compact" if options.operation == "compact-engine" else "history-read",
                    os.path.abspath(options.archive)]
            if options.operation == "read-engine":
                if options.generation is not None and options.generation < 0:
                    command.error("--generation must be 0 or more")
                if options.limit is not None and not 1 <= options.limit <= 256:
                    command.error("--limit must be from 1 to 256")
                args += [*(["--generation", str(options.generation)]
                           if options.generation is not None else []),
                         *(["--after", options.after] if options.after else []),
                         *(["--limit", str(options.limit)] if options.limit is not None else [])]
            request = [*args, *_deployment(deployments, command, options,
                                           os.path.abspath(options.db) if options.db else None)], None
        elif options.command == "lineage" and options.operation == "emit":
            to = _destination(lineage_emit, "--to", options.to, options.object_store)
            if options.limit is not None and not 1 <= options.limit <= 1024:
                lineage_emit.error("--limit must be from 1 to 1024")
            families = None
            if options.events is not None:
                families = options.events.split(",")
                if not families or any(f not in ("run", "job", "dataset") for f in families):
                    lineage_emit.error("--events lists run, job or dataset")
            request = [
                "__engine_read", "lineage-emit", "--to", to,
                *(["--object-store", options.object_store] if options.object_store else []),
                *(["--events", ",".join(families)] if families else []),
                *(["--limit", str(options.limit)] if options.limit is not None else []),
                *_failure_messages(options),
                *_include_evaluations(options),
                *_source(options),
                *_deployment(deployments, lineage_emit, options,
                             os.path.abspath(options.db) if options.db else None),
            ], None
        elif options.command == "history" and options.operation == "inspect-batch":
            args = ["history", "inspect-batch", options.archive, options.ack_pin]
            if options.inactive_db is not None:
                args.extend(("--inactive-db", options.inactive_db))
            if options.run is not None:
                args.extend(("--run", options.run))
            request = args, None
        elif options.command == "history" and options.operation == "inspect-pack":
            request = [
                "history", "inspect-pack", options.archive, options.layout_pin,
                options.ack_pins, "--run", options.run,
            ], None
        elif options.command == "history":
            args = ["history", options.operation, options.profile]
            if options.operation in ("export-next", "export-next-postgres"):
                args.extend(("--limit", options.limit))
                if options.operation == "export-next" and options.run is not None:
                    args.extend(("--run", options.run))
            elif options.operation == "inspect-retention":
                args.append(options.previous_root_pin)
            elif options.operation == "inspect-roots":
                args.append(options.references)
            elif options.operation == "inspect-retention-postgres":
                args.append(options.destination)
                if options.include_older:
                    args.append("--include-older")
            elif options.operation == "read-ack-postgres":
                if options.commit is not None:
                    if len(options.commit) != 1:
                        parser.error("--commit must select exactly one native commit ID")
                    args.extend(("--commit", options.commit[0]))
                else:
                    args.append(options.batch_id)
            elif options.operation in ("pack", "pack-two", "pack-postgres"):
                args.append(options.ack_pins)
            elif options.operation == "pack-postgres-page":
                args.extend((options.directory, options.page))
            request = args, None
        elif options.command == "run" and options.retained is not None:
            request = ["run", "--retained", options.retained[0]], None
        elif options.command in ("run", "resume"):
            expected = getattr(options, "expect_incarnation", None)
            request = local._run_request(
                options.source,
                options.db,
                options.workers if options.workers is not None else 1,
                postgres=options.postgres,
                command=options.command,
                yaml=options.yaml,
                artifact_root=options.artifact_root,
                max_attempts=options.max_attempts,
                expected_incarnation=expected[0] if expected is not None else None,
                keyed_child=options.keyed_child,
                object_store=options.object_store,
                slots=options.slots,
                run_id=options.run_id,
                assets=options.assets,
                trust_codecs=options.trust_codecs,
                new_run=getattr(options, "new_run", False),
                partition=getattr(options, "partition", None) or (),
                partitions=getattr(options, "partitions", None) or (),
                select_assets=getattr(options, "select_assets", None) or (),
                dry_run=getattr(options, "dry_run", False),
            )
        elif options.command == "resume-linked":
            request = local._resume_linked_request(
                options.source,
                options.db,
                options.workers,
                postgres=options.postgres,
                yaml=options.yaml,
                repair_source=options.repair_source,
                artifact_root=options.artifact_root,
                max_attempts=options.max_attempts,
            )
        elif options.command == "rerun":
            repair_source = options.repair_source
            if repair_source is not None and len(repair_source) != 1:
                raise ValueError("specify --repair-source only once")
            repairs = options.repair_task
            request = local._rerun_request(
                options.source,
                options.from_db,
                options.task,
                options.db,
                yaml=options.yaml,
                assets=options.asset,
                postgres=options.postgres,
                target_database=options.target_database,
                dry_run=options.dry_run,
                workers=options.workers,
                include_downstream=options.include_downstream,
                include_upstream=options.include_upstream,
                repair_source=repair_source[0] if repair_source is not None else None,
                repair_task=repairs[0] if repairs and len(repairs) == 1 else None,
                repair_tasks=repairs if repairs and len(repairs) > 1 else None,
                artifact_root=options.artifact_root,
                max_attempts=options.max_attempts,
            )
        elif options.command == "inspect" and options.run_id is not None and options.attempts:
            if options.retained is not None:
                inspect.error("--run-id reads one execution-engine run; omit --retained")
            request = (
                ["__engine_read", "inspect", "--run", options.run_id,
                 *_deployment(deployments, inspect, options)],
                None,
            )
        elif options.command == "inspect" and options.run_id is not None:
            if options.retained is not None:
                inspect.error("--run-id reads one execution-engine run; omit --retained")
            request = (
                ["inspect", "--run", options.run_id,
                 *_deployment(deployments, inspect, options)],
                None,
            )
        elif options.command == "inspect" and options.target is not None:
            # A project target's execution deployment and its one run.
            backend = _deployment(deployments, inspect, options)
            request = (local._inspect_attempts_request if options.attempts
                       else local._inspect_request)(None, backend=backend)
        elif options.command == "inspect":
            _target_options(inspect, options)
            if options.attempts and options.retained is None:
                request = local._inspect_attempts_request(options.db, postgres=options.postgres)
            elif options.attempts:
                inspect.error("--attempts does not apply to a retained named execution")
            elif options.retained is None:
                request = local._inspect_request(options.db, postgres=options.postgres)
            elif len(options.retained) == 1:
                request = ["inspect", "--retained", options.retained[0]], None
            else:
                inspect.error("specify exactly one retained name")
        elif options.command == "observation":
            args = [
                "observation", options.operation, options.workspace,
                *(value for name in _OBSERVATION_OPERANDS[options.operation]
                  if (value := getattr(options, name)) is not None),
            ]
            if options.operation == "step":
                if options.directory is None and options.object_store is None:
                    observation.error("step requires DIRECTORY, --object-store FILE, or both")
                if options.object_store is not None:
                    args.extend(("--object-store", options.object_store))
            request = args, None
        elif options.command == "backfill":
            args = ["__daily_backfill_operator", options.operation, options.profile]
            if options.operation in ("stage", "apply", "hold", "recover", "inspect") and options.index is not None:
                args.append(str(options.index))
            elif options.operation == "cancel":
                args.append(options.reason)
            request = args, None
        elif options.command == "schedule":
            args = ["__daily_schedule_operator", options.operation, options.profile]
            if options.operation in (
                "inspect", "launch-task", "resolve-task", "cancel-task", "skip-task",
            ):
                args.extend((options.evaluation_id, options.request_key))
            elif options.operation in ("inspect-day", "inspect-hour"):
                args.extend((options.evaluation_id, str(options.period)))
            elif options.operation == "pending":
                args.extend((options.after, str(options.limit)))
            elif options.operation == "wake-once" and options.evaluate_only:
                args.append("--evaluate-only")
            elif options.operation == "backfill-select":
                args.extend(options.members)
            elif options.operation in (
                "backfill-inspect", "backfill-launch", "backfill-skip", "backfill-cancel",
            ):
                args.extend((options.selection, options.pin))
                if options.operation in ("backfill-launch", "backfill-skip"):
                    args.append(str(options.period))
            if options.operation in ("provision-task", "launch-task", "backfill-launch"):
                args.extend(local._python_args())
            if options.operation in ("skip-task", "backfill-skip", "backfill-cancel"):
                args.extend(("--reason", options.reason))
            request = args, None
        elif options.command == "catalog" and options.operation == "publish-managed":
            args = ["__catalog_publish_managed", options.profile, options.request]
            if options.capture_pins is not None:
                args.extend(("--capture-pins", options.capture_pins))
            if options.attested_capture_pins is not None:
                args.extend(("--attested-capture-pins", options.attested_capture_pins))
            request = args, None
        elif options.command == "catalog" and options.operation == "export-workspace":
            if len(options.dbs) > 8:
                export_workspace.error("select at most eight native SQLite databases")
            request = [
                "__catalog_export_workspace_sqlite", *_catalog_export(options),
                os.path.abspath(options.directory),
                *(os.path.abspath(db) for db in options.dbs),
            ], None
        elif options.command == "catalog" and options.operation == "export-engine":
            if options.db is not None and len(options.db) > 8:
                export_engine.error("select at most eight execution-engine SQLite databases")
            targeted = _target_options(export_engine, options)
            sources = (
                [arg for db in options.db for arg in ("--db", os.path.abspath(db))]
                if options.db is not None
                else deployments.enter_context(
                    local._deployment_args(None, options.postgres, **targeted)
                )
            )
            request = [
                "__engine_read", "export-workspace", os.path.abspath(options.directory), *sources,
                *_catalog_export(options), *_source(options),
            ], None
        elif options.command == "catalog" and options.operation == "openlineage-engine":
            request = [
                "__engine_read", "openlineage",
                *(["--run", options.run_id] if options.run_id is not None else []),
                *_failure_messages(options),
                *_include_evaluations(options),
                *_source(options),
                *_deployment(deployments, _subparser(parser, "catalog", "openlineage-engine"),
                             options, os.path.abspath(options.db) if options.db else None),
            ], None
        elif options.command == "catalog" and options.operation == "export-workspace-postgres":
            if len(options.profiles) > 8:
                export_workspace_postgres.error("select at most eight PostgreSQL reader profiles")
            request = [
                "__catalog_export_workspace_postgres", *_catalog_export(options),
                os.path.abspath(options.directory),
                *(os.path.abspath(profile) for profile in options.profiles),
            ], None
        elif options.command == "catalog" and options.operation == "check-sqlite":
            request = [
                "__catalog_check_sqlite",
                os.path.abspath(options.db),
                options.subject_commit,
                options.materialization_id,
                options.evaluation_commit,
            ], None
        elif options.command == "catalog" and options.operation == "check-postgres":
            request = ["__catalog_check_postgres", os.path.abspath(options.profile)], None
        elif options.command == "catalog" and options.operation == "upstream":
            if sum((options.postgres, options.postgres_profile is not None, options.db is not None)) != 1:
                ordinary_upstream.error("select an existing SQLite DB, --postgres or --postgres-profile")
            if options.postgres_profile is not None:
                verb = "__catalog_passive_ordinary_upstream"
                selector = os.path.abspath(options.postgres_profile)
            else:
                verb = "__catalog_ordinary_upstream"
                selector = "--postgres" if options.postgres else os.path.abspath(options.db)
            request = [
                verb, selector,
                options.task, options.attempt,
            ], None
        elif options.command == "catalog" and options.operation == "export-sqlite":
            # The native argument stream uses section markers. A literal after
            # argparse's '--' must not turn into a section the caller did not select.
            if any(asset in ("--archive", "--invocations", "--observation", "--transform-metadata",
                             "--supplied-inputs", "--ancestry", "--receipt-lineage",
                             "--retained-upstream", "--inactive-linked-incarnation",
                             "--inactive-attested-capture",
                             "--attested-capture-pins")
                   for asset in options.assets):
                export_sqlite.error("expected asset keys")
            args = [
                "__catalog_export_sqlite", os.path.abspath(options.db),
                os.path.abspath(options.directory), options.run, *options.assets,
            ]
            if options.receipt_lineage is not None:
                if (len(options.receipt_lineage) != 1 or options.assets or options.observation
                        or options.invocations or options.ancestry or options.supplied_inputs
                        or options.retained_upstream or options.inactive_linked_incarnation
                        or options.inactive_attested_capture
                        or options.attested_capture_pins):
                    export_sqlite.error("--receipt-lineage requires one exact selection without other selectors")
                [pins] = options.receipt_lineage
                args.extend(("--receipt-lineage", *pins))
            if options.inactive_attested_capture is not None or options.attested_capture_pins is not None:
                if (options.inactive_attested_capture is None or len(options.inactive_attested_capture) != 1
                        or options.attested_capture_pins is None or len(options.attested_capture_pins) != 1
                        or options.assets or options.observation or options.invocations
                        or options.ancestry or options.supplied_inputs):
                    export_sqlite.error("--inactive-attested-capture and --attested-capture-pins require one exact selection without other selectors")
                [(namespace, incarnation, archive, batch)] = options.inactive_attested_capture
                [pins] = options.attested_capture_pins
                args.extend(("--inactive-attested-capture", namespace, incarnation, os.path.abspath(archive), batch,
                             "--attested-capture-pins", os.path.abspath(pins)))
            if options.invocations is not None:
                if len(options.invocations) != 1:
                    export_sqlite.error("select invocation points in one --invocations section")
                [points] = options.invocations
                # Attached values (e.g. --invocations=--observation) can look
                # like new markers to the native parser. It validates the exact keys.
                if any("/" not in point for point in points):
                    export_sqlite.error("expected REVISION/TASK invocation points")
                args.extend(("--invocations", *points))
            if options.observation is not None:
                if len(options.observation) != 1:
                    export_sqlite.error("select one observation source")
                [(workspace, catalog_intent, source_intent)] = options.observation
                args.extend(("--observation", os.path.abspath(workspace), catalog_intent, source_intent))
            if options.transform_metadata is not None:
                if len(options.transform_metadata) != 1 or options.observation is None:
                    export_sqlite.error("--transform-metadata requires one policy and one --observation selection")
                [policy] = options.transform_metadata
                args.extend(("--transform-metadata", os.path.abspath(policy)))
            if options.ancestry is not None:
                if (len(options.ancestry) != 1 or options.assets or options.observation
                        or options.invocations or options.supplied_inputs):
                    export_sqlite.error("--ancestry requires one exact selection without other selectors")
                [pins] = options.ancestry
                args.extend(("--ancestry", *pins))
            if options.retained_upstream is not None:
                if options.ancestry is None or len(options.retained_upstream) != 1:
                    export_sqlite.error("--retained-upstream requires one --ancestry selection")
                [(parameter, pin)] = options.retained_upstream
                args.extend(("--retained-upstream", parameter, os.path.abspath(pin)))
            if options.inactive_linked_incarnation is not None:
                if options.ancestry is None or len(options.inactive_linked_incarnation) != 1:
                    export_sqlite.error("--inactive-linked-incarnation requires one --ancestry selection")
                [incarnation] = options.inactive_linked_incarnation
                args.extend(("--inactive-linked-incarnation", incarnation))
            if options.supplied_inputs is not None:
                if len(options.supplied_inputs) != 1 or options.assets or options.observation or options.invocations:
                    export_sqlite.error("--supplied-inputs requires one exact selection without other selectors")
                [pins] = options.supplied_inputs
                args.extend(("--supplied-inputs", *pins))
            request = args, None
        elif options.command == "catalog" and options.operation == "export-postgres":
            request = [
                "__catalog_export_postgres", options.profile, os.path.abspath(options.directory),
            ], None
        elif options.command == "catalog":
            request = [
                "__catalog_export_capture",
                os.path.abspath(options.db),
                os.path.abspath(options.directory),
                options.run,
                "--pins",
                os.path.abspath(options.pins),
            ], None
        elif options.command == "capture":
            operation = options.operation
            if getattr(options, "postgres", False) or operation.startswith(("ordered-", "scheduled-")):
                operation = f"pg-{operation}"
            args = ["capture", operation, os.path.abspath(options.directory)]
            frame = None
            if options.operation == "poll":
                args.append(os.path.abspath(options.snapshot))
            elif options.operation == "repair-landing":
                args.append(os.path.abspath(options.file))
            if options.operation == "run-linked":
                graph = local._execution_plan(options.graph, allow_assets=False)
                graph["artifacts"] = True
                frame = local._encode(graph)
                args.extend((
                    os.path.abspath(options.plan), options.materialization, options.producer,
                    os.path.abspath(options.db), os.path.abspath(options.artifact_root),
                    os.path.abspath(sys.executable), "1" if options.max_attempts else "0",
                ))
            elif options.operation in ("task-poll", "task-receipt") or options.operation.startswith("scheduled-"):
                args.append(os.path.abspath(options.plan))
                if options.operation == "task-receipt":
                    if options.landing_schema:
                        if not options.commit or not options.materialization:
                            raise ValueError("--landing-schema requires --commit and --materialization")
                        args.extend((options.commit, options.materialization))
                    elif options.commit is not None or options.materialization is not None:
                        raise ValueError("--commit and --materialization require --landing-schema")
                if options.operation == "scheduled-wake":
                    args.append(str(options.observed_utc))
                if options.operation == "scheduled-poll":
                    args.append(options.evaluation)
                if options.operation in ("task-poll", "scheduled-poll"):
                    args.append(os.path.abspath(options.snapshot))
                    if options.declaration is not None:
                        from .capture import _read_declaration

                        marker, frame = _read_declaration(options.declaration)
                        args.append(marker)
            elif options.operation.startswith("append-inbox-"):
                grouped = getattr(options, "grouped", False)
                members = list(zip(options.plan or (), options.commit or (), options.materialization or ()))
                counts = {len(options.plan or ()), len(options.commit or ()), len(options.materialization or ())}
                if len(counts) != 1:
                    raise ValueError("--plan, --commit and --materialization must be repeated together")
                if options.operation == "append-inbox-init" and not grouped and members:
                    raise ValueError("a strict inbox target takes no origin landing; use --grouped")
                if (options.operation == "append-inbox-init" and grouped or
                        options.operation != "append-inbox-init" and not grouped) and len(members) != 1:
                    raise ValueError("expected exactly one --plan, --commit and --materialization")
                if grouped and not members:
                    raise ValueError("a grouped target requires member landings")
                if grouped:
                    args[1] = f"{options.operation}-group"
                if options.operation == "append-inbox-record" and grouped:
                    args.extend((options.target_incarnation, os.path.abspath(options.destination)))
                    for plan, commit, materialization in members:
                        args.extend((os.path.abspath(plan), commit, materialization))
                else:
                    for plan, commit, materialization in members:
                        args.extend((os.path.abspath(plan), commit, materialization))
                    if options.operation != "append-inbox-init":
                        args.append(options.target_incarnation)
                    if options.operation != "append-inbox-recover":
                        args.append(os.path.abspath(options.destination))
            elif options.operation == "ordered-sensor-wake":
                args.extend(("merge-orders", options.reader, os.path.abspath(options.plan),
                             options.target_incarnation, str(options.cut), str(options.expected_revision)))
            elif options.operation.startswith("ordered-"):
                reader = getattr(options, "reader", None)
                remote = getattr(options, "destination_postgres", False)
                if remote:
                    if (options.normalize_orders or options.merge_orders or options.grouped
                            or getattr(options, "sensor_evaluation", None)):
                        raise ValueError("--destination-postgres supports strict plain delivery only")
                    args.append("remote-postgres")
                if options.normalize_orders or options.merge_orders:
                    if options.operation != "ordered-init" and reader is None:
                        raise ValueError("orders normalization or merge requires the exact historical --reader")
                    args.extend(("merge-orders" if options.merge_orders else "normalize-orders", reader or ""))
                elif reader is not None:
                    raise ValueError("--reader requires --normalize-orders or --merge-orders")
                if evaluation := getattr(options, "sensor_evaluation", None):
                    if not options.merge_orders:
                        raise ValueError("--sensor-evaluation requires --merge-orders")
                    args.extend(("sensor-handoff", evaluation))
                group_plans = getattr(options, "group_plan", [])
                if group_plans and not options.grouped:
                    raise ValueError("--group-plan requires --grouped")
                if options.grouped:
                    args.extend(("atomic-group", str(len(group_plans)),
                                 *(os.path.abspath(plan) for plan in group_plans)))
                if (options.after_empty is None) != (options.predicate is None):
                    raise ValueError("--after-empty and --predicate must be given together")
                if options.after_empty is not None:
                    if getattr(options, "prior_plan", None) and options.successor_plan is None:
                        raise ValueError("--prior-plan with --after-empty requires --successor-plan")
                    args.extend(("after-empty", os.path.abspath(options.after_empty),
                                 os.path.abspath(options.successor_plan or options.plan),
                                 options.predicate))
                elif options.successor_plan is not None:
                    raise ValueError("--successor-plan requires --after-empty")
                args.append(os.path.abspath(options.plan))
                if options.operation != "ordered-init":
                    args.extend((options.target_incarnation, str(options.cut),
                                 os.path.abspath(options.prior_plan) if options.prior_plan else ""))
                if options.operation in ("ordered-init", "ordered-deliver", "ordered-reconcile") and not remote:
                    args.append(os.path.abspath(options.destination))
                if options.operation == "ordered-reconcile":
                    args.extend((options.attempt, str(options.hold_generation)))
            elif options.operation != "init":
                if options.operation in ("checkpoint", "pending"):
                    if bool(options.postgres) != bool(options.plan):
                        raise ValueError("--plan is required with --postgres and only valid with it")
                    if options.postgres:
                        args.append(os.path.abspath(options.plan))
                args.append(options.source)
            if options.operation == "record":
                args.extend((
                    str(options.expect_revision), options.cursor, options.window, options.schema,
                    "empty" if options.empty else "batch",
                ))
                if not options.empty:
                    frame = local._read_regular_file(options.batch, 64 * 1024, "capture batch")
            elif options.operation == "poll":
                args.extend((
                    str(options.expect_revision), str(options.after), str(options.through),
                    options.snapshot_sha256,
                ))
                proof = (options.source_attestation, options.attestation_sha256,
                         options.event_time_policy, options.policy_sha256)
                if any(value is not None for value in proof):
                    if not all(proof):
                        raise ValueError("event-time poll requires source attestation and policy files and both SHA-256 pins")
                    args.extend((os.path.abspath(proof[0]), proof[1],
                                 os.path.abspath(proof[2]), proof[3]))
            elif options.operation == "pending":
                args.extend((
                    str(options.cut), str(options.after), str(options.limit),
                    options.consumer, options.target, options.target_incarnation,
                    options.policy, *options.reader,
                ))
            elif options.operation in ("fetch", "freshness", "repair-landing"):
                args.extend((str(options.revision), options.commit, options.materialization))
                if options.operation == "freshness":
                    if options.at_ms is not None and options.max_age_ms is not None:
                        args.extend((str(options.at_ms), str(options.max_age_ms)))
                    elif options.at_unix_seconds is not None and options.max_age_ms is None:
                        args[1] = "freshness-event-time"
                        args.append(str(options.at_unix_seconds))
                    else:
                        raise ValueError("recency requires --at-ms and --max-age-ms; event-time uses --at-unix-seconds")
            request = args, frame
        elif options.command == "cancel" and options.run_id is not None:
            targeted = _target_options(_subparser(parser, "cancel"), options)
            reply = local.cancel(
                options.task, options.db, postgres=options.postgres, run_id=options.run_id,
                **targeted,
            ) if options.task is not None else local.cancel_run(
                options.db, postgres=options.postgres, run_id=options.run_id, **targeted,
            )
            print(json.dumps(reply, separators=(",", ":")))
            return 0 if reply["found"] else 1
        elif options.command == "cancel" and options.target is not None:
            # A project target's execution deployment and its one run.
            backend = _deployment(deployments, _subparser(parser, "cancel"), options)
            request = (
                local._cancel_run_request(None, backend=backend) if options.run
                else local._cancel_request(options.task, None, backend=backend)
            )
        elif options.command == "cancel" and options.run:
            _target_options(_subparser(parser, "cancel"), options)
            request = local._cancel_run_request(options.db, postgres=options.postgres)
        else:  # cancel
            _target_options(_subparser(parser, "cancel"), options)
            request = local._cancel_request(
                options.task, options.db, postgres=options.postgres
            )
        if getattr(options, "check", False):
            if not isinstance(request, local._ExecutionRequest):
                raise ValueError("--check does not apply to a retained named execution")
            diagnostics = local._plan_diagnostics(local._NATIVE, request)
            print(json.dumps(
                {"version": 1, "ok": not diagnostics, "diagnostics": diagnostics},
                separators=(",", ":"),
            ))
            return 1 if diagnostics else 0
        status = local._native(request, capture=False).returncode
        if status == 0 and not ui and options.command == "catalog" and options.operation in _UI_EXPORTS:
            print(_ui.DATA_ONLY, file=sys.stderr)
        # The execution engine answers an unknown task with a reply and exit 1.
        if options.command == "cancel" and status not in (0, 1, 2):
            print("rflow: no usable cancellation acknowledgement", file=sys.stderr)
            return 2
        return status if status >= 0 else 128 - status
    except local.AssetYamlError as exc:
        print(json.dumps(exc.diagnostic, separators=(",", ":")), file=sys.stderr)
    except (ValueError, local.LocalCommandError) as exc:
        print(f"rflow: {exc}", file=sys.stderr)
    except OSError:
        if options.command in ("cancel", "inspect-materialization"):
            message = "cannot resolve database path"
        elif options.command in _RECOVERY_HELP:
            message = "cannot resolve recovery paths"
        elif options.command in (
            "artifact-restore",
            "artifact-restore-materialization",
        ):
            message = "cannot resolve artifact restoration paths"
        else:
            message = "cannot read local source"
            if options.command not in ("plan", "list", "explain"):
                message += " or resolve database path"
        print(f"rflow: {message}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
