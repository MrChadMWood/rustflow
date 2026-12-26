"""`rflow rerun SOURCE --parent RUN ...` and `rflow restore ...` on the execution engine.

A linked rerun submits a new run of SOURCE that re-executes the selected
tasks (``--from``, with ``--downstream``/``--upstream`` closures) and binds
the parent run's retained successes for the rest. ``--dry-run`` prints the
decision and writes nothing. Every selection, reuse and refusal rule is the
engine's (``flow_engine::link``); this module only compiles the plan frame
exactly as ``rflow run --slots`` does and passes the request to ``flow-local``.

``rflow restore status|deactivate|copy|validate|activate`` passes through to
``flow-local restore``. ``rflow rerun`` without ``--parent`` is parsed by
``_local_cli``.
"""

import argparse
import json
import sys

from . import local

_RERUN_USAGE = """rflow rerun SOURCE --parent RUN (--run-id NEW | --dry-run)
                  --from TASK [--from TASK ...] [--downstream] [--upstream]
                  (--db PATH | --postgres) [--slots N] [--yaml DAG.yaml]
                  [--assets FILE]"""

_RESTORE_USAGE = """usage:
  rflow restore status DEPLOYMENT
  rflow restore deactivate DEPLOYMENT --expect-incarnation ID
  rflow restore copy --db SOURCE --target-db NEW --expect-incarnation ID
  rflow restore validate DEPLOYMENT --expect-incarnation ID
                        [--artifact-root DIR] [--object-store CONFIG]
  rflow restore activate DEPLOYMENT --expect-incarnation ID
                        [--artifact-root DIR] [--object-store CONFIG]

DEPLOYMENT is one of --db PATH, --postgres, --backend NAME, --profile FILE
and --target T [--project DIR].

Check, copy and reactivate an execution-engine deployment:
  status      read the deployment namespace, incarnation and active state
  deactivate  deactivate the expected deployment
  copy        copy the inactive SQLite deployment to a new database
  validate    validate the expected inactive deployment; external values
              are verified in the given stores (without one, every
              external value counts as damaged)
  activate    activate the expected inactive deployment under a fresh
              incarnation; with a profile or target whose roles setting is
              on, then grant the deployment's group roles again (a restored
              schema has no grants)
"""


def owns(argv):
    """Whether this module serves the command line."""
    return (argv[:1] == ["rerun"] and "--parent" in argv) or argv[:1] == ["restore"]


def _request(source, parent, tasks, *, run_id, db, postgres, downstream, upstream, dry_run,
             slots, yaml, assets=None, artifact_root=None, object_store=None, trust_codecs=False):
    if not local._native_key(parent):
        raise ValueError("parent must be a native run key")
    if not tasks or any(not local._identifier(task) for task in tasks) or len(set(tasks)) != len(tasks):
        raise ValueError("select at least one distinct task name")
    if dry_run != (run_id is None):
        raise ValueError("give exactly one of run_id or dry_run=True")
    if type(trust_codecs) is not bool:
        raise ValueError("trust_codecs must be True or False")
    request = local._execution_request(
        "run",
        source,
        local._backend_args(db, postgres),
        1,
        yaml=yaml,
        postgres=postgres,
        slots=slots,
        run_id=run_id,
        assets=assets,
        artifact_root=artifact_root,
        object_store=object_store,
    )
    args, frame = local._admitted(local._NATIVE, request)
    if trust_codecs:
        args.append("--trust-codecs")
    selection = ["--parent", parent]
    for task in tasks:
        selection.extend(("--from", task))
    if downstream:
        selection.append("--downstream")
    if upstream:
        selection.append("--upstream")
    if dry_run:
        selection.append("--dry-run")
    return ["rerun", *selection, *args[1:]], frame


def rerun(source, parent, tasks, *, run_id=None, db=None, postgres=False, downstream=False,
          upstream=False, dry_run=False, slots=1, yaml=None, assets=None, artifact_root=None,
          object_store=None, trust_codecs=False):
    """Re-execute ``tasks`` of run ``parent`` as the new linked run ``run_id``.

    Unselected tasks whose declaration is unchanged and whose parent outcome
    is a retained, intact success are bound by receipt, not rerun; changed
    tasks and their dependants always re-execute. Return
    ``{"version", "route", "dry_run", "decision", ...}``; a real rerun adds
    ``replayed`` and the new run's ``report``. Raise LocalCommandError with
    the engine's ``ENGINE_RERUN_REFUSED`` diagnostics when it is refused, and
    LocalRunIncomplete when a re-executed task did not succeed.

    Pass the parent run's ``artifact_root`` and ``object_store`` so reused
    values are read and new ones stored, and ``trust_codecs=True`` when the
    plan declares a pickle or custom codec.
    """
    request = _request(
        source, parent, list(tasks), run_id=run_id, db=db, postgres=postgres,
        downstream=downstream, upstream=upstream, dry_run=dry_run, slots=slots, yaml=yaml,
        assets=assets, artifact_root=artifact_root, object_store=object_store,
        trust_codecs=trust_codecs,
    )
    return _report(local._native(request, capture=True, diagnostic=True))


def _report(result):
    if result.returncode not in (0, 1):
        raise local._engine_failure(result, "rerun report")
    try:
        report = local._decode(result.stdout)
        if (type(report) is not dict or report.get("version") != 1
                or report.get("route") != "engine" or type(report.get("decision")) is not dict):
            raise ValueError
    except (ValueError, RecursionError, TypeError):
        raise local.LocalCommandError("local engine returned an invalid rerun report") from None
    if result.returncode == 1:
        raise local.LocalRunIncomplete(report)
    return report


def _restore(argv):
    from . import _local_deployment

    try:
        rest, target, project = _local_deployment._split_target(argv[1:])
    except ValueError as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
    if target is not None:
        return _local_deployment._on_target(["restore", *rest], target, project)
    try:
        status = local._native((["restore", *_local_deployment._profile_args(argv[1:])], None),
                               capture=False).returncode
    except local.LocalCommandError as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
    return status if status >= 0 else 128 - status


def main(argv):
    if argv[:1] == ["restore"]:
        if argv[1:2] in ([], ["--help"], ["-h"]):
            print(_RESTORE_USAGE, end="")
            return 0 if argv[1:2] else 2
        return _restore(argv)
    parser = argparse.ArgumentParser(
        prog="rflow rerun", usage=_RERUN_USAGE, allow_abbrev=False,
        description="Rerun selected tasks of an execution-engine run as a new linked run. "
        "Unselected tasks whose declaration is unchanged and whose parent outcome is a "
        "retained, intact success are bound by receipt instead of rerun. Print the "
        "decision and, for a real rerun, the new run's report as JSON.",
    )
    parser.add_argument("source", metavar="SOURCE", help="trusted UTF-8 Python file of the new run")
    parser.add_argument("--parent", required=True, metavar="RUN", help="the run to rerun from")
    parser.add_argument("--run-id", dest="run", metavar="NEW", help="name of the new linked run")
    parser.add_argument(
        "--from", dest="tasks", action="append", required=True, metavar="TASK",
        help="a task to re-execute (repeat for more)",
    )
    parser.add_argument(
        "--downstream", action="store_true", help="also re-execute the selected tasks' dependants",
    )
    parser.add_argument(
        "--upstream", action="store_true", help="also re-execute the selected tasks' predecessors",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="print the decision without writing anything",
    )
    backend = parser.add_mutually_exclusive_group(required=True)
    backend.add_argument("--db", metavar="PATH", help="execution-engine SQLite database")
    backend.add_argument(
        "--postgres", action="store_true", help="PostgreSQL via RUSTFLOW_POSTGRES_DSN",
    )
    parser.add_argument(
        "--slots", type=int, default=1, metavar="N", help="concurrent task bodies (default 1)",
    )
    parser.add_argument("--yaml", metavar="DAG.yaml", help="YAML DAG used with SOURCE")
    parser.add_argument(
        "--assets", metavar="FILE", help="asset roles (an assets: mapping) used with SOURCE",
    )
    parser.add_argument(
        "--artifact-root", metavar="PATH",
        help="the parent run's private local artifact store, for values above the inline limit",
    )
    parser.add_argument(
        "--object-store", metavar="FILE",
        help="the parent run's owner-private (0600) S3-compatible bucket configuration",
    )
    parser.add_argument(
        "--trust-codecs", action="store_true",
        help="allow pickle and custom codecs to encode and decode this run's values",
    )
    options = parser.parse_args(argv[1:])
    try:
        request = _request(
            options.source, options.parent, options.tasks, run_id=options.run,
            db=options.db, postgres=options.postgres, downstream=options.downstream,
            upstream=options.upstream, dry_run=options.dry_run, slots=options.slots,
            yaml=options.yaml, assets=options.assets, artifact_root=options.artifact_root,
            object_store=options.object_store, trust_codecs=options.trust_codecs,
        )
        result = local._native(request, capture=True, diagnostic=True)
        if result.returncode < 0:
            # The engine died by a signal: report it as a shell does.
            return 128 - result.returncode
        report = _report(result)
        status = 0
    except local.LocalRunIncomplete as exc:
        report, status = exc.report, 1
    except (local.LocalCommandError, ValueError, OSError) as exc:
        print(f"flow: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True))
    return status
