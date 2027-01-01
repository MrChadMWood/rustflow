"""`rflow rerun SOURCE --parent RUN ...` and `rflow restore ...` on the execution engine.

A linked rerun submits a new run of SOURCE that re-executes the selected
tasks (``--from``, or ``--asset KEY`` for the task that declares the key,
with ``--downstream``/``--upstream`` closures) and binds
the parent run's retained successes for the rest. ``--partition`` and
``--partitions`` narrow the rerun to a subset of the parent's partitions:
only those slices re-execute, and the rest keep the parent's records.
``--dry-run`` prints the decision and writes nothing. Every selection, reuse and refusal rule is the
engine's (``flow_engine::link``); this module only compiles the plan frame
exactly as ``rflow run --slots`` does and passes the request to ``flow-local``.
On ``--target T`` the linked run is submitted to the target's deployment and,
as ``rflow run --target T`` does, a ``rflow worker --once`` of the target
then does the work available; the reply is the new run's report after it.

``rflow restore status|deactivate|copy|validate|activate`` passes through to
``flow-local restore``. ``rflow rerun --help`` describes the linked rerun;
the older ``rflow rerun SOURCE --from-db PATH`` form is parsed by
``_local_cli``.
"""

import argparse
import contextlib
import json
import os
import sys

from . import local

_RERUN_USAGE = """rflow rerun SOURCE --parent RUN (--run-id NEW | --dry-run)
                  (--from TASK | --asset KEY) ... [--downstream] [--upstream]
                  [--partition [DOMAIN=]KEY ... | --partitions [DOMAIN=]FIRST..LAST]
                  (--db PATH | --postgres | --target T [--project DIR])
                  [--slots N] [--yaml DAG.yaml] [--assets FILE]"""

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
  deactivate  deactivate the expected deployment; a worker still running a
              task stops its body at its next lease renewal or control
              step, completes nothing and exits (effects so far remain)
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
    """Whether this module serves the command line: every `rflow restore`,
    and `rflow rerun` with --parent or asking for help. `_local_cli` parses
    the older form, `rflow rerun SOURCE --from-db PATH`."""
    if argv[:1] == ["rerun"]:
        return "--parent" in argv or (
            ("--help" in argv or "-h" in argv) and "--from-db" not in argv
        )
    return argv[:1] == ["restore"]


@contextlib.contextmanager
def _deployment(db, postgres, target, project):
    """``(backend, check, postgres, stores)`` for the length of the block:
    the native backend arguments, the ``--db``/``--postgres`` arguments the
    plan check reads, whether the deployment is PostgreSQL, and the native
    arguments of a target's artifact store (none without a target)."""
    if target is None:
        if project is not None:
            raise ValueError("project requires target")
        backend = local._backend_args(db, postgres)
        yield backend, backend, postgres, []
        return
    if type(postgres) is not bool:
        raise ValueError("postgres must be True or False")
    if db is not None or postgres:
        raise ValueError("select exactly one of db, postgres=True and target")
    if not local._native_key(target):
        raise ValueError("target must be a target name of the project")
    from . import _local_deployment

    with _local_deployment.target_deployment(target, project) as (backend, on_postgres, stores):
        # The plan check reads only which backend kind it is.
        check = ["--postgres"] if on_postgres else ["--db", backend[-1]]
        yield backend, check, on_postgres, stores


def _request(source, parent, tasks, *, run_id, backend, check, postgres, downstream, upstream,
             dry_run, slots, yaml, assets=None, artifact_root=None, object_store=None,
             trust_codecs=False, partition=(), partitions=(), select_assets=(), stores=()):
    if not local._native_key(parent):
        raise ValueError("parent must be a native run key")
    if any(not local._identifier(task) for task in tasks) or len(set(tasks)) != len(tasks):
        raise ValueError("tasks must be distinct task names")
    if any(not local._asset_key(key) for key in select_assets) or len(set(select_assets)) != len(select_assets):
        raise ValueError("select_assets must be distinct asset keys")
    if not tasks and not select_assets:
        raise ValueError("select at least one task or asset")
    if dry_run != (run_id is None):
        raise ValueError("give exactly one of run_id or dry_run=True")
    if type(trust_codecs) is not bool:
        raise ValueError("trust_codecs must be True or False")
    request = local._execution_request(
        "run",
        source,
        check,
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
    args = [args[0], *backend, *args[1 + len(check):]]
    if artifact_root is None and object_store is None:
        # On a target: the store its workers publish values to.
        args.extend(stores)
    if trust_codecs:
        args.append("--trust-codecs")
    selection = ["--parent", parent]
    for task in tasks:
        selection.extend(("--from", task))
    for key in select_assets:
        selection.extend(("--asset", key))
    if downstream:
        selection.append("--downstream")
    if upstream:
        selection.append("--upstream")
    for key in partition:
        selection.extend(("--partition", key))
    for span in partitions:
        selection.extend(("--partitions", span))
    if dry_run:
        selection.append("--dry-run")
    return ["rerun", *selection, *args[1:]], frame


def rerun(source, parent, tasks, *, run_id=None, db=None, postgres=False, target=None,
          project=None, downstream=False, upstream=False, dry_run=False, slots=1, yaml=None,
          assets=None, artifact_root=None, object_store=None, trust_codecs=False,
          partition=(), partitions=(), select_assets=()):
    """Re-execute ``tasks`` of run ``parent`` as the new linked run ``run_id``.

    ``select_assets`` (asset keys) also re-executes each task that declares
    one of the keys, whole, as if it were named in ``tasks``; a key no task
    declares is refused (``RERUN_UNKNOWN_ASSET``). ``assets`` is the asset
    roles file, as run() takes it.

    Unselected tasks whose declaration is unchanged and whose parent outcome
    is a retained, intact success are bound by receipt, not rerun; changed
    tasks and their dependants always re-execute. The linked run carries the
    parent's run context (``run_context()`` in its tasks returns the
    parent's) and an ordered task keeps the parent's stream units. Return
    ``{"version", "route", "dry_run", "decision", ...}``; a real rerun adds
    ``replayed`` and the new run's ``report``. Raise LocalCommandError with
    the engine's ``ENGINE_RERUN_REFUSED`` diagnostics when it is refused, and
    LocalRunIncomplete when a re-executed task did not succeed.

    Name the deployment with ``db``, ``postgres=True`` or ``target`` (a target
    of the project found from ``project``, default the current directory). On
    a target, a ``rflow worker --once`` of the target with ``slots`` slots
    does the work available after the submission (``slots=0`` only submits)
    and the report is read after it.

    ``partition`` (``[DOMAIN=]KEY`` strings) or ``partitions``
    (``[DOMAIN=]FIRST..LAST``) narrow the rerun to a subset of the parent's
    partitions: the tasks of those slices re-execute on them only, a slice
    left out keeps the parent's record, and a slice outside the parent's
    selection is refused (``RERUN_PARTITION_OUTSIDE_PARENT``).

    Pass the parent run's ``artifact_root`` and ``object_store`` so reused
    values are read and new ones stored, and ``trust_codecs=True`` when the
    plan declares a pickle or custom codec.
    """
    return _report(_rerun(
        source, parent, list(tasks), run_id=run_id, db=db, postgres=postgres, target=target,
        project=project, downstream=downstream, upstream=upstream, dry_run=dry_run, slots=slots,
        yaml=yaml, assets=assets, artifact_root=artifact_root, object_store=object_store,
        trust_codecs=trust_codecs, partition=tuple(partition), partitions=tuple(partitions),
        select_assets=tuple(select_assets),
    ))


def _rerun(source, parent, tasks, *, run_id, db, postgres, target, project, slots, dry_run,
           **selection):
    """The engine's ``(returncode, stdout, stderr)``-like result of one rerun."""
    with _deployment(db, postgres, target, project) as (backend, check, on_postgres, stores):
        on_target = target is not None
        if on_target and (type(slots) is not int or not 0 <= slots <= local._ENGINE_SLOTS):
            raise ValueError(f"slots must be an integer from 0 to {local._ENGINE_SLOTS}")
        request = _request(
            source, parent, tasks, run_id=run_id, backend=backend, check=check,
            postgres=on_postgres, dry_run=dry_run, slots=0 if on_target else slots,
            stores=stores, **selection,
        )
        result = local._native(request, capture=True, diagnostic=True)
        if not on_target or dry_run or slots == 0 or result.returncode != 0:
            return result
        submitted = _decoded(result)
        if (type(submitted.get("report")) is not dict
                or type(submitted["decision"].get("tasks")) is not list):
            raise local.LocalCommandError("local engine returned an invalid rerun report")
        # The target's own worker does the work available, as `rflow run
        # --target T` does; its events go to stderr.
        given = selection.get("artifact_root"), selection.get("object_store")
        worker_stores = list(stores)
        if given != (None, None):
            worker_stores = []
            if given[0] is not None:
                worker_stores += ["--artifact-root", os.path.abspath(given[0])]
            if given[1] is not None:
                worker_stores += ["--object-store", os.path.abspath(given[1])]
        worker = local._native(
            (["worker", *backend, *worker_stores, "--python", sys.executable, "--once",
              "--slots", str(slots)],
             None),
            capture=True, diagnostic=True,
        )
        sys.stderr.write((worker.stdout + worker.stderr).decode("utf-8", errors="replace"))
        if worker.returncode != 0:
            raise local.LocalCommandError(
                f"the worker of target {target} exited with status {worker.returncode}")
        read = local._native((["inspect", "--run", submitted["report"]["run"], *backend], None),
                             capture=True, diagnostic=True)
        if read.returncode != 0:
            raise local._engine_failure(read, "run report")
        try:
            report = local._decode(read.stdout)
            if type(report) is not dict or type(report.get("tasks")) is not dict:
                raise ValueError
        except (ValueError, RecursionError):
            raise local.LocalCommandError(
                "local engine returned an invalid run report") from None
        submitted["report"] = report
        # Done when every re-executed task succeeded, as on --db and --postgres.
        done = all(task["action"] != "run"
                   or report["tasks"].get(task["task"], {}).get("state") == "succeeded"
                   for task in submitted["decision"]["tasks"])
        result.returncode = 0 if done else 1
        result.stdout = json.dumps(submitted).encode()
        return result


def _decoded(result):
    try:
        report = local._decode(result.stdout)
        if (type(report) is not dict or report.get("version") != 1
                or report.get("route") != "engine" or type(report.get("decision")) is not dict):
            raise ValueError
    except (ValueError, RecursionError, TypeError):
        raise local.LocalCommandError("local engine returned an invalid rerun report") from None
    return report


def _report(result):
    if result.returncode not in (0, 1):
        raise local._engine_failure(result, "rerun report")
    report = _decoded(result)
    if result.returncode == 1:
        raise local.LocalRunIncomplete(report)
    return report


def _restore(argv):
    from . import _local_deployment

    try:
        rest, target, project = _local_deployment._split_target(argv[1:])
    except ValueError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    if target is not None:
        # validate and activate verify external values in the target's store.
        return _local_deployment._on_target(["restore", *rest], target, project,
                                            stores=rest[:1] in (["validate"], ["activate"]))
    try:
        status = local._native((["restore", *_local_deployment._profile_args(argv[1:])], None),
                               capture=False).returncode
    except local.LocalCommandError as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    return status if status >= 0 else 128 - status


def _restore_help(verb):
    """`rflow restore VERB --help`: VERB's usage lines, what DEPLOYMENT is and
    VERB's description; the whole usage for a verb it does not list."""
    lines = _RESTORE_USAGE.splitlines()
    note = lines.index("DEPLOYMENT is one of --db PATH, --postgres, --backend NAME, --profile FILE")
    usage, described, taking = [], [], False
    for line in lines[1:note]:
        if line.startswith("  rflow restore "):
            taking = line.split()[2] == verb
        if taking and line.strip():
            usage.append(line)
    taking = False
    for line in lines[note + 3:]:
        if line.startswith("  ") and not line.startswith("   "):
            taking = line.split()[0] == verb
        if taking:
            described.append(line)
    if not usage:
        return _RESTORE_USAGE
    return "\n".join(["usage:", *usage, "", *lines[note:note + 2], "", *described, ""]) + "\n"


def main(argv):
    if argv[:1] == ["restore"]:
        if argv[1:2] in ([], ["--help"], ["-h"]):
            print(_RESTORE_USAGE, end="")
            return 0 if argv[1:2] else 2
        if "--help" in argv or "-h" in argv:
            print(_restore_help(argv[1]), end="")
            return 0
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
        "--from", dest="tasks", action="append", default=[], metavar="TASK",
        help="a task to re-execute (repeat for more)",
    )
    parser.add_argument(
        "--asset", dest="select_assets", action="append", default=[], metavar="KEY",
        help="re-execute the task that declares asset KEY (repeat for more)",
    )
    parser.add_argument(
        "--downstream", action="store_true", help="also re-execute the selected tasks' dependants",
    )
    parser.add_argument(
        "--upstream", action="store_true", help="also re-execute the selected tasks' predecessors",
    )
    parser.add_argument(
        "--partition", action="append", default=[], metavar="[DOMAIN=]KEY",
        help="re-execute only this partition of the parent's selection (repeatable)",
    )
    parser.add_argument(
        "--partitions", action="append", default=[], metavar="[DOMAIN=]FIRST..LAST",
        help="re-execute only these partitions of the parent's selection",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="print the decision without writing anything",
    )
    from ._local_cli import _add_backend, _add_target, _target_options

    _add_target(
        _add_backend(parser, db_help="execution-engine SQLite database"), parser,
    )
    parser.add_argument(
        "--slots", type=int, default=1, metavar="N",
        help="concurrent task bodies (default 1); with --target, the slots of the target's "
        "worker, and 0 only submits",
    )
    parser.add_argument("--yaml", metavar="DAG.yaml", help="YAML DAG used with SOURCE")
    parser.add_argument(
        "--assets", metavar="FILE", help="asset roles (an assets: mapping) used with SOURCE",
    )
    parser.add_argument(
        "--artifact-root", metavar="PATH",
        help="the parent run's private local artifact store, for values above the inline limit "
             "(with --target, default: the target's artifacts)",
    )
    parser.add_argument(
        "--object-store", metavar="FILE",
        help="the parent run's S3-compatible bucket configuration (keep it mode 0600; "
             "one other users can read is used after a warning)",
    )
    parser.add_argument(
        "--trust-codecs", action="store_true",
        help="allow pickle and custom codecs to encode and decode this run's values",
    )
    options = parser.parse_args(argv[1:])
    if not options.tasks and not options.select_assets:
        parser.error("give at least one --from TASK or --asset KEY")
    deployment = _target_options(parser, options)
    try:
        result = _rerun(
            options.source, options.parent, options.tasks, run_id=options.run,
            db=options.db, postgres=options.postgres, **deployment,
            downstream=options.downstream, upstream=options.upstream, dry_run=options.dry_run,
            slots=options.slots, yaml=options.yaml, assets=options.assets,
            artifact_root=options.artifact_root, object_store=options.object_store,
            trust_codecs=options.trust_codecs, partition=options.partition,
            partitions=options.partitions, select_assets=tuple(options.select_assets),
        )
        if result.returncode < 0:
            # The engine died by a signal: report it as a shell does.
            return 128 - result.returncode
        report = _report(result)
        status = 0
    except local.LocalRunIncomplete as exc:
        report, status = exc.report, 1
    except (local.LocalCommandError, ValueError, OSError) as exc:
        print(f"rflow: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True))
    return status
