"""Frozen base-commit SDK request rules (235a4a33c), for the differential test only.

This is the Python copy of the route matrix that stage 0 deleted from
`python/flow_sdk/local.py`: `_execution_request`, `_run_request` and
`_resume_linked_request` with their `_*_SCOPE_ERROR` constants, verbatim from
the base commit. `test_local_plan_request_rules` runs it in the namespace of the
current `flow_sdk.local` (whose helpers it calls) and proves the native admission
table refuses exactly the requests these rules or the engine refused. It is not
part of the SDK. Do not edit: it is the reference the native rows translate.
"""

_OBJECT_STORE_SCOPE_ERROR = (
    "object_store requires PostgreSQL run or resume of an ordinary managed-object graph "
    "without artifact_root, config, keyed_child or expected_incarnation"
)
_DEADLINE_SCOPE_ERROR = "deadline_at_ms requires unconfigured scalar SQLite or PostgreSQL run or resume"
_ONCE_SCOPE_ERROR = (
    "once requires an unconfigured scalar SQLite or PostgreSQL run, resume or "
    "rerun, without assets, loss_policy, deadlines, control rules, checkpoints or managed outputs"
)
_LOSS_POLICY_SCOPE_ERROR = "loss_policy requires unconfigured scalar SQLite or scalar PostgreSQL run or resume"
_CHECKPOINT_REENTRY_SCOPE_ERROR = (
    "loss_policy on a checkpoint task requires a scalar root without an artifact root, "
    "or a placed object consumer with --artifact-root"
)
_OBJECT_SCOPE_ERROR = "output_codec requires a supported ordinary object run/resume with --artifact-root"
_PLACED_OBJECT_SCOPE_ERROR = (
    "SQLite placement with --artifact-root requires ordinary run/resume with built-in JSON v1 "
    "or a trusted pickle or packaged custom codec, without --max-attempts"
)
_CONFIG_SCOPE_ERROR = "config requires unconfigured Python SQLite run or resume with artifact_root"
_PG_OBJECT_SCOPE_ERROR = (
    "PostgreSQL output_codec requires run/resume with --artifact-root and built-in JSON v1, "
    "trusted pickle v1 or a packaged custom codec (or --object-store instead of the root); "
    "placement accepts only a fixed one-retry policy and no --max-attempts"
)
_LINKED_OBJECT_SCOPE_ERROR = (
    "linked output_codec requires built-in JSON or trusted SQLite pickle with --artifact-root, "
    "without assets; pickle does not support body repair, and "
    "PostgreSQL linked JSON supports at most one repair task"
)


def _execution_request(
    command,
    source,
    arguments,
    workers,
    *,
    yaml=None,
    repair_source=None,
    artifact_root=None,
    placement=None,
    unconfigured_scalar_sqlite=False,
    unconfigured_scalar_postgres=False,
    placed_scalar=False,
    postgres=False,
    unconfigured_object_sqlite=False,
    object_postgres=False,
    linked_objects=False,
    max_attempts=None,
    config=None,
    keyed_child=None,
    object_store=False,
):
    if config is not None and (
        command not in ("run", "resume")
        or not unconfigured_object_sqlite
        or artifact_root is None
        or yaml is not None
        or placement is not None
        or repair_source is not None
    ):
        raise ValueError(_CONFIG_SCOPE_ERROR)
    if type(workers) is not int or workers not in (1, 2):
        raise ValueError("workers must be 1 or 2")
    if yaml is not None and (
        command not in ("run", "resume", "rerun", "rerun-postgres", "resume-linked")
        or repair_source is not None
    ):
        raise ValueError("YAML execution does not support repair")
    artifact_args = []
    if artifact_root is not None:
        # With object_store, artifact_root carries the configuration path so
        # that every managed-object scope check sees configured storage.
        flag = "--object-store" if object_store else "--artifact-root"
        root = _absolute_path(artifact_root, f"{flag} requires a nonempty path")
        artifact_args.extend((flag, root))
    plan = _execution_plan(
        source, yaml=yaml, config=config,
        allow_deferral=(unconfigured_scalar_sqlite or placed_scalar
                        or unconfigured_scalar_postgres
                        or (yaml is None and not object_store
                            and placement is not None and artifact_root is not None
                            and command in ("run", "resume")))
        and max_attempts is None,
    )
    if keyed_child is not None:
        from ._local_keyed import declaration

        plan["keyed_child"] = declaration(plan["source"], plan["tasks"], keyed_child)
    if (postgres
            and any("deferral" in entry for entry in plan["tasks"])
            and any("retry" in entry for entry in plan["tasks"])):
        raise ValueError("PostgreSQL checkpoint deferral does not support classified retry")
    if yaml is not None and command not in ("run", "resume"):
        _reject_all_done(plan["tasks"])
        if any("retry" in entry for entry in plan["tasks"]):
            raise ValueError("YAML retry policy requires ordinary run or resume")
    objects = _has_objects(plan["tasks"])
    named = _has_named(plan["tasks"])
    if named:
        json_slots = all(
            codec["id"] == "json"
            for entry in plan["tasks"]
            for codec in entry.get("named_outputs", {}).values()
        )
        linked_named = (
            command in ("rerun", "rerun-postgres", "resume-linked")
            and linked_objects and repair_source is None and max_attempts is None
        )
        if placement is not None:
            slots = [
                slot for entry in plan["tasks"] for slot in entry.get("input_slots", {}).values()
            ]
            if (
                command not in ("run", "resume")
                or artifact_root is None or max_attempts is not None
                or not json_slots or len(slots) != len(set(slots))
            ):
                raise ValueError(
                    "configured named outputs require local SQLite or dedicated-socket PostgreSQL, "
                    "two JSON slots, distinct consumer slots, and an artifact root without max_attempts"
                )
        elif object_postgres or linked_named:
            if not json_slots:
                raise ValueError("this named-output route requires two JSON slots")
        elif not unconfigured_object_sqlite or config is not None:
            raise ValueError("named outputs require a supported unconfigured route with an artifact root")
    recorded = any("record_assets" in entry for entry in plan["tasks"])
    if yaml is not None and (objects or recorded) != (artifact_root is not None):
        declared = "output_codec or record_assets" if recorded else "output_codec"
        raise ValueError(f"YAML requires --artifact-root exactly when {declared} is declared")
    if recorded and (
        command not in ("run", "resume") or artifact_root is None or placement is not None
        or keyed_child is not None or repair_source is not None or max_attempts is not None
        or object_store or config is not None
    ):
        raise ValueError(
            "record_assets requires a fresh unconfigured run or resume with --artifact-root"
        )
    placed_objects = placement is not None and artifact_root is not None
    placed_codecs = (*_BUILTIN_OBJECT_CODECS, "custom")
    if placed_objects and (
        not objects or any(
            entry.get("output_codec", {}).get("id", "json") not in placed_codecs
            for entry in plan["tasks"]
        )
    ):
        raise ValueError(_PG_OBJECT_SCOPE_ERROR if postgres else _PLACED_OBJECT_SCOPE_ERROR)
    if objects:
        if command in ("rerun", "rerun-postgres", "resume-linked"):
            if not linked_objects:
                raise ValueError(_LINKED_OBJECT_SCOPE_ERROR)
            _check_linked_object_tasks(
                plan["tasks"], json_only=postgres or repair_source is not None,
            )
        elif object_postgres and not named:
            # Both local backends accept the same trusted codecs, configured
            # or not. Placed PostgreSQL objects take one fixed retry; the
            # unconfigured route (artifact root or object store) takes the
            # bounded budget.
            if any(
                "retry" in entry and placed_objects and len(entry["retry"]) > 1
                for entry in plan["tasks"]
            ):
                raise ValueError(_PG_OBJECT_SCOPE_ERROR)
        elif not (unconfigured_object_sqlite or placed_objects or object_postgres):
            raise ValueError(_OBJECT_SCOPE_ERROR)
    attempt_args = []
    if max_attempts is not None:
        if type(max_attempts) is not int or max_attempts != 1 or workers != 1 or not objects:
            raise ValueError("max_attempts must be 1 and requires output_codec with one worker")
        attempt_args = ["--max-attempts", "1"]
    deferring = any("deferral" in entry for entry in plan["tasks"])
    if deferring and _checkpoint_reentry(plan["tasks"]):
        # Checkpoint re-entry needs a durably identified root: a scalar root
        # (configured or not) or a placed custom-object consumer whose bytes
        # stay in the local artifact root, on SQLite or PostgreSQL.
        if artifact_root is not None and (placement is None or object_store):
            raise ValueError(_CHECKPOINT_REENTRY_SCOPE_ERROR)
    elif deferring or not (
        unconfigured_scalar_sqlite or unconfigured_scalar_postgres or (postgres and placed_scalar)
    ):
        _reject_loss_policy(plan["tasks"])
    if not (
        unconfigured_scalar_sqlite
        or unconfigured_scalar_postgres
        or (command in ("rerun", "rerun-postgres") and artifact_root is None
            and repair_source is None and placement is None)
    ):
        _reject_once(plan["tasks"])
    # An unconfigured managed-object graph on either local backend (or with
    # a PostgreSQL object store) can add control-only all_done joins and
    # absolute cutoffs, with retries and max_attempts, on run and exact resume.
    scheduled_objects = (
        objects and not named and placement is None
        and command in ("run", "resume") and (unconfigured_object_sqlite or object_postgres)
    )
    if not (unconfigured_scalar_sqlite or (objects and unconfigured_object_sqlite)):
        _check_restricted_execution_tasks(
            plan["tasks"],
            extended_retry=(
                (placed_objects and not object_postgres) or unconfigured_scalar_postgres
                or scheduled_objects
                or (objects and linked_objects
                    and command in ("rerun", "rerun-postgres", "resume-linked"))
            ),
            scalar_postgres=unconfigured_scalar_postgres or scheduled_objects,
            allow_all_done=(
                (unconfigured_scalar_postgres or scheduled_objects)
                and (yaml is None or scheduled_objects)
                and not any(entry.get("assets") for entry in plan["tasks"])
            ),
        )
    _reject_subsettable(plan["tasks"])
    if placement is not None:
        plan["placement"] = placement
    if ((placed_objects or object_postgres or (named and not postgres))
            and (modules := _pinned_codec_modules(plan["tasks"]))):
        plan["codec_origins"] = _probe_placed_codec_origins(modules)
    if artifact_args:
        plan["artifacts"] = True
    if repair_source is not None:
        # Keep the original plan intact; native preflight checks the proposed edit.
        # Repair is a specialized route and keeps the 64 KiB source bound.
        plan["repair_source"] = _read_source(repair_source, _SOURCE_LIMIT)
    frame = _encode(plan)
    args = _execution_args(command, [*arguments, *artifact_args, *attempt_args], workers)
    if (command == "run" and not postgres and placement is None and keyed_child is None
            and not _has_named(plan["tasks"])):
        report = environment()
        if not _valid_environment(report):
            raise LocalCommandError("cannot collect a usable launch environment report")
        args.extend(("--environment-json", _encode(report).decode("ascii")))
    return args, frame


def _run_request(
    source,
    db,
    workers,
    *,
    postgres=False,
    command="run",
    yaml=None,
    artifact_root=None,
    placement=None,
    max_attempts=None,
    config=None,
    expected_incarnation=None,
    keyed_child=None,
    object_store=None,
):
    if object_store is not None:
        if (
            command not in ("run", "resume")
            or not postgres
            or artifact_root is not None
            or config is not None
            or keyed_child is not None
            or expected_incarnation is not None
        ):
            raise ValueError(_OBJECT_STORE_SCOPE_ERROR)
        artifact_root = object_store
    if keyed_child is not None and (
        command not in ("run", "resume")
        or postgres or yaml is not None or artifact_root is None or placement is not None
        or config is not None or expected_incarnation is not None
    ):
        raise ValueError("keyed_child requires unconfigured Python SQLite with an artifact root")
    if expected_incarnation is not None and (
        not _native_key(expected_incarnation)
        or command != "run"
        or not postgres
        or artifact_root is None
        or placement is not None
        or max_attempts is not None
        or config is not None
    ):
        raise ValueError(
            "expected_incarnation requires an unconfigured PostgreSQL JSON first run "
            "with its provisioned artifact root"
        )
    if config is not None and placement is not None:
        raise ValueError(_CONFIG_SCOPE_ERROR)
    if placement is not None:
        if artifact_root is not None and max_attempts is not None:
            raise ValueError(_PG_OBJECT_SCOPE_ERROR if postgres else _PLACED_OBJECT_SCOPE_ERROR)
        if type(workers) is not int or workers != 1:
            raise ValueError("placement chooses the local workers; omit workers")
        _check_placement(placement, command)
        if "domains" in placement and not postgres:
            raise ValueError(
                "placement domains require dedicated PostgreSQL scalar or managed-object execution"
            )
    args, frame = _execution_request(
        command,
        source,
        _backend_args(db, postgres),
        workers,
        yaml=yaml,
        artifact_root=artifact_root,
        placement=placement,
        max_attempts=max_attempts,
        config=config,
        keyed_child=keyed_child,
        unconfigured_scalar_sqlite=(
            command in ("run", "resume")
            and not postgres
            and artifact_root is None
            and placement is None
        ),
        unconfigured_scalar_postgres=(
            command in ("run", "resume")
            and postgres
            and artifact_root is None
            and placement is None
        ),
        placed_scalar=(
            command in ("run", "resume")
            and artifact_root is None
            and placement is not None
        ),
        postgres=postgres,
        unconfigured_object_sqlite=(
            command in ("run", "resume")
            and not postgres
            and artifact_root is not None
            and placement is None
        ),
        object_postgres=(
            command in ("run", "resume")
            and postgres
            and artifact_root is not None
        ),
        object_store=object_store is not None,
    )
    if expected_incarnation is not None:
        args.extend(("--expect-incarnation", expected_incarnation))
    return args, frame


def _resume_linked_request(
    source, db, workers, *, postgres=False, yaml=None, repair_source=None, artifact_root=None,
    max_attempts=None,
):
    return _execution_request(
        "resume-linked",
        source,
        _backend_args(db, postgres),
        workers,
        yaml=yaml,
        repair_source=repair_source,
        artifact_root=artifact_root,
        postgres=postgres,
        linked_objects=artifact_root is not None,
        max_attempts=max_attempts,
    )
