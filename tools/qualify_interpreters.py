"""Which interpreter lanes run each installed check of the local-preview gate.

Every lane installs the same wheel and native binary, so another lane can only
find a defect in what Python itself runs: the SDK, the worker and the
console entry points. The release gate therefore runs two lanes: the full
matrix on the newest supported CPython (3.14) and, on the oldest (3.11),
only the reviewed SDK-facing checks below. The nightly tier and the
publication gate (``--publication``) run every check on every supported
lane, 3.11 through 3.14.

Every installed journey, wheel-installed native consumer, local H/I/J
chain and supplement has an explicit decision here or in its journey's
``GATE_LANES`` declaration (see ``declared_lanes``). A check without one
runs on every lane, and ``tools/tests/test_qualify_local_preview.py``
fails until it is decided. The reasoning for each family is in
docs/development/build-and-test.md ("Interpreter matrix").
"""

import ast
import re
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
INSTALLED = ROOT / "tests/installed"

# Every supported CPython minor, oldest first.
SUPPORTED = ("3.11", "3.12", "3.13", "3.14")
OLDEST, LATEST = SUPPORTED[0], SUPPORTED[-1]
# The lanes of the release gate: the oldest and the newest supported minor.
RELEASE_LANES = (OLDEST, LATEST)
LATEST_ONLY = (LATEST,)


@dataclass(frozen=True)
class Decision:
    # Lanes in the release gate.
    gate: tuple[str, ...]
    # Lanes in the nightly tier and the publication gate.
    full: tuple[str, ...]
    family: str


# Journeys whose outcome depends on the Python lane: they run on both
# release-gate lanes and on every lane of the full matrix.
SDK_JOURNEYS = {
    "install, authoring and plan emission": (
        "local_preview", "control_dag", "structural_columns", "ordinary_definition_handoff",
        "ordinary_asset_run", "ordinary_capture_declaration", "ordinary_familiar_tasks",
        "tutorial_examples", "guide_examples", "ui_core_only", "ui_metadata",
    ),
    "values and codecs": (
        "engine_values", "ordinary_objects", "ordinary_artifact", "ordinary_named_outputs",
        "ordinary_named_custom",
    ),
    "typed config": ("ordinary_typed_config_cli", "ordinary_typed_config_sdk"),
    "YAML": ("ordinary_yaml", "ordinary_yaml_json", "asset_yaml_fragments", "asset_yaml_materialization",
             "ordinary_yaml_retry"),
    "hooks and resources": ("ordinary_hooks", "ordinary_resources"),
    "environment and relocation": ("ordinary_environment", "ordinary_environment_lifecycle"),
    "worker protocol under retry, kill and resume": (
        "ordinary_retry", "ordinary_retry_budget", "ordinary_cancel", "ordinary_resume",
        "ordinary_renewal", "ordinary_renewal_runner_loss", "ordinary_hold", "ordinary_deadline",
        "fault-paused-worker", "ordinary_durable_progress", "ordinary_deferral",
        "ordinary_provisional_yields",
    ),
    # The repeated plain `rflow run` goes through the lane's console entry
    # point, and `python orders.py` repeats it through the lane's own
    # `run(__file__)`.
    "scheduled re-entry": ("ordinary_scheduled_reentry", "postgres-ordinary_scheduled_reentry"),
    "one PostgreSQL journey": ("postgres_preview",),
    "one S3 journey": ("ordinary_postgres_s3_objects",),
}

# Journeys that run on 3.14 only in the release gate and on every lane of
# the full matrix, by family. Their Python side is one of the SDK journeys
# above; what they add is native.
LATEST_JOURNEYS = {
    "PostgreSQL store variants": (
        "postgres-ordinary_yaml", "postgres-ordinary_yaml_retry", "postgres-ordinary_upstream",
        "postgres-ordinary_environment_lifecycle", "postgres-control_all_done", "postgres-ordinary_object_schedule",
        "postgres-ordinary_hooks", "postgres-ordinary_resources", "postgres-ordinary_provisional_yields",
        "postgres-engine_values", "postgres-ordinary_yaml_json", "postgres-ordinary_familiar_tasks",
        "postgres-ordinary_failure_reexecution", "postgres-ordinary_hold", "postgres-ordinary_retry",
        "postgres-control_dag", "postgres-structural_columns", "postgres-ordinary_cancel",
        "postgres-ordinary_resume", "postgres-ordinary_asset_run", "postgres-ordinary_durable_progress",
        "postgres-ordinary_linked_json", "postgres-scalar-renewal", "postgres-renewable-lifetimes",
        "postgres-named-acceptance-ack", "yaml-postgres-checkpoint", "yaml-postgres-retry-safe-loss",
        "postgres-ready-sweep", "yaml-postgres-ready-sweep", "postgres-fault-paused-worker",
        "postgres-fault-cancel-race", "postgres-fault-run-cancel-race", "postgres-fault-backend-loss",
        "postgres-deferral-reentry", "postgres-ordinary_claim_race", "postgres-ordinary_shared_join",
        "postgres-many_runs", "ordinary_postgres_artifact", "ordinary_postgres_json",
        "ordinary_postgres_named_json", "ordinary_postgres_named_recovery",
        "ordinary_postgres_linked_json_recovery", "ordinary_postgres_deferral",
        "ordinary_postgres_retry_safe_loss", "ordinary_postgres_deadline", "ordinary_postgres_lifecycle",
        "ordinary_postgres_rerun", "ordinary_postgres_preprovision", "ordinary_postgres_approved_runs",
    ),
    "materialization": (
        "ordinary_materialization", "ordinary_materialization_dag", "ordinary_gated_materialization",
        "ordinary_multi_materialization", "ordinary_mixed_materialization", "ordinary_completed_empty",
        "ordinary_subset_materialization", "ordinary_two_scalar_materialization",
        "ordinary_scalar_materialization", "ordinary_scalar_batch_materialization",
        "dependent_materialization", "ordinary_artifact_input_materialization",
        "ordinary_materialization_staging_retry", "ordinary_materialization_artifact_restore",
        "ordinary_asset_selection", "ordinary_artifact_recompute", "ordinary_artifact_restore",
        "postgres-ordinary_materialization", "postgres-ordinary_materialization_dag",
        "postgres-ordinary_gated_materialization", "postgres-ordinary_multi_materialization",
        "postgres-ordinary_mixed_materialization", "postgres-ordinary_completed_empty",
        "postgres-ordinary_subset_materialization", "postgres-ordinary_two_scalar_materialization",
        "postgres-ordinary_scalar_materialization", "postgres-ordinary_scalar_batch_materialization",
        "postgres-dependent_materialization", "postgres-ordinary_materialization_staging_retry",
        "postgres-ordinary_materialization_artifact_restore", "postgres-ordinary_asset_selection",
    ),
    "capture, inbox and ordered delivery": (
        "incremental_capture", "ordinary_landing_schema", "ordinary_capture_link",
        "manual_orders_capture_recovery", "protected_once_inbox", "grouped_inbox_delivery",
        "competing_target_writers", "noop_merge_consumption", "load_failure_pending",
        "historical_capture_window", "worked_case_sqlite", "manual_policy_bypass",
        "ordinary_postgres_capture", "ordinary_postgres_ordered_inbox", "grouped_postgres_inbox",
        "ordinary_postgres_orders_merge", "postgres-ordered-hold-restart", "postgres-ordered-hold-paused",
        "postgres-once-only-repeat-refusal", "postgres-ordered-inbox-reconcile",
        "postgres-ordered-inbox-mixed-schemas", "postgres-ordered-empty-predicate",
        "postgres-ordered-load-failure", "postgres-ordered-correction", "postgres-remote-destination",
        "postgres-orders-merge-trigger-refusal", "postgres-scheduled-orders-merge",
        "postgres-worked-case-orders-merge", "postgres-paged-ordered-merge-sensor",
        "postgres-ordered-merge-sensor-race",
    ),
    "schedules, sensors, windows and backfills": (
        "ordinary_daily_schedule", "ordinary_monthly_window", "project_d_mixed_partitions",
        "ordinary_dynamic_membership", "ordinary_all_mapping", "ordinary_object_schedule",
        "ordinary_sparse_region_window", "daily_backfill_campaign", "daily_backfill_stage_repair",
        "daily_backfill_prior_day_policy", "daily_backfill_registered_membership",
        "daily_backfill_stage_restart", "ordinary_sensor_atomic", "ordinary-sensor-cursor-reset",
        "ordinary-sensor-multiple-targets", "ordinary-sensor-dispatch", "ordinary-sensor-rounds",
        "ordinary-sensor-exact-cut",
    ),
    "recovery, restore, repair and rerun": (
        "ordinary_recovery", "ordinary_restore_activation", "ordinary_linked_json",
        "ordinary_linked_resume", "ordinary_repair", "ordinary_rerun", "ordinary_named_recovery",
        "ordinary_named_slot_repair", "ordinary_named_upstream", "ordinary_multi_repair",
        "ordinary_checkpoint_restore", "ordinary_keyed_children", "recovery-live-source",
        "yaml-sqlite-linked-json", "yaml-sqlite-retry-safe-loss", "ordinary_deferral_reentry",
        "ordinary_failure_reexecution", "ordinary_named_fanout", "postgres-ordinary_recovery",
        "postgres-ordinary_restore_activation", "postgres-ordinary_multi_repair",
        "postgres-ordinary_checkpoint_restore", "postgres-recovery-live-source",
        "postgres-recovery-live-backup", "postgres-s3-restore-activation",
        "ordinary_upstream", "linked_ancestry",
    ),
    "engine arbitration and fault boundaries": (
        "fault-cancel-race", "fault-run-cancel-race", "ordinary_claim_race", "ordinary_keyed_seal_loss",
        "ordinary_shared_join", "ordinary_tolerant_join",
    ),
    "scale, limits and backend parity": (
        "backend_parity", "postgres-concurrent-kill", "many_runs", "plan_limit_boundary",
        "plan_100k_tasks", "daily_backfill_large_resume", "daily_backfill_large_resume_4096", "ui_sizes",
    ),
    "independent hosts and shared deployments": (
        "postgres-independent-hosts", "postgres-automation-independent-hosts",
        "shared_deployment_workers", "shared_deployment_eligibility", "shared_deployment_isolated_nodes",
        "shared_deployment_control", "shared_deployment_modes", "maintenance_jobs",
        "postgres-maintenance_jobs", "worker_roles", "postgres-worker_roles",
        "run_concurrency", "postgres-run_concurrency",
    ),
    "native S3 observation route": ("s3-observation-route",),
    "lineage and catalog exports": (
        "engine_lineage_export", "catalog_export_job", "lineage_emit_job",
        "postgres-lineage_emit_job", "history_export_job", "postgres-history_export_job",
        "s3-lineage_emit_job", "postgres-s3-lineage_emit_job", "s3-history_export_job",
        "postgres-s3-history_export_job",
        "engine_assets", "postgres-engine_assets",
        "engine_observed_schema", "postgres-engine_observed_schema",
    ),
    "run context": ("engine_run_context", "postgres-engine_run_context"),
    "triggers over runs and assets": ("engine_conditions", "postgres-engine_conditions"),
    "automation lineage and retention": ("automation_lineage", "postgres-automation_lineage"),
    "project file and effective configuration": ("project_show",),
    "project plan and apply": ("project_apply", "postgres-project_apply"),
    "project prune, adoption and drift": ("project_prune", "postgres-project_prune"),
    "runs need an applied project": ("run_applied", "postgres-run_applied"),
    "schedules as project resources": ("project_schedules", "postgres-project_schedules"),
    "backfill campaigns": (
        "engine_backfill", "postgres-engine_backfill",
        "engine_backfill_hold", "postgres-engine_backfill_hold",
        "engine_backfill_policy", "postgres-engine_backfill_policy",
    ),
    "sensors": ("engine_sensor", "postgres-engine_sensor"),
    "recovery evaluators": (
        "engine_recovery_evaluator", "postgres-engine_recovery_evaluator",
    ),
    "missed schedule ticks": ("engine_schedules", "postgres-engine_schedules"),
    "run retention": ("run_retention", "postgres-run_retention"),
    "value retention and orphan sweep": ("value_expiry", "postgres-value_expiry"),
    "local cleanup": ("local_cleanup", "postgres-local_cleanup"),
    "owner and runtime logins": ("postgres-deployment_roles",),
    "generation settings": ("generation_settings", "postgres-generation_settings"),
}

# Wheel-installed native consumers: cargo tests that drive one lane's
# installed flow, flow-local or Python.
CONSUMERS = {
    # The mapped sensor stages the lane's installed Python and SDK.
    "wheel-installed-mapped-sensor": RELEASE_LANES,
    # These drive only the installed CLI and engine, whose native binary is
    # shared; every oldest-lane journey already runs the lane's console entry point.
    "wheel_installed_schedule_timer_restart": LATEST_ONLY,
    "wheel_installed_timer_launches_original_daily_root_once": LATEST_ONLY,
    "wheel_installed_missed_tick_policy_across_fall_fold": LATEST_ONLY,
    "wheel_installed_timer_accepts_one_exact_empty_poll": LATEST_ONLY,
    "wheel_installed_sealed_json_capture_feeds_exact_inbox": LATEST_ONLY,
    "wheel_installed_scheduled_sealed_json_capture_feeds_exact_inbox": LATEST_ONLY,
    "wheel_installed_history_resumes_after_link_loss": LATEST_ONLY,
    "wheel_installed_stock_pack_resumes_after_link_loss": LATEST_ONLY,
}

# Local H/I/J chains, by the label of their first step. The install step
# always runs. "native" chains run on the older lanes only in the full
# matrix; the "3.14" chains install the lane wheel into the 3.14 Playwright
# interpreter or read 3.14-only fixtures, so they never run on another lane.
HIJ_SDK = (
    # incremental_capture.py authors and runs captures with the lane's SDK.
    "attested-catalog", "inactive-attested-catalog",
    # These stage the lane's installed Python as the daily task interpreter.
    "ordered-daily-policy", "ordered-sensor-race",
)
HIJ_NATIVE = (
    "installed-archive-roots", "sealed-json-capture", "stopped-transitive-browser",
    "workspace-sqlite-browser", "observed-transform-browser", "ordered-sparse-associated",
    "two-ordered-consumers", "two-ordered-pass-sensors", "ordered-pass-correction",
    "ordered-fail-correction", "independent-destinations", "ordinary-capture-consumers",
    "independent-destinations-restored", "ordered-hold-audit", "ordered-detached", "capture-recency",
    "checked-ordered", "checked-ordered-archive", "postgres-history", "postgres-operator-fixture",
)
HIJ_LATEST = (
    "asset-edges", "postgres-pack-pages-browser", "postgres-ordered-browser",
    "postgres-ordered-browser-worked-case", "workspace-postgres-browser", "capture-ancestry-browser",
    "retained-ancestry-browser", "named-ancestry-browser", "named-ancestry-browser--linked",
    "named-ancestry-browser--inactive-linked", "named-ancestry-browser--postgres",
    "named-ancestry-browser--postgres--linked", "named-ancestry-browser--postgres--inactive-linked",
    "named-ancestry-browser--postgres--passive-copy",
)
SUPPLEMENTS = {
    # Unit modules run under the lane's installed Python and SDK.
    "observation": Decision(RELEASE_LANES, SUPPORTED, "SDK"),
    "deferral-lifecycle": Decision(RELEASE_LANES, SUPPORTED, "SDK"),
    "paired-exact-resume": Decision(LATEST_ONLY, LATEST_ONLY, "3.14"),
}


def _table(groups, gate, full):
    table = {}
    for family, names in groups.items():
        for name in names:
            if name in table:
                raise ValueError(f"{name} has more than one interpreter decision")
            table[name] = Decision(gate, full, family)
    return table


@dataclass(frozen=True)
class DeclaredLanes:
    """The ``GATE_LANES`` declaration of one installed journey file."""
    script: str
    family: str
    # "release": both release-gate lanes; "3.14": 3.14 only in the release gate.
    interpreters: str
    summary: str
    # (lane name, journey arguments), in declaration order.
    lanes: tuple[tuple[str, tuple[str, ...]], ...]
    tier: str


DECLARATION = "GATE_LANES"
DECLARED_INTERPRETERS = {"release": RELEASE_LANES, LATEST: LATEST_ONLY}
DECLARED_KEYS = {"family", "interpreters", "summary", "lanes", "tier"}


def declared_lanes(directory=INSTALLED):
    """Every ``GATE_LANES`` declaration of ``tests/installed/*.py``, by file name.

    A journey registers its own gate lanes with a module-level literal, read
    here without importing the journey::

        GATE_LANES = {
            "family": "partition domains as project resources",
            "interpreters": "3.14",  # or "release"
            "summary": "what the lanes prove natively ...",
            "lanes": {"project_partitions": (), "postgres-project_partitions": ("--postgres",)},
        }

    ``tier`` (default ``blocking``) is optional. A family may be one of the
    tables above or a new one, and several files may share one family.
    """
    found = []
    for path in sorted(directory.glob("*.py")):
        text = path.read_text(encoding="utf-8")
        if not re.search(rf"^{DECLARATION}\s*=", text, re.M):
            continue
        value = next(
            (node.value for node in ast.parse(text, str(path)).body
             if isinstance(node, ast.Assign)
             and [getattr(target, "id", None) for target in node.targets] == [DECLARATION]),
            None,
        )
        if value is None:
            raise ValueError(f"{path.name}: {DECLARATION} must be one module-level assignment")
        declaration = ast.literal_eval(value)
        if not isinstance(declaration, dict) or not {"family", "interpreters", "summary", "lanes"} \
                <= declaration.keys() <= DECLARED_KEYS:
            raise ValueError(f"{path.name}: {DECLARATION} needs exactly the keys "
                             f"{sorted(DECLARED_KEYS)} (tier optional)")
        if declaration["interpreters"] not in DECLARED_INTERPRETERS:
            raise ValueError(f"{path.name}: {DECLARATION} interpreters must be one of "
                             f"{sorted(DECLARED_INTERPRETERS)}")
        lanes = declaration["lanes"]
        if not lanes or not isinstance(lanes, dict) or not all(
                isinstance(name, str) and isinstance(args, (tuple, list))
                and all(isinstance(arg, str) for arg in args) for name, args in lanes.items()):
            raise ValueError(f"{path.name}: {DECLARATION} lanes maps each lane name to its arguments")
        if not (declaration["family"].strip() and declaration["summary"].strip()):
            raise ValueError(f"{path.name}: {DECLARATION} needs a family and a summary")
        found.append(DeclaredLanes(
            path.stem, declaration["family"], declaration["interpreters"], declaration["summary"],
            tuple((name, tuple(args)) for name, args in lanes.items()),
            declaration.get("tier", "blocking"),
        ))
    return tuple(found)


DECLARED = declared_lanes()


def _declared(groups, interpreters):
    """``groups`` with the declared lanes of ``interpreters`` joined to their family."""
    merged = {family: tuple(names) for family, names in groups.items()}
    for declaration in DECLARED:
        if declaration.interpreters == interpreters:
            names = tuple(name for name, _ in declaration.lanes)
            merged[declaration.family] = merged.get(declaration.family, ()) + names
    return merged


def _journeys():
    for declaration in DECLARED:
        other = LATEST_JOURNEYS if declaration.interpreters == "release" else SDK_JOURNEYS
        if declaration.family in other:
            raise ValueError(f"{declaration.script}.py declares family {declaration.family!r} "
                             "with the other interpreter decision")
    sdk = _table(_declared(SDK_JOURNEYS, "release"), RELEASE_LANES, SUPPORTED)
    latest = _table(_declared(LATEST_JOURNEYS, LATEST), LATEST_ONLY, SUPPORTED)
    shared = sdk.keys() & latest.keys()
    if shared:
        raise ValueError(f"journeys with two interpreter decisions: {sorted(shared)}")
    return sdk | latest


JOURNEYS = _journeys()
CONSUMER_DECISIONS = {name: Decision(lanes, SUPPORTED, "SDK" if lanes == RELEASE_LANES else "native")
                      for name, lanes in CONSUMERS.items()}
HIJ = (_table({"SDK": HIJ_SDK}, RELEASE_LANES, SUPPORTED)
       | _table({"native": HIJ_NATIVE}, LATEST_ONLY, SUPPORTED)
       | _table({"3.14": HIJ_LATEST}, LATEST_ONLY, LATEST_ONLY))


def run_lanes(full):
    """The lanes a run uses: every supported minor in the full matrix, else the release lanes."""
    return SUPPORTED if full else RELEASE_LANES


def runs_on(table, name, minor, full):
    """Whether a check runs on lane ``minor``. An undecided check runs on every lane of the run."""
    decision = table.get(name)
    if decision is None:
        return True
    return minor in (decision.full if full else decision.gate)
