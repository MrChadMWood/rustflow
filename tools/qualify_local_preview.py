#!/usr/bin/env python3
"""Qualify a clean exact cut of the installed local preview on Linux."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, replace
from email.parser import BytesParser
from pathlib import Path

if __package__:
    from . import build_local_preview, native_postgres_cases, qualify_interpreters
else:
    import build_local_preview
    import native_postgres_cases
    import qualify_interpreters

ROOT = Path(__file__).resolve().parents[1]
# Wheel platforms built beside the host's and checked statically, not run.
CROSS_PLATFORMS = tuple(arch for arch in build_local_preview.PLATFORMS if arch != build_local_preview.HOST_ARCH)
INSTALLED = ROOT / "tests/installed"
SHARED_FIXTURE = ROOT / "tests/postgres_shared_deployment_fixture.sh"
# The independent-host lab and its database host (tests/installed/isolated_hosts.py).
HOST_LAB = "ordinary_postgres_independent_hosts.py"
HOST_LAB_DB = "10.77.0.10"
sys.path.insert(0, str(INSTALLED))
try:
    from preview_matrix import POSTGRES_IMAGE, POSTGRES_MAJOR, PYTHON_LANES, check_postgres_version
finally:
    sys.path.pop(0)
MINIO_IMAGE = "minio/minio:RELEASE.2024-08-17T01-24-54Z"
# Opt-in only (--reduced-priority): a penalized gate loses timing races to
# ordinary desktop and worker load.
REDUCED = ("nice", "-n", "12", "ionice", "-c", "3")
# Cheap source checks that end the run in minutes before any long phase starts.
LINT = frozenset(("format", "clippy", "clippy-aarch64", "store-postgres-clippy"))
DEFAULT_TEST_THREADS = 4
MAPPED_ROLES = (
    "unshare", "--user", "--map-root-user", "--map-auto", "--mount",
    "--propagation", "private", "--pid", "--fork", "--kill-child", "--net", "--",
)
OBSERVATION_MODULES = (
    "tools.tests.test_standard_observation_journey",
    "tools.tests.test_indexed_observation_producer",
)
ENGINE_STORE = Path("tools/tests/installed_engine_store.py")
PAIRED_RESUME = Path("tools/ordinary_scalar_measurement.py")


def stock_sqlite_format(root=ROOT):
    # The paired resume journey asserts the installed store's user_version.
    # Its plain JSON plan runs on the execution engine, whose format marker
    # is derived from the source so a format change cannot leave the gate stale.
    text = (root / "crates/flow-store-api/src/schema.rs").read_text()
    match = re.search(r"^pub const FORMAT: i64 = (\d+);$", text, re.M)
    if match is None:
        raise SystemExit("cannot read the engine FORMAT from flow-store-api")
    return match.group(1)


PAIRED_RESUME_ARGS = (
    "--sqlite-format", stock_sqlite_format(), "--json-objects", "--json-width", "4", "--smoke",
    "--exact-resume",
)


GATE_ERRORS = (
    AssertionError, OSError, ValueError, KeyError, subprocess.SubprocessError, zipfile.BadZipFile,
)

# Every check declares a tier. The release gate runs the blocking tier only:
# behaviour proofs that are cheap enough to block a merge or release. The
# scale tier holds performance, endurance and size runs whose behaviour is
# already proven by a cheaper blocking check; it runs asynchronously
# (``--tier scale``) and never blocks a release. ``--tier nightly`` runs both.
BLOCKING, SCALE = "blocking", "scale"
TIERS = {BLOCKING: frozenset((BLOCKING,)), SCALE: frozenset((SCALE,)),
         "nightly": frozenset((BLOCKING, SCALE))}


@dataclass(frozen=True)
class Check:
    name: str
    args: tuple[str, ...]
    tier: str = BLOCKING
    databases: tuple[tuple[str, str], ...] = ()
    allow_empty_harnesses: bool = False
    # Native PostgreSQL fixture steps; see tools/native_postgres_cases.py.
    restore_from: str = ""
    restart: bool = False
    loopback: str = ""
    loopback_databases: tuple[str, ...] = ()
    scratch: str = ""
    extra_databases: tuple[str, ...] = ()
    socket_dirs: tuple[str, ...] = ()
    dsns: tuple[tuple[str, str], ...] = ()
    fresh_server: bool = False
    # The interpreter lanes that run an installed check in the release gate
    # (tools/qualify_interpreters.py); empty for a native check or one not
    # yet decided, which runs on every lane.
    interpreters: tuple[str, ...] = field(default=(), compare=False)


def decided(spec, table):
    """``spec`` with its reviewed release-gate interpreter lanes, if it has a decision."""
    decision = table.get(spec.name)
    return replace(spec, interpreters=decision.gate) if decision else spec


def words(command):
    # Inventory entries are fixed whitespace-separated argv, never shell input.
    return tuple(command.split())


def cargo_test(
    name, args, *, databases=(), completion_fixture=False, allow_empty_harnesses=False,
    tier=BLOCKING, **steps
):
    if completion_fixture:
        # The relay uses a fresh default database on its own loopback server.
        steps["loopback"] = "COMPLETION_ADDR"
    return Check(
        name,
        ("cargo", "test", "--offline", "--locked", *words(args)),
        databases=databases,
        allow_empty_harnesses=allow_empty_harnesses,
        tier=tier,
        **steps,
    )


# The daily, weekly, monthly and hourly catch-up cases run in each lane
# through the ordinary_daily_schedule journey, which requires each of them
# by name; only the timer cases it does not select run here.
CONSUMERS = qualify_interpreters.CONSUMER_DECISIONS
INSTALLED_TIMER = tuple(
    decided(cargo_test(case.rsplit("::", 1)[-1],
               f"-p flow-cli --test schedule_operator {case} -- --ignored --exact"), CONSUMERS)
    for case in (
        "wheel_installed_schedule_timer_restart",
        "wheel_installed_timer_launches_original_daily_root_once",
        "ordinary_catchup::wheel_installed_missed_tick_policy_across_fall_fold",
        "installed_empty_capture::wheel_installed_timer_accepts_one_exact_empty_poll",
    )
)
# R32-H: a native exporter or stock pack is killed at each link boundary;
# the wheel-installed history commands resume without loss or duplicate rows.
INSTALLED_HISTORY = tuple(
    decided(cargo_test(case, f"-p flow-store --lib {case} -- --ignored --test-threads=1"), CONSUMERS)
    for case in (
        "wheel_installed_history_resumes_after_link_loss",
        "wheel_installed_stock_pack_resumes_after_link_loss",
    )
)
REHEARSAL_NATIVE = (
    Check("changed-crate-clippy", words(
        "cargo clippy -p flow-cli -p flow-store-postgres --all-targets --offline --locked -- -D warnings"
    )),
    cargo_test(
        "managed-catalog-generations",
        "-p flow-cli --bin rflow commands::catalog::managed::private_managed_catalog_formats_and_preserves_exact_same_run_generations -- --exact",
    ),
    cargo_test(
        "native-sealed-json-inbox",
        "-p flow-cli --test local_capture_inbox sealed_json:: -- --skip wheel_installed",
    ),
)


def pg_test(name, selection, *, databases, test_args="", completion_fixture=False):
    return cargo_test(
        name,
        f"-p flow-store-postgres --test {selection} -- --ignored {test_args}",
        databases=databases,
        completion_fixture=completion_fixture,
    )


def native_case(case):
    # One fresh-database case per invocation.
    harness = case.harness or f"--test {case.target}"
    features = f"--features {case.features} " if case.features else ""
    return cargo_test(
        case.test.rsplit("::", 1)[-1],
        f"-p {case.package} {features}{harness} {case.test} -- --ignored --exact",
        tier=case.tier,
        databases=case.databases,
        socket_dirs=case.socket_dirs,
        dsns=case.dsns,
        fresh_server=case.fresh_server,
        restore_from=case.restore_from,
        restart=case.restart,
        loopback=case.loopback,
        loopback_databases=case.loopback_databases,
        scratch=case.scratch,
        extra_databases=case.extra_databases,
    )


POSTGRES_PHASES = {
    # phase: (persistent data directory, MinIO fixture)
    "native-postgres": (False, False),
    "native-postgres-restart": (True, False),
    "native-minio": (False, True),
}


def preview_databases():
    return (
        ("PREVIEW_MATERIALIZATION", "materialization"),
        ("PREVIEW_MATERIALIZATION_LOST", "materialization_lost"),
        ("PREVIEW_MATERIALIZATION_BATCH", "materialization_batch"),
        ("PREVIEW_MATERIALIZATION_DAG", "materialization_dag"),
        ("PREVIEW_MATERIALIZATION_PARTIAL", "materialization_partial"),
        ("PREVIEW_MATERIALIZATION_STAGING_RETRY", "materialization_staging_retry"),
        ("PREVIEW_GATED_MATERIALIZATION", "gated_materialization"),
        *(
            (f"PREVIEW_{family}{suffix}", f"{family.lower()}{suffix.lower()}")
            for family in ("COMPLETED_EMPTY", "MIXED")
            for suffix in ("", "_LOST", "_FAILED")
        ),
    )


NATIVE = (
    (
        "native",
        (
            Check("format", words("cargo fmt --all -- --check")),
            Check(
                "clippy",
                words(
                    "cargo clippy --workspace --all-targets --offline --locked -- -D warnings"
                ),
            ),
            # The cross-built wheel platform: the same lints for its cfgs.
            # cargo-zigbuild supplies the C cross compiler for build scripts.
            Check(
                "clippy-aarch64",
                words(
                    "cargo-zigbuild clippy --workspace --all-targets --offline --locked "
                    f"--target {build_local_preview.zig_target('aarch64')} -- -D warnings"
                ),
            ),
            # Workspace clippy unifies the test-seam features of dev
            # dependencies, so check the store's own targets without them.
            Check(
                "store-postgres-clippy",
                words(
                    "cargo clippy -p flow-store-postgres --all-targets --offline --locked -- -D warnings"
                ),
            ),
            # native_task::preview_materialization::tests run in the
            # workspace regression (the same flow-store library tests).
        ),
    ),
    (
        "native-postgres",
        (
            pg_test(
                "ordinary-object-postgres",
                "ordinary_object_postgres",
                databases=(
                    ("OBJECT_PLAN", "object_plan"),
                    ("OBJECT_CUTOFF", "object_cutoff"),
                    ("COMBINED_FORMAT", "combined_format"),
                    ("LOCAL_CODECS", "local_codecs"),
                ),
                completion_fixture=True,
            ),
            pg_test(
                "native-local-artifact-bundle",
                "native_local_artifact_bundle_postgres",
                databases=(("LOCAL_ARTIFACT_BUNDLE", "bundle"),),
            ),
            pg_test(
                "preview-artifact-graph",
                "local_preview_artifact_graph_postgres",
                databases=(
                    ("ARTIFACT_GRAPH_SOURCE", "artifact_source"),
                    ("ARTIFACT_GRAPH_TARGET", "artifact_target"),
                ),
            ),
            pg_test(
                "preview-materialization-postgres",
                "preview_materialization_postgres",
                databases=preview_databases(),
                test_args="--test-threads=1",
            ),
            pg_test(
                "preview-rerun-target",
                "local_preview_rerun_target_postgres",
                databases=(("RERUN_TARGET", "linked_integrity"),),
            ),
            pg_test(
                "preview-activation",
                "local_preview_postgres local_preview_activation_preserves_retry_receipt_and_hold",
                databases=(("PREVIEW_RESTORE", "preview_recovery"),),
            ),
            pg_test(
                "preview-retry-reopen-replay-restore",
                "local_preview_postgres ordinary_retry_exact_restart_fences_and_restore",
                databases=(("PREVIEW_RETRY", "preview_retry"),),
            ),
            pg_test(
                "preview-cooperative-deferral",
                "local_preview_postgres cooperative_deferral_closed_cut_and_competing_continuations",
                databases=(("COOPERATIVE_DEFERRAL", "preview_deferral"),),
                test_args="--exact",
            ),
            cargo_test(
                "preview-retained-loss-policy",
                "-p flow-store-postgres --test local_preview_postgres retained_loss_policy_fences_expiry_and_exact_resume -- --ignored --exact",
                databases=(("LOSS_POLICY", "preview_loss_policy"),),
            ),
            pg_test(
                "preview-retained-inspection",
                "local_preview_postgres local_preview_exact_reopen_and_retained_evidence",
                databases=(("PREVIEW", "preview_inspection"),),
                test_args="--exact",
            ),
            pg_test(
                "preview-atomic-plan-rollback",
                "local_preview_postgres atomic_plan::rollback_late_insert",
                databases=(("PREVIEW_PLAN_ROLLBACK", "preview_plan_rollback"),),
                test_args="--exact",
            ),
            pg_test(
                "named-local-and-versioned-acceptance",
                "native_named_acceptance_postgres",
                databases=(),
                test_args="--test-threads=1",
            ),
            *map(native_case, native_postgres_cases.SOCKET),
            *map(native_case, native_postgres_cases.LIBRARY),
        ),
    ),
    ("native-postgres-restart", tuple(map(native_case, native_postgres_cases.RESTART))),
    ("native-minio", tuple(map(native_case, native_postgres_cases.MINIO))),
    (
        "focused-native",
        (
            cargo_test("result-bundle", "-p flow-model --test result_bundle"),
            cargo_test(
                "required-checks",
                "-p flow-store --lib required_checked_materializations_publish_atomically_and_replay",
            ),
            cargo_test(
                "materialization-scope",
                "-p flow-store --lib native_task::materialization::tests::scope",
            ),
            cargo_test(
                "worker-checkpoint",
                "-p flow-store --lib native_task::worker_checkpoint::tests",
            ),
            cargo_test(
                "native-worker-sqlite",
                "-p flow-runtime --test native_worker_sqlite",
            ),
            cargo_test(
                "replacement-worker",
                "-p flow-runtime --test replacement_worker",
            ),
            cargo_test(
                "artifact-verification",
                "-p flow-store --test artifact_verification",
            ),
            cargo_test(
                "sealed-s3-observation",
                "-p flow-runtime --test sealed_s3_observation",
            ),
            cargo_test("child", "-p flow-cli --bin flow-local child::tests"),
            cargo_test("ordinary-object-model", "-p flow-model --lib ordinary_object::tests"),
            cargo_test("ordinary-object-store", "-p flow-store --lib native_task::ordinary_object::tests"),
            cargo_test("ordinary-wire", "-p flow-cli --bin flow-local wire::tests"),
            cargo_test("ordinary-object-staging", "-p flow-cli --bin flow-local object_io::tests"),
            cargo_test(
                "local-preview-environment",
                "-p flow-store --lib native_task::local_preview::environment::tests",
            ),
            cargo_test(
                "environment-arguments",
                "-p flow-cli --bin flow-local environment_arguments",
            ),
            cargo_test("all-done", "-p flow-cli --bin flow-local all_done"),
            cargo_test(
                "retry-and-submission",
                "-p flow-model --test ordinary_retry --test preview_submission",
            ),
            cargo_test(
                "preview-retry",
                "-p flow-store --lib native_task::preview_retry::tests",
            ),
            cargo_test(
                "ordinary-deferral-native",
                "-p flow-store --features store-clock-fixture --test ordinary_deferral --test ordinary_deferral_boundary",
            ),
            cargo_test(
                "absolute-deadline",
                "-p flow-cli --bin flow-local absolute_deadline",
            ),
        ),
    ),
)
WORKSPACE = cargo_test(
    "workspace-regression",
    "--workspace --all-targets --no-fail-fast",
    allow_empty_harnesses=True,
)
# Workspace harnesses split by test name across --native-jobs processes.
# Their tests keep per-test state thread-local, as libtest's own threads
# already require; a harness with process-wide test state is never split.
WORKSPACE_SHARDS = frozenset(("flow-store: unittests src/lib.rs",))


def journey(script, *args, name=None, tier=BLOCKING):
    return Check(name or script, (f"{script}.py", *args), tier=tier)


def postgres(script):
    return journey(script, "--postgres", name=f"postgres-{script}")


# Reading groups only. Each journey owns its temp root, HOME, venv, store,
# PostgreSQL cluster (unique container name, socket-only, --network=none) and
# MinIO (ephemeral loopback port), so a lane runs them in any order across its
# --installed-jobs workers; see docs/development/build-and-test.md.
_JOURNEY_GROUPS = (
    (
        "first-coverage",
        (
            journey("ordinary_deadline"),
            # The opt-in web UI: rflow alone writes catalog data only; the
            # extras resolve offline from exactly the cut's two wheels and a
            # mismatched rflow-ui is refused. Their sizes are reported only.
            journey("ui_distribution", "--core-only", name="ui_core_only"),
            journey("ui_distribution", "--metadata", name="ui_metadata"),
            journey("ui_distribution", "--sizes", name="ui_sizes", tier=SCALE),
            journey("ordinary_yaml"),
            postgres("ordinary_yaml"),
            journey("ordinary_retry", "--extended", name="ordinary_retry_budget"),
            # A checkpoint_v1 root on the execution engine: wait, defer again,
            # stop and resume, re-entry, hold, restore and YAML.
            journey("engine_deferral"),
            postgres("engine_deferral"),
            # A task's loss policy on the execution engine: hold, retry_safe
            # replacement after a SIGKILLed engine, retry beside it, a
            # 64-task plan and YAML.
            journey("engine_loss_policy"),
            postgres("engine_loss_policy"),
            journey("ordinary_daily_schedule"),
            journey("ordinary_typed_config_cli"),
            journey("ordinary_typed_config_sdk"),
            journey("ordinary_definition_handoff"),
            journey("daily_backfill_campaign", "--restore"),
            # 704 days reach every fault day and the day-512 capture.
            journey("daily_backfill_large_resume"),
            journey("daily_backfill_large_resume", "--days", "4096",
                    name="daily_backfill_large_resume_4096", tier=SCALE),
            journey("daily_backfill_campaign", "--stage-restart", name="daily_backfill_stage_restart"),
            # Held once scopes on the execution engine: a SIGKILL inside two
            # once bodies, no bypass, and every operator resolution.
            journey("engine_once"),
            postgres("engine_once"),
            journey("daily_backfill_campaign", "--held-bypass", name="daily_backfill_held_bypass"),
            journey("worked_case_sqlite"),
            journey("ordinary_capture_declaration"),
            journey("ordinary_landing_schema"),
            journey("ordinary_capture_link"),
            journey("ordinary_sensor_atomic"),
            journey("ordinary_sensor_atomic", "--cursor-reset", name="ordinary-sensor-cursor-reset"),
            journey("ordinary_sensor_atomic", "--multiple-targets", name="ordinary-sensor-multiple-targets"),
            journey("ordinary_sensor_atomic", "--dispatch", name="ordinary-sensor-dispatch"),
            journey("ordinary_sensor_atomic", "--rounds", name="ordinary-sensor-rounds"),
            journey("ordinary_sensor_atomic", "--exact-cut", name="ordinary-sensor-exact-cut"),
            journey("control_all_done", name="ordinary_tolerant_join"),
            postgres("control_all_done"),
            journey("ordinary_object_schedule"),
            postgres("ordinary_object_schedule"),
            journey("ordinary_hooks"),
            postgres("ordinary_hooks"),
            journey("ordinary_resources"),
            postgres("ordinary_resources"),
            journey("ordinary_provisional_yields"),
            postgres("ordinary_provisional_yields"),
            journey("ordinary_environment"),
            journey("engine_values"),
            postgres("engine_values"),
            # S07: a retry keeps its object and codec after a newer run moves both.
            journey("engine_values", "--retry-pins", name="engine_values_retry_pins"),
            journey("engine_values", "--retry-pins", "--postgres", name="postgres-engine_values_retry_pins"),
            journey("ordinary_objects"),
            journey("ordinary_linked_json", "--yaml", name="yaml-sqlite-linked-json"),
            journey("ordinary_renewal"),
            *(
                item
                for script in (
                    "ordinary_materialization_artifact_restore",
                    "ordinary_mixed_materialization",
                    "ordinary_completed_empty",
                    "ordinary_subset_materialization",
                )
                for item in (journey(script), postgres(script))
            ),
        ),
    ),
    (
        "sqlite",
        tuple(
            map(
                journey,
                (
                    "ordinary_materialization",
                    "incremental_capture",
                    "manual_orders_capture_recovery",
                    "protected_once_inbox",
                    "grouped_inbox_delivery",
                    "competing_target_writers",
                    "noop_merge_consumption",
                    "asset_yaml_fragments",
                    "asset_yaml_materialization",
                    "ordinary_keyed_children",
                    "ordinary_named_outputs",
                    "ordinary_named_custom",
                    "ordinary_named_fanout",
                    "ordinary_named_recovery",
                    "ordinary_named_slot_repair",
                    "ordinary_named_upstream",
                    "ordinary_materialization_dag",
                    "ordinary_gated_materialization",
                    "ordinary_multi_materialization",
                    "ordinary_asset_selection",
                    "ordinary_multi_repair",
                    "ordinary_recovery",
                    "ordinary_restore_activation",
                    "ordinary_artifact_recompute",
                    "ordinary_artifact_restore",
                    "ordinary_artifact",
                    "ordinary_yaml_json",
                    "ordinary_linked_json",
                    "ordinary_linked_resume",
                    "ordinary_repair",
                    "ordinary_rerun",
                    "local_preview",
                    "ordinary_hold",
                    "control_dag",
                    "structural_columns",
                    "ordinary_familiar_tasks",
                    "ordinary_failure_reexecution",
                    # The tutorials' documented commands on their examples/ files.
                    "tutorial_examples",
                    # Engine lineage and catalog exports of ordinary runs.
                    "engine_lineage_export",
                    # Catalog generations: content identity, window, pruning
                    # and the order of a stopped publication.
                    "catalog_export_job",
                    # The project file and effective configuration, offline.
                    "project_show",
                    # The guides' documented commands on their examples/ files.
                    "guide_examples",
                ),
            )
        ),
    ),
    (
        "regressions-and-postgres",
        (
            journey(
                "ordinary_artifact_input_materialization", "--faults", "--postgres"
            ),
            journey("ordinary_two_scalar_materialization"),
            postgres("ordinary_two_scalar_materialization"),
            journey("dependent_materialization"),
            postgres("dependent_materialization"),
            *map(
                journey,
                (
                    "ordinary_scalar_batch_materialization",
                    "ordinary_scalar_materialization",
                    "ordinary_retry",
                    "ordinary_cancel",
                    "ordinary_resume",
                ),
            ),
            *map(
                postgres,
                (
                    "ordinary_scalar_batch_materialization",
                    "ordinary_scalar_materialization",
                    "ordinary_gated_materialization",
                    "ordinary_materialization_dag",
                    "ordinary_multi_materialization",
                    "ordinary_materialization",
                    "ordinary_asset_selection",
                    "ordinary_multi_repair",
                    "ordinary_recovery",
                    "ordinary_restore_activation",
                    "ordinary_yaml_json",
                    "ordinary_familiar_tasks",
                    "ordinary_failure_reexecution",
                ),
            ),
            journey("ordinary_recovery", "--postgres", "--live-source",
                    name="postgres-recovery-live-source"),
            *map(
                journey,
                (
                    "ordinary_postgres_artifact",
                    "ordinary_postgres_capture",
                    "ordinary_postgres_ordered_inbox",
                    "grouped_postgres_inbox",
                    "ordinary_postgres_orders_merge",
                    "ordinary_postgres_json",
                    "ordinary_postgres_named_json",
                    "ordinary_postgres_named_recovery",
                    "ordinary_postgres_s3_objects",
                    "ordinary_postgres_linked_json_recovery",
                    "ordinary_postgres_deadline",
                    "ordinary_postgres_lifecycle",
                    "ordinary_postgres_rerun",
                    "postgres_preview",
                ),
            ),
            journey("ordinary_postgres_preprovision", "--pairs", "1"),
            journey("ordinary_postgres_independent_hosts", name="postgres-independent-hosts"),
            journey("automation_independent_hosts", name="postgres-automation-independent-hosts"),
            journey("backend_parity"),
            journey("backend_parity", "--concurrent-kill", name="postgres-concurrent-kill"),
            journey("many_runs"),
            postgres("many_runs"),
            # A scheduled job repeats one plain `rflow run`: it continues the
            # one unfinished run or starts the next.
            journey("ordinary_scheduled_reentry"),
            postgres("ordinary_scheduled_reentry"),
            # The plan limit itself: 100,000 tasks admitted, inspected and
            # cancelled, 100,001 refused, 600 tasks drained by four workers.
            journey("many_runs", "--limit-boundary", name="plan_limit_boundary"),
            # Endurance: 100,000 dispatches complete in one run. Each attempt
            # imports the 100,000-function module, so this takes 2.2 to 4.5
            # hours on the gate host; the scale tier runs it.
            journey("many_runs", "--tasks", "100000", name="plan_100k_tasks", tier=SCALE),
            journey("ordinary_fault_boundaries", "--cancel-race", name="fault-cancel-race"),
            journey("ordinary_fault_boundaries", "--cancel-race", "--postgres", name="postgres-fault-cancel-race"),
            journey("ordinary_fault_boundaries", "--run-cancel-race", name="fault-run-cancel-race"),
            journey("ordinary_fault_boundaries", "--run-cancel-race", "--postgres", name="postgres-fault-run-cancel-race"),
            journey("ordinary_fault_boundaries", "--paused-worker", name="fault-paused-worker"),
            journey("ordinary_fault_boundaries", "--paused-worker", "--postgres", name="postgres-fault-paused-worker"),
            journey("ordinary_fault_boundaries", "--backend-loss", "--postgres", name="postgres-fault-backend-loss"),
            journey(
                "ordinary_postgres_orders_merge", "--restart-held",
                name="postgres-ordered-hold-restart",
            ),
            journey(
                "ordinary_postgres_orders_merge", "--paused-held",
                name="postgres-ordered-hold-paused",
            ),
            journey(
                "ordinary_postgres_orders_merge", "--once-cases",
                name="postgres-once-only-repeat-refusal",
            ),
            journey(
                "ordinary_postgres_ordered_inbox", "--reconcile", name="postgres-ordered-inbox-reconcile",
            ),
            journey(
                "ordinary_postgres_ordered_inbox", "--mixed-schemas", name="postgres-ordered-inbox-mixed-schemas",
            ),
            journey("ordered_pending_postgres", "--case", "load-failure", name="postgres-ordered-load-failure"),
            journey("ordered_pending_postgres", "--case", "correction", name="postgres-ordered-correction"),
            journey("load_failure_pending"),
            journey("ordinary_postgres_remote_destination", name="postgres-remote-destination"),
            journey("ordinary_shared_join"),
            # Stock S3 OpenLineage route against a disposable versioned MinIO.
            journey("s3_observation", name="s3-observation-route"),
            postgres("ordinary_shared_join"),
            # Shared deployments: rflow deploy and rflow worker over verified TLS
            # to the disposable 16.4 of tests/postgres_shared_deployment_fixture.sh.
            journey("shared_deployment_workers"),
            journey("shared_deployment_eligibility"),
            journey("shared_deployment_isolated_nodes"),
            journey("shared_deployment_control"),
            journey("shared_deployment_modes"),
            # Engine maintenance on a SQLite and a socket-only PostgreSQL
            # profile: one claim per job under an epoch fence, and
            # `workers.reap` removing unused registrations.
            journey("maintenance_jobs"),
            postgres("maintenance_jobs"),
            # Worker roles and bounds, and `rflow run --target`: SQLite, and
            # the role guard and run --target on socket-only PostgreSQL.
            journey("worker_roles"),
            postgres("worker_roles"),
            # Concurrent runs of one flow and the opt-in active-run limit
            # (skip and wait) through `rflow run --target`, on SQLite and
            # across worker processes on socket-only PostgreSQL.
            journey("run_concurrency"),
            postgres("run_concurrency"),
            # Project plan and apply on a SQLite and a socket-only PostgreSQL
            # deployment: stale, edited and replayed plans, and registered
            # flows submitted by name.
            journey("project_apply"),
            postgres("project_apply"),
            # Prune, protect, adopt and drift on a SQLite and a socket-only
            # PostgreSQL deployment: retired flows finish their runs and
            # refuse new ones, and a hand-published policy is drifted.
            journey("project_prune"),
            postgres("project_prune"),
            # A run refuses a project its target has not applied
            # (PROJECT_NOT_APPLIED) and `rflow run --target --apply` applies
            # it first, on SQLite and socket-only PostgreSQL.
            journey("run_applied"),
            postgres("run_applied"),
            # Schedules as project resources (PC-11) on SQLite and
            # socket-only PostgreSQL: pinned calendars, create, update,
            # pause, retire, reactivate, protect, adopt, PROJECT_NOT_APPLIED
            # and `rflow schedules list` and `show`.
            journey("project_schedules"),
            postgres("project_schedules"),
            # Backfill campaigns (AU-07) on SQLite and socket-only
            # PostgreSQL: a pinned revision, a large range resumed after a
            # killed worker without member rows, pause, cancel, a sequential
            # failure repaired; and a held member no worker passes until it
            # is resolved.
            journey("engine_backfill"),
            postgres("engine_backfill"),
            journey("engine_backfill_hold"),
            postgres("engine_backfill_hold"),
            # Sensors (AU-05) on SQLite and socket-only PostgreSQL: an
            # @sensor applied from code, dry run, FLOW_IS_EVALUATOR, a body
            # killed before acceptance, a worker killed after acceptance and
            # before dispatch, two evaluator processes, reset and replay.
            journey("engine_sensor"),
            postgres("engine_sensor"),
            journey("engine_backfill_policy"),
            postgres("engine_backfill_policy"),
            # Recovery evaluators (AU-11) on SQLite and socket-only
            # PostgreSQL: one request per hold, resolve, decline, outside
            # allow, the first writer in both orders and a killed evaluator
            # taking one action.
            journey("engine_recovery_evaluator"),
            postgres("engine_recovery_evaluator"),
            # Missed schedule ticks (S16) on SQLite and socket-only
            # PostgreSQL: catch-up latest, all and none, start-deadline,
            # max-backlog paging, the civil gap and fold, and `rflow
            # schedules pause`, `resume`, `skip` and `show --next`.
            journey("engine_schedules"),
            postgres("engine_schedules"),
            # Schedule evaluation and dispatch across processes on SQLite
            # and socket-only PostgreSQL: one request and run per tick from
            # two workers, SIGKILLs at each point of a pass, roles, pause
            # and resume, refusals at the run limit, conflicts, retired
            # targets, deadlines, the calendar's end and backlog paging.
            journey("engine_schedule_dispatch"),
            postgres("engine_schedule_dispatch"),
            # Run retention applied by a project on SQLite and socket-only
            # PostgreSQL: keep-last, guards, interrupted removal, tombstones,
            # RUN_EXPIRED and the schema's guarded deletes.
            journey("run_retention"),
            postgres("run_retention"),
            # Value retention and the orphan sweep on SQLite and socket-only
            # PostgreSQL: expired heads, RERUN_INPUT_EXPIRED, artifact-restore,
            # a shared object, the grace and a completion told to store again.
            journey("value_expiry"),
            postgres("value_expiry"),
            # Local cleanup: a SQLite target deletes nothing on its own and
            # `rflow maintenance run` (and --dry-run) removes what the rules
            # allow; a PostgreSQL target's workers clean up by default.
            journey("local_cleanup"),
            postgres("local_cleanup"),
            # Owner and runtime logins on socket-only PostgreSQL: the group
            # roles deploy init and restore activate keep, deploy grants and
            # deploy check, named permission refusals, and run --target as a
            # runtime member.
            postgres("deployment_roles"),
            # Durable OpenLineage emission on SQLite and socket-only
            # PostgreSQL: the lineage.emit job's due and claim rule, and a
            # stopped emission replayed to identical segments.
            journey("lineage_emit_job"),
            postgres("lineage_emit_job"),
            journey("history_export_job"),
            postgres("history_export_job"),
            # History compaction racing a FIFO-held pinned reader and an
            # export recovery on SQLite and socket-only PostgreSQL: crash
            # points at both pack links and the commit, generation reads,
            # originals kept, retention and detached pack/batch reads.
            journey("history_compaction"),
            postgres("history_compaction"),
            # The same jobs to an s3:// destination on a disposable unversioned
            # MinIO: conditional placement, divergence, crash replay, write
            # scope and inspect from one object. Blocking: cheap behaviour
            # proofs, two small runs each, not a performance measure.
            journey("lineage_emit_job", "--s3", name="s3-lineage_emit_job"),
            journey("lineage_emit_job", "--postgres", "--s3", name="postgres-s3-lineage_emit_job"),
            journey("history_export_job", "--s3", name="s3-history_export_job"),
            journey("history_export_job", "--postgres", "--s3",
                    name="postgres-s3-history_export_job"),
            # Generation settings on SQLite and socket-only PostgreSQL:
            # class-only failure text in no database file or export, the
            # resource switch, and flow overrides that only reduce.
            journey("generation_settings"),
            postgres("generation_settings"),
            # Engine asset materializations and check verdicts on SQLite
            # and socket-only PostgreSQL: the recorded rows, the lineage
            # outputs and assertions, and the read model's history and status.
            journey("engine_assets"),
            postgres("engine_assets"),
            # Observed schemas on SQLite and socket-only PostgreSQL: one
            # stored schema per digest, the lineage schema facet and row
            # count, the read model's history, no cell value in any export.
            journey("engine_observed_schema"),
            postgres("engine_observed_schema"),
            # The run context (AU-03) on SQLite and socket-only PostgreSQL:
            # --param stored as run.context, shown by submit, inspect and
            # runs list, a changed one refused under the same run id, and
            # read in a task body with rflow.local.run_context(); then runs
            # list --newest/--state, deploy submit, inspect-materialization,
            # inspect (--run-id, --attempts), explain, catalog
            # openlineage-engine/export-engine, history export-engine,
            # lineage emit and cancel on the project target (--target), and
            # --target with another deployment flag, or --project alone,
            # refused as a usage error.
            journey("engine_run_context"),
            postgres("engine_run_context"),
            # Triggers (AU-06) on SQLite and socket-only PostgreSQL: run B
            # after A exactly once across a SIGKILL of the job running B,
            # none after a failed A, and pause/resume --catch-up none.
            journey("engine_conditions"),
            postgres("engine_conditions"),
            # What a schedule's runs carry and how its records go (AU-08) on
            # SQLite and socket-only PostgreSQL: run context, the nominalTime
            # and rflow_trigger lineage facets, the catalog's automation and
            # run trigger, the history manifest's context, retention.automation
            # after retention.runs, and RUN_EXPIRED for a spent tick.
            journey("automation_lineage"),
            postgres("automation_lineage"),
            journey(
                "ordinary_postgres_orders_merge", "--late-receipt-trigger",
                name="postgres-orders-merge-trigger-refusal",
            ),
            journey(
                "ordinary_postgres_orders_merge", "--scheduled",
                name="postgres-scheduled-orders-merge",
            ),
            journey(
                "ordinary_postgres_orders_merge", "--scheduled", "--once-cases",
                name="postgres-worked-case-orders-merge",
            ),
            journey(
                "ordinary_postgres_orders_merge", "--sensor-paged",
                name="postgres-paged-ordered-merge-sensor",
            ),
            journey(
                "ordinary_postgres_orders_merge", "--sensor-race",
                name="postgres-ordered-merge-sensor-race",
            ),
            journey("postgres_preview", "--renewal", name="postgres-scalar-renewal"),
            journey("ordinary_postgres_lifecycle", "--lifetime", name="postgres-renewable-lifetimes"),
            journey("ordinary_postgres_named_json", "--acceptance-ack", name="postgres-named-acceptance-ack"),
            postgres("ordinary_linked_json"),
            *map(
                postgres,
                (
                    "ordinary_hold",
                    "ordinary_retry",
                    "control_dag",
                    "structural_columns",
                    "ordinary_cancel",
                    "ordinary_resume",
                ),
            ),
        ),
    ),
    (
        # Journeys an acceptance command names that the gate did not run.
        # (ordinary_weekly_window --publication candidate runs inside the
        # local H/I/J web app check, web/app/tests/workspace_sqlite_test.py.)
        "acceptance-journeys",
        (
            journey("ordinary_asset_run"),
            postgres("ordinary_asset_run"),
            journey("ordinary_claim_race"),
            postgres("ordinary_claim_race"),
            journey("ordinary_durable_progress"),
            postgres("ordinary_durable_progress"),
            journey("ordinary_materialization_staging_retry"),
            postgres("ordinary_materialization_staging_retry"),
            journey("ordinary_postgres_approved_runs"),
            journey("historical_capture_window", "--append-inbox"),
            journey("ordinary_keyed_seal_loss"),
            journey("ordinary_renewal", "--runner-loss", name="ordinary_renewal_runner_loss"),
            journey("ordinary_recovery", "--live-source", name="recovery-live-source"),
            journey("ordinary_recovery", "--postgres", "--live-backup",
                    name="postgres-recovery-live-backup"),
            journey("ordinary_restore_activation", "--postgres", "--s3",
                    name="postgres-s3-restore-activation"),
            journey("ordinary_yaml_retry"),
            postgres("ordinary_yaml_retry"),
            journey("ordinary_upstream"),
            postgres("ordinary_upstream"),
            journey("linked_ancestry"),
            journey("ordinary_environment", "--lifecycle", name="ordinary_environment_lifecycle"),
            journey("ordinary_environment", "--lifecycle", "--postgres",
                    name="postgres-ordinary_environment_lifecycle"),
        ),
    ),
)


# Lanes a journey file declares itself (``GATE_LANES``; see
# qualify_interpreters.declared_lanes): adding such a journey needs no edit here.
_JOURNEY_GROUPS += (("declared", tuple(
    journey(declaration.script, *args, name=name, tier=declaration.tier)
    for declaration in qualify_interpreters.DECLARED for name, args in declaration.lanes
)),)

JOURNEYS = (("installed", tuple(
    decided(spec, qualify_interpreters.JOURNEYS) for _, specs in _JOURNEY_GROUPS for spec in specs
)),)
_TWICE = sorted(name for name, count in Counter(spec.name for spec in JOURNEYS[0][1]).items()
                if count > 1)
if _TWICE:
    raise ValueError(f"installed journeys registered twice: {_TWICE}")

# Contributor checks that need no wheel. They run on their own track beside
# the native track. TOOLS_PYTHON is the interpreter of a contributor-tools
# environment the gate provisions offline from uv.lock (TOOLS_GROUPS);
# DOCS_OUTPUT is a private directory for the strict site build.
TOOLS_PYTHON = "{tools-python}"
DOCS_OUTPUT = "{docs-output}"
TOOLS_GROUPS = ("docs", "tests")
# The blocking developer modules: every test_*.py module of tools/tests and
# tests/fake_service except those tools-tests-excluded.tsv lists with a reason
# (prebuilt fixtures, historical inputs or optional packages the gate does not
# provide, or a recorded failure). Remove a module's line there once it passes.
TOOLS_TEST_EXCLUDED = Path(__file__).with_name("tools-tests-excluded.tsv")
TOOLS_TEST_DIRECTORIES = ("tools/tests", "tests/fake_service")


def tools_test_modules():
    excluded = dict(line.split("\t", 1) for line in TOOLS_TEST_EXCLUDED.read_text().splitlines()
                    if line and not line.startswith("#"))
    return tuple(sorted(path.name for folder in TOOLS_TEST_DIRECTORIES
                        for path in (ROOT / folder).glob("test_*.py")
                        if path.name not in excluded))


TOOLS_TEST_MODULES = tools_test_modules()
TOOLS_TESTS = "tools-tests"
SOURCE = (
    # The gate splits this check into --tools-jobs concurrent shards; see
    # tools_test_shards and Gate.source_track.
    Check(TOOLS_TESTS, (TOOLS_PYTHON, "-B", "tools/project.py", "test-tools",
                        *(arg for module in TOOLS_TEST_MODULES for arg in ("--module", module)))),
    Check("check-contracts", (TOOLS_PYTHON, "-B", "tools/project.py", "check-contracts")),
    Check("docs-check-generated", (TOOLS_PYTHON, "-B", "tools/public_docs.py", "check-generated")),
    Check("docs-check-terms", (TOOLS_PYTHON, "-B", "tools/public_docs.py", "check-terms")),
    Check("docs-check-literals", (TOOLS_PYTHON, "-B", "tools/public_docs.py", "check-literals")),
    # Zensical in strict mode plus the local link and anchor checks.
    Check("docs-site", (TOOLS_PYTHON, "-B", "tools/public_docs.py", "build", "--output", DOCS_OUTPUT)),
    Check("web-typecheck", words("npm --prefix web/app run typecheck")),
    Check("web-check-dist", words("npm --prefix web/app run check-dist")),
)
# Recorded serial journey and source-check durations (seconds) for
# longest-first scheduling. A check missing from the table is scheduled first.
JOURNEY_DURATIONS = Path(__file__).with_name("qualify_journey_durations.tsv")
MAX_INSTALLED_JOBS = 8
# Fixtures that are not PostgreSQL servers or their relays (those use short
# private socket directories) put Unix sockets under the scratch directory,
# and a socket path is at most 107 bytes. Every lane passes with scratch this
# long; a longer one is refused before any work instead of failing lanes.
MAX_TMP_DIR_BYTES = 40
# Developer-module shards. Measured on 16 pinned CPUs beside the native
# track: 8 shards finish in about 750-800 s; 12 finish sooner but trip the
# load-sensitive product deadlines of the candidate profiles more often.
DEFAULT_TOOLS_JOBS = 8
MAX_TOOLS_JOBS = 16
DEFAULT_HIJ_JOBS = 3
DEFAULT_NATIVE_JOBS = 4
_PRINT = threading.Lock()


def gate_cpus(count):
    """The first ``count`` CPUs this process may use. The gate runs on them.

    Pinning the gate process before it starts any thread confines every
    gate thread and child to about half the host by default, so the rest of
    the machine stays available to other work while timing-sensitive
    journeys keep a fixed share. Docker daemons' containers are not pinned.
    """
    allowed = sorted(os.sched_getaffinity(0))
    require(1 <= count <= len(allowed), f"--cpus must be 1 to {len(allowed)}")
    return allowed[:count]


def cpu_ranges(cpus):
    ranges, start = [], None
    for index, cpu in enumerate(cpus):
        if start is None:
            start = cpu
        if index + 1 == len(cpus) or cpus[index + 1] != cpu + 1:
            ranges.append(str(start) if start == cpu else f"{start}-{cpu}")
            start = None
    return ",".join(ranges)


def emit(line, stream=None):
    # One write per line: concurrent lanes and workers share the console log.
    stream = sys.stdout if stream is None else stream
    with _PRINT:
        stream.write(f"{line}\n")
        stream.flush()


@contextmanager
def timed(name, failed=None):
    """Time a step; it is FAILED if it raises or ``failed()`` reports a recorded failure."""
    start = time.monotonic()
    verdict = "FAILED"
    try:
        yield
        verdict = "FAILED" if failed is not None and failed() else "passed"
    finally:
        emit(f"{name} {verdict} elapsed_seconds={time.monotonic() - start:.3f}")


def tiers_of(args):
    """The tiers a gate, list or dry run selects; the release gate is blocking."""
    return TIERS[getattr(args, "tier", None) or BLOCKING]


RELEASE_MATRIX = (f"release (reviewed {qualify_interpreters.OLDEST} subset, "
                  f"all of {qualify_interpreters.LATEST})")


def full_matrix(args):
    """Whether every check runs on every lane it supports: nightly and publication runs."""
    return bool(getattr(args, "publication", False)) or getattr(args, "tier", None) == "nightly"


def python_lanes(args):
    """The (minor, argument) lanes of a run: every supported minor in the full matrix,
    otherwise the release gate's oldest and newest."""
    selected = qualify_interpreters.run_lanes(full_matrix(args))
    return tuple(lane for lane in PYTHON_LANES if lane[0] in selected)


def lane_journeys(minor, tiers, full):
    return [spec for _, cases in JOURNEYS for spec in cases if spec.tier in tiers
            and qualify_interpreters.runs_on(qualify_interpreters.JOURNEYS, spec.name, minor, full)]


def lane_consumers(minor, tiers, full):
    if BLOCKING not in tiers:
        return []
    return [spec for spec in (*INSTALLED_TIMER, *INSTALLED_HISTORY)
            if qualify_interpreters.runs_on(CONSUMERS, spec.name, minor, full)]


def python_lane_steps(minor, tiers, full, hij=True, supplements=True):
    """The rehearsal selectors of one interpreter lane: the step names the gate records.

    Journeys and native consumers, then (blocking tier only) the local H/I/J
    chains by the label of their first step and the supplements, as
    ``Gate.wheel_lane`` and ``Gate.lane_tail`` select them.
    """
    lane = f"python{minor}"
    steps = [*(f"{lane}/{spec.name}" for spec in lane_journeys(minor, tiers, full)),
             *(f"{lane}/{lane}-{spec.name}" for spec in lane_consumers(minor, tiers, full))]
    if BLOCKING in tiers:
        for enabled, part, table in ((hij, "local-hij", qualify_interpreters.HIJ),
                                     (supplements, "supplements", qualify_interpreters.SUPPLEMENTS)):
            if enabled:
                steps += [f"{lane}/{part}/{name}" for name in table
                          if qualify_interpreters.runs_on(table, name, minor, full)]
    return steps


def gate_lanes(tiers=TIERS[BLOCKING], full=False, hij=True, supplements=True):
    """Every lane a gate of ``tiers`` runs, as the rehearsal selector of each, in gate order.

    A selector is the step name the gate records for that lane (the
    developer modules are selected one module at a time; the gate shards
    them). ``--rehearse`` runs the gate itself restricted to the selected
    lanes, so a rehearsal runs each lane's own command, environment and
    interpreter. tools/tests/test_qualify_local_preview.py checks that the
    gate runs exactly these lanes and that each one runs alone.
    """
    lanes = []
    for phase, checks in NATIVE:
        lanes += [f"{phase}/{spec.name}" for spec in checks if spec.tier in tiers]
    if WORKSPACE.tier in tiers:
        lanes.append(f"workspace/{WORKSPACE.name}")
    for spec in SOURCE:
        if spec.tier not in tiers:
            continue
        if spec.name == TOOLS_TESTS:
            lanes += [f"source/{TOOLS_TESTS}/{module}" for module in TOOLS_TEST_MODULES]
        else:
            lanes.append(f"source/{spec.name}")
    lanes += [f"wheels/{arch}" for arch in CROSS_PLATFORMS]
    for minor in qualify_interpreters.run_lanes(full):
        lanes += python_lane_steps(minor, tiers, full, hij, supplements)
    return lanes


REHEARSE_ALL = "all"


def resolve_rehearsal(selection, lanes):
    """The gate lanes a ``--rehearse`` value names, or None if it names none.

    The value is ``all``, or a comma-separated list of lanes and lane groups
    (a prefix ending before a ``/``, such as ``python3.14/local-hij``,
    ``native-postgres`` or ``source``). A native PostgreSQL case brings the
    cases that seed its databases, as ``postgres_rehearsal`` selects them.
    """
    chosen = []
    for item in selection.split(","):
        matched = (lanes if item == REHEARSE_ALL else
                   [lane for lane in lanes if lane == item or lane.startswith(f"{item}/")])
        if not item or not matched:
            return None
        chosen += matched
    for lane in list(chosen):
        phase, _, case = lane.partition("/")
        needed = postgres_rehearsal(case) if phase in POSTGRES_PHASES else None
        if needed and needed[0] == phase:
            chosen += [f"{phase}/{spec.name}" for spec in needed[1]]
    known = set(chosen)
    return [lane for lane in lanes if lane in known]


def recorded_durations(path=JOURNEY_DURATIONS):
    durations = {}
    for line in path.read_text().splitlines()[1:]:
        name, seconds = line.split("\t")
        durations[name] = float(seconds)
    return durations


def tools_test_shards(modules, jobs, durations):
    """Split the developer modules into at most ``jobs`` shards of about equal recorded time.

    Each module's recorded seconds are the ``tools-tests/<module>`` rows of
    the duration table. Modules are placed longest first on the least-loaded
    shard; a module without a row costs as much as the longest recorded one,
    so it is placed early. Returns (recorded seconds, modules) per shard,
    each shard's modules in name order.
    """
    recorded = {module: durations[f"{TOOLS_TESTS}/{module}"] for module in modules
                if f"{TOOLS_TESTS}/{module}" in durations}
    unknown = max(recorded.values(), default=1.0)
    cost = {module: recorded.get(module, unknown) for module in modules}
    shards = [[] for _ in range(max(1, min(jobs, len(modules))))]
    loads = [0.0] * len(shards)
    for module in sorted(modules, key=lambda module: (-cost[module], module)):
        index = loads.index(min(loads))
        shards[index].append(module)
        loads[index] += cost[module]
    return [(load, tuple(sorted(shard))) for load, shard in zip(loads, shards)]


def tools_test_shard_check(index, modules, durations_file):
    """The ``test-tools`` invocation of one shard, writing its module times to ``durations_file``."""
    return Check(f"{TOOLS_TESTS}-{index}", (
        TOOLS_PYTHON, "-B", "tools/project.py", "test-tools", "--durations", str(durations_file),
        *(arg for module in modules for arg in ("--module", module)),
    ))


def modules_not_green(log):
    """The developer modules a failed ``test-tools`` log names as failing, erroring or skipping."""
    modules = set()
    for line in log.splitlines():
        match = (re.match(r"(?:FAIL|ERROR): \S+ \((test_\w+)\.", line)
                 or re.match(r"(?:FAIL|ERROR): (?:setUpClass|tearDownClass) \((test_\w+)\.", line)
                 or re.match(r"(?:FAIL|ERROR): (?:setUpModule|tearDownModule) \((test_\w+)\)", line)
                 or re.match(r"\S+ \((test_\w+)\.\S+\) \.\.\. skipped", line))
        if match:
            modules.add(f"{match.group(1)}.py")
    return sorted(modules)


def longest_first(specs, durations):
    """Order journeys for list scheduling: unknown durations first, then longest first."""
    return sorted(specs, key=lambda spec: -durations.get(spec.name, float("inf")))


class Outcomes:
    """Every failed and blocked step of one gate, shared by all of its threads."""

    def __init__(self):
        self.lock = threading.Lock()
        self.failed = []
        self.blocked = []

    def fail(self, name, error):
        if isinstance(error, subprocess.CalledProcessError):
            detail = f"child exited with status {error.returncode}"
        else:
            detail = f"{type(error).__name__}: {error}"
        with self.lock:
            self.failed.append((name, detail))
        emit(f"{name}: {detail}", sys.stderr)

    def block(self, name, cause):
        with self.lock:
            self.blocked.append((name, cause))
        emit(f"{name} BLOCKED by {cause}")

    def under(self, prefix):
        with self.lock:
            return [name for name, _ in (*self.failed, *self.blocked) if name.startswith(prefix)]

    def failed_names(self):
        with self.lock:
            return {name for name, _ in self.failed}

    def __bool__(self):
        with self.lock:
            return bool(self.failed or self.blocked)

    def summary(self):
        with self.lock:
            lines = [f"qualification summary: {len(self.failed)} failed, {len(self.blocked)} blocked"]
            lines += [f"  FAILED {name}: {detail}" for name, detail in self.failed]
            lines += [f"  BLOCKED {name} (needs {cause})" for name, cause in self.blocked]
        return "\n".join(lines)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def clean_cut(cut):
    def git(*args):
        return subprocess.check_output(
            ["git", *args], cwd=ROOT, text=True,
            env=dict(os.environ, GIT_OPTIONAL_LOCKS="0"),
        ).strip()

    require(
        git("rev-parse", "HEAD") == cut, "HEAD must be the requested full commit hash"
    )
    require(
        not git(
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ),
        "qualification requires a clean checkout including untracked files",
    )


def outside(path):
    path = path.resolve()
    require(
        path.is_absolute() and not path.is_relative_to(ROOT),
        f"path must be outside the checkout: {path}",
    )
    return path


class Gate:
    def __init__(self, args, out, env, parent=None):
        self.args = args
        self.out = out
        self.env = env
        self.docker = ("docker", "--host=unix:///var/run/docker.sock")
        # A lane's Gate differs only in its private scratch and Cargo target;
        # it shares the verdict, tail ordering and tail-native builds.
        self.outcomes = parent.outcomes if parent else Outcomes()
        self.native_done = parent.native_done if parent else threading.Event()
        self.tail_lock = parent.tail_lock if parent else threading.Lock()
        self.tail_builds = parent.tail_builds if parent else {}
        # One small pool runs the local H/I/J chains of both lanes.
        self.hij_pool = parent.hij_pool if parent else None
        self.hij_log_lock = parent.hij_log_lock if parent else threading.Lock()
        # H/I/J chains that run Cargo re-link target/debug/rflow*, which the
        # Cargo tests of another such chain execute: they run one at a time.
        self.hij_cargo_lock = parent.hij_cargo_lock if parent else threading.Lock()
        self.tiers = tiers_of(args)
        self.full_matrix = full_matrix(args)
        # A rehearsal runs the gate restricted to these lanes (see
        # gate_lanes); None runs every lane. ``retained`` is the wheel a
        # rehearsal installs instead of building one.
        self.only = parent.only if parent else None
        self.retained = parent.retained if parent else None

    def wanted(self, lane):
        """Whether this run includes ``lane``, a selector of gate_lanes."""
        return self.only is None or lane in self.only

    def attempt(self, name, function, *args, **kwargs):
        """Run one step; record a failure and continue instead of raising."""
        try:
            return True, function(*args, **kwargs)
        except GATE_ERRORS as error:
            self.outcomes.fail(name, error)
            return False, None

    def step(self, name, function, *args, **kwargs):
        def run():
            with timed(name):
                return function(*args, **kwargs)
        return self.attempt(name, run)

    def chain(self, prefix, links, cause=None):
        """Run dependent links in order. After a failure the rest are blocked, not run.

        A link is (label, function) or (label, function, False) when the
        function prints its own timing under the same name.
        """
        for label, function, *own_timing in links:
            name = f"{prefix}/{label}"
            if cause:
                self.outcomes.block(name, cause)
                continue
            ok, _ = (self.attempt if own_timing == [False] else self.step)(name, function)
            if not ok:
                cause = name
        return cause is None

    def command(
        self,
        argv,
        log,
        *,
        extra=None,
        reduced=True,
        capture=False,
        check=True,
        cwd=None,
    ):
        # Every gate command runs to its exit: no gate command has a budget.
        # A local H/I/J chain passes a callable: the log of the chain it runs in.
        log = log() if callable(log) else log
        with log.open("a") as output:
            penalized = reduced and getattr(self.args, "reduced_priority", False)
            return subprocess.run(
                (*REDUCED, *argv) if penalized else argv,
                cwd=ROOT if cwd is None else cwd,
                env=self.env | (extra or {}),
                stdout=subprocess.PIPE if capture else output,
                stderr=output,
                text=True,
                check=check,
            )

    def check(self, phase, spec, env=None):
        log = self.out / f"{spec.name}.log"
        is_cargo_test = spec.args[:2] == ("cargo", "test")
        with timed(f"{phase}/{spec.name} ({log})"):
            log.write_text("")
            if is_cargo_test:
                env = (env or {}) | {"CARGO_TERM_COLOR": "never"}
            if spec.args[0] == "cargo-zigbuild":
                zig = build_local_preview.zig_path(dict(os.environ))
                require(zig is not None, "cargo-zigbuild needs zig or python-zig on PATH")
                env = (env or {}) | {"CARGO_ZIGBUILD_ZIG_PATH": zig}
            self.command(spec.args, log, extra=env, reduced=spec.name != "format")
            if is_cargo_test:
                return cargo_test_reports(log.read_text(), spec)

    def native_postgres(self, phase, checks, *, persistent=False, minio=False, group=""):
        """Run one native PostgreSQL phase, continuing past independent failures.

        A case is blocked, not run, when a case it continues or restores from
        did not pass, or after a failed server restart. ``group`` names one
        of several workers that split a phase, each on its own server; its
        fixture steps are ``{phase}/{group}/...`` and its cases ``{phase}/{case}``.
        """
        fixture_phase = f"{phase}/{group}" if group else phase
        # Reuse the installed preview's socket-only server lifecycle, without
        # installing a wheel. The server runs as this Unix user behind a 0700
        # socket directory, as the owned control tests require.
        sys.path.insert(0, str(INSTALLED))
        try:
            from postgres_preview import DSN, Journey
        finally:
            sys.path.pop(0)

        with (
            tempfile.TemporaryDirectory(
                prefix="rf-repair-exact-", dir=self.args.tmp_dir
            ) as root,
            ExitStack() as stack,
        ):
            root = Path(root)
            fixture = Journey(root, shutil.which("docker"))

            def server():
                with timed(f"{fixture_phase}/server-ready"):
                    stack.enter_context(fixture.server(
                        self.args.pg_image, expected_major=self.args.pg_major,
                        persistent=persistent, owner_private=True,
                    ))
                # Preview completion refuses a server without durable commits.
                for setting in ("fsync", "full_page_writes", "synchronous_commit"):
                    require(fixture.sql("postgres", f"SHOW {setting}").strip() == "on",
                            f"PostgreSQL fixture must run with {setting}=on")
                restored = {spec.databases[0][1] for spec in checks if spec.restore_from}
                databases = list(dict.fromkeys(
                    db
                    for spec in checks
                    for db in (
                        *(db for _, db in (*spec.databases, *spec.dsns)), *spec.extra_databases
                    )
                    if db not in restored and db != "postgres" and not spec.fresh_server
                ))
                with timed(f"{fixture_phase}/database-setup"):
                    for start in range(0, len(databases), 16):
                        fixture.command("create databases", [
                            *fixture.docker, "exec", fixture.name, "psql", "-XAq", "-h", "/run/rustflow",
                            "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", *(
                                arg for db in databases[start:start + 16]
                                for arg in ("-c", f"CREATE DATABASE {db}")
                            ),
                        ])

            ok, _ = self.attempt(f"{fixture_phase}/fixture", server)
            lost = None if ok else f"{fixture_phase}/fixture"
            base = {"RUSTFLOW_TEST_POSTGRES_SOCKET": str(fixture.socket_file)}
            # The S3 tests each create the same bucket: every case gets a fresh
            # versioned MinIO, except that a restore reads its source's objects.
            store = stack.enter_context(ExitStack())
            unavailable = []

            def one(spec):
                if minio and not spec.restore_from:
                    store.close()
                    with timed(f"{phase}/{spec.name}/minio-ready"):
                        base["RUSTFLOW_TEST_MINIO"] = store.enter_context(
                            self.minio(root, label=f"minio-{spec.name}")
                        )
                if spec.restore_from:
                    with timed(f"{phase}/{spec.name}/inactive-restore-setup"):
                        self.restore(fixture, spec.restore_from, spec.databases[0][1])
                with ExitStack() as check_stack:
                    server = fixture
                    if spec.fresh_server:
                        # The test initializes the `postgres` database itself.
                        server = Journey(
                            Path(tempfile.mkdtemp(prefix="rf-fresh-", dir=root)),
                            shutil.which("docker"),
                        )
                        with timed(f"{phase}/{spec.name}/server-ready"):
                            check_stack.enter_context(server.server(
                                self.args.pg_image, expected_major=self.args.pg_major,
                                owner_private=True,
                            ))
                    env = base | {
                        # The PostgreSQL client DSN takes the socket's directory.
                        "RUSTFLOW_TEST_POSTGRES" + (key and f"_{key}"): server.flow_env(db)[DSN]
                        for key, db in spec.databases
                    } | {
                        name: server.flow_env(db)[DSN] for name, db in spec.dsns
                    } | dict.fromkeys(spec.socket_dirs, str(server.socket))
                    if spec.fresh_server:
                        env["RUSTFLOW_TEST_POSTGRES_SOCKET"] = str(server.socket_file)
                    if spec.loopback:
                        # A relay needs TCP. Never point it at the socket fixture
                        # or an inherited address.
                        env[f"RUSTFLOW_TEST_POSTGRES_{spec.loopback}"] = check_stack.enter_context(
                            self.completion_postgres(
                                root, databases=spec.loopback_databases,
                                label=f"loopback-{spec.name}",
                            )
                        )
                    if spec.scratch:
                        scratch = Path(tempfile.mkdtemp(prefix="scratch-", dir=root))
                        env[spec.scratch] = str(scratch)
                    self.check(phase, spec, env)

            for spec in checks:
                name = f"{phase}/{spec.name}"
                needs = [earlier for earlier in unavailable if shares_state(earlier, spec)]
                cause = lost or (needs and f"{phase}/{needs[0].name}")
                if not cause and spec.restart:
                    restarted, _ = self.step(f"{name}/server-restart", fixture.crash_and_reopen)
                    if not restarted:
                        lost = cause = f"{name}/server-restart"
                if cause:
                    self.outcomes.block(name, cause)
                    unavailable.append(spec)
                    continue
                passed, _ = self.attempt(name, one, spec)
                if not passed:
                    unavailable.append(spec)

    def restore(self, fixture, source, target):
        # Logical copy of a quiescent source: it must come up inactive.
        dump = f"/tmp/{source}.dump"  # Inside the private PG container.
        command = [*fixture.docker, "exec", fixture.name]
        server = ("-h", "/run/rustflow", "-U", "postgres")
        fixture.command(f"dump {source}", [
            *command, "pg_dump", *server, "--format=custom", f"--file={dump}", source,
        ])
        fixture.sql("postgres", f"ALTER DATABASE {source} ALLOW_CONNECTIONS false")
        fixture.sql("postgres", f"CREATE DATABASE {target}")
        fixture.command(f"restore {target}", [
            *command, "pg_restore", *server, "--single-transaction", "--exit-on-error",
            "--no-owner", "--no-privileges", f"--dbname={target}", dump,
        ])

    @contextmanager
    def container(self, root, label, log, *args):
        cidfile = root / label
        try:
            self.command(
                (
                    *self.docker,
                    "run",
                    "-d",
                    "--pull=never",
                    "--cidfile",
                    cidfile,
                    *args,
                ),
                log,
            )
            yield cidfile.read_text().strip()
        finally:
            if cidfile.is_file():
                self.command(
                    (*self.docker, "rm", "-fv", cidfile.read_text().strip()),
                    log,
                )

    @contextmanager
    def completion_postgres(self, root, *, databases=(), label="postgres-completion"):
        log = self.out / "native-postgres-completion-fixture.log"

        # Fixture commands run to exit: none of them has a time budget.
        def docker(*args, **options):
            return self.command((*self.docker, *args), log, **options)

        with self.container(
            root, label, log,
            "-e", "POSTGRES_PASSWORD=fixture-only", "-p", "127.0.0.1::5432",
            self.args.pg_image, "-c", "fsync=on", "-c", "synchronous_commit=on",
        ) as cid:
            # Wait for the TCP server, not for a number of tries: a stopped
            # container ends the exec with an error.
            if docker("exec", cid, "sh", "-ec",
                      "until pg_isready -h 127.0.0.1 -U postgres -q; do sleep .2; done",
                      check=False).returncode:
                docker("logs", cid, check=False)
                raise ValueError(f"Completion PostgreSQL fixture stopped before it was ready; see {log}")
            address = docker("port", cid, "5432/tcp", capture=True).stdout.strip()
            require(re.fullmatch(r"127\.0\.0\.1:[0-9]+", address), "completion fixture address is not loopback-only")
            version = docker(
                "exec", cid, "psql", "-XAt", "-U", "postgres", "-d", "postgres",
                "-c", "SHOW server_version_num", capture=True,
            ).stdout.strip()
            check_postgres_version(version, self.args.pg_major)
            for db in databases:
                docker("exec", cid, "createdb", "-h", "127.0.0.1", "-U", "postgres", db)
            yield address

    @contextmanager
    def minio(self, root, label="minio"):
        log = self.out / "native-minio-fixture.log"
        with self.container(
            root, label, log,
            "-p", "127.0.0.1::9000",
            "-e", "MINIO_ROOT_USER=fixture-user",
            "-e", "MINIO_ROOT_PASSWORD=fixture-password",
            MINIO_IMAGE, "server", "/data",
        ) as minio:
            address = self.command(
                (*self.docker, "port", minio, "9000/tcp"), log, capture=True,
            ).stdout.strip()
            require(
                re.fullmatch(r"127\.0\.0\.1:[0-9]+", address),
                "fixture port is not loopback-only",
            )
            endpoint = f"http://{address}"
            curl = ("curl", "-fsS", "--noproxy", "*", f"{endpoint}/minio/health/ready")
            # Wait for readiness while the container lives; each probe runs
            # to its exit and nothing bounds the number of probes.
            while self.command(curl, log, check=False).returncode:
                running = self.command(
                    (*self.docker, "inspect", "--format", "{{.State.Running}}", minio),
                    log, capture=True,
                ).stdout.strip()
                if running != "true":
                    raise ValueError(f"MinIO fixture stopped before it was ready; see {log}")
                time.sleep(0.2)
            yield endpoint

    def installed_check(self, interpreter, lane, wheel, wheel_digest, spec):
        script, *args = spec.args
        if script in ("ordinary_postgres_preprovision.py", "ordinary_keyed_seal_loss.py",
                      "standard_observation_journey.py"):
            # These journeys check the exact wheel digest (preprovision is
            # pinned to the measured stock 16.4 fixture).
            args.extend(("--wheel-sha256", wheel_digest))
            if script in ("ordinary_keyed_seal_loss.py", "standard_observation_journey.py"):
                # GDB attaches to the shipped stripped engine and loads its
                # symbols from the debug file next to the wheel by build ID.
                args.extend(("--native-debug", Path(wheel).parent / build_local_preview.NATIVE_DEBUG))
        elif script == HOST_LAB:
            pass
        elif "--postgres" in args or script.startswith(("ordinary_postgres_", "postgres_preview.", "backend_parity.")):
            args.extend(("--image", self.args.pg_image))
        # A shared deployment lane runs inside its own TLS PostgreSQL fixture;
        # the independent-host lab reaches it at its database host's address.
        if script == HOST_LAB:
            fixture = ("env", f"RUSTFLOW_SHARED_FIXTURE_SAN=IP:{HOST_LAB_DB}", SHARED_FIXTURE)
        elif script.startswith("shared_deployment_"):
            fixture = (SHARED_FIXTURE,)
        else:
            fixture = ()
        log = lane / f"{spec.name}.log"
        with timed(f"{lane.name}/{spec.name} ({log})"):
            self.command((*fixture, interpreter, "-E", "-s", "-B", INSTALLED / script, wheel, *args), log)

    def installed(self, interpreter, lane, wheel, wheel_digest):
        """Run every journey of a lane across --installed-jobs workers, longest first.

        A failed journey never stops the others; each is recorded.
        """
        durations = {}

        def run(spec):
            start = time.monotonic()
            ok, _ = self.attempt(
                f"{lane.name}/{spec.name}", self.installed_check,
                interpreter, lane, wheel, wheel_digest, spec,
            )
            durations[spec.name] = time.monotonic() - start
            return ok

        specs = [spec for spec in lane_journeys(lane.name.removeprefix("python"), self.tiers, self.full_matrix)
                 if self.wanted(f"{lane.name}/{spec.name}")]
        ordered = longest_first(specs, recorded_durations())
        # Workers take journeys in submission order: longest-first list scheduling.
        with ThreadPoolExecutor(max_workers=self.args.installed_jobs) as pool:
            results = list(pool.map(run, ordered))
        # Diagnostic measurements; refresh tools/qualify_journey_durations.tsv from them.
        (lane / "journey-durations.tsv").write_text("journey\telapsed_s\n" + "".join(
            f"{name}\t{seconds:.3f}\n"
            for name, seconds in sorted(durations.items(), key=lambda item: -item[1])
        ))
        return all(results)

    def installed_native_consumers(self, interpreter, lane, wheel):
        log = lane / "native-consumers-install.log"
        kinds = {
            **dict.fromkeys(INSTALLED_TIMER, "timer"), **dict.fromkeys(INSTALLED_HISTORY, "history"),
        }
        checks = [(spec, kinds[spec])
                  for spec in lane_consumers(lane.name.removeprefix("python"), self.tiers, self.full_matrix)
                  if self.wanted(f"{lane.name}/{lane.name}-{spec.name}")]
        if not checks:
            return
        with tempfile.TemporaryDirectory(prefix="rf-native-consumers-", dir=self.args.tmp_dir) as scratch:
            venv = Path(scratch) / "venv"

            def install():
                python = self.install_wheel(interpreter, venv, wheel, log)
                engine = Path(self.command(
                    (python, "-I", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"),
                    log, capture=True,
                ).stdout.strip()).resolve(strict=True)
                require(engine.is_relative_to(venv), "expected the wheel-installed flow-local")
                return python, engine

            ok, installed = self.attempt(f"{lane.name}/native-consumers-install", install)
            if ok:
                _, engine = installed
                flow = str(venv / "bin/rflow")
                environments = {
                    "timer": {
                        "RF_M405_INSTALLED_FLOW": flow,
                        "RF_M405_INSTALLED_FLOW_LOCAL": str(engine),
                    },
                    "history": {"RF_M503_INSTALLED_FLOW": flow},
                }
            for spec, kind in checks:
                spec = replace(spec, name=f"{lane.name}-{spec.name}")
                name = f"{lane.name}/{spec.name}"
                if not ok:
                    self.outcomes.block(name, f"{lane.name}/native-consumers-install")
                else:
                    # A harness that runs the engine directly names the
                    # installed rflow-ui files, as the console does.
                    self.attempt(name, self.check, lane.name, spec,
                                 {**environments[kind], UI_DIR: str(installed_ui(engine))})

    def install_wheel(self, interpreter, venv, wheel, log):
        python = venv / "bin/python"
        self.command((interpreter, "-I", "-m", "venv", venv), log)
        self.command(
            (python, "-I", "-m", "pip", "--isolated",
             "--disable-pip-version-check", "install", "--no-index",
             "--find-links", Path(wheel).parent, f"{wheel}[all]"),
            log,
        )
        return python

    def release(self):
        return (
            build_local_preview.release_versions(ROOT, self.args.commit)
            if self.args.release else None
        )

    def build_wheels(self, interpreters, arch=build_local_preview.HOST_ARCH):
        """Build flow-local once at full width for ``arch`` and package it as the platform's one wheel.

        The wheel is ``py3-none-<platform>``; every interpreter lane installs the same
        host (x86_64) wheel from ``<out>/wheel/``. A cross-built platform's wheel goes
        under ``<out>/<arch>/wheel/`` and gets the same identity and static platform
        checks; this host cannot run it.
        """
        host = arch == build_local_preview.HOST_ARCH
        directory = wheel_directory(self.out, arch)
        suffix = "" if host else f"-{arch}"
        step = "wheels/build" if host else f"wheels/{arch}"
        log = self.out / f"wheels-build{suffix}.log"
        clean_cut(self.args.commit)
        directory.mkdir(parents=True)
        with timed(f"{step} ({log})"):
            self.command(
                (
                    interpreters[-1][1], "-E", "-s", "-B", ROOT / "tools/build_local_preview.py",
                    "--offline", "--jobs", str(self.args.cargo_jobs), "--arch", arch,
                    *(("--release",) if self.args.release else ()), "--out-dir", directory,
                ),
                log,
            )
        record = self.out / f"native{suffix}.json"
        with timed(f"wheels/native-identity{suffix} ({record})"):
            wheel, _ = wheel_artifacts(directory, self.args.commit, self.release(), arch)
            with zipfile.ZipFile(wheel) as package:
                (source,) = [name for name in package.namelist()
                             if name.endswith(".dist-info/local-preview-source.json")]
                provenance = json.loads(package.read(source))
                native = package.read(build_local_preview.NATIVE)
            packaged = hashlib.sha256(native).hexdigest()
            require(provenance["native_sha256"] == packaged,
                    f"{wheel.name}: native provenance differs from its payload")
            # The shipped engine is fully stripped; its symbols are the
            # debug file next to the wheel, bound by build ID and debuglink.
            debug = native_debug_artifact(wheel.parent)
            symbols = build_local_preview.native_debug(native, debug.read_bytes())
            require(provenance.get("native_debug") == symbols,
                    f"{wheel.name}: recorded debug file differs from the one next to the wheel")
            # The ELF machine, loader, libraries and glibc symbol versions
            # must match the wheel's platform tag, whatever the build says.
            identity = build_local_preview.native_identity(native, arch)
            require(provenance.get("native_platform") == identity,
                    f"{wheel.name}: recorded native platform differs from the packaged engine")
            # The linked SQLite build the engine admits at runtime, read
            # from the packaged bytes so a cross-built engine is checked too.
            sqlite = build_local_preview.native_sqlite_build(native, json.loads(
                (ROOT / build_local_preview.SQLITE_CONTRACT).read_text()))
            require(provenance.get("native_sqlite") == sqlite,
                    f"{wheel.name}: recorded SQLite build differs from the packaged engine")
            record.write_text(json.dumps(
                {"native": build_local_preview.NATIVE, "native_sha256": packaged, "arch": arch,
                 "native_debug_sha256": symbols["sha256"], "wheel": wheel.name,
                 "wheel_sha256": sha256(wheel), "native_platform": identity,
                 "native_sqlite": sqlite, "native_debug": symbols},
                indent=2, sort_keys=True,
            ) + "\n")

    def retain_wheel(self, interpreters):
        """A rehearsal's stand-in for the host build: the retained wheel and its build outputs.

        The wheel, its rflow-ui wheel, source archive and debug file are
        linked (or copied) from the builder's output directory to where the
        gate builds them, so every lane verifies and installs them as it
        would the gate's own build.
        """
        source = self.retained.parent
        directory = wheel_directory(self.out)
        directory.mkdir(parents=True)
        with timed(f"wheels/build (retained {self.retained})"):
            for path in (self.retained, ui_wheel_artifact(self.retained),
                         source / f"rustflow-source-{self.args.commit}.tar.gz", native_debug_artifact(source)):
                try:
                    os.link(path, directory / path.name)
                except OSError:
                    shutil.copy2(path, directory / path.name)
            require(sha256(directory / self.retained.name) == self.args.wheel_sha256,
                    "rehearsal wheel digest differs")

    def lane_steps(self, minor):
        """Names a lane records when its wheel is unavailable."""
        lane = f"python{minor}"
        return [
            *(f"{lane}/{spec.name}" for spec in lane_journeys(minor, self.tiers, self.full_matrix)),
            *(f"{lane}/{lane}-{spec.name}" for spec in lane_consumers(minor, self.tiers, self.full_matrix)),
        ]

    def lane_hashes(self, minor, lane):
        release = self.release()
        wheel, archive = wheel_artifacts(wheel_directory(self.out), self.args.commit, release)
        with timed(f"{lane.name}/hash-before"):
            ui = ui_wheel_artifact(wheel)
            expected = [(path, sha256(path))
                        for path in (wheel, ui, archive, native_debug_artifact(wheel.parent))]
            with zipfile.ZipFile(wheel) as package:
                (record,) = [
                    name
                    for name in package.namelist()
                    if name.endswith(".dist-info/local-preview-source.json")
                ]
                provenance = json.loads(package.read(record))
                metadata = BytesParser().parsebytes(
                    package.read(record.rsplit("/", 1)[0] + "/METADATA")
                )
            require(metadata.get_all("Requires-Python") == [build_local_preview.REQUIRES_PYTHON],
                    "wheel metadata does not declare the Python target floor")
            if release:
                require(metadata.get_all("Version") == [release[1]],
                        "wheel metadata does not match the Python release version")
                require(
                    provenance["tree"] == build_local_preview.git(
                        ROOT, "rev-parse", f"{self.args.commit}^{{tree}}"
                    ),
                    "release wheel provenance does not match the exact source tree",
                )
            emit(f"{lane.name}: Requires-Python={metadata['Requires-Python']}; wheel={wheel.name}")
            require(
                provenance["commit"] == self.args.commit
                and provenance["source_archive"] == archive.name
                and provenance["source_archive_sha256"] == expected[2][1],
                "wheel/source provenance mismatch",
            )
            # The pair's names, versions, Requires-Python and exact extra pins.
            build_local_preview.check_pair(wheel, ui)
            (lane / "SHA256SUMS").write_text(
                "".join(f"{digest}  {path.name}\n" for path, digest in expected)
            )
        return wheel, expected

    def wheel_lane(self, minor, interpreter):
        """Verify the lane's wheel, then run its journeys and native consumers."""
        lane = self.out / f"python{minor}"
        lane.mkdir(exist_ok=True)
        clean_cut(self.args.commit)
        ok, verified = self.attempt(f"{lane.name}/hash-before", self.lane_hashes, minor, lane)
        if not ok:
            for name in self.lane_steps(minor):
                self.outcomes.block(name, f"{lane.name}/hash-before")
            return False
        wheel, expected = verified

        def unchanged():
            with timed(f"{lane.name}/hash-after"):
                for path, digest in expected:
                    require(
                        sha256(path) == digest,
                        f"artifact changed during qualification: {path}",
                    )

        try:
            with timed(f"{lane.name}/installed", failed=lambda: self.outcomes.under(f"{lane.name}/")):
                self.installed(interpreter, lane, wheel, expected[0][1])
                if BLOCKING in self.tiers:
                    self.installed_native_consumers(interpreter, lane, wheel)
        finally:
            ok, _ = self.attempt(f"{lane.name}/hash-after", unchanged)
        return ok

    def run_python_lane(self, minor, interpreter):
        """Run one lane in private scratch; return whether its wheel stayed intact."""
        prefix = f"python{minor}/"
        with (
            timed(f"python{minor}", failed=lambda: self.outcomes.under(prefix)),
            tempfile.TemporaryDirectory(prefix="abi-", dir=self.args.tmp_dir) as scratch,
        ):
            env = self.env | {
                "TMPDIR": scratch,
                "CARGO_TARGET_DIR": str(Path(scratch) / "target"),
                "CARGO_BUILD_BUILD_DIR": str(Path(scratch) / "build"),
            }
            return Gate(self.args, self.out, env, parent=self).wheel_lane(minor, interpreter)

    def sealed_json_links(self, fixture, flow, engine, browser, log):
        stopped = {"RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE": str(fixture)}

        def capture():
            fixture.mkdir(mode=0o700)
            self.command(
                ("cargo", "test", "--offline", "--locked", "-p", "flow-cli",
                 "--test", "local_capture_inbox", "--",
                 "wheel_installed_sealed_json_capture_feeds_exact_inbox",
                 "wheel_installed_scheduled_sealed_json_capture_feeds_exact_inbox",
                 "--ignored", "--test-threads=1"),
                log,
                extra=stopped | {
                    "RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW": str(flow),
                    "RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE": str(engine),
                    UI_DIR: str(installed_ui(engine)),
                },
            )

        def projection():
            self.command(
                ("cargo", "test", "--offline", "--locked", "-p", "flow-cli",
                 "--bin", "rflow", "--", "sealed_json_stopped_inbox_projection", "--ignored"),
                log, extra=stopped,
            )

        def chromium():
            self.command(
                (browser, "-B", ROOT / "web/catalog/sealed_json_inbox_browser_test.py",
                 fixture, "--installed-flow", flow),
                log,
            )

        return [("sealed-json-capture", capture), ("sealed-json-stopped-projection", projection),
                ("sealed-json-browser", chromium)]

    def sealed_json_stopped(self, fixture, flow, engine, browser, log):
        for _, link in self.sealed_json_links(fixture, flow, engine, browser, log):
            link()

    def hij_natives(self):
        """Build the source-side H/I/J fixtures once, for both lanes."""
        log = self.out / "local-hij-build.log"
        self.command(
            ("cargo", "build", "--offline", "--locked", "-p", "flow-cli", "-p", "flow-runtime",
             "--bin", "rflow", "--example", "orders_merge_operator"),
            log,
        )
        target = Path(self.env["CARGO_TARGET_DIR"])
        messages = self.command(
            ("cargo", "test", "--offline", "--locked", "-p", "flow-runtime",
             "--test", "local_merge_binding", "--no-run", "--message-format=json"),
            log,
            capture=True,
        ).stdout
        fixtures = [
            Path(event["executable"]).resolve(strict=True)
            for event in map(json.loads, messages.splitlines())
            if event["reason"] == "compiler-artifact"
            and event["target"]["kind"] == ["test"]
            and event["target"]["name"] == "local_merge_binding"
            and event.get("executable")
        ]
        require(len(fixtures) == 1, "expected one source-built local_merge_binding")
        (fixture,) = fixtures
        build = Path(self.env["CARGO_BUILD_BUILD_DIR"])
        sidecar = target / "debug/examples/orders_merge_operator"
        recovery_cli = target / "debug/rflow"
        require(
            fixture.is_relative_to(build) and all(
                binary.is_file() and os.access(binary, os.X_OK)
                for binary in (fixture, sidecar, recovery_cli)
            ),
            "same-wheel H/I/J requires native executables from the cut-specific build",
        )
        # Later Cargo commands of H/I/J chains (which now overlap) re-link
        # target/debug/rflow and the examples to their own feature variants;
        # the chains read private copies of the binaries built here instead.
        private = target / "hij-natives"
        shutil.rmtree(private, ignore_errors=True)
        private.mkdir()
        copies = []
        for binary in (sidecar, recovery_cli):
            copy = private / binary.name
            shutil.copy2(binary, copy)
            require(sha256(copy) == sha256(binary), f"H/I/J native copy differs: {copy}")
            copies.append(copy)
        sidecar, recovery_cli = copies
        with log.open("a") as output:
            for binary in (fixture, sidecar, recovery_cli):
                print(f"{sha256(binary)}  {binary}", file=output)
        return fixture, sidecar, recovery_cli

    def tail_native(self, kind):
        """Build one tail fixture set once; call with tail_lock held. None if it failed."""
        if kind not in self.tail_builds:
            name, build = {
                "hij": ("local-hij/build", self.hij_natives),
                "observation": ("installed-supplements/observation-fixture", self.observation_store_test),
            }[kind]
            ok, value = self.step(name, build)
            self.tail_builds[kind] = (value if ok else None, name)
        return self.tail_builds[kind]

    def local_hij_lane(self, minor, interpreter, natives):
        """Exact-wheel H/I/J for one lane. Independent chains continue past a failure.

        After the install, each chain is one unit. The units of both lanes
        share one pool of --hij-jobs workers, longest first; a chain's steps
        stay in order, and its output is appended to the lane's local-hij.log
        in one piece when it ends.
        """
        fixture, sidecar, recovery_cli = natives
        browser = self.args.local_hij_browser
        catalog = ROOT / "web/catalog"
        lane = self.out / f"python{minor}"
        prefix = f"{lane.name}/local-hij"
        wheel, archive = wheel_artifacts(wheel_directory(self.out), self.args.commit, self.release())
        hashes = (lane / "SHA256SUMS").read_text()
        log = lane / "local-hij.log"
        with (
            timed(f"{prefix} ({log})", failed=lambda: self.outcomes.under(f"{prefix}/")),
            tempfile.TemporaryDirectory(prefix="rf-hij-", dir=self.args.tmp_dir) as scratch,
        ):
            work = Path(scratch)
            installed = {}
            current = threading.local()

            def logged():
                return getattr(current, "log", None) or log

            def install():
                verify_lane_hashes(wheel, archive, hashes)
                # A regular venv is needed for system wrapper interpreters in mapped roles.
                python = self.install_wheel(interpreter, work / "venv", wheel, log)
                engine = Path(self.command(
                    (python, "-I", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"),
                    log, capture=True,
                ).stdout.strip()).resolve(strict=True)
                require(engine.is_relative_to(work), "expected the wheel-installed flow-local")
                installed.update(python=python, flow=python.with_name("rflow"), engine=engine)

            ready = self.chain(prefix, [("install", install)])
            cause = None if ready else f"{prefix}/install"
            python, flow, engine = (installed.get(key) for key in ("python", "flow", "engine"))
            units = []

            def run(*argv, **options):
                return lambda: self.command(argv, logged, **options)

            def unit(label, function, cargo=False):
                if cargo:
                    def locked(function=function):
                        with self.hij_cargo_lock:
                            function()
                    function = locked
                units.append((label, function))

            def chain(*links, cargo=False):
                unit(links[0][0], lambda: self.chain(prefix, links, cause), cargo)

            def published(label, produce, *viewer):
                # A browser check reads the catalog its producer just wrote.
                chain((label, produce), (f"{label}/browser", run(browser, "-B", *viewer)))

            spec = cargo_test(
                f"{lane.name}-installed-archive-roots",
                "-p flow-store --lib "
                "native_task::history_scope::tests::managed_catalog::retention::"
                "root_inventory::wheel_installed_history_inspects_archive_roots "
                "-- --ignored --exact --test-threads=1",
            )
            unit("installed-archive-roots", lambda: self.chain(prefix, [(
                spec.name, lambda: self.check(prefix, spec, {"RF_M503_INSTALLED_FLOW": str(flow)}), False,
            )], cause), cargo=True)
            chain(*self.sealed_json_links(work / "sealed-json", flow, engine, browser, logged), cargo=True)
            chain(("stopped-transitive-browser",
                   run(browser, "-B", catalog / "stopped_transitive_browser_test.py", flow)))
            chain(("workspace-sqlite-browser",
                   run(browser, "-B", ROOT / "web/app/tests/workspace_sqlite_test.py", flow)))
            chain(("observed-transform-browser",
                   run(browser, "-B", catalog / "installed_observed_transform_browser_test.py", flow)))
            mapped = (*MAPPED_ROLES, interpreter, "-B", "-m")
            ordered = (*mapped, "tools.tests.orders_merge_split_roles", fixture, sidecar)
            chain(("ordered-sparse-associated",
                   run(*ordered, "--sparse-associated", "--installed-capture", engine, "--registered-landing")))
            chain(("two-ordered-consumers", run(*ordered, "--two-ordered-consumers", engine)))
            chain(("two-ordered-pass-sensors", run(*ordered, "--two-ordered-pass-sensors", flow)))
            for verdict in ("pass", "fail"):
                correction = lane / f"ordered-{verdict}-correction"
                published(
                    f"ordered-{verdict}-correction",
                    run(*ordered, f"--two-ordered-{verdict}-correction-static", flow, correction),
                    catalog / "native_consumption_browser_test.py",
                    "--published-ordered-correction", correction,
                )
            independent = lane / "independent-destinations"
            published("independent-destinations",
                      run(*ordered, "--two-ordered-consumers-static", flow, independent),
                      catalog / "independent_delivery_browser_test.py", independent / "catalog")
            ordinary_capture = lane / "ordinary-capture-consumers"
            published("ordinary-capture-consumers",
                      run(*ordered, "--ordinary-capture-consumers-static", flow, ordinary_capture),
                      catalog / "independent_delivery_browser_test.py", ordinary_capture / "catalog")
            restored = lane / "independent-destinations-restored"
            published("independent-destinations-restored",
                      run(*ordered, "--two-ordered-held-passive-static", flow, restored),
                      catalog / "independent_delivery_browser_test.py", "--inactive-copy",
                      restored / "catalog")
            chain(("ordered-sensor-race", run(*ordered, "--ordered-sensor-race", engine, python)))
            chain(("ordered-hold-audit",
                   run(*mapped, "tools.tests.ordered_hold_audit", "--restore",
                       fixture, sidecar, engine, recovery_cli)))
            detached = lane / "ordered-detached"
            published("ordered-detached", run(*ordered, "--exact-pass-static", flow, detached),
                      catalog / "native_consumption_browser_test.py", "--published-exact-pass",
                      detached / "catalog")
            recency = lane / "capture-recency"
            published("capture-recency", run(*ordered, "--capture-recency-static", flow, recency),
                      catalog / "native_consumption_browser_test.py", "--published-capture-recency",
                      recency / "catalog")
            for mode in ("checked-ordered", "checked-ordered-archive"):
                checked = lane / mode
                published(mode, run(*ordered, f"--{mode}-static", engine, checked),
                          catalog / "native_consumption_browser_test.py", f"--published-{mode}",
                          checked / "catalog")
            for mode in ("attested-catalog", "inactive-attested-catalog"):
                attested = lane / mode / "catalog"

                def produce(attested=attested, mode=mode):
                    attested.parent.mkdir()
                    self.command(
                        (interpreter, "-B", INSTALLED / "incremental_capture.py", wheel,
                         f"--{mode}-output", attested),
                        logged,
                    )

                published(mode, produce, catalog / "managed_native_browser_test.py", f"--{mode}", attested)
            env = {"INSTALLED_FLOW": str(flow), "CATALOG_BROWSER_PYTHON": str(browser)}
            chain(("postgres-history", run("bash", INSTALLED / "postgres_history.sh", extra=env)), cargo=True)
            chain(("postgres-operator-fixture",
                   run("bash", catalog / "postgres_operator_fixture.sh", extra=env)), cargo=True)

            def asset_edges():
                asset_catalogs, missing = [], []
                for label in ("asset-edge-first", "asset-edge-second"):
                    detached_path = lane / label
                    if not self.chain(prefix, [(label, run(
                            *ordered, "--cross-run-sensor-static", engine, detached_path))], cause):
                        missing.append(f"{prefix}/{label}")
                    asset_catalogs.append(detached_path / "catalog")
                # The browser reads both catalogs.
                self.chain(prefix, [("asset-edges/browser", run(
                    browser, "-B", catalog / "native_consumption_browser_test.py",
                    "--published-asset-edges", *asset_catalogs,
                ))], cause or ", ".join(missing))

            unit("asset-edges", asset_edges)
            for label, script, *flags in (
                ("postgres-pack-pages-browser", "postgres_pack_pages_browser_test.py"),
                ("postgres-ordered-browser", "postgres_ordered_browser_test.py"),
                ("postgres-ordered-browser-worked-case", "postgres_ordered_browser_test.py",
                 "--worked-case"),
            ):
                chain((label, run(browser, "-B", catalog / script, wheel, *flags)))
            chain(("workspace-postgres-browser",
                   run(browser, "-B", ROOT / "web/app/tests/workspace_postgres_test.py", wheel)))
            chain(("capture-ancestry-browser",
                   run(browser, "-B", catalog / "ordinary_capture_ancestry_browser_test.py", wheel)))
            chain(("retained-ancestry-browser",
                   run(browser, "-B", catalog / "retained_ancestry_browser_test.py", wheel)))
            for flags in (
                (),
                ("--linked",),
                ("--inactive-linked",),
                ("--postgres",),
                ("--postgres", "--linked"),
                ("--postgres", "--inactive-linked"),
                ("--postgres", "--passive-copy"),
            ):
                chain(("named-ancestry-browser" + "".join(flags),
                       run(browser, "-B", catalog / "ordinary_named_ancestry_browser_test.py",
                           wheel, *flags)))
            selected = [(label, function) for label, function in units if qualify_interpreters.runs_on(
                qualify_interpreters.HIJ, label, minor, self.full_matrix) and self.wanted(f"{prefix}/{label}")]
            self.hij_units(log, work, selected, current)
            self.step(f"{prefix}/hash-after", verify_lane_hashes, wheel, archive, hashes)

    def hij_units(self, log, work, units, current):
        """Run one lane's H/I/J units, longest first, on the shared pool (inline without one)."""
        durations = recorded_durations()

        def one(index, label, function):
            private = work / f"unit-{index:02d}.log"
            private.write_text("")
            current.log = private
            try:
                function()
            finally:
                current.log = None
                with self.hij_log_lock, log.open("a") as output:
                    output.write(f"=== local-hij chain {label} ===\n{private.read_text()}")

        ordered = sorted(enumerate(units), key=lambda item: -durations.get(
            f"local-hij/{item[1][0]}", float("inf")))
        if self.hij_pool is None:
            for index, (label, function) in ordered:
                one(index, label, function)
            return
        for future in [self.hij_pool.submit(one, index, label, function)
                       for index, (label, function) in ordered]:
            future.result()

    def observation_store_test(self):
        log = self.out / "observation-store-test-build.log"
        messages = self.command(
            ("cargo", "test", "--offline", "--locked", "-p", "flow-store",
             "--lib", "--no-run", "--message-format=json"),
            log, capture=True,
        ).stdout
        executables = [
            Path(event["executable"]).resolve(strict=True)
            for event in map(json.loads, messages.splitlines())
            if event["reason"] == "compiler-artifact"
            and event["target"]["name"] == "flow_store"
            and event["profile"]["test"]
            and event.get("executable")
        ]
        require(len(executables) == 1, "expected one flow-store library test binary")
        (fixture,) = executables
        require(
            fixture.is_relative_to(Path(self.env["CARGO_BUILD_BUILD_DIR"]))
            and fixture.is_file() and os.access(fixture, os.X_OK),
            "observation recovery requires the cut-specific flow-store test binary",
        )
        with log.open("a") as output:
            print(f"{sha256(fixture)}  {fixture}", file=output)
        return fixture

    def installed_supplements(self, minor, interpreter, observation_fixture):
        """Same-wheel supplements for one lane; independent checks continue past a failure."""
        lane = self.out / f"python{minor}"
        prefix = f"{lane.name}/supplements"
        wheel, archive = wheel_artifacts(wheel_directory(self.out), self.args.commit, self.release())
        hashes = (lane / "SHA256SUMS").read_text()
        wheel_digest = hashes.split()[0]
        intact = self.chain(prefix, [("hash-before", lambda: verify_lane_hashes(wheel, archive, hashes))])
        cause = None if intact else f"{prefix}/hash-before"
        try:
            with tempfile.TemporaryDirectory(prefix="rf-sup-", dir=self.args.tmp_dir) as scratch:
                scratch = Path(scratch)
                env = {"TMPDIR": str(scratch)}
                installed = {}

                def install():
                    log = lane / "supplements-install.log"
                    installed["python"] = self.install_wheel(interpreter, scratch / "venv", wheel, log)

                def observation():
                    log = lane / "observation.log"
                    python = installed["python"]
                    self.command(
                        (python, "-IB", "-c",
                         'import sys, unittest; sys.path.insert(0, "."); unittest.main(module=None)',
                         "-v", *OBSERVATION_MODULES),
                        log, extra=env | {
                            "FLOW_INSTALLED_OBSERVATION": str(python.with_name("rflow")),
                            "OBSERVATION_STORE_TEST": str(observation_fixture),
                        },
                        cwd=ROOT,
                    )

                def observation_skips():
                    log = lane / "observation.log"
                    skipped = re.findall(r"^.* \.\.\. skipped .*$", log.read_text(), flags=re.M)
                    require(
                        len(skipped) == 1
                        and skipped[0].startswith("test_pinned_snapshot_excludes_late_ingestion_and_poison ")
                        and skipped[0].endswith("'requires the staged native snapshot fixture'"),
                        f"expected only the staged native snapshot skip; see {log}",
                    )

                def engine_store():
                    self.command(
                        (installed["python"], "-IB", ROOT / ENGINE_STORE, "-v"),
                        lane / "engine-store.log",
                        extra=env | {"RF_ENGINE_STORE_WHEEL": str(wheel)}, cwd=scratch,
                    )

                report = {}

                def paired():
                    report["json"] = self.command(
                        (interpreter, "-EsB", ROOT / PAIRED_RESUME,
                         "--wheel", wheel, "--wheel-sha256", wheel_digest,
                         "--source-commit", self.args.commit, "--temp-parent", scratch,
                         *PAIRED_RESUME_ARGS),
                        lane / "paired-exact-resume.log", capture=True, extra=env,
                    ).stdout

                def paired_evidence():
                    json.loads(report["json"])
                    (lane / "paired-exact-resume.json").write_text(report["json"])

                def wanted(name):
                    return qualify_interpreters.runs_on(
                        qualify_interpreters.SUPPLEMENTS, name, minor, self.full_matrix
                    ) and self.wanted(f"{prefix}/{name}")

                ready = self.chain(prefix, [("install", install)], cause)
                needs = cause or (None if ready else f"{prefix}/install")
                if wanted("observation"):
                    self.chain(prefix, [("observation", observation), ("observation-skips", observation_skips)],
                               needs or (None if observation_fixture else
                                         "installed-supplements/observation-fixture"))
                if wanted("engine-store"):
                    self.chain(prefix, [("engine-store", engine_store)], needs)
                if wanted("paired-exact-resume"):
                    self.chain(prefix, [("paired-exact-resume", paired),
                                        ("paired-exact-resume-evidence", paired_evidence)], cause)
        finally:
            self.step(f"{prefix}/hash-after", verify_lane_hashes, wheel, archive, hashes)

    def lane_tail(self, minor, interpreter):
        """Run a lane's H/I/J and supplements once its journeys are done.

        They share the gate's Cargo target with the native track, so they wait
        for it. The H/I/J natives are built there once, for both lanes; the
        lanes' H/I/J chains then overlap on the shared --hij-jobs pool.
        """
        lane = f"python{minor}"
        steps = python_lane_steps(minor, self.tiers, self.full_matrix)

        def selected(part):
            return any(step.startswith(f"{lane}/{part}/") and self.wanted(step) for step in steps)

        hij = bool(self.args.local_hij_browser) and selected("local-hij")
        supplements = self.args.installed_supplements and selected("supplements")
        wanted = [*(("local-hij",) if hij else ()), *(("supplements",) if supplements else ())]
        if BLOCKING not in self.tiers:
            return
        if not wanted:
            return
        broken = [name for name in self.outcomes.failed_names()
                  if name in (f"{lane}/hash-before", f"{lane}/hash-after")]
        if broken or not (self.out / lane / "SHA256SUMS").is_file():
            for part in wanted:
                self.outcomes.block(f"{lane}/{part}", broken[0] if broken else "wheels/build")
            return
        self.native_done.wait()
        if hij:
            with self.tail_lock:
                natives, name = self.tail_native("hij")
            if natives is None:
                self.outcomes.block(f"{lane}/local-hij", name)
            else:
                self.local_hij_lane(minor, interpreter, natives)
        if supplements:
            fixture = None
            # Only the observation modules read the fixture.
            if self.wanted(f"{lane}/supplements/observation"):
                with self.tail_lock:
                    fixture, _ = self.tail_native("observation")
            self.installed_supplements(minor, interpreter, fixture)

    def lint(self):
        """Run every cheap source check; stop before any long phase if one failed."""
        failed = []
        with timed("native"):
            for spec in dict(NATIVE).get("native", ()):
                if spec.name not in LINT or not self.wanted(f"native/{spec.name}"):
                    continue
                try:
                    self.check("native", spec)
                except GATE_ERRORS as error:
                    print(f"native/{spec.name}: {error}", file=sys.stderr, flush=True)
                    failed.append(f"native/{spec.name}")
            require(not failed, f"preflight source checks failed: {', '.join(failed)}")

    def native_track(self):
        """Native PostgreSQL/MinIO phases, focused checks and the workspace regression.

        Runs alongside the wheel lanes on the gate's Cargo target. The
        PostgreSQL, restart and MinIO phases and the focused checks run at the
        same time, each on its own servers; the native-postgres phase is split
        across --native-jobs workers. The workspace regression follows them:
        a Cargo build re-links target/debug/rflow*, which its harnesses run, so
        no other native Cargo command runs while they do. Before it, only
        native-postgres builds flow-cli integration tests, all with one package
        selection, and no other phase executes target/debug/rflow*.
        """
        try:
            phases = []
            for phase, checks in NATIVE:
                checks = tuple(spec for spec in checks
                               if spec.tier in self.tiers and self.wanted(f"{phase}/{spec.name}"))
                if phase == "native":
                    for spec in checks:
                        if spec.name not in LINT:
                            self.attempt(f"{phase}/{spec.name}", self.check, phase, spec)
                    continue
                if checks:
                    phases.append((phase, checks))
            with ThreadPoolExecutor(max_workers=max(1, len(phases))) as pool:
                for future in [pool.submit(self.native_phase, phase, checks) for phase, checks in phases]:
                    future.result()
            if WORKSPACE.tier in self.tiers and self.wanted(f"workspace/{WORKSPACE.name}"):
                ok, reports = self.attempt(f"workspace/{WORKSPACE.name}", self.workspace_regression)
                if ok:
                    emit(workspace_summary(reports))
        finally:
            self.native_done.set()

    def native_phase(self, phase, checks):
        with timed(phase, failed=lambda: self.outcomes.under(f"{phase}/")):
            if phase not in POSTGRES_PHASES:
                for spec in checks:
                    self.attempt(f"{phase}/{spec.name}", self.check, phase, spec)
                return
            persistent, minio = POSTGRES_PHASES[phase]
            groups = postgres_groups(checks, self.args.native_jobs if phase == "native-postgres" else 1,
                                     recorded_durations(), phase)
            if len(groups) == 1:
                self.native_postgres(phase, groups[0], persistent=persistent, minio=minio)
                return
            with ThreadPoolExecutor(max_workers=len(groups)) as pool:
                for future in [pool.submit(self.native_postgres, phase, group, persistent=persistent,
                                           minio=minio, group=f"worker-{index}")
                               for index, group in enumerate(groups, 1)]:
                    future.result()

    def workspace_regression(self):
        """Build every workspace test target once, then run its harnesses on --native-jobs workers.

        This is ``cargo test --workspace --all-targets --no-fail-fast``: the
        same build, feature resolution and libtest harnesses, each run as
        Cargo runs it (from its package directory, with Cargo's package
        variables). The harnesses in WORKSPACE_SHARDS are split by test name
        across processes. The log keeps Cargo's layout, one block per harness
        run, and the totals count each harness once.
        """
        spec = WORKSPACE
        log = self.out / f"{spec.name}.log"
        env = {"CARGO_TERM_COLOR": "never"}
        with timed(f"workspace/{spec.name} ({log})"):
            log.write_text("")
            metadata = json.loads(self.command(
                ("cargo", "metadata", "--offline", "--locked", "--no-deps", "--format-version", "1"),
                log, extra=env, capture=True,
            ).stdout)
            messages = self.command(
                (*spec.args, "--no-run", "--message-format=json-render-diagnostics"),
                log, extra=env, capture=True,
            ).stdout
            harnesses = workspace_harnesses(messages, metadata)
            require(harnesses, "workspace-regression: the build produced no test harnesses")
            sysroot = self.command(("rustc", "--print", "sysroot"), log, capture=True).stdout.strip()
            target = Path(self.env["CARGO_TARGET_DIR"])
            libraries = os.pathsep.join(filter(None, (
                str(target / "debug/deps"), str(target / "debug"), f"{sysroot}/lib",
                self.env.get("LD_LIBRARY_PATH", ""),
            )))
            runs = []
            for harness in harnesses:
                shards = self.args.native_jobs if harness.key in WORKSPACE_SHARDS else 1
                if shards > 1:
                    listed = subprocess.run(
                        (harness.executable, "--list", "--format", "terse"), cwd=harness.cwd,
                        env=self.env | harness.env | {"LD_LIBRARY_PATH": libraries},
                        capture_output=True, text=True, check=True,
                    ).stdout
                    names = sorted(line.removesuffix(": test") for line in listed.splitlines()
                                   if line.endswith(": test"))
                    require(names, f"workspace-regression: {harness.display} lists no tests")
                    parts = min(shards, len(names))
                    for index in range(parts):
                        runs.append((harness, ("--exact", *names[index::parts]),
                                     f" shard {index + 1} of {parts}", parts))
                else:
                    runs.append((harness, (), "", 1))
            # Longest first by recorded harness seconds; unrecorded harnesses are short.
            durations = recorded_durations()
            order = sorted(range(len(runs)), key=lambda index: (
                -durations.get(f"workspace/{runs[index][0].key}", 0.0) / runs[index][3], index))
            write = threading.Lock()
            results = {}

            def run(index):
                harness, filters, label, _ = runs[index]
                argv = (str(harness.executable), *filters)
                penalized = getattr(self.args, "reduced_priority", False)
                started = time.monotonic()
                completed = subprocess.run(
                    (*REDUCED, *argv) if penalized else argv, cwd=harness.cwd,
                    env=self.env | env | harness.env | {"LD_LIBRARY_PATH": libraries},
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
                )
                block = (f"     Running {harness.display} ({harness.executable}){label}\n"
                         f"{completed.stdout}")
                elapsed = time.monotonic() - started
                try:
                    reports = cargo_test_reports(block, spec, whole=False)
                    require(completed.returncode == 0,
                            f"{spec.name}: {harness.display}{label} exited with status {completed.returncode}")
                    error = None
                except ValueError as failure:
                    reports, error = [], str(failure)
                with write:
                    with log.open("a") as output:
                        output.write(block)
                        output.write(f"     harness {harness.key}{label} elapsed_seconds={elapsed:.3f}\n")
                    results[index] = (reports, error)

            with ThreadPoolExecutor(max_workers=self.args.native_jobs) as pool:
                for future in [pool.submit(run, index) for index in order]:
                    future.result()
            failures = [results[index][1] for index in range(len(runs)) if results[index][1]]
            require(not failures, "; ".join(failures))
            totals = {}
            for index, (harness, *_) in enumerate(runs):
                for passed, failed, ignored in results[index][0]:
                    previous = totals.get(harness.key, (0, 0, 0))
                    totals[harness.key] = (previous[0] + passed, previous[1] + failed, previous[2] + ignored)
            reports = [totals[harness.key] for harness in harnesses]
            require(any(passed for passed, _, _ in reports), f"{spec.name}: zero tests passed")
            return reports

    def source_track(self):
        """Contributor checks that need no wheel, beside the native track.

        The first step provisions the contributor-tools environment offline
        from uv.lock with the gate's CPython 3.13; a failure blocks the checks
        that use it. ``python3.14`` resolves to the gate's 3.14 interpreter,
        which the generated CLI reference pages are checked with.
        """
        durations = recorded_durations()
        modules = [module for module in TOOLS_TEST_MODULES if self.wanted(f"source/{TOOLS_TESTS}/{module}")]
        specs = longest_first([spec for spec in SOURCE if spec.tier in self.tiers and (
            modules if spec.name == TOOLS_TESTS else self.wanted(f"source/{spec.name}"))], durations)
        if not specs:
            return
        shards = (tools_test_shards(modules, self.args.tools_jobs, durations)
                  if any(spec.name == TOOLS_TESTS for spec in specs) else [])
        serial = [spec for spec in specs if spec.name != TOOLS_TESTS]
        with (
            timed("source", failed=lambda: self.outcomes.under("source/")),
            tempfile.TemporaryDirectory(prefix="rf-source-", dir=self.args.tmp_dir) as scratch,
        ):
            scratch = Path(scratch)
            tools = scratch / "tools-env"
            docs = scratch / "docs"
            env = {"RUSTFLOW_DOCS_OUTPUT_ROOT": str(docs)}

            def provision():
                bin_dir = scratch / "bin"
                bin_dir.mkdir()
                (bin_dir / "python3.14").symlink_to(self.args.python314)
                self.command(
                    ("uv", "sync", "--locked", "--offline", "--no-python-downloads",
                     "--python", self.args.python313,
                     *(arg for group in TOOLS_GROUPS for arg in ("--only-group", group))),
                    self.out / "source-tools-env.log",
                    extra={"UV_PROJECT_ENVIRONMENT": str(tools)},
                )
                env["PATH"] = f"{bin_dir}{os.pathsep}{self.env.get('PATH', os.defpath)}"

            ready = self.chain("source", [("tools-env", provision)])
            fills = {TOOLS_PYTHON: str(tools / "bin/python"), DOCS_OUTPUT: str(docs / "site")}
            shard_checks = [tools_test_shard_check(index, modules,
                                                   self.out / f"{TOOLS_TESTS}-{index}-durations.tsv")
                            for index, (_, modules) in enumerate(shards, 1)]
            if not ready:
                for spec in (*shard_checks, *serial):
                    self.outcomes.block(f"source/{spec.name}", "source/tools-env")
                return

            def filled(spec):
                return replace(spec, args=tuple(fills.get(arg, arg) for arg in spec.args))

            # Developer modules build and run Cargo executables. Every source
            # check shares one Cargo build directory of its own, so each
            # executable compiles once, but each shard has its own Cargo
            # target directory: Cargo hard-links the executables it reports
            # (target/debug/rflow and the examples) there on every build, and
            # modules build several feature variants of one executable. A
            # shared target directory would let one shard re-link the binary
            # another shard is running. Nothing here touches the native
            # track's target directory, whose harnesses run target/debug/rflow*.
            cargo = Path(self.env.get("CARGO_TARGET_DIR", scratch / "cargo"))

            def cargo_dirs(name):
                return {"CARGO_TARGET_DIR": str(cargo / f"source-{name}"),
                        "CARGO_BUILD_BUILD_DIR": str(cargo / "source-build")}

            def shard(index, spec):
                # A private TMPDIR per shard: no two shards share scratch.
                # Short, directly under --tmp-dir: fixtures put Unix sockets in it.
                # Removed after a passed shard; a failed shard keeps it, with
                # the diagnostics its modules retained there, and names it.
                tmp = tempfile.mkdtemp(prefix=f"ts{index}-", dir=self.args.tmp_dir)
                passed, _ = self.attempt(f"source/{spec.name}", self.tools_test_shard, filled(spec),
                                         dict(env, TMPDIR=tmp, **cargo_dirs(f"shard-{index}")))
                if passed:
                    shutil.rmtree(tmp, ignore_errors=True)

            def rest():
                for spec in serial:
                    self.attempt(f"source/{spec.name}", self.check, "source", filled(spec),
                                 dict(env, **cargo_dirs("checks")))

            # The shards run concurrently; the other source checks are short
            # and run one after another beside them.
            with ThreadPoolExecutor(max_workers=len(shard_checks) + 1) as pool:
                futures = [pool.submit(shard, index, spec)
                           for index, spec in enumerate(shard_checks, 1)]
                futures.append(pool.submit(rest))
                for future in futures:
                    future.result()
            if shard_checks:
                self.record_tools_test_durations(shard_checks)

    def tools_test_shard(self, spec, env):
        """Run one developer-module shard; a failure names the modules that were not green."""
        try:
            self.check("source", spec, env)
        except subprocess.CalledProcessError as error:
            log = (self.out / f"{spec.name}.log").read_text(errors="replace")
            modules = modules_not_green(log)
            raise ValueError(f"child exited with status {error.returncode}; modules not green: "
                             f"{', '.join(modules) or 'see the log'}; scratch kept: {env['TMPDIR']}") from error

    def record_tools_test_durations(self, shard_checks):
        # Diagnostic measurements; refresh the tools-tests/<module> rows of
        # tools/qualify_journey_durations.tsv from them.
        rows = {}
        for spec in shard_checks:
            path = self.out / f"{spec.name}-durations.tsv"
            if path.is_file():
                for line in path.read_text().splitlines()[1:]:
                    module, seconds = line.split("\t")
                    rows[f"{TOOLS_TESTS}/{module}"] = float(seconds)
        (self.out / f"{TOOLS_TESTS}-durations.tsv").write_text("journey\telapsed_s\n" + "".join(
            f"{name}\t{seconds:.3f}\n" for name, seconds in sorted(rows.items(), key=lambda item: -item[1])
        ))

    def python_lane(self, minor, interpreter, built, slots):
        if not any(map(self.wanted, python_lane_steps(minor, self.tiers, self.full_matrix))):
            return
        if not built:
            for name in self.lane_steps(minor):
                self.outcomes.block(name, "wheels/build")
        else:
            with slots:
                self.run_python_lane(minor, interpreter)
        self.lane_tail(minor, interpreter)

    def run(self, interpreters):
        """Lint, then overlap the native track with one wheel build and both lanes.

        Every independent step runs even after another fails; the verdict is
        failed if any step failed or was blocked by a failed dependency.
        """
        self.lint()
        slots = threading.Semaphore(self.args.python_jobs)
        with (
            ThreadPoolExecutor(max_workers=self.args.hij_jobs) as hij_pool,
            ThreadPoolExecutor(max_workers=3 + len(interpreters)) as pool,
        ):
            self.hij_pool = hij_pool
            native = pool.submit(self.native_track)
            source = pool.submit(self.source_track)
            # Only installed lanes and cross-built wheels consume a wheel, and the
            # builder runs under a lane's interpreter: a source-only selection
            # has neither, so it builds none.
            built = bool(interpreters) and self.attempt(
                "wheels/build", self.retain_wheel if self.retained else self.build_wheels, interpreters)[0]
            # The cross-built wheels follow the host build, beside the native
            # track and the lanes; nothing installs them on this host.
            cross = [pool.submit(self.attempt, f"wheels/{arch}", self.build_wheels, interpreters, arch)
                     for arch in CROSS_PLATFORMS if self.wanted(f"wheels/{arch}")]
            lanes = [
                pool.submit(self.python_lane, minor, interpreter, built, slots)
                for minor, interpreter in interpreters
            ]
            for future in (native, source, *cross, *lanes):
                future.result()
        self.attempt("source/clean-cut", clean_cut, self.args.commit)
        emit(self.outcomes.summary())
        require(not self.outcomes, "one or more qualification steps failed or were blocked")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def wheel_directory(out, arch=build_local_preview.HOST_ARCH):
    """Where the gate builds a platform's one wheel, its source archive and debug file."""
    return out / "wheel" if arch == build_local_preview.HOST_ARCH else out / arch / "wheel"


def native_debug_artifact(directory):
    """The engine's separate debug file, written by the builder next to the wheel."""
    debug = directory / build_local_preview.NATIVE_DEBUG
    require(debug.is_file() and not debug.is_symlink(), f"missing or non-regular native debug file in {directory}")
    return debug


# The engine reads the verified rflow-ui directory the console names here.
UI_DIR = "RFLOW_UI_DIR"


def installed_ui(engine):
    """The ``rflow_ui`` package of the ``rflow[all]`` venv holding ``engine``."""
    ui = Path(engine).parents[2] / "rflow_ui"
    require((ui / "manifest.json").is_file(), f"expected rflow[all]: no rflow_ui beside {engine}")
    return ui


def ui_wheel_artifact(wheel):
    """The ``rflow-ui`` wheel built with ``wheel``, of the same version, beside it."""
    version = wheel.name.split("-")[1]
    ui = wheel.parent / build_local_preview.ui_wheel_name(version)
    require(ui.is_file() and not ui.is_symlink(), f"missing or non-regular rflow-ui wheel: {ui}")
    return ui


def verify_lane_hashes(wheel, archive, hashes):
    paths = (wheel, ui_wheel_artifact(wheel), archive, native_debug_artifact(wheel.parent))
    observed = "".join(f"{sha256(path)}  {path.name}\n" for path in paths)
    require(observed == hashes, "wheel/source hash differs from the maintained lane")


def wheel_artifacts(directory, cut, release=None, arch=build_local_preview.HOST_ARCH):
    # A fresh directory cannot pick up a wheel left by another run. It holds
    # the platform's core wheel and the rflow-ui wheel of the same version.
    wheels = sorted(directory.glob("*.whl"))
    cores = [path for path in wheels if path.name.startswith(f"{build_local_preview.DIST}-")]
    require(len(wheels) == 2 and len(cores) == 1,
            f"expected exactly one core and one rflow-ui wheel in {directory}")
    wheel = cores[0]
    ui_wheel_artifact(wheel)
    tag = build_local_preview.wheel_tag(arch)
    if release:
        source_version, version = release
        require(wheel.name == f"{build_local_preview.DIST}-{version}-{tag}.whl",
                f"wheel does not match the release version and platform: {wheel}")
    else:
        source_version = cut
        require(wheel.name.endswith(f"+g{cut}-{tag}.whl"),
                f"wheel does not match the exact cut and platform: {wheel}")
    archive = directory / f"rustflow-source-{source_version}.tar.gz"
    require(
        all(path.is_file() and not path.is_symlink() for path in (wheel, archive)),
        "missing or non-regular build artifact",
    )
    return wheel, archive


def cargo_test_reports(text, spec, whole=True):
    """Each top-level harness's (passed, failed, ignored); ``whole`` requires a passed test overall."""
    blocks = re.split(r"^[ \t]*Running ", text, flags=re.M)[1:]
    require(blocks, f"{spec.name}: Cargo log lacks top-level test harnesses")
    reports = []
    for block in blocks:
        harness = block.split("\n", 1)[0]
        # A test may run another libtest binary. Its summary precedes the
        # enclosing harness's own result and cannot satisfy that harness.
        results = re.findall(
            r"^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored;",
            block,
            re.M,
        )
        require(results, f"{spec.name}: missing test result for {harness}")
        status, *counts = results[-1]
        passed, failed, ignored = map(int, counts)
        require(status == "ok" and failed == 0, f"{spec.name}: test failure in {harness}")
        require(
            passed > 0 or spec.allow_empty_harnesses,
            f"{spec.name}: zero tests passed in {harness}",
        )
        reports.append((passed, failed, ignored))
    require(not whole or any(passed for passed, _, _ in reports), f"{spec.name}: zero tests passed")
    return reports


def workspace_summary(reports):
    totals = tuple(map(sum, zip(*reports, strict=True)))
    return (
        f"{len(reports)} top-level workspace harnesses; {totals} passed/failed/ignored"
    )


def inventory(installed_supplements=False, tier=None):
    """Print every check, or only those of one tier; a non-blocking check names its tier."""
    tiers = TIERS[tier] if tier else frozenset(TIERS["nightly"])
    for phase, checks in (*NATIVE, ("source", SOURCE), *JOURNEYS,
                          ("installed-timer", INSTALLED_TIMER),
                          ("installed-history", INSTALLED_HISTORY),
                          ("workspace", (WORKSPACE,))):
        for spec in checks:
            if spec.tier not in tiers:
                continue
            bindings = " ".join((
                *(f"{key or 'RUSTFLOW_TEST_POSTGRES'}={db}" for key, db in spec.databases),
                *(f"{name}={db}" for name, db in spec.dsns),
                *(f"+{db}" for db in spec.extra_databases),
                *(f"{name}=socket-dir" for name in spec.socket_dirs),
                *(("fresh-server",) if spec.fresh_server else ()),
                *((f"restore-from={spec.restore_from}",) if spec.restore_from else ()),
                *(("after-server-restart",) if spec.restart else ()),
                *((f"{spec.loopback}=loopback",) if spec.loopback else ()),
                *((f"{spec.scratch}=private-dir",) if spec.scratch else ()),
                *((f"tier={spec.tier}",) if spec.tier != BLOCKING else ()),
                *((f"lanes={','.join(spec.interpreters)}",)
                  if spec.interpreters and spec.interpreters != qualify_interpreters.RELEASE_LANES else ()),
            ))
            print(
                " ".join(filter(None, (f"{phase}/{spec.name}:", *spec.args, bindings)))
            )
    if BLOCKING not in tiers:
        return
    if installed_supplements:
        def lanes(name):
            decision = qualify_interpreters.SUPPLEMENTS[name]
            full = ", ".join(decision.full)
            return full if decision.gate == decision.full else f"{full}; release gate {', '.join(decision.gate)}"

        print(f"installed-supplements/observation ({lanes('observation')}):", *OBSERVATION_MODULES)
        print(f"installed-supplements/engine-store ({lanes('engine-store')}):", ENGINE_STORE)
        print(f"installed-supplements/paired-exact-resume ({lanes('paired-exact-resume')}):",
              PAIRED_RESUME, *PAIRED_RESUME_ARGS)
    for spec in REHEARSAL_NATIVE:
        print(f"rehearsal/{spec.name}:", *spec.args)


def dry_run(args):
    """Print the steps a gate of the selected tier starts, in order; run nothing."""
    tier = args.tier or BLOCKING
    tiers = TIERS[tier]
    durations = recorded_durations()

    def seconds(spec):
        recorded = durations.get(spec.name)
        return "unrecorded" if recorded is None else f"{recorded:.0f}s"

    full = full_matrix(args)
    print(f"dry run: tier {tier} ({', '.join(sorted(tiers))}); "
          f"interpreter matrix {'full' if full else RELEASE_MATRIX}; "
          "nothing is built or run")
    print("lint:", *sorted(LINT))
    source = longest_first([spec for spec in SOURCE if spec.tier in tiers], durations)
    if source:
        serial = [spec for spec in source if spec.name != TOOLS_TESTS]
        print("source track: tools-env, then", *(f"{spec.name}({seconds(spec)})" for spec in serial),
              "one after another")
        if len(serial) != len(source):
            shards = tools_test_shards(TOOLS_TEST_MODULES, args.tools_jobs, durations)
            print(f"source track: {TOOLS_TESTS}: {len(TOOLS_TEST_MODULES)} modules in {len(shards)} "
                  f"concurrent shards beside them, each its own test-tools process and TMPDIR")
            for index, (load, modules) in enumerate(shards, 1):
                print(f"source/{TOOLS_TESTS}-{index} ({len(modules)} modules, {load:.0f} recorded "
                      "seconds):", *modules)
    print("native track: these phases at the same time, then the workspace regression")
    for phase, checks in NATIVE:
        selected = [spec for spec in checks if spec.tier in tiers and spec.name not in LINT]
        if not selected:
            continue
        if phase == "native-postgres":
            groups = postgres_groups(selected, args.native_jobs, durations, phase)
            for index, group in enumerate(groups, 1):
                print(f"native track/{phase}/worker-{index} ({len(group)} cases, own server):",
                      *(spec.name for spec in group))
        else:
            print(f"native track/{phase}:", *(spec.name for spec in selected))
    if WORKSPACE.tier in tiers:
        print(f"native track/workspace: {WORKSPACE.name}: one build, then every harness on "
              f"{args.native_jobs} processes; split into {args.native_jobs} shards:",
              *sorted(WORKSPACE_SHARDS))
    lanes = ", ".join(minor for minor, _ in python_lanes(args))
    print(f"wheels/build: one native build for every lane ({lanes})")
    for arch in CROSS_PLATFORMS:
        print(f"wheels/{arch}: one cross-built native build packaged for every lane ({lanes}), then "
              "its static platform checks (ELF machine, loader, libraries, glibc floor, tag)")
    for minor, _ in python_lanes(args):
        lane = f"python{minor}"
        journeys = longest_first(lane_journeys(minor, tiers, full), durations)
        total = sum(durations.get(spec.name, 0.0) for spec in journeys)
        print(f"{lane}: {len(journeys)} journeys ({total:.0f} recorded seconds) longest first on "
              f"{args.installed_jobs} workers:", *(f"{spec.name}({seconds(spec)})" for spec in journeys))
        consumers = lane_consumers(minor, tiers, full)
        if consumers:
            print(f"{lane}: native consumers:", *(spec.name for spec in consumers))
        if BLOCKING in tiers:
            if args.local_hij_browser:
                chains = [label for label in qualify_interpreters.HIJ
                          if qualify_interpreters.runs_on(qualify_interpreters.HIJ, label, minor, full)]
                print(f"{lane}: local H/I/J after its journeys and the native track: install, then "
                      f"{len(chains)} chains on the shared pool of {args.hij_jobs}:", *chains)
            if args.installed_supplements:
                supplements = [name for name in qualify_interpreters.SUPPLEMENTS
                               if qualify_interpreters.runs_on(qualify_interpreters.SUPPLEMENTS, name,
                                                               minor, full)]
                print(f"{lane}: supplements after its local H/I/J:", *supplements)


def shares_state(earlier, spec):
    """Whether ``spec`` continues or restores a database ``earlier`` wrote."""
    written = {db for _, db in (*earlier.databases, *earlier.dsns)} - {"postgres"}
    read = {db for _, db in (*spec.databases, *spec.dsns)} | {spec.restore_from}
    return bool(written & read)


def postgres_groups(checks, workers, durations, phase):
    """Split a phase's checks into at most ``workers`` groups, each for its own server.

    A check stays with every earlier check whose database it continues or
    restores, so a group holds whole dependency chains in their original
    order. A phase with a server restart stays whole. Chains are placed
    longest first on the least-loaded group.
    """
    checks = list(checks)
    if workers <= 1 or any(spec.restart for spec in checks):
        return [checks]
    chains = []
    for spec in checks:
        joined = [chain for chain in chains if any(shares_state(earlier, spec) for earlier in chain)]
        chains = [chain for chain in chains if chain not in joined]
        chains.append(sorted([*(item for chain in joined for item in chain), spec], key=checks.index))

    def cost(chain):
        return sum(durations.get(f"{phase}/{spec.name}", 5.0) for spec in chain)

    groups = [[] for _ in range(min(workers, len(chains)))]
    loads = [0.0] * len(groups)
    for chain in sorted(chains, key=cost, reverse=True):
        index = loads.index(min(loads))
        groups[index].extend(chain)
        loads[index] += cost(chain)
    return [sorted(group, key=checks.index) for group in groups]


@dataclass(frozen=True)
class Harness:
    """One test executable of the workspace build, as ``cargo test`` runs it."""
    key: str
    display: str
    executable: Path
    cwd: Path
    env: dict


def workspace_harnesses(messages, metadata):
    """The test executables of a ``--no-run --message-format=json`` build, in Cargo's order."""
    packages = {package["manifest_path"]: package for package in metadata["packages"]}
    harnesses, seen = [], set()
    for line in messages.splitlines():
        if not line.startswith("{"):
            continue
        event = json.loads(line)
        if (event.get("reason") != "compiler-artifact" or not event.get("executable")
                or not event["profile"]["test"]):
            continue
        package = packages[event["manifest_path"]]
        root = Path(event["manifest_path"]).parent
        target = event["target"]
        source = Path(target["src_path"]).relative_to(root)
        display = str(source) if target["kind"] == ["test"] else f"unittests {source}"
        key = f"{package['name']}: {display}"
        if key in seen:
            continue
        seen.add(key)
        version = package["version"]
        core, _, pre = version.partition("-")
        major, minor, patch = core.split(".")
        harnesses.append(Harness(key, display, Path(event["executable"]), root, {
            "CARGO": shutil.which("cargo") or "cargo",
            "CARGO_MANIFEST_DIR": str(root), "CARGO_MANIFEST_PATH": event["manifest_path"],
            "CARGO_PKG_NAME": package["name"], "CARGO_PKG_VERSION": version,
            "CARGO_PKG_VERSION_MAJOR": major, "CARGO_PKG_VERSION_MINOR": minor,
            "CARGO_PKG_VERSION_PATCH": patch, "CARGO_PKG_VERSION_PRE": pre,
            "CARGO_CRATE_NAME": target["name"].replace("-", "_"), "CARGO_PRIMARY_PACKAGE": "1",
        }))
    return sorted(harnesses, key=lambda harness: harness.key)


def postgres_rehearsal(selector):
    """Return the native PostgreSQL phase and the checks a case needs.

    A restored case also runs the cases
    that seed its source; a case after a server restart runs everything before it.
    """
    native = dict(NATIVE)
    for phase in POSTGRES_PHASES:
        checks = native[phase]
        for index, spec in enumerate(checks):
            if spec.name != selector:
                continue
            if any(earlier.restart for earlier in checks[: index + 1]):
                return phase, checks[: index + 1]
            # A restored or continued database needs the cases that wrote it.
            needed = [spec]
            sources = {spec.restore_from, *(db for _, db in spec.databases)} - {""}
            for earlier in reversed(checks[:index]):
                if sources & {db for _, db in earlier.databases}:
                    needed.insert(0, earlier)
                    sources |= {earlier.restore_from} - {""}
            return phase, tuple(needed)
    return None


def rehearse(args, env, spec):
    clean_cut(args.commit)
    wheel = outside(args.wheel) if args.wheel else None
    if wheel:
        require(sha256(wheel) == args.wheel_sha256, "rehearsal wheel digest differs")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=f"rehearsal-{args.commit[:8]}-", dir=args.out_dir))
    print(f"Focused evidence: {out}", flush=True)
    gate = Gate(args, out, env)
    started = time.time()
    elapsed_start = time.monotonic()
    record = {
        "schema_version": 1,
        "scope": "focused-rehearsal",
        "selector": args.rehearse,
        "source": args.commit,
        "wheel": wheel.name if wheel else None,
        "wheel_sha256": args.wheel_sha256,
        "started_at_unix": started,
        "status": "incomplete",
    }
    manifest = out / "rehearsal.json"
    manifest.write_text(json.dumps(record, indent=2) + "\n")
    try:
        postgres = postgres_rehearsal(args.rehearse)
        if wheel:
            gate.installed_check(args.rehearsal_python, out, wheel, args.wheel_sha256, spec)
            require(sha256(wheel) == args.wheel_sha256, "wheel changed during rehearsal")
        elif postgres:
            phase, checks = postgres
            record["checks"] = [check.name for check in checks]
            persistent, minio = POSTGRES_PHASES[phase]
            gate.native_postgres(phase, checks, persistent=persistent, minio=minio)
            require(not gate.outcomes, gate.outcomes.summary())
        elif spec is WORKSPACE:
            emit(workspace_summary(gate.workspace_regression()))
        else:
            gate.check("rehearsal", spec)
        clean_cut(args.commit)
        record["status"] = "passed"
    except (ValueError, OSError, subprocess.SubprocessError):
        record["status"] = "failed"
        raise
    finally:
        record["elapsed_seconds"] = round(time.monotonic() - elapsed_start, 3)
        temporary = manifest.with_suffix(".tmp")
        temporary.write_text(json.dumps(record, indent=2) + "\n")
        temporary.replace(manifest)


def soak(args, env, specs):
    """Diagnostic only: run installed journeys repeatedly and concurrently under CPU load.

    Each run gets its own evidence and scratch directory. The result is a
    failure rate for diagnosing timing-sensitive journeys; it is never
    qualification evidence and never changes a gate verdict.
    """
    clean_cut(args.commit)
    wheel = outside(args.wheel)
    require(sha256(wheel) == args.wheel_sha256, "soak wheel digest differs")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=f"soak-{args.commit[:8]}-", dir=args.out_dir))
    print(f"Soak evidence (diagnostic, not qualification evidence): {out}", flush=True)
    record = {
        "schema_version": 1,
        "scope": "soak-diagnostic",
        "qualification_evidence": False,
        "source": args.commit,
        "wheel": wheel.name,
        "wheel_sha256": args.wheel_sha256,
        "runs_per_selector": args.soak_runs,
        "concurrent_runs": args.soak_jobs,
        "cpu_load_processes": args.soak_load,
        "selectors": {},
        "status": "incomplete",
    }
    manifest = out / "soak.json"

    def save():
        temporary = manifest.with_suffix(".tmp")
        temporary.write_text(json.dumps(record, indent=2) + "\n")
        temporary.replace(manifest)

    save()
    results = {spec.name: [] for spec in specs}
    lock = threading.Lock()

    def one(spec, index):
        run = out / f"{spec.name}-{index:03d}"
        run.mkdir()
        started = time.monotonic()
        with tempfile.TemporaryDirectory(prefix="rf-soak-", dir=args.tmp_dir) as scratch:
            gate = Gate(args, run, env | {"TMPDIR": scratch})
            try:
                gate.installed_check(args.rehearsal_python, run, wheel, args.wheel_sha256, spec)
                error = None
            except subprocess.CalledProcessError as failure:
                error = f"child exited with status {failure.returncode}"
            except GATE_ERRORS as failure:
                error = f"{type(failure).__name__}: {failure}"
        with lock:
            results[spec.name].append({
                "run": index, "passed": error is None, "error": error,
                "elapsed_seconds": round(time.monotonic() - started, 3),
                "log": str(run / f"{spec.name}.log"),
            })

    burners = [
        subprocess.Popen((sys.executable, "-I", "-c", "while True: pass"),
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(args.soak_load)
    ]
    try:
        with ThreadPoolExecutor(max_workers=args.soak_jobs) as pool:
            for future in [pool.submit(one, spec, index)
                           for index in range(1, args.soak_runs + 1) for spec in specs]:
                future.result()
    finally:
        for burner in burners:
            burner.kill()
        for burner in burners:
            burner.wait()
        for name, runs in results.items():
            runs.sort(key=lambda run: run["run"])
            failed = sum(not run["passed"] for run in runs)
            record["selectors"][name] = {
                "runs": len(runs), "failed": failed,
                "failure_rate": round(failed / len(runs), 4) if runs else None, "results": runs,
            }
        record["wheel_unchanged"] = sha256(wheel) == args.wheel_sha256
        record["status"] = "complete"
        save()
    for name, summary in record["selectors"].items():
        emit(f"soak {name}: {summary['failed']}/{summary['runs']} failed "
             f"(failure rate {summary['failure_rate']:.2%}) with {args.soak_jobs} concurrent runs "
             f"and {args.soak_load} CPU burners")
    require(record["wheel_unchanged"], "wheel changed during soak")
    return 1 if any(summary["failed"] for summary in record["selectors"].values()) else 0


BROWSER_PROBE = (
    "import os, sys\n"
    "assert sys.version_info[:2] == (3, 14)\n"
    "from playwright.sync_api import sync_playwright\n"
    "with sync_playwright() as playwright:\n"
    "    browser = playwright.chromium.launch(\n"
    "        executable_path=os.environ.get('PLAYWRIGHT_CHROMIUM_EXECUTABLE'))\n"
    "    page = browser.new_page()\n"
    "    page.set_content('<p>ready</p>')\n"
    "    assert page.inner_text('p') == 'ready'\n"
    "    browser.close()\n"
)


def check_interpreter(minor, interpreter, env):
    """Require ``interpreter`` to be an absolute CPython ``minor`` (GIL build, pidfd support)."""
    require(
        interpreter and Path(interpreter).is_absolute(),
        f"provide an absolute CPython {minor} executable",
    )
    print(f"Interpreter lane: expected CPython {minor}; observed:", flush=True)
    subprocess.run([interpreter, "-VV"], env=env, check=True)
    subprocess.run(
        [
            interpreter,
            "-I",
            "-c",
            (
                "import platform, os, sys, sysconfig; "
                f"assert platform.python_implementation() == 'CPython' and sys.version_info[:2] == {tuple(map(int, minor.split('.')))}; "
                "assert not sysconfig.get_config_var('Py_GIL_DISABLED'); "
                "os.close(os.pidfd_open(os.getpid()))"
            ),
        ],
        env=env,
        check=True,
    )


def check_browser(args, env):
    require(args.local_hij_browser.is_absolute(), "provide an absolute Playwright interpreter")
    # Launch the browser the H/I/J checks use, so a missing Playwright
    # browser build fails here in seconds rather than hours later.
    subprocess.run([args.local_hij_browser, "-I", "-c", BROWSER_PROBE], env=env, check=True)


def install_web_app(env):
    # The web app's typecheck and dist check, and its browser checks (which
    # inject axe-core), need web/app/node_modules, which a clean cut does
    # not carry. Install the locked packages once from the npm cache (no
    # network, no install scripts); node_modules is ignored.
    subprocess.run(
        ["npm", "ci", "--offline", "--ignore-scripts", "--no-audit", "--no-fund"],
        cwd=ROOT / "web/app", env=env, check=True,
    )
    require((ROOT / "web/app/node_modules/axe-core/axe.min.js").is_file(),
            "npm ci did not provide axe-core for the web app checks")


def check_uv(env):
    require(shutil.which("uv", path=env.get("PATH")),
            "the source checks need uv to provision the contributor-tools environment")


def preflight(args, env):
    clean_cut(args.commit)
    for _, cases in JOURNEYS:
        for spec in cases:
            require(
                (INSTALLED / spec.args[0]).is_file(),
                f"cut lacks required installed journey: {spec.args[0]}",
            )
    if args.installed_supplements:
        for path in (
            *(Path(module.replace(".", "/") + ".py") for module in OBSERVATION_MODULES),
            ENGINE_STORE, PAIRED_RESUME,
        ):
            require((ROOT / path).is_file(), f"cut lacks installed supplement: {path}")
    interpreters = tuple((minor, getattr(args, key)) for minor, key in python_lanes(args))
    checked = list(interpreters)
    if BLOCKING in tiers_of(args) and "3.13" not in dict(interpreters):
        # The source track's contributor-tools environment (pyproject.toml).
        checked.append(("3.13", args.python313))
    for minor, interpreter in checked:
        check_interpreter(minor, interpreter, env)
    if args.local_hij_browser:
        check_browser(args, env)
    if args.local_hij_browser or BLOCKING in tiers_of(args):
        install_web_app(env)
    if BLOCKING in tiers_of(args):
        check_uv(env)
    if args.local_hij_browser:
        subprocess.run([*MAPPED_ROLES, "true"], env=env, check=True)
    return interpreters


def lane_interpreter(args, minor):
    """The interpreter the gate gives lane ``minor``: --pythonNNN, else --rehearsal-python."""
    return getattr(args, f"python{minor.replace('.', '')}") or args.rehearsal_python


def rehearse_lanes(args, env, lanes):
    """Run the gate restricted to ``lanes`` (see gate_lanes); focused evidence only.

    The gate's own scheduling, commands, environment and interpreters run
    each lane; an installed lane installs the retained ``--wheel`` (built
    from this exact cut) in place of the gate's build. A lane's interpreter
    is the gate's ``--pythonNNN`` option for its minor, or
    ``--rehearsal-python``, and must be that CPython minor.
    """
    clean_cut(args.commit)
    minors = sorted({lane.split("/", 1)[0].removeprefix("python") for lane in lanes
                     if lane.startswith("python")}, key=qualify_interpreters.SUPPORTED.index)
    cross = any(lane.startswith("wheels/") for lane in lanes)
    source = any(lane.startswith("source/") for lane in lanes)
    hij = any("/local-hij/" in lane for lane in lanes)
    # The cross-built wheels are built with the newest lane's interpreter.
    if cross and qualify_interpreters.LATEST not in minors:
        minors.append(qualify_interpreters.LATEST)
    interpreters = tuple((minor, lane_interpreter(args, minor)) for minor in minors)
    for minor, interpreter in interpreters:
        check_interpreter(minor, interpreter, env)
    if source:
        # The contributor-tools environment and the CLI reference pages.
        for minor in ("3.13", "3.14"):
            check_interpreter(minor, lane_interpreter(args, minor), env)
        args.python313, args.python314 = lane_interpreter(args, "3.13"), lane_interpreter(args, "3.14")
        check_uv(env)
    if hij:
        check_browser(args, env)
        subprocess.run([*MAPPED_ROLES, "true"], env=env, check=True)
    if hij or source:
        install_web_app(env)
    args.installed_supplements = any("/supplements/" in lane for lane in lanes)
    cpus = gate_cpus(args.cpus)
    os.sched_setaffinity(0, cpus)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=f"rehearsal-{args.commit[:8]}-", dir=args.out_dir))
    print(f"Focused evidence: {out}\nLanes: {len(lanes)}\nGate CPUs: {len(cpus)} ({cpu_ranges(cpus)})",
          flush=True)
    gate = Gate(args, out, env)
    gate.only = frozenset(lanes)
    gate.retained = outside(args.wheel) if args.wheel else None
    elapsed_start = time.monotonic()
    record = {
        "schema_version": 1,
        "scope": "focused-rehearsal",
        "selector": args.rehearse,
        "lanes": lanes,
        "source": args.commit,
        "wheel": gate.retained.name if gate.retained else None,
        "wheel_sha256": args.wheel_sha256,
        "interpreters": dict(interpreters),
        "started_at_unix": time.time(),
        "status": "incomplete",
    }
    manifest = out / "rehearsal.json"
    manifest.write_text(json.dumps(record, indent=2) + "\n")
    try:
        with timed("rehearsal"):
            gate.run(interpreters)
        record["status"] = "passed"
    except GATE_ERRORS:
        record["status"] = "failed"
        raise
    finally:
        record["failed"] = [name for name, _ in gate.outcomes.failed]
        record["blocked"] = [name for name, _ in gate.outcomes.blocked]
        record["elapsed_seconds"] = round(time.monotonic() - elapsed_start, 3)
        temporary = manifest.with_suffix(".tmp")
        temporary.write_text(json.dumps(record, indent=2) + "\n")
        temporary.replace(manifest)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "commit", nargs="?", help="full exact commit hash of this checkout"
    )
    parser.add_argument(
        "--list", action="store_true", help="print the inventory without running checks"
    )
    parser.add_argument(
        "--tier", choices=TIERS,
        help="checks to select: blocking (the release gate, the default), scale "
             "(asynchronous performance and size runs) or nightly (both); "
             "--list without --tier prints every tier",
    )
    parser.add_argument(
        "--publication", action="store_true",
        help="run the full interpreter matrix: every check on every lane it supports, as the "
             "nightly tier does (the release gate runs the reviewed subset on the oldest "
             "supported CPython and every check on the newest)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="print the steps the selected tier would start, in order, without building or running",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        help="parent for a fresh evidence directory (outside checkout)",
    )
    parser.add_argument(
        "--cargo-target-dir", type=Path,
        help="parent of exact-cut native build caches (outside checkout)",
    )
    parser.add_argument(
        "--tmp-dir",
        type=Path,
        help=f"existing external fixture scratch path of at most {MAX_TMP_DIR_BYTES} bytes "
             "(default: system temp directory)",
    )
    parser.add_argument("--python311", default=os.environ.get("RUSTFLOW_QUALIFY_PY311"),
                        help="CPython 3.11: the oldest lane (release gate and full matrix)")
    parser.add_argument("--python312", default=os.environ.get("RUSTFLOW_QUALIFY_PY312"),
                        help="CPython 3.12: a full-matrix lane (nightly and --publication)")
    parser.add_argument("--python313", default=os.environ.get("RUSTFLOW_QUALIFY_PY313"),
                        help="CPython 3.13: a full-matrix lane and the contributor-tools environment "
                             "of the source track")
    parser.add_argument("--python314", default=shutil.which("python3.14"),
                        help="CPython 3.14: the newest lane (release gate and full matrix)")
    parser.add_argument(
        "--local-hij-browser", type=Path,
        help="also run exact-wheel local H/I/J with a provisioned CPython 3.14 Playwright interpreter",
    )
    parser.add_argument(
        "--installed-supplements", action="store_true",
        help="also run same-wheel OpenLineage and the engine store check on both lanes and paired exact resume on 3.14",
    )
    parser.add_argument("--release", action="store_true",
                        help="build and qualify the versioned alpha release artifacts")
    parser.add_argument("--pg-image", default=POSTGRES_IMAGE, help="cached PostgreSQL fixture image")
    parser.add_argument("--pg-major", type=int, default=POSTGRES_MAJOR, help="required server major")
    parser.add_argument(
        "--python-jobs", choices=range(1, len(PYTHON_LANES) + 1), type=int, default=2,
        help="number of Python interpreter lanes to run concurrently (default: 2, the release "
             "gate's lanes)",
    )
    parser.add_argument(
        "--installed-jobs",
        type=int,
        default=os.environ.get("RUSTFLOW_INSTALLED_JOBS", 2),
        help=f"journey workers per lane, 1 to {MAX_INSTALLED_JOBS} (default: 2)",
    )
    parser.add_argument(
        "--native-jobs", type=int,
        default=int(os.environ.get("RUSTFLOW_QUALIFY_NATIVE_JOBS", DEFAULT_NATIVE_JOBS)),
        help=f"native track workers: PostgreSQL servers of the native-postgres phase and "
             f"workspace harness processes, 1 to {MAX_INSTALLED_JOBS} (default: {DEFAULT_NATIVE_JOBS})",
    )
    parser.add_argument(
        "--hij-jobs", type=int, default=int(os.environ.get("RUSTFLOW_QUALIFY_HIJ_JOBS", DEFAULT_HIJ_JOBS)),
        help=f"local H/I/J chain workers shared by both lanes, 1 to {MAX_INSTALLED_JOBS} "
             f"(default: {DEFAULT_HIJ_JOBS})",
    )
    parser.add_argument(
        "--tools-jobs", type=int,
        default=int(os.environ.get("RUSTFLOW_QUALIFY_TOOLS_JOBS", DEFAULT_TOOLS_JOBS)),
        help=f"concurrent shards of the source track's developer modules, 1 to {MAX_TOOLS_JOBS} "
             f"(default: {DEFAULT_TOOLS_JOBS})",
    )
    parser.add_argument(
        "--cpus", type=int,
        default=int(os.environ.get("RUSTFLOW_QUALIFY_CPUS", max(1, len(os.sched_getaffinity(0)) // 2))),
        help="pin the gate and its children to this many CPUs (default: half of those available)",
    )
    parser.add_argument(
        "--cargo-jobs", type=int,
        default=int(os.environ["RUSTFLOW_QUALIFY_CARGO_JOBS"]) if "RUSTFLOW_QUALIFY_CARGO_JOBS" in os.environ
        else None,
        help="Cargo build jobs for every gate build (default: --cpus)",
    )
    parser.add_argument(
        "--test-threads", type=int,
        default=int(os.environ.get("RUSTFLOW_QUALIFY_TEST_THREADS", DEFAULT_TEST_THREADS)),
        help="default libtest threads where a check does not pin its own "
             f"(default: {DEFAULT_TEST_THREADS})",
    )
    parser.add_argument(
        "--reduced-priority", action="store_true",
        help="run gate commands under nice 12 and idle I/O priority (off by default)",
    )
    installed_selectors = {spec.name: spec for _, specs in JOURNEYS for spec in specs}
    native_selectors = {spec.name: spec for spec in REHEARSAL_NATIVE} | {
        spec.name: spec for phase in POSTGRES_PHASES for spec in dict(NATIVE)[phase]
    } | {WORKSPACE.name: WORKSPACE}
    selectors = installed_selectors | native_selectors
    parser.add_argument(
        "--rehearse", metavar="SELECTOR", action="append",
        help="run gate lanes alone, as the gate runs them: 'all', or a comma-separated list of "
             "lanes and lane groups from --rehearse-list (for example python3.14/local-hij or "
             "native-postgres); or one older selector from --list; yields focused evidence only. "
             "Repeat it to rehearse every named lane together; an unknown name is refused",
    )
    parser.add_argument(
        "--rehearse-list", action="store_true",
        help="print every gate lane selector of the selected --tier and --publication matrix",
    )
    parser.add_argument(
        "--soak", metavar="JOURNEY[,JOURNEY...]",
        help="diagnostic only: run installed journeys repeatedly and concurrently under CPU "
             "load against --wheel and report each failure rate; never qualification evidence",
    )
    parser.add_argument("--soak-runs", type=int, default=20, help="runs per soaked journey (default: 20)")
    parser.add_argument("--soak-jobs", type=int, default=4,
                        help=f"concurrent soak runs, 1 to {MAX_INSTALLED_JOBS} (default: 4)")
    parser.add_argument("--soak-load", type=int, default=(os.cpu_count() or 2) // 2,
                        help="busy-loop CPU burner processes during the soak (default: half the CPUs)")
    parser.add_argument("--wheel", type=Path, help="retained external wheel for an installed rehearsal or soak")
    parser.add_argument("--wheel-sha256")
    parser.add_argument("--rehearsal-python", default=sys.executable)
    args = parser.parse_args(argv)
    if args.rehearse is not None:
        # A repeated --rehearse adds its lanes to the same rehearsal; each
        # name still has to resolve, so none is dropped or ignored.
        if not all(args.rehearse):
            parser.error("--rehearse takes a selector")
        args.rehearse = ",".join(args.rehearse)
    if args.list:
        inventory(args.installed_supplements, args.tier)
        return 0
    lanes = gate_lanes(tiers_of(args), full_matrix(args))
    if args.rehearse_list:
        print(*lanes, sep="\n")
        return 0
    if not 1 <= args.tools_jobs <= MAX_TOOLS_JOBS:
        parser.error(f"--tools-jobs must be 1 to {MAX_TOOLS_JOBS}")
    if args.dry_run:
        dry_run(args)
        return 0
    if not 1 <= args.hij_jobs <= MAX_INSTALLED_JOBS or not 1 <= args.native_jobs <= MAX_INSTALLED_JOBS:
        parser.error(f"--hij-jobs and --native-jobs must be 1 to {MAX_INSTALLED_JOBS}")
    if args.tier == SCALE and (args.local_hij_browser or args.installed_supplements):
        parser.error("local H/I/J and the supplements are blocking checks; use --tier nightly")
    soaked = []
    if args.soak:
        soaked = args.soak.split(",")
        unknown = [name for name in soaked if name not in installed_selectors]
        if unknown or len(set(soaked)) != len(soaked):
            parser.error(f"--soak takes distinct installed journeys from --list: {', '.join(unknown)}")
        if (args.rehearse or args.release or args.local_hij_browser or args.installed_supplements
                or args.tier or args.publication):
            parser.error("a soak cannot be combined with a rehearsal or qualification options")
        if not args.wheel or not re.fullmatch(r"[0-9a-f]{64}", args.wheel_sha256 or ""):
            parser.error("a soak requires --wheel and its full --wheel-sha256")
        if args.soak_runs < 1 or args.soak_load < 0 or not 1 <= args.soak_jobs <= MAX_INSTALLED_JOBS:
            parser.error(f"--soak-runs must be positive, --soak-load non-negative "
                         f"and --soak-jobs 1 to {MAX_INSTALLED_JOBS}")
    elif args.rehearse and (rehearsed := resolve_rehearsal(args.rehearse, lanes)) is not None:
        if args.release or args.installed_supplements:
            parser.error("a lane rehearsal cannot be combined with --release or --installed-supplements")
        installed = any(lane.startswith("python") for lane in rehearsed)
        if installed != bool(args.wheel) or installed != bool(args.wheel_sha256):
            parser.error("installed lanes need --wheel and its --wheel-sha256; other lanes take none")
        if installed and not re.fullmatch(r"[0-9a-f]{64}", args.wheel_sha256):
            parser.error("--wheel-sha256 must be the full SHA-256")
        if any("/local-hij/" in lane for lane in rehearsed) and not args.local_hij_browser:
            parser.error("local H/I/J lanes need --local-hij-browser")
    elif args.rehearse:
        if args.rehearse not in selectors:
            parser.error(f"unknown --rehearse selector {args.rehearse!r}; see --rehearse-list and --list")
        rehearsed = None
        if (args.release or args.local_hij_browser or args.installed_supplements or args.tier
                or args.publication):
            parser.error("a rehearsal cannot be combined with qualification options")
        if args.rehearse in installed_selectors:
            if not args.wheel or not re.fullmatch(r"[0-9a-f]{64}", args.wheel_sha256 or ""):
                parser.error("installed rehearsal requires --wheel and its full --wheel-sha256")
        elif args.wheel or args.wheel_sha256:
            parser.error("native rehearsal builds the exact checkout and takes no wheel")
    elif args.wheel or args.wheel_sha256:
        parser.error("--wheel and --wheel-sha256 are only for an installed rehearsal or soak")
    if args.rehearse and rehearsed is not None:
        # Only the installed journeys build nothing on this host.
        journeys = {f"python{minor}/{spec.name}" for minor in qualify_interpreters.SUPPORTED
                    for _, specs in JOURNEYS for spec in specs}
        builds_native = not set(rehearsed) <= journeys
    else:
        builds_native = not soaked and args.rehearse not in installed_selectors
    if not args.commit or not args.out_dir or (builds_native and not args.cargo_target_dir):
        parser.error(
            "commit, --out-dir and --cargo-target-dir are required (unless --list)"
        )
    # argparse does not convert string defaults passed via environment variables.
    try:
        args.installed_jobs = int(args.installed_jobs)
    except ValueError:
        args.installed_jobs = 0
    if not 1 <= args.installed_jobs <= MAX_INSTALLED_JOBS:
        parser.error(f"--installed-jobs must be 1 to {MAX_INSTALLED_JOBS}")
    available = len(os.sched_getaffinity(0))
    if not 1 <= args.cpus <= available:
        parser.error(f"--cpus must be 1 to {available}")
    if args.cargo_jobs is None:
        args.cargo_jobs = args.cpus
    if args.cargo_jobs < 1 or args.test_threads < 1:
        parser.error("--cargo-jobs and --test-threads must be positive")
    if args.pg_major < POSTGRES_MAJOR:
        parser.error(f"--pg-major must be at least {POSTGRES_MAJOR}")
    try:
        with timed("preflight"):
            scratch = args.tmp_dir if args.tmp_dir is not None else Path(tempfile.gettempdir())
            args.tmp_dir = outside(scratch)
            args.out_dir = outside(args.out_dir)
            if builds_native:
                args.cargo_target_dir = outside(args.cargo_target_dir)
            require(args.tmp_dir.is_dir(), "fixture scratch directory does not exist")
            length = len(os.fsencode(args.tmp_dir))
            require(
                length <= MAX_TMP_DIR_BYTES,
                f"fixture scratch directory {args.tmp_dir} is {length} bytes; fixtures put Unix "
                f"sockets (at most 107 bytes a path) under it, so give --tmp-dir a path of at "
                f"most {MAX_TMP_DIR_BYTES} bytes",
            )
            env = {
                key: value
                for key, value in os.environ.items()
                if not key.startswith(
                    (
                        "PYTHON",
                        # Ambient Git overrides would redirect the cut and
                        # fixture checks; developer fixtures refuse them.
                        "GIT_",
                        "RUSTFLOW_POSTGRES_DSN",
                        "RUSTFLOW_TEST_POSTGRES",
                        "RUSTFLOW_TEST_MINIO",
                    )
                )
            }
            env.update(
                TMPDIR=str(args.tmp_dir),
                CARGO_BUILD_JOBS=str(args.cargo_jobs),
                CARGO_INCREMENTAL="0",
                RUST_TEST_THREADS=str(args.test_threads),
                RUSTFLOW_QUALIFY_PG_MAJOR=str(args.pg_major),
            )
            if not (args.rehearse or soaked):
                interpreters = preflight(args, env)
        # A reused Cargo target can retain newer fixtures when an older
        # checkout has earlier source mtimes. Keep cache reuse within one cut.
        if builds_native:
            target = args.cargo_target_dir / args.commit
            env.update(
                CARGO_TARGET_DIR=str(target),
                CARGO_BUILD_BUILD_DIR=str(target / "build"),
            )
        if soaked:
            return soak(args, env, [installed_selectors[name] for name in soaked])
        if args.rehearse and rehearsed is not None:
            rehearse_lanes(args, env, rehearsed)
            return 0
        if args.rehearse:
            rehearse(args, env, selectors[args.rehearse])
            return 0
        # Before any gate thread starts: threads and children inherit it.
        cpus = gate_cpus(args.cpus)
        os.sched_setaffinity(0, cpus)
        args.out_dir.mkdir(parents=True, exist_ok=True)
        out = Path(
            tempfile.mkdtemp(
                prefix=f"local-preview-{args.commit[:8]}-", dir=args.out_dir
            )
        )
        print(
            f"Exact cut: {args.commit}\nEvidence: {out}\n"
            f"Native build cache: {target}\n"
            f"Tier: {args.tier or BLOCKING}\n"
            f"Interpreter matrix: {'full' if full_matrix(args) else RELEASE_MATRIX}\n"
            f"Python lane limit: {args.python_jobs}\nJourney workers per lane: {args.installed_jobs}\n"
            f"Native track workers: {args.native_jobs}; local H/I/J workers: {args.hij_jobs}; "
            f"developer-module shards: {args.tools_jobs}\n"
            f"Gate CPUs: {len(cpus)} ({cpu_ranges(cpus)}); "
            f"Cargo jobs: {args.cargo_jobs}; default test threads: {args.test_threads}; "
            f"reduced priority: {'on' if args.reduced_priority else 'off'}",
            flush=True,
        )
        with timed("qualification"):
            Gate(args, out, env).run(interpreters)
    except GATE_ERRORS as error:
        print(f"qualification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
