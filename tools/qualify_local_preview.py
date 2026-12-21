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
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from email.parser import BytesParser
from pathlib import Path

if __package__:
    from . import build_local_preview, native_postgres_cases
else:
    import build_local_preview
    import native_postgres_cases

ROOT = Path(__file__).resolve().parents[1]
INSTALLED = ROOT / "tests/installed"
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
LINT = frozenset((
    "format", "clippy", "retained-registrar-feature", "store-postgres-clippy",
    "shared-worker-feature",
))
DEFAULT_CARGO_JOBS = 16
DEFAULT_TEST_THREADS = 4
MAPPED_ROLES = (
    "unshare", "--user", "--map-root-user", "--map-auto", "--mount",
    "--propagation", "private", "--pid", "--fork", "--kill-child", "--net", "--",
)
OBSERVATION_MODULES = (
    "tools.tests.test_standard_observation_journey",
    "tools.tests.test_indexed_observation_producer",
)
DEFERRAL_LIFECYCLE = Path("tools/tests/ordinary_deferral_lifecycle.py")
PAIRED_RESUME = Path("tools/ordinary_scalar_measurement.py")


def stock_sqlite_format(root=ROOT):
    # The paired resume journey asserts the installed store's user_version;
    # derive it from the source so a format change cannot leave the gate stale.
    text = (root / "crates/flow-store/src/native_task.rs").read_text()
    match = re.search(r"^const ORDINARY_FORMAT_VERSION: i32 = (\d+);$", text, re.M)
    if match is None:
        raise SystemExit("cannot read ORDINARY_FORMAT_VERSION from flow-store")
    return match.group(1)


PAIRED_RESUME_ARGS = (
    "--sqlite-format", stock_sqlite_format(), "--json-objects", "--json-width", "4", "--smoke",
    "--exact-resume",
)


GATE_ERRORS = (
    AssertionError, OSError, ValueError, KeyError, subprocess.SubprocessError, zipfile.BadZipFile,
)


@dataclass(frozen=True)
class Check:
    name: str
    args: tuple[str, ...]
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


def words(command):
    # Inventory entries are fixed whitespace-separated argv, never shell input.
    return tuple(command.split())


def cargo_test(
    name, args, *, databases=(), completion_fixture=False, allow_empty_harnesses=False, **steps
):
    if completion_fixture:
        # The relay uses a fresh default database on its own loopback server.
        steps["loopback"] = "COMPLETION_ADDR"
    return Check(
        name,
        ("cargo", "test", "--offline", "--locked", *words(args)),
        databases=databases,
        allow_empty_harnesses=allow_empty_harnesses,
        **steps,
    )


INSTALLED_TIMER = tuple(
    cargo_test(case.rsplit("::", 1)[-1],
               f"-p flow-cli --test schedule_operator {case} -- --ignored --exact")
    for case in (
        "wheel_installed_schedule_timer_restart",
        "wheel_installed_timer_launches_original_daily_root_once",
        "ordinary_catchup::wheel_installed_ordinary_daily_catchup_preserves_request_order_and_holds",
        "ordinary_catchup::wheel_installed_missed_tick_policy_across_fall_fold",
        "ordinary_catchup::hourly::wheel_installed_ordinary_hourly_drains_original_pinned_occurrences",
        "ordinary_catchup::hourly::wheel_installed_ordinary_hourly_civil_fold_retains_only_the_first_instant",
        "ordinary_catchup::hourly::wheel_installed_ordinary_hourly_civil_gap_tie_restarts_and_drains_original_queue",
        "ordinary_catchup::wheel_installed_ordinary_weekly_retains_only_its_weekday_and_drains_in_order",
        "ordinary_catchup::wheel_installed_ordinary_monthly_uses_real_dates_and_replays_original_dispositions",
        "installed_empty_capture::wheel_installed_timer_accepts_one_exact_empty_poll",
    )
)
INSTALLED_CAPTURE = tuple(
    cargo_test(case, f"-p flow-cli --test local_capture_inbox sealed_json::{case} -- --ignored --exact")
    for case in (
        "wheel_installed_sealed_json_capture_feeds_exact_inbox",
        "wheel_installed_scheduled_sealed_json_capture_feeds_exact_inbox",
    )
)
# R32-H: a native exporter or stock pack is killed at each link boundary;
# the wheel-installed history commands resume without loss or duplicate rows.
INSTALLED_HISTORY = tuple(
    cargo_test(case, f"-p flow-store --lib {case} -- --ignored --test-threads=1")
    for case in (
        "wheel_installed_history_resumes_after_link_loss",
        "wheel_installed_stock_pack_resumes_after_link_loss",
    )
)
INSTALLED_MAPPED_SENSOR = cargo_test(
    "wheel-installed-mapped-sensor",
    "-p flow-store --lib "
    "workspace::dependency_tests::sparse_port_planner_tests::"
    "sparse_port_planner_reads_exact_date_region_pins_at_the_original_cut -- --exact",
)
REHEARSAL_NATIVE = (
    Check("changed-crate-clippy", words(
        "cargo clippy -p flow-cli -p flow-store-postgres --all-targets --offline --locked -- -D warnings"
    )),
    cargo_test(
        "managed-catalog-generations",
        "-p flow-cli --bin flow commands::catalog::managed::private_managed_catalog_formats_and_preserves_exact_same_run_generations -- --exact",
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
        ("PREVIEW_MATERIALIZATION_PLACED", "materialization_placed"),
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
            Check(
                "retained-registrar-feature",
                words(
                    "cargo check --offline --locked -p flow-cli --no-default-features "
                    "--features operator-db-host-registration --bin flow-db-host-registration"
                ),
            ),
            # Workspace clippy unifies flow-cli's unix-control selection, so
            # check the store's own feature-free targets and the shared worker.
            Check(
                "store-postgres-clippy",
                words(
                    "cargo clippy -p flow-store-postgres --all-targets --offline --locked -- -D warnings"
                ),
            ),
            Check(
                "shared-worker-feature",
                words(
                    "cargo check --offline --locked -p flow-cli "
                    "--features operator-shared-worker --bin flow-shared-worker"
                ),
            ),
            cargo_test(
                "preview-materialization",
                "-p flow-store --lib native_task::preview_materialization::tests",
            ),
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
                "preview-configured-checkpoint",
                "-p flow-store-postgres --features unix-control --test local_preview_postgres configured_placement::placed_checkpoint_keeps_the_writer_and_fences_continuation -- --ignored --exact",
                databases=(("PREVIEW_CHECKPOINT_PLACEMENT", "preview_checkpoint_placement"),),
            ),
            cargo_test(
                "preview-retained-loss-policy",
                "-p flow-store-postgres --features unix-control --test local_preview_postgres retained_loss_policy_fences_expiry_and_exact_resume -- --ignored --exact",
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
                "preview-configured-scalar-restore",
                "local_preview_postgres configured_placement::configured_placement_rollback_cas_and_claim_race",
                databases=(("PREVIEW_PLACEMENT", "preview_scalar_placement"),),
                test_args="--exact",
            ),
            pg_test(
                "preview-configured-json-cut",
                "local_preview_postgres configured_placement::configured_json_rechecks_cut_after_concurrent_completion",
                databases=(("PREVIEW_JSON_PLACEMENT", "preview_json_placement"),),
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
                "-p flow-store --test ordinary_deferral --test ordinary_deferral_boundary",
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


def journey(script, *args, name=None):
    return Check(name or script, (f"{script}.py", *args))


def postgres(script):
    return journey(script, "--postgres", name=f"postgres-{script}")


JOURNEYS = (
    (
        "serial-prerequisites",
        (
            journey("ordinary_deadline"),
            journey("ordinary_yaml"),
            postgres("ordinary_yaml"),
            journey("ordinary_explain"),
            journey("ordinary_retry", "--extended", name="ordinary_retry_budget"),
            journey("ordinary_deferral"),
            journey("ordinary_daily_schedule"),
            journey("ordinary_monthly_window"),
            journey("project_d_mixed_partitions"),
            journey("ordinary_dynamic_membership"),
            journey("ordinary_all_mapping"),
            journey("daily_backfill_campaign", "--restore"),
            journey("daily_backfill_campaign", "--stage-repair", name="daily_backfill_stage_repair"),
            journey("daily_backfill_campaign", "--prior-day-policy", name="daily_backfill_prior_day_policy"),
            journey("daily_backfill_registered_membership"),
            journey("daily_backfill_large_resume"),
            journey("daily_backfill_campaign", "--stage-restart", name="daily_backfill_stage_restart"),
            journey("manual_policy_bypass"),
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
            journey("ordinary_objects"),
            journey("ordinary_objects", "--placed-custom", name="sqlite-placed-custom-codec"),
            journey("ordinary_objects", "--placed-custom-checkpoint",
                    name="sqlite-placed-custom-codec-checkpoint"),
            journey("ordinary_objects", "--placed-custom-checkpoint-lost-report",
                    name="sqlite-placed-custom-codec-checkpoint-lost-report"),
            journey("ordinary_linked_json", "--yaml", name="yaml-sqlite-linked-json"),
            journey("ordinary_placed_json_retry"),
            journey("ordinary_placed_upstream", "--retry", name="sqlite-placed-retry-ancestry"),
            journey("ordinary_placed_json_retry", "--yaml", name="yaml-sqlite-placed-json-retry"),
            journey("ordinary_renewal"),
            journey("ordinary_renewal", "--yaml-retry-safe-loss", name="yaml-sqlite-retry-safe-loss"),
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
    # Only these SQLite journeys may overlap; each owns its temp root, venv and store.
    (
        "sqlite-pool",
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
                    "ordinary_placed_json_recovery",
                    "ordinary_restore_activation",
                    "ordinary_placed_upstream",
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
                    "ordinary_familiar_tasks",
                    "ordinary_failure_reexecution",
                ),
            )
        ),
    ),
    (
        "serial-regressions",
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
                    "ordinary_placement",
                    "ordinary_worker_registration",
                    "ordinary_retry",
                    "ordinary_cancel",
                    "ordinary_placed_json_cancel",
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
                    "ordinary_placement",
                    "ordinary_worker_registration",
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
                    "ordinary_postgres_placed_json_retry",
                    "ordinary_postgres_s3_objects",
                    "ordinary_postgres_placed_json_renewal",
                    "ordinary_postgres_placed_json_recovery",
                    "ordinary_postgres_linked_json_recovery",
                    "ordinary_postgres_deferral",
                    "ordinary_postgres_retry_safe_loss",
                    "ordinary_postgres_deadline",
                    "ordinary_postgres_lifecycle",
                    "ordinary_postgres_owned_domains",
                    "ordinary_postgres_rerun",
                    "postgres_preview",
                ),
            ),
            journey("ordinary_postgres_preprovision", "--pairs", "1"),
            journey("ordinary_postgres_independent_hosts", name="postgres-independent-hosts"),
            journey("automation_independent_hosts", name="postgres-automation-independent-hosts"),
            journey("backend_parity"),
            journey("backend_parity", "--concurrent-kill", name="postgres-concurrent-kill"),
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
            journey("ordinary_postgres_placed_orders_merge", name="postgres-ordered-placed-hold"),
            journey("ordinary_postgres_ordered_reassignment", name="postgres-ordered-reassignment"),
            journey("ordinary_ordered_reassignment"),
            postgres("ordinary_ordered_reassignment"),
            journey("ordered_pending_postgres", "--case", "empty-predicate", name="postgres-ordered-empty-predicate"),
            journey("ordered_pending_postgres", "--case", "load-failure", name="postgres-ordered-load-failure"),
            journey("ordered_pending_postgres", "--case", "correction", name="postgres-ordered-correction"),
            journey("load_failure_pending"),
            journey("ordinary_postgres_remote_destination", name="postgres-remote-destination"),
            journey("ordinary_shared_join"),
            journey("ordinary_route_claim_race"),
            postgres("ordinary_route_claim_race"),
            journey("ordinary_configurable_workers"),
            postgres("ordinary_configurable_workers"),
            # Stock S3 OpenLineage route against a disposable versioned MinIO.
            journey("s3_observation", name="s3-observation-route"),
            postgres("ordinary_shared_join"),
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
            journey(
                "ordinary_postgres_named_json", "--configured-acceptance-ack",
                name="postgres-configured-named-acceptance-ack",
            ),
            journey(
                "ordinary_placement", "--postgres", "--prepared", name="postgres-placed-scalar-prepared",
            ),
            journey("ordinary_postgres_deferral", "--placed", name="postgres-placed-checkpoint"),
            journey("ordinary_postgres_deferral", "--yaml", name="yaml-postgres-checkpoint"),
            journey(
                "ordinary_postgres_deferral", "--yaml", "--placed",
                name="yaml-postgres-placed-checkpoint",
            ),
            postgres("ordinary_linked_json"),
            postgres("ordinary_placed_upstream"),
            journey(
                "ordinary_placed_upstream", "--postgres", "--retry", name="postgres-placed-retry-ancestry",
            ),
            journey("ordinary_postgres_retry_safe_loss", "--yaml", name="yaml-postgres-retry-safe-loss"),
            journey("ordinary_postgres_retry_safe_loss", "--ready-sweep", name="postgres-ready-sweep"),
            journey("ordinary_postgres_retry_safe_loss", "--ready-sweep", "--yaml",
                    name="yaml-postgres-ready-sweep"),
            journey("ordinary_postgres_placed_json_retry", "--yaml", name="yaml-postgres-placed-json-retry"),
            *map(
                postgres,
                (
                    "ordinary_hold",
                    "ordinary_retry",
                    "control_dag",
                    "ordinary_cancel",
                    "ordinary_placed_json_cancel",
                    "ordinary_resume",
                ),
            ),
        ),
    ),
)


@contextmanager
def timed(name):
    start = time.monotonic()
    verdict = "FAILED"
    try:
        yield
        verdict = "passed"
    finally:
        print(
            f"{name} {verdict} elapsed_seconds={time.monotonic() - start:.3f}",
            flush=True,
        )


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
    def __init__(self, args, out, env):
        self.args = args
        self.out = out
        self.env = env
        self.docker = ("docker", "--host=unix:///var/run/docker.sock")

    def command(
        self,
        argv,
        log,
        *,
        extra=None,
        reduced=True,
        capture=False,
        check=True,
        timeout=None,
        cwd=None,
    ):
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
                timeout=timeout,
            )

    def check(self, phase, spec, env=None):
        log = self.out / f"{spec.name}.log"
        is_cargo_test = spec.args[:2] == ("cargo", "test")
        with timed(f"{phase}/{spec.name} ({log})"):
            log.write_text("")
            if is_cargo_test:
                env = (env or {}) | {"CARGO_TERM_COLOR": "never"}
            self.command(spec.args, log, extra=env, reduced=spec.name != "format")
            if is_cargo_test:
                return cargo_test_reports(log.read_text(), spec)

    def native_postgres(self, phase, checks, *, persistent=False, minio=False):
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
            with timed(f"{phase}/server-ready"):
                stack.enter_context(fixture.server(
                    self.args.pg_image, expected_major=self.args.pg_major,
                    persistent=persistent, owner_private=True,
                ))
            # Preview completion refuses a server without durable commits.
            for setting in ("fsync", "full_page_writes", "synchronous_commit"):
                require(fixture.sql("postgres", f"SHOW {setting}").strip() == "on",
                        f"PostgreSQL fixture must run with {setting}=on")
            base = {"RUSTFLOW_TEST_POSTGRES_SOCKET": str(fixture.socket_file)}
            # The S3 tests each create the same bucket: every case gets a fresh
            # versioned MinIO, except that a restore reads its source's objects.
            store = stack.enter_context(ExitStack())
            restored = {spec.databases[0][1] for spec in checks if spec.restore_from}
            databases = list(dict.fromkeys(
                db
                for spec in checks
                for db in (
                    *(db for _, db in (*spec.databases, *spec.dsns)), *spec.extra_databases
                )
                if db not in restored and db != "postgres" and not spec.fresh_server
            ))
            with timed(f"{phase}/database-setup"):
                for start in range(0, len(databases), 16):
                    fixture.command("create databases", [
                        *fixture.docker, "exec", fixture.name, "psql", "-XAq", "-h", "/run/rustflow",
                        "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", *(
                            arg for db in databases[start:start + 16]
                            for arg in ("-c", f"CREATE DATABASE {db}")
                        ),
                    ], timeout=120)
            for spec in checks:
                if spec.restart:
                    with timed(f"{phase}/{spec.name}/server-restart"):
                        fixture.crash_and_reopen()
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

    def restore(self, fixture, source, target):
        # Logical copy of a quiescent source: it must come up inactive.
        dump = f"/tmp/{source}.dump"  # Inside the private PG container.
        command = [*fixture.docker, "exec", fixture.name]
        server = ("-h", "/run/rustflow", "-U", "postgres")
        fixture.command(f"dump {source}", [
            *command, "pg_dump", *server, "--format=custom", f"--file={dump}", source,
        ], timeout=120)
        fixture.sql("postgres", f"ALTER DATABASE {source} ALLOW_CONNECTIONS false")
        fixture.sql("postgres", f"CREATE DATABASE {target}")
        fixture.command(f"restore {target}", [
            *command, "pg_restore", *server, "--single-transaction", "--exit-on-error",
            "--no-owner", "--no-privileges", f"--dbname={target}", dump,
        ], timeout=120)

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
                timeout=45,
            )
            yield cidfile.read_text().strip()
        finally:
            if cidfile.is_file():
                self.command(
                    (*self.docker, "rm", "-fv", cidfile.read_text().strip()),
                    log,
                    timeout=30,
                )

    @contextmanager
    def completion_postgres(self, root, *, databases=(), label="postgres-completion"):
        log = self.out / "native-postgres-completion-fixture.log"

        def docker(*args, **options):
            return self.command((*self.docker, *args), log, timeout=10, **options)

        with self.container(
            root, label, log,
            "-e", "POSTGRES_PASSWORD=fixture-only", "-p", "127.0.0.1::5432",
            self.args.pg_image, "-c", "fsync=on", "-c", "synchronous_commit=on",
        ) as cid:
            for _ in range(60):
                if docker("exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-q", check=False).returncode == 0:
                    break
                time.sleep(0.5)
            else:
                docker("logs", cid, check=False)
                raise ValueError(f"Completion PostgreSQL fixture not ready; see {log}")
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
                (*self.docker, "port", minio, "9000/tcp"), log, timeout=45, capture=True,
            ).stdout.strip()
            require(
                re.fullmatch(r"127\.0\.0\.1:[0-9]+", address),
                "fixture port is not loopback-only",
            )
            endpoint = f"http://{address}"
            curl = ("curl", "-fsS", "--noproxy", "*", f"{endpoint}/minio/health/ready")
            for _ in range(60):
                if self.command((*curl, "--max-time", "1"), log, check=False).returncode == 0:
                    break
                time.sleep(0.5)
            self.command((*curl, "--max-time", "2"), log)
            yield endpoint

    def installed_check(self, interpreter, lane, wheel, wheel_digest, spec):
        script, *args = spec.args
        if script == "ordinary_postgres_preprovision.py":
            # This journey is pinned to the measured stock 16.4 fixture.
            args.extend(("--wheel-sha256", wheel_digest))
        elif "--postgres" in args or script.startswith(("ordinary_postgres_", "postgres_preview.", "backend_parity.")):
            args.extend(("--image", self.args.pg_image))
        log = lane / f"{spec.name}.log"
        with timed(f"{lane.name}/{spec.name} ({log})"):
            self.command((interpreter, "-E", "-s", "-B", INSTALLED / script, wheel, *args), log)

    def installed(self, interpreter, lane, wheel, wheel_digest):
        def run(spec):
            try:
                self.installed_check(interpreter, lane, wheel, wheel_digest, spec)
            except (OSError, subprocess.CalledProcessError) as error:
                print(f"{lane.name}/{spec.name}: {error}", file=sys.stderr, flush=True)
                return False
            return True

        ok = True
        for group, cases in JOURNEYS:
            if group == "serial-prerequisites":
                if not all(run(spec) for spec in cases):
                    return False
            elif group == "sqlite-pool":
                with ThreadPoolExecutor(max_workers=self.args.installed_jobs) as pool:
                    # Drain all results even if one failed. The serial tail cannot overlap the pool.
                    ok = all(list(pool.map(run, cases))) and ok
            else:
                for spec in cases:
                    ok = run(spec) and ok
        return ok

    def installed_native_consumers(self, interpreter, lane, wheel):
        log = lane / "native-consumers-install.log"
        with tempfile.TemporaryDirectory(prefix="rf-native-consumers-", dir=self.args.tmp_dir) as scratch:
            venv = Path(scratch) / "venv"
            python = self.install_wheel(interpreter, venv, wheel, log)
            engine = Path(self.command(
                (python, "-I", "-c", "from flow_sdk.local import _NATIVE; print(_NATIVE)"),
                log, capture=True,
            ).stdout.strip()).resolve(strict=True)
            require(engine.is_relative_to(venv), "expected the wheel-installed flow-local")
            flow = str(venv / "bin/flow")
            timer = {
                "RF_M405_INSTALLED_FLOW": flow,
                "RF_M405_INSTALLED_FLOW_LOCAL": str(engine),
            }
            for spec in INSTALLED_TIMER:
                self.check(lane.name, replace(spec, name=f"{lane.name}-{spec.name}"), timer)
            capture = {
                "RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW": flow,
                "RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE": str(engine),
            }
            for spec in INSTALLED_CAPTURE:
                self.check(lane.name, replace(spec, name=f"{lane.name}-{spec.name}"), capture)
            for spec in INSTALLED_HISTORY:
                self.check(lane.name, replace(spec, name=f"{lane.name}-{spec.name}"),
                           {"RF_M503_INSTALLED_FLOW": flow})
            spec = INSTALLED_MAPPED_SENSOR
            self.check(lane.name, replace(spec, name=f"{lane.name}-{spec.name}"), {
                "RF_MAPPED_SENSOR_INSTALLED_PYTHON": str(python),
                "RF_MAPPED_SENSOR_INSTALLED_FLOW_LOCAL": str(engine),
            })

    def install_wheel(self, interpreter, venv, wheel, log):
        python = venv / "bin/python"
        self.command((interpreter, "-I", "-m", "venv", venv), log)
        self.command(
            (python, "-I", "-m", "pip", "--isolated",
             "--disable-pip-version-check", "install", "--no-index", wheel),
            log,
        )
        return python

    def release(self):
        return (
            build_local_preview.release_versions(ROOT, self.args.commit)
            if self.args.release else None
        )

    def build_wheels(self, interpreters):
        """Build flow-local once at full width and package it into every lane's wheel."""
        log = self.out / "wheels-build.log"
        clean_cut(self.args.commit)
        lanes = []
        for minor, interpreter in interpreters:
            lane = self.out / f"python{minor}"
            lane.mkdir()
            lanes.extend(("--lane", interpreter, lane))
        with timed(f"wheels/build ({log})"):
            self.command(
                (
                    interpreters[-1][1], "-E", "-s", "-B", ROOT / "tools/build_local_preview.py",
                    "--offline", "--jobs", str(self.args.cargo_jobs),
                    *(("--release",) if self.args.release else ()), *lanes,
                ),
                log,
            )
        record = self.out / "native.json"
        with timed(f"wheels/native-identity ({record})"):
            release = self.release()
            natives = {}
            for minor, _ in interpreters:
                wheel, _ = wheel_artifacts(self.out / f"python{minor}", self.args.commit, minor, release)
                with zipfile.ZipFile(wheel) as package:
                    (source,) = [name for name in package.namelist()
                                 if name.endswith(".dist-info/local-preview-source.json")]
                    recorded = json.loads(package.read(source))["native_sha256"]
                    packaged = hashlib.sha256(package.read(build_local_preview.NATIVE)).hexdigest()
                require(recorded == packaged, f"{wheel.name}: native provenance differs from its payload")
                natives[minor] = {"wheel": wheel.name, "wheel_sha256": sha256(wheel),
                                  "native_sha256": packaged}
            digests = {lane["native_sha256"] for lane in natives.values()}
            require(len(digests) == 1, "lane wheels do not carry one native build")
            record.write_text(json.dumps(
                {"native": build_local_preview.NATIVE, "native_sha256": digests.pop(), "lanes": natives},
                indent=2, sort_keys=True,
            ) + "\n")

    def wheel_lane(self, minor, interpreter):
        lane = self.out / f"python{minor}"
        clean_cut(self.args.commit)
        release = self.release()
        wheel, archive = wheel_artifacts(lane, self.args.commit, minor, release)
        with timed(f"{lane.name}/hash-before"):
            expected = [(path, sha256(path)) for path in (wheel, archive)]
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
            require(metadata.get_all("Requires-Python") == [">=3.13"],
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
            print(f"{lane.name}: Requires-Python={metadata['Requires-Python']}; wheel={wheel.name}", flush=True)
            require(
                provenance["commit"] == self.args.commit
                and provenance["source_archive"] == archive.name
                and provenance["source_archive_sha256"] == expected[1][1],
                "wheel/source provenance mismatch",
            )
            (lane / "SHA256SUMS").write_text(
                "".join(f"{digest}  {path.name}\n" for path, digest in expected)
            )
        try:
            with timed(f"{lane.name}/installed"):
                require(
                    self.installed(interpreter, lane, wheel, expected[0][1]),
                    f"installed journeys failed for {lane.name}",
                )
                self.installed_native_consumers(interpreter, lane, wheel)
        finally:
            with timed(f"{lane.name}/hash-after"):
                for path, digest in expected:
                    require(
                        sha256(path) == digest,
                        f"artifact changed during qualification: {path}",
                    )

    def run_python_lane(self, minor, interpreter):
        with (
            timed(f"python{minor}"),
            tempfile.TemporaryDirectory(prefix="abi-", dir=self.args.tmp_dir) as scratch,
        ):
            env = self.env | {
                "TMPDIR": scratch,
                "CARGO_TARGET_DIR": str(Path(scratch) / "target"),
                "CARGO_BUILD_BUILD_DIR": str(Path(scratch) / "build"),
            }
            Gate(self.args, self.out, env).wheel_lane(minor, interpreter)

    def sealed_json_stopped(self, fixture, flow, engine, browser, log):
        fixture.mkdir(mode=0o700)
        stopped = {"RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE": str(fixture)}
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
            },
        )
        self.command(
            ("cargo", "test", "--offline", "--locked", "-p", "flow-cli",
             "--bin", "flow", "--", "sealed_json_stopped_inbox_projection", "--ignored"),
            log, extra=stopped,
        )
        self.command(
            (browser, "-B", ROOT / "web/catalog/sealed_json_inbox_browser_test.py",
             fixture, "--installed-flow", flow),
            log,
        )

    def local_hij(self, interpreters):
        """Run the stopped inspection and ordered recovery journey on the built wheels."""
        log = self.out / "local-hij-build.log"
        self.command(
            ("cargo", "build", "--offline", "--locked", "-p", "flow-cli", "-p", "flow-runtime",
             "--bin", "flow", "--example", "orders_merge_operator"),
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
        recovery_cli = target / "debug/flow"
        require(
            fixture.is_relative_to(build) and all(
                binary.is_file() and os.access(binary, os.X_OK)
                for binary in (fixture, sidecar, recovery_cli)
            ),
            "same-wheel H/I/J requires native executables from the cut-specific build",
        )
        with log.open("a") as output:
            for binary in (fixture, sidecar, recovery_cli):
                print(f"{sha256(binary)}  {binary}", file=output)
        release = (
            build_local_preview.release_versions(ROOT, self.args.commit)
            if self.args.release else None
        )
        browser = self.args.local_hij_browser
        catalog = ROOT / "web/catalog"
        for minor, interpreter in interpreters:
            lane = self.out / f"python{minor}"
            wheel, archive = wheel_artifacts(lane, self.args.commit, minor, release)
            hashes = (lane / "SHA256SUMS").read_text()
            log = lane / "local-hij.log"
            verify_lane_hashes(wheel, archive, hashes)
            try:
                with (
                    timed(f"{lane.name}/local-hij ({log})"),
                    tempfile.TemporaryDirectory(prefix="rf-hij-", dir=self.args.tmp_dir) as scratch,
                ):
                    work = Path(scratch)
                    # A regular venv is needed for system wrapper interpreters in mapped roles.
                    python = self.install_wheel(interpreter, work / "venv", wheel, log)
                    flow = python.with_name("flow")
                    engine = Path(self.command(
                        (python, "-I", "-c", "from flow_sdk.local import _NATIVE; print(_NATIVE)"),
                        log, capture=True,
                    ).stdout.strip()).resolve(strict=True)
                    require(engine.is_relative_to(work), "expected the wheel-installed flow-local")
                    self.check(
                        f"{lane.name}/local-hij",
                        cargo_test(
                            f"{lane.name}-installed-archive-roots",
                            "-p flow-store --lib "
                            "native_task::history_scope::tests::managed_catalog::retention::"
                            "root_inventory::wheel_installed_history_inspects_archive_roots "
                            "-- --ignored --exact --test-threads=1",
                        ),
                        {"RF_M503_INSTALLED_FLOW": str(flow)},
                    )
                    self.sealed_json_stopped(work / "sealed-json", flow, engine, browser, log)
                    self.command(
                        (browser, "-B", catalog / "stopped_transitive_browser_test.py", flow),
                        log,
                    )
                    self.command(
                        (browser, "-B", ROOT / "web/app/tests/workspace_sqlite_test.py", flow),
                        log,
                    )
                    self.command(
                        (browser, "-B", catalog / "installed_observed_transform_browser_test.py", flow),
                        log,
                    )
                    mapped = (*MAPPED_ROLES, interpreter, "-B", "-m")
                    ordered = (*mapped, "tools.tests.orders_merge_split_roles", fixture, sidecar)
                    self.command(
                        (*ordered, "--sparse-associated", "--installed-capture", engine,
                         "--registered-landing"),
                        log,
                    )
                    self.command((*ordered, "--two-ordered-consumers", engine), log)
                    self.command((*ordered, "--two-ordered-pass-sensors", flow), log)
                    for verdict in ("pass", "fail"):
                        correction = lane / f"ordered-{verdict}-correction"
                        self.command(
                            (*ordered, f"--two-ordered-{verdict}-correction-static", flow, correction),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "native_consumption_browser_test.py",
                             "--published-ordered-correction", correction),
                            log,
                        )
                    independent = lane / "independent-destinations"
                    self.command((*ordered, "--two-ordered-consumers-static", flow, independent), log)
                    self.command(
                        (browser, "-B", catalog / "independent_delivery_browser_test.py",
                         independent / "catalog"),
                        log,
                    )
                    ordinary_capture = lane / "ordinary-capture-consumers"
                    self.command(
                        (*ordered, "--ordinary-capture-consumers-static", flow, ordinary_capture),
                        log,
                    )
                    self.command(
                        (browser, "-B", catalog / "independent_delivery_browser_test.py",
                         ordinary_capture / "catalog"),
                        log,
                    )
                    restored = lane / "independent-destinations-restored"
                    self.command((*ordered, "--two-ordered-held-passive-static", flow, restored), log)
                    self.command(
                        (browser, "-B", catalog / "independent_delivery_browser_test.py",
                         "--inactive-copy", restored / "catalog"),
                        log,
                    )
                    for mode in ("--ordered-daily-policy", "--ordered-sensor-race"):
                        self.command((*ordered, mode, engine, python), log)
                    self.command(
                        (*mapped, "tools.tests.ordered_hold_audit", "--restore",
                         fixture, sidecar, engine, recovery_cli),
                        log,
                    )
                    detached = lane / "ordered-detached"
                    self.command((*ordered, "--exact-pass-static", flow, detached), log)
                    self.command(
                        (browser, "-B", catalog / "native_consumption_browser_test.py",
                         "--published-exact-pass", detached / "catalog"),
                        log,
                    )
                    recency = lane / "capture-recency"
                    self.command((*ordered, "--capture-recency-static", flow, recency), log)
                    self.command(
                        (browser, "-B", catalog / "native_consumption_browser_test.py",
                         "--published-capture-recency", recency / "catalog"),
                        log,
                    )
                    for mode in ("checked-ordered", "checked-ordered-archive"):
                        checked = lane / mode
                        self.command((*ordered, f"--{mode}-static", engine, checked), log)
                        self.command(
                            (browser, "-B", catalog / "native_consumption_browser_test.py",
                             f"--published-{mode}", checked / "catalog"),
                            log,
                        )
                    for mode in ("attested-catalog", "inactive-attested-catalog"):
                        attested = lane / mode / "catalog"
                        attested.parent.mkdir()
                        self.command(
                            (interpreter, "-B", INSTALLED / "incremental_capture.py", wheel,
                             f"--{mode}-output", attested),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "managed_native_browser_test.py",
                             f"--{mode}", attested),
                            log,
                        )
                    env = {"INSTALLED_FLOW": str(flow), "CATALOG_BROWSER_PYTHON": str(browser)}
                    self.command(("bash", INSTALLED / "postgres_history.sh"), log, extra=env)
                    self.command(("bash", catalog / "postgres_operator_fixture.sh"), log, extra=env)
                    if minor == "3.14":
                        asset_catalogs = []
                        for label in ("asset-edge-first", "asset-edge-second"):
                            detached_path = lane / label
                            self.command(
                                (*ordered, "--cross-run-sensor-static", engine, detached_path),
                                log,
                            )
                            asset_catalogs.append(detached_path / "catalog")
                        self.command(
                            (browser, "-B", catalog / "native_consumption_browser_test.py",
                             "--published-asset-edges", *asset_catalogs),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "postgres_pack_pages_browser_test.py", wheel),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "postgres_ordered_browser_test.py", wheel),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "postgres_ordered_browser_test.py", wheel, "--worked-case"),
                            log,
                        )
                        self.command(
                            (browser, "-B", ROOT / "web/app/tests/workspace_postgres_test.py", wheel),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "ordinary_capture_ancestry_browser_test.py", wheel),
                            log,
                        )
                        self.command(
                            (browser, "-B", catalog / "retained_ancestry_browser_test.py", wheel),
                            log,
                        )
                        for flags in (
                            (),
                            ("--linked",),
                            ("--inactive-linked",),
                            ("--placed",),
                            ("--inactive-placed",),
                            ("--postgres",),
                            ("--postgres", "--linked"),
                            ("--postgres", "--inactive-linked"),
                            ("--postgres", "--placed"),
                            ("--postgres", "--inactive-placed"),
                            ("--postgres", "--passive-copy"),
                        ):
                            self.command(
                                (browser, "-B", catalog / "ordinary_named_ancestry_browser_test.py", wheel, *flags),
                                log,
                            )
                        for flags in ((), ("--retry",)):
                            self.command(
                                (browser, "-B", catalog / "ordinary_ancestry_browser_test.py", wheel, *flags),
                                log,
                            )
            finally:
                verify_lane_hashes(wheel, archive, hashes)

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

    def installed_supplements(self, interpreters):
        observation_fixture = self.observation_store_test()
        release = (
            build_local_preview.release_versions(ROOT, self.args.commit)
            if self.args.release else None
        )
        for minor, interpreter in interpreters:
            lane = self.out / f"python{minor}"
            wheel, archive = wheel_artifacts(lane, self.args.commit, minor, release)
            hashes = (lane / "SHA256SUMS").read_text()
            with timed(f"{lane.name}/supplements/hash-before"):
                verify_lane_hashes(wheel, archive, hashes)
            try:
                with tempfile.TemporaryDirectory(prefix="rf-sup-", dir=self.args.tmp_dir) as scratch:
                    self.supplement_checks(
                        minor, interpreter, lane, wheel, hashes.split()[0], Path(scratch),
                        observation_fixture,
                    )
            except subprocess.CalledProcessError as error:
                # Keep the child status visible even if the final hash check fails too.
                print(f"{lane.name}/supplements: child exited with status {error.returncode}",
                      file=sys.stderr, flush=True)
                raise
            finally:
                with timed(f"{lane.name}/supplements/hash-after"):
                    verify_lane_hashes(wheel, archive, hashes)

    def supplement_checks(
        self, minor, interpreter, lane, wheel, wheel_digest, scratch, observation_fixture,
    ):
        log = lane / "supplements-install.log"
        with timed(f"{lane.name}/supplements/install ({log})"):
            python = self.install_wheel(interpreter, scratch / "venv", wheel, log)

        log = lane / "observation.log"
        env = {"TMPDIR": str(scratch)}
        with timed(f"{lane.name}/supplements/observation ({log})"):
            self.command(
                (python, "-IB", "-c",
                 'import sys, unittest; sys.path.insert(0, "."); unittest.main(module=None)',
                 "-v", *OBSERVATION_MODULES),
                log, extra=env | {
                    "FLOW_INSTALLED_OBSERVATION": str(python.with_name("flow")),
                    "OBSERVATION_STORE_TEST": str(observation_fixture),
                },
                cwd=ROOT,
            )
        with timed(f"{lane.name}/supplements/observation-skips ({log})"):
            skipped = re.findall(r"^.* \.\.\. skipped .*$", log.read_text(), flags=re.M)
            require(
                len(skipped) == 1
                and skipped[0].startswith("test_pinned_snapshot_excludes_late_ingestion_and_poison ")
                and skipped[0].endswith("'requires the staged native snapshot fixture'"),
                f"expected only the staged native snapshot skip; see {log}",
            )

        log = lane / "deferral-lifecycle.log"
        with timed(f"{lane.name}/supplements/deferral-lifecycle ({log})"):
            self.command(
                (python, "-IB", ROOT / DEFERRAL_LIFECYCLE, "-v"),
                log, extra=env | {"RF_DEFERRAL_WHEEL": str(wheel)}, cwd=scratch,
            )

        if minor == "3.14":
            log = lane / "paired-exact-resume.log"
            with timed(f"{lane.name}/supplements/paired-exact-resume ({log})"):
                report = self.command(
                    (interpreter, "-EsB", ROOT / PAIRED_RESUME,
                     "--wheel", wheel, "--wheel-sha256", wheel_digest,
                     "--source-commit", self.args.commit, "--temp-parent", scratch,
                     *PAIRED_RESUME_ARGS),
                    log, capture=True, extra=env,
                ).stdout
            evidence = lane / "paired-exact-resume.json"
            with timed(f"{lane.name}/supplements/paired-exact-resume-evidence ({evidence})"):
                json.loads(report)
                evidence.write_text(report)

    def lint(self):
        """Run every cheap source check; stop before any long phase if one failed."""
        failed = []
        with timed("native"):
            for spec in dict(NATIVE).get("native", ()):
                if spec.name not in LINT:
                    continue
                try:
                    self.check("native", spec)
                except GATE_ERRORS as error:
                    print(f"native/{spec.name}: {error}", file=sys.stderr, flush=True)
                    failed.append(f"native/{spec.name}")
            require(not failed, f"preflight source checks failed: {', '.join(failed)}")

    def run(self, interpreters):
        self.lint()
        for phase, checks in NATIVE:
            with timed(phase):
                if phase in POSTGRES_PHASES:
                    persistent, minio = POSTGRES_PHASES[phase]
                    self.native_postgres(phase, checks, persistent=persistent, minio=minio)
                else:
                    for spec in checks:
                        if spec.name not in LINT:
                            self.check(phase, spec)
        self.build_wheels(interpreters)
        if self.args.python_jobs == 1:
            for minor, interpreter in interpreters:
                self.run_python_lane(minor, interpreter)
        else:
            with ThreadPoolExecutor(max_workers=self.args.python_jobs) as pool:
                lanes = [
                    pool.submit(self.run_python_lane, minor, interpreter)
                    for minor, interpreter in interpreters
                ]
                for lane in lanes:
                    lane.result()
        clean_cut(self.args.commit)
        reports = self.check("workspace", WORKSPACE)
        print(workspace_summary(reports), flush=True)
        clean_cut(self.args.commit)
        if self.args.local_hij_browser:
            self.local_hij(interpreters)
            clean_cut(self.args.commit)
        if self.args.installed_supplements:
            with timed("installed-supplements"):
                self.installed_supplements(interpreters)
                clean_cut(self.args.commit)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_lane_hashes(wheel, archive, hashes):
    observed = "".join(f"{sha256(path)}  {path.name}\n" for path in (wheel, archive))
    require(observed == hashes, "wheel/source hash differs from the maintained lane")


def wheel_artifacts(lane, cut, minor, release=None):
    # A fresh lane cannot pick up a wheel left by another run or interpreter.
    wheels = list(lane.glob("*.whl"))
    require(len(wheels) == 1, f"expected exactly one built wheel in {lane}")
    wheel = wheels[0]
    tag = f"cp{minor.replace('.', '')}-none-linux_x86_64"
    if release:
        source_version, version = release
        require(wheel.name == f"{build_local_preview.DIST}-{version}-{tag}.whl",
                f"wheel does not match the release version and interpreter: {wheel}")
    else:
        source_version = cut
        require(wheel.name.endswith(f"+g{cut}-{tag}.whl"),
                f"wheel does not match the exact cut and interpreter: {wheel}")
    archive = lane / f"rustflow-source-{source_version}.tar.gz"
    require(
        all(path.is_file() and not path.is_symlink() for path in (wheel, archive)),
        "missing or non-regular build artifact",
    )
    return wheel, archive


def cargo_test_reports(text, spec):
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
    require(any(passed for passed, _, _ in reports), f"{spec.name}: zero tests passed")
    return reports


def workspace_summary(reports):
    totals = tuple(map(sum, zip(*reports, strict=True)))
    return (
        f"{len(reports)} top-level workspace harnesses; {totals} passed/failed/ignored"
    )


def inventory(installed_supplements=False):
    for phase, checks in (*NATIVE, *JOURNEYS, ("installed-timer", INSTALLED_TIMER),
                          ("installed-capture", INSTALLED_CAPTURE),
                          ("installed-history", INSTALLED_HISTORY),
                          ("installed-mapped-sensor", (INSTALLED_MAPPED_SENSOR,)),
                          ("workspace", (WORKSPACE,))):
        for spec in checks:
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
            ))
            print(
                " ".join(filter(None, (f"{phase}/{spec.name}:", *spec.args, bindings)))
            )
    if installed_supplements:
        print("installed-supplements/observation (3.13, 3.14):", *OBSERVATION_MODULES)
        print("installed-supplements/deferral-lifecycle (3.13, 3.14):", DEFERRAL_LIFECYCLE)
        print("installed-supplements/paired-exact-resume (3.14):", PAIRED_RESUME, *PAIRED_RESUME_ARGS)
    for spec in REHEARSAL_NATIVE:
        print(f"rehearsal/{spec.name}:", *spec.args)


def postgres_rehearsal(selector):
    """Return the native PostgreSQL phase and the checks a selector needs.

    A phase name selects the whole phase. A restored case also runs the cases
    that seed its source; a case after a server restart runs everything before it.
    """
    native = dict(NATIVE)
    if selector in POSTGRES_PHASES:
        return selector, native[selector]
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
            DEFERRAL_LIFECYCLE, PAIRED_RESUME,
        ):
            require((ROOT / path).is_file(), f"cut lacks installed supplement: {path}")
    interpreters = tuple((minor, getattr(args, key)) for minor, key in PYTHON_LANES)
    for minor, interpreter in interpreters:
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
    if args.local_hij_browser:
        require(args.local_hij_browser.is_absolute(), "provide an absolute Playwright interpreter")
        subprocess.run(
            [args.local_hij_browser, "-I", "-c",
             "import sys; import playwright.sync_api; assert sys.version_info[:2] == (3, 14)"],
            env=env,
            check=True,
        )
        subprocess.run([*MAPPED_ROLES, "true"], env=env, check=True)
    return interpreters


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "commit", nargs="?", help="full exact commit hash of this checkout"
    )
    parser.add_argument(
        "--list", action="store_true", help="print the inventory without running checks"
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
        help="short, existing external fixture scratch path (default: system temp directory)",
    )
    parser.add_argument("--python313", default=os.environ.get("RUSTFLOW_QUALIFY_PY313"))
    parser.add_argument("--python314", default=shutil.which("python3.14"))
    parser.add_argument(
        "--local-hij-browser", type=Path,
        help="also run exact-wheel local H/I/J with a provisioned CPython 3.14 Playwright interpreter",
    )
    parser.add_argument(
        "--installed-supplements", action="store_true",
        help="also run same-wheel OpenLineage and deferral on both lanes and paired exact resume on 3.14",
    )
    parser.add_argument("--release", action="store_true",
                        help="build and qualify the versioned alpha release artifacts")
    parser.add_argument("--pg-image", default=POSTGRES_IMAGE, help="cached PostgreSQL fixture image")
    parser.add_argument("--pg-major", type=int, default=POSTGRES_MAJOR, help="required server major")
    parser.add_argument(
        "--python-jobs", choices=(1, 2), type=int, default=2,
        help="number of Python interpreter lanes to run concurrently (default: 2)",
    )
    parser.add_argument(
        "--installed-jobs",
        choices=(1, 2),
        type=int,
        default=os.environ.get("RUSTFLOW_INSTALLED_JOBS"),
        help="SQLite pool limit per lane (default: 1 with parallel lanes, 2 with serial lanes)",
    )
    parser.add_argument(
        "--cargo-jobs", type=int,
        default=int(os.environ.get("RUSTFLOW_QUALIFY_CARGO_JOBS", DEFAULT_CARGO_JOBS)),
        help=f"Cargo build jobs for every gate build (default: {DEFAULT_CARGO_JOBS})",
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
    } | dict.fromkeys(POSTGRES_PHASES)
    selectors = installed_selectors | native_selectors
    parser.add_argument("--rehearse", choices=selectors, metavar="SELECTOR",
                        help="run one selector from --list; yields focused evidence only")
    parser.add_argument("--wheel", type=Path, help="retained external wheel for an installed rehearsal")
    parser.add_argument("--wheel-sha256")
    parser.add_argument("--rehearsal-python", default=sys.executable)
    args = parser.parse_args(argv)
    if args.list:
        inventory(args.installed_supplements)
        return 0
    if args.rehearse:
        if args.release or args.local_hij_browser or args.installed_supplements:
            parser.error("a rehearsal cannot be combined with qualification options")
        if args.rehearse in installed_selectors:
            if not args.wheel or not re.fullmatch(r"[0-9a-f]{64}", args.wheel_sha256 or ""):
                parser.error("installed rehearsal requires --wheel and its full --wheel-sha256")
        elif args.wheel or args.wheel_sha256:
            parser.error("native rehearsal builds the exact checkout and takes no wheel")
    elif args.wheel or args.wheel_sha256:
        parser.error("--wheel and --wheel-sha256 are only for an installed rehearsal")
    builds_native = args.rehearse not in installed_selectors
    if not args.commit or not args.out_dir or (builds_native and not args.cargo_target_dir):
        parser.error(
            "commit, --out-dir and --cargo-target-dir are required (unless --list)"
        )
    # argparse does not check choices for string defaults passed via environment variables.
    if args.installed_jobs is None:
        args.installed_jobs = 1 if args.python_jobs == 2 else 2
    elif args.installed_jobs not in (1, 2):
        parser.error("--installed-jobs must be 1 or 2")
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
            env = {
                key: value
                for key, value in os.environ.items()
                if not key.startswith(
                    (
                        "PYTHON",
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
            if not args.rehearse:
                interpreters = preflight(args, env)
        # A reused Cargo target can retain newer fixtures when an older
        # checkout has earlier source mtimes. Keep cache reuse within one cut.
        if builds_native:
            target = args.cargo_target_dir / args.commit
            env.update(
                CARGO_TARGET_DIR=str(target),
                CARGO_BUILD_BUILD_DIR=str(target / "build"),
            )
        if args.rehearse:
            rehearse(args, env, selectors[args.rehearse])
            return 0
        args.out_dir.mkdir(parents=True, exist_ok=True)
        out = Path(
            tempfile.mkdtemp(
                prefix=f"local-preview-{args.commit[:8]}-", dir=args.out_dir
            )
        )
        print(
            f"Exact cut: {args.commit}\nEvidence: {out}\n"
            f"Native build cache: {target}\n"
            f"Python lane limit: {args.python_jobs}\nSQLite pool limit per lane: {args.installed_jobs}",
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
