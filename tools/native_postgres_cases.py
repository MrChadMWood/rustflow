"""Ignored flow-store-postgres tests run by the maintained local-preview gate.

Each case selects one ignored test with ``--exact`` and names the fresh
databases it reads. The gate provisions them on one owner-private,
socket-only disposable PostgreSQL server (see ``tools/qualify_local_preview.py``).
An empty environment key means the bare ``RUSTFLOW_TEST_POSTGRES``.
``tools/tests/test_qualify_local_preview.py`` parses the test sources and
fails when an ignored test is neither registered here (or in the gate's own
native PostgreSQL group) nor listed in ``DEDICATED`` or ``CHILD_ENTRIES``, or
when a registered test reads an environment variable the gate does not set.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Case:
    target: str
    test: str
    databases: tuple[tuple[str, str], ...]
    # Restore a custom-format dump of this database into the first database.
    restore_from: str = ""
    # Hard-kill and restart the server (with retained data) before this case.
    restart: bool = False
    # Fresh loopback TCP fixture: environment key suffix and extra databases.
    loopback: str = ""
    loopback_databases: tuple[str, ...] = ()
    # Full environment variable that receives a fresh private empty directory.
    scratch: str = ""
    # Extra plain databases the test opens by name.
    extra_databases: tuple[str, ...] = ()
    # Continue the database(s) of an earlier case instead of a fresh one.
    continues: bool = False
    # Variables that receive the socket directory, and full-name DSN variables.
    socket_dirs: tuple[str, ...] = ()
    dsns: tuple[tuple[str, str], ...] = ()
    # Run on a separate fresh server: the test owns the `postgres` database.
    fresh_server: bool = False
    # Cargo selection for tests outside flow-store-postgres/tests, and the
    # source file whose module tree defines the test (for the inventory test).
    package: str = "flow-store-postgres"
    harness: str = ""
    features: str = "unix-control"
    source: str = ""


def case(target, test, db=None, *, key="", **options):
    leaf = test.rsplit("::", 1)[-1]
    return Case(target, test, ((key, db or f"t_{leaf}"[:63]),) if db is not False else (), **options)


def keyed(target, test, continues=False, **keys):
    return Case(target, test, tuple((key, db) for key, db in keys.items()), continues=continues)


LOCAL = "local_preview_postgres"
CONSUMPTION = "protected_consumption_postgres"
REPEAT = "deliberate_repeat::"

# One tmpfs-backed server; every case owns fresh databases.
SOCKET = (
    keyed(LOCAL, "atomic_plan::competing_initial_plans_and_read_visibility",
          PREVIEW_PLAN_RACE="preview_plan_race"),
    keyed(LOCAL, "atomic_plan::rerun_selection_expands_without_resetting_source",
          PREVIEW_RERUN_SELECTION="preview_rerun_selection"),
    keyed(LOCAL, "configured_placement::configured_runtime_pins_refuse_mismatch_and_explain_both_directions",
          RUNTIME_PINS="preview_runtime_pins"),
    keyed(LOCAL, "configured_placement::owned_domain::owned_object_domain_accepts_verified_bytes_once_across_retained_handoff",
          OWNED_OBJECTS="preview_owned_objects"),
    keyed(LOCAL, "configured_placement::owned_domain::owned_scalar_domains_arbitrate_drain_and_preserve_attempt_fences",
          OWNED_DOMAIN="preview_owned_domain"),
    keyed(LOCAL, "configured_placement::owned_domain::retained_active_handoff_keeps_claims_and_fences_the_stale_owner",
          OWNED_RETAIN="preview_owned_retain"),
    keyed(LOCAL, "configured_placement::object_checkpoint::placed_object_checkpoint_reenters_with_exact_inputs",
          OBJECT_CHECKPOINT="preview_object_checkpoint"),
    keyed(LOCAL, "configured_placement::object_checkpoint::placed_object_checkpoint_holds_by_default_and_bounds_reentry",
          OBJECT_CHECKPOINT_HOLD="preview_object_checkpoint_hold",
          OBJECT_CHECKPOINT_FIRST="preview_object_checkpoint_first",
          OBJECT_CHECKPOINT_CEILING="preview_object_checkpoint_ceiling"),
    case(LOCAL, "configured_placement::placed_scalar_checks_selected_task_before_admission",
         "preview_selected_placement"),
    keyed(LOCAL, "waiting_checkpoint_cut_activates_and_refences_its_continuation",
          WAITING_CHECKPOINT="preview_waiting_checkpoint",
          WAITING_CHECKPOINT_CUTOFF="preview_waiting_checkpoint_cutoff"),
    keyed(LOCAL, "checkpoint_reentry_holds_first_segment_and_last_epoch",
          CHECKPOINT_FIRST="preview_checkpoint_first",
          CHECKPOINT_CEILING="preview_checkpoint_ceiling"),
    keyed(LOCAL, "checkpoint_root_reenters_after_lost_continuation",
          CHECKPOINT_REENTRY="preview_checkpoint_reentry"),
    keyed(LOCAL, "reentered_checkpoint_cuts_restore_and_activate",
          REENTRY_SETTLED_RESTORE="preview_reentry_settled_restore",
          REENTRY_WAITING_RESTORE="preview_reentry_waiting_restore"),
    keyed(LOCAL, "extended_retry_spends_pinned_budget_with_backoff",
          PREVIEW_EXTENDED_RETRY="preview_extended_retry"),
    keyed(LOCAL, "local_preview_named_cancellation_arbitrates_and_reopens",
          PREVIEW_CANCEL="preview_cancel"),
    keyed(LOCAL, "local_preview_refuses_existing_native_namespace_without_repurposing",
          PREVIEW_OTHER="preview_other"),
    # Creates its own databases through this maintenance connection.
    keyed(LOCAL, "local_preview_run_cancellation_keeps_each_task_winner",
          PREVIEW_RUN_CANCEL="preview_run_cancel"),
    keyed(LOCAL, "local_preview_check_constraints_deparse_to_a_fixed_point",
          PREVIEW_DEPARSE="preview_deparse"),
    keyed(LOCAL, "local_preview_ten_thousand_task_plan_pages_and_records_budgets",
          PREVIEW_SCALE="preview_scale"),
    keyed(LOCAL, "owned_exchange_round_trips_and_format_reverification",
          EXCHANGE="preview_exchange"),
    keyed(LOCAL, "preview_once_scopes_hold_on_loss_without_repeat", PREVIEW_ONCE="preview_once"),
    keyed(LOCAL, "scalar_cutoff_fences_native_completion_and_renewal",
          SCALAR_CUTOFF="preview_scalar_cutoff"),
    keyed("preview_once_resolution_postgres",
          "preview_once_holds_reconcile_and_adopt_one_deliberate_replacement",
          PREVIEW_ONCE_RESOLUTION="preview_once_resolution"),
    keyed("preview_once_resolution_postgres",
          "preview_once_run_cancellation_and_repeat_exclude_each_other",
          PREVIEW_ONCE_CANCEL_FIRST="preview_once_cancel_first",
          PREVIEW_ONCE_REPEAT_FIRST="preview_once_repeat_first"),
    keyed("schedule_occurrences_postgres", "stock_schedule_and_manual_share_one_source_position",
          STOCK_SCHEDULE="stock_schedule"),
    keyed("schedule_occurrences_postgres", "explicit_wake_and_exact_continuation_postgres",
          SCHEDULE_WAKE="schedule_wake"),
    keyed("schedule_occurrences_postgres", "restart_discovers_verified_pending_schedule_pages",
          SCHEDULE_DISCOVERY="schedule_discovery"),
    keyed("schedule_occurrences_postgres", "ordinary_pending_skips_schedules_before_limit",
          SCHEDULE_PENDING="schedule_pending"),
    keyed("schedule_occurrences_postgres", "scheduled_restore_validates_order_and_preserves_slot",
          SCHEDULE_RESTORE="schedule_restore"),
    keyed("schedule_occurrences_postgres", "scheduled_admission_contends_and_releases_only_on_settlement",
          SCHEDULE_ADMISSION="schedule_admission"),
    keyed("schedule_occurrences_postgres", "schedule_wakes_race_and_leave_a_bounded_backlog",
          SCHEDULE="schedule_wakes"),
    # Reopens the store the wake race left behind.
    keyed("schedule_occurrences_postgres", "schedule_restarts_replays_and_finishes_without_runnable_work",
          continues=True, SCHEDULE="schedule_wakes"),
    keyed("ordinary_object_schedule_postgres",
          "object_join_bootstraps_with_its_rules_and_settles_on_object_outcomes",
          OBJECT_JOIN="object_join"),
    keyed("ordinary_object_schedule_postgres",
          "object_cutoff_bounds_admission_lease_and_managed_acceptance",
          OBJECT_DEADLINE="object_deadline"),
    keyed("ordinary_object_schedule_postgres",
          "object_joins_cutoffs_and_retried_producers_share_one_plan",
          OBJECT_SCHEDULE_RETRY="object_schedule_retry"),
    keyed("ordinary_object_schedule_postgres",
          "linked_object_rerun_pins_accepted_epoch_and_retries_atomically",
          OBJECT_LINKED_RETRY_SOURCE="object_linked_retry_source",
          OBJECT_LINKED_RETRY_TARGET="object_linked_retry_target"),
    keyed("ordinary_assets_postgres",
          "asset_tasks_record_required_subset_and_checks_beside_object_passing",
          ORDINARY_ASSETS="ordinary_assets"),
    keyed("ordinary_assets_postgres",
          "local_bytes_plan_accepts_asset_tasks_and_refuses_unsupported_pins",
          ORDINARY_ASSET_BYTES="ordinary_asset_bytes"),
    case("catalog_workspace_postgres", "workspace_source_reads_every_run_and_retained_predecessors_once"),
    keyed("lifecycle_postgres", "transitions_record_instants_hosts_failures_and_restore_checks", LIFECYCLE="lifecycle"),
    case("outbox_postgres", "outbox_commit_order_and_rollback"),
    keyed("outbox_postgres", "history_ack::history_ack_replays_after_commit_reply_loss",
          HISTORY_ACK="history_ack"),
    case("renewal_ack_postgres", "committed_renewal_can_outlive_client_ack_budget", False,
         loopback="RENEWAL_ADDR"),
    case("renewal_ack_postgres", "committed_acceptance_recovers_exact_original_after_reply_loss",
         False, loopback="RENEWAL_ADDR", loopback_databases=("acceptance_ack",)),
    case("placement_postgres", "accepted_placement_and_policy_edit_races"),
    case("placement_postgres", "route_claim::route_change_and_capability_exclusion_at_claim"),
    keyed("placement_postgres", "same_slot_replacement_preserves_exact_native_authority",
          WORKER_REPLACEMENT="placement_replacement"),
    case("approved_runs_postgres", "approved_runs_admit_only_under_a_current_exact_approval"),
    case("backend_loss_postgres", "lost_worker_session_cannot_publish_or_dispatch_again"),
    case("cancellation_postgres", "cancellation_and_completion_arbitrate_on_the_invocation"),
    case("catalog_task_postgres", "exact_catalog_task_waits_then_replays_under_intent_lock"),
    case("checkpoint_postgres", "checkpoint_races_rollback_and_exact_replay"),
    case("grouped_order_postgres",
         "grouped_order_waits_across_connections_and_reconciles_only_the_original_group"),
    case("grouped_order_postgres",
         "grouped_scope_after_completed_empty_gates_first_group_by_its_predicate"),
    case("grouped_order_postgres", "ordered_declaration_refusals_are_classified_before_any_write"),
    case("native_worker_postgres", "join_running_workers"),
    case("no_repeat_recovery_postgres",
         "placed_protected_claims_obey_placement_and_keep_holds_across_policy_changes"),
    case("no_repeat_recovery_postgres",
         "worker_route_and_regroup_changes_keep_protected_admission_and_holds"),
    case("once_admission_postgres", "seed_once_restore_source", "once_source"),
    case("once_admission_postgres", "restore_retains_once_admission", "once_restored",
         restore_from="once_source"),
    case("gated_once_postgres", "seed_gated_once_restore_source", "gated_once_source"),
    case("gated_once_postgres", "restore_retains_gated_once_admission_and_seal",
         "gated_once_restored", restore_from="gated_once_source"),
    case("once_only_cases_postgres",
         "completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy"),
    case("once_only_cases_postgres",
         "exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate"),
    case("once_only_cases_postgres",
         "exclusion_release_race_and_inactive_restore_keep_one_decision"),
    case("once_recovery_postgres", "gated_once_discovery_pages"),
    case("once_recovery_postgres", "once_replacement_runtime_requires_fresh_acknowledgments"),
    case("once_recovery_postgres", "peer_once_operator_records_only_exact_audit"),
    case("once_recovery_postgres", "planned_gated_once_pins_and_predecessors"),
    case("once_recovery_postgres", "planned_gated_once_runtime_requires_fresh_acknowledgments"),
    case("once_recovery_postgres", "seed_once_recovery_restore_source", "once_recovery_source"),
    case("once_recovery_postgres", "restore_retains_once_recovery_audits",
         "once_recovery_restored", restore_from="once_recovery_source"),
    case("owned_orders_capture_postgres",
         "owned_orders_completion_requires_the_original_source_position_and_route"),
    case("physical_binding_postgres",
         "active_backup_restores_inactive_and_refuses_surviving_authority"),
    case("physical_binding_postgres", "recreated_deployment_table_in_place_is_inactive"),
    case("predecessors_postgres", "bounded_ready_sweep_revisits_newly_unblocked_work"),
    case("predecessors_postgres", "ordinary_scalar_bundles_feed_exact_predecessor_results"),
    case("predecessors_postgres", "required_success_uses_only_committed_same_revision_evidence"),
    case("protected_postgres", "admission_race_regrouping_loss_and_rollback", "protected_source"),
    case("protected_postgres", "restore_retains_admission_and_hold", "protected_restored",
         restore_from="protected_source"),
    case("protected_postgres", "resource_hold_survives_live_worker_lease_loss"),
    case("protected_postgres", "hold_inspection_pages_reservations_without_resolving"),
    case("protected_postgres", "assessed_release_races_and_rolls_back_without_enabling_repeat",
         "release_source"),
    case("protected_postgres", "restore_validates_assessed_release_history", "release_restored",
         restore_from="release_source"),
    case(CONSUMPTION, "exact_protected_consumption_accepts_only_verified_success",
         "consumption_source"),
    case(CONSUMPTION, "restore_binds_protected_consumption_to_confirmation",
         "consumption_restored", restore_from="consumption_source"),
    case(CONSUMPTION, "gated_route_reservation_is_atomic_and_does_not_grant_dispatch",
         "gated_reservation"),
    case(CONSUMPTION, "seal_history_survives_postgres_restore", "gated_restored",
         restore_from="gated_reservation"),
    case(CONSUMPTION, "seal_port_refuses_authorized_gate_and_conflicting_seal_before_any_write"),
    case(CONSUMPTION, "gated_runtime_requires_fresh_postgres_acknowledgement"),
    case(CONSUMPTION, "pending_protected_claim_arbitrates_with_confirmation_on_progress_scope"),
    case(CONSUMPTION, "reconciliation_rechecks_holds_and_rolls_back_or_accepts_once",
         "reconciliation_source"),
    case(CONSUMPTION, "reconciliation_restore_preserves_audit_and_original_attempt",
         "reconciliation_restored", restore_from="reconciliation_source"),
    case(CONSUMPTION, f"{REPEAT}postgres_audit_is_atomic_and_arbitrates_with_reconciliation",
         "repeat_source"),
    case(CONSUMPTION, f"{REPEAT}postgres_restore_reads_repeat_audit_without_admission",
         "repeat_restored", restore_from="repeat_source"),
    case(CONSUMPTION, f"{REPEAT}reservation::postgres_repeat_reservation_is_atomic_and_one_shot",
         "repeat_use_source"),
    case(CONSUMPTION, f"{REPEAT}reservation::postgres_restore_preserves_spent_repeat",
         "repeat_use_restored", restore_from="repeat_use_source"),
    case(CONSUMPTION, f"{REPEAT}held_resolution::postgres_held_resolution_rolls_back_and_arbitrates",
         "held_resolution_source"),
    case(CONSUMPTION, f"{REPEAT}held_resolution::postgres_restore_retains_held_resolution_history",
         "held_resolution_restored", restore_from="held_resolution_source"),
    # The seed process exits before the cut; nothing is routed to the clone.
    case("restore_postgres", "seed_restore_source", "restore_source"),
    case("restore_postgres", "stage_verify_and_activate_dump", "restore_target",
         restore_from="restore_source"),
    case("stable_partition_once_postgres",
         "stable_partition_once_guard_survives_membership_successor"),
    case("trigger_delivery_postgres", "trigger_delivery_races_and_recovers_after_dispatcher_exit"),
    case("trigger_postgres", "trigger_contenders_of_one_revision_advance_it_once"),
    case("version_check_gate_postgres", "r32_s08_requires_an_exact_accepted_version_pass"),
    case("write_scope_postgres", "declared_overlap_arbitrates_without_blocking_other_assets"),
    case("write_scope_postgres", "ordinary_compaction_and_ingestion_share_resource_admission"),
    case("regroup_cases_postgres", "completed_b1_regrouped_with_b2_is_refused_and_b2_proceeds"),
    # The execution-kernel store (flow_store_postgres::v2): conformance, format
    # and guards, races with pause points, a COMMIT lost on the wire (through
    # a TCP relay) and the per-command exchange budget.
    *(
        case("v2_postgres", test)
        for test in (
            "postgres_store_passes_every_conformance_case",
            "only_the_v2_marker_opens_and_the_rendered_schema_guards_itself",
            "claims_race_on_the_invocation_lock_and_discovery_skips_locked_rows",
            "claim_and_cancellation_have_one_winner",
            "completion_and_expiry_recovery_have_one_winner",
            "concurrent_identical_completions_accept_once_and_replay_the_receipt",
            "two_predecessors_completing_together_make_their_dependant_ready",
            "a_lost_session_reconnects_and_the_same_engine_decides_its_unknown_commit",
            "commit_lost_on_the_wire_is_unknown_and_resolved_by_lookup",
            "exchanges_and_latency_per_command_stay_within_the_claim_budget",
            "postgres_store_never_duplicates_an_effect_across_the_fault_corpus",
            "overlapping_scope_claims_have_one_winner_and_never_wait_on_the_scope",
            "resolutions_serialize_with_claims_and_with_each_other",
            "claims_and_placement_writes_have_one_transactional_order",
            "postgres_store_passes_every_publication_fault_case",
            "postgres_runs_the_artifact_journey_on_local_and_s3_stores",
        )
    ),
    # The shared v2 reader and history export over event_outbox.
    *(
        case("v2_read_postgres", test)
        for test in (
            "postgres_store_passes_every_reader_conformance_case",
            "engine_history_on_postgres_replays_a_lost_acknowledgement",
            "an_exporter_never_skips_an_event_committed_after_a_later_one",
        )
    ),
)

# A persistent server: acknowledged state must survive one hard server restart.
RESTART = (
    case("real_postgres", "races_recovery_and_replay_on_postgres", "real_restart"),
    case("trigger_postgres", "trigger_races_discovery_and_rollback", "trigger_restart"),
    case("once_only_cases_postgres",
         "lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it", "once_lease_restart"),
    case("regroup_cases_postgres", "held_b1_regrouped_with_b2_is_refused_while_held",
         "regroup_restart"),
    case("real_postgres", "acknowledged_decisions_after_restart", "real_restart", restart=True, continues=True),
    case("trigger_postgres", "acknowledged_trigger_intents_after_restart", "trigger_restart", continues=True),
    case("once_only_cases_postgres", "lease_loss_held_scope_survives_server_restart",
         "once_lease_restart", continues=True),
    case("regroup_cases_postgres", "held_regroup_survives_restart_and_assessed_release",
         "regroup_restart", continues=True),
)

ORDERED_SCRATCH = "RUSTFLOW_TEST_ORDERED_SCRATCH"
# Each MinIO case also receives RUSTFLOW_TEST_MINIO from one versioned fixture.
MINIO = (
    case("s3_bundle_postgres", "exact_s3_version_is_accepted_with_the_fenced_result",
         "native_s3_result", extra_databases=("native_fixture_destination",)),
    case("s3_bundle_postgres", "s3_materializations_survive_inactive_restore",
         "native_s3_restored", restore_from="native_s3_result"),
    case("s3_bundle_postgres",
         "ordered_capture::strict_order_checks_scoped_confirmation_and_native_write_anchors",
         "ordered_strict", scratch=ORDERED_SCRATCH),
    case("s3_bundle_postgres",
         "ordered_capture::ordered_completed_empty::completed_empty_day_gates_strict_delivery_by_configured_predicate",
         "ordered_completed_empty", scratch=ORDERED_SCRATCH),
    keyed("ordinary_object_schedule_postgres",
          "configured_s3_schedule_accepts_only_the_retried_attempts_exact_version",
          OBJECT_SCHEDULE_S3="object_schedule_s3"),
)

# Ignored tests that need provisioning this gate does not own. Each names the
# maintained driver that does; the inventory test refuses unknown omissions.
_INSTALLED_PROBE = (
    "probe run by an installed journey with --stale-fence-probe after it stages "
    "the copy (tests/installed/ordinary_recovery.py, ordinary_restore_activation.py, "
    "ordinary_postgres_owned_domains.py)"
)
DEDICATED = {
    f"{LOCAL}::activated_copy_refuses_live_source_authority": _INSTALLED_PROBE,
    f"{LOCAL}::activated_object_copy_refuses_original_workers": _INSTALLED_PROBE,
    f"{LOCAL}::restored_live_backup_refuses_original_authority": _INSTALLED_PROBE,
    f"{LOCAL}::configured_placement::owned_domain::inactive_owned_copy_refuses_original_worker":
        _INSTALLED_PROBE,
    "placement_postgres::retained_entry::independently_provisioned_retained_placement_is_a_read_only_point_query":
        "peer-mapped roles and a source-built example: tests/postgres_retained_placement_fixture.sh",
    "provider_fenced_postgres::supervised_provider_fenced_postgres":
        "Linux user/network namespaces and provisioned Botocore: tools/tests/native_provider_fenced.py",
    "rust_tls_startup::authenticated_native_startup":
        "feature remote-pg-startup and a TLS server: tests/postgres_rust_transport_fixture.sh",
    "rust_tls_startup::refuses_real_tls_disabled_listener":
        "feature remote-pg-startup and a TLS server: tests/postgres_rust_transport_fixture.sh",
    "s3_bundle_postgres::ordered_capture::ordered_s3_handoff::private_ordered_s3_handoff_uses_original_version_and_does_not_redispatch":
        "two separately provisioned hosts: tests/support/run-ordered-s3-handoff.sh",
}

# Subprocess entry points: their parent test sets the marker and runs them.
CHILD_ENTRIES = {
    "native_worker_postgres::postgres_worker_process": "RUSTFLOW_TEST_POSTGRES_WORKER_LEASE",
    "protected_postgres::old_resource_worker_process": "RUSTFLOW_TEST_POSTGRES_RESOURCE_WORKER",
    "trigger_delivery_postgres::subprocess_exits_after_create_before_ack":
        "RUSTFLOW_TEST_POSTGRES_TRIGGER_DELIVERY_CHILD",
    "provider_fenced_postgres::fenced_native_caller": "",
}

# Read with an absent-is-supported fallback; the gate leaves them unset.
OPTIONAL_ENV = {
    # An S3 store configuration adds the S3 half of the artifact journey; the
    # local content-addressed half always runs.
    "RUSTFLOW_TEST_S3": "crates/flow-artifacts (conformance::s3_fixture)",
    # The restore-operator driver supplies an installed `flow` and profile.
    "RUSTFLOW_TEST_RESTORE_COMMAND": "tools/test-native-postgres-restore-operator.sh",
    "RUSTFLOW_TEST_RESTORE_PROFILE": "tools/test-native-postgres-restore-operator.sh",
    # The lease tests default to the fresh server's `postgres` database.
    "RUSTFLOW_TEST_POSTGRES_SCALAR_DATABASE": "default: postgres",
    # An alternative socket directory; the gate's socket file is the fallback.
    "M402_ISOLATED_PG_SOCKET": "RUSTFLOW_TEST_POSTGRES_SOCKET fallback",
    # Adds the installed operator comparison when an installed `flow` is given.
    "CATALOG_CHECK_INSTALLED_FLOW": "installed-wheel lane only",
}


# Ignored library and flow-cli tests that need only the socket fixture. Each
# names the source file whose module tree holds it.
OWNED = "crates/flow-store-postgres/src/owned_control/tests.rs"
CATALOG = "crates/flow-store-postgres/src/catalog_read.rs"
LOCAL_BIN = "crates/flow-cli/src/bin/local_preview"
INVENTORY = f"{LOCAL_BIN}/recovery/prepared_ordinary/inventory_tests.rs"


def library(test, source, **options):
    return Case("", test, (), harness="--lib", features="unix-control-test",
                source=source, **options)


def local_bin(test, source, **options):
    return Case("", test, (), package="flow-cli", harness="--bin flow-local", features="",
                source=source, **options)


LIBRARY = (
    library("owned_control::tests::native_claim_acknowledges_decisions_and_bounds_lock_wait",
            OWNED, fresh_server=True, socket_dirs=("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR",)),
    library("owned_control::tests::native_renewal_ack_then_retire_after_withheld_commit",
            OWNED, fresh_server=True, socket_dirs=("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR",)),
    library("owned_control::tests::acceptance_tests::exact_completion_ack_loss_and_lock_wait",
            "crates/flow-store-postgres/src/owned_control/tests/acceptance_tests.rs",
            fresh_server=True, socket_dirs=("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR",)),
    library("catalog_read::tests::catalog_postgres_exact_invocation_recovery_evidence", CATALOG,
            socket_dirs=("CATALOG_PG_SOCKET",), extra_databases=("catalog_holds",)),
    library("catalog_read::tests::catalog_postgres_pins_acceptance_and_reads_exact_materialization",
            CATALOG, socket_dirs=("CATALOG_PG_SOCKET",), scratch="CATALOG_PG_CAS",
            extra_databases=("catalog_tasks", "catalog_assets")),
    library("catalog_read::checked::fixture::catalog_postgres_exact_version_check_parity",
            "crates/flow-store-postgres/src/catalog_read/checked/fixture.rs",
            socket_dirs=("CATALOG_CHECK_PG_SOCKET",), extra_databases=("catalog_checks",)),
    *(
        local_bin(f"runner::lease::postgres::tests::{test}", f"{LOCAL_BIN}/lease/postgres/tests.rs",
                  fresh_server=True, socket_dirs=("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR",))
        for test in (
            "reuses_reserved_owners_for_scalar_attempts_and_resolves_only_exact_ack",
            "supervises_native_ack_loss_and_stale",
            "opted_in_owners_survive_stale_refusal_and_lost_body",
        )
    ),
    # Creates and drops its own destination databases and roles.
    local_bin(
        "runner::inbox_delivery::workspace::ordinary::postgres::ordered::remote_postgres::tests::"
        "lost_commit_reply_reattaches_by_operation_and_never_duplicates",
        f"{LOCAL_BIN}/ordinary_capture/remote_postgres_tests.rs",
        dsns=(("RUSTFLOW_TEST_DESTINATION_POSTGRES", "postgres"),),
    ),
    # The execution engine's CLI surface on the PostgreSQL v2 store.
    local_bin(
        "runner::engine::tests::postgres_engine_surface_submits_lists_inspects_explains_cancels_and_executes",
        f"{LOCAL_BIN}/engine_tests.rs",
        dsns=(("RUSTFLOW_TEST_ENGINE_POSTGRES", "engine_surface"),),
    ),
    *(
        local_bin(f"runner::recovery::prepared_ordinary::inventory::tests::{test}", INVENTORY,
                  fresh_server=True, socket_dirs=("RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR",))
        for test in (
            "postgres_owned_claim_inventory_native_acceptance",
            "postgres_inventory_race_reopen_and_native_receipt",
            "postgres_inventory_withheld_publication_ack_never_sends_acceptance",
            # These create their own login roles. The gate's server trusts local
            # connections; the documented peer/SCRAM fixture remains stricter.
            "postgres_inventory_operation_bound_roles",
            "postgres_inventory_operation_bound_roles_lost_ack",
            "postgres_inventory_reconcile_retirement_ack_loss",
            "postgres_inventory_allocation_lost_before_commit",
            "postgres_inventory_allocation_lost_after_commit",
        )
    ),
    # Each creates its own uniquely named databases through the socket.
    *(
        Case("", test, (), package="flow-cli", harness="--test exclusion_release", features="",
             source="crates/flow-cli/tests/exclusion_release.rs", socket_dirs=("RECOVERY_PG_SOCKET",))
        for test in (
            "postgres_exclusion_release_preserves_once_and_operation_admission",
            "postgres_deliberate_repeat_runs_one_explicit_replacement",
        )
    ),
    # The worker loop (flow_runtime::exec) over the execution-kernel store:
    # the shared cases, and a worker process killed in the middle of its tasks.
    *(
        Case("", test, (("", f"t_{test}"[:63]),), package="flow-runtime",
             harness="--test exec_postgres", features="",
             source="crates/flow-runtime/tests/exec_postgres.rs")
        for test in (
            "worker_loop_passes_every_case_on_postgres",
            "a_killed_worker_process_is_resumed_without_rerunning_successes_on_postgres",
        )
    ),
    # crates/flow-runtime/tests/exec_postgres_tls.rs needs a verified-TLS
    # server and runs under tests/postgres_shared_deployment_fixture.sh.
)
