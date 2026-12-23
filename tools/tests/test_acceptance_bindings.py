"""Acceptance bindings describe checks; catalog inspection never executes them."""
import json
import unittest

from test_maintained_contracts import ACCEPTANCE, ROOT, CatalogFixture, WORK_ITEMS, command


class AcceptanceBindings(CatalogFixture):
    def test_null_binding_needs_no_compatibility_inputs(self):
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['route_counts'], {'NO_CURRENT_BINDING': 2})
        self.assertFalse((self.root / 'tests/fixtures/compatibility').exists())

    def test_binding_is_preserved_without_running_or_qualifying_it(self):
        marker = self.root / 'should-not-exist'
        binding = {
            'command': f'touch {marker}',
            'covers': 'Checks the current CASE-A result and failure oracle.',
            'limitations': 'Does not exercise a remote worker.',
            'inputs': 'A temporary workspace with current-format artifacts.',
        }
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(current_binding=binding))
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['route_counts'],
                         {'CURRENT_CHECK': 1, 'NO_CURRENT_BINDING': 1})
        result = command(self.root, 'task', 'BUILD', '--tests')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['acceptance_rows'][0]['current_binding'], binding)
        self.assertEqual(report['acceptance_rows'][0]['verification_status'], 'NOT_RUN')
        self.assertEqual(report['product_qualification'], 'NOT_RUN')
        self.assertFalse(marker.exists())

    def test_binding_requires_command_coverage_and_limits(self):
        valid = {'command': 'python -m unittest current_case', 'covers': 'CASE-A',
                 'limitations': 'Only the selected in-process case.'}
        for binding, error in (
            ({**valid, 'inputs': ''}, 'Missing contract text'),
            ({**valid, 'command': ''}, 'Missing contract text'),
            ({**valid, 'covers': ''}, 'Missing contract text'),
            ({**valid, 'limitations': ''}, 'Missing contract text'),
            ({**valid, 'scope': 'EXACT_COMPATIBILITY'}, 'Unsupported current catalog fields'),
            ({'command': 'python -m unittest current_case'}, 'Missing current catalog fields'),
            ('python3 old-recorder.py', 'Missing current catalog fields'),
        ):
            with self.subTest(binding=binding):
                self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(current_binding=binding))
                self.assert_refuses(error)

    def test_binding_without_optional_inputs_is_supported(self):
        binding = {'command': 'python -m unittest current_case', 'covers': 'CASE-A',
                   'limitations': 'Only the selected in-process case.'}
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(current_binding=binding))
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_historical_reader_replay_cannot_be_a_current_binding(self):
        for flag in ('--compatibility', '--historical'):
            with self.subTest(flag=flag):
                binding = {'command': 'python3 -B tools/project.py test-tools ' + flag,
                           'covers': 'An old reader fixture.',
                           'limitations': 'Historical evidence only.'}
                self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(current_binding=binding))
                self.assert_refuses('Historical replay is not a current acceptance binding')

    def test_invalid_status_is_not_reported_as_verification(self):
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(verification_status='APPROVED_BY_CATALOG'))
        self.assert_refuses('verification status')

    def test_later_statuses_do_not_turn_structural_lookup_into_qualification(self):
        self.mutate(WORK_ITEMS, lambda d: d['tasks'][0].update(implementation_status='IN_PROGRESS'))
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(verification_status='BLOCKED'))
        result = command(self.root, 'task', 'BUILD', '--tests')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['contract']['implementation_status'], 'IN_PROGRESS')
        self.assertEqual(report['acceptance_rows'][0]['verification_status'], 'BLOCKED')
        self.assertEqual(report['product_qualification'], 'NOT_RUN')


class PublicScheduleBinding(unittest.TestCase):
    def test_task_report_selects_exact_automation_routes(self):
        result = command(ROOT, 'task', 'R32-M4-05', '--tests')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['product_qualification'], 'NOT_RUN')

        registered = {row['acceptance_id']: row['current_binding']
                      for row in report['acceptance_rows']}
        trigger_selector = 'catalog_trigger_recovers_after_accept_and_run_commit_without_reply'
        trigger_source = ROOT / 'crates/flow-store/src/native_task/trigger/journey.rs'
        self.assertIn(f'fn {trigger_selector}()', trigger_source.read_text())
        for acceptance_id in ('R32-P10', 'R32-P11'):
            with self.subTest(acceptance_id=acceptance_id):
                self.assertEqual(
                    registered[acceptance_id]['command'],
                    f'cargo test --locked --offline -p flow-store --lib {trigger_selector} '
                    '-- --test-threads=1 && python3 -B tests/installed/ordinary_sensor_atomic.py "$wheel"',
                )
        target = ROOT / 'crates/flow-cli/tests/schedule_operator.rs'
        source = target.read_text()
        manual = 'wheel_installed_public_manual_schedule_handoff'
        timer = 'wheel_installed_schedule_timer_restart'
        installed_flow = 'RF_M405_INSTALLED_FLOW="${FLOW:?set FLOW to the exact wheel-installed console script}" '
        mapped_ordered_load = (
            'unshare --user --map-root-user --map-auto --mount --propagation private '
            '--pid --fork --kill-child --net -- python3 -B -m tools.tests.orders_merge_split_roles '
            '"$fixture" "$installed_merge"'
        )
        for acceptance_id, case, setup, jobs in (
            ('R32-E', manual, installed_flow, 2),
            ('R32-S16', timer, installed_flow, 1),
        ):
            with self.subTest(acceptance_id=acceptance_id):
                binding = registered[acceptance_id]
                # Verify the exact ignored selector still exists.
                self.assertRegex(source, rf'#\[ignore = "[^"]+"\]\s+fn {case}\(\)')
                expected = (
                    f'{setup}cargo test --locked --offline -j {jobs} '
                    f'-p flow-cli --test schedule_operator {case} -- --ignored --exact'
                )
                if acceptance_id == 'R32-E':
                    daily_source = target.with_suffix('') / 'ordinary_catchup.rs'
                    capture_source = target.with_suffix('') / 'installed_public_batch_capture.rs'
                    capture_backfill = 'wheel_installed_schedule_backfill_'
                    for suffix in ('batch_then_empty', 'capture_cancel_and_restore'):
                        self.assertRegex(
                            capture_source.read_text(),
                            rf'#\[ignore = "[^"]+"\]\s+fn {capture_backfill}{suffix}\(\)',
                        )
                    for name in (
                        'catchup_preserves_request_order_and_holds',
                        'evaluation_only_replays_and_launches',
                        'pending_recovers_selectors_after_reply_loss',
                        'skip_competes_with_admission',
                        'skip_preserves_original_and_drains',
                        'backfill_cancel_competes_with_launch',
                        'backfill_cancel_rolls_back_conflicts_and_replays',
                    ):
                        self.assertRegex(
                            daily_source.read_text(),
                            rf'#\[ignore = "[^"]+"\]\s+fn wheel_installed_ordinary_daily_{name}\(\)',
                        )
                    for name in (
                        'retains_only_its_weekday_and_drains_in_order',
                        'proves_gap_fold_and_cutoff',
                    ):
                        self.assertRegex(
                            daily_source.read_text(),
                            rf'#\[ignore = "[^"]+"\]\s+fn wheel_installed_ordinary_weekly_{name}\(\)',
                        )
                    for name in (
                        'uses_real_dates_and_replays_original_dispositions',
                        'proves_gap_fold_and_cutoff',
                        'drains_a_multi_month_registration',
                    ):
                        self.assertRegex(
                            daily_source.read_text(),
                            rf'#\[ignore = "[^"]+"\]\s+fn wheel_installed_ordinary_monthly_{name}\(\)',
                        )
                    hourly_source = target.with_suffix('') / 'ordinary_hourly.rs'
                    for name in (
                        'drains_original_pinned_occurrences',
                        'refuses_dst_calendar_before_acceptance',
                        'civil_gap_tie_restarts_and_drains_original_queue',
                        'civil_fold_retains_only_the_first_instant',
                        'civil_backfill_cancel_preserves_unselected_hour',
                    ):
                        self.assertRegex(
                            hourly_source.read_text(),
                            rf'#\[ignore = "[^"]+"\]\s+fn wheel_installed_ordinary_hourly_{name}\(\)',
                        )
                    expected += (
                        ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 2 '
                        '-p flow-cli --test schedule_operator wheel_installed_ordinary_daily -- --ignored'
                         ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 2 '
                         '-p flow-cli --test schedule_operator wheel_installed_ordinary_weekly -- --ignored'
                         ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 2 '
                         '-p flow-cli --test schedule_operator wheel_installed_ordinary_monthly -- --ignored'
                        ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 2 '
                        '-p flow-cli --test schedule_operator wheel_installed_ordinary_hourly -- --ignored'
                        ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 2 '
                        f'-p flow-cli --test schedule_operator installed_public_batch_capture::{capture_backfill} '
                        '-- --ignored'
                        f' && {mapped_ordered_load} --ordered-sensor "$installed_flow_local"'
                        f' && {mapped_ordered_load} --cross-run-sensor-static '
                        '"$installed_flow_local" "$detached"'
                        f' && {mapped_ordered_load} --ordered-sensor-race '
                        '"$installed_flow_local" "$installed_python"'
                        ' && TMPDIR=/tmp/opencode python3.14 -E -s -B '
                        'tests/installed/automation_independent_hosts.py "$wheel" '
                        '--image postgres:16.4 --out "$evidence_dir"'
                        ' && TMPDIR=/tmp/opencode python3.14 -B '
                        'tests/installed/daily_backfill_large_resume.py "$wheel"'
                        ' && TMPDIR=/tmp/opencode python3.14 -B '
                        'tests/installed/daily_backfill_campaign.py "$wheel" --stage-restart'
                    )
                    for journey in ('automation_independent_hosts', 'daily_backfill_large_resume'):
                        self.assertTrue((ROOT / 'tests/installed' / f'{journey}.py').is_file())
                if acceptance_id == 'R32-S16':
                    catchup = 'wheel_installed_ordinary_daily_catchup_preserves_request_order_and_holds'
                    missed_policy = 'wheel_installed_missed_tick_policy_across_fall_fold'
                    lost_reply = 'wheel_installed_timer_launches_original_daily_root_once'
                    catchup_source = target.with_suffix('') / 'ordinary_catchup.rs'
                    self.assertRegex(catchup_source.read_text(), rf'#\[ignore = "[^"]+"\]\s+fn {catchup}\(\)')
                    self.assertRegex(catchup_source.read_text(), rf'#\[ignore = "[^"]+"\]\s+fn {missed_policy}\(\)')
                    self.assertRegex(source, rf'#\[ignore = "[^"]+"\]\s+fn {lost_reply}\(\)')
                    expected += (
                        ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 1 '
                        f'-p flow-cli --test schedule_operator {lost_reply} -- --ignored --exact'
                        ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 1 '
                        f'-p flow-cli --test schedule_operator ordinary_catchup::{catchup} -- --ignored --exact'
                        ' && RF_M405_INSTALLED_FLOW="$FLOW" cargo test --locked --offline -j 1 '
                        f'-p flow-cli --test schedule_operator ordinary_catchup::{missed_policy} -- --ignored --exact'
                    )
                self.assertEqual(binding['command'], expected)
                self.assertIn('verified exact-source Linux release wheel', binding['inputs'])


# A journey an acceptance command names must be a gate lane or run inside one.
# Each entry names the blocking check that runs the journey's own exercise.
INDIRECT_JOURNEYS = {
    'ordinary_weekly_window': (
        'local-hij/workspace-sqlite-browser',
        'web/app/tests/workspace_sqlite_test.py',
        'ordinary_weekly_window.exercise(',
    ),
}

# Acceptance-named journey variants that fail on the current cut, so the
# blocking gate cannot run them yet: (journey, variant flags) -> the failure.
# Each must become a lane once its journey is brought up to date.
NOT_YET_GREEN = {
    ('ordinary_yaml_retry', frozenset()):
        'fails at cf7af1a9: "work: missing or invalid persisted retry deadline"',
    ('ordinary_yaml_retry', frozenset({'--postgres'})):
        'fails at cf7af1a9: "work: missing or invalid persisted retry deadline"',
    ('ordinary_upstream', frozenset()):
        "fails at cf7af1a9: the run report has no 'artifact' return field",
    ('ordinary_upstream', frozenset({'--postgres'})):
        'fails at cf7af1a9: psql reads schema flow_native_v1, which no longer exists',
    ('linked_ancestry', frozenset()):
        'fails at cf7af1a9: it reads an "accepted" SQLite table that no longer exists',
    ('ordinary_environment', frozenset({'--lifecycle'})):
        'fails at cf7af1a9: it reads a "deadline" SQLite column that no longer exists',
    ('ordinary_environment', frozenset({'--lifecycle', '--postgres'})):
        'fails at cf7af1a9 with the same stale "deadline" column read',
}

# Options that parameterize a journey without selecting a different variant;
# the gate supplies its own (the PostgreSQL image, the wheel digest).
VALUE_OPTIONS = frozenset((
    '--image', '--out', '--rtt-ms', '--rounds', '--fallback-ms', '--wheel-sha256',
))

# Command variants a broader lane runs: (journey, variant flags) -> (the lane
# flags whose run includes it, why).
COVERED_VARIANTS = {
    ('ordinary_renewal', frozenset({'--retry-safe-loss'})): (
        frozenset(), 'the default run includes the retry-safe runner-loss case'),
    ('manual_policy_bypass', frozenset({'--once-only'})): (
        frozenset(), 'the default run is the once-only checks plus the held-bypass campaign'),
    ('ordinary_checkpoint_restore', frozenset({'--stale-fence-probe'})): (
        frozenset(), 'the probe needs a native test executable; the lane runs every other check'),
    ('ordinary_checkpoint_restore', frozenset({'--postgres', '--stale-fence-probe'})): (
        frozenset({'--postgres'}),
        'the probe needs a native test executable; the lane runs every other check'),
}

# Journeys an acceptance command names that need provisioning the gate does
# not own, with the reason; the command stays the driver.
EXTERNAL_JOURNEYS = {
    'ordinary_scientific_objects':
        'installs NumPy, pandas and Polars from a stock wheelhouse the gate does not carry',
}

_LINT = 'formatting and lint; no behaviour of its own'
_SOURCE = 'contributor source check; proves the tools, contracts, docs or web build, not a case'
_POSTGRES = ('native PostgreSQL store or CLI proof below the installed journeys; '
             'no acceptance command names its test or target')
_FOCUSED = ('focused native proof of a component the installed journeys rely on; '
            'no acceptance command names its test')

# Blocking gate lanes no acceptance case binds, each with its reason: the
# behaviour the lane proves (an installed journey's own summary) without a
# case binding it. A new blocking lane must be bound by a case or added here,
# and a lane that becomes bound must leave the list.
UNBOUND_LANES = {
    'native/format': _LINT,
    'native/clippy': _LINT,
    'native/store-postgres-clippy': _LINT,
    **{f'source/{name}': _SOURCE for name in (
        'tools-tests', 'check-contracts', 'docs-check-generated', 'docs-check-terms',
        'docs-check-literals', 'docs-site', 'web-typecheck', 'web-check-dist',
    )},
    'native-postgres/ordinary-object-postgres': _POSTGRES,
    'native-postgres/native-local-artifact-bundle': _POSTGRES,
    'native-postgres/preview-artifact-graph': _POSTGRES,
    'native-postgres/preview-rerun-target': _POSTGRES,
    'native-postgres/named-local-and-versioned-acceptance': _POSTGRES,
    'native-postgres/preview_once_holds_reconcile_and_adopt_one_deliberate_replacement': _POSTGRES,
    'native-postgres/preview_once_run_cancellation_and_repeat_exclude_each_other': _POSTGRES,
    'native-postgres/stock_schedule_and_manual_share_one_source_position': _POSTGRES,
    'native-postgres/explicit_wake_and_exact_continuation_postgres': _POSTGRES,
    'native-postgres/restart_discovers_verified_pending_schedule_pages': _POSTGRES,
    'native-postgres/ordinary_pending_skips_schedules_before_limit': _POSTGRES,
    'native-postgres/scheduled_restore_validates_order_and_preserves_slot': _POSTGRES,
    'native-postgres/scheduled_admission_contends_and_releases_only_on_settlement': _POSTGRES,
    'native-postgres/schedule_wakes_race_and_leave_a_bounded_backlog': _POSTGRES,
    'native-postgres/schedule_restarts_replays_and_finishes_without_runnable_work': _POSTGRES,
    'native-postgres/object_join_bootstraps_with_its_rules_and_settles_on_object_outcomes': _POSTGRES,
    'native-postgres/object_cutoff_bounds_admission_lease_and_managed_acceptance': _POSTGRES,
    'native-postgres/object_joins_cutoffs_and_retried_producers_share_one_plan': _POSTGRES,
    'native-postgres/linked_object_rerun_pins_accepted_epoch_and_retries_atomically': _POSTGRES,
    'native-postgres/asset_tasks_record_required_subset_and_checks_beside_object_passing': _POSTGRES,
    'native-postgres/local_bytes_plan_accepts_asset_tasks_and_refuses_unsupported_pins': _POSTGRES,
    'native-postgres/workspace_source_reads_every_run_and_retained_predecessors_once': _POSTGRES,
    'native-postgres/transitions_record_instants_hosts_failures_and_restore_checks': _POSTGRES,
    'native-postgres/outbox_commit_order_and_rollback': _POSTGRES,
    'native-postgres/history_ack_replays_after_commit_reply_loss': _POSTGRES,
    'native-postgres/committed_renewal_can_outlive_client_ack_budget': _POSTGRES,
    'native-postgres/committed_acceptance_recovers_exact_original_after_reply_loss': _POSTGRES,
    'native-postgres/lost_worker_session_cannot_publish_or_dispatch_again': _POSTGRES,
    'native-postgres/cancellation_and_completion_arbitrate_on_the_invocation': _POSTGRES,
    'native-postgres/checkpoint_races_rollback_and_exact_replay': _POSTGRES,
    'native-postgres/grouped_order_waits_across_connections_and_reconciles_only_the_original_group': _POSTGRES,
    'native-postgres/grouped_scope_after_completed_empty_gates_first_group_by_its_predicate': _POSTGRES,
    'native-postgres/ordered_declaration_refusals_are_classified_before_any_write': _POSTGRES,
    'native-postgres/join_running_workers': _POSTGRES,
    'native-postgres/worker_route_and_regroup_changes_keep_protected_admission_and_holds': _POSTGRES,
    'native-postgres/seed_once_restore_source': _POSTGRES,
    'native-postgres/restore_retains_once_admission': _POSTGRES,
    'native-postgres/seed_gated_once_restore_source': _POSTGRES,
    'native-postgres/restore_retains_gated_once_admission_and_seal': _POSTGRES,
    'native-postgres/completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy': _POSTGRES,
    'native-postgres/exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate': _POSTGRES,
    'native-postgres/exclusion_release_race_and_inactive_restore_keep_one_decision': _POSTGRES,
    'native-postgres/gated_once_discovery_pages': _POSTGRES,
    'native-postgres/once_replacement_runtime_requires_fresh_acknowledgments': _POSTGRES,
    'native-postgres/peer_once_operator_records_only_exact_audit': _POSTGRES,
    'native-postgres/planned_gated_once_pins_and_predecessors': _POSTGRES,
    'native-postgres/planned_gated_once_runtime_requires_fresh_acknowledgments': _POSTGRES,
    'native-postgres/seed_once_recovery_restore_source': _POSTGRES,
    'native-postgres/restore_retains_once_recovery_audits': _POSTGRES,
    'native-postgres/owned_orders_completion_requires_the_original_source_position_and_route': _POSTGRES,
    'native-postgres/admission_race_regrouping_loss_and_rollback': _POSTGRES,
    'native-postgres/restore_retains_admission_and_hold': _POSTGRES,
    'native-postgres/resource_hold_survives_live_worker_lease_loss': _POSTGRES,
    'native-postgres/hold_inspection_pages_reservations_without_resolving': _POSTGRES,
    'native-postgres/assessed_release_races_and_rolls_back_without_enabling_repeat': _POSTGRES,
    'native-postgres/restore_validates_assessed_release_history': _POSTGRES,
    'native-postgres/exact_protected_consumption_accepts_only_verified_success': _POSTGRES,
    'native-postgres/restore_binds_protected_consumption_to_confirmation': _POSTGRES,
    'native-postgres/gated_route_reservation_is_atomic_and_does_not_grant_dispatch': _POSTGRES,
    'native-postgres/seal_history_survives_postgres_restore': _POSTGRES,
    'native-postgres/seal_port_refuses_authorized_gate_and_conflicting_seal_before_any_write': _POSTGRES,
    'native-postgres/gated_runtime_requires_fresh_postgres_acknowledgement': _POSTGRES,
    'native-postgres/pending_protected_claim_arbitrates_with_confirmation_on_progress_scope': _POSTGRES,
    'native-postgres/reconciliation_rechecks_holds_and_rolls_back_or_accepts_once': _POSTGRES,
    'native-postgres/reconciliation_restore_preserves_audit_and_original_attempt': _POSTGRES,
    'native-postgres/postgres_audit_is_atomic_and_arbitrates_with_reconciliation': _POSTGRES,
    'native-postgres/postgres_restore_reads_repeat_audit_without_admission': _POSTGRES,
    'native-postgres/postgres_repeat_reservation_is_atomic_and_one_shot': _POSTGRES,
    'native-postgres/postgres_restore_preserves_spent_repeat': _POSTGRES,
    'native-postgres/postgres_held_resolution_rolls_back_and_arbitrates': _POSTGRES,
    'native-postgres/postgres_restore_retains_held_resolution_history': _POSTGRES,
    'native-postgres/seed_restore_source': _POSTGRES,
    'native-postgres/stage_verify_and_activate_dump': _POSTGRES,
    'native-postgres/stable_partition_once_guard_survives_membership_successor': _POSTGRES,
    'native-postgres/trigger_delivery_races_and_recovers_after_dispatcher_exit': _POSTGRES,
    'native-postgres/r32_s08_requires_an_exact_accepted_version_pass': _POSTGRES,
    'native-postgres/declared_overlap_arbitrates_without_blocking_other_assets': _POSTGRES,
    'native-postgres/ordinary_compaction_and_ingestion_share_resource_admission': _POSTGRES,
    'native-postgres/completed_b1_regrouped_with_b2_is_refused_and_b2_proceeds': _POSTGRES,
    'native-postgres/postgres_store_passes_every_reader_conformance_case': _POSTGRES,
    'native-postgres/engine_history_on_postgres_replays_a_lost_acknowledgement': _POSTGRES,
    'native-postgres/an_exporter_never_skips_an_event_committed_after_a_later_one': _POSTGRES,
    'native-postgres/native_claim_acknowledges_decisions_and_bounds_lock_wait': _POSTGRES,
    'native-postgres/native_renewal_ack_then_retire_after_withheld_commit': _POSTGRES,
    'native-postgres/exact_completion_ack_loss_and_lock_wait': _POSTGRES,
    'native-postgres/catalog_postgres_exact_invocation_recovery_evidence': _POSTGRES,
    'native-postgres/catalog_postgres_pins_acceptance_and_reads_exact_materialization': _POSTGRES,
    'native-postgres/catalog_postgres_exact_version_check_parity': _POSTGRES,
    'native-postgres/reuses_reserved_owners_for_scalar_attempts_and_resolves_only_exact_ack': _POSTGRES,
    'native-postgres/supervises_native_ack_loss_and_stale': _POSTGRES,
    'native-postgres/opted_in_owners_survive_stale_refusal_and_lost_body': _POSTGRES,
    'native-postgres/lost_commit_reply_reattaches_by_operation_and_never_duplicates': _POSTGRES,
    'native-postgres/postgres_engine_surface_submits_lists_inspects_explains_cancels_and_executes': _POSTGRES,
    'native-postgres/postgres_owned_claim_inventory_native_acceptance': _POSTGRES,
    'native-postgres/postgres_inventory_race_reopen_and_native_receipt': _POSTGRES,
    'native-postgres/postgres_inventory_withheld_publication_ack_never_sends_acceptance': _POSTGRES,
    'native-postgres/postgres_inventory_operation_bound_roles': _POSTGRES,
    'native-postgres/postgres_inventory_operation_bound_roles_lost_ack': _POSTGRES,
    'native-postgres/postgres_inventory_reconcile_retirement_ack_loss': _POSTGRES,
    'native-postgres/postgres_inventory_allocation_lost_before_commit': _POSTGRES,
    'native-postgres/postgres_inventory_allocation_lost_after_commit': _POSTGRES,
    'native-postgres/postgres_exclusion_release_preserves_once_and_operation_admission': _POSTGRES,
    'native-postgres/postgres_deliberate_repeat_runs_one_explicit_replacement': _POSTGRES,
    'native-postgres-restart/races_recovery_and_replay_on_postgres': _POSTGRES,
    'native-postgres-restart/lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it': _POSTGRES,
    'native-postgres-restart/held_b1_regrouped_with_b2_is_refused_while_held': _POSTGRES,
    'native-postgres-restart/acknowledged_decisions_after_restart': _POSTGRES,
    'native-postgres-restart/lease_loss_held_scope_survives_server_restart': _POSTGRES,
    'native-postgres-restart/held_regroup_survives_restart_and_assessed_release': _POSTGRES,
    'native-minio/configured_s3_schedule_accepts_only_the_retried_attempts_exact_version': _POSTGRES,
    'focused-native/result-bundle': _FOCUSED,
    'focused-native/materialization-scope': _FOCUSED,
    'focused-native/native-worker-sqlite': _FOCUSED,
    'focused-native/replacement-worker': _FOCUSED,
    'focused-native/artifact-verification': _FOCUSED,
    'focused-native/child': _FOCUSED,
    'focused-native/ordinary-wire': _FOCUSED,
    'focused-native/environment-arguments': _FOCUSED,
    'focused-native/all-done': _FOCUSED,
    'focused-native/absolute-deadline': _FOCUSED,
    'installed/ordinary_typed_config_cli':
        'exercise public --config run/resume with a matching installed stock wheel',
    'installed/ordinary_typed_config_sdk':
        'check public typed-config run/resume against a matching installed stock wheel',
    'installed/ordinary_definition_handoff':
        'check a source-side Definition handoff and exact recovery on a stock wheel',
    'installed/daily_backfill_campaign':
        'exercise the normal installed UTC campaign and exact destination recovery',
    'installed/ordinary_capture_declaration':
        'verify an installed Python capture declaration and original receipt after restart',
    'installed/ordinary_landing_schema':
        'verify the exact stock orders landing schema from an offline-installed wheel',
    'installed/ordinary_capture_link':
        'exercise an owner-issued capture as a retained ordinary SQLite DAG input',
    'installed/ordinary-sensor-multiple-targets':
        'rehearse the sensor race and restart using an exact installed wheel',
    'installed/ordinary_hooks':
        'run ordinary success/failure hooks with an installed wheel and native receipts',
    'installed/postgres-ordinary_hooks':
        'run ordinary success/failure hooks with an installed wheel and native receipts',
    'installed/ordinary_mixed_materialization':
        'qualify installed mixed-output materialization on SQLite or socket-only PG16.4',
    'installed/postgres-ordinary_mixed_materialization':
        'qualify installed mixed-output materialization on SQLite or socket-only PG16.4',
    'installed/ordinary_completed_empty':
        'verify installed completed-empty coverage on SQLite or socket-only PostgreSQL 16.4',
    'installed/postgres-ordinary_completed_empty':
        'verify installed completed-empty coverage on SQLite or socket-only PostgreSQL 16.4',
    'installed/ordinary_named_upstream':
        'read exact supplied named-slot ancestry of engine runs from an installed SQLite wheel',
    'installed/ordinary_materialization_dag':
        'verify the installed materialization DAG on SQLite or socket-only PostgreSQL 16',
    'installed/ordinary_gated_materialization':
        'verify installed gated materialization on SQLite or socket-only PostgreSQL 16',
    'installed/ordinary_hold':
        'verify ambiguous ordinary body loss across installed CLI processes',
    'installed/control_dag':
        'verify static plans and required-success control edges in an installed wheel',
    'installed/tutorial_examples':
        "run the tutorials' documented commands against an exact installed wheel",
    'installed/guide_examples':
        "run the guides' documented commands against an exact installed wheel",
    'installed/ordinary_artifact_input_materialization':
        'verify installed single and batch artifact-input publication on SQLite and PG16',
    'installed/ordinary_two_scalar_materialization':
        'verify installed materialization from two exact scalar inputs on SQLite or PG16',
    'installed/postgres-ordinary_two_scalar_materialization':
        'verify installed materialization from two exact scalar inputs on SQLite or PG16',
    'installed/ordinary_scalar_batch_materialization':
        'qualify installed scalar-input batch materialization on SQLite or local PG16',
    'installed/ordinary_scalar_materialization':
        'verify installed scalar-input materialization on SQLite or socket-only PG16',
    'installed/postgres-ordinary_scalar_batch_materialization':
        'qualify installed scalar-input batch materialization on SQLite or local PG16',
    'installed/postgres-ordinary_scalar_materialization':
        'verify installed scalar-input materialization on SQLite or socket-only PG16',
    'installed/postgres-ordinary_gated_materialization':
        'verify installed gated materialization on SQLite or socket-only PostgreSQL 16',
    'installed/postgres-ordinary_materialization_dag':
        'verify the installed materialization DAG on SQLite or socket-only PostgreSQL 16',
    'installed/ordinary_postgres_capture':
        'exercise installed owner-issued orders capture on dedicated PostgreSQL',
    'installed/ordinary_postgres_preprovision':
        'verify and time explicit first-run admission on a stock PostgreSQL 16.4 wheel',
    'installed/postgres-many_runs':
        'exercise several engine runs in one installed deployment (SQLite or PostgreSQL)',
    'installed/postgres-worked-case-orders-merge':
        'prove a distinct stock capture is confirmed without a business data change',
    'installed/postgres-paged-ordered-merge-sensor':
        'prove a distinct stock capture is confirmed without a business data change',
    'installed/postgres-renewable-lifetimes':
        'exercise expanded repair and linked restart on an installed PostgreSQL wheel',
    'installed/postgres-ordinary_hold':
        'verify ambiguous ordinary body loss across installed CLI processes',
    'installed/postgres-control_dag':
        'verify static plans and required-success control edges in an installed wheel',
    'installed-mapped-sensor/wheel-installed-mapped-sensor': _FOCUSED,
}


def _segments():
    """(script, flags, acceptance id) for every installed journey a command names."""
    import re
    cases = json.loads((ROOT / ACCEPTANCE).read_text())['acceptance_cases']
    for case in cases:
        text = case['current_binding']['command'] or ''
        for segment in re.split(r'&&|;|\|\||\n', text):
            for match in re.finditer(r'tests/installed/(\w+)\.py((?:\s+(?!tests/)\S+)*)', segment):
                flags = frozenset(
                    word.split('=')[0] for word in match.group(2).split()
                    if word.startswith('--') and word not in VALUE_OPTIONS
                )
                yield match.group(1), flags, case['acceptance_id'], text


def _gate_lanes():
    """(lane name, check) for every blocking lane of the release gate."""
    from tools import qualify_local_preview as qualify
    for phase, checks in (
        *qualify.NATIVE, ('source', qualify.SOURCE), *qualify.JOURNEYS,
        ('installed-timer', qualify.INSTALLED_TIMER),
        ('installed-capture', qualify.INSTALLED_CAPTURE),
        ('installed-history', qualify.INSTALLED_HISTORY),
        ('installed-mapped-sensor', (qualify.INSTALLED_MAPPED_SENSOR,)),
        ('workspace', (qualify.WORKSPACE,)),
    ):
        for check in checks:
            if check.tier == qualify.BLOCKING:
                yield f'{phase}/{check.name}', check


def _cargo_bound(check, commands):
    """A cargo lane is bound when a command names its exact test or its test target."""
    import re
    args = check.args
    if args[:2] != ('cargo', 'test'):
        return False
    if '--workspace' in args:
        # The regression runs every non-ignored test an acceptance command selects.
        return any('cargo test' in text and '--ignored' not in text for text in commands)
    names = {word.rsplit('::', 1)[-1] for word in args
             if re.fullmatch(r'[a-z][a-z0-9_:]{12,}', word)}
    targets = {args[i + 1] for i, word in enumerate(args) if word == '--test'}
    return any(
        re.search(rf'\b{re.escape(name)}\b', text) for name in names for text in commands
    ) or any(f'--test {target}' in text for target in targets for text in commands)


class GateBindingDrift(unittest.TestCase):
    """The release gate and the acceptance bindings name the same behaviour."""

    def test_every_acceptance_journey_runs_in_the_blocking_gate(self):
        lanes = {}
        for _, check in _gate_lanes():
            if check.args[0].endswith('.py'):
                lanes.setdefault(check.args[0][:-3], []).append(
                    frozenset(word for word in check.args[1:]
                              if word.startswith('--') and word not in VALUE_OPTIONS))
        named = {(script, flags) for script, flags, *_ in _segments()}
        for script, flags in NOT_YET_GREEN:
            with self.subTest(not_yet_green=script, flags=sorted(flags)):
                self.assertIn((script, flags), named, 'no acceptance command names it any more')
                self.assertNotIn(flags, lanes.get(script, ()), 'now a lane; drop it from the list')
        for script, flags, acceptance_id, _ in _segments():
            with self.subTest(acceptance_id=acceptance_id, journey=script, flags=sorted(flags)):
                # A command may only name selectors its journey still accepts.
                source = (ROOT / 'tests/installed' / f'{script}.py').read_text()
                for flag in flags:
                    self.assertIn(f'"{flag}"', source, f'{script}.py has no {flag} option')
                if script in EXTERNAL_JOURNEYS or (script, flags) in NOT_YET_GREEN:
                    continue
                if script in INDIRECT_JOURNEYS:
                    lane, path, call = INDIRECT_JOURNEYS[script]
                    self.assertIn(call, (ROOT / path).read_text(), lane)
                    continue
                self.assertIn(script, lanes, 'named by an acceptance command but not a gate lane')
                # The variant must match: the same flags, so the same backend.
                if (script, flags) in COVERED_VARIANTS:
                    flags, reason = COVERED_VARIANTS[script, flags]
                    self.assertTrue(reason.strip())
                self.assertIn(flags, lanes[script], 'no gate lane runs this variant of the journey')

    def test_every_blocking_lane_is_bound_or_justified(self):
        segments = list(_segments())
        commands = {text for *_, text in segments}
        unbound = []
        for name, check in _gate_lanes():
            if check.args[0].endswith('.py'):
                lane_flags = frozenset(word for word in check.args[1:]
                                       if word.startswith('--') and word not in VALUE_OPTIONS)
                bound = any(
                    script == check.args[0][:-3] and lane_flags <= flags
                    and ('--postgres' in lane_flags) == ('--postgres' in flags)
                    for script, flags, *_ in segments
                )
            else:
                bound = _cargo_bound(check, commands)
            if not bound:
                unbound.append(name)
        self.assertEqual(sorted(set(unbound) - set(UNBOUND_LANES)), [],
                         'blocking lanes bound to no acceptance case; bind or justify them')
        self.assertEqual(sorted(set(UNBOUND_LANES) - set(unbound)), [],
                         'justified lanes that are now bound or gone; drop them from the list')
        for name, reason in UNBOUND_LANES.items():
            self.assertTrue(reason.strip(), name)
