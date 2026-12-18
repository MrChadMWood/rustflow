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
