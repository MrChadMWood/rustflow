"""Acceptance bindings describe checks; catalog inspection never executes them."""
import json
import re
import unittest

from test_maintained_contracts import ACCEPTANCE, ROOT, CatalogFixture, WORK_ITEMS, command


class AcceptanceBindings(CatalogFixture):
    def test_null_binding_needs_no_compatibility_inputs(self):
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['binding_counts'], {'NO_CURRENT_BINDING': 2})
        self.assertFalse((self.root / 'tests/fixtures/compatibility').exists())

    def test_binding_is_preserved_without_running_or_qualifying_it(self):
        marker = self.root / 'should-not-exist'
        binding = {
            'command': f'touch {marker}',
            'covers': 'Checks the current CASE-A result and failure oracle.',
            'limitations': 'Does not exercise a remote worker.',
            'inputs': 'A temporary workspace with current-format artifacts.',
            'route': 'engine',
        }
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(current_binding=binding))
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['binding_counts'],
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
                 'limitations': 'Only the selected in-process case.', 'route': 'engine'}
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
                   'limitations': 'Only the selected in-process case.', 'route': 'engine'}
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][0].update(current_binding=binding))
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_historical_reader_replay_cannot_be_a_current_binding(self):
        for flag in ('--compatibility', '--historical'):
            with self.subTest(flag=flag):
                binding = {'command': 'python3 -B tools/project.py test-tools ' + flag,
                           'covers': 'An old reader fixture.',
                           'limitations': 'Historical evidence only.', 'route': 'engine'}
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


class BindingRoutes(CatalogFixture):
    """Each binding records the route its commands exercise; old-route PASS is counted apart."""
    BINDING = {'command': 'python3 -B tests/installed/journey.py "$wheel"',
               'covers': 'The installed journey.', 'limitations': 'One local host.'}
    FACETS = ('pub fn legacy_facets(plan: &Plan) -> Vec<Facet> {\n'
              '    let checks = [(plan.x, facet("loss_policy", 5)), (plan.y, facet("budgets", 5))];\n'
              '}\n')

    def bind(self, index, status='NOT_RUN', **fields):
        self.mutate(ACCEPTANCE, lambda d: d['acceptance_cases'][index].update(
            verification_status=status, current_binding={**self.BINDING, **fields}))

    def write_facets(self):
        source = self.root / 'crates/flow-cli/src/bin/local_preview/engine.rs'
        source.parent.mkdir(parents=True)
        source.write_text(self.FACETS)

    def test_route_is_required_and_enumerated(self):
        for fields, error in (
            ({}, 'Missing current catalog fields'),
            ({'route': 'legacy'}, 'Invalid binding route'),
            ({'route': ''}, 'Missing contract text'),
        ):
            with self.subTest(fields=fields):
                self.bind(0, **fields)
                self.assert_refuses(error)

    def test_old_and_mixed_bindings_name_their_old_route_uses(self):
        self.write_facets()
        for fields, error in (
            ({'route': 'old'}, 'Missing contract text list'),
            ({'route': 'mixed', 'old_route': []}, 'Missing contract text list'),
            ({'route': 'old', 'old_route': ['capture', 'capture']}, 'Duplicate old-route use'),
            ({'route': 'old', 'old_route': ['teleport']}, 'Unknown old-route use'),
            ({'route': 'engine', 'old_route': ['capture']}, 'engine binding names no old-route use'),
        ):
            with self.subTest(fields=fields):
                self.bind(0, **fields)
                self.assert_refuses(error)
        self.bind(0, route='mixed', old_route=['loss_policy', 'capture'])
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_facet_the_engine_no_longer_names_is_refused(self):
        self.write_facets()
        self.bind(0, route='old', old_route=['deferral'])
        self.assert_refuses('Unknown old-route use (not a legacy facet or old journey): '
                            'CASE-A current binding: deferral')

    def test_an_empty_facet_list_leaves_only_the_old_journeys(self):
        source = self.root / 'crates/flow-cli/src/bin/local_preview/engine.rs'
        source.parent.mkdir(parents=True)
        source.write_text('pub fn legacy_facets(plan: &Plan) -> Vec<Facet> {\n    Vec::new()\n}\n')
        self.bind(0, route='old', old_route=['keyed_child'])
        self.assert_refuses('Unknown old-route use (not a legacy facet or old journey): '
                            'CASE-A current binding: keyed_child')
        self.bind(0, route='old', old_route=['mapped'])
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_old_route_pass_is_never_counted_as_engine_pass(self):
        self.write_facets()
        self.bind(0, 'PASS', route='old', old_route=['loss_policy'])
        self.bind(1, 'PASS', route='engine')
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['status_counts'],
                         {'PASS_OLD_ROUTE': 1, 'PASS_ENGINE': 1})
        result = command(self.root, 'route-report')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['pass_by_route'],
                         {'PASS_ENGINE': 1, 'PASS_OLD_ROUTE': 1, 'PASS_MIXED_ROUTE': 0})
        self.assertEqual(report['bindings_by_route'], {'engine': 1, 'old': 1, 'mixed': 0})
        self.assertEqual(report['old_route_cases'],
                         [{'acceptance_id': 'CASE-A', 'verification_status': 'PASS',
                           'route': 'old', 'old_route': ['loss_policy']}])
        self.assertEqual(report['cases_by_old_route_use'], {'loss_policy': ['CASE-A']})
        self.assertEqual(report['product_qualification'], 'NOT_RUN')


class FrozenCaseSet(CatalogFixture):
    IDS = 'contracts/acceptance-ids.txt'

    def add_case(self):
        def edit(data):
            case = dict(data['acceptance_cases'][0], acceptance_id='CASE-C')
            data['acceptance_cases'].append(case)
        self.mutate(ACCEPTANCE, edit)
        self.mutate(WORK_ITEMS, lambda d: d['tasks'][0]['acceptance_ids'].append('CASE-C'))

    def test_adding_or_removing_a_case_needs_the_frozen_list_changed(self):
        self.add_case()
        self.assert_refuses('added CASE-C; removed none')
        (self.root / self.IDS).write_text('CASE-A\nCASE-B\nCASE-C\n')
        result = command(self.root, 'check-contracts')
        self.assertEqual(result.returncode, 0, result.stderr)
        (self.root / self.IDS).write_text('CASE-A\nCASE-B\nCASE-C\nCASE-D\n')
        self.assert_refuses('added none; removed CASE-D')

    def test_the_frozen_list_is_sorted_unique_and_present(self):
        for text in ('CASE-B\nCASE-A\n', 'CASE-A\nCASE-A\nCASE-B\n', 'CASE-A\nCASE-B', 'CASE-A\n\nCASE-B\n'):
            with self.subTest(text=text):
                (self.root / self.IDS).write_text(text)
                self.assert_refuses('one sorted unique id per line')
        (self.root / self.IDS).unlink()
        self.assert_refuses('Missing frozen acceptance id list')

    def test_the_delivered_catalog_matches_its_frozen_list(self):
        ids = (ROOT / self.IDS).read_text().splitlines()
        cases = json.loads((ROOT / ACCEPTANCE).read_text())['acceptance_cases']
        self.assertEqual(ids, sorted(case['acceptance_id'] for case in cases))
        self.assertEqual(len(ids), 314)


def _cargo_selections(command):
    """(package, test target or None for --lib, filter or None) of each `cargo test` a command runs."""
    import shlex
    for segment in re.split(r'&&|;|\|\||\n', command):
        words = shlex.split(segment)
        if 'cargo' not in words or 'test' not in words:
            continue
        words = words[words.index('test', words.index('cargo')) + 1:]
        words = words[:words.index('--')] if '--' in words else words
        package = target = selector = None
        index = 0
        while index < len(words):
            word = words[index]
            if word in ('-p', '--package', '--test', '-j', '--features', '--target-dir'):
                if word in ('-p', '--package'):
                    package = words[index + 1]
                elif word == '--test':
                    target = words[index + 1]
                index += 2
                continue
            if not word.startswith('-'):
                selector = word
            index += 1
        if package:
            yield package, target, selector


def _test_names(package, target):
    """The function and module names of a crate's library or of one integration target."""
    crate = ROOT / 'crates' / package
    if target is None:
        files = (crate / 'src').rglob('*.rs')
    else:
        files = [crate / 'tests' / f'{target}.rs', *(crate / 'tests' / target).rglob('*.rs')]
    names = set()
    for path in files:
        if path.is_file():
            names.update(re.findall(r'\b(?:fn|mod) (\w+)', path.read_text()))
            names.add(path.stem)
    return names


def _selects(selector, names):
    """Whether a libtest filter can select a test among ``names`` (by its last path segment)."""
    last = selector.rstrip(':').rsplit('::', 1)[-1]
    return any(last in name for name in names)


class PublicScheduleBinding(unittest.TestCase):
    def test_task_bindings_name_existing_checks(self):
        """Every cargo test and installed journey the automation bindings name exists.

        The commands themselves are not pinned: a binding may change its
        command freely as long as every check it names is real.
        """
        result = command(ROOT, 'task', 'R32-M4-05', '--tests')
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['product_qualification'], 'NOT_RUN')
        registered = {row['acceptance_id']: row['current_binding']
                      for row in report['acceptance_rows']}
        for acceptance_id, binding in registered.items():
            text = (binding or {}).get('command') or ''
            with self.subTest(acceptance_id=acceptance_id):
                for script in re.findall(r'tests/installed/(\w+)\.py', text):
                    self.assertTrue((ROOT / 'tests/installed' / f'{script}.py').is_file(), script)
                for package, target, selector in _cargo_selections(text):
                    self.assertTrue((ROOT / 'crates' / package / 'Cargo.toml').is_file(), package)
                    if target is not None:
                        self.assertTrue((ROOT / 'crates' / package / 'tests' / f'{target}.rs').is_file(),
                                        f'{package} --test {target}')
                    if selector is not None:
                        self.assertTrue(_selects(selector, _test_names(package, target)),
                                        f'{package} {target or "--lib"}: no test matches {selector}')
        # The schedule operator's manual handoff stays bound to the exact
        # wheel-installed run.
        self.assertIn('wheel_installed_public_manual_schedule_handoff', registered['R32-E']['command'])
        self.assertIn('verified exact-source Linux release wheel', registered['R32-E']['inputs'])
        for acceptance_id in ('R32-P10', 'R32-P11'):
            self.assertIn('catalog_trigger_recovers_after_accept_and_run_commit_without_reply',
                          registered[acceptance_id]['command'])
        self.assertIn('tests/installed/engine_schedules.py', registered['R32-S16']['command'])

    def test_a_binding_naming_a_missing_test_is_detected(self):
        self.assertEqual(list(_cargo_selections(
            'X=1 cargo test --locked -j 2 -p flow-cli --test schedule_operator some_case -- --ignored')),
            [('flow-cli', 'schedule_operator', 'some_case')])
        names = _test_names('flow-cli', 'schedule_operator')
        self.assertFalse(_selects('no_such_case_anywhere', names))
        self.assertTrue(_selects('wheel_installed_public_manual_schedule_handoff', names))
        self.assertTrue(_selects('installed_public_future_poll::wheel_installed_public_prior_',
                                 names))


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
NOT_YET_GREEN = {}

# Options that parameterize a journey without selecting a different variant;
# the gate supplies its own (the PostgreSQL image, the wheel digest).
VALUE_OPTIONS = frozenset((
    '--image', '--out', '--rtt-ms', '--rounds', '--fallback-ms', '--wheel-sha256',
))

# Command variants a broader lane runs: (journey, variant flags) -> (the lane
# flags whose run includes it, why).
COVERED_VARIANTS = {}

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

_FIRST_TARGET = ('the first-target guide and the opt-in PostgreSQL create-schema, which '
                 'otherwise refuses a missing schema; no r3.2 acceptance case states '
                 'first-run deployment creation')

_SCHEDULED = ('the scheduled-job contract that one repeated plain `rflow run` continues the '
              'one unfinished run or starts the next (the decision that orchestration is '
              'decoupled from scheduling); no r3.2 acceptance case states it yet')

_WIDE_FLOWS = ('flows of 6 to 636 operations under named task caps applied with no barrier '
               'tasks, 64- and 65-way fan-in, bounded and concurrent workers, a worker '
               'restricted to one task behind 520 it may not run, and queues of 33, 65 and 90 '
               'waiting runs that keep progressing; no r3.2 acceptance case states these '
               'graph widths or queue depths')
_DEFERRED_JOBS = ('deferred external-job stages under a two-slot limit with no worker alive '
                  'while the remote system works, one acceptance per key across a SIGKILL, '
                  'and a lost submission held with exit 4 for every later run until it is '
                  'reconciled; no r3.2 acceptance case states this combination')
_CALENDARS = ('Pacific daily schedule ticks across DST changes and leap days, a schedule '
              'backfill inside the calendar a start extends, an early start that still fires, '
              'and a sequential key backfill that rflow backfills wait takes to the end; no '
              'r3.2 acceptance case states these calendars')
_CONCURRENT_APPLY = ('four simultaneous first rflow run --apply commands on PostgreSQL create '
                     'one deployment, apply once and run the work once, against a missing '
                     'schema and an administrator-made one; no r3.2 acceptance case states '
                     'concurrent first-run deployment creation')
_RETRY_ON = ('retry on named exception types: a raised listed type or subclass retries, an '
             'unlisted one fails at once, a lost attempt is still held; no r3.2 acceptance '
             'case states how a raised exception is classified for RetryPolicy')

_PHYSICAL = ('an asset\'s optional declared physical dataset naming it in lineage; no r3.2 '
             'acceptance case states the declared dataset identity')

_RUN_TARGET_WORKER = ('a project target\'s declared artifact store reaching every worker of '
                      'the target, and `rflow run --target` exiting on what is stored rather '
                      'than after a wait; no r3.2 acceptance case states a target\'s artifact configuration or the '
                      'scheduled-job command\'s exit')

# Blocking gate lanes no acceptance case binds, each with its reason: the
# behaviour the lane proves (an installed journey's own summary) without a
# case binding it. A new blocking lane must be bound by a case or added here,
# and a lane that becomes bound must leave the list.
UNBOUND_LANES = {
    'installed/ordinary_scheduled_reentry': _SCHEDULED,
    'installed/postgres-ordinary_scheduled_reentry': _SCHEDULED,
    'installed/first_target': _FIRST_TARGET,
    'installed/postgres-first_target': _FIRST_TARGET,
    'installed/run_target_worker': _RUN_TARGET_WORKER,
    'installed/postgres-run_target_worker': _RUN_TARGET_WORKER,
    'installed/wide_flow_graphs': _WIDE_FLOWS,
    'installed/postgres-wide_flow_graphs': _WIDE_FLOWS,
    'installed/deferred_job_recovery': _DEFERRED_JOBS,
    'installed/postgres-deferred_job_recovery': _DEFERRED_JOBS,
    'installed/schedule_calendar_history': _CALENDARS,
    'installed/postgres-schedule_calendar_history': _CALENDARS,
    'installed/postgres-concurrent_first_apply': _CONCURRENT_APPLY,
    'installed/engine_retry_on': _RETRY_ON,
    'installed/postgres-engine_retry_on': _RETRY_ON,
    'installed/physical_datasets': _PHYSICAL,
    'installed/postgres-physical_datasets': _PHYSICAL,
    'native/format': _LINT,
    'native/clippy': _LINT,
    'native/clippy-aarch64': _LINT,
    'native/store-postgres-clippy': _LINT,
    **{f'source/{name}': _SOURCE for name in (
        'tools-tests', 'check-contracts', 'docs-check-generated', 'docs-check-terms',
        'docs-check-literals', 'docs-site', 'web-typecheck', 'web-check-dist',
    )},
    # roles_postgres: R32-AZ01-2/3/6 now bind only their installed steps.
    # R32-S03, S09, S10 and S11 now bind only their installed journeys; these
    # lanes remain supporting proofs in the gate.
    'installed/ordinary_daily_schedule': _FOCUSED,
    # The stock S3 observation route's native exact-version tests remain a
    # supporting proof of `rflow observation`, which the catalog browser
    # journeys of R32-H and R32-W17 still drive.
    'focused-native/sealed-s3-observation': _FOCUSED,
    # Checkpoint deferral runs on the execution engine (engine_deferral binds
    # R32-A, C, I and P06); the frozen route's deferral store tests remain a
    # supporting proof while a plan with another legacy facet can reach it.
    'focused-native/ordinary-deferral-native': _FOCUSED,
    # rflow materialize runs on the execution engine (R32-P04 and P08 bind
    # its engine bundle and artifact tests); the frozen route's PostgreSQL
    # batch-materialization store tests remain a supporting proof while
    # that code is in the tree.
    'native-postgres/preview-materialization-postgres': _POSTGRES,
    'native-postgres/a_killed_worker_process_is_resumed_without_rerunning_successes_on_postgres': _POSTGRES,
    'native-postgres/worker_loop_passes_every_case_on_postgres': _POSTGRES,
    'native-postgres/a_read_member_reads_and_every_write_is_a_named_denial': _POSTGRES,
    'native-postgres/apply_is_idempotent_and_an_owner_without_createrole_grants_what_exists': _POSTGRES,
    'native-postgres/group_roles_work_on_an_adopted_empty_schema': _POSTGRES,
    'native-postgres/every_conformance_case_passes_as_a_runtime_member': _POSTGRES,
    'native-postgres/neither_role_can_remove_a_guard_and_the_guard_binds_runtime': _POSTGRES,
    'native-postgres/an_exporter_never_skips_an_event_committed_after_a_later_one': _POSTGRES,
    'native-postgres/engine_history_on_postgres_replays_a_lost_acknowledgement': _POSTGRES,
    'native-postgres/postgres_store_passes_every_reader_conformance_case': _POSTGRES,
    'native-postgres/the_version_key_survives_a_restore_and_activation_and_differs_between_deployments': _POSTGRES,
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
    'native-postgres/declared_overlap_arbitrates_without_blocking_other_assets': _POSTGRES,
    'native-postgres/ordinary_compaction_and_ingestion_share_resource_admission': _POSTGRES,
    'native-postgres/completed_b1_regrouped_with_b2_is_refused_and_b2_proceeds': _POSTGRES,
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
    # The hold-bypass case binds the engine's held once scope (engine_once
    # and engine_backfill_hold); the frozen campaign route's held-apply
    # refusals remain a supporting proof while that route is in the tree.
    'installed/daily_backfill_held_bypass':
        'refuse every campaign over a held UTC campaign apply and settle it only by its receipt',
    'installed/ordinary_capture_declaration':
        'verify an installed Python capture declaration and original receipt after restart',
    'installed/ordinary_landing_schema':
        'verify the exact stock orders landing schema from an offline-installed wheel',
    'installed/ordinary_capture_link':
        'exercise an owner-issued capture as a retained ordinary SQLite DAG input',
    'installed/ordinary-sensor-multiple-targets':
        'rehearse the sensor race and restart using an exact installed wheel',
    'installed/engine_hooks':
        'run success and failure hooks on the execution engine from an installed wheel',
    'installed/postgres-engine_hooks':
        'run success and failure hooks on the execution engine from an installed wheel',
    'installed/ordinary_named_upstream':
        'read exact supplied named-slot ancestry of engine runs from an installed SQLite wheel',
    'installed/ordinary_hold':
        'verify ambiguous ordinary body loss across installed CLI processes',
    'installed/control_dag':
        'verify static plans and required-success control edges in an installed wheel',
    'installed/guide_examples':
        "run the guides' documented commands against an exact installed wheel",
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
    # Wide joins apply and run without barrier tasks, and `rflow plan`
    # refuses the same tasks as apply; no r3.2 case states it.
    'installed/engine_fan_in':
        'run 65- and 1,000-wide joins and data-input fan-ins from an installed wheel',
    'installed/postgres-engine_fan_in':
        'run 65- and 1,000-wide joins and data-input fan-ins from an installed wheel',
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
        ('installed-history', qualify.INSTALLED_HISTORY),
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
