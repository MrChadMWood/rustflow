#!/usr/bin/env bash
# Run the real-server tests in a disposable local PostgreSQL 16.4 container.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

cid=$(docker run -d --pull=never -e POSTGRES_PASSWORD=fixture-only \
    -p 127.0.0.1::5432 postgres:16.4 \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on)
minio=
cleanup() {
    if [[ -n "$minio" ]]; then docker rm -fv "$minio" >/dev/null; fi
    docker rm -fv "$cid" >/dev/null
}
trap cleanup EXIT

ready() {
    for ((i = 0; i < 60; i++)); do
        if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres -q 2>/dev/null; then
            return 0
        fi
        sleep 0.5
    done
    docker logs "$cid" >&2
    return 1
}

run_case() {
    local address
    address=$(docker port "$cid" 5432/tcp)
    RUSTFLOW_TEST_POSTGRES="postgresql://postgres:fixture-only@$address/$1" \
        cargo test --locked -p flow-store-postgres --test "$2" "$3" -- --ignored --exact
}

ready
run_case postgres real_postgres races_recovery_and_replay_on_postgres
docker exec "$cid" createdb -U postgres native_workspace_catalog
run_case native_workspace_catalog catalog_workspace_postgres workspace_source_reads_every_run_and_retained_predecessors_once
docker exec "$cid" createdb -U postgres native_triggers
run_case native_triggers trigger_postgres trigger_races_discovery_and_rollback
docker exec "$cid" createdb -U postgres native_trigger_contenders
run_case native_trigger_contenders trigger_postgres trigger_contenders_of_one_revision_advance_it_once
docker kill --signal=KILL "$cid" >/dev/null
docker start "$cid" >/dev/null
ready
run_case postgres real_postgres acknowledged_decisions_after_restart
run_case native_triggers trigger_postgres acknowledged_trigger_intents_after_restart

# R32-P21: a logical copy of an active database comes up inactive.
run_case postgres physical_binding_postgres active_backup_restores_inactive_and_refuses_surviving_authority
run_case postgres physical_binding_postgres recreated_deployment_table_in_place_is_inactive

docker exec "$cid" createdb -U postgres native_workers
run_case native_workers native_worker_postgres join_running_workers

docker exec "$cid" createdb -U postgres native_placement
run_case native_placement placement_postgres accepted_placement_and_policy_edit_races

docker exec "$cid" createdb -U postgres native_placement_route
run_case native_placement_route placement_postgres route_claim::route_change_and_capability_exclusion_at_claim

docker exec "$cid" createdb -U postgres native_outbox
run_case native_outbox outbox_postgres outbox_commit_order_and_rollback

docker exec "$cid" createdb -U postgres native_predecessors
run_case native_predecessors predecessors_postgres required_success_uses_only_committed_same_revision_evidence

docker exec "$cid" createdb -U postgres native_ordinary_scalar
run_case native_ordinary_scalar predecessors_postgres ordinary_scalar_bundles_feed_exact_predecessor_results

docker exec "$cid" createdb -U postgres native_ready_sweep
run_case native_ready_sweep predecessors_postgres bounded_ready_sweep_revisits_newly_unblocked_work

docker exec "$cid" createdb -U postgres native_backend_loss
run_case native_backend_loss backend_loss_postgres lost_worker_session_cannot_publish_or_dispatch_again

docker exec "$cid" createdb -U postgres native_trigger_delivery
run_case native_trigger_delivery trigger_delivery_postgres trigger_delivery_races_and_recovers_after_dispatcher_exit

docker exec "$cid" createdb -U postgres native_catalog_task
run_case native_catalog_task catalog_task_postgres exact_catalog_task_waits_then_replays_under_intent_lock

docker exec "$cid" createdb -U postgres native_cancellation
run_case native_cancellation cancellation_postgres cancellation_and_completion_arbitrate_on_the_invocation

docker exec "$cid" createdb -U postgres native_checkpoint
run_case native_checkpoint checkpoint_postgres checkpoint_races_rollback_and_exact_replay

docker exec "$cid" createdb -U postgres native_write_scope
run_case native_write_scope write_scope_postgres declared_overlap_arbitrates_without_blocking_other_assets

docker exec "$cid" createdb -U postgres native_once_source
run_case native_once_source once_admission_postgres seed_once_restore_source
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-once.dump native_once_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_once_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_once_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_once_restored /tmp/native-once.dump
run_case native_once_restored once_admission_postgres restore_retains_once_admission

docker exec "$cid" createdb -U postgres native_gated_once_source
run_case native_gated_once_source gated_once_postgres seed_gated_once_restore_source
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-gated-once.dump native_gated_once_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_gated_once_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_gated_once_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_gated_once_restored /tmp/native-gated-once.dump
run_case native_gated_once_restored gated_once_postgres restore_retains_gated_once_admission_and_seal

docker exec "$cid" createdb -U postgres native_once_recovery_source
run_case native_once_recovery_source once_recovery_postgres seed_once_recovery_restore_source
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-once-recovery.dump native_once_recovery_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_once_recovery_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_once_recovery_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_once_recovery_restored /tmp/native-once-recovery.dump
run_case native_once_recovery_restored once_recovery_postgres restore_retains_once_recovery_audits

docker exec "$cid" createdb -U postgres native_once_runtime
run_case native_once_runtime once_recovery_postgres once_replacement_runtime_requires_fresh_acknowledgments

docker exec "$cid" createdb -U postgres native_once_first_attempt
run_case native_once_first_attempt once_recovery_postgres planned_gated_once_runtime_requires_fresh_acknowledgments

docker exec "$cid" createdb -U postgres native_once_operator
run_case native_once_operator once_recovery_postgres peer_once_operator_records_only_exact_audit

docker exec "$cid" createdb -U postgres native_once_plan
run_case native_once_plan once_recovery_postgres planned_gated_once_pins_and_predecessors

docker exec "$cid" createdb -U postgres native_once_discovery
run_case native_once_discovery once_recovery_postgres gated_once_discovery_pages

docker exec "$cid" createdb -U postgres native_stable_partition_once
run_case native_stable_partition_once stable_partition_once_postgres stable_partition_once_guard_survives_membership_successor

# R32 once-only cases P29-P32/W19/W20; the held lease-loss scope must survive a hard restart.
docker exec "$cid" createdb -U postgres native_once_cases_lease
run_case native_once_cases_lease once_only_cases_postgres lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it
docker exec "$cid" createdb -U postgres native_once_cases_completed
run_case native_once_cases_completed once_only_cases_postgres completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy
docker exec "$cid" createdb -U postgres native_once_cases_release
run_case native_once_cases_release once_only_cases_postgres exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate
docker exec "$cid" createdb -U postgres native_once_cases_release_restore
run_case native_once_cases_release_restore once_only_cases_postgres exclusion_release_race_and_inactive_restore_keep_one_decision
docker kill --signal=KILL "$cid" >/dev/null
docker start "$cid" >/dev/null
ready
run_case native_once_cases_lease once_only_cases_postgres lease_loss_held_scope_survives_server_restart

docker exec "$cid" createdb -U postgres native_protected_source
run_case native_protected_source protected_postgres admission_race_regrouping_loss_and_rollback
docker exec "$cid" createdb -U postgres native_protected_resource_loss
run_case native_protected_resource_loss protected_postgres resource_hold_survives_live_worker_lease_loss
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-protected.dump native_protected_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_protected_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_protected_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_protected_restored /tmp/native-protected.dump
run_case native_protected_restored protected_postgres restore_retains_admission_and_hold

docker exec "$cid" createdb -U postgres native_protected_consumption
run_case native_protected_consumption protected_consumption_postgres exact_protected_consumption_accepts_only_verified_success
docker exec "$cid" createdb -U postgres native_gated_reservation
run_case native_gated_reservation protected_consumption_postgres gated_route_reservation_is_atomic_and_does_not_grant_dispatch
docker exec "$cid" pg_dump -U postgres --format=custom --file=/tmp/native-gate.dump native_gated_reservation
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c 'ALTER DATABASE native_gated_reservation ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_gated_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error --no-owner --no-privileges --dbname=native_gated_restored /tmp/native-gate.dump
run_case native_gated_restored protected_consumption_postgres seal_history_survives_postgres_restore
docker exec "$cid" createdb -U postgres native_seal_refusal
run_case native_seal_refusal protected_consumption_postgres seal_port_refuses_authorized_gate_and_conflicting_seal_before_any_write
docker exec "$cid" createdb -U postgres native_gated_runtime
run_case native_gated_runtime protected_consumption_postgres gated_runtime_requires_fresh_postgres_acknowledgement
docker exec "$cid" createdb -U postgres native_pending_protected_claim
run_case native_pending_protected_claim protected_consumption_postgres pending_protected_claim_arbitrates_with_confirmation_on_progress_scope
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-protected-consumption.dump native_protected_consumption
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_protected_consumption ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_protected_consumption_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_protected_consumption_restored /tmp/native-protected-consumption.dump
run_case native_protected_consumption_restored protected_consumption_postgres restore_binds_protected_consumption_to_confirmation

docker exec "$cid" createdb -U postgres native_reconciliation
run_case native_reconciliation protected_consumption_postgres reconciliation_rechecks_holds_and_rolls_back_or_accepts_once
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-reconciliation.dump native_reconciliation
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_reconciliation ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_reconciliation_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_reconciliation_restored /tmp/native-reconciliation.dump
run_case native_reconciliation_restored protected_consumption_postgres reconciliation_restore_preserves_audit_and_original_attempt

docker exec "$cid" createdb -U postgres native_repeat_source
run_case native_repeat_source protected_consumption_postgres deliberate_repeat::postgres_audit_is_atomic_and_arbitrates_with_reconciliation
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-repeat.dump native_repeat_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_repeat_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_repeat_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_repeat_restored /tmp/native-repeat.dump
run_case native_repeat_restored protected_consumption_postgres deliberate_repeat::postgres_restore_reads_repeat_audit_without_admission

docker exec "$cid" createdb -U postgres native_repeat_use_source
run_case native_repeat_use_source protected_consumption_postgres deliberate_repeat::reservation::postgres_repeat_reservation_is_atomic_and_one_shot
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-repeat-use.dump native_repeat_use_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_repeat_use_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_repeat_use_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_repeat_use_restored /tmp/native-repeat-use.dump
run_case native_repeat_use_restored protected_consumption_postgres deliberate_repeat::reservation::postgres_restore_preserves_spent_repeat

docker exec "$cid" createdb -U postgres native_held_resolution_source
run_case native_held_resolution_source protected_consumption_postgres deliberate_repeat::held_resolution::postgres_held_resolution_rolls_back_and_arbitrates
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-held-resolution.dump native_held_resolution_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_held_resolution_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_held_resolution_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_held_resolution_restored /tmp/native-held-resolution.dump
run_case native_held_resolution_restored protected_consumption_postgres deliberate_repeat::held_resolution::postgres_restore_retains_held_resolution_history

docker exec "$cid" createdb -U postgres native_hold_inspection
run_case native_hold_inspection protected_postgres hold_inspection_pages_reservations_without_resolving

docker exec "$cid" createdb -U postgres native_release_source
run_case native_release_source protected_postgres assessed_release_races_and_rolls_back_without_enabling_repeat
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-release.dump native_release_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_release_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_release_restored
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_release_restored /tmp/native-release.dump
run_case native_release_restored protected_postgres restore_validates_assessed_release_history

# The seed process exits before the cut (no source workers or other writers).
# Only this fixture owns the credentials; do not route anything to the clone.
docker exec "$cid" createdb -U postgres native_restore_source
run_case native_restore_source restore_postgres seed_restore_source
docker exec "$cid" pg_dump -U postgres --format=custom \
    --file=/tmp/native-restore.dump native_restore_source
docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
    'ALTER DATABASE native_restore_source ALLOW_CONNECTIONS false'
docker exec "$cid" createdb -U postgres native_restore_target
docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
    --no-owner --no-privileges --dbname=native_restore_target /tmp/native-restore.dump
run_case native_restore_target restore_postgres stage_verify_and_activate_dump

if [[ ${1:-} == --with-minio ]]; then
    minio=$(docker run -d --pull=never -p 127.0.0.1::9000 \
        -e MINIO_ROOT_USER=fixture-user -e MINIO_ROOT_PASSWORD=fixture-password \
        minio/minio:RELEASE.2024-08-17T01-24-54Z server /data)
    export RUSTFLOW_TEST_MINIO="http://$(docker port "$minio" 9000/tcp)"
    for ((i = 0; i < 60; i++)); do
        if curl -fsS --noproxy '*' --max-time 1 "$RUSTFLOW_TEST_MINIO/minio/health/ready" >/dev/null 2>&1; then break; fi
        sleep 0.5
    done
    curl -fsS --noproxy '*' --max-time 2 "$RUSTFLOW_TEST_MINIO/minio/health/ready" >/dev/null
    docker exec "$cid" createdb -U postgres native_s3_result
    docker exec "$cid" createdb -U postgres native_fixture_destination
    run_case native_s3_result s3_bundle_postgres exact_s3_version_is_accepted_with_the_fenced_result
    docker exec "$cid" pg_dump -U postgres --format=custom \
        --file=/tmp/native-s3-result.dump native_s3_result
    docker exec "$cid" psql -U postgres -v ON_ERROR_STOP=1 -c \
        'ALTER DATABASE native_s3_result ALLOW_CONNECTIONS false'
    docker exec "$cid" createdb -U postgres native_s3_restored
    docker exec "$cid" pg_restore -U postgres --single-transaction --exit-on-error \
        --no-owner --no-privileges --dbname=native_s3_restored /tmp/native-s3-result.dump
    run_case native_s3_restored s3_bundle_postgres s3_materializations_survive_inactive_restore
fi
