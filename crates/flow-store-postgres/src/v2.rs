//! PostgreSQL implementation of the `flow-store-api` row interface.
//!
//! Loads and typed writes only: every lifecycle rule is in `flow-engine`.
//! Independent of the route-based preview code in this crate and of
//! `flow-store`.
//!
//! A write transaction runs at READ COMMITTED and takes row locks in the
//! contract's order (`flow-store-api/ARCHITECTURE.md`, "Lock order"):
//! deployment, run, worker, the command's invocation, its attempt, `waiting`
//! dependants ascending, the propagation row. Dependants are locked in one
//! statement and their predecessors' states are read in a later one, so two
//! completions of two predecessors of one dependant serialise on it and the
//! second sees the first. A read transaction is REPEATABLE READ READ ONLY and
//! locks nothing.
//!
//! The schema is `schema::render_postgres(schema)`, nothing else. The store
//! takes any connected [`postgres::Client`]: a Unix socket, TCP or TLS
//! session is the caller's choice (`crate::transport::Endpoint` makes one
//! from a URL). [`PostgresStore::open_with`] also replaces a lost session.
//! Every statement is prepared once per connection, so each load and each
//! mutation is one exchange.

use flow_model::native_task::{Fence, InvocationId, valid_key};
use flow_store_api::schema::{FORMAT, render_postgres};
use flow_store_api::*;
use flow_store_api::{automation, retention, values};
use postgres::error::SqlState;
use postgres::types::ToSql;
use postgres::{Client, GenericClient, IsolationLevel, Row, Statement, Transaction};

mod read;
pub mod roles;

fn db(error: postgres::Error) -> StoreError {
    match error.code() {
        Some(code)
            if *code == SqlState::T_R_SERIALIZATION_FAILURE
                || *code == SqlState::T_R_DEADLOCK_DETECTED
                || *code == SqlState::LOCK_NOT_AVAILABLE
                || *code == SqlState::QUERY_CANCELED =>
        {
            // The server's code and message, not only "db error".
            StoreError::Transient(match error.as_db_error() {
                Some(db) => format!("{} ({})", db.message(), db.code().code()),
                None => error.to_string(),
            })
        }
        // A login without the privilege (a read-only member, or a login that
        // is no member of the deployment's roles): named, not opaque.
        Some(code) if *code == SqlState::INSUFFICIENT_PRIVILEGE => {
            StoreError::Denied(match error.as_db_error() {
                Some(db) => db.message().to_owned(),
                None => error.to_string(),
            })
        }
        // Integrity constraints and the rendered schema's own guards.
        Some(code) if code.code().starts_with("23") || *code == SqlState::RAISE_EXCEPTION => {
            StoreError::Conflict(error.to_string())
        }
        // No server answer: the session is gone (closed, reset, timed out).
        // Nothing of an uncommitted transaction survives that, so the
        // command can be repeated on a new session; a commit whose answer is
        // lost is `CommitOutcome::Unknown` instead (`commit`).
        None if lost(&error) => StoreError::Transient(format!("connection lost: {error}")),
        _ => StoreError::Backend(Box::new(error)),
    }
}

fn lost(error: &postgres::Error) -> bool {
    use std::error::Error as _;
    error.as_db_error().is_none()
        && (error.is_closed()
            || error
                .source()
                .is_some_and(|source| source.is::<std::io::Error>()))
}

fn corrupt(what: impl Into<String>) -> StoreError {
    StoreError::Corrupt(what.into())
}

macro_rules! queries {
    ($($name:ident = $sql:expr;)+) => {
        #[derive(Clone, Copy)]
        #[allow(non_camel_case_types, clippy::upper_case_acronyms)]
        enum Q { $($name),+ }

        const QUERIES: &[&str] = &[$($sql),+];
    };
}

// `@` is the quoted schema prefix. `/*lock*/ ...` ends a statement whose lock
// clause is dropped in read transactions; both forms are prepared.
queries! {
    DEPLOYMENT = "SELECT namespace, incarnation, active, format, limits,
        floor(extract(epoch FROM now()) * 1000)::bigint
        FROM @deployment WHERE singleton = 1 /*lock*/ FOR SHARE";
    DEPLOYMENT_EXCLUSIVE = "SELECT namespace, incarnation, active, format, limits,
        floor(extract(epoch FROM now()) * 1000)::bigint
        FROM @deployment WHERE singleton = 1 /*lock*/ FOR UPDATE";
    FRESH_ID = "SELECT replace(gen_random_uuid()::text, '-', '')";
    // A run that does not exist yet cannot be row-locked; this transaction
    // lock on its key is lock 2 for a first submission.
    SUBMIT_KEY = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))";
    // Only submissions insert invocations and each holds the key lock, so the
    // count in the same statement is current.
    SUBMIT_RUN = "SELECT r.run, r.revision, r.parameters, r.created_at_ms,
        r.deadline_at_ms, r.max_running, r.tasks, r.sealed, r.cancel_requested_at_ms, r.flow, r.context,
        (SELECT count(*) FROM @invocation c WHERE c.run = r.run)
        FROM @run r WHERE r.run = $1 /*lock*/ FOR UPDATE";
    RUN_EXCLUSIVE = "SELECT r.run, r.revision, r.parameters, r.created_at_ms, r.deadline_at_ms,
        r.max_running, r.tasks, r.sealed, r.cancel_requested_at_ms, r.flow, r.context
        FROM @run r WHERE r.run = $1 /*lock*/ FOR UPDATE";
    INVOCATION_COUNT = "SELECT count(*) FROM @invocation WHERE run = $1";
    RUN = "SELECT r.run, r.revision, r.parameters, r.created_at_ms, r.deadline_at_ms,
        r.max_running, r.tasks, r.sealed, r.cancel_requested_at_ms, r.flow, r.context
        FROM @run r WHERE r.run = $1 /*lock*/ FOR SHARE";
    // Lock 2 of a claim: exclusive only when the run has a budget, because
    // the budget counts rows of that run. `max_running` is immutable.
    RUN_FOR_CLAIM = "WITH s AS (SELECT * FROM @run WHERE run = $1 AND max_running IS NULL
            FOR SHARE),
        x AS (SELECT * FROM @run WHERE run = $1 AND max_running IS NOT NULL FOR UPDATE)
        SELECT r.run, r.revision, r.parameters, r.created_at_ms, r.deadline_at_ms,
            r.max_running, r.tasks, r.sealed, r.cancel_requested_at_ms, r.flow, r.context
        FROM (SELECT * FROM s UNION ALL SELECT * FROM x) r";
    INVOCATION = "SELECT i.run, i.revision, i.task, i.state, i.epoch, i.retries_used,
        i.not_before_ms, i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs,
        i.output_contract, i.output_slots, i.loss_policy, i.queue, i.trigger_rule, i.retry,
        i.failure, i.cancel_requested, i.writes, i.once, i.placement, i.checkpoint, i.assets,
        i.gate
        FROM @invocation i WHERE i.run = $1 AND i.task = $2 AND i.revision = $3
        /*lock*/ FOR UPDATE";
    // Claim discovery on `invocation_claimable`, in claim order. `$1` is the
    // served queues (empty: every queue), `$2` the store time a candidate
    // must be due by: a row that is not due is never locked, so a wake that
    // skips locked waiters never misses a parked one. Skips rows another
    // transaction holds.
    DISCOVER = "SELECT i.run, i.revision, i.task, i.state, i.epoch, i.retries_used,
        i.not_before_ms, i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs,
        i.output_contract, i.output_slots, i.loss_policy, i.queue, i.trigger_rule, i.retry,
        i.failure, i.cancel_requested, i.writes, i.once, i.placement, i.checkpoint, i.assets,
        i.gate
        FROM @invocation i
        WHERE i.state IN ('ready', 'retry_wait', 'deferred') AND i.not_before_ms <= $2
          AND (cardinality($1::text[]) = 0 OR i.queue = ANY($1))
          AND EXISTS (SELECT 1 FROM @run r WHERE r.run = i.run AND r.sealed)
        ORDER BY i.not_before_ms, i.run, i.task LIMIT 1 /*lock*/ FOR UPDATE OF i SKIP LOCKED";
    DISCOVER_AFTER = "SELECT i.run, i.revision, i.task, i.state, i.epoch, i.retries_used,
        i.not_before_ms, i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs,
        i.output_contract, i.output_slots, i.loss_policy, i.queue, i.trigger_rule, i.retry,
        i.failure, i.cancel_requested, i.writes, i.once, i.placement, i.checkpoint, i.assets,
        i.gate
        FROM @invocation i
        WHERE i.state IN ('ready', 'retry_wait', 'deferred') AND i.not_before_ms <= $5
          AND (i.not_before_ms, i.run, i.task) > ($2, $3, $4)
          AND (cardinality($1::text[]) = 0 OR i.queue = ANY($1))
          AND EXISTS (SELECT 1 FROM @run r WHERE r.run = i.run AND r.sealed)
        ORDER BY i.not_before_ms, i.run, i.task LIMIT 1 /*lock*/ FOR UPDATE OF i SKIP LOCKED";
    // Lock 3, with the run's running count read after lock 2 is held.
    WORKER = "SELECT w.incarnation, w.deployment_incarnation, w.logical_id, w.host,
        w.registered_at_ms, w.capability_revision, w.drain_requested_at_ms, w.last_seen_at_ms,
        w.named, w.exited_at_ms,
        (SELECT count(*) FROM @invocation c WHERE c.run = $2 AND c.state = 'running')
        FROM @worker w WHERE w.incarnation = $1 /*lock*/ FOR SHARE";
    RUNNING = "SELECT count(*) FROM @invocation WHERE run = $1 AND state = 'running'";
    CLAIM_PREDECESSORS = "SELECT e.predecessor, e.kind, e.slot, e.parameter, e.optional,
        p.state, a.commit_id, a.epoch, a.attempt, a.status, a.outcome, a.accepted_at_ms,
        e.binding, e.seen
        FROM @edge e JOIN @invocation p ON p.run = e.run AND p.task = e.predecessor
        LEFT JOIN @binding b ON b.run = e.run AND b.task = e.predecessor
        LEFT JOIN @acceptance a ON a.commit_id = coalesce(b.commit_id,
            (SELECT own.commit_id FROM @acceptance own
             WHERE own.run = e.run AND own.task = e.predecessor))
        WHERE e.run = $1 AND e.task = $2 ORDER BY e.predecessor, e.binding";
    // Lock 5: the fence's attempt, when it belongs to the fence's invocation.
    ATTEMPT_OF = "SELECT a.id, a.run, a.task, a.epoch, a.worker_incarnation,
        a.deployment_incarnation, a.state, a.lease_until_ms, a.started_at_ms, a.ended_at_ms,
        a.commit_id, a.status, a.outcome, a.failure_class, a.report, i.revision, a.placement
        FROM @attempt a JOIN @invocation i ON i.run = a.run AND i.task = a.task
        WHERE a.id = $1 AND a.run = $2 AND a.task = $3 /*lock*/ FOR UPDATE OF a";
    ATTEMPT_BY_ID = "SELECT a.id, a.run, a.task, a.epoch, a.worker_incarnation,
        a.deployment_incarnation, a.state, a.lease_until_ms, a.started_at_ms, a.ended_at_ms,
        a.commit_id, a.status, a.outcome, a.failure_class, a.report, i.revision, a.placement
        FROM @attempt a JOIN @invocation i ON i.run = a.run AND i.task = a.task
        WHERE a.id = $1";
    ATTEMPT_BY_COMMIT = "SELECT a.id, a.run, a.task, a.epoch, a.worker_incarnation,
        a.deployment_incarnation, a.state, a.lease_until_ms, a.started_at_ms, a.ended_at_ms,
        a.commit_id, a.status, a.outcome, a.failure_class, a.report, i.revision, a.placement
        FROM @attempt a JOIN @invocation i ON i.run = a.run AND i.task = a.task
        WHERE a.commit_id = $1";
    ATTEMPT_AT = "SELECT a.id, a.run, a.task, a.epoch, a.worker_incarnation,
        a.deployment_incarnation, a.state, a.lease_until_ms, a.started_at_ms, a.ended_at_ms,
        a.commit_id, a.status, a.outcome, a.failure_class, a.report, i.revision, a.placement
        FROM @attempt a JOIN @invocation i ON i.run = a.run AND i.task = a.task
        WHERE a.run = $1 AND a.task = $2 AND a.epoch = $3 /*lock*/ FOR UPDATE OF a";
    SUCCESSORS = "SELECT task FROM @edge WHERE run = $1 AND predecessor = $2
        AND binding = 0 ORDER BY task LIMIT $3";
    SUCCESSORS_AFTER = "SELECT task FROM @edge WHERE run = $1 AND predecessor = $2
        AND binding = 0 AND task > $3 ORDER BY task LIMIT $4";
    // Lock 6: the `waiting` ones among `(run, task)` pairs, ascending.
    WAITING = "SELECT i.run, i.revision, i.task, i.state, i.epoch, i.retries_used,
        i.not_before_ms, i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs,
        i.output_contract, i.output_slots, i.loss_policy, i.queue, i.trigger_rule, i.retry,
        i.failure, i.cancel_requested, i.writes, i.once, i.placement, i.checkpoint, i.assets,
        i.gate, i.predecessors_open, i.predecessors_succeeded, i.predecessors_failed,
        i.predecessors_skipped, i.predecessors_ordering
        FROM @invocation i JOIN unnest($1::text[], $2::text[]) AS k(run, task)
          ON i.run = k.run AND i.task = k.task
        WHERE i.state = 'waiting' ORDER BY i.run, i.task /*lock*/ FOR UPDATE OF i";
    // Always a statement after `WAITING`, so it sees every commit before the
    // lock. With `$3` only the edge from that predecessor.
    DEPENDANT_PREDECESSORS = "SELECT e.run, e.task, e.predecessor, p.state, e.kind, e.seen
        FROM @edge e JOIN unnest($1::text[], $2::text[]) AS k(run, task)
          ON e.run = k.run AND e.task = k.task
        JOIN @invocation p ON p.run = e.run AND p.task = e.predecessor
        WHERE e.binding = 0
        ORDER BY e.run, e.task, e.predecessor";
    // The edge from $3 and the edges not counted yet (partial index
    // `edge_pending`), each by its own index.
    DEPENDANT_EDGE = "SELECT e.run, e.task, e.predecessor, p.state, e.kind, e.seen
        FROM @edge e JOIN unnest($1::text[], $2::text[]) AS k(run, task)
          ON e.run = k.run AND e.task = k.task
        JOIN @invocation p ON p.run = e.run AND p.task = e.predecessor
        WHERE e.binding = 0 AND e.predecessor = $3::text
        UNION ALL
        SELECT e.run, e.task, e.predecessor, p.state, e.kind, e.seen
        FROM @edge e JOIN unnest($1::text[], $2::text[]) AS k(run, task)
          ON e.run = k.run AND e.task = k.task
        JOIN @invocation p ON p.run = e.run AND p.task = e.predecessor
        WHERE e.binding = 0 AND e.seen IN ('pending') AND e.predecessor <> $3::text
        ORDER BY 1, 2, 3";
    // Written only under the invocation's own lock (4 or 6).
    COUNT_PREDECESSORS = "UPDATE @invocation i SET predecessors_open = k.open,
        predecessors_succeeded = k.succeeded, predecessors_failed = k.failed,
        predecessors_skipped = k.skipped, predecessors_ordering = k.ordering
        FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::bigint[],
          $6::bigint[], $7::bigint[], $8::bigint[], $9::bigint[], $10::bigint[], $11::bigint[],
          $12::bigint[])
          AS k(run, task, was_open, was_succeeded, was_failed, was_skipped, was_ordering,
            open, succeeded, failed, skipped, ordering)
        WHERE i.run = k.run AND i.task = k.task AND i.predecessors_open = k.was_open
          AND i.predecessors_succeeded = k.was_succeeded AND i.predecessors_failed = k.was_failed
          AND i.predecessors_skipped = k.was_skipped AND i.predecessors_ordering = k.was_ordering";
    SEE_EDGES = "UPDATE @edge e SET seen = k.seen
        FROM unnest($3::text[], $4::text[]) AS k(predecessor, seen)
        WHERE e.run = $1 AND e.task = $2 AND e.predecessor = k.predecessor AND e.binding = 0";
    RUN_PAGE = "SELECT i.run, i.revision, i.task, i.state, i.epoch, i.retries_used,
        i.not_before_ms, i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs,
        i.output_contract, i.output_slots, i.loss_policy, i.queue, i.trigger_rule, i.retry,
        i.failure, i.cancel_requested, i.writes, i.once, i.placement, i.checkpoint, i.assets,
        i.gate
        FROM @invocation i WHERE i.run = $1 ORDER BY i.task LIMIT $2 /*lock*/ FOR UPDATE";
    RUN_PAGE_AFTER = "SELECT i.run, i.revision, i.task, i.state, i.epoch, i.retries_used,
        i.not_before_ms, i.deadline_at_ms, i.attempt_timeout_ms, i.definition, i.inputs,
        i.output_contract, i.output_slots, i.loss_policy, i.queue, i.trigger_rule, i.retry,
        i.failure, i.cancel_requested, i.writes, i.once, i.placement, i.checkpoint, i.assets,
        i.gate
        FROM @invocation i WHERE i.run = $1 AND i.task > $3 ORDER BY i.task LIMIT $2
        /*lock*/ FOR UPDATE";
    RUN_PAGE_ATTEMPTS = "SELECT a.id, a.run, a.task, a.epoch, a.worker_incarnation,
        a.deployment_incarnation, a.state, a.lease_until_ms, a.started_at_ms, a.ended_at_ms,
        a.commit_id, a.status, a.outcome, a.failure_class, a.report, i.revision, a.placement
        FROM @attempt a JOIN @invocation i ON i.run = a.run AND i.task = a.task
        JOIN unnest($2::text[], $3::bigint[]) AS k(task, epoch)
          ON a.task = k.task AND a.epoch = k.epoch
        WHERE a.run = $1 ORDER BY a.task /*lock*/ FOR UPDATE OF a";
    PROPAGATION_PEEK = "SELECT run, task, after_task FROM @propagation
        ORDER BY run, task LIMIT 1";
    // Lock 7, taken after the dependants it names.
    PROPAGATION = "SELECT after_task FROM @propagation WHERE run = $1 AND task = $2
        /*lock*/ FOR UPDATE";
    WAITING_SCAN = "SELECT i.run, i.task FROM @invocation i JOIN @run r ON r.run = i.run
        WHERE i.state = 'waiting' AND r.sealed ORDER BY i.run, i.task LIMIT $1";
    WAITING_SCAN_AFTER = "SELECT i.run, i.task FROM @invocation i JOIN @run r ON r.run = i.run
        WHERE i.state = 'waiting' AND r.sealed AND (i.run, i.task) > ($2, $3)
        ORDER BY i.run, i.task LIMIT $1";
    OUTPUTS = "SELECT commit_id, slot, codec_contract, representation, store, bytes, size,
        digest, expired_at_ms FROM @output WHERE commit_id = $1 ORDER BY slot";
    MATERIALIZATIONS = "SELECT commit_id, asset, partition_key, run, task, epoch, attempt,
        slot, size, digest, accepted_at_ms, coverage, order_key FROM @materialization
        WHERE commit_id = $1 ORDER BY asset, partition_key";
    CHECK_RESULTS = "SELECT commit_id, check_name, asset, partition_key, run, task, severity,
        verdict, accepted_at_ms FROM @check_result WHERE commit_id = $1
        ORDER BY check_name, partition_key";
    OUTPUT_SCHEMAS = "SELECT o.commit_id, o.slot, o.run, o.task, o.schema_digest,
        o.row_count, o.shape, s.digest, s.format, s.body FROM @output_schema o
        JOIN @observed_schema s ON s.digest = o.schema_digest WHERE o.commit_id = $1
        ORDER BY o.slot";
    CHECKPOINT = "SELECT run, task, epoch, commit_id, codec_contract, representation, store,
        bytes, size, digest, delay_ms, wake_at_ms, committed_at_ms FROM @checkpoint
        WHERE run = $1 AND task = $2 AND ($3::bigint IS NULL OR epoch = $3)
        ORDER BY epoch DESC LIMIT 1";
    // Guard 8, one exchange each: the output rows without their values and
    // the unavailability records of a set of commits.
    OUTPUT_HEADS = "SELECT commit_id, slot, codec_contract, representation, store, size, digest,
        expired_at_ms FROM @output WHERE commit_id = ANY($1) ORDER BY commit_id, slot";
    UNAVAILABLE_OF = "SELECT commit_id, slot, state, fault, run, task, epoch, reported_at_ms,
        reports, cleared_at_ms, policy_generation FROM @input_unavailable WHERE commit_id = ANY($1)
        ORDER BY commit_id, slot";
    UNAVAILABLE_OPEN = "SELECT commit_id, slot, state, fault, run, task, epoch, reported_at_ms,
        reports, cleared_at_ms, policy_generation FROM @input_unavailable WHERE state = 'open'
        ORDER BY commit_id, slot LIMIT $1";
    UNAVAILABLE_OPEN_AFTER = "SELECT commit_id, slot, state, fault, run, task, epoch,
        reported_at_ms, reports, cleared_at_ms, policy_generation FROM @input_unavailable
        WHERE state = 'open' AND (commit_id, slot) > ($2, $3)
        ORDER BY commit_id, slot LIMIT $1";
    PUT_UNAVAILABLE = "INSERT INTO @input_unavailable (commit_id, slot, state, fault, run, task,
        epoch, reported_at_ms, reports, cleared_at_ms, policy_generation)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        ON CONFLICT (commit_id, slot) DO UPDATE SET state = excluded.state,
        fault = excluded.fault, run = excluded.run, task = excluded.task,
        epoch = excluded.epoch, reported_at_ms = excluded.reported_at_ms,
        reports = excluded.reports, cleared_at_ms = excluded.cleared_at_ms,
        policy_generation = excluded.policy_generation";
    EXPIRING = "SELECT a.run, i.revision, a.task, a.lease_until_ms
        FROM @attempt a JOIN @invocation i ON i.run = a.run AND i.task = a.task
        WHERE a.state = 'running' ORDER BY a.lease_until_ms, a.run, a.task LIMIT $1";
    RUNS = "SELECT run, revision, parameters, created_at_ms, deadline_at_ms, max_running,
        tasks, sealed, cancel_requested_at_ms, flow, context FROM @run ORDER BY run LIMIT $1";
    RUNS_AFTER = "SELECT run, revision, parameters, created_at_ms, deadline_at_ms, max_running,
        tasks, sealed, cancel_requested_at_ms, flow, context FROM @run WHERE run > $2 ORDER BY run LIMIT $1";
    EVENTS = "SELECT run, task, epoch, kind, commit_id, at_ms FROM @event_outbox
        ORDER BY seq LIMIT $1";
    RUN_PLAIN = "SELECT r.run, r.revision, r.parameters, r.created_at_ms, r.deadline_at_ms,
        r.max_running, r.tasks, r.sealed, r.cancel_requested_at_ms, r.flow, r.context
        FROM @run r WHERE r.run = $1";
    RUN_STATES = "SELECT state, count(*) FROM @invocation WHERE run = $1 GROUP BY state";
    // `TriggerRule::FAILED_HOOK_SQL`: failed follow-up hooks.
    RUN_FAILED_HOOKS = "SELECT count(*) FROM @invocation i WHERE i.run = $1
        AND i.state = 'failed' AND i.trigger_rule IN ('on_success', 'on_failure')";
    SET_DEPLOYMENT = "UPDATE @deployment SET incarnation = $2, active = $3
        WHERE singleton = 1 AND incarnation = $1";
    INSERT_INCARNATION = "INSERT INTO @deployment_incarnation (incarnation, activated_at_ms)
        VALUES ($1, $2)";
    INSERT_PLAN = "INSERT INTO @plan (revision, document) VALUES ($1, $2)
        ON CONFLICT (revision) DO NOTHING";
    PLAN_DOCUMENT = "SELECT document FROM @plan WHERE revision = $1";
    INSERT_RUN = "INSERT INTO @run (run, revision, parameters, created_at_ms, deadline_at_ms,
        max_running, tasks, sealed, cancel_requested_at_ms, flow, context)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
    SEAL_RUN = "UPDATE @run SET sealed = true WHERE run = $1 AND NOT sealed";
    REQUEST_RUN_CANCEL = "UPDATE @run SET cancel_requested_at_ms = $2
        WHERE run = $1 AND cancel_requested_at_ms IS NULL";
    // A submission page in one exchange per table.
    INSERT_INVOCATIONS = "INSERT INTO @invocation (run, revision, task, state, epoch,
        retries_used, not_before_ms, deadline_at_ms, attempt_timeout_ms, definition, inputs,
        output_contract, output_slots, loss_policy, queue, trigger_rule, retry, failure,
        cancel_requested, writes, once, placement, checkpoint, assets, gate,
        predecessors_open, predecessors_succeeded, predecessors_failed, predecessors_skipped,
        predecessors_ordering)
        SELECT *, 0, 0, 0, 0, 0 FROM unnest($1::text[], $2::text[], $3::text[], $4::text[],
        $5::bigint[], $6::bigint[], $7::bigint[], $8::bigint[], $9::bigint[], $10::text[],
        $11::text[], $12::text[], $13::text[], $14::text[], $15::text[], $16::text[],
        $17::text[], $18::text[], $19::boolean[], $20::text[], $21::boolean[], $22::text[],
        $23::text[], $24::text[], $25::text[])";
    INSERT_EDGES = "INSERT INTO @edge (run, task, predecessor, kind, slot, parameter, optional,
        binding, seen)
        SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[],
        $6::text[], $7::boolean[], $8::bigint[], $9::text[])";
    INSERT_WORKER = "INSERT INTO @worker (incarnation, deployment_incarnation, logical_id,
        host, registered_at_ms, capability_revision, drain_requested_at_ms, last_seen_at_ms,
        named, exited_at_ms)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";
    EXIT_WORKER = "UPDATE @worker SET exited_at_ms = $2
        WHERE incarnation = $1 AND exited_at_ms IS NULL";
    TOUCH_WORKER = "UPDATE @worker SET last_seen_at_ms = $2
        WHERE incarnation = $1 AND last_seen_at_ms < $2";
    // The rendered `worker_no_delete` guard refuses a referenced row.
    DELETE_WORKERS = "DELETE FROM @worker WHERE incarnation = ANY($1::text[])";
    UNREFERENCED_WORKERS = "SELECT w.incarnation, w.deployment_incarnation, w.logical_id,
        w.host, w.registered_at_ms, w.capability_revision, w.drain_requested_at_ms,
        w.last_seen_at_ms, w.named, w.exited_at_ms
        FROM @worker w
        WHERE ($2::text IS NULL OR w.incarnation > $2)
          AND NOT EXISTS (SELECT 1 FROM @attempt a WHERE a.worker_incarnation = w.incarnation)
          AND NOT EXISTS (SELECT 1 FROM @domain d WHERE d.owner = w.incarnation)
        ORDER BY w.incarnation LIMIT $1";
    // After lock 1 and before every other lock of a maintenance command.
    MAINTENANCE = "SELECT kind, scope, state, epoch, owner_incarnation, lease_until_ms,
        due_at_ms, \"cursor\", last_success_at_ms, last_items, total_items, last_error,
        changed_at_ms
        FROM @maintenance_job ORDER BY kind, scope /*lock*/ FOR UPDATE";
    UPDATE_MAINTENANCE = "UPDATE @maintenance_job SET state = $4, epoch = $5,
        owner_incarnation = $6, lease_until_ms = $7, due_at_ms = $8, \"cursor\" = $9,
        last_success_at_ms = $10, last_items = $11, total_items = $12, last_error = $13,
        changed_at_ms = $14
        WHERE kind = $1 AND scope = $2 AND epoch = $3";
    INSERT_CAPABILITY = "INSERT INTO @capability (revision, document) VALUES ($1, $2)
        ON CONFLICT (revision) DO NOTHING";
    CAPABILITY = "SELECT document FROM @capability WHERE revision = $1";
    SET_WORKER_CAPABILITY = "UPDATE @worker SET capability_revision = $3
        WHERE incarnation = $1 AND capability_revision = $2";
    INSERT_POLICY = "INSERT INTO @route_policy (generation, revision, document, published_at_ms)
        VALUES ($1, $2, $3, $4)";
    POLICY_HEAD = "SELECT generation, revision, document, published_at_ms FROM @route_policy
        ORDER BY generation DESC LIMIT 1";
    // A claim that would admit in a deployment with limits reads them: one
    // prepared exchange.
    LIMITS = "SELECT \"name\", state, slots, members, revision, changed_at_ms, rate_count,
        rate_period_ms, burst, jitter_pct, next_unit_ms, paused_until_ms, pause, on_throttle
        FROM @named_limit ORDER BY \"name\"";
    INSERT_TASK_GROUP = "INSERT INTO @task_group (policy, name, tasks, children)
        VALUES ($1, $2, $3, $4)";
    TASK_GROUPS = "SELECT policy, name, tasks, children FROM @task_group WHERE policy = $1
        ORDER BY name";
    INSERT_DOMAIN = "INSERT INTO @domain (name, generation, owner, changed_at_ms)
        VALUES ($1, $2, $3, $4)";
    UPDATE_DOMAIN = "UPDATE @domain SET generation = $3, owner = $4, changed_at_ms = $5
        WHERE name = $1 AND generation = $2";
    INSERT_DOMAIN_GENERATION = "INSERT INTO @domain_generation (name, generation, owner,
        changed_at_ms) VALUES ($1, $2, $3, $4)";
    DOMAINS = "SELECT name, generation, owner, changed_at_ms FROM @domain ORDER BY name";
    DRAIN_WORKER = "UPDATE @worker SET drain_requested_at_ms = $2
        WHERE incarnation = $1 AND drain_requested_at_ms IS NULL";
    WORKER_ROW = "SELECT incarnation, deployment_incarnation, logical_id, host,
        registered_at_ms, capability_revision, drain_requested_at_ms, last_seen_at_ms,
        named, exited_at_ms
        FROM @worker WHERE incarnation = $1";
    WORKERS = "SELECT incarnation, deployment_incarnation, logical_id, host,
        registered_at_ms, capability_revision, drain_requested_at_ms, last_seen_at_ms,
        named, exited_at_ms
        FROM @worker ORDER BY incarnation LIMIT $1";
    WORKERS_AFTER = "SELECT incarnation, deployment_incarnation, logical_id, host,
        registered_at_ms, capability_revision, drain_requested_at_ms, last_seen_at_ms,
        named, exited_at_ms
        FROM @worker WHERE incarnation > $2 ORDER BY incarnation LIMIT $1";
    OPEN_WORKERS = "SELECT incarnation, deployment_incarnation, logical_id, host,
        registered_at_ms, capability_revision, drain_requested_at_ms, last_seen_at_ms,
        named, exited_at_ms
        FROM @worker WHERE logical_id = $1 AND exited_at_ms IS NULL
          AND ($3::text IS NULL OR incarnation > $3)
        ORDER BY incarnation LIMIT $2";
    UPDATE_INVOCATION = "UPDATE @invocation SET state = $6, epoch = $7, retries_used = $8,
        not_before_ms = $9, failure = $10, cancel_requested = $11
        WHERE run = $1 AND task = $2 AND revision = $3 AND state = $4 AND epoch = $5";
    INSERT_ATTEMPT = "INSERT INTO @attempt (id, run, task, epoch, worker_incarnation,
        deployment_incarnation, state, lease_until_ms, started_at_ms, ended_at_ms, commit_id,
        status, outcome, failure_class, report, placement)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";
    UPDATE_ATTEMPT = "UPDATE @attempt SET state = $3, lease_until_ms = $4, ended_at_ms = $5,
        commit_id = $6, status = $7, outcome = $8, failure_class = $9, report = $10
        WHERE id = $1 AND state = $2";
    INSERT_ACCEPTANCE = "INSERT INTO @acceptance (commit_id, run, task, epoch, attempt,
        status, outcome, accepted_at_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
    INSERT_OUTPUT = "INSERT INTO @output (commit_id, slot, codec_contract, representation,
        store, bytes, size, digest, expired_at_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)";
    INSERT_MATERIALIZATION = "INSERT INTO @materialization (commit_id, asset, partition_key,
        run, task, epoch, attempt, slot, size, digest, accepted_at_ms, coverage, order_key)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
    INSERT_CHECK_RESULT = "INSERT INTO @check_result (commit_id, check_name, asset,
        partition_key, run, task, severity, verdict, accepted_at_ms)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)";
    INSERT_OBSERVED_SCHEMA = "INSERT INTO @observed_schema (digest, format, body)
        VALUES ($1, $2, $3) ON CONFLICT (digest) DO NOTHING";
    OBSERVED_SCHEMA = "SELECT format, body FROM @observed_schema WHERE digest = $1";
    INSERT_OUTPUT_SCHEMA = "INSERT INTO @output_schema (commit_id, slot, run, task,
        schema_digest, row_count, shape) VALUES ($1, $2, $3, $4, $5, $6, $7)";
    INSERT_CHECKPOINT = "INSERT INTO @checkpoint (run, task, epoch, commit_id, codec_contract,
        representation, store, bytes, size, digest, delay_ms, wake_at_ms, committed_at_ms)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
    INSERT_EVENT = "INSERT INTO @event_outbox (run, task, epoch, kind, commit_id, at_ms,
        exported) VALUES ($1, $2, $3, $4, $5, $6, false)";
    PUT_PROPAGATION = "INSERT INTO @propagation (run, task, after_task) VALUES ($1, $2, $3)
        ON CONFLICT (run, task) DO UPDATE SET after_task = excluded.after_task";
    DELETE_PROPAGATION = "DELETE FROM @propagation WHERE run = $1 AND task = $2";
    // Lock 8: the anchor row of one asset or resource. A claim never waits
    // for it; a resolution does.
    SCOPE_LOCK = "SELECT pg_advisory_xact_lock(hashtextextended('@' || $1 || '/' || $2, 0)) IS NULL";
    SCOPE_TRY_LOCK =
        "SELECT pg_try_advisory_xact_lock(hashtextextended('@' || $1 || '/' || $2, 0))";
    SCOPE_GENERATION = "SELECT generation FROM @scope_generation WHERE kind = $1 AND name = $2";
    SCOPE_RESERVATIONS = "SELECT run, task, epoch, kind, name, slice, generation, state
        FROM @reservation
        WHERE kind = $1 AND name = $2 AND state IN ('reserved', 'held')
          AND (slice = $3 OR slice = '' OR $3 = '')
        ORDER BY slice, run, task, epoch";
    SCOPE_ONCE = "SELECT name, slice, run, task, epoch, state, repeat_authorised, admitted_at_ms
        FROM @once_admission
        WHERE name = $1 AND (slice = $2 OR slice = '' OR $2 = '')
        ORDER BY slice LIMIT 256";
    HOLD = "SELECT run, task, epoch, reason, commit_id, opened_at_ms, state FROM @hold
        WHERE run = $1 AND task = $2 AND epoch = $3";
    HOLD_RESERVATIONS = "SELECT run, task, epoch, kind, name, slice, generation, state
        FROM @reservation WHERE run = $1 AND task = $2 AND epoch = $3
        ORDER BY kind, name, slice";
    HOLD_RESOLUTIONS = "SELECT run, task, epoch, action, actor, explanation, evidence,
        commit_id, scopes, digest, at_ms
        FROM @resolution WHERE run = $1 AND task = $2 AND epoch = $3 ORDER BY action";
    HOLDS = "SELECT run, task, epoch, reason, commit_id, opened_at_ms, state FROM @hold
        WHERE state IN ('open') ORDER BY run, task, epoch LIMIT $1";
    HOLDS_AFTER = "SELECT run, task, epoch, reason, commit_id, opened_at_ms, state FROM @hold
        WHERE state IN ('open') AND (run, task, epoch) > ($2, $3, $4)
        ORDER BY run, task, epoch LIMIT $1";
    PUT_SCOPE_GENERATION = "INSERT INTO @scope_generation (kind, name, generation)
        VALUES ($1, $2, $3)
        ON CONFLICT (kind, name) DO UPDATE SET generation = excluded.generation";
    INSERT_RESERVATION = "INSERT INTO @reservation (run, task, epoch, kind, name, slice,
        generation, state) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
    SET_RESERVATIONS = "UPDATE @reservation SET state = $4
        WHERE run = $1 AND task = $2 AND epoch = $3 AND state IN ('reserved', 'held')";
    PUT_ONCE = "INSERT INTO @once_admission (name, slice, run, task, epoch, state,
        repeat_authorised, admitted_at_ms) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (name, slice) DO UPDATE SET run = excluded.run, task = excluded.task,
        epoch = excluded.epoch, state = excluded.state,
        repeat_authorised = excluded.repeat_authorised,
        admitted_at_ms = excluded.admitted_at_ms";
    INSERT_HOLD = "INSERT INTO @hold (run, task, epoch, reason, commit_id, opened_at_ms, state)
        VALUES ($1, $2, $3, $4, $5, $6, $7)";
    CLOSE_HOLD = "UPDATE @hold SET state = 'closed'
        WHERE run = $1 AND task = $2 AND epoch = $3 AND state = 'open'";
    INSERT_RESOLUTION = "INSERT INTO @resolution (run, task, epoch, action, actor, explanation,
        evidence, commit_id, scopes, digest, at_ms)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
    INSERT_RUN_LINK = "INSERT INTO @run_link (run, parent, request, decision)
        VALUES ($1, $2, $3, $4)";
    RUN_LINK = "SELECT run, parent, request, decision FROM @run_link WHERE run = $1";
    ADD_RUN_TASKS = "UPDATE @run SET tasks = tasks + $2 WHERE run = $1";
    INSERT_EXPANSION = "INSERT INTO @expansion (run, producer, template, commit_id, children,
        manifest, sealed_at_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)";
    EXPANSIONS = "SELECT run, producer, template, commit_id, children, manifest, sealed_at_ms
        FROM @expansion WHERE run = $1 ORDER BY producer";
    BINDING = "SELECT run, task, source_run, commit_id FROM @binding WHERE run = $1 AND task = $2";
    INSERT_BINDING = "INSERT INTO @binding (run, task, source_run, commit_id)
        VALUES ($1, $2, $3, $4)";
    PROJECT_HEAD = "SELECT generation, project, plan_digest, desired_digest, '', actor,
        source_ref, applied_at_ms FROM @project_revision ORDER BY generation DESC LIMIT 1";
    PROJECT_REVISION = "SELECT generation, project, plan_digest, desired_digest, document,
        actor, source_ref, applied_at_ms FROM @project_revision WHERE plan_digest = $1";
    INSERT_PROJECT_REVISION = "INSERT INTO @project_revision (generation, project,
        plan_digest, desired_digest, document, actor, source_ref, applied_at_ms)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
    FLOWS = "SELECT name, revision, state, managed_by, digest, document, changed_generation
        FROM @flow ORDER BY name";
    FLOW = "SELECT name, revision, state, managed_by, digest, document, changed_generation
        FROM @flow WHERE name = $1";
    INSERT_FLOW = "INSERT INTO @flow (name, revision, state, managed_by, digest, document,
        changed_generation) VALUES ($1, $2, $3, $4, $5, $6, $7)";
    UPDATE_FLOW = "UPDATE @flow SET revision = $3, state = $4, managed_by = $5, digest = $6,
        document = $7, changed_generation = $8
        WHERE name = $1 AND changed_generation = $2";
    RESOURCES = "SELECT kind, name, digest, document, managed_by, changed_generation
        FROM @resource ORDER BY kind, name";
    RESOURCE = "SELECT kind, name, digest, document, managed_by, changed_generation
        FROM @resource WHERE kind = $1 AND name = $2";
    INSERT_RESOURCE = "INSERT INTO @resource (kind, name, digest, document, managed_by,
        changed_generation) VALUES ($1, $2, $3, $4, $5, $6)";
    UPDATE_RESOURCE = "UPDATE @resource SET digest = $4, document = $5, managed_by = $6,
        changed_generation = $7
        WHERE kind = $1 AND name = $2 AND changed_generation = $3";
    FLOW_USAGE = "SELECT
        (SELECT count(*) FROM @run r WHERE r.flow = $1 AND (NOT r.sealed
          OR EXISTS (SELECT 1 FROM @invocation i WHERE i.run = r.run AND i.state NOT IN
          ('succeeded', 'failed', 'skipped', 'upstream_failed', 'cancelled')))),
        (SELECT count(*) FROM @hold h JOIN @run r ON r.run = h.run
          WHERE r.flow = $1 AND h.state = 'open'),
        (SELECT count(*) FROM @once_admission o JOIN @run r ON r.run = o.run
          WHERE r.flow = $1 AND o.state = 'admitted'),
        (SELECT count(*) FROM @invocation i JOIN @run r ON r.run = i.run
          WHERE r.flow = $1 AND i.state = 'ready' AND i.gate <> '{}')";
    // Active runs of flow $1 ahead of run $2 (created at $3), or every
    // active run when $2 is null.
    RUN_ADMISSION = "SELECT count(*) FROM @run r WHERE r.flow = $1
        AND ($2::text IS NULL OR (r.run <> $2::text AND (r.created_at_ms < $3::bigint
             OR (r.created_at_ms = $3::bigint AND r.run < $2::text)
             OR EXISTS (SELECT 1 FROM @attempt a WHERE a.run = r.run))))
        AND ((NOT r.sealed AND r.cancel_requested_at_ms IS NULL) OR EXISTS (
          SELECT 1 FROM @invocation i WHERE i.run = r.run AND i.state NOT IN
          ('succeeded', 'failed', 'skipped', 'upstream_failed', 'cancelled')))";
    RUN_STARTED = "SELECT EXISTS (SELECT 1 FROM @attempt a WHERE a.run = $1)";
}

const LOCK_MARK: &str = "/*lock*/";

/// The statements of one connection, in a locking and a plain form.
struct Prepared {
    locking: Vec<Statement>,
    plain: Vec<Statement>,
}

impl Prepared {
    fn new(client: &mut Client, schema: &str) -> Result<Self, postgres::Error> {
        let prefix = format!("\"{schema}\".");
        let (mut locking, mut plain) = (Vec::new(), Vec::new());
        for sql in QUERIES {
            let sql = sql.replace('@', &prefix);
            let unlocked = match sql.find(LOCK_MARK) {
                Some(at) => sql[..at].to_owned(),
                None => sql.clone(),
            };
            let locked = sql.replace(LOCK_MARK, "");
            plain.push(client.prepare(&unlocked)?);
            locking.push(if locked == unlocked {
                plain.last().expect("just prepared").clone()
            } else {
                client.prepare(&locked)?
            });
        }
        Ok(Self { locking, plain })
    }
}

/// Claim discovery as a write transaction sends it, in schema `schema`:
/// `$1` the served queues, `$2` the time candidates are due by. For plan
/// assertions in tests.
#[doc(hidden)]
pub fn claim_discovery_sql(schema: &str) -> String {
    QUERIES[Q::DISCOVER as usize]
        .replace('@', &format!("\"{schema}\"."))
        .replace(LOCK_MARK, "")
}

type Hook = Box<dyn FnMut() + Send>;
/// Backoff between failed reconnects, doubling up to the maximum.
const RECONNECT_MIN: std::time::Duration = std::time::Duration::from_millis(100);
const RECONNECT_MAX: std::time::Duration = std::time::Duration::from_secs(2);

/// Opens a new session to the same server and database.
pub type Connector = Box<dyn FnMut() -> Result<Client, postgres::Error> + Send>;

/// A connection to one v2 deployment, which is one PostgreSQL schema.
pub struct PostgresStore {
    client: Client,
    schema: String,
    prepared: Prepared,
    backend_pid: i32,
    exchanges: u64,
    before_commit: Option<Hook>,
    /// With a connector, a session that was lost is replaced at the next
    /// transaction, and every loss is `StoreError::Transient`.
    reconnect: Option<Connector>,
    reconnects: u64,
    /// After a failed reconnect, no new attempt before this instant: an
    /// unreachable server is not polled in a tight loop.
    retry_at: Option<(std::time::Instant, std::time::Duration)>,
}

fn valid_schema(schema: &str) -> StoreResult<Vec<String>> {
    render_postgres(schema).ok_or_else(|| corrupt("schema name is not a plain identifier"))
}

/// Whether the schema `schema` exists in the database `client` is connected
/// to, whatever it holds. Reads only.
pub fn schema_exists(client: &mut impl GenericClient, schema: &str) -> StoreResult<bool> {
    valid_schema(schema)?;
    Ok(client
        .query_one(
            "SELECT to_regnamespace(quote_ident($1)) IS NOT NULL",
            &[&schema],
        )
        .map_err(db)?
        .get(0))
}

/// Why [`PostgresStore::create`] leaves an existing schema alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Existing {
    /// The schema holds objects: `count` of them, the first few named in
    /// `objects` (as `pg_describe_object` names them, such as `table s.t`);
    /// `deployment`: one of them is a deployment's own table.
    NotEmpty {
        deployment: bool,
        count: i64,
        objects: Vec<String>,
    },
    /// The schema is empty but owned by the role `owner`, not by `login`,
    /// the role the session runs as. Membership in `owner` does not count.
    Foreign { owner: String, login: String },
}

impl std::fmt::Display for Existing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotEmpty {
                deployment: true, ..
            } => f.write_str("it already holds a deployment"),
            Self::NotEmpty { count, objects, .. } => {
                write!(
                    f,
                    "it is not empty ({count} object(s): {}",
                    objects.join(", ")
                )?;
                if *count > objects.len() as i64 {
                    f.write_str(", ...")?;
                }
                f.write_str(")")
            }
            Self::Foreign { owner, login } => {
                write!(f, "it is owned by {owner}, not by the login {login}")
            }
        }
    }
}

/// Every object in the schema `$1` (which exists), as `pg_describe_object`
/// names it, with their number, first five by name. Everything that depends
/// on the schema counts (what `DROP SCHEMA ... RESTRICT` refuses to drop
/// past), and the catalogs with a namespace column are read as well; default
/// privileges (`ALTER DEFAULT PRIVILEGES IN SCHEMA`) are settings, not
/// objects, and do not count.
const SCHEMA_OBJECTS: &str = "
    WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1),
    objects AS (
        SELECT d.classid, d.objid FROM pg_depend d, ns
        WHERE d.refclassid = 'pg_namespace'::regclass AND d.refobjid = ns.oid
          AND d.classid <> 'pg_default_acl'::regclass
        UNION SELECT 'pg_class'::regclass, o.oid FROM pg_class o, ns WHERE o.relnamespace = ns.oid
        UNION SELECT 'pg_proc'::regclass, o.oid FROM pg_proc o, ns WHERE o.pronamespace = ns.oid
        UNION SELECT 'pg_type'::regclass, o.oid FROM pg_type o, ns WHERE o.typnamespace = ns.oid
        UNION SELECT 'pg_constraint'::regclass, o.oid FROM pg_constraint o, ns WHERE o.connamespace = ns.oid
        UNION SELECT 'pg_operator'::regclass, o.oid FROM pg_operator o, ns WHERE o.oprnamespace = ns.oid
        UNION SELECT 'pg_opclass'::regclass, o.oid FROM pg_opclass o, ns WHERE o.opcnamespace = ns.oid
        UNION SELECT 'pg_opfamily'::regclass, o.oid FROM pg_opfamily o, ns WHERE o.opfnamespace = ns.oid
        UNION SELECT 'pg_collation'::regclass, o.oid FROM pg_collation o, ns WHERE o.collnamespace = ns.oid
        UNION SELECT 'pg_conversion'::regclass, o.oid FROM pg_conversion o, ns WHERE o.connamespace = ns.oid
        UNION SELECT 'pg_statistic_ext'::regclass, o.oid FROM pg_statistic_ext o, ns WHERE o.stxnamespace = ns.oid
        UNION SELECT 'pg_ts_config'::regclass, o.oid FROM pg_ts_config o, ns WHERE o.cfgnamespace = ns.oid
        UNION SELECT 'pg_ts_dict'::regclass, o.oid FROM pg_ts_dict o, ns WHERE o.dictnamespace = ns.oid
        UNION SELECT 'pg_ts_parser'::regclass, o.oid FROM pg_ts_parser o, ns WHERE o.prsnamespace = ns.oid
        UNION SELECT 'pg_ts_template'::regclass, o.oid FROM pg_ts_template o, ns WHERE o.tmplnamespace = ns.oid
        UNION SELECT 'pg_extension'::regclass, o.oid FROM pg_extension o, ns WHERE o.extnamespace = ns.oid
    ),
    named AS (SELECT pg_describe_object(classid, objid, 0) AS name FROM objects)
    SELECT name, count(*) OVER () FROM named ORDER BY name LIMIT 5";

/// An existing schema: its owner, the role the session runs as
/// (`current_user`), and what it holds ([`SCHEMA_OBJECTS`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaState {
    pub owner: String,
    pub login: String,
    /// It holds a deployment's own table.
    pub deployment: bool,
    /// How many objects it holds, the first few named in `objects`.
    pub count: i64,
    pub objects: Vec<String>,
}

impl SchemaState {
    /// Why [`PostgresStore::create`] leaves this schema alone; `None` when
    /// it is completely empty and owned by the login (exactly: membership
    /// in the owning role does not count).
    pub fn refusal(self) -> Option<Existing> {
        if self.count > 0 {
            Some(Existing::NotEmpty {
                deployment: self.deployment,
                count: self.count,
                objects: self.objects,
            })
        } else if self.owner != self.login {
            Some(Existing::Foreign {
                owner: self.owner,
                login: self.login,
            })
        } else {
            None
        }
    }
}

/// The schema `schema`, `None` when it does not exist. Reads only.
pub fn schema_state(
    client: &mut impl GenericClient,
    schema: &str,
) -> StoreResult<Option<SchemaState>> {
    valid_schema(schema)?;
    let Some(row) = client
        .query_opt(
            "SELECT pg_get_userbyid(n.nspowner)::text, current_user::text,
                 to_regclass(quote_ident($1) || '.deployment') IS NOT NULL
             FROM pg_namespace n WHERE n.nspname = $1",
            &[&schema],
        )
        .map_err(db)?
    else {
        return Ok(None);
    };
    let rows = client.query(SCHEMA_OBJECTS, &[&schema]).map_err(db)?;
    Ok(Some(SchemaState {
        owner: row.get(0),
        login: row.get(1),
        deployment: row.get(2),
        count: rows.first().map_or(0, |row| row.get(1)),
        objects: rows.iter().map(|row| row.get(0)).collect(),
    }))
}

impl PostgresStore {
    /// Create a fresh, active deployment in a new schema `schema`, or in an
    /// existing schema that is completely empty and owned by the role the
    /// session runs as (`current_user`); any other existing schema is
    /// [`Existing`] and nothing is written. With the store, whether the
    /// schema existed (was adopted). Concurrent calls for the same schema are
    /// serialized: one initialises it, the others then find it holds a
    /// deployment.
    pub fn create(
        mut client: Client,
        schema: &str,
        namespace: &str,
    ) -> StoreResult<Result<(Self, bool), Existing>> {
        if !valid_key(namespace) {
            return Err(corrupt("deployment namespace is not a valid key"));
        }
        let mut statements = valid_schema(schema)?;
        let mut tx = client.transaction().map_err(db)?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended('rflow deploy init/' || $1, 0))",
            &[&schema],
        )
        .map_err(db)?;
        let state = schema_state(&mut tx, schema)?;
        let adopted = state.is_some();
        if let Some(state) = state {
            if let Some(existing) = state.refusal() {
                return Ok(Err(existing));
            }
            // Adopted: everything but the schema itself is created.
            debug_assert!(statements[0].starts_with("CREATE SCHEMA "));
            statements.remove(0);
        }
        for statement in statements {
            tx.batch_execute(&statement).map_err(db)?;
        }
        tx.execute(
            &format!(
                "INSERT INTO \"{schema}\".deployment (singleton, namespace, incarnation, active, format, limits)
                 VALUES (1, $1, replace(gen_random_uuid()::text, '-', ''), true, $2, false)"
            ),
            &[&namespace, &FORMAT],
        )
        .map_err(db)?;
        // 256 bits from the server's strong random source.
        tx.execute(
            &format!(
                "INSERT INTO \"{schema}\".version_key (singleton, key)
                 VALUES (1, encode(sha256(convert_to(gen_random_uuid()::text
                     || gen_random_uuid()::text || gen_random_uuid()::text, 'UTF8')), 'hex'))"
            ),
            &[],
        )
        .map_err(db)?;
        tx.execute(
            &format!(
                "INSERT INTO \"{schema}\".deployment_incarnation (incarnation, activated_at_ms)
                 SELECT incarnation, floor(extract(epoch FROM now()) * 1000)::bigint
                 FROM \"{schema}\".deployment"
            ),
            &[],
        )
        .map_err(db)?;
        // Every maintenance duty has its row from the start, due at once.
        for kind in MaintenanceKind::ALL {
            tx.execute(
                &format!(
                    "INSERT INTO \"{schema}\".maintenance_job (kind, scope, state, epoch,
                        due_at_ms, last_items, total_items, changed_at_ms)
                     SELECT $1, $2, $3, 0, activated_at_ms, 0, 0, activated_at_ms
                     FROM \"{schema}\".deployment_incarnation"
                ),
                &[
                    &kind.as_str(),
                    &MAINTENANCE_SCOPE,
                    &MaintenanceState::Idle.as_str(),
                ],
            )
            .map_err(db)?;
        }
        tx.commit().map_err(db)?;
        Self::open(client, schema).map(|store| Ok((store, adopted)))
    }

    /// [`Self::create`], with an existing schema it leaves alone as
    /// `StoreError::Conflict`.
    pub fn initialize(client: Client, schema: &str, namespace: &str) -> StoreResult<Self> {
        let created = Self::create(client, schema, namespace)?;
        created.map(|(store, _)| store).map_err(|existing| {
            StoreError::Conflict(format!(
                "schema {schema} is not initialised: {existing}; only a new schema, or an \
                 empty one the login owns, is"
            ))
        })
    }

    /// Copy this inactive deployment, as a restore source, into the new
    /// schema `target` of the same database from one snapshot. The copy
    /// keeps every row and the inactive incarnation; it is validated and
    /// activated on its own under a new incarnation. An active source and
    /// an existing target are refused.
    pub fn restore_copy(&mut self, target: &str) -> StoreResult<()> {
        let statements = valid_schema(target)?;
        let source = self.schema.clone();
        let mut tx = self
            .client
            .build_transaction()
            .isolation_level(postgres::IsolationLevel::RepeatableRead)
            .start()
            .map_err(db)?;
        let exists: bool = tx
            .query_one(
                "SELECT to_regnamespace(quote_ident($1)) IS NOT NULL",
                &[&target],
            )
            .map_err(db)?
            .get(0);
        if exists {
            return Err(StoreError::Conflict(format!(
                "schema {target} already exists; an existing schema is never adopted"
            )));
        }
        let active: bool = tx
            .query_one(
                &format!("SELECT active FROM \"{source}\".deployment WHERE singleton = 1"),
                &[],
            )
            .map_err(db)?
            .get(0);
        if active {
            return Err(StoreError::Conflict(
                "restore source is active; deactivate it first".into(),
            ));
        }
        for statement in statements {
            tx.batch_execute(&statement).map_err(db)?;
        }
        for table in flow_store_api::schema::TABLES {
            let columns = table
                .columns
                .iter()
                .map(|column| format!("\"{}\"", column.name))
                .collect::<Vec<_>>()
                .join(", ");
            let serial = table
                .columns
                .iter()
                .find(|column| column.ty == flow_store_api::schema::Type::Serial);
            let overriding = if serial.is_some() {
                " OVERRIDING SYSTEM VALUE"
            } else {
                ""
            };
            tx.batch_execute(&format!(
                "INSERT INTO \"{target}\".\"{name}\" ({columns}){overriding} \
                 SELECT {columns} FROM \"{source}\".\"{name}\"",
                name = table.name
            ))
            .map_err(db)?;
            if let Some(serial) = serial {
                tx.batch_execute(&format!(
                    "SELECT setval(pg_get_serial_sequence('\"{target}\".\"{name}\"', '{column}'), \
                     coalesce((SELECT max(\"{column}\") FROM \"{target}\".\"{name}\"), 0) + 1, false)",
                    name = table.name,
                    column = serial.name
                ))
                .map_err(db)?;
            }
        }
        tx.commit().map_err(db)
    }

    /// Open the v2 deployment in schema `schema`. Refuses anything else by
    /// name and writes nothing: a missing schema, a schema without the
    /// deployment row, and any format marker other than `schema::FORMAT`.
    pub fn open(mut client: Client, schema: &str) -> StoreResult<Self> {
        valid_schema(schema)?;
        let present: bool = client
            .query_one(
                "SELECT to_regclass(quote_ident($1) || '.deployment') IS NOT NULL",
                &[&schema],
            )
            .map_err(db)?
            .get(0);
        if !present {
            return Err(StoreError::Format {
                found: format!("no execution deployment in PostgreSQL schema {schema}"),
            });
        }
        // Autocommit read; an unexpected table shape is reported, not adopted.
        let marker = client
            .query_opt(
                &format!("SELECT format::bigint FROM \"{schema}\".deployment WHERE singleton = 1"),
                &[],
            )
            .map_err(|error| match error.code() {
                Some(code) if *code == SqlState::INSUFFICIENT_PRIVILEGE => db(error),
                _ => StoreError::Format {
                    found: format!("PostgreSQL schema {schema} without a format marker ({error})"),
                },
            })?;
        match marker.map(|row| row.try_get::<_, i64>(0)) {
            Some(Ok(FORMAT)) => {}
            Some(Ok(other)) => {
                return Err(StoreError::Format {
                    found: format!("execution format {other} in PostgreSQL schema {schema}"),
                });
            }
            Some(Err(error)) => return Err(corrupt(error.to_string())),
            None => {
                return Err(StoreError::Format {
                    found: format!("no deployment row in PostgreSQL schema {schema}"),
                });
            }
        }
        let prepared = Prepared::new(&mut client, schema).map_err(|error| match error.code() {
            Some(code)
                if *code == SqlState::UNDEFINED_TABLE
                    || *code == SqlState::UNDEFINED_COLUMN
                    || *code == SqlState::UNDEFINED_FUNCTION =>
            {
                StoreError::Format {
                    found: format!("incomplete execution schema {schema} ({error})"),
                }
            }
            _ => db(error),
        })?;
        let backend_pid = client
            .query_one("SELECT pg_backend_pid()", &[])
            .map_err(db)?
            .get(0);
        Ok(Self {
            client,
            schema: schema.to_owned(),
            prepared,
            backend_pid,
            exchanges: 0,
            before_commit: None,
            reconnect: None,
            reconnects: 0,
            retry_at: None,
        })
    }

    /// Open the deployment in `schema` on a session from `connect`, and
    /// replace that session with a new one from `connect` whenever it is
    /// lost (network failure, server restart, idle timeout). A lost session
    /// never loses a decision: an uncommitted transaction is gone with it
    /// and is repeated; a commit whose answer was lost is reported as
    /// `CommitOutcome::Unknown` and resolved by identity.
    pub fn open_with(mut connect: Connector, schema: &str) -> StoreResult<Self> {
        let client = connect().map_err(db)?;
        let mut store = Self::open(client, schema)?;
        store.reconnect = Some(connect);
        Ok(store)
    }

    /// Replace this store's session with one from `connect` whenever it is
    /// lost, as [`PostgresStore::open_with`] does; for a store whose first
    /// session was opened by the caller.
    pub fn reconnecting(mut self, connect: Connector) -> Self {
        self.reconnect = Some(connect);
        self
    }

    /// Sessions opened to replace a lost one.
    pub fn reconnects(&self) -> u64 {
        self.reconnects
    }

    fn ensure_session(&mut self) -> StoreResult<()> {
        if !self.client.is_closed() {
            return Ok(());
        }
        let Some(connect) = self.reconnect.as_mut() else {
            return Err(StoreError::Backend(
                "the PostgreSQL session is closed".into(),
            ));
        };
        let now = std::time::Instant::now();
        if let Some((at, _)) = self.retry_at
            && now < at
        {
            return Err(StoreError::Transient(
                "the PostgreSQL server is unreachable; retrying".into(),
            ));
        }
        // A refused or unreachable server stays transient; a server that
        // answers with an error (authentication, permissions) does not.
        let mut client = match connect() {
            Ok(client) => client,
            Err(error) => {
                let delay = self
                    .retry_at
                    .map_or(RECONNECT_MIN, |(_, delay)| (delay * 2).min(RECONNECT_MAX));
                self.retry_at = Some((now + delay, delay));
                return Err(match error.as_db_error() {
                    None => StoreError::Transient(format!("cannot reconnect: {error}")),
                    Some(_) => db(error),
                });
            }
        };
        self.retry_at = None;
        let prepared = Prepared::new(&mut client, &self.schema).map_err(db)?;
        self.backend_pid = client
            .query_one("SELECT pg_backend_pid()", &[])
            .map_err(db)?
            .get(0);
        self.client = client;
        self.prepared = prepared;
        self.reconnects += 1;
        Ok(())
    }

    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// Server process of this connection, for diagnostics and lock tests.
    pub fn backend_pid(&self) -> i32 {
        self.backend_pid
    }

    /// Exchanges with the server since open: one per BEGIN, load statement,
    /// mutation and COMMIT or ROLLBACK. Development measurement.
    #[doc(hidden)]
    pub fn exchanges(&self) -> u64 {
        self.exchanges
    }

    /// Test seam: run `hook` inside every write commit, after the last
    /// statement and before COMMIT is sent, while every lock is held.
    #[doc(hidden)]
    pub fn pause_before_commit(&mut self, hook: Option<Hook>) {
        self.before_commit = hook;
    }
}

impl Store for PostgresStore {
    type Tx<'a> = PostgresTx<'a>;

    fn begin(&mut self, intent: Intent) -> StoreResult<PostgresTx<'_>> {
        self.ensure_session()?;
        let Self {
            client,
            prepared,
            exchanges,
            before_commit,
            schema,
            ..
        } = self;
        let builder = client.build_transaction();
        let builder = match intent {
            Intent::Read => builder
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true),
            Intent::Write => builder.isolation_level(IsolationLevel::ReadCommitted),
        };
        *exchanges += 1;
        let tx = builder.start().map_err(db)?;
        Ok(PostgresTx {
            tx: Some(tx),
            statements: match intent {
                Intent::Read => &prepared.plain,
                Intent::Write => &prepared.locking,
            },
            intent,
            poisoned: false,
            exchanges,
            before_commit: before_commit.as_mut(),
            schema,
        })
    }
}

pub struct PostgresTx<'a> {
    // `None` only inside `commit`.
    tx: Option<Transaction<'a>>,
    statements: &'a [Statement],
    intent: Intent,
    poisoned: bool,
    exchanges: &'a mut u64,
    before_commit: Option<&'a mut Hook>,
    schema: &'a str,
}

impl Drop for PostgresTx<'_> {
    fn drop(&mut self) {
        if self.tx.is_some() {
            // Transaction's own drop sends ROLLBACK.
            *self.exchanges += 1;
        }
    }
}

fn unavailable_row(r: &Row) -> StoreResult<InputUnavailableRow> {
    Ok(InputUnavailableRow {
        commit: get(r, 0)?,
        slot: get(r, 1)?,
        state: word(r, 2, InputFaultState::parse)?,
        fault: word(r, 3, InputFault::parse)?,
        run: get(r, 4)?,
        task: get(r, 5)?,
        epoch: get(r, 6)?,
        reported_at_ms: get(r, 7)?,
        reports: get(r, 8)?,
        cleared_at_ms: get(r, 9)?,
        policy_generation: get(r, 10)?,
    })
}

fn word<T>(row: &Row, column: usize, parse: fn(&str) -> Option<T>) -> StoreResult<T> {
    let text: String = get(row, column)?;
    parse(&text).ok_or_else(|| corrupt(format!("unknown stored word {text:?}")))
}

fn get<'r, T: postgres::types::FromSql<'r>>(row: &'r Row, column: usize) -> StoreResult<T> {
    row.try_get(column)
        .map_err(|error| corrupt(error.to_string()))
}

fn invocation(row: &Row) -> StoreResult<InvocationRow> {
    Ok(InvocationRow {
        id: InvocationId {
            run: get(row, 0)?,
            revision: get(row, 1)?,
            task: get(row, 2)?,
        },
        state: word(row, 3, InvocationState::parse)?,
        epoch: get(row, 4)?,
        retries_used: get(row, 5)?,
        not_before_ms: get(row, 6)?,
        deadline_at_ms: get(row, 7)?,
        attempt_timeout_ms: get(row, 8)?,
        definition: get(row, 9)?,
        inputs: get(row, 10)?,
        output_contract: get(row, 11)?,
        output_slots: get(row, 12)?,
        loss_policy: word(row, 13, parse_loss_policy)?,
        queue: get(row, 14)?,
        trigger_rule: word(row, 15, TriggerRule::parse)?,
        retry: get(row, 16)?,
        failure: get(row, 17)?,
        cancel_requested: get(row, 18)?,
        writes: get(row, 19)?,
        once: get(row, 20)?,
        placement: get(row, 21)?,
        checkpoint: get(row, 22)?,
        assets: get(row, 23)?,
        gate: get(row, 24)?,
    })
}

fn reservation(row: &Row) -> StoreResult<ReservationRow> {
    Ok(ReservationRow {
        run: get(row, 0)?,
        task: get(row, 1)?,
        epoch: get(row, 2)?,
        scope: ScopeKey {
            kind: word(row, 3, ScopeKind::parse)?,
            name: get(row, 4)?,
            slice: get(row, 5)?,
        },
        generation: get(row, 6)?,
        state: word(row, 7, ReservationState::parse)?,
    })
}

fn hold(row: &Row) -> StoreResult<HoldRow> {
    Ok(HoldRow {
        run: get(row, 0)?,
        task: get(row, 1)?,
        epoch: get(row, 2)?,
        reason: word(row, 3, HoldReason::parse)?,
        commit: get(row, 4)?,
        opened_at_ms: get(row, 5)?,
        state: word(row, 6, HoldState::parse)?,
    })
}

fn attempt(row: &Row) -> StoreResult<AttemptRow> {
    let status: Option<String> = get(row, 11)?;
    Ok(AttemptRow {
        id: get(row, 0)?,
        invocation: InvocationId {
            run: get(row, 1)?,
            revision: get(row, 15)?,
            task: get(row, 2)?,
        },
        epoch: get(row, 3)?,
        worker_incarnation: get(row, 4)?,
        deployment_incarnation: get(row, 5)?,
        state: word(row, 6, AttemptState::parse)?,
        lease_until_ms: get(row, 7)?,
        started_at_ms: get(row, 8)?,
        ended_at_ms: get(row, 9)?,
        commit: get(row, 10)?,
        status: match status {
            Some(_) => Some(word(row, 11, parse_outcome_status)?),
            None => None,
        },
        outcome: get(row, 12)?,
        failure_class: get(row, 13)?,
        report: get(row, 14)?,
        placement: get(row, 16)?,
    })
}

fn run_row(row: &Row) -> StoreResult<RunRow> {
    Ok(RunRow {
        run: get(row, 0)?,
        revision: get(row, 1)?,
        parameters: get(row, 2)?,
        created_at_ms: get(row, 3)?,
        deadline_at_ms: get(row, 4)?,
        max_running: get(row, 5)?,
        tasks: get(row, 6)?,
        sealed: get(row, 7)?,
        cancel_requested_at_ms: get(row, 8)?,
        flow: get(row, 9)?,
        context: get(row, 10)?,
    })
}

fn project_revision_row(row: &Row) -> StoreResult<ProjectRevisionRow> {
    Ok(ProjectRevisionRow {
        generation: get(row, 0)?,
        project: get(row, 1)?,
        plan_digest: get(row, 2)?,
        desired_digest: get(row, 3)?,
        document: get(row, 4)?,
        actor: get(row, 5)?,
        source_ref: get(row, 6)?,
        applied_at_ms: get(row, 7)?,
    })
}

fn flow_row(row: &Row) -> StoreResult<FlowRow> {
    let state: String = get(row, 2)?;
    Ok(FlowRow {
        name: get(row, 0)?,
        revision: get(row, 1)?,
        state: FlowState::parse(&state).ok_or_else(|| corrupt("flow state"))?,
        managed_by: get(row, 3)?,
        digest: get(row, 4)?,
        document: get(row, 5)?,
        changed_generation: get(row, 6)?,
    })
}

fn resource_row(row: &Row) -> StoreResult<ResourceRow> {
    let kind: String = get(row, 0)?;
    Ok(ResourceRow {
        kind: ResourceKind::parse(&kind).ok_or_else(|| corrupt("resource kind"))?,
        name: get(row, 1)?,
        digest: get(row, 2)?,
        document: get(row, 3)?,
        managed_by: get(row, 4)?,
        changed_generation: get(row, 5)?,
    })
}

fn worker_row(row: &Row) -> StoreResult<WorkerRow> {
    Ok(WorkerRow {
        incarnation: get(row, 0)?,
        deployment_incarnation: get(row, 1)?,
        logical_id: get(row, 2)?,
        host: get(row, 3)?,
        registered_at_ms: get(row, 4)?,
        capability_revision: get(row, 5)?,
        drain_requested_at_ms: get(row, 6)?,
        last_seen_at_ms: get(row, 7)?,
        named: get(row, 8)?,
        exited_at_ms: get(row, 9)?,
    })
}

fn maintenance_row(row: &Row) -> StoreResult<MaintenanceJobRow> {
    Ok(MaintenanceJobRow {
        kind: word(row, 0, MaintenanceKind::parse)?,
        scope: get(row, 1)?,
        state: word(row, 2, MaintenanceState::parse)?,
        epoch: get(row, 3)?,
        owner: get(row, 4)?,
        lease_until_ms: get(row, 5)?,
        due_at_ms: get(row, 6)?,
        cursor: get(row, 7)?,
        last_success_at_ms: get(row, 8)?,
        last_items: get(row, 9)?,
        total_items: get(row, 10)?,
        last_error: get(row, 11)?,
        changed_at_ms: get(row, 12)?,
    })
}

impl PostgresTx<'_> {
    fn query(&mut self, q: Q, params: &[&(dyn ToSql + Sync)]) -> StoreResult<Vec<Row>> {
        let statement = &self.statements[q as usize];
        *self.exchanges += 1;
        let result = self
            .tx
            .as_mut()
            .expect("open transaction")
            .query(statement, params);
        result.map_err(|error| {
            self.poisoned = true;
            db(error)
        })
    }

    fn query_opt(&mut self, q: Q, params: &[&(dyn ToSql + Sync)]) -> StoreResult<Option<Row>> {
        let mut rows = self.query(q, params)?;
        match rows.len() {
            0 | 1 => Ok(rows.pop()),
            _ => Err(corrupt("a key matched more than one row")),
        }
    }

    fn execute(&mut self, q: Q, params: &[&(dyn ToSql + Sync)]) -> StoreResult<u64> {
        let statement = &self.statements[q as usize];
        *self.exchanges += 1;
        let result = self
            .tx
            .as_mut()
            .expect("open transaction")
            .execute(statement, params);
        result.map_err(|error| {
            self.poisoned = true;
            db(error)
        })
    }

    /// Run one write and require that it changed exactly one row.
    fn one(&mut self, what: &str, q: Q, params: &[&(dyn ToSql + Sync)]) -> StoreResult<()> {
        if self.execute(q, params)? == 1 {
            Ok(())
        } else {
            self.poisoned = true;
            Err(StoreError::Conflict(what.to_owned()))
        }
    }

    /// Lock 1, the format check and the transaction's clock.
    fn deployment_with(&mut self, q: Q) -> StoreResult<(DeploymentRow, i64)> {
        let row = self.query_opt(q, &[])?;
        let Some(row) = row else {
            return Err(StoreError::Format {
                found: "no deployment".into(),
            });
        };
        let deployment = DeploymentRow {
            namespace: get(&row, 0)?,
            incarnation: get(&row, 1)?,
            active: get(&row, 2)?,
            format: get(&row, 3)?,
            limits: get(&row, 4)?,
        };
        if deployment.format != FORMAT {
            return Err(StoreError::Format {
                found: format!("execution format {}", deployment.format),
            });
        }
        Ok((deployment, get(&row, 5)?))
    }

    fn deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        self.deployment_with(Q::DEPLOYMENT)
    }

    fn run(&mut self, run: &str) -> StoreResult<Option<RunRow>> {
        self.query_opt(Q::RUN, &[&run])?
            .map(|row| run_row(&row))
            .transpose()
    }

    fn invocation(&mut self, id: &InvocationId) -> StoreResult<Option<InvocationRow>> {
        self.query_opt(Q::INVOCATION, &[&id.run, &id.task, &id.revision])?
            .map(|row| invocation(&row))
            .transpose()
    }

    fn attempt(&mut self, q: Q, params: &[&(dyn ToSql + Sync)]) -> StoreResult<Option<AttemptRow>> {
        self.query_opt(q, params)?
            .map(|row| attempt(&row))
            .transpose()
    }

    fn current_attempt(&mut self, row: &InvocationRow) -> StoreResult<Option<AttemptRow>> {
        self.attempt(Q::ATTEMPT_AT, &[&row.id.run, &row.id.task, &row.epoch])
    }

    /// Lock the `waiting` invocations among `keys`, then read their counts
    /// and, in a later statement, their edges from `from` (every edge
    /// when `None`) with the predecessors' states.
    fn waiting_dependents(
        &mut self,
        keys: &[(String, String)],
        from: Option<&str>,
    ) -> StoreResult<Vec<Dependent>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let runs: Vec<&str> = keys.iter().map(|(run, _)| run.as_str()).collect();
        let tasks: Vec<&str> = keys.iter().map(|(_, task)| task.as_str()).collect();
        let locked = self
            .query(Q::WAITING, &[&runs, &tasks])?
            .iter()
            .map(|row| {
                Ok((
                    invocation(row)?,
                    PredecessorCounts {
                        open: get(row, 25)?,
                        succeeded: get(row, 26)?,
                        failed: get(row, 27)?,
                        skipped: get(row, 28)?,
                        ordering: get(row, 29)?,
                    },
                ))
            })
            .collect::<StoreResult<Vec<_>>>()?;
        if locked.is_empty() {
            return Ok(Vec::new());
        }
        let runs: Vec<&str> = locked.iter().map(|(row, _)| row.id.run.as_str()).collect();
        let tasks: Vec<&str> = locked.iter().map(|(row, _)| row.id.task.as_str()).collect();
        let edges = match from {
            None => self.query(Q::DEPENDANT_PREDECESSORS, &[&runs, &tasks])?,
            Some(from) => self.query(Q::DEPENDANT_EDGE, &[&runs, &tasks, &from])?,
        };
        let mut dependents: Vec<Dependent> = locked
            .into_iter()
            .map(|(row, counts)| Dependent {
                invocation: row,
                counts,
                edges: Vec::new(),
            })
            .collect();
        // Both are ordered by `(run, task)`: walk them together.
        let mut at = 0;
        for edge in &edges {
            let (run, task): (String, String) = (get(edge, 0)?, get(edge, 1)?);
            while dependents.get(at).is_some_and(|d| {
                (d.invocation.id.run.as_str(), d.invocation.id.task.as_str())
                    < (run.as_str(), task.as_str())
            }) {
                at += 1;
            }
            let dependent = dependents
                .get_mut(at)
                .filter(|d| d.invocation.id.run == run && d.invocation.id.task == task)
                .ok_or_else(|| corrupt("predecessor of an unlocked dependant"))?;
            dependent.edges.push(DependentEdge {
                predecessor: get(edge, 2)?,
                state: word(edge, 3, InvocationState::parse)?,
                kind: word(edge, 4, EdgeKind::parse)?,
                seen: word(edge, 5, PredecessorOutcome::parse)?,
            });
        }
        Ok(dependents)
    }

    /// Up to `limit` successor tasks of `task` after `after`, ascending.
    fn successors(
        &mut self,
        run: &str,
        task: &str,
        after: Option<&str>,
        limit: i64,
    ) -> StoreResult<Vec<String>> {
        let rows = match after {
            None => self.query(Q::SUCCESSORS, &[&run, &task, &limit])?,
            Some(after) => self.query(Q::SUCCESSORS_AFTER, &[&run, &task, &after, &limit])?,
        };
        rows.iter().map(|row| get(row, 0)).collect()
    }
}

impl Tx for PostgresTx<'_> {
    fn load_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        self.deployment()
    }

    fn lock_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        self.deployment_with(Q::DEPLOYMENT_EXCLUSIVE)
    }

    fn fresh_id(&mut self) -> StoreResult<String> {
        let row = self.query_opt(Q::FRESH_ID, &[])?;
        get(&row.ok_or_else(|| corrupt("no identifier"))?, 0)
    }

    fn load_submit_context(&mut self, run: &str) -> StoreResult<SubmitContext> {
        let (deployment, now_ms) = self.deployment()?;
        if self.intent == Intent::Write {
            let key = format!("flow-store-api run {run}");
            self.query(Q::SUBMIT_KEY, &[&key])?;
        }
        let (run_row, submitted) = match self.query_opt(Q::SUBMIT_RUN, &[&run])? {
            Some(row) => (Some(run_row(&row)?), get(&row, 11)?),
            None => {
                let row = self.query_opt(Q::INVOCATION_COUNT, &[&run])?;
                (None, get(&row.ok_or_else(|| corrupt("count"))?, 0)?)
            }
        };
        Ok(SubmitContext {
            now_ms,
            deployment,
            run: run_row,
            submitted,
        })
    }

    fn load_claim_context(
        &mut self,
        selector: &ClaimSelector,
    ) -> StoreResult<Option<ClaimContext>> {
        let (deployment, now_ms) = self.deployment()?;
        let (run, candidate) = match &selector.only {
            // Targeted: lock 2 before lock 4.
            Some(id) => {
                let run = match self.intent {
                    Intent::Write => self.query_opt(Q::RUN_FOR_CLAIM, &[&id.run])?,
                    Intent::Read => self.query_opt(Q::RUN, &[&id.run])?,
                };
                let run = run.map(|row| run_row(&row)).transpose()?;
                (run, self.invocation(id)?)
            }
            // Discovery skips locked rows, so lock 4 before lock 2 never waits.
            None => {
                let due = selector.due_by_ms.unwrap_or(now_ms);
                let candidate = match &selector.after {
                    None => self.query_opt(Q::DISCOVER, &[&selector.queues, &due])?,
                    Some(after) => self.query_opt(
                        Q::DISCOVER_AFTER,
                        &[
                            &selector.queues,
                            &after.not_before_ms,
                            &after.run,
                            &after.task,
                            &due,
                        ],
                    )?,
                };
                let candidate = candidate.map(|row| invocation(&row)).transpose()?;
                let run = match &candidate {
                    Some(row) => {
                        let q = match self.intent {
                            Intent::Write => Q::RUN_FOR_CLAIM,
                            Intent::Read => Q::RUN,
                        };
                        self.query_opt(q, &[&row.id.run])?
                            .map(|row| run_row(&row))
                            .transpose()?
                    }
                    None => None,
                };
                (run, candidate)
            }
        };
        let Some(candidate) = candidate else {
            return Ok(None);
        };
        let run = run.ok_or_else(|| corrupt("invocation without run"))?;
        let id = candidate.id.clone();
        let (worker, run_running) =
            match self.query_opt(Q::WORKER, &[&selector.worker_incarnation, &id.run])? {
                Some(row) => (Some(worker_row(&row)?), get(&row, 10)?),
                None => {
                    let row = self.query_opt(Q::RUNNING, &[&id.run])?;
                    (None, get(&row.ok_or_else(|| corrupt("count"))?, 0)?)
                }
            };
        let predecessors = self
            .query(Q::CLAIM_PREDECESSORS, &[&id.run, &id.task])?
            .iter()
            .map(|r| {
                let predecessor: String = get(r, 0)?;
                let commit: Option<String> = get(r, 6)?;
                let acceptance = match commit {
                    None => None,
                    Some(commit) => Some(AcceptanceRow {
                        commit,
                        invocation: InvocationId {
                            task: predecessor.clone(),
                            ..id.clone()
                        },
                        epoch: get(r, 7)?,
                        attempt: get(r, 8)?,
                        status: word(r, 9, parse_outcome_status)?,
                        outcome: get(r, 10)?,
                        accepted_at_ms: get(r, 11)?,
                    }),
                };
                Ok(Predecessor {
                    edge: EdgeRow {
                        run: id.run.clone(),
                        task: id.task.clone(),
                        predecessor,
                        kind: word(r, 1, EdgeKind::parse)?,
                        slot: get(r, 2)?,
                        parameter: get(r, 3)?,
                        optional: get(r, 4)?,
                        binding: get(r, 12)?,
                        seen: word(r, 13, PredecessorOutcome::parse)?,
                    },
                    state: word(r, 5, InvocationState::parse)?,
                    acceptance,
                })
            })
            .collect::<StoreResult<_>>()?;
        Ok(Some(ClaimContext {
            now_ms,
            deployment,
            worker,
            run,
            invocation: candidate,
            predecessors,
            run_running,
            scopes: ScopeContext::default(),
            inputs: InputContext::default(),
            placement: PlacementContext::default(),
            checkpoint: None,
            run_limit: None,
            gate: Default::default(),
            asset_inputs: Default::default(),
            limits: Default::default(),
            consumers: Default::default(),
        }))
    }

    fn load_completion_context(
        &mut self,
        fence: &Fence,
        commit: Option<&str>,
        fanout: u32,
    ) -> StoreResult<CompletionContext> {
        let id = &fence.invocation;
        let (deployment, now_ms) = self.deployment()?;
        let run = self.run(&id.run)?;
        let invocation = self.invocation(id)?;
        let attempt = match self.attempt(Q::ATTEMPT_OF, &[&fence.attempt, &id.run, &id.task])? {
            Some(row) => Some(row),
            // Another invocation's attempt is read, never locked, and is stale anyway.
            None => self.attempt(Q::ATTEMPT_BY_ID, &[&fence.attempt])?,
        };
        let (prior, dependents) = match commit {
            None => (None, Dependents::Loaded(Vec::new())),
            Some(commit) => {
                // After lock 4: a replay of this invocation's commit is visible.
                let prior = self.attempt(Q::ATTEMPT_BY_COMMIT, &[&commit])?;
                let successors = self.successors(&id.run, &id.task, None, i64::from(fanout) + 1)?;
                let dependents = if successors.len() > fanout as usize {
                    Dependents::Deferred
                } else {
                    let keys: Vec<_> = successors
                        .into_iter()
                        .map(|task| (id.run.clone(), task))
                        .collect();
                    Dependents::Loaded(self.waiting_dependents(&keys, Some(&id.task))?)
                };
                (prior, dependents)
            }
        };
        Ok(CompletionContext {
            now_ms,
            deployment,
            run,
            invocation,
            attempt,
            prior,
            dependents,
        })
    }

    fn load_settle_context(&mut self, id: &InvocationId) -> StoreResult<SettleContext> {
        let (deployment, now_ms) = self.deployment()?;
        let run = self.run(&id.run)?;
        let invocation = self.invocation(id)?;
        let attempt = match &invocation {
            Some(row) => self.current_attempt(row)?,
            None => None,
        };
        Ok(SettleContext {
            now_ms,
            deployment,
            run,
            invocation,
            attempt,
        })
    }

    fn load_scopes(&mut self, keys: &[ScopeKey], wait: bool) -> StoreResult<ScopeContext> {
        let mut context = ScopeContext::default();
        let write = self.intent == Intent::Write;
        let lock = if wait {
            Q::SCOPE_LOCK
        } else {
            Q::SCOPE_TRY_LOCK
        };
        for key in keys {
            let kind = key.kind.as_str();
            if context
                .generations
                .last()
                .is_none_or(|(known, name, _)| (*known, name) != (key.kind, &key.name))
            {
                // The anchor is a transaction-level advisory lock on the
                // deployment's (kind, name): it exists before the first row
                // does, and a claim can try it without ever waiting. Two
                // names that hash alike only share a lock.
                if write {
                    let taken = self
                        .query_opt(lock, &[&kind, &key.name])?
                        .map(|row| get::<Option<bool>>(&row, 0))
                        .transpose()?
                        .flatten();
                    if taken != Some(true) && !wait {
                        return Ok(ScopeContext {
                            contended: true,
                            ..ScopeContext::default()
                        });
                    }
                }
                let row = self.query_opt(Q::SCOPE_GENERATION, &[&kind, &key.name])?;
                let generation = row.map(|row| get(&row, 0)).transpose()?.unwrap_or(0);
                context
                    .generations
                    .push((key.kind, key.name.clone(), generation));
            }
            for row in self.query(Q::SCOPE_RESERVATIONS, &[&kind, &key.name, &key.slice])? {
                let row = reservation(&row)?;
                if !context.reservations.contains(&row) {
                    context.reservations.push(row);
                }
            }
            if key.kind == ScopeKind::Asset {
                for row in self.query(Q::SCOPE_ONCE, &[&key.name, &key.slice])? {
                    let row = OnceRow {
                        scope: ScopeKey {
                            kind: ScopeKind::Asset,
                            name: get(&row, 0)?,
                            slice: get(&row, 1)?,
                        },
                        run: get(&row, 2)?,
                        task: get(&row, 3)?,
                        epoch: get(&row, 4)?,
                        state: word(&row, 5, OnceState::parse)?,
                        repeat_authorised: get(&row, 6)?,
                        admitted_at_ms: get(&row, 7)?,
                    };
                    if !context.once.contains(&row) {
                        context.once.push(row);
                    }
                }
            }
        }
        Ok(context)
    }

    fn load_hold(&mut self, run: &str, task: &str, epoch: i64) -> StoreResult<Option<HoldDetail>> {
        let Some(found) = self.query_opt(Q::HOLD, &[&run, &task, &epoch])? else {
            return Ok(None);
        };
        let reservations = self
            .query(Q::HOLD_RESERVATIONS, &[&run, &task, &epoch])?
            .iter()
            .map(reservation)
            .collect::<StoreResult<_>>()?;
        let resolutions = self
            .query(Q::HOLD_RESOLUTIONS, &[&run, &task, &epoch])?
            .iter()
            .map(|row| {
                Ok(ResolutionRow {
                    run: get(row, 0)?,
                    task: get(row, 1)?,
                    epoch: get(row, 2)?,
                    action: word(row, 3, ResolutionAction::parse)?,
                    actor: get(row, 4)?,
                    explanation: get(row, 5)?,
                    evidence: get(row, 6)?,
                    commit: get(row, 7)?,
                    scopes: get(row, 8)?,
                    digest: get(row, 9)?,
                    at_ms: get(row, 10)?,
                })
            })
            .collect::<StoreResult<_>>()?;
        let mut limits =
            self.retention(|session| flow_store_api::limits::reservations_of(session, run, task))?;
        limits.retain(|row| row.epoch == epoch);
        Ok(Some(HoldDetail {
            hold: hold(&found)?,
            reservations,
            resolutions,
            limits,
        }))
    }

    fn load_holds(
        &mut self,
        after: Option<&(String, String, i64)>,
        limit: u32,
    ) -> StoreResult<Vec<HoldRow>> {
        self.deployment()?;
        let limit = i64::from(limit);
        let rows = match after {
            Some((run, task, epoch)) => self.query(Q::HOLDS_AFTER, &[&limit, run, task, epoch])?,
            None => self.query(Q::HOLDS, &[&limit])?,
        };
        rows.iter().map(hold).collect()
    }

    fn load_run_page(
        &mut self,
        run: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<RunPage> {
        let (deployment, now_ms) = self.deployment()?;
        let run_row = self
            .query_opt(Q::RUN_EXCLUSIVE, &[&run])?
            .map(|row| run_row(&row))
            .transpose()?;
        let limit = i64::from(limit);
        let rows = match after {
            None => self.query(Q::RUN_PAGE, &[&run, &limit])?,
            Some(after) => self.query(Q::RUN_PAGE_AFTER, &[&run, &limit, &after])?,
        };
        let rows = rows
            .iter()
            .map(invocation)
            .collect::<StoreResult<Vec<_>>>()?;
        let mut attempts = if rows.iter().any(|row| row.epoch > 0) {
            let tasks: Vec<&str> = rows.iter().map(|row| row.id.task.as_str()).collect();
            let epochs: Vec<i64> = rows.iter().map(|row| row.epoch).collect();
            self.query(Q::RUN_PAGE_ATTEMPTS, &[&run, &tasks, &epochs])?
                .iter()
                .map(attempt)
                .collect::<StoreResult<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let tasks = rows
            .into_iter()
            .map(|row| {
                let at = attempts
                    .iter()
                    .position(|a| a.invocation.task == row.id.task && a.epoch == row.epoch);
                (row, at.map(|at| attempts.swap_remove(at)))
            })
            .collect();
        Ok(RunPage {
            now_ms,
            deployment,
            run: run_row,
            tasks,
        })
    }

    fn load_propagation(&mut self, limit: u32) -> StoreResult<Option<PropagationPage>> {
        self.deployment()?;
        let Some(peek) = self.query_opt(Q::PROPAGATION_PEEK, &[])? else {
            return Ok(None);
        };
        let row = PropagationRow {
            run: get(&peek, 0)?,
            task: get(&peek, 1)?,
            after: get(&peek, 2)?,
        };
        let mut examined = self.successors(
            &row.run,
            &row.task,
            row.after.as_deref(),
            i64::from(limit) + 1,
        )?;
        let more = examined.len() > limit as usize;
        examined.truncate(limit as usize);
        let keys: Vec<_> = examined
            .iter()
            .map(|task| (row.run.clone(), task.clone()))
            .collect();
        // Lock 6, then lock 7. Another transaction that moved this row's
        // cursor meanwhile (it waited for that one's lock 6) evaluated
        // these successors itself: the page is reported moved, and the
        // step writes nothing.
        let dependents = self.waiting_dependents(&keys, Some(&row.task))?;
        let current = self.query_opt(Q::PROPAGATION, &[&row.run, &row.task])?;
        let moved = match current.map(|current| get::<Option<String>>(&current, 0)) {
            Some(Ok(after)) => after != row.after,
            Some(Err(error)) => return Err(error),
            None => true,
        };
        if moved {
            return Ok(Some(PropagationPage {
                dependents: Vec::new(),
                next: None,
                row,
                moved: true,
            }));
        }
        Ok(Some(PropagationPage {
            dependents,
            next: examined.pop().filter(|_| more),
            row,
            moved: false,
        }))
    }

    fn load_waiting(
        &mut self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> StoreResult<WaitingPage> {
        self.deployment()?;
        let scan = i64::from(limit) + 1;
        let rows = match after {
            None => self.query(Q::WAITING_SCAN, &[&scan])?,
            Some(id) => self.query(Q::WAITING_SCAN_AFTER, &[&scan, &id.run, &id.task])?,
        };
        let mut keys = rows
            .iter()
            .map(|row| Ok((get::<String>(row, 0)?, get::<String>(row, 1)?)))
            .collect::<StoreResult<Vec<_>>>()?;
        let more = keys.len() > limit as usize;
        keys.truncate(limit as usize);
        let dependents = self.waiting_dependents(&keys, None)?;
        let next = match keys.last() {
            Some((run, task)) if more => {
                // The cursor names a position; its revision is that of the
                // locked row when it is still waiting, else of the run.
                let revision = match dependents
                    .iter()
                    .find(|d| &d.invocation.id.run == run && &d.invocation.id.task == task)
                {
                    Some(d) => d.invocation.id.revision.clone(),
                    None => {
                        self.run(run)?
                            .ok_or_else(|| corrupt("invocation without run"))?
                            .revision
                    }
                };
                Some(InvocationId {
                    run: run.clone(),
                    revision,
                    task: task.clone(),
                })
            }
            _ => None,
        };
        Ok(WaitingPage { dependents, next })
    }

    fn load_attempt_by_commit(&mut self, commit: &str) -> StoreResult<Option<AttemptRow>> {
        self.deployment()?;
        self.attempt(Q::ATTEMPT_BY_COMMIT, &[&commit])
    }

    fn load_checkpoint(
        &mut self,
        run: &str,
        task: &str,
        epoch: Option<i64>,
    ) -> StoreResult<Option<CheckpointRow>> {
        self.query_opt(Q::CHECKPOINT, &[&run, &task, &epoch])?
            .map(|r| {
                Ok(CheckpointRow {
                    run: get(&r, 0)?,
                    task: get(&r, 1)?,
                    epoch: get(&r, 2)?,
                    commit: get(&r, 3)?,
                    codec_contract: get(&r, 4)?,
                    representation: word(&r, 5, Representation::parse)?,
                    store: get(&r, 6)?,
                    bytes: get(&r, 7)?,
                    size: get(&r, 8)?,
                    digest: get(&r, 9)?,
                    delay_ms: get(&r, 10)?,
                    wake_at_ms: get(&r, 11)?,
                    committed_at_ms: get(&r, 12)?,
                })
            })
            .transpose()
    }

    fn load_outputs(&mut self, commit: &str) -> StoreResult<Vec<OutputRow>> {
        self.query(Q::OUTPUTS, &[&commit])?
            .iter()
            .map(|r| {
                Ok(OutputRow {
                    commit: get(r, 0)?,
                    slot: get(r, 1)?,
                    codec_contract: get(r, 2)?,
                    representation: word(r, 3, Representation::parse)?,
                    store: get(r, 4)?,
                    bytes: get(r, 5)?,
                    size: get(r, 6)?,
                    digest: get(r, 7)?,
                    expired_at_ms: get(r, 8)?,
                })
            })
            .collect()
    }

    fn load_asset_records(
        &mut self,
        commit: &str,
    ) -> StoreResult<(Vec<MaterializationRow>, Vec<CheckResultRow>)> {
        let partition = |key: String| (!key.is_empty()).then_some(key);
        let materializations = self
            .query(Q::MATERIALIZATIONS, &[&commit])?
            .iter()
            .map(|r| {
                Ok(MaterializationRow {
                    commit: get(r, 0)?,
                    asset: get(r, 1)?,
                    partition: partition(get(r, 2)?),
                    run: get(r, 3)?,
                    task: get(r, 4)?,
                    epoch: get(r, 5)?,
                    attempt: get(r, 6)?,
                    slot: get(r, 7)?,
                    size: get(r, 8)?,
                    digest: get(r, 9)?,
                    accepted_at_ms: get(r, 10)?,
                    coverage: word(r, 11, flow_store_api::partitions::Coverage::parse)?,
                    order_key: get(r, 12)?,
                })
            })
            .collect::<StoreResult<Vec<_>>>()?;
        let checks = self
            .query(Q::CHECK_RESULTS, &[&commit])?
            .iter()
            .map(|r| {
                Ok(CheckResultRow {
                    commit: get(r, 0)?,
                    check: get(r, 1)?,
                    asset: get(r, 2)?,
                    partition: partition(get(r, 3)?),
                    run: get(r, 4)?,
                    task: get(r, 5)?,
                    severity: word(r, 6, CheckSeverity::parse)?,
                    verdict: word(r, 7, CheckVerdict::parse)?,
                    accepted_at_ms: get(r, 8)?,
                })
            })
            .collect::<StoreResult<Vec<_>>>()?;
        Ok((materializations, checks))
    }

    fn load_output_schemas(
        &mut self,
        commit: &str,
    ) -> StoreResult<Vec<(OutputSchemaRow, ObservedSchemaRow)>> {
        self.query(Q::OUTPUT_SCHEMAS, &[&commit])?
            .iter()
            .map(|r| {
                Ok((
                    OutputSchemaRow {
                        commit: get(r, 0)?,
                        slot: get(r, 1)?,
                        run: get(r, 2)?,
                        task: get(r, 3)?,
                        schema: get(r, 4)?,
                        rows: get(r, 5)?,
                        shape: get(r, 6)?,
                    },
                    ObservedSchemaRow {
                        digest: get(r, 7)?,
                        format: get(r, 8)?,
                        body: get(r, 9)?,
                    },
                ))
            })
            .collect()
    }

    fn load_inputs(&mut self, commits: &[String]) -> StoreResult<InputContext> {
        let outputs = self
            .query(Q::OUTPUT_HEADS, &[&commits])?
            .iter()
            .map(|r| {
                Ok(OutputHead {
                    commit: get(r, 0)?,
                    slot: get(r, 1)?,
                    codec_contract: get(r, 2)?,
                    representation: word(r, 3, Representation::parse)?,
                    store: get(r, 4)?,
                    size: get(r, 5)?,
                    digest: get(r, 6)?,
                    expired_at_ms: get(r, 7)?,
                })
            })
            .collect::<StoreResult<_>>()?;
        let unavailable = self
            .query(Q::UNAVAILABLE_OF, &[&commits])?
            .iter()
            .map(unavailable_row)
            .collect::<StoreResult<_>>()?;
        Ok(InputContext {
            outputs,
            unavailable,
        })
    }

    fn load_unavailable(
        &mut self,
        after: Option<&(String, String)>,
        limit: u32,
    ) -> StoreResult<Vec<InputUnavailableRow>> {
        let limit = i64::from(limit);
        let rows = match after {
            None => self.query(Q::UNAVAILABLE_OPEN, &[&limit])?,
            Some((commit, slot)) => {
                self.query(Q::UNAVAILABLE_OPEN_AFTER, &[&limit, commit, slot])?
            }
        };
        rows.iter().map(unavailable_row).collect()
    }

    fn load_expiring(&mut self, limit: u32) -> StoreResult<Vec<(InvocationId, i64)>> {
        self.query(Q::EXPIRING, &[&i64::from(limit)])?
            .iter()
            .map(|r| {
                let id = InvocationId {
                    run: get(r, 0)?,
                    revision: get(r, 1)?,
                    task: get(r, 2)?,
                };
                Ok((id, get(r, 3)?))
            })
            .collect()
    }

    fn load_runs(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<RunRow>> {
        self.deployment()?;
        let limit = i64::from(limit);
        let rows = match after {
            None => self.query(Q::RUNS, &[&limit])?,
            Some(after) => self.query(Q::RUNS_AFTER, &[&limit, &after])?,
        };
        rows.iter().map(run_row).collect()
    }

    fn list_runs(&mut self, query: &RunQuery<'_>) -> StoreResult<Vec<ListedRun>> {
        self.retention(|session| flow_store_api::run_list::list(session, query))
    }

    fn load_worker(&mut self, incarnation: &str) -> StoreResult<Option<WorkerRow>> {
        self.deployment()?;
        self.query_opt(Q::WORKER_ROW, &[&incarnation])?
            .as_ref()
            .map(worker_row)
            .transpose()
    }

    fn load_workers(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<WorkerRow>> {
        self.deployment()?;
        let limit = i64::from(limit);
        let rows = match after {
            None => self.query(Q::WORKERS, &[&limit])?,
            Some(after) => self.query(Q::WORKERS_AFTER, &[&limit, &after])?,
        };
        rows.iter().map(worker_row).collect()
    }

    fn load_open_workers(
        &mut self,
        logical_id: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        self.deployment()?;
        self.query(Q::OPEN_WORKERS, &[&logical_id, &i64::from(limit), &after])?
            .iter()
            .map(worker_row)
            .collect()
    }

    fn load_unreferenced_workers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        self.deployment()?;
        self.query(Q::UNREFERENCED_WORKERS, &[&i64::from(limit), &after])?
            .iter()
            .map(worker_row)
            .collect()
    }

    fn load_project(&mut self) -> StoreResult<ProjectState> {
        let head = self
            .query_opt(Q::PROJECT_HEAD, &[])?
            .map(|row| project_revision_row(&row))
            .transpose()?;
        let flows = self
            .query(Q::FLOWS, &[])?
            .iter()
            .map(flow_row)
            .collect::<StoreResult<_>>()?;
        let resources = self
            .query(Q::RESOURCES, &[])?
            .iter()
            .map(resource_row)
            .collect::<StoreResult<_>>()?;
        Ok(ProjectState {
            head,
            flows,
            resources,
        })
    }

    fn load_project_revision(
        &mut self,
        plan_digest: &str,
    ) -> StoreResult<Option<ProjectRevisionRow>> {
        self.query_opt(Q::PROJECT_REVISION, &[&plan_digest])?
            .map(|row| project_revision_row(&row))
            .transpose()
    }

    fn load_flow(&mut self, name: &str) -> StoreResult<Option<FlowRow>> {
        self.query_opt(Q::FLOW, &[&name])?
            .map(|row| flow_row(&row))
            .transpose()
    }

    fn load_resource(
        &mut self,
        kind: ResourceKind,
        name: &str,
    ) -> StoreResult<Option<ResourceRow>> {
        self.query_opt(Q::RESOURCE, &[&kind.as_str(), &name])?
            .map(|row| resource_row(&row))
            .transpose()
    }

    fn load_flow_usage(&mut self, flow: &str) -> StoreResult<FlowUsage> {
        let row = self
            .query_opt(Q::FLOW_USAGE, &[&flow])?
            .ok_or_else(|| corrupt("count"))?;
        Ok(FlowUsage {
            unfinished_runs: get(&row, 0)?,
            open_holds: get(&row, 1)?,
            once_admissions: get(&row, 2)?,
            gate_waiting: get(&row, 3)?,
        })
    }

    fn load_run_admission(
        &mut self,
        flow: &str,
        run: Option<&RunRow>,
        wait: bool,
    ) -> StoreResult<Option<RunAdmission>> {
        if self.intent == Intent::Write {
            // The flow's admission anchor: a transaction-level advisory lock
            // on the deployment's ("run_limit", flow), like a scope anchor.
            let lock = if wait {
                Q::SCOPE_LOCK
            } else {
                Q::SCOPE_TRY_LOCK
            };
            let taken = self
                .query_opt(lock, &[&"run_limit", &flow])?
                .map(|row| get::<Option<bool>>(&row, 0))
                .transpose()?
                .flatten();
            if taken != Some(true) && !wait {
                return Ok(None);
            }
        }
        let (name, created_at_ms) = match run {
            Some(row) => (Some(row.run.as_str()), row.created_at_ms),
            None => (None, 0),
        };
        let row = self
            .query_opt(Q::RUN_ADMISSION, &[&flow, &name, &created_at_ms])?
            .ok_or_else(|| corrupt("count"))?;
        let ahead = get(&row, 0)?;
        let started = match name {
            Some(name) => {
                let row = self
                    .query_opt(Q::RUN_STARTED, &[&name])?
                    .ok_or_else(|| corrupt("exists"))?;
                get(&row, 0)?
            }
            None => false,
        };
        Ok(Some(RunAdmission { ahead, started }))
    }

    fn load_maintenance(&mut self) -> StoreResult<Vec<MaintenanceJobRow>> {
        self.deployment()?;
        self.query(Q::MAINTENANCE, &[])?
            .iter()
            .map(maintenance_row)
            .collect()
    }

    fn load_events(&mut self, limit: u32) -> StoreResult<Vec<EventRow>> {
        self.query(Q::EVENTS, &[&i64::from(limit)])?
            .iter()
            .map(|r| {
                Ok(EventRow {
                    run: get(r, 0)?,
                    task: get(r, 1)?,
                    epoch: get(r, 2)?,
                    kind: word(r, 3, EventKind::parse)?,
                    commit: get(r, 4)?,
                    at_ms: get(r, 5)?,
                })
            })
            .collect()
    }

    fn load_capability(&mut self, revision: &str) -> StoreResult<Option<String>> {
        self.query(Q::CAPABILITY, &[&revision])?
            .first()
            .map(|r| get(r, 0))
            .transpose()
    }

    fn load_policy(&mut self) -> StoreResult<Option<PolicyHead>> {
        let Some(policy) = self
            .query(Q::POLICY_HEAD, &[])?
            .first()
            .map(|r| {
                Ok::<_, StoreError>(PolicyRow {
                    generation: get(r, 0)?,
                    revision: get(r, 1)?,
                    document: get(r, 2)?,
                    published_at_ms: get(r, 3)?,
                })
            })
            .transpose()?
        else {
            return Ok(None);
        };
        let groups = self
            .query(Q::TASK_GROUPS, &[&policy.generation])?
            .iter()
            .map(|r| {
                Ok(TaskGroupRow {
                    policy: get(r, 0)?,
                    name: get(r, 1)?,
                    tasks: get(r, 2)?,
                    children: get(r, 3)?,
                })
            })
            .collect::<StoreResult<_>>()?;
        Ok(Some(PolicyHead { policy, groups }))
    }

    fn load_domains(&mut self) -> StoreResult<Vec<DomainRow>> {
        self.query(Q::DOMAINS, &[])?
            .iter()
            .map(|r| {
                Ok(DomainRow {
                    name: get(r, 0)?,
                    generation: get(r, 1)?,
                    owner: get(r, 2)?,
                    changed_at_ms: get(r, 3)?,
                })
            })
            .collect()
    }

    fn load_binding(&mut self, run: &str, task: &str) -> StoreResult<Option<BindingRow>> {
        self.query(Q::BINDING, &[&run, &task])?
            .first()
            .map(|r| {
                Ok(BindingRow {
                    run: get(r, 0)?,
                    task: get(r, 1)?,
                    source_run: get(r, 2)?,
                    commit: get(r, 3)?,
                })
            })
            .transpose()
    }

    fn load_run_link(&mut self, run: &str) -> StoreResult<Option<RunLinkRow>> {
        self.query(Q::RUN_LINK, &[&run])?
            .first()
            .map(|r| {
                Ok(RunLinkRow {
                    run: get(r, 0)?,
                    parent: get(r, 1)?,
                    request: get(r, 2)?,
                    decision: get(r, 3)?,
                })
            })
            .transpose()
    }

    fn load_expansions(&mut self, run: &str) -> StoreResult<Vec<ExpansionRow>> {
        self.query(Q::EXPANSIONS, &[&run])?
            .iter()
            .map(|r| {
                Ok(ExpansionRow {
                    run: get(r, 0)?,
                    producer: get(r, 1)?,
                    template: get(r, 2)?,
                    commit: get(r, 3)?,
                    children: get(r, 4)?,
                    manifest: get(r, 5)?,
                    sealed_at_ms: get(r, 6)?,
                })
            })
            .collect()
    }

    fn load_plan(&mut self, revision: &str) -> StoreResult<Option<Vec<u8>>> {
        self.query(Q::PLAN_DOCUMENT, &[&revision])?
            .first()
            .map(|r| get(r, 0))
            .transpose()
    }

    fn load_run_summary(&mut self, run: &str) -> StoreResult<Option<RunSummary>> {
        let Some(row) = self
            .query(Q::RUN_PLAIN, &[&run])?
            .first()
            .map(run_row)
            .transpose()?
        else {
            return Ok(None);
        };
        let mut states = self
            .query(Q::RUN_STATES, &[&run])?
            .iter()
            .map(|r| Ok((word(r, 0, InvocationState::parse)?, get(r, 1)?)))
            .collect::<StoreResult<Vec<(InvocationState, i64)>>>()?;
        states.sort_unstable();
        let failed_hooks = self
            .query(Q::RUN_FAILED_HOOKS, &[&run])?
            .first()
            .map(|r| get(r, 0))
            .transpose()?
            .unwrap_or(0);
        Ok(Some(RunSummary {
            run: row,
            states,
            failed_hooks,
        }))
    }

    fn load_tombstone(&mut self, run: &str) -> StoreResult<Option<RunTombstoneRow>> {
        self.retention(|session| retention::tombstone(session, run))
    }

    fn load_history_runs_pin(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<flow_store_api::history::HistoryRunsPin>> {
        self.retention(|session| flow_store_api::history::runs_pin(session, batch))
    }

    fn load_tombstones(
        &mut self,
        after: Option<&str>,
        state: Option<TombstoneState>,
        limit: u32,
    ) -> StoreResult<Vec<RunTombstoneRow>> {
        self.retention(|session| retention::tombstones(session, after, state, limit))
    }

    fn load_retention_facts(
        &mut self,
        after: Option<&str>,
        only: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<RetentionFacts>> {
        self.deployment()?;
        self.retention(|session| retention::facts(session, after, only, limit))
    }

    fn load_newest_terminal(
        &mut self,
        flow: Option<&str>,
        revision: &str,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        self.retention(|session| retention::newest_terminal(session, flow, revision, limit))
    }

    fn load_run_extent(&mut self, run: &str) -> StoreResult<Vec<(RunTable, i64)>> {
        self.retention(|session| retention::extent(session, run))
    }

    fn load_pin(&mut self, kind: PinKind, name: &str) -> StoreResult<Option<RetentionPinRow>> {
        self.retention(|session| retention::pin(session, kind, name))
    }

    fn load_run_values(&mut self, run: &str) -> StoreResult<Vec<RunValue>> {
        self.retention(|session| values::run_values(session, run))
    }

    fn load_condemned(
        &mut self,
        store: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<CondemnedRow>> {
        self.retention(|session| values::condemned(session, store, after, limit))
    }

    fn load_condemned_object(
        &mut self,
        store: &str,
        digest: &str,
    ) -> StoreResult<Option<CondemnedRow>> {
        self.retention(|session| values::condemned_object(session, store, digest))
    }

    fn load_referenced(&mut self, store: &str, digests: &[String]) -> StoreResult<Vec<String>> {
        self.retention(|session| values::referenced(session, store, digests))
    }

    fn load_plan_candidates(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<PlanCandidate>> {
        self.retention(|session| values::plan_candidates(session, after, limit))
    }

    fn load_flow_revisions(&mut self, flow: &str, limit: u32) -> StoreResult<Vec<String>> {
        self.retention(|session| values::flow_revisions(session, flow, limit))
    }

    fn load_automation(&mut self, name: &str) -> StoreResult<Option<AutomationRow>> {
        let lock = self.intent == Intent::Write;
        self.retention(|session| automation::automation(session, name, lock))
    }

    fn load_due_automations(
        &mut self,
        kinds: &[AutomationKind],
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        let lock = self.intent == Intent::Write;
        self.retention(|session| automation::due(session, kinds, limit, lock))
    }

    fn load_automations(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        self.retention(|session| automation::automations(session, after, limit))
    }

    fn load_pending_requests(&mut self, limit: u32) -> StoreResult<Vec<AutomationRequestRow>> {
        self.retention(|session| automation::pending(session, limit))
    }

    fn load_request(
        &mut self,
        automation: &str,
        key: &str,
    ) -> StoreResult<Option<AutomationRequestRow>> {
        let lock = self.intent == Intent::Write;
        self.retention(|session| automation::request(session, automation, key, lock))
    }

    fn load_open_requests(
        &mut self,
        automation: &str,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        let lock = self.intent == Intent::Write;
        self.retention(|session| automation::open(session, automation, limit, lock))
    }

    fn load_requests(
        &mut self,
        automation: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        self.retention(|session| automation::requests(session, automation, after, limit))
    }

    fn load_evaluations(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationEvaluationRow>> {
        self.retention(|session| automation::evaluations(session, automation, after, limit))
    }

    fn load_members(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationMemberRow>> {
        self.retention(|session| automation::members(session, automation, after, limit))
    }

    fn load_finished_runs(
        &mut self,
        flow: &str,
        automation: &str,
        created_from_ms: i64,
        outcomes: &[RunOutcome],
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<FinishedRun>> {
        self.retention(|session| {
            automation::finished_runs(
                session,
                flow,
                automation,
                created_from_ms,
                outcomes,
                after,
                limit,
            )
        })
    }

    fn load_latest_materialization(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<MaterializationRow>> {
        self.retention(|session| automation::latest_materialization(session, asset))
    }
    // Partitions and ordering.

    fn load_partition_domain(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::PartitionDomainRow>> {
        let lock = self.intent == Intent::Write;
        self.retention(|session| flow_store_api::partitions::domain(session, name, lock))
    }

    fn load_partition_domains(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::PartitionDomainRow>> {
        self.retention(|session| flow_store_api::partitions::domains(session, after, limit))
    }

    fn load_partition_domain_revision(
        &mut self,
        domain: &str,
        at_or_before: i64,
    ) -> StoreResult<Option<flow_store_api::partitions::DomainRevisionRow>> {
        self.retention(|session| {
            flow_store_api::partitions::domain_revision(session, domain, at_or_before)
        })
    }

    fn load_partition_members(
        &mut self,
        domain: &str,
        revision: i64,
        after_ordinal: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::PartitionMemberRow>> {
        self.retention(|session| {
            flow_store_api::partitions::members(session, domain, revision, after_ordinal, limit)
        })
    }

    fn load_partition_member(
        &mut self,
        domain: &str,
        key: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::PartitionMemberRow>> {
        self.retention(|session| flow_store_api::partitions::member(session, domain, key))
    }

    fn load_partition_member_at(
        &mut self,
        domain: &str,
        key: &str,
        revision: i64,
    ) -> StoreResult<Option<flow_store_api::partitions::PartitionMemberRow>> {
        self.retention(|session| {
            flow_store_api::partitions::member_at(session, domain, key, revision)
        })
    }

    fn load_partition_members_last(
        &mut self,
        domain: &str,
        revision: i64,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::PartitionMemberRow>> {
        self.retention(|session| {
            flow_store_api::partitions::members_last(session, domain, revision, limit)
        })
    }

    fn load_partition_member_revision(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        self.retention(|session| flow_store_api::partitions::member_revision(session, domain))
    }

    fn load_partition_max_ordinal(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        self.retention(|session| flow_store_api::partitions::max_ordinal(session, domain))
    }

    fn load_asset_partition(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::AssetPartitionRow>> {
        self.retention(|session| flow_store_api::partitions::asset_partition(session, asset))
    }

    fn load_asset_partitions(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::AssetPartitionRow>> {
        self.retention(|session| {
            flow_store_api::partitions::asset_partitions(session, after, limit)
        })
    }

    fn load_run_partitions(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<flow_store_api::partitions::RunPartitionRow>> {
        self.retention(|session| flow_store_api::partitions::run_partitions(session, run))
    }

    fn load_open_run_partitions(
        &mut self,
        domain: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::RunPartitionRow>> {
        self.retention(|session| {
            flow_store_api::partitions::open_run_partitions(session, domain, after, limit)
        })
    }

    fn load_asset_inputs(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::partitions::AssetInputRow>> {
        self.retention(|session| flow_store_api::partitions::asset_inputs(session, run, task))
    }

    fn load_slice_records(
        &mut self,
        asset: &str,
        keys: &[String],
    ) -> StoreResult<Vec<MaterializationRow>> {
        self.retention(|session| flow_store_api::partitions::slice_records(session, asset, keys))
    }

    fn load_slice_range(
        &mut self,
        asset: &str,
        from_order: i64,
        to_order: i64,
        after: Option<(i64, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        self.retention(|session| {
            flow_store_api::partitions::slice_range(
                session, asset, from_order, to_order, after, limit,
            )
        })
    }

    fn load_unrequested_materializations(
        &mut self,
        automation: &str,
        asset: &str,
        from_ms: i64,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        self.retention(|session| {
            flow_store_api::partitions::unrequested_materializations(
                session, automation, asset, from_ms, limit,
            )
        })
    }

    fn load_slice_mismatches(&mut self, limit: u32) -> StoreResult<Vec<String>> {
        self.retention(|session| flow_store_api::partitions::slice_mismatches(session, limit))
    }

    fn load_evaluation_export(
        &mut self,
        automation: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::EvaluationExport>> {
        self.retention(|session| flow_store_api::partitions::evaluation_export(session, automation))
    }

    fn load_evaluation_batch(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<flow_store_api::partitions::EvaluationBatchRow>> {
        self.retention(|session| flow_store_api::partitions::evaluation_batch(session, batch))
    }

    fn load_open_evaluation_batches(
        &mut self,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::partitions::EvaluationBatchRow>> {
        self.retention(|session| {
            flow_store_api::partitions::open_evaluation_batches(session, limit)
        })
    }

    fn load_gate(
        &mut self,
        query: &flow_store_api::orders::GateQuery,
    ) -> StoreResult<flow_store_api::orders::GateContext> {
        self.retention(|session| flow_store_api::orders::gate(session, query))
    }

    fn load_order_stream(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<flow_store_api::orders::OrderStreamRow>> {
        self.retention(|session| flow_store_api::orders::stream(session, stream))
    }

    fn load_order_streams(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderStreamRow>> {
        self.retention(|session| flow_store_api::orders::streams(session, after, limit))
    }

    fn load_order_stream_names(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        self.retention(|session| flow_store_api::orders::stream_names(session, after, limit))
    }

    fn load_order_units(
        &mut self,
        stream: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderUnitRow>> {
        self.retention(|session| flow_store_api::orders::units(session, stream, after, limit))
    }

    fn load_order_latest(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<flow_store_api::orders::OrderUnitRow>> {
        self.retention(|session| flow_store_api::orders::latest(session, stream))
    }

    fn load_order_occupants(
        &mut self,
        stream: &str,
        after: Option<(&str, &str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderOccupant>> {
        self.retention(|session| flow_store_api::orders::occupants(session, stream, after, limit))
    }

    fn lock_order_unit(
        &mut self,
        stream: &str,
        position: &str,
    ) -> StoreResult<Option<flow_store_api::orders::OrderUnitRow>> {
        self.retention(|session| flow_store_api::orders::unit_locked(session, stream, position))
    }

    fn load_order_marks(
        &mut self,
        stream: &str,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderMarkRow>> {
        self.retention(|session| flow_store_api::orders::marks(session, stream))
    }

    fn load_order_members(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderMemberRow>> {
        self.retention(|session| flow_store_api::orders::members(session, run, task))
    }

    fn load_order_decisions(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::orders::OrderDecisionRow>> {
        self.retention(|session| flow_store_api::orders::decisions(session, run, task))
    }

    fn load_source(
        &mut self,
        name: &str,
        lock: bool,
    ) -> StoreResult<Option<flow_store_api::sources::SourceRow>> {
        let lock = lock && self.intent == Intent::Write;
        self.retention(|session| flow_store_api::sources::source(session, name, lock))
    }

    fn load_sources(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::sources::SourceRow>> {
        self.retention(|session| flow_store_api::sources::sources(session, after, limit))
    }

    fn load_source_polls(
        &mut self,
        source: &str,
        before: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::sources::SourcePollRow>> {
        self.retention(|session| flow_store_api::sources::polls(session, source, before, limit))
    }

    fn load_source_poll(
        &mut self,
        commit: &str,
    ) -> StoreResult<Option<flow_store_api::sources::SourcePollRow>> {
        self.retention(|session| flow_store_api::sources::poll_by_commit(session, commit))
    }

    fn load_observed_schema(
        &mut self,
        digest: &str,
    ) -> StoreResult<Option<flow_store_api::ObservedSchemaRow>> {
        self.retention(|session| flow_store_api::sources::observed_schema(session, digest))
    }

    fn lock_consumer(&mut self, name: &str, wait: bool) -> StoreResult<bool> {
        if self.intent != Intent::Write {
            return Ok(true);
        }
        // The consumer's anchor: a transaction-level advisory lock on the
        // deployment's ("consumer", name), like a scope anchor.
        let lock = if wait {
            Q::SCOPE_LOCK
        } else {
            Q::SCOPE_TRY_LOCK
        };
        let taken = self
            .query_opt(lock, &[&"consumer", &name])?
            .map(|row| get::<Option<bool>>(&row, 0))
            .transpose()?
            .flatten();
        Ok(wait || taken == Some(true))
    }

    fn load_consumer(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<flow_store_api::consumers::ConsumerRow>> {
        self.retention(|session| flow_store_api::consumers::consumer(session, name))
    }

    fn load_consumers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::ConsumerRow>> {
        self.retention(|session| flow_store_api::consumers::consumers(session, after, limit))
    }

    fn load_pending(
        &mut self,
        consumer: &str,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::Pending>> {
        self.retention(|session| flow_store_api::consumers::pending(session, consumer, limit))
    }

    fn load_applications(
        &mut self,
        consumer: &str,
        generation: i64,
        owner: Option<(&str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::ApplicationRow>> {
        self.retention(|session| {
            flow_store_api::consumers::applications(session, consumer, generation, owner, limit)
        })
    }

    fn load_owned_applications(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<flow_store_api::consumers::ApplicationRow>> {
        self.retention(|session| flow_store_api::consumers::owned(session, run, task))
    }

    fn load_consumer_holders(
        &mut self,
        consumer: &str,
        generation: i64,
        run: &str,
        task: &str,
        most: u32,
    ) -> StoreResult<Vec<flow_store_api::consumers::ApplicationRow>> {
        self.retention(|session| {
            flow_store_api::consumers::holders(session, consumer, generation, run, task, most)
        })
    }

    fn load_consumer_counts(
        &mut self,
        consumer: &str,
    ) -> StoreResult<flow_store_api::consumers::ConsumerCounts> {
        self.retention(|session| flow_store_api::consumers::counts(session, consumer))
    }

    fn load_limits(&mut self) -> StoreResult<Vec<flow_store_api::limits::LimitRow>> {
        self.query(Q::LIMITS, &[])?
            .iter()
            .map(|r| {
                Ok(flow_store_api::limits::LimitRow {
                    name: get(r, 0)?,
                    state: word(r, 1, flow_store_api::limits::LimitState::parse)?,
                    slots: get(r, 2)?,
                    members: get(r, 3)?,
                    revision: get(r, 4)?,
                    changed_at_ms: get(r, 5)?,
                    rate: match (get(r, 6)?, get(r, 7)?) {
                        (Some(count), Some(period_ms)) => {
                            Some(flow_store_api::limits::Rate { count, period_ms })
                        }
                        _ => None,
                    },
                    burst: get(r, 8)?,
                    jitter_pct: get(r, 9)?,
                    next_unit_ms: get(r, 10)?,
                    paused_until_ms: get(r, 11)?,
                    pause: get(r, 12)?,
                    on_throttle: get(r, 13)?,
                })
            })
            .collect()
    }

    fn load_limit(&mut self, name: &str) -> StoreResult<Option<flow_store_api::limits::LimitRow>> {
        self.retention(|session| flow_store_api::limits::limit(session, name))
    }

    fn load_limit_slots(
        &mut self,
        names: &[String],
        run: &str,
        task: &str,
        wait: bool,
    ) -> StoreResult<flow_store_api::limits::LimitSlots> {
        let lock = self.intent == Intent::Write;
        self.retention(|session| {
            flow_store_api::limits::slots(session, names, run, task, wait, lock)
        })
    }

    fn load_limit_reservations(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitReservationRow>> {
        self.retention(|session| flow_store_api::limits::reservations_of(session, run, task))
    }

    fn load_limit_holders(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitReservationRow>> {
        self.retention(|session| flow_store_api::limits::holders(session, limit, most))
    }

    fn load_limit_waiters(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitWaiter>> {
        self.retention(|session| flow_store_api::limits::waiters(session, limit, most))
    }

    fn load_limit_usage(&mut self, limit: &str) -> StoreResult<flow_store_api::limits::LimitUsage> {
        self.retention(|session| flow_store_api::limits::usage(session, limit))
    }

    fn load_limit_throttles(
        &mut self,
        run: &str,
        task: &str,
        epoch: i64,
    ) -> StoreResult<flow_store_api::limits::LimitThrottles> {
        self.retention(|session| flow_store_api::limits::throttles(session, run, task, epoch))
    }

    fn load_run_throttles(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<flow_store_api::limits::TaskThrottles>> {
        self.retention(|session| flow_store_api::limits::run_throttles(session, run))
    }

    fn load_limit_waits(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<flow_store_api::limits::LimitWaiterRow>> {
        self.retention(|session| flow_store_api::limits::waits(session, run, task))
    }

    fn apply(&mut self, mutations: Vec<Mutation>) -> StoreResult<()> {
        if self.intent != Intent::Write {
            return Err(StoreError::Conflict("apply in a read transaction".into()));
        }
        if self.poisoned {
            return Err(StoreError::Conflict(
                "apply after a failed statement".into(),
            ));
        }
        let mut mutations = mutations.into_iter().peekable();
        // A submission's initial counts: no edge to move, so after the
        // inserts of the same run of mutations.
        let initial = |mutation: &Mutation| matches!(mutation, Mutation::CountPredecessors { seen, .. } if seen.is_empty());
        while let Some(mutation) = mutations.next() {
            let (mut invocations, mut edges, mut counts) = (Vec::new(), Vec::new(), Vec::new());
            match mutation {
                Mutation::InsertInvocation(row) => invocations.push(row),
                Mutation::InsertEdge(row) => edges.push(row),
                // A reap step's deletes are one statement.
                Mutation::DeleteWorker { incarnation } => {
                    let mut incarnations = vec![incarnation];
                    while let Some(Mutation::DeleteWorker { .. }) = mutations.peek() {
                        if let Some(Mutation::DeleteWorker { incarnation }) = mutations.next() {
                            incarnations.push(incarnation);
                        }
                    }
                    self.delete_workers(incarnations)?;
                    continue;
                }
                other => {
                    self.apply_one(other)?;
                    continue;
                }
            }
            // Inserts into two tables without keys between them commute, so
            // a run of them is written as one statement per table.
            while let Some(next) = mutations.peek() {
                if !matches!(
                    next,
                    Mutation::InsertInvocation(_) | Mutation::InsertEdge(_)
                ) && !initial(next)
                {
                    break;
                }
                match mutations.next() {
                    Some(Mutation::InsertInvocation(row)) => invocations.push(row),
                    Some(Mutation::InsertEdge(row)) => edges.push(row),
                    Some(Mutation::CountPredecessors {
                        run,
                        task,
                        expect,
                        counts: to,
                        ..
                    }) => counts.push((run, task, expect, to)),
                    _ => unreachable!("peeked"),
                }
            }
            self.insert_invocations(invocations)?;
            self.insert_edges(edges)?;
            self.count_predecessors(counts)?;
        }
        Ok(())
    }

    fn commit(mut self) -> StoreResult<CommitOutcome> {
        if self.poisoned {
            // PostgreSQL answers COMMIT of a failed transaction with ROLLBACK.
            return Err(StoreError::Conflict(
                "commit of a transaction with a failed statement".into(),
            ));
        }
        if self.intent == Intent::Write
            && let Some(hook) = self.before_commit.as_mut()
        {
            hook();
        }
        let tx = self.tx.take().expect("open transaction");
        *self.exchanges += 1;
        match tx.commit() {
            Ok(()) => Ok(CommitOutcome::Committed),
            // The server answered: the transaction did not commit.
            Err(error) if error.as_db_error().is_some() => Err(db(error)),
            // No answer (connection lost, closed or timed out during COMMIT):
            // the commit may or may not have taken effect.
            Err(_) => Ok(CommitOutcome::Unknown),
        }
    }
}

impl PostgresTx<'_> {
    fn rows(
        &mut self,
        what: &str,
        q: Q,
        expected: usize,
        params: &[&(dyn ToSql + Sync)],
    ) -> StoreResult<()> {
        if self.execute(q, params)? == expected as u64 {
            Ok(())
        } else {
            self.poisoned = true;
            Err(StoreError::Conflict(what.to_owned()))
        }
    }

    fn insert_invocations(&mut self, rows: Vec<InvocationRow>) -> StoreResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let text = |f: fn(&InvocationRow) -> &str| rows.iter().map(f).collect::<Vec<_>>();
        let int = |f: fn(&InvocationRow) -> i64| rows.iter().map(f).collect::<Vec<_>>();
        let maybe = |f: fn(&InvocationRow) -> Option<i64>| rows.iter().map(f).collect::<Vec<_>>();
        let optional =
            |f: fn(&InvocationRow) -> Option<&str>| rows.iter().map(f).collect::<Vec<_>>();
        self.rows(
            "invocation",
            Q::INSERT_INVOCATIONS,
            rows.len(),
            &[
                &text(|r| &r.id.run),
                &text(|r| &r.id.revision),
                &text(|r| &r.id.task),
                &text(|r| r.state.as_str()),
                &int(|r| r.epoch),
                &int(|r| r.retries_used),
                &int(|r| r.not_before_ms),
                &maybe(|r| r.deadline_at_ms),
                &maybe(|r| r.attempt_timeout_ms),
                &text(|r| &r.definition),
                &text(|r| &r.inputs),
                &text(|r| &r.output_contract),
                &text(|r| &r.output_slots),
                &text(|r| loss_policy_str(r.loss_policy)),
                &text(|r| &r.queue),
                &text(|r| r.trigger_rule.as_str()),
                &optional(|r| r.retry.as_deref()),
                &optional(|r| r.failure.as_deref()),
                &rows.iter().map(|r| r.cancel_requested).collect::<Vec<_>>(),
                &text(|r| &r.writes),
                &rows.iter().map(|r| r.once).collect::<Vec<_>>(),
                &text(|r| &r.placement),
                &optional(|r| r.checkpoint.as_deref()),
                &text(|r| &r.assets),
                &text(|r| &r.gate),
            ],
        )
    }

    /// Delete exactly these registrations, or fail with nothing deleted.
    fn delete_workers(&mut self, incarnations: Vec<String>) -> StoreResult<()> {
        let expected = incarnations.len() as u64;
        if self.execute(Q::DELETE_WORKERS, &[&incarnations])? == expected {
            Ok(())
        } else {
            self.poisoned = true;
            Err(StoreError::Conflict("worker missing".into()))
        }
    }

    fn insert_edges(&mut self, rows: Vec<EdgeRow>) -> StoreResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let text = |f: fn(&EdgeRow) -> &str| rows.iter().map(f).collect::<Vec<_>>();
        let optional = |f: fn(&EdgeRow) -> Option<&str>| rows.iter().map(f).collect::<Vec<_>>();
        self.rows(
            "edge",
            Q::INSERT_EDGES,
            rows.len(),
            &[
                &text(|r| &r.run),
                &text(|r| &r.task),
                &text(|r| &r.predecessor),
                &text(|r| r.kind.as_str()),
                &optional(|r| r.slot.as_deref()),
                &optional(|r| r.parameter.as_deref()),
                &rows.iter().map(|r| r.optional).collect::<Vec<_>>(),
                &rows.iter().map(|r| r.binding).collect::<Vec<_>>(),
                &text(|r| r.seen.as_str()),
            ],
        )
    }

    /// `CountPredecessors` without edges, one statement for all of them.
    fn count_predecessors(
        &mut self,
        rows: Vec<(String, String, PredecessorCounts, PredecessorCounts)>,
    ) -> StoreResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let text = |f: fn(&(String, String, PredecessorCounts, PredecessorCounts)) -> &str| {
            rows.iter().map(f).collect::<Vec<_>>()
        };
        let int = |f: fn(&(String, String, PredecessorCounts, PredecessorCounts)) -> i64| {
            rows.iter().map(f).collect::<Vec<_>>()
        };
        self.rows(
            "predecessor counts changed",
            Q::COUNT_PREDECESSORS,
            rows.len(),
            &[
                &text(|r| &r.0),
                &text(|r| &r.1),
                &int(|r| r.2.open),
                &int(|r| r.2.succeeded),
                &int(|r| r.2.failed),
                &int(|r| r.2.skipped),
                &int(|r| r.2.ordering),
                &int(|r| r.3.open),
                &int(|r| r.3.succeeded),
                &int(|r| r.3.failed),
                &int(|r| r.3.skipped),
                &int(|r| r.3.ordering),
            ],
        )
    }

    fn apply_one(&mut self, mutation: Mutation) -> StoreResult<()> {
        match mutation {
            Mutation::SetDeployment {
                expect_incarnation,
                incarnation,
                active,
            } => self.one(
                "deployment incarnation changed",
                Q::SET_DEPLOYMENT,
                &[&expect_incarnation, &incarnation, &active],
            ),
            Mutation::InsertIncarnation { incarnation, at_ms } => self.one(
                "incarnation",
                Q::INSERT_INCARNATION,
                &[&incarnation, &at_ms],
            ),
            Mutation::InsertPlan { revision, document } => {
                if self.execute(Q::INSERT_PLAN, &[&revision, &document])? == 1 {
                    return Ok(());
                }
                let stored = self.query_opt(Q::PLAN_DOCUMENT, &[&revision])?;
                match stored.map(|row| get::<Vec<u8>>(&row, 0)).transpose()? {
                    Some(stored) if stored == document => Ok(()),
                    _ => {
                        self.poisoned = true;
                        Err(StoreError::Conflict(
                            "plan revision holds another document".into(),
                        ))
                    }
                }
            }
            Mutation::InsertRun(row) => self.one(
                "run",
                Q::INSERT_RUN,
                &[
                    &row.run,
                    &row.revision,
                    &row.parameters,
                    &row.created_at_ms,
                    &row.deadline_at_ms,
                    &row.max_running,
                    &row.tasks,
                    &row.sealed,
                    &row.cancel_requested_at_ms,
                    &row.flow,
                    &row.context,
                ],
            ),
            Mutation::SealRun { run } => self.one("run missing or sealed", Q::SEAL_RUN, &[&run]),
            Mutation::RequestRunCancel { run, at_ms } => self.one(
                "run missing or already cancelled",
                Q::REQUEST_RUN_CANCEL,
                &[&run, &at_ms],
            ),
            Mutation::InsertInvocation(row) => self.insert_invocations(vec![row]),
            Mutation::InsertEdge(row) => self.insert_edges(vec![row]),
            Mutation::CountPredecessors {
                run,
                task,
                expect,
                counts,
                seen,
            } => {
                self.count_predecessors(vec![(run.clone(), task.clone(), expect, counts)])?;
                if seen.is_empty() {
                    return Ok(());
                }
                let (predecessors, outcomes): (Vec<String>, Vec<&str>) = seen
                    .into_iter()
                    .map(|(predecessor, outcome)| (predecessor, outcome.as_str()))
                    .unzip();
                let expected = predecessors.len();
                self.rows(
                    "counted edge missing",
                    Q::SEE_EDGES,
                    expected,
                    &[&run, &task, &predecessors, &outcomes],
                )
            }
            Mutation::InsertWorker(row) => self.one(
                "worker",
                Q::INSERT_WORKER,
                &[
                    &row.incarnation,
                    &row.deployment_incarnation,
                    &row.logical_id,
                    &row.host,
                    &row.registered_at_ms,
                    &row.capability_revision,
                    &row.drain_requested_at_ms,
                    &row.last_seen_at_ms,
                    &row.named,
                    &row.exited_at_ms,
                ],
            ),
            Mutation::ExitWorker { incarnation, at_ms } => self
                .execute(Q::EXIT_WORKER, &[&incarnation, &at_ms])
                .map(drop),
            Mutation::TouchWorker { incarnation, at_ms } => self
                .execute(Q::TOUCH_WORKER, &[&incarnation, &at_ms])
                .map(drop),
            Mutation::DeleteWorker { incarnation } => self.delete_workers(vec![incarnation]),
            Mutation::UpdateMaintenanceJob { expect_epoch, row } => self.one(
                "maintenance job changed",
                Q::UPDATE_MAINTENANCE,
                &[
                    &row.kind.as_str(),
                    &row.scope,
                    &expect_epoch,
                    &row.state.as_str(),
                    &row.epoch,
                    &row.owner,
                    &row.lease_until_ms,
                    &row.due_at_ms,
                    &row.cursor,
                    &row.last_success_at_ms,
                    &row.last_items,
                    &row.total_items,
                    &row.last_error,
                    &row.changed_at_ms,
                ],
            ),
            Mutation::InsertCapability(row) => {
                if self.execute(Q::INSERT_CAPABILITY, &[&row.revision, &row.document])? == 1 {
                    return Ok(());
                }
                let stored = self.query_opt(Q::CAPABILITY, &[&row.revision])?;
                match stored.map(|stored| get::<String>(&stored, 0)).transpose()? {
                    Some(stored) if stored == row.document => Ok(()),
                    _ => {
                        self.poisoned = true;
                        Err(StoreError::Conflict(
                            "capability revision holds another document".into(),
                        ))
                    }
                }
            }
            Mutation::SetWorkerCapability {
                incarnation,
                expect_revision,
                revision,
            } => self.one(
                "worker capability changed",
                Q::SET_WORKER_CAPABILITY,
                &[&incarnation, &expect_revision, &revision],
            ),
            Mutation::InsertPolicy(row) => self.one(
                "route policy generation",
                Q::INSERT_POLICY,
                &[
                    &row.generation,
                    &row.revision,
                    &row.document,
                    &row.published_at_ms,
                ],
            ),
            Mutation::InsertTaskGroup(row) => self.one(
                "task group",
                Q::INSERT_TASK_GROUP,
                &[&row.policy, &row.name, &row.tasks, &row.children],
            ),
            Mutation::PutDomain {
                expect_generation: None,
                row,
            } => self.one(
                "domain",
                Q::INSERT_DOMAIN,
                &[&row.name, &row.generation, &row.owner, &row.changed_at_ms],
            ),
            Mutation::PutDomain {
                expect_generation: Some(expected),
                row,
            } => self.one(
                "domain generation changed",
                Q::UPDATE_DOMAIN,
                &[
                    &row.name,
                    &expected,
                    &row.generation,
                    &row.owner,
                    &row.changed_at_ms,
                ],
            ),
            Mutation::InsertDomainGeneration(row) => self.one(
                "domain generation",
                Q::INSERT_DOMAIN_GENERATION,
                &[&row.name, &row.generation, &row.owner, &row.changed_at_ms],
            ),
            Mutation::DrainWorker { incarnation, at_ms } => self.one(
                "worker missing or already draining",
                Q::DRAIN_WORKER,
                &[&incarnation, &at_ms],
            ),
            Mutation::UpdateInvocation {
                id,
                expect_state,
                expect_epoch,
                set,
            } => self.one(
                "invocation changed",
                Q::UPDATE_INVOCATION,
                &[
                    &id.run,
                    &id.task,
                    &id.revision,
                    &expect_state.as_str(),
                    &expect_epoch,
                    &set.state.as_str(),
                    &set.epoch,
                    &set.retries_used,
                    &set.not_before_ms,
                    &set.failure,
                    &set.cancel_requested,
                ],
            ),
            Mutation::InsertAttempt(row) => self.one(
                "attempt",
                Q::INSERT_ATTEMPT,
                &[
                    &row.id,
                    &row.invocation.run,
                    &row.invocation.task,
                    &row.epoch,
                    &row.worker_incarnation,
                    &row.deployment_incarnation,
                    &row.state.as_str(),
                    &row.lease_until_ms,
                    &row.started_at_ms,
                    &row.ended_at_ms,
                    &row.commit,
                    &row.status.map(outcome_status_str),
                    &row.outcome,
                    &row.failure_class,
                    &row.report,
                    &row.placement,
                ],
            ),
            Mutation::UpdateAttempt {
                attempt,
                expect_state,
                set,
            } => self.one(
                "attempt changed",
                Q::UPDATE_ATTEMPT,
                &[
                    &attempt,
                    &expect_state.as_str(),
                    &set.state.as_str(),
                    &set.lease_until_ms,
                    &set.ended_at_ms,
                    &set.commit,
                    &set.status.map(outcome_status_str),
                    &set.outcome,
                    &set.failure_class,
                    &set.report,
                ],
            ),
            Mutation::InsertAcceptance(row) => self.one(
                "acceptance",
                Q::INSERT_ACCEPTANCE,
                &[
                    &row.commit,
                    &row.invocation.run,
                    &row.invocation.task,
                    &row.epoch,
                    &row.attempt,
                    &outcome_status_str(row.status),
                    &row.outcome,
                    &row.accepted_at_ms,
                ],
            ),
            Mutation::InsertOutput(row) => self.one(
                "output",
                Q::INSERT_OUTPUT,
                &[
                    &row.commit,
                    &row.slot,
                    &row.codec_contract,
                    &row.representation.as_str(),
                    &row.store,
                    &row.bytes,
                    &row.size,
                    &row.digest,
                    &row.expired_at_ms,
                ],
            ),
            Mutation::InsertMaterialization(row) => self.one(
                "materialization",
                Q::INSERT_MATERIALIZATION,
                &[
                    &row.commit,
                    &row.asset,
                    &row.partition.as_deref().unwrap_or(""),
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.attempt,
                    &row.slot,
                    &row.size,
                    &row.digest,
                    &row.accepted_at_ms,
                    &row.coverage.as_str(),
                    &row.order_key,
                ],
            ),
            Mutation::InsertCheckResult(row) => self.one(
                "check_result",
                Q::INSERT_CHECK_RESULT,
                &[
                    &row.commit,
                    &row.check,
                    &row.asset,
                    &row.partition.as_deref().unwrap_or(""),
                    &row.run,
                    &row.task,
                    &row.severity.as_str(),
                    &row.verdict.as_str(),
                    &row.accepted_at_ms,
                ],
            ),
            Mutation::InsertObservedSchema(row) => {
                let inserted = self.execute(
                    Q::INSERT_OBSERVED_SCHEMA,
                    &[&row.digest, &row.format, &row.body],
                )?;
                if inserted == 1 {
                    return Ok(());
                }
                let stored = self.query_opt(Q::OBSERVED_SCHEMA, &[&row.digest])?;
                let stored = stored
                    .map(|stored| {
                        Ok::<_, StoreError>((
                            get::<String>(&stored, 0)?,
                            get::<String>(&stored, 1)?,
                        ))
                    })
                    .transpose()?;
                match stored {
                    Some((format, body)) if format == row.format && body == row.body => Ok(()),
                    _ => {
                        self.poisoned = true;
                        Err(StoreError::Conflict(
                            "observed schema digest holds another schema".into(),
                        ))
                    }
                }
            }
            Mutation::InsertOutputSchema(row) => self.one(
                "output_schema",
                Q::INSERT_OUTPUT_SCHEMA,
                &[
                    &row.commit,
                    &row.slot,
                    &row.run,
                    &row.task,
                    &row.schema,
                    &row.rows,
                    &row.shape,
                ],
            ),
            Mutation::InsertCheckpoint(row) => self.one(
                "checkpoint",
                Q::INSERT_CHECKPOINT,
                &[
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.commit,
                    &row.codec_contract,
                    &row.representation.as_str(),
                    &row.store,
                    &row.bytes,
                    &row.size,
                    &row.digest,
                    &row.delay_ms,
                    &row.wake_at_ms,
                    &row.committed_at_ms,
                ],
            ),
            Mutation::PutInputUnavailable(row) => self.one(
                "unavailability record",
                Q::PUT_UNAVAILABLE,
                &[
                    &row.commit,
                    &row.slot,
                    &row.state.as_str(),
                    &row.fault.as_str(),
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.reported_at_ms,
                    &row.reports,
                    &row.cleared_at_ms,
                    &row.policy_generation,
                ],
            ),
            Mutation::InsertEvent(row) => self.one(
                "event",
                Q::INSERT_EVENT,
                &[
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.kind.as_str(),
                    &row.commit,
                    &row.at_ms,
                ],
            ),
            Mutation::PutPropagation(row) => self.one(
                "propagation",
                Q::PUT_PROPAGATION,
                &[&row.run, &row.task, &row.after],
            ),
            Mutation::DeletePropagation { run, task } => self
                .execute(Q::DELETE_PROPAGATION, &[&run, &task])
                .map(|_| ()),
            Mutation::PutScopeGeneration {
                kind,
                name,
                generation,
            } => self.one(
                "scope generation",
                Q::PUT_SCOPE_GENERATION,
                &[&kind.as_str(), &name, &generation],
            ),
            Mutation::InsertReservation(row) => self.one(
                "reservation",
                Q::INSERT_RESERVATION,
                &[
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.scope.kind.as_str(),
                    &row.scope.name,
                    &row.scope.slice,
                    &row.generation,
                    &row.state.as_str(),
                ],
            ),
            Mutation::SetReservations {
                run,
                task,
                epoch,
                state,
            } => self
                .execute(Q::SET_RESERVATIONS, &[&run, &task, &epoch, &state.as_str()])
                .map(|_| ()),
            Mutation::PutOnce(row) => self.one(
                "once admission",
                Q::PUT_ONCE,
                &[
                    &row.scope.name,
                    &row.scope.slice,
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.state.as_str(),
                    &row.repeat_authorised,
                    &row.admitted_at_ms,
                ],
            ),
            Mutation::InsertHold(row) => self.one(
                "hold",
                Q::INSERT_HOLD,
                &[
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.reason.as_str(),
                    &row.commit,
                    &row.opened_at_ms,
                    &row.state.as_str(),
                ],
            ),
            Mutation::CloseHold { run, task, epoch } => {
                self.one("hold", Q::CLOSE_HOLD, &[&run, &task, &epoch])
            }
            Mutation::InsertResolution(row) => self.one(
                "resolution",
                Q::INSERT_RESOLUTION,
                &[
                    &row.run,
                    &row.task,
                    &row.epoch,
                    &row.action.as_str(),
                    &row.actor,
                    &row.explanation,
                    &row.evidence,
                    &row.commit,
                    &row.scopes,
                    &row.digest,
                    &row.at_ms,
                ],
            ),
            Mutation::InsertRunLink(row) => self.one(
                "run_link",
                Q::INSERT_RUN_LINK,
                &[&row.run, &row.parent, &row.request, &row.decision],
            ),
            Mutation::InsertExpansion(row) => self
                .one(
                    "run of an expansion",
                    Q::ADD_RUN_TASKS,
                    &[&row.run, &row.children],
                )
                .and_then(|()| {
                    self.one(
                        "expansion",
                        Q::INSERT_EXPANSION,
                        &[
                            &row.run,
                            &row.producer,
                            &row.template,
                            &row.commit,
                            &row.children,
                            &row.manifest,
                            &row.sealed_at_ms,
                        ],
                    )
                }),
            Mutation::InsertBinding(row) => self.one(
                "binding",
                Q::INSERT_BINDING,
                &[&row.run, &row.task, &row.source_run, &row.commit],
            ),
            Mutation::InsertProjectRevision(row) => self.one(
                "project revision",
                Q::INSERT_PROJECT_REVISION,
                &[
                    &row.generation,
                    &row.project,
                    &row.plan_digest,
                    &row.desired_digest,
                    &row.document,
                    &row.actor,
                    &row.source_ref,
                    &row.applied_at_ms,
                ],
            ),
            Mutation::PutFlow {
                expect_generation: None,
                row,
            } => self.one(
                "flow",
                Q::INSERT_FLOW,
                &[
                    &row.name,
                    &row.revision,
                    &row.state.as_str(),
                    &row.managed_by,
                    &row.digest,
                    &row.document,
                    &row.changed_generation,
                ],
            ),
            Mutation::PutFlow {
                expect_generation: Some(expected),
                row,
            } => self.one(
                "flow changed",
                Q::UPDATE_FLOW,
                &[
                    &row.name,
                    &expected,
                    &row.revision,
                    &row.state.as_str(),
                    &row.managed_by,
                    &row.digest,
                    &row.document,
                    &row.changed_generation,
                ],
            ),
            Mutation::PutResource {
                expect_generation: None,
                row,
            } => self.one(
                "resource",
                Q::INSERT_RESOURCE,
                &[
                    &row.kind.as_str(),
                    &row.name,
                    &row.digest,
                    &row.document,
                    &row.managed_by,
                    &row.changed_generation,
                ],
            ),
            Mutation::PutResource {
                expect_generation: Some(expected),
                row,
            } => self.one(
                "resource changed",
                Q::UPDATE_RESOURCE,
                &[
                    &row.kind.as_str(),
                    &row.name,
                    &expected,
                    &row.digest,
                    &row.document,
                    &row.managed_by,
                    &row.changed_generation,
                ],
            ),
            Mutation::InsertTombstone(row) => {
                self.retention(|session| retention::insert_tombstone(session, &row))
            }
            Mutation::SetTombstoneRemoved { run, at_ms } => {
                self.retention(|session| retention::set_removed(session, &run, at_ms))
            }
            Mutation::DeleteRunRows { run, table, limit } => {
                self.retention(|session| retention::delete_rows(session, &run, table, limit))
            }
            Mutation::PutPin(row) => self.retention(|session| retention::put_pin(session, &row)),
            Mutation::DeletePin { kind, name } => {
                self.retention(|session| retention::delete_pin(session, kind, &name))
            }
            Mutation::ExpireOutput {
                commit,
                slot,
                at_ms,
            } => self.retention(|session| values::expire_output(session, &commit, &slot, at_ms)),
            Mutation::RestoreOutput {
                commit,
                slot,
                bytes,
            } => self.retention(|session| values::restore_output(session, &commit, &slot, &bytes)),
            Mutation::PutCondemned(row) => {
                self.retention(|session| values::put_condemned(session, &row))
            }
            Mutation::DeleteCondemned { store, digest } => {
                self.retention(|session| values::delete_condemned(session, &store, &digest))
            }
            Mutation::DeletePlan { revision } => {
                self.retention(|session| values::delete_plan(session, &revision))
            }
            Mutation::InsertAutomation(row) => {
                self.retention(|session| automation::insert_automation(session, &row))
            }
            Mutation::UpdateAutomation {
                expect_revision,
                expect_evaluation,
                row,
            } => self.retention(|session| {
                automation::update_automation(session, expect_revision, expect_evaluation, &row)
            }),
            Mutation::DeleteAutomation { name } => {
                self.retention(|session| automation::delete_automation(session, &name))
            }
            Mutation::InsertRequest(row) => {
                self.retention(|session| automation::insert_request(session, &row))
            }
            Mutation::UpdateRequest {
                automation,
                key,
                expect_state,
                set,
            } => self.retention(|session| {
                automation::update_request(session, &automation, &key, expect_state, &set)
            }),
            Mutation::DeleteRequest { automation, key } => {
                self.retention(|session| automation::delete_request(session, &automation, &key))
            }
            Mutation::InsertEvaluation(row) => {
                self.retention(|session| automation::insert_evaluation(session, &row))
            }
            Mutation::DeleteEvaluation {
                automation,
                evaluation,
            } => self.retention(|session| {
                automation::delete_evaluation(session, &automation, evaluation)
            }),
            Mutation::InsertMember(row) => {
                self.retention(|session| automation::insert_member(session, &row))
            }
            Mutation::DeleteMembers { automation, limit } => {
                self.retention(|session| automation::delete_members(session, &automation, limit))
            }
            Mutation::Partitions(mutation) => {
                self.retention(|session| flow_store_api::partitions::apply(session, &mutation))
            }
            Mutation::Orders(mutation) => {
                self.retention(|session| flow_store_api::orders::apply(session, &mutation))
            }
            Mutation::Limits(mutation) => {
                self.retention(|session| flow_store_api::limits::apply(session, &mutation))
            }
            Mutation::Capture(mutation) => {
                self.retention(|session| flow_store_api::sources::apply(session, &mutation))
            }

            Mutation::Consumers(mutation) => {
                self.retention(|session| flow_store_api::consumers::apply(session, &mutation))
            }
        }
    }

    /// Run the shared retention statements (`flow_store_api::retention`) in
    /// this transaction; a failure poisons it, as every statement's does.
    fn retention<T>(
        &mut self,
        body: impl FnOnce(&mut dyn flow_store_api::read::Session) -> StoreResult<T>,
    ) -> StoreResult<T> {
        let tx = self.tx.as_mut().expect("open transaction");
        let mut session = read::PostgresSession {
            tx,
            schema: self.schema,
            exchanges: Some(&mut *self.exchanges),
        };
        let result = body(&mut session);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
}
