CREATE TABLE deployment (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    namespace TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    preview_rerun_digest TEXT CHECK (length(CAST(preview_rerun_digest AS BLOB)) = 71)
) STRICT;

CREATE TABLE deployment_history (
    sequence INTEGER PRIMARY KEY CHECK (sequence > 0),
    incarnation TEXT NOT NULL UNIQUE,
    generation_floor INTEGER NOT NULL CHECK (generation_floor >= 0)
) STRICT;

CREATE TABLE worker (
    incarnation TEXT PRIMARY KEY,
    deployment TEXT NOT NULL,
    logical_id TEXT NOT NULL,
    -- Launcher-measured runtime bound once at registration; NULL when unobserved.
    runtime TEXT CHECK (runtime IS NULL OR length(CAST(runtime AS BLOB)) BETWEEN 2 AND 1024),
    -- Host identity bound once at registration: configured node name or
    -- hostname, and the slot of the process group. NULL when unrecorded.
    host TEXT CHECK (host IS NULL OR (length(CAST(host AS BLOB)) BETWEEN 1 AND 253
        AND host NOT GLOB '*[^A-Za-z0-9_.:-]*')),
    slot INTEGER,
    slots INTEGER,
    -- Database clock of the registration transaction.
    registered_at_ms INTEGER CHECK (registered_at_ms IS NULL OR registered_at_ms > 0),
    CHECK ((slot IS NULL) = (slots IS NULL)
        AND (slots IS NULL OR (slots BETWEEN 1 AND 4096 AND slot >= 0 AND slot < slots)))
) STRICT;

-- Immutable accepted snapshots. No rows means explicitly unconfigured.
CREATE TABLE placement_policy (
    revision INTEGER PRIMARY KEY CHECK (revision > 0),
    snapshot BLOB NOT NULL CHECK (length(snapshot) BETWEEN 1 AND 262144)
) STRICT;

-- Installed configured preview, distinct from generic prebound placement.
CREATE TABLE preview_placement (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    first_policy INTEGER NOT NULL REFERENCES placement_policy (revision) CHECK (first_policy = 1),
    graph_revision TEXT NOT NULL CHECK (length(graph_revision) = 71),
    task_count INTEGER NOT NULL CHECK (task_count BETWEEN 1 AND 64)
) STRICT;

CREATE TABLE invocation (
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    definition TEXT NOT NULL,
    inputs TEXT NOT NULL,
    output_contract TEXT NOT NULL,
    placement BLOB CHECK (length(placement) BETWEEN 1 AND 8192),
    retry_safe INTEGER NOT NULL CHECK (retry_safe IN (0, 1)),
    predecessors TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(predecessors) AND json_type(predecessors) = 'array' AND json_array_length(predecessors) <= 64 AND length(predecessors) <= 8385),
    epoch INTEGER NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    scope_count INTEGER NOT NULL DEFAULT 0 CHECK (scope_count BETWEEN 0 AND 256 AND (scope_count = 0 OR retry_safe = 0)),
    required_outputs TEXT CHECK (required_outputs IS NULL OR (scope_count > 0 AND length(required_outputs) BETWEEN 1 AND 24576)),
    -- Retain human-readable keys absent from hashed output coordinates: an
    -- all-required array, the standalone subset's declaration and request, or
    -- a completed-empty standalone key (JSON string), or an exact mixed pair.
    -- A subset object can hold up to six 128-byte keys (828 bytes of JSON).
    preview_materialization_assets TEXT CHECK (preview_materialization_assets IS NULL OR (
        run = 'local-materialization-v1' AND required_outputs IS NOT NULL
        AND length(CAST(preview_materialization_assets AS BLOB)) BETWEEN 1 AND 828
        AND CASE json_type(preview_materialization_assets)
            WHEN 'text' THEN scope_count = 1 AND predecessors = '[]'
                AND length(CAST(preview_materialization_assets AS BLOB)) <= 130
            WHEN 'array' THEN scope_count BETWEEN 2 AND 4
                AND length(CAST(preview_materialization_assets AS BLOB)) <= 525
                AND json_array_length(preview_materialization_assets) = scope_count
            WHEN 'object' THEN predecessors = '[]'
                AND json_type(preview_materialization_assets, '$.declared_assets') IS 'array'
                AND CASE WHEN json_type(preview_materialization_assets, '$.empty_asset') IS 'text'
                    THEN scope_count = 2
                        AND json_array_length(preview_materialization_assets, '$.declared_assets') = 2
                        AND json_type(preview_materialization_assets, '$.requested_assets') IS NULL
                    ELSE json_type(preview_materialization_assets, '$.empty_asset') IS NULL
                        AND scope_count BETWEEN 1 AND 2
                        AND json_array_length(preview_materialization_assets, '$.declared_assets') BETWEEN 2 AND 4
                        AND json_array_length(preview_materialization_assets, '$.declared_assets') > scope_count
                        AND json_type(preview_materialization_assets, '$.requested_assets') IS 'array'
                        AND json_array_length(preview_materialization_assets, '$.requested_assets') = scope_count
                END
            ELSE 0
        END
    )),
    capture_contract TEXT CHECK (capture_contract IS NULL OR (required_outputs IS NOT NULL AND length(capture_contract) = 71)),
    protected_binding TEXT CHECK (protected_binding IS NULL OR (scope_count > 0 AND length(protected_binding) BETWEEN 1 AND 19209)),
    consumption_contract TEXT CHECK (consumption_contract IS NULL OR (length(consumption_contract) = 71 AND required_outputs IS NULL AND retry_safe = 0 AND scope_count > 0)),
    protected_consumption TEXT CHECK ((protected_consumption IS NOT NULL) = (consumption_contract IS NOT NULL AND protected_binding IS NOT NULL)
        AND (protected_consumption IS NULL OR (length(protected_consumption) BETWEEN 1 AND 24576 AND json_valid(protected_consumption)))),
    gated_dispatch INTEGER NOT NULL DEFAULT 0 CHECK (gated_dispatch IN (0, 1) AND (gated_dispatch = 0 OR protected_consumption IS NOT NULL OR once_only = 1 OR combined_plan IS NOT NULL)),
    gated_recipe TEXT CHECK (gated_recipe IS NULL OR
        (gated_dispatch = 1 AND protected_consumption IS NOT NULL AND length(CAST(gated_recipe AS BLOB)) BETWEEN 1 AND 65536 AND json_valid(gated_recipe))),
    once_only INTEGER NOT NULL DEFAULT 0 CHECK (once_only IN (0, 1) AND (once_only = 0 OR
        (scope_count > 0 AND retry_safe = 0 AND protected_binding IS NULL AND consumption_contract IS NULL
         AND required_outputs IS NULL))),
    combined_plan TEXT CHECK (combined_plan IS NULL OR (
        length(CAST(combined_plan AS BLOB)) BETWEEN 1 AND 262144 AND json_valid(combined_plan)
        AND protected_binding IS NOT NULL AND consumption_contract IS NULL AND required_outputs IS NULL
        AND gated_dispatch = 1 AND once_only = 0 AND epoch <= 1
    )),
    retry_max INTEGER,
    retry_exponential INTEGER,
    deadline_at_ms INTEGER CHECK (deadline_at_ms IS NULL OR (
        deadline_at_ms > 0 AND run = 'local-preview-v1' AND definition = revision
        AND placement IS NULL AND retry_safe = 0 AND scope_count = 0
        AND gated_dispatch = 0 AND once_only = 0
    )),
    retry_delay_ms INTEGER CHECK ((retry_delay_ms IS NULL AND retry_max IS NULL AND retry_exponential IS NULL) OR (
        retry_delay_ms IS NOT NULL AND retry_max IS NOT NULL AND retry_exponential IS NOT NULL
        AND retry_delay_ms BETWEEN 1 AND 60000 AND retry_max BETWEEN 1 AND 3
        AND retry_exponential IN (0, 1) AND retry_safe = 0 AND epoch <= retry_max + 1
        AND ((retry_max = 1 AND retry_exponential = 0) OR placement IS NULL)
        AND scope_count = 0 AND gated_dispatch = 0
    )),
    state TEXT NOT NULL DEFAULT 'ready' CHECK (state IN ('ready', 'claimed', 'held', 'accepted', 'cancelled', 'cancel_held')),
    origin_required INTEGER NOT NULL DEFAULT 0 CHECK (origin_required IN (0, 1)),
    executable_origin BLOB CHECK (origin_required = (executable_origin IS NOT NULL) AND
        (origin_required = 0 OR (length(executable_origin) BETWEEN 1 AND 8192
        AND run = 'local-preview-v1' AND definition = revision AND epoch <= 1))),
    named_only INTEGER NOT NULL DEFAULT 0 CHECK (named_only IN (0, 1)),
    named_returns BLOB CHECK (named_only = (named_returns IS NOT NULL) AND (named_only = 0 OR (
        length(named_returns) BETWEEN 1 AND 32768 AND retry_safe = 0
        AND placement IS NULL AND predecessors = '[]' AND scope_count = 0
        AND required_outputs IS NULL AND capture_contract IS NULL AND consumption_contract IS NULL
        AND combined_plan IS NULL AND retry_delay_ms IS NULL AND deadline_at_ms IS NULL
        AND run <> 'local-materialization-v1' AND (run <> 'local-preview-v1' OR definition = revision)
    ))),
    PRIMARY KEY (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE INDEX invocation_ready ON invocation (run, revision, task) WHERE state = 'ready' AND protected_binding IS NULL AND once_only = 0;
CREATE INDEX invocation_gated_ready ON invocation (run, revision, task) WHERE state = 'ready' AND gated_recipe IS NOT NULL;
CREATE INDEX invocation_gated_once_ready ON invocation (run, revision, task) WHERE state = 'ready' AND once_only = 1 AND gated_dispatch = 1;
CREATE INDEX invocation_extended_retry ON invocation (run, revision, task) WHERE retry_max > 1 OR retry_exponential = 1;
CREATE INDEX invocation_deadline ON invocation (run, revision, task) WHERE deadline_at_ms IS NOT NULL;
-- Separately configured budgets of one ordinary plan (flow_model bounds),
-- recorded once after its submission for source-free inspection.
CREATE TABLE preview_budgets (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision TEXT NOT NULL,
    task_ms INTEGER NOT NULL CHECK (task_ms BETWEEN 1000 AND 86400000),
    exchange_ms INTEGER NOT NULL CHECK (exchange_ms BETWEEN 1000 AND 60000),
    staging_ms INTEGER NOT NULL CHECK (staging_ms BETWEEN 10 AND exchange_ms * 6)
) STRICT;

CREATE TRIGGER preview_budgets_no_update BEFORE UPDATE ON preview_budgets
BEGIN
    SELECT RAISE(ABORT, 'ordinary plan budgets are immutable');
END;

CREATE TRIGGER preview_budgets_no_delete BEFORE DELETE ON preview_budgets
BEGIN
    SELECT RAISE(ABORT, 'ordinary plan budgets are immutable');
END;

-- Route flags read per submitted task and per ready candidate stay index
-- probes, so whole-plan submission and each ready page are linear in size.
CREATE INDEX invocation_named ON invocation (run, revision) WHERE named_only OR named_returns IS NOT NULL;
CREATE INDEX invocation_retry_safe ON invocation (run) WHERE retry_safe = 1;

-- The full ordinary object descriptor map is installed after all invocations,
-- within the same transaction. It closes the graph to incremental submission.
CREATE TABLE preview_object_plan (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision TEXT NOT NULL CHECK (length(revision) = 71),
    digest TEXT NOT NULL CHECK (length(digest) = 71),
    plan BLOB NOT NULL CHECK (length(plan) BETWEEN 1 AND 65536)
) STRICT;

CREATE TRIGGER preview_object_plan_no_update BEFORE UPDATE ON preview_object_plan
BEGIN
    SELECT RAISE(ABORT, 'ordinary object plan is immutable');
END;

CREATE TRIGGER preview_object_plan_no_replace BEFORE INSERT ON preview_object_plan
WHEN EXISTS (SELECT 1 FROM preview_object_plan)
BEGIN
    SELECT RAISE(ABORT, 'ordinary object plan is immutable');
END;

CREATE TRIGGER preview_object_plan_no_delete BEFORE DELETE ON preview_object_plan
BEGIN
    SELECT RAISE(ABORT, 'ordinary object plan is immutable');
END;

CREATE TRIGGER preview_object_plan_closed BEFORE INSERT ON invocation
WHEN EXISTS (SELECT 1 FROM preview_object_plan)
BEGIN
    SELECT RAISE(ABORT, 'ordinary object graph is closed');
END;

-- Cutoffs are installed only after inserting every invocation in the fresh plan.
CREATE TRIGGER preview_deadline_closed BEFORE INSERT ON invocation
WHEN EXISTS (SELECT 1 FROM invocation WHERE deadline_at_ms IS NOT NULL)
BEGIN
    SELECT RAISE(ABORT, 'ordinary deadline graph is closed');
END;

-- An immutable scalar terminal rule: all_done (0), success (1), failure (2).
-- Rules are installed after all invocations, in the fresh graph transaction.
CREATE TABLE preview_all_done (
    run TEXT NOT NULL CHECK (run = 'local-preview-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    rule INTEGER NOT NULL DEFAULT 0 CHECK (rule IN (0, 1, 2)),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE TRIGGER preview_all_done_closed BEFORE INSERT ON invocation
WHEN EXISTS (SELECT 1 FROM preview_all_done)
BEGIN
    SELECT RAISE(ABORT, 'ordinary control graph is closed');
END;

CREATE TRIGGER preview_all_done_no_update BEFORE UPDATE ON preview_all_done
BEGIN
    SELECT RAISE(ABORT, 'ordinary control pins are immutable');
END;

CREATE TRIGGER preview_all_done_no_delete BEFORE DELETE ON preview_all_done
BEGIN
    SELECT RAISE(ABORT, 'ordinary control pins are immutable');
END;

-- The dedicated DAG is installed last in the graph submission transaction.
-- Its canonical plan independently pins the ordinary invocations and edges.
CREATE TABLE preview_materialization_dag (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run TEXT NOT NULL CHECK (run = 'local-materialization-v1'),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    plan TEXT NOT NULL CHECK (json_valid(plan) AND length(CAST(plan AS BLOB)) BETWEEN 1 AND 4096),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT;

CREATE TRIGGER preview_materialization_dag_closed BEFORE INSERT ON invocation
WHEN EXISTS (SELECT 1 FROM preview_materialization_dag)
BEGIN
    SELECT RAISE(ABORT, 'materialization DAG is closed');
END;

-- Optional immutable parent/retained-input history for a fresh local preview
-- rerun. The bounded canonical payload, its digest on deployment, and the
-- selected graph commit together. The digest survives incarnation changes.
CREATE TABLE preview_rerun_link (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    plan BLOB NOT NULL CHECK (length(plan) BETWEEN 1 AND 1048576)
) STRICT;

CREATE TRIGGER preview_linked_object_graph_closed BEFORE INSERT ON invocation
WHEN EXISTS (SELECT 1 FROM preview_rerun_link
             WHERE json_type(CAST(plan AS TEXT), '$.objects') = 'object')
BEGIN
    SELECT RAISE(ABORT, 'ordinary linked object graph is closed');
END;

CREATE TRIGGER preview_linked_object_no_update BEFORE UPDATE ON preview_rerun_link
WHEN json_type(CAST(OLD.plan AS TEXT), '$.objects') = 'object'
BEGIN
    SELECT RAISE(ABORT, 'ordinary linked object plan is immutable');
END;

CREATE TRIGGER preview_linked_object_no_delete BEFORE DELETE ON preview_rerun_link
WHEN json_type(CAST(OLD.plan AS TEXT), '$.objects') = 'object'
BEGIN
    SELECT RAISE(ABORT, 'ordinary linked object plan is immutable');
END;

CREATE TRIGGER preview_linked_object_no_replace BEFORE INSERT ON preview_rerun_link
WHEN EXISTS (SELECT 1 FROM preview_rerun_link
             WHERE json_type(CAST(plan AS TEXT), '$.objects') = 'object')
BEGIN
    SELECT RAISE(ABORT, 'ordinary linked object plan is immutable');
END;

-- Launch diagnostics for the ordinary fresh-plan route, not execution pins.
CREATE TABLE preview_environment (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    graph_revision TEXT NOT NULL CHECK (length(graph_revision) = 71),
    task_count INTEGER NOT NULL CHECK (task_count BETWEEN 1 AND 100000),
    report TEXT NOT NULL CHECK (length(CAST(report AS BLOB)) BETWEEN 1 AND 1024 AND json_valid(report))
) STRICT;

CREATE TABLE attempt (
    id TEXT NOT NULL UNIQUE,
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    deployment TEXT NOT NULL,
    worker TEXT NOT NULL REFERENCES worker (incarnation),
    deadline INTEGER NOT NULL,
    placement_revision INTEGER REFERENCES placement_policy (revision),
    dispatch_gate TEXT CHECK (dispatch_gate IN ('reserved', 'authorized', 'sealed_without_authorization')),
    state TEXT NOT NULL CHECK (state IN ('dispatch', 'expired', 'held', 'accepted', 'retry_failed')),
    -- Claim-time provenance for the origin-bound named consumer only.
    named_input BLOB CHECK (named_input IS NULL OR (
        run = 'local-preview-v1' AND epoch = 1 AND placement_revision IS NULL
        AND dispatch_gate IS NULL AND length(named_input) BETWEEN 1 AND 8192)),
    PRIMARY KEY (run, revision, task, epoch),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE INDEX attempt_expired ON attempt (deadline, run, revision, task) WHERE state = 'dispatch';

-- One immutable worker-state pin. The epoch-1 attempt retains the original
-- writer identity even after expiry, completion and restore activation.
CREATE TABLE worker_checkpoint (
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch = 1),
    artifact BLOB NOT NULL CHECK (length(artifact) BETWEEN 1 AND 2048),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task, epoch) REFERENCES attempt (run, revision, task, epoch)
) STRICT, WITHOUT ROWID;

-- The row itself is both retained classified-failure evidence and the retry
-- schedule. Its attempt FK retains the original authority and worker.
CREATE TABLE preview_retry_failure (
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch BETWEEN 1 AND 3),
    failed_at_ms INTEGER NOT NULL CHECK (failed_at_ms > 0),
    eligible_at_ms INTEGER NOT NULL CHECK (eligible_at_ms > failed_at_ms),
    PRIMARY KEY (run, revision, task, epoch),
    FOREIGN KEY (run, revision, task, epoch) REFERENCES attempt (run, revision, task, epoch)
) STRICT, WITHOUT ROWID;

CREATE TABLE once_completion_provenance (
    attempt TEXT PRIMARY KEY REFERENCES attempt (id),
    commit_id TEXT NOT NULL CHECK (length(commit_id) BETWEEN 1 AND 128),
    outcome TEXT NOT NULL CHECK (length(outcome) = 71),
    binding_digest TEXT NOT NULL CHECK (length(binding_digest) = 71)
) STRICT, WITHOUT ROWID;

CREATE TABLE combined_output_provenance (
    attempt TEXT PRIMARY KEY REFERENCES attempt (id),
    contract_digest TEXT NOT NULL CHECK (length(contract_digest) = 71),
    bundle BLOB NOT NULL CHECK (length(bundle) BETWEEN 1 AND 65536),
    binding_digest TEXT NOT NULL CHECK (length(binding_digest) = 71)
) STRICT, WITHOUT ROWID;

CREATE TABLE protected_key (
    kind TEXT NOT NULL CHECK (kind IN ('operation', 'application')),
    key TEXT NOT NULL CHECK (length(key) BETWEEN 1 AND 128),
    attempt TEXT NOT NULL REFERENCES attempt (id),
    PRIMARY KEY (kind, key)
) STRICT, WITHOUT ROWID;
CREATE INDEX protected_key_attempt ON protected_key (attempt);

-- One coordination namespace per database. Empty slice denotes a whole asset.
CREATE TABLE once_guard (
    asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 128),
    slice TEXT NOT NULL CHECK (length(slice) <= 128),
    attempt TEXT NOT NULL REFERENCES attempt (id),
    PRIMARY KEY (asset, slice)
) STRICT, WITHOUT ROWID;
CREATE INDEX once_guard_attempt ON once_guard (attempt);

CREATE TABLE declared_write (
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('asset', 'resource')),
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 128),
    slice TEXT NOT NULL CHECK (length(slice) <= 128 AND (kind = 'asset' OR slice = '')),
    PRIMARY KEY (run, revision, task, kind, name, slice),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE INDEX declared_overlap ON declared_write (kind, name, slice);

-- Shared native generation space for reservations and resolutions.
CREATE TABLE write_generation (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    highwater INTEGER NOT NULL CHECK (highwater >= 0)
) STRICT;
INSERT INTO write_generation VALUES (1, 0);

CREATE TABLE write_reservation (
    generation INTEGER PRIMARY KEY CHECK (generation > 0),
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch = 1),
    released INTEGER NOT NULL DEFAULT 0 CHECK (released IN (0, 1)),
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task, epoch) REFERENCES attempt (run, revision, task, epoch)
) STRICT;

CREATE INDEX write_reservation_unreleased ON write_reservation (generation) WHERE released = 0;

CREATE TABLE once_recovery (
    hold_generation INTEGER PRIMARY KEY REFERENCES write_reservation (generation),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
    reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 128),
    action TEXT NOT NULL CHECK (action IN ('non_start', 'accept_possible_overlap_and_duplicate_effects')),
    hold_reason TEXT NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled', 'failed')),
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    binding TEXT NOT NULL CHECK (length(binding) = 71),
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE TABLE once_recovery_use (
    hold_generation INTEGER PRIMARY KEY REFERENCES once_recovery (hold_generation),
    replacement_attempt TEXT NOT NULL UNIQUE REFERENCES attempt (id),
    replacement_generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation)
) STRICT, WITHOUT ROWID;

CREATE TABLE dispatch_gate_seal (
    attempt TEXT PRIMARY KEY REFERENCES attempt (id),
    hold_generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128 AND actor NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 128 AND reason NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    original_hold_reason TEXT NOT NULL CHECK (original_hold_reason IN ('prior_dispatch_unresolved', 'cancelled_after_admission'))
) STRICT, WITHOUT ROWID;

CREATE TABLE non_start_eligibility (
    attempt TEXT PRIMARY KEY REFERENCES dispatch_gate_seal (attempt),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

-- A use transfers exclusion to a fresh reservation, not repeat-key ownership.
-- The original attempt and generation remain reachable through the decision and seal.
CREATE TABLE non_start_use (
    attempt TEXT PRIMARY KEY REFERENCES non_start_eligibility (attempt),
    replacement_attempt TEXT NOT NULL UNIQUE REFERENCES attempt (id) CHECK (replacement_attempt <> attempt),
    replacement_generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation)
) STRICT, WITHOUT ROWID;

-- Audit only: no use, transfer, grant, or new generation is allocated here.
CREATE TABLE deliberate_repeat (
    attempt TEXT PRIMARY KEY REFERENCES attempt (id),
    hold_generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    hold_reason TEXT NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled', 'failed')),
    failure_commit TEXT CHECK ((hold_reason = 'failed') = (failure_commit IS NOT NULL)),
    risk TEXT NOT NULL CHECK (risk = 'possible_overlap_and_duplicate_effects'),
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    binding_digest TEXT NOT NULL CHECK (length(binding_digest) = 71),
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES invocation (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE TABLE deliberate_repeat_use (
    attempt TEXT PRIMARY KEY REFERENCES deliberate_repeat (attempt),
    replacement_attempt TEXT NOT NULL UNIQUE REFERENCES attempt (id) CHECK (replacement_attempt <> attempt),
    replacement_generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation)
) STRICT, WITHOUT ROWID;

-- The reservation references the exact attempt and its immutable declaration.
-- The binding digest ties the receipt to the audit fields and exact hold,
-- including the declaration and preserved historical hold reason.
CREATE TABLE held_resolution (
    hold_generation INTEGER NOT NULL REFERENCES write_reservation (generation),
    action TEXT NOT NULL CHECK (action IN ('keep_held', 'abandon')),
    audit_generation INTEGER NOT NULL UNIQUE CHECK (audit_generation > hold_generation),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    hold_reason TEXT NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled', 'failed')),
    failure_commit TEXT CHECK ((hold_reason = 'failed') = (failure_commit IS NOT NULL)),
    digest TEXT NOT NULL CHECK (length(digest) = 71),
    PRIMARY KEY (hold_generation, action)
) STRICT, WITHOUT ROWID;

CREATE TABLE hold_release (
    hold_generation INTEGER PRIMARY KEY REFERENCES write_reservation (generation),
    release_generation INTEGER NOT NULL UNIQUE CHECK (release_generation > hold_generation),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
    reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 128),
    -- NULL is an exclusion-only operator release, not a stop assessment.
    evidence TEXT CHECK (length(evidence) = 71),
    binding_digest TEXT NOT NULL CHECK (length(binding_digest) = 71)
) STRICT;

CREATE TABLE accepted (
    commit_id TEXT PRIMARY KEY,
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    succeeded INTEGER NOT NULL CHECK (succeeded IN (0, 1)),
    digest TEXT NOT NULL,
    bundle BLOB CHECK (bundle IS NULL OR (succeeded = 1 AND length(bundle) BETWEEN 1 AND
        CASE WHEN named_bundle = 1 THEN 131072 ELSE 65536 END)),
    bundled INTEGER NOT NULL CHECK (bundled = (bundle IS NOT NULL)),
    named_bundle INTEGER NOT NULL DEFAULT 0 CHECK (named_bundle IN (0,1) AND (named_bundle = 0 OR (bundled = 1 AND captured = 0 AND consumption IS NULL))),
    captured INTEGER NOT NULL DEFAULT 0 CHECK (captured = 0 OR (captured = 1 AND succeeded = 1)),
    consumption TEXT CHECK (consumption IS NULL OR (succeeded = 1 AND captured = 0 AND length(consumption) BETWEEN 1 AND 196608)),
    reconciled INTEGER NOT NULL DEFAULT 0 CHECK (reconciled = 0 OR (reconciled = 1 AND consumption IS NOT NULL)),
    -- Private consumer admission evidence, not part of the ordinary result wire.
    named_input BLOB CHECK (named_input IS NULL OR (length(named_input) BETWEEN 1 AND 8192
        AND run = 'local-preview-v1' AND named_bundle = 0 AND captured = 0
        AND consumption IS NULL AND reconciled = 0)),
    cutoff_accepted_at_ms INTEGER CHECK (cutoff_accepted_at_ms IS NULL OR cutoff_accepted_at_ms > 0),
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task, epoch) REFERENCES attempt (run, revision, task, epoch)
) STRICT;

CREATE TRIGGER acceptance_named_bundle BEFORE INSERT ON accepted
WHEN NEW.succeeded = 1 AND NEW.named_bundle != EXISTS (
    SELECT 1 FROM invocation i WHERE (i.run,i.revision,i.task) = (NEW.run,NEW.revision,NEW.task)
        AND i.named_only = 1
)
BEGIN
    SELECT RAISE(ABORT, 'native success evidence route mismatch');
END;

-- Historical attempt and writes are reached through the reservation. The
-- operator authority is independent of the attempt's deployment.
CREATE TABLE consumption_reconciliation (
    hold_generation INTEGER PRIMARY KEY REFERENCES write_reservation (generation),
    resolution_generation INTEGER NOT NULL UNIQUE CHECK (resolution_generation > hold_generation),
    commit_id TEXT NOT NULL UNIQUE REFERENCES accepted (commit_id),
    authority TEXT NOT NULL REFERENCES deployment_history (incarnation),
    actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
    reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 128),
    prior_state TEXT NOT NULL CHECK (prior_state IN ('held', 'cancel_held')),
    audit_digest TEXT NOT NULL CHECK (length(audit_digest) = 71),
    finality_digest TEXT CHECK (finality_digest IS NULL OR length(finality_digest) = 71)
) STRICT;

CREATE TABLE consumed_input (
    scope TEXT NOT NULL CHECK (length(scope) = 71),
    materialization TEXT NOT NULL CHECK (length(materialization) = 87),
    commit_id TEXT NOT NULL REFERENCES accepted (commit_id),
    PRIMARY KEY (scope, materialization)
) STRICT, WITHOUT ROWID;

CREATE INDEX consumed_input_commit ON consumed_input (commit_id);

-- One explicitly activated source per exact consumer/target/generation scope.
CREATE TABLE ordered_capture_scope (
    scope TEXT PRIMARY KEY CHECK (length(scope) = 71),
    source TEXT NOT NULL CHECK (length(source) BETWEEN 1 AND 128),
    policy TEXT NOT NULL CHECK (length(policy) = 71),
    initial_revision INTEGER NOT NULL CHECK (initial_revision > 0),
    initial_commit TEXT NOT NULL REFERENCES source_capture (commit_id)
) STRICT, WITHOUT ROWID;

CREATE TABLE history_batch (
    id TEXT PRIMARY KEY NOT NULL,
    incarnation TEXT NOT NULL REFERENCES deployment_history (incarnation),
    manifest_hash TEXT,
    manifest_size INTEGER,
    CHECK ((manifest_hash IS NULL) = (manifest_size IS NULL)),
    CHECK (manifest_size BETWEEN 1 AND 65536)
) STRICT, WITHOUT ROWID;

CREATE UNIQUE INDEX history_open ON history_batch ((1)) WHERE manifest_hash IS NULL;

-- Delivery and history acknowledgements are independent sinks.
CREATE TABLE outcome_outbox (
    commit_id TEXT PRIMARY KEY REFERENCES accepted (commit_id),
    pending INTEGER NOT NULL DEFAULT 1 CHECK (pending IN (0, 1)),
    history_batch TEXT REFERENCES history_batch (id)
) STRICT, WITHOUT ROWID;

CREATE INDEX outcome_pending ON outcome_outbox (commit_id) WHERE pending = 1;
CREATE INDEX history_pending ON outcome_outbox (commit_id) WHERE history_batch IS NULL;
CREATE INDEX history_members ON outcome_outbox (history_batch, commit_id) WHERE history_batch IS NOT NULL;

CREATE TRIGGER accepted_outbox AFTER INSERT ON accepted BEGIN
    INSERT INTO outcome_outbox (commit_id) VALUES (new.commit_id);
END;

CREATE TABLE source_capture (
    source TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    commit_id TEXT NOT NULL UNIQUE REFERENCES accepted (commit_id),
    cursor TEXT NOT NULL,
    window TEXT NOT NULL,
    schema TEXT NOT NULL,
    batch_digest TEXT CHECK (batch_digest IS NULL OR length(batch_digest) = 71),
    PRIMARY KEY (source, revision)
) STRICT, WITHOUT ROWID;

CREATE INDEX source_nonempty_history ON source_capture (source, revision) WHERE batch_digest IS NOT NULL;

CREATE TABLE retention_gap (
    scope TEXT NOT NULL CHECK (length(scope) = 71),
    materialization TEXT NOT NULL CHECK (length(materialization) = 87),
    capture_commit TEXT NOT NULL REFERENCES source_capture (commit_id),
    actor TEXT NOT NULL CHECK (length(actor) BETWEEN 1 AND 128),
    decision TEXT NOT NULL CHECK (length(decision) = 71),
    recorded_ms INTEGER NOT NULL CHECK (recorded_ms >= 0),
    PRIMARY KEY (scope, materialization)
) STRICT, WITHOUT ROWID;

-- Each immutable evaluation stores the cursor it installed. The unique
-- revision index also serves the latest-cursor point read; zero is implicit.
CREATE TABLE trigger_evaluation (
    trigger_key TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    cursor BLOB NOT NULL CHECK (length(cursor) <= 4096),
    PRIMARY KEY (trigger_key, evaluation_id),
    UNIQUE (trigger_key, revision)
) STRICT, WITHOUT ROWID;

-- Intent keys and payload are immutable. Only pending may change after insert.
-- The rowid is an ordering token, not a delivery watermark or logical identity.
CREATE TABLE trigger_request_intent (
    position INTEGER PRIMARY KEY AUTOINCREMENT CHECK (position > 0),
    trigger_key TEXT NOT NULL,
    request_key TEXT NOT NULL,
    payload BLOB NOT NULL CHECK (length(payload) BETWEEN 1 AND 4096),
    pending INTEGER NOT NULL DEFAULT 1 CHECK (pending IN (0, 1)),
    UNIQUE (trigger_key, request_key)
) STRICT;

CREATE INDEX trigger_request_pending ON trigger_request_intent (position) WHERE pending = 1;

-- Logical identity only: no accepted plan, invocation, or execution state.
-- The referenced immutable intent supplies the exact payload without a copy.
CREATE TABLE trigger_logical_run (
    run_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL,
    request_key TEXT NOT NULL,
    UNIQUE (trigger_key, request_key),
    FOREIGN KEY (trigger_key, request_key) REFERENCES trigger_request_intent (trigger_key, request_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE trigger_evaluation_request (
    trigger_key TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal BETWEEN 0 AND 63),
    request_key TEXT NOT NULL,
    PRIMARY KEY (trigger_key, evaluation_id, ordinal),
    UNIQUE (trigger_key, evaluation_id, request_key),
    FOREIGN KEY (trigger_key, evaluation_id) REFERENCES trigger_evaluation (trigger_key, evaluation_id),
    FOREIGN KEY (trigger_key, request_key) REFERENCES trigger_request_intent (trigger_key, request_key)
) STRICT, WITHOUT ROWID;
CREATE TABLE catalog_task_cut (
    digest TEXT PRIMARY KEY,
    task TEXT NOT NULL,
    definition TEXT NOT NULL,
    inputs TEXT NOT NULL,
    output_contract TEXT NOT NULL
) STRICT, WITHOUT ROWID;

-- One immutable registration and one admission slot per deployment/trigger.
-- Admission, not wake acceptance, advances the slot.
CREATE TABLE daily_schedule_registration (
    trigger_key TEXT PRIMARY KEY,
    schedule_pin BLOB NOT NULL CHECK (length(schedule_pin) = 32),
    target_digest TEXT NOT NULL REFERENCES catalog_task_cut (digest),
    latest_request TEXT,
    FOREIGN KEY (trigger_key, latest_request) REFERENCES trigger_logical_run (trigger_key, request_key)
) STRICT, WITHOUT ROWID;

CREATE TABLE daily_schedule_admission (
    trigger_key TEXT NOT NULL REFERENCES daily_schedule_registration,
    ordinal INTEGER NOT NULL CHECK (ordinal > 0),
    request_key TEXT NOT NULL,
    evaluation_id TEXT NOT NULL,
    evidence BLOB NOT NULL CHECK (length(evidence) = 32),
    PRIMARY KEY (trigger_key, ordinal),
    UNIQUE (trigger_key, request_key),
    FOREIGN KEY (trigger_key, request_key) REFERENCES trigger_logical_run (trigger_key, request_key),
    FOREIGN KEY (trigger_key, evaluation_id, request_key) REFERENCES trigger_evaluation_request (trigger_key, evaluation_id, request_key)
) STRICT, WITHOUT ROWID;

-- Lifecycle instants for the read model. Every value except the worker
-- report is written by these triggers inside the transaction of the
-- transition it records, from the database clock in integer milliseconds.
CREATE TABLE invocation_lifecycle (
    run TEXT NOT NULL,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    submitted_at_ms INTEGER NOT NULL CHECK (submitted_at_ms > 0),
    PRIMARY KEY (run, revision, task)
) STRICT, WITHOUT ROWID;

CREATE TABLE attempt_lifecycle (
    attempt TEXT PRIMARY KEY,
    -- Latest recorded condition for this claim: submission, the end of the
    -- previous attempt or its retry eligibility, and the end of each
    -- predecessor's accepted attempt; never later than the claim.
    ready_at_ms INTEGER NOT NULL CHECK (ready_at_ms > 0),
    claimed_at_ms INTEGER NOT NULL CHECK (claimed_at_ms >= ready_at_ms),
    renewals INTEGER NOT NULL DEFAULT 0 CHECK (renewals >= 0),
    last_renewed_at_ms INTEGER,
    -- First transition out of live dispatch and the attempt state it entered.
    ended_at_ms INTEGER,
    ended_as TEXT CHECK (ended_as IS NULL OR ended_as IN ('expired', 'held', 'accepted', 'retry_failed', 'deferred')),
    -- Worker-reported facts (worker clock), applied once after the end.
    reported INTEGER NOT NULL DEFAULT 0 CHECK (reported IN (0, 1)),
    worker_started_at_ms INTEGER CHECK (worker_started_at_ms IS NULL OR worker_started_at_ms > 0),
    worker_finished_at_ms INTEGER CHECK (worker_finished_at_ms IS NULL OR worker_finished_at_ms >= worker_started_at_ms),
    cpu_ms INTEGER CHECK (cpu_ms IS NULL OR cpu_ms >= 0),
    peak_rss_bytes INTEGER CHECK (peak_rss_bytes IS NULL OR peak_rss_bytes >= 0),
    failure_message TEXT CHECK (failure_message IS NULL OR length(CAST(failure_message AS BLOB)) BETWEEN 1 AND 1024),
    CHECK ((last_renewed_at_ms IS NULL) = (renewals = 0)),
    CHECK ((ended_at_ms IS NULL) = (ended_as IS NULL)),
    CHECK (reported = 0 OR ended_at_ms IS NOT NULL),
    CHECK (reported = 1 OR (worker_started_at_ms IS NULL AND worker_finished_at_ms IS NULL
        AND cpu_ms IS NULL AND peak_rss_bytes IS NULL AND failure_message IS NULL))
) STRICT, WITHOUT ROWID;

CREATE TRIGGER invocation_lifecycle_submitted AFTER INSERT ON invocation
BEGIN
    INSERT INTO invocation_lifecycle (run, revision, task, submitted_at_ms)
    VALUES (NEW.run, NEW.revision, NEW.task, CAST(round(unixepoch('subsec') * 1000) AS INTEGER));
END;

CREATE TRIGGER attempt_lifecycle_claimed AFTER INSERT ON attempt
BEGIN
    INSERT INTO attempt_lifecycle (attempt, ready_at_ms, claimed_at_ms)
    SELECT NEW.id, min(clock.at, max(
        coalesce((SELECT l.submitted_at_ms FROM invocation_lifecycle l
            WHERE (l.run, l.revision, l.task) = (NEW.run, NEW.revision, NEW.task)), 1),
        coalesce((SELECT l.ended_at_ms FROM attempt p JOIN attempt_lifecycle l ON l.attempt = p.id
            WHERE (p.run, p.revision, p.task, p.epoch) = (NEW.run, NEW.revision, NEW.task, NEW.epoch - 1)), 1),
        coalesce((SELECT f.eligible_at_ms FROM preview_retry_failure f
            WHERE (f.run, f.revision, f.task, f.epoch) = (NEW.run, NEW.revision, NEW.task, NEW.epoch - 1)), 1),
        coalesce((SELECT max(l.ended_at_ms) FROM invocation i, json_each(i.predecessors) p
            JOIN accepted a ON (a.run, a.revision, a.task) = (i.run, i.revision, p.value)
            JOIN attempt t ON (t.run, t.revision, t.task, t.epoch) = (a.run, a.revision, a.task, a.epoch)
            JOIN attempt_lifecycle l ON l.attempt = t.id
            WHERE (i.run, i.revision, i.task) = (NEW.run, NEW.revision, NEW.task)), 1))), clock.at
    FROM (SELECT CAST(round(unixepoch('subsec') * 1000) AS INTEGER) AS at) clock;
END;

CREATE TRIGGER attempt_lifecycle_renewed AFTER UPDATE OF deadline ON attempt
WHEN OLD.state = 'dispatch' AND NEW.state = 'dispatch' AND NEW.deadline > OLD.deadline
BEGIN
    UPDATE attempt_lifecycle SET renewals = renewals + 1,
        last_renewed_at_ms = CAST(round(unixepoch('subsec') * 1000) AS INTEGER)
    WHERE attempt = NEW.id;
END;

CREATE TRIGGER attempt_lifecycle_ended AFTER UPDATE OF state ON attempt
WHEN OLD.state = 'dispatch' AND NEW.state <> 'dispatch'
BEGIN
    UPDATE attempt_lifecycle SET ended_at_ms = CAST(round(unixepoch('subsec') * 1000) AS INTEGER),
        ended_as = NEW.state
    WHERE attempt = NEW.id AND ended_at_ms IS NULL;
END;
