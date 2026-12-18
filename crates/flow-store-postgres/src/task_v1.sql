-- One coordination namespace per dedicated database.
CREATE SCHEMA flow_native_v1;

-- Keep even incarnations that did not register a worker or dispatch a task.
CREATE TABLE flow_native_v1.deployment_incarnation (
    id text COLLATE "C" PRIMARY KEY
);

CREATE TABLE flow_native_v1.deployment (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    namespace text COLLATE "C" NOT NULL,
    incarnation text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    active boolean NOT NULL,
    -- Physical database identity captured whenever authority is installed:
    -- cluster system identifier, database OID and this table's OID. A logical
    -- restore (new database, other cluster or pg_restore --clean) copies the
    -- old value and therefore comes up inactive until deliberately activated.
    physical_binding text COLLATE "C" NOT NULL CHECK (physical_binding ~ '^[0-9]+:[0-9]+:[0-9]+$')
);

CREATE TABLE flow_native_v1.worker (
    incarnation text COLLATE "C" PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid()::text,
    -- Historical identity, not a reference to the mutable current incarnation.
    deployment text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    logical_id text COLLATE "C" NOT NULL,
    -- Launcher-measured runtime bound once at registration; NULL when unobserved.
    runtime text COLLATE "C",
    CONSTRAINT worker_runtime_v1 CHECK (runtime IS NULL OR octet_length(runtime) BETWEEN 2 AND 1024),
    -- Host identity bound once at registration: configured node name or
    -- hostname, and the slot of the process group. NULL when unrecorded.
    host text COLLATE "C",
    slot integer,
    slots integer,
    -- Database clock of the registration transaction.
    registered_at_ms bigint,
    CONSTRAINT worker_host_v1 CHECK (
        (host IS NULL OR host ~ '^[A-Za-z0-9_.:-]{1,253}$')
        AND (slot IS NULL) = (slots IS NULL)
        AND (slots IS NULL OR (slots BETWEEN 1 AND 4096 AND slot >= 0 AND slot < slots))
        AND (registered_at_ms IS NULL OR registered_at_ms > 0)
    )
);

CREATE TABLE flow_native_v1.placement_policy (
    revision bigint PRIMARY KEY CHECK (revision > 0),
    snapshot bytea NOT NULL CHECK (octet_length(snapshot) BETWEEN 1 AND 262144)
);

-- The row exists even in unconfigured mode so first activation and claims
-- serialize on the same lock as subsequent policy changes.
CREATE TABLE flow_native_v1.placement_head (
    singleton boolean PRIMARY KEY CHECK (singleton),
    revision bigint REFERENCES flow_native_v1.placement_policy (revision),
    installed_preview boolean NOT NULL DEFAULT false CHECK (NOT installed_preview OR revision IS NOT NULL),
    owned_domains boolean NOT NULL DEFAULT false CHECK (NOT owned_domains OR installed_preview)
);
INSERT INTO flow_native_v1.placement_head (singleton) VALUES (true);

CREATE TABLE flow_native_v1.scheduling_domain (
    domain text COLLATE "C" PRIMARY KEY CHECK (domain ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    initial_slot text COLLATE "C" NOT NULL,
    plan_digest text NOT NULL CHECK (plan_digest ~ '^sha256:[a-f0-9]{64}$'),
    eligible_slots text[] NOT NULL CHECK (cardinality(eligible_slots) > 0),
    owner text COLLATE "C" REFERENCES flow_native_v1.worker (incarnation),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    draining boolean NOT NULL CHECK (draining OR owner IS NOT NULL),
    CHECK (initial_slot = ANY(eligible_slots))
);

CREATE TABLE flow_native_v1.scheduling_domain_generation (
    domain text COLLATE "C" NOT NULL REFERENCES flow_native_v1.scheduling_domain,
    generation bigint NOT NULL CHECK (generation > 0),
    placement_revision bigint NOT NULL REFERENCES flow_native_v1.placement_policy,
    owner text COLLATE "C" REFERENCES flow_native_v1.worker (incarnation),
    draining boolean NOT NULL CHECK (draining OR owner IS NOT NULL),
    registered boolean NOT NULL CHECK (NOT registered OR (placement_revision > 1 AND owner IS NOT NULL)),
    PRIMARY KEY (domain, generation)
);
CREATE INDEX scheduling_domain_generation_revision ON flow_native_v1.scheduling_domain_generation (placement_revision);
CREATE UNIQUE INDEX scheduling_domain_roster_change ON flow_native_v1.scheduling_domain_generation (placement_revision) WHERE registered;
CREATE UNIQUE INDEX scheduling_domain_new_owner ON flow_native_v1.scheduling_domain_generation (owner) WHERE registered;

CREATE TABLE flow_native_v1.invocation (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    definition text NOT NULL,
    inputs text NOT NULL,
    output_contract text NOT NULL,
    placement bytea CHECK (octet_length(placement) BETWEEN 1 AND 8192),
    predecessors text[] NOT NULL DEFAULT ARRAY[]::text[] CHECK (cardinality(predecessors) <= 64),
    retry_safe boolean NOT NULL,
    ordinary_retry_delay_ms integer,
    -- The bounded classified-retry budget and backoff pinned with the delay.
    ordinary_retry_max smallint NOT NULL DEFAULT 1,
    ordinary_retry_exponential boolean NOT NULL DEFAULT false,
    deadline_at_ms bigint,
    scope_count integer NOT NULL DEFAULT 0 CHECK (scope_count BETWEEN 0 AND 256 AND (scope_count = 0 OR NOT retry_safe)),
    protected_binding text CHECK (protected_binding IS NULL OR (scope_count > 0 AND octet_length(protected_binding) BETWEEN 1 AND 19209)),
    required_outputs text CHECK (required_outputs IS NULL OR (scope_count > 0 AND octet_length(required_outputs) BETWEEN 1 AND 24576)),
    capture_contract text CHECK (capture_contract IS NULL OR (required_outputs IS NOT NULL AND capture_contract COLLATE "C" ~ '^sha256:[a-f0-9]{64}$')),
    consumption_contract text CHECK (consumption_contract IS NULL OR (required_outputs IS NULL AND NOT retry_safe AND scope_count > 0 AND consumption_contract COLLATE "C" ~ '^sha256:[a-f0-9]{64}$')),
    protected_consumption text CHECK (octet_length(protected_consumption) BETWEEN 1 AND 24576),
    gated_dispatch boolean NOT NULL DEFAULT false,
    once_only boolean NOT NULL DEFAULT false CHECK (NOT once_only OR
        (scope_count > 0 AND NOT retry_safe AND protected_binding IS NULL AND consumption_contract IS NULL AND required_outputs IS NULL)),
    state text NOT NULL DEFAULT 'ready',
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    named_only boolean NOT NULL DEFAULT false,
    named_returns bytea,
    CONSTRAINT invocation_named_returns_v4 CHECK (named_only = (named_returns IS NOT NULL) AND (NOT named_only OR (
        octet_length(named_returns) BETWEEN 1 AND 32768 AND NOT retry_safe
        AND (placement IS NULL OR run = 'local-preview-v1')
        AND cardinality(predecessors) = 0 AND scope_count = 0
        AND required_outputs IS NULL AND capture_contract IS NULL AND consumption_contract IS NULL
        AND ordinary_retry_delay_ms IS NULL
        AND (run <> 'local-preview-v1' OR (
            definition = revision AND epoch <= 1 AND deadline_at_ms IS NULL AND NOT checkpoint_v1
            AND protected_binding IS NULL AND protected_consumption IS NULL
            AND NOT gated_dispatch AND NOT once_only
        ))
    ))),
    PRIMARY KEY (run, revision, task),
    CONSTRAINT invocation_no_preview_materialization CHECK (run <> 'local-materialization-v1'),
    CONSTRAINT invocation_absolute_cutoff_v2 CHECK (deadline_at_ms IS NULL OR (
        deadline_at_ms > 0 AND run = 'local-preview-v1' AND definition = revision
        AND (epoch <= 1 OR checkpoint_v1) AND placement IS NULL AND ordinary_retry_delay_ms IS NULL
        AND NOT retry_safe AND scope_count = 0
        AND protected_binding IS NULL AND required_outputs IS NULL AND capture_contract IS NULL
        AND consumption_contract IS NULL AND protected_consumption IS NULL
        AND NOT gated_dispatch AND NOT once_only
    )),
    CONSTRAINT invocation_dispatch_route_v2 CHECK (NOT gated_dispatch OR protected_consumption IS NOT NULL OR once_only),
    CONSTRAINT invocation_protected_consumption CHECK (
        (protected_consumption IS NOT NULL) = (protected_binding IS NOT NULL AND consumption_contract IS NOT NULL)
    ),
    CONSTRAINT invocation_ordinary_retry CHECK (
        (state <> 'retry_waiting' OR (ordinary_retry_delay_ms IS NOT NULL AND epoch BETWEEN 1 AND ordinary_retry_max))
        AND (ordinary_retry_delay_ms IS NOT NULL OR (ordinary_retry_max = 1 AND NOT ordinary_retry_exponential))
        AND (ordinary_retry_delay_ms IS NULL OR (
            ordinary_retry_delay_ms BETWEEN 1 AND 60000 AND ordinary_retry_max BETWEEN 1 AND 3
            AND epoch <= ordinary_retry_max + 1
            -- An extended budget or backoff is only pinned on the unconfigured route.
            AND ((ordinary_retry_max = 1 AND NOT ordinary_retry_exponential) OR placement IS NULL)
            AND run = 'local-preview-v1' AND definition = revision
            AND NOT retry_safe AND scope_count = 0
            AND protected_binding IS NULL AND required_outputs IS NULL AND capture_contract IS NULL
            AND consumption_contract IS NULL AND protected_consumption IS NULL
            AND NOT gated_dispatch AND NOT once_only
        ))
    ),
    checkpoint_v1 boolean NOT NULL DEFAULT false,
    -- A retry-safe checkpoint root re-enters its committed checkpoint after a
    -- lost continuation: epochs 2 and 3 can expire to ready, up to epoch 4.
    -- Only a placed root (the managed-object consumer) has object inputs.
    CONSTRAINT invocation_checkpoint_placement_v4 CHECK (
        (state <> 'deferral_waiting' OR (checkpoint_v1 AND epoch = 1))
        AND (NOT checkpoint_v1 OR (
            run = 'local-preview-v1' AND definition = revision
            AND (cardinality(predecessors) = 0 OR placement IS NOT NULL)
            AND epoch <= CASE WHEN retry_safe THEN 4 ELSE 2 END
            AND (epoch = 0 OR state <> 'ready' OR (retry_safe AND epoch BETWEEN 2 AND 3))
            AND (NOT retry_safe OR deadline_at_ms IS NULL)
            AND ordinary_retry_delay_ms IS NULL
            AND scope_count = 0 AND NOT named_only AND named_returns IS NULL
            AND protected_binding IS NULL AND required_outputs IS NULL AND capture_contract IS NULL
            AND consumption_contract IS NULL AND protected_consumption IS NULL
            AND NOT gated_dispatch AND NOT once_only
        ))
    ),
    CONSTRAINT invocation_state_v4 CHECK (state IN ('ready', 'retry_waiting', 'deferral_waiting', 'active', 'held', 'complete', 'cancelled', 'cancel_held'))
);

CREATE TABLE flow_native_v1.scheduling_domain_member (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    domain text COLLATE "C" NOT NULL REFERENCES flow_native_v1.scheduling_domain,
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation
);
CREATE INDEX scheduling_domain_members ON flow_native_v1.scheduling_domain_member (domain);

CREATE UNIQUE INDEX invocation_checkpoint_root ON flow_native_v1.invocation (checkpoint_v1) WHERE checkpoint_v1;
CREATE INDEX invocation_ready ON flow_native_v1.invocation (run, revision, task)
    WHERE state IN ('ready', 'retry_waiting') AND protected_binding IS NULL AND NOT once_only;
CREATE INDEX invocation_gated_once_ready ON flow_native_v1.invocation (run, revision, task)
    WHERE state = 'ready' AND once_only AND gated_dispatch;

-- Installed as one set after the invocation rows in the fresh preview transaction.
-- The empty table on other graphs is not an unclaimed write capability.
CREATE TABLE flow_native_v1.preview_all_done (
    run text COLLATE "C" NOT NULL CHECK (run = 'local-preview-v1'),
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    rule integer NOT NULL DEFAULT 0,
    CONSTRAINT preview_terminal_rule_v1 CHECK (rule IN (0, 1, 2)),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation
);

-- Version the authenticated trigger identity so a reader that only knows
-- all_done cannot attach and misinterpret a success- or failure-only rule.
CREATE FUNCTION flow_native_v1.protect_preview_terminal_rule() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    IF TG_OP <> 'INSERT'
       OR pg_catalog.inet_client_addr() IS NOT NULL
       OR pg_catalog.to_regclass('flow_native_v1.local_preview_v1') IS NULL
       OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class
                      WHERE oid = TG_RELID AND pg_catalog.pg_get_userbyid(relowner) = current_user)
       OR EXISTS (SELECT 1 FROM flow_native_v1.preview_all_done)
    THEN
        RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'ordinary control pins are immutable';
    END IF;
    -- The bootstrap inserts the original incarnation in the same transaction.
    -- Recovery rekeys existing history and cannot open another installation window.
    IF NOT EXISTS (
        SELECT 1 FROM flow_native_v1.local_preview_v1 p
        JOIN flow_native_v1.deployment d USING (singleton, incarnation)
        JOIN flow_native_v1.deployment_incarnation o ON o.id = d.incarnation
        WHERE p.singleton AND NOT p.linked AND d.active
          AND o.xmin = pg_catalog.pg_current_xact_id()::xid
          AND NOT EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id <> o.id)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'ordinary control pins require fresh local preview installation';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER protect_preview_terminal_rule BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
ON flow_native_v1.preview_all_done FOR EACH STATEMENT
EXECUTE FUNCTION flow_native_v1.protect_preview_terminal_rule();
ALTER TABLE flow_native_v1.preview_all_done ENABLE ALWAYS TRIGGER protect_preview_terminal_rule;

-- Expiry and passive inspection have no source plan to re-derive the policy.
-- Check the final row so even a change by a BEFORE trigger cannot repin it.
CREATE FUNCTION flow_native_v1.protect_invocation_loss_policy() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'invocation loss policy is immutable';
END;
$$;
CREATE TRIGGER protect_invocation_loss_policy AFTER UPDATE ON flow_native_v1.invocation
FOR EACH ROW WHEN (OLD.retry_safe IS DISTINCT FROM NEW.retry_safe)
EXECUTE FUNCTION flow_native_v1.protect_invocation_loss_policy();
ALTER TABLE flow_native_v1.invocation ENABLE ALWAYS TRIGGER protect_invocation_loss_policy;

CREATE FUNCTION flow_native_v1.protect_named_placement() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.named_only AND NEW.placement IS NOT NULL AND (
            pg_catalog.inet_client_addr() IS NOT NULL
            OR pg_catalog.to_regclass('flow_native_v1.local_preview_v1') IS NULL
            OR NOT EXISTS (SELECT 1 FROM flow_native_v1.placement_head
                           WHERE singleton AND installed_preview AND revision = 1)
            OR EXISTS (SELECT 1 FROM flow_native_v1.invocation)
        ) THEN
            RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'placed named root requires fresh local placement';
        END IF;
    ELSIF OLD.placement IS DISTINCT FROM NEW.placement AND (
        OLD.named_only OR EXISTS (
            SELECT 1 FROM flow_native_v1.invocation
            WHERE run = OLD.run AND revision = OLD.revision AND named_only
        )
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'named placement is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_named_placement BEFORE INSERT OR UPDATE ON flow_native_v1.invocation
FOR EACH ROW EXECUTE FUNCTION flow_native_v1.protect_named_placement();
ALTER TABLE flow_native_v1.invocation ENABLE ALWAYS TRIGGER protect_named_placement;

-- A committed attempt row is also the durable dispatch intent. Ending it
-- preserves the dispatch identity and does not assert that external work stopped.
CREATE TABLE flow_native_v1.attempt (
    id text COLLATE "C" PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid()::text,
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    worker text COLLATE "C" NOT NULL REFERENCES flow_native_v1.worker (incarnation),
    deadline_ms bigint NOT NULL,
    placement_revision bigint REFERENCES flow_native_v1.placement_policy (revision),
    dispatch_gate text CHECK (dispatch_gate IN ('reserved', 'authorized', 'sealed_without_authorization')),
    state text NOT NULL DEFAULT 'active',
    CONSTRAINT attempt_state_v3 CHECK (
        state IN ('active', 'expired', 'held', 'complete', 'retry_scheduled')
        OR (state = 'deferred' AND epoch = 1 AND dispatch_gate IS NULL)
    ),
    retry_recorded_ms bigint,
    retry_eligible_ms bigint,
    preview_completion bytea CONSTRAINT attempt_preview_completion_v2 CHECK (
        preview_completion IS NULL OR (
            octet_length(preview_completion) BETWEEN 1 AND 98304
            AND (run IN ('local-preview-v1', 'local-materialization-v1')
                 OR run ~ '^approved:[a-z0-9][a-z0-9_-]{0,62}$')
            AND state IN ('active', 'complete', 'held')
        )
    ),
    CONSTRAINT attempt_ordinary_retry CHECK (
        CASE WHEN state = 'retry_scheduled' THEN
            retry_recorded_ms IS NOT NULL AND retry_eligible_ms IS NOT NULL
            AND retry_recorded_ms > 0 AND retry_recorded_ms < deadline_ms
            AND retry_eligible_ms > retry_recorded_ms
            AND dispatch_gate IS NULL
        ELSE retry_recorded_ms IS NULL AND retry_eligible_ms IS NULL END
    ),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation,
    UNIQUE (run, revision, task, epoch),
    UNIQUE (run, revision, task, id)
);

CREATE FUNCTION flow_native_v1.keep_preview_completion() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'prepared ordinary completion is immutable';
END;
$$;
CREATE TRIGGER keep_preview_completion AFTER UPDATE ON flow_native_v1.attempt
FOR EACH ROW WHEN (OLD.preview_completion IS NOT NULL AND OLD.preview_completion IS DISTINCT FROM NEW.preview_completion)
EXECUTE FUNCTION flow_native_v1.keep_preview_completion();
ALTER TABLE flow_native_v1.attempt ENABLE ALWAYS TRIGGER keep_preview_completion;

CREATE TABLE flow_native_v1.scheduling_domain_admission (
    attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.attempt (id),
    domain text COLLATE "C" NOT NULL,
    generation bigint NOT NULL,
    grant_digest text NOT NULL CHECK (grant_digest ~ '^sha256:[a-f0-9]{64}$'),
    FOREIGN KEY (domain, generation) REFERENCES flow_native_v1.scheduling_domain_generation
);

CREATE TABLE flow_native_v1.acceptance (
    commit_id text COLLATE "C" PRIMARY KEY,
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    attempt text COLLATE "C" NOT NULL,
    succeeded boolean NOT NULL,
    cutoff_accepted_at_ms bigint CHECK (cutoff_accepted_at_ms > 0),
    outcome text NOT NULL,
    captured boolean NOT NULL DEFAULT false CHECK (NOT captured OR succeeded),
    bundle bytea CONSTRAINT acceptance_bundle_v5 CHECK (bundle IS NULL OR (succeeded AND octet_length(bundle) BETWEEN 1 AND 131072)),
    bundled boolean NOT NULL DEFAULT false CHECK (bundled = (bundle IS NOT NULL)),
    named_bundle boolean NOT NULL DEFAULT false CHECK (NOT named_bundle OR (bundled AND NOT captured AND consumption IS NULL)),
    consumption text CHECK (consumption IS NULL OR (succeeded AND NOT captured AND NOT bundled AND octet_length(consumption) BETWEEN 1 AND 196608)),
    FOREIGN KEY (run, revision, task, attempt)
        REFERENCES flow_native_v1.attempt (run, revision, task, id),
    UNIQUE (run, revision, task)
);

-- Writers that do not supply named evidence must not complete a named-only
-- invocation, including an older client attached to this schema.
CREATE FUNCTION flow_native_v1.require_named_bundle() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF NEW.named_bundle IS DISTINCT FROM EXISTS (
        SELECT 1 FROM flow_native_v1.invocation i
        WHERE (i.run,i.revision,i.task) = (NEW.run,NEW.revision,NEW.task) AND i.named_only
    ) THEN
        RAISE check_violation USING MESSAGE = 'native success evidence route mismatch';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER acceptance_named_bundle BEFORE INSERT ON flow_native_v1.acceptance
    FOR EACH ROW WHEN (NEW.succeeded) EXECUTE FUNCTION flow_native_v1.require_named_bundle();

CREATE INDEX attempt_expiry ON flow_native_v1.attempt (deadline_ms, run, revision, task)
    WHERE state = 'active';

-- The schema has one coordination namespace. Empty slice denotes a whole asset.
CREATE TABLE flow_native_v1.once_guard (
    asset text COLLATE "C" NOT NULL CHECK (asset ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    slice text COLLATE "C" NOT NULL CHECK (slice ~ '^[a-zA-Z0-9_.:-]{0,128}$'),
    attempt text COLLATE "C" NOT NULL REFERENCES flow_native_v1.attempt (id),
    PRIMARY KEY (asset, slice)
);
CREATE INDEX once_guard_attempt ON flow_native_v1.once_guard (attempt);

CREATE TABLE flow_native_v1.consumed_input (
    scope text COLLATE "C" NOT NULL CHECK (scope ~ '^sha256:[a-f0-9]{64}$'),
    materialization text COLLATE "C" NOT NULL CHECK (materialization ~ '^materialization:sha256:[a-f0-9]{64}$'),
    commit_id text COLLATE "C" NOT NULL REFERENCES flow_native_v1.acceptance (commit_id),
    PRIMARY KEY (scope, materialization)
);
CREATE INDEX consumed_input_commit ON flow_native_v1.consumed_input (commit_id);

-- Operator approval of one exact ordinary plan per (namespace, run, revision).
-- Rows are immutable; a revocation is a separate immutable row. Claims of an
-- approved run read the current, unrevoked approval under the claim locks.
CREATE TABLE flow_native_v1.plan_approval (
    namespace text COLLATE "C" NOT NULL CHECK (namespace ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    run text COLLATE "C" NOT NULL CHECK (run ~ '^approved:[a-z0-9][a-z0-9_-]{0,62}$'),
    revision text COLLATE "C" NOT NULL CHECK (revision ~ '^sha256:[a-f0-9]{64}$'),
    plan_pins text COLLATE "C" NOT NULL CHECK (plan_pins ~ '^sha256:[a-f0-9]{64}$'),
    task_count integer NOT NULL CHECK (task_count BETWEEN 1 AND 64),
    approved_in text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    approved_at_ms bigint NOT NULL CHECK (approved_at_ms > 0),
    CONSTRAINT plan_approval_v1 PRIMARY KEY (namespace, run, revision)
);

CREATE TABLE flow_native_v1.plan_revocation (
    namespace text COLLATE "C" NOT NULL,
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    revoked_in text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    revoked_at_ms bigint NOT NULL CHECK (revoked_at_ms > 0),
    CONSTRAINT plan_revocation_v1 PRIMARY KEY (namespace, run, revision),
    FOREIGN KEY (namespace, run, revision) REFERENCES flow_native_v1.plan_approval
);

CREATE FUNCTION flow_native_v1.protect_plan_approval() RETURNS trigger
LANGUAGE plpgsql SET search_path TO pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE = 'RF001', MESSAGE = 'plan approval records are immutable';
END;
$$;
CREATE TRIGGER protect_plan_approval BEFORE UPDATE OR DELETE OR TRUNCATE
ON flow_native_v1.plan_approval FOR EACH STATEMENT
EXECUTE FUNCTION flow_native_v1.protect_plan_approval();
ALTER TABLE flow_native_v1.plan_approval ENABLE ALWAYS TRIGGER protect_plan_approval;
CREATE TRIGGER protect_plan_revocation BEFORE UPDATE OR DELETE OR TRUNCATE
ON flow_native_v1.plan_revocation FOR EACH STATEMENT
EXECUTE FUNCTION flow_native_v1.protect_plan_approval();
ALTER TABLE flow_native_v1.plan_revocation ENABLE ALWAYS TRIGGER protect_plan_revocation;
