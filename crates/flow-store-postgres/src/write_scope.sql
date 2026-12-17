CREATE TABLE flow_native_v1.write_anchor (
    kind text COLLATE "C" NOT NULL CHECK (kind IN ('asset', 'resource')),
    name text COLLATE "C" NOT NULL CHECK (name ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    PRIMARY KEY (kind, name)
);

CREATE TABLE flow_native_v1.declared_write (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    kind text COLLATE "C" NOT NULL CHECK (kind IN ('asset', 'resource')),
    name text COLLATE "C" NOT NULL CHECK (name ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    slice text COLLATE "C" NOT NULL CHECK (slice ~ '^[a-zA-Z0-9_.:-]{0,128}$' AND (kind = 'asset' OR slice = '')),
    PRIMARY KEY (run, revision, task, kind, name, slice),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation
);
CREATE INDEX declared_overlap ON flow_native_v1.declared_write (kind, name, slice);

CREATE TABLE flow_native_v1.write_reservation (
    generation bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (generation > 0),
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    epoch bigint NOT NULL CHECK (epoch = 1),
    released boolean NOT NULL DEFAULT false,
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task, epoch) REFERENCES flow_native_v1.attempt (run, revision, task, epoch)
);
CREATE INDEX write_reservation_unreleased ON flow_native_v1.write_reservation (generation)
    WHERE NOT released;

CREATE TABLE flow_native_v1.once_recovery (
    hold_generation bigint PRIMARY KEY REFERENCES flow_native_v1.write_reservation (generation),
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text COLLATE "C" NOT NULL CHECK (actor ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    reason text COLLATE "C" NOT NULL CHECK (reason ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    action text NOT NULL CHECK (action IN ('non_start', 'accept_possible_overlap_and_duplicate_effects')),
    hold_reason text NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled', 'failed')),
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    binding text COLLATE "C" NOT NULL CHECK (binding ~ '^sha256:[a-f0-9]{64}$'),
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation (run, revision, task)
);

CREATE TABLE flow_native_v1.once_recovery_use (
    hold_generation bigint PRIMARY KEY REFERENCES flow_native_v1.once_recovery,
    replacement_attempt text COLLATE "C" NOT NULL UNIQUE REFERENCES flow_native_v1.attempt,
    replacement_generation bigint NOT NULL UNIQUE REFERENCES flow_native_v1.write_reservation
);

CREATE TABLE flow_native_v1.dispatch_gate_seal (
    attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.attempt,
    hold_generation bigint NOT NULL UNIQUE REFERENCES flow_native_v1.write_reservation,
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text COLLATE "C" NOT NULL CHECK (actor ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    reason text COLLATE "C" NOT NULL CHECK (reason ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    original_hold_reason text NOT NULL CHECK (original_hold_reason IN ('prior_dispatch_unresolved', 'cancelled_after_admission'))
);

CREATE TABLE flow_native_v1.non_start_eligibility (
    attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.dispatch_gate_seal,
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text NOT NULL,
    reason text NOT NULL,
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation
);

-- Consumes the exact decision once; neither an assessment nor dispatch authority.
CREATE TABLE flow_native_v1.non_start_use (
    original_attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.non_start_eligibility,
    replacement_attempt text COLLATE "C" NOT NULL UNIQUE REFERENCES flow_native_v1.attempt,
    replacement_generation bigint NOT NULL UNIQUE REFERENCES flow_native_v1.write_reservation,
    CHECK (original_attempt <> replacement_attempt)
);

-- Audit only: no admission, transfer, or dispatch grant.
CREATE TABLE flow_native_v1.deliberate_repeat (
    attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.attempt,
    hold_generation bigint NOT NULL UNIQUE REFERENCES flow_native_v1.write_reservation,
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text NOT NULL,
    reason text NOT NULL,
    hold_reason text NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled', 'failed')),
    failure_commit text CHECK ((hold_reason = 'failed') = (failure_commit IS NOT NULL)),
    risk text NOT NULL CHECK (risk = 'possible_overlap_and_duplicate_effects'),
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    binding_digest text NOT NULL CHECK (length(binding_digest) = 71),
    UNIQUE (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation
);

-- Consumes one exact audit by transferring native exclusion, not key ownership.
CREATE TABLE flow_native_v1.deliberate_repeat_use (
    attempt text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.deliberate_repeat,
    replacement_attempt text COLLATE "C" NOT NULL UNIQUE REFERENCES flow_native_v1.attempt,
    replacement_generation bigint NOT NULL UNIQUE REFERENCES flow_native_v1.write_reservation,
    CHECK (attempt <> replacement_attempt)
);

-- Ordered operator audit; neither action changes native write exclusion.
CREATE TABLE flow_native_v1.held_resolution (
    hold_generation bigint NOT NULL REFERENCES flow_native_v1.write_reservation,
    action text NOT NULL CHECK (action IN ('keep_held', 'abandon')),
    audit_generation bigint NOT NULL UNIQUE CHECK (audit_generation > hold_generation),
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text NOT NULL,
    reason text NOT NULL,
    hold_reason text NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled', 'failed')),
    failure_commit text CHECK ((hold_reason = 'failed') = (failure_commit IS NOT NULL)),
    digest text NOT NULL CHECK (length(digest) = 71),
    PRIMARY KEY (hold_generation, action)
);

-- An append-only native decision, not a destination fence or repeat permit.
-- The reservation retains invocation/epoch and the immutable scope declaration;
-- the fingerprint binds the exact assessment envelope to that retained history.
CREATE TABLE flow_native_v1.write_exclusion_release (
    hold_generation bigint PRIMARY KEY REFERENCES flow_native_v1.write_reservation,
    release_generation bigint NOT NULL UNIQUE CHECK (release_generation > hold_generation),
    attempt text COLLATE "C" NOT NULL REFERENCES flow_native_v1.attempt,
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text COLLATE "C" NOT NULL CHECK (actor ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    reason text COLLATE "C" NOT NULL CHECK (reason ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    -- An assessed release binds the adapter's assessment digest. NULL is an
    -- exclusion-only release whose retained admission keys or once guards
    -- already cover the original possible dispatch; neither kind permits repeat.
    evidence text COLLATE "C",
    fingerprint text COLLATE "C" NOT NULL CHECK (fingerprint ~ '^sha256:[a-f0-9]{64}$'),
    CONSTRAINT write_exclusion_release_kind_v2
        CHECK (evidence IS NULL OR evidence ~ '^sha256:[a-f0-9]{64}$')
);
