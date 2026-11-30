ALTER TABLE flow_native_v1.acceptance ADD COLUMN reconciled boolean NOT NULL DEFAULT false
    CHECK (NOT reconciled OR consumption IS NOT NULL);

-- Append-only operator decision. The reservation and acceptance reference the
-- historical attempt and immutable declaration; the digest binds their contents.
CREATE TABLE flow_native_v1.consumption_reconciliation (
    commit_id text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.acceptance,
    hold_generation bigint NOT NULL UNIQUE REFERENCES flow_native_v1.write_reservation,
    resolution_generation bigint NOT NULL UNIQUE CHECK (resolution_generation > hold_generation),
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    prior_state text COLLATE "C" NOT NULL CHECK (prior_state IN ('held', 'cancel_held')),
    actor text COLLATE "C" NOT NULL CHECK (actor ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    reason text COLLATE "C" NOT NULL CHECK (reason ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    digest text COLLATE "C" NOT NULL CHECK (digest ~ '^sha256:[a-f0-9]{64}$')
);
