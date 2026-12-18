-- One audited completion of a held ordinary once-only invocation without
-- executing it again. A NULL replacement_commit is an operator-confirmed
-- result. Otherwise the original adopts the exact accepted result of the
-- deliberate replacement recorded for its hold. The generation orders the
-- decision; it is neither a reservation nor a fence.
CREATE TABLE flow_native_v1.once_reconciliation (
    hold_generation bigint PRIMARY KEY REFERENCES flow_native_v1.write_reservation (generation),
    resolution_generation bigint NOT NULL UNIQUE CHECK (resolution_generation > hold_generation),
    commit_id text COLLATE "C" NOT NULL UNIQUE REFERENCES flow_native_v1.acceptance (commit_id),
    authority text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    actor text COLLATE "C" NOT NULL CHECK (actor ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    reason text COLLATE "C" NOT NULL CHECK (reason ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    hold_reason text NOT NULL CHECK (hold_reason IN ('unresolved', 'cancelled')),
    replacement_commit text COLLATE "C" UNIQUE REFERENCES flow_native_v1.acceptance (commit_id)
        CHECK (replacement_commit IS NULL OR replacement_commit <> commit_id),
    audit_digest text COLLATE "C" NOT NULL CHECK (audit_digest ~ '^sha256:[a-f0-9]{64}$')
);
