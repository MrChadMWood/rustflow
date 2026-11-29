-- The source row is a lock anchor, not a second copy of the cursor head.
CREATE TABLE flow_native_v1.capture_source (
    source text COLLATE "C" PRIMARY KEY CHECK (source ~ '^[a-zA-Z0-9_.:-]{1,128}$')
);

CREATE TABLE flow_native_v1.source_capture (
    source text COLLATE "C" NOT NULL REFERENCES flow_native_v1.capture_source (source),
    -- expected_revision is revision - 1.
    revision bigint NOT NULL CHECK (revision > 0),
    commit_id text COLLATE "C" NOT NULL UNIQUE REFERENCES flow_native_v1.acceptance (commit_id),
    next_cursor text COLLATE "C" NOT NULL CHECK (next_cursor ~ '^sha256:[a-f0-9]{64}$'),
    window_digest text COLLATE "C" NOT NULL CHECK (window_digest ~ '^sha256:[a-f0-9]{64}$'),
    schema_digest text COLLATE "C" NOT NULL CHECK (schema_digest ~ '^sha256:[a-f0-9]{64}$'),
    batch_digest text COLLATE "C" CHECK (batch_digest ~ '^sha256:[a-f0-9]{64}$'),
    PRIMARY KEY (source, revision)
);

CREATE INDEX source_nonempty_history ON flow_native_v1.source_capture (source, revision) WHERE batch_digest IS NOT NULL;

CREATE TABLE flow_native_v1.retention_gap (
    scope text COLLATE "C" NOT NULL CHECK (scope ~ '^sha256:[a-f0-9]{64}$'),
    materialization text COLLATE "C" NOT NULL CHECK (materialization ~ '^materialization:sha256:[a-f0-9]{64}$'),
    capture_commit text COLLATE "C" NOT NULL REFERENCES flow_native_v1.source_capture (commit_id),
    actor text COLLATE "C" NOT NULL CHECK (actor ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    decision text COLLATE "C" NOT NULL CHECK (decision ~ '^sha256:[a-f0-9]{64}$'),
    recorded_ms bigint NOT NULL CHECK (recorded_ms >= 0),
    PRIMARY KEY (scope, materialization)
);
