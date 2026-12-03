CREATE TABLE flow_native_v1.ordered_capture_scope (
    scope text COLLATE "C" PRIMARY KEY CHECK (scope ~ '^sha256:[a-f0-9]{64}$'),
    source text COLLATE "C" NOT NULL REFERENCES flow_native_v1.capture_source (source),
    policy text NOT NULL CHECK (policy ~ '^sha256:[a-f0-9]{64}$'),
    initial_revision bigint NOT NULL CHECK (initial_revision > 0),
    initial_commit text COLLATE "C" NOT NULL REFERENCES flow_native_v1.source_capture (commit_id)
);

CREATE TABLE flow_native_v1.ordered_capture_recipe (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    scope text COLLATE "C" NOT NULL REFERENCES flow_native_v1.ordered_capture_scope (scope),
    recipe text NOT NULL CHECK (octet_length(recipe) BETWEEN 1 AND 65536),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation (run, revision, task)
);
