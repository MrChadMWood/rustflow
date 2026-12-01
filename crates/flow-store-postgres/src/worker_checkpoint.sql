-- One immutable pin per invocation. This is neither a receipt nor an outbox event.
CREATE TABLE flow_native_v1.worker_checkpoint (
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    attempt text COLLATE "C" NOT NULL,
    worker text COLLATE "C" NOT NULL REFERENCES flow_native_v1.worker,
    incarnation text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    artifact bytea NOT NULL CONSTRAINT worker_checkpoint_ref_v1
        CHECK (octet_length(artifact) BETWEEN 1 AND 2048),
    PRIMARY KEY (run, revision, task),
    FOREIGN KEY (run, revision, task, attempt)
        REFERENCES flow_native_v1.attempt (run, revision, task, id)
);
