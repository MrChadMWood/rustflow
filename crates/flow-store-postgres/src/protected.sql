CREATE TABLE flow_native_v1.protected_key (
    kind text COLLATE "C" NOT NULL CHECK (kind IN ('operation', 'application')),
    key text COLLATE "C" NOT NULL CHECK (key ~ '^[a-zA-Z0-9_.:-]{1,128}$'),
    run text COLLATE "C" NOT NULL,
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    epoch bigint NOT NULL CHECK (epoch = 1),
    PRIMARY KEY (kind, key),
    -- Arbitrate on the keys before creating the attempt and starting its lease.
    FOREIGN KEY (run, revision, task, epoch) REFERENCES flow_native_v1.attempt (run, revision, task, epoch)
        DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX protected_key_attempt ON flow_native_v1.protected_key (run, revision, task, epoch);
