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
