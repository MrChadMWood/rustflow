CREATE TABLE flow_native_v1.catalog_task_cut (
    digest text COLLATE "C" PRIMARY KEY,
    task text NOT NULL,
    definition text NOT NULL,
    inputs text NOT NULL,
    output_contract text NOT NULL
);

-- One immutable registration and one admission slot per deployment/trigger.
CREATE TABLE flow_native_v1.daily_schedule_registration (
    trigger_key text COLLATE "C" PRIMARY KEY REFERENCES flow_native_v1.trigger_head,
    schedule_pin bytea NOT NULL CHECK (octet_length(schedule_pin) = 32),
    target_digest text COLLATE "C" NOT NULL REFERENCES flow_native_v1.catalog_task_cut (digest),
    latest_request text COLLATE "C",
    FOREIGN KEY (trigger_key, latest_request) REFERENCES flow_native_v1.trigger_logical_run (trigger_key, request_key)
);

CREATE TABLE flow_native_v1.daily_schedule_admission (
    trigger_key text COLLATE "C" NOT NULL REFERENCES flow_native_v1.daily_schedule_registration,
    ordinal bigint NOT NULL CHECK (ordinal > 0),
    request_key text COLLATE "C" NOT NULL,
    evaluation_id text COLLATE "C" NOT NULL,
    evidence bytea NOT NULL CHECK (octet_length(evidence) = 32),
    PRIMARY KEY (trigger_key, ordinal),
    UNIQUE (trigger_key, request_key),
    FOREIGN KEY (trigger_key, request_key) REFERENCES flow_native_v1.trigger_logical_run (trigger_key, request_key),
    FOREIGN KEY (trigger_key, evaluation_id, request_key) REFERENCES flow_native_v1.trigger_evaluation_request (trigger_key, evaluation_id, request_key)
);
