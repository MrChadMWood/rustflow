ALTER TABLE flow_native_v1.trigger_request_intent ADD COLUMN pending boolean NOT NULL DEFAULT true;

CREATE INDEX trigger_pending ON flow_native_v1.trigger_request_intent (trigger_key, request_key)
    WHERE pending;

CREATE TABLE flow_native_v1.trigger_logical_run (
    run_id text COLLATE "C" PRIMARY KEY,
    trigger_key text COLLATE "C" NOT NULL,
    request_key text COLLATE "C" NOT NULL,
    UNIQUE (trigger_key, request_key),
    FOREIGN KEY (trigger_key, request_key) REFERENCES flow_native_v1.trigger_request_intent
);
