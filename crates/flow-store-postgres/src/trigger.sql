-- Each trigger arbitrates only its own revisions and request identities.
CREATE TABLE flow_native_v1.trigger_head (
    trigger_key text COLLATE "C" PRIMARY KEY,
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0)
);

CREATE TABLE flow_native_v1.trigger_evaluation (
    trigger_key text COLLATE "C" NOT NULL REFERENCES flow_native_v1.trigger_head,
    evaluation_id text COLLATE "C" NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    cursor bytea NOT NULL CHECK (octet_length(cursor) <= 4096),
    PRIMARY KEY (trigger_key, evaluation_id),
    UNIQUE (trigger_key, revision)
);

-- Stable identity and keyset scan order, not commit or delivery order.
CREATE TABLE flow_native_v1.trigger_request_intent (
    trigger_key text COLLATE "C" NOT NULL REFERENCES flow_native_v1.trigger_head,
    request_key text COLLATE "C" NOT NULL,
    payload bytea NOT NULL CHECK (octet_length(payload) BETWEEN 1 AND 4096),
    PRIMARY KEY (trigger_key, request_key)
);

CREATE TABLE flow_native_v1.trigger_evaluation_request (
    trigger_key text COLLATE "C" NOT NULL,
    evaluation_id text COLLATE "C" NOT NULL,
    ordinal bigint NOT NULL CHECK (ordinal BETWEEN 1 AND 64),
    request_key text COLLATE "C" NOT NULL,
    PRIMARY KEY (trigger_key, evaluation_id, ordinal),
    UNIQUE (trigger_key, evaluation_id, request_key),
    FOREIGN KEY (trigger_key, evaluation_id) REFERENCES flow_native_v1.trigger_evaluation,
    FOREIGN KEY (trigger_key, request_key) REFERENCES flow_native_v1.trigger_request_intent
);
