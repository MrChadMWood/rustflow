-- A dedicated database cannot be submitted to or reopened as an ordinary
-- preview, even though it uses the same native invocation and evidence tables.
ALTER TABLE flow_native_v1.invocation
    DROP CONSTRAINT invocation_no_preview_materialization,
    ADD CONSTRAINT invocation_preview_materialization CHECK (
        run = 'local-materialization-v1' AND epoch <= 1 AND NOT retry_safe
        AND definition = revision AND placement IS NULL AND cardinality(predecessors) = 0
        AND scope_count = 1 AND required_outputs IS NOT NULL AND capture_contract IS NULL
        AND consumption_contract IS NULL AND protected_binding IS NULL
        AND protected_consumption IS NULL AND NOT once_only AND NOT gated_dispatch
        AND ordinary_retry_delay_ms IS NULL
    );
CREATE UNIQUE INDEX preview_materialization_single_task ON flow_native_v1.invocation (run);

CREATE TABLE flow_native_v1.preview_materialization_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    incarnation text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    asset text COLLATE "C" NOT NULL CHECK (octet_length(asset) BETWEEN 1 AND 128)
);
