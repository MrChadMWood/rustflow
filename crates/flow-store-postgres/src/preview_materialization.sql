-- A dedicated database cannot be submitted to or reopened as an ordinary
-- preview, even though it uses the same native invocation and evidence tables.
ALTER TABLE flow_native_v1.invocation
    DROP CONSTRAINT invocation_no_preview_materialization,
    ADD CONSTRAINT invocation_preview_materialization CHECK (
        run = 'local-materialization-v1' AND epoch <= 1 AND NOT retry_safe
        -- Only the standalone producer may carry a placement binding.
        AND (placement IS NULL OR (required_outputs IS NOT NULL
             AND cardinality(predecessors) = 0))
        AND capture_contract IS NULL
        AND ((definition = revision AND cardinality(predecessors) <= 2
              AND scope_count BETWEEN 1 AND 4 AND required_outputs IS NOT NULL)
             OR (cardinality(predecessors) <= 3
                  AND scope_count = 0 AND required_outputs IS NULL))
        AND consumption_contract IS NULL AND protected_binding IS NULL
        AND protected_consumption IS NULL AND NOT once_only AND NOT gated_dispatch
        AND ordinary_retry_delay_ms IS NULL
    );
CREATE UNIQUE INDEX preview_materialization_single_producer ON flow_native_v1.invocation (run)
    WHERE required_outputs IS NOT NULL;

CREATE TABLE flow_native_v1.preview_materialization_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    incarnation text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    run text COLLATE "C" NOT NULL DEFAULT 'local-materialization-v1' CHECK (run = 'local-materialization-v1'),
    revision text COLLATE "C" NOT NULL,
    task text COLLATE "C" NOT NULL,
    -- Canonical DAG, standalone selection, mixed pin, or completed-empty asset string;
    -- NULL for all-required standalone materialization. assets always names
    -- only the required outputs.
    plan text CHECK (octet_length(plan) BETWEEN 1 AND 4096),
    assets text[] COLLATE "C" NOT NULL CHECK (
        cardinality(assets) BETWEEN 1 AND 4 AND array_ndims(assets) = 1
        AND array_lower(assets, 1) = 1 AND array_position(assets, NULL) IS NULL
    ),
    FOREIGN KEY (run, revision, task) REFERENCES flow_native_v1.invocation
);
