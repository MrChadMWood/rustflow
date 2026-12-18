-- A dedicated database cannot be submitted to or reopened as an ordinary
-- preview, even though it uses the same native invocation and evidence tables.
-- Only the standalone all-required batch may retain the one fixed staging
-- retry; its reservation spans both attempts.
ALTER TABLE flow_native_v1.invocation
    DROP CONSTRAINT invocation_no_preview_materialization,
    DROP CONSTRAINT invocation_ordinary_retry,
    ADD CONSTRAINT invocation_ordinary_retry CHECK (
        (state <> 'retry_waiting' OR (ordinary_retry_delay_ms IS NOT NULL AND epoch = 1))
        AND ordinary_retry_max = 1 AND NOT ordinary_retry_exponential
        AND (ordinary_retry_delay_ms IS NULL OR (
            ordinary_retry_delay_ms BETWEEN 1 AND 60000 AND epoch <= 2
            AND run = 'local-materialization-v1' AND definition = revision
            AND NOT retry_safe AND scope_count BETWEEN 2 AND 4 AND required_outputs IS NOT NULL
            AND cardinality(predecessors) = 0
            AND protected_binding IS NULL AND capture_contract IS NULL
            AND consumption_contract IS NULL AND protected_consumption IS NULL
            AND NOT gated_dispatch AND NOT once_only
        ))
    ),
    ADD CONSTRAINT invocation_preview_materialization CHECK (
        run = 'local-materialization-v1' AND NOT retry_safe
        AND epoch <= CASE WHEN ordinary_retry_delay_ms IS NULL THEN 1 ELSE 2 END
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
