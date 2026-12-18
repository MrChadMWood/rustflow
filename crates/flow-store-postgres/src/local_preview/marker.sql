CREATE TABLE flow_native_v1.local_preview_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    incarnation text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    linked boolean NOT NULL,
    ordinary_input_bindings bytea,
    ordinary_inputs_sealed boolean NOT NULL DEFAULT false,
    -- Durable run-wide cancellation intent, recorded once with every
    -- per-task native decision in the same transaction.
    run_cancel_requested_ms bigint CONSTRAINT run_cancellation_intent
        CHECK (run_cancel_requested_ms IS NULL OR run_cancel_requested_ms > 0),
    -- The plan's separately configured budgets (flow_model bounds),
    -- recorded once after submission for source-free inspection.
    task_budget_ms integer,
    exchange_budget_ms integer,
    staging_budget_ms integer,
    -- One flat conjunction per arm: a nested leftmost AND (as BETWEEN
    -- chains produce) is re-flattened when a dump is restored, which would
    -- change the deparse the format check compares exactly.
    CONSTRAINT plan_budgets CHECK (
        (task_budget_ms IS NULL AND exchange_budget_ms IS NULL AND staging_budget_ms IS NULL)
        OR (task_budget_ms >= 1000 AND task_budget_ms <= 86400000
            AND exchange_budget_ms >= 1000 AND exchange_budget_ms <= 60000
            AND staging_budget_ms >= 10 AND staging_budget_ms <= exchange_budget_ms * 6)
    ),
    CONSTRAINT ordinary_inputs_pin CHECK (
        ordinary_inputs_sealed = (ordinary_input_bindings IS NOT NULL)
        AND (NOT ordinary_inputs_sealed OR
            (NOT linked AND octet_length(ordinary_input_bindings) BETWEEN 1 AND 16777216))
    )
);

CREATE FUNCTION flow_native_v1.keep_ordinary_inputs() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF OLD.ordinary_inputs_sealed THEN
        RAISE EXCEPTION 'ordinary input bindings are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER ordinary_inputs_immutable
BEFORE UPDATE OF linked, ordinary_input_bindings, ordinary_inputs_sealed
ON flow_native_v1.local_preview_v1 FOR EACH ROW
EXECUTE FUNCTION flow_native_v1.keep_ordinary_inputs();

CREATE FUNCTION flow_native_v1.keep_run_cancellation() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF OLD.run_cancel_requested_ms IS NOT NULL THEN
        RAISE EXCEPTION 'run cancellation intent is immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_cancellation_immutable
BEFORE UPDATE OF run_cancel_requested_ms
ON flow_native_v1.local_preview_v1 FOR EACH ROW
EXECUTE FUNCTION flow_native_v1.keep_run_cancellation();

CREATE FUNCTION flow_native_v1.keep_plan_budgets() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF OLD.task_budget_ms IS NOT NULL THEN
        RAISE EXCEPTION 'ordinary plan budgets are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER plan_budgets_immutable
BEFORE UPDATE OF task_budget_ms, exchange_budget_ms, staging_budget_ms
ON flow_native_v1.local_preview_v1 FOR EACH ROW
EXECUTE FUNCTION flow_native_v1.keep_plan_budgets();
