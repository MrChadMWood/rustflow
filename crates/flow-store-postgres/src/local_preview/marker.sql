CREATE TABLE flow_native_v1.local_preview_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    incarnation text COLLATE "C" NOT NULL REFERENCES flow_native_v1.deployment_incarnation,
    linked boolean NOT NULL,
    ordinary_input_bindings bytea,
    ordinary_inputs_sealed boolean NOT NULL DEFAULT false,
    CONSTRAINT ordinary_inputs_pin CHECK (
        ordinary_inputs_sealed = (ordinary_input_bindings IS NOT NULL)
        AND (NOT ordinary_inputs_sealed OR
            (NOT linked AND octet_length(ordinary_input_bindings) BETWEEN 1 AND 1048576))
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
