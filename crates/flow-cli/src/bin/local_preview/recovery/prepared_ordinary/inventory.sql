-- Installed-facing internal contract, exercised only by the Unix fixture.
-- Install as the deployment owner in the same transaction as the pin table.
REVOKE ALL ON SCHEMA flow_prepared_ordinary_test FROM PUBLIC;

CREATE TABLE flow_prepared_ordinary_test.publisher (
    role_oid oid PRIMARY KEY,
    role_name name NOT NULL UNIQUE,
    namespace text COLLATE "C" NOT NULL,
    incarnation text COLLATE "C" NOT NULL,
    attempt text COLLATE "C" NOT NULL,
    commit_key text COLLATE "C" NOT NULL,
    -- SHA-256 of the exact canonical envelope selected by the original
    -- native owner. This commits to the full fence, not just the key.
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    expires_ms bigint NOT NULL,
    retired boolean NOT NULL DEFAULT false,
    UNIQUE (namespace, incarnation, commit_key),
    UNIQUE (namespace, incarnation, attempt)
);

CREATE VIEW flow_prepared_ordinary_test.deployment AS
    SELECT namespace, incarnation FROM flow_native_v1.deployment WHERE singleton;

-- Shared inventory decision. Never grant this function to a login.
CREATE FUNCTION flow_prepared_ordinary_test.pin_exact(
    ns text, inc text, op text, envelope bytea, hash bytea, expires_ms bigint
) RETURNS text LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    prior flow_prepared_ordinary_test.pin%ROWTYPE;
    next_slot integer;
BEGIN
    IF current_setting('fsync') <> 'on' THEN
        RETURN 'durability-disabled';
    END IF;
    PERFORM 1 FROM flow_native_v1.deployment
        WHERE singleton AND namespace = ns AND incarnation = inc AND active FOR SHARE;
    IF NOT FOUND THEN RETURN 'wrong-deployment'; END IF;

    -- VOLATILE at READ COMMITTED: the lookup gets a fresh snapshot after locking.
    LOCK TABLE flow_prepared_ordinary_test.pin IN SHARE ROW EXCLUSIVE MODE;
    IF expires_ms IS NOT NULL AND extract(epoch FROM clock_timestamp()) * 1000 >= expires_ms THEN
        RETURN 'denied';
    END IF;
    SELECT * INTO prior FROM flow_prepared_ordinary_test.pin
        WHERE namespace = ns AND incarnation = inc AND commit_key = op;
    IF FOUND THEN
        IF prior.record = envelope AND prior.digest = hash THEN RETURN 'repeat'; END IF;
        RETURN 'conflict';
    END IF;
    SELECT COALESCE(max(slot), 0) + 1 INTO next_slot FROM flow_prepared_ordinary_test.pin;
    IF next_slot > 64 THEN RETURN 'full'; END IF;
    INSERT INTO flow_prepared_ordinary_test.pin (slot, namespace, incarnation, commit_key, record, digest)
        VALUES (next_slot, ns, inc, op, envelope, hash);
    RETURN 'fresh';
END;
$$;

-- The login can name neither a role nor an operation. The authenticated
-- session identity, not current_user or a caller-controlled setting, selects
-- the owner-issued grant. This function cannot create/extend a grant.
CREATE FUNCTION flow_prepared_ordinary_test.publish(envelope bytea)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    binding flow_prepared_ordinary_test.publisher%ROWTYPE;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
        OR envelope IS NULL OR octet_length(envelope) NOT BETWEEN 1 AND 4096 THEN
        RETURN 'denied';
    END IF;
    SELECT p.* INTO binding FROM flow_prepared_ordinary_test.publisher p
        JOIN pg_catalog.pg_roles r ON r.oid = p.role_oid AND r.rolname = p.role_name
        WHERE r.rolname = session_user AND r.rolcanlogin AND NOT p.retired
        FOR SHARE OF p;
    IF NOT FOUND OR sha256(envelope) <> binding.digest THEN RETURN 'denied'; END IF;
    RETURN flow_prepared_ordinary_test.pin_exact(
        binding.namespace, binding.incarnation, binding.commit_key, envelope, binding.digest, binding.expires_ms
    );
END;
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA flow_prepared_ordinary_test FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA flow_prepared_ordinary_test FROM PUBLIC;
