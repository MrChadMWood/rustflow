-- A pending intent owns one slice until its native write declaration exists.
-- The intent and its scope remain immutable after that handoff.
CREATE TABLE sensor_target_slice (
    trigger_key TEXT NOT NULL,
    request_key TEXT NOT NULL,
    asset TEXT NOT NULL CHECK (length(asset) BETWEEN 1 AND 128 AND asset NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    slice TEXT NOT NULL CHECK (length(slice) BETWEEN 1 AND 128 AND slice NOT GLOB '*[^a-zA-Z0-9_.:-]*'),
    projected INTEGER NOT NULL DEFAULT 0 CHECK (projected IN (0, 1)),
    PRIMARY KEY (trigger_key, request_key),
    FOREIGN KEY (trigger_key, request_key) REFERENCES trigger_request_intent (trigger_key, request_key)
) STRICT, WITHOUT ROWID;

CREATE UNIQUE INDEX sensor_pending_slice ON sensor_target_slice (asset, slice) WHERE projected = 0;

CREATE TRIGGER sensor_target_slice_immutable BEFORE UPDATE ON sensor_target_slice
WHEN NEW.trigger_key IS NOT OLD.trigger_key OR NEW.request_key IS NOT OLD.request_key
    OR NEW.asset IS NOT OLD.asset OR NEW.slice IS NOT OLD.slice
    OR OLD.projected <> 0 OR NEW.projected <> 1
BEGIN
    SELECT RAISE(ABORT, 'native sensor target slice is immutable');
END;

CREATE TRIGGER sensor_target_slice_no_delete BEFORE DELETE ON sensor_target_slice
BEGIN
    SELECT RAISE(ABORT, 'native sensor target slice is immutable');
END;
