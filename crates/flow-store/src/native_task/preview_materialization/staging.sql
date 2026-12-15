-- Stock Linux staging evidence. No commit, artifact, or lifecycle authority.
CREATE TABLE preview_cas_staging_observation (
    attempt TEXT PRIMARY KEY REFERENCES attempt (id),
    kind TEXT NOT NULL CHECK (kind = 'cas_staging_install_error')
) STRICT, WITHOUT ROWID;

CREATE TRIGGER preview_cas_staging_observation_no_update
BEFORE UPDATE ON preview_cas_staging_observation
BEGIN
    SELECT RAISE(ABORT, 'CAS staging observation is immutable');
END;

CREATE TRIGGER preview_cas_staging_observation_no_delete
BEFORE DELETE ON preview_cas_staging_observation
BEGIN
    SELECT RAISE(ABORT, 'CAS staging observation is immutable');
END;

CREATE TRIGGER preview_cas_staging_observation_no_replace
BEFORE INSERT ON preview_cas_staging_observation
WHEN EXISTS (SELECT 1 FROM preview_cas_staging_observation WHERE attempt = NEW.attempt)
BEGIN
    SELECT RAISE(ABORT, 'CAS staging observation is immutable');
END;
