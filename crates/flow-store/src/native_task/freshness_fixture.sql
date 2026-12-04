-- Fresh format 76 in Linux unit tests only. Ordinary acceptance is still
-- allowed; the extension is either exactly v1 evidence or SQL NULL.
ALTER TABLE accepted ADD COLUMN freshness_v1_reference BLOB
    CHECK (freshness_v1_reference IS NULL OR
        (length(freshness_v1_reference) BETWEEN 1 AND 4096
         AND succeeded = 1 AND bundled = 1 AND captured = 0
         AND named_bundle = 0 AND named_input IS NULL
         AND consumption IS NULL AND reconciled = 0));

ALTER TABLE accepted ADD COLUMN freshness_v1_commitment TEXT
    CHECK ((freshness_v1_reference IS NULL) = (freshness_v1_commitment IS NULL)
        AND (freshness_v1_commitment IS NULL OR
             (length(freshness_v1_commitment) = 71
              AND substr(freshness_v1_commitment,1,7) = 'sha256:'
              AND substr(freshness_v1_commitment,8) NOT GLOB '*[^0-9a-f]*')));

CREATE TRIGGER freshness_accepted_immutable BEFORE UPDATE ON accepted
WHEN OLD.freshness_v1_reference IS NOT NULL OR NEW.freshness_v1_reference IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'native freshness acceptance is immutable');
END;

CREATE TRIGGER freshness_accepted_no_delete BEFORE DELETE ON accepted
WHEN OLD.freshness_v1_reference IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'native freshness acceptance is immutable');
END;
