CREATE TABLE daily_campaign (
    trigger_key TEXT PRIMARY KEY,
    declaration BLOB NOT NULL CHECK(length(declaration) BETWEEN 1 AND 1048576),
    pin BLOB NOT NULL CHECK(length(pin) = 32),
    apply_scope TEXT NOT NULL UNIQUE,
    apply_target BLOB NOT NULL CHECK(length(apply_target) BETWEEN 1 AND 1024),
    settled_prefix INTEGER NOT NULL DEFAULT 0 CHECK(settled_prefix >= 0),
    cancel_reason TEXT
) STRICT, WITHOUT ROWID;

-- No row exists until the first stage reservation for the exact request.
-- A successful stage keeps its place in the bounded staging window until apply.
CREATE TABLE daily_campaign_stage (
    trigger_key TEXT NOT NULL REFERENCES daily_campaign(trigger_key),
    member_index INTEGER NOT NULL CHECK(member_index >= 0),
    run TEXT NOT NULL UNIQUE REFERENCES trigger_logical_run(run_id),
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    stage_commit TEXT UNIQUE REFERENCES accepted(commit_id),
    PRIMARY KEY(trigger_key, member_index),
    FOREIGN KEY(run, revision, task) REFERENCES invocation(run, revision, task)
) STRICT, WITHOUT ROWID;
CREATE INDEX daily_campaign_fetch_active ON daily_campaign_stage(trigger_key)
    WHERE stage_commit IS NULL;

CREATE TABLE daily_campaign_apply (
    trigger_key TEXT NOT NULL,
    member_index INTEGER NOT NULL CHECK(member_index >= 0),
    run TEXT NOT NULL UNIQUE,
    revision TEXT NOT NULL,
    task TEXT NOT NULL,
    PRIMARY KEY(trigger_key, member_index),
    FOREIGN KEY(trigger_key, member_index) REFERENCES daily_campaign_stage(trigger_key, member_index),
    FOREIGN KEY(run, revision, task) REFERENCES invocation(run, revision, task)
) STRICT, WITHOUT ROWID;
