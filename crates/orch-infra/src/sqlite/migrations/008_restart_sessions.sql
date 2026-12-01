-- Daemon-wide incarnation history is independent of restore lineage and cursors.
-- No predecessor evidence is fabricated for existing leases.
CREATE TABLE restart_sessions (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    identity TEXT NOT NULL UNIQUE CHECK (length(identity) = 32),
    lineage TEXT NOT NULL,
    previous INTEGER REFERENCES restart_sessions(sequence)
) STRICT;
CREATE TABLE restart_head (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    session INTEGER NOT NULL REFERENCES restart_sessions(sequence)
) STRICT;
CREATE TABLE restart_bindings (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    lineage TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    expires_at INTEGER NOT NULL,
    session INTEGER NOT NULL REFERENCES restart_sessions(sequence),
    evidence TEXT NOT NULL CHECK (length(CAST(evidence AS BLOB)) BETWEEN 1 AND 4096 AND json_valid(evidence)),
    PRIMARY KEY (project_id, task_id)
) STRICT, WITHOUT ROWID;
