-- Immutable original association survives bind/close so a key cannot be reused.
CREATE TABLE peer_reservations (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    lineage TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    expires_at INTEGER NOT NULL,
    session INTEGER NOT NULL REFERENCES restart_sessions(sequence),
    controller_id TEXT NOT NULL CHECK (length(CAST(controller_id AS BLOB)) BETWEEN 1 AND 128),
    alias TEXT NOT NULL CHECK (length(CAST(alias AS BLOB)) BETWEEN 1 AND 1024),
    execution_key TEXT NOT NULL CHECK (length(CAST(execution_key AS BLOB)) BETWEEN 1 AND 256),
    state TEXT NOT NULL CHECK (state IN ('uncertain', 'bound', 'closed')),
    PRIMARY KEY (project_id, task_id, lineage, epoch),
    UNIQUE (project_id, run_id),
    UNIQUE (project_id, alias, execution_key)
) STRICT, WITHOUT ROWID;
