-- No backfill: display text cannot establish original provenance.
CREATE TABLE outbound_message_identity (
    project_id TEXT NOT NULL,
    id_form INTEGER NOT NULL CHECK (id_form IN (0, 1)),
    id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version = 1),
    commitment BLOB NOT NULL CHECK (length(commitment) = 32),
    PRIMARY KEY (project_id, id_form, id),
    FOREIGN KEY (project_id, id_form, id)
        REFERENCES messages(project_id, id_form, id) ON DELETE CASCADE
) STRICT, WITHOUT ROWID;
CREATE TRIGGER outbound_message_identity_immutable
BEFORE UPDATE ON outbound_message_identity
BEGIN
    SELECT RAISE(ABORT, 'outbound identity is immutable');
END;
