-- Ordered occurrences, including repeated hashes. No FK: damage is reported by
-- readers rather than repaired or discarded by this mapping.
CREATE TABLE retry_blob_refs (
    project_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    sha256 TEXT NOT NULL CHECK (
        length(sha256) = 64 AND length(CAST(sha256 AS BLOB)) = 64
        AND sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    size INTEGER NOT NULL CHECK (size BETWEEN 1 AND 67108864),
    PRIMARY KEY (project_id, task_id, ordinal)
) STRICT, WITHOUT ROWID;
CREATE INDEX retry_blob_refs_by_hash ON retry_blob_refs (project_id, sha256);
