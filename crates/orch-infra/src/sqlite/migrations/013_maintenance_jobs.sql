-- One row per project and job: its due time and the last committed expiry step.
CREATE TABLE maintenance_jobs (
  project_id TEXT NOT NULL,
  job        TEXT NOT NULL CHECK (job = 'leases.expire'),
  lineage    TEXT NOT NULL CHECK (length(lineage) = 32),
  due_at     INTEGER,                      -- NULL: no pass completed in this lineage
  submission INTEGER NOT NULL CHECK (submission > 0),
  step       TEXT NOT NULL CHECK (step IN ('row', 'complete')),
  pass_due   INTEGER,                      -- D of the pass this step belongs to; NULL only for a first pass
  task_id TEXT, run_id TEXT, agent_id TEXT, epoch INTEGER,
  effect     TEXT CHECK (effect IN ('release_terminal', 'cancel_owned', 'cancel_unowned')),
  finding    INTEGER,                      -- attention id committed in the same unit, if any
  at         INTEGER NOT NULL,             -- serialized writer UTC ms
  CHECK ((step = 'row' AND task_id IS NOT NULL AND run_id IS NOT NULL AND agent_id IS NOT NULL
          AND epoch IS NOT NULL AND epoch > 0 AND effect IS NOT NULL)
      OR (step = 'complete' AND due_at IS NOT NULL AND task_id IS NULL AND run_id IS NULL
          AND agent_id IS NULL AND epoch IS NULL AND effect IS NULL AND finding IS NULL)),
  PRIMARY KEY (project_id, job)
) STRICT;
