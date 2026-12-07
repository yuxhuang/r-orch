-- Fresh import destinations install these indexes before importing any rows.
-- Import admission refuses existing non-current schemas before writer access.
-- Every native position allocator reads the two ends of a project's positions
-- as separate MIN and MAX statements; each is one descent of its family's index.
CREATE INDEX tasks_by_position ON tasks (project_id, position);
CREATE INDEX runs_by_position ON runs (project_id, position);
CREATE INDEX agents_by_position ON agents (project_id, position);
CREATE INDEX teams_by_position ON teams (project_id, position);
CREATE INDEX context_entries_by_position ON context_entries (project_id, position);
CREATE INDEX project_config_by_position ON project_config (project_id, position);
CREATE INDEX templates_by_position ON templates (project_id, position);
CREATE INDEX goals_by_position ON goals (project_id, position);
