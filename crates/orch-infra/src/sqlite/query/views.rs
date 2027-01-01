//! The diagnostic views of `orch db query` (R74): one `diag_<table>` for each table
//! of "Schema for 1.1" that R74 does not withhold, with its columns by name. A table
//! or a column that a migration adds is in no view until it is listed here. The
//! list is kept by hand.

const MERGE_ERROR_SQL_START: &str = "status = 'running' AND error GLOB '";
const MERGE_ERROR_SQL_END: &str = "*'";
const MERGE_ERROR_SQL_BYTES: [u8; MERGE_ERROR_SQL_START.len()
    + orch_domain::Run::MERGE_STARTED_PREFIX.len()
    + MERGE_ERROR_SQL_END.len()] = {
    let pieces = [
        MERGE_ERROR_SQL_START,
        orch_domain::Run::MERGE_STARTED_PREFIX,
        MERGE_ERROR_SQL_END,
    ];
    let mut expression = [0; MERGE_ERROR_SQL_START.len()
        + orch_domain::Run::MERGE_STARTED_PREFIX.len()
        + MERGE_ERROR_SQL_END.len()];
    let mut piece = 0;
    let mut position = 0;
    while piece < pieces.len() {
        let bytes = pieces[piece].as_bytes();
        let mut offset = 0;
        while offset < bytes.len() {
            expression[position] = bytes[offset];
            position += 1;
            offset += 1;
        }
        piece += 1;
    }
    expression
};
const MERGE_ERROR_SQL: &str = match std::str::from_utf8(&MERGE_ERROR_SQL_BYTES) {
    Ok(expression) => expression,
    Err(_) => panic!("the merge warning predicate is UTF-8"),
};

/// Rows of a view whose named columns read as null.
pub(super) struct Redaction {
    /// The rows, as a condition on the table's columns.
    pub(super) rows: &'static str,
    pub(super) columns: &'static [&'static str],
}

pub(super) struct View {
    pub(super) table: &'static str,
    /// The name a statement reads it by.
    pub(super) name: &'static str,
    pub(super) columns: &'static [&'static str],
    pub(super) redaction: Option<Redaction>,
}

/// Tables that no view shows: those R74 names, and those of later migrations that
/// "Schema for 1.1" does not list.
#[cfg(test)]
pub(super) const WITHHELD: &[&str] = &[
    "daemon_config",
    "identities",
    "identity_tokens",
    "outbound_message_identity",
    "peer_reservations",
    "request_keys",
    "restart_bindings",
    "restart_head",
    "restart_sessions",
];

/// What would give away the value of `legacy.config`, which no view shows: the
/// configuration row, the digest of its detail and, where the value is large enough
/// to be a blob, the row that names the blob. No view shows a `detail` column.
pub(super) const VIEWS: &[View] = &[
    View {
        table: "projects",
        name: "diag_projects",
        columns: &[
            "project_id",
            "id",
            "name",
            "status",
            "created_at",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "project_sources",
        name: "diag_project_sources",
        columns: &[
            "project_id",
            "adapter",
            "location",
            "location_pinned_at",
            "default_branch",
            "integration_mode",
            "project_integration_branch",
            "landing",
            "repo_cap_bytes",
            "checked_at",
            "checked_result",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "project_config",
        name: "diag_project_config",
        columns: &[
            "project_id",
            "key",
            "key_form",
            "key_sha256",
            "key_bytes",
            "value",
            "value_form",
            "value_sha256",
            "value_bytes",
            "position",
            "revision",
        ],
        redaction: Some(Redaction {
            rows: "\"key\" = 'legacy.config'",
            columns: &["value", "value_sha256", "value_bytes"],
        }),
    },
    View {
        table: "templates",
        name: "diag_templates",
        columns: &[
            "project_id",
            "name",
            "name_form",
            "name_sha256",
            "name_bytes",
            "body",
            "body_form",
            "body_sha256",
            "body_bytes",
            "position",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "goals",
        name: "diag_goals",
        columns: &[
            "project_id",
            "id",
            "id_form",
            "id_sha256",
            "id_bytes",
            "title",
            "title_form",
            "title_sha256",
            "title_bytes",
            "description",
            "description_form",
            "description_sha256",
            "description_bytes",
            "assignee_agent_id",
            "assignee_agent_id_form",
            "assignee_agent_id_sha256",
            "assignee_agent_id_bytes",
            "created_at_text",
            "created_at_text_form",
            "created_at_text_sha256",
            "created_at_text_bytes",
            "updated_at_text",
            "updated_at_text_form",
            "updated_at_text_sha256",
            "updated_at_text_bytes",
            "status",
            "position",
            "integration_branch",
            "integration_head",
            "published_at",
            "published_commit",
            "published_by",
            "created_at",
            "updated_at",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "tasks",
        name: "diag_tasks",
        columns: &[
            "project_id",
            "id",
            "goal_id",
            "title",
            "description",
            "status",
            "priority",
            "assignee_agent_id",
            "attempts",
            "max_attempts",
            "workspace_mode",
            "awaiting_approval",
            "feedback",
            "review",
            "legacy_proof",
            "outputs",
            "position",
            "created_by_kind",
            "created_by_run_id",
            "accepted_by",
            "accepted_at",
            "accepted_run_id",
            "landing_state",
            "landed_commit",
            "landed_into",
            "landed_at",
            "landing_attempts",
            "landing_conflict_paths",
            "attention_reason",
            "attention_since",
            "created_at",
            "updated_at",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "task_dependencies",
        name: "diag_task_dependencies",
        columns: &["project_id", "task_id", "depends_on_id"],
        redaction: None,
    },
    View {
        table: "task_labels",
        name: "diag_task_labels",
        columns: &["project_id", "task_id", "label"],
        redaction: None,
    },
    View {
        table: "task_scopes",
        name: "diag_task_scopes",
        columns: &["project_id", "task_id", "pattern"],
        redaction: None,
    },
    View {
        table: "task_attachments",
        name: "diag_task_attachments",
        columns: &["project_id", "task_id", "name", "sha256"],
        redaction: None,
    },
    View {
        table: "agents",
        name: "diag_agents",
        columns: &[
            "id",
            "id_form",
            "id_sha256",
            "id_bytes",
            "name",
            "name_form",
            "name_sha256",
            "name_bytes",
            "adapter",
            "adapter_form",
            "adapter_sha256",
            "adapter_bytes",
            "role",
            "role_form",
            "role_sha256",
            "role_bytes",
            "current_task",
            "current_task_form",
            "current_task_sha256",
            "current_task_bytes",
            "last_error",
            "last_error_form",
            "last_error_sha256",
            "last_error_bytes",
            "project_id",
            "config",
            "status",
            "autonomous",
            "position",
            "tasks_completed",
            "tasks_failed",
            "total_runs",
            "total_runtime_ms",
            "tokens_used",
            "last_run_finished_at",
            "created_at",
            "updated_at",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "teams",
        name: "diag_teams",
        columns: &[
            "id",
            "id_form",
            "id_sha256",
            "id_bytes",
            "name",
            "name_form",
            "name_sha256",
            "name_bytes",
            "description",
            "description_form",
            "description_sha256",
            "description_bytes",
            "lead_agent_id",
            "lead_agent_id_form",
            "lead_agent_id_sha256",
            "lead_agent_id_bytes",
            "created_at_text",
            "created_at_text_form",
            "created_at_text_sha256",
            "created_at_text_bytes",
            "project_id",
            "status",
            "config",
            "created_at",
            "updated_at",
            "position",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "team_members",
        name: "diag_team_members",
        columns: &[
            "team_id",
            "team_id_form",
            "team_id_sha256",
            "team_id_bytes",
            "role",
            "role_form",
            "role_sha256",
            "role_bytes",
            "joined_at_text",
            "joined_at_text_form",
            "joined_at_text_sha256",
            "joined_at_text_bytes",
            "project_id",
            "ordinal",
            "agent_id",
            "joined_at",
        ],
        redaction: None,
    },
    View {
        table: "team_tasks",
        name: "diag_team_tasks",
        columns: &[
            "team_id",
            "team_id_form",
            "team_id_sha256",
            "team_id_bytes",
            "project_id",
            "task_id",
        ],
        redaction: None,
    },
    View {
        table: "runs",
        name: "diag_runs",
        columns: &[
            "id",
            "id_form",
            "id_sha256",
            "id_bytes",
            "task_id",
            "task_id_form",
            "task_id_sha256",
            "task_id_bytes",
            "agent_id",
            "agent_id_form",
            "agent_id_sha256",
            "agent_id_bytes",
            "started_at_text",
            "started_at_text_form",
            "started_at_text_sha256",
            "started_at_text_bytes",
            "error",
            "error_form",
            "error_sha256",
            "error_bytes",
            "project_id",
            "goal_id",
            "worker_id",
            "run_no",
            "attempt_no",
            "counted",
            "epoch",
            "branch",
            "base_sha",
            "head_sha",
            "head_verified_at",
            "push_window_until",
            "status",
            "started_at",
            "finished_at",
            "attempt",
            "position",
            "prompt_sha256",
            "error_kind",
            "tokens_input",
            "tokens_output",
            "tokens_reasoning",
            "tokens_cache_read",
            "tokens_cache_write",
            "tokens_total",
            "model",
            "adapter_version",
            "events_pruned_at",
            "events_pruned_count",
            "local",
            "revision",
        ],
        redaction: Some(Redaction {
            rows: MERGE_ERROR_SQL,
            // The marker is inline: its form is 0 and the other two
            // metadata values are null, exactly as for an absent error.
            columns: &["error"],
        }),
    },
    View {
        table: "task_epochs",
        name: "diag_task_epochs",
        columns: &["project_id", "task_id", "next_epoch", "lost_streak"],
        redaction: None,
    },
    View {
        table: "leases",
        name: "diag_leases",
        columns: &[
            "project_id",
            "task_id",
            "run_id",
            "agent_id",
            "worker_id",
            "epoch",
            "lineage",
            "branch",
            "base_sha",
            "fetch_ref",
            "state",
            "granted_at",
            "offered_at",
            "renewed_at",
            "expires_at",
        ],
        redaction: None,
    },
    View {
        table: "retry_queue",
        name: "diag_retry_queue",
        columns: &["project_id", "task_id", "attempt", "due_at", "error"],
        redaction: None,
    },
    View {
        table: "intents",
        name: "diag_intents",
        columns: &[
            "project_id",
            "id",
            "worker_id",
            "run_id",
            "kind",
            "payload",
            "created_at",
            "done_at",
        ],
        redaction: None,
    },
    View {
        table: "results",
        name: "diag_results",
        columns: &[
            "project_id",
            "run_id",
            "goal_id",
            "task_id",
            "claimed_verdict",
            "verdict",
            "summary",
            "base_sha",
            "head_sha",
            "tests_passed",
            "tests_failed",
            "created_at",
        ],
        redaction: None,
    },
    View {
        table: "run_events",
        name: "diag_run_events",
        columns: &["project_id", "run_id", "seq", "at", "type", "payload"],
        redaction: None,
    },
    View {
        table: "run_event_gaps",
        name: "diag_run_event_gaps",
        columns: &["project_id", "run_id", "after_seq", "dropped"],
        redaction: None,
    },
    View {
        table: "blobs",
        name: "diag_blobs",
        columns: &["project_id", "sha256", "size"],
        redaction: None,
    },
    View {
        table: "messages",
        name: "diag_messages",
        columns: &[
            "project_id",
            "id",
            "id_form",
            "id_sha256",
            "id_bytes",
            "from_agent_id",
            "from_agent_id_form",
            "from_agent_id_sha256",
            "from_agent_id_bytes",
            "to_agent_id",
            "to_agent_id_form",
            "to_agent_id_sha256",
            "to_agent_id_bytes",
            "team_id",
            "team_id_form",
            "team_id_sha256",
            "team_id_bytes",
            "reply_to",
            "reply_to_form",
            "reply_to_sha256",
            "reply_to_bytes",
            "subject",
            "subject_form",
            "subject_sha256",
            "subject_bytes",
            "body",
            "body_form",
            "body_sha256",
            "body_bytes",
            "created_at_text",
            "created_at_text_form",
            "created_at_text_sha256",
            "created_at_text_bytes",
            "expires_at_text",
            "expires_at_text_form",
            "expires_at_text_sha256",
            "expires_at_text_bytes",
            "delivered_at_text",
            "delivered_at_text_form",
            "delivered_at_text_sha256",
            "delivered_at_text_bytes",
            "channel",
            "status",
            "position",
            "revision",
            "created_at",
            "expires_at",
            "delivered_at",
        ],
        redaction: None,
    },
    View {
        table: "context_entries",
        name: "diag_context_entries",
        columns: &[
            "project_id",
            "key",
            "key_form",
            "key_sha256",
            "key_bytes",
            "value",
            "value_form",
            "value_sha256",
            "value_bytes",
            "set_by_kind",
            "set_by_identity",
            "set_by_agent_id",
            "set_by_run_id",
            "created_at",
            "updated_at",
            "expires_at",
            "ttl_ms",
            "position",
            "revision",
        ],
        redaction: None,
    },
    View {
        table: "attention",
        name: "diag_attention",
        columns: &[
            "id",
            "project_id",
            "kind",
            "subject_kind",
            "subject_id",
            "severity",
            "title",
            "detail",
            "author_kind",
            "author_run_id",
            "opened_at",
            "acked_at",
            "acked_by",
            "resolved_at",
            "resolved_by",
            "resolved_reason",
            "revision",
            "facts_json",
        ],
        redaction: None,
    },
    View {
        table: "counters",
        name: "diag_counters",
        columns: &["project_id", "name", "value"],
        redaction: None,
    },
    View {
        table: "import_manifest",
        name: "diag_import_manifest",
        columns: &[
            "project_id",
            "entity",
            "entity_id",
            "source_sha256",
            "imported_at",
        ],
        redaction: None,
    },
    View {
        table: "maintenance_jobs",
        name: "diag_maintenance_jobs",
        columns: &[
            "project_id",
            "job",
            "lineage",
            "due_at",
            "submission",
            "step",
            "pass_due",
            "task_id",
            "run_id",
            "agent_id",
            "epoch",
            "effect",
            "finding",
            "at",
        ],
        redaction: None,
    },
    View {
        table: "schema_migrations",
        name: "diag_schema_migrations",
        columns: &["version", "applied_at"],
        redaction: None,
    },
    View {
        table: "task_details",
        name: "diag_task_details",
        columns: &[
            "project_id",
            "task_id",
            "format",
            "detail_bytes",
            "detail_sha256",
        ],
        redaction: None,
    },
    View {
        table: "task_blob_refs",
        name: "diag_task_blob_refs",
        columns: &[
            "project_id",
            "task_id",
            "locator",
            "ordinal",
            "sha256",
            "size",
        ],
        redaction: None,
    },
    View {
        table: "entity_details",
        name: "diag_entity_details",
        columns: &[
            "project_id",
            "family",
            "key_form",
            "entity_key",
            "format",
            "detail_bytes",
            "detail_sha256",
        ],
        redaction: Some(Redaction {
            rows: "\"family\" = 'config' AND \"entity_key\" = 'legacy.config'",
            columns: &["detail_bytes", "detail_sha256"],
        }),
    },
    View {
        table: "entity_blob_refs",
        name: "diag_entity_blob_refs",
        columns: &[
            "project_id",
            "family",
            "key_form",
            "entity_key",
            "locator",
            "ordinal",
            "sha256",
            "size",
        ],
        redaction: Some(Redaction {
            rows: "\"family\" = 'config' AND \"entity_key\" = 'legacy.config'",
            columns: &["sha256", "size"],
        }),
    },
    View {
        table: "retry_blob_refs",
        name: "diag_retry_blob_refs",
        columns: &["project_id", "task_id", "ordinal", "sha256", "size"],
        redaction: None,
    },
];

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt};
    use orch_core::test_support::{make_agent, make_run, make_task};
    use orch_domain::RunStatus;
    use rusqlite::{Connection, OpenFlags, types::ValueRef};

    use super::VIEWS;
    use crate::sqlite::{SqliteStorage, StorageOptions, query::confine};

    #[tokio::test]
    async fn diag_runs_filters_the_running_warning_before_query_operators() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open invented storage");
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
        let saved_warning = warning.clone();
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(make_task())))?;
                unit.create(Entity::Agent(Box::new(make_agent())))?;
                for (id, status, error) in [
                    (
                        "run_hidden",
                        RunStatus::Running,
                        Some(saved_warning.clone()),
                    ),
                    ("run_empty", RunStatus::Running, None),
                    (
                        "run_other",
                        RunStatus::Running,
                        Some("ordinary warning".into()),
                    ),
                    ("run_closed", RunStatus::Cancelled, Some(saved_warning)),
                ] {
                    let mut run = make_run();
                    run.id = id.into();
                    run.status = status;
                    run.finished_at =
                        (status == RunStatus::Cancelled).then(|| run.started_at.clone());
                    run.error = error;
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                Ok(())
            })
            .await
            .expect("seed invented runs");
        let reader = storage.read(caller).await.expect("read raw snapshot");
        let stored = reader
            .get(EntityKind::Run, "run_hidden")
            .await
            .expect("read raw run")
            .expect("raw run exists");
        let Entity::Run(stored) = stored.entity else {
            panic!("expected a run");
        };
        assert_eq!(stored.error.as_deref(), Some(warning.as_str()));
        drop(reader);

        let mut connection =
            Connection::open_with_flags(data.database_path(), OpenFlags::SQLITE_OPEN_READ_ONLY)
                .expect("open diagnostic reader");
        let _denial = confine(&mut connection).expect("install diagnostic views");
        let count: i64 = connection
            .query_row(
                "SELECT count(error) FROM diag_runs WHERE status = 'running'",
                [],
                |row| row.get(0),
            )
            .expect("aggregate only visible errors");
        assert_eq!(count, 1);
        let mut visible = connection
            .prepare("SELECT id, error FROM diag_runs WHERE error IS NOT NULL ORDER BY error")
            .expect("filter and sort only visible errors");
        let rows: Vec<(String, String)> = visible
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .expect("query visible errors")
            .collect::<rusqlite::Result<_>>()
            .expect("read visible errors");
        assert_eq!(
            rows,
            [
                ("run_closed".into(), warning),
                ("run_other".into(), "ordinary warning".into()),
            ]
        );
        let metadata: i64 = connection
            .query_row(
                "SELECT count(*) FROM diag_runs WHERE id IN ('run_hidden', 'run_empty')
                 AND error IS NULL AND error_form = 0 AND error_sha256 IS NULL AND error_bytes IS NULL",
                [],
                |row| row.get(0),
            )
            .expect("read marker and absent error metadata");
        assert_eq!(metadata, 2);
        // A stored run leaves the daemon by typed replies and lists
        // (`entity_value`, tested beside it), by controller sync, which copies
        // no error of a Running run, and by these views. Every view is read
        // whole, so a new one that shows the text turns this red.
        // `diag_entity_details` and `diag_entity_blob_refs` are knowingly
        // unchanged (E870): they give the size, digest and blob references of
        // the whole stored document, which change with every update of a run,
        // show no text and do not say why they changed.
        let mut shown = Vec::new();
        for view in VIEWS {
            let mut statement = connection
                .prepare(&format!("SELECT * FROM {}", view.name))
                .expect("read a whole view");
            let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
            let mut found = statement.query([]).expect("query a whole view");
            while let Some(row) = found.next().expect("read a view row") {
                for (at, column) in columns.iter().enumerate() {
                    let bytes = match row.get_ref(at).expect("read a view cell") {
                        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes,
                        _ => continue,
                    };
                    let prefix = orch_domain::Run::MERGE_STARTED_PREFIX.as_bytes();
                    if bytes.windows(prefix.len()).any(|window| window == prefix) {
                        shown.push((view.name, column.clone()));
                    }
                }
            }
        }
        // The closed run's warning, and nothing of the Running one.
        assert_eq!(shown, [("diag_runs", "error".to_owned())]);
        storage.close().await.expect("close invented storage");
    }
}
