//! Public-port allocation contract; the existing conformance factories are reused
//! without registering or changing their original suites.
#![allow(
    dead_code,
    unused_imports,
    unused_macros,
    reason = "reuse existing conformance factories and their fixture dependencies"
)]
#![allow(clippy::unwrap_used, reason = "test-only scenario helpers")]

#[path = "../storage_contract/mod.rs"]
mod contract;
#[path = "../storage_contract/events_v2.rs"]
mod events_v2;
mod persistent;
mod scenarios;
#[path = "../storage_contract/v2.rs"]
mod v2;
#[path = "../storage_contract/v2_file.rs"]
mod v2_file;
#[path = "../storage_contract/v2_operations.rs"]
mod v2_operations;
#[path = "../storage_contract/v2_sqlite.rs"]
mod v2_sqlite;

macro_rules! suite {
    ($module:ident, $factory:path) => {
        mod $module {
            macro_rules! case {
                ($name:ident) => {
                    #[tokio::test]
                    async fn $name() {
                        crate::scenarios::$name($factory().await.storage.as_ref()).await;
                    }
                };
            }
            case!(claimed_run_grant_returns_the_lease_and_the_created_record);
            case!(claimed_run_held_returns_the_conflicting_lease_and_consumes_nothing);
            case!(claimed_run_duplicate_is_refused_and_a_caught_refusal_restores_everything);
            case!(claimed_run_outer_rollback_undoes_a_successful_grant);
            case!(claimed_run_task_change_is_refused_while_the_lease_is_held);
            case!(claimed_run_agent_change_is_refused_while_the_lease_is_held);
            case!(claimed_run_task_change_is_refused_after_release);
            case!(claimed_run_agent_change_is_refused_after_release);
            case!(claimed_run_ordinary_runs_stay_unclaimed_and_reassignable);
            case!(claimed_run_stale_tokens_stay_fenced);
            case!(claimed_run_projects_are_isolated);
            case!(claimed_run_delete_removes_the_binding_and_keeps_the_counters);
            case!(claimed_run_caught_clock_overflow_restores_everything);
        }
    };
}
suite!(memory_leases_v2, crate::v2_operations::memory_backend);
suite!(file_leases_v2, crate::v2_file::operations_backend);
suite!(sqlite_leases_v2, crate::v2_sqlite::operations_backend);
