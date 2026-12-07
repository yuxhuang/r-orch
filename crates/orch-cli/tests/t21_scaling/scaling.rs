//! Work grows linearly with the number of pairs on representative imports.
use crate::fixture::{self, BASE_PAIRS, Shape};
use crate::linearity::{self, Verdict};

const SIZES: [usize; 3] = [BASE_PAIRS, 2 * BASE_PAIRS, 4 * BASE_PAIRS];

fn assert_scales_linearly(shape: Shape) {
    let guard = fixture::exclusive();
    let mut growing = Vec::new();
    let mut cold = Vec::new();
    let mut sql = Vec::new();
    for pairs in SIZES {
        let project = fixture::project(shape, pairs);
        let run = fixture::import(&project, &guard, &[]);
        assert_eq!(
            (run.exit, run.unfinished),
            (0, false),
            "{shape:?} x{pairs} did not complete: {}",
            run.detail
        );
        assert!(
            project.pointer().exists(),
            "{shape:?} x{pairs}: pointer missing"
        );
        // Elapsed evidence is printed for the receipt and never asserted here.
        eprintln!(
            "T21-EVIDENCE shape={shape:?} pairs={pairs} work={:?} elapsed_ms={}",
            run.work,
            run.elapsed.as_millis()
        );
        growing.push((pairs, run.work.growing()));
        cold.push((pairs, run.work.cold));
        sql.push((pairs, run.work.sql_statements));
    }
    for pair in sql.windows(2) {
        let ((n1, s1), (n2, s2)) = (pair[0], pair[1]);
        assert!(
            s2 * n1 as u64 * 100 <= s1 * n2 as u64 * 112,
            "SQL work grew faster than source: {sql:?}"
        );
    }
    assert!(
        cold.windows(2).all(|pair| pair[0].1 == pair[1].1),
        "spurious cold transitions: {cold:?}"
    );
    assert_eq!(
        linearity::judge(&growing),
        Verdict::Linear,
        "{shape:?}: growing orch-code work (pairs, row visits) = {growing:?}"
    );
    assert!(
        linearity::cold_ok(&cold),
        "{shape:?}: whole-prefix cold transitions (pairs, count) = {cold:?}, \
         must stay <= {} at every size",
        linearity::COLD_TRANSITIONS_MAX
    );
}

#[test]
fn stopped_runs_import_does_linear_work_at_1x_2x_and_4x_pairs() {
    assert_scales_linearly(Shape::StoppedRuns);
}

#[test]
fn completed_history_import_does_linear_work_at_1x_2x_and_4x_pairs() {
    assert_scales_linearly(Shape::Completed);
}

#[test]
fn mixed_import_does_linear_work_at_1x_2x_and_4x_pairs() {
    assert_scales_linearly(Shape::Mixed);
}

#[test]
fn one_task_with_many_stages_compiles_and_checks_only_linear_work() {
    let guard = fixture::exclusive();
    let mut growing = Vec::new();
    for labels in [1024, 2048, 4096] {
        let project = fixture::project(Shape::Completed, 1);
        let path = project
            .source()
            .join(".orchestry/tasks/task_run_t21_00000.yml");
        let mut task: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        task["labels"] = serde_json::json!(
            (0..labels)
                .map(|n| format!("label_{n:05}"))
                .collect::<Vec<_>>()
        );
        std::fs::write(path, serde_json::to_vec(&task).unwrap()).unwrap();
        let run = fixture::import(&project, &guard, &[]);
        assert_eq!((run.exit, run.unfinished), (0, false), "{}", run.detail);
        eprintln!("T21-EVIDENCE task_labels={labels} work={:?}", run.work);
        growing.push((labels, run.work.growing()));
    }
    assert_eq!(
        linearity::judge(&growing),
        Verdict::Linear,
        "staged Task work: {growing:?}"
    );
}
