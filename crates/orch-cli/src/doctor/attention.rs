//! The attention section of `orch doctor` (R84, R131). Inactive: the
//! `doctor.run` reply carries no attention reading, so no command builds one,
//! and what `orch doctor` prints and exits with is unchanged (#876).

use orch_core::store::attention::{AttentionFacts, AttentionKind, MAX_ATTENTION_PAGE, Severity};
use orch_domain::DoctorReport;

use super::{ProjectLine, render_report};
use crate::output::{Color, Icon, Styles};

/// R84: a queue lists at most this many retry deletion reports, and at most
/// [`MAX_ATTENTION_PAGE`] other items, as the engine's walk fills it.
const MAX_LISTED_RETRY_DELETIONS: u64 = 20;

/// One queue as the daemon read it in one snapshot.
#[derive(Debug, Clone)]
pub(crate) struct Queue {
    /// The project whose session read it; empty for the daemon's queue.
    pub(crate) project: String,
    /// UTC milliseconds of the snapshot.
    pub(crate) observed_at: i64,
    pub(crate) open: u64,
    pub(crate) blocking: u64,
    /// Every open retry deletion report, listed or not.
    pub(crate) retry_deletions: u64,
    /// The items to print, in id order. Each queue counts its own ids.
    pub(crate) listed: Vec<(u64, AttentionFacts)>,
}

/// Both queues, or neither.
#[derive(Debug, Clone)]
pub(crate) enum Reading {
    Read { project: Queue, daemon: Queue },
    Unreadable,
}

/// [`render_report`] followed by the attention section, and the status the
/// command exits with. The checks print as they do alone, whatever the queues
/// gave. The status is 1 while a blocking item is open, and when the queues are
/// unreadable: not read, not those of the daemon and the project `trusted`, or
/// at odds with themselves.
pub(crate) fn render_with_attention(
    styles: &Styles,
    report: &DoctorReport,
    project: &ProjectLine,
    trusted: &str,
    reading: &Reading,
) -> (String, u8) {
    let mut out = render_report(styles, report, project);
    let (section, status) = section(styles, trusted, reading).unwrap_or_else(|| unreadable(styles));
    out.push_str(&section);
    (out, status)
}

/// `None` when there is nothing safe to show: the queues were not read, or
/// either fails [`agrees`] or an item's display check.
fn section(styles: &Styles, trusted: &str, reading: &Reading) -> Option<(String, u8)> {
    let Reading::Read { project, daemon } = reading else {
        return None;
    };
    if trusted.is_empty() || !agrees(daemon, "") || !agrees(project, trusted) {
        return None;
    }
    let mut out = String::new();
    for (scope, queue) in [("daemon", daemon), ("project", project)] {
        out.push_str(&render_queue(styles, scope, queue)?);
    }
    out.push('\n');
    Some((out, u8::from(daemon.blocking > 0 || project.blocking > 0)))
}

/// Whether `queue` is the one of `project` and its summary agrees with its
/// items: ids ascending, every fact of that scope, both lists filled to their
/// caps, and every blocker counted.
fn agrees(queue: &Queue, project: &str) -> bool {
    let (mut last, mut reports, mut others, mut blockers) = (0, 0_u64, 0_u64, 0_u64);
    for (id, facts) in &queue.listed {
        // The reading has no open time; the engine checked the facts against it.
        if *id <= last || facts.validate(project, i64::MAX).is_err() {
            return false;
        }
        last = *id;
        if facts.kind() == AttentionKind::RetryDiagnosticDeleted {
            reports += 1;
        } else {
            others += 1;
        }
        blockers += u64::from(facts.severity() == Severity::Blocking);
    }
    let Some(other_open) = queue.open.checked_sub(queue.retry_deletions) else {
        return false;
    };
    queue.project == project
        && queue.observed_at >= 0
        && reports == queue.retry_deletions.min(MAX_LISTED_RETRY_DELETIONS)
        && others == other_open.min(MAX_ATTENTION_PAGE as u64)
        // An item left off the list may block; a report never does.
        && queue
            .blocking
            .checked_sub(blockers)
            .is_some_and(|unlisted| unlisted <= other_open - others)
}

fn render_queue(styles: &Styles, scope: &str, queue: &Queue) -> Option<String> {
    let icon = if queue.blocking > 0 {
        styles.paint(Color::Red, styles.icon(Icon::Failed))
    } else if queue.open > 0 {
        styles.paint(Color::Amber, styles.icon(Icon::Warning))
    } else {
        styles.paint(Color::Green, styles.icon(Icon::Done))
    };
    let summary = styles.dim(&format!(
        " {scope} queue: {} open, {} blocking, {} retry deletion reports · read at UTC ms {}",
        queue.open, queue.blocking, queue.retry_deletions, queue.observed_at
    ));
    let mut out = format!("  {icon}  {:<12}{summary}\n", "attention");
    for (id, facts) in &queue.listed {
        // Both recheck the ids they show (R131).
        let detail = facts.detail().ok()?;
        let remedy = facts.remedy().ok()?;
        out.push_str(&format!(
            "       {scope} #{id}  {}\n         {}\n         {}\n",
            facts.title(),
            styles.dim(&detail),
            styles.dim(remedy),
        ));
    }
    let unlisted = queue.open.saturating_sub(queue.listed.len() as u64);
    if unlisted > 0 {
        out.push_str(&format!("       {unlisted} more open items not listed\n"));
    }
    Some(out)
}

fn unreadable(styles: &Styles) -> (String, u8) {
    let line = format!(
        "  {}  {:<12}{}\n\n",
        styles.paint(Color::Red, styles.icon(Icon::Failed)),
        "attention",
        styles.dim(" unreadable"),
    );
    (line, 1)
}

#[cfg(test)]
mod tests {
    use orch_core::store::attention::{
        DeadlineGate, DiagnosticClass, DiskSubject, RetryDeletionRoute, RetryOperation,
    };
    use orch_domain::{CheckStatus, DoctorCheck};

    use super::*;

    const DAEMON: &str = "";
    const PROJECT: &str = "p1";

    fn report() -> DoctorReport {
        DoctorReport {
            checks: vec![DoctorCheck {
                name: "claude".to_owned(),
                status: CheckStatus::Ok,
                detail: Some("synthetic".to_owned()),
            }],
            adapters_ready: 1,
            adapters_total: 1,
        }
    }

    fn queue(project: &str, open: u64, blocking: u64, listed: Vec<(u64, AttentionFacts)>) -> Queue {
        Queue {
            project: project.to_owned(),
            observed_at: 7,
            open,
            blocking,
            retry_deletions: 0,
            listed,
        }
    }

    fn empty(project: &str) -> Queue {
        queue(project, 0, 0, vec![])
    }

    fn read(project: Queue, daemon: Queue) -> Reading {
        Reading::Read { project, daemon }
    }

    fn disk_floor() -> AttentionFacts {
        AttentionFacts::DiskFloor {
            subject: DiskSubject::DataDirectory,
            free_bytes: 1,
            floor_bytes: 2,
        }
    }

    fn dispatch_off() -> AttentionFacts {
        AttentionFacts::DispatchOffWithWork {
            waiting_tasks: 3,
            oldest_waiting_at: 4,
        }
    }

    fn stranded(run: &str) -> AttentionFacts {
        AttentionFacts::StrandedLease {
            run: run.to_owned(),
            task: "tsk_1".to_owned(),
            lineage: "0123456789abcdef0123456789abcdef".to_owned(),
            epoch: 1,
            task_in_progress: true,
            agent_busy: false,
        }
    }

    fn retry_deleted(n: u64) -> AttentionFacts {
        AttentionFacts::RetryDiagnosticDeleted {
            task: format!("tsk_{n}"),
            route: RetryDeletionRoute::LocalClaim,
            due_at: 0,
            gate: DeadlineGate::Elapsed,
            class: DiagnosticClass::Damaged,
            operation: RetryOperation::Claim {
                run: format!("run_{n}"),
                attempt: 1,
                epoch: 1,
            },
        }
    }

    /// Items with the ids `1..=count`.
    fn items(count: u64, facts: impl Fn(u64) -> AttentionFacts) -> Vec<(u64, AttentionFacts)> {
        (1..=count).map(|id| (id, facts(id))).collect()
    }

    fn warnings(count: u64) -> Vec<(u64, AttentionFacts)> {
        items(count, |n| stranded(&format!("run_{n}")))
    }

    /// A project queue of `total` retry reports that lists `listed` of them.
    fn reports(total: u64, listed: u64) -> Queue {
        let mut queue = queue(PROJECT, total, 0, items(listed, retry_deleted));
        queue.retry_deletions = total;
        queue
    }

    /// The text after the unchanged checks, and the exit status.
    fn section_for(trusted: &str, reading: &Reading) -> (String, u8) {
        let alone = render_report(&Styles::plain(), &report(), &ProjectLine::Omitted);
        let (text, status) = render_with_attention(
            &Styles::plain(),
            &report(),
            &ProjectLine::Omitted,
            trusted,
            reading,
        );
        let section = text.strip_prefix(&alone).expect("the checks come first");
        (section.to_owned(), status)
    }

    fn section_of(reading: &Reading) -> (String, u8) {
        section_for(PROJECT, reading)
    }

    fn assert_unreadable(trusted: &str, reading: &Reading, case: &str) {
        let (section, status) = section_for(trusted, reading);
        assert_eq!(status, 1, "{case}");
        assert_eq!(section, "  ✕  attention    unreadable\n\n", "{case}");
    }

    #[test]
    fn empty_queues_exit_zero() {
        let (section, status) = section_of(&read(empty(PROJECT), empty(DAEMON)));
        assert_eq!(status, 0);
        assert_eq!(
            section,
            "  ✓  attention    daemon queue: 0 open, 0 blocking, 0 retry deletion reports · read at UTC ms 7\n\
             \x20 ✓  attention    project queue: 0 open, 0 blocking, 0 retry deletion reports · read at UTC ms 7\n\n"
        );
    }

    #[test]
    fn warnings_are_listed_with_fixed_text_and_exit_zero() {
        let project = queue(PROJECT, 1, 0, vec![(1, dispatch_off())]);
        let (section, status) = section_of(&read(project, empty(DAEMON)));
        assert_eq!(status, 0);
        assert!(section.ends_with(
            "  ⚠  attention    project queue: 1 open, 0 blocking, 0 retry deletion reports · read at UTC ms 7\n\
             \x20      project #1  Dispatch is off with work waiting\n\
             \x20        Dispatch is off with 3 tasks waiting; the oldest has waited since UTC millisecond 4.\n\
             \x20        Enable dispatch or remove the waiting work.\n\n"
        ), "{section}");
    }

    #[test]
    fn a_blocking_item_exits_one() {
        let daemon = queue(DAEMON, 1, 1, vec![(1, disk_floor())]);
        let (section, status) = section_of(&read(empty(PROJECT), daemon));
        assert_eq!(status, 1, "{section}");
        assert!(section.contains("daemon #1  Free disk space"), "{section}");
        assert!(section.contains("✕  attention"), "{section}");
    }

    #[test]
    fn twenty_of_many_retry_reports_are_listed_and_all_are_counted() {
        let (section, status) = section_of(&read(reports(50, 20), empty(DAEMON)));
        assert_eq!(status, 0, "{section}");
        assert!(section.contains("50 open, 0 blocking, 50 retry deletion reports"));
        assert_eq!(section.matches("project #").count(), 20);
        assert!(
            section.ends_with("       30 more open items not listed\n\n"),
            "{section}"
        );
    }

    #[test]
    fn a_page_of_other_items_is_listed_and_the_rest_are_counted() {
        let page = MAX_ATTENTION_PAGE as u64;
        let project = queue(PROJECT, page + 3, 0, warnings(page));
        let (section, status) = section_of(&read(project, empty(DAEMON)));
        assert_eq!(status, 0);
        assert!(section.ends_with("       3 more open items not listed\n\n"));
    }

    #[test]
    fn unreadable_queues_keep_the_checks_and_exit_one() {
        assert_unreadable(PROJECT, &Reading::Unreadable, "unreadable");
    }

    #[test]
    fn a_reading_of_another_project_is_not_shown() {
        let other = read(queue("p2", 1, 0, warnings(1)), empty(DAEMON));
        assert_unreadable(PROJECT, &other, "a foreign project");
        let swapped = read(empty(DAEMON), empty(DAEMON));
        assert_unreadable(PROJECT, &swapped, "the daemon as the project");
        let doubled = read(empty(PROJECT), empty(PROJECT));
        assert_unreadable(PROJECT, &doubled, "a project as the daemon");
        assert_unreadable(DAEMON, &swapped, "no trusted project");
    }

    #[test]
    fn a_reading_that_disagrees_with_itself_is_not_shown() {
        let project =
            |open, blocking, listed| read(queue(PROJECT, open, blocking, listed), empty(DAEMON));
        let daemon =
            |open, blocking, listed| read(empty(PROJECT), queue(DAEMON, open, blocking, listed));
        let page = MAX_ATTENTION_PAGE as u64;
        let mut descending = warnings(2);
        descending.reverse();
        let mut repeated = warnings(2);
        repeated[1].0 = 1;
        let mut zero = warnings(1);
        zero[0].0 = 0;
        let mut early = empty(PROJECT);
        early.observed_at = -1;
        let mut uncounted = reports(1, 1);
        uncounted.retry_deletions = 0;
        let mut overcounted = queue(PROJECT, 1, 0, warnings(1));
        overcounted.retry_deletions = 2;
        for (case, reading) in [
            (
                "a listed blocker, none counted",
                daemon(1, 0, vec![(1, disk_floor())]),
            ),
            ("a counted blocker, none listed", project(1, 1, warnings(1))),
            (
                "more blockers than open items",
                daemon(1, 2, vec![(1, disk_floor())]),
            ),
            ("more listed than open", project(1, 0, warnings(2))),
            (
                "open items missing from the list",
                project(5, 0, warnings(1)),
            ),
            (
                "a list past its cap",
                project(page + 1, 0, warnings(page + 1)),
            ),
            ("twenty-one reports", read(reports(21, 21), empty(DAEMON))),
            (
                "nineteen of many reports",
                read(reports(50, 19), empty(DAEMON)),
            ),
            (
                "a report not counted as one",
                read(uncounted, empty(DAEMON)),
            ),
            (
                "more reports than open items",
                read(overcounted, empty(DAEMON)),
            ),
            ("descending ids", project(2, 0, descending)),
            ("a repeated id", project(2, 0, repeated)),
            ("id zero", project(1, 0, zero)),
            ("a time before the epoch", read(early, empty(DAEMON))),
            (
                "a daemon fact in a project",
                project(1, 1, vec![(1, disk_floor())]),
            ),
            ("a project fact in the daemon", daemon(1, 0, warnings(1))),
            (
                "an id that is not one",
                project(1, 0, vec![(1, stranded("run\n$(canary)"))]),
            ),
        ] {
            assert_unreadable(PROJECT, &reading, case);
        }
    }
}
