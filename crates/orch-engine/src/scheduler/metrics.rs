//! R57: the duration of a scheduler tick and the open tasks by status.
//!
//! Inactive. [`TickRecorder`] wraps a [`Scheduler`] call and keeps the last
//! tick's [`TickSample`]; nothing in the production tick, the daemon or
//! `metrics.get` uses it yet, and it fixes no name or shape on the wire. The
//! metric names of O9 (`scheduler_tick_seconds`, `scheduler_open_tasks`) belong
//! to the transport that later reads the sample.
//!
//! The recorder is a bystander. It hands the view to the scheduler unchanged and
//! returns the scheduler's [`Decision`] as it came, so the scheduler stays a
//! pure read of the view and its order stays its own. The duration is the time
//! of [`Scheduler::decide`] on a monotonic clock, read twice; the view's
//! wall-clock `now_ms` is never used for it, since the wall clock can step.
//! The counts are taken after that call, from the view's tasks, so counting
//! does not lengthen the tick it reports.
//!
//! A sample holds one tick and replaces the one before it: nothing carries over,
//! so an empty tick reports zero for every open status.

use std::sync::Arc;
use std::time::{Duration, Instant};

use orch_core::scheduler::{Decision, Request, SchedTask, Scheduler, SchedulerView};
use orch_domain::{TaskStatus, is_terminal};

mod selection;

/// A clock that only moves forward, read as the time since a fixed origin that
/// the caller does not see. Only the difference of two readings means anything.
pub trait MonotonicClock: Send + Sync {
    fn now(&self) -> Duration;
}

/// The operating system's monotonic clock, with its origin at construction.
#[derive(Debug, Clone, Copy)]
pub struct SystemMonotonic {
    origin: Instant,
}

impl SystemMonotonic {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemMonotonic {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for SystemMonotonic {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }
}

/// Open tasks by status: every status that is not terminal, in the order of
/// [`TaskStatus::ALL`], each with its count (zero when there is none). The set
/// of statuses comes from the domain's own definition of terminal, so a status
/// added there is counted here without a change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenTasks(Vec<(TaskStatus, u64)>);

impl OpenTasks {
    /// The count over a tick's complete task list. A task that is `done`,
    /// `failed` or `cancelled` is not open and is not counted.
    pub fn count(tasks: &[SchedTask]) -> Self {
        let mut counts: Vec<(TaskStatus, u64)> = TaskStatus::ALL
            .into_iter()
            .filter(|status| !is_terminal(*status))
            .map(|status| (status, 0))
            .collect();
        for task in tasks {
            if let Some((_, n)) = counts
                .iter_mut()
                .find(|(status, _)| *status == task.task.status)
            {
                *n += 1;
            }
        }
        Self(counts)
    }

    /// The open tasks with this status; zero for a status that is not open.
    pub fn get(&self, status: TaskStatus) -> u64 {
        self.0
            .iter()
            .find(|(open, _)| *open == status)
            .map_or(0, |(_, n)| *n)
    }

    /// Every open status with its count, in the order of [`TaskStatus::ALL`].
    pub fn iter(&self) -> impl Iterator<Item = (TaskStatus, u64)> + '_ {
        self.0.iter().copied()
    }

    /// All open tasks.
    pub fn total(&self) -> u64 {
        self.0.iter().map(|(_, n)| *n).sum()
    }
}

/// What one tick measured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickSample {
    /// Monotonic time spent in the scheduler's decision.
    pub duration: Duration,
    /// Open tasks by status in the tick's input.
    pub open_tasks: OpenTasks,
}

/// Runs a scheduler's tick and records its [`TickSample`].
#[derive(Debug)]
pub struct TickRecorder<C> {
    clock: Arc<C>,
    last: Option<TickSample>,
}

impl<C: MonotonicClock> TickRecorder<C> {
    pub fn new(clock: C) -> Self {
        Self {
            clock: Arc::new(clock),
            last: None,
        }
    }

    /// Ask the scheduler to decide and, for a tick, record it. The decision is
    /// the scheduler's, untouched. A launch of one task (`orch run`) is not a
    /// tick: it is decided the same way and leaves the last sample as it was.
    pub fn decide<S: Scheduler + ?Sized>(
        &mut self,
        scheduler: &S,
        view: &SchedulerView,
    ) -> Decision {
        if view.request != Request::Tick {
            return scheduler.decide(view);
        }
        let start = self.clock.now();
        let decision = scheduler.decide(view);
        // A clock that stepped back (it must not) reads as no time, not a panic.
        let duration = self.clock.now().saturating_sub(start);
        self.last = Some(TickSample {
            duration,
            open_tasks: OpenTasks::count(&view.tasks),
        });
        decision
    }

    /// The last tick, or `None` before the first.
    pub fn last(&self) -> Option<&TickSample> {
        self.last.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, VecDeque};
    use std::sync::Mutex;

    use orch_core::scheduler::{SchedAgent, SchedTask};
    use orch_core::test_support::{make_agent, make_task};
    use orch_domain::{Agent, Task};

    use super::*;
    use crate::scheduler::LegacyScheduler;

    /// A clock that returns the readings it was given, in order, and fails the
    /// test when asked for one more or one fewer than a tick reads.
    struct Scripted(Mutex<VecDeque<Duration>>);

    impl Scripted {
        fn new(readings_ms: &[u64]) -> Self {
            Self(Mutex::new(
                readings_ms
                    .iter()
                    .map(|ms| Duration::from_millis(*ms))
                    .collect(),
            ))
        }

        fn unread(&self) -> usize {
            self.0.lock().unwrap().len()
        }
    }

    impl MonotonicClock for &Scripted {
        fn now(&self) -> Duration {
            self.0
                .lock()
                .unwrap()
                .pop_front()
                .expect("the tick read the clock more often than scripted")
        }
    }

    /// One piece of state that the clock and the scheduler share, and a log of
    /// who touched it. A scripted clock cannot tell a read before the decision
    /// from one after it; here only a read taken after the decision sees the
    /// time the decision took.
    struct Witness(Mutex<(Duration, Vec<Touch>)>);

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Touch {
        Read(Duration),
        Decide,
    }

    impl Witness {
        fn at(ms: u64) -> Self {
            Self(Mutex::new((Duration::from_millis(ms), Vec::new())))
        }

        fn log(&self) -> Vec<Touch> {
            self.0.lock().unwrap().1.clone()
        }
    }

    impl MonotonicClock for &Witness {
        fn now(&self) -> Duration {
            let mut state = self.0.lock().unwrap();
            let now = state.0;
            state.1.push(Touch::Read(now));
            now
        }
    }

    /// A scheduler that decides nothing and spends `cost` of the witness's
    /// time doing it, so the time a tick reports can only come from the clock
    /// being read on both sides of this call.
    struct Spending<'a> {
        witness: &'a Witness,
        cost: Duration,
    }

    impl Scheduler for Spending<'_> {
        fn decide(&self, _view: &SchedulerView) -> Decision {
            let mut state = self.witness.0.lock().unwrap();
            state.1.push(Touch::Decide);
            state.0 += self.cost;
            Decision::default()
        }
    }

    /// One tick over `tasks` that costs 25 ms: the clock is read, the
    /// scheduler decides, the clock is read, in that order and no other.
    fn assert_the_clock_brackets_the_decision(tasks: Vec<SchedTask>) -> TickSample {
        let witness = Witness::at(1_000);
        let scheduler = Spending {
            witness: &witness,
            cost: Duration::from_millis(25),
        };
        let mut recorder = TickRecorder::new(&witness);
        recorder.decide(&scheduler, &tick(tasks));
        assert_eq!(
            witness.log(),
            [
                Touch::Read(Duration::from_millis(1_000)),
                Touch::Decide,
                Touch::Read(Duration::from_millis(1_025)),
            ],
            "one read before the decision, one after, none elsewhere"
        );
        let sample = recorder.last().unwrap().clone();
        assert_eq!(sample.duration, Duration::from_millis(25));
        sample
    }

    fn task(id: &str, status: TaskStatus) -> SchedTask {
        SchedTask {
            ordinal: 0,
            task: Task {
                id: id.into(),
                status,
                ..make_task()
            },
        }
    }

    fn view(request: Request, tasks: Vec<SchedTask>, agents: Vec<Agent>) -> SchedulerView {
        SchedulerView {
            request,
            now_ms: 1_000_000,
            tasks: tasks
                .into_iter()
                .enumerate()
                .map(|(n, t)| SchedTask {
                    ordinal: n as u64,
                    ..t
                })
                .collect(),
            agents: agents
                .into_iter()
                .enumerate()
                .map(|(n, agent)| SchedAgent {
                    ordinal: n as u64,
                    agent,
                })
                .collect(),
            leases: Vec::new(),
            retries: Vec::new(),
            paused_goals: BTreeSet::new(),
            controller: None,
            max_local_runs: 8,
        }
    }

    fn tick(tasks: Vec<SchedTask>) -> SchedulerView {
        view(Request::Tick, tasks, Vec::new())
    }

    fn counts(sample: &TickSample) -> Vec<(TaskStatus, u64)> {
        sample.open_tasks.iter().collect()
    }

    #[test]
    fn duration_is_the_monotonic_time_of_the_decision() {
        let clock = Scripted::new(&[1_000, 1_025]);
        let mut recorder = TickRecorder::new(&clock);
        assert!(recorder.last().is_none());
        recorder.decide(&LegacyScheduler, &tick(Vec::new()));
        assert_eq!(recorder.last().unwrap().duration, Duration::from_millis(25));
        assert_eq!(clock.unread(), 0, "a tick reads the clock exactly twice");
    }

    #[test]
    fn the_clock_is_read_before_and_after_the_decision() {
        let sample = assert_the_clock_brackets_the_decision(vec![
            task("a", TaskStatus::Todo),
            task("b", TaskStatus::Review),
        ]);
        assert_eq!(sample.open_tasks.total(), 2);
    }

    #[test]
    fn an_empty_tick_still_brackets_the_decision() {
        let sample = assert_the_clock_brackets_the_decision(Vec::new());
        assert_eq!(sample.open_tasks.total(), 0);
    }

    #[test]
    fn duration_ignores_the_views_wall_clock() {
        let clock = Scripted::new(&[7, 9]);
        let mut recorder = TickRecorder::new(&clock);
        let mut input = tick(Vec::new());
        input.now_ms = i64::MIN;
        recorder.decide(&LegacyScheduler, &input);
        assert_eq!(recorder.last().unwrap().duration, Duration::from_millis(2));
    }

    #[test]
    fn a_clock_that_steps_back_reads_as_no_time() {
        let clock = Scripted::new(&[50, 40]);
        let mut recorder = TickRecorder::new(&clock);
        recorder.decide(&LegacyScheduler, &tick(Vec::new()));
        assert_eq!(recorder.last().unwrap().duration, Duration::ZERO);
    }

    #[test]
    fn the_system_clock_never_reads_earlier() {
        let clock = SystemMonotonic::new();
        let first = clock.now();
        let second = clock.now();
        assert!(second >= first);
    }

    #[test]
    fn open_tasks_are_counted_by_every_domain_status_exactly() {
        let mut tasks = Vec::new();
        for (status, n) in [
            (TaskStatus::Todo, 3),
            (TaskStatus::InProgress, 2),
            (TaskStatus::Retrying, 1),
            (TaskStatus::Review, 4),
            (TaskStatus::Done, 5),
            (TaskStatus::Failed, 6),
            (TaskStatus::Cancelled, 7),
        ] {
            for i in 0..n {
                tasks.push(task(&format!("{status}-{i}"), status));
            }
        }
        let clock = Scripted::new(&[0, 0]);
        let mut recorder = TickRecorder::new(&clock);
        recorder.decide(&LegacyScheduler, &tick(tasks));
        let sample = recorder.last().unwrap();
        assert_eq!(
            counts(sample),
            vec![
                (TaskStatus::Todo, 3),
                (TaskStatus::InProgress, 2),
                (TaskStatus::Retrying, 1),
                (TaskStatus::Review, 4),
            ]
        );
        assert_eq!(sample.open_tasks.total(), 10);
        assert_eq!(sample.open_tasks.get(TaskStatus::Done), 0);
        assert_eq!(sample.open_tasks.get(TaskStatus::Review), 4);
    }

    #[test]
    fn the_open_set_is_the_domains_non_terminal_statuses() {
        let every_status: Vec<SchedTask> = TaskStatus::ALL
            .into_iter()
            .map(|status| task(status.as_str(), status))
            .collect();
        let open = OpenTasks::count(&every_status);
        let expected: Vec<(TaskStatus, u64)> = TaskStatus::ALL
            .into_iter()
            .filter(|status| !is_terminal(*status))
            .map(|status| (status, 1))
            .collect();
        assert_eq!(open.iter().collect::<Vec<_>>(), expected);
        assert_eq!(open.total(), expected.len() as u64);
    }

    #[test]
    fn what_holds_a_task_back_does_not_change_its_count() {
        // Status alone counts: an approval wait, a dependency and a lease keep
        // the task `todo` and open.
        let mut approval = task("approval", TaskStatus::Todo);
        approval.task.labels = vec![orch_domain::AWAITING_APPROVAL_LABEL.to_owned()];
        let mut blocked = task("blocked", TaskStatus::Todo);
        blocked.task.depends_on = vec!["missing".to_owned()];
        let clock = Scripted::new(&[0, 0]);
        let mut recorder = TickRecorder::new(&clock);
        recorder.decide(&LegacyScheduler, &tick(vec![approval, blocked]));
        assert_eq!(recorder.last().unwrap().open_tasks.get(TaskStatus::Todo), 2);
    }

    #[test]
    fn an_empty_tick_reports_zero_for_every_open_status() {
        let clock = Scripted::new(&[5, 5]);
        let mut recorder = TickRecorder::new(&clock);
        recorder.decide(&LegacyScheduler, &tick(Vec::new()));
        let sample = recorder.last().unwrap();
        assert_eq!(
            counts(sample),
            vec![
                (TaskStatus::Todo, 0),
                (TaskStatus::InProgress, 0),
                (TaskStatus::Retrying, 0),
                (TaskStatus::Review, 0),
            ]
        );
        assert_eq!(sample.duration, Duration::ZERO);
    }

    #[test]
    fn a_tick_replaces_the_one_before_it() {
        let clock = Scripted::new(&[0, 40, 100, 105, 200, 230]);
        let mut recorder = TickRecorder::new(&clock);

        recorder.decide(
            &LegacyScheduler,
            &tick(vec![
                task("a", TaskStatus::Todo),
                task("b", TaskStatus::Todo),
                task("c", TaskStatus::Review),
            ]),
        );
        let first = recorder.last().unwrap().clone();
        assert_eq!(first.duration, Duration::from_millis(40));
        assert_eq!(first.open_tasks.get(TaskStatus::Todo), 2);

        // Empty: nothing of the first tick is left, in the counts or the time.
        recorder.decide(&LegacyScheduler, &tick(Vec::new()));
        let second = recorder.last().unwrap();
        assert_eq!(second.duration, Duration::from_millis(5));
        assert_eq!(second.open_tasks.total(), 0);

        // And the same input as the first gives the first's counts again.
        recorder.decide(
            &LegacyScheduler,
            &tick(vec![
                task("a", TaskStatus::InProgress),
                task("z", TaskStatus::Done),
            ]),
        );
        let third = recorder.last().unwrap();
        assert_eq!(third.duration, Duration::from_millis(30));
        assert_eq!(
            counts(third),
            vec![
                (TaskStatus::Todo, 0),
                (TaskStatus::InProgress, 1),
                (TaskStatus::Retrying, 0),
                (TaskStatus::Review, 0),
            ]
        );
        assert_eq!(clock.unread(), 0);
    }

    #[test]
    fn recording_leaves_the_decision_and_the_view_as_they_were() {
        let tasks = vec![
            task("t1", TaskStatus::Todo),
            task("t2", TaskStatus::Todo),
            task("t3", TaskStatus::InProgress),
        ];
        let agents = vec![
            Agent {
                id: "a1".into(),
                name: "a1".into(),
                ..make_agent()
            },
            Agent {
                id: "a2".into(),
                name: "a2".into(),
                ..make_agent()
            },
        ];
        let input = view(Request::Tick, tasks, agents);
        let before = input.clone();
        let direct = LegacyScheduler.decide(&input);
        assert!(
            !direct.assignments.is_empty(),
            "the vector must decide something"
        );

        let clock = Scripted::new(&[0, 1]);
        let mut recorder = TickRecorder::new(&clock);
        let recorded = recorder.decide(&LegacyScheduler, &input);
        assert_eq!(recorded, direct);
        assert_eq!(input, before);
    }

    #[test]
    fn a_launch_is_decided_and_not_recorded() {
        let clock = Scripted::new(&[0, 10]);
        let mut recorder = TickRecorder::new(&clock);
        recorder.decide(&LegacyScheduler, &tick(vec![task("a", TaskStatus::Todo)]));
        let sample = recorder.last().unwrap().clone();

        let launch = view(
            Request::Launch {
                task_id: "a".into(),
                override_retry_wait: false,
            },
            vec![task("a", TaskStatus::Todo), task("b", TaskStatus::Review)],
            vec![Agent {
                id: "a1".into(),
                name: "a1".into(),
                ..make_agent()
            }],
        );
        let decision = recorder.decide(&LegacyScheduler, &launch);
        assert_eq!(decision, LegacyScheduler.decide(&launch));
        assert_eq!(recorder.last(), Some(&sample));
        assert_eq!(clock.unread(), 0, "a launch does not read the clock");
    }
}
