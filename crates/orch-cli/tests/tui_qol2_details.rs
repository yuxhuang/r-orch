//! End to end in tmux: detail views as an operator sees them in a real
//! terminal (AGENTS.md, "TUI end-to-end tests"): the section rail keeps its
//! order while focus moves (R2), the task, goal and agent details' Activity
//! rows have the bottom feed's columns (R1, R12), and their Overview is an
//! aligned label/value block under a `━` title rule, focused and pinned (R6).
//! The new-task wizard's Assignee step filters its agents as you type and
//! cycles their order with `Ctrl+O` (R7, R8), and its final submit refuses an
//! agent another process disabled after it was picked (R7, D7). The goal
//! detail's Tasks section is the Tasks view's table for that goal's tasks,
//! sorted by the same header clicks and `o` `O` `0`.
//!
//! The real `orch` binary runs `orch tui` in a private tmux server over a
//! temp project with one shell agent, `bot`, one unassigned goal, `Launch`,
//! and one cancelled task of that goal whose failed run left four events. The
//! project is initialised with the shell adapter, the goal has no assignee and
//! the task is terminal, so the dashboard has nothing it could dispatch to an
//! AI CLI.

#![cfg(unix)]

#[path = "common/daemon.rs"]
mod daemon;
use daemon::OwnedDir;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt, StoreError, UnitOfWork};
use orch_core::test_support::make_run;
use orch_domain::{Run, RunEvent, RunEventType, RunStatus};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};

/// Long enough for a debug build's first frame on a loaded CI runner.
const DEADLINE: Duration = Duration::from_secs(20);

fn orch_binary() -> PathBuf {
    let mut path = std::env::current_exe().expect("test binary path");
    path.pop();
    if path.ends_with("deps") {
        path.pop();
    }
    path.join("orch")
}

/// tmux from `PATH`. Missing tmux fails the test: an end-to-end check that
/// silently passes where it cannot run proves nothing.
fn tmux_binary() -> PathBuf {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::split_paths(&path)
        .map(|dir| dir.join("tmux"))
        .find(|candidate| candidate.is_file())
        .expect(
            "tmux is required for the TUI end-to-end tests and was not found on PATH \
             (macOS: brew install tmux; Linux: the distro's tmux package)",
        )
}

/// A private tmux server, killed on drop so a failing assertion cannot leave
/// it (and the dashboard in it) running.
struct Tmux {
    bin: PathBuf,
    socket: String,
    home: PathBuf,
    /// The server's socket file, which `kill-server` leaves behind.
    socket_path: Option<PathBuf>,
}

impl Tmux {
    /// `-u`: the screen holds `▍`, `✎` and box rules, and a cleared
    /// environment has no UTF-8 locale for tmux to infer it from.
    fn command(&self) -> Command {
        let mut command = Command::new(&self.bin);
        command
            .env_clear()
            .env("HOME", &self.home)
            .env("PATH", "/usr/bin:/bin")
            .args(["-u", "-L", &self.socket, "-f", "/dev/null"]);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let output = self
            .command()
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("tmux runs");
        assert!(
            output.status.success(),
            "tmux {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn screen(&self) -> String {
        String::from_utf8_lossy(&self.run(&["capture-pane", "-p", "-t", "dash"]).stdout)
            .into_owned()
    }

    /// Poll the screen until `ready` holds, with a bounded deadline.
    #[track_caller]
    fn wait_for(&self, what: &str, ready: impl Fn(&str) -> bool) -> String {
        self.wait_until(what, |s| ready(s).then_some(()).ok_or_else(String::new))
            .0
    }

    /// Poll the screen until `check` passes, with a bounded deadline, and
    /// return the screen it passed on with its value. A frame can be captured
    /// half painted, so a test waits on exactly what it then reads, not on a
    /// weaker sign that the view is up; on timeout the failure carries the
    /// last reason `check` gave.
    #[track_caller]
    fn wait_until<T>(&self, what: &str, check: impl Fn(&str) -> Result<T, String>) -> (String, T) {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let screen = self.screen();
            match check(&screen) {
                Ok(value) => return (screen, value),
                Err(why) => assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {what}: {why}\nscreen:\n{screen}"
                ),
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn keys(&self, keys: &[&str]) {
        let mut args = vec!["send-keys", "-t", "dash"];
        args.extend_from_slice(keys);
        self.run(&args);
    }

    /// An SGR left click (press and release) at a 0-based cell.
    fn click(&self, x: usize, y: usize) {
        for end in ['M', 'm'] {
            let sequence = format!("\x1b[<0;{};{}{end}", x + 1, y + 1);
            let hex: Vec<String> = sequence.bytes().map(|b| format!("{b:02x}")).collect();
            let mut args = vec!["send-keys", "-t", "dash", "-H"];
            args.extend(hex.iter().map(String::as_str));
            self.run(&args);
        }
    }
}

impl Drop for Tmux {
    fn drop(&mut self) {
        let _ = self
            .command()
            .arg("kill-server")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if let Some(path) = &self.socket_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn orch(dir: &Path, args: &[&str]) -> String {
    let mut command = Command::new(orch_binary());
    command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("HOME", dir.join("home"))
        .env("PATH", "/usr/bin:/bin")
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", global_config(dir))
        .env("NO_COLOR", "1");
    daemon::switch_fixture::apply_paths(&mut command, dir);
    daemon::apply_for(dir, &mut command);
    let output = command.output().expect("orch runs");
    assert!(
        output.status.success(),
        "orch {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn global_config(dir: &Path) -> PathBuf {
    dir.join("home").join("global.yml")
}

fn json_id(stdout: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(stdout).expect("--json output");
    value["id"].as_str().expect("an id").to_owned()
}

/// Write to the quiescent project's storage, with no daemon on it. These
/// fixtures need exact timestamps, which client operations stamp with the wall
/// clock, and SQLite storage never reads hand-written `.orchestry` files.
fn seed(
    project: &Path,
    work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
) {
    let id = std::fs::read_to_string(project.join(".orch-project")).expect("fixture pointer");
    let caller = Caller {
        project: id.trim_end_matches('\n').to_owned(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    };
    let data = DataDir::acquire(
        &daemon::native::data_dir(project),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .expect("the stopped project's data directory");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("fixture storage runtime")
        .block_on(async {
            let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
                .expect("fixture storage");
            storage
                .transaction(caller, Lane::Entities, work)
                .await
                .expect("seed the fixture");
            storage.close().await.expect("close the fixture storage");
        });
}

/// `bot`, a goal `Launch`, its cancelled task `Ship it`, and a failed run of
/// the task (the dashboard
/// loads succeeded and failed runs into the feed) whose events are three and
/// a half hours old, so the time column reads a stable `3h`.
fn project() -> OwnedDir {
    let dir = daemon::switch_fixture::ProjectDir::new();
    std::fs::create_dir_all(dir.path().join("home")).expect("home");
    orch(
        dir.path(),
        &["init", "--name", "proj", "--adapter", "shell"],
    );
    // Every command is a daemon client: the daemon runs before the CLI seeds.
    let mut owned = OwnedDir::adopt_switch(dir);
    let agent = json_id(&orch(
        owned.path(),
        &[
            "--json",
            "agent",
            "add",
            "bot",
            "--adapter",
            "shell",
            "--command",
            "true",
        ],
    ));
    let goal = json_id(&orch(owned.path(), &["--json", "goal", "add", "Launch"]));
    let task = json_id(&orch(
        owned.path(),
        &["--json", "task", "add", "Ship it", "--goal-id", &goal],
    ));
    orch(owned.path(), &["task", "cancel", &task]);

    let at = |seconds: i64| {
        (jiff::Timestamp::now() - jiff::SignedDuration::from_mins(210)
            + jiff::SignedDuration::from_secs(seconds))
        .to_string()
    };
    // The run and its events need exact timestamps, so they are written to
    // storage while no daemon owns it; the fresh daemon reads them.
    owned.with_daemon_stopped(|project| {
        let run = Run {
            id: "run_e2e1".into(),
            task_id: task,
            agent_id: agent,
            attempt: 1,
            status: RunStatus::Failed,
            started_at: at(0),
            finished_at: Some(at(60)),
            workspace_path: project.display().to_string(),
            prompt: "p".into(),
            ..make_run()
        };
        let events: Vec<SequencedEvent> = [
            (RunEventType::AgentOutput, "planning the change", 1),
            (RunEventType::FileChanged, "src/lib.rs", 2),
            (RunEventType::Error, "lint failed once", 3),
            (RunEventType::Done, "", 60),
        ]
        .into_iter()
        .zip(1..)
        .map(|((event_type, data, seconds), seq)| SequencedEvent {
            seq,
            event: RunEvent {
                timestamp: at(seconds),
                event_type,
                data: data.into(),
            },
        })
        .collect();
        // Events are appended under a lease, taken and released here.
        let claim = NewLease {
            task: run.task_id.clone(),
            agent: run.agent_id.clone(),
            run: run.id.clone(),
        };
        seed(project, move |unit| {
            unit.create(Entity::Run(Box::new(run)))?;
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&claim, 0)? else {
                return Err(StoreError::StaleEpoch);
            };
            unit.append_events(&claim.run, &lease.lineage, lease.epoch, &events)?;
            unit.release_lease(&claim.task, &lease.lineage, lease.epoch)?;
            Ok(())
        });
    });
    owned
}

fn launch(dir: &Path, socket: String) -> Tmux {
    launch_tui(dir, socket, "tui")
}

/// `orch <subcommand>` in a 120x40 private tmux session over `dir`.
fn launch_tui(dir: &Path, socket: String, subcommand: &str) -> Tmux {
    let mut tmux = Tmux {
        bin: tmux_binary(),
        socket,
        home: dir.join("home"),
        socket_path: None,
    };
    let home = format!("HOME={}", dir.join("home").display());
    let global = format!(
        "ORCHESTRY_GLOBAL_CONFIG_PATH={}",
        global_config(dir).display()
    );
    let cwd = dir.display().to_string();
    let command = format!("'{}' {subcommand}", orch_binary().display());
    let mut args: Vec<String> = [
        "start-server",
        ";",
        "set-option",
        "-g",
        "default-terminal",
        "tmux-256color",
        ";",
        "new-session",
        "-d",
        "-s",
        "dash",
        "-x",
        "120",
        "-y",
        "40",
        "-c",
        &cwd,
        "-e",
        &home,
        "-e",
        &global,
        "-e",
        "PATH=/usr/bin:/bin",
    ]
    .map(String::from)
    .into();
    // Point the dashboard at this project's test daemon.
    for pair in daemon::env_pairs_for(dir) {
        args.extend(["-e".to_owned(), pair]);
    }
    args.push(command);
    tmux.run(&args.iter().map(String::as_str).collect::<Vec<_>>());
    let path = tmux.run(&["display-message", "-p", "-t", "dash", "#{socket_path}"]);
    tmux.socket_path = Some(PathBuf::from(
        String::from_utf8_lossy(&path.stdout).trim().to_string(),
    ));
    tmux
}

/// The detail rail: the row that names the Overview or the Description
/// section. `Err` when no rail is on screen.
fn rail(screen: &str) -> Result<&str, String> {
    screen
        .lines()
        .find(|line| line.contains("Overview │") || line.contains("Description │"))
        .ok_or_else(|| "no detail rail".to_owned())
}

/// The rail's titles, in screen order, without the focus marker or the
/// Activity follow suffix.
fn titles(rail: &str) -> Vec<String> {
    rail.split('│')
        .map(|title| {
            let title = title.trim().trim_start_matches("> ");
            title.split(" · ").next().unwrap_or(title).to_owned()
        })
        .collect()
}

/// The title the rail marks as focused, if any.
fn marker(rail: &str) -> Option<String> {
    rail.split('│')
        .find_map(|title| title.trim().strip_prefix("> "))
        .map(|title| title.split(" · ").next().unwrap_or(title).to_owned())
}

/// The focused title of a fully painted rail: exactly one title is marked.
fn focused(screen: &str) -> Result<String, String> {
    let rail = rail(screen)?;
    expect_eq("focus markers in the rail", rail.matches("> ").count(), 1)?;
    marker(rail).ok_or_else(|| format!("no focus marker: {rail}"))
}

/// The character column `needle` starts at in `line`. Every glyph these
/// screens put left of an Overview label is one cell wide.
fn column(line: &str, needle: &str) -> Option<usize> {
    line.find(needle).map(|byte| line[..byte].chars().count())
}

/// R6: the Overview block on screen. Its `━━━ KIND: title ━` rule sits on
/// the block's left edge; each `(left, right)` label pair shares a row, every
/// left label starts at that edge and every right label in one shared
/// column, which is returned. `Err` names the first part not on screen.
fn overview_columns(screen: &str, title: &str, pairs: &[(&str, &str)]) -> Result<usize, String> {
    let rule = format!("━━━ {title} ━");
    let lines: Vec<&str> = screen.lines().collect();
    let top = lines
        .iter()
        .position(|line| line.contains(&rule))
        .ok_or_else(|| format!("no {rule:?} title rule"))?;
    let edge = column(lines[top], &rule).expect("the rule's line contains it");
    let mut right_column = None;
    for (left, right) in pairs {
        let line = lines[top + 1..]
            .iter()
            .find(|line| column(line, &format!("{left} ")) == Some(edge))
            .ok_or_else(|| format!("no {left:?} label at column {edge}"))?;
        let at = column(line, &format!(" {right} "))
            .ok_or_else(|| format!("no {right:?} beside {left:?}: {line}"))?
            + 1;
        if *right_column.get_or_insert(at) != at {
            return Err(format!("{right:?} out of column: {line}"));
        }
    }
    right_column.ok_or_else(|| "no label pairs to check".to_owned())
}

/// `Ok` when `actual` is `expected`, else what differs.
fn expect_eq<A, E>(what: &str, actual: A, expected: E) -> Result<(), String>
where
    A: PartialEq<E> + std::fmt::Debug,
    E: std::fmt::Debug,
{
    if actual == expected {
        Ok(())
    } else {
        Err(format!("{what}: {actual:?}, expected {expected:?}"))
    }
}

/// `Ok` when `ok` holds, else `why`.
fn expect(ok: bool, why: &str) -> Result<(), String> {
    if ok { Ok(()) } else { Err(why.to_owned()) }
}

#[test]
fn task_detail_rail_keeps_order_and_activity_rows_match_the_feed() {
    let dir = project();
    let tmux = launch(
        dir.path(),
        format!("orch-x2-{}-{}", std::process::id(), line!()),
    );
    tmux.wait_for("the dashboard", |s| s.contains("ORCH"));
    tmux.keys(&["t"]);
    tmux.wait_for("the task row", |s| s.contains("Ship it"));
    tmux.keys(&["Enter"]);
    let ring = ["Overview", "Description", "Activity"];
    let task_pairs = [
        ("status", "assignee"),
        ("priority", "attempts"),
        ("labels", "depends"),
    ];
    // The Activity section joins the rail once the run history has loaded.
    // The focused Overview: Amber labels in two aligned columns (R6).
    let (_, right) = tmux.wait_until("the task detail's rail and Overview", |s| {
        expect_eq("rail titles", titles(rail(s)?), ring)?;
        expect(
            s.contains("status    cancelled"),
            "no `status    cancelled`",
        )?;
        overview_columns(s, "DETAIL: Ship it", &task_pairs)
    });

    // Tab through the sections: the titles never move; only the marker does.
    let (_, mut marked) = tmux.wait_until("the Overview focused", focused);
    while marked != "Activity" {
        tmux.keys(&["Tab"]);
        marked = tmux
            .wait_until("focus to move", |s| {
                expect_eq("rail titles", titles(rail(s)?), ring)?;
                let now = focused(s)?;
                expect(now != marked, "focus has not moved")?;
                Ok(now)
            })
            .1;
    }
    // Pinned above another section: the title rule and the identity row, in
    // the focused block's columns, two rows only. Task Activity keeps the
    // feed's chronology: its live edge is the bottom. Feed columns: accent, a
    // 5-cell time, a 9-cell agent badge, the type icon, the text. The badge
    // and time show once per agent group, and following selects the newest
    // row.
    let feed = [
        format!("▍{:>5}{:<9}│ planning the change", "3h", "bot"),
        format!("▏{:14}✎ src/lib.rs", ""),
        format!("▏{:14}✕ lint failed once", ""),
        format!(">{:14}▶ Completed", ""),
    ];
    tmux.wait_until("the Activity section focused", |s| {
        expect_eq(
            "rail",
            rail(s)?.trim_end(),
            "Overview │ Description │ > Activity · following",
        )?;
        expect_eq(
            "pinned Overview column",
            overview_columns(s, "DETAIL: Ship it", &task_pairs[..1])?,
            right,
        )?;
        expect(!s.contains("priority  "), "the pin is two rows")?;
        expect_eq(
            "footer hint",
            footer_hint(s)?,
            "↑↓ scroll; End follows; Up pauses; Tab panes; Enter expands; F1 help",
        )?;
        expect_eq("Activity rows", activity_rows(s), &feed)
    });

    // At the minimum width the rail drops the title farthest from focus and
    // keeps the rest in order.
    tmux.run(&["resize-window", "-t", "dash", "-x", "40", "-y", "14"]);
    tmux.wait_until("the 40-column rail", |s| {
        expect(
            s.lines()
                .any(|line| line.trim_end() == "Description │ > Activity · following"),
            "no 40-column rail",
        )?;
        expect(s.contains("▶ Completed"), "no `▶ Completed` row")
    });

    tmux.keys(&["q"]);
}

/// The feed-format rows under the focused Activity title, in screen order.
fn activity_rows(screen: &str) -> Vec<String> {
    screen
        .lines()
        .skip_while(|line| !line.contains("> Activity"))
        .skip(1)
        .filter(|line| {
            line.contains(" ▶ ")
                || line.contains(" ✎ ")
                || line.contains(" ✕ ")
                || line.contains("planning")
        })
        .map(|row| row.trim_end().to_owned())
        .collect()
}

/// The footer's follow hint for a newest-first detail Activity pane.
const NEWEST_FIRST_HINT: &str =
    "↑↓ scroll; Home follows; Down pauses; Tab panes; Enter expands; F1 help";

/// The footer's follow hint line, trimmed.
fn footer_hint(screen: &str) -> Result<&str, String> {
    screen
        .lines()
        .find(|line| line.contains("↑↓ scroll;"))
        .map(str::trim)
        .ok_or_else(|| "no follow hint in the footer".to_owned())
}

/// R12: goal and agent details end their rail with Activity, which lists the
/// same events in the feed's row format, newest first, following at the top;
/// moving down pauses, and the title and the footer name Home as the way back.
#[test]
fn goal_and_agent_detail_activity_rows_are_newest_first_in_feed_format() {
    let dir = project();
    let tmux = launch(
        dir.path(),
        format!("orch-x2-{}-{}", std::process::id(), line!()),
    );
    tmux.wait_for("the dashboard", |s| s.contains("ORCH"));
    // Newest first: one bot group, so the time and badge show on the top row,
    // which following selects.
    let newest_first = [
        format!(">{:>5}{:<9}▶ Completed", "3h", "bot"),
        format!("▏{:14}✕ lint failed once", ""),
        format!("▏{:14}✎ src/lib.rs", ""),
        format!("▏{:14}│ planning the change", ""),
    ];
    for (view, row) in [("a", "bot"), ("g", "Launch")] {
        tmux.keys(&[view]);
        tmux.wait_for(row, |s| s.contains(row));
        // Wait for the run history: the feed shows its newest event.
        tmux.wait_for("the feed", |s| s.contains("▶ Completed"));
        tmux.keys(&["Enter"]);
        // R6: the focused Overview block keeps its columns.
        let (title, pairs): (&str, &[(&str, &str)]) = if view == "a" {
            (
                "AGENT: bot",
                &[("status", "adapter"), ("task", "command"), ("runs", "team")],
            )
        } else {
            ("GOAL: Launch", &[("status", "assignee"), ("id", "created")])
        };
        let (_, mut marked) = tmux.wait_until(&format!("{view}: the focused Overview"), |s| {
            overview_columns(s, title, pairs)?;
            let now = focused(s)?;
            expect_eq("focused section", now.as_str(), "Overview")?;
            Ok(now)
        });
        // Tab through the detail sections to Activity, the ring's last entry.
        let mut tabs = 0;
        while marked != "Activity" {
            assert!(tabs < 8, "{view}: no Activity section: {}", tmux.screen());
            tmux.keys(&["Tab"]);
            marked = tmux
                .wait_until(&format!("{view}: focus to move"), |s| {
                    let now = focused(s)?;
                    expect(now != marked, "focus has not moved")?;
                    Ok(now)
                })
                .1;
            tabs += 1;
        }
        // Activity ends the rail; the footer names the same live edge as the
        // pane title.
        tmux.wait_until(&format!("{view}: Activity, newest first"), |s| {
            expect(
                rail(s)?.trim_end().ends_with("│ > Activity · following"),
                "Activity does not end the rail, following",
            )?;
            expect_eq("Activity rows", activity_rows(s), &newest_first)?;
            expect_eq("footer hint", footer_hint(s)?, NEWEST_FIRST_HINT)
        });

        tmux.keys(&["Down"]);
        tmux.wait_until(&format!("{view}: the paused title"), |s| {
            expect(
                s.contains("> Activity · paused · Home follows"),
                "no paused title",
            )?;
            let rows = activity_rows(s);
            expect(
                rows.get(1).is_some_and(|row| row.starts_with('>')),
                "the second row is not selected",
            )?;
            expect_eq("footer hint", footer_hint(s)?, NEWEST_FIRST_HINT)
        });
        tmux.keys(&["Home"]);
        tmux.wait_for("following again", |s| s.contains("> Activity · following"));
        tmux.keys(&["Escape"]);
        tmux.wait_for("the detail closed", |s| !s.contains("Activity · following"));
    }
    tmux.keys(&["q"]);
}

/// Three shell agents and nothing to dispatch: no task exists, and the wizard
/// below is never submitted.
fn picker_project() -> OwnedDir {
    let dir = daemon::switch_fixture::ProjectDir::new();
    std::fs::create_dir_all(dir.path().join("home")).expect("home");
    orch(
        dir.path(),
        &["init", "--name", "proj", "--adapter", "shell"],
    );
    // Every command is a daemon client: the daemon runs before the CLI seeds.
    let owned = OwnedDir::adopt_switch(dir);
    for (name, role) in [
        ("zeta-builder", "Builds the release"),
        ("alpha-ops", "Keeps the lights on"),
        ("mid-reviewer", "Code reviewer"),
    ] {
        orch(
            owned.path(),
            &[
                "agent",
                "add",
                name,
                "--adapter",
                "shell",
                "--command",
                "true",
                "--role",
                role,
            ],
        );
    }
    owned
}

/// The Assignee step's numbered rows, in screen order: every line that
/// names one of the project's agents or the sentinel.
fn picker_rows(screen: &str) -> Vec<String> {
    screen
        .lines()
        .filter(|line| {
            ["Auto-assign", "zeta-builder", "alpha-ops", "mid-reviewer"]
                .iter()
                .any(|name| line.contains(&format!("{name} ─")))
        })
        .map(|line| line.trim().to_owned())
        .collect()
}

/// Type into an agent step's filter one key at a time, waiting for each to
/// show, then until `check` passes on the filtered list. A burst sent in one
/// write only applies its first key on a `Select` step until the next
/// keystroke arrives; that predates the picker and is tracked separately
/// (tsk_kRn060L).
fn type_filter<T>(
    tmux: &Tmux,
    text: &str,
    check: impl Fn(&str) -> Result<T, String>,
) -> (String, T) {
    let mut typed = String::new();
    for ch in text.chars() {
        typed.push(ch);
        tmux.keys(&["-l", &ch.to_string()]);
        let prompt = format!("> {typed}█");
        tmux.wait_for(&prompt, |s| s.contains(&prompt));
    }
    let prompt = format!("> {typed}█");
    tmux.wait_until(&format!("the list filtered by {typed:?}"), |s| {
        expect(s.contains(&prompt), "the filter prompt is gone")?;
        check(s)
    })
}

/// R7, R8: on the new-task wizard's Assignee step, typing narrows the
/// numbered agent list live, `Ctrl+O` cycles the order the hint names, the
/// sentinel stays first, and Esc clears the filter. Checked at 120x40 and
/// again at 80x24.
#[test]
fn wizard_agent_picker_filter_and_order() {
    let dir = picker_project();
    let tmux = launch(
        dir.path(),
        format!("orch-x4-{}-{}", std::process::id(), line!()),
    );
    tmux.wait_for("the dashboard", |s| s.contains("ORCH"));
    tmux.keys(&["t"]);
    tmux.keys(&["n"]);
    tmux.wait_for("the title step", |s| s.contains("Task title"));
    tmux.keys(&["-l", "Ship it"]);
    tmux.keys(&["Enter"]);
    tmux.wait_for("the priority step", |s| s.contains("Priority"));
    tmux.keys(&["Enter"]);
    tmux.wait_until("the assignee step", |s| {
        expect(s.contains("> type to filter"), "no empty filter prompt")?;
        let all = picker_rows(s);
        expect_eq("agent rows", all.len(), 4)?;
        expect(all[0].contains("Auto-assign"), "the sentinel is not first")?;
        expect(
            s.contains("order: Original · Ctrl+O"),
            "no `order: Original · Ctrl+O` hint",
        )
    });

    // Type a fragment of one agent's role: the list narrows to it.
    type_filter(&tmux, "review", |s| {
        let rows = picker_rows(s);
        expect_eq("agent rows", rows.len(), 2)?;
        expect(rows[0].contains("Auto-assign"), "the sentinel is not first")?;
        expect(
            rows[1].contains("mid-reviewer ─ idle · [shell] Code reviewer"),
            "no mid-reviewer row",
        )
    });

    // Esc clears the filter; Ctrl+O orders by name, sentinel still first.
    tmux.keys(&["Escape"]);
    tmux.wait_for("the cleared filter", |s| s.contains("> type to filter"));
    tmux.keys(&["C-o"]);
    tmux.wait_until("the name order", |s| {
        expect(s.contains("order: Name · Ctrl+O"), "no `order: Name` hint")?;
        let rows = picker_rows(s);
        let order = ["Auto-assign", "alpha-ops", "mid-reviewer", "zeta-builder"]
            .iter()
            .map(|name| {
                rows.iter()
                    .position(|row| row.contains(&format!("{name} ─")))
                    .ok_or_else(|| format!("no {name} row"))
            })
            .collect::<Result<Vec<usize>, String>>()?;
        expect_eq("row order", order, [0, 1, 2, 3])?;
        expect(s.contains("Ctrl+O order: Name"), "the footer has no order")
    });

    // The smallest supported size keeps the filter row and its order.
    tmux.run(&["resize-window", "-t", "dash", "-x", "80", "-y", "24"]);
    tmux.wait_for("the 80-column redraw", |s| {
        s.lines().all(|line| line.chars().count() <= 80)
    });
    type_filter(&tmux, "ops", |s| {
        expect(s.contains("order: Name"), "no `order: Name` hint")?;
        let rows = picker_rows(s);
        expect_eq("agent rows", rows.len(), 2)?;
        expect(rows[1].contains("alpha-ops"), "no alpha-ops row")
    });
}

/// R6 / review I1: an Overview value too long for its row wraps onto
/// continuation rows that start at the value column, so nothing is clipped
/// away. `bot` here has 14 skills, about two rows' worth at 120 columns.
#[test]
fn agent_overview_wraps_a_long_skills_list_onto_value_column_rows() {
    let dir = daemon::switch_fixture::ProjectDir::new();
    std::fs::create_dir_all(dir.path().join("home")).expect("home");
    orch(
        dir.path(),
        &["init", "--name", "proj", "--adapter", "shell"],
    );
    // Every command is a daemon client: the daemon runs before the CLI seeds.
    let owned = OwnedDir::adopt_switch(dir);
    let skills: Vec<String> = (0..14).map(|n| format!("skill-number-{n}")).collect();
    orch(
        owned.path(),
        &[
            "agent",
            "add",
            "bot",
            "--adapter",
            "shell",
            "--command",
            "true",
            "--skills",
            &skills.join(","),
        ],
    );
    let tmux = launch(
        owned.path(),
        format!("orch-x3-{}-{}", std::process::id(), line!()),
    );
    tmux.wait_for("the dashboard", |s| s.contains("ORCH"));
    tmux.keys(&["a"]);
    tmux.wait_for("bot", |s| s.contains("bot"));
    tmux.keys(&["Enter"]);
    tmux.wait_until("the wrapped skills rows", |s| {
        expect(s.contains("> Overview"), "no focused Overview")?;
        wrapped_skills(s, &skills)
    });
    tmux.keys(&["q"]);
}

/// The agent Overview's `skills` value, read off `screen`: it starts at the
/// value column right of the `skills` label and wraps onto continuation rows
/// that start at that column too, unclipped, listing `skills` in order on at
/// least two rows.
fn wrapped_skills(screen: &str, skills: &[String]) -> Result<(), String> {
    let lines: Vec<Vec<char>> = screen.lines().map(|l| l.chars().collect()).collect();
    let rule: Vec<char> = "━━━ AGENT: bot ━".chars().collect();
    let find =
        |line: &[char], needle: &[char]| line.windows(needle.len()).position(|w| w == needle);
    let (top, edge) = lines
        .iter()
        .enumerate()
        .find_map(|(y, line)| find(line, &rule).map(|x| (y, x)))
        .ok_or_else(|| "no Overview title rule".to_owned())?;
    let first: Vec<char> = "skill-number-0".chars().collect();
    let (at, column) = lines[top..]
        .iter()
        .enumerate()
        .find_map(|(y, line)| find(line, &first).map(|x| (top + y, x)))
        .ok_or_else(|| "no skill-number-0 under the rule".to_owned())?;
    let label: String = lines[at]
        .get(edge..column)
        .unwrap_or_default()
        .iter()
        .collect();
    expect_eq("the value's label", label.trim_end(), "skills")?;
    let mut shown = Vec::new();
    let mut rows = 0;
    for line in &lines[at..] {
        let indent: String = line.get(edge..column).unwrap_or_default().iter().collect();
        let value: String = line.get(column..).unwrap_or_default().iter().collect();
        // The value ends at the pane's border, if it has one.
        let value = value.split('│').next().unwrap_or_default().trim_end();
        if rows > 0 && (!indent.trim().is_empty() || value.is_empty()) {
            break;
        }
        expect(
            !value.starts_with(' ') && !value.contains('…'),
            &format!("row {rows} does not start at the value column unclipped"),
        )?;
        shown.extend(
            value
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        );
        rows += 1;
    }
    expect(rows >= 2, "14 skills do not wrap onto more than one row")?;
    expect_eq("every skill on screen, in order", shown.as_slice(), skills)
}

/// The project's agents by name, read back through the CLI.
fn agent_ids(dir: &Path) -> std::collections::HashMap<String, String> {
    let list: serde_json::Value =
        serde_json::from_str(&orch(dir, &["--json", "agent", "list"])).expect("--json output");
    list.as_array()
        .expect("an agent array")
        .iter()
        .map(|a| {
            (
                a["name"].as_str().expect("a name").to_owned(),
                a["id"].as_str().expect("an id").to_owned(),
            )
        })
        .collect()
}

fn tasks(dir: &Path) -> Vec<serde_json::Value> {
    let list: serde_json::Value =
        serde_json::from_str(&orch(dir, &["--json", "task", "list"])).expect("--json output");
    list.as_array().expect("a task array").clone()
}

/// R7, D7: the new-task wizard checks its chosen agent against the store at
/// final submit. alpha-ops is picked, then disabled by a separate `orch agent
/// disable` process; the submit writes nothing, says why on screen, and
/// reopens the Assignee step on fresh rows with no row marked chosen.
/// Choosing mid-reviewer then creates exactly one task with the kept
/// description.
#[test]
fn wizard_final_submit_refuses_an_agent_disabled_by_another_process() {
    let dir = picker_project();
    let ids = agent_ids(dir.path());
    let tmux = launch(
        dir.path(),
        format!("orch-r7-{}-{}", std::process::id(), line!()),
    );
    tmux.wait_for("the dashboard", |s| s.contains("ORCH"));
    tmux.keys(&["t"]);
    tmux.keys(&["n"]);
    tmux.wait_for("the title step", |s| s.contains("Task title"));
    tmux.keys(&["-l", "Ship it"]);
    tmux.keys(&["Enter"]);
    tmux.wait_for("the priority step", |s| s.contains("Priority"));
    tmux.keys(&["Enter"]);
    tmux.wait_for("the assignee step", |s| s.contains("> type to filter"));
    type_filter(&tmux, "ops", |s| {
        let rows = picker_rows(s);
        expect_eq("agent rows", rows.len(), 2)?;
        expect(rows[1].contains("alpha-ops"), "no alpha-ops row")
    });
    tmux.keys(&["2"]);
    tmux.wait_for("the description step", |s| {
        s.contains("NEW TASK · Description")
    });
    // One key at a time, as `type_filter` does: this stack predates the
    // input-burst fix, so a burst would only apply its first key.
    let mut typed = String::new();
    for ch in "keep-this".chars() {
        typed.push(ch);
        tmux.keys(&["-l", &ch.to_string()]);
        tmux.wait_for("the description", |s| s.contains(&typed));
    }

    orch(dir.path(), &["agent", "disable", &ids["alpha-ops"]]);
    tmux.keys(&["Tab"]);
    let screen = tmux.wait_for("the refusal", |s| {
        s.contains("Nothing was saved: assignee alpha-ops is disabled")
    });
    assert!(tasks(dir.path()).is_empty(), "nothing written:\n{screen}");
    let rows = picker_rows(&screen);
    assert_eq!(rows.len(), 3, "fresh rows, alpha-ops gone:\n{screen}");
    assert!(
        rows.iter()
            .all(|row| !row.contains("alpha-ops") && !row.starts_with('▸')),
        "no row is marked chosen:\n{screen}"
    );

    type_filter(&tmux, "mid", |s| {
        let rows = picker_rows(s);
        expect_eq("agent rows", rows.len(), 2)?;
        expect(rows[1].contains("mid-reviewer"), "no mid-reviewer row")
    });
    tmux.keys(&["2"]);
    let screen = tmux.wait_for("the kept description", |s| {
        s.contains("NEW TASK · Description") && s.contains("keep-this")
    });
    tmux.keys(&["Tab"]);
    tmux.wait_for("the wizard to close", |s| !s.contains("keep-this"));
    let tasks = tasks(dir.path());
    assert_eq!(tasks.len(), 1, "one write after the correction:\n{screen}");
    assert_eq!(
        tasks[0]["assignee"].as_str(),
        Some(ids["mid-reviewer"].as_str())
    );
    assert_eq!(tasks[0]["description"].as_str(), Some("keep-this"));
    tmux.keys(&["q"]);
}

/// Goal `Launch` with three tasks of distinct priority, title and
/// description (`Alpha build` cancelled), goal `Other` with one task and an
/// ungrouped task. No agent exists and the test daemon's dispatch is off, so
/// nothing can be dispatched.
fn goal_tasks_project() -> OwnedDir {
    let dir = daemon::switch_fixture::ProjectDir::new();
    std::fs::create_dir_all(dir.path().join("home")).expect("home");
    orch(
        dir.path(),
        &["init", "--name", "proj", "--adapter", "shell"],
    );
    // Every command is a daemon client: the daemon runs before the CLI seeds.
    let owned = OwnedDir::adopt_switch(dir);
    let launch = json_id(&orch(owned.path(), &["--json", "goal", "add", "Launch"]));
    let other = json_id(&orch(owned.path(), &["--json", "goal", "add", "Other"]));
    for (title, priority, description) in [
        ("Zulu deploy", "2", "DESC-ZULU"),
        ("Alpha build", "3", "DESC-ALPHA"),
        ("Mike review", "1", "DESC-MIKE"),
    ] {
        let id = json_id(&orch(
            owned.path(),
            &[
                "--json",
                "task",
                "add",
                title,
                "-p",
                priority,
                "-d",
                description,
                "--goal-id",
                &launch,
            ],
        ));
        if title == "Alpha build" {
            orch(owned.path(), &["task", "cancel", &id]);
        }
    }
    orch(
        owned.path(),
        &["task", "add", "Foreign work", "--goal-id", &other],
    );
    orch(owned.path(), &["task", "add", "Loose end"]);
    owned
}

const GOAL_TASKS: [&str; 3] = ["Zulu deploy", "Alpha build", "Mike review"];

/// The goal Tasks section on screen: the row of its header (the one table
/// header with a `PRI` column below the rail; an active `PRI↑` fills its four
/// cells, so no space follows it) and the titles of the rows
/// under it, in screen order.
fn goal_table(screen: &str) -> Result<(usize, &str, Vec<&'static str>), String> {
    let lines: Vec<&str> = screen.lines().collect();
    let rail = lines
        .iter()
        .position(|line| line.contains("Overview │"))
        .ok_or("no detail rail")?;
    let header = (rail..lines.len())
        .find(|y| {
            ["STATUS", "PRI", "TITLE"]
                .iter()
                .all(|l| lines[*y].contains(l))
        })
        .ok_or("no table header under the rail")?;
    let rows = lines[header + 1..]
        .iter()
        .filter_map(|line| GOAL_TASKS.iter().copied().find(|t| line.contains(t)))
        .collect();
    Ok((header, lines[header], rows))
}

/// The title the section's cursor is on.
fn goal_table_cursor(screen: &str) -> Result<&'static str, String> {
    let (header, _, _) = goal_table(screen)?;
    screen
        .lines()
        .skip(header + 1)
        .find(|line| line.starts_with('▸'))
        .and_then(|line| GOAL_TASKS.iter().copied().find(|t| line.contains(t)))
        .ok_or_else(|| "no cursor row in the section".to_owned())
}

/// The goal detail's Tasks section is the Tasks view's table filtered to
/// the goal: same header and row format with no goal column, only the goal's
/// tasks, and one sort shared with the Tasks view, driven from the section
/// by `o` `O` `0` and by a header click that also focuses it. The picked task
/// keeps the cursor across a sort, and Enter expands its description. At
/// 80x24 the section keeps that layout; at the 40x14 minimum it still draws.
#[test]
fn goal_detail_tasks_section_is_the_tasks_table_for_the_goal() {
    let dir = goal_tasks_project();
    let tmux = launch_tui(
        dir.path(),
        format!("orch-gt-{}-{}", std::process::id(), line!()),
        "tui",
    );
    tmux.wait_for("the dashboard", |s| s.contains("ORCH"));
    tmux.keys(&["Left"]);
    tmux.wait_for("the Goals view", |s| {
        s.contains("PROGRESS") && s.contains("Launch")
    });
    // Put the cursor on `Launch` and open it.
    let mut moves = 0;
    while !tmux
        .screen()
        .lines()
        .any(|line| line.starts_with('▸') && line.contains("Launch"))
    {
        assert!(moves < 3, "no Launch row to select: {}", tmux.screen());
        tmux.keys(&["Down"]);
        std::thread::sleep(Duration::from_millis(200));
        moves += 1;
    }
    tmux.keys(&["Enter"]);
    tmux.wait_for("the goal detail", |s| s.contains("GOAL: Launch"));
    let (_, mut marked) = tmux.wait_until("the Overview focused", focused);
    while marked != "Tasks" {
        tmux.keys(&["Tab"]);
        marked = tmux
            .wait_until("focus to move", |s| {
                let now = focused(s)?;
                expect(now != marked, "focus has not moved")?;
                Ok(now)
            })
            .1;
    }

    // The table: the Tasks view's header without GOAL, the goal's three
    // tasks with their status chips and pips, and nothing of another goal.
    tmux.wait_until("the Tasks table", |s| {
        let (_, header, rows) = goal_table(s)?;
        for label in ["STATUS↑", "PRI", "TITLE", "ASSIGNEE", "STARTED", "ELAPSED*"] {
            expect(header.contains(label), &format!("no {label} in {header:?}"))?;
        }
        expect(!header.contains("GOAL"), "a GOAL column in the section")?;
        expect_eq("rows", rows.len(), 3)?;
        // Ties in status keep source order, which is by id: only the
        // cancelled task's place is fixed.
        expect_eq("last row", rows[2], "Alpha build")?;
        expect(
            s.lines()
                .any(|l| l.contains("─ OFF") && l.contains("!   Alpha build")),
            "no cancelled chip and one pip on Alpha build",
        )?;
        expect(
            s.lines()
                .any(|l| l.contains("○ TODO") && l.contains("!!! Mike review")),
            "no todo chip and three pips on Mike review",
        )?;
        expect(
            !s.contains("Foreign work") && !s.contains("Loose end"),
            "a task of another goal or of none",
        )
    });

    // `o`: Status → Priority, ascending; `O` the other way; `0` the default.
    tmux.keys(&["o"]);
    tmux.wait_until("o sorts by priority", |s| {
        let (_, header, rows) = goal_table(s)?;
        expect(header.contains("PRI↑"), "no PRI↑")?;
        expect_eq("rows", rows, ["Mike review", "Zulu deploy", "Alpha build"])
    });
    tmux.keys(&["O"]);
    tmux.wait_until("O reverses it", |s| {
        let (_, header, rows) = goal_table(s)?;
        expect(header.contains("PRI↓"), "no PRI↓")?;
        expect_eq("rows", rows, ["Alpha build", "Zulu deploy", "Mike review"])
    });
    tmux.keys(&["0"]);
    tmux.wait_until("0 restores the default", |s| {
        let (_, header, rows) = goal_table(s)?;
        expect(header.contains("STATUS↑"), "no STATUS↑")?;
        expect_eq("last row", rows.get(2).copied(), Some("Alpha build"))
    });

    // Give the list keyboard focus by clicking the goal's own row (the
    // section stays on screen, unfocused), then click the section's TITLE
    // header: the click focuses the section and sorts by title.
    let (_, (row_y, row_x)) = tmux.wait_until("the Launch row", |s| {
        s.lines()
            .enumerate()
            .find(|(_, l)| l.starts_with('▸') && l.contains("Launch"))
            .and_then(|(y, l)| column(l, "Launch").map(|x| (y, x)))
            .ok_or_else(|| "no selected Launch row".to_owned())
    });
    tmux.click(row_x, row_y);
    tmux.wait_until("the list focused, Tasks still shown", |s| {
        let rail = rail(s)?;
        expect(
            !rail.contains("> "),
            &format!("a section is focused: {rail}"),
        )?;
        goal_table(s).map(|_| ())
    });
    let (_, (y, x)) = tmux.wait_until("the header to click", |s| {
        let (y, header, _) = goal_table(s)?;
        let x = column(header, "TITLE").ok_or("no TITLE")?;
        Ok((y, x))
    });
    tmux.click(x, y);
    tmux.wait_until("the header click sorts by title", |s| {
        expect_eq("focused section", focused(s)?.as_str(), "Tasks")?;
        let (_, header, rows) = goal_table(s)?;
        expect(header.contains("TITLE↑"), "no TITLE↑")?;
        expect_eq("rows", rows, ["Alpha build", "Mike review", "Zulu deploy"])
    });

    // Pick the third row, reverse: the cursor stays on its task, and Enter
    // expands that task's description.
    tmux.keys(&["Down"]);
    tmux.keys(&["Down"]);
    tmux.wait_until("the third row picked", |s| {
        expect_eq("cursor", goal_table_cursor(s)?, "Zulu deploy")
    });
    tmux.keys(&["O"]);
    tmux.wait_until("the pick follows its task", |s| {
        let (_, header, rows) = goal_table(s)?;
        expect(header.contains("TITLE↓"), "no TITLE↓")?;
        expect_eq("rows", rows, ["Zulu deploy", "Mike review", "Alpha build"])?;
        expect_eq("cursor", goal_table_cursor(s)?, "Zulu deploy")
    });

    // 80x24: the same table, still without GOAL, still on its task.
    tmux.run(&["resize-window", "-t", "dash", "-x", "80", "-y", "24"]);
    tmux.wait_until("the 80x24 table", |s| {
        expect(s.lines().all(|l| l.chars().count() <= 80), "a line past 80")?;
        let (_, header, rows) = goal_table(s)?;
        expect(
            header.contains("TITLE↓") && header.contains("PRI"),
            "no header",
        )?;
        expect(!header.contains("GOAL"), "a GOAL column at 80")?;
        expect_eq("first row", rows.first().copied(), Some("Zulu deploy"))?;
        expect_eq("cursor", goal_table_cursor(s)?, "Zulu deploy")
    });
    tmux.keys(&["Enter"]);
    tmux.wait_for("Zulu deploy's description", |s| s.contains("DESC-ZULU"));
    tmux.keys(&["Escape"]);
    tmux.wait_for("the viewer closed", |s| !s.contains("DESC-ZULU"));

    // The 40x14 minimum still draws a dashboard, and going back to 120x40
    // restores the table on the same pick.
    tmux.run(&["resize-window", "-t", "dash", "-x", "40", "-y", "14"]);
    tmux.wait_for("the 40x14 dashboard", |s| {
        s.contains("ORCH") && s.lines().all(|l| l.chars().count() <= 40)
    });
    tmux.run(&["resize-window", "-t", "dash", "-x", "120", "-y", "40"]);
    tmux.wait_until("the table again", |s| {
        let (_, _, rows) = goal_table(s)?;
        expect_eq("rows", rows, ["Zulu deploy", "Mike review", "Alpha build"])?;
        expect_eq("cursor", goal_table_cursor(s)?, "Zulu deploy")
    });

    // The Tasks view shows the same sort the section set.
    tmux.keys(&["Escape"]);
    tmux.wait_for("the detail closed", |s| !s.contains("GOAL: Launch"));
    tmux.keys(&["Right"]);
    tmux.wait_for("the Tasks view, sorted by title descending", |s| {
        s.lines()
            .any(|l| l.contains("TITLE↓") && l.contains("GOAL") && l.contains("PRI"))
    });
    tmux.keys(&["q"]);
}
