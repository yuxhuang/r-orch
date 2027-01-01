//! The application: state plus a backend plus a clock.
//!
//! Owns everything that *acts* — event ingestion, refresh, the soft-delete
//! sweep, notifications and wizard submission.
//!
//! State is read when the daemon says it changed, never on a timer: the
//! backend's pushed [`Observation`]s mark the views they touch dirty
//! ([`crate::refresh`]), a 150 ms debounce collapses a burst into one read
//! per view. Runs/State timing re-reads have a minimum interval with a trailing
//! read; a resync reads every view before the next frame is drawn.
//! A frame otherwise drains memory only. Key dispatch lives in
//! [`crate::keys`] and command execution in [`crate::commands`], both as
//! `impl` blocks on this type.

use orch_domain::{Agent, Goal, GoalStatus, OrchestratorEvent, Task, TaskStatus, TuiPaletteName};
use ratatui::crossterm::event::{Event, KeyCode, KeyEventKind, KeyModifiers, MouseEventKind};

use crate::backend::{
    ClipboardPaste, HistoryEntry, ModelCatalog, Observation, ObservedStore, TuiBackend,
};
use crate::clock::{Clock, SystemClock};
use crate::format::parse_timestamp_ms;
use crate::messages::{
    ANIM_TICK_MS, MESSAGE_BATCH_MS, MsgType, PendingMessage, REFRESH_DEBOUNCE_MS, format,
    format_event,
};
use crate::onboarding::{COMPLETED_DISMISS_MS, OnboardingStep};
use crate::refresh::{Freshness, TIMINGS_REFRESH_INTERVAL_SECS, View, ViewSet};
use crate::state::{
    AppState, DetailPanel, EntityType, InputMode, PendingDeletion, TabFlash, ToastKind, ViewId,
};
use crate::theme::{Palette, Token};
use crate::wizard::engine::{Choice, RefusedAgent, Values, WizardKind, WizardStep};
use crate::wizard::session::{DraftKey, LeaveIntent, SubmitOutcome, WizardDraft};
use crate::wizard::{Wizard, configs};

/// A broadcast waiting for its confirming second Enter (design-v2 §3.4.4).
///
/// Keyed to the command-bar text **and** to the bar's edit generation, so the
/// arm belongs to one edit state rather than to a string: a backspace and
/// retype, an `↑` recall of the identical command, or any other path that
/// rewrites the bar all land on a new generation and have to arm again. The
/// text alone was not enough — the arm outlived the bar itself through the
/// mouse `✕` (gate S2, frontend F2, QA info 8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BroadcastArm {
    /// The `/msg` tail the arm was created for, byte for byte.
    pub tail: String,
    /// `TextInput::generation` at the moment of arming.
    pub generation: u64,
}

/// A retry press belongs to the reconnect gesture until this much silence.
/// At exactly the boundary it acts normally; held presses restart the window.
const RETRY_GESTURE_SILENCE_MS: i64 = 1_000;

pub struct App<B: TuiBackend, C: Clock = SystemClock> {
    pub state: AppState,
    pub backend: B,
    pub clock: C,
    pub model_catalog: ModelCatalog,
    /// Message batch window; `0` flushes synchronously.
    pub batch_ms: i64,
    /// Set by `cmd_msg` on a refusal or when a broadcast arms: the Enter
    /// handler then restores command mode with the text intact instead of
    /// clearing it. Cleared unconditionally once honoured.
    pub retain_command_bar: bool,
    /// The pending broadcast confirmation, if any.
    pub armed_broadcast: Option<BroadcastArm>,
    /// `TextInput::generation` of the command bar as the running command was
    /// submitted — the stamp [`BroadcastArm`] is keyed to. `0` for a command
    /// that did not come from the bar at all (`execute_command` directly,
    /// which no interactive path uses).
    pub(crate) submitted_generation: u64,
    last_anim_at: i64,
    /// Transient input ownership, never part of retained view intent.
    last_retry_press_ms: Option<i64>,
    /// Which cached views a pushed change has made stale, and the commit
    /// ordinal each was last read at.
    freshness: Freshness,
    /// A resync arrived: every view is read before the next frame.
    resync_pending: bool,
    /// A Runs/State invalidation waiting for its bounded, trailing timing read.
    run_timings_refresh_at: Option<i64>,
    /// Tasks/Goals made timings dirty: later output invalidations must not
    /// defer the read already owed at the ordinary debounce.
    timings_debounce_pending: bool,
    /// Last timing re-read attempt. Bootstrap is not a re-read; the first
    /// pushed change retains the ordinary debounce.
    last_timing_refresh_at: Option<i64>,
    /// The last failure shown per view, so a repeated one is not repeated.
    read_errors: Vec<(View, String)>,
}

impl<B: TuiBackend, C: Clock> App<B, C> {
    pub fn new(mut backend: B, clock: C) -> Self {
        let context = backend.context();
        let mut state = AppState {
            project_name: context.project_name,
            version: context.version,
            default_adapter: context.default_adapter,
            palette: Palette::new(context.initial_palette),
            notifications: context.initial_notifications,
            max_concurrent: context.initial_max_concurrent,
            prompt_mode: context.initial_prompt_mode,
            watch_active: context.initial_watch_active,
            observer_mode: context.observer_mode,
            activity_filter: crate::messages::preset_types(&context.initial_activity_filter),
            ..AppState::default()
        };
        state.log_type_filter = crate::messages::preset_types("all");

        // The bootstrap: one read per view, each remembered with the commit
        // ordinal it observed so a push the read already saw is not read
        // again (brief D3). A failed read leaves its view stale.
        let mut freshness = Freshness::default();
        let mut bootstrap_errors = Vec::new();
        let mut note =
            |freshness: &mut Freshness, backend: &B, view: View, error: Option<&String>| {
                if let Some(error) = error {
                    freshness.read_failed(view);
                    bootstrap_errors.push((view, error.clone()));
                } else {
                    freshness.read_ok(view, backend.last_read_seq());
                }
            };
        let tasks = backend.refresh_tasks();
        note(&mut freshness, &backend, View::Tasks, tasks.as_ref().err());
        state.tasks = tasks.unwrap_or_default();
        let agents = backend.refresh_agents();
        note(
            &mut freshness,
            &backend,
            View::Agents,
            agents.as_ref().err(),
        );
        state.agents = agents.unwrap_or_default();
        let peer = backend.peer_status();
        note(&mut freshness, &backend, View::Peer, peer.as_ref().err());
        state.peer_status = peer.unwrap_or_default();
        let goals = backend.refresh_goals();
        note(&mut freshness, &backend, View::Goals, goals.as_ref().err());
        state.goals = goals.unwrap_or_default();
        let teams = backend.list_teams();
        note(&mut freshness, &backend, View::Teams, teams.as_ref().err());
        state.teams = teams.unwrap_or_default();
        let orch_state = backend.refresh_state();
        note(
            &mut freshness,
            &backend,
            View::State,
            orch_state.as_ref().err(),
        );
        if let Ok(orch_state) = orch_state {
            state.orch_state = orch_state;
        }
        // The prompt mode and the dispatch switch came with the launch
        // context; their next read is the next config / state change.
        state.onboarding = OnboardingStep::initial(&state.orch_state, state.tasks.len());

        let now = clock.now_ms();
        // The first frame shows timings too; the sort clock starts here.
        let timing =
            backend.refresh_timings(&state.tasks, &state.goals, Some(&state.orch_state), now);
        state.sort_clock_ms = now;
        let timing_failure = match timing {
            Ok(snapshot) => {
                state.timings = snapshot;
                freshness.read_ok(View::Timings, backend.last_read_seq());
                None
            }
            Err(error) => {
                state.timing_error = Some(error.clone());
                freshness.read_failed(View::Timings);
                Some(error)
            }
        };
        let mut app = App {
            state,
            backend,
            clock,
            model_catalog: ModelCatalog::new(),
            batch_ms: MESSAGE_BATCH_MS,
            retain_command_bar: false,
            armed_broadcast: None,
            submitted_generation: 0,
            last_anim_at: now,
            last_retry_press_ms: None,
            freshness,
            resync_pending: false,
            run_timings_refresh_at: None,
            timings_debounce_pending: false,
            last_timing_refresh_at: None,
            read_errors: Vec::new(),
        };

        // A failed initial read must not look like an empty store. Use the
        // same per-view error state and deduplication as pushed refreshes.
        for (view, error) in bootstrap_errors {
            app.settle::<()>(view, Err(error));
        }

        if let Some(error) = timing_failure {
            app.emit(
                &format!("Task timings unavailable: {error}"),
                Token::Red,
                MsgType::Error,
            );
        }

        // Launch banner.
        if let Some(err) = app.backend.context().watch_error {
            app.emit(
                &format!("Watch mode failed: {err}. Tasks will not auto-dispatch."),
                Token::Red,
                MsgType::Error,
            );
        }
        // Read-only configuration diagnostics, one line per affected agent,
        // before anything is dispatched from this dashboard.
        for warning in app.backend.context().startup_warnings {
            app.emit(&format!("⚠ {warning}"), Token::Yellow, MsgType::System);
        }
        app
    }

    /// Bootstrap fresh data, restoring only the list keywords of this dashboard
    /// lifetime. Selections and all other state start anew against the live rows.
    pub fn new_with_filters(backend: B, clock: C, filters: &crate::state::KeywordFilters) -> Self {
        let mut app = Self::new(backend, clock);
        app.state.restore_keyword_filters(filters);
        app.state.clamp_all(app.backend.can_create_task());
        app
    }

    /// Bootstrap fresh data and restore only list view intent. The active view,
    /// selections, scroll offsets, panes and prompts all start anew.
    pub fn new_with_view_intent(backend: B, clock: C, intent: &crate::state::ViewIntent) -> Self {
        let mut app = Self::new(backend, clock);
        app.state.restore_view_intent(intent);
        app.state.clamp_all(app.backend.can_create_task());
        app
    }

    /// Deliver terminal input, retiring repeated retry presses after reconnect.
    /// Other input reaches the existing dispatcher immediately. Release/repeat
    /// event kinds retain its ignore semantics and cannot extend the gesture.
    pub fn handle_terminal_event(&mut self, event: Event) {
        if self.continues_retry_gesture(&event) {
            return;
        }
        self.dispatch_ui_event(&crate::keys::UiEvent::Terminal(event));
    }

    pub(crate) fn begin_retry_gesture(&mut self) {
        self.last_retry_press_ms = Some(self.now());
    }

    fn continues_retry_gesture(&mut self, event: &Event) -> bool {
        let Some(last) = self.last_retry_press_ms else {
            return false;
        };
        let now = self.now();
        // Wall time can step backwards. Overflow or a negative delta ends the
        // gesture too, rather than trapping a deliberate run key indefinitely.
        if !now
            .checked_sub(last)
            .is_some_and(|elapsed| (0..RETRY_GESTURE_SILENCE_MS).contains(&elapsed))
        {
            self.last_retry_press_ms = None;
            return false;
        }
        match event {
            Event::Key(key) if key.kind == KeyEventKind::Press => {
                if matches!(key.code, KeyCode::Char('r' | 'R'))
                    && !key
                        .modifiers
                        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT)
                {
                    self.last_retry_press_ms = Some(now);
                    return true;
                }
                self.last_retry_press_ms = None;
            }
            Event::Mouse(mouse) if matches!(mouse.kind, MouseEventKind::Down(_)) => {
                self.last_retry_press_ms = None;
            }
            Event::Paste(_) => self.last_retry_press_ms = None,
            _ => {}
        }
        false
    }

    pub fn now(&self) -> i64 {
        self.clock.now_ms()
    }

    /// Emit a local (not event-derived) feed message.
    pub fn emit(&mut self, text: &str, color: Token, msg_type: MsgType) {
        let now = self.now();
        let batch = self.batch_ms;
        self.state.add_message(
            PendingMessage {
                text: text.to_string(),
                color,
                msg_type,
                agent_id: None,
                task_id: None,
                detail: None,
                ts_ms: None,
            },
            now,
            batch,
        );
    }

    pub(crate) fn can_create_task(&self) -> bool {
        self.backend.can_create_task()
    }

    // ── Frame tick ─────────────────────────────────────────────────────────

    /// Drain the backend streams and fire every due timer. Called once per
    /// frame, and by the tests directly after advancing the clock.
    pub fn tick(&mut self) {
        self.dispatch_ui_event(&crate::keys::UiEvent::Tick);
        let now = self.now();

        // Animation tick, used by spinners, the scanner bar and the tab flash.
        while now - self.last_anim_at >= ANIM_TICK_MS {
            self.last_anim_at += ANIM_TICK_MS;
            self.state.tick += 1;
        }

        for event in self.backend.poll_events() {
            self.handle_event(&event);
        }
        for observation in self.backend.poll_observations() {
            self.observe(observation);
        }
        for batch in self.backend.poll_history() {
            self.ingest_history(batch);
        }
        if let Some(catalog) = self.backend.poll_model_catalog() {
            self.model_catalog = catalog;
            self.refresh_open_agent_wizard();
        }
        if let Some(result) = self.backend.poll_prompt_mode() {
            self.finish_prompt_mode_change(result);
        }
        if let Some(version) = self.backend.poll_update() {
            if self.state.latest_version.is_none() && !self.state.install_started {
                self.state.install_started = true;
                let _ = self.backend.background_install(&version);
            }
            self.state.latest_version = Some(version);
        }

        if let Some(deadline) = self.state.message_flush_at
            && now >= deadline
        {
            self.state.flush_messages(now);
        }
        // A resync is read at once, so the frame drawn after it is already
        // synchronized; ordinary changes wait out the debounce together.
        if self.resync_pending {
            self.resync_pending = false;
            self.state.refresh_at = None;
            self.refresh_views(ViewSet::all());
        } else if let Some(deadline) = self.state.refresh_at
            && now >= deadline
        {
            self.state.refresh_at = None;
            let mut views = self.freshness.dirty();
            if self.run_timings_refresh_at.is_some_and(|at| now < at) {
                views.remove(View::Timings);
            }
            self.refresh_views(views);
        }
        if let Some(deadline) = self.run_timings_refresh_at
            && now >= deadline
        {
            self.refresh_views(ViewSet::of(&[View::Timings]));
        }

        for deletion in self.state.take_expired_deletions(now) {
            self.execute_deletion(deletion);
        }
        self.state.expire_toasts(now);

        if let Some(flash) = self.state.flash
            && flash.is_done(self.state.tick)
        {
            self.state.flash = None;
        }

        if self.state.onboarding == OnboardingStep::Completed
            && let Some(deadline) = self.state.onboarding_dismiss_at
            && now >= deadline
        {
            self.state.onboarding = OnboardingStep::Dismissed;
            self.state.onboarding_dismiss_at = None;
            if !self.state.onboarding_completed_sent {
                self.state.onboarding_completed_sent = true;
                let _ = self.backend.complete_onboarding();
            }
        }

        if let Some(wizard) = self.state.wizard.as_mut() {
            wizard.poll(now);
        }
        if self.state.input_mode == InputMode::Command {
            self.state.command_bar.input.poll(now);
        }
        if self.state.input_mode == InputMode::Keyword {
            let view = self.state.view;
            if let Some(input) = self.state.keyword_input_mut(view) {
                input.poll(now);
            }
        }
    }

    /// The 150 ms debounce.
    pub fn schedule_refresh(&mut self) {
        if self.state.refresh_at.is_none() {
            self.state.refresh_at = Some(self.now() + REFRESH_DEBOUNCE_MS);
        }
    }

    /// One pushed observation: mark what it made stale.
    pub fn observe(&mut self, observation: Observation) {
        match observation {
            Observation::Changed {
                store, commit_seq, ..
            } => {
                // A newer Tasks/Goals commit still owes a timing read when
                // an earlier notification already dirtied every affected view.
                let semantic_timings = matches!(store, ObservedStore::Tasks | ObservedStore::Goals)
                    && self.freshness.is_new_for(View::Timings, commit_seq);
                if self.freshness.changed(store, commit_seq) || semantic_timings {
                    if semantic_timings && self.freshness.dirty().contains(View::Timings) {
                        self.timings_debounce_pending = true;
                        self.run_timings_refresh_at = None;
                    } else if matches!(store, ObservedStore::Runs | ObservedStore::State)
                        && self.freshness.dirty().contains(View::Timings)
                        && !self.timings_debounce_pending
                        && self.run_timings_refresh_at.is_none()
                    {
                        // Keep the first deadline: repeated State writes
                        // during output must neither bypass nor postpone it.
                        let debounced = self.now().saturating_add(REFRESH_DEBOUNCE_MS);
                        let deadline = self.last_timing_refresh_at.map_or(debounced, |last| {
                            debounced
                                .max(last.saturating_add(TIMINGS_REFRESH_INTERVAL_SECS * 1_000))
                        });
                        self.run_timings_refresh_at = Some(deadline);
                    }
                    if store != ObservedStore::Runs {
                        // State and Dispatch still refresh at the debounce;
                        // only their timing invalidation is rate limited.
                        self.schedule_refresh();
                    }
                }
            }
            Observation::Resynced => {
                self.freshness.invalidate_all();
                self.resync_pending = true;
            }
        }
    }

    // ── Events ─────────────────────────────────────────────────────────────

    pub fn handle_event(&mut self, event: &OrchestratorEvent) {
        // (a) record the run maps *before* formatting so output events resolve.
        if let OrchestratorEvent::AgentStarted {
            agent_id,
            task_id,
            run_id,
        } = event
        {
            self.state.runs.record(run_id, agent_id, task_id);
        }

        // (b) feed message. A tick whose counts have not changed adds no line;
        // the existing one's timestamp keeps counting.
        let repeated_tick = match event {
            OrchestratorEvent::OrchestratorTick { running, queued } => {
                let counts = (*running, *queued);
                self.state.last_tick.replace(counts) == Some(counts)
            }
            _ => false,
        };
        if !repeated_tick && let Some(message) = format_event(event, &self.state.runs) {
            let now = self.now();
            let batch = self.batch_ms;
            self.state.add_message(message, now, batch);
        }

        // (c) onboarding.
        if let Some(next) = self.state.onboarding.next_for(event) {
            self.state.onboarding = next;
            if next == OnboardingStep::Completed {
                self.state.onboarding_dismiss_at = Some(self.now() + COMPLETED_DISMISS_MS);
            }
        }

        // (d) toast + bell + tab flash.
        if let OrchestratorEvent::TaskStatusChanged { task_id, to, .. } = event {
            self.notify_status_change(task_id, *to);
        }

        // No refresh here: the store change behind the event arrives as its
        // own pushed invalidation, which is what reads (brief D7).
    }

    fn notify_status_change(&mut self, task_id: &str, to: TaskStatus) {
        let Some(kind) = ToastKind::from_status(to) else {
            return;
        };
        if !self.state.notifications.toast {
            return;
        }
        let task = self.state.task_by_id(task_id);
        let title = task
            .map(|t| t.title.clone())
            .unwrap_or_else(|| task_id.to_string());
        let agent_name = task
            .and_then(|t| t.assignee.clone())
            .map(|id| self.state.agent_name(&id));
        let message = kind.message(agent_name.as_deref());
        let now = self.now();
        self.state.push_toast(kind, &title, &message, now);

        if self.state.notifications.bell && kind.rings_bell() {
            self.backend.bell();
        }
        // The active tab never flashes.
        if self.state.view != ViewId::Tasks {
            self.state.flash = Some(TabFlash {
                tab: ViewId::Tasks,
                color: kind.foreground(),
                started_tick: self.state.tick,
            });
        }
    }

    /// Map a history batch onto feed messages.
    fn ingest_history(&mut self, batch: Vec<HistoryEntry>) {
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut messages = Vec::new();
        for entry in batch {
            // The entry's own instant, so a backfilled run reads its real age.
            let ts_ms = parse_timestamp_ms(&entry.timestamp);
            let pending = match entry.event_type.as_str() {
                "error" => {
                    let formatted = format::format_agent_error(&entry.data);
                    let summary = formatted.summary.unwrap_or_default();
                    // De-duplicate repeated nested provider errors per run.
                    let key = format!("{}\0{}", entry.run_id, summary);
                    if !seen.insert(key) {
                        continue;
                    }
                    if orch_domain::is_model_metadata_warning(&entry.data) {
                        PendingMessage {
                            text: format!("⚠ {}", summary),
                            color: Token::Yellow,
                            msg_type: MsgType::Info,
                            agent_id: Some(entry.agent_id.clone()),
                            task_id: Some(entry.task_id.clone()),
                            detail: Some(formatted.detail),
                            ts_ms,
                        }
                    } else {
                        PendingMessage {
                            text: summary,
                            color: Token::Red,
                            msg_type: MsgType::Error,
                            agent_id: Some(entry.agent_id.clone()),
                            task_id: Some(entry.task_id.clone()),
                            detail: Some(formatted.detail),
                            ts_ms,
                        }
                    }
                }
                "file_changed" => PendingMessage {
                    text: entry.data.clone(),
                    color: Token::Purple,
                    msg_type: MsgType::File,
                    agent_id: Some(entry.agent_id.clone()),
                    task_id: Some(entry.task_id.clone()),
                    detail: None,
                    ts_ms,
                },
                "done" => PendingMessage {
                    text: "Completed".into(),
                    color: Token::Green,
                    msg_type: MsgType::Lifecycle,
                    agent_id: Some(entry.agent_id.clone()),
                    task_id: Some(entry.task_id.clone()),
                    detail: None,
                    ts_ms,
                },
                "tool_call" => PendingMessage {
                    // `⚙ ${d?.name ?? 'tool'}()` — the payload is a JSON
                    // object for every adapter that records one, and a bare
                    // name only for the ones that do not.
                    text: format!("⚙ {}()", tool_call_name(&entry.data)),
                    color: Token::Cyan,
                    msg_type: MsgType::Tool,
                    agent_id: Some(entry.agent_id.clone()),
                    task_id: Some(entry.task_id.clone()),
                    detail: None,
                    ts_ms,
                },
                _ => {
                    let formatted = format::format_agent_output(&entry.data);
                    let Some(summary) = formatted.summary else {
                        continue;
                    };
                    let classification = format::classify_agent_summary(&summary);
                    let (msg_type, color) = classification_tokens(classification);
                    PendingMessage {
                        text: summary,
                        color,
                        msg_type,
                        agent_id: Some(entry.agent_id.clone()),
                        task_id: Some(entry.task_id.clone()),
                        detail: Some(formatted.detail),
                        ts_ms,
                    }
                }
            };
            messages.push(pending);
        }
        // `now` only stamps entries whose own timestamp did not parse.
        let now = self.now();
        self.state.prepend_messages(messages, now);
    }

    // ── Refresh ────────────────────────────────────────────────────────────

    /// Read every view a local action may have changed, now.
    ///
    /// The views it reads are recorded with their ordinals, so the push the
    /// action itself causes a moment later is not read a second time.
    pub fn refresh_all(&mut self, include_teams: bool) {
        let mut views = ViewSet::of(&[
            View::Peer,
            View::Tasks,
            View::Agents,
            View::Goals,
            View::PromptMode,
            View::State,
            View::Timings,
        ]);
        if include_teams {
            views.insert(View::Teams);
        }
        self.refresh_views(views);
    }

    /// Read `views` and commit only what actually changed.
    ///
    /// Every list keeps its selected entity across the refresh (D1): the
    /// selection is captured from the order on screen before anything is
    /// committed, then found again in the new order, sorted at a freshly
    /// sampled clock.
    pub fn refresh_views(&mut self, views: ViewSet) {
        if views.is_empty() {
            return;
        }
        let now = self.now();
        let can_create = self.can_create_task();
        let prior = self.state.capture_list_selection(can_create);
        if views.contains(View::Peer) {
            let read = self.backend.peer_status();
            if let Some(status) = self.settle(View::Peer, read) {
                self.state.peer_status = status;
            }
        }
        if views.contains(View::Tasks) {
            let read = self.backend.refresh_tasks();
            if let Some(tasks) = self.settle(View::Tasks, read)
                && tasks_changed(&self.state.tasks, &tasks)
            {
                self.state.tasks = tasks;
            }
        }
        if views.contains(View::Agents) {
            let read = self.backend.refresh_agents();
            if let Some(agents) = self.settle(View::Agents, read)
                && agents_changed(&self.state.agents, &agents)
            {
                self.state.agents = agents;
            }
        }
        if views.contains(View::Goals) {
            let read = self.backend.refresh_goals();
            if let Some(goals) = self.settle(View::Goals, read)
                && goals_changed(&self.state.goals, &goals)
            {
                self.state.goals = goals;
            }
        }
        if views.contains(View::Teams) {
            let read = self.backend.list_teams();
            if let Some(teams) = self.settle(View::Teams, read) {
                self.state.teams = teams;
            }
        }
        // While a write is in flight its outcome decides the header; a read
        // racing it could show the old value after the new one. The view
        // stays dirty for the read after it.
        if views.contains(View::PromptMode) && !self.state.prompt_mode_pending {
            let read = self.backend.project_prompt_mode();
            if let Some(mode) = self.settle(View::PromptMode, read) {
                self.state.prompt_mode = mode;
            }
        }
        // State is always committed.
        if views.contains(View::State) {
            let read = self.backend.refresh_state();
            if let Some(orch_state) = self.settle(View::State, read) {
                self.state.orch_state = orch_state;
            }
        }
        if views.contains(View::Dispatch) {
            let read = self.backend.refresh_dispatch();
            if let Some(on) = self.settle(View::Dispatch, read) {
                self.state.watch_active = on;
            }
        }
        if views.contains(View::Timings) {
            self.refresh_timings(!self.freshness.failed(View::State), now);
        }
        self.state.reconcile_list_selection(&prior, now, can_create);
        self.state.clamp_all(can_create);
    }

    /// Record one view read: its ordinal on success; on failure, the view
    /// stays stale and the error is shown once until a read succeeds.
    fn settle<T>(&mut self, view: View, read: crate::backend::BackendResult<T>) -> Option<T> {
        match read {
            Ok(value) => {
                self.freshness.read_ok(view, self.backend.last_read_seq());
                self.read_errors.retain(|(v, _)| *v != view);
                Some(value)
            }
            Err(error) => {
                self.freshness.read_failed(view);
                let shown = self
                    .read_errors
                    .iter()
                    .any(|(v, e)| *v == view && *e == error);
                if !shown {
                    self.read_errors.retain(|(v, _)| *v != view);
                    self.emit(
                        &format!("{} may be out of date: {error}", view.label()),
                        Token::Red,
                        MsgType::Error,
                    );
                    self.read_errors.push((view, error));
                }
                None
            }
        }
    }

    /// Started/Elapsed for what this refresh committed. A failure is shown
    /// once per distinct error and leaves every timing unknown rather than
    /// claiming nothing started.
    fn refresh_timings(&mut self, state_read: bool, now: i64) {
        // Count attempts too: a failing backend must not be hammered by
        // output notifications. A failure still waits for a new change.
        self.last_timing_refresh_at = Some(now);
        self.run_timings_refresh_at = None;
        self.timings_debounce_pending = false;
        let orch_state = state_read.then_some(&self.state.orch_state);
        match self
            .backend
            .refresh_timings(&self.state.tasks, &self.state.goals, orch_state, now)
        {
            Ok(snapshot) => {
                self.freshness
                    .read_ok(View::Timings, self.backend.last_read_seq());
                self.state.timings = snapshot;
                self.state.timing_error = None;
            }
            Err(error) => {
                self.freshness.read_failed(View::Timings);
                self.state.timings = crate::backend::TimingSnapshot {
                    sampled_at_ms: now,
                    ..Default::default()
                };
                if self.state.timing_error.as_deref() != Some(error.as_str()) {
                    self.emit(
                        &format!("Task timings unavailable: {error}"),
                        Token::Red,
                        MsgType::Error,
                    );
                }
                self.state.timing_error = Some(error);
            }
        }
    }

    // ── Mouse ──────────────────────────────────────────────────────────────

    /// Adopt the hit map for the frame just drawn (design §3.1).
    ///
    /// A frame is also where the wheel's per-frame budget resets: the drain
    /// can deliver dozens of notches from one flick, and the frame is the
    /// only place the user sees a result.
    pub fn set_hits(&mut self, hits: crate::hit::HitMap) {
        // The reconciled selection is on screen now; entity actions may use it.
        self.state.entity_actions_deferred = false;
        // A goal Tasks pane's substitute pick counts as seen only where this
        // frame painted it as that pane's selected row (D5b).
        self.state.acknowledge_goal_task_picks(&hits);
        self.state.frame_generation = hits.metrics.generation;
        self.state.mouse.hits = hits;
        self.start_frame();
    }

    // ── Soft delete ────────────────────────────────────────────────────────

    /// `Z` — restore the most recent pending deletion.
    pub fn undo_deletion(&mut self) {
        if let Some(last) = self.state.pending_deletions.len().checked_sub(1) {
            self.undo_deletion_at(last);
        }
    }

    /// [`Self::undo_deletion`] for one named undo-banner row; see
    /// [`AppState::undo_deletion_at`](crate::state::AppState::undo_deletion_at).
    pub fn undo_deletion_at(&mut self, index: usize) {
        if let Some(deletion) = self.state.undo_deletion_at(index) {
            let text = format!("↶ Undo: \"{}\" restored", deletion.entity_name);
            self.emit(&text, Token::Green, MsgType::System);
        }
    }

    fn execute_deletion(&mut self, deletion: PendingDeletion) {
        let result = match deletion.entity_type {
            EntityType::Task => self.backend.delete_task(&deletion.entity_id),
            EntityType::Agent => {
                // Force-stop happens only at execution time, never while the
                // deletion is still pending.
                if deletion.needs_force_stop {
                    let _ = self.backend.force_stop_agent(&deletion.entity_id);
                }
                self.backend.delete_agent(&deletion.entity_id)
            }
            EntityType::Goal => self.backend.delete_goal(&deletion.entity_id),
        };
        match result {
            Ok(()) => {
                let text = format!("✓ Deleted \"{}\"", deletion.entity_name);
                self.emit(&text, Token::Green, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => {
                let text = format!("Failed to delete \"{}\": {err}", deletion.entity_name);
                self.emit(&text, Token::Red, MsgType::Error);
            }
        }
    }

    // ── Wizards ────────────────────────────────────────────────────────────

    pub fn open_wizard(&mut self, wizard: Wizard) {
        if self.state.wizard_sessions.pending_leave.is_some() {
            return;
        }
        let key = DraftKey::from_wizard(&wizard);
        if self.state.wizard.is_some() && self.guard_wizard_leave(LeaveIntent::Replace(key)) {
            self.state.wizard_sessions.replacement = Some(wizard);
            return;
        }
        self.close_wizard();
        self.install_wizard(wizard);
    }

    pub(crate) fn install_wizard(&mut self, mut wizard: Wizard) {
        let key = DraftKey::from_wizard(&wizard);
        self.state.wizard_sessions.recovery = false;
        if let Some(draft) = self.state.wizard_sessions.draft_for(&key).cloned() {
            let exists = match key.kind {
                WizardKind::EditTask => self
                    .state
                    .tasks
                    .iter()
                    .any(|t| Some(&t.id) == key.target_id.as_ref()),
                WizardKind::EditGoal => self
                    .state
                    .goals
                    .iter()
                    .any(|g| Some(&g.id) == key.target_id.as_ref()),
                WizardKind::EditAgent => self
                    .state
                    .agents
                    .iter()
                    .any(|a| Some(&a.id) == key.target_id.as_ref()),
                _ => true,
            };
            let stale = matches!(
                key.kind,
                WizardKind::EditTask
                    | WizardKind::EditGoal
                    | WizardKind::EditAgent
                    | WizardKind::Config
            ) && (!exists || draft.source_defaults() != &wizard.source_defaults);
            if stale {
                self.state.wizard_sessions.replacement = Some(wizard);
                self.state.wizard_sessions.recovery = true;
            }
            wizard = draft.restore();
            wizard.session_notice = Some(if stale {
                "Stale session draft — recovery only. Esc, Discard to restart from current data."
            } else { "Session draft restored" }.into());
            wizard.copy_notice = Some(
                if stale {
                    "Stale draft; Esc restart; F6"
                } else {
                    "Session draft restored; F6"
                }
                .into(),
            );
            self.state.pending_attachments = draft.attachments;
        }
        let attachments = self.state.pending_attachments.len();
        if attachments > 0 && wizard.paste_capable {
            wizard.footer_extra = Some(format!("📎{attachments}"));
        }
        let _ = self
            .state
            .register_editor_origin(key.clone(), wizard.step_id().into());
        self.state.wizard_sessions.active_key = Some(key);
        self.state.wizard = Some(wizard);
        self.state.input_mode = InputMode::Wizard;
        if self.state.wizard_sessions.recovery {
            use crate::widgets::text_viewer::{
                Completeness, Representation, TextViewer, ViewerDocument, ViewerSource,
            };
            let wizard = self.state.wizard.as_ref().expect("installed wizard");
            let body = wizard
                .semantic_values()
                .iter()
                .map(|(key, value)| format!("{key}:\n{value}\n"))
                .collect::<Vec<_>>()
                .join("\n")
                + &format!(
                    "\nAttachments:\n{}",
                    self.state.pending_attachments.join("\n")
                );
            let kind = match wizard.kind {
                WizardKind::EditAgent => EntityType::Agent,
                WizardKind::EditGoal => EntityType::Goal,
                _ => EntityType::Task,
            };
            let source = ViewerSource::Entity {
                kind,
                id: wizard
                    .target_id
                    .clone()
                    .unwrap_or_else(|| "session-recovery".into()),
                field: format!(
                    "session-draft:{:?}:{:?}:{:?}",
                    wizard.kind, wizard.setting, wizard.template_key
                ),
            };
            let document = ViewerDocument {
                source: source.clone(),
                title:
                    "Stale session draft — recovery only; close viewer, Esc then Discard to restart"
                        .into(),
                original_bytes: body.len(),
                body: body.into(),
                representation: Representation::Field,
                raw_body: None,
                completeness: Completeness::Complete,
                captured_at_ms: self.clock.now_ms(),
                initial_anchor: 0,
            };
            if self.state.register_viewer_origin(source).is_ok() {
                self.state.viewer = Some(TextViewer::new(document));
            }
        }
        self.invalidate_hits();
    }

    pub fn cancel_wizard(&mut self) {
        if self.guard_wizard_leave(LeaveIntent::Cancel) {
            return;
        }
        self.close_wizard();
    }

    pub fn open_task_wizard(&mut self) {
        self.open_wizard(configs::new_task_wizard(&self.state.agents));
    }

    pub fn open_edit_task_wizard(&mut self) {
        let Some(task) = self.state.selected_task().cloned() else {
            return;
        };
        let wizard = configs::edit_task_wizard(&task, &self.state.agents);
        self.open_wizard(wizard);
    }

    pub fn open_agent_wizard(&mut self) {
        let wizard = configs::new_agent_wizard(
            &self.state.agents,
            &self.state.teams,
            &self.model_catalog,
            &self.state.default_adapter,
        );
        self.open_wizard(wizard);
    }

    pub fn open_edit_agent_wizard(&mut self) {
        let Some(agent) = self.state.selected_agent().cloned() else {
            return;
        };
        let wizard = configs::edit_agent_wizard(
            &agent,
            &self.state.agents,
            &self.state.teams,
            &self.model_catalog,
        );
        self.open_wizard(wizard);
    }

    pub fn open_goal_wizard(&mut self) {
        let wizard = configs::new_goal_wizard(&self.state.agents);
        self.open_wizard(wizard);
    }

    pub fn open_edit_goal_wizard(&mut self) {
        let Some(goal) = self.state.selected_goal().cloned() else {
            return;
        };
        let wizard = configs::edit_goal_wizard(&goal, &self.state.agents);
        self.open_wizard(wizard);
    }

    pub fn open_team_wizard(&mut self) {
        let wizard = configs::new_team_wizard(&self.state.agents, &self.state.teams);
        self.open_wizard(wizard);
    }

    /// `/agent shop` and `Ctrl+S` inside the agent wizard.
    pub fn open_shop_wizard(&mut self) {
        if self.state.default_adapter == "shell" {
            self.emit(
                "Agent Shop requires an AI provider. Press N to create a Shell agent.",
                Token::Yellow,
                MsgType::System,
            );
            return;
        }
        self.open_wizard(configs::agent_shop_wizard());
    }

    pub fn open_config_wizard(&mut self, setting: &str) {
        if setting == "prompt-mode" {
            let wizard = configs::prompt_mode_wizard(self.state.prompt_mode);
            self.open_wizard(wizard);
            return;
        }
        if !matches!(
            setting,
            "palette"
                | "activity-filter"
                | "max-concurrent"
                | "notifications-toast"
                | "notifications-bell"
        ) {
            self.submission_failed("Unknown setting");
            return;
        }
        let palette = self.state.palette.name.as_str().to_string();
        let filter = crate::messages::preset_label(&self.state.activity_filter).to_string();
        let wizard = configs::config_wizard(
            setting,
            &palette,
            &filter,
            self.state.max_concurrent,
            self.state.notifications,
        );
        self.open_wizard(wizard);
    }

    /// A `callback`-mode suggestion was chosen on the agent-name step: open the
    /// pre-filled shop wizard for that template.
    pub fn apply_name_suggestion(&mut self, template_key: &str) {
        // The guard precedes the template lookup, so an unknown key still
        // refuses rather than silently doing nothing. The wording differs from
        // the `/agent shop` refusal.
        if self.state.default_adapter == "shell" {
            self.emit(
                "Agent Shop requires an AI provider. Choose Shell and enter a command instead.",
                Token::Yellow,
                MsgType::System,
            );
            return;
        }
        let Some(template) = orch_domain::get_shop_template_by_key(template_key) else {
            return;
        };
        let wizard = configs::agent_from_shop_wizard(
            template,
            &self.state.agents,
            &self.state.teams,
            &self.model_catalog,
            &self.state.default_adapter,
        );
        self.open_wizard(wizard);
    }

    /// Rebuild an open agent wizard's steps when a fresher catalog arrives,
    /// preserving the adapter, name and template.
    fn refresh_open_agent_wizard(&mut self) {
        let Some(wizard) = self.state.wizard.as_ref() else {
            return;
        };
        let steps = match wizard.kind {
            WizardKind::Agent | WizardKind::AgentFromShop => configs::agent_wizard_steps(
                &self.state.agents,
                &self.state.teams,
                &self.model_catalog,
                &self.state.default_adapter,
            ),
            WizardKind::EditAgent => {
                let target = wizard.target_id.clone().unwrap_or_default();
                let Some(agent) = self.state.agent_by_id(&target).cloned() else {
                    return;
                };
                configs::edit_agent_wizard_steps(
                    &agent,
                    &self.state.agents,
                    &self.state.teams,
                    &self.model_catalog,
                )
            }
            _ => return,
        };
        // Re-apply the shop template defaults when this wizard came from one.
        let steps = match wizard
            .template_key
            .as_deref()
            .and_then(orch_domain::get_shop_template_by_key)
        {
            Some(template) => {
                configs::apply_shop_template(steps, template, &self.state.default_adapter)
            }
            None => steps,
        };
        if let Some(wizard) = self.state.wizard.as_mut() {
            wizard.replace_steps(steps);
        }
    }

    /// Dispatch a completed wizard to the backend.
    pub fn submit_wizard(&mut self, mut values: Values) {
        if self.state.wizard_sessions.recovery {
            self.submission_failed("Stale draft is recovery only; explicitly discard and restart");
            return;
        }
        let Some(wizard) = self.state.wizard.as_ref() else {
            return;
        };
        let kind = wizard.kind.clone();
        let target = wizard.target_id.clone();
        let setting = wizard.setting.clone();
        let key = DraftKey::from_wizard(wizard);
        if matches!(kind, WizardKind::EditTask | WizardKind::EditGoal) {
            keep_unchanged_assignee(&mut values, &wizard.source_defaults);
        }
        let surface = crate::hit::TextSurfaceId::Editor(key.clone(), wizard.step_id().into());
        if let Some(origin) = self.state.live_copy_origin(&surface).cloned() {
            self.state.clear_copy_feedback(&origin);
        }
        let outcome = match self.refuse_ineligible_agents(&kind, &values, target.as_deref()) {
            Some(refused) => refused,
            None => self.dispatch_wizard(&kind, &values, target.as_deref(), setting.as_deref()),
        };
        self.finish_submission(outcome, &key);
    }

    fn dispatch_wizard(
        &mut self,
        kind: &WizardKind,
        values: &Values,
        target: Option<&str>,
        setting: Option<&str>,
    ) -> SubmitOutcome {
        match kind {
            WizardKind::Task => self.submit_task(values),
            WizardKind::EditTask => self.submit_edit_task(values, target),
            WizardKind::Agent | WizardKind::AgentFromShop => self.submit_agent(values),
            WizardKind::EditAgent => self.submit_edit_agent(values, target),
            WizardKind::AgentShop => self.submit_shop(values),
            WizardKind::Team => self.submit_team(values),
            WizardKind::Goal => self.submit_goal(values),
            WizardKind::EditGoal => self.submit_edit_goal(values, target),
            WizardKind::Config => self.submit_config(values, setting),
        }
    }

    fn finish_submission(&mut self, outcome: SubmitOutcome, key: &DraftKey) {
        match outcome {
            SubmitOutcome::Failed => {
                if let Some(wizard) = self.state.wizard.as_ref() {
                    let draft = WizardDraft::capture(wizard, &self.state.pending_attachments);
                    if let Err(error) = self.state.wizard_sessions.save_draft(draft) {
                        // The active form is retained regardless of saved-draft capacity.
                        self.state.wizard_sessions.error = Some(error);
                    }
                }
                self.state.input_mode = InputMode::Wizard;
            }
            SubmitOutcome::Committed => {
                self.state.wizard_sessions.discard_draft(key);
                self.close_wizard();
            }
            SubmitOutcome::Advanced => self.state.wizard_sessions.discard_draft(key),
        }
        self.invalidate_hits();
    }

    /// The final-submit eligibility check (R7, D7): before the first write,
    /// read the roster fresh and require every agent id the wizard would
    /// submit to be listed and not disabled. The wizard's own lists are a
    /// snapshot taken when it opened, so neither they nor `state.agents` can
    /// answer this.
    ///
    /// `None` lets the submission proceed. Otherwise nothing has been
    /// written and the wizard stays open with its draft: a failed read asks
    /// for a retry, and a refused choice reopens on choices rebuilt from the
    /// fresh roster with nothing chosen in its place. A refused agent is
    /// never replaced by the sentinel or by another row, and a refused team
    /// member stays ticked until it is unticked.
    ///
    /// Not a transaction: an agent disabled after this read and before the
    /// write still lands, and the post-write failure reporting below is
    /// unchanged. A wizard that submits no agent id skips the read, so an
    /// unreadable roster never blocks an unassigned task.
    fn refuse_ineligible_agents(
        &mut self,
        kind: &WizardKind,
        values: &Values,
        target: Option<&str>,
    ) -> Option<SubmitOutcome> {
        let submitted = configs::submitted_agent_ids(kind, values);
        if submitted.is_empty() {
            return None;
        }
        let roster = match self.backend.refresh_agents() {
            Ok(roster) => roster,
            Err(error) => {
                return Some(self.submission_failed(&format!(
                    "Nothing was saved: could not read the agent list to check the chosen agents ({error}). Submit again to retry"
                )));
            }
        };
        let mut refused = Vec::new();
        let mut reasons = Vec::new();
        for (step_id, ids) in &submitted {
            for id in ids {
                let listed = roster.iter().find(|a| a.id == *id);
                let (reason, hint) = match listed {
                    None => ("no longer exists", "no longer exists · untick to remove"),
                    Some(agent) if !configs::is_eligible_agent(agent) => {
                        ("is disabled", "untick to remove")
                    }
                    Some(_) => continue,
                };
                // The fresh roster names a disabled agent; a removed one is
                // named from the snapshot, else by its id.
                let name = listed
                    .or_else(|| self.state.agents.iter().find(|a| a.id == *id))
                    .map_or_else(|| id.clone(), |a| a.name.clone());
                reasons.push(format!("{} {name} {reason}", agent_field_label(step_id)));
                refused.push(RefusedAgent {
                    step_id: (*step_id).to_string(),
                    choice: Choice::new(id, &name, hint),
                });
            }
        }
        if refused.is_empty() {
            return None;
        }
        let message = format!("Nothing was saved: {}. Choose again", reasons.join("; "));
        let steps = self.agent_wizard_steps(kind, target, &roster);
        if let Some(wizard) = self.state.wizard.as_mut() {
            wizard.reject_agents(steps, &refused, &message);
        }
        self.fail(&message);
        Some(SubmitOutcome::Failed)
    }

    /// An open agent-choosing wizard's steps, rebuilt against `roster`.
    fn agent_wizard_steps(
        &self,
        kind: &WizardKind,
        target: Option<&str>,
        roster: &[Agent],
    ) -> Vec<WizardStep> {
        match kind {
            WizardKind::Task => configs::task_wizard_steps(roster),
            WizardKind::EditTask => target
                .and_then(|id| self.state.tasks.iter().find(|t| t.id == id))
                .map(|task| configs::edit_task_wizard_steps(task, roster))
                .unwrap_or_default(),
            WizardKind::Goal => configs::goal_wizard_steps(roster),
            WizardKind::EditGoal => target
                .and_then(|id| self.state.goals.iter().find(|g| g.id == id))
                .map(|goal| configs::edit_goal_wizard_steps(goal, roster))
                .unwrap_or_default(),
            WizardKind::Team => configs::team_wizard_steps(roster, &self.state.teams),
            _ => Vec::new(),
        }
    }

    fn submission_failed(&mut self, error: &str) -> SubmitOutcome {
        if let Some(w) = self.state.wizard.as_mut() {
            w.session_error = Some(error.into());
        }
        self.fail(error);
        SubmitOutcome::Failed
    }

    fn submit_task(&mut self, values: &Values) -> SubmitOutcome {
        let (title, mut opts, assignee) = configs::task_wizard_to_input(values);
        let attachments = self.state.pending_attachments.clone();
        let count = attachments.len();
        if count > 0 {
            opts.attachments = Some(attachments);
        }
        self.emit(
            &format!("Creating \"{title}\"..."),
            Token::Amber,
            MsgType::System,
        );
        match self.backend.create_task(&title, opts) {
            Ok(task) => {
                let clip = if count > 0 {
                    format!(" 📎{count}")
                } else {
                    String::new()
                };
                self.emit(
                    &format!("✓ Created \"{}\" ({}){clip}", task.title, task.id),
                    Token::Green,
                    MsgType::System,
                );
                if let Some(agent_id) = assignee
                    && let Err(error) = self.backend.assign_task(&task.id, &agent_id)
                {
                    self.fail(&format!("Task {} committed; assignment failed: {error}. Use explicit assignment; do not create again",task.id));
                }
                self.refresh_all(false);
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    fn submit_edit_task(&mut self, values: &Values, target: Option<&str>) -> SubmitOutcome {
        let Some(target) = target else {
            return self.submission_failed("Missing target");
        };
        let (mut fields, assignee) = configs::edit_task_wizard_to_fields(values);
        let attachments = self.state.pending_attachments.clone();
        let count = attachments.len();
        if count > 0 {
            fields.attachments = Some(attachments);
        }
        self.emit("Updating task...", Token::Amber, MsgType::System);
        match self.backend.update_task(target, fields) {
            Ok(task) => {
                let clip = if count > 0 {
                    format!(" 📎{count}")
                } else {
                    String::new()
                };
                self.emit(
                    &format!("✓ Updated \"{}\"{clip}", task.title),
                    Token::Green,
                    MsgType::System,
                );
                if let Some(agent_id) = assignee
                    && let Err(error) = self.backend.assign_task(target, &agent_id)
                {
                    self.fail(&format!(
                        "Task {target} updated; assignment failed: {error}. Use explicit assignment"
                    ));
                }
                self.refresh_all(false);
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    /// The effort diagnostics of the agent just written, one yellow line
    /// each, like the launch warnings: shown at authoring so a requested
    /// level dispatch will ignore, or Codex effort with no model, is not
    /// discovered only at the next launch or dispatch.
    pub(crate) fn emit_agent_diagnostics(&mut self) {
        for warning in self.backend.take_agent_diagnostics() {
            self.emit(&format!("⚠ {warning}"), Token::Yellow, MsgType::System);
        }
    }

    fn submit_agent(&mut self, values: &Values) -> SubmitOutcome {
        let default_adapter = self.state.default_adapter.clone();
        let input = configs::agent_wizard_to_input(values, &default_adapter);
        self.emit(
            &format!("Creating agent \"{}\"...", input.name),
            Token::Amber,
            MsgType::System,
        );
        let command = input.opts.command.clone();
        match self
            .backend
            .add_agent(&input.name, &input.adapter, input.opts)
        {
            Ok(agent) => {
                let suffix = match command {
                    Some(command) if !command.is_empty() => {
                        format!(" · {}", crate::format::cap_line(&command, 60))
                    }
                    _ => String::new(),
                };
                self.emit(
                    &format!(
                        "✓ Created agent \"{}\" ({}, {}){suffix}",
                        agent.name, agent.id, agent.adapter
                    ),
                    Token::Green,
                    MsgType::System,
                );
                self.emit_agent_diagnostics();
                match input.team_id {
                    Some(team_id) => {
                        match self.backend.join_team(&team_id, &agent.id) {
                            Ok(team) => {
                            self.emit(
                                &format!("✓ Joined team \"{}\"", team.name),
                                Token::Green,
                                MsgType::System,
                            );
                            }
                            Err(error) => self.fail(&format!("Agent {} committed; team assignment failed: {error}. Use explicit team assignment",agent.id)),
                        }
                        self.refresh_all(true);
                    }
                    None => self.refresh_all(false),
                }
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    fn submit_edit_agent(&mut self, values: &Values, target: Option<&str>) -> SubmitOutcome {
        let Some(target) = target else {
            return self.submission_failed("Missing target");
        };
        let (fields, team_id) = configs::edit_agent_wizard_to_fields(values);
        let old_team = self
            .state
            .teams
            .iter()
            .find(|t| t.members.iter().any(|m| m.agent_id == target))
            .map(|t| t.id.clone());
        self.emit("Updating agent...", Token::Amber, MsgType::System);
        match self.backend.update_agent(target, fields) {
            Ok(agent) => {
                self.emit(
                    &format!("✓ Updated agent \"{}\"", agent.name),
                    Token::Green,
                    MsgType::System,
                );
                self.emit_agent_diagnostics();
                // A *skipped* Team step means "unchanged", not "leave".
                let new_team = if values.contains_key("team") {
                    team_id.clone().unwrap_or_default()
                } else {
                    old_team.clone().unwrap_or_default()
                };
                let mut team_ops = 0;
                if let Some(old) = old_team.as_deref()
                    && !old.is_empty()
                    && old != new_team
                {
                    match self.backend.leave_team(old, target) { Ok(team) => {
                        self.emit(
                            &format!("✓ Left team \"{}\"", team.name),
                            Token::Green,
                            MsgType::System,
                        );
                    }, Err(error) => self.fail(&format!("Agent {target} updated; team operation failed: {error}. Use explicit team assignment")) }
                    team_ops += 1;
                }
                if !new_team.is_empty() && Some(new_team.as_str()) != old_team.as_deref() {
                    match self.backend.join_team(&new_team, target) { Ok(team) => {
                        self.emit(
                            &format!("✓ Joined team \"{}\"", team.name),
                            Token::Green,
                            MsgType::System,
                        );
                    }, Err(error) => self.fail(&format!("Agent {target} updated; team operation failed: {error}. Use explicit team assignment")) }
                    team_ops += 1;
                }
                self.refresh_all(team_ops > 0);
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    fn submit_shop(&mut self, values: &Values) -> SubmitOutcome {
        let key = values.get("shop_template").cloned().unwrap_or_default();
        match orch_domain::get_shop_template_by_key(&key) {
            Some(template) => {
                let wizard = configs::agent_from_shop_wizard(
                    template,
                    &self.state.agents,
                    &self.state.teams,
                    &self.model_catalog,
                    &self.state.default_adapter,
                );
                self.close_wizard();
                self.install_wizard(wizard);
                SubmitOutcome::Advanced
            }
            None => self.submission_failed("No template selected"),
        }
    }

    fn submit_team(&mut self, values: &Values) -> SubmitOutcome {
        let input = configs::team_wizard_to_input(values);
        self.emit(
            &format!("Creating team \"{}\"...", input.name),
            Token::Amber,
            MsgType::System,
        );
        match self.backend.create_team(input) {
            Ok(team) => {
                self.emit(
                    &format!(
                        "✓ Created team \"{}\" ({}, {} members)",
                        team.name,
                        team.id,
                        team.members.len()
                    ),
                    Token::Green,
                    MsgType::System,
                );
                self.refresh_all(true);
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    fn submit_goal(&mut self, values: &Values) -> SubmitOutcome {
        let input = configs::goal_wizard_to_input(values);
        self.emit(
            &format!("Creating goal \"{}\"...", input.title),
            Token::Amber,
            MsgType::System,
        );
        match self.backend.create_goal(input) {
            Ok(goal) => {
                self.emit(
                    &format!("✓ Created goal \"{}\" ({})", goal.title, goal.id),
                    Token::Green,
                    MsgType::System,
                );
                self.refresh_all(false);
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    fn submit_edit_goal(&mut self, values: &Values, target: Option<&str>) -> SubmitOutcome {
        let Some(target) = target else {
            return self.submission_failed("Missing target");
        };
        let fields = configs::edit_goal_wizard_to_fields(values);
        self.emit("Updating goal...", Token::Amber, MsgType::System);
        match self.backend.update_goal(target, fields) {
            Ok(goal) => {
                self.emit(
                    &format!("✓ Updated goal \"{}\"", goal.title),
                    Token::Green,
                    MsgType::System,
                );
                self.refresh_all(false);
                SubmitOutcome::Committed
            }
            Err(err) => self.submission_failed(&err),
        }
    }

    fn submit_config(&mut self, values: &Values, setting: Option<&str>) -> SubmitOutcome {
        let Some(setting) = setting else {
            return self.submission_failed("Missing setting");
        };
        let result = match setting {
            "palette" => {
                let Some(palette) = values.get("palette").and_then(|v| parse_palette(v)) else {
                    return self.submission_failed("Invalid palette");
                };
                self.backend
                    .save_palette(palette)
                    .map(|()| self.state.palette = Palette::new(palette))
            }
            "activity-filter" => {
                let Some(preset) = values.get("activity_filter") else {
                    return self.submission_failed("Missing activity filter");
                };
                self.backend
                    .save_activity_filter(preset)
                    .map(|()| self.state.activity_filter = crate::messages::preset_types(preset))
            }
            "max-concurrent" => {
                let Some(raw) = values.get("max_concurrent") else {
                    return self.submission_failed("Invalid maximum concurrency");
                };
                if raw == configs::NO_RUN_CAP {
                    if self.state.max_concurrent.is_none() {
                        self.emit(
                            "Max concurrent agents: no cap",
                            Token::Green,
                            MsgType::System,
                        );
                        return SubmitOutcome::Committed;
                    }
                    return self.submission_failed("Invalid maximum concurrency");
                }
                let Some(parsed) = raw.parse::<u32>().ok().filter(|v| *v > 0) else {
                    return self.submission_failed("Invalid maximum concurrency");
                };
                self.backend
                    .save_max_concurrent(parsed)
                    .map(|()| self.state.max_concurrent = Some(parsed))
            }
            "prompt-mode" => {
                let Some(mode) = values
                    .get("prompt_mode")
                    .and_then(|v| v.parse::<orch_domain::PromptMode>().ok())
                else {
                    return self.submission_failed("Invalid prompt mode");
                };
                if self.state.prompt_mode_pending {
                    return self.submission_failed("Prompt mode change already in progress");
                }
                // Asynchronous: the outcome is reported when it arrives, not
                // as "Settings saved" here. A refused request keeps the
                // wizard open with the reason.
                if let Err(error) = self.backend.request_prompt_mode(Some(mode)) {
                    return self.submission_failed(&error);
                }
                self.state.prompt_mode_pending = true;
                self.emit(
                    &format!("Switching project prompt mode to {mode}…"),
                    Token::Amber,
                    MsgType::System,
                );
                return SubmitOutcome::Committed;
            }
            "notifications-toast" | "notifications-bell" => {
                let field = if setting == "notifications-toast" {
                    "notifications_toast"
                } else {
                    "notifications_bell"
                };
                let Some(value) = values
                    .get(field)
                    .filter(|v| matches!(v.as_str(), "true" | "false"))
                else {
                    return self.submission_failed("Invalid notification setting");
                };
                let mut notifications = self.state.notifications;
                if setting == "notifications-toast" {
                    notifications.toast = value == "true";
                } else {
                    notifications.bell = value == "true";
                }
                self.backend
                    .save_notifications(notifications)
                    .map(|()| self.state.notifications = notifications)
            }
            _ => return self.submission_failed("Unknown setting"),
        };
        if let Err(error) = result {
            return self.submission_failed(&error);
        }
        self.emit("Settings saved", Token::Green, MsgType::System);
        SubmitOutcome::Committed
    }

    pub fn change_palette(&mut self, palette: TuiPaletteName) {
        self.state.palette = Palette::new(palette);
        let _ = self.backend.save_palette(palette);
        self.emit(
            &format!("Palette: {}", palette.as_str()),
            Token::Green,
            MsgType::System,
        );
    }

    pub fn fail(&mut self, err: &str) {
        let text = format!("Failed: {err}");
        self.emit(&text, Token::Red, MsgType::Error);
    }

    // ── Project prompt mode ────────────────────────────────────────────────

    /// Start a project prompt-mode write: `None` toggles (`F3`), `Some` sets
    /// (the settings action). Refused while another write is pending. The
    /// header keeps the stored value until the outcome arrives, so nothing on
    /// screen claims a change that has not been written.
    pub fn request_prompt_mode(&mut self, target: Option<orch_domain::PromptMode>) {
        if self.state.prompt_mode_pending {
            self.refuse("Prompt mode change already in progress");
            return;
        }
        match self.backend.request_prompt_mode(target) {
            Ok(()) => {
                self.state.prompt_mode_pending = true;
                let next = target.unwrap_or_else(|| self.state.prompt_mode.toggled());
                self.emit(
                    &format!("Switching project prompt mode to {next}…"),
                    Token::Amber,
                    MsgType::System,
                );
            }
            Err(err) => self.prompt_mode_failed(&err),
        }
    }

    fn finish_prompt_mode_change(
        &mut self,
        result: crate::backend::BackendResult<orch_domain::PromptMode>,
    ) {
        self.state.prompt_mode_pending = false;
        match result {
            Ok(mode) => {
                self.state.prompt_mode = mode;
                let message = format!(
                    "Project prompt mode: {mode} — next dispatch; agent overrides retained"
                );
                self.emit(&message, Token::Green, MsgType::System);
                let now = self.now();
                self.state.push_toast(
                    crate::state::ToastKind::Done,
                    &format!("Project prompt mode: {mode}"),
                    "next dispatch; agent overrides retained",
                    now,
                );
            }
            Err(err) => self.prompt_mode_failed(&err),
        }
        // A pushed refresh may have skipped this view while the write was
        // pending. Its result cannot retire an external invalidation: read
        // the current mode after the usual debounce, even on refusal.
        if self.freshness.dirty().contains(View::PromptMode) {
            self.schedule_refresh();
        }
    }

    /// A refused or failed write: state is untouched, the reason is shown.
    fn prompt_mode_failed(&mut self, err: &str) {
        self.emit(
            &format!("Prompt mode unchanged: {err}"),
            Token::Red,
            MsgType::Error,
        );
        let now = self.now();
        self.state.push_toast(
            crate::state::ToastKind::Failed,
            "Prompt mode unchanged",
            err,
            now,
        );
    }

    // ── Clipboard ──────────────────────────────────────────────────────────

    /// Paste an image from the clipboard.
    pub fn paste_image(&mut self) {
        match self.backend.paste_image() {
            Ok(ClipboardPaste::Text) => {
                self.emit("Clipboard has text, not image", Token::Dim, MsgType::System)
            }
            Ok(ClipboardPaste::Empty) => {
                self.emit("Clipboard is empty", Token::Dim, MsgType::System)
            }
            Ok(ClipboardPaste::Image { path, bytes }) => {
                self.state.pending_attachments.push(path);
                let kb = (bytes as f64 / 1024.0).round() as i64;
                self.emit(
                    &format!("📎 Image attached ({kb}KB)"),
                    Token::Green,
                    MsgType::System,
                );
                let count = self.state.pending_attachments.len();
                if let Some(wizard) = self.state.wizard.as_mut() {
                    wizard.footer_extra = Some(format!("📎{count}"));
                }
            }
            Err(_) => self.emit("Clipboard paste failed", Token::Red, MsgType::Error),
        }
    }

    // ── Entity actions shared by keys and commands ─────────────────────────

    pub fn run_task_by_id(&mut self, id: &str) {
        let Some(task) = self.state.task_by_id(id).cloned() else {
            return;
        };
        if !crate::state::is_runnable(task.status) {
            let text = format!("Cannot run \"{}\" — status is {}", task.title, task.status);
            self.emit(&text, Token::Yellow, MsgType::System);
            return;
        }
        let text = format!("Running {id}...");
        self.emit(&text, Token::Amber, MsgType::System);
        match self.backend.run_task(id) {
            Ok(()) => {
                let text = format!("✓ Dispatched {id}");
                self.emit(&text, Token::Green, MsgType::System);
            }
            Err(err) => self.fail(&err),
        }
    }

    pub fn cancel_task_by_id(&mut self, id: &str) {
        let Some(task) = self.state.task_by_id(id).cloned() else {
            return;
        };
        if matches!(
            task.status,
            TaskStatus::Done | TaskStatus::Failed | TaskStatus::Cancelled
        ) {
            let text = format!("Cannot cancel — status is {}", task.status);
            self.emit(&text, Token::Yellow, MsgType::System);
            return;
        }
        let text = format!("Cancelling \"{}\"...", task.title);
        self.emit(&text, Token::Amber, MsgType::System);
        match self.backend.cancel_task(id) {
            Ok(()) => {
                let text = format!("✓ Cancelled \"{}\"", task.title);
                self.emit(&text, Token::Green, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => self.fail(&err),
        }
    }

    pub fn approve_task_by_id(&mut self, id: &str) {
        let Some(task) = self.state.task_by_id(id).cloned() else {
            return;
        };
        if task.status != TaskStatus::Review {
            let text = format!("Cannot approve — status is {}", task.status);
            self.emit(&text, Token::Yellow, MsgType::System);
            return;
        }
        match self.backend.approve_task(id) {
            Ok(()) => {
                let text = format!("✓ Approved \"{}\"", task.title);
                self.emit(&text, Token::Green, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => self.fail(&err),
        }
    }

    pub fn reject_task_by_id(&mut self, id: &str, feedback: Option<&str>) {
        let Some(task) = self.state.task_by_id(id).cloned() else {
            return;
        };
        if task.status != TaskStatus::Review {
            let text = format!("Cannot reject — status is {}", task.status);
            self.emit(&text, Token::Yellow, MsgType::System);
            return;
        }
        match self.backend.reject_task(id, feedback) {
            Ok(()) => {
                let text = format!("✓ Rejected \"{}\" → todo", task.title);
                self.emit(&text, Token::Green, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => self.fail(&err),
        }
    }

    pub fn delete_task_by_id(&mut self, id: &str) {
        let Some(task) = self.state.task_by_id(id).cloned() else {
            return;
        };
        if task.status == TaskStatus::InProgress {
            self.emit(
                "Cannot delete — task is running",
                Token::Yellow,
                MsgType::System,
            );
            return;
        }
        let now = self.now();
        let message =
            self.state
                .schedule_deletion(EntityType::Task, &task.id, &task.title, false, now);
        self.emit(&message, Token::Yellow, MsgType::System);
    }

    pub fn delete_agent_by_id(&mut self, id: &str) {
        let Some(agent) = self.state.agent_by_id(id).cloned() else {
            return;
        };
        let running = agent.status == orch_domain::AgentStatus::Running
            || self
                .state
                .orch_state
                .running
                .values()
                .any(|r| r.agent_id == agent.id);
        if running && !self.backend.can_force_stop_agent() {
            let text = format!(
                "Cannot delete — agent \"{}\" is running. Press S to stop first.",
                agent.name
            );
            self.emit(&text, Token::Yellow, MsgType::System);
            return;
        }
        let now = self.now();
        let message =
            self.state
                .schedule_deletion(EntityType::Agent, &agent.id, &agent.name, running, now);
        self.emit(&message, Token::Yellow, MsgType::System);
    }

    pub fn delete_goal_by_id(&mut self, id: &str) {
        let Some(goal) = self.state.goal_by_id(id).cloned() else {
            return;
        };
        let now = self.now();
        let message =
            self.state
                .schedule_deletion(EntityType::Goal, &goal.id, &goal.title, false, now);
        self.emit(&message, Token::Yellow, MsgType::System);
    }

    pub fn force_stop_selected_agent(&mut self) {
        let Some(agent) = self.state.selected_agent().cloned() else {
            return;
        };
        let running = agent.status == orch_domain::AgentStatus::Running
            || self
                .state
                .orch_state
                .running
                .values()
                .any(|r| r.agent_id == agent.id);
        if !running {
            let text = format!("Agent \"{}\" is not running", agent.name);
            self.emit(&text, Token::Yellow, MsgType::System);
            return;
        }
        match self.backend.force_stop_agent(&agent.id) {
            Ok(()) => {
                let text = format!("✓ Stopped \"{}\"", agent.name);
                self.emit(&text, Token::Green, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => self.fail(&err),
        }
    }

    pub fn toggle_autonomous_by_id(&mut self, id: &str) {
        let Some(agent) = self.state.agent_by_id(id).cloned() else {
            return;
        };
        let enabled = !agent.autonomous.unwrap_or(false);
        match self.backend.toggle_autonomous(&agent.id, enabled) {
            Ok(_) => {
                let text = format!(
                    "⟳ {} autonomous {}",
                    agent.name,
                    if enabled { "ON" } else { "OFF" }
                );
                self.emit(&text, Token::Cyan, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => self.fail(&err),
        }
    }

    pub fn set_goal_status(&mut self, id: &str, status: GoalStatus, force: bool) {
        match self.backend.update_goal_status(id, status, force) {
            Ok(goal) => {
                let text = format!("✓ Goal \"{}\" → {}", goal.title, status.as_str());
                self.emit(&text, Token::Green, MsgType::System);
                self.refresh_all(false);
            }
            Err(err) => self.fail(&err),
        }
    }

    /// Open or close the goal detail panel, loading the progress report.
    pub fn toggle_goal_detail(&mut self) {
        if self.state.detail_open() {
            self.state.detail = DetailPanel::None;
            self.state.goal_detail_scroll = 0;
            return;
        }
        let Some(goal) = self.state.selected_goal().cloned() else {
            return;
        };
        self.state.detail = DetailPanel::Entity;
        self.state.goal_detail_scroll = 0;
        // An empty report means "nothing recorded yet", not a failure, and
        // renders no `progress` section (BACKEND.md).
        self.state.goal_progress_report = self
            .backend
            .goal_progress(&goal.id)
            .ok()
            .filter(|report| !report.trim().is_empty());
    }
}

/// The tool name from a `tool_call` history payload: the `name` field when the
/// payload is a JSON object, the raw string when it is a bare name, and `tool`
/// when neither (`d?.name ?? 'tool'`).
fn tool_call_name(data: &str) -> String {
    if let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(data) {
        return match map.get("name").and_then(|v| v.as_str()) {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => "tool".to_string(),
        };
    }
    if data.trim().is_empty() {
        return "tool".to_string();
    }
    data.to_string()
}

fn classification_tokens(classification: format::Classification) -> (MsgType, Token) {
    let msg_type = match classification.kind {
        format::SummaryKind::Lifecycle => MsgType::Lifecycle,
        format::SummaryKind::Tool => MsgType::Tool,
        format::SummaryKind::Result => MsgType::Result,
        format::SummaryKind::Info => MsgType::Info,
        format::SummaryKind::Output => MsgType::Output,
    };
    let color = match classification.color {
        format::SummaryColor::Dim => Token::Dim,
        format::SummaryColor::Yellow => Token::Yellow,
        format::SummaryColor::Silver => Token::Silver,
    };
    (msg_type, color)
}

pub fn parse_palette(value: &str) -> Option<TuiPaletteName> {
    orch_domain::TUI_PALETTE_NAMES
        .into_iter()
        .find(|p| p.as_str() == value)
}

/// Whether the list changed, for entities that carry `updated_at`.
pub fn tasks_changed(prev: &[Task], next: &[Task]) -> bool {
    if prev.len() != next.len() {
        return true;
    }
    prev.iter()
        .zip(next)
        .any(|(a, b)| a.id != b.id || a.updated_at != b.updated_at)
}

pub fn goals_changed(prev: &[Goal], next: &[Goal]) -> bool {
    if prev.len() != next.len() {
        return true;
    }
    prev.iter()
        .zip(next)
        .any(|(a, b)| a.id != b.id || a.updated_at != b.updated_at)
}

/// An edit wizard whose assignee answer is still the assignee it opened with
/// submits no assignee: unchanged means omitted, so it is neither checked
/// against the roster nor sent again (a persisted assignment may since have
/// been disabled, and fixing a title must not need a reassignment).
fn keep_unchanged_assignee(values: &mut Values, opened_with: &Values) {
    if let (Some(answer), Some(opened)) = (values.get_mut("assignee"), opened_with.get("assignee"))
        && answer == opened
    {
        answer.clear();
    }
}

/// How the refusal message names an agent step.
fn agent_field_label(step_id: &str) -> &'static str {
    match step_id {
        "lead" => "team lead",
        "members" => "member",
        _ => "assignee",
    }
}

/// Agents have no `updated_at`, so the comparison must be **deep** — no
/// reference-equality shortcut.
pub fn agents_changed(prev: &[Agent], next: &[Agent]) -> bool {
    prev.len() != next.len() || prev != next
}

#[cfg(test)]
#[path = "timings_refresh_tests.rs"]
mod timings_refresh_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{FakeBackend, make_agent, make_task};
    use crate::clock::TestClock;
    use orch_domain::AgentStatus;

    fn app() -> App<FakeBackend, TestClock> {
        let clock = TestClock::new(0);
        App::new(FakeBackend::new(), clock)
    }

    #[test]
    fn entity_list_changed_detects_a_timestampless_field_change() {
        let mut before = make_agent("agt_1", "alpha", AgentStatus::Idle);
        let after_same = before.clone();
        assert!(!agents_changed(
            std::slice::from_ref(&before),
            std::slice::from_ref(&after_same)
        ));
        before.stats.total_runs = 5;
        assert!(agents_changed(
            std::slice::from_ref(&before),
            std::slice::from_ref(&after_same)
        ));
    }

    #[test]
    fn entity_list_changed_uses_ids_and_timestamps_for_tasks() {
        let a = make_task("tsk_1", "a", TaskStatus::Todo);
        let mut b = a.clone();
        assert!(!tasks_changed(
            std::slice::from_ref(&a),
            std::slice::from_ref(&b)
        ));
        b.updated_at = "2026-10-13T13:00:00.000Z".into();
        assert!(tasks_changed(
            std::slice::from_ref(&a),
            std::slice::from_ref(&b)
        ));
        assert!(tasks_changed(std::slice::from_ref(&a), &[]));
    }

    #[test]
    fn events_never_arm_a_refresh_and_invalidations_do() {
        let mut app = app();
        app.handle_event(&OrchestratorEvent::TaskAssigned {
            task_id: "tsk_1".into(),
            agent_id: "agt_1".into(),
        });
        assert_eq!(app.state.refresh_at, None, "the event alone reads nothing");
        app.observe(Observation::Changed {
            store: crate::backend::ObservedStore::Tasks,
            id: Some("tsk_1".into()),
            commit_seq: 1,
        });
        assert_eq!(app.state.refresh_at, Some(REFRESH_DEBOUNCE_MS));
    }

    #[test]
    fn agent_started_records_the_run_maps_before_formatting() {
        let mut app = app();
        app.handle_event(&OrchestratorEvent::AgentStarted {
            agent_id: "agt_1".into(),
            task_id: "tsk_1".into(),
            run_id: "run_1".into(),
        });
        app.handle_event(&OrchestratorEvent::AgentFileChanged {
            run_id: "run_1".into(),
            agent_id: "agt_1".into(),
            path: "src/lib.rs".into(),
        });
        app.state.flush_messages(0);
        let last = app.state.messages.last().unwrap();
        assert_eq!(last.task_id.as_deref(), Some("tsk_1"));
    }

    #[test]
    fn a_done_transition_raises_a_toast_without_a_bell() {
        let mut backend = FakeBackend::new();
        backend.tasks = vec![make_task("tsk_1", "Ship it", TaskStatus::Done)];
        let mut app = App::new(backend, TestClock::new(0));
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Done,
        });
        assert_eq!(app.state.toasts.len(), 1);
        assert_eq!(app.state.toasts[0].title, "Ship it");
        assert!(
            !app.backend
                .called(|c| matches!(c, crate::backend::Call::Bell))
        );
    }

    #[test]
    fn the_bell_rings_for_failed_and_review_only_when_enabled() {
        let mut backend = FakeBackend::new();
        backend.tasks = vec![make_task("tsk_1", "Ship it", TaskStatus::Failed)];
        backend.context.initial_notifications.bell = true;
        let mut app = App::new(backend, TestClock::new(0));
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Failed,
        });
        assert_eq!(
            app.backend
                .count(|c| matches!(c, crate::backend::Call::Bell)),
            1
        );
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Done,
        });
        assert_eq!(
            app.backend
                .count(|c| matches!(c, crate::backend::Call::Bell)),
            1,
            "done never rings"
        );
    }

    #[test]
    fn toast_false_suppresses_both_the_toast_and_the_flash() {
        let mut backend = FakeBackend::new();
        backend.context.initial_notifications.toast = false;
        let mut app = App::new(backend, TestClock::new(0));
        app.state.view = ViewId::Agents;
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Done,
        });
        assert!(app.state.toasts.is_empty());
        assert!(app.state.flash.is_none());
    }

    #[test]
    fn the_active_tasks_tab_never_flashes() {
        let mut app = app();
        app.state.view = ViewId::Tasks;
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Done,
        });
        assert!(app.state.flash.is_none());
        app.state.view = ViewId::Logs;
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Done,
        });
        assert_eq!(app.state.flash.unwrap().tab, ViewId::Tasks);
    }

    #[test]
    fn soft_delete_executes_only_after_the_window_and_the_sweep() {
        let mut backend = FakeBackend::new();
        backend.tasks = vec![make_task("tsk_1", "Doomed", TaskStatus::Todo)];
        let clock = TestClock::new(0);
        let mut app = App::new(backend, clock.clone());
        app.delete_task_by_id("tsk_1");
        clock.advance_ms(200);
        app.tick();
        assert!(
            !app.backend
                .called(|c| matches!(c, crate::backend::Call::DeleteTask(_)))
        );
        clock.advance_ms(6_000);
        app.tick();
        assert!(
            app.backend
                .called(|c| matches!(c, crate::backend::Call::DeleteTask(id) if id == "tsk_1"))
        );
    }

    #[test]
    fn undo_cancels_the_deletion_entirely() {
        let mut backend = FakeBackend::new();
        backend.tasks = vec![make_task("tsk_1", "Doomed", TaskStatus::Todo)];
        let clock = TestClock::new(0);
        let mut app = App::new(backend, clock.clone());
        app.delete_task_by_id("tsk_1");
        app.undo_deletion();
        clock.advance_ms(10_000);
        app.tick();
        assert!(
            !app.backend
                .called(|c| matches!(c, crate::backend::Call::DeleteTask(_)))
        );
        app.state.flush_messages(clock.now_ms());
        assert!(
            app.state
                .messages
                .iter()
                .any(|m| m.text.contains("restored"))
        );
    }

    #[test]
    fn undo_deletion_at_restores_the_banner_row_and_lets_the_others_expire() {
        let mut backend = FakeBackend::new();
        backend.tasks = vec![
            make_task("tsk_1", "First", TaskStatus::Todo),
            make_task("tsk_2", "Second", TaskStatus::Todo),
        ];
        let clock = TestClock::new(0);
        let mut app = App::new(backend, clock.clone());
        app.delete_task_by_id("tsk_1");
        app.delete_task_by_id("tsk_2");
        assert_eq!(app.state.pending_deletions.len(), 2);

        // Banner row 0 is "First"; `undo_deletion`'s LIFO would restore
        // "Second" instead.
        app.undo_deletion_at(0);
        app.state.flush_messages(clock.now_ms());
        assert!(
            app.state
                .messages
                .iter()
                .any(|m| m.text.contains("\"First\" restored"))
        );
        clock.advance_ms(10_000);
        app.tick();
        assert!(
            !app.backend
                .called(|c| matches!(c, crate::backend::Call::DeleteTask(id) if id == "tsk_1"))
        );
        assert!(
            app.backend
                .called(|c| matches!(c, crate::backend::Call::DeleteTask(id) if id == "tsk_2"))
        );
    }

    #[test]
    fn undo_deletion_with_nothing_pending_is_a_no_op() {
        let mut app = App::new(FakeBackend::new(), TestClock::new(0));
        app.undo_deletion();
        app.undo_deletion_at(0);
        assert!(app.state.messages.is_empty());
    }

    #[test]
    fn a_running_task_is_never_deletable() {
        let mut backend = FakeBackend::new();
        backend.tasks = vec![make_task("tsk_1", "Busy", TaskStatus::InProgress)];
        let mut app = App::new(backend, TestClock::new(0));
        app.delete_task_by_id("tsk_1");
        assert!(app.state.pending_deletions.is_empty());
        app.state.flush_messages(0);
        assert!(
            app.state
                .messages
                .iter()
                .any(|m| m.text == "Cannot delete — task is running")
        );
    }

    #[test]
    fn a_running_agent_carries_needs_force_stop_and_stops_only_at_execution() {
        let mut backend = FakeBackend::new();
        backend.agents = vec![make_agent("agt_1", "alpha", AgentStatus::Running)];
        let clock = TestClock::new(0);
        let mut app = App::new(backend, clock.clone());
        app.delete_agent_by_id("agt_1");
        assert!(app.state.pending_deletions[0].needs_force_stop);
        assert!(
            !app.backend
                .called(|c| matches!(c, crate::backend::Call::ForceStopAgent(_)))
        );
        clock.advance_ms(6_000);
        app.tick();
        assert!(
            app.backend
                .called(|c| matches!(c, crate::backend::Call::ForceStopAgent(_)))
        );
        assert!(
            app.backend
                .called(|c| matches!(c, crate::backend::Call::DeleteAgent(_)))
        );
    }

    #[test]
    fn deleting_a_running_agent_without_the_stop_capability_is_refused() {
        let mut backend = FakeBackend::new();
        backend.agents = vec![make_agent("agt_1", "alpha", AgentStatus::Running)];
        backend.can_force_stop_agent = false;
        let mut app = App::new(backend, TestClock::new(0));
        app.delete_agent_by_id("agt_1");
        assert!(app.state.pending_deletions.is_empty());
        app.state.flush_messages(0);
        assert!(
            app.state
                .messages
                .iter()
                .any(|m| m.text.contains("is running. Press S to stop first."))
        );
    }

    #[test]
    fn onboarding_dismisses_five_seconds_after_completion_exactly_once() {
        let clock = TestClock::new(0);
        let mut app = App::new(FakeBackend::new(), clock.clone());
        app.state.onboarding = OnboardingStep::RunStarted;
        app.handle_event(&OrchestratorEvent::TaskStatusChanged {
            task_id: "tsk_1".into(),
            from: TaskStatus::InProgress,
            to: TaskStatus::Done,
        });
        assert_eq!(app.state.onboarding, OnboardingStep::Completed);
        clock.advance_ms(4_999);
        app.tick();
        assert_eq!(app.state.onboarding, OnboardingStep::Completed);
        clock.advance_ms(1);
        app.tick();
        assert_eq!(app.state.onboarding, OnboardingStep::Dismissed);
        clock.advance_ms(10_000);
        app.tick();
        assert_eq!(
            app.backend
                .count(|c| matches!(c, crate::backend::Call::CompleteOnboarding)),
            1
        );
    }

    #[test]
    fn the_animation_tick_advances_every_120ms() {
        let clock = TestClock::new(0);
        let mut app = App::new(FakeBackend::new(), clock.clone());
        app.tick();
        assert_eq!(app.state.tick, 0);
        clock.advance_ms(360);
        app.tick();
        assert_eq!(app.state.tick, 3);
    }

    #[test]
    fn an_update_check_installs_once_in_the_background() {
        let mut backend = FakeBackend::new();
        backend.pending_update = Some("1.2.3".into());
        let mut app = App::new(backend, TestClock::new(0));
        app.tick();
        assert_eq!(app.state.latest_version.as_deref(), Some("1.2.3"));
        app.backend.pending_update = Some("1.2.3".into());
        app.tick();
        assert_eq!(
            app.backend
                .count(|c| matches!(c, crate::backend::Call::BackgroundInstall(_))),
            1
        );
    }

    #[test]
    fn no_launch_banner_claims_disk_polling() {
        // Every dashboard is a daemon client fed by push; nothing polls.
        let mut backend = FakeBackend::new();
        backend.context.observer_mode = true;
        let mut app = App::new(backend, TestClock::new(0));
        app.state.flush_messages(0);
        assert!(app.state.messages.is_empty(), "{:?}", app.state.messages);
    }

    #[test]
    fn a_watch_error_is_announced_on_launch() {
        let mut backend = FakeBackend::new();
        backend.context.watch_error = Some("lock held".into());
        let mut app = App::new(backend, TestClock::new(0));
        app.state.flush_messages(0);
        assert_eq!(
            app.state.messages[0].text,
            "Watch mode failed: lock held. Tasks will not auto-dispatch."
        );
    }

    #[test]
    fn pasting_an_image_attaches_it_and_updates_the_footer() {
        let mut backend = FakeBackend::new();
        backend.clipboard = ClipboardPaste::Image {
            path: "/tmp/orch-paste/clipboard-1.png".into(),
            bytes: 2_048,
        };
        let mut app = App::new(backend, TestClock::new(0));
        app.open_task_wizard();
        app.paste_image();
        assert_eq!(app.state.pending_attachments.len(), 1);
        assert_eq!(
            app.state.wizard.as_ref().unwrap().footer_extra.as_deref(),
            Some("📎1")
        );
        app.state.flush_messages(0);
        assert!(
            app.state
                .messages
                .iter()
                .any(|m| m.text == "📎 Image attached (2KB)")
        );
    }

    #[test]
    fn clipboard_text_and_empty_report_without_attaching() {
        let mut backend = FakeBackend::new();
        backend.clipboard = ClipboardPaste::Text;
        let mut app = App::new(backend, TestClock::new(0));
        app.paste_image();
        assert!(app.state.pending_attachments.is_empty());
        app.state.flush_messages(0);
        assert!(
            app.state
                .messages
                .iter()
                .any(|m| m.text == "Clipboard has text, not image")
        );
    }

    #[test]
    fn confirming_discard_clears_pending_attachments() {
        let mut backend = FakeBackend::new();
        backend.clipboard = ClipboardPaste::Image {
            path: "/tmp/x.png".into(),
            bytes: 10,
        };
        let mut app = App::new(backend, TestClock::new(0));
        app.open_task_wizard();
        app.paste_image();
        app.cancel_wizard();
        assert_eq!(app.state.pending_attachments, ["/tmp/x.png"]);
        assert!(app.state.wizard_sessions.pending_leave.is_some());
        app.resolve_wizard_leave(crate::wizard::LeaveChoice::Discard);
        assert!(app.state.pending_attachments.is_empty());
        assert!(app.state.wizard.is_none());
    }
}

#[cfg(test)]
mod retry_gesture_tests {
    use super::*;
    use crate::backend::{Call, FakeBackend, make_task};
    use crate::clock::TestClock;
    use crate::hit::ZoneKind;
    use crate::state::{InputMode, ViewId};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::crossterm::event::{
        Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent,
        MouseEventKind,
    };

    fn app(retried: bool) -> App<FakeBackend, TestClock> {
        let backend = FakeBackend::new().with_tasks(vec![
            make_task("one", "Task one", TaskStatus::Todo),
            make_task("two", "Task two", TaskStatus::Todo),
        ]);
        let mut app = App::new(backend, TestClock::new(10_000));
        app.batch_ms = 0;
        if retried {
            app.begin_retry_gesture();
        }
        app
    }

    fn key(app: &mut App<FakeBackend, TestClock>, ch: char) {
        app.handle_terminal_event(Event::Key(KeyEvent::new(
            KeyCode::Char(ch),
            KeyModifiers::NONE,
        )));
    }

    fn assert_no_action(app: &App<FakeBackend, TestClock>, at: i64) {
        assert!(
            app.backend.calls.is_empty(),
            "retry press at +{at} ms acted"
        );
        assert!(
            !app.state
                .messages
                .iter()
                .any(|m| m.text.contains("Running ")
                    || m.text.contains("Dispatched")
                    || m.text.contains("Failed:")),
            "retry press at +{at} ms emitted a task action or error"
        );
    }

    fn assert_run_selected(app: &mut App<FakeBackend, TestClock>) {
        let id = app.state.selected_task().unwrap().id.clone();
        let before = app.backend.calls.len();
        key(app, 'r');
        assert_eq!(
            &app.backend.calls[before..],
            &[Call::RunTask(id)],
            "a deliberate run key must act after the retry gesture ends"
        );
    }

    #[test]
    fn retry_gesture_drops_double_presses_at_50_150_and_400_ms() {
        let mut app = app(true);
        for at in [50, 150, 400] {
            app.clock.set_ms(10_000 + at);
            key(&mut app, 'r');
            assert_no_action(&app, at);
        }
    }

    #[test]
    fn retry_gesture_drops_a_key_held_for_three_seconds() {
        let mut app = app(true);
        for at in (33..=3_003).step_by(33) {
            app.clock.set_ms(10_000 + at);
            key(&mut app, 'r');
            assert_no_action(&app, at);
        }
        app.clock.advance_ms(1_000);
        assert_run_selected(&mut app);
    }

    #[test]
    fn retry_gesture_runs_after_one_second_of_silence_at_the_inclusive_boundary() {
        let mut app = app(true);
        app.clock.advance_ms(1_000);
        assert_run_selected(&mut app);
    }

    #[test]
    fn retry_gesture_restarts_silence_on_each_dropped_press() {
        let mut app = app(true);
        app.clock.advance_ms(999);
        key(&mut app, 'r');
        assert_no_action(&app, 999);
        app.clock.advance_ms(999);
        key(&mut app, 'r');
        assert_no_action(&app, 1_998);
        app.clock.advance_ms(1_000);
        assert_run_selected(&mut app);
    }

    #[test]
    fn retry_gesture_another_key_acts_and_ends_the_gesture() {
        let mut app = app(true);
        key(&mut app, 'j');
        assert_eq!(app.state.task_selected, 1, "the other key acts immediately");
        assert_run_selected(&mut app);
    }

    #[test]
    fn retry_gesture_a_mouse_press_acts_and_ends_the_gesture() {
        for complete_click in [false, true] {
            let mut app = app(true);
            app.state.mouse.enabled = true;
            let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
            let mut hits = None;
            terminal
                .draw(|frame| hits = Some(crate::views::draw(frame, &app)))
                .unwrap();
            app.set_hits(hits.unwrap());
            let rect = app
                .state
                .mouse
                .hits
                .zones()
                .iter()
                .find(|zone| zone.kind == ZoneKind::TaskRow { selection: 1 })
                .unwrap()
                .rect;
            let mut event = MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: rect.x,
                row: rect.y,
                modifiers: KeyModifiers::NONE,
            };
            app.handle_terminal_event(Event::Mouse(event));
            assert_eq!(
                app.state.mouse.press_cell,
                Some((rect.x, rect.y)),
                "the mouse press acts normally"
            );
            if complete_click {
                event.kind = MouseEventKind::Up(MouseButton::Left);
                app.handle_terminal_event(Event::Mouse(event));
                assert_eq!(
                    app.state.task_selected, 1,
                    "the click keeps its usual release action"
                );
            }
            // A run immediately after Down must work too, before any Up.
            assert_run_selected(&mut app);
        }
    }

    #[test]
    fn retry_gesture_a_paste_acts_and_ends_the_gesture() {
        let mut app = app(false);
        app.handle_key(KeyEvent::new(KeyCode::Char('k'), KeyModifiers::CONTROL));
        assert_eq!(app.state.input_mode, InputMode::Keyword);
        app.begin_retry_gesture();
        app.handle_terminal_event(Event::Paste("Task".into()));
        assert_eq!(
            app.state.keyword(ViewId::Tasks),
            "Task",
            "paste acts normally"
        );
        key(&mut app, 'r');
        assert_eq!(
            app.state.keyword(ViewId::Tasks),
            "Taskr",
            "immediate r acts after paste"
        );
        // Paste in normal mode has no action, but still ends the gesture.
        let mut app = self::app(true);
        app.handle_terminal_event(Event::Paste(String::new()));
        assert_run_selected(&mut app);
    }

    #[test]
    fn retry_gesture_uppercase_r_is_the_same_retry_key() {
        let mut app = app(true);
        app.clock.advance_ms(400);
        key(&mut app, 'R');
        assert_no_action(&app, 400);
        app.clock.advance_ms(999);
        key(&mut app, 'r');
        assert_no_action(&app, 1_399);
    }

    #[test]
    fn retry_gesture_control_and_alt_keys_are_untouched_and_end_the_gesture() {
        for modifiers in [KeyModifiers::CONTROL, KeyModifiers::ALT] {
            let event = Event::Key(KeyEvent::new(KeyCode::Char('r'), modifiers));
            let mut baseline = app(false);
            baseline.handle_terminal_event(event.clone());
            let mut app = app(true);
            app.handle_terminal_event(event);
            assert_eq!(
                app.backend.calls, baseline.backend.calls,
                "{modifiers:?} r acts normally"
            );
            assert_eq!(app.state.messages, baseline.state.messages);
            assert_run_selected(&mut app);
        }
    }

    #[test]
    fn retry_gesture_first_start_runs_an_immediate_r() {
        assert_run_selected(&mut app(false));
    }

    #[test]
    fn retry_gesture_a_backward_clock_step_ends_the_gesture() {
        let mut app = app(true);
        app.clock.set_ms(9_999);
        assert_run_selected(&mut app);
    }

    #[test]
    fn retry_gesture_resize_and_focus_neither_end_nor_extend_it() {
        for event in [Event::Resize(40, 14), Event::FocusGained, Event::FocusLost] {
            let mut app = app(true);
            app.clock.advance_ms(900);
            app.handle_terminal_event(event.clone());
            key(&mut app, 'r');
            assert_no_action(&app, 900);
            // In a separate gesture the same event cannot extend the deadline.
            let mut app = self::app(true);
            app.clock.advance_ms(900);
            app.handle_terminal_event(event);
            app.clock.advance_ms(100);
            assert_run_selected(&mut app);
        }
    }

    #[test]
    fn retry_gesture_release_and_repeat_keep_the_existing_ignore_semantics() {
        for kind in [KeyEventKind::Release, KeyEventKind::Repeat] {
            let mut app = app(true);
            app.clock.advance_ms(900);
            let mut event = KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE);
            event.kind = kind;
            app.handle_terminal_event(Event::Key(event));
            assert_no_action(&app, 900);
            app.clock.advance_ms(100);
            assert_run_selected(&mut app);
        }
    }

    #[test]
    fn uncapped_project_displays_no_cap_and_saves_nothing_by_default() {
        let context = crate::backend::LaunchContext {
            initial_max_concurrent: None,
            ..crate::backend::LaunchContext::default()
        };
        let backend = FakeBackend::new().with_context(context);
        let mut app = App::new(backend, TestClock::new(10_000));
        assert_eq!(app.state.max_concurrent, None);

        app.open_config_wizard("max-concurrent");
        let wizard = app.state.wizard.as_ref().expect("wizard open");
        let options = wizard.options();
        assert_eq!(options[0].value, configs::NO_RUN_CAP);
        assert_eq!(options[0].label, "No cap");
        assert_eq!(wizard.select_index(), 0);
        assert_eq!(wizard.current_value(), configs::NO_RUN_CAP);

        app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        assert!(app.state.wizard.is_none());
        assert_eq!(app.state.max_concurrent, None);
        assert!(
            !app.backend
                .called(|c| matches!(c, Call::SaveMaxConcurrent(_))),
            "accepting No cap must not invent or write a run cap"
        );
    }

    #[test]
    fn uncapped_project_can_explicitly_set_a_run_cap() {
        let context = crate::backend::LaunchContext {
            initial_max_concurrent: None,
            ..crate::backend::LaunchContext::default()
        };
        let backend = FakeBackend::new().with_context(context);
        let mut app = App::new(backend, TestClock::new(10_000));

        app.open_config_wizard("max-concurrent");
        // Move from "No cap" (0) -> "1 agent" (1) -> "2 agents" (2).
        app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

        assert!(app.state.wizard.is_none());
        assert_eq!(app.state.max_concurrent, Some(2));
        assert!(
            app.backend
                .called(|c| matches!(c, Call::SaveMaxConcurrent(2))),
            "explicit numeric selection saves the chosen cap"
        );
    }
}
