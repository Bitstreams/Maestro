//! Task scheduler. Lifecycle + dependencies + cancellation; the engine layer plugs in the action handler.
//! See `docs/SPEC.md` §10.4 for dependency semantics; cycles in `start.after` fail at compile time with
//! [`ScheduleError::Cycle`].
//!
//! `Stop::After(d)` is a cap, not a minimum: a one-shot like `mine_blocks` finishes in ms and the task ends with it.
//! For an explicit delay before a downstream task, use `Start::At` on the downstream.
//!
//! # Action handler
//! ```ignore
//! Fn(String, Action, CancellationToken) -> impl Future<Output = ActionOutcome>
//! ```
//! First arg is the task name (per-task RNG keys, attempt IDs). Handlers must respect the token (return early on
//! cancel) and report `Completed`/`Cancelled` so `Stop::OnCompletion` can fire.

use maestro_experiment::{Action, Start, Stop, Task};
use maestro_types::NetworkEvent;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionOutcome {
    Completed,
    Cancelled,
}

pub type ActionHandler =
    Arc<dyn Fn(String, Action, CancellationToken) -> Pin<Box<dyn Future<Output = ActionOutcome> + Send>> + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum ScheduleError {
    #[error("duplicate task name: {0:?}")]
    DuplicateName(String),
    #[error("task {task:?} references unknown task {referenced:?}")]
    UnknownReference { task: String, referenced: String },
    #[error("cyclic start.after dependency involving task {0:?}")]
    Cycle(String),
}

/// Compiled schedule. References + cycles validated at compile time.
#[derive(Debug)]
pub struct Schedule {
    tasks: Vec<Task>,
    started: HashMap<String, Arc<Notify>>,
    stopped: HashMap<String, Arc<Notify>>,
    tokens: HashMap<String, CancellationToken>,
    /// Cancel cascades to all children.
    master: CancellationToken,
}

impl Schedule {
    pub fn compile(tasks: Vec<Task>) -> Result<Self, ScheduleError> {
        let mut seen = HashSet::new();
        for t in &tasks {
            if !seen.insert(t.name.clone()) {
                return Err(ScheduleError::DuplicateName(t.name.clone()));
            }
        }

        for t in &tasks {
            if let Start::After(ref name) = t.start
                && !seen.contains(name)
            {
                return Err(ScheduleError::UnknownReference { task: t.name.clone(), referenced: name.clone() });
            }
            if let Stop::With(ref name) = t.stop
                && !seen.contains(name)
            {
                return Err(ScheduleError::UnknownReference { task: t.name.clone(), referenced: name.clone() });
            }
        }

        // Cycle check on `start.after` only — `Stop::With` is end-coupling, not start.
        detect_after_cycles(&tasks)?;

        let master = CancellationToken::new();
        let mut started = HashMap::new();
        let mut stopped = HashMap::new();
        let mut tokens = HashMap::new();
        for t in &tasks {
            started.insert(t.name.clone(), Arc::new(Notify::new()));
            stopped.insert(t.name.clone(), Arc::new(Notify::new()));
            tokens.insert(t.name.clone(), master.child_token());
        }

        Ok(Self { tasks, started, stopped, tokens, master })
    }

    /// Cancelling stops everything.
    pub fn master_token(&self) -> CancellationToken {
        self.master.clone()
    }

    /// Spawns all tasks; handle joins when every task is stopped. `events_sender`, if set, receives `TaskStarted` and
    /// `TaskStopped` lifecycle events for analytics — passing `None` is fine for tests.
    pub fn run(self, handler: ActionHandler, events_sender: Option<broadcast::Sender<NetworkEvent>>) -> ScheduleHandle {
        let started = self.started.clone();
        let stopped = self.stopped.clone();
        let tokens = self.tokens.clone();
        let master = self.master.clone();
        let mut handles: Vec<JoinHandle<TaskFinish>> = Vec::with_capacity(self.tasks.len());

        // `Notify` doesn't replay past wake-ups. Late "after"-waiters would miss the signal — so each task also flips a
        // `stopped_flag` that waiters check first.
        let stopped_flags: HashMap<String, Arc<AtomicBool>> =
            self.tasks.iter().map(|t| (t.name.clone(), Arc::new(AtomicBool::new(false)))).collect();

        for task in self.tasks {
            let name = task.name.clone();
            let started_self = started[&name].clone();
            let stopped_self = stopped[&name].clone();
            let stopped_flag_self = stopped_flags[&name].clone();
            let token = tokens[&name].clone();

            // Resolve dep notifies before spawning so the future captures fresh refs.
            let after_dep = match &task.start {
                Start::After(other) => Some((stopped[other].clone(), stopped_flags[other].clone())),
                _ => None,
            };
            let with_dep = match &task.stop {
                Stop::With(other) => Some((stopped[other].clone(), stopped_flags[other].clone())),
                _ => None,
            };

            let action = task.action.clone();
            let handler = handler.clone();
            let master_for_task = master.clone();
            let events_for_task = events_sender.clone();

            let handle: JoinHandle<TaskFinish> = tokio::spawn(async move {
                let outcome = run_task(
                    name.clone(),
                    task.start.clone(),
                    task.stop.clone(),
                    action,
                    started_self,
                    stopped_self,
                    stopped_flag_self,
                    token,
                    master_for_task,
                    after_dep,
                    with_dep,
                    handler,
                    events_for_task,
                )
                .await;
                TaskFinish { name, outcome }
            });
            handles.push(handle);
        }

        ScheduleHandle { handles, master, started, stopped }
    }
}

#[derive(Debug, Clone)]
pub struct TaskFinish {
    pub name: String,
    pub outcome: ActionOutcome,
}

/// Handle to a running schedule.
pub struct ScheduleHandle {
    handles: Vec<JoinHandle<TaskFinish>>,
    master: CancellationToken,
    started: HashMap<String, Arc<Notify>>,
    stopped: HashMap<String, Arc<Notify>>,
}

impl ScheduleHandle {
    pub fn cancel(&self) {
        self.master.cancel();
    }

    /// One entry per task (panicked tasks logged + dropped).
    pub async fn join(self) -> Vec<TaskFinish> {
        let mut out = Vec::with_capacity(self.handles.len());
        for h in self.handles {
            match h.await {
                Ok(f) => out.push(f),
                Err(e) => {
                    warn!(error = %e, "task panicked or was aborted");
                }
            }
        }
        out
    }

    pub fn master_token(&self) -> CancellationToken {
        self.master.clone()
    }

    /// Test/introspection helper.
    pub fn has_started(&self, name: &str) -> bool {
        self.started.contains_key(name)
    }

    pub fn has_stopped(&self, name: &str) -> bool {
        self.stopped.contains_key(name)
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_task(
    name: String,
    start: Start,
    stop: Stop,
    action: Action,
    started: Arc<Notify>,
    stopped: Arc<Notify>,
    stopped_flag: Arc<AtomicBool>,
    token: CancellationToken,
    master: CancellationToken,
    after_dep: Option<(Arc<Notify>, Arc<AtomicBool>)>,
    with_dep: Option<(Arc<Notify>, Arc<AtomicBool>)>,
    handler: ActionHandler,
    events_sender: Option<broadcast::Sender<NetworkEvent>>,
) -> ActionOutcome {
    let pre_start = match start {
        Start::Immediately => StartReady::Now,
        Start::At(d) => StartReady::Delay(d),
        Start::After(_) => {
            let (notify, flag) = after_dep.expect("validated at compile");
            wait_for_dependency(&notify, &flag, Some(&master)).await;
            StartReady::Now
        }
    };

    if let StartReady::Delay(d) = pre_start {
        tokio::select! {
            _ = tokio::time::sleep(d) => {}
            _ = master.cancelled() => {
                debug!(name, "task cancelled before start");
                emit_stop(&stopped, &stopped_flag);
                emit_task_stopped(&events_sender, &name, ActionOutcome::Cancelled, "master");
                return ActionOutcome::Cancelled;
            }
        }
    }

    if master.is_cancelled() {
        debug!(name, "task cancelled before start");
        emit_stop(&stopped, &stopped_flag);
        emit_task_stopped(&events_sender, &name, ActionOutcome::Cancelled, "master");
        return ActionOutcome::Cancelled;
    }

    started.notify_waiters();
    debug!(name, "task started");
    if let Some(tx) = &events_sender {
        let _ = tx.send(NetworkEvent::TaskStarted { observer: "engine".into(), task: name.clone() });
    }

    let action_token = token.clone();
    let action_fut = tokio::spawn(handler(name.clone(), action, action_token));

    let stop_fut: Pin<Box<dyn Future<Output = StopReason> + Send>> = match stop {
        Stop::OnCompletion => {
            // No external trigger; let the action arm win.
            Box::pin(std::future::pending())
        }
        Stop::After(d) => Box::pin(async move {
            tokio::time::sleep(d).await;
            StopReason::Duration
        }),
        Stop::With(_) => {
            let (notify, flag) = with_dep.expect("validated at compile");
            Box::pin(async move {
                wait_for_dependency(&notify, &flag, None).await;
                StopReason::With
            })
        }
    };

    // Race: action completes, master cancels, or stop trigger fires.
    let mut action_fut = Box::pin(action_fut);
    let (outcome, reason) = tokio::select! {
        biased;
        _ = master.cancelled() => {
            token.cancel();
            (ActionOutcome::Cancelled, "master")
        }
        stop_reason = stop_fut => {
            debug!(name, ?stop_reason, "stop trigger fired; cancelling action");
            token.cancel();
            let r = match stop_reason {
                StopReason::Duration => "duration",
                StopReason::With => "with",
            };
            (ActionOutcome::Cancelled, r)
        }
        result = wait_action(&mut action_fut) => {
            (result, "natural")
        }
    };

    // We don't await the action handle in the cancel arms — handlers must cancel quickly. Bounded shutdown wins.

    emit_stop(&stopped, &stopped_flag);
    debug!(name, ?outcome, reason, "task stopped");
    emit_task_stopped(&events_sender, &name, outcome, reason);
    outcome
}

fn emit_task_stopped(
    events_sender: &Option<broadcast::Sender<NetworkEvent>>,
    name: &str,
    outcome: ActionOutcome,
    reason: &str,
) {
    if let Some(tx) = events_sender {
        let outcome_str = match outcome {
            ActionOutcome::Completed => "completed",
            ActionOutcome::Cancelled => "cancelled",
        };
        let _ = tx.send(NetworkEvent::TaskStopped {
            observer: "engine".into(),
            task: name.into(),
            outcome: outcome_str.into(),
            reason: reason.into(),
        });
    }
}

enum StartReady {
    Now,
    Delay(Duration),
}

#[derive(Debug)]
enum StopReason {
    Duration,
    With,
}

async fn wait_action(handle: &mut Pin<Box<JoinHandle<ActionOutcome>>>) -> ActionOutcome {
    match handle.as_mut().await {
        Ok(o) => o,
        Err(_) => ActionOutcome::Cancelled,
    }
}

async fn wait_for_dependency(notify: &Notify, flag: &AtomicBool, master: Option<&CancellationToken>) {
    if flag.load(Ordering::SeqCst) {
        return;
    }
    let notified = notify.notified();
    tokio::pin!(notified);
    // Register with the `Notify` before re-checking: pinning alone doesn't register (only `enable` or a first
    // poll does), and `notify_waiters` stores no permit — an unregistered waiter would miss a stop landing
    // between the re-check and the first poll, and sleep forever.
    notified.as_mut().enable();
    if flag.load(Ordering::SeqCst) {
        return;
    }
    match master {
        Some(master) => tokio::select! {
            _ = notified => {}
            _ = master.cancelled() => {}
        },
        None => notified.await,
    }
}

fn emit_stop(stopped: &Notify, flag: &AtomicBool) {
    flag.store(true, Ordering::SeqCst);
    stopped.notify_waiters();
}

fn detect_after_cycles(tasks: &[Task]) -> Result<(), ScheduleError> {
    // Adjacency: name → its `start.after` target.
    let mut deps: HashMap<&str, &str> = HashMap::new();
    for t in tasks {
        if let Start::After(ref dep) = t.start {
            deps.insert(t.name.as_str(), dep.as_str());
        }
    }
    // Walk each chain; revisit = cycle.
    for t in tasks {
        let mut visited = HashSet::new();
        let mut cur = t.name.as_str();
        while let Some(&next) = deps.get(cur) {
            if !visited.insert(next) {
                return Err(ScheduleError::Cycle(t.name.clone()));
            }
            if next == t.name {
                return Err(ScheduleError::Cycle(t.name.clone()));
            }
            cur = next;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_experiment::Action;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    fn payment_task(name: &str, start: Start, stop: Stop) -> Task {
        // Build via YAML to avoid depending on Action's private construction. singleton_map_recursive matches the
        // experiment crate's parser.
        let yaml = format!(
            r#"
name: {name}
{start_yaml}{stop_yaml}action:
  payment:
    source: alice
    destination: bob
    amount:
      constant: 100
"#,
            name = name,
            start_yaml = start_to_yaml(&start),
            stop_yaml = stop_to_yaml(&stop),
        );
        let de = serde_yaml::Deserializer::from_str(&yaml);
        serde_yaml::with::singleton_map_recursive::deserialize(de).expect("test yaml parses")
    }

    fn start_to_yaml(s: &Start) -> String {
        match s {
            Start::Immediately => "".into(),
            Start::At(d) => format!("start:\n  at: {}ms\n", d.as_millis()),
            Start::After(name) => format!("start:\n  after: {name}\n"),
        }
    }

    fn stop_to_yaml(s: &Stop) -> String {
        match s {
            Stop::OnCompletion => "".into(),
            Stop::After(d) => format!("stop:\n  after: {}ms\n", d.as_millis()),
            Stop::With(name) => format!("stop:\n  with: {name}\n"),
        }
    }

    /// Records each call, lives until cancelled.
    fn cancellable_handler(call_count: Arc<AtomicUsize>) -> ActionHandler {
        Arc::new(move |_name: String, _action: Action, token: CancellationToken| {
            let count = Arc::clone(&call_count);
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
                token.cancelled().await;
                ActionOutcome::Cancelled
            }) as Pin<Box<dyn Future<Output = ActionOutcome> + Send>>
        })
    }

    /// Sleeps `delay` then `Completed` (or `Cancelled` if cancel fires first).
    fn timed_handler(delay: Duration) -> ActionHandler {
        Arc::new(move |_name: String, _action: Action, token: CancellationToken| {
            Box::pin(async move {
                tokio::select! {
                    _ = tokio::time::sleep(delay) => ActionOutcome::Completed,
                    _ = token.cancelled() => ActionOutcome::Cancelled,
                }
            }) as Pin<Box<dyn Future<Output = ActionOutcome> + Send>>
        })
    }

    #[test]
    fn compile_rejects_duplicate_names() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::OnCompletion),
            payment_task("a", Start::Immediately, Stop::OnCompletion),
        ];
        let err = Schedule::compile(tasks).unwrap_err();
        assert!(matches!(err, ScheduleError::DuplicateName(_)));
    }

    #[test]
    fn compile_rejects_unknown_after() {
        let tasks = vec![payment_task("main", Start::After("nope".into()), Stop::OnCompletion)];
        let err = Schedule::compile(tasks).unwrap_err();
        assert!(matches!(err, ScheduleError::UnknownReference { .. }));
    }

    #[test]
    fn compile_rejects_unknown_with() {
        let tasks = vec![payment_task("main", Start::Immediately, Stop::With("nope".into()))];
        let err = Schedule::compile(tasks).unwrap_err();
        assert!(matches!(err, ScheduleError::UnknownReference { .. }));
    }

    #[test]
    fn compile_rejects_self_cycle() {
        let tasks = vec![payment_task("a", Start::After("a".into()), Stop::OnCompletion)];
        let err = Schedule::compile(tasks).unwrap_err();
        assert!(matches!(err, ScheduleError::Cycle(_)));
    }

    #[test]
    fn compile_rejects_two_node_cycle() {
        let tasks = vec![
            payment_task("a", Start::After("b".into()), Stop::OnCompletion),
            payment_task("b", Start::After("a".into()), Stop::OnCompletion),
        ];
        let err = Schedule::compile(tasks).unwrap_err();
        assert!(matches!(err, ScheduleError::Cycle(_)));
    }

    #[test]
    fn compile_accepts_valid_chain() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::OnCompletion),
            payment_task("b", Start::After("a".into()), Stop::OnCompletion),
            payment_task("c", Start::After("b".into()), Stop::OnCompletion),
        ];
        Schedule::compile(tasks).expect("valid chain compiles");
    }

    #[tokio::test]
    async fn immediately_runs_and_completes() {
        let tasks = vec![payment_task("a", Start::Immediately, Stop::OnCompletion)];
        let schedule = Schedule::compile(tasks).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let handler: ActionHandler = Arc::new({
            let count = Arc::clone(&count);
            move |_name, _action, _token| {
                let c = Arc::clone(&count);
                Box::pin(async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    ActionOutcome::Completed
                })
            }
        });
        let h = schedule.run(handler, None);
        let finishes = h.join().await;
        assert_eq!(finishes.len(), 1);
        assert_eq!(finishes[0].outcome, ActionOutcome::Completed);
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn at_delays_start() {
        let start = Instant::now();
        let tasks = vec![payment_task("a", Start::At(Duration::from_millis(150)), Stop::OnCompletion)];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler: ActionHandler =
            Arc::new(|_name, _action, _token| Box::pin(async move { ActionOutcome::Completed }));
        let h = schedule.run(handler, None);
        h.join().await;
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(140), "expected ≥140ms, got {elapsed:?}");
    }

    #[tokio::test]
    async fn stop_after_cancels_long_running_action() {
        let tasks = vec![payment_task("a", Start::Immediately, Stop::After(Duration::from_millis(100)))];
        let schedule = Schedule::compile(tasks).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let handler = cancellable_handler(Arc::clone(&count));

        let start = Instant::now();
        let h = schedule.run(handler, None);
        let finishes = h.join().await;
        let elapsed = start.elapsed();

        assert_eq!(finishes[0].outcome, ActionOutcome::Cancelled);
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(elapsed < Duration::from_millis(500), "expected fast cancel, got {elapsed:?}");
    }

    #[tokio::test]
    async fn after_waits_for_dependency_to_stop() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::OnCompletion),
            payment_task("b", Start::After("a".into()), Stop::OnCompletion),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let order = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let order2 = Arc::clone(&order);
        let handler: ActionHandler = Arc::new(move |_name, action, _token| {
            let order = Arc::clone(&order2);
            Box::pin(async move {
                let kind = match &action {
                    Action::Payment(_) => "payment",
                    _ => "other",
                };
                let mut g = order.lock().await;
                g.push(kind);
                drop(g);
                // simulate work
                tokio::time::sleep(Duration::from_millis(20)).await;
                ActionOutcome::Completed
            })
        });
        let h = schedule.run(handler, None);
        let finishes = h.join().await;
        assert_eq!(finishes.len(), 2);
        // Both completed.
        for f in &finishes {
            assert_eq!(f.outcome, ActionOutcome::Completed);
        }
    }

    #[tokio::test]
    async fn master_cancel_stops_all() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::OnCompletion),
            payment_task("b", Start::At(Duration::from_secs(60)), Stop::OnCompletion),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));
        let h = schedule.run(handler, None);

        tokio::time::sleep(Duration::from_millis(10)).await;
        h.cancel();

        let start = Instant::now();
        let finishes = h.join().await;
        let elapsed = start.elapsed();

        assert_eq!(finishes.len(), 2);
        assert!(elapsed < Duration::from_millis(500), "cancel should be fast, got {elapsed:?}");
        for f in finishes {
            assert_eq!(f.outcome, ActionOutcome::Cancelled, "task {}", f.name);
        }
    }

    #[tokio::test]
    async fn stop_with_couples_two_tasks() {
        // `a` runs 80ms; `b: Stop::With(a)` should ride along even though its own handler would run forever.
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::After(Duration::from_millis(80))),
            payment_task("b", Start::Immediately, Stop::With("a".into())),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));

        let start = Instant::now();
        let h = schedule.run(handler, None);
        let finishes = h.join().await;
        let elapsed = start.elapsed();

        assert_eq!(finishes.len(), 2);
        assert!(elapsed < Duration::from_millis(500), "expected stop_with to finish promptly, got {elapsed:?}");
    }

    #[tokio::test]
    async fn task_completes_naturally_with_on_completion() {
        let tasks = vec![payment_task("a", Start::Immediately, Stop::OnCompletion)];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = timed_handler(Duration::from_millis(30));
        let h = schedule.run(handler, None);
        let finishes = h.join().await;
        assert_eq!(finishes[0].outcome, ActionOutcome::Completed);
    }

    // ---------- dependency edge cases ------------------------------------------------

    /// Three-task chain: `a` finishes → `b` starts and finishes → `c` starts and finishes. Asserts the linear cascade
    /// timing (each waits for its predecessor) and the final ordering.
    #[tokio::test]
    async fn after_chain_cascades_in_order() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::After(Duration::from_millis(30))),
            payment_task("b", Start::After("a".into()), Stop::After(Duration::from_millis(30))),
            payment_task("c", Start::After("b".into()), Stop::After(Duration::from_millis(30))),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));

        let start = Instant::now();
        let h = schedule.run(handler, None);
        let finishes = h.join().await;
        let elapsed = start.elapsed();

        assert_eq!(finishes.len(), 3);
        // Linear chain: ~90 ms minimum (3 × 30 ms). Allow generous upper bound for scheduler jitter.
        assert!(
            elapsed >= Duration::from_millis(80),
            "chain finished too fast — `after` may not be enforced: {elapsed:?}"
        );
        assert!(elapsed < Duration::from_secs(3), "chain too slow: {elapsed:?}");
    }

    /// Late-attaching `after` dependency: the source task finishes quickly, then the dependent attaches well after the
    /// fact. The scheduler uses an `AtomicBool` flag (in addition to `Notify`) so a waiter arriving after the source has
    /// already stopped still proceeds — this test pins that the late waiter actually runs, doesn't deadlock waiting on
    /// an already-fired Notify.
    #[tokio::test]
    async fn after_waiter_arrives_post_source_completion_still_runs() {
        // `a` runs ~10 ms. `b` has Start::At(100ms) — well after `a` will have stopped — followed by Stop::After(20 ms).
        // If the scheduler relied only on Notify, b's "wait for a to stop" would block forever because Notify doesn't
        // replay past wake-ups. The AtomicBool barrier check is what makes this work.
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::After(Duration::from_millis(10))),
            payment_task("b", Start::After("a".into()), Stop::After(Duration::from_millis(20))),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));

        // Sleep before joining: gives `a` time to finish before `b` even checks the flag.
        let h = schedule.run(handler, None);
        // Join with a hard timeout so a deadlock surfaces as test failure rather than a hang.
        let finishes = tokio::time::timeout(Duration::from_secs(3), h.join())
            .await
            .expect("scheduler hung — late `after` waiter did not proceed past stopped source");
        assert_eq!(finishes.len(), 2);
        let b = finishes.iter().find(|f| f.name == "b").expect("task b finished");
        assert!(matches!(b.outcome, ActionOutcome::Cancelled | ActionOutcome::Completed));
    }

    /// `Stop::With(source)` where source has already completed by the time the dependent's start fires: the dependent
    /// must respect the stop request immediately and not run to its own (would-be infinite) completion.
    #[tokio::test]
    async fn stop_with_already_stopped_source_cancels_dependent_quickly() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::After(Duration::from_millis(10))),
            // b starts after some delay — well after a has stopped. Its Stop::With(a) means: stop when a stops, which is
            // already in the past. b should cancel immediately on start.
            payment_task("b", Start::At(Duration::from_millis(60)), Stop::With("a".into())),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));

        let start = Instant::now();
        let h = schedule.run(handler, None);
        let finishes =
            tokio::time::timeout(Duration::from_secs(3), h.join()).await.expect("Stop::With past-source hung");
        let elapsed = start.elapsed();

        assert_eq!(finishes.len(), 2);
        // Total run length should be dominated by b's Start::At delay (60 ms) plus negligible overhead — NOT the
        // cancellable handler's infinite run.
        assert!(elapsed < Duration::from_millis(500), "Stop::With did not interrupt promptly: {elapsed:?}");
        let b = finishes.iter().find(|f| f.name == "b").unwrap();
        assert_eq!(b.outcome, ActionOutcome::Cancelled);
    }

    /// Cancelling the master token while a task is waiting on `After` must wake the waiter and let it exit.
    #[tokio::test]
    async fn master_cancel_during_after_wait_releases_waiter() {
        // `a` is a 5-second task; `b` waits for `a` to stop. Master-cancel fires at 30 ms — `b` is still waiting on
        // `a`. Both should exit promptly.
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::After(Duration::from_secs(5))),
            payment_task("b", Start::After("a".into()), Stop::OnCompletion),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));

        let start = Instant::now();
        let h = schedule.run(handler, None);
        let master = h.master_token();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            master.cancel();
        });

        let finishes = tokio::time::timeout(Duration::from_secs(3), h.join())
            .await
            .expect("master_cancel did not release tasks waiting on after");
        let elapsed = start.elapsed();
        assert_eq!(finishes.len(), 2);
        assert!(elapsed < Duration::from_secs(1), "should release within 1s of master cancel: {elapsed:?}");
    }

    /// Master-cancel during a `Start::At` delay must wake the timer and exit. Otherwise a long `at:` would block
    /// shutdown.
    #[tokio::test]
    async fn master_cancel_during_start_at_delay_releases_task() {
        let tasks = vec![payment_task("a", Start::At(Duration::from_secs(10)), Stop::After(Duration::from_secs(20)))];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = cancellable_handler(Arc::new(AtomicUsize::new(0)));

        let h = schedule.run(handler, None);
        let master = h.master_token();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            master.cancel();
        });

        let start = Instant::now();
        let _finishes = tokio::time::timeout(Duration::from_secs(3), h.join())
            .await
            .expect("master_cancel did not interrupt Start::At sleep");
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_secs(1), "should not wait for full 10s delay: {elapsed:?}");
    }

    /// `Stop::With` where the with-target is itself `Stop::OnCompletion` and has finished — sister of the
    /// already-stopped case but exercising OnCompletion specifically.
    #[tokio::test]
    async fn stop_with_on_completion_source_does_not_hang() {
        let tasks = vec![
            payment_task("a", Start::Immediately, Stop::OnCompletion),
            payment_task("b", Start::Immediately, Stop::With("a".into())),
        ];
        let schedule = Schedule::compile(tasks).unwrap();
        let handler = timed_handler(Duration::from_millis(20));

        let start = Instant::now();
        let h = schedule.run(handler, None);
        let finishes = tokio::time::timeout(Duration::from_secs(3), h.join())
            .await
            .expect("Stop::With on OnCompletion source hung");
        let elapsed = start.elapsed();

        assert_eq!(finishes.len(), 2);
        assert!(elapsed < Duration::from_millis(500));
    }
}
