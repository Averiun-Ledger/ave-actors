//! # Actor runner
//!
//! Drives one actor incarnation: lifecycle hooks, message loop, supervision,
//! shutdown pipeline and guaranteed cleanup. A runner keeps its
//! [`ActorInstanceId`] across supervised restarts; a new actor created at the
//! same path gets a new identifier, so late cleanup from an old runner can
//! never touch its successor.

use crate::{
    ActorPath, Error,
    actor::{
        Actor, ActorContext, ActorLifecycle, ActorRef, ChildAction, ChildError,
        ChildErrorReceiver, ChildErrorSender, Handler, OverflowStrategy,
        SpawnedTasks, validate_mailbox_capacity, validate_max_timers,
        validate_optional_timeout, validate_timeout,
    },
    handler::{Envelope, HandleHelper, MailboxReceiver, catch_panic, mailbox},
    instance::ActorInstanceId,
    sink::Sink,
    supervision::{RetryStrategy, SupervisionStrategy},
    system::SystemRef,
    timer::TimerScheduler,
};

use dashmap::DashMap;
use std::{
    any::Any,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    select,
    sync::{mpsc, oneshot},
    task::AbortHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

/// Full type name used as the metrics label.
///
/// The full `std::any::type_name` keeps homonymous types from different
/// modules (and different generic instantiations) in separate series. The
/// number of distinct types is static, so this does not create per-instance
/// cardinality.
#[cfg(feature = "prometheus")]
pub fn actor_type_name<A: Actor>() -> Arc<str> {
    Arc::from(std::any::type_name::<A>())
}

const fn strategy_label(strategy: &SupervisionStrategy) -> &'static str {
    match strategy {
        SupervisionStrategy::Stop => "Stop",
        SupervisionStrategy::Retry(strategy) => match strategy {
            crate::supervision::Strategy::NoInterval(_) => "NoInterval",
            crate::supervision::Strategy::Interval(_) => "Interval",
            crate::supervision::Strategy::Exponential(_) => "Exponential",
            crate::supervision::Strategy::CustomIntervalStrategy(_) => "Custom",
        },
    }
}

/// Control signal used by the runner and supervision loop.
///
/// The bounded channel only carries [`StopSignal::Fault`]; normal stop is
/// an idempotent cancellation token so repeated `tell_stop` calls cannot
/// queue unbounded work. `Stop` remains as the supervision-interrupt marker.
pub enum StopSignal {
    /// Normal stop request (never sent through the fault channel).
    Stop,
    /// Stop caused by a fatal fault reported to the parent.
    Fault(Box<dyn Any + Send + Sync>),
}

pub type StopReceiver = mpsc::Receiver<StopSignal>;

struct ArmedTerminationFailpoint {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

/// A deterministic pause between watcher notification and completion.
///
/// This is test infrastructure exposed through `ActorRef`, but hidden from
/// the public documentation. Dropping the guard releases the runner.
#[doc(hidden)]
pub struct TerminationFailpoint {
    entered: std::sync::mpsc::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
}

impl TerminationFailpoint {
    /// Waits until the runner has notified watchers.
    pub fn wait(&self) -> Result<(), Error> {
        self.entered
            .recv_timeout(Duration::from_secs(2))
            .map_err(|_| Error::Timeout {
                duration: Duration::from_secs(2),
            })
    }

    /// Allows the runner to finish its cleanup.
    pub fn release(self) {
        let _ = self.release.send(());
    }
}

impl Drop for TerminationFailpoint {
    fn drop(&mut self) {
        let _ = self.release.send(());
    }
}

/// Shared termination bookkeeping cold-path state.
struct TerminationState {
    failpoint: Option<ArmedTerminationFailpoint>,
    stop_waiters: Vec<oneshot::Sender<()>>,
}

/// Cloneable stop channel handle plus the incarnation lifecycle tokens.
///
/// `termination_started` fires before watcher notification so `watch` can
/// close the registration race. The completion token is cancelled only after
/// the runner has removed the actor from the registry, shut down timers and
/// spawned tasks, notified watchers and finished `post_stop`. `closed()` and
/// every `ask_stop` wait on it, so they cannot observe a half-terminated actor.
#[derive(Clone)]
pub struct StopSender {
    fault_sender: mpsc::Sender<StopSignal>,
    stop_requested: CancellationToken,
    termination_started: CancellationToken,
    completion: CancellationToken,
    shutdown_incomplete: Arc<AtomicBool>,
    /// Test failpoint plus confirmations registered by
    /// `ActorContext::stop(Some(...))`; resolved by cleanup without spawning
    /// one task per waiter.
    termination_state: Arc<Mutex<TerminationState>>,
    abort: Arc<Mutex<Option<AbortHandle>>>,
}

impl StopSender {
    fn new(
        fault_sender: mpsc::Sender<StopSignal>,
        stop_requested: CancellationToken,
        termination_started: CancellationToken,
        completion: CancellationToken,
    ) -> Self {
        Self {
            fault_sender,
            stop_requested,
            termination_started,
            completion,
            shutdown_incomplete: Arc::new(AtomicBool::new(false)),
            termination_state: Arc::new(Mutex::new(TerminationState {
                failpoint: None,
                stop_waiters: Vec::new(),
            })),
            abort: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) fn register_stop_waiter(&self, waiter: oneshot::Sender<()>) {
        let mut state = self
            .termination_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.completion.is_cancelled() {
            drop(state);
            let _ = waiter.send(());
        } else {
            state.stop_waiters.push(waiter);
        }
    }

    pub(crate) fn termination_started(&self) -> bool {
        self.termination_started.is_cancelled()
    }

    pub(crate) fn mark_incomplete(&self) {
        self.shutdown_incomplete.store(true, Ordering::SeqCst);
    }

    fn is_incomplete(&self) -> bool {
        self.shutdown_incomplete.load(Ordering::SeqCst)
    }

    pub(crate) fn arm_termination_failpoint(&self) -> TerminationFailpoint {
        let (entered_sender, entered) = std::sync::mpsc::channel();
        let (release, release_receiver) = std::sync::mpsc::channel();
        let mut state = self
            .termination_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.failpoint.is_some() {
            warn!("Replacing an already armed termination failpoint");
        }
        state.failpoint = Some(ArmedTerminationFailpoint {
            entered: entered_sender,
            release: release_receiver,
        });
        drop(state);
        TerminationFailpoint { entered, release }
    }

    pub(crate) fn set_abort(&self, handle: AbortHandle) {
        *self
            .abort
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(handle);
    }

    /// Forcibly cancels the runner task. The cleanup guard still removes the
    /// actor, stops timers/tasks, notifies watchers and cancels completion.
    pub(crate) fn abort(&self) {
        if let Some(handle) = self
            .abort
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
        {
            handle.abort();
        }
    }

    /// Requests a stop without blocking. Repeating it is a no-op.
    pub(crate) fn request_stop(&self) {
        self.stop_requested.cancel();
    }

    /// Reports a fatal fault without blocking. The bounded fault channel
    /// surfaces a full queue as [`Error::MailboxFull`]; the caller can retry
    /// rather than losing the fault silently.
    pub(crate) fn send_fault(
        &self,
        fault: Box<dyn Any + Send + Sync>,
    ) -> Result<(), Error> {
        self.fault_sender
            .try_send(StopSignal::Fault(fault))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::MailboxFull,
                mpsc::error::TrySendError::Closed(_) => Error::ActorStopped,
            })
    }

    /// Waits for the incarnation's complete cleanup.
    pub async fn closed(&self) {
        self.completion.cancelled().await;
    }

    /// Returns `true` only after the incarnation's complete cleanup.
    pub fn is_closed(&self) -> bool {
        self.completion.is_cancelled()
    }
}

/// Stop channel plus optional acknowledgement timeout for this actor.
#[derive(Clone)]
pub struct StopHandle {
    sender: StopSender,
    timeout: Option<Duration>,
}

impl StopHandle {
    pub const fn new(sender: StopSender, timeout: Option<Duration>) -> Self {
        Self { sender, timeout }
    }

    pub fn sender(&self) -> StopSender {
        self.sender.clone()
    }

    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    /// Installs the runner's abort handle. Shared by every clone of this
    /// handle, including the copies held by the system registries.
    pub(crate) fn set_abort(&self, handle: AbortHandle) {
        self.sender.set_abort(handle);
    }

    /// Forcibly aborts the runner task, if it is still running.
    pub(crate) fn abort(&self) {
        self.sender.abort();
    }

    /// Requests a stop and waits for the full cleanup, aborting the runner
    /// when the configured timeout expires.
    ///
    /// Returns `true` when cleanup completed within the deadline.
    pub(crate) async fn stop_and_wait(&self) -> bool {
        self.sender.request_stop();
        let clean = match self.timeout {
            Some(timeout) => {
                match tokio::time::timeout(timeout, self.sender.closed()).await
                {
                    Ok(()) => true,
                    Err(_) => false,
                }
            }
            None => {
                self.sender.closed().await;
                true
            }
        };
        if clean {
            return !self.sender.is_incomplete();
        }

        warn!(
            timeout_ms = self.timeout.map(|t| t.as_millis()).unwrap_or(0),
            "Actor did not stop within its deadline; forcing cancellation"
        );
        self.abort();
        // The cleanup guard runs when the aborted future is dropped and
        // cancels the completion token. Bound the wait so a task stuck in
        // synchronous user code cannot hang shutdown forever.
        let _ =
            tokio::time::timeout(Duration::from_secs(1), self.sender.closed())
                .await;
        false
    }
}

/// Snapshot of the actor configuration used by one runner.
///
/// Associated functions may read atomics and return different values on each
/// call. Reading and validating them exactly once guarantees that the values
/// used for the mailbox, timers, stop handles and timeouts are the validated
/// ones.
#[derive(Clone, Debug)]
pub struct ActorRuntimeConfig {
    pub mailbox_capacity: usize,
    pub overflow_strategy: OverflowStrategy,
    pub startup_timeout: Option<Duration>,
    pub stop_timeout: Option<Duration>,
    pub mailbox_drain_timeout: Duration,
    pub event_drain_timeout: Duration,
    pub max_timers: usize,
    pub supervision_strategy: SupervisionStrategy,
}

/// Actor runner.
pub struct ActorRunner<A: Actor> {
    path: ActorPath,
    instance: ActorInstanceId,
    actor: A,
    lifecycle: ActorLifecycle,
    supervision_strategy: SupervisionStrategy,
    config: ActorRuntimeConfig,
    completion: CancellationToken,
    ever_started: bool,
    restart_mode: RestartMode,
    receiver: MailboxReceiver<A>,

    // Root actors are stopped by operators/system shutdown; children by their parent.
    stop_requested: CancellationToken,
    stop_receiver: StopReceiver,
    // Shared with children so they can report errors/faults back to this actor.
    error_sender: ChildErrorSender<A::ChildError, A::ChildFault>,
    // Parent information passed by this actor's parent; used by `get_parent` and
    // to report faults.
    parent_info: Option<crate::parent_ref::ParentInfo>,
    // Fault received through StopSignal::Fault; reported to the parent in Failed.
    pending_fault: Option<Box<dyn Any + Send + Sync>>,
    // Receives error/fault notifications from child actors.
    error_receiver: ChildErrorReceiver<A::ChildError, A::ChildFault>,

    stop_signal: bool,
    sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
    /// Middleware snapshotted from the system at init. Empty in the
    /// common case, when the hot path below skips every hook.
    interceptors: Vec<Arc<dyn crate::middleware::Interceptor>>,
    /// Optional Prometheus metrics collection shared by the actor system.
    #[cfg(feature = "prometheus")]
    metrics: Option<Arc<crate::metrics::ActorMetrics>>,
    /// Full actor type name used as a Prometheus label.
    #[cfg(feature = "prometheus")]
    actor_type: Arc<str>,
    /// Cached root scope used as a Prometheus label.
    #[cfg(feature = "prometheus")]
    scope: Arc<str>,
    /// Pre-created per-message metric handles (hot path without lookups).
    #[cfg(feature = "prometheus")]
    message_metrics: Option<crate::metrics::MessageMetricHandles>,
    /// Pre-resolved opt-in failure and drain detail counters.
    #[cfg(feature = "prometheus")]
    detail_metrics: Option<crate::metrics::RunnerDetailMetricHandles>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestartMode {
    /// Use the actor's local supervision strategy.
    Normal,
    /// The parent explicitly asked for a restart: bypass a local `Stop`.
    Forced,
}

enum SupervisionOutcome {
    Restarted,
    Stop,
    Interrupted(StopSignal),
}

/// Keeps `actor_active` at one for the lifetime of a started runner.
///
/// The guard is stored with the cleanup resources, so aborting the runner
/// future still runs `Drop` after cleanup and supervised restarts never
/// oscillate the gauge.
#[cfg(feature = "prometheus")]
struct ActiveMetricGuard {
    metrics: Arc<crate::metrics::ActorMetrics>,
    scope: Arc<str>,
    actor_type: Arc<str>,
}

#[cfg(feature = "prometheus")]
impl ActiveMetricGuard {
    fn new(
        metrics: &Arc<crate::metrics::ActorMetrics>,
        scope: &Arc<str>,
        actor_type: &Arc<str>,
    ) -> Self {
        metrics.inc_actor_active(Arc::clone(scope), Arc::clone(actor_type));
        Self {
            metrics: Arc::clone(metrics),
            scope: Arc::clone(scope),
            actor_type: Arc::clone(actor_type),
        }
    }
}

#[cfg(feature = "prometheus")]
impl Drop for ActiveMetricGuard {
    fn drop(&mut self) {
        self.metrics.dec_actor_active(
            Arc::clone(&self.scope),
            Arc::clone(&self.actor_type),
        );
    }
}

/// Resources whose asynchronous cleanup must finish before completion.
struct CleanupResources<A: Actor + Handler<A>> {
    path: ActorPath,
    instance: ActorInstanceId,
    system: SystemRef,
    timers: TimerScheduler<A>,
    spawned: Arc<SpawnedTasks>,
    sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
    event_drain_timeout: Duration,
    termination_started: CancellationToken,
    completion: CancellationToken,
    shutdown_incomplete: Arc<AtomicBool>,
    termination_state: Arc<Mutex<TerminationState>>,
    #[cfg(feature = "prometheus")]
    active_metric: Option<ActiveMetricGuard>,
}

/// Guarantees cleanup when `init` returns, panics or is aborted.
///
/// Dropping the guard only starts cleanup. The completion token is cancelled
/// by `run_cleanup` after every join and registry update has finished.
struct RunnerCleanup<A: Actor + Handler<A>> {
    resources: Option<CleanupResources<A>>,
}

impl<A: Actor + Handler<A>> RunnerCleanup<A> {
    /// Starts cleanup on an independent task. Aborting the runner can cancel
    /// the wait in `finish`, but it cannot cancel the cleanup itself.
    fn spawn(
        resources: CleanupResources<A>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        resources.timers.shutdown();
        resources.spawned.abort_all();
        let path = resources.path.clone();
        let incomplete = Arc::clone(&resources.shutdown_incomplete);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            incomplete.store(true, Ordering::SeqCst);
            error!(path = %path, "No Tokio runtime for actor cleanup");
            return None;
        };
        // Spawning from a Drop guard must not panic if the runtime is already
        // shutting down. If cleanup cannot start, the actor remains registered
        // and its completion remains pending instead of reporting a false end.
        std::panic::catch_unwind(AssertUnwindSafe(|| {
            runtime.spawn(run_cleanup(resources))
        }))
        .map_or_else(
            |_| {
                incomplete.store(true, Ordering::SeqCst);
                error!(path = %path, "Could not spawn actor cleanup task");
                None
            },
            Some,
        )
    }

    async fn finish(mut self) {
        let Some(resources) = self.resources.take() else {
            return;
        };
        let path = resources.path.clone();
        let incomplete = Arc::clone(&resources.shutdown_incomplete);
        if let Some(handle) = Self::spawn(resources)
            && let Err(error) = handle.await
        {
            incomplete.store(true, Ordering::SeqCst);
            error!(path = %path, %error, "Actor cleanup task failed");
        }
    }
}

impl<A: Actor + Handler<A>> Drop for RunnerCleanup<A> {
    fn drop(&mut self) {
        if let Some(resources) = self.resources.take() {
            drop(Self::spawn(resources));
        }
    }
}

async fn run_cleanup<A: Actor + Handler<A>>(resources: CleanupResources<A>) {
    let CleanupResources {
        path,
        instance,
        system,
        timers,
        spawned,
        sinks,
        event_drain_timeout,
        termination_started,
        completion,
        shutdown_incomplete,
        termination_state,
        #[cfg(feature = "prometheus")]
            active_metric: _active_metric,
    } = resources;

    // Signal every resource before waiting for any one of them.
    timers.shutdown();
    spawned.abort_all();
    let descendants = system.request_descendant_stop(&path, instance);
    let sink_values: Vec<Sink<A::SinkEvent>> =
        sinks.iter().map(|entry| entry.value().clone()).collect();

    spawned.abort_and_wait().await;
    if !timers.shutdown_and_wait().await {
        shutdown_incomplete.store(true, Ordering::SeqCst);
    }

    let mut children = tokio::task::JoinSet::new();
    for handle in descendants {
        children.spawn(async move {
            let clean = handle.stop_and_wait().await;
            if !clean {
                // A missed deadline is reported as Incomplete, but it never
                // makes completion fire while the descendant is still alive.
                handle.sender().closed().await;
            }
            clean
        });
    }
    while let Some(result) = children.join_next().await {
        match result {
            Ok(true) => {}
            Ok(false) => {
                shutdown_incomplete.store(true, Ordering::SeqCst);
            }
            Err(error) => {
                shutdown_incomplete.store(true, Ordering::SeqCst);
                error!(path = %path, %error, "Descendant cleanup task failed");
            }
        }
    }

    let deadline = tokio::time::Instant::now() + event_drain_timeout;
    let mut draining = tokio::task::JoinSet::new();
    for sink in sink_values {
        draining.spawn(async move { sink.shutdown(deadline).await });
    }
    while let Some(result) = draining.join_next().await {
        match result {
            Ok(true) | Ok(false) => {
                // A sink can report failed event delivery or a bounded drain
                // after its workers were already aborted and joined. That is
                // observable through Sink::shutdown, not an incomplete actor
                // runner. Only an actual cleanup JoinError affects the system.
            }
            Err(error) => {
                shutdown_incomplete.store(true, Ordering::SeqCst);
                error!(path = %path, %error, "Sink cleanup task failed");
            }
        }
    }

    system.remove_actor(&path, instance);
    termination_started.cancel();
    system.notify_watchers(&path, instance);
    let failpoint = termination_state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .failpoint
        .take();
    if let Some(failpoint) = failpoint {
        let _ = failpoint.entered.send(());
        let _ = failpoint.release.recv();
    }
    #[cfg(feature = "prometheus")]
    drop(_active_metric);
    completion.cancel();
    let waiters = {
        let mut state = termination_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        std::mem::take(&mut state.stop_waiters)
    };
    for waiter in waiters {
        let _ = waiter.send(());
    }
}

impl<A> ActorRunner<A>
where
    A: Actor + Handler<A>,
{
    /// Creates a new actor runner and the actor reference.
    ///
    /// Returns an error if the actor configuration is invalid, for example if
    /// the requested mailbox capacity is outside the allowed range.
    pub(crate) fn create(
        path: ActorPath,
        actor: A,
        parent_info: Option<crate::parent_ref::ParentInfo>,
        stop_channel_size: usize,
        #[cfg(feature = "prometheus")] metrics: Option<
            Arc<crate::metrics::ActorMetrics>,
        >,
    ) -> Result<(Self, ActorRef<A>, StopSender), Error> {
        let config = ActorRuntimeConfig {
            mailbox_capacity: A::mailbox_capacity(),
            overflow_strategy: A::mailbox_overflow_strategy(),
            startup_timeout: A::startup_timeout(),
            stop_timeout: A::stop_timeout(),
            mailbox_drain_timeout: A::mailbox_drain_timeout(),
            event_drain_timeout: A::event_drain_timeout(),
            max_timers: A::max_timers(),
            supervision_strategy: A::supervision_strategy(),
        };
        validate_mailbox_capacity(config.mailbox_capacity)?;
        validate_optional_timeout(
            "actor startup_timeout",
            config.startup_timeout,
        )?;
        validate_optional_timeout("actor stop_timeout", config.stop_timeout)?;
        validate_timeout(
            "actor mailbox_drain_timeout",
            config.mailbox_drain_timeout,
        )?;
        validate_timeout(
            "actor event_drain_timeout",
            config.event_drain_timeout,
        )?;
        validate_max_timers(config.max_timers)?;
        config.supervision_strategy.validate()?;

        let instance = ActorInstanceId::next();
        let termination_started = CancellationToken::new();
        let completion = CancellationToken::new();

        #[cfg(feature = "prometheus")]
        let actor_type = actor_type_name::<A>();
        #[cfg(feature = "prometheus")]
        let scope = Arc::from(path.scope_key());

        let (sender, receiver) = mailbox(config.mailbox_capacity);
        let stop_requested = CancellationToken::new();
        let (stop_sender_raw, stop_receiver) =
            mpsc::channel(stop_channel_size.max(1));
        let stop_sender = StopSender::new(
            stop_sender_raw,
            stop_requested.clone(),
            termination_started,
            completion.clone(),
        );
        let (error_sender, error_receiver) =
            crate::parent_ref::child_error_channel(stop_channel_size);
        let helper = HandleHelper::new(
            sender,
            config.overflow_strategy,
            #[cfg(feature = "prometheus")]
            path.clone(),
            #[cfg(feature = "prometheus")]
            Arc::clone(&scope),
            #[cfg(feature = "prometheus")]
            Arc::clone(&actor_type),
            #[cfg(feature = "prometheus")]
            metrics.clone(),
        );
        let sinks = Arc::new(DashMap::<String, Sink<A::SinkEvent>>::new());

        #[cfg(feature = "prometheus")]
        let actor_ref = ActorRef::new_with_metrics(
            Arc::new(path.clone()),
            instance,
            helper,
            stop_sender.clone(),
            completion.clone(),
            sinks.clone(),
            metrics.clone(),
        );
        #[cfg(not(feature = "prometheus"))]
        let actor_ref = ActorRef::new(
            Arc::new(path.clone()),
            instance,
            helper,
            stop_sender.clone(),
            completion.clone(),
            sinks.clone(),
        );
        #[cfg(feature = "prometheus")]
        let detail_metrics = metrics
            .as_ref()
            .filter(|_| A::detailed_metrics())
            .map(|m| crate::metrics::RunnerDetailMetricHandles::new(m, &path));
        let runner: Self = Self {
            path,
            instance,
            actor,
            lifecycle: ActorLifecycle::Created,
            supervision_strategy: config.supervision_strategy.clone(),
            config,
            completion,
            ever_started: false,
            restart_mode: RestartMode::Normal,
            receiver,
            stop_requested,
            stop_receiver,
            error_sender,
            parent_info,
            pending_fault: None,
            error_receiver,
            stop_signal: false,
            sinks,
            interceptors: Vec::new(),
            #[cfg(feature = "prometheus")]
            metrics: metrics.clone(),
            #[cfg(feature = "prometheus")]
            actor_type: Arc::clone(&actor_type),
            #[cfg(feature = "prometheus")]
            scope: Arc::clone(&scope),
            #[cfg(feature = "prometheus")]
            message_metrics: metrics.as_ref().map(|m| {
                crate::metrics::MessageMetricHandles::new(
                    m,
                    &scope,
                    &actor_type,
                )
            }),
            #[cfg(feature = "prometheus")]
            detail_metrics,
        };

        Ok((runner, actor_ref, stop_sender))
    }

    /// Returns the validated configuration snapshot used by this runner.
    pub(crate) const fn config(&self) -> &ActorRuntimeConfig {
        &self.config
    }

    /// Init the actor runner.
    pub(crate) async fn init(
        &mut self,
        system: SystemRef,
        stop_sender: StopSender,
        sender: Option<oneshot::Sender<Result<(), Error>>>,
        span: tracing::Span,
    ) {
        let sender_path = self.path.clone();
        crate::actor::with_sender_path(
            sender_path,
            self.init_inner(system, stop_sender, sender, span),
        )
        .await;
    }

    async fn init_inner(
        &mut self,
        system: SystemRef,
        stop_sender: StopSender,
        mut sender: Option<oneshot::Sender<Result<(), Error>>>,
        span: tracing::Span,
    ) {
        let timer_scheduler = TimerScheduler::<A>::new(
            system.clone(),
            self.path.clone(),
            self.instance,
            self.config.max_timers,
        );
        self.interceptors = system.interceptors_snapshot();
        let spawned_tasks = Arc::new(SpawnedTasks::new());
        let termination_started = stop_sender.termination_started.clone();
        let shutdown_incomplete = Arc::clone(&stop_sender.shutdown_incomplete);
        let termination_state = Arc::clone(&stop_sender.termination_state);

        // Create the actor context.
        let mut ctx: ActorContext<A> =
            ActorContext::new(crate::actor::ActorContextParams {
                stop: stop_sender,
                path: self.path.clone(),
                system: system.clone(),
                error_sender: self.error_sender.clone(),
                parent_info: self.parent_info.clone(),
                timer_scheduler: timer_scheduler.clone(),
                sinks: self.sinks.clone(),
                spawned_tasks: spawned_tasks.clone(),
                span,
                instance: self.instance,
            });

        // Declared after `ctx` so it drops first, guaranteeing cleanup before
        // the context (and its channel handles) disappear.
        let mut _cleanup = RunnerCleanup {
            resources: Some(CleanupResources {
                path: self.path.clone(),
                instance: self.instance,
                system,
                timers: timer_scheduler,
                spawned: spawned_tasks,
                sinks: self.sinks.clone(),
                event_drain_timeout: self.config.event_drain_timeout,
                termination_started,
                completion: self.completion.clone(),
                shutdown_incomplete,
                termination_state,
                #[cfg(feature = "prometheus")]
                active_metric: None,
            }),
        };

        // Main loop of the actor.
        let mut retries = 0;
        loop {
            match self.lifecycle {
                // State: CREATED
                ActorLifecycle::Created => {
                    ctx.timer_scheduler.set_accepting(true);
                    ctx.clear_current_metadata();
                    // Pre-start hook. A panic is treated like a startup
                    // error so the actor follows the Failed path instead
                    // of killing the init task silently.
                    match catch_panic(self.actor.pre_start(&mut ctx)).await {
                        Err(_) => {
                            error!(
                                path = %self.path,
                                "Actor panicked in pre_start"
                            );
                            self.record_startup_failure("pre_start");
                            self.cleanup_failed_attempt(&mut ctx).await;
                            self.lifecycle = ActorLifecycle::Failed;
                            ctx.set_startup_error(Error::FunctionalCritical {
                                description: "pre_start panicked".to_owned(),
                            });
                        }
                        Ok(Ok(())) => {
                            debug!("Actor started");
                            self.ever_started = true;
                            self.lifecycle = ActorLifecycle::Started;
                        }
                        Ok(Err(err)) => {
                            error!(error = %err, "Actor failed to start");
                            self.record_startup_failure("pre_start");
                            self.cleanup_failed_attempt(&mut ctx).await;
                            ctx.set_startup_error(err);
                            self.lifecycle = ActorLifecycle::Failed;
                        }
                    }
                }
                // State: STARTED
                ActorLifecycle::Started => {
                    #[cfg(feature = "prometheus")]
                    if let Some(resources) = _cleanup.resources.as_mut()
                        && resources.active_metric.is_none()
                        && let Some(metrics) = &self.metrics
                    {
                        resources.active_metric = Some(ActiveMetricGuard::new(
                            metrics,
                            &self.scope,
                            &self.actor_type,
                        ));
                    }
                    if let Some(sender) = sender.take()
                        && let Err(err) = sender.send(Ok(()))
                    {
                        error!(error = ?err, "Failed to send start signal");
                    }
                    let fault = self.run(&mut ctx).await;
                    if fault {
                        self.record_startup_failure("fault");
                        self.lifecycle = ActorLifecycle::Failed;
                    }
                }
                // State: RESTARTED
                ActorLifecycle::Restarted => {
                    ctx.timer_scheduler.set_accepting(true);
                    match self
                        .apply_supervision_strategy(&mut ctx, &mut retries)
                        .await
                    {
                        SupervisionOutcome::Restarted => {}
                        SupervisionOutcome::Stop => {
                            self.finish_terminal(&mut ctx, true).await;
                        }
                        SupervisionOutcome::Interrupted(signal) => match signal
                        {
                            StopSignal::Stop => {
                                self.finish_terminal(&mut ctx, true).await;
                            }
                            StopSignal::Fault(fault) => {
                                self.pending_fault = Some(fault);
                                self.lifecycle = ActorLifecycle::Failed;
                            }
                        },
                    }
                }
                // State: STOPPED
                ActorLifecycle::Stopped => {
                    // Post stop hook. A panic is logged; shutdown proceeds.
                    ctx.clear_current_metadata();
                    match catch_panic(self.actor.post_stop(&mut ctx)).await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            error!(error = %e, "Actor failed post_stop");
                        }
                        Err(_) => {
                            error!(
                                path = %self.path,
                                "post_stop panicked; continuing shutdown"
                            );
                        }
                    }
                    self.lifecycle = ActorLifecycle::Terminated;
                }
                // State: FAILED
                ActorLifecycle::Failed => {
                    warn!("Actor failed");
                    if let Some(fault) = self.pending_fault.take() {
                        if let Some(parent_info) = self.parent_info.as_ref() {
                            let notifier = Arc::clone(&parent_info.notifier);
                            let decision = tokio::select! {
                                biased;
                                _ = self.stop_requested.cancelled() => None,
                                result = notifier.notify_fault(fault) => Some(result),
                            };
                            match decision {
                                None => {
                                    self.finish_terminal(&mut ctx, true).await;
                                }
                                Some(Ok(ChildAction::Stop)) => {
                                    self.finish_terminal(&mut ctx, true).await;
                                }
                                Some(Ok(ChildAction::Restart)) => {
                                    debug!(
                                        "Parent requested actor restart \
                                         (forced)"
                                    );
                                    self.restart_mode = RestartMode::Forced;
                                    self.lifecycle = ActorLifecycle::Restarted;
                                }
                                Some(Ok(ChildAction::Delegate)) => {
                                    debug!("Parent delegated restart decision");
                                    self.restart_mode = RestartMode::Normal;
                                    self.lifecycle = ActorLifecycle::Restarted;
                                }
                                Some(Err(err)) => {
                                    error!(
                                        error = %err,
                                        "Failed to send fail to parent"
                                    );
                                    self.finish_terminal(&mut ctx, true).await;
                                }
                            }
                        } else {
                            self.lifecycle = ActorLifecycle::Restarted;
                        }
                    } else {
                        // Startup or restart failure: apply the actor's own
                        // strategy for roots and children alike.
                        self.lifecycle = ActorLifecycle::Restarted;
                    }
                }
                // State: TERMINATED
                ActorLifecycle::Terminated => {
                    debug!("Actor terminated");
                    ctx.timer_scheduler.shutdown();
                    ctx.abort_spawned_tasks();
                    if let Some(sender) = sender.take() {
                        let init_err =
                            ctx.startup_error().unwrap_or_else(|| {
                                Error::FunctionalCritical {
                                    description: format!(
                                        "Actor '{}' terminated without startup \
                                     error context",
                                        self.path
                                    ),
                                }
                            });
                        if let Err(err) = sender.send(Err(init_err)) {
                            error!(
                                error = ?err,
                                "Failed to send termination signal"
                            );
                        }
                    }
                    break;
                }
            }
        }
        self.receiver.close();
        _cleanup.finish().await;
    }

    /// Runs the actor event loop until a stop signal wins the select.
    ///
    /// Returns `true` when the exit was caused by a fault (the caller moves
    /// to `Failed`), `false` for a terminal stop (the caller's lifecycle is
    /// already `Stopped` or `Terminated`).
    async fn run(&mut self, ctx: &mut ActorContext<A>) -> bool {
        self.stop_signal = false;
        // Bounded error batch: a continuous stream of child errors must not
        // starve the mailbox. Stop keeps absolute priority through the biased
        // select and through the explicit probe before each error.
        let mut error_budget = 8u32;
        loop {
            select! {
                biased;

                _ = self.stop_requested.cancelled() => {
                    self.begin_shutdown(ctx, false).await;
                    return false;
                }
                stop = self.stop_receiver.recv() => {
                    match stop {
                        Some(StopSignal::Stop) => {
                            self.begin_shutdown(ctx, false).await;
                            return false;
                        }
                        Some(StopSignal::Fault(fault)) => {
                            warn!("Actor received fatal fault, stopping");
                            self.pending_fault = Some(fault);
                            self.begin_shutdown(ctx, true).await;
                            return true;
                        }
                        None => {
                            // All stop senders disappeared; the context still
                            // holds one, so this is defensive only.
                            self.begin_shutdown(ctx, false).await;
                            return false;
                        }
                    }
                }
                // Handle an error or fault reported by a child actor.
                error = self.error_receiver.recv(),
                    if !self.stop_signal && error_budget > 0 => {
                    if let Some(error) = error {
                        match error {
                            ChildError::Error { error } => {
                                debug!(error = ?error, "Child error received");
                                ctx.clear_current_metadata();
                                if catch_panic(
                                    self.actor.on_child_error(error, ctx),
                                )
                                .await
                                .is_err()
                                {
                                    error!(
                                        path = %self.path,
                                        "on_child_error panicked"
                                    );
                                }
                            }
                            ChildError::Fault { error, sender } => {
                                warn!(error = ?error, "Child fault received");
                                ctx.clear_current_metadata();
                                let action = match catch_panic(
                                    self.actor.on_child_fault(error, ctx),
                                )
                                .await
                                {
                                    Ok(action) => action,
                                    Err(_) => {
                                        error!(
                                            path = %self.path,
                                            "on_child_fault panicked; \
                                             stopping child"
                                        );
                                        ChildAction::Stop
                                    }
                                };
                                if sender.send(action).is_err() {
                                    error!("Failed to send action to child");
                                }
                            }
                        }
                        error_budget -= 1;
                        if error_budget == 0 {
                            // Give one queued mailbox message a chance, then
                            // refill the budget. Stop was already probed by
                            // the biased branch above.
                            if let Ok(mut envelope) =
                                self.receiver.try_recv()
                            {
                                self.handle_envelope(
                                    &mut envelope,
                                    ctx,
                                    false,
                                )
                                .await;
                            }
                            error_budget = 8;
                        }
                    } else {
                        ctx.stop(None).await;
                        self.stop_signal = true;
                    }
                }
                // Receive the next message from the mailbox.
                msg = self.receiver.recv(), if !self.stop_signal => {
                    match msg {
                        Some(mut envelope) => {
                            self.handle_envelope(&mut envelope, ctx, false)
                                .await;
                            error_budget = 8;
                        }
                        None => {
                            ctx.stop(None).await;
                            self.stop_signal = true;
                        }
                    }
                }
            }
        }
    }

    /// Handles one envelope with panic boundaries and metadata hygiene.
    ///
    /// Returns `true` when the handler panicked and its pending ask, if any,
    /// was answered with an error. The caller uses this to record drain
    /// failures without answering the caller twice.
    async fn handle_envelope(
        &mut self,
        envelope: &mut Envelope<A>,
        ctx: &mut ActorContext<A>,
        drain: bool,
    ) -> bool {
        let metadata = envelope.metadata();
        ctx.set_current_metadata(metadata);
        // Middleware is opt-in: with an empty registry this is one branch and
        // no clock reads.
        let observed = !self.interceptors.is_empty();
        let route_kind = if observed {
            match &*envelope {
                Envelope::Tell { .. } | Envelope::Timer { .. } => "tell",
                Envelope::Ask { .. } => "ask",
            }
        } else {
            ""
        };
        if observed {
            let view = crate::middleware::Intercept {
                path: &self.path,
                kind: route_kind,
                metadata,
            };
            for interceptor in &self.interceptors {
                if std::panic::catch_unwind(AssertUnwindSafe(|| {
                    interceptor.before_handle(view);
                }))
                .is_err()
                {
                    error!(
                        path = %self.path,
                        "Interceptor panicked in before_handle; \
                         continuing with the message"
                    );
                }
            }
        }
        let intercept_start = observed.then(std::time::Instant::now);
        // Skip clock reads and metric-only message probes when no per-message
        // metrics are installed.
        #[cfg(feature = "prometheus")]
        let start = self
            .message_metrics
            .as_ref()
            .map(|_| std::time::Instant::now());
        #[cfg(feature = "prometheus")]
        let critical = if self.message_metrics.is_some() {
            match std::panic::catch_unwind(AssertUnwindSafe(|| {
                envelope.is_critical()
            })) {
                Ok(critical) => critical,
                Err(_) => {
                    error!(
                        path = %self.path,
                        "Message::is_critical panicked; treating the \
                         message as non-critical"
                    );
                    false
                }
            }
        } else {
            false
        };
        // A panicking handler must not kill the actor task: answer pending
        // asks with an error and keep the mailbox running under the usual
        // error semantics.
        let mut panicked = false;
        let result =
            match catch_panic(envelope.handle(&mut self.actor, ctx)).await {
                Ok(result) => result,
                Err(_) => {
                    panicked = true;
                    if drain {
                        error!(
                            path = %self.path,
                            "Message handler panicked during drain"
                        );
                    } else {
                        error!(
                            path = %self.path,
                            "Message handler panicked; answering with an \
                             error"
                        );
                    }
                    envelope.respond_error(Error::FunctionalCritical {
                        description: "message handler panicked".to_owned(),
                    });
                    Err(Error::FunctionalCritical {
                        description: "message handler panicked".to_owned(),
                    })
                }
            };
        ctx.clear_current_metadata();
        #[cfg(not(feature = "prometheus"))]
        let _ = &result;
        if observed {
            let view = crate::middleware::Intercept {
                path: &self.path,
                kind: route_kind,
                metadata,
            };
            let elapsed = intercept_start
                .map(|start| start.elapsed())
                .unwrap_or_default();
            for interceptor in &self.interceptors {
                if std::panic::catch_unwind(AssertUnwindSafe(|| {
                    interceptor.after_handle(view, &result, elapsed);
                }))
                .is_err()
                {
                    error!(
                        path = %self.path,
                        "Interceptor panicked in after_handle; \
                         continuing"
                    );
                }
            }
        }
        #[cfg(feature = "prometheus")]
        {
            if let (Some(handles), Some(start)) = (&self.message_metrics, start)
            {
                let kind = match &*envelope {
                    Envelope::Tell { .. } | Envelope::Timer { .. } => "tell",
                    Envelope::Ask { .. } => "ask",
                };
                let queued_at = envelope.queued_at();
                let wait_seconds =
                    start.saturating_duration_since(queued_at).as_secs_f64();
                let duration = start.elapsed().as_secs_f64();
                let ok = result.is_ok();
                handles.processed(kind, ok).inc();
                handles.duration(kind, critical).observe(duration);
                handles.wait(kind, critical).observe(wait_seconds);
            }
        }
        panicked
    }

    /// Releases resources created by a failed startup/restart attempt before
    /// the supervision loop installs the next one.
    ///
    /// Own hooks (`pre_stop`/`post_stop`) are not run here: the attempt never
    /// completed `pre_start`/`pre_restart`. Children, timers, spawned tasks
    /// and sinks are still cleaned so the next attempt does not hit `Exists`
    /// or keep an old fence alive.
    async fn cleanup_failed_attempt(&self, ctx: &mut ActorContext<A>) {
        ctx.timer_scheduler.cancel_all();
        ctx.abort_and_wait_spawned_tasks().await;
        ctx.stop_children().await;
        self.drain_sinks().await;
        self.sinks.clear();
        ctx.clear_current_metadata();
    }

    /// Common beginning of every shutdown path.
    ///
    /// For a normal stop the full pipeline runs: cancel timers, abort spawned
    /// tasks, `pre_stop`, drain the mailbox, stop children and drain sinks.
    /// For a fault the mailbox and sinks are preserved so a restart can keep
    /// the messages accepted before the fault; only `pre_stop` and children
    /// run, because the runner may reinitialize them in `pre_restart`.
    async fn begin_shutdown(&mut self, ctx: &mut ActorContext<A>, fault: bool) {
        ctx.timer_scheduler.cancel_all();
        ctx.abort_spawned_tasks();

        if self.ever_started {
            ctx.clear_current_metadata();
            match catch_panic(self.actor.pre_stop(ctx)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    error!(error = %e, "pre_stop failed");
                }
                Err(_) => {
                    error!(
                        path = %self.path,
                        "pre_stop panicked; continuing shutdown"
                    );
                }
            }
        }

        if !fault {
            self.drain_mailbox(ctx, true).await;
        }

        ctx.stop_children().await;

        if !fault {
            self.drain_sinks().await;
            self.lifecycle = if self.ever_started {
                ActorLifecycle::Stopped
            } else {
                ActorLifecycle::Terminated
            };
        }
    }

    /// Completes a terminal shutdown after a fault or an exhausted retry.
    ///
    /// `pre_stop_done` is `true` when `begin_shutdown` already ran
    /// `pre_stop` for this attempt. Children are always stopped here: the
    /// call is a no-op when the shutdown pipeline already drained them, and
    /// it covers children created by a failed `pre_start`/`pre_restart`.
    async fn finish_terminal(
        &mut self,
        ctx: &mut ActorContext<A>,
        pre_stop_done: bool,
    ) {
        ctx.timer_scheduler.cancel_all();
        ctx.abort_spawned_tasks();
        if self.ever_started && !pre_stop_done {
            ctx.clear_current_metadata();
            if catch_panic(self.actor.pre_stop(ctx)).await.is_err() {
                error!(
                    path = %self.path,
                    "pre_stop panicked; continuing shutdown"
                );
            }
        }
        self.drain_mailbox(ctx, true).await;
        ctx.stop_children().await;
        self.drain_sinks().await;
        self.lifecycle = if self.ever_started {
            ActorLifecycle::Stopped
        } else {
            ActorLifecycle::Terminated
        };
    }

    /// Drains pending mailbox messages on stop.
    ///
    /// Terminal shutdown closes the receiver first so new sends fail fast.
    /// During a fault the runner does not call this method: accepted messages
    /// are preserved and processed exactly once after the restart.
    async fn drain_mailbox(
        &mut self,
        ctx: &mut ActorContext<A>,
        close_receiver: bool,
    ) {
        if close_receiver {
            self.receiver.close();
        }

        let mut critical: Vec<Envelope<A>> = Vec::new();

        while let Ok(msg) = self.receiver.try_recv() {
            let is_critical =
                match std::panic::catch_unwind(AssertUnwindSafe(|| {
                    msg.is_critical()
                })) {
                    Ok(value) => value,
                    Err(_) => {
                        error!(
                            path = %self.path,
                            "Message::is_critical panicked during drain; \
                             treating the message as non-critical"
                        );
                        false
                    }
                };
            if is_critical {
                critical.push(msg);
            } else {
                let mut msg = msg;
                msg.respond_stopped();
                self.record_drain_drop("drain_discard");
            }
        }

        if critical.is_empty() {
            return;
        }

        let deadline =
            tokio::time::Instant::now() + self.config.mailbox_drain_timeout;
        let mut timed_out = false;

        for mut msg in critical {
            if timed_out {
                msg.respond_stopped();
                self.record_drain_drop("drain_timeout");
                continue;
            }

            let remaining =
                deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!(
                    "Drain timeout exceeded, dropping remaining critical \
                     messages"
                );
                timed_out = true;
                msg.respond_stopped();
                self.record_drain_drop("drain_timeout");
                continue;
            }

            match tokio::time::timeout(
                remaining,
                catch_panic(self.handle_envelope(&mut msg, ctx, true)),
            )
            .await
            {
                Ok(Ok(true)) => {
                    // The handler panicked mid-drain and `respond_error`
                    // already answered any pending ask.
                    self.record_drain_drop("drain_panic");
                }
                Ok(Ok(false)) => {}
                Ok(Err(_)) => {
                    // A panic outside the handler boundary (for example in
                    // envelope bookkeeping) still answers and keeps draining.
                    error!(
                        path = %self.path,
                        "Message handling panicked during drain"
                    );
                    msg.respond_error(Error::FunctionalCritical {
                        description: "message handler panicked".to_owned(),
                    });
                    self.record_drain_drop("drain_panic");
                }
                Err(_) => {
                    warn!("Critical message handling timed out");
                    timed_out = true;
                    msg.respond_stopped();
                    self.record_drain_drop("drain_timeout");
                }
            }
        }
    }

    #[cfg(feature = "prometheus")]
    fn record_drain_drop(&self, reason: &'static str) {
        if let Some(m) = &self.metrics {
            m.inc_mailbox_dropped(
                Arc::clone(&self.scope),
                Arc::clone(&self.actor_type),
                reason,
            );
            if let Some(detail) = &self.detail_metrics {
                detail.inc_dropped(reason);
            }
        }
    }

    #[cfg(not(feature = "prometheus"))]
    const fn record_drain_drop(&self, _reason: &'static str) {}

    #[cfg(feature = "prometheus")]
    fn record_startup_failure(&self, hook: &'static str) {
        if let Some(m) = &self.metrics {
            m.inc_actor_failed(
                Arc::clone(&self.scope),
                Arc::clone(&self.actor_type),
                hook,
            );
            if let Some(detail) = &self.detail_metrics {
                detail.inc_failed(hook);
            }
        }
    }

    #[cfg(not(feature = "prometheus"))]
    const fn record_startup_failure(&self, _hook: &'static str) {}

    /// Gracefully drain all registered sinks.
    async fn drain_sinks(&self) {
        // Collect sinks first so we release DashMap shards before awaiting.
        let sinks: Vec<Sink<A::SinkEvent>> =
            self.sinks.iter().map(|e| e.value().clone()).collect();

        let timeout = self.config.event_drain_timeout;
        let mut set = tokio::task::JoinSet::new();
        for sink in sinks {
            let deadline = tokio::time::Instant::now() + timeout;
            set.spawn(async move {
                if !sink.shutdown(deadline).await {
                    warn!(
                        sink = %sink.name(),
                        timeout_ms = timeout.as_millis(),
                        "Sink drain timed out, aborting worker"
                    );
                }
            });
        }

        while set.join_next().await.is_some() {}
    }

    /// Applies the restart policy for the current failure.
    async fn apply_supervision_strategy(
        &mut self,
        ctx: &mut ActorContext<A>,
        retries: &mut usize,
    ) -> SupervisionOutcome {
        // Join every task from the failed incarnation (including tasks spawned
        // by pre_stop) before any backoff or pre_restart runs.
        ctx.abort_and_wait_spawned_tasks().await;
        // A parent's explicit `Restart` bypasses a local `Stop` strategy.
        if self.restart_mode == RestartMode::Forced {
            self.restart_mode = RestartMode::Normal;
            return match self.attempt_restart(ctx).await {
                Ok(()) => {
                    self.finish_restart_success(ctx, retries, "Forced");
                    SupervisionOutcome::Restarted
                }
                Err(err) => {
                    error!(error = %err, "Forced restart failed");
                    self.cleanup_failed_attempt(ctx).await;
                    ctx.set_startup_error(err);
                    // Fall through to the local strategy on the next turn.
                    self.lifecycle = ActorLifecycle::Failed;
                    SupervisionOutcome::Restarted
                }
            };
        }

        let strategy = std::mem::replace(
            &mut self.supervision_strategy,
            SupervisionStrategy::Stop,
        );
        let restart_strategy_label = strategy_label(&strategy);

        match strategy {
            SupervisionStrategy::Stop => {
                error!("Actor failed, supervision strategy is Stop");
                self.supervision_strategy = SupervisionStrategy::Stop;
                if self.parent_info.is_none() && A::crash_system_on_failure() {
                    ctx.system().crash_system();
                }
                SupervisionOutcome::Stop
            }
            SupervisionStrategy::Retry(mut retry_strategy) => {
                if *retries >= retry_strategy.max_retries() {
                    error!(
                        retries = *retries,
                        "Max retries exceeded, stopping actor"
                    );
                    self.supervision_strategy =
                        self.config.supervision_strategy.clone();
                    if self.parent_info.is_none()
                        && A::crash_system_on_failure()
                    {
                        ctx.system().crash_system();
                    }
                    return SupervisionOutcome::Stop;
                }

                debug!(
                    retries = *retries,
                    max_retries = retry_strategy.max_retries(),
                    "Applying retry strategy"
                );
                if let Some(duration) = retry_strategy.next_backoff() {
                    debug!(
                        backoff_ms = duration.as_millis(),
                        "Waiting before retry"
                    );
                    let interrupted = tokio::select! {
                        biased;
                        _ = self.stop_requested.cancelled() => {
                            Some(StopSignal::Stop)
                        }
                        stop = self.stop_receiver.recv() => stop,
                        () = tokio::time::sleep(duration) => None,
                    };
                    if let Some(signal) = interrupted {
                        self.supervision_strategy =
                            SupervisionStrategy::Retry(retry_strategy);
                        return SupervisionOutcome::Interrupted(signal);
                    }
                }
                *retries += 1;
                match self.attempt_restart(ctx).await {
                    Ok(()) => {
                        self.finish_restart_success(
                            ctx,
                            retries,
                            restart_strategy_label,
                        );
                    }
                    Err(err) => {
                        error!(error = %err, "Actor failed to restart");
                        self.cleanup_failed_attempt(ctx).await;
                        self.record_startup_failure("pre_restart");
                        ctx.set_startup_error(err);
                        self.supervision_strategy =
                            SupervisionStrategy::Retry(retry_strategy);
                        // Stay in Restarted: the next loop iteration applies
                        // the remaining budget or stops.
                    }
                }
                SupervisionOutcome::Restarted
            }
        }
    }

    /// Resets supervision state after any successful restart.
    ///
    /// Normal retries and parent-forced restarts share one path so a forced
    /// restart restores the configured strategy and retry budget and clears
    /// stale startup errors. The metric label is `"Forced"` for a
    /// parent-requested restart and the supervision strategy name otherwise.
    fn finish_restart_success(
        &mut self,
        ctx: &mut ActorContext<A>,
        retries: &mut usize,
        strategy: &'static str,
    ) {
        self.pending_fault = None;
        ctx.clean_startup_error();
        *retries = 0;
        self.supervision_strategy = self.config.supervision_strategy.clone();
        #[cfg(feature = "prometheus")]
        if let Some(m) = &self.metrics {
            m.inc_actor_restarted(
                Arc::clone(&self.scope),
                Arc::clone(&self.actor_type),
                strategy,
            );
        }
        #[cfg(not(feature = "prometheus"))]
        let _ = strategy;
    }

    /// Runs `pre_restart` with a panic boundary and the validated startup
    /// timeout, then moves the runner back to `Started`.
    async fn attempt_restart(
        &mut self,
        ctx: &mut ActorContext<A>,
    ) -> Result<(), Error> {
        ctx.clear_current_metadata();
        let future = self.actor.pre_restart(ctx);
        let result = match self.config.startup_timeout {
            Some(timeout) => {
                match tokio::time::timeout(timeout, catch_panic(future)).await {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(Error::FunctionalCritical {
                        description: "pre_restart panicked".to_owned(),
                    }),
                    Err(_) => Err(Error::Timeout { duration: timeout }),
                }
            }
            None => catch_panic(future).await.unwrap_or_else(|_| {
                Err(Error::FunctionalCritical {
                    description: "pre_restart panicked".to_owned(),
                })
            }),
        };
        result?;
        self.ever_started = true;
        self.lifecycle = ActorLifecycle::Started;
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[cfg(not(feature = "prometheus"))]
    macro_rules! create_test_runner {
        ($path:expr, $actor:expr, $parent:expr, $stop_size:expr $(,)?) => {
            ActorRunner::create($path, $actor, $parent, $stop_size)
        };
    }

    #[cfg(feature = "prometheus")]
    macro_rules! create_test_runner {
        ($path:expr, $actor:expr, $parent:expr, $stop_size:expr $(,)?) => {
            ActorRunner::create($path, $actor, $parent, $stop_size, None)
        };
    }

    use crate::{
        Error,
        actor::{Actor, ActorContext, Event, Handler, Message},
        supervision::{
            IntervalStrategy, NoIntervalStrategy, Strategy, SupervisionStrategy,
        },
        system::{ActorSystemConfig, SystemRef},
    };
    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};
    use test_log::test;

    use borsh::{BorshDeserialize, BorshSerialize};
    use tokio_util::sync::CancellationToken;
    use tracing::{Instrument, info, info_span};

    use std::time::Duration;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct TestMessage(ErrorMessage);

    impl Message for TestMessage {}

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub enum ErrorMessage {
        Stop,
    }

    #[derive(
        Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
    )]
    pub struct TestEvent;

    impl Event for TestEvent {}

    #[derive(Debug, Clone)]
    pub struct TestActor {
        failed: bool,
    }

    #[async_trait]
    impl Actor for TestActor {
        type Message = TestMessage;
        type Response = ();
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("TestActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Retry(Strategy::Interval(
                IntervalStrategy::new(3, Duration::from_secs(1)),
            ))
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            if self.failed {
                Err(Error::FunctionalCritical {
                    description: "PreStart failed".to_owned(),
                })
            } else {
                Ok(())
            }
        }

        async fn pre_restart(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            if self.failed {
                self.failed = false;
            }
            Ok(())
        }

        async fn post_stop(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            debug!("Post stop");
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Self> for TestActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            msg: TestMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            debug!("Handling empty message");
            match msg {
                TestMessage(ErrorMessage::Stop) => {
                    info!("Stopped");
                    ctx.stop(None).await;
                    debug!("Actor stopped");
                }
            }
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_actor_root_failed() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );

        let actor = TestActor { failed: false };
        let (mut runner, actor_ref, stop_sender) = create_test_runner!(
            ActorPath::from("/user/test"),
            actor,
            None,
            ActorSystemConfig::default().actor_stop_channel_size,
        )
        .unwrap();
        let inner_system = system.clone();

        // Init the actor runner.
        tokio::spawn(
            async move {
                runner
                    .init(
                        inner_system,
                        stop_sender,
                        None,
                        TestActor::get_span("id", None),
                    )
                    .await;
            }
            .instrument(TestActor::get_span("spawn", None)),
        );
        // No sleep needed before `tell`: the message queues in the mailbox
        // and `init` processes it once the runner starts.

        actor_ref
            .tell(TestMessage(ErrorMessage::Stop))
            .await
            .unwrap();

        // Wait for the stop to complete instead of a fixed sleep.
        tokio::time::timeout(Duration::from_secs(5), actor_ref.closed())
            .await
            .expect("actor should stop after Stop message");
    }

    // ========== Shutdown drain tests ==========

    use std::sync::Arc;
    use tokio::sync::{Mutex, Notify};

    // --- Shared types for drain tests ---

    #[derive(Debug, Clone)]
    enum DrainMsg {
        /// Blocks processing until `release` is notified.
        Block,
        /// Critical message: processed during drain.
        Critical,
        /// Non-critical message: discarded during drain.
        Normal,
    }

    impl Message for DrainMsg {
        fn is_critical(&self) -> bool {
            matches!(self, Self::Critical)
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct DrainEvent;
    impl Event for DrainEvent {}

    struct DrainActor {
        started: Arc<Notify>,
        release: Arc<Notify>,
        processed: Arc<Mutex<Vec<&'static str>>>,
    }

    impl crate::NotPersistentActor for DrainActor {}

    impl Actor for DrainActor {
        type Message = DrainMsg;
        type Event = DrainEvent;
        type SinkEvent = Self::Event;
        type Response = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
            info_span!("DrainActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for DrainActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            msg: DrainMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            match msg {
                DrainMsg::Block => {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                DrainMsg::Critical => {
                    self.processed.lock().await.push("critical");
                }
                DrainMsg::Normal => {
                    self.processed.lock().await.push("normal");
                }
            }
            Ok(())
        }
    }

    // --- Actor with a very short mailbox_drain_timeout for timeout test ---

    #[derive(Debug, Clone)]
    enum SlowMsg {
        /// Non-critical blocker for setup.
        Block,
        /// Critical but slow (exceeds mailbox_drain_timeout).
        SlowCritical,
    }

    impl Message for SlowMsg {
        fn is_critical(&self) -> bool {
            matches!(self, Self::SlowCritical)
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct SlowEvent;
    impl Event for SlowEvent {}

    struct SlowActor {
        started: Arc<Notify>,
        release: Arc<Notify>,
    }

    impl crate::NotPersistentActor for SlowActor {}

    impl Actor for SlowActor {
        type Message = SlowMsg;
        type Event = SlowEvent;
        type SinkEvent = Self::Event;
        type Response = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
            info_span!("SlowActor", id = %id)
        }

        fn mailbox_drain_timeout() -> Duration {
            Duration::from_millis(50)
        }
    }

    #[async_trait]
    impl Handler<Self> for SlowActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            msg: SlowMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            match msg {
                SlowMsg::Block => {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                SlowMsg::SlowCritical => {
                    // Sleeps well beyond mailbox_drain_timeout (50ms)
                    // timing: simulated slow handler so the drain timeout
                    // fires deterministically.
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
            Ok(())
        }
    }

    // --- Tests ---

    /// tell/ask to a fully stopped actor must return Error::ActorStopped.
    #[test(tokio::test)]
    async fn test_send_to_stopped_actor_returns_actor_stopped() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );

        let actor = DrainActor {
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            processed: Arc::new(Mutex::new(vec![])),
        };
        let actor_ref =
            system.create_root_actor("stopped", actor).await.unwrap();

        // ask_stop waits for the actor to confirm shutdown, so the channel is
        // already closed when this returns.
        actor_ref.ask_stop().await.unwrap();

        assert!(matches!(
            actor_ref.tell(DrainMsg::Normal).await,
            Err(Error::ActorStopped)
        ));
        assert!(matches!(
            actor_ref.ask(DrainMsg::Normal).await,
            Err(Error::ActorStopped)
        ));
    }

    /// During shutdown drain: critical messages are processed, non-critical ask
    /// callers receive Error::ActorStopped.
    ///
    /// Setup:
    ///  1. Block the actor (it's busy, stop signal won't be seen yet).
    ///  2. Queue a Normal ask and a Critical ask into the mailbox.
    ///  3. Send the stop signal.
    ///  4. Release the block → actor finishes, biased select picks stop →
    ///     drain runs → Normal discarded, Critical processed.
    #[test(tokio::test)]
    async fn test_drain_critical_processed_normal_stopped() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );

        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let processed = Arc::new(Mutex::new(vec![]));

        let actor = DrainActor {
            started: started.clone(),
            release: release.clone(),
            processed: processed.clone(),
        };
        let actor_ref = system.create_root_actor("drain", actor).await.unwrap();

        // Step 1: block the actor
        actor_ref.tell(DrainMsg::Block).await.unwrap();
        started.notified().await; // wait until actor is inside the Block handler

        // Step 2: queue Normal and Critical asks concurrently
        let normal_join = tokio::spawn({
            let r = actor_ref.clone();
            async move { r.ask(DrainMsg::Normal).await }
        });
        let critical_join = tokio::spawn({
            let r = actor_ref.clone();
            async move { r.ask(DrainMsg::Critical).await }
        });

        // Give the spawned tasks time to place their messages in the mailbox.
        // timing: pacing pause so both asks queue behind the block before
        // the stop signal triggers the drain.
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Step 3: send stop signal (non-blocking, no confirmation wait)
        actor_ref.tell_stop().await;

        // Step 4: release the block
        release.notify_one();

        let normal_result = normal_join.await.unwrap();
        let critical_result = critical_join.await.unwrap();

        assert!(
            matches!(normal_result, Err(Error::ActorStopped)),
            "normal message should be rejected: {normal_result:?}"
        );
        assert!(
            critical_result.is_ok(),
            "critical message should be processed: {critical_result:?}"
        );

        {
            let done = processed.lock().await;
            assert_eq!(*done, vec!["critical"]);
            drop(done);
        }
    }

    /// When mailbox_drain_timeout expires while processing a slow critical
    /// message, the remaining critical messages are dropped and their ask
    /// callers receive Error::ActorStopped.
    #[test(tokio::test)]
    async fn test_mailbox_drain_timeout_drops_slow_critical() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );

        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let actor = SlowActor {
            started: started.clone(),
            release: release.clone(),
        };
        let actor_ref = system
            .create_root_actor("slow_timeout", actor)
            .await
            .unwrap();

        // Block the actor so we can queue the slow critical before stop runs
        actor_ref.tell(SlowMsg::Block).await.unwrap();
        started.notified().await;

        // Queue the slow critical ask while actor is blocked
        let slow_join = tokio::spawn({
            let r = actor_ref.clone();
            async move { r.ask(SlowMsg::SlowCritical).await }
        });

        // timing: pacing pause so the ask queues behind the block before
        // the stop signal triggers the drain.
        tokio::time::sleep(Duration::from_millis(20)).await;

        actor_ref.tell_stop().await;
        release.notify_one();

        // mailbox_drain_timeout = 50ms, SlowCritical handler sleeps 300ms
        // -> timeout fires (timing: handler/sleep above + this drain window
        // are the timeout under test, not sync sleeps).
        let result = slow_join.await.unwrap();
        assert!(
            matches!(result, Err(Error::ActorStopped)),
            "expected ActorStopped, got {result:?}"
        );
    }

    // Actor that always fails pre_start with Retry strategy (1 retry).
    #[derive(Debug, Clone)]
    struct MaxRetriesActor;

    impl crate::NotPersistentActor for MaxRetriesActor {}

    #[async_trait]
    impl Actor for MaxRetriesActor {
        type Message = ();
        type Response = ();
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("MaxRetriesActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(1),
            ))
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "always fail".to_owned(),
            })
        }
    }

    #[async_trait]
    impl Handler<Self> for MaxRetriesActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_max_retries_exceeded() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let (mut runner, actor_ref, stop_sender) = create_test_runner!(
            ActorPath::from("/user/max_retries"),
            MaxRetriesActor,
            None,
            ActorSystemConfig::default().actor_stop_channel_size,
        )
        .unwrap();
        let inner_system = system.clone();
        let handle = tokio::spawn(async move {
            runner
                .init(
                    inner_system,
                    stop_sender,
                    None,
                    MaxRetriesActor::get_span("id", None),
                )
                .await;
        });
        tokio::time::timeout(Duration::from_secs(2), actor_ref.closed())
            .await
            .expect("actor should stop after max retries exceeded");
        handle.await.unwrap();
    }

    // Actor with Stop supervision that emits fail in pre_start.
    #[derive(Debug, Clone)]
    struct StopStrategyActor;

    impl crate::NotPersistentActor for StopStrategyActor {}

    #[async_trait]
    impl Actor for StopStrategyActor {
        type Message = ();
        type Response = ();
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("StopStrategyActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Stop
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "fail".to_owned(),
            })
        }
    }

    #[async_trait]
    impl Handler<Self> for StopStrategyActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_apply_stop_strategy() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let (mut runner, actor_ref, stop_sender) = create_test_runner!(
            ActorPath::from("/user/stop_strategy"),
            StopStrategyActor,
            None,
            ActorSystemConfig::default().actor_stop_channel_size,
        )
        .unwrap();
        let inner_system = system.clone();
        let handle = tokio::spawn(async move {
            runner
                .init(
                    inner_system,
                    stop_sender,
                    None,
                    StopStrategyActor::get_span("id", None),
                )
                .await;
        });
        tokio::time::timeout(Duration::from_secs(2), actor_ref.closed())
            .await
            .expect("actor should stop with stop strategy");
        handle.await.unwrap();
    }

    // Simple actor for mailbox-close test.
    #[derive(Debug, Clone)]
    struct SimpleRunningActor;

    impl crate::NotPersistentActor for SimpleRunningActor {}

    #[async_trait]
    impl Actor for SimpleRunningActor {
        type Message = ();
        type Response = ();
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("SimpleRunningActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for SimpleRunningActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_mailbox_closed_stops_actor() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let (mut runner, actor_ref, stop_sender) = create_test_runner!(
            ActorPath::from("/user/simple"),
            SimpleRunningActor,
            None,
            ActorSystemConfig::default().actor_stop_channel_size,
        )
        .unwrap();
        let inner_system = system.clone();
        let handle = tokio::spawn(async move {
            runner
                .init(
                    inner_system,
                    stop_sender,
                    None,
                    SimpleRunningActor::get_span("id", None),
                )
                .await;
        });
        // timing: pacing pause so the runner init starts before the
        // mailbox is dropped; there is no observable start signal to poll.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(actor_ref);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("actor task should finish when mailbox closes")
            .unwrap();
    }

    // ========== pre_restart error path ==========

    #[derive(Debug, Clone)]
    struct PreRestartErrorActor;

    impl crate::NotPersistentActor for PreRestartErrorActor {}

    #[async_trait]
    impl Actor for PreRestartErrorActor {
        type Message = ();
        type Response = ();
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("PreRestartErrorActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(3),
            ))
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "pre_start fail".to_owned(),
            })
        }

        async fn pre_restart(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "pre_restart fail".to_owned(),
            })
        }
    }

    #[async_trait]
    impl Handler<Self> for PreRestartErrorActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_pre_restart_error() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let (mut runner, actor_ref, stop_sender) = create_test_runner!(
            ActorPath::from("/user/pre_restart_err"),
            PreRestartErrorActor,
            None,
            ActorSystemConfig::default().actor_stop_channel_size,
        )
        .unwrap();
        let inner_system = system.clone();
        let handle = tokio::spawn(async move {
            runner
                .init(
                    inner_system,
                    stop_sender,
                    None,
                    PreRestartErrorActor::get_span("id", None),
                )
                .await;
        });
        tokio::time::timeout(Duration::from_secs(2), actor_ref.closed())
            .await
            .expect("actor should stop after max retries exceeded");
        handle.await.unwrap();
    }

    // ========== Retry strategy success path ==========

    #[derive(Debug, Clone)]
    struct RetryOnceActor {
        failed: Arc<Mutex<bool>>,
    }

    impl crate::NotPersistentActor for RetryOnceActor {}

    #[async_trait]
    impl Actor for RetryOnceActor {
        type Message = ();
        type Response = ();
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("RetryOnceActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(3),
            ))
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            {
                let mut guard = self.failed.lock().await;
                if !*guard {
                    return Ok(());
                }
                *guard = false;
            }
            Err(Error::FunctionalCritical {
                description: "fail once".into(),
            })
        }
    }

    #[async_trait]
    impl Handler<Self> for RetryOnceActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_apply_retry_strategy_success() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let actor = RetryOnceActor {
            failed: Arc::new(Mutex::new(true)),
        };
        let (mut runner, actor_ref, stop_sender) = create_test_runner!(
            ActorPath::from("/user/retry_success"),
            actor,
            None,
            ActorSystemConfig::default().actor_stop_channel_size,
        )
        .unwrap();
        let inner_system = system.clone();
        let handle = tokio::spawn(async move {
            runner
                .init(
                    inner_system,
                    stop_sender,
                    None,
                    RetryOnceActor::get_span("id", None),
                )
                .await;
        });

        // Poll until the retry cycle revives the actor instead of a fixed
        // sleep.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if actor_ref.ask(()).await.is_ok() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "actor never recovered from retry"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        actor_ref.tell_stop().await;

        tokio::time::timeout(Duration::from_secs(2), actor_ref.closed())
            .await
            .expect("actor should stop");
        handle.await.unwrap();
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    enum StaleStateMsg {
        Fault,
        Check,
    }

    impl Message for StaleStateMsg {}

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct StaleStateResponse(bool);

    impl crate::Response for StaleStateResponse {}

    #[derive(Clone)]
    struct StaleStateChild;

    impl crate::NotPersistentActor for StaleStateChild {}

    #[async_trait]
    impl Actor for StaleStateChild {
        type Message = StaleStateMsg;
        type Response = StaleStateResponse;
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("StaleStateChild", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for StaleStateChild {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            message: StaleStateMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<StaleStateResponse, Error> {
            match message {
                StaleStateMsg::Fault => {
                    ctx.set_startup_error(Error::Functional {
                        description: "stale startup error".to_owned(),
                    });
                    if let Ok(parent) =
                        ctx.get_parent::<StaleStateParent>().await
                    {
                        let _ = parent
                            .emit_fail(Error::Functional {
                                description: "force restart".to_owned(),
                            })
                            .await;
                    }
                    Ok(StaleStateResponse(false))
                }
                StaleStateMsg::Check => {
                    Ok(StaleStateResponse(ctx.startup_error().is_none()))
                }
            }
        }
    }

    #[derive(Clone)]
    struct StaleStateParent;

    impl crate::NotPersistentActor for StaleStateParent {}

    #[async_trait]
    impl Actor for StaleStateParent {
        type Message = StaleStateMsg;
        type Response = StaleStateResponse;
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("StaleStateParent", id = %id)
        }

        async fn pre_start(
            &mut self,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            ctx.create_child("child", StaleStateChild).await?;
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Self> for StaleStateParent {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _message: StaleStateMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<StaleStateResponse, Error> {
            Ok(StaleStateResponse(false))
        }

        async fn on_child_fault(
            &mut self,
            _error: Error,
            _ctx: &mut ActorContext<Self>,
        ) -> ChildAction {
            ChildAction::Restart
        }
    }

    #[test(tokio::test)]
    async fn forced_restart_success_clears_stale_startup_error() {
        let (system, mut runner) = crate::ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let runner_handle = tokio::spawn(async move { runner.run().await });
        let _parent = system
            .create_root_actor("stale-state-parent", StaleStateParent)
            .await
            .expect("parent");
        let child: ActorRef<StaleStateChild> = system
            .get_actor(&ActorPath::from("/user/stale-state-parent/child"))
            .await
            .expect("child");
        child.tell(StaleStateMsg::Fault).await.expect("fault");
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            child.ask(StaleStateMsg::Check),
        )
        .await
        .expect("check must finish")
        .expect("check must respond");
        assert!(
            response.0,
            "forced restart success must clear stale startup_error"
        );
        system.stop_system();
        let _ =
            tokio::time::timeout(Duration::from_secs(2), runner_handle).await;
    }
}

#[cfg(all(test, feature = "prometheus"))]
mod prometheus_tests {
    use crate::metrics::{
        ActorActiveLabels, ActorFailureLabels, ActorMetrics,
        ActorRestartLabels, MessageLabels,
    };
    use crate::supervision::{
        NoIntervalStrategy, Strategy, SupervisionStrategy,
    };
    use crate::{
        Actor, ActorContext, ActorPath, ActorSystemConfig, Error, Handler,
        Message, NotPersistentActor, SystemRef, SystemRunner,
    };
    use async_trait::async_trait;
    use prometheus_client::registry::Registry;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use test_log::test;
    use tokio_util::sync::CancellationToken;
    use tracing::info_span;

    #[derive(Debug, Clone)]
    struct Ping;

    impl Message for Ping {}

    #[derive(Debug, Clone)]
    struct MetricsActor;

    impl NotPersistentActor for MetricsActor {}

    #[async_trait]
    impl Actor for MetricsActor {
        type Message = Ping;
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("MetricsActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for MetricsActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: Ping,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    fn encode(registry: &Registry) -> String {
        let mut buf = String::new();
        prometheus_client::encoding::text::encode(&mut buf, registry)
            .expect("prometheus registry should encode to text");
        buf
    }

    fn system_with_metrics(
        registry: &mut Registry,
    ) -> (
        SystemRef,
        SystemRunner,
        Arc<ActorMetrics>,
        CancellationToken,
        CancellationToken,
    ) {
        let metrics = Arc::new(ActorMetrics::new());
        metrics.register_into(registry);
        let graceful = CancellationToken::new();
        let crash = CancellationToken::new();
        let (mut system, shutdown) = SystemRef::new(
            ActorSystemConfig::default(),
            graceful.clone(),
            crash.clone(),
        );
        system.actor_metrics = Some(metrics.clone());
        let runner = SystemRunner::new(shutdown);
        (system, runner, metrics, graceful, crash)
    }

    #[test(tokio::test)]
    async fn message_metrics_are_emitted() {
        let mut registry = Registry::default();
        let (system, _runner, metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let actor_ref = system
            .create_root_actor("message_metrics", MetricsActor)
            .await
            .expect("root actor should be created");

        actor_ref
            .ask(Ping)
            .await
            .expect("ask should receive a response");
        actor_ref
            .ask_stop()
            .await
            .expect("actor should stop gracefully");

        assert_eq!(
            metrics
                .actor_messages_processed_total
                .get_or_create(&MessageLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<MetricsActor>()),
                    kind: "ask",
                    result: "ok",
                })
                .get(),
            1
        );

        let output = encode(&registry);
        assert!(output.contains("ave_actors_actor_messages_processed_total"));
        assert!(output.contains("ave_actors_actor_message_duration_seconds"));
    }

    #[derive(Debug, Clone)]
    struct FailingPreStartActor;

    impl NotPersistentActor for FailingPreStartActor {}

    #[async_trait]
    impl Actor for FailingPreStartActor {
        type Message = ();
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("FailingPreStartActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Stop
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "pre_start failure".to_owned(),
            })
        }
    }

    #[async_trait]
    impl Handler<Self> for FailingPreStartActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    struct Crash;

    impl Message for Crash {}

    #[derive(Debug, Clone)]
    struct FailingHandleActor;

    impl NotPersistentActor for FailingHandleActor {}

    #[async_trait]
    impl Actor for FailingHandleActor {
        type Message = Crash;
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("FailingHandleActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for FailingHandleActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: Crash,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "handle failure".to_owned(),
            })
        }
    }

    #[test(tokio::test)]
    async fn pre_start_failure_emits_failed_metric() {
        let mut registry = Registry::default();
        let (system, _runner, metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let result = system
            .create_root_actor("pre_start_failure", FailingPreStartActor)
            .await;
        assert!(result.is_err());

        assert_eq!(
            metrics
                .actor_failed_total
                .get_or_create(&ActorFailureLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<
                        FailingPreStartActor,
                    >()),
                    phase: "pre_start",
                })
                .get(),
            1
        );

        let output = encode(&registry);
        assert!(output.contains("ave_actors_actor_failed_total"));
        assert!(output.contains("phase=\"pre_start\""));
    }

    #[test(tokio::test)]
    async fn handle_failure_counts_processed_metric_not_failed_metric() {
        let mut registry = Registry::default();
        let (system, _runner, metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let actor_ref = system
            .create_root_actor("handle_failure", FailingHandleActor)
            .await
            .expect("root actor should be created");

        // The ask will return the error produced by handle_message.
        let _ = actor_ref.ask(Crash).await;
        actor_ref
            .ask_stop()
            .await
            .expect("actor should stop gracefully");

        assert_eq!(
            metrics
                .actor_messages_processed_total
                .get_or_create(&MessageLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<
                        FailingHandleActor,
                    >()),
                    kind: "ask",
                    result: "err",
                })
                .get(),
            1
        );
        assert_eq!(
            metrics
                .actor_failed_total
                .get_or_create(&ActorFailureLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<
                        FailingHandleActor,
                    >()),
                    phase: "handle",
                })
                .get(),
            0
        );
    }

    #[derive(Debug, Clone)]
    struct RestartingActor {
        first_attempt: Arc<AtomicBool>,
    }

    impl NotPersistentActor for RestartingActor {}

    #[async_trait]
    impl Actor for RestartingActor {
        type Message = ();
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("RestartingActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(1),
            ))
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            if self.first_attempt.load(Ordering::SeqCst) {
                self.first_attempt.store(false, Ordering::SeqCst);
                Err(Error::FunctionalCritical {
                    description: "first pre_start fails".to_owned(),
                })
            } else {
                Ok(())
            }
        }
    }

    #[async_trait]
    impl Handler<Self> for RestartingActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn actor_restarted_total_is_incremented_on_restart() {
        let mut registry = Registry::default();
        let (system, _runner, metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let actor_ref = system
            .create_root_actor(
                "restarted_actor",
                RestartingActor {
                    first_attempt: Arc::new(AtomicBool::new(true)),
                },
            )
            .await
            .expect("root actor should be created after retry");

        actor_ref
            .ask_stop()
            .await
            .expect("actor should stop gracefully");

        assert_eq!(
            metrics
                .actor_restarted_total
                .get_or_create(&ActorRestartLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(
                        std::any::type_name::<RestartingActor>()
                    ),
                    strategy: "NoInterval",
                })
                .get(),
            1
        );

        let output = encode(&registry);
        assert!(output.contains("ave_actors_actor_restarted_total"));
        assert!(output.contains("strategy=\"NoInterval\""));
    }

    #[derive(Debug, Clone)]
    struct PreRestartFailingActor;

    impl NotPersistentActor for PreRestartFailingActor {}

    #[async_trait]
    impl Actor for PreRestartFailingActor {
        type Message = ();
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("PreRestartFailingActor", id = %id)
        }

        fn supervision_strategy() -> SupervisionStrategy {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(1),
            ))
        }

        async fn pre_start(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "pre_start fails".to_owned(),
            })
        }

        async fn pre_restart(
            &mut self,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::FunctionalCritical {
                description: "pre_restart fails".to_owned(),
            })
        }
    }

    #[async_trait]
    impl Handler<Self> for PreRestartFailingActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn pre_restart_failure_emits_failed_metric() {
        let mut registry = Registry::default();
        let (system, _runner, metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let result = system
            .create_root_actor("pre_restart_failure", PreRestartFailingActor)
            .await;
        assert!(result.is_err());

        assert_eq!(
            metrics
                .actor_failed_total
                .get_or_create(&ActorFailureLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<
                        PreRestartFailingActor,
                    >()),
                    phase: "pre_start",
                })
                .get(),
            1
        );
        assert_eq!(
            metrics
                .actor_failed_total
                .get_or_create(&ActorFailureLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<
                        PreRestartFailingActor,
                    >()),
                    phase: "pre_restart",
                })
                .get(),
            1
        );

        let output = encode(&registry);
        assert!(output.contains("ave_actors_actor_failed_total"));
        assert!(output.contains("phase=\"pre_restart\""));
    }

    #[test(tokio::test)]
    async fn actor_active_increments_on_start_and_decrements_on_stop() {
        let mut registry = Registry::default();
        let (system, _runner, metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let actor_ref = system
            .create_root_actor("active_actor", MetricsActor)
            .await
            .expect("root actor should be created");

        assert_eq!(
            metrics
                .actor_active
                .get_or_create(&ActorActiveLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<MetricsActor>()),
                })
                .get(),
            1
        );

        actor_ref
            .ask_stop()
            .await
            .expect("actor should stop gracefully");
        actor_ref.closed().await;

        assert_eq!(
            metrics
                .actor_active
                .get_or_create(&ActorActiveLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from(std::any::type_name::<MetricsActor>()),
                })
                .get(),
            0
        );

        let output = encode(&registry);
        assert!(output.contains("ave_actors_actor_active"));
    }

    #[test(tokio::test)]
    async fn message_wait_metric_is_emitted() {
        let mut registry = Registry::default();
        let (system, _runner, _metrics, _graceful, _crash) =
            system_with_metrics(&mut registry);

        let actor_ref = system
            .create_root_actor("wait_metric", MetricsActor)
            .await
            .expect("root actor should be created");

        actor_ref
            .ask(Ping)
            .await
            .expect("ask should receive a response");
        actor_ref
            .ask_stop()
            .await
            .expect("actor should stop gracefully");

        let output = encode(&registry);
        assert!(output.contains("ave_actors_actor_message_wait_seconds"));
    }
}
