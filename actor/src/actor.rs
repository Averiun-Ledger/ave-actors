//! Core actor traits, types, and lifecycle hooks.

use crate::{
    ActorPath, Error, ParentRef, TimerKey,
    handler::HandleHelper,
    instance::ActorInstanceId,
    middleware::MessageMetadata,
    parent_ref::boxed_notifier,
    runner::{StopHandle, StopSender},
    sink::Sink,
    supervision::SupervisionStrategy,
    system::SystemRef,
    timer::TimerScheduler,
};

use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use async_trait::async_trait;

use serde::{Serialize, de::DeserializeOwned};
use tracing::Span;

use dashmap::DashMap;
use std::{
    collections::HashMap,
    fmt::Debug,
    sync::{Arc, Mutex},
    time::Duration,
};

tokio::task_local! {
    /// Path of the actor currently handling a message on this task.
    /// Actor-to-actor sends use it as the `sender` path of the envelope.
    static CURRENT_SENDER_PATH: ActorPath;
}

pub fn current_sender_path() -> Option<ActorPath> {
    CURRENT_SENDER_PATH.try_with(Clone::clone).ok()
}

pub async fn with_sender_path<F>(path: ActorPath, future: F) -> F::Output
where
    F: std::future::Future,
{
    CURRENT_SENDER_PATH.scope(path, future).await
}

/// Tasks whose lifetime is bound to one actor incarnation.
///
/// The set retains join capability while each spawn call still returns its own
/// `JoinHandle` to the caller. Abort handles are removed in O(1) when a task
/// finishes; during cleanup the registry closes admission for new tasks and
/// waits until every concurrently registered task has been aborted or joined.
#[doc(hidden)]
pub struct SpawnedTasks {
    tracker: TaskTracker,
    state: Arc<Mutex<SpawnedTaskState>>,
}

struct SpawnedTaskState {
    next_id: u64,
    closing: bool,
    aborts: HashMap<u64, AbortHandle>,
}

struct SpawnedTaskGuard {
    state: Arc<Mutex<SpawnedTaskState>>,
    id: u64,
}

impl Drop for SpawnedTaskGuard {
    fn drop(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.aborts.remove(&self.id);
    }
}

impl SpawnedTasks {
    pub(crate) fn new() -> Self {
        Self {
            tracker: TaskTracker::new(),
            state: Arc::new(Mutex::new(SpawnedTaskState {
                next_id: 1,
                closing: false,
                aborts: HashMap::new(),
            })),
        }
    }

    fn spawn<F>(&self, future: F) -> JoinHandle<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        let guard_state = Arc::clone(&self.state);
        let handle = self.tracker.spawn(async move {
            let _guard = SpawnedTaskGuard {
                state: guard_state,
                id,
            };
            future.await;
        });
        state.aborts.insert(id, handle.abort_handle());
        if state.closing {
            handle.abort();
        }
        drop(state);
        handle
    }

    #[doc(hidden)]
    pub fn spawn_blocking<F, T>(&self, task: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let sender = current_sender_path();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        let guard_state = Arc::clone(&self.state);
        let handle = self.tracker.spawn_blocking(move || {
            let _guard = SpawnedTaskGuard {
                state: guard_state,
                id,
            };
            match sender {
                Some(path) => CURRENT_SENDER_PATH.sync_scope(path, task),
                None => task(),
            }
        });
        state.aborts.insert(id, handle.abort_handle());
        if state.closing {
            handle.abort();
        }
        drop(state);
        handle
    }

    pub(crate) fn abort_all(&self) {
        let handles: Vec<AbortHandle> = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.aborts.drain().map(|(_, handle)| handle).collect()
        };
        for handle in handles {
            handle.abort();
        }
    }

    /// Aborts every task and waits until all tracked futures are dropped.
    ///
    /// Admission is closed while waiting; any task concurrently registered
    /// during cleanup is aborted and covered by the wait before this returns.
    pub(crate) async fn abort_and_wait(&self) {
        loop {
            let handles: Vec<AbortHandle> = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.closing = true;
                state.aborts.drain().map(|(_, handle)| handle).collect()
            };
            for handle in handles {
                handle.abort();
            }
            self.tracker.close();
            self.tracker.wait().await;

            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.aborts.is_empty() {
                state.closing = false;
                drop(state);
                return;
            }
        }
    }
}

struct CachedChild<C: Actor + Handler<C>> {
    path: ActorPath,
    instance: ActorInstanceId,
    actor_ref: ActorRef<C>,
}

/// Execution context passed to actors during message handling and lifecycle hooks.
///
/// Provides access to the actor's path, child management, event emission,
/// and error reporting. The context is created by the actor system and passed
/// as `&mut ActorContext<A>` to all handler and lifecycle methods.
pub struct ActorContext<A: Actor + Handler<A>> {
    stop: StopSender,
    /// Identity of this actor incarnation.
    instance: ActorInstanceId,
    /// The path of the actor.
    path: ActorPath,
    /// The actor system.
    system: SystemRef,
    /// Startup error from pre_start/pre_restart; used for retry and passed to pre_restart.
    startup_error: Option<Error>,
    /// The error sender to send errors/faults to this actor's children.
    error_sender: ChildErrorSender<A::ChildError, A::ChildFault>,
    /// Parent information passed by this actor's parent; used by `get_parent`.
    parent_info: Option<crate::parent_ref::ParentInfo>,
    /// Scheduler for timers created via `schedule_once` and `schedule`.
    pub(crate) timer_scheduler: TimerScheduler<A>,
    /// Named sinks registered for this actor.
    sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
    /// Type-erased typed child handles for hot paths such as persistence.
    /// Entries are validated against the live child incarnation before use.
    child_cache: HashMap<String, Box<dyn std::any::Any + Send + Sync>>,
    /// Tasks spawned via `ActorContext::spawn` or `ActorContext::pipe_to`.
    /// They are aborted and joined before actor completion.
    spawned_tasks: Arc<SpawnedTasks>,

    /// Metadata of the message currently being handled, if any. Set by
    /// the runner before each handler invocation; absent in `pre_start`
    /// and other message-less hooks.
    current_metadata: Option<MessageMetadata>,

    span: tracing::Span,
}

/// Parameters needed to build an `ActorContext`. Grouped into a struct to keep
/// the constructor signature readable.
pub struct ActorContextParams<A: Actor + Handler<A>> {
    pub stop: StopSender,
    pub instance: ActorInstanceId,
    pub path: ActorPath,
    pub system: SystemRef,
    pub error_sender: ChildErrorSender<A::ChildError, A::ChildFault>,
    pub parent_info: Option<crate::parent_ref::ParentInfo>,
    pub timer_scheduler: TimerScheduler<A>,
    pub sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
    pub spawned_tasks: Arc<SpawnedTasks>,
    pub span: Span,
}

impl<A> ActorContext<A>
where
    A: Actor + Handler<A>,
{
    pub(crate) fn new(params: ActorContextParams<A>) -> Self {
        Self {
            span: params.span,
            stop: params.stop,
            instance: params.instance,
            path: params.path,
            system: params.system,
            startup_error: None,
            error_sender: params.error_sender,
            parent_info: params.parent_info,
            timer_scheduler: params.timer_scheduler,
            sinks: params.sinks,
            child_cache: HashMap::new(),
            spawned_tasks: params.spawned_tasks,
            current_metadata: None,
        }
    }

    /// Returns the identity of this actor incarnation.
    pub const fn instance_id(&self) -> ActorInstanceId {
        self.instance
    }
    /// Returns an `ActorRef` to this actor, or an error if it has already been removed from the system.
    pub async fn reference(&self) -> Result<ActorRef<A>, Error> {
        self.system.get_actor(&self.path).await
    }

    /// Schedules a single message to be sent to this actor after `delay`.
    /// A `delay` of zero means the message is delivered as soon as the
    /// scheduler task runs. Returns a `TimerKey` that can be used to cancel
    /// the timer.
    ///
    /// If the scheduler is shutting down, the timer is ignored but a key is
    /// still returned (cancelling it is a no-op).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `delay` exceeds one year.
    pub fn schedule_once(
        &self,
        delay: Duration,
        msg: A::Message,
    ) -> Result<TimerKey, Error> {
        self.timer_scheduler.schedule_once(delay, msg)
    }

    /// Schedules a message to be sent to this actor every `period`.
    /// Returns a `TimerKey` that can be used to cancel the timer.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `period` is zero or exceeds
    /// one year.
    pub fn schedule(
        &self,
        period: Duration,
        msg: A::Message,
    ) -> Result<TimerKey, Error>
    where
        A::Message: Clone,
    {
        self.timer_scheduler.schedule(period, msg)
    }

    /// Cancels a previously scheduled timer.
    pub fn cancel_timer(&self, key: TimerKey) {
        self.timer_scheduler.cancel(key);
    }

    /// Watches `target` and delivers a termination message to this actor when
    /// `target` stops.
    ///
    /// `msg_factory` is called with the terminated actor's path to build the
    /// message that will be sent to this actor. It allows the watcher to model
    /// the notification with its own message type.
    ///
    /// Notifications are best-effort and non-blocking: the factory runs on
    /// the target's cleanup path (panics are caught and logged), and the
    /// resulting message is enqueued with a non-blocking send. If the watcher
    /// mailbox is full or already closed, the notification is dropped with a
    /// diagnostic and no background task is left behind.
    ///
    /// Watching an already-stopped target succeeds and delivers the
    /// termination message immediately (courtesy notification).
    pub async fn watch<B, F>(
        &self,
        target: &ActorRef<B>,
        msg_factory: F,
    ) -> Result<(), Error>
    where
        B: Actor + Handler<B>,
        F: Fn(ActorPath) -> A::Message + Send + Sync + 'static,
    {
        let watcher_ref = self.reference().await?;
        let watcher_path = self.path.clone();
        let factory = Arc::new(msg_factory);

        let notify: Arc<dyn Fn(ActorPath) + Send + Sync> = Arc::new(
            move |terminated: ActorPath| {
                let sender_path = terminated.clone();
                let message = match std::panic::catch_unwind(
                    std::panic::AssertUnwindSafe(|| factory(terminated)),
                ) {
                    Ok(message) => message,
                    Err(_) => {
                        tracing::error!(
                            watcher = %watcher_path,
                            "Watch notification factory panicked; notification dropped"
                        );
                        return;
                    }
                };
                if let Err(err) =
                    watcher_ref.try_tell_from(sender_path, message)
                {
                    match err {
                        Error::MailboxFull => tracing::warn!(
                            watcher = %watcher_path,
                            error = %err,
                            "Watch notification dropped because the watcher mailbox is full"
                        ),
                        _ => tracing::debug!(
                            watcher = %watcher_path,
                            error = %err,
                            "Watch notification dropped because the watcher stopped"
                        ),
                    }
                }
            },
        );

        // Register first, then re-check termination, which starts before
        // `notify_watchers`: if notification already fired our entry (removed:
        // no courtesy needed) or ran before we registered (entry still
        // present), taking our entry makes delivery exactly-once in every
        // interleaving. Completion is deliberately too late for this check:
        // there is a cleanup window where watchers are gone but it is false.
        let target_path = target.path();
        let target_instance = target.instance_id();
        self.system
            .watch(
                target_path.clone(),
                target_instance,
                self.path.clone(),
                self.instance,
                Arc::clone(&notify),
            )
            .await?;
        if target.stop_sender.termination_started()
            && self.system.unwatch(
                target_path.clone(),
                target_instance,
                self.path.clone(),
                self.instance,
            )
        {
            notify(target_path);
        }
        Ok(())
    }

    /// Stops watching `target` from this actor.
    ///
    /// If this actor was not watching `target`, this is a no-op.
    pub fn unwatch<B>(&self, target: &ActorRef<B>)
    where
        B: Actor + Handler<B>,
    {
        self.system.unwatch(
            target.path(),
            target.instance_id(),
            self.path.clone(),
            self.instance,
        );
    }

    /// Spawns an asynchronous task whose lifetime is bound to this actor.
    ///
    /// The task runs on the Tokio runtime, but it is automatically aborted when
    /// the actor stops or restarts. This is useful for work that must not
    /// outlive the actor, such as sending a delayed message to another actor
    /// or calling an external API.
    ///
    /// The returned `JoinHandle` can be awaited or ignored; the actor will
    /// abort the task on shutdown regardless.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let sender = current_sender_path();
        self.spawned_tasks.spawn(async move {
            match sender {
                Some(path) => with_sender_path(path, future).await,
                None => future.await,
            }
        })
    }

    /// Returns the internal tracking registry used by actor-owned blocking
    /// subsystems. Blocking work spawned through it is awaited before this
    /// actor's completion, including when the runner is aborted.
    #[doc(hidden)]
    pub fn spawned_tasks(&self) -> Arc<SpawnedTasks> {
        Arc::clone(&self.spawned_tasks)
    }

    /// Like [`pipe_to`](crate::pipe_to), but the delivery task is bound to
    /// this actor: stopping or restarting the actor aborts a pending pipe.
    pub fn pipe_to<T, F>(
        &self,
        future: F,
        target: ActorRef<T>,
    ) -> JoinHandle<()>
    where
        T: Actor + Handler<T>,
        F: std::future::Future<Output = T::Message> + Send + 'static,
    {
        self.spawn(async move {
            let message = future.await;
            let _ = target.tell(message).await;
        })
    }

    /// Aborts every task spawned through this context.
    pub(crate) fn abort_spawned_tasks(&self) {
        self.spawned_tasks.abort_all();
    }

    /// Aborts and joins every task spawned by a failed lifecycle attempt.
    pub(crate) async fn abort_and_wait_spawned_tasks(&self) {
        self.spawned_tasks.abort_and_wait().await;
    }

    /// Returns the hierarchical path that uniquely identifies this actor in the system.
    pub const fn path(&self) -> &ActorPath {
        &self.path
    }

    /// Returns a reference to the actor system this actor belongs to.
    pub const fn system(&self) -> &SystemRef {
        &self.system
    }

    /// Metadata of the message currently being handled, if any.
    ///
    /// Set by the runner before each handler invocation; `None` in
    /// `pre_start` and other message-less hooks.
    pub const fn message_metadata(&self) -> Option<MessageMetadata> {
        self.current_metadata
    }

    /// Correlation id of the message currently being handled, if any.
    ///
    /// Pass it to `tell_with` / `ask_with` to continue the causal
    /// chain instead of starting a new one.
    pub fn correlation_id(&self) -> Option<u64> {
        self.current_metadata
            .map(|metadata| metadata.correlation_id)
    }

    pub(crate) const fn set_current_metadata(
        &mut self,
        metadata: MessageMetadata,
    ) {
        self.current_metadata = Some(metadata);
    }

    /// Clears the message metadata before a message-less hook or after a
    /// handled message, so hooks never observe a stale correlation id.
    pub(crate) const fn clear_current_metadata(&mut self) {
        self.current_metadata = None;
    }

    /// Returns a typed handle to the parent actor, or an error if this is a root
    /// actor or the parent's type does not match `P`.
    pub async fn get_parent<P: Actor + Handler<P>>(
        &self,
    ) -> Result<ParentRef<P>, Error> {
        let parent_info =
            self.parent_info.as_ref().ok_or_else(|| Error::NotFound {
                path: self.path.parent(),
            })?;
        let actor_ref = parent_info
            .actor_ref
            .downcast_ref::<ActorRef<P>>()
            .cloned()
            .ok_or_else(|| Error::NotFound {
                path: self.path.parent(),
            })?;
        let notifier = Arc::clone(&parent_info.notifier);
        Ok(ParentRef::new(actor_ref, notifier, self.stop.clone()))
    }

    pub(crate) async fn stop_children(&self) {
        // Child registrations live in SystemRef's indexed hierarchy; snapshot
        // them here so no per-child watcher task or queued notification is
        // needed to forget terminated children.
        let handles: Vec<(ActorPath, StopHandle)> =
            self.system.child_stop_handles(&self.path);
        let child_count = handles.len();
        if child_count > 0 {
            tracing::debug!(child_count, "Stopping child actors");
        }
        let mut set = tokio::task::JoinSet::new();
        for (path, handle) in handles {
            if handle.is_closed() {
                continue;
            }
            set.spawn(async move {
                let clean = handle.stop_and_wait().await;
                if !clean {
                    tracing::warn!(
                        child = %path,
                        "Child actor missed its stop deadline; \
                         waiting for complete cleanup"
                    );
                    handle.sender().closed().await;
                }
                clean
            });
        }
        while let Some(result) = set.join_next().await {
            match result {
                Ok(true) => {}
                Ok(false) => self.stop.mark_incomplete(),
                Err(error) => {
                    self.stop.mark_incomplete();
                    tracing::error!(
                        %error,
                        "Child cleanup task failed during shutdown"
                    );
                }
            }
        }
    }

    /// Sends a stop signal to this actor. Pass `Some(sender)` to receive a
    /// confirmation when shutdown completes.
    ///
    /// The call itself never blocks on a full stop channel: the runner owns
    /// the only receiver and may be executing this very handler.
    pub async fn stop(&self, sender: Option<oneshot::Sender<()>>) {
        self.stop.request_stop();
        if let Some(sender) = sender {
            self.stop.register_stop_waiter(sender);
        }
    }

    /// Register a named sink for this actor.
    ///
    /// Creates a sink with the given name and concurrency limit, attaches the
    /// actor's path and metrics collection, and inserts it into the actor's
    /// sink map. If a sink with the same name already exists it is replaced;
    /// the new sink is returned so callers can add subscribers. The previous
    /// sink, if any, is terminated immediately.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `max_concurrent` is invalid.
    pub fn register_sink(
        &self,
        name: impl Into<String>,
        max_concurrent: Option<usize>,
    ) -> Result<Sink<A::SinkEvent>, Error> {
        #[cfg(feature = "prometheus")]
        let sink = Sink::new_with_metrics(
            name,
            max_concurrent,
            self.path().clone(),
            crate::runner::actor_type_name::<A>(),
            A::detailed_metrics(),
            self.system.actor_metrics(),
        )?;
        #[cfg(not(feature = "prometheus"))]
        let sink = Sink::new(name, max_concurrent)?;
        let old = self.sinks.insert(sink.name().to_string(), sink.clone());
        if let Some(old) = old {
            old.terminate();
        }
        Ok(sink)
    }

    /// Register a named sink with a custom event buffer capacity.
    ///
    /// This is the same as [`ActorContext::register_sink`], but allows the
    /// buffer capacity to be configured.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `max_concurrent` or
    /// `buffer_capacity` are invalid.
    pub fn register_sink_with_buffer(
        &self,
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        buffer_capacity: usize,
    ) -> Result<Sink<A::SinkEvent>, Error> {
        #[cfg(feature = "prometheus")]
        let sink = Sink::with_buffer_and_metrics(
            name,
            max_concurrent,
            buffer_capacity,
            self.path().clone(),
            crate::runner::actor_type_name::<A>(),
            A::detailed_metrics(),
            self.system.actor_metrics(),
        )?;
        #[cfg(not(feature = "prometheus"))]
        let sink = Sink::with_buffer(name, max_concurrent, buffer_capacity)?;
        let old = self.sinks.insert(sink.name().to_string(), sink.clone());
        if let Some(old) = old {
            old.terminate();
        }
        Ok(sink)
    }

    /// Remove the sink named `name`, terminate it, and return it if present.
    ///
    /// Pending events are discarded and its dispatcher/pumps are aborted so
    /// no user code runs for a removed sink.
    pub fn remove_sink(&self, name: &str) -> Option<Sink<A::SinkEvent>> {
        self.sinks.remove(name).map(|(_, sink)| {
            sink.terminate();
            sink
        })
    }

    /// Send `event` to the sink named `sink_name`.
    ///
    /// If the sink does not exist a `debug!` log is emitted and the event
    /// is silently dropped (no-op).
    pub fn publish_to(&self, sink_name: impl AsRef<str>, event: A::SinkEvent) {
        let name = sink_name.as_ref();
        let sink = self.sinks.get(name).map(|entry| entry.value().clone());
        if let Some(sink) = sink {
            sink.send(Arc::new(event));
        } else {
            tracing::debug!(sink = %name, "Sink not found, event dropped");
        }
    }

    /// Send `event` to every registered sink (fire-and-forget).
    pub fn publish_all(&self, event: A::SinkEvent) {
        let event = Arc::new(event);
        // Snapshot the sink handles and release all DashMap shards before
        // invoking any sink code.
        let sinks: Vec<Sink<A::SinkEvent>> = self
            .sinks
            .iter()
            .map(|entry| entry.value().clone())
            .collect();
        for sink in sinks {
            sink.send(Arc::clone(&event));
        }
    }

    /// Send `event` to sinks whose name satisfies `predicate`
    /// (fire-and-forget).
    ///
    /// The predicate is user code: it runs over a snapshot after every
    /// registry lock has been released, so it may safely register or remove
    /// sinks without deadlocking the actor.
    pub fn publish_filtered(
        &self,
        predicate: impl Fn(&str) -> bool,
        event: A::SinkEvent,
    ) {
        let event = Arc::new(event);
        let sinks: Vec<(Arc<str>, Sink<A::SinkEvent>)> = self
            .sinks
            .iter()
            .map(|entry| (entry.value().name_arc(), entry.value().clone()))
            .collect();
        for (name, sink) in sinks {
            if predicate(name.as_ref()) {
                sink.send(Arc::clone(&event));
            }
        }
    }

    /// Spawns a child actor and registers it under this actor's path.
    ///
    /// `name` becomes the last segment of the child's path. Returns an [`ActorRef`]
    /// to the new child on success, or an error if the actor system is shutting down
    /// or a child with the same name already exists.
    pub async fn create_child<C, I>(
        &mut self,
        name: &str,
        actor_init: I,
    ) -> Result<ActorRef<C>, Error>
    where
        C: Actor + Handler<C>,
        I: crate::IntoActor<C>,
    {
        tracing::debug!(child_name = %name, "Creating child actor");
        ActorPath::validate_segment(name)?;
        let actor = actor_init.into_actor();
        let path = self.path.clone() / name;
        let parent_info = crate::parent_ref::ParentInfo {
            actor_ref: Arc::new(self.reference().await?),
            notifier: boxed_notifier(self.error_sender.clone()),
        };
        let result = self
            .system
            .create_actor_path(
                path.clone(),
                actor,
                Some(parent_info),
                C::get_span(name, Some(self.span.clone())),
            )
            .await;

        match result {
            Ok((actor_ref, _stop_handle)) => {
                tracing::debug!(child_name = %name, "Child actor created");
                Ok(actor_ref)
            }
            Err(e) => {
                tracing::debug!(child_name = %name, error = %e, "Failed to create child actor");
                Err(e)
            }
        }
    }

    /// Looks up a running child actor by its id and returns a typed handle.
    ///
    /// `name` must be a single valid path segment (the same rule used by
    /// [`create_child`](Self::create_child)); empty names, separators, and
    /// surrounding whitespace are rejected with
    /// [`Error::InvalidConfiguration`]. Returns [`Error::NotFound`] if no
    /// child with that name exists or if the child's message type does not
    /// match the requested actor type `C`.
    pub async fn get_child<C>(&self, name: &str) -> Result<ActorRef<C>, Error>
    where
        C: Actor + Handler<C>,
    {
        ActorPath::validate_segment(name)?;
        let path = self.path.clone() / name;
        self.system.get_actor(&path).await
    }

    /// Looks up a typed child and caches the handle until that child's
    /// incarnation disappears. Hot paths such as persistence avoid rebuilding
    /// the child path and cloning the `ActorRef` on every call.
    #[doc(hidden)]
    pub async fn cached_child<C>(
        &mut self,
        name: &str,
    ) -> Result<&ActorRef<C>, Error>
    where
        C: Actor + Handler<C>,
    {
        ActorPath::validate_segment(name)?;
        let valid = self
            .child_cache
            .get(name)
            .and_then(|entry| entry.downcast_ref::<CachedChild<C>>())
            .is_some_and(|cached| {
                self.system.instance_at(&cached.path) == Some(cached.instance)
            });
        if !valid {
            let path = self.path.clone() / name;
            let actor_ref = self.system.get_actor::<C>(&path).await?;
            let instance = actor_ref.instance_id();
            self.child_cache.insert(
                name.to_owned(),
                Box::new(CachedChild {
                    path,
                    instance,
                    actor_ref,
                }),
            );
        }
        self.child_cache
            .get(name)
            .and_then(|entry| entry.downcast_ref::<CachedChild<C>>())
            .map(|cached| &cached.actor_ref)
            .ok_or_else(|| Error::NotFound {
                path: self.path.clone(),
            })
    }

    pub(crate) fn startup_error(&self) -> Option<Error> {
        self.startup_error.clone()
    }

    pub(crate) fn set_startup_error(&mut self, error: Error) {
        self.startup_error = Some(error);
    }

    pub(crate) fn clean_startup_error(&mut self) {
        self.startup_error = None;
    }
}

/// The current lifecycle state of an actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActorLifecycle {
    /// The actor is created.
    Created,
    /// The actor is started.
    Started,
    /// The actor is restarted.
    Restarted,
    /// The actor is failed.
    Failed,
    /// The actor is stopped.
    Stopped,
    /// The actor is terminated.
    Terminated,
}

/// The action that a child actor will take when an error occurs.
#[derive(Debug, Clone)]
pub enum ChildAction {
    /// The child actor will stop.
    Stop,
    /// The child actor will restart.
    Restart,
    /// Delegate the action to the child supervision strategy.
    Delegate,
}

/// Child error receiver.
pub type ChildErrorReceiver<E, F> = mpsc::Receiver<ChildError<E, F>>;

/// Child error sender.
pub type ChildErrorSender<E, F> = mpsc::Sender<ChildError<E, F>>;

/// Message sent from a child to its parent on error, fault, or stop.
pub enum ChildError<E, F> {
    /// Error in child.
    Error {
        /// The error that caused the failure.
        error: E,
    },
    /// Fault in child.
    Fault {
        /// The fault that caused the failure.
        error: F,
        /// The sender will communicate the action to be carried out to the child.
        sender: oneshot::Sender<ChildAction>,
    },
}

/// Strategy applied when an actor's mailbox reaches its capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowStrategy {
    /// Block the sender until there is room in the mailbox.
    Backpressure,
    /// Silently discard the message being sent.
    ///
    /// This only applies to `tell`; `ask` uses backpressure because it must
    /// return a response to the caller.
    DropNewest,
    /// Return `Error::MailboxFull` to the sender immediately.
    Fail,
}

/// Minimum allowed mailbox capacity.
pub const MIN_MAILBOX_CAPACITY: usize = 1;

/// Maximum allowed mailbox capacity.
pub const MAX_MAILBOX_CAPACITY: usize = 1_000_000;

/// Validates that `capacity` is within the allowed mailbox capacity range.
pub fn validate_mailbox_capacity(capacity: usize) -> Result<(), Error> {
    if capacity < MIN_MAILBOX_CAPACITY {
        return Err(Error::InvalidConfiguration {
            component: "actor mailbox".to_owned(),
            reason: format!(
                "mailbox capacity {capacity} is below the minimum {MIN_MAILBOX_CAPACITY}"
            ),
        });
    }
    if capacity > MAX_MAILBOX_CAPACITY {
        return Err(Error::InvalidConfiguration {
            component: "actor mailbox".to_owned(),
            reason: format!(
                "mailbox capacity {capacity} exceeds the maximum {MAX_MAILBOX_CAPACITY}"
            ),
        });
    }
    Ok(())
}

/// Minimum allowed value for timeout-related actor configuration.
pub const MIN_TIMEOUT: Duration = Duration::from_millis(1);

/// Maximum allowed value for timeout-related actor configuration.
pub const MAX_TIMEOUT: Duration = Duration::from_secs(300);

/// Validates that `timeout` is within the allowed timeout range.
pub fn validate_timeout(name: &str, timeout: Duration) -> Result<(), Error> {
    if timeout < MIN_TIMEOUT {
        return Err(Error::InvalidConfiguration {
            component: name.to_owned(),
            reason: format!(
                "timeout {timeout:?} is below the minimum {MIN_TIMEOUT:?}"
            ),
        });
    }
    if timeout > MAX_TIMEOUT {
        return Err(Error::InvalidConfiguration {
            component: name.to_owned(),
            reason: format!(
                "timeout {timeout:?} exceeds the maximum {MAX_TIMEOUT:?}"
            ),
        });
    }
    Ok(())
}

/// Validates an optional timeout, treating `None` as valid.
pub fn validate_optional_timeout(
    name: &str,
    timeout: Option<Duration>,
) -> Result<(), Error> {
    if let Some(timeout) = timeout {
        validate_timeout(name, timeout)?;
    }
    Ok(())
}

/// Minimum allowed value for `Actor::max_timers`.
pub const MIN_MAX_TIMERS: usize = 1;

/// Maximum allowed value for `Actor::max_timers`.
pub const MAX_MAX_TIMERS: usize = 100_000;

/// Validates that `max_timers` is within the allowed range.
pub fn validate_max_timers(max_timers: usize) -> Result<(), Error> {
    if max_timers < MIN_MAX_TIMERS {
        return Err(Error::InvalidConfiguration {
            component: "actor timers".to_owned(),
            reason: format!(
                "max_timers {max_timers} is below the minimum {MIN_MAX_TIMERS}"
            ),
        });
    }
    if max_timers > MAX_MAX_TIMERS {
        return Err(Error::InvalidConfiguration {
            component: "actor timers".to_owned(),
            reason: format!(
                "max_timers {max_timers} exceeds the maximum {MAX_MAX_TIMERS}"
            ),
        });
    }
    Ok(())
}

/// Defines the identity and associated types of an actor.
///
/// Implement this trait together with [`Handler`] on your actor struct.
/// The actor system uses these associated types to wire up message channels,
/// event broadcasts, and tracing spans.
#[async_trait]
pub trait Actor: Send + Sync + Sized + 'static + Handler<Self> {
    /// The type of messages this actor accepts.
    type Message: Message;

    /// The type of events this actor can broadcast to subscribers.
    type Event: Event;

    /// The type of events this actor sends to its sinks.
    type SinkEvent: Event;

    /// The type returned by the actor in response to each message.
    type Response: Response;

    /// The type of errors that children of this actor may report to it.
    type ChildError: Debug + Send + Sync + std::any::Any + 'static;

    /// The type of faults that children of this actor may report to it.
    type ChildFault: Debug
        + Clone
        + From<Error>
        + Send
        + Sync
        + std::any::Any
        + 'static;

    /// Creates the tracing span for this actor instance.
    ///
    /// `id` is the actor's path string; `parent` is the parent actor's span, if any.
    /// Return an `info_span!` or similar to attach all actor logs to this span.
    fn get_span(id: &str, parent_span: Option<Span>) -> tracing::Span;

    /// Maximum time to spend processing critical mailbox messages during
    /// shutdown before dropping them.
    fn mailbox_drain_timeout() -> std::time::Duration {
        std::time::Duration::from_secs(5)
    }

    /// Maximum time to spend draining pending published events during
    /// shutdown before giving up.
    fn event_drain_timeout() -> std::time::Duration {
        std::time::Duration::from_secs(5)
    }

    /// Maximum time to wait for `pre_start` to complete.
    ///
    /// Defaults to 5 seconds; `None` disables the timeout (waits forever).
    /// Override per actor when startup legitimately takes longer.
    fn startup_timeout() -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    /// Maximum time a parent waits for this actor to acknowledge a stop request.
    ///
    /// Defaults to 5 seconds; `None` disables the timeout (waits forever).
    /// Override per actor with slow shutdown sequences.
    fn stop_timeout() -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    /// Enables per-actor-path metric series for this actor type.
    ///
    /// Aggregate metrics are always keyed by scope and actor type (bounded).
    /// Returning `true` additionally records path-labeled detail series for
    /// failures and mailbox events. Only opt in for small, fixed actor
    /// sets: each distinct path creates permanent series.
    fn detailed_metrics() -> bool {
        false
    }

    /// Returns the supervision strategy applied when this actor fails at startup.
    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Stop
    }

    /// Whether exhausting supervision on a root actor should crash the whole
    /// system (exit code 1).
    ///
    /// Default `false`: an unrecoverable root stops, but the operator decides
    /// whether the process should exit. Set `true` to opt into automatic
    /// crash escalation; the `SystemRunner` then returns
    /// [`ShutdownReason::Crash`](crate::ShutdownReason::Crash).
    fn crash_system_on_failure() -> bool {
        false
    }

    /// Maximum number of pending timers this actor may have scheduled at once.
    ///
    /// Must be between 1 and 100,000 inclusive.
    /// Scheduling beyond this limit fails with
    /// [`Error::InvalidConfiguration`].
    fn max_timers() -> usize {
        MAX_MAX_TIMERS
    }

    /// Maximum number of messages that can be queued in this actor's mailbox.
    ///
    /// Must be between 1 and 1,000,000 inclusive. Values outside this range
    /// cause actor creation to fail with [`Error::InvalidConfiguration`].
    fn mailbox_capacity() -> usize {
        1024
    }

    /// Strategy to apply when the mailbox is full.
    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::Backpressure
    }

    /// Called once before the actor begins processing messages.
    ///
    /// Override to initialize resources, spawn child actors, or connect to external
    /// services. Return an error to abort startup; the supervision strategy determines
    /// whether a retry is attempted.
    async fn pre_start(
        &mut self,
        _context: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Called when the actor is about to be restarted after a failure.
    ///
    /// The default implementation delegates to `pre_start`, so any initialization
    /// logic defined there runs again on restart.
    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.pre_start(ctx).await
    }

    /// Called when the actor is about to stop, before children are stopped.
    ///
    /// Override to flush state, emit a final event, or notify external services.
    /// Errors are logged but do not prevent the actor from stopping.
    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Called after all children have stopped and the actor is fully shut down. Override for final cleanup.
    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// Maps a handler response to an event; call explicitly when you need that conversion.
    fn from_response(_response: Self::Response) -> Result<Self::Event, Error> {
        Err(Error::Functional {
            description: "Not implemented".to_string(),
        })
    }
}

/// Application-defined values that an actor may publish, persist, or apply via `on_event`.
pub trait Event:
    Serialize + DeserializeOwned + Debug + Send + Sync + 'static
{
}

/// Defines the type of value an actor receives as a message.
///
/// Messages are moved into the envelope and delivered by value without an
/// extra clone. Cloning is only paid by callers that fan out the same message
/// to several targets; keep message types small and cheap to clone and wrap
/// large payloads in [`Arc`](std::sync::Arc).
pub trait Message: Clone + Send + Sync + 'static {
    /// Returns `true` if this message must be processed before the actor stops; defaults to `false`.
    fn is_critical(&self) -> bool {
        false
    }
}

/// Defines the type of value an actor returns in response to a message.
pub trait Response: Send + Sync + 'static {}

impl Response for () {}
impl Event for () {}
impl Message for () {}

/// Defines how an actor processes its incoming messages.
///
/// Implement this together with [`Actor`]. The actor system calls
/// `handle_message` for every message delivered to the actor.
#[async_trait]
pub trait Handler<A: Actor + Handler<A>>: Send + Sync {
    /// Processes `msg` sent by `sender` and returns a response.
    ///
    /// `sender` identifies the actor that originated the delivery:
    ///
    /// - messages sent from actor code (handlers, lifecycle hooks, or tasks
    ///   spawned with [`ActorContext::spawn`](crate::ActorContext::spawn) or
    ///   [`ActorContext::pipe_to`](crate::ActorContext::pipe_to)) carry the
    ///   path of the sending actor;
    /// - watch notifications carry the path of the terminated actor that
    ///   triggered the notification;
    /// - messages sent from outside any actor execution context through an
    ///   [`ActorRef`] carry an empty `ActorPath` (`"/"`, see
    ///   [`ActorPath::is_empty`]).
    ///
    /// `ctx` gives access to the actor's context for spawning children, emitting events,
    /// or reporting errors. Return an error to signal a failure; the error is propagated
    /// back to the caller of [`ActorRef::ask`].
    async fn handle_message(
        &mut self,
        sender: ActorPath,
        msg: A::Message,
        ctx: &mut ActorContext<A>,
    ) -> Result<A::Response, Error>;

    /// Called when the actor wants to apply an event to its own state; not invoked automatically by the runtime.
    async fn on_event(&mut self, _event: A::Event, _ctx: &mut ActorContext<A>) {
        // Default implementation.
    }

    /// Called when a child actor reports an error via its parent's
    /// [`ParentRef::emit_error`].
    ///
    /// Override to inspect `error` and decide whether to escalate it. The default
    /// implementation does nothing.
    async fn on_child_error(
        &mut self,
        error: A::ChildError,
        _ctx: &mut ActorContext<A>,
    ) {
        tracing::error!(error = ?error, "Child actor error");
    }

    /// Called when a child actor fails unrecoverably and reports a fault via its
    /// parent's [`ParentRef::emit_fail`].
    ///
    /// Return [`ChildAction::Stop`] to stop the child that reported the fault
    /// (it does not escalate to the grandparent), [`ChildAction::Restart`] to
    /// force a restart even when the child's local strategy is `Stop`, or
    /// [`ChildAction::Delegate`] to let the child's own supervision strategy
    /// decide. The default returns `Stop`.
    async fn on_child_fault(
        &mut self,
        error: A::ChildFault,
        _ctx: &mut ActorContext<A>,
    ) -> ChildAction {
        tracing::error!(error = ?error, "Child actor fault, stopping child");
        // Default implementation from child actor errors.
        ChildAction::Stop
    }
}

/// Typed, cloneable handle to a running actor.
///
/// Use this to send messages with [`ask`](ActorRef::ask), register event
/// sinks with [`register_sink`](ActorRef::register_sink), or stop the actor
/// with [`ask_stop`](ActorRef::ask_stop) or
/// [`tell_stop`](ActorRef::tell_stop).
/// Cloning an `ActorRef` is cheap — all clones share the same underlying channels.
///
/// # Sender identity
///
/// When a send is issued from an actor's execution context (a handler,
/// lifecycle hook, or task spawned through [`ActorContext::spawn`]), the
/// receiving handler observes that actor's path as `sender`. Calls made
/// outside an actor context observe an empty `ActorPath` (`"/"`). See
/// [`Handler::handle_message`] for the full contract.
pub struct ActorRef<A>
where
    A: Actor + Handler<A>,
{
    /// The path of the actor.
    path: Arc<ActorPath>,
    /// Identity of the incarnation this handle points at.
    instance: ActorInstanceId,
    /// The handle helper.
    sender: HandleHelper<A>,
    /// The actor stop sender.
    stop_sender: StopSender,
    /// Cancelled only after the incarnation's complete cleanup.
    completion: CancellationToken,
    /// Named sinks registered for this actor.
    sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
    /// Optional Prometheus metrics collection shared by the actor system.
    #[cfg(feature = "prometheus")]
    metrics: Option<Arc<crate::metrics::ActorMetrics>>,
}

impl<A> ActorRef<A>
where
    A: Actor + Handler<A>,
{
    /// Create a new actor reference.
    ///
    /// This constructor is internal to the actor runtime. Most callers should
    /// obtain an `ActorRef` from
    /// [`SystemRef::create_root_actor`](crate::SystemRef::create_root_actor)
    /// or [`ActorContext::create_child`](crate::ActorContext::create_child).
    #[cfg(not(feature = "prometheus"))]
    pub(crate) const fn new(
        path: Arc<ActorPath>,
        instance: ActorInstanceId,
        sender: HandleHelper<A>,
        stop_sender: StopSender,
        completion: CancellationToken,
        sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
    ) -> Self {
        Self {
            path,
            instance,
            sender,
            stop_sender,
            completion,
            sinks,
        }
    }

    /// Create a new actor reference with metrics collection.
    ///
    /// This is the internal constructor used by the actor runtime when the
    /// `prometheus` feature is enabled.
    #[cfg(feature = "prometheus")]
    pub(crate) const fn new_with_metrics(
        path: Arc<ActorPath>,
        instance: ActorInstanceId,
        sender: HandleHelper<A>,
        stop_sender: StopSender,
        completion: CancellationToken,
        sinks: Arc<DashMap<String, Sink<A::SinkEvent>>>,
        metrics: Option<Arc<crate::metrics::ActorMetrics>>,
    ) -> Self {
        Self {
            path,
            instance,
            sender,
            stop_sender,
            completion,
            sinks,
            metrics,
        }
    }

    /// Returns the identity of the incarnation this handle points at.
    ///
    /// The identifier is stable across supervised restarts of the same
    /// runner and changes when the path is reused for a new actor.
    pub const fn instance_id(&self) -> ActorInstanceId {
        self.instance
    }

    /// Arms a one-shot pause after watcher notification for regression tests.
    #[doc(hidden)]
    pub fn arm_termination_failpoint_for_tests(
        &self,
    ) -> crate::runner::TerminationFailpoint {
        self.stop_sender.arm_termination_failpoint()
    }

    /// Delivers a fatal control signal to this incarnation.
    #[doc(hidden)]
    pub fn emit_fault_for_tests(&self) -> Result<(), Error> {
        self.stop_sender.send_fault(Box::new(()))
    }

    /// Enqueues an ask without waiting for its response.
    #[doc(hidden)]
    pub async fn enqueue_ask_for_tests(
        &self,
        message: A::Message,
    ) -> Result<oneshot::Receiver<Result<A::Response, Error>>, Error> {
        self.enqueue_ask(message).await
    }

    fn sender_path(&self) -> ActorPath {
        // Outside an actor execution context there is no sender identity:
        // use the empty root path (`/`) rather than pretending the receiver
        // sent the message to itself.
        current_sender_path().unwrap_or_else(|| ActorPath::from("/"))
    }

    /// Enqueues a framework-internal message without applying the target's
    /// public overflow policy.
    ///
    /// This keeps internal continuations lossless under `DropNewest` while
    /// still waiting for mailbox capacity instead of deadlocking the sender.
    pub(crate) async fn tell_internal(
        &self,
        message: A::Message,
    ) -> Result<(), Error> {
        let sender = self.sender_path();
        self.sender.tell_internal(sender, message).await
    }

    pub(crate) fn try_tell_from(
        &self,
        sender: ActorPath,
        message: A::Message,
    ) -> Result<(), Error> {
        self.sender.try_tell(sender, message)
    }

    /// Sends a timer message with cancellation and delivery guards.
    pub(crate) async fn tell_timer(
        &self,
        message: A::Message,
        delivery: crate::handler::TimerDelivery,
    ) -> Result<(), Error> {
        let sender = self.sender_path();
        self.sender.tell_timer(sender, message, delivery).await
    }

    /// Sends a message to the actor without waiting for a response (fire-and-forget).
    pub async fn tell(&self, message: A::Message) -> Result<(), Error> {
        let sender = self.sender_path();
        self.sender.tell(sender, message).await
    }

    /// Like [`tell`](Self::tell), but continues the `correlation_id`
    /// chain (see [`MessageMetadata`](crate::MessageMetadata)) instead
    /// of starting a new one.
    pub async fn tell_with(
        &self,
        message: A::Message,
        correlation_id: u64,
    ) -> Result<(), Error> {
        let sender = self.sender_path();
        self.sender.tell_with(sender, message, correlation_id).await
    }

    /// Sends `message` to the actor and waits for a response.
    ///
    /// Returns the actor's response on success, or an error if the actor has stopped
    /// or the message channel is full.
    ///
    /// If the handler never replies, this waits indefinitely; prefer
    /// [`ActorRef::ask_timeout`] when the handler may hang.
    pub async fn ask(&self, message: A::Message) -> Result<A::Response, Error> {
        let sender = self.sender_path();
        self.sender.ask(sender, message).await
    }

    /// Like [`ask`](Self::ask), but continues the `correlation_id`
    /// chain (see [`MessageMetadata`](crate::MessageMetadata)) instead
    /// of starting a new one.
    pub async fn ask_with(
        &self,
        message: A::Message,
        correlation_id: u64,
    ) -> Result<A::Response, Error> {
        let sender = self.sender_path();
        self.sender.ask_with(sender, message, correlation_id).await
    }

    /// Enqueues an `ask` and returns the response receiver without waiting.
    ///
    /// Broadcast callers use this to complete every enqueue before racing
    /// the responses; dropping a receiver never cancels the enqueued work.
    pub(crate) async fn enqueue_ask(
        &self,
        message: A::Message,
    ) -> Result<oneshot::Receiver<Result<A::Response, Error>>, Error> {
        let sender = self.sender_path();
        self.sender.enqueue_ask(sender, message, None).await
    }

    /// Sends `message` and waits up to `timeout` for a response, returning
    /// `Error::Timeout` if the deadline is exceeded.
    ///
    /// `timeout` must be within the allowed range; otherwise an
    /// [`Error::InvalidConfiguration`] is returned immediately.
    pub async fn ask_timeout(
        &self,
        message: A::Message,
        timeout: std::time::Duration,
    ) -> Result<A::Response, Error> {
        validate_timeout("ask_timeout", timeout)?;
        let sender = self.sender_path();
        tokio::time::timeout(timeout, self.sender.ask(sender, message))
            .await
            .map_err(|_| Error::Timeout { duration: timeout })?
    }

    /// Requests the actor to stop gracefully and waits for its cleanup.
    ///
    /// On the graceful path all concurrent callers share the incarnation's
    /// completion token: the actor runs `pre_stop`, drains the mailbox,
    /// stops children, drains sinks, runs `post_stop`, unregisters and
    /// notifies watchers exactly once, and only then does every waiter
    /// return `Ok(())`. If an external abort or stop timeout interrupts the
    /// runner, the cleanup guard still unregisters and fires completion, but
    /// the graceful hooks may be skipped; waiters still return `Ok(())`.
    /// The call also succeeds when the actor already stopped.
    pub async fn ask_stop(&self) -> Result<(), Error> {
        tracing::debug!("Stopping actor");
        if self.is_closed() {
            return Ok(());
        }
        self.stop_sender.request_stop();
        self.completion.cancelled().await;
        Ok(())
    }

    /// Sends a stop signal without waiting for the actor to confirm shutdown (fire-and-forget).
    pub async fn tell_stop(&self) {
        if !self.is_closed() {
            self.stop_sender.request_stop();
        }
    }

    /// Forcibly aborts the runner task (controlled crash).
    ///
    /// The cleanup guard still unregisters the actor, shuts down timers and
    /// spawned tasks, notifies watchers and cancels completion. Prefer
    /// [`ask_stop`](Self::ask_stop) for graceful shutdown; this is intended
    /// for crash-recovery tests and emergency teardown.
    pub async fn abort(&self) {
        self.stop_sender.abort();
        self.completion.cancelled().await;
    }

    /// Register a sink from external code.
    ///
    /// Creates a sink with the given name and concurrency limit, attaches the
    /// actor's path and metrics collection, and inserts it into the actor's
    /// sink map.  If a sink with the same name already exists it is replaced;
    /// the new sink is returned so callers can add subscribers. The previous
    /// sink, if any, is terminated immediately.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `max_concurrent` is invalid.
    pub fn register_sink(
        &self,
        name: impl Into<String>,
        max_concurrent: Option<usize>,
    ) -> Result<Sink<A::SinkEvent>, Error> {
        #[cfg(feature = "prometheus")]
        let sink = Sink::new_with_metrics(
            name,
            max_concurrent,
            self.path(),
            crate::runner::actor_type_name::<A>(),
            A::detailed_metrics(),
            self.metrics.clone(),
        )?;
        #[cfg(not(feature = "prometheus"))]
        let sink = Sink::new(name, max_concurrent)?;
        let old = self.sinks.insert(sink.name().to_string(), sink.clone());
        if let Some(old) = old {
            old.terminate();
        }
        Ok(sink)
    }

    /// Register a named sink with a custom event buffer capacity.
    ///
    /// This is the same as [`ActorRef::register_sink`], but allows the buffer
    /// capacity to be configured.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `max_concurrent` or
    /// `buffer_capacity` are invalid.
    pub fn register_sink_with_buffer(
        &self,
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        buffer_capacity: usize,
    ) -> Result<Sink<A::SinkEvent>, Error> {
        #[cfg(feature = "prometheus")]
        let sink = Sink::with_buffer_and_metrics(
            name,
            max_concurrent,
            buffer_capacity,
            self.path(),
            crate::runner::actor_type_name::<A>(),
            A::detailed_metrics(),
            self.metrics.clone(),
        )?;
        #[cfg(not(feature = "prometheus"))]
        let sink = Sink::with_buffer(name, max_concurrent, buffer_capacity)?;
        let old = self.sinks.insert(sink.name().to_string(), sink.clone());
        if let Some(old) = old {
            old.terminate();
        }
        Ok(sink)
    }

    /// Remove a sink from external code, terminate it, and return it if
    /// present.
    ///
    /// Pending events are discarded and its dispatcher/pumps are aborted so
    /// no user code runs for a removed sink.
    pub fn remove_sink(&self, name: &str) -> Option<Sink<A::SinkEvent>> {
        self.sinks.remove(name).map(|(_, sink)| {
            sink.terminate();
            sink
        })
    }

    /// Returns the hierarchical path of this actor.
    pub fn path(&self) -> ActorPath {
        (*self.path).clone()
    }

    /// Returns `true` after the runner's cleanup completes: registry entries
    /// removed, timers and spawned tasks stopped, watchers notified and the
    /// completion token fired. A graceful stop also drains children and
    /// sinks and runs `post_stop`; a forced abort uses the cleanup guard and
    /// may skip those hooks.
    pub fn is_closed(&self) -> bool {
        self.completion.is_cancelled()
    }

    /// Waits until the actor has fully terminated.
    pub async fn closed(&self) {
        self.completion.cancelled().await;
    }
}

impl<A> Clone for ActorRef<A>
where
    A: Actor + Handler<A>,
{
    fn clone(&self) -> Self {
        Self {
            path: self.path.clone(),
            instance: self.instance,
            sender: self.sender.clone(),
            stop_sender: self.stop_sender.clone(),
            completion: self.completion.clone(),
            sinks: self.sinks.clone(),
            #[cfg(feature = "prometheus")]
            metrics: self.metrics.clone(),
        }
    }
}

impl<A> std::fmt::Debug for ActorRef<A>
where
    A: Actor + Handler<A>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorRef")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod test {

    use super::*;
    use test_log::test;

    use crate::sink::Subscriber;
    use crate::system::ActorSystemConfig;

    use serde::{Deserialize, Serialize};
    use tokio::sync::Mutex;
    use tokio_util::sync::CancellationToken;
    use tracing::info_span;

    #[derive(Debug, Clone)]
    struct TestActor {
        counter: usize,
    }

    impl crate::NotPersistentActor for TestActor {}

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TestMessage(usize);

    impl Message for TestMessage {}

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TestResponse(usize);

    impl Response for TestResponse {}

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TestEvent(usize);

    impl Event for TestEvent {}

    #[async_trait]
    impl Actor for TestActor {
        type Message = TestMessage;
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type Response = TestResponse;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("TestActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for TestActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            msg: TestMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<TestResponse, Error> {
            if ctx.get_parent::<Self>().await.is_ok() {
                panic!("Is not a root actor");
            }

            let value = msg.0;
            self.counter += value;
            ctx.publish_all(TestEvent(self.counter));
            Ok(TestResponse(self.counter))
        }
    }

    #[derive(Clone)]
    pub struct TestSubscriber {
        events: Arc<Mutex<Vec<TestEvent>>>,
    }

    impl TestSubscriber {
        pub fn new() -> Self {
            Self {
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait]
    impl Subscriber<TestEvent> for TestSubscriber {
        async fn notify(&self, event: Arc<TestEvent>) -> Result<(), Error> {
            assert!(event.0 > 0);
            self.events.lock().await.push((*event).clone());
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_actor() {
        let (system, _) = SystemRef::new(
            ActorSystemConfig::default(),
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let actor = TestActor { counter: 0 };
        let actor_ref = system.create_root_actor("test", actor).await.unwrap();

        let subscriber = TestSubscriber::new();
        let sink = actor_ref
            .register_sink("test_sink", None)
            .expect("valid sink");
        sink.add("sub1", subscriber.clone())
            .expect("subscriber registration must succeed");

        actor_ref.tell(TestMessage(10)).await.unwrap();
        let response = actor_ref.ask(TestMessage(10)).await.unwrap();
        assert_eq!(response.0, 20);

        // Poll for both sink events instead of a fixed sleep.
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if subscriber.events.lock().await.len() == 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "sink did not deliver both events"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        {
            let events = subscriber.events.lock().await;
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].0, 10);
            assert_eq!(events[1].0, 20);
            drop(events);
        }
        actor_ref.ask_stop().await.unwrap();
    }

    #[test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
    async fn spawned_tasks_cleanup_closes_admission_until_quiescent() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let tasks = Arc::new(SpawnedTasks::new());
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let first = tasks.spawn_blocking(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
            .await
            .unwrap();

        let cleanup = {
            let tasks = Arc::clone(&tasks);
            tokio::spawn(async move { tasks.abort_and_wait().await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let closing = tasks
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .closing;
                if closing {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cleanup must close admission");

        let late_ran = Arc::new(AtomicUsize::new(0));
        let late_counter = Arc::clone(&late_ran);
        let late = tasks.spawn_blocking(move || {
            late_counter.fetch_add(1, Ordering::SeqCst);
        });
        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), cleanup)
            .await
            .expect("cleanup must finish after tracked work is released")
            .expect("cleanup task");
        // Wait for the late handle as well so its guard cannot be dropped
        // after cleanup returns.
        let _ = late.await;
        drop(first);
        {
            let state = tasks
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            assert!(state.aborts.is_empty());
            assert!(!state.closing, "admission must reopen after cleanup");
        }
        assert!(late_ran.load(Ordering::SeqCst) <= 1);

        // New tasks are accepted and tracked after cleanup completes.
        let ran = Arc::new(AtomicUsize::new(0));
        let ran_counter = Arc::clone(&ran);
        tasks
            .spawn_blocking(move || {
                ran_counter.fetch_add(1, Ordering::SeqCst);
            })
            .await
            .unwrap();
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }
}
