//! Actor system: creates, manages, and shuts down actors.

use crate::{
    Actor, ActorPath, ActorRef, Error, Handler,
    instance::ActorInstanceId,
    runner::{ActorRunner, StopHandle},
    selection::ActorSelection,
};

use tokio::sync::{broadcast, oneshot};
use tokio_util::sync::CancellationToken;

use tracing::{Instrument, Span, debug, error, warn};

use dashmap::DashMap;

use std::{
    any::Any,
    collections::{HashMap, HashSet},
    sync::{
        Arc, OnceLock, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

/// Registry entry for one live actor incarnation.
struct ActorEntry {
    instance: ActorInstanceId,
    actor: Box<dyn Any + Send + Sync + 'static>,
}

/// Type-name side index, tied to the incarnation that registered it.
struct TypeEntry {
    instance: ActorInstanceId,
    name: &'static str,
}

/// Entry in the watch-index for a target actor incarnation.
///
/// Stores enough information to send a termination notification to the
/// watcher without keeping a strong reference to the watcher actor itself.
struct WatchEntry {
    /// Incarnation of the watched target.
    target_instance: ActorInstanceId,
    /// Path of the watching actor.
    watcher_path: ActorPath,
    /// Incarnation of the watching actor.
    watcher_instance: ActorInstanceId,
    /// Function that spawns a task to deliver the termination message.
    notify: Arc<dyn Fn(ActorPath) + Send + Sync>,
}

/// Name-registry entry bound to one actor incarnation.
#[derive(Clone)]
struct NameEntry {
    path: ActorPath,
    instance: ActorInstanceId,
}

/// Configuration for the actor system.
///
/// All sizes are validated when the system is created; invalid values cause
/// [`ActorSystem::create_with_config`] to fail with
/// [`Error::InvalidConfiguration`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActorSystemConfig {
    /// Buffer size of the broadcast channel used for system-level events.
    pub system_event_buffer_size: usize,
    /// Buffer size of the stop signal channel created for every actor.
    pub actor_stop_channel_size: usize,
    /// Maximum number of watchers that can observe a single target actor.
    pub max_watchers_per_actor: usize,
}

impl ActorSystemConfig {
    /// Default configuration values used by [`ActorSystem::create`].
    pub const fn default() -> Self {
        Self {
            system_event_buffer_size: 256,
            actor_stop_channel_size: 4,
            max_watchers_per_actor: 10_000,
        }
    }

    /// Validates that all configuration values are within allowed ranges.
    pub fn validate(&self) -> Result<(), Error> {
        const MAX_EVENT_BUFFER: usize = 10_000;
        const MAX_STOP_CHANNEL_SIZE: usize = 10_000;
        const MAX_WATCHERS: usize = 1_000_000;

        if self.system_event_buffer_size == 0
            || self.system_event_buffer_size > MAX_EVENT_BUFFER
        {
            return Err(Error::InvalidConfiguration {
                component: "ActorSystemConfig.system_event_buffer_size"
                    .to_owned(),
                reason: format!("must be between 1 and {}", MAX_EVENT_BUFFER),
            });
        }
        if self.actor_stop_channel_size == 0
            || self.actor_stop_channel_size > MAX_STOP_CHANNEL_SIZE
        {
            return Err(Error::InvalidConfiguration {
                component: "ActorSystemConfig.actor_stop_channel_size"
                    .to_owned(),
                reason: format!(
                    "must be between 1 and {}",
                    MAX_STOP_CHANNEL_SIZE
                ),
            });
        }
        if self.max_watchers_per_actor == 0
            || self.max_watchers_per_actor > MAX_WATCHERS
        {
            return Err(Error::InvalidConfiguration {
                component: "ActorSystemConfig.max_watchers_per_actor"
                    .to_owned(),
                reason: format!("must be between 1 and {}", MAX_WATCHERS),
            });
        }
        Ok(())
    }
}

/// The reason why the actor system stopped, returned by [`SystemRunner::run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShutdownReason {
    /// System stopped gracefully (e.g., SIGTERM); exit with code 0.
    Graceful,
    /// System stopped due to an unrecoverable actor failure; exit with a non-zero code.
    Crash,
}

impl ShutdownReason {
    /// Returns `0` for a graceful shutdown or `1` for a crash.
    pub const fn exit_code(&self) -> i32 {
        match self {
            Self::Graceful => 0,
            Self::Crash => 1,
        }
    }
}

/// Entry point for building an actor system instance.
pub struct ActorSystem {}

impl ActorSystem {
    /// Creates the actor system and returns a `(SystemRef, SystemRunner)` pair.
    ///
    /// Cancel `graceful_token` for a graceful shutdown (exit code 0) or `crash_token` for a crash
    /// shutdown (exit code 1); the reason is reflected in [`SystemRunner::run`]'s return value.
    ///
    /// Uses [`ActorSystemConfig::default`] for the system configuration.
    ///
    /// # Panics
    ///
    /// Requires an active Tokio runtime (spawns internal tasks); calling
    /// outside a runtime panics.
    pub fn create(
        graceful_token: CancellationToken,
        crash_token: CancellationToken,
    ) -> (SystemRef, SystemRunner) {
        let config = ActorSystemConfig::default();
        let (system, shutdown_complete, shutdown_reason) =
            SystemRef::new(config, graceful_token.clone(), crash_token.clone());
        let runner = SystemRunner::new(shutdown_complete, shutdown_reason);
        (system, runner)
    }

    /// Creates the actor system with an explicit configuration.
    ///
    /// Returns [`Error::InvalidConfiguration`] if `config` contains invalid
    /// values.
    pub fn create_with_config(
        graceful_token: CancellationToken,
        crash_token: CancellationToken,
        config: ActorSystemConfig,
    ) -> Result<(SystemRef, SystemRunner), Error> {
        config.validate()?;
        let (system, shutdown_complete, shutdown_reason) =
            SystemRef::new(config, graceful_token.clone(), crash_token.clone());
        let runner = SystemRunner::new(shutdown_complete, shutdown_reason);
        Ok((system, runner))
    }

    /// Creates the actor system and registers actor metrics in the supplied
    /// Prometheus registry.
    ///
    /// This is only available when the `prometheus` feature is enabled.
    #[cfg(feature = "prometheus")]
    pub fn create_with_registry(
        graceful_token: CancellationToken,
        crash_token: CancellationToken,
        registry: &mut prometheus_client::registry::Registry,
    ) -> (SystemRef, SystemRunner) {
        let config = ActorSystemConfig::default();
        let metrics = Arc::new(crate::metrics::ActorMetrics::new());
        metrics.register_into(registry);
        let (mut system, shutdown_complete, shutdown_reason) =
            SystemRef::new(config, graceful_token.clone(), crash_token.clone());
        system.actor_metrics = Some(metrics);
        let runner = SystemRunner::new(shutdown_complete, shutdown_reason);
        (system, runner)
    }
}

/// System-level events broadcast on the observable system event channel.
#[derive(Debug, Clone)]
pub enum SystemEvent {
    /// Signals that the actor system should stop.
    /// Carries the reason so the runner can report it to the caller.
    StopSystem(ShutdownReason),
}

/// Cloneable, thread-safe handle to the actor system.
///
/// Use this to create root actors, spawn event sinks, and shut down the system.
/// Cloning is cheap — all clones share the same underlying system state.
#[derive(Clone)]
pub struct SystemRef {
    /// Registry of all actors in the system, indexed by their paths.
    /// Uses type erasure (Any) to store heterogeneous actor types.
    actors: Arc<DashMap<ActorPath, ActorEntry>>,
    /// Direct-children index to avoid scanning the full actor registry on lookups.
    child_index: Arc<DashMap<ActorPath, HashSet<ActorPath>>>,
    /// Actor type name per live path (`std::any::type_name`). The
    /// registry itself is type-erased, so this side index is what
    /// makes the supervision tree printable for debugging.
    actor_types: Arc<DashMap<ActorPath, TypeEntry>>,

    /// Registry of helper objects that can be shared across actors.
    /// Helpers can be any type (database connections, configurations, etc.).
    helpers: Arc<DashMap<String, Box<dyn Any + Send + Sync + 'static>>>,

    /// Stop senders for root-level actors to enable coordinated shutdown.
    /// Kept as `RwLock<HashMap>` because shutdown needs `std::mem::take` of
    /// the whole map.
    root_senders:
        Arc<RwLock<HashMap<ActorPath, (ActorInstanceId, StopHandle)>>>,
    /// Type-erased stop senders for every live actor, keyed by path.
    /// Lets the system stop actors (e.g. orphaned descendants of a failed
    /// init) without knowing their message types.
    stop_senders: Arc<DashMap<ActorPath, (ActorInstanceId, StopHandle)>>,
    /// Broadcast bus for observable system-level events such as root actor errors.
    system_event_sender: broadcast::Sender<SystemEvent>,
    /// Inverse index: for each target actor path, the list of watchers that
    /// should receive a termination notification.
    watchers: Arc<DashMap<ActorPath, Vec<WatchEntry>>>,
    /// Global name registry: operator-chosen names (`"pagos"`) pointing at
    /// live actor incarnations. Names are unique; re-registering after a
    /// restart re-points the name. Stale entries are pruned lazily on
    /// resolve and eagerly when actors are removed.
    names: Arc<DashMap<String, NameEntry>>,

    /// System configuration validated at creation time.
    config: ActorSystemConfig,

    /// Cancelled by an external signal (SIGTERM, operator). Exit code 0.
    graceful_token: CancellationToken,
    /// Cancelled by an actor on unrecoverable failure. Exit code 1.
    crash_token: CancellationToken,
    /// Set as soon as shutdown begins; blocks creation of new actors.
    shutting_down: Arc<AtomicBool>,
    /// Optional Prometheus metrics collection shared by all actors in the
    /// system.  Only present when the `prometheus` feature is enabled.
    #[cfg(feature = "prometheus")]
    pub(crate) actor_metrics: Option<Arc<crate::metrics::ActorMetrics>>,
    /// System-wide message middleware. Actors snapshot this registry at
    /// spawn; interceptors registered afterwards do not apply to them.
    interceptors:
        Arc<std::sync::RwLock<Vec<Arc<dyn crate::middleware::Interceptor>>>>,
}

impl SystemRef {
    pub(crate) fn new(
        config: ActorSystemConfig,
        graceful_token: CancellationToken,
        crash_token: CancellationToken,
    ) -> (Self, oneshot::Receiver<()>, Arc<OnceLock<ShutdownReason>>) {
        let root_senders = Arc::new(RwLock::new(HashMap::<
            ActorPath,
            (ActorInstanceId, StopHandle),
        >::new()));
        let child_index = Arc::new(DashMap::new());
        let actor_types = Arc::new(DashMap::new());
        let watchers = Arc::new(DashMap::new());
        let (system_event_sender, _) =
            broadcast::channel::<SystemEvent>(config.system_event_buffer_size);
        let shutting_down = Arc::new(AtomicBool::new(false));
        let root_sender_clone = root_senders.clone();
        let system_event_sender_clone = system_event_sender.clone();
        let shutting_down_clone = shutting_down.clone();
        let graceful_clone = graceful_token.clone();
        let crash_clone = crash_token.clone();
        let reason_cell = Arc::new(OnceLock::new());
        let reason_cell_clone = reason_cell.clone();
        let (shutdown_complete_tx, shutdown_complete_rx) = oneshot::channel();

        tokio::spawn(async move {
            // Crash wins when both tokens are cancelled: choose the reason
            // once and share it with the event and the runner return value.
            let reason = tokio::select! {
                biased;
                _ = crash_clone.cancelled()   => ShutdownReason::Crash,
                _ = graceful_clone.cancelled() => ShutdownReason::Graceful,
            };
            let _ = reason_cell_clone.set(reason.clone());
            shutting_down_clone.store(true, Ordering::SeqCst);
            debug!(reason = ?reason, "Stopping actor system");
            let root_senders = {
                let mut root_senders = root_sender_clone
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                // Move the senders out while holding the lock, then release it
                // before awaiting on stop notifications.
                std::mem::take(&mut *root_senders)
            };

            // Send all stop signals first so all root actors begin shutdown
            // concurrently, then wait for their complete cleanup.
            let mut set = tokio::task::JoinSet::new();
            for (path, (_instance, handle)) in root_senders {
                set.spawn(async move {
                    if !handle.stop_and_wait().await {
                        warn!(
                            path = %path,
                            "Root actor did not stop within its deadline; \
                             runner aborted"
                        );
                    }
                });
            }
            while set.join_next().await.is_some() {}

            let _ =
                system_event_sender_clone.send(SystemEvent::StopSystem(reason));
            let _ = shutdown_complete_tx.send(());
        });

        (
            Self {
                actors: Arc::new(DashMap::new()),
                child_index,
                actor_types,
                helpers: Arc::new(DashMap::new()),
                graceful_token,
                crash_token,
                root_senders,
                stop_senders: Arc::new(DashMap::new()),
                system_event_sender,
                watchers,
                names: Arc::new(DashMap::new()),
                config,
                shutting_down,
                #[cfg(feature = "prometheus")]
                actor_metrics: None,
                interceptors: Arc::new(std::sync::RwLock::new(Vec::new())),
            },
            shutdown_complete_rx,
            reason_cell,
        )
    }

    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
            || self.graceful_token.is_cancelled()
            || self.crash_token.is_cancelled()
    }

    /// Returns the shared actor metrics collection, if Prometheus support is
    /// enabled and a registry was provided at system creation.
    #[cfg(feature = "prometheus")]
    pub(crate) fn actor_metrics(
        &self,
    ) -> Option<Arc<crate::metrics::ActorMetrics>> {
        self.actor_metrics.clone()
    }

    /// Sets the shared actor metrics collection.
    #[cfg(feature = "prometheus")]
    pub fn set_actor_metrics(
        &mut self,
        metrics: Option<Arc<crate::metrics::ActorMetrics>>,
    ) {
        self.actor_metrics = metrics;
    }

    /// Returns a broadcast receiver for system-level events such as root actor errors and shutdown.
    pub fn subscribe_system_events(&self) -> broadcast::Receiver<SystemEvent> {
        self.system_event_sender.subscribe()
    }

    fn index_actor(&self, path: &ActorPath) {
        let parent = path.parent();
        self.child_index
            .entry(parent)
            .or_default()
            .insert(path.clone());
    }

    fn deindex_actor(&self, path: &ActorPath) {
        let parent = path.parent();
        if let Some(mut children) = self.child_index.get_mut(&parent) {
            children.remove(path);
            if children.is_empty() {
                drop(children);
                self.child_index.remove(&parent);
            }
        }
    }

    /// Returns the `ActorRef` for the actor at `path`, or `Error::NotFound` if no actor is registered there.
    ///
    /// A path holding an actor of a different type also yields
    /// `Error::NotFound`: the registry is type-erased and cannot
    /// distinguish "absent" from "wrong type".
    pub async fn get_actor<A>(
        &self,
        path: &ActorPath,
    ) -> Result<ActorRef<A>, Error>
    where
        A: Actor + Handler<A>,
    {
        self.actors
            .get(path)
            .and_then(|entry| {
                entry.value().actor.downcast_ref::<ActorRef<A>>().cloned()
            })
            .ok_or_else(|| Error::NotFound { path: path.clone() })
    }

    /// Returns the incarnation currently occupying `path`, if any.
    pub(crate) fn instance_at(
        &self,
        path: &ActorPath,
    ) -> Option<ActorInstanceId> {
        self.actors.get(path).map(|entry| entry.value().instance)
    }

    /// Returns the typed reference only when `instance` still owns `path`.
    ///
    /// Used by timers and other late deliveries to avoid resolving a reused
    /// path to its successor.
    pub(crate) async fn get_actor_checked<A>(
        &self,
        path: &ActorPath,
        instance: ActorInstanceId,
    ) -> Result<ActorRef<A>, Error>
    where
        A: Actor + Handler<A>,
    {
        self.actors
            .get(path)
            .filter(|entry| entry.value().instance == instance)
            .and_then(|entry| {
                entry.value().actor.downcast_ref::<ActorRef<A>>().cloned()
            })
            .ok_or_else(|| Error::NotFound { path: path.clone() })
    }

    pub(crate) async fn create_actor_path<A>(
        &self,
        path: ActorPath,
        actor: A,
        parent_info: Option<crate::parent_ref::ParentInfo>,
        span: Span,
    ) -> Result<(ActorRef<A>, StopHandle), Error>
    where
        A: Actor + Handler<A>,
    {
        path.validate()?;

        if self.is_shutting_down() {
            debug!(path = %path, "Rejecting actor creation during shutdown");
            return Err(Error::SystemStopped);
        }

        // Create the actor runner and init it.
        let system = self.clone();
        let is_root = parent_info.is_none();
        let (mut runner, actor_ref, stop_sender) = ActorRunner::create(
            path.clone(),
            actor,
            parent_info,
            self.config.actor_stop_channel_size,
            #[cfg(feature = "prometheus")]
            self.actor_metrics(),
        )?;
        let instance = actor_ref.instance_id();
        let startup_timeout = runner.config().startup_timeout;
        let stop_timeout = runner.config().stop_timeout;
        let stop_handle = StopHandle::new(stop_sender, stop_timeout);

        // Atomically check+insert to avoid concurrent duplicate creations
        // for the same path.
        match self.actors.entry(path.clone()) {
            dashmap::Entry::Occupied(_) => {
                debug!(path = %path, "Actor already exists");
                return Err(Error::Exists { path });
            }
            dashmap::Entry::Vacant(e) => {
                e.insert(ActorEntry {
                    instance,
                    actor: Box::new(actor_ref.clone()),
                });
                self.actor_types.insert(
                    path.clone(),
                    TypeEntry {
                        instance,
                        name: std::any::type_name::<A>(),
                    },
                );
            }
        }
        self.index_actor(&path);
        self.stop_senders
            .insert(path.clone(), (instance, stop_handle.clone()));

        if is_root {
            let mut root_senders = self
                .root_senders
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.is_shutting_down() {
                drop(root_senders);
                self.remove_actor(&path, instance);
                debug!(path = %path, "Rejecting root actor creation after shutdown started");
                return Err(Error::SystemStopped);
            }
            root_senders.insert(path.clone(), (instance, stop_handle.clone()));
        }

        let (sender, receiver) = oneshot::channel::<Result<(), Error>>();

        let span_clone = span.clone();
        let init_stop = stop_handle.sender();
        let init_handle = tokio::spawn(
            async move {
                runner
                    .init(system, init_stop, Some(sender), span_clone)
                    .await;
            }
            .instrument(span),
        );
        stop_handle.set_abort(init_handle.abort_handle());

        let startup_result = match startup_timeout {
            Some(timeout) => tokio::time::timeout(timeout, receiver)
                .await
                .map_err(|_| timeout),
            None => Ok(receiver.await),
        };

        match startup_result {
            Ok(Ok(Ok(()))) => {
                debug!(path = %path, "Actor initialized successfully");
                Ok((actor_ref, stop_handle))
            }
            Ok(Ok(Err(err))) => {
                error!(path = %path, error = %err, "Actor runner failed to initialize");
                self.cleanup_failed_actor_init(&path, instance).await;
                Err(err)
            }
            Ok(Err(e)) => {
                error!(path = %path, error = %e, "Failed to receive initialization signal");
                self.cleanup_failed_actor_init(&path, instance).await;
                Err(Error::FunctionalCritical {
                    description: e.to_string(),
                })
            }
            Err(timeout) => {
                init_handle.abort();
                // Wait for the abort to drop the future (and run its cleanup
                // guard) before allowing the path to be reused. Bound the
                // wait: synchronous user code cannot be interrupted by
                // `abort` and must not hang the caller forever.
                if tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    init_handle,
                )
                .await
                .is_err()
                {
                    warn!(
                        path = %path,
                        "Actor startup abort did not finish within 1s; \
                         continuing cleanup"
                    );
                }
                self.cleanup_failed_actor_init(&path, instance).await;
                Err(Error::Timeout { duration: timeout })
            }
        }
    }

    /// Spawns a top-level actor under `/user/{name}` and returns an `ActorRef` to it.
    ///
    /// `actor_init` can be the actor itself for [`NotPersistentActor`](crate::NotPersistentActor)
    /// types, or any other value implementing [`IntoActor`](crate::IntoActor), such as
    /// `InitializedActor<A>` from `ave-actors-store`.
    ///
    /// Returns `Error::Exists` if a root actor with the same name already exists, or
    /// `Error::SystemStopped` if the system is shutting down.
    pub async fn create_root_actor<A, I>(
        &self,
        name: &str,
        actor_init: I,
    ) -> Result<ActorRef<A>, Error>
    where
        A: Actor + Handler<A>,
        I: crate::IntoActor<A>,
    {
        ActorPath::validate_segment(name)?;

        let actor = actor_init.into_actor();
        let path = ActorPath::from("/user") / name;
        let id = path.key().to_owned();

        let (actor_ref, _) = self
            .create_actor_path::<A>(path, actor, None, A::get_span(&id, None))
            .await?;
        Ok(actor_ref)
    }

    /// Removes the registry entry only when `instance` still owns `path`.
    ///
    /// Late cleanup from a terminated incarnation is a no-op once a new actor
    /// occupies the same path.
    pub(crate) fn remove_actor(
        &self,
        path: &ActorPath,
        instance: ActorInstanceId,
    ) {
        let removed = match self.actors.entry(path.clone()) {
            dashmap::Entry::Occupied(entry)
                if entry.get().instance == instance =>
            {
                entry.remove();
                true
            }
            _ => false,
        };
        if !removed {
            return;
        }
        self.deindex_actor(path);
        self.actor_types
            .remove_if(path, |_, value| value.instance == instance);
        self.stop_senders
            .remove_if(path, |_, value| value.0 == instance);
        self.names.retain(|_, value| {
            !(value.path == *path && value.instance == instance)
        });
        // Remove entries where this incarnation was the *watcher*: a stale
        // closure would otherwise be reused by a later incarnation at the
        // same path and notifications would go to a dead mailbox.
        self.watchers.retain(|_, entries| {
            entries.retain(|entry| {
                !(entry.watcher_path == *path
                    && entry.watcher_instance == instance)
            });
            !entries.is_empty()
        });
        let mut roots = self
            .root_senders
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if roots
            .get(path)
            .is_some_and(|(current, _)| *current == instance)
        {
            roots.remove(path);
        }
    }

    /// Validates a registry name: same charset as path segments plus a
    /// 256-character cap, so names stay backend- and log-safe.
    fn validate_registry_name(name: &str) -> Result<(), Error> {
        ActorPath::validate_segment(name).map_err(|_| {
            Error::InvalidConfiguration {
                component: "actor registry name".to_owned(),
                reason: format!(
                    "invalid registry name '{name}': allowed pattern is \
                     [A-Za-z0-9_-] up to 256 chars"
                ),
            }
        })
    }

    /// Registers `name` pointing at the actor's path.
    ///
    /// Names are process-global and unique: registering an already-taken
    /// name fails with [`Error::Exists`] instead of hijacking it. Registration
    /// is idempotent when the name already points at the same path and
    /// incarnation, which makes `register_name` in `pre_start` safe across
    /// supervised restarts. A stale entry for an older incarnation of the same
    /// path is replaced.
    pub fn register_name(
        &self,
        name: impl Into<String>,
        path: ActorPath,
    ) -> Result<(), Error> {
        let name = name.into();
        Self::validate_registry_name(&name)?;
        let instance = self
            .instance_at(&path)
            .ok_or_else(|| Error::NotFound { path: path.clone() })?;
        match self.names.entry(name) {
            dashmap::Entry::Occupied(mut entry) => {
                let same_path = entry.get().path == path;
                let same_incarnation =
                    same_path && entry.get().instance == instance;
                if same_incarnation {
                    Ok(())
                } else if same_path {
                    entry.insert(NameEntry { path, instance });
                    Ok(())
                } else {
                    Err(Error::Exists { path })
                }
            }
            dashmap::Entry::Vacant(entry) => {
                entry.insert(NameEntry { path, instance });
                Ok(())
            }
        }
    }

    /// Removes the registry entry `name`. No-op when absent.
    pub fn unregister_name(&self, name: &str) {
        self.names.remove(name);
    }

    /// Selects the actor registered under `name`.
    ///
    /// Resolution is lazy: every send re-resolves through the live
    /// registry, so restarts that re-register the name stay reachable.
    pub fn select_name(&self, name: impl Into<String>) -> ActorSelection {
        ActorSelection::by_name(self.clone(), name.into())
    }

    /// Selects all actors whose path matches `pattern` (`/user/pagos-*`).
    ///
    /// Each `/`-separated segment matches exactly or with `*` wildcards;
    /// the segment count must agree. Like [`SystemRef::select_name`],
    /// resolution happens on every send.
    pub fn select_pattern(&self, pattern: impl Into<String>) -> ActorSelection {
        ActorSelection::by_pattern(self.clone(), pattern.into())
    }

    /// Returns the paths of all live actors matching `pattern`.
    pub(crate) fn matching_paths(&self, pattern: &str) -> Vec<ActorPath> {
        self.actors
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|path| crate::selection::path_matches(pattern, path))
            .collect()
    }

    /// Resolves a registry name to its current path, pruning the entry
    /// when the actor (or that incarnation) is gone.
    pub(crate) fn resolve_name(&self, name: &str) -> Option<ActorPath> {
        let entry = self.names.get(name).map(|entry| entry.clone())?;
        let live = self
            .actors
            .get(&entry.path)
            .is_some_and(|actor| actor.instance == entry.instance);
        if live {
            Some(entry.path)
        } else {
            // Compare-and-remove: a concurrent re-registration with a newer
            // incarnation survives this stale cleanup.
            self.names.remove_if(name, |_, value| {
                value.path == entry.path && value.instance == entry.instance
            });
            None
        }
    }

    /// Registers a watcher for the actor incarnation at `target_path`.
    ///
    /// `notify` is called when the target terminates; it is responsible for
    /// delivering the notification without blocking the target's runner.
    ///
    /// Registration is idempotent per `(target incarnation, watcher
    /// incarnation)`. A stale entry left by an older incarnation of the
    /// watcher is replaced, never reused.
    pub(crate) async fn watch(
        &self,
        target: ActorPath,
        target_instance: ActorInstanceId,
        watcher_path: ActorPath,
        watcher_instance: ActorInstanceId,
        notify: Arc<dyn Fn(ActorPath) + Send + Sync>,
    ) -> Result<(), Error> {
        let mut entries = self.watchers.entry(target).or_default();
        if let Some(existing) = entries.iter_mut().find(|entry| {
            entry.watcher_path == watcher_path
                && entry.watcher_instance == watcher_instance
        }) {
            if existing.target_instance == target_instance {
                return Ok(());
            }
            existing.target_instance = target_instance;
            existing.notify = notify;
            return Ok(());
        }
        // Drop a stale entry from an older incarnation of the same watcher.
        entries.retain(|entry| {
            !(entry.watcher_path == watcher_path
                && entry.target_instance == target_instance)
        });
        if entries.len() >= self.config.max_watchers_per_actor {
            return Err(Error::InvalidConfiguration {
                component: "ActorSystemConfig.max_watchers_per_actor"
                    .to_owned(),
                reason: format!(
                    "target actor already has the maximum allowed {} watchers",
                    self.config.max_watchers_per_actor
                ),
            });
        }
        entries.push(WatchEntry {
            target_instance,
            watcher_path,
            watcher_instance,
            notify,
        });
        drop(entries);
        Ok(())
    }

    /// Removes the watch entry `(target incarnation -> watcher incarnation)`.
    ///
    /// Returns `true` when an entry was present and removed. If no such
    /// entry exists, this is a no-op returning `false`.
    pub(crate) fn unwatch(
        &self,
        target: ActorPath,
        target_instance: ActorInstanceId,
        watcher_path: ActorPath,
        watcher_instance: ActorInstanceId,
    ) -> bool {
        let mut removed = false;
        if let Some(mut entries) = self.watchers.get_mut(&target) {
            let before = entries.len();
            entries.retain(|entry| {
                !(entry.target_instance == target_instance
                    && entry.watcher_path == watcher_path
                    && entry.watcher_instance == watcher_instance)
            });
            removed = entries.len() != before;
            let empty = entries.is_empty();
            drop(entries);
            if empty {
                self.watchers
                    .remove_if(&target, |_, value| value.is_empty());
            }
        }
        removed
    }

    /// Notifies every watcher of this target incarnation that it terminated.
    ///
    /// Entries belonging to other incarnations of the same path are left
    /// untouched, so a late notification cannot consume watchers registered
    /// for a successor.
    pub(crate) fn notify_watchers(
        &self,
        target: &ActorPath,
        instance: ActorInstanceId,
    ) {
        let mut notifications = Vec::new();
        if let Some(mut entries) = self.watchers.get_mut(target) {
            entries.retain(|entry| {
                if entry.target_instance == instance {
                    notifications.push(Arc::clone(&entry.notify));
                    false
                } else {
                    true
                }
            });
            let empty = entries.is_empty();
            drop(entries);
            if empty {
                self.watchers.remove_if(target, |_, value| value.is_empty());
            }
        }
        for notify in notifications {
            notify(target.clone());
        }
    }

    async fn cleanup_failed_actor_init(
        &self,
        path: &ActorPath,
        instance: ActorInstanceId,
    ) {
        // Collect descendants first: children created before the failure
        // (e.g. an aborted `pre_start`) are live but parented to a dead
        // path, so stop them explicitly instead of leaking their tasks.
        let mut stack = self.children(path);
        let mut descendants = Vec::new();
        while let Some(child) = stack.pop() {
            stack.extend(self.children(&child));
            if let Some(id) = self.instance_at(&child) {
                descendants.push((child, id));
            }
        }
        self.remove_actor(path, instance);

        // Signal every descendant first, then wait for all of them in
        // parallel: waiting one by one would add up their stop timeouts.
        let mut pending = Vec::with_capacity(descendants.len());
        for (child, id) in descendants {
            let handle = self.stop_senders.get(&child).and_then(|entry| {
                (entry.value().0 == id).then(|| entry.value().1.clone())
            });
            if let Some(handle) = handle {
                let _ = handle.sender().request_stop();
                pending.push((child, id, handle));
            } else {
                self.remove_actor(&child, id);
            }
        }

        let mut set = tokio::task::JoinSet::new();
        for (child, id, handle) in pending {
            set.spawn(async move {
                let _ = handle.stop_and_wait().await;
                (child, id)
            });
        }
        while let Some(outcome) = set.join_next().await {
            if let Ok((child, id)) = outcome {
                self.remove_actor(&child, id);
            }
        }
    }

    /// Initiates graceful shutdown, stopping all root actors and causing [`SystemRunner::run`] to return [`ShutdownReason::Graceful`].
    pub fn stop_system(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.graceful_token.cancel();
    }

    /// Initiates a crash shutdown, causing [`SystemRunner::run`] to return [`ShutdownReason::Crash`] with exit code 1.
    pub fn crash_system(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.crash_token.cancel();
    }

    /// Requests a graceful stop for every live descendant of `path` when it
    /// still belongs to `instance`.
    ///
    /// This is the RAII fallback for an aborted runner: the normal shutdown
    /// pipeline did not run, so responsive children would otherwise stay
    /// registered under a removed parent. The request is non-blocking; a
    /// child that is stuck in synchronous user code may still need its own
    /// timeout/abort path.
    pub(crate) fn request_descendant_stop(
        &self,
        path: &ActorPath,
        instance: ActorInstanceId,
    ) -> Vec<StopHandle> {
        let mut handles = Vec::new();
        if self.instance_at(path) != Some(instance) {
            return handles;
        }
        let mut stack = self.children(path);
        while let Some(child) = stack.pop() {
            stack.extend(self.children(&child));
            let Some(child_instance) = self.instance_at(&child) else {
                continue;
            };
            if let Some(entry) = self.stop_senders.get(&child)
                && entry.value().0 == child_instance
            {
                let handle = entry.value().1.clone();
                let _ = handle.sender().request_stop();
                handles.push(handle);
            }
        }
        handles
    }

    /// Returns the paths of all currently registered direct children of the actor at `path`.
    pub fn children(&self, path: &ActorPath) -> Vec<ActorPath> {
        self.child_index
            .get(path)
            .map(|children| children.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default()
    }

    /// Snapshots the live supervision forest for debugging: every actor
    /// whose parent is not itself live becomes a root, so orphans show
    /// up instead of silently vanishing from the view. Children are
    /// sorted by path for stable output. Reads are lock-free but the
    /// tree is a point-in-time view: actors may spawn or stop while it
    /// is being built.
    pub fn actor_tree(&self) -> Vec<crate::tree::ActorTreeNode> {
        let mut roots: Vec<ActorPath> = self
            .actors
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|path| !self.actors.contains_key(&path.parent()))
            .collect();
        roots.sort();
        roots.iter().map(|path| self.subtree(path)).collect()
    }

    /// Concrete type name recorded when the actor at `path` spawned,
    /// or `None` when it already stopped.
    pub fn actor_type_of(&self, path: &ActorPath) -> Option<&'static str> {
        self.actor_types.get(path).map(|entry| entry.value().name)
    }

    fn subtree(&self, path: &ActorPath) -> crate::tree::ActorTreeNode {
        let mut grown = self.children(path);
        grown.sort();
        crate::tree::ActorTreeNode {
            path: path.to_string(),
            actor_type: self
                .actor_type_of(path)
                .unwrap_or("unknown")
                .to_owned(),
            children: grown.iter().map(|child| self.subtree(child)).collect(),
        }
    }

    /// Registers system-wide message middleware.
    ///
    /// Each actor snapshots the registry at spawn, so register
    /// interceptors before spawning the actors they must observe.
    /// With no interceptors registered, the per-message cost is a
    /// single empty check.
    pub fn add_interceptor(
        &self,
        interceptor: impl crate::middleware::Interceptor,
    ) {
        self.interceptors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::new(interceptor));
    }

    pub(crate) fn interceptors_snapshot(
        &self,
    ) -> Vec<Arc<dyn crate::middleware::Interceptor>> {
        self.interceptors
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Stores a shared resource (e.g. a database pool or config object) under
    /// `name` for retrieval by any actor.
    pub fn add_helper<H>(&self, name: &str, helper: H)
    where
        H: Any + Send + Sync + Clone + 'static,
    {
        self.helpers.insert(name.to_owned(), Box::new(helper));
    }

    /// Returns the helper stored under `name`, or `None` if not found or if the type does not match.
    pub fn get_helper<H>(&self, name: &str) -> Option<H>
    where
        H: Any + Send + Sync + Clone + 'static,
    {
        self.helpers
            .get(name)
            .and_then(|any| any.value().downcast_ref::<H>().cloned())
    }

    /// Removes the helper stored under `name` and returns it, or `None` if not
    /// found or if the type does not match.
    pub fn remove_helper<H>(&self, name: &str) -> Option<H>
    where
        H: Any + Send + Sync + 'static,
    {
        self.helpers.remove(name).and_then(|(_key, any)| {
            any.downcast::<H>().ok().map(|boxed| *boxed)
        })
    }
}

/// Drives the actor system event loop; block on [`SystemRunner::run`] to keep the system alive until shutdown.
pub struct SystemRunner {
    /// Fires once the shutdown task has stopped all root actors and released
    /// all system resources.
    shutdown_complete: Option<oneshot::Receiver<()>>,
    /// Reason chosen once by the shutdown task.
    shutdown_reason: Arc<OnceLock<ShutdownReason>>,
}

impl SystemRunner {
    pub(crate) const fn new(
        shutdown_complete: oneshot::Receiver<()>,
        shutdown_reason: Arc<OnceLock<ShutdownReason>>,
    ) -> Self {
        Self {
            shutdown_complete: Some(shutdown_complete),
            shutdown_reason,
        }
    }

    /// Runs the system event loop until shutdown, returning the [`ShutdownReason`] for use as a process exit code.
    pub async fn run(&mut self) -> ShutdownReason {
        debug!("Running actor system");
        if let Some(rx) = self.shutdown_complete.take() {
            let _ = rx.await;
        }
        self.shutdown_reason
            .get()
            .cloned()
            .unwrap_or(ShutdownReason::Graceful)
    }
}
#[cfg(test)]
mod tests {

    use super::*;
    use test_log::test;

    #[test(tokio::test)]
    async fn test_helpers() {
        let (system, _) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let helper = TestHelper { value: 42 };
        system.add_helper("test", helper);
        let helper: Option<TestHelper> = system.get_helper("test");
        assert_eq!(helper, Some(TestHelper { value: 42 }));
    }

    #[test(tokio::test)]
    async fn test_system_runner_graceful() {
        let graceful = CancellationToken::new();
        let crash = CancellationToken::new();
        let (_, mut runner) =
            ActorSystem::create(graceful.clone(), crash.clone());
        graceful.cancel();
        let reason = runner.run().await;
        assert_eq!(reason, ShutdownReason::Graceful);
    }

    #[test(tokio::test)]
    async fn test_system_runner_stop_system() {
        let graceful = CancellationToken::new();
        let crash = CancellationToken::new();
        let (system, mut runner) =
            ActorSystem::create(graceful.clone(), crash.clone());
        let system_clone = system.clone();
        tokio::spawn(async move {
            system_clone.stop_system();
        });
        let reason = runner.run().await;
        assert_eq!(reason, ShutdownReason::Graceful);
    }

    #[test(tokio::test)]
    async fn test_system_runner_crash() {
        let graceful = CancellationToken::new();
        let crash = CancellationToken::new();
        let (system, mut runner) =
            ActorSystem::create(graceful.clone(), crash.clone());
        let system_clone = system.clone();
        tokio::spawn(async move {
            system_clone.crash_system();
        });
        let reason = runner.run().await;
        assert_eq!(reason, ShutdownReason::Crash);
    }

    #[test(tokio::test)]
    async fn test_shutdown_reason_shared_when_both_tokens_cancelled() {
        let graceful = CancellationToken::new();
        let crash = CancellationToken::new();
        let (system, mut runner) =
            ActorSystem::create(graceful.clone(), crash.clone());
        let mut events = system.subscribe_system_events();

        graceful.cancel();
        crash.cancel();

        let reason = runner.run().await;
        assert_eq!(
            reason,
            ShutdownReason::Crash,
            "simultaneous cancellation must use the documented crash priority"
        );
        match events.recv().await {
            Ok(SystemEvent::StopSystem(event_reason)) => {
                assert_eq!(event_reason, reason);
            }
            other => panic!("expected StopSystem event, got {other:?}"),
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct TestHelper {
        pub value: i32,
    }

    #[test]
    fn test_default_config_is_valid() {
        assert!(ActorSystemConfig::default().validate().is_ok());
    }

    #[test]
    fn test_zero_system_event_buffer_size_rejected() {
        let config = ActorSystemConfig {
            system_event_buffer_size: 0,
            ..ActorSystemConfig::default()
        };
        let err = config.validate().expect_err("zero buffer should fail");
        assert!(matches!(err, Error::InvalidConfiguration { component, .. }
            if component == "ActorSystemConfig.system_event_buffer_size"));
    }

    #[test]
    fn test_excessive_system_event_buffer_size_rejected() {
        let config = ActorSystemConfig {
            system_event_buffer_size: 10_001,
            ..ActorSystemConfig::default()
        };
        let err = config.validate().expect_err("excessive buffer should fail");
        assert!(matches!(err, Error::InvalidConfiguration { component, .. }
            if component == "ActorSystemConfig.system_event_buffer_size"));
    }

    #[test]
    fn test_zero_actor_stop_channel_size_rejected() {
        let config = ActorSystemConfig {
            actor_stop_channel_size: 0,
            ..ActorSystemConfig::default()
        };
        let err = config
            .validate()
            .expect_err("zero stop channel should fail");
        assert!(matches!(err, Error::InvalidConfiguration { component, .. }
            if component == "ActorSystemConfig.actor_stop_channel_size"));
    }

    #[test]
    fn test_zero_max_watchers_rejected() {
        let config = ActorSystemConfig {
            max_watchers_per_actor: 0,
            ..ActorSystemConfig::default()
        };
        let err = config.validate().expect_err("zero watchers should fail");
        assert!(matches!(err, Error::InvalidConfiguration { component, .. }
            if component == "ActorSystemConfig.max_watchers_per_actor"));
    }

    #[test(tokio::test)]
    async fn test_create_with_config_valid() {
        let config = ActorSystemConfig {
            system_event_buffer_size: 512,
            actor_stop_channel_size: 8,
            max_watchers_per_actor: 100,
        };
        let result = ActorSystem::create_with_config(
            CancellationToken::new(),
            CancellationToken::new(),
            config,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_create_with_config_invalid() {
        let config = ActorSystemConfig {
            system_event_buffer_size: 0,
            ..ActorSystemConfig::default()
        };
        let result = ActorSystem::create_with_config(
            CancellationToken::new(),
            CancellationToken::new(),
            config,
        );
        assert!(matches!(result, Err(Error::InvalidConfiguration { .. })));
    }
}
