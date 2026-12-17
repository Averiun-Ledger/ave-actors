//! Work-sharing routers: distribute messages over a pool of workers.
//!
//! A [`Router`] fronts any set of same-type workers and forwards each
//! message according to its [`RoutingStrategy`]. Workers can be
//! attached from already-running actors ([`Router::new`]) or spawned
//! as the router's children from templates ([`Router::pooled`]).
//!
//! ## Progress and serialization
//!
//! A regular [`RouterMsg::Route`] runs the worker `ask` inside the router
//! handler, so while that worker is busy the router cannot process another
//! route. [`RouterMsg::RouteAsync`] returns a response receiver immediately
//! and performs the worker ask in a spawned task: independent routes make
//! progress concurrently. [`RouterMsg::RouteTell`] is fire-and-forget and
//! also returns immediately. `Route` remains for compatibility and is
//! documented as serialized; new code should prefer `RouteAsync`/`RouteTell`.
//!
//! Broadcast and tell fanouts attempt every live worker concurrently with a
//! bounded per-worker enqueue timeout, so one saturated worker cannot delay
//! delivery to the others. Responses are still raced only after every enqueue
//! attempt has completed.

use async_trait::async_trait;
use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;
use tracing::{info_span, warn};

use crate::into_actor::NotPersistentActor;
use crate::{
    Actor, ActorContext, ActorPath, ActorRef, ChildAction, Error, Handler,
    Message, Response,
};

/// Bounded per-worker wait used when a broadcast or tell fanout enqueues into
/// a worker mailbox. A saturated worker cannot block delivery to the rest.
pub const DEFAULT_ROUTER_ENQUEUE_TIMEOUT: Duration = Duration::from_secs(1);

/// Maximum number of explicit-removal tombstones kept for stale worker
/// notifications. AddWorker clears a path's tombstone immediately.
const MAX_DETACHED_TOMBSTONES: usize = 4096;

// ---------------------------------------------------------------------------
// Strategy
// ---------------------------------------------------------------------------

/// How a [`Router`] picks workers for each message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingStrategy {
    /// Cycle through workers in order.
    RoundRobin,
    /// Pick a uniformly random worker per message.
    Random,
    /// Send to every worker; an `ask` resolves with the first
    /// successful response (late responses are dropped).
    Broadcast,
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// Messages accepted by [`Router`].
#[derive(Debug)]
pub enum RouterMsg<W: Actor> {
    /// Forward the inner message according to the strategy, waiting for the
    /// selected worker inside the router handler (serialized).
    Route(W::Message),
    /// Forward the inner message and return a receiver immediately; the
    /// worker ask runs in a spawned task so other routes keep progressing.
    RouteAsync(W::Message),
    /// Fire-and-forget forward; returns as soon as the worker accepted the
    /// message.
    RouteTell(W::Message),
    /// Attach a running worker (ignored when the same incarnation is already
    /// present; a closed incarnation at the same path is replaced).
    AddWorker(ActorRef<W>),
    /// Detach the worker at `path` (no-op when absent).
    RemoveWorker(ActorPath),
    /// Report the current live worker count.
    WorkerCount,
    /// Switch strategy for subsequent messages.
    SetStrategy(RoutingStrategy),
    /// Internal notification used by pooled routers to replace a worker
    /// that stopped on its own.
    WorkerStopped(ActorPath),
}

impl<W: Actor> Clone for RouterMsg<W> {
    fn clone(&self) -> Self {
        match self {
            Self::Route(message) => Self::Route(message.clone()),
            Self::RouteAsync(message) => Self::RouteAsync(message.clone()),
            Self::RouteTell(message) => Self::RouteTell(message.clone()),
            Self::AddWorker(worker) => Self::AddWorker(worker.clone()),
            Self::RemoveWorker(path) => Self::RemoveWorker(path.clone()),
            Self::WorkerCount => Self::WorkerCount,
            Self::SetStrategy(strategy) => Self::SetStrategy(*strategy),
            Self::WorkerStopped(path) => Self::WorkerStopped(path.clone()),
        }
    }
}

impl<W: Actor> Message for RouterMsg<W> {}

/// Responses returned by [`Router`].
#[derive(Debug)]
pub enum RouterResponse<W: Actor> {
    /// The selected worker's response.
    Routed(W::Response),
    /// Response receiver for [`RouterMsg::RouteAsync`].
    RoutedAsync(tokio::sync::oneshot::Receiver<Result<W::Response, Error>>),
    /// Current live worker count.
    Count(usize),
    /// Membership or strategy changed.
    Updated,
}

impl<W: Actor> Response for RouterResponse<W> {}

// ---------------------------------------------------------------------------
// Router
// ---------------------------------------------------------------------------

/// Distributes messages over `W` workers.
///
/// See the module documentation for the routing contract.
pub struct Router<W: Actor + Handler<W> + NotPersistentActor> {
    workers: Vec<ActorRef<W>>,
    pending: Vec<W>,
    /// Factories for pooled workers that should be recreated when they stop
    /// on their own. Empty for `pooled`, whose workers are not replaced.
    pool_factories: Vec<std::sync::Arc<dyn Fn() -> W + Send + Sync>>,
    /// Paths removed explicitly, mapped to their tombstone generation. A
    /// notification queued before `RemoveWorker` must not resurrect the worker.
    detached: BTreeMap<ActorPath, u64>,
    /// Insertion order of tombstones with their generation; stale entries for
    /// consumed/cleared paths are skipped and periodically compacted.
    detached_order: VecDeque<(u64, ActorPath)>,
    next_detached_seq: u64,
    strategy: RoutingStrategy,
    next: usize,
    enqueue_timeout: Duration,
}

impl<W: Actor + Handler<W> + NotPersistentActor> std::fmt::Debug for Router<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Router")
            .field("workers", &self.workers.len())
            .field("pending", &self.pending.len())
            .field("pool_factories", &self.pool_factories.len())
            .field("detached", &self.detached.len())
            .field("strategy", &self.strategy)
            .finish()
    }
}

impl<W: Actor + Handler<W> + NotPersistentActor> Router<W> {
    /// Routes over already-running workers.
    ///
    /// Duplicate handles for the same `(path, instance)` are collapsed to
    /// the first occurrence so a router cannot deliver twice to one worker.
    pub fn new(workers: Vec<ActorRef<W>>, strategy: RoutingStrategy) -> Self {
        let mut seen = std::collections::HashSet::new();
        let workers = workers
            .into_iter()
            .filter(|worker| seen.insert((worker.path(), worker.instance_id())))
            .collect();
        Self {
            workers,
            pending: Vec::new(),
            pool_factories: Vec::new(),
            detached: BTreeMap::new(),
            detached_order: VecDeque::new(),
            next_detached_seq: 1,
            strategy,
            next: 0,
            enqueue_timeout: DEFAULT_ROUTER_ENQUEUE_TIMEOUT,
        }
    }

    /// Spawns one child per template in [`pre_start`](Actor::pre_start)
    /// (`pool-0`, `pool-1`, ...) and routes over them. Extra workers
    /// can join later via [`RouterMsg::AddWorker`].
    ///
    /// A template is consumed once: if a pooled worker stops on its own it
    /// is removed from the pool (the count shrinks). Use
    /// [`Router::pooled_with`] for automatic replacement.
    pub const fn pooled(templates: Vec<W>, strategy: RoutingStrategy) -> Self {
        Self {
            workers: Vec::new(),
            pending: templates,
            pool_factories: Vec::new(),
            detached: BTreeMap::new(),
            detached_order: VecDeque::new(),
            next_detached_seq: 1,
            strategy,
            next: 0,
            enqueue_timeout: DEFAULT_ROUTER_ENQUEUE_TIMEOUT,
        }
    }

    /// Like [`Router::pooled`], but keeps a factory per slot so a worker that
    /// stops on its own is recreated with the same path (`pool-N`).
    pub fn pooled_with(
        factories: Vec<std::sync::Arc<dyn Fn() -> W + Send + Sync>>,
        strategy: RoutingStrategy,
    ) -> Self {
        Self {
            workers: Vec::new(),
            pending: Vec::new(),
            pool_factories: factories,
            detached: BTreeMap::new(),
            detached_order: VecDeque::new(),
            next_detached_seq: 1,
            strategy,
            next: 0,
            enqueue_timeout: DEFAULT_ROUTER_ENQUEUE_TIMEOUT,
        }
    }

    /// Overrides the bounded per-worker enqueue wait used by broadcast and
    /// fire-and-forget fanouts.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] for out-of-range timeouts.
    pub fn with_enqueue_timeout(
        mut self,
        timeout: Duration,
    ) -> Result<Self, Error> {
        crate::actor::validate_timeout("Router enqueue timeout", timeout)?;
        self.enqueue_timeout = timeout;
        Ok(self)
    }

    /// Current live worker count.
    pub fn len(&self) -> usize {
        self.workers
            .iter()
            .filter(|worker| !worker.is_closed())
            .count()
    }

    /// Returns `true` when no live worker is attached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Removes closed workers and returns the number removed.
    fn prune_closed(&mut self) -> usize {
        let before = self.workers.len();
        self.workers.retain(|worker| !worker.is_closed());
        before - self.workers.len()
    }

    fn pick(&mut self) -> Option<ActorRef<W>> {
        self.prune_closed();
        if self.workers.is_empty() {
            return None;
        }
        let worker = match self.strategy {
            RoutingStrategy::RoundRobin => {
                let at = self.next % self.workers.len();
                self.next = self.next.wrapping_add(1);
                at
            }
            RoutingStrategy::Random => fastrand::usize(..self.workers.len()),
            RoutingStrategy::Broadcast => {
                // Broadcast fans out to all workers; no single pick.
                return None;
            }
        };
        Some(self.workers[worker].clone())
    }

    fn mark_detached(&mut self, path: ActorPath) {
        if self.detached.contains_key(&path) {
            return;
        }
        let seq = self.next_detached_seq;
        self.next_detached_seq = seq.wrapping_add(1);
        self.detached.insert(path.clone(), seq);
        self.detached_order.push_back((seq, path));
        while self.detached.len() > MAX_DETACHED_TOMBSTONES {
            let Some((old_seq, oldest)) = self.detached_order.pop_front()
            else {
                break;
            };
            if self
                .detached
                .get(&oldest)
                .is_some_and(|cur| *cur == old_seq)
            {
                self.detached.remove(&oldest);
            }
        }
        if self.detached_order.len() > MAX_DETACHED_TOMBSTONES.saturating_mul(2)
        {
            let detached = &self.detached;
            self.detached_order
                .retain(|(seq, path)| detached.get(path) == Some(seq));
        }
    }

    fn clear_detached(&mut self, path: &ActorPath) {
        self.detached.remove(path);
    }

    fn consume_detached(&mut self, path: &ActorPath) -> bool {
        self.detached.remove(path).is_some()
    }

    fn no_workers<T>() -> Result<T, Error> {
        Err(Error::Functional {
            description: "router has no workers".to_owned(),
        })
    }

    fn broadcast_workers(&mut self) -> Vec<ActorRef<W>> {
        // Preserve the current membership for this fanout so stopped workers
        // are reported as failed deliveries. Prune only after taking the
        // snapshot; dropping their handles first would erase that evidence.
        let workers = self.workers.clone();
        self.prune_closed();
        workers
    }
}

impl<W: Actor + Handler<W> + NotPersistentActor> NotPersistentActor
    for Router<W>
{
}

#[async_trait]
impl<W: Actor + Handler<W> + NotPersistentActor> Actor for Router<W> {
    type Message = RouterMsg<W>;
    type Response = RouterResponse<W>;
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("Router", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if !self.pending.is_empty() {
            let pending = std::mem::take(&mut self.pending);
            for (i, template) in pending.into_iter().enumerate() {
                let child =
                    ctx.create_child(&format!("pool-{i}"), template).await?;
                self.watch_worker(ctx, &child).await;
                self.workers.push(child);
            }
        } else {
            for (i, factory) in self.pool_factories.iter().enumerate() {
                let child =
                    ctx.create_child(&format!("pool-{i}"), factory()).await?;
                self.watch_worker(ctx, &child).await;
                self.workers.push(child);
            }
        }
        Ok(())
    }
}

impl<W: Actor + Handler<W> + NotPersistentActor> Router<W> {
    async fn watch_worker(
        &self,
        ctx: &ActorContext<Self>,
        worker: &ActorRef<W>,
    ) {
        if self.pool_factories.is_empty() {
            return;
        }
        if let Err(err) = ctx.watch(worker, RouterMsg::WorkerStopped).await {
            warn!(error = %err, "Failed to watch router worker");
        }
    }

    async fn respawn_worker(
        &mut self,
        ctx: &mut ActorContext<Self>,
        path: &ActorPath,
    ) -> Result<(), Error> {
        let Some(index) = path
            .key()
            .strip_prefix("pool-")
            .and_then(|raw| raw.parse::<usize>().ok())
        else {
            return Ok(());
        };
        let Some(factory) = self.pool_factories.get(index).cloned() else {
            return Ok(());
        };
        let name = format!("pool-{index}");
        let child = ctx.create_child(&name, factory()).await?;
        let watch = ctx.watch(&child, RouterMsg::WorkerStopped).await;
        if let Err(err) = watch {
            warn!(error = %err, "Failed to watch respawned router worker");
        }
        self.workers.push(child);
        Ok(())
    }
}

#[async_trait]
impl<W: Actor + Handler<W> + NotPersistentActor> Handler<Self> for Router<W> {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RouterMsg<W>,
        ctx: &mut ActorContext<Self>,
    ) -> Result<RouterResponse<W>, Error> {
        match msg {
            RouterMsg::Route(inner) => {
                if self.strategy == RoutingStrategy::Broadcast {
                    let workers = self.broadcast_workers();
                    return broadcast(workers, inner, self.enqueue_timeout)
                        .await
                        .map(RouterResponse::Routed);
                }
                let Some(worker) = self.pick() else {
                    return Self::no_workers();
                };
                let response = worker.ask(inner).await?;
                Ok(RouterResponse::Routed(response))
            }
            RouterMsg::RouteAsync(inner) => {
                if self.strategy == RoutingStrategy::Broadcast {
                    let workers = self.broadcast_workers();
                    if workers.is_empty() {
                        return Self::no_workers();
                    }
                    let (sender, receiver) = tokio::sync::oneshot::channel();
                    let enqueue_timeout = self.enqueue_timeout;
                    drop(ctx.spawn(async move {
                        let _ = sender.send(
                            broadcast(workers, inner, enqueue_timeout).await,
                        );
                    }));
                    return Ok(RouterResponse::RoutedAsync(receiver));
                }
                let Some(worker) = self.pick() else {
                    return Self::no_workers();
                };
                let (sender, receiver) = tokio::sync::oneshot::channel();
                drop(ctx.spawn(async move {
                    let _ = sender.send(worker.ask(inner).await);
                }));
                Ok(RouterResponse::RoutedAsync(receiver))
            }
            RouterMsg::RouteTell(inner) => {
                let workers = if self.strategy == RoutingStrategy::Broadcast {
                    self.broadcast_workers()
                } else {
                    self.pick().into_iter().collect()
                };
                if workers.is_empty() {
                    return Self::no_workers();
                }
                fanout_tell(workers, inner, self.enqueue_timeout).await;
                Ok(RouterResponse::Updated)
            }
            RouterMsg::AddWorker(worker) => {
                let path = worker.path();
                self.clear_detached(&path);
                if let Some(existing) = self
                    .workers
                    .iter_mut()
                    .find(|current| current.path() == path)
                {
                    if existing.instance_id() == worker.instance_id() {
                        return Ok(RouterResponse::Updated);
                    }
                    // Same path, new incarnation: replace the stale handle.
                    *existing = worker;
                } else {
                    self.workers.push(worker);
                }
                Ok(RouterResponse::Updated)
            }
            RouterMsg::RemoveWorker(path) => {
                let mut removed = Vec::new();
                self.workers.retain(|worker| {
                    if worker.path() == path {
                        removed.push(worker.clone());
                        false
                    } else {
                        true
                    }
                });
                let had_removed = !removed.is_empty();
                for worker in removed {
                    ctx.unwatch(&worker);
                }
                if had_removed {
                    self.mark_detached(path);
                }
                Ok(RouterResponse::Updated)
            }
            RouterMsg::WorkerCount => {
                self.prune_closed();
                Ok(RouterResponse::Count(self.workers.len()))
            }
            RouterMsg::SetStrategy(strategy) => {
                self.strategy = strategy;
                Ok(RouterResponse::Updated)
            }
            RouterMsg::WorkerStopped(path) => {
                // A worker removed explicitly (or an old notification for a
                // path that now has a live replacement) must not be
                // resurrected or evict the current incarnation.
                if self.consume_detached(&path) {
                    return Ok(RouterResponse::Updated);
                }
                if self
                    .workers
                    .iter()
                    .any(|worker| worker.path() == path && !worker.is_closed())
                {
                    return Ok(RouterResponse::Updated);
                }
                self.workers.retain(|w| w.path() != path);
                if let Err(err) = self.respawn_worker(ctx, &path).await {
                    warn!(
                        worker = %path,
                        error = %err,
                        "Failed to replace stopped router worker"
                    );
                }
                Ok(RouterResponse::Updated)
            }
        }
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        // Pool children restart in place: the pool size never shrinks
        // on transient worker faults.
        ChildAction::Restart
    }
}

/// Maximum number of response receivers polled concurrently by a
/// broadcast.
const ROUTER_RESPONSE_LIMIT: usize = 64;

type EnqueueOutcome<W> = (
    usize,
    ActorPath,
    Result<
        (
            ActorPath,
            tokio::sync::oneshot::Receiver<
                Result<<W as Actor>::Response, Error>,
            >,
        ),
        (ActorPath, String),
    >,
);

async fn enqueue_broadcast_asks<W>(
    workers: Vec<ActorRef<W>>,
    message: W::Message,
    enqueue_timeout: Duration,
) -> (
    Vec<(
        ActorPath,
        tokio::sync::oneshot::Receiver<Result<W::Response, Error>>,
    )>,
    Vec<(ActorPath, String)>,
)
where
    W: Actor + Handler<W> + NotPersistentActor,
{
    let mut tasks = tokio::task::JoinSet::new();
    for (index, worker) in workers.into_iter().enumerate() {
        let message = message.clone();
        tasks.spawn(async move {
            let path = worker.path();
            let outcome = match tokio::time::timeout(
                enqueue_timeout,
                worker.enqueue_ask(message),
            )
            .await
            {
                Ok(Ok(receiver)) => Ok((path.clone(), receiver)),
                Ok(Err(err)) => Err((path.clone(), err.to_string())),
                Err(_) => Err((
                    path.clone(),
                    Error::Timeout {
                        duration: enqueue_timeout,
                    }
                    .to_string(),
                )),
            };
            (index, path, outcome)
        });
    }
    let mut results: Vec<Option<EnqueueOutcome<W>>> = Vec::new();
    results.resize_with(tasks.len(), || None);
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok((index, path, outcome)) => {
                results[index] = Some((index, path, outcome));
            }
            Err(error) => {
                warn!(error = %error, "Router broadcast enqueue task failed");
            }
        }
    }
    let mut receivers = Vec::new();
    let mut failed = Vec::new();
    for result in results.into_iter().flatten() {
        let (_, _path, outcome) = result;
        match outcome {
            Ok(value) => receivers.push(value),
            Err(failure) => failed.push(failure),
        }
    }
    (receivers, failed)
}

/// Broadcasts to `workers`: attempts every enqueue concurrently with a
/// bounded per-worker timeout, then races the responses with at most `limit`
/// receiver tasks alive at once.
async fn broadcast_with_limit<W>(
    workers: Vec<ActorRef<W>>,
    message: W::Message,
    enqueue_timeout: Duration,
    limit: usize,
    #[cfg(test)] tracker: Option<ResponseTracker>,
) -> Result<W::Response, Error>
where
    W: Actor + Handler<W> + NotPersistentActor,
{
    if workers.is_empty() {
        return Router::<W>::no_workers();
    }
    // The constant and tests always pass a positive limit; keep the loop
    // making progress even if a future caller passes zero.
    let limit = limit.max(1);
    let (enqueued, mut failed) =
        enqueue_broadcast_asks(workers, message, enqueue_timeout).await;
    let mut delivered: Vec<ActorPath> =
        enqueued.iter().map(|(path, _)| path.clone()).collect();
    let receivers = enqueued;
    for (path, reason) in std::mem::take(&mut failed) {
        record_broadcast_failure(&mut failed, path, reason);
    }

    let mut pending = receivers.into_iter();
    let mut set = tokio::task::JoinSet::new();
    let mut task_paths = std::collections::HashMap::new();
    loop {
        while set.len() < limit {
            let Some((path, receiver)) = pending.next() else {
                break;
            };
            #[cfg(test)]
            let task_tracker = tracker.clone();
            #[cfg(test)]
            let task = set.spawn(async move {
                let _guard = task_tracker.map(ActiveResponseGuard::enter);
                receiver.await
            });
            #[cfg(not(test))]
            let task = set.spawn(receiver);
            task_paths.insert(task.id(), path);
        }
        let Some(outcome) = set.join_next_with_id().await else {
            break;
        };
        match outcome {
            Ok((id, Ok(Ok(response)))) => {
                task_paths.remove(&id);
                set.shutdown().await;
                return Ok(response);
            }
            Ok((id, Ok(Err(error)))) => {
                let path = task_paths
                    .remove(&id)
                    .unwrap_or_else(|| ActorPath::from("/"));
                record_broadcast_failure(&mut failed, path, error.to_string());
            }
            Ok((id, Err(recv_error))) => {
                let path = task_paths
                    .remove(&id)
                    .unwrap_or_else(|| ActorPath::from("/"));
                let error = Error::Send {
                    reason: recv_error.to_string(),
                };
                record_broadcast_failure(&mut failed, path, error.to_string());
            }
            Err(join_error) => {
                let path = task_paths
                    .remove(&join_error.id())
                    .unwrap_or_else(|| ActorPath::from("/"));
                record_broadcast_failure(
                    &mut failed,
                    path,
                    format!("broadcast worker task failed: {join_error}"),
                );
            }
        }
    }

    delivered.sort();
    failed.sort_by(|a, b| a.0.cmp(&b.0));
    Err(Error::PartialDelivery { delivered, failed })
}

/// Broadcasts to `workers`: attempts every enqueue concurrently with a
/// bounded per-worker timeout, then races the responses.
async fn broadcast<W: Actor + Handler<W> + NotPersistentActor>(
    workers: Vec<ActorRef<W>>,
    message: W::Message,
    enqueue_timeout: Duration,
) -> Result<W::Response, Error> {
    broadcast_with_limit(
        workers,
        message,
        enqueue_timeout,
        ROUTER_RESPONSE_LIMIT,
        #[cfg(test)]
        None,
    )
    .await
}

/// Fire-and-forget fanout with concurrent bounded enqueues.
async fn fanout_tell<W>(
    workers: Vec<ActorRef<W>>,
    message: W::Message,
    enqueue_timeout: Duration,
) where
    W: Actor + Handler<W> + NotPersistentActor,
{
    let mut tasks = tokio::task::JoinSet::new();
    for worker in workers {
        let message = message.clone();
        tasks.spawn(async move {
            let path = worker.path();
            match tokio::time::timeout(enqueue_timeout, worker.tell(message))
                .await
            {
                Ok(Ok(())) => None,
                Ok(Err(err)) => Some((path, err.to_string())),
                Err(_) => Some((
                    path,
                    Error::Timeout {
                        duration: enqueue_timeout,
                    }
                    .to_string(),
                )),
            }
        });
    }
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(None) => {}
            Ok(Some((path, reason))) => warn!(
                worker = %path,
                error = %reason,
                "Router tell could not be delivered"
            ),
            Err(error) => warn!(
                error = %error,
                "Router tell enqueue task failed"
            ),
        }
    }
}

/// Per-broadcast response counters, valid across runtime worker threads.
#[cfg(test)]
#[derive(Clone, Default)]
struct ResponseTracker {
    active: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    max_active: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(test)]
impl ResponseTracker {
    fn max_active(&self) -> usize {
        self.max_active.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn active(&self) -> usize {
        self.active.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Test-only guard that tracks how many receiver tasks are alive.
#[cfg(test)]
struct ActiveResponseGuard(ResponseTracker);

#[cfg(test)]
impl ActiveResponseGuard {
    fn enter(tracker: ResponseTracker) -> Self {
        let current = tracker
            .active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        tracker
            .max_active
            .fetch_max(current, std::sync::atomic::Ordering::SeqCst);
        Self(tracker)
    }
}

#[cfg(test)]
impl Drop for ActiveResponseGuard {
    fn drop(&mut self) {
        self.0
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn record_broadcast_failure(
    failed: &mut Vec<(ActorPath, String)>,
    path: ActorPath,
    reason: String,
) {
    warn!(
        worker = %path,
        error = %reason,
        "Router broadcast delivery failed"
    );
    failed.push((path, reason));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ProbeActor, TestProbe, TestSystem};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[derive(Clone)]
    struct GateWorker {
        started: Arc<AtomicUsize>,
        delivered: Arc<AtomicUsize>,
        release: tokio::sync::watch::Receiver<bool>,
    }

    impl NotPersistentActor for GateWorker {}

    #[async_trait::async_trait]
    impl Actor for GateWorker {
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
            tracing::info_span!("GateWorker", id = %id)
        }
    }

    #[async_trait::async_trait]
    impl Handler<Self> for GateWorker {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            self.started.fetch_add(1, Ordering::SeqCst);
            let mut release = self.release.clone();
            let _ = release.wait_for(|open| *open).await;
            self.delivered.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[derive(Clone)]
    struct RejectWorker;

    impl NotPersistentActor for RejectWorker {}

    #[async_trait::async_trait]
    impl Actor for RejectWorker {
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
            tracing::info_span!("RejectWorker", id = %id)
        }
    }

    #[async_trait::async_trait]
    impl Handler<Self> for RejectWorker {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Err(Error::Functional {
                description: "intentional broadcast rejection".to_owned(),
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_broadcast_window_bounds_live_response_tasks() {
        let harness = TestSystem::start();
        let started = Arc::new(AtomicUsize::new(0));
        let delivered = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let mut workers = Vec::new();
        for index in 0..64 {
            let worker = harness
                .system()
                .create_root_actor(
                    &format!("gate-{index}"),
                    GateWorker {
                        started: Arc::clone(&started),
                        delivered: Arc::clone(&delivered),
                        release: release_rx.clone(),
                    },
                )
                .await
                .unwrap();
            workers.push(worker);
        }

        for limit in [1usize, 4, 16, 64, 256] {
            let tracker = ResponseTracker::default();
            release_tx
                .send(false)
                .expect("release receivers stay alive");
            let before_started = started.load(Ordering::SeqCst);
            let before_delivered = delivered.load(Ordering::SeqCst);
            let broadcast = tokio::spawn({
                let workers = workers.clone();
                let tracker = tracker.clone();
                async move {
                    broadcast_with_limit(
                        workers,
                        (),
                        DEFAULT_ROUTER_ENQUEUE_TIMEOUT,
                        limit,
                        Some(tracker),
                    )
                    .await
                }
            });

            let expected = limit.min(workers.len());
            tokio::time::timeout(Duration::from_secs(5), async {
                while started.load(Ordering::SeqCst)
                    < before_started + workers.len()
                    || tracker.max_active() < expected
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("all enqueues and the full window must start");

            release_tx.send(true).expect("release receivers stay alive");
            let result =
                tokio::time::timeout(Duration::from_secs(5), broadcast)
                    .await
                    .expect("broadcast must finish")
                    .expect("broadcast task must not panic");
            assert!(result.is_ok(), "healthy broadcast must resolve");
            assert_eq!(
                tracker.max_active(),
                expected,
                "the window must fill to its bound and never exceed it"
            );
            assert_eq!(
                tracker.active(),
                0,
                "every response wait must finish before completion"
            );

            let target = before_delivered + workers.len();
            tokio::time::timeout(Duration::from_secs(5), async {
                while delivered.load(Ordering::SeqCst) < target {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("all workers must process the broadcast");
            assert_eq!(delivered.load(Ordering::SeqCst), target);
        }

        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_broadcast_window_drains_all_failures() {
        let harness = TestSystem::start();
        let mut workers = Vec::new();
        for index in 0..64 {
            let worker = harness
                .system()
                .create_root_actor(&format!("reject-{index}"), RejectWorker)
                .await
                .unwrap();
            workers.push(worker);
        }

        for limit in [1usize, 4, 16, 64] {
            let tracker = ResponseTracker::default();
            let error = broadcast_with_limit(
                workers.clone(),
                (),
                DEFAULT_ROUTER_ENQUEUE_TIMEOUT,
                limit,
                Some(tracker.clone()),
            )
            .await
            .expect_err("every worker rejects");
            match error {
                Error::PartialDelivery { delivered, failed } => {
                    assert_eq!(delivered.len(), workers.len());
                    assert_eq!(failed.len(), workers.len());
                    assert!(
                        failed
                            .windows(2)
                            .all(|pair| { pair[0].0 <= pair[1].0 })
                    );
                }
                other => panic!("expected PartialDelivery, got {other:?}"),
            }
            assert!(
                tracker.max_active() <= limit,
                "window bound {} exceeded",
                limit
            );
            assert!(tracker.max_active() >= 1);
            assert_eq!(tracker.active(), 0);
        }

        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_broadcast_succeeds_with_healthy_and_stopped_workers() {
        let harness = TestSystem::start();
        let healthy_probe = TestProbe::<()>::new();
        let healthy = healthy_probe
            .spawn(harness.system(), "healthy")
            .await
            .unwrap();
        let stopped_probe = TestProbe::<()>::new();
        let stopped = stopped_probe
            .spawn(harness.system(), "stopped")
            .await
            .unwrap();
        stopped.ask_stop().await.unwrap();

        let response = broadcast(
            vec![healthy, stopped],
            (),
            DEFAULT_ROUTER_ENQUEUE_TIMEOUT,
        )
        .await;
        assert!(response.is_ok(), "healthy response must win: {response:?}");
        healthy_probe
            .expect_msg(Duration::from_secs(1))
            .await
            .unwrap();

        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_broadcast_without_available_workers_is_partial_delivery() {
        let harness = TestSystem::start();
        let first_probe = TestProbe::<()>::new();
        let first = first_probe
            .spawn(harness.system(), "first-stopped")
            .await
            .unwrap();
        let second_probe = TestProbe::<()>::new();
        let second = second_probe
            .spawn(harness.system(), "second-stopped")
            .await
            .unwrap();
        let first_path = first.path();
        let second_path = second.path();
        first.ask_stop().await.unwrap();
        second.ask_stop().await.unwrap();

        let error =
            broadcast(vec![first, second], (), DEFAULT_ROUTER_ENQUEUE_TIMEOUT)
                .await
                .unwrap_err();
        match error {
            Error::PartialDelivery { delivered, failed } => {
                assert!(delivered.is_empty());
                assert_eq!(failed.len(), 2);
                assert!(failed.iter().any(|(path, _)| path == &first_path));
                assert!(failed.iter().any(|(path, _)| path == &second_path));
            }
            other => panic!("expected PartialDelivery, got {other:?}"),
        }

        harness.shutdown().await;
    }

    #[tokio::test]
    async fn test_broadcast_worker_error_is_partial_delivery() {
        let harness = TestSystem::start();
        let worker = harness
            .system()
            .create_root_actor("reject", RejectWorker)
            .await
            .unwrap();
        let path = worker.path();

        let error = broadcast(vec![worker], (), DEFAULT_ROUTER_ENQUEUE_TIMEOUT)
            .await
            .unwrap_err();
        match error {
            Error::PartialDelivery { delivered, failed } => {
                assert_eq!(delivered, vec![path.clone()]);
                assert_eq!(failed.len(), 1);
                assert_eq!(failed[0].0, path);
                assert!(
                    failed[0].1.contains("intentional broadcast rejection")
                );
            }
            other => panic!("expected PartialDelivery, got {other:?}"),
        }

        harness.shutdown().await;
    }

    #[test]
    fn detached_tombstones_are_bounded_and_consume_oldest() {
        let mut router = Router::<ProbeActor<()>>::new(
            Vec::new(),
            RoutingStrategy::RoundRobin,
        );
        let total = 100_000usize;
        for index in 0..total {
            router.mark_detached(ActorPath::from(
                format!("/user/worker-{index}").as_str(),
            ));
        }
        assert_eq!(router.detached.len(), MAX_DETACHED_TOMBSTONES);
        assert_eq!(router.detached_order.len(), MAX_DETACHED_TOMBSTONES);
        let newest =
            ActorPath::from(format!("/user/worker-{}", total - 1).as_str());
        let oldest = ActorPath::from("/user/worker-0");
        assert!(router.detached.contains_key(&newest));
        assert!(router.consume_detached(&newest));
        assert!(!router.detached.contains_key(&newest));
        assert!(!router.consume_detached(&oldest));

        // Re-inserting the same tombstone is idempotent (no growth).
        let before = router.detached.len();
        router.mark_detached(newest.clone());
        router.mark_detached(newest.clone());
        assert_eq!(router.detached.len(), before + 1);
    }

    #[test]
    fn detached_order_does_not_leak_on_consumed_or_cleared_tombstones() {
        let mut router = Router::<ProbeActor<()>>::new(
            Vec::new(),
            RoutingStrategy::RoundRobin,
        );
        for index in 0..50_000usize {
            let consumed =
                ActorPath::from(format!("/user/consumed-{index}").as_str());
            router.mark_detached(consumed.clone());
            assert!(router.consume_detached(&consumed));
            let cleared =
                ActorPath::from(format!("/user/cleared-{index}").as_str());
            router.mark_detached(cleared.clone());
            router.clear_detached(&cleared);
        }
        assert!(router.detached.is_empty());
        assert!(
            router.detached_order.len()
                <= MAX_DETACHED_TOMBSTONES.saturating_mul(2) + 2,
            "order bookkeeping must stay bounded: {}",
            router.detached_order.len()
        );

        // A stale order entry for a consumed path must not evict a newer
        // tombstone; eviction must skip it and remove the oldest live entry.
        let mut router = Router::<ProbeActor<()>>::new(
            Vec::new(),
            RoutingStrategy::RoundRobin,
        );
        let target = ActorPath::from("/user/live-target");
        let older_live = ActorPath::from("/user/older-live");
        router.mark_detached(target.clone());
        assert!(router.consume_detached(&target));
        router.mark_detached(older_live.clone());
        router.mark_detached(target.clone());
        for index in 0..(MAX_DETACHED_TOMBSTONES - 1) {
            router.mark_detached(ActorPath::from(
                format!("/user/filler-{index}").as_str(),
            ));
        }
        assert!(
            router.detached.contains_key(&target),
            "stale order entry must not remove the newer tombstone"
        );
        assert!(
            !router.detached.contains_key(&older_live),
            "eviction must remove the actual oldest live tombstone"
        );
    }
}
