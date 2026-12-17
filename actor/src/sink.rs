//! Named sinks with filtered subscribers and optional retry.
//!
//! A [`Sink`] is a lightweight router.  Code holding an [`ActorRef`] or
//! [`ActorContext`](crate::ActorContext) registers named sinks; the actor
//! then explicitly sends events to a sink by name and the sink distributes
//! the event to every subscriber whose filter accepts it.

use crate::{ActorPath, Error, Event};

#[cfg(feature = "prometheus")]
use crate::metrics::{
    SinkDetailLabels, SinkDropDetailLabels, SinkDropLabels, SinkLabels,
};
#[cfg(feature = "prometheus")]
use prometheus_client::metrics::counter::Counter;

use async_trait::async_trait;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::Semaphore;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use tracing::{error, warn};

/// Default number of subscribers notified concurrently by a [`Sink`].
const DEFAULT_SINK_CONCURRENCY: usize = 10;

/// Window used to aggregate repeated sink diagnostics. The first event of a
/// category/subscriber pair logs immediately; repeated events are counted and
/// summarized by the first event after this window and once at shutdown.
const SINK_LOG_WINDOW: Duration = Duration::from_secs(1);

/// Maximum number of subscribers notified concurrently by a [`Sink`].
const MAX_SINK_CONCURRENCY: usize = 1_000_000;

/// Default event buffer capacity for a [`Sink`].
const DEFAULT_SINK_BUFFER_CAPACITY: usize = 1024;

/// Maximum event buffer capacity allowed for a [`Sink`].
const MAX_SINK_BUFFER_CAPACITY: usize = 1_000_000;

/// Maximum number of retries allowed in a [`RetryPolicy::AtMost`].
const MAX_RETRY_ATTEMPTS: u32 = 100;

/// Maximum backoff duration allowed in a [`RetryPolicy::AtMost`].
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(3600);

const SINK_OPEN: u8 = 0;
const SINK_CLOSING: u8 = 1;
const SINK_CLOSED: u8 = 2;

/// Retry policy applied when a subscriber returns an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RetryPolicy {
    /// If the subscriber fails it is ignored immediately.
    #[default]
    None,
    /// Retry up to `max` **additional** times waiting `backoff` between
    /// attempts.  The total number of delivery attempts is `max + 1`
    /// (one initial attempt plus `max` retries).
    AtMost {
        /// Maximum number of retry attempts *after* the first try.
        max: u32,
        /// Fixed backoff duration between retries.
        backoff: Duration,
    },
}

impl RetryPolicy {
    /// Validates the policy parameters.
    ///
    /// - `AtMost { max, backoff }` requires `max <= 100`,
    ///   `backoff > 0` and `backoff <= 1 hour`.
    pub fn validate(&self) -> Result<(), Error> {
        match self {
            Self::None => Ok(()),
            Self::AtMost { max, backoff } => {
                if *max > MAX_RETRY_ATTEMPTS {
                    return Err(Error::InvalidConfiguration {
                        component: "RetryPolicy::AtMost".to_owned(),
                        reason: format!(
                            "max retries cannot exceed {}",
                            MAX_RETRY_ATTEMPTS
                        ),
                    });
                }
                if backoff.is_zero() {
                    return Err(Error::InvalidConfiguration {
                        component: "RetryPolicy::AtMost".to_owned(),
                        reason: "backoff must be greater than zero".to_owned(),
                    });
                }
                if *backoff > MAX_RETRY_BACKOFF {
                    return Err(Error::InvalidConfiguration {
                        component: "RetryPolicy::AtMost".to_owned(),
                        reason: format!(
                            "backoff cannot exceed {:?}",
                            MAX_RETRY_BACKOFF
                        ),
                    });
                }
                Ok(())
            }
        }
    }
}

/// A subscriber that receives events from a [`Sink`].
#[async_trait]
pub trait Subscriber<E: Event>: Send + Sync + 'static {
    /// Called for each event that passes the subscriber's filter.
    ///
    /// If this returns an error the sink applies the configured
    /// [`RetryPolicy`].
    async fn notify(&self, event: Arc<E>) -> Result<(), Error>;
}

/// Entry inside a [`Sink`] describing a single subscriber, its filter
/// and retry policy.
pub struct SinkEntry<E: Event> {
    /// Identifier for the subscriber.
    pub id: String,
    subscriber: Arc<dyn Subscriber<E>>,
    filter: Arc<dyn Fn(&E) -> bool + Send + Sync>,
    retry: RetryPolicy,
}

impl<E: Event> std::fmt::Debug for SinkEntry<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkEntry")
            .field("id", &self.id)
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}

impl<E: Event> Clone for SinkEntry<E> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            subscriber: self.subscriber.clone(),
            filter: self.filter.clone(),
            retry: self.retry,
        }
    }
}

impl<E: Event> SinkEntry<E> {
    /// Create a new entry for `subscriber` identified by `id`.
    pub fn new(id: impl Into<String>, subscriber: impl Subscriber<E>) -> Self {
        Self {
            id: id.into(),
            subscriber: Arc::new(subscriber),
            filter: Arc::new(|_| true),
            retry: RetryPolicy::None,
        }
    }

    /// Set a filter so the subscriber only receives events for which
    /// `f` returns `true`.
    ///
    /// The filter runs synchronously on the sink dispatcher task. Keep it
    /// fast and non-blocking: a slow or blocking filter delays fanout for
    /// every subscriber, and aborting a task cannot interrupt synchronous
    /// code. Use a subscriber (which runs on its own pump) for slow work.
    pub fn filter(
        mut self,
        f: impl Fn(&E) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.filter = Arc::new(f);
        self
    }

    /// Set the retry policy for this subscriber.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `policy` contains invalid
    /// parameters (see [`RetryPolicy::validate`]).
    pub fn retry(mut self, policy: RetryPolicy) -> Result<Self, Error> {
        policy.validate()?;
        self.retry = policy;
        Ok(self)
    }

    /// Returns the retry policy currently attached to this entry.
    pub const fn retry_policy(&self) -> RetryPolicy {
        self.retry
    }
}

/// Prometheus counters cloned into each pump.
#[cfg(feature = "prometheus")]
#[derive(Clone, Default)]
struct SinkCounters {
    dropped_full: Option<Counter>,
    dropped_closed: Option<Counter>,
    delivery_failure: Option<Counter>,
    dropped_full_detail: Option<Counter>,
    dropped_closed_detail: Option<Counter>,
    delivery_failure_detail: Option<Counter>,
}

#[cfg(feature = "prometheus")]
impl SinkCounters {
    fn inc_dropped_full(&self) {
        if let Some(c) = &self.dropped_full {
            c.inc();
        }
        if let Some(c) = &self.dropped_full_detail {
            c.inc();
        }
    }

    fn inc_dropped_closed(&self) {
        if let Some(c) = &self.dropped_closed {
            c.inc();
        }
        if let Some(c) = &self.dropped_closed_detail {
            c.inc();
        }
    }

    fn inc_delivery_failure(&self) {
        if let Some(c) = &self.delivery_failure {
            c.inc();
        }
        if let Some(c) = &self.delivery_failure_detail {
            c.inc();
        }
    }
}

#[cfg(not(feature = "prometheus"))]
#[derive(Clone, Default)]
struct SinkCounters;

#[cfg(not(feature = "prometheus"))]
impl SinkCounters {
    const fn inc_dropped_full(&self) {}
    const fn inc_dropped_closed(&self) {}
    const fn inc_delivery_failure(&self) {}
}

/// Diagnostic categories aggregated by the sink log limiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum LogCategory {
    QueueFull,
    QueueClosed,
    DeliveryFailure,
    Panic,
    Retry,
    PanicRetry,
}

impl LogCategory {
    const COUNT: usize = 6;

    const fn index(self) -> usize {
        match self {
            Self::QueueFull => 0,
            Self::QueueClosed => 1,
            Self::DeliveryFailure => 2,
            Self::Panic => 3,
            Self::Retry => 4,
            Self::PanicRetry => 5,
        }
    }

    const fn from_index(index: usize) -> Self {
        match index {
            0 => Self::QueueFull,
            1 => Self::QueueClosed,
            2 => Self::DeliveryFailure,
            3 => Self::Panic,
            4 => Self::Retry,
            _ => Self::PanicRetry,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::QueueClosed => "queue_closed",
            Self::DeliveryFailure => "delivery_failure",
            Self::Panic => "panic",
            Self::Retry => "retry",
            Self::PanicRetry => "panic_retry",
        }
    }

    const fn is_error(self) -> bool {
        matches!(self, Self::DeliveryFailure | Self::Panic)
    }
}

struct LogAggregate {
    first_reason: String,
    total: u64,
    suppressed: u64,
}

struct LogWindow {
    start: Instant,
    dispatcher: [Option<LogAggregate>; LogCategory::COUNT],
    subscribers: HashMap<Arc<str>, [Option<LogAggregate>; LogCategory::COUNT]>,
}

struct LogSummary {
    /// `None` identifies the dispatcher queue itself; `Some` is a
    /// registered subscriber id.
    subscriber: Option<Arc<str>>,
    category: LogCategory,
    first_reason: String,
    total: u64,
    suppressed: u64,
}

struct LogDecision {
    summaries: Vec<LogSummary>,
    first: bool,
}

/// Small per-sink log limiter shared by the dispatcher and every pump.
///
/// The lock protects counter bookkeeping and captures the first reason.
/// Summary formatting and log emission happen after the guard is dropped.
struct SinkLogLimiter {
    window: Duration,
    state: Mutex<LogWindow>,
}

impl SinkLogLimiter {
    fn new(window: Duration) -> Self {
        Self {
            window,
            state: Mutex::new(LogWindow {
                start: Instant::now(),
                dispatcher: std::array::from_fn(|_| None),
                subscribers: HashMap::new(),
            }),
        }
    }

    /// Collects summaries and releases the subscriber map's peak capacity.
    fn drain(state: &mut LogWindow) -> Vec<LogSummary> {
        let mut summaries = Vec::new();
        let mut push = |subscriber: Option<Arc<str>>,
                        category: LogCategory,
                        aggregate: LogAggregate| {
            if aggregate.total > 1 {
                summaries.push(LogSummary {
                    subscriber,
                    category,
                    first_reason: aggregate.first_reason,
                    total: aggregate.total,
                    suppressed: aggregate.suppressed,
                });
            }
        };
        for (index, aggregate) in state.dispatcher.iter_mut().enumerate() {
            if let Some(aggregate) = aggregate.take() {
                push(None, LogCategory::from_index(index), aggregate);
            }
        }
        let subscribers = std::mem::take(&mut state.subscribers);
        for (subscriber, slots) in subscribers {
            for (index, aggregate) in slots.into_iter().enumerate() {
                if let Some(aggregate) = aggregate {
                    push(
                        Some(Arc::clone(&subscriber)),
                        LogCategory::from_index(index),
                        aggregate,
                    );
                }
            }
        }
        summaries.sort_by(|left, right| {
            left.subscriber
                .cmp(&right.subscriber)
                .then_with(|| left.category.cmp(&right.category))
        });
        summaries
    }

    fn record(
        &self,
        subscriber: Option<&str>,
        category: LogCategory,
        reason: &dyn std::fmt::Display,
    ) -> LogDecision {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        let mut summaries = Vec::new();
        if now.saturating_duration_since(state.start) >= self.window {
            summaries = Self::drain(&mut state);
            state.start = now;
        }
        let first = match subscriber {
            None => Self::record_slot(
                &mut state.dispatcher[category.index()],
                reason,
            ),
            Some(subscriber) => state
                .subscribers
                .get_mut(subscriber)
                .map(|slots| {
                    Self::record_slot(&mut slots[category.index()], reason)
                })
                .unwrap_or_else(|| {
                    let mut slots: [Option<LogAggregate>; LogCategory::COUNT] =
                        std::array::from_fn(|_| None);
                    let first =
                        Self::record_slot(&mut slots[category.index()], reason);
                    state.subscribers.insert(Arc::from(subscriber), slots);
                    first
                }),
        };
        drop(state);
        LogDecision { summaries, first }
    }

    fn record_slot(
        slot: &mut Option<LogAggregate>,
        reason: &dyn std::fmt::Display,
    ) -> bool {
        match slot {
            Some(aggregate) => {
                aggregate.total += 1;
                aggregate.suppressed += 1;
                false
            }
            None => {
                *slot = Some(LogAggregate {
                    first_reason: reason.to_string(),
                    total: 1,
                    suppressed: 0,
                });
                true
            }
        }
    }

    /// Releases diagnostics retained for a subscriber that left the sink.
    fn remove_subscriber(&self, id: &str) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.subscribers.remove(id);
    }

    fn flush(&self) -> Vec<LogSummary> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Self::drain(&mut state)
    }
}

fn emit_log_summaries(sink: &str, summaries: Vec<LogSummary>) {
    for summary in summaries {
        let subscriber =
            summary.subscriber.as_deref().unwrap_or("<dispatcher>");
        let category = summary.category.label();
        let first_reason = &summary.first_reason;
        let total = summary.total;
        let suppressed = summary.suppressed;
        if summary.category.is_error() {
            error!(
                sink = %sink,
                subscriber = %subscriber,
                category = %category,
                first_reason = %first_reason,
                total = total,
                suppressed = suppressed,
                "Sink log window summary"
            );
        } else {
            warn!(
                sink = %sink,
                subscriber = %subscriber,
                category = %category,
                first_reason = %first_reason,
                total = total,
                suppressed = suppressed,
                "Sink log window summary"
            );
        }
    }
}

/// Records one diagnostic and returns `true` when its first line should be
/// emitted. The first reason is captured while updating the limiter; summary
/// formatting and log emission happen after its lock is released.
fn record_sink_log(
    limiter: &SinkLogLimiter,
    sink: &str,
    subscriber: Option<&str>,
    category: LogCategory,
    reason: &dyn std::fmt::Display,
) -> bool {
    let enabled = if category.is_error() {
        tracing::enabled!(tracing::Level::ERROR)
    } else {
        tracing::enabled!(tracing::Level::WARN)
    };
    if !enabled {
        return false;
    }
    let decision = limiter.record(subscriber, category, reason);
    emit_log_summaries(sink, decision.summaries);
    decision.first
}

/// Small context owned by a delivery pump.
///
/// Deliberately does **not** keep an `Arc<SinkInner>`: a pump blocked in a
/// subscriber, a semaphore wait or a retry backoff must not keep a dropped
/// sink (and all its other pumps) alive.
#[derive(Clone)]
struct PumpContext {
    name: Arc<str>,
    semaphore: Arc<RwLock<Arc<Semaphore>>>,
    counters: SinkCounters,
    clean: Arc<AtomicBool>,
    limiter: Arc<SinkLogLimiter>,
    detached: Arc<AtomicBool>,
}

impl PumpContext {
    fn is_detached(&self) -> bool {
        self.detached.load(Ordering::Acquire)
    }
}

/// Small context owned by the dispatcher while it runs user filters.
///
/// Like [`PumpContext`], this shares individual fields rather than keeping
/// the whole [`SinkInner`] alive across arbitrary subscriber code.
struct DispatcherContext {
    name: Arc<str>,
    counters: SinkCounters,
    clean: Arc<AtomicBool>,
    limiter: Arc<SinkLogLimiter>,
}

impl PumpContext {
    /// Acquires one permit from the current semaphore.
    ///
    /// `set_max_concurrent` closes the previous semaphore; waiters observe
    /// `AcquireError`, re-read the current one and retry without dropping the
    /// event they are delivering.
    async fn acquire(&self) -> tokio::sync::OwnedSemaphorePermit {
        loop {
            let semaphore = self
                .semaphore
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            match semaphore.acquire_owned().await {
                Ok(permit) => return permit,
                Err(_) => {
                    // The limit was replaced; retry against the new one.
                    tokio::task::yield_now().await;
                }
            }
        }
    }
}

/// Join handle that aborts its task when dropped.
///
/// This keeps sink dispatcher/pump tasks from outliving cancellation of a
/// `shutdown` future or a dropped sink, without blocking drop on synchronous
/// user code.
struct AbortOnDropJoinHandle {
    inner: Option<JoinHandle<()>>,
}

impl AbortOnDropJoinHandle {
    const fn new(handle: JoinHandle<()>) -> Self {
        Self {
            inner: Some(handle),
        }
    }

    fn abort(&self) {
        if let Some(handle) = &self.inner {
            handle.abort();
        }
    }
}

impl Drop for AbortOnDropJoinHandle {
    fn drop(&mut self) {
        if let Some(handle) = self.inner.take() {
            handle.abort();
        }
    }
}

impl Future for AbortOnDropJoinHandle {
    type Output = Result<(), JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(handle) = this.inner.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        match Pin::new(handle).poll(cx) {
            Poll::Ready(result) => {
                this.inner = None;
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

struct SinkInner<E: Event> {
    name: Arc<str>,
    counters: SinkCounters,
    entries: RwLock<Vec<ActiveSub<E>>>,
    /// Shared cap on concurrent subscriber deliveries. Swapped wholesale
    /// by `set_max_concurrent`; the old semaphore is closed so waiters
    /// re-read the new one.
    semaphore: Arc<RwLock<Arc<Semaphore>>>,
    /// Per-channel buffer capacity: the dispatcher channel plus one queue
    /// per subscriber pump. Queues hold `Arc<E>` (8 bytes each), so the
    /// per-subscriber memory overhead is ~`capacity` pointers.
    buffer_capacity: usize,
    sender: Mutex<Option<tokio::sync::mpsc::Sender<Arc<E>>>>,
    worker: Mutex<Option<AbortOnDropJoinHandle>>,
    state: AtomicU8,
    /// Serializes `add` against the Open -> Closing transition.
    lifecycle: Mutex<()>,
    closed: tokio::sync::Notify,
    clean: Arc<AtomicBool>,
    limiter: Arc<SinkLogLimiter>,
}

/// Shared delivery state for one subscriber queue.
///
/// The dispatcher snapshots these handles while filtering user events.
/// Removal marks the handle detached and drops its sender under the same lock
/// used to attempt a send, so an in-flight snapshot is linearly delivered
/// before removal or skipped once removal commits; a removed subscriber never
/// turns the sink dirty or creates stale closed-queue diagnostics.
struct SubDelivery<E: Event> {
    entry: Arc<SinkEntry<E>>,
    state: Mutex<SubDeliveryState<E>>,
    detached: Arc<AtomicBool>,
}

struct SubDeliveryState<E: Event> {
    sender: Option<tokio::sync::mpsc::Sender<Arc<E>>>,
}

enum DeliveryAttempt {
    Sent,
    Full,
    Closed,
    Detached,
}

impl<E: Event> SubDelivery<E> {
    fn new(
        entry: Arc<SinkEntry<E>>,
        sender: tokio::sync::mpsc::Sender<Arc<E>>,
    ) -> Self {
        Self {
            entry,
            state: Mutex::new(SubDeliveryState {
                sender: Some(sender),
            }),
            detached: Arc::new(AtomicBool::new(false)),
        }
    }

    fn is_detached(&self) -> bool {
        self.detached.load(Ordering::Acquire)
    }

    fn try_send(&self, event: Arc<E>) -> DeliveryAttempt {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let attempt =
            if self.detached.load(Ordering::Acquire) {
                DeliveryAttempt::Detached
            } else {
                state.sender.as_ref().map_or(
                    DeliveryAttempt::Closed,
                    |sender| match sender.try_send(event) {
                        Ok(()) => DeliveryAttempt::Sent,
                        Err(tokio::sync::mpsc::error::TrySendError::Full(
                            _,
                        )) => DeliveryAttempt::Full,
                        Err(
                            tokio::sync::mpsc::error::TrySendError::Closed(_),
                        ) => DeliveryAttempt::Closed,
                    },
                )
            };
        drop(state);
        attempt
    }

    /// Marks the subscriber as intentionally removed and releases its sender.
    fn detach(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.detached.store(true, Ordering::Release);
        state.sender.take();
    }

    /// Closes the queue without marking intentional removal (graceful drain).
    fn close_sender(&self) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .sender
            .take();
    }
}

/// A subscriber entry with its dedicated delivery pump.
///
/// The pump owns the receiving end of a bounded queue and notifies its
/// subscriber sequentially (preserving per-subscriber event order). A slow
/// subscriber only fills its own queue; other pumps are unaffected, which
/// removes the head-of-line blocking of a single shared worker.
struct ActiveSub<E: Event> {
    delivery: Arc<SubDelivery<E>>,
    handle: AbortOnDropJoinHandle,
}

/// Snapshot entry shared by the dispatcher while it filters user events.
type SnapshotEntry<E> = Arc<SubDelivery<E>>;

impl<E: Event> SinkInner<E> {
    /// Aborts the dispatcher and pumps and marks the sink closed uncleanly.
    ///
    /// Synchronous cleanup used by cancellation guards and by removal or
    /// replacement of a registered sink. Already-running synchronous user code
    /// cannot be interrupted, but all handles and queued references are dropped.
    fn abort_and_close(&self) {
        self.clean.store(false, Ordering::SeqCst);
        drop(self.sender.lock().unwrap_or_else(|e| e.into_inner()).take());
        let worker =
            self.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(worker) = worker {
            worker.abort();
        }
        let drained: Vec<ActiveSub<E>> = self
            .entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        for active in drained {
            active.delivery.detach();
            active.handle.abort();
        }
        emit_log_summaries(&self.name, self.limiter.flush());
        self.state.store(SINK_CLOSED, Ordering::SeqCst);
        self.closed.notify_waiters();
    }
}

/// Performs idempotent cleanup if a shutdown future is cancelled or panics,
/// then marks the sink closed and wakes waiters.
struct ShutdownGuard<E: Event> {
    inner: Arc<SinkInner<E>>,
    completed: bool,
}

impl<E: Event> Drop for ShutdownGuard<E> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.inner.abort_and_close();
    }
}

/// Delivers one event to one subscriber, applying its retry policy.
///
/// The concurrency permit is held only around each actual `notify` call;
/// backoff sleeps run without it so a failing subscriber cannot starve
/// healthy ones.
async fn deliver<E: Event>(
    ctx: &PumpContext,
    entry: &SinkEntry<E>,
    event: Arc<E>,
) -> bool {
    if ctx.is_detached() {
        return true;
    }
    match entry.retry {
        RetryPolicy::None => {
            let permit = ctx.acquire().await;
            if ctx.is_detached() {
                return true;
            }
            let result =
                crate::handler::catch_panic(entry.subscriber.notify(event))
                    .await;
            drop(permit);
            if ctx.is_detached() {
                return true;
            }
            match result {
                Ok(Ok(())) => true,
                Ok(Err(err)) => {
                    if record_sink_log(
                        &ctx.limiter,
                        &ctx.name,
                        Some(&entry.id),
                        LogCategory::DeliveryFailure,
                        &err,
                    ) {
                        error!(
                            subscriber = %entry.id,
                            sink = %ctx.name,
                            error = %err,
                            "Subscriber failed"
                        );
                    }
                    ctx.counters.inc_delivery_failure();
                    false
                }
                Err(_) => {
                    if record_sink_log(
                        &ctx.limiter,
                        &ctx.name,
                        Some(&entry.id),
                        LogCategory::Panic,
                        &"subscriber panicked",
                    ) {
                        error!(
                            subscriber = %entry.id,
                            sink = %ctx.name,
                            "Subscriber panicked"
                        );
                    }
                    ctx.counters.inc_delivery_failure();
                    false
                }
            }
        }
        RetryPolicy::AtMost { max, backoff } => {
            for attempt in 0..=max {
                if ctx.is_detached() {
                    return true;
                }
                let permit = ctx.acquire().await;
                if ctx.is_detached() {
                    return true;
                }
                let result = crate::handler::catch_panic(
                    entry.subscriber.notify(Arc::clone(&event)),
                )
                .await;
                drop(permit);
                if ctx.is_detached() {
                    return true;
                }
                match result {
                    Ok(Ok(())) => return true,
                    Ok(Err(err)) => {
                        if attempt == max {
                            if record_sink_log(
                                &ctx.limiter,
                                &ctx.name,
                                Some(&entry.id),
                                LogCategory::DeliveryFailure,
                                &err,
                            ) {
                                error!(
                                    subscriber = %entry.id,
                                    sink = %ctx.name,
                                    error = %err,
                                    attempts = max + 1,
                                    "Subscriber exhausted retries"
                                );
                            }
                            ctx.counters.inc_delivery_failure();
                            return false;
                        }
                        if record_sink_log(
                            &ctx.limiter,
                            &ctx.name,
                            Some(&entry.id),
                            LogCategory::Retry,
                            &err,
                        ) {
                            warn!(
                                subscriber = %entry.id,
                                sink = %ctx.name,
                                attempt = attempt + 1,
                                "Subscriber failed, retrying"
                            );
                        }
                    }
                    Err(_) => {
                        if attempt == max {
                            if record_sink_log(
                                &ctx.limiter,
                                &ctx.name,
                                Some(&entry.id),
                                LogCategory::Panic,
                                &"subscriber panicked",
                            ) {
                                error!(
                                    subscriber = %entry.id,
                                    sink = %ctx.name,
                                    attempts = max + 1,
                                    "Subscriber panicked and exhausted \
                                     retries"
                                );
                            }
                            ctx.counters.inc_delivery_failure();
                            return false;
                        }
                        if record_sink_log(
                            &ctx.limiter,
                            &ctx.name,
                            Some(&entry.id),
                            LogCategory::PanicRetry,
                            &"subscriber panicked",
                        ) {
                            warn!(
                                subscriber = %entry.id,
                                sink = %ctx.name,
                                attempt = attempt + 1,
                                "Subscriber panicked, retrying"
                            );
                        }
                    }
                }
                tokio::time::sleep(backoff).await;
            }
            false
        }
    }
}

/// Spawns the delivery pump for one subscriber.
///
/// The small context is built while `inner` is guaranteed alive. Waiting for
/// the first poll to upgrade a `Weak` would drop already accepted events when
/// the last `Sink` was closed immediately after registration.
fn spawn_pump<E: Event>(
    inner: &Arc<SinkInner<E>>,
    mut receiver: tokio::sync::mpsc::Receiver<Arc<E>>,
    delivery: Arc<SubDelivery<E>>,
) -> AbortOnDropJoinHandle {
    let ctx = PumpContext {
        name: Arc::clone(&inner.name),
        semaphore: Arc::clone(&inner.semaphore),
        counters: inner.counters.clone(),
        clean: Arc::clone(&inner.clean),
        limiter: Arc::clone(&inner.limiter),
        detached: Arc::clone(&delivery.detached),
    };
    let entry = Arc::clone(&delivery.entry);
    AbortOnDropJoinHandle::new(tokio::spawn(async move {
        while let Some(event) = receiver.recv().await {
            if !deliver(&ctx, entry.as_ref(), event).await && !ctx.is_detached()
            {
                ctx.clean.store(false, Ordering::SeqCst);
            }
        }
    }))
}

/// Named sink that routes events to filtered subscribers.
pub struct Sink<E: Event> {
    inner: Arc<SinkInner<E>>,
}

impl<E: Event> std::fmt::Debug for Sink<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sink")
            .field("name", &self.inner.name)
            .finish_non_exhaustive()
    }
}

impl<E: Event> Clone for Sink<E> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<E: Event> Sink<E> {
    /// Create a new sink with the given name.
    ///
    /// `max_concurrent` controls how many subscribers are notified
    /// concurrently for a single event.  If `None`, a default of 10 is
    /// used. The internal event buffer uses [`DEFAULT_SINK_BUFFER_CAPACITY`]
    /// slots.
    ///
    /// Sinks created directly through this constructor do not report
    /// Prometheus metrics. Actors should use
    /// [`ActorContext::register_sink`](crate::ActorContext::register_sink)
    /// or [`crate::ActorRef::register_sink`] when metrics collection is required.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `max_concurrent` is
    /// `Some(0)` or exceeds 1,000,000.
    #[cfg(not(feature = "prometheus"))]
    pub(crate) fn new(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
    ) -> Result<Self, Error> {
        Self::with_buffer_inner(
            name,
            max_concurrent,
            DEFAULT_SINK_BUFFER_CAPACITY,
            None,
            #[cfg(feature = "prometheus")]
            None,
        )
    }

    /// Create a new sink with the given name and event buffer capacity.
    ///
    /// `max_concurrent` caps concurrent subscriber deliveries across the
    /// sink. If `None`, a default of 10 is used. `buffer_capacity` sizes
    /// the dispatcher queue and every subscriber pump queue (each holds
    /// `Arc` events, ~8 bytes per slot); it must be between 1 and
    /// [`MAX_SINK_BUFFER_CAPACITY`]. A slow subscriber only fills its own
    /// queue; other subscribers are unaffected.
    ///
    /// Sinks created directly through this constructor do not report
    /// Prometheus metrics. Actors should use
    /// [`ActorContext::register_sink_with_buffer`](crate::ActorContext::register_sink_with_buffer)
    /// or [`crate::ActorRef::register_sink_with_buffer`] when metrics collection
    /// is required.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `max_concurrent` or
    /// `buffer_capacity` are out of range.
    #[cfg(not(feature = "prometheus"))]
    pub(crate) fn with_buffer(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        buffer_capacity: usize,
    ) -> Result<Self, Error> {
        Self::with_buffer_inner(
            name,
            max_concurrent,
            buffer_capacity,
            None,
            #[cfg(feature = "prometheus")]
            None,
        )
    }

    /// Create a new sink with metrics collection.
    ///
    /// This is the internal constructor used by the actor runtime when the
    /// `prometheus` feature is enabled. External callers should use
    /// [`Sink::new`] and register the sink through an actor handle or context
    /// to obtain metrics.
    #[cfg(feature = "prometheus")]
    pub(crate) fn new_with_metrics(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        path: ActorPath,
        actor_type: Arc<str>,
        detailed: bool,
        metrics: Option<Arc<crate::metrics::ActorMetrics>>,
    ) -> Result<Self, Error> {
        Self::with_buffer_inner(
            name,
            max_concurrent,
            DEFAULT_SINK_BUFFER_CAPACITY,
            Some(path),
            actor_type,
            detailed,
            metrics,
        )
    }

    /// Create a new sink with a custom buffer capacity and metrics collection.
    ///
    /// This is the internal constructor used by the actor runtime when the
    /// `prometheus` feature is enabled.
    #[cfg(feature = "prometheus")]
    pub(crate) fn with_buffer_and_metrics(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        buffer_capacity: usize,
        path: ActorPath,
        actor_type: Arc<str>,
        detailed: bool,
        metrics: Option<Arc<crate::metrics::ActorMetrics>>,
    ) -> Result<Self, Error> {
        Self::with_buffer_inner(
            name,
            max_concurrent,
            buffer_capacity,
            Some(path),
            actor_type,
            detailed,
            metrics,
        )
    }

    fn with_buffer_inner(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        buffer_capacity: usize,
        _path: Option<ActorPath>,
        #[cfg(feature = "prometheus")] actor_type: Arc<str>,
        #[cfg(feature = "prometheus")] detailed: bool,
        #[cfg(feature = "prometheus")] metrics: Option<
            Arc<crate::metrics::ActorMetrics>,
        >,
    ) -> Result<Self, Error> {
        let name = name.into();
        let max_concurrent = max_concurrent.unwrap_or(DEFAULT_SINK_CONCURRENCY);
        if max_concurrent == 0 {
            return Err(Error::InvalidConfiguration {
                component: "Sink".to_owned(),
                reason: "max_concurrent must be >= 1".to_owned(),
            });
        }
        if max_concurrent > MAX_SINK_CONCURRENCY {
            return Err(Error::InvalidConfiguration {
                component: "Sink".to_owned(),
                reason: format!(
                    "max_concurrent cannot exceed {}",
                    MAX_SINK_CONCURRENCY
                ),
            });
        }
        if buffer_capacity == 0 {
            return Err(Error::InvalidConfiguration {
                component: "Sink".to_owned(),
                reason: "buffer_capacity must be >= 1".to_owned(),
            });
        }
        if buffer_capacity > MAX_SINK_BUFFER_CAPACITY {
            return Err(Error::InvalidConfiguration {
                component: "Sink".to_owned(),
                reason: format!(
                    "buffer_capacity cannot exceed {}",
                    MAX_SINK_BUFFER_CAPACITY
                ),
            });
        }
        #[cfg(feature = "prometheus")]
        let scope = _path.as_ref().map(|p| Arc::from(p.scope_key()));
        #[cfg(feature = "prometheus")]
        let actor_path_str: Option<Arc<str>> =
            _path.as_ref().map(|p| Arc::from(p.to_string()));

        #[cfg(feature = "prometheus")]
        let sink_name: Arc<str> = Arc::from(name.as_str());
        #[cfg(not(feature = "prometheus"))]
        let sink_name: Arc<str> = Arc::from(name);

        #[cfg(feature = "prometheus")]
        let counters = if let (Some(m), Some(scope)) = (metrics.as_ref(), scope)
        {
            let dropped_full = m
                .sink_events_dropped_total
                .get_or_create(&SinkDropLabels {
                    scope: Arc::clone(&scope),
                    actor_type: Arc::clone(&actor_type),
                    sink_name: sink_name.to_string(),
                    reason: "buffer_full",
                })
                .clone();
            let dropped_closed = m
                .sink_events_dropped_total
                .get_or_create(&SinkDropLabels {
                    scope: Arc::clone(&scope),
                    actor_type: Arc::clone(&actor_type),
                    sink_name: sink_name.to_string(),
                    reason: "closed",
                })
                .clone();
            let delivery_failure = m
                .sink_delivery_failures_total
                .get_or_create(&SinkLabels {
                    scope: Arc::clone(&scope),
                    actor_type: Arc::clone(&actor_type),
                    sink_name: sink_name.to_string(),
                })
                .clone();
            let detail: Option<(Counter, Counter, Counter)> = if detailed {
                actor_path_str.as_ref().map(|actor_path| {
                    let full = m
                        .sink_events_dropped_detail_total
                        .get_or_create(&SinkDropDetailLabels {
                            path: actor_path.to_string(),
                            sink_name: sink_name.to_string(),
                            reason: "buffer_full",
                        })
                        .clone();
                    let closed = m
                        .sink_events_dropped_detail_total
                        .get_or_create(&SinkDropDetailLabels {
                            path: actor_path.to_string(),
                            sink_name: sink_name.to_string(),
                            reason: "closed",
                        })
                        .clone();
                    let failure = m
                        .sink_delivery_failures_detail_total
                        .get_or_create(&SinkDetailLabels {
                            path: actor_path.to_string(),
                            sink_name: sink_name.to_string(),
                        })
                        .clone();
                    (full, closed, failure)
                })
            } else {
                None
            };
            let (
                dropped_full_detail,
                dropped_closed_detail,
                delivery_failure_detail,
            ) = detail
                .map(|(full, closed, failure)| {
                    (Some(full), Some(closed), Some(failure))
                })
                .unwrap_or((None, None, None));
            SinkCounters {
                dropped_full: Some(dropped_full),
                dropped_closed: Some(dropped_closed),
                delivery_failure: Some(delivery_failure),
                dropped_full_detail,
                dropped_closed_detail,
                delivery_failure_detail,
            }
        } else {
            SinkCounters::default()
        };
        #[cfg(not(feature = "prometheus"))]
        let counters = SinkCounters;

        let (sender, mut receiver) =
            tokio::sync::mpsc::channel::<Arc<E>>(buffer_capacity);
        let limiter = Arc::new(SinkLogLimiter::new(SINK_LOG_WINDOW));

        let inner = Arc::new_cyclic(|weak: &std::sync::Weak<SinkInner<E>>| {
            let weak = weak.clone();
            let dispatcher_limiter = Arc::clone(&limiter);
            // Dispatcher: filters each event and forwards it to matching
            // subscriber pumps without waiting. A slow pump only fills its
            // own queue; the dispatcher never blocks on delivery.
            let handle = AbortOnDropJoinHandle::new(tokio::spawn(async move {
                while let Some(event) = receiver.recv().await {
                    let (ctx, snapshot) = {
                        let Some(inner) = weak.upgrade() else {
                            break;
                        };
                        let ctx = DispatcherContext {
                            name: Arc::clone(&inner.name),
                            counters: inner.counters.clone(),
                            clean: Arc::clone(&inner.clean),
                            limiter: Arc::clone(&dispatcher_limiter),
                        };
                        // Filters are user code: snapshot the entries and
                        // drop `inner` before invoking any of them.
                        let snapshot: Vec<SnapshotEntry<E>> = {
                            let entries = inner
                                .entries
                                .read()
                                .unwrap_or_else(|e| e.into_inner());
                            entries
                                .iter()
                                .map(|s| Arc::clone(&s.delivery))
                                .collect()
                        };
                        (ctx, snapshot)
                    };
                    let mut targets = snapshot;
                    targets.retain(|delivery| {
                        if delivery.is_detached() {
                            return false;
                        }
                        let entry = &delivery.entry;
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                            || (entry.filter)(&event),
                        ))
                        .unwrap_or_else(|_| {
                            if delivery.is_detached() {
                                return false;
                            }
                            if record_sink_log(
                                &ctx.limiter,
                                &ctx.name,
                                Some(&entry.id),
                                LogCategory::Panic,
                                &"subscriber filter panicked",
                            ) {
                                error!(
                                    sink = %ctx.name,
                                    subscriber = %entry.id,
                                    "Subscriber filter panicked; skipping \
                                     event for this subscriber"
                                );
                            }
                            ctx.counters.inc_delivery_failure();
                            false
                        })
                    });

                    for delivery in targets {
                        let entry = &delivery.entry;
                        match delivery.try_send(Arc::clone(&event)) {
                            DeliveryAttempt::Sent
                            | DeliveryAttempt::Detached => {}
                            DeliveryAttempt::Full => {
                                ctx.clean.store(false, Ordering::SeqCst);
                                ctx.counters.inc_dropped_full();
                                if record_sink_log(
                                    &ctx.limiter,
                                    &ctx.name,
                                    Some(&entry.id),
                                    LogCategory::QueueFull,
                                    &"subscriber queue full",
                                ) {
                                    warn!(
                                        sink = %ctx.name,
                                        subscriber = %entry.id,
                                        "Subscriber queue full, event \
                                         dropped"
                                    );
                                }
                            }
                            DeliveryAttempt::Closed => {
                                ctx.clean.store(false, Ordering::SeqCst);
                                ctx.counters.inc_dropped_closed();
                                if record_sink_log(
                                    &ctx.limiter,
                                    &ctx.name,
                                    Some(&entry.id),
                                    LogCategory::QueueClosed,
                                    &"subscriber pump closed",
                                ) {
                                    warn!(
                                        sink = %ctx.name,
                                        subscriber = %entry.id,
                                        "Subscriber pump closed, event \
                                         dropped"
                                    );
                                }
                            }
                        }
                    }
                }
            }));

            SinkInner {
                name: sink_name,
                counters,
                entries: RwLock::new(Vec::new()),
                semaphore: Arc::new(RwLock::new(Arc::new(Semaphore::new(
                    max_concurrent,
                )))),
                buffer_capacity,
                sender: Mutex::new(Some(sender)),
                worker: Mutex::new(Some(handle)),
                state: AtomicU8::new(SINK_OPEN),
                lifecycle: Mutex::new(()),
                closed: tokio::sync::Notify::new(),
                clean: Arc::new(AtomicBool::new(true)),
                limiter,
            }
        });

        Ok(Self { inner })
    }

    /// Return the sink's name.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Returns a cheap clone of the sink name for internal snapshots.
    pub(crate) fn name_arc(&self) -> Arc<str> {
        Arc::clone(&self.inner.name)
    }

    /// Update the maximum number of concurrent subscriber deliveries.
    ///
    /// Deliveries across subscribers run concurrently up to this limit;
    /// each subscriber still processes its own events one at a time, in
    /// order. Waiters blocked on the previous semaphore are woken by
    /// closing it and retry against the new limit without losing their
    /// event. In-flight deliveries keep the permit they already hold.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `limit` is `0` or exceeds
    /// 1,000,000.
    pub fn set_max_concurrent(&self, limit: usize) -> Result<(), Error> {
        if limit == 0 {
            return Err(Error::InvalidConfiguration {
                component: "Sink".to_owned(),
                reason: "max_concurrent must be >= 1".to_owned(),
            });
        }
        if limit > MAX_SINK_CONCURRENCY {
            return Err(Error::InvalidConfiguration {
                component: "Sink".to_owned(),
                reason: format!(
                    "max_concurrent cannot exceed {}",
                    MAX_SINK_CONCURRENCY
                ),
            });
        }
        let mut slot = self
            .inner
            .semaphore
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous =
            std::mem::replace(&mut *slot, Arc::new(Semaphore::new(limit)));
        drop(slot);
        // Wake waiters still parked on the old limit; they re-read the
        // current semaphore and retry with the same event.
        previous.close();
        Ok(())
    }

    /// Spawns the delivery pump for `entry` and registers both.
    fn push_entry(&self, entry: SinkEntry<E>) -> Result<(), Error> {
        entry.retry.validate()?;
        if self
            .inner
            .entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|active| active.delivery.entry.id == entry.id)
        {
            return Err(Error::InvalidConfiguration {
                component: "SinkEntry".to_owned(),
                reason: format!(
                    "duplicate subscriber id '{}'; ids identify one pump",
                    entry.id
                ),
            });
        }
        let (sender, receiver) =
            tokio::sync::mpsc::channel::<Arc<E>>(self.inner.buffer_capacity);
        let entry = Arc::new(entry);
        let delivery = Arc::new(SubDelivery::new(entry, sender));
        let handle = spawn_pump(&self.inner, receiver, Arc::clone(&delivery));
        self.inner
            .entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(ActiveSub { delivery, handle });
        Ok(())
    }

    /// Add a subscriber entry to this sink.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ActorStopped`] once the sink has started shutting
    /// down, and [`Error::InvalidConfiguration`] if the entry carries an
    /// invalid retry policy (fields are public, so it is revalidated here).
    pub fn add(
        &self,
        id: impl Into<String>,
        subscriber: impl Subscriber<E>,
    ) -> Result<(), Error> {
        self.add_entry(SinkEntry::new(id, subscriber))
    }

    /// Add a pre-built [`SinkEntry`] to this sink.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ActorStopped`] once the sink has started shutting
    /// down, and [`Error::InvalidConfiguration`] if the entry carries an
    /// invalid retry policy.
    pub fn add_entry(&self, entry: SinkEntry<E>) -> Result<(), Error> {
        let _guard = self
            .inner
            .lifecycle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.inner.state.load(Ordering::SeqCst) != SINK_OPEN {
            return Err(Error::ActorStopped);
        }
        self.push_entry(entry)
    }

    /// Remove the subscriber entry with `id` and return it, if present.
    ///
    /// Its delivery pump is aborted, cancelling any in-flight delivery to
    /// that subscriber. Removal is intentional: an event snapshot already
    /// taken by the dispatcher skips a removed entry, and the sink's clean
    /// status and closed-drop counters are not affected by its teardown.
    pub fn remove_entry(&mut self, id: &str) -> Option<SinkEntry<E>> {
        let mut entries = self
            .inner
            .entries
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let pos = entries.iter().position(|s| s.delivery.entry.id == id)?;
        let active = entries.remove(pos);
        active.delivery.detach();
        drop(entries);
        active.handle.abort();
        self.inner.limiter.remove_subscriber(id);
        Some(active.delivery.entry.as_ref().clone())
    }

    /// Returns the number of subscriber entries in this sink.
    pub fn len(&self) -> usize {
        self.inner
            .entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Returns `true` if this sink has no subscribers.
    pub fn is_empty(&self) -> bool {
        self.inner
            .entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    /// Remove all subscriber entries from this sink, aborting their pumps.
    ///
    /// Like [`remove_entry`](Self::remove_entry), clearing is intentional and
    /// does not mark the sink unclean; in-flight dispatcher snapshots skip
    /// the detached entries and their diagnostic limiter state is discarded.
    pub fn clear(&mut self) {
        let drained: Vec<ActiveSub<E>> = self
            .inner
            .entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        for active in &drained {
            active.delivery.detach();
        }
        for active in drained {
            self.inner
                .limiter
                .remove_subscriber(&active.delivery.entry.id);
            active.handle.abort();
        }
    }

    /// Send `event` to every subscriber whose filter accepts it.
    ///
    /// The event is placed on a bounded dispatcher queue and forwarded to
    /// matching subscriber pumps without blocking the caller. If the
    /// dispatcher queue is full the event is dropped with a warning; if an
    /// individual subscriber pump is full only that subscriber drops it.
    ///
    /// The first diagnostic of a category/subscriber pair is logged
    /// immediately. Repetitions are aggregated for one second and summarized;
    /// delivery counters and shutdown results are unaffected.
    pub fn send(&self, event: Arc<E>) {
        use tokio::sync::mpsc::error::TrySendError;

        enum SendState {
            Sent,
            Full,
            Closed,
            Unavailable,
        }

        // Do not hold the sender mutex while logging: a subscriber may run
        // arbitrary code from the tracing dispatch.
        let state = {
            let sender =
                self.inner.sender.lock().unwrap_or_else(|e| e.into_inner());
            sender.as_ref().map_or(
                SendState::Unavailable,
                |sender| match sender.try_send(event) {
                    Ok(()) => SendState::Sent,
                    Err(TrySendError::Full(_)) => SendState::Full,
                    Err(TrySendError::Closed(_)) => SendState::Closed,
                },
            )
        };
        match state {
            SendState::Sent => {}
            SendState::Full => {
                self.inner.counters.inc_dropped_full();
                if record_sink_log(
                    &self.inner.limiter,
                    &self.inner.name,
                    None,
                    LogCategory::QueueFull,
                    &"sink buffer full",
                ) {
                    warn!(
                        sink = %self.inner.name,
                        "Sink buffer full, event dropped"
                    );
                }
            }
            SendState::Closed | SendState::Unavailable => {
                self.inner.counters.inc_dropped_closed();
                if record_sink_log(
                    &self.inner.limiter,
                    &self.inner.name,
                    None,
                    LogCategory::QueueClosed,
                    &"sink closed",
                ) {
                    warn!(
                        sink = %self.inner.name,
                        "Sink is closed, event dropped"
                    );
                }
            }
        }
    }

    /// Immediately terminates the sink and aborts its dispatcher/pumps.
    ///
    /// Used when a registered sink is removed or replaced. Pending events are
    /// discarded, pending diagnostic summaries are flushed once, and later
    /// `shutdown` callers observe the unclean result. If the sink is already
    /// shutting down, the in-progress shutdown owns completion.
    pub(crate) fn terminate(&self) {
        let _guard = self
            .inner
            .lifecycle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.inner.state.load(Ordering::SeqCst) != SINK_OPEN {
            return;
        }
        self.inner.state.store(SINK_CLOSING, Ordering::SeqCst);
        self.inner.abort_and_close();
    }

    /// Gracefully shut down the sink.
    ///
    /// The first caller closes the dispatcher, waits for forwarded events to
    /// reach the subscriber pumps, then waits up to `deadline` (total) for
    /// the pumps to drain. Pumps still busy afterwards are aborted.
    /// Concurrent callers share the same shutdown and result.
    /// Returns `true` if everything finished cleanly, `false` if anything
    /// was aborted or a pump panicked.
    ///
    /// The deadline also bounds the post-abort path: synchronous code that is
    /// already running cannot be interrupted, so `shutdown` stops waiting for
    /// the aborted dispatcher/pumps and returns `false` instead of blocking
    /// past `deadline`. Dropping the shutdown future performs the same
    /// cleanup synchronously: entries are drained, tasks are aborted, and the
    /// sink becomes closed with a `false` result for later callers.
    ///
    /// Pending diagnostic aggregates are flushed exactly once before the
    /// shutdown completes; repeated callers do not duplicate the summary.
    /// Subscribers removed with [`remove_entry`](Self::remove_entry) or
    /// [`clear`](Self::clear) were intentionally detached earlier and do not
    /// make this shutdown unclean.
    pub async fn shutdown(&self, deadline: Instant) -> bool {
        {
            let _guard = self
                .inner
                .lifecycle
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match self.inner.state.load(Ordering::SeqCst) {
                SINK_OPEN => {
                    self.inner.state.store(SINK_CLOSING, Ordering::SeqCst);
                }
                _ => {
                    drop(_guard);
                    // Another caller owns the shutdown: wait for it and
                    // return the same result.
                    loop {
                        if self.inner.state.load(Ordering::SeqCst)
                            == SINK_CLOSED
                        {
                            return self.inner.clean.load(Ordering::SeqCst);
                        }
                        let notified = self.inner.closed.notified();
                        tokio::pin!(notified);
                        // Register before re-checking so a completion
                        // between the check and the wait is not lost.
                        notified.as_mut().enable();
                        if self.inner.state.load(Ordering::SeqCst)
                            == SINK_CLOSED
                        {
                            return self.inner.clean.load(Ordering::SeqCst);
                        }
                        notified.await;
                    }
                }
            }
        }

        let mut shutdown_guard = ShutdownGuard {
            inner: Arc::clone(&self.inner),
            completed: false,
        };

        // Close the dispatcher channel: drop the sender so the dispatcher
        // forwards whatever is queued and then exits.
        drop(
            self.inner
                .sender
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take(),
        );

        let worker = self
            .inner
            .worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();

        let mut clean = self.inner.clean.load(Ordering::SeqCst);
        if let Some(mut handle) = worker {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                handle.abort();
                clean = false;
            } else {
                match tokio::time::timeout(remaining, &mut handle).await {
                    Ok(Ok(())) => {}
                    Ok(Err(join_error)) => {
                        error!(
                            sink = %self.inner.name,
                            error = %join_error,
                            "Sink dispatcher panicked"
                        );
                        clean = false;
                    }
                    Err(_) => {
                        handle.abort();
                        clean = false;
                    }
                }
            }
        }

        // The dispatcher is done: every accepted event reached a pump
        // queue (or was dropped full). Close the pumps by dropping their
        // senders, then drain them within the remaining deadline.
        let drained: Vec<ActiveSub<E>> = self
            .inner
            .entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        let mut set = tokio::task::JoinSet::new();
        for active in drained {
            set.spawn(async move {
                let ActiveSub {
                    delivery,
                    mut handle,
                } = active;
                let entry = Arc::clone(&delivery.entry);
                delivery.close_sender();
                drop(delivery);
                let remaining =
                    deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    handle.abort();
                    return (entry, false, None);
                }
                match tokio::time::timeout(remaining, &mut handle).await {
                    Ok(Ok(())) => (entry, true, None),
                    Ok(Err(join_error)) => {
                        (entry, false, Some(join_error.to_string()))
                    }
                    Err(_) => {
                        handle.abort();
                        (entry, false, None)
                    }
                }
            });
        }
        while let Some(outcome) = set.join_next().await {
            match outcome {
                Ok((entry, task_clean, join_error)) => {
                    if !task_clean {
                        clean = false;
                        if let Some(error) = join_error {
                            error!(
                                sink = %self.inner.name,
                                subscriber = %entry.id,
                                error = %error,
                                "Subscriber pump panicked"
                            );
                        }
                    }
                }
                Err(join_error) => {
                    clean = false;
                    error!(
                        sink = %self.inner.name,
                        error = %join_error,
                        "Subscriber pump task failed"
                    );
                }
            }
        }

        clean &= self.inner.clean.load(Ordering::SeqCst);
        emit_log_summaries(&self.inner.name, self.inner.limiter.flush());
        self.inner.clean.store(clean, Ordering::SeqCst);
        self.inner.state.store(SINK_CLOSED, Ordering::SeqCst);
        shutdown_guard.completed = true;
        self.inner.closed.notify_waiters();
        clean
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Mutex;
    use tokio::time::Instant;

    /// Constructs a [`Sink`] for unit tests, selecting the constructor that
    /// is available in the current feature configuration.
    fn test_sink_new<E: Event>(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
    ) -> Result<Sink<E>, Error> {
        #[cfg(feature = "prometheus")]
        {
            Sink::new_with_metrics(
                name,
                max_concurrent,
                ActorPath::from("/user/test"),
                Arc::from("TestSink"),
                false,
                None,
            )
        }
        #[cfg(not(feature = "prometheus"))]
        {
            Sink::new(name, max_concurrent)
        }
    }

    /// Constructs a [`Sink`] with a custom buffer for unit tests, selecting
    /// the constructor that is available in the current feature configuration.
    fn test_sink_with_buffer<E: Event>(
        name: impl Into<String>,
        max_concurrent: Option<usize>,
        buffer_capacity: usize,
    ) -> Result<Sink<E>, Error> {
        #[cfg(feature = "prometheus")]
        {
            Sink::with_buffer_and_metrics(
                name,
                max_concurrent,
                buffer_capacity,
                ActorPath::from("/user/test"),
                Arc::from("TestSink"),
                false,
                None,
            )
        }
        #[cfg(not(feature = "prometheus"))]
        {
            Sink::with_buffer(name, max_concurrent, buffer_capacity)
        }
    }

    struct GateSubscriber {
        active: Arc<AtomicUsize>,
        max_active: Arc<AtomicUsize>,
        started: Arc<AtomicUsize>,
        done: Arc<AtomicUsize>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Subscriber<()> for GateSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            self.started.fetch_add(1, Ordering::SeqCst);
            self.release.notified().await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            self.done.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct CountingSubscriber {
        count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Subscriber<()> for CountingSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn gate_subscriber(
        active: &Arc<AtomicUsize>,
        max_active: &Arc<AtomicUsize>,
        started: &Arc<AtomicUsize>,
        done: &Arc<AtomicUsize>,
        release: &Arc<tokio::sync::Notify>,
    ) -> GateSubscriber {
        GateSubscriber {
            active: Arc::clone(active),
            max_active: Arc::clone(max_active),
            started: Arc::clone(started),
            done: Arc::clone(done),
            release: Arc::clone(release),
        }
    }

    #[tokio::test]
    async fn test_sink_concurrency_limit() {
        let sink = test_sink_new("test", Some(2)).expect("valid concurrency");
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        for i in 0..4 {
            sink.add(
                format!("sub-{i}"),
                gate_subscriber(
                    &active,
                    &max_active,
                    &started,
                    &done,
                    &release,
                ),
            )
            .expect("subscriber registration must succeed");
        }

        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), async {
            while started.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("two subscribers must acquire permits");
        assert_eq!(
            max_active.load(Ordering::SeqCst),
            2,
            "no more than the configured limit may run concurrently"
        );

        // Release in waves until every queued subscriber ran.
        tokio::time::timeout(Duration::from_secs(2), async {
            while done.load(Ordering::SeqCst) < 4 {
                release.notify_waiters();
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all subscribers must eventually run");
        assert_eq!(
            max_active.load(Ordering::SeqCst),
            2,
            "the limit must hold across the whole fanout"
        );
    }

    #[tokio::test]
    async fn test_sink_hot_reload_max_concurrent() {
        let sink = test_sink_new("test", Some(1)).expect("valid concurrency");
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        for i in 0..5 {
            sink.add(
                format!("sub-{i}"),
                gate_subscriber(
                    &active,
                    &max_active,
                    &started,
                    &done,
                    &release,
                ),
            )
            .expect("subscriber registration must succeed");
        }

        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), async {
            while started.load(Ordering::SeqCst) < 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("one subscriber must start");
        assert_eq!(max_active.load(Ordering::SeqCst), 1);

        // Increase the limit: queued pumps must adopt it. Release in waves
        // and check that all five eventually run, with no more than five.
        sink.set_max_concurrent(5).expect("valid concurrency");
        tokio::time::timeout(Duration::from_secs(2), async {
            while done.load(Ordering::SeqCst) < 5 {
                release.notify_waiters();
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all subscribers must run after the limit increase");
        assert!(
            max_active.load(Ordering::SeqCst) >= 2,
            "the increased limit must actually allow more concurrency"
        );
        assert!(
            max_active.load(Ordering::SeqCst) <= 5,
            "the increased limit is still an upper bound"
        );
    }

    #[tokio::test]
    async fn test_sink_no_event_loss() {
        let sink = test_sink_new("test", None).expect("valid concurrency");
        let count = Arc::new(AtomicUsize::new(0));
        sink.add(
            "counter",
            CountingSubscriber {
                count: Arc::clone(&count),
            },
        )
        .expect("subscriber registration must succeed");

        for _ in 0..1000 {
            sink.send(Arc::new(()));
        }

        while count.load(Ordering::SeqCst) < 1000 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(count.load(Ordering::SeqCst), 1000);
    }

    #[test]
    fn test_sink_new_rejects_zero_concurrency() {
        let err = test_sink_new::<()>("test", Some(0))
            .expect_err("zero concurrency should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "Sink")
        );
    }

    #[test]
    fn test_sink_new_rejects_excessive_concurrency() {
        let err = test_sink_new::<()>("test", Some(MAX_SINK_CONCURRENCY + 1))
            .expect_err("excessive concurrency should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "Sink")
        );
    }

    #[tokio::test]
    async fn test_sink_set_max_concurrent_rejects_zero() {
        let sink =
            test_sink_new::<()>("test", Some(1)).expect("valid concurrency");
        let err = sink
            .set_max_concurrent(0)
            .expect_err("zero concurrency should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "Sink")
        );
        let err = sink
            .set_max_concurrent(MAX_SINK_CONCURRENCY + 1)
            .expect_err("excessive concurrency should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "Sink")
        );
        sink.set_max_concurrent(2)
            .expect("valid updated concurrency");
    }

    #[tokio::test]
    async fn test_sink_with_buffer_accepts_valid_capacity() {
        let result = test_sink_with_buffer::<()>("test", None, 1);
        let Ok(sink) = result else {
            panic!("buffer capacity of 1 should be valid");
        };
        assert_eq!(sink.name(), "test");
    }

    #[test]
    fn test_sink_with_buffer_rejects_zero_capacity() {
        let result = test_sink_with_buffer::<()>("test", None, 0);
        let Err(err) = result else {
            panic!("zero buffer capacity should be rejected");
        };
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "Sink")
        );
    }

    #[test]
    fn test_sink_with_buffer_rejects_excessive_capacity() {
        let result = test_sink_with_buffer::<()>(
            "test",
            None,
            MAX_SINK_BUFFER_CAPACITY + 1,
        );
        let Err(err) = result else {
            panic!("excessive buffer capacity should be rejected");
        };
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "Sink")
        );
    }

    #[derive(Clone)]
    struct CollectingSubscriber {
        events: Arc<Mutex<Vec<()>>>,
    }

    impl CollectingSubscriber {
        fn new() -> Self {
            Self {
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }

        async fn drain(&self) -> Vec<()> {
            let mut lock = self.events.lock().await;
            std::mem::take(&mut *lock)
        }
    }

    #[async_trait]
    impl Subscriber<()> for CollectingSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.events.lock().await.push(());
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_sink_entry_remove_and_clear() {
        let sub_a = CollectingSubscriber::new();
        let sub_b = CollectingSubscriber::new();
        let sub_c = CollectingSubscriber::new();

        let mut sink =
            test_sink_new::<()>("mutable_sink", None).expect("valid sink");
        assert!(sink.is_empty());
        sink.add("a", sub_a.clone())
            .expect("subscriber registration must succeed");
        sink.add("b", sub_b.clone())
            .expect("subscriber registration must succeed");
        sink.add("c", sub_c.clone())
            .expect("subscriber registration must succeed");
        assert!(!sink.is_empty());
        assert_eq!(sink.len(), 3);

        let removed = sink.remove_entry("b");
        assert!(removed.is_some());
        assert_eq!(removed.unwrap().id, "b");
        assert!(sink.remove_entry("b").is_none());

        sink.send(Arc::new(()));
        // Poll for delivery instead of a fixed sleep.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if sub_a.events.lock().await.len() == 1
                && sub_c.events.lock().await.len() == 1
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "sink did not deliver to remaining subscribers"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(sub_a.drain().await.len(), 1);
        assert_eq!(sub_b.drain().await.len(), 0); // removed
        assert_eq!(sub_c.drain().await.len(), 1);

        sink.clear();
        assert!(sink.is_empty());
        assert_eq!(sink.len(), 0);
        sink.send(Arc::new(()));
        // Poll to confirm nothing is delivered after clear.
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            assert!(
                sub_a.events.lock().await.is_empty()
                    && sub_c.events.lock().await.is_empty(),
                "cleared sink must not deliver"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn test_retry_policy_at_most_rejects_zero_backoff() {
        let policy = RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::ZERO,
        };
        let err = policy
            .validate()
            .expect_err("zero backoff should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "RetryPolicy::AtMost")
        );
    }

    #[test]
    fn test_retry_policy_at_most_rejects_excessive_backoff() {
        let policy = RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::from_secs(3601),
        };
        let err = policy
            .validate()
            .expect_err("excessive backoff should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "RetryPolicy::AtMost")
        );
    }

    #[test]
    fn test_retry_policy_at_most_rejects_too_many_retries() {
        let policy = RetryPolicy::AtMost {
            max: MAX_RETRY_ATTEMPTS + 1,
            backoff: Duration::from_millis(100),
        };
        let err = policy
            .validate()
            .expect_err("too many retries should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "RetryPolicy::AtMost")
        );
    }

    #[test]
    fn test_retry_policy_valid() {
        let policy = RetryPolicy::AtMost {
            max: 5,
            backoff: Duration::from_millis(100),
        };
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn test_sink_entry_retry_rejects_invalid_policy() {
        let entry = SinkEntry::<()>::new(
            "sub",
            CountingSubscriber {
                count: Arc::new(AtomicUsize::new(0)),
            },
        );
        let invalid = RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::ZERO,
        };
        let err = entry
            .retry(invalid)
            .expect_err("invalid retry policy should be rejected");
        assert!(
            matches!(err, Error::InvalidConfiguration { component, .. } if component == "RetryPolicy::AtMost")
        );
    }

    #[tokio::test]
    async fn test_add_entry_revalidates_public_retry_field() {
        let sink = test_sink_new::<()>("test", None).expect("valid sink");
        let mut entry = SinkEntry::new(
            "sub",
            CountingSubscriber {
                count: Arc::new(AtomicUsize::new(0)),
            },
        );
        // The field is private outside the module, but code inside the
        // crate can still corrupt it; registration must reject it.
        entry.retry = RetryPolicy::AtMost {
            max: u32::MAX,
            backoff: Duration::ZERO,
        };
        assert!(matches!(
            sink.add_entry(entry),
            Err(Error::InvalidConfiguration { .. })
        ));
        assert_eq!(sink.len(), 0, "invalid entry must not spawn a pump");
    }

    #[tokio::test]
    async fn test_duplicate_subscriber_id_is_rejected() {
        let sink = test_sink_new::<()>("dup", None).expect("valid sink");
        sink.add(
            "same",
            CountingSubscriber {
                count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            },
        )
        .expect("first registration");
        assert!(matches!(
            sink.add(
                "same",
                CountingSubscriber {
                    count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                }
            ),
            Err(Error::InvalidConfiguration { .. })
        ));
        assert_eq!(sink.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_remove_entry_while_snapshot_in_flight() {
        let mut sink =
            test_sink_new::<()>("inflight", None).expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let entered_filter = Arc::clone(&entered);
        let release_filter = Arc::clone(&release_rx);
        let entry = SinkEntry::new(
            "inflight",
            CountingSubscriber {
                count: Arc::new(AtomicUsize::new(0)),
            },
        )
        .retry(RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::from_millis(1),
        })
        .expect("valid retry policy")
        .filter(move |_event: &()| {
            // A blocking filter keeps the snapshot alive while the entry is
            // removed from the registry.
            entered_filter.notify_one();
            let _ = release_filter.lock().unwrap().recv();
            true
        });
        sink.add_entry(entry).expect("valid entry");

        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("filter must observe the in-flight event");

        let removed = sink.remove_entry("inflight").expect("registered");
        assert_eq!(removed.id, "inflight");
        assert_eq!(
            removed.retry_policy(),
            RetryPolicy::AtMost {
                max: 1,
                backoff: Duration::from_millis(1),
            }
        );
        assert_eq!(sink.len(), 0);

        release_tx.send(()).expect("release the filter");
        // The dispatcher still owns the snapshot, but the removed entry is
        // detached: the event is skipped without dirtying the sink.
        assert!(
            sink.shutdown(Instant::now() + Duration::from_secs(2)).await,
            "intentional removal must not mark the sink unclean"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_clear_while_snapshot_in_flight_remains_clean() {
        let mut sink =
            test_sink_new::<()>("clear-inflight", None).expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let entered_filter = Arc::clone(&entered);
        let release_filter = Arc::clone(&release_rx);
        let entry = SinkEntry::new(
            "inflight",
            CountingSubscriber {
                count: Arc::new(AtomicUsize::new(0)),
            },
        )
        .filter(move |_event: &()| {
            entered_filter.notify_one();
            let _ = release_filter.lock().unwrap().recv();
            true
        });
        sink.add_entry(entry).expect("valid entry");

        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("filter must observe the in-flight event");

        sink.clear();
        assert_eq!(sink.len(), 0);
        release_tx.send(()).expect("release the filter");
        assert!(
            sink.shutdown(Instant::now() + Duration::from_secs(2)).await,
            "cleared entry must not mark the sink unclean"
        );
    }

    #[tokio::test]
    async fn test_external_entry_mutation_does_not_change_registration() {
        let mut sink = test_sink_new::<()>("owned", None).expect("valid sink");
        let entry = SinkEntry::new(
            "registered",
            CountingSubscriber {
                count: Arc::new(AtomicUsize::new(0)),
            },
        );
        let mut external = entry.clone();
        sink.add_entry(entry).expect("valid entry");
        external.id = "external".to_owned();

        assert_eq!(sink.len(), 1);
        assert!(sink.remove_entry("external").is_none());
        let removed = sink.remove_entry("registered").expect("registered");
        assert_eq!(removed.id, "registered");
    }
    #[tokio::test]
    async fn test_concurrent_shutdown_waiters_share_completion() {
        let sink =
            test_sink_new::<()>("concurrent_shutdown", None).expect("sink");
        let release = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(AtomicUsize::new(0));
        sink.add(
            "gate",
            GateSubscriber {
                active: Arc::new(AtomicUsize::new(0)),
                max_active: Arc::new(AtomicUsize::new(0)),
                started: Arc::clone(&started),
                done: Arc::new(AtomicUsize::new(0)),
                release: Arc::clone(&release),
            },
        )
        .expect("gate subscriber");

        sink.send(Arc::new(()));
        let start_deadline = Instant::now() + Duration::from_secs(1);
        while started.load(Ordering::SeqCst) == 0 {
            assert!(
                Instant::now() < start_deadline,
                "subscriber never started"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let deadline = Instant::now() + Duration::from_secs(2);
        let first = {
            let sink = sink.clone();
            tokio::spawn(async move { sink.shutdown(deadline).await })
        };
        tokio::task::yield_now().await;

        let mut waiters = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let sink = sink.clone();
            waiters.spawn(async move { sink.shutdown(deadline).await });
        }

        release.notify_one();
        let first = tokio::time::timeout(Duration::from_secs(2), first)
            .await
            .expect("first shutdown must finish")
            .expect("first shutdown task");
        assert!(first);
        while let Some(outcome) = waiters.join_next().await {
            assert!(
                outcome.expect("shutdown waiter task"),
                "concurrent shutdown must share the clean result"
            );
        }
    }

    struct ReleaseAllSubscriber {
        started: Arc<AtomicUsize>,
        release: Arc<tokio::sync::Notify>,
        open: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl Subscriber<()> for ReleaseAllSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.started.fetch_add(1, Ordering::SeqCst);
            if !self.open.load(Ordering::SeqCst) {
                self.release.notified().await;
                self.open.store(true, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_shutdown_reports_late_pump_drop() {
        let sink = test_sink_with_buffer::<()>("drop", None, 1).expect("sink");
        let release = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(AtomicUsize::new(0));
        let open = Arc::new(std::sync::atomic::AtomicBool::new(false));
        sink.add(
            "gate",
            ReleaseAllSubscriber {
                started: Arc::clone(&started),
                release: Arc::clone(&release),
                open,
            },
        )
        .expect("gate subscriber");
        sink.send(Arc::new(()));
        let start_deadline = Instant::now() + Duration::from_secs(1);
        while started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < start_deadline);
            tokio::task::yield_now().await;
        }

        let deadline = Instant::now() + Duration::from_secs(1);
        while sink.inner.clean.load(Ordering::SeqCst)
            && Instant::now() < deadline
        {
            sink.send(Arc::new(()));
            tokio::task::yield_now().await;
        }
        assert!(
            !sink.inner.clean.load(Ordering::SeqCst),
            "a dispatcher-accepted event dropped at the pump must mark the sink dirty"
        );

        release.notify_one();
        let shutdown_deadline = Instant::now() + Duration::from_secs(2);
        assert!(!sink.shutdown(shutdown_deadline).await);
    }

    #[tokio::test]
    async fn test_add_after_shutdown_is_rejected() {
        let sink = test_sink_new::<()>("test", None).expect("valid sink");
        let deadline = Instant::now() + Duration::from_secs(1);
        assert!(sink.shutdown(deadline).await);
        assert!(matches!(
            sink.add(
                "late",
                CountingSubscriber {
                    count: Arc::new(AtomicUsize::new(0)),
                }
            ),
            Err(Error::ActorStopped)
        ));
    }

    struct PanicOnceSubscriber {
        attempts: Arc<AtomicUsize>,
        succeeded: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Subscriber<()> for PanicOnceSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                panic!("subscriber panic");
            }
            self.succeeded.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_subscriber_panic_is_retried() {
        let sink = test_sink_new::<()>("panic", None).expect("valid sink");
        let attempts = Arc::new(AtomicUsize::new(0));
        let succeeded = Arc::new(AtomicUsize::new(0));
        let entry = SinkEntry::new(
            "panic-once",
            PanicOnceSubscriber {
                attempts: Arc::clone(&attempts),
                succeeded: Arc::clone(&succeeded),
            },
        )
        .retry(RetryPolicy::AtMost {
            max: 2,
            backoff: Duration::from_millis(1),
        })
        .expect("valid retry policy");
        sink.add_entry(entry).expect("valid entry");
        sink.send(Arc::new(()));

        let deadline = Instant::now() + Duration::from_secs(2);
        while succeeded.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "panic was never retried");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    struct PermanentErrorSubscriber;

    #[async_trait]
    impl Subscriber<()> for PermanentErrorSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            Err(Error::Functional {
                description: "permanent subscriber failure".to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn test_permanent_subscriber_error_makes_shutdown_unclean() {
        let sink = test_sink_new::<()>("permanent_error", None).expect("sink");
        sink.add("failing", PermanentErrorSubscriber)
            .expect("subscriber registration must succeed");
        sink.send(Arc::new(()));

        assert!(
            !sink.shutdown(Instant::now() + Duration::from_secs(2)).await,
            "a definitive delivery error must make shutdown unclean"
        );
    }

    struct PermanentPanicSubscriber;

    #[async_trait]
    impl Subscriber<()> for PermanentPanicSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            panic!("permanent subscriber panic");
        }
    }

    #[tokio::test]
    async fn test_permanent_subscriber_panic_makes_shutdown_unclean() {
        let sink = test_sink_new::<()>("permanent_panic", None).expect("sink");
        sink.add("panicking", PermanentPanicSubscriber)
            .expect("subscriber registration must succeed");
        sink.send(Arc::new(()));

        assert!(
            !sink.shutdown(Instant::now() + Duration::from_secs(2)).await,
            "a definitive delivery panic must make shutdown unclean"
        );
    }

    struct BlockingSubscriber {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Subscriber<()> for BlockingSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_limit_increase_wakes_existing_waiters() {
        let sink = test_sink_new::<()>("limit", Some(1)).expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        sink.add(
            "blocking",
            BlockingSubscriber {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .expect("valid subscriber");
        let count = Arc::new(AtomicUsize::new(0));
        sink.add(
            "counter",
            CountingSubscriber {
                count: Arc::clone(&count),
            },
        )
        .expect("valid subscriber");

        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("blocking subscriber must start");
        // The blocking subscriber holds the only permit, so the counter pump
        // cannot have run yet; no timing window is needed.
        assert_eq!(count.load(Ordering::SeqCst), 0);

        sink.set_max_concurrent(2).expect("valid limit");
        tokio::time::timeout(Duration::from_secs(2), async {
            while count.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(
            "increasing the limit must wake waiters without losing the event",
        );
        release.notify_one();
    }

    #[tokio::test]
    async fn test_dropped_sink_is_not_kept_alive_by_blocked_pump() {
        let sink = test_sink_new::<()>("weak", None).expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        sink.add(
            "blocking",
            BlockingSubscriber {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .expect("valid subscriber");
        let weak = Arc::downgrade(&sink.inner);
        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("pump must start");

        drop(sink);
        tokio::time::timeout(Duration::from_secs(2), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a blocked pump must not keep SinkInner alive");
        release.notify_one();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_dropped_sink_is_not_kept_alive_by_blocked_filter() {
        let sink =
            test_sink_new::<()>("weak_filter", None).expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let entered_filter = Arc::clone(&entered);
        let release_filter = Arc::clone(&release_rx);
        let deliveries = Arc::new(AtomicUsize::new(0));
        let subscriber = CountingSubscriber {
            count: Arc::clone(&deliveries),
        };
        sink.add_entry(SinkEntry::new("blocking-filter", subscriber).filter(
            move |_| {
                entered_filter.notify_one();
                let _ = release_filter.lock().unwrap().recv();
                true
            },
        ))
        .expect("valid subscriber");
        let weak = Arc::downgrade(&sink.inner);
        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("dispatcher must enter the filter");

        // The snapshot is already inside the filter. Keep only task handles
        // and channel endpoints: none of them owns SinkInner.
        let dispatcher = sink
            .inner
            .worker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("dispatcher handle must be present");
        let pumps: Vec<ActiveSub<()>> = sink
            .inner
            .entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        drop(sink);

        let dropped_while_blocked =
            tokio::time::timeout(Duration::from_secs(2), async {
                while weak.upgrade().is_some() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok();
        release_tx
            .send(())
            .expect("filter release must be accepted");
        assert!(
            dropped_while_blocked,
            "a blocked filter must not keep SinkInner alive"
        );

        tokio::time::timeout(Duration::from_secs(2), dispatcher)
            .await
            .expect("dispatcher must terminate after filter release")
            .expect("dispatcher must not panic");
        for active in pumps {
            let ActiveSub { delivery, handle } = active;
            delivery.close_sender();
            tokio::time::timeout(Duration::from_secs(2), handle)
                .await
                .expect("subscriber pump must terminate after filter release")
                .expect("subscriber pump must not panic");
        }
        assert_eq!(deliveries.load(Ordering::SeqCst), 1);
        assert_eq!(weak.strong_count(), 0);
        assert!(weak.upgrade().is_none());
    }

    struct DropFlag {
        dropped: Arc<AtomicBool>,
        notify: Arc<tokio::sync::Notify>,
    }

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
            self.notify.notify_waiters();
        }
    }

    async fn wait_dropped(
        dropped: &Arc<AtomicBool>,
        notify: &Arc<tokio::sync::Notify>,
    ) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = notify.notified();
                if dropped.load(Ordering::SeqCst) {
                    break;
                }
                notified.await;
            }
        })
        .await
        .expect("subscriber must be dropped after cancellation");
    }

    struct BlockingDropSubscriber {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        _flag: DropFlag,
    }

    #[async_trait]
    impl Subscriber<()> for BlockingDropSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_cancelled_shutdown_cleans_entries_and_aborts_pumps() {
        let sink =
            test_sink_new::<()>("cancelled_shutdown", None).expect("sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_notify = Arc::new(tokio::sync::Notify::new());
        sink.add(
            "blocking",
            BlockingDropSubscriber {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                _flag: DropFlag {
                    dropped: Arc::clone(&dropped),
                    notify: Arc::clone(&dropped_notify),
                },
            },
        )
        .expect("subscriber");
        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("pump must start");

        let cancelled = tokio::time::timeout(
            Duration::from_millis(20),
            sink.shutdown(Instant::now() + Duration::from_secs(5)),
        )
        .await;
        assert!(cancelled.is_err(), "pump should still be blocked");

        assert!(sink.is_empty(), "entries must be drained immediately");
        assert!(
            sink.inner.sender.lock().unwrap().is_none(),
            "dispatcher sender must be released"
        );
        assert!(
            sink.inner.worker.lock().unwrap().is_none(),
            "dispatcher handle must be taken"
        );
        assert_eq!(sink.inner.state.load(Ordering::SeqCst), SINK_CLOSED);
        wait_dropped(&dropped, &dropped_notify).await;

        let second = tokio::time::timeout(
            Duration::from_millis(200),
            sink.shutdown(Instant::now() + Duration::from_millis(20)),
        )
        .await
        .expect("repeated shutdown must be bounded");
        assert!(!second);
        release.notify_waiters();
    }

    struct ReleaseBlockingFilter(Option<std::sync::mpsc::Sender<()>>);

    impl Drop for ReleaseBlockingFilter {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_shutdown_deadline_bounds_synchronous_blocking_filter() {
        let sink = test_sink_new::<()>("blocking_filter_deadline", None)
            .expect("sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let entered_filter = Arc::clone(&entered);
        let release_filter = Arc::clone(&release_rx);
        sink.add_entry(
            SinkEntry::new(
                "blocking-filter",
                CountingSubscriber {
                    count: Arc::new(AtomicUsize::new(0)),
                },
            )
            .filter(move |_| {
                entered_filter.notify_one();
                let _ = release_filter.lock().unwrap().recv();
                true
            }),
        )
        .expect("entry");
        let release_guard = ReleaseBlockingFilter(Some(release_tx));
        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("filter must block");

        let started = Instant::now();
        let clean = tokio::time::timeout(
            Duration::from_millis(500),
            sink.shutdown(Instant::now() + Duration::from_millis(20)),
        )
        .await
        .expect("shutdown must return at its deadline even if filter blocks");
        assert!(!clean);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "shutdown exceeded its guarded deadline"
        );
        drop(release_guard);
        tokio::task::yield_now().await;
    }

    #[derive(Clone, Default)]
    struct CaptureWriter {
        buffer: Arc<std::sync::Mutex<Vec<u8>>>,
    }

    impl std::io::Write for CaptureWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.buffer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureWriter {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl CaptureWriter {
        fn lines(&self) -> Vec<String> {
            let bytes = self
                .buffer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            String::from_utf8_lossy(&bytes)
                .lines()
                .map(str::to_owned)
                .collect()
        }
    }

    fn capture_dispatch() -> (CaptureWriter, tracing::Dispatch) {
        let writer = CaptureWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        (writer, tracing::Dispatch::new(subscriber))
    }

    struct CountingFailSub {
        attempts: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Subscriber<()> for CountingFailSub {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Err(Error::Functional {
                description: "aggregated failure".to_owned(),
            })
        }
    }

    struct CountingPanicSub {
        attempts: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Subscriber<()> for CountingPanicSub {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            panic!("aggregated panic");
        }
    }

    struct RecoveringPanicSub {
        attempts: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Subscriber<()> for RecoveringPanicSub {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            if attempt.is_multiple_of(2) {
                panic!("recovered panic");
            }
            Ok(())
        }
    }

    async fn wait_attempts(attempts: &Arc<AtomicUsize>, target: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while attempts.load(Ordering::SeqCst) < target {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriber attempts did not reach the target");
    }

    async fn wait_started(started: &Arc<AtomicUsize>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while started.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriber did not start");
    }

    fn window_summaries(lines: &[String]) -> Vec<&String> {
        lines
            .iter()
            .filter(|line| line.contains("Sink log window summary"))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_window_totals_and_flush() {
        let (writer, dispatch) = capture_dispatch();
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink = test_sink_new::<()>("logs", Some(1)).expect("valid sink");
        sink.add(
            "failing",
            CountingFailSub {
                attempts: Arc::clone(&attempts),
            },
        )
        .expect("subscriber registration");

        for _ in 0..5 {
            sink.send(Arc::new(()));
        }
        wait_attempts(&attempts, 5).await;

        let lines = writer.lines();
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber failed"))
                .count(),
            1,
            "only the first occurrence is logged immediately"
        );
        assert!(window_summaries(&lines).is_empty(), "window is still open");

        tokio::time::advance(Duration::from_secs(1)).await;
        sink.send(Arc::new(()));
        wait_attempts(&attempts, 6).await;

        let lines = writer.lines();
        let summaries = window_summaries(&lines);
        assert_eq!(summaries.len(), 1, "one summary per category");
        assert!(summaries[0].contains("category=delivery_failure"));
        assert!(summaries[0].contains("subscriber=failing"));
        assert!(summaries[0].contains("total=5"));
        assert!(summaries[0].contains("suppressed=4"));
        assert!(summaries[0].contains("first_reason=aggregated failure"));
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber failed"))
                .count(),
            2,
            "the first event of the new window logs immediately"
        );

        assert!(
            !sink.shutdown(Instant::now() + Duration::from_secs(2)).await,
            "delivery failures make shutdown unclean"
        );
        let lines = writer.lines();
        let summaries = window_summaries(&lines);
        assert_eq!(summaries.len(), 1, "a single occurrence needs no summary");
        let line_count = lines.len();

        assert!(!sink.shutdown(Instant::now() + Duration::from_secs(2)).await);
        assert_eq!(
            writer.lines().len(),
            line_count,
            "a repeated shutdown must not duplicate the flushed summary"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_per_subscriber_breakdown() {
        let (writer, dispatch) = capture_dispatch();
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink =
            test_sink_new::<()>("breakdown", Some(1)).expect("valid sink");
        for id in ["first", "second"] {
            sink.add(
                id,
                CountingFailSub {
                    attempts: Arc::clone(&attempts),
                },
            )
            .expect("subscriber registration");
        }

        for _ in 0..3 {
            sink.send(Arc::new(()));
        }
        wait_attempts(&attempts, 6).await;

        let _ = sink.shutdown(Instant::now() + Duration::from_secs(2)).await;
        let lines = writer.lines();
        let summaries = window_summaries(&lines);
        assert_eq!(summaries.len(), 2);
        for id in ["first", "second"] {
            let summary = summaries
                .iter()
                .find(|summary| summary.contains(&format!("subscriber={id}")))
                .expect("summary for each subscriber");
            assert!(summary.contains("total=3"));
            assert!(summary.contains("suppressed=2"));
        }
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber failed"))
                .count(),
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_many_subscribers() {
        let (writer, dispatch) = capture_dispatch();
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink = test_sink_new::<()>("many", None).expect("valid sink");
        for index in 0..1_000 {
            sink.add(
                format!("sub-{index}"),
                CountingFailSub {
                    attempts: Arc::clone(&attempts),
                },
            )
            .expect("subscriber registration");
        }

        for _ in 0..3 {
            sink.send(Arc::new(()));
        }
        wait_attempts(&attempts, 3_000).await;
        let _ = sink.shutdown(Instant::now() + Duration::from_secs(5)).await;

        let lines = writer.lines();
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber failed"))
                .count(),
            1_000,
            "one immediate line per subscriber"
        );
        let summaries = window_summaries(&lines);
        assert_eq!(summaries.len(), 1_000);
        assert!(summaries.iter().all(|summary| {
            summary.contains("total=3") && summary.contains("suppressed=2")
        }));
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_panic_category() {
        let (writer, dispatch) = capture_dispatch();
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink =
            test_sink_new::<()>("panic_logs", Some(1)).expect("valid sink");
        sink.add(
            "panicking",
            CountingPanicSub {
                attempts: Arc::clone(&attempts),
            },
        )
        .expect("subscriber registration");

        for _ in 0..4 {
            sink.send(Arc::new(()));
        }
        wait_attempts(&attempts, 4).await;
        let _ = sink.shutdown(Instant::now() + Duration::from_secs(2)).await;

        let lines = writer.lines();
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber panicked"))
                .count(),
            1
        );
        let summaries = window_summaries(&lines);
        assert_eq!(summaries.len(), 1);
        assert!(summaries[0].contains("category=panic"));
        assert!(summaries[0].contains("total=4"));
        assert!(summaries[0].contains("suppressed=3"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_window_frequency_options() {
        let mut emitted = Vec::new();
        for window in [
            Duration::from_millis(100),
            Duration::from_secs(1),
            Duration::from_secs(10),
        ] {
            let limiter = SinkLogLimiter::new(window);
            let mut first_lines = 0usize;
            let mut summaries = 0usize;
            for _ in 0..=100 {
                for _ in 0..10 {
                    let decision = limiter.record(
                        Some("sub"),
                        LogCategory::QueueFull,
                        &"drop",
                    );
                    first_lines += usize::from(decision.first);
                    summaries += decision.summaries.len();
                }
                tokio::time::advance(Duration::from_millis(50)).await;
            }
            summaries += limiter.flush().len();
            assert_eq!(
                first_lines, summaries,
                "each window emits one first line and one flushed summary"
            );
            emitted.push((window, summaries));
        }

        assert_eq!(
            emitted.iter().map(|(_, count)| *count).collect::<Vec<_>>(),
            vec![51, 6, 1],
            "window frequencies over five seconds: {emitted:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_single_occurrence_has_no_summary() {
        let limiter = SinkLogLimiter::new(Duration::from_secs(1));
        let decision = limiter.record(
            Some("sub"),
            LogCategory::DeliveryFailure,
            &"one failure",
        );
        assert!(decision.first);
        assert!(decision.summaries.is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            limiter.flush().is_empty(),
            "a category seen once must not produce a redundant summary"
        );
    }

    #[tokio::test]
    async fn test_sink_log_limiter_removes_subscriber_state_on_remove_and_clear()
     {
        let mut sink =
            test_sink_new::<()>("limiter-remove", None).expect("valid sink");
        for id in ["removed", "kept"] {
            sink.add(
                id,
                CountingSubscriber {
                    count: Arc::new(AtomicUsize::new(0)),
                },
            )
            .expect("subscriber registration");
            let _ = sink.inner.limiter.record(
                Some(id),
                LogCategory::QueueClosed,
                &"closed",
            );
        }
        {
            let state = sink.inner.limiter.state.lock().unwrap();
            assert!(state.subscribers.contains_key("removed"));
            assert!(state.subscribers.contains_key("kept"));
        }

        sink.remove_entry("removed").expect("entry exists");
        {
            let state = sink.inner.limiter.state.lock().unwrap();
            assert!(
                !state.subscribers.contains_key("removed"),
                "removed subscriber must not stay in the log limiter"
            );
            assert!(
                state.subscribers.contains_key("kept"),
                "other subscribers must keep their diagnostics"
            );
        }

        sink.clear();
        assert!(
            sink.inner
                .limiter
                .state
                .lock()
                .unwrap()
                .subscribers
                .is_empty(),
            "clear must remove every subscriber from the log limiter"
        );
    }

    #[tokio::test]
    async fn test_sink_log_limiter_drains_hashmap_capacity() {
        let limiter = SinkLogLimiter::new(Duration::from_secs(1));
        for index in 0..512 {
            let id = format!("sub-{index}");
            let _ = limiter.record(
                Some(&id),
                LogCategory::QueueFull,
                &"queue full",
            );
        }
        assert!(
            limiter.state.lock().unwrap().subscribers.capacity() >= 512,
            "realistic burst should allocate substantial capacity"
        );
        let _ = limiter.flush();
        let state = limiter.state.lock().unwrap();
        assert!(state.subscribers.is_empty());
        assert_eq!(
            state.subscribers.capacity(),
            0,
            "draining must release the peak hashmap capacity"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_queue_full_summary() {
        let (writer, dispatch) = capture_dispatch();
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let sink = test_sink_with_buffer::<()>("queue_logs", Some(1), 1)
            .expect("valid sink");
        let release = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(AtomicUsize::new(0));
        let open = Arc::new(AtomicBool::new(false));
        sink.add(
            "gate",
            ReleaseAllSubscriber {
                started: Arc::clone(&started),
                release: Arc::clone(&release),
                open,
            },
        )
        .expect("valid subscriber");

        for _ in 0..32 {
            sink.send(Arc::new(()));
        }
        wait_started(&started).await;
        release.notify_one();
        let _ = sink.shutdown(Instant::now() + Duration::from_secs(2)).await;

        let lines = writer.lines();
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Sink buffer full"))
                .count(),
            1,
            "dispatcher drop logs only its first occurrence"
        );
        assert!(
            lines
                .iter()
                .filter(|line| {
                    line.contains("Subscriber queue full, event dropped")
                })
                .count()
                <= 1
        );
        let summaries = window_summaries(&lines);
        assert!(!summaries.is_empty());
        for summary in &summaries {
            assert!(summary.contains("category=queue_full"));
            let total = summary
                .split_whitespace()
                .find_map(|field| field.strip_prefix("total="))
                .and_then(|value| value.parse::<u64>().ok())
                .expect("total field");
            let suppressed = summary
                .split_whitespace()
                .find_map(|field| field.strip_prefix("suppressed="))
                .and_then(|value| value.parse::<u64>().ok())
                .expect("suppressed field");
            assert_eq!(suppressed + 1, total);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_retry_category() {
        let (writer, dispatch) = capture_dispatch();
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink =
            test_sink_new::<()>("retry_logs", Some(1)).expect("valid sink");
        let entry = SinkEntry::new(
            "retrying",
            CountingFailSub {
                attempts: Arc::clone(&attempts),
            },
        )
        .retry(RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::from_millis(1),
        })
        .expect("valid retry policy");
        sink.add_entry(entry).expect("valid entry");

        for _ in 0..3 {
            sink.send(Arc::new(()));
        }
        for _ in 0..100 {
            if attempts.load(Ordering::SeqCst) >= 6 {
                break;
            }
            tokio::time::advance(Duration::from_millis(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 6);
        let _ = sink.shutdown(Instant::now() + Duration::from_secs(2)).await;

        let lines = writer.lines();
        let summaries = window_summaries(&lines);
        let retry = summaries
            .iter()
            .find(|summary| summary.contains("category=retry"))
            .expect("retry summary");
        let failed = summaries
            .iter()
            .find(|summary| summary.contains("category=delivery_failure"))
            .expect("failure summary");
        assert!(retry.contains("total=3"));
        assert!(retry.contains("suppressed=2"));
        assert!(failed.contains("total=3"));
        assert!(failed.contains("suppressed=2"));
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber failed, retrying"))
                .count(),
            1
        );
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("Subscriber exhausted retries"))
                .count(),
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_sink_log_limiter_panic_retry_respects_level_filter() {
        let writer = CaptureWriter::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer.clone())
            .with_ansi(false)
            .without_time()
            .with_max_level(tracing::level_filters::LevelFilter::ERROR)
            .finish();
        let dispatch = tracing::Dispatch::new(subscriber);
        let _guard = tracing::dispatcher::set_default(&dispatch);
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink = test_sink_new::<()>("panic_retry_filter", Some(1))
            .expect("valid sink");
        let entry = SinkEntry::new(
            "recovering",
            RecoveringPanicSub {
                attempts: Arc::clone(&attempts),
            },
        )
        .retry(RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::from_millis(1),
        })
        .expect("valid retry policy");
        sink.add_entry(entry).expect("valid entry");

        for _ in 0..3 {
            sink.send(Arc::new(()));
        }
        for _ in 0..100 {
            if attempts.load(Ordering::SeqCst) >= 6 {
                break;
            }
            tokio::time::advance(Duration::from_millis(1)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 6);
        assert!(sink.shutdown(Instant::now() + Duration::from_secs(2)).await);
        assert!(
            writer.lines().is_empty(),
            "WARN retries must not produce ERROR summaries: {:?}",
            writer.lines()
        );
    }

    struct PendingDropSubscriber {
        entered: Arc<tokio::sync::Notify>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    struct FutureDropFlag(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for FutureDropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl Subscriber<()> for PendingDropSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            let _guard = FutureDropFlag(Arc::clone(&self.dropped));
            self.entered.notify_one();
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_dropping_sink_aborts_blocked_pump_future() {
        let sink = test_sink_new::<()>("drop_abort", None).expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        sink.add(
            "pending",
            PendingDropSubscriber {
                entered: Arc::clone(&entered),
                dropped: Arc::clone(&dropped),
            },
        )
        .expect("valid subscriber");
        let weak = Arc::downgrade(&sink.inner);
        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("pump must enter notify");
        drop(sink);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !dropped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("aborted pump future must drop its pending future guard");
        assert!(weak.upgrade().is_none());
    }
}

#[cfg(all(test, feature = "prometheus"))]
mod prometheus_tests {
    use super::*;
    use crate::ActorPath;
    use crate::metrics::{ActorMetrics, SinkDropLabels, SinkLabels};
    use async_trait::async_trait;
    use std::sync::Arc;

    struct FailingSubscriber;

    struct NoopSubscriber;

    #[async_trait]
    impl Subscriber<()> for NoopSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            Ok(())
        }
    }

    #[async_trait]
    impl Subscriber<()> for FailingSubscriber {
        async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
            Err(Error::Functional {
                description: "intentional failure".to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn test_sink_events_dropped_metric() {
        let metrics = Arc::new(ActorMetrics::new());
        let sink = Sink::with_buffer_and_metrics(
            "full",
            None,
            2,
            ActorPath::from("/user/test"),
            Arc::from("TestSink"),
            false,
            Some(Arc::clone(&metrics)),
        )
        .expect("valid sink");

        // Flood the channel before the worker task is scheduled.
        for _ in 0..10 {
            sink.send(Arc::new(()));
        }

        let dropped = metrics
            .sink_events_dropped_total
            .get_or_create(&SinkDropLabels {
                scope: Arc::from("user"),
                actor_type: Arc::from("TestSink"),
                sink_name: "full".to_owned(),
                reason: "buffer_full",
            })
            .get();
        assert!(dropped > 0, "expected some events to be dropped");
    }

    #[tokio::test]
    async fn test_sink_delivery_failures_metric() {
        let metrics = Arc::new(ActorMetrics::new());
        let sink = Sink::new_with_metrics(
            "fail",
            None,
            ActorPath::from("/user/test"),
            Arc::from("TestSink"),
            false,
            Some(Arc::clone(&metrics)),
        )
        .expect("valid sink");

        sink.add("failing", FailingSubscriber)
            .expect("subscriber registration must succeed");
        sink.send(Arc::new(()));

        // Poll the metric instead of a fixed sleep.
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let count = metrics
                .sink_delivery_failures_total
                .get_or_create(&SinkLabels {
                    scope: Arc::from("user"),
                    actor_type: Arc::from("TestSink"),
                    sink_name: "fail".to_owned(),
                })
                .get();
            if count == 1 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "delivery failure was never recorded"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_remove_entry_while_snapshot_in_flight_does_not_count_closed()
    {
        let metrics = Arc::new(ActorMetrics::new());
        let mut sink = Sink::with_buffer_and_metrics(
            "removed-inflight",
            None,
            16,
            ActorPath::from("/user/test"),
            Arc::from("TestSink"),
            true,
            Some(Arc::clone(&metrics)),
        )
        .expect("valid sink");
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let entered_filter = Arc::clone(&entered);
        let release_filter = Arc::clone(&release_rx);
        let entry = SinkEntry::new("inflight", NoopSubscriber).filter(
            move |_event: &()| {
                entered_filter.notify_one();
                let _ = release_filter.lock().unwrap().recv();
                true
            },
        );
        sink.add_entry(entry).expect("valid entry");
        sink.send(Arc::new(()));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("filter must observe the in-flight event");

        sink.remove_entry("inflight").expect("registered");
        release_tx.send(()).expect("release filter");
        assert!(
            sink.shutdown(Instant::now() + Duration::from_secs(2)).await,
            "intentional removal must not dirty the sink"
        );

        let aggregate = metrics
            .sink_events_dropped_total
            .get_or_create(&SinkDropLabels {
                scope: Arc::from("user"),
                actor_type: Arc::from("TestSink"),
                sink_name: "removed-inflight".to_owned(),
                reason: "closed",
            })
            .get();
        let detail = metrics
            .sink_events_dropped_detail_total
            .get_or_create(&SinkDropDetailLabels {
                path: "/user/test".to_owned(),
                sink_name: "removed-inflight".to_owned(),
                reason: "closed",
            })
            .get();
        assert_eq!(aggregate, 0, "removed entry must not count closed drops");
        assert_eq!(detail, 0, "removed entry must not count closed detail");
    }

    #[tokio::test]
    async fn test_sink_detail_counters_recorded_when_opted_in() {
        use crate::metrics::SinkDetailLabels;

        let metrics = Arc::new(ActorMetrics::new());
        let sink = Sink::new_with_metrics(
            "detail",
            None,
            ActorPath::from("/user/test"),
            Arc::from("TestSink"),
            true,
            Some(Arc::clone(&metrics)),
        )
        .expect("valid sink");
        sink.add("failing", FailingSubscriber)
            .expect("subscriber registration must succeed");

        sink.send(Arc::new(()));

        // The opt-in detail series must appear; aggregate delivery
        // failures are covered by the sibling test above.
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let count = metrics
                .sink_delivery_failures_detail_total
                .get_or_create(&SinkDetailLabels {
                    path: "/user/test".to_owned(),
                    sink_name: "detail".to_owned(),
                })
                .get();
            if count == 1 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "detail delivery failure was never recorded"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}
