//! Timers scheduled by an actor.
//!
//! Each actor has a single `TimerScheduler` task that manages a heap of
//! deadlines. This keeps the cost of many timers per actor low compared to
//! spawning one task per timer.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error};

use crate::{
    Actor, ActorPath, Error, Handler, SystemRef, instance::ActorInstanceId,
};

#[cfg(test)]
type TestDeliveryPause = Arc<Mutex<Option<(Arc<Notify>, Arc<Notify>)>>>;

/// Maximum delay/period allowed for actor timers (365 days).
const MAX_TIMER_DELAY: Duration = Duration::from_secs(365 * 24 * 60 * 60);

fn validate_timer_delay(delay: Duration, component: &str) -> Result<(), Error> {
    if delay > MAX_TIMER_DELAY {
        return Err(Error::InvalidConfiguration {
            component: component.to_owned(),
            reason: format!("delay cannot exceed {:?}", MAX_TIMER_DELAY),
        });
    }
    Ok(())
}

fn validate_timer_period(
    period: Duration,
    component: &str,
) -> Result<(), Error> {
    if period.is_zero() {
        return Err(Error::InvalidConfiguration {
            component: component.to_owned(),
            reason: "period must be greater than zero".to_owned(),
        });
    }
    if period > MAX_TIMER_DELAY {
        return Err(Error::InvalidConfiguration {
            component: component.to_owned(),
            reason: format!("period cannot exceed {:?}", MAX_TIMER_DELAY),
        });
    }
    Ok(())
}

/// Opaque identifier returned by `ActorContext::schedule_once` and
/// `ActorContext::schedule`. It can be passed to
/// `ActorContext::cancel_timer` to abort a pending timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimerKey(u64);

impl TimerKey {
    pub(crate) const fn new(id: u64) -> Self {
        Self(id)
    }
}

struct TimerEntry<A: Actor + Handler<A>> {
    deadline: Instant,
    key: TimerKey,
    msg: A::Message,
    period: Option<Duration>,
    /// Generation used to discard timers created before a `cancel_all` call.
    epoch: u64,
}

impl<A: Actor + Handler<A>> PartialEq for TimerEntry<A> {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline
    }
}

impl<A: Actor + Handler<A>> Eq for TimerEntry<A> {}

impl<A: Actor + Handler<A>> PartialOrd for TimerEntry<A> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<A: Actor + Handler<A>> Ord for TimerEntry<A> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse so the earliest deadline becomes the highest priority in a
        // `BinaryHeap` (which is a max-heap by default).
        other.deadline.cmp(&self.deadline)
    }
}

/// Scheduler for an actor's timers.
///
/// A single background task sleeps until the nearest deadline and fires all
/// expired timers. The scheduler is cloneable so it can be shared between the
/// `ActorRunner` and the `ActorContext`.
pub struct TimerScheduler<A: Actor + Handler<A>> {
    system: SystemRef,
    path: ActorPath,
    instance: ActorInstanceId,
    running: Arc<AtomicBool>,
    accepting: Arc<AtomicBool>,
    epoch: Arc<AtomicU64>,
    next_id: Arc<AtomicU64>,
    max_timers: usize,
    has_task: Arc<AtomicBool>,
    heap: Arc<Mutex<BinaryHeap<TimerEntry<A>>>>,
    cancelled: Arc<Mutex<HashSet<TimerKey>>>,
    /// Keys that still own a slot. Cancelled entries stop counting
    /// immediately even though their heap node is removed lazily.
    active: Arc<Mutex<HashSet<TimerKey>>>,
    notify: Arc<Notify>,
    stopped: Arc<Notify>,
    task: Arc<Mutex<Option<JoinHandle<()>>>>,
    epoch_cancel: Arc<Mutex<CancellationToken>>,
    key_cancels: Arc<Mutex<HashMap<TimerKey, CancellationToken>>>,
    #[cfg(test)]
    test_delivery_pause: TestDeliveryPause,
}

impl<A: Actor + Handler<A>> Clone for TimerScheduler<A> {
    fn clone(&self) -> Self {
        Self {
            system: self.system.clone(),
            path: self.path.clone(),
            instance: self.instance,
            running: Arc::clone(&self.running),
            accepting: Arc::clone(&self.accepting),
            epoch: Arc::clone(&self.epoch),
            next_id: Arc::clone(&self.next_id),
            max_timers: self.max_timers,
            has_task: Arc::clone(&self.has_task),
            heap: Arc::clone(&self.heap),
            cancelled: Arc::clone(&self.cancelled),
            active: Arc::clone(&self.active),
            notify: Arc::clone(&self.notify),
            stopped: Arc::clone(&self.stopped),
            task: Arc::clone(&self.task),
            epoch_cancel: Arc::clone(&self.epoch_cancel),
            key_cancels: Arc::clone(&self.key_cancels),
            #[cfg(test)]
            test_delivery_pause: Arc::clone(&self.test_delivery_pause),
        }
    }
}

impl<A: Actor + Handler<A>> TimerScheduler<A> {
    /// Creates a new scheduler. The background task is started lazily on the
    /// first scheduled timer, so actors that never use timers do not pay the
    /// cost of an extra Tokio task.
    pub fn new(
        system: SystemRef,
        path: ActorPath,
        instance: ActorInstanceId,
        max_timers: usize,
    ) -> Self {
        // Internal invariant: the runner validates `Actor::max_timers`
        // before constructing; this type is not nameable outside the crate.
        debug_assert!(
            max_timers > 0,
            "TimerScheduler requires max_timers >= 1"
        );
        let running = Arc::new(AtomicBool::new(true));
        let accepting = Arc::new(AtomicBool::new(false));
        let epoch = Arc::new(AtomicU64::new(0));
        let next_id = Arc::new(AtomicU64::new(1));
        let has_task = Arc::new(AtomicBool::new(false));
        let heap = Arc::new(Mutex::new(BinaryHeap::new()));
        let cancelled = Arc::new(Mutex::new(HashSet::new()));
        let active = Arc::new(Mutex::new(HashSet::new()));
        let notify = Arc::new(Notify::new());
        let stopped = Arc::new(Notify::new());
        let task = Arc::new(Mutex::new(None));

        Self {
            system,
            path,
            instance,
            running,
            accepting,
            epoch,
            next_id,
            max_timers,
            has_task,
            heap,
            cancelled,
            active,
            notify,
            stopped,
            task,
            epoch_cancel: Arc::new(Mutex::new(CancellationToken::new())),
            key_cancels: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(test)]
            test_delivery_pause: Arc::new(Mutex::new(None)),
        }
    }

    fn next_key(&self) -> TimerKey {
        TimerKey::new(self.next_id.fetch_add(1, AtomicOrdering::SeqCst))
    }

    fn lock_heap(&self) -> MutexGuard<'_, BinaryHeap<TimerEntry<A>>> {
        self.heap.lock().unwrap_or_else(|poisoned| {
            tracing::error!("Timer heap lock poisoned; recovering state");
            poisoned.into_inner()
        })
    }

    fn lock_cancelled(&self) -> MutexGuard<'_, HashSet<TimerKey>> {
        self.cancelled.lock().unwrap_or_else(|poisoned| {
            tracing::error!("Timer cancelled-set lock poisoned; recovering");
            poisoned.into_inner()
        })
    }

    fn lock_active(&self) -> MutexGuard<'_, HashSet<TimerKey>> {
        self.active.lock().unwrap_or_else(|poisoned| {
            tracing::error!("Timer active-set lock poisoned; recovering");
            poisoned.into_inner()
        })
    }

    /// Starts the background timer task if it has not been started yet and the
    /// scheduler has not been shut down.
    fn ensure_task_running(&self) {
        if !self.running.load(AtomicOrdering::SeqCst) {
            return;
        }
        if self
            .has_task
            .compare_exchange(
                false,
                true,
                AtomicOrdering::SeqCst,
                AtomicOrdering::SeqCst,
            )
            .is_ok()
        {
            let handle = tokio::spawn(timer_loop(TimerLoopState {
                system: self.system.clone(),
                path: self.path.clone(),
                instance: self.instance,
                running: self.running.clone(),
                epoch: self.epoch.clone(),
                heap: self.heap.clone(),
                cancelled: self.cancelled.clone(),
                active: self.active.clone(),
                notify: self.notify.clone(),
                stopped: self.stopped.clone(),
                epoch_cancel: self.epoch_cancel.clone(),
                key_cancels: self.key_cancels.clone(),
                #[cfg(test)]
                test_delivery_pause: self.test_delivery_pause.clone(),
            }));
            *self
                .task
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Some(handle);
        }
    }

    /// Allows or forbids the creation of new timers. Used by the runner to
    /// block timers while the actor is stopping.
    pub(crate) fn set_accepting(&self, value: bool) {
        self.accepting.store(value, AtomicOrdering::SeqCst);
        if value {
            self.notify.notify_one();
        }
    }

    /// Schedules a single message to be delivered after `delay`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `delay` exceeds
    /// [`MAX_TIMER_DELAY`] or if the actor has already reached its timer
    /// limit. If the scheduler is not accepting new timers (e.g. during
    /// actor shutdown) the call succeeds but the timer is silently ignored.
    pub(crate) fn schedule_once(
        &self,
        delay: Duration,
        msg: A::Message,
    ) -> Result<TimerKey, Error> {
        validate_timer_delay(delay, "schedule_once delay")?;

        let key = self.next_key();
        if !self.accepting.load(AtomicOrdering::SeqCst) {
            return Ok(key);
        }

        let mut heap = self.lock_heap();
        let mut active = self.lock_active();
        if active.len() >= self.max_timers {
            return Err(Error::InvalidConfiguration {
                component: "TimerScheduler".to_owned(),
                reason: format!(
                    "actor has reached its timer limit of {}",
                    self.max_timers
                ),
            });
        }

        let deadline = Instant::now() + delay;
        let epoch = self.epoch.load(AtomicOrdering::SeqCst);
        let entry = TimerEntry {
            deadline,
            key,
            msg,
            period: None,
            epoch,
        };
        self.key_cancels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, CancellationToken::new());
        heap.push(entry);
        active.insert(key);
        drop(active);
        drop(heap);
        self.ensure_task_running();
        self.notify.notify_one();
        Ok(key)
    }

    /// Schedules a message to be delivered every `period`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfiguration`] if `period` is zero or exceeds
    /// [`MAX_TIMER_DELAY`], or if the actor has already reached its timer
    /// limit. If the scheduler is not accepting new timers (e.g. during
    /// actor shutdown) the call succeeds but the timer is silently ignored.
    pub(crate) fn schedule(
        &self,
        period: Duration,
        msg: A::Message,
    ) -> Result<TimerKey, Error>
    where
        A::Message: Clone,
    {
        validate_timer_period(period, "schedule period")?;

        let key = self.next_key();
        if !self.accepting.load(AtomicOrdering::SeqCst) {
            return Ok(key);
        }

        let mut heap = self.lock_heap();
        let mut active = self.lock_active();
        if active.len() >= self.max_timers {
            return Err(Error::InvalidConfiguration {
                component: "TimerScheduler".to_owned(),
                reason: format!(
                    "actor has reached its timer limit of {}",
                    self.max_timers
                ),
            });
        }

        let deadline = Instant::now() + period;
        let epoch = self.epoch.load(AtomicOrdering::SeqCst);
        let entry = TimerEntry {
            deadline,
            key,
            msg,
            period: Some(period),
            epoch,
        };
        self.key_cancels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, CancellationToken::new());
        heap.push(entry);
        active.insert(key);
        drop(active);
        drop(heap);
        self.ensure_task_running();
        self.notify.notify_one();
        Ok(key)
    }

    /// Marks a timer as cancelled and frees its slot immediately.
    ///
    /// The heap node is discarded lazily when it reaches the top, but the
    /// `max_timers` accounting no longer counts it, so churn cannot exhaust
    /// the limit until an old deadline expires.
    pub(crate) fn cancel(&self, key: TimerKey) {
        // Heap -> cancelled -> active: every site takes them in this order.
        let mut heap = self.lock_heap();
        let mut cancelled = self.lock_cancelled();
        let mut active = self.lock_active();
        if active.remove(&key) {
            cancelled.insert(key);
        }
        let token = self
            .key_cancels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&key);
        if let Some(token) = token {
            token.cancel();
        }
        // Compact lazily once cancelled nodes are a significant part of a
        // large heap. Active entries and the current epoch are preserved;
        // cancelling still releases capacity immediately through `active`.
        // Clearing `cancelled` is safe because every cancelled heap node was
        // just removed and delivery also revalidates `active`.
        if heap.len() >= 1024 && cancelled.len() * 2 >= heap.len() {
            let epoch = self.epoch.load(AtomicOrdering::SeqCst);
            heap.retain(|entry| {
                entry.epoch == epoch && active.contains(&entry.key)
            });
            cancelled.clear();
        } else if cancelled.len() > 1024 && cancelled.len() > heap.len() * 2 {
            // Keys for already-fired timers never reach the top again.
            let live: HashSet<TimerKey> =
                heap.iter().map(|entry| entry.key).collect();
            cancelled.retain(|key| live.contains(key));
        }
        drop(active);
        drop(cancelled);
        drop(heap);
        self.notify.notify_one();
    }

    /// Cancels every pending timer, clears the heap and prevents new timers
    /// from being scheduled. The background task remains alive so timers can
    /// be created again after a restart.
    pub(crate) fn cancel_all(&self) {
        self.accepting.store(false, AtomicOrdering::SeqCst);
        self.epoch.fetch_add(1, AtomicOrdering::SeqCst);
        {
            let mut epoch_cancel = self
                .epoch_cancel
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            epoch_cancel.cancel();
            *epoch_cancel = CancellationToken::new();
        }
        self.key_cancels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        self.lock_heap().clear();
        self.lock_cancelled().clear();
        self.lock_active().clear();
        self.notify.notify_one();
    }

    /// Stops the background task permanently (without waiting).
    pub(crate) fn shutdown(&self) {
        self.running.store(false, AtomicOrdering::SeqCst);
        self.accepting.store(false, AtomicOrdering::SeqCst);
        self.epoch_cancel
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .cancel();
        self.notify.notify_one();
    }

    /// Signals the background task to stop and waits up to one second for
    /// it to exit. Delivery revalidates the scheduler state and the actor
    /// incarnation, so a late task cannot target a stopped incarnation.
    pub(crate) async fn shutdown_and_wait(&self) -> bool {
        self.shutdown();
        let handle = self
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let Some(mut handle) = handle else {
            return true;
        };
        match tokio::time::timeout(Duration::from_secs(1), &mut handle).await {
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                error!(%error, "Timer scheduler task failed during shutdown");
                false
            }
            Err(_) => {
                handle.abort();
                if let Err(error) = handle.await
                    && !error.is_cancelled()
                {
                    error!(%error, "Timer scheduler abort failed");
                }
                false
            }
        }
    }
}

/// State passed to the single background task that manages an actor's timers.
struct TimerLoopState<A: Actor + Handler<A>> {
    system: SystemRef,
    path: ActorPath,
    instance: ActorInstanceId,
    running: Arc<AtomicBool>,
    epoch: Arc<AtomicU64>,
    heap: Arc<Mutex<BinaryHeap<TimerEntry<A>>>>,
    cancelled: Arc<Mutex<HashSet<TimerKey>>>,
    active: Arc<Mutex<HashSet<TimerKey>>>,
    notify: Arc<Notify>,
    stopped: Arc<Notify>,
    epoch_cancel: Arc<Mutex<CancellationToken>>,
    key_cancels: Arc<Mutex<HashMap<TimerKey, CancellationToken>>>,
    #[cfg(test)]
    test_delivery_pause: TestDeliveryPause,
}

/// Returns cancellation tokens used while a timer waits for capacity.
fn delivery_tokens<A: Actor + Handler<A>>(
    state: &TimerLoopState<A>,
    key: TimerKey,
) -> (CancellationToken, CancellationToken) {
    let epoch = state
        .epoch_cancel
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let key_cancel = state
        .key_cancels
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
        .cloned()
        .unwrap_or_else(|| {
            let token = CancellationToken::new();
            token.cancel();
            token
        });
    (epoch, key_cancel)
}

async fn timer_loop<A: Actor + Handler<A>>(state: TimerLoopState<A>) {
    while state.running.load(AtomicOrdering::SeqCst) {
        let next_deadline = state
            .heap
            .lock()
            .unwrap_or_else(|poisoned| {
                error!("Timer heap lock poisoned; recovering state");
                poisoned.into_inner()
            })
            .peek()
            .map(|entry| entry.deadline);

        match next_deadline {
            Some(deadline) => {
                let sleep = tokio::time::sleep_until(deadline);
                tokio::select! {
                    _ = sleep => {
                        let current_epoch =
                            state.epoch.load(AtomicOrdering::SeqCst);
                        fire_expired_timers(&state, current_epoch).await;
                    }
                    _ = state.notify.notified() => {}
                }
            }
            None => {
                state.notify.notified().await;
            }
        }
    }
    state.stopped.notify_one();
}

async fn fire_expired_timers<A: Actor + Handler<A>>(
    state: &TimerLoopState<A>,
    current_epoch: u64,
) {
    let now = Instant::now();
    let mut to_fire = Vec::new();

    {
        let mut heap = state.heap.lock().unwrap_or_else(|poisoned| {
            error!("Timer heap lock poisoned; recovering state");
            poisoned.into_inner()
        });
        let mut cancelled = state.cancelled.lock().unwrap_or_else(|poisoned| {
            error!("Timer cancelled-set lock poisoned; recovering");
            poisoned.into_inner()
        });
        let mut active = state.active.lock().unwrap_or_else(|poisoned| {
            error!("Timer active-set lock poisoned; recovering");
            poisoned.into_inner()
        });

        while let Some(entry) = heap.pop() {
            if entry.deadline > now {
                // The earliest deadline is in the future, so all remaining
                // entries are also in the future. Put it back and stop.
                heap.push(entry);
                break;
            }

            let was_cancelled = cancelled.remove(&entry.key);
            let is_active = !was_cancelled
                && entry.epoch == current_epoch
                && active.contains(&entry.key);
            if !is_active {
                active.remove(&entry.key);
            }

            if is_active {
                to_fire.push(entry);
            }
        }
        drop(active);
        drop(cancelled);
        drop(heap);
    }

    for entry in to_fire {
        #[cfg(test)]
        let pause = state
            .test_delivery_pause
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        #[cfg(test)]
        if let Some((entered, release)) = pause {
            entered.notify_one();
            release.notified().await;
        }

        // Revalidate immediately before each delivery: `cancel_all`,
        // restart or termination may have happened after the extraction.
        if !state.running.load(AtomicOrdering::SeqCst)
            || state.epoch.load(AtomicOrdering::SeqCst) != current_epoch
            || entry.epoch != current_epoch
        {
            state
                .active
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&entry.key);
            debug!(
                path = %state.path,
                "Timer epoch changed before delivery; discarding message"
            );
            continue;
        }
        let still_active = {
            let mut cancelled = state
                .cancelled
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut active = state
                .active
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if cancelled.remove(&entry.key) {
                active.remove(&entry.key);
                false
            } else {
                active.contains(&entry.key)
            }
        };
        if !still_active {
            debug!(
                path = %state.path,
                "Timer cancelled before delivery; discarding message"
            );
            continue;
        }

        let delivery = crate::handler::TimerDelivery {
            instance: state.instance,
            epoch: current_epoch,
            key: entry.key,
            active: state.active.clone(),
            running: state.running.clone(),
            current_epoch: state.epoch.clone(),
            key_cancels: state.key_cancels.clone(),
            one_shot: entry.period.is_none(),
        };
        let (epoch_cancel, key_cancel) = delivery_tokens(state, entry.key);
        match state
            .system
            .get_actor_checked::<A>(&state.path, state.instance)
            .await
        {
            Ok(actor_ref) => {
                let sender = state.path.clone();
                let delivered = crate::actor::with_sender_path(
                    sender,
                    actor_ref.tell_timer(
                        entry.msg.clone(),
                        delivery.clone(),
                        epoch_cancel,
                        key_cancel,
                    ),
                )
                .await
                .is_ok();
                if !delivered {
                    delivery.complete();
                    debug!(
                        path = %state.path,
                        "Timer message could not be delivered; actor stopped"
                    );
                }
            }
            Err(_) => {
                delivery.finish();
                debug!(
                    path = %state.path,
                    "Timer target actor incarnation is gone; discarding timer message"
                );
            }
        }

        if let Some(period) = entry.period {
            // Reprogram only after the delivery attempt. Taking heap,
            // cancelled and active in the shared order makes the check+insert
            // atomic with individual cancellation and cancel_all.
            let mut heap = state.heap.lock().unwrap_or_else(|poisoned| {
                error!("Timer heap lock poisoned; recovering state");
                poisoned.into_inner()
            });
            let cancelled = state.cancelled.lock().unwrap_or_else(|poisoned| {
                error!("Timer cancelled-set lock poisoned; recovering");
                poisoned.into_inner()
            });
            let active = state.active.lock().unwrap_or_else(|poisoned| {
                error!("Timer active-set lock poisoned; recovering");
                poisoned.into_inner()
            });
            let reschedule = state.running.load(AtomicOrdering::SeqCst)
                && state.epoch.load(AtomicOrdering::SeqCst) == entry.epoch
                && !cancelled.contains(&entry.key)
                && active.contains(&entry.key);
            if reschedule {
                let now = Instant::now();
                let next = entry.deadline + period;
                let deadline = if next <= now { now + period } else { next };
                heap.push(TimerEntry {
                    deadline,
                    key: entry.key,
                    msg: entry.msg,
                    period: Some(period),
                    epoch: entry.epoch,
                });
            }
            drop(active);
            drop(cancelled);
            drop(heap);
            if reschedule {
                state.notify.notify_one();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ActorSystem;
    use tokio_util::sync::CancellationToken;

    #[derive(Clone)]
    struct TimerTestActor;

    impl crate::NotPersistentActor for TimerTestActor {}

    #[async_trait::async_trait]
    impl crate::actor::Actor for TimerTestActor {
        type Message = ();
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = crate::Error;
        type ChildFault = crate::Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            tracing::info_span!("TimerTestActor", id = %id)
        }
    }

    #[async_trait::async_trait]
    impl crate::actor::Handler<Self> for TimerTestActor {
        async fn handle_message(
            &mut self,
            _sender: crate::ActorPath,
            _msg: (),
            _ctx: &mut crate::ActorContext<Self>,
        ) -> Result<(), crate::Error> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_cancelled_set_stays_bounded_without_heap_entries() {
        let (system, _) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let path = crate::ActorPath::from("/user/timers");
        let scheduler = TimerScheduler::<TimerTestActor>::new(
            system,
            path,
            ActorInstanceId::next(),
            100000,
        );

        // Cancel keys that were never scheduled: without sweeping, all
        // 5000 would accumulate forever; the sweep bounds the set.
        for id in 0..5000u64 {
            scheduler.cancel(TimerKey::new(id));
        }

        assert!(
            scheduler.lock_cancelled().len() <= 1024,
            "stale cancelled keys must be swept"
        );
    }

    #[tokio::test]
    async fn test_schedule_cancel_churn_purges_cancelled_heap_nodes() {
        let (system, _) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let scheduler = TimerScheduler::<TimerTestActor>::new(
            system,
            crate::ActorPath::from("/user/timers"),
            ActorInstanceId::next(),
            1,
        );
        scheduler.set_accepting(true);

        for _ in 0..10_000 {
            let key = scheduler
                .schedule_once(Duration::from_secs(3600), ())
                .expect("a cancelled timer must release the only slot");
            scheduler.cancel(key);
        }

        let heap = scheduler.lock_heap();
        let cancelled = scheduler.lock_cancelled();
        let active = scheduler.lock_active();
        assert!(heap.len() <= 1024, "heap grew to {}", heap.len());
        assert!(
            cancelled.len() <= 1024,
            "cancelled set grew to {}",
            cancelled.len()
        );
        assert!(active.is_empty(), "cancelled timers still own slots");
        drop(active);
        drop(cancelled);
        drop(heap);

        scheduler
            .schedule_once(Duration::from_secs(3600), ())
            .expect("churn must not consume timer capacity");
        scheduler.cancel_all();
        scheduler.shutdown();
    }

    #[tokio::test]
    async fn test_cancel_frees_timer_slot_immediately() {
        let (system, _) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let path = crate::ActorPath::from("/user/timers");
        let scheduler = TimerScheduler::<TimerTestActor>::new(
            system,
            path,
            ActorInstanceId::next(),
            1,
        );
        scheduler.set_accepting(true);

        let key = scheduler
            .schedule_once(Duration::from_secs(3600), ())
            .expect("first timer fits");
        // Limit is one: a second timer is rejected while the first is live.
        assert!(
            scheduler
                .schedule_once(Duration::from_secs(3600), ())
                .is_err()
        );
        scheduler.cancel(key);
        // Cancelling frees the slot immediately, long before the deadline.
        let key2 = scheduler
            .schedule_once(Duration::from_secs(3600), ())
            .expect("cancelled timer must release its slot");
        // Double cancel must not underflow or free someone else's slot.
        scheduler.cancel(key);
        scheduler.cancel(key2);
        assert!(
            scheduler
                .schedule_once(Duration::from_secs(3600), ())
                .is_ok()
        );
    }

    #[derive(Clone)]
    struct CountingTimerActor {
        hits: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl crate::NotPersistentActor for CountingTimerActor {}

    #[async_trait::async_trait]
    impl crate::actor::Actor for CountingTimerActor {
        type Message = ();
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = crate::Error;
        type ChildFault = crate::Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            tracing::info_span!("CountingTimerActor", id = %id)
        }
    }

    #[async_trait::async_trait]
    impl crate::actor::Handler<Self> for CountingTimerActor {
        async fn handle_message(
            &mut self,
            _sender: crate::ActorPath,
            _msg: (),
            _ctx: &mut crate::ActorContext<Self>,
        ) -> Result<(), crate::Error> {
            self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_timer_is_not_delivered_to_another_incarnation() {
        use std::sync::atomic::Ordering;

        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let actor = system
            .create_root_actor(
                "timer_target",
                CountingTimerActor {
                    hits: Arc::clone(&hits),
                },
            )
            .await
            .unwrap();
        let path = actor.path();

        // Wrong incarnation: the timer loop must resolve the path with the
        // generation check and discard the message.
        let stale = TimerScheduler::<CountingTimerActor>::new(
            system.clone(),
            path.clone(),
            ActorInstanceId::next(),
            10,
        );
        stale.set_accepting(true);
        stale
            .schedule_once(Duration::from_millis(10), ())
            .expect("timer scheduled");
        tokio::time::advance(Duration::from_millis(20)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // Correct incarnation: delivery succeeds.
        let current = TimerScheduler::<CountingTimerActor>::new(
            system.clone(),
            path,
            actor.instance_id(),
            10,
        );
        current.set_accepting(true);
        current
            .schedule_once(Duration::from_millis(10), ())
            .expect("timer scheduled");
        tokio::time::advance(Duration::from_millis(20)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        system.stop_system();
    }

    #[tokio::test(start_paused = true)]
    async fn test_cancel_after_heap_extraction_discards_delivery() {
        use std::sync::atomic::Ordering;

        for cancel_all in [false, true] {
            let (system, mut runner) = ActorSystem::create(
                CancellationToken::new(),
                CancellationToken::new(),
            );
            tokio::spawn(async move {
                runner.run().await;
            });
            let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let actor = system
                .create_root_actor(
                    if cancel_all {
                        "timer_cancel_all"
                    } else {
                        "timer_cancel"
                    },
                    CountingTimerActor {
                        hits: Arc::clone(&hits),
                    },
                )
                .await
                .unwrap();
            let scheduler = TimerScheduler::<CountingTimerActor>::new(
                system.clone(),
                actor.path(),
                actor.instance_id(),
                1,
            );
            scheduler.set_accepting(true);
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            *scheduler
                .test_delivery_pause
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Some((Arc::clone(&entered), Arc::clone(&release)));
            let key = scheduler
                .schedule_once(Duration::from_millis(10), ())
                .expect("timer scheduled");

            tokio::time::advance(Duration::from_millis(20)).await;
            tokio::time::timeout(Duration::from_secs(1), entered.notified())
                .await
                .expect("timer must reach the post-extraction failpoint");
            if cancel_all {
                scheduler.cancel_all();
            } else {
                scheduler.cancel(key);
            }
            release.notify_one();
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }

            assert_eq!(hits.load(Ordering::SeqCst), 0);
            assert!(!scheduler.lock_active().contains(&key));
            assert!(scheduler.shutdown_and_wait().await);
            actor.ask_stop().await.unwrap();
            system.stop_system();
        }
    }

    #[tokio::test]
    async fn test_timer_reserve_is_cancelled_for_key_epoch_and_shutdown() {
        use crate::handler::{Envelope, HandleHelper, mailbox};
        use crate::middleware::MessageMetadata;
        use std::sync::atomic::{AtomicBool, AtomicU64};

        enum Cancellation {
            Key,
            Epoch,
            Shutdown,
        }

        for cancellation in [
            Cancellation::Key,
            Cancellation::Epoch,
            Cancellation::Shutdown,
        ] {
            let path = crate::ActorPath::from("/user/timer_backpressure");
            let (sender, mut receiver) = mailbox::<CountingTimerActor>(1);
            sender
                .send(Envelope::tell((), path.clone(), MessageMetadata::root()))
                .await
                .expect("mailbox filler");
            #[cfg(not(feature = "prometheus"))]
            let helper = HandleHelper::new(
                sender,
                crate::OverflowStrategy::Backpressure,
            );
            #[cfg(feature = "prometheus")]
            let helper = HandleHelper::new(
                sender,
                crate::OverflowStrategy::Backpressure,
                path.clone(),
                Arc::from("user"),
                crate::runner::actor_type_name::<CountingTimerActor>(),
                None,
            );

            let key = TimerKey::new(1);
            let active = Arc::new(Mutex::new(HashSet::from([key])));
            let running = Arc::new(AtomicBool::new(true));
            let current_epoch = Arc::new(AtomicU64::new(0));
            let key_cancel = CancellationToken::new();
            let key_cancels = Arc::new(Mutex::new(HashMap::from([(
                key,
                key_cancel.clone(),
            )])));
            let epoch_cancel = CancellationToken::new();
            let delivery = crate::handler::TimerDelivery {
                instance: ActorInstanceId::next(),
                epoch: 0,
                key,
                active: Arc::clone(&active),
                running: Arc::clone(&running),
                current_epoch: Arc::clone(&current_epoch),
                key_cancels,
                one_shot: true,
            };
            let started = Arc::new(Notify::new());
            let sending = tokio::spawn({
                let delivery = delivery.clone();
                let started = Arc::clone(&started);
                let epoch_cancel = epoch_cancel.clone();
                let key_cancel = key_cancel.clone();
                async move {
                    started.notify_one();
                    helper
                        .tell_timer(
                            path,
                            (),
                            delivery,
                            epoch_cancel,
                            key_cancel,
                        )
                        .await
                }
            });
            started.notified().await;
            tokio::task::yield_now().await;
            assert!(!sending.is_finished());

            match cancellation {
                Cancellation::Key => {
                    active
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(&key);
                    key_cancel.cancel();
                }
                Cancellation::Epoch => {
                    current_epoch.fetch_add(1, AtomicOrdering::SeqCst);
                    active
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .clear();
                    epoch_cancel.cancel();
                }
                Cancellation::Shutdown => {
                    running.store(false, AtomicOrdering::SeqCst);
                    active
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .clear();
                    epoch_cancel.cancel();
                }
            }
            receiver.try_recv().expect("free the mailbox");
            assert!(matches!(
                sending.await.expect("timer send task"),
                Err(crate::Error::ActorStopped)
            ));
            assert!(receiver.try_recv().is_err());
            delivery.complete();
        }
    }
}
