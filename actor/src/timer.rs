//! Timers scheduled by an actor.
//!
//! Each actor has a single `TimerScheduler` task that manages a heap of
//! deadlines. This keeps the cost of many timers per actor low compared to
//! spawning one task per timer.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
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
///
/// The key is bound to the actor incarnation that created the timer, so a
/// key from one actor can never cancel a timer belonging to another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimerKey {
    instance: ActorInstanceId,
    id: u64,
}

impl TimerKey {
    pub(crate) const fn new(instance: ActorInstanceId, id: u64) -> Self {
        Self { instance, id }
    }

    pub(crate) const fn instance(self) -> ActorInstanceId {
        self.instance
    }
}

/// Shared, non-generic timer delivery state.
///
/// A delivery captures one `Arc<TimerShared>` instead of four separately
/// cloned `Arc` fields and lock tokens. Active keys and cancellation notices
/// are guarded by one mutex; heap/cancelled bookkeeping lives in the scheduler.
pub struct TimerShared {
    running: AtomicBool,
    epoch: AtomicU64,
    active: Mutex<HashSet<TimerKey>>,
    cancel_notify: Notify,
}

impl TimerShared {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            running: AtomicBool::new(true),
            epoch: AtomicU64::new(0),
            active: Mutex::new(HashSet::new()),
            cancel_notify: Notify::new(),
        })
    }

    fn active_guard(&self) -> MutexGuard<'_, HashSet<TimerKey>> {
        self.active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn is_pending(&self, key: &TimerKey, epoch: u64) -> bool {
        self.running.load(AtomicOrdering::SeqCst)
            && self.epoch.load(AtomicOrdering::SeqCst) == epoch
            && self.active_guard().contains(key)
    }

    pub(crate) fn finish(&self, key: &TimerKey) {
        let removed = self.active_guard().remove(key);
        if removed {
            self.cancel_notify.notify_waiters();
        }
    }

    pub(crate) async fn wait_cancelled(&self, key: TimerKey, epoch: u64) {
        loop {
            let notified = self.cancel_notify.notified();
            if !self.is_pending(&key, epoch) {
                return;
            }
            notified.await;
        }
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

struct HeapState<A: Actor + Handler<A>> {
    heap: BinaryHeap<TimerEntry<A>>,
    cancelled: HashSet<TimerKey>,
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
    shared: Arc<TimerShared>,
    accepting: Arc<AtomicBool>,
    next_id: Arc<AtomicU64>,
    max_timers: usize,
    has_task: Arc<AtomicBool>,
    heaps: Arc<Mutex<HeapState<A>>>,
    notify: Arc<Notify>,
    stopped: Arc<Notify>,
    task: Arc<Mutex<Option<JoinHandle<()>>>>,
    #[cfg(test)]
    test_delivery_pause: TestDeliveryPause,
}

impl<A: Actor + Handler<A>> Clone for TimerScheduler<A> {
    fn clone(&self) -> Self {
        Self {
            system: self.system.clone(),
            path: self.path.clone(),
            instance: self.instance,
            shared: Arc::clone(&self.shared),
            accepting: Arc::clone(&self.accepting),
            next_id: Arc::clone(&self.next_id),
            max_timers: self.max_timers,
            has_task: Arc::clone(&self.has_task),
            heaps: Arc::clone(&self.heaps),
            notify: Arc::clone(&self.notify),
            stopped: Arc::clone(&self.stopped),
            task: Arc::clone(&self.task),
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
        let shared = TimerShared::new();
        let accepting = Arc::new(AtomicBool::new(false));
        let next_id = Arc::new(AtomicU64::new(1));
        let has_task = Arc::new(AtomicBool::new(false));
        let heaps = Arc::new(Mutex::new(HeapState {
            heap: BinaryHeap::new(),
            cancelled: HashSet::new(),
        }));
        let notify = Arc::new(Notify::new());
        let stopped = Arc::new(Notify::new());
        let task = Arc::new(Mutex::new(None));

        Self {
            system,
            path,
            instance,
            shared,
            accepting,
            next_id,
            max_timers,
            has_task,
            heaps,
            notify,
            stopped,
            task,
            #[cfg(test)]
            test_delivery_pause: Arc::new(Mutex::new(None)),
        }
    }

    fn next_key(&self) -> TimerKey {
        TimerKey::new(
            self.instance,
            self.next_id.fetch_add(1, AtomicOrdering::SeqCst),
        )
    }

    fn lock_heap(&self) -> MutexGuard<'_, HeapState<A>> {
        self.heaps.lock().unwrap_or_else(|poisoned| {
            tracing::error!("Timer heap lock poisoned; recovering state");
            poisoned.into_inner()
        })
    }

    fn lock_active(&self) -> MutexGuard<'_, HashSet<TimerKey>> {
        self.shared.active_guard()
    }

    /// Starts the background timer task if it has not been started yet and the
    /// scheduler has not been shut down.
    fn ensure_task_running(&self) {
        if !self.shared.running.load(AtomicOrdering::SeqCst) {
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
                shared: Arc::clone(&self.shared),
                heaps: Arc::clone(&self.heaps),
                notify: Arc::clone(&self.notify),
                stopped: Arc::clone(&self.stopped),
                #[cfg(test)]
                test_delivery_pause: Arc::clone(&self.test_delivery_pause),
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

        let mut heaps = self.lock_heap();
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
        let epoch = self.shared.epoch.load(AtomicOrdering::SeqCst);
        heaps.heap.push(TimerEntry {
            deadline,
            key,
            msg,
            period: None,
            epoch,
        });
        active.insert(key);
        drop(active);
        drop(heaps);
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

        let mut heaps = self.lock_heap();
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
        let epoch = self.shared.epoch.load(AtomicOrdering::SeqCst);
        heaps.heap.push(TimerEntry {
            deadline,
            key,
            msg,
            period: Some(period),
            epoch,
        });
        active.insert(key);
        drop(active);
        drop(heaps);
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
        if key.instance() != self.instance {
            return;
        }
        let mut heaps = self.lock_heap();
        let mut active = self.lock_active();
        let removed = active.remove(&key);
        if removed {
            heaps.cancelled.insert(key);
        }
        // Compact lazily once cancelled nodes are a significant part of a
        // large heap. Active entries and the current epoch are preserved;
        // cancelling still releases capacity immediately through `active`.
        if heaps.heap.len() >= 1024
            && heaps.cancelled.len() * 2 >= heaps.heap.len()
        {
            let epoch = self.shared.epoch.load(AtomicOrdering::SeqCst);
            heaps.heap.retain(|entry| {
                entry.epoch == epoch && active.contains(&entry.key)
            });
            heaps.cancelled.clear();
        } else if heaps.cancelled.len() > 1024
            && heaps.cancelled.len() > heaps.heap.len() * 2
        {
            let live: HashSet<TimerKey> =
                heaps.heap.iter().map(|entry| entry.key).collect();
            heaps.cancelled.retain(|key| live.contains(key));
        }
        drop(active);
        drop(heaps);
        if removed {
            self.shared.cancel_notify.notify_waiters();
        }
        self.notify.notify_one();
    }

    /// Cancels every pending timer, clears the heap and prevents new timers
    /// from being scheduled. The background task remains alive so timers can
    /// be created again after a restart.
    pub(crate) fn cancel_all(&self) {
        self.accepting.store(false, AtomicOrdering::SeqCst);
        self.shared.epoch.fetch_add(1, AtomicOrdering::SeqCst);
        let mut heaps = self.lock_heap();
        let mut active = self.lock_active();
        heaps.heap.clear();
        heaps.cancelled.clear();
        active.clear();
        drop(active);
        drop(heaps);
        self.shared.cancel_notify.notify_waiters();
        self.notify.notify_one();
    }

    /// Stops the background task permanently (without waiting).
    pub(crate) fn shutdown(&self) {
        self.shared.running.store(false, AtomicOrdering::SeqCst);
        self.accepting.store(false, AtomicOrdering::SeqCst);
        self.shared.cancel_notify.notify_waiters();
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
    shared: Arc<TimerShared>,
    heaps: Arc<Mutex<HeapState<A>>>,
    notify: Arc<Notify>,
    stopped: Arc<Notify>,
    #[cfg(test)]
    test_delivery_pause: TestDeliveryPause,
}

async fn timer_loop<A: Actor + Handler<A>>(state: TimerLoopState<A>) {
    while state.shared.running.load(AtomicOrdering::SeqCst) {
        let next_deadline = state
            .heaps
            .lock()
            .unwrap_or_else(|poisoned| {
                error!("Timer heap lock poisoned; recovering state");
                poisoned.into_inner()
            })
            .heap
            .peek()
            .map(|entry| entry.deadline);

        match next_deadline {
            Some(deadline) => {
                let sleep = tokio::time::sleep_until(deadline);
                tokio::select! {
                    _ = sleep => {
                        let current_epoch =
                            state.shared.epoch.load(AtomicOrdering::SeqCst);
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
        let mut heaps = state.heaps.lock().unwrap_or_else(|poisoned| {
            error!("Timer heap lock poisoned; recovering state");
            poisoned.into_inner()
        });
        let mut active = state.shared.active_guard();

        while let Some(entry) = heaps.heap.pop() {
            if entry.deadline > now {
                heaps.heap.push(entry);
                break;
            }

            let was_cancelled = heaps.cancelled.remove(&entry.key);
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
        drop(heaps);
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
        if !state.shared.running.load(AtomicOrdering::SeqCst)
            || state.shared.epoch.load(AtomicOrdering::SeqCst) != current_epoch
            || entry.epoch != current_epoch
        {
            state.shared.active_guard().remove(&entry.key);
            debug!(
                path = %state.path,
                "Timer epoch changed before delivery; discarding message"
            );
            continue;
        }
        let still_active = {
            let mut heaps = state.heaps.lock().unwrap_or_else(|poisoned| {
                error!("Timer heap lock poisoned; recovering state");
                poisoned.into_inner()
            });
            let mut active = state.shared.active_guard();
            let was_cancelled = heaps.cancelled.remove(&entry.key);
            let still_active = !was_cancelled && active.contains(&entry.key);
            if !still_active {
                active.remove(&entry.key);
            }
            drop(active);
            drop(heaps);
            still_active
        };
        if !still_active {
            debug!(
                path = %state.path,
                "Timer cancelled before delivery; discarding message"
            );
            continue;
        }

        let TimerEntry {
            deadline,
            key,
            msg,
            period,
            epoch: entry_epoch,
        } = entry;
        let delivery = crate::handler::TimerDelivery::new(
            state.instance,
            current_epoch,
            key,
            period.is_none(),
            Arc::clone(&state.shared),
        );
        let sender = state.path.clone();
        match state
            .system
            .get_actor_checked::<A>(&state.path, state.instance)
            .await
        {
            Ok(actor_ref) => {
                if let Some(period) = period {
                    let delivered = crate::actor::with_sender_path(
                        sender,
                        actor_ref.tell_timer(msg.clone(), delivery),
                    )
                    .await
                    .is_ok();
                    if !delivered {
                        debug!(
                            path = %state.path,
                            "Timer message could not be delivered; actor stopped"
                        );
                    }
                    // Reprogram only after the delivery attempt. Heap and
                    // active locks are taken in the shared order.
                    let mut heaps =
                        state.heaps.lock().unwrap_or_else(|poisoned| {
                            error!(
                                "Timer heap lock poisoned; recovering state"
                            );
                            poisoned.into_inner()
                        });
                    let active = state.shared.active_guard();
                    let reschedule =
                        state.shared.running.load(AtomicOrdering::SeqCst)
                            && state.shared.epoch.load(AtomicOrdering::SeqCst)
                                == entry_epoch
                            && !heaps.cancelled.contains(&key)
                            && active.contains(&key);
                    if reschedule {
                        let now = Instant::now();
                        let next = deadline + period;
                        let deadline =
                            if next <= now { now + period } else { next };
                        heaps.heap.push(TimerEntry {
                            deadline,
                            key,
                            msg,
                            period: Some(period),
                            epoch: entry_epoch,
                        });
                    }
                    drop(active);
                    drop(heaps);
                    if reschedule {
                        state.notify.notify_one();
                    }
                } else {
                    let delivered = crate::actor::with_sender_path(
                        sender,
                        actor_ref.tell_timer(msg, delivery),
                    )
                    .await
                    .is_ok();
                    if !delivered {
                        state.shared.finish(&key);
                        debug!(
                            path = %state.path,
                            "Timer message could not be delivered; actor stopped"
                        );
                    }
                }
            }
            Err(_) => {
                state.shared.finish(&key);
                debug!(
                    path = %state.path,
                    "Timer target actor incarnation is gone; discarding timer message"
                );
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
            scheduler.cancel(TimerKey::new(scheduler.instance, id));
        }

        assert!(
            scheduler.lock_heap().cancelled.len() <= 1024,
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

        let heaps = scheduler.lock_heap();
        let active = scheduler.lock_active();
        assert!(
            heaps.heap.len() <= 1024,
            "heap grew to {}",
            heaps.heap.len()
        );
        assert!(
            heaps.cancelled.len() <= 1024,
            "cancelled set grew to {}",
            heaps.cancelled.len()
        );
        assert!(active.is_empty(), "cancelled timers still own slots");
        drop(active);
        drop(heaps);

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

            let delivery_instance = ActorInstanceId::next();
            let key = TimerKey::new(delivery_instance, 1);
            let shared = TimerShared::new();
            shared.active_guard().insert(key);
            let delivery = crate::handler::TimerDelivery::new(
                delivery_instance,
                0,
                key,
                true,
                Arc::clone(&shared),
            );
            let started = Arc::new(Notify::new());
            let sending = tokio::spawn({
                let delivery = delivery.clone();
                let started = Arc::clone(&started);
                async move {
                    started.notify_one();
                    helper.tell_timer(path, (), delivery).await
                }
            });
            started.notified().await;
            tokio::task::yield_now().await;
            assert!(!sending.is_finished());

            match cancellation {
                Cancellation::Key => {
                    shared.active_guard().remove(&key);
                    shared.cancel_notify.notify_waiters();
                }
                Cancellation::Epoch => {
                    shared.epoch.fetch_add(1, AtomicOrdering::SeqCst);
                    shared.active_guard().clear();
                    shared.cancel_notify.notify_waiters();
                }
                Cancellation::Shutdown => {
                    shared.running.store(false, AtomicOrdering::SeqCst);
                    shared.active_guard().clear();
                    shared.cancel_notify.notify_waiters();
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

    #[tokio::test]
    async fn test_foreign_timer_key_cannot_cancel_or_free_local_slot() {
        let (system, _) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let first = TimerScheduler::<TimerTestActor>::new(
            system.clone(),
            crate::ActorPath::from("/user/timer_a"),
            ActorInstanceId::next(),
            1,
        );
        let second = TimerScheduler::<TimerTestActor>::new(
            system,
            crate::ActorPath::from("/user/timer_b"),
            ActorInstanceId::next(),
            1,
        );
        first.set_accepting(true);
        second.set_accepting(true);

        let key_a = first
            .schedule_once(Duration::from_secs(3600), ())
            .expect("timer a");
        let key_b = second
            .schedule_once(Duration::from_secs(3600), ())
            .expect("timer b");
        assert_eq!(key_a.id, key_b.id);
        assert_ne!(key_a, key_b);

        second.cancel(key_a);
        assert!(second.lock_active().contains(&key_b));
        assert!(
            second.schedule_once(Duration::from_secs(3600), ()).is_err(),
            "foreign cancel must not release the local timer slot"
        );
        assert!(first.lock_active().contains(&key_a));

        second.cancel(key_b);
        assert!(second.schedule_once(Duration::from_secs(3600), ()).is_ok());
        assert!(first.lock_active().contains(&key_a));
        assert!(first.shutdown_and_wait().await);
        assert!(second.shutdown_and_wait().await);
    }
}
