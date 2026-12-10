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
        let heap = self.lock_heap();
        let mut cancelled = self.lock_cancelled();
        let mut active = self.lock_active();
        if active.remove(&key) {
            cancelled.insert(key);
        }
        // Keys for already-fired timers never reach the top again, so
        // without this the set would grow without bound on churn.
        if cancelled.len() > 1024 && cancelled.len() > heap.len() * 2 {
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
            let mut heap = self.lock_heap();
            let mut cancelled = self.lock_cancelled();
            let mut active = self.lock_active();
            heap.clear();
            cancelled.clear();
            active.clear();
        }
        self.notify.notify_one();
    }

    /// Stops the background task permanently (without waiting).
    pub(crate) fn shutdown(&self) {
        self.running.store(false, AtomicOrdering::SeqCst);
        self.accepting.store(false, AtomicOrdering::SeqCst);
        self.notify.notify_one();
    }

    /// Signals the background task to stop and waits up to one second for
    /// it to exit. Delivery revalidates the scheduler state and the actor
    /// incarnation, so a late task cannot target a stopped incarnation.
    pub(crate) async fn shutdown_and_wait(&self) {
        let notified = self.stopped.notified();
        self.shutdown();
        if self.has_task.load(AtomicOrdering::SeqCst) {
            let _ =
                tokio::time::timeout(Duration::from_secs(1), notified).await;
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
            active.remove(&entry.key);

            let is_active = !was_cancelled && entry.epoch == current_epoch;

            // Re-insert periodic timers with their next deadline. Periodic
            // timers created in an older epoch are discarded on this firing.
            // Coalesce stalls: if the system lagged more than one period,
            // schedule from now instead of chaining missed deadlines
            // (which would busy-loop firing expired timers back-to-back).
            if let Some(period) = entry.period
                && is_active
            {
                let now = tokio::time::Instant::now();
                let next = entry.deadline + period;
                let deadline = if next <= now { now + period } else { next };
                active.insert(entry.key);
                heap.push(TimerEntry {
                    deadline,
                    key: entry.key,
                    msg: entry.msg.clone(),
                    period: entry.period,
                    epoch: entry.epoch,
                });
            }

            if is_active {
                to_fire.push(entry);
            }
        }
    }

    for entry in to_fire {
        // Revalidate immediately before each delivery: `cancel_all`,
        // restart or termination may have happened after the extraction.
        if !state.running.load(AtomicOrdering::SeqCst)
            || state.epoch.load(AtomicOrdering::SeqCst) != current_epoch
            || entry.epoch != current_epoch
        {
            debug!(
                path = %state.path,
                "Timer epoch changed before delivery; discarding message"
            );
            continue;
        }
        match state
            .system
            .get_actor_checked::<A>(&state.path, state.instance)
            .await
        {
            Ok(actor_ref) => {
                if actor_ref.tell(entry.msg).await.is_err() {
                    debug!(
                        path = %state.path,
                        "Timer message could not be delivered; actor stopped"
                    );
                }
            }
            Err(_) => {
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
            scheduler.cancel(TimerKey::new(id));
        }

        assert!(
            scheduler.lock_cancelled().len() <= 1024,
            "stale cancelled keys must be swept"
        );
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
}
