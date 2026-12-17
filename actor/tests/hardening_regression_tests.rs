//! Integration regressions for actor-core hardening: message delivery,
//! timer identity, watch backpressure, cached children and fan-out.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, Error, Handler, Message,
    NotPersistentActor, OverflowStrategy, Response, TestSystem, TimerKey,
};
use test_log::test;
use tokio::sync::Notify;
use tracing::info_span;

async fn wait_count(counter: &Arc<AtomicUsize>, expected: usize) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while counter.load(Ordering::SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("condition was not reached before deadline");
}

// ---------------------------------------------------------------------------
// Message delivery moves payloads without cloning.
// ---------------------------------------------------------------------------

static PAYLOAD_CLONES: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Default)]
struct CountedPayload;

impl Clone for CountedPayload {
    fn clone(&self) -> Self {
        PAYLOAD_CLONES.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

#[derive(Debug, Clone)]
enum CloneMsg {
    Tell(CountedPayload),
    Ask(CountedPayload),
    Schedule,
    Fire(CountedPayload),
    Panic,
    GetCount,
}

impl Message for CloneMsg {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CloneResp {
    Count(usize),
    Ack,
}

impl Response for CloneResp {}

struct CloneActor {
    received: usize,
}

impl NotPersistentActor for CloneActor {}

#[async_trait]
impl Actor for CloneActor {
    type Message = CloneMsg;
    type Response = CloneResp;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CloneActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CloneActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: CloneMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CloneResp, Error> {
        match msg {
            CloneMsg::Tell(_) | CloneMsg::Ask(_) | CloneMsg::Fire(_) => {
                self.received += 1;
                Ok(CloneResp::Ack)
            }
            CloneMsg::Schedule => {
                ctx.schedule_once(
                    Duration::from_millis(10),
                    CloneMsg::Fire(CountedPayload),
                )?;
                Ok(CloneResp::Ack)
            }
            CloneMsg::Panic => panic!("intentional handler panic"),
            CloneMsg::GetCount => Ok(CloneResp::Count(self.received)),
        }
    }
}

#[test(tokio::test)]
async fn tell_ask_and_timer_move_payload_without_cloning() {
    let harness = TestSystem::start();
    let actor = harness
        .system()
        .create_root_actor("clone-actor", CloneActor { received: 0 })
        .await
        .expect("actor");

    PAYLOAD_CLONES.store(0, Ordering::SeqCst);
    actor.tell(CloneMsg::Tell(CountedPayload)).await.unwrap();
    assert!(matches!(
        actor.ask(CloneMsg::GetCount).await.unwrap(),
        CloneResp::Count(1)
    ));
    assert_eq!(PAYLOAD_CLONES.load(Ordering::SeqCst), 0);

    PAYLOAD_CLONES.store(0, Ordering::SeqCst);
    assert!(matches!(
        actor.ask(CloneMsg::Ask(CountedPayload)).await.unwrap(),
        CloneResp::Ack
    ));
    assert_eq!(PAYLOAD_CLONES.load(Ordering::SeqCst), 0);

    PAYLOAD_CLONES.store(0, Ordering::SeqCst);
    actor.tell(CloneMsg::Schedule).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(
                actor.ask(CloneMsg::GetCount).await.unwrap(),
                CloneResp::Count(3)
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("scheduled message must be delivered");
    assert_eq!(
        PAYLOAD_CLONES.load(Ordering::SeqCst),
        0,
        "one-shot timer delivery must not clone the payload"
    );

    // A panicking handler still answers the pending ask and keeps the actor
    // alive for subsequent messages.
    let err = actor.ask(CloneMsg::Panic).await.unwrap_err();
    assert!(matches!(err, Error::FunctionalCritical { .. }), "{err:?}");
    assert!(matches!(
        actor.ask(CloneMsg::GetCount).await.unwrap(),
        CloneResp::Count(3)
    ));
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Timer keys are bound to the scheduler incarnation.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct CrossTimerActor {
    fires: Arc<Mutex<Vec<u8>>>,
    last_key: Arc<Mutex<Option<TimerKey>>>,
}

impl NotPersistentActor for CrossTimerActor {}

#[derive(Debug, Clone)]
enum CrossTimerMsg {
    Schedule { delay_ms: u64, tag: u8 },
    Cancel(TimerKey),
    Fire(u8),
    GetFires,
}

impl Message for CrossTimerMsg {}

#[derive(Debug, Clone)]
enum CrossTimerResp {
    Key(TimerKey),
    Fires(Vec<u8>),
    Error(String),
    Ack,
}

impl Response for CrossTimerResp {}

#[async_trait]
impl Actor for CrossTimerActor {
    type Message = CrossTimerMsg;
    type Response = CrossTimerResp;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn max_timers() -> usize {
        1
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CrossTimerActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CrossTimerActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: CrossTimerMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CrossTimerResp, Error> {
        match msg {
            CrossTimerMsg::Schedule { delay_ms, tag } => {
                match ctx.schedule_once(
                    Duration::from_millis(delay_ms),
                    CrossTimerMsg::Fire(tag),
                ) {
                    Ok(key) => {
                        *self.last_key.lock().unwrap() = Some(key);
                        Ok(CrossTimerResp::Key(key))
                    }
                    Err(error) => Ok(CrossTimerResp::Error(error.to_string())),
                }
            }
            CrossTimerMsg::Cancel(key) => {
                ctx.cancel_timer(key);
                Ok(CrossTimerResp::Ack)
            }
            CrossTimerMsg::Fire(tag) => {
                self.fires.lock().unwrap().push(tag);
                Ok(CrossTimerResp::Ack)
            }
            CrossTimerMsg::GetFires => {
                Ok(CrossTimerResp::Fires(self.fires.lock().unwrap().clone()))
            }
        }
    }
}

fn cross_timer_actor() -> CrossTimerActor {
    CrossTimerActor {
        fires: Arc::new(Mutex::new(Vec::new())),
        last_key: Arc::new(Mutex::new(None)),
    }
}

async fn wait_fires(actor: &ActorRef<CrossTimerActor>, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(CrossTimerResp::Fires(fires)) =
                actor.ask(CrossTimerMsg::GetFires).await
                && fires == expected
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timer fires did not arrive");
}

#[test(tokio::test)]
async fn timer_key_from_another_actor_cannot_cancel_local_timer() {
    let harness = TestSystem::start();
    let a = harness
        .system()
        .create_root_actor("timer-a", cross_timer_actor())
        .await
        .unwrap();
    let b = harness
        .system()
        .create_root_actor("timer-b", cross_timer_actor())
        .await
        .unwrap();

    let CrossTimerResp::Key(key_a) = a
        .ask(CrossTimerMsg::Schedule {
            delay_ms: 40,
            tag: 1,
        })
        .await
        .unwrap()
    else {
        panic!("schedule a failed");
    };
    let CrossTimerResp::Key(key_b) = b
        .ask(CrossTimerMsg::Schedule {
            delay_ms: 40,
            tag: 2,
        })
        .await
        .unwrap()
    else {
        panic!("schedule b failed");
    };
    assert_ne!(key_a, key_b, "timer keys must include the actor instance");

    // B receives A's key: its cancel must be ignored and must not free B's
    // slot.
    b.ask(CrossTimerMsg::Cancel(key_a)).await.unwrap();
    let retry = b
        .ask(CrossTimerMsg::Schedule {
            delay_ms: 500,
            tag: 9,
        })
        .await
        .unwrap();
    match retry {
        CrossTimerResp::Error(message) => {
            assert!(
                message.contains("timer limit"),
                "unexpected schedule error: {message}"
            );
        }
        other => panic!("foreign cancel must not free a timer slot: {other:?}"),
    }
    wait_fires(&a, &[1]).await;
    wait_fires(&b, &[2]).await;

    // Cancelling the real owner key still frees capacity immediately.
    let CrossTimerResp::Key(key_c) = b
        .ask(CrossTimerMsg::Schedule {
            delay_ms: 500,
            tag: 3,
        })
        .await
        .unwrap()
    else {
        panic!("schedule c failed");
    };
    b.ask(CrossTimerMsg::Cancel(key_c)).await.unwrap();
    assert!(matches!(
        b.ask(CrossTimerMsg::Schedule {
            delay_ms: 10,
            tag: 4,
        })
        .await
        .unwrap(),
        CrossTimerResp::Key(_)
    ));
    wait_fires(&b, &[2, 4]).await;
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Watch notifications are non-blocking, tracked, and panic-safe.
// ---------------------------------------------------------------------------

struct UnitTarget;

impl NotPersistentActor for UnitTarget {}

#[async_trait]
impl Actor for UnitTarget {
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
        info_span!("UnitTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for UnitTarget {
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
enum WatchProbeMsg {
    Watch(ActorRef<UnitTarget>),
    WatchPanic(ActorRef<UnitTarget>),
    Block,
    Occupied,
    Terminated(ActorPath),
    List,
}

impl Message for WatchProbeMsg {}

#[derive(Debug, Clone)]
struct WatchList(Vec<ActorPath>);

impl Response for WatchList {}

struct WatchState {
    watched: AtomicUsize,
    watched_notify: Notify,
    entered: Notify,
    release: Notify,
    occupied: Notify,
    notifications: tokio::sync::Mutex<Vec<ActorPath>>,
}

macro_rules! watch_probe_actor {
    ($name:ident, $overflow:expr) => {
        struct $name {
            state: Arc<WatchState>,
        }

        impl NotPersistentActor for $name {}

        #[async_trait]
        impl Actor for $name {
            type Message = WatchProbeMsg;
            type Response = WatchList;
            type Event = ();
            type SinkEvent = ();
            type ChildError = Error;
            type ChildFault = Error;

            fn mailbox_capacity() -> usize {
                1
            }

            fn mailbox_overflow_strategy() -> OverflowStrategy {
                $overflow
            }

            fn get_span(
                id: &str,
                _parent_span: Option<tracing::Span>,
            ) -> tracing::Span {
                info_span!(stringify!($name), id = %id)
            }
        }

        #[async_trait]
        impl Handler<Self> for $name {
            async fn handle_message(
                &mut self,
                _sender: ActorPath,
                msg: WatchProbeMsg,
                ctx: &mut ActorContext<Self>,
            ) -> Result<WatchList, Error> {
                match msg {
                    WatchProbeMsg::Watch(target) => {
                        ctx.watch(&target, WatchProbeMsg::Terminated)
                            .await?;
                        self.state
                            .watched
                            .fetch_add(1, Ordering::SeqCst);
                        self.state.watched_notify.notify_waiters();
                    }
                    WatchProbeMsg::WatchPanic(target) => {
                        ctx.watch(&target, |_path| {
                            panic!("injected watch factory panic")
                        })
                        .await?;
                        self.state
                            .watched
                            .fetch_add(1, Ordering::SeqCst);
                        self.state.watched_notify.notify_waiters();
                    }
                    WatchProbeMsg::Block => {
                        self.state.entered.notify_one();
                        self.state.release.notified().await;
                    }
                    WatchProbeMsg::Occupied => {
                        self.state.occupied.notify_one();
                    }
                    WatchProbeMsg::Terminated(path) => {
                        self.state.notifications.lock().await.push(path);
                    }
                    WatchProbeMsg::List => {
                        return Ok(WatchList(
                            self.state.notifications.lock().await.clone(),
                        ));
                    }
                }
                Ok(WatchList(Vec::new()))
            }
        }
    };
}

watch_probe_actor!(BackpressureWatchProbe, OverflowStrategy::Backpressure);
watch_probe_actor!(DropNewestWatchProbe, OverflowStrategy::DropNewest);

fn watch_state() -> Arc<WatchState> {
    Arc::new(WatchState {
        watched: AtomicUsize::new(0),
        watched_notify: Notify::new(),
        entered: Notify::new(),
        release: Notify::new(),
        occupied: Notify::new(),
        notifications: tokio::sync::Mutex::new(Vec::new()),
    })
}

async fn wait_watched(state: &Arc<WatchState>, expected: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.watched.load(Ordering::SeqCst) < expected {
            state.watched_notify.notified().await;
        }
    })
    .await
    .expect("watch registration did not complete");
}

#[test(tokio::test)]
async fn full_watcher_mailbox_drops_notifications_without_blocking_targets() {
    let harness = TestSystem::start();
    let state = watch_state();
    let watcher = harness
        .system()
        .create_root_actor(
            "full-watcher",
            BackpressureWatchProbe {
                state: Arc::clone(&state),
            },
        )
        .await
        .unwrap();
    let mut targets = Vec::new();
    for index in 0..4 {
        let target = harness
            .system()
            .create_root_actor(&format!("watch-target-{index}"), UnitTarget)
            .await
            .unwrap();
        watcher
            .tell(WatchProbeMsg::Watch(target.clone()))
            .await
            .unwrap();
        targets.push(target);
    }
    wait_watched(&state, 4).await;

    // Block the handler, then fill its only mailbox slot.
    watcher.tell(WatchProbeMsg::Block).await.unwrap();
    let block = {
        let state = Arc::clone(&state);
        async move { state.entered.notified().await }
    };
    tokio::time::timeout(Duration::from_secs(2), block)
        .await
        .expect("watcher must enter blocked handler");
    watcher.tell(WatchProbeMsg::Occupied).await.unwrap();

    for target in &targets {
        tokio::time::timeout(Duration::from_secs(2), target.ask_stop())
            .await
            .expect("target stop must not block on a full watcher mailbox")
            .expect("target stop");
    }

    state.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), state.occupied.notified())
        .await
        .expect("queued message must drain");
    let WatchList(list) = watcher.ask(WatchProbeMsg::List).await.unwrap();
    assert!(
        list.is_empty(),
        "notifications dropped under backpressure must not be replayed: {list:?}"
    );
    assert!(!watcher.is_closed());
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn drop_newest_watcher_rejects_without_deadlock() {
    let harness = TestSystem::start();
    let state = watch_state();
    let watcher = harness
        .system()
        .create_root_actor(
            "drop-watcher",
            DropNewestWatchProbe {
                state: Arc::clone(&state),
            },
        )
        .await
        .unwrap();
    let target = harness
        .system()
        .create_root_actor("drop-target", UnitTarget)
        .await
        .unwrap();
    watcher
        .tell(WatchProbeMsg::Watch(target.clone()))
        .await
        .unwrap();
    wait_watched(&state, 1).await;

    watcher.tell(WatchProbeMsg::Block).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), state.entered.notified())
        .await
        .expect("blocked handler");
    watcher.tell(WatchProbeMsg::Occupied).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), target.ask_stop())
        .await
        .expect("target stop with full DropNewest mailbox")
        .expect("target stop");
    state.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), state.occupied.notified())
        .await
        .expect("queued message drained");
    let WatchList(list) = watcher.ask(WatchProbeMsg::List).await.unwrap();
    assert!(
        list.is_empty(),
        "full DropNewest mailbox dropped notification"
    );
    assert!(!watcher.is_closed());
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn panicking_watch_factory_is_contained() {
    let harness = TestSystem::start();
    let state = watch_state();
    let watcher = harness
        .system()
        .create_root_actor(
            "panic-watcher",
            BackpressureWatchProbe {
                state: Arc::clone(&state),
            },
        )
        .await
        .unwrap();
    let bad_target = harness
        .system()
        .create_root_actor("bad-target", UnitTarget)
        .await
        .unwrap();
    let good_target = harness
        .system()
        .create_root_actor("good-target", UnitTarget)
        .await
        .unwrap();

    watcher
        .tell(WatchProbeMsg::WatchPanic(bad_target.clone()))
        .await
        .unwrap();
    wait_watched(&state, 1).await;
    watcher
        .tell(WatchProbeMsg::Watch(good_target.clone()))
        .await
        .unwrap();
    wait_watched(&state, 2).await;

    bad_target.ask_stop().await.unwrap();
    good_target.ask_stop().await.unwrap();
    let good_path = ActorPath::from("/user/good-target");
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let WatchList(list) =
                watcher.ask(WatchProbeMsg::List).await.unwrap();
            if list.contains(&good_path) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("normal watch notification must still be delivered");
    let WatchList(list) = watcher.ask(WatchProbeMsg::List).await.unwrap();
    assert_eq!(list, vec![good_path]);
    assert!(!watcher.is_closed());
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Spawned task bursts are aborted and joined on actor stop.
// ---------------------------------------------------------------------------

struct BurstDropGuard(Arc<AtomicUsize>);

impl Drop for BurstDropGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct BurstActor {
    started: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

#[derive(Debug, Clone)]
enum BurstMsg {
    Spawn(usize),
}

impl Message for BurstMsg {}

impl NotPersistentActor for BurstActor {}

#[async_trait]
impl Actor for BurstActor {
    type Message = BurstMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BurstActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for BurstActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: BurstMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            BurstMsg::Spawn(count) => {
                for _ in 0..count {
                    let started = Arc::clone(&self.started);
                    let dropped = Arc::clone(&self.dropped);
                    ctx.spawn(async move {
                        let _guard = BurstDropGuard(dropped);
                        started.fetch_add(1, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                    });
                }
            }
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn large_spawn_burst_is_aborted_and_joined_on_stop() {
    let harness = TestSystem::start();
    let started = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let actor = harness
        .system()
        .create_root_actor(
            "burst",
            BurstActor {
                started: Arc::clone(&started),
                dropped: Arc::clone(&dropped),
            },
        )
        .await
        .unwrap();
    let count = 5_000;
    actor.tell(BurstMsg::Spawn(count)).await.unwrap();
    wait_count(&started, count).await;
    tokio::time::timeout(Duration::from_secs(5), actor.ask_stop())
        .await
        .expect("stopping actor with many tasks must not hang")
        .expect("stop actor");
    assert_eq!(dropped.load(Ordering::SeqCst), count);

    // Subsequent spawns are rejected/aborted; the actor is fully closed.
    assert!(actor.is_closed());
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Many children stop while the parent handler is blocked.
// ---------------------------------------------------------------------------

struct ChildWorker;

impl NotPersistentActor for ChildWorker {}

#[async_trait]
impl Actor for ChildWorker {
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
        info_span!("ChildWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for ChildWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

struct ChildParent {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[derive(Debug, Clone)]
enum ParentMsg {
    Spawn(usize),
    Block,
    Errors,
}

impl Message for ParentMsg {}

#[derive(Debug, Clone)]
struct ParentReply(usize);

impl Response for ParentReply {}

impl NotPersistentActor for ChildParent {}

#[async_trait]
impl Actor for ChildParent {
    type Message = ParentMsg;
    type Response = ParentReply;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ChildParent", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for ChildParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: ParentMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ParentReply, Error> {
        match msg {
            ParentMsg::Spawn(count) => {
                for index in 0..count {
                    ctx.create_child(&format!("child-{index}"), ChildWorker)
                        .await?;
                }
                Ok(ParentReply(count))
            }
            ParentMsg::Block => {
                self.entered.notify_one();
                self.release.notified().await;
                Ok(ParentReply(0))
            }
            ParentMsg::Errors => Ok(ParentReply(0)),
        }
    }
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn many_children_stop_deterministically_while_parent_is_blocked() {
    let harness = TestSystem::start();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let parent = harness
        .system()
        .create_root_actor(
            "child-parent",
            ChildParent {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    let children = 64;
    assert!(matches!(
        parent.ask(ParentMsg::Spawn(children)).await.unwrap(),
        ParentReply(count) if count == children
    ));
    assert!(matches!(
        parent.ask(ParentMsg::Errors).await.unwrap(),
        ParentReply(0)
    ));

    parent.tell(ParentMsg::Block).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("parent blocked");
    let mut refs = Vec::new();
    for index in 0..children {
        let path = ActorPath::from(
            format!("/user/child-parent/child-{index}").as_str(),
        );
        let child: ActorRef<ChildWorker> =
            harness.system().get_actor(&path).await.unwrap();
        refs.push(child);
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        for child in &refs {
            child.ask_stop().await.expect("child stop");
        }
    })
    .await
    .expect("children must stop while parent handler is blocked");
    for child in &refs {
        assert!(child.is_closed());
    }
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), parent.ask(ParentMsg::Errors))
        .await
        .expect("parent unblocked")
        .expect("parent alive");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Cached child handles invalidate across child incarnations.
// ---------------------------------------------------------------------------

struct CacheChild;

impl NotPersistentActor for CacheChild {}

#[async_trait]
impl Actor for CacheChild {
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
        info_span!("CacheChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CacheChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

struct CacheParent;

#[derive(Debug, Clone)]
enum CacheMsg {
    Ensure,
    Check,
    CheckMissing,
}

impl Message for CacheMsg {}

#[derive(Debug, Clone)]
enum CacheResp {
    Instance(u64),
    Missing,
}

impl Response for CacheResp {}

impl NotPersistentActor for CacheParent {}

#[async_trait]
impl Actor for CacheParent {
    type Message = CacheMsg;
    type Response = CacheResp;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CacheParent", id = %id)
    }
}

fn encode_instance(id: ave_actors_actor::ActorInstanceId) -> u64 {
    id.get()
}

#[async_trait]
impl Handler<Self> for CacheParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: CacheMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CacheResp, Error> {
        match msg {
            CacheMsg::Ensure => {
                let child = match ctx.get_child::<CacheChild>("child").await {
                    Ok(child) => child,
                    Err(_) => ctx.create_child("child", CacheChild).await?,
                };
                Ok(CacheResp::Instance(encode_instance(child.instance_id())))
            }
            CacheMsg::Check => {
                let child = ctx.cached_child::<CacheChild>("child").await?;
                Ok(CacheResp::Instance(encode_instance(child.instance_id())))
            }
            CacheMsg::CheckMissing => {
                match ctx.cached_child::<CacheChild>("missing").await {
                    Ok(_) => Ok(CacheResp::Instance(0)),
                    Err(Error::NotFound { .. }) => Ok(CacheResp::Missing),
                    Err(other) => Err(other),
                }
            }
        }
    }
}

#[test(tokio::test)]
async fn cached_child_tracks_replacement_and_missing_child_errors() {
    let harness = TestSystem::start();
    let parent = harness
        .system()
        .create_root_actor("cache-parent", CacheParent)
        .await
        .unwrap();
    let CacheResp::Instance(first) =
        parent.ask(CacheMsg::Ensure).await.unwrap()
    else {
        panic!("first child missing");
    };
    let CacheResp::Instance(cached) =
        parent.ask(CacheMsg::Check).await.unwrap()
    else {
        panic!("first cached child missing");
    };
    assert_eq!(first, cached);
    assert!(matches!(
        parent.ask(CacheMsg::CheckMissing).await.unwrap(),
        CacheResp::Missing
    ));

    let path = ActorPath::from("/user/cache-parent/child");
    let old_child: ActorRef<CacheChild> =
        harness.system().get_actor(&path).await.unwrap();
    old_child.ask_stop().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while harness
            .system()
            .get_actor::<CacheChild>(&path)
            .await
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("old child must unregister");
    let CacheResp::Instance(second) =
        parent.ask(CacheMsg::Ensure).await.unwrap()
    else {
        panic!("replacement child missing");
    };
    let CacheResp::Instance(cached_second) =
        parent.ask(CacheMsg::Check).await.unwrap()
    else {
        panic!("replacement cached child missing");
    };
    assert_eq!(second, cached_second);
    assert_ne!(first, second);
    harness.shutdown().await;
}
