//! Regression tests for lifecycle, incarnation and messaging behavior.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ActorSystemConfig, ChildAction,
    Error, Event, Handler, IntervalStrategy, Message, NoIntervalStrategy,
    NotPersistentActor, Response, Router, RoutingStrategy, Strategy,
    SupervisionStrategy, TestSystem,
};
use serde::{Deserialize, Serialize};
use test_log::test;
use tokio::sync::Notify;
use tracing::info_span;

// ---------------------------------------------------------------------------
// Completion waits for post_stop and every ask_stop succeeds
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct CompletionActor {
    post_started: Arc<Notify>,
    post_release: Arc<Notify>,
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for CompletionActor {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UnitMsg;

impl Message for UnitMsg {}

impl Event for UnitMsg {}

#[async_trait]
impl Actor for CompletionActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CompletionActor", id = %id)
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.post_stops.fetch_add(1, Ordering::SeqCst);
        self.post_started.notify_one();
        self.post_release.notified().await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for CompletionActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_closed_waits_for_post_stop_and_all_ask_stops_succeed() {
    let harness = TestSystem::start();
    let system = harness.system();
    let post_started = Arc::new(Notify::new());
    let post_release = Arc::new(Notify::new());
    let post_stops = Arc::new(AtomicUsize::new(0));
    let actor = CompletionActor {
        post_started: Arc::clone(&post_started),
        post_release: Arc::clone(&post_release),
        post_stops: Arc::clone(&post_stops),
    };
    let actor_ref =
        system.create_root_actor("completion", actor).await.unwrap();

    let stop_ref = actor_ref.clone();
    let stop_task = tokio::spawn(async move { stop_ref.ask_stop().await });
    tokio::time::timeout(Duration::from_secs(2), post_started.notified())
        .await
        .expect("post_stop must start");
    assert!(
        !actor_ref.is_closed(),
        "closed() must not complete while post_stop is blocked"
    );

    // Many concurrent stop requests share the same completion; none may
    // fail with a lost acknowledgement.
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let actor_ref = actor_ref.clone();
        set.spawn(async move { actor_ref.ask_stop().await });
    }
    assert_eq!(
        set.len(),
        32,
        "all ask_stop calls must still be waiting for cleanup"
    );

    post_release.notify_one();
    assert!(stop_task.await.expect("stop task").is_ok());
    while let Some(outcome) = set.join_next().await {
        assert!(
            outcome.expect("ask_stop task").is_ok(),
            "every ask_stop must return Ok"
        );
    }
    tokio::time::timeout(Duration::from_secs(2), actor_ref.closed())
        .await
        .expect("closed must complete after post_stop");
    assert_eq!(post_stops.load(Ordering::SeqCst), 1);
    assert!(matches!(
        system.get_actor::<CompletionActor>(&actor_ref.path()).await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A recreated watcher gets only its own termination notification
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum WatchMsg {
    Watch(ActorRef<TargetActor>),
    Terminated(ActorPath),
}

impl Message for WatchMsg {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct WatchResponse {
    paths: Vec<ActorPath>,
}

impl Response for WatchResponse {}

#[derive(Clone)]
struct WatchActor {
    notifications: Arc<Mutex<Vec<ActorPath>>>,
}

impl NotPersistentActor for WatchActor {}

#[async_trait]
impl Actor for WatchActor {
    type Message = WatchMsg;
    type Response = WatchResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("WatchActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for WatchActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: WatchMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<WatchResponse, Error> {
        match msg {
            WatchMsg::Watch(target) => {
                ctx.watch(&target, WatchMsg::Terminated).await?;
            }
            WatchMsg::Terminated(path) => {
                self.notifications.lock().unwrap().push(path);
            }
        }
        Ok(WatchResponse {
            paths: self.notifications.lock().unwrap().clone(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum TargetMsg {
    Stop,
    Ping,
}

impl Message for TargetMsg {}

#[derive(Clone)]
struct TargetActor;

impl NotPersistentActor for TargetActor {}

#[async_trait]
impl Actor for TargetActor {
    type Message = TargetMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("TargetActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for TargetActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: TargetMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, TargetMsg::Stop) {
            ctx.stop(None).await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_recreated_watcher_gets_only_its_own_termination() {
    let harness = TestSystem::start();
    let system = harness.system();
    let target = system
        .create_root_actor("target", TargetActor)
        .await
        .unwrap();

    let old_notifications = Arc::new(Mutex::new(Vec::new()));
    let old_watcher = system
        .create_root_actor(
            "watcher",
            WatchActor {
                notifications: Arc::clone(&old_notifications),
            },
        )
        .await
        .unwrap();
    old_watcher
        .ask(WatchMsg::Watch(target.clone()))
        .await
        .unwrap();
    old_watcher.ask_stop().await.unwrap();

    let new_notifications = Arc::new(Mutex::new(Vec::new()));
    let new_watcher = system
        .create_root_actor(
            "watcher",
            WatchActor {
                notifications: Arc::clone(&new_notifications),
            },
        )
        .await
        .unwrap();
    new_watcher
        .ask(WatchMsg::Watch(target.clone()))
        .await
        .unwrap();

    target.tell(TargetMsg::Stop).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), target.closed())
        .await
        .expect("target must stop");

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if new_notifications.lock().unwrap().len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("new watcher must receive exactly one notification");
    assert_eq!(
        new_notifications.lock().unwrap().as_slice(),
        &[target.path()]
    );
    assert!(
        old_notifications.lock().unwrap().is_empty(),
        "the terminated incarnation must not receive the new notification"
    );

    harness.shutdown().await;
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_watch_rechecks_termination_before_completion() {
    let mut config = ActorSystemConfig::default();
    config.max_watchers_per_actor = 1;
    let harness = TestSystem::start_with_config(config).unwrap();
    let system = harness.system();
    let target = system
        .create_root_actor("watch-gap-target", TargetActor)
        .await
        .unwrap();
    let notifications = Arc::new(Mutex::new(Vec::new()));
    let watcher = system
        .create_root_actor(
            "watch-gap-watcher",
            WatchActor {
                notifications: Arc::clone(&notifications),
            },
        )
        .await
        .unwrap();

    // Stop with no watchers registered, then install the watch after
    // notify_watchers but before completion.cancel().
    let failpoint = target.arm_termination_failpoint_for_tests();
    let stopping = target.clone();
    let stop_task = tokio::spawn(async move { stopping.ask_stop().await });
    failpoint.wait().expect("termination failpoint");
    assert!(!target.is_closed());
    watcher.ask(WatchMsg::Watch(target.clone())).await.unwrap();
    failpoint.release();
    stop_task.await.unwrap().unwrap();
    target.closed().await;

    tokio::time::timeout(Duration::from_secs(2), async {
        while notifications.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("watch registered during termination must be notified");
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(notifications.lock().unwrap().as_slice(), &[target.path()]);

    // With room for only one watcher, another courtesy watch succeeds only if
    // the first recheck removed its entry instead of leaving stale residue.
    let second_notifications = Arc::new(Mutex::new(Vec::new()));
    let second_watcher = system
        .create_root_actor(
            "watch-gap-second-watcher",
            WatchActor {
                notifications: Arc::clone(&second_notifications),
            },
        )
        .await
        .unwrap();
    second_watcher
        .ask(WatchMsg::Watch(target.clone()))
        .await
        .expect("the first watch must not leave an index entry");
    tokio::time::timeout(Duration::from_secs(2), async {
        while second_notifications.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("second courtesy notification must arrive");
    assert_eq!(
        second_notifications.lock().unwrap().as_slice(),
        &[target.path()]
    );
    assert_eq!(notifications.lock().unwrap().len(), 1);

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// stop_timeout aborts the runner and unregisters the actor
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct BlockingChild {
    release: Arc<Notify>,
}

impl NotPersistentActor for BlockingChild {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BlockMsg;

impl Message for BlockMsg {}

#[async_trait]
impl Actor for BlockingChild {
    type Message = BlockMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BlockingChild", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }
}

#[async_trait]
impl Handler<Self> for BlockingChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: BlockMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.release.notified().await;
        Ok(())
    }
}

#[derive(Clone)]
struct BlockingParent {
    release: Arc<Notify>,
}

impl NotPersistentActor for BlockingParent {}

#[async_trait]
impl Actor for BlockingParent {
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
        info_span!("BlockingParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let child = BlockingChild {
            release: Arc::clone(&self.release),
        };
        let child_ref = ctx.create_child("blocked", child).await?;
        child_ref.tell(BlockMsg).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BlockingParent {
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
async fn test_stop_timeout_aborts_and_unregisters() {
    let harness = TestSystem::start();
    let system = harness.system();
    let release = Arc::new(Notify::new());
    let parent = system
        .create_root_actor(
            "parent",
            BlockingParent {
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    let child_path = ActorPath::from("/user/parent/blocked");
    let child: ActorRef<BlockingChild> =
        system.get_actor(&child_path).await.unwrap();

    parent.ask_stop().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), child.closed())
        .await
        .expect("aborted child must still complete its cleanup");
    assert!(matches!(
        system.get_actor::<BlockingChild>(&child_path).await,
        Err(Error::NotFound { .. })
    ));

    release.notify_waiters();
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Self-stop is non-blocking with a full stop channel
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct SelfStopActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for SelfStopActor {}

#[async_trait]
impl Actor for SelfStopActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SelfStopActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for SelfStopActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        ctx.stop(None).await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_self_stop_does_not_deadlock_with_many_stop_requests() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let actor = system
        .create_root_actor(
            "self_stop",
            SelfStopActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();

    actor.tell(UnitMsg).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("handler must start");
    for _ in 0..32 {
        actor.tell_stop().await;
    }
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), actor.ask_stop())
        .await
        .expect("self-stop must not deadlock")
        .expect("ask_stop must succeed");

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// ChildAction::Stop runs post_stop; Restart is forced
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
enum FaultMsg {
    Fail,
    Ping,
}

impl Message for FaultMsg {}

#[derive(Clone)]
struct FaultChild {
    post_stops: Arc<AtomicUsize>,
    restarts: Arc<AtomicUsize>,
}

impl NotPersistentActor for FaultChild {}

#[async_trait]
impl Actor for FaultChild {
    type Message = FaultMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FaultChild", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        // Deliberately Stop: a parent's explicit Restart must override it.
        SupervisionStrategy::Stop
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.post_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for FaultChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FaultMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FaultMsg::Fail)
            && let Ok(parent) = ctx.get_parent::<StopParent>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "child fault".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct StopParent {
    child: Arc<Mutex<Option<ActorRef<FaultChild>>>>,
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for StopParent {}

#[async_trait]
impl Actor for StopParent {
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
        info_span!("StopParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let child = FaultChild {
            post_stops: Arc::clone(&self.post_stops),
            restarts: Arc::new(AtomicUsize::new(0)),
        };
        let child_ref = ctx.create_child("child", child).await?;
        *self.child.lock().unwrap() = Some(child_ref);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for StopParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        ChildAction::Stop
    }
}

#[test(tokio::test)]
async fn test_child_action_stop_runs_post_stop() {
    let harness = TestSystem::start();
    let system = harness.system();
    let post_stops = Arc::new(AtomicUsize::new(0));
    let parent = system
        .create_root_actor(
            "stop_parent",
            StopParent {
                child: Arc::new(Mutex::new(None)),
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await
        .unwrap();
    let child: ActorRef<FaultChild> = system
        .get_actor(&ActorPath::from("/user/stop_parent/child"))
        .await
        .unwrap();

    child.tell(FaultMsg::Fail).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), child.closed())
        .await
        .expect("child must stop after ChildAction::Stop");
    assert_eq!(
        post_stops.load(Ordering::SeqCst),
        1,
        "ChildAction::Stop must run post_stop"
    );
    assert!(matches!(
        system
            .get_actor::<FaultChild>(&ActorPath::from(
                "/user/stop_parent/child"
            ))
            .await,
        Err(Error::NotFound { .. })
    ));

    // The parent is still alive and serving.
    parent.tell(()).await.unwrap();
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_aborting_parent_aborts_stuck_child() {
    let harness = TestSystem::start();
    let release = Arc::new(Notify::new());
    let parent = harness
        .system()
        .create_root_actor(
            "abort_stuck_parent",
            BlockingParent {
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    let child_path = ActorPath::from("/user/abort_stuck_parent/blocked");
    let child: ActorRef<BlockingChild> =
        harness.system().get_actor(&child_path).await.unwrap();

    parent.abort().await;
    tokio::time::timeout(Duration::from_secs(3), child.closed())
        .await
        .expect("aborted parent must abort its stuck child after the grace");
    assert!(matches!(
        harness
            .system()
            .get_actor::<BlockingChild>(&child_path)
            .await,
        Err(Error::NotFound { .. })
    ));

    release.notify_waiters();
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_aborting_parent_stops_responsive_child() {
    let harness = TestSystem::start();
    let system = harness.system();
    let parent = system
        .create_root_actor(
            "abort_signal_parent",
            StopParent {
                child: Arc::new(Mutex::new(None)),
                post_stops: Arc::new(AtomicUsize::new(0)),
            },
        )
        .await
        .unwrap();
    let child_path = ActorPath::from("/user/abort_signal_parent/child");
    let child: ActorRef<FaultChild> =
        system.get_actor(&child_path).await.unwrap();

    parent.abort().await;
    tokio::time::timeout(Duration::from_secs(2), child.closed())
        .await
        .expect("aborted parent must signal its responsive child");
    assert!(matches!(
        system.get_actor::<FaultChild>(&child_path).await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

#[derive(Clone)]
struct RestartFaultChild;

impl NotPersistentActor for RestartFaultChild {}

#[async_trait]
impl Actor for RestartFaultChild {
    type Message = FaultMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RestartFaultChild", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Stop
    }
}

#[async_trait]
impl Handler<Self> for RestartFaultChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FaultMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FaultMsg::Fail)
            && let Ok(parent) = ctx.get_parent::<RestartParent>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "forced restart".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct RestartParent;

impl NotPersistentActor for RestartParent {}

#[async_trait]
impl Actor for RestartParent {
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
        info_span!("RestartParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("child", RestartFaultChild).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for RestartParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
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
async fn test_child_action_restart_forces_restart_over_local_stop() {
    let harness = TestSystem::start();
    let system = harness.system();
    let _parent = system
        .create_root_actor("restart_parent", RestartParent)
        .await
        .unwrap();
    let child: ActorRef<RestartFaultChild> = system
        .get_actor(&ActorPath::from("/user/restart_parent/child"))
        .await
        .unwrap();

    child.tell(FaultMsg::Fail).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if child.ask(FaultMsg::Ping).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("forced restart must keep the child alive");

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Messages accepted before a fault are preserved exactly once
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct PreserveChild {
    seen: Arc<Mutex<Vec<u32>>>,
}

impl NotPersistentActor for PreserveChild {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PreserveMsg(u32);

impl Message for PreserveMsg {}

#[async_trait]
impl Actor for PreserveChild {
    type Message = PreserveMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PreserveChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for PreserveChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: PreserveMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.seen.lock().unwrap().push(msg.0);
        if msg.0 == 1
            && let Ok(parent) = ctx.get_parent::<Router<PreserveChild>>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "preserve test".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_restart_preserves_accepted_messages() {
    let harness = TestSystem::start();
    let system = harness.system();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let _router = system
        .create_root_actor(
            "preserve",
            Router::pooled(
                vec![PreserveChild {
                    seen: Arc::clone(&seen),
                }],
                RoutingStrategy::RoundRobin,
            ),
        )
        .await
        .unwrap();
    let child: ActorRef<PreserveChild> = system
        .get_actor(&ActorPath::from("/user/preserve/pool-0"))
        .await
        .unwrap();

    child.tell(PreserveMsg(1)).await.unwrap();
    child.tell(PreserveMsg(2)).await.unwrap();
    child.tell(PreserveMsg(3)).await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if seen.lock().unwrap().len() == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("all accepted messages must be processed after restart");
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A panicking is_critical cannot abort shutdown
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct CriticalPanicActor;

impl NotPersistentActor for CriticalPanicActor {}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum PanicMsg {
    Normal,
    PanicCritical,
}

impl Message for PanicMsg {
    fn is_critical(&self) -> bool {
        if matches!(self, Self::PanicCritical) {
            panic!("is_critical panic");
        }
        false
    }
}

#[async_trait]
impl Actor for CriticalPanicActor {
    type Message = PanicMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CriticalPanicActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CriticalPanicActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: PanicMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_is_critical_panic_does_not_abort_shutdown() {
    let harness = TestSystem::start();
    let system = harness.system();
    let actor = system
        .create_root_actor("critical_panic", CriticalPanicActor)
        .await
        .unwrap();
    actor.tell(PanicMsg::PanicCritical).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), actor.ask(PanicMsg::Normal))
        .await
        .expect("runner must survive a panicking is_critical")
        .expect("normal message must still be handled");

    tokio::time::timeout(Duration::from_secs(2), actor.ask_stop())
        .await
        .expect("shutdown must not be aborted by is_critical panic")
        .expect("ask_stop must succeed");
    assert!(matches!(
        system.get_actor::<CriticalPanicActor>(&actor.path()).await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Child startup retry
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct FlakyChild {
    attempts: Arc<AtomicUsize>,
    restarts: Arc<AtomicUsize>,
    fail_first: Arc<AtomicBool>,
}

impl NotPersistentActor for FlakyChild {}

#[async_trait]
impl Actor for FlakyChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FlakyChild", id = %id)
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
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_first.swap(false, Ordering::SeqCst) {
            return Err(Error::Functional {
                description: "first start fails".to_owned(),
            });
        }
        Ok(())
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        // Mirror the default delegation so the second start attempt is
        // observable in `attempts`.
        self.pre_start(ctx).await
    }
}

#[async_trait]
impl Handler<Self> for FlakyChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Clone)]
struct FlakyParent {
    child: FlakyChild,
}

impl NotPersistentActor for FlakyParent {}

#[async_trait]
impl Actor for FlakyParent {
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
        info_span!("FlakyParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("flaky", self.child.clone()).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for FlakyParent {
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
async fn test_child_startup_retry() {
    let harness = TestSystem::start();
    let system = harness.system();
    let attempts = Arc::new(AtomicUsize::new(0));
    let restarts = Arc::new(AtomicUsize::new(0));
    let child = FlakyChild {
        attempts: Arc::clone(&attempts),
        restarts: Arc::clone(&restarts),
        fail_first: Arc::new(AtomicBool::new(true)),
    };
    let _parent = system
        .create_root_actor("flaky_parent", FlakyParent { child })
        .await
        .expect("create_child must wait through the startup retry");
    let child_ref: ActorRef<FlakyChild> = system
        .get_actor(&ActorPath::from("/user/flaky_parent/flaky"))
        .await
        .unwrap();
    child_ref.tell(UnitMsg).await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(restarts.load(Ordering::SeqCst), 1);

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Stop during retry backoff runs the full shutdown pipeline
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct BackoffChild {
    pre_stops: Arc<AtomicUsize>,
    post_stops: Arc<AtomicUsize>,
    pre_stop_entered: Arc<Notify>,
    pre_stop_release: Arc<Notify>,
}

impl NotPersistentActor for BackoffChild {}

#[async_trait]
impl Actor for BackoffChild {
    type Message = FaultMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BackoffChild", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::Interval(IntervalStrategy::new(
            3,
            Duration::from_secs(3600),
        )))
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.pre_stops.fetch_add(1, Ordering::SeqCst);
        self.pre_stop_entered.notify_one();
        self.pre_stop_release.notified().await;
        Ok(())
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.post_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BackoffChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FaultMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FaultMsg::Fail)
            && let Ok(parent) = ctx.get_parent::<DelegateParent>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "backoff fault".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct DelegateParent {
    pre_stop_entered: Arc<Notify>,
    pre_stop_release: Arc<Notify>,
    pre_stops: Arc<AtomicUsize>,
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for DelegateParent {}

#[async_trait]
impl Actor for DelegateParent {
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
        info_span!("DelegateParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let child = BackoffChild {
            pre_stops: Arc::clone(&self.pre_stops),
            post_stops: Arc::clone(&self.post_stops),
            pre_stop_entered: Arc::clone(&self.pre_stop_entered),
            pre_stop_release: Arc::clone(&self.pre_stop_release),
        };
        ctx.create_child("backoff", child).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for DelegateParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        ChildAction::Delegate
    }
}

#[test(tokio::test)]
async fn test_stop_during_backoff_runs_full_pipeline() {
    let harness = TestSystem::start();
    let system = harness.system();
    let pre_stop_entered = Arc::new(Notify::new());
    let pre_stop_release = Arc::new(Notify::new());
    let pre_stops = Arc::new(AtomicUsize::new(0));
    let post_stops = Arc::new(AtomicUsize::new(0));
    let _parent = system
        .create_root_actor(
            "delegate_parent",
            DelegateParent {
                pre_stop_entered: Arc::clone(&pre_stop_entered),
                pre_stop_release: Arc::clone(&pre_stop_release),
                pre_stops: Arc::clone(&pre_stops),
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await
        .unwrap();
    let child: ActorRef<BackoffChild> = system
        .get_actor(&ActorPath::from("/user/delegate_parent/backoff"))
        .await
        .unwrap();

    child.tell(FaultMsg::Fail).await.unwrap();
    // The fault path enters pre_stop before it reaches the retry backoff.
    // Keep it blocked, queue the stop, then release: the queued stop is
    // selected as soon as the supervisor enters the backoff wait.
    tokio::time::timeout(Duration::from_secs(2), pre_stop_entered.notified())
        .await
        .expect("fault path must reach pre_stop");
    child.tell_stop().await;
    pre_stop_release.notify_one();
    child.ask_stop().await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), child.closed())
        .await
        .expect("stop during backoff must complete");
    assert_eq!(pre_stops.load(Ordering::SeqCst), 1);
    assert_eq!(
        post_stops.load(Ordering::SeqCst),
        1,
        "stop during backoff must run post_stop"
    );
    assert!(matches!(
        system
            .get_actor::<BackoffChild>(&ActorPath::from(
                "/user/delegate_parent/backoff"
            ))
            .await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A failed startup does not run post_stop
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct StartupFailActor {
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for StartupFailActor {}

#[async_trait]
impl Actor for StartupFailActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("StartupFailActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Err(Error::Functional {
            description: "startup failed".to_owned(),
        })
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.post_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for StartupFailActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_failed_startup_does_not_run_post_stop() {
    let harness = TestSystem::start();
    let system = harness.system();
    let post_stops = Arc::new(AtomicUsize::new(0));
    let result = system
        .create_root_actor(
            "startup_fail",
            StartupFailActor {
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(
        post_stops.load(Ordering::SeqCst),
        0,
        "post_stop must not run when the actor never reached Started"
    );

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// pre_restart panic and timeout terminate cleanly
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct PanicRestartChild;

impl NotPersistentActor for PanicRestartChild {}

#[async_trait]
impl Actor for PanicRestartChild {
    type Message = FaultMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PanicRestartChild", id = %id)
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        panic!("pre_restart panic");
    }
}

#[async_trait]
impl Handler<Self> for PanicRestartChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FaultMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FaultMsg::Fail)
            && let Ok(parent) =
                ctx.get_parent::<Router<PanicRestartChild>>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "panic restart".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_pre_restart_panic_terminates_cleanly() {
    let harness = TestSystem::start();
    let system = harness.system();
    let _router = system
        .create_root_actor(
            "panic_restart",
            Router::pooled(
                vec![PanicRestartChild],
                RoutingStrategy::RoundRobin,
            ),
        )
        .await
        .unwrap();
    let child: ActorRef<PanicRestartChild> = system
        .get_actor(&ActorPath::from("/user/panic_restart/pool-0"))
        .await
        .unwrap();

    child.tell(FaultMsg::Fail).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), child.closed())
        .await
        .expect("panicking pre_restart must not leave a zombie runner");
    assert!(matches!(
        system
            .get_actor::<PanicRestartChild>(&ActorPath::from(
                "/user/panic_restart/pool-0"
            ))
            .await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

#[derive(Clone)]
struct TimeoutRestartChild {
    release: Arc<Notify>,
}

impl NotPersistentActor for TimeoutRestartChild {}

#[async_trait]
impl Actor for TimeoutRestartChild {
    type Message = FaultMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("TimeoutRestartChild", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(Duration::from_millis(50))
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.release.notified().await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for TimeoutRestartChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FaultMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FaultMsg::Fail)
            && let Ok(parent) =
                ctx.get_parent::<Router<TimeoutRestartChild>>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "timeout restart".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_pre_restart_timeout_terminates_cleanly() {
    let harness = TestSystem::start();
    let system = harness.system();
    let release = Arc::new(Notify::new());
    let _router = system
        .create_root_actor(
            "timeout_restart",
            Router::pooled(
                vec![TimeoutRestartChild {
                    release: Arc::clone(&release),
                }],
                RoutingStrategy::RoundRobin,
            ),
        )
        .await
        .unwrap();
    let child: ActorRef<TimeoutRestartChild> = system
        .get_actor(&ActorPath::from("/user/timeout_restart/pool-0"))
        .await
        .unwrap();

    child.tell(FaultMsg::Fail).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), child.closed())
        .await
        .expect("timed-out pre_restart must not leave a zombie runner");
    assert!(matches!(
        system
            .get_actor::<TimeoutRestartChild>(&ActorPath::from(
                "/user/timeout_restart/pool-0"
            ))
            .await,
        Err(Error::NotFound { .. })
    ));

    release.notify_waiters();
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A terminated root cannot remove its successor's stop sender
// ---------------------------------------------------------------------------

#[test(tokio::test)]
async fn test_root_recreation_after_cleanup_is_tracked_by_shutdown() {
    let harness = TestSystem::start();
    let system = harness.system();
    let post_started = Arc::new(Notify::new());
    let post_release = Arc::new(Notify::new());
    let old = system
        .create_root_actor(
            "same",
            CompletionActor {
                post_started: Arc::clone(&post_started),
                post_release: Arc::clone(&post_release),
                post_stops: Arc::new(AtomicUsize::new(0)),
            },
        )
        .await
        .unwrap();

    let stop_ref = old.clone();
    let stop_task = tokio::spawn(async move { stop_ref.ask_stop().await });
    tokio::time::timeout(Duration::from_secs(2), post_started.notified())
        .await
        .expect("post_stop must start");
    // The old incarnation still owns the path while it cleans up.
    assert!(matches!(
        system
            .create_root_actor(
                "same",
                CompletionActor {
                    post_started: Arc::new(Notify::new()),
                    post_release: Arc::new(Notify::new()),
                    post_stops: Arc::new(AtomicUsize::new(0)),
                }
            )
            .await,
        Err(Error::Exists { .. })
    ));

    post_release.notify_one();
    stop_task.await.expect("stop task").expect("ask_stop");
    old.closed().await;

    let new = system
        .create_root_actor("same", TargetActor)
        .await
        .expect("the path is free after full cleanup");

    // System shutdown must still see the new root's stop sender; a late
    // watcher from the old incarnation must not have removed it.
    harness.shutdown().await;
    assert!(
        new.is_closed(),
        "the recreated root must be stopped by coordinated shutdown"
    );
}

// ---------------------------------------------------------------------------
// Opt-in crash escalation on unrecoverable root failure
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct CrashOnFailureActor;

impl NotPersistentActor for CrashOnFailureActor {}

#[async_trait]
impl Actor for CrashOnFailureActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CrashOnFailureActor", id = %id)
    }

    fn crash_system_on_failure() -> bool {
        true
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Err(Error::Functional {
            description: "unrecoverable startup failure".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for CrashOnFailureActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_opt_in_crash_escalation() {
    use ave_actors_actor::{ActorSystem, ShutdownReason};
    use tokio_util::sync::CancellationToken;

    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let runner_task = tokio::spawn(async move { runner.run().await });
    let result = system
        .create_root_actor("crash_on_failure", CrashOnFailureActor)
        .await;
    assert!(result.is_err());
    let reason = tokio::time::timeout(Duration::from_secs(2), runner_task)
        .await
        .expect("runner must observe the crash")
        .expect("runner task");
    assert_eq!(reason, ShutdownReason::Crash);
}

// ---------------------------------------------------------------------------
// Metadata is per-message during drain and absent in hooks
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MetadataActor {
    seen: Arc<Mutex<Vec<Option<u64>>>>,
    hook_metadata: Arc<Mutex<Vec<bool>>>,
}

impl NotPersistentActor for MetadataActor {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetadataMsg(u64);

impl Message for MetadataMsg {
    fn is_critical(&self) -> bool {
        true
    }
}

#[async_trait]
impl Actor for MetadataActor {
    type Message = MetadataMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("MetadataActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hook_metadata
            .lock()
            .unwrap()
            .push(ctx.message_metadata().is_none());
        Ok(())
    }

    async fn post_stop(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hook_metadata
            .lock()
            .unwrap()
            .push(ctx.message_metadata().is_none());
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for MetadataActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: MetadataMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.seen.lock().unwrap().push(ctx.correlation_id());
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_drain_metadata_is_per_message_and_hooks_are_clean() {
    let harness = TestSystem::start();
    let system = harness.system();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook_metadata = Arc::new(Mutex::new(Vec::new()));
    let actor = system
        .create_root_actor(
            "metadata",
            MetadataActor {
                seen: Arc::clone(&seen),
                hook_metadata: Arc::clone(&hook_metadata),
            },
        )
        .await
        .unwrap();

    // These land in the mailbox before the stop and are drained as
    // critical messages, each with its own correlation id.
    actor.tell_with(MetadataMsg(1), 11).await.unwrap();
    actor.tell_with(MetadataMsg(2), 22).await.unwrap();
    actor.ask_stop().await.unwrap();

    assert_eq!(*seen.lock().unwrap(), vec![Some(11), Some(22)]);
    assert_eq!(
        *hook_metadata.lock().unwrap(),
        vec![true, true],
        "pre_stop and post_stop must not see a stale message's metadata"
    );

    harness.shutdown().await;
}
