//! Deterministic acceptance tests for actor lifecycle and supervision.

use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorInstanceId, ActorPath, ActorRef, ActorSystem,
    ActorSystemConfig, ChildAction, Error, Handler, Message,
    NoIntervalStrategy, NotPersistentActor, ParentRef, Response,
    ShutdownReason, Strategy, Subscriber, SupervisionStrategy, SystemEvent,
    TestSystem,
};
use test_log::test;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::info_span;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone)]
struct UnitMsg;

impl Message for UnitMsg {}

#[derive(Clone)]
struct BasicActor;

impl NotPersistentActor for BasicActor {}

#[async_trait]
impl Actor for BasicActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("BasicActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for BasicActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

async fn wait_for_count(
    counter: &AtomicUsize,
    notify: &Notify,
    expected: usize,
) {
    while counter.load(Ordering::SeqCst) < expected {
        notify.notified().await;
    }
}

// ---------------------------------------------------------------------------
// Late cleanup cannot remove a replacement from the hierarchy
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TreeParent;

impl NotPersistentActor for TreeParent {}

#[async_trait]
impl Actor for TreeParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("TreeParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("child", BasicActor).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for TreeParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("child", BasicActor).await?;
        Ok(())
    }
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_late_child_cleanup_preserves_replacement_in_tree() {
    let harness = TestSystem::start();
    let system = harness.system();
    let parent = system
        .create_root_actor("tree-parent", TreeParent)
        .await
        .unwrap();
    let child_path = ActorPath::from("/user/tree-parent/child");
    let old: ActorRef<BasicActor> =
        system.get_actor(&child_path).await.unwrap();
    let pause = system
        .arm_registry_cleanup_pause_for_tests(&child_path, old.instance_id());

    let stopping = old.clone();
    let stop_task = tokio::spawn(async move { stopping.ask_stop().await });
    pause.wait().unwrap();

    // The actor slot is free, while the old hierarchical index is paused.
    parent.ask(UnitMsg).await.unwrap();
    let replacement: ActorRef<BasicActor> =
        system.get_actor(&child_path).await.unwrap();
    assert_ne!(old.instance_id(), replacement.instance_id());

    pause.release();
    stop_task.await.unwrap().unwrap();
    old.closed().await;

    assert_eq!(system.children(&parent.path()), vec![child_path.clone()]);
    let tree = system.actor_tree();
    let parent_node = tree
        .iter()
        .find(|node| node.path == parent.path().to_string())
        .unwrap();
    assert_eq!(parent_node.children.len(), 1);
    assert_eq!(parent_node.children[0].path, child_path.to_string());
    assert_eq!(
        system
            .get_actor::<BasicActor>(&child_path)
            .await
            .unwrap()
            .instance_id(),
        replacement.instance_id()
    );
    replacement.ask(UnitMsg).await.unwrap();

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A live replacement watcher receives no courtesy notification
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum WatchMessage {
    Watch(ActorRef<BasicActor>),
    Terminated(ActorPath),
    Snapshot,
}

impl Message for WatchMessage {}

#[derive(Debug, Clone)]
struct WatchResponse {
    paths: Vec<ActorPath>,
}

impl Response for WatchResponse {}

#[derive(Clone)]
struct WatchActor {
    paths: Arc<Mutex<Vec<ActorPath>>>,
}

impl NotPersistentActor for WatchActor {}

#[async_trait]
impl Actor for WatchActor {
    type Message = WatchMessage;
    type Response = WatchResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("WatchActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for WatchActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: WatchMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<WatchResponse, Error> {
        match msg {
            WatchMessage::Watch(target) => {
                ctx.watch(&target, WatchMessage::Terminated).await?;
            }
            WatchMessage::Terminated(path) => {
                self.paths.lock().unwrap().push(path);
            }
            WatchMessage::Snapshot => {}
        }
        Ok(WatchResponse {
            paths: self.paths.lock().unwrap().clone(),
        })
    }
}

#[test(tokio::test)]
async fn test_recreated_watch_has_no_courtesy_before_target_stops() {
    let harness = TestSystem::start();
    let system = harness.system();
    let target = system
        .create_root_actor("watched-target", BasicActor)
        .await
        .unwrap();
    let old_paths = Arc::new(Mutex::new(Vec::new()));
    let old_watcher = system
        .create_root_actor(
            "replacement-watcher",
            WatchActor {
                paths: Arc::clone(&old_paths),
            },
        )
        .await
        .unwrap();
    old_watcher
        .ask(WatchMessage::Watch(target.clone()))
        .await
        .unwrap();
    assert!(
        old_watcher
            .ask(WatchMessage::Snapshot)
            .await
            .unwrap()
            .paths
            .is_empty()
    );
    old_watcher.ask_stop().await.unwrap();

    let new_paths = Arc::new(Mutex::new(Vec::new()));
    let new_watcher = system
        .create_root_actor(
            "replacement-watcher",
            WatchActor {
                paths: Arc::clone(&new_paths),
            },
        )
        .await
        .unwrap();
    new_watcher
        .ask(WatchMessage::Watch(target.clone()))
        .await
        .unwrap();
    assert!(
        new_watcher
            .ask(WatchMessage::Snapshot)
            .await
            .unwrap()
            .paths
            .is_empty(),
        "a live target must not produce a courtesy notification"
    );
    assert!(!target.is_closed());

    target.ask_stop().await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let snapshot =
                new_watcher.ask(WatchMessage::Snapshot).await.unwrap();
            if snapshot.paths.len() == 1 {
                assert_eq!(snapshot.paths, vec![target.path()]);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the replacement watcher must receive the real termination");
    assert!(old_paths.lock().unwrap().is_empty());

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Metadata is isolated during drain and child notifications
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum MetadataDrainMessage {
    Block,
    Critical,
}

impl Message for MetadataDrainMessage {
    fn is_critical(&self) -> bool {
        matches!(self, Self::Critical)
    }
}

#[derive(Clone)]
struct MetadataDrainActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    correlations: Arc<Mutex<Vec<Option<u64>>>>,
    lifecycle: Arc<Mutex<Vec<Option<u64>>>>,
}

impl NotPersistentActor for MetadataDrainActor {}

#[async_trait]
impl Actor for MetadataDrainActor {
    type Message = MetadataDrainMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("MetadataDrainActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.lifecycle.lock().unwrap().push(ctx.correlation_id());
        Ok(())
    }

    async fn post_stop(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.lifecycle.lock().unwrap().push(ctx.correlation_id());
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for MetadataDrainActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: MetadataDrainMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            MetadataDrainMessage::Block => {
                self.entered.notify_one();
                self.release.notified().await;
            }
            MetadataDrainMessage::Critical => {
                self.correlations.lock().unwrap().push(ctx.correlation_id());
            }
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_two_critical_messages_have_distinct_drain_metadata() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let correlations = Arc::new(Mutex::new(Vec::new()));
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let actor = system
        .create_root_actor(
            "drain-metadata",
            MetadataDrainActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                correlations: Arc::clone(&correlations),
                lifecycle: Arc::clone(&lifecycle),
            },
        )
        .await
        .unwrap();

    actor.tell(MetadataDrainMessage::Block).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the blocking handler must start");
    actor
        .tell_with(MetadataDrainMessage::Critical, 11)
        .await
        .unwrap();
    actor
        .tell_with(MetadataDrainMessage::Critical, 22)
        .await
        .unwrap();
    actor.tell_stop().await;
    release.notify_one();

    tokio::time::timeout(TEST_TIMEOUT, actor.closed())
        .await
        .expect("drain must finish");
    assert_eq!(*correlations.lock().unwrap(), vec![Some(11), Some(22)]);
    assert_eq!(*lifecycle.lock().unwrap(), vec![None, None]);

    harness.shutdown().await;
}

#[derive(Clone)]
struct MetadataParent {
    hook_metadata: Arc<Mutex<Vec<Option<u64>>>>,
    hook_count: Arc<AtomicUsize>,
    hook_notify: Arc<Notify>,
}

impl NotPersistentActor for MetadataParent {}

#[async_trait]
impl Actor for MetadataParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("MetadataParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("error", MetadataErrorChild).await?;
        ctx.create_child("fault", MetadataFaultChild).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for MetadataParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn on_child_error(
        &mut self,
        _error: Error,
        ctx: &mut ActorContext<Self>,
    ) {
        self.hook_metadata
            .lock()
            .unwrap()
            .push(ctx.correlation_id());
        self.hook_count.fetch_add(1, Ordering::SeqCst);
        self.hook_notify.notify_one();
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        self.hook_metadata
            .lock()
            .unwrap()
            .push(ctx.correlation_id());
        self.hook_count.fetch_add(1, Ordering::SeqCst);
        self.hook_notify.notify_one();
        ChildAction::Stop
    }
}

#[derive(Clone)]
struct MetadataErrorChild;

impl NotPersistentActor for MetadataErrorChild {}

#[async_trait]
impl Actor for MetadataErrorChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("MetadataErrorChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for MetadataErrorChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.get_parent::<MetadataParent>()
            .await?
            .emit_error(Error::Functional {
                description: "child error".to_owned(),
            })
            .await
    }
}

#[derive(Clone)]
struct MetadataFaultChild;

impl NotPersistentActor for MetadataFaultChild {}

#[async_trait]
impl Actor for MetadataFaultChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("MetadataFaultChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for MetadataFaultChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.get_parent::<MetadataParent>()
            .await?
            .emit_fail(Error::FunctionalCritical {
                description: "child fault".to_owned(),
            })
            .await
    }
}

#[test(tokio::test)]
async fn test_child_notification_hooks_have_no_message_metadata() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hook_metadata = Arc::new(Mutex::new(Vec::new()));
    let hook_count = Arc::new(AtomicUsize::new(0));
    let hook_notify = Arc::new(Notify::new());
    let parent = system
        .create_root_actor(
            "metadata-parent",
            MetadataParent {
                hook_metadata: Arc::clone(&hook_metadata),
                hook_count: Arc::clone(&hook_count),
                hook_notify: Arc::clone(&hook_notify),
            },
        )
        .await
        .unwrap();
    parent.ask_with(UnitMsg, 77).await.unwrap();

    let error: ActorRef<MetadataErrorChild> = system
        .get_actor(&ActorPath::from("/user/metadata-parent/error"))
        .await
        .unwrap();
    error.ask(UnitMsg).await.unwrap();
    tokio::time::timeout(
        TEST_TIMEOUT,
        wait_for_count(&hook_count, &hook_notify, 1),
    )
    .await
    .expect("on_child_error must run");

    let fault: ActorRef<MetadataFaultChild> = system
        .get_actor(&ActorPath::from("/user/metadata-parent/fault"))
        .await
        .unwrap();
    fault.tell(UnitMsg).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, fault.closed())
        .await
        .expect("on_child_fault must answer and stop the child");
    assert_eq!(hook_count.load(Ordering::SeqCst), 2);
    assert_eq!(*hook_metadata.lock().unwrap(), vec![None, None]);

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Stale name cleanup is conditional on path and incarnation
// ---------------------------------------------------------------------------

#[test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_stale_name_cleanup_preserves_other_path_reassignment() {
    let harness = TestSystem::start();
    let system = harness.system();
    let old = system
        .create_root_actor("old-name-owner", BasicActor)
        .await
        .unwrap();
    let replacement = system
        .create_root_actor("new-name-owner", BasicActor)
        .await
        .unwrap();
    system.register_name("shared-name", old.path()).unwrap();
    let cleanup = system
        .arm_registry_cleanup_pause_for_tests(&old.path(), old.instance_id());

    let stopping = old.clone();
    let stop_task = tokio::spawn(async move { stopping.ask_stop().await });
    cleanup.wait().unwrap();
    let resolution_pause =
        system.arm_name_resolution_pause_for_tests("shared-name");
    let selection = system.select_name("shared-name");
    let resolving = tokio::spawn({
        let selection = selection.clone();
        async move { selection.resolve::<BasicActor>().await }
    });
    resolution_pause.wait().unwrap();

    system.unregister_name("shared-name");
    system
        .register_name("shared-name", replacement.path())
        .unwrap();
    resolution_pause.release();
    assert!(resolving.await.unwrap().is_empty());
    cleanup.release();
    stop_task.await.unwrap().unwrap();

    let resolved = selection.resolve::<BasicActor>().await;
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].instance_id(), replacement.instance_id());

    harness.shutdown().await;
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_stale_name_cleanup_preserves_same_path_new_incarnation() {
    let harness = TestSystem::start();
    let system = harness.system();
    let old = system
        .create_root_actor("same-name-owner", BasicActor)
        .await
        .unwrap();
    system.register_name("aba-name", old.path()).unwrap();
    let cleanup = system
        .arm_registry_cleanup_pause_for_tests(&old.path(), old.instance_id());

    let stopping = old.clone();
    let stop_task = tokio::spawn(async move { stopping.ask_stop().await });
    cleanup.wait().unwrap();
    let resolution_pause =
        system.arm_name_resolution_pause_for_tests("aba-name");
    let selection = system.select_name("aba-name");
    let resolving = tokio::spawn({
        let selection = selection.clone();
        async move { selection.resolve::<BasicActor>().await }
    });
    resolution_pause.wait().unwrap();

    let replacement = system
        .create_root_actor("same-name-owner", BasicActor)
        .await
        .unwrap();
    assert_ne!(old.instance_id(), replacement.instance_id());
    system
        .register_name("aba-name", replacement.path())
        .unwrap();
    resolution_pause.release();
    assert!(resolving.await.unwrap().is_empty());
    cleanup.release();
    stop_task.await.unwrap().unwrap();

    let resolved = selection.resolve::<BasicActor>().await;
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].instance_id(), replacement.instance_id());

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A full fault channel cannot block self-stop or outrank normal stop
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct FaultChannelParent {
    parent_slot: Arc<Mutex<Option<ParentRef<FaultChannelParent>>>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    restarts: Arc<AtomicUsize>,
}

impl NotPersistentActor for FaultChannelParent {}

#[async_trait]
impl Actor for FaultChannelParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("FaultChannelParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            FaultChannelChild {
                parent_slot: Arc::clone(&self.parent_slot),
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
                restarts: Arc::clone(&self.restarts),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for FaultChannelParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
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

#[derive(Clone)]
struct FaultChannelChild {
    parent_slot: Arc<Mutex<Option<ParentRef<FaultChannelParent>>>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    restarts: Arc<AtomicUsize>,
}

impl NotPersistentActor for FaultChannelChild {}

#[async_trait]
impl Actor for FaultChannelChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("FaultChannelChild", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(3),
        ))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let parent = ctx.get_parent::<FaultChannelParent>().await?;
        *self.parent_slot.lock().unwrap() = Some(parent);
        Ok(())
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for FaultChannelChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_full_fault_channel_reports_overflow_and_stop_wins() {
    let config = ActorSystemConfig {
        actor_stop_channel_size: 1,
        ..ActorSystemConfig::default()
    };
    let harness = TestSystem::start_with_config(config).unwrap();
    let system = harness.system();
    let parent_slot = Arc::new(Mutex::new(None));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let restarts = Arc::new(AtomicUsize::new(0));
    let _parent = system
        .create_root_actor(
            "fault-channel-parent",
            FaultChannelParent {
                parent_slot: Arc::clone(&parent_slot),
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                restarts: Arc::clone(&restarts),
            },
        )
        .await
        .unwrap();
    let child: ActorRef<FaultChannelChild> = system
        .get_actor(&ActorPath::from("/user/fault-channel-parent/child"))
        .await
        .unwrap();
    child.tell(UnitMsg).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the child handler must block");

    let parent = parent_slot.lock().unwrap().clone().unwrap();
    let first = tokio::spawn({
        let parent = parent.clone();
        async move {
            parent
                .emit_fail(Error::FunctionalCritical {
                    description: "first fault".to_owned(),
                })
                .await
        }
    });
    let second = tokio::spawn(async move {
        parent
            .emit_fail(Error::FunctionalCritical {
                description: "concurrent fault".to_owned(),
            })
            .await
    });
    let results = [first.await.unwrap(), second.await.unwrap()];
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Err(Error::MailboxFull)))
            .count(),
        1
    );

    child.tell_stop().await;
    release.notify_one();
    tokio::time::timeout(TEST_TIMEOUT, child.closed())
        .await
        .expect("normal stop must outrank the queued fault");
    assert_eq!(restarts.load(Ordering::SeqCst), 0);

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Failure to notify a parent still runs the complete terminal pipeline
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct NotifyFailureParent {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for NotifyFailureParent {}

#[async_trait]
impl Actor for NotifyFailureParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("NotifyFailureParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            NotifyFailureChild {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
                post_stops: Arc::clone(&self.post_stops),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for NotifyFailureParent {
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
struct NotifyFailureChild {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for NotifyFailureChild {}

#[async_trait]
impl Actor for NotifyFailureChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("NotifyFailureChild", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("grandchild", BasicActor).await?;
        Ok(())
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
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
impl Handler<Self> for NotifyFailureChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.get_parent::<NotifyFailureParent>()
            .await?
            .emit_fail(Error::FunctionalCritical {
                description: "fault with an unavailable parent".to_owned(),
            })
            .await
    }
}

#[test(tokio::test)]
async fn test_notify_fault_error_runs_post_stop_and_cleans_descendants() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let post_stops = Arc::new(AtomicUsize::new(0));
    let parent = system
        .create_root_actor(
            "notify-failure-parent",
            NotifyFailureParent {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await
        .unwrap();
    let child_path = ActorPath::from("/user/notify-failure-parent/child");
    let grandchild_path = child_path.clone() / "grandchild";
    let child: ActorRef<NotifyFailureChild> =
        system.get_actor(&child_path).await.unwrap();
    let grandchild: ActorRef<BasicActor> =
        system.get_actor(&grandchild_path).await.unwrap();

    child.tell(UnitMsg).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the fault must reach pre_stop");
    let aborting = parent.clone();
    let abort_task = tokio::spawn(async move { aborting.abort().await });
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            match parent.ask(UnitMsg).await {
                Err(Error::ActorStopped) => break,
                Ok(()) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected parent error: {error}"),
            }
        }
    })
    .await
    .expect("the aborted parent must drop its notification receiver");

    release.notify_one();
    tokio::time::timeout(TEST_TIMEOUT, child.closed())
        .await
        .expect("notify_fault failure must terminate the child");
    tokio::time::timeout(TEST_TIMEOUT, grandchild.closed())
        .await
        .expect("the descendant must be stopped");
    tokio::time::timeout(TEST_TIMEOUT, abort_task)
        .await
        .expect("parent cleanup must finish")
        .unwrap();
    assert_eq!(post_stops.load(Ordering::SeqCst), 1);
    assert!(matches!(
        system.get_actor::<NotifyFailureChild>(&child_path).await,
        Err(Error::NotFound { .. })
    ));
    assert!(matches!(
        system.get_actor::<BasicActor>(&grandchild_path).await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Parent action and local supervision strategy remain independent
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum MatrixMessage {
    Fail,
    Ping,
}

impl Message for MatrixMessage {}

#[derive(Clone)]
struct MatrixParent<const RETRY: bool> {
    action: ChildAction,
    restarts: Arc<AtomicUsize>,
    post_stops: Arc<AtomicUsize>,
}

impl<const RETRY: bool> NotPersistentActor for MatrixParent<RETRY> {}

#[async_trait]
impl<const RETRY: bool> Actor for MatrixParent<RETRY> {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("MatrixParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            MatrixChild::<RETRY> {
                restarts: Arc::clone(&self.restarts),
                post_stops: Arc::clone(&self.post_stops),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl<const RETRY: bool> Handler<Self> for MatrixParent<RETRY> {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        self.action.clone()
    }
}

#[derive(Clone)]
struct MatrixChild<const RETRY: bool> {
    restarts: Arc<AtomicUsize>,
    post_stops: Arc<AtomicUsize>,
}

impl<const RETRY: bool> NotPersistentActor for MatrixChild<RETRY> {}

#[async_trait]
impl<const RETRY: bool> Actor for MatrixChild<RETRY> {
    type Message = MatrixMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("MatrixChild", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        if RETRY {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(1),
            ))
        } else {
            SupervisionStrategy::Stop
        }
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
impl<const RETRY: bool> Handler<Self> for MatrixChild<RETRY> {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: MatrixMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, MatrixMessage::Fail) {
            ctx.get_parent::<MatrixParent<RETRY>>()
                .await?
                .emit_fail(Error::FunctionalCritical {
                    description: "matrix fault".to_owned(),
                })
                .await?;
        }
        Ok(())
    }
}

async fn check_supervision_case<const RETRY: bool>(
    action: ChildAction,
    should_restart: bool,
) {
    let harness = TestSystem::start();
    let system = harness.system();
    let restarts = Arc::new(AtomicUsize::new(0));
    let post_stops = Arc::new(AtomicUsize::new(0));
    let _parent = system
        .create_root_actor(
            "matrix-parent",
            MatrixParent::<RETRY> {
                action,
                restarts: Arc::clone(&restarts),
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await
        .unwrap();
    let path = ActorPath::from("/user/matrix-parent/child");
    let child: ActorRef<MatrixChild<RETRY>> =
        system.get_actor(&path).await.unwrap();
    let instance = child.instance_id();
    child.tell(MatrixMessage::Fail).await.unwrap();

    if should_restart {
        tokio::time::timeout(TEST_TIMEOUT, child.ask(MatrixMessage::Ping))
            .await
            .expect("the restarted child must answer")
            .unwrap();
        assert!(!child.is_closed());
        assert_eq!(restarts.load(Ordering::SeqCst), 1);
        assert_eq!(post_stops.load(Ordering::SeqCst), 0);
        assert_eq!(
            system
                .get_actor::<MatrixChild<RETRY>>(&path)
                .await
                .unwrap()
                .instance_id(),
            instance
        );
    } else {
        tokio::time::timeout(TEST_TIMEOUT, child.closed())
            .await
            .expect("the child must stop");
        assert_eq!(restarts.load(Ordering::SeqCst), 0);
        assert_eq!(post_stops.load(Ordering::SeqCst), 1);
    }

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_parent_action_by_local_strategy_matrix() {
    check_supervision_case::<false>(ChildAction::Stop, false).await;
    check_supervision_case::<true>(ChildAction::Stop, false).await;
    check_supervision_case::<false>(ChildAction::Delegate, false).await;
    check_supervision_case::<true>(ChildAction::Delegate, true).await;
    check_supervision_case::<false>(ChildAction::Restart, true).await;
    check_supervision_case::<true>(ChildAction::Restart, true).await;
}

// ---------------------------------------------------------------------------
// Tell and ask accepted before a restart survive exactly once and in order
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum PreserveMessage {
    Block,
    Tell(u32),
    Ask(u32),
}

impl Message for PreserveMessage {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PreserveResponse(u32);

impl Response for PreserveResponse {}

#[derive(Clone)]
struct PreserveParent {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    restarts: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<u32>>>,
}

impl NotPersistentActor for PreserveParent {}

#[async_trait]
impl Actor for PreserveParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("PreserveParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            PreserveChild {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
                restarts: Arc::clone(&self.restarts),
                seen: Arc::clone(&self.seen),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for PreserveParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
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

#[derive(Clone)]
struct PreserveChild {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    restarts: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<u32>>>,
}

impl NotPersistentActor for PreserveChild {}

#[async_trait]
impl Actor for PreserveChild {
    type Message = PreserveMessage;
    type Response = PreserveResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("PreserveChild", id = %id)
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for PreserveChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: PreserveMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<PreserveResponse, Error> {
        match msg {
            PreserveMessage::Block => {
                self.entered.notify_one();
                self.release.notified().await;
                ctx.get_parent::<PreserveParent>()
                    .await?
                    .emit_fail(Error::FunctionalCritical {
                        description: "preserve queued messages".to_owned(),
                    })
                    .await?;
                Ok(PreserveResponse(0))
            }
            PreserveMessage::Tell(value) | PreserveMessage::Ask(value) => {
                self.seen.lock().unwrap().push(value);
                Ok(PreserveResponse(value))
            }
        }
    }
}

#[test(tokio::test)]
async fn test_restart_preserves_blocked_tell_and_ask_in_order() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let restarts = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let _parent = system
        .create_root_actor(
            "preserve-parent",
            PreserveParent {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                restarts: Arc::clone(&restarts),
                seen: Arc::clone(&seen),
            },
        )
        .await
        .unwrap();
    let child: ActorRef<PreserveChild> = system
        .get_actor(&ActorPath::from("/user/preserve-parent/child"))
        .await
        .unwrap();
    let instance = child.instance_id();

    child.tell(PreserveMessage::Block).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the blocker must start");
    child.tell(PreserveMessage::Tell(1)).await.unwrap();
    let response = child
        .enqueue_ask_for_tests(PreserveMessage::Ask(2))
        .await
        .unwrap();
    release.notify_one();

    let response = tokio::time::timeout(TEST_TIMEOUT, response)
        .await
        .expect("the queued ask must answer after restart")
        .unwrap()
        .unwrap();
    assert_eq!(response, PreserveResponse(2));
    assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
    assert_eq!(restarts.load(Ordering::SeqCst), 1);
    assert_eq!(child.instance_id(), instance);

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A panicking criticality predicate is contained during a real drain
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum PanicDrainMessage {
    Block,
    Invalid,
}

impl Message for PanicDrainMessage {
    fn is_critical(&self) -> bool {
        if matches!(self, Self::Invalid) {
            panic!("invalid criticality predicate");
        }
        false
    }
}

#[derive(Clone)]
struct PanicDrainActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    handled_invalid: Arc<AtomicUsize>,
    pre_stops: Arc<AtomicUsize>,
    post_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for PanicDrainActor {}

#[async_trait]
impl Actor for PanicDrainActor {
    type Message = PanicDrainMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("PanicDrainActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.pre_stops.fetch_add(1, Ordering::SeqCst);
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
impl Handler<Self> for PanicDrainActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: PanicDrainMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            PanicDrainMessage::Block => {
                self.entered.notify_one();
                self.release.notified().await;
            }
            PanicDrainMessage::Invalid => {
                self.handled_invalid.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_panicking_criticality_is_rejected_and_cleanup_finishes() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let handled_invalid = Arc::new(AtomicUsize::new(0));
    let pre_stops = Arc::new(AtomicUsize::new(0));
    let post_stops = Arc::new(AtomicUsize::new(0));
    let actor = system
        .create_root_actor(
            "panic-drain",
            PanicDrainActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                handled_invalid: Arc::clone(&handled_invalid),
                pre_stops: Arc::clone(&pre_stops),
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await
        .unwrap();
    actor.tell(PanicDrainMessage::Block).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the blocker must start");
    let response = actor
        .enqueue_ask_for_tests(PanicDrainMessage::Invalid)
        .await
        .unwrap();
    actor.tell_stop().await;
    release.notify_one();

    let response = tokio::time::timeout(TEST_TIMEOUT, response)
        .await
        .expect("the rejected ask must be answered")
        .unwrap();
    assert!(matches!(response, Err(Error::ActorStopped)));
    tokio::time::timeout(TEST_TIMEOUT, actor.closed())
        .await
        .expect("shutdown must finish");
    assert_eq!(handled_invalid.load(Ordering::SeqCst), 0);
    assert_eq!(pre_stops.load(Ordering::SeqCst), 1);
    assert_eq!(post_stops.load(Ordering::SeqCst), 1);
    assert!(matches!(
        system.get_actor::<PanicDrainActor>(&actor.path()).await,
        Err(Error::NotFound { .. })
    ));
    let recreated = system
        .create_root_actor(
            "panic-drain",
            PanicDrainActor {
                entered: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
                handled_invalid: Arc::new(AtomicUsize::new(0)),
                pre_stops: Arc::new(AtomicUsize::new(0)),
                post_stops: Arc::new(AtomicUsize::new(0)),
            },
        )
        .await
        .expect("the cleaned path must be reusable");
    recreated.ask_stop().await.unwrap();

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Continuous child errors cannot starve mailbox progress or stop priority
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum FairnessMessage {
    Ping,
    Block,
}

impl Message for FairnessMessage {}

#[derive(Clone)]
struct FairnessParent {
    parent_slot: Arc<Mutex<Option<ParentRef<FairnessParent>>>>,
    error_counts: tokio::sync::watch::Sender<usize>,
    errors: Arc<AtomicUsize>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for FairnessParent {}

#[async_trait]
impl Actor for FairnessParent {
    type Message = FairnessMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("FairnessParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            FairnessChild {
                parent_slot: Arc::clone(&self.parent_slot),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for FairnessParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FairnessMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FairnessMessage::Block) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }

    async fn on_child_error(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) {
        let count = self.errors.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.error_counts.send(count);
    }
}

#[derive(Clone)]
struct FairnessChild {
    parent_slot: Arc<Mutex<Option<ParentRef<FairnessParent>>>>,
}

impl NotPersistentActor for FairnessChild {}

#[async_trait]
impl Actor for FairnessChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("FairnessChild", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let parent = ctx.get_parent::<FairnessParent>().await?;
        *self.parent_slot.lock().unwrap() = Some(parent);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for FairnessChild {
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
async fn test_error_flood_allows_ping_and_prioritizes_stop() {
    let harness = TestSystem::start();
    let system = harness.system();
    let parent_slot = Arc::new(Mutex::new(None));
    let (error_counts, mut error_rx) = tokio::sync::watch::channel(0usize);
    let errors = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let parent = system
        .create_root_actor(
            "fairness-parent",
            FairnessParent {
                parent_slot: Arc::clone(&parent_slot),
                error_counts,
                errors: Arc::clone(&errors),
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    let child_parent = parent_slot.lock().unwrap().clone().unwrap();
    let cancel = CancellationToken::new();
    let producer = tokio::spawn({
        let cancel = cancel.clone();
        async move {
            loop {
                let result = tokio::select! {
                    _ = cancel.cancelled() => break,
                    result = child_parent.emit_error(Error::Functional {
                        description: "continuous child error".to_owned(),
                    }) => result,
                };
                if result.is_err() {
                    break;
                }
            }
        }
    });

    tokio::time::timeout(TEST_TIMEOUT, error_rx.wait_for(|count| *count >= 16))
        .await
        .expect("a sustained error flow must reach the parent")
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(1),
        parent.ask_timeout(FairnessMessage::Ping, Duration::from_secs(1)),
    )
    .await
    .expect("Ping must not starve behind child errors")
    .unwrap();

    parent.tell(FairnessMessage::Block).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the blocking handler must start");
    let queued_ping = parent
        .enqueue_ask_for_tests(FairnessMessage::Ping)
        .await
        .unwrap();
    parent.tell_stop().await;
    release.notify_one();

    let stopped = tokio::time::timeout(TEST_TIMEOUT, queued_ping)
        .await
        .expect("the queued Ping must be answered")
        .unwrap();
    assert!(matches!(stopped, Err(Error::ActorStopped)));
    tokio::time::timeout(TEST_TIMEOUT, parent.closed())
        .await
        .expect("stop must outrank both errors and mailbox messages");
    cancel.cancel();
    tokio::time::timeout(TEST_TIMEOUT, producer)
        .await
        .expect("the error producer must finish")
        .unwrap();

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Exhausting a runtime retry escalates an opted-in root crash
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct RuntimeCrashActor {
    restarts: Arc<AtomicUsize>,
}

impl NotPersistentActor for RuntimeCrashActor {}

#[async_trait]
impl Actor for RuntimeCrashActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("RuntimeCrashActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(1),
        ))
    }

    fn crash_system_on_failure() -> bool {
        true
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        Err(Error::FunctionalCritical {
            description: "runtime restart cannot recover".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for RuntimeCrashActor {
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
async fn test_runtime_retry_exhaustion_emits_crash_and_exit_one() {
    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let mut events = system.subscribe_system_events();
    let runner_task = tokio::spawn(async move { runner.run().await });
    let restarts = Arc::new(AtomicUsize::new(0));
    let root = system
        .create_root_actor(
            "runtime-crash",
            RuntimeCrashActor {
                restarts: Arc::clone(&restarts),
            },
        )
        .await
        .unwrap();

    root.emit_fault_for_tests().unwrap();
    tokio::time::timeout(TEST_TIMEOUT, root.closed())
        .await
        .expect("the exhausted root must terminate");
    let reason = tokio::time::timeout(TEST_TIMEOUT, runner_task)
        .await
        .expect("the system runner must observe the crash")
        .unwrap();
    assert_eq!(reason, ShutdownReason::Crash);
    assert_eq!(reason.exit_code(), 1);
    match tokio::time::timeout(TEST_TIMEOUT, events.recv())
        .await
        .expect("a system event must be emitted")
        .unwrap()
    {
        SystemEvent::StopSystem(event_reason) => {
            assert_eq!(event_reason, ShutdownReason::Crash);
        }
    }
    assert_eq!(restarts.load(Ordering::SeqCst), 1);
    assert!(matches!(
        system.get_actor::<RuntimeCrashActor>(&root.path()).await,
        Err(Error::NotFound { .. })
    ));
}

// ---------------------------------------------------------------------------
// Associated configuration getters are evaluated once and snapshot
// ---------------------------------------------------------------------------

static CONFIG_GETTER_LOCK: Mutex<()> = Mutex::new(());
static SNAPSHOT_STARTUP_CALLS: AtomicUsize = AtomicUsize::new(0);
static SNAPSHOT_STOP_CALLS: AtomicUsize = AtomicUsize::new(0);
static SNAPSHOT_MAILBOX_DRAIN_CALLS: AtomicUsize = AtomicUsize::new(0);
static SNAPSHOT_EVENT_DRAIN_CALLS: AtomicUsize = AtomicUsize::new(0);
static SNAPSHOT_TIMER_CALLS: AtomicUsize = AtomicUsize::new(0);

fn alternating_duration(
    counter: &'static AtomicUsize,
    first: Duration,
    later: Duration,
) -> Duration {
    let _guard = CONFIG_GETTER_LOCK.lock().unwrap();
    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
        first
    } else {
        later
    }
}

#[derive(Debug, Clone)]
enum SnapshotConfigMessage {
    ScheduleTwo,
    Publish,
    Block,
    SlowCritical,
}

impl Message for SnapshotConfigMessage {
    fn is_critical(&self) -> bool {
        matches!(self, Self::SlowCritical)
    }
}

#[derive(Debug, Clone)]
struct SnapshotConfigResponse {
    second_timer_rejected: bool,
}

impl Response for SnapshotConfigResponse {}

#[derive(Clone)]
struct SnapshotConfigActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for SnapshotConfigActor {}

#[async_trait]
impl Actor for SnapshotConfigActor {
    type Message = SnapshotConfigMessage;
    type Response = SnapshotConfigResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SnapshotConfigActor", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(alternating_duration(
            &SNAPSHOT_STARTUP_CALLS,
            Duration::from_secs(1),
            Duration::ZERO,
        ))
    }

    fn stop_timeout() -> Option<Duration> {
        Some(alternating_duration(
            &SNAPSHOT_STOP_CALLS,
            Duration::from_millis(20),
            Duration::from_secs(300),
        ))
    }

    fn mailbox_drain_timeout() -> Duration {
        alternating_duration(
            &SNAPSHOT_MAILBOX_DRAIN_CALLS,
            Duration::from_millis(20),
            Duration::from_secs(300),
        )
    }

    fn event_drain_timeout() -> Duration {
        alternating_duration(
            &SNAPSHOT_EVENT_DRAIN_CALLS,
            Duration::from_millis(20),
            Duration::from_secs(300),
        )
    }

    fn max_timers() -> usize {
        let _guard = CONFIG_GETTER_LOCK.lock().unwrap();
        if SNAPSHOT_TIMER_CALLS.fetch_add(1, Ordering::SeqCst) == 0 {
            1
        } else {
            0
        }
    }
}

#[async_trait]
impl Handler<Self> for SnapshotConfigActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SnapshotConfigMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<SnapshotConfigResponse, Error> {
        let mut response = SnapshotConfigResponse {
            second_timer_rejected: false,
        };
        match msg {
            SnapshotConfigMessage::ScheduleTwo => {
                ctx.schedule_once(
                    Duration::from_secs(3600),
                    SnapshotConfigMessage::Publish,
                )?;
                response.second_timer_rejected = matches!(
                    ctx.schedule_once(
                        Duration::from_secs(3600),
                        SnapshotConfigMessage::Publish,
                    ),
                    Err(Error::InvalidConfiguration { .. })
                );
            }
            SnapshotConfigMessage::Publish => {
                ctx.publish_to("events", ());
            }
            SnapshotConfigMessage::Block => {
                self.entered.notify_one();
                self.release.notified().await;
            }
            SnapshotConfigMessage::SlowCritical => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Ok(response)
    }
}

#[derive(Clone)]
struct PendingSubscriber {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Subscriber<()> for PendingSubscriber {
    async fn notify(&self, _event: Arc<()>) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_alternating_config_uses_first_snapshot_for_all_runtime_users() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let actor = system
        .create_root_actor(
            "snapshot-config",
            SnapshotConfigActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .expect("later invalid getter values must not be re-read");
    assert_eq!(SNAPSHOT_STARTUP_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_STOP_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_MAILBOX_DRAIN_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_EVENT_DRAIN_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_TIMER_CALLS.load(Ordering::SeqCst), 1);

    let response = actor.ask(SnapshotConfigMessage::ScheduleTwo).await.unwrap();
    assert!(response.second_timer_rejected);

    let subscriber_entered = Arc::new(Notify::new());
    let subscriber_release = Arc::new(Notify::new());
    let sink = actor.register_sink("events", None).unwrap();
    sink.add(
        "pending",
        PendingSubscriber {
            entered: Arc::clone(&subscriber_entered),
            release: Arc::clone(&subscriber_release),
        },
    )
    .unwrap();
    actor.ask(SnapshotConfigMessage::Publish).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, subscriber_entered.notified())
        .await
        .expect("the event subscriber must be in flight");

    actor.tell(SnapshotConfigMessage::Block).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the blocking handler must start");
    let slow = actor
        .enqueue_ask_for_tests(SnapshotConfigMessage::SlowCritical)
        .await
        .unwrap();
    actor.tell_stop().await;
    release.notify_one();

    let slow_result = tokio::time::timeout(TEST_TIMEOUT, slow)
        .await
        .expect("the first mailbox drain timeout must apply")
        .unwrap();
    assert!(matches!(slow_result, Err(Error::ActorStopped)));
    tokio::time::timeout(TEST_TIMEOUT, actor.closed())
        .await
        .expect("the first event drain timeout must apply");
    subscriber_release.notify_waiters();
    assert_eq!(SNAPSHOT_STARTUP_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_STOP_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_MAILBOX_DRAIN_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_EVENT_DRAIN_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(SNAPSHOT_TIMER_CALLS.load(Ordering::SeqCst), 1);

    harness.shutdown().await;
}

static ALTERNATING_STARTUP_CALLS: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone)]
struct AlternatingStartupActor;

impl NotPersistentActor for AlternatingStartupActor {}

#[async_trait]
impl Actor for AlternatingStartupActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("AlternatingStartupActor", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(alternating_duration(
            &ALTERNATING_STARTUP_CALLS,
            Duration::from_millis(20),
            Duration::from_secs(300),
        ))
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        std::future::pending::<()>().await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for AlternatingStartupActor {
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
async fn test_alternating_startup_timeout_uses_first_value() {
    let harness = TestSystem::start();
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        harness
            .system()
            .create_root_actor("alternating-startup", AlternatingStartupActor),
    )
    .await
    .expect("the first startup timeout must be effective");
    assert!(matches!(
        result,
        Err(Error::Timeout { duration }) if duration == Duration::from_millis(20)
    ));
    assert_eq!(ALTERNATING_STARTUP_CALLS.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

static ALTERNATING_STOP_CALLS: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone)]
struct AlternatingStopActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for AlternatingStopActor {}

#[async_trait]
impl Actor for AlternatingStopActor {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("AlternatingStopActor", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        Some(alternating_duration(
            &ALTERNATING_STOP_CALLS,
            Duration::from_millis(20),
            Duration::from_secs(300),
        ))
    }
}

#[async_trait]
impl Handler<Self> for AlternatingStopActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_alternating_stop_timeout_uses_first_value() {
    let harness = TestSystem::start();
    let system = harness.system().clone();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let actor = system
        .create_root_actor(
            "alternating-stop",
            AlternatingStopActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    actor.tell(UnitMsg).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("the blocking handler must start");

    let reason = tokio::time::timeout(TEST_TIMEOUT, harness.shutdown())
        .await
        .expect("the first stop timeout must be effective");
    assert_eq!(reason, ShutdownReason::Incomplete);
    assert_eq!(reason.exit_code(), 2);
    assert_eq!(ALTERNATING_STOP_CALLS.load(Ordering::SeqCst), 1);
    release.notify_waiters();
}

// ---------------------------------------------------------------------------
// Failed startup matrix: no started-only hooks and exactly-once RAII cleanup
// ---------------------------------------------------------------------------

#[derive(Default)]
struct StartupHooks {
    pre_starts: AtomicUsize,
    pre_restarts: AtomicUsize,
    pre_stops: AtomicUsize,
    post_stops: AtomicUsize,
    live_tasks: AtomicUsize,
    task_drops: AtomicUsize,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

struct StartupTaskGuard {
    hooks: Arc<StartupHooks>,
}

impl StartupTaskGuard {
    fn new(hooks: Arc<StartupHooks>) -> Self {
        hooks.live_tasks.fetch_add(1, Ordering::SeqCst);
        Self { hooks }
    }
}

impl Drop for StartupTaskGuard {
    fn drop(&mut self) {
        self.hooks.live_tasks.fetch_sub(1, Ordering::SeqCst);
        self.hooks.task_drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct StartupMatrixActor<const PANIC: bool, const RETRY: bool> {
    hooks: Arc<StartupHooks>,
}

impl<const PANIC: bool, const RETRY: bool> NotPersistentActor
    for StartupMatrixActor<PANIC, RETRY>
{
}

impl<const PANIC: bool, const RETRY: bool> StartupMatrixActor<PANIC, RETRY> {
    fn fail_start(&self) -> Result<(), Error> {
        if PANIC {
            panic!("intentional startup panic");
        }
        Err(Error::FunctionalCritical {
            description: "intentional startup error".to_owned(),
        })
    }
}

#[async_trait]
impl<const PANIC: bool, const RETRY: bool> Actor
    for StartupMatrixActor<PANIC, RETRY>
{
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("StartupMatrixActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        if RETRY {
            SupervisionStrategy::Retry(Strategy::NoInterval(
                NoIntervalStrategy::new(1),
            ))
        } else {
            SupervisionStrategy::Stop
        }
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.pre_starts.fetch_add(1, Ordering::SeqCst);
        let guard = StartupTaskGuard::new(Arc::clone(&self.hooks));
        let task = ctx.spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        self.hooks.tasks.lock().unwrap().push(task);
        self.fail_start()
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.pre_restarts.fetch_add(1, Ordering::SeqCst);
        self.pre_start(ctx).await
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.pre_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.post_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl<const PANIC: bool, const RETRY: bool> Handler<Self>
    for StartupMatrixActor<PANIC, RETRY>
{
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
struct StartupMatrixParent<const PANIC: bool, const RETRY: bool> {
    hooks: Arc<StartupHooks>,
}

impl<const PANIC: bool, const RETRY: bool> NotPersistentActor
    for StartupMatrixParent<PANIC, RETRY>
{
}

#[async_trait]
impl<const PANIC: bool, const RETRY: bool> Actor
    for StartupMatrixParent<PANIC, RETRY>
{
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("StartupMatrixParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            StartupMatrixActor::<PANIC, RETRY> {
                hooks: Arc::clone(&self.hooks),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl<const PANIC: bool, const RETRY: bool> Handler<Self>
    for StartupMatrixParent<PANIC, RETRY>
{
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

async fn check_failed_startup<const PANIC: bool, const RETRY: bool>(
    as_child: bool,
) {
    let harness = TestSystem::start();
    let system = harness.system();
    let hooks = Arc::new(StartupHooks::default());
    let result = if as_child {
        system
            .create_root_actor(
                "startup-parent",
                StartupMatrixParent::<PANIC, RETRY> {
                    hooks: Arc::clone(&hooks),
                },
            )
            .await
            .map(|_| ())
    } else {
        system
            .create_root_actor(
                "startup-root",
                StartupMatrixActor::<PANIC, RETRY> {
                    hooks: Arc::clone(&hooks),
                },
            )
            .await
            .map(|_| ())
    };
    assert!(result.is_err());

    let expected_starts = if RETRY { 2 } else { 1 };
    let expected_restarts = usize::from(RETRY);
    assert_eq!(hooks.pre_starts.load(Ordering::SeqCst), expected_starts);
    assert_eq!(hooks.pre_restarts.load(Ordering::SeqCst), expected_restarts);
    assert_eq!(hooks.pre_stops.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.post_stops.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.live_tasks.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.task_drops.load(Ordering::SeqCst), expected_starts);
    assert!(
        hooks
            .tasks
            .lock()
            .unwrap()
            .iter()
            .all(|task| task.is_finished())
    );

    let path = if as_child {
        ActorPath::from("/user/startup-parent/child")
    } else {
        ActorPath::from("/user/startup-root")
    };
    assert!(matches!(
        system
            .get_actor::<StartupMatrixActor<PANIC, RETRY>>(&path)
            .await,
        Err(Error::NotFound { .. })
    ));
    harness.shutdown().await;
    assert_eq!(hooks.task_drops.load(Ordering::SeqCst), expected_starts);
}

#[test(tokio::test)]
async fn test_failed_startup_root_child_error_panic_strategy_matrix() {
    for as_child in [false, true] {
        check_failed_startup::<false, false>(as_child).await;
        check_failed_startup::<false, true>(as_child).await;
        check_failed_startup::<true, false>(as_child).await;
        check_failed_startup::<true, true>(as_child).await;
    }
}

// ---------------------------------------------------------------------------
// A synchronously blocked child delays completion but reports Incomplete
// ---------------------------------------------------------------------------

struct SyncTaskGuard(Arc<AtomicUsize>);

impl Drop for SyncTaskGuard {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct SyncChildParent {
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
    tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    task_drops: Arc<AtomicUsize>,
}

impl NotPersistentActor for SyncChildParent {}

#[async_trait]
impl Actor for SyncChildParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SyncChildParent", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            SyncBlockingChild {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
                tasks: Arc::clone(&self.tasks),
                task_drops: Arc::clone(&self.task_drops),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for SyncChildParent {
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
struct SyncBlockingChild {
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
    tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    task_drops: Arc<AtomicUsize>,
}

impl NotPersistentActor for SyncBlockingChild {}

#[async_trait]
impl Actor for SyncBlockingChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SyncBlockingChild", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        for _ in 0..2 {
            let guard = SyncTaskGuard(Arc::clone(&self.task_drops));
            let task = ctx.spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            });
            self.tasks.lock().unwrap().push(task);
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for SyncBlockingChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.wait();
        self.release.wait();
        Ok(())
    }
}

async fn wait_at_barrier(barrier: Arc<Barrier>) {
    tokio::task::spawn_blocking(move || barrier.wait())
        .await
        .expect("barrier task must finish");
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_sync_blocked_child_is_incomplete_then_cleans_before_closed() {
    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let mut events = system.subscribe_system_events();
    let runner_task = tokio::spawn(async move { runner.run().await });
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let tasks = Arc::new(Mutex::new(Vec::new()));
    let task_drops = Arc::new(AtomicUsize::new(0));
    let parent = system
        .create_root_actor(
            "sync-child-parent",
            SyncChildParent {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                tasks: Arc::clone(&tasks),
                task_drops: Arc::clone(&task_drops),
            },
        )
        .await
        .unwrap();
    let child_path = ActorPath::from("/user/sync-child-parent/child");
    let child: ActorRef<SyncBlockingChild> =
        system.get_actor(&child_path).await.unwrap();
    child.tell(UnitMsg).await.unwrap();
    wait_at_barrier(Arc::clone(&entered)).await;

    system.stop_system();
    let reason = tokio::time::timeout(TEST_TIMEOUT, runner_task)
        .await
        .expect("shutdown must report the missed child deadline")
        .unwrap();
    assert_eq!(reason, ShutdownReason::Incomplete);
    assert_eq!(reason.exit_code(), 2);
    assert!(!parent.is_closed());
    assert!(!child.is_closed());
    assert!(
        system
            .get_actor::<SyncChildParent>(&parent.path())
            .await
            .is_ok()
    );
    assert!(
        system
            .get_actor::<SyncBlockingChild>(&child_path)
            .await
            .is_ok()
    );
    assert!(tasks.lock().unwrap().iter().any(|task| !task.is_finished()));
    match tokio::time::timeout(TEST_TIMEOUT, events.recv())
        .await
        .expect("the incomplete event must be emitted")
        .unwrap()
    {
        SystemEvent::StopSystem(event_reason) => {
            assert_eq!(event_reason, ShutdownReason::Incomplete);
        }
    }

    wait_at_barrier(release).await;
    tokio::time::timeout(TEST_TIMEOUT, child.closed())
        .await
        .expect("child cleanup must finish after synchronous release");
    tokio::time::timeout(TEST_TIMEOUT, parent.closed())
        .await
        .expect("parent cleanup must follow its child");
    assert!(tasks.lock().unwrap().iter().all(|task| task.is_finished()));
    assert_eq!(task_drops.load(Ordering::SeqCst), 2);
    assert!(matches!(
        system.get_actor::<SyncChildParent>(&parent.path()).await,
        Err(Error::NotFound { .. })
    ));
    assert!(matches!(
        system.get_actor::<SyncBlockingChild>(&child_path).await,
        Err(Error::NotFound { .. })
    ));
}

// ---------------------------------------------------------------------------
// Failed attempts release children and join tasks before the next attempt
// ---------------------------------------------------------------------------

#[derive(Default)]
struct AttemptHooks {
    starts: AtomicUsize,
    restarts: AtomicUsize,
    live_tasks: AtomicUsize,
    task_drops: AtomicUsize,
    child_stops: AtomicUsize,
    live_owners: AtomicUsize,
    fence_displacements: AtomicUsize,
    saw_exists: AtomicBool,
    task_overlap: AtomicBool,
    missing_join: AtomicBool,
    instances: Mutex<Vec<ActorInstanceId>>,
    tasks: Mutex<Vec<Vec<tokio::task::JoinHandle<()>>>>,
}

struct AttemptTaskGuard {
    hooks: Arc<AttemptHooks>,
}

impl AttemptTaskGuard {
    fn new(hooks: Arc<AttemptHooks>) -> Self {
        hooks.live_tasks.fetch_add(1, Ordering::SeqCst);
        Self { hooks }
    }
}

impl Drop for AttemptTaskGuard {
    fn drop(&mut self) {
        self.hooks.live_tasks.fetch_sub(1, Ordering::SeqCst);
        self.hooks.task_drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct AttemptResourceChild {
    hooks: Arc<AttemptHooks>,
}

impl NotPersistentActor for AttemptResourceChild {}

#[async_trait]
impl Actor for AttemptResourceChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("AttemptResourceChild", id = %id)
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if self.hooks.live_owners.fetch_add(1, Ordering::SeqCst) != 0 {
            self.hooks
                .fence_displacements
                .fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.live_owners.fetch_sub(1, Ordering::SeqCst);
        self.hooks.child_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for AttemptResourceChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptMode {
    Startup,
    ForcedRestart,
}

#[derive(Debug, Clone)]
enum AttemptMessage {
    Fail,
    Ping,
}

impl Message for AttemptMessage {}

#[derive(Clone)]
struct AttemptActor {
    hooks: Arc<AttemptHooks>,
    mode: AttemptMode,
}

impl NotPersistentActor for AttemptActor {}

impl AttemptActor {
    async fn prepare_attempt(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if self.hooks.live_tasks.load(Ordering::SeqCst) != 0 {
            self.hooks.task_overlap.store(true, Ordering::SeqCst);
        }
        if self
            .hooks
            .tasks
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .any(|task| !task.is_finished())
        {
            self.hooks.missing_join.store(true, Ordering::SeqCst);
        }

        let child = AttemptResourceChild {
            hooks: Arc::clone(&self.hooks),
        };
        match ctx.create_child("owned", child).await {
            Ok(reference) => {
                self.hooks
                    .instances
                    .lock()
                    .unwrap()
                    .push(reference.instance_id());
            }
            Err(error) => {
                if matches!(error, Error::Exists { .. }) {
                    self.hooks.saw_exists.store(true, Ordering::SeqCst);
                }
                return Err(error);
            }
        }

        let mut tasks = Vec::new();
        for _ in 0..2 {
            let guard = AttemptTaskGuard::new(Arc::clone(&self.hooks));
            tasks.push(ctx.spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            }));
        }
        self.hooks.tasks.lock().unwrap().push(tasks);
        Ok(())
    }
}

#[async_trait]
impl Actor for AttemptActor {
    type Message = AttemptMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("AttemptActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(2),
        ))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let attempt = self.hooks.starts.fetch_add(1, Ordering::SeqCst) + 1;
        if self.mode == AttemptMode::Startup {
            self.prepare_attempt(ctx).await?;
            if attempt == 1 {
                return Err(Error::FunctionalCritical {
                    description: "fail the first pre_start".to_owned(),
                });
            }
        }
        Ok(())
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let attempt = self.hooks.restarts.fetch_add(1, Ordering::SeqCst) + 1;
        self.prepare_attempt(ctx).await?;
        if self.mode == AttemptMode::ForcedRestart && attempt == 1 {
            return Err(Error::FunctionalCritical {
                description: "fail the forced pre_restart".to_owned(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for AttemptActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: AttemptMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, AttemptMessage::Fail) {
            ctx.get_parent::<AttemptParent>()
                .await?
                .emit_fail(Error::FunctionalCritical {
                    description: "request a forced restart".to_owned(),
                })
                .await?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct AttemptParent {
    hooks: Arc<AttemptHooks>,
    mode: AttemptMode,
}

impl NotPersistentActor for AttemptParent {}

#[async_trait]
impl Actor for AttemptParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("AttemptParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            AttemptActor {
                hooks: Arc::clone(&self.hooks),
                mode: self.mode,
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for AttemptParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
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

fn assert_attempt_cleanup(hooks: &AttemptHooks) {
    assert!(!hooks.saw_exists.load(Ordering::SeqCst));
    assert!(!hooks.task_overlap.load(Ordering::SeqCst));
    assert!(!hooks.missing_join.load(Ordering::SeqCst));
    assert_eq!(hooks.fence_displacements.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.task_drops.load(Ordering::SeqCst), 2);
    assert_eq!(hooks.live_tasks.load(Ordering::SeqCst), 2);
    assert_eq!(hooks.child_stops.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.live_owners.load(Ordering::SeqCst), 1);
    let tasks = hooks.tasks.lock().unwrap();
    assert_eq!(tasks.len(), 2);
    assert!(tasks[0].iter().all(|task| task.is_finished()));
    assert!(tasks[1].iter().any(|task| !task.is_finished()));
    let instances = hooks.instances.lock().unwrap();
    assert_eq!(instances.len(), 2);
    assert_ne!(instances[0], instances[1]);
}

fn assert_final_attempt_cleanup(hooks: &AttemptHooks) {
    assert_eq!(hooks.live_tasks.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.task_drops.load(Ordering::SeqCst), 4);
    assert_eq!(hooks.child_stops.load(Ordering::SeqCst), 2);
    assert_eq!(hooks.live_owners.load(Ordering::SeqCst), 0);
    assert_eq!(hooks.fence_displacements.load(Ordering::SeqCst), 0);
    assert!(
        hooks
            .tasks
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .all(|task| task.is_finished())
    );
}

#[test(tokio::test)]
async fn test_failed_pre_start_joins_resources_before_next_attempt() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hooks = Arc::new(AttemptHooks::default());
    let _parent = system
        .create_root_actor(
            "attempt-parent",
            AttemptParent {
                hooks: Arc::clone(&hooks),
                mode: AttemptMode::Startup,
            },
        )
        .await
        .expect("the pre_restart attempt must succeed without Exists");
    assert_eq!(hooks.starts.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.restarts.load(Ordering::SeqCst), 1);
    assert_attempt_cleanup(&hooks);

    let current: ActorRef<AttemptResourceChild> = system
        .get_actor(&ActorPath::from("/user/attempt-parent/child/owned"))
        .await
        .unwrap();
    assert_eq!(current.instance_id(), hooks.instances.lock().unwrap()[1]);
    current.ask(UnitMsg).await.unwrap();
    harness.shutdown().await;
    assert_final_attempt_cleanup(&hooks);
}

#[test(tokio::test)]
async fn test_forced_pre_restart_failure_joins_resources_before_retry() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hooks = Arc::new(AttemptHooks::default());
    let _parent = system
        .create_root_actor(
            "attempt-parent",
            AttemptParent {
                hooks: Arc::clone(&hooks),
                mode: AttemptMode::ForcedRestart,
            },
        )
        .await
        .unwrap();
    let actor: ActorRef<AttemptActor> = system
        .get_actor(&ActorPath::from("/user/attempt-parent/child"))
        .await
        .unwrap();
    let instance = actor.instance_id();
    actor.tell(AttemptMessage::Fail).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, actor.ask(AttemptMessage::Ping))
        .await
        .expect("the retry after a forced failure must answer")
        .unwrap();

    assert_eq!(hooks.starts.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.restarts.load(Ordering::SeqCst), 2);
    assert_eq!(actor.instance_id(), instance);
    assert_attempt_cleanup(&hooks);
    let current: ActorRef<AttemptResourceChild> = system
        .get_actor(&ActorPath::from("/user/attempt-parent/child/owned"))
        .await
        .unwrap();
    assert_eq!(current.instance_id(), hooks.instances.lock().unwrap()[1]);
    current.ask(UnitMsg).await.unwrap();
    harness.shutdown().await;
    assert_final_attempt_cleanup(&hooks);
}

// ---------------------------------------------------------------------------
// Fault restart joins tasks from the old incarnation before pre_restart
// ---------------------------------------------------------------------------

struct TaskJoinHooks {
    old_started: Notify,
    old_dropped: AtomicBool,
    blocking_started: Notify,
    blocking_finished: AtomicBool,
    blocking_release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    pre_stop_started: Notify,
    pre_stop_dropped: AtomicBool,
    pre_restart_entered: Notify,
    saw_old_dropped: AtomicBool,
    saw_pre_stop_dropped: AtomicBool,
    saw_blocking_finished: AtomicBool,
    restart_started: Notify,
    restart_dropped: AtomicBool,
}

impl TaskJoinHooks {
    fn new() -> (Arc<Self>, std::sync::mpsc::Sender<()>) {
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        (
            Arc::new(Self {
                old_started: Notify::new(),
                old_dropped: AtomicBool::new(false),
                blocking_started: Notify::new(),
                blocking_finished: AtomicBool::new(false),
                blocking_release: std::sync::Mutex::new(Some(release_rx)),
                pre_stop_started: Notify::new(),
                pre_stop_dropped: AtomicBool::new(false),
                pre_restart_entered: Notify::new(),
                saw_old_dropped: AtomicBool::new(false),
                saw_pre_stop_dropped: AtomicBool::new(false),
                saw_blocking_finished: AtomicBool::new(false),
                restart_started: Notify::new(),
                restart_dropped: AtomicBool::new(false),
            }),
            release_tx,
        )
    }
}

struct OldTaskGuard(Arc<TaskJoinHooks>);

impl Drop for OldTaskGuard {
    fn drop(&mut self) {
        self.0.old_dropped.store(true, Ordering::SeqCst);
    }
}

struct PreStopTaskGuard(Arc<TaskJoinHooks>);

impl Drop for PreStopTaskGuard {
    fn drop(&mut self) {
        self.0.pre_stop_dropped.store(true, Ordering::SeqCst);
    }
}

struct RestartTaskGuard(Arc<TaskJoinHooks>);

impl Drop for RestartTaskGuard {
    fn drop(&mut self) {
        self.0.restart_dropped.store(true, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone)]
enum TaskJoinMsg {
    Fail,
    Ping,
}

impl Message for TaskJoinMsg {}

struct TaskJoinParent {
    hooks: Arc<TaskJoinHooks>,
}

impl NotPersistentActor for TaskJoinParent {}

#[async_trait]
impl Actor for TaskJoinParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("TaskJoinParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            TaskJoinActor {
                hooks: Arc::clone(&self.hooks),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for TaskJoinParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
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

struct TaskJoinActor {
    hooks: Arc<TaskJoinHooks>,
}

impl NotPersistentActor for TaskJoinActor {}

#[async_trait]
impl Actor for TaskJoinActor {
    type Message = TaskJoinMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("TaskJoinActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let hooks = Arc::clone(&self.hooks);
        ctx.spawn(async move {
            let _guard = OldTaskGuard(Arc::clone(&hooks));
            hooks.old_started.notify_one();
            std::future::pending::<()>().await;
        });

        let hooks = Arc::clone(&self.hooks);
        let release = hooks
            .blocking_release
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .expect("blocking release receiver");
        ctx.spawned_tasks().spawn_blocking(move || {
            hooks.blocking_started.notify_one();
            let _ = release.recv();
            hooks.blocking_finished.store(true, Ordering::SeqCst);
        });
        Ok(())
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let hooks = Arc::clone(&self.hooks);
        hooks
            .saw_old_dropped
            .store(hooks.old_dropped.load(Ordering::SeqCst), Ordering::SeqCst);
        hooks.saw_pre_stop_dropped.store(
            hooks.pre_stop_dropped.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        hooks.saw_blocking_finished.store(
            hooks.blocking_finished.load(Ordering::SeqCst),
            Ordering::SeqCst,
        );
        hooks.pre_restart_entered.notify_one();

        let restart_hooks = Arc::clone(&hooks);
        ctx.spawn(async move {
            let _guard = RestartTaskGuard(Arc::clone(&restart_hooks));
            restart_hooks.restart_started.notify_one();
            std::future::pending::<()>().await;
        });
        Ok(())
    }

    async fn pre_stop(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let hooks = Arc::clone(&self.hooks);
        ctx.spawn(async move {
            let _guard = PreStopTaskGuard(Arc::clone(&hooks));
            hooks.pre_stop_started.notify_one();
            std::future::pending::<()>().await;
        });
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for TaskJoinActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: TaskJoinMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            TaskJoinMsg::Fail => {
                ctx.get_parent::<TaskJoinParent>()
                    .await?
                    .emit_fail(Error::Functional {
                        description: "trigger join-before-restart".to_owned(),
                    })
                    .await?;
            }
            TaskJoinMsg::Ping => {}
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn fault_restart_joins_pre_stop_and_blocking_tasks_before_pre_restart() {
    let harness = TestSystem::start();
    let (hooks, release_tx) = TaskJoinHooks::new();
    let parent = harness
        .system()
        .create_root_actor(
            "task-join-parent",
            TaskJoinParent {
                hooks: Arc::clone(&hooks),
            },
        )
        .await
        .expect("parent");
    let child: ActorRef<TaskJoinActor> = harness
        .system()
        .get_actor(&ActorPath::from("/user/task-join-parent/child"))
        .await
        .expect("child");

    tokio::time::timeout(TEST_TIMEOUT, hooks.old_started.notified())
        .await
        .expect("old task must start");
    tokio::time::timeout(TEST_TIMEOUT, hooks.blocking_started.notified())
        .await
        .expect("blocking task must start");

    child.tell(TaskJoinMsg::Fail).await.expect("trigger fault");
    tokio::time::timeout(TEST_TIMEOUT, hooks.pre_stop_started.notified())
        .await
        .expect("pre_stop task must start");

    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            hooks.pre_restart_entered.notified()
        )
        .await
        .is_err(),
        "pre_restart ran while the old blocking task was still active"
    );

    release_tx.send(()).expect("release blocking task");
    tokio::time::timeout(TEST_TIMEOUT, hooks.pre_restart_entered.notified())
        .await
        .expect("pre_restart must run after release");
    assert!(
        hooks.saw_old_dropped.load(Ordering::SeqCst),
        "the old async task guard must be dropped before pre_restart"
    );
    assert!(
        hooks.saw_pre_stop_dropped.load(Ordering::SeqCst),
        "tasks spawned in pre_stop must be joined before pre_restart"
    );
    assert!(
        hooks.saw_blocking_finished.load(Ordering::SeqCst),
        "spawn_blocking work must finish before pre_restart"
    );

    tokio::time::timeout(TEST_TIMEOUT, hooks.restart_started.notified())
        .await
        .expect("pre_restart task must start");
    tokio::time::timeout(TEST_TIMEOUT, child.ask(TaskJoinMsg::Ping))
        .await
        .expect("restarted actor must answer")
        .expect("restart ping");
    assert!(
        !hooks.restart_dropped.load(Ordering::SeqCst),
        "tasks created in pre_restart must survive the successful restart"
    );

    parent.ask_stop().await.expect("stop parent");
    assert!(
        hooks.restart_dropped.load(Ordering::SeqCst),
        "pre_restart task must be cleaned when the actor stops"
    );
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Stopping a child stuck in Failed cancels parent fault notification
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct BlockingFaultParent {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    gate_open: Arc<AtomicBool>,
    child_pre_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for BlockingFaultParent {}

#[async_trait]
impl Actor for BlockingFaultParent {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("BlockingFaultParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        for index in 0..3 {
            ctx.create_child(
                &format!("child-{index}"),
                BlockingFaultChild {
                    pre_stops: Arc::clone(&self.child_pre_stops),
                },
            )
            .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BlockingFaultParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        self.entered.notify_one();
        while !self.gate_open.load(Ordering::SeqCst) {
            let notified = self.release.notified();
            if self.gate_open.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
        ChildAction::Stop
    }
}

#[derive(Clone)]
struct BlockingFaultChild {
    pre_stops: Arc<AtomicUsize>,
}

impl NotPersistentActor for BlockingFaultChild {}

#[async_trait]
impl Actor for BlockingFaultChild {
    type Message = UnitMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("BlockingFaultChild", id = %id)
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.pre_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BlockingFaultChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: UnitMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.get_parent::<BlockingFaultParent>()
            .await?
            .emit_fail(Error::Functional {
                description: "child stuck awaiting parent decision".to_owned(),
            })
            .await?;
        Ok(())
    }
}

#[test(tokio::test)]
async fn stop_cancels_failed_child_waiting_on_blocked_parent() {
    let config = ActorSystemConfig {
        actor_stop_channel_size: 1,
        ..ActorSystemConfig::default()
    };
    let harness = TestSystem::start_with_config(config).unwrap();
    let system = harness.system();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gate_open = Arc::new(AtomicBool::new(false));
    let child_pre_stops = Arc::new(AtomicUsize::new(0));
    let parent = system
        .create_root_actor(
            "blocking-fault-parent",
            BlockingFaultParent {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                gate_open: Arc::clone(&gate_open),
                child_pre_stops: Arc::clone(&child_pre_stops),
            },
        )
        .await
        .unwrap();

    let mut children = Vec::new();
    for index in 0..3 {
        let child: ActorRef<BlockingFaultChild> = system
            .get_actor(&ActorPath::from(format!(
                "/user/blocking-fault-parent/child-{index}"
            )))
            .await
            .unwrap();
        children.push(child);
    }
    for child in &children {
        child.tell(UnitMsg).await.unwrap();
    }
    tokio::time::timeout(TEST_TIMEOUT, async {
        while child_pre_stops.load(Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all children must enter the fault shutdown path");
    tokio::time::timeout(TEST_TIMEOUT, entered.notified())
        .await
        .expect("parent must be blocked in on_child_fault");
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    let mut stops = Vec::new();
    for child in children {
        stops.push(tokio::spawn(async move { child.ask_stop().await }));
    }
    tokio::time::timeout(TEST_TIMEOUT, async {
        for stop in stops {
            stop.await
                .expect("child stop task")
                .expect("child must stop while parent is blocked");
        }
    })
    .await
    .expect(
        "all failed children must stop without waiting for parent decisions",
    );

    gate_open.store(true, Ordering::SeqCst);
    release.notify_waiters();
    parent.ask_stop().await.expect("stop parent");
    harness.shutdown().await;
}
