//! Contract tests for the sender path observed by `Handler::handle_message`.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, Error, Handler, Message,
    NotPersistentActor, Response, TestSystem,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use test_log::test;
use tracing::info_span;

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
struct Ping;

impl Message for Ping {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedSender(ActorPath);

impl Response for ObservedSender {}

#[derive(Clone)]
struct Receiver {
    seen: Arc<Mutex<Vec<ActorPath>>>,
}

impl NotPersistentActor for Receiver {}

#[async_trait]
impl Actor for Receiver {
    type Message = Ping;
    type Response = ObservedSender;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SenderReceiver", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for Receiver {
    async fn handle_message(
        &mut self,
        sender: ActorPath,
        _msg: Ping,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<ObservedSender, Error> {
        self.seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(sender.clone());
        Ok(ObservedSender(sender))
    }
}

#[derive(Debug, Clone)]
enum SourceMsg {
    Tell,
    Ask,
    SpawnTell,
}

impl Message for SourceMsg {}

#[derive(Clone)]
struct Source {
    target: ActorRef<Receiver>,
}

impl NotPersistentActor for Source {}

#[async_trait]
impl Actor for Source {
    type Message = SourceMsg;
    type Response = ObservedSender;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SenderSource", id = %id)
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        // Lifecycle hooks run in the actor's execution context too.
        self.target.tell(Ping).await
    }
}

#[async_trait]
impl Handler<Self> for Source {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SourceMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ObservedSender, Error> {
        match msg {
            SourceMsg::Tell => {
                self.target.tell(Ping).await?;
                Ok(ObservedSender(ActorPath::from("/")))
            }
            SourceMsg::Ask => self.target.ask(Ping).await,
            SourceMsg::SpawnTell => {
                let target = self.target.clone();
                ctx.spawn(async move {
                    let _ = target.tell(Ping).await;
                });
                Ok(ObservedSender(ActorPath::from("/")))
            }
        }
    }
}

async fn wait_for_seen(
    seen: &Arc<Mutex<Vec<ActorPath>>>,
    expected: usize,
) -> Vec<ActorPath> {
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let snapshot = seen
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if snapshot.len() >= expected {
                return snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("expected sender observation")
}

#[test(tokio::test)]
async fn actor_to_actor_sends_and_lifecycle_use_sender_path() {
    let harness = TestSystem::start();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let receiver = harness
        .system()
        .create_root_actor("sender-receiver", Receiver { seen: seen.clone() })
        .await
        .expect("receiver");
    let source = harness
        .system()
        .create_root_actor(
            "sender-source",
            Source {
                target: receiver.clone(),
            },
        )
        .await
        .expect("source");
    let source_path = source.path().clone();

    // pre_start send already carries the source path.
    let observed = wait_for_seen(&seen, 1).await;
    assert_eq!(observed[0], source_path);

    source.tell(SourceMsg::Tell).await.expect("tell");
    let observed = wait_for_seen(&seen, 2).await;
    assert_eq!(observed[1], source_path);

    let response = source.ask(SourceMsg::Ask).await.expect("ask");
    assert_eq!(response.0, source_path);

    source.tell(SourceMsg::SpawnTell).await.expect("spawn tell");
    let observed = wait_for_seen(&seen, 4).await;
    assert_eq!(observed[3], source_path);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn external_and_non_context_tasks_have_empty_sender() {
    let harness = TestSystem::start();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let receiver = harness
        .system()
        .create_root_actor("external-receiver", Receiver { seen: seen.clone() })
        .await
        .expect("receiver");

    let response = receiver.ask(Ping).await.expect("external ask");
    assert!(response.0.is_empty());
    assert!(response.0.to_string() == "/");

    let spawned_receiver = receiver.clone();
    tokio::spawn(async move {
        let _ = spawned_receiver.tell(Ping).await;
    })
    .await
    .expect("spawned sender task");
    let observed = wait_for_seen(&seen, 2).await;
    assert!(observed[1].is_empty());

    harness.shutdown().await;
}

#[derive(Debug, Clone)]
enum ParentMsg {
    FromChild,
}

impl Message for ParentMsg {}

struct Parent {
    seen: Arc<Mutex<Vec<ActorPath>>>,
}

impl NotPersistentActor for Parent {}

#[async_trait]
impl Actor for Parent {
    type Message = ParentMsg;
    type Response = ObservedSender;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SenderParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("child", ChildActor).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for Parent {
    async fn handle_message(
        &mut self,
        sender: ActorPath,
        _msg: ParentMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<ObservedSender, Error> {
        self.seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(sender.clone());
        Ok(ObservedSender(sender))
    }
}

#[derive(Clone)]
struct ChildActor;

impl NotPersistentActor for ChildActor {}

#[derive(Debug, Clone)]
struct ChildToParent;

impl Message for ChildToParent {}

#[async_trait]
impl Actor for ChildActor {
    type Message = ChildToParent;
    type Response = ObservedSender;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SenderChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for ChildActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: ChildToParent,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ObservedSender, Error> {
        let parent = ctx.get_parent::<Parent>().await?;
        parent.ask(ParentMsg::FromChild).await
    }
}

#[test(tokio::test)]
async fn parent_ref_messages_use_child_sender_path() {
    let harness = TestSystem::start();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let parent = harness
        .system()
        .create_root_actor("sender-parent", Parent { seen: seen.clone() })
        .await
        .expect("parent");
    let child_ref = harness
        .system()
        .get_actor::<ChildActor>(&ActorPath::from("/user/sender-parent/child"))
        .await
        .expect("child");
    let child_path = child_ref.path().clone();

    let response = child_ref.ask(ChildToParent).await.expect("child ask");
    assert_eq!(response.0, child_path);
    assert_eq!(parent.path().to_string(), "/user/sender-parent");
    assert_eq!(
        seen.lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_slice(),
        &[child_path]
    );

    harness.shutdown().await;
}

#[derive(Clone)]
struct WatchTarget;

impl NotPersistentActor for WatchTarget {}

#[async_trait]
impl Actor for WatchTarget {
    type Message = Ping;
    type Response = ObservedSender;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("WatchTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for WatchTarget {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: Ping,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<ObservedSender, Error> {
        Ok(ObservedSender(ActorPath::from("/")))
    }
}

#[derive(Debug, Clone)]
enum WatcherMsg {
    Install(ActorRef<WatchTarget>),
    Terminated,
}

impl Message for WatcherMsg {}

struct Watcher {
    seen: Arc<Mutex<Option<ActorPath>>>,
}

impl NotPersistentActor for Watcher {}

#[async_trait]
impl Actor for Watcher {
    type Message = WatcherMsg;
    type Response = ObservedSender;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("SenderWatcher", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for Watcher {
    async fn handle_message(
        &mut self,
        sender: ActorPath,
        msg: WatcherMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ObservedSender, Error> {
        match msg {
            WatcherMsg::Install(target) => {
                ctx.watch(&target, |_terminated| WatcherMsg::Terminated)
                    .await?;
                Ok(ObservedSender(ActorPath::from("/")))
            }
            WatcherMsg::Terminated => {
                *self
                    .seen
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                    Some(sender.clone());
                Ok(ObservedSender(sender))
            }
        }
    }
}

#[test(tokio::test)]
async fn watch_notifications_use_terminated_actor_sender_path() {
    let harness = TestSystem::start();
    let seen = Arc::new(Mutex::new(None));
    let watcher = harness
        .system()
        .create_root_actor("sender-watcher", Watcher { seen: seen.clone() })
        .await
        .expect("watcher");
    let target = harness
        .system()
        .create_root_actor("sender-watched", WatchTarget)
        .await
        .expect("target");
    let target_path = target.path().clone();

    watcher
        .ask(WatcherMsg::Install(target.clone()))
        .await
        .expect("install watch");
    target.ask_stop().await.expect("stop target");

    let observed = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if let Some(path) = seen
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
            {
                return path;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("watch notification must arrive");
    assert_eq!(observed, target_path);

    harness.shutdown().await;
}
