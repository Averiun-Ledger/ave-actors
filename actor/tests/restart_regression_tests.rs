use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ActorSystem, ChildAction, Error,
    Event, Handler, IntervalStrategy, Message, NoIntervalStrategy,
    NotPersistentActor, Response, RetryActor, RetryMessage, ShutdownReason,
    Strategy, SupervisionStrategy, TestSystem,
};
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use test_log::test;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::info_span;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum StartMessage {
    Ping,
}

impl Message for StartMessage {}

#[derive(Debug, Clone, PartialEq)]
enum StartResponse {
    Pong,
}

impl Response for StartResponse {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StartEvent;

impl Event for StartEvent {}

#[derive(Clone)]
struct AlwaysFailStartActor;

impl NotPersistentActor for AlwaysFailStartActor {}

#[async_trait]
impl Actor for AlwaysFailStartActor {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("AlwaysFailStartActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Stop
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Err(Error::FunctionalCritical {
            description: "forced pre_start failure".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for AlwaysFailStartActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Clone)]
struct HealthyActor;

impl NotPersistentActor for HealthyActor {}

#[async_trait]
impl Actor for HealthyActor {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("HealthyActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for HealthyActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Default)]
struct RestartHooks {
    pre_restart_calls: AtomicUsize,
    ping_calls: AtomicUsize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum RestartMessage {
    Ping,
    Fail,
}

impl Message for RestartMessage {}

#[derive(Debug, Clone, PartialEq)]
enum RestartResponse {
    Pong(usize),
    RestartScheduled,
}

impl Response for RestartResponse {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RestartEvent;

impl Event for RestartEvent {}

/// Parent that creates a `RuntimeRestartActor` child and restarts it on fault.
#[derive(Clone)]
struct RestartParent {
    child_hooks: Arc<RestartHooks>,
}

impl NotPersistentActor for RestartParent {}

#[async_trait]
impl Actor for RestartParent {
    type Message = RestartMessage;
    type Response = RestartResponse;
    type Event = RestartEvent;
    type SinkEvent = Self::Event;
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
        let child = RuntimeRestartActor::new(self.child_hooks.clone());
        ctx.create_child("restart_child", child).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for RestartParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RestartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<RestartResponse, Error> {
        match msg {
            RestartMessage::Ping => Ok(RestartResponse::Pong(0)),
            RestartMessage::Fail => Ok(RestartResponse::RestartScheduled),
        }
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
struct RuntimeRestartActor {
    hooks: Arc<RestartHooks>,
}

impl RuntimeRestartActor {
    const fn new(hooks: Arc<RestartHooks>) -> Self {
        Self { hooks }
    }
}

impl NotPersistentActor for RuntimeRestartActor {}

#[async_trait]
impl Actor for RuntimeRestartActor {
    type Message = RestartMessage;
    type Response = RestartResponse;
    type Event = RestartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RuntimeRestartActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::Interval(IntervalStrategy::new(
            4,
            Duration::from_millis(10),
        )))
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.pre_restart_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for RuntimeRestartActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RestartMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<RestartResponse, Error> {
        match msg {
            RestartMessage::Ping => {
                let ping =
                    self.hooks.ping_calls.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(RestartResponse::Pong(ping))
            }
            RestartMessage::Fail => {
                ctx.get_parent::<RestartParent>()
                    .await?
                    .emit_fail(Error::FunctionalCritical {
                        description: "forced runtime failure".to_owned(),
                    })
                    .await?;
                Ok(RestartResponse::RestartScheduled)
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CountMessage;

impl Message for CountMessage {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CountEvent;

impl Event for CountEvent {}

#[derive(Clone)]
struct CountingTarget {
    deliveries: Arc<AtomicUsize>,
}

impl NotPersistentActor for CountingTarget {}

#[async_trait]
impl Actor for CountingTarget {
    type Message = CountMessage;
    type Response = ();
    type Event = CountEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CountingTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CountingTarget {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: CountMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.deliveries.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum RootErrorMessage {
    Emit,
    Ping,
}

impl Message for RootErrorMessage {}

#[derive(Debug, Clone, PartialEq)]
enum RootErrorResponse {
    Ok,
}

impl Response for RootErrorResponse {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RootErrorEvent;

impl Event for RootErrorEvent {}

/// Parent that observes errors escalated by its child `RootErrorActor`.
#[derive(Clone)]
struct ErrorParent {
    errors_seen: Arc<AtomicUsize>,
}

impl NotPersistentActor for ErrorParent {}

#[async_trait]
impl Actor for ErrorParent {
    type Message = RootErrorMessage;
    type Response = RootErrorResponse;
    type Event = RootErrorEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ErrorParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("error_child", RootErrorActor).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ErrorParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RootErrorMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<RootErrorResponse, Error> {
        match msg {
            RootErrorMessage::Emit | RootErrorMessage::Ping => {
                Ok(RootErrorResponse::Ok)
            }
        }
    }

    async fn on_child_error(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) {
        self.errors_seen.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct RootErrorActor;

impl NotPersistentActor for RootErrorActor {}

#[async_trait]
impl Actor for RootErrorActor {
    type Message = RootErrorMessage;
    type Response = RootErrorResponse;
    type Event = RootErrorEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RootErrorActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for RootErrorActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RootErrorMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<RootErrorResponse, Error> {
        match msg {
            RootErrorMessage::Emit => {
                ctx.get_parent::<ErrorParent>()
                    .await?
                    .emit_error(Error::Functional {
                        description: "root emitted error".to_owned(),
                    })
                    .await?;
            }
            RootErrorMessage::Ping => {}
        }
        Ok(RootErrorResponse::Ok)
    }
}

#[derive(Clone)]
struct HangingStartActor {
    started: Arc<Notify>,
}

impl NotPersistentActor for HangingStartActor {}

#[async_trait]
impl Actor for HangingStartActor {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("HangingStartActor", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.started.notify_one();
        // timing: hangs far beyond startup_timeout so the test verifies the
        // timeout aborts the stuck actor.
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for HangingStartActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum StopControl {
    BlockChild,
}

impl Message for StopControl {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StopEvent;

impl Event for StopEvent {}

#[derive(Clone)]
struct BlockingChild {
    entered: Arc<Notify>,
}

impl NotPersistentActor for BlockingChild {}

#[async_trait]
impl Actor for BlockingChild {
    type Message = StopControl;
    type Response = ();
    type Event = StopEvent;
    type SinkEvent = Self::Event;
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
        _msg: StopControl,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        // timing: blocks far beyond stop_timeout so the test verifies the
        // configured shutdown timeout path.
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(())
    }
}

#[derive(Clone)]
struct ParentWithBlockingChild {
    child_entered: Arc<Notify>,
}

impl NotPersistentActor for ParentWithBlockingChild {}

#[async_trait]
impl Actor for ParentWithBlockingChild {
    type Message = StopControl;
    type Response = ();
    type Event = StopEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ParentWithBlockingChild", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let child = BlockingChild {
            entered: self.child_entered.clone(),
        };
        let _: ActorRef<BlockingChild> =
            ctx.create_child("child", child).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ParentWithBlockingChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: StopControl,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            StopControl::BlockChild => {
                let child = ctx.get_child::<BlockingChild>("child").await?;
                child.tell(StopControl::BlockChild).await?;
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
struct BlockingRootActor {
    entered: Arc<Notify>,
}

impl NotPersistentActor for BlockingRootActor {}

#[async_trait]
impl Actor for BlockingRootActor {
    type Message = StopControl;
    type Response = ();
    type Event = StopEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BlockingRootActor", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }
}

#[async_trait]
impl Handler<Self> for BlockingRootActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StopControl,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        // timing: blocks far beyond the root stop timeout so the test
        // verifies system shutdown respects the configured timeout.
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(())
    }
}

struct ActorSystemRefHandle {
    system: ave_actors_actor::SystemRef,
    runner: tokio::task::JoinHandle<ShutdownReason>,
}

fn spawn_system() -> ActorSystemRefHandle {
    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let runner = tokio::spawn(async move { runner.run().await });
    ActorSystemRefHandle { system, runner }
}

#[derive(Clone)]
struct BlockedStopChild {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for BlockedStopChild {}

#[async_trait]
impl Actor for BlockedStopChild {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BlockedStopChild", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        None
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BlockedStopChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Clone)]
struct FailingStartWithChild {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for FailingStartWithChild {}

#[async_trait]
impl Actor for FailingStartWithChild {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FailingStartWithChild", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(Duration::from_millis(50))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "blocked-child",
            BlockedStopChild {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
            },
        )
        .await?;
        Err(Error::Functional {
            description: "startup fails after creating a child".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for FailingStartWithChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[test(tokio::test)]
async fn test_cleanup_after_pre_start_failure_allows_recreate() {
    let harness = TestSystem::start();
    let system = harness.system();

    let result = system
        .create_root_actor("reusable-name", AlwaysFailStartActor)
        .await;
    assert!(
        matches!(result, Err(Error::FunctionalCritical { .. })),
        "pre_start error must be returned to the caller, got {result:?}"
    );

    let actor_ref = system
        .create_root_actor("reusable-name", HealthyActor)
        .await
        .expect("failed actor should have been removed from registry");

    let response = actor_ref.ask(StartMessage::Ping).await.unwrap();
    assert_eq!(response, StartResponse::Pong);

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_pre_start_error_waits_bounded_for_blocked_child_cleanup() {
    let harness = TestSystem::start();
    let system = harness.system().clone();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let creating = {
        let system = system.clone();
        let actor = FailingStartWithChild {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        };
        tokio::spawn(async move {
            system.create_root_actor("blocked-start", actor).await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("parent cleanup must reach the blocking child's pre_stop");
    let result = tokio::time::timeout(Duration::from_secs(3), creating)
        .await
        .expect("creation must return even though child cleanup is blocked")
        .expect("creation task must not panic");
    assert!(
        matches!(result, Err(Error::Timeout { .. })),
        "startup deadline must bound the blocked cleanup, got {result:?}"
    );

    let path = ActorPath::from("/user/blocked-start");
    let duplicate = system
        .create_root_actor("blocked-start", HealthyActor)
        .await;
    assert!(
        matches!(duplicate, Err(Error::Exists { .. })),
        "path must stay reserved until cleanup completes"
    );
    let old: ActorRef<FailingStartWithChild> = system
        .get_actor(&path)
        .await
        .expect("blocked actor remains registered during cleanup");

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), old.closed())
        .await
        .expect("cleanup must finish after releasing the child");
    assert!(matches!(
        system.get_actor::<FailingStartWithChild>(&path).await,
        Err(Error::NotFound { .. })
    ));
    let replacement = system
        .create_root_actor("blocked-start", HealthyActor)
        .await
        .expect("path is reusable after full cleanup");
    replacement.tell_stop().await;

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_startup_timeout_aborts_stuck_actor_and_releases_path() {
    let harness = TestSystem::start();
    let system = harness.system();
    let started = Arc::new(Notify::new());

    let result = system
        .create_root_actor(
            "slow-start",
            HangingStartActor {
                started: started.clone(),
            },
        )
        .await;

    assert!(
        matches!(result, Err(Error::Timeout { duration }) if duration == Duration::from_millis(20))
    );
    assert!(
        system
            .get_actor::<HangingStartActor>(&ActorPath::from(
                "/user/slow-start"
            ))
            .await
            .is_err()
    );

    let actor_ref = system
        .create_root_actor("slow-start", HealthyActor)
        .await
        .expect("startup timeout should release actor path");
    let response = actor_ref.ask(StartMessage::Ping).await.unwrap();
    assert_eq!(response, StartResponse::Pong);

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_runtime_restart_preserves_registry_lookup() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hooks = Arc::new(RestartHooks::default());

    let _parent_ref = system
        .create_root_actor(
            "restart-registry",
            RestartParent {
                child_hooks: hooks.clone(),
            },
        )
        .await
        .unwrap();

    let actor_ref: ActorRef<RuntimeRestartActor> = system
        .get_actor(&ActorPath::from("/user/restart-registry/restart_child"))
        .await
        .unwrap();

    actor_ref.tell(RestartMessage::Fail).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let path = ActorPath::from("/user/restart-registry/restart_child");
    loop {
        if hooks.pre_restart_calls.load(Ordering::SeqCst) > 0 {
            let fetched = system
                .get_actor::<RuntimeRestartActor>(&path)
                .await
                .expect("restarted actor should remain registered");
            let response = fetched.ask(RestartMessage::Ping).await.unwrap();
            assert_eq!(response, RestartResponse::Pong(1));
            break;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "actor never restarted"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_runtime_restart_resumes_mailbox_processing() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hooks = Arc::new(RestartHooks::default());

    let _parent_ref = system
        .create_root_actor(
            "restart-mailbox",
            RestartParent {
                child_hooks: hooks.clone(),
            },
        )
        .await
        .unwrap();

    let actor_ref: ActorRef<RuntimeRestartActor> = system
        .get_actor(&ActorPath::from("/user/restart-mailbox/restart_child"))
        .await
        .unwrap();

    actor_ref.tell(RestartMessage::Fail).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if hooks.pre_restart_calls.load(Ordering::SeqCst) > 0 {
            match actor_ref.ask(RestartMessage::Ping).await {
                Ok(RestartResponse::Pong(count)) => {
                    assert!(count >= 1);
                    break;
                }
                Ok(other) => {
                    panic!("unexpected response after restart: {other:?}")
                }
                Err(Error::ActorStopped) => {}
                Err(error) => {
                    panic!("unexpected ask error after restart: {error:?}")
                }
            }
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "actor did not resume mailbox processing"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_retry_actor_with_no_interval_strategy_retries_immediately() {
    let harness = TestSystem::start();
    let system = harness.system();
    let deliveries = Arc::new(AtomicUsize::new(0));

    let retry_actor = RetryActor::new(
        CountingTarget {
            deliveries: deliveries.clone(),
        },
        CountMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(3)),
    );

    let retry_ref: ActorRef<RetryActor<CountingTarget>> = system
        .create_root_actor("no-interval-retry", retry_actor)
        .await
        .unwrap();

    retry_ref.tell(RetryMessage::Retry).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        if deliveries.load(Ordering::SeqCst) == 3 {
            break;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "RetryActor with NoIntervalStrategy did not deliver all retries"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    retry_ref.ask_stop().await.unwrap();
    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_create_root_actor_rejected_once_shutdown_starts() {
    let harness = TestSystem::start();
    let system = harness.system().clone();

    system.stop_system();

    let result = system.create_root_actor("late-root", HealthyActor).await;
    assert!(matches!(result, Err(Error::SystemStopped)));
    assert!(
        system
            .get_actor::<HealthyActor>(&ActorPath::from("/user/late-root"))
            .await
            .is_err()
    );

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);

    let result = system.create_root_actor("late-root-2", HealthyActor).await;
    assert!(matches!(result, Err(Error::SystemStopped)));
}

#[test(tokio::test)]
async fn test_child_emit_error_propagates_to_parent_without_stopping_child() {
    let harness = TestSystem::start();
    let system = harness.system();
    let errors_seen = Arc::new(AtomicUsize::new(0));

    let _parent_ref: ActorRef<ErrorParent> = system
        .create_root_actor(
            "root-error",
            ErrorParent {
                errors_seen: errors_seen.clone(),
            },
        )
        .await
        .unwrap();

    let actor_ref: ActorRef<RootErrorActor> = system
        .get_actor(&ActorPath::from("/user/root-error/error_child"))
        .await
        .unwrap();

    actor_ref.tell(RootErrorMessage::Emit).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if errors_seen.load(Ordering::SeqCst) >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "parent should receive the child error"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let response = actor_ref.ask(RootErrorMessage::Ping).await.unwrap();
    assert_eq!(response, RootErrorResponse::Ok);

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_parent_stop_uses_configured_shutdown_timeout_for_blocked_child() {
    let harness = TestSystem::start();
    let system = harness.system();
    let child_entered = Arc::new(Notify::new());

    let parent_ref: ActorRef<ParentWithBlockingChild> = system
        .create_root_actor(
            "blocked-child-parent",
            ParentWithBlockingChild {
                child_entered: child_entered.clone(),
            },
        )
        .await
        .unwrap();

    parent_ref.tell(StopControl::BlockChild).await.unwrap();
    child_entered.notified().await;

    tokio::time::timeout(Duration::from_secs(1), parent_ref.ask_stop())
        .await
        .expect("parent stop should not hang forever")
        .expect("parent stop should complete even if child is blocked");

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

#[test(tokio::test)]
async fn test_system_shutdown_uses_root_stop_timeout_for_blocked_root() {
    let mut handle = spawn_system();
    let root_entered = Arc::new(Notify::new());

    let root_ref: ActorRef<BlockingRootActor> = handle
        .system
        .create_root_actor(
            "blocked-root",
            BlockingRootActor {
                entered: root_entered.clone(),
            },
        )
        .await
        .unwrap();

    root_ref.tell(StopControl::BlockChild).await.unwrap();
    root_entered.notified().await;

    let shutdown =
        tokio::time::timeout(Duration::from_millis(50), &mut handle.runner)
            .await;
    assert!(
        shutdown.is_err(),
        "runner should still be alive before stop_system"
    );

    handle.system.stop_system();

    let shutdown =
        tokio::time::timeout(Duration::from_secs(1), &mut handle.runner)
            .await
            .expect("system shutdown should respect configured timeout")
            .expect("runner task should not panic");
    assert_eq!(shutdown, ShutdownReason::Incomplete);
    assert_eq!(shutdown.exit_code(), 2);
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum BackoffMsg {
    Trigger,
}

impl Message for BackoffMsg {}

#[derive(Debug, Clone, PartialEq)]
struct BackoffResponse;

impl Response for BackoffResponse {}

#[derive(Clone)]
struct BackoffParent;

impl NotPersistentActor for BackoffParent {}

#[async_trait]
impl Actor for BackoffParent {
    type Message = BackoffMsg;
    type Response = BackoffResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BackoffParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("child", BackoffChild).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BackoffParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: BackoffMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<BackoffResponse, Error> {
        match msg {
            BackoffMsg::Trigger => {
                let child: ActorRef<BackoffChild> =
                    ctx.get_child("child").await.unwrap();
                child.tell(BackoffChildMsg).await.unwrap();
                Ok(BackoffResponse)
            }
        }
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        ChildAction::Restart
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackoffChildMsg;

impl Message for BackoffChildMsg {}

#[derive(Debug, Clone, PartialEq)]
struct BackoffChildResponse;

impl Response for BackoffChildResponse {}

#[derive(Clone)]
struct BackoffChild;

impl NotPersistentActor for BackoffChild {}

#[async_trait]
impl Actor for BackoffChild {
    type Message = BackoffChildMsg;
    type Response = BackoffChildResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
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
            Duration::from_secs(30),
        )))
    }
}

#[async_trait]
impl Handler<Self> for BackoffChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: BackoffChildMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<BackoffChildResponse, Error> {
        ctx.get_parent::<BackoffParent>()
            .await?
            .emit_fail(Error::Functional {
                description: "forced fault into 30s backoff".to_owned(),
            })
            .await?;
        Ok(BackoffChildResponse)
    }
}

#[test(tokio::test)]
async fn test_stop_interrupts_retry_backoff() {
    let harness = TestSystem::start();
    let system = harness.system();

    let parent_ref = system
        .create_root_actor("backoff-parent", BackoffParent)
        .await
        .unwrap();

    // Fault the child: the parent restarts it, landing the child in its
    // 30s retry backoff. Stopping it then must not wait out the backoff.
    parent_ref.tell(BackoffMsg::Trigger).await.unwrap();
    // timing: waits out the fault-to-backoff cycle, which exposes no
    // observable signal to poll before stopping the child.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let child_ref: ActorRef<BackoffChild> = system
        .get_actor(&ActorPath::from("/user/backoff-parent/child"))
        .await
        .unwrap();
    let start = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(5), child_ref.ask_stop())
        .await
        .expect("stop must interrupt the backoff wait")
        .expect("ask_stop must succeed");
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "stop waited out the backoff"
    );

    harness.shutdown().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TimeoutInitMsg;

impl Message for TimeoutInitMsg {}

#[derive(Clone)]
struct TimeoutInitChild {
    terminated: Arc<std::sync::atomic::AtomicBool>,
}

impl NotPersistentActor for TimeoutInitChild {}

#[async_trait]
impl Actor for TimeoutInitChild {
    type Message = TimeoutInitMsg;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("TimeoutInitChild", id = %id)
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.terminated.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for TimeoutInitChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: TimeoutInitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Clone)]
struct TimeoutInitParent {
    terminated_child: Arc<std::sync::atomic::AtomicBool>,
}

impl NotPersistentActor for TimeoutInitParent {}

#[async_trait]
impl Actor for TimeoutInitParent {
    type Message = TimeoutInitMsg;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("TimeoutInitParent", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(Duration::from_millis(100))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            TimeoutInitChild {
                terminated: Arc::clone(&self.terminated_child),
            },
        )
        .await?;
        // Never finish: the startup timeout aborts this init.
        // timing: hangs far beyond startup_timeout (100ms) so the test
        // verifies the timeout stops already-created children.
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for TimeoutInitParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: TimeoutInitMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[test(tokio::test)]
async fn test_init_timeout_stops_already_created_children() {
    let harness = TestSystem::start();
    let system = harness.system();

    let terminated_child = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let result = system
        .create_root_actor(
            "timeout-parent",
            TimeoutInitParent {
                terminated_child: Arc::clone(&terminated_child),
            },
        )
        .await;
    assert!(
        matches!(result, Err(Error::Timeout { .. })),
        "create must fail with the startup timeout, got {:?}",
        result.as_ref().err()
    );

    // The orphaned child must be stopped, not leaked: its post_stop runs
    // and its path is deindexed.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        if terminated_child.load(Ordering::SeqCst) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "orphaned child was never stopped"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let lookup: Result<ActorRef<TimeoutInitChild>, Error> = system
        .get_actor(&ActorPath::from("/user/timeout-parent/child"))
        .await;
    assert!(
        matches!(lookup, Err(Error::NotFound { .. })),
        "orphaned child must be deindexed"
    );

    harness.shutdown().await;
}

#[derive(Clone)]
struct PanicStartChild {
    terminated: Arc<std::sync::atomic::AtomicBool>,
}

impl NotPersistentActor for PanicStartChild {}

#[async_trait]
impl Actor for PanicStartChild {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PanicStartChild", id = %id)
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.terminated.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for PanicStartChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Clone)]
struct PanicStartParent {
    terminated_child: Arc<std::sync::atomic::AtomicBool>,
}

impl NotPersistentActor for PanicStartParent {}

#[async_trait]
impl Actor for PanicStartParent {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PanicStartParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            PanicStartChild {
                terminated: Arc::clone(&self.terminated_child),
            },
        )
        .await?;
        panic!("intentional pre_start panic");
    }
}

#[async_trait]
impl Handler<Self> for PanicStartParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[test(tokio::test)]
async fn test_pre_start_panic_cleans_up_children() {
    let harness = TestSystem::start();
    let system = harness.system();

    let terminated_child = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let result = system
        .create_root_actor(
            "panic-parent",
            PanicStartParent {
                terminated_child: Arc::clone(&terminated_child),
            },
        )
        .await;
    assert!(
        result.is_err(),
        "panicking pre_start must fail creation loudly"
    );

    // The child created before the panic must be stopped, not orphaned.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        if terminated_child.load(Ordering::SeqCst) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "orphaned child was never stopped"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    harness.shutdown().await;
}

#[derive(Clone)]
struct PanicStopActor;

impl NotPersistentActor for PanicStopActor {}

#[async_trait]
impl Actor for PanicStopActor {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PanicStopActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        panic!("intentional pre_stop panic");
    }
}

#[async_trait]
impl Handler<Self> for PanicStopActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[test(tokio::test)]
async fn test_pre_stop_panic_does_not_hang_shutdown() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("panic-stop", PanicStopActor)
        .await
        .unwrap();

    // A panicking pre_stop must not kill the shutdown path: the stop
    // still completes.
    tokio::time::timeout(Duration::from_secs(5), actor_ref.ask_stop())
        .await
        .expect("shutdown must survive a pre_stop panic")
        .expect("ask_stop must succeed");

    harness.shutdown().await;
}

#[derive(Default)]
struct ForcedCleanupHooks {
    restart_calls: AtomicUsize,
    child_stops: AtomicUsize,
    task_drops: AtomicUsize,
    saw_exists: AtomicBool,
    task_started: Notify,
}

struct ForcedTaskGuard(Arc<ForcedCleanupHooks>);

impl Drop for ForcedTaskGuard {
    fn drop(&mut self) {
        self.0.task_drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct ForcedAttemptChild {
    hooks: Arc<ForcedCleanupHooks>,
}

impl NotPersistentActor for ForcedAttemptChild {}

#[async_trait]
impl Actor for ForcedAttemptChild {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedAttemptChild", id = %id)
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hooks.child_stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ForcedAttemptChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        Ok(StartResponse::Pong)
    }
}

#[derive(Clone)]
struct ForcedCleanupParent {
    hooks: Arc<ForcedCleanupHooks>,
}

impl NotPersistentActor for ForcedCleanupParent {}

#[async_trait]
impl Actor for ForcedCleanupParent {
    type Message = RestartMessage;
    type Response = RestartResponse;
    type Event = RestartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedCleanupParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "forced_cleanup_child",
            ForcedCleanupActor {
                hooks: Arc::clone(&self.hooks),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ForcedCleanupParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: RestartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<RestartResponse, Error> {
        Ok(RestartResponse::Pong(0))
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
struct ForcedCleanupActor {
    hooks: Arc<ForcedCleanupHooks>,
}

impl NotPersistentActor for ForcedCleanupActor {}

#[async_trait]
impl Actor for ForcedCleanupActor {
    type Message = RestartMessage;
    type Response = RestartResponse;
    type Event = RestartEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedCleanupActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(2),
        ))
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let attempt =
            self.hooks.restart_calls.fetch_add(1, Ordering::SeqCst) + 1;
        let child = ForcedAttemptChild {
            hooks: Arc::clone(&self.hooks),
        };
        if let Err(error) = ctx.create_child("attempt_child", child).await {
            if matches!(error, Error::Exists { .. }) {
                self.hooks.saw_exists.store(true, Ordering::SeqCst);
            }
            return Err(error);
        }

        let task_hooks = Arc::clone(&self.hooks);
        let _task = ctx.spawn(async move {
            let _guard = ForcedTaskGuard(Arc::clone(&task_hooks));
            task_hooks.task_started.notify_one();
            std::future::pending::<()>().await;
        });
        self.hooks.task_started.notified().await;

        if attempt == 1 {
            Err(Error::FunctionalCritical {
                description: "intentional forced restart failure".to_owned(),
            })
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl Handler<Self> for ForcedCleanupActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RestartMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<RestartResponse, Error> {
        match msg {
            RestartMessage::Ping => Ok(RestartResponse::Pong(0)),
            RestartMessage::Fail => {
                ctx.get_parent::<ForcedCleanupParent>()
                    .await?
                    .emit_fail(Error::FunctionalCritical {
                        description: "request forced cleanup restart"
                            .to_owned(),
                    })
                    .await?;
                Ok(RestartResponse::RestartScheduled)
            }
        }
    }
}

#[test(tokio::test)]
async fn test_forced_restart_failure_cleans_children_and_tasks() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hooks = Arc::new(ForcedCleanupHooks::default());
    let _parent = system
        .create_root_actor(
            "forced-cleanup-parent",
            ForcedCleanupParent {
                hooks: Arc::clone(&hooks),
            },
        )
        .await
        .unwrap();
    let actor: ActorRef<ForcedCleanupActor> = system
        .get_actor(&ActorPath::from(
            "/user/forced-cleanup-parent/forced_cleanup_child",
        ))
        .await
        .unwrap();

    actor.tell(RestartMessage::Fail).await.unwrap();
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        actor.ask(RestartMessage::Ping),
    )
    .await
    .expect("forced restart must finish")
    .expect("actor must answer after the retry");
    assert!(matches!(response, RestartResponse::Pong(_)));
    assert_eq!(hooks.restart_calls.load(Ordering::SeqCst), 2);
    assert!(
        !hooks.saw_exists.load(Ordering::SeqCst),
        "the retry must not inherit the failed attempt's child"
    );
    assert_eq!(
        hooks.child_stops.load(Ordering::SeqCst),
        1,
        "the failed attempt's child must close exactly once"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while hooks.task_drops.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the failed attempt's task must be aborted");
    assert_eq!(hooks.task_drops.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.restart_calls.load(Ordering::SeqCst), 2);

    assert_eq!(harness.shutdown().await, ShutdownReason::Graceful);
}

struct SyncBlockingStartActor {
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
    block: bool,
    tasks: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    pings: Arc<AtomicUsize>,
}

impl NotPersistentActor for SyncBlockingStartActor {}

#[async_trait]
impl Actor for SyncBlockingStartActor {
    type Message = StartMessage;
    type Response = StartResponse;
    type Event = StartEvent;
    type SinkEvent = StartEvent;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SyncBlockingStartActor", id = %id)
    }

    fn startup_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if !self.block {
            return Ok(());
        }
        for _ in 0..2 {
            let handle = ctx.spawn(async move {
                std::future::pending::<()>().await;
            });
            self.tasks.lock().unwrap().push(handle);
        }
        ctx.schedule(Duration::from_millis(5), StartMessage::Ping)?;
        self.entered.wait();
        // Tokio cannot drop this future while the synchronous wait is stuck.
        self.release.wait();
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for SyncBlockingStartActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StartMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StartResponse, Error> {
        self.pings.fetch_add(1, Ordering::SeqCst);
        Ok(StartResponse::Pong)
    }
}

async fn wait_at_sync_barrier(barrier: Arc<Barrier>) {
    tokio::task::spawn_blocking(move || barrier.wait())
        .await
        .expect("barrier task");
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_sync_startup_timeout_reserves_path_until_real_cleanup() {
    let harness = TestSystem::start();
    let system = harness.system().clone();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let tasks = Arc::new(std::sync::Mutex::new(Vec::new()));
    let pings = Arc::new(AtomicUsize::new(0));
    let creating = tokio::spawn({
        let system = system.clone();
        let actor = SyncBlockingStartActor {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            block: true,
            tasks: Arc::clone(&tasks),
            pings: Arc::clone(&pings),
        };
        async move { system.create_root_actor("sync-start", actor).await }
    });
    wait_at_sync_barrier(Arc::clone(&entered)).await;
    let result = creating.await.expect("creation task");
    assert!(matches!(result, Err(Error::Timeout { .. })));

    let path = ActorPath::from("/user/sync-start");
    let old: ActorRef<SyncBlockingStartActor> = system
        .get_actor(&path)
        .await
        .expect("blocked actor stays registered");
    let duplicate = system
        .create_root_actor(
            "sync-start",
            SyncBlockingStartActor {
                entered: Arc::new(Barrier::new(2)),
                release: Arc::new(Barrier::new(2)),
                block: false,
                tasks: Arc::clone(&tasks),
                pings: Arc::clone(&pings),
            },
        )
        .await;
    assert!(matches!(duplicate, Err(Error::Exists { .. })));

    wait_at_sync_barrier(release).await;
    tokio::time::timeout(Duration::from_secs(2), old.closed())
        .await
        .expect("cleanup must finish after releasing synchronous code");
    assert!(tasks.lock().unwrap().iter().all(|task| task.is_finished()));
    assert!(matches!(
        system.get_actor::<SyncBlockingStartActor>(&path).await,
        Err(Error::NotFound { .. })
    ));

    let new = system
        .create_root_actor(
            "sync-start",
            SyncBlockingStartActor {
                entered: Arc::new(Barrier::new(2)),
                release: Arc::new(Barrier::new(2)),
                block: false,
                tasks: Arc::clone(&tasks),
                pings: Arc::clone(&pings),
            },
        )
        .await
        .expect("path is reusable only after cleanup");
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        pings.load(Ordering::SeqCst),
        0,
        "the old periodic timer reached the new incarnation"
    );
    new.ask_stop().await.unwrap();
    harness.shutdown().await;
}

struct SyncBlockingRoot {
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
}

impl NotPersistentActor for SyncBlockingRoot {}

#[async_trait]
impl Actor for SyncBlockingRoot {
    type Message = StopControl;
    type Response = ();
    type Event = StopEvent;
    type SinkEvent = StopEvent;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SyncBlockingRoot", id = %id)
    }

    fn stop_timeout() -> Option<Duration> {
        Some(Duration::from_millis(20))
    }
}

#[async_trait]
impl Handler<Self> for SyncBlockingRoot {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: StopControl,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.wait();
        self.release.wait();
        Ok(())
    }
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_sync_root_shutdown_is_incomplete_until_cleanup_finishes() {
    let mut handle = spawn_system();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let root = handle
        .system
        .create_root_actor(
            "sync-blocked-root",
            SyncBlockingRoot {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    root.tell(StopControl::BlockChild).await.unwrap();
    wait_at_sync_barrier(Arc::clone(&entered)).await;

    handle.system.stop_system();
    let reason =
        tokio::time::timeout(Duration::from_secs(3), &mut handle.runner)
            .await
            .expect("shutdown must report its deadline")
            .expect("system runner");
    assert_eq!(reason, ShutdownReason::Incomplete);
    assert_eq!(reason.exit_code(), 2);
    assert!(!root.is_closed());
    assert!(
        handle
            .system
            .get_actor::<SyncBlockingRoot>(&root.path())
            .await
            .is_ok(),
        "a synchronously blocked runner must retain its registry entry"
    );

    wait_at_sync_barrier(release).await;
    tokio::time::timeout(Duration::from_secs(2), root.closed())
        .await
        .expect("closed must finish after the synchronous block is released");
    assert!(matches!(
        handle
            .system
            .get_actor::<SyncBlockingRoot>(&root.path())
            .await,
        Err(Error::NotFound { .. })
    ));
}

// ---------------------------------------------------------------------------
// Forced restart resets retry state after an interrupted retry cycle
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ForcedRetryMsg {
    Fault,
    Ping,
}

impl Message for ForcedRetryMsg {}

#[derive(Clone)]
struct ForcedRetryChild {
    pre_restart_calls: Arc<AtomicUsize>,
    first_failure: Arc<Notify>,
    trigger_fault: Arc<Notify>,
}

impl NotPersistentActor for ForcedRetryChild {}

#[async_trait]
impl Actor for ForcedRetryChild {
    type Message = ForcedRetryMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedRetryChild", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::Interval(IntervalStrategy::new(
            2,
            Duration::from_millis(20),
        )))
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let call = self.pre_restart_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == 1 {
            let parent = ctx.get_parent::<ForcedRetryParent>().await?;
            let trigger = Arc::clone(&self.trigger_fault);
            tokio::spawn(async move {
                trigger.notified().await;
                let _ = parent
                    .emit_fail(Error::Functional {
                        description: "interrupt retry backoff".to_owned(),
                    })
                    .await;
            });
            self.first_failure.notify_one();
            return Err(Error::Functional {
                description: "first restart attempt fails".to_owned(),
            });
        }
        if call == 2 {
            Ok(())
        } else {
            Err(Error::Functional {
                description: format!("restart attempt {call} fails"),
            })
        }
    }
}

#[async_trait]
impl Handler<Self> for ForcedRetryChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: ForcedRetryMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(message, ForcedRetryMsg::Fault)
            && let Ok(parent) = ctx.get_parent::<ForcedRetryParent>().await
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
struct ForcedRetryParent {
    pre_restart_calls: Arc<AtomicUsize>,
    first_failure: Arc<Notify>,
    trigger_fault: Arc<Notify>,
    fault_decisions: Arc<AtomicUsize>,
}

impl NotPersistentActor for ForcedRetryParent {}

#[async_trait]
impl Actor for ForcedRetryParent {
    type Message = ForcedRetryMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedRetryParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            ForcedRetryChild {
                pre_restart_calls: Arc::clone(&self.pre_restart_calls),
                first_failure: Arc::clone(&self.first_failure),
                trigger_fault: Arc::clone(&self.trigger_fault),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ForcedRetryParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: ForcedRetryMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn on_child_fault(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        let decision = self.fault_decisions.fetch_add(1, Ordering::SeqCst);
        if decision == 1 {
            ChildAction::Restart
        } else {
            ChildAction::Delegate
        }
    }
}

#[test(tokio::test)]
async fn forced_restart_restores_full_retry_budget_and_clears_failure_state() {
    let harness = TestSystem::start();
    let system = harness.system();
    let pre_restart_calls = Arc::new(AtomicUsize::new(0));
    let first_failure = Arc::new(Notify::new());
    let trigger_fault = Arc::new(Notify::new());
    let fault_decisions = Arc::new(AtomicUsize::new(0));
    let _parent = system
        .create_root_actor(
            "forced-retry-parent",
            ForcedRetryParent {
                pre_restart_calls: Arc::clone(&pre_restart_calls),
                first_failure: Arc::clone(&first_failure),
                trigger_fault: Arc::clone(&trigger_fault),
                fault_decisions: Arc::clone(&fault_decisions),
            },
        )
        .await
        .unwrap();
    let child: ActorRef<ForcedRetryChild> = system
        .get_actor(&ActorPath::from("/user/forced-retry-parent/child"))
        .await
        .unwrap();

    child.tell(ForcedRetryMsg::Fault).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), first_failure.notified())
        .await
        .expect("initial retry attempt must fail");
    assert_eq!(pre_restart_calls.load(Ordering::SeqCst), 1);

    // Inject a fault while the retry cycle is waiting in backoff; the parent
    // answers this one with a forced restart.
    trigger_fault.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if child.ask(ForcedRetryMsg::Ping).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("forced restart must bring the child back");
    assert_eq!(pre_restart_calls.load(Ordering::SeqCst), 2);

    // A later delegated fault must observe the full configured budget of two
    // failed restart attempts rather than the pre-forced retry counter.
    child.tell(ForcedRetryMsg::Fault).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !child.is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("exhausted retry budget must stop the child");
    assert_eq!(
        pre_restart_calls.load(Ordering::SeqCst),
        4,
        "forced success must reset the retry counter to zero"
    );
    assert_eq!(
        fault_decisions.load(Ordering::SeqCst),
        3,
        "parent should see two delegated faults and one forced fault"
    );

    harness.shutdown().await;
}
