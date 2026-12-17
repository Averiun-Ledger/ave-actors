//! Deterministic acceptance tests for messaging, routing and retries.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ActorSystem, Error, Event,
    Handler, IntervalStrategy, Message, NoIntervalStrategy, NotPersistentActor,
    OverflowStrategy, Response, RetryActor, RetryMessage, RetryOutcome,
    RetryPolicy, Router, RouterMsg, RouterResponse, RoutingStrategy,
    ShutdownReason, Sink, SinkEntry, Strategy, Subscriber, TestProbe,
};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use test_log::test;
use tokio::sync::{Mutex, Notify, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::info_span;

#[cfg(feature = "prometheus")]
use prometheus_client::registry::Registry;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

struct Harness {
    system: ave_actors_actor::SystemRef,
    runner: Option<JoinHandle<ShutdownReason>>,
    #[cfg(feature = "prometheus")]
    registry: Registry,
}

impl Harness {
    #[cfg(not(feature = "prometheus"))]
    fn new() -> Self {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        let runner = tokio::spawn(async move { runner.run().await });
        Self {
            system,
            runner: Some(runner),
        }
    }

    #[cfg(feature = "prometheus")]
    fn new() -> Self {
        let mut registry = Registry::default();
        let (system, mut runner) = ActorSystem::create_with_registry(
            CancellationToken::new(),
            CancellationToken::new(),
            &mut registry,
        );
        let runner = tokio::spawn(async move { runner.run().await });
        Self {
            system,
            runner: Some(runner),
            registry,
        }
    }

    fn system(&self) -> &ave_actors_actor::SystemRef {
        &self.system
    }

    #[cfg(feature = "prometheus")]
    fn metrics_text(&self) -> String {
        let mut body = String::new();
        prometheus_client::encoding::text::encode(&mut body, &self.registry)
            .expect("metrics must encode");
        body
    }

    async fn shutdown(mut self) {
        self.system.stop_system();
        let runner = self.runner.take().expect("runner is present");
        let reason = tokio::time::timeout(TEST_TIMEOUT, runner)
            .await
            .expect("system shutdown must finish")
            .expect("system runner must not panic");
        assert_eq!(reason, ShutdownReason::Graceful);
    }
}

async fn notified(notify: &Notify, what: &str) {
    tokio::time::timeout(TEST_TIMEOUT, notify.notified())
        .await
        .expect(what);
}

async fn wait_for_atomic(counter: &AtomicUsize, expected: usize, what: &str) {
    tokio::time::timeout(TEST_TIMEOUT, async {
        while counter.load(Ordering::SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(what);
}

async fn yield_until_atomic(counter: &AtomicUsize, expected: usize) {
    for _ in 0..100 {
        if counter.load(Ordering::SeqCst) >= expected {
            return;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(counter.load(Ordering::SeqCst), expected);
}

#[cfg(feature = "prometheus")]
fn metric_sample(
    body: &str,
    metric: &str,
    labels: &[(&str, &str)],
) -> Option<f64> {
    body.lines().find_map(|line| {
        if !line.starts_with(metric) {
            return None;
        }
        if !labels
            .iter()
            .all(|(name, value)| line.contains(&format!("{name}=\"{value}\"")))
        {
            return None;
        }
        line.split_whitespace().next_back()?.parse::<f64>().ok()
    })
}

#[cfg(feature = "prometheus")]
fn sink_failure_count(harness: &Harness, sink_name: &str) -> f64 {
    metric_sample(
        &harness.metrics_text(),
        "ave_actors_sink_delivery_failures_total_total{",
        &[
            ("actor_type", std::any::type_name::<SinkOwner>()),
            ("sink_name", sink_name),
        ],
    )
    .unwrap_or(0.0)
}

// ---------------------------------------------------------------------------
// Sink snapshots, retry permits, shutdown and delivery outcomes
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct SinkEvent(u32);

impl Event for SinkEvent {}

#[derive(Clone, Debug)]
struct OwnerMessage;

impl Message for OwnerMessage {}

#[derive(Clone)]
struct SinkOwner;

impl NotPersistentActor for SinkOwner {}

#[async_trait]
impl Actor for SinkOwner {
    type Message = OwnerMessage;
    type Response = ();
    type Event = SinkEvent;
    type SinkEvent = SinkEvent;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SinkOwner", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for SinkOwner {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: OwnerMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Clone)]
struct RecordingSubscriber {
    events: Arc<Mutex<Vec<u32>>>,
    changed: Arc<Notify>,
    observed_attempts: Option<(Arc<AtomicUsize>, Arc<AtomicUsize>)>,
}

impl RecordingSubscriber {
    fn new() -> Self {
        Self {
            events: Arc::new(Mutex::new(Vec::new())),
            changed: Arc::new(Notify::new()),
            observed_attempts: None,
        }
    }

    fn observing(attempts: &Arc<AtomicUsize>) -> Self {
        Self {
            observed_attempts: Some((
                Arc::clone(attempts),
                Arc::new(AtomicUsize::new(0)),
            )),
            ..Self::new()
        }
    }
}

#[async_trait]
impl Subscriber<SinkEvent> for RecordingSubscriber {
    async fn notify(&self, event: Arc<SinkEvent>) -> Result<(), Error> {
        if let Some((attempts, observed)) = &self.observed_attempts {
            observed.store(attempts.load(Ordering::SeqCst), Ordering::SeqCst);
        }
        self.events.lock().await.push(event.0);
        self.changed.notify_waiters();
        Ok(())
    }
}

#[test(tokio::test)]
async fn sink_reentrant_filter_uses_event_snapshot() {
    let harness = Harness::new();
    let owner = harness
        .system()
        .create_root_actor("snapshot-owner", SinkOwner)
        .await
        .unwrap();
    let sink = owner.register_sink("snapshot", None).unwrap();
    let shared = Arc::new(StdMutex::new(sink.clone()));
    let stable = RecordingSubscriber::new();
    let replacement = RecordingSubscriber::new();
    let mutated = Arc::new(Notify::new());

    let filter_sink = Arc::clone(&shared);
    let filter_replacement = replacement.clone();
    let filter_mutated = Arc::clone(&mutated);
    sink.add_entry(
        SinkEntry::new("reentrant", RecordingSubscriber::new()).filter(
            move |event: &SinkEvent| {
                if event.0 == 1 {
                    let mut sink =
                        filter_sink.lock().unwrap_or_else(|e| e.into_inner());
                    assert!(sink.remove_entry("reentrant").is_some());
                    sink.add("replacement", filter_replacement.clone())
                        .expect("replacement registration must succeed");
                    filter_mutated.notify_one();
                }
                true
            },
        ),
    )
    .unwrap();
    sink.add("stable", stable.clone()).unwrap();

    tokio::time::timeout(TEST_TIMEOUT, async {
        sink.send(Arc::new(SinkEvent(1)));
        mutated.notified().await;
        sink.send(Arc::new(SinkEvent(2)));

        while stable.events.lock().await.len() < 2
            || replacement.events.lock().await.is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("reentrant filter operations must not deadlock");

    assert_eq!(*stable.events.lock().await, vec![1, 2]);
    assert_eq!(
        *replacement.events.lock().await,
        vec![2],
        "an entry added by a filter belongs to the next snapshot"
    );
    assert_eq!(sink.len(), 2);
    assert!(sink.clone().remove_entry("reentrant").is_none());

    harness.shutdown().await;
}

#[derive(Clone)]
struct FailThenSucceed {
    attempts: Arc<AtomicUsize>,
    failures: usize,
    succeeded: Arc<Notify>,
}

#[async_trait]
impl Subscriber<SinkEvent> for FailThenSucceed {
    async fn notify(&self, _event: Arc<SinkEvent>) -> Result<(), Error> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if attempt <= self.failures {
            return Err(Error::Functional {
                description: "transient subscriber failure".to_owned(),
            });
        }
        self.succeeded.notify_waiters();
        Ok(())
    }
}

#[test(tokio::test)]
async fn sink_backoff_releases_global_permit() {
    let harness = Harness::new();
    let owner = harness
        .system()
        .create_root_actor("backoff-owner", SinkOwner)
        .await
        .unwrap();
    let sink = owner
        .register_sink("backoff", Some(1))
        .expect("one delivery permit");
    let attempts = Arc::new(AtomicUsize::new(0));
    let succeeded = Arc::new(Notify::new());
    sink.add_entry(
        SinkEntry::new(
            "retrying",
            FailThenSucceed {
                attempts: Arc::clone(&attempts),
                failures: 1,
                succeeded,
            },
        )
        .retry(RetryPolicy::AtMost {
            max: 1,
            backoff: Duration::from_secs(3600),
        })
        .unwrap(),
    )
    .unwrap();
    let witness = RecordingSubscriber::observing(&attempts);
    let observed = Arc::clone(&witness.observed_attempts.as_ref().unwrap().1);
    sink.add("healthy", witness.clone()).unwrap();

    sink.send(Arc::new(SinkEvent(7)));
    notified(&witness.changed, "healthy subscriber must run").await;

    assert_eq!(observed.load(Ordering::SeqCst), 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(
        !sink.shutdown(tokio::time::Instant::now()).await,
        "the pending retry is aborted by the immediate shutdown"
    );

    harness.shutdown().await;
}

#[derive(Clone)]
struct GateSubscriber {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Subscriber<SinkEvent> for GateSubscriber {
    async fn notify(&self, _event: Arc<SinkEvent>) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn sink_rejects_both_add_forms_while_closing() {
    let harness = Harness::new();
    let owner = harness
        .system()
        .create_root_actor("closing-owner", SinkOwner)
        .await
        .unwrap();
    let sink = owner.register_sink("closing", None).unwrap();
    let gate = GateSubscriber {
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    };
    sink.add("gate", gate.clone()).unwrap();
    sink.send(Arc::new(SinkEvent(1)));
    notified(&gate.entered, "gate subscriber must start").await;

    let shutdown = {
        let sink = sink.clone();
        tokio::spawn(async move {
            sink.shutdown(tokio::time::Instant::now() + TEST_TIMEOUT)
                .await
        })
    };
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            match sink.add("late-add", RecordingSubscriber::new()) {
                Err(Error::ActorStopped) => break,
                Err(other) => panic!("unexpected add error: {other}"),
                Ok(()) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .expect("shutdown must enter Closing");
    assert!(!shutdown.is_finished());
    assert!(matches!(
        sink.add_entry(SinkEntry::new(
            "late-entry",
            RecordingSubscriber::new()
        )),
        Err(Error::ActorStopped)
    ));
    assert!(!shutdown.is_finished());

    gate.release.notify_one();
    assert!(
        tokio::time::timeout(TEST_TIMEOUT, shutdown)
            .await
            .expect("shutdown must drain after release")
            .expect("shutdown task must not panic")
    );
    harness.shutdown().await;
}

#[derive(Clone)]
struct PermanentError {
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl Subscriber<SinkEvent> for PermanentError {
    async fn notify(&self, _event: Arc<SinkEvent>) -> Result<(), Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(Error::Functional {
            description: "permanent subscriber error".to_owned(),
        })
    }
}

#[derive(Clone)]
struct PermanentPanic {
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl Subscriber<SinkEvent> for PermanentPanic {
    async fn notify(&self, _event: Arc<SinkEvent>) -> Result<(), Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        panic!("permanent subscriber panic");
    }
}

async fn sink_with_retries(
    harness: &Harness,
    actor_name: &str,
    sink_name: &str,
) -> Sink<SinkEvent> {
    let owner = harness
        .system()
        .create_root_actor(actor_name, SinkOwner)
        .await
        .unwrap();
    owner.register_sink(sink_name, None).unwrap()
}

fn retry_entry(
    id: &str,
    subscriber: impl Subscriber<SinkEvent>,
) -> SinkEntry<SinkEvent> {
    SinkEntry::new(id, subscriber)
        .retry(RetryPolicy::AtMost {
            max: 2,
            backoff: Duration::from_millis(1),
        })
        .unwrap()
}

#[test(tokio::test)]
async fn permanent_subscriber_error_is_unclean_and_counted() {
    let harness = Harness::new();
    let sink = sink_with_retries(&harness, "error-owner", "error").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    sink.add_entry(retry_entry(
        "permanent-error",
        PermanentError {
            attempts: Arc::clone(&attempts),
        },
    ))
    .unwrap();
    sink.send(Arc::new(SinkEvent(1)));
    wait_for_atomic(&attempts, 3, "all retries must run").await;

    assert!(
        !sink
            .shutdown(tokio::time::Instant::now() + TEST_TIMEOUT)
            .await
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    #[cfg(feature = "prometheus")]
    assert_eq!(
        sink_failure_count(&harness, "error"),
        1.0,
        "{}",
        harness.metrics_text()
    );
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn permanent_subscriber_panic_is_unclean_and_counted() {
    let harness = Harness::new();
    let sink = sink_with_retries(&harness, "panic-owner", "panic").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    sink.add_entry(retry_entry(
        "permanent-panic",
        PermanentPanic {
            attempts: Arc::clone(&attempts),
        },
    ))
    .unwrap();
    sink.send(Arc::new(SinkEvent(1)));
    wait_for_atomic(&attempts, 3, "all panic retries must run").await;

    assert!(
        !sink
            .shutdown(tokio::time::Instant::now() + TEST_TIMEOUT)
            .await
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    #[cfg(feature = "prometheus")]
    assert_eq!(sink_failure_count(&harness, "panic"), 1.0);
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn transient_subscriber_failures_can_finish_cleanly() {
    let harness = Harness::new();
    let sink =
        sink_with_retries(&harness, "transient-owner", "transient").await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let succeeded = Arc::new(Notify::new());
    sink.add_entry(retry_entry(
        "transient",
        FailThenSucceed {
            attempts: Arc::clone(&attempts),
            failures: 2,
            succeeded: Arc::clone(&succeeded),
        },
    ))
    .unwrap();
    sink.send(Arc::new(SinkEvent(1)));
    notified(&succeeded, "transient subscriber must recover").await;

    assert!(
        sink.shutdown(tokio::time::Instant::now() + TEST_TIMEOUT)
            .await
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    #[cfg(feature = "prometheus")]
    assert_eq!(sink_failure_count(&harness, "transient"), 0.0);
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Router progress, replacement and initial duplicate identity
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct RouteWork(u64);

impl Message for RouteWork {}

#[derive(Clone, Debug, PartialEq)]
struct RouteReply(u64);

impl Response for RouteReply {}

#[derive(Clone, Debug)]
struct RouteWorker {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for RouteWorker {}

#[async_trait]
impl Actor for RouteWorker {
    type Message = RouteWork;
    type Response = RouteReply;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RouteWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for RouteWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: RouteWork,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<RouteReply, Error> {
        if message.0 == 1 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(RouteReply(message.0))
    }
}

async fn async_route(
    router: &ActorRef<Router<RouteWorker>>,
    value: u64,
) -> oneshot::Receiver<Result<RouteReply, Error>> {
    match router
        .ask(RouterMsg::RouteAsync(RouteWork(value)))
        .await
        .unwrap()
    {
        RouterResponse::RoutedAsync(receiver) => receiver,
        other => panic!("expected RoutedAsync, got {other:?}"),
    }
}

#[test(tokio::test)]
async fn route_async_and_control_messages_progress_behind_blocked_worker() {
    let harness = Harness::new();
    let first_entered = Arc::new(Notify::new());
    let first_release = Arc::new(Notify::new());
    let never = Arc::new(Notify::new());
    let first = harness
        .system()
        .create_root_actor(
            "async-worker-0",
            RouteWorker {
                entered: Arc::clone(&first_entered),
                release: Arc::clone(&first_release),
            },
        )
        .await
        .unwrap();
    let second = harness
        .system()
        .create_root_actor(
            "async-worker-1",
            RouteWorker {
                entered: Arc::new(Notify::new()),
                release: never,
            },
        )
        .await
        .unwrap();
    let router = harness
        .system()
        .create_root_actor(
            "async-router",
            Router::new(vec![first, second], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();

    let mut first_response = async_route(&router, 1).await;
    notified(&first_entered, "first worker must block").await;
    let second_response = async_route(&router, 2).await;
    let second = tokio::time::timeout(TEST_TIMEOUT, second_response)
        .await
        .expect("second route must progress")
        .expect("second response channel")
        .unwrap();
    assert_eq!(second, RouteReply(2));

    let count =
        tokio::time::timeout(TEST_TIMEOUT, router.ask(RouterMsg::WorkerCount))
            .await
            .expect("WorkerCount must progress")
            .unwrap();
    assert!(matches!(count, RouterResponse::Count(2)));
    let updated = tokio::time::timeout(
        TEST_TIMEOUT,
        router.ask(RouterMsg::SetStrategy(RoutingStrategy::RoundRobin)),
    )
    .await
    .expect("SetStrategy must progress")
    .unwrap();
    assert!(matches!(updated, RouterResponse::Updated));

    first_release.notify_one();
    let first = tokio::time::timeout(TEST_TIMEOUT, &mut first_response)
        .await
        .expect("first route must finish after release")
        .expect("first response channel")
        .unwrap();
    assert_eq!(first, RouteReply(1));
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn unicast_prunes_stopped_workers_before_selection() {
    let harness = Harness::new();
    let stopped = harness
        .system()
        .create_root_actor(
            "unicast-stopped-worker",
            RouteWorker {
                entered: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
            },
        )
        .await
        .unwrap();
    let healthy = harness
        .system()
        .create_root_actor(
            "unicast-healthy-worker",
            RouteWorker {
                entered: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
            },
        )
        .await
        .unwrap();
    stopped.ask_stop().await.unwrap();
    let router = harness
        .system()
        .create_root_actor(
            "unicast-pruning-router",
            Router::new(vec![stopped, healthy], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();

    let response = router.ask(RouterMsg::Route(RouteWork(2))).await.unwrap();
    assert!(matches!(response, RouterResponse::Routed(RouteReply(2))));
    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(1)
    ));
    harness.shutdown().await;
}

#[derive(Clone, Debug)]
enum PoolMessage {
    Stop,
    Ping,
}

impl Message for PoolMessage {}

#[derive(Clone)]
struct PoolWorker {
    deliveries: Arc<AtomicUsize>,
}

impl NotPersistentActor for PoolWorker {}

#[async_trait]
impl Actor for PoolWorker {
    type Message = PoolMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PoolWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for PoolWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: PoolMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match message {
            PoolMessage::Stop => ctx.stop(None).await,
            PoolMessage::Ping => {
                self.deliveries.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn pooled_worker_replacement_ignores_stale_stop_notification() {
    let harness = Harness::new();
    let factories = Arc::new(AtomicUsize::new(0));
    let deliveries = Arc::new(AtomicUsize::new(0));
    let factory = {
        let factories = Arc::clone(&factories);
        let deliveries = Arc::clone(&deliveries);
        Arc::new(move || {
            factories.fetch_add(1, Ordering::SeqCst);
            PoolWorker {
                deliveries: Arc::clone(&deliveries),
            }
        }) as Arc<dyn Fn() -> PoolWorker + Send + Sync>
    };
    let router = harness
        .system()
        .create_root_actor(
            "replacement-router",
            Router::pooled_with(vec![factory], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();
    let path = ActorPath::from("/user/replacement-router/pool-0");
    let initial: ActorRef<PoolWorker> =
        harness.system().get_actor(&path).await.unwrap();
    let initial_instance = initial.instance_id();
    initial.tell(PoolMessage::Stop).await.unwrap();
    tokio::time::timeout(TEST_TIMEOUT, initial.closed())
        .await
        .expect("initial worker must stop");

    let replacement = tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if factories.load(Ordering::SeqCst) >= 2
                && let Ok(candidate) =
                    harness.system().get_actor::<PoolWorker>(&path).await
                && candidate.instance_id() != initial_instance
                && !candidate.is_closed()
                && matches!(
                    router.ask(RouterMsg::WorkerCount).await,
                    Ok(RouterResponse::Count(1))
                )
            {
                break candidate;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pooled worker must be replaced at the same path");
    assert_eq!(replacement.path(), path);

    router
        .ask(RouterMsg::Route(PoolMessage::Ping))
        .await
        .unwrap();
    assert_eq!(deliveries.load(Ordering::SeqCst), 1);
    router
        .ask(RouterMsg::WorkerStopped(path.clone()))
        .await
        .unwrap();
    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(1)
    ));
    router
        .ask(RouterMsg::Route(PoolMessage::Ping))
        .await
        .unwrap();
    assert_eq!(deliveries.load(Ordering::SeqCst), 2);
    assert_eq!(factories.load(Ordering::SeqCst), 2);
    assert!(!replacement.is_closed());

    harness.shutdown().await;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct RouterPing(u32);

impl Message for RouterPing {}

#[test(tokio::test)]
async fn router_remove_after_initial_dedup_allows_single_readd() {
    let harness = Harness::new();
    let probe = TestProbe::<RouterPing>::new();
    let worker = probe.spawn(harness.system(), "dedup-worker").await.unwrap();
    let router = harness
        .system()
        .create_root_actor(
            "dedup-router",
            Router::new(
                vec![worker.clone(), worker.clone()],
                RoutingStrategy::Broadcast,
            ),
        )
        .await
        .unwrap();

    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(1)
    ));
    router.ask(RouterMsg::Route(RouterPing(1))).await.unwrap();
    assert_eq!(probe.expect_msg(TEST_TIMEOUT).await.unwrap(), RouterPing(1));

    router
        .ask(RouterMsg::RemoveWorker(worker.path()))
        .await
        .unwrap();
    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(0)
    ));
    assert!(router.ask(RouterMsg::Route(RouterPing(2))).await.is_err());
    assert!(probe.try_msg().is_none());

    router
        .ask(RouterMsg::AddWorker(worker.clone()))
        .await
        .unwrap();
    router.ask(RouterMsg::AddWorker(worker)).await.unwrap();
    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(1)
    ));
    router.ask(RouterMsg::Route(RouterPing(3))).await.unwrap();
    assert_eq!(probe.expect_msg(TEST_TIMEOUT).await.unwrap(), RouterPing(3));
    assert!(probe.try_msg().is_none());

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Selection failures are classified after resolution, not silently dropped
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum SelectionMessage {
    Block,
    Ping,
}

impl Message for SelectionMessage {}

#[derive(Clone)]
enum SelectionBehavior {
    Healthy(Arc<Notify>),
    Blocked {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
}

#[derive(Clone)]
struct SelectionActor {
    behavior: SelectionBehavior,
}

impl NotPersistentActor for SelectionActor {}

#[async_trait]
impl Actor for SelectionActor {
    type Message = SelectionMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SelectionActor", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::Backpressure
    }
}

#[async_trait]
impl Handler<Self> for SelectionActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: SelectionMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match message {
            SelectionMessage::Block => {
                if let SelectionBehavior::Blocked { entered, release } =
                    &self.behavior
                {
                    entered.notify_one();
                    release.notified().await;
                }
            }
            SelectionMessage::Ping => {
                if let SelectionBehavior::Healthy(received) = &self.behavior {
                    received.notify_one();
                }
            }
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn selection_reports_actor_stopped_during_fanout_and_empty_not_found() {
    let harness = Harness::new();
    let target_entered = Arc::new(Notify::new());
    let target = harness
        .system()
        .create_root_actor(
            "selection-target",
            SelectionActor {
                behavior: SelectionBehavior::Blocked {
                    entered: Arc::clone(&target_entered),
                    release: Arc::new(Notify::new()),
                },
            },
        )
        .await
        .unwrap();
    target.tell(SelectionMessage::Block).await.unwrap();
    notified(&target_entered, "target handler must start").await;
    target.tell(SelectionMessage::Ping).await.unwrap();

    let healthy_received = Arc::new(Notify::new());
    let healthy = harness
        .system()
        .create_root_actor(
            "selection-healthy",
            SelectionActor {
                behavior: SelectionBehavior::Healthy(Arc::clone(
                    &healthy_received,
                )),
            },
        )
        .await
        .unwrap();
    let selection = harness.system().select_pattern("/user/selection-*");
    let fanout = tokio::spawn(async move {
        selection
            .tell_timeout::<SelectionActor>(
                SelectionMessage::Ping,
                TEST_TIMEOUT,
            )
            .await
    });
    notified(&healthy_received, "healthy destination must accept").await;

    target.abort().await;
    let result = tokio::time::timeout(TEST_TIMEOUT, fanout)
        .await
        .expect("fanout must finish")
        .expect("fanout task must not panic");
    match result {
        Err(Error::PartialDelivery { delivered, failed }) => {
            assert_eq!(delivered, vec![healthy.path()]);
            assert_eq!(failed.len(), 1);
            assert_eq!(failed[0].0, target.path());
            assert_eq!(failed[0].1, Error::ActorStopped.to_string());
        }
        other => panic!("expected PartialDelivery, got {other:?}"),
    }

    healthy.ask_stop().await.unwrap();
    let selection = harness.system().select_pattern("/user/selection-*");
    assert!(matches!(
        selection.tell::<SelectionActor>(SelectionMessage::Ping).await,
        Err(Error::NotFound { path }) if path == ActorPath::from("/")
    ));
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Actor-owned pipes are cancelled on stop, restart and target backpressure
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum PipeMessage {
    Block,
    Occupant,
    Piped,
    Flush,
}

impl Message for PipeMessage {}

#[derive(Clone)]
struct PipeDestination {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    messages: Arc<Mutex<Vec<PipeMessage>>>,
}

impl NotPersistentActor for PipeDestination {}

#[async_trait]
impl Actor for PipeDestination {
    type Message = PipeMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PipeDestination", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::Backpressure
    }
}

#[async_trait]
impl Handler<Self> for PipeDestination {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: PipeMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.messages.lock().await.push(message.clone());
        if message == PipeMessage::Block {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
enum PipeOriginMessage {
    BeginDelayed,
    BeginReady,
    Crash,
    Ping,
}

impl Message for PipeOriginMessage {}

struct PipeOrigin {
    target: ActorRef<PipeDestination>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
    restarted: Arc<AtomicUsize>,
}

impl NotPersistentActor for PipeOrigin {}

#[async_trait]
impl Actor for PipeOrigin {
    type Message = PipeOriginMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PipeOrigin", id = %id)
    }

    fn supervision_strategy() -> ave_actors_actor::SupervisionStrategy {
        ave_actors_actor::SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(1),
        ))
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.restarted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for PipeOrigin {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: PipeOriginMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match message {
            PipeOriginMessage::BeginDelayed => {
                let started = Arc::clone(&self.started);
                let release = Arc::clone(&self.release);
                let handle = ctx.pipe_to(
                    async move {
                        started.notify_one();
                        release.notified().await;
                        PipeMessage::Piped
                    },
                    self.target.clone(),
                );
                self.handles.lock().await.push(handle);
                Ok(())
            }
            PipeOriginMessage::BeginReady => {
                let started = Arc::clone(&self.started);
                let handle = ctx.pipe_to(
                    async move {
                        started.notify_one();
                        PipeMessage::Piped
                    },
                    self.target.clone(),
                );
                self.handles.lock().await.push(handle);
                Ok(())
            }
            PipeOriginMessage::Crash => {
                let parent = ctx.get_parent::<Router<Self>>().await?;
                parent
                    .emit_fail(Error::Functional {
                        description: "restart pipe origin".to_owned(),
                    })
                    .await?;
                Err(Error::Functional {
                    description: "restart pipe origin".to_owned(),
                })
            }
            PipeOriginMessage::Ping => Ok(()),
        }
    }
}

type PipeOriginFixture = (
    PipeOrigin,
    Arc<Notify>,
    Arc<Notify>,
    Arc<Mutex<Vec<JoinHandle<()>>>>,
    Arc<AtomicUsize>,
);

fn pipe_origin(target: ActorRef<PipeDestination>) -> PipeOriginFixture {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let handles = Arc::new(Mutex::new(Vec::new()));
    let restarted = Arc::new(AtomicUsize::new(0));
    (
        PipeOrigin {
            target,
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            handles: Arc::clone(&handles),
            restarted: Arc::clone(&restarted),
        },
        started,
        release,
        handles,
        restarted,
    )
}

async fn take_pipe_handle(
    handles: &Mutex<Vec<JoinHandle<()>>>,
) -> JoinHandle<()> {
    handles
        .lock()
        .await
        .pop()
        .expect("origin must expose its pipe handle")
}

#[test(tokio::test)]
async fn context_pipe_is_cancelled_when_origin_stops() {
    let harness = Harness::new();
    let messages = Arc::new(Mutex::new(Vec::new()));
    let destination = harness
        .system()
        .create_root_actor(
            "pipe-stop-destination",
            PipeDestination {
                entered: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
                messages: Arc::clone(&messages),
            },
        )
        .await
        .unwrap();
    let (origin, started, release, handles, _) =
        pipe_origin(destination.clone());
    let origin = harness
        .system()
        .create_root_actor("pipe-stop-origin", origin)
        .await
        .unwrap();
    origin.ask(PipeOriginMessage::BeginDelayed).await.unwrap();
    notified(&started, "pipe future must start").await;

    origin.ask_stop().await.unwrap();
    release.notify_one();
    let join = take_pipe_handle(&handles).await.await;
    assert!(join.is_err(), "origin stop must cancel the pipe task");
    destination.ask(PipeMessage::Flush).await.unwrap();
    assert_eq!(*messages.lock().await, vec![PipeMessage::Flush]);
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn context_pipe_is_cancelled_when_origin_restarts() {
    let harness = Harness::new();
    let messages = Arc::new(Mutex::new(Vec::new()));
    let destination = harness
        .system()
        .create_root_actor(
            "pipe-restart-destination",
            PipeDestination {
                entered: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
                messages: Arc::clone(&messages),
            },
        )
        .await
        .unwrap();
    let (origin, started, release, handles, restarted) =
        pipe_origin(destination.clone());
    let router = harness
        .system()
        .create_root_actor(
            "pipe-restart-router",
            Router::pooled(vec![origin], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();
    let path = ActorPath::from("/user/pipe-restart-router/pool-0");
    let origin: ActorRef<PipeOrigin> =
        harness.system().get_actor(&path).await.unwrap();
    origin.ask(PipeOriginMessage::BeginDelayed).await.unwrap();
    notified(&started, "pipe future must start").await;
    origin.tell(PipeOriginMessage::Crash).await.unwrap();
    wait_for_atomic(&restarted, 1, "origin must restart").await;
    origin.ask(PipeOriginMessage::Ping).await.unwrap();

    release.notify_one();
    let join = take_pipe_handle(&handles).await.await;
    assert!(join.is_err(), "origin restart must cancel the old pipe");
    destination.ask(PipeMessage::Flush).await.unwrap();
    assert_eq!(*messages.lock().await, vec![PipeMessage::Flush]);
    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(1)
    ));
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn context_pipe_waiting_on_full_target_is_cancelled() {
    let harness = Harness::new();
    let entered = Arc::new(Notify::new());
    let release_destination = Arc::new(Notify::new());
    let messages = Arc::new(Mutex::new(Vec::new()));
    let destination = harness
        .system()
        .create_root_actor(
            "pipe-full-destination",
            PipeDestination {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release_destination),
                messages: Arc::clone(&messages),
            },
        )
        .await
        .unwrap();
    destination.tell(PipeMessage::Block).await.unwrap();
    notified(&entered, "destination must block").await;
    destination.tell(PipeMessage::Occupant).await.unwrap();

    let (origin, started, _, handles, _) = pipe_origin(destination.clone());
    let origin = harness
        .system()
        .create_root_actor("pipe-full-origin", origin)
        .await
        .unwrap();
    origin.ask(PipeOriginMessage::BeginReady).await.unwrap();
    notified(&started, "pipe must start its target send").await;
    origin.ask_stop().await.unwrap();
    let join = take_pipe_handle(&handles).await.await;
    assert!(
        join.is_err(),
        "a pipe blocked by target backpressure must be cancelled"
    );

    release_destination.notify_one();
    destination.ask(PipeMessage::Flush).await.unwrap();
    assert_eq!(
        *messages.lock().await,
        vec![
            PipeMessage::Block,
            PipeMessage::Occupant,
            PipeMessage::Flush
        ]
    );
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Retry controls, observable completion and acknowledgement timeouts
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct RetryTargetMessage;

impl Message for RetryTargetMessage {}

#[derive(Clone)]
struct CountingRetryTarget {
    attempts: Arc<AtomicUsize>,
}

impl NotPersistentActor for CountingRetryTarget {}

#[async_trait]
impl Actor for CountingRetryTarget {
    type Message = RetryTargetMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CountingRetryTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CountingRetryTarget {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: RetryTargetMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test(tokio::test(start_paused = true))]
async fn retry_external_current_cycle_and_stale_controls_do_not_spend_budget() {
    let harness = Harness::new();
    let attempts = Arc::new(AtomicUsize::new(0));
    let retry = RetryActor::new(
        CountingRetryTarget {
            attempts: Arc::clone(&attempts),
        },
        RetryTargetMessage,
        Strategy::Interval(IntervalStrategy::new(3, Duration::from_secs(10))),
    );
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-injection", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    yield_until_atomic(&attempts, 1).await;

    retry.ask(RetryMessage::ContinueCycle(0)).await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(10)).await;
    yield_until_atomic(&attempts, 2).await;

    retry.ask(RetryMessage::ContinueCycle(0)).await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    tokio::time::advance(Duration::from_secs(10)).await;
    yield_until_atomic(&attempts, 3).await;
    assert!(matches!(completion.wait().await, RetryOutcome::Completed));

    tokio::time::advance(Duration::from_secs(100)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    harness.shutdown().await;
}

#[test(tokio::test(start_paused = true))]
async fn retry_completion_waits_for_final_response_window() {
    let harness = Harness::new();
    let attempts = Arc::new(AtomicUsize::new(0));
    let retry = RetryActor::new(
        CountingRetryTarget {
            attempts: Arc::clone(&attempts),
        },
        RetryTargetMessage,
        Strategy::Interval(IntervalStrategy::new(1, Duration::from_millis(20))),
    );
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-final-window", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    wait_for_atomic(&attempts, 1, "target must receive the attempt").await;

    let waiter = tokio::spawn(completion.wait());
    tokio::time::sleep(Duration::from_millis(19)).await;
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "completion must wait for the final response window"
    );
    tokio::time::sleep(Duration::from_millis(1)).await;
    let outcome = tokio::time::timeout(TEST_TIMEOUT, waiter)
        .await
        .expect("completion must resolve")
        .expect("completion waiter must not panic");
    assert!(matches!(outcome, RetryOutcome::Completed));
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "the final response window must not send another attempt"
    );
    harness.shutdown().await;
}

#[derive(Clone, Debug)]
enum RetryParentMessage {
    Gate,
    Filler,
    Completed,
}

impl Message for RetryParentMessage {}

#[derive(Clone, Copy)]
enum RetryParentMode {
    Stopping,
    Full,
}

struct RetryParent {
    retry: Option<RetryActor<CountingRetryTarget>>,
    mode: RetryParentMode,
    gate_entered: Arc<Notify>,
    gate_release: Arc<Notify>,
    pre_stop_entered: Arc<Notify>,
    pre_stop_release: Arc<Notify>,
}

impl NotPersistentActor for RetryParent {}

#[async_trait]
impl Actor for RetryParent {
    type Message = RetryParentMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RetryParent", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::Fail
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let retry = self.retry.take().expect("retry actor is present");
        ctx.create_child("retry", retry).await?;
        Ok(())
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(self.mode, RetryParentMode::Stopping) {
            self.pre_stop_entered.notify_one();
            self.pre_stop_release.notified().await;
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for RetryParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: RetryParentMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(message, RetryParentMessage::Gate) {
            self.gate_entered.notify_one();
            self.gate_release.notified().await;
        }
        Ok(())
    }
}

// Builds a parent while retaining each gate in one place. Keeping construction
// explicit avoids accidentally waiting on a different Notify instance.
fn configured_retry_parent(
    mode: RetryParentMode,
) -> (
    RetryParent,
    ave_actors_actor::RetryCompletion,
    Arc<AtomicUsize>,
) {
    let attempts = Arc::new(AtomicUsize::new(0));
    let retry = RetryActor::new_with_parent_message::<RetryParent>(
        CountingRetryTarget {
            attempts: Arc::clone(&attempts),
        },
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(1)),
        RetryParentMessage::Completed,
    );
    let completion = retry.completion();
    (
        RetryParent {
            retry: Some(retry),
            mode,
            gate_entered: Arc::new(Notify::new()),
            gate_release: Arc::new(Notify::new()),
            pre_stop_entered: Arc::new(Notify::new()),
            pre_stop_release: Arc::new(Notify::new()),
        },
        completion,
        attempts,
    )
}

#[test(tokio::test)]
async fn retry_full_parent_produces_notification_failed() {
    let harness = Harness::new();
    let (parent, completion, attempts) =
        configured_retry_parent(RetryParentMode::Full);
    let gate_entered = Arc::clone(&parent.gate_entered);
    let gate_release = Arc::clone(&parent.gate_release);
    let parent = harness
        .system()
        .create_root_actor("retry-full-parent", parent)
        .await
        .unwrap();
    parent.tell(RetryParentMessage::Gate).await.unwrap();
    notified(&gate_entered, "parent gate must start").await;
    parent.tell(RetryParentMessage::Filler).await.unwrap();

    let retry: ActorRef<RetryActor<CountingRetryTarget>> = harness
        .system()
        .get_actor(&ActorPath::from("/user/retry-full-parent/retry"))
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    let outcome = tokio::time::timeout(TEST_TIMEOUT, completion.wait())
        .await
        .expect("notification failure must be observable");
    assert!(matches!(
        outcome,
        RetryOutcome::NotificationFailed(Error::MailboxFull)
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    gate_release.notify_one();
    parent.ask_stop().await.unwrap();
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn retry_stopped_parent_produces_notification_failed() {
    let harness = Harness::new();
    let (parent, completion, attempts) =
        configured_retry_parent(RetryParentMode::Stopping);
    let gate_entered = Arc::clone(&parent.gate_entered);
    let gate_release = Arc::clone(&parent.gate_release);
    let pre_stop_entered = Arc::clone(&parent.pre_stop_entered);
    let pre_stop_release = Arc::clone(&parent.pre_stop_release);
    let parent = harness
        .system()
        .create_root_actor("retry-stopped-parent", parent)
        .await
        .unwrap();
    parent.tell(RetryParentMessage::Gate).await.unwrap();
    notified(&gate_entered, "parent gate must start").await;

    let retry: ActorRef<RetryActor<CountingRetryTarget>> = harness
        .system()
        .get_actor(&ActorPath::from("/user/retry-stopped-parent/retry"))
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    wait_for_atomic(&attempts, 1, "target must finish").await;
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    parent.tell_stop().await;
    gate_release.notify_one();
    notified(&pre_stop_entered, "parent must enter pre_stop").await;
    pre_stop_release.notify_one();

    let outcome = tokio::time::timeout(TEST_TIMEOUT, completion.wait())
        .await
        .expect("stopped-parent notification must resolve");
    assert!(matches!(
        outcome,
        RetryOutcome::NotificationFailed(Error::ActorStopped)
    ));
    tokio::time::timeout(TEST_TIMEOUT, parent.closed())
        .await
        .expect("parent must finish stopping");
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn retry_disappearance_is_incomplete() {
    let harness = Harness::new();
    let retry = RetryActor::new(
        CountingRetryTarget {
            attempts: Arc::new(AtomicUsize::new(0)),
        },
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(1)),
    );
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-incomplete", retry)
        .await
        .unwrap();
    retry.ask_stop().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, completion.wait())
            .await
            .expect("closed completion channel must resolve"),
        RetryOutcome::Incomplete
    ));
    harness.shutdown().await;
}

#[derive(Clone)]
struct SlowRetryTarget {
    entered: Arc<AtomicUsize>,
    finished: Arc<AtomicUsize>,
}

impl NotPersistentActor for SlowRetryTarget {}

#[async_trait]
impl Actor for SlowRetryTarget {
    type Message = RetryTargetMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SlowRetryTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for SlowRetryTarget {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: RetryTargetMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(31)).await;
        self.finished.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test(tokio::test(start_paused = true))]
async fn retry_default_target_timeout_expires() {
    let harness = Harness::new();
    let entered = Arc::new(AtomicUsize::new(0));
    let retry = RetryActor::new(
        SlowRetryTarget {
            entered: Arc::clone(&entered),
            finished: Arc::new(AtomicUsize::new(0)),
        },
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(1)),
    );
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-default-timeout", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    yield_until_atomic(&entered, 1).await;
    tokio::time::advance(ave_actors_actor::DEFAULT_TARGET_ACK_TIMEOUT).await;
    assert!(matches!(
        completion.wait().await,
        RetryOutcome::Failed(Error::Timeout { duration })
            if duration == ave_actors_actor::DEFAULT_TARGET_ACK_TIMEOUT
    ));
    harness.shutdown().await;
}

#[test(tokio::test(start_paused = true))]
async fn retry_larger_configured_target_timeout_allows_completion() {
    let harness = Harness::new();
    let entered = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let retry = RetryActor::new(
        SlowRetryTarget {
            entered: Arc::clone(&entered),
            finished: Arc::clone(&finished),
        },
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(1)),
    )
    .with_ack_timeouts(
        Duration::from_secs(32),
        ave_actors_actor::DEFAULT_COMPLETION_ACK_TIMEOUT,
    )
    .unwrap();
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-configured-timeout", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    yield_until_atomic(&entered, 1).await;
    let waiter = tokio::spawn(completion.wait());

    tokio::time::advance(Duration::from_secs(30)).await;
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    assert!(!waiter.is_finished());
    assert_eq!(finished.load(Ordering::SeqCst), 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    let outcome = waiter.await.expect("completion waiter must not panic");
    assert!(matches!(outcome, RetryOutcome::Completed));
    assert_eq!(finished.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

#[derive(Clone)]
struct GatedRetryTarget {
    attempts: Arc<AtomicUsize>,
    open: Arc<std::sync::atomic::AtomicBool>,
    release: Arc<Notify>,
}

impl GatedRetryTarget {
    fn new() -> Self {
        Self {
            attempts: Arc::new(AtomicUsize::new(0)),
            open: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            release: Arc::new(Notify::new()),
        }
    }
}

impl NotPersistentActor for GatedRetryTarget {}

#[async_trait]
impl Actor for GatedRetryTarget {
    type Message = RetryTargetMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("GatedRetryTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for GatedRetryTarget {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: RetryTargetMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        while !self.open.load(Ordering::SeqCst) {
            let notified = self.release.notified();
            if self.open.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn retry_no_interval_full_mailbox_backpressure_does_not_deadlock() {
    let harness = Harness::new();
    let target = GatedRetryTarget::new();
    let attempts = Arc::clone(&target.attempts);
    let release = Arc::clone(&target.release);
    let open = Arc::clone(&target.open);
    let retry = RetryActor::new(
        target,
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(2)),
    );
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-full-backpressure", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    wait_for_atomic(&attempts, 1, "first attempt must start").await;

    // Fill the RetryActor mailbox without yielding on a current-thread
    // runtime. The actor's handler has already returned; only its runner can
    // drain these duplicates and make room for the internal continuation.
    for _ in 0..1024 {
        retry.tell(RetryMessage::Retry).await.unwrap();
    }
    open.store(true, Ordering::SeqCst);
    release.notify_waiters();

    let outcome = tokio::time::timeout(TEST_TIMEOUT, completion.wait())
        .await
        .expect("full mailbox must not deadlock the retry cycle");
    assert!(matches!(outcome, RetryOutcome::Completed));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    retry.ask_stop().await.unwrap();
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn retry_end_cancels_in_flight_attempt_before_target_completes() {
    let harness = Harness::new();
    let target = GatedRetryTarget::new();
    let attempts = Arc::clone(&target.attempts);
    let open = Arc::clone(&target.open);
    let release = Arc::clone(&target.release);
    let retry = RetryActor::new(
        target,
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(1)),
    );
    let completion = retry.completion();
    let retry = harness
        .system()
        .create_root_actor("retry-end-inflight", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    wait_for_atomic(&attempts, 1, "attempt must be in flight").await;

    retry.tell(RetryMessage::End).await.unwrap();
    let outcome = tokio::time::timeout(TEST_TIMEOUT, completion.wait())
        .await
        .expect("End must finish while the target is still blocked");
    assert!(matches!(outcome, RetryOutcome::Completed));

    open.store(true, Ordering::SeqCst);
    release.notify_waiters();
    tokio::time::timeout(TEST_TIMEOUT, retry.closed())
        .await
        .expect("RetryActor must stop once the target unblocks");
    harness.shutdown().await;
}

#[derive(Clone)]
struct DelayedRetryTarget {
    attempts: Arc<AtomicUsize>,
    delay: Duration,
}

impl NotPersistentActor for DelayedRetryTarget {}

#[async_trait]
impl Actor for DelayedRetryTarget {
    type Message = RetryTargetMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("DelayedRetryTarget", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for DelayedRetryTarget {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: RetryTargetMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn retry_stop_completes_when_mailbox_is_full_and_target_is_slow() {
    let harness = Harness::new();
    let attempts = Arc::new(AtomicUsize::new(0));
    let retry = RetryActor::new(
        DelayedRetryTarget {
            attempts: Arc::clone(&attempts),
            delay: Duration::from_millis(150),
        },
        RetryTargetMessage,
        Strategy::NoInterval(NoIntervalStrategy::new(1)),
    );
    let retry = harness
        .system()
        .create_root_actor("retry-stop-full-mailbox", retry)
        .await
        .unwrap();
    retry.tell(RetryMessage::Retry).await.unwrap();
    wait_for_atomic(&attempts, 1, "attempt must start").await;
    for _ in 0..1024 {
        retry.tell(RetryMessage::Retry).await.unwrap();
    }

    tokio::time::timeout(TEST_TIMEOUT, retry.ask_stop())
        .await
        .expect(
            "ask_stop must not wait for the target timeout or a full mailbox",
        )
        .expect("ask_stop must succeed");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Probe virtual-time expiry preserves partial input
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ProbeMessage(u32);

impl Message for ProbeMessage {}
impl Event for ProbeMessage {}

#[test(tokio::test(start_paused = true))]
async fn probe_partial_and_silent_counts_finish_at_virtual_deadline() {
    let partial = TestProbe::<ProbeMessage>::new();
    partial.notify(Arc::new(ProbeMessage(1))).await.unwrap();
    let partial_wait = tokio::spawn({
        let partial = partial.clone();
        async move { partial.expect_count(2, Duration::from_millis(100)).await }
    });
    tokio::task::yield_now().await;
    assert!(!partial_wait.is_finished());
    tokio::time::advance(Duration::from_millis(99)).await;
    tokio::task::yield_now().await;
    assert!(!partial_wait.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(
        partial_wait.await.unwrap(),
        Err(Error::Timeout { duration }) if duration == Duration::from_millis(100)
    ));
    assert_eq!(partial.drain(), vec![ProbeMessage(1)]);

    let silent = TestProbe::<ProbeMessage>::new();
    let silent_wait = tokio::spawn(async move {
        silent.expect_count(1, Duration::from_millis(100)).await
    });
    tokio::task::yield_now().await;
    assert!(!silent_wait.is_finished());
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(matches!(
        silent_wait.await.unwrap(),
        Err(Error::Timeout { .. })
    ));
}

// ---------------------------------------------------------------------------
// Broadcast accumulates and logs every failure before reporting outcome
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct BroadcastMessage;

impl Message for BroadcastMessage {}

#[derive(Clone, Debug)]
enum BroadcastBehavior {
    Healthy(Arc<Notify>),
    Reject(Arc<Notify>),
}

#[derive(Clone, Debug)]
struct BroadcastWorker {
    behavior: BroadcastBehavior,
}

impl NotPersistentActor for BroadcastWorker {}

#[async_trait]
impl Actor for BroadcastWorker {
    type Message = BroadcastMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BroadcastWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for BroadcastWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: BroadcastMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match &self.behavior {
            BroadcastBehavior::Healthy(release) => {
                release.notified().await;
                Ok(())
            }
            BroadcastBehavior::Reject(rejected) => {
                rejected.notify_one();
                Err(Error::Functional {
                    description: "intentional broadcast rejection".to_owned(),
                })
            }
        }
    }
}

#[test(tokio::test)]
async fn broadcast_without_live_workers_lists_every_failure() {
    let harness = Harness::new();
    let mut workers = Vec::new();
    let mut paths = Vec::new();
    for name in ["broadcast-dead-0", "broadcast-dead-1"] {
        let worker = harness
            .system()
            .create_root_actor(
                name,
                BroadcastWorker {
                    behavior: BroadcastBehavior::Reject(
                        Arc::new(Notify::new()),
                    ),
                },
            )
            .await
            .unwrap();
        paths.push(worker.path());
        worker.ask_stop().await.unwrap();
        workers.push(worker);
    }
    paths.sort();
    let router = harness
        .system()
        .create_root_actor(
            "broadcast-dead-router",
            Router::new(workers, RoutingStrategy::Broadcast),
        )
        .await
        .unwrap();
    let result = router.ask(RouterMsg::Route(BroadcastMessage)).await;
    match result {
        Err(Error::PartialDelivery { delivered, failed }) => {
            assert!(delivered.is_empty());
            let failed_paths: Vec<_> =
                failed.iter().map(|(path, _)| path.clone()).collect();
            assert_eq!(failed_paths, paths);
            assert!(failed.iter().all(|(_, reason)| reason.as_str()
                == Error::ActorStopped.to_string().as_str()));
        }
        other => panic!("expected PartialDelivery, got {other:?}"),
    }
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn broadcast_response_errors_are_all_partial_delivery_failures() {
    let harness = Harness::new();
    let mut workers = Vec::new();
    let mut paths = Vec::new();
    for name in ["broadcast-reject-0", "broadcast-reject-1"] {
        let worker = harness
            .system()
            .create_root_actor(
                name,
                BroadcastWorker {
                    behavior: BroadcastBehavior::Reject(
                        Arc::new(Notify::new()),
                    ),
                },
            )
            .await
            .unwrap();
        paths.push(worker.path());
        workers.push(worker);
    }
    paths.sort();
    let router = harness
        .system()
        .create_root_actor(
            "broadcast-reject-router",
            Router::new(workers, RoutingStrategy::Broadcast),
        )
        .await
        .unwrap();
    let result = router.ask(RouterMsg::Route(BroadcastMessage)).await;
    match result {
        Err(Error::PartialDelivery { delivered, failed }) => {
            assert_eq!(delivered, paths);
            assert_eq!(failed.len(), 2);
            assert!(failed.iter().all(|(_, reason)| {
                reason.contains("intentional broadcast rejection")
            }));
        }
        other => panic!("expected PartialDelivery, got {other:?}"),
    }
    harness.shutdown().await;
}

#[derive(Clone, Default)]
struct LogCapture {
    events: Arc<StdMutex<Vec<String>>>,
    next_span: Arc<AtomicUsize>,
}

impl LogCapture {
    fn contains(&self, path: &ActorPath) -> bool {
        let needle = path.to_string();
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|event| {
                event.contains("Router broadcast delivery failed")
                    && event.contains(&needle)
            })
    }
}

impl tracing::Subscriber for LogCapture {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(
        &self,
        _span: &tracing::span::Attributes<'_>,
    ) -> tracing::span::Id {
        let id = self.next_span.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::span::Id::from_u64(id as u64)
    }

    fn record(
        &self,
        _span: &tracing::span::Id,
        _values: &tracing::span::Record<'_>,
    ) {
    }

    fn record_follows_from(
        &self,
        _span: &tracing::span::Id,
        _follows: &tracing::span::Id,
    ) {
    }

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor {
            text: String,
        }
        impl tracing::field::Visit for Visitor {
            fn record_debug(
                &mut self,
                field: &tracing::field::Field,
                value: &dyn std::fmt::Debug,
            ) {
                self.text.push_str(field.name());
                self.text.push('=');
                self.text.push_str(&format!("{value:?}"));
                self.text.push(' ');
            }
        }
        let mut visitor = Visitor {
            text: String::new(),
        };
        event.record(&mut visitor);
        let level = event.metadata().level();
        self.events
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!("{level} {}", visitor.text));
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Debug, Clone)]
enum QuietAskMsg {
    Block,
    Probe,
}

impl Message for QuietAskMsg {}

#[derive(Clone)]
struct QuietAskActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for QuietAskActor {}

#[async_trait]
impl Actor for QuietAskActor {
    type Message = QuietAskMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("QuietAskActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for QuietAskActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: QuietAskMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(message, QuietAskMsg::Block) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[test_log::test]
fn dropped_ask_receivers_do_not_emit_error_events() {
    let capture = LogCapture::default();
    let dispatch = tracing::Dispatch::new(capture.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    tracing::dispatcher::with_default(&dispatch, || {
        runtime.block_on(async {
            let (system, mut runner) = ActorSystem::create(
                CancellationToken::new(),
                CancellationToken::new(),
            );
            let runner_handle = tokio::spawn(async move { runner.run().await });
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let actor = system
                .create_root_actor(
                    "quiet-ask",
                    QuietAskActor {
                        entered: Arc::clone(&entered),
                        release: Arc::clone(&release),
                    },
                )
                .await
                .unwrap();

            let first = {
                let actor = actor.clone();
                tokio::spawn(async move {
                    actor
                        .ask_timeout(
                            QuietAskMsg::Block,
                            Duration::from_millis(50),
                        )
                        .await
                })
            };
            notified(&entered, "blocking handler must start").await;
            let first = tokio::time::timeout(TEST_TIMEOUT, first)
                .await
                .expect("ask timeout task must finish")
                .expect("ask timeout task must not panic");
            assert!(matches!(first, Err(Error::Timeout { .. })));

            // Queue a second ask behind the blocked handler; its receiver is
            // dropped when the timeout expires and shutdown drains the message.
            let second = actor
                .ask_timeout(QuietAskMsg::Probe, Duration::from_millis(20))
                .await;
            assert!(matches!(second, Err(Error::Timeout { .. })));

            actor.tell_stop().await;
            release.notify_one();
            tokio::time::timeout(TEST_TIMEOUT, actor.closed())
                .await
                .expect("actor must stop");
            system.stop_system();
            let reason = tokio::time::timeout(TEST_TIMEOUT, runner_handle)
                .await
                .expect("system runner must finish")
                .expect("system runner must not panic");
            assert_eq!(reason, ShutdownReason::Graceful);

            let events = capture
                .events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            assert!(
                events.iter().all(|event| !event.starts_with("ERROR")),
                "timed-out asks and drained responses must not log ERROR: \
                 {events:?}"
            );
        });
    });
}

#[test_log::test]
fn broadcast_logs_enqueue_and_response_failures_despite_success() {
    let capture = LogCapture::default();
    let dispatch = tracing::Dispatch::new(capture.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    tracing::dispatcher::with_default(&dispatch, || {
        runtime.block_on(async {
            let harness = Harness::new();
            let stopped = harness
                .system()
                .create_root_actor(
                    "broadcast-log-stopped",
                    BroadcastWorker {
                        behavior: BroadcastBehavior::Reject(Arc::new(
                            Notify::new(),
                        )),
                    },
                )
                .await
                .unwrap();
            let stopped_path = stopped.path();
            stopped.ask_stop().await.unwrap();
            let rejected = Arc::new(Notify::new());
            let rejecting = harness
                .system()
                .create_root_actor(
                    "broadcast-log-rejecting",
                    BroadcastWorker {
                        behavior: BroadcastBehavior::Reject(Arc::clone(
                            &rejected,
                        )),
                    },
                )
                .await
                .unwrap();
            let rejecting_path = rejecting.path();
            let release = Arc::new(Notify::new());
            let healthy = harness
                .system()
                .create_root_actor(
                    "broadcast-log-healthy",
                    BroadcastWorker {
                        behavior: BroadcastBehavior::Healthy(Arc::clone(
                            &release,
                        )),
                    },
                )
                .await
                .unwrap();
            let router = harness
                .system()
                .create_root_actor(
                    "broadcast-log-router",
                    Router::new(
                        vec![stopped, rejecting, healthy],
                        RoutingStrategy::Broadcast,
                    ),
                )
                .await
                .unwrap();
            let ask = tokio::spawn(async move {
                router.ask(RouterMsg::Route(BroadcastMessage)).await
            });
            notified(&rejected, "rejecting worker must respond").await;
            tokio::time::timeout(TEST_TIMEOUT, async {
                while !capture.contains(&stopped_path)
                    || !capture.contains(&rejecting_path)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("both failures must be logged before success");
            release.notify_one();
            assert!(
                tokio::time::timeout(TEST_TIMEOUT, ask)
                    .await
                    .expect("broadcast must finish")
                    .expect("broadcast task must not panic")
                    .is_ok()
            );
            assert!(capture.contains(&stopped_path));
            assert!(capture.contains(&rejecting_path));
            harness.shutdown().await;
        });
    });
}

// ---------------------------------------------------------------------------
// Prometheus labels and queue-wait measurements
// ---------------------------------------------------------------------------

#[cfg(feature = "prometheus")]
#[derive(Clone, Debug)]
pub struct MetricMessage;

#[cfg(feature = "prometheus")]
impl Message for MetricMessage {}

#[cfg(feature = "prometheus")]
mod homonym_left {
    use super::*;

    #[derive(Clone)]
    pub struct SameName;

    impl NotPersistentActor for SameName {}

    #[async_trait]
    impl Actor for SameName {
        type Message = MetricMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("LeftSameName", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for SameName {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _message: MetricMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }
}

#[cfg(feature = "prometheus")]
mod homonym_right {
    use super::*;

    #[derive(Clone)]
    pub struct SameName;

    impl NotPersistentActor for SameName {}

    #[async_trait]
    impl Actor for SameName {
        type Message = MetricMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("RightSameName", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for SameName {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _message: MetricMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }
}

#[cfg(feature = "prometheus")]
#[derive(Clone)]
struct GenericMetricActor<T> {
    marker: std::marker::PhantomData<T>,
}

#[cfg(feature = "prometheus")]
impl<T> GenericMetricActor<T> {
    fn new() -> Self {
        Self {
            marker: std::marker::PhantomData,
        }
    }
}

#[cfg(feature = "prometheus")]
impl<T: Send + Sync + 'static> NotPersistentActor for GenericMetricActor<T> {}

#[cfg(feature = "prometheus")]
#[async_trait]
impl<T: Send + Sync + 'static> Actor for GenericMetricActor<T> {
    type Message = MetricMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("GenericMetricActor", id = %id)
    }
}

#[cfg(feature = "prometheus")]
#[async_trait]
impl<T: Send + Sync + 'static> Handler<Self> for GenericMetricActor<T> {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: MetricMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(feature = "prometheus")]
async fn send_metric_messages<A>(
    harness: &Harness,
    name: &str,
    actor: A,
    count: usize,
) where
    A: Actor<Message = MetricMessage, Response = ()>
        + Handler<A>
        + NotPersistentActor,
{
    let actor = harness
        .system()
        .create_root_actor(name, actor)
        .await
        .unwrap();
    for _ in 0..count {
        actor.ask(MetricMessage).await.unwrap();
    }
}

#[cfg(feature = "prometheus")]
fn processed_count<A>(body: &str) -> f64 {
    metric_sample(
        body,
        "ave_actors_actor_messages_processed_total_total{",
        &[
            ("actor_type", std::any::type_name::<A>()),
            ("kind", "ask"),
            ("result", "ok"),
        ],
    )
    .unwrap_or(0.0)
}

#[cfg(feature = "prometheus")]
#[test(tokio::test)]
async fn metrics_separate_homonymous_and_generic_actor_types() {
    let harness = Harness::new();
    send_metric_messages(&harness, "left", homonym_left::SameName, 1).await;
    send_metric_messages(&harness, "right", homonym_right::SameName, 2).await;
    send_metric_messages(
        &harness,
        "generic-u8",
        GenericMetricActor::<u8>::new(),
        3,
    )
    .await;
    send_metric_messages(
        &harness,
        "generic-u16",
        GenericMetricActor::<u16>::new(),
        4,
    )
    .await;

    let body = harness.metrics_text();
    assert_eq!(
        processed_count::<homonym_left::SameName>(&body),
        1.0,
        "{body}"
    );
    assert_eq!(processed_count::<homonym_right::SameName>(&body), 2.0);
    assert_eq!(processed_count::<GenericMetricActor<u8>>(&body), 3.0);
    assert_eq!(processed_count::<GenericMetricActor<u16>>(&body), 4.0);
    harness.shutdown().await;
}

#[cfg(feature = "prometheus")]
#[derive(Clone, Debug)]
enum WaitMessage {
    Block,
    Tell,
    Ask,
}

#[cfg(feature = "prometheus")]
impl Message for WaitMessage {}

#[cfg(feature = "prometheus")]
#[derive(Clone)]
struct WaitActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[cfg(feature = "prometheus")]
impl NotPersistentActor for WaitActor {}

#[cfg(feature = "prometheus")]
#[async_trait]
impl Actor for WaitActor {
    type Message = WaitMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("WaitActor", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::Backpressure
    }
}

#[cfg(feature = "prometheus")]
#[async_trait]
impl Handler<Self> for WaitActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: WaitMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(message, WaitMessage::Block) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[cfg(feature = "prometheus")]
#[test(tokio::test)]
async fn message_wait_excludes_sender_reserve_wait_and_includes_queue_wait() {
    let harness = Harness::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let actor = harness
        .system()
        .create_root_actor(
            "wait-actor",
            WaitActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    actor.tell(WaitMessage::Block).await.unwrap();
    notified(&entered, "blocking handler must start").await;
    actor.tell(WaitMessage::Tell).await.unwrap();

    let (sending, sent) = oneshot::channel();
    let ask = tokio::spawn({
        let actor = actor.clone();
        async move {
            let _ = sending.send(());
            actor.ask(WaitMessage::Ask).await
        }
    });
    sent.await.expect("ask sender must start");
    let sender_wait = Duration::from_millis(500);
    tokio::time::sleep(sender_wait).await;
    release.notify_one();
    tokio::time::timeout(TEST_TIMEOUT, ask)
        .await
        .expect("ask must finish")
        .expect("ask task must not panic")
        .unwrap();

    let body = harness.metrics_text();
    let actor_type = std::any::type_name::<WaitActor>();
    let ask_wait = metric_sample(
        &body,
        "ave_actors_actor_message_wait_seconds_sum{",
        &[
            ("actor_type", actor_type),
            ("kind", "ask"),
            ("critical", "false"),
        ],
    )
    .expect("ask wait histogram must exist");
    let tell_wait = metric_sample(
        &body,
        "ave_actors_actor_message_wait_seconds_sum{",
        &[
            ("actor_type", actor_type),
            ("kind", "tell"),
            ("critical", "false"),
        ],
    )
    .expect("tell wait histogram must exist");
    assert!(
        ask_wait < sender_wait.as_secs_f64() / 2.0,
        "sender reserve wait leaked into message wait: {ask_wait}s; {body}"
    );
    assert!(
        tell_wait >= sender_wait.as_secs_f64(),
        "real mailbox queue wait was not recorded: {tell_wait}s; {body}"
    );
    harness.shutdown().await;
}
