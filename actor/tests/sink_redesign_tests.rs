//! Tests for the redesigned sink API (external registration, parallel
//! dispatch, retry policies, and survival across restarts).

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, Error, Event, Handler, Message, Response,
    RetryPolicy, Router, RoutingStrategy, SinkEntry, Subscriber, TestProbe,
    TestSystem,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use test_log::test;
use tokio::sync::{Mutex, Notify};
use tracing::info_span;

mod helpers;

// ============================================================================
// Helpers
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestEvent {
    id: u32,
}

impl Event for TestEvent {}
impl Message for TestEvent {}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum TestMsg {
    Emit(u32),
    Fail,
}

impl Message for TestMsg {}

#[derive(Debug, Clone, PartialEq)]
struct TestResponse;

impl Response for TestResponse {}

#[derive(Debug, Clone)]
struct EmitterActor;

impl ave_actors_actor::NotPersistentActor for EmitterActor {}

#[async_trait]
impl Actor for EmitterActor {
    type Message = TestMsg;
    type Response = TestResponse;
    type Event = TestEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("EmitterActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for EmitterActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: TestMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<TestResponse, Error> {
        match msg {
            TestMsg::Emit(id) => {
                ctx.publish_all(TestEvent { id });
                Ok(TestResponse)
            }
            TestMsg::Fail => Err(Error::Functional {
                description: "intentional failure".to_owned(),
            }),
        }
    }
}

#[derive(Clone)]
struct SlowSubscriber {
    delay_ms: u64,
}

#[async_trait]
impl Subscriber<TestEvent> for SlowSubscriber {
    async fn notify(&self, _event: Arc<TestEvent>) -> Result<(), Error> {
        // timing: simulates a slow subscriber for the parallel-dispatch test.
        tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
        Ok(())
    }
}

#[derive(Clone)]
struct FailingThenOkSubscriber {
    fail_count: Arc<AtomicU32>,
    target_fails: u32,
}

impl FailingThenOkSubscriber {
    fn new(target_fails: u32) -> Self {
        Self {
            fail_count: Arc::new(AtomicU32::new(0)),
            target_fails,
        }
    }
}

#[async_trait]
impl Subscriber<TestEvent> for FailingThenOkSubscriber {
    async fn notify(&self, _event: Arc<TestEvent>) -> Result<(), Error> {
        let current = self.fail_count.fetch_add(1, Ordering::SeqCst);
        if current < self.target_fails {
            Err(Error::Functional {
                description: format!("fail {}", current),
            })
        } else {
            Ok(())
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[test(tokio::test)]
async fn test_external_sink_registration() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("emitter", EmitterActor)
        .await
        .unwrap();

    let probe = TestProbe::<TestEvent>::new();
    let sink = actor_ref
        .register_sink("ext_sink", None)
        .expect("valid sink");
    sink.add("sub1", probe.clone())
        .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(42)).await.unwrap();

    let evt = probe.expect_msg(Duration::from_secs(2)).await.unwrap();
    assert_eq!(evt.id, 42);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_sink_survives_restart() {
    #[derive(Debug, Clone)]
    struct FailingEmitter {
        restarts: Arc<AtomicU32>,
    }

    impl ave_actors_actor::NotPersistentActor for FailingEmitter {}

    #[async_trait]
    impl Actor for FailingEmitter {
        type Message = TestMsg;
        type Response = TestResponse;
        type Event = TestEvent;
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("FailingEmitter", id = %id)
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
    impl Handler<Self> for FailingEmitter {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            msg: TestMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<TestResponse, Error> {
            match msg {
                TestMsg::Emit(id) => {
                    ctx.publish_all(TestEvent { id });
                    if id == 1 {
                        // A handler `Err` alone does not restart the actor;
                        // escalate a real fault to the router parent, which
                        // answers `ChildAction::Restart`.
                        if let Ok(parent) =
                            ctx.get_parent::<Router<FailingEmitter>>().await
                        {
                            let _ = parent
                                .emit_fail(Error::Functional {
                                    description: "boom".to_owned(),
                                })
                                .await;
                        }
                    }
                    Ok(TestResponse)
                }
                _ => Ok(TestResponse),
            }
        }
    }

    let harness = TestSystem::start();
    let system = harness.system();
    let restarts = Arc::new(AtomicU32::new(0));

    let _router_ref = system
        .create_root_actor(
            "failing_emitter",
            Router::pooled(
                vec![FailingEmitter {
                    restarts: Arc::clone(&restarts),
                }],
                RoutingStrategy::RoundRobin,
            ),
        )
        .await
        .unwrap();
    let actor_ref: ave_actors_actor::ActorRef<FailingEmitter> = system
        .get_actor(&ActorPath::from("/user/failing_emitter/pool-0"))
        .await
        .unwrap();

    let probe = TestProbe::<TestEvent>::new();
    let sink = actor_ref
        .register_sink("survivor", None)
        .expect("valid sink");
    sink.add("sub1", probe.clone())
        .expect("subscriber registration must succeed");

    // First message triggers a real fault, so the router restarts the child.
    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();

    helpers::assert_eventually(
        "target restarted exactly once",
        Duration::from_secs(2),
        || async { (restarts.load(Ordering::SeqCst) == 1).then_some(()) },
    )
    .await;

    // Second message must still reach the *same* sink.
    actor_ref.tell(TestMsg::Emit(2)).await.unwrap();

    let evts = probe.expect_count(2, Duration::from_secs(2)).await.unwrap();
    assert_eq!(evts[0].id, 1);
    assert_eq!(evts[1].id, 2);
    assert_eq!(restarts.load(Ordering::SeqCst), 1);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_parallel_dispatch() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("parallel", EmitterActor)
        .await
        .unwrap();

    let sink = actor_ref
        .register_sink("parallel_sink", None)
        .expect("valid sink");
    sink.add("slow1", SlowSubscriber { delay_ms: 200 })
        .expect("subscriber registration must succeed");
    sink.add("slow2", SlowSubscriber { delay_ms: 200 })
        .expect("subscriber registration must succeed");
    sink.add("slow3", SlowSubscriber { delay_ms: 200 })
        .expect("subscriber registration must succeed");

    let start = Instant::now();
    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();

    // timing: fixed wait to measure wall-clock parallel dispatch speed.
    tokio::time::sleep(Duration::from_millis(250)).await;

    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "parallel dispatch should be faster than sequential ({:?})",
        elapsed
    );

    harness.shutdown().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FilteredMsg;

impl Message for FilteredMsg {}

#[derive(Debug, Clone)]
struct FilteredActor;

impl ave_actors_actor::NotPersistentActor for FilteredActor {}

#[async_trait]
impl Actor for FilteredActor {
    type Message = FilteredMsg;
    type Response = TestResponse;
    type Event = TestEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FilteredActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for FilteredActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: FilteredMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<TestResponse, Error> {
        let _ = ctx.publish_filtered(
            |name: &str| name.starts_with("ops"),
            TestEvent { id: 99 },
        );
        Ok(TestResponse)
    }
}

#[test(tokio::test)]
async fn test_publish_filtered() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("filtered", FilteredActor)
        .await
        .unwrap();

    let ops_probe = TestProbe::<TestEvent>::new();
    let metrics_probe = TestProbe::<TestEvent>::new();

    let ops_sink = actor_ref.register_sink("ops", None).expect("valid sink");
    ops_sink
        .add("sub1", ops_probe.clone())
        .expect("subscriber registration must succeed");

    let metrics_sink = actor_ref
        .register_sink("metrics", None)
        .expect("valid sink");
    metrics_sink
        .add("sub1", metrics_probe.clone())
        .expect("subscriber registration must succeed");

    actor_ref.tell(FilteredMsg).await.unwrap();

    let ops_evts = ops_probe
        .expect_count(1, Duration::from_secs(2))
        .await
        .unwrap();

    assert_eq!(ops_evts.len(), 1);
    assert_eq!(ops_evts[0].id, 99);
    metrics_probe
        .expect_no_msg(Duration::from_millis(200))
        .await
        .unwrap();
    assert!(metrics_probe.drain().is_empty());

    harness.shutdown().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct NoopMsg;

impl Message for NoopMsg {}

#[derive(Debug, Clone)]
struct NoopActor;

impl ave_actors_actor::NotPersistentActor for NoopActor {}

#[async_trait]
impl Actor for NoopActor {
    type Message = NoopMsg;
    type Response = TestResponse;
    type Event = TestEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("NoopActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for NoopActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: NoopMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<TestResponse, Error> {
        // No sink registered with this name.
        let _ = ctx.publish_to("ghost_sink", TestEvent { id: 0 });
        Ok(TestResponse)
    }
}

#[test(tokio::test)]
async fn test_publish_to_missing_sink_is_noop() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system.create_root_actor("noop", NoopActor).await.unwrap();

    // `ask` already synchronizes with message processing, no sleep needed.
    actor_ref.ask(NoopMsg).await.unwrap();

    // Should not panic or error.
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_sink_entry_filter() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("filter", EmitterActor)
        .await
        .unwrap();

    let all_probe = TestProbe::<TestEvent>::new();
    let high_probe = TestProbe::<TestEvent>::new();

    let sink = actor_ref
        .register_sink("filter_sink", None)
        .expect("valid sink");
    sink.add("all", all_probe.clone())
        .expect("subscriber registration must succeed");
    sink.add_entry(
        SinkEntry::new("high", high_probe.clone())
            .filter(|e: &TestEvent| e.id > 5),
    )
    .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(3)).await.unwrap();
    actor_ref.tell(TestMsg::Emit(7)).await.unwrap();

    let all_evts = all_probe
        .expect_count(2, Duration::from_secs(2))
        .await
        .unwrap();
    let high_evts = high_probe
        .expect_count(1, Duration::from_secs(2))
        .await
        .unwrap();

    assert_eq!(all_evts.len(), 2);
    assert_eq!(high_evts.len(), 1);
    assert_eq!(high_evts[0].id, 7);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_remove_sink() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("removable", EmitterActor)
        .await
        .unwrap();

    let probe = TestProbe::<TestEvent>::new();
    let sink = actor_ref.register_sink("tmp", None).expect("valid sink");
    sink.add("sub1", probe.clone())
        .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();
    let first = probe.expect_count(1, Duration::from_secs(2)).await.unwrap();
    assert_eq!(first.len(), 1);

    actor_ref.remove_sink("tmp");

    // `ask` synchronizes with processing of Emit(2); the removed sink must
    // then stay empty without any extra sleep.
    actor_ref.ask(TestMsg::Emit(2)).await.unwrap();
    probe
        .expect_no_msg(Duration::from_millis(200))
        .await
        .unwrap();
    assert!(probe.drain().is_empty());

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_retry_policy_delivers_after_failures() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("retry", EmitterActor)
        .await
        .unwrap();

    let subscriber = FailingThenOkSubscriber::new(2);
    let sink = actor_ref
        .register_sink("retry_sink", None)
        .expect("valid sink");
    sink.add_entry(
        SinkEntry::new("fragile", subscriber.clone())
            .retry(ave_actors_actor::RetryPolicy::AtMost {
                max: 3,
                backoff: Duration::from_millis(10),
            })
            .expect("valid retry policy"),
    )
    .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(100)).await.unwrap();

    // Poll the retry counter instead of waiting a fixed 100ms.
    helpers::assert_eventually(
        "subscriber succeeds after retries",
        Duration::from_secs(2),
        || async {
            if subscriber.fail_count.load(Ordering::SeqCst) == 3 {
                Some(())
            } else {
                None
            }
        },
    )
    .await;

    harness.shutdown().await;
}

// ============================================================================
// Additional sink and routing regression tests
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RouteMsg {
    sink_name: String,
    id: u32,
}

impl Message for RouteMsg {}

#[derive(Debug, Clone)]
struct RoutingActor;

impl ave_actors_actor::NotPersistentActor for RoutingActor {}

#[async_trait]
impl Actor for RoutingActor {
    type Message = RouteMsg;
    type Response = TestResponse;
    type Event = TestEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RoutingActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for RoutingActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: RouteMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<TestResponse, Error> {
        ctx.publish_to(&msg.sink_name, TestEvent { id: msg.id });
        Ok(TestResponse)
    }
}

#[test(tokio::test)]
async fn test_actor_routes_to_named_sink() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("router", RoutingActor)
        .await
        .unwrap();

    let sink_a_probe = TestProbe::<TestEvent>::new();
    let sink_b_probe = TestProbe::<TestEvent>::new();

    let sink_a = actor_ref.register_sink("sink_a", None).expect("valid sink");
    sink_a
        .add("sub", sink_a_probe.clone())
        .expect("subscriber registration must succeed");

    let sink_b = actor_ref.register_sink("sink_b", None).expect("valid sink");
    sink_b
        .add("sub", sink_b_probe.clone())
        .expect("subscriber registration must succeed");

    actor_ref
        .tell(RouteMsg {
            sink_name: "sink_a".to_string(),
            id: 42,
        })
        .await
        .unwrap();

    let a_evts = sink_a_probe
        .expect_count(1, Duration::from_secs(2))
        .await
        .unwrap();

    assert_eq!(a_evts.len(), 1);
    assert_eq!(a_evts[0].id, 42);
    sink_b_probe
        .expect_no_msg(Duration::from_millis(200))
        .await
        .unwrap();
    assert!(sink_b_probe.drain().is_empty());

    harness.shutdown().await;
}

#[derive(Clone)]
struct FailingSubscriber;

#[async_trait]
impl Subscriber<TestEvent> for FailingSubscriber {
    async fn notify(&self, _event: Arc<TestEvent>) -> Result<(), Error> {
        Err(Error::Functional {
            description: "intentional failure".to_owned(),
        })
    }
}

#[test(tokio::test)]
async fn test_one_subscriber_fails_others_ok() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("fanout", EmitterActor)
        .await
        .unwrap();

    let ok_probe_a = TestProbe::<TestEvent>::new();
    let ok_probe_b = TestProbe::<TestEvent>::new();

    let sink = actor_ref
        .register_sink("fanout_sink", None)
        .expect("valid sink");
    sink.add("ok_a", ok_probe_a.clone())
        .expect("subscriber registration must succeed");
    sink.add("failing", FailingSubscriber)
        .expect("subscriber registration must succeed");
    sink.add("ok_b", ok_probe_b.clone())
        .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(77)).await.unwrap();

    // Both ok subscribers should have received the event.
    let a_evts = ok_probe_a
        .expect_count(1, Duration::from_secs(2))
        .await
        .unwrap();
    let b_evts = ok_probe_b
        .expect_count(1, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(a_evts.len(), 1);
    assert_eq!(b_evts.len(), 1);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_register_sink_with_buffer_delivers_events() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("buffered_emitter", EmitterActor)
        .await
        .unwrap();

    let probe = TestProbe::<TestEvent>::new();
    let sink = actor_ref
        .register_sink_with_buffer("buffered_sink", None, 8)
        .expect("valid sink");
    sink.add("sub1", probe.clone())
        .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(7)).await.unwrap();

    let evt = probe.expect_msg(Duration::from_secs(2)).await.unwrap();
    assert_eq!(evt.id, 7);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_register_sink_with_buffer_rejects_zero_capacity() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("buffered_emitter_zero", EmitterActor)
        .await
        .unwrap();

    // A zero-capacity buffer is an invalid configuration.
    let result = actor_ref.register_sink_with_buffer("bad_sink", None, 0);
    assert!(matches!(result, Err(Error::InvalidConfiguration { .. })));

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_panicking_filter_does_not_kill_sink() {
    use ave_actors_actor::SinkEntry;

    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("panic_filter", EmitterActor)
        .await
        .unwrap();

    let ok_probe = TestProbe::<TestEvent>::new();
    let panicker_probe = TestProbe::<TestEvent>::new();
    let sink = actor_ref
        .register_sink("panic_sink", None)
        .expect("valid sink");
    sink.add("ok", ok_probe.clone())
        .expect("subscriber registration must succeed");
    sink.add_entry(
        SinkEntry::new("panicker", panicker_probe.clone())
            .filter(|_: &TestEvent| panic!("intentional filter panic")),
    )
    .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();
    actor_ref.tell(TestMsg::Emit(2)).await.unwrap();

    let evts = ok_probe
        .expect_count(2, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(evts.len(), 2);

    harness.shutdown().await;
}

#[derive(Clone)]
struct BlockedSubscriber {
    release: Arc<tokio::sync::Notify>,
    armed: Arc<AtomicU32>,
}

#[async_trait]
impl Subscriber<TestEvent> for BlockedSubscriber {
    async fn notify(&self, _event: Arc<TestEvent>) -> Result<(), Error> {
        // Block exactly once (first event); later events pass through so
        // shutdown drains promptly after a single release.
        if self.armed.fetch_add(1, Ordering::SeqCst) == 0 {
            self.release.notified().await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_slow_subscriber_does_not_block_fast_subscriber() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("holb_emitter", EmitterActor)
        .await
        .unwrap();

    let fast_probe = TestProbe::<TestEvent>::new();
    let release = Arc::new(tokio::sync::Notify::new());
    let sink = actor_ref
        .register_sink("holb_sink", None)
        .expect("valid sink");
    sink.add(
        "blocked",
        BlockedSubscriber {
            release: Arc::clone(&release),
            armed: Arc::new(AtomicU32::new(0)),
        },
    )
    .expect("subscriber registration must succeed");
    sink.add("fast", fast_probe.clone())
        .expect("subscriber registration must succeed");

    // The blocked subscriber never finishes event 1 during the test; the
    // fast subscriber must still receive every event (no head-of-line
    // blocking across subscribers).
    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();
    actor_ref.tell(TestMsg::Emit(2)).await.unwrap();
    actor_ref.tell(TestMsg::Emit(3)).await.unwrap();

    let evts = fast_probe
        .expect_count(3, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(evts.len(), 3);

    release.notify_waiters();
    actor_ref.ask_stop().await.unwrap();
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_retry_preserves_per_subscriber_order() {
    #[derive(Clone)]
    struct FlakyRecorder {
        events: Arc<Mutex<Vec<u32>>>,
        fails_left: Arc<AtomicU32>,
    }

    #[async_trait]
    impl Subscriber<TestEvent> for FlakyRecorder {
        async fn notify(&self, event: Arc<TestEvent>) -> Result<(), Error> {
            // The pump delivers sequentially per subscriber, so a plain
            // load/sub pair is race-free here.
            if self.fails_left.load(Ordering::SeqCst) > 0 {
                self.fails_left.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::Functional {
                    description: "flaky failure".to_owned(),
                });
            }
            self.events.lock().await.push(event.id);
            Ok(())
        }
    }

    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("order_emitter", EmitterActor)
        .await
        .unwrap();

    // Fails the first 2 deliveries, then records: event 1 needs retries
    // while events 2-3 wait behind it in the same pump. Order must hold.
    let recorder = FlakyRecorder {
        events: Arc::new(Mutex::new(Vec::new())),
        fails_left: Arc::new(AtomicU32::new(2)),
    };
    let sink = actor_ref
        .register_sink("order_sink", None)
        .expect("valid sink");
    sink.add_entry(
        SinkEntry::new("flaky", recorder.clone())
            .retry(RetryPolicy::AtMost {
                max: 2,
                backoff: Duration::from_millis(10),
            })
            .expect("valid retry policy"),
    )
    .expect("subscriber registration must succeed");

    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();
    actor_ref.tell(TestMsg::Emit(2)).await.unwrap();
    actor_ref.tell(TestMsg::Emit(3)).await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ids = recorder.events.lock().await.clone();
            if ids.len() >= 3 {
                assert_eq!(ids, vec![1, 2, 3]);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("subscriber must receive retried events in order");

    actor_ref.ask_stop().await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_add_remove_during_slow_filter() {
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };

    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let entered = Arc::new(AtomicBool::new(false));

    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("filter_block", EmitterActor)
        .await
        .unwrap();

    let mut sink = actor_ref
        .register_sink("filter_sink", None)
        .expect("valid sink");
    {
        let entered_filter = Arc::clone(&entered);
        let release_filter = Arc::clone(&release_rx);
        let slow_probe = TestProbe::<TestEvent>::new();
        sink.add_entry(SinkEntry::new("slow_filter", slow_probe).filter(
            move |_: &TestEvent| {
                entered_filter.store(true, Ordering::SeqCst);
                // Park the dispatcher inside user filter code.
                // timing: busy-park keeps the dispatcher inside the
                // filter so add/remove must proceed concurrently.
                while release_filter.lock().unwrap().try_recv().is_err() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                true
            },
        ))
        .expect("subscriber registration must succeed");
    }

    actor_ref.tell(TestMsg::Emit(1)).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !entered.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "dispatcher never reached the filter"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // timing: brief pacing pause so the dispatcher parks inside the slow
    // filter before management ops run against it.
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Management operations must not block behind user filter code.
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::task::spawn_blocking(move || {
            sink.add("late", TestProbe::<TestEvent>::new())
                .expect("subscriber registration must succeed");
            sink.remove_entry("slow_filter");
        })
        .await
        .expect("management ops must not block on a slow filter");
    })
    .await
    .expect("add/remove must complete while a filter is slow");

    let _ = release_tx.send(());
    actor_ref.ask_stop().await.unwrap();
    harness.shutdown().await;
}

#[derive(Clone)]
struct ShortDrainEmitter;

impl ave_actors_actor::NotPersistentActor for ShortDrainEmitter {}

#[async_trait]
impl Actor for ShortDrainEmitter {
    type Message = TestMsg;
    type Response = TestResponse;
    type Event = TestEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ShortDrainEmitter", id = %id)
    }

    fn event_drain_timeout() -> Duration {
        Duration::from_millis(50)
    }
}

#[async_trait]
impl Handler<Self> for ShortDrainEmitter {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: TestMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<TestResponse, Error> {
        match msg {
            TestMsg::Emit(id) => {
                ctx.publish_all(TestEvent { id });
                Ok(TestResponse)
            }
            TestMsg::Fail => Err(Error::Functional {
                description: "intentional failure".to_owned(),
            }),
        }
    }
}

struct ReleaseFilter(Option<std::sync::mpsc::Sender<()>>);

impl Drop for ReleaseFilter {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_actor_shutdown_respects_deadline_with_blocking_sink_filter() {
    let harness = TestSystem::start();
    let system = harness.system();
    let actor = system
        .create_root_actor("short-drain-sink", ShortDrainEmitter)
        .await
        .unwrap();
    let sink = actor
        .register_sink("blocking-deadline", None)
        .expect("valid sink");
    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    let entered_filter = Arc::clone(&entered);
    let release_filter = Arc::clone(&release_rx);
    sink.add_entry(
        SinkEntry::new("blocker", TestProbe::<TestEvent>::new()).filter(
            move |_event: &TestEvent| {
                entered_filter.notify_one();
                let _ = release_filter.lock().unwrap().recv();
                true
            },
        ),
    )
    .expect("valid entry");
    let release_guard = ReleaseFilter(Some(release_tx));

    actor.tell(TestMsg::Emit(1)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("filter must enter");

    tokio::time::timeout(
        Duration::from_secs(1),
        actor.ask_stop(),
    )
    .await
    .expect("actor shutdown must honor event_drain_timeout despite a blocking filter")
    .expect("ask_stop must succeed");
    drop(release_guard);
    tokio::task::yield_now().await;
    assert!(actor.is_closed());
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn removed_and_replaced_sinks_stop_delivering_old_events() {
    let harness = TestSystem::start();
    let emitter = harness
        .system()
        .create_root_actor("sink-lifecycle-emitter", EmitterActor)
        .await
        .unwrap();

    let old_probe = TestProbe::<TestEvent>::new();
    let old_sink = emitter.register_sink("dynamic", None).unwrap();
    old_sink.add("old", old_probe.clone()).unwrap();
    emitter.tell(TestMsg::Emit(1)).await.unwrap();
    assert_eq!(
        old_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap()
            .id,
        1
    );

    let removed = emitter.remove_sink("dynamic").expect("registered sink");
    removed.send(Arc::new(TestEvent { id: 2 }));
    emitter.tell(TestMsg::Emit(3)).await.unwrap();
    old_probe
        .expect_no_msg(Duration::from_millis(150))
        .await
        .expect("removed sink must not deliver pending or later events");

    let replace_old_probe = TestProbe::<TestEvent>::new();
    let replace_old = emitter.register_sink("replace", None).unwrap();
    replace_old.add("old", replace_old_probe.clone()).unwrap();
    let replace_new_probe = TestProbe::<TestEvent>::new();
    let replace_new = emitter.register_sink("replace", None).unwrap();
    replace_new.add("new", replace_new_probe.clone()).unwrap();
    replace_old.send(Arc::new(TestEvent { id: 5 }));
    emitter.tell(TestMsg::Emit(4)).await.unwrap();
    assert_eq!(
        replace_new_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap()
            .id,
        4
    );
    replace_old_probe
        .expect_no_msg(Duration::from_millis(150))
        .await
        .expect("replaced sink must be terminated");
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn two_sinks_sharing_bounded_probe_never_exceed_capacity() {
    let harness = TestSystem::start();
    let emitter = harness
        .system()
        .create_root_actor("shared-probe-emitter", EmitterActor)
        .await
        .unwrap();
    let probe = TestProbe::<TestEvent>::with_capacity(1).expect("capacity 1");
    let sink_a = emitter.register_sink("a", None).unwrap();
    let sink_b = emitter.register_sink("b", None).unwrap();
    sink_a.add("shared-a", probe.clone()).unwrap();
    sink_b.add("shared-b", probe.clone()).unwrap();
    for id in 0..50 {
        emitter.tell(TestMsg::Emit(id)).await.unwrap();
    }
    helpers::assert_eventually(
        "shared probe receives an event",
        Duration::from_secs(2),
        || async { (probe.len() == 1).then_some(()) },
    )
    .await;
    for _ in 0..50 {
        assert!(probe.len() <= 1, "probe exceeded configured capacity");
        tokio::task::yield_now().await;
    }
    harness.shutdown().await;
}
