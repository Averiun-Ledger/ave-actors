//! Router tests: distribution strategies, membership, pool mode,
//! and fault recovery. Workers are [`TestProbe`]s wherever the test
//! only observes delivery.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, Error, Event, Handler, Message,
    NotPersistentActor, ProbeActor, Response, Router, RouterMsg,
    RouterResponse, RoutingStrategy, TestProbe, TestSystem,
};
use serde::{Deserialize, Serialize};
use test_log::test;
use tracing::info_span;

mod helpers;

// ---------------------------------------------------------------------------
// Messages and workers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Ping(u64);

impl Message for Ping {}

impl Event for Ping {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct EchoReq(u64);

impl Message for EchoReq {}

#[derive(Debug, Clone, PartialEq)]
struct EchoResp(u64);

impl Response for EchoResp {}

#[derive(Debug, Clone)]
struct EchoWorker;

impl NotPersistentActor for EchoWorker {}

#[async_trait]
impl Actor for EchoWorker {
    type Message = EchoReq;
    type Response = EchoResp;
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("EchoWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for EchoWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: EchoReq,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<EchoResp, Error> {
        Ok(EchoResp(msg.0))
    }
}

#[derive(Debug, Clone)]
struct CountingWorker {
    hits: Arc<AtomicU64>,
}

impl NotPersistentActor for CountingWorker {}

#[async_trait]
impl Actor for CountingWorker {
    type Message = Ping;
    type Response = ();
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CountingWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CountingWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: Ping,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum FailMsg {
    Work,
    Fail,
}

impl Message for FailMsg {}

#[derive(Debug, Clone)]
struct FailWorker;

impl NotPersistentActor for FailWorker {}

#[async_trait]
impl Actor for FailWorker {
    type Message = FailMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FailWorker", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for FailWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FailMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            FailMsg::Work => Ok(()),
            FailMsg::Fail => {
                // A plain `Err` only answers the ask; it does not change
                // lifecycle. Escalate a real fault so the router's
                // `on_child_fault` restarts this worker.
                if let Ok(parent) = ctx.get_parent::<Router<FailWorker>>().await
                {
                    let _ = parent
                        .emit_fail(Error::Functional {
                            description: "intentional failure".to_owned(),
                        })
                        .await;
                }
                Err(Error::Functional {
                    description: "intentional failure".to_owned(),
                })
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

type ProbeRouter = Router<ProbeActor<Ping>>;
type ProbeRouterRef = ActorRef<ProbeRouter>;

/// Spawns one probe actor per name and a router over them.
async fn probe_router(
    harness: &TestSystem,
    router_name: &str,
    worker_names: &[&str],
    strategy: RoutingStrategy,
) -> (Vec<TestProbe<Ping>>, ProbeRouterRef) {
    let system = harness.system();
    let mut probes = Vec::new();
    let mut refs = Vec::new();
    for name in worker_names {
        let probe = TestProbe::new();
        let probe_ref = probe.spawn(system, name).await.unwrap();
        probes.push(probe);
        refs.push(probe_ref);
    }
    let router_ref = system
        .create_root_actor(router_name, Router::new(refs, strategy))
        .await
        .unwrap();
    (probes, router_ref)
}

fn count(response: RouterResponse<ProbeActor<Ping>>) -> usize {
    match response {
        RouterResponse::Count(n) => n,
        other => panic!("expected Count, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test(tokio::test)]
async fn test_round_robin_splits_evenly() {
    let harness = TestSystem::start();
    let (probes, router) = probe_router(
        &harness,
        "router",
        &["w0", "w1", "w2"],
        RoutingStrategy::RoundRobin,
    )
    .await;

    for i in 0..9 {
        router.tell(RouterMsg::Route(Ping(i))).await.unwrap();
    }
    for (worker, probe) in probes.iter().enumerate() {
        let got = probe.expect_count(3, Duration::from_secs(2)).await.unwrap();
        assert_eq!(got.len(), 3, "worker {worker} must get 3 messages");
    }

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_random_spreads_load() {
    let harness = TestSystem::start();
    let (probes, router) = probe_router(
        &harness,
        "router",
        &["w0", "w1", "w2"],
        RoutingStrategy::Random,
    )
    .await;

    for i in 0..300 {
        router.tell(RouterMsg::Route(Ping(i))).await.unwrap();
    }
    // 300 uniform draws over 3 workers: each gets ~100; anything below
    // 50 would be a six-sigma event, so this is not flaky.
    for (worker, probe) in probes.iter().enumerate() {
        let got = probe
            .expect_count(50, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(
            got.len() >= 50,
            "worker {worker} starved under random routing"
        );
    }

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_broadcast_reaches_all_workers() {
    let harness = TestSystem::start();
    let (probes, router) = probe_router(
        &harness,
        "router",
        &["w0", "w1", "w2"],
        RoutingStrategy::Broadcast,
    )
    .await;

    for i in 0..2 {
        router.tell(RouterMsg::Route(Ping(i))).await.unwrap();
    }
    for probe in &probes {
        let got = probe.expect_count(2, Duration::from_secs(2)).await.unwrap();
        assert_eq!(got, vec![Ping(0), Ping(1)]);
    }

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_ask_returns_worker_response() {
    let harness = TestSystem::start();
    let system = harness.system();
    let echo = system.create_root_actor("echo", EchoWorker).await.unwrap();
    let router = system
        .create_root_actor(
            "router",
            Router::new(vec![echo], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();

    let response = router.ask(RouterMsg::Route(EchoReq(41))).await.unwrap();
    match response {
        RouterResponse::Routed(EchoResp(value)) => assert_eq!(value, 41),
        other => panic!("expected Routed response, got {other:?}"),
    }

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_empty_router_errors() {
    let harness = TestSystem::start();
    let router =
        Router::<ProbeActor<Ping>>::new(vec![], RoutingStrategy::RoundRobin);
    assert_eq!(router.len(), 0);
    assert!(router.is_empty());
    assert!(format!("{router:?}").contains("Router"));
    let router = harness
        .system()
        .create_root_actor("router", router)
        .await
        .unwrap();

    let err = router.ask(RouterMsg::Route(Ping(1))).await.unwrap_err();
    assert!(
        matches!(err, Error::Functional { .. }),
        "empty router must fail loudly, got {err:?}"
    );
    let err = router
        .ask(RouterMsg::RouteAsync(Ping(2)))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Functional { .. }),
        "empty async router must fail loudly, got {err:?}"
    );

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_router_new_deduplicates_same_incarnation() {
    let harness = TestSystem::start();
    let probe = TestProbe::<Ping>::new();
    let worker = probe.spawn(harness.system(), "dedup-worker").await.unwrap();
    let deduped =
        Router::new(vec![worker.clone(), worker], RoutingStrategy::Broadcast);
    assert_eq!(deduped.len(), 1);
    assert!(!deduped.is_empty());
    let router = harness
        .system()
        .create_root_actor("dedup-router", deduped)
        .await
        .unwrap();

    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    assert!(matches!(response, RouterResponse::Count(1)));

    router.tell(RouterMsg::RouteTell(Ping(1))).await.unwrap();
    probe.expect_count(1, Duration::from_secs(2)).await.unwrap();

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_broadcast_route_async_returns_response() {
    let harness = TestSystem::start();
    let system = harness.system();
    let first = system
        .create_root_actor("async-broadcast-0", EchoWorker)
        .await
        .unwrap();
    let second = system
        .create_root_actor("async-broadcast-1", EchoWorker)
        .await
        .unwrap();
    let router = system
        .create_root_actor(
            "async-broadcast-router",
            Router::new(vec![first, second], RoutingStrategy::Broadcast),
        )
        .await
        .unwrap();

    let receiver =
        match router.ask(RouterMsg::RouteAsync(EchoReq(7))).await.unwrap() {
            RouterResponse::RoutedAsync(receiver) => receiver,
            other => panic!("expected RoutedAsync, got {other:?}"),
        };
    let response = tokio::time::timeout(Duration::from_secs(2), receiver)
        .await
        .expect("broadcast response must not hang")
        .expect("response channel must stay open")
        .expect("worker must answer");
    assert_eq!(response, EchoResp(7));

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_membership_add_remove_count() {
    let harness = TestSystem::start();
    let (probes, router) = probe_router(
        &harness,
        "router",
        &["w0", "w1"],
        RoutingStrategy::RoundRobin,
    )
    .await;

    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    assert_eq!(count(response), 2);

    // Re-adding a live worker is a no-op (no double delivery).
    let extra = TestProbe::new();
    let extra_ref = extra.spawn(harness.system(), "w2").await.unwrap();
    let response = router
        .ask(RouterMsg::AddWorker(extra_ref.clone()))
        .await
        .unwrap();
    assert!(matches!(response, RouterResponse::Updated));
    let response = router.ask(RouterMsg::AddWorker(extra_ref)).await.unwrap();
    assert!(matches!(response, RouterResponse::Updated));
    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    assert_eq!(count(response), 3);

    router
        .tell(RouterMsg::RemoveWorker(ActorPath::from("/user/w0")))
        .await
        .unwrap();
    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    assert_eq!(count(response), 2);

    // Removing an absent path is a no-op.
    router
        .tell(RouterMsg::RemoveWorker(ActorPath::from("/user/ghost")))
        .await
        .unwrap();
    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    assert_eq!(count(response), 2);

    // The removed worker gets nothing more.
    for i in 0..4 {
        router.tell(RouterMsg::Route(Ping(i))).await.unwrap();
    }
    probes[0]
        .expect_no_msg(Duration::from_millis(200))
        .await
        .unwrap();
    let _ = &probes;

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_removed_pooled_worker_is_not_respawned() {
    let harness = TestSystem::start();
    let hits = Arc::new(AtomicU64::new(0));
    let factory_hits = Arc::clone(&hits);
    let factory: Arc<dyn Fn() -> CountingWorker + Send + Sync> =
        Arc::new(move || CountingWorker {
            hits: Arc::clone(&factory_hits),
        });
    let router = harness
        .system()
        .create_root_actor(
            "pool_router",
            Router::pooled_with(vec![factory], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();
    let worker_path = ActorPath::from("/user/pool_router/pool-0");
    let worker: ActorRef<CountingWorker> =
        harness.system().get_actor(&worker_path).await.unwrap();

    router
        .tell(RouterMsg::RemoveWorker(worker_path.clone()))
        .await
        .unwrap();
    worker.ask_stop().await.unwrap();
    // A notification queued before removal must not resurrect the worker.
    router
        .tell(RouterMsg::WorkerStopped(worker_path))
        .await
        .unwrap();

    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    assert!(
        matches!(response, RouterResponse::Count(0)),
        "removed pooled worker must not be respawned: {response:?}"
    );

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_set_strategy_switches_routing() {
    let harness = TestSystem::start();
    let (probes, router) = probe_router(
        &harness,
        "router",
        &["w0", "w1", "w2"],
        RoutingStrategy::RoundRobin,
    )
    .await;

    let response = router
        .ask(RouterMsg::SetStrategy(RoutingStrategy::Broadcast))
        .await
        .unwrap();
    assert!(matches!(response, RouterResponse::Updated));

    router.tell(RouterMsg::Route(Ping(7))).await.unwrap();
    for probe in &probes {
        let got = probe.expect_msg(Duration::from_secs(2)).await.unwrap();
        assert_eq!(got, Ping(7));
    }

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_pooled_spawns_children() {
    let harness = TestSystem::start();
    let system = harness.system();
    let hits = Arc::new(AtomicU64::new(0));
    let router = system
        .create_root_actor(
            "pool",
            Router::pooled(
                vec![
                    CountingWorker {
                        hits: Arc::clone(&hits),
                    },
                    CountingWorker {
                        hits: Arc::clone(&hits),
                    },
                ],
                RoutingStrategy::RoundRobin,
            ),
        )
        .await
        .unwrap();

    let response = router.ask(RouterMsg::WorkerCount).await.unwrap();
    match response {
        RouterResponse::Count(2) => {}
        other => panic!("pool must spawn 2 children, got {other:?}"),
    }

    for i in 0..10 {
        router.tell(RouterMsg::Route(Ping(i))).await.unwrap();
    }
    helpers::assert_eventually(
        "pooled workers process every message",
        Duration::from_secs(2),
        || async { (hits.load(Ordering::Relaxed) == 10).then_some(()) },
    )
    .await;

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_faulted_pool_child_restarts() {
    let harness = TestSystem::start();
    let system = harness.system();
    let router = system
        .create_root_actor(
            "pool",
            Router::pooled(vec![FailWorker], RoutingStrategy::RoundRobin),
        )
        .await
        .unwrap();

    // Fail the only worker: the ask reports the worker error...
    let err = router
        .ask(RouterMsg::Route(FailMsg::Fail))
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Functional { .. }),
        "worker failure must surface, got {err:?}"
    );

    // ...but the router restarts it, so the pool keeps serving.
    helpers::assert_eventually(
        "faulted pool child restarts",
        Duration::from_secs(5),
        || async {
            let ask = router.ask(RouterMsg::Route(FailMsg::Work)).await;
            ask.ok().and_then(|response| match response {
                RouterResponse::Routed(()) => Some(()),
                _ => None,
            })
        },
    )
    .await;

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Broadcast completes every enqueue before racing responses
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
enum BroadcastMsg {
    Block,
    Ping(u64),
}

impl Message for BroadcastMsg {}

#[derive(Clone)]
struct BlockWorker {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    seen: Arc<tokio::sync::Mutex<Vec<u64>>>,
    blocks: Arc<AtomicUsize>,
    ping_signal: Option<Arc<tokio::sync::Notify>>,
}

impl NotPersistentActor for BlockWorker {}

#[async_trait]
impl Actor for BlockWorker {
    type Message = BroadcastMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BlockWorker", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }
}

#[async_trait]
impl Handler<Self> for BlockWorker {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: BroadcastMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match msg {
            BroadcastMsg::Block => {
                self.blocks.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_one();
                self.release.notified().await;
            }
            BroadcastMsg::Ping(id) => {
                self.seen.lock().await.push(id);
                if let Some(signal) = &self.ping_signal {
                    signal.notify_one();
                }
            }
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn test_broadcast_waits_for_all_enqueues() {
    let harness = TestSystem::start();
    let system = harness.system();
    let fast_seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let slow_seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let fast_release = Arc::new(tokio::sync::Notify::new());
    fast_release.notify_one();
    let fast_ping = Arc::new(tokio::sync::Notify::new());
    let slow_blocks = Arc::new(AtomicUsize::new(0));

    let fast = system
        .create_root_actor(
            "fast",
            BlockWorker {
                entered: Arc::new(tokio::sync::Notify::new()),
                release: fast_release,
                seen: Arc::clone(&fast_seen),
                blocks: Arc::new(AtomicUsize::new(0)),
                ping_signal: Some(Arc::clone(&fast_ping)),
            },
        )
        .await
        .unwrap();
    let slow = system
        .create_root_actor(
            "slow",
            BlockWorker {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                seen: Arc::clone(&slow_seen),
                blocks: Arc::clone(&slow_blocks),
                ping_signal: None,
            },
        )
        .await
        .unwrap();

    // Occupy the slow handler and fill its single mailbox slot.
    slow.tell(BroadcastMsg::Block).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("slow worker must start");
    assert_eq!(slow_blocks.load(Ordering::SeqCst), 1);
    slow.tell(BroadcastMsg::Block).await.unwrap();

    let router = system
        .create_root_actor(
            "broadcast",
            Router::new(vec![fast, slow], RoutingStrategy::Broadcast),
        )
        .await
        .unwrap();

    let ask = {
        let router = router.clone();
        tokio::spawn(async move {
            router.ask(RouterMsg::Route(BroadcastMsg::Ping(7))).await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), fast_ping.notified())
        .await
        .expect("fast worker must process the broadcast");
    assert!(
        !ask.is_finished(),
        "broadcast must wait for the slow enqueue instead of returning \
         after the fast response"
    );

    release.notify_one();
    helpers::assert_eventually(
        "second blocked message must start",
        Duration::from_secs(2),
        || async { (slow_blocks.load(Ordering::SeqCst) == 2).then_some(()) },
    )
    .await;
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if !slow_seen.lock().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("slow worker must eventually process the broadcast");

    let response = tokio::time::timeout(Duration::from_secs(2), ask)
        .await
        .expect("broadcast ask must finish")
        .expect("broadcast task");
    assert!(response.is_ok());
    assert_eq!(*fast_seen.lock().await, vec![7]);
    assert_eq!(*slow_seen.lock().await, vec![7]);

    harness.shutdown().await;
}

#[test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn fanout_is_not_head_of_line_blocked_by_full_worker() {
    let harness = TestSystem::start();
    let system = harness.system();
    let fast_seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let slow_seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let fast_release = Arc::new(tokio::sync::Notify::new());
    fast_release.notify_one();
    let fast = system
        .create_root_actor(
            "fanout-fast",
            BlockWorker {
                entered: Arc::new(tokio::sync::Notify::new()),
                release: fast_release,
                seen: Arc::clone(&fast_seen),
                blocks: Arc::new(AtomicUsize::new(0)),
                ping_signal: None,
            },
        )
        .await
        .unwrap();
    let slow = system
        .create_root_actor(
            "fanout-slow",
            BlockWorker {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                seen: Arc::clone(&slow_seen),
                blocks: Arc::new(AtomicUsize::new(0)),
                ping_signal: None,
            },
        )
        .await
        .unwrap();

    // Block the slow handler and fill its single mailbox slot with a Ping.
    slow.tell(BroadcastMsg::Block).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("slow worker entered block");
    slow.tell(BroadcastMsg::Ping(999)).await.unwrap();

    let router = system
        .create_root_actor(
            "fanout-router",
            Router::new(vec![fast, slow], RoutingStrategy::Broadcast)
                .with_enqueue_timeout(Duration::from_millis(120))
                .expect("valid timeout"),
        )
        .await
        .unwrap();

    async fn wait_seen(seen: &Arc<tokio::sync::Mutex<Vec<u64>>>, value: u64) {
        tokio::time::timeout(Duration::from_millis(500), async {
            while !seen.lock().await.contains(&value) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("healthy worker must receive the fanout promptly");
    }

    // Broadcast ask: healthy worker receives while the slow enqueue times out.
    let ask = {
        let router = router.clone();
        tokio::spawn(async move {
            router.ask(RouterMsg::Route(BroadcastMsg::Ping(7))).await
        })
    };
    wait_seen(&fast_seen, 7).await;
    let response = tokio::time::timeout(Duration::from_secs(1), ask)
        .await
        .expect("broadcast must finish after bounded enqueue timeout")
        .expect("ask task")
        .expect("healthy broadcast response");
    assert!(matches!(response, RouterResponse::Routed(())));

    // RouteAsync in broadcast mode.
    let receiver = match router
        .ask(RouterMsg::RouteAsync(BroadcastMsg::Ping(8)))
        .await
        .unwrap()
    {
        RouterResponse::RoutedAsync(receiver) => receiver,
        _ => panic!("expected RoutedAsync"),
    };
    wait_seen(&fast_seen, 8).await;
    tokio::time::timeout(Duration::from_secs(1), receiver)
        .await
        .expect("async broadcast must finish")
        .expect("response channel")
        .expect("healthy async response");

    // RouteTell fanout.
    router
        .tell(RouterMsg::RouteTell(BroadcastMsg::Ping(9)))
        .await
        .unwrap();
    wait_seen(&fast_seen, 9).await;

    release.notify_one();
    // Let the queued Ping and release drain before shutdown.
    helpers::assert_eventually(
        "slow worker processes queued ping",
        Duration::from_secs(2),
        || async { slow_seen.lock().await.contains(&999).then_some(()) },
    )
    .await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn broadcast_with_only_closed_workers_reports_partial_delivery() {
    let harness = TestSystem::start();
    let system = harness.system();
    let first_probe = TestProbe::<Ping>::new();
    let first = first_probe.spawn(system, "closed-0").await.unwrap();
    let second_probe = TestProbe::<Ping>::new();
    let second = second_probe.spawn(system, "closed-1").await.unwrap();
    let paths = [first.path(), second.path()];
    first.ask_stop().await.unwrap();
    second.ask_stop().await.unwrap();
    let router = system
        .create_root_actor(
            "closed-router",
            Router::new(vec![second, first], RoutingStrategy::Broadcast),
        )
        .await
        .unwrap();
    let error = router
        .ask(RouterMsg::Route(Ping(1)))
        .await
        .expect_err("closed workers must fail broadcast");
    match error {
        Error::PartialDelivery { delivered, failed } => {
            assert!(delivered.is_empty(), "no worker accepted the message");
            let failed_paths: Vec<_> =
                failed.iter().map(|(path, _)| path.clone()).collect();
            let mut sorted = failed_paths.clone();
            sorted.sort();
            assert_eq!(failed_paths, sorted, "failed paths must be ordered");
            assert_eq!(failed_paths.len(), 2);
            assert!(paths.iter().all(|p| failed_paths.contains(p)));
        }
        other => panic!("expected PartialDelivery, got {other:?}"),
    }
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn router_membership_churn_remains_responsive() {
    let harness = TestSystem::start();
    let (probes, router) = probe_router(
        &harness,
        "churn-router",
        &["churn-0"],
        RoutingStrategy::RoundRobin,
    )
    .await;
    let worker = probes[0].clone();
    let _ = worker;
    let path = ActorPath::from("/user/churn-0");
    let worker_ref: ActorRef<ProbeActor<Ping>> =
        harness.system().get_actor(&path).await.unwrap();
    for _ in 0..1_000 {
        router
            .tell(RouterMsg::RemoveWorker(path.clone()))
            .await
            .unwrap();
        router
            .tell(RouterMsg::AddWorker(worker_ref.clone()))
            .await
            .unwrap();
    }
    assert!(matches!(
        router.ask(RouterMsg::WorkerCount).await.unwrap(),
        RouterResponse::Count(1)
    ));
    router.tell(RouterMsg::Route(Ping(77))).await.unwrap();
    let got = probes[0].expect_msg(Duration::from_secs(2)).await.unwrap();
    assert_eq!(got, Ping(77));
    harness.shutdown().await;
}
