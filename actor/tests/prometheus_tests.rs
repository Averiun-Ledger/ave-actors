#![cfg(feature = "prometheus")]

//! Integration tests for actor Prometheus metrics.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorSystem, Error, Handler, Message,
    NotPersistentActor, OverflowStrategy, Response,
};
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use test_log::test;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::info_span;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Ping;

impl Message for Ping {}

#[derive(Clone)]
struct PingActor;

impl NotPersistentActor for PingActor {}

#[async_trait]
impl Actor for PingActor {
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
        info_span!("PingActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for PingActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: Ping,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

async fn join_runner(
    handle: tokio::task::JoinHandle<ave_actors_actor::ShutdownReason>,
) -> Result<(), Error> {
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .map_err(|_| Error::Functional {
            description: "runner timed out".to_owned(),
        })?
        .map_err(|_| Error::Functional {
            description: "runner panicked".to_owned(),
        })?;
    Ok(())
}

fn encode_registry(registry: &Registry) -> String {
    let mut body = String::new();
    prometheus_client::encoding::text::encode(&mut body, registry)
        .expect("prometheus registry should encode to text");
    body
}

#[test(tokio::test)]
async fn actor_metrics_are_registered_and_emitted() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let actor = system
        .create_root_actor::<PingActor, _>("pinger", PingActor)
        .await?;
    actor.tell(Ping).await?;

    system.stop_system();
    join_runner(runner_handle).await?;

    let body = encode_registry(&registry);
    assert!(body.contains("ave_actors_actor_messages_processed_total"));
    assert!(body.contains("PingActor"));
    assert!(
        body.contains("prometheus_tests::PingActor"),
        "metrics must use the full type name, not the last segment: {body}"
    );
    Ok(())
}

#[test(tokio::test)]
async fn actor_message_wait_seconds_metric_is_emitted() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let actor = system
        .create_root_actor::<PingActor, _>("waiter", PingActor)
        .await?;
    actor.tell(Ping).await?;

    system.stop_system();
    join_runner(runner_handle).await?;

    let body = encode_registry(&registry);
    assert!(
        body.contains("ave_actors_actor_message_wait_seconds"),
        "expected message wait metric in output: {body}"
    );
    Ok(())
}

#[derive(Debug, Clone)]
enum DropMsg {
    Block,
    Process,
}

impl Message for DropMsg {}

#[derive(Clone)]
struct DropActor {
    started: std::sync::Arc<Notify>,
    release: std::sync::Arc<Notify>,
}

impl NotPersistentActor for DropActor {}

#[async_trait]
impl Actor for DropActor {
    type Message = DropMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::DropNewest
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("DropActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for DropActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: DropMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, DropMsg::Block) {
            self.started.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn mailbox_drop_metric_is_emitted() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let started = std::sync::Arc::new(Notify::new());
    let release = std::sync::Arc::new(Notify::new());
    let actor = system
        .create_root_actor::<DropActor, _>(
            "dropper",
            DropActor {
                started: started.clone(),
                release: release.clone(),
            },
        )
        .await?;

    // Block the actor and wait until it has entered the handler.
    actor.tell(DropMsg::Block).await?;
    started.notified().await;

    // Flood the actor while it is blocked. With a capacity of one, only one
    // Process message can queue and the rest are dropped.
    for _ in 0..50 {
        let _ = actor.tell(DropMsg::Process).await;
    }

    // Release the actor so shutdown can complete.
    release.notify_one();

    system.stop_system();
    join_runner(runner_handle).await?;

    let body = encode_registry(&registry);
    assert!(
        body.contains("ave_actors_actor_mailbox_dropped_total"),
        "expected mailbox drop metric in output: {body}"
    );
    Ok(())
}

#[derive(Debug, Clone)]
enum FullMsg {
    Block,
    Process,
}

impl Message for FullMsg {}

#[derive(Clone)]
struct FullActor {
    started: std::sync::Arc<Notify>,
    release: std::sync::Arc<Notify>,
}

impl NotPersistentActor for FullActor {}

#[async_trait]
impl Actor for FullActor {
    type Message = FullMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::Fail
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FullActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for FullActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: FullMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, FullMsg::Block) {
            self.started.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn mailbox_full_metric_is_emitted() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let started = std::sync::Arc::new(Notify::new());
    let release = std::sync::Arc::new(Notify::new());
    let actor = system
        .create_root_actor::<FullActor, _>(
            "full",
            FullActor {
                started: started.clone(),
                release: release.clone(),
            },
        )
        .await?;

    // Block the actor and wait until it has entered the handler.
    actor.tell(FullMsg::Block).await?;
    started.notified().await;

    // Flood the actor while it is blocked. With a capacity of one and the
    // Fail strategy, the first message queues and the rest return
    // MailboxFull, incrementing the mailbox-full counter.
    for _ in 0..50 {
        let _ = actor.tell(FullMsg::Process).await;
    }

    // Release the actor so shutdown can complete.
    release.notify_one();

    system.stop_system();
    join_runner(runner_handle).await?;

    let body = encode_registry(&registry);
    assert!(
        body.contains("ave_actors_actor_mailbox_full_total"),
        "expected mailbox full metric in output: {body}"
    );
    Ok(())
}

#[derive(Clone)]
struct DoomedActor;

impl NotPersistentActor for DoomedActor {}

#[async_trait]
impl Actor for DoomedActor {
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
        info_span!("DoomedActor", id = %id)
    }

    fn detailed_metrics() -> bool {
        true
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Err(Error::FunctionalCritical {
            description: "doomed from the start".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for DoomedActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: Ping,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn detailed_metrics_add_path_series() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    // Failing pre_start with the default Stop strategy: the failure is
    // recorded and creation returns the error.
    let result = system.create_root_actor("doomed", DoomedActor).await;
    assert!(result.is_err());

    system.stop_system();
    join_runner(runner_handle).await?;

    let body = encode_registry(&registry);
    // Aggregate series keyed by scope, plus the opt-in per-actor detail.
    assert!(
        body.contains("ave_actors_actor_failed_total"),
        "expected aggregate failures: {body}"
    );
    assert!(
        body.contains("ave_actors_actor_failed_detail_total"),
        "expected detail failures: {body}"
    );
    assert!(
        body.contains("/user/doomed"),
        "expected doomed path in detail series: {body}"
    );
    Ok(())
}

#[derive(Clone)]
struct DetailedDropActor {
    started: std::sync::Arc<Notify>,
    release: std::sync::Arc<Notify>,
}

impl NotPersistentActor for DetailedDropActor {}

#[async_trait]
impl Actor for DetailedDropActor {
    type Message = DropMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> OverflowStrategy {
        OverflowStrategy::DropNewest
    }

    fn detailed_metrics() -> bool {
        true
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("DetailedDropActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for DetailedDropActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: DropMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(msg, DropMsg::Block) {
            self.started.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn mailbox_detail_metric_is_emitted_when_opted_in() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let started = std::sync::Arc::new(Notify::new());
    let release = std::sync::Arc::new(Notify::new());
    let actor = system
        .create_root_actor::<DetailedDropActor, _>(
            "detailed-dropper",
            DetailedDropActor {
                started: started.clone(),
                release: release.clone(),
            },
        )
        .await?;

    actor.tell(DropMsg::Block).await?;
    started.notified().await;
    for _ in 0..50 {
        let _ = actor.tell(DropMsg::Process).await;
    }
    release.notify_one();

    system.stop_system();
    join_runner(runner_handle).await?;

    let body = encode_registry(&registry);
    assert!(
        body.contains("ave_actors_actor_mailbox_dropped_total"),
        "expected aggregate drops: {body}"
    );
    assert!(
        body.contains("ave_actors_actor_mailbox_dropped_detail_total"),
        "expected opt-in detail drops: {body}"
    );
    assert!(
        body.contains("/user/detailed-dropper"),
        "expected dropper path in detail series: {body}"
    );
    Ok(())
}

static CRITICAL_PROBES: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone)]
enum CriticalProbeMsg {
    Counted,
    Panicking,
    Ping,
}

impl Message for CriticalProbeMsg {
    fn is_critical(&self) -> bool {
        match self {
            Self::Counted => {
                CRITICAL_PROBES.fetch_add(1, Ordering::SeqCst);
                false
            }
            Self::Panicking => {
                CRITICAL_PROBES.fetch_add(1, Ordering::SeqCst);
                panic!("is_critical inspection panic");
            }
            Self::Ping => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CriticalProbeResponse;

impl Response for CriticalProbeResponse {}

struct CriticalProbeActor;

impl NotPersistentActor for CriticalProbeActor {}

#[async_trait]
impl Actor for CriticalProbeActor {
    type Message = CriticalProbeMsg;
    type Response = CriticalProbeResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CriticalProbeActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for CriticalProbeActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: CriticalProbeMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<CriticalProbeResponse, Error> {
        Ok(CriticalProbeResponse)
    }
}

#[test(tokio::test)]
async fn is_critical_runs_only_when_message_metrics_are_installed()
-> Result<(), Error> {
    // Without a registry, `message_metrics` is None: handle_envelope must not
    // invoke user is_critical code.
    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let handle = tokio::spawn(async move { runner.run().await });
    let actor = system
        .create_root_actor::<CriticalProbeActor, _>(
            "critical-off",
            CriticalProbeActor,
        )
        .await?;
    CRITICAL_PROBES.store(0, Ordering::SeqCst);
    actor.tell(CriticalProbeMsg::Counted).await?;
    assert_eq!(
        actor.ask(CriticalProbeMsg::Ping).await?,
        CriticalProbeResponse
    );
    assert_eq!(
        CRITICAL_PROBES.load(Ordering::SeqCst),
        0,
        "is_critical must not be probed without message metrics"
    );
    system.stop_system();
    join_runner(handle).await?;
    assert_eq!(CRITICAL_PROBES.load(Ordering::SeqCst), 0);

    // With a registry the probe runs once per message; a panic is contained
    // and logged without affecting delivery.
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let handle = tokio::spawn(async move { runner.run().await });
    let actor = system
        .create_root_actor::<CriticalProbeActor, _>(
            "critical-on",
            CriticalProbeActor,
        )
        .await?;
    CRITICAL_PROBES.store(0, Ordering::SeqCst);
    actor.tell(CriticalProbeMsg::Counted).await?;
    assert_eq!(
        actor.ask(CriticalProbeMsg::Ping).await?,
        CriticalProbeResponse
    );
    assert_eq!(
        CRITICAL_PROBES.load(Ordering::SeqCst),
        1,
        "with metrics installed is_critical runs once"
    );
    actor.tell(CriticalProbeMsg::Panicking).await?;
    assert_eq!(
        actor.ask(CriticalProbeMsg::Ping).await?,
        CriticalProbeResponse,
        "a panicking is_critical must not kill the actor"
    );
    assert_eq!(CRITICAL_PROBES.load(Ordering::SeqCst), 2);
    system.stop_system();
    join_runner(handle).await?;
    let body = encode_registry(&registry);
    assert!(body.contains("ave_actors_actor_messages_processed_total"));
    Ok(())
}
