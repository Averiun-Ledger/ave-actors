#![cfg(feature = "prometheus")]

//! Integration tests for actor Prometheus metrics.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ActorSystem, ChildAction, Error,
    Handler, Message, NoIntervalStrategy, NotPersistentActor, OverflowStrategy,
    Response, Strategy, SupervisionStrategy,
};
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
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

fn metric_value(body: &str, metric: &str, labels: &[&str]) -> f64 {
    body.lines()
        .find_map(|line| {
            let matches_metric =
                line.strip_prefix(metric).is_some_and(|rest| {
                    rest.starts_with('{') || rest.starts_with("_total{")
                });
            if !matches_metric
                || !labels.iter().all(|label| line.contains(label))
            {
                return None;
            }
            line.rsplit_once(' ')
                .and_then(|(_, value)| value.parse::<f64>().ok())
        })
        .unwrap_or(0.0)
}

fn actor_active_value(body: &str, actor_type: &str) -> f64 {
    metric_value(
        body,
        "ave_actors_actor_active",
        &[&format!("actor_type=\"{actor_type}\"")],
    )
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

    fn detailed_metrics() -> bool {
        true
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
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_mailbox_full_total",
            &[&format!(
                "actor_type=\"{}\"",
                std::any::type_name::<FullActor>()
            )],
        ),
        49.0
    );
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_mailbox_full_detail_total",
            &["path=\"/user/full\""],
        ),
        49.0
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
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_failed_total",
            &[
                &format!(
                    "actor_type=\"{}\"",
                    std::any::type_name::<DoomedActor>()
                ),
                "phase=\"pre_start\"",
            ],
        ),
        1.0
    );
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_failed_detail_total",
            &["path=\"/user/doomed\"", "phase=\"pre_start\""],
        ),
        1.0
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
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_mailbox_dropped_total",
            &[
                &format!(
                    "actor_type=\"{}\"",
                    std::any::type_name::<DetailedDropActor>()
                ),
                "reason=\"overflow_drop\"",
            ],
        ),
        49.0
    );
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_mailbox_dropped_detail_total",
            &[
                "path=\"/user/detailed-dropper\"",
                "reason=\"overflow_drop\"",
            ],
        ),
        49.0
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

// ---------------------------------------------------------------------------
// Restart, drain, and active-gauge behavior
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ForcedMsg {
    Fault,
    Ping,
}

impl Message for ForcedMsg {}

#[derive(Clone)]
struct ForcedChild;

impl NotPersistentActor for ForcedChild {}

#[async_trait]
impl Actor for ForcedChild {
    type Message = ForcedMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for ForcedChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: ForcedMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(message, ForcedMsg::Fault)
            && let Ok(parent) = ctx.get_parent::<ForcedParent>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "forced restart fault".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct ForcedParent;

impl NotPersistentActor for ForcedParent {}

#[async_trait]
impl Actor for ForcedParent {
    type Message = ForcedMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ForcedParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("child", ForcedChild).await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ForcedParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: ForcedMsg,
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
async fn forced_restart_counts_as_forced_restart_metric() -> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let _parent = system
        .create_root_actor::<ForcedParent, _>("forced-parent", ForcedParent)
        .await?;
    let child: ActorRef<ForcedChild> = system
        .get_actor(&ActorPath::from("/user/forced-parent/child"))
        .await?;
    child.tell(ForcedMsg::Fault).await?;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if child.ask(ForcedMsg::Ping).await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("forced restart must keep the child responding");

    system.stop_system();
    join_runner(runner_handle).await?;
    let body = encode_registry(&registry);
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_restarted_total",
            &[
                &format!(
                    "actor_type=\"{}\"",
                    std::any::type_name::<ForcedChild>()
                ),
                "strategy=\"Forced\"",
            ],
        ),
        1.0,
        "forced restart must increment the restart counter: {body}"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum DrainPanicMsg {
    Block,
    Panic,
}

impl Message for DrainPanicMsg {
    fn is_critical(&self) -> bool {
        matches!(self, Self::Panic)
    }
}

#[derive(Clone)]
struct DrainPanicActor {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for DrainPanicActor {}

#[async_trait]
impl Actor for DrainPanicActor {
    type Message = DrainPanicMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn detailed_metrics() -> bool {
        true
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("DrainPanicActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for DrainPanicActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: DrainPanicMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match message {
            DrainPanicMsg::Block => {
                self.entered.notify_one();
                self.release.notified().await;
            }
            DrainPanicMsg::Panic => panic!("drained handler panic"),
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn drained_handler_panic_counts_once_and_answers_ask() -> Result<(), Error>
{
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let actor = system
        .create_root_actor::<DrainPanicActor, _>(
            "drain-panic",
            DrainPanicActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await?;
    actor.tell(DrainPanicMsg::Block).await?;
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("blocking handler must start");

    let mut ask = {
        let actor = actor.clone();
        tokio::spawn(async move { actor.ask(DrainPanicMsg::Panic).await })
    };
    tokio::task::yield_now().await;
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut ask)
            .await
            .is_err(),
        "critical ask must be queued while the actor is blocked"
    );
    actor.tell_stop().await;
    release.notify_one();
    let response = tokio::time::timeout(std::time::Duration::from_secs(2), ask)
        .await
        .expect("drain must finish")
        .expect("ask task must not panic")
        .expect_err("panicking handler must answer ask with an error");
    assert!(matches!(response, Error::FunctionalCritical { .. }));
    tokio::time::timeout(std::time::Duration::from_secs(2), actor.closed())
        .await
        .expect("actor must close after drain");

    system.stop_system();
    join_runner(runner_handle).await?;
    let body = encode_registry(&registry);
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_mailbox_dropped_total",
            &[
                &format!(
                    "actor_type=\"{}\"",
                    std::any::type_name::<DrainPanicActor>()
                ),
                "reason=\"drain_panic\"",
            ],
        ),
        1.0,
        "drain panic must be counted once: {body}"
    );
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_actor_mailbox_dropped_detail_total",
            &["path=\"/user/drain-panic\"", "reason=\"drain_panic\"",],
        ),
        1.0
    );
    Ok(())
}

#[test(tokio::test)]
async fn actor_active_drops_to_zero_when_runner_is_aborted() -> Result<(), Error>
{
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });
    let actor = system
        .create_root_actor::<PingActor, _>("abort-active", PingActor)
        .await?;
    actor.abort().await;

    system.stop_system();
    join_runner(runner_handle).await?;
    let body = encode_registry(&registry);
    assert_eq!(
        actor_active_value(&body, std::any::type_name::<PingActor>()),
        0.0,
        "aborted runner must decrement actor_active: {body}"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StopBlockMsg;

impl Message for StopBlockMsg {}

#[derive(Clone)]
struct StopBlockActor {
    entered: Arc<Notify>,
}

impl NotPersistentActor for StopBlockActor {}

#[async_trait]
impl Actor for StopBlockActor {
    type Message = StopBlockMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn stop_timeout() -> Option<std::time::Duration> {
        Some(std::time::Duration::from_millis(20))
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("StopBlockActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for StopBlockActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: StopBlockMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        std::future::pending::<()>().await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn actor_active_drops_to_zero_after_stop_timeout_abort()
-> Result<(), Error> {
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });
    let entered = Arc::new(Notify::new());
    let actor = system
        .create_root_actor::<StopBlockActor, _>(
            "stop-timeout-active",
            StopBlockActor {
                entered: Arc::clone(&entered),
            },
        )
        .await?;
    actor.tell(StopBlockMsg).await?;
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("blocked handler must start");

    system.stop_system();
    join_runner(runner_handle).await?;
    let body = encode_registry(&registry);
    assert_eq!(
        actor_active_value(&body, std::any::type_name::<StopBlockActor>()),
        0.0,
        "stop-timeout abort must decrement actor_active: {body}"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ActiveRestartMsg {
    Fault,
    Ping,
}

impl Message for ActiveRestartMsg {}

#[derive(Clone)]
struct ActiveRestartChild {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for ActiveRestartChild {}

#[async_trait]
impl Actor for ActiveRestartChild {
    type Message = ActiveRestartMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(1),
        ))
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ActiveRestartChild", id = %id)
    }

    async fn pre_restart(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ActiveRestartChild {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: ActiveRestartMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if matches!(message, ActiveRestartMsg::Fault)
            && let Ok(parent) = ctx.get_parent::<ActiveRestartParent>().await
        {
            let _ = parent
                .emit_fail(Error::Functional {
                    description: "active restart fault".to_owned(),
                })
                .await;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct ActiveRestartParent {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl NotPersistentActor for ActiveRestartParent {}

#[async_trait]
impl Actor for ActiveRestartParent {
    type Message = ActiveRestartMsg;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ActiveRestartParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child(
            "child",
            ActiveRestartChild {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
            },
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for ActiveRestartParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: ActiveRestartMsg,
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
async fn actor_active_stays_one_during_supervised_restart() -> Result<(), Error>
{
    let mut registry = Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let _parent = system
        .create_root_actor::<ActiveRestartParent, _>(
            "active-restart-parent",
            ActiveRestartParent {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        )
        .await?;
    let child: ActorRef<ActiveRestartChild> = system
        .get_actor(&ActorPath::from("/user/active-restart-parent/child"))
        .await?;
    let child_type = std::any::type_name::<ActiveRestartChild>();
    assert_eq!(
        actor_active_value(&encode_registry(&registry), child_type),
        1.0
    );

    child.tell(ActiveRestartMsg::Fault).await?;
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("child must enter pre_restart");
    assert_eq!(
        actor_active_value(&encode_registry(&registry), child_type),
        1.0,
        "active gauge must remain one while pre_restart is pending"
    );
    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if child.ask(ActiveRestartMsg::Ping).await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("child must resume after restart");
    assert_eq!(
        actor_active_value(&encode_registry(&registry), child_type),
        1.0,
        "active gauge must stay one across the successful restart"
    );

    system.stop_system();
    join_runner(runner_handle).await?;
    assert_eq!(
        actor_active_value(&encode_registry(&registry), child_type),
        0.0
    );
    Ok(())
}
