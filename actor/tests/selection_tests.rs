//! Tests for the named registry (`register_name`) and `ActorSelection`.

mod helpers;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorSelection, Error, Handler, Message,
    NotPersistentActor, Response, TestSystem,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use test_log::test;
use tokio::sync::Mutex;
use tracing::info_span;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum SelMsg {
    Ping,
    Count,
}

impl Message for SelMsg {}

#[derive(Debug, Clone, PartialEq)]
enum SelResp {
    Pong,
    Hits(u32),
}

impl Response for SelResp {}

#[derive(Clone)]
struct SelActor {
    hits: Arc<Mutex<u32>>,
}

impl NotPersistentActor for SelActor {}

#[async_trait]
impl Actor for SelActor {
    type Message = SelMsg;
    type Response = SelResp;
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SelActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for SelActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SelMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<SelResp, Error> {
        match msg {
            SelMsg::Ping => {
                *self.hits.lock().await += 1;
                Ok(SelResp::Pong)
            }
            SelMsg::Count => Ok(SelResp::Hits(*self.hits.lock().await)),
        }
    }
}

#[test(tokio::test)]
async fn test_register_resolve_unregister() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor(
            "a",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();

    // Unknown names resolve to nothing.
    let sel: ActorSelection = system.select_name("pagos");
    assert!(sel.resolve::<SelActor>().await.is_empty());

    system.register_name("pagos", actor_ref.path()).unwrap();
    let resolved = sel.resolve::<SelActor>().await;
    assert_eq!(resolved.len(), 1);

    // Re-registering the same name for the same incarnation is idempotent:
    // `pre_start` may run again after a supervised restart.
    system.register_name("pagos", actor_ref.path()).unwrap();

    // Registering the same name for another actor is still rejected.
    let other = system
        .create_root_actor(
            "other",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();
    assert!(system.register_name("pagos", other.path()).is_err());

    // Invalid names are rejected.
    assert!(
        system
            .register_name("no/slashes", actor_ref.path())
            .is_err()
    );
    assert!(system.register_name("", actor_ref.path()).is_err());
    assert!(
        system
            .register_name("x".repeat(300).as_str(), actor_ref.path())
            .is_err()
    );

    system.unregister_name("pagos");
    assert!(sel.resolve::<SelActor>().await.is_empty());

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_pattern_broadcast_and_ask() {
    let harness = TestSystem::start();
    let system = harness.system();

    for name in ["w-1", "w-2"] {
        system
            .create_root_actor(
                name,
                SelActor {
                    hits: Arc::new(Mutex::new(0)),
                },
            )
            .await
            .unwrap();
    }
    system
        .create_root_actor(
            "other",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();

    let sel = system.select_pattern("/user/w-*");
    assert_eq!(sel.resolve::<SelActor>().await.len(), 2);

    sel.tell::<SelActor>(SelMsg::Ping).await.unwrap();

    // Both workers saw exactly one ping; `other` saw none.
    for name in ["w-1", "w-2"] {
        let worker: ave_actors_actor::ActorRef<SelActor> = system
            .get_actor(&ActorPath::from(format!("/user/{name}").as_str()))
            .await
            .unwrap();
        assert_eq!(worker.ask(SelMsg::Count).await.unwrap(), SelResp::Hits(1));
    }
    let other: ave_actors_actor::ActorRef<SelActor> = system
        .get_actor(&ActorPath::from("/user/other"))
        .await
        .unwrap();
    assert_eq!(other.ask(SelMsg::Count).await.unwrap(), SelResp::Hits(0));

    // `ask` on a multi-match is ambiguous by design.
    let result = sel.ask::<SelActor>(SelMsg::Ping).await;
    assert!(
        matches!(result, Err(Error::Functional { .. })),
        "ambiguous ask must fail, got {result:?}"
    );

    // `ask` on an empty selection is NotFound.
    let empty = system.select_pattern("/user/nothing-*");
    assert!(matches!(
        empty.ask::<SelActor>(SelMsg::Ping).await,
        Err(Error::NotFound { .. })
    ));
    assert!(matches!(
        empty.tell::<SelActor>(SelMsg::Ping).await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_concurrent_register_name_has_single_winner() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_a = system
        .create_root_actor(
            "racer-a",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();
    let actor_b = system
        .create_root_actor(
            "racer-b",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();

    // Ten tasks racing the same name across two actors: every successful
    // registration must point at the same path (the name is never
    // duplicated or hijacked). Registrations for the same winning
    // incarnation are idempotent, so more than one can succeed.
    let mut set = tokio::task::JoinSet::new();
    for i in 0..10 {
        let system = system.clone();
        let path = if i % 2 == 0 {
            actor_a.path()
        } else {
            actor_b.path()
        };
        set.spawn(async move {
            system.register_name("race", path.clone()).map(|()| path)
        });
    }
    let mut winners = std::collections::HashSet::new();
    while let Some(outcome) = set.join_next().await {
        if let Ok(path) = outcome.expect("registration task panicked") {
            winners.insert(path);
        }
    }
    assert_eq!(
        winners.len(),
        1,
        "exactly one actor incarnation may own a name"
    );

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_dead_names_prune_and_reregister() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor(
            "ephemeral",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();
    system.register_name("temp", actor_ref.path()).unwrap();
    assert_eq!(
        system.select_name("temp").resolve::<SelActor>().await.len(),
        1
    );

    actor_ref.ask_stop().await.unwrap();

    // The dead entry prunes lazily on resolve (ask_stop already confirmed
    // termination, so no sleep is needed)...
    helpers::assert_eventually(
        "dead name prunes on resolve",
        std::time::Duration::from_secs(2),
        || async {
            if system
                .select_name("temp")
                .resolve::<SelActor>()
                .await
                .is_empty()
            {
                Some(())
            } else {
                None
            }
        },
    )
    .await;

    // ...so the name is free to re-register after a restart.
    let actor_ref2 = system
        .create_root_actor(
            "ephemeral",
            SelActor {
                hits: Arc::new(Mutex::new(0)),
            },
        )
        .await
        .unwrap();
    system.register_name("temp", actor_ref2.path()).unwrap();
    system
        .select_name("temp")
        .tell::<SelActor>(SelMsg::Ping)
        .await
        .unwrap();
    assert_eq!(
        actor_ref2.ask(SelMsg::Count).await.unwrap(),
        SelResp::Hits(1)
    );

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Partial fan-out is reported, not aborted at the first error
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TinyActor {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    blocks: Option<Arc<AtomicUsize>>,
}

impl NotPersistentActor for TinyActor {}

#[async_trait]
impl Actor for TinyActor {
    type Message = SelMsg;
    type Response = SelResp;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("TinyActor", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> ave_actors_actor::OverflowStrategy {
        ave_actors_actor::OverflowStrategy::Fail
    }
}

#[async_trait]
impl Handler<Self> for TinyActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SelMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<SelResp, Error> {
        if matches!(msg, SelMsg::Ping)
            && let Some(blocks) = &self.blocks
        {
            blocks.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            return Ok(SelResp::Pong);
        }
        Ok(SelResp::Hits(0))
    }
}

/// Same handler as [`TinyActor`], but `tell` waits for mailbox capacity
/// instead of failing immediately. This is what lets `tell_timeout` observe
/// an actual blocked destination rather than a fast `MailboxFull` rejection.
#[derive(Clone)]
struct BackpressureTinyActor {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    blocks: Option<Arc<AtomicUsize>>,
}

impl NotPersistentActor for BackpressureTinyActor {}

#[async_trait]
impl Actor for BackpressureTinyActor {
    type Message = SelMsg;
    type Response = SelResp;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BackpressureTinyActor", id = %id)
    }

    fn mailbox_capacity() -> usize {
        1
    }

    fn mailbox_overflow_strategy() -> ave_actors_actor::OverflowStrategy {
        ave_actors_actor::OverflowStrategy::Backpressure
    }
}

#[async_trait]
impl Handler<Self> for BackpressureTinyActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SelMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<SelResp, Error> {
        if matches!(msg, SelMsg::Ping)
            && let Some(blocks) = &self.blocks
        {
            blocks.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            return Ok(SelResp::Pong);
        }
        Ok(SelResp::Hits(0))
    }
}

#[test(tokio::test)]
async fn test_selection_tell_reports_partial_delivery() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    system
        .create_root_actor(
            "ok",
            TinyActor {
                entered: Arc::new(tokio::sync::Notify::new()),
                release: Arc::new(tokio::sync::Notify::new()),
                blocks: None,
            },
        )
        .await
        .unwrap();
    let blocks = Arc::new(AtomicUsize::new(0));
    let tiny = system
        .create_root_actor(
            "tiny",
            TinyActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                blocks: Some(Arc::clone(&blocks)),
            },
        )
        .await
        .unwrap();

    // Occupy the handler, then fill the single mailbox slot.
    tiny.tell(SelMsg::Ping).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("tiny handler must start");
    assert_eq!(blocks.load(Ordering::SeqCst), 1);
    tiny.tell(SelMsg::Ping).await.unwrap();

    let selection = system.select_pattern("/user/*");
    let result = selection.tell::<TinyActor>(SelMsg::Ping).await;
    match result {
        Err(Error::PartialDelivery { delivered, failed }) => {
            assert!(
                delivered.contains(&ActorPath::from("/user/ok")),
                "the healthy actor must have accepted the message"
            );
            assert_eq!(
                failed.len(),
                1,
                "the full mailbox must be reported as failed"
            );
            assert_eq!(failed[0].0, ActorPath::from("/user/tiny"));
        }
        other => panic!("expected PartialDelivery, got {other:?}"),
    }

    release.notify_one();
    helpers::assert_eventually(
        "second queued message must start",
        std::time::Duration::from_secs(2),
        || async { (blocks.load(Ordering::SeqCst) == 2).then_some(()) },
    )
    .await;
    release.notify_one();
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_selection_tell_timeout_fans_out_while_one_is_blocked() {
    let harness = TestSystem::start();
    let system = harness.system();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    for name in ["ok1", "ok2"] {
        system
            .create_root_actor(
                name,
                BackpressureTinyActor {
                    entered: Arc::new(tokio::sync::Notify::new()),
                    release: Arc::new(tokio::sync::Notify::new()),
                    blocks: None,
                },
            )
            .await
            .unwrap();
    }
    let blocks = Arc::new(AtomicUsize::new(0));
    let tiny = system
        .create_root_actor(
            "aaa_tiny",
            BackpressureTinyActor {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                blocks: Some(Arc::clone(&blocks)),
            },
        )
        .await
        .unwrap();
    tiny.tell(SelMsg::Ping).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("tiny handler must start");
    tiny.tell(SelMsg::Ping).await.unwrap();

    let selection = system.select_pattern("/user/*");
    let result = selection
        .tell_timeout::<BackpressureTinyActor>(
            SelMsg::Ping,
            std::time::Duration::from_millis(200),
        )
        .await;
    match result {
        Err(Error::PartialDelivery { delivered, failed }) => {
            assert_eq!(delivered.len(), 2);
            assert!(delivered.contains(&ActorPath::from("/user/ok1")));
            assert!(delivered.contains(&ActorPath::from("/user/ok2")));
            assert_eq!(failed.len(), 1);
            assert_eq!(failed[0].0, ActorPath::from("/user/aaa_tiny"));
            assert!(
                failed[0].1.contains("timed out"),
                "expected a timeout while the destination is blocked, got: {}",
                failed[0].1
            );
        }
        other => panic!("expected PartialDelivery, got {other:?}"),
    }

    release.notify_one();
    release.notify_one();
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Registering the same name in pre_start is idempotent across restart
// ---------------------------------------------------------------------------

use ave_actors_actor::{NoIntervalStrategy, Strategy, SupervisionStrategy};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Clone)]
struct NamedActor {
    attempts: Arc<AtomicUsize>,
    fail_first: Arc<AtomicBool>,
}

impl NotPersistentActor for NamedActor {}

#[async_trait]
impl Actor for NamedActor {
    type Message = SelMsg;
    type Response = SelResp;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("NamedActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::NoInterval(
            NoIntervalStrategy::new(1),
        ))
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        // The recommended pattern: register on every (re)start.
        ctx.system().register_name("orders", ctx.path().clone())?;
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_first.swap(false, Ordering::SeqCst) {
            return Err(Error::Functional {
                description: "first start fails".to_owned(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for NamedActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SelMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<SelResp, Error> {
        match msg {
            SelMsg::Ping => Ok(SelResp::Pong),
            SelMsg::Count => Ok(SelResp::Hits(0)),
        }
    }
}

#[test(tokio::test)]
async fn test_register_name_in_pre_start_survives_restart() {
    let harness = TestSystem::start();
    let system = harness.system();
    let attempts = Arc::new(AtomicUsize::new(0));
    let actor = system
        .create_root_actor(
            "named",
            NamedActor {
                attempts: Arc::clone(&attempts),
                fail_first: Arc::new(AtomicBool::new(true)),
            },
        )
        .await
        .expect("supervised restart must accept the idempotent name");

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let resolved = system.select_name("orders").resolve::<NamedActor>().await;
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].path(), actor.path());

    harness.shutdown().await;
}
