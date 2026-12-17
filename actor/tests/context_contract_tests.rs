//! Contract tests for parent references, context-managed sinks and explicit
//! stop confirmation.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, Error, Event, Handler, Message,
    NotPersistentActor, Response, TestProbe, TestSystem,
};
use serde::{Deserialize, Serialize};
use test_log::test;
use tokio::sync::oneshot;
use tracing::info_span;

// ---------------------------------------------------------------------------
// ParentRef / typed parent lookup
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ParentMessage {
    Note(u32),
    Echo(u32),
    GetNotes,
    LookupChild(String),
}

impl Message for ParentMessage {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParentResponse {
    Done,
    Echo(u32),
    Notes(Vec<u32>),
    Lookup(String),
}

impl Response for ParentResponse {}

#[derive(Clone)]
struct ParentActor {
    notes: Arc<Mutex<Vec<u32>>>,
}

impl NotPersistentActor for ParentActor {}

#[async_trait]
impl Actor for ParentActor {
    type Message = ParentMessage;
    type Response = ParentResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ParentRefContractActor", id = %id)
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
impl Handler<Self> for ParentActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: ParentMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ParentResponse, Error> {
        match message {
            ParentMessage::Note(value) => {
                self.notes.lock().unwrap().push(value);
                Ok(ParentResponse::Done)
            }
            ParentMessage::Echo(value) => Ok(ParentResponse::Echo(value + 1)),
            ParentMessage::GetNotes => {
                let notes = self.notes.lock().unwrap().clone();
                Ok(ParentResponse::Notes(notes))
            }
            ParentMessage::LookupChild(name) => {
                let outcome = match ctx.get_child::<ChildActor>(&name).await {
                    Ok(_) => "found",
                    Err(Error::InvalidConfiguration { .. }) => "invalid",
                    Err(Error::NotFound { .. }) => "not_found",
                    Err(other) => return Err(other),
                };
                Ok(ParentResponse::Lookup(outcome.to_owned()))
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum ChildMessage {
    TellParent(u32),
    AskParent(u32),
    AskTimeoutParent(u32),
    WrongParentType,
    InstanceIdentity,
}

impl Message for ChildMessage {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ChildResponse {
    Done,
    Value(u32),
    WrongParentRejected(bool),
    Instance { value: u64, rendered: String },
}

impl Response for ChildResponse {}

#[derive(Clone)]
struct ChildActor;

impl NotPersistentActor for ChildActor {}

#[async_trait]
impl Actor for ChildActor {
    type Message = ChildMessage;
    type Response = ChildResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ParentRefContractChild", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for ChildActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: ChildMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ChildResponse, Error> {
        match message {
            ChildMessage::TellParent(value) => {
                let parent = ctx.get_parent::<ParentActor>().await?;
                let cloned = parent.clone();
                cloned.tell(ParentMessage::Note(value)).await?;
                Ok(ChildResponse::Done)
            }
            ChildMessage::AskParent(value) => {
                let response = ctx
                    .get_parent::<ParentActor>()
                    .await?
                    .ask(ParentMessage::Echo(value))
                    .await?;
                match response {
                    ParentResponse::Echo(value) => {
                        Ok(ChildResponse::Value(value))
                    }
                    other => Err(Error::Functional {
                        description: format!(
                            "unexpected parent response: {other:?}"
                        ),
                    }),
                }
            }
            ChildMessage::AskTimeoutParent(value) => {
                let response = ctx
                    .get_parent::<ParentActor>()
                    .await?
                    .ask_timeout(
                        ParentMessage::Echo(value),
                        Duration::from_secs(1),
                    )
                    .await?;
                match response {
                    ParentResponse::Echo(value) => {
                        Ok(ChildResponse::Value(value))
                    }
                    other => Err(Error::Functional {
                        description: format!(
                            "unexpected parent response: {other:?}"
                        ),
                    }),
                }
            }
            ChildMessage::WrongParentType => {
                let rejected = matches!(
                    ctx.get_parent::<UnrelatedActor>().await,
                    Err(Error::NotFound { .. })
                );
                Ok(ChildResponse::WrongParentRejected(rejected))
            }
            ChildMessage::InstanceIdentity => {
                let id = ctx.instance_id();
                Ok(ChildResponse::Instance {
                    value: id.get(),
                    rendered: id.to_string(),
                })
            }
        }
    }
}

struct UnrelatedActor;

impl NotPersistentActor for UnrelatedActor {}

#[async_trait]
impl Actor for UnrelatedActor {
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
        info_span!("UnrelatedActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for UnrelatedActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn parent_ref_tell_ask_timeout_clone_and_type_check() {
    let harness = TestSystem::start();
    let system = harness.system();
    let notes = Arc::new(Mutex::new(Vec::new()));
    let parent = system
        .create_root_actor(
            "context-parent",
            ParentActor {
                notes: Arc::clone(&notes),
            },
        )
        .await
        .expect("parent starts");
    let parent_id = parent.instance_id();
    assert_eq!(parent_id.to_string(), parent_id.get().to_string());

    let child: ActorRef<ChildActor> = system
        .get_actor(&ActorPath::from("/user/context-parent/child"))
        .await
        .expect("child exists");

    assert_eq!(
        child.ask(ChildMessage::TellParent(5)).await.unwrap(),
        ChildResponse::Done
    );
    assert_eq!(
        child.ask(ChildMessage::AskParent(10)).await.unwrap(),
        ChildResponse::Value(11)
    );
    assert_eq!(
        child.ask(ChildMessage::AskTimeoutParent(20)).await.unwrap(),
        ChildResponse::Value(21)
    );
    assert_eq!(
        child.ask(ChildMessage::WrongParentType).await.unwrap(),
        ChildResponse::WrongParentRejected(true)
    );
    assert_eq!(
        parent.ask(ParentMessage::GetNotes).await.unwrap(),
        ParentResponse::Notes(vec![5])
    );

    let ChildResponse::Instance { value, rendered } =
        child.ask(ChildMessage::InstanceIdentity).await.unwrap()
    else {
        panic!("expected instance identity response");
    };
    assert_eq!(value.to_string(), rendered);

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn get_child_validates_single_segment_names() {
    let harness = TestSystem::start();
    let system = harness.system();
    let parent = system
        .create_root_actor(
            "lookup-parent",
            ParentActor {
                notes: Arc::new(Mutex::new(Vec::new())),
            },
        )
        .await
        .expect("parent starts");

    for name in ["", "/", "a/b", " child "] {
        assert_eq!(
            parent
                .ask(ParentMessage::LookupChild(name.to_owned()))
                .await
                .expect("lookup must answer"),
            ParentResponse::Lookup("invalid".to_owned()),
            "name {name:?} must be rejected as an invalid segment"
        );
    }
    assert_eq!(
        parent
            .ask(ParentMessage::LookupChild("child".to_owned()))
            .await
            .unwrap(),
        ParentResponse::Lookup("found".to_owned())
    );
    assert_eq!(
        parent
            .ask(ParentMessage::LookupChild("missing".to_owned()))
            .await
            .unwrap(),
        ParentResponse::Lookup("not_found".to_owned())
    );

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// ActorContext-managed sinks
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LocalEvent(u32);

impl Event for LocalEvent {}
impl Message for LocalEvent {}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum LocalSinkMessage {
    Setup,
    EmitRouted(u32),
    EmitAll(u32),
    RemoveLocal,
    ZeroConcurrency,
    ZeroBufferCapacity,
}

impl Message for LocalSinkMessage {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LocalSinkResponse {
    removed: bool,
}

impl Response for LocalSinkResponse {}

#[derive(Clone)]
struct LocalSinkActor {
    local_probe: TestProbe<LocalEvent>,
    buffered_probe: TestProbe<LocalEvent>,
}

impl NotPersistentActor for LocalSinkActor {}

#[async_trait]
impl Actor for LocalSinkActor {
    type Message = LocalSinkMessage;
    type Response = LocalSinkResponse;
    type Event = ();
    type SinkEvent = LocalEvent;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("LocalSinkActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for LocalSinkActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: LocalSinkMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<LocalSinkResponse, Error> {
        match message {
            LocalSinkMessage::Setup => {
                let local = ctx.register_sink("local", None)?;
                local.add("sub", self.local_probe.clone())?;
                let buffered =
                    ctx.register_sink_with_buffer("buffered", Some(2), 4)?;
                buffered.add("sub", self.buffered_probe.clone())?;
            }
            LocalSinkMessage::EmitRouted(id) => {
                ctx.publish_to("local", LocalEvent(id));
                ctx.publish_filtered(
                    |name| name == "buffered",
                    LocalEvent(id + 1),
                );
            }
            LocalSinkMessage::EmitAll(id) => {
                ctx.publish_all(LocalEvent(id));
            }
            LocalSinkMessage::RemoveLocal => {
                return Ok(LocalSinkResponse {
                    removed: ctx.remove_sink("local").is_some(),
                });
            }
            LocalSinkMessage::ZeroConcurrency => {
                let _ = ctx.register_sink("invalid", Some(0))?;
            }
            LocalSinkMessage::ZeroBufferCapacity => {
                let _ = ctx.register_sink_with_buffer("invalid", None, 0)?;
            }
        }
        Ok(LocalSinkResponse { removed: false })
    }
}

#[test(tokio::test)]
async fn context_managed_sinks_route_filter_validate_and_remove() {
    let harness = TestSystem::start();
    let system = harness.system();
    let local_probe = TestProbe::<LocalEvent>::new();
    let buffered_probe = TestProbe::<LocalEvent>::new();
    let actor = system
        .create_root_actor(
            "local-sink-actor",
            LocalSinkActor {
                local_probe: local_probe.clone(),
                buffered_probe: buffered_probe.clone(),
            },
        )
        .await
        .expect("sink actor starts");

    actor
        .ask(LocalSinkMessage::Setup)
        .await
        .expect("sinks register from actor context");
    assert!(
        matches!(
            actor.ask(LocalSinkMessage::ZeroConcurrency).await,
            Err(Error::InvalidConfiguration { .. })
        ),
        "zero concurrency must be rejected"
    );
    assert!(
        matches!(
            actor.ask(LocalSinkMessage::ZeroBufferCapacity).await,
            Err(Error::InvalidConfiguration { .. })
        ),
        "zero buffer capacity must be rejected"
    );

    actor.ask(LocalSinkMessage::EmitRouted(1)).await.unwrap();
    assert_eq!(
        local_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap(),
        LocalEvent(1)
    );
    assert_eq!(
        buffered_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap(),
        LocalEvent(2)
    );

    actor.ask(LocalSinkMessage::EmitAll(10)).await.unwrap();
    assert_eq!(
        local_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap(),
        LocalEvent(10)
    );
    assert_eq!(
        buffered_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap(),
        LocalEvent(10)
    );

    let removed = actor.ask(LocalSinkMessage::RemoveLocal).await.unwrap();
    assert!(removed.removed);
    let removed_again = actor.ask(LocalSinkMessage::RemoveLocal).await.unwrap();
    assert!(!removed_again.removed);

    actor.ask(LocalSinkMessage::EmitRouted(20)).await.unwrap();
    local_probe
        .expect_no_msg(Duration::from_millis(100))
        .await
        .unwrap();
    assert_eq!(
        buffered_probe
            .expect_msg(Duration::from_secs(2))
            .await
            .unwrap(),
        LocalEvent(21)
    );

    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// ActorContext::stop confirmation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StopRequest;

impl Message for StopRequest {}

#[derive(Clone)]
struct StopConfirmationActor {
    completion: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl NotPersistentActor for StopConfirmationActor {}

#[async_trait]
impl Actor for StopConfirmationActor {
    type Message = StopRequest;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("StopConfirmationActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        tokio::time::sleep(Duration::from_millis(25)).await;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for StopConfirmationActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: StopRequest,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let sender = self.completion.lock().unwrap().take();
        ctx.stop(sender).await;
        Ok(())
    }
}

#[test(tokio::test)]
async fn context_stop_notifies_supplied_sender_after_cleanup() {
    let harness = TestSystem::start();
    let system = harness.system();
    let (tx, rx) = oneshot::channel();
    let actor = system
        .create_root_actor(
            "stop-confirmation",
            StopConfirmationActor {
                completion: Arc::new(Mutex::new(Some(tx))),
            },
        )
        .await
        .expect("actor starts");
    let path = actor.path();

    actor.tell(StopRequest).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .expect("stop confirmation must arrive")
        .expect("stop sender must be signaled");
    tokio::time::timeout(Duration::from_secs(2), actor.closed())
        .await
        .expect("actor must be closed");
    assert!(
        matches!(
            system.get_actor::<StopConfirmationActor>(&path).await,
            Err(Error::NotFound { .. })
        ),
        "stopped actor must be unregistered"
    );

    harness.shutdown().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BatchStopRequest;

impl Message for BatchStopRequest {}

#[derive(Clone)]
struct BatchStopActor {
    senders: Arc<Mutex<Vec<oneshot::Sender<()>>>>,
}

impl NotPersistentActor for BatchStopActor {}

#[async_trait]
impl Actor for BatchStopActor {
    type Message = BatchStopRequest;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BatchStopActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for BatchStopActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: BatchStopRequest,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        let senders = std::mem::take(&mut *self.senders.lock().unwrap());
        for sender in senders {
            ctx.stop(Some(sender)).await;
        }
        Ok(())
    }
}

#[test(tokio::test)]
async fn context_stop_notifies_all_supplied_senders() {
    let harness = TestSystem::start();
    let system = harness.system();
    let senders = Arc::new(Mutex::new(Vec::new()));
    let mut receivers = Vec::new();
    for _ in 0..16 {
        let (tx, rx) = oneshot::channel();
        senders.lock().unwrap().push(tx);
        receivers.push(rx);
    }
    let actor = system
        .create_root_actor(
            "batch-stop",
            BatchStopActor {
                senders: Arc::clone(&senders),
            },
        )
        .await
        .expect("batch stop actor starts");

    actor.tell(BatchStopRequest).await.unwrap();
    for receiver in receivers {
        tokio::time::timeout(Duration::from_secs(2), receiver)
            .await
            .expect("stop confirmation must arrive")
            .expect("stop sender must be signaled");
    }
    tokio::time::timeout(Duration::from_secs(2), actor.closed())
        .await
        .expect("actor must finish cleanup");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Shutdown hook failures
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct HookFailureActor {
    post_stops: Arc<Mutex<usize>>,
}

impl NotPersistentActor for HookFailureActor {}

#[async_trait]
impl Actor for HookFailureActor {
    type Message = StopRequest;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("HookFailureActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Err(Error::Functional {
            description: "pre_stop failure".to_owned(),
        })
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        *self.post_stops.lock().unwrap() += 1;
        Err(Error::Functional {
            description: "post_stop failure".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for HookFailureActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: StopRequest,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

#[test(tokio::test)]
async fn shutdown_hook_errors_are_logged_and_shutdown_completes() {
    let harness = TestSystem::start();
    let system = harness.system();
    let post_stops = Arc::new(Mutex::new(0));
    let actor = system
        .create_root_actor(
            "hook-failure",
            HookFailureActor {
                post_stops: Arc::clone(&post_stops),
            },
        )
        .await
        .expect("actor starts");
    let path = actor.path();

    actor.ask_stop().await.expect("stop must still succeed");
    assert_eq!(*post_stops.lock().unwrap(), 1);
    assert!(actor.is_closed());
    assert!(matches!(
        system.get_actor::<HookFailureActor>(&path).await,
        Err(Error::NotFound { .. })
    ));

    harness.shutdown().await;
}
