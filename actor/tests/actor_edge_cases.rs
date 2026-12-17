//! Comprehensive edge case tests for Actor module to increase coverage
use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ChildAction, CustomIntervalStrategy, Error,
    Event, Handler, IntervalStrategy, Message, NoIntervalStrategy, Response,
    RetryActor, RetryMessage, RetryStrategy, Strategy, SupervisionStrategy,
    TestSystem,
};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, time::Duration};
use test_log::test;
use tracing::info_span;

mod helpers;

// Test actors for edge cases
#[derive(Debug, Clone)]
pub struct EdgeCaseActor {
    pub fail_on_start: bool,
    pub fail_on_restart: bool,
    pub fail_on_stop: bool,
    pub fail_on_message: bool,
}

impl ave_actors_actor::NotPersistentActor for EdgeCaseActor {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EdgeCaseCommand {
    TriggerError,
    TriggerFault,
    GetValue,
    TestParent,
    CreateChild,
    StopSelf,
}

impl Message for EdgeCaseCommand {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EdgeCaseResponse {
    Success,
    Value(i32),
    Error(String),
}

impl Response for EdgeCaseResponse {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeCaseEvent(pub i32);

impl Event for EdgeCaseEvent {}

#[async_trait]
impl Actor for EdgeCaseActor {
    type Message = EdgeCaseCommand;
    type Response = EdgeCaseResponse;
    type Event = EdgeCaseEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("EdgeCaseActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Retry(Strategy::Interval(IntervalStrategy::new(
            2,
            Duration::from_millis(50),
        )))
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if self.fail_on_start {
            self.fail_on_start = false; // Only fail once
            return Err(Error::FunctionalCritical {
                description: "Intentional start failure".to_owned(),
            });
        }
        Ok(())
    }

    async fn pre_restart(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if self.fail_on_restart {
            return Err(Error::FunctionalCritical {
                description: "Intentional restart failure".to_owned(),
            });
        }
        self.pre_start(ctx).await
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if self.fail_on_stop {
            return Err(Error::FunctionalCritical {
                description: "Can not stop".to_string(),
            });
        }
        Ok(())
    }

    async fn post_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn from_response(response: Self::Response) -> Result<Self::Event, Error> {
        match response {
            EdgeCaseResponse::Value(val) => Ok(EdgeCaseEvent(val)),
            _ => Err(Error::Functional {
                description: "Cannot convert response to event".to_string(),
            }),
        }
    }
}

#[async_trait]
impl Handler<Self> for EdgeCaseActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: EdgeCaseCommand,
        ctx: &mut ActorContext<Self>,
    ) -> Result<EdgeCaseResponse, Error> {
        if self.fail_on_message {
            return Err(Error::Functional {
                description: "Intentional message failure".to_owned(),
            });
        }

        match msg {
            EdgeCaseCommand::TriggerError => {
                ctx.get_parent::<Self>()
                    .await?
                    .emit_error(Error::Functional {
                        description: "Test error".to_owned(),
                    })
                    .await?;
                Ok(EdgeCaseResponse::Success)
            }
            EdgeCaseCommand::TriggerFault => {
                ctx.get_parent::<Self>()
                    .await?
                    .emit_fail(Error::Functional {
                        description: "Test fault".to_owned(),
                    })
                    .await?;
                Ok(EdgeCaseResponse::Success)
            }
            EdgeCaseCommand::GetValue => Ok(EdgeCaseResponse::Value(42)),
            EdgeCaseCommand::TestParent => {
                // Test parent access
                if ctx.get_parent::<Self>().await.is_ok() {
                    Ok(EdgeCaseResponse::Success)
                } else {
                    Ok(EdgeCaseResponse::Error("No parent".to_string()))
                }
            }
            EdgeCaseCommand::CreateChild => {
                let child = Self {
                    fail_on_start: false,
                    fail_on_restart: false,
                    fail_on_stop: false,
                    fail_on_message: false,
                };
                ctx.create_child("test_child", child).await?;
                Ok(EdgeCaseResponse::Success)
            }
            EdgeCaseCommand::StopSelf => {
                ctx.stop(None).await;
                Ok(EdgeCaseResponse::Success)
            }
        }
    }

    async fn on_event(
        &mut self,
        _event: EdgeCaseEvent,
        _ctx: &mut ActorContext<Self>,
    ) {
        // Test internal event handling
    }

    async fn on_child_error(
        &mut self,
        _error: Error,
        _ctx: &mut ActorContext<Self>,
    ) {
        // Test error handling from child
    }

    async fn on_child_fault(
        &mut self,
        error: Error,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        // Return different actions based on error type
        match error {
            Error::Functional { .. } => ChildAction::Restart,
            Error::FunctionalCritical { .. } => ChildAction::Stop,
            _ => ChildAction::Delegate,
        }
    }
}

// Test actor that always fails on start
#[derive(Debug, Clone)]
pub struct FailingActor;

impl ave_actors_actor::NotPersistentActor for FailingActor {}

#[async_trait]
impl Actor for FailingActor {
    type Message = EdgeCaseCommand;
    type Response = EdgeCaseResponse;
    type Event = EdgeCaseEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("FailingActor", id = %id)
    }

    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::Stop
    }

    async fn pre_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        Err(Error::FunctionalCritical {
            description: "Always fails".to_owned(),
        })
    }
}

#[async_trait]
impl Handler<Self> for FailingActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: EdgeCaseCommand,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<EdgeCaseResponse, Error> {
        Ok(EdgeCaseResponse::Success)
    }
}

// Test supervision strategies
#[test(tokio::test)]
async fn test_actor_with_retry_supervision() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = EdgeCaseActor {
        fail_on_start: true,
        fail_on_restart: false,
        fail_on_stop: false,
        fail_on_message: false,
    };

    let actor_ref = system
        .create_root_actor("retry_actor", actor)
        .await
        .unwrap();

    // Poll until the retry cycle revives the actor instead of a fixed sleep.
    helpers::assert_eventually(
        "actor recovers after start retry",
        Duration::from_secs(5),
        || async {
            match actor_ref.ask(EdgeCaseCommand::GetValue).await {
                Ok(EdgeCaseResponse::Value(42)) => Some(()),
                _ => None,
            }
        },
    )
    .await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_actor_with_stop_supervision() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = FailingActor;
    let result = system.create_root_actor("failing_actor", actor).await;

    // Should fail to create due to Stop supervision
    assert!(result.is_err());
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_custom_interval_strategy() {
    let mut strategy = Strategy::CustomIntervalStrategy(
        CustomIntervalStrategy::new(VecDeque::from([
            Duration::from_millis(10),
            Duration::from_millis(20),
            Duration::from_millis(30),
        ])),
    );

    assert_eq!(strategy.max_retries(), 3);
    assert_eq!(strategy.next_backoff(), Some(Duration::from_millis(10)));
    assert_eq!(strategy.next_backoff(), Some(Duration::from_millis(20)));
    assert_eq!(strategy.next_backoff(), Some(Duration::from_millis(30)));
    assert_eq!(strategy.next_backoff(), None);
}

#[test(tokio::test)]
async fn test_no_interval_strategy() {
    let mut strategy = Strategy::NoInterval(NoIntervalStrategy::new(5));
    assert_eq!(strategy.max_retries(), 5);
    assert_eq!(strategy.next_backoff(), None);
}

#[test(tokio::test)]
async fn test_actor_ref_operations() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = EdgeCaseActor {
        fail_on_start: false,
        fail_on_restart: false,
        fail_on_stop: false,
        fail_on_message: false,
    };

    let actor_ref =
        system.create_root_actor("test_actor", actor).await.unwrap();

    // Test path
    assert_eq!(actor_ref.path().to_string(), "/user/test_actor");

    // Test is_closed
    assert!(!actor_ref.is_closed());

    // Test tell_stop
    actor_ref.tell_stop().await;

    // Poll for closure instead of a fixed sleep.
    helpers::assert_eventually(
        "actor closes after tell_stop",
        Duration::from_secs(2),
        || async {
            if actor_ref.is_closed() {
                Some(())
            } else {
                None
            }
        },
    )
    .await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_child_actor_management() {
    let harness = TestSystem::start();
    let system = harness.system();

    let parent = EdgeCaseActor {
        fail_on_start: false,
        fail_on_restart: false,
        fail_on_stop: false,
        fail_on_message: false,
    };

    let parent_ref = system.create_root_actor("parent", parent).await.unwrap();

    // Create child
    parent_ref.tell(EdgeCaseCommand::CreateChild).await.unwrap();
    helpers::assert_eventually(
        "child appears after CreateChild",
        Duration::from_secs(2),
        || async {
            system
                .get_actor::<EdgeCaseActor>(&ActorPath::from(
                    "/user/parent/test_child",
                ))
                .await
                .ok()
        },
    )
    .await;

    // Verify child exists
    let child = system
        .get_actor::<EdgeCaseActor>(&ActorPath::from("/user/parent/test_child"))
        .await;
    assert!(child.is_ok());

    // Test parent access from child
    if let Ok(child_ref) = child {
        let response =
            child_ref.ask(EdgeCaseCommand::TestParent).await.unwrap();
        assert_eq!(response, EdgeCaseResponse::Success);
    }
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_system_helpers() {
    let harness = TestSystem::start();
    let system = harness.system();

    #[derive(Clone)]
    struct TestHelper {
        value: i32,
    }

    let helper = TestHelper { value: 123 };
    system.add_helper("test", helper);

    let retrieved: Option<TestHelper> = system.get_helper("test");
    assert!(retrieved.is_some());
    assert_eq!(retrieved.unwrap().value, 123);

    // Test non-existent helper
    let missing: Option<TestHelper> = system.get_helper("missing");
    assert!(missing.is_none());

    // Removing returns the helper once and removes it from the registry.
    let removed: Option<TestHelper> = system.remove_helper("test");
    assert_eq!(removed.expect("stored helper").value, 123);
    assert!(system.get_helper::<TestHelper>("test").is_none());
    assert!(system.remove_helper::<TestHelper>("test").is_none());

    // A mismatched type returns None without removing the stored helper.
    system.add_helper("typed", 42u32);
    assert!(system.remove_helper::<String>("typed").is_none());
    assert_eq!(system.get_helper::<u32>("typed"), Some(42));
    assert_eq!(system.remove_helper::<u32>("typed"), Some(42));
    assert!(system.get_helper::<u32>("typed").is_none());

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_remove_helper_is_atomic_under_contention() {
    let harness = TestSystem::start();
    let system = harness.system().clone();
    system.add_helper("racy", 7u32);
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let system = system.clone();
        let barrier = std::sync::Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            system.remove_helper::<u32>("racy")
        }));
    }
    let mut removed = 0;
    for task in tasks {
        if task.await.expect("remove task") == Some(7) {
            removed += 1;
        }
    }
    assert_eq!(removed, 1, "exactly one caller may take the helper");
    assert!(system.get_helper::<u32>("racy").is_none());
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_system_children_listing() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = EdgeCaseActor {
        fail_on_start: false,
        fail_on_restart: false,
        fail_on_stop: false,
        fail_on_message: false,
    };

    let parent_ref = system
        .create_root_actor("parent_with_children", actor)
        .await
        .unwrap();

    // Create multiple children
    parent_ref.tell(EdgeCaseCommand::CreateChild).await.unwrap();
    helpers::assert_eventually(
        "child appears for children listing",
        Duration::from_secs(2),
        || async {
            let children =
                system.children(&ActorPath::from("/user/parent_with_children"));
            if children.is_empty() { None } else { Some(()) }
        },
    )
    .await;

    // Test children listing
    let parent_path = ActorPath::from("/user/parent_with_children");
    let children = system.children(&parent_path);
    assert!(!children.is_empty());
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_retry_actor_functionality() {
    let harness = TestSystem::start();
    let system = harness.system();

    // Create target actor for retry
    let target = EdgeCaseActor {
        fail_on_start: false,
        fail_on_restart: false,
        fail_on_stop: false,
        fail_on_message: false,
    };

    let retry_strategy =
        Strategy::Interval(IntervalStrategy::new(3, Duration::from_millis(10)));

    let retry_actor =
        RetryActor::new(target, EdgeCaseCommand::GetValue, retry_strategy);
    let retry_ref = system
        .create_root_actor("retry_test", retry_actor)
        .await
        .unwrap();

    // Start retry process
    retry_ref.tell(RetryMessage::Retry).await.unwrap();

    // RetryActor now auto-stops when the retry budget is exhausted.
    tokio::time::timeout(Duration::from_secs(1), retry_ref.closed())
        .await
        .expect("retry actor should stop after exhausting retries");
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_system_stop() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = EdgeCaseActor {
        fail_on_start: false,
        fail_on_restart: false,
        fail_on_stop: false,
        fail_on_message: false,
    };

    let _actor_ref =
        system.create_root_actor("stop_test", actor).await.unwrap();

    // Stop system via harness shutdown; returning implies the runner
    // finished.
    harness.shutdown().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum PanicMsg {
    Panic,
    Ping,
}

impl Message for PanicMsg {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum PanicResp {
    Pong,
}

impl Response for PanicResp {}

#[derive(Clone)]
struct PanicActor;

impl ave_actors_actor::NotPersistentActor for PanicActor {}

#[async_trait]
impl Actor for PanicActor {
    type Message = PanicMsg;
    type Response = PanicResp;
    type Event = EdgeCaseEvent;
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PanicActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for PanicActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: PanicMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<PanicResp, Error> {
        match msg {
            PanicMsg::Panic => panic!("intentional handler panic"),
            PanicMsg::Ping => Ok(PanicResp::Pong),
        }
    }
}

#[test(tokio::test)]
async fn test_handler_panic_answers_ask_and_keeps_actor_alive() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref = system
        .create_root_actor("panicker", PanicActor)
        .await
        .unwrap();

    // A panicking ask must resolve with an error, not hang: the task
    // survives and the rsvp channel fires.
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        actor_ref.ask(PanicMsg::Panic),
    )
    .await
    .expect("panicking ask must resolve");
    assert!(
        matches!(
            result,
            Err(Error::FunctionalCritical { ref description })
                if description == "message handler panicked"
        ),
        "expected panic error, got {:?}",
        result.as_ref().err()
    );

    // The actor is still alive and processes the next message.
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        actor_ref.ask(PanicMsg::Ping),
    )
    .await
    .expect("actor must survive a handler panic");
    assert_eq!(result.unwrap(), PanicResp::Pong);

    harness.shutdown().await;
}
