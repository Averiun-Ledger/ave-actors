#![doc = include_str!("../README.md")]

mod actor;
mod error;
mod handler;
mod helpers;
mod instance;
mod into_actor;
mod middleware;
mod parent_ref;
mod path;
mod pipe;
mod retries;
mod router;
mod runner;
mod selection;
mod sink;
mod supervision;
mod system;
mod testkit;
mod timer;
mod tree;

#[doc(hidden)]
pub use actor::SpawnedTasks;
pub use actor::{
    Actor, ActorContext, ActorRef, ChildAction, Event, Handler, Message,
    OverflowStrategy, Response,
};
pub use error::Error;
pub use instance::ActorInstanceId;
pub use into_actor::{IntoActor, NotPersistentActor};
pub use middleware::{Intercept, Interceptor, MessageMetadata};
pub use parent_ref::ParentRef;
pub use path::ActorPath;
pub use pipe::pipe_to;

pub use helpers::encrypted_key::EncryptedKey;
pub use sink::{RetryPolicy, Sink, SinkEntry, Subscriber};

pub use retries::{
    DEFAULT_COMPLETION_ACK_TIMEOUT, DEFAULT_TARGET_ACK_TIMEOUT, RetryActor,
    RetryCompletion, RetryMessage, RetryOutcome,
};
pub use router::{Router, RouterMsg, RouterResponse, RoutingStrategy};
pub use selection::{ActorSelection, path_matches};
pub use supervision::{
    CustomIntervalStrategy, ExponentialBackoffStrategy, IntervalStrategy,
    NoIntervalStrategy, RetryStrategy, Strategy, SupervisionStrategy,
};
pub use system::{
    ActorSystem, ActorSystemConfig, ShutdownReason, SystemEvent, SystemRef,
    SystemRunner,
};
pub use testkit::{ProbeActor, TestProbe, TestSystem};
pub use timer::TimerKey;
pub use tree::{ActorTreeNode, format_tree};

#[cfg(feature = "prometheus")]
pub mod metrics;
#[cfg(feature = "prometheus")]
pub use metrics::ActorMetrics;
