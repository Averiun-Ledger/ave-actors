# ave-actors-actor

Async actor model for Rust built on [Tokio](https://tokio.rs). Actors communicate exclusively through message passing, run concurrently in async tasks, and support supervision trees, lifecycle hooks, persistence, and event broadcasting.

This crate is part of the [ave-actors](https://github.com/Averiun-Ledger/ave-actors) workspace.

API documentation is available on [docs.rs](https://docs.rs/ave-actors-actor).

---

## Install

```toml
[dependencies]
ave-actors-actor = "0.6.0"
async-trait = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tokio-util = "0.7"
tracing = "0.1"
```

---

## Core concepts

| Concept | Description |
|---|---|
| `Actor` | Trait that defines behavior, lifecycle hooks, and supervision strategy |
| `Handler<M>` | Trait for processing a message type `M` |
| `ActorRef<A>` | Typed handle to send messages to an actor |
| `ActorContext<A>` | Provided to the actor during execution; used to spawn children, emit errors, publish events |
| `ActorSystem` | Creates and manages actors; holds a registry keyed by `ActorPath` |
| `ActorPath` | Hierarchical address, e.g. `/user/parent/child` |

---

## Main API

| API | Receives | Returns | Purpose |
|---|---|---|---|
| `ActorSystem::create` | graceful and crash `CancellationToken`s | `(SystemRef, SystemRunner)` | Creates the actor runtime and control loop |
| `SystemRef::create_root_actor` | root actor name and an `IntoActor` value | `Result<ActorRef<A>, Error>` | Spawns a top-level actor at `/user/<name>` |
| `ActorContext::create_child` | child name and an `IntoActor` value | `Result<ActorRef<C>, Error>` | Spawns a child actor under the current actor path |
| `ActorRef::tell` | one message | `Result<(), Error>` | Sends fire-and-forget work |
| `ActorRef::ask` | one message | `Result<Response, Error>` | Sends a request and waits for a reply |
| `ActorRef::ask_timeout` | one message and a `Duration` | `Result<Response, Error>` | Same as `ask`, but fails with `Error::Timeout` |
| `ActorRef::ask_stop` | nothing | `Result<(), Error>` | Requests graceful shutdown and waits for confirmation |
| `ActorRef::tell_stop` | nothing | `()` | Requests shutdown without waiting |
| `ActorRef::register_sink` | `name, max_concurrent` | `Result<Sink<SinkEvent>, Error>` | Registers a named sink from external code |
| `ActorRef::remove_sink` | `&str` | `Option<Sink<SinkEvent>>` | Removes a previously registered sink |
| `ActorContext::publish_to` | `&str` + `SinkEvent` | `()` | Publishes an event to a specific sink (fire-and-forget) |
| `ActorContext::publish_all` | `SinkEvent` | `()` | Publishes an event to all registered sinks |
| `ActorContext::publish_filtered` | `Fn(&str) -> bool` + `SinkEvent` | `()` | Publishes to sinks whose name matches a predicate (fire-and-forget) |

---

## Quick start

```rust,no_run
use ave_actors_actor::{Actor, ActorContext, ActorPath, ActorRef, Handler, Message, Response};
use ave_actors_actor::{ActorSystem, NotPersistentActor};
use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

// --- Messages ---

#[derive(Clone)]
struct Ping;

#[derive(Clone)]
struct Pong;

impl Message for Ping {}
impl Response for Pong {}

// --- Actor ---

struct MyActor;

impl NotPersistentActor for MyActor {}

#[async_trait]
impl Actor for MyActor {
    type Message = Ping;
    type Event   = ();
    type SinkEvent = ();
    type Response = Pong;
    type ChildError = ave_actors_actor::Error;
    type ChildFault = ave_actors_actor::Error;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        tracing::info_span!("MyActor", id)
    }
}

#[async_trait]
impl Handler<MyActor> for MyActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _msg: Ping,
        _ctx: &mut ActorContext<MyActor>,
    ) -> Result<Pong, ave_actors_actor::Error> {
        Ok(Pong)
    }
}

// --- Main ---

#[tokio::main]
async fn main() {
    let graceful = CancellationToken::new();
    let crash    = CancellationToken::new();

    let (system, mut runner) = ActorSystem::create(graceful, crash);

    let actor_ref: ActorRef<MyActor> =
        system.create_root_actor("my-actor", MyActor).await.unwrap();

    let _pong = actor_ref.ask(Ping).await.unwrap();

    system.stop_system();
    runner.run().await;
}
```

---

## Lifecycle

```text
pre_start → [message loop] → pre_stop → stop children → post_stop
                ↑ (on failure + Retry strategy)
            pre_restart
```

Override any hook in the `Actor` trait:

```rust,ignore
async fn pre_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Error> { .. }
async fn pre_restart(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Error> { .. }
async fn pre_stop(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Error> { .. }
async fn post_stop(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Error> { .. }
```

---

## Supervision

Root actors can restart automatically on failure:

```rust,ignore
use ave_actors_actor::{IntervalStrategy, SupervisionStrategy, Strategy};
use std::time::Duration;

fn supervision_strategy(&self) -> SupervisionStrategy {
    SupervisionStrategy::Retry(Strategy::Interval(
        IntervalStrategy::new(5, Duration::from_secs(1)),
    ))
}
```

Child faults are escalated to the parent via `Handler::on_child_fault`, which returns a `ChildAction` (`Stop`, `Restart`, or `Delegate`).

`SystemRunner::run` returns `ShutdownReason::Incomplete` (exit code 2) when a
runner misses its shutdown deadline; it is never reported as `Graceful`.
`ActorRef::closed()` remains the explicit wait for the real cleanup.

---

## Message passing

```rust,ignore
// Fire-and-forget
actor_ref.tell(MyMsg).await?;

// Request-response (waits for reply)
let response = actor_ref.ask(MyMsg).await?;

// With custom timeout
let response = actor_ref.ask_timeout(MyMsg, Duration::from_secs(5)).await?;

// Graceful stop, waits for actor to finish
actor_ref.ask_stop().await?;

// Forced runner cancellation; cleanup still runs, but this is not kill -9
actor_ref.abort().await;
```

`abort` does not interrupt synchronous user code and does not replace a
process kill; descendants may still run cooperative cleanup. Prefer
`ask_stop` for graceful termination.

`Handler::handle_message` receives the sending actor's path as `sender`
(propagated through lifecycle hooks, `ParentRef`, watch notifications and
timers). External sends not associated with an actor use the empty path `/`
(`ActorPath::is_empty()`).

---

## Routing

`Router` distributes messages over workers with round-robin, random or
broadcast strategies. `RouterMsg::Route` serializes the enqueue and returns
the worker response; `RouteAsync` runs the wait on a task bound to the router
and returns `RouterResponse::RoutedAsync`; `RouteTell` is fire-and-forget.
Broadcast completes every enqueue before racing responses and returns the
first successful response; failed workers are logged and do not invalidate a
success.

---

## Events

Actors broadcast typed events to subscribers via named **sinks** that survive
actor restarts.  Sinks are registered externally through [`ActorRef`] and
processed in parallel.

```rust,ignore
use std::time::Duration;
use ave_actors_actor::{RetryPolicy, SinkEntry};

let mut sink = actor_ref
    .register_sink("analytics", None)
    .expect("valid sink");
sink.add("logger", my_subscriber).expect("subscriber added");
sink.add_entry(
    SinkEntry::new("filter", my_filtered_subscriber)
        .filter(|event| matches!(event, MyEvent::SomethingHappened))
        .retry(RetryPolicy::AtMost {
            max: 3,
            backoff: Duration::from_millis(100),
        })
        .expect("valid retry policy"),
)
.expect("subscriber added");

// Publishing from inside the actor (sinks are the event mechanism):
ctx.publish_to("analytics", MyEvent::SomethingHappened);
ctx.publish_all(MyEvent::SomethingHappened);
ctx.publish_filtered(|name| name.starts_with("ops"), MyEvent::SomethingHappened);
```

`Subscriber<E>` is a trait with a single async `notify(&self, event: Arc<E>) -> Result<(), Error>`
method. Returning an `Err` triggers the sink's retry policy (if any) without
stopping the actor. Sinks can also be registered from inside actor code with
`ActorContext::register_sink`.

Repeated diagnostics are aggregated per sink and category/subscriber for one
second. The first occurrence is logged immediately and a summary is emitted by
the next diagnostic after that window expires and once during shutdown.
Delivery counters and shutdown results are not affected by log aggregation.

---

## Actor paths

Paths are hierarchical strings following a `/user/<name>` convention.

```rust,ignore
let path = ActorPath::from("/user/parent");
let child_path = path / "child"; // "/user/parent/child"

path.is_parent_of(&child_path); // true
path.level();                   // 2
path.key();                     // "parent"
```
