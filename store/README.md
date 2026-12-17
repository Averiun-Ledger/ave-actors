# ave-actors-store

Event-sourced persistence for actors built on [`ave-actors-actor`](https://crates.io/crates/ave-actors-actor). Actors record state changes as an immutable event log and recover their state on restart by replaying events and loading snapshots.

This crate is part of the [ave-actors](https://github.com/Averiun-Ledger/ave-actors) workspace.

API documentation is available on [docs.rs](https://docs.rs/ave-actors-store).

---

## Install

```toml
[dependencies]
ave-actors-store = "0.6.0"
ave-actors-actor = "0.6.0"
async-trait = "0.1"
borsh = { version = "1", features = ["derive"] }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tokio-util = "0.7"
tracing = "0.1"
```

---

## Core concepts

| Concept | Description |
|---|---|
| `PersistentActor` | Trait extending `Actor` with event sourcing — define `type State`, implement `apply`, `state()`, `set_state()`, and call `persist` |
| Events + snapshots | Every `persist` appends the event; snapshots are automatic every `snapshot_every` events (default 100) plus manual/shutdown; opt-in `prune_events_on_snapshot()` deletes snapshot-covered events |
| `InitializedActor<A>` | Required wrapper returned by `PersistentActor::initial(params)` |
| `DbManager<C, S>` | Backend factory trait — implement to plug in a custom database |
| `Collection` | Ordered key-value storage for the event log |
| `State` | Single-value storage for state snapshots |

---

## Main API

| API | Receives | Returns | Purpose |
|---|---|---|---|
| `PersistentActor::create_initial` | `InitParams` | `Self` | Builds the base state used on first start and recovery without a snapshot |
| `PersistentActor::initial` | `InitParams` | `InitializedActor<Self>` | Wraps the actor so the actor system accepts it as persistent |
| `PersistentActor::apply` | `Arc<State>, &Event` | `Result<Arc<State>, ActorError>` | Pure function that applies one event to state and returns the new state |
| `PersistentActor::start_store` | store `name`, optional `prefix`, `ActorContext`, backend manager, optional `EncryptedKey` | `Result<(), ActorError>` | Opens the backend and recovers persisted state into the actor |
| `PersistentActor::persist` | `Self::Event` (owned), `ActorContext` | `Result<(), ActorError>` | Calls `apply`, durably records the event, and updates `self` with the new state; rolls back on failure |
| `PersistentActor::snapshot` | `ActorContext` | `Result<(), ActorError>` | Forces an immediate snapshot of the current actor state |

---

## Quick start

```rust,no_run
use std::sync::Arc;

use ave_actors_actor::{
    Actor, ActorContext, ActorPath, Error as ActorError, Event, Handler,
    Message, Response,
};
use ave_actors_store::{
    store::PersistentActor, memory::MemoryManager,
};
use async_trait::async_trait;
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use tracing::info_span;

// --- State ---

#[derive(Debug, Clone, Default, BorshSerialize, BorshDeserialize)]
struct CounterState { value: i32 }

// --- Events ---

#[derive(Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize)]
enum CounterEvent {
    Incremented(i32),
}

impl Event for CounterEvent {}

// --- Messages & responses ---

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CounterMsg { Increment(i32), GetValue }

#[derive(Debug, Clone, PartialEq)]
enum CounterResp { Ok, Value(i32) }

impl Message for CounterMsg {}
impl Response for CounterResp {}

// --- Actor ---

#[derive(Debug)]
struct Counter { state: Arc<CounterState> }

#[async_trait]
impl Actor for Counter {
    type Message  = CounterMsg;
    type Event    = CounterEvent;
    type SinkEvent = ();
    type Response = CounterResp;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(id: &str, _parent: Option<tracing::Span>) -> tracing::Span {
        info_span!("Counter", id)
    }

    async fn pre_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), ActorError> {
        // start_store creates the "store" child actor, opens the backend,
        // and recovers any previously persisted state into `self`.
        self.start_store("counter", None, ctx, MemoryManager::default(), None).await
    }
}

#[async_trait]
impl Handler<Counter> for Counter {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: CounterMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResp, ActorError> {
        match msg {
            CounterMsg::Increment(n) => {
                // persist calls apply, saves the event durably, and updates self.state.
                // If persistence fails, the in-memory state is rolled back.
                self.persist(CounterEvent::Incremented(n), ctx).await?;
                Ok(CounterResp::Ok)
            }
            CounterMsg::GetValue => Ok(CounterResp::Value(self.state.value)),
        }
    }
}

// --- PersistentActor ---

impl PersistentActor for Counter {
    type InitParams  = ();
    type State       = CounterState;

    fn create_initial(_params: ()) -> Self {
        Self { state: Arc::new(CounterState::default()) }
    }

    fn apply(
        state: Arc<Self::State>,
        event: &CounterEvent,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut state = state;
        match event {
            CounterEvent::Incremented(n) => Arc::make_mut(&mut state).value += n,
        }
        Ok(state)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}
```

Create and use the actor:

```rust,ignore
use ave_actors_actor::{ActorSystem, ActorRef};
use ave_actors_store::store::PersistentActor;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() {
    let graceful = CancellationToken::new();
    let crash    = CancellationToken::new();
    let (system, mut runner) = ActorSystem::create(graceful, crash);

    // Use PersistentActor::initial() — the only accepted way to create a persistent actor.
    let counter: ActorRef<Counter> = system
        .create_root_actor("counter", Counter::initial(()))
        .await
        .unwrap();

    counter.ask(CounterMsg::Increment(10)).await.unwrap();
    let resp = counter.ask(CounterMsg::GetValue).await.unwrap();
    assert_eq!(resp, CounterResp::Value(10));

    system.stop_system();
    runner.run().await;
}
```

---

## Snapshots and pruning

Snapshots are taken automatically every N events (default: 100).
Override to tune:

```rust,ignore
fn snapshot_every() -> Option<u64> {
    Some(50) // snapshot every 50 events
}
```

Opt-in `prune_events_on_snapshot() -> true` deletes snapshot-covered
events right after each snapshot: storage stays flat (one snapshot
plus at most N pending events) instead of keeping history. Recovery
replays from the snapshot, so pruning never loses state.

New stores write an immutable coverage-0 baseline. Logs with events but no
snapshot must provide `recovery_baseline()`: replay never starts from the
live actor state. Metadata records a durable high-water mark and recovery
rejects truncated suffixes or gaps in the retained range. `purge` rewrites a
fresh coverage-0 baseline so the reset prefix remains recoverable. Call
`snapshot_on_stop(ctx)` from `pre_stop` to snapshot the live state on shutdown;
the store falls back to replaying pending events if it is not called.

---

## Envelope and AAD

Every record uses the versioned `AVE\x01` envelope and an AAD binding the
record kind, store name, prefix, version and event sequence (snapshot
coverage for snapshots). Records without this envelope are rejected instead
of being decoded as unversioned payloads. Store prefixes are injective:
path segments are joined with `__`, `_` is escaped as `_u`, non-alphanumeric
bytes as `_xHH`, and overlong prefixes keep a bounded head plus a 128-bit
digest. Prefixes are non-empty ASCII `[A-Za-z0-9_-]` and may not contain `.`
to avoid aliasing in flat keyspaces.

**Compatibility break:** pre-`AVE\x01` records and legacy prefix mappings are
not migrated or dual-read. Start with a fresh database/prefix, or export and
replay the domain data yourself before upgrading. An existing log at the
current prefix with missing/legacy metadata fails startup; it is never
accepted as an empty store. Data under an old, non-current prefix is not
adopted automatically.

---

## Event and state versioning

Stored records carry a version header (`EVENT_VERSION` / `STATE_VERSION`,
default 1). When you change an event or state shape, bump the version and
implement `upcast_event` / `upcast_state` to convert stored records on read:

```rust,ignore
const EVENT_VERSION: u32 = 2;

fn upcast_event(version: u32, bytes: &[u8]) -> Result<Self::Event, ActorError> {
    if version == 1 {
        // v1 shape was a bare `i32` delta.
        let delta: i32 = borsh::from_slice(bytes).map_err(|e| {
            ActorError::InvalidConfiguration {
                component: "persistent event".to_owned(),
                reason: format!("cannot decode v1 event: {e}"),
            }
        })?;
        return Ok(MyEvent::V2 { delta, tag: 0 });
    }
    // ...default handling for the current version
}
```

Unknown versions fail loudly instead of decoding fiction. The current
version defaults to 1; only versions explicitly handled by the actor's
converters are accepted.

---

## Prefix fencing

Two live `Store` instances must never share one backend prefix: each store
writes a unique generation on startup and verifies it on every mutating
write. A displaced (older) store fails fast with a fencing error instead of
interleaving events or purging somebody else's log. Restarting an actor
re-adopts the prefix normally, so rolling restarts keep working.
`DbManager::purge_scopes` wipes each scope atomically and rotates its fence
generation in the same operation, so any live store owning that scope loses
ownership and fails its next fenced write.

Concurrent stores require an atomic `BatchWrite` implementation (including
`CheckFence`, deletes and range deletes) and an atomic `State::compare_and_swap`.
Custom backends without both are rejected at startup; the low-level
`Store::new` is the explicit single-writer constructor for tests.

---

## Encryption

Pass an `EncryptedKey` to `start_store` to encrypt all events and snapshots at rest using XChaCha20-Poly1305:

```rust,ignore
use ave_actors_actor::EncryptedKey;

async fn pre_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), ActorError> {
    let raw_key: [u8; 32] = /* load from secure storage */;
    let key = EncryptedKey::new(&raw_key).map_err(|e| ActorError::Helper {
        name: "key".into(),
        reason: e.to_string(),
    })?;
    self.start_store("my-actor", None, ctx, MemoryManager::default(), Some(key)).await
}
```

The key itself is held in memory encrypted via ASCON AEAD (see `ave-actors-actor`'s `EncryptedKey`).

---

## Storage backends

| Crate | Backend | Use case |
|---|---|---|
| `ave-actors-store` (built-in) | `MemoryManager` | Tests and ephemeral state |
| `ave-actors-sqlite` | SQLite (via `rusqlite`) | Single-node, embedded persistence |
| `ave-actors-rocksdb` | RocksDB | High-throughput, multi-actor workloads |

All three backends implement `DbManager<C, S>` and can be swapped without changing actor code.

---

## Implementing a custom backend

Implement `DbManager`, `Collection`, and `State` from `ave_actors_store::database`:

```rust,ignore
use ave_actors_store::{
    Error,
    database::{Collection, DbManager, PurgeScope, State},
};

struct MyManager { /* ... */ }
struct MyStore   { /* ... */ }

impl DbManager<MyStore, MyStore> for MyManager {
    fn create_collection(&self, name: &str, prefix: &str) -> Result<MyStore, Error> { /* ... */ }
    fn create_state(&self, name: &str, prefix: &str)      -> Result<MyStore, Error> { /* ... */ }
    fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
        // Atomically wipe events, snapshots and metadata for every scope
        // and rotate any existing fence generation in the same operation so
        // live stores owning those scopes fail their next fenced write.
        for scope in scopes {
            self.wipe_scope(scope.store, scope.prefix)?;
        }
        Ok(())
    }
}

impl Collection for MyStore { /* ... */ }
impl State for MyStore      { /* ... */ }
```

Implement `DbManager::batch_writer` with an atomic `BatchWrite` handle when
the backend supports concurrent stores; otherwise keep the sequential
fallback and document that fencing requires the single-writer constructor.
Use the `test_store_trait!` macro from `ave_actors_store` to verify your
implementation (the macro expects the manager to implement `Default`):

```rust,ignore
ave_actors_store::test_store_trait! {
    my_backend_tests: MyManager: MyStore
}
```
