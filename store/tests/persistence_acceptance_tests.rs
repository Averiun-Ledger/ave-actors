//! Deterministic acceptance tests for persistence failure and race windows.

#[macro_use]
mod helpers;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, EncryptedKey,
    Error as ActorError, Event, Handler, Message, Response, SystemRef,
    TestProbe, TestSystem,
};
use ave_actors_rocksdb::RocksDbManager;
use ave_actors_sqlite::{SqliteCollection, SqliteManager};
use ave_actors_store::{
    Error as StoreError, StoreOperation,
    database::{
        BatchOp, BatchWrite, Collection, CollectionIter, DbManager, Durability,
        PurgeScope, State,
    },
    memory::{MemoryManager, MemoryStore},
    store::{PersistentActor, Store, StoreCommand, StoreResponse},
};
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use std::alloc::{GlobalAlloc, Layout, System};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::{Duration, Instant};
use test_log::test;
use tokio::time::timeout;
use tracing::info_span;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

macro_rules! store_with_baseline {
    ($type:ty, $($arg:expr),* $(,)?) => {{
        #[cfg(feature = "prometheus")]
        {
            ::ave_actors_store::store::Store::<$type>::new_with_baseline(
                $($arg),*,
                ::ave_actors_store::StoreMetricsConfig::disabled("/test"),
            )
        }
        #[cfg(not(feature = "prometheus"))]
        {
            ::ave_actors_store::store::Store::<$type>::new_with_baseline(
                $($arg),*
            )
        }
    }};
}

fn injected_error(operation: StoreOperation, reason: &str) -> StoreError {
    StoreError::Store {
        operation,
        reason: reason.to_owned(),
        source: None,
        code: None,
    }
}

fn envelope(version: u32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8 + payload.len());
    bytes.extend_from_slice(b"AVE\x01");
    bytes.extend_from_slice(&version.to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes
}

fn event_key(sequence: u64) -> String {
    format!("{sequence:020}")
}

async fn root_store<A>(
    system: &SystemRef,
    name: &str,
    store: Store<A>,
) -> ActorRef<Store<A>>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    system
        .create_root_actor(name, store)
        .await
        .expect("root store actor")
}

async fn assert_purged_store_rebinds_baseline<C, S, M>(manager: M)
where
    M: DbManager<C, S> + Clone + 'static,
    C: Collection + 'static,
    S: State + 'static,
{
    let harness = TestSystem::start();
    let old_seed = Arc::new(CounterState { value: 11 });
    let first = store_with_baseline!(
        CounterActor,
        "store",
        "purge_rebind",
        manager.clone(),
        None,
        old_seed,
        None,
    )
    .expect("initial store");
    let first = root_store(harness.system(), "purge-rebind-old", first).await;
    first
        .ask(persist_command(7, 18, None))
        .await
        .expect("persist old event");
    first.ask(StoreCommand::Purge).await.expect("purge store");
    first.ask_stop().await.expect("stop old store");

    let new_seed = Arc::new(CounterState { value: 29 });
    let reopened = store_with_baseline!(
        CounterActor,
        "store",
        "purge_rebind",
        manager.clone(),
        None,
        Arc::clone(&new_seed),
        None,
    )
    .expect("reopened store");
    let reopened =
        root_store(harness.system(), "purge-rebind-new", reopened).await;
    let recovered = reopened
        .ask(StoreCommand::Recover)
        .await
        .expect("recover reopened store");
    assert!(
        matches!(
            recovered,
            StoreResponse::State(Some(state)) if state.value == 29
        ),
        "an empty purged prefix must recover the new initial state"
    );
    reopened
        .ask(persist_command(2, 31, None))
        .await
        .expect("persist after rebind");
    reopened.ask_stop().await.expect("stop reopened store");

    let restarted = store_with_baseline!(
        CounterActor,
        "store",
        "purge_rebind",
        manager,
        None,
        new_seed,
        None,
    )
    .expect("restarted store");
    let restarted =
        root_store(harness.system(), "purge-rebind-restarted", restarted).await;
    let recovered = restarted
        .ask(StoreCommand::Recover)
        .await
        .expect("recover restarted store");
    assert!(
        matches!(
            recovered,
            StoreResponse::State(Some(state)) if state.value == 31
        ),
        "events persisted after the rebind must replay onto the new baseline"
    );
    restarted.ask_stop().await.expect("stop restarted store");
    harness.shutdown().await;
}

async fn assert_purge_scopes_fences_live_store<C, S, M>(manager: M)
where
    M: DbManager<C, S> + Clone + 'static,
    C: Collection + 'static,
    S: State + 'static,
{
    let harness = TestSystem::start();
    // Empty purges must be benign no-ops.
    manager.purge_scopes(&[]).expect("empty purge scopes");

    let prefix = "purge_live_fence";
    let old_seed = Arc::new(CounterState { value: 1 });
    let live = store_with_baseline!(
        CounterActor,
        "store",
        prefix,
        manager.clone(),
        None,
        old_seed,
        None,
    )
    .expect("initial store");
    let live = root_store(harness.system(), "purge-live-old", live).await;
    live.ask(persist_command(1, 2, None))
        .await
        .expect("initial persist");

    manager
        .purge_scopes(&[PurgeScope {
            store: "store",
            prefix,
        }])
        .expect("purge live scope");

    match live.ask(persist_command(2, 3, None)).await {
        Err(ActorError::StoreOperation {
            operation, reason, ..
        }) => {
            assert_eq!(operation, "persist");
            assert!(
                reason.contains("fenced"),
                "expected fence rejection, got {reason}"
            );
        }
        other => panic!("live store persisted after purge: {other:?}"),
    }
    match live
        .ask(StoreCommand::Snapshot(Arc::new(CounterState { value: 9 })))
        .await
    {
        Err(ActorError::StoreOperation {
            operation, reason, ..
        }) => {
            assert_eq!(operation, "snapshot");
            assert!(
                reason.contains("fenced"),
                "expected fence rejection, got {reason}"
            );
        }
        other => panic!("live store snapshotted after purge: {other:?}"),
    }
    live.ask_stop().await.expect("stop old store");

    let new_seed = Arc::new(CounterState { value: 10 });
    let reopened = store_with_baseline!(
        CounterActor,
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::clone(&new_seed),
        None,
    )
    .expect("reopened store");
    let reopened =
        root_store(harness.system(), "purge-live-new", reopened).await;
    let recovered = reopened
        .ask(StoreCommand::Recover)
        .await
        .expect("recover reopened store");
    assert!(
        matches!(
            recovered,
            StoreResponse::State(Some(state)) if state.value == 10
        ),
        "a purged prefix must recover the new baseline"
    );
    reopened
        .ask(persist_command(5, 15, None))
        .await
        .expect("persist after purge rebind");
    reopened.ask_stop().await.expect("stop reopened store");

    let restarted = store_with_baseline!(
        CounterActor,
        "store",
        prefix,
        manager,
        None,
        new_seed,
        None,
    )
    .expect("restarted store");
    let restarted =
        root_store(harness.system(), "purge-live-restarted", restarted).await;
    let recovered = restarted
        .ask(StoreCommand::Recover)
        .await
        .expect("recover restarted store");
    assert!(
        matches!(
            recovered,
            StoreResponse::State(Some(state)) if state.value == 15
        ),
        "events after the purge rebind must remain recoverable"
    );
    restarted.ask_stop().await.expect("stop restarted store");
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn purge_scopes_fences_live_stores_and_allows_rebinding_across_backends()
{
    assert_purge_scopes_fences_live_store(MemoryManager::default()).await;

    let sqlite_dir = tempfile::tempdir().expect("sqlite tempdir");
    let sqlite =
        SqliteManager::new(sqlite_dir.path(), Durability::Relaxed, None)
            .expect("sqlite manager");
    assert_purge_scopes_fences_live_store(sqlite).await;

    let rocksdb_dir = tempfile::tempdir().expect("rocksdb tempdir");
    let rocksdb =
        RocksDbManager::new(rocksdb_dir.path(), Durability::Relaxed, None)
            .expect("rocksdb manager");
    assert_purge_scopes_fences_live_store(rocksdb).await;
}

#[test(tokio::test)]
async fn purged_store_rebinds_new_initial_state_across_backends() {
    assert_purged_store_rebinds_baseline(MemoryManager::default()).await;

    let sqlite_dir = tempfile::tempdir().expect("sqlite tempdir");
    let sqlite =
        SqliteManager::new(sqlite_dir.path(), Durability::Relaxed, None)
            .expect("sqlite manager");
    assert_purged_store_rebinds_baseline(sqlite).await;

    let rocksdb_dir = tempfile::tempdir().expect("rocksdb tempdir");
    let rocksdb =
        RocksDbManager::new(rocksdb_dir.path(), Durability::Relaxed, None)
            .expect("rocksdb manager");
    assert_purged_store_rebinds_baseline(rocksdb).await;
}

fn assert_store_error<A>(result: Result<StoreResponse<A>, ActorError>)
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    assert!(
        matches!(result, Err(ActorError::StoreOperation { .. })),
        "expected a store error"
    );
}

fn assert_poisoned<T: std::fmt::Debug>(result: Result<T, ActorError>) {
    match result {
        Err(ActorError::StoreOperation { reason, .. }) => {
            assert!(
                reason.contains("poisoned"),
                "expected poisoned store, got {reason}"
            );
        }
        other => panic!("expected poisoned store error, got {other:?}"),
    }
}

#[derive(
    Debug, Clone, Default, PartialEq, Eq, BorshSerialize, BorshDeserialize,
)]
struct CounterState {
    value: i32,
}

#[derive(
    Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
)]
struct CounterEvent(i32);

impl Event for CounterEvent {}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CounterMessage {
    Add(i32),
    Get,
}

impl Message for CounterMessage {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CounterResponse {
    Done,
    Value(i32),
    Runtime(i32, u64),
}

impl Response for CounterResponse {}

macro_rules! direct_counter_actor {
    ($name:ident, $prune:expr) => {
        #[derive(Debug)]
        struct $name {
            state: Arc<CounterState>,
        }

        #[async_trait]
        impl Actor for $name {
            type Message = CounterMessage;
            type Response = CounterResponse;
            type Event = CounterEvent;
            type SinkEvent = Self::Event;
            type ChildError = ActorError;
            type ChildFault = ActorError;

            fn get_span(
                id: &str,
                _parent_span: Option<tracing::Span>,
            ) -> tracing::Span {
                info_span!("AcceptanceCounter", id = %id)
            }
        }

        #[async_trait]
        impl PersistentActor for $name {
            type InitParams = ();
            type State = CounterState;

            fn create_initial(_: ()) -> Self {
                Self {
                    state: Arc::new(CounterState::default()),
                }
            }

            fn prune_events_on_snapshot() -> bool {
                $prune
            }

            fn apply(
                state: Arc<Self::State>,
                event: &Self::Event,
            ) -> Result<Arc<Self::State>, ActorError> {
                let mut next = Arc::clone(&state);
                Arc::make_mut(&mut next).value += event.0;
                Ok(next)
            }

            fn state(&self) -> Arc<Self::State> {
                Arc::clone(&self.state)
            }

            fn set_state(&mut self, state: Arc<Self::State>) {
                self.state = state;
            }
        }

        #[async_trait]
        impl Handler<Self> for $name {
            async fn handle_message(
                &mut self,
                _sender: ActorPath,
                message: CounterMessage,
                ctx: &mut ActorContext<Self>,
            ) -> Result<CounterResponse, ActorError> {
                match message {
                    CounterMessage::Add(value) => {
                        self.persist(CounterEvent(value), ctx).await?;
                        Ok(CounterResponse::Done)
                    }
                    CounterMessage::Get => {
                        Ok(CounterResponse::Value(self.state.value))
                    }
                }
            }
        }
    };
}

direct_counter_actor!(CounterActor, false);
direct_counter_actor!(PruneCounterActor, true);

fn persist_command(
    value: i32,
    state: i32,
    snapshot_every: Option<u64>,
) -> StoreCommand<CounterActor> {
    StoreCommand::Persist {
        event: Arc::new(CounterEvent(value)),
        state: Arc::new(CounterState { value: state }),
        snapshot_every,
    }
}

fn prune_persist_command(
    value: i32,
    state: i32,
    snapshot_every: Option<u64>,
) -> StoreCommand<PruneCounterActor> {
    StoreCommand::Persist {
        event: Arc::new(CounterEvent(value)),
        state: Arc::new(CounterState { value: state }),
        snapshot_every,
    }
}

// ---------------------------------------------------------------------------
// Atomic fencing capabilities and controlled adoption races.
// ---------------------------------------------------------------------------

struct NoCasState {
    inner: MemoryStore,
}

impl State for NoCasState {
    fn name(&self) -> &str {
        State::name(&self.inner)
    }

    fn get(&self) -> Result<Vec<u8>, StoreError> {
        State::get(&self.inner)
    }

    fn put(&mut self, data: &[u8]) -> Result<(), StoreError> {
        State::put(&mut self.inner, data)
    }

    fn del(&mut self) -> Result<(), StoreError> {
        State::del(&mut self.inner)
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        State::purge(&mut self.inner)
    }
}

#[derive(Clone, Default)]
struct NoCasManager {
    inner: MemoryManager,
}

impl DbManager<MemoryStore, NoCasState> for NoCasManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.inner.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<NoCasState, StoreError> {
        Ok(NoCasState {
            inner: self.inner.create_state(name, prefix)?,
        })
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        self.inner.batch_writer()
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test]
fn concurrent_constructor_rejects_batch_without_atomic_cas() {
    let manager = NoCasManager::default();
    let result = store_with_baseline!(
        CounterActor,
        "store",
        "no_cas",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    );
    assert!(matches!(
        result,
        Err(StoreError::Store {
            operation: StoreOperation::CheckFence,
            ..
        })
    ));

    let events = manager
        .inner
        .create_collection("store_events", "no_cas")
        .expect("events handle");
    assert!(Collection::last(&events).expect("last").is_none());
    for name in ["store_states", "store_metadata", "store_fence"] {
        let state = manager
            .inner
            .create_state(name, "no_cas")
            .expect("state handle");
        assert!(matches!(
            State::get(&state),
            Err(StoreError::EntryNotFound { .. })
        ));
    }
}

#[derive(Debug, Default)]
struct GateState {
    entered: bool,
    released: bool,
}

#[derive(Debug, Default)]
struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
    enabled: AtomicBool,
}

impl Gate {
    fn arm(&self) {
        self.enabled.store(true, Ordering::Release);
    }

    fn pause(&self) {
        let mut state = self.state.lock().expect("gate lock");
        if state.entered {
            return;
        }
        state.entered = true;
        self.changed.notify_all();
        while !state.released {
            state = self.changed.wait(state).expect("gate wait");
        }
    }

    fn wait_entered(&self) -> bool {
        let mut state = self.state.lock().expect("gate lock");
        if !state.entered {
            let (next, _) = self
                .changed
                .wait_timeout(state, TEST_TIMEOUT)
                .expect("gate timeout");
            state = next;
        }
        state.entered
    }

    fn release(&self) {
        let mut state = self.state.lock().expect("gate lock");
        state.released = true;
        self.changed.notify_all();
    }
}

async fn wait_for_gate(gate: Arc<Gate>) -> bool {
    tokio::task::spawn_blocking(move || gate.wait_entered())
        .await
        .expect("gate waiter")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BatchTarget {
    Append,
    Snapshot,
    Prune,
    Purge,
}

impl BatchTarget {
    fn matches(self, ops: &[BatchOp<'_>]) -> bool {
        match self {
            Self::Append => {
                ops.iter().any(|op| matches!(op, BatchOp::PutEvent { .. }))
            }
            Self::Snapshot => {
                !ops.iter().any(|op| matches!(op, BatchOp::PutEvent { .. }))
                    && ops.iter().any(|op| {
                        matches!(
                            op,
                            BatchOp::PutState { store, .. }
                                if store.ends_with("_states")
                        )
                    })
            }
            Self::Prune => {
                ops.iter()
                    .any(|op| matches!(op, BatchOp::DeleteEventRange { .. }))
                    && !ops
                        .iter()
                        .any(|op| matches!(op, BatchOp::DeleteState { .. }))
            }
            Self::Purge => ops
                .iter()
                .any(|op| matches!(op, BatchOp::DeleteState { .. })),
        }
    }
}

struct GateBatch {
    manager: MemoryManager,
    inner: Box<dyn BatchWrite>,
    target: BatchTarget,
    gate: Arc<Gate>,
}

impl GateBatch {
    fn instrumental_fence_check(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        for op in ops {
            if let BatchOp::CheckFence { store, expected } = op {
                let fence = self.manager.create_state(store, prefix)?;
                let current =
                    State::get(&fence).map_err(|error| match error {
                        StoreError::EntryNotFound { .. } => injected_error(
                            StoreOperation::CheckFence,
                            "instrumental fence is missing",
                        ),
                        other => other,
                    })?;
                if current.as_slice() != *expected {
                    return Err(injected_error(
                        StoreOperation::CheckFence,
                        "instrumental fence mismatch",
                    ));
                }
            }
        }
        Ok(())
    }
}

impl BatchWrite for GateBatch {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        if self.target.matches(ops) && self.gate.enabled.load(Ordering::Acquire)
        {
            self.instrumental_fence_check(prefix, ops)?;
            self.gate.pause();
        }
        self.inner.write_batch(prefix, ops)
    }
}

#[derive(Clone)]
struct GateManager {
    inner: MemoryManager,
    target: BatchTarget,
    gate: Arc<Gate>,
}

impl GateManager {
    fn new(target: BatchTarget) -> (Self, Arc<Gate>) {
        let gate = Arc::new(Gate::default());
        (
            Self {
                inner: MemoryManager::default(),
                target,
                gate: Arc::clone(&gate),
            },
            gate,
        )
    }
}

impl DbManager<MemoryStore, MemoryStore> for GateManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.inner.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.inner.create_state(name, prefix)
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        self.inner.batch_writer().map(|inner| {
            Box::new(GateBatch {
                manager: self.inner.clone(),
                inner,
                target: self.target,
                gate: Arc::clone(&self.gate),
            }) as Box<dyn BatchWrite>
        })
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test(tokio::test)]
async fn append_fence_check_and_mutation_are_atomic_under_adoption() {
    let (manager, gate) = GateManager::new(BatchTarget::Append);
    let harness = TestSystem::start();
    let first = store_with_baseline!(
        CounterActor,
        "store",
        "append_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("first store");
    let first = root_store(harness.system(), "append-a", first).await;
    gate.arm();

    let writing = {
        let first = first.clone();
        tokio::spawn(
            async move { first.ask(persist_command(1, 1, None)).await },
        )
    };
    assert!(wait_for_gate(Arc::clone(&gate)).await);

    let second = store_with_baseline!(
        CounterActor,
        "store",
        "append_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("second store");
    let second = root_store(harness.system(), "append-b", second).await;
    second
        .ask(persist_command(9, 9, None))
        .await
        .expect("new owner append");
    let events = manager
        .inner
        .create_collection("store_events", "append_race")
        .expect("events");
    let before = Collection::get(&events, &event_key(0)).expect("new event");
    let metadata = manager
        .inner
        .create_state("store_metadata", "append_race")
        .expect("metadata");
    let metadata_before = State::get(&metadata).expect("metadata bytes");

    gate.release();
    assert_store_error(writing.await.expect("writing task"));
    assert_eq!(
        Collection::get(&events, &event_key(0)).expect("event"),
        before
    );
    assert_eq!(
        State::get(&metadata).expect("metadata bytes"),
        metadata_before
    );
    assert!(matches!(
        second
            .ask(StoreCommand::LastEvent)
            .await
            .expect("last event"),
        StoreResponse::LastEvent(Some(CounterEvent(9)))
    ));

    first.abort().await;
    second.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn snapshot_fence_check_and_mutation_are_atomic_under_adoption() {
    let (manager, gate) = GateManager::new(BatchTarget::Snapshot);
    let harness = TestSystem::start();
    let first = store_with_baseline!(
        CounterActor,
        "store",
        "snapshot_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("first store");
    let first = root_store(harness.system(), "snapshot-a", first).await;
    first
        .ask(persist_command(1, 1, None))
        .await
        .expect("initial append");
    gate.arm();

    let writing = {
        let first = first.clone();
        tokio::spawn(async move {
            first
                .ask(StoreCommand::Snapshot(Arc::new(CounterState {
                    value: 1,
                })))
                .await
        })
    };
    assert!(wait_for_gate(Arc::clone(&gate)).await);

    let second = store_with_baseline!(
        CounterActor,
        "store",
        "snapshot_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("second store");
    let second = root_store(harness.system(), "snapshot-b", second).await;
    second
        .ask(persist_command(2, 3, Some(1)))
        .await
        .expect("new owner event and snapshot");
    let states = manager
        .inner
        .create_state("store_states", "snapshot_race")
        .expect("states");
    let metadata = manager
        .inner
        .create_state("store_metadata", "snapshot_race")
        .expect("metadata");
    let state_before = State::get(&states).expect("state bytes");
    let metadata_before = State::get(&metadata).expect("metadata bytes");

    gate.release();
    assert_store_error(writing.await.expect("writing task"));
    assert_eq!(State::get(&states).expect("state bytes"), state_before);
    assert_eq!(
        State::get(&metadata).expect("metadata bytes"),
        metadata_before
    );
    assert!(matches!(
        second.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 3
    ));

    first.abort().await;
    second.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn prune_fence_check_and_delete_are_atomic_under_adoption() {
    let (manager, gate) = GateManager::new(BatchTarget::Prune);
    let harness = TestSystem::start();
    let first = store_with_baseline!(
        PruneCounterActor,
        "store",
        "prune_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("first store");
    let first = root_store(harness.system(), "prune-a", first).await;
    gate.arm();

    let writing = {
        let first = first.clone();
        tokio::spawn(async move {
            first.ask(prune_persist_command(1, 1, Some(1))).await
        })
    };
    assert!(wait_for_gate(Arc::clone(&gate)).await);

    let second = store_with_baseline!(
        PruneCounterActor,
        "store",
        "prune_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("second store");
    let second = root_store(harness.system(), "prune-b", second).await;
    second
        .ask(prune_persist_command(2, 3, None))
        .await
        .expect("new owner append");
    let events = manager
        .inner
        .create_collection("store_events", "prune_race")
        .expect("events");
    let zero = Collection::get(&events, &event_key(0)).expect("covered event");
    let one = Collection::get(&events, &event_key(1)).expect("tail event");

    gate.release();
    writing
        .await
        .expect("writing task")
        .expect("snapshot committed before pruning");
    assert_eq!(
        Collection::get(&events, &event_key(0)).expect("covered event"),
        zero
    );
    assert_eq!(
        Collection::get(&events, &event_key(1)).expect("tail event"),
        one
    );
    assert!(matches!(
        second.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 3
    ));

    first.abort().await;
    second.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn purge_fence_check_and_deletes_are_atomic_under_adoption() {
    let (manager, gate) = GateManager::new(BatchTarget::Purge);
    let harness = TestSystem::start();
    let first = store_with_baseline!(
        CounterActor,
        "store",
        "purge_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("first store");
    let first = root_store(harness.system(), "purge-a", first).await;
    first
        .ask(persist_command(1, 1, None))
        .await
        .expect("append");
    first
        .ask(StoreCommand::Snapshot(Arc::new(CounterState { value: 1 })))
        .await
        .expect("snapshot");
    gate.arm();

    let purging = {
        let first = first.clone();
        tokio::spawn(async move { first.ask(StoreCommand::Purge).await })
    };
    assert!(wait_for_gate(Arc::clone(&gate)).await);

    let second = store_with_baseline!(
        CounterActor,
        "store",
        "purge_race",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("second store");
    let second = root_store(harness.system(), "purge-b", second).await;
    second
        .ask(persist_command(2, 3, None))
        .await
        .expect("new owner append");
    let events = manager
        .inner
        .create_collection("store_events", "purge_race")
        .expect("events");
    let states = manager
        .inner
        .create_state("store_states", "purge_race")
        .expect("states");
    let metadata = manager
        .inner
        .create_state("store_metadata", "purge_race")
        .expect("metadata");
    let zero = Collection::get(&events, &event_key(0)).expect("event zero");
    let one = Collection::get(&events, &event_key(1)).expect("event one");
    let state_before = State::get(&states).expect("state bytes");
    let metadata_before = State::get(&metadata).expect("metadata bytes");

    gate.release();
    assert_store_error(purging.await.expect("purging task"));
    assert_eq!(
        Collection::get(&events, &event_key(0)).expect("event zero"),
        zero
    );
    assert_eq!(
        Collection::get(&events, &event_key(1)).expect("event one"),
        one
    );
    assert_eq!(State::get(&states).expect("state bytes"), state_before);
    assert_eq!(
        State::get(&metadata).expect("metadata bytes"),
        metadata_before
    );

    first.abort().await;
    second.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn displaced_snapshot_cannot_roll_back_pruned_owner() {
    let manager = MemoryManager::default();
    let harness = TestSystem::start();
    let first = store_with_baseline!(
        PruneCounterActor,
        "store",
        "old_snapshot",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("first store");
    let first = root_store(harness.system(), "old-a", first).await;
    first
        .ask(prune_persist_command(1, 1, Some(1)))
        .await
        .expect("first snapshot");

    let second = store_with_baseline!(
        PruneCounterActor,
        "store",
        "old_snapshot",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("second store");
    let second = root_store(harness.system(), "old-b", second).await;
    second
        .ask(prune_persist_command(2, 3, Some(1)))
        .await
        .expect("second snapshot");
    let states = manager
        .create_state("store_states", "old_snapshot")
        .expect("states");
    let metadata = manager
        .create_state("store_metadata", "old_snapshot")
        .expect("metadata");
    let state_before = State::get(&states).expect("state bytes");
    let metadata_before = State::get(&metadata).expect("metadata bytes");

    assert_store_error(
        first
            .ask(StoreCommand::Snapshot(Arc::new(CounterState { value: 1 })))
            .await,
    );
    assert_eq!(State::get(&states).expect("state bytes"), state_before);
    assert_eq!(
        State::get(&metadata).expect("metadata bytes"),
        metadata_before
    );

    first.abort().await;
    second.abort().await;
    let reopened = store_with_baseline!(
        PruneCounterActor,
        "store",
        "old_snapshot",
        manager,
        None,
        Arc::new(CounterState::default()),
        None,
    )
    .expect("reopened store");
    let reopened = root_store(harness.system(), "old-c", reopened).await;
    assert!(matches!(
        reopened.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 3
    ));
    assert!(matches!(
        reopened
            .ask(StoreCommand::NextEventNumber)
            .await
            .expect("counter"),
        StoreResponse::NextEventNumber(2)
    ));
    reopened.abort().await;
    harness.shutdown().await;
}

struct AdoptionState {
    inner: MemoryStore,
    first_get: AtomicBool,
    barrier: Arc<Barrier>,
    synchronize_first_get: bool,
}

impl State for AdoptionState {
    fn name(&self) -> &str {
        State::name(&self.inner)
    }

    fn get(&self) -> Result<Vec<u8>, StoreError> {
        let current = State::get(&self.inner);
        // Both adopters must observe the same value before either can CAS.
        // Gate only the fence: gating snapshots/metadata deadlocks the winner.
        if self.synchronize_first_get
            && self.first_get.swap(false, Ordering::AcqRel)
        {
            self.barrier.wait();
        }
        current
    }

    fn put(&mut self, data: &[u8]) -> Result<(), StoreError> {
        State::put(&mut self.inner, data)
    }

    fn del(&mut self) -> Result<(), StoreError> {
        State::del(&mut self.inner)
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        State::purge(&mut self.inner)
    }

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, StoreError> {
        self.inner.compare_and_swap(old, new)
    }
}

#[derive(Clone)]
struct AdoptionManager {
    inner: MemoryManager,
    barrier: Arc<Barrier>,
}

impl DbManager<MemoryStore, AdoptionState> for AdoptionManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.inner.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<AdoptionState, StoreError> {
        Ok(AdoptionState {
            inner: self.inner.create_state(name, prefix)?,
            first_get: AtomicBool::new(true),
            barrier: Arc::clone(&self.barrier),
            synchronize_first_get: name.ends_with("_fence"),
        })
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        self.inner.batch_writer()
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test]
fn two_simultaneous_adoptions_have_exactly_one_winner() {
    let barrier = Arc::new(Barrier::new(2));
    let manager = AdoptionManager {
        inner: MemoryManager::default(),
        barrier,
    };
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let manager = manager.clone();
        tasks.push(std::thread::spawn(move || {
            store_with_baseline!(
                CounterActor,
                "store",
                "adoption_race",
                manager,
                None,
                Arc::new(CounterState::default()),
                None,
            )
            .map(|_| ())
        }));
    }
    let results: Vec<_> = tasks
        .into_iter()
        .map(|task| task.join().expect("adoption thread"))
        .collect();
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(results.iter().filter(|result| result.is_err()).count(), 1);
}

// ---------------------------------------------------------------------------
// Real sequential compensation failures (no manually assigned poison flag).
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CompensationFaults {
    fail_snapshot_once: AtomicBool,
    fail_event_delete_once: AtomicBool,
    fail_metadata_once: AtomicBool,
    fail_metadata_purge_once: AtomicBool,
    metadata_failure_consumed: AtomicBool,
    fail_restore_once: AtomicBool,
}

#[derive(Clone)]
struct CompensationStore {
    inner: MemoryStore,
    name: String,
    faults: Arc<CompensationFaults>,
}

impl CompensationStore {
    fn state_put(&mut self, data: &[u8]) -> Result<(), StoreError> {
        if self.name.ends_with("_states") {
            if self.faults.fail_snapshot_once.swap(false, Ordering::AcqRel) {
                return Err(injected_error(
                    StoreOperation::Snapshot,
                    "injected new snapshot failure",
                ));
            }
            if self
                .faults
                .metadata_failure_consumed
                .load(Ordering::Acquire)
                && self.faults.fail_restore_once.swap(false, Ordering::AcqRel)
            {
                return Err(injected_error(
                    StoreOperation::Snapshot,
                    "injected previous snapshot restore failure",
                ));
            }
        }
        if self.name.ends_with("_metadata")
            && self.faults.fail_metadata_once.swap(false, Ordering::AcqRel)
        {
            self.faults
                .metadata_failure_consumed
                .store(true, Ordering::Release);
            return Err(injected_error(
                StoreOperation::EncodeMetadata,
                "injected metadata failure",
            ));
        }
        State::put(&mut self.inner, data)
    }
}

impl State for CompensationStore {
    fn name(&self) -> &str {
        State::name(&self.inner)
    }

    fn get(&self) -> Result<Vec<u8>, StoreError> {
        State::get(&self.inner)
    }

    fn put(&mut self, data: &[u8]) -> Result<(), StoreError> {
        self.state_put(data)
    }

    fn del(&mut self) -> Result<(), StoreError> {
        State::del(&mut self.inner)
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        if self.name.ends_with("_metadata")
            && self
                .faults
                .fail_metadata_purge_once
                .swap(false, Ordering::AcqRel)
        {
            return Err(injected_error(
                StoreOperation::Purge,
                "injected metadata purge failure",
            ));
        }
        State::purge(&mut self.inner)
    }

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, StoreError> {
        self.inner.compare_and_swap(old, new)
    }
}

impl Collection for CompensationStore {
    fn name(&self) -> &str {
        Collection::name(&self.inner)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        Collection::get(&self.inner, key)
    }

    fn put(&mut self, key: &str, data: &[u8]) -> Result<(), StoreError> {
        Collection::put(&mut self.inner, key, data)
    }

    fn del(&mut self, key: &str) -> Result<(), StoreError> {
        if self.name.ends_with("_events")
            && self
                .faults
                .fail_event_delete_once
                .swap(false, Ordering::AcqRel)
        {
            return Err(injected_error(
                StoreOperation::Delete,
                "injected orphan event delete failure",
            ));
        }
        Collection::del(&mut self.inner, key)
    }

    fn last(&self) -> Result<Option<(String, Vec<u8>)>, StoreError> {
        Collection::last(&self.inner)
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        Collection::purge(&mut self.inner)
    }

    fn iter<'a>(
        &'a self,
        reverse: bool,
    ) -> Result<CollectionIter<'a>, StoreError> {
        self.inner.iter(reverse)
    }
}

#[derive(Clone, Default)]
struct CompensationManager {
    inner: MemoryManager,
    faults: Arc<CompensationFaults>,
}

impl DbManager<CompensationStore, CompensationStore> for CompensationManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<CompensationStore, StoreError> {
        Ok(CompensationStore {
            inner: self.inner.create_collection(name, prefix)?,
            name: name.to_owned(),
            faults: Arc::clone(&self.faults),
        })
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<CompensationStore, StoreError> {
        Ok(CompensationStore {
            inner: self.inner.create_state(name, prefix)?,
            name: name.to_owned(),
            faults: Arc::clone(&self.faults),
        })
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test(tokio::test)]
async fn failed_snapshot_and_failed_event_delete_poison_sequential_store() {
    let manager = CompensationManager::default();
    let harness = TestSystem::start();
    let store = store_new!(
        CounterActor,
        "store",
        "orphan_poison",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
    )
    .expect("store");
    let store = root_store(harness.system(), "orphan-store", store).await;
    manager
        .faults
        .fail_snapshot_once
        .store(true, Ordering::Release);
    manager
        .faults
        .fail_event_delete_once
        .store(true, Ordering::Release);

    assert_poisoned(store.ask(persist_command(7, 7, Some(1))).await);
    let events = manager
        .inner
        .create_collection("store_events", "orphan_poison")
        .expect("events");
    let states = manager
        .inner
        .create_state("store_states", "orphan_poison")
        .expect("states");
    assert!(Collection::get(&events, &event_key(0)).is_ok());
    let baseline = State::get(&states).expect("baseline");
    assert!(matches!(
        store
            .ask(StoreCommand::NextEventNumber)
            .await
            .expect("counter"),
        StoreResponse::NextEventNumber(1)
    ));

    assert_poisoned(store.ask(persist_command(9, 9, None)).await);
    assert_poisoned(
        store
            .ask(StoreCommand::Snapshot(Arc::new(CounterState { value: 7 })))
            .await,
    );
    assert_poisoned(store.ask(StoreCommand::Purge).await);
    assert_eq!(State::get(&states).expect("baseline"), baseline);

    store.ask_stop().await.expect("stop");
    assert_eq!(
        State::get(&states).expect("baseline"),
        baseline,
        "pre-stop must not replay the orphan into a new snapshot"
    );

    let reopened = store_new!(
        CounterActor,
        "store",
        "orphan_poison",
        manager,
        None,
        Arc::new(CounterState::default()),
    )
    .expect("reopened store");
    let reopened =
        root_store(harness.system(), "orphan-reopened", reopened).await;
    assert!(matches!(
        reopened.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 7
    ));
    reopened.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn failed_metadata_and_failed_snapshot_restore_poison_store() {
    let manager = CompensationManager::default();
    let harness = TestSystem::start();
    let store = store_new!(
        CounterActor,
        "store",
        "restore_poison",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
    )
    .expect("store");
    let store = root_store(harness.system(), "restore-store", store).await;
    store
        .ask(persist_command(5, 5, None))
        .await
        .expect("append");
    manager
        .faults
        .fail_metadata_once
        .store(true, Ordering::Release);
    manager
        .faults
        .fail_restore_once
        .store(true, Ordering::Release);

    assert_poisoned(
        store
            .ask(StoreCommand::Snapshot(Arc::new(CounterState { value: 5 })))
            .await,
    );
    let states = manager
        .inner
        .create_state("store_states", "restore_poison")
        .expect("states");
    let newer_snapshot = State::get(&states).expect("new snapshot");
    assert_ne!(newer_snapshot, {
        let baseline = borsh::to_vec(&(CounterState::default(), 0_u64))
            .expect("baseline payload");
        let mut payload = 0_u64.to_le_bytes().to_vec();
        payload.extend_from_slice(&baseline);
        envelope(1, &payload)
    });

    assert_poisoned(store.ask(persist_command(1, 6, None)).await);
    assert_poisoned(store.ask(StoreCommand::Purge).await);
    store.ask_stop().await.expect("stop");
    assert_eq!(
        State::get(&states).expect("new snapshot"),
        newer_snapshot,
        "pre-stop must not mutate a store with a failed restore"
    );
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn sequential_purge_succeeds_and_poisons_on_failures() {
    // Success path without an atomic batch writer.
    let manager = CompensationManager::default();
    let harness = TestSystem::start();
    let store = store_new!(
        CounterActor,
        "store",
        "seq_purge_ok",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
    )
    .expect("store");
    let store = root_store(harness.system(), "seq-purge-ok", store).await;
    store
        .ask(persist_command(4, 4, None))
        .await
        .expect("persist");
    store
        .ask(StoreCommand::Purge)
        .await
        .expect("sequential purge");
    assert!(matches!(
        store.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 0
    ));
    assert!(matches!(
        store
            .ask(StoreCommand::NextEventNumber)
            .await
            .expect("counter"),
        StoreResponse::NextEventNumber(0)
    ));
    store.ask_stop().await.expect("stop");
    harness.shutdown().await;

    // A delete failure halfway through a sequential purge poisons the store.
    let manager = CompensationManager::default();
    let harness = TestSystem::start();
    let store = store_new!(
        CounterActor,
        "store",
        "seq_purge_delete_fail",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
    )
    .expect("store");
    let store =
        root_store(harness.system(), "seq-purge-delete-fail", store).await;
    store
        .ask(persist_command(4, 4, None))
        .await
        .expect("persist");
    manager
        .faults
        .fail_metadata_purge_once
        .store(true, Ordering::Release);
    assert_store_error(store.ask(StoreCommand::Purge).await);
    assert_poisoned(store.ask(persist_command(1, 1, None)).await);
    assert_poisoned(store.ask(StoreCommand::Purge).await);
    store.ask_stop().await.expect("stop poisoned store");
    harness.shutdown().await;

    // A baseline write failure after the deletes must also poison the store.
    let manager = CompensationManager::default();
    let harness = TestSystem::start();
    let store = store_new!(
        CounterActor,
        "store",
        "seq_purge_baseline_fail",
        manager.clone(),
        None,
        Arc::new(CounterState::default()),
    )
    .expect("store");
    let store =
        root_store(harness.system(), "seq-purge-baseline-fail", store).await;
    store
        .ask(persist_command(4, 4, None))
        .await
        .expect("persist");
    manager
        .faults
        .fail_snapshot_once
        .store(true, Ordering::Release);
    match store.ask(StoreCommand::Purge).await {
        Err(ActorError::StoreOperation {
            operation, reason, ..
        }) => {
            assert_eq!(operation, "purge");
            assert!(
                reason.contains("poisoned")
                    && reason.contains("coverage-0 baseline"),
                "unexpected baseline failure reason: {reason}"
            );
        }
        other => panic!("expected purge poison error, got {other:?}"),
    }
    assert_poisoned(store.ask(persist_command(1, 1, None)).await);
    store.ask_stop().await.expect("stop poisoned store");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Counter boundaries and runtime restoration on an up-to-date snapshot.
// ---------------------------------------------------------------------------

fn metadata_bytes(next_event_index: u64, state_counter: u64) -> Vec<u8> {
    let payload = borsh::to_vec(&(next_event_index, state_counter))
        .expect("metadata payload");
    envelope(1, &payload)
}

struct RecoveryBaselineActor {
    state: Arc<CounterState>,
    manager: MemoryManager,
}

impl std::fmt::Debug for RecoveryBaselineActor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecoveryBaselineActor")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Actor for RecoveryBaselineActor {
    type Message = CounterMessage;
    type Response = CounterResponse;
    type Event = CounterEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RecoveryBaselineActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let manager = self.manager.clone();
        self.start_store("store", Some("baseline_hook"), ctx, manager, None)
            .await
    }
}

#[async_trait]
impl PersistentActor for RecoveryBaselineActor {
    type InitParams = MemoryManager;
    type State = CounterState;

    fn create_initial(manager: MemoryManager) -> Self {
        Self {
            state: Arc::new(CounterState::default()),
            manager,
        }
    }

    fn recovery_baseline(&self) -> Option<Arc<Self::State>> {
        Some(Arc::new(CounterState { value: 100 }))
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = Arc::clone(&state);
        Arc::make_mut(&mut next).value += event.0;
        Ok(next)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}

#[async_trait]
impl Handler<Self> for RecoveryBaselineActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: CounterMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResponse, ActorError> {
        match message {
            CounterMessage::Add(value) => {
                self.persist(CounterEvent(value), ctx).await?;
                Ok(CounterResponse::Done)
            }
            CounterMessage::Get => Ok(CounterResponse::Value(self.state.value)),
        }
    }
}

#[test(tokio::test)]
async fn persistent_actor_recovery_baseline_hook_recovers_event_only_log() {
    let manager = MemoryManager::default();
    let mut events = manager
        .create_collection("store_events", "baseline_hook")
        .unwrap();
    let event =
        envelope(1, &borsh::to_vec(&CounterEvent(5)).expect("event bytes"));
    Collection::put(&mut events, &event_key(0), &event).unwrap();
    let mut metadata = manager
        .create_state("store_metadata", "baseline_hook")
        .unwrap();
    State::put(&mut metadata, &metadata_bytes(1, 0)).unwrap();

    let harness = TestSystem::start();
    let actor = harness
        .system()
        .create_root_actor(
            "baseline_hook_actor",
            RecoveryBaselineActor::initial(manager.clone()),
        )
        .await
        .expect("actor recovers from the recovery_baseline hook");
    assert_eq!(
        actor.ask(CounterMessage::Get).await.unwrap(),
        CounterResponse::Value(105)
    );
    assert_eq!(
        actor.ask(CounterMessage::Add(2)).await.unwrap(),
        CounterResponse::Done
    );
    assert_eq!(
        actor.ask(CounterMessage::Get).await.unwrap(),
        CounterResponse::Value(107)
    );
    actor.ask_stop().await.expect("stop");
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn counter_overflow_with_and_without_due_snapshot_writes_nothing() {
    for (case, cadence) in [("plain", None), ("due", Some(1))] {
        let manager = MemoryManager::default();
        let prefix = format!("overflow_{case}");
        let harness = TestSystem::start();
        let initial = store_new!(
            CounterActor,
            "store",
            &prefix,
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("initial store");
        let initial =
            root_store(harness.system(), "overflow-init", initial).await;
        initial.abort().await;

        let mut events = manager
            .create_collection("store_events", &prefix)
            .expect("events");
        let event = envelope(
            1,
            &borsh::to_vec(&CounterEvent(11)).expect("event payload"),
        );
        Collection::put(&mut events, &event_key(u64::MAX - 1), &event)
            .expect("boundary event");
        let mut metadata = manager
            .create_state("store_metadata", &prefix)
            .expect("metadata");
        State::put(&mut metadata, &metadata_bytes(u64::MAX, 0))
            .expect("boundary metadata");

        let store = store_new!(
            CounterActor,
            "store",
            &prefix,
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("boundary store");
        let store =
            root_store(harness.system(), "overflow-boundary", store).await;
        let result = store.ask(persist_command(1, 1, cadence)).await;
        match result {
            Err(ActorError::StoreOperation { reason, .. }) => {
                assert!(reason.contains("overflow"), "unexpected {reason}");
            }
            other => panic!("expected overflow, got {other:?}"),
        }
        assert!(matches!(
            store
                .ask(StoreCommand::NextEventNumber)
                .await
                .expect("counter"),
            StoreResponse::NextEventNumber(u64::MAX)
        ));
        assert!(matches!(
            Collection::get(&events, &event_key(u64::MAX)),
            Err(StoreError::EntryNotFound { .. })
        ));
        store.abort().await;
        harness.shutdown().await;
    }
}

#[derive(Debug, Clone, Default)]
struct RuntimeState {
    persisted: i32,
    runtime: u64,
}

impl BorshSerialize for RuntimeState {
    fn serialize<W: std::io::Write>(
        &self,
        writer: &mut W,
    ) -> std::io::Result<()> {
        BorshSerialize::serialize(&self.persisted, writer)
    }
}

impl BorshDeserialize for RuntimeState {
    fn deserialize_reader<R: std::io::Read>(
        reader: &mut R,
    ) -> std::io::Result<Self> {
        Ok(Self {
            persisted: i32::deserialize_reader(reader)?,
            runtime: 0,
        })
    }
}

static RUNTIME_RESTORE_CALLS: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone)]
struct RuntimeInit {
    manager: MemoryManager,
    prefix: &'static str,
    runtime: u64,
}

struct RuntimeActor {
    state: Arc<RuntimeState>,
    manager: MemoryManager,
    prefix: &'static str,
}

impl std::fmt::Debug for RuntimeActor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RuntimeActor")
            .field("state", &self.state)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Actor for RuntimeActor {
    type Message = CounterMessage;
    type Response = CounterResponse;
    type Event = CounterEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RuntimeActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.start_store(
            "store",
            Some(self.prefix),
            ctx,
            self.manager.clone(),
            None,
        )
        .await
    }
}

#[async_trait]
impl PersistentActor for RuntimeActor {
    type InitParams = RuntimeInit;
    type State = RuntimeState;

    fn create_initial(params: RuntimeInit) -> Self {
        Self {
            state: Arc::new(RuntimeState {
                persisted: 0,
                runtime: params.runtime,
            }),
            manager: params.manager,
            prefix: params.prefix,
        }
    }

    fn snapshot_every() -> Option<u64> {
        Some(1)
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = Arc::clone(&state);
        Arc::make_mut(&mut next).persisted += event.0;
        Ok(next)
    }

    fn restore_runtime(
        base: Arc<Self::State>,
        live: &Self::State,
    ) -> Arc<Self::State> {
        RUNTIME_RESTORE_CALLS.fetch_add(1, Ordering::AcqRel);
        Arc::new(RuntimeState {
            persisted: base.persisted,
            runtime: live.runtime,
        })
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}

#[async_trait]
impl Handler<Self> for RuntimeActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: CounterMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResponse, ActorError> {
        match message {
            CounterMessage::Add(value) => {
                self.persist(CounterEvent(value), ctx).await?;
                Ok(CounterResponse::Done)
            }
            CounterMessage::Get => Ok(CounterResponse::Runtime(
                self.state.persisted,
                self.state.runtime,
            )),
        }
    }
}

#[test(tokio::test)]
async fn up_to_date_snapshot_restores_runtime_exactly_once() {
    let manager = MemoryManager::default();
    let harness = TestSystem::start();
    let init = || RuntimeInit {
        manager: manager.clone(),
        prefix: "runtime_current",
        runtime: 73,
    };
    let actor = harness
        .system()
        .create_root_actor("runtime", RuntimeActor::initial(init()))
        .await
        .expect("initial actor");
    actor.ask(CounterMessage::Add(6)).await.expect("persist");
    actor.ask_stop().await.expect("graceful stop");

    RUNTIME_RESTORE_CALLS.store(0, Ordering::Release);
    let actor = harness
        .system()
        .create_root_actor("runtime", RuntimeActor::initial(init()))
        .await
        .expect("reopened actor");
    assert_eq!(
        actor.ask(CounterMessage::Get).await.expect("get"),
        CounterResponse::Runtime(6, 73)
    );
    assert_eq!(RUNTIME_RESTORE_CALLS.load(Ordering::Acquire), 1);
    actor.ask_stop().await.expect("stop");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Corrupt Borsh lengths and strict current-envelope decoding.
// ---------------------------------------------------------------------------

static TRACK_ALLOCATIONS: AtomicBool = AtomicBool::new(false);
static LARGEST_TRACKED_ALLOCATION: AtomicUsize = AtomicUsize::new(0);
static TRACKED_ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static TRACKED_BYTES: AtomicUsize = AtomicUsize::new(0);
static ALLOC_TEST_LOCK: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

struct AllocationMonitor;

unsafe impl GlobalAlloc for AllocationMonitor {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACK_ALLOCATIONS.load(Ordering::Relaxed) {
            LARGEST_TRACKED_ALLOCATION
                .fetch_max(layout.size(), Ordering::Relaxed);
            TRACKED_ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            TRACKED_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(
        &self,
        pointer: *mut u8,
        layout: Layout,
        new_size: usize,
    ) -> *mut u8 {
        if TRACK_ALLOCATIONS.load(Ordering::Relaxed) {
            LARGEST_TRACKED_ALLOCATION.fetch_max(new_size, Ordering::Relaxed);
            TRACKED_ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            TRACKED_BYTES.fetch_add(new_size, Ordering::Relaxed);
        }
        unsafe { System.realloc(pointer, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL_ALLOCATOR: AllocationMonitor = AllocationMonitor;

struct AllocationTrackingGuard;

impl AllocationTrackingGuard {
    fn start() -> Self {
        LARGEST_TRACKED_ALLOCATION.store(0, Ordering::Release);
        TRACKED_ALLOCATIONS.store(0, Ordering::Release);
        TRACKED_BYTES.store(0, Ordering::Release);
        TRACK_ALLOCATIONS.store(true, Ordering::Release);
        Self
    }

    fn bytes() -> usize {
        TRACKED_BYTES.load(Ordering::Acquire)
    }
}

impl Drop for AllocationTrackingGuard {
    fn drop(&mut self) {
        TRACK_ALLOCATIONS.store(false, Ordering::Release);
    }
}

#[derive(Debug, Clone, Default, BorshSerialize, BorshDeserialize)]
struct BlobState {
    bytes: Vec<u8>,
    text: String,
}

#[derive(
    Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
)]
struct BlobEvent {
    bytes: Vec<u8>,
    text: String,
}

impl Event for BlobEvent {}

#[derive(Debug)]
struct BlobActor {
    state: Arc<BlobState>,
}

#[async_trait]
impl Actor for BlobActor {
    type Message = CounterMessage;
    type Response = CounterResponse;
    type Event = BlobEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BlobActor", id = %id)
    }
}

#[async_trait]
impl PersistentActor for BlobActor {
    type InitParams = ();
    type State = BlobState;

    fn create_initial(_: ()) -> Self {
        Self {
            state: Arc::new(BlobState::default()),
        }
    }

    fn apply(
        state: Arc<Self::State>,
        _event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        Ok(state)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}

#[async_trait]
impl Handler<Self> for BlobActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: CounterMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResponse, ActorError> {
        Ok(CounterResponse::Value(0))
    }
}

#[derive(Clone, Copy, Debug)]
enum CorruptRecord {
    Event,
    Snapshot,
}

#[derive(Clone, Copy, Debug)]
enum CorruptContainer {
    Vec,
    String,
}

fn corrupt_blob(record: CorruptRecord, container: CorruptContainer) -> Vec<u8> {
    let mut payload = Vec::new();
    if matches!(record, CorruptRecord::Snapshot) {
        payload.extend_from_slice(&0_u64.to_le_bytes());
    }
    match container {
        CorruptContainer::Vec => {
            payload.extend_from_slice(&u32::MAX.to_le_bytes());
            payload.extend_from_slice(&0_u32.to_le_bytes());
        }
        CorruptContainer::String => {
            payload.extend_from_slice(&0_u32.to_le_bytes());
            payload.extend_from_slice(&u32::MAX.to_le_bytes());
        }
    }
    if matches!(record, CorruptRecord::Snapshot) {
        payload.extend_from_slice(&0_u64.to_le_bytes());
    }
    envelope(1, &payload)
}

#[test(tokio::test)]
async fn tiny_records_with_huge_borsh_lengths_fail_without_large_allocation() {
    let _alloc_guard = ALLOC_TEST_LOCK.lock().await;
    for record in [CorruptRecord::Event, CorruptRecord::Snapshot] {
        for container in [CorruptContainer::Vec, CorruptContainer::String] {
            let manager = MemoryManager::default();
            let prefix = format!("blob_{record:?}_{container:?}");
            let harness = TestSystem::start();
            let store = store_new!(
                BlobActor,
                "store",
                &prefix,
                manager.clone(),
                None,
                Arc::new(BlobState::default()),
            )
            .expect("store");
            let store = root_store(harness.system(), "blob", store).await;
            let bytes = corrupt_blob(record, container);
            assert!(bytes.len() < 64, "fixture must stay tiny");
            let tracking = AllocationTrackingGuard::start();
            let result = match record {
                CorruptRecord::Event => {
                    let mut events = manager
                        .create_collection("store_events", &prefix)
                        .expect("events");
                    Collection::put(&mut events, &event_key(0), &bytes)
                        .expect("corrupt event");
                    store.ask(StoreCommand::LastEvent).await
                }
                CorruptRecord::Snapshot => {
                    let mut states = manager
                        .create_state("store_states", &prefix)
                        .expect("states");
                    State::put(&mut states, &bytes).expect("corrupt snapshot");
                    store.ask(StoreCommand::Recover).await
                }
            };
            drop(tracking);
            match result {
                Err(ActorError::StoreOperation { operation, .. }) => {
                    let expected = match record {
                        CorruptRecord::Event => "decode_event",
                        CorruptRecord::Snapshot => "decode_state",
                    };
                    assert_eq!(operation, expected);
                }
                other => panic!(
                    "corrupt {record:?} {container:?} decoded: {other:?}"
                ),
            }
            let largest = LARGEST_TRACKED_ALLOCATION.load(Ordering::Acquire);
            assert!(
                largest <= 8 * 1024 * 1024,
                "{record:?} {container:?} allocated {largest} bytes from a \
                 tiny malicious record"
            );
            store.abort().await;
            harness.shutdown().await;
        }
    }
}

#[test(tokio::test)]
async fn oversized_event_and_snapshot_are_rejected_before_large_allocation() {
    const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
    let _alloc_guard = ALLOC_TEST_LOCK.lock().await;

    for with_key in [false, true] {
        let key = with_key.then(|| EncryptedKey::new(&[21_u8; 32]).unwrap());
        let manager = MemoryManager::default();
        let prefix = format!("oversize_{with_key}");
        let harness = TestSystem::start();
        let store = store_new!(
            BlobActor,
            "store",
            &prefix,
            manager.clone(),
            key,
            Arc::new(BlobState::default()),
        )
        .expect("store");
        let store = root_store(harness.system(), "oversize", store).await;

        let persist = StoreCommand::Persist {
            event: Arc::new(BlobEvent {
                bytes: vec![0u8; MAX_RECORD_BYTES + 1],
                text: String::new(),
            }),
            state: Arc::new(BlobState::default()),
            snapshot_every: None,
        };
        let tracking = AllocationTrackingGuard::start();
        let result = store.ask(persist).await;
        drop(tracking);
        match result {
            Err(ActorError::StoreOperation { operation, .. }) => {
                assert_eq!(operation, "encode_event");
            }
            other => panic!("oversized event was accepted: {other:?}"),
        }
        let largest = LARGEST_TRACKED_ALLOCATION.load(Ordering::Acquire);
        assert!(
            largest <= 8 * 1024 * 1024,
            "oversized event rejected after {largest} byte allocation              (with_key={with_key})"
        );

        let snapshot = StoreCommand::Snapshot(Arc::new(BlobState {
            bytes: vec![0u8; MAX_RECORD_BYTES + 1],
            text: String::new(),
        }));
        let tracking = AllocationTrackingGuard::start();
        let result = store.ask(snapshot).await;
        drop(tracking);
        match result {
            Err(ActorError::StoreOperation { operation, .. }) => {
                assert_eq!(operation, "encode_actor");
            }
            other => panic!("oversized snapshot was accepted: {other:?}"),
        }
        let largest = LARGEST_TRACKED_ALLOCATION.load(Ordering::Acquire);
        assert!(
            largest <= 8 * 1024 * 1024,
            "oversized snapshot rejected after {largest} byte allocation              (with_key={with_key})"
        );
        store.abort().await;
        harness.shutdown().await;
    }
}

#[test(tokio::test)]
async fn encoded_record_allocations_stay_bounded_for_plain_and_encrypted() {
    let _alloc_guard = ALLOC_TEST_LOCK.lock().await;
    for with_key in [false, true] {
        let key = with_key.then(|| EncryptedKey::new(&[31_u8; 32]).unwrap());
        let manager = MemoryManager::default();
        let prefix = format!("alloc_records_{with_key}");
        let harness = TestSystem::start();
        let initial = BlobState {
            bytes: vec![7u8; 16 * 1024],
            text: "x".repeat(1024),
        };
        let store = store_new!(
            BlobActor,
            "store",
            &prefix,
            manager.clone(),
            key.clone(),
            Arc::new(initial.clone()),
        )
        .expect("store");
        let store = root_store(harness.system(), "alloc-records", store).await;

        let event = BlobEvent {
            bytes: vec![9u8; 16 * 1024],
            text: "e".repeat(512),
        };
        let persist = StoreCommand::Persist {
            event: Arc::new(event),
            state: Arc::new(initial.clone()),
            snapshot_every: None,
        };
        let tracking = AllocationTrackingGuard::start();
        let result = store.ask(persist).await;
        drop(tracking);
        assert!(matches!(result, Ok(StoreResponse::Persisted)));
        let largest = LARGEST_TRACKED_ALLOCATION.load(Ordering::Acquire);
        let bytes = AllocationTrackingGuard::bytes();
        assert!(
            largest <= 256 * 1024,
            "persist recorded a {largest} byte allocation              (with_key={with_key})"
        );
        assert!(
            bytes <= 4 * 1024 * 1024,
            "persist allocated {bytes} bytes for a small record              (with_key={with_key})"
        );

        let tracking = AllocationTrackingGuard::start();
        let result = store
            .ask(StoreCommand::Snapshot(Arc::new(initial.clone())))
            .await;
        drop(tracking);
        assert!(matches!(result, Ok(StoreResponse::Snapshotted)));
        let bytes = AllocationTrackingGuard::bytes();
        assert!(
            bytes <= 4 * 1024 * 1024,
            "snapshot allocated {bytes} bytes for a small state              (with_key={with_key})"
        );
        store.ask_stop().await.expect("stop store");

        let reopened = store_new!(
            BlobActor,
            "store",
            &prefix,
            manager,
            key,
            Arc::new(BlobState::default()),
        )
        .expect("reopen");
        let reopened =
            root_store(harness.system(), "alloc-recover", reopened).await;
        let tracking = AllocationTrackingGuard::start();
        let recovered = reopened.ask(StoreCommand::Recover).await;
        drop(tracking);
        assert!(matches!(
            recovered,
            Ok(StoreResponse::State(Some(state)))
                if state.bytes == initial.bytes && state.text == initial.text
        ));
        let bytes = AllocationTrackingGuard::bytes();
        assert!(
            bytes <= 4 * 1024 * 1024,
            "recover allocated {bytes} bytes for a small snapshot              (with_key={with_key})"
        );
        reopened.abort().await;
        harness.shutdown().await;
    }
}

#[derive(Clone, Copy, Debug)]
enum RecordKind {
    Event,
    Snapshot,
    Metadata,
}

#[derive(Clone, Copy, Debug)]
enum Downgrade {
    PreviousMagic,
    Headerless,
}

#[test(tokio::test)]
async fn encrypted_records_reject_previous_magic_and_headerless_downgrades() {
    for kind in [
        RecordKind::Event,
        RecordKind::Snapshot,
        RecordKind::Metadata,
    ] {
        for downgrade in [Downgrade::PreviousMagic, Downgrade::Headerless] {
            let manager = MemoryManager::default();
            let prefix = format!("downgrade_{kind:?}_{downgrade:?}");
            let key = EncryptedKey::new(&[41_u8; 32]).expect("key");
            let harness = TestSystem::start();
            let store = store_new!(
                CounterActor,
                "store",
                &prefix,
                manager.clone(),
                Some(key),
                Arc::new(CounterState::default()),
            )
            .expect("store");
            let store = root_store(harness.system(), "downgrade", store).await;
            if matches!(kind, RecordKind::Event) {
                store
                    .ask(persist_command(3, 3, None))
                    .await
                    .expect("append");
            }

            match kind {
                RecordKind::Event => {
                    let mut events = manager
                        .create_collection("store_events", &prefix)
                        .expect("events");
                    let mut raw = Collection::get(&events, &event_key(0))
                        .expect("current event");
                    assert_eq!(&raw[..4], b"AVE\x01");
                    raw = match downgrade {
                        Downgrade::PreviousMagic => {
                            raw[3] = 0;
                            raw
                        }
                        Downgrade::Headerless => raw[8..].to_vec(),
                    };
                    Collection::put(&mut events, &event_key(0), &raw)
                        .expect("downgraded event");
                    let result = store.ask(StoreCommand::LastEvent).await;
                    assert!(matches!(
                        result,
                        Err(ActorError::StoreOperation { operation, .. })
                            if operation == "decode_event"
                    ));
                }
                RecordKind::Snapshot => {
                    let mut states = manager
                        .create_state("store_states", &prefix)
                        .expect("states");
                    let mut raw =
                        State::get(&states).expect("current snapshot");
                    assert_eq!(&raw[..4], b"AVE\x01");
                    raw = match downgrade {
                        Downgrade::PreviousMagic => {
                            raw[3] = 0;
                            raw
                        }
                        Downgrade::Headerless => raw[8..].to_vec(),
                    };
                    State::put(&mut states, &raw).expect("downgraded snapshot");
                    let result = store.ask(StoreCommand::Recover).await;
                    assert!(matches!(
                        result,
                        Err(ActorError::StoreOperation { operation, .. })
                            if operation == "decode_state"
                    ));
                }
                RecordKind::Metadata => {
                    let mut metadata = manager
                        .create_state("store_metadata", &prefix)
                        .expect("metadata");
                    let mut raw =
                        State::get(&metadata).expect("current metadata");
                    assert_eq!(&raw[..4], b"AVE\x01");
                    raw = match downgrade {
                        Downgrade::PreviousMagic => {
                            raw[3] = 0;
                            raw
                        }
                        Downgrade::Headerless => raw[8..].to_vec(),
                    };
                    State::put(&mut metadata, &raw)
                        .expect("downgraded metadata");
                    store.abort().await;
                    let reopened = store_new!(
                        CounterActor,
                        "store",
                        &prefix,
                        manager.clone(),
                        Some(EncryptedKey::new(&[41_u8; 32]).expect("key")),
                        Arc::new(CounterState::default()),
                    );
                    assert!(matches!(
                        reopened,
                        Err(StoreError::Store {
                            operation: StoreOperation::DecodeMetadata,
                            ..
                        })
                    ));
                }
            }
            if !matches!(kind, RecordKind::Metadata) {
                store.abort().await;
            }
            harness.shutdown().await;
        }
    }
}

// ---------------------------------------------------------------------------
// Purge delete failures and transient-error retries.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum DeleteTarget {
    Events,
    Snapshot,
    Metadata,
}

struct DeleteBatch {
    inner: Box<dyn BatchWrite>,
    target: DeleteTarget,
    armed: Arc<AtomicBool>,
}

impl BatchWrite for DeleteBatch {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        let matched = ops.iter().any(|op| match (self.target, op) {
            (
                DeleteTarget::Events,
                BatchOp::PurgeEvents { .. } | BatchOp::DeleteEventRange { .. },
            ) => true,
            (DeleteTarget::Snapshot, BatchOp::DeleteState { store }) => {
                store.ends_with("_states")
            }
            (DeleteTarget::Metadata, BatchOp::DeleteState { store }) => {
                store.ends_with("_metadata")
            }
            _ => false,
        });
        if matched && self.armed.swap(false, Ordering::AcqRel) {
            return Err(injected_error(
                StoreOperation::ExecuteBatch,
                "injected purge delete failure",
            ));
        }
        self.inner.write_batch(prefix, ops)
    }
}

#[derive(Clone)]
struct DeleteManager {
    inner: MemoryManager,
    target: DeleteTarget,
    armed: Arc<AtomicBool>,
}

impl DeleteManager {
    fn new(target: DeleteTarget) -> Self {
        Self {
            inner: MemoryManager::default(),
            target,
            armed: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl DbManager<MemoryStore, MemoryStore> for DeleteManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.inner.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.inner.create_state(name, prefix)
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        self.inner.batch_writer().map(|inner| {
            Box::new(DeleteBatch {
                inner,
                target: self.target,
                armed: Arc::clone(&self.armed),
            }) as Box<dyn BatchWrite>
        })
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test(tokio::test)]
async fn every_purge_delete_failure_preserves_data_and_allows_retry() {
    for target in [
        DeleteTarget::Events,
        DeleteTarget::Snapshot,
        DeleteTarget::Metadata,
    ] {
        let manager = DeleteManager::new(target);
        let harness = TestSystem::start();
        let store = store_new!(
            CounterActor,
            "store",
            "delete_failure",
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("store");
        let store = root_store(harness.system(), "delete-failure", store).await;
        store
            .ask(persist_command(8, 8, None))
            .await
            .expect("append");
        store
            .ask(StoreCommand::Snapshot(Arc::new(CounterState { value: 8 })))
            .await
            .expect("snapshot");

        let events = manager
            .inner
            .create_collection("store_events", "delete_failure")
            .expect("events");
        let states = manager
            .inner
            .create_state("store_states", "delete_failure")
            .expect("states");
        let metadata = manager
            .inner
            .create_state("store_metadata", "delete_failure")
            .expect("metadata");
        let fence = manager
            .inner
            .create_state("store_fence", "delete_failure")
            .expect("fence");
        let event_before =
            Collection::get(&events, &event_key(0)).expect("event bytes");
        let state_before = State::get(&states).expect("state bytes");
        let metadata_before = State::get(&metadata).expect("metadata bytes");
        let fence_before = State::get(&fence).expect("fence bytes");

        manager.armed.store(true, Ordering::Release);
        assert_store_error(store.ask(StoreCommand::Purge).await);
        assert_eq!(
            Collection::get(&events, &event_key(0)).expect("event bytes"),
            event_before
        );
        assert_eq!(State::get(&states).expect("state bytes"), state_before);
        assert_eq!(
            State::get(&metadata).expect("metadata bytes"),
            metadata_before
        );
        assert_eq!(State::get(&fence).expect("fence bytes"), fence_before);
        assert!(matches!(
            store
                .ask(StoreCommand::NextEventNumber)
                .await
                .expect("counter"),
            StoreResponse::NextEventNumber(1)
        ));

        store
            .ask(StoreCommand::Purge)
            .await
            .expect("retry after transient delete failure");
        assert!(matches!(
            store.ask(StoreCommand::Recover).await.expect("recover"),
            StoreResponse::State(Some(state)) if state.value == 0
        ));
        assert!(matches!(
            store
                .ask(StoreCommand::NextEventNumber)
                .await
                .expect("counter"),
            StoreResponse::NextEventNumber(0)
        ));
        store.abort().await;
        harness.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Store initialization also stays off the async runtime workers.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct ManagedCounterActor {
    state: Arc<CounterState>,
}

#[async_trait]
impl Actor for ManagedCounterActor {
    type Message = CounterMessage;
    type Response = CounterResponse;
    type Event = CounterEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ManagedCounter", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let manager: GateManager = ctx
            .system()
            .get_helper("gated_db")
            .expect("gated database helper");
        self.start_store("store", None, ctx, manager, None).await
    }
}

#[async_trait]
impl PersistentActor for ManagedCounterActor {
    type InitParams = ();
    type State = CounterState;

    fn create_initial(_: ()) -> Self {
        Self {
            state: Arc::new(CounterState::default()),
        }
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = Arc::clone(&state);
        Arc::make_mut(&mut next).value += event.0;
        Ok(next)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}

#[async_trait]
impl Handler<Self> for ManagedCounterActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: CounterMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResponse, ActorError> {
        match message {
            CounterMessage::Add(value) => {
                self.persist(CounterEvent(value), ctx).await?;
                Ok(CounterResponse::Done)
            }
            CounterMessage::Get => Ok(CounterResponse::Value(self.state.value)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Ping;

impl Message for Ping {}

async fn blocked_baseline_does_not_block_runtime() {
    let (manager, gate) = GateManager::new(BatchTarget::Snapshot);
    gate.arm();
    let harness = TestSystem::start();
    harness.system().add_helper("gated_db", manager);
    let probe = TestProbe::<Ping>::new();
    let independent = probe
        .spawn(harness.system(), "independent")
        .await
        .expect("independent actor");
    let creating = {
        let system = harness.system().clone();
        tokio::spawn(async move {
            system
                .create_root_actor("managed", ManagedCounterActor::initial(()))
                .await
        })
    };
    assert!(wait_for_gate(Arc::clone(&gate)).await);

    let ping = timeout(Duration::from_secs(1), independent.ask(Ping)).await;
    gate.release();
    ping.expect("independent actor timed out")
        .expect("independent actor response");
    probe
        .expect_msg(Duration::from_secs(1))
        .await
        .expect("ping");
    let actor = creating
        .await
        .expect("creation task")
        .expect("persistent actor");
    actor.ask(CounterMessage::Add(4)).await.expect("append");
    assert_eq!(
        actor.ask(CounterMessage::Get).await.expect("get"),
        CounterResponse::Value(4)
    );
    actor.ask_stop().await.expect("actor stop");
    independent.ask_stop().await.expect("independent stop");
    harness.shutdown().await;
}

#[test]
fn blocked_baseline_progresses_on_one_multithread_runtime_worker() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(blocked_baseline_does_not_block_runtime());
}

#[test]
fn blocked_baseline_progresses_on_current_thread_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(blocked_baseline_does_not_block_runtime());
}

// ---------------------------------------------------------------------------
// Real process crashes around the purge batch and its reset baseline.
// ---------------------------------------------------------------------------

const PROCESS_CHILD_MODE: &str = "AVE_STORE_ACCEPTANCE_CHILD_MODE";
const PROCESS_DATABASE: &str = "AVE_STORE_ACCEPTANCE_DATABASE";
const PROCESS_PARENT_MARKER: &str = "AVE_STORE_ACCEPTANCE_PARENT_MARKER";
const PROCESS_RESULT_MARKER: &str = "AVE_STORE_ACCEPTANCE_RESULT_MARKER";

#[derive(Clone, Copy, Debug)]
enum CrashPoint {
    BeforePurgeBatch,
    AfterPurgeBatch,
    AfterResetBaseline,
}

#[derive(Default)]
struct LifecycleHooks {
    parent_pre_stop: AtomicUsize,
    snapshot_batches: AtomicUsize,
}

#[derive(Clone)]
struct CrashManager {
    inner: SqliteManager,
    point: CrashPoint,
    armed: Arc<AtomicBool>,
    hooks: Arc<LifecycleHooks>,
}

struct CrashBatch {
    inner: Box<dyn BatchWrite>,
    point: CrashPoint,
    armed: Arc<AtomicBool>,
    hooks: Arc<LifecycleHooks>,
}

impl CrashBatch {
    fn is_purge(ops: &[BatchOp<'_>]) -> bool {
        ops.iter().any(|op| {
            matches!(
                op,
                BatchOp::PurgeEvents { .. } | BatchOp::DeleteEventRange { .. }
            )
        }) && ops.iter().any(|op| {
            matches!(
                op,
                BatchOp::DeleteState { store }
                    if store.ends_with("_metadata")
            )
        })
    }

    fn is_plain_snapshot(ops: &[BatchOp<'_>]) -> bool {
        !ops.iter().any(|op| matches!(op, BatchOp::PutEvent { .. }))
            && ops.iter().any(|op| {
                matches!(
                    op,
                    BatchOp::PutState { store, .. }
                        if store.ends_with("_states")
                )
            })
    }
}

impl BatchWrite for CrashBatch {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        let purge = Self::is_purge(ops);
        let snapshot = Self::is_plain_snapshot(ops);
        if snapshot {
            self.hooks.snapshot_batches.fetch_add(1, Ordering::AcqRel);
        }
        if !self.armed.load(Ordering::Acquire) {
            return self.inner.write_batch(prefix, ops);
        }

        match self.point {
            CrashPoint::BeforePurgeBatch if purge => std::process::abort(),
            CrashPoint::AfterPurgeBatch if purge => {
                self.inner.write_batch(prefix, ops)?;
                std::process::abort();
            }
            CrashPoint::AfterResetBaseline if snapshot => {
                self.inner.write_batch(prefix, ops)?;
                std::process::abort();
            }
            _ => {}
        }
        self.inner.write_batch(prefix, ops)
    }
}

impl DbManager<SqliteCollection, SqliteCollection> for CrashManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<SqliteCollection, StoreError> {
        self.inner.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<SqliteCollection, StoreError> {
        self.inner.create_state(name, prefix)
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        self.inner.batch_writer().map(|inner| {
            Box::new(CrashBatch {
                inner,
                point: self.point,
                armed: Arc::clone(&self.armed),
                hooks: Arc::clone(&self.hooks),
            }) as Box<dyn BatchWrite>
        })
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }

    fn stop(self) -> Result<(), StoreError> {
        self.inner.stop()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum LifecycleMessage {
    Add(i32),
    Snapshot,
    Purge,
}

impl Message for LifecycleMessage {}

struct LifecycleInit {
    manager: CrashManager,
    hooks: Arc<LifecycleHooks>,
    parent_marker: PathBuf,
}

struct LifecycleActor {
    state: Arc<CounterState>,
    manager: CrashManager,
    hooks: Arc<LifecycleHooks>,
    parent_marker: PathBuf,
}

impl std::fmt::Debug for LifecycleActor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LifecycleActor")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Actor for LifecycleActor {
    type Message = LifecycleMessage;
    type Response = CounterResponse;
    type Event = CounterEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("ProcessLifecycleActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.start_store(
            "store",
            Some("process"),
            ctx,
            self.manager.clone(),
            None,
        )
        .await
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.hooks.parent_pre_stop.fetch_add(1, Ordering::AcqRel);
        std::fs::write(&self.parent_marker, b"parent pre_stop")
            .expect("parent pre_stop marker");
        Ok(())
    }
}

#[async_trait]
impl PersistentActor for LifecycleActor {
    type InitParams = LifecycleInit;
    type State = CounterState;

    fn create_initial(params: LifecycleInit) -> Self {
        Self {
            state: Arc::new(CounterState::default()),
            manager: params.manager,
            hooks: params.hooks,
            parent_marker: params.parent_marker,
        }
    }

    fn snapshot_every() -> Option<u64> {
        None
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = Arc::clone(&state);
        Arc::make_mut(&mut next).value += event.0;
        Ok(next)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}

#[async_trait]
impl Handler<Self> for LifecycleActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: LifecycleMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResponse, ActorError> {
        match message {
            LifecycleMessage::Add(value) => {
                self.persist(CounterEvent(value), ctx).await?;
                Ok(CounterResponse::Done)
            }
            LifecycleMessage::Snapshot => {
                self.snapshot(ctx).await?;
                Ok(CounterResponse::Done)
            }
            LifecycleMessage::Purge => {
                let store = ctx.get_child::<Store<Self>>("store").await?;
                store.ask(StoreCommand::Purge).await?;
                Ok(CounterResponse::Done)
            }
        }
    }
}

fn crash_manager(
    path: &Path,
    point: CrashPoint,
    hooks: Arc<LifecycleHooks>,
) -> CrashManager {
    let inner = SqliteManager::new(path, Durability::Sync, None)
        .expect("SQLite manager");
    CrashManager {
        inner,
        point,
        armed: Arc::new(AtomicBool::new(false)),
        hooks,
    }
}

fn run_process_child(mode: &str) {
    let database = PathBuf::from(
        std::env::var_os(PROCESS_DATABASE).expect("child database path"),
    );
    let parent_marker = PathBuf::from(
        std::env::var_os(PROCESS_PARENT_MARKER).expect("parent marker path"),
    );
    let result_marker = PathBuf::from(
        std::env::var_os(PROCESS_RESULT_MARKER).expect("result marker path"),
    );
    let point = match mode {
        "before-batch" => CrashPoint::BeforePurgeBatch,
        "after-batch" => CrashPoint::AfterPurgeBatch,
        "after-baseline" => CrashPoint::AfterResetBaseline,
        "graceful" => CrashPoint::BeforePurgeBatch,
        other => panic!("unknown child mode {other}"),
    };
    let hooks = Arc::new(LifecycleHooks::default());
    let manager = crash_manager(&database, point, Arc::clone(&hooks));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("child runtime");
    runtime.block_on(async move {
        let harness = TestSystem::start();
        let actor = harness
            .system()
            .create_root_actor(
                "lifecycle",
                LifecycleActor::initial(LifecycleInit {
                    manager: manager.clone(),
                    hooks: Arc::clone(&hooks),
                    parent_marker,
                }),
            )
            .await
            .expect("child actor");
        actor
            .ask(LifecycleMessage::Add(7))
            .await
            .expect("child append");

        if mode == "graceful" {
            actor.ask_stop().await.expect("graceful stop");
            let parent = hooks.parent_pre_stop.load(Ordering::Acquire);
            let snapshots = hooks.snapshot_batches.load(Ordering::Acquire);
            std::fs::write(
                &result_marker,
                format!("parent={parent},snapshots={snapshots}"),
            )
            .expect("graceful result");
            harness.shutdown().await;
            return;
        }

        actor
            .ask(LifecycleMessage::Snapshot)
            .await
            .expect("pre-crash snapshot");
        manager.armed.store(true, Ordering::Release);
        let result = actor.ask(LifecycleMessage::Purge).await;
        std::fs::write(
            &result_marker,
            format!("unexpected return: {result:?}"),
        )
        .expect("unexpected purge result");
        std::process::exit(97);
    });
}

struct ProcessGuard {
    child: Option<Child>,
}

impl ProcessGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn wait_with_timeout(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let child = self.child.as_mut().expect("child process");
            if let Some(status) = child.try_wait().expect("try_wait child") {
                self.child = None;
                return status;
            }
            if Instant::now() >= deadline {
                child.kill().expect("kill timed-out child");
                child.wait().expect("reap timed-out child");
                self.child = None;
                panic!("child process exceeded its crash-test deadline");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn recover_after_process(path: &Path, expected: i32, next: u64) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("recovery runtime");
    runtime.block_on(async {
        let manager = crash_manager(
            path,
            CrashPoint::BeforePurgeBatch,
            Arc::new(LifecycleHooks::default()),
        );
        let store = store_new!(
            LifecycleActor,
            "store",
            "process",
            manager,
            None,
            Arc::new(CounterState::default()),
        )
        .expect("reopen with new manager");
        let harness = TestSystem::start();
        let store = root_store(harness.system(), "recovery-store", store).await;
        assert!(matches!(
            store.ask(StoreCommand::Recover).await.expect("recover"),
            StoreResponse::State(Some(state)) if state.value == expected
        ));
        assert!(matches!(
            store
                .ask(StoreCommand::NextEventNumber)
                .await
                .expect("counter"),
            StoreResponse::NextEventNumber(value) if value == next
        ));
        store.abort().await;
        harness.shutdown().await;
    });
}

#[test]
fn real_process_crash_and_graceful_lifecycle_acceptance() {
    if let Ok(mode) = std::env::var(PROCESS_CHILD_MODE) {
        run_process_child(&mode);
        return;
    }

    for (mode, expected, next) in [
        ("graceful", 7, 1),
        ("before-batch", 7, 1),
        ("after-batch", 0, 0),
        ("after-baseline", 0, 0),
    ] {
        let directory = tempfile::tempdir().expect("process tempdir");
        let database = directory.path().join("database");
        let parent_marker = directory.path().join("parent.marker");
        let result_marker = directory.path().join("result.marker");
        let executable = std::env::current_exe().expect("current test binary");
        let child = Command::new(executable)
            .args([
                "--exact",
                "real_process_crash_and_graceful_lifecycle_acceptance",
                "--test-threads=1",
            ])
            .env(PROCESS_CHILD_MODE, mode)
            .env(PROCESS_DATABASE, &database)
            .env(PROCESS_PARENT_MARKER, &parent_marker)
            .env(PROCESS_RESULT_MARKER, &result_marker)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn child test process");
        let mut child = ProcessGuard::new(child);
        let status = child.wait_with_timeout();

        if mode == "graceful" {
            assert!(status.success(), "graceful child failed: {status}");
            assert_eq!(
                std::fs::read_to_string(&parent_marker).expect("parent marker"),
                "parent pre_stop"
            );
            let result = std::fs::read_to_string(&result_marker)
                .expect("graceful result");
            assert_eq!(result, "parent=1,snapshots=2");
        } else {
            assert!(!status.success(), "crash child returned success");
            assert!(
                !parent_marker.exists(),
                "process crash must not run parent pre_stop"
            );
            assert!(
                !result_marker.exists(),
                "purge unexpectedly returned in mode {mode}"
            );
        }
        recover_after_process(&database, expected, next);
    }
}

// ---------------------------------------------------------------------------
// Encrypted binary payloads survive a full close and a new backend manager.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
enum PayloadMessage {
    Append { bytes: Vec<u8>, text: String },
    Get,
}

impl Message for PayloadMessage {}

#[derive(Debug, Clone)]
struct PayloadResponse {
    bytes: Vec<u8>,
    text: String,
}

impl Response for PayloadResponse {}

struct SqliteBlobInit {
    manager: SqliteManager,
    key: EncryptedKey,
}

struct SqliteBlobActor {
    state: Arc<BlobState>,
    manager: SqliteManager,
    key: EncryptedKey,
}

impl std::fmt::Debug for SqliteBlobActor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SqliteBlobActor")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Actor for SqliteBlobActor {
    type Message = PayloadMessage;
    type Response = PayloadResponse;
    type Event = BlobEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SqliteBlobActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.start_store(
            "store",
            Some("nul_payload"),
            ctx,
            self.manager.clone(),
            Some(self.key.clone()),
        )
        .await
    }
}

#[async_trait]
impl PersistentActor for SqliteBlobActor {
    type InitParams = SqliteBlobInit;
    type State = BlobState;

    fn create_initial(params: SqliteBlobInit) -> Self {
        Self {
            state: Arc::new(BlobState::default()),
            manager: params.manager,
            key: params.key,
        }
    }

    fn snapshot_every() -> Option<u64> {
        Some(2)
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = (*state).clone();
        next.bytes.extend_from_slice(&event.bytes);
        next.text.push_str(&event.text);
        Ok(Arc::new(next))
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state = state;
    }
}

#[async_trait]
impl Handler<Self> for SqliteBlobActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: PayloadMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<PayloadResponse, ActorError> {
        match message {
            PayloadMessage::Append { bytes, text } => {
                self.persist(BlobEvent { bytes, text }, ctx).await?;
            }
            PayloadMessage::Get => {}
        }
        Ok(PayloadResponse {
            bytes: self.state.bytes.clone(),
            text: self.state.text.clone(),
        })
    }
}

#[test(tokio::test)]
async fn encrypted_nul_payload_reopens_with_new_sqlite_manager() {
    let directory = tempfile::tempdir().expect("SQLite tempdir");
    let path = directory.path().join("encrypted");
    let key = EncryptedKey::new(&[0x5a_u8; 32]).expect("encryption key");
    let manager = SqliteManager::new(&path, Durability::Sync, None)
        .expect("initial SQLite manager");
    let chunks = [
        PayloadMessage::Append {
            bytes: vec![0, 0xa7, 0, 0x5b, 0, 0],
            text: "\0alpha\0".to_owned(),
        },
        PayloadMessage::Append {
            bytes: vec![0xc3, 0, 0, 0, 0xd4],
            text: "beta\0\0".to_owned(),
        },
        PayloadMessage::Append {
            bytes: vec![0, 0xe5, 0, 0xf6, 0],
            text: "\0gamma".to_owned(),
        },
    ];
    let expected_bytes: Vec<u8> = chunks
        .iter()
        .flat_map(|chunk| match chunk {
            PayloadMessage::Append { bytes, .. } => bytes.iter().copied(),
            PayloadMessage::Get => [].iter().copied(),
        })
        .collect();
    let expected_text: String = chunks
        .iter()
        .flat_map(|chunk| match chunk {
            PayloadMessage::Append { text, .. } => text.chars(),
            PayloadMessage::Get => "".chars(),
        })
        .collect();

    {
        let harness = TestSystem::start();
        let actor = harness
            .system()
            .create_root_actor(
                "nul-payload",
                SqliteBlobActor::initial(SqliteBlobInit {
                    manager: manager.clone(),
                    key: key.clone(),
                }),
            )
            .await
            .expect("encrypted actor");
        for chunk in chunks {
            actor.ask(chunk).await.expect("encrypted append");
        }

        let plaintext_marker = [0, 0xa7, 0, 0x5b, 0, 0];
        let events = manager
            .create_collection("store_events", "nul_payload")
            .expect("encrypted events");
        let raw_events: Vec<_> = events
            .iter(false)
            .expect("event iterator")
            .collect::<Result<_, _>>()
            .expect("event records");
        assert_eq!(raw_events.len(), 3);
        let states = manager
            .create_state("store_states", "nul_payload")
            .expect("encrypted snapshot");
        let raw_snapshot = State::get(&states).expect("snapshot bytes");
        for (_, raw) in raw_events {
            assert!(
                !raw.windows(plaintext_marker.len())
                    .any(|window| window == plaintext_marker),
                "plaintext payload appeared in an encrypted event"
            );
        }
        assert!(
            !raw_snapshot
                .windows(plaintext_marker.len())
                .any(|window| window == plaintext_marker),
            "plaintext payload appeared in the encrypted snapshot"
        );

        // Keep one event above the intermediate snapshot so reopening must
        // authenticate and replay both an encrypted snapshot and a tail.
        actor.abort().await;
        drop(actor);
        drop(events);
        drop(states);
        harness.shutdown().await;
    }
    drop(manager);

    let reopened = SqliteManager::new(&path, Durability::Sync, None)
        .expect("new SQLite manager");
    let harness = TestSystem::start();
    let actor = harness
        .system()
        .create_root_actor(
            "nul-payload",
            SqliteBlobActor::initial(SqliteBlobInit {
                manager: reopened.clone(),
                key,
            }),
        )
        .await
        .expect("reopened encrypted actor");
    let response = actor
        .ask(PayloadMessage::Get)
        .await
        .expect("recovered payload");
    assert_eq!(response.bytes, expected_bytes);
    assert_eq!(response.text, expected_text);
    assert!(response.bytes.windows(3).any(|window| window == [0, 0, 0]));
    assert!(response.text.as_bytes().contains(&0));

    actor.ask_stop().await.expect("stop reopened actor");
    drop(actor);
    harness.shutdown().await;
    drop(reopened);
}
