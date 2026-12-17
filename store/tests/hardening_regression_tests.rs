//! Regression tests for persistence, lifecycle and backend hardening.

#[macro_use]
mod helpers;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ChildAction, EncryptedKey,
    Error as ActorError, Event, Handler, Message, NotPersistentActor, Response,
    SystemRef, TestSystem,
};
use ave_actors_rocksdb::{RocksDbManager, RocksDbStore};
use ave_actors_sqlite::{SqliteCollection, SqliteManager};
use ave_actors_store::{
    Error as StoreError,
    database::{
        BatchOp, BatchWrite, Collection, CollectionIter, DbManager, Durability,
        PurgeScope, State,
    },
    memory::{MemoryManager, MemoryStore},
    store::{PersistentActor, Store, StoreCommand, StoreResponse},
};
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};
use test_log::test;
use tokio::time::timeout;
use tracing::info_span;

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

#[derive(
    Debug, Clone, Default, PartialEq, Eq, BorshSerialize, BorshDeserialize,
)]
struct RegressionState {
    value: i32,
}

#[derive(
    Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
)]
struct RegressionEvent(i32);

impl Event for RegressionEvent {}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum RegressionMsg {
    Add(i32),
    Get,
}

impl Message for RegressionMsg {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RegressionResp {
    Done,
    Value(i32),
}

impl Response for RegressionResp {}

#[derive(Debug)]
struct RegressionActor {
    state: Arc<RegressionState>,
}

#[async_trait]
impl Actor for RegressionActor {
    type Message = RegressionMsg;
    type Response = RegressionResp;
    type Event = RegressionEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RegressionActor", id = %id)
    }
}

#[async_trait]
impl PersistentActor for RegressionActor {
    type InitParams = ();
    type State = RegressionState;

    fn create_initial(_: ()) -> Self {
        Self {
            state: Arc::new(RegressionState::default()),
        }
    }

    fn snapshot_every() -> Option<u64> {
        None
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = state;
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
impl Handler<Self> for RegressionActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: RegressionMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<RegressionResp, ActorError> {
        match message {
            RegressionMsg::Add(value) => {
                self.persist(RegressionEvent(value), ctx).await?;
                Ok(RegressionResp::Done)
            }
            RegressionMsg::Get => Ok(RegressionResp::Value(self.state.value)),
        }
    }
}

fn persist_cmd(
    event: i32,
    state: i32,
    snapshot_every: Option<u64>,
) -> StoreCommand<RegressionActor> {
    StoreCommand::Persist {
        event: Arc::new(RegressionEvent(event)),
        state: Arc::new(RegressionState { value: state }),
        snapshot_every,
    }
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

// ---------------------------------------------------------------------------
// Counting backend for read/write-path assertions.
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct Counts {
    state_gets: AtomicUsize,
    state_puts: AtomicUsize,
    fence_state_gets: AtomicUsize,
    snapshot_gets: AtomicUsize,
    snapshot_puts: AtomicUsize,
    metadata_puts: AtomicUsize,
    collection_last: AtomicUsize,
    collection_iter_range: AtomicUsize,
    batch_fence_checks: AtomicUsize,
}

impl Counts {
    fn reset(&self) {
        self.state_gets.store(0, Ordering::SeqCst);
        self.state_puts.store(0, Ordering::SeqCst);
        self.fence_state_gets.store(0, Ordering::SeqCst);
        self.snapshot_gets.store(0, Ordering::SeqCst);
        self.snapshot_puts.store(0, Ordering::SeqCst);
        self.metadata_puts.store(0, Ordering::SeqCst);
        self.collection_last.store(0, Ordering::SeqCst);
        self.collection_iter_range.store(0, Ordering::SeqCst);
        self.batch_fence_checks.store(0, Ordering::SeqCst);
    }

    fn get(&self, counter: &AtomicUsize) -> usize {
        counter.load(Ordering::SeqCst)
    }
}

struct CountingState {
    inner: MemoryStore,
    name: String,
    counts: Arc<Counts>,
}

impl std::fmt::Debug for CountingState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountingState")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl State for CountingState {
    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self) -> Result<Vec<u8>, StoreError> {
        self.counts.state_gets.fetch_add(1, Ordering::SeqCst);
        if self.name.ends_with("_fence") {
            self.counts.fence_state_gets.fetch_add(1, Ordering::SeqCst);
        }
        if self.name.ends_with("_states") {
            self.counts.snapshot_gets.fetch_add(1, Ordering::SeqCst);
        }
        State::get(&self.inner)
    }

    fn put(&mut self, data: &[u8]) -> Result<(), StoreError> {
        self.counts.state_puts.fetch_add(1, Ordering::SeqCst);
        if self.name.ends_with("_states") {
            self.counts.snapshot_puts.fetch_add(1, Ordering::SeqCst);
        }
        if self.name.ends_with("_metadata") {
            self.counts.metadata_puts.fetch_add(1, Ordering::SeqCst);
        }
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
        State::compare_and_swap(&mut self.inner, old, new)
    }
}

struct CountingCollection {
    inner: MemoryStore,
    counts: Arc<Counts>,
}

impl std::fmt::Debug for CountingCollection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountingCollection").finish_non_exhaustive()
    }
}

impl Collection for CountingCollection {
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
        Collection::del(&mut self.inner, key)
    }

    fn last(&self) -> Result<Option<(String, Vec<u8>)>, StoreError> {
        self.counts.collection_last.fetch_add(1, Ordering::SeqCst);
        Collection::last(&self.inner)
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        Collection::purge(&mut self.inner)
    }

    fn del_range(&mut self, start: &str, end: &str) -> Result<(), StoreError> {
        Collection::del_range(&mut self.inner, start, end)
    }

    fn iter<'a>(
        &'a self,
        reverse: bool,
    ) -> Result<CollectionIter<'a>, StoreError> {
        Collection::iter(&self.inner, reverse)
    }

    fn iter_range<'a>(
        &'a self,
        start: &str,
        end: &str,
        reverse: bool,
    ) -> Result<CollectionIter<'a>, StoreError> {
        self.counts
            .collection_iter_range
            .fetch_add(1, Ordering::SeqCst);
        Collection::iter_range(&self.inner, start, end, reverse)
    }

    fn get_by_range(
        &self,
        from: Option<&str>,
        quantity: isize,
    ) -> Result<Vec<Vec<u8>>, StoreError> {
        Collection::get_by_range(&self.inner, from, quantity)
    }
}

struct CountingBatch {
    inner: Box<dyn BatchWrite>,
    counts: Arc<Counts>,
}

impl BatchWrite for CountingBatch {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        let fences = ops
            .iter()
            .filter(|op| matches!(op, BatchOp::CheckFence { .. }))
            .count();
        self.counts
            .batch_fence_checks
            .fetch_add(fences, Ordering::SeqCst);
        self.inner.write_batch(prefix, ops)
    }
}

#[derive(Clone)]
struct CountingManager {
    inner: MemoryManager,
    with_batch: bool,
    counts: Arc<Counts>,
}

impl CountingManager {
    fn new(with_batch: bool) -> Self {
        Self {
            inner: MemoryManager::default(),
            with_batch,
            counts: Arc::new(Counts::default()),
        }
    }
}

impl std::fmt::Debug for CountingManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountingManager")
            .field("with_batch", &self.with_batch)
            .finish_non_exhaustive()
    }
}

impl DbManager<CountingCollection, CountingState> for CountingManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<CountingCollection, StoreError> {
        Ok(CountingCollection {
            inner: self.inner.create_collection(name, prefix)?,
            counts: Arc::clone(&self.counts),
        })
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<CountingState, StoreError> {
        Ok(CountingState {
            inner: self.inner.create_state(name, prefix)?,
            name: name.to_owned(),
            counts: Arc::clone(&self.counts),
        })
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        if !self.with_batch {
            return None;
        }
        self.inner.batch_writer().map(|inner| {
            Box::new(CountingBatch {
                inner,
                counts: Arc::clone(&self.counts),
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
async fn batch_writes_rely_on_atomic_fence_check_without_prefetch() {
    let manager = CountingManager::new(true);
    let prefix = "fence_batch";
    let store = store_with_baseline!(
        RegressionActor,
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState::default()),
        None,
    )
    .expect("store");
    let harness = TestSystem::start();
    let store = root_store(harness.system(), "fence-batch", store).await;
    manager.counts.reset();

    assert!(matches!(
        store.ask(persist_cmd(1, 1, None)).await,
        Ok(StoreResponse::Persisted)
    ));
    assert_eq!(manager.counts.get(&manager.counts.fence_state_gets), 0);
    assert_eq!(manager.counts.get(&manager.counts.batch_fence_checks), 1);

    manager.counts.reset();
    assert!(matches!(
        store
            .ask(StoreCommand::Snapshot(Arc::new(RegressionState {
                value: 1
            })))
            .await,
        Ok(StoreResponse::Snapshotted)
    ));
    assert_eq!(manager.counts.get(&manager.counts.fence_state_gets), 0);
    assert_eq!(manager.counts.get(&manager.counts.batch_fence_checks), 1);

    manager.counts.reset();
    store.ask(StoreCommand::Purge).await.unwrap();
    assert_eq!(manager.counts.get(&manager.counts.fence_state_gets), 0);
    // One batch for the purge itself and one for the reset baseline.
    assert_eq!(manager.counts.get(&manager.counts.batch_fence_checks), 2);

    // A displaced store's batch failure keeps the public operation while the
    // reason still identifies fencing.
    let second = store_with_baseline!(
        RegressionActor,
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState::default()),
        None,
    )
    .expect("second store");
    let second = root_store(harness.system(), "fence-second", second).await;
    match store.ask(persist_cmd(2, 2, None)).await {
        Err(ActorError::StoreOperation {
            operation, reason, ..
        }) => {
            assert_eq!(operation, "persist");
            assert!(reason.contains("fenced"), "{reason}");
        }
        other => panic!("expected fenced persist error, got {other:?}"),
    }
    store.abort().await;
    second.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn sequential_writes_check_fence_once_per_operation() {
    let manager = CountingManager::new(false);
    let store = store_new!(
        RegressionActor,
        "store",
        "fence_seq",
        manager.clone(),
        None,
        Arc::new(RegressionState::default()),
    )
    .expect("store");
    let harness = TestSystem::start();
    let store = root_store(harness.system(), "fence-seq", store).await;
    manager.counts.reset();
    store.ask(persist_cmd(1, 1, None)).await.unwrap();
    assert_eq!(manager.counts.get(&manager.counts.fence_state_gets), 1);
    assert_eq!(manager.counts.get(&manager.counts.batch_fence_checks), 0);

    manager.counts.reset();
    store
        .ask(StoreCommand::Snapshot(Arc::new(RegressionState {
            value: 1,
        })))
        .await
        .unwrap();
    assert_eq!(manager.counts.get(&manager.counts.fence_state_gets), 1);
    assert_eq!(manager.counts.get(&manager.counts.batch_fence_checks), 0);
    store.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn query_events_checks_counters_before_backend_probes() {
    let manager = CountingManager::new(true);
    let prefix = "fence_query";
    let store = store_with_baseline!(
        RegressionActor,
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState::default()),
        None,
    )
    .expect("store");
    let harness = TestSystem::start();
    let store = root_store(harness.system(), "fence-query", store).await;
    store.ask(persist_cmd(10, 10, None)).await.unwrap();

    manager.counts.reset();
    assert!(matches!(
        store.ask(StoreCommand::GetEvents { from: 5, to: 8 }).await,
        Ok(StoreResponse::Events(events)) if events.is_empty()
    ));
    assert_eq!(manager.counts.get(&manager.counts.collection_last), 0);
    assert_eq!(manager.counts.get(&manager.counts.collection_iter_range), 0);

    manager.counts.reset();
    assert!(matches!(
        store.ask(StoreCommand::GetEvents { from: 2, to: 1 }).await,
        Ok(StoreResponse::Events(events)) if events.is_empty()
    ));
    assert_eq!(manager.counts.get(&manager.counts.collection_last), 0);
    assert_eq!(manager.counts.get(&manager.counts.collection_iter_range), 0);

    manager.counts.reset();
    assert!(matches!(
        store.ask(StoreCommand::GetEvents { from: 0, to: 5 }).await,
        Ok(StoreResponse::Events(events)) if events.len() == 1
    ));
    assert_eq!(manager.counts.get(&manager.counts.collection_last), 0);
    assert_eq!(manager.counts.get(&manager.counts.collection_iter_range), 1);

    // Empty store with an unbounded upper bound stays empty without I/O.
    let empty = store_with_baseline!(
        RegressionActor,
        "store",
        "fence_empty",
        manager.clone(),
        None,
        Arc::new(RegressionState::default()),
        None,
    )
    .expect("empty store");
    let empty = root_store(harness.system(), "fence-empty", empty).await;
    manager.counts.reset();
    assert!(matches!(
        empty
            .ask(StoreCommand::GetEvents {
                from: 0,
                to: u64::MAX
            })
            .await,
        Ok(StoreResponse::Events(events)) if events.is_empty()
    ));
    assert_eq!(manager.counts.get(&manager.counts.collection_last), 0);
    assert_eq!(manager.counts.get(&manager.counts.collection_iter_range), 0);
    store.abort().await;
    empty.abort().await;
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Purge clears non-canonical event keys on every backend.
// ---------------------------------------------------------------------------

async fn assert_purge_removes_noncanonical_keys<C, S, M>(manager: M)
where
    M: DbManager<C, S> + Clone + 'static,
    C: Collection + 'static,
    S: State + 'static,
{
    let prefix = "purge_purge";
    let store = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 7 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("store");
    let harness = TestSystem::start();
    let store = root_store(harness.system(), "purge-store", store).await;

    let mut events = manager
        .create_collection("store_events", prefix)
        .expect("events handle");
    for key in [
        "zzz",
        "999",
        "0000000000000000000",
        "000000000000000000000",
        "18446744073709551616",
    ] {
        Collection::put(&mut events, key, b"corrupt").unwrap();
    }
    let mut other = manager
        .create_collection("store_events", "other_prefix")
        .expect("other events handle");
    Collection::put(&mut other, "00000000000000000000", b"keep").unwrap();

    store.ask(StoreCommand::Purge).await.expect("purge");
    assert!(
        Collection::last(&events).expect("last").is_none(),
        "purge must remove every event key for the prefix"
    );
    assert_eq!(
        Collection::get(&other, "00000000000000000000")
            .expect("other prefix preserved"),
        b"keep"
    );

    store.ask_stop().await.expect("stop store");
    let reopened = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager,
        None,
        Arc::new(RegressionState { value: 42 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("reopen after purge");
    let reopened =
        root_store(harness.system(), "purge-reopened", reopened).await;
    let recovered = reopened
        .ask(StoreCommand::Recover)
        .await
        .expect("recover after purge");
    assert!(
        matches!(
            recovered,
            StoreResponse::State(Some(state)) if state.value == 42
        ),
        "purged prefix must recover cleanly with the rebound baseline"
    );
    reopened.abort().await;
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn purge_removes_noncanonical_keys_across_backends() {
    assert_purge_removes_noncanonical_keys(MemoryManager::default()).await;

    let sqlite_dir = tempfile::tempdir().expect("sqlite tempdir");
    let sqlite =
        SqliteManager::new(sqlite_dir.path(), Durability::Relaxed, None)
            .expect("sqlite manager");
    assert_purge_removes_noncanonical_keys(sqlite).await;

    let rocksdb_dir = tempfile::tempdir().expect("rocksdb tempdir");
    let rocksdb =
        RocksDbManager::new(rocksdb_dir.path(), Durability::Relaxed, None)
            .expect("rocksdb manager");
    assert_purge_removes_noncanonical_keys(rocksdb).await;
}

// ---------------------------------------------------------------------------
// Explicit coverage-0 snapshot vs purge rebind.
// ---------------------------------------------------------------------------

#[test(tokio::test)]
async fn explicit_coverage_zero_snapshot_survives_empty_reopen() {
    let manager = MemoryManager::default();
    let prefix = "coverage_explicit";
    let store = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 1 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("store");
    let harness = TestSystem::start();
    let store = root_store(harness.system(), "coverage-old", store).await;
    store
        .ask(StoreCommand::Snapshot(Arc::new(RegressionState {
            value: 42,
        })))
        .await
        .expect("explicit snapshot");
    store.ask_stop().await.expect("stop old store");

    // Reopen with a different create_initial seed: the explicit snapshot must
    // not be overwritten by an empty-store baseline rebind.
    let reopened = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 99 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("reopen store");
    let reopened = root_store(harness.system(), "coverage-new", reopened).await;
    assert!(matches!(
        reopened.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 42
    ));
    reopened.ask_stop().await.expect("stop reopened");

    // Legacy metadata without the purge marker decodes as non-purged too.
    let mut metadata = manager
        .create_state("store_metadata", prefix)
        .expect("metadata handle");
    let legacy = borsh::to_vec(&(0u64, 0u64)).expect("legacy metadata");
    let mut bytes = Vec::with_capacity(8 + legacy.len());
    bytes.extend_from_slice(b"AVE\x01");
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&legacy);
    State::put(&mut metadata, &bytes).expect("write legacy metadata");
    let reopened = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 123 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("reopen legacy");
    let reopened =
        root_store(harness.system(), "coverage-legacy", reopened).await;
    assert!(matches!(
        reopened.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 42
    ));
    reopened.abort().await;

    // A real purge keeps the rebind behavior: the new initial state wins.
    let purge_prefix = "coverage_purged";
    let store = Store::<RegressionActor>::new(
        "store",
        purge_prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 5 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("purge store");
    let store = root_store(harness.system(), "coverage-purge-old", store).await;
    store.ask(StoreCommand::Purge).await.expect("purge");
    store.ask_stop().await.expect("stop purged store");
    let rebound = Store::<RegressionActor>::new(
        "store",
        purge_prefix,
        manager,
        None,
        Arc::new(RegressionState { value: 100 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("rebound store");
    let rebound =
        root_store(harness.system(), "coverage-purge-new", rebound).await;
    assert!(matches!(
        rebound.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 100
    ));
    rebound.abort().await;
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Startup snapshot read cache and no baseline rewrite.
// ---------------------------------------------------------------------------

#[test(tokio::test)]
async fn startup_reads_snapshot_once_and_skips_baseline_rewrite() {
    let manager = CountingManager::new(false);
    let prefix = "startup_startup";
    let first = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 1 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("first store");
    assert!(manager.counts.get(&manager.counts.snapshot_puts) >= 1);
    assert!(manager.counts.get(&manager.counts.metadata_puts) >= 1);
    let harness = TestSystem::start();
    let first = root_store(harness.system(), "startup-first", first).await;
    first.ask_stop().await.expect("stop first");

    manager.counts.reset();
    let second = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        None,
        Arc::new(RegressionState { value: 9 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("second store");
    assert_eq!(
        manager.counts.get(&manager.counts.snapshot_gets),
        1,
        "startup must decode the snapshot once"
    );
    assert_eq!(manager.counts.get(&manager.counts.snapshot_puts), 0);
    assert_eq!(manager.counts.get(&manager.counts.metadata_puts), 0);
    let second = root_store(harness.system(), "startup-second", second).await;
    assert!(matches!(
        second.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 1
    ));
    assert_eq!(
        manager.counts.get(&manager.counts.snapshot_gets),
        1,
        "Recover must consume the cached snapshot without re-reading"
    );
    second.ask_stop().await.expect("stop second");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// Final snapshot path uses the live actor state and keeps replay fallback.
// ---------------------------------------------------------------------------

static PROVIDED_APPLY_CALLS: AtomicUsize = AtomicUsize::new(0);
static FALLBACK_APPLY_CALLS: AtomicUsize = AtomicUsize::new(0);

macro_rules! stop_actor {
    ($name:ident, $prefix:expr, $apply_counter:ident, $snapshot_on_stop:expr) => {
        #[derive(Debug)]
        struct $name {
            state: Arc<RegressionState>,
            manager: CountingManager,
        }

        #[async_trait]
        impl Actor for $name {
            type Message = RegressionMsg;
            type Response = RegressionResp;
            type Event = RegressionEvent;
            type SinkEvent = Self::Event;
            type ChildError = ActorError;
            type ChildFault = ActorError;

            fn get_span(
                id: &str,
                _parent_span: Option<tracing::Span>,
            ) -> tracing::Span {
                info_span!(stringify!($name), id = %id)
            }

            async fn pre_start(
                &mut self,
                ctx: &mut ActorContext<Self>,
            ) -> Result<(), ActorError> {
                let manager = self.manager.clone();
                self.start_store("store", Some($prefix), ctx, manager, None)
                    .await
            }

            async fn pre_stop(
                &mut self,
                ctx: &mut ActorContext<Self>,
            ) -> Result<(), ActorError> {
                if $snapshot_on_stop {
                    self.snapshot_on_stop(ctx).await?;
                }
                Ok(())
            }
        }

        #[async_trait]
        impl PersistentActor for $name {
            type InitParams = CountingManager;
            type State = RegressionState;

            fn create_initial(manager: CountingManager) -> Self {
                Self {
                    state: Arc::new(RegressionState::default()),
                    manager,
                }
            }

            fn snapshot_every() -> Option<u64> {
                None
            }

            fn apply(
                state: Arc<Self::State>,
                event: &Self::Event,
            ) -> Result<Arc<Self::State>, ActorError> {
                $apply_counter.fetch_add(1, Ordering::SeqCst);
                let mut next = state;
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
                message: RegressionMsg,
                ctx: &mut ActorContext<Self>,
            ) -> Result<RegressionResp, ActorError> {
                match message {
                    RegressionMsg::Add(value) => {
                        self.persist(RegressionEvent(value), ctx).await?;
                        Ok(RegressionResp::Done)
                    }
                    RegressionMsg::Get => {
                        Ok(RegressionResp::Value(self.state.value))
                    }
                }
            }
        }
    };
}

stop_actor!(
    ProvidedStopActor,
    "onstop_provided",
    PROVIDED_APPLY_CALLS,
    true
);
stop_actor!(
    FallbackStopActor,
    "onstop_fallback",
    FALLBACK_APPLY_CALLS,
    false
);

#[test(tokio::test)]
async fn final_snapshot_uses_live_state_and_falls_back_to_replay() {
    let manager = CountingManager::new(true);
    let harness = TestSystem::start();

    PROVIDED_APPLY_CALLS.store(0, Ordering::SeqCst);
    let actor = harness
        .system()
        .create_root_actor(
            "onstop-provided",
            ProvidedStopActor::initial(manager.clone()),
        )
        .await
        .expect("provided actor");
    actor.ask(RegressionMsg::Add(5)).await.unwrap();
    actor.ask(RegressionMsg::Add(7)).await.unwrap();
    assert_eq!(PROVIDED_APPLY_CALLS.load(Ordering::SeqCst), 2);
    manager.counts.reset();
    actor.ask_stop().await.expect("stop provided");
    assert_eq!(
        PROVIDED_APPLY_CALLS.load(Ordering::SeqCst),
        2,
        "provided final state must not replay events"
    );
    assert_eq!(
        manager.counts.get(&manager.counts.collection_iter_range),
        0,
        "provided final state must not scan the event log"
    );

    // Snapshot is durable and recovered by a fresh actor instance.
    let reopened = harness
        .system()
        .create_root_actor(
            "onstop-provided-reopen",
            ProvidedStopActor::initial(manager.clone()),
        )
        .await
        .expect("reopened provided");
    assert!(matches!(
        reopened.ask(RegressionMsg::Get).await.unwrap(),
        RegressionResp::Value(12)
    ));
    reopened.abort().await;

    FALLBACK_APPLY_CALLS.store(0, Ordering::SeqCst);
    let fallback = harness
        .system()
        .create_root_actor(
            "onstop-fallback",
            FallbackStopActor::initial(manager.clone()),
        )
        .await
        .expect("fallback actor");
    fallback.ask(RegressionMsg::Add(3)).await.unwrap();
    fallback.ask(RegressionMsg::Add(4)).await.unwrap();
    assert_eq!(FALLBACK_APPLY_CALLS.load(Ordering::SeqCst), 2);
    manager.counts.reset();
    fallback.ask_stop().await.expect("stop fallback");
    assert_eq!(
        FALLBACK_APPLY_CALLS.load(Ordering::SeqCst),
        4,
        "fallback stop must replay the two pending events"
    );
    assert!(
        manager.counts.get(&manager.counts.collection_iter_range) >= 1,
        "fallback stop must read the event log"
    );
    let reopened = harness
        .system()
        .create_root_actor(
            "onstop-fallback-reopen",
            FallbackStopActor::initial(manager),
        )
        .await
        .expect("reopened fallback");
    assert!(matches!(
        reopened.ask(RegressionMsg::Get).await.unwrap(),
        RegressionResp::Value(7)
    ));
    reopened.abort().await;
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// StoreWorker/Store drop releases backend state off the async runtime.
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct DropRecorder {
    threads: Arc<Mutex<Vec<ThreadId>>>,
    armed: Arc<AtomicBool>,
}

struct SleepyDropState {
    inner: MemoryStore,
    recorder: DropRecorder,
    sleep: Duration,
}

impl State for SleepyDropState {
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

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, StoreError> {
        State::compare_and_swap(&mut self.inner, old, new)
    }
}

impl Drop for SleepyDropState {
    fn drop(&mut self) {
        if self.recorder.armed.load(Ordering::SeqCst) {
            std::thread::sleep(self.sleep);
            self.recorder
                .threads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(std::thread::current().id());
        }
    }
}

#[derive(Clone)]
struct SleepyDropManager {
    inner: MemoryManager,
    recorder: DropRecorder,
}

impl DbManager<MemoryStore, SleepyDropState> for SleepyDropManager {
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
    ) -> Result<SleepyDropState, StoreError> {
        Ok(SleepyDropState {
            inner: self.inner.create_state(name, prefix)?,
            recorder: self.recorder.clone(),
            sleep: Duration::from_millis(120),
        })
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test(tokio::test(flavor = "current_thread"))]
async fn dropping_store_offloads_backend_release_to_blocking_pool() {
    let recorder = DropRecorder {
        armed: Arc::new(AtomicBool::new(true)),
        ..DropRecorder::default()
    };
    let manager = SleepyDropManager {
        inner: MemoryManager::default(),
        recorder: recorder.clone(),
    };
    let runtime_thread = std::thread::current().id();
    let store = Store::<RegressionActor>::new(
        "store",
        "drop_drop",
        manager,
        None,
        Arc::new(RegressionState::default()),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("store");
    let start = Instant::now();
    drop(store);
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(100),
        "Store drop blocked the runtime thread for {elapsed:?}"
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let dropped = recorder
            .threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len();
        if dropped >= 3 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "backend cleanup did not finish off-runtime"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    {
        let threads = recorder
            .threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(
            threads.iter().all(|thread| *thread != runtime_thread),
            "backend state dropped on the runtime thread: {threads:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Store lifecycle invokes DbManager::stop exactly once.
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct StopTracker {
    calls: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct StopManager {
    inner: MemoryManager,
    tracker: StopTracker,
}

impl DbManager<MemoryStore, MemoryStore> for StopManager {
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

    fn stop(self) -> Result<(), StoreError> {
        self.tracker.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test(tokio::test)]
async fn store_lifecycle_invokes_manager_stop_once() {
    let tracker = StopTracker::default();
    let manager = StopManager {
        inner: MemoryManager::default(),
        tracker: tracker.clone(),
    };
    let store = Store::<RegressionActor>::new(
        "store",
        "lifecycle_lifecycle",
        manager.clone(),
        None,
        Arc::new(RegressionState::default()),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("store");
    let harness = TestSystem::start();
    let store = root_store(harness.system(), "lifecycle-store", store).await;
    store
        .ask(StoreCommand::Persist {
            event: Arc::new(RegressionEvent(1)),
            state: Arc::new(RegressionState { value: 1 }),
            snapshot_every: None,
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(3), store.ask_stop())
        .await
        .expect("stop must not hang")
        .expect("stop actor");
    assert_eq!(tracker.calls.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

#[derive(Clone)]
struct SqliteStopManager {
    inner: SqliteManager,
    calls: Arc<AtomicUsize>,
}

impl DbManager<SqliteCollection, SqliteCollection> for SqliteStopManager {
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

    fn stop(self) -> Result<(), StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.stop()
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[derive(Clone)]
struct RocksStopManager {
    inner: RocksDbManager,
    calls: Arc<AtomicUsize>,
}

impl DbManager<RocksDbStore, RocksDbStore> for RocksStopManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<RocksDbStore, StoreError> {
        self.inner.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<RocksDbStore, StoreError> {
        self.inner.create_state(name, prefix)
    }

    fn stop(self) -> Result<(), StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.stop()
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.inner.purge_scopes(scopes)
    }
}

#[test(tokio::test)]
async fn sqlite_and_rocksdb_stop_hooks_run_with_real_backends() {
    let sqlite_dir = tempfile::tempdir().expect("sqlite tempdir");
    let sqlite_calls = Arc::new(AtomicUsize::new(0));
    {
        let manager = SqliteStopManager {
            inner: SqliteManager::new(
                sqlite_dir.path(),
                Durability::Relaxed,
                None,
            )
            .expect("sqlite manager"),
            calls: Arc::clone(&sqlite_calls),
        };
        let store = Store::<RegressionActor>::new(
            "store",
            "lifecycle_sqlite",
            manager,
            None,
            Arc::new(RegressionState::default()),
            #[cfg(feature = "prometheus")]
            ave_actors_store::StoreMetricsConfig::disabled("/test"),
        )
        .expect("store");
        let harness = TestSystem::start();
        let store =
            root_store(harness.system(), "lifecycle-sqlite", store).await;
        store.ask(persist_cmd(4, 4, None)).await.expect("persist");
        timeout(Duration::from_secs(5), store.ask_stop())
            .await
            .expect("sqlite stop timeout")
            .expect("sqlite stop");
        harness.shutdown().await;
    }
    assert_eq!(sqlite_calls.load(Ordering::SeqCst), 1);
    let reopened = Store::<RegressionActor>::new(
        "store",
        "lifecycle_sqlite",
        SqliteManager::new(sqlite_dir.path(), Durability::Relaxed, None)
            .expect("reopen sqlite"),
        None,
        Arc::new(RegressionState { value: 0 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("reopened store");
    let harness = TestSystem::start();
    let reopened =
        root_store(harness.system(), "lifecycle-sqlite-reopen", reopened).await;
    assert!(matches!(
        reopened.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 4
    ));
    reopened.ask_stop().await.expect("stop reopened");
    harness.shutdown().await;

    let rocks_dir = tempfile::tempdir().expect("rocksdb tempdir");
    let rocks_calls = Arc::new(AtomicUsize::new(0));
    {
        let manager = RocksStopManager {
            inner: RocksDbManager::new(
                rocks_dir.path(),
                Durability::Relaxed,
                None,
            )
            .expect("rocksdb manager"),
            calls: Arc::clone(&rocks_calls),
        };
        let store = Store::<RegressionActor>::new(
            "store",
            "lifecycle_rocks",
            manager,
            None,
            Arc::new(RegressionState::default()),
            #[cfg(feature = "prometheus")]
            ave_actors_store::StoreMetricsConfig::disabled("/test"),
        )
        .expect("store");
        let harness = TestSystem::start();
        let store =
            root_store(harness.system(), "lifecycle-rocks", store).await;
        store.ask(persist_cmd(6, 6, None)).await.expect("persist");
        timeout(Duration::from_secs(5), store.ask_stop())
            .await
            .expect("rocksdb stop timeout")
            .expect("rocksdb stop");
        harness.shutdown().await;
    }
    assert_eq!(rocks_calls.load(Ordering::SeqCst), 1);
    let reopened = Store::<RegressionActor>::new(
        "store",
        "lifecycle_rocks",
        RocksDbManager::new(rocks_dir.path(), Durability::Relaxed, None)
            .expect("reopen rocksdb"),
        None,
        Arc::new(RegressionState { value: 0 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("reopened store");
    let harness = TestSystem::start();
    let reopened =
        root_store(harness.system(), "lifecycle-rocks-reopen", reopened).await;
    assert!(matches!(
        reopened.ask(StoreCommand::Recover).await.expect("recover"),
        StoreResponse::State(Some(state)) if state.value == 6
    ));
    reopened.ask_stop().await.expect("stop reopened");
    harness.shutdown().await;
}

#[test]
fn dropping_store_outside_runtime_invokes_manager_stop_once() {
    let tracker = StopTracker::default();
    let manager = StopManager {
        inner: MemoryManager::default(),
        tracker: tracker.clone(),
    };
    let store = Store::<RegressionActor>::new(
        "store",
        "lifecycle_drop",
        manager,
        None,
        Arc::new(RegressionState::default()),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("store");
    drop(store);
    assert_eq!(tracker.calls.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// PersistentActor cached Store handle survives restart without stale sends.
// ---------------------------------------------------------------------------

static RESTART_PRE_STARTS: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone, Serialize, Deserialize)]
enum RestartMsg {
    Add(i32),
    Get,
    Fault,
}

impl Message for RestartMsg {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RestartResp {
    Done,
    Value(i32),
}

impl Response for RestartResp {}

#[derive(Debug)]
struct RestartPersistActor {
    state: Arc<RegressionState>,
}

#[async_trait]
impl Actor for RestartPersistActor {
    type Message = RestartMsg;
    type Response = RestartResp;
    type Event = RegressionEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RestartPersistActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let manager: MemoryManager = ctx
            .system()
            .get_helper("restart_db")
            .expect("manager helper");
        self.start_store("store", Some("restart_restart"), ctx, manager, None)
            .await?;
        RESTART_PRE_STARTS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl PersistentActor for RestartPersistActor {
    type InitParams = ();
    type State = RegressionState;

    fn create_initial(_: ()) -> Self {
        Self {
            state: Arc::new(RegressionState::default()),
        }
    }

    fn snapshot_every() -> Option<u64> {
        None
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut next = state;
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
impl Handler<Self> for RestartPersistActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: RestartMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<RestartResp, ActorError> {
        match message {
            RestartMsg::Add(value) => {
                self.persist(RegressionEvent(value), ctx).await?;
                Ok(RestartResp::Done)
            }
            RestartMsg::Get => Ok(RestartResp::Value(self.state.value)),
            RestartMsg::Fault => {
                if let Ok(parent) = ctx.get_parent::<RestartParent>().await {
                    let _ = parent
                        .emit_fail(ActorError::FunctionalCritical {
                            description: "forced restart".to_owned(),
                        })
                        .await;
                }
                Err(ActorError::FunctionalCritical {
                    description: "forced restart".to_owned(),
                })
            }
        }
    }
}

#[derive(Debug)]
struct RestartParent;

impl NotPersistentActor for RestartParent {}

#[async_trait]
impl Actor for RestartParent {
    type Message = ();
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RestartParent", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        ctx.create_child("worker", RestartPersistActor::initial(()))
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for RestartParent {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        _message: (),
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        Ok(())
    }

    async fn on_child_fault(
        &mut self,
        _error: ActorError,
        _ctx: &mut ActorContext<Self>,
    ) -> ChildAction {
        ChildAction::Restart
    }
}

#[test(tokio::test)]
async fn persistent_actor_restart_uses_new_store_incarnation() {
    let harness = TestSystem::start();
    let manager = MemoryManager::default();
    harness.system().add_helper("restart_db", manager.clone());
    RESTART_PRE_STARTS.store(0, Ordering::SeqCst);
    let _parent = harness
        .system()
        .create_root_actor("restart-parent", RestartParent)
        .await
        .expect("parent");
    let worker_path = ActorPath::from("/user/restart-parent/worker");
    let worker: ActorRef<RestartPersistActor> = harness
        .system()
        .get_actor(&worker_path)
        .await
        .expect("worker");
    assert!(matches!(
        worker.ask(RestartMsg::Add(5)).await.unwrap(),
        RestartResp::Done
    ));

    let store_path = ActorPath::from("/user/restart-parent/worker/store");
    let old_store: ActorRef<Store<RestartPersistActor>> = harness
        .system()
        .get_actor(&store_path)
        .await
        .expect("old store");
    let old_instance = old_store.instance_id();

    let fault = worker.ask(RestartMsg::Fault).await;
    assert!(fault.is_err());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if RESTART_PRE_STARTS.load(Ordering::SeqCst) >= 2
                && let Ok(store) = harness
                    .system()
                    .get_actor::<Store<RestartPersistActor>>(&store_path)
                    .await
                && store.instance_id() != old_instance
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker must restart with a fresh Store incarnation");
    assert!(old_store.is_closed());

    let worker: ActorRef<RestartPersistActor> = harness
        .system()
        .get_actor(&worker_path)
        .await
        .expect("restarted worker");
    assert_eq!(
        worker.ask(RestartMsg::Get).await.unwrap(),
        RestartResp::Value(5),
        "restart must recover persisted state"
    );
    assert!(matches!(
        worker.ask(RestartMsg::Add(7)).await.unwrap(),
        RestartResp::Done
    ));
    assert_eq!(
        worker.ask(RestartMsg::Get).await.unwrap(),
        RestartResp::Value(12),
        "persist after restart must reach the new Store"
    );
    let events = manager
        .create_collection("store_events", "restart_restart")
        .expect("events");
    let last = Collection::last(&events).expect("last").expect("events");
    assert_eq!(last.0, "00000000000000000001");
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// SQLite read failures keep their structured result code through the store
// ---------------------------------------------------------------------------

#[test(tokio::test)]
async fn sqlite_read_error_preserves_extended_code_through_store_actor() {
    let dir = tempfile::tempdir().expect("sqlite tempdir");
    let manager = SqliteManager::new(dir.path(), Durability::Relaxed, None)
        .expect("sqlite manager");
    let harness = TestSystem::start();
    let store = Store::<RegressionActor>::new(
        "store",
        "sqlite_error_codes",
        manager,
        None,
        Arc::new(RegressionState { value: 0 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("store");
    let store = root_store(harness.system(), "sqlite-error-store", store).await;

    // Remove the snapshot table underneath the live store so Recover hits a
    // real SQLite read failure with an extended result code.
    let conn = ave_actors_sqlite::rusqlite::Connection::open(
        dir.path().join("database.db"),
    )
    .expect("raw sqlite connection");
    conn.execute_batch("DROP TABLE store_states")
        .expect("drop snapshot table");
    drop(conn);

    let error = store
        .ask(StoreCommand::Recover)
        .await
        .expect_err("recover must fail when the snapshot table is missing");
    match error {
        ActorError::StoreOperation {
            operation, code, ..
        } => {
            assert_eq!(operation, "recover");
            assert_eq!(
                code,
                Some(ave_actors_sqlite::rusqlite::ffi::SQLITE_ERROR),
                "SQLite extended code must survive the actor mapping"
            );
        }
        other => panic!("expected StoreOperation error, got {other:?}"),
    }
    store.abort().await;
    harness.shutdown().await;
}

// ---------------------------------------------------------------------------
// A failed store initialization restores the previous fence owner
// ---------------------------------------------------------------------------

async fn assert_failed_open_restores_fence<C, S, M>(manager: M)
where
    M: DbManager<C, S> + Clone + 'static,
    C: Collection + 'static,
    S: State + 'static,
{
    let harness = TestSystem::start();
    let prefix = "fence_restore";
    let live_key = EncryptedKey::new(&[0x11; 32]).expect("live key");
    let live = store_with_baseline!(
        RegressionActor,
        "store",
        prefix,
        manager.clone(),
        Some(live_key),
        Arc::new(RegressionState { value: 1 }),
        None,
    )
    .expect("live store");
    let live = root_store(harness.system(), "fence-live", live).await;
    live.ask(persist_cmd(5, 6, None))
        .await
        .expect("initial persist");

    let wrong_key = EncryptedKey::new(&[0x22; 32]).expect("wrong key");
    let failed = store_with_baseline!(
        RegressionActor,
        "store",
        prefix,
        manager.clone(),
        Some(wrong_key),
        Arc::new(RegressionState { value: 99 }),
        None,
    );
    assert!(failed.is_err(), "wrong-key reopen must fail");

    assert!(
        matches!(
            live.ask(persist_cmd(4, 10, None)).await,
            Ok(StoreResponse::Persisted)
        ),
        "failed initialization must restore the live store's fence"
    );
    live.ask_stop().await.expect("stop live store");

    let reopened_key = EncryptedKey::new(&[0x11; 32]).expect("reopen key");
    let reopened = store_with_baseline!(
        RegressionActor,
        "store",
        prefix,
        manager,
        Some(reopened_key),
        Arc::new(RegressionState { value: 0 }),
        None,
    )
    .expect("reopen after failed attempt");
    let reopened =
        root_store(harness.system(), "fence-reopened", reopened).await;
    assert!(
        matches!(
            reopened.ask(StoreCommand::Recover).await,
            Ok(StoreResponse::State(Some(state))) if state.value == 10
        ),
        "live store writes after the failed attempt must remain durable"
    );
    reopened.ask_stop().await.expect("stop reopened store");
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn failed_initialization_restores_previous_fence_across_backends() {
    assert_failed_open_restores_fence(MemoryManager::default()).await;

    let sqlite_dir = tempfile::tempdir().expect("sqlite tempdir");
    let sqlite =
        SqliteManager::new(sqlite_dir.path(), Durability::Relaxed, None)
            .expect("sqlite manager");
    assert_failed_open_restores_fence(sqlite).await;

    let rocksdb_dir = tempfile::tempdir().expect("rocksdb tempdir");
    let rocksdb =
        RocksDbManager::new(rocksdb_dir.path(), Durability::Relaxed, None)
            .expect("rocksdb manager");
    assert_failed_open_restores_fence(rocksdb).await;
}

#[test(tokio::test)]
async fn failed_single_writer_reopen_restores_previous_fence() {
    let manager = MemoryManager::default();
    let harness = TestSystem::start();
    let prefix = "fence_restore_single";
    let live = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager.clone(),
        Some(EncryptedKey::new(&[0x33; 32]).expect("live key")),
        Arc::new(RegressionState { value: 1 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    )
    .expect("live single-writer store");
    let live = root_store(harness.system(), "single-fence-live", live).await;
    live.ask(persist_cmd(3, 4, None))
        .await
        .expect("initial persist");

    let failed = Store::<RegressionActor>::new(
        "store",
        prefix,
        manager,
        Some(EncryptedKey::new(&[0x44; 32]).expect("wrong key")),
        Arc::new(RegressionState { value: 9 }),
        #[cfg(feature = "prometheus")]
        ave_actors_store::StoreMetricsConfig::disabled("/test"),
    );
    assert!(failed.is_err(), "wrong-key single-writer reopen must fail");
    assert!(
        matches!(
            live.ask(persist_cmd(2, 6, None)).await,
            Ok(StoreResponse::Persisted)
        ),
        "failed single-writer initialization must restore the live fence"
    );
    live.ask_stop().await.expect("stop live store");
    harness.shutdown().await;
}
