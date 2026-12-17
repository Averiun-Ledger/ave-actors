#[macro_use]
mod helpers;
use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, EncryptedKey,
    Error as ActorError, Event, Handler, Message, Response, TestSystem,
};
use ave_actors_store::{
    Error as StoreError, StoreOperation,
    database::{BatchOp, BatchWrite, Collection, DbManager, PurgeScope, State},
    memory::{MemoryManager, MemoryStore},
    store::{PersistentActor, Store, StoreCommand, StoreResponse},
};
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use test_log::test;
use tracing::info_span;

#[derive(Default, Clone)]
struct FailingStateManager {
    memory: MemoryManager,
    /// Allows the two baseline writes (snapshot + metadata) performed by
    /// `Store::new`, then fails every subsequent state write.
    writes: Arc<std::sync::atomic::AtomicUsize>,
    fence: Arc<std::sync::Mutex<Option<Vec<u8>>>>,
}

#[derive(Clone)]
struct FailingStateStore {
    name: String,
    writes: Arc<std::sync::atomic::AtomicUsize>,
    fence: Arc<std::sync::Mutex<Option<Vec<u8>>>>,
}

impl State for FailingStateStore {
    fn name(&self) -> &str {
        "failing_state"
    }

    fn get(&self) -> Result<Vec<u8>, StoreError> {
        if self.name.ends_with("_fence") {
            return self.fence.lock().unwrap().clone().ok_or_else(|| {
                StoreError::EntryNotFound {
                    key: self.name.clone(),
                }
            });
        }
        Err(StoreError::EntryNotFound {
            key: self.name.clone(),
        })
    }

    fn put(&mut self, data: &[u8]) -> Result<(), StoreError> {
        if self.name.ends_with("_fence") {
            *self.fence.lock().unwrap() = Some(data.to_vec());
            return Ok(());
        }
        let write = self
            .writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if write < 2 {
            Ok(())
        } else {
            Err(StoreError::Store {
                operation: StoreOperation::Snapshot,
                reason: "forced snapshot failure".to_owned(),
                source: None,
                code: None,
            })
        }
    }

    fn del(&mut self) -> Result<(), StoreError> {
        Ok(())
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        Ok(())
    }

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, StoreError> {
        if !self.name.ends_with("_fence") {
            return Err(StoreError::Store {
                operation: StoreOperation::CheckFence,
                reason: "only the fence supports CAS".to_owned(),
                source: None,
                code: None,
            });
        }
        let mut fence = self.fence.lock().unwrap();
        let matches = match (fence.as_deref(), old) {
            (None, None) => true,
            (Some(current), Some(expected)) => current == expected,
            _ => false,
        };
        if matches {
            *fence = Some(new.to_vec());
        }
        Ok(matches)
    }
}

struct FailingBatchWriter {
    fence: Arc<std::sync::Mutex<Option<Vec<u8>>>>,
    writes: Arc<std::sync::atomic::AtomicUsize>,
}

impl BatchWrite for FailingBatchWriter {
    fn write_batch(
        &self,
        _prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        for op in ops {
            match op {
                BatchOp::CheckFence { expected, .. } => {
                    let current = self.fence.lock().unwrap();
                    if current.as_deref() != Some(*expected) {
                        return Err(StoreError::Store {
                            operation: StoreOperation::CheckFence,
                            reason: "fence mismatch".to_owned(),
                            source: None,
                            code: None,
                        });
                    }
                }
                BatchOp::PutEvent { .. } => {
                    return Err(StoreError::Store {
                        operation: StoreOperation::Insert,
                        reason: "forced event failure".to_owned(),
                        source: None,
                        code: None,
                    });
                }
                BatchOp::PutState { .. } => {
                    let write = self
                        .writes
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if write >= 2 {
                        return Err(StoreError::Store {
                            operation: StoreOperation::Snapshot,
                            reason: "forced snapshot failure".to_owned(),
                            source: None,
                            code: None,
                        });
                    }
                }
                BatchOp::DeleteState { .. }
                | BatchOp::DeleteEventRange { .. }
                | BatchOp::PurgeEvents { .. } => {}
            }
        }
        Ok(())
    }
}

impl DbManager<MemoryStore, FailingStateStore> for FailingStateManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.memory.create_collection(name, prefix)
    }

    fn create_state(
        &self,
        name: &str,
        _prefix: &str,
    ) -> Result<FailingStateStore, StoreError> {
        Ok(FailingStateStore {
            name: name.to_owned(),
            writes: Arc::clone(&self.writes),
            fence: Arc::clone(&self.fence),
        })
    }

    fn stop(self) -> Result<(), StoreError> {
        Ok(())
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        Some(Box::new(FailingBatchWriter {
            fence: Arc::clone(&self.fence),
            writes: Arc::clone(&self.writes),
        }))
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.memory.purge_scopes(scopes)
    }
}

#[derive(Default, Clone)]
struct RangeCollection {
    data: std::collections::BTreeMap<String, Vec<u8>>,
    fail_iter: bool,
    fail_last: bool,
}

impl Collection for RangeCollection {
    fn last(&self) -> Result<Option<(String, Vec<u8>)>, StoreError> {
        if self.fail_last {
            return Err(StoreError::Store {
                operation: StoreOperation::LastEvent,
                reason: "forced last failure".to_owned(),
                source: None,
                code: None,
            });
        }
        Ok(self
            .data
            .iter()
            .next_back()
            .map(|(k, v)| (k.clone(), v.clone())))
    }

    fn name(&self) -> &str {
        "range_collection"
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        self.data
            .get(key)
            .cloned()
            .ok_or_else(|| StoreError::EntryNotFound {
                key: key.to_owned(),
            })
    }

    fn put(&mut self, key: &str, data: &[u8]) -> Result<(), StoreError> {
        self.data.insert(key.to_owned(), data.to_vec());
        Ok(())
    }

    fn del(&mut self, key: &str) -> Result<(), StoreError> {
        self.data.remove(key).map(|_| ()).ok_or_else(|| {
            StoreError::EntryNotFound {
                key: key.to_owned(),
            }
        })
    }

    fn purge(&mut self) -> Result<(), StoreError> {
        self.data.clear();
        Ok(())
    }

    fn iter<'a>(
        &'a self,
        reverse: bool,
    ) -> Result<
        Box<dyn Iterator<Item = Result<(String, Vec<u8>), StoreError>> + 'a>,
        StoreError,
    > {
        if self.fail_iter {
            return Err(StoreError::Store {
                operation: StoreOperation::GetEventsRange,
                reason: "forced iter failure".to_owned(),
                source: None,
                code: None,
            });
        }

        let items: Vec<_> = if reverse {
            self.data
                .iter()
                .rev()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        } else {
            self.data
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        Ok(Box::new(items.into_iter().map(Ok)))
    }
}

#[derive(Default, Clone)]
struct LastErrorManager {
    memory: MemoryManager,
}

impl DbManager<RangeCollection, MemoryStore> for LastErrorManager {
    fn create_collection(
        &self,
        _name: &str,
        _prefix: &str,
    ) -> Result<RangeCollection, StoreError> {
        Ok(RangeCollection {
            fail_last: true,
            ..RangeCollection::default()
        })
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, StoreError> {
        self.memory.create_state(name, prefix)
    }

    fn stop(self) -> Result<(), StoreError> {
        Ok(())
    }

    fn purge_scopes(
        &self,
        scopes: &[PurgeScope<'_>],
    ) -> Result<(), StoreError> {
        self.memory.purge_scopes(scopes)
    }
}

#[derive(
    Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
)]
enum ValueMessage {
    Increment(i32),
    GetValue,
}

impl Message for ValueMessage {}

#[derive(Debug, Clone, PartialEq)]
enum ValueResponse {
    Ack,
    Value(i32),
}

impl Response for ValueResponse {}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    BorshSerialize,
    BorshDeserialize,
)]
struct ValueEvent(i32);

impl Event for ValueEvent {}

// State structs and actors

#[derive(Debug, Clone, Default, BorshSerialize, BorshDeserialize)]
struct RollbackActorState {
    value: i32,
}

#[derive(Debug)]
struct RollbackActor {
    state_ptr: Arc<RollbackActorState>,
}

#[async_trait]
impl Actor for RollbackActor {
    type Message = ValueMessage;
    type Response = ValueResponse;
    type Event = ValueEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RollbackActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.start_store(
            "rollback",
            None,
            ctx,
            FailingStateManager::default(),
            None,
        )
        .await
    }
}

#[async_trait]
impl PersistentActor for RollbackActor {
    type InitParams = ();
    type State = RollbackActorState;

    fn create_initial(_: ()) -> Self {
        Self {
            state_ptr: Arc::new(RollbackActorState::default()),
        }
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut new_state = state;
        Arc::make_mut(&mut new_state).value += event.0;
        Ok(new_state)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state_ptr)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state_ptr = state;
    }
}

#[async_trait]
impl Handler<Self> for RollbackActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: ValueMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<ValueResponse, ActorError> {
        match msg {
            ValueMessage::Increment(delta) => {
                self.persist(ValueEvent(delta), ctx).await?;
                Ok(ValueResponse::Ack)
            }
            ValueMessage::GetValue => {
                Ok(ValueResponse::Value(self.state_ptr.value))
            }
        }
    }
}

#[derive(Debug, Clone, Default, BorshSerialize, BorshDeserialize)]
struct GapActorState {
    value: i32,
}

#[derive(Debug)]
struct GapActor {
    state_ptr: Arc<GapActorState>,
}

#[async_trait]
impl Actor for GapActor {
    type Message = ValueMessage;
    type Response = ValueResponse;
    type Event = ValueEvent;
    type SinkEvent = Self::Event;
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("GapActor", id = %id)
    }
}

#[async_trait]
impl PersistentActor for GapActor {
    type InitParams = ();
    type State = GapActorState;

    fn create_initial(_: ()) -> Self {
        Self {
            state_ptr: Arc::new(GapActorState::default()),
        }
    }

    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError> {
        let mut new_state = state;
        Arc::make_mut(&mut new_state).value += event.0;
        Ok(new_state)
    }

    fn state(&self) -> Arc<Self::State> {
        Arc::clone(&self.state_ptr)
    }

    fn set_state(&mut self, state: Arc<Self::State>) {
        self.state_ptr = state;
    }
}

#[async_trait]
impl Handler<Self> for GapActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: ValueMessage,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<ValueResponse, ActorError> {
        match msg {
            ValueMessage::Increment(delta) => {
                let mut new_state = Arc::clone(&self.state_ptr);
                Arc::make_mut(&mut new_state).value += delta;
                self.state_ptr = new_state;
                Ok(ValueResponse::Ack)
            }
            ValueMessage::GetValue => {
                Ok(ValueResponse::Value(self.state_ptr.value))
            }
        }
    }
}

#[test(tokio::test)]
async fn test_persistent_actor_rolls_back_state_when_store_persist_fails() {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor_ref: ActorRef<RollbackActor> = system
        .create_root_actor("rollback", RollbackActor::initial(()))
        .await
        .unwrap();

    let err = actor_ref.ask(ValueMessage::Increment(5)).await.unwrap_err();
    assert!(matches!(err, ActorError::StoreOperation { .. }));

    let value = actor_ref.ask(ValueMessage::GetValue).await.unwrap();
    assert_eq!(value, ValueResponse::Value(0));
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_snapshot_failure_rolls_back() {
    let harness = TestSystem::start();
    let system = harness.system();

    let store = store_new!(
        RollbackActor,
        "rollback_store",
        "prefix",
        FailingStateManager::default(),
        None,
        Arc::new(RollbackActorState::default()),
    )
    .unwrap();

    let store_ref: ActorRef<Store<RollbackActor>> = system
        .create_root_actor("rollback-store", store)
        .await
        .unwrap();

    let response = store_ref
        .ask(StoreCommand::Snapshot(Arc::new(RollbackActorState {
            value: 5,
        })))
        .await;
    assert!(matches!(response, Err(ActorError::StoreOperation { .. })));

    // A failed snapshot leaves nothing persisted. The logical event
    // counter is rolled back as well.
    let counter = store_ref.ask(StoreCommand::NextEventNumber).await.unwrap();
    assert!(matches!(counter, StoreResponse::NextEventNumber(0)));

    let recovered = store_ref.ask(StoreCommand::Recover).await.unwrap();
    assert!(matches!(recovered, StoreResponse::State(None)));
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_recover_fails_when_event_log_has_gap() {
    let manager = MemoryManager::default();
    let harness = TestSystem::start();
    let system = harness.system();

    let store = store_new!(
        GapActor,
        "gap_store",
        "prefix",
        manager.clone(),
        None,
        Arc::new(GapActorState::default()),
    )
    .unwrap();
    let store_ref: ActorRef<Store<GapActor>> =
        system.create_root_actor("gap-store", store).await.unwrap();

    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(1)),
                state: Arc::new(GapActorState::default()),
                snapshot_every: None,
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));
    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(2)),
                state: Arc::new(GapActorState::default()),
                snapshot_every: None,
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));

    let mut collection = manager
        .create_collection("gap_store_events", "prefix")
        .unwrap();
    Collection::del(&mut collection, "00000000000000000000").unwrap();

    let recovered = store_ref.ask(StoreCommand::Recover).await;
    assert!(matches!(recovered, Err(ActorError::StoreOperation { .. })));
    harness.shutdown().await;
}

#[test]
fn test_memory_store_keeps_prefixes_isolated() {
    let manager = MemoryManager::default();

    let mut state_actor1 = manager.create_state("state", "actor1").unwrap();
    let mut state_actor10 = manager.create_state("state", "actor10").unwrap();
    State::put(&mut state_actor1, b"one").unwrap();
    State::put(&mut state_actor10, b"ten").unwrap();
    State::purge(&mut state_actor1).unwrap();
    assert_eq!(State::get(&state_actor10).unwrap(), b"ten");

    let mut coll_actor1 =
        manager.create_collection("events", "actor1").unwrap();
    let mut coll_actor10 =
        manager.create_collection("events", "actor10").unwrap();
    Collection::put(&mut coll_actor1, "0001", b"one").unwrap();
    Collection::put(&mut coll_actor10, "0001", b"ten").unwrap();

    let actor1_items: Vec<_> = coll_actor1
        .iter(false)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(actor1_items, vec![("0001".to_owned(), b"one".to_vec())]);

    Collection::purge(&mut coll_actor1).unwrap();
    assert_eq!(Collection::get(&coll_actor10, "0001").unwrap(), b"ten");
}

#[test]
fn test_get_by_range_reports_requested_missing_key() {
    let mut collection = RangeCollection::default();
    collection.put("a", b"1").unwrap();
    collection.put("b", b"2").unwrap();

    let result = collection.get_by_range(Some("missing"), 1);
    assert!(matches!(
        result,
        Err(StoreError::EntryNotFound { key }) if key == "missing"
    ));
}

#[test]
fn test_get_by_range_propagates_iter_initialization_error() {
    let collection = RangeCollection {
        fail_iter: true,
        ..RangeCollection::default()
    };

    let result = collection.get_by_range(None, 1);
    assert!(matches!(
        result,
        Err(StoreError::Store {
            operation: StoreOperation::GetEventsRange,
            ..
        })
    ));
}

#[test]
fn test_store_new_propagates_collection_last_error() {
    let result = store_new!(
        GapActor,
        "last_error_store",
        "prefix",
        LastErrorManager::default(),
        None,
        Arc::new(GapActorState::default()),
    );

    assert!(matches!(
        result,
        Err(StoreError::Store {
            operation: StoreOperation::LastEvent,
            ..
        })
    ));
}

#[test(tokio::test)]
async fn test_recover_fails_when_metadata_state_is_missing() {
    let manager = MemoryManager::default();

    let harness = TestSystem::start();
    let system = harness.system();

    let store = store_new!(
        GapActor,
        "metadata_fallback_store",
        "prefix",
        manager.clone(),
        None,
        Arc::new(GapActorState::default()),
    )
    .unwrap();
    let store_ref: ActorRef<Store<GapActor>> = system
        .create_root_actor("metadata-fallback-store", store)
        .await
        .unwrap();

    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(4)),
                state: Arc::new(GapActorState { value: 4 }),
                snapshot_every: Some(1),
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));

    let mut metadata = manager
        .create_state("metadata_fallback_store_metadata", "prefix")
        .unwrap();
    State::purge(&mut metadata).unwrap();

    let restarted = store_new!(
        GapActor,
        "metadata_fallback_store",
        "prefix",
        manager,
        None,
        Arc::new(GapActorState::default()),
    );
    assert!(
        restarted.is_err(),
        "an existing log without metadata must fail recovery instead of \
         inferring counters"
    );

    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_recover_fails_when_encrypted_pending_event_is_corrupted() {
    let manager = MemoryManager::default();
    let harness = TestSystem::start();
    let system = harness.system();

    let encrypt_key = EncryptedKey::new(&[9u8; 32]).unwrap();
    let store = store_new!(
        GapActor,
        "encrypted_gap_store",
        "prefix",
        manager.clone(),
        Some(encrypt_key),
        Arc::new(GapActorState::default()),
    )
    .unwrap();
    let store_ref: ActorRef<Store<GapActor>> = system
        .create_root_actor("encrypted-gap-store", store)
        .await
        .unwrap();

    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(2)),
                state: Arc::new(GapActorState { value: 2 }),
                snapshot_every: Some(1),
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));
    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(3)),
                state: Arc::new(GapActorState::default()),
                snapshot_every: None,
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));

    let mut collection = manager
        .create_collection("encrypted_gap_store_events", "prefix")
        .unwrap();
    Collection::put(&mut collection, "00000000000000000001", b"broken")
        .unwrap();

    let recovered = store_ref.ask(StoreCommand::Recover).await;
    assert!(matches!(recovered, Err(ActorError::StoreOperation { .. })));
    harness.shutdown().await;
}

#[test(tokio::test)]
async fn test_persist_full_event_requests_snapshot_only_when_due() {
    let manager = MemoryManager::default();
    let harness = TestSystem::start();
    let system = harness.system();

    let store = store_new!(
        GapActor,
        "persist_full_event_store",
        "prefix",
        manager,
        None,
        Arc::new(GapActorState::default()),
    )
    .unwrap();
    let store_ref: ActorRef<Store<GapActor>> = system
        .create_root_actor("persist-full-event-store", store)
        .await
        .unwrap();

    // First event: no snapshot yet (event_counter will be 1, not multiple of 2)
    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(2)),
                state: Arc::new(GapActorState { value: 2 }),
                snapshot_every: Some(2),
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));

    // Second event: snapshot is triggered inline (event_counter = 2, multiple of 2)
    assert!(matches!(
        store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(ValueEvent(3)),
                state: Arc::new(GapActorState { value: 5 }),
                snapshot_every: Some(2),
            })
            .await
            .unwrap(),
        StoreResponse::Persisted
    ));

    // Verify snapshot happened by recovering
    let recovered = store_ref.ask(StoreCommand::Recover).await.unwrap();
    match recovered {
        StoreResponse::State(Some(state)) => {
            assert_eq!(
                state.value, 5,
                "snapshot should have been created inline"
            );
        }
        _ => panic!("expected recovered state after inline snapshot"),
    }
    harness.shutdown().await;
}

#[test]
fn test_store_new_fails_when_last_event_key_is_corrupted() {
    let manager = MemoryManager::default();
    let mut collection = manager
        .create_collection("corrupted_key_store_events", "prefix")
        .unwrap();
    Collection::put(&mut collection, "not-a-number", b"broken").unwrap();

    let result = store_new!(
        GapActor,
        "corrupted_key_store",
        "prefix",
        manager,
        None,
        Arc::new(GapActorState::default()),
    );

    assert!(matches!(
        result,
        Err(StoreError::Store {
            operation: StoreOperation::ParseEventKey,
            ..
        })
    ));
}
