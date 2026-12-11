//! Store blocking I/O must not stall unrelated actors on the async runtime.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, ActorSystem, Error as ActorError,
    Event, Handler, Message, Response, TestProbe,
};
use ave_actors_store::{
    Error as StoreError,
    database::{BatchOp, BatchWrite, DbManager, PurgeScope},
    memory::{MemoryManager, MemoryStore},
    store::{PersistentActor, Store},
};
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use tokio::task::spawn_blocking;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::info_span;

struct WriteGate {
    entered: Barrier,
    release: Barrier,
    enabled: AtomicBool,
}

impl WriteGate {
    fn new() -> Self {
        Self {
            entered: Barrier::new(2),
            release: Barrier::new(2),
            enabled: AtomicBool::new(true),
        }
    }
}

struct GatedBatch {
    inner: Box<dyn BatchWrite>,
    gate: Arc<WriteGate>,
}

impl BatchWrite for GatedBatch {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), StoreError> {
        let writes_event =
            ops.iter().any(|op| matches!(op, BatchOp::PutEvent { .. }));
        if writes_event && self.gate.enabled.load(Ordering::Acquire) {
            self.gate.entered.wait();
            self.gate.release.wait();
        }
        self.inner.write_batch(prefix, ops)
    }
}

#[derive(Clone)]
struct GatedManager {
    inner: MemoryManager,
    gate: Arc<WriteGate>,
}

impl DbManager<MemoryStore, MemoryStore> for GatedManager {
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
            Box::new(GatedBatch {
                inner,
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

#[derive(
    Debug,
    Clone,
    Default,
    BorshSerialize,
    BorshDeserialize,
    Serialize,
    Deserialize,
)]
struct CounterState {
    value: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CounterMessage {
    Add(i32),
    Get,
}

impl Message for CounterMessage {}

#[derive(
    Debug, Clone, BorshSerialize, BorshDeserialize, Serialize, Deserialize,
)]
struct CounterEvent(i32);

impl Event for CounterEvent {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CounterResponse {
    Done,
    Value(i32),
}

impl Response for CounterResponse {}

#[derive(Debug)]
struct CounterActor {
    state: Arc<CounterState>,
}

#[async_trait]
impl Actor for CounterActor {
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
        info_span!("WorkerIoCounter", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let manager: GatedManager = ctx
            .system()
            .get_helper("gated_db")
            .expect("gated database helper");
        self.start_store("store", None, ctx, manager, None).await
    }
}

#[async_trait]
impl PersistentActor for CounterActor {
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
        let mut state = Arc::clone(&state);
        Arc::make_mut(&mut state).value += event.0;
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
impl Handler<Self> for CounterActor {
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

async fn wait_at_barrier(barrier: Arc<WriteGate>, release: bool) {
    spawn_blocking(move || {
        if release {
            barrier.release.wait();
        } else {
            barrier.entered.wait();
        }
    })
    .await
    .expect("barrier task");
}

async fn assert_unrelated_actor_progresses() {
    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let runner_task = tokio::spawn(async move { runner.run().await });
    let gate = Arc::new(WriteGate::new());
    system.add_helper(
        "gated_db",
        GatedManager {
            inner: MemoryManager::default(),
            gate: Arc::clone(&gate),
        },
    );

    let counter = system
        .create_root_actor("counter", CounterActor::initial(()))
        .await
        .expect("counter actor");
    let probe = TestProbe::<Ping>::new();
    let independent = probe.spawn(&system, "independent").await.expect("probe");
    let writing = {
        let counter = counter.clone();
        tokio::spawn(async move { counter.ask(CounterMessage::Add(4)).await })
    };
    wait_at_barrier(Arc::clone(&gate), false).await;

    // The only async runtime worker is still free even though the store's
    // synchronous backend write is parked behind the second barrier.
    timeout(Duration::from_secs(1), independent.ask(Ping))
        .await
        .expect("independent actor timed out")
        .expect("independent actor response");
    probe
        .expect_msg(Duration::from_secs(1))
        .await
        .expect("ping");

    wait_at_barrier(Arc::clone(&gate), true).await;
    writing
        .await
        .expect("write task")
        .expect("persist response");
    assert_eq!(
        counter.ask(CounterMessage::Get).await.expect("counter get"),
        CounterResponse::Value(4)
    );

    counter.ask_stop().await.expect("counter stop");
    independent.ask_stop().await.expect("independent stop");
    system.stop_system();
    runner_task.await.expect("system runner");
}

#[test]
fn multi_thread_one_worker_progresses_while_store_write_is_blocked() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(assert_unrelated_actor_progresses());
}

#[test]
fn current_thread_progresses_while_store_write_is_blocked() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(assert_unrelated_actor_progresses());
}

#[tokio::test]
async fn store_abort_waits_for_blocked_io_before_completion() {
    let (system, mut runner) =
        ActorSystem::create(CancellationToken::new(), CancellationToken::new());
    let runner_task = tokio::spawn(async move { runner.run().await });
    let gate = Arc::new(WriteGate::new());
    system.add_helper(
        "gated_db",
        GatedManager {
            inner: MemoryManager::default(),
            gate: Arc::clone(&gate),
        },
    );
    let counter = system
        .create_root_actor("counter_abort", CounterActor::initial(()))
        .await
        .expect("counter actor");
    let store: ActorRef<Store<CounterActor>> = system
        .get_actor(&ActorPath::from("/user/counter_abort/store"))
        .await
        .expect("store child");
    let writing = {
        let counter = counter.clone();
        tokio::spawn(async move { counter.ask(CounterMessage::Add(4)).await })
    };
    wait_at_barrier(Arc::clone(&gate), false).await;

    let mut aborting = tokio::spawn(async move { store.abort().await });
    assert!(
        timeout(Duration::from_millis(50), &mut aborting)
            .await
            .is_err(),
        "Store completion fired while its blocking write was still parked"
    );

    wait_at_barrier(Arc::clone(&gate), true).await;
    timeout(Duration::from_secs(2), &mut aborting)
        .await
        .expect("Store cleanup did not finish after releasing the write")
        .expect("Store abort task");
    assert!(writing.await.expect("write task").is_err());
    counter.ask_stop().await.expect("counter stop");
    system.stop_system();
    runner_task.await.expect("system runner");
}
