//! Blocking-I/O worker owned by one store actor.

use super::{PersistentActor, StoreCommand, StoreEngine, StoreResponse};
use crate::error::{Error, StoreOperation};
use ave_actors_actor::{Error as ActorError, SpawnedTasks};
use borsh::{BorshDeserialize, BorshSerialize};
use std::any::Any;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Mutex, Notify, Semaphore, oneshot};
use tokio::task::spawn_blocking;
use tracing::error;

/// Maximum number of queued commands, including the shutdown marker.
///
/// The executing command owns its permit too, bounding command payloads even
/// while a backend write is stalled.
const STORE_QUEUE_CAPACITY: usize = 64;

type WorkerResult<A> = Result<StoreResponse<A>, ActorError>;

fn worker_error(
    operation: StoreOperation,
    reason: impl Into<String>,
) -> ActorError {
    ActorError::StoreOperation {
        operation: operation.to_string(),
        reason: reason.into(),
        code: None,
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload.downcast_ref::<&str>().map_or_else(
        || {
            payload.downcast_ref::<String>().map_or_else(
                || "non-string panic payload".to_owned(),
                Clone::clone,
            )
        },
        |message| (*message).to_owned(),
    )
}

enum WorkerCommand<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    Command(StoreCommand<A>),
    SnapshotIfNeeded,
    Shutdown,
}

const fn command_operation<A>(command: &WorkerCommand<A>) -> StoreOperation
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    match command {
        WorkerCommand::Command(command) => match command {
            StoreCommand::Persist { .. } => StoreOperation::Persist,
            StoreCommand::Snapshot(_) => StoreOperation::Snapshot,
            StoreCommand::LastEvent => StoreOperation::LastEvent,
            StoreCommand::NextEventNumber => StoreOperation::NextEventNumber,
            StoreCommand::LastEventsFrom(_) => StoreOperation::GetLatestEvents,
            StoreCommand::GetEvents { .. } => StoreOperation::GetEventsRange,
            StoreCommand::Recover => StoreOperation::Recover,
            StoreCommand::Purge => StoreOperation::Purge,
            StoreCommand::SnapshotIfNeeded(_) => StoreOperation::Snapshot,
        },
        WorkerCommand::SnapshotIfNeeded => StoreOperation::Snapshot,
        WorkerCommand::Shutdown => StoreOperation::Worker,
    }
}

struct QueuedCommand<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    command: WorkerCommand<A>,
    reply: oneshot::Sender<WorkerResult<A>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct RunningReset<'a> {
    running: &'a AtomicBool,
    idle: &'a Notify,
    armed: bool,
}

impl Drop for RunningReset<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.running.store(false, Ordering::Release);
            self.idle.notify_waiters();
        }
    }
}

fn drop_engine_checked<A>(engine: Option<StoreEngine<A>>) -> Result<(), String>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    let Some(engine) = engine else {
        return Ok(());
    };
    std::panic::catch_unwind(AssertUnwindSafe(move || drop(engine))).map_err(
        |payload| {
            format!(
                "store engine drop panicked: {}",
                panic_message(payload.as_ref())
            )
        },
    )
}

fn stop_manager(
    on_stop: Option<Box<dyn FnOnce() -> Result<(), Error> + Send>>,
) -> Result<(), String> {
    let Some(on_stop) = on_stop else {
        return Ok(());
    };
    match std::panic::catch_unwind(AssertUnwindSafe(on_stop)) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(format!("store manager stop failed: {error}")),
        Err(payload) => Err(format!(
            "store manager stop panicked: {}",
            panic_message(payload.as_ref())
        )),
    }
}

fn dispose_engine<A>(mut engine: Option<StoreEngine<A>>) -> Result<(), String>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    let on_stop = engine.as_mut().and_then(|store| store.on_stop.take());
    let drop_result = drop_engine_checked(engine.take());
    let stop_result = stop_manager(on_stop);
    match (drop_result, stop_result) {
        (Err(error), _) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

fn cleanup_engine<A>(engine: StoreEngine<A>)
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    if let Err(error) = dispose_engine(Some(engine)) {
        error!(error = %error, "Store engine cleanup failed");
    }
}

/// Serializes every engine access on one blocking drain at a time.
///
/// If the engine panics during a command (or while being dropped), the worker
/// becomes poisoned and closed: the failing command receives an error with its
/// operation, queued commands are rejected immediately, and the engine is
/// dropped outside the runtime so a later `Store` can recover only durable
/// consistent data.
pub struct StoreWorker<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    /// Ownership moves into the active drain. `None` therefore means either
    /// "running exclusively on the blocking pool" or "shut down".
    engine: Mutex<Option<StoreEngine<A>>>,
    queue: Mutex<VecDeque<QueuedCommand<A>>>,
    semaphore: Arc<Semaphore>,
    running: AtomicBool,
    closing: AtomicBool,
    poisoned: AtomicBool,
    poison_reason: std::sync::Mutex<Option<String>>,
    idle: Notify,
    /// Actor-owned tracker: aborting the Store still waits for blocking I/O.
    spawner: std::sync::Mutex<Option<Arc<SpawnedTasks>>>,
}

impl<A> StoreWorker<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn empty() -> Self {
        Self {
            engine: Mutex::new(None),
            queue: Mutex::new(VecDeque::new()),
            semaphore: Arc::new(Semaphore::new(STORE_QUEUE_CAPACITY)),
            running: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            poison_reason: std::sync::Mutex::new(None),
            idle: Notify::new(),
            spawner: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn from_engine(engine: StoreEngine<A>) -> Arc<Self> {
        let mut worker = Self::empty();
        worker.engine = Mutex::new(Some(engine));
        Arc::new(worker)
    }

    pub(crate) fn set_spawner(&self, spawner: Arc<SpawnedTasks>) {
        *self
            .spawner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(spawner);
    }

    /// Creates handles, adopts the fence and writes the baseline off runtime.
    pub(crate) async fn start<F>(
        spawner: Arc<SpawnedTasks>,
        initialize: F,
    ) -> Result<Arc<Self>, Error>
    where
        F: FnOnce() -> Result<StoreEngine<A>, Error> + Send + 'static,
    {
        let engine =
            spawner.spawn_blocking(initialize).await.map_err(|error| {
                Error::Store {
                    operation: StoreOperation::StoreInit,
                    reason: format!(
                        "store initialization failed to join: {error}"
                    ),
                    source: None,
                    code: None,
                }
            })??;
        let worker = Arc::new(Self::empty());
        worker.set_spawner(spawner);
        *worker.engine.lock().await = Some(engine);
        Ok(worker)
    }

    pub(crate) async fn submit(
        self: &Arc<Self>,
        command: StoreCommand<A>,
    ) -> WorkerResult<A> {
        self.enqueue(WorkerCommand::Command(command), false).await
    }

    pub(crate) async fn snapshot_if_needed(
        self: &Arc<Self>,
    ) -> WorkerResult<A> {
        self.enqueue(WorkerCommand::SnapshotIfNeeded, false).await
    }

    /// Closes admission, drains every accepted command, then drops the engine
    /// on Tokio's blocking pool. Backend/path release is therefore part of
    /// actor I/O completion rather than detached cleanup.
    pub(crate) async fn shutdown(self: &Arc<Self>) -> Result<(), ActorError> {
        let first = !self.closing.swap(true, Ordering::AcqRel);
        if first {
            let result = self.enqueue(WorkerCommand::Shutdown, true).await;
            self.wait_shutdown().await;
            return result.map(|_| ());
        }
        self.wait_shutdown().await;
        Ok(())
    }

    pub(crate) fn initiate_close(&self) {
        self.closing.store(true, Ordering::Release);
        self.semaphore.close();
        self.idle.notify_waiters();
    }

    fn mark_poisoned(&self, reason: String) {
        {
            let mut stored = self
                .poison_reason
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if stored.is_none() {
                *stored = Some(reason);
            }
        }
        self.poisoned.store(true, Ordering::Release);
        self.closing.store(true, Ordering::Release);
        self.semaphore.close();
        self.idle.notify_waiters();
    }

    fn poisoned_error(&self, operation: StoreOperation) -> Option<ActorError> {
        if !self.poisoned.load(Ordering::Acquire) {
            return None;
        }
        let reason = self
            .poison_reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .unwrap_or_else(|| "store worker is poisoned".to_owned());
        Some(worker_error(operation, reason))
    }

    async fn enqueue(
        self: &Arc<Self>,
        command: WorkerCommand<A>,
        internal: bool,
    ) -> WorkerResult<A> {
        let operation = command_operation(&command);
        if let Some(error) = self.poisoned_error(operation) {
            return Err(error);
        }
        if !internal && self.closing.load(Ordering::Acquire) {
            return Err(worker_error(operation, "store worker is closing"));
        }

        let semaphore = Arc::clone(&self.semaphore);
        let permit = semaphore.acquire_owned().await.map_err(|_| {
            self.poisoned_error(operation).unwrap_or_else(|| {
                worker_error(operation, "store worker queue is closed")
            })
        })?;
        let (reply, result) = oneshot::channel();
        {
            let mut queue = self.queue.lock().await;
            if let Some(error) = self.poisoned_error(operation) {
                return Err(error);
            }
            if !internal && self.closing.load(Ordering::Acquire) {
                return Err(worker_error(operation, "store worker is closing"));
            }
            queue.push_back(QueuedCommand {
                command,
                reply,
                _permit: permit,
            });
        }
        if internal {
            // Wake regular waiters so they observe `closing`. The shutdown
            // marker already owns its permit and its FIFO queue position.
            self.semaphore.close();
        }

        self.ensure_drain();
        result.await.unwrap_or_else(|_| {
            Err(self.poisoned_error(operation).unwrap_or_else(|| {
                worker_error(
                    operation,
                    "store worker ended without replying to the command",
                )
            }))
        })
    }

    fn ensure_drain(self: &Arc<Self>) {
        if self
            .running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let worker = Arc::clone(self);
            let spawner = self
                .spawner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(spawner) = spawner {
                // The actor tracker retains completion even though this handle
                // is dropped. Running blocking I/O cannot be aborted, so the
                // actor's final cleanup waits for it explicitly.
                drop(spawner.spawn_blocking(move || worker.drain()));
            } else {
                // Low-level unit/users without an actor still get one blocking
                // drain; actor-backed stores always install a spawner above.
                drop(spawn_blocking(move || worker.drain()));
            }
        }
    }

    fn reject_queued(&self, reason: &str) {
        let queued: Vec<QueuedCommand<A>> = {
            let mut queue = self.queue.blocking_lock();
            queue.drain(..).collect()
        };
        for queued in queued {
            let QueuedCommand {
                command,
                reply,
                _permit,
            } = queued;
            let operation = command_operation(&command);
            let _ = reply.send(Err(worker_error(operation, reason.to_owned())));
            drop(_permit);
        }
    }

    fn drain(self: Arc<Self>) {
        let mut engine = self.engine.blocking_lock().take();
        let mut run_guard = RunningReset {
            running: &self.running,
            idle: &self.idle,
            armed: true,
        };
        loop {
            let (command, reply, permit) = {
                let mut queue = self.queue.blocking_lock();
                match queue.pop_front() {
                    Some(QueuedCommand {
                        command,
                        reply,
                        _permit: permit,
                    }) => (command, reply, permit),
                    None => {
                        // Return ownership before publishing idle: completion
                        // observers may immediately release backend managers.
                        if let Some(value) = engine.take() {
                            *self.engine.blocking_lock() = Some(value);
                        }
                        self.running.store(false, Ordering::Release);
                        if queue.is_empty() {
                            drop(queue);
                            self.idle.notify_waiters();
                            run_guard.armed = false;
                            return;
                        }
                        // Recheck under the queue lock. Producers cannot mutate
                        // it here, making the enqueue/running invariant explicit.
                        self.running.store(true, Ordering::Release);
                        engine = self.engine.blocking_lock().take();
                        continue;
                    }
                }
            };

            let operation = command_operation(&command);
            if matches!(&command, WorkerCommand::Shutdown) {
                let result = match dispose_engine(engine.take()) {
                    Ok(()) => Ok(StoreResponse::None),
                    Err(reason) => {
                        error!(error = %reason, "Store engine cleanup failed during shutdown");
                        self.mark_poisoned(reason.clone());
                        Err(worker_error(StoreOperation::Worker, reason))
                    }
                };
                let _ = reply.send(result);
                drop(permit);
                if self.poisoned.load(Ordering::Acquire) {
                    let reason = self
                        .poison_reason
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .clone()
                        .unwrap_or_else(|| {
                            "store worker is poisoned".to_owned()
                        });
                    self.reject_queued(&reason);
                }
                return;
            }

            let executed = engine.as_mut().map_or_else(
                || {
                    Ok(Err(worker_error(
                        operation,
                        "store engine is shut down",
                    )))
                },
                |store| {
                    std::panic::catch_unwind(AssertUnwindSafe(
                        || -> WorkerResult<A> {
                            match command {
                                WorkerCommand::Command(command) => {
                                    store.execute(command)
                                }
                                WorkerCommand::SnapshotIfNeeded => store
                                    .snapshot_if_needed()
                                    .map(|_| StoreResponse::None)
                                    .map_err(|error| {
                                        super::actor_store_error_from(
                                            StoreOperation::Snapshot,
                                            &error,
                                        )
                                    }),
                                WorkerCommand::Shutdown => {
                                    Ok(StoreResponse::None)
                                }
                            }
                        },
                    ))
                },
            );

            match executed {
                Ok(result) => {
                    let _ = reply.send(result);
                    drop(permit);
                }
                Err(payload) => {
                    let reason = format!(
                        "store engine panicked while draining {operation}: {}",
                        panic_message(payload.as_ref())
                    );
                    error!(
                        operation = %operation,
                        error = %reason,
                        "Store worker poisoned after engine panic"
                    );
                    self.mark_poisoned(reason.clone());
                    if let Err(error) = dispose_engine(engine.take()) {
                        error!(
                            error = %error,
                            "Store engine cleanup failed after poisoning"
                        );
                    }
                    let _ = reply
                        .send(Err(worker_error(operation, reason.clone())));
                    drop(permit);
                    self.reject_queued(&reason);
                    return;
                }
            }
        }
    }

    async fn wait_shutdown(&self) {
        loop {
            let mut notified = Box::pin(self.idle.notified());
            // `notify_waiters` has no stored permit. Register before checking
            // or the transition to idle could happen between check and await.
            let _ = notified.as_mut().enable();
            let complete = {
                let queue = self.queue.lock().await;
                queue.is_empty()
                    && !self.running.load(Ordering::Acquire)
                    && self.engine.lock().await.is_none()
            };
            if complete {
                return;
            }
            notified.await;
        }
    }

    #[cfg(test)]
    fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    #[cfg(test)]
    async fn queued_len(&self) -> usize {
        self.queue.lock().await.len()
    }
}

impl<A> Drop for StoreWorker<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn drop(&mut self) {
        self.initiate_close();
        let engine = self
            .engine
            .try_lock()
            .ok()
            .and_then(|mut engine| engine.take());
        let Some(engine) = engine else {
            return;
        };
        let spawner = self
            .spawner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if tokio::runtime::Handle::try_current().is_ok() {
            if let Some(spawner) = spawner {
                drop(spawner.spawn_blocking(move || cleanup_engine(engine)));
            } else {
                drop(tokio::task::spawn_blocking(move || {
                    cleanup_engine(engine)
                }));
            }
            return;
        }
        cleanup_engine(engine);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::{BatchOp, BatchWrite, Collection, DbManager, State};
    use crate::memory::{MemoryManager, MemoryStore};
    use crate::store::tests::{CounterActor, CounterEvent, CounterState};
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;
    use test_log::test;
    use tokio::time::timeout;

    struct Gate {
        entered: Barrier,
        release: Barrier,
        enabled: AtomicBool,
    }

    impl Gate {
        fn new() -> Self {
            Self {
                entered: Barrier::new(2),
                release: Barrier::new(2),
                enabled: AtomicBool::new(true),
            }
        }
    }

    struct GateBatch {
        inner: Box<dyn BatchWrite>,
        gate: Arc<Gate>,
    }

    impl BatchWrite for GateBatch {
        fn write_batch(
            &self,
            prefix: &str,
            ops: &[BatchOp<'_>],
        ) -> Result<(), Error> {
            let is_event =
                ops.iter().any(|op| matches!(op, BatchOp::PutEvent { .. }));
            if is_event && self.gate.enabled.load(Ordering::Acquire) {
                self.gate.entered.wait();
                self.gate.release.wait();
            }
            self.inner.write_batch(prefix, ops)
        }
    }

    fn worker_with_gate(gate: Arc<Gate>) -> Arc<StoreWorker<CounterActor>> {
        let manager = MemoryManager::default();
        let mut engine = StoreEngine::<CounterActor>::test_new(
            "store",
            "worker_gate",
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let inner = manager.batch_writer().expect("memory batch writer");
        engine.batch = Some(Box::new(GateBatch { inner, gate }));
        StoreWorker::from_engine(engine)
    }

    fn persist(value: i32) -> StoreCommand<CounterActor> {
        StoreCommand::Persist {
            event: Arc::new(CounterEvent(value)),
            state: Arc::new(CounterState { value }),
            snapshot_every: None,
        }
    }

    async fn wait_at_barrier(barrier: Arc<Gate>, release: bool) {
        spawn_blocking(move || {
            if release {
                barrier.release.wait();
            } else {
                barrier.entered.wait();
            }
        })
        .await
        .expect("barrier wait");
    }

    #[test(tokio::test)]
    async fn worker_preserves_fifo_for_one_hundred_commands() {
        let engine = StoreEngine::<CounterActor>::test_new(
            "store",
            "worker_fifo",
            MemoryManager::default(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let worker = StoreWorker::from_engine(engine);

        for value in 0..100 {
            let response = worker.submit(persist(value)).await;
            assert!(matches!(response, Ok(StoreResponse::Persisted)));
        }
        let response = worker
            .submit(StoreCommand::GetEvents { from: 0, to: 99 })
            .await
            .expect("events query");
        let StoreResponse::Events(events) = response else {
            panic!("expected events");
        };
        let values =
            events.into_iter().map(|event| event.0).collect::<Vec<_>>();
        assert_eq!(values, (0..100).collect::<Vec<_>>());
        worker.shutdown().await.expect("shutdown");
    }

    #[test(tokio::test)]
    async fn worker_applies_backpressure_at_its_fixed_bound() {
        let gate = Arc::new(Gate::new());
        let worker = worker_with_gate(Arc::clone(&gate));
        let first = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.submit(persist(1)).await })
        };
        wait_at_barrier(Arc::clone(&gate), false).await;

        // The active write holds one of the 64 permits. Exactly 63 more
        // commands fit; submission 65 must wait instead of growing the queue.
        let mut queued = Vec::new();
        for _ in 0..(STORE_QUEUE_CAPACITY - 1) {
            let worker = Arc::clone(&worker);
            queued.push(tokio::spawn(async move {
                worker.submit(StoreCommand::NextEventNumber).await
            }));
        }
        timeout(Duration::from_secs(2), async {
            loop {
                if worker.queued_len().await == STORE_QUEUE_CAPACITY - 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("queue should reach its bound");
        assert_eq!(worker.available_permits(), 0);
        assert_eq!(worker.queued_len().await, STORE_QUEUE_CAPACITY - 1);

        let mut overflow = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move {
                worker.submit(StoreCommand::NextEventNumber).await
            })
        };
        assert!(
            timeout(Duration::from_millis(50), &mut overflow)
                .await
                .is_err(),
            "a full queue must exert backpressure"
        );

        wait_at_barrier(Arc::clone(&gate), true).await;
        assert!(matches!(
            first.await.expect("first task"),
            Ok(StoreResponse::Persisted)
        ));
        for task in queued {
            assert!(matches!(
                task.await.expect("queued task"),
                Ok(StoreResponse::NextEventNumber(_))
            ));
        }
        assert!(matches!(
            overflow.await.expect("overflow task"),
            Ok(StoreResponse::NextEventNumber(_))
        ));
        worker.shutdown().await.expect("shutdown");
    }

    struct PanicBatch {
        inner: Box<dyn BatchWrite>,
        panic_next: Arc<AtomicBool>,
    }

    impl BatchWrite for PanicBatch {
        fn write_batch(
            &self,
            prefix: &str,
            ops: &[BatchOp<'_>],
        ) -> Result<(), Error> {
            if self.panic_next.swap(false, Ordering::AcqRel) {
                panic!("injected batch panic");
            }
            self.inner.write_batch(prefix, ops)
        }
    }

    fn worker_with_panicking_batch() -> (
        Arc<StoreWorker<CounterActor>>,
        MemoryManager,
        Arc<AtomicBool>,
        &'static str,
    ) {
        let manager = MemoryManager::default();
        let prefix = "worker_panic";
        let mut engine = StoreEngine::<CounterActor>::test_new(
            "store",
            prefix,
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let inner = manager.batch_writer().expect("memory batch writer");
        let panic_next = Arc::new(AtomicBool::new(false));
        engine.batch = Some(Box::new(PanicBatch {
            inner,
            panic_next: Arc::clone(&panic_next),
        }));
        (
            StoreWorker::from_engine(engine),
            manager,
            panic_next,
            prefix,
        )
    }

    struct BlockingPanicBatch {
        inner: Box<dyn BatchWrite>,
        gate: Arc<Gate>,
        panic_next: Arc<AtomicBool>,
    }

    impl BatchWrite for BlockingPanicBatch {
        fn write_batch(
            &self,
            prefix: &str,
            ops: &[BatchOp<'_>],
        ) -> Result<(), Error> {
            if self.panic_next.swap(false, Ordering::AcqRel) {
                self.gate.entered.wait();
                self.gate.release.wait();
                panic!("injected gated batch panic");
            }
            self.inner.write_batch(prefix, ops)
        }
    }

    #[test(tokio::test)]
    async fn engine_panic_rejects_already_queued_commands() {
        let manager = MemoryManager::default();
        let prefix = "worker_queued_panic";
        let mut engine = StoreEngine::<CounterActor>::test_new(
            "store",
            prefix,
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let gate = Arc::new(Gate::new());
        let panic_next = Arc::new(AtomicBool::new(true));
        engine.batch = Some(Box::new(BlockingPanicBatch {
            inner: manager.batch_writer().expect("memory batch writer"),
            gate: Arc::clone(&gate),
            panic_next,
        }));
        let worker = StoreWorker::from_engine(engine);

        let first = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.submit(persist(1)).await })
        };
        wait_at_barrier(Arc::clone(&gate), false).await;
        let queued = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move {
                worker
                    .submit(StoreCommand::GetEvents { from: 0, to: 10 })
                    .await
            })
        };
        timeout(Duration::from_secs(2), async {
            loop {
                if worker.queued_len().await == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second command must be queued behind the panicking write");

        wait_at_barrier(Arc::clone(&gate), true).await;
        let first = timeout(Duration::from_secs(2), first)
            .await
            .expect("first command must finish")
            .expect("first task");
        assert!(matches!(
            first,
            Err(ActorError::StoreOperation { operation, .. })
                if operation == "persist"
        ));
        let queued = timeout(Duration::from_secs(2), queued)
            .await
            .expect("queued command must be rejected promptly")
            .expect("queued task");
        match queued {
            Err(ActorError::StoreOperation {
                operation, reason, ..
            }) => {
                assert_eq!(operation, "get_events_range");
                assert!(reason.contains("panicked"), "{reason}");
            }
            other => panic!("expected poisoned error, got {other:?}"),
        }
        let events = manager
            .create_collection("store_events", prefix)
            .expect("events handle");
        assert!(Collection::last(&events).expect("last").is_none());
        timeout(Duration::from_secs(2), worker.shutdown())
            .await
            .expect("shutdown after queued rejection must not hang")
            .expect("shutdown");
    }

    #[test(tokio::test)]
    async fn engine_panic_poisons_worker_and_rejects_queued_commands() {
        let (worker, manager, panic_next, prefix) =
            worker_with_panicking_batch();
        worker
            .submit(persist(1))
            .await
            .expect("initial durable event");
        panic_next.store(true, Ordering::Release);

        let first = worker.submit(persist(2)).await;
        match first {
            Err(ActorError::StoreOperation {
                operation, reason, ..
            }) => {
                assert_eq!(operation, "persist");
                assert!(reason.contains("panicked"), "{reason}");
            }
            other => panic!("expected panic error, got {other:?}"),
        }

        let second = timeout(
            Duration::from_secs(2),
            worker.submit(StoreCommand::GetEvents { from: 0, to: 10 }),
        )
        .await
        .expect("subsequent command must be rejected promptly");
        match second {
            Err(ActorError::StoreOperation {
                operation, reason, ..
            }) => {
                assert_eq!(operation, "get_events_range");
                assert!(reason.contains("panicked"), "{reason}");
            }
            other => panic!("expected poisoned error, got {other:?}"),
        }

        let events = manager
            .create_collection("store_events", prefix)
            .expect("events handle");
        let last = Collection::last(&events)
            .expect("last")
            .expect("the initial event must remain durable");
        assert_eq!(last.0, event_key(0));

        timeout(Duration::from_secs(2), worker.shutdown())
            .await
            .expect("poisoned shutdown must not hang")
            .expect("poisoned shutdown must release the engine");
        assert!(worker.submit(persist(3)).await.is_err());

        // A fresh worker over the same backend sees only the durable event
        // and continues from the next sequence number.
        let reopened = StoreEngine::<CounterActor>::test_new(
            "store",
            prefix,
            manager,
            None,
            Arc::new(CounterState::default()),
        )
        .expect("reopened engine");
        let reopened = StoreWorker::from_engine(reopened);
        assert!(matches!(
            reopened
                .submit(StoreCommand::NextEventNumber)
                .await
                .expect("next event number"),
            StoreResponse::NextEventNumber(1)
        ));
        reopened
            .submit(persist(3))
            .await
            .expect("persist after reopen");
        reopened.shutdown().await.expect("reopened shutdown");
        let last = Collection::last(&events)
            .expect("last")
            .expect("durable event after reopen");
        assert_eq!(last.0, event_key(1));
    }

    fn event_key(sequence: u64) -> String {
        format!("{sequence:020}")
    }

    struct PanicDropState {
        inner: MemoryStore,
        armed: Arc<AtomicBool>,
    }

    impl State for PanicDropState {
        fn name(&self) -> &str {
            State::name(&self.inner)
        }

        fn get(&self) -> Result<Vec<u8>, Error> {
            State::get(&self.inner)
        }

        fn put(&mut self, data: &[u8]) -> Result<(), Error> {
            State::put(&mut self.inner, data)
        }

        fn del(&mut self) -> Result<(), Error> {
            State::del(&mut self.inner)
        }

        fn purge(&mut self) -> Result<(), Error> {
            State::purge(&mut self.inner)
        }

        fn compare_and_swap(
            &mut self,
            old: Option<&[u8]>,
            new: &[u8],
        ) -> Result<bool, Error> {
            State::compare_and_swap(&mut self.inner, old, new)
        }
    }

    impl Drop for PanicDropState {
        fn drop(&mut self) {
            if self.armed.swap(false, Ordering::AcqRel) {
                panic!("injected engine drop panic");
            }
        }
    }

    #[test(tokio::test)]
    async fn engine_drop_panic_does_not_hang_shutdown() {
        let manager = MemoryManager::default();
        let prefix = "worker_drop_panic";
        let mut engine = StoreEngine::<CounterActor>::test_new(
            "store",
            prefix,
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let armed = Arc::new(AtomicBool::new(true));
        engine.metadata = Box::new(PanicDropState {
            inner: manager
                .create_state("store_metadata", prefix)
                .expect("metadata handle"),
            armed: Arc::clone(&armed),
        });
        let worker = StoreWorker::from_engine(engine);

        let error = timeout(Duration::from_secs(2), worker.shutdown())
            .await
            .expect("drop panic must not hang shutdown")
            .expect_err("drop panic must be reported");
        match error {
            ActorError::StoreOperation {
                operation, reason, ..
            } => {
                assert_eq!(operation, "worker");
                assert!(reason.contains("drop panicked"), "{reason}");
            }
            other => panic!("expected drop panic error, got {other:?}"),
        }
        assert!(worker.submit(StoreCommand::NextEventNumber).await.is_err());
        timeout(Duration::from_secs(2), worker.shutdown())
            .await
            .expect("second shutdown must not hang")
            .expect("cleanup already completed");
    }

    #[test(tokio::test)]
    async fn manager_stop_failure_and_panic_do_not_hang_shutdown() {
        for panic in [false, true] {
            let manager = MemoryManager::default();
            let prefix = if panic {
                "worker_stop_panic"
            } else {
                "worker_stop_error"
            };
            let mut engine = StoreEngine::<CounterActor>::test_new(
                "store",
                prefix,
                manager,
                None,
                Arc::new(CounterState::default()),
            )
            .expect("test engine");
            let calls = Arc::new(AtomicUsize::new(0));
            let calls_clone = Arc::clone(&calls);
            engine.on_stop = Some(Box::new(move || {
                calls_clone.fetch_add(1, Ordering::SeqCst);
                if panic {
                    panic!("injected manager stop panic");
                }
                Err(Error::Store {
                    operation: StoreOperation::Worker,
                    reason: "injected manager stop failure".to_owned(),
                    source: None,
                    code: None,
                })
            }));
            let worker = StoreWorker::from_engine(engine);
            let error = timeout(Duration::from_secs(2), worker.shutdown())
                .await
                .expect("stop failure must not hang shutdown")
                .expect_err("stop failure must be reported");
            match error {
                ActorError::StoreOperation {
                    operation, reason, ..
                } => {
                    assert_eq!(operation, "worker");
                    if panic {
                        assert!(reason.contains("stop panicked"), "{reason}");
                    } else {
                        assert!(reason.contains("stop failed"), "{reason}");
                    }
                }
                other => panic!("expected worker error, got {other:?}"),
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            timeout(Duration::from_secs(2), worker.shutdown())
                .await
                .expect("second shutdown must not hang")
                .expect("cleanup already completed");
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(worker.submit(persist(1)).await.is_err());
        }
    }

    #[test(tokio::test)]
    async fn manager_stop_hook_runs_once_on_normal_shutdown() {
        let engine = StoreEngine::<CounterActor>::test_new(
            "store",
            "worker_stop_once",
            MemoryManager::default(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let mut engine = engine;
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&calls);
        engine.on_stop = Some(Box::new(move || {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }));
        let worker = StoreWorker::from_engine(engine);
        worker.shutdown().await.expect("shutdown");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        drop(worker);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test(tokio::test)]
    async fn closed_worker_reports_the_attempted_operation() {
        let engine = StoreEngine::<CounterActor>::test_new(
            "store",
            "worker_operation",
            MemoryManager::default(),
            None,
            Arc::new(CounterState::default()),
        )
        .expect("test engine");
        let worker = StoreWorker::from_engine(engine);
        worker.shutdown().await.expect("shutdown");

        match worker.submit(persist(3)).await {
            Err(ActorError::StoreOperation {
                operation, reason, ..
            }) => {
                assert_eq!(operation, "persist");
                assert!(reason.contains("closing"), "{reason}");
            }
            other => panic!("expected closing error, got {other:?}"),
        }
        match worker.submit(StoreCommand::NextEventNumber).await {
            Err(ActorError::StoreOperation { operation, .. }) => {
                assert_eq!(operation, "next_event_number");
            }
            other => panic!("expected closing error, got {other:?}"),
        }
    }

    #[test(tokio::test)]
    async fn shutdown_waits_for_a_blocked_write_and_releases_engine() {
        let gate = Arc::new(Gate::new());
        let worker = worker_with_gate(Arc::clone(&gate));
        let first = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.submit(persist(7)).await })
        };
        wait_at_barrier(Arc::clone(&gate), false).await;

        let mut stopping = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.shutdown().await })
        };
        assert!(
            timeout(Duration::from_millis(50), &mut stopping)
                .await
                .is_err(),
            "shutdown must not complete while I/O is blocked"
        );
        wait_at_barrier(Arc::clone(&gate), true).await;
        assert!(matches!(
            first.await.expect("write task"),
            Ok(StoreResponse::Persisted)
        ));
        stopping.await.expect("shutdown task").expect("shutdown");
        assert!(worker.submit(StoreCommand::NextEventNumber).await.is_err());
    }
}
