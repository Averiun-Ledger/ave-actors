//! Blocking-I/O worker owned by one store actor.

use super::{PersistentActor, StoreCommand, StoreEngine, StoreResponse};
use crate::error::{Error, StoreOperation};
use ave_actors_actor::{Error as ActorError, SpawnedTasks};
use borsh::{BorshDeserialize, BorshSerialize};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Mutex, Notify, Semaphore, oneshot};
use tokio::task::spawn_blocking;

/// Maximum number of queued commands, including the shutdown marker.
///
/// The executing command owns its permit too, bounding command payloads even
/// while a backend write is stalled.
const STORE_QUEUE_CAPACITY: usize = 64;

type WorkerResult<A> = Result<StoreResponse<A>, ActorError>;

fn worker_error(reason: impl Into<String>) -> ActorError {
    ActorError::StoreOperation {
        operation: StoreOperation::StoreInit.to_string(),
        reason: reason.into(),
        code: None,
    }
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

struct QueuedCommand<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    command: WorkerCommand<A>,
    reply: oneshot::Sender<WorkerResult<A>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

/// Serializes every engine access on one blocking drain at a time.
pub(crate) struct StoreWorker<A>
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

    async fn enqueue(
        self: &Arc<Self>,
        command: WorkerCommand<A>,
        internal: bool,
    ) -> WorkerResult<A> {
        if !internal && self.closing.load(Ordering::Acquire) {
            return Err(worker_error("store worker is closing"));
        }

        let semaphore = Arc::clone(&self.semaphore);
        let permit = semaphore
            .acquire_owned()
            .await
            .map_err(|_| worker_error("store worker queue is closed"))?;
        let (reply, result) = oneshot::channel();
        {
            let mut queue = self.queue.lock().await;
            if !internal && self.closing.load(Ordering::Acquire) {
                return Err(worker_error("store worker is closing"));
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
        match result.await {
            Ok(result) => result,
            Err(_) => Err(worker_error(
                "store worker ended without replying to the command",
            )),
        }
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

    fn drain(self: Arc<Self>) {
        let mut engine = self.engine.blocking_lock().take();
        loop {
            let job = {
                let mut queue = self.queue.blocking_lock();
                match queue.pop_front() {
                    Some(job) => job,
                    None => {
                        // Return ownership before publishing idle: completion
                        // observers may immediately release backend managers.
                        if let Some(value) = engine.take() {
                            *self.engine.blocking_lock() = Some(value);
                        }
                        self.running.store(false, Ordering::Release);
                        if queue.is_empty() {
                            self.idle.notify_waiters();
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

            let QueuedCommand {
                command,
                reply,
                _permit: permit,
            } = job;
            let shutdown = matches!(&command, WorkerCommand::Shutdown);
            let result = if shutdown {
                Ok(StoreResponse::None)
            } else if let Some(store) = engine.as_mut() {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || match command {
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
                        WorkerCommand::Shutdown => Ok(StoreResponse::None),
                    },
                )) {
                    Ok(result) => result,
                    Err(_) => Err(worker_error(
                        "store engine panicked while draining",
                    )),
                }
            } else {
                Err(worker_error("store engine is shut down"))
            };
            let _ = reply.send(result);
            drop(permit);

            if shutdown {
                // No later public command can be admitted after `closing`.
                // Dropping here releases RocksDB/SQLite handles off runtime.
                drop(engine.take());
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::{BatchOp, BatchWrite, DbManager};
    use crate::memory::MemoryManager;
    use crate::store::tests::{CounterActor, CounterEvent, CounterState};
    use std::sync::Barrier;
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
