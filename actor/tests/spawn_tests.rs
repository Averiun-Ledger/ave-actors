//! Tests for `ActorContext::spawn`, a `tokio::spawn` wrapper whose tasks are
//! aborted when the actor stops.

use std::sync::{
    Arc, Mutex as StdMutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorRef, Error, Handler, Message,
    NotPersistentActor, ProbeActor, Response, TestProbe, TestSystem,
};
use serde::{Deserialize, Serialize};
use test_log::test;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::info_span;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum SpawnMsg {
    RunTask,
    RunLongTask,
    SendToOther,
    GetFlag,
}

impl Message for SpawnMsg {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SpawnResponse {
    value: bool,
}

impl Response for SpawnResponse {}

#[derive(Clone)]
struct SpawnActor {
    flag: Arc<Mutex<bool>>,
    target: Option<ActorRef<ProbeActor<TargetMsg>>>,
}

impl NotPersistentActor for SpawnActor {}

#[async_trait]
impl Actor for SpawnActor {
    type Message = SpawnMsg;
    type Response = SpawnResponse;
    type Event = ();
    type SinkEvent = Self::Event;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("SpawnActor", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for SpawnActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SpawnMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<SpawnResponse, Error> {
        match msg {
            SpawnMsg::RunTask => {
                let flag = self.flag.clone();
                ctx.spawn(async move {
                    // timing: simulated work delay inside the spawned task.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    *flag.lock().await = true;
                });
            }
            SpawnMsg::RunLongTask => {
                let flag = self.flag.clone();
                ctx.spawn(async move {
                    // timing: very long task so the abort-on-stop test can
                    // verify cancellation well before completion.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    *flag.lock().await = true;
                });
            }
            SpawnMsg::SendToOther => {
                if let Some(target) = self.target.clone() {
                    ctx.spawn(async move {
                        // timing: simulated delay before the spawned task
                        // delivers to the other actor.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        let _ = target.tell(TargetMsg::Ping).await;
                    });
                }
            }
            SpawnMsg::GetFlag => {
                return Ok(SpawnResponse {
                    value: *self.flag.lock().await,
                });
            }
        }
        Ok(SpawnResponse { value: false })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum TargetMsg {
    Ping,
}

impl Message for TargetMsg {}

#[test(tokio::test)]
async fn test_spawn_runs_task() -> Result<(), Error> {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = SpawnActor {
        flag: Arc::new(Mutex::new(false)),
        target: None,
    };
    let actor_ref = system.create_root_actor("spawn_runs", actor).await?;

    actor_ref.tell(SpawnMsg::RunTask).await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let resp = actor_ref.ask(SpawnMsg::GetFlag).await?;
        if resp.value {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            return Err(Error::Functional {
                description: "spawned task did not run".to_owned(),
            });
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    harness.shutdown().await;
    Ok(())
}

#[test(tokio::test)]
async fn test_spawn_aborted_on_actor_stop() -> Result<(), Error> {
    let harness = TestSystem::start();
    let system = harness.system();

    let actor = SpawnActor {
        flag: Arc::new(Mutex::new(false)),
        target: None,
    };
    let flag = actor.flag.clone();
    let actor_ref = system.create_root_actor("spawn_aborted", actor).await?;

    actor_ref.tell(SpawnMsg::RunLongTask).await?;
    // timing: pacing pause so the spawned task starts before the actor is
    // stopped; there is no observable start signal to poll.
    tokio::time::sleep(Duration::from_millis(50)).await;
    actor_ref.ask_stop().await?;

    // timing: absence check — the task would set the flag only after 10s,
    // so a short wait plus the assert verifies it was aborted.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!*flag.lock().await, "spawned task should have been aborted");

    harness.shutdown().await;
    Ok(())
}

#[test(tokio::test)]
async fn test_spawn_can_send_to_other_actor() -> Result<(), Error> {
    let harness = TestSystem::start();
    let system = harness.system();

    let probe = TestProbe::<TargetMsg>::new();
    let target_ref = probe.spawn(system, "spawn_target").await?;

    let actor = SpawnActor {
        flag: Arc::new(Mutex::new(false)),
        target: Some(target_ref),
    };
    let actor_ref = system.create_root_actor("spawn_sender", actor).await?;

    actor_ref.tell(SpawnMsg::SendToOther).await?;

    let got = probe.expect_msg(Duration::from_secs(2)).await?;
    assert!(
        matches!(got, TargetMsg::Ping),
        "target actor did not receive delayed message, got {got:?}"
    );

    harness.shutdown().await;
    Ok(())
}

struct TaskDropCounter(Arc<AtomicUsize>);

impl Drop for TaskDropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct CompletionSpawnActor {
    handles: Arc<StdMutex<Vec<JoinHandle<()>>>>,
    drops: Arc<AtomicUsize>,
}

impl CompletionSpawnActor {
    fn track_pending_task(&self, ctx: &ActorContext<Self>) {
        let guard = TaskDropCounter(Arc::clone(&self.drops));
        let handle = ctx.spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        self.handles.lock().unwrap().push(handle);
    }
}

impl NotPersistentActor for CompletionSpawnActor {}

#[async_trait]
impl Actor for CompletionSpawnActor {
    type Message = SpawnMsg;
    type Response = SpawnResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CompletionSpawnActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.track_pending_task(ctx);
        self.track_pending_task(ctx);
        ctx.schedule(Duration::from_millis(10), SpawnMsg::GetFlag)?;
        Ok(())
    }

    async fn pre_stop(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        // This task is created after the first abort pass and must be caught
        // by the final cleanup before completion is published.
        self.track_pending_task(ctx);
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for CompletionSpawnActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: SpawnMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<SpawnResponse, Error> {
        if matches!(msg, SpawnMsg::RunLongTask) {
            self.track_pending_task(ctx);
        }
        Ok(SpawnResponse { value: false })
    }
}

#[test(tokio::test)]
async fn test_closed_waits_for_every_actor_task_handle() {
    let harness = TestSystem::start();
    let handles = Arc::new(StdMutex::new(Vec::new()));
    let drops = Arc::new(AtomicUsize::new(0));
    let actor = CompletionSpawnActor {
        handles: Arc::clone(&handles),
        drops: Arc::clone(&drops),
    };
    let actor_ref = harness
        .system()
        .create_root_actor("spawn_completion", actor)
        .await
        .unwrap();

    actor_ref.tell(SpawnMsg::RunLongTask).await.unwrap();
    actor_ref.ask(SpawnMsg::GetFlag).await.unwrap();
    actor_ref.ask_stop().await.unwrap();

    {
        let handles = handles.lock().unwrap();
        assert_eq!(handles.len(), 4, "pre_start=2, handler=1, pre_stop=1");
        assert!(
            handles.iter().all(JoinHandle::is_finished),
            "closed() returned while an actor task was still running"
        );
    }
    assert_eq!(drops.load(Ordering::SeqCst), 4);
    harness.shutdown().await;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum BlockingSpawnMsg {
    Start,
}

impl Message for BlockingSpawnMsg {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BlockingSpawnResponse;

impl Response for BlockingSpawnResponse {}

struct BlockingSpawnActor {
    started_tx: std::sync::mpsc::Sender<()>,
    release_rx: StdMutex<Option<std::sync::mpsc::Receiver<()>>>,
    pre_stop: Arc<tokio::sync::Notify>,
    handles: Arc<StdMutex<Vec<JoinHandle<u32>>>>,
    finished: Arc<AtomicUsize>,
}

impl NotPersistentActor for BlockingSpawnActor {}

#[async_trait]
impl Actor for BlockingSpawnActor {
    type Message = BlockingSpawnMsg;
    type Response = BlockingSpawnResponse;
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("BlockingSpawnActor", id = %id)
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        self.pre_stop.notify_one();
        Ok(())
    }
}

#[async_trait]
impl Handler<Self> for BlockingSpawnActor {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        message: BlockingSpawnMsg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<BlockingSpawnResponse, Error> {
        match message {
            BlockingSpawnMsg::Start => {
                let release_rx = self
                    .release_rx
                    .lock()
                    .unwrap()
                    .take()
                    .expect("start must run once");
                let started_tx = self.started_tx.clone();
                let finished = Arc::clone(&self.finished);
                let handle = ctx.spawned_tasks().spawn_blocking(move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                    finished.fetch_add(1, Ordering::SeqCst);
                    42
                });
                self.handles.lock().unwrap().push(handle);
            }
        }
        Ok(BlockingSpawnResponse)
    }
}

#[test(tokio::test)]
async fn spawn_blocking_runs_and_stop_waits_for_blocking_task() {
    let harness = TestSystem::start();
    let system = harness.system();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let pre_stop = Arc::new(tokio::sync::Notify::new());
    let handles = Arc::new(StdMutex::new(Vec::new()));
    let finished = Arc::new(AtomicUsize::new(0));
    let actor = BlockingSpawnActor {
        started_tx,
        release_rx: StdMutex::new(Some(release_rx)),
        pre_stop: Arc::clone(&pre_stop),
        handles: Arc::clone(&handles),
        finished: Arc::clone(&finished),
    };
    let actor_ref = system
        .create_root_actor("blocking_spawn", actor)
        .await
        .unwrap();

    actor_ref.ask(BlockingSpawnMsg::Start).await.unwrap();
    tokio::task::spawn_blocking(move || {
        started_rx.recv_timeout(Duration::from_secs(2))
    })
    .await
    .expect("join must succeed")
    .expect("blocking task must start");

    let stop = tokio::spawn({
        let actor_ref = actor_ref.clone();
        async move { actor_ref.ask_stop().await }
    });
    tokio::time::timeout(Duration::from_secs(2), pre_stop.notified())
        .await
        .expect("pre_stop must run");
    assert!(
        !stop.is_finished(),
        "stop must wait for the in-flight blocking task"
    );

    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), stop)
        .await
        .expect("stop must finish")
        .expect("stop task must not panic")
        .expect("ask_stop must succeed");
    assert_eq!(finished.load(Ordering::SeqCst), 1);
    let handle = handles.lock().unwrap().pop().expect("handle was stored");
    assert_eq!(handle.await.expect("blocking task must not panic"), 42);

    harness.shutdown().await;
}
