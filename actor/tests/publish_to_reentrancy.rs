//! `publish_to` must drop its sink registry guard before invoking
//! `Sink::send`, so tracing dispatch callbacks can mutate the sink map.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, Error, Event, Handler, Message,
    NotPersistentActor, Response, SinkEntry, Subscriber, TestSystem,
};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::info_span;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Evt(u32);

impl Event for Evt {}

#[derive(Debug, Clone)]
enum Msg {
    Publish(u32),
    Ping,
}

impl Message for Msg {}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Resp {
    Done,
    Pong,
}

impl Response for Resp {}

struct Emitter;

impl NotPersistentActor for Emitter {}

#[async_trait]
impl Actor for Emitter {
    type Message = Msg;
    type Response = Resp;
    type Event = Evt;
    type SinkEvent = Evt;
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("PublishToEmitter", id = %id)
    }
}

#[async_trait]
impl Handler<Self> for Emitter {
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<Resp, Error> {
        match msg {
            Msg::Publish(id) => {
                ctx.publish_to("sink", Evt(id));
                Ok(Resp::Done)
            }
            Msg::Ping => Ok(Resp::Pong),
        }
    }
}

struct NoopSubscriber;

#[async_trait]
impl Subscriber<Evt> for NoopSubscriber {
    async fn notify(&self, _event: Arc<Evt>) -> Result<(), Error> {
        Ok(())
    }
}

static HOOK: Mutex<Option<Arc<dyn Fn() + Send + Sync>>> = Mutex::new(None);
static ACTIVE: AtomicBool = AtomicBool::new(false);

struct ReentrantSubscriber;

impl tracing::Subscriber for ReentrantSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.level() <= &tracing::Level::WARN
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::WARN)
    }

    fn new_span(
        &self,
        _span: &tracing::span::Attributes<'_>,
    ) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(
        &self,
        _span: &tracing::span::Id,
        _values: &tracing::span::Record<'_>,
    ) {
    }

    fn record_follows_from(
        &self,
        _span: &tracing::span::Id,
        _follows: &tracing::span::Id,
    ) {
    }

    fn event(&self, _event: &tracing::Event<'_>) {
        if ACTIVE.swap(false, Ordering::SeqCst) {
            let hook = HOOK
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(hook) = hook {
                hook();
            }
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publish_to_logging_can_remove_and_replace_same_sink() {
    let _ = tracing::subscriber::set_global_default(ReentrantSubscriber);

    let harness = TestSystem::start();
    let emitter = harness
        .system()
        .create_root_actor("publish-to-emitter", Emitter)
        .await
        .unwrap();
    let sink = emitter
        .register_sink_with_buffer("sink", None, 1)
        .expect("register sink");

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    sink.add_entry(SinkEntry::new("blocker", NoopSubscriber).filter(
        move |_event| {
            let _ = entered_tx.send(());
            let _ = release_rx
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .recv();
            true
        },
    ))
    .expect("add blocking filter");

    // The dispatcher consumes event 0 and parks in the synchronous filter;
    // event 1 then fills the sink's one-slot channel.
    sink.send(Arc::new(Evt(0)));
    tokio::task::spawn_blocking(move || {
        entered_rx.recv_timeout(Duration::from_secs(2))
    })
    .await
    .expect("wait task")
    .expect("dispatcher must enter the filter");
    sink.send(Arc::new(Evt(1)));

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_actor = emitter.clone();
    let hook_counter = Arc::clone(&hook_calls);
    *HOOK.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
        Some(Arc::new(move || {
            hook_counter.fetch_add(1, Ordering::SeqCst);
            let _ = hook_actor.remove_sink("sink");
            let _ = hook_actor.register_sink("sink", None);
        }));
    ACTIVE.store(true, Ordering::SeqCst);

    let publish = emitter.ask(Msg::Publish(2));
    let response = tokio::time::timeout(Duration::from_secs(2), publish)
        .await
        .expect("publish_to must not deadlock on reentrant sink logging")
        .expect("publish ask");
    assert_eq!(response, Resp::Done);
    assert_eq!(
        hook_calls.load(Ordering::SeqCst),
        1,
        "warning from the full sink buffer must trigger the tracing callback"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), emitter.ask(Msg::Ping))
            .await
            .expect("actor must remain responsive")
            .expect("ping"),
        Resp::Pong
    );

    release_tx.send(()).expect("release filter");
    harness.shutdown().await;
}
