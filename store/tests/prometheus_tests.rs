#![cfg(feature = "prometheus")]

//! Integration tests for store Prometheus metrics.

use async_trait::async_trait;
use ave_actors_actor::{
    Actor, ActorContext, ActorPath, ActorSystem, Error as ActorError, Event,
    Handler, Message, Response,
};
use ave_actors_store::{
    memory::MemoryManager,
    metrics::{STORE_METRICS_HELPER, StoreMetrics},
    store::PersistentActor,
};
use borsh::{BorshDeserialize, BorshSerialize};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use test_log::test;
use tokio_util::sync::CancellationToken;
use tracing::info_span;

#[derive(Debug, Clone, Default, BorshSerialize, BorshDeserialize)]
struct CounterState {
    value: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CounterMessage {
    Add(i32),
    Snapshot,
}

impl Message for CounterMessage {}

#[derive(Debug, Clone, PartialEq)]
enum CounterResponse {
    Success,
}

impl Response for CounterResponse {}

#[derive(
    Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
)]
struct CounterEvent {
    delta: i32,
}

impl Event for CounterEvent {}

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

    fn detailed_metrics() -> bool {
        true
    }

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("CounterActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let db: MemoryManager = ctx
            .system()
            .get_helper("db")
            .expect("db helper should be installed");
        self.start_store("store", None, ctx, db, None).await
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
        let mut state = state;
        Arc::make_mut(&mut state).value += event.delta;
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
        msg: CounterMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<CounterResponse, ActorError> {
        match msg {
            CounterMessage::Add(v) => {
                self.persist(CounterEvent { delta: v }, ctx).await?;
                Ok(CounterResponse::Success)
            }
            CounterMessage::Snapshot => {
                self.snapshot(ctx).await?;
                Ok(CounterResponse::Success)
            }
        }
    }
}

fn metric_value(body: &str, metric: &str, labels: &[&str]) -> f64 {
    body.lines()
        .find_map(|line| {
            let matches_metric =
                line.strip_prefix(metric).is_some_and(|rest| {
                    rest.starts_with('{') || rest.starts_with("_total{")
                });
            if !matches_metric
                || !labels.iter().all(|label| line.contains(label))
            {
                return None;
            }
            line.rsplit_once(' ')
                .and_then(|(_, value)| value.parse::<f64>().ok())
        })
        .unwrap_or(0.0)
}

async fn join_runner(
    handle: tokio::task::JoinHandle<ave_actors_actor::ShutdownReason>,
) -> Result<(), ActorError> {
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .map_err(|_| ActorError::Functional {
            description: "runner timed out".to_owned(),
        })?
        .map_err(|_| ActorError::Functional {
            description: "runner panicked".to_owned(),
        })?;
    Ok(())
}

#[test(tokio::test)]
async fn store_metrics_are_registered_and_emitted() -> Result<(), ActorError> {
    let mut registry = prometheus_client::registry::Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let store_metrics = StoreMetrics::new();
    store_metrics.register_into(&mut registry);
    system.add_helper(STORE_METRICS_HELPER, Arc::new(store_metrics));

    system.add_helper("db", MemoryManager::default());

    let actor = system
        .create_root_actor("counter", CounterActor::initial(()))
        .await?;

    // Persist a few events.
    for i in 1..=3 {
        actor.ask(CounterMessage::Add(i * 10)).await?;
    }
    let mut pending_body = String::new();
    prometheus_client::encoding::text::encode(&mut pending_body, &registry)
        .expect("prometheus registry should encode to text");
    assert_eq!(
        metric_value(
            &pending_body,
            "ave_actors_store_pending_events",
            &["path=\"/user/counter\""],
        ),
        3.0,
        "pending gauge must reflect persisted events: {pending_body}"
    );

    // Request an explicit snapshot to exercise the snapshot metric.
    actor.ask(CounterMessage::Snapshot).await?;

    system.stop_system();
    join_runner(runner_handle).await?;

    let mut body = String::new();
    prometheus_client::encoding::text::encode(&mut body, &registry)
        .expect("prometheus registry should encode to text");
    assert!(
        body.contains("ave_actors_store_operation_duration_seconds"),
        "expected operation_duration metric in output: {body}"
    );
    assert!(
        body.contains("operation=\"persist\""),
        "duration metric must carry the persist label: {body}"
    );
    assert!(
        body.contains("operation=\"snapshot\""),
        "duration metric must carry the snapshot label: {body}"
    );
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_store_pending_events",
            &["path=\"/user/counter\""],
        ),
        0.0,
        "snapshot must reset the pending gauge"
    );

    Ok(())
}

#[test(tokio::test)]
async fn store_metrics_record_error_labels_and_values() -> Result<(), ActorError>
{
    let mut registry = prometheus_client::registry::Registry::default();
    let (system, mut runner) = ActorSystem::create_with_registry(
        CancellationToken::new(),
        CancellationToken::new(),
        &mut registry,
    );
    let runner_handle = tokio::spawn(async move { runner.run().await });

    let store_metrics = StoreMetrics::new();
    store_metrics.register_into(&mut registry);
    system.add_helper(STORE_METRICS_HELPER, Arc::new(store_metrics));

    system.add_helper("db", MemoryManager::default());

    // Exercise a store failure after the operation timer starts: a range over
    // the configured single-read limit is rejected by the store.
    let store: ave_actors_store::store::Store<CounterActor> =
        ave_actors_store::store::Store::new(
            "store",
            "metrics_errors",
            MemoryManager::default(),
            None,
            Arc::new(CounterState::default()),
            ave_actors_store::StoreMetricsConfig::new(
                system.get_helper::<Arc<StoreMetrics>>(STORE_METRICS_HELPER),
                "/user/store-errors",
            ),
        )
        .expect("direct store");
    let store_ref = system.create_root_actor("direct-store", store).await?;
    store_ref
        .ask(ave_actors_store::store::StoreCommand::Persist {
            event: Arc::new(CounterEvent { delta: 1 }),
            state: Arc::new(CounterState { value: 1 }),
            snapshot_every: None,
        })
        .await?;
    let error = store_ref
        .ask(ave_actors_store::store::StoreCommand::GetEvents {
            from: 0,
            to: 20_000,
        })
        .await
        .expect_err("oversized range must fail");
    assert!(matches!(error, ActorError::StoreOperation { .. }));

    system.stop_system();
    join_runner(runner_handle).await?;
    let mut body = String::new();
    prometheus_client::encoding::text::encode(&mut body, &registry)
        .expect("prometheus registry should encode to text");
    assert_eq!(
        metric_value(
            &body,
            "ave_actors_store_errors_total",
            &["scope=\"user\"", "operation=\"get_events_range\"",],
        ),
        1.0,
        "error counter must carry operation label: {body}"
    );
    Ok(())
}
