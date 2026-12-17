//! Retries module.
//!
//! This module provides a helper actor that re-sends the same message according
//! to a retry schedule.

use crate::{
    Actor, ActorContext, ActorPath, Error, Handler, Message,
    NotPersistentActor,
    supervision::{RetryStrategy, Strategy},
};

use async_trait::async_trait;

use std::{
    fmt::Debug,
    marker::PhantomData,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
use tracing::{debug, error, info_span};

/// Default time the completion notifier waits for the parent.
pub const DEFAULT_COMPLETION_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Default time one retry attempt waits for the target to answer.
pub const DEFAULT_TARGET_ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Observable result of one retry cycle.
#[derive(Clone, Debug)]
pub enum RetryOutcome {
    /// The target processed the final attempt.
    Completed,
    /// The target failed or became unreachable.
    Failed(Error),
    /// The cycle completed, but the parent notification failed.
    NotificationFailed(Error),
    /// The actor disappeared without publishing an outcome.
    Incomplete,
}

/// Cloneable receiver for the result of a retry cycle.
#[derive(Clone, Debug)]
pub struct RetryCompletion {
    receiver: watch::Receiver<Option<RetryOutcome>>,
}

impl RetryCompletion {
    /// Waits until the cycle publishes a result or the actor disappears.
    pub async fn wait(mut self) -> RetryOutcome {
        loop {
            let current = self.receiver.borrow().clone();
            if let Some(outcome) = current {
                return outcome;
            }
            if self.receiver.changed().await.is_err() {
                return RetryOutcome::Incomplete;
            }
        }
    }
}

#[async_trait]
trait CompletionNotifier<T>: Send + Sync
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
{
    async fn notify(
        &self,
        ctx: &ActorContext<RetryActor<T>>,
    ) -> Result<(), Error>;

    fn set_timeout(&mut self, _timeout: Duration) {}
}

struct ParentMessageNotifier<T, P>
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
    P: Actor + Handler<P>,
{
    message: P::Message,
    timeout: Duration,
    _phantom: PhantomData<(T, P)>,
}

#[async_trait]
impl<T, P> CompletionNotifier<T> for ParentMessageNotifier<T, P>
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
    P: Actor + Handler<P>,
{
    async fn notify(
        &self,
        ctx: &ActorContext<RetryActor<T>>,
    ) -> Result<(), Error> {
        let parent = ctx.get_parent::<P>().await?;
        // An `ask` is a real acknowledgement: the parent has processed the
        // completion message before the retry cycle reports itself done.
        // `tell` only enqueues, so a full `DropNewest` mailbox could lose it.
        tokio::time::timeout(self.timeout, parent.ask(self.message.clone()))
            .await
            .map_err(|_| Error::Timeout {
                duration: self.timeout,
            })?
            .map(|_| ())
    }

    fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
    }
}

/// Retry actor.
///
/// `RetryActor` re-sends the same message to a managed child actor according to
/// the configured schedule. Delivery uses `ask_timeout`, so a successful
/// attempt means the target processed the message, not merely that it was
/// enqueued; a target that does not answer within the bound ends the cycle
/// instead of blocking the retry actor forever.
///
/// After the final successful attempt, the configured schedule provides one
/// last response window before completion. No additional message is sent
/// during that window.
///
/// A handler error counts as a failed attempt and consumes the retry budget,
/// except for transport-level errors (`ActorStopped`, `Send`, `MailboxFull`,
/// `Timeout`), which end the cycle immediately because the target is gone or
/// unreachable.
///
/// The retry cycle can only be started once with [`RetryMessage::Retry`]. Any
/// later `Retry` messages are ignored.
///
/// `RetryMessage::End` is always terminal:
/// - before the cycle starts, it stops the actor without sending the target message
/// - while an attempt is in flight or a retry is scheduled, it cancels that work
///   and finishes the cycle without waiting for the target or the backoff
///
/// In both cases the completion notifier fires if one was configured: `End`
/// acknowledges the waiter even when no retry ever ran, so a parent waiting
/// for completion cannot hang on a cycle that never started.
pub struct RetryActor<T>
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
{
    target: T,
    message: T::Message,
    retry_strategy: Strategy,
    retries: usize,
    started: bool,
    is_end: bool,
    on_finished: Option<Box<dyn CompletionNotifier<T>>>,
    /// Token authenticating the outstanding internal continuation.
    cycle_token: u64,
    pending_cycle: Option<u64>,
    /// Result published by the in-flight attempt task and consumed by the
    /// internal continuation message.
    attempt_result: Arc<Mutex<Option<Result<(), Error>>>>,
    /// In-flight attempt or backoff task, aborted by `End` or stop.
    pending_task: Option<tokio::task::JoinHandle<()>>,
    completion_tx: watch::Sender<Option<RetryOutcome>>,
    target_ack_timeout: Duration,
    completion_ack_timeout: Duration,
}

impl<T> RetryActor<T>
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
{
    /// Create a new RetryActor.
    pub fn new(
        target: T,
        message: T::Message,
        retry_strategy: Strategy,
    ) -> Self {
        let (completion_tx, _) = watch::channel(None);
        Self {
            target,
            message,
            retry_strategy,
            retries: 0,
            started: false,
            is_end: false,
            on_finished: None,
            cycle_token: 0,
            pending_cycle: None,
            attempt_result: Arc::new(Mutex::new(None)),
            pending_task: None,
            completion_tx,
            target_ack_timeout: DEFAULT_TARGET_ACK_TIMEOUT,
            completion_ack_timeout: DEFAULT_COMPLETION_ACK_TIMEOUT,
        }
    }

    /// Creates a `RetryActor` that notifies its parent with `completion_message`
    /// when the retry cycle finishes, either because:
    ///
    /// - the retry budget is exhausted
    /// - `RetryMessage::End` stops it explicitly
    /// - the managed child no longer accepts messages
    pub fn new_with_parent_message<P>(
        target: T,
        message: T::Message,
        retry_strategy: Strategy,
        completion_message: P::Message,
    ) -> Self
    where
        P: Actor + Handler<P>,
    {
        let (completion_tx, _) = watch::channel(None);
        Self {
            target,
            message,
            retry_strategy,
            retries: 0,
            started: false,
            is_end: false,
            on_finished: Some(Box::new(ParentMessageNotifier::<T, P> {
                message: completion_message,
                timeout: DEFAULT_COMPLETION_ACK_TIMEOUT,
                _phantom: PhantomData,
            })),
            cycle_token: 0,
            pending_cycle: None,
            attempt_result: Arc::new(Mutex::new(None)),
            pending_task: None,
            completion_tx,
            target_ack_timeout: DEFAULT_TARGET_ACK_TIMEOUT,
            completion_ack_timeout: DEFAULT_COMPLETION_ACK_TIMEOUT,
        }
    }

    /// Overrides the target and completion acknowledgement timeouts.
    pub fn with_ack_timeouts(
        mut self,
        target: Duration,
        completion: Duration,
    ) -> Result<Self, Error> {
        crate::actor::validate_timeout("RetryActor target timeout", target)?;
        crate::actor::validate_timeout(
            "RetryActor completion timeout",
            completion,
        )?;
        self.target_ack_timeout = target;
        self.completion_ack_timeout = completion;
        if let Some(notifier) = self.on_finished.as_mut() {
            notifier.set_timeout(completion);
        }
        Ok(self)
    }

    /// Returns a handle that resolves with the cycle outcome, or
    /// [`RetryOutcome::Incomplete`] if the actor disappears first.
    pub fn completion(&self) -> RetryCompletion {
        RetryCompletion {
            receiver: self.completion_tx.subscribe(),
        }
    }

    fn next_cycle_token() -> u64 {
        fastrand::u64(1..=u64::MAX)
    }

    async fn finish_retry_cycle(
        &mut self,
        ctx: &ActorContext<Self>,
        mut outcome: RetryOutcome,
    ) -> Result<(), Error> {
        if self.is_end {
            return Ok(());
        }
        self.is_end = true;
        self.pending_cycle = None;
        if let Some(handle) = self.pending_task.take() {
            handle.abort();
        }
        *self
            .attempt_result
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;

        if let Some(notifier) = self.on_finished.as_ref()
            && let Err(err) = notifier.notify(ctx).await
        {
            error!(
                error = %err,
                "RetryActor completion notification failed"
            );
            outcome = RetryOutcome::NotificationFailed(err);
        }

        // Publish before stopping: the actor disappearing without a value
        // is observable as `Incomplete`.
        self.completion_tx.send_replace(Some(outcome));
        ctx.stop(None).await;
        Ok(())
    }

    async fn schedule_continue(
        &mut self,
        ctx: &ActorContext<Self>,
    ) -> Result<(), Error> {
        let actor_ref = match ctx.reference().await {
            Ok(actor_ref) => actor_ref,
            Err(err) => {
                self.pending_cycle = None;
                self.finish_retry_cycle(ctx, RetryOutcome::Failed(err))
                    .await?;
                return Ok(());
            }
        };
        let delay =
            self.retry_strategy.next_backoff().unwrap_or(Duration::ZERO);
        let token = self.cycle_token;
        self.pending_cycle = Some(token);
        if let Some(previous) = self.pending_task.take() {
            previous.abort();
        }
        self.pending_task = Some(ctx.spawn(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            // Internal continuations bypass the public overflow policy so
            // `DropNewest` cannot silently lose the cycle. The handler has
            // already returned, so waiting for mailbox capacity cannot
            // deadlock the actor's own runner.
            let _ = actor_ref
                .tell_internal(RetryMessage::ContinueCycle(token))
                .await;
        }));
        Ok(())
    }

    async fn handle_attempt_result(
        &mut self,
        ctx: &ActorContext<Self>,
        result: Result<(), Error>,
    ) -> Result<(), Error> {
        match result {
            Ok(()) => {
                // Keep the response window after the final attempt too:
                // delivery to a network target is not the protocol response.
                self.schedule_continue(ctx).await?;
            }
            Err(
                err @ (Error::ActorStopped
                | Error::Send { .. }
                | Error::MailboxFull
                | Error::Timeout { .. }),
            ) => {
                error!(
                    error = %err,
                    "Retry target is no longer reachable; ending cycle"
                );
                self.finish_retry_cycle(ctx, RetryOutcome::Failed(err))
                    .await?;
            }
            Err(err) => {
                error!(error = %err, "Retry attempt failed");
                if self.retries >= self.retry_strategy.max_retries() {
                    self.finish_retry_cycle(ctx, RetryOutcome::Failed(err))
                        .await?;
                } else {
                    self.schedule_continue(ctx).await?;
                }
            }
        }
        Ok(())
    }

    async fn handle_retry_attempt(
        &mut self,
        ctx: &ActorContext<Self>,
    ) -> Result<(), Error> {
        if self.is_end {
            return Ok(());
        }

        let max_retries = self.retry_strategy.max_retries();
        if self.retries >= max_retries {
            self.finish_retry_cycle(ctx, RetryOutcome::Completed)
                .await?;
            return Ok(());
        }

        self.retries += 1;
        debug!(retry = self.retries, max_retries, "Executing retry");

        let child = match ctx.get_child::<T>("target").await {
            Ok(child) => child,
            Err(err) => {
                error!(error = %err, "Retry target is not available");
                self.finish_retry_cycle(ctx, RetryOutcome::Failed(err))
                    .await?;
                return Ok(());
            }
        };

        let actor_ref = match ctx.reference().await {
            Ok(actor_ref) => actor_ref,
            Err(err) => {
                error!(error = %err, "Retry actor reference is not available");
                self.finish_retry_cycle(ctx, RetryOutcome::Failed(err))
                    .await?;
                return Ok(());
            }
        };
        if let Some(previous) = self.pending_task.take() {
            previous.abort();
        }
        let message = self.message.clone();
        let timeout = self.target_ack_timeout;
        let token = self.cycle_token;
        let result_slot = Arc::clone(&self.attempt_result);
        self.pending_cycle = Some(token);
        self.pending_task = Some(ctx.spawn(async move {
            let result = child.ask_timeout(message, timeout).await.map(|_| ());
            *result_slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Some(result);
            // Publish the wake-up through the internal lossless path so
            // `End`/stop can cancel the attempt at any await point and
            // `DropNewest` cannot discard the continuation.
            let _ = actor_ref
                .tell_internal(RetryMessage::ContinueCycle(token))
                .await;
        }));
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum RetryMessage {
    /// Starts the retry cycle. Later `Retry` messages are ignored.
    Retry,
    /// Explicitly finishes the retry cycle.
    End,
    /// Internal scheduled retry attempt for the cycle identified by the
    /// token.
    ContinueCycle(u64),
}

impl Message for RetryMessage {}

impl<T> NotPersistentActor for RetryActor<T> where
    T: Actor + Handler<T> + Clone + NotPersistentActor
{
}

#[async_trait]
impl<T> Actor for RetryActor<T>
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
{
    type Message = RetryMessage;
    type Response = ();
    type Event = ();
    type SinkEvent = ();
    type ChildError = Error;
    type ChildFault = Error;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("RetryActor", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        ctx.create_child("target", self.target.clone()).await?;
        Ok(())
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        if let Some(handle) = self.pending_task.take() {
            handle.abort();
        }
        Ok(())
    }
}

#[async_trait]
impl<T> Handler<Self> for RetryActor<T>
where
    T: Actor + Handler<T> + Clone + NotPersistentActor,
{
    async fn handle_message(
        &mut self,
        _path: ActorPath,
        message: RetryMessage,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Error> {
        match message {
            RetryMessage::Retry => {
                if self.started {
                    debug!(
                        "Retry cycle already started, ignoring duplicate start"
                    );
                } else {
                    // Enforce strategy limits at the consumption point:
                    // `new()` constructors are intentionally non-validating
                    // (const), so an invalid strategy would otherwise
                    // busy-loop here instead of failing loudly.
                    if let Err(e) = self.retry_strategy.validate() {
                        error!(
                            error = %e,
                            "Invalid retry strategy; ending cycle without \
                             running"
                        );
                        self.started = true;
                        self.finish_retry_cycle(
                            ctx,
                            RetryOutcome::Failed(e.clone()),
                        )
                        .await?;
                        return Err(e);
                    }
                    self.started = true;
                    self.cycle_token = Self::next_cycle_token();
                    self.handle_retry_attempt(ctx).await?;
                }
            }
            RetryMessage::ContinueCycle(token) => {
                if self.started
                    && !self.is_end
                    && self.pending_cycle == Some(token)
                    && token == self.cycle_token
                {
                    self.pending_cycle = None;
                    self.pending_task = None;
                    let result = self
                        .attempt_result
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .take();
                    if let Some(result) = result {
                        self.handle_attempt_result(ctx, result).await?;
                    } else {
                        self.handle_retry_attempt(ctx).await?;
                    }
                } else {
                    debug!(
                        token,
                        cycle_token = self.cycle_token,
                        "Ignoring stale or external retry continuation"
                    );
                }
            }
            RetryMessage::End => {
                self.finish_retry_cycle(ctx, RetryOutcome::Completed)
                    .await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use test_log::test;
    use tokio_util::sync::CancellationToken;
    use tracing::info_span;

    use super::*;

    use crate::{
        ActorRef, ActorSystem, Error, IntervalStrategy, NoIntervalStrategy,
    };

    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;

    pub struct SourceActor;

    impl NotPersistentActor for SourceActor {}

    #[derive(Debug, Clone)]
    pub struct SourceMessage(pub String);

    impl Message for SourceMessage {}

    #[async_trait]
    impl Actor for SourceActor {
        type Message = SourceMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("SourceActor", id = %id)
        }

        async fn pre_start(
            &mut self,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            println!("SourceActor pre_start");
            let target = TargetActor { counter: 0 };

            let strategy = Strategy::Interval(IntervalStrategy::new(
                3,
                Duration::from_secs(1),
            ));

            let retry_actor = RetryActor::new(
                target,
                TargetMessage {
                    source: ctx.path().clone(),
                    message: "Hello from parent".to_owned(),
                },
                strategy,
            );
            let retry: ActorRef<RetryActor<TargetActor>> =
                ctx.create_child("retry", retry_actor).await.unwrap();

            retry.tell(RetryMessage::Retry).await.unwrap();
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Self> for SourceActor {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            message: SourceMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            println!("Message: {:?}", message);
            assert_eq!(message.0, "Hello from child");

            let retry = ctx
                .get_child::<RetryActor<TargetActor>>("retry")
                .await
                .unwrap();
            retry.tell(RetryMessage::End).await.unwrap();

            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    enum ParentMsg {
        Start,
        RetryFinished,
    }

    impl Message for ParentMsg {}

    #[derive(Clone)]
    struct CompletionParent {
        completions: Arc<AtomicUsize>,
    }

    impl NotPersistentActor for CompletionParent {}

    #[async_trait]
    impl Actor for CompletionParent {
        type Message = ParentMsg;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("CompletionParent", id = %id)
        }

        async fn pre_start(
            &mut self,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            let retry = RetryActor::new_with_parent_message::<Self>(
                PassiveTarget,
                PassiveMessage,
                Strategy::Interval(IntervalStrategy::new(
                    2,
                    Duration::from_millis(10),
                )),
                ParentMsg::RetryFinished,
            );
            let _: ActorRef<RetryActor<PassiveTarget>> =
                ctx.create_child("retry", retry).await?;
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Self> for CompletionParent {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            message: ParentMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            match message {
                ParentMsg::Start => {
                    let retry = ctx
                        .get_child::<RetryActor<PassiveTarget>>("retry")
                        .await?;
                    retry.tell(RetryMessage::Retry).await?;
                }
                ParentMsg::RetryFinished => {
                    self.completions.fetch_add(1, Ordering::SeqCst);
                }
            }
            Ok(())
        }
    }

    #[derive(Clone)]
    struct PassiveTarget;

    impl NotPersistentActor for PassiveTarget {}

    #[derive(Debug, Clone)]
    struct PassiveMessage;

    impl Message for PassiveMessage {}

    impl Actor for PassiveTarget {
        type Message = PassiveMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("PassiveTarget", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for PassiveTarget {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            _message: PassiveMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct CountingTarget {
        deliveries: Arc<AtomicUsize>,
    }

    impl NotPersistentActor for CountingTarget {}

    #[derive(Debug, Clone)]
    struct CountMessage;

    impl Message for CountMessage {}

    impl Actor for CountingTarget {
        type Message = CountMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("CountingTarget", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for CountingTarget {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            _message: CountMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            self.deliveries.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[derive(Clone)]
    pub struct TargetActor {
        counter: usize,
    }

    #[derive(Debug, Clone)]
    pub struct TargetMessage {
        pub source: ActorPath,
        pub message: String,
    }

    impl Message for TargetMessage {}

    impl NotPersistentActor for TargetActor {}

    impl Actor for TargetActor {
        type Message = TargetMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("TargetActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for TargetActor {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            message: TargetMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            assert_eq!(message.message, "Hello from parent");
            self.counter += 1;
            println!("Counter: {}", self.counter);
            if self.counter == 2 {
                let source = ctx
                    .system()
                    .get_actor::<SourceActor>(&message.source)
                    .await
                    .unwrap();
                source
                    .tell(SourceMessage("Hello from child".to_owned()))
                    .await?;
            }
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_retry_actor() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );

        tokio::spawn(async move {
            runner.run().await;
        });

        let _: ActorRef<SourceActor> = system
            .create_root_actor("source", SourceActor)
            .await
            .unwrap();

        // No fixed sleep: creation above already synchronizes actor startup,
        // and this smoke test performs no time-dependent assertions.
    }

    #[test(tokio::test)]
    async fn test_retry_completion_reports_completed() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });
        let retry = RetryActor::new(
            CountingTarget {
                deliveries: Arc::new(AtomicUsize::new(0)),
            },
            CountMessage,
            Strategy::NoInterval(NoIntervalStrategy::new(1)),
        );
        let completion = retry.completion();
        let retry_ref = system
            .create_root_actor("retry_completion", retry)
            .await
            .unwrap();
        retry_ref.tell(RetryMessage::Retry).await.unwrap();

        let outcome =
            tokio::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("completion must publish");
        assert!(matches!(outcome, RetryOutcome::Completed));
        system.stop_system();
    }

    #[derive(Clone)]
    struct SlowTarget;

    impl NotPersistentActor for SlowTarget {}

    #[async_trait]
    impl Actor for SlowTarget {
        type Message = CountMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("SlowTarget", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for SlowTarget {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            _message: CountMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(())
        }
    }

    #[test(tokio::test(start_paused = true))]
    async fn test_retry_target_timeout_is_configurable() {
        assert!(
            RetryActor::new(
                PassiveTarget,
                PassiveMessage,
                Strategy::NoInterval(NoIntervalStrategy::new(1)),
            )
            .with_ack_timeouts(Duration::ZERO, Duration::from_secs(1))
            .is_err(),
            "zero target timeout must be rejected"
        );
        assert!(
            RetryActor::new(
                PassiveTarget,
                PassiveMessage,
                Strategy::NoInterval(NoIntervalStrategy::new(1)),
            )
            .with_ack_timeouts(Duration::from_secs(1), Duration::ZERO)
            .is_err(),
            "zero completion timeout must be rejected"
        );
        let retry = RetryActor::new(
            SlowTarget,
            CountMessage,
            Strategy::NoInterval(NoIntervalStrategy::new(1)),
        )
        .with_ack_timeouts(Duration::from_millis(50), Duration::from_secs(1))
        .expect("valid timeouts");
        let completion = retry.completion();
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });
        let retry_ref =
            system.create_root_actor("retry_slow", retry).await.unwrap();
        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        let outcome =
            tokio::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("completion must publish");
        assert!(
            matches!(outcome, RetryOutcome::Failed(Error::Timeout { .. })),
            "expected target timeout, got {outcome:?}"
        );
        system.stop_system();
    }

    #[derive(Clone)]
    struct StopAfterFirstTarget {
        deliveries: Arc<AtomicUsize>,
    }

    impl NotPersistentActor for StopAfterFirstTarget {}

    #[derive(Debug, Clone)]
    struct StopAfterFirstMessage;

    impl Message for StopAfterFirstMessage {}

    impl Actor for StopAfterFirstTarget {
        type Message = StopAfterFirstMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("StopAfterFirstTarget", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for StopAfterFirstTarget {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            _message: StopAfterFirstMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            let count = self.deliveries.fetch_add(1, Ordering::SeqCst) + 1;
            if count == 1 {
                ctx.stop(None).await;
            }
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn test_retry_actor_stops_when_target_unavailable() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );

        tokio::spawn(async move {
            runner.run().await;
        });

        let deliveries = Arc::new(AtomicUsize::new(0));
        let retry_actor = RetryActor::new(
            StopAfterFirstTarget {
                deliveries: deliveries.clone(),
            },
            StopAfterFirstMessage,
            Strategy::Interval(IntervalStrategy::new(
                5,
                Duration::from_millis(20),
            )),
        );

        let retry_ref: ActorRef<RetryActor<StopAfterFirstTarget>> = system
            .create_root_actor("retry_stop_on_send_failure", retry_actor)
            .await
            .unwrap();

        retry_ref.tell(RetryMessage::Retry).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), retry_ref.closed())
            .await
            .expect("retry actor should stop after target becomes unavailable");

        assert_eq!(deliveries.load(Ordering::SeqCst), 1);
    }

    #[derive(Clone)]
    struct FlakyTarget {
        attempts: Arc<AtomicUsize>,
        always_fail: bool,
    }

    impl NotPersistentActor for FlakyTarget {}

    impl Actor for FlakyTarget {
        type Message = CountMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("FlakyTarget", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for FlakyTarget {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            _message: CountMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            if self.always_fail || attempt == 0 {
                Err(Error::Functional {
                    description: "handler failure".to_owned(),
                })
            } else {
                Ok(())
            }
        }
    }

    #[test(tokio::test)]
    async fn test_retry_handler_errors_exhaust_and_can_recover() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let attempts = Arc::new(AtomicUsize::new(0));
        let retry = RetryActor::new(
            FlakyTarget {
                attempts: Arc::clone(&attempts),
                always_fail: true,
            },
            CountMessage,
            Strategy::NoInterval(NoIntervalStrategy::new(2)),
        );
        let completion = retry.completion();
        let retry_ref = system
            .create_root_actor("retry_errors", retry)
            .await
            .unwrap();
        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        let outcome =
            tokio::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("completion must publish");
        assert!(matches!(
            outcome,
            RetryOutcome::Failed(Error::Functional { .. })
        ));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        let attempts = Arc::new(AtomicUsize::new(0));
        let retry = RetryActor::new(
            FlakyTarget {
                attempts: Arc::clone(&attempts),
                always_fail: false,
            },
            CountMessage,
            Strategy::NoInterval(NoIntervalStrategy::new(2)),
        );
        let completion = retry.completion();
        let retry_ref = system
            .create_root_actor("retry_recovers", retry)
            .await
            .unwrap();
        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        let outcome =
            tokio::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("completion must publish");
        assert!(matches!(outcome, RetryOutcome::Completed));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        system.stop_system();
    }

    #[derive(Clone)]
    struct SlowCompletionParent {
        completion: Arc<std::sync::Mutex<Option<RetryCompletion>>>,
    }

    #[derive(Debug, Clone)]
    enum SlowCompletionMessage {
        Start,
        Finished,
    }

    impl Message for SlowCompletionMessage {}

    impl NotPersistentActor for SlowCompletionParent {}

    #[async_trait]
    impl Actor for SlowCompletionParent {
        type Message = SlowCompletionMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("SlowCompletionParent", id = %id)
        }

        async fn pre_start(
            &mut self,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            let retry = RetryActor::new_with_parent_message::<Self>(
                PassiveTarget,
                PassiveMessage,
                Strategy::NoInterval(NoIntervalStrategy::new(1)),
                SlowCompletionMessage::Finished,
            )
            .with_ack_timeouts(
                Duration::from_secs(1),
                Duration::from_millis(20),
            )?;
            *self.completion.lock().unwrap() = Some(retry.completion());
            ctx.create_child("retry", retry).await?;
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Self> for SlowCompletionParent {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            message: SlowCompletionMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            match message {
                SlowCompletionMessage::Start => {
                    let retry = ctx
                        .get_child::<RetryActor<PassiveTarget>>("retry")
                        .await?;
                    retry.tell(RetryMessage::Retry).await?;
                }
                SlowCompletionMessage::Finished => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
            Ok(())
        }
    }

    #[test(tokio::test(start_paused = true))]
    async fn test_parent_completion_timeout_is_configurable() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });
        let completion = Arc::new(std::sync::Mutex::new(None));
        let parent = system
            .create_root_actor(
                "slow_completion_parent",
                SlowCompletionParent {
                    completion: Arc::clone(&completion),
                },
            )
            .await
            .unwrap();
        let completion = completion
            .lock()
            .unwrap()
            .take()
            .expect("parent stored retry completion");

        parent.tell(SlowCompletionMessage::Start).await.unwrap();
        let outcome =
            tokio::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("completion must publish");
        assert!(matches!(
            outcome,
            RetryOutcome::NotificationFailed(Error::Timeout { .. })
        ));
        system.stop_system();
    }

    #[test(tokio::test)]
    async fn test_retry_actor_notifies_parent_when_retries_finish() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );

        tokio::spawn(async move {
            runner.run().await;
        });

        let completions = Arc::new(AtomicUsize::new(0));
        let parent = CompletionParent {
            completions: completions.clone(),
        };

        let parent_ref: ActorRef<CompletionParent> = system
            .create_root_actor("completion_parent", parent)
            .await
            .unwrap();

        parent_ref.tell(ParentMsg::Start).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if completions.load(Ordering::SeqCst) == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("parent should receive completion notification");
    }

    #[test(tokio::test)]
    async fn test_retry_actor_ignores_duplicate_retry_start() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );

        tokio::spawn(async move {
            runner.run().await;
        });

        let deliveries = Arc::new(AtomicUsize::new(0));
        let retry_actor = RetryActor::new(
            CountingTarget {
                deliveries: deliveries.clone(),
            },
            CountMessage,
            Strategy::NoInterval(crate::NoIntervalStrategy::new(3)),
        );

        let retry_ref: ActorRef<RetryActor<CountingTarget>> = system
            .create_root_actor::<RetryActor<CountingTarget>, _>(
                "retry_duplicate_start",
                retry_actor,
            )
            .await
            .unwrap();

        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        retry_ref.tell(RetryMessage::Retry).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if deliveries.load(Ordering::SeqCst) == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("retry actor should deliver exactly one retry cycle");

        tokio::time::timeout(Duration::from_secs(1), retry_ref.closed())
            .await
            .expect("retry actor should stop after exhausting retries");
    }

    #[test(tokio::test)]
    async fn test_retry_end_with_pending_retry() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );

        tokio::spawn(async move {
            runner.run().await;
        });

        let retry_actor = RetryActor::new(
            CountingTarget {
                deliveries: Arc::new(AtomicUsize::new(0)),
            },
            CountMessage,
            Strategy::Interval(IntervalStrategy::new(
                5,
                Duration::from_secs(10),
            )),
        );

        let retry_ref: ActorRef<RetryActor<CountingTarget>> = system
            .create_root_actor("retry_end_pending", retry_actor)
            .await
            .unwrap();

        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        retry_ref.tell(RetryMessage::End).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), retry_ref.closed())
            .await
            .expect("retry actor should stop after End");
    }

    #[test(tokio::test)]
    async fn test_invalid_strategy_rejected_at_cycle_start() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        // Infinite retries without delay: `new()` accepts it, but
        // starting the cycle must fail fast instead of busy-looping
        // forever.
        let retry_actor = RetryActor::new(
            CountingTarget {
                deliveries: Arc::new(AtomicUsize::new(0)),
            },
            CountMessage,
            Strategy::Interval(IntervalStrategy::new(
                usize::MAX,
                Duration::ZERO,
            )),
        );
        let retry_ref: ActorRef<RetryActor<CountingTarget>> = system
            .create_root_actor("retry_invalid", retry_actor)
            .await
            .unwrap();

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            retry_ref.ask(RetryMessage::Retry),
        )
        .await
        .expect("invalid strategy must fail fast, not busy-loop");
        assert!(
            matches!(result, Err(Error::InvalidConfiguration { .. })),
            "expected InvalidConfiguration, got {:?}",
            result.as_ref().err()
        );
        system.stop_system();
    }

    #[derive(Clone)]
    struct BlockingTarget {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        deliveries: Arc<AtomicUsize>,
    }

    impl NotPersistentActor for BlockingTarget {}

    #[derive(Debug, Clone)]
    struct BlockMessage;

    impl Message for BlockMessage {}

    #[async_trait]
    impl Actor for BlockingTarget {
        type Message = BlockMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("BlockingTarget", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for BlockingTarget {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: BlockMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            self.entered.notify_one();
            self.release.notified().await;
            self.deliveries.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct ProtocolProbe {
        deliveries: Arc<AtomicUsize>,
        exhaustions: Arc<AtomicUsize>,
        completions_after_ack: Arc<AtomicUsize>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[derive(Debug, Clone)]
    enum ProtocolMessage {
        Start,
        Ack,
        RetryFinished,
    }

    impl Message for ProtocolMessage {}

    /// Models a coordinator whose local send finishes before the remote ACK.
    struct ProtocolParent {
        probe: ProtocolProbe,
        response_window: Duration,
        acked: bool,
    }

    impl NotPersistentActor for ProtocolParent {}

    #[async_trait]
    impl Actor for ProtocolParent {
        type Message = ProtocolMessage;
        type Response = ();
        type Event = ();
        type SinkEvent = Self::Event;
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("ProtocolParent", id = %id)
        }

        async fn pre_start(
            &mut self,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            let target = BlockingTarget {
                entered: Arc::clone(&self.probe.entered),
                release: Arc::clone(&self.probe.release),
                deliveries: Arc::clone(&self.probe.deliveries),
            };
            let retry = RetryActor::new_with_parent_message::<Self>(
                target,
                BlockMessage,
                Strategy::Interval(IntervalStrategy::new(
                    1,
                    self.response_window,
                )),
                ProtocolMessage::RetryFinished,
            );
            ctx.create_child("retry", retry).await?;
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Self> for ProtocolParent {
        async fn handle_message(
            &mut self,
            _path: ActorPath,
            message: ProtocolMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            match message {
                ProtocolMessage::Start => {
                    let retry = ctx
                        .get_child::<RetryActor<BlockingTarget>>("retry")
                        .await?;
                    retry.tell(RetryMessage::Retry).await?;
                }
                ProtocolMessage::Ack => {
                    self.acked = true;
                    let retry = ctx
                        .get_child::<RetryActor<BlockingTarget>>("retry")
                        .await?;
                    retry.tell(RetryMessage::End).await?;
                }
                ProtocolMessage::RetryFinished => {
                    if self.acked {
                        self.probe
                            .completions_after_ack
                            .fetch_add(1, Ordering::SeqCst);
                    } else {
                        self.probe.exhaustions.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            Ok(())
        }
    }

    async fn spawn_protocol_parent(
        name: &str,
        response_window: Duration,
    ) -> (crate::SystemRef, ActorRef<ProtocolParent>, ProtocolProbe) {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let probe = ProtocolProbe::default();
        let parent = ProtocolParent {
            probe: probe.clone(),
            response_window,
            acked: false,
        };
        let parent_ref = system.create_root_actor(name, parent).await.unwrap();
        (system, parent_ref, probe)
    }

    async fn wait_for_counter(counter: &AtomicUsize, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while counter.load(Ordering::SeqCst) < expected {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("counter must reach its expected value");
    }

    #[test(tokio::test(start_paused = true))]
    async fn test_final_window_accepts_independent_ack_before_exhaustion() {
        let (system, parent, probe) =
            spawn_protocol_parent("protocol_ack", Duration::from_secs(3600))
                .await;
        parent.tell(ProtocolMessage::Start).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), probe.entered.notified())
            .await
            .expect("target must receive the attempt");

        probe.release.notify_one();
        wait_for_counter(&probe.deliveries, 1).await;
        // Let the local delivery finish. A premature completion would notify
        // exhaustion here, before the independent protocol ACK is sent.
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(probe.exhaustions.load(Ordering::SeqCst), 0);

        parent.tell(ProtocolMessage::Ack).await.unwrap();
        wait_for_counter(&probe.completions_after_ack, 1).await;
        assert_eq!(probe.deliveries.load(Ordering::SeqCst), 1);
        assert_eq!(probe.exhaustions.load(Ordering::SeqCst), 0);
        assert_eq!(probe.completions_after_ack.load(Ordering::SeqCst), 1);

        system.stop_system();
    }

    #[test(tokio::test(start_paused = true))]
    async fn test_final_window_expires_once_without_ack() {
        let (system, parent, probe) = spawn_protocol_parent(
            "protocol_timeout",
            Duration::from_millis(20),
        )
        .await;
        parent.tell(ProtocolMessage::Start).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), probe.entered.notified())
            .await
            .expect("target must receive the attempt");

        probe.release.notify_one();
        wait_for_counter(&probe.deliveries, 1).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(
            probe.exhaustions.load(Ordering::SeqCst),
            0,
            "the cycle must not exhaust before the response window expires"
        );

        tokio::time::advance(Duration::from_millis(20)).await;
        wait_for_counter(&probe.exhaustions, 1).await;
        assert_eq!(probe.deliveries.load(Ordering::SeqCst), 1);
        assert_eq!(probe.completions_after_ack.load(Ordering::SeqCst), 0);

        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(probe.deliveries.load(Ordering::SeqCst), 1);
        assert_eq!(probe.exhaustions.load(Ordering::SeqCst), 1);

        system.stop_system();
    }

    #[test(tokio::test(start_paused = true))]
    async fn test_completion_waits_for_final_attempt_and_backoff() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let deliveries = Arc::new(AtomicUsize::new(0));
        let retry_actor = RetryActor::new(
            BlockingTarget {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                deliveries: Arc::clone(&deliveries),
            },
            BlockMessage,
            // The final response window is part of the cycle: completing it
            // immediately would drop a response sent to a network peer.
            Strategy::Interval(IntervalStrategy::new(
                1,
                Duration::from_millis(20),
            )),
        );
        let completion = retry_actor.completion();
        let retry_ref: ActorRef<RetryActor<BlockingTarget>> = system
            .create_root_actor("retry_blocking", retry_actor)
            .await
            .unwrap();

        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("target must receive the attempt");
        assert!(!retry_ref.is_closed());

        release.notify_one();
        assert!(
            !retry_ref.is_closed(),
            "completion must include the final response window"
        );
        tokio::time::advance(Duration::from_millis(20)).await;
        tokio::time::timeout(Duration::from_secs(2), retry_ref.closed())
            .await
            .expect("completion must follow the final response window");
        let outcome =
            tokio::time::timeout(Duration::from_secs(2), completion.wait())
                .await
                .expect("completion must publish its outcome");
        assert!(matches!(outcome, RetryOutcome::Completed));
        assert_eq!(deliveries.load(Ordering::SeqCst), 1);

        system.stop_system();
    }

    #[test(tokio::test(start_paused = true))]
    async fn test_end_cancels_final_response_window() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let deliveries = Arc::new(AtomicUsize::new(0));
        let retry_actor = RetryActor::new(
            BlockingTarget {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                deliveries: Arc::clone(&deliveries),
            },
            BlockMessage,
            Strategy::Interval(IntervalStrategy::new(
                1,
                Duration::from_secs(3600),
            )),
        );
        let completion = retry_actor.completion();
        let retry_ref: ActorRef<RetryActor<BlockingTarget>> = system
            .create_root_actor("retry_end_window", retry_actor)
            .await
            .unwrap();

        retry_ref.tell(RetryMessage::Retry).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("target must receive the attempt");
        release.notify_one();
        wait_for_counter(&deliveries, 1).await;
        assert!(!retry_ref.is_closed());

        retry_ref.tell(RetryMessage::End).await.unwrap();
        let outcome =
            tokio::time::timeout(Duration::from_secs(1), completion.wait())
                .await
                .expect("End must cancel the final response window");
        assert!(matches!(outcome, RetryOutcome::Completed));
        tokio::time::timeout(Duration::from_secs(1), retry_ref.closed())
            .await
            .expect("retry actor must stop after End");
        assert_eq!(deliveries.load(Ordering::SeqCst), 1);

        system.stop_system();
    }
}
