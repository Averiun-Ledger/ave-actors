use crate::{
    ActorInstanceId, ActorPath, Error, OverflowStrategy, TimerKey,
    actor::{Actor, ActorContext, Handler, Message},
    middleware::MessageMetadata,
};

#[cfg(feature = "prometheus")]
use std::sync::Arc;
#[cfg(feature = "prometheus")]
use std::time::Instant;

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use tracing::error;

/// Identity of one timer delivery, checked again by the receiving runner.
#[derive(Clone, Debug)]
pub struct TimerDelivery {
    pub instance: ActorInstanceId,
    pub epoch: u64,
    pub key: TimerKey,
    pub active:
        std::sync::Arc<std::sync::Mutex<std::collections::HashSet<TimerKey>>>,
    pub running: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub current_epoch: std::sync::Arc<std::sync::atomic::AtomicU64>,
    pub key_cancels: std::sync::Arc<
        std::sync::Mutex<
            std::collections::HashMap<TimerKey, CancellationToken>,
        >,
    >,
    pub one_shot: bool,
}

impl TimerDelivery {
    pub(crate) fn finish(&self) {
        self.active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
        self.key_cancels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
    }

    /// Releases capacity after a one-shot delivery. Periodic timers retain
    /// their key for the next occurrence.
    pub(crate) fn complete(&self) {
        if self.one_shot {
            self.finish();
        }
    }

    fn is_active(&self, actor_instance: ActorInstanceId) -> bool {
        self.instance == actor_instance
            && self.running.load(std::sync::atomic::Ordering::SeqCst)
            && self.current_epoch.load(std::sync::atomic::Ordering::SeqCst)
                == self.epoch
            && self
                .active
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains(&self.key)
    }
}

/// Releases one-shot timer capacity when handling ends or is cancelled.
struct TimerDeliveryCompletion {
    delivery: TimerDelivery,
}

impl Drop for TimerDeliveryCompletion {
    fn drop(&mut self) {
        self.delivery.complete();
    }
}

/// Internal message envelope delivered to an actor's mailbox.
///
/// Uses an enum instead of a trait object to avoid one heap allocation
/// and vtable indirection per message.
pub enum Envelope<A: Actor + Handler<A>> {
    /// Fire-and-forget message.
    Tell {
        /// The actual message to be processed by the actor.
        message: A::Message,
        /// The path of the actor that sent this message.
        sender: ActorPath,
        /// Time when the envelope was placed in the mailbox.
        #[cfg(feature = "prometheus")]
        queued_at: Instant,
        /// Envelope metadata: unique id, correlation chain, send time.
        metadata: MessageMetadata,
    },
    /// Message emitted by an actor's timer scheduler.
    Timer {
        /// The actual message to be processed by the actor.
        message: A::Message,
        /// The path of the actor that sent this message.
        sender: ActorPath,
        /// Time when the envelope was placed in the mailbox.
        #[cfg(feature = "prometheus")]
        queued_at: Instant,
        /// Envelope metadata: unique id, correlation chain, send time.
        metadata: MessageMetadata,
        /// Incarnation, scheduler epoch and timer key to revalidate.
        delivery: TimerDelivery,
    },
    /// Request-response message.
    Ask {
        /// The actual message to be processed by the actor.
        message: A::Message,
        /// The path of the actor that sent this message.
        sender: ActorPath,
        /// Response channel for the ask pattern.
        rsvp: Option<oneshot::Sender<Result<A::Response, Error>>>,
        /// Time when the envelope was placed in the mailbox.
        #[cfg(feature = "prometheus")]
        queued_at: Instant,
        /// Envelope metadata: unique id, correlation chain, send time.
        metadata: MessageMetadata,
    },
}

impl<A: Actor + Handler<A>> Envelope<A> {
    pub const fn tell(
        message: A::Message,
        sender: ActorPath,
        metadata: MessageMetadata,
    ) -> Self {
        Self::Tell {
            message,
            sender,
            #[cfg(feature = "prometheus")]
            queued_at: metadata.sent_at,
            metadata,
        }
    }

    pub(crate) const fn timer(
        message: A::Message,
        sender: ActorPath,
        metadata: MessageMetadata,
        delivery: TimerDelivery,
    ) -> Self {
        Self::Timer {
            message,
            sender,
            #[cfg(feature = "prometheus")]
            queued_at: metadata.sent_at,
            metadata,
            delivery,
        }
    }

    pub const fn ask(
        message: A::Message,
        sender: ActorPath,
        rsvp: oneshot::Sender<Result<A::Response, Error>>,
        metadata: MessageMetadata,
    ) -> Self {
        Self::Ask {
            message,
            sender,
            rsvp: Some(rsvp),
            #[cfg(feature = "prometheus")]
            queued_at: metadata.sent_at,
            metadata,
        }
    }

    /// Envelope metadata (id, correlation chain, send time).
    pub const fn metadata(&self) -> MessageMetadata {
        match self {
            Self::Tell { metadata, .. }
            | Self::Timer { metadata, .. }
            | Self::Ask { metadata, .. } => *metadata,
        }
    }

    #[cfg(feature = "prometheus")]
    pub const fn queued_at(&self) -> Instant {
        match self {
            Self::Tell { queued_at, .. }
            | Self::Timer { queued_at, .. }
            | Self::Ask { queued_at, .. } => *queued_at,
        }
    }

    pub fn is_critical(&self) -> bool {
        match self {
            Self::Tell { message, .. }
            | Self::Timer { message, .. }
            | Self::Ask { message, .. } => message.is_critical(),
        }
    }

    fn complete_dropped_timer(&self) {
        if let Self::Timer { delivery, .. } = self {
            delivery.complete();
        }
    }

    pub fn respond_stopped(&mut self) {
        let rsvp = match self {
            Self::Ask { rsvp, .. } => rsvp.take(),
            _ => None,
        };
        let Some(r) = rsvp else { return };
        if r.send(Err(Error::ActorStopped)).is_err() {
            error!("Failed to send ActorStopped response to caller");
        }
    }

    /// Answers a pending `ask` with `err`, if this envelope holds one.
    ///
    /// Used when the handler panicked: the `rsvp` channel never fires on
    /// its own, so without this the caller would hang forever.
    pub(crate) fn respond_error(&mut self, err: Error) {
        if let Self::Ask { rsvp, .. } = self
            && let Some(r) = rsvp.take()
            && r.send(Err(err)).is_err()
        {
            error!("Failed to send error response back to caller");
        }
    }

    pub async fn handle(
        &mut self,
        actor: &mut A,
        ctx: &mut ActorContext<A>,
    ) -> Result<(), Error> {
        match self {
            Self::Timer {
                message,
                sender,
                delivery,
                ..
            } => {
                if !delivery.is_active(ctx.instance_id()) {
                    return Ok(());
                }
                let _completion = TimerDeliveryCompletion {
                    delivery: delivery.clone(),
                };
                let message = message.clone();
                let sender = sender.clone();
                actor.handle_message(sender, message, ctx).await.map(|_| ())
            }
            Self::Tell {
                message, sender, ..
            } => {
                let message = message.clone();
                let sender = sender.clone();
                actor.handle_message(sender, message, ctx).await.map(|_| ())
            }
            Self::Ask {
                message,
                sender,
                rsvp,
                ..
            } => {
                let message = message.clone();
                let sender = sender.clone();
                let result = actor.handle_message(sender, message, ctx).await;
                let outcome =
                    result.as_ref().map(|_| ()).map_err(|err| err.clone());
                if let Some(r) = rsvp.take()
                    && r.send(result).is_err()
                {
                    error!("Failed to send response back to caller");
                }
                outcome
            }
        }
    }
}

/// Runs `future` to completion, converting a panic into `Err(payload)`
/// instead of killing the calling task.
///
/// Actor handlers execute user code; without this boundary a single
/// panicking message ends the whole actor task with pending asks hanging
/// and watchers unnotified. Implemented over [`std::future::poll_fn`] so
/// no extra dependency or nightly feature is needed.
pub async fn catch_panic<F, T>(
    future: F,
) -> Result<T, Box<dyn std::any::Any + Send>>
where
    F: std::future::Future<Output = T>,
{
    use std::future::poll_fn;
    use std::task::Poll;
    let mut future = Box::pin(future);
    poll_fn(|cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            future.as_mut().poll(cx)
        })) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    })
    .await
}

/// Mailbox receiver side for consuming messages from the actor's queue.
pub type MailboxReceiver<A> = mpsc::Receiver<Envelope<A>>;

/// Mailbox sender side for sending messages to an actor's queue.
pub type MailboxSender<A> = mpsc::Sender<Envelope<A>>;

/// Complete mailbox tuple containing both sender and receiver sides.
pub type Mailbox<A> = (MailboxSender<A>, MailboxReceiver<A>);

/// Creates a new mailbox for an actor with the given capacity.
pub fn mailbox<A>(capacity: usize) -> Mailbox<A>
where
    A: Actor + Handler<A>,
{
    mpsc::channel(capacity)
}

/// Handle helper for sending messages to an actor.
pub struct HandleHelper<A>
where
    A: Actor + Handler<A>,
{
    /// The underlying mailbox sender for this actor.
    sender: MailboxSender<A>,
    /// Strategy to apply when the mailbox is full.
    strategy: OverflowStrategy,
    /// The path of the actor this helper targets.
    #[cfg(feature = "prometheus")]
    path: ActorPath,
    /// Cached root scope used as a Prometheus label.
    #[cfg(feature = "prometheus")]
    scope: Arc<str>,
    /// Actor type name used as a Prometheus label.
    #[cfg(feature = "prometheus")]
    actor_type: Arc<str>,
    /// Optional Prometheus metrics collection shared by the actor system.
    #[cfg(feature = "prometheus")]
    metrics: Option<Arc<crate::metrics::ActorMetrics>>,
}

impl<A> HandleHelper<A>
where
    A: Actor + Handler<A>,
{
    pub(crate) const fn new(
        sender: MailboxSender<A>,
        strategy: OverflowStrategy,
        #[cfg(feature = "prometheus")] path: ActorPath,
        #[cfg(feature = "prometheus")] scope: Arc<str>,
        #[cfg(feature = "prometheus")] actor_type: Arc<str>,
        #[cfg(feature = "prometheus")] metrics: Option<
            Arc<crate::metrics::ActorMetrics>,
        >,
    ) -> Self {
        Self {
            sender,
            strategy,
            #[cfg(feature = "prometheus")]
            path,
            #[cfg(feature = "prometheus")]
            scope,
            #[cfg(feature = "prometheus")]
            actor_type,
            #[cfg(feature = "prometheus")]
            metrics,
        }
    }

    /// Sends a message to the actor without expecting a response
    /// (fire-and-forget).
    pub(crate) async fn tell(
        &self,
        sender: ActorPath,
        message: A::Message,
    ) -> Result<(), Error> {
        self.tell_inner(sender, message, None, None).await
    }

    /// Like [`tell`](Self::tell), but continues the `correlation_id`
    /// chain instead of starting a new one.
    pub(crate) async fn tell_with(
        &self,
        sender: ActorPath,
        message: A::Message,
        correlation_id: u64,
    ) -> Result<(), Error> {
        self.tell_inner(sender, message, Some(correlation_id), None)
            .await
    }

    /// Sends a timer with cancellation tied to its epoch and key.
    pub(crate) async fn tell_timer(
        &self,
        sender: ActorPath,
        message: A::Message,
        delivery: TimerDelivery,
        epoch_cancel: CancellationToken,
        key_cancel: CancellationToken,
    ) -> Result<(), Error> {
        self.tell_inner(
            sender,
            message,
            None,
            Some((delivery, epoch_cancel, key_cancel)),
        )
        .await
    }

    /// Enqueues an internal message using backpressure regardless of the
    /// actor's configured overflow strategy.
    ///
    /// Used for framework-controlled continuations that must not be silently
    /// dropped under `DropNewest` or `Fail`, while still respecting mailbox
    /// capacity so the runner can make progress.
    pub(crate) async fn tell_internal(
        &self,
        sender: ActorPath,
        message: A::Message,
    ) -> Result<(), Error> {
        let permit = self.sender.reserve().await.map_err(|_| {
            #[cfg(feature = "prometheus")]
            if let Some(m) = &self.metrics {
                m.inc_mailbox_dropped(
                    Arc::clone(&self.scope),
                    Arc::clone(&self.actor_type),
                    "closed",
                );
                if A::detailed_metrics() {
                    m.inc_mailbox_dropped_detailed(&self.path, "closed");
                }
            }
            Error::ActorStopped
        })?;
        permit.send(Envelope::tell(message, sender, MessageMetadata::root()));
        Ok(())
    }

    async fn tell_inner(
        &self,
        sender: ActorPath,
        message: A::Message,
        correlation_id: Option<u64>,
        timer: Option<(TimerDelivery, CancellationToken, CancellationToken)>,
    ) -> Result<(), Error> {
        let metadata = || {
            correlation_id
                .map_or_else(MessageMetadata::root, MessageMetadata::correlated)
        };
        let cancelled = || {
            timer.as_ref().is_some_and(|(_, epoch, key)| {
                epoch.is_cancelled() || key.is_cancelled()
            })
        };
        if cancelled() {
            return Err(Error::ActorStopped);
        }
        match self.strategy {
            OverflowStrategy::Backpressure => {
                // Reserve capacity first: the timestamp must mark the real
                // enqueue, not the time spent waiting behind backpressure.
                let permit = if let Some((_, epoch_cancel, key_cancel)) = &timer
                {
                    tokio::select! {
                        result = self.sender.reserve() => result,
                        _ = epoch_cancel.cancelled() => {
                            return Err(Error::ActorStopped);
                        }
                        _ = key_cancel.cancelled() => {
                            return Err(Error::ActorStopped);
                        }
                    }
                } else {
                    self.sender.reserve().await
                };
                let permit = match permit {
                    Ok(permit) => permit,
                    Err(_) => {
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_dropped(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                                "closed",
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_dropped_detailed(
                                    &self.path, "closed",
                                );
                            }
                        }
                        return Err(Error::ActorStopped);
                    }
                };
                if cancelled() {
                    return Err(Error::ActorStopped);
                }
                match timer {
                    Some((delivery, ..)) => {
                        permit.send(Envelope::timer(
                            message,
                            sender,
                            metadata(),
                            delivery,
                        ));
                    }
                    None => {
                        permit.send(Envelope::tell(
                            message,
                            sender,
                            metadata(),
                        ));
                    }
                }
                Ok(())
            }
            OverflowStrategy::DropNewest => {
                match self.sender.try_send(match timer {
                    Some((delivery, ..)) => {
                        Envelope::timer(message, sender, metadata(), delivery)
                    }
                    None => Envelope::tell(message, sender, metadata()),
                }) {
                    Ok(()) => Ok(()),
                    Err(mpsc::error::TrySendError::Full(envelope)) => {
                        envelope.complete_dropped_timer();
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_dropped(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                                "overflow_drop",
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_dropped_detailed(
                                    &self.path,
                                    "overflow_drop",
                                );
                            }
                        }
                        tracing::debug!(
                            strategy = ?self.strategy,
                            "Mailbox full, dropping message"
                        );
                        Ok(())
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_dropped(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                                "closed",
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_dropped_detailed(
                                    &self.path, "closed",
                                );
                            }
                        }
                        Err(Error::ActorStopped)
                    }
                }
            }
            OverflowStrategy::Fail => {
                match self.sender.try_send(match timer {
                    Some((delivery, ..)) => {
                        Envelope::timer(message, sender, metadata(), delivery)
                    }
                    None => Envelope::tell(message, sender, metadata()),
                }) {
                    Ok(()) => Ok(()),
                    Err(mpsc::error::TrySendError::Full(envelope)) => {
                        envelope.complete_dropped_timer();
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_full(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_full_detailed(&self.path);
                            }
                        }
                        Err(Error::MailboxFull)
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_dropped(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                                "closed",
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_dropped_detailed(
                                    &self.path, "closed",
                                );
                            }
                        }
                        Err(Error::ActorStopped)
                    }
                }
            }
        }
    }

    /// Sends a message to the actor and waits for a response
    /// (request-response).
    pub(crate) async fn ask(
        &self,
        sender: ActorPath,
        message: A::Message,
    ) -> Result<A::Response, Error> {
        let receiver = self.enqueue_ask(sender, message, None).await?;
        receiver.await.map_err(|_| Error::ActorStopped)?
    }

    /// Like [`ask`](Self::ask), but continues the `correlation_id`
    /// chain instead of starting a new one.
    pub(crate) async fn ask_with(
        &self,
        sender: ActorPath,
        message: A::Message,
        correlation_id: u64,
    ) -> Result<A::Response, Error> {
        let receiver = self
            .enqueue_ask(sender, message, Some(correlation_id))
            .await?;
        receiver.await.map_err(|_| Error::ActorStopped)?
    }

    /// Enqueues an ask and returns the response receiver without waiting.
    ///
    /// This splits enqueue from response so broadcast callers can complete
    /// every enqueue first and only then race the responses. Dropping a
    /// receiver never cancels the enqueued work.
    pub(crate) async fn enqueue_ask(
        &self,
        sender: ActorPath,
        message: A::Message,
        correlation_id: Option<u64>,
    ) -> Result<oneshot::Receiver<Result<A::Response, Error>>, Error> {
        // Ask requires a response, so `DropNewest` cannot silently discard the
        // message. Use backpressure for asks under `DropNewest`; only `Fail`
        // returns `MailboxFull` immediately.
        let (response_sender, response_receiver) = oneshot::channel();
        let metadata = || {
            correlation_id
                .map_or_else(MessageMetadata::root, MessageMetadata::correlated)
        };
        match self.strategy {
            OverflowStrategy::Backpressure | OverflowStrategy::DropNewest => {
                let permit = match self.sender.reserve().await {
                    Ok(permit) => permit,
                    Err(_) => {
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_dropped(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                                "closed",
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_dropped_detailed(
                                    &self.path, "closed",
                                );
                            }
                        }
                        return Err(Error::ActorStopped);
                    }
                };
                permit.send(Envelope::ask(
                    message,
                    sender,
                    response_sender,
                    metadata(),
                ));
            }
            OverflowStrategy::Fail => {
                match self.sender.try_send(Envelope::ask(
                    message,
                    sender,
                    response_sender,
                    metadata(),
                )) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(envelope)) => {
                        envelope.complete_dropped_timer();
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_full(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_full_detailed(&self.path);
                            }
                        }
                        return Err(Error::MailboxFull);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        #[cfg(feature = "prometheus")]
                        if let Some(m) = &self.metrics {
                            m.inc_mailbox_dropped(
                                Arc::clone(&self.scope),
                                Arc::clone(&self.actor_type),
                                "closed",
                            );
                            if A::detailed_metrics() {
                                m.inc_mailbox_dropped_detailed(
                                    &self.path, "closed",
                                );
                            }
                        }
                        return Err(Error::ActorStopped);
                    }
                }
            }
        }
        Ok(response_receiver)
    }
}

impl<A> Clone for HandleHelper<A>
where
    A: Actor + Handler<A>,
{
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            strategy: self.strategy,
            #[cfg(feature = "prometheus")]
            path: self.path.clone(),
            #[cfg(feature = "prometheus")]
            scope: Arc::clone(&self.scope),
            #[cfg(feature = "prometheus")]
            actor_type: Arc::clone(&self.actor_type),
            #[cfg(feature = "prometheus")]
            metrics: self.metrics.clone(),
        }
    }
}

#[cfg(all(test, feature = "prometheus"))]
mod prometheus_tests {
    use super::*;
    use crate::{Actor, Handler, NotPersistentActor, metrics::ActorMetrics};
    use async_trait::async_trait;
    use std::sync::Arc;
    use test_log::test;
    use tracing::info_span;

    #[derive(Debug, Clone)]
    struct MetricsTestActor;

    impl NotPersistentActor for MetricsTestActor {}

    #[async_trait]
    impl Actor for MetricsTestActor {
        type Message = ();
        type Event = ();
        type SinkEvent = ();
        type Response = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("MetricsTestActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for MetricsTestActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    fn helper_with_strategy(
        strategy: OverflowStrategy,
        metrics: Option<Arc<ActorMetrics>>,
    ) -> (
        HandleHelper<MetricsTestActor>,
        MailboxReceiver<MetricsTestActor>,
    ) {
        let (sender, receiver) = mailbox(1);
        let helper = HandleHelper::new(
            sender,
            strategy,
            ActorPath::from("/test"),
            Arc::from("test"),
            Arc::from("MetricsTestActor"),
            metrics,
        );
        (helper, receiver)
    }

    #[test(tokio::test)]
    async fn tell_fail_increments_mailbox_full_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, _receiver) =
            helper_with_strategy(OverflowStrategy::Fail, Some(metrics.clone()));

        // Fill the single-slot mailbox.
        assert!(helper.tell(ActorPath::from("/sender"), ()).await.is_ok());

        // The next tell sees a full mailbox.
        let result = helper.tell(ActorPath::from("/sender"), ()).await;

        assert!(matches!(result, Err(Error::MailboxFull)));
        assert_eq!(metrics.mailbox_full_count("test", "MetricsTestActor"), 1);
        assert_eq!(
            metrics.mailbox_dropped_count("test", "MetricsTestActor", "closed"),
            0
        );
    }

    #[test(tokio::test)]
    async fn tell_drop_newest_increments_mailbox_dropped_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, _receiver) = helper_with_strategy(
            OverflowStrategy::DropNewest,
            Some(metrics.clone()),
        );

        // Fill the single-slot mailbox.
        assert!(helper.tell(ActorPath::from("/sender"), ()).await.is_ok());

        // The next tell is silently dropped.
        let result = helper.tell(ActorPath::from("/sender"), ()).await;

        assert!(result.is_ok());
        assert_eq!(
            metrics.mailbox_dropped_count(
                "test",
                "MetricsTestActor",
                "overflow_drop"
            ),
            1
        );
        assert_eq!(
            metrics.mailbox_dropped_count("test", "MetricsTestActor", "closed"),
            0
        );
    }

    #[test(tokio::test)]
    async fn ask_fail_increments_mailbox_full_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, _receiver) =
            helper_with_strategy(OverflowStrategy::Fail, Some(metrics.clone()));

        // Fill the single-slot mailbox with a tell.
        assert!(helper.tell(ActorPath::from("/sender"), ()).await.is_ok());

        // The ask sees a full mailbox and returns immediately.
        let result = helper.ask(ActorPath::from("/sender"), ()).await;

        assert!(matches!(result, Err(Error::MailboxFull)));
        assert_eq!(metrics.mailbox_full_count("test", "MetricsTestActor"), 1);
    }

    #[test(tokio::test)]
    async fn tell_fail_closed_increments_mailbox_dropped_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, receiver) =
            helper_with_strategy(OverflowStrategy::Fail, Some(metrics.clone()));

        drop(receiver);

        let result = helper.tell(ActorPath::from("/sender"), ()).await;

        assert!(matches!(result, Err(Error::ActorStopped)));
        assert_eq!(
            metrics.mailbox_dropped_count("test", "MetricsTestActor", "closed"),
            1
        );
    }

    #[test(tokio::test)]
    async fn tell_drop_newest_closed_increments_mailbox_dropped_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, receiver) = helper_with_strategy(
            OverflowStrategy::DropNewest,
            Some(metrics.clone()),
        );

        drop(receiver);

        let result = helper.tell(ActorPath::from("/sender"), ()).await;

        assert!(matches!(result, Err(Error::ActorStopped)));
        assert_eq!(
            metrics.mailbox_dropped_count("test", "MetricsTestActor", "closed"),
            1
        );
    }

    #[test(tokio::test)]
    async fn ask_fail_closed_increments_mailbox_dropped_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, receiver) =
            helper_with_strategy(OverflowStrategy::Fail, Some(metrics.clone()));

        drop(receiver);

        let result = helper.ask(ActorPath::from("/sender"), ()).await;

        assert!(matches!(result, Err(Error::ActorStopped)));
        assert_eq!(
            metrics.mailbox_dropped_count("test", "MetricsTestActor", "closed"),
            1
        );
    }

    #[test(tokio::test)]
    async fn ask_backpressure_closed_increments_mailbox_dropped_total() {
        let metrics = Arc::new(ActorMetrics::new());
        let (helper, receiver) = helper_with_strategy(
            OverflowStrategy::Backpressure,
            Some(metrics.clone()),
        );

        drop(receiver);

        let result = helper.ask(ActorPath::from("/sender"), ()).await;

        assert!(matches!(result, Err(Error::ActorStopped)));
        assert_eq!(
            metrics.mailbox_dropped_count("test", "MetricsTestActor", "closed"),
            1
        );
    }
}

#[cfg(test)]
mod internal_delivery_tests {
    use super::*;
    use crate::{Actor, Handler, NotPersistentActor};
    use async_trait::async_trait;
    use std::time::Duration;
    use test_log::test;
    use tracing::info_span;

    #[derive(Debug, Clone)]
    struct InternalTestActor;

    impl NotPersistentActor for InternalTestActor {}

    #[async_trait]
    impl Actor for InternalTestActor {
        type Message = ();
        type Event = ();
        type SinkEvent = ();
        type Response = ();
        type ChildError = Error;
        type ChildFault = Error;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("InternalTestActor", id = %id)
        }

        fn mailbox_capacity() -> usize {
            1
        }

        fn mailbox_overflow_strategy() -> OverflowStrategy {
            OverflowStrategy::DropNewest
        }
    }

    #[async_trait]
    impl Handler<Self> for InternalTestActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test(tokio::test)]
    async fn tell_internal_is_not_dropped_when_drop_newest_mailbox_is_full() {
        let (helper, mut receiver) = {
            let (sender, receiver) = mailbox::<InternalTestActor>(1);
            (
                HandleHelper::new(
                    sender,
                    OverflowStrategy::DropNewest,
                    #[cfg(feature = "prometheus")]
                    ActorPath::from("/test"),
                    #[cfg(feature = "prometheus")]
                    Arc::from("test"),
                    #[cfg(feature = "prometheus")]
                    Arc::from("InternalTestActor"),
                    #[cfg(feature = "prometheus")]
                    None,
                ),
                receiver,
            )
        };
        helper.tell(ActorPath::from("/sender"), ()).await.unwrap();

        // Public deliveries are dropped when full; internal deliveries must
        // wait for capacity and never disappear silently.
        let sender = helper.clone();
        let delivery = tokio::spawn(async move {
            sender.tell_internal(ActorPath::from("/internal"), ()).await
        });
        assert!(receiver.recv().await.is_some());
        let message =
            tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .expect("internal delivery must arrive")
                .expect("mailbox must stay open");
        assert!(matches!(message, Envelope::Tell { .. }));
        tokio::time::timeout(Duration::from_secs(2), delivery)
            .await
            .expect("internal sender must finish")
            .expect("internal sender task must not panic")
            .expect("internal delivery must succeed");
    }
}
