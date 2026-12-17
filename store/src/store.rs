//! Event-sourced persistence via [`PersistentActor`].
//!
//! This module provides a Copy-on-Write style persistence trait where actor
//! state is managed as `Arc<State>`, eliminating deep clones on the hot path.

#[cfg(feature = "prometheus")]
use crate::metrics::{StoreMetricOperation, StoreMetricsConfig};
use crate::{
    database::{BatchOp, BatchWrite, Collection, DbManager, State},
    error::{Error, StoreOperation},
};

#[path = "worker.rs"]
mod worker;
use worker::StoreWorker;

use ave_actors_actor::{
    Actor, ActorContext, ActorPath, EncryptedKey, Error as ActorError, Event,
    Handler, IntoActor, Message, Response,
};

use async_trait::async_trait;

use borsh::{BorshDeserialize, BorshSerialize};

use chacha20poly1305::{
    XChaCha20Poly1305, XNonce,
    aead::{AeadInOut, KeyInit, Tag, inout::InOutBuf},
};
use getrandom::fill as fill_random;

use tracing::{debug, error, info_span, warn};

use std::borrow::Cow;
use std::fmt::Debug;
use std::io::{self, Write};
use std::sync::Arc;
#[cfg(feature = "prometheus")]
use std::time::Instant;

/// Nonce size for XChaCha20-Poly1305 encryption.
const NONCE_SIZE: usize = 24;

/// Magic prefix marking AAD-authenticated records: `[b'AVE', 0x01]`.
const RECORD_MAGIC: [u8; 4] = [b'A', b'V', b'E', 0x01];

/// Version of the framework-owned metadata record format.
const METADATA_VERSION: u32 = 1;

/// Envelope version written for new records.
const ENVELOPE_VERSION: u32 = 2;

/// Domain separator mixed into every AAD.
const AAD_DOMAIN: &[u8] = b"ave-actors/envelope/v2";

/// Upper bound for one decoded record payload.
///
/// Borsh lengths are attacker-controlled in a corrupted database; a single
/// `Vec`/`String` length near `u64::MAX` could otherwise trigger a huge
/// allocation before deserialization fails.
const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

const fn record_size_ok(len: usize) -> bool {
    len <= MAX_RECORD_BYTES
}

/// Record kind authenticated by the AAD.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecordKind {
    Event = 1,
    Snapshot = 2,
    Metadata = 3,
}

impl RecordKind {
    const fn code(self) -> u8 {
        self as u8
    }
}

/// One decoded stored record.
struct DecodedRecord<'a> {
    version: u32,
    payload: &'a [u8],
}

/// Wraps `payload` as `[MAGIC | version: u32 LE | payload]`.
///
/// The header stays outside encryption on purpose: the store can route
/// decoding without the data key. It is also part of the AAD, so modifying
/// it invalidates the authentication tag.
#[cfg(test)]
fn encode_versioned(version: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + payload.len());
    out.extend_from_slice(&RECORD_MAGIC);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// Splits the mandatory envelope header from a stored record.
///
/// Only records with the current `AVE\x01` header are accepted. Anything
/// else is rejected instead of being decoded as an unversioned payload.
fn decode_versioned(data: &[u8]) -> Result<DecodedRecord<'_>, &'static str> {
    if data.len() < 8 || data[..4] != RECORD_MAGIC {
        return Err("unsupported record envelope");
    }
    let mut version = [0u8; 4];
    version.copy_from_slice(&data[4..8]);
    Ok(DecodedRecord {
        version: u32::from_le_bytes(version),
        payload: &data[8..],
    })
}

struct LimitedVecWriter<'a> {
    buf: &'a mut Vec<u8>,
    limit: usize,
}

impl Write for LimitedVecWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let next = self.buf.len().checked_add(data.len());
        if next.is_none_or(|len| len > self.limit) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "record payload exceeds maximum size ({} bytes)",
                    MAX_RECORD_BYTES
                ),
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Canonical 20-digit event key, formatted without heap allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct EventKey([u8; 20]);

impl EventKey {
    const fn new(mut sequence: u64) -> Self {
        let mut buf = [b'0'; 20];
        let mut index = 20;
        while sequence > 0 {
            index -= 1;
            buf[index] = b'0' + (sequence % 10) as u8;
            sequence /= 10;
        }
        Self(buf)
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0)
            .expect("event key is always 20 ASCII digits")
    }

    fn matches(&self, key: &str) -> bool {
        key.as_bytes() == self.0
    }
}

/// AAD fields identifying one stored record.
#[derive(Clone, Copy)]
struct RecordAad<'a> {
    store: &'a str,
    prefix: &'a str,
    kind: RecordKind,
    version: u32,
    sequence: u64,
}

/// Header fields describing one encoded record.
struct RecordDescriptor<'a> {
    kind: RecordKind,
    version: u32,
    sequence: u64,
    prefix: &'a [u8],
    operation: StoreOperation,
}

/// Per-operation encryption context: one decrypted key/cipher setup and a
/// reusable AAD buffer shared by every record encoded/decoded in the operation.
struct RecordCrypto {
    cipher: XChaCha20Poly1305,
    aad: Vec<u8>,
}

impl RecordCrypto {
    fn new(cipher: XChaCha20Poly1305, aad_capacity: usize) -> Self {
        Self {
            cipher,
            aad: Vec::with_capacity(aad_capacity),
        }
    }

    fn fill_aad(&mut self, header: RecordAad<'_>) {
        record_aad_into(
            &mut self.aad,
            header.store,
            header.prefix,
            header.kind,
            header.version,
            header.sequence,
        );
    }

    fn encrypt(
        &mut self,
        header: RecordAad<'_>,
        nonce: &XNonce,
        data: &mut [u8],
    ) -> Result<Tag<XChaCha20Poly1305>, Error> {
        self.fill_aad(header);
        self.cipher
            .encrypt_inout_detached(nonce, &self.aad, InOutBuf::from(data))
            .map_err(|e| {
                error!(error = %e, "Encryption failed");
                store_error(StoreOperation::EncryptData, e)
            })
    }

    fn decrypt(
        &mut self,
        header: RecordAad<'_>,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, Error> {
        if ciphertext.len() < NONCE_SIZE + 16 {
            warn!(
                expected_min = NONCE_SIZE + 16,
                got = ciphertext.len(),
                "Invalid ciphertext length, possible corruption"
            );
            return Err(Error::Store {
                operation: StoreOperation::ValidateCiphertext,
                reason: format!(
                    "Invalid ciphertext length: expected at least {} \
                     bytes, got {}",
                    NONCE_SIZE + 16,
                    ciphertext.len()
                ),
                source: None,
                code: None,
            });
        }
        let nonce = XNonce::try_from(&ciphertext[..NONCE_SIZE])
            .map_err(|e| store_error(StoreOperation::DecryptData, e))?;
        let ciphertext_data = &ciphertext[NONCE_SIZE..];
        let tag_start = ciphertext_data.len() - 16;
        let tag =
            Tag::<XChaCha20Poly1305>::try_from(&ciphertext_data[tag_start..])
                .map_err(|_| {
                store_error(
                    StoreOperation::DecryptData,
                    "invalid authentication tag",
                )
            })?;
        self.fill_aad(header);
        let mut plaintext = ciphertext_data[..tag_start].to_vec();
        self.cipher
            .decrypt_inout_detached(
                &nonce,
                &self.aad,
                InOutBuf::from(plaintext.as_mut_slice()),
                &tag,
            )
            .map_err(|e| {
                warn!(
                    error = %e,
                    aad = true,
                    "Decryption failed, possible tampering or corruption"
                );
                store_error(
                    StoreOperation::DecryptData,
                    format!("Decryption failed (possible tampering): {}", e),
                )
            })?;
        Ok(plaintext)
    }
}

/// Canonical, unambiguous AAD for one record.
///
/// Length-prefixing every variable field prevents concatenation ambiguity
/// (`"ab"+"c"` vs `"a"+"bc"`). The envelope version and record kind separate
/// domains, and the sequence binds an event to its exact log position.
fn record_aad_into(
    out: &mut Vec<u8>,
    store: &str,
    prefix: &str,
    kind: RecordKind,
    version: u32,
    sequence: u64,
) {
    out.clear();
    out.extend_from_slice(AAD_DOMAIN);
    out.extend_from_slice(&ENVELOPE_VERSION.to_le_bytes());
    out.push(kind.code());
    out.extend_from_slice(&(store.len() as u32).to_le_bytes());
    out.extend_from_slice(store.as_bytes());
    out.extend_from_slice(&(prefix.len() as u32).to_le_bytes());
    out.extend_from_slice(prefix.as_bytes());
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&sequence.to_le_bytes());
}

fn store_error(operation: StoreOperation, reason: impl ToString) -> Error {
    Error::Store {
        operation,
        reason: reason.to_string(),
        source: None,
        code: None,
    }
}

fn store_error_with_source(
    operation: StoreOperation,
    reason: impl ToString,
    source: ActorError,
) -> Error {
    Error::Store {
        operation,
        reason: reason.to_string(),
        source: Some(source),
        code: None,
    }
}

fn actor_store_error(
    operation: StoreOperation,
    reason: impl ToString,
) -> ActorError {
    ActorError::StoreOperation {
        operation: operation.to_string(),
        reason: reason.to_string(),
        code: None,
    }
}

/// Converts a store error to the actor-facing error while preserving the
/// backend's structured numeric code.
fn actor_store_error_from(
    operation: StoreOperation,
    error: &Error,
) -> ActorError {
    match error {
        Error::Store {
            reason,
            code,
            operation: source_operation,
            ..
        } => ActorError::StoreOperation {
            operation: source_operation.to_string(),
            reason: reason.clone(),
            code: *code,
        },
        Error::Get { reason, code, .. } => ActorError::StoreOperation {
            operation: operation.to_string(),
            reason: reason.clone(),
            code: *code,
        },
        other => ActorError::StoreOperation {
            operation: operation.to_string(),
            reason: other.to_string(),
            code: None,
        },
    }
}

// ---------------------------------------------------------------------------
// InitializedActor
// ---------------------------------------------------------------------------

/// Wrapper that guarantees a [`PersistentActor`] was constructed via
/// [`PersistentActor::initial`].
#[derive(Debug)]
pub struct InitializedActor<A>(A);

impl<A> InitializedActor<A> {
    pub(crate) const fn new(actor: A) -> Self {
        Self(actor)
    }
}

impl<A> IntoActor<A> for InitializedActor<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn into_actor(self) -> A {
        self.0
    }
}

// ---------------------------------------------------------------------------
// PersistentActor
// ---------------------------------------------------------------------------

/// Extends [`Actor`] with event-sourced state persistence.
///
/// Behaviour and state are separated: the actor struct implements message
/// handling, while the associated `State` type is maintained as an `Arc`
/// and manipulated through the pure [`apply`](PersistentActor::apply)
/// function.
#[async_trait]
pub trait PersistentActor: Actor + Handler<Self> + Debug
where
    Self::State:
        BorshSerialize + BorshDeserialize + Send + Sync + Debug + 'static,
    Self::Event: BorshSerialize + BorshDeserialize,
{
    /// Parameters passed to [`create_initial`](PersistentActor::create_initial).
    type InitParams;

    /// The immutable state type managed by this actor.
    type State;

    /// Creates the actor in its default initial state from the given parameters.
    ///
    /// The actor is responsible for holding an `Arc<Self::State>` internally;
    /// this method should initialise that field.
    fn create_initial(params: Self::InitParams) -> Self;

    /// Returns an [`InitializedActor`] wrapping the actor's initial state.
    fn initial(params: Self::InitParams) -> InitializedActor<Self>
    where
        Self: Sized,
    {
        InitializedActor::new(Self::create_initial(params))
    }

    /// Applies `event` to `state` and returns the new state.
    ///
    /// This method must be deterministic. It receives an `Arc` and returns an
    /// `Arc`; on the success path no deep clone is required.  Users can use
    /// [`Arc::make_mut`](std::sync::Arc::make_mut) to perform cheap in-place
    /// mutations when no other references exist.
    fn apply(
        state: Arc<Self::State>,
        event: &Self::Event,
    ) -> Result<Arc<Self::State>, ActorError>;

    /// Snapshot cadence.
    ///
    /// - `None`: snapshots are only manual or done during store shutdown.
    /// - `Some(n)`: after every `n` persisted events since the last snapshot,
    ///   the store snapshots the current actor state automatically.
    ///
    /// `Some(0)` is invalid and causes actor creation to fail with
    /// [`ActorError::InvalidConfiguration`].
    ///
    /// Default: `Some(100)`.
    fn snapshot_every() -> Option<u64> {
        Some(100)
    }

    /// Delete events covered by a snapshot right after it is taken.
    ///
    /// Once a snapshot is durable, every event at or below its
    /// coverage is replay-dead weight — recovery restarts from the
    /// snapshot, never from them.
    /// With pruning on, storage stays flat (one snapshot plus at most
    /// `snapshot_every` pending events) instead of growing a full
    /// history nobody asked to keep.
    ///
    /// Off by default: actors that want a full event history keep it.
    /// Counters stay monotonic (keys are never reused): only covered
    /// rows are deleted, so a crash mid-prune can only leave garbage
    /// a later prune collects — never a gap.
    ///
    /// Default: `false`.
    fn prune_events_on_snapshot() -> bool {
        false
    }

    /// Version of the serialized `Event` format written by this actor.
    ///
    /// Bump it when the event shape changes and convert older versions in
    /// [`upcast_event`](PersistentActor::upcast_event). Stored records
    /// carry their version, so history survives the upgrade.
    const EVENT_VERSION: u32 = 1;

    /// Version of the serialized `State` snapshot format. See
    /// [`EVENT_VERSION`](PersistentActor::EVENT_VERSION).
    const STATE_VERSION: u32 = 1;

    /// Converts a stored event payload from `version` to the current shape.
    ///
    /// The default decodes when `version` matches
    /// [`EVENT_VERSION`](PersistentActor::EVENT_VERSION) and fails otherwise.
    /// Override to support older versions instead of losing history.
    fn upcast_event(
        version: u32,
        bytes: &[u8],
    ) -> Result<Self::Event, ActorError>
    where
        Self::Event: BorshDeserialize,
    {
        if version != Self::EVENT_VERSION {
            return Err(ActorError::InvalidConfiguration {
                component: "persistent event".to_owned(),
                reason: format!(
                    "unsupported event version {version} (current {}); \
                     implement upcast_event to convert it",
                    Self::EVENT_VERSION
                ),
            });
        }
        borsh::from_slice(bytes).map_err(|e| ActorError::InvalidConfiguration {
            component: "persistent event".to_owned(),
            reason: format!("cannot decode event version {version}: {e}"),
        })
    }

    /// Converts a stored snapshot payload from `version` to the current
    /// shape, keeping its event counter. See
    /// [`upcast_event`](PersistentActor::upcast_event).
    fn upcast_state(
        version: u32,
        bytes: &[u8],
    ) -> Result<(Self::State, u64), ActorError>
    where
        Self::State: BorshDeserialize,
    {
        if version != Self::STATE_VERSION {
            return Err(ActorError::InvalidConfiguration {
                component: "persistent state".to_owned(),
                reason: format!(
                    "unsupported state version {version} (current {}); \
                     implement upcast_state to convert it",
                    Self::STATE_VERSION
                ),
            });
        }
        borsh::from_slice(bytes).map_err(|e| ActorError::InvalidConfiguration {
            component: "persistent state".to_owned(),
            reason: format!("cannot decode state version {version}: {e}"),
        })
    }

    /// Restores live runtime fields onto a recovered base state.
    ///
    /// Snapshots only carry persisted fields: anything runtime-only
    /// (node keys, helpers, handles) decodes as a placeholder. Before
    /// the store replays uncovered events onto that base, it calls
    /// this hook so [`apply`](PersistentActor::apply) sees the same
    /// runtime context it saw live. A base replayed with placeholder
    /// keys can mis-split state (e.g. owned vs known subjects) and
    /// bake the corruption into the next snapshot.
    ///
    /// `live` is the actor state captured at store start: never
    /// replayed, never snapshotted, the only source of truth for
    /// runtime fields inside the store.
    ///
    /// The default keeps `base` untouched. Actors whose `apply`
    /// branches on runtime data must override it.
    fn restore_runtime(
        base: Arc<Self::State>,
        live: &Self::State,
    ) -> Arc<Self::State> {
        let _ = live;
        base
    }

    /// State used as the recovery baseline when an event log has events but
    /// no snapshot.
    ///
    /// New stores persist an immutable baseline snapshot at creation, so
    /// this hook is only needed for logs that lack one. Returning `None` is
    /// the safe default: recovery refuses to replay onto the live state,
    /// which could duplicate non-idempotent effects after a restart.
    /// Override it with a state that represents the actor before event 0.
    fn recovery_baseline(&self) -> Option<Arc<Self::State>> {
        None
    }

    /// Returns the current actor state.
    fn state(&self) -> Arc<Self::State>;

    /// Replaces the current actor state.
    fn set_state(&mut self, state: Arc<Self::State>);

    /// Applies `event` to the in-memory state and durably persists it.
    ///
    /// The in-memory state is only replaced after the event has been durably
    /// persisted. [`apply`](PersistentActor::apply) is a pure function that
    /// returns the next state and never mutates the actor, so on any failure
    /// (encoding, persistence, or an unexpected store response) the current
    /// state is left untouched.
    async fn persist(
        &mut self,
        event: Self::Event,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let new_state = Self::apply(self.state(), &event)?;

        let response = ctx
            .cached_child::<Store<Self>>("store")
            .await?
            .ask(StoreCommand::Persist {
                event: Arc::new(event),
                state: Arc::clone(&new_state),
                snapshot_every: Self::snapshot_every(),
            })
            .await
            .map_err(|e| actor_store_error(StoreOperation::Persist, e))?;

        match response {
            StoreResponse::Persisted => {
                self.set_state(new_state);
                Ok(())
            }
            _ => Err(ActorError::UnexpectedResponse {
                path: ActorPath::from(format!("{}/store", ctx.path().key())),
                expected: "StoreResponse::Persisted".to_owned(),
            }),
        }
    }

    /// Sends the current state to the child `store` actor to be saved as a
    /// snapshot.
    async fn snapshot(
        &self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.snapshot_state(self.state(), ctx).await
    }

    /// Sends an explicit state to the child `store` actor to be saved as a
    /// snapshot.
    ///
    /// This helper is used internally by [`persist`](PersistentActor::persist).
    /// It complements the event log: the snapshot reflects the
    /// already-applied state without requiring an in-place mutation
    /// of `self`.
    async fn snapshot_state(
        &self,
        state: Arc<Self::State>,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        ctx.cached_child::<Store<Self>>("store")
            .await?
            .ask(StoreCommand::Snapshot(state))
            .await
            .map_err(|e| actor_store_error(StoreOperation::Snapshot, e))?;
        Ok(())
    }

    /// Snapshots pending events from the actor's live state before shutdown.
    ///
    /// Call from [`Actor::pre_stop`] so
    /// stopping a persistent actor does not re-read and replay its pending
    /// event log just to build the final snapshot. If it is not called, the
    /// store falls back to replaying the log during its own `pre_stop`.
    async fn snapshot_on_stop(
        &self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        ctx.cached_child::<Store<Self>>("store")
            .await?
            .ask(StoreCommand::SnapshotIfNeeded(self.state()))
            .await
            .map_err(|e| actor_store_error(StoreOperation::Snapshot, e))?;
        Ok(())
    }

    /// Creates the child `Store` actor, opens the storage backend, and
    /// recovers any persisted state.
    ///
    /// When `prefix` is `None`, it defaults to
    /// [`default_store_prefix`] of the actor's full path, so sibling
    /// subtrees with equal leaf names never share backend tables.
    /// Pass an explicit prefix only to share state across actors on
    /// purpose.
    ///
    /// Call this from [`pre_start`](Actor::pre_start).
    async fn start_store<C: Collection, S: crate::database::State>(
        &mut self,
        name: &str,
        prefix: Option<&str>,
        ctx: &mut ActorContext<Self>,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
    ) -> Result<(), ActorError> {
        if let Some(snapshot_every) = Self::snapshot_every()
            && snapshot_every == 0
        {
            return Err(ActorError::InvalidConfiguration {
                component: "actor persistence".to_owned(),
                reason: "snapshot_every cannot be Some(0)".to_owned(),
            });
        }

        // Idempotent restart: a previous `pre_start` may have created the
        // store and then failed elsewhere. Reuse that child instead of
        // adopting a new fence and failing with `Exists`.
        if let Ok(existing) = ctx.get_child::<Store<Self>>("store").await {
            match existing.ask(StoreCommand::Recover).await? {
                StoreResponse::State(Some(state)) => self.set_state(state),
                StoreResponse::State(None) => {}
                _ => {
                    return Err(ActorError::UnexpectedResponse {
                        path: ctx.path().clone() / "store",
                        expected: "StoreResponse::State".to_owned(),
                    });
                }
            }
            return Ok(());
        }

        // `String::new` never allocates; the real value is assigned
        // inside the closure on the `None` path only.
        let mut default_prefix = String::new();
        let prefix = prefix.map_or_else(
            || {
                default_prefix = default_store_prefix(ctx.path());
                default_prefix.as_str()
            },
            |prefix| prefix,
        );

        #[cfg(feature = "prometheus")]
        let metrics = StoreMetricsConfig::new(
            ctx.system()
                .get_helper::<Arc<crate::metrics::StoreMetrics>>(
                    crate::metrics::STORE_METRICS_HELPER,
                ),
            Arc::from(ctx.path().to_string()),
        );
        let seed = StoreSeed {
            key_box,
            initial_state: self.state(),
            recovery_baseline: self.recovery_baseline(),
        };
        let store = Store::<Self>::start_with_baseline(
            name,
            prefix,
            manager,
            seed,
            ctx.spawned_tasks(),
            #[cfg(feature = "prometheus")]
            metrics,
        )
        .await;

        let store = store.map_err(|e| match e {
            Error::InvalidConfiguration { component, reason } => {
                ActorError::InvalidConfiguration { component, reason }
            }
            other => actor_store_error(StoreOperation::StoreInit, other),
        })?;
        let store = ctx.create_child("store", store).await?;
        let response = store.ask(StoreCommand::Recover).await?;
        drop(store);

        if let StoreResponse::State(Some(state)) = response {
            self.set_state(state);
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

/// Synchronous persistence engine with exclusive ownership of backend handles.
///
/// A [`StoreWorker`] moves this value into its single blocking drain. No actor
/// or async task accesses these fields while the drain owns the engine.
pub(crate) struct StoreEngine<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    /// Next free event index.
    event_counter: u64,
    /// Number of events already included in the latest snapshot.
    state_counter: u64,
    /// Collection for storing events with sequence numbers as keys.
    events: Box<dyn Collection>,
    /// Storage for the latest state snapshot.
    states: Box<dyn State>,
    /// Storage for log metadata used to resume after snapshots.
    metadata: Box<dyn State>,
    /// Encrypted password for data encryption (XChaCha20-Poly1305).
    key_box: Option<EncryptedKey>,
    /// Initial state to use when recovering without a snapshot.
    initial_state: Arc<A::State>,
    /// Explicit baseline for logs that have events but no snapshot.
    recovery_baseline: Option<Arc<A::State>>,
    /// Set when a compensation/restore failed and the store must not accept
    /// further mutations.
    poisoned: Option<String>,
    /// Fencing generation owned by this store instance (see [`Store::new`]).
    fence_id: u64,
    /// Borsh encoding of [`Self::fence_id`], reused by every batch check.
    fence_bytes: [u8; 8],
    /// Backend state holding the fencing generation (`{name}_fence`).
    fence: Box<dyn State>,
    /// Atomic multi-write handle when the backend supports it. `Some`
    /// guarantees all-or-nothing batches, so multi-write paths skip
    /// compensation; `None` keeps sequential writes with rollback.
    batch: Option<Box<dyn BatchWrite>>,
    /// Backend store base name (without the `_events`/`_states` suffixes).
    store_name: String,
    /// Prefix scoping this store's keys, needed to build batches.
    batch_prefix: String,
    /// Backend collection name holding the event log (`{name}_events`).
    batch_events: String,
    /// Backend state name holding snapshots (`{name}_states`).
    batch_states: String,
    /// Backend state name holding log metadata (`{name}_metadata`).
    batch_metadata: String,
    /// Backend state name holding the fencing generation (`{name}_fence`).
    batch_fence: String,
    /// Actor path of the persistent actor that owns this store, used as a
    /// Prometheus label.
    #[cfg(feature = "prometheus")]
    actor_path: Arc<str>,
    /// Optional Prometheus metrics collection for the store.
    #[cfg(feature = "prometheus")]
    metrics: Option<Arc<crate::metrics::StoreMetrics>>,
    /// Pre-created per-operation metric handles (hot path without lookups).
    #[cfg(feature = "prometheus")]
    metrics_cache: Option<crate::metrics::StoreMetricsCache>,
    /// Backend manager cleanup hook invoked once when the engine is released.
    on_stop: Option<Box<dyn FnOnce() -> Result<(), Error> + Send>>,
    /// Snapshot decoded during startup, consumed by the first Recover.
    cached_snapshot: Option<StateSnapshot<A::State>>,
    /// Whether the persisted metadata marks the prefix as purged and ready
    /// for baseline rebinding on the next empty reopen.
    metadata_purged: bool,
    #[cfg(all(test, feature = "prometheus"))]
    pending_metric_updates: std::sync::atomic::AtomicUsize,
}

/// Metadata persisted alongside snapshots to resume event replay correctly.
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize)]
struct StoreMetadata {
    next_event_index: u64,
    state_counter: u64,
    purged: bool,
}

/// Previous metadata layout without the purge marker, kept readable for logs
/// written before that marker existed.
#[derive(Debug, Clone, BorshSerialize, BorshDeserialize)]
struct StoreMetadataV1 {
    next_event_index: u64,
    state_counter: u64,
}

/// Snapshot returned by [`Store::get_state`].
struct StateSnapshot<S> {
    state: Arc<S>,
    counter: u64,
}

/// Maximum length of an explicit store name or prefix.
///
/// The derived default prefix is already bounded (`MAX_DERIVED_PREFIX_LEN`);
/// explicit values get the same ceiling so backend identifiers (SQLite table
/// names, RocksDB column families) cannot grow without bound.
const MAX_EXPLICIT_NAME_LEN: usize = 200;

fn validate_store_name(name: &str) -> Result<(), Error> {
    if name.is_empty() {
        return Err(Error::InvalidConfiguration {
            component: "store name".to_owned(),
            reason: "store name must not be empty".to_owned(),
        });
    }

    if name.len() > MAX_EXPLICIT_NAME_LEN {
        return Err(Error::InvalidConfiguration {
            component: "store name".to_owned(),
            reason: format!(
                "store name exceeds the maximum length {}",
                MAX_EXPLICIT_NAME_LEN
            ),
        });
    }

    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(Error::InvalidConfiguration {
            component: "store name".to_owned(),
            reason: "store name must not be empty".to_owned(),
        });
    };

    let valid_start = first == '_' || first.is_ascii_alphabetic();
    let valid_rest = chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric());

    if valid_start && valid_rest {
        Ok(())
    } else {
        Err(Error::InvalidConfiguration {
            component: "store name".to_owned(),
            reason: format!(
                "store name '{name}' is invalid: allowed pattern is [A-Za-z_][A-Za-z0-9_]*"
            ),
        })
    }
}

fn validate_store_prefix(prefix: &str) -> Result<(), Error> {
    if prefix.is_empty() {
        return Err(Error::InvalidConfiguration {
            component: "store prefix".to_owned(),
            reason: "store prefix must not be empty".to_owned(),
        });
    }

    if prefix.len() > MAX_EXPLICIT_NAME_LEN {
        return Err(Error::InvalidConfiguration {
            component: "store prefix".to_owned(),
            reason: format!(
                "store prefix exceeds the maximum length {}",
                MAX_EXPLICIT_NAME_LEN
            ),
        });
    }

    let valid = prefix
        .chars()
        .all(|ch| ch == '_' || ch == '-' || ch.is_ascii_alphanumeric());

    if valid {
        Ok(())
    } else {
        Err(Error::InvalidConfiguration {
            component: "store prefix".to_owned(),
            reason: format!(
                "store prefix '{prefix}' is invalid: allowed characters are [A-Za-z0-9_-]"
            ),
        })
    }
}

/// Generates a fencing generation unique enough to disambiguate live
/// `Store` instances sharing a prefix.
///
/// Cryptographic randomness first; on failure (no entropy source) falls
/// back to time+pid+counter, which still separates instances in practice.
/// Collisions only matter between two *live* writers, where even the
/// fallback diverges.
pub(crate) fn fresh_generation() -> u64 {
    let mut bytes = [0u8; 8];
    if fill_random(&mut bytes).is_ok() {
        return u64::from_ne_bytes(bytes);
    }
    use std::sync::atomic::{AtomicU64, Ordering};
    static FALLBACK_COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    nanos
        ^ (std::process::id() as u64).wrapping_mul(0x9E3779B97F4A7C15)
        ^ FALLBACK_COUNTER.fetch_add(1, Ordering::Relaxed)
}

/// Maximum length of a derived store prefix before the tail is hashed.
const MAX_DERIVED_PREFIX_LEN: usize = 200;

/// Encodes one path segment injectively for the v2 prefix format.
///
/// Allowed ASCII characters (`-` and alphanumerics) pass through unchanged,
/// `_` is escaped as `_u`, and every other UTF-8 byte is escaped as `_xHH`.
/// The output is always accepted by [`validate_store_prefix`], even for paths
/// constructed with [`ActorPath::from`] without validation.
fn encode_prefix_segment(segment: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte == b'_' {
            out.push_str("_u");
        } else if byte.is_ascii_alphanumeric() || byte == b'-' {
            out.push(byte as char);
        } else {
            out.push_str("_x");
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

/// Derives the default store prefix from an actor's full path.
///
/// Used when [`PersistentActor::start_store`] is called with
/// `prefix = None`. Every segment contributes, so two actors that share
/// only their leaf name (e.g. `/user/a/counter` and `/user/b/counter`)
/// get distinct prefixes (`user__a__counter` vs `user__b__counter`) and
/// never share backend tables.
///
/// Segments are encoded injectively: `_` is escaped as `_u`, so
/// `/user/a__b/c` and `/user/a/b/c` cannot collide. Overlong paths keep a
/// bounded head slice plus a 128-bit digest, so the mapping is stable across
/// restarts. Truncated digests cannot be injective in theory; the wider
/// digest makes accidental collisions negligible.
pub fn default_store_prefix(path: &ActorPath) -> String {
    let trimmed = path.to_string();
    let trimmed = trimmed.trim_start_matches('/');
    if trimmed.is_empty() {
        return "root".to_owned();
    }
    let segments: Vec<&str> = trimmed.split('/').collect();
    let encoded = segments
        .iter()
        .map(|segment| encode_prefix_segment(segment))
        .collect::<Vec<_>>()
        .join("__");
    if encoded.len() > MAX_DERIVED_PREFIX_LEN {
        let hash = fnv1a128_hex(encoded.as_bytes());
        let mut keep = MAX_DERIVED_PREFIX_LEN.saturating_sub(33);
        while !encoded.is_char_boundary(keep) {
            keep = keep.saturating_sub(1);
        }
        let mut prefix = encoded;
        prefix.truncate(keep);
        prefix.push('_');
        prefix.push_str(&hash);
        prefix
    } else {
        encoded
    }
}

/// Deterministic 128-bit digest (two independently seeded FNV-1a passes).
fn fnv1a128_hex(data: &[u8]) -> String {
    const PRIME: u64 = 0x100000001b3;
    let mut first = 0xcbf29ce484222325u64;
    let mut second = 0x84222325cbf29ce4u64;
    for byte in data {
        first ^= u64::from(*byte);
        first = first.wrapping_mul(PRIME);
        second ^= u64::from(*byte).wrapping_add(0x9e3779b97f4a7c15);
        second = second.wrapping_mul(PRIME);
    }
    format!("{first:016x}{second:016x}")
}

/// Construction-time baseline/fencing/cache behavior for a store engine.
struct StoreInitOptions {
    write_baseline: bool,
    require_atomic: bool,
    cache_snapshot: bool,
}

/// Initial state and recovery inputs shared by store constructors.
struct StoreSeed<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    key_box: Option<EncryptedKey>,
    initial_state: Arc<A::State>,
    recovery_baseline: Option<Arc<A::State>>,
}

impl<A> StoreEngine<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    /// Creates and initializes the store, opening the three backend stores
    /// (events, state, metadata).
    ///
    /// Low-level synchronous single-writer constructor. Concurrent stores
    /// must use [`Store::new_with_baseline`], which requires an atomic batch
    /// writer and atomic compare-and-swap for fencing. That constructor also
    /// accepts an explicit baseline for a log with events but no snapshot.
    pub fn new<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
        #[cfg(feature = "prometheus")] metrics: StoreMetricsConfig,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        Self::new_inner(
            name,
            prefix,
            manager,
            StoreSeed {
                key_box,
                initial_state,
                recovery_baseline: None,
            },
            StoreInitOptions {
                write_baseline: true,
                require_atomic: false,
                cache_snapshot: true,
            },
            #[cfg(feature = "prometheus")]
            metrics,
        )
    }

    /// Creates and initializes the store with an explicit recovery baseline
    /// for logs that have events but no snapshot.
    ///
    /// This is the concurrent-store constructor: it requires
    /// [`DbManager::batch_writer`] to return an atomic writer and the fence
    /// state to provide atomic compare-and-swap. A missing batch writer is
    /// rejected with [`Error::InvalidConfiguration`] before any write; a
    /// `State` without atomic compare-and-swap fails fence adoption at
    /// startup.
    pub fn new_with_baseline<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
        recovery_baseline: Option<Arc<A::State>>,
        #[cfg(feature = "prometheus")] metrics: StoreMetricsConfig,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        Self::new_inner(
            name,
            prefix,
            manager,
            StoreSeed {
                key_box,
                initial_state,
                recovery_baseline,
            },
            StoreInitOptions {
                write_baseline: true,
                require_atomic: true,
                cache_snapshot: true,
            },
            #[cfg(feature = "prometheus")]
            metrics,
        )
    }

    fn new_inner<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        seed: StoreSeed<A>,
        options: StoreInitOptions,
        #[cfg(feature = "prometheus")] metrics: StoreMetricsConfig,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        let StoreInitOptions {
            write_baseline,
            require_atomic,
            cache_snapshot,
        } = options;
        let StoreSeed {
            key_box,
            initial_state,
            recovery_baseline,
        } = seed;
        #[cfg(feature = "prometheus")]
        let StoreMetricsConfig {
            metrics,
            actor_path,
        } = metrics;
        validate_store_name(name)?;
        validate_store_prefix(prefix)?;

        let batch = manager.batch_writer();
        if require_atomic && batch.is_none() {
            return Err(Error::InvalidConfiguration {
                component: "Store fencing".to_owned(),
                reason: "the backend does not provide an atomic batch writer; \
                         concurrent fencing requires it"
                    .to_owned(),
            });
        }

        let batch_events = format!("{}_events", name);
        let batch_states = format!("{}_states", name);
        let batch_metadata = format!("{}_metadata", name);
        let fence_name = format!("{}_fence", name);
        let events = manager.create_collection(&batch_events, prefix)?;
        let states = manager.create_state(&batch_states, prefix)?;
        let metadata = manager.create_state(&batch_metadata, prefix)?;
        let fence = manager.create_state(&fence_name, prefix)?;
        let on_stop: Box<dyn FnOnce() -> Result<(), Error> + Send> =
            Box::new(move || manager.stop_if_last());

        // Fencing: this instance owns the prefix during initialization so any
        // older live Store fails its next fenced write instead of
        // interleaving events or purging another owner's state. A missing
        // fence (fresh or pre-fencing database) is adopted atomically. If
        // initialization fails before any baseline write, the previous fence
        // is restored with CAS; if baseline durability is uncertain the new
        // fence stays fail-stop. Fencing is part of the store contract.
        let fence_id = fresh_generation();
        let mut fence = fence;
        let previous_fence =
            Self::adopt_fence(&mut fence, fence_id, require_atomic)?;

        let mut store = Self {
            event_counter: 0,
            state_counter: 0,
            events: Box::new(events),
            states: Box::new(states),
            metadata: Box::new(metadata),
            key_box,
            initial_state,
            recovery_baseline,
            poisoned: None,
            fence_id,
            fence_bytes: fence_id.to_le_bytes(),
            fence: Box::new(fence),
            batch,
            store_name: name.to_owned(),
            batch_prefix: prefix.to_owned(),
            batch_events,
            batch_states,
            batch_metadata,
            batch_fence: fence_name,
            #[cfg(feature = "prometheus")]
            actor_path,
            #[cfg(feature = "prometheus")]
            metrics,
            #[cfg(feature = "prometheus")]
            metrics_cache: None,
            on_stop: Some(on_stop),
            cached_snapshot: None,
            metadata_purged: false,
            #[cfg(all(test, feature = "prometheus"))]
            pending_metric_updates: std::sync::atomic::AtomicUsize::new(0),
        };

        let mut baseline_attempted = false;
        let init_result = (|| -> Result<(), Error> {
            let last_event_counter = store
                .events
                .last()?
                .map(|(key, _)| {
                    key.parse::<u64>()
                        .map_err(|e| {
                            store_error(StoreOperation::ParseEventKey, e)
                        })
                        .and_then(|n| {
                            n.checked_add(1).ok_or_else(|| {
                                store_error(
                                    StoreOperation::ParseEventKey,
                                    "event key overflow",
                                )
                            })
                        })
                })
                .transpose()?
                .unwrap_or(0);

            let mut crypto = store.open_crypto()?;
            let existing_snapshot = store.get_state_with(crypto.as_mut())?;

            if let Some(metadata) = store.get_metadata_with(crypto.as_mut())? {
                // The high-water mark is authoritative. A last key below it
                // means the suffix was deleted or never made it to disk;
                // accepting the shorter log would silently reuse sequence
                // numbers. Events below `state_counter` may have been pruned
                // by design. Only the retained window
                // `[state_counter, next_event_index)` must still be present.
                if metadata.next_event_index > metadata.state_counter
                    && last_event_counter < metadata.next_event_index
                {
                    return Err(store_error(
                        StoreOperation::Recover,
                        format!(
                            "event log truncated: metadata high-water mark is \
                             {}, but the last durable key is {}",
                            metadata.next_event_index,
                            last_event_counter.saturating_sub(1)
                        ),
                    ));
                }
                if metadata.state_counter > metadata.next_event_index {
                    return Err(store_error(
                        StoreOperation::Recover,
                        format!(
                            "invalid metadata: state_counter {} exceeds \
                             next_event_index {}",
                            metadata.state_counter, metadata.next_event_index
                        ),
                    ));
                }
                store.event_counter =
                    last_event_counter.max(metadata.next_event_index);
                store.state_counter = metadata.state_counter;
                store.metadata_purged = metadata.purged;
            } else if last_event_counter == 0 && existing_snapshot.is_none() {
                // Fresh store: no events and no baseline yet.
                store.event_counter = 0;
                store.state_counter = 0;
            } else {
                return Err(store_error(
                    StoreOperation::Recover,
                    "store metadata is missing for an existing log",
                ));
            }

            // Metadata claiming snapshot coverage without a snapshot is
            // corruption: writing a coverage-0 baseline would silently roll
            // the durable state back.
            if existing_snapshot.is_none() && store.state_counter > 0 {
                return Err(store_error(
                    StoreOperation::Recover,
                    format!(
                        "metadata claims snapshot coverage {} but no snapshot \
                         exists",
                        store.state_counter
                    ),
                ));
            }

            // New stores persist an immutable coverage-0 baseline. Recovery
            // then never replays events onto the live state, which would
            // duplicate non-idempotent effects after a restart. Logs with
            // events but no snapshot require an explicit baseline from the
            // actor.
            //
            // A purge leaves a coverage-0 baseline from the purging instance.
            // With no events at all, that snapshot only carries the purging
            // instance's transient initial state, so reopening the prefix
            // must rebind the baseline to the new actor's initial state
            // instead of resurrecting the purged instance's seed.
            let empty_purged_prefix = existing_snapshot.is_some()
                && store.metadata_purged
                && last_event_counter == 0
                && store.event_counter == 0
                && store.state_counter == 0;
            let mut wrote_baseline = false;
            if write_baseline
                && (existing_snapshot.is_none() || empty_purged_prefix)
            {
                let baseline = if last_event_counter == 0 {
                    Some(Arc::clone(&store.initial_state))
                } else {
                    store.recovery_baseline.clone()
                };
                if let Some(baseline) = baseline {
                    if empty_purged_prefix {
                        store.metadata_purged = false;
                    }
                    // Required, not best-effort: without it, events persisted
                    // before the next snapshot would make the log
                    // unrecoverable after a crash. If this write fails the
                    // fence stays fail-stop because durable state is unknown.
                    baseline_attempted = true;
                    store.snapshot_with_counter(baseline.as_ref(), 0)?;
                    wrote_baseline = true;
                }
            }
            if !wrote_baseline && cache_snapshot {
                store.cached_snapshot = existing_snapshot;
            }
            Ok(())
        })();

        if let Err(error) = init_result {
            if baseline_attempted {
                warn!(
                    "Store initialization failed after baseline write; \
                     keeping the fence fail-stop"
                );
            } else if let Err(restore_error) = Self::restore_fence(
                store.fence.as_mut(),
                previous_fence.as_deref(),
                &store.fence_bytes,
                require_atomic,
            ) {
                error!(
                    error = %restore_error,
                    "Failed to restore previous fence after initialization \
                     failure"
                );
            }
            return Err(error);
        }

        debug!(
            "Initializing Store with event_counter: {}, state_counter: {}",
            store.event_counter, store.state_counter
        );

        #[cfg(feature = "prometheus")]
        {
            store.metrics_cache = store.metrics.as_ref().map(|m| {
                crate::metrics::StoreMetricsCache::new(
                    m,
                    &store.actor_path,
                    A::detailed_metrics(),
                )
            });
        }

        #[cfg(feature = "prometheus")]
        store.record_pending_events();

        Ok(store)
    }

    /// Test-only helper that creates a [`Store`] with a default actor path and,
    /// when the `prometheus` feature is enabled, no metrics.
    #[cfg(test)]
    pub fn test_new<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        Self::new_inner(
            name,
            prefix,
            manager,
            StoreSeed {
                key_box,
                initial_state,
                recovery_baseline: None,
            },
            StoreInitOptions {
                write_baseline: false,
                require_atomic: false,
                cache_snapshot: false,
            },
            #[cfg(feature = "prometheus")]
            StoreMetricsConfig::disabled("/test"),
        )
    }

    #[cfg(test)]
    pub fn test_new_with_baseline<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
        recovery_baseline: Option<Arc<A::State>>,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        Self::new_inner(
            name,
            prefix,
            manager,
            StoreSeed {
                key_box,
                initial_state,
                recovery_baseline,
            },
            StoreInitOptions {
                write_baseline: true,
                require_atomic: false,
                cache_snapshot: true,
            },
            #[cfg(feature = "prometheus")]
            StoreMetricsConfig::disabled("/test"),
        )
    }

    /// Test-only constructor without an initial baseline: recovery must
    /// replay events from the supplied baseline.
    #[cfg(test)]
    pub fn test_new_without_baseline<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
        recovery_baseline: Option<Arc<A::State>>,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        Self::new_inner(
            name,
            prefix,
            manager,
            StoreSeed {
                key_box,
                initial_state,
                recovery_baseline,
            },
            StoreInitOptions {
                write_baseline: false,
                require_atomic: false,
                cache_snapshot: true,
            },
            #[cfg(feature = "prometheus")]
            StoreMetricsConfig::disabled("/test"),
        )
    }

    const fn pending_events_since_snapshot(&self) -> u64 {
        self.event_counter.saturating_sub(self.state_counter)
    }

    #[cfg(feature = "prometheus")]
    fn record_command_metrics(
        &mut self,
        start: Instant,
        operation: StoreMetricOperation,
        result: &Result<(), &Error>,
    ) {
        if let Some(cache) = self.metrics_cache.as_mut() {
            let metrics = match self.metrics.as_ref() {
                Some(metrics) => metrics,
                None => return,
            };
            let duration = start.elapsed().as_secs_f64();
            cache.record(metrics, operation, duration, result.is_err());
        }
    }

    #[cfg(feature = "prometheus")]
    fn record_pending_events(&self) {
        // The pending gauge is inherently per-instance: only actors opting
        // in via `detailed_metrics` export it, otherwise per-path series
        // would grow without bound.
        if let Some(cache) = self.metrics_cache.as_ref() {
            let pending = self.pending_events_since_snapshot();
            let count = pending.min(i64::MAX as u64) as i64;
            cache.set_pending(count);
            #[cfg(all(test, feature = "prometheus"))]
            self.pending_metric_updates
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[cfg(test)]
    fn get_metadata(&self) -> Result<Option<StoreMetadata>, Error> {
        let mut crypto = self.open_crypto()?;
        self.get_metadata_with(crypto.as_mut())
    }

    fn get_metadata_with(
        &self,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<Option<StoreMetadata>, Error> {
        let data = match self.metadata.get() {
            Ok(data) => data,
            Err(Error::EntryNotFound { .. }) => return Ok(None),
            Err(err) => return Err(err),
        };

        let record = decode_versioned(&data).map_err(|reason| {
            store_error(StoreOperation::DecodeMetadata, reason)
        })?;
        if !record_size_ok(record.payload.len()) {
            return Err(store_error(
                StoreOperation::DecodeMetadata,
                format!(
                    "metadata payload is too large: {} bytes (limit {})",
                    record.payload.len(),
                    MAX_RECORD_BYTES
                ),
            ));
        }
        if record.version != METADATA_VERSION {
            error!(version = record.version, "Unsupported metadata version");
            return Err(store_error(
                StoreOperation::DecodeMetadata,
                format!("unsupported metadata version {}", record.version),
            ));
        }
        let bytes = self.maybe_decrypt_with(
            record.payload,
            RecordKind::Metadata,
            record.version,
            0,
            crypto,
        )?;

        borsh::from_slice::<StoreMetadata>(&bytes).map_or_else(
            |new_error| {
                borsh::from_slice::<StoreMetadataV1>(&bytes).map_or_else(
                    |_| {
                        error!(error = %new_error, "Can't decode metadata: incompatible format");
                        Err(store_error(
                            StoreOperation::DecodeMetadata,
                            format!(
                                "Metadata format is incompatible: {new_error}"
                            ),
                        ))
                    },
                    |legacy| {
                        Ok(Some(StoreMetadata {
                            next_event_index: legacy.next_event_index,
                            state_counter: legacy.state_counter,
                            purged: false,
                        }))
                    },
                )
            },
            |metadata| Ok(Some(metadata)),
        )
    }

    /// Overwrites the fencing generation with `id`, adopting ownership of
    /// the prefix and returning the previous raw value when one existed.
    /// A missing fence (fresh or pre-fencing database) is created; any
    /// other backend error fails startup loudly.
    fn adopt_fence(
        fence: &mut impl State,
        id: u64,
        require_atomic: bool,
    ) -> Result<Option<Vec<u8>>, Error> {
        let current = match fence.get() {
            Ok(bytes) => Some(bytes),
            Err(Error::EntryNotFound { .. }) => None,
            Err(e) => return Err(e),
        };
        let bytes = id.to_le_bytes();
        if !require_atomic {
            // Low-level synchronous constructor: single-writer opt-in.
            fence.put(&bytes)?;
            return Ok(current);
        }
        if !fence.compare_and_swap(current.as_deref(), &bytes)? {
            return Err(store_error(
                StoreOperation::StoreInit,
                "lost the fence adoption race: another live store owns \
                 this prefix",
            ));
        }
        Ok(current)
    }

    /// Restores a pre-existing fence after an initialization failure that
    /// happened before any baseline/data write.
    ///
    /// The compare-and-swap is conditional on our own adopted generation, so
    /// a concurrent newer owner is never overwritten. A missing previous
    /// fence (fresh prefix) needs no restore and its adoption marker is
    /// harmless to later opens.
    fn restore_fence(
        fence: &mut dyn State,
        previous: Option<&[u8]>,
        adopted: &[u8],
        require_atomic: bool,
    ) -> Result<(), Error> {
        let Some(previous) = previous else {
            return Ok(());
        };
        if !require_atomic {
            fence.put(previous)?;
            return Ok(());
        }
        if !fence.compare_and_swap(Some(adopted), previous)? {
            warn!(
                "Previous fence was superseded by another owner during \
                 failed store initialization; leaving the new fence in place"
            );
        }
        Ok(())
    }

    /// Verifies this instance still owns the prefix.
    ///
    /// Call before every mutating write. A missing fence or a generation
    /// mismatch fails with `operation`: a running store never re-adopts
    /// ownership silently.
    fn check_fence(&self, operation: StoreOperation) -> Result<(), Error> {
        match self.fence.get() {
            Ok(bytes) => {
                let current: u64 = borsh::from_slice(&bytes).map_err(|e| {
                    store_error(operation, format!("fence decode failed: {e}"))
                })?;
                if current != self.fence_id {
                    error!(
                        expected = self.fence_id,
                        found = current,
                        "Store fenced by a newer generation"
                    );
                    return Err(store_error(
                        operation,
                        "store fenced by a newer generation: another live \
                         Store owns this prefix",
                    ));
                }
                Ok(())
            }
            Err(Error::EntryNotFound { .. }) => Err(store_error(
                operation,
                "fence row is missing after startup; refusing to re-adopt \
                 ownership in a running store",
            )),
            Err(e) => Err(e),
        }
    }

    fn open_crypto(&self) -> Result<Option<RecordCrypto>, Error> {
        let Some(key_box) = &self.key_box else {
            return Ok(None);
        };
        let key = key_box.key().map_err(|_| {
            error!("Failed to decrypt encryption key");
            store_error(StoreOperation::DecryptKey, "Can't decrypt key")
        })?;
        if key.len() != 32 {
            error!(
                expected = 32,
                got = key.len(),
                "Invalid encryption key length"
            );
            return Err(store_error(
                StoreOperation::ValidateKeyLength,
                format!(
                    "Invalid key length: expected 32 bytes, got {}",
                    key.len()
                ),
            ));
        }
        let cipher = XChaCha20Poly1305::new_from_slice(key.as_ref())
            .map_err(|e| store_error(StoreOperation::ValidateKeyLength, e))?;
        let capacity = AAD_DOMAIN.len()
            + self.store_name.len()
            + self.batch_prefix.len()
            + 32;
        Ok(Some(RecordCrypto::new(cipher, capacity)))
    }

    fn encode_record<F>(
        &self,
        crypto: Option<&mut RecordCrypto>,
        descriptor: RecordDescriptor<'_>,
        serialize: F,
    ) -> Result<Vec<u8>, Error>
    where
        F: FnOnce(&mut LimitedVecWriter<'_>) -> Result<(), Error>,
    {
        let RecordDescriptor {
            kind,
            version,
            sequence,
            prefix,
            operation,
        } = descriptor;
        let encrypted = crypto.is_some();
        let crypto_head = if encrypted { NONCE_SIZE } else { 0 };
        let tag_len = if encrypted { 16 } else { 0 };
        let fixed = 8usize
            .checked_add(prefix.len())
            .and_then(|value| value.checked_add(crypto_head))
            .ok_or_else(|| {
                store_error(operation, "record metadata exceeds size limit")
            })?;
        let total_limit = MAX_RECORD_BYTES
            .checked_sub(tag_len)
            .ok_or_else(|| store_error(operation, "record limit overflow"))?;
        if fixed > total_limit {
            return Err(store_error(
                operation,
                format!(
                    "record header exceeds maximum size (limit {})",
                    MAX_RECORD_BYTES
                ),
            ));
        }
        let mut buf = Vec::new();
        buf.try_reserve(fixed).map_err(|_| {
            store_error(operation, "failed to reserve record buffer")
        })?;
        buf.resize(fixed, 0);
        {
            let mut writer = LimitedVecWriter {
                buf: &mut buf,
                limit: total_limit,
            };
            serialize(&mut writer)?;
        }
        buf[..4].copy_from_slice(&RECORD_MAGIC);
        buf[4..8].copy_from_slice(&version.to_le_bytes());
        buf[8..8 + prefix.len()].copy_from_slice(prefix);

        if let Some(crypto) = crypto {
            let nonce_start = 8 + prefix.len();
            let mut nonce_bytes = [0u8; NONCE_SIZE];
            fill_random(&mut nonce_bytes).map_err(|e| {
                error!(error = %e, "Failed to generate encryption nonce");
                store_error(StoreOperation::EncryptData, e)
            })?;
            buf[nonce_start..nonce_start + NONCE_SIZE]
                .copy_from_slice(&nonce_bytes);
            let nonce = XNonce::from(nonce_bytes);
            let header = RecordAad {
                store: &self.store_name,
                prefix: &self.batch_prefix,
                kind,
                version,
                sequence,
            };
            let tag = crypto.encrypt(
                header,
                &nonce,
                &mut buf[nonce_start + NONCE_SIZE..],
            )?;
            buf.extend_from_slice(tag.as_slice());
        }
        Ok(buf)
    }

    fn encode_event_bytes(
        &self,
        event: &A::Event,
        sequence: u64,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<Vec<u8>, Error> {
        self.encode_record(
            crypto,
            RecordDescriptor {
                kind: RecordKind::Event,
                version: A::EVENT_VERSION,
                sequence,
                prefix: &[],
                operation: StoreOperation::EncodeEvent,
            },
            |writer| {
                borsh::BorshSerialize::serialize(event, writer).map_err(|e| {
                    error!("Can't encode event: {}", e);
                    store_error(StoreOperation::EncodeEvent, e)
                })
            },
        )
    }

    fn encode_snapshot_bytes(
        &self,
        state: &A::State,
        counter: u64,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<Vec<u8>, Error> {
        let counter_bytes = counter.to_le_bytes();
        self.encode_record(
            crypto,
            RecordDescriptor {
                kind: RecordKind::Snapshot,
                version: A::STATE_VERSION,
                sequence: counter,
                prefix: &counter_bytes,
                operation: StoreOperation::EncodeActor,
            },
            |writer| {
                borsh::BorshSerialize::serialize(&(state, counter), writer)
                    .map_err(|e| {
                        error!("Can't encode state: {}", e);
                        store_error(StoreOperation::EncodeActor, e)
                    })
            },
        )
    }

    fn encode_metadata_bytes(
        &self,
        next_event_index: u64,
        state_counter: u64,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<Vec<u8>, Error> {
        let metadata = StoreMetadata {
            next_event_index,
            state_counter,
            purged: self.metadata_purged,
        };
        self.encode_record(
            crypto,
            RecordDescriptor {
                kind: RecordKind::Metadata,
                version: METADATA_VERSION,
                sequence: 0,
                prefix: &[],
                operation: StoreOperation::EncodeMetadata,
            },
            |writer| {
                borsh::BorshSerialize::serialize(&metadata, writer).map_err(
                    |e| {
                        error!("Can't encode metadata: {}", e);
                        store_error(StoreOperation::EncodeMetadata, e)
                    },
                )
            },
        )
    }

    fn ensure_healthy(&self, operation: StoreOperation) -> Result<(), Error> {
        self.poisoned.as_ref().map_or(Ok(()), |reason| {
            Err(Error::Poisoned {
                operation,
                reason: reason.clone(),
            })
        })
    }

    /// Marks the store unusable and reports both the original and the
    /// compensation failure. A poisoned store refuses every mutation,
    /// including the pre-stop snapshot, so the next recovery sees the real
    /// durable log instead of a partially applied in-memory state.
    fn poison(
        &mut self,
        operation: StoreOperation,
        original: &Error,
        compensation: &Error,
    ) -> Error {
        let reason = format!(
            "compensation failed; original error: {original}; \
             compensation error: {compensation}"
        );
        error!(operation = %operation, reason = %reason, "Poisoning store");
        self.poisoned = Some(reason.clone());
        Error::Poisoned { operation, reason }
    }

    /// Restores the metadata value captured before a sequential write.
    fn restore_metadata(
        &mut self,
        previous: Option<Vec<u8>>,
    ) -> Result<(), Error> {
        match previous {
            Some(bytes) => self.metadata.put(&bytes),
            None => match self.metadata.del() {
                Ok(()) | Err(Error::EntryNotFound { .. }) => Ok(()),
                Err(err) => Err(err),
            },
        }
    }

    fn persist(&mut self, event: &A::Event) -> Result<(), Error> {
        // Never log the event payload: domain events may carry PII or
        // secrets, which must not land in `RUST_LOG=debug` output.
        debug!(
            event_type = std::any::type_name::<A::Event>(),
            "Persisting event"
        );

        self.ensure_healthy(StoreOperation::Persist)?;
        // The atomic batch verifies the fence inside its transaction/lock;
        // only the sequential fallback needs the separate pre-check.
        if self.batch.is_none() {
            self.check_fence(StoreOperation::Persist)?;
        }

        // Compute the high-water mark before writing anything: an overflow
        // must fail without leaving a partial event behind.
        let next_event_number = self.event_counter;
        let next = self.event_counter.checked_add(1).ok_or_else(|| {
            store_error(StoreOperation::Persist, "event counter overflow")
        })?;
        let key = EventKey::new(next_event_number);
        let mut crypto = self.open_crypto()?;
        let bytes =
            self.encode_event_bytes(event, next_event_number, crypto.as_mut())?;
        let metadata_bytes = self.encode_metadata_bytes(
            next,
            self.state_counter,
            crypto.as_mut(),
        )?;

        if let Some(batch) = &self.batch {
            batch
                .write_batch(
                    &self.batch_prefix,
                    &[
                        BatchOp::CheckFence {
                            store: &self.batch_fence,
                            expected: &self.fence_bytes,
                        },
                        BatchOp::PutEvent {
                            collection: &self.batch_events,
                            key: key.as_str(),
                            data: &bytes,
                        },
                        BatchOp::PutState {
                            store: &self.batch_metadata,
                            data: &metadata_bytes,
                        },
                    ],
                )
                .map_err(|e| store_error(StoreOperation::Persist, e))?;
        } else {
            let previous_metadata = match self.metadata.get() {
                Ok(bytes) => Some(bytes),
                Err(Error::EntryNotFound { .. }) => None,
                Err(err) => return Err(err),
            };
            self.events.put(key.as_str(), &bytes)?;
            if let Err(metadata_err) = self.metadata.put(&metadata_bytes) {
                if let Err(rollback_err) = self.events.del(key.as_str()) {
                    return Err(self.poison(
                        StoreOperation::Persist,
                        &metadata_err,
                        &rollback_err,
                    ));
                }
                let restore = self.restore_metadata(previous_metadata);
                if let Err(restore_err) = restore {
                    return Err(self.poison(
                        StoreOperation::Persist,
                        &metadata_err,
                        &restore_err,
                    ));
                }
                return Err(metadata_err);
            }
        }

        self.event_counter = next;
        debug!(
            "Successfully persisted event, event_counter now: {}",
            self.event_counter
        );
        Ok(())
    }

    fn persist_event_state(
        &mut self,
        event: &A::Event,
        state: &A::State,
        snapshot_every: Option<u64>,
    ) -> Result<(), Error> {
        self.ensure_healthy(StoreOperation::Persist)?;

        // Prospective check: after this event, pending would be
        // `pending + 1`. `saturating_add` cannot overflow even with corrupt
        // counters.
        let due = snapshot_every.is_some_and(|every| {
            self.pending_events_since_snapshot().saturating_add(1) >= every
        });
        if !due {
            return self.persist(event);
        }

        let next = self.event_counter.checked_add(1).ok_or_else(|| {
            store_error(StoreOperation::Persist, "event counter overflow")
        })?;

        // Atomic path: event + snapshot + metadata in one all-or-nothing
        // batch. No compensation needed on error: either everything is
        // durable or nothing is, so counters stay untouched.
        if let Some(batch) = &self.batch {
            let mut crypto = self.open_crypto()?;
            let event_bytes = self.encode_event_bytes(
                event,
                self.event_counter,
                crypto.as_mut(),
            )?;
            let snapshot_bytes =
                self.encode_snapshot_bytes(state, next, crypto.as_mut())?;
            let metadata_bytes =
                self.encode_metadata_bytes(next, next, crypto.as_mut())?;
            let key = EventKey::new(self.event_counter);
            batch
                .write_batch(
                    &self.batch_prefix,
                    &[
                        BatchOp::CheckFence {
                            store: &self.batch_fence,
                            expected: &self.fence_bytes,
                        },
                        BatchOp::PutEvent {
                            collection: &self.batch_events,
                            key: key.as_str(),
                            data: &event_bytes,
                        },
                        BatchOp::PutState {
                            store: &self.batch_states,
                            data: &snapshot_bytes,
                        },
                        BatchOp::PutState {
                            store: &self.batch_metadata,
                            data: &metadata_bytes,
                        },
                    ],
                )
                .map_err(|e| store_error(StoreOperation::Persist, e))?;
            self.event_counter = next;
            self.state_counter = next;
            self.cached_snapshot = None;
            // Same guarantee as the sequential path: the batch made
            // the snapshot durable, so covered events can go.
            if A::prune_events_on_snapshot() {
                self.prune_covered_events();
            }
            return Ok(());
        }

        // Sequential fallback with compensation (see below): the event is
        // already durable at this point, so a snapshot failure must remove
        // it again. Otherwise the log would contain an event the actor
        // never applied to its in-memory state (it only calls `set_state`
        // on success).
        let previous_metadata = match self.metadata.get() {
            Ok(bytes) => Some(bytes),
            Err(Error::EntryNotFound { .. }) => None,
            Err(err) => return Err(err),
        };
        self.persist(event)?;
        debug_assert!(self.event_counter > 0);
        let written_index = self.event_counter - 1;

        if let Err(snapshot_err) = self.snapshot(state) {
            error!(error = %snapshot_err, "Snapshot failed during persistence; rolling back event {written_index}");
            let key = EventKey::new(written_index);
            if let Err(rollback_err) = self.events.del(key.as_str()) {
                return Err(self.poison(
                    StoreOperation::Persist,
                    &snapshot_err,
                    &rollback_err,
                ));
            }
            self.event_counter = written_index;
            if let Err(restore_err) = self.restore_metadata(previous_metadata) {
                return Err(self.poison(
                    StoreOperation::Persist,
                    &snapshot_err,
                    &restore_err,
                ));
            }
            return Err(snapshot_err);
        }
        Ok(())
    }

    fn last_event(&self) -> Result<Option<A::Event>, Error> {
        let mut crypto = self.open_crypto()?;
        self.events
            .last()?
            .map(|(key, data)| {
                let sequence = key.parse::<u64>().map_err(|e| {
                    store_error(StoreOperation::ParseEventKey, e)
                })?;
                self.decode_event(data, sequence, crypto.as_mut())
            })
            .transpose()
    }

    /// Splits the version header, decrypts (if configured), and converts
    /// one stored event to the current shape.
    ///
    /// The `[MAGIC | version]` header is stored outside the ciphertext so
    /// decoding routes without the data key; the AAD binds the header
    /// version and the event sequence to the ciphertext.
    fn decode_event(
        &self,
        data: Vec<u8>,
        sequence: u64,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<A::Event, Error> {
        let record = decode_versioned(&data).map_err(|reason| {
            store_error(StoreOperation::DecodeEvent, reason)
        })?;
        if !record_size_ok(record.payload.len()) {
            return Err(store_error(
                StoreOperation::DecodeEvent,
                format!(
                    "event payload is too large: {} bytes (limit {})",
                    record.payload.len(),
                    MAX_RECORD_BYTES
                ),
            ));
        }
        let payload = self.maybe_decrypt_with(
            record.payload,
            RecordKind::Event,
            record.version,
            sequence,
            crypto,
        )?;
        A::upcast_event(record.version, &payload).map_err(|source| {
            error!(version = record.version, "Can't decode event");
            store_error_with_source(
                StoreOperation::DecodeEvent,
                format!("cannot decode event version {}", record.version),
                source,
            )
        })
    }

    /// Splits the version header, decrypts, and converts one stored
    /// snapshot (plus its event counter) to the current shape.
    fn decode_snapshot(
        &self,
        data: Vec<u8>,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<(A::State, u64), Error> {
        let record = decode_versioned(&data).map_err(|reason| {
            store_error(StoreOperation::DecodeState, reason)
        })?;
        if !record_size_ok(record.payload.len()) {
            return Err(store_error(
                StoreOperation::DecodeState,
                format!(
                    "snapshot payload is too large: {} bytes (limit {})",
                    record.payload.len(),
                    MAX_RECORD_BYTES
                ),
            ));
        }
        if record.payload.len() < 8 {
            return Err(store_error(
                StoreOperation::DecodeState,
                "snapshot is missing its coverage counter",
            ));
        }
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&record.payload[..8]);
        let counter = u64::from_le_bytes(raw);
        let payload = self.maybe_decrypt_with(
            &record.payload[8..],
            RecordKind::Snapshot,
            record.version,
            counter,
            crypto,
        )?;
        let (state, embedded_counter) =
            A::upcast_state(record.version, &payload).map_err(|source| {
                error!(version = record.version, "Can't decode snapshot");
                store_error_with_source(
                    StoreOperation::DecodeState,
                    format!(
                        "cannot decode snapshot version {}",
                        record.version
                    ),
                    source,
                )
            })?;
        if embedded_counter != counter {
            return Err(store_error(
                StoreOperation::DecodeState,
                format!(
                    "snapshot coverage mismatch: header says {counter}, \
                     payload says {embedded_counter}"
                ),
            ));
        }
        Ok((state, embedded_counter))
    }

    fn get_state(&self) -> Result<Option<StateSnapshot<A::State>>, Error> {
        let mut crypto = self.open_crypto()?;
        self.get_state_with(crypto.as_mut())
    }

    fn get_state_with(
        &self,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<Option<StateSnapshot<A::State>>, Error> {
        let data = match self.states.get() {
            Ok(data) => data,
            Err(Error::EntryNotFound { .. }) => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };

        let (state, counter) = self.decode_snapshot(data, crypto)?;

        Ok(Some(StateSnapshot {
            state: Arc::new(state),
            counter,
        }))
    }

    fn events(&self, from: u64, to: u64) -> Result<Vec<A::Event>, Error> {
        let mut crypto = self.open_crypto()?;
        self.events_with(from, to, crypto.as_mut())
    }

    fn events_with(
        &self,
        from: u64,
        to: u64,
        mut crypto: Option<&mut RecordCrypto>,
    ) -> Result<Vec<A::Event>, Error> {
        if from > to {
            return Ok(Vec::new());
        }

        let from_key = EventKey::new(from);
        let to_key = EventKey::new(to);
        let expected = (to - from).checked_add(1).ok_or_else(|| {
            store_error(
                StoreOperation::GetEventsRange,
                "event range overflow: [from..=to] too large",
            )
        })? as usize;
        // Bound a single recovery read so a corrupt counter (e.g.
        // metadata.next_event_index = u64::MAX) cannot OOM the actor
        // by reserving gigabytes up front. Grow incrementally instead
        // of `with_capacity(expected)`; gap detection below still
        // reports truncated logs.
        let mut events = Vec::new();
        events.try_reserve(expected.min(1024)).map_err(|_| {
            store_error(
                StoreOperation::GetEventsRange,
                "failed to reserve event buffer",
            )
        })?;

        let iter = self
            .events
            .iter_range(from_key.as_str(), to_key.as_str(), false)
            .map_err(|e| store_error(StoreOperation::GetEventsRange, e))?;

        let mut expected_sequence = from;
        for item in iter {
            let (key, data) = item
                .map_err(|e| store_error(StoreOperation::GetEventsRange, e))?;
            let canonical = EventKey::new(expected_sequence);
            if !canonical.matches(&key) {
                return Err(store_error(
                    StoreOperation::GetEventsRange,
                    format!(
                        "event log sequence mismatch: expected key \
                         '{}' (sequence {expected_sequence}), \
                         found '{key}'",
                        canonical.as_str()
                    ),
                ));
            }
            events.push(self.decode_event(
                data,
                expected_sequence,
                crypto.as_deref_mut(),
            )?);
            expected_sequence =
                expected_sequence.checked_add(1).ok_or_else(|| {
                    store_error(
                        StoreOperation::GetEventsRange,
                        "event sequence overflow while scanning range",
                    )
                })?;
        }

        if events.len() != expected {
            return Err(store_error(
                StoreOperation::GetEventsRange,
                format!(
                    "event log gap detected: expected {} events in \
                     range [{}..={}], found {}",
                    expected,
                    from,
                    to,
                    events.len()
                ),
            ));
        }
        Ok(events)
    }

    fn query_events(&self, from: u64, to: u64) -> Result<Vec<A::Event>, Error> {
        // With pruning on, the prefix below coverage is gone by
        // design, not corruption: start user reads at the snapshot
        // coverage. Without pruning every event is still there, so
        // the strict path stays. The gap check inside `events()`
        // still guards the retained window either way, and replay
        // (which never asks below coverage) keeps the strict path.
        let from = if A::prune_events_on_snapshot() {
            from.max(self.state_counter)
        } else {
            from
        };

        // An inverted or already-exhausted range is empty even when `to`
        // is `u64::MAX`; check the in-memory counters before touching the
        // backend or applying the range-size limit.
        if from > to || from >= self.event_counter {
            return Ok(Vec::new());
        }

        // Bound user-facing range reads: materializing an unbounded range
        // would OOM on large logs. Page with `from`/`to` windows instead.
        // Internal replay (`apply_events`) pages by itself and is exempt.
        const MAX_QUERY_RANGE: u64 = 10_000;
        if to.saturating_sub(from).saturating_add(1) > MAX_QUERY_RANGE {
            return Err(store_error(
                StoreOperation::GetEventsRange,
                format!(
                    "event range [{from}..={to}] exceeds the single-read \
                     limit ({MAX_QUERY_RANGE}); page with smaller windows"
                ),
            ));
        }

        let upper = to.min(self.event_counter.saturating_sub(1));
        self.events(from, upper)
    }

    fn snapshot(&mut self, state: &A::State) -> Result<(), Error> {
        let counter = self.event_counter;
        self.snapshot_with_counter(state, counter)
    }

    fn snapshot_with_counter(
        &mut self,
        state: &A::State,
        next_state_counter: u64,
    ) -> Result<(), Error> {
        debug!("Snapshotting state");
        self.ensure_healthy(StoreOperation::Snapshot)?;
        if self.batch.is_none() {
            self.check_fence(StoreOperation::Snapshot)?;
        }

        let mut crypto = self.open_crypto()?;
        let bytes = self.encode_snapshot_bytes(
            state,
            next_state_counter,
            crypto.as_mut(),
        )?;
        let metadata_bytes = self.encode_metadata_bytes(
            self.event_counter,
            next_state_counter,
            crypto.as_mut(),
        )?;

        if let Some(batch) = &self.batch {
            batch
                .write_batch(
                    &self.batch_prefix,
                    &[
                        BatchOp::CheckFence {
                            store: &self.batch_fence,
                            expected: &self.fence_bytes,
                        },
                        BatchOp::PutState {
                            store: &self.batch_states,
                            data: &bytes,
                        },
                        BatchOp::PutState {
                            store: &self.batch_metadata,
                            data: &metadata_bytes,
                        },
                    ],
                )
                .map_err(|e| store_error(StoreOperation::Snapshot, e))?;
            self.state_counter = next_state_counter;
        } else {
            // Keep the previous snapshot bytes so a later metadata failure
            // can restore them: without this, a durable snapshot newer than
            // the event log would survive the rollback below. A real read
            // error (not absence) aborts here: nothing was written yet, and
            // mistaking it for "no previous snapshot" could delete data in
            // the restore path.
            let prev_bytes = match self.states.get() {
                Ok(bytes) => Some(bytes),
                Err(Error::EntryNotFound { .. }) => None,
                Err(e) => return Err(e),
            };

            self.states.put(&bytes)?;
            let prev_state_counter = self.state_counter;
            self.state_counter = next_state_counter;
            if let Err(metadata_err) = self.metadata.put(&metadata_bytes) {
                self.state_counter = prev_state_counter;
                let restore = match prev_bytes {
                    Some(prev) => self.states.put(&prev),
                    None => self.states.del().or_else(|del_err| {
                        // No previous snapshot existed; absence is fine.
                        match del_err {
                            Error::EntryNotFound { .. } => Ok(()),
                            other => Err(other),
                        }
                    }),
                };
                if let Err(restore_err) = restore {
                    return Err(self.poison(
                        StoreOperation::Snapshot,
                        &metadata_err,
                        &restore_err,
                    ));
                }
                return Err(metadata_err);
            }
        }

        self.cached_snapshot = None;
        // The snapshot (and its coverage in metadata) is durable at
        // this point: covered events can go. Best-effort by design —
        // replay only ever reads above `state_counter`, so a crash
        // mid-prune leaves collectible garbage, never a gap.
        if A::prune_events_on_snapshot() {
            self.prune_covered_events();
        }
        Ok(())
    }

    /// Deletes every event at or below the snapshot coverage
    /// (`[0..state_counter)`). Counters stay monotonic on purpose:
    /// keys are positional in recovery, so reusing them would replay
    /// the wrong events. Failures only warn — leftovers are still
    /// below coverage and the next prune collects them.
    fn prune_covered_events(&mut self) {
        if self.state_counter == 0 {
            return;
        }
        let start = EventKey::new(0);
        let end = EventKey::new(self.state_counter - 1);
        if let Some(batch) = &self.batch {
            if let Err(e) = batch.write_batch(
                &self.batch_prefix,
                &[
                    BatchOp::CheckFence {
                        store: &self.batch_fence,
                        expected: &self.fence_bytes,
                    },
                    BatchOp::DeleteEventRange {
                        collection: &self.batch_events,
                        start: start.as_str(),
                        end: end.as_str(),
                    },
                ],
            ) {
                warn!(
                    error = %e,
                    covered_through = self.state_counter - 1,
                    "Event prune failed after snapshot; leftovers will be \
                     retried on the next snapshot"
                );
            }
            return;
        }
        if let Err(e) = self.check_fence(StoreOperation::Delete) {
            warn!(error = %e, "Event prune skipped: fencing check failed");
            return;
        }
        if let Err(e) = self.events.del_range(start.as_str(), end.as_str()) {
            warn!(
                error = %e,
                covered_through = self.state_counter - 1,
                "Event prune failed after snapshot; leftovers will be \
                 retried on the next snapshot"
            );
        }
    }

    fn recover(&mut self) -> Result<Option<Arc<A::State>>, Error> {
        debug!("Starting recovery process");

        let snapshot = match self.cached_snapshot.take() {
            Some(snapshot) => Some(snapshot),
            None => self.get_state()?,
        };
        if let Some(snapshot) = snapshot {
            return self
                .recover_from_snapshot(snapshot.state, snapshot.counter);
        }

        debug!("No previous state found");

        if let Some((key, ..)) = self.events.last()? {
            return self.recover_from_initial_events(&key);
        }

        debug!("No previous state and no events found, starting fresh");
        Ok(None)
    }

    /// Replays events in `[from..=to]`, folding them over `state`.
    ///
    /// Shared by recovery and pre-stop paths so replay semantics cannot
    /// diverge. Events stream in bounded windows instead of materializing
    /// the whole range at once, so replaying a huge log (e.g.
    /// `snapshot_every=None`) bounds peak memory to one window of
    /// decrypted events.
    fn apply_events(
        &self,
        from: u64,
        to: u64,
        state: Arc<A::State>,
        operation: StoreOperation,
    ) -> Result<Arc<A::State>, Error> {
        const REPLAY_WINDOW: u64 = 1024;

        let mut crypto = self.open_crypto()?;
        let mut state = state;
        let mut cursor = from;
        while cursor <= to {
            let end = to.min(cursor.saturating_add(REPLAY_WINDOW - 1));
            let events = self.events_with(cursor, end, crypto.as_mut())?;
            for (i, event) in events.iter().enumerate() {
                debug!("Applying event {} of {}", i + 1, events.len());
                state = A::apply(state, event).map_err(|e| {
                    store_error_with_source(operation, format!("{:?}", e), e)
                })?;
            }
            if end == to {
                break;
            }
            cursor = end + 1;
        }
        Ok(state)
    }

    fn recover_from_snapshot(
        &mut self,
        state: Arc<A::State>,
        counter: u64,
    ) -> Result<Option<Arc<A::State>>, Error> {
        self.state_counter = counter;
        debug!("Recovered state with counter: {}", counter);

        let last_event_counter = self
            .events
            .last()?
            .map(|(key, _)| {
                key.parse::<u64>()
                    .map_err(|e| store_error(StoreOperation::ParseEventKey, e))
                    .and_then(|n| {
                        n.checked_add(1).ok_or_else(|| {
                            store_error(
                                StoreOperation::ParseEventKey,
                                "event key overflow",
                            )
                        })
                    })
            })
            .transpose()?
            .unwrap_or(0);

        // `Store::new` already reconciled metadata and the last key; only
        // advance for a stale metadata row (event durable, high-water not).
        // Never fall below the snapshot coverage: events must be appended
        // after the covered range, or they would never be replayed.
        self.event_counter =
            self.event_counter.max(last_event_counter).max(counter);

        debug!(
            "Recovery state: event_counter={}, state_counter={}",
            self.event_counter, self.state_counter
        );

        // The decoded snapshot may carry placeholder runtime fields; repair
        // them even when no replay is needed, and do it exactly once.
        let mut state = A::restore_runtime(state, &self.initial_state);
        if self.event_counter > self.state_counter {
            warn!(
                event_counter = self.event_counter,
                state_counter = self.state_counter,
                "State mismatch detected, replaying events"
            );
            debug!(
                "Applying events from {} to {}",
                self.state_counter,
                self.event_counter - 1
            );
            state = self.apply_events(
                self.state_counter,
                self.event_counter - 1,
                state,
                StoreOperation::ApplyEvent,
            )?;

            debug!("Updating snapshot after applying events");
            if let Err(e) = self.snapshot(state.as_ref()) {
                warn!(
                    error = %e,
                    "Snapshot failed after recovery; state is \
                     reconstructed in memory"
                );
            }
            debug!(
                "Recovery completed. Final event_counter: {}",
                self.event_counter
            );
        } else {
            debug!("State is up to date, no events to apply");
        }

        Ok(Some(state))
    }

    fn recover_from_initial_events(
        &mut self,
        last_key: &str,
    ) -> Result<Option<Arc<A::State>>, Error> {
        debug!("No snapshot but events found - replaying from beginning");

        let last_event = last_key
            .parse::<u64>()
            .map_err(|e| store_error(StoreOperation::ParseEventKey, e))?
            .checked_add(1)
            .ok_or_else(|| {
                store_error(StoreOperation::ParseEventKey, "event key overflow")
            })?;
        self.event_counter = self.event_counter.max(last_event);
        self.state_counter = 0;

        debug!(
            "Using provided baseline and applying {} events",
            self.event_counter
        );

        let mut state = self.recovery_baseline.clone().ok_or_else(|| {
            store_error(
                StoreOperation::Recover,
                "event log has events but no snapshot or baseline; \
                 persist a snapshot or override recovery_baseline()",
            )
        })?;

        debug!("Replaying events from the beginning");
        state = self.apply_events(
            0,
            self.event_counter - 1,
            state,
            StoreOperation::ApplyEvent,
        )?;

        debug!("Creating snapshot after replaying events");
        if let Err(e) = self.snapshot(state.as_ref()) {
            warn!(
                error = %e,
                "Snapshot failed after recovery; state is reconstructed \
                 in memory"
            );
        }

        debug!(
            "Recovery completed. Final event_counter: {}",
            self.event_counter
        );

        Ok(Some(state))
    }

    fn snapshot_if_needed(&mut self) -> Result<(), Error> {
        self.snapshot_if_needed_inner(None)
    }

    fn snapshot_if_needed_with(
        &mut self,
        state: Arc<A::State>,
    ) -> Result<(), Error> {
        self.snapshot_if_needed_inner(Some(state))
    }

    fn snapshot_if_needed_inner(
        &mut self,
        provided_state: Option<Arc<A::State>>,
    ) -> Result<(), Error> {
        self.ensure_healthy(StoreOperation::Snapshot)?;
        if self.event_counter == 0 || self.event_counter <= self.state_counter {
            return Ok(());
        }

        #[cfg(feature = "prometheus")]
        let start = Instant::now();

        let state = if let Some(state) = provided_state {
            state
        } else {
            let mut state = self
                .get_state()?
                .map(|s| s.state)
                .unwrap_or_else(|| Arc::clone(&self.initial_state));

            // Same placeholder hazard as boot recovery: replay onto live
            // runtime fields, or the snapshot then written bakes it in.
            state = A::restore_runtime(state, &self.initial_state);
            self.apply_events(
                self.state_counter,
                self.event_counter - 1,
                state,
                StoreOperation::ApplyEventOnStop,
            )?
        };

        let result = self.snapshot(state.as_ref());
        #[cfg(feature = "prometheus")]
        {
            self.record_command_metrics(
                start,
                StoreMetricOperation::Snapshot,
                &result.as_ref().map(|_| ()),
            );
            self.record_pending_events();
        }
        result
    }

    /// Deletes all events, snapshots, and metadata, resets all counters to
    /// zero, and writes a fresh coverage-0 baseline so the reset prefix stays
    /// recoverable.
    ///
    /// This is irreversible: there is no confirmation and no backup. Only
    /// purge a prefix that is really abandoned. Purging a prefix still
    /// owned by another live `Store` is refused (fencing).
    pub fn purge(&mut self) -> Result<(), Error> {
        self.ensure_healthy(StoreOperation::Purge)?;
        if let Some(batch) = &self.batch {
            batch
                .write_batch(
                    &self.batch_prefix,
                    &[
                        BatchOp::CheckFence {
                            store: &self.batch_fence,
                            expected: &self.fence_bytes,
                        },
                        BatchOp::PurgeEvents {
                            collection: &self.batch_events,
                        },
                        BatchOp::DeleteState {
                            store: &self.batch_states,
                        },
                        BatchOp::DeleteState {
                            store: &self.batch_metadata,
                        },
                    ],
                )
                .map_err(|e| store_error(StoreOperation::Purge, e))?;
        } else {
            self.check_fence(StoreOperation::Purge)?;
            // No atomic writer: a failure between the three deletes leaves a
            // partial wipe, so poison the store and refuse further writes.
            let result = (|| -> Result<(), Error> {
                self.events.purge()?;
                self.states.purge()?;
                self.metadata.purge()?;
                Ok(())
            })();
            if let Err(err) = result {
                let reason =
                    format!("purge failed without atomic backend: {err}");
                self.poisoned = Some(reason);
                return Err(err);
            }
        }
        self.event_counter = 0;
        self.state_counter = 0;
        // Keep the reset prefix recoverable: without a coverage-0 baseline,
        // persisting events before the next snapshot would leave a log that
        // `recover_from_initial_events` must reject (no baseline to replay
        // onto). The baseline is internal state, not user data.
        let baseline = Arc::clone(&self.initial_state);
        self.metadata_purged = true;
        if let Err(err) = self.snapshot_with_counter(baseline.as_ref(), 0) {
            let reason = format!(
                "purge reset the data but failed to persist the coverage-0 \
                 baseline: {err}"
            );
            self.poisoned = Some(reason.clone());
            return Err(Error::Poisoned {
                operation: StoreOperation::Purge,
                reason,
            });
        }
        // Persisted metadata now carries `purged = true`; keep the live
        // instance from writing that marker into later non-purge snapshots
        // if it continues operating before reopening.
        self.metadata_purged = false;
        Ok(())
    }

    fn maybe_decrypt_with<'a>(
        &self,
        data: &'a [u8],
        kind: RecordKind,
        version: u32,
        sequence: u64,
        crypto: Option<&mut RecordCrypto>,
    ) -> Result<Cow<'a, [u8]>, Error> {
        let Some(crypto) = crypto else {
            return Ok(Cow::Borrowed(data));
        };
        let header = RecordAad {
            store: &self.store_name,
            prefix: &self.batch_prefix,
            kind,
            version,
            sequence,
        };
        crypto.decrypt(header, data).map(Cow::Owned)
    }
}

impl<A> Drop for StoreEngine<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn drop(&mut self) {
        let Some(on_stop) = self.on_stop.take() else {
            return;
        };
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_stop)) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                error!(error = %error, "Store manager stop failed during drop");
            }
            Err(_) => {
                error!("Store manager stop panicked during drop");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Store actor
// ---------------------------------------------------------------------------

/// Internal child actor that serializes persistence through a blocking worker.
pub struct Store<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    worker: Arc<StoreWorker<A>>,
}

impl<A> ave_actors_actor::NotPersistentActor for Store<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
}

impl<A> Store<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn from_engine(engine: StoreEngine<A>) -> Self {
        Self {
            worker: StoreWorker::from_engine(engine),
        }
    }

    /// Low-level synchronous single-writer constructor.
    ///
    /// Actor commands are still offloaded. [`PersistentActor::start_store`]
    /// uses the asynchronous constructor below so backend initialization never
    /// stalls an async runtime worker.
    pub fn new<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
        #[cfg(feature = "prometheus")] metrics: StoreMetricsConfig,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        StoreEngine::new(
            name,
            prefix,
            manager,
            key_box,
            initial_state,
            #[cfg(feature = "prometheus")]
            metrics,
        )
        .map(Self::from_engine)
    }

    /// Synchronous concurrent-store constructor with an explicit baseline.
    pub fn new_with_baseline<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        key_box: Option<EncryptedKey>,
        initial_state: Arc<A::State>,
        recovery_baseline: Option<Arc<A::State>>,
        #[cfg(feature = "prometheus")] metrics: StoreMetricsConfig,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        StoreEngine::new_with_baseline(
            name,
            prefix,
            manager,
            key_box,
            initial_state,
            recovery_baseline,
            #[cfg(feature = "prometheus")]
            metrics,
        )
        .map(Self::from_engine)
    }

    /// Initializes the complete engine on a blocking thread and awaits it.
    async fn start_with_baseline<C, S>(
        name: &str,
        prefix: &str,
        manager: impl DbManager<C, S> + 'static,
        seed: StoreSeed<A>,
        spawner: Arc<ave_actors_actor::SpawnedTasks>,
        #[cfg(feature = "prometheus")] metrics: StoreMetricsConfig,
    ) -> Result<Self, Error>
    where
        C: Collection + 'static,
        S: State + 'static,
    {
        let name = name.to_owned();
        let prefix = prefix.to_owned();
        let StoreSeed {
            key_box,
            initial_state,
            recovery_baseline,
        } = seed;
        let worker = StoreWorker::start(spawner, move || {
            StoreEngine::new_with_baseline(
                &name,
                &prefix,
                manager,
                key_box,
                initial_state,
                recovery_baseline,
                #[cfg(feature = "prometheus")]
                metrics,
            )
        })
        .await?;
        Ok(Self { worker })
    }

    #[cfg(test)]
    fn test_from_engine(engine: StoreEngine<A>) -> Self {
        Self::from_engine(engine)
    }
}

impl<A> Drop for Store<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn drop(&mut self) {
        self.worker.initiate_close();
    }
}

// ---------------------------------------------------------------------------
// StoreCommand
// ---------------------------------------------------------------------------

/// Commands processed by the internal [`Store`] actor.
pub enum StoreCommand<A: PersistentActor>
where
    A::Event: BorshSerialize + BorshDeserialize,
{
    /// Persist an event and snapshot the supplied state if required.
    Persist {
        /// Event to append to the event log.
        event: Arc<A::Event>,
        /// Current actor state, used when a snapshot is triggered.
        state: Arc<A::State>,
        /// Snapshot cadence: after every `n` persisted events since the
        /// last snapshot, the store snapshots automatically.
        snapshot_every: Option<u64>,
    },
    /// Snapshot the supplied state immediately.
    Snapshot(Arc<A::State>),
    /// Return the most recently persisted event.
    LastEvent,
    /// Return the next free event index.
    NextEventNumber,
    /// Return all events from the supplied event index to the end of the log.
    LastEventsFrom(u64),
    /// Return all events within the inclusive `[from, to]` range.
    GetEvents { from: u64, to: u64 },
    /// Recover the current actor state from snapshots and events.
    Recover,
    /// Delete all events, snapshots, and metadata for this actor.
    Purge,
    /// Snapshot pending events using the supplied live actor state instead of
    /// replaying the event log. A no-op when no events are pending.
    SnapshotIfNeeded(Arc<A::State>),
}

impl<A: PersistentActor> Clone for StoreCommand<A>
where
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn clone(&self) -> Self {
        match self {
            Self::Persist {
                event,
                state,
                snapshot_every,
            } => Self::Persist {
                event: Arc::clone(event),
                state: Arc::clone(state),
                snapshot_every: *snapshot_every,
            },
            Self::Snapshot(s) => Self::Snapshot(Arc::clone(s)),
            Self::LastEvent => Self::LastEvent,
            Self::NextEventNumber => Self::NextEventNumber,
            Self::LastEventsFrom(n) => Self::LastEventsFrom(*n),
            Self::GetEvents { from, to } => Self::GetEvents {
                from: *from,
                to: *to,
            },
            Self::Recover => Self::Recover,
            Self::Purge => Self::Purge,
            Self::SnapshotIfNeeded(state) => {
                Self::SnapshotIfNeeded(Arc::clone(state))
            }
        }
    }
}

impl<A: PersistentActor> Message for StoreCommand<A> where
    A::Event: Event + BorshSerialize + BorshDeserialize
{
}

// ---------------------------------------------------------------------------
// StoreResponse
// ---------------------------------------------------------------------------

/// Responses returned by the [`Store`] actor.
#[derive(Debug, Clone)]
pub enum StoreResponse<A: PersistentActor>
where
    A::Event: BorshSerialize + BorshDeserialize,
    A::State: BorshSerialize + BorshDeserialize,
{
    /// Command completed without a payload.
    None,
    /// An event was persisted successfully.
    Persisted,
    /// A snapshot was stored successfully.
    Snapshotted,
    /// Recovered actor state, or `None` when no persisted state exists.
    State(Option<Arc<A::State>>),
    /// Most recently persisted event, or `None` when the log is empty.
    LastEvent(Option<A::Event>),
    /// Next free event index.
    NextEventNumber(u64),
    /// Event payloads returned by a range query.
    Events(Vec<A::Event>),
}

impl<A: PersistentActor> Response for StoreResponse<A>
where
    A::Event: BorshSerialize + BorshDeserialize,
    A::State: BorshSerialize + BorshDeserialize,
{
}

// ---------------------------------------------------------------------------
// Actor / Handler
// ---------------------------------------------------------------------------

#[async_trait]
impl<A> Actor for Store<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    type Message = StoreCommand<A>;
    type Response = StoreResponse<A>;
    type Event = ();
    type SinkEvent = ();
    type ChildError = ActorError;
    type ChildFault = ActorError;

    fn get_span(
        id: &str,
        _parent_span: Option<tracing::Span>,
    ) -> tracing::Span {
        info_span!("Store", id = %id)
    }

    async fn pre_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        self.worker.set_spawner(ctx.spawned_tasks());
        Ok(())
    }

    async fn pre_stop(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), ActorError> {
        let snapshot = self.worker.snapshot_if_needed().await.map(|_| ());
        // Shutdown is mandatory even when the final snapshot fails: all
        // accepted I/O must drain and backend handles must be released.
        let shutdown = self.worker.shutdown().await;
        match (snapshot, shutdown) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }
}

impl<A> StoreEngine<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    fn execute(
        &mut self,
        msg: StoreCommand<A>,
    ) -> Result<StoreResponse<A>, ActorError> {
        match msg {
            StoreCommand::Persist {
                event,
                state,
                snapshot_every,
            } => {
                if snapshot_every == Some(0) {
                    return Err(actor_store_error(
                        StoreOperation::Persist,
                        Error::InvalidConfiguration {
                            component: "actor persistence".to_owned(),
                            reason: "snapshot_every cannot be Some(0)"
                                .to_owned(),
                        },
                    ));
                }
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let combined = self.persist_event_state(
                    event.as_ref(),
                    state.as_ref(),
                    snapshot_every,
                );

                #[cfg(feature = "prometheus")]
                {
                    self.record_command_metrics(
                        start,
                        StoreMetricOperation::Persist,
                        &combined.as_ref().map(|_| ()),
                    );
                    self.record_pending_events();
                }

                combined.map_err(|e| {
                    actor_store_error_from(StoreOperation::Persist, &e)
                })?;

                debug!(
                    event_type = std::any::type_name::<A::Event>(),
                    "Persisted full event"
                );
                Ok(StoreResponse::Persisted)
            }
            StoreCommand::Snapshot(state) => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let result = self.snapshot(state.as_ref());
                #[cfg(feature = "prometheus")]
                {
                    self.record_command_metrics(
                        start,
                        StoreMetricOperation::Snapshot,
                        &result.as_ref().map(|_| ()),
                    );
                    self.record_pending_events();
                }
                result.map_err(|e| {
                    actor_store_error_from(StoreOperation::Snapshot, &e)
                })?;
                debug!("Snapshotted state");
                Ok(StoreResponse::Snapshotted)
            }
            StoreCommand::Recover => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let result = self.recover();
                #[cfg(feature = "prometheus")]
                {
                    self.record_command_metrics(
                        start,
                        StoreMetricOperation::Recover,
                        &result.as_ref().map(|_| ()),
                    );
                    self.record_pending_events();
                }
                let state = result.map_err(|e| {
                    actor_store_error_from(StoreOperation::Recover, &e)
                })?;
                debug!("Recovered state");
                Ok(StoreResponse::State(state))
            }
            StoreCommand::GetEvents { from, to } => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let result = self.query_events(from, to);
                #[cfg(feature = "prometheus")]
                self.record_command_metrics(
                    start,
                    StoreMetricOperation::GetEventsRange,
                    &result.as_ref().map(|_| ()),
                );
                let events = result.map_err(|e| {
                    actor_store_error_from(StoreOperation::GetEventsRange, &e)
                })?;
                Ok(StoreResponse::Events(events))
            }
            StoreCommand::LastEvent => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let result = self.last_event();
                #[cfg(feature = "prometheus")]
                self.record_command_metrics(
                    start,
                    StoreMetricOperation::LastEvent,
                    &result.as_ref().map(|_| ()),
                );
                let event = result.map_err(|e| {
                    actor_store_error_from(StoreOperation::LastEvent, &e)
                })?;
                debug!(
                    event_type = std::any::type_name::<A::Event>(),
                    "Last event fetched"
                );
                Ok(StoreResponse::LastEvent(event))
            }
            StoreCommand::Purge => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let result = self.purge();
                #[cfg(feature = "prometheus")]
                {
                    self.record_command_metrics(
                        start,
                        StoreMetricOperation::Purge,
                        &result.as_ref().map(|_| ()),
                    );
                    self.record_pending_events();
                }
                result.map_err(|e| {
                    actor_store_error_from(StoreOperation::Purge, &e)
                })?;
                debug!("Purged store");
                Ok(StoreResponse::None)
            }
            StoreCommand::SnapshotIfNeeded(state) => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let result = self.snapshot_if_needed_with(state);
                #[cfg(feature = "prometheus")]
                self.record_command_metrics(
                    start,
                    StoreMetricOperation::Snapshot,
                    &result.as_ref().map(|_| ()),
                );
                result.map_err(|e| {
                    actor_store_error_from(StoreOperation::Snapshot, &e)
                })?;
                Ok(StoreResponse::None)
            }
            StoreCommand::NextEventNumber => {
                Ok(StoreResponse::NextEventNumber(self.event_counter))
            }
            StoreCommand::LastEventsFrom(from) => {
                #[cfg(feature = "prometheus")]
                let start = Instant::now();
                let to = self.event_counter.saturating_sub(1);
                // query_events (not events) so that an empty or event-less
                // store yields an empty list instead of a gap error,
                // consistent with GetEvents.
                let result = self.query_events(from, to);
                #[cfg(feature = "prometheus")]
                self.record_command_metrics(
                    start,
                    StoreMetricOperation::GetLatestEvents,
                    &result.as_ref().map(|_| ()),
                );
                let events = result.map_err(|e| {
                    actor_store_error_from(StoreOperation::GetLatestEvents, &e)
                })?;
                Ok(StoreResponse::Events(events))
            }
        }
    }
}

#[async_trait]
impl<A> Handler<Self> for Store<A>
where
    A: PersistentActor,
    A::Event: BorshSerialize + BorshDeserialize,
{
    async fn handle_message(
        &mut self,
        _sender: ActorPath,
        msg: StoreCommand<A>,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<StoreResponse<A>, ActorError> {
        self.worker.submit(msg).await
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::PurgeScope;
    use crate::memory::{MemoryManager, MemoryStore};
    use ave_actors_actor::{ActorSystem, Error as ActorError};
    use serde::{Deserialize, Serialize};
    use test_log::test;
    use tokio_util::sync::CancellationToken;
    use tracing::info_span;

    #[test]
    fn test_store_name_and_prefix_reject_overlong_values() {
        let long_name = "a".repeat(201);
        assert!(matches!(
            validate_store_name(&long_name),
            Err(Error::InvalidConfiguration { .. })
        ));
        assert!(validate_store_name(&"a".repeat(200)).is_ok());

        let long_prefix = "b".repeat(201);
        assert!(matches!(
            validate_store_prefix(&long_prefix),
            Err(Error::InvalidConfiguration { .. })
        ));
        assert!(validate_store_prefix(&"b".repeat(200)).is_ok());
    }

    #[derive(
        Debug,
        Clone,
        Serialize,
        Deserialize,
        BorshSerialize,
        BorshDeserialize,
        Default,
    )]
    pub(crate) struct CounterState {
        pub(crate) value: i32,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub(crate) enum CounterMessage {
        Add(i32),
        Get,
    }

    impl Message for CounterMessage {}

    #[derive(
        Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
    )]
    pub(crate) struct CounterEvent(pub(crate) i32);

    impl Event for CounterEvent {}

    #[derive(Debug, Clone, PartialEq)]
    pub(crate) enum CounterResponse {
        Value(i32),
        None,
    }

    impl Response for CounterResponse {}

    #[derive(Debug)]
    pub(crate) struct CounterActor {
        state: Arc<CounterState>,
    }

    #[async_trait]
    impl Actor for CounterActor {
        type Message = CounterMessage;
        type Event = CounterEvent;
        type SinkEvent = Self::Event;
        type Response = CounterResponse;
        type ChildError = ActorError;
        type ChildFault = ActorError;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("CounterActor", id = %id)
        }

        fn detailed_metrics() -> bool {
            // Exercise the opt-in per-actor pending gauge in metrics tests.
            true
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
            state: Arc<CounterState>,
            event: &CounterEvent,
        ) -> Result<Arc<CounterState>, ActorError> {
            let mut state = Arc::clone(&state);
            let inner = Arc::make_mut(&mut state);
            inner.value += event.0;
            Ok(state)
        }

        fn state(&self) -> Arc<CounterState> {
            Arc::clone(&self.state)
        }

        fn set_state(&mut self, state: Arc<CounterState>) {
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
                    self.persist(CounterEvent(v), ctx).await?;
                    Ok(CounterResponse::None)
                }
                CounterMessage::Get => {
                    Ok(CounterResponse::Value(self.state.value))
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // Actor with automatic snapshots every 2 events
    // ------------------------------------------------------------------

    #[derive(Debug)]
    struct SnapshotCounterActor {
        state: Arc<CounterState>,
    }

    #[async_trait]
    impl Actor for SnapshotCounterActor {
        type Message = CounterMessage;
        type Event = CounterEvent;
        type SinkEvent = Self::Event;
        type Response = CounterResponse;
        type ChildError = ActorError;
        type ChildFault = ActorError;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("SnapshotCounterActor", id = %id)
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
    impl PersistentActor for SnapshotCounterActor {
        type InitParams = ();
        type State = CounterState;

        fn create_initial(_: ()) -> Self {
            Self {
                state: Arc::new(CounterState::default()),
            }
        }

        fn snapshot_every() -> Option<u64> {
            Some(2)
        }

        fn apply(
            state: Arc<CounterState>,
            event: &CounterEvent,
        ) -> Result<Arc<CounterState>, ActorError> {
            let mut state = Arc::clone(&state);
            let inner = Arc::make_mut(&mut state);
            inner.value += event.0;
            Ok(state)
        }

        fn state(&self) -> Arc<CounterState> {
            Arc::clone(&self.state)
        }

        fn set_state(&mut self, state: Arc<CounterState>) {
            self.state = state;
        }
    }

    #[async_trait]
    impl Handler<Self> for SnapshotCounterActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            msg: CounterMessage,
            ctx: &mut ActorContext<Self>,
        ) -> Result<CounterResponse, ActorError> {
            match msg {
                CounterMessage::Add(v) => {
                    self.persist(CounterEvent(v), ctx).await?;
                    Ok(CounterResponse::None)
                }
                CounterMessage::Get => {
                    Ok(CounterResponse::Value(self.state.value))
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // Test: persistence with automatic snapshots
    // ------------------------------------------------------------------

    #[test(tokio::test)]
    async fn test_cow_persistence_with_snapshots() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        system.add_helper("db", MemoryManager::default());

        let actor_ref = system
            .create_root_actor("counter", SnapshotCounterActor::initial(()))
            .await
            .unwrap();

        actor_ref.ask(CounterMessage::Add(3)).await.unwrap();
        actor_ref.ask(CounterMessage::Add(7)).await.unwrap();
        actor_ref.ask(CounterMessage::Add(2)).await.unwrap();

        let value = actor_ref.ask(CounterMessage::Get).await.unwrap();
        assert_eq!(value, CounterResponse::Value(12));

        actor_ref.ask_stop().await.unwrap();

        // Recreate and verify recovery (events + snapshots)
        let actor_ref = system
            .create_root_actor("counter", SnapshotCounterActor::initial(()))
            .await
            .unwrap();

        let value = actor_ref.ask(CounterMessage::Get).await.unwrap();
        assert_eq!(value, CounterResponse::Value(12));

        actor_ref.ask_stop().await.unwrap();
    }

    // ------------------------------------------------------------------
    // Test: Store direct operations
    // ------------------------------------------------------------------

    #[test]
    fn test_counter_actor_apply() {
        let s = Arc::new(CounterState { value: 5 });
        let e = CounterEvent(3);
        let new_s = CounterActor::apply(s, &e).unwrap();
        assert_eq!(new_s.value, 8);
    }

    #[test]
    fn test_cow_store_events_range() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(5)).unwrap();
        store.persist(&CounterEvent(3)).unwrap();

        let events = store.events(1, 1).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, 3);
    }

    #[test]
    fn test_cow_store_recovery_unit() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(5)).unwrap();
        store
            .snapshot(&Arc::new(CounterState { value: 5 }))
            .unwrap();
        store.persist(&CounterEvent(3)).unwrap();

        let recovered = store.recover().unwrap();
        assert_eq!(recovered.unwrap().value, 8);
    }

    #[test(tokio::test)]
    async fn test_cow_store_direct_commands() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        let store_ref = system
            .create_root_actor("store", Store::test_from_engine(store))
            .await
            .unwrap();

        store_ref
            .tell(StoreCommand::Persist {
                event: Arc::new(CounterEvent(5)),
                state: Arc::new(CounterState { value: 0 }),
                snapshot_every: None,
            })
            .await
            .unwrap();
        store_ref
            .tell(StoreCommand::Snapshot(Arc::new(CounterState { value: 5 })))
            .await
            .unwrap();
        store_ref
            .tell(StoreCommand::Persist {
                event: Arc::new(CounterEvent(3)),
                state: Arc::new(CounterState { value: 0 }),
                snapshot_every: None,
            })
            .await
            .unwrap();

        let response = store_ref.ask(StoreCommand::Recover).await.unwrap();
        if let StoreResponse::State(Some(state)) = response {
            assert_eq!(state.value, 8);
        } else {
            panic!("Expected recovered state");
        }

        let response = store_ref.ask(StoreCommand::LastEvent).await.unwrap();
        if let StoreResponse::LastEvent(Some(event)) = response {
            assert_eq!(event.0, 3);
        } else {
            panic!("Expected last event");
        }

        let response = store_ref
            .ask(StoreCommand::GetEvents { from: 0, to: 1 })
            .await
            .unwrap();
        if let StoreResponse::Events(events) = response {
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].0, 5);
            assert_eq!(events[1].0, 3);
        } else {
            panic!("Expected events");
        }
    }

    #[test(tokio::test)]
    async fn test_persist_rejects_snapshot_every_zero() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();
        let store_ref = system
            .create_root_actor("store", Store::test_from_engine(store))
            .await
            .unwrap();

        let result = store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(CounterEvent(1)),
                state: Arc::new(CounterState { value: 1 }),
                snapshot_every: Some(0),
            })
            .await;
        assert!(
            result.is_err(),
            "snapshot_every Some(0) must be rejected, got \
             {result:?}"
        );
    }

    #[test(tokio::test)]
    async fn test_persist_rolls_back_event_when_snapshot_fails() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        // Events work but every snapshot write fails.
        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            FailingStateManager,
            None,
            initial,
        )
        .unwrap();
        let store_ref = system
            .create_root_actor("store", Store::test_from_engine(store))
            .await
            .unwrap();

        let result = store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(CounterEvent(1)),
                state: Arc::new(CounterState { value: 1 }),
                snapshot_every: Some(1),
            })
            .await;
        assert!(result.is_err(), "snapshot failure must fail persist");

        // The appended event must be compensated: no event left behind,
        // counters back at zero, recovery finds nothing.
        let response =
            store_ref.ask(StoreCommand::NextEventNumber).await.unwrap();
        assert!(matches!(response, StoreResponse::NextEventNumber(0)));
        let response = store_ref
            .ask(StoreCommand::GetEvents { from: 0, to: 10 })
            .await
            .unwrap();
        assert!(
            matches!(response, StoreResponse::Events(events) if events.is_empty())
        );
        let response = store_ref.ask(StoreCommand::Recover).await.unwrap();
        assert!(matches!(response, StoreResponse::State(None)));
    }

    #[test(tokio::test)]
    async fn test_persist_rolls_back_event_when_metadata_fails() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        // Snapshot bytes succeed but metadata writes fail: exercises both
        // the snapshot-bytes restore and the event rollback.
        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MetadataFailManager::default(),
            None,
            initial,
        )
        .unwrap();
        let store_ref = system
            .create_root_actor("store", Store::test_from_engine(store))
            .await
            .unwrap();

        let result = store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(CounterEvent(1)),
                state: Arc::new(CounterState { value: 1 }),
                snapshot_every: Some(1),
            })
            .await;
        assert!(result.is_err(), "metadata failure must fail persist");

        let response =
            store_ref.ask(StoreCommand::NextEventNumber).await.unwrap();
        assert!(matches!(response, StoreResponse::NextEventNumber(0)));
        let response = store_ref.ask(StoreCommand::Recover).await.unwrap();
        assert!(matches!(response, StoreResponse::State(None)));
    }

    // ------------------------------------------------------------------
    // Mock backend whose atomic batch always fails, used to verify the
    // batch path leaves no residue and keeps counters untouched.
    // ------------------------------------------------------------------

    #[derive(Clone)]
    struct FailingBatchWriter;

    impl BatchWrite for FailingBatchWriter {
        fn write_batch(
            &self,
            _prefix: &str,
            _ops: &[BatchOp<'_>],
        ) -> Result<(), Error> {
            Err(Error::Store {
                operation: StoreOperation::ExecuteBatch,
                reason: "injected batch failure".to_owned(),
                source: None,
                code: None,
            })
        }
    }

    #[derive(Default, Clone)]
    struct FailingBatchManager {
        inner: MemoryManager,
    }

    impl DbManager<MemoryStore, MemoryStore> for FailingBatchManager {
        fn create_collection(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<MemoryStore, Error> {
            self.inner.create_collection(name, prefix)
        }

        fn create_state(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<MemoryStore, Error> {
            self.inner.create_state(name, prefix)
        }

        fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
            Some(Box::new(FailingBatchWriter))
        }

        fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
            self.inner.purge_scopes(scopes)
        }
    }

    #[test]
    fn test_second_store_fences_first() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut first = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            manager.clone(),
            None,
            Arc::clone(&initial),
        )
        .unwrap();
        // Same handles, second adoption: ownership moves to `second`.
        let mut second = StoreEngine::<CounterActor>::test_new(
            "store", "test", manager, None, initial,
        )
        .unwrap();

        assert!(
            first.persist(&CounterEvent(1)).is_err(),
            "fenced store must refuse writes"
        );
        assert!(second.persist(&CounterEvent(1)).is_ok());
        assert!(first.purge().is_err(), "fenced store must refuse purge");
        // The owner still works and sees exactly its own event.
        let response = second
            .events
            .last()
            .unwrap()
            .expect("owner event must be present");
        assert_eq!(response.0, format!("{:020}", 0));
    }

    // ------------------------------------------------------------------
    // Mock collection whose writes fail carrying a backend code, used to
    // verify the code survives propagation through `persist`.
    // ------------------------------------------------------------------

    struct CodedFailCollection;

    impl Collection for CodedFailCollection {
        fn name(&self) -> &str {
            "coded"
        }

        fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
            Err(Error::EntryNotFound {
                key: key.to_owned(),
            })
        }

        fn put(&mut self, _key: &str, _data: &[u8]) -> Result<(), Error> {
            Err(Error::Store {
                operation: StoreOperation::Insert,
                reason: "injected coded failure".to_owned(),
                source: None,
                code: Some(5),
            })
        }

        fn del(&mut self, key: &str) -> Result<(), Error> {
            Err(Error::EntryNotFound {
                key: key.to_owned(),
            })
        }

        fn last(&self) -> Result<Option<(String, Vec<u8>)>, Error> {
            Ok(None)
        }

        fn iter<'a>(
            &'a self,
            _reverse: bool,
        ) -> Result<crate::database::CollectionIter<'a>, Error> {
            Ok(Box::new(std::iter::empty()))
        }

        fn purge(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    #[derive(Default, Clone)]
    struct CodedFailManager {
        inner: MemoryManager,
    }

    impl DbManager<CodedFailCollection, MemoryStore> for CodedFailManager {
        fn create_collection(
            &self,
            _name: &str,
            _prefix: &str,
        ) -> Result<CodedFailCollection, Error> {
            Ok(CodedFailCollection)
        }

        fn create_state(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<MemoryStore, Error> {
            self.inner.create_state(name, prefix)
        }

        fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
            self.inner.purge_scopes(scopes)
        }
    }

    #[test]
    fn test_actor_store_error_from_preserves_get_code() {
        let error = Error::Get {
            key: "state".to_owned(),
            reason: "database is busy".to_owned(),
            code: Some(5),
        };
        match actor_store_error_from(StoreOperation::Recover, &error) {
            ActorError::StoreOperation {
                operation,
                reason,
                code,
            } => {
                assert_eq!(operation, "recover");
                assert!(reason.contains("database is busy"));
                assert_eq!(code, Some(5));
            }
            other => panic!("expected StoreOperation, got {other:?}"),
        }
    }

    #[test]
    fn test_persist_preserves_backend_error_code() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            CodedFailManager::default(),
            None,
            initial,
        )
        .unwrap();

        match store.persist(&CounterEvent(1)) {
            Err(Error::Store { code, .. }) => {
                assert_eq!(code, Some(5), "backend code must propagate")
            }
            other => panic!("expected coded failure, got {other:?}"),
        }
    }

    #[test(tokio::test)]
    async fn test_persist_atomic_batch_failure_applies_nothing() {
        let (system, mut runner) = ActorSystem::create(
            CancellationToken::new(),
            CancellationToken::new(),
        );
        tokio::spawn(async move {
            runner.run().await;
        });

        let manager = FailingBatchManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            manager.clone(),
            None,
            initial,
        )
        .unwrap();
        let store_ref = system
            .create_root_actor("store", Store::test_from_engine(store))
            .await
            .unwrap();

        let result = store_ref
            .ask(StoreCommand::Persist {
                event: Arc::new(CounterEvent(1)),
                state: Arc::new(CounterState { value: 1 }),
                snapshot_every: Some(1),
            })
            .await;
        assert!(result.is_err(), "batch failure must fail persist");

        // All-or-nothing: no event, no snapshot, counters at zero.
        let response =
            store_ref.ask(StoreCommand::NextEventNumber).await.unwrap();
        assert!(matches!(response, StoreResponse::NextEventNumber(0)));
        let events = manager
            .create_collection("store_events", "test")
            .unwrap()
            .iter(false)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(events.is_empty());
        let response = store_ref.ask(StoreCommand::Recover).await.unwrap();
        assert!(matches!(response, StoreResponse::State(None)));
    }

    // ------------------------------------------------------------------
    // Mock backend that fails state writes, used to verify snapshot
    // rollback behaviour.
    // ------------------------------------------------------------------

    #[derive(Default, Clone)]
    struct FailingState {
        name: String,
        prefix: String,
        /// When `false`, writes succeed as no-ops. The manager disables
        /// failure for the fencing handle so startup (fence adoption) works
        /// while snapshot/state writes keep failing.
        fail_puts: bool,
    }

    impl State for FailingState {
        fn name(&self) -> &str {
            &self.name
        }

        fn get(&self) -> Result<Vec<u8>, Error> {
            Err(Error::EntryNotFound {
                key: self.prefix.clone(),
            })
        }

        fn put(&mut self, _data: &[u8]) -> Result<(), Error> {
            if !self.fail_puts {
                return Ok(());
            }
            Err(Error::Store {
                operation: StoreOperation::Snapshot,
                reason: "injected snapshot failure".to_owned(),
                source: None,
                code: None,
            })
        }

        fn del(&mut self) -> Result<(), Error> {
            Err(Error::EntryNotFound {
                key: self.prefix.clone(),
            })
        }

        fn purge(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    #[derive(Default, Clone)]
    struct FailingStateManager;

    impl DbManager<MemoryStore, FailingState> for FailingStateManager {
        fn create_collection(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<MemoryStore, Error> {
            MemoryManager::default().create_collection(name, prefix)
        }

        fn create_state(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<FailingState, Error> {
            Ok(FailingState {
                name: name.to_owned(),
                prefix: prefix.to_owned(),
                fail_puts: !name.ends_with("_fence"),
            })
        }

        fn stop(self) -> Result<(), Error> {
            Ok(())
        }

        fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
            MemoryManager::default().purge_scopes(scopes)
        }
    }
    // ------------------------------------------------------------------
    // Mock backend where snapshot writes succeed but metadata writes fail,
    // used to verify `snapshot()` rolls back `state_counter`.
    // ------------------------------------------------------------------

    #[derive(Clone)]
    struct MetadataFailState {
        inner: MemoryStore,
        fail_puts: bool,
        fail_reads: Arc<std::sync::atomic::AtomicBool>,
        is_metadata: bool,
    }

    impl State for MetadataFailState {
        fn name(&self) -> &str {
            State::name(&self.inner)
        }

        fn get(&self) -> Result<Vec<u8>, Error> {
            if self.is_metadata
                && self.fail_reads.load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::Store {
                    operation: StoreOperation::Snapshot,
                    reason: "injected metadata read failure".to_owned(),
                    source: None,
                    code: None,
                });
            }
            State::get(&self.inner)
        }

        fn put(&mut self, data: &[u8]) -> Result<(), Error> {
            if self.fail_puts
                || (self.is_metadata
                    && self
                        .fail_reads
                        .load(std::sync::atomic::Ordering::SeqCst))
            {
                return Err(Error::Store {
                    operation: StoreOperation::Snapshot,
                    reason: "injected metadata failure".to_owned(),
                    source: None,
                    code: None,
                });
            }
            State::put(&mut self.inner, data)
        }

        fn del(&mut self) -> Result<(), Error> {
            State::del(&mut self.inner)
        }

        fn purge(&mut self) -> Result<(), Error> {
            State::purge(&mut self.inner)
        }
    }

    #[derive(Clone)]
    struct MetadataFailManager {
        inner: MemoryManager,
        fail_reads: Arc<std::sync::atomic::AtomicBool>,
        fail_puts: bool,
    }

    impl Default for MetadataFailManager {
        fn default() -> Self {
            Self {
                inner: MemoryManager::default(),
                fail_reads: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                fail_puts: true,
            }
        }
    }

    impl DbManager<MemoryStore, MetadataFailState> for MetadataFailManager {
        fn create_collection(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<MemoryStore, Error> {
            self.inner.create_collection(name, prefix)
        }

        fn create_state(
            &self,
            name: &str,
            prefix: &str,
        ) -> Result<MetadataFailState, Error> {
            let is_metadata = name.contains("metadata");
            Ok(MetadataFailState {
                inner: self.inner.create_state(name, prefix)?,
                fail_puts: is_metadata && self.fail_puts,
                fail_reads: Arc::clone(&self.fail_reads),
                is_metadata,
            })
        }

        fn stop(self) -> Result<(), Error> {
            Ok(())
        }

        fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
            self.inner.purge_scopes(scopes)
        }
    }

    #[test]
    fn test_snapshot_metadata_failure_rolls_back_state_counter() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MetadataFailManager::default(),
            None,
            initial,
        )
        .unwrap();

        assert!(store.snapshot(&CounterState { value: 5 }).is_err());
        assert_eq!(store.event_counter, 0);
        assert_eq!(store.state_counter, 0);
        assert_eq!(store.pending_events_since_snapshot(), 0);
    }

    #[test]
    fn test_concurrent_store_requires_batch_writer() {
        let initial = Arc::new(CounterState { value: 0 });
        let result = Store::<CounterActor>::new_with_baseline(
            "store",
            "test",
            MetadataFailManager::default(),
            None,
            initial,
            None,
            #[cfg(feature = "prometheus")]
            StoreMetricsConfig::disabled("/test"),
        );
        assert!(matches!(
            result,
            Err(Error::InvalidConfiguration { component, .. })
                if component == "Store fencing"
        ));
    }

    #[test]
    fn test_metadata_read_failure_aborts_before_writing() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let fail_reads = Arc::new(AtomicBool::new(false));
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "test",
            MetadataFailManager {
                inner: MemoryManager::default(),
                fail_reads: Arc::clone(&fail_reads),
                fail_puts: false,
            },
            None,
            initial,
            None,
        )
        .unwrap();
        let before = store.get_metadata().unwrap().unwrap();

        fail_reads.store(true, Ordering::SeqCst);
        assert!(store.persist(&CounterEvent(1)).is_err());
        fail_reads.store(false, Ordering::SeqCst);

        assert_eq!(store.event_counter, 0);
        assert!(store.events.last().unwrap().is_none());
        let after = store.get_metadata().unwrap().unwrap();
        assert_eq!(after.next_event_index, before.next_event_index);
        assert_eq!(after.state_counter, before.state_counter);
    }

    #[test]
    fn test_legacy_log_is_not_recovered_as_an_empty_store() {
        let manager = MemoryManager::default();
        let mut events = manager
            .create_collection("store_events", "legacy")
            .expect("legacy event collection");
        Collection::put(&mut events, "0", b"AVE\x00\x01\x00\x00\x00legacy")
            .expect("legacy event fixture");

        let result = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "legacy",
            manager,
            None,
            Arc::new(CounterState::default()),
            None,
        );
        assert!(
            matches!(
                result,
                Err(Error::Store {
                    operation: StoreOperation::Recover,
                    ..
                })
            ),
            "a legacy log must fail loudly instead of looking empty"
        );
    }

    #[test]
    fn test_legacy_metadata_is_rejected_during_startup() {
        let manager = MemoryManager::default();
        let mut metadata = manager
            .create_state("store_metadata", "legacy_metadata")
            .expect("legacy metadata state");
        State::put(&mut metadata, b"raw legacy metadata")
            .expect("legacy metadata fixture");

        let result = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "legacy_metadata",
            manager,
            None,
            Arc::new(CounterState::default()),
            None,
        );
        assert!(matches!(
            result,
            Err(Error::Store {
                operation: StoreOperation::DecodeMetadata,
                ..
            })
        ));
    }

    #[test]
    fn test_events_without_snapshot_replay_from_baseline() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new_without_baseline(
            "store",
            "test",
            manager.clone(),
            None,
            Arc::clone(&initial),
            Some(Arc::clone(&initial)),
        )
        .unwrap();
        store.persist(&CounterEvent(7)).unwrap();
        drop(store);

        let mut recovered =
            StoreEngine::<CounterActor>::test_new_without_baseline(
                "store",
                "test",
                manager,
                None,
                initial,
                Some(Arc::new(CounterState { value: 0 })),
            )
            .unwrap();
        let state = recovered.recover().unwrap().expect("recovered state");
        assert_eq!(state.value, 7);
    }

    #[test]
    fn test_purged_store_reopened_with_new_initial_state_rebinds_baseline() {
        let manager = MemoryManager::default();
        let old_seed = Arc::new(CounterState { value: 11 });
        let mut store = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "rebind",
            manager.clone(),
            None,
            old_seed,
            None,
        )
        .unwrap();
        store.persist(&CounterEvent(7)).unwrap();
        store.purge().unwrap();
        drop(store);

        let new_seed = Arc::new(CounterState { value: 29 });
        let mut reopened = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "rebind",
            manager.clone(),
            None,
            Arc::clone(&new_seed),
            None,
        )
        .unwrap();
        let state = reopened.recover().unwrap().expect("recovered state");
        assert_eq!(
            state.value, 29,
            "an empty purged prefix must recover the new actor's seed"
        );
        reopened.persist(&CounterEvent(2)).unwrap();
        drop(reopened);

        let mut restarted =
            StoreEngine::<CounterActor>::test_new_with_baseline(
                "store", "rebind", manager, None, new_seed, None,
            )
            .unwrap();
        let recovered = restarted.recover().unwrap().expect("recovered state");
        assert_eq!(
            recovered.value, 31,
            "events persisted after the rebind replay onto the new baseline"
        );
    }

    #[test]
    fn test_purged_store_remains_recoverable_before_next_snapshot() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "test",
            manager.clone(),
            None,
            Arc::clone(&initial),
            None,
        )
        .unwrap();

        store.persist(&CounterEvent(7)).unwrap();
        store.purge().unwrap();
        store.persist(&CounterEvent(3)).unwrap();
        drop(store);

        let mut recovered =
            StoreEngine::<CounterActor>::test_new_with_baseline(
                "store", "test", manager, None, initial, None,
            )
            .unwrap();
        let state = recovered.recover().unwrap().expect("recovered state");
        assert_eq!(state.value, 3);
    }

    #[test]
    fn test_default_store_prefix_uses_full_path() {
        use ave_actors_actor::ActorPath;

        let a = default_store_prefix(&ActorPath::from("/user/a/counter"));
        let b = default_store_prefix(&ActorPath::from("/user/b/counter"));
        assert_eq!(a, "user__a__counter");
        assert_eq!(b, "user__b__counter");
        assert_ne!(a, b);

        // Every derived prefix must satisfy backend validation.
        validate_store_prefix(&a).unwrap();
        validate_store_prefix(&b).unwrap();

        // Top-level actors keep the leaf name (unchanged behaviour).
        let top = default_store_prefix(&ActorPath::from("/user"));
        assert_eq!(top, "user");
    }

    #[test]
    fn test_default_store_prefix_long_path_is_bounded_and_stable() {
        use ave_actors_actor::ActorPath;

        let mut path = ActorPath::from("/user");
        for i in 0..30 {
            path = path / format!("segment-{i:02}-xxxxxxxxxx").as_str();
        }
        let first = default_store_prefix(&path);
        let second = default_store_prefix(&path);
        assert_eq!(first, second, "mapping must be stable across calls");
        assert!(
            first.len() <= MAX_DERIVED_PREFIX_LEN,
            "derived prefix must be bounded, got {} chars",
            first.len()
        );
        validate_store_prefix(&first).unwrap();

        // A different leaf under the same long parent must differ.
        let other = default_store_prefix(&ActorPath::from(
            format!("{path}/other").as_str(),
        ));
        assert_ne!(first, other);
    }

    #[test]
    fn test_default_store_prefix_is_injective_for_underscores() {
        use ave_actors_actor::ActorPath;

        let ambiguous =
            default_store_prefix(&ActorPath::from("/user/a__b/counter"));
        let nested =
            default_store_prefix(&ActorPath::from("/user/a/b/counter"));
        assert_ne!(
            ambiguous, nested,
            "segments containing '__' must not collide with nested paths"
        );
        assert_eq!(nested, "user__a__b__counter");
        assert_eq!(ambiguous, "user__a_u_ub__counter");
        validate_store_prefix(&ambiguous).unwrap();
        validate_store_prefix(&nested).unwrap();
    }

    #[test]
    fn test_default_store_prefix_exhaustive_small_matrix() {
        use ave_actors_actor::ActorPath;
        use std::collections::HashMap;

        let segments = ["a", "b", "a_b", "a__b", "_", "__", "a-b"];
        let mut seen: HashMap<String, ActorPath> = HashMap::new();
        for len in 1..=3usize {
            let total = segments.len().pow(len as u32);
            for mut n in 0..total {
                let mut parts = Vec::with_capacity(len);
                for _ in 0..len {
                    parts.push(segments[n % segments.len()]);
                    n /= segments.len();
                }
                parts.reverse();
                let path =
                    ActorPath::try_from_str(&format!("/{}", parts.join("/")))
                        .expect("valid path");
                let prefix = default_store_prefix(&path);
                if let Some(previous) = seen.get(&prefix) {
                    assert_eq!(
                        previous, &path,
                        "prefix {prefix} collides for {previous:?} and {path:?}"
                    );
                }
                seen.insert(prefix, path);
            }
        }
    }

    #[test]
    fn test_default_store_prefix_handles_multibyte_and_truncation() {
        use ave_actors_actor::ActorPath;

        let long_n = format!("/user/{}", "ñ".repeat(200));
        let long_emoji = format!("/user/{}", "😀".repeat(120));
        let mixed = format!("/user/{}{}", "a".repeat(150), "ñ".repeat(100));
        for raw in [long_n, long_emoji, mixed] {
            let path = ActorPath::from(raw.as_str());
            let prefix = default_store_prefix(&path);
            assert!(
                prefix.len() <= MAX_DERIVED_PREFIX_LEN,
                "derived prefix exceeded bound: {}",
                prefix.len()
            );
            validate_store_prefix(&prefix)
                .expect("derived prefix must be valid");
        }

        // Exact-length ASCII path is not hashed; one more byte hashes it.
        let exact = "a".repeat(MAX_DERIVED_PREFIX_LEN);
        let exact_path = ActorPath::from(exact.as_str());
        assert_eq!(default_store_prefix(&exact_path), exact);
        let over = "a".repeat(MAX_DERIVED_PREFIX_LEN + 1);
        let over_path = ActorPath::from(over.as_str());
        let over_prefix = default_store_prefix(&over_path);
        assert!(over_prefix.len() <= MAX_DERIVED_PREFIX_LEN);
        validate_store_prefix(&over_prefix).unwrap();

        // Escaped Unicode bytes are injective with literal escape-looking
        // ASCII segments.
        let ñ = default_store_prefix(&ActorPath::from("/user/ñ"));
        let literal = default_store_prefix(&ActorPath::from("/user/_xf1"));
        let emoji = default_store_prefix(&ActorPath::from("/user/😀"));
        assert_ne!(ñ, literal);
        assert_ne!(ñ, emoji);
        validate_store_prefix(&ñ).unwrap();
        validate_store_prefix(&literal).unwrap();
        validate_store_prefix(&emoji).unwrap();
    }

    #[test]
    fn test_encode_record_enforces_size_limit_before_encryption() {
        fn encode_filled<A>(
            store: &StoreEngine<A>,
            zeros: &[u8],
            bytes: usize,
            crypto: Option<&mut RecordCrypto>,
        ) -> Result<Vec<u8>, Error>
        where
            A: PersistentActor,
            A::Event: BorshSerialize + BorshDeserialize,
        {
            store.encode_record(
                crypto,
                RecordDescriptor {
                    kind: RecordKind::Event,
                    version: 1,
                    sequence: 0,
                    prefix: &[],
                    operation: StoreOperation::EncodeEvent,
                },
                |writer| {
                    writer.write_all(&zeros[..bytes]).map_err(|e| {
                        store_error(StoreOperation::EncodeEvent, e)
                    })?;
                    Ok(())
                },
            )
        }

        let zeros = vec![0u8; MAX_RECORD_BYTES];
        let plain = StoreEngine::<CounterActor>::test_new(
            "store",
            "limit_plain",
            MemoryManager::default(),
            None,
            Arc::new(CounterState::default()),
        )
        .unwrap();
        let exact_plain = MAX_RECORD_BYTES - 8;
        let encoded = encode_filled(&plain, &zeros, exact_plain, None).unwrap();
        assert_eq!(encoded.len(), MAX_RECORD_BYTES);
        drop(encoded);
        let too_large = encode_filled(&plain, &zeros, exact_plain + 1, None);
        assert!(matches!(
            too_large,
            Err(Error::Store {
                operation: StoreOperation::EncodeEvent,
                ..
            })
        ));

        let key = EncryptedKey::new(&[7u8; 32]).unwrap();
        let encrypted = StoreEngine::<CounterActor>::test_new(
            "store",
            "limit_encrypted",
            MemoryManager::default(),
            Some(key),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        let mut crypto = encrypted.open_crypto().unwrap();
        let header = 8 + NONCE_SIZE + 16;
        let encoded = encode_filled(
            &encrypted,
            &zeros,
            MAX_RECORD_BYTES - header,
            crypto.as_mut(),
        )
        .unwrap();
        assert_eq!(encoded.len(), MAX_RECORD_BYTES);
        drop(encoded);
        let mut crypto = encrypted.open_crypto().unwrap();
        let too_large = encode_filled(
            &encrypted,
            &zeros,
            MAX_RECORD_BYTES - header + 1,
            crypto.as_mut(),
        );
        assert!(matches!(
            too_large,
            Err(Error::Store {
                operation: StoreOperation::EncodeEvent,
                ..
            })
        ));
    }

    #[test]
    fn test_only_current_record_envelope_is_accepted() {
        assert!(
            decode_versioned(b"AVE\x02\x01\x00\x00\x00x").is_err(),
            "records with an unknown envelope must be rejected"
        );
        assert!(
            decode_versioned(b"raw borsh payload").is_err(),
            "headerless records must be rejected"
        );
        assert!(
            decode_versioned(b"AVE\x01\x01\x00\x00\x00x").is_ok(),
            "the current envelope must decode"
        );
    }

    #[test]
    fn test_persistence_stores_events() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<SnapshotCounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(5)).unwrap();
        store.persist(&CounterEvent(3)).unwrap();

        let events: Vec<_> = store
            .events
            .iter(false)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn test_persistence_replays_events_on_recovery() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store =
            StoreEngine::<SnapshotCounterActor>::test_new_with_baseline(
                "store",
                "test",
                MemoryManager::default(),
                None,
                initial,
                None,
            )
            .unwrap();

        store.persist(&CounterEvent(5)).unwrap();
        store.persist(&CounterEvent(3)).unwrap();

        let recovered = store.recover().unwrap();
        assert_eq!(recovered.unwrap().value, 8);
    }

    #[test]
    fn test_persistence_replays_many_windows_on_recovery() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store =
            StoreEngine::<SnapshotCounterActor>::test_new_with_baseline(
                "store",
                "test",
                MemoryManager::default(),
                None,
                initial,
                None,
            )
            .unwrap();

        // 2500 events span multiple replay windows without snapshots.
        let total: u64 = 2500;
        for _ in 0..total {
            store.persist(&CounterEvent(1)).unwrap();
        }

        let recovered = store.recover().unwrap();
        assert_eq!(recovered.unwrap().value, total as i32);
    }

    // ------------------------------------------------------------------
    // Event/schema versioning: v2 actors reading v1 records.
    // ------------------------------------------------------------------

    #[derive(
        Debug, Clone, Serialize, Deserialize, BorshSerialize, BorshDeserialize,
    )]
    struct V2Event {
        delta: i32,
        tag: u8,
    }

    impl Event for V2Event {}

    #[derive(Debug)]
    struct V2Actor {
        state: Arc<CounterState>,
    }

    #[async_trait]
    impl Actor for V2Actor {
        type Message = CounterMessage;
        type Response = CounterResponse;
        type Event = V2Event;
        type SinkEvent = Self::Event;
        type ChildError = ActorError;
        type ChildFault = ActorError;

        fn get_span(
            id: &str,
            _parent_span: Option<tracing::Span>,
        ) -> tracing::Span {
            info_span!("V2Actor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for V2Actor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: CounterMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<CounterResponse, ActorError> {
            Ok(CounterResponse::Value(0))
        }
    }

    #[async_trait]
    impl PersistentActor for V2Actor {
        type InitParams = ();
        type State = CounterState;

        const EVENT_VERSION: u32 = 2;

        fn upcast_event(
            version: u32,
            bytes: &[u8],
        ) -> Result<Self::Event, ActorError> {
            // v1 shape was a bare `i32` delta.
            if version == 1 {
                let delta: i32 = borsh::from_slice(bytes).map_err(|e| {
                    ActorError::InvalidConfiguration {
                        component: "persistent event".to_owned(),
                        reason: format!("cannot decode v1 event: {e}"),
                    }
                })?;
                return Ok(V2Event { delta, tag: 0 });
            }
            if version != Self::EVENT_VERSION {
                return Err(ActorError::InvalidConfiguration {
                    component: "persistent event".to_owned(),
                    reason: format!(
                        "unsupported event version {version} (current {})",
                        Self::EVENT_VERSION
                    ),
                });
            }
            borsh::from_slice(bytes).map_err(|e| {
                ActorError::InvalidConfiguration {
                    component: "persistent event".to_owned(),
                    reason: format!(
                        "cannot decode event version {version}: {e}"
                    ),
                }
            })
        }

        fn create_initial(_: ()) -> Self {
            Self {
                state: Arc::new(CounterState::default()),
            }
        }

        fn apply(
            state: Arc<CounterState>,
            event: &V2Event,
        ) -> Result<Arc<CounterState>, ActorError> {
            let mut state = Arc::clone(&state);
            Arc::make_mut(&mut state).value += event.delta;
            Ok(state)
        }

        fn state(&self) -> Arc<CounterState> {
            Arc::clone(&self.state)
        }

        fn set_state(&mut self, state: Arc<CounterState>) {
            self.state = state;
        }
    }

    #[test]
    fn test_v2_actor_replays_v1_events() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<V2Actor>::test_new_with_baseline(
            "store",
            "test",
            manager.clone(),
            None,
            Arc::clone(&initial),
            Some(initial),
        )
        .unwrap();

        // Both records use the current envelope with domain version 1, so
        // recovery must convert them through `upcast_event`.
        let mut events =
            manager.create_collection("store_events", "test").unwrap();
        let v1 = encode_versioned(1, &borsh::to_vec(&5i32).unwrap());
        Collection::put(&mut events, &format!("{:020}", 0), &v1).unwrap();
        Collection::put(
            &mut events,
            &format!("{:020}", 1),
            &encode_versioned(1, &borsh::to_vec(&3i32).unwrap()),
        )
        .unwrap();

        let recovered = store.recover().unwrap().expect("state expected");
        assert_eq!(recovered.value, 8);
        // New writes use the v2 envelope.
        store.persist(&V2Event { delta: 1, tag: 9 }).unwrap();
        let (_, raw) = store.events.last().unwrap().expect("event expected");
        assert_eq!(&raw[..4], b"AVE\x01");
        assert_eq!(&raw[4..8], &2u32.to_le_bytes());
    }

    #[test]
    fn test_upcast_rejects_unknown_version() {
        assert!(
            V2Actor::upcast_event(99, b"junk").is_err(),
            "unknown event versions must fail loudly, not decode garbage"
        );
        assert!(
            V2Actor::upcast_event(2, b"shor").is_err(),
            "truncated v2 payloads must fail"
        );
    }

    #[test]
    fn test_v2_state_recovers_v1_snapshot() {
        let manager = MemoryManager::default();
        let mut states = manager.create_state("store_states", "test").unwrap();
        let counter = 4u64;
        let mut payload = counter.to_le_bytes().to_vec();
        payload.extend_from_slice(&borsh::to_vec(&(7i32, counter)).unwrap());
        let raw = encode_versioned(1, &payload);
        State::put(&mut states, &raw).unwrap();
        let mut metadata =
            manager.create_state("store_metadata", "test").unwrap();
        let meta = StoreMetadata {
            next_event_index: counter,
            state_counter: counter,
            purged: false,
        };
        State::put(
            &mut metadata,
            &encode_versioned(METADATA_VERSION, &borsh::to_vec(&meta).unwrap()),
        )
        .unwrap();

        let initial = Arc::new(V2State::default());
        let mut store = StoreEngine::<V2StateActor>::test_new(
            "store", "test", manager, None, initial,
        )
        .unwrap();

        let snapshot = store.get_state().unwrap().expect("snapshot expected");
        assert_eq!(snapshot.state.value, 7);
        assert_eq!(snapshot.state.epoch, 0);
        assert_eq!(snapshot.counter, 4);

        // New snapshots round-trip through the v2 envelope.
        store.snapshot(&V2State { value: 9, epoch: 1 }).unwrap();
        let snapshot = store.get_state().unwrap().expect("snapshot expected");
        assert_eq!(snapshot.state.value, 9);
        assert_eq!(snapshot.state.epoch, 1);
    }

    #[test]
    fn test_metadata_is_read() {
        let manager = MemoryManager::default();
        let mut metadata =
            manager.create_state("store_metadata", "test").unwrap();
        let meta = StoreMetadata {
            next_event_index: 2,
            state_counter: 2,
            purged: false,
        };
        State::put(
            &mut metadata,
            &encode_versioned(METADATA_VERSION, &borsh::to_vec(&meta).unwrap()),
        )
        .unwrap();
        // Metadata coverage must have a matching snapshot.
        let mut states = manager.create_state("store_states", "test").unwrap();
        let counter = 2u64;
        let mut payload = counter.to_le_bytes().to_vec();
        payload.extend_from_slice(
            &borsh::to_vec(&(CounterState { value: 2 }, counter)).unwrap(),
        );
        State::put(&mut states, &encode_versioned(1, &payload)).unwrap();

        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store", "test", manager, None, initial,
        )
        .unwrap();
        assert_eq!(store.event_counter, 2);
        assert_eq!(store.state_counter, 2);
    }

    #[test]
    fn test_unsupported_metadata_version_is_rejected() {
        let manager = MemoryManager::default();
        let mut metadata = manager
            .create_state("store_metadata", "meta_version")
            .unwrap();
        let meta = StoreMetadata {
            next_event_index: 0,
            state_counter: 0,
            purged: false,
        };
        State::put(
            &mut metadata,
            &encode_versioned(
                METADATA_VERSION + 1,
                &borsh::to_vec(&meta).unwrap(),
            ),
        )
        .unwrap();
        let result = StoreEngine::<CounterActor>::test_new(
            "store",
            "meta_version",
            manager,
            None,
            Arc::new(CounterState::default()),
        );
        assert!(matches!(
            result,
            Err(Error::Store {
                operation: StoreOperation::DecodeMetadata,
                ..
            })
        ));
    }

    #[test]
    fn test_snapshot_decode_rejects_corrupt_counters_and_versions() {
        let manager = MemoryManager::default();
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "snapshot_corrupt",
            manager.clone(),
            None,
            Arc::new(CounterState::default()),
        )
        .unwrap();
        let mut states = manager
            .create_state("store_states", "snapshot_corrupt")
            .unwrap();

        State::put(&mut states, &encode_versioned(1, &[1, 2, 3])).unwrap();
        assert!(matches!(
            store.get_state(),
            Err(Error::Store {
                operation: StoreOperation::DecodeState,
                ..
            })
        ));

        let mut payload = 1u64.to_le_bytes().to_vec();
        payload.extend_from_slice(
            &borsh::to_vec(&(CounterState { value: 0 }, 2u64)).unwrap(),
        );
        State::put(&mut states, &encode_versioned(1, &payload)).unwrap();
        assert!(matches!(
            store.get_state(),
            Err(Error::Store {
                operation: StoreOperation::DecodeState,
                ..
            })
        ));

        State::put(&mut states, &encode_versioned(2, &payload)).unwrap();
        assert!(matches!(
            store.get_state(),
            Err(Error::Store {
                operation: StoreOperation::DecodeState,
                ..
            })
        ));
    }

    #[derive(
        Debug,
        Clone,
        Default,
        Serialize,
        Deserialize,
        BorshSerialize,
        BorshDeserialize,
    )]
    struct V2State {
        value: i32,
        epoch: u8,
    }

    #[derive(Debug)]
    struct V2StateActor {
        state: Arc<V2State>,
    }

    #[async_trait]
    impl Actor for V2StateActor {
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
            info_span!("V2StateActor", id = %id)
        }
    }

    #[async_trait]
    impl Handler<Self> for V2StateActor {
        async fn handle_message(
            &mut self,
            _sender: ActorPath,
            _msg: CounterMessage,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<CounterResponse, ActorError> {
            Ok(CounterResponse::Value(0))
        }
    }

    #[async_trait]
    impl PersistentActor for V2StateActor {
        type InitParams = ();
        type State = V2State;

        const STATE_VERSION: u32 = 2;

        fn upcast_state(
            version: u32,
            bytes: &[u8],
        ) -> Result<(Self::State, u64), ActorError> {
            // v1 shape was `(CounterState, counter)`; only the state part
            // changed (gained `epoch`). This decodes because borsh lays
            // out the single-field v1 struct exactly like a bare `i32`.
            if version == 1 {
                let (value, counter): (i32, u64) = borsh::from_slice(bytes)
                    .map_err(|e| ActorError::InvalidConfiguration {
                        component: "persistent state".to_owned(),
                        reason: format!("cannot decode v1 state: {e}"),
                    })?;
                return Ok((V2State { value, epoch: 0 }, counter));
            }
            if version != Self::STATE_VERSION {
                return Err(ActorError::InvalidConfiguration {
                    component: "persistent state".to_owned(),
                    reason: format!(
                        "unsupported state version {version} (current {})",
                        Self::STATE_VERSION
                    ),
                });
            }
            borsh::from_slice(bytes).map_err(|e| {
                ActorError::InvalidConfiguration {
                    component: "persistent state".to_owned(),
                    reason: format!(
                        "cannot decode state version {version}: {e}"
                    ),
                }
            })
        }

        fn create_initial(_: ()) -> Self {
            Self {
                state: Arc::new(V2State::default()),
            }
        }

        fn apply(
            state: Arc<V2State>,
            _event: &CounterEvent,
        ) -> Result<Arc<V2State>, ActorError> {
            Ok(state)
        }

        fn state(&self) -> Arc<V2State> {
            Arc::clone(&self.state)
        }

        fn set_state(&mut self, state: Arc<V2State>) {
            self.state = state;
        }
    }

    #[test]
    fn test_persistence_snapshot_captures_pending_events() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<SnapshotCounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(1)).unwrap();
        store.persist(&CounterEvent(2)).unwrap();
        assert!(store.get_state().unwrap().is_none());
        assert_eq!(store.pending_events_since_snapshot(), 2);

        store.snapshot(&CounterState { value: 3 }).unwrap();
        let snapshot =
            store.get_state().unwrap().expect("snapshot should exist");
        assert_eq!(snapshot.state.value, 3);
        assert_eq!(snapshot.counter, 2);
        assert_eq!(store.pending_events_since_snapshot(), 0);
    }

    #[test]
    fn test_query_events_rejects_oversized_range() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<SnapshotCounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(1)).unwrap();
        store.persist(&CounterEvent(2)).unwrap();

        // Normal windows still work.
        assert_eq!(store.query_events(0, 1).unwrap().len(), 2);

        // Oversized ranges fail with guidance instead of materializing
        // the log: callers must page with `from`/`to` windows.
        let result = store.query_events(0, 1_000_000);
        assert!(
            matches!(result, Err(Error::Store { .. })),
            "oversized range must be rejected, got {result:?}"
        );
    }

    #[test]
    fn test_persistence_pending_events_correct() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<SnapshotCounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(1)).unwrap();
        assert_eq!(store.pending_events_since_snapshot(), 1);

        store.persist(&CounterEvent(2)).unwrap();
        assert_eq!(store.pending_events_since_snapshot(), 2);

        store.snapshot(&CounterState { value: 3 }).unwrap();
        assert_eq!(store.pending_events_since_snapshot(), 0);
    }

    #[test]
    fn test_persistence_last_event_present() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<SnapshotCounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(5)).unwrap();
        store.persist(&CounterEvent(3)).unwrap();

        let last = store
            .last_event()
            .unwrap()
            .expect("last event should exist");
        assert_eq!(last.0, 3);
    }

    #[test]
    fn test_persistence_get_events_range() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<SnapshotCounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        for i in 1..=5 {
            store.persist(&CounterEvent(i)).unwrap();
        }

        let events = store.events(1, 3).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].0, 2);
        assert_eq!(events[1].0, 3);
        assert_eq!(events[2].0, 4);
    }

    #[test]
    fn test_persistence_recovery_with_snapshot_and_events() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store =
            StoreEngine::<SnapshotCounterActor>::test_new_with_baseline(
                "store",
                "test",
                MemoryManager::default(),
                None,
                initial,
                None,
            )
            .unwrap();

        // Snapshot every 2 events. After 3 events: snapshot at 2, 1 pending.
        store.persist(&CounterEvent(10)).unwrap();
        store.persist(&CounterEvent(5)).unwrap();
        store.persist(&CounterEvent(3)).unwrap();

        let recovered = store.recover().unwrap();
        assert_eq!(recovered.unwrap().value, 18);
    }

    #[test]
    fn test_persist_increments_event_counter() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut full = StoreEngine::<SnapshotCounterActor>::test_new(
            "full",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        full.persist(&CounterEvent(1)).unwrap();

        assert_eq!(full.event_counter, 1);
    }

    #[test]
    fn test_recover_with_empty_store() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut full = StoreEngine::<SnapshotCounterActor>::test_new(
            "full",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        assert!(full.recover().unwrap().is_none());
    }

    #[test]
    fn test_snapshot_persists_state_counter() {
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "test",
            MemoryManager::default(),
            None,
            initial,
        )
        .unwrap();

        store.persist(&CounterEvent(1)).unwrap();
        store.persist(&CounterEvent(2)).unwrap();
        store.snapshot(&CounterState { value: 2 }).unwrap();

        let snapshot =
            store.get_state().unwrap().expect("snapshot should exist");
        assert_eq!(snapshot.counter, 2);
    }

    #[cfg(all(test, feature = "prometheus"))]
    mod prometheus_tests {
        use super::*;
        use crate::memory::MemoryManager;
        use ave_actors_actor::ActorSystem;
        use prometheus_client::registry::Registry;
        use test_log::test;
        use tokio_util::sync::CancellationToken;

        fn pending_events_value(buf: &str, path: &str) -> Option<i64> {
            let prefix = format!(
                "ave_actors_store_pending_events{{path=\"{}\"}} ",
                path
            );
            buf.lines()
                .find(|line| line.starts_with(&prefix))
                .and_then(|line| line[prefix.len()..].trim().parse().ok())
        }

        #[test(tokio::test)]
        async fn test_store_metrics_emitted() {
            let mut registry = Registry::default();
            let metrics = Arc::new(crate::metrics::StoreMetrics::new());
            metrics.register_into(&mut registry);

            let path: Arc<str> = Arc::from("/user/counter");
            fn encode_registry(registry: &Registry) -> String {
                let mut buf = String::new();
                prometheus_client::encoding::text::encode(&mut buf, registry)
                    .expect("prometheus registry should encode to text");
                buf
            }

            let initial = Arc::new(CounterState::default());
            let store = Store::<CounterActor>::new(
                "store",
                "test",
                MemoryManager::default(),
                None,
                initial,
                StoreMetricsConfig::new(
                    Some(metrics.clone()),
                    Arc::clone(&path),
                ),
            )
            .expect("store should be created");

            let (system, mut runner) = ActorSystem::create(
                CancellationToken::new(),
                CancellationToken::new(),
            );
            tokio::spawn(async move {
                runner.run().await;
            });

            let store_ref = system
                .create_root_actor("store", store)
                .await
                .expect("root store actor should be created");

            let response = store_ref
                .ask(StoreCommand::Recover)
                .await
                .expect("recover command should succeed");
            match response {
                StoreResponse::State(Some(state)) => {
                    // New stores persist an immutable coverage-0 baseline.
                    assert_eq!(state.value, 0);
                }
                StoreResponse::State(None) => {}
                other => panic!("unexpected recover response: {other:?}"),
            }

            let buf = encode_registry(&registry);
            assert!(
                buf.contains("ave_actors_store_operation_duration_seconds")
            );
            assert!(buf.contains("operation=\"recover\""));
            assert!(buf.contains("ave_actors_store_pending_events"));
            assert_eq!(pending_events_value(&buf, &path), Some(0));

            store_ref
                .ask(StoreCommand::Persist {
                    event: Arc::new(CounterEvent(5)),
                    state: Arc::new(CounterState::default()),
                    snapshot_every: None,
                })
                .await
                .expect("persist command should succeed");

            let buf = encode_registry(&registry);
            assert!(buf.contains("operation=\"persist\""));
            assert_eq!(pending_events_value(&buf, &path), Some(1));

            store_ref
                .ask(StoreCommand::Snapshot(Arc::new(CounterState {
                    value: 10,
                })))
                .await
                .expect("snapshot command should succeed");

            let buf = encode_registry(&registry);
            assert!(buf.contains("operation=\"snapshot\""));
            assert_eq!(pending_events_value(&buf, &path), Some(0));

            store_ref
                .ask(StoreCommand::Persist {
                    event: Arc::new(CounterEvent(3)),
                    state: Arc::new(CounterState { value: 8 }),
                    snapshot_every: Some(100),
                })
                .await
                .expect("persist full command should succeed");

            let buf = encode_registry(&registry);
            assert_eq!(pending_events_value(&buf, &path), Some(1));
        }
    }
    #[test]
    fn test_aad_binds_event_to_store_prefix() {
        let manager = MemoryManager::default();
        let key = EncryptedKey::new(&[9u8; 32]).unwrap();
        let mut a = StoreEngine::<CounterActor>::test_new(
            "store",
            "a",
            manager.clone(),
            Some(key.clone()),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        a.persist(&CounterEvent(1)).unwrap();
        let raw = a.events.last().unwrap().expect("event").1;

        let mut b = StoreEngine::<CounterActor>::test_new(
            "store",
            "b",
            manager,
            Some(key),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        b.events.put(&format!("{:020}", 0), &raw).unwrap();
        assert!(matches!(
            b.last_event(),
            Err(Error::Store {
                operation: StoreOperation::DecryptData,
                ..
            })
        ));
    }

    #[test]
    fn test_aad_binds_event_to_sequence() {
        let manager = MemoryManager::default();
        let key = EncryptedKey::new(&[10u8; 32]).unwrap();
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "seq",
            manager,
            Some(key),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        store.persist(&CounterEvent(1)).unwrap();
        let raw = store.events.last().unwrap().expect("event").1;
        store.events.put(&format!("{:020}", 1), &raw).unwrap();

        // Reading key 1 authenticates it as sequence 1, but the ciphertext
        // was produced for sequence 0.
        assert!(matches!(
            store.events(1, 1),
            Err(Error::Store {
                operation: StoreOperation::DecryptData,
                ..
            })
        ));
    }

    #[test]
    fn test_aad_authenticates_envelope_version() {
        let manager = MemoryManager::default();
        let key = EncryptedKey::new(&[11u8; 32]).unwrap();
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "version",
            manager,
            Some(key),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        store.persist(&CounterEvent(1)).unwrap();
        let mut raw = store.events.last().unwrap().expect("event").1;
        // Flip the domain version in the clear header. The AAD includes it,
        // so the tag must fail before `upcast_event` runs.
        raw[4..8].copy_from_slice(&2u32.to_le_bytes());
        store.events.put(&format!("{:020}", 0), &raw).unwrap();
        assert!(matches!(
            store.last_event(),
            Err(Error::Store {
                operation: StoreOperation::DecryptData,
                ..
            })
        ));
    }

    #[test]
    fn test_aad_separates_event_snapshot_and_metadata_domains() {
        let manager = MemoryManager::default();
        let key = EncryptedKey::new(&[12u8; 32]).unwrap();
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "domain",
            manager,
            Some(key),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        store.persist(&CounterEvent(1)).unwrap();
        let raw = store.events.last().unwrap().expect("event").1;

        store.states.put(&raw).unwrap();
        assert!(matches!(store.get_state(), Err(Error::Store { .. })));
        store.metadata.put(&raw).unwrap();
        assert!(matches!(store.get_metadata(), Err(Error::Store { .. })));
    }

    #[test]
    fn test_snapshot_aad_binds_coverage_counter() {
        let manager = MemoryManager::default();
        let key = EncryptedKey::new(&[13u8; 32]).unwrap();
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "coverage",
            manager,
            Some(key),
            Arc::new(CounterState::default()),
        )
        .unwrap();
        store.persist(&CounterEvent(1)).unwrap();
        let state = CounterState { value: 1 };
        store.snapshot(&state).unwrap();
        let mut raw = store.states.get().unwrap();
        // The coverage prefix is the first 8 bytes of the payload. Changing
        // it changes the AAD, so the tag must fail even though the embedded
        // counter is still authentic.
        raw[8..16].copy_from_slice(&99u64.to_le_bytes());
        store.states.put(&raw).unwrap();
        assert!(matches!(
            store.get_state(),
            Err(Error::Store {
                operation: StoreOperation::DecryptData,
                ..
            })
        ));
    }

    #[test]
    fn test_event_counter_overflow_fails_before_writing() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "overflow",
            manager.clone(),
            None,
            initial,
        )
        .unwrap();
        store.event_counter = u64::MAX;
        let err = store.persist(&CounterEvent(1)).unwrap_err();
        assert!(matches!(err, Error::Store { .. }));
        assert_eq!(store.event_counter, u64::MAX);
        let collection = manager
            .create_collection("store_events", "overflow")
            .unwrap();
        assert!(
            Collection::last(&collection).unwrap().is_none(),
            "no partial event"
        );
    }

    #[test]
    fn test_high_water_mark_detects_deleted_suffix() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "highwater",
            manager.clone(),
            None,
            Arc::clone(&initial),
        )
        .unwrap();
        store.persist(&CounterEvent(1)).unwrap();
        store.persist(&CounterEvent(2)).unwrap();
        store.snapshot(&CounterState { value: 3 }).unwrap();
        store.persist(&CounterEvent(3)).unwrap();
        store.persist(&CounterEvent(4)).unwrap();
        assert_eq!(store.event_counter, 4);

        let mut events = manager
            .create_collection("store_events", "highwater")
            .unwrap();
        Collection::del(&mut events, &format!("{:020}", 2)).unwrap();
        Collection::del(&mut events, &format!("{:020}", 3)).unwrap();

        let err = match StoreEngine::<CounterActor>::test_new(
            "store",
            "highwater",
            manager,
            None,
            initial,
        ) {
            Ok(_) => panic!("a deleted suffix must not reopen as a valid log"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::Store { .. }));
    }

    #[test]
    fn test_recovery_uses_persisted_baseline_not_live_state() {
        let manager = MemoryManager::default();
        let baseline = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new_with_baseline(
            "store",
            "baseline",
            manager.clone(),
            None,
            Arc::clone(&baseline),
            Some(Arc::clone(&baseline)),
        )
        .unwrap();
        store.persist(&CounterEvent(10)).unwrap();
        assert_eq!(store.event_counter, 1);

        // Simulate a restart where the live actor already holds state 10:
        // recovery must replay from the coverage-0 baseline, not from 10.
        let live = Arc::new(CounterState { value: 10 });
        let mut restarted =
            StoreEngine::<CounterActor>::test_new_with_baseline(
                "store",
                "baseline",
                manager,
                None,
                live,
                Some(baseline),
            )
            .unwrap();
        let recovered = restarted.recover().unwrap().expect("state");
        assert_eq!(recovered.value, 10, "event must be applied exactly once");
        assert_eq!(restarted.event_counter, 1);
    }

    #[test]
    fn test_poisoned_store_rejects_mutations() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store", "poison", manager, None, initial,
        )
        .unwrap();
        store.poisoned = Some("injected compensation failure".to_owned());
        assert!(matches!(
            store.persist(&CounterEvent(1)),
            Err(Error::Poisoned { .. })
        ));
        assert!(matches!(
            store.snapshot(&CounterState { value: 1 }),
            Err(Error::Poisoned { .. })
        ));
        assert!(matches!(store.purge(), Err(Error::Poisoned { .. })));
        assert!(matches!(
            store.snapshot_if_needed(),
            Err(Error::Poisoned { .. })
        ));
    }

    #[test]
    fn test_non_canonical_event_key_is_rejected() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let store = StoreEngine::<CounterActor>::test_new(
            "store",
            "canonical",
            manager.clone(),
            None,
            initial,
        )
        .unwrap();
        let mut events = manager
            .create_collection("store_events", "canonical")
            .unwrap();
        // 19 zeros and 21 zeros: neither is the canonical 20-digit key.
        Collection::put(&mut events, "0000000000000000000", &[1u8]).unwrap();
        Collection::put(&mut events, "000000000000000000000", &[2u8]).unwrap();
        assert!(matches!(
            store.events(0, 1),
            Err(Error::Store {
                operation: StoreOperation::GetEventsRange,
                ..
            })
        ));
    }

    #[test]
    fn test_record_size_limit_is_enforced() {
        assert!(record_size_ok(0));
        assert!(record_size_ok(MAX_RECORD_BYTES));
        assert!(!record_size_ok(MAX_RECORD_BYTES + 1));
    }

    #[test]
    fn test_displaced_store_cannot_snapshot_or_prune() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut old = StoreEngine::<CounterActor>::test_new(
            "store",
            "fenced",
            manager.clone(),
            None,
            Arc::clone(&initial),
        )
        .unwrap();
        old.persist(&CounterEvent(1)).unwrap();

        // A second store on the same prefix adopts a newer fence.
        let mut new = StoreEngine::<CounterActor>::test_new(
            "store", "fenced", manager, None, initial,
        )
        .unwrap();
        new.persist(&CounterEvent(2)).unwrap();

        assert!(matches!(
            old.snapshot(&CounterState { value: 1 }),
            Err(Error::Store { .. })
        ));
        old.state_counter = 1;
        old.prune_covered_events();
        // The new owner's event survives the displaced writer's prune.
        assert_eq!(new.event_counter, 2);
        assert_eq!(new.events(1, 1).unwrap().len(), 1);
    }

    #[test]
    fn test_purge_is_all_or_nothing_with_batch() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "purge",
            manager.clone(),
            None,
            Arc::clone(&initial),
        )
        .unwrap();
        store.persist(&CounterEvent(5)).unwrap();
        store.snapshot(&CounterState { value: 5 }).unwrap();
        store.purge().unwrap();
        assert_eq!(store.event_counter, 0);
        assert_eq!(store.state_counter, 0);

        let mut reopened = StoreEngine::<CounterActor>::test_new(
            "store", "purge", manager, None, initial,
        )
        .unwrap();
        let state = reopened.recover().unwrap().expect("purge baseline");
        assert_eq!(state.value, 0);
        assert_eq!(reopened.event_counter, 0);
    }
    #[test]
    fn test_metadata_without_snapshot_fails_instead_of_rolling_back() {
        let manager = MemoryManager::default();
        let initial = Arc::new(CounterState { value: 0 });
        let mut store = StoreEngine::<CounterActor>::test_new(
            "store",
            "missing_snapshot",
            manager.clone(),
            None,
            Arc::clone(&initial),
        )
        .unwrap();
        store.persist(&CounterEvent(1)).unwrap();
        store.snapshot(&CounterState { value: 1 }).unwrap();
        let mut states = manager
            .create_state("store_states", "missing_snapshot")
            .unwrap();
        State::del(&mut states).unwrap();

        assert!(matches!(
            StoreEngine::<CounterActor>::test_new(
                "store",
                "missing_snapshot",
                manager,
                None,
                initial,
            ),
            Err(Error::Store {
                operation: StoreOperation::Recover,
                ..
            })
        ));
    }
    #[cfg(feature = "prometheus")]
    #[test]
    fn test_command_metrics_update_pending_once_per_operation() {
        let metrics = Arc::new(crate::metrics::StoreMetrics::new());
        let mut store = StoreEngine::<CounterActor>::new(
            "store",
            "metrics_once",
            MemoryManager::default(),
            None,
            Arc::new(CounterState { value: 0 }),
            StoreMetricsConfig::new(Some(metrics), "/user/metrics-once"),
        )
        .expect("store");
        store
            .pending_metric_updates
            .store(0, std::sync::atomic::Ordering::SeqCst);

        let result = store
            .execute(StoreCommand::Persist {
                event: Arc::new(CounterEvent(1)),
                state: Arc::new(CounterState { value: 1 }),
                snapshot_every: Some(1),
            })
            .expect("persist");
        assert!(matches!(result, StoreResponse::Persisted));
        assert_eq!(
            store
                .pending_metric_updates
                .load(std::sync::atomic::Ordering::SeqCst),
            1,
            "persist with automatic snapshot must update pending once"
        );

        store
            .pending_metric_updates
            .store(0, std::sync::atomic::Ordering::SeqCst);
        let result = store.execute(StoreCommand::Recover).expect("recover");
        assert!(matches!(result, StoreResponse::State(Some(_))));
        assert_eq!(
            store
                .pending_metric_updates
                .load(std::sync::atomic::Ordering::SeqCst),
            1,
            "recover must update pending once"
        );

        store
            .pending_metric_updates
            .store(0, std::sync::atomic::Ordering::SeqCst);
        store
            .execute(StoreCommand::Snapshot(Arc::new(CounterState {
                value: 1,
            })))
            .expect("snapshot");
        assert_eq!(
            store
                .pending_metric_updates
                .load(std::sync::atomic::Ordering::SeqCst),
            1,
            "snapshot command must update pending once"
        );
    }

    #[test]
    fn test_state_compare_and_swap_has_one_winner() {
        let manager = MemoryManager::default();
        let state = manager.create_state("cas_state", "p").unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let mut handles = Vec::new();
        for value in [b"a".as_slice(), b"b".as_slice()] {
            let mut state = state.clone();
            let barrier = Arc::clone(&barrier);
            let value = value.to_vec();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                state.compare_and_swap(None, &value).unwrap()
            }));
        }
        barrier.wait();
        let mut wins = 0;
        for handle in handles {
            if handle.join().expect("thread") {
                wins += 1;
            }
        }
        assert_eq!(wins, 1, "exactly one compare-and-swap may create the row");
    }
}
