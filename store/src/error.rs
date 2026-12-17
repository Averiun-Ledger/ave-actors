//! Error types for the store system.

use ave_actors_actor::Error as ActorError;
use std::fmt;
use thiserror::Error;

/// Canonical store operations used for diagnostics and error reporting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreOperation {
    StoreInit,
    Persist,
    Snapshot,
    Recover,
    ApplyEvent,
    ApplyEventOnStop,
    GetEventsRange,
    GetLatestEvents,
    ParseEventKey,
    EncodeEvent,
    DecodeEvent,
    DecodeState,
    EncodeMetadata,
    DecodeMetadata,
    EncodeActor,
    ValidateKeyLength,
    EncryptData,
    DecryptKey,
    ValidateCiphertext,
    DecryptData,
    LastEvent,
    NextEventNumber,
    Purge,
    Delete,
    LockManagerData,
    LockData,
    LockConnection,
    WalCheckpoint,
    FlushWal,
    OpenConnection,
    Insert,
    ExecuteBatch,
    ListCf,
    ColumnAccess,
    RocksdbOperation,
    /// Failure creating a collection (event log) handle in a backend.
    CreateCollection,
    /// Failure creating a state (snapshot) handle in a backend.
    CreateState,
    /// Fencing check failed or could not be applied atomically.
    CheckFence,
    /// Store worker lifecycle, queue, or engine cleanup operation.
    Worker,
}

impl fmt::Display for StoreOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::StoreInit => "store_init",
            Self::Persist => "persist",
            Self::Snapshot => "snapshot",
            Self::Recover => "recover",
            Self::ApplyEvent => "apply_event",
            Self::ApplyEventOnStop => "apply_event_on_stop",
            Self::GetEventsRange => "get_events_range",
            Self::GetLatestEvents => "get_latest_events",
            Self::ParseEventKey => "parse_event_key",
            Self::EncodeEvent => "encode_event",
            Self::DecodeEvent => "decode_event",
            Self::DecodeState => "decode_state",
            Self::EncodeMetadata => "encode_metadata",
            Self::DecodeMetadata => "decode_metadata",
            Self::EncodeActor => "encode_actor",
            Self::ValidateKeyLength => "validate_key_length",
            Self::EncryptData => "encrypt_data",
            Self::DecryptKey => "decrypt_key",
            Self::ValidateCiphertext => "validate_ciphertext",
            Self::DecryptData => "decrypt_data",
            Self::LastEvent => "last_event",
            Self::NextEventNumber => "next_event_number",
            Self::Purge => "purge",
            Self::Delete => "delete",
            Self::LockManagerData => "lock_manager_data",
            Self::LockData => "lock_data",
            Self::LockConnection => "lock_connection",
            Self::WalCheckpoint => "wal_checkpoint",
            Self::FlushWal => "flush_wal",
            Self::OpenConnection => "open_connection",
            Self::Insert => "insert",
            Self::ExecuteBatch => "execute_batch",
            Self::ListCf => "list_cf",
            Self::ColumnAccess => "column_access",
            Self::RocksdbOperation => "rocksdb_operation",
            Self::CreateCollection => "create_collection",
            Self::CreateState => "create_state",
            Self::CheckFence => "check_fence",
            Self::Worker => "worker",
        };
        f.write_str(value)
    }
}

/// Error type for the store system.
///
/// Equality is intentionally not implemented: variants carry free-text
/// reasons, so structural equality would be fragile. Match on variants
/// with `matches!` instead.
#[derive(Clone, Debug, Error)]
pub enum Error {
    /// The store could not be created or initialized.
    ///
    /// Returned when the underlying database cannot be opened or allocated.
    #[error("failed to create store: {reason}")]
    CreateStore { reason: String },

    /// Failed to retrieve data for `key` from the store.
    ///
    /// Indicates an I/O or backend error while reading; the key may exist but
    /// is not readable. Use [`EntryNotFound`](Error::EntryNotFound) when a key is simply absent.
    /// `code` carries an optional backend-specific numeric code (for example
    /// the SQLite extended result code) so read failures remain distinguishable
    /// without parsing `reason`.
    #[error("failed to get data for key '{key}': {reason}")]
    Get {
        key: String,
        reason: String,
        code: Option<i32>,
    },

    /// The requested `key` does not exist in the store.
    #[error("entry not found: {key}")]
    EntryNotFound { key: String },

    /// A store operation failed.
    ///
    /// `operation` identifies which operation failed (e.g. `persist`, `snapshot`);
    /// `reason` contains the underlying error message.
    /// `source` optionally holds the original [`ActorError`] when the failure
    /// originated in actor logic (e.g. during recovery replay).
    /// `code` carries an optional backend-specific numeric code (e.g. the
    /// SQLite result code) so callers can distinguish transient failures
    /// (retry) from corruption (abort) without parsing `reason`. It is `None`
    /// when the backend provides no code or when the error originates above
    /// the backend layer.
    #[error("store operation failed: {operation} - {reason}")]
    Store {
        operation: StoreOperation,
        reason: String,
        source: Option<ActorError>,
        code: Option<i32>,
    },

    /// The store detected an unrecoverable inconsistency while compensating
    /// a failed write. No further mutation is allowed: recovery must rebuild
    /// from the durable log.
    #[error("store is poisoned: {operation} refused: {reason}")]
    Poisoned {
        /// Operation that was attempted after poisoning.
        operation: StoreOperation,
        /// Original failure plus the failed compensation.
        reason: String,
    },

    /// Invalid store or database configuration supplied by the user.
    #[error("invalid configuration for {component}: {reason}")]
    InvalidConfiguration {
        /// Component affected (e.g. "MachineSpec").
        component: String,
        /// Human-readable reason.
        reason: String,
    },
}
