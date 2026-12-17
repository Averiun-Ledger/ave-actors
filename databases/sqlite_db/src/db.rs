//! # SQLite database backend.
//!
//! This module contains the SQLite database backend implementation.
//!

use ave_actors_store::{
    Error, StoreOperation,
    config::{MachineSpec, resolve_spec},
    database::{
        BatchOp, BatchWrite, Collection, DbManager, Durability, PurgeScope,
        State, rotate_fence_generation, validate_key_prefix,
    },
};

use rusqlite::{
    Connection, Error as SqliteError, OpenFlags, OptionalExtension, params,
};
use tracing::{debug, error, info, warn};

use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::{Arc, Condvar, Mutex, atomic::AtomicBool},
    time::{Duration, Instant},
};
use std::{fs, path::Path};

type EntryIterator = Box<dyn Iterator<Item = Result<(String, Vec<u8>), Error>>>;
type TableSchema = &'static [(&'static str, &'static str, i64)];
const ITER_CHUNK_SIZE: usize = 1_000;

/// How long a `checkout` waits for a connection before failing instead of
/// parking the caller forever. Bounded waits turn pool exhaustion into a
/// visible, supervisable error rather than a silent worker stall.
const DEFAULT_CHECKOUT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long `stop` waits for checked-out connections to return before
/// giving up instead of hanging shutdown forever.
const POOL_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// Share of host RAM budgeting all pooled connection page caches together.
const POOL_RAM_BUDGET_PERCENT: u64 = 6;

/// Preformatted SQL statements for one immutable table name.
///
/// Creating a table/handle builds this once; hot paths then reuse the strings
/// with `Connection::prepare_cached` instead of formatting SQL per operation.
struct SqliteStatements {
    table: String,
    state_get: String,
    state_put: String,
    state_delete: String,
    state_cas_update: String,
    state_cas_insert: String,
    collection_get: String,
    collection_put: String,
    collection_delete: String,
    collection_purge: String,
    collection_last: String,
    collection_exists: String,
    collection_range_from_asc: String,
    collection_range_from_desc: String,
    collection_range_all_asc: String,
    collection_range_all_desc: String,
    collection_del_range: String,
    iter_first_asc: String,
    iter_first_desc: String,
    iter_next_asc: String,
    iter_next_desc: String,
    range_iter_first_asc: String,
    range_iter_first_desc: String,
    range_iter_next_asc: String,
    range_iter_next_desc: String,
    check_fence: String,
}

impl SqliteStatements {
    fn new(table: &str) -> Self {
        Self {
            table: table.to_owned(),
            state_get: format!("SELECT value FROM {table} WHERE prefix = ?1"),
            state_put: format!(
                "INSERT OR REPLACE INTO {table} (prefix, value) \
                 VALUES (?1, ?2)"
            ),
            state_delete: format!("DELETE FROM {table} WHERE prefix = ?1"),
            state_cas_update: format!(
                "UPDATE {table} SET value = ?1 WHERE prefix = ?2 AND \
                 value = ?3"
            ),
            state_cas_insert: format!(
                "INSERT INTO {table} (prefix, value) VALUES (?1, ?2) \
                 ON CONFLICT(prefix) DO NOTHING"
            ),
            collection_get: format!(
                "SELECT value FROM {table} WHERE prefix = ?1 AND sn = ?2"
            ),
            collection_put: format!(
                "INSERT OR REPLACE INTO {table} (prefix, sn, value) \
                 VALUES (?1, ?2, ?3)"
            ),
            collection_delete: format!(
                "DELETE FROM {table} WHERE prefix = ?1 AND sn = ?2"
            ),
            collection_purge: format!("DELETE FROM {table} WHERE prefix = ?1"),
            collection_last: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 ORDER BY sn DESC LIMIT 1"
            ),
            collection_exists: format!(
                "SELECT sn FROM {table} WHERE prefix = ?1 AND sn = ?2"
            ),
            collection_range_from_asc: format!(
                "SELECT value FROM {table} WHERE prefix = ?1 AND sn > ?2 \
                 ORDER BY sn ASC LIMIT ?3"
            ),
            collection_range_from_desc: format!(
                "SELECT value FROM {table} WHERE prefix = ?1 AND sn < ?2 \
                 ORDER BY sn DESC LIMIT ?3"
            ),
            collection_range_all_asc: format!(
                "SELECT value FROM {table} WHERE prefix = ?1 \
                 ORDER BY sn ASC LIMIT ?2"
            ),
            collection_range_all_desc: format!(
                "SELECT value FROM {table} WHERE prefix = ?1 \
                 ORDER BY sn DESC LIMIT ?2"
            ),
            collection_del_range: format!(
                "DELETE FROM {table} WHERE prefix = ?1 AND sn >= ?2 \
                 AND sn <= ?3"
            ),
            iter_first_asc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 ORDER BY sn ASC LIMIT {ITER_CHUNK_SIZE}"
            ),
            iter_first_desc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 ORDER BY sn DESC LIMIT {ITER_CHUNK_SIZE}"
            ),
            iter_next_asc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 AND sn > ?2 ORDER BY sn ASC LIMIT {ITER_CHUNK_SIZE}"
            ),
            iter_next_desc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 AND sn < ?2 ORDER BY sn DESC LIMIT {ITER_CHUNK_SIZE}"
            ),
            range_iter_first_asc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 AND sn >= ?2 AND sn <= ?3 ORDER BY sn ASC \
                 LIMIT {ITER_CHUNK_SIZE}"
            ),
            range_iter_first_desc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 AND sn >= ?2 AND sn <= ?3 ORDER BY sn DESC \
                 LIMIT {ITER_CHUNK_SIZE}"
            ),
            range_iter_next_asc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 AND sn >= ?2 AND sn <= ?3 AND sn > ?4 \
                 ORDER BY sn ASC LIMIT {ITER_CHUNK_SIZE}"
            ),
            range_iter_next_desc: format!(
                "SELECT sn, value FROM {table} WHERE prefix = ?1 \
                 AND sn >= ?2 AND sn <= ?3 AND sn < ?4 \
                 ORDER BY sn DESC LIMIT {ITER_CHUNK_SIZE}"
            ),
            check_fence: format!("SELECT value FROM {table} WHERE prefix = ?1"),
        }
    }
}

/// Builds a store error from a rusqlite failure, preserving the SQLite
/// extended result code so callers can distinguish transient lock
/// contention (retry) from corruption or misuse (abort) without parsing
/// `reason`.
fn sqlite_store_error(operation: StoreOperation, error: SqliteError) -> Error {
    let code = error.sqlite_extended_error_code();
    Error::Store {
        source: None,
        operation,
        reason: format!("{}", error),
        code,
    }
}

/// Builds a read error while preserving the SQLite extended result code.
fn sqlite_get_error(key: String, error: SqliteError) -> Error {
    match error {
        SqliteError::QueryReturnedNoRows => Error::EntryNotFound { key },
        other => {
            let code = other.sqlite_extended_error_code();
            Error::Get {
                key,
                reason: format!("{}", other),
                code,
            }
        }
    }
}

/// Failure modes while configuring a SQLite connection.
#[derive(Debug)]
enum PragmaError {
    Sqlite(SqliteError),
    JournalMode(String),
}

impl std::fmt::Display for PragmaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlite(error) => write!(f, "{error}"),
            Self::JournalMode(mode) => write!(
                f,
                "SQLite WAL journal mode is required but effective mode is '{mode}'"
            ),
        }
    }
}

impl PragmaError {
    fn into_store_error(self) -> Error {
        match self {
            Self::Sqlite(error) => {
                sqlite_store_error(StoreOperation::ExecuteBatch, error)
            }
            Self::JournalMode(mode) => Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ExecuteBatch,
                reason: format!(
                    "SQLite WAL journal mode is required but effective mode \
                     is '{mode}'"
                ),
            },
        }
    }
}

fn require_wal_mode(conn: &Connection) -> Result<(), PragmaError> {
    let mode: String = conn
        .query_row("PRAGMA journal_mode", (), |row| row.get(0))
        .map_err(PragmaError::Sqlite)?;
    if mode.eq_ignore_ascii_case("wal") {
        Ok(())
    } else {
        Err(PragmaError::JournalMode(mode))
    }
}

/// Re-labels a store error without dropping its structured backend code.
fn with_sqlite_operation(operation: StoreOperation, error: Error) -> Error {
    match error {
        Error::Store {
            reason,
            source,
            code,
            ..
        } => Error::Store {
            source,
            operation,
            reason,
            code,
        },
        other => other,
    }
}

/// SQLite database manager for persistent actor storage.
/// Manages SQLite database connections and provides factory methods
/// for creating collections (event storage) and state storage (snapshots).
///
/// # Storage Model
///
/// - **Collections**: SQLite tables with (prefix, sn, value) schema
/// - **State**: SQLite tables with (prefix, value) schema
/// - **Connection**: Administrative connection in the manager plus a shared
///   connection pool sized from machine specs.
///
#[derive(Clone)]
pub struct SqliteManager {
    /// Administrative SQLite connection for DDL and shutdown maintenance.
    admin_conn: Arc<Mutex<Connection>>,
    /// Shared connection pool for all actor handles.
    pool: Arc<SqlitePool>,
    /// Test-only ownership of the database directory, so a fixture is
    /// removed when the manager (and its clones) drop.
    #[cfg(test)]
    temp_dir: Option<Arc<tempfile::TempDir>>,
}

/// Internal connection pool.
///
/// The pool is elastic: it creates connections on demand but never retains
/// more than `max_size` total connections, and shrinks idle connections
/// above `idle_keep` on checkin so bursts do not pin page cache forever.
/// This matches the actor model where database access is sporadic — actors
/// keep state in memory and only touch persistence during recovery, persist,
/// or snapshot.
///
/// Creation is bounded: if `max_size` connections already exist (idle or
/// checked-out), `checkout` waits up to `checkout_timeout` and then fails
/// instead of parking the caller forever. Failures are loud (error +
/// warning with pool stats) so exhaustion surfaces in supervision instead
/// of stalling workers silently.
///
/// The blocking is synchronous (`Mutex` + `Condvar`): while waiting, the
/// calling thread is parked instead of yielding, so on an async runtime it
/// holds a worker thread for at most `checkout_timeout`. `max_size` is
/// sized from the host (CPU and RAM) to keep this bounded; checkout scopes
/// must stay short so connections return promptly and the runtime is not
/// stalled.
struct SqlitePool {
    path: PathBuf,
    durability: Durability,
    tuning: SqliteTuning,
    max_size: usize,
    /// Idle connections retained on checkin; extras are closed (`total`
    /// decremented) instead of accumulating page cache.
    idle_keep: usize,
    checkout_timeout: Duration,
    /// Rejects new checkouts once shutdown begins.
    closing: AtomicBool,
    /// Test-only ownership of the database directory (dropped with the
    /// manager/pool; never read directly).
    #[cfg(test)]
    #[allow(dead_code)]
    temp_dir: Option<Arc<tempfile::TempDir>>,
    state: Mutex<PoolState>,
    condvar: Condvar,
}

struct PoolState {
    available: Vec<Connection>,
    total: usize,
}

/// A connection checked out from the pool.
///
/// On drop the connection is returned to the pool's idle set (see
/// `SqlitePool::checkin` for the defensive discard fallback).
struct PooledConnection {
    conn: std::mem::ManuallyDrop<Connection>,
    pool: Arc<SqlitePool>,
    /// Set when the connection may still be inside a failed transaction.
    discard: bool,
}

impl std::ops::Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        // `conn` is never moved out while `self` is alive; Drop is the only
        // place that consumes it, and Drop cannot run concurrently with Deref.
        &self.conn
    }
}

impl std::ops::DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // Same invariant as `Deref`: the connection is present until Drop.
        &mut self.conn
    }
}

impl PooledConnection {
    /// Marks the connection unsafe to reuse (for example after a failed
    /// ROLLBACK left it inside a transaction).
    const fn discard_on_drop(&mut self) {
        self.discard = true;
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        // SAFETY: `conn` is only accessed through Deref/DerefMut while `self`
        // is alive, and this is the only place that moves it out. After this
        // call the value is no longer used, satisfying ManuallyDrop's contract.
        let conn = unsafe { std::mem::ManuallyDrop::take(&mut self.conn) };
        if let Err(err) = self.pool.checkin(conn, self.discard) {
            error!(
                error = %err,
                "Failed to return SQLite connection to pool on drop"
            );
        }
    }
}

impl SqlitePool {
    fn closing_error() -> Error {
        Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::OpenConnection,
            reason: "SQLite manager is shutting down; checkout refused"
                .to_owned(),
        }
    }

    /// Obtains a connection from the pool, creating a new one only if the
    /// total number of connections (idle + checked-out) is below `max_size`.
    ///
    /// Waits up to `checkout_timeout` for a slot instead of blocking
    /// forever; on timeout returns an error carrying pool stats so the
    /// caller can back off or escalate through supervision.
    fn checkout(self: &Arc<Self>) -> Result<PooledConnection, Error> {
        if self.closing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Self::closing_error());
        }
        let deadline = Instant::now() + self.checkout_timeout;
        let mut state = self.state.lock().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockManagerData,
            reason: format!("connection pool mutex poisoned: {}", e),
        })?;

        // Wait until an idle connection is available or we have a free slot.
        while state.available.is_empty() && state.total >= self.max_size {
            if self.closing.load(std::sync::atomic::Ordering::SeqCst) {
                drop(state);
                return Err(Self::closing_error());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let (total, idle) = (state.total, state.available.len());
                drop(state);
                warn!(
                    total = total,
                    idle = idle,
                    max_size = self.max_size,
                    timeout_ms = self.checkout_timeout.as_millis(),
                    "SQLite pool exhausted: checkout timed out"
                );
                return Err(Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockManagerData,
                    reason: format!(
                        "SQLite connection pool exhausted: {} total, {} \
                         idle, max {}; checkout timed out after {:?}",
                        total, idle, self.max_size, self.checkout_timeout
                    ),
                });
            }
            let (guard, _wait) = self
                .condvar
                .wait_timeout(state, remaining)
                .map_err(|e| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockManagerData,
                    reason: format!("connection pool condvar poisoned: {}", e),
                })?;
            state = guard;
        }

        if self.closing.load(std::sync::atomic::Ordering::SeqCst) {
            drop(state);
            return Err(Self::closing_error());
        }

        if let Some(conn) = state.available.pop() {
            return Ok(PooledConnection {
                conn: std::mem::ManuallyDrop::new(conn),
                pool: self.clone(),
                discard: false,
            });
        }

        // We have a slot to create a new connection. The slot (`total`)
        // is reserved under the lock; the I/O itself runs outside it so
        // open latency never blocks other pool users.
        state.total += 1;
        drop(state);

        if self.closing.load(std::sync::atomic::Ordering::SeqCst) {
            let mut state =
                self.state.lock().map_err(|poison| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockManagerData,
                    reason: format!(
                        "connection pool mutex poisoned: {}",
                        poison
                    ),
                })?;
            state.total = state.total.saturating_sub(1);
            drop(state);
            self.condvar.notify_all();
            return Err(Self::closing_error());
        }

        let conn = match open_with_tuning(
            &self.path,
            self.durability,
            self.tuning,
            deadline,
            false,
        ) {
            Ok(conn) => conn,
            Err(e) => {
                let mut state =
                    self.state.lock().map_err(|poison| Error::Store {
                        source: None,
                        code: None,
                        operation: StoreOperation::LockManagerData,
                        reason: format!(
                            "connection pool mutex poisoned: {}",
                            poison
                        ),
                    })?;
                state.total -= 1;
                drop(state);
                self.condvar.notify_one();
                return Err(e);
            }
        };

        if self.closing.load(std::sync::atomic::Ordering::SeqCst) {
            drop(conn);
            let mut state =
                self.state.lock().map_err(|poison| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockManagerData,
                    reason: format!(
                        "connection pool mutex poisoned: {}",
                        poison
                    ),
                })?;
            state.total = state.total.saturating_sub(1);
            drop(state);
            self.condvar.notify_all();
            return Err(Self::closing_error());
        }

        Ok(PooledConnection {
            conn: std::mem::ManuallyDrop::new(conn),
            pool: self.clone(),
            discard: false,
        })
    }

    /// Returns a connection to the idle set.
    ///
    /// Idle connections above `idle_keep` are closed instead of retained
    /// (`total` decremented) so load bursts do not pin a full pool of page
    /// caches afterwards. The `total` discard also covers any future
    /// invariant break; this `Drop` path never panics.
    fn checkin(&self, conn: Connection, discard: bool) -> Result<(), Error> {
        let mut state = self.state.lock().map_err(|poison| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockManagerData,
            reason: format!("connection pool mutex poisoned: {}", poison),
        })?;
        let closing = self.closing.load(std::sync::atomic::Ordering::SeqCst);
        if !discard
            && !closing
            && state.available.len() < self.idle_keep.min(self.max_size)
        {
            state.available.push(conn);
        } else {
            // Shrink idle above keep, close everything after shutdown, or
            // cover any accounting break: never underflow `total` (this runs
            // in `Drop`, which must not panic).
            state.total = state.total.checked_sub(1).unwrap_or_else(|| {
                error!("SQLite pool accounting underflow on checkin");
                0
            });
        }
        drop(state);
        if closing {
            self.condvar.notify_all();
        } else {
            self.condvar.notify_one();
        }
        Ok(())
    }

    /// Wait until all checked-out connections have been returned, or fail
    /// after `timeout` instead of hanging shutdown forever.
    fn drain(&self, timeout: Duration) -> Result<(), Error> {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockManagerData,
            reason: format!("connection pool mutex poisoned: {}", e),
        })?;
        while state.total != state.available.len() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let (total, idle) = (state.total, state.available.len());
                drop(state);
                error!(
                    total = total,
                    idle = idle,
                    timeout_ms = timeout.as_millis(),
                    "SQLite pool drain timed out with connections still \
                     checked out"
                );
                return Err(Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockManagerData,
                    reason: format!(
                        "SQLite pool drain timed out after {:?} with {} of \
                         {} connections still checked out",
                        timeout,
                        total.saturating_sub(idle),
                        total
                    ),
                });
            }
            let (guard, _wait) = self
                .condvar
                .wait_timeout(state, remaining)
                .map_err(|e| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockManagerData,
                    reason: format!("connection pool condvar poisoned: {}", e),
                })?;
            state = guard;
        }
        drop(state);
        Ok(())
    }
}

impl SqliteManager {
    fn validate_identifier(identifier: &str) -> Result<(), Error> {
        let mut chars = identifier.chars();
        let Some(first) = chars.next() else {
            return Err(Error::CreateStore {
                reason: "invalid SQLite identifier: empty".to_owned(),
            });
        };

        let valid_start = first == '_' || first.is_ascii_alphabetic();
        let valid_rest =
            chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric());

        if valid_start && valid_rest {
            return Ok(());
        }

        Err(Error::CreateStore {
            reason: format!(
                "invalid SQLite identifier '{identifier}': allowed pattern is [A-Za-z_][A-Za-z0-9_]*"
            ),
        })
    }

    /// Verifies the physical schema of an existing table.
    ///
    /// `CREATE TABLE IF NOT EXISTS` silently accepts a table created with a
    /// different shape; the first write then fails deep in the backend. Check
    /// columns and primary-key order up front instead.
    fn validate_table_schema(
        conn: &Connection,
        table: &str,
        expected: &[(&str, &str, i64)],
    ) -> Result<(), Error> {
        let pragma = format!("PRAGMA table_info({table})");
        let mut stmt = conn
            .prepare(&pragma)
            .map_err(|e| sqlite_store_error(StoreOperation::CreateState, e))?;
        let rows = stmt
            .query_map((), |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| sqlite_store_error(StoreOperation::CreateState, e))?;
        let mut actual = Vec::new();
        for row in rows {
            actual.push(row.map_err(|e| {
                sqlite_store_error(StoreOperation::CreateState, e)
            })?);
        }
        if actual.len() != expected.len() {
            return Err(Error::CreateStore {
                reason: format!(
                    "table '{table}' has {} columns, expected {}",
                    actual.len(),
                    expected.len()
                ),
            });
        }
        for (
            (name, expected_type, pk),
            (actual_name, actual_type, actual_pk),
        ) in expected.iter().zip(actual.iter())
        {
            if name != actual_name
                || !expected_type.eq_ignore_ascii_case(actual_type)
                || pk != actual_pk
            {
                return Err(Error::CreateStore {
                    reason: format!(
                        "table '{table}' schema mismatch: expected \
                         ({name}, {expected_type}, pk {pk}), found \
                         ({actual_name}, {actual_type}, pk {actual_pk})"
                    ),
                });
            }
        }
        Ok(())
    }

    /// Checks that `table` either does not exist (returns `false`) or has
    /// exactly `expected` schema (returns `true`). Incompatible tables fail
    /// with a purge-scoped error without modifying any rows.
    fn validate_purge_table(
        conn: &Connection,
        table: &str,
        expected: &[(&str, &str, i64)],
    ) -> Result<bool, Error> {
        let exists: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' \
                 AND name = ?1",
                params![table],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| sqlite_store_error(StoreOperation::Purge, e))?;
        if exists.is_none() {
            return Ok(false);
        }
        Self::validate_table_schema(conn, table, expected).map_err(|err| {
            let (reason, code) = match err {
                Error::CreateStore { reason } => (reason, None),
                Error::Store { reason, code, .. } => (reason, code),
                other => (other.to_string(), None),
            };
            Error::Store {
                source: None,
                operation: StoreOperation::Purge,
                reason: format!(
                    "purge scope table '{table}' failed schema validation: \
                     {reason}"
                ),
                code,
            }
        })?;
        Ok(true)
    }

    /// Creates a new SQLite database manager.
    /// Opens or creates a SQLite database file at the specified path.
    ///
    /// # Arguments
    ///
    /// * `path` - Directory holding the database file. Unlike
    ///   `RocksDbManager::new` (which opens `path` itself as the database
    ///   directory), the SQLite file is created as `path/database.db`.
    ///   The database file will be named "database.db" within this directory.
    /// * `durability` - [`Durability::Sync`] fsyncs every write
    ///   (`synchronous=FULL`); [`Durability::Relaxed`] lets the OS delay
    ///   durability (`synchronous=NORMAL`, faster, small window of loss on
    ///   power cut).
    ///
    /// # Returns
    ///
    /// Returns a new SqliteManager instance.
    ///
    /// # Errors
    ///
    /// Returns Error::CreateStore if:
    /// - The directory cannot be created
    /// - The SQLite connection cannot be opened
    ///
    pub fn new(
        path: &Path,
        durability: Durability,
        spec: Option<MachineSpec>,
    ) -> Result<Self, Error> {
        info!("Creating SQLite database manager");
        if !path.exists() {
            debug!("Path does not exist, creating it");
            fs::create_dir_all(path).map_err(|e| {
                error!(path = %path.display(), error = %e, "Failed to create SQLite directory");
                Error::CreateStore {
                    reason: format!(
                    "fail SQLite create directory: {}",
                    e
                ),
                }
            })?;
        }

        let db_path = path.join("database.db");

        let spec = resolve_spec(spec).map_err(|e| {
            error!(error = %e, "Invalid machine spec for SQLite manager");
            e
        })?;
        let tuning = tuning_for_ram(spec.ram_mb);
        info!(
            "SQLite tuning: ram_mb={}, cpu_cores={}",
            spec.ram_mb, spec.cpu_cores
        );

        debug!("Opening SQLite connection");
        let conn = open_with_tuning(
            &db_path,
            durability,
            tuning,
            Instant::now() + DEFAULT_CHECKOUT_TIMEOUT,
            true,
        )
        .map_err(|e| {
            error!(path = %db_path.display(), error = %e, "Failed to open SQLite connection");
            Error::CreateStore { reason: format!("fail SQLite open connection: {}", e) }
        })?;

        // Pool size: 1× vCPU, clamped between 4 and 16 — then capped by
        // RAM so the pooled page caches stay within budget. SQLite is
        // single-writer and each connection carries its own page cache,
        // so excess connections hurt more than help.
        let cache_mb_per_conn = (-tuning.cache_size_kb / 1024).max(1) as u64;
        let ram_cap =
            (spec.ram_mb * POOL_RAM_BUDGET_PERCENT / 100 / cache_mb_per_conn)
                .clamp(1, 16);
        let max_size =
            (spec.cpu_cores.clamp(4, 16) as u64).min(ram_cap) as usize;
        info!(
            "SQLite connection pool size: {} (cpu clamp {}, ram cap {} \
             from {} MB host / {} MB per connection)",
            max_size,
            spec.cpu_cores.clamp(4, 16),
            ram_cap,
            spec.ram_mb,
            cache_mb_per_conn
        );

        let pool = Arc::new(SqlitePool {
            path: db_path,
            durability,
            tuning,
            max_size,
            idle_keep: max_size.div_ceil(2).max(1),
            checkout_timeout: DEFAULT_CHECKOUT_TIMEOUT,
            closing: AtomicBool::new(false),
            #[cfg(test)]
            temp_dir: None,
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });

        debug!("SQLite database manager created successfully");
        Ok(Self {
            admin_conn: Arc::new(Mutex::new(conn)),
            pool,
            #[cfg(test)]
            temp_dir: None,
        })
    }
}

impl DbManager<SqliteCollection, SqliteCollection> for SqliteManager {
    fn create_state(
        &self,
        identifier: &str,
        prefix: &str,
    ) -> Result<SqliteCollection, Error> {
        Self::validate_identifier(identifier)?;
        validate_key_prefix(prefix)?;
        if self.pool.closing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::CreateStore {
                reason: "SQLite manager is shutting down; state creation \
                         refused"
                    .to_owned(),
            });
        }
        let stmt = format!(
            "CREATE TABLE IF NOT EXISTS {} (prefix TEXT NOT NULL, value \
            BLOB NOT NULL, PRIMARY KEY (prefix))",
            identifier
        );

        {
            #[cfg(test)]
            pause_before_admin_lock_for_tests();
            let conn = self.admin_conn.lock().map_err(|e| {
                error!(error = %e, "Failed to acquire connection lock for state creation");
                Error::Store {
                source: None,
                code: None,
                    operation: StoreOperation::LockConnection,
                    reason: format!("{}", e),
                }
            })?;

            if self.pool.closing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::CreateStore {
                    reason: "SQLite manager is shutting down; state creation \
                             refused after acquiring the admin lock"
                        .to_owned(),
                });
            }

            conn.execute(stmt.as_str(), ()).map_err(|e| {
                error!(table = identifier, error = %e, "Failed to create state table");
                Error::CreateStore { reason: format!("fail SQLite create table: {}", e) }
            })?;
            Self::validate_table_schema(
                &conn,
                identifier,
                &[("prefix", "TEXT", 1), ("value", "BLOB", 0)],
            )?;
            drop(conn);
            if self.pool.closing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::CreateStore {
                    reason: "SQLite manager is shutting down; state creation \
                             refused before returning the handle"
                        .to_owned(),
                });
            }
        }

        debug!(table = identifier, prefix = prefix, "State table created");
        SqliteCollection::new(self.clone(), identifier, prefix)
    }

    fn create_collection(
        &self,
        identifier: &str,
        prefix: &str,
    ) -> Result<SqliteCollection, Error> {
        Self::validate_identifier(identifier)?;
        validate_key_prefix(prefix)?;
        if self.pool.closing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::CreateStore {
                reason: "SQLite manager is shutting down; collection creation \
                         refused"
                    .to_owned(),
            });
        }
        let stmt = format!(
            "CREATE TABLE IF NOT EXISTS {} (prefix TEXT NOT NULL, sn TEXT NOT NULL, value \
            BLOB NOT NULL, PRIMARY KEY (prefix, sn))",
            identifier
        );

        {
            #[cfg(test)]
            pause_before_admin_lock_for_tests();
            let conn = self.admin_conn.lock().map_err(|e| {
                error!(error = %e, "Failed to acquire connection lock for collection creation");
                Error::Store {
                source: None,
                code: None,
                    operation: StoreOperation::LockConnection,
                    reason: format!("{}", e),
                }
            })?;

            if self.pool.closing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::CreateStore {
                    reason: "SQLite manager is shutting down; collection \
                             creation refused after acquiring the admin lock"
                        .to_owned(),
                });
            }

            conn.execute(stmt.as_str(), ()).map_err(|e| {
                error!(table = identifier, error = %e, "Failed to create collection table");
                Error::CreateStore { reason: format!("fail SQLite create table: {}", e) }
            })?;
            Self::validate_table_schema(
                &conn,
                identifier,
                &[
                    ("prefix", "TEXT", 1),
                    ("sn", "TEXT", 2),
                    ("value", "BLOB", 0),
                ],
            )?;
            drop(conn);
            if self.pool.closing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::CreateStore {
                    reason: "SQLite manager is shutting down; collection \
                             creation refused before returning the handle"
                        .to_owned(),
                });
            }
        }

        debug!(
            table = identifier,
            prefix = prefix,
            "Collection table created"
        );
        SqliteCollection::new(self.clone(), identifier, prefix)
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        Some(Box::new(SqliteBatchWriter {
            manager: self.clone(),
            statements: Arc::new(Mutex::new(HashMap::new())),
        }))
    }

    fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
        // Validate everything before touching the database: a bad
        // identifier must fail without deleting anything.
        for scope in scopes {
            Self::validate_identifier(scope.store)?;
            validate_key_prefix(scope.prefix)?;
        }
        if scopes.is_empty() {
            return Ok(());
        }
        let mut conn = self.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for purge");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;
        conn.execute_batch("BEGIN IMMEDIATE").map_err(|e| {
            error!(error = %e, "Failed to begin purge transaction");
            sqlite_store_error(StoreOperation::Purge, e)
        })?;
        let result = (|| -> Result<(), Error> {
            for scope in scopes {
                // Missing tables mean the actor never persisted: skip them
                // without side-effect DDL. Existing tables are schema-
                // validated before deleting so incompatible external tables
                // fail and roll back with their rows untouched.
                let tables: [(&str, TableSchema); 3] = [
                    (
                        "_events",
                        &[
                            ("prefix", "TEXT", 1),
                            ("sn", "TEXT", 2),
                            ("value", "BLOB", 0),
                        ],
                    ),
                    ("_states", &[("prefix", "TEXT", 1), ("value", "BLOB", 0)]),
                    (
                        "_metadata",
                        &[("prefix", "TEXT", 1), ("value", "BLOB", 0)],
                    ),
                ];
                for (suffix, expected) in tables {
                    let table = format!("{}{}", scope.store, suffix);
                    if !Self::validate_purge_table(&conn, &table, expected)? {
                        continue;
                    }
                    conn.execute(
                        &format!(
                            "DELETE FROM {} WHERE prefix = ?1",
                            table
                        ),
                        params![scope.prefix],
                    )
                    .map_err(|e| {
                        error!(table = %table, error = %e, "Failed to purge scope");
                        sqlite_store_error(StoreOperation::Purge, e)
                    })?;
                }
                let fence_table = format!("{}_fence", scope.store);
                if !Self::validate_purge_table(
                    &conn,
                    &fence_table,
                    &[("prefix", "TEXT", 1), ("value", "BLOB", 0)],
                )? {
                    continue;
                }
                let current: Option<Vec<u8>> = conn
                    .query_row(
                        &format!(
                            "SELECT value FROM {} WHERE prefix = ?1",
                            fence_table
                        ),
                        params![scope.prefix],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|e| {
                        error!(table = %fence_table, error = %e, "Failed to read fence during purge");
                        sqlite_store_error(StoreOperation::Purge, e)
                    })?;
                if let Some(current) = current {
                    let next = rotate_fence_generation(Some(&current));
                    conn.execute(
                        &format!(
                            "INSERT OR REPLACE INTO {} (prefix, value) \
                             VALUES (?1, ?2)",
                            fence_table
                        ),
                        params![scope.prefix, next],
                    )
                    .map_err(|e| {
                        error!(table = %fence_table, error = %e, "Failed to rotate fence during purge");
                        sqlite_store_error(StoreOperation::Purge, e)
                    })?;
                }
            }
            Ok(())
        })();
        if result.is_err() {
            if rollback_transaction(&conn).is_err() {
                error!(
                    "Failed to roll back purge transaction; discarding connection"
                );
                conn.discard_on_drop();
            }
        } else if let Err(e) = commit_transaction(&conn) {
            error!(error = %e, "Failed to commit purge transaction");
            if rollback_transaction(&conn).is_err() {
                error!(
                    "Failed to roll back failed purge commit; discarding connection"
                );
                conn.discard_on_drop();
            }
            return Err(sqlite_store_error(StoreOperation::Purge, e));
        }
        result
    }

    fn stop_if_last(self) -> Result<(), Error> {
        // A cloned manager (or outstanding handle) shares the pool. Stopping
        // one store must not close a database still owned by another owner.
        if Arc::strong_count(&self.pool) > 1 {
            return Ok(());
        }
        self.stop()
    }

    fn stop(self) -> Result<(), Error> {
        debug!("Stopping SQLite manager, draining pool and flushing WAL");
        self.pool
            .closing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.pool.condvar.notify_all();
        self.pool.drain(POOL_STOP_TIMEOUT).map_err(|e| {
            error!(error = %e, "Failed to drain connection pool on stop");
            e
        })?;
        let conn = self.admin_conn.lock().map_err(|e| {
            error!(error = %e, "Failed to acquire connection lock on stop");
            Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockConnection,
                reason: format!("{}", e),
            }
        })?;
        let journal_mode: String = conn
            .query_row("PRAGMA journal_mode", (), |row| row.get(0))
            .map_err(|e| {
                error!(error = %e, "Failed to read SQLite journal mode on stop");
                sqlite_store_error(StoreOperation::WalCheckpoint, e)
            })?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            drop(conn);
            warn!(
                journal_mode = %journal_mode,
                "SQLite journal mode is not WAL at shutdown; skipping WAL \
                 checkpoint"
            );
            return Ok(());
        }
        conn.execute_batch("PRAGMA optimize;").map_err(|e| {
            error!(error = %e, "Failed to optimize on stop");
            sqlite_store_error(StoreOperation::WalCheckpoint, e)
        })?;
        // Verify the checkpoint instead of assuming it: with another
        // writer holding the WAL (or leftover pool connections), SQLite
        // reports busy=1 and the log is NOT truncated.
        let (busy, log_frames, checkpointed): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE);", (), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|e| {
                error!(error = %e, "Failed to checkpoint WAL on stop");
                sqlite_store_error(StoreOperation::WalCheckpoint, e)
            })?;
        drop(conn);
        if busy != 0 {
            warn!(
                busy = busy,
                log_frames = log_frames,
                checkpointed = checkpointed,
                "WAL checkpoint incomplete at shutdown (another writer \
                 holds the log); data remains durable in the WAL"
            );
        } else {
            debug!("SQLite WAL checkpoint complete");
        }
        Ok(())
    }
}

// Test-only switches forcing the next COMMIT/ROLLBACK to fail. Thread-local
// so parallel tests cannot consume each other's failpoint. The production
// build has no branch: the wrappers call `execute_batch` directly.
#[cfg(test)]
#[derive(Clone, Copy)]
enum PragmaOutcomeForTests {
    DatabaseBusy,
    SucceedAfterDeadline,
    WalDegraded,
}

#[cfg(test)]
thread_local! {
    static FAIL_COMMIT_FOR_TESTS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static FAIL_ROLLBACK_FOR_TESTS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static ADMIN_LOCK_BARRIER_FOR_TESTS: std::cell::RefCell<
        Option<Arc<std::sync::Barrier>>,
    > = const { std::cell::RefCell::new(None) };
    static COMMIT_BARRIER_FOR_TESTS: std::cell::RefCell<
        Option<Arc<std::sync::Barrier>>,
    > = const { std::cell::RefCell::new(None) };
    static PRAGMA_OUTCOME_FOR_TESTS: std::cell::Cell<
        Option<PragmaOutcomeForTests>,
    > = const { std::cell::Cell::new(None) };
    static PRAGMA_CALLS_FOR_TESTS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn arm_admin_lock_barrier_for_tests(barrier: Arc<std::sync::Barrier>) {
    ADMIN_LOCK_BARRIER_FOR_TESTS.with(|slot| {
        *slot.borrow_mut() = Some(barrier);
    });
}

#[cfg(test)]
fn pause_before_admin_lock_for_tests() {
    let barrier =
        ADMIN_LOCK_BARRIER_FOR_TESTS.with(|slot| slot.borrow_mut().take());
    if let Some(barrier) = barrier {
        // The first rendezvous proves that the factory is before the admin
        // lock. The second releases it only after stop has completed.
        barrier.wait();
        barrier.wait();
    }
}

#[cfg(test)]
fn arm_commit_barrier_for_tests(barrier: Arc<std::sync::Barrier>) {
    COMMIT_BARRIER_FOR_TESTS.with(|slot| {
        *slot.borrow_mut() = Some(barrier);
    });
}

#[cfg(test)]
fn wait_at_commit_barrier_for_tests() {
    let barrier =
        COMMIT_BARRIER_FOR_TESTS.with(|slot| slot.borrow_mut().take());
    if let Some(barrier) = barrier {
        barrier.wait();
    }
}

#[cfg(test)]
fn arm_pragma_outcome_for_tests(outcome: PragmaOutcomeForTests) {
    PRAGMA_CALLS_FOR_TESTS.with(|calls| calls.set(0));
    PRAGMA_OUTCOME_FOR_TESTS.with(|slot| slot.set(Some(outcome)));
}

#[cfg(test)]
fn clear_pragma_outcome_for_tests() {
    PRAGMA_OUTCOME_FOR_TESTS.with(|slot| slot.set(None));
}

#[cfg(test)]
fn pragma_calls_for_tests() -> usize {
    PRAGMA_CALLS_FOR_TESTS.with(std::cell::Cell::get)
}

#[cfg(test)]
fn pragma_outcome_for_tests(
    deadline: Instant,
) -> Option<Result<(), PragmaError>> {
    let outcome = PRAGMA_OUTCOME_FOR_TESTS.with(std::cell::Cell::get)?;
    PRAGMA_CALLS_FOR_TESTS.with(|calls| {
        calls.set(calls.get().saturating_add(1));
    });
    match outcome {
        PragmaOutcomeForTests::DatabaseBusy => {
            Some(Err(PragmaError::Sqlite(SqliteError::SqliteFailure(
                rusqlite::ffi::Error {
                    code: rusqlite::ffi::ErrorCode::DatabaseBusy,
                    extended_code: std::num::NonZero::new(
                        rusqlite::ffi::SQLITE_BUSY,
                    )
                    .expect("SQLITE_BUSY must be non-zero"),
                },
                Some("injected DatabaseBusy".to_owned()),
            ))))
        }
        PragmaOutcomeForTests::SucceedAfterDeadline => {
            let remaining = deadline.saturating_duration_since(Instant::now());
            std::thread::sleep(remaining + Duration::from_millis(1));
            Some(Ok(()))
        }
        PragmaOutcomeForTests::WalDegraded => {
            Some(Err(PragmaError::JournalMode("delete".to_owned())))
        }
    }
}

#[cfg(test)]
fn fail_commit_for_tests() -> bool {
    FAIL_COMMIT_FOR_TESTS.with(|flag| flag.replace(false))
}

#[cfg(test)]
fn arm_fail_commit_for_tests() {
    FAIL_COMMIT_FOR_TESTS.with(|flag| flag.set(true));
}

#[cfg(test)]
fn fail_rollback_for_tests() -> bool {
    FAIL_ROLLBACK_FOR_TESTS.with(|flag| flag.replace(false))
}

#[cfg(test)]
fn arm_fail_rollback_for_tests() {
    FAIL_ROLLBACK_FOR_TESTS.with(|flag| flag.set(true));
}

/// Runs COMMIT, optionally failing once for a test.
fn commit_transaction(conn: &Connection) -> Result<(), SqliteError> {
    #[cfg(test)]
    {
        wait_at_commit_barrier_for_tests();
        if fail_commit_for_tests() {
            return Err(SqliteError::ExecuteReturnedResults);
        }
    }
    conn.execute_batch("COMMIT")
}

/// Runs ROLLBACK, optionally failing once for a test.
fn rollback_transaction(conn: &Connection) -> Result<(), SqliteError> {
    #[cfg(test)]
    if fail_rollback_for_tests() {
        return Err(SqliteError::ExecuteReturnedResults);
    }
    conn.execute_batch("ROLLBACK")
}

/// Atomic multi-write handle over [`SqliteManager`]'s connection pool.
///
/// Holds one pooled connection for the whole batch and wraps every op in a
/// single `BEGIN IMMEDIATE .. COMMIT` transaction: either all rows are
/// durable or none are, including across crashes. `ROLLBACK` runs on every
/// error path so the connection never returns to the pool mid-transaction.
#[derive(Clone)]
struct SqliteBatchWriter {
    manager: SqliteManager,
    statements: Arc<Mutex<HashMap<String, Arc<SqliteStatements>>>>,
}

impl SqliteBatchWriter {
    fn statements_for(&self, table: &str) -> Arc<SqliteStatements> {
        let mut cache = self
            .statements
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(statements) = cache.get(table) {
            return Arc::clone(statements);
        }
        let statements = Arc::new(SqliteStatements::new(table));
        cache.insert(table.to_owned(), Arc::clone(&statements));
        statements
    }
}

impl BatchWrite for SqliteBatchWriter {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), Error> {
        if ops.is_empty() {
            return Ok(());
        }
        validate_key_prefix(prefix)?;
        for op in ops {
            match *op {
                BatchOp::PutEvent { collection, .. }
                | BatchOp::DeleteEventRange { collection, .. }
                | BatchOp::PurgeEvents { collection } => {
                    SqliteManager::validate_identifier(collection)?;
                }
                BatchOp::PutState { store, .. }
                | BatchOp::DeleteState { store }
                | BatchOp::CheckFence { store, .. } => {
                    SqliteManager::validate_identifier(store)?;
                }
            }
        }

        let mut conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for batch");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        conn.execute_batch("BEGIN IMMEDIATE").map_err(|e| {
            error!(error = %e, "Failed to begin batch transaction");
            sqlite_store_error(StoreOperation::ExecuteBatch, e)
        })?;

        let result = (|| -> Result<(), Error> {
            // Fence checks first: no mutation may happen before every
            // expected fence has been verified inside this transaction.
            for op in ops {
                if let BatchOp::CheckFence { store, expected } = *op {
                    let statements = self.statements_for(store);
                    let mut stmt = conn
                        .prepare_cached(&statements.check_fence)
                        .map_err(|e| {
                            error!(table = store, error = %e, "Failed to prepare fence query in batch");
                            sqlite_store_error(StoreOperation::CheckFence, e)
                        })?;
                    let current: Option<Vec<u8>> = stmt
                        .query_row(params![prefix], |row| row.get(0))
                        .optional()
                        .map_err(|e| {
                            error!(table = store, error = %e, "Failed to read fence in batch");
                            sqlite_store_error(StoreOperation::CheckFence, e)
                        })?;
                    if current.as_deref() != Some(expected) {
                        return Err(Error::Store {
                            source: None,
                            code: None,
                            operation: StoreOperation::CheckFence,
                            reason: "store fenced by a newer generation or \
                                     missing fence"
                                .to_owned(),
                        });
                    }
                }
            }
            for op in ops {
                match *op {
                    BatchOp::CheckFence { .. } => {}
                    BatchOp::DeleteState { store } => {
                        let statements = self.statements_for(store);
                        let mut stmt = conn
                            .prepare_cached(&statements.state_delete)
                            .map_err(|e| {
                                error!(table = store, error = %e, "Failed to prepare state delete in batch");
                                sqlite_store_error(StoreOperation::Delete, e)
                            })?;
                        stmt.execute(params![prefix]).map_err(|e| {
                            error!(table = store, error = %e, "Failed to delete state in batch");
                            sqlite_store_error(StoreOperation::Delete, e)
                        })?;
                    }
                    BatchOp::DeleteEventRange {
                        collection,
                        start,
                        end,
                    } => {
                        let statements = self.statements_for(collection);
                        let mut stmt = conn
                            .prepare_cached(&statements.collection_del_range)
                            .map_err(|e| {
                                error!(table = collection, error = %e, "Failed to prepare event range delete in batch");
                                sqlite_store_error(StoreOperation::Delete, e)
                            })?;
                        stmt.execute(params![prefix, start, end]).map_err(
                            |e| {
                                error!(table = collection, error = %e, "Failed to delete event range in batch");
                                sqlite_store_error(StoreOperation::Delete, e)
                            },
                        )?;
                    }
                    BatchOp::PurgeEvents { collection } => {
                        let statements = self.statements_for(collection);
                        let mut stmt = conn
                            .prepare_cached(&statements.collection_purge)
                            .map_err(|e| {
                                error!(table = collection, error = %e, "Failed to prepare event purge in batch");
                                sqlite_store_error(StoreOperation::Delete, e)
                            })?;
                        stmt.execute(params![prefix]).map_err(|e| {
                            error!(table = collection, error = %e, "Failed to purge events in batch");
                            sqlite_store_error(StoreOperation::Delete, e)
                        })?;
                    }
                    BatchOp::PutEvent {
                        collection,
                        key,
                        data,
                    } => {
                        let statements = self.statements_for(collection);
                        let mut stmt = conn
                            .prepare_cached(&statements.collection_put)
                            .map_err(|e| {
                                error!(table = collection, error = %e, "Failed to prepare event insert in batch");
                                sqlite_store_error(StoreOperation::Insert, e)
                            })?;
                        stmt.execute(params![prefix, key, data]).map_err(
                            |e| {
                                error!(
                                    table = collection,
                                    error = %e,
                                    "Failed to put event in batch"
                                );
                                sqlite_store_error(StoreOperation::Insert, e)
                            },
                        )?;
                    }
                    BatchOp::PutState { store, data } => {
                        let statements = self.statements_for(store);
                        let mut stmt = conn
                            .prepare_cached(&statements.state_put)
                            .map_err(|e| {
                                error!(table = store, error = %e, "Failed to prepare state insert in batch");
                                sqlite_store_error(StoreOperation::Insert, e)
                            })?;
                        stmt.execute(params![prefix, data]).map_err(|e| {
                            error!(
                                table = store,
                                error = %e,
                                "Failed to put state in batch"
                            );
                            sqlite_store_error(StoreOperation::Insert, e)
                        })?;
                    }
                }
            }
            Ok(())
        })();

        match result {
            Ok(()) => {
                commit_transaction(&conn).map_err(|e| {
                    error!(error = %e, "Failed to commit batch transaction");
                    // A failed COMMIT may leave the transaction open: roll
                    // back so the connection never returns to the pool dirty
                    // (the next checkout would otherwise inherit uncommitted
                    // writes or hit "cannot start a transaction within a
                    // transaction").
                    if let Err(rollback_err) = rollback_transaction(&conn) {
                        error!(
                            error = %rollback_err,
                            "Failed to roll back after commit failure; \
                             discarding connection"
                        );
                        conn.discard_on_drop();
                    }
                    sqlite_store_error(StoreOperation::ExecuteBatch, e)
                })?;
                Ok(())
            }
            Err(batch_err) => {
                if let Err(rollback_err) = rollback_transaction(&conn) {
                    error!(
                        error = %rollback_err,
                        "Failed to roll back batch transaction; \
                         discarding connection"
                    );
                    conn.discard_on_drop();
                }
                Err(batch_err)
            }
        }
    }
}

/// SQLite collection that implements both Collection and State traits.
/// Stores key-value pairs in a SQLite table with prefix-based namespacing.
///
////// # Schema
///
/// **For Collections**: (prefix TEXT, sn TEXT, value BLOB, PRIMARY KEY (prefix, sn))
/// **For State**: (prefix TEXT, value BLOB, PRIMARY KEY (prefix))
///
/// where:
/// - `prefix` is the actor's namespace identifier
/// - `sn` is the sequence number (for events)
/// - `value` is the serialized data
///
/// # Construction outside this crate
///
/// Handles must come from [`SqliteManager`]'s factories so table schemas and
/// shutdown state are validated. Direct construction is intentionally not
/// available to external consumers:
///
/// ```compile_fail
/// use ave_actors_sqlite::{SqliteCollection, SqliteManager};
/// use ave_actors_store::{Error, database::Durability};
/// use std::path::Path;
///
/// fn main() -> Result<(), Error> {
///     let manager = SqliteManager::new(
///         Path::new("compile_fail_constructor"),
///         Durability::Relaxed,
///         None,
///     )?;
///     let _collection = SqliteCollection::new(manager, "events", "actor")?;
///     Ok(())
/// }
/// ```
pub struct SqliteCollection {
    /// Reference back to the manager so we can check out a pooled connection
    /// on every operation.
    manager: SqliteManager,
    /// Table name in the database.
    table: String,
    /// Prefix for filtering rows (actor namespace).
    prefix: String,
    /// Preformatted SQL statements for this table.
    statements: Arc<SqliteStatements>,
}

impl SqliteCollection {
    /// Creates a new SQLite collection.
    ///
    /// # Arguments
    ///
    /// * `manager` - The SQLite manager that owns the connection pool.
    /// * `table` - Name of the table in the database.
    /// * `prefix` - Prefix for namespacing this collection's data.
    ///
    /// # Returns
    ///
    /// Returns a new SqliteCollection instance.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CreateStore`] when `table` is not a valid SQLite
    /// identifier. The table name is interpolated into SQL statements, so
    /// unvalidated names would allow SQL injection.
    ///
    pub(crate) fn new(
        manager: SqliteManager,
        table: &str,
        prefix: &str,
    ) -> Result<Self, Error> {
        SqliteManager::validate_identifier(table)?;
        let statements = Arc::new(SqliteStatements::new(table));
        Ok(Self {
            manager,
            table: table.to_owned(),
            prefix: prefix.to_owned(),
            statements,
        })
    }

    /// Create a new iterator filtering by prefix.
    fn make_iter(&self, reverse: bool) -> EntryIterator {
        Box::new(SqliteChunkedIterator::new(
            self.manager.clone(),
            Arc::clone(&self.statements),
            self.prefix.clone(),
            reverse,
        ))
    }

    fn state_key(&self) -> String {
        self.prefix.clone()
    }

    fn collection_key(&self, key: &str) -> String {
        format!("{}.{}", self.prefix, key)
    }

    fn map_get_error(&self, error: SqliteError, key: String) -> Error {
        sqlite_get_error(key, error)
    }
}

/// Chunked iterator over a SQLite collection using keyset pagination.
///
/// This works correctly when `sn` values are zero-padded, so lexicographic
/// order matches numeric order. It fetches `ITER_CHUNK_SIZE` rows per chunk and
/// releases the connection back to the pool between chunks so concurrent
/// operations are not blocked for the entire scan.
struct SqliteChunkedIterator {
    manager: SqliteManager,
    table: String,
    statements: Arc<SqliteStatements>,
    prefix: String,
    reverse: bool,
    /// Rows already fetched for the current chunk and not yet yielded.
    buffer: VecDeque<(String, Vec<u8>)>,
    /// Last `sn` seen, reused as the cursor for the next chunk.
    last_key: Option<String>,
    /// Set when the last query returned 0 rows and there is no more data.
    exhausted: bool,
}

impl SqliteChunkedIterator {
    fn new(
        manager: SqliteManager,
        statements: Arc<SqliteStatements>,
        prefix: String,
        reverse: bool,
    ) -> Self {
        let table = statements.table.clone();
        Self {
            manager,
            table,
            statements,
            prefix,
            reverse,
            buffer: VecDeque::new(),
            last_key: None,
            exhausted: false,
        }
    }

    fn fetch_chunk(&mut self) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(table = %self.table, error = %e, "Failed to check out connection for chunk fetch");
            with_sqlite_operation(StoreOperation::LockConnection, e)
        })?;

        let rows: Vec<(String, Vec<u8>)> = match &self.last_key {
            None => {
                let q = if self.reverse {
                    &self.statements.iter_first_desc
                } else {
                    &self.statements.iter_first_asc
                };
                conn.prepare_cached(q).and_then(|mut s| {
                    s.query_map(params![self.prefix], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .and_then(|rows| rows.collect())
                })
                .map_err(|e| {
                    error!(table = %self.table, error = %e, "Failed to fetch first chunk from DB");
                    sqlite_get_error(self.prefix.clone(), e)
                })?
            }
            Some(last) => {
                let q = if self.reverse {
                    &self.statements.iter_next_desc
                } else {
                    &self.statements.iter_next_asc
                };
                let last = last.clone();
                conn.prepare_cached(q).and_then(|mut s| {
                    s.query_map(params![self.prefix, last], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .and_then(|rows| rows.collect())
                })
                .map_err(|e| {
                    error!(table = %self.table, error = %e, "Failed to fetch next chunk from DB");
                    sqlite_get_error(self.prefix.clone(), e)
                })?
            }
        };

        if rows.is_empty() {
            self.exhausted = true;
        } else {
            self.last_key = rows.last().map(|(k, _)| k.clone());
            self.buffer.extend(rows);
        }
        Ok(())
    }
}

impl Iterator for SqliteChunkedIterator {
    type Item = Result<(String, Vec<u8>), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buffer.is_empty()
            && !self.exhausted
            && let Err(error) = self.fetch_chunk()
        {
            self.exhausted = true;
            return Some(Err(error));
        }

        self.buffer.pop_front().map(Ok)
    }
}

/// Chunked iterator bounded by an inclusive `[start, end]` key range.
struct SqliteRangeChunkedIterator {
    manager: SqliteManager,
    table: String,
    statements: Arc<SqliteStatements>,
    prefix: String,
    start: String,
    end: String,
    reverse: bool,
    buffer: VecDeque<(String, Vec<u8>)>,
    last_key: Option<String>,
    exhausted: bool,
}

impl SqliteRangeChunkedIterator {
    fn new(
        manager: SqliteManager,
        statements: Arc<SqliteStatements>,
        prefix: String,
        start: String,
        end: String,
        reverse: bool,
    ) -> Self {
        let table = statements.table.clone();
        Self {
            manager,
            table,
            statements,
            prefix,
            start,
            end,
            reverse,
            buffer: VecDeque::new(),
            last_key: None,
            exhausted: false,
        }
    }

    fn fetch_chunk(&mut self) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(table = %self.table, error = %e, "Failed to check out connection for range chunk fetch");
            with_sqlite_operation(StoreOperation::LockConnection, e)
        })?;

        let rows: Vec<(String, Vec<u8>)> = match &self.last_key {
            None => {
                let q = if self.reverse {
                    &self.statements.range_iter_first_desc
                } else {
                    &self.statements.range_iter_first_asc
                };
                conn.prepare_cached(q).and_then(|mut s| {
                    s.query_map(
                        params![self.prefix, self.start, self.end],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .and_then(|rows| rows.collect())
                })
                .map_err(|e| {
                    error!(table = %self.table, error = %e, "Failed to fetch first range chunk from DB");
                    sqlite_get_error(self.prefix.clone(), e)
                })?
            }
            Some(last) => {
                let q = if self.reverse {
                    &self.statements.range_iter_next_desc
                } else {
                    &self.statements.range_iter_next_asc
                };
                let last = last.clone();
                conn.prepare_cached(q).and_then(|mut s| {
                    s.query_map(
                        params![self.prefix, self.start, self.end, last],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .and_then(|rows| rows.collect())
                })
                .map_err(|e| {
                    error!(table = %self.table, error = %e, "Failed to fetch next range chunk from DB");
                    sqlite_get_error(self.prefix.clone(), e)
                })?
            }
        };

        if rows.is_empty() {
            self.exhausted = true;
        } else {
            self.last_key = rows.last().map(|(k, _)| k.clone());
            self.buffer.extend(rows);
        }
        Ok(())
    }
}

impl Iterator for SqliteRangeChunkedIterator {
    type Item = Result<(String, Vec<u8>), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buffer.is_empty()
            && !self.exhausted
            && let Err(error) = self.fetch_chunk()
        {
            self.exhausted = true;
            return Some(Err(error));
        }

        self.buffer.pop_front().map(Ok)
    }
}

impl State for SqliteCollection {
    fn get(&self) -> Result<Vec<u8>, Error> {
        let key = self.state_key();
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for state get");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let row: Vec<u8> = conn
            .prepare_cached(&self.statements.state_get)
            .map_err(|e| self.map_get_error(e, key.clone()))?
            .query_row(params![self.prefix], |row| row.get(0))
            .map_err(|e| self.map_get_error(e, key))?;

        Ok(row)
    }

    fn put(&mut self, data: &[u8]) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for state put");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        conn.prepare_cached(&self.statements.state_put)
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to prepare state put");
sqlite_store_error(StoreOperation::Insert, e)
            })?
            .execute(params![self.prefix, data])
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to put state");
sqlite_store_error(StoreOperation::Insert, e)
            })?;
        Ok(())
    }

    fn del(&mut self) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for state delete");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let mut stmt = conn
            .prepare_cached(&self.statements.state_delete)
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to prepare state delete");
sqlite_store_error(StoreOperation::Delete, e)
            })?;
        let affected_rows = stmt.execute(params![self.prefix,]).map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to delete state");
sqlite_store_error(StoreOperation::Delete, e)
            })?;

        if affected_rows == 0 {
            return Err(Error::EntryNotFound {
                key: self.state_key(),
            });
        }
        Ok(())
    }

    fn purge(&mut self) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for state purge");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let mut stmt = conn
            .prepare_cached(&self.statements.state_delete)
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to prepare state purge");
sqlite_store_error(StoreOperation::Purge, e)
            })?;
        stmt.execute(params![self.prefix]).map_err(|e| {
            error!(table = %self.table, error = %e, "Failed to purge state");
            sqlite_store_error(StoreOperation::Purge, e)
        })?;
        debug!(table = %self.table, "State purged");
        Ok(())
    }

    fn name(&self) -> &str {
        self.table.as_str()
    }

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for state CAS");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;
        let sql = if old.is_some() {
            &self.statements.state_cas_update
        } else {
            &self.statements.state_cas_insert
        };
        let mut stmt = conn.prepare_cached(sql).map_err(|e| {
            error!(table = %self.table, error = %e, "Failed to prepare state compare-and-swap");
            sqlite_store_error(StoreOperation::Insert, e)
        })?;
        let affected = match old {
            Some(expected) => {
                stmt.execute(params![new, self.prefix, expected])
            }
            None => stmt.execute(params![self.prefix, new]),
        }
        .map_err(|e| {
            error!(table = %self.table, error = %e, "State compare-and-swap failed");
            sqlite_store_error(StoreOperation::Insert, e)
        })?;
        Ok(affected == 1)
    }
}

impl Collection for SqliteCollection {
    fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        let collection_key = self.collection_key(key);
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection get");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let row: Vec<u8> = conn
            .prepare_cached(&self.statements.collection_get)
            .map_err(|e| self.map_get_error(e, collection_key.clone()))?
            .query_row(params![self.prefix, key], |row| row.get(0))
            .map_err(|e| self.map_get_error(e, collection_key))?;

        Ok(row)
    }

    fn put(&mut self, key: &str, data: &[u8]) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection put");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        conn.prepare_cached(&self.statements.collection_put)
            .map_err(|e| {
                error!(table = %self.table, key = key, error = %e, "Failed to prepare collection put");
sqlite_store_error(StoreOperation::Insert, e)
            })?
            .execute(params![self.prefix, key, data])
            .map_err(|e| {
                error!(table = %self.table, key = key, error = %e, "Failed to put collection entry");
sqlite_store_error(StoreOperation::Insert, e)
            })?;
        Ok(())
    }

    fn del(&mut self, key: &str) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection delete");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let affected_rows = conn
            .prepare_cached(&self.statements.collection_delete)
            .map_err(|e| {
                error!(table = %self.table, key = key, error = %e, "Failed to prepare collection delete");
sqlite_store_error(StoreOperation::Delete, e)
            })?
            .execute(params![self.prefix, key])
            .map_err(|e| {
                error!(table = %self.table, key = key, error = %e, "Failed to delete collection entry");
sqlite_store_error(StoreOperation::Delete, e)
            })?;

        if affected_rows == 0 {
            return Err(Error::EntryNotFound {
                key: self.collection_key(key),
            });
        }
        Ok(())
    }

    fn purge(&mut self) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection purge");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let mut stmt = conn
            .prepare_cached(&self.statements.collection_purge)
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to prepare collection purge");
sqlite_store_error(StoreOperation::Purge, e)
            })?;
        stmt.execute(params![self.prefix])
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to purge collection");
sqlite_store_error(StoreOperation::Purge, e)
            })?;
        debug!(table = %self.table, "Collection purged");
        Ok(())
    }

    fn last(&self) -> Result<Option<(String, Vec<u8>)>, Error> {
        // Single-row lookup: the previous `iter(true).next()` fetched a
        // 1000-row chunk to return one entry, on the hot recovery path.
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection last");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let mut stmt = conn
            .prepare_cached(&self.statements.collection_last)
            .map_err(|e| {
                error!(table = %self.table, error = %e, "Failed to prepare last query");
sqlite_store_error(StoreOperation::GetLatestEvents, e)
            })?;
        match stmt.query_row(params![self.prefix], |row| {
            Ok((row.get(0)?, row.get(1)?))
        }) {
            Ok(entry) => Ok(Some(entry)),
            Err(SqliteError::QueryReturnedNoRows) => Ok(None),
            Err(e) => {
                Err(sqlite_store_error(StoreOperation::GetLatestEvents, e))
            }
        }
    }

    fn iter<'a>(
        &'a self,
        reverse: bool,
    ) -> Result<
        Box<dyn Iterator<Item = Result<(String, Vec<u8>), Error>> + 'a>,
        Error,
    > {
        Ok(self.make_iter(reverse))
    }

    fn iter_range<'a>(
        &'a self,
        start: &str,
        end: &str,
        reverse: bool,
    ) -> Result<
        Box<dyn Iterator<Item = Result<(String, Vec<u8>), Error>> + 'a>,
        Error,
    > {
        Ok(Box::new(SqliteRangeChunkedIterator::new(
            self.manager.clone(),
            Arc::clone(&self.statements),
            self.prefix.clone(),
            start.to_owned(),
            end.to_owned(),
            reverse,
        )))
    }

    fn get_by_range(
        &self,
        from: Option<&str>,
        quantity: isize,
    ) -> Result<Vec<Vec<u8>>, Error> {
        // Native keyset pagination: same contract as the default
        // implementation (`from` exclusive, `quantity` signed for
        // direction) without scanning from the start of the log.
        let limit = quantity.unsigned_abs().min(i64::MAX as usize) as i64;
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection range");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        if let Some(key) = from {
            let mut exists_stmt = conn
                .prepare_cached(&self.statements.collection_exists)
                .map_err(|e| {
                    error!(table = %self.table, error = %e, "Failed to prepare range start lookup");
sqlite_store_error(StoreOperation::GetEventsRange, e)
                })?;
            let exists: Option<String> = exists_stmt
                .query_row(params![self.prefix, key], |row| row.get(0))
                .optional()
                .map_err(|e| {
                    error!(table = %self.table, error = %e, "Failed to locate range start");
sqlite_store_error(StoreOperation::GetEventsRange, e)
                })?;
            if exists.is_none() {
                return Err(Error::EntryNotFound {
                    key: self.collection_key(key),
                });
            }
        }

        let from_key: Option<&str> = from;
        // Two query shapes instead of one tautological condition: without
        // `from` there is no lower bound to compare.
        let query = match (from_key, quantity >= 0) {
            (Some(_), true) => &self.statements.collection_range_from_asc,
            (Some(_), false) => &self.statements.collection_range_from_desc,
            (None, true) => &self.statements.collection_range_all_asc,
            (None, false) => &self.statements.collection_range_all_desc,
        };
        let mut stmt = conn.prepare_cached(query).map_err(|e| {
            error!(table = %self.table, error = %e, "Failed to prepare range query");
sqlite_store_error(StoreOperation::GetEventsRange, e)
        })?;
        match from_key {
            // `params!` temporaries live to the end of each arm, so the
            // query executes inside the arm that builds them.
            Some(key) => stmt
                .query_map(params![self.prefix, key, limit], |row| row.get(0))
                .and_then(|rows| rows.collect()),
            None => stmt
                .query_map(params![self.prefix, limit], |row| row.get(0))
                .and_then(|rows| rows.collect()),
        }
        .map_err(|e| {
            error!(table = %self.table, error = %e, "Failed to fetch range");
            sqlite_store_error(StoreOperation::GetEventsRange, e)
        })
    }

    fn del_range(&mut self, start: &str, end: &str) -> Result<(), Error> {
        let conn = self.manager.pool.checkout().map_err(|e| {
            error!(error = %e, "Failed to check out connection for collection del_range");
            with_sqlite_operation(StoreOperation::OpenConnection, e)
        })?;

        let mut stmt = conn
            .prepare_cached(&self.statements.collection_del_range)
            .map_err(|e| {
                error!(table = %self.table, start = %start, end = %end, error = %e, "Failed to prepare collection range delete");
sqlite_store_error(StoreOperation::Delete, e)
            })?;
        stmt.execute(params![self.prefix, start, end])
            .map_err(|e| {
                error!(table = %self.table, start = %start, end = %end, error = %e, "Failed to delete collection range");
sqlite_store_error(StoreOperation::Delete, e)
            })?;
        Ok(())
    }

    fn name(&self) -> &str {
        self.table.as_str()
    }
}

fn open_with_tuning<P: AsRef<Path>>(
    path: P,
    durability: Durability,
    tuning: SqliteTuning,
    deadline: Instant,
    full_setup: bool,
) -> Result<Connection, Error> {
    let path = path.as_ref();
    debug!(path = %path.display(), "Opening SQLite database");
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::OpenConnection,
            reason: "opening connection exceeded its absolute deadline"
                .to_owned(),
        });
    }
    let flags =
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
    let conn = Connection::open_with_flags(path, flags).map_err(|e| {
        error!(path = %path.display(), error = %e, "Failed to open SQLite database");
        sqlite_store_error(StoreOperation::OpenConnection, e)
    })?;

    // Set the busy handler BEFORE any statement: the very first PRAGMA
    // (`journal_mode=WAL`) already takes file locks, and concurrent pool
    // growth opens several connections at once. Without this, losers fail
    // with "database is locked" instead of waiting.
    conn.busy_timeout(remaining.min(Duration::from_millis(5000)))
        .map_err(|e| {
            error!(error = %e, "Failed to set SQLite busy timeout");
            sqlite_store_error(StoreOperation::OpenConnection, e)
        })?;

    // Setup is idempotent (PRAGMAs included), so transient lock contention
    // escaping the busy handler (WAL creation, ANALYZE) is retried.
    let mut attempt = 0u32;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::OpenConnection,
                reason: "SQLite setup exceeded its absolute deadline"
                    .to_owned(),
            });
        }
        conn.busy_timeout(remaining.min(Duration::from_millis(5000)))
            .map_err(|e| {
                error!(error = %e, "Failed to set SQLite busy timeout");
                sqlite_store_error(StoreOperation::OpenConnection, e)
            })?;
        match apply_pragmas(&conn, durability, tuning, full_setup, deadline) {
            Ok(()) => {
                if deadline.saturating_duration_since(Instant::now()).is_zero()
                {
                    return Err(Error::Store {
                        source: None,
                        code: None,
                        operation: StoreOperation::OpenConnection,
                        reason: "SQLite setup completed after its absolute \
                                 deadline"
                            .to_owned(),
                    });
                }
                debug!("SQLite database opened and configured successfully");
                return Ok(conn);
            }
            Err(PragmaError::Sqlite(ref e))
                if is_transient_lock(e) && attempt < 10 =>
            {
                let remaining =
                    deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Store {
                        source: None,
                        code: None,
                        operation: StoreOperation::OpenConnection,
                        reason: format!(
                            "SQLite setup exceeded its absolute deadline: {e}"
                        ),
                    });
                }
                attempt += 1;
                warn!(
                    attempt = attempt,
                    error = %e,
                    "Retrying SQLite setup after lock contention"
                );
                std::thread::sleep(
                    remaining.min(Duration::from_millis(50 * attempt as u64)),
                );
            }
            Err(e) => {
                error!(error = %e, "Failed to execute SQLite PRAGMA statements");
                return Err(e.into_store_error());
            }
        }
    }
}

/// Returns `true` for transient SQLite lock-contention errors worth
/// retrying during setup.
const fn is_transient_lock(e: &SqliteError) -> bool {
    use rusqlite::ffi::ErrorCode;
    matches!(
        e,
        SqliteError::SqliteFailure(
            rusqlite::ffi::Error {
                code: ErrorCode::DatabaseBusy,
                ..
            },
            _,
        ) | SqliteError::SqliteFailure(
            rusqlite::ffi::Error {
                code: ErrorCode::DatabaseLocked,
                ..
            },
            _,
        )
    )
}

fn apply_pragmas(
    conn: &Connection,
    durability: Durability,
    tuning: SqliteTuning,
    full_setup: bool,
    _deadline: Instant,
) -> Result<(), PragmaError> {
    #[cfg(test)]
    if let Some(result) = pragma_outcome_for_tests(_deadline) {
        return result;
    }

    let sync_mode = if durability.is_sync() {
        "FULL"
    } else {
        "NORMAL"
    };

    // WAL mode is database-wide and returns the effective mode. Verify it
    // instead of relying on execute_batch discarding the result row: a
    // filesystem that rejects WAL silently falls back to another mode.
    if full_setup {
        let mode: String = conn
            .query_row("PRAGMA journal_mode=WAL", (), |row| row.get(0))
            .map_err(PragmaError::Sqlite)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(PragmaError::JournalMode(mode));
        }
    }

    // `optimize` is database-wide maintenance: run it once on the
    // administrative connection. Pool connections only apply their local
    // tuning, avoiding repeated locking/ANALYZE work on every checkout open.
    let global = if full_setup {
        "PRAGMA optimize=0x10002;\n"
    } else {
        ""
    };
    conn.execute_batch(
        format!(
            "{global}
            PRAGMA synchronous={};
            PRAGMA wal_autocheckpoint={};       -- pages
            PRAGMA journal_size_limit={};       -- bytes
            PRAGMA temp_store=MEMORY;
            PRAGMA cache_size={};               -- negative = KB
            PRAGMA mmap_size={};                -- bytes
            ",
            sync_mode,
            tuning.wal_autocheckpoint_pages,
            tuning.journal_size_limit_bytes,
            tuning.cache_size_kb,
            tuning.mmap_size_bytes,
        )
        .as_str(),
    )
    .map_err(PragmaError::Sqlite)?;

    if full_setup {
        require_wal_mode(conn)?;
    }

    debug!("SQLite PRAGMAs applied successfully");
    Ok(())
}

/// Compute SQLite tuning parameters from available RAM.
///
/// SQLite is single-writer so CPU cores don't affect tuning here.
/// Designed for a shared Docker container with 3 co-located SQLite instances
/// plus a libp2p process — total DB cache footprint stays at ~6 % of host RAM.
fn tuning_for_ram(ram_mb: u64) -> SqliteTuning {
    // Cache: 2 % of RAM, floor 8 MB, cap 1 GB.
    let cache_mb = (ram_mb * 2 / 100).clamp(8, 1024);
    let cache_size_kb = -(cache_mb as i64 * 1024); // negative = KB in SQLite

    // mmap: half of cache, hard cap 128 MB.
    // Supplements the page cache for sequential reads; kept below cache to
    // avoid doubling memory pressure in a shared container.
    let mmap_size_bytes = (cache_mb as i64 / 2).min(128) * 1024 * 1024;

    // WAL checkpoint: fire when WAL ≈ cache/2.
    // pages = (cache_mb/2 MB) / (4 KB/page) = cache_mb * 128.
    // Floor 1000 (SQLite default, prevents thrashing on tiny RAM).
    // Cap 8000 (32 MB WAL max, bounds checkpoint stall under write bursts).
    let wal_autocheckpoint_pages = (cache_mb as i64 * 128).clamp(1_000, 8_000);

    // journal_size_limit: 3× the WAL ceiling — a safety net never reached in
    // normal operation (checkpoints fire first); prevents runaway WAL growth
    // if a checkpoint is delayed. Cap 256 MB to bound disk use in Docker.
    let journal_size_limit_bytes = (wal_autocheckpoint_pages * 4096 * 3)
        .clamp(32 * 1024 * 1024, 256 * 1024 * 1024);

    SqliteTuning {
        wal_autocheckpoint_pages,
        journal_size_limit_bytes,
        cache_size_kb,
        mmap_size_bytes,
    }
}

#[derive(Clone, Copy)]
struct SqliteTuning {
    wal_autocheckpoint_pages: i64,
    journal_size_limit_bytes: i64,
    cache_size_kb: i64,
    mmap_size_bytes: i64,
}

#[cfg(test)]
mod tests {
    fn running_as_root() -> bool {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find(|line| line.starts_with("Uid:"))
                    .and_then(|line| line.split_whitespace().nth(1))
                    .map(|uid| uid == "0")
            })
            .unwrap_or(false)
    }

    impl Default for SqliteManager {
        fn default() -> Self {
            let dir = Arc::new(
                tempfile::tempdir()
                    .expect("Cannot create temporary directory."),
            );
            let mut manager = Self::new(dir.path(), Durability::Relaxed, None)
                .expect("Cannot create the database");
            manager.temp_dir = Some(dir);
            manager
        }
    }

    use super::*;
    use ave_actors_store::{
        database::{Collection, DbManager, State},
        test_store_trait,
    };

    test_store_trait! {
        unit_test_sqlite_manager:SqliteManager:SqliteCollection
    }

    #[test]
    fn test_purge_scopes_wipes_only_listed_prefixes() {
        use ave_actors_store::database::PurgeScope;
        let manager = SqliteManager::default();
        // Mirror Store::new table naming: `{store}_{events,states,metadata}`.
        for (store, prefix) in
            [("a", "gov"), ("a", "other"), ("b", "gov"), ("b", "other")]
        {
            let mut events = manager
                .create_collection(&format!("{store}_events"), prefix)
                .unwrap();
            Collection::put(&mut events, "0", b"v").unwrap();
            let mut states = manager
                .create_state(&format!("{store}_states"), prefix)
                .unwrap();
            State::put(&mut states, b"v").unwrap();
        }
        manager
            .purge_scopes(&[
                PurgeScope {
                    store: "a",
                    prefix: "gov",
                },
                PurgeScope {
                    store: "b",
                    prefix: "gov",
                },
            ])
            .unwrap();
        for store in ["a", "b"] {
            let events = manager
                .create_collection(&format!("{store}_events"), "gov")
                .unwrap();
            assert!(Collection::last(&events).unwrap().is_none());
        }
        for store in ["a", "b"] {
            let events = manager
                .create_collection(&format!("{store}_events"), "other")
                .unwrap();
            assert!(Collection::last(&events).unwrap().is_some());
        }
        // Unknown scopes are a no-op, never an error.
        manager
            .purge_scopes(&[PurgeScope {
                store: "nope",
                prefix: "missing",
            }])
            .unwrap();
    }

    #[test]
    fn test_open_with_tuning_bad_path() {
        let result = open_with_tuning(
            "/dev/null/invalid_sqlite_path",
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_pool_checkout_open_failure() {
        let pool = Arc::new(SqlitePool {
            path: PathBuf::from("/dev/null/invalid_sqlite_path"),
            durability: Durability::Relaxed,
            tuning: tuning_for_ram(1024),
            max_size: 1,
            idle_keep: 1,
            checkout_timeout: Duration::from_secs(5),
            closing: AtomicBool::new(false),
            #[cfg(test)]
            temp_dir: None,
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });

        let result = pool.checkout();
        assert!(matches!(
            result,
            Err(Error::Store { code: Some(code), .. })
                if code == rusqlite::ffi::SQLITE_CANTOPEN
        ));
    }

    #[test]
    fn test_operations_with_broken_pool() {
        let valid_dir = tempfile::tempdir().unwrap();
        let valid_path = valid_dir.path().join("database.db");
        let admin_conn = open_with_tuning(
            &valid_path,
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        )
        .unwrap();

        let pool = Arc::new(SqlitePool {
            path: PathBuf::from("/dev/null/invalid_sqlite_path"),
            durability: Durability::Relaxed,
            tuning: tuning_for_ram(1024),
            max_size: 1,
            idle_keep: 1,
            checkout_timeout: Duration::from_secs(5),
            closing: AtomicBool::new(false),
            #[cfg(test)]
            temp_dir: None,
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });

        let manager = SqliteManager {
            admin_conn: Arc::new(Mutex::new(admin_conn)),
            pool,
            #[cfg(test)]
            temp_dir: None,
        };

        let mut collection =
            SqliteCollection::new(manager.clone(), "test", "test").unwrap();

        assert!(Collection::get(&collection, "key").is_err());
        assert!(Collection::put(&mut collection, "key", b"val").is_err());
        assert!(Collection::del(&mut collection, "key").is_err());
        assert!(Collection::purge(&mut collection).is_err());

        // `iter`, `iter_range` and `last` are lazy: they only touch the pool
        // when the iterator is consumed.  `iter()` and `iter_range()`
        // themselves succeed even with a broken pool.
        {
            let mut iter = collection.iter(false).unwrap();
            assert!(iter.next().unwrap().is_err());
        }

        {
            let mut iter = collection.iter_range("a", "z", false).unwrap();
            assert!(iter.next().unwrap().is_err());
        }

        assert!(Collection::del_range(&mut collection, "a", "z").is_err());

        let mut state =
            SqliteCollection::new(manager, "state", "test").unwrap();
        assert!(State::get(&state).is_err());
        assert!(State::put(&mut state, b"val").is_err());
        assert!(State::del(&mut state).is_err());
        assert!(State::purge(&mut state).is_err());
    }

    #[test]
    fn test_new_create_dir_failure() {
        // Use a read-only system path where directory creation will fail.
        let result = SqliteManager::new(
            &PathBuf::from("/sys/invalid_sqlite_dir"),
            Durability::Relaxed,
            None,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_new_open_failure() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("is_a_dir");
        fs::create_dir(&db_path).unwrap();
        // Make database.db a directory so the connection open fails.
        fs::create_dir(db_path.join("database.db")).unwrap();

        let result = SqliteManager::new(&db_path, Durability::Relaxed, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_open_with_tuning_readonly_file() {
        if running_as_root() {
            return;
        }
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("readonly.db");
        fs::write(&db_path, b"").unwrap();

        let mut perms = fs::metadata(&db_path).unwrap().permissions();
        perms.set_readonly(true);
        fs::set_permissions(&db_path, perms).unwrap();

        let result = open_with_tuning(
            &db_path,
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_admin_conn_read_only() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("readonly_admin");
        // Create a valid database file first.
        {
            let _ = SqliteManager::new(&db_path, Durability::Relaxed, None)
                .unwrap();
        }

        let db_file = db_path.join("database.db");
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY;
        let admin_conn = Connection::open_with_flags(&db_file, flags).unwrap();

        let pool = Arc::new(SqlitePool {
            path: db_file,
            durability: Durability::Relaxed,
            tuning: tuning_for_ram(1024),
            max_size: 1,
            idle_keep: 1,
            checkout_timeout: Duration::from_secs(5),
            closing: AtomicBool::new(false),
            #[cfg(test)]
            temp_dir: None,
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });

        let manager = SqliteManager {
            admin_conn: Arc::new(Mutex::new(admin_conn)),
            pool,
            #[cfg(test)]
            temp_dir: None,
        };

        assert!(manager.create_state("test", "test").is_err());
        assert!(manager.create_collection("test", "test").is_err());
        // `stop()` may succeed on a read-only connection because the
        // PRAGMAs used are non-mutating or no-ops.
        let _ = manager.stop();
    }

    #[test]
    fn test_open_with_tuning_corrupt_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("corrupt.db");
        fs::write(&db_path, b"THIS IS NOT A SQLITE DB").unwrap();

        let result = open_with_tuning(
            &db_path,
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_pool_saturation_backpressure() {
        use std::sync::mpsc;
        use std::time::Duration;

        fn test_pool(timeout: Duration) -> Arc<SqlitePool> {
            let dir = Arc::new(tempfile::tempdir().unwrap());
            Arc::new(SqlitePool {
                path: dir.path().join("database.db"),
                temp_dir: Some(Arc::clone(&dir)),
                durability: Durability::Relaxed,
                tuning: tuning_for_ram(1024),
                max_size: 1,
                idle_keep: 1,
                checkout_timeout: timeout,
                closing: AtomicBool::new(false),
                state: Mutex::new(PoolState {
                    available: Vec::new(),
                    total: 0,
                }),
                condvar: Condvar::new(),
            })
        }

        // Phase A: a saturated pool fails after the timeout instead of
        // parking the caller forever.
        let pool = test_pool(Duration::from_millis(100));
        let _conn1 = pool.checkout().unwrap();
        let start = Instant::now();
        let result = pool.checkout();
        let elapsed = start.elapsed();
        assert!(result.is_err(), "saturated checkout must time out");
        assert!(
            elapsed < Duration::from_secs(2),
            "checkout must not block unboundedly, took {:?}",
            elapsed
        );

        // Phase B: returning the connection unblocks a waiting checkout.
        let pool = test_pool(Duration::from_secs(5));
        let conn1 = pool.checkout().unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let pool2 = Arc::clone(&pool);
        let handle = std::thread::spawn(move || {
            let _ = started_tx.send(());
            let conn2 = pool2.checkout().unwrap();
            drop(conn2);
            let _ = done_tx.send(());
        });

        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("worker thread did not start");
        // Give the worker a chance to reach `checkout` so the return
        // below unblocks a genuinely waiting checkout.
        std::thread::sleep(Duration::from_millis(50));
        drop(conn1);
        done_rx.recv_timeout(Duration::from_secs(5)).expect(
            "second checkout was not unblocked after returning the connection",
        );
        handle.join().unwrap();
    }

    #[test]
    fn test_pool_drain_times_out_with_checked_out_connection() {
        use std::time::Duration;

        let dir = Arc::new(tempfile::tempdir().unwrap());
        let pool = Arc::new(SqlitePool {
            path: dir.path().join("database.db"),
            temp_dir: Some(dir),
            durability: Durability::Relaxed,
            tuning: tuning_for_ram(1024),
            max_size: 1,
            idle_keep: 1,
            checkout_timeout: Duration::from_secs(5),
            closing: AtomicBool::new(false),
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });

        let _held = pool.checkout().unwrap();
        let start = Instant::now();
        let result = pool.drain(Duration::from_millis(100));
        assert!(result.is_err(), "drain with a held connection must fail");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "drain must not hang forever"
        );

        drop(_held);
        assert!(pool.drain(Duration::from_secs(5)).is_ok());
    }

    #[test]
    fn test_pool_shrinks_idle_above_keep() {
        use std::time::Duration;

        // max_size 4, idle_keep 1: burst to 4 concurrent checkouts, then
        // return all; only 1 idle connection may be retained.
        let dir = Arc::new(tempfile::tempdir().unwrap());
        let pool = Arc::new(SqlitePool {
            path: dir.path().join("database.db"),
            temp_dir: Some(dir),
            durability: Durability::Relaxed,
            tuning: tuning_for_ram(1024),
            max_size: 4,
            idle_keep: 1,
            checkout_timeout: Duration::from_secs(5),
            closing: AtomicBool::new(false),
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });

        let held: Vec<_> = (0..4).map(|_| pool.checkout().unwrap()).collect();
        drop(held);

        let state = pool.state.lock().unwrap();
        assert_eq!(state.total, 1, "idle pool must shrink to idle_keep");
        assert_eq!(state.available.len(), 1);
    }

    #[test]
    fn test_pool_max_size_capped_by_ram() {
        // 128 MB host, 8 MB floor per connection: 6% = ~7 MB keeps a
        // single connection; the CPU clamp alone would allow 4+.
        let spec = ave_actors_store::config::MachineSpec::Custom {
            ram_mb: 128,
            cpu_cores: 8,
        };
        let temp = tempfile::tempdir().unwrap();
        let manager =
            SqliteManager::new(temp.path(), Durability::Relaxed, Some(spec))
                .unwrap();
        let state = manager.pool.state.lock().unwrap();
        assert_eq!(state.total, 0);
        drop(state);
        assert_eq!(manager.pool.max_size, 1);
        assert_eq!(manager.pool.idle_keep, 1);
    }

    #[test]
    fn test_batch_applies_event_snapshot_and_metadata_atomically() {
        use ave_actors_store::database::BatchOp;

        let manager = SqliteManager::default();
        manager.create_collection("batch_events", "p").unwrap();
        manager.create_state("batch_states", "p").unwrap();
        manager.create_state("batch_metadata", "p").unwrap();

        let writer = manager.batch_writer().expect("sqlite supports batch");
        writer
            .write_batch(
                "p",
                &[
                    BatchOp::PutEvent {
                        collection: "batch_events",
                        key: "00000000000000000000",
                        data: b"event",
                    },
                    BatchOp::PutState {
                        store: "batch_states",
                        data: b"snapshot",
                    },
                    BatchOp::PutState {
                        store: "batch_metadata",
                        data: b"metadata",
                    },
                ],
            )
            .unwrap();

        let events = manager.create_collection("batch_events", "p").unwrap();
        assert_eq!(
            Collection::get(&events, "00000000000000000000").unwrap(),
            b"event".to_vec()
        );
        let states = manager.create_state("batch_states", "p").unwrap();
        assert_eq!(State::get(&states).unwrap(), b"snapshot".to_vec());
        let metadata = manager.create_state("batch_metadata", "p").unwrap();
        assert_eq!(State::get(&metadata).unwrap(), b"metadata".to_vec());
    }

    #[test]
    fn test_batch_rolls_back_when_second_op_fails() {
        use ave_actors_store::database::BatchOp;

        let manager = SqliteManager::default();
        manager.create_collection("rb_events", "p").unwrap();
        // "ghost_states" passes identifier validation but the table does
        // not exist, so the second op fails mid-transaction.
        let writer = manager.batch_writer().expect("sqlite supports batch");
        let result = writer.write_batch(
            "p",
            &[
                BatchOp::PutEvent {
                    collection: "rb_events",
                    key: "00000000000000000000",
                    data: b"event",
                },
                BatchOp::PutState {
                    store: "ghost_states",
                    data: b"snapshot",
                },
            ],
        );
        assert!(result.is_err(), "batch with a failing op must fail");

        // The first op must have been rolled back: all-or-nothing.
        let events = manager.create_collection("rb_events", "p").unwrap();
        assert!(
            Collection::get(&events, "00000000000000000000").is_err(),
            "rolled-back event must not be visible"
        );
    }

    #[test]
    fn test_stop_while_factory_waits_before_admin_lock_prevents_ddl() {
        for create_state in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let manager =
                SqliteManager::new(dir.path(), Durability::Relaxed, None)
                    .unwrap();
            let db_path = manager.pool.path.clone();
            let table = if create_state {
                "closing_state"
            } else {
                "closing_collection"
            };
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let creator = manager.clone();
            let creator_barrier = Arc::clone(&barrier);
            let handle = std::thread::spawn(move || {
                arm_admin_lock_barrier_for_tests(creator_barrier);
                if create_state {
                    creator.create_state(table, "p")
                } else {
                    creator.create_collection(table, "p")
                }
            });

            // The creator is paused immediately before admin_conn.lock().
            barrier.wait();
            manager.stop().expect("stop must finish before the factory");
            barrier.wait();

            let result = handle.join().expect("factory thread panicked");
            assert!(result.is_err(), "a closed manager must reject DDL");
            let conn = Connection::open(db_path).unwrap();
            let tables: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master \
                     WHERE type = 'table' AND name = ?1",
                    params![table],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(tables, 0, "no DDL may run after stop completes");
        }
    }

    #[test]
    fn test_checkout_database_busy_restores_pool_and_allows_retry() {
        let mut manager = SqliteManager::default();
        Arc::get_mut(&mut manager.pool)
            .expect("pool has no clones yet")
            .checkout_timeout = Duration::from_millis(20);
        arm_pragma_outcome_for_tests(PragmaOutcomeForTests::DatabaseBusy);

        let start = Instant::now();
        let error = match manager.pool.checkout() {
            Ok(_) => panic!("DatabaseBusy setup must not return a connection"),
            Err(error) => error,
        };
        clear_pragma_outcome_for_tests();
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "retries must stay bounded by the checkout deadline"
        );
        assert!(pragma_calls_for_tests() >= 1);
        assert!(matches!(
            error,
            Error::Store {
                operation: StoreOperation::OpenConnection,
                reason,
                ..
            } if reason.contains("deadline")
        ));
        let state = manager.pool.state.lock().unwrap();
        assert_eq!(state.total, 0);
        assert!(state.available.is_empty());
        drop(state);

        let conn = manager
            .pool
            .checkout()
            .expect("checkout must succeed after the failure is cleared");
        drop(conn);
    }

    #[test]
    fn test_checkout_rejects_pragma_success_after_deadline() {
        let mut manager = SqliteManager::default();
        Arc::get_mut(&mut manager.pool)
            .expect("pool has no clones yet")
            .checkout_timeout = Duration::from_millis(100);
        arm_pragma_outcome_for_tests(
            PragmaOutcomeForTests::SucceedAfterDeadline,
        );

        let error = match manager.pool.checkout() {
            Ok(_) => panic!("late PRAGMA success must not return a connection"),
            Err(error) => error,
        };
        clear_pragma_outcome_for_tests();
        assert_eq!(pragma_calls_for_tests(), 1);
        assert!(matches!(
            error,
            Error::Store {
                operation: StoreOperation::OpenConnection,
                reason,
                ..
            } if reason.contains("after its absolute deadline")
        ));
        let state = manager.pool.state.lock().unwrap();
        assert_eq!(state.total, 0);
        assert!(state.available.is_empty());
        drop(state);

        let conn = manager
            .pool
            .checkout()
            .expect("pool accounting must permit a subsequent checkout");
        drop(conn);
    }

    #[test]
    fn test_failed_rollback_discards_connection_for_all_follow_up_writes() {
        use ave_actors_store::database::PurgeScope;

        let dir = tempfile::tempdir().unwrap();
        let manager =
            SqliteManager::new(dir.path(), Durability::Relaxed, None).unwrap();
        let mut events = manager.create_collection("r01_events", "p").unwrap();
        let mut state = manager.create_state("r01_state", "p").unwrap();
        manager.create_state("r01_batch_state", "p").unwrap();
        let writer = manager.batch_writer().expect("batch writer");

        // The second statement fails after the first one wrote. The injected
        // ROLLBACK error leaves the transaction open so reuse would be unsafe.
        arm_fail_rollback_for_tests();
        let failed = writer.write_batch(
            "p",
            &[
                BatchOp::PutEvent {
                    collection: "r01_events",
                    key: "00-unacknowledged",
                    data: b"must-not-commit",
                },
                BatchOp::PutState {
                    store: "missing_state",
                    data: b"must-not-commit",
                },
            ],
        );
        assert!(failed.is_err());
        let pool_state = manager.pool.state.lock().unwrap();
        assert_eq!(pool_state.total, 0);
        assert!(pool_state.available.is_empty());
        drop(pool_state);

        State::put(&mut state, b"first-acknowledged")
            .expect("put must use a fresh connection");
        writer
            .write_batch(
                "p",
                &[
                    BatchOp::PutEvent {
                        collection: "r01_events",
                        key: "01-acknowledged",
                        data: b"committed",
                    },
                    BatchOp::PutState {
                        store: "r01_batch_state",
                        data: b"committed",
                    },
                ],
            )
            .expect("batch must use a fresh connection");

        let mut victim =
            manager.create_collection("victim_events", "p").unwrap();
        Collection::put(&mut victim, "event", b"purge-me").unwrap();
        manager
            .purge_scopes(&[PurgeScope {
                store: "victim",
                prefix: "p",
            }])
            .expect("purge must work after a discarded batch connection");
        assert!(Collection::last(&victim).unwrap().is_none());

        // Exercise the independent purge rollback path as well. The external
        // table has no prefix column, so DELETE fails after BEGIN IMMEDIATE.
        {
            let admin = manager.admin_conn.lock().unwrap();
            admin
                .execute_batch(
                    "CREATE TABLE broken_events (other TEXT NOT NULL); \
                     INSERT INTO broken_events (other) VALUES ('keep');",
                )
                .unwrap();
        }
        arm_fail_rollback_for_tests();
        assert!(
            manager
                .purge_scopes(&[PurgeScope {
                    store: "broken",
                    prefix: "p",
                }])
                .is_err()
        );
        let pool_state = manager.pool.state.lock().unwrap();
        assert_eq!(pool_state.total, 0);
        assert!(pool_state.available.is_empty());
        drop(pool_state);

        State::put(&mut state, b"final-acknowledged")
            .expect("put after failed purge rollback must succeed");
        writer
            .write_batch(
                "p",
                &[BatchOp::PutEvent {
                    collection: "r01_events",
                    key: "02-acknowledged",
                    data: b"committed",
                }],
            )
            .expect("batch after failed purge rollback must succeed");
        Collection::put(&mut events, "03-acknowledged", b"committed")
            .expect("collection put after failed rollback must succeed");

        drop(victim);
        drop(events);
        drop(state);
        drop(writer);
        manager.stop().expect("clean shutdown before reopening");

        let reopened =
            SqliteManager::new(dir.path(), Durability::Relaxed, None).unwrap();
        let events = reopened.create_collection("r01_events", "p").unwrap();
        let keys = events
            .iter(false)
            .unwrap()
            .map(|entry| entry.map(|(key, _)| key))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            keys,
            vec!["01-acknowledged", "02-acknowledged", "03-acknowledged"],
            "only acknowledged commits may survive reopening"
        );
        let state = reopened.create_state("r01_state", "p").unwrap();
        assert_eq!(State::get(&state).unwrap(), b"final-acknowledged");
        let batch_state =
            reopened.create_state("r01_batch_state", "p").unwrap();
        assert_eq!(State::get(&batch_state).unwrap(), b"committed");
        let victim = reopened.create_collection("victim_events", "p").unwrap();
        assert!(Collection::last(&victim).unwrap().is_none());
        let admin = reopened.admin_conn.lock().unwrap();
        let preserved: String = admin
            .query_row("SELECT other FROM broken_events", (), |row| row.get(0))
            .unwrap();
        assert_eq!(preserved, "keep");
    }

    #[test]
    fn test_real_commit_failure_is_concurrent_with_control_batch() {
        let marked_dir = tempfile::tempdir().unwrap();
        let control_dir = tempfile::tempdir().unwrap();
        let marked_manager =
            SqliteManager::new(marked_dir.path(), Durability::Relaxed, None)
                .unwrap();
        let control_manager =
            SqliteManager::new(control_dir.path(), Durability::Relaxed, None)
                .unwrap();

        // A deferred FK fails in SQLite itself at COMMIT, after PutState has
        // succeeded. This does not use the synthetic commit failpoint.
        {
            let admin = marked_manager.admin_conn.lock().unwrap();
            admin
                .execute_batch(
                    "CREATE TABLE parent (value BLOB PRIMARY KEY); \
                     CREATE TABLE marked_states ( \
                         prefix TEXT NOT NULL, \
                         value BLOB NOT NULL REFERENCES parent(value) \
                             DEFERRABLE INITIALLY DEFERRED, \
                         PRIMARY KEY (prefix) \
                     );",
                )
                .unwrap();
        }
        control_manager.create_state("control_states", "p").unwrap();
        {
            // foreign_keys is connection-local. Seed the only idle pooled
            // connection so the marked batch runs with enforcement enabled.
            let conn = marked_manager.pool.checkout().unwrap();
            conn.execute_batch("PRAGMA foreign_keys=ON").unwrap();
        }

        let marked_writer =
            marked_manager.batch_writer().expect("marked batch writer");
        let control_writer = control_manager
            .batch_writer()
            .expect("control batch writer");
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let marked_barrier = Arc::clone(&barrier);
        let marked = std::thread::spawn(move || {
            arm_commit_barrier_for_tests(marked_barrier);
            marked_writer.write_batch(
                "p",
                &[BatchOp::PutState {
                    store: "marked_states",
                    data: b"orphan",
                }],
            )
        });
        let control_barrier = Arc::clone(&barrier);
        let control = std::thread::spawn(move || {
            arm_commit_barrier_for_tests(control_barrier);
            control_writer.write_batch(
                "p",
                &[BatchOp::PutState {
                    store: "control_states",
                    data: b"acknowledged",
                }],
            )
        });

        // Joining both proves that they rendezvoused inside COMMIT: neither
        // batch could finish before the other reached the same engine call.
        let marked_result = marked.join().expect("marked thread panicked");
        control
            .join()
            .expect("control thread panicked")
            .expect("unmarked concurrent COMMIT must succeed");
        match marked_result {
            Err(Error::Store {
                code, operation, ..
            }) => {
                assert_eq!(
                    code,
                    Some(rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
                );
                assert_eq!(operation, StoreOperation::ExecuteBatch);
            }
            other => panic!("expected engine COMMIT failure, got {other:?}"),
        }

        let marked_state =
            marked_manager.create_state("marked_states", "p").unwrap();
        assert!(State::get(&marked_state).is_err());
        let control_state =
            control_manager.create_state("control_states", "p").unwrap();
        assert_eq!(State::get(&control_state).unwrap(), b"acknowledged");
        drop(marked_state);
        drop(control_state);
        marked_manager.stop().unwrap();
        control_manager.stop().unwrap();

        let marked_manager =
            SqliteManager::new(marked_dir.path(), Durability::Relaxed, None)
                .unwrap();
        let control_manager =
            SqliteManager::new(control_dir.path(), Durability::Relaxed, None)
                .unwrap();
        let marked_state =
            marked_manager.create_state("marked_states", "p").unwrap();
        assert!(State::get(&marked_state).is_err());
        let control_state =
            control_manager.create_state("control_states", "p").unwrap();
        assert_eq!(State::get(&control_state).unwrap(), b"acknowledged");
    }
}

#[cfg(test)]
mod batch_extra_tests {
    use super::*;

    #[test]
    fn test_collection_new_rejects_malicious_table() {
        let manager = SqliteManager::default();
        let result = SqliteCollection::new(
            manager,
            "t; DROP TABLE batch_events; --",
            "p",
        );
        assert!(
            result.is_err(),
            "table names must be validated at construction"
        );
    }

    #[test]
    fn test_batch_empty_is_noop() {
        let manager = SqliteManager::default();
        let writer = manager.batch_writer().expect("sqlite supports batch");
        assert!(writer.write_batch("p", &[]).is_ok());
    }

    #[test]
    fn test_last_on_large_table_returns_last_key() {
        let manager = SqliteManager::default();
        let mut events = manager.create_collection("big", "p").unwrap();
        for i in 0..1500u64 {
            Collection::put(&mut events, &format!("{:020}", i), b"v").unwrap();
        }
        let (key, _) = Collection::last(&events)
            .unwrap()
            .expect("table is not empty");
        assert_eq!(key, format!("{:020}", 1499u64));
    }

    #[test]
    fn test_get_by_range_matches_default_semantics() {
        let manager = SqliteManager::default();
        let mut events = manager.create_collection("rng", "p").unwrap();
        for i in 0..10u64 {
            Collection::put(&mut events, &format!("{:020}", i), &[i as u8])
                .unwrap();
        }

        // Forward from exclusive key.
        let values =
            Collection::get_by_range(&events, Some(&format!("{:020}", 2)), 3)
                .unwrap();
        assert_eq!(values, vec![vec![3u8], vec![4u8], vec![5u8]]);

        // Reverse from exclusive key.
        let values =
            Collection::get_by_range(&events, Some(&format!("{:020}", 7)), -2)
                .unwrap();
        assert_eq!(values, vec![vec![6u8], vec![5u8]]);

        // Missing `from` is an error, like the default implementation.
        assert!(Collection::get_by_range(&events, Some("nope"), 3).is_err());

        // Unbounded reverse.
        let values = Collection::get_by_range(&events, None, -2).unwrap();
        assert_eq!(values, vec![vec![9u8], vec![8u8]]);
    }

    #[test]
    fn test_concurrent_writers_all_succeed() {
        let manager = SqliteManager::default();
        manager.create_collection("conc", "p").unwrap();

        let handles: Vec<_> = (0..8u64)
            .map(|t| {
                let manager = manager.clone();
                std::thread::spawn(move || {
                    let mut events =
                        manager.create_collection("conc", "p").unwrap();
                    for i in 0..25u64 {
                        let key = format!("{:020}", t * 25 + i);
                        Collection::put(&mut events, &key, b"v").unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("writer thread panicked");
        }

        let events = manager.create_collection("conc", "p").unwrap();
        let (last_key, _) =
            Collection::last(&events).unwrap().expect("rows expected");
        assert_eq!(last_key, format!("{:020}", 8u64 * 25 - 1));
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[test]
    fn test_stop_survives_busy_checkpoint() {
        let manager = SqliteManager::default();
        manager.create_state("s", "p").unwrap();

        // A competing connection holds a RESERVED lock; stop() must still
        // complete (waiting out or warning on the busy checkpoint).
        let holder = Connection::open_with_flags(
            &manager.pool.path,
            OpenFlags::SQLITE_OPEN_READ_WRITE,
        )
        .unwrap();
        holder.execute_batch("BEGIN IMMEDIATE;").unwrap();
        holder
            .execute("INSERT INTO s (prefix, value) VALUES ('p', x'00')", ())
            .unwrap();

        let handle = std::thread::spawn(move || manager.stop());
        std::thread::sleep(std::time::Duration::from_millis(200));
        holder.execute_batch("COMMIT;").unwrap();
        handle
            .join()
            .expect("stop thread panicked")
            .expect("stop must tolerate a busy checkpoint");
    }
}

#[cfg(test)]
mod sqlite_code_tests {
    use super::*;
    use rusqlite::ffi::{Error as FfiError, ErrorCode};

    #[test]
    fn test_sqlite_error_preserves_extended_code() {
        let busy = SqliteError::SqliteFailure(
            FfiError {
                code: ErrorCode::DatabaseBusy,
                extended_code: std::num::NonZero::new(5)
                    .expect("5 must be non-zero"),
            },
            None,
        );
        match sqlite_store_error(StoreOperation::Insert, busy) {
            Error::Store {
                code, operation, ..
            } => {
                assert_eq!(code, Some(5));
                assert_eq!(operation, StoreOperation::Insert);
            }
            other => panic!("expected Store error, got {other:?}"),
        }

        // Non-engine errors carry no code.
        match sqlite_store_error(
            StoreOperation::Insert,
            SqliteError::QueryReturnedNoRows,
        ) {
            Error::Store { code, .. } => assert_eq!(code, None),
            other => panic!("expected Store error, got {other:?}"),
        }
    }

    #[test]
    fn test_sqlite_get_error_preserves_extended_code() {
        let busy = SqliteError::SqliteFailure(
            FfiError {
                code: ErrorCode::DatabaseBusy,
                extended_code: std::num::NonZero::new(
                    rusqlite::ffi::SQLITE_BUSY,
                )
                .expect("SQLITE_BUSY must be non-zero"),
            },
            None,
        );
        match sqlite_get_error("key".to_owned(), busy) {
            Error::Get { key, code, .. } => {
                assert_eq!(key, "key");
                assert_eq!(code, Some(rusqlite::ffi::SQLITE_BUSY));
            }
            other => panic!("expected Get error, got {other:?}"),
        }

        let corrupt = SqliteError::SqliteFailure(
            FfiError {
                code: ErrorCode::DatabaseCorrupt,
                extended_code: std::num::NonZero::new(
                    rusqlite::ffi::SQLITE_CORRUPT,
                )
                .expect("SQLITE_CORRUPT must be non-zero"),
            },
            None,
        );
        match sqlite_get_error("key".to_owned(), corrupt) {
            Error::Get { code, .. } => {
                assert_eq!(code, Some(rusqlite::ffi::SQLITE_CORRUPT));
            }
            other => panic!("expected Get error, got {other:?}"),
        }

        assert!(matches!(
            sqlite_get_error(
                "missing".to_owned(),
                SqliteError::QueryReturnedNoRows
            ),
            Error::EntryNotFound { key } if key == "missing"
        ));
    }

    #[test]
    fn test_with_sqlite_operation_preserves_extended_code() {
        let busy = sqlite_store_error(
            StoreOperation::OpenConnection,
            SqliteError::SqliteFailure(
                FfiError {
                    code: ErrorCode::DatabaseBusy,
                    extended_code: std::num::NonZero::new(
                        rusqlite::ffi::SQLITE_BUSY,
                    )
                    .expect("SQLITE_BUSY must be non-zero"),
                },
                None,
            ),
        );
        match with_sqlite_operation(StoreOperation::LockConnection, busy) {
            Error::Store {
                operation, code, ..
            } => {
                assert_eq!(operation, StoreOperation::LockConnection);
                assert_eq!(code, Some(rusqlite::ffi::SQLITE_BUSY));
            }
            other => panic!("expected Store error, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod prefix_validation_tests {
    use super::*;

    #[test]
    fn test_dotted_prefix_rejected() {
        let manager = SqliteManager::default();
        assert!(manager.create_collection("c", "a.b").is_err());
        assert!(manager.create_state("s", "a.b").is_err());
        assert!(manager.create_collection("c", "").is_err());
    }
}

#[cfg(test)]
mod durability_tests {
    use super::*;
    use ave_actors_store::database::Durability;

    #[test]
    fn test_durability_maps_to_synchronous_mode() {
        for (durability, expected) in
            [(Durability::Sync, 2i64), (Durability::Relaxed, 1i64)]
        {
            let dir = tempfile::tempdir().unwrap();
            let conn = open_with_tuning(
                dir.path().join("database.db"),
                durability,
                tuning_for_ram(1024),
                Instant::now() + Duration::from_secs(5),
                true,
            )
            .unwrap();
            // PRAGMA synchronous reports 2=FULL, 1=NORMAL.
            let mode: i64 = conn
                .query_row("PRAGMA synchronous;", (), |row| row.get(0))
                .unwrap();
            assert_eq!(mode, expected, "{durability:?} maps correctly");
        }
    }
}

#[cfg(test)]
mod commit_failure_tests {
    use super::*;
    use ave_actors_store::database::BatchOp;

    #[test]
    fn test_commit_failure_rolls_back_and_recycles_cleanly() {
        let manager = SqliteManager::default();
        manager.create_collection("cb_events", "p").unwrap();
        manager.create_state("cb_states", "p").unwrap();
        let writer = manager.batch_writer().expect("sqlite supports batch");

        arm_fail_commit_for_tests();
        let result = writer.write_batch(
            "p",
            &[
                BatchOp::PutEvent {
                    collection: "cb_events",
                    key: "00000000000000000000",
                    data: b"event",
                },
                BatchOp::PutState {
                    store: "cb_states",
                    data: b"snapshot",
                },
            ],
        );
        assert!(result.is_err(), "armed commit failure must surface");

        // Nothing applied, and the pooled connection was rolled back, so
        // the very next batch on a (possibly reused) connection works.
        let events = manager.create_collection("cb_events", "p").unwrap();
        assert!(
            Collection::get(&events, "00000000000000000000").is_err(),
            "rolled-back event must not be visible"
        );
        writer
            .write_batch(
                "p",
                &[BatchOp::PutState {
                    store: "cb_states",
                    data: b"snapshot",
                }],
            )
            .expect("pool connection must be clean after rollback");
        let states = manager.create_state("cb_states", "p").unwrap();
        assert_eq!(State::get(&states).unwrap(), b"snapshot".to_vec());
    }
    #[test]
    fn test_schema_conflict_between_state_and_collection() {
        let manager = SqliteManager::default();
        manager.create_state("shared", "p").unwrap();
        assert!(
            manager.create_collection("shared", "p").is_err(),
            "a state table must not be silently accepted as a collection"
        );
        // The original state table remains usable.
        let mut state = manager.create_state("shared", "p").unwrap();
        ave_actors_store::database::State::put(&mut state, b"v").unwrap();
        assert_eq!(
            ave_actors_store::database::State::get(&state).unwrap(),
            b"v"
        );
    }

    #[test]
    fn test_schema_conflict_between_collection_and_state() {
        let manager = SqliteManager::default();
        manager.create_collection("shared2", "p").unwrap();
        assert!(
            manager.create_state("shared2", "p").is_err(),
            "a collection table must not be silently accepted as a state"
        );
    }

    #[test]
    fn test_batch_rejects_invalid_prefix() {
        use ave_actors_store::database::BatchOp;

        let manager = SqliteManager::default();
        let writer = manager.batch_writer().expect("batch writer");
        let result = writer.write_batch(
            "a.b",
            &[BatchOp::PutState {
                store: "batch_states",
                data: b"x",
            }],
        );
        assert!(result.is_err(), "dotted prefixes must be rejected");
    }

    #[test]
    fn test_closing_pool_refuses_new_checkouts() {
        let manager = SqliteManager::default();
        manager
            .pool
            .closing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            manager.pool.checkout().is_err(),
            "shutdown must reject new checkouts"
        );
    }

    #[test]
    fn test_discarded_connection_is_not_returned_to_pool() {
        let manager = SqliteManager::default();
        let mut conn = manager.pool.checkout().expect("checkout");
        conn.discard_on_drop();
        drop(conn);
        let state = manager.pool.state.lock().unwrap();
        assert_eq!(state.total, 0, "discarded connection must be closed");
        assert!(state.available.is_empty());
    }

    #[test]
    fn test_commit_failure_failpoint_is_thread_local() {
        use ave_actors_store::database::BatchOp;

        let manager = SqliteManager::default();
        manager.create_collection("thread_events", "p").unwrap();
        let writer = manager.batch_writer().expect("batch writer");

        arm_fail_commit_for_tests();
        let failed = writer.write_batch(
            "p",
            &[BatchOp::PutEvent {
                collection: "thread_events",
                key: "a",
                data: b"1",
            }],
        );
        assert!(failed.is_err(), "armed commit must fail");

        // Another thread has its own failpoint flag and must commit.
        let control_manager = manager.clone();
        let handle = std::thread::spawn(move || {
            let writer = control_manager.batch_writer().expect("batch writer");
            writer.write_batch(
                "p",
                &[BatchOp::PutEvent {
                    collection: "thread_events",
                    key: "b",
                    data: b"2",
                }],
            )
        });
        assert!(
            handle.join().expect("thread").is_ok(),
            "control batch in another thread must commit"
        );
    }

    #[test]
    fn test_rollback_failure_discards_connection() {
        use ave_actors_store::database::BatchOp;

        let manager = SqliteManager::default();
        manager.create_collection("rb_events", "p").unwrap();
        let writer = manager.batch_writer().expect("batch writer");

        // Force a statement error, then make the compensating ROLLBACK fail.
        arm_fail_rollback_for_tests();
        let result = writer.write_batch(
            "p",
            &[BatchOp::PutEvent {
                collection: "missing_table",
                key: "a",
                data: b"1",
            }],
        );
        assert!(result.is_err());
        let state = manager.pool.state.lock().unwrap();
        assert_eq!(
            state.total, 0,
            "a connection with a failed rollback must not return to the pool"
        );
    }

    #[test]
    fn test_batch_fence_mismatch_writes_nothing() {
        use ave_actors_store::database::{BatchOp, State};

        let manager = SqliteManager::default();
        let mut fence = manager.create_state("fence_state", "p").unwrap();
        State::put(&mut fence, b"current").unwrap();
        let writer = manager.batch_writer().expect("batch writer");
        let result = writer.write_batch(
            "p",
            &[
                BatchOp::CheckFence {
                    store: "fence_state",
                    expected: b"stale",
                },
                BatchOp::PutState {
                    store: "fence_state",
                    data: b"new",
                },
            ],
        );
        assert!(result.is_err(), "stale fence must reject the batch");
        assert_eq!(State::get(&fence).unwrap(), b"current");
    }

    #[test]
    fn test_batch_fence_match_applies_atomically() {
        use ave_actors_store::database::{BatchOp, State};

        let manager = SqliteManager::default();
        let mut fence = manager.create_state("fence_ok", "p").unwrap();
        State::put(&mut fence, b"current").unwrap();
        let writer = manager.batch_writer().expect("batch writer");
        writer
            .write_batch(
                "p",
                &[
                    BatchOp::CheckFence {
                        store: "fence_ok",
                        expected: b"current",
                    },
                    BatchOp::PutState {
                        store: "fence_ok",
                        data: b"new",
                    },
                ],
            )
            .expect("matching fence");
        assert_eq!(State::get(&fence).unwrap(), b"new");
    }
    #[test]
    fn test_state_compare_and_swap_is_atomic() {
        use ave_actors_store::database::State;

        let manager = SqliteManager::default();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let mut handles = Vec::new();
        for value in [b"a".as_slice(), b"b".as_slice()] {
            let manager = manager.clone();
            let barrier = Arc::clone(&barrier);
            let value = value.to_vec();
            handles.push(std::thread::spawn(move || {
                let mut state = manager.create_state("cas_state", "p").unwrap();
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
        assert_eq!(wins, 1, "only one insertion may create the row");
    }

    #[test]
    fn test_empty_purge_and_empty_batch_skip_checkout() {
        let valid_dir = tempfile::tempdir().unwrap();
        let valid_path = valid_dir.path().join("database.db");
        let admin_conn = open_with_tuning(
            &valid_path,
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        )
        .unwrap();
        let pool = Arc::new(SqlitePool {
            path: PathBuf::from("/dev/null/invalid_sqlite_path"),
            durability: Durability::Relaxed,
            tuning: tuning_for_ram(1024),
            max_size: 1,
            idle_keep: 1,
            checkout_timeout: Duration::from_secs(5),
            closing: AtomicBool::new(false),
            #[cfg(test)]
            temp_dir: None,
            state: Mutex::new(PoolState {
                available: Vec::new(),
                total: 0,
            }),
            condvar: Condvar::new(),
        });
        let manager = SqliteManager {
            admin_conn: Arc::new(Mutex::new(admin_conn)),
            pool,
            #[cfg(test)]
            temp_dir: None,
        };
        manager.purge_scopes(&[]).expect("empty purge");
        let writer = manager.batch_writer().expect("batch writer");
        writer.write_batch("prefix", &[]).expect("empty batch");
        assert_eq!(
            manager.pool.state.lock().unwrap().total,
            0,
            "empty operations must not check out a connection"
        );
    }

    #[test]
    fn test_batch_writer_caches_preformatted_statements() {
        let manager = SqliteManager::default();
        let writer = SqliteBatchWriter {
            manager,
            statements: Arc::new(Mutex::new(HashMap::new())),
        };
        let first = writer.statements_for("events_a");
        let again = writer.statements_for("events_a");
        assert!(Arc::ptr_eq(&first, &again));
        let second = writer.statements_for("states_b");
        assert!(!Arc::ptr_eq(&first, &second));
        let cache = writer.statements.lock().unwrap();
        assert_eq!(cache.len(), 2);
        assert!(cache.contains_key("events_a"));
        assert!(cache.contains_key("states_b"));
    }
}

#[cfg(test)]
mod pragma_mode_tests {
    use super::*;

    #[test]
    fn test_apply_pragmas_rejects_effective_non_wal_mode() {
        let conn = Connection::open_in_memory().expect("in-memory connection");
        let err = apply_pragmas(
            &conn,
            Durability::Relaxed,
            tuning_for_ram(1024),
            true,
            Instant::now() + Duration::from_secs(1),
        )
        .expect_err("in-memory databases cannot enter WAL mode");
        let message = err.to_string();
        assert!(
            message.contains("WAL") && message.contains("memory"),
            "unexpected error: {message}"
        );
        match err.into_store_error() {
            Error::Store {
                operation,
                reason,
                code: None,
                ..
            } => {
                assert_eq!(operation, StoreOperation::ExecuteBatch);
                assert!(reason.contains("WAL"), "{reason}");
            }
            other => panic!("expected Store error, got {other:?}"),
        }
    }

    #[test]
    fn test_open_with_tuning_rejects_degraded_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("degraded_wal.db");
        arm_pragma_outcome_for_tests(PragmaOutcomeForTests::WalDegraded);
        let result = open_with_tuning(
            &path,
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        );
        clear_pragma_outcome_for_tests();
        match result {
            Err(Error::Store {
                operation,
                reason,
                code: None,
                ..
            }) => {
                assert_eq!(operation, StoreOperation::ExecuteBatch);
                assert!(reason.contains("WAL"), "{reason}");
                assert!(reason.contains("delete"), "{reason}");
            }
            other => panic!("expected WAL Store error, got {other:?}"),
        }

        let conn = open_with_tuning(
            &path,
            Durability::Relaxed,
            tuning_for_ram(1024),
            Instant::now() + Duration::from_secs(5),
            true,
        )
        .expect("subsequent open without failpoint must succeed");
        let mode: String = conn
            .query_row("PRAGMA journal_mode", (), |row| row.get(0))
            .unwrap();
        assert!(mode.eq_ignore_ascii_case("wal"), "mode was {mode}");
    }

    #[test]
    fn test_manager_new_reports_degraded_wal() {
        let dir = tempfile::tempdir().unwrap();
        arm_pragma_outcome_for_tests(PragmaOutcomeForTests::WalDegraded);
        let result = SqliteManager::new(dir.path(), Durability::Relaxed, None);
        clear_pragma_outcome_for_tests();
        match result {
            Err(Error::CreateStore { reason }) => {
                assert!(reason.contains("WAL"), "{reason}");
                assert!(reason.contains("delete"), "{reason}");
            }
            Ok(_) => panic!("expected CreateStore WAL error, got Ok"),
            Err(other) => {
                panic!("expected CreateStore WAL error, got {other:?}")
            }
        }
    }

    #[test]
    fn test_stop_skips_checkpoint_when_effective_mode_is_not_wal() {
        let manager = SqliteManager::default();
        {
            let conn = manager.admin_conn.lock().unwrap();
            let mode: String = conn
                .query_row("PRAGMA journal_mode=DELETE", (), |row| row.get(0))
                .expect("switch journal mode");
            assert!(mode.eq_ignore_ascii_case("delete"), "mode was {mode}");
        }
        manager
            .stop()
            .expect("stop with non-WAL mode must be best-effort");
    }
}
