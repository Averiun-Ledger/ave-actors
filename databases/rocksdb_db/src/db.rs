//! RocksDB store implementation.
//!

use ave_actors_store::{
    Error, StoreOperation,
    config::{MachineSpec, resolve_spec},
    database::{
        BatchOp, BatchWrite, Collection, DbManager, Durability, PurgeScope,
        State, rotate_fence_generation, validate_key_prefix,
    },
};

use rocksdb::{
    BlockBasedOptions, BoundColumnFamily, Cache, ColumnFamilyDescriptor, DB,
    DBCompactionStyle, DBCompressionType, DBIteratorWithThreadMode, Direction,
    IteratorMode, LogLevel, Options, ReadOptions, WriteBatch,
    WriteBufferManager, WriteOptions,
};
use tracing::{debug, error, info, warn};

use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};
/// Per-prefix exclusion for fence check+write units.
///
/// Only operations on the same store prefix need to serialize against each
/// other (and against state compare-and-swap); independent prefixes retain
/// RocksDB's native write concurrency. Entries are weak so idle prefixes are
/// reclaimed automatically.
#[derive(Default)]
struct PrefixLocks {
    map: std::sync::Mutex<
        std::collections::HashMap<
            String,
            std::sync::Weak<std::sync::Mutex<()>>,
        >,
    >,
}

impl PrefixLocks {
    fn new() -> Self {
        Self::default()
    }

    fn mutex_for(&self, prefix: &str) -> Arc<std::sync::Mutex<()>> {
        let mut map = self
            .map
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) =
            map.get(prefix).and_then(std::sync::Weak::upgrade)
        {
            return existing;
        }
        if map.len() >= 64 {
            map.retain(|_, weak| weak.strong_count() > 0);
        }
        let lock = Arc::new(std::sync::Mutex::new(()));
        map.insert(prefix.to_owned(), Arc::downgrade(&lock));
        lock
    }

    fn with_prefix_lock<R>(&self, prefix: &str, f: impl FnOnce() -> R) -> R {
        let lock = self.mutex_for(prefix);
        let _guard =
            lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        f()
    }
}

/// Atomic multi-write handle over a shared RocksDB instance.
///
/// Every op lands in a single [`WriteBatch`] applied with one `write_opt`
/// call, which RocksDB guarantees all-or-nothing (durable across crashes
/// once acknowledged). Key mapping matches the handle implementations:
/// events as `{prefix}.{key}`, states as `{prefix}`.
struct RocksBatchWriter {
    db: Arc<DB>,
    /// Preconfigured write options reused by every batch write.
    write_options: WriteOptions,
    /// Serializes fence verification with the write batch per prefix.
    fence_lock: Arc<PrefixLocks>,
    #[cfg(test)]
    after_fence_check: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    #[allow(dead_code)]
    temp_dir: Option<TestDatabaseDir>,
}

impl BatchWrite for RocksBatchWriter {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), Error> {
        if ops.is_empty() {
            return Ok(());
        }
        validate_key_prefix(prefix)?;
        self.fence_lock.with_prefix_lock(prefix, || {
            // Verify fences before building any mutation.
            for op in ops {
                if let BatchOp::CheckFence { store, expected } = *op {
                    let Some(handle) = self.db.cf_handle(store) else {
                        return Err(Error::Store {
                            source: None,
                            code: None,
                            operation: StoreOperation::CheckFence,
                            reason: format!(
                                "fence column family '{store}' does not exist"
                            ),
                        });
                    };
                    let current =
                        self.db.get_cf(&handle, prefix).map_err(|e| {
                            Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::CheckFence,
                                reason: format!("{e:?}"),
                            }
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
            #[cfg(test)]
            if let Some(hook) = &self.after_fence_check {
                hook();
            }
            let mut batch = WriteBatch::default();
            // Reuse key buffers across every op in this batch instead of
            // formatting a new String per event.
            let mut key_buf = String::with_capacity(prefix.len() + 32);
            let mut end_buf = String::with_capacity(prefix.len() + 32);
            for op in ops {
                match *op {
                    BatchOp::CheckFence { .. } => {}
                    BatchOp::DeleteState { store } => {
                        let Some(handle) = self.db.cf_handle(store) else {
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::ColumnAccess,
                                reason:
                                    "RocksDB column for the store does not \
                                     exist."
                                        .to_owned(),
                            });
                        };
                        batch.delete_cf(&handle, prefix);
                    }
                    BatchOp::DeleteEventRange {
                        collection,
                        start,
                        end,
                    } => {
                        let Some(handle) = self.db.cf_handle(collection) else {
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::ColumnAccess,
                                reason:
                                    "RocksDB column for the store does not \
                                     exist."
                                        .to_owned(),
                            });
                        };
                        key_buf.clear();
                        key_buf.push_str(prefix);
                        key_buf.push('.');
                        key_buf.push_str(start);
                        end_buf.clear();
                        end_buf.push_str(prefix);
                        end_buf.push('.');
                        end_buf.push_str(end);
                        // Range-delete end is exclusive; append the smallest
                        // byte so the inclusive logical end is removed too.
                        end_buf.push('\0');
                        batch.delete_range_cf(
                            &handle,
                            key_buf.as_bytes(),
                            end_buf.as_bytes(),
                        );
                    }
                    BatchOp::PurgeEvents { collection } => {
                        let Some(handle) = self.db.cf_handle(collection) else {
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::ColumnAccess,
                                reason:
                                    "RocksDB column for the store does not \
                                     exist."
                                        .to_owned(),
                            });
                        };
                        key_buf.clear();
                        key_buf.push_str(prefix);
                        key_buf.push('.');
                        end_buf.clear();
                        end_buf.push_str(prefix);
                        end_buf.push('/');
                        batch.delete_range_cf(
                            &handle,
                            key_buf.as_bytes(),
                            end_buf.as_bytes(),
                        );
                    }
                    BatchOp::PutEvent {
                        collection,
                        key,
                        data,
                    } => {
                        let Some(handle) = self.db.cf_handle(collection) else {
                            error!(
                                cf = collection,
                                "Column family not found for batch event"
                            );
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::ColumnAccess,
                                reason:
                                    "RocksDB column for the store does not \
                                     exist."
                                        .to_owned(),
                            });
                        };
                        key_buf.clear();
                        key_buf.push_str(prefix);
                        key_buf.push('.');
                        key_buf.push_str(key);
                        batch.put_cf(&handle, key_buf.as_bytes(), data);
                    }
                    BatchOp::PutState { store, data } => {
                        let Some(handle) = self.db.cf_handle(store) else {
                            error!(
                                cf = store,
                                "Column family not found for batch state"
                            );
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::ColumnAccess,
                                reason:
                                    "RocksDB column for the store does not \
                                     exist."
                                        .to_owned(),
                            });
                        };
                        batch.put_cf(&handle, prefix, data);
                    }
                }
            }
            self.db.write_opt(batch, &self.write_options).map_err(|e| {
                error!(error = %e, "Failed to write batch");
                Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::RocksdbOperation,
                    reason: format!("{:?}", e),
                }
            })
        })
    }
}

#[cfg(test)]
#[derive(Clone)]
struct TestDatabaseDir(Arc<tempfile::TempDir>);

/// RocksDB database manager for persistent actor storage.
/// Manages RocksDB instances and provides factory methods for creating
/// column families for event storage and state snapshots.
///
/// # Storage Model
///
/// - **Collections**: RocksDB column families for event storage
/// - **State**: RocksDB column families for state snapshots
/// - **Connection**: Thread-safe shared DB instance using `Arc<DB>`
/// - **Column Families**: Separate namespaces for different actors
///
#[derive(Clone)]
pub struct RocksDbManager {
    /// RocksDB configuration options.
    opts: Options,
    /// Path to the database directory (needed for CF listing on stop).
    path: PathBuf,
    /// Thread-safe shared RocksDB instance.
    db: Arc<DB>,
    /// Per-write durability policy.
    strong_durability: Durability,
    /// Per-prefix serialization of atomic fence+write batches.
    fence_lock: Arc<PrefixLocks>,
    /// Shared aggregate memtable limit, retained for deterministic tests.
    #[cfg(test)]
    write_buffer_manager: WriteBufferManager,
    /// Test-only ownership of the database directory (dropped with the
    /// manager/pool; never read directly).
    #[cfg(test)]
    #[allow(dead_code)]
    temp_dir: Option<TestDatabaseDir>,
}

impl RocksDbManager {
    /// Creates a new RocksDB database manager.
    /// Opens or creates a RocksDB database at the specified path,
    /// loading all existing column families.
    ///
    /// # Arguments
    ///
    /// * `path` - Directory path where the RocksDB database will be created.
    ///   Unlike `SqliteManager::new` (which creates `path/database.db`),
    ///   `path` itself is opened as the RocksDB database directory.
    /// * `durability` - [`Durability::Sync`] syncs every write to the WAL;
    ///   [`Durability::Relaxed`] returns once writes reach OS buffers
    ///   (faster, small window of loss on crash).
    ///
    /// # Returns
    ///
    /// Returns a new RocksDbManager instance.
    ///
    /// # Errors
    ///
    /// Returns Error::CreateStore if:
    /// - The directory cannot be created
    /// - The RocksDB database cannot be opened
    ///
    /// # Behavior
    ///
    /// - Creates the directory if it doesn't exist
    /// - Lists and opens all existing column families
    /// - Enables "create_if_missing" option
    ///
    pub fn new(
        path: &Path,
        durability: Durability,
        spec: Option<MachineSpec>,
    ) -> Result<Self, Error> {
        Self::new_with_backend(
            path,
            durability,
            spec,
            |options, path| DB::list_cf(options, path),
            |options, path, descriptors| {
                DB::open_cf_descriptors(options, path, descriptors)
            },
        )
    }

    /// Opens a database through two small seams so enumeration failures can
    /// be tested without weakening the production error classification.
    fn new_with_backend<L, O, E>(
        path: &Path,
        durability: Durability,
        spec: Option<MachineSpec>,
        list_cf: L,
        open: O,
    ) -> Result<Self, Error>
    where
        L: FnOnce(&Options, &Path) -> Result<Vec<String>, E>,
        O: FnOnce(
            &Options,
            &Path,
            Vec<ColumnFamilyDescriptor>,
        ) -> Result<DB, E>,
        E: std::fmt::Debug + std::fmt::Display,
    {
        info!("Creating RocksDB database manager");
        if !path.exists() {
            debug!("Path does not exist, creating it");
            fs::create_dir_all(path).map_err(|e| {
                error!(path = %path.display(), error = %e, "Failed to create RocksDB directory");
                Error::CreateStore {
                    reason: format!(
                    "fail RocksDB create directory: {}",
                    e
                ),
                }
            })?;
        }

        let spec = resolve_spec(spec).map_err(|e| {
            error!(error = %e, "Invalid machine spec for RocksDB manager");
            e
        })?;
        let (ram_mb, cores) = (spec.ram_mb, spec.cpu_cores);
        info!("RocksDB tuning: ram_mb={}, cpu_cores={}", ram_mb, cores);

        let mut options = Options::default();
        apply_common_tuning(&mut options);
        let _write_buffer_manager = apply_tuning(&mut options, ram_mb, cores);
        #[cfg(test)]
        options.enable_statistics();

        let cfs = match list_cf(&options, path) {
            Ok(cf_names) => {
                debug!(
                    count = cf_names.len(),
                    "Found existing column families"
                );
                cf_names
            }
            Err(err) => {
                // Only a genuinely new (absent or empty) directory may fall
                // back to the default CF. A non-empty directory without a
                // readable manifest is damaged, not new; surface the error
                // instead of reopening over it.
                let non_empty = path.exists()
                    && std::fs::read_dir(path)
                        .map(|mut entries| entries.next().is_some())
                        .unwrap_or(true);
                if non_empty {
                    error!(
                        path = %path.display(),
                        error = %err,
                        "Failed to enumerate column families"
                    );
                    return Err(Error::CreateStore {
                        reason: format!(
                            "cannot list column families for existing \
                             database '{}': {err:?}",
                            path.display()
                        ),
                    });
                }
                debug!("No existing column families, using default");
                vec!["default".to_string()]
            }
        };

        // Build descriptors for each existing column family.
        let cf_opts = options.clone();
        let cf_descriptors: Vec<_> = cfs
            .iter()
            .map(|cf| ColumnFamilyDescriptor::new(cf, cf_opts.clone()))
            .collect();

        // Open the database with all existing column families.
        debug!(path = %path.display(), "Opening RocksDB database");
        let db = open(&options, path, cf_descriptors).map_err(|e| {
            error!(path = %path.display(), error = %e, "Failed to open RocksDB");
            Error::CreateStore { reason: format!("Can not open RocksDB: {}", e) }
        })?;

        debug!("RocksDB database manager created successfully");
        Ok(Self {
            opts: options,
            path: path.to_path_buf(),
            db: Arc::new(db),
            strong_durability: durability,
            fence_lock: Arc::new(PrefixLocks::new()),
            #[cfg(test)]
            write_buffer_manager: _write_buffer_manager,
            #[cfg(test)]
            temp_dir: None,
        })
    }

    #[cfg(test)]
    fn raw_db(&self) -> Arc<DB> {
        Arc::clone(&self.db)
    }
}

fn apply_common_tuning(options: &mut Options) {
    options.create_if_missing(true);
    options.set_compaction_style(DBCompactionStyle::Level);
    options.set_level_compaction_dynamic_level_bytes(true);
    options.set_level_zero_file_num_compaction_trigger(8);
    options.set_level_zero_slowdown_writes_trigger(20);
    options.set_level_zero_stop_writes_trigger(36);
    options.set_compression_type(DBCompressionType::Lz4);
    options.set_bottommost_compression_type(DBCompressionType::Zstd);
    options.set_enable_pipelined_write(true);
    options.set_bytes_per_sync(2 * 1024 * 1024); // 2MB
    options.set_wal_bytes_per_sync(512 * 1024); // 512KB
    options.set_log_level(LogLevel::Warn);
    options.set_max_log_file_size(10 * 1024 * 1024); // 10MB per LOG
    options.set_keep_log_file_num(5);
    options.set_recycle_log_file_num(2);
    options.set_log_file_time_to_roll(60 * 60); // rotate hourly at worst
}

/// Compute RocksDB tuning parameters directly from available RAM and CPU cores.
///
/// These values are the TOTAL machine specs, not exclusive resources for the DB.
/// The OS, actor runtime, and other processes share the same RAM, so the budget
/// is intentionally conservative: 5 % of total RAM.
///
/// Distribution: 40 % → block cache · 40 % → write buffers · 20 % → WAL.
fn apply_tuning(
    options: &mut Options,
    ram_mb: u64,
    cores: usize,
) -> WriteBufferManager {
    // ── Parallelism ────────────────────────────────────────────────────────────
    // Cap at half the cores (floor 1, ceiling 4) so compaction threads don't
    // starve libp2p and the actor runtime on the same machine.
    let parallelism = ((cores / 2) as i32).clamp(1, 4);
    options.increase_parallelism(parallelism);

    // ── Memory budget: 5 % of total RAM ───────────────────────────────────────
    // Saturating arithmetic: `Custom { ram_mb: u64::MAX }` must not wrap.
    let budget = memory_budget_bytes(ram_mb); // bytes

    // Block cache: 40 % of budget, floor 4 MB, cap 512 MB
    let cache_bytes =
        (budget * 40 / 100).clamp(4 * 1024 * 1024, 512 * 1024 * 1024);

    // Write buffer count: scales with RAM
    let wb_count: u64 = match ram_mb {
        0..=1024 => 2,
        1025..=4096 => 3,
        4097..=16384 => 4,
        _ => 6,
    };

    // Write buffer size: 40 % of budget across all buffers, floor 4 MB, cap 256 MB
    let global_write_buffers = global_write_buffers_bytes(ram_mb);
    let wb_size = (global_write_buffers / wb_count)
        .clamp(4 * 1024 * 1024, 256 * 1024 * 1024);

    // WAL: 20 % of budget, floor 8 MB, cap 512 MB
    let wal_bytes =
        (budget * 20 / 100).clamp(8 * 1024 * 1024, 512 * 1024 * 1024);

    let merge: i32 = if wb_count <= 2 { 1 } else { 2 };

    // Per-CF size bounds a single hot column family. The shared manager
    // accounts for arena allocations across every CF, triggers aggregate
    // flushes, and stalls writers when flushing cannot hold the soft limit.
    // Cloning `Options` for another CF clones this same manager handle.
    let write_buffer_manager = WriteBufferManager::new_write_buffer_manager(
        usize_from_u64_saturating(global_write_buffers),
        true,
    );
    options.set_write_buffer_manager(&write_buffer_manager);
    options.set_write_buffer_size(usize_from_u64_saturating(wb_size));
    options.set_db_write_buffer_size(usize_from_u64_saturating(
        global_write_buffers,
    ));
    options.set_max_write_buffer_number(wb_count as i32);
    options.set_min_write_buffer_number_to_merge(merge);
    // SST size follows the write buffer but stays portable: unbounded it
    // would swing from ~5 MB on tiny hosts to ~100 MB on large ones,
    // making compaction behavior machine-dependent.
    options.set_target_file_size_base(sst_target_bytes(wb_size));
    options.set_max_total_wal_size(wal_bytes);

    // Bound open files with cores (flush/compaction parallelism scales the
    // same way); unbounded FDs risk exhaustion with many column families.
    options.set_max_open_files(max_open_files(cores));

    // ── Block cache ────────────────────────────────────────────────────────────
    let mut bb = BlockBasedOptions::default();
    // 16 KiB blocks favor the sequential event-log scans over point reads.
    bb.set_block_size(16 * 1024);
    bb.set_bloom_filter(10.0, false);
    bb.set_cache_index_and_filter_blocks(true);
    bb.set_block_cache(&Cache::new_lru_cache(usize_from_u64_saturating(
        cache_bytes,
    )));
    options.set_block_based_table_factory(&bb);
    write_buffer_manager
}

fn memory_budget_bytes(ram_mb: u64) -> u64 {
    // Saturating arithmetic: `Custom { ram_mb: u64::MAX }` must not wrap.
    ram_mb.saturating_mul(1024 * 1024).saturating_mul(5) / 100
}

fn global_write_buffers_bytes(ram_mb: u64) -> u64 {
    (memory_budget_bytes(ram_mb) * 40 / 100).max(4 * 1024 * 1024)
}

/// Converts a byte budget to `usize`, saturating on 32-bit targets instead
/// of truncating high bits of a `u64` budget.
fn usize_from_u64_saturating(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn write_options(sync: bool) -> WriteOptions {
    let mut opts = WriteOptions::default();
    opts.set_sync(sync);
    opts
}

/// SST target size derived from the write-buffer size, clamped to a
/// portable band so compaction behavior does not depend on host size.
fn sst_target_bytes(wb_size: u64) -> u64 {
    wb_size.clamp(16 * 1024 * 1024, 64 * 1024 * 1024)
}

/// Open-file ceiling derived from CPU cores.
fn max_open_files(cores: usize) -> i32 {
    ((cores * 128) as i32).clamp(256, 2048)
}

impl RocksDbManager {
    /// Validates a column family name: same `[A-Za-z_][A-Za-z0-9_]*` rule
    /// as SQLite identifiers, so both backends accept the same names.
    fn validate_cf_name(name: &str) -> Result<(), Error> {
        let mut chars = name.chars();
        let Some(first) = chars.next() else {
            return Err(Error::CreateStore {
                reason: "invalid column family name: empty".to_owned(),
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
                "invalid column family name '{name}': allowed pattern is [A-Za-z_][A-Za-z0-9_]*"
            ),
        })
    }

    fn ensure_cf(&self, name: &str) -> Result<(), Error> {
        Self::validate_cf_name(name)?;
        if self.db.cf_handle(name).is_some() {
            return Ok(());
        }
        match self.db.create_cf(name, &self.opts) {
            Ok(()) => Ok(()),
            Err(e) => {
                // Lost the creation race: another thread created it first.
                if self.db.cf_handle(name).is_some() {
                    debug!(cf = name, "Column family appeared concurrently");
                    return Ok(());
                }
                error!(cf = name, error = %e, "Failed to create column family");
                Err(Error::CreateStore {
                    reason: format!("{:?}", e),
                })
            }
        }
    }
}

impl DbManager<RocksDbStore, RocksDbStore> for RocksDbManager {
    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<RocksDbStore, Error> {
        validate_key_prefix(prefix)?;
        self.ensure_cf(name)?;
        debug!(cf = name, prefix = prefix, "Collection created");
        Ok(RocksDbStore {
            name: name.to_owned(),
            prefix: prefix.to_owned(),
            store: Arc::clone(&self.db),
            strong_durability: self.strong_durability,
            write_lock: Arc::clone(&self.fence_lock),
            #[cfg(test)]
            after_range_from_check: None,
            #[cfg(test)]
            temp_dir: self.temp_dir.clone(),
        })
    }

    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<RocksDbStore, Error> {
        validate_key_prefix(prefix)?;
        self.ensure_cf(name)?;
        debug!(cf = name, prefix = prefix, "State created");
        Ok(RocksDbStore {
            name: name.to_owned(),
            prefix: prefix.to_owned(),
            store: Arc::clone(&self.db),
            strong_durability: self.strong_durability,
            write_lock: Arc::clone(&self.fence_lock),
            #[cfg(test)]
            after_range_from_check: None,
            #[cfg(test)]
            temp_dir: self.temp_dir.clone(),
        })
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        let mut write_options = WriteOptions::default();
        write_options.set_sync(self.strong_durability.is_sync());
        Some(Box::new(RocksBatchWriter {
            db: Arc::clone(&self.db),
            write_options,
            fence_lock: Arc::clone(&self.fence_lock),
            #[cfg(test)]
            after_fence_check: None,
            #[cfg(test)]
            temp_dir: self.temp_dir.clone(),
        }))
    }

    fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
        for scope in scopes {
            validate_key_prefix(scope.prefix)?;
        }
        if scopes.is_empty() {
            return Ok(());
        }
        let mut prefixes: Vec<&str> =
            scopes.iter().map(|scope| scope.prefix).collect();
        prefixes.sort_unstable();
        prefixes.dedup();
        let locks: Vec<Arc<std::sync::Mutex<()>>> = prefixes
            .iter()
            .map(|prefix| self.fence_lock.mutex_for(prefix))
            .collect();
        let _guards: Vec<_> = locks
            .iter()
            .map(|lock| {
                lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
            })
            .collect();
        // One WriteBatch over every scope: all-or-nothing, same key
        // mapping as the handle implementations (events under
        // `{prefix}.{key}`, states under bare `{prefix}`). Missing
        // column families mean the actor never persisted: skip, like
        // a purge of empty stores.
        let mut batch = WriteBatch::default();
        for scope in scopes {
            for suffix in ["_events", "_states", "_metadata"] {
                let cf_name = format!("{}{}", scope.store, suffix);
                let Some(handle) = self.db.cf_handle(&cf_name) else {
                    continue;
                };
                if suffix == "_events" {
                    let start = format!("{}.", scope.prefix).into_bytes();
                    let mut end = start.clone();
                    end.push(0xFF);
                    batch.delete_range_cf(&handle, start, end);
                } else {
                    batch.delete_cf(&handle, scope.prefix.as_bytes());
                }
            }
            let fence_name = format!("{}_fence", scope.store);
            if let Some(handle) = self.db.cf_handle(&fence_name) {
                let current = self
                    .db
                    .get_cf(&handle, scope.prefix.as_bytes())
                    .map_err(|e| {
                        error!(cf = %fence_name, error = %e, "Failed to read fence during purge");
                        Error::Store {
                            source: None,
                            code: None,
                            operation: StoreOperation::CheckFence,
                            reason: format!("{:?}", e),
                        }
                    })?;
                if let Some(current) = current {
                    let next = rotate_fence_generation(Some(&current));
                    batch.put_cf(&handle, scope.prefix.as_bytes(), next);
                }
            }
        }
        let wopts = write_options(self.strong_durability.is_sync());
        self.db.write_opt(batch, &wopts).map_err(|e| {
            error!(error = %e, "Failed to write purge batch");
            Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::RocksdbOperation,
                reason: format!("{:?}", e),
            }
        })
    }

    fn stop_if_last(self) -> Result<(), Error> {
        // Flushing a database still owned by another store/manager clone is
        // unnecessary; only the last lifecycle owner performs backend stop.
        if Arc::strong_count(&self.db) > 1 {
            return Ok(());
        }
        self.stop()
    }

    fn stop(self) -> Result<(), Error> {
        debug!("Stopping RocksDB manager, flushing memtables and WAL");

        // Sync WAL first: ensures all committed writes survive even if the
        // memtable flush below is interrupted.
        self.db.flush_wal(true).map_err(|e| {
            error!(error = %e, "Failed to flush WAL on stop");
            Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::FlushWal,
                reason: format!("{:?}", e),
            }
        })?;

        // Flush every column family's memtable → SST so the next startup
        // does not need WAL replay. Errors here are non-fatal because the
        // WAL sync above already guarantees durability. Column families
        // created concurrently after the listing below are covered by the
        // WAL sync (they only miss the best-effort memtable flush).
        let cf_names =
            DB::list_cf(&self.opts, &self.path).map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ListCf,
                reason: format!("{:?}", e),
            })?;
        for name in &cf_names {
            if let Some(handle) = self.db.cf_handle(name)
                && let Err(e) = self.db.flush_cf(&handle)
            {
                warn!(cf = name, error = %e, "Failed to flush column family on stop");
            }
        }

        // Dropping `self` releases this manager's strong reference to the
        // shared `Arc<DB>`. RocksDB closes and the file lock is freed only
        // once the last clone (managers, stores and iterators) is dropped:
        // callers must drop every `RocksDbStore` and iterator before
        // reopening the same path, or the open fails with a file lock
        // error. `Ok` here means "flushed", not "closed".
        debug!("RocksDB stop complete");
        Ok(())
    }
}

/// RocksDB store that implements both Collection and State traits.
/// Stores key-value pairs in a RocksDB column family with prefix-based keys.
///
/// # Storage Layout
///
/// - **Column Family**: Separate namespace identified by `name`
/// - **Keys**: Prefixed with actor identifier for isolation
/// - **Values**: Raw bytes (serialized data)
///
/// # Thread Safety
///
/// Uses `Arc<DB>` for safe concurrent access across multiple stores.
///
pub struct RocksDbStore {
    /// Column family name.
    name: String,
    /// Prefix for keys (actor namespace).
    prefix: String,
    /// Shared RocksDB instance.
    store: Arc<DB>,
    /// Per-write durability policy.
    strong_durability: Durability,
    /// Serializes state compare-and-swap with batch fence writes per prefix.
    write_lock: Arc<PrefixLocks>,
    /// Pauses a range read after pinning and checking its snapshot.
    #[cfg(test)]
    after_range_from_check: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Iterators borrow this store, so this owner also outlives them.
    #[cfg(test)]
    #[allow(dead_code)]
    temp_dir: Option<TestDatabaseDir>,
}

impl RocksDbStore {
    /// Returns the column-family handle for this store, or `None` if the
    /// column family has not been created yet.
    fn cf(&self) -> Option<Arc<BoundColumnFamily<'_>>> {
        self.store.cf_handle(&self.name)
    }
}

impl State for RocksDbStore {
    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self) -> Result<Vec<u8>, Error> {
        if let Some(handle) = self.cf() {
            let result =
                self.store.get_cf(&handle, &self.prefix).map_err(|e| {
                    error!(cf = %self.name, error = %e, "Failed to get state");
                    Error::Get {
                        key: self.prefix.clone(),
                        reason: format!("{:?}", e),
                        code: None,
                    }
                })?;
            result.map_or_else(
                || {
                    Err(Error::EntryNotFound {
                        key: self.prefix.clone(),
                    })
                },
                Ok,
            )
        } else {
            error!(cf = %self.name, "Column family not found for state get");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn put(&mut self, data: &[u8]) -> Result<(), Error> {
        if let Some(handle) = self.cf() {
            let wopts = write_options(self.strong_durability.is_sync());
            Ok(self
                .store
                .put_cf_opt(&handle, &self.prefix, data, &wopts)
                .map_err(|e| {
                    error!(cf = %self.name, error = %e, "Failed to put state");
                    Error::Store {
                        source: None,
                        code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })?)
        } else {
            error!(cf = %self.name, "Column family not found for state put");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn del(&mut self) -> Result<(), Error> {
        if let Some(handle) = self.cf() {
            let key = self.prefix.clone();
            let exists = self
                .store
                .get_cf(&handle, &key)
                .map_err(|e| {
                    error!(cf = %self.name, key = %key, error = %e, "Failed to check state before delete");
                    Error::Get {
                        key: key.clone(),
                        reason: format!("{:?}", e),
                        code: None,
                    }
                })?
                .is_some();
            if !exists {
                return Err(Error::EntryNotFound { key });
            }

            let wopts = write_options(self.strong_durability.is_sync());
            Ok(self
                .store
                .delete_cf_opt(&handle, &self.prefix, &wopts)
                .map_err(|e| {
                    warn!(cf = %self.name, error = %e, "Failed to delete state");
                    Error::Store {
                source: None,
                code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })?)
        } else {
            error!(cf = %self.name, "Column family not found for state delete");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn purge(&mut self) -> Result<(), Error> {
        if let Some(handle) = self.cf() {
            let wopts = write_options(self.strong_durability.is_sync());
            // Delete only the exact state key to avoid touching other prefixes,
            // even if someone reused or nested prefixes.
            self.store
                .delete_cf_opt(&handle, &self.prefix, &wopts)
                .map_err(|e| {
                    error!(cf = %self.name, error = %e, "Failed to purge state");
                    Error::Store {
                source: None,
                code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })
        } else {
            error!(cf = %self.name, "Column family not found for state purge");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, Error> {
        self.write_lock.with_prefix_lock(&self.prefix, || {
            let Some(handle) = self.cf() else {
                return Err(Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::ColumnAccess,
                    reason: "RocksDB column for the store does not exist."
                        .to_owned(),
                });
            };
            let current =
                self.store.get_cf(&handle, &self.prefix).map_err(|e| {
                    Error::Get {
                        key: self.prefix.clone(),
                        reason: format!("{e:?}"),
                        code: None,
                    }
                })?;
            let matches = match (current.as_deref(), old) {
                (None, None) => true,
                (Some(current), Some(expected)) => current == expected,
                _ => false,
            };
            if !matches {
                return Ok(false);
            }
            let wopts = write_options(self.strong_durability.is_sync());
            self.store
                .put_cf_opt(&handle, &self.prefix, new, &wopts)
                .map_err(|e| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::RocksdbOperation,
                    reason: format!("{e:?}"),
                })?;
            Ok(true)
        })
    }
}

impl Collection for RocksDbStore {
    fn last(&self) -> Result<Option<(String, Vec<u8>)>, Error> {
        let Some(handle) = self.cf() else {
            error!(cf = %self.name, "Column family not found for last");
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            });
        };
        // Consistent point read: the snapshot pins the view for this call,
        // unlike the lazy iterators below (documented quiescent-only).
        let snapshot = self.store.snapshot();
        let prefix_dot = format!("{}.", self.prefix).into_bytes();
        let mut upper_bound = prefix_dot.clone();
        upper_bound.push(0xFF);
        let mut read_options = ReadOptions::default();
        read_options.set_snapshot(&snapshot);
        read_options.set_iterate_upper_bound(upper_bound.clone());
        read_options.set_iterate_lower_bound(prefix_dot.clone());
        let mut iter = self.store.iterator_cf_opt(
            &handle,
            read_options,
            IteratorMode::From(&upper_bound, Direction::Reverse),
        );
        let result = match iter.next() {
            None => None,
            Some(Err(e)) => {
                error!(error = %e, "RocksDB iteration error");
                return Err(Error::Get {
                    key: String::from_utf8_lossy(&prefix_dot).into_owned(),
                    reason: format!("{}", e),
                    code: None,
                });
            }
            Some(Ok((key, value))) => decode_entry(&prefix_dot, &key, &value),
        };
        let value = result.transpose()?;
        debug!(has_value = value.is_some(), "last() fetched");
        Ok(value)
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        if let Some(handle) = self.cf() {
            let full_key = format!("{}.{}", self.prefix, key);
            let result = self
                .store
                .get_cf(&handle, &full_key)
                .map_err(|e| {
                    error!(cf = %self.name, key = %full_key, error = %e, "Failed to get collection entry");
                    Error::Get {
                        key: full_key.clone(),
                        reason: format!("{:?}", e),
                        code: None,
                    }
                })?;
            result
                .map_or_else(|| Err(Error::EntryNotFound { key: full_key }), Ok)
        } else {
            error!(cf = %self.name, "Column family not found for collection get");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn put(&mut self, key: &str, data: &[u8]) -> Result<(), Error> {
        if let Some(handle) = self.cf() {
            let key = format!("{}.{}", self.prefix, key);
            let wopts = write_options(self.strong_durability.is_sync());
            Ok(self
                .store
                .put_cf_opt(&handle, key, data, &wopts)
                .map_err(|e| {
                    error!(cf = %self.name, error = %e, "Failed to put collection entry");
                    Error::Store {
                source: None,
                code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })?)
        } else {
            error!(cf = %self.name, "Column family not found for collection put");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn del(&mut self, key: &str) -> Result<(), Error> {
        if let Some(handle) = self.cf() {
            let key = format!("{}.{}", self.prefix, key);
            let exists = self
                .store
                .get_cf(&handle, &key)
                .map_err(|e| {
                    error!(cf = %self.name, key = %key, error = %e, "Failed to check collection entry before delete");
                    Error::Get {
                        key: key.clone(),
                        reason: format!("{:?}", e),
                        code: None,
                    }
                })?
                .is_some();
            if !exists {
                return Err(Error::EntryNotFound { key });
            }

            let wopts = write_options(self.strong_durability.is_sync());
            Ok(self
                .store
                .delete_cf_opt(&handle, key, &wopts)
                .map_err(|e| {
                    warn!(cf = %self.name, error = %e, "Failed to delete collection entry");
                    Error::Store {
                source: None,
                code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })?)
        } else {
            error!(cf = %self.name, "Column family not found for collection delete");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn purge(&mut self) -> Result<(), Error> {
        if let Some(handle) = self.cf() {
            let wopts = write_options(self.strong_durability.is_sync());
            let start = format!("{}.", self.prefix).into_bytes();
            let mut end = start.clone();
            // Upper bound for UTF-8 keys only: a hypothetical non-UTF8 key
            // `prefix.\xFF...` would escape it (unreachable through the
            // `&str` API, which rejects such keys on write paths).
            end.push(0xFF);
            // Contract: collection keys in this column family follow
            // "{prefix}.{key}", and unrelated keys are not mixed into the same
            // range. This lets the backend delete only this actor's entries.
            debug!(cf = %self.name, "Purging collection with range delete");
            self.store
                .delete_range_cf_opt(&handle, start.clone(), end.clone(), &wopts)
                .map_err(|e| {
                    error!(cf = %self.name, error = %e, "Failed to purge collection");
                    Error::Store {
                source: None,
                code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })?;
            // No inline `compact_range_cf`: reclamation is RocksDB's job.
            // A synchronous compaction here would block a Tokio worker and
            // turn pruning into a latency spike on the persist hot path.
            Ok(())
        } else {
            error!(cf = %self.name, "Column family not found for collection purge");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }

    fn iter<'a>(
        &'a self,
        reverse: bool,
    ) -> Result<
        Box<dyn Iterator<Item = Result<(String, Vec<u8>), Error>> + 'a>,
        Error,
    > {
        let Some(_handle) = self.cf() else {
            error!(cf = %self.name, "Column family not found for collection iter");
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            });
        };
        Ok(Box::new(RocksDbIterator::new(
            &self.store,
            self.name.clone(),
            self.prefix.clone(),
            reverse,
        )?))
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
        let Some(_handle) = self.cf() else {
            error!(cf = %self.name, "Column family not found for collection iter_range");
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            });
        };
        Ok(Box::new(RocksDbRangeIterator::new(
            &self.store,
            self.name.clone(),
            self.prefix.clone(),
            start,
            end,
            reverse,
        )?))
    }

    fn get_by_range(
        &self,
        from: Option<&str>,
        quantity: isize,
    ) -> Result<Vec<Vec<u8>>, Error> {
        // Native keyset pagination with the same contract as the default
        // implementation: `from` is exclusive (and must exist), a positive
        // `quantity` reads forward, a negative one reads in reverse.
        let limit = quantity.unsigned_abs();
        let reverse = quantity < 0;
        let Some(handle) = self.cf() else {
            error!(cf = %self.name, "Column family not found for range read");
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            });
        };
        // One snapshot pins existence and iteration to the same view: a
        // concurrent delete must not shift the first row and make us skip a
        // different key by position.
        let snapshot = self.store.snapshot();
        if let Some(key) = from {
            let physical = format!("{}.{}", self.prefix, key);
            if snapshot
                .get_cf(&handle, &physical)
                .map_err(|e| Error::Get {
                    key: physical.clone(),
                    reason: format!("{e:?}"),
                    code: None,
                })?
                .is_none()
            {
                return Err(Error::EntryNotFound {
                    key: format!("{}.{}", self.prefix, key),
                });
            }
        }
        #[cfg(test)]
        if let Some(hook) = &self.after_range_from_check {
            hook();
        }

        let prefix_dot = format!("{}.", self.prefix).into_bytes();
        let seek_key = match from {
            Some(key) => format!("{}.{}", self.prefix, key).into_bytes(),
            None if reverse => {
                let mut upper = prefix_dot.clone();
                upper.push(0xFF);
                upper
            }
            None => prefix_dot.clone(),
        };
        let mut upper_bound = prefix_dot.clone();
        upper_bound.push(0xFF);
        let mut read_options = ReadOptions::default();
        read_options.set_snapshot(&snapshot);
        read_options.set_iterate_lower_bound(prefix_dot.clone());
        read_options.set_iterate_upper_bound(upper_bound);
        let mode = if reverse {
            IteratorMode::From(&seek_key, Direction::Reverse)
        } else {
            IteratorMode::From(&seek_key, Direction::Forward)
        };
        let mut iter = self.store.iterator_cf_opt(&handle, read_options, mode);

        let mut values = Vec::new();
        while values.len() < limit {
            let Some(item) = iter.next() else {
                break;
            };
            let (key, value) = item.map_err(|e| {
                error!(cf = %self.name, error = %e, "RocksDB range read error");
                Error::Get {
                    key: self.prefix.clone(),
                    reason: format!("{:?}", e),
                    code: None,
                }
            })?;
            let Some(decoded) = decode_entry(&prefix_dot, &key, &value) else {
                break;
            };
            let (decoded_key, bytes) = decoded?;
            // Skip only the exact exclusive `from` key, never whatever row
            // happens to be first in the iterator.
            if from == Some(decoded_key.as_str()) {
                continue;
            }
            values.push(bytes);
        }
        Ok(values)
    }

    fn del_range(&mut self, start: &str, end: &str) -> Result<(), Error> {
        if start > end {
            return Ok(());
        }
        if let Some(handle) = self.cf() {
            let wopts = write_options(self.strong_durability.is_sync());
            let start_key = format!("{}.{}", self.prefix, start).into_bytes();
            // Exclusive end: `end + \x00` is the smallest key strictly
            // greater than the inclusive `end` key, so `[start, end]`
            // is deleted exactly without catching `end_extra` keys
            // (the previous `0xFF` suffix over-deleted siblings).
            let mut end_key = format!("{}.{}", self.prefix, end).into_bytes();
            end_key.push(0x00);
            debug!(cf = %self.name, "Deleting collection range");
            self.store
                .delete_range_cf_opt(&handle, start_key.clone(), end_key.clone(), &wopts)
                .map_err(|e| {
                    error!(cf = %self.name, error = %e, "Failed to delete collection range");
                    Error::Store {
                source: None,
                code: None,
                        operation: StoreOperation::RocksdbOperation,
                        reason: format!("{:?}", e),
                    }
                })?;
            // Leave compaction to RocksDB; see `purge` above.
            Ok(())
        } else {
            error!(cf = %self.name, "Column family not found for collection del_range");
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            })
        }
    }
}

pub struct RocksDbIterator<'a> {
    prefix_dot: Vec<u8>,
    iter: DBIteratorWithThreadMode<'a, DB>,
}

/// Strips the `{prefix}.` namespace from one raw iterator entry.
///
/// Returns `None` when the key leaves the prefix (end of range for the
/// caller to stop at).
fn decode_entry(
    prefix_dot: &[u8],
    key: &[u8],
    value: &[u8],
) -> Option<Result<(String, Vec<u8>), Error>> {
    if !key.starts_with(prefix_dot) {
        return None;
    }
    let suffix = &key[prefix_dot.len()..];
    let key_str = match std::str::from_utf8(suffix) {
        Ok(s) => s.to_owned(),
        Err(error) => {
            return Some(Err(Error::Get {
                key: String::from_utf8_lossy(key).into_owned(),
                reason: format!("{}", error),
                code: None,
            }));
        }
    };
    Some(Ok((key_str, value.to_vec())))
}

impl<'a> RocksDbIterator<'a> {
    pub(crate) fn new(
        store: &'a Arc<DB>,
        name: String,
        prefix: String,
        reverse: bool,
    ) -> Result<Self, Error> {
        let prefix_dot = format!("{}.", prefix).into_bytes();
        let mut upper_bound = prefix_dot.clone();
        upper_bound.push(0xFF);

        let Some(handle) = store.cf_handle(&name) else {
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            });
        };

        // Hard bounds keep the scan inside this prefix instead of walking
        // to the end of the column family when it is the last one.
        let mut read_options = ReadOptions::default();
        read_options.set_iterate_upper_bound(upper_bound.clone());
        read_options.set_iterate_lower_bound(prefix_dot.clone());

        let mode = if reverse {
            IteratorMode::From(&upper_bound, Direction::Reverse)
        } else {
            IteratorMode::From(&prefix_dot, Direction::Forward)
        };

        let iter = store.iterator_cf_opt(&handle, read_options, mode);
        Ok(Self { prefix_dot, iter })
    }
}

impl Iterator for RocksDbIterator<'_> {
    type Item = Result<(String, Vec<u8>), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.iter.next()?;
        match item {
            Ok((key, value)) => decode_entry(&self.prefix_dot, &key, &value),
            Err(e) => {
                error!(error = %e, "RocksDB iteration error");
                Some(Err(Error::Get {
                    key: String::from_utf8_lossy(&self.prefix_dot).into_owned(),
                    reason: format!("{}", e),
                    code: None,
                }))
            }
        }
    }
}

pub struct RocksDbRangeIterator<'a> {
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    prefix_dot: Vec<u8>,
    reverse: bool,
    iter: DBIteratorWithThreadMode<'a, DB>,
}

impl<'a> RocksDbRangeIterator<'a> {
    pub(crate) fn new(
        store: &'a Arc<DB>,
        name: String,
        prefix: String,
        start: &str,
        end: &str,
        reverse: bool,
    ) -> Result<Self, Error> {
        let prefix_dot = format!("{}.", prefix).into_bytes();
        let start_key = format!("{}.{}", prefix, start).into_bytes();
        let end_key = format!("{}.{}", prefix, end).into_bytes();
        // Exclusive upper bound matching the inclusive `end` (same trick
        // as `del_range`).
        let mut end_exclusive = end_key.clone();
        end_exclusive.push(0x00);

        let Some(handle) = store.cf_handle(&name) else {
            return Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                reason: "RocksDB column for the store does not exist."
                    .to_owned(),
            });
        };

        let mut read_options = ReadOptions::default();
        read_options.set_iterate_lower_bound(start_key.clone());
        read_options.set_iterate_upper_bound(end_exclusive.clone());

        let mode = if reverse {
            IteratorMode::From(&end_key, Direction::Reverse)
        } else {
            IteratorMode::From(&start_key, Direction::Forward)
        };

        let iter = store.iterator_cf_opt(&handle, read_options, mode);
        Ok(Self {
            start_key,
            end_key,
            prefix_dot,
            reverse,
            iter,
        })
    }
}

impl Iterator for RocksDbRangeIterator<'_> {
    type Item = Result<(String, Vec<u8>), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.iter.next()?;
        match item {
            Ok((key, value)) => {
                // The engine bounds already confine the scan; these stays
                // as defense for hand-built iterators.
                if !key.starts_with(&self.prefix_dot) {
                    return None;
                }
                if !self.reverse && key.as_ref() > self.end_key.as_slice() {
                    return None;
                }
                if self.reverse && key.as_ref() < self.start_key.as_slice() {
                    return None;
                }
                decode_entry(&self.prefix_dot, &key, &value)
            }
            Err(e) => {
                error!(error = %e, "RocksDB range iteration error");
                Some(Err(Error::Get {
                    key: String::from_utf8_lossy(&self.prefix_dot).into_owned(),
                    reason: format!("{}", e),
                    code: None,
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    impl Default for RocksDbManager {
        fn default() -> Self {
            let dir = TestDatabaseDir(Arc::new(
                tempfile::tempdir()
                    .expect("Cannot create temporary directory."),
            ));
            let mut manager =
                Self::new(dir.0.path(), Durability::Relaxed, None)
                    .expect("Can not create the database.");
            manager.temp_dir = Some(dir);
            manager
        }
    }

    use super::*;
    use ave_actors_store::test_store_trait;
    test_store_trait! {
        unit_test_rocksdb_manager:crate::db::RocksDbManager:RocksDbStore
    }

    #[test]
    fn test_non_empty_directory_without_manifest_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("garbage"), b"not rocksdb")
            .expect("fixture");
        let result = RocksDbManager::new(dir.path(), Durability::Relaxed, None);
        assert!(
            result.is_err(),
            "a non-empty directory without CURRENT must not be reopened \
             as a fresh database"
        );
    }

    fn assert_list_cf_error_skips_open(marker: &str) {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("CURRENT"), b"MANIFEST-000001\n")
            .expect("CURRENT fixture");
        let opened = Arc::new(AtomicBool::new(false));
        let open_flag = Arc::clone(&opened);
        let result = RocksDbManager::new_with_backend(
            dir.path(),
            Durability::Relaxed,
            Some(MachineSpec::Custom {
                ram_mb: 8,
                cpu_cores: 1,
            }),
            |_options, _path| Err(marker.to_owned()),
            |_options, _path, _descriptors| {
                open_flag.store(true, Ordering::SeqCst);
                Err("open must not be reached".to_owned())
            },
        );

        assert!(
            matches!(
                &result,
                Err(Error::CreateStore { reason })
                    if reason.contains(marker)
                        && reason.contains(&dir.path().display().to_string())
            ),
            "the enumeration cause and path must be preserved"
        );
        assert!(
            !opened.load(Ordering::SeqCst),
            "an existing database must not be opened after list_cf fails"
        );
    }

    #[test]
    fn test_current_with_list_cf_error_preserves_cause_and_skips_open() {
        assert_list_cf_error_skips_open(
            "Corruption: injected unreadable column-family metadata",
        );
    }

    #[test]
    fn test_permission_and_io_list_cf_errors_never_use_new_db_fallback() {
        assert_list_cf_error_skips_open(
            "IO error: Permission denied while reading CURRENT",
        );
        assert_list_cf_error_skips_open(
            "IO error: injected device failure while reading metadata",
        );
    }

    #[test]
    fn test_corrupt_manifest_with_or_without_current_is_rejected() {
        for with_current in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            std::fs::write(
                dir.path().join("MANIFEST-000001"),
                b"not a valid RocksDB manifest",
            )
            .expect("manifest fixture");
            if with_current {
                std::fs::write(
                    dir.path().join("CURRENT"),
                    b"MANIFEST-000001\n",
                )
                .expect("CURRENT fixture");
            }

            let result = RocksDbManager::new(
                dir.path(),
                Durability::Relaxed,
                Some(MachineSpec::Custom {
                    ram_mb: 8,
                    cpu_cores: 1,
                }),
            );
            assert!(
                matches!(&result, Err(Error::CreateStore { .. })),
                "corrupt metadata must not be treated as a new database"
            );
            assert!(dir.path().join("MANIFEST-000001").exists());
            assert_eq!(dir.path().join("CURRENT").exists(), with_current);
        }
    }

    #[test]
    fn test_genuinely_new_database_uses_default_and_opens() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("new");
        let listed = Arc::new(AtomicBool::new(false));
        let opened = Arc::new(AtomicBool::new(false));
        let list_flag = Arc::clone(&listed);
        let open_flag = Arc::clone(&opened);
        let manager = RocksDbManager::new_with_backend(
            &path,
            Durability::Relaxed,
            Some(MachineSpec::Custom {
                ram_mb: 8,
                cpu_cores: 1,
            }),
            move |options, path| {
                list_flag.store(true, Ordering::SeqCst);
                DB::list_cf(options, path)
            },
            move |options, path, descriptors| {
                open_flag.store(true, Ordering::SeqCst);
                DB::open_cf_descriptors(options, path, descriptors)
            },
        )
        .expect("new database should open through the default fallback");

        assert!(listed.load(Ordering::SeqCst));
        assert!(opened.load(Ordering::SeqCst));
        let mut events = manager
            .create_collection("new_events", "p")
            .expect("collection");
        Collection::put(&mut events, "k", b"v").expect("put");
        assert_eq!(Collection::get(&events, "k").expect("get"), b"v".to_vec());
    }

    #[test]
    fn test_purge_scopes_wipes_only_listed_prefixes() {
        use ave_actors_store::database::{
            Collection, DbManager, PurgeScope, State,
        };
        let manager = RocksDbManager::default();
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
        manager
            .purge_scopes(&[PurgeScope {
                store: "nope",
                prefix: "missing",
            }])
            .unwrap();
    }

    #[test]
    fn test_missing_cf_state_and_collection() {
        let manager = RocksDbManager::default();
        let mut store = RocksDbStore {
            name: "no_such_cf".to_owned(),
            prefix: "pref".to_owned(),
            store: manager.raw_db(),
            strong_durability: Durability::Relaxed,
            write_lock: Arc::new(PrefixLocks::new()),
            after_range_from_check: None,
            temp_dir: manager.temp_dir.clone(),
        };

        assert!(matches!(
            State::get(&store),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            State::put(&mut store, b"x"),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            State::del(&mut store),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            State::purge(&mut store),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));

        assert!(matches!(
            Collection::last(&store),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::get(&store, "k"),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::put(&mut store, "k", b"v"),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::del(&mut store, "k"),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::purge(&mut store),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::iter(&store, false),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::iter_range(&store, "a", "z", false),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
        assert!(matches!(
            Collection::del_range(&mut store, "a", "z"),
            Err(Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::ColumnAccess,
                ..
            })
        ));
    }

    #[test]
    fn test_missing_cf_iterators() {
        let manager = RocksDbManager::default();
        let db = manager.raw_db();
        assert!(
            RocksDbIterator::new(
                &db,
                "missing".to_owned(),
                "p".to_owned(),
                false
            )
            .is_err()
        );
        assert!(
            RocksDbRangeIterator::new(
                &db,
                "missing".to_owned(),
                "p".to_owned(),
                "a",
                "z",
                false
            )
            .is_err()
        );
    }

    #[test]
    fn test_iterator_invalid_utf8() {
        let manager = RocksDbManager::default();
        let mut store = manager.create_collection("c", "pref").unwrap();
        Collection::put(&mut store, "a", b"1").unwrap();

        let db = manager.raw_db();
        let handle = db.cf_handle("c").unwrap();
        let bad_key = b"pref.\xFE";
        db.put_cf(&handle, bad_key, b"bad").unwrap();

        let mut iter = store.iter(false).unwrap();
        assert_eq!(
            iter.next().unwrap().unwrap(),
            ("a".to_string(), b"1".to_vec())
        );
        let err = iter.next().unwrap().unwrap_err();
        assert!(matches!(err, Error::Get { .. }));

        let mut iter = store.iter(true).unwrap();
        let err = iter.next().unwrap().unwrap_err();
        assert!(matches!(err, Error::Get { .. }));
    }

    #[test]
    fn test_ensure_cf_null_name_fails() {
        let manager = RocksDbManager::default();
        let result = manager.ensure_cf("test\0name");
        assert!(result.is_err());
    }

    #[test]
    fn test_batch_applies_event_and_states_atomically() {
        use ave_actors_store::database::BatchOp;

        let manager = RocksDbManager::default();
        manager.create_collection("b_events", "p").unwrap();
        manager.create_state("b_states", "p").unwrap();
        manager.create_state("b_metadata", "p").unwrap();

        let writer = manager.batch_writer().expect("rocksdb supports batch");
        writer
            .write_batch(
                "p",
                &[
                    BatchOp::PutEvent {
                        collection: "b_events",
                        key: "00000000000000000000",
                        data: b"event",
                    },
                    BatchOp::PutState {
                        store: "b_states",
                        data: b"snapshot",
                    },
                    BatchOp::PutState {
                        store: "b_metadata",
                        data: b"metadata",
                    },
                ],
            )
            .unwrap();

        let events = manager.create_collection("b_events", "p").unwrap();
        assert_eq!(
            Collection::get(&events, "00000000000000000000").unwrap(),
            b"event".to_vec()
        );
        let states = manager.create_state("b_states", "p").unwrap();
        assert_eq!(State::get(&states).unwrap(), b"snapshot".to_vec());
        let metadata = manager.create_state("b_metadata", "p").unwrap();
        assert_eq!(State::get(&metadata).unwrap(), b"metadata".to_vec());
    }

    #[test]
    fn test_batch_with_missing_cf_applies_nothing() {
        use ave_actors_store::database::BatchOp;

        let manager = RocksDbManager::default();
        manager.create_collection("rb2_events", "p").unwrap();

        let writer = manager.batch_writer().expect("rocksdb supports batch");
        let result = writer.write_batch(
            "p",
            &[
                BatchOp::PutEvent {
                    collection: "rb2_events",
                    key: "00000000000000000000",
                    data: b"event",
                },
                BatchOp::PutState {
                    store: "no_such_cf",
                    data: b"snapshot",
                },
            ],
        );
        assert!(result.is_err(), "batch with a missing CF must fail");

        // Nothing was applied: the batch is validated before the single
        // engine write, so the event is absent too.
        let events = manager.create_collection("rb2_events", "p").unwrap();
        assert!(
            Collection::get(&events, "00000000000000000000").is_err(),
            "event from a failed batch must not be visible"
        );
    }

    #[test]
    fn test_del_range_is_exact_inclusive() {
        let manager = RocksDbManager::default();
        let mut store = manager.create_collection("c", "pref").unwrap();
        Collection::put(&mut store, "a", b"1").unwrap();
        Collection::put(&mut store, "a_extra", b"2").unwrap();
        Collection::put(&mut store, "b", b"3").unwrap();

        Collection::del_range(&mut store, "a", "a").unwrap();

        assert!(matches!(
            Collection::get(&store, "a"),
            Err(Error::EntryNotFound { .. })
        ));
        // Sibling sharing the `a` prefix must survive an exact range delete.
        assert_eq!(Collection::get(&store, "a_extra").unwrap(), b"2".to_vec());
        assert_eq!(Collection::get(&store, "b").unwrap(), b"3".to_vec());
    }
}

#[cfg(test)]
mod tuning_tests {
    use super::{
        RocksDbManager, global_write_buffers_bytes, max_open_files,
        sst_target_bytes, usize_from_u64_saturating,
    };
    use ave_actors_store::{
        config::MachineSpec,
        database::{Collection, DbManager, Durability},
    };
    use rocksdb::statistics::Ticker;

    #[test]
    fn test_sst_target_stays_portable() {
        // Tiny host buffer: floored, not 5 MB.
        assert_eq!(sst_target_bytes(5 * 1024 * 1024), 16 * 1024 * 1024);
        // Huge host buffer: capped, not 100+ MB.
        assert_eq!(sst_target_bytes(256 * 1024 * 1024), 64 * 1024 * 1024);
        // In-band value passes through.
        assert_eq!(sst_target_bytes(32 * 1024 * 1024), 32 * 1024 * 1024);
    }

    #[test]
    fn test_max_open_files_scales_with_cores() {
        assert_eq!(max_open_files(1), 256);
        assert_eq!(max_open_files(4), 512);
        assert_eq!(max_open_files(64), 2048);
    }

    #[test]
    fn test_memory_budget_conversion_saturates_on_narrow_usize() {
        assert_eq!(usize_from_u64_saturating(0), 0);
        assert_eq!(usize_from_u64_saturating(42), 42);
        assert_eq!(usize_from_u64_saturating(u64::MAX), usize::MAX);

        let max_ram_budget = global_write_buffers_bytes(1_048_576);
        assert!(
            max_ram_budget > u64::from(u32::MAX),
            "1 TiB host budget exceeds a 32-bit usize"
        );
        assert_eq!(
            usize_from_u64_saturating(max_ram_budget),
            usize::try_from(max_ram_budget).unwrap_or(usize::MAX)
        );
    }

    #[test]
    fn test_8gib_limit_is_shared_and_stalls_across_four_to_eight_cfs() {
        const MIB: usize = 1024 * 1024;
        const EXPECTED_SHARED_LIMIT: usize = 171_798_691;
        const EXPECTED_PER_CF_BUFFER: usize = 42_949_672;
        const SCALED_SHARED_LIMIT: usize = 4 * MIB;
        const PAYLOAD_SIZE: usize = MIB;
        const ROUNDS: usize = 32;

        for cf_count in [4usize, 8] {
            let dir = tempfile::tempdir().expect("tempdir");
            let manager = RocksDbManager::new(
                dir.path(),
                Durability::Relaxed,
                Some(MachineSpec::Custom {
                    ram_mb: 8 * 1024,
                    cpu_cores: 1,
                }),
            )
            .expect("8 GiB manager");
            let buffers = manager.write_buffer_manager.clone();
            assert!(buffers.enabled());
            assert_eq!(buffers.get_buffer_size(), EXPECTED_SHARED_LIMIT);

            let old_per_cf_ceiling = 4 * EXPECTED_PER_CF_BUFFER;
            assert!(cf_count * old_per_cf_ceiling > EXPECTED_SHARED_LIMIT);
            let mut collections = Vec::new();
            for index in 0..cf_count {
                collections.push(
                    manager
                        .create_collection(&format!("events_{index}"), "p")
                        .expect("collection"),
                );
            }

            // Scale the runtime limit after checking the exact 8 GiB value.
            // Every CF remains below its own 40.96 MiB buffer, while their
            // sum repeatedly exceeds the shared limit.
            buffers.set_buffer_size(SCALED_SHARED_LIMIT);
            let payload = vec![0x5a; PAYLOAD_SIZE];
            for round in 0..ROUNDS {
                for (index, events) in collections.iter_mut().enumerate() {
                    Collection::put(
                        events,
                        &format!("{index:02}_{round:04}"),
                        &payload,
                    )
                    .expect("write under aggregate pressure");
                }
            }
            assert!(cf_count * ROUNDS * PAYLOAD_SIZE > SCALED_SHARED_LIMIT);
            const {
                assert!(ROUNDS * PAYLOAD_SIZE < EXPECTED_PER_CF_BUFFER);
            }
            assert_eq!(buffers.get_buffer_size(), SCALED_SHARED_LIMIT);

            let aggregate_flushes = manager
                .opts
                .get_ticker_count(Ticker::FlushReasonWriteBufferManager);
            assert!(
                aggregate_flushes > 0,
                "{cf_count} CFs must trigger shared-manager flushes"
            );
            let db_stats = manager
                .db
                .property_value("rocksdb.dbstats")
                .expect("DB stats property")
                .expect("DB stats");
            let stalls = db_stats
                .split([',', '\n'])
                .find_map(|field| {
                    field.split_once("write-buffer-manager-limit-stops: ")
                })
                .and_then(|(_, count)| count.trim().parse::<u64>().ok())
                .expect("write-buffer-manager stall counter");
            assert!(
                stalls > 0,
                "{cf_count} CFs must exercise aggregate write stalls"
            );
        }
    }
}

#[cfg(test)]
mod cf_validation_tests {
    use super::*;

    #[test]
    fn test_ensure_cf_rejects_invalid_names() {
        let manager = RocksDbManager::default();
        for bad in [
            "",
            "has space",
            "with.dot",
            "with/slash",
            "0abc",
            " Ünicode",
        ] {
            assert!(
                manager.ensure_cf(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
        manager.ensure_cf("valid_name_123").unwrap();
        manager.ensure_cf("_also_valid").unwrap();
    }
}

#[cfg(test)]
mod prefix_validation_tests {
    use super::*;

    #[test]
    fn test_dotted_prefix_rejected() {
        let manager = RocksDbManager::default();
        assert!(manager.create_collection("c", "a.b").is_err());
        assert!(manager.create_state("s", "a.b").is_err());
        assert!(manager.create_collection("c", "").is_err());
    }
}

#[cfg(test)]
mod range_tests {
    use super::*;
    use ave_actors_store::database::{Collection, DbManager};

    fn seeded() -> (RocksDbStore, RocksDbManager) {
        let manager = RocksDbManager::default();
        let mut events = manager.create_collection("rng", "p").unwrap();
        for i in 0..10u64 {
            Collection::put(&mut events, &format!("{:020}", i), &[i as u8])
                .unwrap();
        }
        (events, manager)
    }

    #[test]
    fn test_manager_stops_before_handles_and_tempdir_lives_until_last_drop() {
        let (events, manager) = seeded();
        let path = manager
            .temp_dir
            .as_ref()
            .expect("test manager owns a tempdir")
            .0
            .path()
            .to_path_buf();
        let iter = events.iter(false).unwrap();
        // Consuming stop drops the manager before either live handle.
        manager.stop().unwrap();
        assert!(path.exists(), "store and iterator keep the directory alive");
        drop(iter);
        assert!(path.exists(), "store still owns the directory");
        drop(events);
        assert!(
            !path.exists(),
            "last handle must remove the directory and all its contents"
        );
    }

    #[test]
    fn test_get_by_range_matches_default_semantics() {
        let (events, _manager) = seeded();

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
    fn test_batch_rejects_dotted_prefix() {
        use ave_actors_store::database::BatchOp;

        let temp = tempfile::tempdir().unwrap();
        let manager =
            RocksDbManager::new(temp.path(), Durability::Relaxed, None)
                .unwrap();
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
    fn test_quiescent_get_by_range_control() {
        let (events, _manager) = seeded();
        let values =
            Collection::get_by_range(&events, Some(&format!("{:020}", 0)), 3)
                .unwrap();
        assert_eq!(values, vec![vec![1u8], vec![2u8], vec![3u8]]);
    }

    #[test]
    fn test_get_by_range_snapshot_survives_deletion_after_existence_check() {
        let manager = RocksDbManager::default();
        let mut writer =
            manager.create_collection("snapshot_range", "p").unwrap();
        for (key, value) in [("a", b"a"), ("b", b"b"), ("c", b"c")] {
            Collection::put(&mut writer, key, value).unwrap();
        }

        let reader_paused = Arc::new(std::sync::Barrier::new(2));
        let resume_reader = Arc::new(std::sync::Barrier::new(2));
        let hook_paused = Arc::clone(&reader_paused);
        let hook_resume = Arc::clone(&resume_reader);
        let reader = RocksDbStore {
            name: "snapshot_range".to_owned(),
            prefix: "p".to_owned(),
            store: manager.raw_db(),
            strong_durability: Durability::Relaxed,
            write_lock: Arc::clone(&manager.fence_lock),
            after_range_from_check: Some(Arc::new(move || {
                hook_paused.wait();
                hook_resume.wait();
            })),
            temp_dir: manager.temp_dir.clone(),
        };

        let reader_thread = std::thread::spawn(move || {
            Collection::get_by_range(&reader, Some("a"), 2)
        });
        reader_paused.wait();
        Collection::del(&mut writer, "a").unwrap();
        resume_reader.wait();

        let values = reader_thread
            .join()
            .expect("range reader thread")
            .expect("snapshot range read");
        assert_eq!(values, vec![b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn test_inverted_range_is_noop_for_memtable_sst_and_reopen() {
        fn keys(events: &RocksDbStore) -> Vec<String> {
            events
                .iter(false)
                .expect("iterator")
                .map(|entry| entry.expect("entry").0)
                .collect()
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("db");
        {
            let manager = RocksDbManager::new(
                &path,
                Durability::Relaxed,
                Some(MachineSpec::Custom {
                    ram_mb: 8,
                    cpu_cores: 1,
                }),
            )
            .expect("manager");
            let mut events = manager.create_collection("events", "p").unwrap();
            for key in ["a", "b", "c", "d"] {
                Collection::put(&mut events, key, key.as_bytes()).unwrap();
            }

            Collection::del_range(&mut events, "d", "b")
                .expect("inverted memtable range is a no-op");
            assert_eq!(keys(&events), ["a", "b", "c", "d"]);

            let db = manager.raw_db();
            let handle = db.cf_handle("events").expect("events CF");
            db.flush_cf(&handle).expect("flush events to an SST");
            let l0_files = db
                .property_int_value_cf(&handle, "rocksdb.num-files-at-level0")
                .expect("L0 property")
                .expect("L0 file count");
            assert!(l0_files > 0, "the fixture must contain an SST");

            Collection::put(&mut events, "e", b"e").unwrap();
            Collection::del_range(&mut events, "e", "a")
                .expect("inverted mixed memtable/SST range is a no-op");
            assert_eq!(keys(&events), ["a", "b", "c", "d", "e"]);
        }

        {
            let manager = RocksDbManager::new(
                &path,
                Durability::Relaxed,
                Some(MachineSpec::Custom {
                    ram_mb: 8,
                    cpu_cores: 1,
                }),
            )
            .expect("reopened manager");
            let mut events = manager.create_collection("events", "p").unwrap();
            assert_eq!(keys(&events), ["a", "b", "c", "d", "e"]);

            Collection::del_range(&mut events, "b", "d")
                .expect("valid range delete after reopen");
            assert_eq!(keys(&events), ["a", "e"]);
        }

        {
            let manager = RocksDbManager::new(
                &path,
                Durability::Relaxed,
                Some(MachineSpec::Custom {
                    ram_mb: 8,
                    cpu_cores: 1,
                }),
            )
            .expect("second reopened manager");
            let events = manager.create_collection("events", "p").unwrap();
            assert_eq!(keys(&events), ["a", "e"]);
        }
    }

    #[test]
    fn test_state_compare_and_swap_is_atomic() {
        use ave_actors_store::database::State;

        let manager = RocksDbManager::default();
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
    fn paused_batch_on_one_prefix_does_not_block_another_prefix() {
        use std::sync::Barrier;

        let manager = RocksDbManager::default();
        let col_a = manager
            .create_collection("prefix_locks", "pause_a")
            .unwrap();
        let col_b = manager
            .create_collection("prefix_locks", "pause_b")
            .unwrap();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let hook_entered = Arc::clone(&entered);
        let hook_release = Arc::clone(&release);
        let writer = RocksBatchWriter {
            db: manager.raw_db(),
            write_options: WriteOptions::default(),
            fence_lock: Arc::clone(&manager.fence_lock),
            after_fence_check: Some(Arc::new(move || {
                hook_entered.wait();
                hook_release.wait();
            })),
            temp_dir: manager.temp_dir.clone(),
        };
        let paused = std::thread::spawn(move || {
            writer.write_batch(
                "pause_a",
                &[BatchOp::PutEvent {
                    collection: "prefix_locks",
                    key: "1",
                    data: b"a",
                }],
            )
        });
        entered.wait();

        let other_manager = manager.clone();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let other = std::thread::spawn(move || {
            let writer = other_manager.batch_writer().expect("batch writer");
            let result = writer.write_batch(
                "pause_b",
                &[BatchOp::PutEvent {
                    collection: "prefix_locks",
                    key: "2",
                    data: b"b",
                }],
            );
            let _ = done_tx.send(result);
        });
        let result = done_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("independent prefix must not block behind a paused batch");
        result.expect("second prefix write");
        other.join().unwrap();

        release.wait();
        paused.join().unwrap().expect("paused write");
        assert_eq!(Collection::get(&col_a, "1").unwrap(), b"a");
        assert_eq!(Collection::get(&col_b, "2").unwrap(), b"b");
    }

    #[test]
    fn same_prefix_cas_serializes_with_batch_and_has_one_winner() {
        use std::sync::Barrier;

        let manager = RocksDbManager::default();
        let mut state = manager.create_state("lock_state", "same").unwrap();
        State::put(&mut state, b"old").unwrap();
        let mut fence = manager.create_state("lock_fence", "same").unwrap();
        State::put(&mut fence, b"fence").unwrap();

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let hook_entered = Arc::clone(&entered);
        let hook_release = Arc::clone(&release);
        let writer = RocksBatchWriter {
            db: manager.raw_db(),
            write_options: WriteOptions::default(),
            fence_lock: Arc::clone(&manager.fence_lock),
            after_fence_check: Some(Arc::new(move || {
                hook_entered.wait();
                hook_release.wait();
            })),
            temp_dir: manager.temp_dir.clone(),
        };
        let batch = std::thread::spawn(move || {
            writer.write_batch(
                "same",
                &[
                    BatchOp::CheckFence {
                        store: "lock_fence",
                        expected: b"fence",
                    },
                    BatchOp::PutState {
                        store: "lock_state",
                        data: b"batch",
                    },
                ],
            )
        });
        entered.wait();

        let cas_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cas_done_thread = Arc::clone(&cas_done);
        let cas = std::thread::spawn(move || {
            let result = state.compare_and_swap(Some(b"old"), b"cas");
            cas_done_thread.store(true, std::sync::atomic::Ordering::SeqCst);
            result
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !cas_done.load(std::sync::atomic::Ordering::SeqCst),
            "same-prefix CAS must wait for the paused batch"
        );
        release.wait();
        batch.join().unwrap().expect("batch write");
        let cas_result = cas.join().unwrap().expect("cas");
        assert!(!cas_result, "CAS must lose after the batch changed state");
        let state = manager.create_state("lock_state", "same").unwrap();
        assert_eq!(State::get(&state).unwrap(), b"batch");
    }

    #[test]
    fn empty_batch_and_empty_purge_are_noops() {
        let manager = RocksDbManager::default();
        let writer = manager.batch_writer().expect("batch writer");
        // Empty ops return before validating the prefix or touching RocksDB.
        writer
            .write_batch("invalid prefix!", &[])
            .expect("empty batch");
        manager.purge_scopes(&[]).expect("empty purge scopes");
    }
}
