# ave-actors-sqlite

SQLite backend for [`ave-actors-store`](https://crates.io/crates/ave-actors-store). It stores actor events and snapshots in a local `database.db` file and exposes the `DbManager`, `Collection`, and `State` contracts expected by the store crate.

This crate is part of the [ave-actors](https://github.com/Averiun-Ledger/ave-actors) workspace.

API documentation is available on [docs.rs](https://docs.rs/ave-actors-sqlite).

## Install

```toml
[dependencies]
ave-actors-sqlite = { version = "0.7.0", features = ["sqlite"] }
ave-actors-store = "0.6.0"
```

## Features

| Feature | Description |
|---|---|
| `sqlite` | Enables `SqliteManager` and `SqliteCollection` |
| `export-sqlite` | Re-exports `rusqlite` |

## Quick start

```rust
use ave_actors_sqlite::SqliteManager;
use ave_actors_store::{
    config::{MachineProfile, MachineSpec},
    database::{Collection, DbManager, Durability, State},
};

fn main() -> Result<(), ave_actors_store::Error> {
    let path = std::env::temp_dir().join(format!(
        "ave-actors-sqlite-docs-{}",
        std::process::id()
    ));
    let manager = SqliteManager::new(
        &path,
        Durability::Relaxed,
        Some(MachineSpec::Profile(MachineProfile::Small)),
    )?;

    let mut events = manager.create_collection("events", "actor-1")?;
    Collection::put(&mut events, "00000000000000000001", b"event-1")?;
    assert_eq!(
        Collection::get(&events, "00000000000000000001")?,
        b"event-1"
    );

    let mut state = manager.create_state("snapshots", "actor-1")?;
    State::put(&mut state, b"snapshot-v1")?;
    assert_eq!(State::get(&state)?, b"snapshot-v1");

    drop(state);
    drop(events);
    drop(manager);
    let _ = std::fs::remove_dir_all(&path);
    Ok(())
}
```

## Main types

| Type | Purpose |
|---|---|
| `SqliteManager` | Opens the database directory, creates tables, and returns store handles |
| `SqliteCollection` | Ordered key-value store for events |
| `SqliteCollection` as `State` | Single-value store for snapshots |

## API contract

### `SqliteManager::new`

```text
pub fn new(
    path: &Path,
    durability: Durability,
    spec: Option<MachineSpec>,
) -> Result<SqliteManager, Error>
```

- Receives a directory path, a durability level, and an optional machine sizing profile (auto-detected from the host when `None`).
- Creates the directory if needed and opens `<path>/database.db`.
- Returns a configured `SqliteManager`.
- Returns `Error::CreateStore` if the directory or database cannot be created, or `Error::InvalidConfiguration` if a custom `MachineSpec` is invalid.

### `DbManager::create_collection`

```text
fn create_collection(&self, identifier: &str, prefix: &str) -> Result<SqliteCollection, Error>
```

- Receives the SQLite table name and the logical prefix used to isolate one actor's keys.
- Returns a `SqliteCollection` implementing `Collection`.
- Returns `Error::CreateStore` if the table name or prefix is invalid, the manager is shutting down, or the table cannot be created.

SQLite identifiers are validated with this pattern:

```text
[A-Za-z_][A-Za-z0-9_]*
```

Prefixes must be non-empty and must not contain `.` (flat keyspaces use `.` to join prefix and key).

### `DbManager::create_state`

```text
fn create_state(&self, identifier: &str, prefix: &str) -> Result<SqliteCollection, Error>
```

- Receives the SQLite table name and the prefix used to isolate one actor's snapshot.
- Returns a `SqliteCollection` implementing `State`.
- Returns `Error::CreateStore` if the table name or prefix is invalid, the manager is shutting down, or the table cannot be created.

## `Collection` operations

| Method | Receives | Returns | Notes |
|---|---|---|---|
| `get(&self, key)` | Event key as `&str` | `Result<Vec<u8>, Error>` | Returns raw bytes for `prefix.key` |
| `put(&mut self, key, data)` | Event key and raw bytes | `Result<(), Error>` | Replaces existing values |
| `del(&mut self, key)` | Event key | `Result<(), Error>` | Returns `Error::EntryNotFound` if the key does not exist |
| `last(&self)` | Nothing | `Result<Option<(String, Vec<u8>)>, Error>` | Returns the last key/value pair for this prefix |
| `iter(&self, reverse)` | `bool` for descending order | `Result<Box<dyn Iterator<...>>, Error>` | Yields keys without the prefix |
| `purge(&mut self)` | Nothing | `Result<(), Error>` | Deletes every row under the current prefix |

## `State` operations

| Method | Receives | Returns | Notes |
|---|---|---|---|
| `get(&self)` | Nothing | `Result<Vec<u8>, Error>` | Returns the current snapshot bytes |
| `put(&mut self, data)` | Raw bytes | `Result<(), Error>` | Replaces the previous snapshot |
| `del(&mut self)` | Nothing | `Result<(), Error>` | Returns `Error::EntryNotFound` if the snapshot does not exist |
| `purge(&mut self)` | Nothing | `Result<(), Error>` | Succeeds even if the state is already empty |

## Error model

| Error | Meaning |
|---|---|
| `Error::CreateStore` | The manager, directory, prefix, or table could not be created |
| `Error::EntryNotFound` | The requested event or snapshot does not exist |
| `Error::Get` | A read failed for an existing logical key; `code` preserves the SQLite extended result code when available |
| `Error::Store` | A backend operation failed, such as insert, delete, purge, or WAL maintenance; `code` carries the SQLite result code when available |
| `Error::InvalidConfiguration` | A custom `MachineSpec` is outside the accepted limits |

## Behavior notes

- Collections are ordered lexicographically by key. Zero-padded sequence numbers are recommended if keys represent event numbers.
- Chunked iterators take no snapshot: each chunk uses a fresh connection, so concurrent writes mid-scan may duplicate or skip rows. Only iterate quiescent stores (recovery) or tolerate it.
- Event rows are addressed as (`prefix`, `sn`); the `prefix.key` notation elsewhere means the same pair. (The store's *derived* default prefix itself uses `__` separators, e.g. `user__a__counter`, with `_` escaped as `_u`.)
- Encryption covers values only; `prefix` and `sn` stay in plaintext (actor namespaces and volumes are observable metadata).
- All store handles share a bounded connection pool sized from the host (1× vCPU clamped 4–16, then capped so pooled page caches stay within 6% of RAM), plus one administrative connection for maintenance; checkout waits up to 5s and then fails instead of blocking forever, and idle connections above half the pool are closed on return. Multi-write batches run in a single `BEGIN IMMEDIATE…COMMIT` transaction.
- `SqliteManager::new` verifies that the effective SQLite journal mode is WAL before returning; a degraded mode fails loudly. On manager stop (normally invoked by the store lifecycle when the last owner is dropped), the pool drains and `PRAGMA wal_checkpoint(TRUNCATE)` runs only if the effective mode is still WAL; otherwise a warning is logged and the checkpoint is skipped.
