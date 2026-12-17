//! In-memory [`DbManager`] backend, intended for tests and ephemeral usage.

use crate::{
    database::{
        BatchOp, BatchWrite, Collection, DbManager, PurgeScope, State,
        rotate_fence_generation, validate_key_prefix,
    },
    error::{Error, StoreOperation},
};

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
};

type MemoryMap = Arc<RwLock<BTreeMap<String, Vec<u8>>>>;
type MemoryData = Arc<RwLock<HashMap<(String, String), MemoryMap>>>;

#[cfg(test)]
#[derive(Clone, Default)]
struct MemoryTestGates {
    purge_discovered: Option<Arc<TestGate>>,
    batch_locked: Option<Arc<TestGate>>,
}

#[cfg(test)]
struct TestGate {
    entered: std::sync::Barrier,
    release: std::sync::Barrier,
}

#[cfg(test)]
impl TestGate {
    fn new() -> Self {
        Self {
            entered: std::sync::Barrier::new(2),
            release: std::sync::Barrier::new(2),
        }
    }

    fn pause(&self) {
        self.entered.wait();
        self.release.wait();
    }
}

/// Shared lock order for every multi-store operation.
///
/// Both batch writes and scoped purges must acquire the same maps in the
/// same `(name, prefix)` order; pointer order is not a valid substitute.
fn ordered_store_keys(
    mut stores: Vec<(String, String)>,
) -> Vec<(String, String)> {
    stores.sort();
    stores.dedup();
    stores
}

/// In-memory database manager backed by a shared `Arc<RwLock<...>>`.
///
/// All collections and state stores created by the same `MemoryManager` instance
/// share the underlying `HashMap`, so data survives across handle clones just
/// as it would with a real database.
#[derive(Default, Clone)]
pub struct MemoryManager {
    data: MemoryData,
    #[cfg(test)]
    test_gates: MemoryTestGates,
}

impl MemoryManager {
    fn get_or_create_store(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, Error> {
        crate::database::validate_key_prefix(prefix)?;
        let mut data_lock = self.data.write().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockManagerData,
            reason: e.to_string(),
        })?;
        let data = data_lock
            .entry((name.to_owned(), prefix.to_owned()))
            .or_insert_with(|| Arc::new(RwLock::new(BTreeMap::new())))
            .clone();
        drop(data_lock);

        Ok(MemoryStore {
            name: name.to_owned(),
            prefix: prefix.to_owned(),
            data,
        })
    }
}

impl DbManager<MemoryStore, MemoryStore> for MemoryManager {
    fn create_state(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, Error> {
        self.get_or_create_store(name, prefix)
    }

    fn stop(self) -> Result<(), Error> {
        Ok(())
    }

    fn create_collection(
        &self,
        name: &str,
        prefix: &str,
    ) -> Result<MemoryStore, Error> {
        self.get_or_create_store(name, prefix)
    }

    fn batch_writer(&self) -> Option<Box<dyn BatchWrite>> {
        Some(Box::new(MemoryBatchWriter {
            manager: self.clone(),
        }))
    }

    fn purge_scopes(&self, scopes: &[PurgeScope<'_>]) -> Result<(), Error> {
        for scope in scopes {
            validate_key_prefix(scope.prefix)?;
        }
        if scopes.is_empty() {
            return Ok(());
        }
        // Clearing in place keeps existing handles connected (unlike removing
        // the entries, which would split-brain old handles). Keep the manager
        // write lock until every inner map has been cleared so a batch cannot
        // create another map halfway through discovery and clearing.
        let keys = ordered_store_keys(
            scopes
                .iter()
                .flat_map(|scope| {
                    ["_events", "_states", "_metadata", "_fence"]
                        .into_iter()
                        .map(move |suffix| {
                            (
                                format!("{}{}", scope.store, suffix),
                                scope.prefix.to_owned(),
                            )
                        })
                })
                .collect(),
        );
        let data = self.data.write().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockManagerData,
            reason: e.to_string(),
        })?;
        let maps: Vec<((String, String), MemoryMap)> = keys
            .into_iter()
            .filter_map(|key| data.get(&key).map(|map| (key, Arc::clone(map))))
            .collect();

        #[cfg(test)]
        if let Some(gate) = &self.test_gates.purge_discovered {
            gate.pause();
        }

        // Acquire every lock before mutating anything: a lock failure must
        // leave all scopes untouched (the trait promises all-or-nothing).
        let mut guards = Vec::with_capacity(maps.len());
        for (_, map) in &maps {
            guards.push(map.write().map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockData,
                reason: e.to_string(),
            })?);
        }
        for (((store_name, prefix), _), guard) in
            maps.iter().zip(guards.iter_mut())
        {
            if store_name.ends_with("_fence") {
                if let Some(current) = guard.get(prefix).cloned() {
                    let next = rotate_fence_generation(Some(&current));
                    guard.insert(prefix.clone(), next);
                }
            } else {
                guard.clear();
            }
        }
        drop(guards);
        drop(data);
        Ok(())
    }
}

/// Atomic multi-write handle over [`MemoryManager`]'s shared map.
///
/// All ops apply while holding every affected inner store's write lock
/// (acquired in deterministic order), so concurrent handle writers block
/// until the whole batch is applied: all-or-nothing.
#[derive(Clone)]
struct MemoryBatchWriter {
    manager: MemoryManager,
}

impl BatchWrite for MemoryBatchWriter {
    fn write_batch(
        &self,
        prefix: &str,
        ops: &[BatchOp<'_>],
    ) -> Result<(), Error> {
        validate_key_prefix(prefix)?;
        // Unique (name, prefix) stores touched, in deterministic lock order.
        let stores = ordered_store_keys(
            ops.iter()
                .map(|op| match op {
                    BatchOp::PutEvent { collection, .. }
                    | BatchOp::DeleteEventRange { collection, .. }
                    | BatchOp::PurgeEvents { collection } => {
                        ((*collection).to_owned(), prefix.to_owned())
                    }
                    BatchOp::PutState { store, .. }
                    | BatchOp::DeleteState { store }
                    | BatchOp::CheckFence { store, .. } => {
                        ((*store).to_owned(), prefix.to_owned())
                    }
                })
                .collect(),
        );

        let mut owned = Vec::with_capacity(stores.len());
        for (name, store_prefix) in &stores {
            owned.push(self.manager.get_or_create_store(name, store_prefix)?);
        }
        {
            let mut guards = Vec::with_capacity(owned.len());
            for store in &owned {
                guards.push(store.data.write().map_err(|e| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockData,
                    reason: e.to_string(),
                })?);
            }

            #[cfg(test)]
            if let Some(gate) = &self.manager.test_gates.batch_locked {
                gate.pause();
            }

            let index: std::collections::HashMap<&str, usize> = stores
                .iter()
                .enumerate()
                .map(|(pos, (name, _))| (name.as_str(), pos))
                .collect();
            let position = |name: &str| {
                index.get(name).copied().ok_or_else(|| Error::Store {
                    source: None,
                    code: None,
                    operation: StoreOperation::LockData,
                    reason: "batch store missing (internal invariant broken)"
                        .to_owned(),
                })
            };

            // Verify every fence before mutating anything.
            for op in ops {
                if let BatchOp::CheckFence { store, expected } = op {
                    let pos = position(store)?;
                    match guards[pos].get(prefix) {
                        Some(current) if current.as_slice() == *expected => {}
                        Some(_) => {
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::CheckFence,
                                reason: "store fenced by a newer generation"
                                    .to_owned(),
                            });
                        }
                        None => {
                            return Err(Error::Store {
                                source: None,
                                code: None,
                                operation: StoreOperation::CheckFence,
                                reason: "fence is missing; refusing write"
                                    .to_owned(),
                            });
                        }
                    }
                }
            }

            for op in ops {
                match op {
                    BatchOp::CheckFence { .. } => {}
                    BatchOp::PutEvent {
                        collection,
                        key,
                        data,
                    } => {
                        let pos = position(collection)?;
                        guards[pos].insert(
                            format!("{prefix}.{key}"),
                            (*data).to_vec(),
                        );
                    }
                    BatchOp::PutState { store, data } => {
                        let pos = position(store)?;
                        guards[pos].insert(prefix.to_owned(), (*data).to_vec());
                    }
                    BatchOp::DeleteState { store } => {
                        let pos = position(store)?;
                        guards[pos].remove(prefix);
                    }
                    BatchOp::DeleteEventRange {
                        collection,
                        start,
                        end,
                    } => {
                        let pos = position(collection)?;
                        let start = format!("{prefix}.{start}");
                        let end = format!("{prefix}.{end}");
                        guards[pos].retain(|key, _| key < &start || key > &end);
                    }
                    BatchOp::PurgeEvents { collection } => {
                        let pos = position(collection)?;
                        let collection_prefix = format!("{prefix}.");
                        guards[pos].retain(|key, _| {
                            !key.starts_with(&collection_prefix)
                        });
                    }
                }
            }
            drop(guards);
        }
        Ok(())
    }
}

/// In-memory implementation of both [`Collection`] and [`State`].
///
/// Data is stored in a `BTreeMap` behind an `Arc<RwLock<...>>` so it can be
/// shared across clones. All keys in collection mode are prefixed with
/// `"<prefix>."` to avoid collisions with state-mode entries.
#[derive(Default, Clone)]
pub struct MemoryStore {
    name: String,
    prefix: String,
    data: Arc<RwLock<BTreeMap<String, Vec<u8>>>>,
}

impl MemoryStore {
    fn collection_prefix(&self) -> String {
        format!("{}.", self.prefix)
    }
}

impl State for MemoryStore {
    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self) -> Result<Vec<u8>, Error> {
        let lock = self.data.read().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;

        lock.get(&self.prefix).map_or_else(
            || {
                Err(Error::EntryNotFound {
                    key: self.prefix.clone(),
                })
            },
            |value| Ok(value.clone()),
        )
    }

    fn put(&mut self, data: &[u8]) -> Result<(), Error> {
        self.data
            .write()
            .map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockData,
                reason: e.to_string(),
            })?
            .insert(self.prefix.clone(), data.to_vec());

        Ok(())
    }

    fn del(&mut self) -> Result<(), Error> {
        let mut lock = self.data.write().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        match lock.remove(&self.prefix) {
            Some(_) => Ok(()),
            None => Err(Error::EntryNotFound {
                key: self.prefix.clone(),
            }),
        }
    }

    fn purge(&mut self) -> Result<(), Error> {
        self.data
            .write()
            .map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockData,
                reason: e.to_string(),
            })?
            .remove(&self.prefix);
        Ok(())
    }

    fn compare_and_swap(
        &mut self,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<bool, Error> {
        let mut lock = self.data.write().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        let swapped = match (lock.get(&self.prefix), old) {
            (None, None) => {
                lock.insert(self.prefix.clone(), new.to_vec());
                true
            }
            (Some(current), Some(expected))
                if current.as_slice() == expected =>
            {
                lock.insert(self.prefix.clone(), new.to_vec());
                true
            }
            _ => false,
        };
        drop(lock);
        Ok(swapped)
    }
}

impl Collection for MemoryStore {
    fn last(&self) -> Result<Option<(String, Vec<u8>)>, Error> {
        let lock = self.data.read().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        let collection_prefix = self.collection_prefix();
        let prefix_len = collection_prefix.len();
        // Walk backwards from the true end of the map and stop at the first
        // key in this collection. The old `prefix~` upper bound silently
        // excluded valid keys containing `~` or sorting after it.
        Ok(lock
            .range(collection_prefix.clone()..)
            .rev()
            .find(|(key, _)| key.starts_with(&collection_prefix))
            .map(|(key, value)| (key[prefix_len..].to_owned(), value.clone())))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        let key = format!("{}.{}", self.prefix, key);
        let lock = self.data.read().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;

        lock.get(&key).map_or_else(
            || Err(Error::EntryNotFound { key: key.clone() }),
            |value| Ok(value.clone()),
        )
    }

    fn put(&mut self, key: &str, data: &[u8]) -> Result<(), Error> {
        let key = format!("{}.{}", self.prefix, key);
        self.data
            .write()
            .map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockData,
                reason: e.to_string(),
            })?
            .insert(key, data.to_vec());

        Ok(())
    }

    fn del(&mut self, key: &str) -> Result<(), Error> {
        let key = format!("{}.{}", self.prefix, key);
        let mut lock = self.data.write().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        match lock.remove(&key) {
            Some(_) => Ok(()),
            None => Err(Error::EntryNotFound { key }),
        }
    }

    fn purge(&mut self) -> Result<(), Error> {
        let mut lock = self.data.write().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        let collection_prefix = self.collection_prefix();

        let keys_to_remove: Vec<String> = lock
            .keys()
            .filter(|key| key.starts_with(&collection_prefix))
            .cloned()
            .collect();
        for key in keys_to_remove {
            lock.remove(&key);
        }
        drop(lock);
        Ok(())
    }

    fn iter<'a>(
        &'a self,
        reverse: bool,
    ) -> Result<
        Box<dyn Iterator<Item = Result<(String, Vec<u8>), Error>> + 'a>,
        Error,
    > {
        let lock = self.data.read().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        let collection_prefix = self.collection_prefix();
        let prefix_len = collection_prefix.len();

        let items: Vec<(String, Vec<u8>)> = if reverse {
            lock.iter()
                .rev()
                .filter(|(key, _)| key.starts_with(&collection_prefix))
                .map(|(key, value)| {
                    let key = &key[prefix_len..];
                    (key.to_owned(), value.clone())
                })
                .collect()
        } else {
            lock.iter()
                .filter(|(key, _)| key.starts_with(&collection_prefix))
                .map(|(key, value)| {
                    let key = &key[prefix_len..];
                    (key.to_owned(), value.clone())
                })
                .collect()
        };

        Ok(Box::new(items.into_iter().map(Ok)))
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
        let lock = self.data.read().map_err(|e| Error::Store {
            source: None,
            code: None,
            operation: StoreOperation::LockData,
            reason: e.to_string(),
        })?;
        let collection_prefix = self.collection_prefix();
        let prefix_len = collection_prefix.len();

        if start > end {
            return Ok(Box::new(std::iter::empty()));
        }
        let start_key = format!("{}.{}", self.prefix, start);
        let end_key = format!("{}.{}", self.prefix, end);

        let items: Vec<(String, Vec<u8>)> = if reverse {
            lock.range(start_key..=end_key)
                .rev()
                .map(|(key, value)| {
                    let key = &key[prefix_len..];
                    (key.to_owned(), value.clone())
                })
                .collect()
        } else {
            lock.range(start_key..=end_key)
                .map(|(key, value)| {
                    let key = &key[prefix_len..];
                    (key.to_owned(), value.clone())
                })
                .collect()
        };

        Ok(Box::new(items.into_iter().map(Ok)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::{Collection, State};
    use crate::test_store_trait;
    test_store_trait! {
        unit_test_memory_manager:crate::memory::MemoryManager:MemoryStore
    }

    #[test]
    fn test_dotted_prefix_rejected() {
        let manager = MemoryManager::default();
        assert!(manager.create_collection("c", "a.b").is_err());
        assert!(manager.create_state("s", "a.b").is_err());
    }

    #[test]
    fn test_state_del_not_found() {
        let manager = MemoryManager::default();
        let mut state = manager.create_state("test", "test").unwrap();
        assert!(matches!(
            State::del(&mut state),
            Err(Error::EntryNotFound { key }) if key == "test"
        ));
    }

    #[test]
    fn test_collection_del_not_found() {
        let manager = MemoryManager::default();
        let mut collection = manager.create_collection("test", "test").unwrap();
        assert!(matches!(
            Collection::del(&mut collection, "missing"),
            Err(Error::EntryNotFound { key }) if key == "test.missing"
        ));
    }

    #[test]
    fn test_multi_store_keys_have_one_shared_order() {
        let keys = ordered_store_keys(vec![
            ("b_states".to_owned(), "p".to_owned()),
            ("a_events".to_owned(), "p".to_owned()),
            ("a_events".to_owned(), "p".to_owned()),
            ("a_states".to_owned(), "p".to_owned()),
        ]);
        assert_eq!(
            keys,
            vec![
                ("a_events".to_owned(), "p".to_owned()),
                ("a_states".to_owned(), "p".to_owned()),
                ("b_states".to_owned(), "p".to_owned()),
            ]
        );
    }

    #[test]
    fn test_purge_scopes_wipes_only_listed_prefixes() {
        use crate::database::PurgeScope;
        // Table names mirror Store::new: `{store}_events` and friends.
        let manager = MemoryManager::default();
        for (store, prefix) in
            [("a", "gov"), ("a", "other"), ("b", "gov"), ("b", "other")]
        {
            let mut events = manager
                .create_collection(&format!("{store}_events"), prefix)
                .unwrap();
            Collection::put(&mut events, "0", b"v").unwrap();
            for suffix in ["_states", "_metadata", "_fence"] {
                let mut state = manager
                    .create_state(&format!("{store}{suffix}"), prefix)
                    .unwrap();
                State::put(&mut state, b"v").unwrap();
            }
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
        // Listed scopes are empty again (recreated handles see nothing).
        for store in ["a", "b"] {
            let events = manager
                .create_collection(&format!("{store}_events"), "gov")
                .unwrap();
            assert!(Collection::last(&events).unwrap().is_none());
            for suffix in ["_states", "_metadata"] {
                let state = manager
                    .create_state(&format!("{store}{suffix}"), "gov")
                    .unwrap();
                assert!(matches!(
                    State::get(&state),
                    Err(Error::EntryNotFound { .. })
                ));
            }
            let fence = manager
                .create_state(&format!("{store}_fence"), "gov")
                .unwrap();
            let rotated = State::get(&fence).unwrap();
            assert_ne!(rotated, b"v", "purge must rotate the fence generation");
            assert!(borsh::from_slice::<u64>(&rotated).is_ok());
        }
        // Unlisted scopes are untouched, including snapshots and metadata.
        for store in ["a", "b"] {
            let events = manager
                .create_collection(&format!("{store}_events"), "other")
                .unwrap();
            assert!(Collection::last(&events).unwrap().is_some());
            for suffix in ["_states", "_metadata", "_fence"] {
                let state = manager
                    .create_state(&format!("{store}{suffix}"), "other")
                    .unwrap();
                assert_eq!(State::get(&state).unwrap(), b"v");
            }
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
    fn test_last_covers_tilde_and_later_keys() {
        let manager = MemoryManager::default();
        let mut store = manager.create_collection("test", "test").unwrap();
        Collection::put(&mut store, "a", b"1").unwrap();
        Collection::put(&mut store, "~", b"2").unwrap();
        Collection::put(&mut store, "\u{7f}", b"3").unwrap();
        assert_eq!(
            store.last().unwrap().map(|(key, _)| key),
            Some("\u{7f}".to_owned())
        );
    }

    #[test]
    fn test_inverted_ranges_are_empty() {
        let manager = MemoryManager::default();
        let mut store = manager.create_collection("test", "test").unwrap();
        Collection::put(&mut store, "a", b"1").unwrap();
        let items: Vec<_> = store
            .iter_range("z", "a", false)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(items.is_empty());
        store.del_range("z", "a").unwrap();
        assert_eq!(Collection::get(&store, "a").unwrap(), b"1");

        let mut state = manager.create_state("test", "test").unwrap();
        State::put(&mut state, b"v").unwrap();
        assert_eq!(State::get(&state).unwrap(), b"v");
    }

    fn write_race_batch(manager: &MemoryManager, stores: &[&str]) {
        use crate::database::BatchOp;

        let names: Vec<(String, String, String, String)> = stores
            .iter()
            .map(|store| {
                (
                    format!("{store}_events"),
                    format!("{store}_states"),
                    format!("{store}_metadata"),
                    format!("{store}_fence"),
                )
            })
            .collect();
        let mut ops = Vec::new();
        for (events, states, metadata, fence) in &names {
            ops.push(BatchOp::PutEvent {
                collection: events,
                key: "0",
                data: b"value",
            });
            ops.push(BatchOp::PutState {
                store: states,
                data: b"value",
            });
            ops.push(BatchOp::PutState {
                store: metadata,
                data: b"value",
            });
            ops.push(BatchOp::PutState {
                store: fence,
                data: b"fence",
            });
        }
        manager
            .batch_writer()
            .unwrap()
            .write_batch("p", &ops)
            .unwrap();
    }

    fn purge_race_scopes(manager: &MemoryManager, stores: &[&str]) {
        use crate::database::PurgeScope;

        let scopes: Vec<_> = stores
            .iter()
            .map(|store| PurgeScope { store, prefix: "p" })
            .collect();
        manager.purge_scopes(&scopes).unwrap();
    }

    fn assert_race_data(
        manager: &MemoryManager,
        stores: &[&str],
        present: bool,
    ) {
        for store in stores {
            let events = manager
                .create_collection(&format!("{store}_events"), "p")
                .unwrap();
            let states = manager
                .create_state(&format!("{store}_states"), "p")
                .unwrap();
            let metadata = manager
                .create_state(&format!("{store}_metadata"), "p")
                .unwrap();
            let fence = manager
                .create_state(&format!("{store}_fence"), "p")
                .unwrap();
            if present {
                assert_eq!(Collection::get(&events, "0").unwrap(), b"value");
                assert_eq!(State::get(&states).unwrap(), b"value");
                assert_eq!(State::get(&metadata).unwrap(), b"value");
            } else {
                assert!(matches!(
                    Collection::get(&events, "0"),
                    Err(Error::EntryNotFound { .. })
                ));
                assert!(matches!(
                    State::get(&states),
                    Err(Error::EntryNotFound { .. })
                ));
                assert!(matches!(
                    State::get(&metadata),
                    Err(Error::EntryNotFound { .. })
                ));
            }
            let fence_value = State::get(&fence).unwrap();
            if present {
                // The batch committed after the purge and wrote its own
                // fence bytes last.
                assert_eq!(fence_value, b"fence");
            } else {
                // The purge committed after the batch and rotated the fence.
                assert_ne!(fence_value, b"fence");
                assert!(borsh::from_slice::<u64>(&fence_value).is_ok());
            }
        }
    }

    #[test]
    fn test_purge_discovery_excludes_batch_until_purge_commits() {
        use std::sync::mpsc::RecvTimeoutError;
        use std::time::Duration;

        let stores = ["s00", "s01"];
        let mut manager = MemoryManager::default();
        let gate = Arc::new(TestGate::new());
        manager.test_gates.purge_discovered = Some(Arc::clone(&gate));
        let purge = {
            let manager = manager.clone();
            std::thread::spawn(move || purge_race_scopes(&manager, &stores))
        };
        gate.entered.wait();

        let (batch_done, batch_finished) = std::sync::mpsc::channel();
        let batch = {
            let manager = manager.clone();
            std::thread::spawn(move || {
                write_race_batch(&manager, &stores);
                batch_done.send(()).unwrap();
            })
        };
        assert!(matches!(
            batch_finished.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        ));
        gate.release.wait();
        purge.join().unwrap();
        batch.join().unwrap();
        assert_race_data(&manager, &stores, true);
    }

    #[test]
    fn test_batch_locks_exclude_purge_until_batch_commits() {
        use std::sync::mpsc::RecvTimeoutError;
        use std::time::Duration;

        let stores = ["s00", "s01"];
        let mut manager = MemoryManager::default();
        let gate = Arc::new(TestGate::new());
        manager.test_gates.batch_locked = Some(Arc::clone(&gate));
        let batch = {
            let manager = manager.clone();
            std::thread::spawn(move || write_race_batch(&manager, &stores))
        };
        gate.entered.wait();

        let (purge_done, purge_finished) = std::sync::mpsc::channel();
        let purge = {
            let manager = manager.clone();
            std::thread::spawn(move || {
                purge_race_scopes(&manager, &stores);
                purge_done.send(()).unwrap();
            })
        };
        assert!(matches!(
            purge_finished.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        ));
        gate.release.wait();
        batch.join().unwrap();
        purge.join().unwrap();
        assert_race_data(&manager, &stores, false);
    }

    #[test]
    fn test_purge_scopes_keeps_old_handles_connected() {
        use crate::database::{BatchOp, PurgeScope};
        let manager = MemoryManager::default();
        let mut events = manager.create_collection("a_events", "gov").unwrap();
        let mut states = manager.create_state("a_states", "gov").unwrap();
        let mut metadata = manager.create_state("a_metadata", "gov").unwrap();
        let mut fence = manager.create_state("a_fence", "gov").unwrap();
        let batch = manager.batch_writer().unwrap();
        Collection::put(&mut events, "0", b"v").unwrap();
        State::put(&mut states, b"v").unwrap();
        State::put(&mut metadata, b"v").unwrap();
        State::put(&mut fence, b"fence").unwrap();

        manager
            .purge_scopes(&[PurgeScope {
                store: "a",
                prefix: "gov",
            }])
            .unwrap();

        // Old and new handles observe the same emptied maps, never a
        // disconnected snapshot. The fence is rotated to invalidate live
        // ownership without disconnecting handles.
        assert!(Collection::last(&events).unwrap().is_none());
        for state in [&states, &metadata] {
            assert!(matches!(
                State::get(state),
                Err(Error::EntryNotFound { .. })
            ));
        }
        let fence_value = State::get(&fence).unwrap();
        assert_ne!(fence_value, b"fence");
        assert!(borsh::from_slice::<u64>(&fence_value).is_ok());

        batch
            .write_batch(
                "gov",
                &[
                    BatchOp::PutEvent {
                        collection: "a_events",
                        key: "1",
                        data: b"new",
                    },
                    BatchOp::PutState {
                        store: "a_states",
                        data: b"new",
                    },
                    BatchOp::PutState {
                        store: "a_metadata",
                        data: b"new",
                    },
                ],
            )
            .unwrap();
        assert_eq!(Collection::get(&events, "1").unwrap(), b"new");
        assert_eq!(State::get(&states).unwrap(), b"new");
        assert_eq!(State::get(&metadata).unwrap(), b"new");
        let fresh = manager.create_collection("a_events", "gov").unwrap();
        assert_eq!(Collection::get(&fresh, "1").unwrap(), b"new");
    }

    #[test]
    fn test_nul_and_unicode_collection_keys_can_be_retried() {
        let manager = MemoryManager::default();
        let mut collection =
            manager.create_collection("keys", "prefix").unwrap();
        for key in ["nul\0key", "clave-ñ-ü"] {
            Collection::put(&mut collection, key, b"first").unwrap();
            assert_eq!(Collection::get(&collection, key).unwrap(), b"first");
            Collection::del(&mut collection, key).unwrap();
            assert!(matches!(
                Collection::get(&collection, key),
                Err(Error::EntryNotFound { .. })
            ));
            Collection::put(&mut collection, key, b"retry").unwrap();
            assert_eq!(Collection::get(&collection, key).unwrap(), b"retry");
        }
    }

    #[test]
    fn test_purge_scopes_intermediate_lock_failure_changes_nothing() {
        use crate::database::PurgeScope;

        let manager = MemoryManager::default();
        for store in ["a", "b"] {
            let mut events = manager
                .create_collection(&format!("{store}_events"), "gov")
                .unwrap();
            Collection::put(&mut events, "0", b"event").unwrap();
            for suffix in ["_states", "_metadata", "_fence"] {
                let mut state = manager
                    .create_state(&format!("{store}{suffix}"), "gov")
                    .unwrap();
                State::put(&mut state, b"value").unwrap();
            }
        }

        let poisoned = manager.create_state("b_states", "gov").unwrap();
        let data = Arc::clone(&poisoned.data);
        std::thread::spawn(move || {
            let _guard = data.write().unwrap();
            panic!("poison the second scope lock");
        })
        .join()
        .unwrap_err();

        let result = manager.purge_scopes(&[
            PurgeScope {
                store: "a",
                prefix: "gov",
            },
            PurgeScope {
                store: "b",
                prefix: "gov",
            },
        ]);
        assert!(result.is_err());
        for store in ["a", "b"] {
            let events = manager
                .create_collection(&format!("{store}_events"), "gov")
                .unwrap();
            assert_eq!(Collection::get(&events, "0").unwrap(), b"event");
            for suffix in ["_metadata", "_fence"] {
                let state = manager
                    .create_state(&format!("{store}{suffix}"), "gov")
                    .unwrap();
                assert_eq!(State::get(&state).unwrap(), b"value");
            }
        }
        let a_states = manager.create_state("a_states", "gov").unwrap();
        assert_eq!(State::get(&a_states).unwrap(), b"value");
    }
}
