//! In-memory [`DbManager`] backend, intended for tests and ephemeral usage.

use crate::{
    database::{
        BatchOp, BatchWrite, Collection, DbManager, PurgeScope, State,
        validate_key_prefix,
    },
    error::{Error, StoreOperation},
};

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, RwLock},
};

type MemoryMap = Arc<RwLock<BTreeMap<String, Vec<u8>>>>;
type MemoryData = Arc<RwLock<HashMap<(String, String), MemoryMap>>>;

/// In-memory database manager backed by a shared `Arc<RwLock<...>>`.
///
/// All collections and state stores created by the same `MemoryManager` instance
/// share the underlying `HashMap`, so data survives across handle clones just
/// as it would with a real database.
#[derive(Default, Clone)]
pub struct MemoryManager {
    data: MemoryData,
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
        // Collect the inner maps under the manager lock, then release it:
        // clearing in place keeps existing handles connected (unlike
        // removing the entries, which would split-brain old handles).
        let maps: Vec<MemoryMap> = {
            let data = self.data.read().map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockManagerData,
                reason: e.to_string(),
            })?;
            let mut maps = Vec::new();
            for scope in scopes {
                for suffix in ["_events", "_states", "_metadata"] {
                    if let Some(inner) = data.get(&(
                        format!("{}{}", scope.store, suffix),
                        scope.prefix.to_owned(),
                    )) {
                        maps.push(Arc::clone(inner));
                    }
                }
            }
            maps
        };
        // Deterministic order by pointer value; all maps are independent.
        let mut maps = maps;
        maps.sort_by_key(|map| Arc::as_ptr(map) as usize);
        maps.dedup_by_key(|map| Arc::as_ptr(map) as usize);

        // Acquire every lock before clearing anything: a lock failure must
        // leave all scopes untouched (the trait promises all-or-nothing).
        let mut guards = Vec::with_capacity(maps.len());
        for map in &maps {
            guards.push(map.write().map_err(|e| Error::Store {
                source: None,
                code: None,
                operation: StoreOperation::LockData,
                reason: e.to_string(),
            })?);
        }
        for guard in &mut guards {
            guard.clear();
        }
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
        let mut stores: Vec<(String, String)> = ops
            .iter()
            .map(|op| match op {
                BatchOp::PutEvent { collection, .. }
                | BatchOp::DeleteEventRange { collection, .. } => {
                    ((*collection).to_owned(), prefix.to_owned())
                }
                BatchOp::PutState { store, .. }
                | BatchOp::DeleteState { store }
                | BatchOp::CheckFence { store, .. } => {
                    ((*store).to_owned(), prefix.to_owned())
                }
            })
            .collect();
        stores.sort();
        stores.dedup();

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
        match (lock.get(&self.prefix), old) {
            (None, None) => {
                lock.insert(self.prefix.clone(), new.to_vec());
                Ok(true)
            }
            (Some(current), Some(expected))
                if current.as_slice() == expected =>
            {
                lock.insert(self.prefix.clone(), new.to_vec());
                Ok(true)
            }
            _ => Ok(false),
        }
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
        // Listed scopes are empty again (recreated handles see nothing).
        for store in ["a", "b"] {
            let events = manager
                .create_collection(&format!("{store}_events"), "gov")
                .unwrap();
            assert!(Collection::last(&events).unwrap().is_none());
            let states = manager
                .create_state(&format!("{store}_states"), "gov")
                .unwrap();
            assert!(matches!(
                State::get(&states),
                Err(Error::EntryNotFound { .. })
            ));
        }
        // Unlisted scopes are untouched.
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

    #[test]
    fn test_purge_scopes_keeps_old_handles_connected() {
        use crate::database::PurgeScope;
        let manager = MemoryManager::default();
        let mut events = manager.create_collection("a_events", "gov").unwrap();
        let mut states = manager.create_state("a_states", "gov").unwrap();
        Collection::put(&mut events, "0", b"v").unwrap();
        State::put(&mut states, b"v").unwrap();

        manager
            .purge_scopes(&[PurgeScope {
                store: "a",
                prefix: "gov",
            }])
            .unwrap();

        // The old handles must observe the same emptied maps, not a
        // disconnected snapshot.
        assert!(Collection::last(&events).unwrap().is_none());
        assert!(matches!(
            State::get(&states),
            Err(Error::EntryNotFound { .. })
        ));
        Collection::put(&mut events, "1", b"new").unwrap();
        assert_eq!(Collection::get(&events, "1").unwrap(), b"new");
    }
}
