//! Raw backend throughput: isolates the storage engine from the
//! store actor layer (serialization, ask round-trip, fencing).

use ave_actors_rocksdb::RocksDbManager;
use ave_actors_store::database::{BatchOp, Collection, DbManager, Durability};
use criterion::{Criterion, criterion_group, criterion_main};

const PAYLOAD: &[u8] = &[7u8; 32];

fn key(i: u64) -> String {
    format!("{i:020}")
}

fn manager() -> (tempfile::TempDir, RocksDbManager) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let manager = RocksDbManager::new(tmp.path(), Durability::Relaxed, None)
        .expect("rocksdb manager");
    (tmp, manager)
}

fn bench_put(c: &mut Criterion) {
    let (_tmp, manager) = manager();
    let mut col = manager
        .create_collection("bench", "put")
        .expect("collection");
    c.bench_function("rocksdb/put_x100", |b| {
        b.iter(|| {
            for i in 0..100 {
                col.put(&key(i), PAYLOAD).expect("put");
            }
        });
    });
}

fn bench_get(c: &mut Criterion) {
    let (_tmp, manager) = manager();
    let mut col = manager
        .create_collection("bench", "get")
        .expect("collection");
    for i in 0..100 {
        col.put(&key(i), PAYLOAD).expect("fill");
    }
    c.bench_function("rocksdb/get_hit_x100", |b| {
        b.iter(|| {
            for i in 0..100 {
                let _ = col.get(&key(i)).expect("get");
            }
        });
    });
}

fn bench_scan_5k(c: &mut Criterion) {
    let (_tmp, manager) = manager();
    let mut col = manager
        .create_collection("bench", "scan")
        .expect("collection");
    for i in 0..5_000 {
        col.put(&key(i), PAYLOAD).expect("fill");
    }
    let mut group = c.benchmark_group("rocksdb_scan_5k");
    group.sample_size(20);
    group.bench_function("iter_full", |b| {
        b.iter(|| {
            let n = col.iter(false).expect("iter").count();
            assert_eq!(n, 5_000);
        });
    });
    group.bench_function("get_by_range_1k", |b| {
        b.iter(|| {
            let rows = col.get_by_range(None, 1_000).expect("range");
            assert_eq!(rows.len(), 1_000);
        });
    });
    group.finish();
}

fn bench_batch_write(c: &mut Criterion) {
    let (_tmp, manager) = manager();
    let _table = manager
        .create_collection("batch_events", "batch")
        .expect("batch cf");
    let writer = manager.batch_writer().expect("rocksdb batch writer");
    for ops in [1usize, 64, 1_000] {
        let keys: Vec<String> = (0..ops as u64).map(key).collect();
        let mut group = c.benchmark_group(format!("rocksdb_batch_put_{ops}"));
        group.sample_size(20);
        group.bench_function("one_batch", |b| {
            b.iter(|| {
                let batch_ops: Vec<BatchOp<'_>> = keys
                    .iter()
                    .map(|key| BatchOp::PutEvent {
                        collection: "batch_events",
                        key: key.as_str(),
                        data: PAYLOAD,
                    })
                    .collect();
                writer.write_batch("batch", &batch_ops).expect("batch");
            });
        });
        group.finish();
    }
}

fn bench_multi_prefix(c: &mut Criterion) {
    for (label, durability) in
        [("relaxed", Durability::Relaxed), ("sync", Durability::Sync)]
    {
        for actors in [1usize, 4, 8] {
            let tmp = tempfile::tempdir().expect("tempdir");
            let manager = RocksDbManager::new(tmp.path(), durability, None)
                .expect("rocksdb manager");
            let _table = manager
                .create_collection("multi_prefix", "prefix0")
                .expect("column family");
            let keys: Vec<String> = (0..20u64).map(key).collect();
            let prefixes: Vec<String> =
                (0..actors).map(|actor| format!("p{actor}")).collect();
            let mut group =
                c.benchmark_group(format!("rocksdb_multi_{label}_{actors}"));
            group.sample_size(10);
            group.bench_function("parallel_batch_writes", |b| {
                b.iter(|| {
                    std::thread::scope(|scope| {
                        for prefix in &prefixes {
                            let manager = &manager;
                            let keys = &keys;
                            scope.spawn(move || {
                                let writer = manager
                                    .batch_writer()
                                    .expect("batch writer");
                                let operations: Vec<BatchOp<'_>> = keys
                                    .iter()
                                    .map(|key| BatchOp::PutEvent {
                                        collection: "multi_prefix",
                                        key: key.as_str(),
                                        data: PAYLOAD,
                                    })
                                    .collect();
                                writer
                                    .write_batch(prefix, &operations)
                                    .expect("batch write");
                            });
                        }
                    });
                });
            });
            group.finish();
        }
    }
}

criterion_group!(
    benches,
    bench_put,
    bench_get,
    bench_scan_5k,
    bench_batch_write,
    bench_multi_prefix,
);
criterion_main!(benches);
