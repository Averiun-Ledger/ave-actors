//! External-consumer acceptance tests for the SQLite backend.

use std::path::Path;

use ave_actors_sqlite::SqliteManager;
use ave_actors_store::{
    Error, StoreOperation,
    database::{BatchOp, Collection, DbManager, Durability, PurgeScope, State},
};
use rusqlite::{Connection, types::Value};

fn table_contents(conn: &Connection, table: &str) -> Vec<Vec<Value>> {
    let query = format!("SELECT * FROM {table} ORDER BY rowid");
    let mut stmt = conn.prepare(&query).unwrap();
    let columns = stmt.column_count();
    stmt.query_map((), |row| {
        (0..columns)
            .map(|column| row.get::<_, Value>(column))
            .collect()
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

#[test]
fn incompatible_external_schemas_fail_without_changing_content() {
    let dir = tempfile::tempdir().unwrap();
    let manager =
        SqliteManager::new(dir.path(), Durability::Relaxed, None).unwrap();
    let db_path = dir.path().join("database.db");
    let cases = [
        (
            "missing_state_column",
            "CREATE TABLE missing_state_column (\
                 prefix TEXT NOT NULL PRIMARY KEY\
             )",
            "INSERT INTO missing_state_column (prefix) VALUES ('keep')",
            true,
        ),
        (
            "missing_collection_column",
            "CREATE TABLE missing_collection_column (\
                 prefix TEXT NOT NULL, sn TEXT NOT NULL, \
                 PRIMARY KEY (prefix, sn)\
             )",
            "INSERT INTO missing_collection_column (prefix, sn) \
             VALUES ('keep', '01')",
            false,
        ),
        (
            "wrong_state_types",
            "CREATE TABLE wrong_state_types (\
                 prefix INTEGER NOT NULL, value BLOB NOT NULL, \
                 PRIMARY KEY (prefix)\
             )",
            "INSERT INTO wrong_state_types (prefix, value) \
             VALUES (7, x'01')",
            true,
        ),
        (
            "wrong_collection_types",
            "CREATE TABLE wrong_collection_types (\
                 prefix TEXT NOT NULL, sn INTEGER NOT NULL, \
                 value BLOB NOT NULL, PRIMARY KEY (prefix, sn)\
             )",
            "INSERT INTO wrong_collection_types (prefix, sn, value) \
             VALUES ('keep', 1, x'02')",
            false,
        ),
        (
            "wrong_state_primary_key",
            "CREATE TABLE wrong_state_primary_key (\
                 prefix TEXT NOT NULL, value BLOB NOT NULL\
             )",
            "INSERT INTO wrong_state_primary_key (prefix, value) \
             VALUES ('keep', x'03')",
            true,
        ),
        (
            "wrong_collection_primary_key",
            "CREATE TABLE wrong_collection_primary_key (\
                 prefix TEXT NOT NULL, sn TEXT NOT NULL, \
                 value BLOB NOT NULL, PRIMARY KEY (sn, prefix)\
             )",
            "INSERT INTO wrong_collection_primary_key (prefix, sn, value) \
             VALUES ('keep', '01', x'04')",
            false,
        ),
    ];

    let conn = Connection::open(&db_path).unwrap();
    let mut original_contents = Vec::new();
    for (table, ddl, insert, _) in cases {
        conn.execute_batch(ddl).unwrap();
        conn.execute_batch(insert).unwrap();
        original_contents.push(table_contents(&conn, table));
    }
    drop(conn);

    for ((table, _, _, create_state), original) in
        cases.into_iter().zip(original_contents)
    {
        let result = if create_state {
            manager.create_state(table, "p")
        } else {
            manager.create_collection(table, "p")
        };
        assert!(
            matches!(result, Err(Error::CreateStore { .. })),
            "factory must reject incompatible table {table}"
        );

        let conn = Connection::open(&db_path).unwrap();
        assert_eq!(
            table_contents(&conn, table),
            original,
            "failed validation must preserve every value in {table}"
        );
    }
}

#[test]
fn external_factories_and_batches_reject_a_stopped_manager() {
    let dir = tempfile::tempdir().unwrap();
    let manager =
        SqliteManager::new(Path::new(dir.path()), Durability::Relaxed, None)
            .unwrap();
    manager.clone().stop().unwrap();

    for result in [
        manager.create_state("closed_state", "p"),
        manager.create_collection("closed_collection", "p"),
    ] {
        assert!(matches!(
            result,
            Err(Error::CreateStore { reason }) if reason.contains("shutting down")
        ));
    }
    let writer = manager.batch_writer().expect("SQLite has a batch writer");
    assert!(
        writer
            .write_batch(
                "p",
                &[BatchOp::PutState {
                    store: "closed_state",
                    data: b"must-not-write",
                }],
            )
            .is_err(),
        "a stopped manager must not check out a connection"
    );

    let conn = Connection::open(dir.path().join("database.db")).unwrap();
    let tables: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master \
             WHERE name IN ('closed_state', 'closed_collection')",
            (),
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0, "rejected factories must not create tables");
}

#[test]
fn purge_scopes_rejects_incompatible_tables_and_preserves_rows() {
    let dir = tempfile::tempdir().unwrap();
    let manager =
        SqliteManager::new(Path::new(dir.path()), Durability::Relaxed, None)
            .unwrap();
    let db_path = dir.path().join("database.db");

    let cases = [
        (
            "ev",
            "ev_events",
            "CREATE TABLE ev_events (prefix TEXT NOT NULL, sn TEXT NOT NULL, value BLOB NOT NULL, extra TEXT, PRIMARY KEY (prefix, sn))",
            "INSERT INTO ev_events (prefix, sn, value, extra) VALUES ('gov', '00', x'01', 'x')",
        ),
        (
            "st",
            "st_states",
            "CREATE TABLE st_states (prefix INTEGER NOT NULL, value BLOB NOT NULL, PRIMARY KEY (prefix))",
            "INSERT INTO st_states (prefix, value) VALUES (7, x'02')",
        ),
        (
            "md",
            "md_metadata",
            "CREATE TABLE md_metadata (prefix TEXT NOT NULL, PRIMARY KEY (prefix))",
            "INSERT INTO md_metadata (prefix) VALUES ('gov')",
        ),
        (
            "fn",
            "fn_fence",
            "CREATE TABLE fn_fence (prefix TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (prefix))",
            "INSERT INTO fn_fence (prefix, value) VALUES ('gov', 'f')",
        ),
    ];

    let conn = Connection::open(&db_path).unwrap();
    for (_, _, ddl, insert) in cases {
        conn.execute_batch(ddl).unwrap();
        conn.execute_batch(insert).unwrap();
    }
    drop(conn);

    for (store, table, _, _) in cases {
        let conn = Connection::open(&db_path).unwrap();
        let before = table_contents(&conn, table);
        drop(conn);
        let result = manager.purge_scopes(&[PurgeScope {
            store,
            prefix: "gov",
        }]);
        assert!(
            matches!(
                result,
                Err(Error::Store {
                    operation: StoreOperation::Purge,
                    ..
                })
            ),
            "purge must reject incompatible table {table}: {result:?}"
        );
        let conn = Connection::open(&db_path).unwrap();
        assert_eq!(
            table_contents(&conn, table),
            before,
            "failed purge must preserve every row in {table}"
        );
    }

    // A failure in one scope rolls back mutations already made for an earlier
    // valid scope in the same purge transaction.
    let mut good = manager.create_collection("good_events", "gov").unwrap();
    Collection::put(&mut good, "00", b"keep").unwrap();
    let mut good_state = manager.create_state("good_states", "gov").unwrap();
    State::put(&mut good_state, b"keep-state").unwrap();
    let result = manager.purge_scopes(&[
        PurgeScope {
            store: "good",
            prefix: "gov",
        },
        PurgeScope {
            store: "ev",
            prefix: "gov",
        },
    ]);
    assert!(result.is_err());
    assert_eq!(Collection::get(&good, "00").unwrap(), b"keep");
    assert_eq!(State::get(&good_state).unwrap(), b"keep-state");
}

#[test]
fn purge_scopes_does_not_create_tables_for_unknown_or_empty_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let manager =
        SqliteManager::new(Path::new(dir.path()), Durability::Relaxed, None)
            .unwrap();
    let db_path = dir.path().join("database.db");

    let table_names = || {
        let conn = Connection::open(&db_path).unwrap();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        stmt.query_map((), |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let before = table_names();
    manager
        .purge_scopes(&[PurgeScope {
            store: "unknown_scope",
            prefix: "missing",
        }])
        .unwrap();
    assert_eq!(
        table_names(),
        before,
        "purging a scope that never existed must not create tables"
    );

    let before_empty = table_names();
    manager.purge_scopes(&[]).unwrap();
    assert_eq!(
        table_names(),
        before_empty,
        "empty purge scope lists must not touch the schema"
    );
}
