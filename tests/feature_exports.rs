#[cfg(feature = "export-sqlite")]
#[test]
fn export_sqlite_exposes_the_driver() {
    let _ = std::any::type_name::<ave_actors::rusqlite::Connection>();
}

#[cfg(feature = "export-rocksdb")]
#[test]
fn export_rocksdb_exposes_the_driver() {
    let _ = std::any::type_name::<ave_actors::rocksdb::DB>();
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_exposes_backend_and_persistence_api() {
    let _ = std::any::type_name::<ave_actors::SqliteManager>();
    let _ = std::any::type_name::<ave_actors::SqliteCollection>();
}

#[cfg(feature = "rocksdb")]
#[test]
fn rocksdb_exposes_backend_and_persistence_api() {
    let _ = std::any::type_name::<ave_actors::RocksDbManager>();
    let _ = std::any::type_name::<ave_actors::RocksDbStore>();
}

#[cfg(not(any(
    feature = "sqlite",
    feature = "rocksdb",
    feature = "export-sqlite",
    feature = "export-rocksdb",
    feature = "prometheus"
)))]
#[test]
fn actor_only_dependency_tree_excludes_persistence() {
    use std::process::Command;

    let cargo = std::env::var_os("CARGO")
        .unwrap_or_else(|| std::ffi::OsString::from("cargo"));
    let output = Command::new(cargo)
        .args([
            "tree",
            "--locked",
            "-p",
            "ave-actors",
            "--no-default-features",
            "-e",
            "normal",
            "--prefix",
            "none",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo tree should run");
    let tree = String::from_utf8(output.stdout)
        .expect("cargo tree output should be UTF-8");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(output.status.success(), "cargo tree failed: {stderr}");
    assert!(tree.contains("ave-actors v"));
    assert!(tree.contains("ave-actors-actor v"));
    for forbidden in [
        "ave-actors-store v",
        "ave-actors-sqlite v",
        "ave-actors-rocksdb v",
        "borsh v",
        "chacha20poly1305 v",
        "rusqlite v",
        "rocksdb v",
    ] {
        assert!(
            !tree.contains(forbidden),
            "actor-only tree unexpectedly contains {forbidden}:\n{tree}"
        );
    }
}

#[cfg(any(feature = "sqlite", feature = "rocksdb"))]
mod persistent_consumers {
    use std::fmt;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use ave_actors::{
        Actor, ActorContext, ActorError, ActorPath, DbManager, Durability,
        Handler, Message, PersistentActor, Response, TestSystem,
    };

    #[derive(Clone, Copy)]
    enum ConsumerMessage {
        Persist,
        Get,
    }

    impl Message for ConsumerMessage {}

    #[derive(Debug, PartialEq, Eq)]
    struct ConsumerResponse(u64);

    impl Response for ConsumerResponse {}

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new(backend: &str) -> Self {
            static NEXT_ID: AtomicU64 = AtomicU64::new(0);

            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "ave-actors-{backend}-consumer-{}-{id}",
                std::process::id()
            ));
            if path.exists() {
                std::fs::remove_dir_all(&path)
                    .expect("stale test directory should be removable");
            }
            std::fs::create_dir_all(&path)
                .expect("test directory should be created");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    macro_rules! persistent_consumer {
        ($actor:ident, $manager:ty) => {
            struct $actor {
                state: Arc<u64>,
                manager: $manager,
            }

            impl fmt::Debug for $actor {
                fn fmt(
                    &self,
                    formatter: &mut fmt::Formatter<'_>,
                ) -> fmt::Result {
                    formatter
                        .debug_struct(stringify!($actor))
                        .field("state", &self.state)
                        .finish_non_exhaustive()
                }
            }

            #[async_trait]
            impl Actor for $actor {
                type Message = ConsumerMessage;
                type Response = ConsumerResponse;
                type Event = ();
                type SinkEvent = ();
                type ChildError = ActorError;
                type ChildFault = ActorError;

                fn get_span(
                    _id: &str,
                    _parent: Option<tracing::Span>,
                ) -> tracing::Span {
                    tracing::Span::current()
                }

                async fn pre_start(
                    &mut self,
                    ctx: &mut ActorContext<Self>,
                ) -> Result<(), ActorError> {
                    self.start_store(
                        "store",
                        None,
                        ctx,
                        self.manager.clone(),
                        None,
                    )
                    .await
                }
            }

            #[async_trait]
            impl PersistentActor for $actor {
                type InitParams = $manager;
                type State = u64;

                fn create_initial(manager: $manager) -> Self {
                    Self {
                        state: Arc::new(0),
                        manager,
                    }
                }

                fn snapshot_every() -> Option<u64> {
                    Some(2)
                }

                fn apply(
                    state: Arc<u64>,
                    _event: &(),
                ) -> Result<Arc<u64>, ActorError> {
                    state.checked_add(1).map(Arc::new).ok_or_else(|| {
                        ActorError::Functional {
                            description: "consumer counter overflow".to_owned(),
                        }
                    })
                }

                fn state(&self) -> Arc<u64> {
                    Arc::clone(&self.state)
                }

                fn set_state(&mut self, state: Arc<u64>) {
                    self.state = state;
                }
            }

            #[async_trait]
            impl Handler<Self> for $actor {
                async fn handle_message(
                    &mut self,
                    _sender: ActorPath,
                    message: ConsumerMessage,
                    ctx: &mut ActorContext<Self>,
                ) -> Result<ConsumerResponse, ActorError> {
                    if matches!(message, ConsumerMessage::Persist) {
                        self.persist((), ctx).await?;
                    }
                    Ok(ConsumerResponse(*self.state))
                }
            }
        };
    }

    macro_rules! persistent_consumer_test {
        ($test:ident, $actor:ident, $manager:ty) => {
            #[tokio::test]
            async fn $test() {
                let directory = TestDirectory::new(stringify!($actor));
                let harness = TestSystem::start();
                let system = harness.system();
                let manager = <$manager>::new(
                    directory.path(),
                    Durability::Relaxed,
                    None,
                )
                .expect("first manager should open");

                let actor = system
                    .create_root_actor(
                        "persistent-consumer",
                        <$actor as PersistentActor>::initial(manager.clone()),
                    )
                    .await
                    .expect("first persistent consumer should start");
                assert_eq!(
                    actor
                        .ask(ConsumerMessage::Persist)
                        .await
                        .expect("persist should succeed"),
                    ConsumerResponse(1)
                );
                assert_eq!(
                    actor
                        .ask(ConsumerMessage::Persist)
                        .await
                        .expect("persist should succeed"),
                    ConsumerResponse(2)
                );
                actor.ask_stop().await.expect("first consumer should stop");
                DbManager::stop(manager).expect("first manager should stop");

                let manager = <$manager>::new(
                    directory.path(),
                    Durability::Relaxed,
                    None,
                )
                .expect("manager should reopen the persisted database");
                let actor = system
                    .create_root_actor(
                        "persistent-consumer",
                        <$actor as PersistentActor>::initial(manager.clone()),
                    )
                    .await
                    .expect("persisted consumer should recover");
                assert_eq!(
                    actor
                        .ask(ConsumerMessage::Get)
                        .await
                        .expect("recovered state should be readable"),
                    ConsumerResponse(2)
                );
                assert_eq!(
                    actor
                        .ask(ConsumerMessage::Persist)
                        .await
                        .expect("persist should succeed"),
                    ConsumerResponse(3)
                );
                actor
                    .ask_stop()
                    .await
                    .expect("recovered consumer should stop");
                DbManager::stop(manager).expect("second manager should stop");
                harness.shutdown().await;
            }
        };
    }

    #[cfg(feature = "sqlite")]
    persistent_consumer!(SqliteConsumer, ave_actors::SqliteManager);
    #[cfg(feature = "sqlite")]
    persistent_consumer_test!(
        sqlite_root_consumer_recovers_after_manager_reopen,
        SqliteConsumer,
        ave_actors::SqliteManager
    );

    #[cfg(feature = "rocksdb")]
    persistent_consumer!(RocksDbConsumer, ave_actors::RocksDbManager);
    #[cfg(feature = "rocksdb")]
    persistent_consumer_test!(
        rocksdb_root_consumer_recovers_after_manager_reopen,
        RocksDbConsumer,
        ave_actors::RocksDbManager
    );
}
