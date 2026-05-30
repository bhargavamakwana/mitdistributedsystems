use std::fs;
use std::sync::Once;
use std::time::Duration;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use kvsrv::generated::kvsrv::clerk_server::{ClerkServer, Clerk as ServerClerk};
use kvsrv::generated::kvsrv::{Entry, MetaValue};
use kvsrv::server::KeyValueServer;
use kvsrv::client::{client_provider, Clerk, ClerkError};

static INIT: Once = Once::new();

fn setup_logging() {
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
            )
            .init();
    });
}

struct TestServer {
    socket_path: String,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl TestServer {
    async fn start() -> Self {
        let unique_id = uuid::Uuid::new_v4().to_string();
        let socket_path = format!("/tmp/kvsrv_test_{}.sock", unique_id);
        let _ = fs::remove_file(&socket_path);

        let key_value_server = KeyValueServer::new();
        let server = ClerkServer::new(key_value_server);

        let incoming = UnixListener::bind(&socket_path).unwrap();
        let incoming_stream = UnixListenerStream::new(incoming);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            Server::builder()
                .add_service(server)
                .serve_with_incoming_shutdown(incoming_stream, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });

        // Wait a moment for server to start listening
        tokio::time::sleep(Duration::from_millis(50)).await;

        Self {
            socket_path,
            shutdown_tx: Some(shutdown_tx),
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = fs::remove_file(&self.socket_path);
    }
}

#[tokio::test]
async fn test_basic_get_put() {
    setup_logging();
    tracing::info!(">>> STARTING: test_basic_get_put <<<");

    tracing::info!("Spinning up test server...");
    let server = TestServer::start().await;
    
    tracing::info!("Creating Clerk client provider on socket: {}", server.socket_path);
    let mut client = client_provider(&server.socket_path).await.unwrap();

    // 1. Get non-existent key
    tracing::info!("Stage 1: Verifying GET on non-existent key returns NotFound...");
    let res = client.get(tonic::Request::new("key1".to_string())).await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::NotFound);
    tracing::info!("Stage 1: Passed.");

    // 2. Put with version > 0 on non-existent key (should fail)
    tracing::info!("Stage 2: Verifying PUT with version > 0 on non-existent key returns InvalidArgument...");
    let bad_entry = Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "value1".to_string(),
            version: "1".to_string(),
        }),
    };
    let res = client.put(tonic::Request::new(bad_entry)).await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);
    tracing::info!("Stage 2: Passed.");

    // 3. Put with version = 0 on non-existent key (should succeed, version becomes 1)
    tracing::info!("Stage 3: Verifying PUT with version = 0 (new key creation) succeeds...");
    let new_entry = Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "value1".to_string(),
            version: "0".to_string(),
        }),
    };
    let res = client.put(tonic::Request::new(new_entry)).await;
    assert!(res.is_ok());
    tracing::info!("Stage 3: Passed.");
    
    // 4. Get should now return version = 1 and value = "value1"
    tracing::info!("Stage 4: Verifying GET on newly created key returns version 1 and correct value...");
    let get_res = client.get(tonic::Request::new("key1".to_string())).await;
    assert!(get_res.is_ok());
    let meta = get_res.unwrap().into_inner();
    assert_eq!(meta.value, "value1");
    assert_eq!(meta.version, "1");
    tracing::info!("Stage 4: Passed. Got value='{}', version={}", meta.value, meta.version);

    // 5. Put with version = 1 (matching) should succeed, version becomes 2
    tracing::info!("Stage 5: Verifying PUT with matching version 1 succeeds and increments version...");
    let match_entry = Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "value2".to_string(),
            version: "1".to_string(),
        }),
    };
    let res = client.put(tonic::Request::new(match_entry)).await;
    assert!(res.is_ok());
    tracing::info!("Stage 5: Passed.");

    // 6. Get should return version = 2 and value = "value2"
    tracing::info!("Stage 6: Verifying GET on updated key returns version 2 and correct value...");
    let get_res = client.get(tonic::Request::new("key1".to_string())).await;
    assert!(get_res.is_ok());
    let meta = get_res.unwrap().into_inner();
    assert_eq!(meta.value, "value2");
    assert_eq!(meta.version, "2");
    tracing::info!("Stage 6: Passed. Got value='{}', version={}", meta.value, meta.version);

    // 7. Put with version = 1 (mismatch, server has version 2) should fail
    tracing::info!("Stage 7: Verifying PUT with mismatching/stale version 1 is rejected with InvalidArgument...");
    let mismatch_entry = Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "value3".to_string(),
            version: "1".to_string(),
        }),
    };
    let res = client.put(tonic::Request::new(mismatch_entry)).await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().code(), tonic::Code::InvalidArgument);
    tracing::info!("Stage 7: Passed.");

    tracing::info!(">>> FINISHED: test_basic_get_put (SUCCESS) <<<");
}

#[tokio::test]
async fn test_concurrent_puts_conflict() {
    setup_logging();
    tracing::info!(">>> STARTING: test_concurrent_puts_conflict <<<");

    tracing::info!("Spinning up test server...");
    let server = TestServer::start().await;
    
    // Create the key with version 0
    let mut client = client_provider(&server.socket_path).await.unwrap();
    tracing::info!("Creating initial key 'key1' with version 0...");
    let initial_entry = Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "initial".to_string(),
            version: "0".to_string(),
        }),
    };
    client.put(tonic::Request::new(initial_entry)).await.unwrap();

    // Now, spawn 5 concurrent tasks trying to update version "1" of "key1" to different values
    tracing::info!("Spawning 5 concurrent PUT tasks with matching version 1...");
    let mut handles = vec![];
    for i in 0..5 {
        let socket_path = server.socket_path.clone();
        let handle = tokio::spawn(async move {
            let mut client = client_provider(&socket_path).await.unwrap();
            let entry = Entry {
                key: "key1".to_string(),
                meta_value: Some(MetaValue {
                    value: format!("value_{}", i),
                    version: "1".to_string(),
                }),
            };
            tracing::debug!("Task {} sending PUT key1 with version 1...", i);
            let res = client.put(tonic::Request::new(entry)).await;
            tracing::debug!("Task {} completed with result: {:?}", i, res.is_ok());
            res
        });
        handles.push(handle);
    }

    tracing::info!("Waiting for all concurrent tasks to finish...");
    let mut success_count = 0;
    let mut failure_count = 0;

    for (i, handle) in handles.into_iter().enumerate() {
        let res = handle.await.unwrap();
        if res.is_ok() {
            success_count += 1;
            tracing::info!("Task {} reported SUCCESS.", i);
        } else {
            let err = res.unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            failure_count += 1;
            tracing::info!("Task {} reported expected FAILURE (version mismatch).", i);
        }
    }

    // Exactly one concurrent put should succeed, 4 should fail due to version mismatch
    tracing::info!("Verifying that exactly 1 task succeeded and 4 failed...");
    assert_eq!(success_count, 1);
    assert_eq!(failure_count, 4);

    // Get the final value; version should be "2" since the one successful update incremented it
    let get_res = client.get(tonic::Request::new("key1".to_string())).await.unwrap().into_inner();
    tracing::info!("Verifying final state: version should be 2. Got version={}, value='{}'", get_res.version, get_res.value);
    assert_eq!(get_res.version, "2");
    assert!(get_res.value.starts_with("value_"));

    tracing::info!(">>> FINISHED: test_concurrent_puts_conflict (SUCCESS) <<<");
}

#[tokio::test]
async fn test_clerk_retry_recovery() {
    setup_logging();
    tracing::info!(">>> STARTING: test_clerk_retry_recovery <<<");

    let unique_id = uuid::Uuid::new_v4().to_string();
    let socket_path = format!("/tmp/kvsrv_test_retry_{}.sock", unique_id);
    let _ = fs::remove_file(&socket_path);

    // Spawn a task that will call clerk.get. It should block retrying because the server is not up.
    tracing::info!("Spawning client task calling GET on inactive socket: {}", socket_path);
    let socket_path_clone = socket_path.clone();
    let client_handle = tokio::spawn(async move {
        let mut clerk = Clerk::new(&socket_path_clone);
        clerk.get("key1").await
    });

    // Wait 300ms, then start the server
    tracing::info!("Waiting 300ms before starting server to let client trigger connection retries...");
    tokio::time::sleep(Duration::from_millis(300)).await;

    tracing::info!("Initializing server and pre-populating key1 = val1, version = 1...");
    let key_value_server = KeyValueServer::new();
    key_value_server.put(tonic::Request::new(Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "val1".to_string(),
            version: "0".to_string(),
        }),
    })).await.unwrap();

    tracing::info!("Starting server on socket: {}", socket_path);
    let server = ClerkServer::new(key_value_server);
    let incoming = UnixListener::bind(&socket_path).unwrap();
    let incoming_stream = UnixListenerStream::new(incoming);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let server_handle = tokio::spawn(async move {
        Server::builder()
            .add_service(server)
            .serve_with_incoming_shutdown(incoming_stream, async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    // The client should now successfully connect, recover, and return the correct value!
    tracing::info!("Waiting for client task to recover and complete...");
    let client_res = client_handle.await.unwrap();
    assert!(client_res.is_ok());
    let meta = client_res.unwrap();
    tracing::info!("Client successfully recovered! Received value='{}', version={}", meta.value, meta.version);
    assert_eq!(meta.value, "val1");
    assert_eq!(meta.version, "1");

    // Clean up
    tracing::info!("Shutting down server and cleaning up...");
    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    let _ = fs::remove_file(&socket_path);

    tracing::info!(">>> FINISHED: test_clerk_retry_recovery (SUCCESS) <<<");
}

#[tokio::test]
async fn test_clerk_err_maybe_on_crash() {
    setup_logging();
    tracing::info!(">>> STARTING: test_clerk_err_maybe_on_crash <<<");

    let unique_id = uuid::Uuid::new_v4().to_string();
    let socket_path = format!("/tmp/kvsrv_test_maybe_{}.sock", unique_id);
    let _ = fs::remove_file(&socket_path);

    // 1. We do NOT start a server.
    // 2. Spawn a client task that will call clerk.put.
    // Since the server is not running, the first attempt will fail with a connection error,
    // which sets retransmitted = true.
    tracing::info!("Spawning client task calling PUT on inactive socket (forcing retransmission mode)...");
    let socket_path_clone = socket_path.clone();
    let client_handle = tokio::spawn(async move {
        let mut clerk = Clerk::new(&socket_path_clone);
        // Attempt to update key1 with version 1 (which will mismatch once the server is up)
        clerk.put("key1", "updated", "1").await
    });

    // 3. Wait 50ms, then start the server pre-loaded with version = 2 for "key1".
    tracing::info!("Waiting 50ms before starting server...");
    tokio::time::sleep(Duration::from_millis(50)).await;

    tracing::info!("Starting server pre-loaded with key1 version = 2 (simulating executed-then-crashed prior attempt)...");
    let kv = KeyValueServer::new();
    kv.put(tonic::Request::new(Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "updated".to_string(),
            version: "0".to_string(), // becomes 1
        }),
    })).await.unwrap();
    kv.put(tonic::Request::new(Entry {
        key: "key1".to_string(),
        meta_value: Some(MetaValue {
            value: "updated".to_string(),
            version: "1".to_string(), // becomes 2
        }),
    })).await.unwrap();

    let server = ClerkServer::new(kv);
    let incoming = UnixListener::bind(&socket_path).unwrap();
    let incoming_stream = UnixListenerStream::new(incoming);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let server_handle = tokio::spawn(async move {
        Server::builder()
            .add_service(server)
            .serve_with_incoming_shutdown(incoming_stream, async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    // 4. The client's retry will connect to the server, send the request with version 1,
    // get a VersionMismatch (InvalidArgument) error from the server.
    // Since it's a retransmitted request, Clerk must return Err(ClerkError::Maybe)!
    tracing::info!("Waiting for client task to execute against the newly started server...");
    let client_res = client_handle.await.unwrap();
    tracing::info!("Client returned result: {:?}", client_res);
    
    tracing::info!("Asserting that client correctly returned Err(Maybe)...");
    assert_eq!(client_res, Err(ClerkError::Maybe));

    // Clean up
    tracing::info!("Shutting down server and cleaning up...");
    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    let _ = fs::remove_file(&socket_path);

    tracing::info!(">>> FINISHED: test_clerk_err_maybe_on_crash (SUCCESS) <<<");
}

#[tokio::test]
async fn test_clerk_concurrent_increments() {
    setup_logging();
    tracing::info!(">>> STARTING: test_clerk_concurrent_increments <<<");

    tracing::info!("Spinning up test server...");
    let server = TestServer::start().await;
    
    // We will spawn 4 concurrent client tasks, each performing 10 CAS increments on the key "counter".
    // Total increments should be 40.
    tracing::info!("Spawning 4 concurrent CAS increment tasks (10 increments each)...");
    let mut handles = vec![];
    for i in 0..4 {
        let socket_path = server.socket_path.clone();
        let handle = tokio::spawn(async move {
            let mut clerk = Clerk::new(&socket_path);
            tracing::debug!("Task {} started.", i);
            for j in 0..10 {
                loop {
                    match clerk.get("counter").await {
                        Ok(meta) => {
                            let current_val: i32 = meta.value.parse().unwrap();
                            let next_val = (current_val + 1).to_string();
                            tracing::debug!("Task {} (iter {}): trying to increment from {} (version {}) to {}...", i, j, current_val, meta.version, next_val);
                            match clerk.put("counter", &next_val, &meta.version).await {
                                Ok(_) => {
                                    tracing::debug!("Task {} (iter {}): increment succeeded.", i, j);
                                    break;
                                }
                                Err(ClerkError::VersionMismatch) => {
                                    tracing::debug!("Task {} (iter {}): version mismatch, retrying...", i, j);
                                    continue;
                                }
                                Err(ClerkError::Maybe) => {
                                    tracing::debug!("Task {} (iter {}): Err(Maybe), retrying...", i, j);
                                    continue;
                                }
                                Err(e) => panic!("Unexpected error: {:?}", e),
                            }
                        }
                        Err(ClerkError::NoKey) => {
                            tracing::debug!("Task {} (iter {}): key counter not found, initializing to 1...", i, j);
                            match clerk.put("counter", "1", "0").await {
                                Ok(_) => {
                                    tracing::debug!("Task {} (iter {}): initialization succeeded.", i, j);
                                    break;
                                }
                                Err(ClerkError::VersionMismatch) | Err(ClerkError::Maybe) => {
                                    tracing::debug!("Task {} (iter {}): collision during initialization, retrying...", i, j);
                                    continue;
                                }
                                Err(e) => panic!("Unexpected error: {:?}", e),
                            }
                        }
                        Err(e) => panic!("Unexpected error: {:?}", e),
                    }
                }
            }
            tracing::info!("Task {} completed all 10 increments.", i);
        });
        handles.push(handle);
    }

    tracing::info!("Waiting for all tasks to complete...");
    for handle in handles {
        handle.await.unwrap();
    }

    // Verify the final count is exactly 40
    tracing::info!("Fetching final counter state from server...");
    let mut clerk = Clerk::new(&server.socket_path);
    let final_res = clerk.get("counter").await.unwrap();
    tracing::info!("Asserting final counter value and version are both 40...");
    tracing::info!("Final state: value='{}', version={}", final_res.value, final_res.version);
    assert_eq!(final_res.value, "40");
    assert_eq!(final_res.version, "40");

    tracing::info!(">>> FINISHED: test_clerk_concurrent_increments (SUCCESS) <<<");
}
