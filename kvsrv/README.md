# Resilient & Linearizable Key/Value Server (MIT 6.5840 Lab 2)

This is a complete, high-performance Key/Value server and client library built in Rust, implementing the specifications of MIT 6.5840 (6.824) Lab 2 (`lab-kvsrv1.html`). 

It guarantees **at-most-once** execution semantics for updates and ensures **linearizability** across multiple concurrent clients, even when operating over unreliable networks that can delay, reorder, or drop RPC requests and replies.

---

## 🚀 Getting Started

The project is structured with a clean separation between the core logic library (`src/lib.rs`) and thin binary entry points for running the server and client CLI.

### 1. Build the Workspace
To build the project and ensure all protocol buffers compile correctly:
```bash
cargo build -p kvsrv
```

### 2. Run the Server
Start the key/value server. It will clean up any old sockets and listen for incoming connections on a Unix Domain Socket at `/tmp/kvsrv.sock`:
```bash
cargo run --bin server -p kvsrv
```

### 3. Run Client Operations
In a separate terminal, use the client binary to read and update keys. The arguments are passed as `operation key,value` pairs:

* **Create a Key** (sends `Put` with version `0`):
  ```bash
  cargo run --bin client -p kvsrv put key1,hello
  ```
* **Get a Key**:
  ```bash
  cargo run --bin client -p kvsrv get key1,dummy
  ```
* **Update a Key** (reads the latest version and performs a conditioned `Put`):
  ```bash
  cargo run --bin client -p kvsrv put key1,world
  ```

---

## 🧪 Running Automated Tests

To run the robust integration test suite validating sequential, concurrent, and network crash recovery scenarios:
```bash
cargo test -p kvsrv
```

The test suite validates:
1. **`test_basic_get_put`**: Checks correct key creation, matching version updates, and mismatched stale updates.
2. **`test_concurrent_puts_conflict`**: Tests race conditions where multiple clients attempt to write to the same version of a key concurrently, ensuring exactly one succeeds.
3. **`test_clerk_retry_recovery`**: Simulates the client attempting to connect before the server starts. Verifies that it blocks, retries automatically, and succeeds once the server boots.
4. **`test_clerk_err_maybe_on_crash`**: Simulates a server crash and connection loss. Verifies that a retry reaching a version-incremented server safely yields a `Maybe` error to the application.
5. **`test_clerk_concurrent_increments`**: Runs concurrent client tasks performing atomic increments on a shared key using a lock-free Compare-And-Swap (CAS) transaction loop, proving linearizability.

---

## 🧠 Distributed Systems Logic Implemented

Implementing a reliable database over an unreliable network requires strict semantics:

### 1. Versioned Concurrency Control (Compare-And-Swap)
Rather than simple blind writes, the server associates a `(value, version)` tuple with every key:
* A `Put(key, value, version)` is only applied if the client's supplied `version` matches the server's current version for that key. On success, the server increments the version.
* Creating a new key is done by sending `version = 0` (resulting stored version becomes `1`).
* Stale or concurrent updates with mismatching versions are rejected with `rpc.ErrVersion` (mapped to gRPC `InvalidArgument`).

### 2. Retransmission Tracking and `ErrMaybe` Semantics
When an RPC request or reply is dropped, the client only observes a timeout or connection failure. If the first request actually reached the server, succeeded, but the reply was dropped, a client retry will arrive with the stale version and be rejected by the server as a version mismatch.
* The **`Clerk`** tracks whether it is performing an **initial** call or a **retransmitted** call.
* If a `Put` fails with `VersionMismatch` on an **initial** call, it is returned to the caller immediately since it definitely did not execute.
* If it fails with `VersionMismatch` on a **retransmitted** call, the `Clerk` returns `ClerkError::Maybe` (equivalent to `rpc.ErrMaybe`). This signifies that the operation may have completed during a prior attempt, leaving it up to the application's transaction logic to resolve.

### 3. Indefinite Client-Side Retry Loop
To recover from network delays or drops, the client-side `Clerk` encapsulates a robust retry loop. It automatically re-establishes UDS connections, performs linear backoff, and keeps retrying indefinitely on transport failures until it receives a valid response from the server.

### 4. Lock-Free CAS Transactions on Top of Versioned Puts
Because the database implements versioned `Put` constraints, clients can coordinate and perform atomic read-modify-write transactions without server-side locking. Clients execute a Compare-And-Swap loop:
1. `Get` the current value and version of a key.
2. Calculate the next value.
3. Attempt to `Put` with the retrieved version.
4. If a `VersionMismatch` or `Maybe` error is returned, loop back to Step 1 and retry.

This ensures safe concurrent increments and ZooKeeper-style distributed locks.

### 5. Zero-Memory-Leak Server State
Traditional at-most-once servers track every client session and past RPC response in memory to deduplicate requests. In this version-based design, duplicate detection is achieved implicitly via the key's version number. The server remains simple, stateless regarding client sessions, and has an $O(\text{keys})$ memory footprint with zero leak potential.
