# Rust MapReduce Framework (MIT 6.5840)

Map Reduce was an algorithm first designed by Google in 2004. Since then, it has been used everywhere. The main idea is to perform any huge operation on tons of data using distributed systems concept.

This is a complete, distributed MapReduce framework built in Rust, mirroring the functionality taught in MIT 6.5840 (formerly 6.824). It consists of a centralized Master (Coordinator) and multiple concurrent Workers communicating over gRPC.

## 🚀 Getting Started

To spin up a local cluster with a master and multiple workers automatically:
```bash
# This cleans up old output, starts the master, and spins up 3 workers
./run_cluster.sh
```

By default, the worker runs the `wc` (WordCount) app. You can pass the app name to the worker to run different MapReduce jobs:
```bash
cargo run --bin worker wc
# cargo run --bin worker grep
# cargo run --bin worker indexer
```

---

## 🧠 Distributed Systems Logic Implemented

This framework is built to handle failure, ensure consistency, and scale out horizontally. Here are the core distributed systems algorithms implemented:

### 1. The Phase Barrier
MapReduce requires a strict synchronization barrier between the Map and Reduce phases. 
* The Master assigns Map tasks to idle workers. 
* Reduce tasks are **strictly withheld** until 100% of the Map tasks are reported as `Completed`. 
* Once the barrier is crossed, the Master transitions state and begins scheduling Reduce tasks.

### 2. Speculative Execution (Straggler Mitigation)
In distributed systems, workers don't just crash—they get slow (due to hardware degradation, network latency, etc.). 
* The Master tracks the `SystemTime` of when a task was assigned. 
* If a worker is taking significantly longer than expected (e.g., > 15 seconds) to complete a task, the Master **speculatively re-assigns** a duplicate of that exact task to another idle worker.
* Whichever worker finishes the task first "wins". The Master records the first completion idempotently and safely ignores the late straggler's response.

### 3. M/R Bipartite Data Partitioning
To allow parallel processing during the Reduce phase, Map output must be partitioned.
* **Map Phase:** When a worker runs Map task `i`, it hashes every output key and takes it modulo `R` (where `R=10`). It writes the KV pairs into 10 distinct intermediate files (`mr-uuid-0`, `mr-uuid-1`, ... `mr-uuid-9`).
* **Reduce Phase:** The Master generates `R` distinct Reduce tasks. When a worker receives Reduce task `j`, it reads bucket `j` from *every single Map task's output*, sorting and merging them before passing them to the user's `reduce()` function.

### 4. Pull-Based Work Stealing
Instead of the Master "pushing" tasks to workers (which requires knowing worker IP addresses and statuses), the architecture uses a **Pull model** (Work Stealing). 
* Workers independently ping the Master over gRPC requesting tasks. 
* This naturally provides **Load Balancing**: fast workers ask for more tasks, while slow workers process fewer tasks without bottlenecking the system.

### 5. Graceful Cluster Shutdown
The Master actively monitors the `MapReduceQueue` and `ReduceQueue`. The moment all Reduce tasks reach the `Completed` state, the Master triggers a graceful shutdown of the Tonic gRPC server via a oneshot channel. The `run_cluster.sh` script detects the Master's exit and cleanly terminates all running worker processes to prevent zombie processes.
