#!/bin/bash

# Exit if any command fails
set -e

# Number of workers to spawn
WORKERS=${1:-3}

echo "Building project..."
cargo build

echo "Cleaning up output files..."
rm -f mr-* mr-out-*

echo "Starting Master..."
# Start the master in the background
cargo run --bin master "../examples/pg-*.txt" &
MASTER_PID=$!

# Wait a second to ensure master is up and Unix socket is created
sleep 1

echo "Starting $WORKERS Workers..."
for i in $(seq 1 $WORKERS); do
    cargo run --bin worker &
    WORKER_PIDS[$i]=$!
done

echo "Cluster is running. Waiting for master to finish..."

# Wait specifically for the master process to exit (graceful shutdown)
wait $MASTER_PID

echo "Master has finished. Shutting down workers..."
# Kill all workers
for pid in "${WORKER_PIDS[@]}"; do
    kill $pid 2>/dev/null
done

echo "Done!"
