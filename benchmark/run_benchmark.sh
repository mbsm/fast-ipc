#!/bin/bash
set -e

TOPIC="${1:-bench}"
DURATION="${2:-10}"
SUBS="${3:-1}"
TRANSPORT="${4:-shm}"

if [ ! -f "./benchmark" ]; then
    echo "Error: ./benchmark not found. Run 'make' first."
    exit 1
fi

# Clean stale shared memory
rm -f /dev/shm/fast_ipc."$TOPIC" /tmp/fast_ipc."$TOPIC".lock
rm -f /dev/shm/fast_ipc_futex."$TOPIC" /tmp/fast_ipc_futex."$TOPIC".lock

PIDS=()
cleanup() {
    echo ""
    echo "Shutting down..."
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null
    rm -f /dev/shm/fast_ipc."$TOPIC" /tmp/fast_ipc."$TOPIC".lock
    rm -f /dev/shm/fast_ipc_futex."$TOPIC" /tmp/fast_ipc_futex."$TOPIC".lock
    echo "Done."
}
trap cleanup SIGINT SIGTERM EXIT

echo "=========================================="
echo "FastIPC Benchmark"
echo "  Topic:       $TOPIC"
echo "  Duration:    $DURATION s"
echo "  Transport:   $TRANSPORT"
echo "  Subscribers: $SUBS"
echo "=========================================="
echo ""

# Start publisher
echo "Starting publisher..."
./benchmark pub "$TOPIC" "$DURATION" "$TRANSPORT" &
PIDS+=($!)

sleep 0.2

# Start subscribers
for i in $(seq 1 "$SUBS"); do
    echo "Starting subscriber $i..."
    ./benchmark sub "$TOPIC" "$DURATION" "$TRANSPORT" &
    PIDS+=($!)
done

echo ""
echo "Running... (Ctrl+C to stop)"
echo "=========================================="

wait

echo ""
echo "=========================================="
echo "Benchmark Complete"
echo "=========================================="
