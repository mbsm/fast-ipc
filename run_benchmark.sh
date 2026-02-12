#!/bin/bash

# Default parameters
TOPIC="bench_topic"
DURATION=10
NUM_SUBSCRIBERS=1

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -t|--topic)
            TOPIC="$2"
            shift 2
            ;;
        -d|--duration)
            DURATION="$2"
            shift 2
            ;;
        -s|--subscribers)
            NUM_SUBSCRIBERS="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "Options:"
            echo "  -t, --topic TOPIC          Topic name (default: bench_topic)"
            echo "  -d, --duration SECONDS     Duration in seconds (default: 10)"
            echo "  -s, --subscribers COUNT    Number of subscribers (default: 1)"
            echo "  -h, --help                 Show this help message"
            echo ""
            echo "Example:"
            echo "  $0 -t my_topic -d 30 -s 3"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use -h or --help for usage information"
            exit 1
            ;;
    esac
done

# Check if benchmark binary exists
if [ ! -f "./benchmark" ]; then
    echo "Error: benchmark binary not found. Run 'make' first."
    exit 1
fi

# Clean up any existing shared memory
echo "Cleaning up shared memory..."
rm -f /dev/shm/${TOPIC}

# Array to store PIDs
declare -a PIDS=()

# Cleanup function
cleanup() {
    echo ""
    echo "Shutting down..."
    for pid in "${PIDS[@]}"; do
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null
        fi
    done
    wait
    rm -f /dev/shm/${TOPIC}
    echo "Cleanup complete."
}

# Set up signal handlers
trap cleanup SIGINT SIGTERM EXIT

echo "=========================================="
echo "FastIPC Benchmark Runner"
echo "=========================================="
echo "Topic:       $TOPIC"
echo "Duration:    $DURATION seconds"
echo "Subscribers: $NUM_SUBSCRIBERS"
echo "=========================================="
echo ""

# Start publisher in background
echo "Starting publisher..."
./benchmark pub "$TOPIC" "$DURATION" &
PUB_PID=$!
PIDS+=($PUB_PID)

# Small delay to ensure publisher creates shm
sleep 0.2

# Start subscribers
for i in $(seq 1 $NUM_SUBSCRIBERS); do
    echo "Starting subscriber $i..."
    ./benchmark sub "$TOPIC" "$DURATION" &
    PIDS+=($!)
done

echo ""
echo "Waiting for completion (all output will appear below)..."
echo "Press Ctrl+C to stop early."
echo ""
echo "=========================================="

# Wait for all processes to complete
wait

echo ""
echo "=========================================="
echo "Benchmark Complete"
echo "=========================================="