# FastIPC — Shared-Memory Transport Specification (`ShmTransport`)

**Version:** 1.0  
**Date:** 2026-02-12  
**Status:** Final — ready for implementation

**Related documents:**
- [SPEC.md](SPEC.md) — Core IPC Specification
- [SPEC_TRANSPORT.md](SPEC_TRANSPORT.md) — Transport Abstraction

---

## 1. Overview

`ShmTransport` is the default (and only v1) transport. It delivers messages between processes on the same POSIX host using shared memory ring buffers, protected by a process-shared mutex.

Each topic maps to one POSIX shared-memory object at `/fast_ipc.<topic_name>`.

---

## 2. Memory Layout

### 2.1 Region Structure

```
┌─────────────────────────────────────────┐  offset 0
│              ControlHeader (64 B)       │
├─────────────────────────────────────────┤  offset 64
│          Slot[0]  (SlotSize bytes)      │
├─────────────────────────────────────────┤
│          Slot[1]                        │
├─────────────────────────────────────────┤
│          ...                            │
├─────────────────────────────────────────┤
│          Slot[RingSize - 1]             │
└─────────────────────────────────────────┘
```

**Total size:** `sizeof(ControlHeader) + RingSize * SlotSize`

### 2.2 ControlHeader

The header is placed at offset 0 and contains all metadata plus the process-shared mutex.

| Field | Type | Description |
|-------|------|-------------|
| `magic` | `uint64_t` | Magic number `0xFA571DC00000001`. Written last during init (acts as ready flag). |
| `version` | `uint32_t` | Protocol version (currently `1`). |
| `ring_size` | `uint32_t` | Number of slots (must be power of two). |
| `slot_size` | `uint32_t` | Byte size of each slot (`Msg::kPayloadSize`). |
| `msg_hash` | `uint32_t` | `Msg::kMsgHash` — schema identity. Subscribers validate this on attach. |
| `publisher_pid` | `int32_t` | PID of the publisher process. `0` means unclaimed. |
| `write_pos` | `uint64_t` | Monotonically increasing write counter. Slot index = `write_pos & (ring_size - 1)`. |
| `mtx` | `pthread_mutex_t` | Process-shared mutex protecting `write_pos` and slot writes/reads. |
| `cond` | `pthread_cond_t` | Process-shared condition variable. Publisher broadcasts after each write to wake blocking subscribers. |

**Notes:**
- Both `mtx` and `cond` are initialized with `PTHREAD_PROCESS_SHARED` attribute.
- `mtx` additionally uses `PTHREAD_MUTEX_ROBUST` for crash recovery (`EOWNERDEAD` → `pthread_mutex_consistent()`).
- The header size varies by platform (`pthread_mutex_t` ≈ 40B, `pthread_cond_t` ≈ 48B on Linux). The ring data starts at `sizeof(ControlHeader)`, naturally aligned.

### 2.3 Slot Layout

Each slot is a flat byte array of exactly `Msg::kPayloadSize` bytes, holding the canonical (big-endian) encoded payload produced by `Msg::encode()`.

No per-slot header or sequence number is needed — the global `write_pos` combined with power-of-two masking is sufficient to determine slot freshness.

### 2.4 Naming Convention

- Shared-memory path: `/fast_ipc.<topic_name>`
- Lock file path: `/tmp/fast_ipc.<topic_name>.lock`
- Topic names must be non-empty, alphanumeric plus underscore/dot/hyphen, max 200 characters.

---

## 3. Synchronization

### 3.1 Mutex Model

All access to `write_pos` and slot data is protected by the process-shared `pthread_mutex_t` in the `ControlHeader`. This eliminates torn reads, simplifies reasoning about correctness, and allows straightforward future extension to multiple writers.

### 3.2 Publish Path

1. `pthread_mutex_lock(&header->mtx)` (with robust recovery).
2. Encode message into `slot[write_pos & mask]`.
3. Increment `write_pos`.
4. `pthread_cond_broadcast(&header->cond)` — wake all waiting subscribers.
5. `pthread_mutex_unlock(&header->mtx)`.

### 3.3 Read Path (Non-blocking)

1. `pthread_mutex_lock(&header->mtx)`.
2. Read `write_pos`.
3. For each slot from `read_pos` to `write_pos - 1`: memcpy slot data to local buffer.
4. `pthread_mutex_unlock(&header->mtx)`.
5. Decode and dispatch callbacks (outside the lock).

### 3.4 Read Path (Blocking / With Timeout)

1. Check all topics (non-blocking pass). If any have data → dispatch and return.
2. If no data: block on the internal wakeup pipe via `poll()` syscall (with `timeout_ms` or infinite).
3. When woken: re-check all topics and dispatch.
4. Return number of messages dispatched.

See [SPEC_TRANSPORT.md §3.3](SPEC_TRANSPORT.md#33-multi-topic-wakeup) for the multi-topic wakeup mechanism.

### 3.5 Robust Mutex Recovery

If a process dies while holding the mutex, the next `pthread_mutex_lock()` returns `EOWNERDEAD`. The caller then:
1. Calls `pthread_mutex_consistent(&header->mtx)` to mark the mutex as recovered.
2. Proceeds normally (the ring data is still valid — a partial write by the dead process is at most one slot, which will be overwritten).
3. Unlocks the mutex.

> **Future optimization:** Replace the mutex with lock-free atomics (release/acquire on `write_pos`) if benchmarks show the mutex is a bottleneck. The shared-memory layout is designed to support either approach.

---

## 4. Ring Buffer Semantics

### 4.1 Single Writer

- Only one publisher per topic (enforced by checking `publisher_pid` under the mutex on attach).
- Future work: allow multiple publishers by using the mutex to serialize writes (no design change needed — the mutex already serializes).

### 4.2 Multiple Readers

- Each subscriber maintains a local `read_pos` (not in shared memory).
- On `poll()`, under the mutex, the subscriber reads `write_pos` and copies any new slots to a local buffer, then releases the lock before decoding/dispatching.
- If `write_pos - read_pos > ring_size`, the reader has been lapped:
  - Lost count incremented by `(write_pos - read_pos) - ring_size`.
  - `read_pos` fast-forwarded to `write_pos - ring_size`.

---

## 5. Lifecycle & Cleanup

### 5.1 Attach (publish or subscribe)

1. **Acquire lock file:** `open("/tmp/fast_ipc.<topic>.lock", O_CREAT | O_RDWR, 0660)` → `flock(fd, LOCK_SH)`. This shared lock is held for the lifetime of the attachment. The kernel auto-releases it if the process crashes.
2. **Open or create shm:**
   - `shm_open(O_CREAT | O_EXCL)` — if succeeds, caller is the **creator**:
     - `ftruncate()` to full size.
     - `mmap()` read/write.
     - Initialize `ControlHeader` (zero ring, set version/ring_size/slot_size/msg_hash).
     - Initialize `pthread_mutex_t` with `PTHREAD_PROCESS_SHARED` + `PTHREAD_MUTEX_ROBUST`.
     - Initialize `pthread_cond_t` with `PTHREAD_PROCESS_SHARED`.
     - Write `magic` last (signals "ready").
   - If `EEXIST`, `shm_open(O_RDWR)`:
     - `mmap()`.
     - Spin-wait on `magic` (with `sched_yield`) until initialized.
     - Validate `version`, `ring_size`, `slot_size`, `msg_hash`. Fail on mismatch.

### 5.2 Detach (destructor)

1. Lock the shm mutex.
2. If publisher: set `publisher_pid` to `0`.
3. Unlock the shm mutex.
4. `munmap()` the shared memory.
5. **Check if last participant:** Try `flock(lock_fd, LOCK_EX | LOCK_NB)`:
   - **Succeeds** → we are the last holder (all other shared locks have been released). Perform cleanup:
     - `shm_unlink("/fast_ipc.<topic>")` — remove the shared-memory object.
     - `unlink("/tmp/fast_ipc.<topic>.lock")` — remove the lock file.
     - `close(lock_fd)`.
   - **Fails** (`EWOULDBLOCK`) → other participants still hold shared locks. Just:
     - `close(lock_fd)` — this releases our shared lock.

### 5.3 Stale Publisher Detection

If a publisher process crashes, `publisher_pid` will still hold its PID. A new publisher can detect this (under the shm mutex) by checking `kill(pid, 0)`:
- If it returns `ESRCH` (no such process), the old publisher is dead — the new one sets `publisher_pid` to its own PID.
- The mutex itself may need robust recovery first (see §3.5).

### 5.4 Crash Safety

| Scenario | Behavior |
|----------|----------|
| Process crashes while attached | Kernel releases `flock()` automatically. Next detaching process can acquire `LOCK_EX` to check if it's the last. |
| All processes crash | All `flock()` locks released. Shm and lock file remain on disk (stale). Next `attach()` detects stale shm via `LOCK_EX | LOCK_NB` check before creating, and cleans up. |
| Process crashes mid-write (holding mutex) | Next `pthread_mutex_lock()` returns `EOWNERDEAD` → robust recovery (§3.5). |

**Stale shm cleanup on attach:** Before step 2 (shm_open), the attacher can optionally try `flock(LOCK_EX | LOCK_NB)` on the lock file. If it succeeds (no other holders), any existing shm is stale → `shm_unlink()` it, then release the exclusive lock and proceed with creation.

---

## 6. Topic Discovery

```cpp
std::vector<std::string> ShmTransport::topics()
```

- Scans `/dev/shm/` for files matching `fast_ipc.*`.
- Strips the `fast_ipc.` prefix from each filename to extract the topic name.
- No shared-memory mapping is performed — this is a read-only directory scan.

```cpp
std::optional<TopicInfo> ShmTransport::info(const std::string& topic)
```

- Opens and `mmap()`s the shared-memory object read-only.
- Reads `ControlHeader` fields to populate `TopicInfo`.
- Checks publisher liveness via `kill(publisher_pid, 0)`.
- `munmap()`s and returns. No persistent mapping is held.

---

## 7. Resolved Decisions

| # | Question | Decision | Rationale |
|---|----------|----------|-----------|
| 1 | Synchronization approach? | **`pthread_mutex`** (process-shared, robust) | Correctness first. Eliminates torn reads. Lock-free optimization can be added later if benchmarks warrant it. |
| 2 | Lifecycle / cleanup? | **`flock()`** — no in-shm ref-count | Crash-safe: kernel auto-releases locks on process death. Last participant cleans up via `LOCK_EX` check. |

---

## 8. Future Work

- **Lock-free optimization:** Replace `pthread_mutex` with `release`/`acquire` atomics on `write_pos` if mutex overhead is a bottleneck.
- **Multiple publishers:** Remove `publisher_pid` enforcement; mutex already serializes concurrent writes.
- **eventfd optimization (Linux):** Replace `pipe()` wakeup with `eventfd()` for lower overhead on Linux.

---

## 9. Benchmark Message Definition

```umsg
// benchmark/messages.umsg
struct BenchmarkMessage {
    uint64_t seq;
    uint64_t timestamp_ns;
    uint8_t  payload[1008];
};
```

Total `kPayloadSize`: `8 + 8 + 1008 = 1024 bytes`.
