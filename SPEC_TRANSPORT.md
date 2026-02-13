# FastIPC — Transport Abstraction Specification

**Version:** 1.0  
**Date:** 2026-02-12  
**Status:** Final — ready for implementation

**Related documents:**
- [SPEC.md](SPEC.md) — Core IPC Specification
- [SPEC_SHM_TRANSPORT.md](SPEC_SHM_TRANSPORT.md) — Shared-Memory Transport

---

## 1. Transport Interface

The `Transport` interface decouples the `IPC` class from any specific delivery mechanism. Each transport implements the following virtual interface:

```cpp
namespace FastIPC {

struct Transport {
    virtual ~Transport() = default;

    // Open a topic for publishing. Called once per topic on first publish().
    virtual bool openPublisher(const std::string& topic, uint32_t msg_hash,
                               uint32_t slot_size, uint32_t ring_size) = 0;

    // Open a topic for subscribing. Called once per topic on first subscribe().
    virtual bool openSubscriber(const std::string& topic, uint32_t msg_hash,
                                uint32_t slot_size, uint32_t ring_size) = 0;

    // Write an encoded payload to a topic. Returns true on success.
    virtual bool write(const std::string& topic, const uint8_t* data, size_t len) = 0;

    // Read next encoded payload from a topic into buf (non-blocking).
    // Returns bytes read, 0 if no new data.
    // Sets lost to the number of messages missed since last read.
    virtual size_t read(const std::string& topic, uint8_t* buf, size_t capacity,
                        uint64_t& lost) = 0;

    // Return a file descriptor that becomes readable when new data arrives on topic.
    // Used by poll() for blocking. Return -1 if not supported (poll will busy-wait).
    virtual int waitableFd(const std::string& topic) = 0;

    // Close a topic (release resources). Called on detach/destructor.
    virtual void close(const std::string& topic) = 0;

    // Introspection: return topic info, or nullopt if topic doesn't exist.
    virtual std::optional<TopicInfo> info(const std::string& topic) = 0;

    // Discovery: list all active topics visible to this transport.
    virtual std::vector<std::string> topics() = 0;
};

} // namespace FastIPC
```

---

## 2. Provider Factory

The `IPC` constructor parses the provider string and creates the matching `Transport`:

```cpp
namespace FastIPC {

// Parse provider string and return the appropriate transport.
// Throws std::invalid_argument on unrecognized scheme.
std::unique_ptr<Transport> createTransport(const std::string& provider);

} // namespace FastIPC
```

**Parsing rules:**
1. Extract scheme as everything before `://` (or the entire string if no `://` present).
2. Parse host, port, and query parameters from the rest.
3. Look up scheme in a registry and construct the transport with parsed parameters.

For v1, only `"shm"` is recognized. Unknown schemes throw `std::invalid_argument`.

---

## 3. Contract

### 3.1 Topic Isolation

Topics are **per-transport** (isolated). A topic `"state"` on `ShmTransport` and `"state"` on `UdpMulticastTransport` are independent channels. Bridging is explicit (user code subscribes on one transport and publishes on another).

### 3.2 Method Semantics

- `openPublisher()` / `openSubscriber()` are called once per topic and must be idempotent if called again.
- `write()` is called on the publish hot path — it should be as fast as possible.
- `read()` is non-blocking. The transport tracks per-topic read position internally.
- `waitableFd()` returns an fd compatible with `poll()`/`select()`. The mechanism is transport-specific:
  - For `ShmTransport`: the read-end of a pipe signaled by a condvar waiter thread.
  - For `UdpMulticastTransport`: the UDP socket fd directly.
- `close()` releases all resources for a topic. The transport must handle cleanup (e.g., `shm_unlink` if last participant).
- The `IPC` class never touches transport internals — it only calls these methods.

### 3.3 Multi-Topic Wakeup

When subscribing to multiple topics, `poll()` must be able to block until **any** topic has new data. Since POSIX has no `pthread_cond_wait_any()`, the `IPC` class uses a `pipe()` as an event aggregator:

1. On `IPC` construction: create an internal `pipe(wakeup_fd)`.
2. On each `subscribe()`: spawn a lightweight **waiter thread** per topic that loops:
   ```
   lock(topic.mtx)
   while (write_pos == last_seen_pos):
       pthread_cond_wait(&topic.cond, &topic.mtx)
   unlock(topic.mtx)
   write(wakeup_fd[1], 1 byte)   // signal the main poll
   ```
3. `poll(timeout_ms)` does:
   ```
   poll(wakeup_fd[0], timeout_ms)  // blocks on the read end of the pipe
   drain(wakeup_fd[0])             // consume all pending wakeup bytes
   // then non-blocking check + dispatch on all topics
   ```

**Single-topic optimization:** When only one topic is subscribed, `poll()` can skip the pipe and use `waitableFd()` directly or call `pthread_cond_timedwait()` on that topic's condvar (no waiter thread needed).

**Thread ownership:**
- Waiter threads are internal and invisible to the user.
- They are joined in the `IPC` destructor.
- They hold the transport's synchronization primitives only briefly.

---

## 4. Provided Transports

| Scheme | Class | Status | Description |
|--------|-------|--------|-------------|
| `shm` | `ShmTransport` | **v1** | Shared-memory ring buffer with `pthread_mutex` + `flock()` lifecycle. See [SPEC_SHM_TRANSPORT.md](SPEC_SHM_TRANSPORT.md). |
| `udpm` | `UdpMulticastTransport` | Future | UDP multicast. `waitableFd()` returns the socket fd. |
| `tcpm` | `TcpTransport` | Future | TCP point-to-point or fan-out. |

---

## 5. Resolved Decisions

| # | Question | Decision | Rationale |
|---|----------|----------|-----------|
| 1 | Transport abstraction? | **Yes** — virtual `Transport` interface, `ShmTransport` for v1 | ~50 lines overhead, one virtual call per publish/read (negligible vs mutex cost). Keeps door open for UDP, TCP, etc. |
| 2 | Topics: global or per-transport? | **Per-transport** (isolated) | Simpler, predictable. Bridging is explicit via user code. Matches ROS2/ZeroMQ model. |
| 3 | Constructor syntax? | **Provider string** (`"shm"`, `"udpm://..."`) | URL-style, extensible, LCM-inspired. Factory parses scheme and instantiates transport. |

---

## 6. Future Work

- **UDP multicast transport:** Implement `UdpMulticastTransport` for network delivery with the same API.
- **TCP transport:** Point-to-point or fan-out transport for reliable network delivery.
- **eventfd optimization (Linux):** Replace `pipe()` wakeup with `eventfd()` for lower overhead on Linux.
