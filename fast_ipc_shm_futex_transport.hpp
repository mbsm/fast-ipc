#pragma once
// ============================================================================
// FastIPC — Shared-Memory Futex Transport (`ShmFutexTransport`)
// POSIX shm ring buffer, pthread_mutex (process-shared, robust), flock lifecycle
// Minimal-latency notification via Linux futex (no waiter thread, no eventfd,
// no pipe, no condvar).
//
// This header is included by fast_ipc.hpp — do not include directly.
// ============================================================================

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include <dirent.h>
#include <fcntl.h>
#include <linux/futex.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace FastIPC
{

    // ── Constants ───────────────────────────────────────────────────────────────

    static constexpr uint64_t kShmFutexMagic = 0xFA571DC00000002ull;
    static constexpr uint32_t kShmFutexVersion = 2;

    // ── Shared-memory control header (futex variant) ────────────────────────────

    struct ShmFutexControlHeader
    {
        uint64_t magic;        //  0
        uint32_t version;      //  8
        uint32_t ring_size;    // 12
        uint32_t slot_size;    // 16
        uint32_t msg_hash;     // 20
        int32_t publisher_pid; // 24
        uint32_t notify_seq;   // 28  — futex word, incremented on each write
        uint64_t write_pos;    // 32
        pthread_mutex_t mtx;   // 40  (~40 B on Linux x86-64)
    };

    // ── Futex helpers ───────────────────────────────────────────────────────────

    /// Wake all waiters on a futex word.
    inline int futex_wake(uint32_t *addr, int count = INT_MAX)
    {
        return static_cast<int>(
            syscall(SYS_futex, addr, FUTEX_WAKE, count, nullptr, nullptr, 0));
    }

    /// Wait until *addr != expected, or timeout.  Returns 0 on wake, -1 on
    /// timeout/error (errno == ETIMEDOUT or EAGAIN).
    inline int futex_wait(uint32_t *addr, uint32_t expected,
                          const struct timespec *timeout = nullptr)
    {
        return static_cast<int>(
            syscall(SYS_futex, addr, FUTEX_WAIT, expected, timeout, nullptr, 0));
    }

    // ── ShmFutexTransport ───────────────────────────────────────────────────────

    class ShmFutexTransport : public Transport
    {
    public:
        ShmFutexTransport() = default;

        ~ShmFutexTransport() override
        {
            std::vector<std::string> names;
            names.reserve(states_.size());
            for (const auto &[n, _] : states_)
                names.push_back(n);
            for (const auto &n : names)
                closeImpl(n);
        }

        ShmFutexTransport(const ShmFutexTransport &) = delete;
        ShmFutexTransport &operator=(const ShmFutexTransport &) = delete;

        // ── openPublisher ───────────────────────────────────────────────────────

        bool openPublisher(const std::string &topic, uint32_t msg_hash,
                           uint32_t slot_size, uint32_t ring_size) override
        {
            auto &st = getOrCreate(topic);
            if (!st.is_open &&
                !attach(topic, st, msg_hash, slot_size, ring_size))
                return false;

            auto *hdr = hdrPtr(st);
            if (robustLock(&hdr->mtx) != 0)
                return false;

            bool claimed = false;
            if (hdr->publisher_pid == 0)
            {
                hdr->publisher_pid = static_cast<int32_t>(::getpid());
                claimed = true;
            }
            else if (::kill(hdr->publisher_pid, 0) == -1 && errno == ESRCH)
            {
                hdr->publisher_pid = static_cast<int32_t>(::getpid());
                claimed = true;
            }
            pthread_mutex_unlock(&hdr->mtx);

            if (!claimed)
            {
                detach(topic, st);
                return false;
            }
            st.is_publisher = true;
            return true;
        }

        // ── openSubscriber ──────────────────────────────────────────────────────

        bool openSubscriber(const std::string &topic, uint32_t msg_hash,
                            uint32_t slot_size, uint32_t ring_size) override
        {
            auto &st = getOrCreate(topic);
            if (!st.is_open &&
                !attach(topic, st, msg_hash, slot_size, ring_size))
                return false;

            auto *hdr = hdrPtr(st);
            if (robustLock(&hdr->mtx) != 0)
                return false;
            st.read_pos = hdr->write_pos;
            st.last_notify_seq = __atomic_load_n(&hdr->notify_seq, __ATOMIC_ACQUIRE);
            pthread_mutex_unlock(&hdr->mtx);

            st.is_subscriber = true;
            return true;
        }

        // ── write ───────────────────────────────────────────────────────────────

        bool write(const std::string &topic,
                   const uint8_t *data, size_t len) override
        {
            auto it = states_.find(topic);
            if (it == states_.end() || !it->second->is_open)
                return false;
            auto &st = *it->second;
            auto *hdr = hdrPtr(st);

            if (robustLock(&hdr->mtx) != 0)
                return false;

            uint32_t idx = static_cast<uint32_t>(hdr->write_pos & (hdr->ring_size - 1));
            uint8_t *slot = slotPtr(st, idx);
            std::memcpy(slot, data,
                        std::min(len, static_cast<size_t>(hdr->slot_size)));
            ++hdr->write_pos;

            // Bump the futex notification word (atomic so waiters see it).
            __atomic_add_fetch(&hdr->notify_seq, 1, __ATOMIC_RELEASE);

            pthread_mutex_unlock(&hdr->mtx);

            // Wake any subscribers blocked in futex_wait.
            futex_wake(&hdr->notify_seq);

            return true;
        }

        // ── read (non-blocking, one message) ────────────────────────────────────

        size_t read(const std::string &topic,
                    uint8_t *buf, size_t buf_size,
                    uint64_t &lost) override
        {
            auto it = states_.find(topic);
            if (it == states_.end() || !it->second->is_open)
            {
                lost = 0;
                return 0;
            }
            auto &st = *it->second;
            auto *hdr = hdrPtr(st);

            if (robustLock(&hdr->mtx) != 0)
            {
                lost = 0;
                return 0;
            }

            uint64_t wp = hdr->write_pos;
            uint64_t rp = st.read_pos;

            lost = 0;

            if (wp > rp && (wp - rp) > hdr->ring_size)
            {
                lost = (wp - rp) - hdr->ring_size;
                rp = wp - hdr->ring_size;
            }

            if (rp >= wp)
            {
                // Update cached notify_seq so next waitForData sleeps correctly.
                st.last_notify_seq = __atomic_load_n(&hdr->notify_seq, __ATOMIC_ACQUIRE);
                pthread_mutex_unlock(&hdr->mtx);
                return 0;
            }

            uint32_t idx = static_cast<uint32_t>(rp & (hdr->ring_size - 1));
            size_t n = std::min(buf_size, static_cast<size_t>(hdr->slot_size));
            std::memcpy(buf, slotPtr(st, idx), n);
            st.read_pos = rp + 1;

            pthread_mutex_unlock(&hdr->mtx);
            return n;
        }

        // ── skipOld ─────────────────────────────────────────────────────────────

        uint64_t skipOld(const std::string &topic,
                         size_t max_buffered) override
        {
            auto it = states_.find(topic);
            if (it == states_.end() || !it->second->is_open)
                return 0;
            auto &st = *it->second;
            auto *hdr = hdrPtr(st);

            if (robustLock(&hdr->mtx) != 0)
                return 0;

            uint64_t wp = hdr->write_pos;
            uint64_t rp = st.read_pos;
            uint64_t skipped = 0;

            if (wp > rp && (wp - rp) > max_buffered)
            {
                skipped = (wp - rp) - max_buffered;
                st.read_pos = wp - max_buffered;
            }

            pthread_mutex_unlock(&hdr->mtx);
            return skipped;
        }

        // ── waitableFd (not supported — use waitForData) ────────────────────────

        int waitableFd(const std::string & /*topic*/) override
        {
            return -1; // futex-based; no fd
        }

        // ── waitForData ─────────────────────────────────────────────────────────
        // Block on the futex word(s) until new data arrives or timeout.
        // Handles single-topic (direct futex) and multi-topic (rotating check).

        bool waitForData(int timeout_ms) override
        {
            if (states_.empty())
                return false;

            // Quick check: is data already available?
            for (auto &[topic, ptr] : states_)
            {
                if (!ptr->is_subscriber || !ptr->is_open)
                    continue;
                auto *hdr = hdrPtr(*ptr);
                uint32_t seq = __atomic_load_n(&hdr->notify_seq, __ATOMIC_ACQUIRE);
                if (seq != ptr->last_notify_seq)
                {
                    ptr->last_notify_seq = seq;
                    return true;
                }
            }

            // Determine first subscribed topic to futex-wait on.
            TopicState *wait_st = nullptr;
            for (auto &[topic, ptr] : states_)
            {
                if (ptr->is_subscriber && ptr->is_open)
                {
                    wait_st = ptr.get();
                    break;
                }
            }
            if (!wait_st)
                return false;

            auto *hdr = hdrPtr(*wait_st);
            uint32_t cur_seq = wait_st->last_notify_seq;

            if (timeout_ms < 0)
            {
                // Infinite wait.
                futex_wait(&hdr->notify_seq, cur_seq, nullptr);
            }
            else
            {
                struct timespec ts;
                ts.tv_sec = timeout_ms / 1000;
                ts.tv_nsec = (timeout_ms % 1000) * 1000000L;
                futex_wait(&hdr->notify_seq, cur_seq, &ts);
            }

            // Check all topics after wake.
            bool found = false;
            for (auto &[topic, ptr] : states_)
            {
                if (!ptr->is_subscriber || !ptr->is_open)
                    continue;
                auto *h = hdrPtr(*ptr);
                uint32_t seq = __atomic_load_n(&h->notify_seq, __ATOMIC_ACQUIRE);
                if (seq != ptr->last_notify_seq)
                {
                    ptr->last_notify_seq = seq;
                    found = true;
                }
            }
            return found;
        }

        // ── close ───────────────────────────────────────────────────────────────

        void close(const std::string &topic) override { closeImpl(topic); }

    private:
        void closeImpl(const std::string &topic)
        {
            auto it = states_.find(topic);
            if (it == states_.end())
                return;
            auto &st = *it->second;

            // Clear publisher slot.
            if (st.is_publisher && st.is_open)
            {
                auto *hdr = hdrPtr(st);
                if (robustLock(&hdr->mtx) == 0)
                {
                    if (hdr->publisher_pid == static_cast<int32_t>(::getpid()))
                        hdr->publisher_pid = 0;
                    pthread_mutex_unlock(&hdr->mtx);
                }
            }

            detach(topic, st);
            states_.erase(it);
        }

        // ── info ────────────────────────────────────────────────────────────────

        std::optional<TopicInfo> info(const std::string &topic) override
        {
            auto it = states_.find(topic);
            if (it != states_.end() && it->second->is_open)
            {
                auto *hdr = hdrPtr(*it->second);
                TopicInfo ti;
                ti.name = topic;
                if (robustLock(&hdr->mtx) == 0)
                {
                    ti.msg_hash = hdr->msg_hash;
                    ti.ring_size = hdr->ring_size;
                    ti.slot_size = hdr->slot_size;
                    ti.write_pos = hdr->write_pos;
                    ti.publisher_pid = hdr->publisher_pid;
                    pthread_mutex_unlock(&hdr->mtx);
                }
                ti.publisher_alive =
                    (ti.publisher_pid > 0 &&
                     ::kill(ti.publisher_pid, 0) == 0);
                return ti;
            }

            std::string shm_name = "/fast_ipc_futex." + topic;
            int fd = ::shm_open(shm_name.c_str(), O_RDONLY, 0);
            if (fd < 0)
                return std::nullopt;

            struct stat sb;
            if (::fstat(fd, &sb) != 0 ||
                sb.st_size < static_cast<off_t>(sizeof(ShmFutexControlHeader)))
            {
                ::close(fd);
                return std::nullopt;
            }

            void *addr = ::mmap(nullptr, sizeof(ShmFutexControlHeader),
                                PROT_READ, MAP_SHARED, fd, 0);
            ::close(fd);
            if (addr == MAP_FAILED)
                return std::nullopt;

            auto *hdr = reinterpret_cast<const ShmFutexControlHeader *>(addr);
            TopicInfo ti;
            ti.name = topic;
            ti.msg_hash = hdr->msg_hash;
            ti.ring_size = hdr->ring_size;
            ti.slot_size = hdr->slot_size;
            ti.write_pos = hdr->write_pos;
            ti.publisher_pid = hdr->publisher_pid;
            ti.publisher_alive =
                (ti.publisher_pid > 0 &&
                 ::kill(ti.publisher_pid, 0) == 0);

            ::munmap(addr, sizeof(ShmFutexControlHeader));
            return ti;
        }

        // ── topics ──────────────────────────────────────────────────────────────

        std::vector<std::string> topics() override
        {
            std::vector<std::string> result;
            DIR *dir = ::opendir("/dev/shm");
            if (!dir)
                return result;

            const std::string prefix = "fast_ipc_futex.";
            const struct dirent *ent;
            while ((ent = ::readdir(dir)) != nullptr)
            {
                std::string name = ent->d_name;
                if (name.size() > prefix.size() &&
                    name.compare(0, prefix.size(), prefix) == 0)
                    result.push_back(name.substr(prefix.size()));
            }
            ::closedir(dir);
            return result;
        }

    private:
        // ── Per-topic state ─────────────────────────────────────────────────────

        struct TopicState
        {
            bool is_open = false;
            bool is_publisher = false;
            bool is_subscriber = false;

            void *map_ptr = nullptr;
            size_t map_size = 0;
            int lock_fd = -1;

            uint32_t ring_size = 0;
            uint32_t slot_size = 0;
            uint64_t read_pos = 0;

            uint32_t last_notify_seq = 0; // cached futex word for FUTEX_WAIT
        };

        std::unordered_map<std::string, std::unique_ptr<TopicState>> states_;

        // ── helpers ─────────────────────────────────────────────────────────────

        TopicState &getOrCreate(const std::string &topic)
        {
            auto it = states_.find(topic);
            if (it == states_.end())
            {
                auto [iter, _] = states_.emplace(
                    topic, std::make_unique<TopicState>());
                return *iter->second;
            }
            return *it->second;
        }

        static ShmFutexControlHeader *hdrPtr(TopicState &st)
        {
            return reinterpret_cast<ShmFutexControlHeader *>(st.map_ptr);
        }

        static uint8_t *slotPtr(const TopicState &st, uint32_t index)
        {
            return static_cast<uint8_t *>(st.map_ptr) +
                   sizeof(ShmFutexControlHeader) +
                   static_cast<size_t>(index) * st.slot_size;
        }

        static int robustLock(pthread_mutex_t *mtx)
        {
            int ret = pthread_mutex_lock(mtx);
            if (ret == EOWNERDEAD)
            {
                pthread_mutex_consistent(mtx);
                return 0;
            }
            return ret;
        }

        // ── attach / detach ─────────────────────────────────────────────────────

        bool attach(const std::string &topic, TopicState &st,
                    uint32_t msg_hash, uint32_t slot_size, uint32_t ring_size)
        {
            std::string shm_name = "/fast_ipc_futex." + topic;
            std::string lock_path = "/tmp/fast_ipc_futex." + topic + ".lock";

            st.lock_fd = ::open(lock_path.c_str(), O_CREAT | O_RDWR, 0660);
            if (st.lock_fd < 0)
                return false;

            if (::flock(st.lock_fd, LOCK_EX | LOCK_NB) == 0)
            {
                ::shm_unlink(shm_name.c_str());
                ::flock(st.lock_fd, LOCK_UN);
            }

            if (::flock(st.lock_fd, LOCK_SH) != 0)
            {
                ::close(st.lock_fd);
                st.lock_fd = -1;
                return false;
            }

            size_t map_size = sizeof(ShmFutexControlHeader) +
                              static_cast<size_t>(ring_size) * slot_size;

            int fd = ::shm_open(shm_name.c_str(),
                                O_RDWR | O_CREAT | O_EXCL, 0660);
            bool created = (fd >= 0);

            if (!created)
            {
                if (errno != EEXIST)
                {
                    releaseLock(st);
                    return false;
                }
                fd = ::shm_open(shm_name.c_str(), O_RDWR, 0660);
                if (fd < 0)
                {
                    releaseLock(st);
                    return false;
                }
            }

            if (created)
            {
                if (::ftruncate(fd, static_cast<off_t>(map_size)) != 0)
                {
                    ::close(fd);
                    ::shm_unlink(shm_name.c_str());
                    releaseLock(st);
                    return false;
                }
            }

            void *addr = ::mmap(nullptr, map_size,
                                PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
            ::close(fd);
            if (addr == MAP_FAILED)
            {
                if (created)
                    ::shm_unlink(shm_name.c_str());
                releaseLock(st);
                return false;
            }

            st.map_ptr = addr;
            st.map_size = map_size;
            st.ring_size = ring_size;
            st.slot_size = slot_size;

            auto *hdr = reinterpret_cast<ShmFutexControlHeader *>(addr);

            if (created)
            {
                std::memset(addr, 0, sizeof(ShmFutexControlHeader));
                hdr->version = kShmFutexVersion;
                hdr->ring_size = ring_size;
                hdr->slot_size = slot_size;
                hdr->msg_hash = msg_hash;
                hdr->publisher_pid = 0;
                hdr->write_pos = 0;
                hdr->notify_seq = 0;

                pthread_mutexattr_t ma;
                pthread_mutexattr_init(&ma);
                pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
                pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
                pthread_mutex_init(&hdr->mtx, &ma);
                pthread_mutexattr_destroy(&ma);

                __atomic_store_n(&hdr->magic, kShmFutexMagic, __ATOMIC_RELEASE);
            }
            else
            {
                while (__atomic_load_n(&hdr->magic, __ATOMIC_ACQUIRE) != kShmFutexMagic)
                    sched_yield();

                if (hdr->version != kShmFutexVersion ||
                    hdr->ring_size != ring_size ||
                    hdr->slot_size != slot_size ||
                    hdr->msg_hash != msg_hash)
                {
                    ::munmap(addr, map_size);
                    st.map_ptr = nullptr;
                    releaseLock(st);
                    return false;
                }
            }

            st.is_open = true;
            return true;
        }

        void detach(const std::string &topic, TopicState &st)
        {
            if (st.map_ptr)
            {
                ::munmap(st.map_ptr, st.map_size);
                st.map_ptr = nullptr;
            }

            if (st.lock_fd >= 0)
            {
                std::string shm_name = "/fast_ipc_futex." + topic;
                std::string lock_path = "/tmp/fast_ipc_futex." + topic + ".lock";

                if (::flock(st.lock_fd, LOCK_EX | LOCK_NB) == 0)
                {
                    ::shm_unlink(shm_name.c_str());
                    ::unlink(lock_path.c_str());
                }
                ::close(st.lock_fd);
                st.lock_fd = -1;
            }

            st.is_open = false;
        }

        static void releaseLock(TopicState &st)
        {
            if (st.lock_fd >= 0)
            {
                ::close(st.lock_fd);
                st.lock_fd = -1;
            }
        }
    };

} // namespace FastIPC
