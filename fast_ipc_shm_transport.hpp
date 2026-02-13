#pragma once
// ============================================================================
// FastIPC — Shared-Memory Transport (`ShmTransport`)
// POSIX shm ring buffer, pthread_mutex (process-shared, robust), flock lifecycle
//
// This header is included by fast_ipc.hpp — do not include directly.
// ============================================================================

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <dirent.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

namespace FastIPC
{

    // ── Constants ───────────────────────────────────────────────────────────────

    static constexpr uint64_t kShmMagic = 0xFA571DC00000001ull;
    static constexpr uint32_t kShmVersion = 1;

    // ── Shared-memory control header ────────────────────────────────────────────

    struct ShmControlHeader
    {
        uint64_t magic;        //  0
        uint32_t version;      //  8
        uint32_t ring_size;    // 12
        uint32_t slot_size;    // 16
        uint32_t msg_hash;     // 20
        int32_t publisher_pid; // 24
        uint32_t _pad0;        // 28  (align write_pos to 8)
        uint64_t write_pos;    // 32
        pthread_mutex_t mtx;   // 40  (~40 B on Linux x86-64)
        pthread_cond_t cond;   //      (~48 B on Linux x86-64)
    };

    // ── ShmTransport ────────────────────────────────────────────────────────────

    class ShmTransport : public Transport
    {
    public:
        ShmTransport() = default;

        ~ShmTransport() override
        {
            // Collect topic names first (close() mutates states_).
            std::vector<std::string> names;
            names.reserve(states_.size());
            for (const auto &[n, _] : states_)
                names.push_back(n);
            for (const auto &n : names)
                closeImpl(n);
        }

        ShmTransport(const ShmTransport &) = delete;
        ShmTransport &operator=(const ShmTransport &) = delete;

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
                // Stale publisher — reclaim.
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

            // Start reading from current write position (no replay).
            auto *hdr = hdrPtr(st);
            if (robustLock(&hdr->mtx) != 0)
                return false;
            st.read_pos = hdr->write_pos;
            pthread_mutex_unlock(&hdr->mtx);

            // Create notification pipe (if not already created).
            if (st.pipe_fds[0] < 0)
            {
                if (::pipe(st.pipe_fds) != 0)
                {
                    detach(topic, st);
                    return false;
                }
                // Both ends non-blocking.
                for (int i = 0; i < 2; ++i)
                {
                    int fl = ::fcntl(st.pipe_fds[i], F_GETFL);
                    ::fcntl(st.pipe_fds[i], F_SETFL, fl | O_NONBLOCK);
                }

                // Launch waiter thread.
                st.last_seen_pos = st.read_pos;
                st.waiter_running.store(true, std::memory_order_release);
                st.waiter = std::thread(&ShmTransport::waiterLoop, this, &st);
            }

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

            pthread_cond_broadcast(&hdr->cond);
            pthread_mutex_unlock(&hdr->mtx);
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

            // Lapped-reader fast-forward.
            if (wp > rp && (wp - rp) > hdr->ring_size)
            {
                lost = (wp - rp) - hdr->ring_size;
                rp = wp - hdr->ring_size;
            }

            if (rp >= wp)
            {
                pthread_mutex_unlock(&hdr->mtx);
                return 0;
            }

            uint32_t idx = static_cast<uint32_t>(rp & (hdr->ring_size - 1));
            size_t n = std::min(buf_size,
                                static_cast<size_t>(hdr->slot_size));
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

        // ── waitableFd ──────────────────────────────────────────────────────────

        int waitableFd(const std::string &topic) override
        {
            auto it = states_.find(topic);
            if (it == states_.end())
                return -1;
            return it->second->pipe_fds[0]; // read-end of notification pipe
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

            // 1. Stop waiter thread (must happen while shm is still mapped).
            if (st.waiter.joinable())
            {
                st.waiter_running.store(false, std::memory_order_release);
                if (st.is_open)
                {
                    auto *hdr = hdrPtr(st);
                    if (robustLock(&hdr->mtx) == 0)
                    {
                        pthread_cond_broadcast(&hdr->cond);
                        pthread_mutex_unlock(&hdr->mtx);
                    }
                }
                st.waiter.join();
            }

            // 2. Close pipe.
            for (int i = 0; i < 2; ++i)
            {
                if (st.pipe_fds[i] >= 0)
                {
                    ::close(st.pipe_fds[i]);
                    st.pipe_fds[i] = -1;
                }
            }

            // 3. Clear publisher slot.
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

            // 4. Detach (munmap + flock lifecycle).
            detach(topic, st);
            states_.erase(it);
        }

        // ── info ────────────────────────────────────────────────────────────────

        std::optional<TopicInfo> info(const std::string &topic) override
        {
            // Fast path: already mapped.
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

            // Slow path: transient mmap for read-only inspection.
            std::string shm_name = "/fast_ipc." + topic;
            int fd = ::shm_open(shm_name.c_str(), O_RDONLY, 0);
            if (fd < 0)
                return std::nullopt;

            struct stat sb;
            if (::fstat(fd, &sb) != 0 ||
                sb.st_size < static_cast<off_t>(sizeof(ShmControlHeader)))
            {
                ::close(fd);
                return std::nullopt;
            }

            void *addr = ::mmap(nullptr, sizeof(ShmControlHeader),
                                PROT_READ, MAP_SHARED, fd, 0);
            ::close(fd);
            if (addr == MAP_FAILED)
                return std::nullopt;

            auto *hdr = reinterpret_cast<const ShmControlHeader *>(addr);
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

            ::munmap(addr, sizeof(ShmControlHeader));
            return ti;
        }

        // ── topics ──────────────────────────────────────────────────────────────

        std::vector<std::string> topics() override
        {
            std::vector<std::string> result;
            DIR *dir = ::opendir("/dev/shm");
            if (!dir)
                return result;

            const std::string prefix = "fast_ipc.";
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

            // Notification pipe (subscriber only).
            int pipe_fds[2] = {-1, -1};
            std::thread waiter;
            std::atomic<bool> waiter_running{false};
            uint64_t last_seen_pos = 0;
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

        static ShmControlHeader *hdrPtr(TopicState &st)
        {
            return reinterpret_cast<ShmControlHeader *>(st.map_ptr);
        }

        static uint8_t *slotPtr(const TopicState &st, uint32_t index)
        {
            return static_cast<uint8_t *>(st.map_ptr) + sizeof(ShmControlHeader) + static_cast<size_t>(index) * st.slot_size;
        }

        /// Lock with robust-mutex recovery. Returns 0 on success.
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
            std::string shm_name = "/fast_ipc." + topic;
            std::string lock_path = "/tmp/fast_ipc." + topic + ".lock";

            // 1. Open (or create) lock file.
            st.lock_fd = ::open(lock_path.c_str(), O_CREAT | O_RDWR, 0660);
            if (st.lock_fd < 0)
                return false;

            // 2. Stale-shm check: if we can get exclusive lock, nobody is alive.
            if (::flock(st.lock_fd, LOCK_EX | LOCK_NB) == 0)
            {
                ::shm_unlink(shm_name.c_str()); // clean stale (ignore err)
                ::flock(st.lock_fd, LOCK_UN);
            }

            // 3. Acquire shared lock (held for our lifetime).
            if (::flock(st.lock_fd, LOCK_SH) != 0)
            {
                ::close(st.lock_fd);
                st.lock_fd = -1;
                return false;
            }

            // 4. Open or create shared memory.
            size_t map_size = sizeof(ShmControlHeader) + static_cast<size_t>(ring_size) * slot_size;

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

            auto *hdr = reinterpret_cast<ShmControlHeader *>(addr);

            if (created)
            {
                // ── Initialize header ───────────────────────────────────────
                std::memset(addr, 0, sizeof(ShmControlHeader));
                hdr->version = kShmVersion;
                hdr->ring_size = ring_size;
                hdr->slot_size = slot_size;
                hdr->msg_hash = msg_hash;
                hdr->publisher_pid = 0;
                hdr->write_pos = 0;

                // Process-shared robust mutex.
                pthread_mutexattr_t ma;
                pthread_mutexattr_init(&ma);
                pthread_mutexattr_setpshared(&ma, PTHREAD_PROCESS_SHARED);
                pthread_mutexattr_setrobust(&ma, PTHREAD_MUTEX_ROBUST);
                pthread_mutex_init(&hdr->mtx, &ma);
                pthread_mutexattr_destroy(&ma);

                // Process-shared condition variable.
                pthread_condattr_t ca;
                pthread_condattr_init(&ca);
                pthread_condattr_setpshared(&ca, PTHREAD_PROCESS_SHARED);
                pthread_cond_init(&hdr->cond, &ca);
                pthread_condattr_destroy(&ca);

                // Signal "ready" (release fence + magic write).
                __atomic_store_n(&hdr->magic, kShmMagic, __ATOMIC_RELEASE);
            }
            else
            {
                // ── Wait for creator to finish initialization ────────────────
                while (__atomic_load_n(&hdr->magic, __ATOMIC_ACQUIRE) != kShmMagic)
                    sched_yield();

                // Validate header.
                if (hdr->version != kShmVersion ||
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
                std::string shm_name = "/fast_ipc." + topic;
                std::string lock_path = "/tmp/fast_ipc." + topic + ".lock";

                // If we can upgrade to exclusive lock, we are the last — clean up.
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

        // ── waiter thread ───────────────────────────────────────────────────────
        // Waits on the topic's condvar and signals the pipe when new data arrives.

        void waiterLoop(TopicState *st)
        {
            auto *hdr = hdrPtr(*st);

            while (st->waiter_running.load(std::memory_order_acquire))
            {
                if (robustLock(&hdr->mtx) != 0)
                    return;

                // Wait for new data or shutdown signal.
                while (hdr->write_pos == st->last_seen_pos &&
                       st->waiter_running.load(std::memory_order_acquire))
                {
                    struct timespec ts;
                    clock_gettime(CLOCK_REALTIME, &ts);
                    ts.tv_nsec += 100000000L; // 100 ms timeout
                    if (ts.tv_nsec >= 1000000000L)
                    {
                        ts.tv_sec += 1;
                        ts.tv_nsec -= 1000000000L;
                    }
                    int r = pthread_cond_timedwait(&hdr->cond, &hdr->mtx, &ts);
                    if (r == EOWNERDEAD)
                        pthread_mutex_consistent(&hdr->mtx);
                    // ETIMEDOUT is fine — just re-check the loop condition.
                }

                bool new_data = (hdr->write_pos != st->last_seen_pos);
                if (new_data)
                    st->last_seen_pos = hdr->write_pos;

                pthread_mutex_unlock(&hdr->mtx);

                // Signal the pipe so poll() wakes up.
                if (new_data && st->pipe_fds[1] >= 0)
                {
                    uint8_t one = 1;
                    ssize_t wr = ::write(st->pipe_fds[1], &one, 1);
                    (void)wr; // non-blocking, EAGAIN is fine
                }
            }
        }
    };

} // namespace FastIPC
