#pragma once
#include <atomic>
#include <cstddef>
#include <type_traits>
#include <functional>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <thread>
#include <chrono>

namespace FastIPC
{

    constexpr uint64_t kMagic = 0xFA571DC00000001ull; // Changed 'P' to 'D'
    constexpr uint32_t kVersion = 1;

    // Normalize shm name: ensure it starts with '/'
    inline std::string normalizeShmName(const std::string &name)
    {
        if (name.empty())
        {
            throw std::invalid_argument("shm name cannot be empty");
        }
        return (name[0] == '/') ? name : ("/" + name);
    }

    // Control header placed at the start of shared memory
    struct alignas(64) ControlHeader
    {
        std::atomic<uint64_t> magic{0};
        uint32_t version{0};
        uint32_t ring_size{0};
        uint32_t payload_size{0};
        std::atomic<int32_t> publisher_pid{0};
        std::atomic<uint64_t> refs{0};
        std::atomic<uint64_t> pos{0};
        char pad[64 - sizeof(std::atomic<uint64_t>) - 2 * sizeof(uint32_t) - sizeof(uint32_t) - sizeof(std::atomic<int32_t>) - sizeof(std::atomic<uint64_t>) - sizeof(std::atomic<uint64_t>)];
    };

    /**
     * Ring buffer that supports only appending data.
     * If it gets full, it will overwrite the oldest data.
     * Size must be a power of two.
     * Single writer, multiple readers; each reader tracks its own read position.
     */
    template <typename T, size_t Size>
    struct AppendRingBuffer
    {
        static_assert((Size & (Size - 1)) == 0, "Size must be a power of two");
        static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");

        T buffer[Size];
    };

    // Shared memory layout: ControlHeader followed by AppendRingBuffer
    template <typename T, size_t Size>
    struct ShmLayout
    {
        ControlHeader header;
        AppendRingBuffer<T, Size> ring;
    };

    // Forward declarations
    template <typename T, size_t Size>
    ShmLayout<T, Size> *createOrOpenRingBuffer(const std::string &name);

    template <typename T, size_t Size>
    void closeRingBuffer(const std::string &name, ShmLayout<T, Size> *layout);

    /**
     * Publisher
     */
    template <typename T, size_t Size = 1024>
    struct Publisher
    {
        std::string name;
        ShmLayout<T, Size> *layout{nullptr};

        explicit Publisher(std::string n)
            : name(normalizeShmName(std::move(n)))
        {
            layout = createOrOpenRingBuffer<T, Size>(name);

            // Claim publisher role
            int32_t expected = 0;
            pid_t pid = ::getpid();
            if (!layout->header.publisher_pid.compare_exchange_strong(
                    expected, static_cast<int32_t>(pid),
                    std::memory_order_acq_rel, std::memory_order_acquire))
            {
                // Already claimed
                layout->header.refs.fetch_sub(1, std::memory_order_acq_rel);
                throw std::runtime_error("Publisher already exists (pid=" + std::to_string(expected) + ")");
            }
        }

        ~Publisher()
        {
            if (!layout)
                return;

            // Release publisher role
            int32_t expected = static_cast<int32_t>(::getpid());
            layout->header.publisher_pid.compare_exchange_strong(
                expected, 0, std::memory_order_acq_rel);

            uint64_t prev = layout->header.refs.fetch_sub(1, std::memory_order_acq_rel);
            if (prev == 1)
            {
                closeRingBuffer<T, Size>(name, layout);
            }
        }

        Publisher(const Publisher &) = delete;
        Publisher &operator=(const Publisher &) = delete;

        void publish(const T &item)
        {
            uint64_t s = layout->header.pos.load(std::memory_order_relaxed);
            layout->ring.buffer[s & (Size - 1)] = item;
            layout->header.pos.store(s + 1, std::memory_order_release);
        }
    };

    /**
     * Subscriber
     */
    template <typename T, size_t Size = 1024>
    struct Subscriber
    {
        std::string name;
        ShmLayout<T, Size> *layout{nullptr};
        std::function<void(const T &)> callback;
        uint64_t readPos{0};
        uint64_t lostCount{0};

        explicit Subscriber(std::string n)
            : name(normalizeShmName(std::move(n)))
        {
            layout = createOrOpenRingBuffer<T, Size>(name);
            // Start at current tail by default (no history)
            readPos = layout->header.pos.load(std::memory_order_acquire);
        }

        ~Subscriber()
        {
            if (!layout)
                return;
            uint64_t prev = layout->header.refs.fetch_sub(1, std::memory_order_acq_rel);
            if (prev == 1)
            {
                closeRingBuffer<T, Size>(name, layout);
            }
        }

        Subscriber(const Subscriber &) = delete;
        Subscriber &operator=(const Subscriber &) = delete;

        void subscribe(std::function<void(const T &)> cb)
        {
            callback = std::move(cb);
        }

        // Returns true if an item was read; false if no new data.
        // If the reader was lapped, it fast-forwards and counts losses.
        bool readNext(T &item)
        {
            uint64_t writePos = layout->header.pos.load(std::memory_order_acquire);

            // Fast-forward if writer lapped the reader.
            if (writePos - readPos > Size)
            {
                uint64_t missed = (writePos - readPos) - Size;
                lostCount += missed;
                readPos = writePos - Size;
            }

            if (readPos >= writePos)
            {
                return false; // no new data
            }

            item = layout->ring.buffer[readPos & (Size - 1)];
            ++readPos;
            return true;
        }

        // Pull-and-dispatch loop. Returns total lost so far.
        uint64_t handle()
        {
            T item;
            while (readNext(item))
            {
                if (callback)
                {
                    callback(item);
                }
            }
            return lostCount;
        }
    };

    // Create or open a shared-memory ring buffer and return a typed pointer.
    template <typename T, size_t Size>
    ShmLayout<T, Size> *createOrOpenRingBuffer(const std::string &name)
    {
        const size_t mapSize = sizeof(ShmLayout<T, Size>);

        // Try to create
        int fd = ::shm_open(name.c_str(), O_RDWR | O_CREAT | O_EXCL, 0660);
        bool created = false;
        if (fd >= 0)
        {
            created = true;
        }
        else
        {
            if (errno != EEXIST)
            {
                throw std::runtime_error(std::string("shm_open failed for '") + name + "': " + std::strerror(errno));
            }
            // Open existing
            fd = ::shm_open(name.c_str(), O_RDWR, 0660);
            if (fd < 0)
            {
                throw std::runtime_error(std::string("shm_open existing failed for '") + name + "': " + std::strerror(errno));
            }
        }

        // Size the segment on creation
        if (created)
        {
            if (::ftruncate(fd, static_cast<off_t>(mapSize)) != 0)
            {
                int e = errno;
                ::close(fd);
                ::shm_unlink(name.c_str());
                throw std::runtime_error(std::string("ftruncate failed: ") + std::strerror(e));
            }
        }

        void *addr = ::mmap(nullptr, mapSize, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (addr == MAP_FAILED)
        {
            int e = errno;
            ::close(fd);
            if (created)
            {
                ::shm_unlink(name.c_str());
            }
            throw std::runtime_error(std::string("mmap failed: ") + std::strerror(e));
        }

        ::close(fd);

        auto *layout = reinterpret_cast<ShmLayout<T, Size> *>(addr);

        if (created)
        {
            // Initialize header
            new (&layout->header) ControlHeader();
            layout->header.version = kVersion;
            layout->header.ring_size = static_cast<uint32_t>(Size);
            layout->header.payload_size = static_cast<uint32_t>(sizeof(T));

            // Initialize ring buffer
            new (&layout->ring) AppendRingBuffer<T, Size>();

            // Publish magic last (signals initialization complete)
            layout->header.magic.store(kMagic, std::memory_order_release);
        }
        else
        {
            // Wait for initialization (simple spin with yield)
            while (layout->header.magic.load(std::memory_order_acquire) != kMagic)
            {
                std::this_thread::yield();
            }

            // Validate compatibility
            if (layout->header.version != kVersion)
            {
                throw std::runtime_error("Version mismatch: expected " + std::to_string(kVersion) +
                                         ", got " + std::to_string(layout->header.version));
            }
            if (layout->header.ring_size != Size)
            {
                throw std::runtime_error("Ring size mismatch: expected " + std::to_string(Size) +
                                         ", got " + std::to_string(layout->header.ring_size));
            }
            if (layout->header.payload_size != sizeof(T))
            {
                throw std::runtime_error("Payload size mismatch: expected " + std::to_string(sizeof(T)) +
                                         ", got " + std::to_string(layout->header.payload_size));
            }
        }

        layout->header.refs.fetch_add(1, std::memory_order_acq_rel);
        return layout;
    }

    template <typename T, size_t Size>
    void closeRingBuffer(const std::string &name, ShmLayout<T, Size> *layout)
    {
        if (!layout)
            return;

        const size_t mapSize = sizeof(ShmLayout<T, Size>);

        // Unmap the shared memory
        if (::munmap(reinterpret_cast<void *>(layout), mapSize) != 0)
        {
            int e = errno;
            ::shm_unlink(name.c_str());
            throw std::runtime_error(std::string("munmap failed: ") + std::strerror(e));
        }

        // Unlink the shm object
        if (::shm_unlink(name.c_str()) != 0)
        {
            int e = errno;
            if (e != ENOENT)
            {
                throw std::runtime_error(std::string("shm_unlink failed: ") + std::strerror(e));
            }
        }
    }

} // namespace FastIPC