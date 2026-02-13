#pragma once
// ============================================================================
// FastIPC — Header-only C++17 pub/sub with pluggable transports
// Core: IPC class, Transport interface, type-erased subscriptions
// ============================================================================

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include <poll.h>
#include <unistd.h>

#include <umsg/marshalling.hpp>

namespace FastIPC
{

    // ── Data structures ─────────────────────────────────────────────────────────

    struct TopicInfo
    {
        std::string name;
        uint32_t msg_hash = 0;
        uint32_t ring_size = 0;
        uint32_t slot_size = 0;
        uint64_t write_pos = 0;
        int32_t publisher_pid = 0;
        bool publisher_alive = false;
    };

    struct TopicStats
    {
        uint64_t messages_published = 0;
        uint64_t messages_received = 0;
        uint64_t messages_lost = 0;
        uint64_t messages_dropped = 0;
    };

    // ── Transport interface ─────────────────────────────────────────────────────

    struct Transport
    {
        Transport() = default;
        virtual ~Transport() = default;
        Transport(const Transport &) = delete;
        Transport &operator=(const Transport &) = delete;
        Transport(Transport &&) = delete;
        Transport &operator=(Transport &&) = delete;

        virtual bool openPublisher(const std::string &topic, uint32_t msg_hash,
                                   uint32_t slot_size, uint32_t ring_size) = 0;

        virtual bool openSubscriber(const std::string &topic, uint32_t msg_hash,
                                    uint32_t slot_size, uint32_t ring_size) = 0;

        /// Write encoded payload to a topic. Returns true on success.
        virtual bool write(const std::string &topic,
                           const uint8_t *data, size_t len) = 0;

        /// Read next encoded payload (non-blocking). Returns bytes read (0 = none).
        /// Sets `lost` to the number of messages missed since last read.
        virtual size_t read(const std::string &topic,
                            uint8_t *buf, size_t buf_size,
                            uint64_t &lost) = 0;

        /// Fast-forward read position so at most `max_buffered` messages remain.
        /// Returns the number of messages skipped (dropped).
        virtual uint64_t skipOld(const std::string &topic,
                                 size_t max_buffered) = 0;

        /// File descriptor that becomes readable when new data arrives.
        /// Returns -1 if not supported (use waitForData() instead).
        virtual int waitableFd(const std::string &topic) = 0;

        /// Block until at least one subscribed topic has data, or timeout.
        /// Default: immediate return (no blocking). Override for fd-less
        /// transports (e.g. futex-based).  Returns true if data may be ready.
        virtual bool waitForData(int /*timeout_ms*/) { return false; }

        /// Release all resources for a topic.
        virtual void close(const std::string &topic) = 0;

        /// Introspection: topic metadata (nullopt if topic doesn't exist).
        virtual std::optional<TopicInfo> info(const std::string &topic) = 0;

        /// Discovery: list all active topic names visible to this transport.
        virtual std::vector<std::string> topics() = 0;
    };

    /// Default number of ring-buffer slots (must be power of two).
    static constexpr uint32_t kDefaultRingSize = 4096;

    // Forward declaration — defined after ShmTransport #include at end of file.
    std::unique_ptr<Transport> createTransport(const std::string &provider);

    // ── Type-erased subscription ────────────────────────────────────────────────

    namespace detail
    {

        struct SubscriptionBase
        {
            std::string topic;
            uint32_t msg_hash = 0;
            uint32_t slot_size = 0;
            size_t queue_capacity = 0;
            uint64_t messages_received = 0;
            uint64_t messages_lost = 0;
            uint64_t messages_dropped = 0;

            virtual ~SubscriptionBase() = default;
            SubscriptionBase(const SubscriptionBase &) = delete;
            SubscriptionBase &operator=(const SubscriptionBase &) = delete;
            SubscriptionBase(SubscriptionBase &&) = delete;
            SubscriptionBase &operator=(SubscriptionBase &&) = delete;

            virtual void dispatch(const uint8_t *data, size_t len) = 0;

        protected:
            SubscriptionBase() = default;
        };

        template <typename Msg, typename T>
        struct Subscription : SubscriptionBase
        {
            void (T::*callback)(const Msg &);
            T *obj;

            Subscription(const std::string &topic_name,
                         void (T::*cb)(const Msg &), T *target)
                : callback(cb), obj(target)
            {
                topic = topic_name;
                msg_hash = Msg::kMsgHash;
                slot_size = static_cast<uint32_t>(Msg::kPayloadSize);
            }

            void dispatch(const uint8_t *data, size_t len) override
            {
                Msg msg{};
                umsg::bufferSpan span{const_cast<uint8_t *>(data), len};
                if (msg.decode(span))
                {
                    (obj->*callback)(msg);
                    ++messages_received;
                }
            }
        };

    } // namespace detail

    // ── IPC class ───────────────────────────────────────────────────────────────

    class IPC
    {
    public:
        /// Construct with a provider string (default: "shm").
        /// ring_size must be a power of two (default: kDefaultRingSize slots).
        explicit IPC(const std::string &provider = "shm",
                     uint32_t ring_size = kDefaultRingSize)
            : ring_size_(ring_size)
        {
            if (ring_size_ == 0 || (ring_size_ & (ring_size_ - 1)) != 0)
            {
                throw std::invalid_argument("ring_size must be a power of two");
            }
            transport_ = createTransport(provider);
        }

        ~IPC()
        {
            // Collect unique topics then close each once.
            std::vector<std::string> to_close;
            to_close.reserve(subs_by_topic_.size() + pub_topics_.size());
            for (const auto &[topic, _] : subs_by_topic_)
            {
                to_close.push_back(topic);
            }
            for (const auto &[topic, _] : pub_topics_)
            {
                if (subs_by_topic_.find(topic) == subs_by_topic_.end())
                {
                    to_close.push_back(topic);
                }
            }
            for (const auto &topic : to_close)
            {
                transport_->close(topic);
            }
        }

        IPC(const IPC &) = delete;
        IPC &operator=(const IPC &) = delete;
        IPC(IPC &&) = delete;
        IPC &operator=(IPC &&) = delete;

        // ── Publish ─────────────────────────────────────────────────────────────

        template <typename Msg>
        bool publish(const std::string &topic, const Msg &msg)
        {
            // Open publisher on first call for this topic.
            if (pub_topics_.find(topic) == pub_topics_.end())
            {
                if (!transport_->openPublisher(topic, Msg::kMsgHash,
                                               static_cast<uint32_t>(Msg::kPayloadSize), ring_size_))
                {
                    return false;
                }
                pub_topics_[topic] = {static_cast<uint32_t>(Msg::kPayloadSize), 0};
            }

            uint8_t buf[Msg::kPayloadSize];
            umsg::bufferSpan span{buf, Msg::kPayloadSize};
            if (!msg.encode(span))
            {
                return false;
            }
            if (!transport_->write(topic, buf, span.length))
            {
                return false;
            }

            ++pub_topics_[topic].messages_published;
            return true;
        }

        // ── Subscribe ───────────────────────────────────────────────────────────
        // Msg and T are deduced from the callback — no explicit template needed.

        template <typename Msg, typename T>
        bool subscribe(const std::string &topic,
                       void (T::*callback)(const Msg &), T *obj)
        {
            auto sub = std::make_unique<detail::Subscription<Msg, T>>(
                topic, callback, obj);

            // Apply pre-set queue capacity.
            auto cap_it = queue_caps_.find(topic);
            if (cap_it != queue_caps_.end())
            {
                sub->queue_capacity = cap_it->second;
            }

            // Open subscriber on transport (first time per topic).
            if (subs_by_topic_.find(topic) == subs_by_topic_.end())
            {
                if (!transport_->openSubscriber(topic, Msg::kMsgHash,
                                                static_cast<uint32_t>(Msg::kPayloadSize), ring_size_))
                {
                    return false;
                }
            }

            subs_by_topic_[topic].push_back(std::move(sub));
            return true;
        }

        // ── Queue Capacity ──────────────────────────────────────────────────────

        void setQueueCapacity(const std::string &topic, size_t capacity)
        {
            queue_caps_[topic] = capacity;
            auto it = subs_by_topic_.find(topic);
            if (it != subs_by_topic_.end())
            {
                for (const auto &sub : it->second)
                {
                    sub->queue_capacity = capacity;
                }
            }
        }

        // ── Poll ────────────────────────────────────────────────────────────────

        /// Block indefinitely until at least one message is dispatched.
        void poll() { pollImpl(-1); }

        /// Block up to timeout_ms (0 = non-blocking). Returns messages dispatched.
        size_t poll(int timeout_ms) { return pollImpl(timeout_ms); }

        // ── Discovery ───────────────────────────────────────────────────────────

        std::vector<std::string> topics() { return transport_->topics(); }

        std::optional<TopicInfo> info(const std::string &topic)
        {
            return transport_->info(topic);
        }

        // ── Statistics ──────────────────────────────────────────────────────────

        std::optional<TopicStats> stats(const std::string &topic)
        {
            auto it = subs_by_topic_.find(topic);
            if (it != subs_by_topic_.end() && !it->second.empty())
            {
                TopicStats s{};
                auto ti = transport_->info(topic);
                s.messages_published = ti ? ti->write_pos : 0;
                for (const auto &sub : it->second)
                {
                    s.messages_received += sub->messages_received;
                    s.messages_lost += sub->messages_lost;
                    s.messages_dropped += sub->messages_dropped;
                }
                return s;
            }
            auto pit = pub_topics_.find(topic);
            if (pit != pub_topics_.end())
            {
                TopicStats s{};
                s.messages_published = pit->second.messages_published;
                return s;
            }
            return std::nullopt;
        }

        uint64_t lostCount(const std::string &topic)
        {
            auto s = stats(topic);
            return s ? s->messages_lost : 0;
        }

    private:
        struct PubInfo
        {
            uint32_t slot_size;
            uint64_t messages_published;
        };

        uint32_t ring_size_;
        std::unique_ptr<Transport> transport_;

        std::unordered_map<std::string,
                           std::vector<std::unique_ptr<detail::SubscriptionBase>>>
            subs_by_topic_;
        std::unordered_map<std::string, PubInfo> pub_topics_;
        std::unordered_map<std::string, size_t> queue_caps_;

        std::vector<uint8_t> read_buf_; // reusable decode buffer

        // ── poll implementation ─────────────────────────────────────────────────

        size_t pollImpl(int timeout_ms)
        {
            // Non-blocking pass.
            const size_t n = dispatchAll();
            if (n > 0 || timeout_ms == 0)
            {
                return n;
            }

            // Collect waitable fds from all subscribed topics.
            std::vector<struct pollfd> pfds;
            for (auto &[topic, _] : subs_by_topic_)
            {
                const int fd = transport_->waitableFd(topic);
                if (fd >= 0)
                {
                    pfds.push_back({fd, POLLIN, 0});
                }
            }

            // fd-less path (e.g. futex transport): delegate blocking to transport.
            if (pfds.empty())
            {
                transport_->waitForData(timeout_ms);
                return dispatchAll();
            }

            const int ret = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), timeout_ms);
            if (ret <= 0)
            {
                return 0; // timeout or error
            }

            // Drain signaled eventfds.
            for (auto &pfd : pfds)
            {
                if ((pfd.revents & POLLIN) != 0)
                {
                    uint64_t val = 0;
                    ssize_t rd = ::read(pfd.fd, &val, sizeof(val));
                    (void)rd;
                }
            }

            return dispatchAll();
        }

        size_t dispatchAll()
        {
            size_t dispatched = 0;

            for (auto &[topic, subs] : subs_by_topic_)
            {
                if (subs.empty())
                {
                    continue;
                }

                const uint32_t slot_sz = subs[0]->slot_size;
                const size_t cap = subs[0]->queue_capacity;

                // Fast-forward if queue capacity is set.
                if (cap > 0)
                {
                    const uint64_t skipped = transport_->skipOld(topic, cap);
                    if (skipped > 0)
                    {
                        for (const auto &sub : subs)
                        {
                            sub->messages_dropped += skipped;
                        }
                    }
                }

                // Ensure read buffer is large enough.
                if (read_buf_.size() < slot_sz)
                {
                    read_buf_.resize(slot_sz);
                }

                uint64_t lost = 0;
                for (;;)
                {
                    const size_t bytes = transport_->read(
                        topic, read_buf_.data(), slot_sz, lost);
                    if (bytes == 0)
                    {
                        break;
                    }

                    if (lost > 0)
                    {
                        for (const auto &sub : subs)
                        {
                            sub->messages_lost += lost;
                        }
                    }

                    for (const auto &sub : subs)
                    {
                        sub->dispatch(read_buf_.data(), bytes);
                    }

                    ++dispatched;
                }
            }
            return dispatched;
        }
    };

} // namespace FastIPC

// ── Default transport ───────────────────────────────────────────────────────
#include "fast_ipc_shm_transport.hpp"
#include "fast_ipc_shm_futex_transport.hpp"

namespace FastIPC
{

    inline std::unique_ptr<Transport> createTransport(const std::string &provider)
    {
        std::string scheme = provider;
        auto pos = provider.find("://");
        if (pos != std::string::npos)
        {
            scheme = provider.substr(0, pos);
        }

        if (scheme == "shm")
        {
            return std::make_unique<ShmTransport>();
        }
        if (scheme == "shm_futex")
        {
            return std::make_unique<ShmFutexTransport>();
        }

        throw std::invalid_argument("Unknown transport: '" + scheme + "'");
    }

} // namespace FastIPC
