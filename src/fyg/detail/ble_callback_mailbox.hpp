#ifndef FYG_DETAIL_BLE_CALLBACK_MAILBOX_HPP
#define FYG_DETAIL_BLE_CALLBACK_MAILBOX_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <expected>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fyg/storage.hpp>

namespace fyg::detail {

struct ble_callback_limits {
    std::size_t max_records;
    std::size_t max_bytes;
};

enum class ble_callback_error {
    closed,
    overflow,
    allocation_failed
};

struct ble_callback_record {
    std::uint32_t kind;
    std::uint64_t connection;
    std::uint64_t operation;
    std::string endpoint;
    byte_buffer value;
};

// A mailbox bounds only records already handed to it, not operating-system callback queues.
// Adapters must bound native event ingestion and validate their own connection/operation tokens.
class ble_callback_mailbox {
    struct state {
        explicit state(ble_callback_limits limits)
            : limits(limits) {}

        ble_callback_limits limits;
        std::mutex mutex;
        std::deque<ble_callback_record> records;
        std::size_t bytes {};
        std::optional<ble_callback_error> error;
    };

  public:
    class producer_handle {
      public:
        producer_handle() = default;

        // Post copies borrowed inputs while holding the mailbox lock. Failure is sticky: the
        // consumer must tear down affected links rather than proceed with an incomplete stream.
        [[nodiscard]] std::expected<void, ble_callback_error> post(std::uint32_t kind, std::uint64_t connection, std::uint64_t operation,
                                                                   std::string_view endpoint, std::span<const std::byte> value) const {
            const auto shared = state_.lock();
            if (!shared) {
                return std::unexpected(ble_callback_error::closed);
            }
            std::lock_guard lock {shared->mutex};
            if (shared->error) {
                return std::unexpected(*shared->error);
            }
            const auto max_bytes = shared->limits.max_bytes;
            if (shared->records.size() >= shared->limits.max_records || endpoint.size() > max_bytes
                || value.size() > max_bytes - endpoint.size() || endpoint.size() + value.size() > max_bytes - shared->bytes) {
                fail(*shared, ble_callback_error::overflow);
                return std::unexpected(ble_callback_error::overflow);
            }
            try {
                ble_callback_record record {kind, connection, operation, std::string {endpoint}, {}};
                if (!value.empty()) {
                    record.value.assign(value.begin(), value.end());
                }
                shared->records.push_back(std::move(record));
                shared->bytes += endpoint.size() + value.size();
            } catch (const std::bad_alloc&) {
                fail(*shared, ble_callback_error::allocation_failed);
                return std::unexpected(ble_callback_error::allocation_failed);
            } catch (const std::length_error&) {
                fail(*shared, ble_callback_error::overflow);
                return std::unexpected(ble_callback_error::overflow);
            }
            return {};
        }

      private:
        friend class ble_callback_mailbox;
        explicit producer_handle(const std::shared_ptr<state>& shared)
            : state_(shared) {}
        std::weak_ptr<state> state_;
    };

    explicit ble_callback_mailbox(ble_callback_limits limits)
        : state_(std::make_shared<state>(limits)) {
        if (limits.max_records == 0 || limits.max_bytes == 0) {
            throw std::invalid_argument("invalid FyG BLE callback limits");
        }
    }
    ~ble_callback_mailbox() { close(); }
    ble_callback_mailbox(const ble_callback_mailbox&)            = delete;
    ble_callback_mailbox& operator=(const ble_callback_mailbox&) = delete;
    ble_callback_mailbox(ble_callback_mailbox&&)                 = delete;
    ble_callback_mailbox& operator=(ble_callback_mailbox&&)      = delete;

    [[nodiscard]] producer_handle producer() const noexcept { return producer_handle {state_}; }

    // Only the owner drains or closes the mailbox. A zero limit still reports a sticky failure.
    [[nodiscard]] std::expected<std::vector<ble_callback_record>, ble_callback_error> drain(std::size_t limit) {
        std::lock_guard lock {state_->mutex};
        if (state_->error) {
            return std::unexpected(*state_->error);
        }
        const auto count = std::min(limit, state_->records.size());
        std::vector<ble_callback_record> result;
        result.reserve(count);
        for (std::size_t index = 0; index < count; ++index) {
            auto& record = state_->records.front();
            state_->bytes -= record.endpoint.size() + record.value.size();
            result.push_back(std::move(record));
            state_->records.pop_front();
        }
        return result;
    }

    void close() noexcept {
        std::lock_guard lock {state_->mutex};
        fail(*state_, ble_callback_error::closed);
    }

  private:
    static void fail(state& shared, ble_callback_error error) noexcept {
        shared.error = error;
        shared.records.clear();
        shared.bytes = 0;
    }

    std::shared_ptr<state> state_;
};

} // namespace fyg::detail

#endif // FYG_DETAIL_BLE_CALLBACK_MAILBOX_HPP