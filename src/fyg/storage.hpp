#ifndef FYG_STORAGE_HPP
#define FYG_STORAGE_HPP

#include <concepts>
#include <cstddef>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace fyg {

using byte_buffer = std::vector<std::byte>;

/** A key/value pair used by the storage policy and atomic batch writes. */
struct store_entry {
    std::string key;
    byte_buffer value;
    friend bool operator==(const store_entry&, const store_entry&) = default;
};

/** Configurable storage ceilings enforced by the in-memory and RocksDB policies. */
struct store_limits {
    std::size_t max_key_size {256};
    std::size_t max_value_size {1024 * 1024};
    std::size_t max_entries {4096};
    std::size_t max_total_bytes {16 * 1024 * 1024};
    std::size_t max_batch_entries {128};
    std::size_t max_scan_results {1024};

    /** Return whether every configured store ceiling is positive. */
    [[nodiscard]] constexpr bool valid() const noexcept {
        return max_key_size > 0 && max_value_size > 0 && max_entries > 0 && max_total_bytes > 0 && max_batch_entries > 0
            && max_scan_results > 0;
    }
};

enum class store_error {
    invalid_argument,
    limit_exceeded,
    io_error,
};

/** Compile-time requirements for a persistent or in-memory key/value policy. `write_batch` must be atomic. */
template<class Store>
concept storage_policy = requires(Store& store, const Store& const_store, std::string_view key, std::span<const std::byte> value,
                                  std::span<const store_entry> entries, std::size_t limit) {
    { const_store.get(key) } -> std::same_as<std::expected<std::optional<byte_buffer>, store_error>>;
    { store.write_batch(entries) } -> std::same_as<std::expected<void, store_error>>;
    { store.erase(key) } -> std::same_as<std::expected<void, store_error>>;
    { const_store.scan_prefix(key, limit) } -> std::same_as<std::expected<std::vector<store_entry>, store_error>>;
    { const_store.limits() } -> std::same_as<const store_limits&>;
    { store.put(key, value) } -> std::same_as<std::expected<void, store_error>>;
};

} // namespace fyg

#endif // FYG_STORAGE_HPP