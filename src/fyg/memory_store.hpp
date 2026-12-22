#ifndef FYG_MEMORY_STORE_HPP
#define FYG_MEMORY_STORE_HPP

#include <map>

#include <fyg/storage.hpp>

namespace fyg {

/** Bounded, process-local key/value policy intended for tests and volatile nodes. */
class memory_store {
  public:
    /** Create an empty store using the supplied resource ceilings. */
    explicit memory_store(store_limits limits = {});

    /** Retrieve a copied value, or an empty optional if the key does not exist. */
    [[nodiscard]] std::expected<std::optional<byte_buffer>, store_error> get(std::string_view key) const;
    /** Store one copied key/value pair. */
    [[nodiscard]] std::expected<void, store_error> put(std::string_view key, std::span<const std::byte> value);
    /** Atomically apply a bounded batch of key/value updates. */
    [[nodiscard]] std::expected<void, store_error> write_batch(std::span<const store_entry> entries);
    /** Remove a key if present. */
    [[nodiscard]] std::expected<void, store_error> erase(std::string_view key);
    /** Return at most `limit` entries whose keys start with `prefix`. */
    [[nodiscard]] std::expected<std::vector<store_entry>, store_error> scan_prefix(std::string_view prefix, std::size_t limit) const;
    /** Return the immutable limits configured for this store. */
    [[nodiscard]] const store_limits& limits() const noexcept { return limits_; }

  private:
    using entries_type = std::map<std::string, byte_buffer, std::less<>>;

    [[nodiscard]] bool valid_key(std::string_view key) const noexcept;

    store_limits limits_;
    entries_type entries_;
    std::size_t bytes_used_ {};
};

static_assert(storage_policy<memory_store>);

} // namespace fyg

#endif // FYG_MEMORY_STORE_HPP