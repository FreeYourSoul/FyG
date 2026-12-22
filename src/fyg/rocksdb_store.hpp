#ifndef FYG_ROCKSDB_STORE_HPP
#define FYG_ROCKSDB_STORE_HPP

#include <memory>
#include <string>

#include <fyg/storage.hpp>

namespace fyg {

/** RocksDB-backed key/value policy, available when FyG is built with `FYG_ENABLE_ROCKSDB`. */
#if defined(FYG_HAS_ROCKSDB)
class rocksdb_store {
  public:
    /** Open or create a RocksDB directory, throwing `std::runtime_error` if it cannot be opened. */
    explicit rocksdb_store(std::string path, store_limits limits = {});
    ~rocksdb_store();

    /** Move the database handle into a new policy object. */
    rocksdb_store(const rocksdb_store&)            = delete;
    rocksdb_store& operator=(const rocksdb_store&) = delete;
    rocksdb_store(rocksdb_store&&) noexcept;
    rocksdb_store& operator=(rocksdb_store&&) noexcept;

    /** Retrieve a copied value, or an empty optional if the key does not exist. */
    [[nodiscard]] std::expected<std::optional<byte_buffer>, store_error> get(std::string_view key) const;
    /** Store one copied key/value pair. */
    [[nodiscard]] std::expected<void, store_error> put(std::string_view key, std::span<const std::byte> value);
    /** Persist a bounded batch atomically. */
    [[nodiscard]] std::expected<void, store_error> write_batch(std::span<const store_entry> entries);
    /** Remove a key if present. */
    [[nodiscard]] std::expected<void, store_error> erase(std::string_view key);
    /** Return at most `limit` entries whose keys start with `prefix`. */
    [[nodiscard]] std::expected<std::vector<store_entry>, store_error> scan_prefix(std::string_view prefix, std::size_t limit) const;
    /** Return the immutable limits configured for this store. */
    [[nodiscard]] const store_limits& limits() const noexcept;

  private:
    struct implementation;
    std::unique_ptr<implementation> implementation_;
};

static_assert(storage_policy<rocksdb_store>);
#endif

} // namespace fyg

#endif // FYG_ROCKSDB_STORE_HPP