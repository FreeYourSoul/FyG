#include <fyg/rocksdb_store.hpp>

#include <algorithm>
#include <cstring>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/write_batch.h>

namespace fyg {

struct rocksdb_store::implementation {
    std::unique_ptr<rocksdb::DB> db;
    store_limits limits;
    std::mutex mutex;
};

namespace {

bool valid_key(std::string_view key, const store_limits& limits) { return !key.empty() && key.size() <= limits.max_key_size; }

std::string as_string(std::span<const std::byte> value) {
    std::string result(value.size(), '\0');
    if (!value.empty()) {
        std::memcpy(result.data(), value.data(), value.size());
    }
    return result;
}

} // namespace

rocksdb_store::rocksdb_store(std::string path, store_limits limits)
    : implementation_(std::make_unique<implementation>()) {
    if (path.empty() || !limits.valid()) {
        throw std::invalid_argument("FyG RocksDB path and limits must be valid");
    }

    rocksdb::Options options;
    options.create_if_missing = true;
    rocksdb::DB* db {};
    const auto status = rocksdb::DB::Open(options, path, &db);
    if (!status.ok()) {
        throw std::runtime_error("Failed to open FyG RocksDB store: " + status.ToString());
    }
    implementation_->db.reset(db);
    implementation_->limits = limits;
}

rocksdb_store::~rocksdb_store()                                   = default;
rocksdb_store::rocksdb_store(rocksdb_store&&) noexcept            = default;
rocksdb_store& rocksdb_store::operator=(rocksdb_store&&) noexcept = default;

std::expected<std::optional<byte_buffer>, store_error> rocksdb_store::get(std::string_view key) const {
    if (!valid_key(key, implementation_->limits)) {
        return std::unexpected(store_error::invalid_argument);
    }

    std::string value;
    const auto status = implementation_->db->Get(rocksdb::ReadOptions {}, rocksdb::Slice(key.data(), key.size()), &value);
    if (status.IsNotFound()) {
        return std::optional<byte_buffer> {};
    }
    if (!status.ok()) {
        return std::unexpected(store_error::io_error);
    }
    if (value.size() > implementation_->limits.max_value_size) {
        return std::unexpected(store_error::limit_exceeded);
    }

    byte_buffer bytes(value.size());
    if (!value.empty()) {
        std::memcpy(bytes.data(), value.data(), value.size());
    }
    return std::optional<byte_buffer> {std::move(bytes)};
}

std::expected<void, store_error> rocksdb_store::put(std::string_view key, std::span<const std::byte> value) {
    const store_entry entry {std::string(key), byte_buffer(value.begin(), value.end())};
    return write_batch(std::span<const store_entry>(&entry, 1));
}

std::expected<void, store_error> rocksdb_store::write_batch(std::span<const store_entry> entries) {
    if (entries.size() > implementation_->limits.max_batch_entries) {
        return std::unexpected(store_error::limit_exceeded);
    }
    if (entries.empty()) {
        return {};
    }

    std::lock_guard lock(implementation_->mutex);

    std::map<std::string, const store_entry*, std::less<>> updates;
    for (const auto& entry : entries) {
        if (!valid_key(entry.key, implementation_->limits)) {
            return std::unexpected(store_error::invalid_argument);
        }
        if (entry.value.size() > implementation_->limits.max_value_size) {
            return std::unexpected(store_error::limit_exceeded);
        }
        updates.insert_or_assign(entry.key, &entry);
    }

    std::set<std::string, std::less<>> existing_updates;
    std::size_t entry_count {};
    std::size_t total_bytes {};
    std::unique_ptr<rocksdb::Iterator> iterator(implementation_->db->NewIterator(rocksdb::ReadOptions {}));
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
        const auto key_size   = iterator->key().size();
        const auto value_size = iterator->value().size();
        if (key_size == 0 || key_size > implementation_->limits.max_key_size || value_size > implementation_->limits.max_value_size) {
            return std::unexpected(store_error::limit_exceeded);
        }
        if (++entry_count > implementation_->limits.max_entries) {
            return std::unexpected(store_error::limit_exceeded);
        }

        const auto key                  = iterator->key().ToString();
        const auto update               = updates.find(key);
        const auto effective_value_size = update == updates.end() ? value_size : update->second->value.size();
        if (key_size > implementation_->limits.max_total_bytes
            || effective_value_size > implementation_->limits.max_total_bytes - key_size) {
            return std::unexpected(store_error::limit_exceeded);
        }
        const auto entry_size = key_size + effective_value_size;
        if (entry_size > implementation_->limits.max_total_bytes - total_bytes) {
            return std::unexpected(store_error::limit_exceeded);
        }
        total_bytes += entry_size;
        if (update != updates.end()) {
            existing_updates.insert(key);
        }
    }
    if (!iterator->status().ok()) {
        return std::unexpected(store_error::io_error);
    }

    for (const auto& [key, entry] : updates) {
        if (existing_updates.contains(key)) {
            continue;
        }
        if (++entry_count > implementation_->limits.max_entries || key.size() > implementation_->limits.max_total_bytes
            || entry->value.size() > implementation_->limits.max_total_bytes - key.size()) {
            return std::unexpected(store_error::limit_exceeded);
        }
        const auto entry_size = key.size() + entry->value.size();
        if (entry_size > implementation_->limits.max_total_bytes - total_bytes) {
            return std::unexpected(store_error::limit_exceeded);
        }
        total_bytes += entry_size;
    }

    rocksdb::WriteBatch batch;
    for (const auto& entry : entries) {
        const auto value = as_string(entry.value);
        batch.Put(rocksdb::Slice(entry.key), rocksdb::Slice(value));
    }

    const auto status = implementation_->db->Write(rocksdb::WriteOptions {}, &batch);
    if (!status.ok()) {
        return std::unexpected(store_error::io_error);
    }
    return {};
}

std::expected<void, store_error> rocksdb_store::erase(std::string_view key) {
    if (!valid_key(key, implementation_->limits)) {
        return std::unexpected(store_error::invalid_argument);
    }
    std::lock_guard lock(implementation_->mutex);
    const auto status = implementation_->db->Delete(rocksdb::WriteOptions {}, rocksdb::Slice(key.data(), key.size()));
    if (!status.ok()) {
        return std::unexpected(store_error::io_error);
    }
    return {};
}

std::expected<std::vector<store_entry>, store_error> rocksdb_store::scan_prefix(std::string_view prefix, std::size_t limit) const {
    if (limit > implementation_->limits.max_scan_results) {
        return std::unexpected(store_error::limit_exceeded);
    }

    std::vector<store_entry> entries;
    entries.reserve(limit);
    std::unique_ptr<rocksdb::Iterator> iterator(implementation_->db->NewIterator(rocksdb::ReadOptions {}));
    const rocksdb::Slice prefix_slice(prefix.data(), prefix.size());
    for (iterator->Seek(prefix_slice); iterator->Valid() && entries.size() < limit; iterator->Next()) {
        if (iterator->key().size() == 0 || iterator->key().size() > implementation_->limits.max_key_size) {
            return std::unexpected(store_error::limit_exceeded);
        }
        const auto key = iterator->key().ToString();
        if (!std::string_view(key).starts_with(prefix)) {
            break;
        }
        const auto value = iterator->value().ToString();
        if (value.size() > implementation_->limits.max_value_size) {
            return std::unexpected(store_error::limit_exceeded);
        }
        byte_buffer bytes(value.size());
        if (!value.empty()) {
            std::memcpy(bytes.data(), value.data(), value.size());
        }
        entries.push_back(store_entry {key, std::move(bytes)});
    }
    if (!iterator->status().ok()) {
        return std::unexpected(store_error::io_error);
    }
    return entries;
}

const store_limits& rocksdb_store::limits() const noexcept { return implementation_->limits; }

} // namespace fyg