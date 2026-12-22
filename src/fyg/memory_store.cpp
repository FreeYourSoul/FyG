#include <fyg/memory_store.hpp>

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace fyg {

memory_store::memory_store(store_limits limits)
    : limits_(limits) {
    if (!limits_.valid()) {
        throw std::invalid_argument("FyG store limits must all be nonzero");
    }
}

std::expected<std::optional<byte_buffer>, store_error> memory_store::get(std::string_view key) const {
    if (!valid_key(key)) {
        return std::unexpected(store_error::invalid_argument);
    }
    const auto found = entries_.find(key);
    if (found == entries_.end()) {
        return std::optional<byte_buffer> {};
    }
    return std::optional {found->second};
}

std::expected<void, store_error> memory_store::put(std::string_view key, std::span<const std::byte> value) {
    store_entry entry {std::string(key), byte_buffer(value.begin(), value.end())};
    return write_batch(std::span<const store_entry>(&entry, 1));
}

std::expected<void, store_error> memory_store::write_batch(std::span<const store_entry> entries) {
    if (entries.size() > limits_.max_batch_entries) {
        return std::unexpected(store_error::limit_exceeded);
    }

    auto updated       = entries_;
    auto updated_bytes = bytes_used_;
    for (const auto& entry : entries) {
        if (!valid_key(entry.key)) {
            return std::unexpected(store_error::invalid_argument);
        }
        if (entry.value.size() > limits_.max_value_size || entry.key.size() > limits_.max_total_bytes
            || entry.value.size() > limits_.max_total_bytes - entry.key.size()) {
            return std::unexpected(store_error::limit_exceeded);
        }

        if (const auto old = updated.find(entry.key); old != updated.end()) {
            updated_bytes -= old->first.size() + old->second.size();
        }
        const auto entry_size = entry.key.size() + entry.value.size();
        if (entry_size > limits_.max_total_bytes - updated_bytes) {
            return std::unexpected(store_error::limit_exceeded);
        }
        updated_bytes += entry_size;
        updated.insert_or_assign(entry.key, entry.value);
        if (updated.size() > limits_.max_entries) {
            return std::unexpected(store_error::limit_exceeded);
        }
    }

    entries_.swap(updated);
    bytes_used_ = updated_bytes;
    return {};
}

std::expected<void, store_error> memory_store::erase(std::string_view key) {
    if (!valid_key(key)) {
        return std::unexpected(store_error::invalid_argument);
    }
    if (const auto found = entries_.find(key); found != entries_.end()) {
        bytes_used_ -= found->first.size() + found->second.size();
        entries_.erase(found);
    }
    return {};
}

std::expected<std::vector<store_entry>, store_error> memory_store::scan_prefix(std::string_view prefix, std::size_t limit) const {
    if (limit > limits_.max_scan_results) {
        return std::unexpected(store_error::limit_exceeded);
    }

    std::vector<store_entry> result;
    result.reserve(std::min(limit, entries_.size()));
    auto entry = entries_.lower_bound(prefix);
    while (entry != entries_.end() && result.size() < limit && entry->first.starts_with(prefix)) {
        result.push_back(store_entry {entry->first, entry->second});
        entry = std::next(entry);
    }
    return result;
}

bool memory_store::valid_key(std::string_view key) const noexcept { return !key.empty() && key.size() <= limits_.max_key_size; }

} // namespace fyg