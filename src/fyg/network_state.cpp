#include <fyg/network_state.hpp>

#include <algorithm>
#include <limits>
#include <set>
#include <stdexcept>
#include <utility>

#include <fyg/wire.hpp>

namespace fyg {
namespace {

inline constexpr std::uint8_t advertisement_version = 1;

void append_byte(byte_buffer& payload, std::uint8_t value) { payload.push_back(static_cast<std::byte>(value)); }

void append_u16(byte_buffer& payload, std::uint16_t value) {
    append_byte(payload, static_cast<std::uint8_t>(value >> 8));
    append_byte(payload, static_cast<std::uint8_t>(value & 0xff));
}

void append_node_id(byte_buffer& payload, node_id id) {
    for (const auto byte : id.bytes()) {
        append_byte(payload, byte);
    }
}

std::uint8_t read_byte(std::span<const std::byte> payload, std::size_t& offset) { return std::to_integer<std::uint8_t>(payload[offset++]); }

std::uint16_t read_u16(std::span<const std::byte> payload, std::size_t& offset) {
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(read_byte(payload, offset)) << 8) | read_byte(payload, offset));
}

node_id read_node_id(std::span<const std::byte> payload, std::size_t& offset) {
    node_id::storage_type bytes {};
    for (auto& byte : bytes) {
        byte = read_byte(payload, offset);
    }
    return node_id {bytes};
}

std::size_t max_payload_size(const resource_limits& limits) {
    return limits.max_frame_size > wire_header_size ? limits.max_frame_size - wire_header_size : 0;
}

bool valid_kind(capability_kind kind) { return kind == capability_kind::event || kind == capability_kind::service; }

bool append_string(byte_buffer& payload, const std::string& value, std::size_t max_size) {
    if (value.size() > std::numeric_limits<std::uint16_t>::max() || payload.size() > max_size
        || max_size - payload.size() < sizeof(std::uint16_t) || value.size() > max_size - payload.size() - sizeof(std::uint16_t)) {
        return false;
    }
    append_u16(payload, static_cast<std::uint16_t>(value.size()));
    for (const auto character : value) {
        append_byte(payload, static_cast<std::uint8_t>(character));
    }
    return true;
}

std::expected<std::string, state_error> read_string(std::span<const std::byte> payload, std::size_t& offset) {
    if (payload.size() - offset < sizeof(std::uint16_t)) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    const auto size = read_u16(payload, offset);
    if (size > payload.size() - offset) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    std::string value;
    value.reserve(size);
    for (std::size_t index = 0; index < size; ++index) {
        value.push_back(static_cast<char>(read_byte(payload, offset)));
    }
    return value;
}

} // namespace

network_state::network_state(resource_limits limits)
    : limits_(limits) {
    if (!limits_.valid()) {
        throw std::invalid_argument("FyG network state limits must be valid");
    }
}

std::expected<update_result, state_error> network_state::update_links(node_identity identity, std::uint64_t sequence,
                                                                      std::span<const node_id> links, monotonic_time now) {
    if (sequence == 0 || links.size() > limits_.max_peers || links.size() > std::numeric_limits<std::uint16_t>::max()) {
        return std::unexpected(state_error::limit_exceeded);
    }
    std::set<node_id, node_id_less> unique_links;
    for (const auto link : links) {
        if (link.is_broadcast() || link == identity.id || !unique_links.insert(link).second) {
            return std::unexpected(state_error::invalid_advertisement);
        }
    }

    auto prepared = prepare(identity);
    if (!prepared) {
        return std::unexpected(prepared.error());
    }
    auto& entry = *prepared->entry;
    if (!prepared->new_incarnation && identity.incarnation < entry.identity.incarnation) {
        return update_result::stale_incarnation;
    }
    if (!prepared->new_incarnation && sequence <= entry.link_sequence) {
        return update_result::duplicate;
    }

    entry.identity      = identity;
    entry.link_sequence = sequence;
    entry.links.assign(links.begin(), links.end());
    entry.links_updated = now;
    entry.links_stale   = false;
    return prepared->new_incarnation ? update_result::new_incarnation : update_result::applied;
}

std::expected<update_result, state_error> network_state::update_capabilities(node_identity identity, std::uint64_t sequence,
                                                                             std::span<const capability_descriptor> capabilities,
                                                                             monotonic_time now) {
    if (sequence == 0 || capabilities.size() > limits_.max_capabilities
        || capabilities.size() > std::numeric_limits<std::uint16_t>::max()) {
        return std::unexpected(state_error::limit_exceeded);
    }
    for (std::size_t index = 0; index < capabilities.size(); ++index) {
        if (!valid_capability(capabilities[index])) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        if (std::find(capabilities.begin(), capabilities.begin() + static_cast<std::ptrdiff_t>(index), capabilities[index])
            != capabilities.begin() + static_cast<std::ptrdiff_t>(index)) {
            return std::unexpected(state_error::invalid_advertisement);
        }
    }

    auto prepared = prepare(identity);
    if (!prepared) {
        return std::unexpected(prepared.error());
    }
    auto& entry = *prepared->entry;
    if (!prepared->new_incarnation && identity.incarnation < entry.identity.incarnation) {
        return update_result::stale_incarnation;
    }
    if (!prepared->new_incarnation && sequence <= entry.capability_sequence) {
        return update_result::duplicate;
    }

    entry.identity            = identity;
    entry.capability_sequence = sequence;
    entry.capabilities.assign(capabilities.begin(), capabilities.end());
    entry.capabilities_updated = now;
    entry.capabilities_stale   = false;
    return prepared->new_incarnation ? update_result::new_incarnation : update_result::applied;
}

void network_state::expire(monotonic_time now) {
    for (auto& [id, entry] : entries_) {
        (void) id;
        if (!entry.links_stale && now >= entry.links_updated && now - entry.links_updated >= limits_.state_expiry) {
            entry.links_stale = true;
        }
        if (!entry.capabilities_stale && now >= entry.capabilities_updated && now - entry.capabilities_updated >= limits_.state_expiry) {
            entry.capabilities_stale = true;
        }
    }
}

void network_state::mark_all_stale() noexcept {
    for (auto& [id, entry] : entries_) {
        (void) id;
        entry.links_stale        = true;
        entry.capabilities_stale = true;
    }
}

const node_advertisement* network_state::find(node_id id) const noexcept {
    const auto entry = entries_.find(id);
    return entry == entries_.end() ? nullptr : &entry->second;
}

std::expected<network_state::prepared_entry, state_error> network_state::prepare(node_identity identity) {
    if (!identity.valid()) {
        return std::unexpected(state_error::invalid_identity);
    }

    auto found = entries_.find(identity.id);
    if (found == entries_.end()) {
        if (entries_.size() >= limits_.max_graph_entries) {
            return std::unexpected(state_error::limit_exceeded);
        }
        auto [inserted, created] = entries_.try_emplace(identity.id);
        (void) created;
        inserted->second.identity = identity;
        return prepared_entry {.entry = &inserted->second, .new_incarnation = true};
    }

    if (identity.incarnation < found->second.identity.incarnation) {
        return prepared_entry {.entry = &found->second, .new_incarnation = false};
    }
    if (identity.incarnation > found->second.identity.incarnation) {
        found->second = node_advertisement {.identity = identity};
        return prepared_entry {.entry = &found->second, .new_incarnation = true};
    }
    return prepared_entry {.entry = &found->second, .new_incarnation = false};
}

bool network_state::valid_capability(const capability_descriptor& capability) const noexcept {
    const auto max_field_size = std::numeric_limits<std::uint16_t>::max();
    return valid_kind(capability.kind) && !capability.name.empty() && capability.name.size() <= max_field_size
        && capability.version.size() <= max_field_size && capability.schema.size() <= max_field_size
        && capability.response_schema.size() <= max_field_size;
}

std::expected<byte_buffer, state_error> encode_link_advertisement(std::span<const node_id> links, const resource_limits& limits) {
    if (links.size() > limits.max_peers || links.size() > std::numeric_limits<std::uint16_t>::max()
        || 3 + links.size() * node_id_size > max_payload_size(limits)) {
        return std::unexpected(state_error::limit_exceeded);
    }
    std::set<node_id, node_id_less> unique_links;
    byte_buffer payload;
    payload.reserve(3 + links.size() * node_id_size);
    append_byte(payload, advertisement_version);
    append_u16(payload, static_cast<std::uint16_t>(links.size()));
    for (const auto link : links) {
        if (link.is_broadcast() || !unique_links.insert(link).second) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        append_node_id(payload, link);
    }
    return payload;
}

std::expected<std::vector<node_id>, state_error> decode_link_advertisement(std::span<const std::byte> payload,
                                                                           const resource_limits& limits) {
    if (payload.size() < 3 || payload.size() > max_payload_size(limits)) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    std::size_t offset {};
    if (read_byte(payload, offset) != advertisement_version) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    const auto count = read_u16(payload, offset);
    if (count > limits.max_peers || payload.size() != 3 + static_cast<std::size_t>(count) * node_id_size) {
        return std::unexpected(state_error::limit_exceeded);
    }
    std::vector<node_id> links;
    links.reserve(count);
    std::set<node_id, node_id_less> unique_links;
    for (std::size_t index = 0; index < count; ++index) {
        const auto id = read_node_id(payload, offset);
        if (id.is_broadcast() || !unique_links.insert(id).second) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        links.push_back(id);
    }
    return links;
}

std::expected<byte_buffer, state_error> encode_capability_advertisement(std::span<const capability_descriptor> capabilities,
                                                                        const resource_limits& limits) {
    const auto max_size = max_payload_size(limits);
    if (capabilities.size() > limits.max_capabilities || capabilities.size() > std::numeric_limits<std::uint16_t>::max() || max_size < 3) {
        return std::unexpected(state_error::limit_exceeded);
    }

    byte_buffer payload;
    payload.reserve(std::min(max_size, std::size_t {256}));
    append_byte(payload, advertisement_version);
    append_u16(payload, static_cast<std::uint16_t>(capabilities.size()));
    for (std::size_t index = 0; index < capabilities.size(); ++index) {
        const auto& capability = capabilities[index];
        if (!valid_kind(capability.kind) || capability.name.empty()) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        if (std::find(capabilities.begin(), capabilities.begin() + static_cast<std::ptrdiff_t>(index), capability)
            != capabilities.begin() + static_cast<std::ptrdiff_t>(index)) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        append_byte(payload, static_cast<std::uint8_t>(capability.kind));
        if (!append_string(payload, capability.name, max_size) || !append_string(payload, capability.version, max_size)
            || !append_string(payload, capability.schema, max_size) || !append_string(payload, capability.response_schema, max_size)) {
            return std::unexpected(state_error::limit_exceeded);
        }
    }
    return payload;
}

std::expected<std::vector<capability_descriptor>, state_error> decode_capability_advertisement(std::span<const std::byte> payload,
                                                                                               const resource_limits& limits) {
    if (payload.size() < 3 || payload.size() > max_payload_size(limits)) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    std::size_t offset {};
    if (read_byte(payload, offset) != advertisement_version) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    const auto count = read_u16(payload, offset);
    if (count > limits.max_capabilities) {
        return std::unexpected(state_error::limit_exceeded);
    }

    std::vector<capability_descriptor> capabilities;
    capabilities.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
        if (offset >= payload.size()) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        const auto kind      = static_cast<capability_kind>(read_byte(payload, offset));
        auto name            = read_string(payload, offset);
        auto version         = read_string(payload, offset);
        auto schema          = read_string(payload, offset);
        auto response_schema = read_string(payload, offset);
        if (!name || !version || !schema || !response_schema || name->empty() || !valid_kind(kind)) {
            return std::unexpected(state_error::invalid_advertisement);
        }
        capabilities.push_back(
            capability_descriptor {kind, std::move(*name), std::move(*version), std::move(*schema), std::move(*response_schema)});
    }
    if (offset != payload.size()) {
        return std::unexpected(state_error::invalid_advertisement);
    }
    return capabilities;
}

} // namespace fyg