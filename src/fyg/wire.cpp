#include <fyg/wire.hpp>

#include <array>
#include <limits>
#include <utility>

namespace fyg {
namespace {

inline constexpr std::uint32_t magic = 0x46594731;

template<class Integer> // add a std concept
void append_integer(byte_buffer& bytes, Integer value) {
    // isn't there a better way to do this big endian encoding using C++ standard ?
    for (std::size_t index = sizeof(Integer); index > 0; --index) {
        const auto shift = static_cast<unsigned>((index - 1) * 8);
        bytes.push_back(static_cast<std::byte>((value >> shift) & 0xff));
    }
}

void append_node_id(byte_buffer& bytes, const node_id& id) {
    for (const auto byte : id.bytes()) {
        bytes.push_back(static_cast<std::byte>(byte));
    }
}

template<class Integer> // add a std concept
Integer read_integer(std::span<const std::byte> bytes, std::size_t& offset) {
    Integer result {};
    for (std::size_t index = 0; index < sizeof(Integer); ++index) {
        result = static_cast<Integer>((result << 8) | std::to_integer<std::uint8_t>(bytes[offset++]));
    }
    return result;
}

node_id read_node_id(std::span<const std::byte> bytes, std::size_t& offset) {
    node_id::storage_type id {};
    for (auto& byte : id) {
        byte = std::to_integer<std::uint8_t>(bytes[offset++]);
    }
    return node_id {id};
}

bool valid_kind(frame_kind kind) {
    switch (kind) {
        case frame_kind::hello:
        case frame_kind::link_state:
        case frame_kind::capability_state:
        case frame_kind::routed_message:
        case frame_kind::delivery_ack:
        case frame_kind::location_probe:
        case frame_kind::location_probe_response:
        case frame_kind::service_request:
        case frame_kind::service_response: return true;
        default: return false;
    }
}

} // namespace

std::expected<byte_buffer, frame_error> encode_frame(const wire_frame& frame, std::size_t max_frame_size) {
    if (!valid_kind(frame.kind)) {
        return std::unexpected(frame_error::invalid_kind);
    }
    if (frame.source.is_broadcast() || frame.incarnation == 0) {
        return std::unexpected(frame_error::invalid_identity);
    }
    if (max_frame_size < wire_header_size || frame.payload.size() > std::numeric_limits<std::uint32_t>::max()
        || frame.payload.size() > max_frame_size - wire_header_size) {
        return std::unexpected(frame_error::too_large);
    }

    byte_buffer bytes;
    bytes.reserve(wire_header_size + frame.payload.size());
    append_integer(bytes, magic);
    append_integer(bytes, wire_protocol_version);
    append_integer(bytes, static_cast<std::uint8_t>(frame.kind));
    append_node_id(bytes, frame.source);
    append_node_id(bytes, frame.destination);
    append_integer(bytes, frame.incarnation);
    append_integer(bytes, frame.sequence);
    append_integer(bytes, frame.hop_limit);
    append_integer(bytes, static_cast<std::uint32_t>(frame.payload.size()));
    bytes.insert(bytes.end(), frame.payload.begin(), frame.payload.end());
    return {bytes};
}

std::expected<wire_frame, frame_error> decode_frame(std::span<const std::byte> bytes, std::size_t max_frame_size) {
    if (bytes.size() > max_frame_size) {
        return std::unexpected(frame_error::too_large);
    }
    if (bytes.size() < wire_header_size) {
        return std::unexpected(frame_error::too_small);
    }

    std::size_t offset {};
    if (read_integer<std::uint32_t>(bytes, offset) != magic) {
        return std::unexpected(frame_error::bad_magic);
    }
    if (read_integer<std::uint8_t>(bytes, offset) != wire_protocol_version) {
        return std::unexpected(frame_error::unsupported_version);
    }

    const auto kind = static_cast<frame_kind>(read_integer<std::uint8_t>(bytes, offset));
    if (!valid_kind(kind)) {
        return std::unexpected(frame_error::invalid_kind);
    }

    wire_frame frame;
    frame.kind              = kind;
    frame.source            = read_node_id(bytes, offset);
    frame.destination       = read_node_id(bytes, offset);
    frame.incarnation       = read_integer<std::uint64_t>(bytes, offset);
    frame.sequence          = read_integer<std::uint64_t>(bytes, offset);
    frame.hop_limit         = read_integer<std::uint8_t>(bytes, offset);
    const auto payload_size = read_integer<std::uint32_t>(bytes, offset);
    if (frame.source.is_broadcast() || frame.incarnation == 0) {
        return std::unexpected(frame_error::invalid_identity);
    }
    if (payload_size != bytes.size() - offset) {
        return std::unexpected(frame_error::invalid_payload_length);
    }
    frame.payload.assign(bytes.begin() + static_cast<std::ptrdiff_t>(offset), bytes.end());
    return frame;
}

} // namespace fyg