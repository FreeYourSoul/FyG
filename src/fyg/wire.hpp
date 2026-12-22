#ifndef FYG_WIRE_HPP
#define FYG_WIRE_HPP

#include <cstddef>
#include <cstdint>
#include <expected>
#include <span>

#include <fyg/identity.hpp>
#include <fyg/storage.hpp>

namespace fyg {

/** Supported application and network-control frame categories. */
enum class frame_kind : std::uint8_t {
    hello                   = 1,
    link_state              = 2,
    capability_state        = 3,
    routed_message          = 4,
    delivery_ack            = 5,
    location_probe          = 6,
    location_probe_response = 7,
    service_request         = 8,
    service_response        = 9,
};

/** Versioned FyG frame envelope; the payload is opaque to this framing layer. */
struct wire_frame {
    /** Semantic category used to interpret the opaque payload. */
    frame_kind kind {frame_kind::hello};
    /** Stable origin node ID; must not be the reserved broadcast value. */
    node_id source {};
    /** Destination node ID, or all-zero for a broadcast control frame. */
    node_id destination {};
    /** Origin process incarnation, nonzero for every frame. */
    std::uint64_t incarnation {};
    /** Origin sequence number used by later duplicate suppression. */
    std::uint64_t sequence {};
    /** Remaining network hops allowed for a forwarded frame. */
    std::uint8_t hop_limit {};
    /** Opaque frame-specific body. */
    byte_buffer payload;
};

enum class frame_error {
    too_small,
    too_large,
    bad_magic,
    unsupported_version,
    invalid_kind,
    invalid_identity,
    invalid_payload_length,
};

inline constexpr std::size_t wire_header_size       = 59;
inline constexpr std::uint8_t wire_protocol_version = 1;

/** Encode a frame in network byte order, rejecting invalid identity or size before allocation. */
[[nodiscard]] std::expected<byte_buffer, frame_error> encode_frame(const wire_frame& frame, std::size_t max_frame_size);

/** Decode one complete bounded frame and reject malformed headers or payload lengths. */
[[nodiscard]] std::expected<wire_frame, frame_error> decode_frame(std::span<const std::byte> bytes, std::size_t max_frame_size);

} // namespace fyg

#endif // FYG_WIRE_HPP