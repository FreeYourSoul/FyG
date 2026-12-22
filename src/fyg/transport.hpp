#ifndef FYG_TRANSPORT_HPP
#define FYG_TRANSPORT_HPP

#include <chrono>
#include <concepts>
#include <cstddef>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <fyg/storage.hpp>

namespace fyg {

/** Clock type used by the caller-driven node event loop. */
using monotonic_time = std::chrono::steady_clock::time_point;

/** Failures reported synchronously or in a queued transport error event. */
enum class transport_error {
    unavailable,
    io_error,
    invalid_peer,
    backpressure,
    /** The transport configuration violates an adapter's requirements. */
    invalid_configuration,
    /** The operating system or user denied the requested operation. */
    permission_denied,
    /** The adapter cannot perform a required radio role or role combination. */
    unsupported_role,
};

enum class transport_event_kind {
    /** A candidate was discovered; no connection or ability to send is implied. */
    peer_discovered,
    /** A peer link is ready for ordered sends and receives. */
    peer_connected,
    /** A previously connected peer link is no longer available. */
    peer_disconnected,
    /** A complete frame arrived on a connected link. */
    frame_received,
    /** An asynchronously discovered transport or peer-specific failure. */
    error,
};

/** One queued discovery, link-lifecycle, frame, or asynchronous error event. */
struct transport_event {
    /** Kind of discovery, connection, disconnection, receive, or error event. */
    transport_event_kind kind {transport_event_kind::peer_discovered};
    /** Transport-local endpoint identifier; may be empty only for a transport-wide error. */
    std::string endpoint;
    /** Complete encoded FyG frame for `frame_received`, otherwise empty. */
    byte_buffer frame;
    /** Required for `error` events and absent for all other events. */
    std::optional<transport_error> error;
};

/**
 * Compile-time contract for nonblocking transports composed into a node.
 * Discovery and connection establishment are transport-driven. Queue `peer_connected` before
 * receiving frames and only when `send` can accept a handshake. Report asynchronous failures via
 * bounded queued error events, and report lost links separately with `peer_disconnected`.
 * A successful `start` may only mean startup was initiated.
 */
template<class Transport>
concept transport_policy = requires(Transport& transport, monotonic_time now, std::size_t event_limit, std::string_view endpoint,
                                    std::span<const std::byte> frame) {
    { transport.start() } -> std::same_as<std::expected<void, transport_error>>;
    { transport.poll(now, event_limit) } -> std::same_as<std::vector<transport_event>>;
    { transport.send(endpoint, frame) } -> std::same_as<std::expected<void, transport_error>>;
    { transport.stop() } noexcept -> std::same_as<void>;
};

} // namespace fyg

#endif // FYG_TRANSPORT_HPP