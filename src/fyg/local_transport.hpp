#ifndef FYG_LOCAL_TRANSPORT_HPP
#define FYG_LOCAL_TRANSPORT_HPP

#include <chrono>
#include <cstddef>
#include <expected>
#include <filesystem>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include <fyg/transport.hpp>

namespace fyg {

/** @brief Resource limits and timing for the per-user local-process transport. */
struct local_transport_options {
    /** @brief Shared private directory used to discover endpoints; empty selects the user runtime directory. */
    std::filesystem::path discovery_directory;
    /** @brief Maximum simultaneous and discovered peer endpoints. */
    std::size_t max_peers {16};
    /** @brief Maximum queued transport events, including complete received frames. */
    std::size_t max_queued_events {128};
    /** @brief Maximum complete frames waiting to be written to one peer. */
    std::size_t max_queued_frames_per_peer {64};
    /** @brief Maximum bytes waiting in one peer's outgoing queue, including the length prefix. */
    std::size_t max_queued_bytes_per_peer {256 * 1024};
    /** @brief Maximum size of one complete FyG frame. */
    std::size_t max_frame_size {4096};
    /** @brief Maximum directory entries inspected during one caller-driven poll. */
    std::size_t max_discovery_entries_per_poll {32};
    /** @brief Delay between full scans of the discovery directory. */
    std::chrono::milliseconds discovery_interval {100};
    /** @brief Delay before retrying a failed peer connection. */
    std::chrono::milliseconds reconnect_interval {500};
    /** @brief Deadline for completing a local socket connection preface. */
    std::chrono::milliseconds handshake_timeout {3000};
};

/**
 * @brief Linux same-user process transport using discovered AF_UNIX stream sockets.
 *
 * The transport automatically discovers endpoints in a private per-user
 * directory and establishes at most one ordered connection to each endpoint.
 * `poll()` performs bounded, nonblocking I/O; no background thread is used.
 * On non-Linux platforms, `start()` returns `transport_error::unavailable`.
 *
 * This transport restricts socket access to the current OS user. It does not
 * authenticate FyG node IDs or replace the application's admission policy.
 */
class local_transport {
  public:
    /** @brief Construct a transport with the supplied resource ceilings. */
    explicit local_transport(local_transport_options options = {});
    ~local_transport();

    local_transport(local_transport&&) noexcept;
    local_transport& operator=(local_transport&&) noexcept;
    local_transport(const local_transport&)            = delete;
    local_transport& operator=(const local_transport&) = delete;

    /**
     * @brief Create the private endpoint and begin automatic discovery.
     * @return An error if the directory, socket, or configuration is unavailable.
     */
    [[nodiscard]] std::expected<void, transport_error> start();

    /**
     * @brief Advance discovery and nonblocking socket I/O.
     * @param now Current value from the node's monotonic clock.
     * @param event_limit Maximum events returned by this call.
     * @return Up to `event_limit` queued discovery, lifecycle, frame, and error events.
     */
    [[nodiscard]] std::vector<transport_event> poll(monotonic_time now, std::size_t event_limit);

    /**
     * @brief Queue one complete FyG frame for an established peer endpoint.
     * @param endpoint The transport-local endpoint ID from a peer event.
     * @param frame Complete encoded FyG frame bytes.
     * @return An error if the transport is stopped, the peer is unknown, or a configured limit is exceeded.
     */
    [[nodiscard]] std::expected<void, transport_error> send(std::string_view endpoint, std::span<const std::byte> frame);

    /** @brief Close sockets, remove this process's discovery entry, and release queued state. */
    void stop() noexcept;

  private:
    struct implementation;
    std::unique_ptr<implementation> implementation_;
};

} // namespace fyg

#endif // FYG_LOCAL_TRANSPORT_HPP