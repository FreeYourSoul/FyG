#ifndef FYG_LIMITS_HPP
#define FYG_LIMITS_HPP

#include <chrono>
#include <cstddef>
#include <cstdint>

namespace fyg {

/** Resource ceilings shared by protocol, discovery, routing, and event-loop policies. */
struct resource_limits {
    std::size_t max_frame_size {4096};
    std::size_t max_endpoint_size {256};
    std::size_t max_transport_events_per_poll {64};
    std::size_t max_peers {32};
    std::size_t max_graph_entries {256};
    std::size_t max_capabilities {128};
    std::size_t max_queued_frames {64};
    std::uint8_t max_route_hops {16};
    std::uint8_t max_probe_hops {8};
    std::chrono::milliseconds state_expiry {30000};
    std::chrono::milliseconds admission_timeout {2000};
    std::chrono::milliseconds probe_timeout {2000};

    /** Return whether every configured ceiling is positive. */
    [[nodiscard]] constexpr bool valid() const noexcept {
        return max_frame_size > 0 && max_endpoint_size > 0 && max_transport_events_per_poll > 0 && max_peers > 0 && max_graph_entries > 0
            && max_capabilities > 0 && max_queued_frames > 0 && max_route_hops > 0 && max_probe_hops > 0 && state_expiry.count() > 0
            && admission_timeout.count() > 0 && probe_timeout.count() > 0;
    }
};

} // namespace fyg

#endif // FYG_LIMITS_HPP