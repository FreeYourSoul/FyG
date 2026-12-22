#ifndef FYG_APPLICATION_HPP
#define FYG_APPLICATION_HPP

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include <fyg/identity.hpp>
#include <fyg/network_state.hpp>
#include <fyg/storage.hpp>

namespace fyg {

/** Application event type advertised by a node; it describes a schema, not event history. */
struct event_descriptor {
    std::string name;
    std::string version;
    std::string schema;
};

/** Request/response service type advertised by a node. */
struct service_descriptor {
    std::string name;
    std::string version;
    std::string request_schema;
    std::string response_schema;
};

/** Callback used by a service handler to complete its request, possibly from another thread. */
using service_response_callback = std::function<void(byte_buffer)>;

/** Application service handler; it may complete the response later through the callback. */
using service_handler = std::function<void(byte_buffer, service_response_callback)>;

/** One event type in a local catalog snapshot, including its provider and freshness. */
struct available_event {
    node_id provider;
    event_descriptor descriptor;
    bool stale {};
};

/** Event catalog result with explicit freshness and completeness indicators. */
struct event_catalog_snapshot {
    std::vector<available_event> events;
    bool may_be_incomplete {};
    bool may_be_stale {};
};

/** A message delivered to the local application by a FyG node. */
struct received_message {
    node_id source;
    std::uint64_t incarnation {};
    std::uint64_t sequence {};
    byte_buffer payload;
};

enum class delivery_status {
    delivered,
    no_route,
    deadline_expired,
    transport_failure,
    resource_limit,
    delivery_uncertain,
};

/** Result of executing a service after the request reached its advertised node. */
enum class service_status : std::uint8_t {
    success,
    not_found,
    handler_failure,
    resource_limit,
    response_too_large,
    route_unavailable,
};

/** A direct link loss reported by the node at one endpoint. */
struct reported_link_failure {
    node_id observer;
    node_id lost_peer;
};

/** One reachable peer's response to a bounded live location probe. */
struct probe_observation {
    node_id observer;
    bool destination_reached {};
    std::optional<reported_link_failure> reported_failure;
};

/** Asynchronous send completion, with last-known route and only directly observed failures. */
struct send_result {
    delivery_status status {delivery_status::delivery_uncertain};
    node_id destination;
    std::vector<node_id> last_known_route;
    std::vector<probe_observation> observations;
    std::optional<reported_link_failure> failure_location;
    bool failure_location_unknown {true};
};

/** Asynchronous result of invoking a remote FyG service. */
struct service_result {
    delivery_status status {delivery_status::delivery_uncertain};
    service_status service_code {service_status::success};
    node_id destination;
    byte_buffer response;
    std::vector<node_id> last_known_route;
    std::vector<probe_observation> observations;
    std::optional<reported_link_failure> failure_location;
    bool failure_location_unknown {true};
};

} // namespace fyg

#endif // FYG_APPLICATION_HPP