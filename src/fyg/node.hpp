#ifndef FYG_NODE_HPP
#define FYG_NODE_HPP

#include <algorithm>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <expected>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <fyg/admission.hpp>
#include <fyg/application.hpp>
#include <fyg/identity.hpp>
#include <fyg/limits.hpp>
#include <fyg/network_state.hpp>
#include <fyg/storage.hpp>
#include <fyg/transport.hpp>
#include <fyg/wire.hpp>

namespace fyg {

enum class node_error_code {
    already_started,
    not_started,
    transport_start_failed,
    transport_poll_limit_exceeded,
    transport_event_invalid_endpoint,
    transport_frame_too_large,
    transport_send_failed,
    malformed_frame,
    restricted_peer_frame,
    invalid_advertisement,
    peer_limit_exceeded,
    admission_policy_failed,
    storage_failure,
    invalid_snapshot,
    sequence_exhausted,
    invalid_destination,
    message_limit_exceeded,
    payload_too_large,
    /** A transport error event lacks a code, or a non-error event carries one. */
    transport_event_invalid_error,
};

/** An event with the index of the transport policy that produced it. */
struct queued_transport_event {
    std::size_t transport_index {};
    transport_event event;
};

/** A node-operation error, including the transport index when an adapter failed. */
struct node_error {
    node_error_code code {};
    std::size_t transport_index {};
    transport_error transport_code {transport_error::unavailable};
    store_error storage_code {store_error::io_error};
};

/**
 * Policy-composed FyG node foundation.
 *
 * The node owns its storage, admission policy, and all transport policies. The caller drives its
 * nonblocking event loop with `poll`; transport callbacks are represented as queued events.
 */
template<class Store, class Admission, class... Transports>
requires storage_policy<Store> && admission_policy<Admission> && (transport_policy<Transports> && ...)
class node {
    struct endpoint_key {
        std::size_t transport_index {};
        std::string endpoint;
        friend auto operator<=>(const endpoint_key&, const endpoint_key&) = default;
    };

    struct peer_state {
        endpoint_key key;
        node_id claimed_identity {};
        monotonic_time discovered_at {};
        std::uint64_t admission_request {};
        bool hello_sent {};
        bool admission_pending {};
        bool admitted {};
        bool rejected {};
    };

    struct admission_completion {
        std::uint64_t request_id {};
        admission_decision decision {};
    };

    struct admission_completion_queue {
        std::mutex mutex;
        std::deque<admission_completion> results;
        std::size_t capacity {};
    };

    struct message_key {
        node_id source;
        std::uint64_t incarnation {};
        std::uint64_t sequence {};
    };

    struct message_key_less {
        [[nodiscard]] bool operator()(const message_key& lhs, const message_key& rhs) const noexcept {
            if (lhs.source != rhs.source) {
                return node_id_less {}(lhs.source, rhs.source);
            }
            if (lhs.incarnation != rhs.incarnation) {
                return lhs.incarnation < rhs.incarnation;
            }
            return lhs.sequence < rhs.sequence;
        }
    };

    struct pending_delivery {
        std::promise<send_result> promise;
        send_result result;
        monotonic_time deadline {};
        monotonic_time probe_deadline {};
        delivery_status failure_status {delivery_status::delivery_uncertain};
        bool probe_started {};
    };

    struct pending_invocation {
        std::promise<service_result> promise;
        service_result result;
        monotonic_time deadline {};
        monotonic_time probe_deadline {};
        delivery_status failure_status {delivery_status::delivery_uncertain};
        bool probe_started {};
    };

    struct service_completion {
        message_key request;
        byte_buffer response;
    };

    struct service_completion_queue {
        std::mutex mutex;
        std::deque<service_completion> results;
        std::size_t capacity {};
    };

    struct parsed_service_request {
        std::string name;
        std::string version;
        byte_buffer payload;
    };

  public:
    node(node_identity identity, resource_limits limits, Store store, Admission admission, Transports... transports)
        : identity_(identity)
        , limits_(limits)
        , store_(std::move(store))
        , admission_(std::move(admission))
        , transports_(std::move(transports)...)
        , network_state_(limits)
        , admission_completions_(std::make_shared<admission_completion_queue>())
        , service_completions_(std::make_shared<service_completion_queue>()) {
        if (!identity_.valid()) {
            throw std::invalid_argument("FyG node identity must be nonzero and have a nonzero incarnation");
        }
        if (!limits_.valid()) {
            throw std::invalid_argument("FyG resource limits must all be nonzero");
        }
        admission_completions_->capacity = limits_.max_peers;
        service_completions_->capacity = limits_.max_queued_frames;
    }

    ~node() {
        if (started_) {
            stop();
        }
    }

    node(const node&)            = delete;
    node& operator=(const node&) = delete;
    node(node&&)                 = delete;
    node& operator=(node&&)      = delete;

    /** Start each configured transport; already-started policies are stopped on failure. */
    [[nodiscard]] std::expected<void, node_error> start() {
        if (started_) {
            return std::unexpected(node_error {.code = node_error_code::already_started});
        }
        if (!state_restored_) {
            auto result = restore_topology();
            if (!result) {
                return result;
            }
        }
        return start_transport<0>();
    }

    /** Poll all transports once, respecting the aggregate event ceiling and returning asynchronous errors as events. */
    [[nodiscard]] std::expected<std::vector<queued_transport_event>, node_error> poll(monotonic_time now) {
        if (!started_) {
            return std::unexpected(node_error {.code = node_error_code::not_started});
        }
        current_time_ = now;

        std::vector<queued_transport_event> events;
        events.reserve(limits_.max_transport_events_per_poll);
        auto result = poll_transport<0>(now, events);
        if (!result) {
            return std::unexpected(result.error());
        }
        for (auto& queued_event : events) {
            auto handled = handle_transport_event(queued_event, now);
            if (!handled) {
                return std::unexpected(handled.error());
            }
            auto admissions = process_admission_completions(now);
            if (!admissions) {
                return std::unexpected(admissions.error());
            }
            auto services = process_service_completions();
            if (!services) {
                return std::unexpected(services.error());
            }
        }
        auto admissions = process_admission_completions(now);
        if (!admissions) {
            return std::unexpected(admissions.error());
        }
        auto services = process_service_completions();
        if (!services) {
            return std::unexpected(services.error());
        }
        expire_pending_admissions(now);
        network_state_.expire(now);
        process_delivery_deadlines(now);
        process_invocation_deadlines(now);
        process_remote_service_deadlines(now);
        if (!accepted_peers_.empty()) {
            const auto local = network_state_.find(identity_.id);
            if (local == nullptr || local->links_stale || local->capabilities_stale) {
                auto links = publish_local_links(now);
                if (!links) {
                    return std::unexpected(links.error());
                }
                auto capabilities = publish_local_capabilities(now);
                if (!capabilities) {
                    return std::unexpected(capabilities.error());
                }
            }
        }
        return events;
    }

    /** Stop every configured transport. Safe to call more than once. */
    void stop() noexcept {
        if (!started_) {
            return;
        }
        std::apply([](auto&... transport) { (transport.stop(), ...); }, transports_);
        started_ = false;
        for (auto& [sequence, pending] : pending_deliveries_) {
            (void)sequence;
            pending.result.status = delivery_status::delivery_uncertain;
            try {
                pending.promise.set_value(std::move(pending.result));
            } catch (...) {
            }
        }
        for (auto& [sequence, pending] : pending_invocations_) {
            (void)sequence;
            pending.result.status = delivery_status::delivery_uncertain;
            try {
                pending.promise.set_value(std::move(pending.result));
            } catch (...) {
            }
        }
        pending_deliveries_.clear();
        pending_invocations_.clear();
        remote_service_requests_.clear();
        peers_.clear();
        accepted_peers_.clear();
        admission_requests_.clear();
        network_state_.mark_all_stale();
        std::lock_guard lock(admission_completions_->mutex);
        admission_completions_->results.clear();
        std::lock_guard service_lock(service_completions_->mutex);
        service_completions_->results.clear();
    }

    /** Return the immutable local node identity. */
    [[nodiscard]] const node_identity& identity() const noexcept { return identity_; }
    /** Return the immutable resource ceilings used by this node. */
    [[nodiscard]] const resource_limits& limits() const noexcept { return limits_; }
    /** Access the selected storage policy. */
    [[nodiscard]] Store& store() noexcept { return store_; }
    /** Access the selected storage policy. */
    [[nodiscard]] const Store& store() const noexcept { return store_; }
    /** Return whether every configured transport started successfully. */
    [[nodiscard]] bool started() const noexcept { return started_; }
    /** Return the versioned last-known network layout and advertised capabilities. */
    [[nodiscard]] const network_state& topology() const noexcept { return network_state_; }
    /** Return true when the restored last-known topology exceeded a local snapshot or scan bound. */
    [[nodiscard]] bool topology_incomplete() const noexcept { return topology_incomplete_; }

    /** Add a bounded local capability and advertise the updated list on admitted links. */
    [[nodiscard]] std::expected<void, node_error> advertise_capability(capability_descriptor capability, monotonic_time now) {
        auto updated = local_capabilities_;
        const auto existing = std::find_if(updated.begin(), updated.end(), [&](const capability_descriptor& item) {
            return item.kind == capability.kind && item.name == capability.name && item.version == capability.version;
        });
        if (existing == updated.end()) {
            updated.push_back(std::move(capability));
        } else {
            *existing = std::move(capability);
        }
        auto encoded = encode_capability_advertisement(updated, limits_);
        if (!encoded) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        local_capabilities_ = std::move(updated);
        if (started_ && !accepted_peers_.empty()) {
            return publish_local_capabilities(now);
        }
        return {};
    }

    /** Register a local event type and advertise its schema to admitted peers. */
    [[nodiscard]] std::expected<void, node_error> register_event(event_descriptor event, monotonic_time now) {
        return advertise_capability(
            capability_descriptor {capability_kind::event, std::move(event.name), std::move(event.version), std::move(event.schema), {}},
            now);
    }

    /** Register a local request/response service and advertise its request and response schemas. */
    [[nodiscard]] std::expected<void, node_error> register_service(service_descriptor service, service_handler handler,
                                                                   monotonic_time now) {
        if (service.name.empty() || !handler) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        capability_descriptor capability {.kind = capability_kind::service,
                                          .name = service.name,
                                          .version = service.version,
                                          .schema = service.request_schema,
                                          .response_schema = service.response_schema};
        auto advertised = advertise_capability(std::move(capability), now);
        if (!advertised) {
            return advertised;
        }
        services_.insert_or_assign(std::make_pair(std::move(service.name), std::move(service.version)), std::move(handler));
        return {};
    }

    /** Return the locally cached event catalog with explicit stale/incomplete indicators. */
    [[nodiscard]] event_catalog_snapshot available_events() const {
        event_catalog_snapshot snapshot;
        snapshot.may_be_incomplete = topology_incomplete_;
        for (const auto& [id, advertisement] : network_state_.entries()) {
            snapshot.may_be_stale      = snapshot.may_be_stale || advertisement.capabilities_stale || advertisement.links_stale;
            snapshot.may_be_incomplete = snapshot.may_be_incomplete || advertisement.capabilities_stale || advertisement.links_stale;
            for (const auto& capability : advertisement.capabilities) {
                if (capability.kind == capability_kind::event) {
                    snapshot.events.push_back(available_event {
                        id, event_descriptor {capability.name, capability.version, capability.schema},
                          advertisement.capabilities_stale
                    });
                }
            }
        }
        const auto local = network_state_.find(identity_.id);
        for (const auto& capability : local_capabilities_) {
            if (capability.kind == capability_kind::event) {
                const auto existing = std::find_if(snapshot.events.begin(), snapshot.events.end(), [&](const available_event& event) {
                       return event.provider == identity_.id && event.descriptor.name == capability.name
                           && event.descriptor.version == capability.version;
                });
                if (existing == snapshot.events.end()) {
                    snapshot.events.push_back(available_event {
                        identity_.id, event_descriptor {capability.name, capability.version, capability.schema}, false
                    });
                } else {
                    existing->stale = false;
                }
            }
        }
        return snapshot;
    }

    /** Move out messages received by this node since the previous call. */
    [[nodiscard]] std::vector<received_message> take_received_messages() {
        auto messages = std::move(received_messages_);
        received_messages_.clear();
        return messages;
    }

    /**
     * Send bounded bytes to a destination node. Completion is delivered after a FyG runtime receipt
     * acknowledgement or a deadline-bounded location probe.
     */
    [[nodiscard]] std::expected<std::future<send_result>, node_error> send(node_id destination, std::span<const std::byte> bytes,
                                                                           monotonic_time deadline) {
        if (!started_) {
            return std::unexpected(node_error {.code = node_error_code::not_started});
        }
        if (destination.is_broadcast()) {
            return std::unexpected(node_error {.code = node_error_code::invalid_destination});
        }
        if (limits_.max_frame_size < wire_header_size || bytes.size() > limits_.max_frame_size - wire_header_size) {
            return std::unexpected(node_error {.code = node_error_code::payload_too_large});
        }
        if (deadline <= current_time_) {
            std::promise<send_result> promise;
            auto future = promise.get_future();
            send_result result {.status = delivery_status::deadline_expired, .destination = destination};
            result.failure_location_unknown = true;
            promise.set_value(std::move(result));
            return future;
        }
        if (pending_deliveries_.size() >= limits_.max_queued_frames) {
            return std::unexpected(node_error {.code = node_error_code::message_limit_exceeded});
        }
        if (next_sequence_ == 0) {
            return std::unexpected(node_error {.code = node_error_code::sequence_exhausted});
        }

        const auto sequence = next_sequence();
        if (destination == identity_.id) {
            std::promise<send_result> promise;
            auto future = promise.get_future();
            if (received_messages_.size() >= limits_.max_queued_frames) {
                promise.set_value(send_result {.status = delivery_status::resource_limit, .destination = destination});
            } else {
                received_messages_.push_back(received_message {.source      = identity_.id,
                                                               .incarnation = identity_.incarnation,
                                                               .sequence    = sequence,
                                                               .payload     = byte_buffer(bytes.begin(), bytes.end())});
                promise.set_value(send_result {.status                   = delivery_status::delivered,
                                               .destination              = destination,
                                               .last_known_route         = {identity_.id},
                                               .failure_location_unknown = false});
            }
            return future;
        }

        auto [pending, inserted] = pending_deliveries_.try_emplace(sequence);
        (void) inserted;
        auto future                             = pending->second.promise.get_future();
        pending->second.result.destination      = destination;
        pending->second.result.last_known_route = find_route(destination, false);
        pending->second.deadline                = deadline;

        const auto route = find_route(destination, true);
        if (route.size() < 2 || route.size() - 1 > limits_.max_route_hops) {
            pending->second.failure_status = delivery_status::no_route;
            start_location_probe(sequence, pending->second);
            return future;
        }

        wire_frame frame {.kind        = frame_kind::routed_message,
                          .source      = identity_.id,
                          .destination = destination,
                          .incarnation = identity_.incarnation,
                          .sequence    = sequence,
                          .hop_limit   = limits_.max_route_hops,
                          .payload     = byte_buffer(bytes.begin(), bytes.end())};
        const auto sent = send_next_hop(route[1], frame);
        if (!sent) {
            pending->second.failure_status = delivery_status::transport_failure;
            start_location_probe(sequence, pending->second);
            return future;
        }
        return future;
    }

    /** Invoke a request/response service on a routed destination node. */
    [[nodiscard]] std::expected<std::future<service_result>, node_error> invoke(node_id destination, std::string_view service_name,
                                                                                std::string_view version,
                                                                                std::span<const std::byte> request,
                                                                                monotonic_time deadline) {
        if (!started_) {
            return std::unexpected(node_error {.code = node_error_code::not_started});
        }
        if (destination.is_broadcast() || service_name.empty()) {
            return std::unexpected(node_error {.code = node_error_code::invalid_destination});
        }
        if (deadline <= current_time_) {
            std::promise<service_result> promise;
            auto future = promise.get_future();
            promise.set_value(service_result {.status = delivery_status::deadline_expired, .destination = destination});
            return future;
        }
        if (pending_invocations_.size() >= limits_.max_queued_frames) {
            return std::unexpected(node_error {.code = node_error_code::message_limit_exceeded});
        }
        if (next_sequence_ == 0) {
            return std::unexpected(node_error {.code = node_error_code::sequence_exhausted});
        }
        const auto payload = encode_service_request(service_name, version, request);
        if (!payload) {
            return std::unexpected(payload.error());
        }

        const auto sequence = next_sequence();
        auto [pending, inserted] = pending_invocations_.try_emplace(sequence);
        (void)inserted;
        auto future = pending->second.promise.get_future();
        pending->second.result.destination = destination;
        pending->second.result.last_known_route = find_route(destination, false);
        pending->second.deadline = deadline;

        const auto route = find_route(destination, true);
        if (route.size() < 2 || route.size() - 1 > limits_.max_route_hops) {
            pending->second.failure_status = delivery_status::no_route;
            start_location_probe(sequence, pending->second);
            return future;
        }
        wire_frame frame {.kind = frame_kind::service_request,
                          .source = identity_.id,
                          .destination = destination,
                          .incarnation = identity_.incarnation,
                          .sequence = sequence,
                          .hop_limit = limits_.max_route_hops,
                          .payload = *payload};
        const auto sent = send_next_hop(route[1], frame);
        if (!sent) {
            pending->second.failure_status = delivery_status::transport_failure;
            start_location_probe(sequence, pending->second);
        }
        return future;
    }

  private:
    [[nodiscard]] std::expected<peer_state*, node_error> ensure_peer(std::size_t transport_index, const std::string& endpoint,
                                                                     monotonic_time now) {
        endpoint_key key {.transport_index = transport_index, .endpoint = endpoint};
        if (const auto found = peers_.find(key); found != peers_.end()) {
            return &found->second;
        }
        if (peers_.size() >= limits_.max_peers) {
            return std::unexpected(node_error {.code = node_error_code::peer_limit_exceeded});
        }
        auto [found, inserted] = peers_.try_emplace(key);
        (void) inserted;
        found->second.key           = std::move(key);
        found->second.discovered_at = now;
        return &found->second;
    }

    template<std::size_t Index = 0>
    [[nodiscard]] std::expected<void, transport_error> send_on_transport(std::size_t transport_index, std::string_view endpoint,
                                                                         std::span<const std::byte> bytes) {
        if constexpr (Index == sizeof...(Transports)) {
            return std::unexpected(transport_error::invalid_peer);
        } else {
            if (transport_index == Index) {
                return std::get<Index>(transports_).send(endpoint, bytes);
            }
            return send_on_transport<Index + 1>(transport_index, endpoint, bytes);
        }
    }

    [[nodiscard]] std::expected<void, node_error> send_frame(const endpoint_key& endpoint, const wire_frame& frame) {
        const auto bytes = encode_frame(frame, limits_.max_frame_size);
        if (!bytes) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        const auto result = send_on_transport(endpoint.transport_index, endpoint.endpoint, *bytes);
        if (!result) {
            return std::unexpected(node_error {.code            = node_error_code::transport_send_failed,
                                               .transport_index = endpoint.transport_index,
                                               .transport_code  = result.error()});
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> send_hello(peer_state& peer) {
        wire_frame hello {.kind        = frame_kind::hello,
                          .source      = identity_.id,
                          .destination = peer.claimed_identity,
                          .incarnation = identity_.incarnation,
                          .sequence    = 0,
                          .hop_limit   = 0};
        auto result = send_frame(peer.key, hello);
        if (result) {
            peer.hello_sent = true;
        }
        return result;
    }

    [[nodiscard]] std::expected<void, node_error> handle_transport_event(const queued_transport_event& queued, monotonic_time now) {
        const auto& event = queued.event;
        endpoint_key key {.transport_index = queued.transport_index, .endpoint = event.endpoint};
        switch (event.kind) {
            case transport_event_kind::peer_discovered: return {};
            case transport_event_kind::peer_connected: {
                auto result = ensure_peer(queued.transport_index, event.endpoint, now);
                if (!result) {
                    return std::unexpected(result.error());
                }
                auto& peer = **result;
                if (peer.rejected && !peer.admitted) {
                    peer.rejected      = false;
                    peer.hello_sent    = false;
                    peer.discovered_at = now;
                }
                if (!peer.hello_sent && !peer.rejected) {
                    return send_hello(peer);
                }
                return {};
            }
            case transport_event_kind::peer_disconnected: {
                const auto found = peers_.find(key);
                if (found == peers_.end()) {
                    return {};
                }
                if (found->second.admission_pending) {
                    admission_requests_.erase(found->second.admission_request);
                }
                const bool was_admitted    = found->second.admitted;
                const auto disconnected_id = found->second.claimed_identity;
                accepted_peers_.erase(key);
                peers_.erase(found);
                if (was_admitted
                    && std::ranges::none_of(accepted_peers_, [&](const auto& peer) { return peer.second == disconnected_id; })) {
                    last_link_failure_    = reported_link_failure {.observer = identity_.id, .lost_peer = disconnected_id};
                    last_link_failure_at_ = now;
                }
                return was_admitted ? publish_local_links(now) : std::expected<void, node_error> {};
            }
            case transport_event_kind::frame_received: return handle_received_frame(key, event.frame, now);
            case transport_event_kind::error: return {};
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> handle_received_frame(const endpoint_key& endpoint, std::span<const std::byte> bytes,
                                                                        monotonic_time now) {
        const auto decoded = decode_frame(bytes, limits_.max_frame_size);
        if (!decoded) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        const auto& frame = *decoded;
        if (frame.source == identity_.id) {
            return {};
        }
        if (frame.kind == frame_kind::hello && !frame.destination.is_broadcast() && frame.destination != identity_.id) {
            return {};
        }

        auto result = ensure_peer(endpoint.transport_index, endpoint.endpoint, now);
        if (!result) {
            return std::unexpected(result.error());
        }
        auto& peer = **result;
        if (frame.kind == frame_kind::hello) {
            if (!peer.claimed_identity.is_broadcast() && peer.claimed_identity != frame.source) {
                return std::unexpected(node_error {.code = node_error_code::restricted_peer_frame});
            }
            peer.claimed_identity = frame.source;
            if (!peer.hello_sent) {
                auto hello = send_hello(peer);
                if (!hello) {
                    return hello;
                }
            }
            if (!peer.admitted && !peer.rejected && !peer.admission_pending) {
                return begin_admission(peer, now);
            }
            return {};
        }
        if (!peer.admitted) {
            return {};
        }

        switch (frame.kind) {
            case frame_kind::link_state:
                return frame.destination.is_broadcast() ? apply_link_frame(endpoint, frame, now) : std::expected<void, node_error> {};
            case frame_kind::capability_state:
                return frame.destination.is_broadcast() ? apply_capability_frame(endpoint, frame, now) : std::expected<void, node_error> {};
            case frame_kind::routed_message: return handle_routed_message(endpoint, frame, now);
            case frame_kind::delivery_ack: return handle_delivery_ack(endpoint, frame);
            case frame_kind::location_probe:
                return frame.destination.is_broadcast() ? handle_location_probe(endpoint, frame, now) : std::expected<void, node_error> {};
            case frame_kind::location_probe_response: return handle_location_probe_response(endpoint, frame, now);
            case frame_kind::hello:
                return {};
            case frame_kind::service_request: return handle_service_request(endpoint, frame, now);
            case frame_kind::service_response: return handle_service_response(frame);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> begin_admission(peer_state& peer, monotonic_time now) {
        if (peer.claimed_identity.is_broadcast() || peer.claimed_identity == identity_.id || next_admission_request_ == 0) {
            peer.rejected = true;
            return {};
        }
        peer.discovered_at     = now;
        const auto request_id  = next_admission_request_++;
        peer.admission_pending = true;
        peer.admission_request = request_id;
        admission_requests_.emplace(request_id, peer.key);

        std::weak_ptr<admission_completion_queue> queue = admission_completions_;
        const auto capacity                             = admission_completions_->capacity;
        const auto callback                             = [queue, request_id, capacity](admission_decision decision) {
            if (const auto completions = queue.lock()) {
                std::lock_guard lock(completions->mutex);
                if (completions->results.size() < capacity) {
                    completions->results.push_back(admission_completion {.request_id = request_id, .decision = decision});
                }
            }
        };

        peer_candidate candidate {
            .transport_index = peer.key.transport_index, .endpoint = peer.key.endpoint, .claimed_identity = peer.claimed_identity};
        std::set<node_id, node_id_less> trusted_peers;
        for (const auto& [endpoint, id] : accepted_peers_) {
            (void) endpoint;
            if (!trusted_peers.insert(id).second) {
                continue;
            }
            candidate.trusted_peers.push_back(id);
            const auto advertisement = network_state_.find(id);
            if (advertisement == nullptr || advertisement->capabilities_stale) {
                continue;
            }
            for (const auto& capability : advertisement->capabilities) {
                if (capability.kind == capability_kind::service && candidate.trusted_services.size() < limits_.max_capabilities) {
                    candidate.trusted_services.push_back(peer_candidate::trusted_service {id, capability});
                }
            }
        }

        try {
            admission_.async_evaluate(candidate, callback);
        } catch (...) {
            peer.admission_pending = false;
            peer.rejected          = true;
            admission_requests_.erase(request_id);
            return std::unexpected(node_error {.code = node_error_code::admission_policy_failed});
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> process_admission_completions(monotonic_time now) {
        std::deque<admission_completion> completions;
        {
            std::lock_guard lock(admission_completions_->mutex);
            completions.swap(admission_completions_->results);
        }
        for (const auto& completion : completions) {
            const auto request = admission_requests_.find(completion.request_id);
            if (request == admission_requests_.end()) {
                continue;
            }
            const auto peer = peers_.find(request->second);
            admission_requests_.erase(request);
            if (peer == peers_.end() || !peer->second.admission_pending || peer->second.admission_request != completion.request_id) {
                continue;
            }
            peer->second.admission_pending = false;
            if (completion.decision == admission_decision::reject) {
                peer->second.rejected = true;
                continue;
            }
            peer->second.admitted = true;
            accepted_peers_.insert_or_assign(peer->first, peer->second.claimed_identity);
            if (last_link_failure_ && last_link_failure_->lost_peer == peer->second.claimed_identity) {
                last_link_failure_.reset();
            }
            auto links = publish_local_links(now);
            if (!links) {
                return links;
            }
            auto capabilities = publish_local_capabilities(now);
            if (!capabilities) {
                return capabilities;
            }
        }
        return {};
    }

    void expire_pending_admissions(monotonic_time now) {
        for (auto& [key, peer] : peers_) {
            (void) key;
            if (peer.admission_pending && now >= peer.discovered_at && now - peer.discovered_at >= limits_.admission_timeout) {
                admission_requests_.erase(peer.admission_request);
                peer.admission_pending = false;
                peer.rejected          = true;
            }
        }
    }

    [[nodiscard]] std::uint64_t next_sequence() noexcept { return next_sequence_++; }

    [[nodiscard]] std::expected<void, node_error> publish_local_links(monotonic_time now) {
        std::set<node_id, node_id_less> unique_links;
        for (const auto& [endpoint, id] : accepted_peers_) {
            (void) endpoint;
            if (id != identity_.id) {
                unique_links.insert(id);
            }
        }
        const std::vector<node_id> links(unique_links.begin(), unique_links.end());
        if (const auto current = network_state_.find(identity_.id); current && !current->links_stale && current->links == links) {
            return {};
        }
        if (next_sequence_ == 0) {
            return std::unexpected(node_error {.code = node_error_code::sequence_exhausted});
        }
        const auto sequence = next_sequence();
        auto payload        = encode_link_advertisement(links, limits_);
        if (!payload) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        wire_frame frame {.kind        = frame_kind::link_state,
                          .source      = identity_.id,
                          .incarnation = identity_.incarnation,
                          .sequence    = sequence,
                          .hop_limit   = limits_.max_route_hops,
                          .payload     = std::move(*payload)};

        auto updated            = network_state_;
        const auto state_result = updated.update_links(identity_, sequence, links, now);
        if (!state_result) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        auto persisted = persist_frame(frame);
        if (!persisted) {
            return persisted;
        }
        network_state_ = std::move(updated);
        return broadcast_frame(frame);
    }

    [[nodiscard]] std::expected<void, node_error> publish_local_capabilities(monotonic_time now) {
        if (const auto current = network_state_.find(identity_.id);
            current && !current->capabilities_stale && current->capabilities == local_capabilities_) {
            return {};
        }
        if (next_sequence_ == 0) {
            return std::unexpected(node_error {.code = node_error_code::sequence_exhausted});
        }
        const auto sequence = next_sequence();
        auto payload        = encode_capability_advertisement(local_capabilities_, limits_);
        if (!payload) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        wire_frame frame {.kind        = frame_kind::capability_state,
                          .source      = identity_.id,
                          .incarnation = identity_.incarnation,
                          .sequence    = sequence,
                          .hop_limit   = limits_.max_route_hops,
                          .payload     = std::move(*payload)};

        auto updated            = network_state_;
        const auto state_result = updated.update_capabilities(identity_, sequence, local_capabilities_, now);
        if (!state_result) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        auto persisted = persist_frame(frame);
        if (!persisted) {
            return persisted;
        }
        network_state_ = std::move(updated);
        return broadcast_frame(frame);
    }

    [[nodiscard]] std::expected<void, node_error> apply_link_frame(const endpoint_key& ingress, const wire_frame& frame,
                                                                   monotonic_time now) {
        const auto links = decode_link_advertisement(frame.payload, limits_);
        if (!links) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        auto updated      = network_state_;
        const auto result = updated.update_links(node_identity {frame.source, frame.incarnation}, frame.sequence, *links, now);
        if (!result) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        if (*result == update_result::duplicate || *result == update_result::stale_incarnation) {
            return {};
        }
        auto persisted = persist_frame(frame);
        if (!persisted) {
            return persisted;
        }
        network_state_ = std::move(updated);
        auto snapshot  = send_local_snapshot(ingress, now);
        if (!snapshot) {
            return snapshot;
        }
        return relay_frame(ingress, frame);
    }

    [[nodiscard]] std::expected<void, node_error> apply_capability_frame(const endpoint_key& ingress, const wire_frame& frame,
                                                                         monotonic_time now) {
        const auto capabilities = decode_capability_advertisement(frame.payload, limits_);
        if (!capabilities) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        auto updated = network_state_;
        const auto result =
            updated.update_capabilities(node_identity {frame.source, frame.incarnation}, frame.sequence, *capabilities, now);
        if (!result) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        if (*result == update_result::duplicate || *result == update_result::stale_incarnation) {
            return {};
        }
        auto persisted = persist_frame(frame);
        if (!persisted) {
            return persisted;
        }
        network_state_ = std::move(updated);
        auto snapshot  = send_local_snapshot(ingress, now);
        if (!snapshot) {
            return snapshot;
        }
        return relay_frame(ingress, frame);
    }

    [[nodiscard]] std::expected<void, node_error> relay_frame(const endpoint_key& ingress, const wire_frame& frame) {
        if (frame.hop_limit <= 1) {
            return {};
        }
        auto forwarded = frame;
        --forwarded.hop_limit;
        return broadcast_frame(forwarded, ingress);
    }

    [[nodiscard]] std::expected<void, node_error> send_local_snapshot(const endpoint_key& endpoint, monotonic_time now) {
        auto links = publish_local_links(now);
        if (!links) {
            return links;
        }
        auto capabilities = publish_local_capabilities(now);
        if (!capabilities) {
            return capabilities;
        }

        const auto local = network_state_.find(identity_.id);
        if (local == nullptr) {
            return {};
        }
        if (local->link_sequence > 0) {
            auto payload = encode_link_advertisement(local->links, limits_);
            if (!payload) {
                return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
            }
            wire_frame frame {.kind        = frame_kind::link_state,
                              .source      = identity_.id,
                              .incarnation = identity_.incarnation,
                              .sequence    = local->link_sequence,
                              .hop_limit   = limits_.max_route_hops,
                              .payload     = std::move(*payload)};
            auto sent = send_frame(endpoint, frame);
            if (!sent) {
                return sent;
            }
        }
        if (local->capability_sequence > 0) {
            auto payload = encode_capability_advertisement(local->capabilities, limits_);
            if (!payload) {
                return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
            }
            wire_frame frame {.kind        = frame_kind::capability_state,
                              .source      = identity_.id,
                              .incarnation = identity_.incarnation,
                              .sequence    = local->capability_sequence,
                              .hop_limit   = limits_.max_route_hops,
                              .payload     = std::move(*payload)};
            return send_frame(endpoint, frame);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> broadcast_frame(const wire_frame& frame,
                                                                  const std::optional<endpoint_key>& excluded = std::nullopt) {
        const auto bytes = encode_frame(frame, limits_.max_frame_size);
        if (!bytes) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        for (const auto& [endpoint, id] : accepted_peers_) {
            (void) id;
            if (excluded && endpoint == *excluded) {
                continue;
            }
            const auto sent = send_on_transport(endpoint.transport_index, endpoint.endpoint, *bytes);
            if (!sent) {
                return std::unexpected(node_error {.code            = node_error_code::transport_send_failed,
                                                   .transport_index = endpoint.transport_index,
                                                   .transport_code  = sent.error()});
            }
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> persist_frame(const wire_frame& frame) {
        const auto bytes = encode_frame(frame, limits_.max_frame_size);
        if (!bytes) {
            return std::unexpected(node_error {.code = node_error_code::invalid_advertisement});
        }
        const auto stored = store_.put(topology_key(frame.kind, frame.source), *bytes);
        if (!stored) {
            return std::unexpected(node_error {.code = node_error_code::storage_failure, .storage_code = stored.error()});
        }
        return {};
    }

    [[nodiscard]] static std::string topology_key(frame_kind kind, node_id id) {
        constexpr char hex[] = "0123456789abcdef";
        std::string key      = kind == frame_kind::link_state ? "fyg/topology/link/" : "fyg/topology/capability/";
        key.reserve(key.size() + node_id_size * 2);
        for (const auto byte : id.bytes()) {
            key.push_back(hex[byte >> 4]);
            key.push_back(hex[byte & 0x0f]);
        }
        return key;
    }

    [[nodiscard]] std::expected<void, node_error> restore_topology() {
        constexpr std::string_view prefix = "fyg/topology/";
        const auto maximum                = limits_.max_graph_entries > (std::numeric_limits<std::size_t>::max() - 1) / 2 ?
                                                std::numeric_limits<std::size_t>::max() :
                                                limits_.max_graph_entries * 2;
        const auto scan_limit =
            std::min(maximum + (maximum < std::numeric_limits<std::size_t>::max() ? 1 : 0), store_.limits().max_scan_results);
        const auto persisted = store_.scan_prefix(prefix, scan_limit);
        if (!persisted) {
            return std::unexpected(node_error {.code = node_error_code::storage_failure, .storage_code = persisted.error()});
        }

        auto restored = network_state_;
        std::size_t restored_count {};
        for (const auto& entry : *persisted) {
            if (restored_count >= maximum) {
                topology_incomplete_ = true;
                break;
            }
            const auto frame = decode_frame(entry.value, limits_.max_frame_size);
            if (!frame || (frame->kind != frame_kind::link_state && frame->kind != frame_kind::capability_state)
                || entry.key != topology_key(frame->kind, frame->source)) {
                return std::unexpected(node_error {.code = node_error_code::invalid_snapshot});
            }
            if (frame->kind == frame_kind::link_state) {
                const auto links = decode_link_advertisement(frame->payload, limits_);
                if (!links
                    || !restored.update_links(node_identity {frame->source, frame->incarnation}, frame->sequence, *links,
                                              monotonic_time {})) {
                    return std::unexpected(node_error {.code = node_error_code::invalid_snapshot});
                }
            } else {
                const auto capabilities = decode_capability_advertisement(frame->payload, limits_);
                if (!capabilities
                    || !restored.update_capabilities(node_identity {frame->source, frame->incarnation}, frame->sequence, *capabilities,
                                                     monotonic_time {})) {
                    return std::unexpected(node_error {.code = node_error_code::invalid_snapshot});
                }
            }
            if (frame->source == identity_.id) {
                const auto local = restored.find(identity_.id);
                if (local) {
                    const auto latest = std::max(local->link_sequence, local->capability_sequence);
                    if (latest == std::numeric_limits<std::uint64_t>::max()) {
                        next_sequence_ = 0;
                    } else if (next_sequence_ != 0) {
                        next_sequence_ = std::max(next_sequence_, latest + 1);
                    }
                }
            }
            ++restored_count;
        }
        if (persisted->size() == scan_limit && scan_limit < maximum + (maximum < std::numeric_limits<std::size_t>::max() ? 1 : 0)) {
            topology_incomplete_ = true;
        }
        restored.mark_all_stale();
        network_state_  = std::move(restored);
        state_restored_ = true;
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> handle_routed_message(const endpoint_key&, const wire_frame& frame, monotonic_time now) {
        const message_key key {.source = frame.source, .incarnation = frame.incarnation, .sequence = frame.sequence};
        if (frame.destination == identity_.id) {
            if (seen_messages_.contains(key)) {
                return send_ack(frame.source, frame.incarnation, frame.sequence, delivery_status::delivered);
            }
            if (received_messages_.size() >= limits_.max_queued_frames || !remember_message(key, now)) {
                return send_ack(frame.source, frame.incarnation, frame.sequence, delivery_status::resource_limit);
            }
            received_messages_.push_back(received_message {
                .source = frame.source, .incarnation = frame.incarnation, .sequence = frame.sequence, .payload = frame.payload});
            return send_ack(frame.source, frame.incarnation, frame.sequence, delivery_status::delivered);
        }
        if (seen_messages_.contains(key)) {
            return {};
        }
        if (!remember_message(key, now)) {
            return {};
        }
        if (frame.hop_limit <= 1) {
            return send_ack(frame.source, frame.incarnation, frame.sequence, delivery_status::no_route);
        }
        const auto route = find_route(frame.destination, true);
        if (route.size() < 2) {
            return send_ack(frame.source, frame.incarnation, frame.sequence, delivery_status::no_route);
        }
        auto forwarded = frame;
        --forwarded.hop_limit;
        const auto sent = send_next_hop(route[1], forwarded);
        if (!sent) {
            return send_ack(frame.source, frame.incarnation, frame.sequence, delivery_status::transport_failure);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> handle_service_request(const endpoint_key&, const wire_frame& frame,
                                                                         monotonic_time now) {
        const message_key key {.source = frame.source, .incarnation = frame.incarnation, .sequence = frame.sequence};
        if (frame.destination != identity_.id) {
            if (seen_messages_.contains(key) || !remember_message(key, now)) {
                return {};
            }
            if (frame.hop_limit <= 1) {
                return send_service_response(frame.source, frame.incarnation, frame.sequence, service_status::route_unavailable, {});
            }
            const auto route = find_route(frame.destination, true);
            if (route.size() < 2) {
                return send_service_response(frame.source, frame.incarnation, frame.sequence, service_status::route_unavailable, {});
            }
            auto forwarded = frame;
            --forwarded.hop_limit;
            const auto sent = send_next_hop(route[1], forwarded);
            if (!sent) {
                return send_service_response(frame.source, frame.incarnation, frame.sequence,
                                             service_status::route_unavailable, {});
            }
            return {};
        }

        if (seen_messages_.contains(key)) {
            return {};
        }
        if (!remember_message(key, now) || remote_service_requests_.size() >= limits_.max_queued_frames) {
            return send_service_response(frame.source, frame.incarnation, frame.sequence, service_status::resource_limit, {});
        }
        std::size_t offset {};
        auto name = read_text(frame.payload, offset);
        auto version = read_text(frame.payload, offset);
        if (!name || !version) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        byte_buffer request(frame.payload.begin() + static_cast<std::ptrdiff_t>(offset), frame.payload.end());
        const auto service = services_.find({*name, *version});
        if (service == services_.end()) {
            return send_service_response(frame.source, frame.incarnation, frame.sequence, service_status::not_found, {});
        }

        remote_service_requests_.insert_or_assign(key, now + limits_.state_expiry);
        std::weak_ptr<service_completion_queue> queue = service_completions_;
        const auto capacity = service_completions_->capacity;
        const auto callback = [queue, key, capacity](byte_buffer response) {
            if (const auto completions = queue.lock()) {
                std::lock_guard lock(completions->mutex);
                if (completions->results.size() < capacity) {
                    completions->results.push_back(service_completion {.request = key, .response = std::move(response)});
                }
            }
        };
        try {
            service->second(std::move(request), callback);
        } catch (...) {
            remote_service_requests_.erase(key);
            return send_service_response(frame.source, frame.incarnation, frame.sequence, service_status::handler_failure, {});
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> handle_service_response(const wire_frame& frame) {
        if (frame.destination != identity_.id) {
            return forward_control_frame(frame);
        }
        constexpr std::size_t header_size = sizeof(std::uint64_t) * 2 + 1;
        if (frame.payload.size() < header_size) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        std::size_t offset {};
        const auto request_incarnation = read_u64(frame.payload, offset);
        const auto request_sequence = read_u64(frame.payload, offset);
        const auto raw_status = std::to_integer<std::uint8_t>(frame.payload[offset++]);
        if (raw_status > static_cast<std::uint8_t>(service_status::route_unavailable)) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        if (request_incarnation != identity_.incarnation) {
            return {};
        }
        const auto pending = pending_invocations_.find(request_sequence);
        if (pending == pending_invocations_.end()) {
            return {};
        }
        const auto service_code = static_cast<service_status>(raw_status);
        pending->second.result.service_code = service_code;
        if (service_code == service_status::route_unavailable) {
            pending->second.failure_status = delivery_status::no_route;
            start_location_probe(request_sequence, pending->second);
            return {};
        }
        pending->second.result.status = delivery_status::delivered;
        pending->second.result.response.assign(frame.payload.begin() + static_cast<std::ptrdiff_t>(offset), frame.payload.end());
        pending->second.result.failure_location_unknown = false;
        pending->second.promise.set_value(std::move(pending->second.result));
        pending_invocations_.erase(pending);
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> send_service_response(node_id origin, std::uint64_t origin_incarnation,
                                                                        std::uint64_t sequence, service_status status,
                                                                        std::span<const std::byte> response) {
        constexpr std::size_t response_header_size = sizeof(std::uint64_t) * 2 + 1;
        const auto max_payload = limits_.max_frame_size > wire_header_size ? limits_.max_frame_size - wire_header_size : 0;
        if (response.size() > max_payload || response_header_size > max_payload - response.size()) {
            status = service_status::response_too_large;
            response = {};
        }
        byte_buffer payload;
        payload.reserve(response_header_size + response.size());
        append_u64(payload, origin_incarnation);
        append_u64(payload, sequence);
        payload.push_back(static_cast<std::byte>(static_cast<std::uint8_t>(status)));
        payload.insert(payload.end(), response.begin(), response.end());
        wire_frame frame {.kind = frame_kind::service_response,
                          .source = identity_.id,
                          .destination = origin,
                          .incarnation = identity_.incarnation,
                          .sequence = sequence,
                          .hop_limit = limits_.max_route_hops,
                          .payload = std::move(payload)};
        const auto route = find_route(origin, true);
        if (route.size() < 2 || route.size() - 1 > limits_.max_route_hops) {
            return {};
        }
        return send_next_hop(route[1], frame);
    }

    [[nodiscard]] std::expected<void, node_error> process_service_completions() {
        std::deque<service_completion> completions;
        {
            std::lock_guard lock(service_completions_->mutex);
            completions.swap(service_completions_->results);
        }
        for (auto& completion : completions) {
            const auto request = remote_service_requests_.find(completion.request);
            if (request == remote_service_requests_.end()) {
                continue;
            }
            remote_service_requests_.erase(request);
            constexpr std::size_t response_header_size = sizeof(std::uint64_t) * 2 + 1;
            const auto max_payload = limits_.max_frame_size > wire_header_size ? limits_.max_frame_size - wire_header_size : 0;
            const bool too_large = max_payload < response_header_size ||
                                   completion.response.size() > max_payload - response_header_size;
            const auto response_status = too_large ? service_status::response_too_large : service_status::success;
            const auto response = response_status == service_status::success ? std::span<const std::byte>(completion.response)
                                                                             : std::span<const std::byte> {};
            auto result = send_service_response(completion.request.source, completion.request.incarnation,
                                                completion.request.sequence, response_status, response);
            if (!result) {
                return result;
            }
        }
        return {};
    }

    void process_remote_service_deadlines(monotonic_time now) {
        std::vector<message_key> expired;
        for (const auto& [key, deadline] : remote_service_requests_) {
            if (now >= deadline) {
                expired.push_back(key);
            }
        }
        for (const auto& key : expired) {
            remote_service_requests_.erase(key);
            (void)send_service_response(key.source, key.incarnation, key.sequence, service_status::handler_failure, {});
        }
    }

    [[nodiscard]] std::expected<void, node_error> handle_delivery_ack(const endpoint_key&, const wire_frame& frame) {
        if (frame.destination != identity_.id) {
            return forward_control_frame(frame);
        }
        constexpr std::size_t payload_size = sizeof(std::uint64_t) * 2 + 1;
        if (frame.payload.size() != payload_size) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        std::size_t offset {};
        const auto origin_incarnation = read_u64(frame.payload, offset);
        const auto sequence           = read_u64(frame.payload, offset);
        const auto raw_status         = std::to_integer<std::uint8_t>(frame.payload[offset]);
        if (raw_status > static_cast<std::uint8_t>(delivery_status::delivery_uncertain)) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        if (origin_incarnation != identity_.incarnation) {
            return {};
        }
        const auto pending = pending_deliveries_.find(sequence);
        if (pending == pending_deliveries_.end()) {
            return {};
        }
        const auto status = static_cast<delivery_status>(raw_status);
        if (status == delivery_status::delivered) {
            complete_delivery(sequence, status);
        } else {
            pending->second.failure_status = status;
            start_location_probe(sequence, pending->second);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> handle_location_probe(const endpoint_key& ingress, const wire_frame& frame,
                                                                        monotonic_time now) {
        if (frame.payload.size() != node_id_size) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        node_id::storage_type target_bytes {};
        for (std::size_t index = 0; index < target_bytes.size(); ++index) {
            target_bytes[index] = std::to_integer<std::uint8_t>(frame.payload[index]);
        }
        const node_id target {target_bytes};
        if (target.is_broadcast()
            || !remember_probe(message_key {.source = frame.source, .incarnation = frame.incarnation, .sequence = frame.sequence}, now)) {
            return {};
        }

        byte_buffer response_payload;
        append_u64(response_payload, frame.incarnation);
        for (const auto byte : target.bytes()) {
            response_payload.push_back(static_cast<std::byte>(byte));
        }
        response_payload.push_back(static_cast<std::byte>(identity_.id == target));
        const bool has_failure =
            last_link_failure_.has_value() && now >= last_link_failure_at_ && now - last_link_failure_at_ < limits_.state_expiry;
        response_payload.push_back(static_cast<std::byte>(has_failure));
        if (has_failure) {
            for (const auto byte : last_link_failure_->lost_peer.bytes()) {
                response_payload.push_back(static_cast<std::byte>(byte));
            }
        }
        wire_frame response {.kind        = frame_kind::location_probe_response,
                             .source      = identity_.id,
                             .destination = frame.source,
                             .incarnation = identity_.incarnation,
                             .sequence    = frame.sequence,
                             .hop_limit   = limits_.max_route_hops,
                             .payload     = std::move(response_payload)};
        const auto route = find_route(frame.source, true);
        if (route.size() >= 2 && route.size() - 1 <= limits_.max_route_hops) {
            const auto sent = send_next_hop(route[1], response);
            if (!sent && sent.error().transport_code != transport_error::invalid_peer) {
                return sent;
            }
        }

        if (frame.hop_limit > 1) {
            auto forwarded = frame;
            --forwarded.hop_limit;
            return broadcast_frame(forwarded, ingress);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, node_error> handle_location_probe_response(const endpoint_key&, const wire_frame& frame,
                                                                                 monotonic_time now) {
        (void) now;
        constexpr std::size_t base_size = sizeof(std::uint64_t) + node_id_size + 2;
        if (frame.payload.size() < base_size) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        std::size_t offset {};
        const auto origin_incarnation = read_u64(frame.payload, offset);
        node_id::storage_type target_bytes {};
        for (auto& byte : target_bytes) {
            byte = std::to_integer<std::uint8_t>(frame.payload[offset++]);
        }
        const node_id target {target_bytes};
        const bool reached     = std::to_integer<std::uint8_t>(frame.payload[offset++]) != 0;
        const bool has_failure = std::to_integer<std::uint8_t>(frame.payload[offset++]) != 0;
        std::optional<node_id> lost_peer;
        if (has_failure) {
            if (frame.payload.size() != base_size + node_id_size) {
                return std::unexpected(node_error {.code = node_error_code::malformed_frame});
            }
            node_id::storage_type failed_bytes {};
            for (auto& byte : failed_bytes) {
                byte = std::to_integer<std::uint8_t>(frame.payload[offset++]);
            }
            lost_peer = node_id {failed_bytes};
        } else if (frame.payload.size() != base_size) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }

        if (frame.destination != identity_.id) {
            return forward_control_frame(frame);
        }
        if (origin_incarnation != identity_.incarnation || target.is_broadcast()) {
            return {};
        }
        if (const auto pending = pending_deliveries_.find(frame.sequence); pending != pending_deliveries_.end() &&
            pending->second.result.destination == target) {
            add_probe_observation(pending->second.result, frame.source, reached, lost_peer);
            return {};
        }
        if (const auto pending = pending_invocations_.find(frame.sequence); pending != pending_invocations_.end() &&
            pending->second.result.destination == target) {
            add_probe_observation(pending->second.result, frame.source, reached, lost_peer);
        }
        return {};
    }

    template<class Result>
    void add_probe_observation(Result& result, node_id observer, bool destination_reached, std::optional<node_id> lost_peer) {
        const auto already_observed = std::ranges::any_of(
            result.observations, [&](const probe_observation& observation) { return observation.observer == observer; });
        if (!already_observed && result.observations.size() < limits_.max_graph_entries) {
            result.observations.push_back(probe_observation {.observer = observer,
                                                            .destination_reached = destination_reached,
                                                            .reported_failure = std::nullopt});
        }
        if (!lost_peer) {
            return;
        }
        const auto matches_route = [&] {
            for (std::size_t index = 1; index < result.last_known_route.size(); ++index) {
                const auto first = result.last_known_route[index - 1];
                const auto second = result.last_known_route[index];
                if ((first == observer && second == *lost_peer) || (second == observer && first == *lost_peer)) {
                    return true;
                }
            }
            return false;
        };
        if (matches_route()) {
            result.failure_location = reported_link_failure {.observer = observer, .lost_peer = *lost_peer};
            result.failure_location_unknown = false;
            const auto observed = std::ranges::find_if(result.observations, [&](const probe_observation& observation) {
                return observation.observer == observer;
            });
            if (observed != result.observations.end()) {
                observed->reported_failure = result.failure_location;
            }
        }
    }

    [[nodiscard]] std::expected<void, node_error> forward_control_frame(const wire_frame& frame) {
        if (frame.hop_limit <= 1) {
            return {};
        }
        const auto route = find_route(frame.destination, true);
        if (route.size() < 2) {
            return {};
        }
        auto forwarded = frame;
        --forwarded.hop_limit;
        return send_next_hop(route[1], forwarded);
    }

    [[nodiscard]] std::vector<node_id> find_route(node_id destination, bool require_live_first_hop) const {
        if (destination == identity_.id) {
            return {identity_.id};
        }

        std::deque<node_id> pending {identity_.id};
        std::set<node_id, node_id_less> visited {identity_.id};
        std::map<node_id, node_id, node_id_less> parents;
        bool found_destination {};
        while (!pending.empty() && !found_destination) {
            const auto current = pending.front();
            pending.pop_front();
            std::vector<node_id> neighbors;
            if (current == identity_.id && require_live_first_hop) {
                for (const auto& [endpoint, id] : accepted_peers_) {
                    (void) endpoint;
                    neighbors.push_back(id);
                }
            } else if (const auto advertisement = network_state_.find(current); advertisement != nullptr) {
                neighbors = advertisement->links;
            }
            std::ranges::sort(neighbors, node_id_less {});
            neighbors.erase(std::unique(neighbors.begin(), neighbors.end()), neighbors.end());

            for (const auto neighbor : neighbors) {
                if (!visited.insert(neighbor).second) {
                    continue;
                }
                parents.insert_or_assign(neighbor, current);
                if (neighbor == destination) {
                    found_destination = true;
                    break;
                }
                pending.push_back(neighbor);
            }
        }
        if (!found_destination) {
            return {};
        }

        std::vector<node_id> route {destination};
        while (route.back() != identity_.id) {
            const auto parent = parents.find(route.back());
            if (parent == parents.end()) {
                return {};
            }
            route.push_back(parent->second);
        }
        std::ranges::reverse(route);
        return route;
    }

    [[nodiscard]] std::optional<endpoint_key> endpoint_for(node_id peer) const {
        for (const auto& [endpoint, id] : accepted_peers_) {
            if (id == peer) {
                return endpoint;
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] std::expected<void, node_error> send_next_hop(node_id peer, const wire_frame& frame) {
        const auto endpoint = endpoint_for(peer);
        if (!endpoint) {
            return std::unexpected(
                node_error {.code = node_error_code::transport_send_failed, .transport_code = transport_error::invalid_peer});
        }
        return send_frame(*endpoint, frame);
    }

    static void append_u16(byte_buffer& bytes, std::uint16_t value) {
        bytes.push_back(static_cast<std::byte>(static_cast<std::uint8_t>(value >> 8)));
        bytes.push_back(static_cast<std::byte>(static_cast<std::uint8_t>(value & 0xff)));
    }

    static std::uint16_t read_u16(std::span<const std::byte> bytes, std::size_t& offset) {
        const auto high = std::to_integer<std::uint8_t>(bytes[offset++]);
        const auto low = std::to_integer<std::uint8_t>(bytes[offset++]);
        return static_cast<std::uint16_t>((static_cast<std::uint16_t>(high) << 8) | low);
    }

    static bool append_text(byte_buffer& bytes, std::string_view text, std::size_t maximum) {
        if (text.size() > std::numeric_limits<std::uint16_t>::max() || bytes.size() > maximum ||
            maximum - bytes.size() < sizeof(std::uint16_t) || text.size() > maximum - bytes.size() - sizeof(std::uint16_t)) {
            return false;
        }
        append_u16(bytes, static_cast<std::uint16_t>(text.size()));
        for (const auto character : text) {
            bytes.push_back(static_cast<std::byte>(static_cast<std::uint8_t>(character)));
        }
        return true;
    }

    [[nodiscard]] std::expected<std::string, node_error> read_text(std::span<const std::byte> bytes, std::size_t& offset) const {
        if (offset > bytes.size() || bytes.size() - offset < sizeof(std::uint16_t)) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        const auto size = read_u16(bytes, offset);
        if (size > bytes.size() - offset) {
            return std::unexpected(node_error {.code = node_error_code::malformed_frame});
        }
        std::string text;
        text.reserve(size);
        for (std::size_t index = 0; index < size; ++index) {
            text.push_back(static_cast<char>(std::to_integer<std::uint8_t>(bytes[offset++])));
        }
        return text;
    }

    [[nodiscard]] std::expected<byte_buffer, node_error> encode_service_request(std::string_view name, std::string_view version,
                                                                                 std::span<const std::byte> request) const {
        const auto maximum = limits_.max_frame_size > wire_header_size ? limits_.max_frame_size - wire_header_size : 0;
        byte_buffer payload;
        if (!append_text(payload, name, maximum) || !append_text(payload, version, maximum) || payload.size() > maximum ||
            request.size() > maximum - payload.size()) {
            return std::unexpected(node_error {.code = node_error_code::payload_too_large});
        }
        payload.insert(payload.end(), request.begin(), request.end());
        return payload;
    }

    static void append_u64(byte_buffer& bytes, std::uint64_t value) {
        for (std::size_t index = sizeof(value); index > 0; --index) {
            const auto shift = static_cast<unsigned>((index - 1) * 8);
            bytes.push_back(static_cast<std::byte>((value >> shift) & 0xff));
        }
    }

    static std::uint64_t read_u64(std::span<const std::byte> bytes, std::size_t& offset) {
        std::uint64_t value {};
        for (std::size_t index = 0; index < sizeof(value); ++index) {
            value = (value << 8) | std::to_integer<std::uint8_t>(bytes[offset++]);
        }
        return value;
    }

    template<class Cache>
    void expire_cache(Cache& cache, monotonic_time now) {
        for (auto entry = cache.begin(); entry != cache.end();) {
            if (now >= entry->second && now - entry->second >= limits_.state_expiry) {
                entry = cache.erase(entry);
            } else {
                ++entry;
            }
        }
    }

    [[nodiscard]] bool remember_message(message_key key, monotonic_time now) {
        expire_cache(seen_messages_, now);
        if (seen_messages_.contains(key)) {
            return false;
        }
        if (seen_messages_.size() >= limits_.max_queued_frames) {
            return false;
        }
        seen_messages_.emplace(std::move(key), now);
        return true;
    }

    [[nodiscard]] bool remember_probe(message_key key, monotonic_time now) {
        expire_cache(seen_probes_, now);
        if (seen_probes_.contains(key) || seen_probes_.size() >= limits_.max_queued_frames) {
            return false;
        }
        seen_probes_.emplace(std::move(key), now);
        return true;
    }

    [[nodiscard]] std::expected<void, node_error> send_ack(node_id origin, std::uint64_t origin_incarnation, std::uint64_t sequence,
                                                           delivery_status status) {
        byte_buffer payload;
        payload.reserve(sizeof(origin_incarnation) + sizeof(sequence) + 1);
        append_u64(payload, origin_incarnation);
        append_u64(payload, sequence);
        payload.push_back(static_cast<std::byte>(static_cast<std::uint8_t>(status)));
        wire_frame acknowledgement {.kind        = frame_kind::delivery_ack,
                                    .source      = identity_.id,
                                    .destination = origin,
                                    .incarnation = identity_.incarnation,
                                    .sequence    = sequence,
                                    .hop_limit   = limits_.max_route_hops,
                                    .payload     = std::move(payload)};
        const auto route = find_route(origin, true);
        if (route.size() < 2 || route.size() - 1 > limits_.max_route_hops) {
            return {};
        }
        return send_next_hop(route[1], acknowledgement);
    }

    template<class Pending>
    void start_location_probe(std::uint64_t sequence, Pending& pending) {
        if (pending.probe_started) {
            return;
        }
        pending.probe_started  = true;
        pending.probe_deadline = std::min(pending.deadline, current_time_ + limits_.probe_timeout);
        (void) remember_probe(message_key {.source = identity_.id, .incarnation = identity_.incarnation, .sequence = sequence},
                              current_time_);
        byte_buffer payload;
        for (const auto byte : pending.result.destination.bytes()) {
            payload.push_back(static_cast<std::byte>(byte));
        }
        wire_frame probe {.kind        = frame_kind::location_probe,
                          .source      = identity_.id,
                          .destination = node_id {},
                          .incarnation = identity_.incarnation,
                          .sequence    = sequence,
                          .hop_limit   = limits_.max_probe_hops,
                          .payload     = std::move(payload)};
        const auto sent = broadcast_frame(probe);
        if (!sent) {
            pending.failure_status = delivery_status::transport_failure;
        }
    }

    template<class PendingMap>
    void process_pending_deadlines(PendingMap& pending_map, monotonic_time now) {
        std::vector<std::uint64_t> completed;
        for (auto& [sequence, pending] : pending_map) {
            const auto probe_start = pending.deadline - limits_.probe_timeout;
            if (!pending.probe_started && now >= probe_start) {
                pending.failure_status = delivery_status::delivery_uncertain;
                start_location_probe(sequence, pending);
            }
            if (pending.probe_started && now >= pending.probe_deadline) {
                pending.result.status                   = pending.failure_status;
                pending.result.failure_location_unknown = !pending.result.failure_location.has_value();
                pending.promise.set_value(std::move(pending.result));
                completed.push_back(sequence);
            }
        }
        for (const auto sequence : completed) {
            pending_map.erase(sequence);
        }
    }

    void process_delivery_deadlines(monotonic_time now) { process_pending_deadlines(pending_deliveries_, now); }

    void process_invocation_deadlines(monotonic_time now) { process_pending_deadlines(pending_invocations_, now); }

    void complete_delivery(std::uint64_t sequence, delivery_status status) {
        const auto pending = pending_deliveries_.find(sequence);
        if (pending == pending_deliveries_.end()) {
            return;
        }
        pending->second.result.status                   = status;
        pending->second.result.failure_location_unknown = !pending->second.result.failure_location.has_value();
        pending->second.promise.set_value(std::move(pending->second.result));
        pending_deliveries_.erase(pending);
    }

    void complete_invocation(std::uint64_t sequence, delivery_status status) {
        const auto pending = pending_invocations_.find(sequence);
        if (pending == pending_invocations_.end()) {
            return;
        }
        pending->second.result.status = status;
        pending->second.result.failure_location_unknown = !pending->second.result.failure_location.has_value();
        pending->second.promise.set_value(std::move(pending->second.result));
        pending_invocations_.erase(pending);
    }

    template<std::size_t Index>
    [[nodiscard]] std::expected<void, node_error> start_transport() {
        if constexpr (Index == sizeof...(Transports)) {
            started_ = true;
            return {};
        } else {
            auto result = std::get<Index>(transports_).start();
            if (!result) {
                stop_started<Index>();
                return std::unexpected(node_error {
                    .code = node_error_code::transport_start_failed, .transport_index = Index, .transport_code = result.error()});
            }
            return start_transport<Index + 1>();
        }
    }

    template<std::size_t Count>
    void stop_started() noexcept {
        if constexpr (Count > 0) {
            std::get<Count - 1>(transports_).stop();
            stop_started<Count - 1>();
        }
    }

    template<std::size_t Index>
    [[nodiscard]] std::expected<void, node_error> poll_transport(monotonic_time now, std::vector<queued_transport_event>& output) {
        if constexpr (Index == sizeof...(Transports)) {
            return {};
        } else {
            const auto remaining = limits_.max_transport_events_per_poll - output.size();
            if (remaining == 0) {
                return {};
            }

            auto events = std::get<Index>(transports_).poll(now, remaining);
            if (events.size() > remaining) {
                return std::unexpected(node_error {.code = node_error_code::transport_poll_limit_exceeded, .transport_index = Index});
            }
            for (auto& event : events) {
                if (event.endpoint.size() > limits_.max_endpoint_size
                    || (event.endpoint.empty() && event.kind != transport_event_kind::error)) {
                    return std::unexpected(
                        node_error {.code = node_error_code::transport_event_invalid_endpoint, .transport_index = Index});
                }
                if (event.error.has_value() != (event.kind == transport_event_kind::error)) {
                    return std::unexpected(node_error {.code = node_error_code::transport_event_invalid_error, .transport_index = Index});
                }
                if (event.frame.size() > limits_.max_frame_size) {
                    return std::unexpected(node_error {.code = node_error_code::transport_frame_too_large, .transport_index = Index});
                }
                output.push_back(queued_transport_event {.transport_index = Index, .event = std::move(event)});
            }
            return poll_transport<Index + 1>(now, output);
        }
    }

    node_identity identity_;
    resource_limits limits_;
    Store store_;
    Admission admission_;
    std::tuple<Transports...> transports_;
    network_state network_state_;
    std::shared_ptr<admission_completion_queue> admission_completions_;
    std::shared_ptr<service_completion_queue> service_completions_;
    std::map<endpoint_key, peer_state> peers_;
    std::map<endpoint_key, node_id> accepted_peers_;
    std::map<std::uint64_t, endpoint_key> admission_requests_;
    std::map<std::pair<std::string, std::string>, service_handler> services_;
    std::vector<capability_descriptor> local_capabilities_;
    std::vector<received_message> received_messages_;
    std::map<std::uint64_t, pending_delivery> pending_deliveries_;
    std::map<std::uint64_t, pending_invocation> pending_invocations_;
    std::map<message_key, monotonic_time, message_key_less> remote_service_requests_;
    std::map<message_key, monotonic_time, message_key_less> seen_messages_;
    std::map<message_key, monotonic_time, message_key_less> seen_probes_;
    std::optional<reported_link_failure> last_link_failure_;
    monotonic_time last_link_failure_at_ {};
    monotonic_time current_time_ {monotonic_time::clock::now()};
    std::uint64_t next_admission_request_ {1};
    std::uint64_t next_sequence_ {1};
    bool started_ {};
    bool state_restored_ {};
    bool topology_incomplete_ {};
};

} // namespace fyg

#endif // FYG_NODE_HPP