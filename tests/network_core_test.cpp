#include <fyg/memory_store.hpp>
#include <fyg/network_state.hpp>
#include <fyg/node.hpp>
#include <fyg/rocksdb_store.hpp>
#include <fyg/wire.hpp>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {

struct accept_admission {
    void async_evaluate(const fyg::peer_candidate&, fyg::admission_callback callback) { callback(fyg::admission_decision::accept); }
};

struct mock_transport {
    bool started {};
    bool fail_start {};
    bool exceed_poll_limit {};
    bool require_connection {};
    bool connected {};
    std::shared_ptr<std::vector<std::string>> sent_endpoints;
    std::vector<fyg::transport_event> pending;

    std::expected<void, fyg::transport_error> start() {
        if (fail_start) {
            return std::unexpected(fyg::transport_error::unavailable);
        }
        started = true;
        return {};
    }

    std::vector<fyg::transport_event> poll(fyg::monotonic_time, std::size_t event_limit) {
        if (exceed_poll_limit) {
            return std::vector<fyg::transport_event>(event_limit + 1);
        }
        const auto count = std::min(event_limit, pending.size());
        std::vector<fyg::transport_event> result;
        result.reserve(count);
        for (std::size_t index = 0; index < count; ++index) {
            if (pending[index].kind == fyg::transport_event_kind::peer_connected) {
                connected = true;
            }
            result.push_back(std::move(pending[index]));
        }
        pending.erase(pending.begin(), pending.begin() + static_cast<std::ptrdiff_t>(count));
        return result;
    }

    std::expected<void, fyg::transport_error> send(std::string_view endpoint, std::span<const std::byte>) {
        if (sent_endpoints) {
            sent_endpoints->emplace_back(endpoint);
        }
        if (require_connection && !connected) {
            return std::unexpected(fyg::transport_error::unavailable);
        }
        return {};
    }
    void stop() noexcept { started = false; }
};

struct simulated_endpoint {
    std::string id;
    std::deque<fyg::transport_event> pending;
    std::map<std::string, std::weak_ptr<simulated_endpoint>, std::less<>> peers;
    std::set<std::string, std::less<>> silenced_peers;
    bool started {};
};

struct simulated_bus {
    std::map<std::string, std::shared_ptr<simulated_endpoint>, std::less<>> endpoints;

    std::shared_ptr<simulated_endpoint> make_endpoint(std::string id) {
        auto endpoint = std::make_shared<simulated_endpoint>();
        endpoint->id  = std::move(id);
        endpoints.insert_or_assign(endpoint->id, endpoint);
        return endpoint;
    }

    void connect(const std::shared_ptr<simulated_endpoint>& first, const std::shared_ptr<simulated_endpoint>& second) {
        if (first->peers.contains(second->id)) {
            return;
        }
        first->peers.insert_or_assign(second->id, second);
        second->peers.insert_or_assign(first->id, first);
        first->pending.push_back({.kind = fyg::transport_event_kind::peer_discovered, .endpoint = second->id});
        second->pending.push_back({.kind = fyg::transport_event_kind::peer_discovered, .endpoint = first->id});
        first->pending.push_back({.kind = fyg::transport_event_kind::peer_connected, .endpoint = second->id});
        second->pending.push_back({.kind = fyg::transport_event_kind::peer_connected, .endpoint = first->id});
    }

    void disconnect(const std::shared_ptr<simulated_endpoint>& first, const std::shared_ptr<simulated_endpoint>& second) {
        first->peers.erase(second->id);
        second->peers.erase(first->id);
        first->pending.push_back({.kind = fyg::transport_event_kind::peer_disconnected, .endpoint = second->id});
        second->pending.push_back({.kind = fyg::transport_event_kind::peer_disconnected, .endpoint = first->id});
    }

    void silence(const std::shared_ptr<simulated_endpoint>& first, const std::shared_ptr<simulated_endpoint>& second) {
        first->silenced_peers.insert(second->id);
        second->silenced_peers.insert(first->id);
    }

    void silence_outgoing(const std::shared_ptr<simulated_endpoint>& from, const std::shared_ptr<simulated_endpoint>& to) {
        from->silenced_peers.insert(to->id);
    }
};

struct simulated_transport {
    std::shared_ptr<simulated_endpoint> endpoint;

    std::expected<void, fyg::transport_error> start() {
        endpoint->started = true;
        return {};
    }

    std::vector<fyg::transport_event> poll(fyg::monotonic_time, std::size_t event_limit) {
        const auto count = std::min(event_limit, endpoint->pending.size());
        std::vector<fyg::transport_event> result;
        result.reserve(count);
        for (std::size_t index = 0; index < count; ++index) {
            result.push_back(std::move(endpoint->pending.front()));
            endpoint->pending.pop_front();
        }
        return result;
    }

    std::expected<void, fyg::transport_error> send(std::string_view peer_id, std::span<const std::byte> bytes) {
        if (endpoint->silenced_peers.contains(peer_id)) {
            return {};
        }
        const auto peer = endpoint->peers.find(peer_id);
        if (peer == endpoint->peers.end()) {
            return std::unexpected(fyg::transport_error::invalid_peer);
        }
        const auto target = peer->second.lock();
        if (!target) {
            return std::unexpected(fyg::transport_error::unavailable);
        }
        target->pending.push_back({.kind     = fyg::transport_event_kind::frame_received,
                                   .endpoint = endpoint->id,
                                   .frame    = fyg::byte_buffer(bytes.begin(), bytes.end())});
        return {};
    }

    void stop() noexcept { endpoint->started = false; }
};

struct allowlist_admission {
    bool allow_all {true};
    std::set<fyg::node_id, fyg::node_id_less> allowed;

    void async_evaluate(const fyg::peer_candidate& candidate, fyg::admission_callback callback) {
        callback(allow_all || allowed.contains(candidate.claimed_identity) ? fyg::admission_decision::accept :
                                                                             fyg::admission_decision::reject);
    }
};

struct delayed_admission {
    std::shared_ptr<std::vector<fyg::admission_callback>> callbacks;

    void async_evaluate(const fyg::peer_candidate&, fyg::admission_callback callback) { callbacks->push_back(std::move(callback)); }
};

struct capturing_admission {
    std::shared_ptr<std::vector<fyg::peer_candidate>> candidates;

    void async_evaluate(fyg::peer_candidate candidate, fyg::admission_callback callback) {
        candidates->push_back(std::move(candidate));
        callback(fyg::admission_decision::accept);
    }
};

fyg::node_id make_node_id(std::uint8_t first_byte) {
    fyg::node_id::storage_type bytes {};
    bytes.front() = first_byte;
    return fyg::node_id {bytes};
}

template<class... Nodes>
std::optional<fyg::node_error> poll_all(fyg::monotonic_time now, Nodes&... nodes) {
    std::optional<fyg::node_error> error;
    auto poll = [&](auto& node) {
        if (error) {
            return;
        }
        const auto result = node.poll(now);
        if (!result) {
            error = result.error();
        }
    };
    (poll(nodes), ...);
    return error;
}

template<class... Nodes>
void drive_network_from(std::size_t first_tick, Nodes&... nodes) {
    for (std::size_t tick = first_tick; tick < first_tick + 40; ++tick) {
        const auto now = fyg::monotonic_time {} + std::chrono::milliseconds {static_cast<std::int64_t>(tick)};
        REQUIRE_FALSE(poll_all(now, nodes...).has_value());
    }
}

template<class... Nodes>
void drive_network(Nodes&... nodes) {
    drive_network_from(0, nodes...);
}

struct temporary_database {
    std::filesystem::path path = std::filesystem::temp_directory_path()
                               / ("fyg-rocksdb-test-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));

    ~temporary_database() {
        std::error_code error;
        std::filesystem::remove_all(path, error);
    }
};

} // namespace

static_assert(fyg::admission_policy<accept_admission>);
static_assert(fyg::transport_policy<mock_transport>);

TEST_CASE("memory store applies batches atomically and bounds scans") {
    fyg::store_limits limits;
    limits.max_total_bytes   = 4;
    limits.max_batch_entries = 4;
    limits.max_scan_results  = 1;
    fyg::memory_store store {limits};

    const std::array entries {
        fyg::store_entry {"a", {std::byte {1}}               },
         fyg::store_entry {"b", {std::byte {2}, std::byte {3}}}
    };
    const auto write_result = store.write_batch(entries);
    REQUIRE_FALSE(write_result);
    CHECK(write_result.error() == fyg::store_error::limit_exceeded);
    CHECK_FALSE(store.get("a")->has_value());

    fyg::store_limits scan_limits;
    scan_limits.max_scan_results = 1;
    fyg::memory_store scan_store {scan_limits};
    const std::array first_value {std::byte {1}};
    const std::array second_value {std::byte {2}};
    REQUIRE(scan_store.put("a", first_value));
    REQUIRE(scan_store.put("ab", second_value));
    const auto scan_result = scan_store.scan_prefix("a", 2);
    REQUIRE_FALSE(scan_result);
    CHECK(scan_result.error() == fyg::store_error::limit_exceeded);
    REQUIRE(scan_store.scan_prefix("a", 1));
}

TEST_CASE("wire frames round trip and reject malformed or oversized data") {
    fyg::wire_frame frame {
        .kind        = fyg::frame_kind::routed_message,
        .source      = make_node_id(1),
        .destination = make_node_id(2),
        .incarnation = 3,
        .sequence    = 42,
        .hop_limit   = 5,
        .payload     = {std::byte {0x12}, std::byte {0x34}}
    };

    const auto encoded = fyg::encode_frame(frame, 128);
    REQUIRE(encoded);
    CHECK(encoded->size() == fyg::wire_header_size + frame.payload.size());
    const auto decoded = fyg::decode_frame(*encoded, 128);
    REQUIRE(decoded);
    CHECK(decoded->kind == frame.kind);
    CHECK(decoded->source == frame.source);
    CHECK(decoded->destination == frame.destination);
    CHECK(decoded->incarnation == frame.incarnation);
    CHECK(decoded->sequence == frame.sequence);
    CHECK(decoded->hop_limit == frame.hop_limit);
    CHECK(decoded->payload == frame.payload);

    CHECK(fyg::encode_frame(frame, fyg::wire_header_size).error() == fyg::frame_error::too_large);
    CHECK(fyg::decode_frame(*encoded, fyg::wire_header_size).error() == fyg::frame_error::too_large);

    auto malformed    = *encoded;
    malformed.front() = std::byte {0};
    CHECK(fyg::decode_frame(malformed, 128).error() == fyg::frame_error::bad_magic);
    malformed                            = *encoded;
    malformed[fyg::wire_header_size - 1] = std::byte {0xff};
    CHECK(fyg::decode_frame(malformed, 128).error() == fyg::frame_error::invalid_payload_length);
}

TEST_CASE("network state converges by incarnation and sequence while retaining stale entries") {
    fyg::resource_limits limits;
    limits.state_expiry = std::chrono::milliseconds {10};
    fyg::network_state state {limits};
    const fyg::node_identity remote {make_node_id(1), 1};
    const std::array links {make_node_id(2)};
    const auto now = fyg::monotonic_time {} + std::chrono::milliseconds {1};

    REQUIRE(state.update_links(remote, 1, links, now) == fyg::update_result::new_incarnation);
    REQUIRE(state.update_links(remote, 2, links, now) == fyg::update_result::applied);
    CHECK(state.update_links(remote, 1, links, now) == fyg::update_result::duplicate);

    const std::array capabilities {
        fyg::capability_descriptor {fyg::capability_kind::event, "temperature", "1", "schema/temp"}
    };
    REQUIRE(state.update_capabilities(remote, 3, capabilities, now) == fyg::update_result::applied);
    const fyg::node_identity restarted {remote.id, 2};
    REQUIRE(state.update_links(restarted, 1, links, now) == fyg::update_result::new_incarnation);
    CHECK(state.find(remote.id)->capabilities.empty());
    CHECK(state.update_links(remote, 4, links, now) == fyg::update_result::stale_incarnation);

    state.expire(now + std::chrono::milliseconds {11});
    REQUIRE(state.find(remote.id) != nullptr);
    CHECK(state.find(remote.id)->links_stale);
}

TEST_CASE("link and capability advertisements encode with strict bounds") {
    fyg::resource_limits limits;
    const std::array links {make_node_id(2), make_node_id(3)};
    const auto encoded_links = fyg::encode_link_advertisement(links, limits);
    REQUIRE(encoded_links);
    const auto decoded_links = fyg::decode_link_advertisement(*encoded_links, limits);
    REQUIRE(decoded_links);
    CHECK(*decoded_links == std::vector<fyg::node_id>(links.begin(), links.end()));

    const std::array capabilities {
        fyg::capability_descriptor {fyg::capability_kind::service, "status", "v2", "schema/status"}
    };
    const auto encoded_capabilities = fyg::encode_capability_advertisement(capabilities, limits);
    REQUIRE(encoded_capabilities);
    const auto decoded_capabilities = fyg::decode_capability_advertisement(*encoded_capabilities, limits);
    REQUIRE(decoded_capabilities);
    CHECK(*decoded_capabilities == std::vector<fyg::capability_descriptor>(capabilities.begin(), capabilities.end()));

    auto malformed = *encoded_capabilities;
    malformed.pop_back();
    CHECK_FALSE(fyg::decode_capability_advertisement(malformed, limits));

    limits.max_peers = 1;
    CHECK(fyg::encode_link_advertisement(links, limits).error() == fyg::state_error::limit_exceeded);
}

TEST_CASE("discovered peers admit and converge link and capability state across multiple hops") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto c_endpoint = bus.make_endpoint("C");
    const fyg::node_identity a_identity {make_node_id(1), 1};
    const fyg::node_identity b_identity {make_node_id(2), 1};
    const fyg::node_identity c_identity {make_node_id(3), 1};
    fyg::resource_limits limits;
    limits.state_expiry = std::chrono::milliseconds {5};
    simulated_node a {a_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    simulated_node c {c_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    bus.connect(b_endpoint, c_endpoint);
    REQUIRE(b.advertise_capability({fyg::capability_kind::event, "temperature", "1", "schema/temp"}, fyg::monotonic_time {}));
    REQUIRE(a.start());
    REQUIRE(b.start());
    REQUIRE(c.start());
    drive_network(a, b, c);

    const auto a_b = a.topology().find(b_identity.id);
    const auto a_c = a.topology().find(c_identity.id);
    REQUIRE(a_b != nullptr);
    REQUIRE(a_c != nullptr);
    CHECK_FALSE(a_b->links_stale);
    CHECK_FALSE(a_c->links_stale);
    CHECK(a_c->links == std::vector<fyg::node_id> {b_identity.id});
    REQUIRE(a_b->capabilities.size() == 1);
    CHECK(a_b->capabilities.front().name == "temperature");

    bus.disconnect(b_endpoint, c_endpoint);
    drive_network_from(40, a, b, c);
    const auto updated_b = a.topology().find(b_identity.id);
    REQUIRE(updated_b != nullptr);
    CHECK(updated_b->links == std::vector<fyg::node_id> {a_identity.id});

    bus.connect(b_endpoint, c_endpoint);
    drive_network_from(80, a, b, c);
    const auto reconnected_b = a.topology().find(b_identity.id);
    REQUIRE(reconnected_b != nullptr);
    CHECK(reconnected_b->links == std::vector<fyg::node_id> {a_identity.id, c_identity.id});

    simulated_bus restart_bus;
    const auto restarted_endpoint = restart_bus.make_endpoint("A-restarted");
    simulated_node restarted {a_identity, limits, a.store(), allowlist_admission {}, simulated_transport {restarted_endpoint}};
    REQUIRE(restarted.start());
    const auto restored_local = restarted.topology().find(a_identity.id);
    REQUIRE(restored_local != nullptr);
    CHECK(restored_local->links == std::vector<fyg::node_id> {b_identity.id});
    CHECK(restored_local->links_stale);
    CHECK(restarted.topology().find(b_identity.id)->links_stale);
}

TEST_CASE("cycle links converge without duplicate or out-of-order state") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto c_endpoint = bus.make_endpoint("C");
    const fyg::node_identity a_identity {make_node_id(4), 1};
    const fyg::node_identity b_identity {make_node_id(5), 1};
    const fyg::node_identity c_identity {make_node_id(6), 1};
    simulated_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    simulated_node c {c_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    bus.connect(b_endpoint, c_endpoint);
    bus.connect(c_endpoint, a_endpoint);
    REQUIRE(a.start());
    REQUIRE(b.start());
    REQUIRE(c.start());
    drive_network(a, b, c);

    for (const auto& [node, expected_links] : std::array {
             std::pair {&a, std::vector {b_identity.id, c_identity.id}},
              std::pair {&b, std::vector {a_identity.id, c_identity.id}},
             std::pair {&c, std::vector {a_identity.id, b_identity.id}}
    }) {
        const auto local = node->topology().find(node->identity().id);
        REQUIRE(local != nullptr);
        auto links = local->links;
        std::ranges::sort(links, fyg::node_id_less {});
        auto expected = expected_links;
        std::ranges::sort(expected, fyg::node_id_less {});
        CHECK(links == expected);
    }
    CHECK(a_endpoint->pending.empty());
    CHECK(b_endpoint->pending.empty());
    CHECK(c_endpoint->pending.empty());
}

TEST_CASE("rejected and timed-out peers remain outside the admitted graph") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const fyg::node_identity a_identity {make_node_id(7), 1};
    const fyg::node_identity b_identity {make_node_id(8), 1};
    allowlist_admission reject_all {.allow_all = false};
    simulated_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, {}, fyg::memory_store {}, reject_all, simulated_transport {b_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    REQUIRE(a.start());
    REQUIRE(b.start());
    drive_network(a, b);
    CHECK(b.topology().find(b_identity.id) == nullptr);

    simulated_bus timeout_bus;
    const auto first_endpoint  = timeout_bus.make_endpoint("first");
    const auto second_endpoint = timeout_bus.make_endpoint("second");
    const fyg::node_identity first_identity {make_node_id(9), 1};
    const fyg::node_identity second_identity {make_node_id(10), 1};
    auto callbacks = std::make_shared<std::vector<fyg::admission_callback>>();
    fyg::resource_limits timeout_limits;
    timeout_limits.admission_timeout = std::chrono::milliseconds {5};
    simulated_node first {first_identity, timeout_limits, fyg::memory_store {}, allowlist_admission {},
                          simulated_transport {first_endpoint}};
    fyg::node<fyg::memory_store, delayed_admission, simulated_transport> second {
        second_identity, timeout_limits, fyg::memory_store {}, delayed_admission {callbacks}, simulated_transport {second_endpoint}};
    timeout_bus.connect(first_endpoint, second_endpoint);
    REQUIRE(first.start());
    REQUIRE(second.start());
    drive_network(first, second);
    REQUIRE(callbacks->size() == 1);
    callbacks->front()(fyg::admission_decision::accept);
    REQUIRE_FALSE(poll_all(fyg::monotonic_time {} + std::chrono::milliseconds {41}, second).has_value());
    CHECK(second.topology().find(second_identity.id) == nullptr);
}

TEST_CASE("admission receives only fresh validator services from trusted peers") {
    using open_node       = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    using validating_node = fyg::node<fyg::memory_store, capturing_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto c_endpoint = bus.make_endpoint("C");
    const fyg::node_identity a_identity {make_node_id(11), 1};
    const fyg::node_identity b_identity {make_node_id(12), 1};
    const fyg::node_identity c_identity {make_node_id(13), 1};
    auto candidates = std::make_shared<std::vector<fyg::peer_candidate>>();
    open_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    validating_node b {b_identity, {}, fyg::memory_store {}, capturing_admission {candidates}, simulated_transport {b_endpoint}};
    open_node c {c_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
    REQUIRE(a.advertise_capability({fyg::capability_kind::service, "peer-validator", "1", "schema/validation"}, fyg::monotonic_time {}));
    bus.connect(a_endpoint, b_endpoint);
    REQUIRE(a.start());
    REQUIRE(b.start());
    drive_network(a, b);
    bus.connect(b_endpoint, c_endpoint);
    REQUIRE(c.start());
    drive_network(a, b, c);

    const auto candidate =
        std::find_if(candidates->begin(), candidates->end(), [&](const auto& seen) { return seen.claimed_identity == c_identity.id; });
    REQUIRE(candidate != candidates->end());
    CHECK(std::ranges::find(candidate->trusted_peers, a_identity.id) != candidate->trusted_peers.end());
    CHECK(std::ranges::find(candidate->trusted_peers, c_identity.id) == candidate->trusted_peers.end());
    REQUIRE(candidate->trusted_services.size() == 1);
    CHECK(candidate->trusted_services.front().provider == a_identity.id);
    CHECK(candidate->trusted_services.front().capability.name == "peer-validator");
}

TEST_CASE("event catalogs and addressed messages cross the A-B-C/D-E graph") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto c_endpoint = bus.make_endpoint("C");
    const auto d_endpoint = bus.make_endpoint("D");
    const auto e_endpoint = bus.make_endpoint("E");
    const fyg::node_identity a_identity {make_node_id(20), 1};
    const fyg::node_identity b_identity {make_node_id(21), 1};
    const fyg::node_identity c_identity {make_node_id(22), 1};
    const fyg::node_identity d_identity {make_node_id(23), 1};
    const fyg::node_identity e_identity {make_node_id(24), 1};
    simulated_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    simulated_node c {c_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
    simulated_node d {d_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {d_endpoint}};
    simulated_node e {e_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {e_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    bus.connect(b_endpoint, c_endpoint);
    bus.connect(b_endpoint, d_endpoint);
    bus.connect(c_endpoint, e_endpoint);
    REQUIRE(e.register_event({"temperature", "1", "schema/temp"}, fyg::monotonic_time {}));
    REQUIRE(a.start());
    REQUIRE(b.start());
    REQUIRE(c.start());
    REQUIRE(d.start());
    REQUIRE(e.start());
    drive_network(a, b, c, d, e);

    const auto catalog = a.available_events();
    CHECK_FALSE(catalog.may_be_incomplete);
    CHECK_FALSE(catalog.may_be_stale);
    const auto event = std::ranges::find_if(
        catalog.events, [&](const auto& entry) { return entry.provider == e_identity.id && entry.descriptor.name == "temperature"; });
    REQUIRE(event != catalog.events.end());
    CHECK_FALSE(event->stale);

    const std::array payload {std::byte {0x53}, std::byte {0x2a}};
    auto send = a.send(e_identity.id, payload, fyg::monotonic_time {} + std::chrono::milliseconds {500});
    REQUIRE(send);
    auto completion = std::move(*send);
    drive_network_from(40, a, b, c, d, e);
    const auto received = e.take_received_messages();
    REQUIRE(received.size() == 1);
    REQUIRE(completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    const auto result = completion.get();
    CHECK(result.status == fyg::delivery_status::delivered);
    const std::vector expected_route {a_identity.id, b_identity.id, c_identity.id, e_identity.id};
    CHECK(result.last_known_route == expected_route);
    CHECK(received.front().source == a_identity.id);
    const fyg::byte_buffer expected_payload {payload.begin(), payload.end()};
    CHECK(received.front().payload == expected_payload);
}

TEST_CASE("service invocation routes request and response and reports missing services") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto e_endpoint = bus.make_endpoint("E");
    const fyg::node_identity a_identity {make_node_id(25), 1};
    const fyg::node_identity b_identity {make_node_id(26), 1};
    const fyg::node_identity e_identity {make_node_id(27), 1};
    simulated_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    simulated_node e {e_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {e_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    bus.connect(b_endpoint, e_endpoint);
    REQUIRE(e.register_service({"echo", "1", "schema/bytes", "schema/bytes"},
                               [](fyg::byte_buffer request, fyg::service_response_callback respond) {
                                   respond(std::move(request));
                               },
                               fyg::monotonic_time {}));
    REQUIRE(a.start());
    REQUIRE(b.start());
    REQUIRE(e.start());
    drive_network(a, b, e);

    const std::array request {std::byte {0x41}, std::byte {0x42}};
    auto invocation = a.invoke(e_identity.id, "echo", "1", request,
                               fyg::monotonic_time {} + std::chrono::milliseconds {500});
    REQUIRE(invocation);
    auto completion = std::move(*invocation);
    drive_network_from(40, a, b, e);
    REQUIRE(completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    const auto result = completion.get();
    CHECK(result.status == fyg::delivery_status::delivered);
    CHECK(result.service_code == fyg::service_status::success);
    const fyg::byte_buffer expected_response {request.begin(), request.end()};
    CHECK(result.response == expected_response);

    auto missing = a.invoke(e_identity.id, "missing", "1", request,
                            fyg::monotonic_time {} + std::chrono::milliseconds {1000});
    REQUIRE(missing);
    auto missing_completion = std::move(*missing);
    drive_network_from(80, a, b, e);
    REQUIRE(missing_completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    const auto missing_result = missing_completion.get();
    CHECK(missing_result.status == fyg::delivery_status::delivered);
    CHECK(missing_result.service_code == fyg::service_status::not_found);
}

TEST_CASE("route selection prefers a direct path when an alternate relay path exists") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto c_endpoint = bus.make_endpoint("C");
    const fyg::node_identity a_identity {make_node_id(28), 1};
    const fyg::node_identity b_identity {make_node_id(29), 1};
    const fyg::node_identity c_identity {make_node_id(30), 1};
    simulated_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    simulated_node c {c_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    bus.connect(b_endpoint, c_endpoint);
    bus.connect(a_endpoint, c_endpoint);
    REQUIRE(a.start());
    REQUIRE(b.start());
    REQUIRE(c.start());
    drive_network(a, b, c);

    const std::array payload {std::byte {0x7f}};
    auto send = a.send(c_identity.id, payload, fyg::monotonic_time {} + std::chrono::milliseconds {500});
    REQUIRE(send);
    auto completion = std::move(*send);
    drive_network_from(40, a, b, c);
    REQUIRE(completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    const auto result = completion.get();
    CHECK(result.status == fyg::delivery_status::delivered);
    const std::vector direct_route {a_identity.id, c_identity.id};
    CHECK(result.last_known_route == direct_route);
}

TEST_CASE("lost delivery acknowledgement leaves a successfully received message uncertain") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    fyg::resource_limits limits;
    limits.probe_timeout = std::chrono::milliseconds {20};
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const auto c_endpoint = bus.make_endpoint("C");
    const auto e_endpoint = bus.make_endpoint("E");
    const fyg::node_identity a_identity {make_node_id(38), 1};
    const fyg::node_identity b_identity {make_node_id(39), 1};
    const fyg::node_identity c_identity {make_node_id(40), 1};
    const fyg::node_identity e_identity {make_node_id(41), 1};
    simulated_node a {a_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    simulated_node c {c_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
    simulated_node e {e_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {e_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    bus.connect(b_endpoint, c_endpoint);
    bus.connect(c_endpoint, e_endpoint);
    REQUIRE(a.start());
    REQUIRE(b.start());
    REQUIRE(c.start());
    REQUIRE(e.start());
    drive_network(a, b, c, e);

    bus.silence_outgoing(b_endpoint, a_endpoint);
    const std::array payload {std::byte {0x21}};
    auto send = a.send(e_identity.id, payload, fyg::monotonic_time {} + std::chrono::milliseconds {80});
    REQUIRE(send);
    auto completion = std::move(*send);
    drive_network_from(40, a, b, c, e);
    REQUIRE_FALSE(poll_all(fyg::monotonic_time {} + std::chrono::milliseconds {80}, a, b, c, e).has_value());
    REQUIRE(completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    const auto result = completion.get();
    CHECK(result.status == fyg::delivery_status::delivery_uncertain);
    CHECK(result.failure_location_unknown);
    CHECK(result.observations.empty());
    const auto received = e.take_received_messages();
    REQUIRE(received.size() == 1);
    CHECK(received.front().source == a_identity.id);
}

TEST_CASE("failure probes return observed links and preserve unknown causes") {
    using simulated_node              = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    const fyg::resource_limits limits = [] {
        fyg::resource_limits value;
        value.probe_timeout = std::chrono::milliseconds {20};
        return value;
    }();
    const std::array payload {std::byte {0x01}};

    {
        simulated_bus bus;
        const auto a_endpoint = bus.make_endpoint("A");
        const auto b_endpoint = bus.make_endpoint("B");
        const auto c_endpoint = bus.make_endpoint("C");
        const auto e_endpoint = bus.make_endpoint("E");
        const fyg::node_identity a_identity {make_node_id(30), 1};
        const fyg::node_identity b_identity {make_node_id(31), 1};
        const fyg::node_identity c_identity {make_node_id(32), 1};
        const fyg::node_identity e_identity {make_node_id(33), 1};
        simulated_node a {a_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
        simulated_node b {b_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
        simulated_node c {c_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
        simulated_node e {e_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {e_endpoint}};
        bus.connect(a_endpoint, b_endpoint);
        bus.connect(b_endpoint, c_endpoint);
        bus.connect(c_endpoint, e_endpoint);
        REQUIRE(a.start());
        REQUIRE(b.start());
        REQUIRE(c.start());
        REQUIRE(e.start());
        drive_network(a, b, c, e);

        bus.disconnect(c_endpoint, e_endpoint);
        auto send = a.send(e_identity.id, payload, fyg::monotonic_time {} + std::chrono::milliseconds {80});
        REQUIRE(send);
        auto completion = std::move(*send);
        drive_network_from(40, a, b, c, e);
        REQUIRE_FALSE(poll_all(fyg::monotonic_time {} + std::chrono::milliseconds {80}, a, b, c, e).has_value());
        REQUIRE(completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
        const auto result = completion.get();
        CHECK(result.status == fyg::delivery_status::no_route);
        const std::vector expected_route {a_identity.id, b_identity.id, c_identity.id, e_identity.id};
        CHECK(result.last_known_route == expected_route);
        REQUIRE(result.failure_location.has_value());
        CHECK(result.failure_location->observer == c_identity.id);
        CHECK(result.failure_location->lost_peer == e_identity.id);
        CHECK_FALSE(result.failure_location_unknown);
    }

    {
        simulated_bus bus;
        const auto a_endpoint = bus.make_endpoint("A");
        const auto b_endpoint = bus.make_endpoint("B");
        const auto c_endpoint = bus.make_endpoint("C");
        const auto e_endpoint = bus.make_endpoint("E");
        const fyg::node_identity a_identity {make_node_id(34), 1};
        const fyg::node_identity b_identity {make_node_id(35), 1};
        const fyg::node_identity c_identity {make_node_id(36), 1};
        const fyg::node_identity e_identity {make_node_id(37), 1};
        simulated_node a {a_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
        simulated_node b {b_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
        simulated_node c {c_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {c_endpoint}};
        simulated_node e {e_identity, limits, fyg::memory_store {}, allowlist_admission {}, simulated_transport {e_endpoint}};
        bus.connect(a_endpoint, b_endpoint);
        bus.connect(b_endpoint, c_endpoint);
        bus.connect(c_endpoint, e_endpoint);
        REQUIRE(a.start());
        REQUIRE(b.start());
        REQUIRE(c.start());
        REQUIRE(e.start());
        drive_network(a, b, c, e);

        bus.silence(c_endpoint, e_endpoint);
        auto send = a.send(e_identity.id, payload, fyg::monotonic_time {} + std::chrono::milliseconds {80});
        REQUIRE(send);
        auto completion = std::move(*send);
        drive_network_from(40, a, b, c, e);
        REQUIRE_FALSE(poll_all(fyg::monotonic_time {} + std::chrono::milliseconds {80}, a, b, c, e).has_value());
        REQUIRE(completion.wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
        const auto result = completion.get();
        CHECK(result.status == fyg::delivery_status::delivery_uncertain);
        const std::vector expected_route {a_identity.id, b_identity.id, c_identity.id, e_identity.id};
        CHECK(result.last_known_route == expected_route);
        CHECK(result.failure_location_unknown);
        CHECK_FALSE(result.failure_location.has_value());
        CHECK_FALSE(result.observations.empty());
    }
}

TEST_CASE("node waits for connection readiness before sending a handshake") {
    auto sent_endpoints = std::make_shared<std::vector<std::string>>();
    mock_transport transport;
    transport.require_connection = true;
    transport.sent_endpoints     = sent_endpoints;
    transport.pending            = {
        {.kind = fyg::transport_event_kind::peer_discovered, .endpoint = "nearby-1" },
        {.kind = fyg::transport_event_kind::peer_discovered, .endpoint = "nearby-2" },
        {.kind = fyg::transport_event_kind::peer_connected,  .endpoint = "connected"},
    };
    fyg::resource_limits limits;
    limits.max_transport_events_per_poll = 1;
    limits.max_peers                     = 1;
    fyg::node node {
        {make_node_id(3), 1},
        limits, fyg::memory_store {},
        accept_admission {},
        std::move(transport)
    };

    REQUIRE(node.start());
    REQUIRE(node.poll(fyg::monotonic_time {}));
    REQUIRE(node.poll(fyg::monotonic_time {}));
    CHECK(sent_endpoints->empty());
    REQUIRE(node.poll(fyg::monotonic_time {}));
    CHECK(*sent_endpoints == std::vector<std::string> {"connected"});
}

TEST_CASE("node composes transports and bounds caller-driven polling") {
    using test_node = fyg::node<fyg::memory_store, accept_admission, mock_transport, mock_transport>;
    fyg::resource_limits limits;
    limits.max_transport_events_per_poll = 2;

    mock_transport first;
    first.pending.push_back({.kind = fyg::transport_event_kind::peer_discovered, .endpoint = "first"});
    mock_transport second;
    second.pending.push_back({.kind = fyg::transport_event_kind::peer_connected, .endpoint = "second"});
    test_node node {
        {make_node_id(9), 1},
        limits, fyg::memory_store {},
        accept_admission {},
        std::move(first), std::move(second)
    };

    REQUIRE(node.start());
    CHECK(node.started());
    const auto events = node.poll(std::chrono::steady_clock::now());
    REQUIRE(events);
    REQUIRE(events->size() == 2);
    CHECK(events->at(0).transport_index == 0);
    CHECK(events->at(1).transport_index == 1);
    node.stop();
    CHECK_FALSE(node.started());
    CHECK(node.poll(std::chrono::steady_clock::now()).error().code == fyg::node_error_code::not_started);
}

TEST_CASE("node rejects a transport that violates the polling event limit") {
    mock_transport transport;
    transport.exceed_poll_limit = true;
    fyg::resource_limits limits;
    limits.max_transport_events_per_poll = 2;
    fyg::node node {
        {make_node_id(3), 1},
        limits, fyg::memory_store {},
        accept_admission {},
        std::move(transport)
    };

    REQUIRE(node.start());
    const auto result = node.poll(std::chrono::steady_clock::now());
    REQUIRE_FALSE(result);
    CHECK(result.error().code == fyg::node_error_code::transport_poll_limit_exceeded);
    CHECK(result.error().transport_index == 0);
}

TEST_CASE("node exposes asynchronous transport errors within the polling limit") {
    mock_transport first;
    mock_transport second;
    second.pending.push_back({.kind = fyg::transport_event_kind::error, .error = fyg::transport_error::unsupported_role});
    second.pending.push_back(
        {.kind = fyg::transport_event_kind::error, .endpoint = "peer", .error = fyg::transport_error::permission_denied});
    fyg::resource_limits limits;
    limits.max_transport_events_per_poll = 1;
    fyg::node node {
        {make_node_id(3), 1},
        limits, fyg::memory_store {},
        accept_admission {},
        std::move(first), std::move(second)
    };

    REQUIRE(node.start());
    const auto first_poll = node.poll(fyg::monotonic_time {});
    REQUIRE(first_poll);
    REQUIRE(first_poll->size() == 1);
    CHECK(first_poll->front().transport_index == 1);
    CHECK(first_poll->front().event.endpoint.empty());
    REQUIRE(first_poll->front().event.error);
    CHECK(*first_poll->front().event.error == fyg::transport_error::unsupported_role);

    const auto second_poll = node.poll(fyg::monotonic_time {});
    REQUIRE(second_poll);
    REQUIRE(second_poll->size() == 1);
    CHECK(second_poll->front().transport_index == 1);
    CHECK(second_poll->front().event.endpoint == "peer");
    REQUIRE(second_poll->front().event.error);
    CHECK(*second_poll->front().event.error == fyg::transport_error::permission_denied);
}

TEST_CASE("transport error events do not themselves disconnect admitted peers") {
    using simulated_node = fyg::node<fyg::memory_store, allowlist_admission, simulated_transport>;
    simulated_bus bus;
    const auto a_endpoint = bus.make_endpoint("A");
    const auto b_endpoint = bus.make_endpoint("B");
    const fyg::node_identity a_identity {make_node_id(1), 1};
    const fyg::node_identity b_identity {make_node_id(2), 1};
    simulated_node a {a_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {a_endpoint}};
    simulated_node b {b_identity, {}, fyg::memory_store {}, allowlist_admission {}, simulated_transport {b_endpoint}};
    bus.connect(a_endpoint, b_endpoint);
    REQUIRE(a.start());
    REQUIRE(b.start());
    drive_network(a, b);
    REQUIRE(a.topology().find(a_identity.id));
    REQUIRE(a.topology().find(a_identity.id)->links == std::vector<fyg::node_id> {b_identity.id});

    a_endpoint->pending.push_back({.kind = fyg::transport_event_kind::error, .endpoint = "B", .error = fyg::transport_error::io_error});
    const auto result = a.poll(fyg::monotonic_time {} + std::chrono::milliseconds {40});
    REQUIRE(result);
    REQUIRE(result->size() == 1);
    CHECK(result->front().event.error == fyg::transport_error::io_error);
    CHECK(a.topology().find(a_identity.id)->links == std::vector<fyg::node_id> {b_identity.id});

    bus.disconnect(a_endpoint, b_endpoint);
    REQUIRE(a.poll(fyg::monotonic_time {} + std::chrono::milliseconds {41}));
    CHECK(a.topology().find(a_identity.id)->links.empty());
}

TEST_CASE("node validates asynchronous transport error events") {
    fyg::transport_event event;
    fyg::node_error_code expected_error {};
    SECTION("error events require a code") {
        event.kind     = fyg::transport_event_kind::error;
        expected_error = fyg::node_error_code::transport_event_invalid_error;
    }
    SECTION("other events cannot carry an error code") {
        event.kind     = fyg::transport_event_kind::peer_connected;
        event.endpoint = "peer";
        event.error    = fyg::transport_error::io_error;
        expected_error = fyg::node_error_code::transport_event_invalid_error;
    }
    SECTION("error endpoints remain bounded") {
        event.kind     = fyg::transport_event_kind::error;
        event.endpoint = "oversized";
        event.error    = fyg::transport_error::io_error;
        expected_error = fyg::node_error_code::transport_event_invalid_endpoint;
    }
    SECTION("peer events still require an endpoint") {
        event.kind     = fyg::transport_event_kind::peer_disconnected;
        expected_error = fyg::node_error_code::transport_event_invalid_endpoint;
    }

    mock_transport transport;
    transport.pending.push_back(std::move(event));
    fyg::resource_limits limits;
    limits.max_endpoint_size = 4;
    fyg::node node {
        {make_node_id(3), 1},
        limits, fyg::memory_store {},
        accept_admission {},
        std::move(transport)
    };
    REQUIRE(node.start());
    const auto result = node.poll(fyg::monotonic_time {});
    REQUIRE_FALSE(result);
    CHECK(result.error().code == expected_error);
    CHECK(result.error().transport_index == 0);
}

#if defined(FYG_HAS_ROCKSDB)
TEST_CASE("RocksDB store recovers an atomic snapshot after reopening") {
    temporary_database database;
    const std::array snapshot {
        fyg::store_entry {"graph/node-a",   {std::byte {1}, std::byte {2}}},
         fyg::store_entry {"identity/local", {std::byte {3}}               }
    };
    {
        fyg::rocksdb_store store {database.path.string()};
        REQUIRE(store.write_batch(snapshot));
    }

    {
        fyg::rocksdb_store recovered {database.path.string()};
        const auto graph = recovered.get("graph/node-a");
        REQUIRE(graph);
        REQUIRE(graph->has_value());
        const fyg::byte_buffer expected_value {std::byte {1}, std::byte {2}};
        CHECK(graph->value() == expected_value);
        const auto entries = recovered.scan_prefix("", 2);
        REQUIRE(entries);
        REQUIRE(entries->size() == 2);
    }
}

TEST_CASE("RocksDB store rejects batches that exceed configured capacity") {
    temporary_database database;
    fyg::store_limits limits;
    limits.max_entries     = 1;
    limits.max_total_bytes = 3;
    fyg::rocksdb_store store {database.path.string(), limits};
    const std::array too_many_entries {
        fyg::store_entry {"a", {std::byte {1}}},
         fyg::store_entry {"b", {std::byte {2}}}
    };

    const auto result = store.write_batch(too_many_entries);
    REQUIRE_FALSE(result);
    CHECK(result.error() == fyg::store_error::limit_exceeded);
    CHECK_FALSE(store.get("a")->has_value());
    CHECK_FALSE(store.get("b")->has_value());
}
#endif