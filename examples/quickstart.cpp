#include <fyg/memory_store.hpp>
#include <fyg/node.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <expected>
#include <future>
#include <iostream>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

// For this in-process demonstration only: neither peer identities nor frames are authenticated.
struct example_admission {
    void async_evaluate(const fyg::peer_candidate&, fyg::admission_callback callback) { callback(fyg::admission_decision::accept); }
};

struct example_endpoint {
    std::string name;
    bool started {};
    std::weak_ptr<example_endpoint> peer;
    std::deque<fyg::transport_event> events;
};

// A two-endpoint simulation, not an operating-system or BLE transport.
struct example_transport {
    std::shared_ptr<example_endpoint> endpoint;
    static constexpr std::size_t queue_limit = 64;

    std::expected<void, fyg::transport_error> start() {
        endpoint->started = true;
        return {};
    }

    std::vector<fyg::transport_event> poll(fyg::monotonic_time, std::size_t limit) {
        std::vector<fyg::transport_event> result;
        const auto count = std::min(limit, endpoint->events.size());
        result.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            result.push_back(std::move(endpoint->events.front()));
            endpoint->events.pop_front();
        }
        return result;
    }

    std::expected<void, fyg::transport_error> send(std::string_view peer_name, std::span<const std::byte> bytes) {
        const auto peer = endpoint->peer.lock();
        if (!endpoint->started || !peer || !peer->started || peer->name != peer_name) {
            return std::unexpected(fyg::transport_error::invalid_peer);
        }
        if (peer->events.size() >= queue_limit) {
            return std::unexpected(fyg::transport_error::backpressure);
        }
        peer->events.push_back({.kind     = fyg::transport_event_kind::frame_received,
                                .endpoint = endpoint->name,
                                .frame    = fyg::byte_buffer(bytes.begin(), bytes.end())});
        return {};
    }

    void stop() noexcept { endpoint->started = false; }
};

fyg::node_id example_id(std::uint8_t first_byte) {
    fyg::node_id::storage_type bytes {};
    bytes.front() = first_byte;
    return fyg::node_id {bytes};
}

int main() {
    using namespace std::chrono_literals;
    const fyg::node_identity a_identity {example_id(1), 1};
    const fyg::node_identity b_identity {example_id(2), 1};
    auto a_endpoint  = std::make_shared<example_endpoint>("A");
    auto b_endpoint  = std::make_shared<example_endpoint>("B");
    a_endpoint->peer = b_endpoint;
    b_endpoint->peer = a_endpoint;

    fyg::node a {a_identity, {}, fyg::memory_store {}, example_admission {}, example_transport {a_endpoint}};
    fyg::node b {b_identity, {}, fyg::memory_store {}, example_admission {}, example_transport {b_endpoint}};
    const auto start_time = fyg::monotonic_time {};
    if (!b.register_event({"temperature", "1", "schema/temp"}, start_time) || !a.start() || !b.start()) {
        std::cerr << "Could not initialize nodes\n";
        return 1;
    }

    // A real transport reports this only after each link can send and receive frames.
    a_endpoint->events.push_back({.kind = fyg::transport_event_kind::peer_connected, .endpoint = "B"});
    b_endpoint->events.push_back({.kind = fyg::transport_event_kind::peer_connected, .endpoint = "A"});
    auto drive = [&](int first_tick, int count) {
        for (int tick = first_tick; tick < first_tick + count; ++tick) {
            const auto now = start_time + tick * 1ms;
            if (!a.poll(now) || !b.poll(now)) {
                return false;
            }
        }
        return true;
    };

    if (!drive(0, 40)) {
        std::cerr << "Could not converge\n";
        return 1;
    }
    const auto catalog = a.available_events();
    const auto event   = std::ranges::find_if(catalog.events, [&](const auto& entry) {
        return entry.provider == b_identity.id && entry.descriptor.name == "temperature" && !entry.stale;
    });
    if (event == catalog.events.end()) {
        std::cerr << "Event not discovered\n";
        return 1;
    }
    std::cout << "Discovered " << event->descriptor.name << '\n';

    const std::array payload {std::byte {0x2a}};
    auto request = a.send(b_identity.id, payload, start_time + 500ms);
    if (!request || !drive(40, 40) || request->wait_for(0ms) != std::future_status::ready) {
        std::cerr << "Send did not complete\n";
        return 1;
    }
    const auto result   = request->get();
    const auto received = b.take_received_messages();
    if (result.status != fyg::delivery_status::delivered || received.size() != 1 || received.front().payload.size() != 1
        || received.front().payload.front() != payload.front()) {
        std::cerr << "Delivery failed\n";
        return 1;
    }
    std::cout << "Delivered one byte to B\n";
    a.stop();
    b.stop();
}