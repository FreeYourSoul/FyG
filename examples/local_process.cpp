#include <fyg/local_transport.hpp>
#include <fyg/memory_store.hpp>
#include <fyg/node.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iostream>
#include <optional>
#include <string_view>
#include <thread>
#include <utility>

namespace {

struct accept_example_peers {
    void async_evaluate(const fyg::peer_candidate&, fyg::admission_callback callback) { callback(fyg::admission_decision::accept); }
};

fyg::node_id make_id(std::uint8_t first_byte) {
    fyg::node_id::storage_type bytes {};
    bytes.front() = first_byte;
    return fyg::node_id {bytes};
}

} // namespace

int main(int argc, char** argv) {
    using namespace std::chrono_literals;
    if (argc != 2 || (std::string_view(argv[1]) != "server" && std::string_view(argv[1]) != "client")) {
        std::cerr << "Usage: fyg_local_example server|client\n";
        return 2;
    }

    const bool server = std::string_view(argv[1]) == "server";
    fyg::node node {
        fyg::node_identity {make_id(server ? 1 : 2), 1},
         {},
         fyg::memory_store {},
         accept_example_peers {},
         fyg::local_transport {}
    };
    auto now = fyg::monotonic_time::clock::now();
    if (server) {
        if (!node.register_event({"local-example", "1", "schema/bytes"}, now)
            || !node.register_service(
                {"echo", "1", "schema/bytes", "schema/bytes"},
                [](fyg::byte_buffer request, fyg::service_response_callback respond) { respond(std::move(request)); }, now)) {
            std::cerr << "Could not register the example capability\n";
            return 1;
        }
    }
    if (!node.start()) {
        std::cerr << "Could not start the Linux local transport\n";
        return 1;
    }

    if (server) {
        std::cout << "Local FyG server is polling; stop it with Ctrl+C\n";
        for (;;) {
            now = fyg::monotonic_time::clock::now();
            if (!node.poll(now)) {
                std::cerr << "Node poll failed\n";
                node.stop();
                return 1;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    std::optional<std::future<fyg::service_result>> invocation;
    const auto deadline = now + 30s;
    while (now < deadline) {
        now = fyg::monotonic_time::clock::now();
        if (!node.poll(now)) {
            std::cerr << "Node poll failed\n";
            node.stop();
            return 1;
        }
        if (!invocation) {
            const auto catalog   = node.available_events();
            const bool available = std::ranges::any_of(catalog.events, [](const auto& event) {
                return event.provider == make_id(1) && event.descriptor.name == "local-example" && !event.stale;
            });
            if (available) {
                const std::array request {std::byte {0x46}, std::byte {0x79}, std::byte {0x47}};
                auto result = node.invoke(make_id(1), "echo", "1", request, now + 5s);
                if (!result) {
                    std::cerr << "Could not invoke the echo service\n";
                    node.stop();
                    return 1;
                }
                invocation.emplace(std::move(*result));
            }
        } else if (invocation->wait_for(0ms) == std::future_status::ready) {
            const auto result = invocation->get();
            node.stop();
            if (result.status != fyg::delivery_status::delivered || result.service_code != fyg::service_status::success) {
                std::cerr << "The remote service did not complete successfully\n";
                return 1;
            }
            std::cout << "The local FyG peer echoed " << result.response.size() << " bytes\n";
            return 0;
        }
        std::this_thread::sleep_for(10ms);
    }

    node.stop();
    std::cerr << "Timed out waiting for the local FyG server\n";
    return 1;
}