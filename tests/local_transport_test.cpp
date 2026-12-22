#include <fyg/local_transport.hpp>
#include <fyg/memory_store.hpp>
#include <fyg/node.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <future>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include <catch2/catch_test_macros.hpp>

namespace {

struct private_directory {
    private_directory() {
        auto template_path = (std::filesystem::temp_directory_path() / "fyg-local-XXXXXX").string();
        REQUIRE(::mkdtemp(template_path.data()) != nullptr);
        path = template_path;
    }

    ~private_directory() { std::filesystem::remove_all(path); }

    std::filesystem::path path;
};

fyg::local_transport_options options_for(const std::filesystem::path& directory) {
    fyg::local_transport_options options;
    options.discovery_directory = directory;
    options.discovery_interval  = std::chrono::milliseconds {5};
    options.reconnect_interval  = std::chrono::milliseconds {5};
    options.handshake_timeout   = std::chrono::seconds {1};
    return options;
}

struct peer_endpoints {
    std::string first;
    std::string second;
};

bool wait_for_connections(fyg::local_transport& first, fyg::local_transport& second, peer_endpoints& endpoints) {
    auto now = fyg::monotonic_time::clock::now();
    for (int attempt = 0; attempt < 2000; ++attempt, now += std::chrono::milliseconds {1}) {
        const auto first_events  = first.poll(now, 64);
        const auto second_events = second.poll(now, 64);
        for (const auto& event : first_events) {
            if (event.kind == fyg::transport_event_kind::peer_connected) {
                endpoints.first = event.endpoint;
            }
        }
        for (const auto& event : second_events) {
            if (event.kind == fyg::transport_event_kind::peer_connected) {
                endpoints.second = event.endpoint;
            }
        }
        if (!endpoints.first.empty() && !endpoints.second.empty()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }
    return false;
}

struct accept_all {
    void async_evaluate(const fyg::peer_candidate&, fyg::admission_callback callback) { callback(fyg::admission_decision::accept); }
};

fyg::node_id make_id(std::uint8_t first_byte) {
    fyg::node_id::storage_type bytes {};
    bytes.front() = first_byte;
    return fyg::node_id {bytes};
}

struct child_process {
    pid_t pid {-1};
    int stop_writer {-1};

    child_process(pid_t child, int writer)
        : pid(child)
        , stop_writer(writer) {}
    child_process(const child_process&)            = delete;
    child_process& operator=(const child_process&) = delete;

    ~child_process() {
        if (pid > 0) {
            stop();
        }
    }

    int stop() {
        if (pid <= 0) {
            return 0;
        }
        const char signal = 'x';
        (void) ::send(stop_writer, &signal, sizeof(signal), MSG_NOSIGNAL);
        (void) ::close(stop_writer);
        stop_writer = -1;
        int status {};
        (void) ::waitpid(pid, &status, 0);
        pid = -1;
        return status;
    }
};

pid_t launch_service_process(const std::filesystem::path& directory, int stop_reader) {
    const pid_t child = ::fork();
    if (child != 0) {
        return child;
    }

    const auto flags = ::fcntl(stop_reader, F_GETFL, 0);
    if (flags < 0 || ::fcntl(stop_reader, F_SETFL, flags | O_NONBLOCK) < 0) {
        ::_exit(10);
    }
    auto options = options_for(directory);
    fyg::node provider {
        fyg::node_identity {make_id(2), 1},
         {},
         fyg::memory_store {},
         accept_all {},
         fyg::local_transport {options}
    };
    auto now = fyg::monotonic_time::clock::now();
    if (!provider.register_event({"child-capability", "1", "schema/empty"}, now)
        || !provider.register_service(
            {"echo", "1", "schema/bytes", "schema/bytes"},
            [](fyg::byte_buffer request, fyg::service_response_callback respond) { respond(std::move(request)); }, now)
        || !provider.start()) {
        ::_exit(11);
    }

    bool received_message {};
    const std::array expected {std::byte {0x41}, std::byte {0x42}};
    for (int attempt = 0; attempt < 10000; ++attempt) {
        now += std::chrono::milliseconds {1};
        if (!provider.poll(now)) {
            ::_exit(12);
        }
        const auto messages = provider.take_received_messages();
        received_message    = received_message || std::ranges::any_of(messages, [&](const auto& message) {
                               return message.payload == fyg::byte_buffer(expected.begin(), expected.end());
                           });
        char stop_signal {};
        if (::recv(stop_reader, &stop_signal, sizeof(stop_signal), 0) > 0) {
            provider.stop();
            (void) ::close(stop_reader);
            ::_exit(received_message ? 0 : 13);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }
    provider.stop();
    ::_exit(14);
}

} // namespace

TEST_CASE("Linux local transport discovers peers, exchanges bounded frames, and reports disconnection") {
    private_directory directory;
    auto options                       = options_for(directory.path);
    options.max_queued_frames_per_peer = 1;
    options.max_frame_size             = 128 * 1024;
    options.max_queued_bytes_per_peer  = 256 * 1024;
    fyg::local_transport first {options};
    fyg::local_transport second {options};
    REQUIRE(first.start());
    REQUIRE(second.start());

    peer_endpoints endpoints;
    REQUIRE(wait_for_connections(first, second, endpoints));

    const std::vector frame(64 * 1024, std::byte {0x2a});
    REQUIRE(first.send(endpoints.first, frame));
    const auto full = first.send(endpoints.first, frame);
    REQUIRE_FALSE(full);
    CHECK(full.error() == fyg::transport_error::backpressure);
    const std::vector oversized(options.max_frame_size + 1, std::byte {0x2a});
    const auto too_large = first.send(endpoints.first, oversized);
    REQUIRE_FALSE(too_large);
    CHECK(too_large.error() == fyg::transport_error::backpressure);

    auto now = fyg::monotonic_time::clock::now();
    bool received {};
    for (int attempt = 0; attempt < 2000 && !received; ++attempt, now += std::chrono::milliseconds {1}) {
        (void) first.poll(now, 64);
        const auto events = second.poll(now, 64);
        received          = std::ranges::any_of(events, [&](const auto& event) {
            return event.kind == fyg::transport_event_kind::frame_received && event.endpoint == endpoints.second
                && event.frame == fyg::byte_buffer(frame.begin(), frame.end());
        });
        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }
    CHECK(received);

    first.stop();
    bool disconnected {};
    bool error_reported {};
    for (int attempt = 0; attempt < 2000 && !disconnected; ++attempt, now += std::chrono::milliseconds {1}) {
        const auto events = second.poll(now, 64);
        disconnected      = std::ranges::any_of(events, [&](const auto& event) {
            return event.kind == fyg::transport_event_kind::peer_disconnected && event.endpoint == endpoints.second;
        });
        error_reported    = error_reported || std::ranges::any_of(events, [&](const auto& event) {
                             return event.kind == fyg::transport_event_kind::error && event.endpoint == endpoints.second
                                 && event.error == fyg::transport_error::io_error;
                         });
        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }
    CHECK(disconnected);
    CHECK(error_reported);

    fyg::local_transport restarted {options};
    REQUIRE(restarted.start());
    peer_endpoints reconnected_endpoints;
    CHECK(wait_for_connections(restarted, second, reconnected_endpoints));
}

TEST_CASE("Linux local transport removes stale sockets and rejects unsafe discovery directories") {
    private_directory directory;
    constexpr std::string_view stale_id = "00000000000000000000000000000000";
    const auto stale_name               = "p2147483647-" + std::string(stale_id) + ".sock";
    const auto stale_path               = directory.path / stale_name;
    const int stale_socket              = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    REQUIRE(stale_socket >= 0);
    sockaddr_un address {};
    address.sun_family   = AF_UNIX;
    const auto path_text = stale_path.string();
    REQUIRE(path_text.size() < sizeof(address.sun_path));
    std::ranges::copy(path_text, address.sun_path);
    address.sun_path[path_text.size()] = '\0';
    REQUIRE(::bind(stale_socket, reinterpret_cast<const sockaddr*>(&address),
                   static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + path_text.size() + 1))
            == 0);
    (void) ::close(stale_socket);

    fyg::local_transport transport {options_for(directory.path)};
    REQUIRE(transport.start());
    auto now = fyg::monotonic_time::clock::now();
    (void) transport.poll(now, 64);
    CHECK_FALSE(std::filesystem::exists(stale_path));
    transport.stop();

    const auto unsafe_directory = directory.path / "unsafe";
    REQUIRE(::mkdir(unsafe_directory.c_str(), S_IRWXU | S_IRGRP | S_IXGRP | S_IROTH | S_IXOTH) == 0);
    auto unsafe_options = options_for(unsafe_directory);
    fyg::local_transport unsafe {unsafe_options};
    const auto started = unsafe.start();
    REQUIRE_FALSE(started);
    CHECK(started.error() == fyg::transport_error::permission_denied);

    auto invalid_options      = options_for(directory.path);
    invalid_options.max_peers = 0;
    fyg::local_transport invalid {invalid_options};
    const auto invalid_start = invalid.start();
    REQUIRE_FALSE(invalid_start);
    CHECK(invalid_start.error() == fyg::transport_error::invalid_configuration);
}

TEST_CASE("Linux local transport carries node discovery, messages, and service calls across processes") {
    private_directory directory;
    int control_socket[2] {};
    REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, control_socket) == 0);
    const pid_t child = launch_service_process(directory.path, control_socket[0]);
    REQUIRE(child >= 0);
    (void) ::close(control_socket[0]);
    child_process process {child, control_socket[1]};

    auto options = options_for(directory.path);
    fyg::node client {
        fyg::node_identity {make_id(1), 1},
         {},
         fyg::memory_store {},
         accept_all {},
         fyg::local_transport {options}
    };
    auto now = fyg::monotonic_time::clock::now();
    REQUIRE(client.start());

    const auto deadline = now + std::chrono::seconds {8};
    bool capability_found {};
    while (now < deadline && !capability_found) {
        now += std::chrono::milliseconds {1};
        REQUIRE(client.poll(now));
        const auto catalog = client.available_events();
        capability_found   = std::ranges::any_of(catalog.events, [](const auto& event) {
            return event.provider == make_id(2) && event.descriptor.name == "child-capability" && !event.stale;
        });
        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }
    REQUIRE(capability_found);

    const std::array request {std::byte {0x41}, std::byte {0x42}};
    auto delivery   = client.send(make_id(2), request, now + std::chrono::seconds {5});
    auto invocation = client.invoke(make_id(2), "echo", "1", request, now + std::chrono::seconds {5});
    REQUIRE(delivery);
    REQUIRE(invocation);
    while (now < deadline
           && (delivery->wait_for(std::chrono::milliseconds {0}) != std::future_status::ready
               || invocation->wait_for(std::chrono::milliseconds {0}) != std::future_status::ready)) {
        now += std::chrono::milliseconds {1};
        REQUIRE(client.poll(now));
        std::this_thread::sleep_for(std::chrono::milliseconds {1});
    }
    REQUIRE(delivery->wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    REQUIRE(invocation->wait_for(std::chrono::milliseconds {0}) == std::future_status::ready);
    CHECK(delivery->get().status == fyg::delivery_status::delivered);
    const auto result = invocation->get();
    CHECK(result.status == fyg::delivery_status::delivered);
    CHECK(result.response == fyg::byte_buffer(request.begin(), request.end()));

    client.stop();
    const int child_status = process.stop();
    CHECK(WIFEXITED(child_status));
    CHECK(WEXITSTATUS(child_status) == 0);
}