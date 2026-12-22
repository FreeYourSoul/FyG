#include <fyg/local_transport.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <system_error>
#include <utility>

#if defined(__linux__)
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/random.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <unistd.h>
#endif

namespace fyg {

struct local_transport::implementation {
    explicit implementation(local_transport_options requested)
        : options(std::move(requested)) {}
    ~implementation() { stop(); }

    local_transport_options options;
    bool started {};

#if defined(__linux__)
    static constexpr std::size_t endpoint_id_size   = 32;
    static constexpr std::size_t preface_size       = 8 + endpoint_id_size;
    static constexpr std::size_t length_prefix_size = 4;
    static constexpr std::size_t io_chunk_size      = 16 * 1024;
    static constexpr std::array<char, 8> preface_magic {'F', 'Y', 'G', 'I', 'P', 'C', '1', '!'};

    struct candidate {
        std::string id;
        std::string filename;
        pid_t pid {};
        dev_t device {};
        ino_t inode {};
        std::uint64_t scan_generation {};
        monotonic_time retry_at {};
        bool discovery_event_queued {};
    };

    struct connection {
        enum class phase {
            connecting,
            handshake,
            connected
        } state {phase::handshake};

        int descriptor {-1};
        bool outgoing {};
        std::string expected_peer;
        std::string peer_id;
        std::array<char, preface_size> preface_in {};
        std::size_t preface_in_size {};
        std::array<char, preface_size> preface_out {};
        std::size_t preface_out_size {};
        bool preface_received {};
        bool preface_sent {};
        bool peer_credentials_checked {};
        bool connected_event_queued {};
        bool disconnected_event_queued {};
        bool failed {};
        std::optional<transport_error> pending_error;
        monotonic_time started_at {};
        std::deque<byte_buffer> outgoing_frames;
        std::size_t outgoing_offset {};
        std::size_t queued_bytes {};
        byte_buffer incoming_bytes;
    };

    int directory_descriptor {-1};
    int listener_descriptor {-1};
    DIR* directory_stream {};
    std::string directory_path;
    std::string own_id;
    std::string own_filename;
    std::vector<candidate> candidates;
    std::vector<std::unique_ptr<connection>> connections;
    std::deque<transport_event> events;
    std::optional<transport_error> pending_transport_error;
    std::uint64_t scan_generation {};
    monotonic_time next_full_scan {};
    bool scan_in_progress {};
    bool own_socket_bound {};
    dev_t own_device {};
    ino_t own_inode {};

    [[nodiscard]] static std::string endpoint_filename(pid_t pid, std::string_view id) {
        return "p" + std::to_string(pid) + "-" + std::string(id) + ".sock";
    }

    [[nodiscard]] static bool valid_endpoint_id(std::string_view id) noexcept {
        return id.size() == endpoint_id_size && std::ranges::all_of(id, [](const char character) {
                   return (character >= '0' && character <= '9') || (character >= 'a' && character <= 'f');
               });
    }

    [[nodiscard]] static std::expected<std::string, transport_error> random_endpoint_id() {
        std::array<unsigned char, endpoint_id_size / 2> bytes {};
        std::size_t offset {};
        while (offset < bytes.size()) {
            const auto count = ::getrandom(bytes.data() + offset, bytes.size() - offset, 0);
            if (count < 0 && errno == EINTR) {
                continue;
            }
            if (count <= 0) {
                return std::unexpected(transport_error::io_error);
            }
            offset += static_cast<std::size_t>(count);
        }

        constexpr char hex[] = "0123456789abcdef";
        std::string id(endpoint_id_size, '0');
        for (std::size_t index = 0; index < bytes.size(); ++index) {
            id[index * 2]     = hex[bytes[index] >> 4];
            id[index * 2 + 1] = hex[bytes[index] & 0x0f];
        }
        return id;
    }

    [[nodiscard]] std::expected<void, transport_error> validate_options() const noexcept {
        if (options.max_peers == 0 || options.max_peers > 1024 || options.max_queued_events == 0 || options.max_queued_frames_per_peer == 0
            || options.max_queued_bytes_per_peer < length_prefix_size + 1 || options.max_frame_size == 0
            || options.max_frame_size > std::numeric_limits<std::uint32_t>::max() || options.max_discovery_entries_per_poll == 0
            || options.discovery_interval.count() <= 0 || options.reconnect_interval.count() <= 0
            || options.handshake_timeout.count() <= 0) {
            return std::unexpected(transport_error::invalid_configuration);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, transport_error> open_discovery_directory() {
        std::filesystem::path path = options.discovery_directory;
        if (path.empty()) {
            if (const char* runtime_directory = std::getenv("XDG_RUNTIME_DIR");
                runtime_directory != nullptr && *runtime_directory != '\0') {
                path = std::filesystem::path(runtime_directory) / "fyg";
            } else {
                path = std::filesystem::path("/tmp") / ("fyg-" + std::to_string(::getuid()));
            }
        }

        std::error_code path_error;
        path = std::filesystem::absolute(path, path_error);
        if (path_error) {
            return std::unexpected(transport_error::invalid_peer);
        }
        directory_path = path.string();
        if (directory_path.empty() || directory_path.find('\0') != std::string::npos) {
            return std::unexpected(transport_error::invalid_peer);
        }
        if (::mkdir(directory_path.c_str(), S_IRWXU) < 0 && errno != EEXIST) {
            return std::unexpected(errno == EACCES ? transport_error::permission_denied : transport_error::io_error);
        }

        struct stat status {};
        if (::lstat(directory_path.c_str(), &status) < 0 || !S_ISDIR(status.st_mode) || S_ISLNK(status.st_mode)
            || status.st_uid != ::getuid() || (status.st_mode & (S_IRWXG | S_IRWXO)) != 0) {
            return std::unexpected(transport_error::permission_denied);
        }

        directory_descriptor = ::open(directory_path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (directory_descriptor < 0) {
            return std::unexpected(errno == EACCES ? transport_error::permission_denied : transport_error::io_error);
        }
        const int stream_descriptor = ::dup(directory_descriptor);
        if (stream_descriptor < 0) {
            return std::unexpected(transport_error::io_error);
        }
        directory_stream = ::fdopendir(stream_descriptor);
        if (directory_stream == nullptr) {
            (void) ::close(stream_descriptor);
            return std::unexpected(transport_error::io_error);
        }
        return {};
    }

    [[nodiscard]] std::expected<void, transport_error> open_listener() {
        const auto generated_id = random_endpoint_id();
        if (!generated_id) {
            return std::unexpected(generated_id.error());
        }
        own_id                 = *generated_id;
        own_filename           = endpoint_filename(::getpid(), own_id);
        const auto socket_path = directory_path + "/" + own_filename;
        if (socket_path.size() >= sizeof(sockaddr_un::sun_path)) {
            return std::unexpected(transport_error::invalid_peer);
        }

        listener_descriptor = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (listener_descriptor < 0) {
            return std::unexpected(errno == EACCES ? transport_error::permission_denied : transport_error::unavailable);
        }
        sockaddr_un address {};
        address.sun_family = AF_UNIX;
        std::ranges::copy(socket_path, address.sun_path);
        address.sun_path[socket_path.size()] = '\0';
        const auto address_size              = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + socket_path.size() + 1);
        if (::bind(listener_descriptor, reinterpret_cast<const sockaddr*>(&address), address_size) < 0) {
            return std::unexpected(errno == EACCES ? transport_error::permission_denied : transport_error::io_error);
        }
        own_socket_bound = true;
        struct stat own_status {};
        if (::fstatat(directory_descriptor, own_filename.c_str(), &own_status, AT_SYMLINK_NOFOLLOW) < 0 || !S_ISSOCK(own_status.st_mode)
            || own_status.st_uid != ::getuid()) {
            return std::unexpected(transport_error::io_error);
        }
        own_device = own_status.st_dev;
        own_inode  = own_status.st_ino;
        if (::chmod(socket_path.c_str(), S_IRUSR | S_IWUSR) < 0 || ::listen(listener_descriptor, static_cast<int>(options.max_peers)) < 0) {
            return std::unexpected(errno == EACCES ? transport_error::permission_denied : transport_error::io_error);
        }
        return {};
    }

    [[nodiscard]] bool queue_event(transport_event event) {
        if (events.size() >= options.max_queued_events) {
            return false;
        }
        events.push_back(std::move(event));
        return true;
    }

    [[nodiscard]] candidate* find_candidate(std::string_view id) noexcept {
        const auto found = std::ranges::find(candidates, id, &candidate::id);
        return found == candidates.end() ? nullptr : std::addressof(*found);
    }

    [[nodiscard]] bool has_connection(std::string_view id, const connection* except = nullptr) const noexcept {
        return std::ranges::any_of(connections, [&](const auto& current) {
            return current.get() != except && !current->failed && (current->peer_id == id || current->expected_peer == id);
        });
    }

    [[nodiscard]] std::size_t live_connection_count() const noexcept {
        return static_cast<std::size_t>(std::ranges::count_if(connections, [](const auto& current) { return !current->failed; }));
    }

    [[nodiscard]] static bool has_current_user_credentials(int descriptor) noexcept {
        ucred credentials {};
        socklen_t credentials_size = sizeof(credentials);
        return ::getsockopt(descriptor, SOL_SOCKET, SO_PEERCRED, &credentials, &credentials_size) == 0 && credentials.uid == ::getuid();
    }

    void drain_events(std::vector<transport_event>& result, std::size_t event_limit) {
        while (result.size() < event_limit && !events.empty()) {
            result.push_back(std::move(events.front()));
            events.pop_front();
        }
    }

    void queue_deferred_events() {
        if (pending_transport_error) {
            if (!queue_event({.kind = transport_event_kind::error, .error = pending_transport_error})) {
                return;
            }
            pending_transport_error.reset();
        }
        for (auto& peer : candidates) {
            if (peer.discovery_event_queued) {
                continue;
            }
            if (!queue_event({.kind = transport_event_kind::peer_discovered, .endpoint = peer.id})) {
                return;
            }
            peer.discovery_event_queued = true;
        }
        for (auto& current : connections) {
            if (current->failed) {
                if (current->pending_error) {
                    const auto endpoint = current->peer_id.empty() ? current->expected_peer : current->peer_id;
                    if (!queue_event({.kind = transport_event_kind::error, .endpoint = endpoint, .error = current->pending_error})) {
                        return;
                    }
                    current->pending_error.reset();
                }
                if (current->connected_event_queued && !current->disconnected_event_queued) {
                    if (!queue_event({.kind = transport_event_kind::peer_disconnected, .endpoint = current->peer_id})) {
                        return;
                    }
                    current->disconnected_event_queued = true;
                }
                continue;
            }
            if (current->state == connection::phase::connected && !current->connected_event_queued) {
                if (find_candidate(current->peer_id) == nullptr) {
                    continue;
                }
                if (!queue_event({.kind = transport_event_kind::peer_connected, .endpoint = current->peer_id})) {
                    return;
                }
                current->connected_event_queued = true;
            }
        }
        std::erase_if(connections, [](const auto& current) {
            return current->failed && !current->pending_error && (!current->connected_event_queued || current->disconnected_event_queued);
        });
    }

    [[nodiscard]] static std::optional<pid_t> parse_filename(std::string_view filename, std::string& id) {
        if (!filename.starts_with('p') || !filename.ends_with(".sock")) {
            return std::nullopt;
        }
        filename.remove_prefix(1);
        filename.remove_suffix(5);
        const auto separator = filename.find('-');
        if (separator == std::string_view::npos || separator == 0 || filename.size() - separator - 1 != endpoint_id_size) {
            return std::nullopt;
        }
        pid_t pid {};
        const auto [end, error] = std::from_chars(filename.data(), filename.data() + separator, pid);
        const auto parsed_id    = filename.substr(separator + 1);
        if (error != std::errc {} || end != filename.data() + separator || pid <= 0 || !valid_endpoint_id(parsed_id)) {
            return std::nullopt;
        }
        id.assign(parsed_id);
        return pid;
    }

    void remove_stale_candidate(std::string_view filename, const struct stat& observed) {
        struct stat current {};
        const std::string owned_name(filename);
        if (::fstatat(directory_descriptor, owned_name.c_str(), &current, AT_SYMLINK_NOFOLLOW) == 0 && S_ISSOCK(current.st_mode)
            && current.st_uid == ::getuid() && current.st_dev == observed.st_dev && current.st_ino == observed.st_ino) {
            (void) ::unlinkat(directory_descriptor, owned_name.c_str(), 0);
        }
    }

    void inspect_entry(const dirent& entry, monotonic_time now) {
        std::string id;
        const auto pid = parse_filename(entry.d_name, id);
        if (!pid || id == own_id) {
            return;
        }

        struct stat status {};
        if (::fstatat(directory_descriptor, entry.d_name, &status, AT_SYMLINK_NOFOLLOW) < 0 || !S_ISSOCK(status.st_mode)
            || status.st_uid != ::getuid()) {
            return;
        }
        if (::kill(*pid, 0) < 0 && errno == ESRCH) {
            remove_stale_candidate(entry.d_name, status);
            return;
        }

        if (auto* known = find_candidate(id); known != nullptr) {
            known->scan_generation = scan_generation;
            return;
        }
        if (candidates.size() >= options.max_peers) {
            return;
        }
        candidates.push_back({.id              = std::move(id),
                              .filename        = entry.d_name,
                              .pid             = *pid,
                              .device          = status.st_dev,
                              .inode           = status.st_ino,
                              .scan_generation = scan_generation,
                              .retry_at        = now});
    }

    void scan_directory(monotonic_time now) {
        if (directory_stream == nullptr) {
            return;
        }
        if (!scan_in_progress) {
            if (now < next_full_scan) {
                return;
            }
            ++scan_generation;
            if (scan_generation == 0) {
                ++scan_generation;
            }
            ::rewinddir(directory_stream);
            scan_in_progress = true;
        }

        std::size_t inspected {};
        while (inspected < options.max_discovery_entries_per_poll && events.size() < options.max_queued_events) {
            errno         = 0;
            dirent* entry = ::readdir(directory_stream);
            if (entry == nullptr) {
                if (errno != 0) {
                    pending_transport_error = transport_error::io_error;
                }
                scan_in_progress = false;
                next_full_scan   = now + options.discovery_interval;
                std::erase_if(candidates, [&](const candidate& peer) { return peer.scan_generation != scan_generation; });
                return;
            }
            ++inspected;
            inspect_entry(*entry, now);
        }
    }

    [[nodiscard]] bool configure_preface(connection& peer, std::string_view remote_id) {
        if (!valid_endpoint_id(remote_id)) {
            return false;
        }
        std::ranges::copy(preface_magic, peer.preface_out.begin());
        std::ranges::copy(own_id, peer.preface_out.begin() + static_cast<std::ptrdiff_t>(preface_magic.size()));
        return true;
    }

    [[nodiscard]] bool validate_preface(connection& peer) {
        if (!std::equal(preface_magic.begin(), preface_magic.end(), peer.preface_in.begin())) {
            return false;
        }
        const std::string_view remote_id(peer.preface_in.data() + preface_magic.size(), endpoint_id_size);
        if (!valid_endpoint_id(remote_id)) {
            return false;
        }
        if (peer.outgoing) {
            if (remote_id != peer.expected_peer || own_id >= remote_id) {
                return false;
            }
        } else {
            if (remote_id >= own_id || has_connection(remote_id, &peer)) {
                return false;
            }
            peer.peer_id.assign(remote_id);
            if (!configure_preface(peer, remote_id)) {
                return false;
            }
        }
        peer.preface_received = true;
        return true;
    }

    void fail_connection(connection& peer, monotonic_time now) noexcept {
        if (peer.failed) {
            return;
        }
        peer.failed        = true;
        peer.pending_error = transport_error::io_error;
        if (peer.descriptor >= 0) {
            (void) ::close(peer.descriptor);
            peer.descriptor = -1;
        }
        const auto id = peer.peer_id.empty() ? peer.expected_peer : peer.peer_id;
        if (auto* known = find_candidate(id); known != nullptr) {
            known->retry_at = now + options.reconnect_interval;
        }
    }

    void try_complete_handshake(connection& peer) {
        if (peer.failed || peer.state != connection::phase::handshake || !peer.preface_received || !peer.preface_sent
            || find_candidate(peer.peer_id) == nullptr) {
            return;
        }
        peer.state = connection::phase::connected;
    }

    void begin_outgoing_connections(monotonic_time now) {
        if (live_connection_count() >= options.max_peers) {
            return;
        }
        for (auto& peer : candidates) {
            if (own_id >= peer.id || now < peer.retry_at || has_connection(peer.id)) {
                continue;
            }
            if (live_connection_count() >= options.max_peers) {
                return;
            }

            const std::string path = directory_path + "/" + peer.filename;
            if (path.size() >= sizeof(sockaddr_un::sun_path)) {
                peer.retry_at = now + options.reconnect_interval;
                continue;
            }
            const int descriptor = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
            if (descriptor < 0) {
                peer.retry_at = now + options.reconnect_interval;
                continue;
            }
            sockaddr_un address {};
            address.sun_family = AF_UNIX;
            std::ranges::copy(path, address.sun_path);
            address.sun_path[path.size()] = '\0';
            const auto address_size       = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + path.size() + 1);
            const int connected           = ::connect(descriptor, reinterpret_cast<const sockaddr*>(&address), address_size);
            if (connected < 0 && errno != EINPROGRESS) {
                const int connect_error = errno;
                (void) ::close(descriptor);
                peer.retry_at = now + options.reconnect_interval;
                if (connect_error == ECONNREFUSED && (::kill(peer.pid, 0) < 0 && errno == ESRCH)) {
                    struct stat observed {};
                    if (::fstatat(directory_descriptor, peer.filename.c_str(), &observed, AT_SYMLINK_NOFOLLOW) == 0) {
                        remove_stale_candidate(peer.filename, observed);
                    }
                    peer.scan_generation = 0;
                }
                continue;
            }

            auto created           = std::make_unique<connection>();
            created->descriptor    = descriptor;
            created->outgoing      = true;
            created->state         = connected == 0 ? connection::phase::handshake : connection::phase::connecting;
            created->expected_peer = peer.id;
            created->peer_id       = peer.id;
            created->started_at    = now;
            if (!configure_preface(*created, peer.id)) {
                (void) ::close(descriptor);
                peer.retry_at = now + options.reconnect_interval;
                continue;
            }
            connections.push_back(std::move(created));
        }
    }

    void accept_connections(monotonic_time now) {
        std::size_t accepted_attempts {};
        while (live_connection_count() < options.max_peers && accepted_attempts < options.max_peers) {
            const int descriptor = ::accept4(listener_descriptor, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (descriptor < 0) {
                if (errno == EINTR) {
                    continue;
                }
                if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    pending_transport_error = transport_error::io_error;
                }
                return;
            }
            ++accepted_attempts;

            if (!has_current_user_credentials(descriptor)) {
                (void) ::close(descriptor);
                continue;
            }
            auto accepted                      = std::make_unique<connection>();
            accepted->descriptor               = descriptor;
            accepted->outgoing                 = false;
            accepted->state                    = connection::phase::handshake;
            accepted->peer_credentials_checked = true;
            accepted->started_at               = now;
            connections.push_back(std::move(accepted));
        }
    }

    [[nodiscard]] bool write_nonblocking(connection& peer, const char* data, std::size_t size, std::size_t& offset) {
        if (offset >= size) {
            return true;
        }
        const auto count = ::send(peer.descriptor, data + offset, std::min(size - offset, io_chunk_size), MSG_NOSIGNAL);
        if (count > 0) {
            offset += static_cast<std::size_t>(count);
            return true;
        }
        return count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
    }

    [[nodiscard]] bool read_preface(connection& peer) {
        if (peer.preface_in_size >= preface_size) {
            return validate_preface(peer);
        }
        const auto count = ::recv(peer.descriptor, peer.preface_in.data() + peer.preface_in_size, preface_size - peer.preface_in_size, 0);
        if (count > 0) {
            peer.preface_in_size += static_cast<std::size_t>(count);
            return peer.preface_in_size < preface_size || validate_preface(peer);
        }
        return count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
    }

    [[nodiscard]] bool parse_frames(connection& peer) {
        while (peer.incoming_bytes.size() >= length_prefix_size) {
            const auto* data      = peer.incoming_bytes.data();
            const auto frame_size = (static_cast<std::uint32_t>(std::to_integer<unsigned char>(data[0])) << 24)
                                  | (static_cast<std::uint32_t>(std::to_integer<unsigned char>(data[1])) << 16)
                                  | (static_cast<std::uint32_t>(std::to_integer<unsigned char>(data[2])) << 8)
                                  | static_cast<std::uint32_t>(std::to_integer<unsigned char>(data[3]));
            if (frame_size == 0 || frame_size > options.max_frame_size) {
                return false;
            }
            const auto packet_size = length_prefix_size + static_cast<std::size_t>(frame_size);
            if (peer.incoming_bytes.size() < packet_size || events.size() >= options.max_queued_events) {
                return true;
            }
            byte_buffer frame(peer.incoming_bytes.begin() + static_cast<std::ptrdiff_t>(length_prefix_size),
                              peer.incoming_bytes.begin() + static_cast<std::ptrdiff_t>(packet_size));
            peer.incoming_bytes.erase(peer.incoming_bytes.begin(), peer.incoming_bytes.begin() + static_cast<std::ptrdiff_t>(packet_size));
            if (!queue_event({.kind = transport_event_kind::frame_received, .endpoint = peer.peer_id, .frame = std::move(frame)})) {
                return true;
            }
        }
        return true;
    }

    [[nodiscard]] bool read_frames(connection& peer) {
        if (!parse_frames(peer)) {
            return false;
        }
        if (events.size() >= options.max_queued_events || peer.incoming_bytes.size() >= options.max_frame_size + length_prefix_size) {
            return true;
        }
        std::array<std::byte, io_chunk_size> chunk {};
        const auto remaining = options.max_frame_size + length_prefix_size - peer.incoming_bytes.size();
        const auto count     = ::recv(peer.descriptor, chunk.data(), std::min(chunk.size(), remaining), 0);
        if (count > 0) {
            peer.incoming_bytes.insert(peer.incoming_bytes.end(), chunk.begin(), chunk.begin() + count);
            return parse_frames(peer);
        }
        return count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
    }

    [[nodiscard]] bool flush_frames(connection& peer) {
        if (peer.outgoing_frames.empty()) {
            return true;
        }
        auto& packet     = peer.outgoing_frames.front();
        const auto count = ::send(peer.descriptor, packet.data() + peer.outgoing_offset,
                                  std::min(packet.size() - peer.outgoing_offset, io_chunk_size), MSG_NOSIGNAL);
        if (count > 0) {
            const auto written = static_cast<std::size_t>(count);
            peer.outgoing_offset += written;
            peer.queued_bytes -= written;
            if (peer.outgoing_offset == packet.size()) {
                peer.outgoing_frames.pop_front();
                peer.outgoing_offset = 0;
            }
            return true;
        }
        return count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
    }

    void service_connection(connection& peer, short readiness, monotonic_time now) {
        if (peer.failed) {
            return;
        }
        if (peer.state != connection::phase::connected && now - peer.started_at > options.handshake_timeout) {
            fail_connection(peer, now);
            return;
        }
        if ((readiness & (POLLERR | POLLNVAL)) != 0) {
            fail_connection(peer, now);
            return;
        }
        if (peer.state == connection::phase::connecting && (readiness & (POLLOUT | POLLHUP)) != 0) {
            int socket_error {};
            socklen_t error_size = sizeof(socket_error);
            if (::getsockopt(peer.descriptor, SOL_SOCKET, SO_ERROR, &socket_error, &error_size) < 0 || socket_error != 0) {
                fail_connection(peer, now);
                return;
            }
            peer.state = connection::phase::handshake;
        }

        if (!peer.peer_credentials_checked && peer.state != connection::phase::connecting) {
            if (!has_current_user_credentials(peer.descriptor)) {
                fail_connection(peer, now);
                return;
            }
            peer.peer_credentials_checked = true;
        }

        if (peer.state == connection::phase::handshake) {
            if (peer.outgoing && !peer.preface_sent && (readiness & POLLOUT) != 0) {
                std::size_t offset = peer.preface_out_size;
                if (!write_nonblocking(peer, peer.preface_out.data(), peer.preface_out.size(), offset)) {
                    fail_connection(peer, now);
                    return;
                }
                peer.preface_out_size = offset;
                peer.preface_sent     = offset == peer.preface_out.size();
            } else if (!peer.outgoing && !peer.peer_id.empty() && !peer.preface_sent && (readiness & POLLOUT) != 0) {
                std::size_t offset = peer.preface_out_size;
                if (!write_nonblocking(peer, peer.preface_out.data(), peer.preface_out.size(), offset)) {
                    fail_connection(peer, now);
                    return;
                }
                peer.preface_out_size = offset;
                peer.preface_sent     = offset == peer.preface_out.size();
            }
            if (!peer.preface_received && (readiness & (POLLIN | POLLHUP)) != 0) {
                const auto before = peer.preface_in_size;
                if (!read_preface(peer)) {
                    fail_connection(peer, now);
                    return;
                }
                if (peer.preface_in_size == before && (readiness & POLLHUP) != 0) {
                    fail_connection(peer, now);
                    return;
                }
            }
            try_complete_handshake(peer);
        }

        if (peer.state == connection::phase::connected) {
            if ((readiness & POLLIN) != 0 && peer.connected_event_queued && !read_frames(peer)) {
                fail_connection(peer, now);
                return;
            }
            if ((readiness & POLLOUT) != 0 && !flush_frames(peer)) {
                fail_connection(peer, now);
                return;
            }
            if ((readiness & POLLHUP) != 0) {
                fail_connection(peer, now);
            }
        }
    }

    [[nodiscard]] std::expected<void, transport_error> start() {
        if (started) {
            return {};
        }
        const auto valid = validate_options();
        if (!valid) {
            return valid;
        }
        const auto directory = open_discovery_directory();
        if (!directory) {
            stop();
            return directory;
        }
        const auto listener = open_listener();
        if (!listener) {
            stop();
            return listener;
        }
        started = true;
        return {};
    }

    [[nodiscard]] std::vector<transport_event> poll(monotonic_time now, std::size_t event_limit) {
        std::vector<transport_event> result;
        if (!started || event_limit == 0) {
            return result;
        }
        result.reserve(std::min(event_limit, options.max_queued_events));
        drain_events(result, event_limit);
        queue_deferred_events();
        scan_directory(now);
        begin_outgoing_connections(now);
        for (auto& current : connections) {
            if (!current->failed && current->state != connection::phase::connected
                && now - current->started_at > options.handshake_timeout) {
                fail_connection(*current, now);
            }
        }

        std::vector<pollfd> descriptors;
        std::vector<connection*> polled_connections;
        descriptors.reserve(connections.size() + 1);
        polled_connections.reserve(connections.size());
        descriptors.push_back({.fd      = listener_descriptor,
                               .events  = static_cast<short>(live_connection_count() < options.max_peers ? POLLIN : 0),
                               .revents = 0});
        for (auto& current : connections) {
            if (current->failed) {
                continue;
            }
            short requested = POLLERR | POLLHUP;
            if (current->state == connection::phase::connecting) {
                requested |= POLLOUT;
            } else if (current->state == connection::phase::handshake) {
                requested |= POLLIN;
                if ((current->outgoing || !current->peer_id.empty()) && !current->preface_sent) {
                    requested |= POLLOUT;
                }
            } else {
                if (current->connected_event_queued && events.size() < options.max_queued_events) {
                    requested |= POLLIN;
                }
                if (!current->outgoing_frames.empty()) {
                    requested |= POLLOUT;
                }
            }
            descriptors.push_back({.fd = current->descriptor, .events = requested, .revents = 0});
            polled_connections.push_back(current.get());
        }

        const int ready = ::poll(descriptors.data(), static_cast<nfds_t>(descriptors.size()), 0);
        if (ready < 0 && errno != EINTR) {
            pending_transport_error = transport_error::io_error;
        } else if (ready > 0) {
            if ((descriptors.front().revents & POLLIN) != 0) {
                accept_connections(now);
            }
            for (std::size_t index = 0; index < polled_connections.size(); ++index) {
                if (descriptors[index + 1].revents != 0) {
                    service_connection(*polled_connections[index], descriptors[index + 1].revents, now);
                }
            }
        }
        queue_deferred_events();
        drain_events(result, event_limit);
        return result;
    }

    [[nodiscard]] std::expected<void, transport_error> send(std::string_view endpoint, std::span<const std::byte> frame) {
        if (!started) {
            return std::unexpected(transport_error::unavailable);
        }
        auto found = std::ranges::find_if(connections, [&](const auto& peer) {
            return !peer->failed && peer->state == connection::phase::connected && peer->connected_event_queued
                && peer->peer_id == endpoint;
        });
        if (found == connections.end()) {
            return std::unexpected(transport_error::invalid_peer);
        }
        if (frame.empty() || frame.size() > options.max_frame_size || (*found)->outgoing_frames.size() >= options.max_queued_frames_per_peer
            || frame.size() + length_prefix_size
                   > options.max_queued_bytes_per_peer - std::min(options.max_queued_bytes_per_peer, (*found)->queued_bytes)) {
            return std::unexpected(transport_error::backpressure);
        }
        byte_buffer packet;
        packet.reserve(frame.size() + length_prefix_size);
        const auto size = static_cast<std::uint32_t>(frame.size());
        packet.push_back(static_cast<std::byte>((size >> 24) & 0xff));
        packet.push_back(static_cast<std::byte>((size >> 16) & 0xff));
        packet.push_back(static_cast<std::byte>((size >> 8) & 0xff));
        packet.push_back(static_cast<std::byte>(size & 0xff));
        packet.insert(packet.end(), frame.begin(), frame.end());
        (*found)->queued_bytes += packet.size();
        (*found)->outgoing_frames.push_back(std::move(packet));
        return {};
    }

    void stop() noexcept {
        if (listener_descriptor >= 0) {
            (void) ::close(listener_descriptor);
            listener_descriptor = -1;
        }
        for (auto& peer : connections) {
            if (peer->descriptor >= 0) {
                (void) ::close(peer->descriptor);
                peer->descriptor = -1;
            }
        }
        connections.clear();
        candidates.clear();
        events.clear();
        pending_transport_error.reset();
        if (directory_stream != nullptr) {
            (void) ::closedir(directory_stream);
            directory_stream = nullptr;
        }
        if (own_socket_bound && !directory_path.empty() && !own_filename.empty()) {
            struct stat current {};
            if (::fstatat(directory_descriptor, own_filename.c_str(), &current, AT_SYMLINK_NOFOLLOW) == 0 && S_ISSOCK(current.st_mode)
                && current.st_uid == ::getuid() && current.st_dev == own_device && current.st_ino == own_inode) {
                (void) ::unlinkat(directory_descriptor, own_filename.c_str(), 0);
            }
        }
        if (directory_descriptor >= 0) {
            (void) ::close(directory_descriptor);
            directory_descriptor = -1;
        }
        own_socket_bound = false;
        own_device       = {};
        own_inode        = {};
        own_id.clear();
        own_filename.clear();
        directory_path.clear();
        scan_generation  = 0;
        scan_in_progress = false;
        next_full_scan   = {};
        started          = false;
    }

#else
    [[nodiscard]] std::expected<void, transport_error> start() { return std::unexpected(transport_error::unavailable); }
    [[nodiscard]] std::vector<transport_event> poll(monotonic_time, std::size_t) { return {}; }
    [[nodiscard]] std::expected<void, transport_error> send(std::string_view, std::span<const std::byte>) {
        return std::unexpected(transport_error::unavailable);
    }
    void stop() noexcept { started = false; }
#endif
};

local_transport::local_transport(local_transport_options options)
    : implementation_(std::make_unique<implementation>(std::move(options))) {}
local_transport::~local_transport()                                     = default;
local_transport::local_transport(local_transport&&) noexcept            = default;
local_transport& local_transport::operator=(local_transport&&) noexcept = default;

std::expected<void, transport_error> local_transport::start() {
    if (!implementation_) {
        return std::unexpected(transport_error::unavailable);
    }
    return implementation_->start();
}

std::vector<transport_event> local_transport::poll(monotonic_time now, std::size_t event_limit) {
    if (!implementation_) {
        return {};
    }
    return implementation_->poll(now, event_limit);
}

std::expected<void, transport_error> local_transport::send(std::string_view endpoint, std::span<const std::byte> frame) {
    if (!implementation_) {
        return std::unexpected(transport_error::unavailable);
    }
    return implementation_->send(endpoint, frame);
}

void local_transport::stop() noexcept {
    if (implementation_) {
        implementation_->stop();
    }
}

} // namespace fyg