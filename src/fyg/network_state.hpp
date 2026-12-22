#ifndef FYG_NETWORK_STATE_HPP
#define FYG_NETWORK_STATE_HPP

#include <cstddef>
#include <cstdint>
#include <expected>
#include <map>
#include <span>
#include <string>
#include <vector>

#include <fyg/identity.hpp>
#include <fyg/limits.hpp>
#include <fyg/storage.hpp>
#include <fyg/transport.hpp>

namespace fyg {

/** Category of a capability advertised by a node. */
enum class capability_kind : std::uint8_t {
    event   = 1,
    service = 2,
};

/** A named, versioned event or service capability advertised by its offering node. */
struct capability_descriptor {
    capability_kind kind {capability_kind::event};
    std::string name;
    std::string version;
    std::string schema;
    std::string response_schema;
    friend bool operator==(const capability_descriptor&, const capability_descriptor&) = default;
};

/** Last advertised state for a node, with freshness tracked independently by update category. */
struct node_advertisement {
    node_identity identity {};
    std::uint64_t link_sequence {};
    std::uint64_t capability_sequence {};
    std::vector<node_id> links;
    std::vector<capability_descriptor> capabilities;
    monotonic_time links_updated {};
    monotonic_time capabilities_updated {};
    bool links_stale {true};
    bool capabilities_stale {true};
};

enum class state_error {
    invalid_identity,
    invalid_advertisement,
    limit_exceeded,
};

enum class update_result {
    applied,
    new_incarnation,
    duplicate,
    stale_incarnation,
};

/** Bounded graph and capability state, retaining stale data for diagnostics and recovery. */
class network_state {
  public:
    explicit network_state(resource_limits limits);

    /** Apply one versioned link advertisement and report whether it changed the local snapshot. */
    [[nodiscard]] std::expected<update_result, state_error> update_links(node_identity identity, std::uint64_t sequence,
                                                                         std::span<const node_id> links, monotonic_time now);
    /** Apply one versioned capability advertisement and report whether it changed the local snapshot. */
    [[nodiscard]] std::expected<update_result, state_error> update_capabilities(node_identity identity, std::uint64_t sequence,
                                                                                std::span<const capability_descriptor> capabilities,
                                                                                monotonic_time now);

    /** Mark expired link and capability advertisements stale without deleting their last-known data. */
    void expire(monotonic_time now);
    /** Mark every restored advertisement stale because persisted state does not prove a live link. */
    void mark_all_stale() noexcept;
    /** Find a node's last advertisement, or return null if none is known. */
    [[nodiscard]] const node_advertisement* find(node_id id) const noexcept;
    /** Return the deterministic, bounded set of known node advertisements. */
    [[nodiscard]] const std::map<node_id, node_advertisement, node_id_less>& entries() const noexcept { return entries_; }

  private:
    struct prepared_entry {
        node_advertisement* entry {};
        bool new_incarnation {};
    };

    [[nodiscard]] std::expected<prepared_entry, state_error> prepare(node_identity identity);
    [[nodiscard]] bool valid_capability(const capability_descriptor& capability) const noexcept;

    resource_limits limits_;
    std::map<node_id, node_advertisement, node_id_less> entries_;
};

/** Encode a bounded neighbor list for a `link_state` frame payload. */
[[nodiscard]] std::expected<byte_buffer, state_error> encode_link_advertisement(std::span<const node_id> links,
                                                                                const resource_limits& limits);
/** Decode and validate one bounded neighbor list. */
[[nodiscard]] std::expected<std::vector<node_id>, state_error> decode_link_advertisement(std::span<const std::byte> payload,
                                                                                         const resource_limits& limits);
/** Encode bounded event and service descriptors for a `capability_state` frame payload. */
[[nodiscard]] std::expected<byte_buffer, state_error> encode_capability_advertisement(std::span<const capability_descriptor> capabilities,
                                                                                      const resource_limits& limits);
/** Decode and validate one bounded capability list. */
[[nodiscard]] std::expected<std::vector<capability_descriptor>, state_error>
decode_capability_advertisement(std::span<const std::byte> payload, const resource_limits& limits);

} // namespace fyg

#endif // FYG_NETWORK_STATE_HPP