#ifndef FYG_IDENTITY_HPP
#define FYG_IDENTITY_HPP

#include <array>
#include <cstddef>
#include <cstdint>

namespace fyg {

/** Number of bytes in a network node identifier. */
inline constexpr std::size_t node_id_size = 16;

/** A stable, fixed-size network node identifier. The all-zero value is reserved for broadcast. */
class node_id {
  public:
    using storage_type = std::array<std::uint8_t, node_id_size>;

    constexpr node_id() noexcept = default;
    explicit constexpr node_id(storage_type bytes) noexcept
        : bytes_(bytes) {}

    /** Return the identifier's fixed-size byte representation. */
    [[nodiscard]] constexpr const storage_type& bytes() const noexcept { return bytes_; }

    /** Return true for the reserved all-zero broadcast identifier. */
    [[nodiscard]] constexpr bool is_broadcast() const noexcept {
        for (const auto byte : bytes_) {
            if (byte != 0) {
                return false;
            }
        }
        return true;
    }

    friend constexpr bool operator==(const node_id&, const node_id&) noexcept = default;

  private:
    storage_type bytes_ {};
};

/** A stable node identifier paired with a durable or freshly generated process incarnation. */
struct node_identity {
    node_id id {};
    std::uint64_t incarnation {};

    /** Return whether both the stable identifier and incarnation are initialized. */
    [[nodiscard]] constexpr bool valid() const noexcept { return !id.is_broadcast() && incarnation != 0; }
    friend constexpr bool operator==(const node_identity&, const node_identity&) noexcept = default;
};

/** Hash function suitable for associative containers keyed by `node_id`. */
struct node_id_hash {
    /** Hash all identifier bytes using FNV-1a. */
    [[nodiscard]] std::size_t operator()(const node_id& id) const noexcept {
        std::size_t hash = 1469598103934665603ULL;
        for (const auto byte : id.bytes()) {
            hash ^= byte;
            hash *= 1099511628211ULL;
        }
        return hash;
    }
};

/** Lexicographic comparison for deterministic associative containers keyed by `node_id`. */
struct node_id_less {
    [[nodiscard]] bool operator()(const node_id& lhs, const node_id& rhs) const noexcept { return lhs.bytes() < rhs.bytes(); }
};

} // namespace fyg

#endif // FYG_IDENTITY_HPP