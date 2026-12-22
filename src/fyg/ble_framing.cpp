#include <fyg/ble_framing.hpp>

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

namespace fyg {
namespace {

constexpr std::byte magic_first {0x46};
constexpr std::byte magic_second {0x47};
constexpr std::byte version {1};

bool matches_uuid(std::string_view actual, std::string_view expected) noexcept {
    return std::ranges::equal(actual, expected, [](char value, char lower) {
        return value == lower || (value >= 'A' && value <= 'Z' && value + ('a' - 'A') == lower);
    });
}

void append_u32(byte_buffer& bytes, std::uint32_t value) {
    for (unsigned shift : {24u, 16u, 8u, 0u}) {
        bytes.push_back(static_cast<std::byte>((value >> shift) & 0xffu));
    }
}

std::uint32_t read_u32(std::span<const std::byte> bytes, std::size_t offset) {
    std::uint32_t result {};
    for (std::size_t index = 0; index < sizeof(result); ++index) {
        result = (result << 8) | std::to_integer<std::uint8_t>(bytes[offset + index]);
    }
    return result;
}

byte_buffer make_fragment(std::span<const std::byte> frame, std::uint32_t frame_id, std::size_t offset, std::size_t capacity) {
    const auto size = std::min(capacity, frame.size() - offset);
    byte_buffer fragment;
    fragment.reserve(ble_fragment_header_size + size);
    fragment.insert(fragment.end(), {magic_first, magic_second, version, std::byte {0}});
    append_u32(fragment, frame_id);
    append_u32(fragment, static_cast<std::uint32_t>(frame.size()));
    append_u32(fragment, static_cast<std::uint32_t>(offset));
    const auto begin = frame.begin() + static_cast<std::ptrdiff_t>(offset);
    fragment.insert(fragment.end(), begin, begin + static_cast<std::ptrdiff_t>(size));
    return fragment;
}

} // namespace

std::expected<void, ble_gatt_error> validate_ble_gatt_service(std::string_view service_uuid,
                                                              std::span<const ble_gatt_characteristic> characteristics) noexcept {
    if (!matches_uuid(service_uuid, ble_service_uuid)) {
        return std::unexpected(ble_gatt_error::wrong_service);
    }
    const auto is_write      = [](const auto& characteristic) { return matches_uuid(characteristic.uuid, ble_write_uuid); };
    const auto is_indication = [](const auto& characteristic) { return matches_uuid(characteristic.uuid, ble_indicate_uuid); };
    const auto writes        = std::ranges::count_if(characteristics, is_write);
    if (writes == 0) {
        return std::unexpected(ble_gatt_error::missing_write);
    }
    if (writes != 1) {
        return std::unexpected(ble_gatt_error::duplicate_write);
    }
    const auto indications = std::ranges::count_if(characteristics, is_indication);
    if (indications == 0) {
        return std::unexpected(ble_gatt_error::missing_indication);
    }
    if (indications != 1) {
        return std::unexpected(ble_gatt_error::duplicate_indication);
    }
    if (!std::ranges::find_if(characteristics, is_write)->write_with_response) {
        return std::unexpected(ble_gatt_error::write_with_response_unsupported);
    }
    const auto& indication = *std::ranges::find_if(characteristics, is_indication);
    if (!indication.indicate) {
        return std::unexpected(ble_gatt_error::indications_unsupported);
    }
    if (indication.notify) {
        return std::unexpected(ble_gatt_error::ambiguous_indications);
    }
    return {};
}

bool ble_fragment_limits::valid() const noexcept {
    return max_frame_size > 0 && max_frame_size <= std::numeric_limits<std::uint32_t>::max()
        && max_frame_size <= static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max())
        && max_value_size > ble_fragment_header_size && max_fragments > 0 && reassembly_timeout.count() > 0;
}

std::expected<std::vector<byte_buffer>, ble_fragment_error> fragment_ble_frame(std::span<const std::byte> frame, std::uint32_t frame_id,
                                                                               const ble_fragment_limits& limits) {
    if (!limits.valid()) {
        return std::unexpected(ble_fragment_error::invalid_limits);
    }
    if (frame_id == 0) {
        return std::unexpected(ble_fragment_error::invalid_frame_id);
    }
    if (frame.empty()) {
        return std::unexpected(ble_fragment_error::empty_frame);
    }
    if (frame.size() > limits.max_frame_size) {
        return std::unexpected(ble_fragment_error::frame_too_large);
    }
    const auto capacity = limits.max_value_size - ble_fragment_header_size;
    const auto count    = 1 + (frame.size() - 1) / capacity;
    if (count > limits.max_fragments) {
        return std::unexpected(ble_fragment_error::too_many_fragments);
    }

    std::vector<byte_buffer> fragments;
    fragments.reserve(count);
    for (std::size_t offset = 0; offset < frame.size();) {
        fragments.push_back(make_fragment(frame, frame_id, offset, capacity));
        offset += fragments.back().size() - ble_fragment_header_size;
    }
    return fragments;
}

bool ble_send_limits::valid() const noexcept { return fragments.valid() && max_queued_frames > 0 && max_queued_bytes > 0; }

ble_send_queue::ble_send_queue(ble_send_limits limits)
    : limits_(limits) {
    if (!limits_.valid()) {
        throw std::invalid_argument("invalid FyG BLE send limits");
    }
}

std::expected<void, ble_send_error> ble_send_queue::enqueue(std::span<const std::byte> frame) {
    if (failed_) {
        return std::unexpected(ble_send_error::connection_failed);
    }
    if (frame.empty()) {
        return std::unexpected(ble_send_error::empty_frame);
    }
    if (frame.size() > limits_.fragments.max_frame_size) {
        return std::unexpected(ble_send_error::frame_too_large);
    }
    const auto capacity = limits_.fragments.max_value_size - ble_fragment_header_size;
    if (1 + (frame.size() - 1) / capacity > limits_.fragments.max_fragments) {
        return std::unexpected(ble_send_error::too_many_fragments);
    }
    if (frames_.size() >= limits_.max_queued_frames || frame.size() > limits_.max_queued_bytes - queued_bytes_) {
        return std::unexpected(ble_send_error::queue_full);
    }
    if (next_frame_id_ == 0) {
        return std::unexpected(ble_send_error::frame_id_exhausted);
    }
    frames_.push_back(queued_frame {.bytes = byte_buffer(frame.begin(), frame.end()), .id = next_frame_id_});
    queued_bytes_ += frame.size();
    ++next_frame_id_;
    return {};
}

std::expected<std::optional<ble_outgoing_fragment>, ble_send_error> ble_send_queue::begin_fragment() {
    if (failed_) {
        return std::unexpected(ble_send_error::connection_failed);
    }
    if (in_flight_) {
        return std::unexpected(ble_send_error::fragment_in_flight);
    }
    if (frames_.empty()) {
        return std::optional<ble_outgoing_fragment> {};
    }
    if (next_completion_id_ == 0) {
        return std::unexpected(ble_send_error::completion_id_exhausted);
    }
    const auto& current = frames_.front();
    fragment_     = make_fragment(current.bytes, current.id, current.offset, limits_.fragments.max_value_size - ble_fragment_header_size);
    in_flight_id_ = next_completion_id_++;
    in_flight_    = true;
    return std::optional {
        ble_outgoing_fragment {std::span<const std::byte> {fragment_}, in_flight_id_}
    };
}

std::expected<void, ble_send_error> ble_send_queue::complete_fragment(std::uint64_t completion_id, bool acknowledged) {
    if (failed_) {
        return std::unexpected(ble_send_error::connection_failed);
    }
    if (!in_flight_) {
        return std::unexpected(ble_send_error::no_fragment_in_flight);
    }
    if (completion_id != in_flight_id_) {
        return std::unexpected(ble_send_error::invalid_completion);
    }
    in_flight_    = false;
    in_flight_id_ = 0;
    if (!acknowledged) {
        fragment_.clear();
        failed_ = true;
        return std::unexpected(ble_send_error::connection_failed);
    }
    auto& current = frames_.front();
    current.offset += fragment_.size() - ble_fragment_header_size;
    fragment_.clear();
    if (current.offset == current.bytes.size()) {
        queued_bytes_ -= current.bytes.size();
        frames_.pop_front();
    }
    return {};
}

void ble_send_queue::reset() noexcept {
    frames_.clear();
    fragment_.clear();
    queued_bytes_  = 0;
    next_frame_id_ = 1;
    in_flight_id_  = 0;
    in_flight_     = false;
    failed_        = false;
}

ble_reassembler::ble_reassembler(ble_fragment_limits limits)
    : limits_(limits) {
    if (!limits_.valid()) {
        throw std::invalid_argument("invalid FyG BLE fragment limits");
    }
}

std::expected<std::optional<byte_buffer>, ble_fragment_error> ble_reassembler::accept(std::span<const std::byte> fragment,
                                                                                      monotonic_time now) {
    if (in_progress() && (now < started_at_ || now - started_at_ >= limits_.reassembly_timeout)) {
        reset();
        return std::unexpected(ble_fragment_error::reassembly_expired);
    }
    if (fragment.size() <= ble_fragment_header_size || fragment.size() > limits_.max_value_size || fragment[0] != magic_first
        || fragment[1] != magic_second || fragment[3] != std::byte {0}) {
        reset();
        return std::unexpected(ble_fragment_error::malformed_fragment);
    }
    if (fragment[2] != version) {
        reset();
        return std::unexpected(ble_fragment_error::unsupported_version);
    }
    const auto frame_id     = read_u32(fragment, 4);
    const auto total        = static_cast<std::size_t>(read_u32(fragment, 8));
    const auto offset       = static_cast<std::size_t>(read_u32(fragment, 12));
    const auto payload_size = fragment.size() - ble_fragment_header_size;
    if (frame_id == 0 || total == 0 || total > limits_.max_frame_size || offset > total || payload_size > total - offset) {
        reset();
        return std::unexpected(ble_fragment_error::malformed_fragment);
    }
    if ((!in_progress() && offset != 0)
        || (in_progress() && (frame_id != frame_id_ || total != expected_size_ || offset != frame_.size()))) {
        reset();
        return std::unexpected(ble_fragment_error::unexpected_fragment);
    }
    if (!in_progress()) {
        frame_id_      = frame_id;
        expected_size_ = total;
        started_at_    = now;
        frame_.reserve(total);
    }
    if (++fragment_count_ > limits_.max_fragments) {
        reset();
        return std::unexpected(ble_fragment_error::too_many_fragments);
    }
    frame_.insert(frame_.end(), fragment.begin() + static_cast<std::ptrdiff_t>(ble_fragment_header_size), fragment.end());
    if (frame_.size() == expected_size_) {
        auto complete = std::move(frame_);
        reset();
        return {std::optional {std::move(complete)}};
    }
    return {std::optional<byte_buffer> {}};
}

void ble_reassembler::reset() noexcept {
    frame_.clear();
    started_at_     = {};
    expected_size_  = 0;
    fragment_count_ = 0;
    frame_id_       = 0;
}

bool ble_reassembler::expire(monotonic_time now) noexcept {
    if (in_progress() && (now < started_at_ || now - started_at_ >= limits_.reassembly_timeout)) {
        reset();
        return true;
    }
    return false;
}

} // namespace fyg