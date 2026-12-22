#ifndef FYG_BLE_FRAMING_HPP
#define FYG_BLE_FRAMING_HPP

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <expected>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <fyg/storage.hpp>
#include <fyg/transport.hpp>

namespace fyg {

/** Fixed GATT service and characteristic UUIDs used by version 1 of the FyG BLE protocol. */
inline constexpr char ble_service_uuid[] = "fb8f0001-8325-4eaf-9b25-32d946397253";
/** Client-to-server characteristic, written with response. */
inline constexpr char ble_write_uuid[] = "fb8f0002-8325-4eaf-9b25-32d946397253";
/** Server-to-client characteristic, delivered by indication. */
inline constexpr char ble_indicate_uuid[] = "fb8f0003-8325-4eaf-9b25-32d946397253";

/** Properties discovered on one GATT characteristic. The UUID is borrowed for the duration of validation. */
struct ble_gatt_characteristic {
    /** Characteristic UUID in canonical 128-bit text form. */
    std::string_view uuid;
    /** A write request with response is supported. */
    bool write_with_response {};
    /** Indications are supported. */
    bool indicate {};
    /** Notifications are supported. */
    bool notify {};
};

/** A reason why a discovered GATT service cannot support the FyG BLE protocol. */
enum class ble_gatt_error {
    /** The service UUID is not the FyG service UUID. */
    wrong_service,
    /** No client-to-server characteristic was found. */
    missing_write,
    /** More than one client-to-server characteristic was found. */
    duplicate_write,
    /** No server-to-client characteristic was found. */
    missing_indication,
    /** More than one server-to-client characteristic was found. */
    duplicate_indication,
    /** The client-to-server characteristic cannot accept write requests. */
    write_with_response_unsupported,
    /** The server-to-client characteristic cannot indicate. */
    indications_unsupported,
    /** The server-to-client characteristic also advertises notifications. */
    ambiguous_indications,
};

/**
 * @brief Check a discovered FyG GATT service before establishing a link.
 * @param service_uuid UUID of the service containing the characteristics.
 * @param characteristics Characteristics belonging to that service; callers must bound discovery results.
 * @return Success or the first incompatibility. UUID comparison is ASCII case-insensitive.
 *
 * The indication characteristic must not also advertise notifications: some clients select
 * notifications when both are available, bypassing the required indication confirmation.
 * A successful check does not establish that the device, radio roles, or permissions work.
 */
[[nodiscard]] std::expected<void, ble_gatt_error>
validate_ble_gatt_service(std::string_view service_uuid, std::span<const ble_gatt_characteristic> characteristics) noexcept;

/** Byte size of the version 1 BLE fragment header. Multibyte fields use network byte order. */
inline constexpr std::size_t ble_fragment_header_size = 16;

/** Limits for one connection's GATT fragments and in-progress frame. */
struct ble_fragment_limits {
    /** Maximum size of a complete FyG wire frame. */
    std::size_t max_frame_size {4096};
    /** Maximum characteristic value in bytes (ATT MTU minus three), not the ATT MTU itself. */
    std::size_t max_value_size {20};
    /** Maximum number of fragments allowed per complete frame. */
    std::size_t max_fragments {4096};
    /** Maximum elapsed time from the first fragment to completion. */
    std::chrono::milliseconds reassembly_timeout {2000};

    /** Return whether these limits can represent a non-empty fragment. */
    [[nodiscard]] bool valid() const noexcept;
};

/** Explicit encoding and reassembly errors. */
enum class ble_fragment_error {
    invalid_limits,
    empty_frame,
    frame_too_large,
    too_many_fragments,
    invalid_frame_id,
    malformed_fragment,
    unsupported_version,
    unexpected_fragment,
    reassembly_expired,
};

/**
 * Split a non-empty FyG wire frame into ordered GATT characteristic values.
 * `frame_id` must be nonzero and must not be reused while a frame is in flight on the connection.
 * Allocation is bounded by the supplied limits; each characteristic value is at most `max_value_size` bytes.
 */
[[nodiscard]] std::expected<std::vector<byte_buffer>, ble_fragment_error>
fragment_ble_frame(std::span<const std::byte> frame, std::uint32_t frame_id, const ble_fragment_limits& limits);

/** Limits for one connection's outgoing queue; the byte limit excludes the temporary fragment buffer and container overhead. */
struct ble_send_limits {
    /** Framing limits negotiated for this connection. */
    ble_fragment_limits fragments {};
    /** Maximum number of queued frames, including a frame with an in-flight fragment. */
    std::size_t max_queued_frames {16};
    /** Maximum number of copied frame payload bytes retained in the queue. */
    std::size_t max_queued_bytes {64 * 1024};

    /** Return whether the framing and queue limits are usable. */
    [[nodiscard]] bool valid() const noexcept;
};

/** Errors from the per-connection BLE send queue. */
enum class ble_send_error {
    empty_frame,
    frame_too_large,
    too_many_fragments,
    queue_full,
    fragment_in_flight,
    no_fragment_in_flight,
    invalid_completion,
    connection_failed,
    frame_id_exhausted,
    completion_id_exhausted,
};

/** One characteristic value and the token that must accompany its asynchronous completion. */
struct ble_outgoing_fragment {
    /** Bytes remain valid only until the send queue completes or resets this fragment. */
    std::span<const std::byte> bytes;
    /** Queue-local token preventing an old callback from completing a newer fragment. */
    std::uint64_t completion_id {};
};

/**
 * Bounded FIFO sender for one BLE connection and direction.
 *
 * An adapter starts one fragment at a time and completes it only after the GATT write response
 * or indication confirmation. A failed or uncertain completion poisons the queue: disconnect,
 * discard the receiver's partial frame, and reset before sending on a new connection. A frame's
 * fragments must finish within the receiver's reassembly timeout. Frame IDs are not reused until
 * reset; on frame ID exhaustion reconnect and reset. If completion IDs are exhausted, replace the
 * queue only after old callbacks have been cancelled or drained. This class is not thread-safe.
 */
class ble_send_queue {
  public:
    /** Construct a sender; invalid limits throw `std::invalid_argument`. */
    explicit ble_send_queue(ble_send_limits limits);
    ble_send_queue(const ble_send_queue&)            = delete;
    ble_send_queue& operator=(const ble_send_queue&) = delete;
    ble_send_queue(ble_send_queue&&)                 = delete;
    ble_send_queue& operator=(ble_send_queue&&)      = delete;

    /** Copy one complete frame into the bounded queue; errors leave existing frames unchanged. */
    [[nodiscard]] std::expected<void, ble_send_error> enqueue(std::span<const std::byte> frame);

    /**
     * Begin sending the next fragment, or return an empty optional if the queue is empty.
     * The returned bytes are valid until completion, reset, or destruction of the queue.
     */
    [[nodiscard]] std::expected<std::optional<ble_outgoing_fragment>, ble_send_error> begin_fragment();

    /** Complete the matching in-flight fragment; false poisons the queue because receiver state is unknown. */
    [[nodiscard]] std::expected<void, ble_send_error> complete_fragment(std::uint64_t completion_id, bool acknowledged);

    /**
     * Discard pending frames after disconnecting and resetting the remote reassembler. The adapter
     * must ensure the operating system no longer reads the in-flight bytes before calling this.
     */
    void reset() noexcept;

    /** Return the number of frames retained, including the frame currently being sent. */
    [[nodiscard]] std::size_t queued_frames() const noexcept { return frames_.size(); }
    /** Return retained frame bytes, including already acknowledged fragments of the current frame. */
    [[nodiscard]] std::size_t queued_bytes() const noexcept { return queued_bytes_; }

  private:
    struct queued_frame {
        byte_buffer bytes;
        std::uint32_t id {};
        std::size_t offset {};
    };

    ble_send_limits limits_;
    std::deque<queued_frame> frames_;
    byte_buffer fragment_;
    std::size_t queued_bytes_ {};
    std::uint32_t next_frame_id_ {1};
    std::uint64_t next_completion_id_ {1};
    std::uint64_t in_flight_id_ {};
    bool in_flight_ {};
    bool failed_ {};
};

/**
 * Bounded, in-order reassembly for one BLE connection and one direction.
 * Each connection and direction needs its own instance. A completed frame is returned once;
 * malformed, out-of-order, or expired input resets the in-progress frame.
 */
class ble_reassembler {
  public:
    /** Construct a reassembler; invalid limits throw `std::invalid_argument`. */
    explicit ble_reassembler(ble_fragment_limits limits);

    /** Accept one characteristic value at `now`, returning a frame only after its last fragment. */
    [[nodiscard]] std::expected<std::optional<byte_buffer>, ble_fragment_error> //
    accept(std::span<const std::byte> fragment, monotonic_time now);

    /** Discard any partial frame, for example on disconnect. */
    void reset() noexcept;

    /** Discard an expired partial frame even when no further fragments arrive. */
    [[nodiscard]] bool expire(monotonic_time now) noexcept;

    /** Return whether a frame is currently being reassembled. */
    [[nodiscard]] bool in_progress() const noexcept { return frame_id_ != 0; }

  private:
    ble_fragment_limits limits_;
    byte_buffer frame_;
    monotonic_time started_at_ {};
    std::size_t expected_size_ {};
    std::size_t fragment_count_ {};
    std::uint32_t frame_id_ {};
};

} // namespace fyg

#endif // FYG_BLE_FRAMING_HPP