#include <fyg/ble_framing.hpp>
#include <fyg/wire.hpp>

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

using namespace std::chrono_literals;

TEST_CASE("BLE GATT service validation requires unambiguous confirmed operations") {
    std::array characteristics {
        fyg::ble_gatt_characteristic {fyg::ble_write_uuid,    true,  false, false},
        fyg::ble_gatt_characteristic {fyg::ble_indicate_uuid, false, true,  false},
        fyg::ble_gatt_characteristic {"irrelevant",           false, false, false},
    };
    const auto check_error = [](const auto& result, fyg::ble_gatt_error error) {
        REQUIRE_FALSE(result);
        CHECK(result.error() == error);
    };

    SECTION("valid UUIDs are case insensitive and unrelated characteristics are ignored") {
        characteristics[0].uuid = "FB8F0002-8325-4EAF-9B25-32D946397253";
        REQUIRE(fyg::validate_ble_gatt_service("FB8F0001-8325-4EAF-9B25-32D946397253", characteristics));
    }
    SECTION("another service cannot be mistaken for FyG") {
        check_error(fyg::validate_ble_gatt_service("other", characteristics), fyg::ble_gatt_error::wrong_service);
    }
    SECTION("both characteristics must be present exactly once") {
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, {}), fyg::ble_gatt_error::missing_write);
        auto missing_write    = characteristics;
        missing_write[0].uuid = "other";
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, missing_write), fyg::ble_gatt_error::missing_write);
        auto duplicate_write    = characteristics;
        duplicate_write[2]      = duplicate_write[0];
        duplicate_write[2].uuid = "FB8F0002-8325-4EAF-9B25-32D946397253";
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, duplicate_write), fyg::ble_gatt_error::duplicate_write);
        auto missing_indication    = characteristics;
        missing_indication[1].uuid = "other";
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, missing_indication), fyg::ble_gatt_error::missing_indication);
        auto duplicate_indication = characteristics;
        duplicate_indication[2]   = duplicate_indication[1];
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, duplicate_indication), fyg::ble_gatt_error::duplicate_indication);
    }
    SECTION("writes must be acknowledged") {
        characteristics[0].write_with_response = false;
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, characteristics),
                    fyg::ble_gatt_error::write_with_response_unsupported);
    }
    SECTION("the return characteristic must indicate and not also notify") {
        characteristics[1].indicate = false;
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, characteristics), fyg::ble_gatt_error::indications_unsupported);
        characteristics[1].indicate = true;
        characteristics[1].notify   = true;
        check_error(fyg::validate_ble_gatt_service(fyg::ble_service_uuid, characteristics), fyg::ble_gatt_error::ambiguous_indications);
    }
}

TEST_CASE("BLE fragments have a portable byte order and reassemble at the minimum ATT MTU") {
    const fyg::ble_fragment_limits limits;
    const fyg::byte_buffer frame {std::byte {1}, std::byte {2}, std::byte {3}, std::byte {4}, std::byte {5}};
    auto fragments = fyg::fragment_ble_frame(frame, 0x01020304, limits);
    REQUIRE(fragments);
    REQUIRE(fragments->size() == 2);

    const fyg::byte_buffer expected_first {std::byte {0x46}, std::byte {0x47}, std::byte {1}, std::byte {0}, std::byte {1},
                                           std::byte {2},    std::byte {3},    std::byte {4}, std::byte {0}, std::byte {0},
                                           std::byte {0},    std::byte {5},    std::byte {0}, std::byte {0}, std::byte {0},
                                           std::byte {0},    std::byte {1},    std::byte {2}, std::byte {3}, std::byte {4}};
    CHECK(fragments->front() == expected_first);
    CHECK(fragments->back().size() == fyg::ble_fragment_header_size + 1);
    CHECK(fragments->back()[15] == std::byte {4});

    fyg::ble_reassembler receiver {limits};
    const auto now = fyg::monotonic_time {};
    auto first     = receiver.accept(fragments->front(), now);
    REQUIRE(first);
    CHECK_FALSE(first->has_value());
    CHECK(receiver.in_progress());
    auto last = receiver.accept(fragments->back(), now + 1ms);
    REQUIRE(last);
    REQUIRE(last->has_value());
    CHECK(last->value() == frame);
    CHECK_FALSE(receiver.in_progress());
}

TEST_CASE("BLE framing enforces sender size, fragment count, and identifier limits") {
    const fyg::byte_buffer frame(9, std::byte {0x42});
    fyg::ble_fragment_limits limits;
    CHECK(fyg::fragment_ble_frame({}, 1, limits).error() == fyg::ble_fragment_error::empty_frame);
    CHECK(fyg::fragment_ble_frame(frame, 0, limits).error() == fyg::ble_fragment_error::invalid_frame_id);
    limits.max_frame_size = 8;
    CHECK(fyg::fragment_ble_frame(frame, 1, limits).error() == fyg::ble_fragment_error::frame_too_large);
    limits.max_frame_size = frame.size();
    limits.max_fragments  = 2;
    CHECK(fyg::fragment_ble_frame(frame, 1, limits).error() == fyg::ble_fragment_error::too_many_fragments);
    limits.max_value_size = fyg::ble_fragment_header_size;
    CHECK(fyg::fragment_ble_frame(frame, 1, limits).error() == fyg::ble_fragment_error::invalid_limits);
    CHECK_THROWS_AS(fyg::ble_reassembler {limits}, std::invalid_argument);
}

TEST_CASE("BLE send queue preserves frame order and permits only one unconfirmed fragment") {
    fyg::ble_send_limits limits;
    limits.max_queued_frames = 2;
    limits.max_queued_bytes  = 13;
    fyg::ble_send_queue sender {limits};
    fyg::ble_reassembler receiver {limits.fragments};
    const fyg::byte_buffer first(9, std::byte {0x41});
    const fyg::byte_buffer second(4, std::byte {0x42});
    REQUIRE(sender.enqueue(first));
    REQUIRE(sender.enqueue(second));
    CHECK(sender.queued_frames() == 2);
    CHECK(sender.queued_bytes() == 13);
    const auto full = sender.enqueue(second);
    REQUIRE_FALSE(full);
    CHECK(full.error() == fyg::ble_send_error::queue_full);

    std::vector<fyg::byte_buffer> received;
    while (sender.queued_frames() != 0) {
        auto fragment = sender.begin_fragment();
        REQUIRE(fragment);
        REQUIRE(fragment->has_value());
        const auto concurrent = sender.begin_fragment();
        REQUIRE_FALSE(concurrent);
        CHECK(concurrent.error() == fyg::ble_send_error::fragment_in_flight);
        auto result = receiver.accept((*fragment)->bytes, fyg::monotonic_time {});
        REQUIRE(result);
        if (result->has_value()) {
            received.push_back(std::move(**result));
        }
        REQUIRE(sender.complete_fragment((*fragment)->completion_id, true));
    }
    REQUIRE(received.size() == 2);
    CHECK(received[0] == first);
    CHECK(received[1] == second);
    CHECK(sender.queued_bytes() == 0);
    const auto empty = sender.begin_fragment();
    REQUIRE(empty);
    CHECK_FALSE(empty->has_value());
    const auto no_completion = sender.complete_fragment(1, true);
    REQUIRE_FALSE(no_completion);
    CHECK(no_completion.error() == fyg::ble_send_error::no_fragment_in_flight);
}

TEST_CASE("BLE send queue validates bounds and fails closed after an unconfirmed write") {
    fyg::ble_send_limits limits;
    limits.max_queued_frames        = 1;
    limits.max_queued_bytes         = 8;
    limits.fragments.max_frame_size = 8;
    limits.fragments.max_fragments  = 2;
    const fyg::byte_buffer frame(8, std::byte {0x12});
    fyg::ble_send_queue sender {limits};
    CHECK(sender.enqueue({}).error() == fyg::ble_send_error::empty_frame);
    CHECK(sender.enqueue(fyg::byte_buffer(9)).error() == fyg::ble_send_error::frame_too_large);
    REQUIRE(sender.enqueue(frame));
    auto fragment = sender.begin_fragment();
    REQUIRE(fragment);
    REQUIRE(fragment->has_value());
    const auto old_completion_id = (*fragment)->completion_id;
    const auto failed            = sender.complete_fragment(old_completion_id, false);
    REQUIRE_FALSE(failed);
    CHECK(failed.error() == fyg::ble_send_error::connection_failed);
    CHECK(sender.begin_fragment().error() == fyg::ble_send_error::connection_failed);
    CHECK(sender.enqueue(frame).error() == fyg::ble_send_error::connection_failed);
    sender.reset(); // Only after disconnecting and resetting the receiver.
    CHECK(sender.queued_frames() == 0);
    CHECK(sender.queued_bytes() == 0);
    REQUIRE(sender.enqueue(frame));
    const auto new_fragment = sender.begin_fragment();
    REQUIRE(new_fragment);
    REQUIRE(new_fragment->has_value());
    CHECK(sender.complete_fragment(old_completion_id, true).error() == fyg::ble_send_error::invalid_completion);
    REQUIRE(sender.complete_fragment((*new_fragment)->completion_id, true));

    limits.max_queued_frames = 0;
    CHECK_THROWS_AS(fyg::ble_send_queue {limits}, std::invalid_argument);
    limits.max_queued_frames       = 1;
    limits.fragments.max_fragments = 1;
    fyg::ble_send_queue too_many {limits};
    CHECK(too_many.enqueue(frame).error() == fyg::ble_send_error::too_many_fragments);
    limits.fragments.max_fragments = 2;
    limits.max_queued_bytes        = 7;
    fyg::ble_send_queue byte_limited {limits};
    CHECK(byte_limited.enqueue(frame).error() == fyg::ble_send_error::queue_full);
}

TEST_CASE("BLE send queue recovery after a partial frame requires resetting the receiver") {
    fyg::ble_send_limits limits;
    fyg::ble_send_queue sender {limits};
    fyg::ble_reassembler receiver {limits.fragments};
    const fyg::byte_buffer frame(8, std::byte {0x73});
    REQUIRE(sender.enqueue(frame));

    auto first = sender.begin_fragment();
    REQUIRE(first);
    REQUIRE(first->has_value());
    const auto partial = receiver.accept((*first)->bytes, fyg::monotonic_time {});
    REQUIRE(partial);
    CHECK_FALSE(partial->has_value());
    REQUIRE(sender.complete_fragment((*first)->completion_id, true));
    auto second = sender.begin_fragment();
    REQUIRE(second);
    REQUIRE(second->has_value());
    const auto old_completion_id = (*second)->completion_id;
    const auto failed            = sender.complete_fragment(old_completion_id, false);
    REQUIRE_FALSE(failed);
    CHECK(failed.error() == fyg::ble_send_error::connection_failed);
    CHECK(receiver.in_progress());

    // A real adapter disconnects before resetting both connection-local states.
    sender.reset();
    receiver.reset();
    REQUIRE(sender.enqueue(frame));
    auto restarted = sender.begin_fragment();
    REQUIRE(restarted);
    REQUIRE(restarted->has_value());
    CHECK(sender.complete_fragment(old_completion_id, true).error() == fyg::ble_send_error::invalid_completion);
    const auto restarted_partial = receiver.accept((*restarted)->bytes, fyg::monotonic_time {});
    REQUIRE(restarted_partial);
    CHECK_FALSE(restarted_partial->has_value());
    REQUIRE(sender.complete_fragment((*restarted)->completion_id, true));
    auto last = sender.begin_fragment();
    REQUIRE(last);
    REQUIRE(last->has_value());
    const auto complete = receiver.accept((*last)->bytes, fyg::monotonic_time {});
    REQUIRE(complete);
    REQUIRE(complete->has_value());
    CHECK(**complete == frame);
    REQUIRE(sender.complete_fragment((*last)->completion_id, true));
}

TEST_CASE("BLE send queue ignores a late completion after resetting an in-flight fragment") {
    fyg::ble_send_queue sender {fyg::ble_send_limits {}};
    const fyg::byte_buffer frame {std::byte {1}};
    REQUIRE(sender.enqueue(frame));
    const auto old_fragment = sender.begin_fragment();
    REQUIRE(old_fragment);
    REQUIRE(old_fragment->has_value());
    const auto old_id = (*old_fragment)->completion_id;

    sender.reset(); // The adapter must first stop the OS from reading the old bytes.
    REQUIRE(sender.enqueue(frame));
    const auto current = sender.begin_fragment();
    REQUIRE(current);
    REQUIRE(current->has_value());
    const auto late = sender.complete_fragment(old_id, true);
    REQUIRE_FALSE(late);
    CHECK(late.error() == fyg::ble_send_error::invalid_completion);
    REQUIRE(sender.complete_fragment((*current)->completion_id, true));
    CHECK(sender.queued_frames() == 0);
}

TEST_CASE("BLE reassembly rejects malformed and out-of-order characteristic values") {
    fyg::ble_fragment_limits limits;
    const fyg::byte_buffer frame(10, std::byte {0x34});
    const auto fragments = fyg::fragment_ble_frame(frame, 7, limits);
    REQUIRE(fragments);
    REQUIRE(fragments->size() == 3);
    const auto now = fyg::monotonic_time {};

    SECTION("a subsequent fragment cannot start a frame") {
        fyg::ble_reassembler receiver {limits};
        const auto result = receiver.accept(fragments->at(1), now);
        REQUIRE_FALSE(result);
        CHECK(result.error() == fyg::ble_fragment_error::unexpected_fragment);
        CHECK_FALSE(receiver.in_progress());
    }
    SECTION("duplicates and reordered fragments abort the frame") {
        fyg::ble_reassembler receiver {limits};
        REQUIRE(receiver.accept(fragments->front(), now));
        const auto result = receiver.accept(fragments->front(), now);
        REQUIRE_FALSE(result);
        CHECK(result.error() == fyg::ble_fragment_error::unexpected_fragment);
        CHECK_FALSE(receiver.in_progress());
    }
    SECTION("a different frame cannot interrupt an in-progress frame") {
        fyg::ble_reassembler receiver {limits};
        REQUIRE(receiver.accept(fragments->front(), now));
        auto different    = fragments->at(1);
        different[7]      = std::byte {8};
        const auto result = receiver.accept(different, now);
        REQUIRE_FALSE(result);
        CHECK(result.error() == fyg::ble_fragment_error::unexpected_fragment);
        CHECK_FALSE(receiver.in_progress());
    }
    SECTION("invalid lengths and unsupported versions are explicit") {
        fyg::ble_reassembler receiver {limits};
        auto malformed = fragments->front();
        malformed[11]  = std::byte {2};
        auto result    = receiver.accept(malformed, now);
        REQUIRE_FALSE(result);
        CHECK(result.error() == fyg::ble_fragment_error::malformed_fragment);
        malformed    = fragments->front();
        malformed[2] = std::byte {2};
        result       = receiver.accept(malformed, now);
        REQUIRE_FALSE(result);
        CHECK(result.error() == fyg::ble_fragment_error::unsupported_version);
        malformed = fragments->front();
        malformed.resize(fyg::ble_fragment_header_size);
        result = receiver.accept(malformed, now);
        REQUIRE_FALSE(result);
        CHECK(result.error() == fyg::ble_fragment_error::malformed_fragment);
    }
}

TEST_CASE("BLE reassembly expires and bounds fragments independently per connection") {
    fyg::ble_fragment_limits limits;
    limits.reassembly_timeout = 10ms;
    const fyg::byte_buffer frame(9, std::byte {0xab});
    const auto fragments = fyg::fragment_ble_frame(frame, 1, limits);
    REQUIRE(fragments);
    const auto now = fyg::monotonic_time {};

    fyg::ble_reassembler first {limits};
    fyg::ble_reassembler second {limits};
    REQUIRE(first.accept(fragments->front(), now));
    REQUIRE(second.accept(fragments->front(), now + 1ms));
    auto expired = first.accept(fragments->at(1), now + 10ms);
    REQUIRE_FALSE(expired);
    CHECK(expired.error() == fyg::ble_fragment_error::reassembly_expired);
    CHECK_FALSE(first.in_progress());
    REQUIRE(second.accept(fragments->at(1), now + 2ms));
    auto completed = second.accept(fragments->at(2), now + 3ms);
    REQUIRE(completed);
    REQUIRE(completed->has_value());
    CHECK(completed->value() == frame);

    REQUIRE(first.accept(fragments->front(), now + 11ms));
    CHECK_FALSE(first.expire(now + 20ms));
    CHECK(first.in_progress());
    CHECK(first.expire(now + 21ms));
    CHECK_FALSE(first.in_progress());

    limits.max_fragments = 2;
    fyg::ble_reassembler bounded {limits};
    REQUIRE(bounded.accept(fragments->front(), now));
    REQUIRE(bounded.accept(fragments->at(1), now));
    auto too_many = bounded.accept(fragments->at(2), now);
    REQUIRE_FALSE(too_many);
    CHECK(too_many.error() == fyg::ble_fragment_error::too_many_fragments);
    CHECK_FALSE(bounded.in_progress());
}

TEST_CASE("BLE fragmentation round trips boundary sizes across negotiated values") {
    for (const std::size_t value_size : {20u, 64u, 244u}) {
        for (const std::size_t frame_size : {1u, 4u, 5u, 256u, 4096u}) {
            fyg::ble_fragment_limits limits;
            limits.max_value_size = value_size;
            fyg::byte_buffer frame(frame_size);
            for (std::size_t index = 0; index < frame.size(); ++index) {
                frame[index] = static_cast<std::byte>(index % 256);
            }
            const auto fragments = fyg::fragment_ble_frame(frame, 42, limits);
            REQUIRE(fragments);
            fyg::ble_reassembler receiver {limits};
            std::optional<fyg::byte_buffer> complete;
            for (const auto& fragment : *fragments) {
                REQUIRE(fragment.size() <= value_size);
                auto result = receiver.accept(fragment, fyg::monotonic_time {});
                REQUIRE(result);
                if (result->has_value()) {
                    REQUIRE_FALSE(complete.has_value());
                    complete = std::move(result->value());
                }
            }
            REQUIRE(complete.has_value());
            CHECK(*complete == frame);
        }
    }
}

TEST_CASE("BLE framing preserves a complete FyG wire frame") {
    fyg::node_id::storage_type id_bytes {};
    id_bytes[0] = 7;
    const fyg::wire_frame source {
        .kind        = fyg::frame_kind::routed_message,
        .source      = fyg::node_id {id_bytes},
        .incarnation = 9,
        .sequence    = 123,
        .hop_limit   = 5,
        .payload     = {std::byte {1}, std::byte {2}, std::byte {3}}
    };
    const auto encoded = fyg::encode_frame(source, 4096);
    REQUIRE(encoded);
    const auto fragments = fyg::fragment_ble_frame(*encoded, 17, {});
    REQUIRE(fragments);
    REQUIRE(fragments->size() > 1);

    fyg::ble_reassembler receiver {{}};
    std::optional<fyg::byte_buffer> complete;
    for (const auto& fragment : *fragments) {
        auto result = receiver.accept(fragment, fyg::monotonic_time {});
        REQUIRE(result);
        if (result->has_value()) {
            complete = std::move(result->value());
        }
    }
    REQUIRE(complete.has_value());
    const auto decoded = fyg::decode_frame(*complete, 4096);
    REQUIRE(decoded);
    CHECK(decoded->source == source.source);
    CHECK(decoded->incarnation == source.incarnation);
    CHECK(decoded->sequence == source.sequence);
    CHECK(decoded->payload == source.payload);
}

TEST_CASE("BLE reassembly rejects malformed metadata before accepting a frame") {
    fyg::ble_fragment_limits limits;
    const fyg::byte_buffer frame(8, std::byte {0x13});
    const auto fragments = fyg::fragment_ble_frame(frame, 1, limits);
    REQUIRE(fragments);
    const auto original = fragments->front();
    fyg::ble_reassembler receiver {limits};
    const auto now = fyg::monotonic_time {};

    SECTION("reserved fields are not ignored") {
        auto fragment = original;
        fragment[3]   = std::byte {1};
        REQUIRE(receiver.accept(fragment, now).error() == fyg::ble_fragment_error::malformed_fragment);
    }
    SECTION("zero frame id is invalid") {
        auto fragment = original;
        fragment[7]   = std::byte {0};
        REQUIRE(receiver.accept(fragment, now).error() == fyg::ble_fragment_error::malformed_fragment);
    }
    SECTION("unbounded advertised length is rejected") {
        auto fragment = original;
        fragment[8]   = std::byte {0xff};
        REQUIRE(receiver.accept(fragment, now).error() == fyg::ble_fragment_error::malformed_fragment);
    }
    SECTION("payload overrun and offset beyond total are rejected") {
        auto fragment = original;
        fragment[15]  = std::byte {9};
        REQUIRE(receiver.accept(fragment, now).error() == fyg::ble_fragment_error::malformed_fragment);
        fragment[15] = std::byte {7};
        REQUIRE(receiver.accept(fragment, now).error() == fyg::ble_fragment_error::malformed_fragment);
    }
    SECTION("values larger than the negotiated ceiling are rejected") {
        auto fragment = original;
        fragment.push_back(std::byte {0});
        REQUIRE(receiver.accept(fragment, now).error() == fyg::ble_fragment_error::malformed_fragment);
    }
    CHECK_FALSE(receiver.in_progress());
}