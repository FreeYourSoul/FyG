#include <fyg/detail/ble_callback_mailbox.hpp>

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <latch>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace fyg::detail;

TEST_CASE("BLE callback mailbox preserves order and releases its byte budget") {
    ble_callback_mailbox mailbox {
        {3, 8}
    };
    auto producer = mailbox.producer();
    const std::array value {std::byte {1}, std::byte {2}};
    REQUIRE(producer.post(1, 5, 9, "abc", value));
    REQUIRE(producer.post(2, 6, 10, "xyz", {}));
    REQUIRE(mailbox.drain(0));
    CHECK(mailbox.drain(0)->empty());

    auto first = mailbox.drain(1);
    REQUIRE(first);
    REQUIRE(first->size() == 1);
    CHECK(first->front().kind == 1);
    CHECK(first->front().connection == 5);
    CHECK(first->front().operation == 9);
    CHECK(first->front().endpoint == "abc");
    CHECK(first->front().value == fyg::byte_buffer(value.begin(), value.end()));
    REQUIRE(producer.post(3, 7, 11, "abc", value));

    auto rest = mailbox.drain(8);
    REQUIRE(rest);
    REQUIRE(rest->size() == 2);
    CHECK((*rest)[0].kind == 2);
    CHECK((*rest)[1].kind == 3);
    CHECK(mailbox.drain(1)->empty());
}

TEST_CASE("BLE callback mailbox fails closed instead of silently losing callbacks") {
    ble_callback_mailbox mailbox {
        {2, 5}
    };
    auto producer = mailbox.producer();
    REQUIRE(producer.post(1, 1, 0, "a", {}));

    SECTION("record count limit") {
        REQUIRE(producer.post(2, 1, 0, "b", {}));
        CHECK(producer.post(3, 1, 0, "c", {}).error() == ble_callback_error::overflow);
    }
    SECTION("aggregate byte limit") { CHECK(producer.post(2, 1, 0, "abcde", {}).error() == ble_callback_error::overflow); }
    SECTION("individual record byte limit") {
        const std::array value {std::byte {1}, std::byte {2}};
        CHECK(producer.post(2, 1, 0, "abcd", value).error() == ble_callback_error::overflow);
    }

    CHECK(producer.post(4, 1, 0, "", {}).error() == ble_callback_error::overflow);
    CHECK(mailbox.drain(0).error() == ble_callback_error::overflow);
    CHECK(mailbox.drain(10).error() == ble_callback_error::overflow);
}

TEST_CASE("BLE callback mailbox invalidates producers on close and destruction") {
    ble_callback_mailbox::producer_handle stale;
    CHECK(stale.post(0, 0, 0, "", {}).error() == ble_callback_error::closed);
    {
        ble_callback_mailbox mailbox {
            {2, 10}
        };
        stale = mailbox.producer();
        REQUIRE(stale.post(1, 2, 3, "peer", {}));
        mailbox.close();
        mailbox.close();
        CHECK(stale.post(1, 2, 3, "peer", {}).error() == ble_callback_error::closed);
        CHECK(mailbox.drain(2).error() == ble_callback_error::closed);
    }
    CHECK(stale.post(1, 2, 3, "peer", {}).error() == ble_callback_error::closed);
    ble_callback_mailbox restarted {
        {2, 10}
    };
    REQUIRE(restarted.producer().post(1, 4, 5, "peer", {}));
    CHECK(stale.post(1, 2, 3, "peer", {}).error() == ble_callback_error::closed);
    CHECK(restarted.drain(1)->size() == 1);

    ble_callback_mailbox::producer_handle destroyed;
    {
        ble_callback_mailbox mailbox {
            {1, 1}
        };
        destroyed = mailbox.producer();
    }
    CHECK(destroyed.post(0, 0, 0, "", {}).error() == ble_callback_error::closed);
    CHECK_THROWS_AS((ble_callback_mailbox {
                        {0, 1}
    }),
                    std::invalid_argument);
    CHECK_THROWS_AS((ble_callback_mailbox {
                        {1, 0}
    }),
                    std::invalid_argument);
}

TEST_CASE("BLE callback mailbox serializes concurrent producers") {
    constexpr std::size_t producer_count = 4;
    constexpr std::size_t per_producer   = 100;
    ble_callback_mailbox mailbox {
        {producer_count * per_producer, producer_count * per_producer}
    };
    std::latch ready {producer_count};
    std::latch start {1};
    std::atomic<bool> posted_all {true};
    {
        std::vector<std::jthread> threads;
        for (std::size_t index = 0; index < producer_count; ++index) {
            threads.emplace_back([&, producer = mailbox.producer(), index] {
                ready.count_down();
                start.wait();
                for (std::size_t sequence = 0; sequence < per_producer; ++sequence) {
                    if (!producer.post(1, index, sequence, "p", {})) {
                        posted_all = false;
                    }
                }
            });
        }
        ready.wait();
        start.count_down();
    }
    CHECK(posted_all);
    auto events = mailbox.drain(producer_count * per_producer);
    REQUIRE(events);
    REQUIRE(events->size() == producer_count * per_producer);
    std::array<std::size_t, producer_count> next {};
    for (const auto& event : *events) {
        REQUIRE(event.connection < producer_count);
        CHECK(event.operation == next[event.connection]++);
    }
    for (auto count : next) {
        CHECK(count == per_producer);
    }
}

TEST_CASE("BLE callback mailbox closes safely while a producer is active") {
    ble_callback_mailbox mailbox {
        {4096, 4096}
    };
    auto producer = mailbox.producer();
    std::latch first_post {1};
    std::atomic<bool> unexpected_error {false};
    std::jthread worker {[&] {
        if (!producer.post(1, 1, 0, "p", {})) {
            unexpected_error = true;
        }
        first_post.count_down();
        for (std::size_t sequence = 1; sequence < 4096; ++sequence) {
            const auto result = producer.post(1, 1, sequence, "p", {});
            if (!result) {
                if (result.error() != ble_callback_error::closed) {
                    unexpected_error = true;
                }
                break;
            }
        }
    }};
    first_post.wait();
    mailbox.close();
    worker.join();
    CHECK_FALSE(unexpected_error);
    CHECK(producer.post(1, 1, 0, "p", {}).error() == ble_callback_error::closed);
    CHECK(mailbox.drain(1).error() == ble_callback_error::closed);
}