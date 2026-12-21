#include <fyg/version.hpp>

#include <catch2/catch_test_macros.hpp>

#include <string>

TEST_CASE("version reports the project version") {
  REQUIRE(std::string(fyg::version()) == "0.1.0");
}
