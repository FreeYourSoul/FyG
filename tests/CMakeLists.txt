find_package(Catch2 3 CONFIG REQUIRED)
find_package(Threads REQUIRED)

add_executable(fyg_test)
target_sources(fyg_test PRIVATE
        ble_callback_mailbox_test.cpp
        ble_framing_test.cpp
        network_core_test.cpp
        version_test.cpp)
if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_sources(fyg_test PRIVATE local_transport_test.cpp)
endif ()
target_compile_features(fyg_test PRIVATE cxx_std_26)
target_link_libraries(fyg_test PRIVATE fyg::fyg Catch2::Catch2WithMain Threads::Threads)

include(Catch)
catch_discover_tests(fyg_test)

add_executable(fyg_quickstart)
target_sources(fyg_quickstart PRIVATE ../examples/quickstart.cpp)
target_compile_features(fyg_quickstart PRIVATE cxx_std_26)
target_link_libraries(fyg_quickstart PRIVATE fyg::fyg)
add_test(NAME fyg_quickstart COMMAND fyg_quickstart)