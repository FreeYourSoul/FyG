add_library(fyg)
add_library(fyg::fyg ALIAS fyg)

set(FYG_PUBLIC_HEADERS
        fyg/admission.hpp
        fyg/application.hpp
        fyg/ble_framing.hpp
        fyg/identity.hpp
        fyg/local_transport.hpp
        fyg/limits.hpp
        fyg/memory_store.hpp
        fyg/network_state.hpp
        fyg/node.hpp
        fyg/rocksdb_store.hpp
        fyg/storage.hpp
        fyg/transport.hpp
        fyg/version.hpp
        fyg/wire.hpp)

target_sources(fyg PRIVATE
        fyg/ble_framing.cpp
        fyg/detail/ble_callback_mailbox.hpp
        fyg/local_transport.cpp
        fyg/memory_store.cpp
        fyg/network_state.cpp
        fyg/version.cpp
        fyg/wire.cpp)
target_sources(fyg
        PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}
        FILES ${FYG_PUBLIC_HEADERS})

if (FYG_ENABLE_ROCKSDB)
    target_sources(fyg PRIVATE fyg/rocksdb_store.cpp)
    target_compile_definitions(fyg PUBLIC FYG_HAS_ROCKSDB=1)
    target_link_libraries(fyg PRIVATE fys::fil RocksDB::rocksdb)
endif ()

target_compile_features(fyg PUBLIC cxx_std_26)
target_compile_definitions(fyg PRIVATE FYG_VERSION="${PROJECT_VERSION}")
target_include_directories(fyg PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

find_package(Threads REQUIRED)
add_executable(fyg_local_example)
target_sources(fyg_local_example PRIVATE ../examples/local_process.cpp)
target_compile_features(fyg_local_example PRIVATE cxx_std_26)
target_link_libraries(fyg_local_example PRIVATE fyg::fyg Threads::Threads)