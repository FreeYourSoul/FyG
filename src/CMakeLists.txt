add_library(fyg)
add_library(fyg::fyg ALIAS fyg)

target_sources(fyg
        PRIVATE fyg/version.cpp)
target_sources(fyg
        PUBLIC
        FILE_SET HEADERS
        BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}
        FILES fyg/version.hpp)

target_compile_features(fyg PUBLIC cxx_std_26)
target_link_libraries(fyg PRIVATE fys::fil RocksDB::rocksdb)
target_compile_definitions(fyg PRIVATE FYG_VERSION="${PROJECT_VERSION}")
target_include_directories(fyg PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)