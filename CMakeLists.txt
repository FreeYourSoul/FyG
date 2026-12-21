cmake_minimum_required(VERSION 3.25)

project(fyg VERSION 0.1.0 DESCRIPTION "Fannout Yield Grid" LANGUAGES CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(CTest)

option(FYG_ENABLE_COVERAGE "Build with GCC coverage instrumentation" OFF)
if (FYG_ENABLE_COVERAGE)
    if (NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        message(FATAL_ERROR "FYG_ENABLE_COVERAGE requires GCC")
    endif ()
    add_compile_options(--coverage -O0 -g)
    add_link_options(--coverage)
endif ()

find_package(fmt CONFIG REQUIRED)
find_package(fil CONFIG REQUIRED)
find_package(RocksDB CONFIG REQUIRED)
include(cmake/fygRocksDBDependencies.cmake)

add_subdirectory(src)

if (BUILD_TESTING)
    find_package(Catch2 3 CONFIG REQUIRED)
    add_executable(fyg_test tests/version_test.cpp)
    target_link_libraries(fyg_test PRIVATE fyg::fyg Catch2::Catch2WithMain)
    add_test(NAME fyg.version COMMAND fyg_test)
endif ()

install(TARGETS fyg EXPORT fygTargets
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        FILE_SET HEADERS DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

install(EXPORT fygTargets NAMESPACE fyg::
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/fyg)

configure_package_config_file(cmake/fygConfig.cmake.in
        ${PROJECT_BINARY_DIR}/fygConfig.cmake
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/fyg)

write_basic_package_version_file(${PROJECT_BINARY_DIR}/fygConfigVersion.cmake
        VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion)

install(FILES ${PROJECT_BINARY_DIR}/fygConfig.cmake
        ${PROJECT_BINARY_DIR}/fygConfigVersion.cmake
        cmake/fygRocksDBDependencies.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/fyg)
