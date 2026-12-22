cmake_minimum_required(VERSION 3.30)

project(fyg VERSION 0.1.0 DESCRIPTION "Fannout Yield Grid" LANGUAGES CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(CTest)

option(FYG_ENABLE_COVERAGE "Build with GCC coverage instrumentation" OFF)
option(FYG_ENABLE_ROCKSDB "Build with the desktop RocksDB storage policy" ON)
if (FYG_ENABLE_COVERAGE)
    if (NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        message(FATAL_ERROR "FYG_ENABLE_COVERAGE requires GCC")
    endif ()
    add_compile_options(--coverage -O0 -g)
    add_link_options(--coverage)
endif ()

if (FYG_ENABLE_ROCKSDB)
    find_package(fmt CONFIG REQUIRED)
    find_package(fil CONFIG REQUIRED)
    find_package(RocksDB CONFIG REQUIRED)
    include(cmake/fygRocksDBDependencies.cmake)
endif ()

add_subdirectory(src)

if (BUILD_TESTING)
    add_subdirectory(tests)
endif ()

##
## Installation directives
##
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

set(FYG_PACKAGE_FILES
        ${PROJECT_BINARY_DIR}/fygConfig.cmake
        ${PROJECT_BINARY_DIR}/fygConfigVersion.cmake)
if (FYG_ENABLE_ROCKSDB)
    list(APPEND FYG_PACKAGE_FILES cmake/fygRocksDBDependencies.cmake)
endif ()
install(FILES ${FYG_PACKAGE_FILES} DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/fyg)
