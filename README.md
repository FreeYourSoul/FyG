  # FyG
Fannout Yield Grid : a generic library to make different locally accessible entity interconnect

## Build and test

FyG currently provides a minimal library and a version API. Build it with
CMake 3.25 or newer, a compiler with C++26 support, and installed CMake
packages for FiL, fmt, and RocksDB. Set `CMAKE_PREFIX_PATH` if they are not
in the default search paths. RocksDB builds using `liburing` also require its
headers and library:

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
cmake --install build --prefix /path/to/install
```

Consumers can use `find_package(fyg CONFIG REQUIRED)` and link `fyg::fyg`.
To disable tests, configure with `-DBUILD_TESTING=OFF`.

For a Debug or Release library build without test dependencies, use the
`debug` or `release` CMake preset (FiL, fmt, and RocksDB are still required):

```sh
cmake --preset debug
cmake --build --preset debug
```

On Windows, run from a shell configured for your C++ compiler (for example,
a Visual Studio Developer Command Prompt).
To enable tests, install Catch2 3 and configure the preset with
`-DBUILD_TESTING=ON`.

## Formatting

Use clang-format with the repository's `.clang-format` configuration:

```sh
clang-format -i src/fyg/*.cpp src/fyg/*.hpp tests/*.cpp
clang-format --dry-run --Werror src/fyg/*.cpp src/fyg/*.hpp tests/*.cpp
```

The Nix development shell provides clang-format.

## Nix and coverage

With Nix flakes enabled, `nix develop` provides the development tools and
`nix build` builds the library. `nix build .#fyg-test -L` builds and runs
the tests with GCC coverage instrumentation, producing
`result/coverage/cobertura.xml`. Alternatively, configure CMake with
`-DFYG_ENABLE_COVERAGE=ON` using GCC, run the tests, and use gcovr to
generate a report:

```sh
gcovr --root . --object-directory build --exclude 'tests/.*' --xml-pretty -o coverage.xml
```
