# FyG
Fannout Yield Grid : a generic library to make different locally accessible entity interconnect

## Build and test

FyG currently provides a minimal library and a version API. Build it with
CMake and a C++17 compiler:

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
cmake --install build --prefix /path/to/install
```

Consumers can use `find_package(fyg CONFIG REQUIRED)` and link `fyg::fyg`.
To disable tests, configure with `-DBUILD_TESTING=OFF`.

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
