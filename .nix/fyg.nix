{ lib, stdenv, cmake, ninja, catch2_3, gcovr, fil ? null, fmt ? null, rocksdb ? null, liburing ? null
, executeTests ? false, enableRocksDB ? true }:

stdenv.mkDerivation {
  pname = "fyg";
  version = "0.1.0";
  src = lib.cleanSource ../.;

  nativeBuildInputs = [ cmake ninja ] ++ lib.optionals executeTests [ gcovr ];
  buildInputs = lib.optionals enableRocksDB [ fil fmt rocksdb liburing ]
    ++ lib.optionals executeTests [ catch2_3 ];

  cmakeFlags = [
    "-DBUILD_TESTING=${if executeTests then "ON" else "OFF"}"
    "-DFYG_ENABLE_COVERAGE=${if executeTests then "ON" else "OFF"}"
    "-DFYG_ENABLE_ROCKSDB=${if enableRocksDB then "ON" else "OFF"}"
  ];

  doCheck = executeTests;
  checkPhase = ''
    runHook preCheck
    ctest --output-on-failure
    runHook postCheck
  '';
  postCheck = lib.optionalString executeTests ''
    sourceDir=$(sed -n 's/^CMAKE_HOME_DIRECTORY:INTERNAL=//p' CMakeCache.txt)
    test -n "$sourceDir"
    mkdir -p "$out/coverage"
    gcovr --root "$sourceDir" --object-directory . \
      --filter "$sourceDir/src/.*" --xml-pretty \
      --output "$out/coverage/cobertura.xml"
  '';

  meta = {
    description = "Fannout Yield Grid C++ library";
    homepage = "https://github.com/FreeYourSoul/FyG";
    platforms = lib.platforms.linux;
  };
}
