{
  description = "FyG C++ library";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    fil.url = "github:FreeYourSoul/FiL";
    fil.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs = { nixpkgs, fil, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system:
        f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (pkgs: {
        default = pkgs.callPackage ./.nix/fyg.nix { fil = fil.packages.${pkgs.stdenv.hostPlatform.system}.default; };
        fyg-test = pkgs.callPackage ./.nix/fyg.nix {
          fil = fil.packages.${pkgs.stdenv.hostPlatform.system}.default;
          executeTests = true;
        };
      });

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          inputsFrom = [ (pkgs.callPackage ./.nix/fyg.nix { fil = fil.packages.${pkgs.stdenv.hostPlatform.system}.default; }) ];
          packages = with pkgs; [ cmake ninja gcc gdb gcovr clang-tools catch2_3 ];
        };
      });
    };
}
