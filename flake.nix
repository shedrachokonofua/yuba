{
  description = "yuba — The thin, multiplayer skin on top of OpenTofu, NixOS, and Ansible";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (pkgs: {
        default = pkgs.buildGoModule {
          pname = "yuba";
          version = "0.1.0-dev";
          src = self;
          vendorHash = "sha256-hypmFw3CLUaQ0eGHMUWU62yCYo58CV9YN2p3MtQzuxk=";
          env.CGO_ENABLED = "0";
          subPackages = [ "cmd/yuba" ];
          ldflags = [
            "-s"
            "-w"
            "-X main.version=${self.shortRev or "dev"}"
          ];
          meta = with pkgs.lib; {
            description = "The thin, multiplayer skin on top of OpenTofu, NixOS, and Ansible";
            homepage = "https://github.com/shedrachokonofua/yuba";
            license = licenses.asl20;
            mainProgram = "yuba";
          };
        };
      });

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go
            gopls
            golangci-lint
            gitleaks
            opentofu
          ];
        };
      });

      nixosModules.runner = import ./deploy/nix/module.nix;
    };
}
