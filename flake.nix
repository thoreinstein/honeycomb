{
  description = "The Appiary — multi-agent coordination substrate (NNTP/MCP/IRC)";
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };
  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        go_1_26_1 = pkgs.go.overrideAttrs (old: rec {
          version = "1.26.1";
          src = pkgs.fetchurl {
            url = "https://go.dev/dl/go${version}.src.tar.gz";
            hash = "sha256-MXIpPQSyCdwRRGmOe6E/BHf2uoxf/QvmbCD9vJeF37s=";
          };
          patches = [ ];
          env = old.env // {
            GOROOT_BOOTSTRAP = "${pkgs.go}/share/go";
          };
          disallowedReferences = [ ];
        });
      in
      {
        formatter = pkgs.nixfmt-rfc-style;

        devShells.default = pkgs.mkShell {
          nativeBuildInputs = with pkgs; [
            pkg-config
            git
            ansible
            go_1_26_1
            go-mockery
            golangci-lint
            pre-commit
            nodejs
            uv
            python314
          ];
          buildInputs =
            with pkgs;
            [
              dolt
              irssi
              leafnode # local NNTP for dev/testing (production uses INN2 on chicago)
              lz4
              ngircd
              openssl.dev
              openssl.out
              zlib
            ]
            ++ pkgs.lib.optionals pkgs.stdenv.isDarwin [
              pkgs.apple-sdk_15
            ];

          shellHook = ''
            export CGO_ENABLED=1
            export PKG_CONFIG_PATH="${pkgs.openssl.dev}/lib/pkgconfig:${pkgs.zlib.dev}/lib/pkgconfig:${pkgs.lz4.dev}/lib/pkgconfig"
            export PATH="${toString ./.}/scripts:$PATH"
          '';
        };
      }
    );
}
