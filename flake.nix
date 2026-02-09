{
  description = "StreamWars - ZMQ & AMPS Learning Lab";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        
        # Python with all our dependencies
        pythonEnv = pkgs.python311.withPackages (ps: with ps; [
          # Core messaging
          pyzmq
          
          # Jupyter for notebooks
          jupyter
          notebook
          ipykernel
          
          # Data & visualization
          pandas
          matplotlib
          numpy
          
          # YouTube API
          google-api-python-client
          google-auth
          google-auth-oauthlib
          
          # Utilities
          python-dotenv
          requests
          aiohttp
          
          # Development
          pytest
          pytest-asyncio
          black
          
          # Note: amps-python-client is not in nixpkgs
          # Install separately: pip install amps-python-client
        ]);

      in {
        devShells.default = pkgs.mkShell {
          name = "streamwars";
          
          buildInputs = [
            pythonEnv
            pkgs.just          # Task runner (like make but nicer)
          ];

          shellHook = ''
            echo ""
            echo "  ╔═══════════════════════════════════════════╗"
            echo "  ║     StreamWars Development Environment    ║"
            echo "  ║         ZMQ & AMPS Learning Lab           ║"
            echo "  ╚═══════════════════════════════════════════╝"
            echo ""
            echo "  Python:  $(python --version)"
            echo "  PyZMQ:   $(python -c 'import zmq; print(zmq.__version__)')"
            echo ""
            echo "  Commands:"
            echo "    jupyter notebook    - Start Jupyter"
            echo "    python -m pytest    - Run tests"
            echo "    just                - Show all tasks"
            echo ""
            echo "  Quick start:"
            echo "    python helpers/mock_amps.py   - Test MockAMPS"
            echo "    python solutions/sol03_complete_pipeline.py all"
            echo ""
            
            # Create venv for pip packages not in nixpkgs (like amps-python-client)
            if [ ! -d .venv ]; then
              echo "  Creating .venv for additional pip packages..."
              python -m venv .venv --system-site-packages
            fi
            
            source .venv/bin/activate
            
            # Install AMPS Python client if not present
            if ! python -c "import AMPS" 2>/dev/null; then
              echo "  Installing amps-python-client..."
              pip install -q amps-python-client
            fi
            
            export PYTHONPATH="$PWD:$PYTHONPATH"
          '';
        };

        # For running on Linux x86_64 (real AMPS server)
        # This would be used on a Linux machine or VM
        packages = pkgs.lib.optionalAttrs (system == "x86_64-linux") {
          amps-server = pkgs.stdenv.mkDerivation {
            pname = "amps-server";
            version = "5.3.5.54";
            
            # You'd need to provide the AMPS tarball
            src = ./amps-server;
            
            installPhase = ''
              mkdir -p $out
              cp -r * $out/
            '';
            
            meta = {
              description = "60East AMPS Server";
              platforms = [ "x86_64-linux" ];
            };
          };
        };
      }
    );
}
