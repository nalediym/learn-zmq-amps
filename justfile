# StreamWars - ZMQ & AMPS Learning Lab
# Run with: just <task>

# Default: show available tasks
default:
    @just --list

# =============================================================================
# LEARNING
# =============================================================================

# Start Jupyter notebook server
notebook:
    jupyter notebook --notebook-dir=learn/notebooks

# Run MockAMPS test
test-mock:
    python3 learn/helpers/mock_amps.py

# Run complete pipeline demo (all components in one process)
demo:
    python3 learn/solutions/sol03_complete_pipeline.py all

# -----------------------------------------------------------------------------
# Exercise 1: Raw Sockets (feel the pain!)
# -----------------------------------------------------------------------------

# Run raw socket server (Terminal 1)
ex1-server:
    python3 learn/exercises/ex01_raw_socket_collector.py server

# Run raw socket collector (Terminal 2)
ex1-collector:
    python3 learn/exercises/ex01_raw_socket_collector.py collector

# Run solution
sol1-server:
    python3 learn/solutions/sol01_raw_socket_collector.py server

sol1-collector:
    python3 learn/solutions/sol01_raw_socket_collector.py collector

# -----------------------------------------------------------------------------
# Exercise 2: ZMQ (much better!)
# -----------------------------------------------------------------------------

# Run ZMQ aggregator (Terminal 1)
ex2-aggregator:
    python3 learn/exercises/ex02_zmq_collector.py aggregator

# Run ZMQ collector (Terminal 2)
ex2-collector name="youtube":
    python3 learn/exercises/ex02_zmq_collector.py collector {{name}}

# Run alert subscriber (Terminal 3)
ex2-alerts:
    python3 learn/exercises/ex02_zmq_collector.py alerts

# Run solution
sol2-aggregator:
    python3 learn/solutions/sol02_zmq_collector.py aggregator

sol2-collector name="youtube":
    python3 learn/solutions/sol02_zmq_collector.py collector {{name}}

sol2-alerts:
    python3 learn/solutions/sol02_zmq_collector.py alerts

# -----------------------------------------------------------------------------
# Exercise 3: Complete Pipeline
# -----------------------------------------------------------------------------

# Run bridge (Terminal 1)
ex3-bridge:
    python3 learn/exercises/ex03_complete_pipeline.py bridge

# Run collector (Terminal 2)
ex3-collector name="youtube":
    python3 learn/exercises/ex03_complete_pipeline.py collector {{name}}

# Run Short generator (Terminal 3)
ex3-generator:
    python3 learn/exercises/ex03_complete_pipeline.py generator

# Run dashboard (Terminal 4)
ex3-dashboard:
    python3 learn/exercises/ex03_complete_pipeline.py dashboard

# Run full solution in one process
sol3:
    python3 learn/solutions/sol03_complete_pipeline.py all

# =============================================================================
# DEVELOPMENT
# =============================================================================

# Test real AMPS connection (if server running)
test-amps:
    python3 -c "from AMPS import Client; c = Client('test'); c.connect('tcp://localhost:9007/amps/json'); c.logon(); print('Connected to AMPS!')"

# Format code
fmt:
    ruff format .

# Lint code
lint:
    ruff check .

# Run tests
test:
    python3 -m pytest

# Clean up
clean:
    find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
    find . -type f -name "*.pyc" -delete 2>/dev/null || true
    find . -type d -name ".ruff_cache" -exec rm -rf {} + 2>/dev/null || true

# =============================================================================
# AMPS SERVER (Real AMPS in Lima VM)
# =============================================================================

# Start AMPS server (creates x86_64 Linux VM, takes ~2 min first time)
amps-start:
    @echo "Starting AMPS VM (x86_64 Linux)..."
    limactl start ./amps-vm.yaml
    @echo ""
    @echo "AMPS is running at tcp://localhost:9007/amps/json"
    @echo "Admin UI: http://localhost:8085"

# Stop AMPS server (keeps VM for later)
amps-stop:
    limactl stop amps-vm

# Shell into AMPS VM
amps-shell:
    limactl shell amps-vm

# Check AMPS status
amps-status:
    @limactl list | grep amps-vm || echo "AMPS VM not created. Run: just amps-start"
    @echo ""
    @curl -s http://localhost:8085/amps/instance/status 2>/dev/null | head -5 || echo "AMPS not responding (VM might be stopped)"

# Check disk usage of AMPS VM
amps-disk:
    @echo "AMPS VM disk usage:"
    @du -sh ~/.lima/amps-vm 2>/dev/null || echo "VM not created yet"
    @echo ""
    @echo "Max allowed: 5GB (hard cap in amps-vm.yaml)"

# View AMPS logs
amps-logs:
    limactl shell amps-vm -- journalctl -u amps -f

# DELETE AMPS VM (full cleanup!)
amps-delete:
    @echo "Deleting AMPS VM..."
    limactl delete amps-vm -f
    @echo "Done! VM deleted. Run 'just amps-start' to recreate."

# =============================================================================
# SETUP
# =============================================================================

# Install dependencies with uv
setup:
    uv pip install -r requirements.txt
    uv pip install amps-python-client

# Create virtual environment with uv
venv:
    uv venv
    @echo "Run: source .venv/bin/activate"
