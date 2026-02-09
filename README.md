# StreamWars: ZMQ & AMPS Learning Lab

Learn **ZeroMQ** and **AMPS** messaging by building **StreamWars** - a real-time YouTube view tracker that auto-generates viral Shorts.

```
┌─────────────────────────────────────────────────────────────────┐
│                       STREAMWARS                                │
│            "Bloomberg Terminal for Music Fans"                  │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│   YouTube API ──► ZMQ Collector ──► AMPS ──► Content Generator  │
│                                                                 │
│   - Track 100+ most-viewed music videos                         │
│   - Detect milestones (1B, 5B, 10B views)                       │
│   - Auto-generate Shorts when milestones hit                    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## Quick Start

```bash
# 1. Install dependencies
uv pip install pyzmq jupyterlab

# 2. Test it works
python3 learn/helpers/mock_amps.py

# 3. Start learning
jupyter lab
```

JupyterLab opens at `http://localhost:8888` (100% local, nothing goes to internet).

## How to Learn

**Recommended setup: Split screen**

```
┌─────────────────────────────────┐ ┌─────────────────────────────────┐
│                                 │ │                                 │
│  BROWSER                        │ │  TERMINAL                       │
│  JupyterLab                     │ │  opencode                       │
│  http://localhost:8888          │ │                                 │
│                                 │ │  $ opencode                     │
│  Read notebooks                 │ │                                 │
│  Run cells                      │ │  Ask questions as you learn:    │
│  Break things                   │ │  > what does bind() do?         │
│  Learn                          │ │  > explain blocking I/O         │
│                                 │ │  > quiz me on sockets           │
│                                 │ │                                 │
└─────────────────────────────────┘ └─────────────────────────────────┘
```

**Start here:** [`learn/README.md`](learn/README.md)

## Project Structure

```
learn-zmq-amps/
├── learn/                    # Learning materials
│   ├── README.md             # Start here!
│   ├── notebooks/            # JupyterLab notebooks
│   ├── exercises/            # Hands-on exercises
│   ├── solutions/            # Working solutions
│   └── helpers/mock_amps.py  # AMPS simulator
│
├── streamwars/               # The actual project
│   └── src/
│       ├── collectors/       # YouTube API collector
│       ├── bridge.py         # ZMQ → AMPS bridge
│       └── milestone_detector.py
│
├── amps-vm.yaml              # Lima VM config (real AMPS)
├── justfile                  # Task runner
└── flake.nix                 # Nix environment (optional)
```

## Learning Path

| Part | What You Learn | Time |
|------|----------------|------|
| 1. Sockets Demystified | Why raw sockets are painful | ~45 min |
| 2. ZMQ & AMPS Intro | How ZMQ solves everything | ~45 min |
| 3. Building StreamWars | Complete data pipeline | ~60 min |

## Requirements

- **Python 3.9+**
- **pyzmq**: `uv pip install pyzmq`
- **JupyterLab**: `uv pip install jupyterlab`

## AMPS Options

| Option | Use Case | Setup |
|--------|----------|-------|
| **MockAMPS** | Learning (recommended) | None - just works |
| **Real AMPS** | Production-like testing | Lima VM (see below) |

MockAMPS simulates AMPS locally. Real AMPS requires Linux x86_64, so on macOS we run it in a Lima VM:

```bash
just amps-start    # Create VM + start AMPS (~2 min first time)
just amps-stop     # Stop VM
just amps-delete   # Delete VM (cleanup)
```

## Commands

```bash
# Learning
jupyter lab                                            # Start JupyterLab
python3 learn/helpers/mock_amps.py                     # Test MockAMPS
python3 learn/solutions/sol03_complete_pipeline.py all # Run full demo

# With just (task runner)
just              # Show all commands
just demo         # Run demo
just amps-start   # Start real AMPS in VM
just amps-delete  # Cleanup VM
```

## What You'll Learn

| Concept | Tool | Example |
|---------|------|---------|
| Message passing | ZMQ PUSH/PULL | Collectors → Aggregator |
| Pub/sub | ZMQ PUB/SUB | Alerts → Generators |
| State queries | AMPS SOW | "Who's #1 right now?" |
| Event filtering | AMPS Filters | "Alert when views > 5B" |
| History | AMPS TLog | "When will Taylor hit 100B?" |

## License

MIT
