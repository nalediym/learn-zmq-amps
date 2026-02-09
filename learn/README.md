# Learning ZMQ & AMPS

Welcome! This guide takes you from "what even is a socket?" to building a complete real-time data pipeline.

---

## Setup

### 1. Check Python & pyzmq

```bash
python3 -c "import zmq; print(f'pyzmq {zmq.__version__}')"
```

If pyzmq isn't installed:
```bash
uv pip install pyzmq
```

### 2. Choose Your Interface

**Option A: Terminal TUI (Recommended)** - Fast, keyboard-driven, stays in terminal

```bash
# Install dependencies
brew install fzf glow bat feh

# Run the learning environment
./scripts/zmq-learn
```

**Option B: Jupyter Lab** - Browser-based, rich formatting

```bash
uv pip install jupyterlab
jupyter lab
```

### 3. Test Everything Works

```bash
python3 helpers/mock_amps.py
```

You should see "MockAMPS test complete!"

---

## How to Learn

### Option A: Terminal TUI (Recommended)

Fast startup (~40ms), keyboard-driven, no browser needed.

**Quick Start:**
```bash
./scripts/zmq-learn          # Interactive menu
./scripts/zmq-learn lesson 01_sockets.md   # View specific lesson
./scripts/zmq-learn exercise 01            # Run exercise
./scripts/zmq-session        # Full tmux learning environment
```

**Tmux Session Layout:**
```
┌───────────────────────────────────┬─────────────────────────────────────┐
│ LESSON (glow)                     │ PYTHON REPL                         │
│                                   │                                     │
│ $ glow content/01_sockets.md      │ >>> import socket                   │
│                                   │ >>> sock = socket.socket(...)       │
│ A socket is a phone line...       │ >>> sock                            │
│                                   │ <socket.socket fd=3...>             │
├───────────────────────────────────┼─────────────────────────────────────┤
│ OPENCODE (Claude)                 │ TERMINAL                            │
│                                   │                                     │
│ > what does bind() do?            │ $ python exercises/ex01.py server   │
│                                   │ [SERVER] Listening on 5560...       │
└───────────────────────────────────┴─────────────────────────────────────┘
```

**View images (diagrams):**
```bash
./scripts/zmq-image socket_diagram.txt   # Opens in feh
```

### Option B: Jupyter Lab

```bash
cd /Users/naledi/Projects/learn-zmq-amps
jupyter lab
```

This opens `http://localhost:8888` in your browser.

```
┌─────────────────────────────────┐ ┌─────────────────────────────────┐
│                                 │ │                                 │
│  BROWSER                        │ │  TERMINAL                       │
│  (JupyterLab)                   │ │  (opencode)                     │
│                                 │ │                                 │
│  - Read notebooks               │ │  $ opencode                     │
│  - Run cells (Shift+Enter)      │ │                                 │
│  - Break things                 │ │  Ask questions:                 │
│  - Learn                        │ │  > what does bind() do?         │
│                                 │ │  > explain the blocking problem │
│                                 │ │  > quiz me on sockets           │
│                                 │ │                                 │
└─────────────────────────────────┘ └─────────────────────────────────┘
```

opencode can see your project files, so you can say things like:
- "explain the code in exercises/ex01_raw_socket_collector.py"
- "I got an error in notebook 01, here's what happened..."
- "what's the difference between the exercise and solution?"

---

## Learning Path

### Part 1: Sockets Demystified (~45 min)

**Goal:** Understand why raw sockets are painful (so you appreciate ZMQ).

| What | Where |
|------|-------|
| Notebook | `notebooks/01_sockets_demystified.ipynb` |
| Exercise | `exercises/ex01_raw_socket_collector.py` |
| Solution | `solutions/sol01_raw_socket_collector.py` |

**You'll learn:**
- What sockets actually are
- Server vs client roles
- The blocking problem
- The 7 demons of raw sockets

**Run the exercise:**
```bash
# In JupyterLab, open a terminal (File > New > Terminal)
# Or use a separate terminal window

# Terminal 1: Start server
python3 exercises/ex01_raw_socket_collector.py server

# Terminal 2: Start collector
python3 exercises/ex01_raw_socket_collector.py collector
```

---

### Part 2: ZMQ & AMPS Introduction (~45 min)

**Goal:** See how ZMQ solves all the socket problems.

| What | Where |
|------|-------|
| Notebook | `notebooks/02_zmq_and_amps_intro.ipynb` |
| Exercise | `exercises/ex02_zmq_collector.py` |
| Solution | `solutions/sol02_zmq_collector.py` |

**You'll learn:**
- ZMQ patterns: PUSH/PULL, PUB/SUB
- Automatic reconnection & message framing
- AMPS SOW (State of World)
- AMPS Content Filtering

**Run the exercise:**
```bash
# Terminal 1
python3 exercises/ex02_zmq_collector.py aggregator

# Terminal 2
python3 exercises/ex02_zmq_collector.py collector youtube

# Terminal 3
python3 exercises/ex02_zmq_collector.py alerts
```

---

### Part 3: Building StreamWars (~60 min)

**Goal:** Put it all together into a complete pipeline.

| What | Where |
|------|-------|
| Notebook | `notebooks/03_building_streamwars.ipynb` |
| Exercise | `exercises/ex03_complete_pipeline.py` |
| Solution | `solutions/sol03_complete_pipeline.py` |

**The complete pipeline:**
```
YouTube API --> [Collector] --PUSH--> [Bridge] --> [AMPS]
                                         |           |
                                         |      SOW queries
                                         |           |
                                         +--PUB--> [Generator]
                                                     |
                                               Creates Shorts!
```

**Run the demo (all-in-one):**
```bash
python3 solutions/sol03_complete_pipeline.py all
```

**Or run each component:**
```bash
# Terminal 1: Bridge
python3 solutions/sol03_complete_pipeline.py bridge

# Terminal 2: Collector
python3 solutions/sol03_complete_pipeline.py collector youtube

# Terminal 3: Generator
python3 solutions/sol03_complete_pipeline.py generator

# Terminal 4: Dashboard
python3 solutions/sol03_complete_pipeline.py dashboard
```

---

## Quick Reference

### Files

```
learn/
├── scripts/             # TUI launcher scripts
│   ├── zmq-learn        # Main menu & lesson viewer
│   ├── zmq-session      # Tmux 4-pane learning environment
│   └── zmq-image        # Image viewer (feh wrapper)
│
├── content/             # Markdown lessons (for TUI)
│   ├── 01_sockets.md
│   ├── 02_zmq_amps.md
│   ├── 03_streamwars.md
│   └── images/          # Diagrams for feh
│
├── notebooks/           # Jupyter notebooks (alternative)
│   ├── 01_sockets_demystified.ipynb
│   ├── 02_zmq_and_amps_intro.ipynb
│   └── 03_building_streamwars.ipynb
│
├── exercises/           # Your turn to code
│   ├── ex01_raw_socket_collector.py
│   ├── ex02_zmq_collector.py
│   └── ex03_complete_pipeline.py
│
├── solutions/           # Working implementations
│   ├── sol01_raw_socket_collector.py
│   ├── sol02_zmq_collector.py
│   └── sol03_complete_pipeline.py
│
└── helpers/
    └── mock_amps.py     # AMPS simulator (works on any platform)
```

### Commands

```bash
# TUI approach (recommended)
./scripts/zmq-learn              # Interactive menu
./scripts/zmq-session            # Full tmux environment

# Jupyter approach
jupyter lab

# Test MockAMPS
python3 helpers/mock_amps.py

# Run complete demo
python3 solutions/sol03_complete_pipeline.py all

# Ask Claude for help
opencode
```

### Troubleshooting

**"Address already in use"**
- Wait 30 seconds, or use different ports
- Kill old processes: `pkill -f sol03_complete_pipeline`

**"Connection refused"**
- Start server/bridge first, then clients

**"Module not found"**
- Make sure you're in the project directory
- Run: `uv pip install pyzmq`

---

## Questions?

Run `opencode` in your terminal and ask anything:

- "What's the difference between bind() and connect()?"
- "Why do we need message framing?"
- "Can you quiz me on ZMQ patterns?"

Learning is asking questions. Don't be shy!
