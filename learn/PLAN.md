# ZMQ & AMPS Learning Lab for StreamWars

## Overview

This specification teaches **ZMQ and AMPS fundamentals** while building toward the **StreamWars** project - a real-time YouTube view count tracker that auto-generates viral content.

**Learning Goal**: Understand distributed messaging from first principles, then apply it to StreamWars.

**Project Goal**: Build a "Bloomberg Terminal for Music Fans" that tracks YouTube view counts and auto-generates Shorts when milestones hit.

---

## Table of Contents

1. [StreamWars Context](#streamwars-context)
2. [Learning Track: Notebooks](#learning-track-notebooks)
   - [Part 1: Sockets Demystified](#part-1-sockets-demystified)
   - [Part 2: ZMQ & AMPS Introduction](#part-2-zmq--amps-introduction)
   - [Part 3: Building StreamWars](#part-3-building-streamwars)
3. [Project Structure](#project-structure)
4. [Setup Instructions](#setup-instructions)
5. [Implementation Checklist](#implementation-checklist)

---

## StreamWars Context

### What We're Building

```
┌─────────────────────────────────────────────────────────────────┐
│                       STREAMWARS                                 │
│            "Bloomberg Terminal for Music Fans"                   │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│   YouTube API ──► ZMQ Collector ──► AMPS ──► Content Generator  │
│                                                                  │
│   Key Features:                                                  │
│   - Track 100+ most-viewed music videos                         │
│   - Detect milestones (1B, 5B, 10B views)                       │
│   - Auto-generate Shorts when milestones hit                    │
│   - Predict future milestones                                   │
│                                                                  │
│   Revenue Target: $27K-$55K/month via AdSense                   │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

### Why ZMQ + AMPS for StreamWars?

| Requirement | Solution |
|-------------|----------|
| Collect from multiple APIs (YouTube, Spotify, etc.) | ZMQ PUSH/PULL - parallel collectors, single aggregator |
| "What's #1 right now?" | AMPS SOW (State of World) - instant query |
| "Predict when Taylor hits 100B" | AMPS TLog (Transaction Log) - historical data |
| "Alert when video crosses 5B" | AMPS Content Filtering - server-side triggers |
| First to post = more views | ZMQ low latency + AMPS instant detection |

### Existing Code Reference

You already have these files started:

```
streamwars/
├── src/
│   ├── collectors/
│   │   ├── base.py           # BaseCollector class
│   │   └── youtube.py        # YouTubeCollector (uses ZMQ PUSH)
│   └── amps/
│       ├── client.py         # AMPSClient wrapper
│       └── events.py         # Milestone detection
└── docs/
    ├── ARCHITECTURE.md       # System design
    └── VIRAL_PLAYBOOK.md     # Content strategy
```

---

## Learning Track: Notebooks

### Part 1: Sockets Demystified

**File**: `notebooks/01_sockets_demystified.ipynb`

**Duration**: ~45 minutes

**Learning Objectives**:
- Understand what sockets are and why StreamWars needs them
- Know TCP vs UDP and when to use each
- Experience the pain of raw sockets (so you appreciate ZMQ)

---

#### Section 1.1: Why StreamWars Needs Sockets

**The Problem**:
```
YouTube API ──────────?────────────► AMPS Server
                 How does data
                 get from here
                 to there?
```

**The Answer**: Sockets are the "phone lines" between programs.

```python
# This is what happens under the hood when YouTubeCollector
# sends data to the aggregator

# Without understanding sockets, this is magic:
# zmq_socket.send_json(video_data)

# With understanding sockets, it's just:
# "Serialize data → send bytes over TCP → other side receives bytes"
```

**Diagram**:
```
┌─────────────────┐         TCP Socket          ┌─────────────────┐
│                 │         (port 5560)         │                 │
│  YouTube        │◄──────────────────────────►│   Aggregator    │
│  Collector      │                             │                 │
│                 │  "Hey, Despacito has        │                 │
│                 │   8.5B views now"           │                 │
└─────────────────┘                             └─────────────────┘
```

**Code - Your First Socket**:
```python
import socket

# This creates a "phone" that can make calls
sock = socket.socket(
    socket.AF_INET,     # IPv4 address family
    socket.SOCK_STREAM  # TCP (reliable, ordered)
)

# StreamWars uses TCP because:
# - We can't afford to lose view count updates
# - Order matters (can't process yesterday's count after today's)
```

---

#### Section 1.2: TCP vs UDP - Which for StreamWars?

**Comparison**:

| Feature | TCP | UDP |
|---------|-----|-----|
| Delivery | Guaranteed | Best effort |
| Order | Preserved | Not guaranteed |
| Speed | Slower | Faster |
| Use case | StreamWars data | Live video streaming |

**Why StreamWars uses TCP**:
```python
# If we lose this message, we might miss a milestone!
video_update = {
    "video_id": "kJQP7kiw5Fk",
    "title": "Despacito",
    "view_count": 8_500_000_000,  # Just crossed 8.5B!
}
# TCP guarantees this arrives. UDP might drop it.
```

**Code - TCP Server (Aggregator)**:
```python
import socket

# The aggregator listens for collector connections
server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(('127.0.0.1', 5560))  # Same port as YouTubeCollector
server.listen(5)

print("Aggregator waiting for collectors...")
client_sock, addr = server.accept()
print(f"Collector connected from {addr}")

# Receive data
data = client_sock.recv(4096)
print(f"Received: {data.decode()}")
```

**Code - TCP Client (Collector)**:
```python
import socket
import json

# The collector connects to aggregator
client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client.connect(('127.0.0.1', 5560))

# Send video update
video_data = {
    "video_id": "kJQP7kiw5Fk",
    "view_count": 8_500_000_000
}
client.send(json.dumps(video_data).encode())
print("Sent update to aggregator")
```

---

#### Section 1.3: Blocking I/O - Why Raw Sockets Are Painful

**The Problem**:
```python
# This BLOCKS - your program freezes waiting for data
data = socket.recv(4096)  # ⏸️ Stuck here until data arrives

# What if you have 3 collectors? You need 3 threads!
# What if a collector crashes? recv() might block forever!
```

**StreamWars Has Multiple Collectors**:
```
YouTube Collector ──┐
                    │
Spotify Collector ──┼──► Aggregator (needs to handle ALL of them!)
                    │
Apple Collector ────┘
```

**The Raw Socket Nightmare**:
```python
import socket
import threading

def handle_collector(sock, name):
    """One thread per collector - doesn't scale!"""
    while True:
        data = sock.recv(4096)  # Blocks this thread
        if not data:
            print(f"{name} disconnected")
            break
        process_update(json.loads(data))

# Start a thread for each collector
for collector_sock, addr in accepted_connections:
    t = threading.Thread(target=handle_collector, args=(collector_sock, addr))
    t.start()
    
# Problems:
# - One thread per collector (memory hog)
# - No load balancing
# - Complex error handling
# - Message framing issues
```

---

#### Section 1.4: The 7 Demons of Raw Sockets

**Why you'll appreciate ZMQ after this section**:

1. **Message Framing** - TCP is a stream, not messages
```python
# You send: {"video": "A"} then {"video": "B"}
# You might receive: {"video": "A"}{"vi   then   deo": "B"}
# TCP doesn't know where one JSON ends and another begins!
```

2. **Partial Sends** - send() doesn't always send everything
```python
data = json.dumps(huge_update).encode()  # 100KB
sent = sock.send(data)  # Might only send 65KB!
# You need a loop to send the rest
```

3. **Connection Management** - Who connects to whom?
```python
# YouTube collector wants to send to Aggregator
# But what if Aggregator isn't running yet?
# Raw socket: ConnectionRefused error, crash!
# ZMQ: Queues messages until Aggregator appears
```

4. **Reconnection** - Network blips happen
```python
# Collector's internet hiccups for 2 seconds
# Raw socket: Connection lost, manual reconnect logic needed
# ZMQ: Automatic reconnection, no code needed
```

5. **Multiple Collectors** - Fan-in pattern
6. **Serialization** - Converting Python objects to bytes
7. **Discovery** - Finding other services

**The Full Pain - Proper StreamWars Collector (Raw Sockets)**:
```python
import socket
import json
import threading
import time

class RawSocketCollector:
    """This is what YouTubeCollector would look like WITHOUT ZMQ."""
    
    def __init__(self, aggregator_host, aggregator_port):
        self.aggregator_addr = (aggregator_host, aggregator_port)
        self.sock = None
        self.connected = False
        self.send_lock = threading.Lock()
        
    def connect_with_retry(self, max_retries=5):
        """Connect to aggregator with exponential backoff."""
        for attempt in range(max_retries):
            try:
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sock.connect(self.aggregator_addr)
                self.connected = True
                print(f"Connected to aggregator on attempt {attempt + 1}")
                return True
            except ConnectionRefusedError:
                wait_time = 2 ** attempt
                print(f"Connection failed, retrying in {wait_time}s...")
                time.sleep(wait_time)
        return False
        
    def send_update(self, data):
        """Send data with proper framing and error handling."""
        if not self.connected:
            if not self.connect_with_retry():
                raise RuntimeError("Cannot connect to aggregator")
        
        with self.send_lock:  # Thread-safe sending
            try:
                # Frame the message: 4-byte length prefix + JSON
                json_bytes = json.dumps(data).encode()
                length_prefix = len(json_bytes).to_bytes(4, 'big')
                full_message = length_prefix + json_bytes
                
                # Handle partial sends
                total_sent = 0
                while total_sent < len(full_message):
                    sent = self.sock.send(full_message[total_sent:])
                    if sent == 0:
                        raise RuntimeError("Socket connection broken")
                    total_sent += sent
                    
            except (BrokenPipeError, ConnectionResetError) as e:
                print(f"Connection lost: {e}")
                self.connected = False
                self.connect_with_retry()
                self.send_update(data)  # Retry

# Compare to ZMQ version in your actual code:
# self.zmq_socket.send_json(data)  # ONE LINE! 
```

---

#### Section 1.5: Exercise 1 - Raw Socket Collector

**File**: `exercises/ex01_raw_socket_collector.py`

```python
"""
EXERCISE: Build a raw socket version of StreamWars collector.

This exercise shows you WHY ZMQ exists by making you feel the pain.

Requirements:
1. Create an "aggregator" server that listens for connections
2. Create a "collector" client that sends video updates
3. Handle message framing (so aggregator knows where messages end)
4. Handle disconnection and reconnection

Run:
  Terminal 1: python ex01_raw_socket_collector.py server
  Terminal 2: python ex01_raw_socket_collector.py collector

After completing this, you'll appreciate this one line in youtube.py:
  self.zmq_socket.send_json(data)
"""

import socket
import json
import sys
import time
from typing import Dict, Any

def run_aggregator(port: int = 5560):
    """
    TODO: Implement an aggregator that:
    1. Listens on the given port
    2. Accepts multiple collector connections (hint: threads)
    3. Receives video updates with proper framing
    4. Prints each update as it arrives
    """
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(('127.0.0.1', port))
    server.listen(5)
    
    print(f"Aggregator listening on port {port}...")
    
    # TODO: Accept connections and handle them
    # Hint: Use threading to handle multiple collectors
    # Hint: Messages are framed as: 4-byte length + JSON bytes
    pass

def run_collector(port: int = 5560):
    """
    TODO: Implement a collector that:
    1. Connects to the aggregator
    2. Sends fake video updates every 2 seconds
    3. Handles disconnection and reconnects automatically
    """
    fake_videos = [
        {"video_id": "dQw4w9WgXcQ", "title": "Never Gonna Give You Up", "view_count": 1_500_000_000},
        {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_500_000_000},
        {"video_id": "9bZkp7q19f0", "title": "Gangnam Style", "view_count": 5_000_000_000},
    ]
    
    # TODO: Connect to aggregator
    # TODO: Send updates in a loop with proper framing
    # TODO: Handle disconnection
    pass

def send_framed_message(sock: socket.socket, data: Dict[str, Any]):
    """
    TODO: Send a JSON message with length prefix framing.
    
    Format: [4-byte length (big endian)][JSON bytes]
    """
    pass

def recv_framed_message(sock: socket.socket) -> Dict[str, Any]:
    """
    TODO: Receive a framed JSON message.
    
    1. Read exactly 4 bytes (the length)
    2. Read exactly `length` bytes (the JSON)
    3. Decode and return
    """
    pass

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage:")
        print("  python ex01_raw_socket_collector.py server")
        print("  python ex01_raw_socket_collector.py collector")
        sys.exit(1)
    
    mode = sys.argv[1]
    if mode == "server":
        run_aggregator()
    elif mode == "collector":
        run_collector()
```

---

### Part 2: ZMQ & AMPS Introduction

**File**: `notebooks/02_zmq_and_amps_intro.ipynb`

**Duration**: ~45 minutes

**Learning Objectives**:
- Understand how ZMQ eliminates raw socket pain
- Know the patterns: PUSH/PULL (for collectors), PUB/SUB (for alerts)
- Understand AMPS: SOW, content filtering, transaction log

---

#### Section 2.1: ZMQ - Making Sockets Not Hurt

**Remember Exercise 1? Here's the ZMQ version**:

```python
# RAW SOCKET (from exercise): ~50 lines of careful code
class RawSocketCollector:
    def connect_with_retry(self, max_retries=5): ...
    def send_update(self, data): 
        # Framing, partial sends, reconnection...
        pass

# ZMQ (from your actual youtube.py): 3 lines
import zmq
context = zmq.Context()
socket = context.socket(zmq.PUSH)
socket.connect("tcp://127.0.0.1:5560")
socket.send_json(video_data)  # Done!
```

**What ZMQ Handles For You**:

| Raw Socket Pain | ZMQ Solution |
|-----------------|--------------|
| Message framing | Messages are atomic units |
| Partial sends | Handled internally |
| Reconnection | Automatic, configurable |
| Multiple collectors | PUSH/PULL load balancing |
| Thread safety | Sockets are thread-safe |

---

#### Section 2.2: ZMQ Patterns for StreamWars

**Pattern 1: PUSH/PULL (Collector → Aggregator)**

This is what StreamWars uses for data collection:

```
YouTube Collector [PUSH] ──┐
                           │
Spotify Collector [PUSH] ──┼──► [PULL] Aggregator ──► AMPS
                           │
Apple Collector [PUSH] ────┘
```

**Code (from your youtube.py)**:
```python
# In YouTubeCollector.__init__:
self.context = zmq.Context()
self.socket = self.context.socket(zmq.PUSH)
self.socket.connect("tcp://127.0.0.1:5560")

# In YouTubeCollector.collect():
for video_data in collected_videos:
    self.socket.send_json(video_data)  # Automatically load-balanced!
```

**Aggregator Side**:
```python
context = zmq.Context()
socket = context.socket(zmq.PULL)
socket.bind("tcp://*:5560")  # Aggregator binds, collectors connect

while True:
    video_data = socket.recv_json()
    # All collectors' data arrives here, load-balanced!
    amps_client.publish(f"/videos/{video_data['video_id']}", video_data)
```

**Why PUSH/PULL?**
- Collectors PUSH data (fire and forget)
- Aggregator PULLS from all collectors
- ZMQ automatically load-balances if you have multiple aggregators

---

**Pattern 2: PUB/SUB (Alerts → Subscribers)**

For milestone alerts:

```
AMPS ──► [PUB] Milestone Detector
              │
              ├──► [SUB] Short Generator ("Despacito hit 9B!")
              │
              ├──► [SUB] Twitter Bot
              │
              └──► [SUB] Discord Notifier
```

**Code**:
```python
# Publisher (Milestone Detector)
pub = context.socket(zmq.PUB)
pub.bind("tcp://*:5561")

def on_milestone(video, milestone):
    alert = {
        "type": "milestone",
        "video": video,
        "milestone": milestone,
        "message": f"{video['title']} just hit {milestone:,} views!"
    }
    pub.send_json(alert)

# Subscriber (Short Generator)
sub = context.socket(zmq.SUB)
sub.connect("tcp://localhost:5561")
sub.setsockopt_string(zmq.SUBSCRIBE, "")  # Subscribe to all

while True:
    alert = sub.recv_json()
    if alert["type"] == "milestone":
        generate_short(alert)
```

---

#### Section 2.3: AMPS - When ZMQ Isn't Enough

**ZMQ is great, but StreamWars needs more**:

| Need | ZMQ Can Do It? | AMPS Solution |
|------|----------------|---------------|
| "Who's #1 right now?" | No | **SOW Query** |
| "What was the count 3 days ago?" | No | **Transaction Log** |
| "Alert when count crosses 5B" | Manually | **Content Filter** |
| "Late joiner needs to catch up" | No | **SOW + Subscribe** |

---

#### Section 2.4: AMPS SOW (State of World)

**The Killer Feature**: Query current state instantly.

```python
# Your existing code in amps/client.py:
def get_leaderboard(self, limit: int = 100) -> list[Dict[str, Any]]:
    """Get current streaming leaderboard."""
    results = self.query_sow(
        topic="/artists/+/streams",
        filter_expr=f"/total_streams > 0 ORDER BY /total_streams DESC LIMIT {limit}",
    )
    return results

# This returns INSTANTLY - no scanning, no waiting
# AMPS maintains this state continuously
```

**How It Works**:
```
Every update ──► AMPS ──► Updates SOW index
                  │
                  └──► SOW is always current

Query: "Who has >5B views?"
       └──► AMPS checks index ──► Returns in milliseconds
```

**StreamWars Use Cases**:
```python
# 1. Dashboard: Current leaderboard
leaderboard = amps.query_sow("/videos/+", order_by="/view_count DESC", limit=100)

# 2. Single video lookup
despacito = amps.query_sow("/videos/kJQP7kiw5Fk")

# 3. Videos approaching milestone
approaching_10b = amps.query_sow(
    "/videos/+",
    filter="/view_count > 9500000000 AND /view_count < 10000000000"
)
```

---

#### Section 2.5: AMPS Content Filtering

**Server-side filtering** - Don't waste bandwidth on data you don't want.

```python
# Your existing code in amps/client.py:
def subscribe_to_milestone_alerts(self, threshold: int, callback):
    """Subscribe to alerts when artists approach a milestone."""
    alert_threshold = int(threshold * 0.99)  # 99% of milestone
    
    filter_expr = (
        f"/total_streams >= {alert_threshold} AND /total_streams < {threshold}"
    )
    
    return self.subscribe(
        topic="/artists/+/streams",
        callback=callback,
        filter_expr=filter_expr  # AMPS filters ON THE SERVER
    )
```

**Milestone Detection Filters**:
```python
MILESTONES = [1_000_000_000, 5_000_000_000, 10_000_000_000]

for milestone in MILESTONES:
    # Approaching milestone (within 1%)
    amps.subscribe(
        topic="/videos/+",
        filter=f"/view_count > {milestone * 0.99} AND /view_count < {milestone}",
        callback=on_approaching_milestone
    )
    
    # Just crossed milestone
    amps.subscribe(
        topic="/videos/+",
        filter=f"/view_count >= {milestone} AND /previous_count < {milestone}",
        callback=on_milestone_reached
    )
```

---

#### Section 2.6: AMPS Transaction Log

**Full history for predictions**:

```python
# StreamWars prediction: "When will Despacito hit 9B?"

# Query historical data
history = amps.query_tlog(
    topic="/videos/kJQP7kiw5Fk",
    start_time="2024-01-01",
    end_time="2024-02-06"
)

# Calculate average daily growth
daily_views = calculate_daily_average(history)

# Predict milestone date
current_views = 8_500_000_000
target = 9_000_000_000
days_remaining = (target - current_views) / daily_views
predicted_date = datetime.now() + timedelta(days=days_remaining)

print(f"Despacito will hit 9B on approximately {predicted_date}")
```

---

#### Section 2.7: Exercise 2 - ZMQ Collector

**File**: `exercises/ex02_zmq_collector.py`

```python
"""
EXERCISE: Convert the raw socket collector to ZMQ.

This should feel MUCH easier than Exercise 1!

Requirements:
1. Create an aggregator using ZMQ PULL
2. Create a collector using ZMQ PUSH
3. Add a second collector - see how ZMQ handles it automatically!
4. Add a PUB/SUB alert system for "milestone" events

Compare the code length to your raw socket version.
"""

import zmq
import json
import sys
import time
import random
from typing import Dict, Any

def run_aggregator(pull_port: int = 5560, pub_port: int = 5561):
    """
    TODO: Implement aggregator that:
    1. PULL from collectors
    2. PUB alerts when view_count crosses a milestone
    """
    context = zmq.Context()
    
    # TODO: Create PULL socket for receiving updates
    # TODO: Create PUB socket for broadcasting alerts
    
    milestones = [1_000_000_000, 5_000_000_000, 10_000_000_000]
    previous_counts = {}  # Track previous counts for milestone detection
    
    while True:
        # TODO: Receive video update
        # TODO: Check if milestone crossed
        # TODO: Publish alert if milestone crossed
        pass

def run_collector(name: str, port: int = 5560):
    """
    TODO: Implement collector that:
    1. PUSH video updates to aggregator
    2. Simulate view count increases
    """
    context = zmq.Context()
    
    # TODO: Create PUSH socket
    
    videos = [
        {"video_id": "dQw4w9WgXcQ", "title": "Never Gonna Give You Up", "view_count": 999_000_000},
        {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 4_990_000_000},
    ]
    
    while True:
        for video in videos:
            # Simulate view increase
            video["view_count"] += random.randint(100_000, 1_000_000)
            video["collector"] = name
            
            # TODO: Send update
            print(f"[{name}] Sent: {video['title']} = {video['view_count']:,}")
            
        time.sleep(2)

def run_alert_subscriber(port: int = 5561):
    """
    TODO: Subscribe to milestone alerts
    """
    context = zmq.Context()
    
    # TODO: Create SUB socket
    # TODO: Subscribe to all messages
    # TODO: Print alerts as they arrive
    pass

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage:")
        print("  python ex02_zmq_collector.py aggregator")
        print("  python ex02_zmq_collector.py collector <name>")
        print("  python ex02_zmq_collector.py alerts")
        sys.exit(1)
    
    mode = sys.argv[1]
    if mode == "aggregator":
        run_aggregator()
    elif mode == "collector":
        name = sys.argv[2] if len(sys.argv) > 2 else "collector1"
        run_collector(name)
    elif mode == "alerts":
        run_alert_subscriber()
```

---

### Part 3: Building StreamWars

**File**: `notebooks/03_building_streamwars.ipynb`

**Duration**: ~60 minutes

**Learning Objectives**:
- Understand the complete StreamWars architecture
- Connect ZMQ collectors to AMPS
- Implement milestone detection
- Build the auto-Short generation trigger

---

#### Section 3.1: StreamWars Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    STREAMWARS ARCHITECTURE                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│   DATA COLLECTION (ZMQ)              STATE & EVENTS (AMPS)      │
│                                                                  │
│   ┌──────────────┐                                               │
│   │   YouTube    │                                               │
│   │  Collector   │──┐                                            │
│   │  (PUSH)      │  │                                            │
│   └──────────────┘  │                                            │
│                     │     ┌─────────────┐     ┌──────────────┐  │
│   ┌──────────────┐  ├────►│  Aggregator │────►│     AMPS     │  │
│   │   Spotify    │  │     │   (PULL)    │     │              │  │
│   │  Collector   │──┤     └─────────────┘     │  ┌────────┐  │  │
│   │  (PUSH)      │  │                         │  │  SOW   │  │  │
│   └──────────────┘  │                         │  │(current│  │  │
│                     │                         │  │ state) │  │  │
│   ┌──────────────┐  │                         │  └────────┘  │  │
│   │    Apple     │──┘                         │              │  │
│   │  Collector   │                            │  ┌────────┐  │  │
│   │  (PUSH)      │                            │  │  TLog  │  │  │
│   └──────────────┘                            │  │(history│  │  │
│                                               │  └────────┘  │  │
│                                               │              │  │
│   ALERTS & CONTENT (ZMQ PUB/SUB)             │  ┌────────┐  │  │
│                                               │  │Filters │  │  │
│   ┌──────────────┐                            │  │(events)│  │  │
│   │  Milestone   │◄───────────────────────────│  └────────┘  │  │
│   │  Detector    │                            │              │  │
│   │  (SUB)       │                            └──────────────┘  │
│   └──────┬───────┘                                              │
│          │                                                       │
│          │ ZMQ PUB: "Despacito hit 9B!"                         │
│          │                                                       │
│   ┌──────▼───────┐                                              │
│   │    Short     │                                               │
│   │  Generator   │                                               │
│   │  (SUB)       │                                               │
│   └──────────────┘                                              │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

---

#### Section 3.2: The ZMQ → AMPS Bridge

**This is the key integration point**:

```python
# streamwars/src/bridge.py

import zmq
from amps.client import AMPSClient

class StreamWarsBridge:
    """
    Connects ZMQ collectors to AMPS state management.
    
    ZMQ PULL ──► Process ──► AMPS Publish
    """
    
    def __init__(self, zmq_port: int = 5560, amps_uri: str = "tcp://127.0.0.1:9007"):
        # ZMQ: Pull from all collectors
        self.zmq_context = zmq.Context()
        self.puller = self.zmq_context.socket(zmq.PULL)
        self.puller.bind(f"tcp://*:{zmq_port}")
        
        # AMPS: Publish to state management
        self.amps = AMPSClient(server_uri=amps_uri)
        self.amps.connect()
        
        # ZMQ: Publish alerts
        self.alerter = self.zmq_context.socket(zmq.PUB)
        self.alerter.bind("tcp://*:5561")
        
        # Track state for milestone detection
        self.previous_counts = {}
        self.milestones = [
            1_000_000_000,
            5_000_000_000,
            10_000_000_000,
        ]
        
    def run(self):
        """Main loop: receive from ZMQ, publish to AMPS, check milestones."""
        print("StreamWars Bridge running...")
        
        while True:
            # Receive from any collector
            update = self.puller.recv_json()
            
            # Determine topic based on update type
            if update.get("type") == "video":
                topic = f"/videos/{update['video_id']}"
            elif update.get("type") == "channel":
                topic = f"/channels/{update['channel_id']}"
            else:
                topic = f"/updates/{update.get('id', 'unknown')}"
            
            # Check for milestone BEFORE publishing (need previous count)
            self._check_milestone(update)
            
            # Publish to AMPS (updates SOW, writes to TLog)
            self.amps.publish(topic, update)
            
            # Store for next comparison
            key = update.get("video_id") or update.get("channel_id")
            if key:
                self.previous_counts[key] = update.get("view_count") or update.get("total_views")
    
    def _check_milestone(self, update):
        """Check if this update crosses a milestone."""
        key = update.get("video_id") or update.get("channel_id")
        current = update.get("view_count") or update.get("total_views", 0)
        previous = self.previous_counts.get(key, 0)
        
        for milestone in self.milestones:
            if previous < milestone <= current:
                # MILESTONE CROSSED!
                alert = {
                    "type": "milestone_reached",
                    "entity_id": key,
                    "title": update.get("title") or update.get("channel_title"),
                    "milestone": milestone,
                    "current_count": current,
                    "timestamp": update.get("collected_at"),
                }
                
                print(f"MILESTONE: {alert['title']} hit {milestone:,}!")
                self.alerter.send_json(alert)

if __name__ == "__main__":
    bridge = StreamWarsBridge()
    bridge.run()
```

---

#### Section 3.3: Milestone Detection with AMPS

**Using AMPS content filtering for detection**:

```python
# streamwars/src/milestone_detector.py

from amps.client import AMPSClient

class MilestoneDetector:
    """
    Uses AMPS content filtering to detect milestones.
    
    Instead of checking every update, AMPS notifies us
    only when conditions are met.
    """
    
    def __init__(self, amps_uri: str = "tcp://127.0.0.1:9007"):
        self.amps = AMPSClient(server_uri=amps_uri)
        self.amps.connect()
        
        self.milestones = [
            1_000_000_000,
            5_000_000_000,
            10_000_000_000,
        ]
        
    def setup_subscriptions(self):
        """Subscribe to milestone events using AMPS filters."""
        
        for milestone in self.milestones:
            # Approaching milestone (within 1%)
            threshold = int(milestone * 0.99)
            
            self.amps.subscribe(
                topic="/videos/+",
                filter_expr=f"/view_count >= {threshold} AND /view_count < {milestone}",
                callback=lambda msg, m=milestone: self.on_approaching(msg, m)
            )
            
            print(f"Subscribed: Approaching {milestone:,}")
        
        # Videos that just had big jumps (viral detection)
        self.amps.subscribe(
            topic="/videos/+",
            # This would need AMPS delta features in practice
            filter_expr="/view_count > 1000000000",  # Simplified
            callback=self.on_potential_viral
        )
    
    def on_approaching(self, message, milestone):
        """Called when video is approaching a milestone."""
        video = message.get_data()
        current = video.get("view_count", 0)
        remaining = milestone - current
        
        print(f"APPROACHING: {video['title']}")
        print(f"  Current: {current:,}")
        print(f"  Target:  {milestone:,}")
        print(f"  Remaining: {remaining:,}")
        
        # Predict when it will hit
        # (In real code, query TLog for historical rate)
        
    def on_potential_viral(self, message):
        """Called when video shows viral behavior."""
        video = message.get_data()
        print(f"VIRAL CANDIDATE: {video['title']}")
```

---

#### Section 3.4: Exercise 3 - Complete Pipeline

**File**: `exercises/ex03_complete_pipeline.py`

```python
"""
EXERCISE: Build the complete StreamWars pipeline.

This ties everything together:
1. Collector (ZMQ PUSH) - simulates YouTube API
2. Bridge (ZMQ PULL → AMPS) - aggregates and stores
3. Detector (AMPS Subscribe) - watches for milestones
4. Generator (ZMQ SUB) - creates Shorts

Run all 4 components and watch data flow through the system!
"""

import zmq
import json
import time
import random
import threading
import sys
from datetime import datetime

# Simulated AMPS (for exercise - uses dict instead of real AMPS)
class MockAMPS:
    def __init__(self):
        self.state = {}
        self.subscribers = []
        
    def publish(self, topic, data):
        self.state[topic] = data
        for filter_fn, callback in self.subscribers:
            if filter_fn(data):
                callback(data)
                
    def subscribe(self, filter_fn, callback):
        self.subscribers.append((filter_fn, callback))
        
    def query_sow(self, pattern):
        return [v for k, v in self.state.items() if pattern.replace("+", "") in k]

# Global mock AMPS instance
AMPS = MockAMPS()

def run_collector(name: str):
    """Simulate YouTube API collector."""
    context = zmq.Context()
    socket = context.socket(zmq.PUSH)
    socket.connect("tcp://127.0.0.1:5560")
    
    videos = [
        {"video_id": "video_a", "title": "Despacito", "view_count": 8_990_000_000},
        {"video_id": "video_b", "title": "Shape of You", "view_count": 4_950_000_000},
    ]
    
    print(f"[{name}] Collector started")
    
    while True:
        for video in videos:
            # Simulate view growth
            video["view_count"] += random.randint(1_000_000, 10_000_000)
            video["collected_at"] = datetime.utcnow().isoformat()
            video["type"] = "video"
            
            socket.send_json(video)
            print(f"[{name}] Sent: {video['title']} = {video['view_count']:,}")
            
        time.sleep(3)

def run_bridge():
    """ZMQ PULL → AMPS bridge with milestone detection."""
    context = zmq.Context()
    
    # Pull from collectors
    puller = context.socket(zmq.PULL)
    puller.bind("tcp://*:5560")
    
    # Publish alerts
    alerter = context.socket(zmq.PUB)
    alerter.bind("tcp://*:5561")
    
    previous = {}
    milestones = [5_000_000_000, 9_000_000_000, 10_000_000_000]
    
    print("[Bridge] Started")
    
    while True:
        update = puller.recv_json()
        vid = update["video_id"]
        current = update["view_count"]
        prev = previous.get(vid, 0)
        
        # Publish to AMPS
        AMPS.publish(f"/videos/{vid}", update)
        
        # Check milestones
        for m in milestones:
            if prev < m <= current:
                alert = {
                    "type": "milestone",
                    "video_id": vid,
                    "title": update["title"],
                    "milestone": m,
                }
                print(f"[Bridge] MILESTONE: {update['title']} hit {m:,}!")
                alerter.send_json(alert)
        
        previous[vid] = current

def run_generator():
    """Subscribe to alerts und generate Shorts."""
    context = zmq.Context()
    sub = context.socket(zmq.SUB)
    sub.connect("tcp://127.0.0.1:5561")
    sub.setsockopt_string(zmq.SUBSCRIBE, "")
    
    print("[Generator] Waiting for milestone alerts...")
    
    while True:
        alert = sub.recv_json()
        if alert["type"] == "milestone":
            print(f"[Generator] Creating Short:")
            print(f"  Title: '{alert['title']}' just hit {alert['milestone']:,} views!")
            print(f"  (In production: call FFmpeg, generate thumbnail, upload)")

def run_dashboard():
    """Query AMPS SOW for current state."""
    time.sleep(5)  # Let some data accumulate
    
    while True:
        print("\n[Dashboard] Current Leaderboard:")
        videos = AMPS.query_sow("/videos/")
        for v in sorted(videos, key=lambda x: x.get("view_count", 0), reverse=True):
            print(f"  {v['title']}: {v['view_count']:,}")
        time.sleep(10)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Run each in a separate terminal:")
        print("  python ex03_complete_pipeline.py bridge")
        print("  python ex03_complete_pipeline.py collector youtube")
        print("  python ex03_complete_pipeline.py generator")
        print("  python ex03_complete_pipeline.py dashboard")
        sys.exit(1)
    
    mode = sys.argv[1]
    
    if mode == "bridge":
        run_bridge()
    elif mode == "collector":
        name = sys.argv[2] if len(sys.argv) > 2 else "youtube"
        run_collector(name)
    elif mode == "generator":
        run_generator()
    elif mode == "dashboard":
        run_dashboard()
```

---

## Project Structure

```
learn-zmq-amps/
├── spec/
│   └── IMPLEMENTATION_PLAN.md      # This file
│
├── notebooks/
│   ├── 01_sockets_demystified.ipynb
│   ├── 02_zmq_and_amps_intro.ipynb
│   └── 03_building_streamwars.ipynb
│
├── exercises/
│   ├── ex01_raw_socket_collector.py
│   ├── ex02_zmq_collector.py
│   └── ex03_complete_pipeline.py
│
├── solutions/
│   ├── sol01_raw_socket_collector.py
│   ├── sol02_zmq_collector.py
│   └── sol03_complete_pipeline.py
│
├── streamwars/                     # YOUR EXISTING PROJECT
│   ├── src/
│   │   ├── collectors/
│   │   │   ├── base.py
│   │   │   └── youtube.py
│   │   ├── amps/
│   │   │   ├── client.py
│   │   │   └── events.py
│   │   ├── bridge.py              # NEW: ZMQ → AMPS bridge
│   │   └── milestone_detector.py  # NEW: AMPS-based detection
│   └── docs/
│       ├── ARCHITECTURE.md
│       ├── CONTENT_STRATEGY.md
│       └── VIRAL_PLAYBOOK.md
│
├── ZMQ_AMPS_RESEARCH.md           # YOUR EXISTING RESEARCH
├── docker-compose.yml
└── requirements.txt
```

---

## Setup Instructions

### Requirements

```
# requirements.txt
pyzmq>=25.0.0
jupyter>=1.0.0
notebook>=7.0.0
google-api-python-client>=2.0.0
python-dotenv>=1.0.0

# AMPS Python client
# Get from: https://www.crankuptheamps.com/docs/python/
```

### AMPS Setup (Docker)

```yaml
# docker-compose.yml
version: '3.8'

services:
  amps:
    image: 60east/amps:latest
    ports:
      - "9007:9007"
      - "9008:9008"
    volumes:
      - ./amps-config:/config
    command: /config/amps-config.xml
```

```xml
<!-- amps-config/amps-config.xml -->
<?xml version="1.0" encoding="UTF-8"?>
<AMPSConfig>
    <Name>streamwars</Name>
    
    <Admin>
        <InetAddr>0.0.0.0:9008</InetAddr>
    </Admin>
    
    <Transports>
        <Transport>
            <Name>json-tcp</Name>
            <Type>tcp</Type>
            <InetAddr>0.0.0.0:9007</InetAddr>
            <Protocol>amps</Protocol>
            <MessageType>json</MessageType>
        </Transport>
    </Transports>
    
    <SOW>
        <Topic>
            <Name>videos</Name>
            <MessageType>json</MessageType>
            <Key>/video_id</Key>
        </Topic>
        
        <Topic>
            <Name>channels</Name>
            <MessageType>json</MessageType>
            <Key>/channel_id</Key>
        </Topic>
    </SOW>
    
    <TransactionLog>
        <JournalDirectory>/var/amps/journals</JournalDirectory>
        <Topic>
            <Name>videos</Name>
            <MessageType>json</MessageType>
        </Topic>
        <Topic>
            <Name>channels</Name>
            <MessageType>json</MessageType>
        </Topic>
    </TransactionLog>
</AMPSConfig>
```

---

## Implementation Checklist

### Phase 1: Learning Foundation
- [ ] Create `notebooks/01_sockets_demystified.ipynb`
- [ ] Create `notebooks/02_zmq_and_amps_intro.ipynb`
- [ ] Create `notebooks/03_building_streamwars.ipynb`
- [ ] Create `exercises/ex01_raw_socket_collector.py`
- [ ] Create `exercises/ex02_zmq_collector.py`
- [ ] Create `exercises/ex03_complete_pipeline.py`
- [ ] Create solutions for all exercises
- [ ] Test notebooks end-to-end

### Phase 2: StreamWars Integration
- [ ] Create `streamwars/src/bridge.py` (ZMQ → AMPS)
- [ ] Create `streamwars/src/milestone_detector.py`
- [ ] Update `streamwars/src/collectors/youtube.py` with ZMQ PUSH
- [ ] Set up AMPS with Docker
- [ ] Test complete data flow

### Phase 3: Content Generation
- [ ] Create Short generator triggered by milestone alerts
- [ ] Add thumbnail generation
- [ ] Add YouTube upload automation
- [ ] Test full pipeline with real YouTube API

---

## Quick Reference

### ZMQ Patterns Used in StreamWars

| Pattern | Use Case | Code |
|---------|----------|------|
| PUSH/PULL | Collectors → Aggregator | `socket = ctx.socket(zmq.PUSH)` |
| PUB/SUB | Alerts → Generators | `socket = ctx.socket(zmq.PUB)` |

### AMPS Features Used in StreamWars

| Feature | Use Case | Code |
|---------|----------|------|
| SOW Query | "Who's #1?" | `amps.query_sow("/videos/+")` |
| Subscribe | Live updates | `amps.subscribe("/videos/+", callback)` |
| Content Filter | Milestone alerts | `filter="/view_count > 9000000000"` |
| SOW+Subscribe | Late joiner catchup | `amps.sow_and_subscribe(...)` |
| Transaction Log | Predict milestones | Query historical data |

---

## Notes for Implementer

1. **Start with notebooks** - Build understanding first
2. **Use exercises** - Feel the pain of raw sockets, appreciate ZMQ
3. **Reference existing code** - `youtube.py` and `client.py` are good examples
4. **Test incrementally** - Each exercise should work standalone
5. **StreamWars is the goal** - Everything builds toward the real project
