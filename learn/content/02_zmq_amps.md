---
title: "Part 2: ZMQ & AMPS Introduction"
duration: "45 min"
---

# Part 2: ZMQ & AMPS Introduction

**Learning Objectives**:
- Understand how ZMQ eliminates raw socket pain
- Know the patterns: PUSH/PULL (for collectors), PUB/SUB (for alerts)
- Understand AMPS: SOW, content filtering, transaction log

---

## Prerequisites

You should have completed **Part 1: Sockets Demystified** and felt the pain of:
- Message framing
- Partial sends
- Connection management
- Reconnection logic
- Thread safety

Now let's see how ZMQ makes all of that disappear.

[RUN]
```python
# Setup - run this first
import zmq
import json
import time
import threading
import random
from datetime import datetime

print(f"ZMQ version: {zmq.zmq_version()}")
print(f"pyzmq version: {zmq.__version__}")
```

---

## Section 2.1: ZMQ - Making Sockets Not Hurt

Remember Exercise 1? Let's compare the raw socket version to ZMQ.

### The Raw Socket Nightmare (from Part 1)

```python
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
                return True
            except ConnectionRefusedError:
                wait_time = 2 ** attempt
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
                self.connected = False
                self.connect_with_retry()
                self.send_update(data)  # Retry

# ~50 lines of careful code just to send a message reliably!
```

### The ZMQ Version

Now look at the equivalent in ZMQ:

[RUN]
```python
# ZMQ version - THIS IS ALL YOU NEED!

context = zmq.Context()
socket = context.socket(zmq.PUSH)
socket.connect("tcp://127.0.0.1:5560")

# Send data - one line!
video_data = {
    "video_id": "kJQP7kiw5Fk",
    "title": "Despacito",
    "view_count": 8_500_000_000,
}

# This handles: framing, partial sends, reconnection, thread safety
socket.send_json(video_data)

print("Sent! (ZMQ handles everything)")

# Cleanup
socket.close()
context.term()
```

### Side-by-Side Comparison

| Raw Socket Pain | ZMQ Solution |
|-----------------|---------------|
| Message framing (length prefix) | Messages are atomic units |
| Partial sends (loop until done) | Handled internally |
| Connection refused | Automatic reconnection |
| Network blips | Transparent retry |
| Thread safety (locks) | Sockets are thread-safe |
| Load balancing (manual) | Built into patterns |
| ~50 lines | 3 lines |

### What ZMQ Gives You

1. **Automatic message framing** - Send a message, receive a message. No streams.
2. **Automatic reconnection** - Network hiccups? ZMQ reconnects silently.
3. **Message queuing** - Send even when receiver is down. Messages queue up.
4. **Multiple transports** - TCP, IPC, in-process - same API.
5. **Patterns** - PUSH/PULL, PUB/SUB, etc. - distributed computing primitives.

[RUN]
```python
# Demonstration: ZMQ queues messages even when receiver isn't running

context = zmq.Context()
socket = context.socket(zmq.PUSH)

# Connect to a port where nothing is listening
socket.connect("tcp://127.0.0.1:5599")

# This still works! Messages queue until receiver connects
socket.send_json({"message": "I'm queued!"})
print("Message sent (queued) - no error even though nobody is listening")

# With raw sockets, this would throw ConnectionRefusedError!

socket.close()
context.term()
```

---

## Section 2.2: ZMQ Patterns for StreamWars

ZMQ provides "patterns" - pre-built solutions for common distributed computing problems.

StreamWars uses two patterns:

### Pattern 1: PUSH/PULL (Collector -> Aggregator)

```
YouTube Collector [PUSH] --+
                           |
Spotify Collector [PUSH] --+----> [PULL] Aggregator ----> AMPS
                           |
Apple Collector [PUSH] ----+
```

- Multiple PUSHers send to one PULLER
- Messages are load-balanced (round-robin) if multiple PULLers
- Fire-and-forget: PUSH doesn't wait for response

[RUN]
```python
# PUSH/PULL Demo - The pattern StreamWars uses for data collection

def run_aggregator():
    """Aggregator: PULL from all collectors."""
    context = zmq.Context()
    socket = context.socket(zmq.PULL)
    socket.bind("tcp://*:5560")  # Aggregator BINDS
    
    print("[Aggregator] Listening...")
    
    # Receive 6 messages then stop
    for i in range(6):
        message = socket.recv_json()
        print(f"[Aggregator] Received: {message['title']} = {message['view_count']:,} views")
    
    socket.close()
    context.term()
    print("[Aggregator] Done!")


def run_collector(name, videos):
    """Collector: PUSH updates to aggregator."""
    context = zmq.Context()
    socket = context.socket(zmq.PUSH)
    socket.connect("tcp://127.0.0.1:5560")  # Collectors CONNECT
    
    time.sleep(0.1)  # Give aggregator time to start
    
    for video in videos:
        video["collector"] = name
        socket.send_json(video)
        print(f"[{name}] Sent: {video['title']}")
        time.sleep(0.1)
    
    socket.close()
    context.term()


# Simulate StreamWars data collection
youtube_videos = [
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_500_000_000},
    {"video_id": "JGwWNGJdvx8", "title": "Shape of You", "view_count": 6_100_000_000},
    {"video_id": "9bZkp7q19f0", "title": "Gangnam Style", "view_count": 5_000_000_000},
]

spotify_videos = [
    {"video_id": "audio_1", "title": "Blinding Lights", "view_count": 4_200_000_000},
    {"video_id": "audio_2", "title": "Dance Monkey", "view_count": 3_800_000_000},
    {"video_id": "audio_3", "title": "Starboy", "view_count": 3_100_000_000},
]

# Start aggregator in background thread
agg_thread = threading.Thread(target=run_aggregator)
agg_thread.start()

time.sleep(0.2)  # Let aggregator start

# Start collectors in parallel - like StreamWars does!
yt_thread = threading.Thread(target=run_collector, args=("YouTube", youtube_videos))
sp_thread = threading.Thread(target=run_collector, args=("Spotify", spotify_videos))

yt_thread.start()
sp_thread.start()

# Wait for all to complete
yt_thread.join()
sp_thread.join()
agg_thread.join()

print("\nNotice: Both collectors sent to the SAME aggregator!")
print("ZMQ handled all the multiplexing for us.")
```

### This is exactly what StreamWars does!

Look at your existing code in `streamwars/src/collectors/youtube.py`:

```python
class YouTubeCollector(BaseCollector):
    def __init__(
        self,
        api_key: str,
        zmq_endpoint: str = "tcp://127.0.0.1:5560",  # <-- PUSH to here!
        collect_interval: int = 300,
        ...
    ):
        super().__init__(
            platform_name="youtube",
            zmq_endpoint=zmq_endpoint,
            ...
        )
```

The collector connects to `tcp://127.0.0.1:5560` and PUSHes video data.
An aggregator (bridge) PULLs from the same port and forwards to AMPS.

### Pattern 2: PUB/SUB (Alerts -> Subscribers)

For milestone alerts, StreamWars uses PUB/SUB:

```
AMPS ---> [PUB] Milestone Detector
                    |
                    +----> [SUB] Short Generator ("Despacito hit 9B!")
                    |
                    +----> [SUB] Twitter Bot
                    |
                    +----> [SUB] Discord Notifier
```

- One PUBlisher, many SUBscribers
- Subscribers can filter by topic prefix
- Late subscribers miss earlier messages (unlike AMPS!)

[RUN]
```python
# PUB/SUB Demo - Milestone alerts in StreamWars

def run_milestone_publisher():
    """Publishes milestone alerts."""
    context = zmq.Context()
    socket = context.socket(zmq.PUB)
    socket.bind("tcp://*:5561")
    
    time.sleep(0.3)  # Let subscribers connect (ZMQ PUB needs this!)
    
    milestones = [
        {"type": "milestone", "video": "Despacito", "milestone": 9_000_000_000, "topic": "billion"},
        {"type": "approaching", "video": "Shape of You", "milestone": 7_000_000_000, "topic": "billion"},
        {"type": "viral", "video": "New Song", "growth_rate": "10M/hour", "topic": "viral"},
    ]
    
    for alert in milestones:
        # Send topic as first frame (for filtering)
        topic = alert["topic"]
        socket.send_string(topic, zmq.SNDMORE)
        socket.send_json(alert)
        print(f"[Publisher] Sent: [{topic}] {alert['type']} - {alert.get('video', 'unknown')}")
        time.sleep(0.1)
    
    socket.close()
    context.term()


def run_short_generator():
    """Subscribes to milestone alerts to generate Shorts."""
    context = zmq.Context()
    socket = context.socket(zmq.SUB)
    socket.connect("tcp://127.0.0.1:5561")
    
    # Subscribe only to "billion" milestones
    socket.setsockopt_string(zmq.SUBSCRIBE, "billion")
    
    print("[ShortGen] Subscribed to 'billion' topics")
    
    for _ in range(2):  # Expect 2 billion-related alerts
        topic = socket.recv_string()
        alert = socket.recv_json()
        print(f"[ShortGen] Received [{topic}]: Creating Short for {alert['video']}!")
    
    socket.close()
    context.term()


def run_viral_detector():
    """Subscribes to viral alerts."""
    context = zmq.Context()
    socket = context.socket(zmq.SUB)
    socket.connect("tcp://127.0.0.1:5561")
    
    # Subscribe only to "viral" events
    socket.setsockopt_string(zmq.SUBSCRIBE, "viral")
    
    print("[ViralBot] Subscribed to 'viral' topics")
    
    topic = socket.recv_string()
    alert = socket.recv_json()
    print(f"[ViralBot] Received [{topic}]: {alert['video']} going viral at {alert['growth_rate']}!")
    
    socket.close()
    context.term()


# Start subscribers first (they need to connect before publisher sends)
short_thread = threading.Thread(target=run_short_generator)
viral_thread = threading.Thread(target=run_viral_detector)

short_thread.start()
viral_thread.start()

time.sleep(0.2)  # Let subscribers connect

# Start publisher
pub_thread = threading.Thread(target=run_milestone_publisher)
pub_thread.start()

# Wait for all
pub_thread.join()
short_thread.join()
viral_thread.join()

print("\nNotice: Each subscriber only received messages matching their subscription!")
print("ShortGen got 'billion' topics, ViralBot got 'viral' topics.")
```

### ZMQ Pattern Summary for StreamWars

| Pattern | Use Case | Who Binds? | Who Connects? |
|---------|----------|------------|---------------|
| PUSH/PULL | Collectors -> Aggregator | Aggregator (PULL) | Collectors (PUSH) |
| PUB/SUB | Alerts -> Generators | Detector (PUB) | Generators (SUB) |

**Rule of thumb**: The stable endpoint (server) binds, the dynamic endpoints (clients) connect.

---

## Section 2.3: AMPS - When ZMQ Isn't Enough

ZMQ is fantastic for moving data around, but StreamWars needs more:

| Need | ZMQ Can Do It? | AMPS Solution |
|------|----------------|---------------|
| "Who's #1 right now?" | No - ZMQ is just messaging | **SOW Query** |
| "What was the count 3 days ago?" | No - ZMQ doesn't store | **Transaction Log** |
| "Alert when count crosses 5B" | Manually (in your code) | **Content Filter** (server-side!) |
| "Late joiner needs current state" | No - misses past messages | **SOW + Subscribe** |

### AMPS = ZMQ + State + Queries + Persistence

Think of it as:
- ZMQ for the "pipes"
- AMPS for the "database that also does real-time"

---

## Section 2.4: AMPS SOW (State of World)

**The Killer Feature**: Query current state instantly.

### How SOW Works

```
Every update ---> AMPS ---> Updates SOW index
                   |
                   +---> SOW is always current

Query: "Who has >5B views?"
       +---> AMPS checks index ---> Returns in milliseconds
```

Unlike a traditional database where you'd scan rows, AMPS maintains an **always-current index**.

### Your Existing Code

Look at `streamwars/src/amps/client.py`:

```python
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

[RUN]
```python
# Simulating AMPS SOW behavior (we'll use a dict to simulate)

class MockAMPS:
    """Simulates AMPS SOW behavior for learning purposes."""
    
    def __init__(self):
        self.sow = {}  # State of World - current state of all records
        
    def publish(self, topic: str, data: dict):
        """Publish updates SOW automatically."""
        # AMPS uses the topic + key to uniquely identify records
        key = data.get("video_id") or data.get("channel_id")
        self.sow[key] = {**data, "topic": topic}
        print(f"Published: {data.get('title', key)} = {data.get('view_count', 0):,}")
    
    def query_sow(self, topic_pattern: str, filter_expr: str = None, limit: int = 10):
        """Query current state - returns instantly!"""
        # In real AMPS, this is indexed and incredibly fast
        results = [v for v in self.sow.values() if topic_pattern.replace("+", "") in v.get("topic", "")]
        
        # Simple filter simulation
        if filter_expr and "ORDER BY" in filter_expr:
            results = sorted(results, key=lambda x: x.get("view_count", 0), reverse=True)
        
        return results[:limit]


# Demo: StreamWars Leaderboard
amps = MockAMPS()

# Simulate collector updates
videos = [
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_500_000_000},
    {"video_id": "JGwWNGJdvx8", "title": "Shape of You", "view_count": 6_100_000_000},
    {"video_id": "9bZkp7q19f0", "title": "Gangnam Style", "view_count": 5_000_000_000},
    {"video_id": "OPf0YbXqDm0", "title": "Uptown Funk", "view_count": 4_800_000_000},
]

print("=== Publishing updates ===")
for video in videos:
    amps.publish(f"/videos/{video['video_id']}", video)

print("\n=== Querying SOW: Who's in the top 3? ===")
top_3 = amps.query_sow("/videos/", "ORDER BY /view_count DESC", limit=3)
for i, v in enumerate(top_3, 1):
    print(f"{i}. {v['title']}: {v['view_count']:,} views")

print("\n=== Now Gangnam Style gets a viral boost ===")
amps.publish("/videos/9bZkp7q19f0", {"video_id": "9bZkp7q19f0", "title": "Gangnam Style", "view_count": 9_000_000_000})

print("\n=== Query again - SOW is already updated! ===")
top_3 = amps.query_sow("/videos/", "ORDER BY /view_count DESC", limit=3)
for i, v in enumerate(top_3, 1):
    print(f"{i}. {v['title']}: {v['view_count']:,} views")
```

### StreamWars Use Cases for SOW

```python
# 1. Dashboard: Current leaderboard
leaderboard = amps.query_sow("/videos/+", order_by="/view_count DESC", limit=100)

# 2. Single video lookup (for prediction)
despacito = amps.query_sow("/videos/kJQP7kiw5Fk")

# 3. Videos approaching milestone (for early alerts)
approaching_10b = amps.query_sow(
    "/videos/+",
    filter="/view_count > 9500000000 AND /view_count < 10000000000"
)

# 4. All Taylor Swift videos
taylor_videos = amps.query_sow(
    "/videos/+",
    filter="/channel_title = 'Taylor Swift'"
)
```

---

## Section 2.5: AMPS Content Filtering

**Server-side filtering** - Don't waste bandwidth on data you don't want.

### The Problem Without Content Filtering

```python
# BAD: Receive ALL updates, filter locally
def on_message(video):
    # Waste bandwidth receiving millions of updates
    if video['view_count'] > 9_000_000_000:  # Filter locally
        alert_milestone(video)
```

### The AMPS Solution

```python
# GOOD: Only receive what you need
amps.subscribe(
    topic="/videos/+",
    filter="/view_count > 9000000000",  # AMPS filters ON THE SERVER
    callback=alert_milestone
)
# Only matching messages are sent over the network!
```

### Your Existing Code

From `streamwars/src/amps/client.py`:

```python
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

[RUN]
```python
# Simulating AMPS Content Filtering

class MockAMPSWithFilters:
    """Simulates AMPS with content filtering."""
    
    def __init__(self):
        self.sow = {}
        self.subscriptions = []  # (filter_fn, callback)
        
    def publish(self, topic: str, data: dict):
        """Publish and trigger filtered subscriptions."""
        key = data.get("video_id")
        self.sow[key] = data
        
        # Check all subscriptions
        for filter_fn, callback in self.subscriptions:
            if filter_fn(data):  # Server-side filter!
                callback(data)
    
    def subscribe(self, topic: str, filter_expr: str, callback):
        """Subscribe with content filter."""
        # Parse simple filter expressions for demo
        def make_filter(expr):
            if ">" in expr and "<" in expr:
                # /view_count > X AND /view_count < Y
                parts = expr.split(" AND ")
                lower = int(parts[0].split(">")[1].strip())
                upper = int(parts[1].split("<")[1].strip())
                return lambda d: lower < d.get("view_count", 0) < upper
            elif ">=" in expr:
                threshold = int(expr.split(">=")[1].strip())
                return lambda d: d.get("view_count", 0) >= threshold
            return lambda d: True
        
        self.subscriptions.append((make_filter(filter_expr), callback))
        print(f"Subscribed with filter: {filter_expr}")


# Demo: Milestone Detection
amps = MockAMPSWithFilters()

# Set up milestone alerts
MILESTONES = [5_000_000_000, 9_000_000_000, 10_000_000_000]

def on_approaching(data):
    print(f"  APPROACHING ALERT: {data['title']} at {data['view_count']:,} (nearing milestone!)")

def on_milestone_reached(data):
    print(f"  MILESTONE REACHED: {data['title']} hit {data['view_count']:,}!")

# Subscribe for approaching 9B (between 8.9B and 9B)
amps.subscribe(
    "/videos/+",
    "/view_count > 8900000000 AND /view_count < 9000000000",
    on_approaching
)

# Subscribe for reaching 9B
amps.subscribe(
    "/videos/+",
    "/view_count >= 9000000000",
    on_milestone_reached
)

print("\n=== Simulating view count updates ===")

updates = [
    {"video_id": "v1", "title": "Despacito", "view_count": 8_500_000_000},
    {"video_id": "v2", "title": "Shape of You", "view_count": 6_100_000_000},
    {"video_id": "v1", "title": "Despacito", "view_count": 8_920_000_000},  # Approaching!
    {"video_id": "v1", "title": "Despacito", "view_count": 8_980_000_000},  # Still approaching!
    {"video_id": "v1", "title": "Despacito", "view_count": 9_010_000_000},  # Crossed!
]

for update in updates:
    print(f"Update: {update['title']} = {update['view_count']:,}")
    amps.publish(f"/videos/{update['video_id']}", update)

print("\nNote: Only relevant updates triggered callbacks!")
print("AMPS does this filtering on the SERVER, saving bandwidth.")
```

### Real StreamWars Milestone Filters

```python
MILESTONES = [1_000_000_000, 5_000_000_000, 10_000_000_000]

for milestone in MILESTONES:
    # Approaching milestone (within 1%)
    amps.subscribe(
        topic="/videos/+",
        filter=f"/view_count > {milestone * 0.99} AND /view_count < {milestone}",
        callback=on_approaching_milestone
    )
    
    # Just crossed milestone (need to track previous count)
    amps.subscribe(
        topic="/videos/+",
        filter=f"/view_count >= {milestone} AND /previous_count < {milestone}",
        callback=on_milestone_reached
    )
```

This is why AMPS is perfect for StreamWars - you set up the filters once, and AMPS does all the work!

---

## Section 2.6: AMPS Transaction Log

**Full history for predictions**.

ZMQ + SOW give you:
- Real-time updates (ZMQ)
- Current state (SOW)

But StreamWars also needs:
- "What was the count 3 days ago?" (for prediction)
- "Show me the growth curve" (for visualization)
- "When did it cross 8B?" (for timing Shorts)

That's the **Transaction Log (TLog)**.

[RUN]
```python
# Simulating AMPS Transaction Log for predictions

from datetime import timedelta

class MockAMPSWithTLog:
    """Simulates AMPS with Transaction Log."""
    
    def __init__(self):
        self.sow = {}
        self.tlog = []  # Transaction log - full history
        
    def publish(self, topic: str, data: dict):
        """Publish updates SOW and appends to TLog."""
        key = data.get("video_id")
        timestamp = data.get("collected_at", datetime.utcnow().isoformat())
        
        # Update SOW (current state)
        self.sow[key] = data
        
        # Append to TLog (history)
        self.tlog.append({**data, "timestamp": timestamp})
    
    def query_tlog(self, video_id: str, start_time: str = None, end_time: str = None):
        """Query historical data."""
        return [e for e in self.tlog if e.get("video_id") == video_id]


# Demo: Predicting when Despacito hits 9B
amps = MockAMPSWithTLog()

# Simulate historical data (normally from YouTube API over time)
historical_data = [
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_100_000_000, "collected_at": "2024-01-01"},
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_200_000_000, "collected_at": "2024-01-08"},
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_300_000_000, "collected_at": "2024-01-15"},
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_400_000_000, "collected_at": "2024-01-22"},
    {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_500_000_000, "collected_at": "2024-01-29"},
]

print("=== Loading historical data into TLog ===")
for data in historical_data:
    amps.publish(f"/videos/{data['video_id']}", data)
    print(f"  {data['collected_at']}: {data['view_count']:,}")

# Query TLog for prediction
print("\n=== Querying TLog for prediction ===")
history = amps.query_tlog("kJQP7kiw5Fk")

# Calculate average weekly growth
growth_per_week = []
for i in range(1, len(history)):
    growth = history[i]["view_count"] - history[i-1]["view_count"]
    growth_per_week.append(growth)

avg_weekly_growth = sum(growth_per_week) / len(growth_per_week)
print(f"Average weekly growth: {avg_weekly_growth:,.0f} views")

# Predict when it hits 9B
current_views = history[-1]["view_count"]
target = 9_000_000_000
views_remaining = target - current_views
weeks_remaining = views_remaining / avg_weekly_growth

print(f"\nCurrent: {current_views:,}")
print(f"Target:  {target:,}")
print(f"Remaining: {views_remaining:,}")
print(f"\nPredicted time to 9B: {weeks_remaining:.1f} weeks")
print(f"Predicted date: {datetime.now() + timedelta(weeks=weeks_remaining):%Y-%m-%d}")

print("\n--- This is exactly what StreamWars does for milestone predictions! ---")
```

### Why TLog Matters for StreamWars

1. **Milestone Prediction**: Know WHEN to prepare your Short
2. **Viral Detection**: Spot unusual growth patterns
3. **Historical Analysis**: Which videos grow fastest?
4. **Audit Trail**: What happened and when?

```python
# StreamWars prediction query
history = amps.query_tlog(
    topic="/videos/kJQP7kiw5Fk",
    start_time="2024-01-01",
    end_time="2024-02-06"
)

# Calculate daily average
daily_views = calculate_daily_average(history)

# Predict milestone date
predicted_date = predict_milestone(current_views, target, daily_views)

print(f"Start preparing your Short now - milestone hits on {predicted_date}!")
```

---

## Section 2.7: Lead-in to Exercise 2

Now that you understand ZMQ patterns and AMPS features, it's time to build!

### What You've Learned

| Concept | What It Does | StreamWars Use |
|---------|--------------|----------------|
| ZMQ PUSH/PULL | Many-to-one messaging | Collectors -> Aggregator |
| ZMQ PUB/SUB | One-to-many messaging | Alerts -> Generators |
| AMPS SOW | Current state queries | "Who's #1 right now?" |
| AMPS Content Filter | Server-side filtering | Milestone detection |
| AMPS TLog | Historical data | Predict future milestones |

### Exercise 2: ZMQ Collector

**File**: `exercises/ex02_zmq_collector.py`

In this exercise, you'll:

1. Create an **aggregator** using ZMQ PULL
2. Create a **collector** using ZMQ PUSH  
3. Add a **second collector** - see how ZMQ handles it automatically!
4. Add a **PUB/SUB alert system** for "milestone" events

After completing Exercise 1 (raw sockets), this will feel like magic.

### How to Run

```bash
# Terminal 1: Start aggregator
python exercises/ex02_zmq_collector.py aggregator

# Terminal 2: Start first collector
python exercises/ex02_zmq_collector.py collector youtube

# Terminal 3: Start second collector  
python exercises/ex02_zmq_collector.py collector spotify

# Terminal 4: Start alert subscriber
python exercises/ex02_zmq_collector.py alerts
```

Watch the magic:
- Both collectors send to the same aggregator
- When view counts cross milestones, alerts fire
- The alert subscriber receives them

[RUN]
```python
# Quick preview of Exercise 2 structure

print("""
Exercise 2 Tasks:

1. run_aggregator(pull_port=5560, pub_port=5561)
   - Create PULL socket, bind to pull_port
   - Create PUB socket, bind to pub_port
   - Loop: recv from PULL, check milestones, pub alerts

2. run_collector(name, port=5560)
   - Create PUSH socket, connect to port
   - Loop: send video updates with simulated growth

3. run_alert_subscriber(port=5561)
   - Create SUB socket, connect to port
   - Subscribe to all messages
   - Loop: print alerts

Compare to Exercise 1 (raw sockets):
- No message framing needed
- No reconnection logic
- No thread locking
- ~50 lines becomes ~20 lines
""")
```

---

## Summary: The StreamWars Stack

```
+-------------------+------------------------------------------+
|      Layer        |              Technology                   |
+-------------------+------------------------------------------+
| Data Collection   | ZMQ PUSH/PULL (youtube.py -> aggregator) |
| State Management  | AMPS SOW (current leaderboard)           |
| Event Detection   | AMPS Content Filters (milestone alerts)  |
| Historical Data   | AMPS TLog (predictions)                  |
| Alert Distribution| ZMQ PUB/SUB (alerts -> generators)       |
+-------------------+------------------------------------------+
```

### Why This Combination?

- **ZMQ**: Fast, lightweight, great for connecting components
- **AMPS**: Adds state, queries, persistence, server-side filtering
- **Together**: A complete real-time data platform

### Next Steps

1. Complete **Exercise 2** (`exercises/ex02_zmq_collector.py`)
2. Move on to **Part 3: Building StreamWars** 
3. Connect the full pipeline: YouTube -> ZMQ -> AMPS -> Short Generator

---

## Quick Reference

### ZMQ Cheatsheet

```python
import zmq

# Create context (one per application)
ctx = zmq.Context()

# PUSH/PULL (many-to-one)
pusher = ctx.socket(zmq.PUSH)
pusher.connect("tcp://host:port")
pusher.send_json(data)

puller = ctx.socket(zmq.PULL)
puller.bind("tcp://*:port")
data = puller.recv_json()

# PUB/SUB (one-to-many)
pub = ctx.socket(zmq.PUB)
pub.bind("tcp://*:port")
pub.send_string(topic, zmq.SNDMORE)
pub.send_json(data)

sub = ctx.socket(zmq.SUB)
sub.connect("tcp://host:port")
sub.setsockopt_string(zmq.SUBSCRIBE, "topic")  # or "" for all
topic = sub.recv_string()
data = sub.recv_json()
```

### AMPS Cheatsheet

```python
from amps.client import AMPSClient

amps = AMPSClient(server_uri="tcp://127.0.0.1:9007")
amps.connect()

# Publish (updates SOW, writes to TLog)
amps.publish("/videos/abc123", video_data)

# Query current state
results = amps.query_sow("/videos/+", filter="/view_count > 1000000000")

# Subscribe with filter
amps.subscribe("/videos/+", callback, filter="/view_count > 9000000000")

# Get current state + subscribe (for late joiners)
amps.sow_and_subscribe("/videos/+", callback)

# Query history
history = amps.query_tlog("/videos/abc123", start_time="2024-01-01")
```
