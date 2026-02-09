---
title: "Part 3: Building StreamWars"
duration: "60 min"
---

# Part 3: Building StreamWars

This notebook ties everything together. We'll build the complete StreamWars pipeline:
- YouTube API -> ZMQ Collector -> Bridge -> AMPS -> Milestone Detector -> Alert -> Short Generator

## Learning Objectives

By the end of this notebook, you will:
- Understand the complete StreamWars architecture
- Connect ZMQ collectors to AMPS
- Implement milestone detection using AMPS content filtering
- Build the auto-Short generation trigger

## Prerequisites

- Completed Part 1 (Socket fundamentals)
- Completed Part 2 (ZMQ & AMPS patterns)
- Understanding of PUSH/PULL and PUB/SUB patterns
- Familiarity with AMPS SOW, content filtering, and transaction log

---

## 3.1: StreamWars Architecture

StreamWars is a "Bloomberg Terminal for Music Fans" - tracking YouTube view counts in real-time and auto-generating viral Shorts when milestones hit.

### The Complete System

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                           STREAMWARS ARCHITECTURE                                    │
├─────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                      │
│   DATA COLLECTION (ZMQ)                      STATE & EVENTS (AMPS)                  │
│                                                                                      │
│   ┌──────────────┐                                                                   │
│   │   YouTube    │                                                                   │
│   │  Collector   │──┐                                                                │
│   │  (PUSH)      │  │                                                                │
│   └──────────────┘  │                                                                │
│                     │     ┌─────────────┐     ┌───────────────────────────────────┐ │
│   ┌──────────────┐  ├────►│  Aggregator │────►│              AMPS                 │ │
│   │   Spotify    │  │     │   Bridge    │     │                                   │ │
│   │  Collector   │──┤     │   (PULL)    │     │  ┌─────────┐    ┌─────────────┐  │ │
│   │  (PUSH)      │  │     └─────────────┘     │  │   SOW   │    │  Content    │  │ │
│   └──────────────┘  │                         │  │(current │    │  Filters    │  │ │
│                     │                         │  │ state)  │    │ (triggers)  │  │ │
│   ┌──────────────┐  │                         │  └─────────┘    └──────┬──────┘  │ │
│   │    Apple     │──┘                         │                        │         │ │
│   │  Collector   │                            │  ┌─────────┐           │         │ │
│   │  (PUSH)      │                            │  │  TLog   │           │         │ │
│   └──────────────┘                            │  │(history)│           │         │ │
│                                               │  └─────────┘           │         │ │
│                                               └────────────────────────┼─────────┘ │
│                                                                        │           │
│   ALERTS & CONTENT GENERATION (ZMQ PUB/SUB)                           │           │
│                                                                        │           │
│   ┌──────────────┐◄───────────────────────────────────────────────────┘           │
│   │  Milestone   │                                                                 │
│   │  Detector    │                                                                 │
│   │  (AMPS SUB)  │                                                                 │
│   └──────┬───────┘                                                                 │
│          │                                                                          │
│          │ ZMQ PUB: "Despacito hit 9B!"                                            │
│          │                                                                          │
│   ┌──────▼───────┐    ┌──────────────┐    ┌──────────────┐                         │
│   │    Short     │    │   Twitter    │    │   Discord    │                         │
│   │  Generator   │    │     Bot      │    │  Notifier    │                         │
│   │  (ZMQ SUB)   │    │  (ZMQ SUB)   │    │  (ZMQ SUB)   │                         │
│   └──────────────┘    └──────────────┘    └──────────────┘                         │
│                                                                                      │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### Data Flow Explained

1. **Collection Layer (ZMQ PUSH/PULL)**
   - Multiple collectors fetch data from different APIs
   - Each collector uses ZMQ PUSH to send updates
   - Bridge uses ZMQ PULL to aggregate all updates
   - Load balancing is automatic if we scale horizontally

2. **State Layer (AMPS)**
   - Bridge publishes updates to AMPS topics
   - **SOW** maintains current state ("What's #1 right now?")
   - **TLog** stores history ("What was the count 3 days ago?")
   - **Content Filters** trigger events ("Alert when count > 9B")

3. **Alert Layer (AMPS + ZMQ PUB/SUB)**
   - Milestone Detector subscribes to AMPS with filters
   - When milestone detected, publishes via ZMQ PUB
   - Multiple subscribers can react (Short Generator, Twitter Bot, etc.)

### Why This Architecture?

| Requirement | Solution | Why? |
|-------------|----------|------|
| Collect from multiple APIs | ZMQ PUSH/PULL | Parallel collectors, single aggregation point, automatic load balancing |
| "What's #1 right now?" | AMPS SOW | Instant query, no scanning |
| "Predict when Taylor hits 100B" | AMPS TLog | Full historical data for analysis |
| "Alert when video crosses 5B" | AMPS Content Filter | Server-side triggers, no polling |
| Multiple alert consumers | ZMQ PUB/SUB | Fan-out to all subscribers |
| First to post = more views | Low latency throughout | ZMQ + AMPS are both blazing fast |

[RUN]
```python
# Let's verify our environment is ready
import zmq
import json
import time
import random
import threading
from datetime import datetime, timedelta
from typing import Dict, Any, Callable, Optional
from dataclasses import dataclass, field

print(f"ZMQ version: {zmq.zmq_version()}")
print(f"PyZMQ version: {zmq.pyzmq_version()}")
print("Environment ready for StreamWars!")
```

---

## 3.2: The ZMQ -> AMPS Bridge

The Bridge is the critical integration point between ZMQ collectors and AMPS state management.

```
┌──────────────────────────────────────────────────────────────────────┐
│                           THE BRIDGE                                  │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│   ZMQ PULL                Process                 AMPS PUBLISH       │
│   (from collectors)      & Enrich                (to state/history)  │
│                                                                       │
│   ┌─────────────┐     ┌─────────────┐         ┌─────────────┐        │
│   │  Receive    │────►│  Validate   │────────►│  Publish    │        │
│   │  JSON       │     │  & Enrich   │         │  to AMPS    │        │
│   └─────────────┘     └──────┬──────┘         └─────────────┘        │
│                              │                                        │
│                              │ Check Milestone                        │
│                              ▼                                        │
│                       ┌─────────────┐         ┌─────────────┐        │
│                       │  Milestone  │────────►│  ZMQ PUB    │        │
│                       │  Detection  │         │  Alert      │        │
│                       └─────────────┘         └─────────────┘        │
│                                                                       │
└──────────────────────────────────────────────────────────────────────┘
```

### Why a Separate Bridge?

1. **Separation of concerns**: Collectors focus on APIs, Bridge handles integration
2. **Central processing**: Validation, enrichment, milestone detection in one place
3. **Flexibility**: Easy to add new collectors or change AMPS schema
4. **Testability**: Can mock either side independently

### Mock AMPS Client

For this notebook, we'll use a mock AMPS client that simulates the real functionality.
In production, you'd use the actual AMPS Python client.

[RUN]
```python
@dataclass
class MockMessage:
    """Simulates an AMPS message."""
    topic: str
    data: Dict[str, Any]
    timestamp: datetime = field(default_factory=datetime.utcnow)
    
    def get_data(self) -> Dict[str, Any]:
        return self.data
    
    def get_topic(self) -> str:
        return self.topic


class MockAMPSClient:
    """
    Mock AMPS client for demonstration.
    
    Simulates:
    - SOW (State of World) - current state storage
    - Transaction Log - historical data
    - Content filtering - server-side subscriptions
    - Publish/Subscribe - real-time updates
    """
    
    def __init__(self, server_uri: str = "tcp://127.0.0.1:9007"):
        self.server_uri = server_uri
        self.connected = False
        
        # SOW: Current state indexed by topic
        self.sow: Dict[str, Dict[str, Any]] = {}
        
        # TLog: Historical records
        self.tlog: list[MockMessage] = []
        
        # Subscriptions: (filter_fn, callback) pairs
        self.subscriptions: list[tuple[Callable, Callable]] = []
        
        # Thread safety
        self._lock = threading.Lock()
        
    def connect(self):
        """Connect to AMPS server."""
        self.connected = True
        print(f"[MockAMPS] Connected to {self.server_uri}")
        
    def disconnect(self):
        """Disconnect from AMPS server."""
        self.connected = False
        print("[MockAMPS] Disconnected")
        
    def publish(self, topic: str, data: Dict[str, Any]):
        """
        Publish a message to AMPS.
        
        This updates:
        - SOW (State of World) - current state
        - TLog (Transaction Log) - historical record
        - Triggers any matching subscriptions
        """
        if not self.connected:
            raise RuntimeError("Not connected to AMPS")
            
        with self._lock:
            # Create message
            msg = MockMessage(topic=topic, data=data)
            
            # Update SOW (replaces previous state for this topic)
            self.sow[topic] = data
            
            # Append to TLog (historical record)
            self.tlog.append(msg)
            
            # Check subscriptions
            for filter_fn, callback in self.subscriptions:
                try:
                    if filter_fn(data):
                        callback(msg)
                except Exception as e:
                    print(f"[MockAMPS] Subscription error: {e}")
                    
    def subscribe(
        self, 
        topic: str, 
        callback: Callable,
        filter_expr: Optional[str] = None
    ):
        """
        Subscribe to a topic with optional content filter.
        
        In real AMPS, filter_expr uses AMPS query language.
        Here we'll parse simple expressions like:
        - "/view_count > 9000000000"
        - "/view_count >= 5000000000 AND /view_count < 5100000000"
        """
        filter_fn = self._parse_filter(filter_expr) if filter_expr else lambda x: True
        self.subscriptions.append((filter_fn, callback))
        print(f"[MockAMPS] Subscribed to {topic}" + (f" with filter: {filter_expr}" if filter_expr else ""))
        
    def _parse_filter(self, expr: str) -> Callable[[Dict], bool]:
        """
        Parse a simple AMPS-style filter expression.
        
        This is a simplified parser for demonstration.
        Real AMPS supports much richer expressions.
        """
        def filter_fn(data: Dict) -> bool:
            try:
                # Handle AND conditions
                if " AND " in expr:
                    parts = expr.split(" AND ")
                    return all(self._eval_condition(p.strip(), data) for p in parts)
                else:
                    return self._eval_condition(expr, data)
            except Exception:
                return False
        return filter_fn
    
    def _eval_condition(self, cond: str, data: Dict) -> bool:
        """Evaluate a single condition like '/view_count > 9000000000'."""
        import re
        
        # Parse: /field_name operator value
        match = re.match(r"/(\w+)\s*(>=|<=|>|<|=)\s*(\d+)", cond)
        if not match:
            return False
            
        field, op, value = match.groups()
        value = int(value)
        field_value = data.get(field, 0)
        
        if op == ">":
            return field_value > value
        elif op == ">=":
            return field_value >= value
        elif op == "<":
            return field_value < value
        elif op == "<=":
            return field_value <= value
        elif op == "=":
            return field_value == value
        return False
    
    def query_sow(
        self, 
        topic_pattern: str,
        filter_expr: Optional[str] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None
    ) -> list[Dict[str, Any]]:
        """
        Query current state (SOW).
        
        Args:
            topic_pattern: Topic pattern (+ is wildcard)
            filter_expr: Optional filter expression
            order_by: Optional field to sort by (e.g., "/view_count DESC")
            limit: Optional maximum results
            
        Returns:
            List of matching records
        """
        results = []
        
        # Convert pattern to regex
        import re
        regex = topic_pattern.replace("+", "[^/]+")
        pattern = re.compile(f"^{regex}$")
        
        # Find matching topics
        for topic, data in self.sow.items():
            if pattern.match(topic):
                if filter_expr:
                    filter_fn = self._parse_filter(filter_expr)
                    if not filter_fn(data):
                        continue
                results.append(data)
        
        # Sort if requested
        if order_by:
            desc = "DESC" in order_by
            field = order_by.replace("/", "").replace(" DESC", "").replace(" ASC", "").strip()
            results.sort(key=lambda x: x.get(field, 0), reverse=desc)
            
        # Limit if requested
        if limit:
            results = results[:limit]
            
        return results
    
    def query_tlog(
        self,
        topic_pattern: str,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None
    ) -> list[Dict[str, Any]]:
        """
        Query historical data (Transaction Log).
        
        Returns all historical records matching the pattern and time range.
        """
        import re
        regex = topic_pattern.replace("+", "[^/]+")
        pattern = re.compile(f"^{regex}$")
        
        results = []
        for msg in self.tlog:
            if not pattern.match(msg.topic):
                continue
            if start_time and msg.timestamp < start_time:
                continue
            if end_time and msg.timestamp > end_time:
                continue
            results.append({
                "topic": msg.topic,
                "timestamp": msg.timestamp.isoformat(),
                **msg.data
            })
            
        return results


# Test the mock AMPS client
print("Testing MockAMPSClient...")
amps = MockAMPSClient()
amps.connect()

# Publish some test data
amps.publish("/videos/abc123", {"video_id": "abc123", "title": "Test Video", "view_count": 1000000})
amps.publish("/videos/def456", {"video_id": "def456", "title": "Another Video", "view_count": 5000000})

# Query SOW
results = amps.query_sow("/videos/+", order_by="/view_count DESC")
print(f"\nSOW Query Results:")
for r in results:
    print(f"  {r['title']}: {r['view_count']:,} views")

print("\nMockAMPSClient working correctly!")
```

### The StreamWars Bridge Implementation

Now let's build the complete bridge that connects ZMQ collectors to AMPS:

[RUN]
```python
class StreamWarsBridge:
    """
    Connects ZMQ collectors to AMPS state management.
    
    Data Flow:
        ZMQ PULL ──► Process ──► AMPS Publish
                        │
                        └──► Check Milestone ──► ZMQ PUB Alert
    """
    
    def __init__(
        self, 
        zmq_pull_port: int = 5560,
        zmq_pub_port: int = 5561,
        amps_client: Optional[MockAMPSClient] = None
    ):
        # ZMQ Context (shared across sockets)
        self.zmq_context = zmq.Context()
        
        # PULL socket: Receives from all collectors
        self.puller = self.zmq_context.socket(zmq.PULL)
        self.puller.bind(f"tcp://*:{zmq_pull_port}")
        print(f"[Bridge] PULL socket bound to port {zmq_pull_port}")
        
        # PUB socket: Broadcasts alerts to subscribers
        self.alerter = self.zmq_context.socket(zmq.PUB)
        self.alerter.bind(f"tcp://*:{zmq_pub_port}")
        print(f"[Bridge] PUB socket bound to port {zmq_pub_port}")
        
        # AMPS client for state management
        self.amps = amps_client or MockAMPSClient()
        if not self.amps.connected:
            self.amps.connect()
            
        # Milestone configuration
        self.milestones = [
            100_000_000,      # 100M
            500_000_000,      # 500M
            1_000_000_000,    # 1B
            2_000_000_000,    # 2B
            5_000_000_000,    # 5B
            10_000_000_000,   # 10B
        ]
        
        # Track previous counts for milestone detection
        self.previous_counts: Dict[str, int] = {}
        
        # Statistics
        self.stats = {
            "messages_received": 0,
            "messages_published": 0,
            "milestones_detected": 0,
        }
        
        # Control flag
        self.running = False
        
    def process_update(self, update: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Process a single update from a collector.
        
        1. Validate the update
        2. Enrich with metadata
        3. Determine AMPS topic
        4. Check for milestones
        5. Publish to AMPS
        
        Returns:
            Milestone alert dict if milestone crossed, else None
        """
        self.stats["messages_received"] += 1
        
        # 1. Validate
        update_type = update.get("type", "unknown")
        if update_type not in ["video", "channel", "playlist"]:
            print(f"[Bridge] Warning: Unknown update type '{update_type}'")
            
        # 2. Enrich with metadata
        update["bridge_processed_at"] = datetime.utcnow().isoformat()
        update.setdefault("collected_at", datetime.utcnow().isoformat())
        
        # 3. Determine AMPS topic
        if update_type == "video":
            topic = f"/videos/{update.get('video_id', 'unknown')}"
            key = update.get("video_id")
            count_field = "view_count"
        elif update_type == "channel":
            topic = f"/channels/{update.get('channel_id', 'unknown')}"
            key = update.get("channel_id")
            count_field = "total_views"
        else:
            topic = f"/updates/{update.get('id', 'unknown')}"
            key = update.get("id")
            count_field = "view_count"
            
        # 4. Check for milestone BEFORE publishing (need previous count)
        alert = None
        if key:
            current_count = update.get(count_field, 0)
            previous_count = self.previous_counts.get(key, 0)
            
            # Store previous_count in update for AMPS filter comparisons
            update["previous_count"] = previous_count
            
            # Check each milestone
            for milestone in self.milestones:
                if previous_count < milestone <= current_count:
                    # MILESTONE CROSSED!
                    alert = {
                        "type": "milestone_reached",
                        "entity_type": update_type,
                        "entity_id": key,
                        "title": update.get("title") or update.get("channel_title", "Unknown"),
                        "milestone": milestone,
                        "milestone_formatted": self._format_number(milestone),
                        "previous_count": previous_count,
                        "current_count": current_count,
                        "timestamp": datetime.utcnow().isoformat(),
                        "collected_at": update.get("collected_at"),
                    }
                    self.stats["milestones_detected"] += 1
                    break  # Only report first milestone crossed
                    
            # Update previous count tracker
            self.previous_counts[key] = current_count
            
        # 5. Publish to AMPS
        self.amps.publish(topic, update)
        self.stats["messages_published"] += 1
        
        return alert
    
    def _format_number(self, n: int) -> str:
        """Format large numbers for display (1000000000 -> '1B')."""
        if n >= 1_000_000_000:
            return f"{n / 1_000_000_000:.0f}B"
        elif n >= 1_000_000:
            return f"{n / 1_000_000:.0f}M"
        elif n >= 1_000:
            return f"{n / 1_000:.0f}K"
        return str(n)
    
    def run(self, max_messages: Optional[int] = None):
        """
        Main loop: receive from ZMQ, publish to AMPS, check milestones.
        
        Args:
            max_messages: Stop after this many messages (None = run forever)
        """
        print("[Bridge] StreamWars Bridge running...")
        self.running = True
        count = 0
        
        while self.running:
            try:
                # Receive from any collector (with timeout for graceful shutdown)
                if self.puller.poll(1000):  # 1 second timeout
                    update = self.puller.recv_json()
                    
                    # Process the update
                    alert = self.process_update(update)
                    
                    # If milestone detected, publish alert
                    if alert:
                        print(f"[Bridge] MILESTONE: {alert['title']} hit {alert['milestone_formatted']}!")
                        self.alerter.send_json(alert)
                        
                    count += 1
                    if max_messages and count >= max_messages:
                        print(f"[Bridge] Reached max messages ({max_messages}), stopping...")
                        break
                        
            except KeyboardInterrupt:
                print("[Bridge] Interrupted, shutting down...")
                break
            except Exception as e:
                print(f"[Bridge] Error: {e}")
                
        self.running = False
        print(f"[Bridge] Stopped. Stats: {self.stats}")
        
    def stop(self):
        """Signal the bridge to stop."""
        self.running = False
        
    def cleanup(self):
        """Clean up ZMQ resources."""
        self.puller.close()
        self.alerter.close()
        self.zmq_context.term()
        print("[Bridge] Cleaned up")


print("StreamWarsBridge class defined!")
print("\nKey methods:")
print("  - process_update(update): Validate, enrich, check milestones, publish to AMPS")
print("  - run(max_messages): Main loop receiving from collectors")
print("  - stop(): Signal graceful shutdown")
```

### Testing the Bridge

Let's test the bridge with simulated collector data:

[RUN]
```python
def simulate_collector(port: int = 5560, num_updates: int = 5):
    """
    Simulate a YouTube collector sending updates.
    
    This runs in a separate thread to test the bridge.
    """
    context = zmq.Context()
    socket = context.socket(zmq.PUSH)
    socket.connect(f"tcp://127.0.0.1:{port}")
    
    # Give socket time to connect
    time.sleep(0.5)
    
    videos = [
        {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_450_000_000},
        {"video_id": "9bZkp7q19f0", "title": "Gangnam Style", "view_count": 4_980_000_000},
        {"video_id": "RgKAFK5djSk", "title": "See You Again", "view_count": 5_800_000_000},
    ]
    
    print("[Collector] Starting to send updates...")
    
    for i in range(num_updates):
        for video in videos:
            # Simulate view count increase
            video["view_count"] += random.randint(1_000_000, 50_000_000)
            
            update = {
                "type": "video",
                "video_id": video["video_id"],
                "title": video["title"],
                "view_count": video["view_count"],
                "collected_at": datetime.utcnow().isoformat(),
                "collector": "youtube_sim",
            }
            
            socket.send_json(update)
            print(f"[Collector] Sent: {video['title']} = {video['view_count']:,}")
            
        time.sleep(0.1)  # Small delay between batches
        
    socket.close()
    context.term()
    print("[Collector] Done")


# Run a quick test
print("Testing Bridge with simulated collector...\n")

# Create bridge with fresh AMPS client
test_amps = MockAMPSClient()
test_amps.connect()

# Use unique ports to avoid conflicts
test_bridge = StreamWarsBridge(
    zmq_pull_port=5570,
    zmq_pub_port=5571,
    amps_client=test_amps
)

# Start collector in background thread
collector_thread = threading.Thread(
    target=simulate_collector,
    args=(5570, 3)  # port, num_updates
)
collector_thread.start()

# Run bridge for limited messages
test_bridge.run(max_messages=9)  # 3 videos * 3 updates

# Wait for collector to finish
collector_thread.join()

# Check AMPS state
print("\n" + "="*50)
print("AMPS State of World (Current Leaderboard):")
print("="*50)
leaderboard = test_amps.query_sow("/videos/+", order_by="/view_count DESC")
for i, video in enumerate(leaderboard, 1):
    print(f"  #{i}: {video['title']} - {video['view_count']:,} views")

# Cleanup
test_bridge.cleanup()
```

---

## 3.3: Milestone Detection with AMPS

While the Bridge does basic milestone detection, AMPS can do much more sophisticated detection using **content filtering**.

### The Power of AMPS Content Filtering

Instead of checking every update in our code, we tell AMPS: *"Notify me only when these conditions are met."*

```
┌─────────────────────────────────────────────────────────────────┐
│                AMPS CONTENT FILTERING                            │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│   Without AMPS Filtering:                                        │
│   ┌──────────┐  every     ┌──────────┐  check    ┌──────────┐  │
│   │ Collector │──update──►│  Bridge  │──every───►│ Detector │  │
│   └──────────┘            └──────────┘  update   └──────────┘  │
│                                         (wasteful!)             │
│                                                                  │
│   With AMPS Filtering:                                           │
│   ┌──────────┐            ┌──────────┐  only     ┌──────────┐  │
│   │ Collector │──update──►│   AMPS   │──matches─►│ Detector │  │
│   └──────────┘            │  Filter  │           └──────────┘  │
│                           └──────────┘                          │
│                           /view_count > 9B                      │
│                           (efficient!)                          │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

[RUN]
```python
class MilestoneDetector:
    """
    Uses AMPS content filtering to detect milestones.
    
    Instead of checking every update, AMPS notifies us
    only when conditions are met. This is:
    - More efficient (server-side filtering)
    - Scalable (AMPS handles millions of messages)
    - Real-time (sub-millisecond notification)
    """
    
    def __init__(
        self, 
        amps_client: MockAMPSClient,
        alert_callback: Optional[Callable] = None
    ):
        self.amps = amps_client
        self.alert_callback = alert_callback or self._default_alert_handler
        
        # Milestones to track
        self.milestones = [
            100_000_000,      # 100M
            500_000_000,      # 500M
            1_000_000_000,    # 1B
            2_000_000_000,    # 2B
            5_000_000_000,    # 5B
            10_000_000_000,   # 10B
        ]
        
        # Detected milestones (avoid duplicate alerts)
        self.detected: set[tuple[str, int]] = set()
        
    def _default_alert_handler(self, alert: Dict[str, Any]):
        """Default handler - just print the alert."""
        milestone_str = self._format_number(alert["milestone"])
        print(f"\n{'='*60}")
        print(f"MILESTONE ALERT: {alert['title']}")
        print(f"{'='*60}")
        print(f"  Just crossed: {milestone_str} views!")
        print(f"  Current count: {alert['current_count']:,}")
        print(f"  Entity ID: {alert['entity_id']}")
        print(f"  Detected at: {alert['detected_at']}")
        print(f"{'='*60}\n")
        
    def _format_number(self, n: int) -> str:
        """Format large numbers for display."""
        if n >= 1_000_000_000:
            return f"{n / 1_000_000_000:.0f}B"
        elif n >= 1_000_000:
            return f"{n / 1_000_000:.0f}M"
        elif n >= 1_000:
            return f"{n / 1_000:.0f}K"
        return str(n)
        
    def setup_subscriptions(self):
        """
        Subscribe to milestone events using AMPS filters.
        
        We set up two types of subscriptions:
        1. Approaching milestone (within 1%) - for prediction/preparation
        2. Crossed milestone - for immediate alert
        """
        print("[Detector] Setting up AMPS subscriptions...")
        
        for milestone in self.milestones:
            # 1. Approaching milestone (within 1%)
            approach_threshold = int(milestone * 0.99)
            approach_filter = f"/view_count >= {approach_threshold} AND /view_count < {milestone}"
            
            self.amps.subscribe(
                topic="/videos/+",
                filter_expr=approach_filter,
                callback=lambda msg, m=milestone: self._on_approaching(msg, m)
            )
            
            # 2. Just crossed milestone
            # This uses previous_count which the Bridge adds to each update
            crossed_filter = f"/view_count >= {milestone} AND /previous_count < {milestone}"
            
            self.amps.subscribe(
                topic="/videos/+",
                filter_expr=crossed_filter,
                callback=lambda msg, m=milestone: self._on_crossed(msg, m)
            )
            
        print(f"[Detector] Set up {len(self.milestones) * 2} subscriptions")
        
    def _on_approaching(self, message: MockMessage, milestone: int):
        """Called when video is approaching a milestone."""
        data = message.get_data()
        video_id = data.get("video_id", "unknown")
        current = data.get("view_count", 0)
        remaining = milestone - current
        
        # Avoid duplicate alerts
        key = (video_id, milestone, "approaching")
        if key in self.detected:
            return
            
        print(f"[Detector] Approaching {self._format_number(milestone)}: "
              f"{data.get('title', 'Unknown')} ({remaining:,} remaining)")
        
    def _on_crossed(self, message: MockMessage, milestone: int):
        """Called when video crosses a milestone."""
        data = message.get_data()
        video_id = data.get("video_id", "unknown")
        
        # Avoid duplicate alerts
        key = (video_id, milestone)
        if key in self.detected:
            return
        self.detected.add(key)
        
        # Create alert
        alert = {
            "type": "milestone_crossed",
            "entity_id": video_id,
            "title": data.get("title", "Unknown"),
            "milestone": milestone,
            "current_count": data.get("view_count", 0),
            "previous_count": data.get("previous_count", 0),
            "detected_at": datetime.utcnow().isoformat(),
        }
        
        # Call alert handler
        self.alert_callback(alert)
        
    def predict_milestone(
        self, 
        video_id: str, 
        target_milestone: int
    ) -> Optional[datetime]:
        """
        Predict when a video will hit a milestone.
        
        Uses AMPS Transaction Log to:
        1. Get historical view counts
        2. Calculate average daily growth
        3. Project when target will be reached
        """
        # Query historical data (last 30 days in production)
        history = self.amps.query_tlog(f"/videos/{video_id}")
        
        if len(history) < 2:
            print(f"[Detector] Not enough history for prediction")
            return None
            
        # Get current and first historical count
        current = history[-1].get("view_count", 0)
        first = history[0].get("view_count", 0)
        
        if current >= target_milestone:
            print(f"[Detector] Already past milestone!")
            return None
            
        # Calculate growth
        total_growth = current - first
        num_samples = len(history)
        
        if total_growth <= 0:
            print(f"[Detector] No growth detected")
            return None
            
        # Simple linear projection
        remaining = target_milestone - current
        growth_per_sample = total_growth / (num_samples - 1)
        samples_needed = remaining / growth_per_sample
        
        # Assuming ~1 sample per second in our simulation
        # In production, you'd use actual timestamps
        predicted_time = datetime.utcnow() + timedelta(seconds=samples_needed)
        
        return predicted_time


print("MilestoneDetector class defined!")
print("\nKey features:")
print("  - AMPS content filtering for efficient detection")
print("  - Approaching milestone alerts (preparation)")
print("  - Crossed milestone alerts (immediate action)")
print("  - Milestone prediction using Transaction Log")
```

### Testing Milestone Detection

Let's test the milestone detection with simulated data approaching a milestone:

[RUN]
```python
# Create fresh AMPS client
detection_amps = MockAMPSClient()
detection_amps.connect()

# Track alerts for verification
detected_alerts = []

def capture_alert(alert):
    """Capture alert for testing."""
    detected_alerts.append(alert)
    milestone_str = f"{alert['milestone'] / 1_000_000_000:.0f}B" if alert['milestone'] >= 1_000_000_000 else f"{alert['milestone'] / 1_000_000:.0f}M"
    print(f"\n*** ALERT: {alert['title']} hit {milestone_str}! ***")
    print(f"    Current: {alert['current_count']:,} views")

# Create detector
detector = MilestoneDetector(
    amps_client=detection_amps,
    alert_callback=capture_alert
)
detector.setup_subscriptions()

# Simulate a video approaching and crossing 5B views
print("\n" + "="*60)
print("Simulating Gangnam Style approaching 5B views...")
print("="*60)

video = {
    "type": "video",
    "video_id": "9bZkp7q19f0",
    "title": "Gangnam Style",
    "view_count": 4_900_000_000,  # Start at 4.9B
}

# Publish updates with increasing view count
previous_count = 0
for i in range(15):
    # Add previous_count for milestone detection
    video["previous_count"] = previous_count
    video["collected_at"] = datetime.utcnow().isoformat()
    
    # Publish to AMPS
    detection_amps.publish(f"/videos/{video['video_id']}", video.copy())
    
    print(f"  Update {i+1}: {video['view_count']:,} views")
    
    # Track for next iteration
    previous_count = video["view_count"]
    
    # Increase view count
    video["view_count"] += random.randint(10_000_000, 50_000_000)
    
    time.sleep(0.1)

print(f"\nTotal alerts detected: {len(detected_alerts)}")
```

### Complete Data Flow Demo

Let's see the complete data flow from collector to milestone alert:

[RUN]
```python
print("\n" + "="*70)
print("COMPLETE DATA FLOW DEMONSTRATION")
print("YouTube API -> ZMQ Collector -> Bridge -> AMPS -> Milestone Detector")
print("="*70 + "\n")

# 1. Create AMPS instance (shared across components)
demo_amps = MockAMPSClient()
demo_amps.connect()

# 2. Create Milestone Detector with AMPS subscriptions
demo_alerts = []
def demo_alert_handler(alert):
    demo_alerts.append(alert)
    print(f"\n{'*'*60}")
    print(f"MILESTONE: {alert['title']} crossed {alert['milestone']:,}!")
    print(f"{'*'*60}\n")

demo_detector = MilestoneDetector(
    amps_client=demo_amps,
    alert_callback=demo_alert_handler
)
demo_detector.setup_subscriptions()

# 3. Create Bridge (connects ZMQ to AMPS)
demo_bridge = StreamWarsBridge(
    zmq_pull_port=5580,
    zmq_pub_port=5581,
    amps_client=demo_amps
)

# 4. Simulate collector sending data
def demo_collector():
    context = zmq.Context()
    socket = context.socket(zmq.PUSH)
    socket.connect("tcp://127.0.0.1:5580")
    time.sleep(0.5)  # Let socket connect
    
    # Video approaching 1B milestone
    video = {
        "type": "video",
        "video_id": "dQw4w9WgXcQ",
        "title": "Never Gonna Give You Up",
        "view_count": 980_000_000,  # Start near 1B
    }
    
    print("[Collector] Simulating YouTube API data collection...\n")
    
    for i in range(8):
        video["view_count"] += random.randint(5_000_000, 15_000_000)
        video["collected_at"] = datetime.utcnow().isoformat()
        
        socket.send_json(video.copy())
        print(f"[Collector] Sent: {video['title']} = {video['view_count']:,}")
        time.sleep(0.2)
    
    socket.close()
    context.term()
    print("\n[Collector] Finished collecting")

# 5. Run everything
collector_thread = threading.Thread(target=demo_collector)
collector_thread.start()

# Run bridge for limited messages
demo_bridge.run(max_messages=8)

collector_thread.join()

# 6. Show final state
print("\n" + "="*60)
print("FINAL AMPS STATE (State of World)")
print("="*60)
final_state = demo_amps.query_sow("/videos/+", order_by="/view_count DESC")
for v in final_state:
    print(f"  {v['title']}: {v['view_count']:,} views")

print(f"\nTotal milestones detected: {len(demo_alerts)}")
print(f"Bridge stats: {demo_bridge.stats}")

# Cleanup
demo_bridge.cleanup()
```

---

## 3.4: Lead-in to Exercise 3

You now understand the complete StreamWars architecture:

1. **Collection** - ZMQ PUSH/PULL for parallel data collection
2. **Bridge** - Aggregates data, publishes to AMPS, detects milestones
3. **AMPS** - Maintains current state (SOW), history (TLog), triggers (Filters)
4. **Detection** - AMPS content filtering for efficient milestone detection
5. **Alerts** - ZMQ PUB/SUB for fan-out to multiple consumers

### Exercise 3: Complete Pipeline

In Exercise 3 (`exercises/ex03_complete_pipeline.py`), you'll build the complete pipeline with:

- **Collector** (ZMQ PUSH) - Simulates YouTube API
- **Bridge** (ZMQ PULL -> AMPS) - Aggregates and stores
- **Detector** (AMPS Subscribe) - Watches for milestones
- **Generator** (ZMQ SUB) - Creates Shorts when milestones hit

Run all 4 components in separate terminals and watch data flow through the system!

[RUN]
```python
# Preview of Exercise 3 structure
exercise_3_preview = '''
EXERCISE 3: COMPLETE STREAMWARS PIPELINE
=========================================

Run in 4 separate terminals:

Terminal 1 - Bridge (must start first):
  $ python exercises/ex03_complete_pipeline.py bridge
  
Terminal 2 - Collector:
  $ python exercises/ex03_complete_pipeline.py collector youtube
  
Terminal 3 - Short Generator:
  $ python exercises/ex03_complete_pipeline.py generator
  
Terminal 4 - Dashboard:
  $ python exercises/ex03_complete_pipeline.py dashboard

Watch the data flow:
  Collector -> Bridge -> AMPS -> Dashboard (live leaderboard)
       |
  Milestone Alert -> Generator (creates Short)
'''

print(exercise_3_preview)
```

### The Short Generator

When a milestone is detected, the Short Generator receives an alert and creates viral content.

Here's a preview of what the generator does:

[RUN]
```python
class ShortGenerator:
    """
    Generates viral Shorts when milestones are reached.
    
    Subscribes to milestone alerts via ZMQ SUB and:
    1. Creates attention-grabbing title
    2. Generates thumbnail (placeholder)
    3. Prepares video script
    4. Queues for upload
    """
    
    def __init__(self, alert_port: int = 5561):
        self.context = zmq.Context()
        self.subscriber = self.context.socket(zmq.SUB)
        self.subscriber.connect(f"tcp://127.0.0.1:{alert_port}")
        self.subscriber.setsockopt_string(zmq.SUBSCRIBE, "")  # Subscribe to all
        
        self.shorts_created = 0
        
    def generate_title(self, alert: Dict[str, Any]) -> str:
        """Generate a viral title for the Short."""
        milestone = alert["milestone"]
        title = alert["title"]
        
        # Format milestone
        if milestone >= 1_000_000_000:
            ms_str = f"{milestone // 1_000_000_000}B"
        else:
            ms_str = f"{milestone // 1_000_000}M"
            
        templates = [
            f"{title} just hit {ms_str} views! Here's why...",
            f"BREAKING: {title} crosses {ms_str} milestone!",
            f"The moment {title} reached {ms_str} views",
            f"{ms_str} views! {title} is UNSTOPPABLE",
        ]
        
        return random.choice(templates)
    
    def generate_script(self, alert: Dict[str, Any]) -> str:
        """Generate a script for the Short."""
        milestone = alert["milestone"]
        title = alert["title"]
        
        if milestone >= 1_000_000_000:
            ms_str = f"{milestone // 1_000_000_000} billion"
        else:
            ms_str = f"{milestone // 1_000_000} million"
            
        script = f"""
[HOOK - 0:00-0:03]
"{title}" just hit {ms_str} views!

[CONTEXT - 0:03-0:15]
This makes it one of the most-viewed videos on YouTube.
Let's look at the incredible journey to {ms_str}...

[DATA VISUALIZATION - 0:15-0:45]
[Show view count growth animation]
[Highlight key milestones]

[CALL TO ACTION - 0:45-0:60]
Which song will hit the next billion first?
Comment below and follow for more music stats!
        """
        return script.strip()
    
    def process_alert(self, alert: Dict[str, Any]):
        """Process a milestone alert and generate Short content."""
        print(f"\n{'='*60}")
        print("SHORT GENERATOR: New milestone alert received!")
        print(f"{'='*60}")
        
        # Generate content
        title = self.generate_title(alert)
        script = self.generate_script(alert)
        
        print(f"\nGenerated Short:")
        print(f"  Title: {title}")
        print(f"  Video ID: {alert['entity_id']}")
        print(f"\n  Script Preview:")
        print(f"  {script[:200]}...")
        
        # In production:
        # 1. Generate thumbnail with Pillow/FFmpeg
        # 2. Create video with moviepy
        # 3. Upload via YouTube Data API
        
        self.shorts_created += 1
        print(f"\n[Generator] Shorts created: {self.shorts_created}")
        print(f"[Generator] (In production: would upload to YouTube)")


# Demo the Short Generator
print("Short Generator Demo")
print("="*60)

generator = ShortGenerator.__new__(ShortGenerator)  # Create without __init__
generator.shorts_created = 0

# Simulate receiving an alert
demo_alert = {
    "type": "milestone_reached",
    "entity_id": "kJQP7kiw5Fk",
    "title": "Despacito",
    "milestone": 9_000_000_000,
    "current_count": 9_000_123_456,
    "timestamp": datetime.utcnow().isoformat(),
}

generator.process_alert(demo_alert)
```

---

## Summary

In this notebook, you learned:

### 3.1 StreamWars Architecture
- Complete system diagram showing data flow
- Why ZMQ for collection and alerts
- Why AMPS for state, history, and triggers

### 3.2 The ZMQ -> AMPS Bridge
- Central integration point for the system
- Validates, enriches, and routes messages
- Performs initial milestone detection
- Publishes to AMPS for state management

### 3.3 Milestone Detection with AMPS
- AMPS content filtering for efficient detection
- Server-side filtering (no wasted bandwidth)
- Approaching vs crossed milestone alerts
- Using Transaction Log for predictions

### 3.4 Complete Pipeline
- Data flows: Collector -> Bridge -> AMPS -> Detector -> Generator
- Each component is independent and testable
- ZMQ PUB/SUB enables multiple alert consumers

### Key Takeaways

| Component | Technology | Purpose |
|-----------|------------|----------|
| Collectors | ZMQ PUSH | Parallel data ingestion |
| Bridge | ZMQ PULL + AMPS | Aggregation, validation, state management |
| State/History | AMPS SOW/TLog | Current leaderboard, predictions |
| Detection | AMPS Filters | Efficient milestone triggers |
| Alerts | ZMQ PUB/SUB | Fan-out to multiple consumers |
| Generation | Subscriber | Auto-create viral content |

---

## Next Steps

1. **Complete Exercise 3**: Build and run the complete pipeline
   ```bash
   cd exercises
   python ex03_complete_pipeline.py bridge
   # (in another terminal) python ex03_complete_pipeline.py collector youtube
   # (in another terminal) python ex03_complete_pipeline.py generator
   ```

2. **Set up real AMPS**: Use Docker to run actual AMPS server
   ```bash
   docker-compose up -d amps
   ```

3. **Connect to YouTube API**: Replace mock collector with real YouTube Data API

4. **Build Short Generator**: Integrate FFmpeg and YouTube upload API

5. **Deploy**: Run the complete StreamWars system!

---

**Congratulations!** You've completed the ZMQ & AMPS Learning Lab.

You now understand:
- Socket fundamentals (Part 1)
- ZMQ patterns and AMPS features (Part 2)
- How to build StreamWars (Part 3)

Go build something amazing!
