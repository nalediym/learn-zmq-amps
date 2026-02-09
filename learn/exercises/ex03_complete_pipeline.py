#!/usr/bin/env python3
"""
EXERCISE 3: Complete StreamWars Pipeline

=============================================================================
                          WHY THIS EXERCISE EXISTS
=============================================================================

This exercise brings together everything from Exercises 1 and 2 to build
the complete StreamWars data pipeline:

    YouTube API --> Collectors --> Bridge --> AMPS --> Milestone Detector
                                                              |
                                                              v
                                                      Short Generator

We use a MockAMPS class to simulate AMPS functionality, so you don't need
to set up the real AMPS server. The patterns are the same!

=============================================================================
                           THE ARCHITECTURE
=============================================================================

    DATA COLLECTION (ZMQ PUSH/PULL)

    +------------------+
    |  YouTube         |
    |  Collector       |---+
    |  (PUSH)          |   |
    +------------------+   |
                           |     +------------------+     +----------------+
    +------------------+   +---->|  Bridge          |---->|  MockAMPS      |
    |  Spotify         |   |     |  (PULL)          |     |  - SOW State   |
    |  Collector       |---+     +--------+---------+     |  - Subscribers |
    |  (PUSH)          |                  |               +-------+--------+
    +------------------+                  |                       |
                                          | ZMQ PUB               | Filter callback
                                          v                       v
    ALERTS (ZMQ PUB/SUB)         +--------+---------+     +-------+--------+
                                 |  Milestone       |     |  Short         |
                                 |  Detector        |<----+  Generator     |
                                 |  (SUB)           |     |  (triggered)   |
                                 +------------------+     +----------------+

COMPONENTS:
-----------
1. COLLECTOR: Simulates YouTube API, pushes video updates via ZMQ PUSH
2. BRIDGE: Pulls from collectors, publishes to MockAMPS, checks milestones
3. MOCK AMPS: Maintains current state (SOW), supports subscriptions with filters
4. MILESTONE DETECTOR: Subscribes to AMPS with filters for milestone events
5. SHORT GENERATOR: Receives milestone alerts, "generates" content

=============================================================================
                             RUNNING THE EXERCISE
=============================================================================

Start in order (each in a separate terminal):

Terminal 1 - Start the bridge (aggregator + AMPS bridge):
    python ex03_complete_pipeline.py bridge

Terminal 2 - Start the Short generator (milestone alert handler):
    python ex03_complete_pipeline.py generator

Terminal 3 - Start a collector:
    python ex03_complete_pipeline.py collector youtube

Terminal 4 - (Optional) Add another collector:
    python ex03_complete_pipeline.py collector spotify

Terminal 5 - (Optional) View the dashboard:
    python ex03_complete_pipeline.py dashboard

Watch data flow through the entire system!
When view counts cross milestones, the generator fires.

=============================================================================
                              YOUR TASK
=============================================================================

This exercise has more complete implementations but still has TODOs for:

1. Implementing the MockAMPS content filtering
2. Completing the Bridge milestone detection
3. Wiring up the generator to receive alerts

The focus is on understanding the FULL PIPELINE, not just ZMQ basics.

=============================================================================
"""

import zmq
import json
import time
import random
import sys
import threading
from datetime import datetime
from typing import Dict, Any, List, Callable, Optional

# Configuration
PULL_PORT = 5560  # Bridge pulls from collectors
PUB_PORT = 5561  # Bridge publishes alerts


# =============================================================================
#                       MOCK AMPS (Simulates AMPS Features)
# =============================================================================


class MockAMPS:
    """
    Simulates AMPS functionality for this exercise.

    In production, you'd use the real AMPS Python client which provides:
    - SOW (State of World): Current state of all data
    - Transaction Log: Historical data for replay
    - Content Filtering: Server-side filtering with OOF (Out of Focus)
    - Subscriptions: Real-time updates with filtering

    This mock provides a simplified version for learning.
    """

    def __init__(self, name: str = "mock-amps"):
        self.name = name
        self.state: Dict[str, Dict[str, Any]] = {}  # SOW - current state
        self.history: List[Dict[str, Any]] = []  # Transaction log
        self.subscribers: List[tuple] = []  # (filter_fn, callback) pairs
        self._lock = threading.Lock()

    def publish(self, topic: str, data: Dict[str, Any]) -> None:
        """
        Publish data to a topic.

        This updates the SOW and triggers any matching subscribers.
        In real AMPS, this would also write to the transaction log.
        """
        with self._lock:
            # Add metadata
            data["_topic"] = topic
            data["_timestamp"] = datetime.utcnow().isoformat()

            # Update SOW (State of World) - keyed by topic
            self.state[topic] = data.copy()

            # Append to transaction log
            self.history.append(data.copy())

            # Trigger subscribers whose filters match
            for filter_fn, callback in self.subscribers:
                try:
                    if filter_fn(data):
                        callback(data)
                except Exception as e:
                    print(f"[MockAMPS] Subscriber error: {e}")

    def subscribe(
        self, filter_fn: Callable[[Dict], bool], callback: Callable[[Dict], None]
    ) -> None:
        """
        Subscribe to updates matching a filter.

        In real AMPS, you'd use a filter expression like:
            /view_count > 9000000000 AND /view_count < 10000000000

        Here we use a Python function for simplicity.

        Args:
            filter_fn: Function that returns True for messages to receive
            callback: Function to call with matching messages
        """
        with self._lock:
            self.subscribers.append((filter_fn, callback))

    def query_sow(self, topic_pattern: str = "") -> List[Dict[str, Any]]:
        """
        Query current state (SOW - State of World).

        In real AMPS:
            results = client.sow("/videos/+", filter="/view_count > 1000000000")

        This returns instantly because AMPS maintains the current state.
        No need to scan through historical data!

        Args:
            topic_pattern: Topic prefix to filter by (e.g., "/videos/")

        Returns:
            List of current state entries matching the pattern
        """
        with self._lock:
            if not topic_pattern:
                return list(self.state.values())
            return [
                v for k, v in self.state.items() if topic_pattern.replace("+", "") in k
            ]

    def query_history(
        self, topic_pattern: str = "", start_time: str = None
    ) -> List[Dict[str, Any]]:
        """
        Query transaction log (historical data).

        In real AMPS, you'd use the Transaction Log:
            results = client.tlog("/videos/+", start="2024-01-01")

        This is essential for:
        - Calculating growth rates
        - Predicting milestone dates
        - Recovering from failures
        """
        with self._lock:
            results = []
            for entry in self.history:
                topic = entry.get("_topic", "")
                if topic_pattern and topic_pattern.replace("+", "") not in topic:
                    continue
                # For simplicity, we don't filter by time in this mock
                results.append(entry)
            return results


# Global MockAMPS instance (shared between components)
# In production, each component would connect to the real AMPS server
AMPS = MockAMPS("streamwars")


# =============================================================================
#                         HELPER FUNCTIONS
# =============================================================================


def log(component: str, message: str):
    """Pretty-print log messages."""
    timestamp = time.strftime("%H:%M:%S")
    print(f"[{timestamp}] [{component}] {message}")


def format_views(count: int) -> str:
    """Format view count with B/M/K suffix."""
    if count >= 1_000_000_000:
        return f"{count / 1_000_000_000:.2f}B"
    elif count >= 1_000_000:
        return f"{count / 1_000_000:.1f}M"
    elif count >= 1_000:
        return f"{count / 1_000:.0f}K"
    else:
        return f"{count:,}"


# =============================================================================
#                        COLLECTOR (YouTube/Spotify Simulator)
# =============================================================================


def run_collector(name: str, port: int = PULL_PORT):
    """
    Simulate a data collector (YouTube, Spotify, etc.)

    In production, this would:
    1. Poll the YouTube Data API for video statistics
    2. Push updates to the bridge via ZMQ PUSH

    For this exercise, we simulate with fake data.
    """
    log(name, "Starting collector...")

    # Videos with view counts near milestones for quick demo
    if name == "youtube":
        videos = [
            {
                "video_id": "kJQP7kiw5Fk",
                "title": "Despacito",
                "view_count": 8_970_000_000,
            },
            {
                "video_id": "dQw4w9WgXcQ",
                "title": "Never Gonna Give You Up",
                "view_count": 1_490_000_000,
            },
        ]
    elif name == "spotify":
        videos = [
            {
                "video_id": "JGwWNGJdvx8",
                "title": "Shape of You",
                "view_count": 4_980_000_000,
            },
            {
                "video_id": "9bZkp7q19f0",
                "title": "Gangnam Style",
                "view_count": 4_950_000_000,
            },
        ]
    else:
        videos = [
            {
                "video_id": f"vid_{name}",
                "title": f"Video from {name}",
                "view_count": 990_000_000,
            },
        ]

    context = zmq.Context()
    socket = context.socket(zmq.PUSH)
    socket.connect(f"tcp://127.0.0.1:{port}")

    log(name, f"Connected to bridge on port {port}")

    try:
        while True:
            for video in videos:
                # Simulate view growth (faster near milestones for demo)
                growth = random.randint(5_000_000, 15_000_000)
                video["view_count"] += growth

                update = {
                    "type": "video",
                    "video_id": video["video_id"],
                    "title": video["title"],
                    "view_count": video["view_count"],
                    "collector": name,
                    "collected_at": datetime.utcnow().isoformat(),
                }

                socket.send_json(update)
                log(
                    name,
                    f"Sent: {video['title']} = {format_views(video['view_count'])}",
                )

            time.sleep(2)

    except KeyboardInterrupt:
        log(name, "Shutting down...")
    finally:
        socket.close()
        context.term()


# =============================================================================
#                     BRIDGE (ZMQ PULL -> AMPS + Alerts)
# =============================================================================


def run_bridge(pull_port: int = PULL_PORT, pub_port: int = PUB_PORT):
    """
    Bridge between ZMQ collectors and AMPS.

    This is the heart of StreamWars:
    1. PULL from all collectors (YouTube, Spotify, etc.)
    2. Publish to AMPS (updates SOW, writes to TLog)
    3. Check for milestones
    4. PUB alerts when milestones are crossed

    In production, the AMPS client would handle persistence.
    Here we use MockAMPS for demonstration.
    """
    log("Bridge", "Starting StreamWars Bridge...")

    # Milestones to detect
    milestones = [
        1_000_000_000,  # 1B
        1_500_000_000,  # 1.5B
        5_000_000_000,  # 5B
        9_000_000_000,  # 9B
        10_000_000_000,  # 10B
    ]

    # Track previous counts for milestone detection
    previous_counts: Dict[str, int] = {}

    context = zmq.Context()

    # PULL from collectors
    puller = context.socket(zmq.PULL)
    puller.bind(f"tcp://*:{pull_port}")

    # PUB alerts to subscribers
    alerter = context.socket(zmq.PUB)
    alerter.bind(f"tcp://*:{pub_port}")

    log("Bridge", f"PULL socket bound to port {pull_port}")
    log("Bridge", f"PUB socket bound to port {pub_port}")
    log("Bridge", "Waiting for collector data...")

    try:
        while True:
            # Receive update from any collector
            update = puller.recv_json()

            video_id = update.get("video_id")
            title = update.get("title", "Unknown")
            current_count = update.get("view_count", 0)
            collector = update.get("collector", "unknown")

            # Get previous count
            previous_count = previous_counts.get(video_id, 0)

            # Publish to AMPS (updates SOW)
            topic = f"/videos/{video_id}"
            AMPS.publish(topic, update)

            # Log the update
            log("Bridge", f"[{collector}] {title}: {format_views(current_count)}")

            # TODO: Check if any milestone was crossed
            #
            # For each milestone in milestones:
            #   If previous_count < milestone <= current_count:
            #       That milestone was just crossed!
            #
            # HINT: Use a loop similar to Exercise 2

            milestone_crossed = 0
            for milestone in milestones:
                if previous_count < milestone <= current_count:
                    milestone_crossed = milestone
                    break  # Only report one milestone at a time

            if milestone_crossed > 0:
                # Create milestone alert
                alert = {
                    "type": "milestone",
                    "video_id": video_id,
                    "title": title,
                    "milestone": milestone_crossed,
                    "milestone_formatted": format_views(milestone_crossed),
                    "previous_count": previous_count,
                    "current_count": current_count,
                    "collector": collector,
                    "timestamp": datetime.utcnow().isoformat(),
                }

                log(
                    "Bridge",
                    f"MILESTONE! {title} crossed {format_views(milestone_crossed)}!",
                )

                # TODO: Publish alert via ZMQ PUB socket
                # HINT: alerter.send_json(alert)

                alerter.send_json(alert)

                # Also notify AMPS subscribers
                # (In real AMPS, this would be handled by content filtering)
                AMPS.publish(f"/alerts/milestone", alert)

            # Update tracking
            previous_counts[video_id] = current_count

    except KeyboardInterrupt:
        log("Bridge", "Shutting down...")
    finally:
        puller.close()
        alerter.close()
        context.term()


# =============================================================================
#                     SHORT GENERATOR (Alert Handler)
# =============================================================================


def run_generator(pub_port: int = PUB_PORT):
    """
    Subscribe to milestone alerts and "generate" YouTube Shorts.

    In production, this would:
    1. Receive milestone alert
    2. Fetch video metadata and thumbnail
    3. Generate video content (FFmpeg)
    4. Upload to YouTube as a Short
    5. Post to social media

    For this exercise, we just log what would happen.
    """
    log("Generator", "Starting Short Generator...")

    context = zmq.Context()

    # Subscribe to alerts from the bridge
    socket = context.socket(zmq.SUB)
    socket.connect(f"tcp://127.0.0.1:{pub_port}")
    socket.setsockopt_string(zmq.SUBSCRIBE, "")  # Subscribe to all

    log("Generator", f"Subscribed to alerts on port {pub_port}")
    log("Generator", "Waiting for milestone alerts...")

    try:
        while True:
            alert = socket.recv_json()

            if alert.get("type") == "milestone":
                print("\n" + "=" * 70)
                print(" SHORT GENERATOR - CREATING NEW CONTENT!")
                print("=" * 70)
                print(f"""
    Video:       {alert.get("title", "Unknown")}
    Milestone:   {alert.get("milestone_formatted", "???")} views!
    Current:     {format_views(alert.get("current_count", 0))}
    Timestamp:   {alert.get("timestamp", "Unknown")}
    
    PRODUCTION STEPS:
    -----------------
    1. Fetch video thumbnail from YouTube
    2. Generate celebration overlay with milestone number
    3. Add trending music and effects
    4. Render 60-second Short with FFmpeg
    5. Upload to YouTube via API
    6. Post announcement to Twitter/Discord
    
    CONTENT IDEAS:
    --------------
    - "{alert.get("title")} just hit {alert.get("milestone_formatted")}!"
    - "Only {format_views(10_000_000_000 - alert.get("current_count", 0))} more to 10B!"
    - "This video gains {format_views(alert.get("current_count", 0) - alert.get("previous_count", 0))} views in seconds!"
""")
                print("=" * 70 + "\n")

    except KeyboardInterrupt:
        log("Generator", "Shutting down...")
    finally:
        socket.close()
        context.term()


# =============================================================================
#                         DASHBOARD (SOW Query Demo)
# =============================================================================


def run_dashboard():
    """
    Demonstrate AMPS SOW (State of World) queries.

    SOW is one of AMPS's killer features:
    - Instant query of current state
    - No need to replay history
    - Perfect for dashboards and leaderboards

    In production:
        leaderboard = amps.query_sow("/videos/+", order_by="/view_count DESC", limit=10)
    """
    log("Dashboard", "Starting dashboard...")
    log("Dashboard", "Waiting 5 seconds for data to accumulate...")

    time.sleep(5)

    try:
        while True:
            # Query AMPS for current state
            videos = AMPS.query_sow("/videos/")

            if not videos:
                log("Dashboard", "No video data yet. Is the bridge running?")
            else:
                # Sort by view count
                sorted_videos = sorted(
                    videos, key=lambda x: x.get("view_count", 0), reverse=True
                )

                print("\n" + "=" * 60)
                print(" STREAMWARS LEADERBOARD (from AMPS SOW)")
                print("=" * 60)
                print(f" {'Rank':<6} {'Title':<30} {'Views':<15}")
                print("-" * 60)

                for i, video in enumerate(sorted_videos[:10], 1):
                    title = video.get("title", "Unknown")[:28]
                    views = format_views(video.get("view_count", 0))
                    collector = video.get("collector", "?")
                    print(f" {i:<6} {title:<30} {views:<15} [{collector}]")

                print("-" * 60)
                print(f" Total videos tracked: {len(videos)}")
                print(f" Query time: instant (SOW is pre-computed!)")
                print("=" * 60 + "\n")

            # Also show any milestone alerts
            alerts = AMPS.query_sow("/alerts/")
            if alerts:
                print("Recent Milestones:")
                for alert in alerts[-3:]:
                    if alert.get("type") == "milestone":
                        print(
                            f"  - {alert.get('title')}: {alert.get('milestone_formatted')}"
                        )
                print()

            time.sleep(10)

    except KeyboardInterrupt:
        log("Dashboard", "Shutting down...")


# =============================================================================
#                     ALL-IN-ONE MODE (for easy testing)
# =============================================================================


def run_all():
    """
    Run all components in one process (for easy testing).

    In production, each component would run as a separate service.
    """
    log("StreamWars", "Starting all components in one process...")
    log("StreamWars", "This is for testing only. In production, run separately!")

    # Start bridge in a thread
    bridge_thread = threading.Thread(target=run_bridge, daemon=True)
    bridge_thread.start()
    time.sleep(1)  # Let bridge start

    # Start generator in a thread
    generator_thread = threading.Thread(target=run_generator, daemon=True)
    generator_thread.start()
    time.sleep(1)

    # Start collectors in threads
    youtube_thread = threading.Thread(
        target=run_collector, args=("youtube",), daemon=True
    )
    spotify_thread = threading.Thread(
        target=run_collector, args=("spotify",), daemon=True
    )
    youtube_thread.start()
    spotify_thread.start()
    time.sleep(2)

    # Run dashboard in main thread
    run_dashboard()


# =============================================================================
#                                MAIN
# =============================================================================


def print_usage():
    """Print usage instructions."""
    print("""
Complete StreamWars Pipeline
============================

This exercise demonstrates the full StreamWars data flow:
  Collectors -> Bridge -> AMPS -> Milestone Detection -> Short Generation

COMPONENTS:
-----------
  bridge     - Aggregates data, publishes to AMPS, detects milestones
  generator  - Subscribes to alerts, generates Shorts
  collector  - Simulates YouTube/Spotify data collection
  dashboard  - Displays current leaderboard from AMPS SOW
  all        - Run everything in one process (for testing)

USAGE:
------
  Run each in a separate terminal:
  
    Terminal 1: python ex03_complete_pipeline.py bridge
    Terminal 2: python ex03_complete_pipeline.py generator
    Terminal 3: python ex03_complete_pipeline.py collector youtube
    Terminal 4: python ex03_complete_pipeline.py collector spotify
    Terminal 5: python ex03_complete_pipeline.py dashboard
    
  Or run everything at once (for testing):
  
    python ex03_complete_pipeline.py all

DATA FLOW:
----------
  1. Collectors PUSH video updates to Bridge
  2. Bridge PULLS updates, publishes to AMPS
  3. AMPS maintains SOW (current state) and history
  4. Bridge detects milestones, PUBs alerts
  5. Generator SUBs to alerts, creates Shorts
  6. Dashboard queries AMPS SOW for leaderboard

MILESTONES:
-----------
  1B, 1.5B, 5B, 9B, 10B views trigger alerts.
  Watch the generator fire when videos cross these thresholds!
""")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == "bridge":
        run_bridge()
    elif mode == "generator":
        run_generator()
    elif mode == "collector":
        name = sys.argv[2] if len(sys.argv) > 2 else "collector1"
        run_collector(name)
    elif mode == "dashboard":
        run_dashboard()
    elif mode == "all":
        run_all()
    else:
        print(f"Unknown mode: {mode}")
        print_usage()
        sys.exit(1)
