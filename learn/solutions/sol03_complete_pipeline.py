"""
SOLUTION: Complete StreamWars pipeline.

This solution demonstrates the full architecture:
1. Collector (ZMQ PUSH) - simulates YouTube API
2. Bridge (ZMQ PULL -> Mock AMPS) - aggregates and stores
3. Detector (Mock AMPS Subscribe) - watches for milestones
4. Generator (ZMQ SUB) - creates Shorts when milestones hit

The pipeline shows how data flows through the system:

  YouTube API                                      Content
      |                                              |
      v                                              v
  [Collector]--PUSH-->[Bridge]-->[AMPS]-->[Detector]--PUB-->[Generator]
      |                  |         |                           |
   Fetches            Stores    Queries                    Creates
    data             & routes   & filters                  Shorts

Run each component in a separate terminal:
  1. python sol03_complete_pipeline.py bridge
  2. python sol03_complete_pipeline.py collector youtube
  3. python sol03_complete_pipeline.py generator
  4. python sol03_complete_pipeline.py dashboard

Watch the data flow and milestones trigger Short generation!
"""

import zmq
import json
import time
import random
import threading
import sys
from datetime import datetime
from typing import Dict, Any, List, Callable, Optional, Tuple
from dataclasses import dataclass, field


# =============================================================================
# CONFIGURATION
# =============================================================================

ZMQ_PULL_PORT = 5560  # Bridge pulls from collectors
ZMQ_PUB_PORT = 5561  # Bridge publishes alerts

# Milestone thresholds
MILESTONES = [
    5_000_000_000,  # 5 billion
    9_000_000_000,  # 9 billion
    10_000_000_000,  # 10 billion
]


# =============================================================================
# MOCK AMPS (Simulates AMPS for exercise)
# =============================================================================
# In production, you would use the real AMPS Python client.
# This mock demonstrates the key AMPS concepts:
# - SOW (State of World): Current state queryable instantly
# - Subscribe: Get notified of updates matching a filter
# - Content Filtering: Server-side filtering of messages


class MockAMPS:
    """
    Simulates AMPS functionality for the exercise.

    Key concepts demonstrated:
    - SOW (State of World): Maintains current state in self.state dict
    - Subscribe with filter: Callbacks triggered when filter matches
    - Topics: Data organized by topic (e.g., "/videos/abc123")
    """

    def __init__(self):
        # SOW: Current state of all records
        # Key = topic (e.g., "/videos/kJQP7kiw5Fk")
        # Value = latest data for that topic
        self.state: Dict[str, Dict[str, Any]] = {}

        # Subscribers: List of (filter_function, callback) tuples
        # Each subscriber has a filter that determines which updates it receives
        self.subscribers: List[
            Tuple[Callable[[Dict], bool], Callable[[Dict], None]]
        ] = []

        # Lock for thread-safe access
        self._lock = threading.Lock()

        # History (simulates Transaction Log)
        self.history: List[Dict[str, Any]] = []

    def publish(self, topic: str, data: Dict[str, Any]):
        """
        Publish data to a topic.

        This does three things:
        1. Updates the SOW (current state)
        2. Appends to history (Transaction Log)
        3. Notifies matching subscribers
        """
        with self._lock:
            # 1. Update SOW
            self.state[topic] = data.copy()

            # 2. Append to history
            history_entry = data.copy()
            history_entry["_topic"] = topic
            history_entry["_timestamp"] = datetime.utcnow().isoformat()
            self.history.append(history_entry)

            # Keep history bounded
            if len(self.history) > 10000:
                self.history = self.history[-5000:]

        # 3. Notify subscribers (outside lock to prevent deadlock)
        for filter_fn, callback in self.subscribers:
            try:
                if filter_fn(data):
                    callback(data)
            except Exception as e:
                print(f"[AMPS] Subscriber error: {e}")

    def subscribe(
        self, filter_fn: Callable[[Dict], bool], callback: Callable[[Dict], None]
    ):
        """
        Subscribe to updates matching a filter.

        filter_fn: Function that returns True if update should be received
        callback: Function called with matching updates
        """
        with self._lock:
            self.subscribers.append((filter_fn, callback))

    def query_sow(
        self,
        topic_pattern: str = "",
        filter_fn: Optional[Callable[[Dict], bool]] = None,
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Query the State of World.

        topic_pattern: Topic prefix to match (e.g., "/videos/")
        filter_fn: Optional filter function
        order_by: Field to sort by (prefix with "-" for descending)
        limit: Maximum number of results

        Returns matching records instantly (the power of SOW!)
        """
        with self._lock:
            # Filter by topic pattern
            if topic_pattern:
                # Convert pattern like "/videos/+" to prefix "/videos/"
                prefix = topic_pattern.replace("+", "").rstrip("/") + "/"
                results = [
                    v
                    for k, v in self.state.items()
                    if k.startswith(prefix) or k == topic_pattern.rstrip("/+")
                ]
            else:
                results = list(self.state.values())

            # Apply filter function
            if filter_fn:
                results = [r for r in results if filter_fn(r)]

            # Sort results
            if order_by:
                descending = order_by.startswith("-")
                field = order_by.lstrip("-")
                results = sorted(
                    results, key=lambda x: x.get(field, 0), reverse=descending
                )

            # Limit results
            if limit:
                results = results[:limit]

            # Return copies to prevent modification
            return [r.copy() for r in results]

    def query_history(
        self, topic_pattern: str = "", start_time: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Query the Transaction Log (history).

        Used for:
        - Historical analysis
        - Predicting future milestones
        - Auditing
        """
        with self._lock:
            results = self.history.copy()

            # Filter by topic
            if topic_pattern:
                prefix = topic_pattern.replace("+", "")
                results = [r for r in results if r.get("_topic", "").startswith(prefix)]

            return results


# Global AMPS instance (shared across components in same process)
# In production, each component would connect to a remote AMPS server
AMPS = MockAMPS()


# =============================================================================
# COLLECTOR (ZMQ PUSH)
# =============================================================================


def run_collector(name: str):
    """
    Simulates a data collector (like YouTubeCollector).

    In production, this would:
    - Connect to YouTube Data API
    - Fetch video statistics
    - Push to the aggregator/bridge

    For the exercise, we simulate view count growth.
    """
    # Create ZMQ context and PUSH socket
    context = zmq.Context()
    socket = context.socket(zmq.PUSH)
    socket.connect(f"tcp://127.0.0.1:{ZMQ_PULL_PORT}")

    # Sample videos starting near milestones
    videos = [
        {
            "video_id": "video_despacito",
            "title": "Despacito",
            "channel": "Luis Fonsi",
            "view_count": 8_990_000_000,  # Close to 9B!
        },
        {
            "video_id": "video_shape",
            "title": "Shape of You",
            "channel": "Ed Sheeran",
            "view_count": 4_950_000_000,  # Close to 5B!
        },
        {
            "video_id": "video_gangnam",
            "title": "Gangnam Style",
            "channel": "PSY",
            "view_count": 5_100_000_000,  # Past 5B
        },
    ]

    print(f"[Collector:{name}] Started")
    print(f"[Collector:{name}] Pushing to port {ZMQ_PULL_PORT}")
    print()

    update_count = 0

    try:
        while True:
            for video in videos:
                # Simulate view growth (1-10 million per update)
                growth = random.randint(1_000_000, 10_000_000)
                video["view_count"] += growth

                # Create update message
                update = {
                    "type": "video",
                    "video_id": video["video_id"],
                    "title": video["title"],
                    "channel": video["channel"],
                    "view_count": video["view_count"],
                    "collected_at": datetime.utcnow().isoformat(),
                    "collector": name,
                }

                # Send via ZMQ PUSH
                socket.send_json(update)

                update_count += 1
                print(
                    f"[Collector:{name}] #{update_count}: {video['title']} = {video['view_count']:,}"
                )

            time.sleep(3)  # Wait between collection cycles

    except KeyboardInterrupt:
        print(f"\n[Collector:{name}] Stopping after {update_count} updates")

    finally:
        socket.close()
        context.term()


# =============================================================================
# BRIDGE (ZMQ PULL -> AMPS)
# =============================================================================


def run_bridge():
    """
    The bridge is the heart of the pipeline:
    1. PULLs data from all collectors (ZMQ)
    2. Publishes to AMPS (for storage and queries)
    3. Detects milestones
    4. PUBs alerts to subscribers (ZMQ)

    This is where ZMQ and AMPS meet!
    """
    context = zmq.Context()

    # PULL socket: receives from collectors
    puller = context.socket(zmq.PULL)
    puller.bind(f"tcp://*:{ZMQ_PULL_PORT}")

    # PUB socket: broadcasts alerts
    alerter = context.socket(zmq.PUB)
    alerter.bind(f"tcp://*:{ZMQ_PUB_PORT}")

    print("[Bridge] Started")
    print(f"[Bridge] PULL on port {ZMQ_PULL_PORT}")
    print(f"[Bridge] PUB on port {ZMQ_PUB_PORT}")
    print()

    # Track previous counts for milestone detection
    previous_counts: Dict[str, int] = {}

    # Statistics
    stats = {
        "messages": 0,
        "milestones": 0,
    }

    try:
        while True:
            # Receive from any collector
            update = puller.recv_json()
            stats["messages"] += 1

            # Extract info
            video_id = update.get("video_id", "unknown")
            title = update.get("title", "Unknown")
            current_count = update.get("view_count", 0)
            previous_count = previous_counts.get(video_id, 0)

            # Determine AMPS topic
            topic = f"/videos/{video_id}"

            # ================================================================
            # Check for milestones BEFORE publishing
            # ================================================================
            for milestone in MILESTONES:
                if previous_count < milestone <= current_count:
                    stats["milestones"] += 1

                    alert = {
                        "type": "milestone",
                        "video_id": video_id,
                        "title": title,
                        "channel": update.get("channel", "Unknown"),
                        "milestone": milestone,
                        "milestone_display": format_views(milestone),
                        "current_count": current_count,
                        "timestamp": datetime.utcnow().isoformat(),
                    }

                    print()
                    print("=" * 60)
                    print(f"MILESTONE #{stats['milestones']}!")
                    print(f"  {title} just hit {format_views(milestone)} views!")
                    print("=" * 60)
                    print()

                    # Publish alert via ZMQ PUB
                    alerter.send_json(alert)

            # ================================================================
            # Publish to AMPS (updates SOW)
            # ================================================================
            AMPS.publish(topic, update)

            # Update previous count
            previous_counts[video_id] = current_count

            # Log receipt
            print(f"[Bridge] Received: {title} = {current_count:,}")

    except KeyboardInterrupt:
        print(f"\n[Bridge] Stopping")
        print(
            f"[Bridge] Stats: {stats['messages']} messages, {stats['milestones']} milestones"
        )

    finally:
        puller.close()
        alerter.close()
        context.term()


# =============================================================================
# GENERATOR (ZMQ SUB)
# =============================================================================


def run_generator():
    """
    The Short generator subscribes to milestone alerts.

    When a milestone is crossed:
    1. Receive the alert via ZMQ SUB
    2. Generate a YouTube Short (simulated)
    3. Upload to YouTube (simulated)

    In production, this would:
    - Call FFmpeg to create video
    - Generate thumbnail
    - Upload via YouTube API
    """
    context = zmq.Context()

    # SUB socket: receives alerts
    sub = context.socket(zmq.SUB)
    sub.connect(f"tcp://127.0.0.1:{ZMQ_PUB_PORT}")

    # Subscribe to all messages
    sub.setsockopt_string(zmq.SUBSCRIBE, "")

    print("[Generator] Started")
    print(f"[Generator] Subscribed to alerts on port {ZMQ_PUB_PORT}")
    print("[Generator] Waiting for milestones...")
    print()

    shorts_created = 0

    try:
        while True:
            # Wait for alert
            alert = sub.recv_json()

            if alert.get("type") == "milestone":
                shorts_created += 1

                title = alert["title"]
                milestone = alert["milestone_display"]
                channel = alert.get("channel", "Unknown Artist")

                print()
                print("*" * 60)
                print(f"[Generator] Creating Short #{shorts_created}!")
                print("*" * 60)
                print(f'  Title: "{title}" hits {milestone} views!')
                print(f"  Artist: {channel}")
                print()
                print("  Steps (simulated):")
                print("  1. Fetching video thumbnail... done")
                print("  2. Creating celebration overlay... done")
                print("  3. Adding trending audio... done")
                print("  4. Rendering Short (FFmpeg)... done")
                print("  5. Uploading to YouTube... done")
                print()
                print(f'  Short published: "BREAKING: {title} crosses {milestone}!"')
                print("*" * 60)
                print()

    except KeyboardInterrupt:
        print(f"\n[Generator] Stopping after {shorts_created} Shorts created")

    finally:
        sub.close()
        context.term()


# =============================================================================
# DASHBOARD (AMPS SOW QUERIES)
# =============================================================================


def run_dashboard():
    """
    The dashboard queries AMPS SOW for current state.

    This demonstrates:
    - SOW queries return instantly (no scanning)
    - Always shows current state
    - Can filter and sort
    """
    print("[Dashboard] Started")
    print("[Dashboard] Querying AMPS SOW every 10 seconds...")
    print()

    # Wait for some data to accumulate
    time.sleep(5)

    try:
        while True:
            # Query current leaderboard
            videos = AMPS.query_sow(
                topic_pattern="/videos/",
                order_by="-view_count",  # Descending by view count
                limit=10,
            )

            # Display leaderboard
            print()
            print("=" * 60)
            print(
                f"[Dashboard] Current Leaderboard ({datetime.now().strftime('%H:%M:%S')})"
            )
            print("=" * 60)

            if not videos:
                print("  No data yet. Is the collector running?")
            else:
                for i, video in enumerate(videos, 1):
                    title = video.get("title", "Unknown")
                    views = video.get("view_count", 0)
                    channel = video.get("channel", "Unknown")

                    # Check how close to next milestone
                    next_milestone = None
                    for m in MILESTONES:
                        if views < m:
                            next_milestone = m
                            break

                    milestone_info = ""
                    if next_milestone:
                        remaining = next_milestone - views
                        pct = (views / next_milestone) * 100
                        milestone_info = (
                            f"  ({pct:.1f}% to {format_views(next_milestone)})"
                        )

                    print(f"  {i}. {title}")
                    print(f"     {channel} - {views:,} views{milestone_info}")

            print("=" * 60)
            print()

            # Also show approaching milestones
            print("[Dashboard] Approaching Milestones:")
            approaching = []
            for video in videos:
                views = video.get("view_count", 0)
                for m in MILESTONES:
                    if views < m and views >= m * 0.99:  # Within 1%
                        approaching.append((video, m))
                        break

            if approaching:
                for video, milestone in approaching:
                    remaining = milestone - video["view_count"]
                    print(
                        f"  - {video['title']}: {remaining:,} views to {format_views(milestone)}!"
                    )
            else:
                print("  No videos within 1% of a milestone")

            print()
            time.sleep(10)

    except KeyboardInterrupt:
        print("\n[Dashboard] Stopping")


# =============================================================================
# DETECTOR (AMPS SUBSCRIBE)
# =============================================================================


def run_detector():
    """
    Uses AMPS subscriptions with filters for milestone detection.

    This is an alternative to checking milestones in the bridge.
    AMPS can filter on the server side, reducing network traffic.

    Note: In this mock, filtering happens client-side, but the
    concept is the same.
    """
    print("[Detector] Started")
    print("[Detector] Setting up AMPS subscriptions...")

    # Set up subscriptions for each milestone threshold
    for milestone in MILESTONES:
        threshold = int(milestone * 0.99)  # 99% of milestone

        # Create filter function
        def make_filter(m, t):
            return lambda data: (
                data.get("view_count", 0) >= t and data.get("view_count", 0) < m
            )

        # Create callback
        def make_callback(m):
            def callback(data):
                remaining = m - data.get("view_count", 0)
                print(f"[Detector] APPROACHING {format_views(m)}!")
                print(f"  Video: {data.get('title')}")
                print(f"  Current: {data.get('view_count'):,}")
                print(f"  Remaining: {remaining:,}")

            return callback

        # Subscribe
        AMPS.subscribe(
            filter_fn=make_filter(milestone, threshold),
            callback=make_callback(milestone),
        )

        print(f"[Detector] Subscribed to approaching {format_views(milestone)}")

    print("[Detector] Listening for events...")
    print()

    # Keep running
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[Detector] Stopping")


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================


def format_views(count: int) -> str:
    """Format view count with B/M suffix."""
    if count >= 1_000_000_000:
        return f"{count / 1_000_000_000:.1f}B"
    elif count >= 1_000_000:
        return f"{count / 1_000_000:.1f}M"
    else:
        return f"{count:,}"


# =============================================================================
# ALL-IN-ONE MODE (for testing)
# =============================================================================


def run_all_in_one():
    """
    Run all components in one process for testing.

    This makes it easier to see the full pipeline in action.
    In production, each component would run separately.
    """
    print("=" * 60)
    print("StreamWars Complete Pipeline - All-in-One Mode")
    print("=" * 60)
    print()
    print("Starting all components...")
    print()

    # Start components in threads
    threads = [
        threading.Thread(target=run_bridge, daemon=True, name="Bridge"),
        threading.Thread(
            target=lambda: run_collector("youtube"), daemon=True, name="Collector"
        ),
        threading.Thread(target=run_generator, daemon=True, name="Generator"),
        threading.Thread(target=run_dashboard, daemon=True, name="Dashboard"),
    ]

    # Give bridge time to bind
    threads[0].start()
    time.sleep(0.5)

    # Start others
    for t in threads[1:]:
        t.start()

    print("All components started!")
    print("Watch for milestone alerts and Short generation!")
    print("Press Ctrl+C to stop all components")
    print()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping all components...")


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("=" * 60)
        print("StreamWars Complete Pipeline - Solution")
        print("=" * 60)
        print()
        print("This demonstrates the full StreamWars architecture:")
        print()
        print("  [Collector] --PUSH--> [Bridge] --AMPS--> [Detector]")
        print("                           |")
        print("                          PUB")
        print("                           |")
        print("                           v")
        print("                      [Generator]")
        print()
        print("Run each component in a separate terminal:")
        print()
        print("  1. python sol03_complete_pipeline.py bridge")
        print("     (Start first - binds the ports)")
        print()
        print("  2. python sol03_complete_pipeline.py collector youtube")
        print("     (Simulates YouTube API data collection)")
        print()
        print("  3. python sol03_complete_pipeline.py generator")
        print("     (Creates Shorts when milestones hit)")
        print()
        print("  4. python sol03_complete_pipeline.py dashboard")
        print("     (Shows current leaderboard via AMPS SOW)")
        print()
        print("  5. (Optional) python sol03_complete_pipeline.py detector")
        print("     (Shows AMPS subscription-based detection)")
        print()
        print("Or run everything in one process:")
        print("  python sol03_complete_pipeline.py all")
        print()
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == "bridge":
        run_bridge()

    elif mode == "collector":
        name = sys.argv[2] if len(sys.argv) > 2 else "youtube"
        run_collector(name)

    elif mode == "generator":
        run_generator()

    elif mode == "dashboard":
        run_dashboard()

    elif mode == "detector":
        run_detector()

    elif mode == "all":
        run_all_in_one()

    else:
        print(f"Unknown mode: {mode}")
        print("Use: bridge, collector, generator, dashboard, detector, or all")
        sys.exit(1)
