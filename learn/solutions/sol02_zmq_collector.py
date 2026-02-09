"""
SOLUTION: ZMQ version of StreamWars collector.

This solution demonstrates:
1. PUSH/PULL pattern for data collection (fan-in)
2. PUB/SUB pattern for event broadcasting
3. How ZMQ simplifies all the raw socket complexity

Compare to sol01_raw_socket_collector.py:
- No message framing needed (ZMQ handles it)
- No partial send/receive handling
- No manual reconnection logic
- No threading for multiple connections
- Much less code!

Run:
  Terminal 1: python sol02_zmq_collector.py aggregator
  Terminal 2: python sol02_zmq_collector.py collector youtube
  Terminal 3: python sol02_zmq_collector.py collector spotify
  Terminal 4: python sol02_zmq_collector.py alerts

Key patterns:
- PUSH/PULL: Multiple collectors push to one aggregator (load balanced)
- PUB/SUB: One publisher broadcasts to multiple subscribers
"""

import zmq
import json
import sys
import time
import random
from datetime import datetime
from typing import Dict, Any, List


# =============================================================================
# CONFIGURATION
# =============================================================================

PULL_PORT = 5560  # Aggregator pulls from collectors
PUB_PORT = 5561  # Aggregator publishes alerts

# Milestone thresholds (view counts)
MILESTONES = [
    1_000_000_000,  # 1 billion
    5_000_000_000,  # 5 billion
    10_000_000_000,  # 10 billion
]


# =============================================================================
# AGGREGATOR (PULL + PUB)
# =============================================================================


def run_aggregator(pull_port: int = PULL_PORT, pub_port: int = PUB_PORT):
    """
    Aggregator that:
    1. PULLs updates from all collectors (PUSH/PULL pattern)
    2. PUBLISHes alerts when milestones are crossed (PUB/SUB pattern)

    The aggregator is the central hub:
    - All collectors PUSH to it
    - All alert subscribers SUB to it
    """
    # Create ZMQ context (manages all sockets)
    context = zmq.Context()

    # ==========================================================================
    # PULL socket: receives from collectors
    # ==========================================================================
    # PULL sockets:
    # - Receive messages in a fair-queued manner from multiple PUSH sockets
    # - Automatically load-balance if multiple aggregators exist
    # - Messages are delivered exactly once

    pull_socket = context.socket(zmq.PULL)
    pull_socket.bind(f"tcp://*:{pull_port}")

    # ==========================================================================
    # PUB socket: broadcasts alerts
    # ==========================================================================
    # PUB sockets:
    # - Send messages to all connected SUB sockets
    # - Messages are dropped if no subscribers (fire and forget)
    # - Subscribers can filter by topic prefix

    pub_socket = context.socket(zmq.PUB)
    pub_socket.bind(f"tcp://*:{pub_port}")

    print(f"[Aggregator] PULL socket bound to port {pull_port}")
    print(f"[Aggregator] PUB socket bound to port {pub_port}")
    print(f"[Aggregator] Waiting for collectors...")
    print(f"[Aggregator] Press Ctrl+C to stop")
    print()

    # Track previous view counts for milestone detection
    previous_counts: Dict[str, int] = {}

    # Statistics
    message_count = 0
    milestone_count = 0

    try:
        while True:
            # =================================================================
            # Receive video update
            # =================================================================
            # recv_json() blocks until a message arrives
            # ZMQ handles:
            # - Message framing (no length prefix needed)
            # - Partial receives (always get complete messages)
            # - Multiple collectors (fair queuing)

            video_data = pull_socket.recv_json()
            message_count += 1

            # Extract video info
            video_id = video_data.get("video_id", "unknown")
            title = video_data.get("title", "Unknown")
            current_count = video_data.get("view_count", 0)
            collector_name = video_data.get("collector", "unknown")

            # Get previous count (0 if first time seeing this video)
            previous_count = previous_counts.get(video_id, 0)

            # Print received update
            print(f"[Aggregator] Received from {collector_name}:")
            print(f"  Video: {title}")
            print(f"  Views: {current_count:,} (was {previous_count:,})")

            # =================================================================
            # Check for milestone crossing
            # =================================================================
            for milestone in MILESTONES:
                # Check if we crossed this milestone
                if previous_count < milestone <= current_count:
                    milestone_count += 1

                    # Create alert message
                    alert = {
                        "type": "milestone",
                        "video_id": video_id,
                        "title": title,
                        "milestone": milestone,
                        "milestone_formatted": f"{milestone // 1_000_000_000}B",
                        "current_count": current_count,
                        "collector": collector_name,
                        "timestamp": datetime.utcnow().isoformat(),
                    }

                    print()
                    print("=" * 60)
                    print(f"MILESTONE ALERT #{milestone_count}!")
                    print(f"  {title} just hit {milestone:,} views!")
                    print("=" * 60)
                    print()

                    # ==========================================================
                    # Publish alert to all subscribers
                    # ==========================================================
                    # send_json() sends to ALL connected SUB sockets
                    # This is the PUB/SUB pattern in action

                    pub_socket.send_json(alert)

            # Update previous count for next comparison
            previous_counts[video_id] = current_count

            # Print stats periodically
            if message_count % 10 == 0:
                print(
                    f"[Aggregator] Stats: {message_count} messages, {milestone_count} milestones"
                )

            print()

    except KeyboardInterrupt:
        print("\n[Aggregator] Shutting down...")
        print(
            f"[Aggregator] Final stats: {message_count} messages, {milestone_count} milestones"
        )

    finally:
        pull_socket.close()
        pub_socket.close()
        context.term()


# =============================================================================
# COLLECTOR (PUSH)
# =============================================================================


def run_collector(name: str, port: int = PULL_PORT):
    """
    Collector that:
    1. Connects to the aggregator with PUSH
    2. Sends video updates periodically
    3. Simulates view count increases

    Multiple collectors can run simultaneously!
    ZMQ automatically handles:
    - Connection to aggregator
    - Message queuing if aggregator is busy
    - Reconnection if aggregator restarts
    """
    # Create ZMQ context
    context = zmq.Context()

    # ==========================================================================
    # PUSH socket: sends to aggregator
    # ==========================================================================
    # PUSH sockets:
    # - Send messages to connected PULL sockets
    # - Messages are load-balanced if multiple PULLs (round-robin)
    # - Messages queue up if PULL is slow

    push_socket = context.socket(zmq.PUSH)

    # connect() instead of bind() - collectors connect TO the aggregator
    # The aggregator binds (is the stable address)
    push_socket.connect(f"tcp://127.0.0.1:{port}")

    print(f"[{name}] Collector started")
    print(f"[{name}] Connected to aggregator on port {port}")
    print(f"[{name}] Press Ctrl+C to stop")
    print()

    # Sample videos - start near milestones for interesting behavior
    videos = [
        {
            "video_id": "dQw4w9WgXcQ",
            "title": "Never Gonna Give You Up",
            "view_count": 999_000_000,  # Close to 1B!
        },
        {
            "video_id": "kJQP7kiw5Fk",
            "title": "Despacito",
            "view_count": 4_990_000_000,  # Close to 5B!
        },
        {
            "video_id": "9bZkp7q19f0",
            "title": "Gangnam Style",
            "view_count": 5_500_000_000,  # Between 5B and 10B
        },
    ]

    update_count = 0

    try:
        while True:
            for video in videos:
                # Simulate view increase (random growth)
                increase = random.randint(1_000_000, 10_000_000)
                video["view_count"] += increase

                # Prepare update message
                update = {
                    "video_id": video["video_id"],
                    "title": video["title"],
                    "view_count": video["view_count"],
                    "collector": name,
                    "timestamp": datetime.utcnow().isoformat(),
                }

                # ==============================================================
                # Send update - one line!
                # ==============================================================
                # Compare to raw sockets:
                # - No framing needed
                # - No partial send handling
                # - No reconnection logic
                # - Just send_json()!

                push_socket.send_json(update)

                update_count += 1
                print(
                    f"[{name}] Sent #{update_count}: {video['title']} = {video['view_count']:,}"
                )

            # Wait between batches
            time.sleep(2)

    except KeyboardInterrupt:
        print(f"\n[{name}] Shutting down after {update_count} updates...")

    finally:
        push_socket.close()
        context.term()


# =============================================================================
# ALERT SUBSCRIBER (SUB)
# =============================================================================


def run_alert_subscriber(port: int = PUB_PORT):
    """
    Alert subscriber that:
    1. Connects to aggregator's PUB socket
    2. Receives all milestone alerts
    3. Simulates what a Short generator would do

    Multiple subscribers can run simultaneously!
    All receive the same alerts (broadcast).
    """
    # Create ZMQ context
    context = zmq.Context()

    # ==========================================================================
    # SUB socket: receives from publisher
    # ==========================================================================
    # SUB sockets:
    # - Receive messages from PUB sockets
    # - Must subscribe to topics (or all with "")
    # - Multiple SUBs all get the same messages

    sub_socket = context.socket(zmq.SUB)
    sub_socket.connect(f"tcp://127.0.0.1:{port}")

    # Subscribe to all messages (empty string = all topics)
    # You can also filter: sub_socket.setsockopt_string(zmq.SUBSCRIBE, "milestone")
    sub_socket.setsockopt_string(zmq.SUBSCRIBE, "")

    print(f"[Alert Subscriber] Connected to port {port}")
    print(f"[Alert Subscriber] Waiting for milestone alerts...")
    print(f"[Alert Subscriber] Press Ctrl+C to stop")
    print()

    alert_count = 0

    try:
        while True:
            # =================================================================
            # Receive alert
            # =================================================================
            # recv_json() blocks until an alert arrives
            # All subscribers receive the same message

            alert = sub_socket.recv_json()
            alert_count += 1

            # Process the alert
            if alert.get("type") == "milestone":
                print()
                print("=" * 60)
                print(f"ALERT #{alert_count} RECEIVED!")
                print("=" * 60)
                print(f"  Video: {alert['title']}")
                print(f"  Milestone: {alert['milestone_formatted']} views")
                print(f"  Current: {alert['current_count']:,}")
                print(f"  From: {alert['collector']}")
                print(f"  Time: {alert['timestamp']}")
                print()
                print("  [Simulated Action]")
                print(
                    f"  -> Generating Short: '{alert['title']}' hits {alert['milestone_formatted']}!"
                )
                print(f"  -> Would call FFmpeg to create video")
                print(f"  -> Would upload to YouTube")
                print("=" * 60)
                print()
            else:
                print(f"[Alert Subscriber] Unknown alert type: {alert}")

    except KeyboardInterrupt:
        print(f"\n[Alert Subscriber] Received {alert_count} alerts total")

    finally:
        sub_socket.close()
        context.term()


# =============================================================================
# BONUS: MULTI-SUBSCRIBER DEMO
# =============================================================================


def run_twitter_bot(port: int = PUB_PORT):
    """
    Example of a second subscriber - a simulated Twitter bot.

    This demonstrates that PUB/SUB broadcasts to ALL subscribers.
    Run multiple subscribers and see them all receive the same alerts!
    """
    context = zmq.Context()

    sub_socket = context.socket(zmq.SUB)
    sub_socket.connect(f"tcp://127.0.0.1:{port}")
    sub_socket.setsockopt_string(zmq.SUBSCRIBE, "")

    print(f"[Twitter Bot] Connected and waiting for milestones...")

    try:
        while True:
            alert = sub_socket.recv_json()

            if alert.get("type") == "milestone":
                # Simulate tweet
                tweet = f"{alert['title']} just hit {alert['milestone_formatted']} views! #Milestone #Viral"
                print(f"[Twitter Bot] Would tweet: {tweet}")

    except KeyboardInterrupt:
        print("\n[Twitter Bot] Shutting down...")

    finally:
        sub_socket.close()
        context.term()


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("=" * 60)
        print("ZMQ Collector - Solution")
        print("=" * 60)
        print()
        print("This demonstrates ZMQ patterns for StreamWars:")
        print("- PUSH/PULL: Collectors push to aggregator")
        print("- PUB/SUB: Aggregator broadcasts milestone alerts")
        print()
        print("Usage (run each in a separate terminal):")
        print()
        print("  1. Start the aggregator:")
        print("     python sol02_zmq_collector.py aggregator")
        print()
        print("  2. Start one or more collectors:")
        print("     python sol02_zmq_collector.py collector youtube")
        print("     python sol02_zmq_collector.py collector spotify")
        print()
        print("  3. Start the alert subscriber:")
        print("     python sol02_zmq_collector.py alerts")
        print()
        print("  4. (Optional) Start additional subscribers:")
        print("     python sol02_zmq_collector.py twitter")
        print()
        print("Compare code length to sol01 - ZMQ is MUCH simpler!")
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == "aggregator":
        run_aggregator()

    elif mode == "collector":
        name = sys.argv[2] if len(sys.argv) > 2 else "collector1"
        run_collector(name)

    elif mode == "alerts":
        run_alert_subscriber()

    elif mode == "twitter":
        run_twitter_bot()

    else:
        print(f"Unknown mode: {mode}")
        print("Use: aggregator, collector, alerts, or twitter")
        sys.exit(1)
