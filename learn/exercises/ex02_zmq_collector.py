#!/usr/bin/env python3
"""
EXERCISE 2: ZMQ Collector with PUSH/PULL and PUB/SUB

=============================================================================
                          WHY THIS EXERCISE EXISTS
=============================================================================

Remember Exercise 1? All that code for:
- Message framing
- Partial send/recv handling  
- Threading for multiple connections
- Reconnection logic

Now do the same thing with ZMQ. Notice how much simpler it is.

ZMQ handles ALL of that complexity for you:
- Messages are atomic (no framing needed)
- send() always sends the complete message
- Multiple connections are handled automatically
- Reconnection is automatic and configurable

=============================================================================
                              THE SCENARIO
=============================================================================

Same as Exercise 1, but now we add ALERTS:

    PUSH/PULL (Data Collection):
    
        YouTube Collector [PUSH] ----\
                                      )----> [PULL] Aggregator
        Spotify Collector [PUSH] ----/
    
    PUB/SUB (Milestone Alerts):
    
        Aggregator [PUB] ----+----> [SUB] Short Generator
                             |
                             +----> [SUB] Twitter Bot
                             |
                             +----> [SUB] Dashboard

When a video crosses a milestone (1B, 5B, 10B views), the aggregator
publishes an alert that any number of subscribers can receive.

=============================================================================
                              ZMQ PATTERNS
=============================================================================

PUSH/PULL (Pipeline Pattern):
- PUSH sockets send messages (fire and forget)
- PULL sockets receive messages from any connected PUSH
- Load balancing is automatic (round-robin if multiple PULLers)
- Perfect for: collectors sending to aggregator

PUB/SUB (Publish-Subscribe Pattern):
- PUB sockets broadcast to all subscribers
- SUB sockets receive only messages they subscribe to
- Subscribers can filter by topic prefix
- Perfect for: alerts, notifications, real-time updates

=============================================================================
                             RUNNING THE EXERCISE
=============================================================================

Start in this order:

Terminal 1 (aggregator - must start first to bind ports):
    python ex02_zmq_collector.py aggregator

Terminal 2 (alert subscriber):
    python ex02_zmq_collector.py alerts

Terminal 3 (first collector):
    python ex02_zmq_collector.py collector youtube

Terminal 4 (second collector - see automatic load balancing!):
    python ex02_zmq_collector.py collector spotify

Watch how:
- Multiple collectors automatically connect
- Aggregator receives from all of them
- When view counts cross milestones, alerts fire
- Alert subscribers receive the notifications

=============================================================================
                                YOUR TASK
=============================================================================

Look for TODO comments below. Compare to Exercise 1 as you implement:

1. run_aggregator(): Set up PULL and PUB sockets
2. run_collector(): Set up PUSH socket
3. run_alert_subscriber(): Set up SUB socket

Notice how ZMQ eliminates:
- Manual message framing
- Threading for multiple connections
- Reconnection logic
- Partial send/recv handling

=============================================================================
"""

import zmq
import json
import sys
import time
import random
from typing import Dict, Any, List

# Configuration
PULL_PORT = 5560  # Aggregator pulls from collectors
PUB_PORT = 5561  # Aggregator publishes alerts


# =============================================================================
#                         HELPER FUNCTIONS (PROVIDED)
# =============================================================================


def log(component: str, message: str):
    """Pretty-print log messages."""
    timestamp = time.strftime("%H:%M:%S")
    print(f"[{timestamp}] [{component}] {message}")


def format_views(count: int) -> str:
    """Format view count with B/M suffix."""
    if count >= 1_000_000_000:
        return f"{count / 1_000_000_000:.2f}B"
    elif count >= 1_000_000:
        return f"{count / 1_000_000:.1f}M"
    else:
        return f"{count:,}"


def check_milestone(previous: int, current: int, milestones: List[int]) -> int:
    """
    Check if a milestone was crossed between previous and current counts.

    Returns the milestone that was crossed, or 0 if none.
    """
    for milestone in milestones:
        if previous < milestone <= current:
            return milestone
    return 0


# =============================================================================
#                        AGGREGATOR IMPLEMENTATION
# =============================================================================


def run_aggregator(pull_port: int = PULL_PORT, pub_port: int = PUB_PORT):
    """
    Aggregator that pulls from collectors and publishes alerts.

    This combines two ZMQ patterns:
    1. PULL socket: Receives video updates from all collectors
    2. PUB socket: Broadcasts milestone alerts to subscribers

    Compare this to the raw socket version:
    - No threading needed (ZMQ handles it)
    - No message framing (messages are atomic)
    - No reconnection logic (ZMQ reconnects automatically)
    """
    log("Aggregator", "Starting...")

    # Milestones we care about (in views)
    milestones = [
        1_000_000_000,  # 1 billion
        5_000_000_000,  # 5 billion
        9_000_000_000,  # 9 billion (Despacito approaching 10B!)
        10_000_000_000,  # 10 billion
    ]

    # Track previous counts to detect milestone crossings
    previous_counts: Dict[str, int] = {}

    # Create ZMQ context (one per application, typically)
    context = zmq.Context()

    # TODO: Create PULL socket to receive from collectors
    #
    # STEPS:
    # 1. Create a PULL socket: pull_socket = context.socket(zmq.PULL)
    # 2. Bind to all interfaces: pull_socket.bind(f"tcp://*:{pull_port}")
    #
    # HINT: bind() means "I'm the stable address, others connect to me"
    #       connect() means "I'll find the stable address and connect to it"

    pull_socket = None  # TODO: Replace with actual socket creation

    # TODO: Create PUB socket to broadcast alerts
    #
    # STEPS:
    # 1. Create a PUB socket: pub_socket = context.socket(zmq.PUB)
    # 2. Bind to all interfaces: pub_socket.bind(f"tcp://*:{pub_port}")

    pub_socket = None  # TODO: Replace with actual socket creation

    log("Aggregator", f"PULL socket bound to port {pull_port}")
    log("Aggregator", f"PUB socket bound to port {pub_port}")
    log("Aggregator", "Waiting for video updates...")

    try:
        while True:
            # TODO: Receive a video update from any collector
            #
            # HINT: update = pull_socket.recv_json()
            #
            # That's it! Compare to Exercise 1:
            # - No recv_exact() loop
            # - No length prefix parsing
            # - No JSON decoding (recv_json does it)

            update = None  # TODO: Replace with actual receive

            if update is None:
                time.sleep(0.1)  # Placeholder - remove when implemented
                continue

            video_id = update.get("video_id", "unknown")
            title = update.get("title", "Unknown Video")
            current_count = update.get("view_count", 0)
            collector = update.get("collector", "unknown")

            # Get previous count (default to 0 if first update)
            previous_count = previous_counts.get(video_id, 0)

            log("Aggregator", f"[{collector}] {title}: {format_views(current_count)}")

            # Check if we crossed a milestone
            milestone = check_milestone(previous_count, current_count, milestones)

            if milestone > 0:
                # MILESTONE CROSSED! Create and publish alert
                alert = {
                    "type": "milestone",
                    "video_id": video_id,
                    "title": title,
                    "milestone": milestone,
                    "milestone_formatted": format_views(milestone),
                    "current_count": current_count,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                }

                log(
                    "Aggregator",
                    f"MILESTONE! {title} just hit {format_views(milestone)}!",
                )

                # TODO: Publish the alert to all subscribers
                #
                # HINT: pub_socket.send_json(alert)
                #
                # All SUB sockets connected to this PUB will receive this message

                pass  # TODO: Replace with actual publish

            # Store current count for next comparison
            previous_counts[video_id] = current_count

    except KeyboardInterrupt:
        log("Aggregator", "Shutting down...")
    finally:
        if pull_socket:
            pull_socket.close()
        if pub_socket:
            pub_socket.close()
        context.term()


# =============================================================================
#                        COLLECTOR IMPLEMENTATION
# =============================================================================


def run_collector(name: str, port: int = PULL_PORT):
    """
    Collector that pushes video updates to the aggregator.

    Compare to Exercise 1:
    - No connect_with_retry() needed (ZMQ handles reconnection)
    - No message framing (send_json does everything)
    - No partial send handling

    If the aggregator isn't running when we start, ZMQ will:
    1. Queue messages locally
    2. Automatically connect when aggregator appears
    3. Send queued messages

    This is huge! No more ConnectionRefused crashes!
    """
    log(name, "Starting collector...")

    # Sample videos with view counts near milestones (to trigger alerts quickly)
    videos = [
        {
            "video_id": "dQw4w9WgXcQ",
            "title": "Never Gonna Give You Up",
            "view_count": 990_000_000,
        },
        {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_980_000_000},
        {
            "video_id": "9bZkp7q19f0",
            "title": "Gangnam Style",
            "view_count": 4_980_000_000,
        },
        {
            "video_id": "JGwWNGJdvx8",
            "title": "Shape of You",
            "view_count": 5_990_000_000,
        },
    ]

    context = zmq.Context()

    # TODO: Create PUSH socket to send to aggregator
    #
    # STEPS:
    # 1. Create a PUSH socket: socket = context.socket(zmq.PUSH)
    # 2. Connect to aggregator: socket.connect(f"tcp://127.0.0.1:{port}")
    #
    # HINT: connect() because the aggregator is the stable address
    #       We can call connect() even before aggregator is running!

    socket = None  # TODO: Replace with actual socket creation

    log(name, f"Connected to aggregator on port {port}")
    log(name, "Sending video updates every 2 seconds...")

    try:
        while True:
            for video in videos:
                # Simulate view count increase (random growth)
                video["view_count"] += random.randint(1_000_000, 20_000_000)

                # Create update message
                update = {
                    "video_id": video["video_id"],
                    "title": video["title"],
                    "view_count": video["view_count"],
                    "collector": name,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                }

                # TODO: Send the update to the aggregator
                #
                # HINT: socket.send_json(update)
                #
                # That's it! Compare to Exercise 1:
                # - No length prefix
                # - No json.dumps().encode()
                # - No sendall() loop

                pass  # TODO: Replace with actual send

                log(
                    name,
                    f"Sent: {video['title']} = {format_views(video['view_count'])}",
                )

            time.sleep(2)

    except KeyboardInterrupt:
        log(name, "Shutting down...")
    finally:
        if socket:
            socket.close()
        context.term()


# =============================================================================
#                      ALERT SUBSCRIBER IMPLEMENTATION
# =============================================================================


def run_alert_subscriber(port: int = PUB_PORT):
    """
    Subscribe to milestone alerts from the aggregator.

    PUB/SUB pattern allows:
    - Multiple subscribers to the same publisher
    - Topic-based filtering (subscribe to specific message types)
    - Late joiners (subscribers can connect after publisher)

    Note: PUB/SUB has a "slow joiner" issue - if subscriber connects
    after publisher starts, it might miss the first few messages.
    For production, use setsockopt with ZMQ_SUBSCRIBE and consider
    using XPUB/XSUB for subscription confirmation.
    """
    log("Subscriber", "Starting alert subscriber...")

    context = zmq.Context()

    # TODO: Create SUB socket to receive alerts
    #
    # STEPS:
    # 1. Create a SUB socket: socket = context.socket(zmq.SUB)
    # 2. Connect to aggregator: socket.connect(f"tcp://127.0.0.1:{port}")
    # 3. Subscribe to all messages: socket.setsockopt_string(zmq.SUBSCRIBE, "")
    #
    # HINT: The empty string "" means "subscribe to everything"
    #       You could use "milestone" to only get messages starting with that

    socket = None  # TODO: Replace with actual socket creation

    log("Subscriber", f"Connected to alert publisher on port {port}")
    log("Subscriber", "Waiting for milestone alerts...")
    log("Subscriber", "(Alerts fire when videos cross 1B, 5B, 9B, or 10B views)")

    try:
        while True:
            # TODO: Receive an alert
            #
            # HINT: alert = socket.recv_json()

            alert = None  # TODO: Replace with actual receive

            if alert is None:
                time.sleep(0.1)  # Placeholder - remove when implemented
                continue

            # Pretty-print the alert
            if alert.get("type") == "milestone":
                print("\n" + "=" * 60)
                print("MILESTONE ALERT!")
                print("=" * 60)
                print(f"  Video:     {alert.get('title', 'Unknown')}")
                print(f"  Milestone: {alert.get('milestone_formatted', 'Unknown')}")
                print(f"  Current:   {format_views(alert.get('current_count', 0))}")
                print(f"  Time:      {alert.get('timestamp', 'Unknown')}")
                print("=" * 60)
                print("\n  [In production: This would trigger Short generation!]\n")
            else:
                log("Subscriber", f"Received: {alert}")

    except KeyboardInterrupt:
        log("Subscriber", "Shutting down...")
    finally:
        if socket:
            socket.close()
        context.term()


# =============================================================================
#                                MAIN
# =============================================================================


def print_usage():
    """Print usage instructions."""
    print("""
ZMQ Collector Exercise
======================

This exercise shows how ZMQ simplifies the raw socket code from Exercise 1.
Same functionality, fraction of the code!

USAGE:
------
  Terminal 1 (start first):
    python ex02_zmq_collector.py aggregator
    
  Terminal 2 (alert subscriber):
    python ex02_zmq_collector.py alerts
    
  Terminal 3 (collector):
    python ex02_zmq_collector.py collector youtube
    
  Terminal 4 (another collector - watch load balancing!):
    python ex02_zmq_collector.py collector spotify

WHAT TO IMPLEMENT:
------------------
  1. run_aggregator(): Create PULL and PUB sockets
  2. run_collector(): Create PUSH socket, send updates
  3. run_alert_subscriber(): Create SUB socket, receive alerts

ZMQ PATTERNS USED:
------------------
  PUSH/PULL: Collectors push to aggregator (many-to-one)
  PUB/SUB:   Aggregator publishes alerts (one-to-many)

COMPARE TO EXERCISE 1:
----------------------
  Raw sockets: ~100+ lines of careful code
  ZMQ version: ~30 lines, and it handles:
    - Message framing automatically
    - Multiple connections automatically
    - Reconnection automatically
    - Partial sends automatically
""")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == "aggregator":
        run_aggregator()
    elif mode == "collector":
        name = sys.argv[2] if len(sys.argv) > 2 else "collector1"
        run_collector(name)
    elif mode == "alerts":
        run_alert_subscriber()
    else:
        print(f"Unknown mode: {mode}")
        print_usage()
        sys.exit(1)
