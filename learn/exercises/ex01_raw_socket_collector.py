#!/usr/bin/env python3
"""
EXERCISE 1: Raw Socket Collector/Aggregator

=============================================================================
                          WHY THIS EXERCISE EXISTS
=============================================================================

This exercise makes you build a data collection system using RAW SOCKETS.
It will be painful. That's the point.

After completing this, you'll understand:
- Why message framing is hard (TCP is a stream, not messages)
- Why handling multiple connections is complex
- Why reconnection logic is tedious
- Why ZMQ exists!

This is what YouTubeCollector would look like WITHOUT ZMQ.

=============================================================================
                              THE SCENARIO
=============================================================================

StreamWars needs to collect YouTube view counts from multiple collectors
and aggregate them in a central server:

    YouTube Collector 1 ----\
                             )--> Aggregator --> Process updates
    YouTube Collector 2 ----/

Each collector sends video updates like:
    {"video_id": "dQw4w9WgXcQ", "title": "Never Gonna Give You Up", "view_count": 1500000000}

The aggregator must:
1. Accept connections from multiple collectors
2. Receive updates correctly (handle message framing!)
3. Print each update as it arrives

=============================================================================
                              THE PROBLEMS
=============================================================================

RAW SOCKET PAIN POINTS you'll encounter:

1. MESSAGE FRAMING: TCP is a byte stream, not a message stream.
   - You send: {"video": "A"} then {"video": "B"}
   - You might receive: {"video": "A"}{"vi     (then later)     deo": "B"}
   - Solution: Prefix each message with its length (4 bytes)

2. PARTIAL READS/WRITES: recv() and send() don't guarantee full data.
   - send(100_000 bytes) might only send 65_000
   - recv(4096) might return less than 4096 even if more is coming
   - Solution: Loop until you have exactly what you need

3. BLOCKING I/O: recv() blocks forever waiting for data.
   - What if you need to handle 3 collectors?
   - Solution: Use threads (or async, but threads are simpler here)

4. CONNECTION MANAGEMENT: What if the aggregator isn't running?
   - Raw socket: ConnectionRefused, crash!
   - Solution: Retry with exponential backoff

=============================================================================
                             RUNNING THE EXERCISE
=============================================================================

Terminal 1 (start the aggregator first):
    python ex01_raw_socket_collector.py server

Terminal 2 (start a collector):
    python ex01_raw_socket_collector.py collector

Terminal 3 (optional - start another collector):
    python ex01_raw_socket_collector.py collector

Watch the aggregator receive updates from multiple collectors!

=============================================================================
                                YOUR TASK
=============================================================================

Look for TODO comments below. Implement:
1. send_framed_message() - Send JSON with length prefix
2. recv_framed_message() - Receive a complete framed message
3. run_aggregator() - Accept connections and handle them
4. run_collector() - Connect and send updates

HINTS:
- Message format: [4-byte length (big endian)][JSON bytes]
- Use int.to_bytes(4, 'big') to encode length
- Use int.from_bytes(data, 'big') to decode length
- Use threading.Thread for handling multiple connections

=============================================================================
"""

import socket
import json
import sys
import time
import threading
from typing import Dict, Any, Optional

# Configuration
HOST = "127.0.0.1"
PORT = 5560


# =============================================================================
#                         HELPER FUNCTIONS (PROVIDED)
# =============================================================================


def create_server_socket(host: str, port: int) -> socket.socket:
    """Create and configure a server socket. This is provided for you."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # SO_REUSEADDR allows reusing the port immediately after the program exits
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(5)  # Queue up to 5 connection requests
    return server


def create_client_socket() -> socket.socket:
    """Create a client socket. This is provided for you."""
    return socket.socket(socket.AF_INET, socket.SOCK_STREAM)


def log(component: str, message: str):
    """Pretty-print log messages."""
    timestamp = time.strftime("%H:%M:%S")
    print(f"[{timestamp}] [{component}] {message}")


# =============================================================================
#                        FRAMING FUNCTIONS (YOU IMPLEMENT)
# =============================================================================


def recv_exact(sock: socket.socket, num_bytes: int) -> Optional[bytes]:
    """
    Receive EXACTLY num_bytes from the socket.

    This is necessary because recv() might return fewer bytes than requested,
    even if more data is coming. We need to loop until we have everything.

    Args:
        sock: The socket to receive from
        num_bytes: The exact number of bytes to receive

    Returns:
        bytes: Exactly num_bytes of data

    Raises:
        ConnectionError: If the connection is closed before receiving all bytes
    """
    # TODO: Implement this function
    #
    # STEPS:
    # 1. Create a bytearray to accumulate received data
    # 2. Loop while len(data) < num_bytes:
    #    a. Call sock.recv() for the remaining bytes needed
    #    b. If recv returns empty bytes, connection was closed - raise error
    #    c. Append received bytes to your accumulator
    # 3. Return the complete data as bytes
    #
    # HINT: remaining = num_bytes - len(data)
    # HINT: chunk = sock.recv(remaining)
    # HINT: if not chunk: raise ConnectionError("Connection closed")

    pass  # Remove this and implement


def send_framed_message(sock: socket.socket, data: Dict[str, Any]) -> None:
    """
    Send a JSON message with length-prefix framing.

    Frame format:
        [4 bytes: message length (big endian unsigned int)]
        [N bytes: JSON message]

    Why framing? TCP is a stream protocol - it doesn't know where one
    message ends and another begins. By prefixing each message with its
    length, the receiver knows exactly how many bytes to read.

    Args:
        sock: The socket to send on
        data: A dictionary to serialize and send as JSON

    Example:
        data = {"video_id": "abc", "view_count": 1000}
        # Serializes to: b'{"video_id": "abc", "view_count": 1000}'
        # Length: 38 bytes
        # Sends: [0x00, 0x00, 0x00, 0x26] + json_bytes
    """
    # TODO: Implement this function
    #
    # STEPS:
    # 1. Serialize the data dictionary to JSON bytes
    #    HINT: json_bytes = json.dumps(data).encode('utf-8')
    #
    # 2. Create the length prefix (4 bytes, big endian)
    #    HINT: length_prefix = len(json_bytes).to_bytes(4, 'big')
    #
    # 3. Concatenate length prefix + json bytes
    #
    # 4. Send the complete message (handle partial sends!)
    #    HINT: sock.sendall(message) handles partial sends for you
    #    (Or use a loop with sock.send() if you want to understand it better)

    pass  # Remove this and implement


def recv_framed_message(sock: socket.socket) -> Optional[Dict[str, Any]]:
    """
    Receive a complete framed JSON message.

    Frame format:
        [4 bytes: message length (big endian unsigned int)]
        [N bytes: JSON message]

    Args:
        sock: The socket to receive from

    Returns:
        The deserialized JSON data as a dictionary,
        or None if the connection was closed

    Raises:
        json.JSONDecodeError: If the received data is not valid JSON
    """
    # TODO: Implement this function
    #
    # STEPS:
    # 1. Receive exactly 4 bytes (the length prefix)
    #    HINT: Use recv_exact(sock, 4)
    #    HINT: Catch ConnectionError and return None
    #
    # 2. Decode the length (big endian unsigned int)
    #    HINT: length = int.from_bytes(length_bytes, 'big')
    #
    # 3. Receive exactly `length` bytes (the JSON message)
    #    HINT: Use recv_exact(sock, length)
    #
    # 4. Decode JSON and return the dictionary
    #    HINT: return json.loads(json_bytes.decode('utf-8'))

    pass  # Remove this and implement


# =============================================================================
#                        AGGREGATOR (SERVER) IMPLEMENTATION
# =============================================================================


def handle_collector(client_sock: socket.socket, addr: tuple, collector_id: int):
    """
    Handle a single collector connection in its own thread.

    This function runs in a dedicated thread for each connected collector.
    It receives framed messages and logs them until the connection closes.

    Args:
        client_sock: The socket for this collector connection
        addr: The (host, port) tuple of the collector
        collector_id: A numeric ID for logging purposes
    """
    collector_name = f"Collector-{collector_id}"
    log("Aggregator", f"New connection from {addr} (assigned: {collector_name})")

    try:
        while True:
            # TODO: Receive a framed message
            # HINT: message = recv_framed_message(client_sock)

            # TODO: Check if connection was closed (message is None)
            # HINT: if message is None: break

            # TODO: Log the received message
            # HINT: log("Aggregator", f"[{collector_name}] {message}")

            # For now, just placeholder:
            pass  # Remove this when you implement

    except Exception as e:
        log("Aggregator", f"Error handling {collector_name}: {e}")
    finally:
        client_sock.close()
        log("Aggregator", f"{collector_name} disconnected")


def run_aggregator(port: int = PORT):
    """
    Run the aggregator server.

    The aggregator:
    1. Listens for collector connections
    2. Spawns a thread for each collector
    3. Receives and logs video updates

    This demonstrates the complexity of handling multiple connections
    with raw sockets - you need explicit threading!
    """
    log("Aggregator", f"Starting on port {port}...")

    server = create_server_socket(HOST, port)
    log("Aggregator", f"Listening on {HOST}:{port}")
    log("Aggregator", "Waiting for collectors to connect...")

    collector_count = 0

    try:
        while True:
            # TODO: Accept a new connection
            # HINT: client_sock, addr = server.accept()

            # TODO: Increment collector count
            # HINT: collector_count += 1

            # TODO: Create and start a thread to handle this collector
            # HINT:
            # thread = threading.Thread(
            #     target=handle_collector,
            #     args=(client_sock, addr, collector_count),
            #     daemon=True  # Thread dies when main program exits
            # )
            # thread.start()

            # For now, just placeholder:
            pass  # Remove this when you implement

    except KeyboardInterrupt:
        log("Aggregator", "Shutting down...")
    finally:
        server.close()


# =============================================================================
#                        COLLECTOR (CLIENT) IMPLEMENTATION
# =============================================================================


def connect_with_retry(host: str, port: int, max_retries: int = 5) -> socket.socket:
    """
    Connect to the aggregator with exponential backoff retry.

    If the aggregator isn't running, we get ConnectionRefused.
    This function retries with increasing delays: 1s, 2s, 4s, 8s, 16s

    Args:
        host: Aggregator hostname
        port: Aggregator port
        max_retries: Maximum number of connection attempts

    Returns:
        Connected socket

    Raises:
        ConnectionError: If all retries are exhausted
    """
    for attempt in range(max_retries):
        try:
            sock = create_client_socket()
            sock.connect((host, port))
            log("Collector", f"Connected to aggregator on attempt {attempt + 1}")
            return sock
        except ConnectionRefusedError:
            wait_time = 2**attempt  # Exponential backoff: 1, 2, 4, 8, 16 seconds
            log(
                "Collector",
                f"Connection refused. Retrying in {wait_time}s... (attempt {attempt + 1}/{max_retries})",
            )
            time.sleep(wait_time)

    raise ConnectionError(
        f"Could not connect to {host}:{port} after {max_retries} attempts"
    )


def run_collector(port: int = PORT):
    """
    Run a collector that sends fake video updates.

    The collector:
    1. Connects to the aggregator (with retry)
    2. Sends video updates every 2 seconds
    3. Handles disconnection and reconnects

    This demonstrates the reconnection logic you need with raw sockets.
    """
    # Fake video data (simulating YouTube API responses)
    videos = [
        {
            "video_id": "dQw4w9WgXcQ",
            "title": "Never Gonna Give You Up",
            "view_count": 1_500_000_000,
        },
        {"video_id": "kJQP7kiw5Fk", "title": "Despacito", "view_count": 8_500_000_000},
        {
            "video_id": "9bZkp7q19f0",
            "title": "Gangnam Style",
            "view_count": 5_000_000_000,
        },
        {
            "video_id": "JGwWNGJdvx8",
            "title": "Shape of You",
            "view_count": 6_200_000_000,
        },
    ]

    log("Collector", "Starting...")

    sock = None
    video_index = 0

    while True:
        try:
            # Connect if not connected
            if sock is None:
                sock = connect_with_retry(HOST, port)

            # Get next video and simulate view count increase
            video = videos[video_index].copy()  # Copy to avoid modifying original
            video["view_count"] += int(time.time()) % 10_000_000  # Fake increase
            video["timestamp"] = time.strftime("%Y-%m-%d %H:%M:%S")

            # TODO: Send the video update using send_framed_message
            # HINT: send_framed_message(sock, video)

            log("Collector", f"Sent: {video['title']} = {video['view_count']:,} views")

            # Move to next video (round-robin)
            video_index = (video_index + 1) % len(videos)

            # Wait before sending next update
            time.sleep(2)

        except (BrokenPipeError, ConnectionResetError, ConnectionError) as e:
            log("Collector", f"Connection lost: {e}")
            if sock:
                sock.close()
            sock = None
            log("Collector", "Will attempt to reconnect...")
            time.sleep(1)

        except KeyboardInterrupt:
            log("Collector", "Shutting down...")
            if sock:
                sock.close()
            break


# =============================================================================
#                                MAIN
# =============================================================================


def print_usage():
    """Print usage instructions."""
    print("""
Raw Socket Collector Exercise
=============================

This exercise teaches you why ZMQ exists by making you feel the pain
of implementing a multi-client server with raw sockets.

USAGE:
------
  Terminal 1 (start first):
    python ex01_raw_socket_collector.py server
    
  Terminal 2:
    python ex01_raw_socket_collector.py collector
    
  Terminal 3 (optional - more collectors):
    python ex01_raw_socket_collector.py collector

WHAT TO IMPLEMENT:
------------------
  1. recv_exact()         - Receive exactly N bytes
  2. send_framed_message() - Send JSON with length prefix
  3. recv_framed_message() - Receive a complete framed message
  4. Complete TODOs in run_aggregator() and handle_collector()
  5. Complete TODOs in run_collector()

AFTER COMPLETING:
-----------------
  Compare your ~100+ lines of careful socket code to the ZMQ version
  in exercise 2, which does the same thing in ~20 lines!
""")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print_usage()
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == "server":
        run_aggregator()
    elif mode == "collector":
        run_collector()
    else:
        print(f"Unknown mode: {mode}")
        print_usage()
        sys.exit(1)
