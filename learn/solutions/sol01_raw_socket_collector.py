"""
SOLUTION: Raw socket version of StreamWars collector.

This solution demonstrates:
1. TCP server with threading for multiple connections
2. Message framing using length-prefix protocol
3. Proper handling of partial sends/receives
4. Reconnection logic with exponential backoff
5. Graceful error handling

Key lessons:
- Raw sockets require careful handling of message boundaries
- TCP is a stream protocol - you must implement your own framing
- Threading is needed for concurrent connections
- Reconnection logic is complex and error-prone

Run:
  Terminal 1: python sol01_raw_socket_collector.py server
  Terminal 2: python sol01_raw_socket_collector.py collector

After running this, you'll appreciate ZMQ's simplicity!
"""

import socket
import json
import sys
import time
import struct
import threading
from typing import Dict, Any, Optional


# =============================================================================
# MESSAGE FRAMING FUNCTIONS
# =============================================================================
# TCP is a stream protocol - it doesn't know where one message ends and another
# begins. We use a 4-byte length prefix to frame each JSON message.
# Format: [4-byte big-endian length][JSON bytes]


def send_framed_message(sock: socket.socket, data: Dict[str, Any]) -> bool:
    """
    Send a JSON message with length prefix framing.

    Protocol:
    1. Serialize data to JSON bytes
    2. Prepend 4-byte length (big-endian)
    3. Send all bytes, handling partial sends

    Returns True on success, False on failure.
    """
    try:
        # Step 1: Serialize to JSON
        json_bytes = json.dumps(data).encode("utf-8")

        # Step 2: Create length prefix (4 bytes, big-endian)
        # struct.pack('>I', ...) = unsigned int, big-endian
        length_prefix = struct.pack(">I", len(json_bytes))

        # Step 3: Combine into single message
        full_message = length_prefix + json_bytes

        # Step 4: Send with partial send handling
        # socket.send() doesn't guarantee all bytes are sent!
        total_sent = 0
        while total_sent < len(full_message):
            sent = sock.send(full_message[total_sent:])
            if sent == 0:
                # Connection closed by peer
                return False
            total_sent += sent

        return True

    except (BrokenPipeError, ConnectionResetError, OSError) as e:
        print(f"Send error: {e}")
        return False


def recv_exact(sock: socket.socket, num_bytes: int) -> Optional[bytes]:
    """
    Receive exactly num_bytes from socket.

    socket.recv() may return fewer bytes than requested!
    This function keeps receiving until we have all bytes.

    Returns None if connection is closed.
    """
    chunks = []
    bytes_received = 0

    while bytes_received < num_bytes:
        try:
            chunk = sock.recv(num_bytes - bytes_received)
            if not chunk:
                # Connection closed
                return None
            chunks.append(chunk)
            bytes_received += len(chunk)
        except (ConnectionResetError, OSError):
            return None

    return b"".join(chunks)


def recv_framed_message(sock: socket.socket) -> Optional[Dict[str, Any]]:
    """
    Receive a framed JSON message.

    Protocol:
    1. Read exactly 4 bytes (the length prefix)
    2. Unpack to get message length
    3. Read exactly `length` bytes (the JSON)
    4. Decode and return

    Returns None if connection is closed or error occurs.
    """
    # Step 1: Read the 4-byte length prefix
    length_bytes = recv_exact(sock, 4)
    if length_bytes is None:
        return None

    # Step 2: Unpack the length (big-endian unsigned int)
    message_length = struct.unpack(">I", length_bytes)[0]

    # Sanity check - reject suspiciously large messages
    if message_length > 10 * 1024 * 1024:  # 10MB max
        print(f"Message too large: {message_length} bytes")
        return None

    # Step 3: Read exactly `message_length` bytes
    json_bytes = recv_exact(sock, message_length)
    if json_bytes is None:
        return None

    # Step 4: Decode JSON
    try:
        return json.loads(json_bytes.decode("utf-8"))
    except json.JSONDecodeError as e:
        print(f"JSON decode error: {e}")
        return None


# =============================================================================
# AGGREGATOR (SERVER)
# =============================================================================


def handle_collector(client_sock: socket.socket, addr: tuple, collector_id: int):
    """
    Handle a single collector connection in a dedicated thread.

    This function runs in its own thread, allowing the server to
    handle multiple collectors simultaneously.
    """
    print(f"[Aggregator] Collector #{collector_id} connected from {addr}")

    message_count = 0

    try:
        while True:
            # Receive framed message
            data = recv_framed_message(client_sock)

            if data is None:
                # Connection closed
                print(f"[Aggregator] Collector #{collector_id} disconnected")
                break

            message_count += 1

            # Process the video update
            print(f"[Aggregator] Received from #{collector_id}:")
            print(f"  Video: {data.get('title', 'Unknown')}")
            print(f"  Views: {data.get('view_count', 0):,}")
            print(f"  (Message #{message_count})")

    except Exception as e:
        print(f"[Aggregator] Error handling collector #{collector_id}: {e}")

    finally:
        client_sock.close()
        print(f"[Aggregator] Closed connection to collector #{collector_id}")


def run_aggregator(port: int = 5560):
    """
    Run the aggregator server that:
    1. Listens for collector connections on the given port
    2. Accepts multiple connections using threads
    3. Receives video updates with proper framing
    4. Prints each update as it arrives
    """
    # Create TCP socket
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    # Allow address reuse (prevents "Address already in use" error)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    # Bind to all interfaces on the specified port
    server.bind(("127.0.0.1", port))

    # Listen for connections (backlog of 5)
    server.listen(5)

    print(f"[Aggregator] Listening on port {port}...")
    print(f"[Aggregator] Waiting for collectors to connect...")
    print(f"[Aggregator] Press Ctrl+C to stop")
    print()

    collector_count = 0

    try:
        while True:
            # Accept incoming connection (blocks until connection arrives)
            client_sock, addr = server.accept()

            collector_count += 1

            # Handle this collector in a new thread
            # This allows multiple collectors to connect simultaneously
            thread = threading.Thread(
                target=handle_collector,
                args=(client_sock, addr, collector_count),
                daemon=True,  # Thread will exit when main program exits
            )
            thread.start()

    except KeyboardInterrupt:
        print("\n[Aggregator] Shutting down...")

    finally:
        server.close()


# =============================================================================
# COLLECTOR (CLIENT)
# =============================================================================


class RawSocketCollector:
    """
    A collector that sends video updates to the aggregator using raw sockets.

    This class demonstrates all the complexity required for reliable
    communication with raw sockets:
    - Connection management with retry
    - Thread-safe sending
    - Proper message framing
    - Automatic reconnection on failure
    """

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.sock: Optional[socket.socket] = None
        self.connected = False
        self.send_lock = threading.Lock()  # Thread-safe sending

    def connect_with_retry(self, max_retries: int = 5) -> bool:
        """
        Connect to the aggregator with exponential backoff.

        If connection fails, wait progressively longer between retries:
        - Attempt 1: wait 1 second
        - Attempt 2: wait 2 seconds
        - Attempt 3: wait 4 seconds
        - etc.
        """
        for attempt in range(max_retries):
            try:
                # Create new socket
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

                # Attempt connection
                self.sock.connect((self.host, self.port))

                self.connected = True
                print(f"[Collector] Connected to aggregator on attempt {attempt + 1}")
                return True

            except ConnectionRefusedError:
                # Aggregator not running or not accepting connections
                wait_time = 2**attempt  # Exponential backoff
                print(f"[Collector] Connection refused, retrying in {wait_time}s...")
                time.sleep(wait_time)

            except Exception as e:
                print(f"[Collector] Connection error: {e}")
                wait_time = 2**attempt
                time.sleep(wait_time)

        print(f"[Collector] Failed to connect after {max_retries} attempts")
        return False

    def send_update(self, data: Dict[str, Any]) -> bool:
        """
        Send a video update with automatic reconnection.

        Thread-safe: uses a lock to prevent concurrent sends.
        """
        # Ensure we're connected
        if not self.connected:
            if not self.connect_with_retry():
                return False

        # Thread-safe sending
        with self.send_lock:
            # At this point, self.sock should be set (we connected above)
            assert self.sock is not None, "Socket should be connected"

            success = send_framed_message(self.sock, data)

            if not success:
                # Connection lost - try to reconnect
                print("[Collector] Connection lost, attempting reconnect...")
                self.connected = False

                if self.connect_with_retry():
                    # Retry the send (socket is definitely set now)
                    assert self.sock is not None
                    success = send_framed_message(self.sock, data)

            return success

    def close(self):
        """Close the connection."""
        if self.sock:
            self.sock.close()
            self.connected = False


def run_collector(port: int = 5560):
    """
    Run a collector that:
    1. Connects to the aggregator
    2. Sends fake video updates every 2 seconds
    3. Handles disconnection and reconnects automatically
    """
    # Sample video data (simulating YouTube API response)
    fake_videos = [
        {
            "video_id": "dQw4w9WgXcQ",
            "title": "Never Gonna Give You Up",
            "view_count": 1_500_000_000,
            "channel": "Rick Astley",
        },
        {
            "video_id": "kJQP7kiw5Fk",
            "title": "Despacito",
            "view_count": 8_500_000_000,
            "channel": "Luis Fonsi",
        },
        {
            "video_id": "9bZkp7q19f0",
            "title": "Gangnam Style",
            "view_count": 5_000_000_000,
            "channel": "PSY",
        },
    ]

    # Create collector
    collector = RawSocketCollector("127.0.0.1", port)

    print("[Collector] Starting video collection...")
    print("[Collector] Press Ctrl+C to stop")
    print()

    try:
        # Initial connection
        if not collector.connect_with_retry():
            print("[Collector] Could not connect to aggregator. Is it running?")
            print(
                "  Start the aggregator first: python sol01_raw_socket_collector.py server"
            )
            return

        # Main collection loop
        update_count = 0
        while True:
            for video in fake_videos:
                # Simulate view count increase
                video["view_count"] += 1_000_000

                # Add timestamp
                video["collected_at"] = time.strftime("%Y-%m-%d %H:%M:%S")

                # Send update
                update_count += 1
                print(f"[Collector] Sending update #{update_count}:")
                print(f"  Video: {video['title']}")
                print(f"  Views: {video['view_count']:,}")

                if collector.send_update(video):
                    print("  Status: Sent successfully")
                else:
                    print("  Status: FAILED to send")

                print()
                time.sleep(2)  # Wait 2 seconds between updates

    except KeyboardInterrupt:
        print("\n[Collector] Shutting down...")

    finally:
        collector.close()


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("=" * 60)
        print("Raw Socket Collector - Solution")
        print("=" * 60)
        print()
        print("This demonstrates the complexity of raw socket programming:")
        print("- Message framing with length prefixes")
        print("- Handling partial sends and receives")
        print("- Multi-threaded connection handling")
        print("- Reconnection with exponential backoff")
        print()
        print("Usage:")
        print("  Terminal 1: python sol01_raw_socket_collector.py server")
        print("  Terminal 2: python sol01_raw_socket_collector.py collector")
        print()
        print("Compare this ~300 lines to ZMQ's 3-line equivalent!")
        sys.exit(1)

    mode = sys.argv[1].lower()

    if mode == "server":
        run_aggregator()
    elif mode == "collector":
        run_collector()
    else:
        print(f"Unknown mode: {mode}")
        print("Use 'server' or 'collector'")
        sys.exit(1)
