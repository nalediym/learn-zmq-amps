"""
MockAMPS - A functional mock of 60East AMPS for learning and development.

This provides the key AMPS features without requiring the commercial server:
- SOW (State of World) - current value cache
- Transaction Log - message history
- Content Filtering - server-side filters
- Pub/Sub - subscriptions with callbacks

Usage:
    from helpers.mock_amps import MockAMPS

    amps = MockAMPS("my-client")
    amps.connect("tcp://localhost:9007/amps/json")

    # Publish
    amps.publish("videos", {"video_id": "abc", "view_count": 1000000})

    # Query SOW
    for msg in amps.sow("videos"):
        print(msg.get_data())

    # Subscribe with filter
    amps.subscribe("videos", callback=my_handler, filter="/view_count > 1000000")
"""

import json
import threading
import time
import re
import fnmatch
from datetime import datetime
from typing import Dict, Any, List, Optional, Callable, Iterator
from dataclasses import dataclass, field
from collections import defaultdict
import logging

logger = logging.getLogger(__name__)


@dataclass
class MockMessage:
    """Represents an AMPS message."""

    data: str
    topic: str
    command: str = "publish"
    timestamp: datetime = field(default_factory=datetime.utcnow)
    bookmark: Optional[str] = None
    sow_key: Optional[str] = None

    def get_data(self) -> str:
        """Get message data as string."""
        return self.data

    def get_data_json(self) -> Dict[str, Any]:
        """Get message data as parsed JSON."""
        return json.loads(self.data)

    def get_topic(self) -> str:
        """Get message topic."""
        return self.topic

    def get_command(self) -> str:
        """Get message command (sow, publish, etc.)."""
        return self.command

    def get_timestamp(self) -> datetime:
        """Get message timestamp."""
        return self.timestamp

    def get_bookmark(self) -> Optional[str]:
        """Get message bookmark for replay."""
        return self.bookmark


class ContentFilter:
    """
    Simple content filter parser for AMPS-style filters.

    Supports:
    - /field > value
    - /field < value
    - /field = value
    - /field >= value
    - /field <= value
    - /field != value
    - AND, OR combinations
    """

    def __init__(self, filter_expr: str):
        self.filter_expr = filter_expr.strip() if filter_expr else ""

    def matches(self, data: Dict[str, Any]) -> bool:
        """Check if data matches the filter expression."""
        if not self.filter_expr:
            return True

        try:
            return self._evaluate(self.filter_expr, data)
        except Exception as e:
            logger.warning(f"Filter evaluation error: {e}")
            return False

    def _evaluate(self, expr: str, data: Dict[str, Any]) -> bool:
        """Evaluate a filter expression against data."""
        expr = expr.strip()

        # Handle AND
        if " AND " in expr.upper():
            parts = re.split(r"\s+AND\s+", expr, flags=re.IGNORECASE)
            return all(self._evaluate(p, data) for p in parts)

        # Handle OR
        if " OR " in expr.upper():
            parts = re.split(r"\s+OR\s+", expr, flags=re.IGNORECASE)
            return any(self._evaluate(p, data) for p in parts)

        # Parse single condition: /field op value
        match = re.match(r"/(\w+)\s*(>=|<=|!=|>|<|=)\s*(.+)", expr)
        if not match:
            return True  # Invalid filter = match all

        field, op, value = match.groups()
        value = value.strip().strip("'\"")

        # Get field value from data
        field_value = data.get(field)
        if field_value is None:
            return False

        # Try numeric comparison
        try:
            value_num = float(value)
            field_num = float(field_value)

            if op == ">":
                return field_num > value_num
            elif op == "<":
                return field_num < value_num
            elif op == ">=":
                return field_num >= value_num
            elif op == "<=":
                return field_num <= value_num
            elif op == "=":
                return field_num == value_num
            elif op == "!=":
                return field_num != value_num
        except (ValueError, TypeError):
            pass

        # String comparison
        field_str = str(field_value)
        if op == "=":
            return field_str == value
        elif op == "!=":
            return field_str != value

        return False


class MockAMPS:
    """
    Mock implementation of AMPS client for learning and development.

    Provides functional implementations of:
    - SOW (State of World)
    - Transaction Log
    - Content Filtering
    - Pub/Sub with callbacks
    """

    def __init__(self, client_name: str = "mock-client"):
        self.client_name = client_name
        self.connected = False
        self.uri = None

        # State of World: topic -> {sow_key -> message}
        self._sow: Dict[str, Dict[str, MockMessage]] = defaultdict(dict)

        # Transaction Log: topic -> [messages]
        self._tlog: Dict[str, List[MockMessage]] = defaultdict(list)

        # Subscriptions: topic -> [(filter, callback)]
        self._subscriptions: Dict[str, List[tuple]] = defaultdict(list)

        # Bookmark counter for replay
        self._bookmark_counter = 0

        # Lock for thread safety
        self._lock = threading.RLock()

        logger.info(f"MockAMPS client '{client_name}' created")

    def connect(self, uri: str = "tcp://localhost:9007/amps/json") -> bool:
        """Connect to AMPS server (simulated)."""
        self.uri = uri
        self.connected = True
        logger.info(f"MockAMPS connected to {uri}")
        return True

    def disconnect(self) -> None:
        """Disconnect from AMPS server."""
        self.connected = False
        logger.info("MockAMPS disconnected")

    def publish(self, topic: str, data: Any, sow_key: Optional[str] = None) -> None:
        """
        Publish a message to a topic.

        Args:
            topic: Topic name (e.g., "videos")
            data: Message data (dict or string)
            sow_key: Optional SOW key for state tracking
        """
        if not self.connected:
            raise RuntimeError("Not connected to AMPS")

        # Convert data to string if needed
        if isinstance(data, dict):
            data_str = json.dumps(data)
            data_dict = data
        else:
            data_str = str(data)
            try:
                data_dict = json.loads(data_str)
            except json.JSONDecodeError:
                data_dict = {}

        with self._lock:
            # Generate bookmark
            self._bookmark_counter += 1
            bookmark = f"{self._bookmark_counter:012d}"

            # Create message
            message = MockMessage(
                data=data_str,
                topic=topic,
                command="publish",
                bookmark=bookmark,
                sow_key=sow_key,
            )

            # Determine SOW key
            if sow_key:
                # Parse SOW key expression like "/video_id='abc'"
                match = re.match(r"/(\w+)='?([^']+)'?", sow_key)
                if match:
                    key_field, key_value = match.groups()
                    actual_key = key_value
                else:
                    actual_key = sow_key
            else:
                # Try to use common key fields
                for key_field in ["video_id", "channel_id", "artist_id", "id"]:
                    if key_field in data_dict:
                        actual_key = str(data_dict[key_field])
                        break
                else:
                    actual_key = bookmark

            # Update SOW
            self._sow[topic][actual_key] = message

            # Append to Transaction Log
            self._tlog[topic].append(message)

            # Notify subscribers
            self._notify_subscribers(topic, message, data_dict)

        logger.debug(f"Published to {topic}: {data_str[:100]}...")

    def _notify_subscribers(
        self, topic: str, message: MockMessage, data_dict: Dict[str, Any]
    ) -> None:
        """Notify matching subscribers of a new message."""
        # Check exact topic match
        for sub_topic, subscribers in self._subscriptions.items():
            if self._topic_matches(topic, sub_topic):
                for filter_expr, callback in subscribers:
                    content_filter = ContentFilter(filter_expr)
                    if content_filter.matches(data_dict):
                        try:
                            callback(message)
                        except Exception as e:
                            logger.error(f"Subscriber callback error: {e}")

    def _topic_matches(self, actual: str, pattern: str) -> bool:
        """Check if actual topic matches subscription pattern."""
        # Handle wildcards: + matches one level, * matches any
        pattern_regex = pattern.replace("+", "[^/]+").replace("*", ".*")
        return bool(re.match(f"^{pattern_regex}$", actual))

    def sow(
        self,
        topic: str,
        filter_expr: Optional[str] = None,
        order_by: Optional[str] = None,
        top_n: Optional[int] = None,
    ) -> Iterator[MockMessage]:
        """
        Query State of World (current values).

        Args:
            topic: Topic pattern (can include + wildcard)
            filter_expr: Content filter expression
            order_by: Field to sort by (e.g., "/view_count DESC")
            top_n: Limit number of results

        Yields:
            MockMessage objects with command="sow"
        """
        if not self.connected:
            raise RuntimeError("Not connected to AMPS")

        results = []
        content_filter = ContentFilter(filter_expr)

        with self._lock:
            # Find matching topics
            for sow_topic, messages in self._sow.items():
                if self._topic_matches(sow_topic, topic):
                    for key, msg in messages.items():
                        try:
                            data_dict = json.loads(msg.data)
                            if content_filter.matches(data_dict):
                                # Create SOW response message
                                sow_msg = MockMessage(
                                    data=msg.data,
                                    topic=msg.topic,
                                    command="sow",
                                    timestamp=msg.timestamp,
                                    bookmark=msg.bookmark,
                                )
                                results.append((sow_msg, data_dict))
                        except json.JSONDecodeError:
                            continue

        # Sort if requested
        if order_by:
            match = re.match(r"/(\w+)\s*(DESC|ASC)?", order_by, re.IGNORECASE)
            if match:
                field = match.group(1)
                desc = match.group(2) and match.group(2).upper() == "DESC"
                results.sort(key=lambda x: x[1].get(field, 0), reverse=desc)

        # Limit if requested
        if top_n:
            results = results[:top_n]

        # Yield messages
        for msg, _ in results:
            yield msg

    def subscribe(
        self,
        topic: str,
        callback: Callable[[MockMessage], None],
        filter_expr: Optional[str] = None,
    ) -> str:
        """
        Subscribe to a topic with optional filter.

        Args:
            topic: Topic pattern
            callback: Function called for each matching message
            filter_expr: Content filter expression

        Returns:
            Subscription ID
        """
        if not self.connected:
            raise RuntimeError("Not connected to AMPS")

        sub_id = f"sub_{topic}_{len(self._subscriptions[topic])}"

        with self._lock:
            self._subscriptions[topic].append((filter_expr or "", callback))

        logger.info(f"Subscribed to {topic} with filter: {filter_expr}")
        return sub_id

    def sow_and_subscribe(
        self,
        topic: str,
        callback: Callable[[MockMessage], None],
        filter_expr: Optional[str] = None,
        options: Optional[str] = None,
    ) -> str:
        """
        Atomically get SOW and subscribe to updates.

        Args:
            topic: Topic pattern
            callback: Function called for each message
            filter_expr: Content filter
            options: AMPS options (e.g., "oof" for out-of-focus)

        Returns:
            Subscription ID
        """
        # First, send all SOW messages
        for msg in self.sow(topic, filter_expr):
            callback(msg)

        # Then subscribe for updates
        return self.subscribe(topic, callback, filter_expr)

    def query_history(
        self,
        topic: str,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        filter_expr: Optional[str] = None,
    ) -> Iterator[MockMessage]:
        """
        Query transaction log for historical messages.

        Args:
            topic: Topic to query
            start_time: Start of time range
            end_time: End of time range
            filter_expr: Content filter

        Yields:
            Historical messages
        """
        if not self.connected:
            raise RuntimeError("Not connected to AMPS")

        content_filter = ContentFilter(filter_expr)

        with self._lock:
            messages = self._tlog.get(topic, [])

            for msg in messages:
                # Time filter
                if start_time and msg.timestamp < start_time:
                    continue
                if end_time and msg.timestamp > end_time:
                    continue

                # Content filter
                try:
                    data_dict = json.loads(msg.data)
                    if content_filter.matches(data_dict):
                        yield msg
                except json.JSONDecodeError:
                    continue

    def delta_subscribe(
        self,
        topic: str,
        callback: Callable[[MockMessage], None],
        filter_expr: Optional[str] = None,
    ) -> str:
        """
        Subscribe to changes only (delta updates).

        In real AMPS, this only sends messages when values actually change.
        In MockAMPS, we track previous values and only notify on change.
        """
        previous_values: Dict[str, str] = {}

        def delta_callback(msg: MockMessage):
            try:
                data = json.loads(msg.data)
                key = None
                for k in ["video_id", "channel_id", "artist_id", "id"]:
                    if k in data:
                        key = str(data[k])
                        break

                if key:
                    current = msg.data
                    if previous_values.get(key) != current:
                        previous_values[key] = current
                        callback(msg)
                else:
                    callback(msg)
            except json.JSONDecodeError:
                callback(msg)

        return self.subscribe(topic, delta_callback, filter_expr)

    def get_stats(self) -> Dict[str, Any]:
        """Get MockAMPS statistics."""
        with self._lock:
            return {
                "client_name": self.client_name,
                "connected": self.connected,
                "uri": self.uri,
                "sow_topics": len(self._sow),
                "sow_total_records": sum(len(v) for v in self._sow.values()),
                "tlog_topics": len(self._tlog),
                "tlog_total_messages": sum(len(v) for v in self._tlog.values()),
                "active_subscriptions": sum(
                    len(v) for v in self._subscriptions.values()
                ),
            }

    def clear(self) -> None:
        """Clear all data (for testing)."""
        with self._lock:
            self._sow.clear()
            self._tlog.clear()
            self._subscriptions.clear()
            self._bookmark_counter = 0
        logger.info("MockAMPS data cleared")


# Convenience function
def create_client(name: str = "streamwars") -> MockAMPS:
    """Create and connect a MockAMPS client."""
    client = MockAMPS(name)
    client.connect()
    return client


# Test code
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    print("=" * 60)
    print("MockAMPS Test")
    print("=" * 60)

    # Create client
    amps = MockAMPS("test-client")
    amps.connect("tcp://localhost:9007/amps/json")

    # Test publish
    print("\n--- Publishing test data ---")
    amps.publish(
        "videos",
        {"video_id": "despacito", "title": "Despacito", "view_count": 8_500_000_000},
    )
    amps.publish(
        "videos",
        {
            "video_id": "shape_of_you",
            "title": "Shape of You",
            "view_count": 6_000_000_000,
        },
    )
    amps.publish(
        "videos",
        {"video_id": "gangnam", "title": "Gangnam Style", "view_count": 5_000_000_000},
    )

    # Test SOW query
    print("\n--- SOW Query (all videos) ---")
    for msg in amps.sow("videos"):
        data = msg.get_data_json()
        print(f"  {data['title']}: {data['view_count']:,} views")

    # Test filtered query
    print("\n--- SOW Query (views > 5.5B) ---")
    for msg in amps.sow("videos", filter_expr="/view_count > 5500000000"):
        data = msg.get_data_json()
        print(f"  {data['title']}: {data['view_count']:,} views")

    # Test sorted query
    print("\n--- SOW Query (top 2 by views) ---")
    for msg in amps.sow("videos", order_by="/view_count DESC", top_n=2):
        data = msg.get_data_json()
        print(f"  {data['title']}: {data['view_count']:,} views")

    # Test subscription
    print("\n--- Testing subscription ---")

    def on_update(msg):
        data = msg.get_data_json()
        print(
            f"  [UPDATE] {data.get('title', 'unknown')}: {data.get('view_count', 0):,}"
        )

    amps.subscribe("videos", on_update, filter_expr="/view_count > 9000000000")

    # This should trigger the subscription
    print("  Publishing update that crosses 9B threshold...")
    amps.publish(
        "videos",
        {
            "video_id": "despacito",
            "title": "Despacito",
            "view_count": 9_100_000_000,  # Crossed 9B!
        },
    )

    # This should NOT trigger (below threshold)
    print("  Publishing update below threshold...")
    amps.publish(
        "videos",
        {"video_id": "gangnam", "title": "Gangnam Style", "view_count": 5_100_000_000},
    )

    # Stats
    print("\n--- Stats ---")
    stats = amps.get_stats()
    for k, v in stats.items():
        print(f"  {k}: {v}")

    print("\n" + "=" * 60)
    print("MockAMPS test complete!")
    print("=" * 60)
