# ZeroMQ + AMPS: A High-Performance Messaging Stack for Python

## Executive Summary

ZeroMQ and AMPS are complementary technologies that, when combined, create a messaging architecture capable of handling the most demanding real-time data processing scenarios. This combination is particularly powerful in financial services, IoT, real-time analytics, and gaming systems where both ultra-low latency and data persistence are critical.

---

## 1. Complementary Strengths

### What ZeroMQ Brings to the Table

| Capability | Description |
|------------|-------------|
| **Zero-Broker Architecture** | No central message broker required; sockets connect directly N-to-N |
| **Ultra-Low Latency** | Sub-microsecond messaging for in-process, microseconds for TCP |
| **Flexible Topologies** | Built-in patterns: PUB/SUB, REQ/REP, PUSH/PULL, DEALER/ROUTER |
| **Transport Agnostic** | inproc, IPC, TCP, UDP, multicast (PGM/EPGM), WebSocket |
| **Lightweight** | Embeddable library, minimal resource footprint |
| **Language Polyglot** | Native bindings for 28+ languages including Python (pyzmq) |
| **No Dependencies** | Self-contained, no external services needed |

```python
# ZeroMQ Example: Simple PUB/SUB
import zmq

context = zmq.Context()
publisher = context.socket(zmq.PUB)
publisher.bind("tcp://*:5555")

# Subscribers connect and receive messages with zero broker overhead
```

### What AMPS Brings to the Table

| Capability | Description |
|------------|-------------|
| **State of the World (SOW)** | Queryable current-value cache for any topic; instant state retrieval |
| **Transaction Log** | Full message persistence with replay capability |
| **Content Filtering** | SQL-92 predicates + XPath for precise message routing |
| **Aggregation/CEP** | Real-time computation across topics and message types |
| **Historical Query** | Query any point in time from the transaction log |
| **Message Queues** | Competitive consumption with configurable delivery guarantees |
| **Built-in Replication** | Active-active and active-passive HA configurations |
| **Enterprise Security** | Content-aware entitlements, SSL/TLS, field-level access control |

```python
# AMPS Example: SOW Query + Subscribe
import AMPS

client = AMPS.Client("my-client")
client.connect("tcp://amps-server:9007/amps/json")

# Atomic query + subscribe: get current state AND future updates
for message in client.sow_and_subscribe("orders", "/status = 'OPEN'"):
    print(message.get_data())
```

### The Complementary Matrix

| Requirement | ZeroMQ | AMPS | Combined |
|-------------|--------|------|----------|
| Internal microservice communication | Excellent | Overkill | Use ZMQ |
| Message persistence | None | Excellent | Use AMPS |
| Current value cache | Manual | Built-in SOW | Use AMPS |
| Historical replay | None | Full fidelity | Use AMPS |
| Edge-to-core transport | Good | Enterprise-grade | ZMQ edge, AMPS core |
| Sub-microsecond latency | Yes (inproc) | Microseconds | Use ZMQ for hotpath |
| Complex queries on messages | None | SQL-92 + XPath | Use AMPS |

---

## 2. Architecture Patterns

### Pattern 1: Edge Aggregation + Central Persistence

```
                          +------------------+
                          |   AMPS Server    |
                          | (SOW + TxLog +   |
                          |  Replication)    |
                          +--------+---------+
                                   |
                              TCP/WebSocket
                                   |
              +--------------------+--------------------+
              |                    |                    |
    +---------+--------+  +--------+---------+  +-------+--------+
    |  ZMQ Aggregator  |  |  ZMQ Aggregator  |  | ZMQ Aggregator |
    |   (PULL/PUB)     |  |   (PULL/PUB)     |  |  (PULL/PUB)    |
    +---------+--------+  +--------+---------+  +-------+--------+
              |                    |                    |
        +-----+-----+        +-----+-----+        +-----+-----+
        |     |     |        |     |     |        |     |     |
      Edge  Edge  Edge     Edge  Edge  Edge     Edge  Edge  Edge
      Nodes (ZMQ PUSH)     Nodes (ZMQ PUSH)     Nodes (ZMQ PUSH)
```

**Use Case:** IoT sensor networks, distributed trading venues, gaming server clusters

**Why This Pattern:**
- ZMQ handles high-frequency edge communication with zero broker overhead
- Aggregators reduce message volume before AMPS persistence
- AMPS provides queryable state, historical replay, and replication

```python
# Edge Node (Sensor/Trading Terminal)
import zmq
context = zmq.Context()
pusher = context.socket(zmq.PUSH)
pusher.connect("tcp://aggregator:5555")

while True:
    data = collect_sensor_data()
    pusher.send_json(data)  # Fire-and-forget to aggregator

# Aggregator
import zmq
import AMPS

zmq_context = zmq.Context()
puller = zmq_context.socket(zmq.PULL)
puller.bind("tcp://*:5555")

amps_client = AMPS.Client("aggregator-1")
amps_client.connect("tcp://amps:9007/amps/json")

buffer = []
while True:
    msg = puller.recv_json()
    buffer.append(msg)
    if len(buffer) >= 100:  # Batch for efficiency
        for m in buffer:
            amps_client.publish("sensors", json.dumps(m))
        buffer.clear()
```

---

### Pattern 2: Request-Reply with State Recovery

```
+-------------+     ZMQ REQ/REP      +----------------+
|   Client    | <------------------> |  Worker Pool   |
| (ZMQ REQ)   |     (fast path)      | (ZMQ REP/PULL) |
+-------------+                      +-------+--------+
                                             |
                                        ZMQ inproc
                                             |
                                     +-------+--------+
                                     | State Manager  |
                                     |  (ZMQ SUB)     |
                                     +-------+--------+
                                             |
                                         TCP/WS
                                             |
                                     +-------+--------+
                                     |     AMPS       |
                                     | (SOW + Replay) |
                                     +----------------+
```

**Use Case:** Trading systems, order management, session recovery

**Why This Pattern:**
- ZMQ REQ/REP for synchronous low-latency operations
- Workers maintain in-memory state from AMPS subscriptions
- On restart: SOW query instantly rebuilds state without replaying full history

```python
# Worker with AMPS-backed state
import zmq
import AMPS
import threading

class StatefulWorker:
    def __init__(self):
        self.state = {}
        self.zmq_ctx = zmq.Context()
        self.amps = AMPS.Client("worker-1")
        
    def start(self):
        # Subscribe to AMPS for state updates
        self.amps.connect("tcp://amps:9007/amps/json")
        
        # SOW query: instantly get current state on startup
        for msg in self.amps.sow("orders", "/status = 'ACTIVE'"):
            order = json.loads(msg.get_data())
            self.state[order['id']] = order
            
        # Continue receiving updates
        threading.Thread(target=self._subscribe_updates).start()
        
        # Handle ZMQ requests
        responder = self.zmq_ctx.socket(zmq.REP)
        responder.bind("tcp://*:5556")
        while True:
            request = responder.recv_json()
            result = self.process(request)
            responder.send_json(result)
```

---

### Pattern 3: Fan-Out with Selective Replay

```
                    +------------------+
                    |  Publisher       |
                    |  (ZMQ PUB)       |
                    +--------+---------+
                             |
            +----------------+----------------+
            |                |                |
     +------+------+  +------+------+  +------+------+
     | Subscriber  |  | Subscriber  |  | Subscriber  |
     | (ZMQ SUB)   |  | (ZMQ SUB)   |  | (ZMQ SUB)   |
     +------+------+  +------+------+  +------+------+
            |                |                |
            +----------------+----------------+
                             |
                    +--------+---------+
                    |  AMPS Logger     |
                    |  (Subscribe ALL) |
                    +--------+---------+
                             |
                    +--------+---------+
                    |  AMPS Server     |
                    | (Transaction Log)|
                    +------------------+
```

**Use Case:** Market data distribution, real-time analytics, audit logging

**Why This Pattern:**
- ZMQ PUB/SUB for lowest-latency fan-out to real-time consumers
- AMPS captures ALL messages for compliance, replay, and late joiners
- New subscribers can "catch up" from AMPS before joining ZMQ stream

```python
# Late-joiner pattern
import zmq
import AMPS

def start_subscriber(last_seen_sequence=None):
    amps = AMPS.Client("replay-client")
    amps.connect("tcp://amps:9007/amps/json")
    
    # Catch up from AMPS transaction log
    if last_seen_sequence:
        for msg in amps.subscribe("market-data", 
                                   bookmark=last_seen_sequence):
            process_historical(msg)
            if is_caught_up(msg):
                break
    
    # Switch to ZMQ for real-time
    ctx = zmq.Context()
    sub = ctx.socket(zmq.SUB)
    sub.connect("tcp://publisher:5555")
    sub.setsockopt_string(zmq.SUBSCRIBE, "")
    
    while True:
        msg = sub.recv_json()
        process_realtime(msg)
```

---

### Pattern 4: Distributed Worker Queue with Guaranteed Delivery

```
+------------+     +------------+     +------------+
| Producer 1 |     | Producer 2 |     | Producer 3 |
| (ZMQ PUSH) |     | (ZMQ PUSH) |     | (ZMQ PUSH) |
+-----+------+     +-----+------+     +-----+------+
      |                  |                  |
      +------------------+------------------+
                         |
                  +------+------+
                  |   AMPS      |
                  |   Queue     |
                  +------+------+
                         |
      +------------------+------------------+
      |                  |                  |
+-----+------+     +-----+------+     +-----+------+
| Consumer 1 |     | Consumer 2 |     | Consumer 3 |
| (ZMQ PULL  |     | (ZMQ PULL  |     | (ZMQ PULL  |
|  + AMPS)   |     |  + AMPS)   |     |  + AMPS)   |
+------------+     +------------+     +------------+
```

**Use Case:** Task distribution, order processing, batch job management

**Why This Pattern:**
- ZMQ PUSH for fire-and-forget from producers
- AMPS queue for exactly-once delivery guarantees and message persistence
- Consumers use AMPS for durable subscription + ZMQ for internal distribution

---

## 3. Real-World Domains

### Financial Services / Trading Systems

**Why ZMQ+AMPS Excels:**

| Requirement | Solution |
|-------------|----------|
| Ultra-low latency order routing | ZMQ DEALER/ROUTER between components |
| Position state recovery | AMPS SOW query on startup |
| Trade audit trail | AMPS transaction log with content filtering |
| Risk aggregation | AMPS views with real-time aggregation |
| Market data distribution | ZMQ PUB/SUB with AMPS historical fill |
| Regulatory replay | AMPS bookmark-based replay at any rate |

```python
# Trading System Example
class TradingEngine:
    def __init__(self):
        # ZMQ for internal low-latency messaging
        self.zmq_ctx = zmq.Context()
        self.order_router = self.zmq_ctx.socket(zmq.ROUTER)
        self.order_router.bind("inproc://orders")
        
        # AMPS for state and persistence
        self.amps = AMPS.Client("trading-engine")
        self.amps.connect("tcp://amps:9007/amps/json")
        
        # Load positions from SOW on startup
        self.positions = {}
        for msg in self.amps.sow("positions"):
            pos = json.loads(msg.get_data())
            self.positions[pos['symbol']] = pos
            
    def process_order(self, order):
        # Fast path via ZMQ
        self.order_router.send_multipart([
            order['desk'].encode(),
            json.dumps(order).encode()
        ])
        
        # Persist to AMPS for durability
        self.amps.publish("orders", json.dumps(order))
```

### IoT and Sensor Networks

**Why ZMQ+AMPS Excels:**

| Requirement | Solution |
|-------------|----------|
| High-frequency sensor data | ZMQ PUSH/PULL at edge |
| Device state management | AMPS SOW with device ID as key |
| Historical analysis | AMPS transaction log queries |
| Alert on anomalies | AMPS content-based subscriptions |
| Multi-datacenter sync | AMPS replication |

```python
# IoT Gateway
class IoTGateway:
    def __init__(self):
        # ZMQ for sensor collection
        self.collector = zmq.Context().socket(zmq.PULL)
        self.collector.bind("tcp://*:5555")
        
        # AMPS for persistence and querying
        self.amps = AMPS.Client("iot-gateway")
        self.amps.connect("tcp://amps:9007/amps/json")
        
    def run(self):
        while True:
            reading = self.collector.recv_json()
            
            # Update device state in SOW
            self.amps.publish(
                f"devices/{reading['device_id']}", 
                json.dumps(reading)
            )
            
            # Check for alerts (AMPS will route to interested subscribers)
            if reading['temperature'] > 100:
                self.amps.publish("alerts", json.dumps({
                    "device": reading['device_id'],
                    "type": "OVERHEAT",
                    "value": reading['temperature']
                }))
```

### Real-Time Analytics

**Why ZMQ+AMPS Excels:**

| Requirement | Solution |
|-------------|----------|
| Stream processing | ZMQ for parallel worker distribution |
| Aggregation views | AMPS computed views |
| Dashboard state | AMPS SOW + delta subscriptions |
| Historical comparison | AMPS historical queries |

### Gaming / Real-Time Multiplayer

**Why ZMQ+AMPS Excels:**

| Requirement | Solution |
|-------------|----------|
| Game state sync | ZMQ PUB/SUB for frame updates |
| Player session state | AMPS SOW with session recovery |
| Leaderboards | AMPS aggregation views |
| Match replay | AMPS transaction log |
| Cross-server events | ZMQ multicast + AMPS replication |

---

## 4. Comparison with Alternative Stacks

### vs. Pure Kafka

| Aspect | Kafka | ZMQ + AMPS |
|--------|-------|------------|
| **Latency** | Milliseconds (disk-based) | Microseconds (ZMQ) to sub-ms (AMPS) |
| **Current Value Query** | Requires KTable + ksqlDB | Native AMPS SOW |
| **Broker Requirement** | Always (heavy) | ZMQ: none; AMPS: lightweight |
| **Content Filtering** | Consumer-side only | AMPS server-side SQL-92 |
| **Operational Complexity** | High (ZK/KRaft, partitions) | Low (AMPS single process) |
| **Message Replay** | Good | Excellent (bookmark-based) |
| **In-Process Messaging** | Not possible | ZMQ inproc |

**When to Choose ZMQ+AMPS:**
- Sub-millisecond latency requirements
- Need queryable current-value cache
- Complex content-based routing
- Lower operational overhead desired
- Mixed sync/async patterns needed

**When to Choose Kafka:**
- Existing Kafka ecosystem
- Horizontal scaling beyond single machine is primary concern
- Stream processing with Kafka Streams is sufficient

---

### vs. Redis + RabbitMQ

| Aspect | Redis + RabbitMQ | ZMQ + AMPS |
|--------|------------------|------------|
| **Latency** | Sub-ms (Redis), ms (Rabbit) | Microseconds (ZMQ) to sub-ms |
| **State Queries** | Redis (limited to key patterns) | AMPS (SQL-92 predicates) |
| **Message Persistence** | RabbitMQ (separate from cache) | AMPS (unified SOW + log) |
| **Content Filtering** | RabbitMQ headers only | Full message body queries |
| **Consistency** | Eventual (two systems) | Strong (single AMPS instance) |
| **Historical Replay** | Not native | Full-fidelity replay |
| **Aggregation** | Application-side | AMPS computed views |

**When to Choose ZMQ+AMPS:**
- Need unified state + messaging solution
- Complex queries on message content
- Historical replay requirements
- Avoiding split-brain between cache and queue

**When to Choose Redis+RabbitMQ:**
- Existing investment in these technologies
- Simple key-value access patterns
- Community support preference

---

### vs. gRPC + PostgreSQL

| Aspect | gRPC + PostgreSQL | ZMQ + AMPS |
|--------|-------------------|------------|
| **Latency** | Microseconds (gRPC) | Microseconds (ZMQ) |
| **Pub/Sub** | Not native (polling) | Native in both |
| **State Persistence** | Excellent (Postgres) | Excellent (AMPS SOW) |
| **Schema Enforcement** | Strong (Protobuf + SQL) | Flexible (JSON/FIX/Protobuf) |
| **Streaming Updates** | gRPC streams (point-to-point) | Native pub/sub (many-to-many) |
| **Historical Queries** | Excellent (SQL) | Excellent (AMPS SQL-92 subset) |
| **Message Replay** | Manual implementation | Built-in bookmark replay |

**When to Choose ZMQ+AMPS:**
- Many-to-many messaging patterns
- Need pub/sub semantics
- Real-time streaming with replay
- Avoiding database polling

**When to Choose gRPC+PostgreSQL:**
- Strong schema requirements
- Complex relational queries
- Point-to-point RPC is primary pattern
- Existing SQL tooling investment

---

### vs. Cloud-Native (AWS SQS/SNS, Google Pub/Sub)

| Aspect | Cloud Pub/Sub | ZMQ + AMPS |
|--------|---------------|------------|
| **Latency** | 10-100ms typical | Microseconds to sub-ms |
| **State Query** | Not native | AMPS SOW |
| **Cost Model** | Per-message | Fixed infrastructure |
| **Data Locality** | Cloud-bound | On-premise / hybrid |
| **Content Filtering** | Limited | Full SQL-92 predicates |
| **Ordering Guarantees** | Partition-level | Global (AMPS transaction log) |
| **Operational Burden** | Low (managed) | Medium (self-hosted) |
| **Vendor Lock-in** | High | None |

**When to Choose ZMQ+AMPS:**
- Ultra-low latency requirements (<1ms)
- Data sovereignty / on-premise requirements
- High message volumes (cost optimization)
- Complex content-based routing
- Need for queryable state

**When to Choose Cloud Native:**
- Already cloud-native architecture
- Minimal ops team
- Latency tolerance >10ms
- Burst workloads with pay-per-use preference

---

## 5. Decision Framework: When ZMQ+AMPS Wins

### The Obvious Choice When:

1. **Latency is Measured in Microseconds**
   - Trading systems, HFT, real-time bidding
   - ZMQ inproc/IPC for hot path, AMPS for persistence

2. **You Need "Current State" + "All History"**
   - AMPS SOW gives instant state, transaction log gives full replay
   - No separate cache + queue + database architecture

3. **Complex Content-Based Routing**
   - Filter on ANY field in the message body
   - AMPS: `/price > 100 AND /symbol LIKE 'AAPL%'`

4. **Late Joiners Need to Catch Up**
   - AMPS bookmark-based replay from any point
   - Combine with ZMQ for real-time after catch-up

5. **Regulatory/Compliance Requirements**
   - Full-fidelity message replay
   - Content-aware access control
   - Audit trail with guaranteed ordering

6. **Mixed Sync/Async Patterns**
   - ZMQ REQ/REP for sync operations
   - ZMQ PUB/SUB + AMPS for async with persistence

7. **Edge + Core Architecture**
   - ZMQ at edge (lightweight, brokerless)
   - AMPS at core (persistence, query, replication)

### Architecture Smell: You're Reinventing AMPS

If you find yourself building:
- A cache layer in front of your message queue
- Custom replay logic from a database
- Content-filtering logic in every subscriber
- State recovery procedures on service restart
- Historical query endpoints alongside messaging

...you should evaluate AMPS.

---

## 6. Python Implementation Notes

### PyZMQ (ZeroMQ Python Binding)

```bash
pip install pyzmq
```

Key patterns:
- `zmq.Context()` is thread-safe; create one per process
- Sockets are NOT thread-safe; use `inproc` for inter-thread
- Use `zmq.Poller` for non-blocking multi-socket handling

### AMPS Python Client

```bash
pip install amps
```

Key patterns:
- `AMPS.Client` manages connection and reconnection
- Use `HAClient` for automatic failover in production
- `sow_and_subscribe()` for atomic state + updates

### Combined Pattern Template

```python
import zmq
import AMPS
import json
from threading import Thread

class HybridService:
    """Template for ZMQ internal + AMPS external architecture."""
    
    def __init__(self, amps_uri: str):
        # ZMQ for internal communication
        self.zmq_ctx = zmq.Context()
        
        # AMPS for external persistence and queries
        self.amps = AMPS.HAClient("hybrid-service")
        self.amps.connect(amps_uri)
        
        # Internal state from AMPS SOW
        self.state = {}
        self._load_initial_state()
        
    def _load_initial_state(self):
        """Load state from AMPS SOW on startup."""
        for msg in self.amps.sow("my-topic"):
            record = json.loads(msg.get_data())
            self.state[record['id']] = record
            
    def _amps_subscriber(self):
        """Background thread: receive AMPS updates."""
        for msg in self.amps.subscribe("my-topic"):
            record = json.loads(msg.get_data())
            self.state[record['id']] = record
            # Optionally forward to internal ZMQ subscribers
            
    def _zmq_handler(self):
        """Background thread: handle ZMQ requests."""
        socket = self.zmq_ctx.socket(zmq.REP)
        socket.bind("inproc://requests")
        while True:
            request = socket.recv_json()
            response = self._process(request)
            socket.send_json(response)
            
    def _process(self, request: dict) -> dict:
        """Process request using in-memory state."""
        # Fast path: use self.state (from AMPS)
        # Persist changes back to AMPS
        return {"status": "ok"}
        
    def start(self):
        Thread(target=self._amps_subscriber, daemon=True).start()
        Thread(target=self._zmq_handler, daemon=True).start()
```

---

## Summary

The ZMQ+AMPS combination excels when you need:

| Requirement | ZMQ Role | AMPS Role |
|-------------|----------|-----------|
| Ultra-low latency messaging | Primary | Secondary |
| Message persistence | None | Primary |
| Queryable state | None | Primary (SOW) |
| Historical replay | None | Primary (TxLog) |
| Content filtering | None | Primary |
| Edge/lightweight messaging | Primary | None |
| Replication/HA | None | Primary |
| Flexible topologies | Primary | Secondary |

This is not an either/or choice; it's a complementary pairing where each technology handles what it does best.
