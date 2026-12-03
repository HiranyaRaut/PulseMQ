# ⚡ PulseMQ

**Distributed, high-throughput event streaming broker built from scratch in Java 21.**

PulseMQ is a lightweight distributed message broker inspired by Apache Kafka. It persists event streams in segmented, immutable commit logs on disk and delivers ordered, high-speed pub/sub messaging over a custom binary TCP protocol.

---

## 🏛️ System Architecture

PulseMQ is designed with a zero-dependency core leveraging modern Java 21 features and Linux/Windows systems engineering primitives:

- **Segmented Append-Only Storage Engine (`pulse-storage`)**:
  - Topics are partitioned into immutable log segments (`.log`) indexed by sparse offset indexes (`.index`) and time indexes (`.timeindex`).
  - Sparse index binary search achieves $O(\log N)$ file offset resolution without caching entire indexes in JVM heap.
  - Zero-copy data transmission directly from disk to network sockets using OS `sendfile` / Java NIO `FileChannel.transferTo()`.
  - **Log Compaction (`LogCleaner`)**: Key-based deduplication retaining only the latest value for each key and pruning tombstones.
- **Custom Binary Network Protocol (`pulse-protocol`)**:
  - Length-prefixed binary framing via Netty, minimizing overhead and payload inflation.
  - Native support for `PRODUCE`, `FETCH`, `METADATA`, `JOIN_GROUP`, `HEARTBEAT`, `OFFSET_COMMIT`, and `OFFSET_FETCH`.
- **Asynchronous Execution via Java 21 Virtual Threads (`pulse-broker`)**:
  - Non-blocking network multiplexing with request handlers executing on lightweight virtual threads (`Executors.newVirtualThreadPerTaskExecutor()`).
- **Distributed Replication & In-Sync Replicas (`pulse-broker`)**:
  - Active inter-broker replication loop (`ReplicaFetcherManager`) streaming records from partition leaders.
  - Dynamic In-Sync Replica (ISR) expansion and shrink monitoring.
  - High Watermark (HW) synchronization and configurable producer acknowledgments (`acks=0`, `acks=1`, `acks=all`).
- **Dynamic Consumer Groups & Rebalancing (`pulse-broker`)**:
  - Server-side group coordinator tracking heartbeats and membership.
  - Durable offset persistence backed by internal committed logs (`__consumer_offsets`).
- **Embedded Raft Consensus (`pulse-consensus`)**:
  - KRaft-style embedded consensus engine managing leader election, metadata log replication, and quorum commits.
- **Transactions & Exactly-Once Semantics (`pulse-broker`, `pulse-storage`, `pulse-client`)**:
  - Two-phase commit `TransactionCoordinator` (`INIT_PRODUCER_ID`, `ADD_PARTITIONS_TO_TXN`, `END_TXN`), epoch fencing, control markers (`COMMIT`/`ABORT`), Last Stable Offset (`LSO`), and `IsolationLevel.READ_COMMITTED`.
- **WebSocket & Netty HTTP Gateway (`pulse-broker`)**:
  - REST JSON endpoints (`/v1/topics`, `/v1/consumers`, `/v1/schemas`), HTTP chunked Server-Sent Events (`/stream`), bidirectional WebSocket (`/v1/ws`), and a WCAG 2.1 AA accessible Web Console (`GET /`).
- **Schema Registry & Input Validation (`pulse-common`, `pulse-broker`, `pulse-client`)**:
  - Disk-persisted `SchemaRegistry` (`__schemas/schemas.json`), pure-Java `JsonSchemaValidator` enforcing `NONE`/`BACKWARD`/`FORWARD`/`FULL` schema evolution, topic-name/bounds checks, and broker-level payload validation across TCP, REST, and WebSocket.
- **Gateway Security & Least Privilege (`pulse-broker`)**:
  - Constant-time SHA-256 token/API-key authentication (`Authorization: Bearer`, `X-API-Key`, `?token=`) with per-topic least-privilege ACLs (`PRODUCE`, `CONSUME`, `TOPIC_ADMIN`, `SCHEMA_READ`, `SCHEMA_WRITE`, `AGENT_ADMIN`).
- **Observability & Human-in-the-Loop Lag Agent (`pulse-broker`, `observability/`)**:
  - Built-in Prometheus/OpenMetrics HTTP exporter (`/metrics`, `/healthz`, `/readyz`), importable Grafana dashboard (`observability/grafana-pulsemq-dashboard.json`), and `LagAdvisorAgent` proposing consumer-lag remediations gated by explicit human operator approval.
- **High-Throughput Client SDKs (`pulse-client`)**:
  - Zero-allocation memory pooling (`BufferPool`), micro-batching accumulator (`RecordAccumulator`), `PulseProducer`, `PulseConsumer`, and `SchemaRegistryClient`.

---

## 📊 Observability (Prometheus & Grafana)

PulseMQ exposes `/metrics`, `/healthz`, and `/readyz` on port `9090` (configurable) and includes a ready-to-import Grafana dashboard at [`observability/grafana-pulsemq-dashboard.json`](observability/grafana-pulsemq-dashboard.json):

![PulseMQ Grafana Dashboard](docs/grafana-dashboard.png)

---

## 🐳 Docker & CI/CD

### Run with Docker
```bash
docker build -t pulsemq:latest .
docker run --rm -p 9092:9092 -p 8080:8080 -p 9090:9090 \
  -e PULSEMQ_AUTH_ENABLED=true \
  -e PULSEMQ_API_KEYS="prod-key=producer:PRODUCE@orders;ops-key=admin:*@*" \
  pulsemq:latest
```

### Continuous Integration
GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs `mvn -B verify` on JDK 21 (Temurin) across all 7 Maven modules and verifies the Docker container build on every push and pull request to `main`.

---

## 📦 Project Structure

```text
PulseMQ/
├── pom.xml
├── Dockerfile
├── .github/workflows/ci.yml
├── observability/
│   └── grafana-pulsemq-dashboard.json
├── docs/
│   └── grafana-dashboard.png
├── pulse-common/      # Record format, RecordBatch, ByteUtils, JsonUtils, JsonSchemaValidator
├── pulse-storage/     # SparseOffsetIndex, TimeIndex, LogSegment, PartitionLog, LogManager, LogCleaner
├── pulse-protocol/    # Binary framing, request/response codecs (ApiKeys 0..13), Netty codecs
├── pulse-consensus/   # Embedded Raft consensus module (RaftNode, ClusterMetadataController, StateMachine)
├── pulse-broker/      # PulseServer, ReplicaManager, TransactionCoordinator, SchemaRegistry, GatewayAuthService, LagAdvisorAgent, HttpGatewayServer
└── pulse-client/      # PulseProducer, PulseConsumer, SchemaRegistryClient, BufferPool, RecordAccumulator
```

---

## 🚀 Quickstart

### Prerequisites
- Java 21 LTS (or later)
- Apache Maven 3.9+

### Build and Verify
```bash
mvn clean verify
```

### Produce & Consume Example

#### 1. Producing Messages (with Micro-Batching)
```java
// Connect with batchSize = 16KB and lingerMs = 5ms
try (PulseProducer producer = new PulseProducer("127.0.0.1", 9092, "order-producer", (short) -1, 16384, 5)) {
    ProducerRecord record = new ProducerRecord("orders", "order-101", "{ \"amount\": 99.50 }");
    RecordMetadata meta = producer.send(record).get();
    System.out.println("Message committed to partition at offset: " + meta.offset());
}
```

#### 2. Consuming Messages
```java
try (PulseConsumer consumer = new PulseConsumer("127.0.0.1", 9092, "order-consumers")) {
    consumer.subscribe("orders");

    while (true) {
        List<ConsumerRecord> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord record : records) {
            System.out.printf("Received [offset=%d]: %s -> %s%n",
                record.offset(), record.keyAsString(), record.valueAsString());
        }
        consumer.commitSync();
    }
}
```
