# build-your-own-kafka

[![CI](https://github.com/ErenYeager1836/build-your-own-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/ErenYeager1836/build-your-own-kafka/actions/workflows/ci.yml)

> Forked from [buildthingsuseful/build-your-own-kafka](https://github.com/buildthingsuseful/build-your-own-kafka) (MIT licensed).
>
> **What I fixed and ran:** The original repository's Java source files were placed directly in `com/`, which caused Maven builds to silently compile zero classes without reporting an error. I restructured the project to follow the standard Maven layout (`src/main/java/com/...`), verified packaging into a runnable shaded JAR, and ran a 3-broker cluster locally end-to-end: ZooKeeper cluster coordination, controller election, partition creation, leader-to-follower replication, and multi-partition produce/consume workflows.

A lightweight distributed streaming broker and client in Java 11, based on the [buildthingsuseful tutorial project](https://github.com/buildthingsuseful/build-your-own-kafka). It features a custom binary TCP wire protocol, a segmented commit log storage engine with binary index lookups, and Apache ZooKeeper for cluster consensus, broker discovery, and partition leader election.

---

## What Works (Verified in Code)

- **Segmented Commit Log Storage**: Messages are appended sequentially to partition segments on disk under `data/<brokerId>/<topic>/<partition>/`. Segments roll over automatically when reaching 1MB (`DEFAULT_SEGMENT_SIZE`).
- **Binary Search Indexing**: Each segment maintains a paired binary index (`%020d.index`) storing 16-byte records (relative offset and physical byte offset) for efficient message seeks.
- **ZooKeeper Cluster Coordination**:
  - Ephemeral znodes under `/brokers/<brokerId>` register active broker host and port.
  - Ephemeral znode `/controller` performs leader election for cluster management.
  - Persistent znodes under `/topics/<topic>/partitions/<partitionId>` record partition leader and follower replica sets.
- **Controller-Driven Partition Placement**: The active controller distributes partition leaders and follower replicas round-robin across registered brokers and notifies follower brokers via TCP notifications.
- **Leader-Follower Replication**: Partition leaders receive client produce requests, append records to local disk segments, and forward them to follower brokers via the internal `REPLICATE` wire protocol.
- **Leader Routing & Forwarding**: Produce requests sent to non-leader brokers are automatically forwarded over TCP to the appropriate partition leader.
- **Java Client Library**: Built-in `SimpleKafkaClient`, `SimpleKafkaProducer` (with partition routing and automatic topic creation), and `SimpleKafkaConsumer` (with offset seeking and background polling loops).

---

## Architecture Overview

```text
                      +-------------------+
                      | Apache ZooKeeper  |
                      |  (:2181 ensemble) |
                      +---------+---------+
                                |
             +------------------+------------------+
             | Ephemeral /brokers, /controller     |
             v                                     v
   +--------------------+               +--------------------+
   |   Broker 1 (:9091) |  REPLICATE    |   Broker 2 (:9092) |
   |  (Partition Leader)| ------------> | (Partition Follower)|
   +---------+----------+   (TCP NIO)   +---------+----------+
             ^                                     ^
             | PRODUCE / FETCH                     |
             |                                     |
   +---------+----------+               +---------+----------+
   | SimpleKafkaProducer|               | SimpleKafkaConsumer|
   +--------------------+               +--------------------+
```

### Storage Engine Layout

```text
data/
└── <brokerId>/
    └── <topic>/
        └── <partitionId>/
            ├── 00000000000000000000.log    # Message payloads (4-byte length + payload)
            ├── 00000000000000000000.index  # Index entries (8-byte offset + 8-byte file position)
            ├── 00000000000000001024.log    # Rolled segment after 1MB
            └── 00000000000000001024.index
```

### Wire Protocol

Communication between clients and brokers uses a custom binary protocol over Java NIO `SocketChannel` connections with 1-byte opcodes:
- `1` / `5`: `PRODUCE` / `PRODUCE_RESPONSE`
- `2` / `6`: `FETCH` / `FETCH_RESPONSE`
- `3` / `7`: `METADATA` / `METADATA_RESPONSE`
- `4`: `CREATE_TOPIC`
- `8`: `REPLICATE` (inter-broker replication)
- `9`: `TOPIC_NOTIFICATION` (controller notifications)
- `10`: `ERROR_RESPONSE`

*(Note: This uses an internal binary wire format and is not wire-compatible with standard Apache Kafka clients).*

---

## Build and Run

### Prerequisites
- Java 11+ JDK
- Apache Maven 3.6+
- Apache ZooKeeper running locally (default: `localhost:2181`)

### 1. Build the Package

```bash
mvn clean package -DskipTests
```

This compiles the source and produces a shaded uber-JAR at `target/build-your-own-kafka-1.0-SNAPSHOT.jar`.

### 2. Start Broker Instances

Open separate terminals to launch multiple brokers in a cluster:

```bash
# Terminal 1 - Broker 1
java -jar target/build-your-own-kafka-1.0-SNAPSHOT.jar 1 localhost 9091 2181

# Terminal 2 - Broker 2
java -jar target/build-your-own-kafka-1.0-SNAPSHOT.jar 2 localhost 9092 2181

# Terminal 3 - Broker 3
java -jar target/build-your-own-kafka-1.0-SNAPSHOT.jar 3 localhost 9093 2181
```

### 3. Produce Messages

```bash
# Usage: SimpleKafkaProducer <brokerHost> <brokerPort> <topic>
java -cp target/build-your-own-kafka-1.0-SNAPSHOT.jar com.simplekafka.client.SimpleKafkaProducer localhost 9091 test-topic
```

### 4. Consume Messages

```bash
# Usage: SimpleKafkaConsumer <brokerHost> <brokerPort> <topic> <partition>
java -cp target/build-your-own-kafka-1.0-SNAPSHOT.jar com.simplekafka.client.SimpleKafkaConsumer localhost 9091 test-topic 0
```

---

## Not Implemented Yet (Technical Boundaries)

To keep the educational scope focused, the following production Kafka features are not implemented:

- **Apache Kafka Wire Protocol**: Does not support official Kafka clients (`kafka-clients`, `librdkafka`, `kcat`).
- **Consumer Groups & Dynamic Rebalancing**: No group coordinator protocol or server-side partition assignment across consumers.
- **Server-Side Offset Management**: Consumer offsets are managed client-side in memory; there is no `__consumer_offsets` topic or ZooKeeper offset commit storage.
- **Log Retention & Compaction**: Segments roll over at 1MB, but old segments are not deleted or compacted based on retention time or size limits.
- **Dynamic ISR & High Watermark Isolation**: Replication is asynchronous; followers do not dynamically exit/enter an In-Sync Replica (ISR) set, and uncommitted reads are not gated behind a High Watermark (`HW`).
- **Security & Encryption**: Plaintext TCP sockets without TLS encryption, SASL authentication, or ACL authorization.
- **KRaft Consensus**: Broker metadata relies strictly on ZooKeeper and does not implement a Raft-based metadata quorum.

---

## License

MIT License. Forked from [buildthingsuseful/build-your-own-kafka](https://github.com/buildthingsuseful/build-your-own-kafka).
